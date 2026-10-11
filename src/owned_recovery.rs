//! Lost-journal reconstruction from authoritative owned metadata, one immutable
//! manifest or artifact inventory item at a time. No warehouse prefix listing.
use std::collections::VecDeque;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use iceberg::spec::{Manifest, ManifestFile};
use iceberg::table::Table;
use object_store::ObjectStoreExt as _;
use sha2::{Digest as _, Sha256};

use crate::catalog::Catalog;
use crate::iceberg_sink::{IcebergSink, OWNED_CATALOG_NAME, PROP_SEGMENT_ID};
use crate::object_storage::ObjectStorageConfig;
use crate::read_lifetime::ReaderPolicy;
use crate::reader_retirement::{
    RetirementRoot, RetirementState, bind_writer_enumeration_scope, finish_writer_enumeration,
    prepare_writer_root_with_dependencies, writer_root_exists,
};

/// Caller-owned bounded enumeration state. Restart creates a fresh cursor and
/// all replayed/reconstructed candidates require new full monotonic holds.
#[derive(Default)]
pub struct OwnedRecoveryCursor {
    names: Option<VecDeque<String>>,
    table: Option<ActiveTable>,
    complete: bool,
    index_store: Option<(Arc<ObjectStorageConfig>, String)>,
    replay_scopes: Option<std::fs::ReadDir>,
    replay_complete: bool,
    native_bindings: Option<std::fs::ReadDir>,
    binding_turn: bool,
    native_validity: Option<(ValidityBinding, u64, u64)>,
}
struct ActiveTable {
    name: String,
    uuid: String,
    loaded: Table,
    snapshots: VecDeque<i64>,
    manifests: VecDeque<ManifestFile>,
    manifest: Option<(Manifest, usize)>,
    pending: VecDeque<(String, String, u64)>,
    metadata_root: String,
    metadata_location: String,
    manifest_source: Option<String>,
    list_source: Option<String>,
    scope: OwnedEnumerationScope,
    replay_remaining: u64,
    history_index: usize,
    validity: Option<ActiveValidity>,
}
struct ActiveValidity {
    table_key: String,
    segment: String,
    identity: String,
    next: u64,
    maximum: u64,
}
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct ValidityBinding {
    pub table: String,
    pub segment: String,
    pub native_uuid: String,
    pub shared_uuid: String,
    object_prefix: String,
}
fn binding_path(data_dir: &Path, object_prefix: &str) -> std::path::PathBuf {
    data_dir.join("reader-ownership").join(format!(
        "validity-{:x}.owner",
        Sha256::digest(object_prefix.as_bytes())
    ))
}
/// Persist ownership before publishing any managed validity object or pointer.
pub fn persist_validity_binding(
    data_dir: &Path,
    config: &ObjectStorageConfig,
    prefix: &str,
    table: &str,
    segment: &str,
    native_uuid: &str,
    shared_uuid: &str,
) -> Result<String> {
    for value in [table, segment, native_uuid, shared_uuid] {
        ensure!(
            !value.is_empty() && !value.contains('/') && value != "." && value != "..",
            "invalid managed validity ownership component"
        );
    }
    let table_key = format!("{shared_uuid}/{table}");
    let pointer = crate::shared_validity::pointer_key(prefix, &table_key, segment);
    let object_prefix = format!(
        "s3://{}/{}",
        config.bucket,
        pointer
            .strip_suffix("/current")
            .context("validity pointer suffix")?
    );
    let binding = ValidityBinding {
        table: table.to_owned(),
        segment: segment.to_owned(),
        native_uuid: native_uuid.to_owned(),
        shared_uuid: shared_uuid.to_owned(),
        object_prefix,
    };
    let path = binding_path(data_dir, &binding.object_prefix);
    if path.try_exists()? {
        let prior: ValidityBinding = serde_json::from_slice(&std::fs::read(&path)?)?;
        ensure!(
            prior.native_uuid == native_uuid
                && prior.shared_uuid == shared_uuid
                && prior.table == table
                && prior.segment == segment,
            "managed validity ownership changed; protect objects and repair ownership binding"
        );
        return Ok(table_key);
    }
    persist_binding_descriptor(data_dir, &binding, |_| Ok(()))?;
    Ok(table_key)
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BindingDurability {
    Parent,
    Descriptor,
    Directory,
}
// The observer receives receipts only after real filesystem operations succeed.
// Production uses the same sequence with a no-op observer.
fn persist_binding_descriptor(
    data_dir: &Path,
    binding: &ValidityBinding,
    mut receipt: impl FnMut(BindingDurability) -> Result<()>,
) -> Result<()> {
    use std::io::Write as _;
    let path = binding_path(data_dir, &binding.object_prefix);
    std::fs::create_dir_all(path.parent().context("validity binding directory")?)?;
    // Persist the first directory link before any remote blob can be exposed.
    std::fs::File::open(data_dir)?.sync_all()?;
    receipt(BindingDurability::Parent)?;
    let temporary = path.with_extension("owner-tmp");
    let mut file = std::fs::File::create(&temporary)?;
    file.write_all(&serde_json::to_vec(binding)?)?;
    file.sync_all()?;
    receipt(BindingDurability::Descriptor)?;
    std::fs::rename(temporary, &path)?;
    std::fs::File::open(path.parent().context("validity binding directory")?)?.sync_all()?;
    receipt(BindingDurability::Directory)?;
    Ok(())
}
fn validate_validity_binding(binding: &ValidityBinding) -> Result<()> {
    for value in [
        &binding.table,
        &binding.segment,
        &binding.native_uuid,
        &binding.shared_uuid,
    ] {
        ensure!(
            !value.is_empty() && !value.contains('/') && value != "." && value != "..",
            "invalid durable validity ownership component"
        );
    }
    ensure!(
        binding.object_prefix.starts_with("s3://")
            && binding.object_prefix.ends_with(&format!(
                "/owned/validity/{}/{}/{}",
                binding.shared_uuid, binding.table, binding.segment
            )),
        "validity descriptor UUID namespace mismatch; protect and restore ownership"
    );
    Ok(())
}
fn load_validity_binding(data_dir: &Path, object: &str) -> Result<Option<ValidityBinding>> {
    if !object.contains("/owned/validity/") {
        return Ok(None);
    }
    let (prefix, filename) = object.rsplit_once('/').context("invalid validity object")?;
    ensure!(
        filename
            .strip_prefix('v')
            .and_then(|v| v.strip_suffix(".bitmap"))
            .is_some_and(|v| v.parse::<u64>().is_ok()),
        "mutable validity pointer cannot be retired"
    );
    let path = binding_path(data_dir, prefix);
    ensure!(
        path.try_exists()?,
        "unknown validity ownership; protect {object} and restore binding"
    );
    let binding: ValidityBinding = serde_json::from_slice(&std::fs::read(path)?)?;
    validate_validity_binding(&binding)?;
    ensure!(
        binding.object_prefix == prefix,
        "validity ownership prefix mismatch"
    );
    Ok(Some(binding))
}
pub(crate) fn validity_binding_for_root(root: &RetirementRoot) -> Result<Option<ValidityBinding>> {
    let Some(object) = root
        .objects
        .iter()
        .find(|object| object.contains("/owned/validity/"))
    else {
        return Ok(None);
    };
    let cursors = RECOVERY
        .get_or_init(Default::default)
        .lock()
        .map_err(|error| anyhow::anyhow!("owned recovery cursors poisoned: {error}"))?;
    let directories: Vec<_> = cursors.keys().cloned().collect();
    drop(cursors);
    for directory in directories {
        let prefix = object
            .rsplit_once('/')
            .context("invalid validity object")?
            .0;
        if binding_path(&directory, prefix).try_exists()? {
            let binding =
                load_validity_binding(&directory, object)?.context("validity binding absent")?;
            ensure!(
                binding.native_uuid == root.table_uuid,
                "validity root ownership mismatch"
            );
            return Ok(Some(binding));
        }
    }
    anyhow::bail!("unknown validity ownership; protect {object} and restore binding")
}

/// Immutable rooted metadata plus durable bounded traversal position.
///
/// Source metadata is pinned until every dependent page has been enumerated/deleted.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct OwnedEnumerationScope {
    name: String,
    uuid: String,
    metadata_location: String,
    steps: u64,
    complete: bool,
}
fn scope_path(data_dir: &Path, scope: &OwnedEnumerationScope) -> std::path::PathBuf {
    data_dir.join("reader-retirement").join(format!(
        "enumeration-{}.scope",
        candidate_id(
            &scope.uuid,
            &scope.metadata_location,
            &scope.metadata_location
        )
    ))
}
fn persist_scope(data_dir: &Path, scope: &OwnedEnumerationScope) -> Result<()> {
    use std::io::Write as _;
    let path = scope_path(data_dir, scope);
    let temporary = path.with_extension("scope-tmp");
    let mut file = std::fs::File::create(&temporary)?;
    file.write_all(&serde_json::to_vec(scope)?)?;
    file.sync_all()?;
    std::fs::rename(temporary, &path)?;
    std::fs::File::open(path.parent().context("scope directory")?)?.sync_all()?;
    Ok(())
}
fn checkpoint(data_dir: &Path, active: &mut ActiveTable) -> Result<()> {
    if active.replay_remaining > 0 {
        active.replay_remaining -= 1;
    } else {
        let mut next = active.scope.clone();
        next.steps = next
            .steps
            .checked_add(1)
            .context("enumeration cursor overflow")?;
        persist_scope(data_dir, &next)?;
        active.scope = next;
    }
    Ok(())
}
fn activate_scope(loaded: &Table, scope: OwnedEnumerationScope) -> Result<ActiveTable> {
    let loaded = Table::builder()
        .runtime(iceberg::Runtime::try_current()?)
        .file_io(loaded.file_io().clone())
        .metadata(loaded.metadata_ref())
        .metadata_location(scope.metadata_location.clone())
        .identifier(loaded.identifier().clone())
        .disable_cache()
        .build()?;
    let mut snapshots: Vec<_> = loaded
        .metadata()
        .snapshots()
        .map(|snapshot| snapshot.snapshot_id())
        .collect();
    snapshots.sort_unstable();
    let pending = VecDeque::new();
    Ok(ActiveTable {
        name: scope.name.clone(),
        uuid: scope.uuid.clone(),
        loaded,
        snapshots: snapshots.into(),
        manifests: VecDeque::new(),
        manifest: None,
        pending,
        metadata_root: candidate_id(
            &scope.uuid,
            &scope.metadata_location,
            &scope.metadata_location,
        ),
        metadata_location: scope.metadata_location.clone(),
        manifest_source: None,
        list_source: None,
        replay_remaining: scope.steps,
        history_index: 0,
        validity: None,
        scope,
    })
}
impl OwnedRecoveryCursor {
    pub const fn is_complete(&self) -> bool {
        self.complete
    }
    /// Explicit owned artifact authority. Foreign catalogs never enter this
    /// inventory. The deterministic index key binds its immutable snapshot.
    #[must_use]
    pub fn with_index_store(mut self, config: Arc<ObjectStorageConfig>, prefix: String) -> Self {
        self.index_store = Some((config, prefix));
        self
    }
}

/// Caller holds sink maintenance across this call and subsequent publication.
///
/// Budget bounds enumeration steps, metadata loads and descriptor writes. Zero
/// return does not imply completion; use `cursor.is_complete()`.
// Each transition persists its checkpoint before the next transition can run.
pub async fn quarantine_owned_inventory(
    sink: &IcebergSink,
    data_dir: &Path,
    native: &Catalog,
    policy: &ReaderPolicy,
    cursor: &mut OwnedRecoveryCursor,
    budget: usize,
) -> Result<usize> {
    if cursor.complete || budget == 0 {
        return Ok(0);
    }
    if cursor.names.is_none() {
        cursor.names = Some(sink.list_owned_tables().await?.into());
    }
    let mut recorded = 0;
    for _ in 0..budget {
        if let Some(active) = &mut cursor.table {
            if let Some(count) = step_pending(active, data_dir, policy)? {
                recorded += count;
                continue;
            }
            if step_validity(active, data_dir, cursor.index_store.as_ref()).await? {
                continue;
            }
            if let Some(count) = step_manifest_entry(active, data_dir, policy)? {
                recorded += count;
                continue;
            }
            if step_manifest(active, data_dir).await? {
                continue;
            }
            if step_snapshot(active, data_dir, cursor.index_store.as_ref()).await? {
                continue;
            }
            if let Some(queued) = step_history(active, data_dir, policy)? {
                if queued {
                    cursor.replay_complete = false;
                    cursor.replay_scopes = None;
                }
                continue;
            }
            finish_writer_enumeration(data_dir, &active.metadata_root)?;
            active.scope.complete = true;
            persist_scope(data_dir, &active.scope)?;
            cursor.table = None;
            continue;
        }
        if step_replay_scope(sink, data_dir, policy, cursor).await? {
            continue;
        }
        step_current_table(sink, data_dir, native, policy, cursor).await?;
        if cursor.complete {
            break;
        }
    }
    Ok(recorded)
}

fn step_pending(
    active: &mut ActiveTable,
    data_dir: &Path,
    policy: &ReaderPolicy,
) -> Result<Option<usize>> {
    if let Some((object, identity, bytes)) = active.pending.front().cloned() {
        let mut dependencies = vec![active.metadata_location.clone()];
        if object != identity {
            dependencies.push(identity.clone());
        }
        let source = active.manifest_source.as_ref() == Some(&object)
            || active.list_source.as_ref() == Some(&object);
        if active.manifest_source.as_ref() == Some(&object)
            && let Some(list) = &active.list_source
        {
            dependencies.push(list.clone());
        }
        let source_id = scoped_candidate_id(
            &active.uuid,
            &identity,
            &object,
            Some(&active.metadata_location),
        );
        persist_candidate(
            data_dir,
            policy,
            &active.uuid,
            Candidate {
                object,
                identity,
                bytes,
                scope_key: Some(&active.metadata_location),
                dependencies,
                enumeration_open: source,
            },
        )?;
        if source {
            bind_writer_enumeration_scope(
                data_dir,
                &source_id,
                &scope_path(data_dir, &active.scope),
            )?;
        }
        checkpoint(data_dir, active)?;
        active.pending.pop_front();
        return Ok(Some(1));
    }
    Ok(None)
}

fn step_manifest_entry(
    active: &mut ActiveTable,
    data_dir: &Path,
    policy: &ReaderPolicy,
) -> Result<Option<usize>> {
    let mut recorded = 0;
    if let Some((manifest, index)) = &mut active.manifest {
        if let Some(entry) = manifest.entries().get(*index) {
            let next_index = index.checked_add(1).context("manifest cursor overflow")?;
            if entry.is_alive() {
                let object = entry.data_file().file_path().to_owned();
                persist_candidate(
                    data_dir,
                    policy,
                    &active.uuid,
                    Candidate {
                        object: object.clone(),
                        identity: object,
                        bytes: entry.data_file().file_size_in_bytes(),
                        scope_key: Some(&active.metadata_location),
                        dependencies: [
                            Some(active.metadata_location.clone()),
                            active.manifest_source.clone(),
                            active.list_source.clone(),
                        ]
                        .into_iter()
                        .flatten()
                        .collect(),
                        enumeration_open: false,
                    },
                )?;
                recorded += 1;
            }
            checkpoint(data_dir, active)?;
            if let Some((_, index)) = &mut active.manifest {
                *index = next_index;
            }
            return Ok(Some(recorded));
        }
        if let Some(source) = active.manifest_source.as_ref() {
            finish_writer_enumeration(
                data_dir,
                &scoped_candidate_id(
                    &active.uuid,
                    source,
                    source,
                    Some(&active.metadata_location),
                ),
            )?;
        }
        checkpoint(data_dir, active)?;
        active.manifest = None;
        active.manifest_source = None;
        return Ok(Some(recorded));
    }
    Ok(None)
}

async fn step_manifest(active: &mut ActiveTable, data_dir: &Path) -> Result<bool> {
    if let Some(file) = active.manifests.front().cloned() {
        let manifest = active.loaded.manifest_reader().read(&file).await?;
        active
            .pending
            .push_back((file.manifest_path.clone(), file.manifest_path.clone(), 0));
        active.manifest_source = Some(file.manifest_path.clone());
        active.manifest = Some((manifest, 0));
        checkpoint(data_dir, active)?;
        active.manifests.pop_front();
        return Ok(true);
    }
    Ok(false)
}

async fn step_validity(
    active: &mut ActiveTable,
    data_dir: &Path,
    index_store: Option<&(Arc<ObjectStorageConfig>, String)>,
) -> Result<bool> {
    let Some(validity) = active.validity.as_ref() else {
        return Ok(false);
    };
    let (config, prefix) = index_store.context("validity recovery store missing")?;
    let key = crate::shared_validity::version_key(
        prefix,
        &validity.table_key,
        &validity.segment,
        validity.next,
    );
    let object = format!("s3://{}/{key}", config.bucket);
    load_validity_binding(data_dir, &object)?.context("validity binding missing")?;
    let candidate = match crate::object_storage::build_object_store(config)?
        .head(&object_store::path::Path::from(key))
        .await
    {
        Ok(metadata) => Some((object, validity.identity.clone(), metadata.size)),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(error) => return Err(error.into()),
    };
    let next = (validity.next < validity.maximum)
        .then(|| {
            validity
                .next
                .checked_add(1)
                .context("validity version overflow")
        })
        .transpose()?;
    checkpoint(data_dir, active)?;
    if let Some(candidate) = candidate {
        active.pending.push_back(candidate);
    }
    if let Some(next) = next {
        active
            .validity
            .as_mut()
            .context("validity cursor missing")?
            .next = next;
    } else {
        active.validity = None;
    }
    Ok(true)
}

async fn step_snapshot(
    active: &mut ActiveTable,
    data_dir: &Path,
    index_store: Option<&(Arc<ObjectStorageConfig>, String)>,
) -> Result<bool> {
    if let Some(source) = active.list_source.as_ref() {
        finish_writer_enumeration(
            data_dir,
            &scoped_candidate_id(
                &active.uuid,
                source,
                source,
                Some(&active.metadata_location),
            ),
        )?;
    }
    active.list_source = None;
    if let Some(id) = active.snapshots.front().copied() {
        let snapshot = active
            .loaded
            .metadata()
            .snapshot_by_id(id)
            .context("recovery snapshot missing")?;
        let identity = snapshot.manifest_list().to_owned();
        active.list_source = Some(identity.clone());
        let manifests = active.loaded.manifest_list_reader(snapshot).load().await?;
        active.manifests = manifests.consume_entries().into_iter().collect();
        active
            .pending
            .push_back((identity.clone(), identity.clone(), 0));
        enqueue_snapshot_artifacts(active, data_dir, id, &identity, index_store).await?;
        checkpoint(data_dir, active)?;
        active.snapshots.pop_front();
        return Ok(true);
    }
    Ok(false)
}

async fn start_validity_inventory(
    active: &mut ActiveTable,
    data_dir: &Path,
    segment: &str,
    identity: &str,
    index_store: Option<&(Arc<ObjectStorageConfig>, String)>,
) -> Result<()> {
    if let Some((config, prefix)) = index_store {
        let shared_uuid = active.loaded.metadata().uuid().to_string();
        let table_key = format!("{shared_uuid}/{}", active.name);
        let key = crate::shared_validity::version_key(prefix, &table_key, segment, 0);
        let object = format!("s3://{}/{key}", config.bucket);
        // Missing binding means this namespace was never safely published.
        if binding_path(data_dir, object.rsplit_once('/').context("validity key")?.0)
            .try_exists()?
        {
            let binding = load_validity_binding(data_dir, &object)?.context("validity binding")?;
            ensure!(
                binding.native_uuid == active.uuid && binding.shared_uuid == shared_uuid,
                "validity recovery ownership mismatch; protect and repair binding"
            );
            if let Some(maximum) =
                crate::shared_validity::current_version(config, prefix, &table_key, segment).await?
            {
                active.validity = Some(ActiveValidity {
                    table_key,
                    segment: segment.to_owned(),
                    identity: identity.to_owned(),
                    next: 0,
                    maximum,
                });
            }
        }
    }
    Ok(())
}

async fn enqueue_snapshot_artifacts(
    active: &mut ActiveTable,
    data_dir: &Path,
    id: i64,
    identity: &str,
    index_store: Option<&(Arc<ObjectStorageConfig>, String)>,
) -> Result<()> {
    let snapshot = active
        .loaded
        .metadata()
        .snapshot_by_id(id)
        .context("recovery snapshot missing")?;
    // Native sidecar directory is durable managed index+validity
    // inventory. Snapshot summary binds it to immutable admission;
    // current native/owned references independently veto deletion.
    if let Some(segment) = snapshot
        .summary()
        .additional_properties
        .get(PROP_SEGMENT_ID)
        .cloned()
    {
        ensure!(
            !segment.is_empty()
                && Path::new(&segment)
                    .components()
                    .all(|component| matches!(component, std::path::Component::Normal(_))),
            "invalid owned segment sidecar identity"
        );
        start_validity_inventory(active, data_dir, &segment, identity, index_store).await?;
        let sidecars = data_dir.join("tables").join(&active.name).join(segment);
        if sidecars.try_exists()? {
            active.pending.push_back((
                sidecars.to_string_lossy().into_owned(),
                identity.to_owned(),
                0,
            ));
        }
    }
    let namespace = active.loaded.identifier().namespace.to_string();
    let qualified = format!("{OWNED_CATALOG_NAME}.{namespace}.{}", active.name);
    let cached = data_dir
        .join("iceberg_startree_cache")
        .join(format!("{qualified}.{id}.startree-v1.idx"));
    if cached.try_exists()? {
        active.pending.push_back((
            cached.to_string_lossy().into_owned(),
            identity.to_owned(),
            std::fs::metadata(cached)?.len(),
        ));
    }
    if let Some((config, prefix)) = index_store {
        let key = crate::iceberg_startree::build::artifact_key(
            prefix,
            OWNED_CATALOG_NAME,
            &namespace,
            &active.name,
            id,
        );
        let store = crate::object_storage::build_object_store(config)?;
        match store
            .head(&object_store::path::Path::from(key.as_str()))
            .await
        {
            Ok(metadata) => active.pending.push_back((
                format!("s3://{}/{key}", config.bucket),
                identity.to_owned(),
                metadata.size,
            )),
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

fn step_history(
    active: &mut ActiveTable,
    data_dir: &Path,
    policy: &ReaderPolicy,
) -> Result<Option<bool>> {
    if let Some(entry) = active
        .loaded
        .metadata()
        .metadata_log()
        .get(active.history_index)
    {
        let mut queued = false;
        let historical = OwnedEnumerationScope {
            name: active.name.clone(),
            uuid: active.uuid.clone(),
            metadata_location: entry.metadata_file.clone(),
            steps: 0,
            complete: false,
        };
        let id = candidate_id(
            &historical.uuid,
            &historical.metadata_location,
            &historical.metadata_location,
        );
        let path = scope_path(data_dir, &historical);
        let existing = path.try_exists()?;
        let pending = if existing {
            let saved: OwnedEnumerationScope =
                serde_json::from_reader(std::fs::File::open(&path)?)?;
            !saved.complete || !writer_root_exists(data_dir, &id)?
        } else {
            true
        };
        if pending {
            if !existing {
                persist_scope(data_dir, &historical)?;
            }
            persist_candidate(
                data_dir,
                policy,
                &historical.uuid,
                Candidate {
                    object: historical.metadata_location.clone(),
                    identity: historical.metadata_location.clone(),
                    bytes: 0,
                    scope_key: None,
                    dependencies: vec![active.metadata_location.clone()],
                    enumeration_open: true,
                },
            )?;
            bind_writer_enumeration_scope(data_dir, &id, &scope_path(data_dir, &historical))?;
            queued = true;
        }
        checkpoint(data_dir, active)?;
        active.history_index = active
            .history_index
            .checked_add(1)
            .context("metadata history cursor overflow")?;
        return Ok(Some(queued));
    }
    Ok(None)
}

async fn step_replay_scope(
    sink: &IcebergSink,
    data_dir: &Path,
    policy: &ReaderPolicy,
    cursor: &mut OwnedRecoveryCursor,
) -> Result<bool> {
    if !cursor.replay_complete {
        if cursor.replay_scopes.is_none() {
            cursor.replay_scopes = Some(std::fs::read_dir(data_dir.join("reader-retirement"))?);
        }
        let entry = cursor.replay_scopes.as_mut().and_then(Iterator::next);
        if let Some(entry) = entry {
            let path = entry?.path();
            if path
                .extension()
                .is_some_and(|extension| extension == "scope")
            {
                let mut scope: OwnedEnumerationScope =
                    serde_json::from_reader(std::fs::File::open(path)?)?;
                let id = candidate_id(
                    &scope.uuid,
                    &scope.metadata_location,
                    &scope.metadata_location,
                );
                if !writer_root_exists(data_dir, &id)? {
                    scope.complete = false;
                    scope.steps = 0;
                    persist_scope(data_dir, &scope)?;
                }
                if !scope.complete {
                    let loaded = sink
                        .load_owned_metadata(&scope.name, &scope.metadata_location)
                        .await?;
                    ensure!(
                        ReaderPolicy::from_properties(loaded.metadata().properties())? == *policy,
                        "replayed owned scope policy mismatch"
                    );
                    persist_candidate(
                        data_dir,
                        policy,
                        &scope.uuid,
                        Candidate {
                            object: scope.metadata_location.clone(),
                            identity: scope.metadata_location.clone(),
                            bytes: 0,
                            scope_key: None,
                            dependencies: vec![],
                            enumeration_open: true,
                        },
                    )?;
                    bind_writer_enumeration_scope(
                        data_dir,
                        &candidate_id(
                            &scope.uuid,
                            &scope.metadata_location,
                            &scope.metadata_location,
                        ),
                        &scope_path(data_dir, &scope),
                    )?;
                    cursor.table = Some(activate_scope(&loaded, scope)?);
                }
            }
            return Ok(true);
        }
        cursor.replay_complete = true;
        cursor.replay_scopes = None;
        return Ok(true);
    }
    Ok(false)
}

async fn step_current_table(
    sink: &IcebergSink,
    data_dir: &Path,
    native: &Catalog,
    policy: &ReaderPolicy,
    cursor: &mut OwnedRecoveryCursor,
) -> Result<()> {
    let name = cursor.names.as_mut().and_then(VecDeque::pop_front);
    let Some(name) = name else {
        cursor.complete = true;
        return Ok(());
    };
    let loaded = sink.load_owned_table(&name).await?;
    ensure!(
        ReaderPolicy::from_properties(loaded.metadata().properties())? == *policy,
        "owned recovery reader policy mismatch"
    );
    let uuid = native.get_table(&name).map_or_else(
        || loaded.metadata().uuid().to_string(),
        |table| table.table_uuid().to_owned(),
    );
    let location = loaded.metadata_location_result()?.to_owned();
    let scope = OwnedEnumerationScope {
        name,
        uuid,
        metadata_location: location,
        steps: 0,
        complete: false,
    };
    // Scope precedes its source pin. A restart can reconstruct its original
    // metadata even after the authoritative table is superseded or dropped.
    persist_scope(data_dir, &scope)?;
    persist_candidate(
        data_dir,
        policy,
        &scope.uuid,
        Candidate {
            object: scope.metadata_location.clone(),
            identity: scope.metadata_location.clone(),
            bytes: 0,
            scope_key: None,
            dependencies: vec![],
            enumeration_open: true,
        },
    )?;
    bind_writer_enumeration_scope(
        data_dir,
        &candidate_id(
            &scope.uuid,
            &scope.metadata_location,
            &scope.metadata_location,
        ),
        &scope_path(data_dir, &scope),
    )?;
    cursor.table = Some(activate_scope(&loaded, scope)?);
    Ok(())
}

/// Durable O(1) DROP handoff. No manifest/data inventory is materialized in
/// the command; maintenance resumes this immutable metadata scope after DROP.
pub(crate) fn enqueue_owned_metadata_scope(
    table: &Table,
    data_dir: &Path,
    native_uuid: &str,
    authority: &str,
    policy: &ReaderPolicy,
) -> Result<usize> {
    ensure!(
        ReaderPolicy::from_properties(table.metadata().properties())? == *policy,
        "owned DROP policy mismatch"
    );
    let location = table.metadata_location_result()?.to_owned();
    let scope = OwnedEnumerationScope {
        name: table.identifier().name.clone(),
        uuid: native_uuid.to_owned(),
        metadata_location: location.clone(),
        steps: 0,
        complete: false,
    };
    persist_scope(data_dir, &scope)?;
    let id = candidate_id(native_uuid, &location, &location);
    ensure!(
        prepare_writer_root_with_dependencies(
            data_dir,
            RetirementRoot {
                root_id: id.clone(),
                table_uuid: native_uuid.to_owned(),
                authority: authority.to_owned(),
                identity: location.clone(),
                policy_id: policy.policy_id.clone(),
                objects: vec![location],
                state: RetirementState::Prepared,
                next_object: 0,
                retained_bytes: 0,
            },
            vec![],
            true
        )?,
        "owned DROP retirement gate is not installed"
    );
    bind_writer_enumeration_scope(data_dir, &id, &scope_path(data_dir, &scope))?;
    // A running collector may already have finished its startup inventory.
    // Re-enable lazy scope paging without discarding configured index authority.
    let mut cursors = RECOVERY
        .get_or_init(Default::default)
        .lock()
        .map_err(|error| anyhow::anyhow!("owned recovery cursors poisoned: {error}"))?;
    let cursor = cursors.entry(data_dir.to_owned()).or_default();
    cursor.complete = false;
    cursor.names = None;
    cursor.replay_complete = false;
    cursor.replay_scopes = None;
    drop(cursors);
    Ok(1)
}

fn candidate_id(uuid: &str, identity: &str, object: &str) -> String {
    format!(
        "{:x}",
        Sha256::digest(format!("{uuid}:{identity}:{object}").as_bytes())
    )
}
fn scoped_candidate_id(
    uuid: &str,
    identity: &str,
    object: &str,
    scope_key: Option<&str>,
) -> String {
    scope_key.map_or_else(
        || candidate_id(uuid, identity, object),
        |scope| candidate_id(uuid, identity, &format!("{scope}:{object}")),
    )
}
struct Candidate<'a> {
    object: String,
    identity: String,
    bytes: u64,
    scope_key: Option<&'a str>,
    dependencies: Vec<String>,
    enumeration_open: bool,
}
fn persist_candidate(
    data_dir: &Path,
    policy: &ReaderPolicy,
    uuid: &str,
    candidate: Candidate<'_>,
) -> Result<()> {
    let Candidate {
        object,
        identity,
        bytes,
        scope_key,
        dependencies,
        enumeration_open,
    } = candidate;
    let root_id = scoped_candidate_id(uuid, &identity, &object, scope_key);
    ensure!(
        prepare_writer_root_with_dependencies(
            data_dir,
            RetirementRoot {
                root_id,
                table_uuid: uuid.to_owned(),
                authority: data_dir.to_string_lossy().into_owned(),
                identity,
                policy_id: policy.policy_id.clone(),
                objects: vec![object],
                state: RetirementState::Prepared,
                next_object: 0,
                retained_bytes: bytes
            },
            dependencies,
            enumeration_open,
        )?,
        "owned recovery retirement gate is not installed"
    );
    Ok(())
}

static RECOVERY: std::sync::OnceLock<
    std::sync::Mutex<std::collections::BTreeMap<std::path::PathBuf, OwnedRecoveryCursor>>,
> = std::sync::OnceLock::new();

/// A gate reinstallation is a new writer incarnation. Preserve configured
/// stores, but rescan durable immutable scopes and authoritative roots.
pub(crate) fn reset_registered_owned_recovery(data_dir: &Path) -> Result<()> {
    let mut cursors = RECOVERY
        .get_or_init(Default::default)
        .lock()
        .map_err(|error| anyhow::anyhow!("owned recovery cursors poisoned: {error}"))?;
    if let Some(cursor) = cursors.get_mut(data_dir) {
        let index_store = cursor.index_store.take();
        *cursor = OwnedRecoveryCursor {
            index_store,
            ..Default::default()
        };
    }
    drop(cursors);
    Ok(())
}

/// Register the owned index authority before collector startup. It supplies
/// the deterministic managed artifact inventory and its physical deletion store.
pub fn register_owned_recovery_index_store(
    data_dir: &Path,
    config: Arc<ObjectStorageConfig>,
    prefix: String,
) -> Result<()> {
    let mut cursors = RECOVERY
        .get_or_init(Default::default)
        .lock()
        .map_err(|error| anyhow::anyhow!("owned recovery cursors poisoned: {error}"))?;
    let cursor = cursors.entry(data_dir.to_owned()).or_default();
    ensure!(
        !cursor.complete && cursor.names.is_none(),
        "owned index recovery authority must be registered before enumeration"
    );
    cursor.index_store = Some((config, prefix));
    drop(cursors);
    Ok(())
}

pub fn resolve_registered_index_store(
    data_dir: &Path,
    object: &str,
) -> Result<Option<Arc<ObjectStorageConfig>>> {
    let cursors = RECOVERY
        .get_or_init(Default::default)
        .lock()
        .map_err(|error| anyhow::anyhow!("owned recovery cursors poisoned: {error}"))?;
    let registered = cursors
        .get(data_dir)
        .and_then(|cursor| cursor.index_store.clone());
    drop(cursors);
    let Some((config, prefix)) = registered else {
        return Ok(None);
    };
    let Some(key) = crate::object_storage::key_from_s3_url(object, &config.bucket) else {
        return Ok(None);
    };
    let prefix = prefix.trim_matches('/');
    let owned = if prefix.is_empty() {
        format!("iceberg/{OWNED_CATALOG_NAME}/")
    } else {
        format!("{prefix}/iceberg/{OWNED_CATALOG_NAME}/")
    };
    if key.starts_with(&owned) {
        return Ok(Some(config));
    }
    if object.contains("/owned/validity/") && load_validity_binding(data_dir, object)?.is_some() {
        return Ok(Some(config));
    }
    Ok(None)
}

pub(crate) fn reconstruct_registered_owned(
    sink: &IcebergSink,
    data_dir: &Path,
    native: &Catalog,
    policy: &ReaderPolicy,
    budget: usize,
) -> Result<usize> {
    // Never retain the cursor registry mutex while journaling or awaiting
    // storage: deletion resolves an index store while holding the journal gate.
    let mut cursor = {
        let mut cursors = RECOVERY
            .get_or_init(Default::default)
            .lock()
            .map_err(|error| anyhow::anyhow!("owned recovery cursors poisoned: {error}"))?;
        cursors.remove(data_dir).unwrap_or_default()
    };
    let result = tokio::runtime::Handle::current().block_on(async {
        let validity_budget = if budget == 1 {
            usize::from(cursor.binding_turn)
        } else {
            budget / 2
        };
        cursor.binding_turn = !cursor.binding_turn;
        let recorded =
            quarantine_validity_inventory(data_dir, policy, &mut cursor, validity_budget).await?;
        let metadata = quarantine_owned_inventory(
            sink,
            data_dir,
            native,
            policy,
            &mut cursor,
            budget - validity_budget,
        )
        .await?;
        Ok(recorded + metadata)
    });
    RECOVERY
        .get_or_init(Default::default)
        .lock()
        .map_err(|error| anyhow::anyhow!("owned recovery cursors poisoned: {error}"))?
        .insert(data_dir.to_owned(), cursor);
    result
}

impl std::fmt::Debug for OwnedRecoveryCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OwnedRecoveryCursor")
            .finish_non_exhaustive()
    }
}

pub(crate) fn reconstruct_registered_native_validity(
    data_dir: &Path,
    policy: &ReaderPolicy,
    budget: usize,
) -> Result<usize> {
    let mut cursor = RECOVERY
        .get_or_init(Default::default)
        .lock()
        .map_err(|error| anyhow::anyhow!("recovery registry poisoned: {error}"))?
        .remove(data_dir)
        .unwrap_or_default();
    let result = if budget == 0 || cursor.index_store.is_none() {
        Ok(0)
    } else {
        tokio::runtime::Handle::try_current()
            .context("native validity reconstruction requires a Tokio blocking-worker runtime")
            .map(|runtime| {
                runtime.block_on(quarantine_validity_inventory(
                    data_dir,
                    policy,
                    &mut cursor,
                    budget,
                ))
            })
            .and_then(std::convert::identity)
    };
    RECOVERY
        .get_or_init(Default::default)
        .lock()
        .map_err(|error| anyhow::anyhow!("recovery registry poisoned: {error}"))?
        .insert(data_dir.to_owned(), cursor);
    result
}
/// Reconstruct every durable UUID-qualified validity inventory, including dropped
/// owned tables. Each budget step reads one binding or heads one immutable version.
pub async fn quarantine_validity_inventory(
    data_dir: &Path,
    policy: &ReaderPolicy,
    cursor: &mut OwnedRecoveryCursor,
    budget: usize,
) -> Result<usize> {
    let Some((config, prefix)) = cursor.index_store.clone() else {
        return Ok(0);
    };
    let mut recorded = 0;
    for _ in 0..budget {
        if let Some((binding, next, maximum)) = cursor.native_validity.as_ref() {
            let key = crate::shared_validity::version_key(
                &prefix,
                &format!("{}/{}", binding.shared_uuid, binding.table),
                &binding.segment,
                *next,
            );
            let object = format!("s3://{}/{key}", config.bucket);
            load_validity_binding(data_dir, &object)?.context("native validity binding")?;
            match crate::object_storage::build_object_store(&config)?
                .head(&object_store::path::Path::from(key))
                .await
            {
                Ok(metadata) => {
                    persist_candidate(
                        data_dir,
                        policy,
                        &binding.native_uuid,
                        Candidate {
                            object,
                            identity: format!(
                                "validity:{}:{}",
                                binding.native_uuid, binding.segment
                            ),
                            bytes: metadata.size,
                            scope_key: None,
                            dependencies: Vec::new(),
                            enumeration_open: false,
                        },
                    )?;
                    recorded += 1;
                }
                Err(object_store::Error::NotFound { .. }) => {}
                Err(error) => return Err(error.into()),
            }
            if next == maximum {
                cursor.native_validity = None;
            } else {
                let following = next
                    .checked_add(1)
                    .context("native validity version overflow")?;
                cursor
                    .native_validity
                    .as_mut()
                    .context("native validity cursor")?
                    .1 = following;
            }
            continue;
        }
        if cursor.native_bindings.is_none() {
            let directory = data_dir.join("reader-ownership");
            if !directory.try_exists()? {
                break;
            }
            cursor.native_bindings = Some(std::fs::read_dir(directory)?);
        }
        let Some(entry) = cursor
            .native_bindings
            .as_mut()
            .context("native binding cursor")?
            .next()
        else {
            cursor.native_bindings = None;
            break;
        };
        let path = entry?.path();
        if path
            .extension()
            .is_none_or(|extension| extension != "owner")
        {
            continue;
        }
        let binding: ValidityBinding = serde_json::from_slice(&std::fs::read(&path)?)?;
        validate_validity_binding(&binding)?;
        ensure!(
            path == binding_path(data_dir, &binding.object_prefix),
            "validity ownership filename mismatch; protect and restore binding"
        );
        let table_key = format!("{}/{}", binding.shared_uuid, binding.table);
        if let Some(maximum) =
            crate::shared_validity::current_version(&config, &prefix, &table_key, &binding.segment)
                .await?
        {
            cursor.native_validity = Some((binding, 0, maximum));
        }
    }
    Ok(recorded)
}

#[cfg(test)]
mod validity_tests {
    use super::*;
    #[tokio::test]
    async fn native_installed_gate_reconstructs_versions_and_preserves_pointer() {
        let directory = tempfile::tempdir().unwrap();
        let config = Arc::new(ObjectStorageConfig {
            endpoint: "memory://".into(),
            bucket: format!("native-validity-{}", uuid::Uuid::new_v4()),
            access_key_id: "x".into(),
            secret_access_key: "x".into(),
            region: "us-east-1".into(),
            allow_http: true,
        });
        let qualified = persist_validity_binding(
            directory.path(),
            &config,
            "idx",
            "events",
            "segment",
            "native-id",
            "native-id",
        )
        .unwrap();
        for _ in 0..2 {
            crate::shared_validity::publish_next(
                &config,
                "idx",
                &qualified,
                "segment",
                &roaring::RoaringBitmap::new(),
            )
            .await
            .unwrap();
        }
        let data_dir = directory.path().to_owned();
        let policy = ReaderPolicy::new("native-validity".into(), 1, 1003).unwrap();
        let authority = Arc::new(crate::reader_retirement::NativeRetirementAuthority {
            data_dir: data_dir.clone(),
            policy: policy.clone(),
            owned: None,
            native_remote: true,
        });
        crate::reader_retirement::install_writer_gate(&data_dir, policy.clone(), true, authority)
            .unwrap();
        register_owned_recovery_index_store(&data_dir, config.clone(), "idx".into()).unwrap();
        let worker_config = config.clone();
        tokio::task::spawn_blocking(move || {
            let mut catalog = Catalog::load(&data_dir).unwrap();
            catalog
                .create_table(
                    "events",
                    Arc::new(datafusion::arrow::datatypes::Schema::empty()),
                )
                .unwrap();
            // A new same-name UUID owns a distinct prefix and must not veto the old one.
            assert_ne!(
                catalog.get_table("events").unwrap().table_uuid(),
                "native-id"
            );
            for _ in 0..4 {
                reconstruct_registered_native_validity(&data_dir, &policy, 1).unwrap();
            }
            let journal =
                crate::reader_retirement::RetirementCatalog::open(&data_dir, policy, true).unwrap();
            assert_eq!(
                journal.roots().collect::<Result<Vec<_>>>().unwrap().len(),
                2
            );
            let collect = || {
                crate::reader_retirement::collect_writer_roots(&data_dir, &catalog, 4, |object| {
                    let key = crate::object_storage::key_from_s3_url(object, &worker_config.bucket)
                        .context("native validity deletion key")?;
                    tokio::runtime::Handle::current().block_on(
                        crate::object_storage::build_object_store(&worker_config)?
                            .delete(&object_store::path::Path::from(key)),
                    )?;
                    Ok(())
                })
                .unwrap()
            };
            assert_eq!(collect(), 0);
            std::thread::sleep(std::time::Duration::from_millis(1010));
            assert_eq!(collect(), 2);
        })
        .await
        .unwrap();
        assert_eq!(
            crate::shared_validity::current_version(&config, "idx", &qualified, "segment")
                .await
                .unwrap(),
            Some(1)
        );
        let key = crate::shared_validity::version_key("idx", &qualified, "segment", 0);
        assert!(matches!(
            crate::object_storage::build_object_store(&config)
                .unwrap()
                .head(&object_store::path::Path::from(key))
                .await,
            Err(object_store::Error::NotFound { .. })
        ));
    }
    #[tokio::test]
    async fn dropped_owned_binding_reconstructs_after_journal_loss_without_live_tables() {
        let directory = tempfile::tempdir().unwrap();
        let config = Arc::new(ObjectStorageConfig {
            endpoint: "memory://".into(),
            bucket: format!("owned-validity-{}", uuid::Uuid::new_v4()),
            access_key_id: "x".into(),
            secret_access_key: "x".into(),
            region: "us-east-1".into(),
            allow_http: true,
        });
        let qualified = persist_validity_binding(
            directory.path(),
            &config,
            "idx",
            "events",
            "segment",
            "old-native",
            "old-shared",
        )
        .unwrap();
        crate::shared_validity::publish_next(
            &config,
            "idx",
            &qualified,
            "segment",
            &roaring::RoaringBitmap::new(),
        )
        .await
        .unwrap();
        let policy = ReaderPolicy::new("owned-recovery".into(), 1, 1003).unwrap();
        let authority = Arc::new(crate::reader_retirement::NativeRetirementAuthority {
            data_dir: directory.path().to_owned(),
            policy: policy.clone(),
            owned: None,
            native_remote: true,
        });
        std::fs::create_dir_all(directory.path().join("reader-retirement")).unwrap();
        std::fs::remove_dir_all(directory.path().join("reader-retirement")).unwrap();
        crate::reader_retirement::install_writer_gate(
            directory.path(),
            policy.clone(),
            true,
            authority,
        )
        .unwrap();
        let mut cursor = OwnedRecoveryCursor::default().with_index_store(config, "idx".into());
        assert_eq!(
            quarantine_validity_inventory(directory.path(), &policy, &mut cursor, 1)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            quarantine_validity_inventory(directory.path(), &policy, &mut cursor, 1)
                .await
                .unwrap(),
            1
        );
        let journal =
            crate::reader_retirement::RetirementCatalog::open(directory.path(), policy, true)
                .unwrap();
        let roots = journal.roots().collect::<Result<Vec<_>>>().unwrap();
        assert_eq!(roots.len(), 1);
        assert_eq!(roots[0].table_uuid, "old-native");
        assert!(roots[0].objects[0].contains("/old-shared/events/segment/v0.bitmap"));
        assert_eq!(roots[0].state, RetirementState::Prepared);
    }
    #[test]
    fn parent_sync_receipt_precedes_descriptor_and_publication_success() {
        let directory = tempfile::tempdir().unwrap();
        let binding = ValidityBinding {
            table: "events".into(),
            segment: "segment".into(),
            native_uuid: "native-id".into(),
            shared_uuid: "shared-id".into(),
            object_prefix: "s3://indexes/idx/owned/validity/shared-id/events/segment".into(),
        };
        let path = binding_path(directory.path(), &binding.object_prefix);
        let mut receipts = Vec::new();
        let mut publisher_received_success = false;
        let result = persist_binding_descriptor(directory.path(), &binding, |event| {
            receipts.push(event);
            assert_eq!(event, BindingDurability::Parent);
            assert!(directory.path().join("reader-ownership").is_dir());
            assert!(!path.exists());
            assert!(!path.with_extension("owner-tmp").exists());
            anyhow::bail!("injected failure after actual parent fsync")
        });
        if result.is_ok() {
            publisher_received_success = true;
        }
        assert!(result.is_err());
        assert!(!publisher_received_success);
        assert_eq!(receipts, [BindingDurability::Parent]);
        receipts.clear();
        persist_binding_descriptor(directory.path(), &binding, |event| {
            receipts.push(event);
            match event {
                BindingDurability::Parent => assert!(!path.exists()),
                BindingDurability::Descriptor => {
                    assert!(path.with_extension("owner-tmp").is_file());
                    assert!(!path.exists());
                }
                BindingDurability::Directory => {
                    assert!(path.is_file());
                    assert!(!path.with_extension("owner-tmp").exists());
                }
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(
            receipts,
            [
                BindingDurability::Parent,
                BindingDurability::Descriptor,
                BindingDurability::Directory
            ]
        );
    }
    #[test]
    fn validity_ownership_survives_journal_loss_and_rejects_rebinding() {
        let directory = tempfile::tempdir().unwrap();
        let config = ObjectStorageConfig {
            endpoint: "memory://".into(),
            bucket: "indexes".into(),
            access_key_id: "x".into(),
            secret_access_key: "x".into(),
            region: "us-east-1".into(),
            allow_http: true,
        };
        let key = persist_validity_binding(
            directory.path(),
            &config,
            "idx",
            "events",
            "segment",
            "native-id",
            "shared-id",
        )
        .unwrap();
        assert_eq!(key, "shared-id/events");
        std::fs::create_dir_all(directory.path().join("reader-retirement")).unwrap();
        std::fs::remove_dir_all(directory.path().join("reader-retirement")).unwrap();
        let object = format!(
            "s3://indexes/{}",
            crate::shared_validity::version_key("idx", &key, "segment", 0)
        );
        let binding = load_validity_binding(directory.path(), &object)
            .unwrap()
            .unwrap();
        assert_eq!(binding.native_uuid, "native-id");
        assert!(
            persist_validity_binding(
                directory.path(),
                &config,
                "idx",
                "events",
                "segment",
                "recreated-native",
                "shared-id"
            )
            .is_err()
        );
        assert!(
            load_validity_binding(directory.path(), &object.replace("v0.bitmap", "current"))
                .is_err()
        );
        assert!(
            load_validity_binding(directory.path(), &object.replace("shared-id", "unknown-id"))
                .is_err()
        );
    }
}
