// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Phase 5c.2: shared, immutable, **versioned** validity bitmaps.
//!
//! The upsert validity bitmap (`valid_docs.bitmap`) is the one piece of owned
//! segment state that is **not rebuildable from the segment's Parquet** — it
//! encodes upsert invalidation history (which rows were superseded by a later
//! version of the same primary key). Star-tree / inverted / range sidecars can
//! always be rebuilt from the Parquet via the background indexer; the validity
//! bitmap cannot. For a stateless / multi-writer deployment where local disk is
//! a pure cache, this state must therefore live in the **shared index store**.
//!
//! This module stores it as **immutable, versioned blobs** (the Iceberg
//! deletion-vector model): an invalidation does not mutate a blob in place — it
//! writes a *new* version (the prior bitmap AND-NOT the newly-dead rows) at a
//! new key and advances a small `current` pointer. Immutability gives readers a
//! stable, cache-key-stable artifact (a new version is a new key ⇒ a clean cache
//! miss ⇒ a fresh load, never a "bytes changed under me" surprise) and lets a
//! superseded version be GC'd later without racing a reader.
//!
//! ## Concurrency (Decision C2a — PK-co-partitioning)
//!
//! Correctness here relies on **each segment's validity being mutated by exactly
//! one writer**. That holds when the Kafka topic is partitioned by the upsert
//! primary key: every version of a given key lands in one partition, owned by
//! one writer (Kafka guarantees exclusive partition ownership within a consumer
//! group), so all invalidations of a segment are performed by that one writer.
//! Under that invariant the `current` pointer has a single writer and the
//! read-modify-write in [`publish_next`] is race-free. Supporting arbitrary
//! partitioning (concurrent cross-writer invalidation of the same segment) would
//! require merging deletion vectors under OCC and is explicitly out of scope.

use futures::future::BoxFuture;
use futures::{StreamExt, TryStreamExt, stream};

use anyhow::{Context, Result};
use object_store::ObjectStoreExt as _;
use roaring::RoaringBitmap;

use crate::object_storage::{
    ObjectStorageConfig, get_object_bytes, object_exists, put_object_bytes,
};

#[async_trait::async_trait]
trait ValidityStore: std::fmt::Debug + Send + Sync {
    async fn exists(&self, key: &str) -> Result<bool>;
    async fn get(&self, key: &str) -> Result<Vec<u8>>;
    async fn put(&self, key: &str, bytes: bytes::Bytes) -> Result<()>;
}

#[async_trait::async_trait]
impl ValidityStore for ObjectStorageConfig {
    async fn exists(&self, key: &str) -> Result<bool> {
        object_exists(self, key).await
    }
    async fn get(&self, key: &str) -> Result<Vec<u8>> {
        get_object_bytes(self, key).await
    }
    async fn put(&self, key: &str, bytes: bytes::Bytes) -> Result<()> {
        let store = crate::object_storage::build_object_store(self)?;
        store
            .put(&object_store::path::Path::from(key), bytes.into())
            .await?;
        Ok(())
    }
}

/// One immutable validity generation, positionally bound to its data object.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SnapshotValidityEntry {
    pub bitmap_key: String,
    pub data_file: Option<String>,
    pub generation: u64,
}

/// A staged dirty delta. Blobs exist before the Iceberg append transaction;
/// neither compatibility pointers nor row visibility change when staging.
#[derive(Debug)]
pub struct StagedValidityDelta {
    store: std::sync::Arc<dyn ValidityStore>,
    pub(crate) prefix: std::sync::Arc<str>,
    pub(crate) table: String,
    pub(crate) changed: std::collections::BTreeMap<String, SnapshotValidityEntry>,
    new_bitmap: std::sync::Arc<crate::bitmap_journal::JournalBitmap>,
    allocator: crate::bitmap_journal::Allocator,
    _ownership: crate::bitmap_journal::Grant,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct ValidityManifest {
    format: u32,
    parent: Option<String>,
    legacy_base_snapshot: Option<i64>,
    changed: std::collections::BTreeMap<String, SnapshotValidityEntry>,
}

fn content_key(prefix: &str, table: &str, kind: &str, bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    use sha2::Digest;
    let hash = sha2::Sha256::digest(bytes);
    let prefix = prefix.trim_matches('/');
    let mut key = String::with_capacity(content_key_bytes(prefix, table, kind));
    if !prefix.is_empty() {
        key.push_str(prefix);
        key.push('/');
    }
    key.push_str("owned/validity/");
    key.push_str(table);
    key.push('/');
    key.push_str(kind);
    key.push('/');
    for byte in hash {
        key.push(char::from(HEX[usize::from(byte >> 4)]));
        key.push(char::from(HEX[usize::from(byte & 15)]));
    }
    key
}

fn content_key_bytes(prefix: &str, table: &str, kind: &str) -> usize {
    let prefix = prefix.trim_matches('/');
    prefix.len()
        + usize::from(!prefix.is_empty())
        + "owned/validity///".len()
        + table.len()
        + kind.len()
        + 64
}

// One full std BTree internal node per entry bounds even sparsely occupied
// nodes: parent/parent-index/length, eleven key/value slots and twelve edges.
const fn manifest_node_bytes() -> usize {
    3 * std::mem::size_of::<usize>()
        + 11 * (std::mem::size_of::<String>() + std::mem::size_of::<SnapshotValidityEntry>())
        + 12 * std::mem::size_of::<usize>()
}

#[derive(Debug)]
struct ValidityUpload {
    bytes: Vec<u8>,
    _grant: crate::bitmap_journal::Grant,
}
impl AsRef<[u8]> for ValidityUpload {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

const fn upload_owner_bytes() -> usize {
    // Pinned bytes::Owned<T> stores its refcount and the concrete owner.
    std::mem::size_of::<ValidityUpload>() + std::mem::size_of::<usize>()
}

fn upload_bytes(bytes: Vec<u8>, grant: crate::bitmap_journal::Grant) -> bytes::Bytes {
    bytes::Bytes::from_owner(ValidityUpload {
        bytes,
        _grant: grant,
    })
}

async fn stage_bitmap(
    store: &dyn ValidityStore,
    prefix: &str,
    table: &str,
    bitmap: &RoaringBitmap,
    allocator: &crate::bitmap_journal::Allocator,
) -> Result<String> {
    let size = bitmap.serialized_size();
    let grant = crate::bitmap_journal::reserve_seal_scratch(
        allocator,
        size.checked_add(upload_owner_bytes())
            .context("validity upload extent overflow")?,
    )?;
    let mut bytes = Vec::with_capacity(size);
    bitmap.serialize_into(&mut bytes)?;
    let key = content_key(prefix, table, "bitmaps", &bytes);
    store.put(&key, upload_bytes(bytes, grant)).await?;
    metrics::counter!("flaredb_seal_validity_staged_blobs_total").increment(1);
    Ok(key)
}

/// Unmanaged convenience API. Managed ingestion supplies its prepaid target to
/// [`stage_snapshot_validity_with_bitmap`] instead of constructing another mask.
pub async fn stage_snapshot_validity(
    config: std::sync::Arc<ObjectStorageConfig>,
    prefix: std::sync::Arc<str>,
    table: &str,
    snapshots: &[crate::bitmap_registry::ValiditySnapshot],
    catalog: &std::sync::Arc<std::sync::RwLock<crate::catalog::Catalog>>,
    new_segment: &str,
    new_rows: usize,
) -> Result<StagedValidityDelta> {
    let bitmap = crate::bitmap_journal::JournalBitmap::all_valid(new_rows, &None)?;
    stage_snapshot_validity_with_bitmap(
        config,
        prefix,
        table,
        snapshots,
        catalog,
        new_segment,
        SnapshotValidityTarget {
            bitmap,
            allocator: None,
        },
    )
    .await
}

fn staged_ownership_bytes(
    prefix: &str,
    table: &str,
    snapshots: &[crate::bitmap_registry::ValiditySnapshot],
    catalog: &crate::catalog::Catalog,
    new_segment: &str,
) -> Result<usize> {
    let metadata = catalog
        .get_table(table)
        .context("validity table missing from catalog")?;
    let mut bytes = std::mem::size_of::<StagedValidityDelta>()
        + table.len()
        + content_key_bytes(prefix, table, "manifests");
    for snapshot in snapshots {
        let segment = metadata
            .segment(&snapshot.segment_id)
            .context("dirty validity segment missing")?;
        bytes = bytes
            .checked_add(
                manifest_node_bytes()
                    + snapshot.segment_id.len()
                    + segment.parquet_location.as_ref().map_or(0, String::len)
                    + content_key_bytes(prefix, table, "bitmaps"),
            )
            .context("staged validity ownership overflow")?;
    }
    bytes
        .checked_add(
            manifest_node_bytes() + new_segment.len() + content_key_bytes(prefix, table, "bitmaps"),
        )
        .context("staged validity ownership overflow")
}

/// Prepaid resident target and the explicit working-allocation policy.
#[derive(Debug)]
pub struct SnapshotValidityTarget {
    pub bitmap: std::sync::Arc<crate::bitmap_journal::JournalBitmap>,
    pub allocator: crate::bitmap_journal::Allocator,
}

/// Stage only changed immutable generations with explicit seal-working funding.
/// The prepaid target remains owned through commit and subsequent registration.
pub async fn stage_snapshot_validity_with_bitmap(
    config: std::sync::Arc<ObjectStorageConfig>,
    prefix: std::sync::Arc<str>,
    table: &str,
    snapshots: &[crate::bitmap_registry::ValiditySnapshot],
    catalog: &std::sync::Arc<std::sync::RwLock<crate::catalog::Catalog>>,
    new_segment: &str,
    target: SnapshotValidityTarget,
) -> Result<StagedValidityDelta> {
    let SnapshotValidityTarget {
        bitmap: new_bitmap,
        allocator,
    } = target;
    let ownership = {
        let catalog = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        crate::bitmap_journal::reserve_seal_scratch(
            &allocator,
            staged_ownership_bytes(&prefix, table, snapshots, &catalog, new_segment)?,
        )?
    };
    let mut changed = std::collections::BTreeMap::new();
    for snapshot in snapshots {
        let data_file = {
            let catalog = catalog
                .read()
                .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
            catalog
                .get_table(table)
                .context("validity table missing from catalog")?
                .segment(&snapshot.segment_id)
                .context("dirty validity segment missing")?
                .parquet_location
                .clone()
        };
        let key = stage_bitmap(
            config.as_ref(),
            &prefix,
            table,
            &snapshot.bitmap,
            &allocator,
        )
        .await?;
        changed.insert(
            snapshot.segment_id.clone(),
            SnapshotValidityEntry {
                bitmap_key: key,
                data_file,
                generation: snapshot.generation,
            },
        );
    }
    let key = stage_bitmap(config.as_ref(), &prefix, table, &new_bitmap, &allocator).await?;
    changed.insert(
        new_segment.to_owned(),
        SnapshotValidityEntry {
            bitmap_key: key,
            data_file: None,
            generation: 0,
        },
    );
    Ok(StagedValidityDelta {
        store: config,
        prefix,
        table: table.to_owned(),
        changed,
        new_bitmap,
        allocator,
        _ownership: ownership,
    })
}

/// Stable non-secret identity of the required shared version's store.
#[must_use]
pub fn store_identity(config: &ObjectStorageConfig) -> String {
    format!(
        "{}|{}",
        config.endpoint.trim_end_matches('/'),
        config.bucket
    )
}

#[cfg(test)]
fn local_stage_failures() -> &'static std::sync::Mutex<std::collections::HashMap<String, usize>> {
    static FAILURES: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<String, usize>>,
    > = std::sync::OnceLock::new();
    FAILURES.get_or_init(std::sync::Mutex::default)
}

#[cfg(test)]
pub(crate) fn fail_local_stage_after(config: &ObjectStorageConfig, successes: usize) {
    local_stage_failures()
        .lock()
        .unwrap()
        .insert(store_identity(config), successes);
}

#[cfg(test)]
fn inject_local_stage_failure(config: &ObjectStorageConfig) -> Result<()> {
    let mut failures = local_stage_failures().lock().unwrap();
    let identity = store_identity(config);
    if let Some(successes) = failures.get_mut(&identity) {
        if *successes == 0 {
            failures.remove(&identity);
            anyhow::bail!("injected required shared bitmap upload failure");
        }
        *successes -= 1;
    }
    drop(failures);
    Ok(())
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct LocalStagePause {
    pub entered: tokio::sync::Notify,
    pub release: tokio::sync::Notify,
}

#[cfg(test)]
fn local_stage_pauses()
-> &'static std::sync::Mutex<std::collections::HashMap<String, std::sync::Arc<LocalStagePause>>> {
    static PAUSES: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<String, std::sync::Arc<LocalStagePause>>>,
    > = std::sync::OnceLock::new();
    PAUSES.get_or_init(std::sync::Mutex::default)
}

#[cfg(test)]
pub(crate) fn pause_next_local_stage(
    config: &ObjectStorageConfig,
) -> std::sync::Arc<LocalStagePause> {
    let pause = std::sync::Arc::new(LocalStagePause::default());
    local_stage_pauses()
        .lock()
        .unwrap()
        .insert(store_identity(config), std::sync::Arc::clone(&pause));
    pause
}

#[cfg(test)]
async fn await_local_stage_pause(config: &ObjectStorageConfig) {
    // The map lock ends before awaiting; each fixture has its own bucket key.
    let pause = local_stage_pauses()
        .lock()
        .unwrap()
        .remove(&store_identity(config));
    if let Some(pause) = pause {
        pause.entered.notify_one();
        pause.release.notified().await;
    }
}

pub(crate) async fn stage_local_version(
    config: &ObjectStorageConfig,
    prefix: &str,
    table: &str,
    reference: &crate::catalog::CommittedValidityReference,
    bitmap: &RoaringBitmap,
    allocator: &crate::bitmap_journal::Allocator,
) -> Result<crate::catalog::CommittedSharedValidityReference> {
    let bytes = bitmap.serialized_size();
    let _grant = crate::bitmap_journal::reserve(
        allocator,
        bytes
            .checked_mul(2)
            .context("shared validity staging allocation overflow")?,
    )?;
    let mut serialized = Vec::with_capacity(bytes);
    bitmap.serialize_into(&mut serialized)?;
    let key = content_key(prefix, table, "bitmaps", &serialized);
    #[cfg(test)]
    inject_local_stage_failure(config)?;
    #[cfg(test)]
    await_local_stage_pause(config).await;
    put_object_bytes(config, &key, serialized).await?;
    metrics::counter!("flaredb_seal_validity_staged_blobs_total").increment(1);
    Ok(crate::catalog::CommittedSharedValidityReference {
        store_identity: store_identity(config),
        bitmap_key: key,
        data_identity: reference.data_identity.clone(),
        generation: reference.generation,
    })
}

/// Stream one required descriptor version with admission before body reads.
///
/// It is checked against the exact local version hash;
/// no historical bitmap collection or remote deserialization is required.
pub async fn validate_local_reference(
    config: Option<&ObjectStorageConfig>,
    reference: &crate::catalog::CommittedValidityReference,
    expected_bytes: u64,
    allocator: Option<&dyn crate::bitmap_registry::BitmapAllocator>,
) -> Result<()> {
    use object_store::ObjectStoreExt as _;
    use sha2::Digest as _;
    let Some(shared) = &reference.shared else {
        return Ok(());
    };
    let config = config.context("committed validity requires configured shared storage")?;
    anyhow::ensure!(
        shared.store_identity == store_identity(config),
        "committed validity shared store changed"
    );
    anyhow::ensure!(
        shared.data_identity == reference.data_identity
            && shared.generation == reference.generation,
        "committed shared validity generation/data identity mismatch"
    );
    let store = crate::object_storage::build_object_store(config)?;
    let key = object_store::path::Path::from(shared.bitmap_key.as_str());
    let meta = store.head(&key).await?;
    anyhow::ensure!(
        meta.size == expected_bytes,
        "required shared validity extent changed"
    );
    let allocation = usize::try_from(expected_bytes)?
        .checked_mul(2)
        .context("shared validity verification allocation overflow")?;
    let _grant = allocator
        .map(|policy| policy.reserve(allocation))
        .transpose()?;
    let mut stream = store.get(&key).await?.into_stream();
    let mut hash = sha2::Sha256::new();
    let mut bytes = 0u64;
    while let Some(chunk) = stream.try_next().await? {
        bytes = bytes
            .checked_add(u64::try_from(chunk.len())?)
            .context("shared validity extent overflow")?;
        anyhow::ensure!(
            bytes <= expected_bytes,
            "required shared validity body exceeds extent"
        );
        hash.update(&chunk);
    }
    anyhow::ensure!(
        bytes == expected_bytes,
        "truncated required shared validity body"
    );
    let digest = format!("{:x}", hash.finalize());
    anyhow::ensure!(
        shared.bitmap_key.rsplit('/').next() == Some(digest.as_str()),
        "required shared validity hash mismatch"
    );
    let name = format!("validity-{digest}.bitmap");
    anyhow::ensure!(
        std::path::Path::new(&reference.bitmap_relative_path)
            .file_name()
            .and_then(|name| name.to_str())
            == Some(name.as_str()),
        "shared validity differs from committed local version"
    );
    Ok(())
}

#[derive(serde::Serialize)]
struct BoundManifest<'a> {
    format: u32,
    parent: Option<&'a str>,
    legacy_base_snapshot: Option<i64>,
    changed: BoundChanges<'a>,
}
struct BoundChanges<'a> {
    entries: &'a std::collections::BTreeMap<String, SnapshotValidityEntry>,
    new_segment: &'a str,
    data_file: &'a str,
}
impl serde::Serialize for BoundChanges<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap as _;
        #[derive(serde::Serialize)]
        struct Entry<'a> {
            bitmap_key: &'a str,
            data_file: Option<&'a str>,
            generation: u64,
        }
        let mut map = serializer.serialize_map(Some(self.entries.len()))?;
        for (id, entry) in self.entries {
            map.serialize_entry(
                id,
                &Entry {
                    bitmap_key: &entry.bitmap_key,
                    data_file: if id == self.new_segment {
                        Some(self.data_file)
                    } else {
                        entry.data_file.as_deref()
                    },
                    generation: entry.generation,
                },
            )?;
        }
        map.end()
    }
}

#[derive(Default)]
struct CountingWriter {
    bytes: usize,
}
impl std::io::Write for CountingWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(bytes.len())
            .ok_or_else(|| std::io::Error::other("validity serialization extent overflow"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
struct BoundedWriter<'a> {
    bytes: &'a mut Vec<u8>,
    capacity: usize,
}
impl std::io::Write for BoundedWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.capacity.saturating_sub(self.bytes.len()) {
            return Err(std::io::Error::other(
                "validity serialization exceeded admitted extent",
            ));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl StagedValidityDelta {
    #[cfg(test)]
    pub(crate) fn rejecting_manifest_upload(mut self) -> Self {
        #[derive(Debug)]
        struct RejectManifests(std::sync::Arc<dyn ValidityStore>);
        #[async_trait::async_trait]
        impl ValidityStore for RejectManifests {
            async fn exists(&self, key: &str) -> Result<bool> {
                self.0.exists(key).await
            }
            async fn get(&self, key: &str) -> Result<Vec<u8>> {
                self.0.get(key).await
            }
            async fn put(&self, key: &str, bytes: bytes::Bytes) -> Result<()> {
                anyhow::ensure!(
                    !key.contains("/manifests/"),
                    "injected manifest upload failure"
                );
                self.0.put(key, bytes).await
            }
        }
        self.store = std::sync::Arc::new(RejectManifests(self.store));
        self
    }

    /// Write one immutable dirty manifest. The commit caller supplies the exact
    /// new data object identity and its current parent snapshot reference.
    pub(crate) async fn write_manifest(
        &self,
        parent: Option<String>,
        legacy_base_snapshot: Option<i64>,
        new_segment: &str,
        data_file: &str,
    ) -> Result<String> {
        anyhow::ensure!(
            self.changed.contains_key(new_segment),
            "new segment missing from staged validity delta"
        );
        let manifest = BoundManifest {
            format: 1,
            parent: parent.as_deref(),
            legacy_base_snapshot,
            changed: BoundChanges {
                entries: &self.changed,
                new_segment,
                data_file,
            },
        };
        let mut counter = CountingWriter::default();
        serde_json::to_writer(&mut counter, &manifest)?;
        let grant = crate::bitmap_journal::reserve_seal_scratch(
            &self.allocator,
            counter
                .bytes
                .checked_add(upload_owner_bytes())
                .context("manifest upload extent overflow")?,
        )?;
        let mut bytes = Vec::with_capacity(counter.bytes);
        serde_json::to_writer(
            BoundedWriter {
                bytes: &mut bytes,
                capacity: counter.bytes,
            },
            &manifest,
        )?;
        let key = content_key(&self.prefix, &self.table, "manifests", &bytes);
        self.store.put(&key, upload_bytes(bytes, grant)).await?;
        Ok(key)
    }

    /// Transfer the prepaid immutable target after its durable manifest commit.
    #[must_use]
    pub fn into_new_bitmap(self) -> std::sync::Arc<crate::bitmap_journal::JournalBitmap> {
        self.new_bitmap
    }
}

/// Resolve a pinned snapshot's immutable dirty manifest chain.
///
/// This is explicit reader startup/refresh work, never writer seal bookkeeping. Newest logical
/// segment entry wins; consumers check its exact data URL before using doc IDs.
pub async fn resolve_snapshot_validity(
    config: &ObjectStorageConfig,
    manifest_key: &str,
) -> Result<std::collections::HashMap<String, SnapshotValidityEntry>> {
    let mut entries = std::collections::HashMap::new();
    let mut seen = std::collections::HashSet::new();
    let mut key = Some(manifest_key.to_owned());
    while let Some(current) = key {
        anyhow::ensure!(
            seen.insert(current.clone()),
            "cycle in validity manifest chain"
        );
        let bytes = get_object_bytes(config, &current).await?;
        let manifest: ValidityManifest = serde_json::from_slice(&bytes)?;
        anyhow::ensure!(
            manifest.format == 1,
            "unsupported validity manifest format {}",
            manifest.format
        );
        for (id, entry) in manifest.changed {
            entries.entry(id).or_insert(entry);
        }
        key = manifest.parent;
    }
    Ok(entries)
}

/// Snapshot-selected references retain their map and string reservations.
#[derive(Debug, Default)]
pub struct SnapshotValidityReferences {
    entries: crate::bitmap_journal::ChargedMap<String, SnapshotValidityEntry>,
    string_grants: Vec<crate::bitmap_journal::Grant>,
    owner_slots: crate::bitmap_journal::Grant,
}
impl std::ops::Deref for SnapshotValidityReferences {
    type Target = std::collections::HashMap<String, SnapshotValidityEntry>;
    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}
impl SnapshotValidityReferences {
    fn retain_strings(
        &mut self,
        grant: crate::bitmap_journal::Grant,
        allocator: &crate::bitmap_journal::Allocator,
    ) -> Result<()> {
        if self.string_grants.len() == self.string_grants.capacity() {
            let capacity = self
                .string_grants
                .len()
                .checked_add(1)
                .and_then(usize::checked_next_power_of_two)
                .context("validity owner capacity overflow")?
                .max(4);
            let charge = crate::bitmap_journal::reserve(
                allocator,
                capacity
                    .checked_mul(std::mem::size_of::<crate::bitmap_journal::Grant>())
                    .context("validity owner allocation overflow")?,
            )?;
            self.string_grants
                .try_reserve_exact(capacity - self.string_grants.len())?;
            self.owner_slots = charge;
        }
        self.string_grants.push(grant);
        Ok(())
    }
}

#[derive(Default)]
struct ManifestShape {
    strings: usize,
    map_entries: usize,
}
impl ManifestShape {
    fn inspect(bytes: &[u8]) -> Result<Self> {
        let mut shape = Self::default();
        let mut deserializer = serde_json::Deserializer::from_slice(bytes);
        serde::de::DeserializeSeed::deserialize(&mut shape, &mut deserializer)?;
        deserializer.end()?;
        Ok(shape)
    }
}
impl<'de> serde::de::DeserializeSeed<'de> for &mut ManifestShape {
    type Value = ();
    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        decoder: D,
    ) -> std::result::Result<(), D::Error> {
        decoder.deserialize_any(self)
    }
}
impl<'de> serde::de::Visitor<'de> for &mut ManifestShape {
    type Value = ();
    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("validity manifest JSON")
    }
    fn visit_str<E: serde::de::Error>(self, value: &str) -> std::result::Result<(), E> {
        self.strings = self
            .strings
            .checked_add(value.len())
            .ok_or_else(|| E::custom("manifest string extent overflow"))?;
        Ok(())
    }
    fn visit_bool<E: serde::de::Error>(self, _: bool) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_u64<E: serde::de::Error>(self, _: u64) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_i64<E: serde::de::Error>(self, _: i64) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_f64<E: serde::de::Error>(self, _: f64) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<(), E> {
        Ok(())
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<(), A::Error> {
        use serde::de::Error as _;
        while map.next_key_seed(&mut *self)?.is_some() {
            self.map_entries = self
                .map_entries
                .checked_add(1)
                .ok_or_else(|| A::Error::custom("manifest entry extent overflow"))?;
            map.next_value_seed(&mut *self)?;
        }
        Ok(())
    }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(
        self,
        mut sequence: A,
    ) -> std::result::Result<(), A::Error> {
        while sequence.next_element_seed(&mut *self)?.is_some() {}
        Ok(())
    }
}

async fn read_manifest_admitted(
    config: &ObjectStorageConfig,
    key: &str,
    allocator: &crate::bitmap_journal::Allocator,
) -> Result<(
    ValidityManifest,
    crate::bitmap_journal::Grant,
    crate::bitmap_journal::Grant,
)> {
    let (bytes, wire_grant) = read_body_admitted(config, key, allocator).await?;
    let allocator = allocator.clone();
    tokio::task::spawn_blocking(move || {
        // The admitted wire-sized workspace covers serde's escaped-string scratch.
        let parser_bytes = bytes
            .len()
            .checked_next_power_of_two()
            .context("manifest parser scratch extent overflow")?
            .max(8);
        let parser_peak = parser_bytes
            .checked_add(parser_bytes / 2)
            .context("manifest parser growth extent overflow")?;
        let parser = crate::bitmap_journal::reserve_transient(&allocator, parser_peak)?;
        let shape = ManifestShape::inspect(&bytes)?;
        let strings = crate::bitmap_journal::reserve(&allocator, shape.strings)?;
        let nodes = crate::bitmap_journal::reserve_transient(
            &allocator,
            shape
                .map_entries
                .checked_mul(manifest_node_bytes())
                .context("manifest node extent overflow")?,
        )?;
        let manifest: ValidityManifest = serde_json::from_slice(&bytes)?;
        drop((bytes, wire_grant, parser));
        Ok((manifest, strings, nodes))
    })
    .await
    .context("validity manifest decoder failed")?
}

async fn read_body_admitted(
    config: &ObjectStorageConfig,
    key: &str,
    allocator: &crate::bitmap_journal::Allocator,
) -> Result<(Vec<u8>, crate::bitmap_journal::Grant)> {
    use object_store::ObjectStoreExt as _;
    let store = crate::object_storage::build_object_store(config)?;
    let extent = usize::try_from(store.head(&object_store::path::Path::from(key)).await?.size)?;
    // Destination Vec and one bounded stream body may coexist.
    let grant = crate::bitmap_journal::reserve_transient(
        allocator,
        extent
            .checked_mul(2)
            .context("validity wire extent overflow")?,
    )?;
    let bytes = crate::object_storage::get_object_bytes_bounded(config, key, extent).await?;
    Ok((bytes, grant))
}

/// Hydrate the exact immutable chain with ordinary, retained reference funding.
pub async fn resolve_snapshot_validity_with_allocator(
    config: &ObjectStorageConfig,
    manifest_key: &str,
    allocator: crate::bitmap_journal::Allocator,
) -> Result<SnapshotValidityReferences> {
    let mut entries = SnapshotValidityReferences::default();
    let mut seen = crate::bitmap_journal::ChargedMap::default();
    let key_charge = crate::bitmap_journal::reserve(&allocator, manifest_key.len())?;
    let mut key = Some(manifest_key.to_owned());
    while let Some(current) = key {
        anyhow::ensure!(
            !seen.contains_key(current.as_str()),
            "cycle in validity manifest chain"
        );
        seen.admit_insert(&allocator)?;
        seen.insert(
            crate::bitmap_journal::ChargedKey::new(&current, &allocator)?,
            (),
        );
        let (manifest, strings, nodes) =
            read_manifest_admitted(config, &current, &allocator).await?;
        anyhow::ensure!(
            manifest.format == 1,
            "unsupported validity manifest format {}",
            manifest.format
        );
        entries.retain_strings(strings, &allocator)?;
        entries
            .entries
            .reserve_additional(manifest.changed.len(), &allocator)?;
        for (id, entry) in manifest.changed {
            entries.entries.entry(id).or_insert(entry);
        }
        key = manifest.parent;
        drop(nodes);
    }
    drop(key_charge);
    Ok(entries)
}

/// A decoded snapshot bitmap retains its resident allocation until registration.
#[derive(Debug)]
pub struct SnapshotBitmap {
    bitmap: RoaringBitmap,
    charge: crate::bitmap_journal::Grant,
}
impl SnapshotBitmap {
    #[must_use]
    pub fn into_parts(self) -> (RoaringBitmap, crate::bitmap_journal::Grant) {
        (self.bitmap, self.charge)
    }
}

/// Read a pinned bitmap through admitted immutable wire and decoder extents.
pub async fn fetch_snapshot_entry_with_extent(
    config: &ObjectStorageConfig,
    entry: &SnapshotValidityEntry,
    rows: usize,
    allocator: crate::bitmap_journal::Allocator,
) -> Result<SnapshotBitmap> {
    let resident_bytes = crate::bitmap_registry::bitmap_bytes_for_rows(rows)?
        .checked_add(
            std::mem::size_of::<crate::bitmap_registry::OwnedBitmap>()
                + 2 * std::mem::size_of::<usize>(),
        )
        .context("snapshot bitmap ownership extent overflow")?;
    let resident = crate::bitmap_journal::reserve(&allocator, resident_bytes)?;
    let working = crate::bitmap_journal::reserve_transient(
        &allocator,
        crate::bitmap_registry::bitmap_allocation_bound(rows)?.saturating_sub(resident_bytes),
    )?;
    let (bytes, wire) = read_body_admitted(config, &entry.bitmap_key, &allocator).await?;
    tokio::task::spawn_blocking(move || {
        let bitmap = crate::bitmap_registry::deserialize_bitmap_with_extent(&bytes, rows)?;
        drop((bytes, wire, working));
        Ok(SnapshotBitmap {
            bitmap,
            charge: resident,
        })
    })
    .await
    .context("validity bitmap decoder failed")?
}

/// Read one immutable bitmap selected by a pinned snapshot manifest.
pub async fn fetch_snapshot_entry(
    config: &ObjectStorageConfig,
    entry: &SnapshotValidityEntry,
) -> Result<RoaringBitmap> {
    let bytes = get_object_bytes(config, &entry.bitmap_key).await?;
    RoaringBitmap::deserialize_from(&bytes[..]).context("invalid snapshot-bound validity bitmap")
}

/// The object key for a specific validity version of a segment.
#[must_use]
pub fn version_key(prefix: &str, table: &str, segment_id: &str, version: u64) -> String {
    let prefix = prefix.trim_matches('/');
    let leaf = format!("owned/validity/{table}/{segment_id}/v{version}.bitmap");
    if prefix.is_empty() {
        leaf
    } else {
        format!("{prefix}/{leaf}")
    }
}

/// The object key for a segment's `current` version pointer (ASCII `u64`).
#[must_use]
pub fn pointer_key(prefix: &str, table: &str, segment_id: &str) -> String {
    let prefix = prefix.trim_matches('/');
    let leaf = format!("owned/validity/{table}/{segment_id}/current");
    if prefix.is_empty() {
        leaf
    } else {
        format!("{prefix}/{leaf}")
    }
}

/// Resolve the current validity version for a segment.
///
/// Returns `Ok(None)` only when the pointer is **genuinely absent** (the segment
/// has never had a shared validity blob published — its rows are all valid).
/// A transient store error is surfaced as `Err`, NOT swallowed as "absent":
/// mistaking a reachability failure for "no invalidations" would resurrect
/// deleted rows. (Hence the [`object_exists`] probe rather than treating a failed
/// GET as missing.)
///
/// # Errors
/// Store reachability failure, or a malformed (non-`u64`) pointer body.
pub async fn current_version(
    config: &ObjectStorageConfig,
    prefix: &str,
    table: &str,
    segment_id: &str,
) -> Result<Option<u64>> {
    current_version_in(config, prefix, table, segment_id).await
}

async fn current_version_in(
    store: &dyn ValidityStore,
    prefix: &str,
    table: &str,
    segment_id: &str,
) -> Result<Option<u64>> {
    let key = pointer_key(prefix, table, segment_id);
    if !store.exists(&key).await? {
        return Ok(None);
    }
    let bytes = store
        .get(&key)
        .await
        .with_context(|| format!("failed to read validity pointer '{key}'"))?;
    let text = std::str::from_utf8(&bytes)
        .with_context(|| format!("validity pointer '{key}' is not valid UTF-8"))?;
    let version = text
        .trim()
        .parse::<u64>()
        .with_context(|| format!("validity pointer '{key}' is not a u64: '{text}'"))?;
    Ok(Some(version))
}

/// Fetch a specific immutable validity version's bitmap.
///
/// # Errors
/// Download or deserialization failure (incl. a missing version blob).
pub async fn fetch_version(
    config: &ObjectStorageConfig,
    prefix: &str,
    table: &str,
    segment_id: &str,
    version: u64,
) -> Result<RoaringBitmap> {
    fetch_version_in(config, prefix, table, segment_id, version).await
}

async fn fetch_version_in(
    store: &dyn ValidityStore,
    prefix: &str,
    table: &str,
    segment_id: &str,
    version: u64,
) -> Result<RoaringBitmap> {
    let key = version_key(prefix, table, segment_id, version);
    let bytes = store
        .get(&key)
        .await
        .with_context(|| format!("failed to download validity blob '{key}'"))?;
    RoaringBitmap::deserialize_from(&bytes[..])
        .with_context(|| format!("failed to deserialize validity blob '{key}'"))
}

/// Fetch the current validity bitmap for a segment, or `None` when no version has
/// ever been published (all rows valid).
///
/// # Errors
/// Store reachability, pointer-parse, download, or deserialization failure.
pub async fn fetch_current(
    config: &ObjectStorageConfig,
    prefix: &str,
    table: &str,
    segment_id: &str,
) -> Result<Option<RoaringBitmap>> {
    let Some(version) = current_version(config, prefix, table, segment_id).await? else {
        return Ok(None);
    };
    fetch_version(config, prefix, table, segment_id, version)
        .await
        .map(Some)
}

/// Fetch validity with checked wire and decoder limits for a known row extent.
/// The caller reserves both byte capacity and decoder footprint before entry.
///
/// # Errors
/// Store failure, malformed pointer/bitmap, or an oversized object.
pub async fn fetch_current_with_extent(
    config: &ObjectStorageConfig,
    prefix: &str,
    table: &str,
    segment_id: &str,
    rows: usize,
    wire_capacity: usize,
) -> Result<Option<RoaringBitmap>> {
    let pointer = pointer_key(prefix, table, segment_id);
    if !object_exists(config, &pointer).await? {
        return Ok(None);
    }
    let bytes = crate::object_storage::get_object_bytes_bounded(config, &pointer, 32).await?;
    let version = std::str::from_utf8(&bytes)?.trim().parse::<u64>()?;
    drop(bytes);
    let key = version_key(prefix, table, segment_id, version);
    let bytes =
        crate::object_storage::get_object_bytes_bounded(config, &key, wire_capacity).await?;
    crate::bitmap_registry::deserialize_bitmap_with_extent(&bytes, rows).map(Some)
}

/// Publish the next immutable validity version for a segment and return the new
/// version number.
///
/// Reads the `current` pointer, writes the bitmap as a **new** version blob
/// `current + 1` (or `0` when none exists yet), then advances the pointer.
/// **Blob first, pointer second**: a crash between the two leaves the pointer at
/// the prior (still-readable) version — the lost invalidations are simply
/// re-applied when the writer re-consumes from the Kafka watermark, never a
/// dangling pointer to a missing blob.
///
/// Race-free only under the single-writer-per-segment invariant (Decision C2a;
/// see the module docs).
///
/// # Errors
/// Pointer read, blob upload, or pointer-advance failure.
pub async fn publish_next(
    config: &ObjectStorageConfig,
    prefix: &str,
    table: &str,
    segment_id: &str,
    bitmap: &RoaringBitmap,
) -> Result<u64> {
    publish_next_in(config, prefix, table, segment_id, bitmap).await
}

async fn publish_next_in(
    store: &dyn ValidityStore,
    prefix: &str,
    table: &str,
    segment_id: &str,
    bitmap: &RoaringBitmap,
) -> Result<u64> {
    let current = current_version_in(store, prefix, table, segment_id).await?;
    if let Some(version) = current
        && fetch_version_in(store, prefix, table, segment_id, version).await? == *bitmap
    {
        return Ok(version);
    }
    let next = current.map_or(Ok(0), |version| {
        version.checked_add(1).context("validity version overflow")
    })?;

    let mut buf = Vec::with_capacity(bitmap.serialized_size());
    bitmap
        .serialize_into(&mut buf)
        .context("failed to serialize validity bitmap")?;
    let blob_key = version_key(prefix, table, segment_id, next);
    store
        .put(&blob_key, buf.into())
        .await
        .with_context(|| format!("failed to upload validity blob '{blob_key}'"))?;

    let ptr_key = pointer_key(prefix, table, segment_id);
    store
        .put(&ptr_key, next.to_string().into_bytes().into())
        .await
        .with_context(|| format!("failed to advance validity pointer '{ptr_key}'"))?;

    Ok(next)
}

/// Publish captured dirty generations with bounded per-table I/O concurrency.
///
/// The writer holds the table publication gate until all generations are
/// acknowledged, preventing an older publisher or compaction overtaking it.
pub async fn publish_snapshots(
    config: &ObjectStorageConfig,
    prefix: &str,
    table: &str,
    snapshots: &[crate::bitmap_registry::ValiditySnapshot],
) -> Result<()> {
    let mut pending: Vec<BoxFuture<'_, Result<()>>> = Vec::with_capacity(snapshots.len());
    for snapshot in snapshots {
        pending.push(Box::pin(async move {
            publish_next(
                config,
                prefix,
                table,
                &snapshot.segment_id,
                &snapshot.bitmap,
            )
            .await?;
            metrics::counter!("flaredb_seal_validity_publications_total").increment(1);
            Ok::<_, anyhow::Error>(())
        }));
    }
    stream::iter(pending)
        .buffer_unordered(8)
        .try_collect::<Vec<_>>()
        .await?;
    Ok(())
}

/// Publish a new immutable validity version for each just-flushed segment.
///
/// Called from the ingestion flush path after the local `valid_docs.bitmap` is
/// written, so the non-rebuildable validity is also durable in the shared store.
/// Best-effort is NOT acceptable here (a silently-dropped invalidation resurrects
/// deleted rows): any failure propagates, failing the flush so it is retried —
/// the same fail-loud policy the segment Parquet upload already uses.
///
/// # Errors
/// The first segment whose version fails to publish (the error names it).
pub async fn publish_flushed<B: std::borrow::Borrow<RoaringBitmap> + Sync>(
    config: &ObjectStorageConfig,
    prefix: &str,
    table: &str,
    flushed: &[(String, B)],
) -> Result<()> {
    for (segment_id, bitmap) in flushed {
        publish_next(config, prefix, table, segment_id, bitmap.borrow())
            .await
            .with_context(|| {
                format!("failed to publish shared validity for segment '{segment_id}'")
            })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An in-memory object store config (`memory://`) — container-free.
    ///
    /// `build_object_store` caches one global `InMemory` per store-cache key
    /// (which includes the bucket), so each test passes a **unique bucket** to
    /// get an isolated store and avoid cross-test key collisions.
    fn memory_store(bucket: &str) -> ObjectStorageConfig {
        ObjectStorageConfig {
            endpoint: "memory://".to_owned(),
            bucket: bucket.to_owned(),
            access_key_id: "x".to_owned(),
            secret_access_key: "x".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        }
    }

    fn all_valid(n: u32) -> RoaringBitmap {
        let mut bm = RoaringBitmap::new();
        bm.insert_range(0..n);
        bm
    }

    const PREFIX: &str = "flaredb-index";
    const TABLE: &str = "events";
    const SEG: &str = "events__p0__o100";

    #[tokio::test]
    async fn absent_pointer_is_none_not_error() {
        let cfg = memory_store("t-absent");
        assert_eq!(
            current_version(&cfg, PREFIX, TABLE, SEG).await.unwrap(),
            None,
            "a segment with no published validity must resolve to None (all rows valid)"
        );
        assert!(
            fetch_current(&cfg, PREFIX, TABLE, SEG)
                .await
                .unwrap()
                .is_none(),
            "fetch_current must be None when nothing was ever published"
        );
    }

    #[tokio::test]
    async fn publish_then_fetch_round_trip() {
        let cfg = memory_store("t-roundtrip");
        let v0 = publish_next(&cfg, PREFIX, TABLE, SEG, &all_valid(100))
            .await
            .unwrap();
        assert_eq!(v0, 0, "first published version is 0");
        assert_eq!(
            current_version(&cfg, PREFIX, TABLE, SEG).await.unwrap(),
            Some(0)
        );
        let got = fetch_current(&cfg, PREFIX, TABLE, SEG)
            .await
            .unwrap()
            .expect("a version exists");
        assert_eq!(got.len(), 100, "round-tripped bitmap must match");
    }

    /// The headline contract: an invalidation produces a NEW immutable version
    /// = prior AND-NOT the dead rows; the prior version is untouched; the pointer
    /// advances; a fresh reader (no local state) reconstructs exactly the current
    /// validity.
    #[tokio::test]
    async fn invalidation_creates_new_immutable_version() {
        let cfg = memory_store("t-invalidation");
        // v0: all 100 rows valid.
        publish_next(&cfg, PREFIX, TABLE, SEG, &all_valid(100))
            .await
            .unwrap();

        // Invalidate rows 5 and 42 → v1 = v0 AND-NOT {5,42}.
        let mut v1_bitmap = all_valid(100);
        v1_bitmap.remove(5);
        v1_bitmap.remove(42);
        let v1 = publish_next(&cfg, PREFIX, TABLE, SEG, &v1_bitmap)
            .await
            .unwrap();
        assert_eq!(v1, 1, "second published version is 1");
        assert_eq!(
            current_version(&cfg, PREFIX, TABLE, SEG).await.unwrap(),
            Some(1),
            "pointer must advance to the new version"
        );

        // v0 is immutable: it still has all 100 rows.
        let v0_readback = fetch_version(&cfg, PREFIX, TABLE, SEG, 0).await.unwrap();
        assert_eq!(v0_readback.len(), 100, "v0 must be untouched (immutable)");
        assert!(v0_readback.contains(5) && v0_readback.contains(42));

        // A fresh reader resolves current (v1) and sees the dead rows dropped.
        let current = fetch_current(&cfg, PREFIX, TABLE, SEG)
            .await
            .unwrap()
            .expect("current exists");
        assert_eq!(current.len(), 98, "two rows invalidated");
        assert!(!current.contains(5), "row 5 must be invalidated in v1");
        assert!(!current.contains(42), "row 42 must be invalidated in v1");
        assert!(current.contains(6), "untouched rows stay valid");
    }

    /// Versions are independent per segment (the key scheme isolates them).
    #[tokio::test]
    async fn versions_are_isolated_per_segment() {
        let cfg = memory_store("t-isolation");
        publish_next(&cfg, PREFIX, TABLE, "events__p0__o0", &all_valid(10))
            .await
            .unwrap();
        publish_next(&cfg, PREFIX, TABLE, "events__p1__o0", &all_valid(20))
            .await
            .unwrap();
        // Advancing one segment does not affect the other's pointer.
        publish_next(&cfg, PREFIX, TABLE, "events__p0__o0", &all_valid(9))
            .await
            .unwrap();
        assert_eq!(
            current_version(&cfg, PREFIX, TABLE, "events__p0__o0")
                .await
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            current_version(&cfg, PREFIX, TABLE, "events__p1__o0")
                .await
                .unwrap(),
            Some(0),
            "the other segment's pointer is independent"
        );
    }

    /// `publish_flushed` publishes one version per flushed segment; a fresh
    /// reader reconstructs each segment's current validity. Models the flush →
    /// shared-store → failover-recovery round trip at the seam level.
    #[tokio::test]
    async fn publish_flushed_round_trips_each_segment() {
        let cfg = memory_store("t-flushed");
        let mut s1 = all_valid(50);
        s1.remove(7); // an invalidation in segment 1
        let flushed = vec![
            ("events__p0__o0".to_owned(), all_valid(30)),
            ("events__p0__o30".to_owned(), s1),
        ];
        publish_flushed(&cfg, PREFIX, TABLE, &flushed)
            .await
            .unwrap();

        let seg0 = fetch_current(&cfg, PREFIX, TABLE, "events__p0__o0")
            .await
            .unwrap()
            .expect("seg0 published");
        assert_eq!(seg0.len(), 30);
        let seg1 = fetch_current(&cfg, PREFIX, TABLE, "events__p0__o30")
            .await
            .unwrap()
            .expect("seg1 published");
        assert_eq!(
            seg1.len(),
            49,
            "seg1's invalidation is durable in the shared store"
        );
        assert!(!seg1.contains(7));
    }

    #[test]
    fn key_scheme_is_stable_and_prefixed() {
        assert_eq!(
            version_key("flaredb-index", "events", "events__p0__o100", 3),
            "flaredb-index/owned/validity/events/events__p0__o100/v3.bitmap"
        );
        assert_eq!(
            pointer_key("flaredb-index", "events", "events__p0__o100"),
            "flaredb-index/owned/validity/events/events__p0__o100/current"
        );
        // Empty prefix is tolerated (no leading slash).
        assert_eq!(
            version_key("", "events", "seg", 0),
            "owned/validity/events/seg/v0.bitmap"
        );
    }
    #[derive(Debug, Default)]
    struct FaultStore {
        values: std::sync::Mutex<std::collections::HashMap<String, Vec<u8>>>,
        calls: std::sync::atomic::AtomicUsize,
        fail_at: std::sync::atomic::AtomicUsize,
    }

    impl FaultStore {
        fn operation(&self) -> Result<()> {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            anyhow::ensure!(
                call != self.fail_at.load(std::sync::atomic::Ordering::SeqCst),
                "injected remote phase failure"
            );
            Ok(())
        }
        fn fail_after(&self, operations: usize) {
            self.fail_at.store(
                self.calls.load(std::sync::atomic::Ordering::SeqCst) + operations,
                std::sync::atomic::Ordering::SeqCst,
            );
        }
    }

    #[async_trait::async_trait]
    impl ValidityStore for FaultStore {
        async fn exists(&self, key: &str) -> Result<bool> {
            self.operation()?;
            Ok(self.values.lock().unwrap().contains_key(key))
        }
        async fn get(&self, key: &str) -> Result<Vec<u8>> {
            self.operation()?;
            self.values
                .lock()
                .unwrap()
                .get(key)
                .cloned()
                .context("missing object")
        }
        async fn put(&self, key: &str, bytes: bytes::Bytes) -> Result<()> {
            self.operation()?;
            self.values
                .lock()
                .unwrap()
                .insert(key.to_owned(), bytes.to_vec());
            Ok(())
        }
    }

    #[tokio::test]
    async fn every_remote_phase_failure_preserves_readable_pointer_and_retry_is_idempotent() {
        // Existing pointer: HEAD, pointer GET, current bitmap GET, blob PUT,
        // pointer PUT. Fail each phase independently on the real publish logic.
        for phase in 1..=5 {
            let store = FaultStore::default();
            let old = all_valid(10);
            assert_eq!(
                publish_next_in(&store, PREFIX, TABLE, SEG, &old)
                    .await
                    .unwrap(),
                0
            );
            let mut changed = old.clone();
            changed.remove(5);
            store.fail_after(phase);
            assert!(
                publish_next_in(&store, PREFIX, TABLE, SEG, &changed)
                    .await
                    .is_err()
            );
            let version = current_version_in(&store, PREFIX, TABLE, SEG)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(version, 0, "failure must not advance current pointer");
            assert_eq!(
                fetch_version_in(&store, PREFIX, TABLE, SEG, version)
                    .await
                    .unwrap(),
                old
            );
            assert_eq!(
                publish_next_in(&store, PREFIX, TABLE, SEG, &changed)
                    .await
                    .unwrap(),
                1
            );
            assert_eq!(
                fetch_version_in(&store, PREFIX, TABLE, SEG, 1)
                    .await
                    .unwrap(),
                changed
            );
            let object_count = store.values.lock().unwrap().len();
            assert_eq!(
                publish_next_in(&store, PREFIX, TABLE, SEG, &changed)
                    .await
                    .unwrap(),
                1
            );
            assert_eq!(
                store.values.lock().unwrap().len(),
                object_count,
                "retry must not add another version"
            );
        }
    }
    #[tokio::test]
    async fn charged_manifest_roundtrip_retains_target_and_reference_owners() {
        use crate::cache_memory_pool::SharedCacheMemoryPool;
        use std::sync::Arc;
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(8 << 20, 0, 1 << 20).unwrap());
        let bitmap_registry = crate::bitmap_registry::new_bitmap_registry();
        crate::bitmap_registry::configure_memory(&bitmap_registry, Arc::clone(&pool)).unwrap();
        let registry_owner_bytes = pool.snapshot().total_bytes;
        assert!(registry_owner_bytes > 0);
        let allocator = crate::bitmap_registry::allocator(&bitmap_registry).unwrap();
        let config = Arc::new(memory_store("charged-snapshot-validity"));
        let directory = tempfile::tempdir().unwrap();
        let mut catalog = crate::catalog::Catalog::load(directory.path()).unwrap();
        catalog
            .create_table(
                TABLE,
                Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            )
            .unwrap();
        let catalog = Arc::new(std::sync::RwLock::new(catalog));
        let bitmap = crate::bitmap_journal::JournalBitmap::all_valid(10, &allocator).unwrap();
        let target = Arc::downgrade(&bitmap);
        let delta = stage_snapshot_validity_with_bitmap(
            Arc::clone(&config),
            Arc::from(PREFIX),
            TABLE,
            &[],
            &catalog,
            "quoted\"segment",
            SnapshotValidityTarget {
                bitmap,
                allocator: allocator.clone(),
            },
        )
        .await
        .unwrap();
        assert!(pool.snapshot().seal_scratch_bytes > 0);
        let manifest = delta
            .write_manifest(None, None, "quoted\"segment", "s3://bucket/escaped\"path")
            .await
            .unwrap();
        let bitmap = delta.into_new_bitmap();
        assert!(Arc::ptr_eq(&target.upgrade().unwrap(), &bitmap));
        assert!(
            pool.snapshot().seal_scratch_bytes > 0,
            "in-memory backend pins uploaded payload owners"
        );
        let entries =
            resolve_snapshot_validity_with_allocator(&config, &manifest, allocator.clone())
                .await
                .unwrap();
        assert_eq!(
            entries["quoted\"segment"].data_file.as_deref(),
            Some("s3://bucket/escaped\"path")
        );
        let decoded =
            fetch_snapshot_entry_with_extent(&config, &entries["quoted\"segment"], 10, allocator)
                .await
                .unwrap();
        let (decoded, charge) = decoded.into_parts();
        crate::object_storage::delete_object(&config, &manifest)
            .await
            .unwrap();
        crate::object_storage::delete_object(&config, &entries["quoted\"segment"].bitmap_key)
            .await
            .unwrap();
        assert_eq!(pool.snapshot().seal_scratch_bytes, 0);
        assert_eq!(decoded.len(), 10);
        assert!(charge.is_some());
        drop((decoded, charge, bitmap));
        assert!(
            pool.snapshot().metadata_bytes > 0,
            "pinned references retain their string/map owners"
        );
        drop(entries);
        // The registry still owns its configured allocator's Arc/header grant.
        assert_eq!(pool.snapshot().total_bytes, registry_owner_bytes);
        drop(bitmap_registry);
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[tokio::test]
    async fn staging_denial_releases_prepaid_target_without_publishing() {
        use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerMemoryKind};
        use std::sync::Arc;
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(1 << 20, 0, 128).unwrap());
        let bitmap_registry = crate::bitmap_registry::new_bitmap_registry();
        crate::bitmap_registry::configure_memory(&bitmap_registry, Arc::clone(&pool)).unwrap();
        let registry_owner_bytes = pool.snapshot().total_bytes;
        assert!(registry_owner_bytes > 0);
        let allocator = crate::bitmap_registry::allocator(&bitmap_registry).unwrap();
        let bitmap = crate::bitmap_journal::JournalBitmap::all_valid(10, &allocator).unwrap();
        let target = Arc::downgrade(&bitmap);
        let occupied = pool
            .try_reserve(WorkerMemoryKind::QueryScratch, pool.available_bytes())
            .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let mut catalog = crate::catalog::Catalog::load(directory.path()).unwrap();
        catalog
            .create_table(
                TABLE,
                Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            )
            .unwrap();
        let catalog = Arc::new(std::sync::RwLock::new(catalog));
        let config = Arc::new(memory_store("denied-charged-snapshot"));
        let denied = stage_snapshot_validity_with_bitmap(
            config,
            Arc::from(PREFIX),
            TABLE,
            &[],
            &catalog,
            "new",
            SnapshotValidityTarget { bitmap, allocator },
        )
        .await;
        assert!(denied.is_err());
        assert!(target.upgrade().is_none());
        assert_eq!(pool.snapshot().seal_scratch_bytes, 0);
        drop(occupied);
        // The registry still owns its configured allocator's Arc/header grant.
        assert_eq!(pool.snapshot().total_bytes, registry_owner_bytes);
        drop(bitmap_registry);
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[tokio::test]
    async fn immutable_manifest_chain_keeps_retained_snapshot_generations() {
        let config = std::sync::Arc::new(memory_store("snapshot-validity-retained"));
        let directory = tempfile::tempdir().unwrap();
        let mut catalog = crate::catalog::Catalog::load(directory.path()).unwrap();
        catalog
            .create_table(
                TABLE,
                std::sync::Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            )
            .unwrap();
        let catalog = std::sync::Arc::new(std::sync::RwLock::new(catalog));
        let first = stage_snapshot_validity(
            std::sync::Arc::clone(&config),
            std::sync::Arc::from(PREFIX),
            TABLE,
            &[],
            &catalog,
            "old",
            10,
        )
        .await
        .unwrap();
        let old_manifest = first
            .write_manifest(None, None, "old", "s3://bucket/old-original")
            .await
            .unwrap();
        assert_eq!(
            current_version(&config, PREFIX, TABLE, "old")
                .await
                .unwrap(),
            None,
            "staging must not change active pointers"
        );
        let second = stage_snapshot_validity(
            std::sync::Arc::clone(&config),
            std::sync::Arc::from(PREFIX),
            TABLE,
            &[],
            &catalog,
            "new",
            7,
        )
        .await
        .unwrap();
        let new_manifest = second
            .write_manifest(
                Some(old_manifest.clone()),
                None,
                "new",
                "s3://bucket/new-original",
            )
            .await
            .unwrap();
        let old = resolve_snapshot_validity(&config, &old_manifest)
            .await
            .unwrap();
        let new = resolve_snapshot_validity(&config, &new_manifest)
            .await
            .unwrap();
        assert_eq!(old.len(), 1);
        assert_eq!(new.len(), 2);
        assert_eq!(
            old["old"].data_file.as_deref(),
            Some("s3://bucket/old-original")
        );
        assert_eq!(
            fetch_snapshot_entry(&config, &old["old"])
                .await
                .unwrap()
                .len(),
            10
        );
        assert_eq!(
            fetch_snapshot_entry(&config, &new["new"])
                .await
                .unwrap()
                .len(),
            7
        );
        let repeated = second
            .write_manifest(Some(old_manifest), None, "new", "s3://bucket/new-original")
            .await
            .unwrap();
        assert_eq!(
            repeated, new_manifest,
            "retry deterministically reuses immutable manifest identity"
        );
    }
}
