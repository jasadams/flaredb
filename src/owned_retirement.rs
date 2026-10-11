//! Owned Iceberg authoritative reachability for the storage retirement gate.
//!
//! Historical snapshots listed in metadata do not define CURRENT and never
//! reset H. Branches, tags, and explicit retention policies veto independently.
use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use iceberg::spec::SnapshotRef;
use iceberg::table::Table;
use sha2::{Digest as _, Sha256};

use crate::iceberg_sink::IcebergSink;
use crate::read_lifetime::ReaderPolicy;
use crate::reader_retirement::{
    AuthorityObservation, RetirementAuthority, RetirementRoot, RetirementState,
};

#[derive(Debug)]
pub struct OwnedRetirementAuthority {
    pub sink: Arc<IcebergSink>,
    pub policy: ReaderPolicy,
}

impl RetirementAuthority for OwnedRetirementAuthority {
    fn reconstruct(
        &self,
        data_dir: &std::path::Path,
        native: &crate::catalog::Catalog,
        budget: usize,
    ) -> Result<usize> {
        crate::owned_recovery::reconstruct_registered_owned(
            &self.sink,
            data_dir,
            native,
            &self.policy,
            budget,
        )
    }
    fn expire_eligible(
        &self,
        root: &RetirementRoot,
        _catalog: &crate::catalog::Catalog,
    ) -> Result<()> {
        tokio::runtime::Handle::current().block_on(self.expire_unlocked(root))
    }
    fn maintenance_guard(&self) -> Result<Option<Box<dyn Send>>> {
        let gate = self.sink.maintenance_gate();
        let guard = tokio::runtime::Handle::current().block_on(gate.lock_owned());
        Ok(Some(Box::new(guard)))
    }
    fn observe(
        &self,
        root: &RetirementRoot,
        native: &crate::catalog::Catalog,
    ) -> Result<AuthorityObservation> {
        native.ensure_publication_ready()?;
        tokio::runtime::Handle::current().block_on(self.observe_unlocked(root))
    }
}

impl OwnedRetirementAuthority {
    pub async fn observe_owned(&self, root: &RetirementRoot) -> Result<AuthorityObservation> {
        let serialization = self.sink.maintenance_gate();
        let _maintenance = serialization.lock().await;
        self.observe_unlocked(root).await
    }

    async fn expire_unlocked(&self, root: &RetirementRoot) -> Result<()> {
        for name in self.sink.list_owned_tables().await? {
            let table = self.sink.load_owned_table(&name).await?;
            ensure!(
                ReaderPolicy::from_properties(table.metadata().properties())? == self.policy,
                "owned snapshot expiration policy mismatch"
            );
            let retained = retained_snapshot_ids(&table)?;
            // Only a root bound to the exact immutable manifest-list proves
            // snapshot H eligibility. A data object shared across snapshots
            // cannot donate its hold to a different snapshot.
            let eligible: Vec<_> = table
                .metadata()
                .snapshots()
                .filter(|snapshot| {
                    same_object(&root.identity, snapshot.manifest_list())
                        && !retained.contains(&snapshot.snapshot_id())
                })
                .map(|snapshot| snapshot.snapshot_id())
                .collect();
            if !eligible.is_empty() {
                self.sink
                    .expire_owned_snapshot_ids(&table, &eligible)
                    .await?;
            }
        }
        Ok(())
    }

    async fn observe_unlocked(&self, root: &RetirementRoot) -> Result<AuthorityObservation> {
        let mut observation = AuthorityObservation {
            table_uuid: root.table_uuid.clone(),
            authority: root.authority.clone(),
            policy: Some(self.policy.clone()),
            current: false,
            retained_reference: false,
            active_staging: false,
        };
        let validity = crate::owned_recovery::validity_binding_for_root(root)?;
        // A fresh namespace listing is also required for DROP/recreate and
        // aliases: a native removal alone cannot prove owned unreachability.
        for name in self.sink.list_owned_tables().await? {
            let table = self.sink.load_owned_table(&name).await?;
            let advertised = ReaderPolicy::from_properties(table.metadata().properties())?;
            ensure!(
                advertised == self.policy,
                "owned table '{name}' reader policy differs from collector"
            );
            if table
                .metadata_location()
                .is_some_and(|location| root_contains(root, location))
            {
                observation.current = true;
            }
            if table
                .metadata()
                .metadata_log()
                .iter()
                .any(|entry| root_contains(root, &entry.metadata_file))
            {
                observation.retained_reference = true;
            }
            if let Some(current) = table.metadata().current_snapshot()
                && snapshot_references_root(&table, current, root, validity.as_ref()).await?
            {
                observation.current = true;
            }
            // Listed historical snapshots remain admissible for time travel.
            // Their membership vetoes deletion but does not reset the H clock;
            // expiration publishes their removal only after explicit H eligibility.
            for snapshot in table.metadata().snapshots() {
                if Some(snapshot.snapshot_id()) == table.metadata().current_snapshot_id() {
                    continue;
                }
                if snapshot_references_root(&table, snapshot, root, validity.as_ref()).await? {
                    observation.retained_reference = true;
                }
            }
        }
        Ok(observation)
    }
}

fn canonical_object(location: &str) -> &str {
    location.strip_prefix("file://").unwrap_or(location)
}
fn same_object(left: &str, right: &str) -> bool {
    let left = canonical_object(left);
    let right = canonical_object(right);
    left == right
        || left
            .strip_prefix("s3a://")
            .is_some_and(|suffix| right.strip_prefix("s3://") == Some(suffix))
        || right
            .strip_prefix("s3a://")
            .is_some_and(|suffix| left.strip_prefix("s3://") == Some(suffix))
}
fn root_contains(root: &RetirementRoot, location: &str) -> bool {
    same_object(&root.identity, location)
        || root
            .objects
            .iter()
            .any(|object| same_object(object, location))
}

async fn snapshot_references_root(
    table: &Table,
    snapshot: &SnapshotRef,
    root: &RetirementRoot,
    validity: Option<&crate::owned_recovery::ValidityBinding>,
) -> Result<bool> {
    if root_contains(root, snapshot.manifest_list()) {
        return Ok(true);
    }
    let manifests = table.manifest_list_reader(snapshot).load().await?;
    let files: Vec<_> = manifests.consume_entries().into_iter().collect();
    for file in files {
        if root_contains(root, &file.manifest_path) {
            return Ok(true);
        }
        let manifest = table.manifest_reader().read(&file).await?;
        // Both data and delete manifests are visited, preserving retained
        // snapshot delete semantics without relying on a data-only scan.
        if manifest.entries().iter().any(|entry| {
            entry.is_alive()
                && (root_contains(root, entry.data_file().file_path())
                    || validity.is_some_and(|binding| {
                        table.metadata().uuid().to_string() == binding.shared_uuid
                            && entry
                                .data_file()
                                .file_path()
                                .rsplit('/')
                                .next()
                                .is_some_and(|name| {
                                    name.starts_with(&format!("{}-", binding.segment))
                                })
                    }))
        }) {
            return Ok(true);
        }
    }
    Ok(false)
}

const DEFAULT_SNAPSHOT_AGE_MS: i64 = 5 * 24 * 60 * 60 * 1000;
fn retained_snapshot_ids(table: &Table) -> Result<BTreeSet<i64>> {
    let metadata = table.metadata();
    let properties = metadata.properties();
    let age = properties
        .get("history.expire.max-snapshot-age-ms")
        .map(|value| value.parse::<i64>())
        .transpose()
        .context("invalid snapshot retention age")?
        .unwrap_or(DEFAULT_SNAPSHOT_AGE_MS);
    ensure!(age > 0, "snapshot retention age must be positive");
    let minimum = properties
        .get("history.expire.min-snapshots-to-keep")
        .map(|value| value.parse::<usize>())
        .transpose()
        .context("invalid minimum retained snapshots")?
        .unwrap_or(1);
    ensure!(minimum > 0, "minimum retained snapshots must be positive");
    // UTC evaluates only the pre-existing retention veto. H comes exclusively
    // from the journal's process-monotonic, incarnation-bound elapsed hold.
    let now = chrono::Utc::now().timestamp_millis();
    let cutoff = now
        .checked_sub(age)
        .context("snapshot retention cutoff overflow")?;
    let mut retained: BTreeSet<_> = metadata
        .snapshots()
        .filter(|snapshot| snapshot.timestamp_ms() >= cutoff)
        .map(|snapshot| snapshot.snapshot_id())
        .collect();
    if let Some(id) = metadata.current_snapshot_id() {
        retain_ancestors(table, id, minimum, cutoff, &mut retained)?;
    }
    let serialized = serde_json::to_value(metadata)?;
    if let Some(refs) = serialized
        .get("refs")
        .and_then(serde_json::Value::as_object)
    {
        for reference in refs.values() {
            let id = reference
                .get("snapshot-id")
                .and_then(serde_json::Value::as_i64)
                .context("invalid retained reference")?;
            retained.insert(id); // Explicit refs never age out in this narrow gate.
            if reference.get("type").and_then(serde_json::Value::as_str) == Some("branch") {
                let count = reference
                    .get("min-snapshots-to-keep")
                    .and_then(serde_json::Value::as_u64)
                    .map(usize::try_from)
                    .transpose()?
                    .unwrap_or(minimum);
                ensure!(
                    count > 0,
                    "branch minimum retained snapshots must be positive"
                );
                let branch_age = reference
                    .get("max-snapshot-age-ms")
                    .and_then(serde_json::Value::as_i64)
                    .unwrap_or(age);
                ensure!(
                    branch_age > 0,
                    "branch snapshot retention age must be positive"
                );
                let branch_cutoff = now
                    .checked_sub(branch_age)
                    .context("branch retention cutoff overflow")?
                    .min(cutoff);
                retain_ancestors(table, id, count, branch_cutoff, &mut retained)?;
            }
        }
    }
    Ok(retained)
}
fn retain_ancestors(
    table: &Table,
    head: i64,
    minimum: usize,
    cutoff: i64,
    retained: &mut BTreeSet<i64>,
) -> Result<()> {
    let mut id = Some(head);
    let mut count = 0usize;
    let mut visited = BTreeSet::new();
    while let Some(current) = id {
        ensure!(visited.insert(current), "cycle in snapshot ancestry");
        let Some(snapshot) = table.metadata().snapshot_by_id(current) else {
            break;
        };
        if count < minimum || snapshot.timestamp_ms() >= cutoff {
            retained.insert(current);
        }
        count = count.checked_add(1).context("snapshot ancestry overflow")?;
        id = snapshot.parent_snapshot_id();
    }
    Ok(())
}

/// Durable DROP root captured before shared-catalog removal. Metadata is an
///
/// An immutable reachability descriptor; deletion pages are enumerated from that
/// captured Table, never from a subsequent latest table load.
pub fn owned_metadata_root(
    table: &Table,
    native_uuid: &str,
    authority: &str,
    policy: &ReaderPolicy,
) -> Result<RetirementRoot> {
    let advertised = ReaderPolicy::from_properties(table.metadata().properties())?;
    ensure!(advertised == *policy, "owned DROP reader policy mismatch");
    let location = table.metadata_location_result()?.to_owned();
    let root_id = format!(
        "{:x}",
        Sha256::digest(format!("{native_uuid}:{location}").as_bytes())
    );
    Ok(RetirementRoot {
        root_id,
        table_uuid: native_uuid.to_owned(),
        authority: authority.to_owned(),
        identity: location.clone(),
        policy_id: policy.policy_id.clone(),
        objects: vec![location],
        state: RetirementState::Prepared,
        next_object: 0,
        retained_bytes: 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn retention_table(properties: serde_json::Value, refs: serde_json::Value) -> Table {
        let mut value:serde_json::Value=serde_json::from_str(include_str!("../vendor/iceberg-rust/crates/iceberg/testdata/table_metadata/TableMetadataV2ValidMinimal.json")).unwrap();
        let now = chrono::Utc::now().timestamp_millis();
        let old = now - DEFAULT_SNAPSHOT_AGE_MS - 86400 * 1000;
        let snapshots:Vec<_>=(1..=4).map(|id| {
            let mut snapshot=serde_json::json!({"snapshot-id":id,"sequence-number":id,"timestamp-ms":if id==4 { now } else { old },"manifest-list":format!("s3://bucket/snapshot-{id}.avro"),"summary":{"operation":"append"},"schema-id":0});
            if id>1 {snapshot["parent-snapshot-id"]=serde_json::json!(if id==4 {2} else {id-1});}
            snapshot
        }).collect();
        value["last-sequence-number"] = serde_json::json!(4);
        value["current-snapshot-id"] = serde_json::json!(3);
        value["snapshots"] = serde_json::json!(snapshots);
        value["properties"] = properties;
        value["refs"] = refs;
        let metadata: iceberg::spec::TableMetadata = serde_json::from_value(value).unwrap();
        Table::builder()
            .runtime(iceberg::Runtime::try_current().unwrap())
            .file_io(iceberg::io::FileIO::new_with_memory())
            .metadata(metadata)
            .identifier(iceberg::TableIdent::from_strs(["ns", "table"]).unwrap())
            .metadata_location("s3://bucket/table.metadata.json")
            .disable_cache()
            .build()
            .unwrap()
    }
    #[tokio::test]
    async fn ordinary_retention_preserves_aged_current_recent_and_branch_ancestry() {
        let table = retention_table(
            serde_json::json!({}),
            serde_json::json!({"main":{"snapshot-id":3,"type":"branch"}}),
        );
        let retained = retained_snapshot_ids(&table).unwrap();
        assert!(
            retained.contains(&3),
            "current survives even beyond ordinary five-day age"
        );
        assert!(
            retained.contains(&4),
            "ordinary five-day window remains intact"
        );
        assert!(
            !retained.contains(&1) && !retained.contains(&2),
            "old unreferenced history becomes expiry eligible"
        );
        let table = retention_table(
            serde_json::json!({"history.expire.min-snapshots-to-keep":"2"}),
            serde_json::json!({"main":{"snapshot-id":3,"type":"branch"}}),
        );
        assert!(
            retained_snapshot_ids(&table).unwrap().contains(&2),
            "minimum follows current ancestry despite newer sibling snapshot4"
        );
        let table = retention_table(
            serde_json::json!({}),
            serde_json::json!({"main":{"snapshot-id":3,"type":"branch"},"audit":{"snapshot-id":1,"type":"tag","max-ref-age-ms":1},"branch":{"snapshot-id":4,"type":"branch","min-snapshots-to-keep":2}}),
        );
        let retained = retained_snapshot_ids(&table).unwrap();
        assert!(
            retained.contains(&1),
            "explicit tags never age out in the narrow gate"
        );
        assert!(
            retained.contains(&2),
            "branch minimum retains shared ancestor"
        );
    }
    #[test]
    fn object_identity_matches_scheme_aliases_without_prefix_deletion() {
        assert!(same_object("s3a://bucket/key", "s3://bucket/key"));
        assert!(same_object("file:///owned/a", "/owned/a"));
        assert!(!same_object("s3://bucket/key", "s3://bucket/key-extra"));
        assert!(!same_object("s3://one/key", "s3://two/key"));
    }
}

/// Durably retain immutable metadata and a traversal scope before shared DROP.
///
/// The caller holds sink maintenance from capture through DROP; subsequent
/// maintenance enumerates manifests and data in bounded resumable steps.
pub fn journal_owned_drop(
    table: &Table,
    data_dir: &std::path::Path,
    native_uuid: &str,
    authority: &str,
    policy: &ReaderPolicy,
) -> Result<usize> {
    crate::owned_recovery::enqueue_owned_metadata_scope(
        table,
        data_dir,
        native_uuid,
        authority,
        policy,
    )
}
