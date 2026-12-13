// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! [`IcebergStarTreeRegistry`] — the cross-cutting state for star-trees defined
//! on foreign Iceberg tables.
//!
//! It answers two questions:
//! - **SEAM 1 (optimizer, sync):** does `(T, pinned_snapshot)` have a `Ready`
//!   artifact, and what config was it built with? Answered from metadata only,
//!   never loading index bytes or doing I/O.
//! - **SEAM 2 (segment source, async):** the artifact URL + config for
//!   `(T, pinned_snapshot)`, plus the attached Iceberg [`Catalog`] handle to
//!   read it.
//!
//! The DDL / build job registers a config (`Pending`) and later flips that
//! snapshot to `Ready` with its artifact URL.
//!
//! ## Snapshot binding is the correctness backbone
//!
//! An artifact is ALWAYS keyed by `(qualified_table, snapshot_id)`. A foreign
//! table's scan provider pins its snapshot at statement resolution, and the
//! optimizer asks this registry for exactly that snapshot. The registry NEVER
//! returns an artifact for another snapshot, so an advanced table (or a `MoR`
//! snapshot with delete files) simply scans until a new artifact is built.
//!
//! A config change invalidates existing `Ready` artifacts: the artifact bytes
//! encode the config they were built under, so reusing old bytes with a new
//! config would mix schemas.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use anyhow::{Result, anyhow};
use iceberg::Catalog;

use crate::object_storage::ObjectStorageConfig;
use crate::star_tree::config::StarTreeConfig;

/// Build/validity status of a star-tree for one `(table, snapshot)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IcebergStarTreeStatus {
    /// Config registered, build not yet complete for this snapshot — scan
    /// fallback (queryable-before-indexed).
    Pending,
    /// Built and bound — the optimizer may rewrite to the star-tree.
    Ready,
}

/// An attached Iceberg catalog handle plus the object-store config used to read
/// its data files. Retained at `ATTACH` time so the build job and segment
/// source can `load_table` without re-deriving connection props.
#[derive(Clone)]
struct AttachedCatalog {
    catalog: Arc<dyn Catalog>,
    object_store: Option<Arc<ObjectStorageConfig>>,
}

/// Per-snapshot artifact state.
#[derive(Clone)]
struct SnapshotEntry {
    status: IcebergStarTreeStatus,
    /// Object-store URL of the built artifact in `FlareDB`'s index store.
    /// `Some` only once `status == Ready`.
    artifact_url: Option<Arc<str>>,
}

/// Per-table star-tree state, keyed inside the registry by qualified name.
#[derive(Clone)]
struct TableEntry {
    config: StarTreeConfig,
    /// Snapshot-keyed build state. An append-only table accumulates one entry
    /// per snapshot it was asked to index.
    snapshots: HashMap<i64, SnapshotEntry>,
}

/// What SEAM 2 needs to build an [`crate::iceberg_startree::segment::IcebergStarTreeSegment`]
/// for a resolved snapshot: the config and the artifact URL.
#[derive(Clone, Debug)]
pub(crate) struct ReadyArtifact {
    pub(crate) config: StarTreeConfig,
    pub(crate) artifact_url: Arc<str>,
}

/// An attached Iceberg catalog handle paired with the object-store config used
/// to read its data files.
pub(crate) type CatalogHandle = (Arc<dyn Catalog>, Option<Arc<ObjectStorageConfig>>);

/// Cross-cutting registry for foreign-Iceberg star-trees. Shared (`Arc`) across
/// the optimizer, the segment source, the build job, and the DDL handler.
#[derive(Default)]
pub struct IcebergStarTreeRegistry {
    catalogs: RwLock<HashMap<String, AttachedCatalog>>,
    tables: RwLock<HashMap<String, TableEntry>>,
    /// Where built artifacts are written. `None` until configured — without it,
    /// no foreign star-tree can be built (DDL fails loudly rather than writing
    /// into the user's data bucket).
    index_store: RwLock<Option<IndexStore>>,
}

/// The separate `FlareDB` index store: an object-store config plus a key prefix
/// under which `(catalog/namespace/table/snapshot)` artifacts are written.
#[derive(Debug, Clone)]
pub struct IndexStore {
    pub config: Arc<ObjectStorageConfig>,
    pub prefix: Arc<str>,
}

impl std::fmt::Debug for IcebergStarTreeRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let n_catalogs = self.catalogs.read().map_or(0, |c| c.len());
        let n_tables = self.tables.read().map_or(0, |t| t.len());
        f.debug_struct("IcebergStarTreeRegistry")
            .field("catalogs", &n_catalogs)
            .field("tables", &n_tables)
            .finish_non_exhaustive()
    }
}

impl IcebergStarTreeRegistry {
    /// A fresh registry with no attached catalogs and no index store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Configure the separate index store where built artifacts are written.
    ///
    /// This is `FlareDB`'s own bucket/prefix — never the user's data bucket.
    /// `prefix` is normalized to have no leading/trailing slash.
    pub fn set_index_store(&self, config: Arc<ObjectStorageConfig>, prefix: &str) -> Result<()> {
        let store = IndexStore {
            config,
            prefix: Arc::from(prefix.trim_matches('/')),
        };
        let mut guard = self
            .index_store
            .write()
            .map_err(|_| anyhow!("iceberg star-tree index-store lock poisoned"))?;
        *guard = Some(store);
        drop(guard);
        Ok(())
    }

    /// The configured index store, if any.
    pub(crate) fn index_store(&self) -> Result<Option<IndexStore>> {
        Ok(self
            .index_store
            .read()
            .map_err(|_| anyhow!("iceberg star-tree index-store lock poisoned"))?
            .clone())
    }

    /// The shared index store's `(object-store config, prefix)`, if configured.
    ///
    /// Public accessor (unlike the crate-private [`Self::index_store`]) so the
    /// ingestion flush path and recovery can publish/read shared validity bitmaps
    /// (Phase 5c.2) into the same shared store the star-tree artifacts use.
    #[must_use]
    pub fn shared_index_store(&self) -> Option<(Arc<ObjectStorageConfig>, Arc<str>)> {
        let guard = self.index_store.read().ok()?;
        guard
            .as_ref()
            .map(|store| (Arc::clone(&store.config), Arc::clone(&store.prefix)))
    }

    /// Register (or replace) an attached Iceberg catalog handle so the build job
    /// and segment source can resolve its tables. Called from the `ATTACH`
    /// path alongside the `DataFusion` catalog registration.
    pub fn register_catalog(
        &self,
        name: &str,
        catalog: Arc<dyn Catalog>,
        object_store: Option<Arc<ObjectStorageConfig>>,
    ) -> Result<()> {
        self.catalogs
            .write()
            .map_err(|_| anyhow!("iceberg catalog registry lock poisoned"))?
            .insert(
                name.to_owned(),
                AttachedCatalog {
                    catalog,
                    object_store,
                },
            );
        Ok(())
    }

    /// The attached catalog handle + object-store config for `catalog_name`.
    pub(crate) fn catalog(&self, catalog_name: &str) -> Result<Option<CatalogHandle>> {
        Ok(self
            .catalogs
            .read()
            .map_err(|_| anyhow!("iceberg catalog registry lock poisoned"))?
            .get(catalog_name)
            .map(|a| (Arc::clone(&a.catalog), a.object_store.clone())))
    }

    /// Whether `catalog_name` is an attached Iceberg catalog. Cheap sync check
    /// used by SEAM 2 to decide whether a qualified table is foreign.
    #[must_use]
    pub fn has_catalog(&self, catalog_name: &str) -> bool {
        self.catalogs
            .read()
            .is_ok_and(|c| c.contains_key(catalog_name))
    }

    /// Register a star-tree config for a qualified foreign table with the given
    /// snapshot marked `Pending`.
    ///
    /// Re-registering the same config is idempotent and keeps existing snapshot
    /// build state. A changed config invalidates every artifact built under the
    /// old one: the bytes encode the config, so they cannot be served with the
    /// new schema. The new snapshot starts `Pending`.
    pub fn register_config(&self, qualified: &str, config: StarTreeConfig, snapshot_id: i64) {
        let Ok(mut tables) = self.tables.write() else {
            return;
        };
        let entry = tables
            .entry(qualified.to_owned())
            .or_insert_with(|| TableEntry {
                config: config.clone(),
                snapshots: HashMap::new(),
            });
        if entry.config != config {
            entry.config = config;
            entry.snapshots.clear();
        }
        entry.snapshots.entry(snapshot_id).or_insert(SnapshotEntry {
            status: IcebergStarTreeStatus::Pending,
            artifact_url: None,
        });
    }

    /// Remove a foreign table's star-tree entirely (DROP STARTREE INDEX).
    pub fn drop_config(&self, qualified: &str) {
        if let Ok(mut tables) = self.tables.write() {
            tables.remove(qualified);
        }
    }

    /// Publish `(qualified, snapshot_id)` as `Ready`, compare-and-set on the
    /// config the build started under.
    ///
    /// Returns `false` without changing anything when `config_hash` no longer
    /// matches the registered config: a CREATE/changed config while this build
    /// was running discards the build. The caller deletes its unique object.
    pub fn mark_ready(
        &self,
        qualified: &str,
        snapshot_id: i64,
        config_hash: &str,
        artifact_url: Arc<str>,
    ) -> bool {
        let Ok(mut tables) = self.tables.write() else {
            return false;
        };
        let Some(entry) = tables.get_mut(qualified) else {
            return false;
        };
        if entry.config.config_hash() != config_hash {
            return false;
        }
        entry.snapshots.insert(
            snapshot_id,
            SnapshotEntry {
                status: IcebergStarTreeStatus::Ready,
                artifact_url: Some(artifact_url),
            },
        );
        true
    }

    /// The build status for `(qualified, snapshot_id)`, if tracked.
    #[must_use]
    pub fn status(&self, qualified: &str, snapshot_id: i64) -> Option<IcebergStarTreeStatus> {
        self.tables
            .read()
            .ok()?
            .get(qualified)
            .and_then(|e| e.snapshots.get(&snapshot_id))
            .map(|s| s.status)
    }

    /// The `Ready` artifact for `(qualified, snapshot_id)`, if built and bound.
    ///
    /// Returns `None` for an unregistered table, an unbuilt/`Pending` snapshot,
    /// or a snapshot we never indexed — all of which mean scan fallback. NEVER
    /// returns an artifact bound to a different snapshot.
    pub(crate) fn ready_artifact(
        &self,
        qualified: &str,
        snapshot_id: i64,
    ) -> Option<ReadyArtifact> {
        let tables = self.tables.read().ok()?;
        let entry = tables.get(qualified)?;
        let snap = entry.snapshots.get(&snapshot_id)?;
        let ready = match (snap.status, &snap.artifact_url) {
            (IcebergStarTreeStatus::Ready, Some(url)) => Some(ReadyArtifact {
                config: entry.config.clone(),
                artifact_url: Arc::clone(url),
            }),
            _ => None,
        };
        drop(tables);
        ready
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::star_tree::config::{AggregationFunction, MetricAggregation};

    fn cfg() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "device".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        }
    }

    #[test]
    fn unregistered_table_has_no_ready_artifact() {
        let reg = IcebergStarTreeRegistry::new();
        assert!(reg.ready_artifact("lake.demo.events", 100).is_none());
        assert!(!reg.has_catalog("lake"));
    }

    #[test]
    fn pending_config_has_no_ready_artifact() {
        let reg = IcebergStarTreeRegistry::new();
        reg.register_config("lake.demo.events", cfg(), 100);
        assert_eq!(
            reg.status("lake.demo.events", 100),
            Some(IcebergStarTreeStatus::Pending)
        );
        assert!(reg.ready_artifact("lake.demo.events", 100).is_none());
    }

    /// The `MoR` / staleness backbone: an artifact for snapshot 100 must NEVER
    /// serve snapshot 200, even though the table is registered + Ready.
    #[test]
    fn ready_artifact_is_bound_to_its_snapshot() {
        let reg = IcebergStarTreeRegistry::new();
        reg.register_config("lake.demo.events", cfg(), 100);
        assert!(reg.mark_ready(
            "lake.demo.events",
            100,
            &cfg().config_hash(),
            Arc::from("s3://idx/a.idx")
        ));
        assert!(reg.ready_artifact("lake.demo.events", 200).is_none());
        assert!(reg.ready_artifact("lake.demo.events", 100).is_some());
    }

    #[test]
    fn identical_config_reregistration_keeps_ready_artifacts() {
        let reg = IcebergStarTreeRegistry::new();
        reg.register_config("lake.demo.events", cfg(), 100);
        assert!(reg.mark_ready(
            "lake.demo.events",
            100,
            &cfg().config_hash(),
            Arc::from("s3://idx/a.idx")
        ));
        reg.register_config("lake.demo.events", cfg(), 100);
        assert!(reg.ready_artifact("lake.demo.events", 100).is_some());
    }

    #[test]
    fn changed_config_invalidates_ready_artifacts() {
        let reg = IcebergStarTreeRegistry::new();
        reg.register_config("lake.demo.events", cfg(), 100);
        assert!(reg.mark_ready(
            "lake.demo.events",
            100,
            &cfg().config_hash(),
            Arc::from("s3://idx/a.idx")
        ));
        let mut changed = cfg();
        changed.metric_aggregations[0]
            .functions
            .push(AggregationFunction::Count);
        reg.register_config("lake.demo.events", changed.clone(), 100);
        assert!(
            reg.ready_artifact("lake.demo.events", 100).is_none(),
            "an artifact built under the old config must not serve the new one"
        );
        assert_eq!(
            reg.status("lake.demo.events", 100),
            Some(IcebergStarTreeStatus::Pending)
        );
        // A build started under C1 cannot publish after C2 replaced it.
        assert!(
            !reg.mark_ready(
                "lake.demo.events",
                100,
                &cfg().config_hash(),
                Arc::from("s3://idx/old.idx"),
            ),
            "a stale build must not become Ready"
        );
        assert!(reg.ready_artifact("lake.demo.events", 100).is_none());
        // The C2 build can publish.
        assert!(reg.mark_ready(
            "lake.demo.events",
            100,
            &changed.config_hash(),
            Arc::from("s3://idx/new.idx"),
        ));
        assert_eq!(
            reg.ready_artifact("lake.demo.events", 100)
                .expect("C2 artifact")
                .artifact_url
                .as_ref(),
            "s3://idx/new.idx"
        );
        // Registering the original config again cannot revive the old artifact.
        reg.register_config("lake.demo.events", cfg(), 100);
        assert!(reg.ready_artifact("lake.demo.events", 100).is_none());
    }

    #[test]
    fn drop_config_removes_table() {
        let reg = IcebergStarTreeRegistry::new();
        reg.register_config("lake.demo.events", cfg(), 100);
        assert!(reg.mark_ready(
            "lake.demo.events",
            100,
            &cfg().config_hash(),
            Arc::from("s3://idx/a.idx")
        ));
        assert!(reg.ready_artifact("lake.demo.events", 100).is_some());
        reg.drop_config("lake.demo.events");
        assert!(reg.ready_artifact("lake.demo.events", 100).is_none());
        assert!(reg.status("lake.demo.events", 100).is_none());
    }
}
