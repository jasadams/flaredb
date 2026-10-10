// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! [`IcebergStarTreeRegistry`] — the cross-cutting state for star-trees defined
//! on foreign Iceberg tables.
//!
//! It answers three questions, for three callers:
//! - **SEAM 1 (optimizer, sync, hot path):** "does table `T` have a star-tree
//!   config AND a `Ready` artifact bound to its *current* snapshot?" — answered
//!   from cached metadata only, never loading index bytes or doing I/O.
//! - **SEAM 2 (segment source, async):** the artifact URL + config for `(T,
//!   snapshot)`, plus the attached Iceberg [`Catalog`] handle to resolve the
//!   table.
//! - **DDL / build job:** register a config (`Pending`), then flip a snapshot to
//!   `Ready` with its artifact URL once the build completes.
//!
//! ## Snapshot binding is the correctness backbone
//!
//! An artifact is ALWAYS keyed by `(qualified_table, snapshot_id)`. The
//! registry NEVER returns an artifact for a snapshot it was not built against.
//! When a foreign table advances (a new append snapshot, or — the `MoR` hazard —
//! a snapshot that adds delete files), the new snapshot id has no `Ready`
//! artifact, so SEAM 1 declines to rewrite and the query scans (correct, just
//! unaccelerated). This is why a star-tree can never serve stale or
//! delete-bearing data.
//!
//! ## The TTL'd current-snapshot cache (Decision 3)
//!
//! Reading a table's current snapshot id is an async catalog-metadata call, but
//! the optimizer's gate is synchronous and on the planning hot path. We cache
//! the resolved current-snapshot id per table with a short TTL. The async
//! [`crate::iceberg_startree::source::IcebergSegmentSource`] refreshes the cache
//! on each query (it already loads the table); the optimizer reads it
//! synchronously. Correctness over freshness: a freshly-advanced snapshot whose
//! cache entry is stale simply means we keep scanning a touch longer — we never
//! serve an artifact not bound to the resolved snapshot.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use iceberg::{Catalog, NamespaceIdent, TableIdent};

use crate::object_storage::ObjectStorageConfig;
use crate::star_tree::config::StarTreeConfig;

/// Default TTL for the cached current-snapshot id (Decision 3). Bounds how long
/// a freshly-advanced foreign table may keep routing to scan after the source
/// last observed its snapshot. Tunable via `FLAREDB_ICEBERG_SNAPSHOT_TTL_MS`.
const DEFAULT_SNAPSHOT_TTL: Duration = Duration::from_secs(5);

fn snapshot_ttl() -> Duration {
    static TTL: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *TTL.get_or_init(|| {
        std::env::var("FLAREDB_ICEBERG_SNAPSHOT_TTL_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .map_or(DEFAULT_SNAPSHOT_TTL, Duration::from_millis)
    })
}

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
    /// TTL'd current-snapshot id per qualified table (Decision 3).
    snapshot_cache: RwLock<HashMap<String, (i64, Instant)>>,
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
    /// current snapshot marked `Pending`. Idempotent on re-register (replaces
    /// the config, preserves existing snapshot build state for other snapshots).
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
        entry.config = config;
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
        if let Ok(mut cache) = self.snapshot_cache.write() {
            cache.remove(qualified);
        }
    }

    /// The config for a qualified foreign table, if registered.
    #[must_use]
    pub fn config_for(&self, qualified: &str) -> Option<StarTreeConfig> {
        self.tables
            .read()
            .ok()?
            .get(qualified)
            .map(|e| e.config.clone())
    }

    /// Mark `(qualified, snapshot_id)` as `Ready` with its artifact URL. Called
    /// by the build job after a successful write to the index store.
    pub fn mark_ready(&self, qualified: &str, snapshot_id: i64, artifact_url: Arc<str>) {
        if let Ok(mut tables) = self.tables.write()
            && let Some(entry) = tables.get_mut(qualified)
        {
            entry.snapshots.insert(
                snapshot_id,
                SnapshotEntry {
                    status: IcebergStarTreeStatus::Ready,
                    artifact_url: Some(artifact_url),
                },
            );
        }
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

    pub(crate) fn ready_artifact_admitted(
        &self,
        qualified: &str,
        snapshot_id: i64,
        pool: Option<Arc<crate::cache_memory_pool::SharedCacheMemoryPool>>,
    ) -> Result<Option<(ReadyArtifact, crate::index_memory::IndexAllocation)>> {
        let tables = self
            .tables
            .read()
            .map_err(|error| anyhow::anyhow!("index registry poisoned: {error}"))?;
        let Some(entry) = tables.get(qualified) else {
            return Ok(None);
        };
        let Some(snapshot) = entry.snapshots.get(&snapshot_id) else {
            return Ok(None);
        };
        let (IcebergStarTreeStatus::Ready, Some(url)) = (snapshot.status, &snapshot.artifact_url)
        else {
            return Ok(None);
        };
        let config = &entry.config;
        let mut bytes = config
            .dimensions_split_order
            .len()
            .checked_mul(std::mem::size_of::<String>())
            .and_then(|bytes| {
                config
                    .metric_aggregations
                    .len()
                    .checked_mul(std::mem::size_of::<
                        crate::star_tree::config::MetricAggregation,
                    >())
                    .and_then(|slots| bytes.checked_add(slots))
            })
            .context("artifact config slots overflow")?;
        for dimension in &config.dimensions_split_order {
            bytes = bytes
                .checked_add(dimension.len())
                .context("artifact dimension extent overflow")?;
        }
        for metric in &config.metric_aggregations {
            bytes = metric
                .functions
                .len()
                .checked_mul(std::mem::size_of::<
                    crate::star_tree::config::AggregationFunction,
                >())
                .and_then(|slots| bytes.checked_add(slots))
                .and_then(|bytes| bytes.checked_add(metric.column.len()))
                .context("artifact metric extent overflow")?;
        }
        let mut allocation = crate::index_memory::IndexAllocation::new(pool)?;
        allocation.charge(bytes)?;
        let selected = (
            ReadyArtifact {
                config: config.clone(),
                artifact_url: Arc::clone(url),
            },
            allocation,
        );
        drop(tables);
        Ok(Some(selected))
    }

    /// SEAM 1's synchronous gate: should the optimizer rewrite an aggregation
    /// over `qualified` to the star-tree?
    ///
    /// `true` only when a config is registered AND a `Ready` artifact is bound
    /// to the table's *cached current* snapshot (Decision 3). When the
    /// current-snapshot cache is empty or stale-expired, returns `false`
    /// (scan fallback) — the async source refreshes the cache on the next query.
    /// Never loads index bytes or does I/O.
    #[must_use]
    pub fn should_rewrite(&self, qualified: &str) -> bool {
        let Some(snapshot_id) = self.cached_current_snapshot(qualified) else {
            return false;
        };
        self.ready_artifact(qualified, snapshot_id).is_some()
    }

    /// The cached current-snapshot id for `qualified`, if present and not
    /// past its TTL.
    #[must_use]
    pub fn cached_current_snapshot(&self, qualified: &str) -> Option<i64> {
        let cache = self.snapshot_cache.read().ok()?;
        let fresh = cache
            .get(qualified)
            .filter(|(_, observed)| observed.elapsed() <= snapshot_ttl())
            .map(|(id, _)| *id);
        drop(cache);
        fresh
    }

    /// Record `qualified`'s observed current-snapshot id, resetting its TTL.
    /// Called by the async source after it loads the table.
    pub fn observe_current_snapshot(&self, qualified: &str, snapshot_id: i64) {
        if let Ok(mut cache) = self.snapshot_cache.write() {
            cache.insert(qualified.to_owned(), (snapshot_id, Instant::now()));
        }
    }

    /// Rebuild this registry's in-memory readiness for one owned table from the
    /// **shared index store**: if a star-tree artifact exists for the table's
    /// CURRENT snapshot, register the config + mark it `Ready` + observe the
    /// snapshot. Returns whether an artifact was found.
    ///
    /// This is how a stateless read replica (and a restarted writer) learns that
    /// an owned star-tree is built without re-running the DDL — the artifact in
    /// the shared store is the source of truth, the in-memory `Ready` flag is
    /// derived. Existence is checked by fetching the artifact key (no `head`
    /// helper exists yet; a small startup cost).
    ///
    /// # Errors
    /// Catalog load failure. A missing index store / catalog / snapshot returns
    /// `Ok(false)` (nothing to discover), not an error.
    pub async fn discover_ready_artifact(
        &self,
        catalog_name: &str,
        namespace: &str,
        table: &str,
        config: StarTreeConfig,
    ) -> Result<bool> {
        let Some((catalog, _)) = self.catalog(catalog_name)? else {
            return Ok(false);
        };
        let Some(store) = self.index_store()? else {
            return Ok(false);
        };
        let ident = TableIdent::new(NamespaceIdent::new(namespace.to_owned()), table.to_owned());
        let loaded = catalog
            .load_table(&ident)
            .await
            .with_context(|| format!("discover: load owned table '{namespace}.{table}'"))?;
        let Some(snapshot_id) = loaded.metadata().current_snapshot_id() else {
            return Ok(false); // empty table → nothing to serve.
        };
        let key = crate::iceberg_startree::build::artifact_key(
            &store.prefix,
            catalog_name,
            namespace,
            table,
            snapshot_id,
        );
        if crate::object_storage::get_object_bytes(&store.config, &key)
            .await
            .is_err()
        {
            return Ok(false); // no artifact for the current snapshot.
        }
        let qualified = format!("{catalog_name}.{namespace}.{table}");
        let url = crate::iceberg_startree::build::artifact_url(&store, &key);
        self.register_config(&qualified, config, snapshot_id);
        self.mark_ready(&qualified, snapshot_id, Arc::from(url.as_str()));
        self.observe_current_snapshot(&qualified, snapshot_id);
        Ok(true)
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
    fn unregistered_table_never_rewrites() {
        let reg = IcebergStarTreeRegistry::new();
        assert!(!reg.should_rewrite("lake.demo.events"));
        assert!(reg.config_for("lake.demo.events").is_none());
    }

    #[test]
    fn pending_config_does_not_rewrite() {
        let reg = IcebergStarTreeRegistry::new();
        reg.register_config("lake.demo.events", cfg(), 100);
        reg.observe_current_snapshot("lake.demo.events", 100);
        // Config exists + snapshot known, but artifact is Pending → no rewrite.
        assert_eq!(
            reg.status("lake.demo.events", 100),
            Some(IcebergStarTreeStatus::Pending)
        );
        assert!(!reg.should_rewrite("lake.demo.events"));
    }

    #[test]
    fn ready_artifact_for_current_snapshot_rewrites() {
        let reg = IcebergStarTreeRegistry::new();
        reg.register_config("lake.demo.events", cfg(), 100);
        reg.mark_ready("lake.demo.events", 100, Arc::from("s3://idx/a.idx"));
        reg.observe_current_snapshot("lake.demo.events", 100);
        assert!(reg.should_rewrite("lake.demo.events"));
        assert!(reg.ready_artifact("lake.demo.events", 100).is_some());
    }

    #[test]
    fn ready_artifact_bound_to_old_snapshot_does_not_serve_new() {
        // The `MoR` / staleness backbone: an artifact for snapshot 100 must NEVER
        // serve snapshot 200, even though the table is registered + Ready.
        let reg = IcebergStarTreeRegistry::new();
        reg.register_config("lake.demo.events", cfg(), 100);
        reg.mark_ready("lake.demo.events", 100, Arc::from("s3://idx/a.idx"));
        // Table advanced to snapshot 200 (e.g. an append, or a delete added).
        reg.observe_current_snapshot("lake.demo.events", 200);
        assert!(
            !reg.should_rewrite("lake.demo.events"),
            "artifact bound to snapshot 100 must not serve snapshot 200"
        );
        assert!(reg.ready_artifact("lake.demo.events", 200).is_none());
        // The old snapshot's artifact is still resolvable for its own snapshot.
        assert!(reg.ready_artifact("lake.demo.events", 100).is_some());
    }

    #[test]
    fn no_cached_snapshot_means_no_rewrite() {
        let reg = IcebergStarTreeRegistry::new();
        reg.register_config("lake.demo.events", cfg(), 100);
        reg.mark_ready("lake.demo.events", 100, Arc::from("s3://idx/a.idx"));
        // Never observed the current snapshot → optimizer can't confirm binding.
        assert!(!reg.should_rewrite("lake.demo.events"));
    }

    #[test]
    fn drop_config_removes_table() {
        let reg = IcebergStarTreeRegistry::new();
        reg.register_config("lake.demo.events", cfg(), 100);
        reg.mark_ready("lake.demo.events", 100, Arc::from("s3://idx/a.idx"));
        reg.observe_current_snapshot("lake.demo.events", 100);
        assert!(reg.should_rewrite("lake.demo.events"));
        reg.drop_config("lake.demo.events");
        assert!(!reg.should_rewrite("lake.demo.events"));
        assert!(reg.config_for("lake.demo.events").is_none());
    }
}
