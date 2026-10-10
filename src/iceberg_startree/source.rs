// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! [`IcebergSegmentSource`] — SEAM 2: resolve a foreign Iceberg table to
//! index-only [`IcebergStarTreeSegment`]s.
//!
//! On a query over a foreign table, the planner asks this source for the
//! servable segments. It:
//! 1. Loads the table and reads its **current** snapshot id, refreshing the
//!    registry's TTL'd snapshot cache (so SEAM 1's sync gate stays correct —
//!    Decision 3).
//! 2. Asks the registry for a `Ready` artifact bound to *that* snapshot. If
//!    none (unbuilt / advanced / `MoR`), returns `Ok(vec![])` — scan fallback (the
//!    optimizer will not have rewritten in that case, but this is the
//!    belt-and-suspenders path).
//! 3. Downloads the artifact to a local cache file (the star-tree index is meant
//!    to live locally — unlike raw Parquet, which is never cached) and loads it
//!    through the shared [`StarTreeIndexCache`].
//! 4. Wraps the resident index in an [`IcebergStarTreeSegment`].
//!
//! The Iceberg Parquet data files are NEVER read here — only the small index
//! artifact.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow};
use iceberg::{Catalog, NamespaceIdent, TableIdent};

use crate::iceberg_startree::registry::IcebergStarTreeRegistry;
use crate::iceberg_startree::segment::IcebergStarTreeSegment;
use crate::index_cache::StarTreeIndexCache;
use crate::index_catalog::SnapshotId;
use crate::object_storage::{ObjectStorageConfig, key_from_s3_url};
use crate::segment_query::Segment;

/// A fully-qualified foreign Iceberg table reference (`catalog.namespace.table`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IcebergTableRef {
    pub catalog: String,
    pub namespace: String,
    pub table: String,
}

impl IcebergTableRef {
    /// The fully-qualified `catalog.namespace.table` string used as the registry
    /// key.
    #[must_use]
    pub fn qualified(&self) -> String {
        format!("{}.{}.{}", self.catalog, self.namespace, self.table)
    }
}

/// Resolves foreign Iceberg tables to index-only star-tree segments.
pub struct IcebergSegmentSource {
    registry: Arc<IcebergStarTreeRegistry>,
    index_cache: Arc<StarTreeIndexCache>,
    /// Local directory where downloaded artifacts are materialized for the
    /// path-based [`StarTreeIndexCache`]/format reader. The star-tree format
    /// reads metric data lazily from the file, so the file must outlive the
    /// resident index; this directory is the long-lived home for it.
    artifact_cache_dir: PathBuf,
    #[cfg(test)]
    metadata_resolutions: std::sync::atomic::AtomicUsize,
}

impl std::fmt::Debug for IcebergSegmentSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergSegmentSource")
            .field("artifact_cache_dir", &self.artifact_cache_dir)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub(crate) struct SelectedArtifact {
    qualified: String,
    catalog: String,
    snapshot_id: i64,
    ready: crate::iceberg_startree::registry::ReadyArtifact,
    allocation: crate::index_memory::IndexAllocation,
    config_allocation: crate::index_memory::IndexAllocation,
}

impl IcebergSegmentSource {
    /// Construct a source over the shared registry and star-tree index cache.
    #[must_use]
    pub const fn new(
        registry: Arc<IcebergStarTreeRegistry>,
        index_cache: Arc<StarTreeIndexCache>,
        artifact_cache_dir: PathBuf,
    ) -> Self {
        Self {
            registry,
            index_cache,
            artifact_cache_dir,
            #[cfg(test)]
            metadata_resolutions: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Whether `catalog_name` names an attached Iceberg catalog. Used by the
    /// planner to decide if a qualified table is foreign (routes to this source)
    /// vs owned.
    #[must_use]
    pub fn is_foreign_catalog(&self, catalog_name: &str) -> bool {
        self.registry.has_catalog(catalog_name)
    }

    #[cfg(test)]
    pub(crate) fn metadata_resolution_count(&self) -> usize {
        self.metadata_resolutions
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) async fn selected_snapshot_id(
        &self,
        table: &IcebergTableRef,
    ) -> Result<Option<i64>> {
        let bytes = table
            .catalog
            .len()
            .checked_add(table.namespace.len())
            .and_then(|bytes| bytes.checked_add(table.table.len()))
            .and_then(|bytes| bytes.checked_add(2))
            .context("snapshot selection identity overflow")?;
        let pool = self.index_cache.memory_pool()?;
        let _identity_memory = pool
            .as_ref()
            .map(|pool| {
                pool.try_reserve(
                    crate::cache_memory_pool::WorkerMemoryKind::QueryScratch,
                    bytes,
                )
            })
            .transpose()?;
        let qualified = table.qualified();
        if let Some(snapshot_id) = self.registry.cached_current_snapshot(&qualified) {
            return Ok(Some(snapshot_id));
        }
        let Some((catalog, _)) = self.registry.catalog(&table.catalog)? else {
            return Ok(None);
        };
        match self.current_snapshot(&catalog, table).await {
            Err(error)
                if error
                    .downcast_ref::<iceberg::Error>()
                    .is_some_and(|error| error.kind() == iceberg::ErrorKind::TableNotFound) =>
            {
                Ok(None)
            }
            result => result,
        }
    }

    /// Resolve the table's current snapshot id from the attached catalog and
    /// refresh the registry's TTL cache. Returns `None` for an empty table.
    async fn current_snapshot(
        &self,
        catalog: &Arc<dyn Catalog>,
        table: &IcebergTableRef,
    ) -> Result<Option<i64>> {
        #[cfg(test)]
        self.metadata_resolutions
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let ident = TableIdent::new(
            NamespaceIdent::new(table.namespace.clone()),
            table.table.clone(),
        );
        let loaded = catalog
            .load_table(&ident)
            .await
            .with_context(|| format!("failed to load Iceberg table '{}'", table.qualified()))?;
        let snapshot_id = loaded.metadata().current_snapshot_id();
        if let Some(id) = snapshot_id {
            self.registry
                .observe_current_snapshot(&table.qualified(), id);
        }
        Ok(snapshot_id)
    }

    /// Resolve the servable star-tree segments for `table`.
    ///
    /// Returns `Ok(vec![])` (scan fallback) when no `Ready` artifact is bound to
    /// the table's current snapshot. Never reads the Iceberg Parquet.
    ///
    /// # Errors
    /// Catalog load, artifact download, or index deserialization failures.
    pub async fn segments_for(&self, table: &IcebergTableRef) -> Result<Vec<Arc<dyn Segment>>> {
        let qualified = table.qualified();
        let Some((catalog, _object_store)) = self.registry.catalog(&table.catalog)? else {
            // Not an attached Iceberg catalog → not ours; scan fallback.
            return Ok(vec![]);
        };

        let Some(snapshot_id) = self.current_snapshot(&catalog, table).await? else {
            return Ok(vec![]); // empty table → scan fallback.
        };

        // Only a Ready artifact bound to THIS snapshot is servable. Anything else
        // (unbuilt, advanced, `MoR` snapshot) → scan fallback.
        let Some(ready) = self.registry.ready_artifact(&qualified, snapshot_id) else {
            return Ok(vec![]);
        };

        let index = self
            .load_index(&table.catalog, &ready.artifact_url, snapshot_id, &qualified)
            .await?;

        let segment = IcebergStarTreeSegment::new(
            Arc::from(qualified.as_str()),
            SnapshotId(snapshot_id),
            index,
            ready.config,
        );
        Ok(vec![Arc::new(segment) as Arc<dyn Segment>])
    }

    pub(crate) fn select_at(
        &self,
        table: &IcebergTableRef,
        snapshot_id: i64,
    ) -> Result<Option<SelectedArtifact>> {
        let pool = self.index_cache.memory_pool()?;
        let qualified_bytes = table
            .catalog
            .len()
            .checked_add(table.namespace.len())
            .and_then(|bytes| bytes.checked_add(table.table.len()))
            .and_then(|bytes| bytes.checked_add(2))
            .context("artifact table identity overflow")?;
        let mut allocation = crate::index_memory::IndexAllocation::new(pool.clone())?;
        allocation.charge(
            qualified_bytes
                .checked_mul(2)
                .and_then(|bytes| bytes.checked_add(table.catalog.len()))
                .and_then(|bytes| {
                    bytes.checked_add(
                        std::mem::size_of::<IcebergStarTreeSegment>()
                            + 4 * std::mem::size_of::<usize>(),
                    )
                })
                .context("artifact owner extent overflow")?,
        )?;
        let qualified = table.qualified();
        let Some((ready, config_allocation)) =
            self.registry
                .ready_artifact_admitted(&qualified, snapshot_id, pool)?
        else {
            return Ok(None);
        };
        Ok(Some(SelectedArtifact {
            qualified,
            catalog: table.catalog.clone(),
            snapshot_id,
            ready,
            allocation,
            config_allocation,
        }))
    }

    pub(crate) async fn loads_at(&self, selection: SelectedArtifact) -> Result<Arc<dyn Segment>> {
        let index = self
            .load_index(
                &selection.catalog,
                &selection.ready.artifact_url,
                selection.snapshot_id,
                &selection.qualified,
            )
            .await?;
        let segment = IcebergStarTreeSegment::new_admitted(
            Arc::from(selection.qualified.as_str()),
            SnapshotId(selection.snapshot_id),
            index,
            selection.ready.config,
            (selection.allocation, selection.config_allocation),
        );
        Ok(Arc::new(segment))
    }

    /// Download the artifact (if not already cached locally) and load it through
    /// the shared LRU cache, returning the resident index.
    async fn load_index(
        &self,
        catalog_name: &str,
        artifact_url: &str,
        snapshot_id: i64,
        qualified: &str,
    ) -> Result<crate::index_cache::IndexHandle<crate::star_tree::builder::StarTreeIndex>> {
        let local_path = self
            .artifact_cache_dir
            .join(format!("{qualified}.{snapshot_id}.startree-v1.idx"));

        if !local_path.exists() {
            let (_, object_store) = self
                .registry
                .catalog(catalog_name)?
                .with_context(|| format!("Iceberg catalog '{catalog_name}' is not attached"))?;
            let object_store = object_store.with_context(|| {
                format!("no object-store config for Iceberg catalog '{catalog_name}'")
            })?;
            let cfg = read_config_for_artifact(&object_store, artifact_url)?;
            let key = key_from_s3_url(artifact_url, &cfg.bucket)
                .with_context(|| format!("malformed artifact URL: {artifact_url}"))?;
            std::fs::create_dir_all(&self.artifact_cache_dir)?;
            // A unique temporary path avoids concurrent loaders overwriting
            // each other's partial download. Temp ownership cleans up on error.
            let temporary = tempfile::NamedTempFile::new_in(&self.artifact_cache_dir)?;
            let tmp = temporary.path();
            crate::object_storage::download_index_admitted(
                &cfg,
                key,
                tmp,
                self.index_cache.memory_pool()?,
            )
            .await
            .with_context(|| format!("failed to download star-tree artifact for '{qualified}'"))?;
            std::fs::rename(tmp, &local_path).with_context(|| {
                format!(
                    "failed to publish artifact cache file {}",
                    local_path.display()
                )
            })?;
        }

        self.index_cache
            .get_or_load(&local_path)
            .map_err(|e| anyhow!("failed to load star-tree index for '{qualified}': {e:#}"))
    }
}

/// Derive an [`ObjectStorageConfig`] targeting the index store bucket of an
/// `s3://bucket/key` artifact URL, reusing the catalog creds/endpoint.
fn read_config_for_artifact(base: &ObjectStorageConfig, url: &str) -> Result<ObjectStorageConfig> {
    let rest = url
        .strip_prefix("s3://")
        .with_context(|| format!("artifact URL is not s3://: {url}"))?;
    let (bucket, _key) = rest
        .split_once('/')
        .with_context(|| format!("artifact URL has no key: {url}"))?;
    Ok(ObjectStorageConfig {
        bucket: bucket.to_owned(),
        ..base.clone()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn qualified_name_is_three_part() {
        let r = IcebergTableRef {
            catalog: "lake".to_owned(),
            namespace: "demo".to_owned(),
            table: "events".to_owned(),
        };
        assert_eq!(r.qualified(), "lake.demo.events");
    }

    #[test]
    fn artifact_config_targets_index_bucket() {
        let base = ObjectStorageConfig {
            endpoint: "http://minio:9000".to_owned(),
            bucket: "warehouse".to_owned(),
            access_key_id: "k".to_owned(),
            secret_access_key: "s".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        };
        let cfg =
            read_config_for_artifact(&base, "s3://flaredb-idx/iceberg/lake/demo/events/1/x.idx")
                .expect("derive");
        assert_eq!(cfg.bucket, "flaredb-idx");
        assert_eq!(cfg.endpoint, "http://minio:9000");
    }
}
