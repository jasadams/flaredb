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
}

impl std::fmt::Debug for IcebergSegmentSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergSegmentSource")
            .field("artifact_cache_dir", &self.artifact_cache_dir)
            .finish_non_exhaustive()
    }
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
        }
    }

    pub fn catalog_for(&self, name: &str) -> Result<Arc<dyn Catalog>> {
        self.registry
            .catalog(name)?
            .map(|(catalog, _)| catalog)
            .context("attached Iceberg catalog absent")
    }

    /// Whether `catalog_name` names an attached Iceberg catalog. Used by the
    /// planner to decide if a qualified table is foreign (routes to this source)
    /// vs owned.
    #[must_use]
    pub fn is_foreign_catalog(&self, catalog_name: &str) -> bool {
        self.registry.has_catalog(catalog_name)
    }

    /// Resolve the table's current snapshot id from the attached catalog and
    /// refresh the registry's TTL cache. Returns `None` for an empty table.
    async fn current_snapshot(
        &self,
        catalog: &Arc<dyn Catalog>,
        table: &IcebergTableRef,
    ) -> Result<Option<i64>> {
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
        let Some((catalog, _object_store)) = self.registry.catalog(&table.catalog)? else {
            // Not an attached Iceberg catalog → not ours; scan fallback.
            return Ok(vec![]);
        };

        let Some(snapshot_id) = self.current_snapshot(&catalog, table).await? else {
            return Ok(vec![]); // empty table → scan fallback.
        };

        self.segments_for_snapshot(table, snapshot_id).await
    }

    pub async fn segments_for_snapshot(
        &self,
        table: &IcebergTableRef,
        snapshot_id: i64,
    ) -> Result<Vec<Arc<dyn Segment>>> {
        self.segments_for_admitted_snapshot(table, snapshot_id, None)
            .await
    }

    pub async fn segments_for_admitted_snapshot(
        &self,
        table: &IcebergTableRef,
        snapshot_id: i64,
        loaded: Option<Arc<iceberg::table::Table>>,
    ) -> Result<Vec<Arc<dyn Segment>>> {
        let selected = if let Some(loaded) = loaded {
            Some(loaded)
        } else if let Some((catalog, _)) = self.registry.catalog(&table.catalog)? {
            let ident = iceberg::TableIdent::new(
                iceberg::NamespaceIdent::new(table.namespace.clone()),
                table.table.clone(),
            );
            Some(Arc::new(catalog.load_table(&ident).await?))
        } else {
            None
        };
        if selected.as_ref().is_some_and(|loaded| {
            loaded
                .metadata()
                .properties()
                .contains_key("flaredb.reader-lifetime.version")
        }) {
            return Err(crate::read_lifetime::ReadLifetimeError::MissingLifetime.into());
        }
        self.segments_for_bounded_snapshot(table, snapshot_id, selected, None)
            .await
    }

    pub(crate) async fn segments_for_bounded_snapshot(
        &self,
        table: &IcebergTableRef,
        snapshot_id: i64,
        loaded: Option<Arc<iceberg::table::Table>>,
        lifetime: Option<Arc<crate::read_lifetime::ReadLifetime>>,
    ) -> Result<Vec<Arc<dyn Segment>>> {
        if let Some(token) = &lifetime {
            token.check()?;
        }
        let qualified = table.qualified();
        // Only a Ready artifact bound to THIS snapshot is servable. Anything else
        // (unbuilt, advanced, `MoR` snapshot) → scan fallback.
        let Some(ready) = self.registry.ready_artifact(&qualified, snapshot_id) else {
            return Ok(vec![]);
        };

        let index = self
            .load_index(
                &table.catalog,
                &ready.artifact_url,
                snapshot_id,
                &qualified,
                lifetime.as_ref(),
            )
            .await?;

        let mut segment = IcebergStarTreeSegment::new(
            Arc::from(qualified.as_str()),
            SnapshotId(snapshot_id),
            index,
            ready.config,
        )
        .with_lifetime(lifetime.clone());
        if let Some(loaded) = loaded {
            segment = segment.with_fallback(Arc::new(
                super::scan_segment::IcebergScanProvider::new(
                    loaded.as_ref().clone(),
                    SnapshotId(snapshot_id),
                )?
                .with_lifetime(lifetime),
            ));
        }
        Ok(vec![Arc::new(segment) as Arc<dyn Segment>])
    }

    /// Download the artifact (if not already cached locally) and load it through
    /// the shared LRU cache, returning the resident index.
    async fn load_index(
        &self,
        catalog_name: &str,
        artifact_url: &str,
        snapshot_id: i64,
        qualified: &str,
        lifetime: Option<&Arc<crate::read_lifetime::ReadLifetime>>,
    ) -> Result<Arc<crate::star_tree::builder::StarTreeIndex>> {
        if let Some(token) = lifetime {
            token.check()?;
        }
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
            if let Some(token) = lifetime {
                token.check()?;
            }
            let read = crate::object_storage::get_object_bytes(&cfg, key);
            let bytes = if let Some(token) = lifetime {
                token.run(read).await??
            } else {
                read.await?
            };
            if let Some(token) = lifetime {
                token.check()?;
            }
            std::fs::create_dir_all(&self.artifact_cache_dir).with_context(|| {
                format!(
                    "failed to create artifact cache dir {}",
                    self.artifact_cache_dir.display()
                )
            })?;
            // Atomic publish: write to a temp file in the same dir, then rename,
            // so a concurrent loader never sees a partial index file.
            let tmp = local_path.with_extension("idx.tmp");
            std::fs::write(&tmp, &bytes).with_context(|| {
                format!("failed to write artifact cache file {}", tmp.display())
            })?;
            if let Some(token) = lifetime {
                token.check()?;
            }
            std::fs::rename(&tmp, &local_path).with_context(|| {
                format!(
                    "failed to publish artifact cache file {}",
                    local_path.display()
                )
            })?;
        }

        if let Some(token) = lifetime {
            token.check()?;
        }
        let index = self
            .index_cache
            .get_or_load(&local_path)
            .map_err(|e| anyhow!("failed to load star-tree index for '{qualified}': {e:#}"))?;
        if let Some(token) = lifetime {
            token.check()?;
        }
        Ok(index)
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
