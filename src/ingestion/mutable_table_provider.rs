// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! A composite `TableProvider` that unions immutable Parquet segments with
//! in-memory mutable segments for real-time query access during streaming
//! ingestion.

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::union::UnionExec;

use super::mutable_segment::MutableSegment;
use crate::catalog::Catalog;
use crate::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use crate::parquet_metadata_cache::ParquetMetadataCache;

/// Shared registry mapping `table_name → live MutableTableProvider`.
///
/// Ingestion registers each table's provider here when streaming starts so
/// that background tasks (e.g. compaction) can refresh the provider's
/// immutable segment snapshot after changing the segment set. Without this,
/// a provider would keep serving a stale snapshot that references deleted
/// segment files until the next flush rebuilds it.
pub type TableProviderRegistry = Arc<RwLock<HashMap<String, Arc<MutableTableProvider>>>>;

/// Create a new empty table provider registry.
#[must_use]
pub fn new_table_provider_registry() -> TableProviderRegistry {
    Arc::new(RwLock::new(HashMap::new()))
}

/// Register a table's live provider so background tasks can refresh it.
pub fn register_table_provider(
    registry: &TableProviderRegistry,
    table_name: &str,
    provider: Arc<MutableTableProvider>,
) -> Result<()> {
    let mut reg = registry
        .write()
        .map_err(|e| anyhow::anyhow!("table provider registry lock poisoned: {e}"))?;
    reg.insert(table_name.to_owned(), provider);
    drop(reg);
    Ok(())
}

/// Remove a table's provider from the registry (e.g. when ingestion stops).
pub fn deregister_table_provider(registry: &TableProviderRegistry, table_name: &str) -> Result<()> {
    let mut reg = registry
        .write()
        .map_err(|e| anyhow::anyhow!("table provider registry lock poisoned: {e}"))?;
    reg.remove(table_name);
    drop(reg);
    Ok(())
}

/// Look up a table's live provider.
#[must_use]
pub fn get_table_provider(
    registry: &TableProviderRegistry,
    table_name: &str,
) -> Option<Arc<MutableTableProvider>> {
    let reg = registry.read().ok()?;
    reg.get(table_name).map(Arc::clone)
}

/// A `DataFusion` [`TableProvider`] that presents both immutable Parquet
/// segments and in-memory mutable segments as a single logical table.
///
/// During streaming ingestion, new data arrives into `MutableSegment` buffers
/// while previously flushed data lives in Parquet files managed by a
/// `SegmentTable` (or any other `TableProvider`). `MutableTableProvider`
/// unions the results from both sources so queries always see the latest data.
///
/// The mutable segments list is behind an `RwLock` so the ingestion task can
/// add or remove segments concurrently with query execution.
pub struct MutableTableProvider {
    schema: SchemaRef,
    immutable_table: RwLock<Arc<dyn TableProvider>>,
    mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>>,
    parquet_metadata_cache: Arc<ParquetMetadataCache>,
    /// S3 object storage config. When set, immutable segments rebuilt from the
    /// catalog carry their `parquet_location` + store config so the
    /// DataFusion-native scan path streams S3-backed segments instead of
    /// resolving a removed local `data.parquet` (FLA-108).
    object_store_config: Option<Arc<crate::object_storage::ObjectStorageConfig>>,
    /// Process-wide LRU cache for star-tree indexes. The DataFusion-native scan
    /// path does not use star-tree indexes (the star-tree optimizer handles
    /// those), so this is a zero-budget cache by default — mirroring
    /// `OlapSchema`. Held only so [`refresh_immutable_from_catalog`] can pass a
    /// consistent cache to each rebuilt segment (FLA-113).
    star_tree_cache: Arc<StarTreeIndexCache>,
    /// Shared LRU cache for inverted indexes. Wired in from the process-wide
    /// cache so immutable segments rebuilt on the live native-scan path share
    /// the same cache instance as `OlapSchema` and the `SegmentQuery` path
    /// (FLA-113). `None` falls back to the unaccelerated path.
    inverted_cache: Option<Arc<InvertedIndexCache>>,
    /// Shared LRU cache for bloom filters (see `inverted_cache`).
    bloom_cache: Option<Arc<BloomFilterCache>>,
    /// Shared LRU cache for range indexes (see `inverted_cache`).
    range_cache: Option<Arc<RangeIndexCache>>,
}

impl fmt::Debug for MutableTableProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let segment_count = self.mutable_segments.read().map_or(0, |guard| guard.len());
        f.debug_struct("MutableTableProvider")
            .field("schema", &self.schema)
            .field("mutable_segment_count", &segment_count)
            .finish_non_exhaustive()
    }
}

impl MutableTableProvider {
    /// Create a new `MutableTableProvider` from the table schema, an immutable
    /// table provider (typically a `SegmentTable`), and a shared list of active
    /// mutable segments.
    pub fn new(
        schema: SchemaRef,
        immutable_table: Arc<dyn TableProvider>,
        mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>>,
        parquet_metadata_cache: Arc<ParquetMetadataCache>,
    ) -> Self {
        Self {
            schema,
            immutable_table: RwLock::new(immutable_table),
            mutable_segments,
            parquet_metadata_cache,
            object_store_config: None,
            star_tree_cache: Arc::new(StarTreeIndexCache::new(0)),
            inverted_cache: None,
            bloom_cache: None,
            range_cache: None,
        }
    }

    /// Attach an S3 object storage config so immutable segments rebuilt from the
    /// catalog (see [`refresh_immutable_from_catalog`]) are S3-aware.
    #[must_use]
    pub fn with_object_store_config(
        mut self,
        config: Option<Arc<crate::object_storage::ObjectStorageConfig>>,
    ) -> Self {
        self.object_store_config = config;
        self
    }

    /// Attach the process-wide index LRU caches so immutable segments rebuilt
    /// from the catalog (see [`refresh_immutable_from_catalog`]) share the same
    /// caches as `OlapSchema` and the `SegmentQuery` path (FLA-113).
    ///
    /// Pass a zero-budget `star_tree_cache` (`StarTreeIndexCache::new(0)`) here:
    /// the DataFusion-native scan path does not consult star-tree indexes, so a
    /// non-zero budget would waste memory. Mirror `OlapSchema::table`.
    #[must_use]
    pub fn with_index_caches(
        mut self,
        star_tree_cache: Arc<StarTreeIndexCache>,
        inverted_cache: Option<Arc<InvertedIndexCache>>,
        bloom_cache: Option<Arc<BloomFilterCache>>,
        range_cache: Option<Arc<RangeIndexCache>>,
    ) -> Self {
        self.star_tree_cache = star_tree_cache;
        self.inverted_cache = inverted_cache;
        self.bloom_cache = bloom_cache;
        self.range_cache = range_cache;
        self
    }

    /// Replace the immutable backing table (e.g. after a flush writes a new
    /// Parquet segment that the old `SegmentTable` doesn't know about).
    pub fn swap_immutable(&self, new_table: Arc<dyn TableProvider>) {
        if let Ok(mut guard) = self.immutable_table.write() {
            *guard = new_table;
        }
    }

    /// Rebuild the immutable `SegmentTable` snapshot from the catalog's
    /// current segment list and swap it in.
    ///
    /// Called after any operation that changes a table's segment set outside
    /// the flush path (e.g. compaction deleting a dead segment), so queries
    /// through this provider stop referencing removed segment files.
    pub fn refresh_immutable_from_catalog(
        &self,
        catalog: &Arc<RwLock<Catalog>>,
        table_name: &str,
    ) -> Result<()> {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found in catalog"))?;
        let data_dir = cat.data_dir().to_path_buf();
        let seg_data: Vec<_> = table_meta
            .segments()
            .iter()
            .map(|seg| {
                (
                    seg.id.clone(),
                    seg.row_count,
                    seg.parquet_location.clone(),
                    seg.size_bytes,
                )
            })
            .collect();
        drop(cat);
        let segments: Vec<Arc<crate::parquet_segment::ParquetSegment>> = seg_data
            .iter()
            .map(|(id, row_count, parquet_location, size_bytes)| {
                let seg_dir = data_dir.join("tables").join(table_name).join(id);
                let ps = crate::parquet_segment::ParquetSegment::with_index_cache_and_location(
                    seg_dir,
                    Arc::clone(&self.schema),
                    None,
                    None,
                    None,
                    *row_count,
                    Arc::clone(&self.star_tree_cache),
                    self.inverted_cache.as_ref().map(Arc::clone),
                    self.bloom_cache.as_ref().map(Arc::clone),
                    self.range_cache.as_ref().map(Arc::clone),
                    parquet_location.clone(),
                    *size_bytes,
                );
                // S3-backed segments need the store config so the scan path can
                // stream them (otherwise they resolve to a removed local file).
                let ps = if parquet_location.is_some() {
                    if let Some(ref osc) = self.object_store_config {
                        ps.with_object_store_config(Arc::clone(osc))
                    } else {
                        ps
                    }
                } else {
                    ps
                };
                Arc::new(ps)
            })
            .collect();
        let new_immutable = Arc::new(crate::table_provider::SegmentTable::new(
            Arc::clone(&self.schema),
            segments,
            Arc::clone(&self.parquet_metadata_cache),
        ));
        self.swap_immutable(new_immutable);
        Ok(())
    }
}

#[async_trait]
impl TableProvider for MutableTableProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::common::Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let t_scan = std::time::Instant::now();

        tracing::debug!(
            target: "query_profile",
            filters = filters.len(),
            ?limit,
            projection = projection.map(std::vec::Vec::len),
            "MutableTableProvider::scan",
        );
        // Clone the immutable table Arc under a brief read lock, then scan
        // outside the lock to avoid holding it across async work.
        let immutable = {
            let guard = self.immutable_table.read().map_err(|e| {
                datafusion::common::DataFusionError::Execution(format!(
                    "immutable table lock poisoned: {e}"
                ))
            })?;
            Arc::clone(&guard)
        };
        let immutable_plan = immutable.scan(state, projection, filters, limit).await?;

        // Snapshot all mutable segments under a brief read lock.
        // Pass projection to snapshot_projected so we only cast needed columns.
        // Skip projection for empty index lists (e.g. COUNT(*)) since a
        // zero-column RecordBatch can't represent a nonzero row count.
        let proj_slice = projection
            .filter(|v| !v.is_empty())
            .map(std::vec::Vec::as_slice);
        let snapshots = {
            let guard = self.mutable_segments.read().map_err(|e| {
                datafusion::common::DataFusionError::Execution(format!(
                    "mutable segments lock poisoned: {e}"
                ))
            })?;
            guard
                .iter()
                .map(|seg| seg.snapshot_projected(proj_slice))
                .collect::<Vec<_>>()
        };

        // Build MemoryExec plans from non-empty snapshots.
        // When we projected during snapshot, the batches already have the
        // projected schema, so pass projection=None to MemorySourceConfig.
        let mut mutable_plans: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
        for snapshot_result in snapshots {
            let batches = snapshot_result.map_err(|e| {
                datafusion::common::DataFusionError::Execution(format!(
                    "failed to snapshot mutable segment: {e}"
                ))
            })?;
            if batches.is_empty() {
                continue;
            }
            let mem_plan = if proj_slice.is_some() {
                let batch_schema = batches[0].schema();
                MemorySourceConfig::try_new_exec(&[batches], batch_schema, None)?
            } else {
                MemorySourceConfig::try_new_exec(
                    &[batches],
                    Arc::clone(&self.schema),
                    projection.cloned(),
                )?
            };
            mutable_plans.push(mem_plan);
        }

        // Determine whether the immutable plan produces any data. An EmptyExec
        // with no rows means there are no Parquet segments.
        let immutable_is_empty = immutable_plan
            .as_any()
            .downcast_ref::<EmptyExec>()
            .is_some();
        let plan = match (immutable_is_empty, mutable_plans.is_empty()) {
            // No mutable data — return the immutable plan as-is (may be
            // EmptyExec if there are no Parquet segments either).
            (_, true) => Ok(immutable_plan),

            // Only mutable segments have data.
            (true, false) => UnionExec::try_new(mutable_plans),

            // Both have data — union everything together.
            (false, false) => {
                let mut all_plans = Vec::with_capacity(1 + mutable_plans.len());
                all_plans.push(immutable_plan);
                all_plans.extend(mutable_plans);
                UnionExec::try_new(all_plans)
            }
        };

        tracing::debug!(
            target: "query_profile",
            total_us = t_scan.elapsed().as_micros(),
            "MutableTableProvider::scan complete",
        );

        plan
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::prelude::*;
    use tempfile::TempDir;

    use super::*;
    use crate::segment::write_segment;
    use crate::table_provider::SegmentTable;

    /// Helper: write a small CSV file and return its path.
    fn write_csv(dir: &std::path::Path, name: &str, content: &str) -> std::path::PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, content).expect("failed to write CSV file");
        path
    }

    /// Helper: create a test schema matching the CSV columns.
    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("city", DataType::Utf8, false),
            Field::new("country", DataType::Utf8, false),
            Field::new("population", DataType::Int64, false),
        ]))
    }

    /// Helper: create a `RecordBatch` for the test schema.
    fn make_batch(
        schema: &SchemaRef,
        cities: &[&str],
        countries: &[&str],
        populations: &[i64],
    ) -> datafusion::arrow::array::RecordBatch {
        datafusion::arrow::array::RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(StringArray::from(
                    cities.iter().copied().collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    countries.iter().copied().collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(populations.to_vec())),
            ],
        )
        .expect("failed to create test RecordBatch")
    }

    #[tokio::test]
    async fn scan_combines_immutable_and_mutable_data() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).unwrap();

        // Create a Parquet segment from CSV (immutable data).
        let csv = write_csv(
            &csv_dir,
            "immutable.csv",
            "city,country,population\nTokyo,Japan,13960000\nDelhi,India,11030000\n",
        );
        let (schema, meta) = write_segment(
            &csv,
            "hybrid_test",
            &data_dir,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write_segment should succeed");

        let seg_dir = data_dir.join("tables").join("hybrid_test").join(&meta.id);

        let seg = Arc::new(crate::parquet_segment::ParquetSegment::new(
            seg_dir,
            Arc::clone(&schema),
            None,
            None,
            meta.row_count,
        ));
        let immutable_table: Arc<dyn TableProvider> = Arc::new(SegmentTable::new(
            Arc::clone(&schema),
            vec![seg],
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        ));

        // Create a mutable segment with different data.
        let mutable_seg = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        mutable_seg
            .append(
                make_batch(
                    &schema,
                    &["London", "Paris"],
                    &["UK", "France"],
                    &[8982000, 2161000],
                ),
                10,
            )
            .expect("append should succeed");

        let mutable_segments = Arc::new(RwLock::new(vec![mutable_seg]));

        // Create the MutableTableProvider and register it with DataFusion.
        let provider = MutableTableProvider::new(
            schema,
            immutable_table,
            mutable_segments,
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        );
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.register_table("hybrid_test", Arc::new(provider))
            .expect("register_table should succeed");

        // Query: COUNT(*) should return 4 (2 immutable + 2 mutable rows).
        let df = ctx
            .sql("SELECT COUNT(*) AS cnt FROM hybrid_test")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        assert_eq!(results.len(), 1, "should have one result batch");
        let batch = &results[0];
        let count_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be Int64");
        assert_eq!(
            count_col.value(0),
            4,
            "COUNT(*) should return 4 (2 immutable + 2 mutable)"
        );
    }

    #[tokio::test]
    async fn scan_with_filter_across_both_sources() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).unwrap();

        let csv = write_csv(
            &csv_dir,
            "immutable.csv",
            "city,country,population\nTokyo,Japan,13960000\nDelhi,India,11030000\n",
        );
        let (schema, meta) = write_segment(
            &csv,
            "filter_hybrid",
            &data_dir,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write_segment should succeed");

        let seg_dir = data_dir.join("tables").join("filter_hybrid").join(&meta.id);

        let seg = Arc::new(crate::parquet_segment::ParquetSegment::new(
            seg_dir,
            Arc::clone(&schema),
            None,
            None,
            meta.row_count,
        ));
        let immutable_table: Arc<dyn TableProvider> = Arc::new(SegmentTable::new(
            Arc::clone(&schema),
            vec![seg],
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        ));

        let mutable_seg = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        mutable_seg
            .append(
                make_batch(&schema, &["Shanghai"], &["China"], &[24870000]),
                5,
            )
            .expect("append should succeed");

        let mutable_segments = Arc::new(RwLock::new(vec![mutable_seg]));
        let provider = MutableTableProvider::new(
            schema,
            immutable_table,
            mutable_segments,
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        );
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.register_table("filter_hybrid", Arc::new(provider))
            .expect("register_table should succeed");

        // Filter: population > 12_000_000 should match Tokyo (immutable) and
        // Shanghai (mutable).
        let df = ctx
            .sql("SELECT city FROM filter_hybrid WHERE population > 12000000 ORDER BY city")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        let row_count: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(row_count, 2, "should match Tokyo and Shanghai (both > 12M)");
    }

    #[tokio::test]
    async fn scan_with_only_mutable_data() {
        let schema = test_schema();

        // Empty immutable table (no Parquet segments).
        let immutable_table: Arc<dyn TableProvider> = Arc::new(SegmentTable::new(
            Arc::clone(&schema),
            vec![],
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        ));

        let mutable_seg = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        mutable_seg
            .append(
                make_batch(&schema, &["Berlin"], &["Germany"], &[3645000]),
                1,
            )
            .expect("append should succeed");

        let mutable_segments = Arc::new(RwLock::new(vec![mutable_seg]));
        let provider = MutableTableProvider::new(
            schema,
            immutable_table,
            mutable_segments,
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        );
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.register_table("mutable_only", Arc::new(provider))
            .expect("register_table should succeed");

        let df = ctx
            .sql("SELECT city, population FROM mutable_only")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        let row_count: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(row_count, 1, "should return 1 row from mutable segment");
    }

    #[tokio::test]
    async fn scan_both_empty_returns_empty() {
        let schema = test_schema();

        let immutable_table: Arc<dyn TableProvider> = Arc::new(SegmentTable::new(
            Arc::clone(&schema),
            vec![],
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        ));
        let mutable_segments = Arc::new(RwLock::new(Vec::<Arc<MutableSegment>>::new()));

        let provider = MutableTableProvider::new(
            schema,
            immutable_table,
            mutable_segments,
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        );
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.register_table("empty_hybrid", Arc::new(provider))
            .expect("register_table should succeed");

        let df = ctx
            .sql("SELECT COUNT(*) AS cnt FROM empty_hybrid")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        let batch = &results[0];
        let count_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be Int64");
        assert_eq!(
            count_col.value(0),
            0,
            "empty hybrid table should have 0 rows"
        );
    }

    #[tokio::test]
    async fn scan_multiple_mutable_segments() {
        let schema = test_schema();

        let immutable_table: Arc<dyn TableProvider> = Arc::new(SegmentTable::new(
            Arc::clone(&schema),
            vec![],
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        ));

        // Create two mutable segments (simulating two Kafka partitions).
        let seg1 = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        seg1.append(make_batch(&schema, &["Tokyo"], &["Japan"], &[13960000]), 1)
            .expect("append should succeed");

        let seg2 = Arc::new(MutableSegment::new(Arc::clone(&schema), 1, 0));
        seg2.append(
            make_batch(
                &schema,
                &["London", "Paris"],
                &["UK", "France"],
                &[8982000, 2161000],
            ),
            2,
        )
        .expect("append should succeed");

        let mutable_segments = Arc::new(RwLock::new(vec![seg1, seg2]));
        let provider = MutableTableProvider::new(
            schema,
            immutable_table,
            mutable_segments,
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        );
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.register_table("multi_mutable", Arc::new(provider))
            .expect("register_table should succeed");

        let df = ctx
            .sql("SELECT COUNT(*) AS cnt FROM multi_mutable")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        let batch = &results[0];
        let count_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be Int64");
        assert_eq!(
            count_col.value(0),
            3,
            "should return 3 rows across two mutable segments"
        );
    }
}
