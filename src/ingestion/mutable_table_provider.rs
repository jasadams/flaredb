// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! A composite `TableProvider` that unions immutable Parquet segments with
//! in-memory mutable segments for real-time query access during streaming
//! ingestion.
//!
//! Every reader takes one [`crate::table_snapshot::TableSnapshot`] and builds
//! its whole plan from it. Writers clone-build-swap that snapshot in one step
//! under a per-table writer lock; there is no publication fence and no retry.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, RwLock};

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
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
use crate::table_snapshot::{
    MaterializationGate, MutableSegmentView, TableSnapshot, TableSnapshotReader,
    next_mutable_snapshot,
};

/// Shared registry mapping `table_name → live MutableTableProvider`.
///
/// Ingestion registers each table's provider here when streaming starts so
/// that background tasks (e.g. index builds) can publish the new segment set
/// through the same snapshot path.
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
/// The reader-facing view is one immutable [`TableSnapshot`]. The mutable
/// segment list behind it is written only by this table's writers.
pub struct MutableTableProvider {
    schema: SchemaRef,
    seal_lock: Arc<tokio::sync::Mutex<()>>,
    /// Serializes snapshot publication: every writer holds it while it mutates
    /// live state and publishes the next snapshot, so no two writers can
    /// interleave a clone-build-swap.
    publication: Mutex<()>,
    /// Readers hold a permit while they copy a snapshot's mutable rows; a seal
    /// takes the seal permit while it retires the rows it sealed.
    materialization: Arc<MaterializationGate>,
    snapshot: Arc<RwLock<Arc<TableSnapshot>>>,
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
    /// `OlapSchema`. Held so sealed segments rebuilt from the catalog use the
    /// same cache (FLA-113).
    star_tree_cache: Arc<StarTreeIndexCache>,
    /// Shared LRU cache for inverted indexes (see `star_tree_cache`).
    inverted_cache: Option<Arc<InvertedIndexCache>>,
    /// Shared LRU cache for bloom filters (see `star_tree_cache`).
    bloom_cache: Option<Arc<BloomFilterCache>>,
    /// Shared LRU cache for range indexes (see `star_tree_cache`).
    range_cache: Option<Arc<RangeIndexCache>>,
    /// Per-segment upsert validity bitmaps (the SAME shared registry the writer
    /// hydrates at startup). The snapshot binds the generation captured when it
    /// was published. `None` for append-only deployments.
    bitmap_registry: Option<crate::bitmap_registry::BitmapRegistry>,
}

impl fmt::Debug for MutableTableProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let snapshot = self
            .snapshot
            .read()
            .ok()
            .map(|snapshot| Arc::clone(&snapshot));
        f.debug_struct("MutableTableProvider")
            .field("schema", &self.schema)
            .field("snapshot", &snapshot)
            .finish_non_exhaustive()
    }
}

impl MutableTableProvider {
    /// Create a new `MutableTableProvider` from the table schema, an initial
    /// immutable provider (typically a `SegmentTable`) and the shared list of
    /// active mutable segments.
    ///
    /// The provided immutable provider seeds the snapshot. Catalog-backed
    /// callers then publish the catalog's current segment set with
    /// [`Self::refresh_from_catalog`]; the seed exists so tests and callers
    /// that hold an already-built provider need no second source of truth.
    pub fn new(
        schema: SchemaRef,
        immutable_table: Arc<dyn TableProvider>,
        mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>>,
        parquet_metadata_cache: Arc<ParquetMetadataCache>,
    ) -> Result<Self> {
        let seed = Self::seed_snapshot(&immutable_table, &mutable_segments)?;
        drop(immutable_table);
        Ok(Self {
            schema,
            seal_lock: Arc::new(tokio::sync::Mutex::new(())),
            publication: Mutex::new(()),
            materialization: MaterializationGate::new(),
            snapshot: Arc::new(RwLock::new(Arc::new(seed))),
            mutable_segments,
            parquet_metadata_cache,
            object_store_config: None,
            star_tree_cache: Arc::new(StarTreeIndexCache::new(0)),
            inverted_cache: None,
            bloom_cache: None,
            range_cache: None,
            bitmap_registry: None,
        })
    }

    fn seed_snapshot(
        immutable_table: &Arc<dyn TableProvider>,
        mutable_segments: &Arc<RwLock<Vec<Arc<MutableSegment>>>>,
    ) -> Result<TableSnapshot> {
        let (sealed_metadata, sealed, validity, reader_policy) = if let Some(table) =
            immutable_table.downcast_ref::<crate::table_provider::SegmentTable>()
        {
            let metadata = table
                .segments()
                .iter()
                .map(|segment| {
                    segment
                        .catalog_metadata()
                        .context("initial immutable segment has no catalog identity")
                })
                .collect::<Result<Vec<_>>>()?;
            let validity = table.validity_generation()?.map(Arc::new);
            (
                Arc::from(metadata),
                Arc::from(table.segments().to_vec()),
                validity,
                table.reader_policy().cloned(),
            )
        } else {
            (Arc::from(Vec::new()), Arc::from(Vec::new()), None, None)
        };
        let mutable = Self::mutable_views(mutable_segments, None)?;
        Ok(TableSnapshot::new(
            None,
            sealed_metadata,
            sealed,
            mutable,
            validity,
            reader_policy,
        ))
    }

    fn mutable_views(
        mutable_segments: &Arc<RwLock<Vec<Arc<MutableSegment>>>>,
        retired: Option<&Arc<MutableSegment>>,
    ) -> Result<Arc<[MutableSegmentView]>> {
        let segments = mutable_segments
            .read()
            .map_err(|error| anyhow::anyhow!("mutable list poisoned: {error}"))?;
        let mut views = Vec::with_capacity(segments.len());
        for segment in segments.iter() {
            let visible_rows = if retired.is_some_and(|retired| Arc::ptr_eq(retired, segment)) {
                0
            } else {
                segment.num_rows()
            };
            views.push(MutableSegmentView::new(
                Arc::clone(segment),
                visible_rows,
                segment.validity_snapshot()?,
            ));
        }
        drop(segments);
        Ok(Arc::from(views))
    }

    /// The table's seal lock. Every partition's flush and every `.load` takes it
    /// from before the Iceberg commit until publication ends, so commit order,
    /// publication order and the order restart rebuilds in are one order.
    pub fn seal_lock(&self) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(&self.seal_lock)
    }

    /// A reader handle on this table's snapshot cell and materialization gate.
    #[must_use]
    pub fn reader(&self) -> TableSnapshotReader {
        TableSnapshotReader::new(
            Arc::clone(&self.snapshot),
            Arc::clone(&self.materialization),
        )
    }

    /// The current snapshot. The lock is held only to clone the `Arc`.
    ///
    /// # Errors
    /// The snapshot lock is poisoned.
    pub fn snapshot(&self) -> Result<Arc<TableSnapshot>> {
        self.snapshot
            .read()
            .map(|snapshot| Arc::clone(&snapshot))
            .map_err(|error| anyhow::anyhow!("table snapshot lock poisoned: {error}"))
    }

    /// The writer lock that makes every publication a single clone-build-swap.
    ///
    /// # Errors
    /// The lock is poisoned.
    pub(crate) fn publication_writer(&self) -> Result<std::sync::MutexGuard<'_, ()>> {
        self.publication
            .lock()
            .map_err(|error| anyhow::anyhow!("table publication lock poisoned: {error}"))
    }

    fn publish(&self, next: TableSnapshot) -> Result<()> {
        let mut snapshot = self
            .snapshot
            .write()
            .map_err(|error| anyhow::anyhow!("table snapshot lock poisoned: {error}"))?;
        *snapshot = Arc::new(next);
        drop(snapshot);
        Ok(())
    }

    /// Add the source of a partition that joined after the provider was built
    /// (a topic that appeared later, or partitions added to it). The segment
    /// becomes reader-visible in one snapshot swap.
    ///
    /// # Errors
    /// The partition already has a source, or a lock is poisoned.
    pub fn add_partition(&self, table_name: &str, segment: &Arc<MutableSegment>) -> Result<()> {
        let _writer = self.publication_writer()?;
        let _seal = self.materialization.seal();
        anyhow::ensure!(
            !self
                .mutable_segments
                .read()
                .map_err(|error| anyhow::anyhow!("mutable list poisoned: {error}"))?
                .iter()
                .any(|current| current.partition() == segment.partition()),
            "partition {} already has a source",
            segment.partition()
        );
        self.mutable_segments
            .write()
            .map_err(|error| anyhow::anyhow!("mutable list poisoned: {error}"))?
            .push(Arc::clone(segment));
        self.publish_mutable_locked(table_name)?;
        Ok(())
    }

    /// Rebuild the live view from the current mutable state and publish it.
    ///
    /// This is the one function a writer calls after appending or invalidating
    /// rows outside [`crate::upsert::manager::Admission`] (tests and manual
    /// maintenance). Production ingestion publishes through `Admission`.
    ///
    /// # Errors
    /// A lock is poisoned or a validity bitmap is unavailable.
    pub fn publish_current(&self, table_name: &str) -> Result<()> {
        let _writer = self.publication_writer()?;
        let _seal = self.materialization.seal();
        self.publish_mutable_locked(table_name)
    }

    /// Publish a sealed segment and retire the rows it took from `flushed`, as
    /// one snapshot.
    ///
    /// The caller must already have made the segment durable in the catalog and
    /// its validity generation visible; this is the publication step after the
    /// Iceberg commit, shared by the ingestion task and tests.
    ///
    /// # Errors
    /// The table or a lock is missing, or the segment is not in the catalog.
    pub fn publish_sealed(
        &self,
        catalog: &Arc<RwLock<Catalog>>,
        table_name: &str,
        flushed: &Arc<MutableSegment>,
    ) -> Result<()> {
        let _writer = self.publication_writer()?;
        self.publish_sealed_locked(catalog, table_name, flushed)
    }

    /// Rebuild the sealed segment set from the catalog and publish it.    ///
    /// Called after any operation that changes a table's segment set outside
    /// the flush path (index build, `.load`, startup recovery), so queries stop
    /// referencing removed segment files.
    ///
    /// # Errors
    /// The table or an immutable segment is missing, or a lock is poisoned.
    pub fn refresh_from_catalog(
        &self,
        catalog: &Arc<RwLock<Catalog>>,
        table_name: &str,
    ) -> Result<()> {
        let _writer = self.publication_writer()?;
        let _seal = self.materialization.seal();
        self.publish_from_catalog_locked(catalog, table_name, None)
    }

    /// Remove every mutable source (ingestion stopped) and publish the empty
    /// hot tier while keeping the sealed snapshot.
    ///
    /// # Errors
    /// A lock is poisoned.
    pub fn clear_mutable(&self, table_name: &str) -> Result<()> {
        let _writer = self.publication_writer()?;
        let _seal = self.materialization.seal();
        self.mutable_segments
            .write()
            .map_err(|error| anyhow::anyhow!("mutable list poisoned: {error}"))?
            .clear();
        self.publish_mutable_locked(table_name)
    }

    /// Publish the next snapshot from the catalog and the live mutable list.
    /// The caller holds the writer lock.
    pub(crate) fn publish_from_catalog_locked(
        &self,
        catalog: &Arc<RwLock<Catalog>>,
        table_name: &str,
        retired: Option<&Arc<MutableSegment>>,
    ) -> Result<()> {
        let (table_uuid, sealed_metadata, sealed, reader_policy) =
            self.build_sealed_from_catalog(catalog, table_name)?;
        let validity = self.capture_validity(table_name)?;
        let mutable = Self::mutable_views(&self.mutable_segments, retired)?;
        self.publish(TableSnapshot::new(
            Some(table_uuid),
            sealed_metadata,
            sealed,
            mutable,
            validity,
            reader_policy,
        ))
    }

    /// Run one catalog/validity change and publish the snapshot that reflects
    /// it, with no other writer able to interleave.
    ///
    /// # Errors
    /// The change fails, or a lock is poisoned.
    pub(crate) fn with_publication<T>(
        &self,
        catalog: &Arc<RwLock<Catalog>>,
        table_name: &str,
        change: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let _writer = self.publication_writer()?;
        let _seal = self.materialization.seal();
        let result = change()?;
        self.publish_from_catalog_locked(catalog, table_name, None)?;
        Ok(result)
    }

    /// Publish the next snapshot after a mutable or validity change.
    /// The caller holds the writer lock.
    pub(crate) fn publish_mutable_locked(&self, table_name: &str) -> Result<()> {
        let current = self.snapshot()?;
        let validity = self.capture_validity(table_name)?;
        let mutable = Self::mutable_views(&self.mutable_segments, None)?;
        self.publish(next_mutable_snapshot(&current, mutable, validity))
    }

    fn capture_validity(
        &self,
        table_name: &str,
    ) -> Result<Option<Arc<crate::bitmap_registry::TableValidity>>> {
        crate::bitmap_registry::current_table_validity(self.bitmap_registry.as_ref(), table_name)
            .map(|validity| validity.map(Arc::new))
            .map_err(|error| anyhow::anyhow!("validity registry unavailable: {error}"))
    }

    fn build_sealed_from_catalog(
        &self,
        catalog: &Arc<RwLock<Catalog>>,
        table_name: &str,
    ) -> Result<SealedGeneration> {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found in catalog"))?;
        let table_uuid = table_meta.table_uuid().to_owned();
        let reader_policy = table_meta.reader_policy().cloned();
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
        // Capture the indexed-column sets so can_prune() on the rebuilt
        // immutable segments can gate inverted/bloom index-file loads on column
        // membership (FLA-119).
        let inverted_columns = table_meta
            .inverted_index_columns()
            .map(Arc::<[String]>::from);
        let bloom_columns = Arc::<[String]>::from(table_meta.bloom_filter_column_names());
        // Build the per-table index overlay from catalog ground truth so the
        // rebuilt immutable segments resolve index artifacts through the shared
        // catalog seam (FLA Phase 1).
        let index_catalog: Arc<dyn crate::index_catalog::IndexCatalog> = Arc::new(
            crate::index_catalog::ManifestIndexCatalog::from_table(table_name, table_meta),
        );
        let segments: Vec<Arc<crate::parquet_segment::ParquetSegment>> = seg_data
            .iter()
            .map(|(id, row_count, parquet_location, size_bytes)| {
                let seg_dir = data_dir.join("tables").join(table_name).join(id);
                // Validity is bound by the snapshot when a reader plans; this
                // segment list is the publication's sealed generation only.
                let ps = crate::parquet_segment::ParquetSegment::with_index_cache_and_location(
                    seg_dir,
                    Arc::clone(&self.schema),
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
                let ps = if parquet_location.starts_with("s3://") {
                    if let Some(ref osc) = self.object_store_config {
                        ps.with_object_store_config(Arc::clone(osc))
                    } else {
                        ps
                    }
                } else {
                    ps
                };
                let ps = ps.with_metadata_cache(Arc::clone(&self.parquet_metadata_cache));
                let ps = ps
                    .with_index_columns(inverted_columns.clone(), Some(Arc::clone(&bloom_columns)));
                let ps = ps.with_index_catalog(Arc::clone(&index_catalog), table_name);
                Arc::new(ps)
            })
            .collect();
        drop(cat);
        Ok((
            table_uuid,
            Arc::from(table_meta_segments(&seg_data)),
            Arc::from(segments),
            reader_policy,
        ))
    }

    /// Publish a newly committed segment and retire the mutable rows it took,
    /// as one snapshot.
    ///
    /// The caller holds the writer lock and has already made the segment
    /// durable in the catalog and its validity generation visible. The rows
    /// stay readable until the write side of the materialization gate closes,
    /// then the flushed buffer is cleared.
    pub(crate) fn publish_sealed_locked(
        &self,
        catalog: &Arc<RwLock<Catalog>>,
        table_name: &str,
        flushed: &Arc<MutableSegment>,
    ) -> Result<()> {
        let _seal = self.materialization.seal();
        self.publish_from_catalog_locked(catalog, table_name, Some(flushed))?;
        flushed.drop_flushed()?;
        Ok(())
    }

    /// Attach an S3 object storage config so immutable segments rebuilt from the
    /// catalog are S3-aware.
    #[must_use]
    pub fn with_object_store_config(
        mut self,
        config: Option<Arc<crate::object_storage::ObjectStorageConfig>>,
    ) -> Self {
        self.object_store_config = config;
        self
    }

    /// Attach the process-wide index LRU caches so immutable segments rebuilt
    /// from the catalog share the same caches as `OlapSchema` and the
    /// `SegmentQuery` path (FLA-113).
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

    /// Attach the shared per-segment upsert validity-bitmap registry.
    ///
    /// Pass the SAME registry the writer hydrates at startup and that
    /// `OlapSchema` uses; every published snapshot binds the generation it
    /// captured.
    #[must_use]
    pub fn with_bitmap_registry(
        mut self,
        registry: crate::bitmap_registry::BitmapRegistry,
    ) -> Self {
        self.bitmap_registry = Some(registry);
        self
    }

    /// Snapshot whether each sealed segment currently carries a validity
    /// bitmap (`true` = the published generation has one), in segment order.
    ///
    /// # Panics
    ///
    /// Panics if the snapshot lock is poisoned. That is an invariant violation,
    /// not a recoverable state to paper over.
    #[must_use]
    pub fn immutable_validity_flags(&self) -> Vec<bool> {
        let snapshot = self
            .snapshot
            .read()
            .expect("table snapshot lock poisoned while reading validity flags");
        snapshot
            .sealed_metadata()
            .iter()
            .map(|segment| {
                snapshot
                    .validity()
                    .is_some_and(|validity| validity.segment(&segment.id).is_some())
            })
            .collect()
    }

    /// Freeze the existing in-memory hot tier alongside admitted cold metadata.
    /// The caller holds native catalog/retirement serialization. Memoized Arrow
    /// snapshots clone buffers; no raw history or query result is materialized.
    pub(crate) fn admit_with_immutable(
        &self,
        immutable: Arc<dyn TableProvider>,
        batches: Vec<RecordBatch>,
    ) -> Result<Arc<dyn TableProvider>> {
        let hot =
            datafusion::datasource::MemTable::try_new(Arc::clone(&self.schema), vec![batches])?;
        Ok(Arc::new(AdmittedMutableProvider {
            schema: Arc::clone(&self.schema),
            immutable,
            hot,
        }))
    }
}

/// One sealed generation: the table generation, its catalog metadata, the
/// Parquet segments and the reader policy the segments carry.
type SealedGeneration = (
    String,
    Arc<[crate::catalog::SegmentMetadata]>,
    Arc<[Arc<crate::parquet_segment::ParquetSegment>]>,
    Option<crate::read_lifetime::ReaderPolicy>,
);

/// Segment metadata carried by a snapshot, in catalog order.
fn table_meta_segments(
    seg_data: &[(String, usize, String, u64)],
) -> Vec<crate::catalog::SegmentMetadata> {
    seg_data
        .iter()
        .map(
            |(id, row_count, parquet_location, size_bytes)| crate::catalog::SegmentMetadata {
                id: id.clone(),
                row_count: *row_count,
                size_bytes: *size_bytes,
                parquet_location: parquet_location.clone(),
                indexes: crate::index_state::SegmentIndexes::default(),
            },
        )
        .collect()
}

#[async_trait]
impl TableProvider for MutableTableProvider {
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
        let proj_slice = projection
            .filter(|v| !v.is_empty())
            .map(std::vec::Vec::as_slice)
            .map(<[usize]>::to_vec);
        let projected = proj_slice.is_some();
        let reader = self.reader();
        let schema = Arc::clone(&self.schema);
        let cache = Arc::clone(&self.parquet_metadata_cache);
        let (immutable, snapshots) = tokio::task::spawn_blocking(move || {
            reader.read(|snapshot| {
                let batches = snapshot.materialize_mutable(proj_slice.as_deref())?;
                let immutable = snapshot.sealed_table(Arc::clone(&schema), cache);
                Ok((immutable, batches))
            })
        })
        .await
        .map_err(|error| {
            datafusion::common::DataFusionError::Execution(format!(
                "mutable capture task failed: {error}"
            ))
        })?
        .map_err(|error| datafusion::common::DataFusionError::Execution(error.to_string()))?;

        let immutable_plan = immutable.scan(state, projection, filters, limit).await?;

        // Build one MemoryExec plan from the snapshot's mutable rows.
        // When we projected during snapshot, the batches already have the
        // projected schema, so pass projection=None to MemorySourceConfig.
        let mut mutable_plans: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
        if !snapshots.is_empty() {
            let mem_plan = if projected {
                let batch_schema = snapshots[0].schema();
                MemorySourceConfig::try_new_exec(&[snapshots], batch_schema, None)?
            } else {
                MemorySourceConfig::try_new_exec(
                    &[snapshots],
                    Arc::clone(&self.schema),
                    projection.cloned(),
                )?
            };
            mutable_plans.push(mem_plan);
        }

        // Determine whether the immutable plan produces any data. An EmptyExec
        // with no rows means there are no Parquet segments.
        let immutable_is_empty = immutable_plan.downcast_ref::<EmptyExec>().is_some();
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

/// Query-owned hot batches plus a generation-bound cold provider.
#[derive(Debug)]
struct AdmittedMutableProvider {
    schema: SchemaRef,
    immutable: Arc<dyn TableProvider>,
    hot: datafusion::datasource::MemTable,
}
#[async_trait]
impl TableProvider for AdmittedMutableProvider {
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
        Ok(filters
            .iter()
            .map(|filter| {
                if filter.is_volatile() {
                    TableProviderFilterPushDown::Unsupported
                } else {
                    // Children provide pruning hints; the union always retains
                    // an exact residual above both frozen inputs.
                    TableProviderFilterPushDown::Inexact
                }
            })
            .collect())
    }
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let lifetime = state
            .config()
            .get_extension::<crate::read_lifetime::ReadLifetime>()
            .ok_or_else(|| {
                datafusion::common::DataFusionError::External(Box::new(
                    crate::read_lifetime::ReadLifetimeError::MissingLifetime,
                ))
            })?;
        lifetime.check()?;
        let cold_filters = admitted_child_filters(self.immutable.as_ref(), filters)?;
        let hot_filters = admitted_child_filters(&self.hot, filters)?;
        // Limits apply after the upper residual, including when a child accepts
        // no hints. Limiting unfiltered candidates could discard the first match.
        let child_limit = if filters.is_empty() { limit } else { None };
        let cold = lifetime
            .run(
                self.immutable
                    .scan(state, projection, &cold_filters, child_limit),
            )
            .await??;
        let hot = lifetime
            .run(self.hot.scan(state, projection, &hot_filters, child_limit))
            .await??;
        lifetime.check()?;
        UnionExec::try_new(vec![cold, hot])
    }
}

/// Respect each frozen child's filter contract without duplicating volatile
/// evaluation. An unsupported hint remains exclusively in the upper residual.
fn admitted_child_filters(
    child: &dyn TableProvider,
    filters: &[Expr],
) -> datafusion::common::Result<Vec<Expr>> {
    let candidates: Vec<_> = filters
        .iter()
        .filter(|filter| !filter.is_volatile())
        .collect();
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    let capabilities = child.supports_filters_pushdown(&candidates)?;
    if capabilities.len() != candidates.len() {
        return Err(datafusion::common::DataFusionError::Internal(format!(
            "admitted child returned {} filter capabilities for {} expressions",
            capabilities.len(),
            candidates.len(),
        )));
    }
    Ok(candidates
        .into_iter()
        .zip(capabilities)
        .filter_map(|(filter, capability)| match capability {
            TableProviderFilterPushDown::Exact | TableProviderFilterPushDown::Inexact => {
                Some(filter.clone())
            }
            TableProviderFilterPushDown::Unsupported => None,
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::prelude::*;
    use tempfile::TempDir;

    use super::*;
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
    async fn seal_snapshot_moves_rows_from_mutable_to_sealed_once() {
        let tmp = TempDir::new().unwrap();
        let schema = test_schema();
        let mut catalog = Catalog::new(tmp.path());
        catalog.create_table("cities", Arc::clone(&schema)).unwrap();
        let catalog = Arc::new(RwLock::new(catalog));
        let source = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        source
            .append(make_batch(&schema, &["Tokyo"], &["Japan"], &[10]), 1)
            .unwrap();
        let list = Arc::new(RwLock::new(vec![Arc::clone(&source)]));
        let provider = Arc::new(
            MutableTableProvider::new(
                Arc::clone(&schema),
                Arc::new(SegmentTable::new(
                    Arc::clone(&schema),
                    vec![],
                    Arc::new(ParquetMetadataCache::new(0)),
                )),
                list,
                Arc::new(ParquetMetadataCache::new(0)),
            )
            .unwrap(),
        );
        provider.refresh_from_catalog(&catalog, "cities").unwrap();
        assert_eq!(count_via_scan(&provider, "cities").await, 1);

        let (captured, offset) = source.freeze_capture().unwrap();
        let (_warehouse, sink) = crate::test_utils::file_catalog_sink("flaredb").await;
        let meta = crate::test_utils::seal_plain(
            &sink,
            tmp.path(),
            "cities",
            schema,
            captured.to_vec(),
            0,
            offset,
        )
        .await;
        catalog
            .write()
            .unwrap()
            .add_segment("cities", meta)
            .unwrap();
        // The sealed segment and the retired mutable rows become visible in one
        // snapshot; a reader that materializes before the swap sees the mutable
        // rows, never both.
        let before = provider.reader();
        let old_rows = before
            .read(|snapshot| Ok(snapshot.materialize_mutable(None)?))
            .unwrap();
        assert_eq!(old_rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        {
            let _writer = provider.publication_writer().unwrap();
            provider
                .publish_sealed_locked(&catalog, "cities", &source)
                .unwrap();
        }
        assert_eq!(count_via_scan(&provider, "cities").await, 1);
        assert!(source.snapshot_projected(None).unwrap().is_empty());
        let after = provider.reader();
        assert!(
            after
                .read(|snapshot| Ok(snapshot.materialize_mutable(None)?))
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn append_publication_increases_only_the_visible_row_count() {
        let schema = test_schema();
        let segment = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        let provider = MutableTableProvider::new(
            Arc::clone(&schema),
            Arc::new(SegmentTable::new(
                Arc::clone(&schema),
                vec![],
                Arc::new(ParquetMetadataCache::new(0)),
            )),
            Arc::new(RwLock::new(vec![Arc::clone(&segment)])),
            Arc::new(ParquetMetadataCache::new(0)),
        )
        .unwrap();
        let before = provider.snapshot().unwrap();
        assert_eq!(before.mutable()[0].visible_rows(), 0);
        segment
            .append(make_batch(&schema, &["Delhi"], &["India"], &[20]), 2)
            .unwrap();
        {
            let _writer = provider.publication_writer().unwrap();
            provider.publish_mutable_locked("cities").unwrap();
        }
        let after = provider.snapshot().unwrap();
        assert_eq!(after.mutable()[0].visible_rows(), 1);
        let rows = after.materialize_mutable(None).unwrap();
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        // The old snapshot still shows the rows it was taken with.
        assert_eq!(before.mutable()[0].visible_rows(), 0);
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
        let (schema, meta) = crate::test_utils::seal_csv_segment(
            &data_dir,
            "hybrid_test",
            &csv,
            crate::ingestion::flush::SealIndexConfig::default(),
            Default::default(),
        )
        .await;

        let seg_dir = data_dir.join("tables").join("hybrid_test").join(&meta.id);

        let seg = Arc::new(crate::test_utils::sealed_parquet_segment(
            seg_dir,
            Arc::clone(&schema),
            &meta,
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
        )
        .unwrap();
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
        let (schema, meta) = crate::test_utils::seal_csv_segment(
            &data_dir,
            "filter_hybrid",
            &csv,
            crate::ingestion::flush::SealIndexConfig::default(),
            Default::default(),
        )
        .await;

        let seg_dir = data_dir.join("tables").join("filter_hybrid").join(&meta.id);

        let seg = Arc::new(crate::test_utils::sealed_parquet_segment(
            seg_dir,
            Arc::clone(&schema),
            &meta,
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
        )
        .unwrap();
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

    /// Run `SELECT COUNT(*)` through the REAL scan/SegmentQuery path of the
    /// provider and return the visible total. Registers a fresh
    /// `SessionContext` each call so DataFusion re-plans against the provider's
    /// current immutable+mutable state (AC3: this exercises `provider.scan`).
    async fn count_via_scan(provider: &Arc<MutableTableProvider>, table_name: &str) -> i64 {
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.register_table(table_name, Arc::clone(provider) as Arc<dyn TableProvider>)
            .expect("register_table should succeed");
        let df = ctx
            .sql(&format!("SELECT COUNT(*) AS cnt FROM {table_name}"))
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");
        let batch = &results[0];
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be Int64")
            .value(0)
    }

    /// FLA-118: `SELECT COUNT(*)` must never transiently drop during a
    /// mutable→immutable flush.
    ///
    /// Drives the flush handoff in the SAME ORDER production uses
    /// (`freeze_capture` → durable Parquet write → catalog `add_segment`+`save`
    /// → `refresh_from_catalog` → `drop_flushed`) and probes
    /// `COUNT(*)` through the real scan path at every observable point. The
    /// visible total must be monotonic non-decreasing and never fall below the
    /// pre-flush total (N×S + F).
    ///
    /// The vulnerable point is immediately after `freeze_capture` (where the
    /// OLD atomic `freeze()` would have already zeroed the mutable rows) and
    /// before `refresh_from_catalog` makes the new segment visible.
    /// On the pre-fix code this probe returns N×S (F short); with the two-phase
    /// split it returns N×S + F.
    #[tokio::test]
    async fn count_star_never_dips_across_flush_fla118() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let table_name = "fla118";

        // Immutable committed rows: N×S = 2.
        let csv = write_csv(
            &csv_dir,
            "immutable.csv",
            "city,country,population\nTokyo,Japan,13960000\nDelhi,India,11030000\n",
        );
        let (schema, meta) = crate::test_utils::seal_csv_segment(
            &data_dir,
            table_name,
            &csv,
            crate::ingestion::flush::SealIndexConfig::default(),
            Default::default(),
        )
        .await;

        // Build a catalog that knows about the committed segment so
        // refresh_from_catalog can rebuild the SegmentTable from it.
        let catalog = {
            let mut cat = crate::catalog::Catalog::new(&data_dir);
            cat.create_table(table_name, Arc::clone(&schema))
                .expect("create_table should succeed");
            cat.add_segment(table_name, meta.clone())
                .expect("add_segment should succeed");
            Arc::new(RwLock::new(cat))
        };

        let seg_dir = data_dir.join("tables").join(table_name).join(&meta.id);
        let seg = Arc::new(crate::test_utils::sealed_parquet_segment(
            seg_dir,
            Arc::clone(&schema),
            &meta,
        ));
        let immutable_table: Arc<dyn TableProvider> = Arc::new(SegmentTable::new(
            Arc::clone(&schema),
            vec![seg],
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        ));

        // Mutable segment holding F = 3 rows.
        let mutable_seg = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        mutable_seg
            .append(
                make_batch(
                    &schema,
                    &["London", "Paris", "Madrid"],
                    &["UK", "France", "Spain"],
                    &[8_982_000, 2_161_000, 3_223_000],
                ),
                3,
            )
            .expect("append should succeed");
        let mutable_segments = Arc::new(RwLock::new(vec![Arc::clone(&mutable_seg)]));

        let provider = Arc::new(
            MutableTableProvider::new(
                Arc::clone(&schema),
                immutable_table,
                mutable_segments,
                Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
            )
            .unwrap(),
        );

        let pre_flush = count_via_scan(&provider, table_name).await;
        assert_eq!(pre_flush, 5, "pre-flush COUNT(*) should be N×S + F = 2 + 3");

        // --- Flush handoff in production order ---

        // 1. Capture (does NOT drop the rows from the mutable snapshot).
        let (frozen, latest_offset) = mutable_seg
            .freeze_capture()
            .expect("freeze_capture should succeed");
        assert!(!frozen.is_empty(), "captured batches should be non-empty");

        // VULNERABLE POINT: rows captured but new segment not yet visible.
        // OLD atomic freeze() would already have zeroed the mutable rows here,
        // yielding 2. The two-phase split keeps them queryable → 5.
        let at_capture = count_via_scan(&provider, table_name).await;
        assert!(
            at_capture >= pre_flush,
            "COUNT(*) dipped after capture (FLA-118): expected >= {pre_flush}, got {at_capture}"
        );

        // 2. Durable Parquet write for the new immutable segment.
        let (_warehouse, sink) = crate::test_utils::file_catalog_sink("flaredb").await;
        let new_meta = crate::test_utils::seal_plain(
            &sink,
            &data_dir,
            table_name,
            Arc::clone(&schema),
            frozen.to_vec(),
            0,
            latest_offset,
        )
        .await;

        // Still must not have dropped (durability invariant — drop comes last).
        let at_parquet = count_via_scan(&provider, table_name).await;
        assert!(
            at_parquet >= pre_flush,
            "COUNT(*) dipped after Parquet write (FLA-118): expected >= {pre_flush}, got {at_parquet}"
        );

        // 3. Commit to catalog.
        {
            let mut cat = catalog.write().expect("catalog lock");
            cat.add_segment(table_name, new_meta)
                .expect("add_segment should succeed");
        }

        let at_commit = count_via_scan(&provider, table_name).await;
        assert!(
            at_commit >= pre_flush,
            "COUNT(*) dipped after catalog commit (FLA-118): expected >= {pre_flush}, got {at_commit}"
        );

        // 4. Make the new immutable segment query-visible.
        provider
            .refresh_from_catalog(&catalog, table_name)
            .expect("refresh_from_catalog should succeed");

        // Both sources now contribute (immutable=5, mutable still=3) → 8.
        let at_refresh = count_via_scan(&provider, table_name).await;
        assert!(
            at_refresh >= pre_flush,
            "COUNT(*) dipped after refresh (FLA-118): expected >= {pre_flush}, got {at_refresh}"
        );

        // 5. NOW drop the flushed rows from the mutable snapshot.
        mutable_seg
            .drop_flushed()
            .expect("drop_flushed should succeed");

        let post_flush = count_via_scan(&provider, table_name).await;
        assert_eq!(
            post_flush, pre_flush,
            "post-flush COUNT(*) should equal pre-flush total (no rows lost)"
        );

        // The visible total must never drop BELOW the pre-flush baseline at any
        // step of the handoff (the FLA-118 guarantee). A transient OVERcount is
        // allowed (and expected at `at_refresh`, where the new immutable segment
        // is visible while the mutable rows have not yet been dropped), so we
        // assert `>= pre_flush` rather than strict step-over-step monotonicity.
        let series = [
            pre_flush, at_capture, at_parquet, at_commit, at_refresh, post_flush,
        ];
        for value in series {
            assert!(
                value >= pre_flush,
                "COUNT(*) fell below pre-flush total during flush: series = {series:?}"
            );
        }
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
        )
        .unwrap();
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
        )
        .unwrap();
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
        )
        .unwrap();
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

#[cfg(test)]
#[path = "admitted_filter_pushdown_tests.rs"]
mod admitted_filter_pushdown_tests;
