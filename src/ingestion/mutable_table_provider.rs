// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! A composite `TableProvider` that unions immutable Parquet segments with
//! in-memory mutable segments for real-time query access during streaming
//! ingestion.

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
/// Exact source event whose local visibility transition is being applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VisibilityOwner {
    pub partition: i32,
    pub offset: i64,
}

#[derive(Debug, Default)]
struct PublicationState {
    recovery_closed: bool,
    unresolved: Option<VisibilityOwner>,
}
impl PublicationState {
    fn ensure_ready(&self) -> Result<()> {
        anyhow::ensure!(
            !self.recovery_closed,
            "table generation unavailable: ingestion recovery in progress"
        );
        if let Some(owner) = self.unresolved {
            return Err(GenerationUnavailable(owner).into());
        }
        Ok(())
    }
}

/// New planning must retry until this exact event's visibility is repaired.
#[derive(Debug)]
pub struct GenerationUnavailable(pub VisibilityOwner);
impl fmt::Display for GenerationUnavailable {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "table generation unavailable: unresolved partition {} offset {}",
            self.0.partition, self.0.offset
        )
    }
}
impl std::error::Error for GenerationUnavailable {}

type ImmutableSegmentRegistry =
    Arc<RwLock<Option<HashMap<std::path::PathBuf, Arc<crate::parquet_segment::ParquetSegment>>>>>;

#[derive(Debug)]
pub(crate) struct NativeGeneration {
    snapshots: Vec<Vec<datafusion::arrow::record_batch::RecordBatch>>,
    immutable: Arc<dyn TableProvider>,
    memory: Option<Arc<crate::cache_memory_pool::WorkerMemoryReservation>>,
}

pub(crate) struct AggregationGeneration {
    pub(crate) coalesced_snapshot: bool,
    pub(crate) segments: Vec<Arc<dyn crate::segment_query::Segment>>,
    pub(crate) memory: Option<Arc<crate::cache_memory_pool::WorkerMemoryReservation>>,
}

impl std::fmt::Debug for AggregationGeneration {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AggregationGeneration")
            .field("segment_count", &self.segments.len())
            .field("coalesced_snapshot", &self.coalesced_snapshot)
            .field("memory", &self.memory)
            .finish()
    }
}

#[derive(Clone)]
struct GenerationCapture {
    schema: SchemaRef,
    immutable_table: Arc<RwLock<Arc<dyn TableProvider>>>,
    immutable_segments: ImmutableSegmentRegistry,
    publication: Arc<RwLock<PublicationState>>,
    mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>>,
    parquet_metadata_cache: Arc<ParquetMetadataCache>,
}

pub struct MutableTableProvider {
    schema: SchemaRef,
    immutable_table: Arc<RwLock<Arc<dyn TableProvider>>>,
    immutable_segments: ImmutableSegmentRegistry,
    publication: Arc<RwLock<PublicationState>>,
    descriptor_updates: std::sync::atomic::AtomicUsize,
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
    /// Per-segment upsert validity bitmaps (the SAME shared registry the writer
    /// hydrates at startup and that `OlapSchema` uses). When set,
    /// [`refresh_immutable_from_catalog`] resolves each rebuilt immutable
    /// segment's `valid_doc_ids` registry-first (with a `valid_docs.bitmap` disk
    /// fallback) so the streaming override excludes upsert-invalidated rows
    /// instead of serving physical, un-deduplicated counts (FLA-127). `None` for
    /// append-only deployments — a registry miss ⇒ all rows valid, exactly as
    /// before.
    bitmap_registry: Option<crate::bitmap_registry::BitmapRegistry>,
}

impl GenerationCapture {
    fn generation_memory(
        &self,
        hot: usize,
        cold: usize,
    ) -> Result<Option<Arc<crate::cache_memory_pool::WorkerMemoryReservation>>> {
        let pool = self.parquet_metadata_cache.memory_pool()?;
        let Some(pool) = pool else {
            return Ok(None);
        };
        let bytes = hot
            .checked_mul(
                std::mem::size_of::<Vec<datafusion::arrow::record_batch::RecordBatch>>()
                    + std::mem::size_of::<Arc<dyn crate::segment_query::Segment>>()
                    + 2 * std::mem::size_of::<Arc<dyn ExecutionPlan>>(),
            )
            .and_then(|n| {
                cold.checked_mul(
                    std::mem::size_of::<Arc<crate::parquet_segment::ParquetSegment>>()
                        + std::mem::size_of::<Arc<dyn crate::segment_query::Segment>>(),
                )
                .and_then(|m| n.checked_add(m))
            })
            .and_then(|n| {
                n.checked_add(
                    std::mem::size_of::<NativeGeneration>()
                        + std::mem::size_of::<crate::table_provider::SegmentTable>()
                        + std::mem::size_of::<crate::cache_memory_pool::WorkerMemoryReservation>()
                        + 4 * std::mem::size_of::<usize>(),
                )
            })
            .context("query generation storage extent overflow")?;
        Ok(Some(Arc::new(pool.try_reserve(
            crate::cache_memory_pool::WorkerMemoryKind::QueryScratch,
            bytes,
        )?)))
    }

    fn capture_cold_segments(
        segments: &HashMap<std::path::PathBuf, Arc<crate::parquet_segment::ParquetSegment>>,
    ) -> Result<Vec<Arc<crate::parquet_segment::ParquetSegment>>> {
        let mut captured = Vec::with_capacity(segments.len());
        for segment in segments.values() {
            captured.push(segment.capture_validity_generation()?);
        }
        Ok(captured)
    }

    fn capture_native_generation(&self, projection: Option<&[usize]>) -> Result<NativeGeneration> {
        let publication = self
            .publication
            .read()
            .map_err(|e| anyhow::anyhow!("provider publication lock poisoned: {e}"))?;
        publication.ensure_ready()?;
        let hot = self
            .mutable_segments
            .read()
            .map_err(|e| anyhow::anyhow!("mutable segments lock poisoned: {e}"))?;
        let cold = self
            .immutable_segments
            .read()
            .map_err(|e| anyhow::anyhow!("immutable segments lock poisoned: {e}"))?;
        let memory = self.generation_memory(hot.len(), cold.as_ref().map_or(0, HashMap::len))?;
        let mut snapshots = Vec::with_capacity(hot.len());
        for segment in hot.iter() {
            snapshots.push(segment.snapshot_projected(projection)?);
        }
        let template = self
            .immutable_table
            .read()
            .map_err(|e| anyhow::anyhow!("immutable table lock poisoned: {e}"))?;
        let immutable: Arc<dyn TableProvider> = if let Some(cold) = cold.as_ref() {
            let captured = Self::capture_cold_segments(cold)?;
            if let Some(table) = template.downcast_ref::<crate::table_provider::SegmentTable>() {
                Arc::new(table.with_captured_segments(captured))
            } else {
                Arc::new(crate::table_provider::SegmentTable::new(
                    Arc::clone(&self.schema),
                    captured,
                    Arc::clone(&self.parquet_metadata_cache),
                ))
            }
        } else {
            Arc::clone(&template)
        };
        drop(template);
        drop(cold);
        drop(hot);
        drop(publication);
        Ok(NativeGeneration {
            snapshots,
            immutable,
            memory,
        })
    }

    pub(crate) fn capture_aggregation_generation(
        &self,
        request: &crate::segment_query::AggregationRequest,
    ) -> Result<AggregationGeneration> {
        self.capture_aggregation_generation_with_snapshot(request, None)
    }

    fn capture_aggregation_generation_with_snapshot(
        &self,
        request: &crate::segment_query::AggregationRequest,
        selection: Option<&crate::iceberg_sink::OwnedSnapshotSelection>,
    ) -> Result<AggregationGeneration> {
        let publication = self
            .publication
            .read()
            .map_err(|e| anyhow::anyhow!("provider publication lock poisoned: {e}"))?;
        publication.ensure_ready()?;
        let hot = self
            .mutable_segments
            .read()
            .map_err(|e| anyhow::anyhow!("mutable segments lock poisoned: {e}"))?;
        let cold_guard = self
            .immutable_segments
            .read()
            .map_err(|e| anyhow::anyhow!("immutable segments lock poisoned: {e}"))?;
        let cold = cold_guard
            .as_ref()
            .context("custom generation capture requires immutable segment descriptors")?;
        let coalesced_snapshot = selection.is_some_and(|selection| {
            let mut covered = 0usize;
            for (path, segment) in cold {
                if segment.has_validity_bitmap() {
                    return false;
                }
                let Some(id) = path.file_name().and_then(|name| name.to_str()) else {
                    return false;
                };
                if let Ok(index) = selection
                    .files
                    .binary_search_by(|file| file.segment_id.as_str().cmp(id))
                {
                    let file = &selection.files[index];
                    if !segment.matches_snapshot_file(file.record_count, &file.url) {
                        return false;
                    }
                    let Some(next) = covered.checked_add(1) else {
                        return false;
                    };
                    covered = next;
                }
            }
            covered == selection.files.len() && covered != 0
        });
        let capacity = hot
            .len()
            .checked_add(cold.len())
            .context("query generation segment count overflow")?;
        let memory = self.generation_memory(hot.len(), cold.len())?;
        let mut segments: Vec<Arc<dyn crate::segment_query::Segment>> =
            Vec::with_capacity(capacity);
        for segment in hot.iter() {
            let input = segment.capture_aggregation_generation(request)?;
            segments.push(Arc::new(super::frozen_segment::FrozenSegment::new(input)));
        }
        for (path, segment) in cold {
            let covered = coalesced_snapshot
                && selection.is_some_and(|selection| {
                    path.file_name()
                        .and_then(|name| name.to_str())
                        .is_some_and(|id| {
                            selection
                                .files
                                .binary_search_by(|file| file.segment_id.as_str().cmp(id))
                                .is_ok()
                        })
                });
            if !covered {
                segments.push(segment.capture_validity_generation()?);
            }
        }
        drop(cold_guard);
        drop(hot);
        drop(publication);
        Ok(AggregationGeneration {
            coalesced_snapshot,
            segments,
            memory,
        })
    }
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
    /// Permanently close this provider to new generation captures before a
    /// coordinator replaces its masks/PK state. Captured physical plans own
    /// detached inputs and may finish; no lock is retained through recovery IO.
    /// # Errors
    /// Returns a poisoned provider publication lock.
    pub fn close_for_recovery(&self) -> Result<()> {
        self.publication
            .write()
            .map_err(|error| anyhow::anyhow!("provider recovery lock poisoned: {error}"))?
            .recovery_closed = true;
        Ok(())
    }

    /// Apply one complete source event atomically against generation capture.
    /// Failure keeps new readers fenced until this exact owner repairs it.
    pub fn with_upsert_visibility<T>(
        &self,
        owner: VisibilityOwner,
        apply: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let mut publication = self
            .publication
            .write()
            .map_err(|e| anyhow::anyhow!("provider publication lock poisoned: {e}"))?;
        anyhow::ensure!(
            !publication.recovery_closed,
            "table generation unavailable: ingestion recovery in progress"
        );
        if publication
            .unresolved
            .is_some_and(|pending| pending != owner)
        {
            publication.ensure_ready()?;
        }
        publication.unresolved = Some(owner);
        let result = apply();
        if result.is_ok() {
            publication.unresolved = None;
        }
        result
    }

    fn capture_handle(&self) -> GenerationCapture {
        GenerationCapture {
            schema: Arc::clone(&self.schema),
            immutable_table: Arc::clone(&self.immutable_table),
            immutable_segments: Arc::clone(&self.immutable_segments),
            publication: Arc::clone(&self.publication),
            mutable_segments: Arc::clone(&self.mutable_segments),
            parquet_metadata_cache: Arc::clone(&self.parquet_metadata_cache),
        }
    }

    pub(crate) fn capture_aggregation_generation(
        &self,
        request: &crate::segment_query::AggregationRequest,
    ) -> Result<AggregationGeneration> {
        self.capture_handle()
            .capture_aggregation_generation(request)
    }

    pub(crate) fn capture_aggregation_generation_with_snapshot(
        &self,
        request: &crate::segment_query::AggregationRequest,
        selection: Option<&crate::iceberg_sink::OwnedSnapshotSelection>,
    ) -> Result<AggregationGeneration> {
        self.capture_handle()
            .capture_aggregation_generation_with_snapshot(request, selection)
    }

    pub(crate) fn prepare_aggregation_request(
        &self,
        request: &crate::segment_query::AggregationRequest,
    ) -> Result<(
        crate::segment_query::AggregationRequest,
        Option<crate::cache_memory_pool::WorkerMemoryReservation>,
    )> {
        let bytes = super::frozen_segment::request_allocation_bytes(request)?
            .checked_add(
                std::mem::size_of::<crate::cache_memory_pool::WorkerMemoryReservation>()
                    + 2 * std::mem::size_of::<usize>(),
            )
            .context("query request owner extent overflow")?;
        let charge = self
            .parquet_metadata_cache
            .memory_pool()?
            .map(|pool| {
                pool.try_reserve(
                    crate::cache_memory_pool::WorkerMemoryKind::QueryScratch,
                    bytes,
                )
            })
            .transpose()?;
        Ok((request.clone(), charge))
    }

    async fn capture_native(&self, projection: Option<&[usize]>) -> Result<NativeGeneration> {
        let handle = self.capture_handle();
        let bytes = projection
            .map_or(0, std::mem::size_of_val)
            .checked_add(std::mem::size_of::<GenerationCapture>())
            .context("capture request extent overflow")?;
        let charge = handle
            .parquet_metadata_cache
            .memory_pool()?
            .map(|pool| {
                pool.try_reserve(
                    crate::cache_memory_pool::WorkerMemoryKind::QueryScratch,
                    bytes,
                )
            })
            .transpose()?;
        let projection = projection.map(<[usize]>::to_vec);
        tokio::task::spawn_blocking(move || {
            let capture = handle.capture_native_generation(projection.as_deref());
            drop((projection, charge));
            capture
        })
        .await
        .context("native generation capture failed")?
    }

    /// Create a new `MutableTableProvider` from the table schema, an immutable
    /// table provider (typically a `SegmentTable`), and a shared list of active
    /// mutable segments.
    pub fn new(
        schema: SchemaRef,
        immutable_table: Arc<dyn TableProvider>,
        mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>>,
        parquet_metadata_cache: Arc<ParquetMetadataCache>,
    ) -> Self {
        let immutable_segments = immutable_table
            .downcast_ref::<crate::table_provider::SegmentTable>()
            .map(|table| {
                table
                    .segments()
                    .iter()
                    .map(|segment| {
                        (
                            segment.segment_directory().to_path_buf(),
                            Arc::clone(segment),
                        )
                    })
                    .collect()
            });
        Self {
            schema,
            immutable_segments: Arc::new(RwLock::new(immutable_segments)),
            publication: Arc::new(RwLock::new(PublicationState::default())),
            descriptor_updates: std::sync::atomic::AtomicUsize::new(0),
            immutable_table: Arc::new(RwLock::new(immutable_table)),
            mutable_segments,
            parquet_metadata_cache,
            object_store_config: None,
            star_tree_cache: Arc::new(StarTreeIndexCache::new(0)),
            inverted_cache: None,
            bloom_cache: None,
            range_cache: None,
            bitmap_registry: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn descriptor_update_count(&self) -> usize {
        self.descriptor_updates
            .load(std::sync::atomic::Ordering::Relaxed)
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
    /// Live aggregate generation captures also consume these descriptors; share
    /// the configured managed star-tree cache with the query planner.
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

    /// Attach the shared per-segment upsert validity-bitmap registry so the
    /// immutable segments rebuilt by [`refresh_immutable_from_catalog`] carry
    /// their `valid_doc_ids`, excluding upsert-invalidated rows from the
    /// streaming override path (FLA-127).
    ///
    /// Pass the SAME registry the writer hydrates at startup and that
    /// `OlapSchema` uses; otherwise committed upsert segments would serve their
    /// physical (un-deduplicated) row count. Defaults to `None`, which preserves
    /// the prior all-rows-valid behavior for append-only tables.
    #[must_use]
    pub fn with_bitmap_registry(
        mut self,
        registry: crate::bitmap_registry::BitmapRegistry,
    ) -> Self {
        self.bitmap_registry = Some(registry);
        self
    }

    /// Replace the immutable backing table (e.g. after a flush writes a new
    /// Parquet segment that the old `SegmentTable` doesn't know about).
    pub fn swap_immutable(&self, new_table: Arc<dyn TableProvider>) -> Result<()> {
        let publication = self
            .publication
            .write()
            .map_err(|e| anyhow::anyhow!("provider publication lock poisoned: {e}"))?;
        publication.ensure_ready()?;
        let segments = new_table
            .downcast_ref::<crate::table_provider::SegmentTable>()
            .map(|table| {
                table
                    .segments()
                    .iter()
                    .map(|segment| {
                        (
                            segment.segment_directory().to_path_buf(),
                            Arc::clone(segment),
                        )
                    })
                    .collect()
            });
        *self
            .immutable_segments
            .write()
            .map_err(|e| anyhow::anyhow!("immutable segments lock poisoned: {e}"))? = segments;
        *self
            .immutable_table
            .write()
            .map_err(|e| anyhow::anyhow!("immutable table lock poisoned: {e}"))? = new_table;
        drop(publication);
        Ok(())
    }

    /// Snapshot whether each immutable segment currently carries a validity
    /// bitmap (`true` = `valid_doc_ids` is `Some`), in segment order.
    ///
    /// Exposed for assertions on the FLA-127 path: a committed upsert segment
    /// whose validity was resolved from the registry must report `true` so the
    /// streaming override excludes invalidated rows.
    ///
    /// # Panics
    ///
    /// Panics if the immutable-table lock is poisoned or the backing table is not
    /// a [`crate::table_provider::SegmentTable`]. Both are invariant violations —
    /// [`refresh_immutable_from_catalog`] always installs a `SegmentTable`, and a
    /// poisoned lock signals a prior panic — not recoverable states to paper over.
    #[must_use]
    pub fn immutable_validity_flags(&self) -> Vec<bool> {
        let segments = self
            .immutable_segments
            .read()
            .expect("immutable segments lock poisoned");
        segments
            .as_ref()
            .expect("immutable backing table is always a SegmentTable")
            .values()
            .map(|seg| seg.has_validity_bitmap())
            .collect()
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
        let new_immutable = self.build_immutable_from_catalog(catalog, table_name, None)?;
        self.swap_immutable(new_immutable)?;
        Ok(())
    }

    /// Publish a single sealed descriptor and remove its captured hot rows in
    /// one generation. Queries snapshot both sides under the same read barrier.
    pub(crate) fn publish_sealed_segment(
        &self,
        catalog: &Arc<RwLock<Catalog>>,
        table_name: &str,
        segment_id: &str,
        mutable: &MutableSegment,
    ) -> Result<()> {
        let new_table = self.build_immutable_from_catalog(catalog, table_name, Some(segment_id))?;
        let publication = self
            .publication
            .write()
            .map_err(|e| anyhow::anyhow!("provider publication lock poisoned: {e}"))?;
        publication.ensure_ready()?;
        let mut segments_guard = self
            .immutable_segments
            .write()
            .map_err(|e| anyhow::anyhow!("immutable segments lock poisoned: {e}"))?;
        let segments = segments_guard
            .as_mut()
            .context("incremental seal requires a SegmentTable backing provider")?;
        for segment in new_table.segments() {
            segments.insert(
                segment.segment_directory().to_path_buf(),
                Arc::clone(segment),
            );
            self.descriptor_updates
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            metrics::counter!("flaredb_seal_provider_entries_updated_total").increment(1);
        }
        drop(segments_guard);
        mutable.drop_flushed()?;
        drop(publication);
        Ok(())
    }

    fn build_immutable_from_catalog(
        &self,
        catalog: &Arc<RwLock<Catalog>>,
        table_name: &str,
        segment_id: Option<&str>,
    ) -> Result<Arc<crate::table_provider::SegmentTable>> {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found in catalog"))?;
        let data_dir = cat.data_dir().to_path_buf();
        let selected: Vec<_> = if let Some(id) = segment_id {
            vec![
                table_meta
                    .segment(id)
                    .with_context(|| format!("segment '{id}' missing from table '{table_name}'"))?,
            ]
        } else {
            table_meta.segments().iter().collect()
        };
        let seg_data: Vec<_> = selected
            .into_iter()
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
        let star_tree_config = table_meta.star_tree_config().cloned();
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
                // Upsert validity bitmap (FLA-127): resolve identically to
                // OlapSchema::table (registry-first, then local valid_docs.bitmap)
                // so the streaming override excludes upsert-invalidated rows. A
                // registry miss ⇒ None ⇒ all rows valid (append-only).
                let valid_doc_ids = crate::bitmap_registry::resolve_validity(
                    self.bitmap_registry.as_ref(),
                    table_name,
                    id,
                    &seg_dir,
                );
                let ps = crate::parquet_segment::ParquetSegment::with_index_cache_and_location(
                    seg_dir,
                    Arc::clone(&self.schema),
                    star_tree_config.clone(),
                    None,
                    valid_doc_ids,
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
                let ps = ps.with_metadata_cache(Arc::clone(&self.parquet_metadata_cache));
                let ps = ps
                    .with_index_columns(inverted_columns.clone(), Some(Arc::clone(&bloom_columns)));
                let ps = ps.with_index_catalog(Arc::clone(&index_catalog), table_name);
                Arc::new(ps)
            })
            .collect();
        drop(cat);
        let new_immutable = Arc::new(crate::table_provider::SegmentTable::new(
            Arc::clone(&self.schema),
            segments,
            Arc::clone(&self.parquet_metadata_cache),
        ));
        Ok(new_immutable)
    }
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
        // FLA-118: sample the MUTABLE snapshot BEFORE cloning the immutable Arc.
        // Combined with the flush ordering (swap immutable in, THEN drop mutable
        // rows), sampling mutable-before-immutable makes an undercount across the
        // flush boundary impossible: a reader that observes an empty mutable
        // segment necessarily already observes the new immutable segment (the
        // swap happened-before the drop). UnionExec is order-independent, so the
        // result is identical regardless of which source we sample first.
        //
        // Snapshot all mutable segments under a brief read lock.
        // Pass projection to snapshot_projected so we only cast needed columns.
        // Skip projection for empty index lists (e.g. COUNT(*)) since a
        // zero-column RecordBatch can't represent a nonzero row count.
        let proj_slice = projection
            .filter(|v| !v.is_empty())
            .map(std::vec::Vec::as_slice);
        let NativeGeneration {
            snapshots,
            immutable,
            memory,
        } = self
            .capture_native(proj_slice)
            .await
            .map_err(|e| datafusion::common::DataFusionError::External(e.into()))?;
        let immutable_plan = immutable.scan(state, projection, filters, limit).await?;

        // Build MemoryExec plans from non-empty snapshots.
        // When we projected during snapshot, the batches already have the
        // projected schema, so pass projection=None to MemorySourceConfig.
        let mut mutable_plans: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
        for batches in snapshots {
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

        plan.map(|plan| {
            let resources = memory
                .into_iter()
                .map(|owner| owner as Arc<dyn fmt::Debug + Send + Sync>)
                .collect();
            crate::file_lifetime::LeaseExec::wrap_with_resources(plan, Vec::new(), resources)
        })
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

    struct VisibilityFixture {
        _directory: TempDir,
        provider: Arc<MutableTableProvider>,
        mutable: Arc<MutableSegment>,
        cold: crate::bitmap_registry::BitmapHandle,
        candidate: u32,
        _activation: Option<crate::cache_memory_pool::WorkerMemoryReservation>,
    }

    async fn visibility_fixture() -> VisibilityFixture {
        let directory = TempDir::new().unwrap();
        let csv = write_csv(
            directory.path(),
            "old.csv",
            "city,country,population\nTokyo,Japan,10\n",
        );
        let (schema, meta) = write_segment(
            &csv,
            "generation_fixture",
            directory.path(),
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        let cold = Arc::new(crate::bitmap_registry::OwnedBitmap::new((0..1).collect()));
        let segment = Arc::new(crate::parquet_segment::ParquetSegment::with_index_cache(
            directory
                .path()
                .join("tables/generation_fixture")
                .join(&meta.id),
            Arc::clone(&schema),
            None,
            None,
            Some(Arc::clone(&cold)),
            1,
            Arc::new(StarTreeIndexCache::new(0)),
            None,
            None,
            None,
        ));
        let metadata = Arc::new(ParquetMetadataCache::new(0));
        let immutable: Arc<dyn TableProvider> = Arc::new(SegmentTable::new(
            Arc::clone(&schema),
            vec![segment],
            Arc::clone(&metadata),
        ));
        let mutable = Arc::new(MutableSegment::new_with_upsert(Arc::clone(&schema), 1, 0));
        let (candidate, activation) = mutable
            .append_unpublished(&make_batch(&schema, &["London"], &["UK"], &[20]), 7)
            .unwrap();
        let provider = Arc::new(MutableTableProvider::new(
            schema,
            immutable,
            Arc::new(RwLock::new(vec![Arc::clone(&mutable)])),
            metadata,
        ));
        VisibilityFixture {
            _directory: directory,
            provider,
            mutable,
            cold,
            candidate,
            _activation: activation,
        }
    }

    fn captured_count_request() -> crate::segment_query::AggregationRequest {
        crate::segment_query::AggregationRequest {
            group_by: vec![],
            aggregates: vec![crate::segment_query::AggregateExpr {
                column: "*".to_owned(),
                function: crate::segment_query::AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        }
    }

    #[tokio::test]
    async fn failed_visibility_keeps_new_capture_fenced_and_old_plans_readable() {
        let fixture = visibility_fixture().await;
        let old_native = fixture.provider.capture_native(None).await.unwrap();
        let request = captured_count_request();
        let old_custom = fixture
            .provider
            .capture_aggregation_generation(&request)
            .unwrap();
        let owner = VisibilityOwner {
            partition: 1,
            offset: 7,
        };
        assert!(
            fixture
                .provider
                .with_upsert_visibility(owner, || -> Result<()> {
                    fixture.cold.write().unwrap().remove(0);
                    anyhow::bail!("injected failure before candidate activation");
                })
                .is_err()
        );
        let failure = fixture.provider.capture_native(None).await.unwrap_err();
        assert_eq!(
            failure.downcast_ref::<GenerationUnavailable>().unwrap().0,
            owner
        );
        assert!(
            fixture
                .provider
                .capture_aggregation_generation(&request)
                .is_err()
        );
        let mut called = false;
        assert!(
            fixture
                .provider
                .with_upsert_visibility(
                    VisibilityOwner {
                        partition: 2,
                        offset: 7
                    },
                    || {
                        called = true;
                        Ok(())
                    }
                )
                .is_err()
        );
        assert!(!called, "an unrelated event cannot clear failed visibility");
        let old_context = SessionContext::new_with_config(crate::default_session_config());
        old_context
            .register_table("old_generation", old_native.immutable)
            .unwrap();
        let old = old_context
            .sql("SELECT COUNT(*) FROM old_generation")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            old[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            1
        );
        let exec = crate::query_exec::SegmentQueryExec::new(
            "old_custom".to_owned(),
            old_custom.segments,
            request,
            Arc::new(Schema::new(vec![Field::new(
                "count",
                DataType::Int64,
                false,
            )])),
            None,
        )
        .await;
        assert!(
            exec.is_metadata_only(),
            "captured COUNT keeps its metadata path"
        );
        let old = datafusion::physical_plan::collect(Arc::new(exec), old_context.task_ctx())
            .await
            .unwrap();
        assert_eq!(
            old[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            1
        );
        fixture
            .provider
            .with_upsert_visibility(owner, || fixture.mutable.mark_row_valid(fixture.candidate))
            .unwrap();
        assert_eq!(
            count_via_scan(&fixture.provider, "repaired_generation").await,
            1
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn paused_visibility_blocks_both_capture_paths_until_activation() {
        let fixture = visibility_fixture().await;
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let provider = Arc::clone(&fixture.provider);
        let cold = Arc::clone(&fixture.cold);
        let mutable = Arc::clone(&fixture.mutable);
        let candidate = fixture.candidate;
        let writer = tokio::task::spawn_blocking(move || {
            provider.with_upsert_visibility(
                VisibilityOwner {
                    partition: 1,
                    offset: 7,
                },
                || {
                    cold.write().unwrap().remove(0);
                    entered_tx.send(()).unwrap();
                    release_rx
                        .recv_timeout(std::time::Duration::from_secs(5))
                        .unwrap();
                    mutable.mark_row_valid(candidate)
                },
            )
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        assert!(fixture.provider.publication.try_read().is_err());
        let provider = Arc::clone(&fixture.provider);
        let native = tokio::spawn(async move { provider.capture_native(None).await });
        let provider = Arc::clone(&fixture.provider);
        let custom = tokio::task::spawn_blocking(move || {
            provider.capture_aggregation_generation(&captured_count_request())
        });
        assert!(!native.is_finished());
        assert!(!custom.is_finished());
        release_tx.send(()).unwrap();
        writer.await.unwrap().unwrap();
        let native = native.await.unwrap().unwrap();
        assert_eq!(
            native
                .snapshots
                .iter()
                .flatten()
                .map(datafusion::arrow::record_batch::RecordBatch::num_rows)
                .sum::<usize>(),
            1
        );
        let custom = custom.await.unwrap().unwrap();
        assert_eq!(
            custom
                .segments
                .iter()
                .map(|segment| segment.row_count().unwrap())
                .sum::<usize>(),
            1
        );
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
    /// (`freeze_capture` → durable Parquet write → incremental descriptor
    /// persistence → atomic provider publication and `drop_flushed`) and probes
    /// `COUNT(*)` through the real scan path at every observable point. The
    /// visible total must be monotonic non-decreasing and never fall below the
    /// pre-flush total (N×S + F).
    ///
    /// The vulnerable point is immediately after `freeze_capture` (where the
    /// OLD atomic `freeze()` would have already zeroed the mutable rows) and
    /// before `refresh_immutable_from_catalog` makes the new segment visible.
    /// On the pre-fix code this probe returns N×S (F short); with the two-phase
    /// split it returns N×S + F.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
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
        let (schema, meta) = write_segment(
            &csv, table_name, &data_dir, None, None, None, None, None, None,
        )
        .await
        .expect("write_segment should succeed");

        // Build a catalog that knows about the committed segment so
        // refresh_immutable_from_catalog can rebuild the SegmentTable from it.
        let catalog = {
            let mut cat =
                crate::catalog::Catalog::load(&data_dir).expect("catalog load should succeed");
            cat.create_table(table_name, Arc::clone(&schema))
                .expect("create_table should succeed");
            cat.add_segment(table_name, meta.clone())
                .expect("add_segment should succeed");
            cat.save().expect("catalog save should succeed");
            Arc::new(RwLock::new(cat))
        };

        let seg_dir = data_dir.join("tables").join(table_name).join(&meta.id);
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

        let provider = Arc::new(MutableTableProvider::new(
            Arc::clone(&schema),
            immutable_table,
            mutable_segments,
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        ));

        let config = crate::star_tree::config::StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![crate::star_tree::config::MetricAggregation {
                column: "*".to_owned(),
                functions: vec![crate::star_tree::config::AggregationFunction::Count],
            }],
            max_leaf_records: 100,
        };
        catalog
            .write()
            .unwrap()
            .set_star_tree_config(table_name, config.clone())
            .unwrap();
        crate::segment::build_star_tree_for_segment(
            &data_dir.join("tables").join(table_name).join(&meta.id),
            &config,
            None,
        )
        .await
        .unwrap();
        provider
            .refresh_immutable_from_catalog(&catalog, table_name)
            .unwrap();
        let captured = provider
            .capture_aggregation_generation(&captured_count_request())
            .unwrap();
        assert!(
            captured
                .segments
                .iter()
                .any(|segment| segment.can_use_index(&captured_count_request()))
        );
        drop(captured);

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
        let new_meta = crate::ingestion::flush::flush_batches(
            frozen,
            table_name,
            &data_dir,
            Arc::clone(&schema),
            None,
            None,
            None,
            None,
            None,
            None,
            0,
            latest_offset,
            None,
        )
        .await
        .expect("flush_batches should succeed")
        .expect("flush should produce segment metadata");

        // Still must not have dropped (durability invariant — drop comes last).
        let at_parquet = count_via_scan(&provider, table_name).await;
        assert!(
            at_parquet >= pre_flush,
            "COUNT(*) dipped after Parquet write (FLA-118): expected >= {pre_flush}, got {at_parquet}"
        );

        crate::segment::build_star_tree_for_segment(
            &data_dir.join("tables").join(table_name).join(&new_meta.id),
            &config,
            None,
        )
        .await
        .unwrap();

        // 3. Commit to catalog.
        {
            let mut cat = catalog.write().expect("catalog lock");
            cat.persist_sealed_segment(table_name, new_meta.clone())
                .expect("persist segment descriptor should succeed");
        }

        let at_commit = count_via_scan(&provider, table_name).await;
        assert!(
            at_commit >= pre_flush,
            "COUNT(*) dipped after catalog commit (FLA-118): expected >= {pre_flush}, got {at_commit}"
        );

        // Query planning races the real atomic hot/cold publication. Every
        // observed generation must contain exactly five rows, never eight/ two.
        let barrier = Arc::new(tokio::sync::Barrier::new(17));
        let mut readers = Vec::new();
        for _ in 0..16 {
            let provider = Arc::clone(&provider);
            let barrier = Arc::clone(&barrier);
            readers.push(tokio::spawn(async move {
                barrier.wait().await;
                for _ in 0..4 {
                    assert_eq!(count_via_scan(&provider, table_name).await, 5);
                }
            }));
        }
        barrier.wait().await;
        provider
            .publish_sealed_segment(&catalog, table_name, &new_meta.id, &mutable_seg)
            .expect("atomic sealed publication should succeed");
        let captured = provider
            .capture_aggregation_generation(&captured_count_request())
            .unwrap();
        let cold: Vec<_> = captured
            .segments
            .iter()
            .filter(|segment| segment.parquet_path().is_some())
            .collect();
        assert_eq!(cold.len(), 2);
        assert!(
            cold.iter()
                .all(|segment| segment.can_use_index(&captured_count_request()))
        );
        assert!(
            captured
                .segments
                .iter()
                .filter(|segment| segment.parquet_path().is_none())
                .all(|segment| segment.row_count() == Some(0))
        );
        drop(captured);
        for reader in readers {
            reader.await.unwrap();
        }
        assert_eq!(
            provider
                .descriptor_updates
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );

        let post_flush = count_via_scan(&provider, table_name).await;
        assert_eq!(
            post_flush, pre_flush,
            "post-flush COUNT(*) should equal pre-flush total (no rows lost)"
        );

        for value in [pre_flush, at_capture, at_parquet, at_commit, post_flush] {
            assert_eq!(
                value, pre_flush,
                "each provider generation must contain exactly the same rows"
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn recovery_close_rejects_delayed_planning_and_preserves_detached_native_custom_plans() {
        let fixture = visibility_fixture().await;
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.register_table(
            "events",
            Arc::clone(&fixture.provider) as Arc<dyn TableProvider>,
        )
        .unwrap();
        let delayed = ctx.sql("SELECT COUNT(*) FROM events").await.unwrap();
        let native = ctx
            .sql("SELECT COUNT(*) FROM events")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let request = captured_count_request();
        let captured = fixture
            .provider
            .capture_aggregation_generation(&request)
            .unwrap();
        fixture.provider.close_for_recovery().unwrap();
        fixture.cold.write().unwrap().clear();
        assert!(delayed.collect().await.is_err());
        assert!(fixture.provider.capture_native(None).await.is_err());
        assert!(
            fixture
                .provider
                .capture_aggregation_generation(&request)
                .is_err()
        );
        let old = datafusion::physical_plan::collect(native, ctx.task_ctx())
            .await
            .unwrap();
        assert_eq!(
            old[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            1
        );
        let exec = crate::query_exec::SegmentQueryExec::new(
            "old_custom".to_owned(),
            captured.segments,
            request,
            Arc::new(Schema::new(vec![Field::new(
                "count",
                DataType::Int64,
                false,
            )])),
            None,
        )
        .await;
        let old = datafusion::physical_plan::collect(Arc::new(exec), ctx.task_ctx())
            .await
            .unwrap();
        assert_eq!(
            old[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            1
        );
        // Success publishes a new provider; old handles stay closed permanently.
        assert!(
            fixture
                .provider
                .with_upsert_visibility(
                    VisibilityOwner {
                        partition: 1,
                        offset: 7
                    },
                    || Ok(())
                )
                .is_err()
        );
    }
}
