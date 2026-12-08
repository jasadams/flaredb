// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! A composite `TableProvider` that unions immutable Parquet segments with
//! in-memory mutable segments for real-time query access during streaming
//! ingestion.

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

type ProjectedPublication = (Vec<Vec<RecordBatch>>, Arc<dyn TableProvider>);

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
    #[cfg(test)]
    append_prefix_selections: std::sync::atomic::AtomicUsize,
    publication_fence: Arc<Mutex<()>>,
    staged_flushes: Mutex<Vec<(i32, Option<String>)>>,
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
    /// Per-segment upsert validity bitmaps (the SAME shared registry the writer
    /// hydrates at startup and that `OlapSchema` uses). When set,
    /// [`refresh_immutable_from_catalog`] resolves each rebuilt immutable
    /// segment's `valid_doc_ids` registry-first (with a `valid_docs.bitmap` disk
    /// fallback) so the streaming override excludes upsert-invalidated rows
    /// instead of serving physical, un-deduplicated counts (FLA-127). `None` for
    /// append-only deployments — a registry miss ⇒ all rows valid, exactly as
    /// before.
    bitmap_registry: Option<crate::bitmap_registry::BitmapRegistry>,
    upsert_registry: Option<crate::upsert::PkIndexRegistry>,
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

#[derive(Debug)]
struct NativeCatalogStamp {
    uuid: String,
    revision: u64,
    schema: SchemaRef,
}
impl NativeCatalogStamp {
    fn matches(&self, table: &crate::catalog::TableMetadata) -> bool {
        self.uuid == table.table_uuid()
            && self.revision == table.publication_revision()
            && Arc::ptr_eq(&self.schema, table.schema())
            && table.upsert_config().is_none()
            && table
                .segments()
                .iter()
                .all(|segment| segment.parquet_location.is_none())
    }
}
#[derive(Debug)]
pub(crate) struct NativeAppendPrefix {
    table_name: String,
    catalog: NativeCatalogStamp,
    immutable: Arc<dyn TableProvider>,
    source: Arc<MutableSegment>,
    start_generation: u64,
    start_rows: usize,
    destructive_epoch: u64,
    bitmap_registry: Option<crate::bitmap_registry::BitmapRegistry>,
}
pub(crate) type PreparedNativePublication = (
    Vec<Arc<MutableSegment>>,
    Vec<(u64, Vec<RecordBatch>)>,
    Option<NativeAppendPrefix>,
);

impl MutableTableProvider {
    /// Create a new `MutableTableProvider` from the table schema, an immutable
    /// table provider (typically a `SegmentTable`), and a shared list of active
    /// mutable segments.
    pub fn new(
        schema: SchemaRef,
        immutable_table: Arc<dyn TableProvider>,
        mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>>,
        parquet_metadata_cache: Arc<ParquetMetadataCache>,
    ) -> Result<Self> {
        let publication_fence = Arc::new(Mutex::new(()));
        let mut staged_flushes = Vec::new();
        {
            let segments = mutable_segments
                .read()
                .map_err(|error| anyhow::anyhow!("mutable list poisoned: {error}"))?;
            staged_flushes.try_reserve_exact(segments.len())?;
            for segment in segments.iter() {
                staged_flushes.push((segment.partition(), None));
                segment.attach_publication_fence(Arc::clone(&publication_fence))?;
            }
        }
        Ok(Self {
            schema,
            #[cfg(test)]
            append_prefix_selections: std::sync::atomic::AtomicUsize::new(0),
            publication_fence,
            staged_flushes: Mutex::new(staged_flushes),
            immutable_table: RwLock::new(immutable_table),
            mutable_segments,
            parquet_metadata_cache,
            object_store_config: None,
            star_tree_cache: Arc::new(StarTreeIndexCache::new(0)),
            inverted_cache: None,
            bloom_cache: None,
            range_cache: None,
            bitmap_registry: None,
            upsert_registry: None,
        })
    }

    /// Table-wide publication order: fence -> upsert manager -> catalog ->
    /// bitmap registry -> mutable buffer/validity/cache -> immutable provider.
    /// Readers capture input and validity under this fence, then execute outside it.
    pub fn publication_fence(&self) -> &Mutex<()> {
        &self.publication_fence
    }

    pub fn publication_fence_handle(&self) -> Arc<Mutex<()>> {
        Arc::clone(&self.publication_fence)
    }

    /// Caller holds publication fence. Catalog may already contain staged sealed
    /// input; only this published list is reader-visible until `finish_flush`.
    pub(crate) fn published_segment_ids_unfenced(
        &self,
    ) -> Result<std::collections::HashSet<String>> {
        let table = self
            .immutable_table
            .read()
            .map_err(|error| anyhow::anyhow!("immutable provider lock poisoned: {error}"))?;
        let backing = Arc::clone(&*table);
        drop(table);
        let segments = backing
            .downcast_ref::<crate::table_provider::SegmentTable>()
            .context("immutable backing must be a SegmentTable")?;
        segments
            .segments()
            .iter()
            .map(|segment| {
                segment
                    .catalog_segment_id()
                    .map(str::to_owned)
                    .context("segment directory has no valid identity")
            })
            .collect()
    }

    /// Caller holds publication fence; catalog staging must follow this marker.
    /// One pending sealed identity per fixed startup partition is supported.
    pub fn stage_flush_unfenced(&self, segment: &MutableSegment, id: &str) -> Result<()> {
        let mut staged = self
            .staged_flushes
            .lock()
            .map_err(|error| anyhow::anyhow!("flush lifecycle poisoned: {error}"))?;
        let (_, pending) = staged
            .iter_mut()
            .find(|(partition, _)| *partition == segment.partition())
            .context("flush partition absent from publication registry")?;
        if let Some(previous) = pending {
            anyhow::ensure!(
                previous == id,
                "partition has another pending seal identity"
            );
        } else {
            *pending = Some(id.to_owned());
        }
        drop(staged);
        Ok(())
    }

    /// Publish immutable input and retire mutable visibility in one generation.
    /// Durability prerequisites must have completed before calling this method.
    pub fn finish_flush(
        &self,
        catalog: &Arc<RwLock<Catalog>>,
        table_name: &str,
        segment: &MutableSegment,
        before_drop: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let _publication = self
            .publication_fence
            .lock()
            .map_err(|error| anyhow::anyhow!("publication fence poisoned: {error}"))?;
        let previous = {
            let immutable = self
                .immutable_table
                .read()
                .map_err(|error| anyhow::anyhow!("immutable provider lock poisoned: {error}"))?;
            Arc::clone(&*immutable)
        };
        self.refresh_immutable_for_publication(catalog, table_name, Some(segment.partition()))?;
        if let Err(error) = before_drop() {
            *self.immutable_table.write().map_err(|poison| {
                anyhow::anyhow!("immutable provider lock poisoned: {poison}")
            })? = previous;
            return Err(error);
        }
        segment.drop_flushed_unfenced()?;
        let mut staged = self
            .staged_flushes
            .lock()
            .map_err(|error| anyhow::anyhow!("flush lifecycle poisoned: {error}"))?;
        if let Some((_, pending)) = staged
            .iter_mut()
            .find(|(partition, _)| *partition == segment.partition())
        {
            *pending = None;
        }
        drop(staged);
        Ok(())
    }

    fn table_has_validity(
        registry: Option<&crate::bitmap_registry::BitmapRegistry>,
        name: &str,
    ) -> Result<bool> {
        let Some(registry) = registry else {
            return Ok(false);
        };
        let registry = registry
            .read()
            .map_err(|error| anyhow::anyhow!("bitmap registry poisoned: {error}"))?;
        Ok(registry
            .get(name)
            .is_some_and(|entries| !entries.is_empty()))
    }
    fn append_only_immutable(&self, immutable: &Arc<dyn TableProvider>) -> bool {
        use crate::segment_query::Segment as _;
        immutable
            .downcast_ref::<crate::table_provider::SegmentTable>()
            .is_some_and(|table| {
                table.schema().fields() == self.schema.fields()
                    && table
                        .segments()
                        .iter()
                        .all(|segment| !segment.has_validity_bitmap())
            })
    }
    pub(crate) fn prepare_native_append_prefix(
        &self,
        catalog: &Arc<RwLock<Catalog>>,
        name: &str,
        registry: Option<&crate::bitmap_registry::BitmapRegistry>,
        allowed: bool,
    ) -> Result<Option<NativeAppendPrefix>> {
        if !allowed {
            return Ok(None);
        }
        // Only small identity metadata is copied here, outside publication fences.
        let stamp = {
            let catalog = catalog
                .read()
                .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?;
            let Some(table) = catalog.get_table(name) else {
                return Ok(None);
            };
            if table.upsert_config().is_some()
                || table
                    .segments()
                    .iter()
                    .any(|segment| segment.parquet_location.is_some())
                || table.schema().fields() != self.schema.fields()
            {
                return Ok(None);
            }
            let stamp = NativeCatalogStamp {
                uuid: table.table_uuid().to_owned(),
                revision: table.publication_revision(),
                schema: table.schema().clone(),
            };
            drop(catalog);
            stamp
        };
        let table_name = name.to_owned();
        let _publication = self
            .publication_fence
            .try_lock()
            .map_err(|error| match error {
                std::sync::TryLockError::WouldBlock => {
                    crate::query_exec::publication_conflict("native prefix publication busy")
                }
                std::sync::TryLockError::Poisoned(error) => {
                    datafusion::common::DataFusionError::Execution(error.to_string())
                }
            })?;
        let catalog = catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?;
        catalog.ensure_publication_ready()?;
        let table = catalog
            .get_table(name)
            .context("native prefix table disappeared")?;
        if !stamp.matches(table) {
            return Err(crate::query_exec::publication_conflict(
                "native prefix catalog changed before capture",
            )
            .into());
        }
        let source = {
            let sources = self
                .mutable_segments
                .read()
                .map_err(|error| anyhow::anyhow!("mutable list poisoned: {error}"))?;
            if sources.len() != 1
                || sources[0].is_upsert()
                || !sources[0].schema_matches(&self.schema)
            {
                return Ok(None);
            }
            sources[0].clone()
        };
        let immutable = self
            .immutable_table
            .read()
            .map_err(|error| anyhow::anyhow!("immutable table poisoned: {error}"))?
            .clone();
        if !self.append_only_immutable(&immutable)
            || Self::table_has_validity(registry, name)?
            || Self::table_has_validity(self.bitmap_registry.as_ref(), name)?
        {
            return Ok(None);
        }
        self.validate_published_catalog_unfenced(table)?;
        drop(catalog);
        Ok(Some(NativeAppendPrefix {
            table_name,
            catalog: stamp,
            immutable,
            start_generation: source.publication_generation(),
            start_rows: source.num_rows(),
            destructive_epoch: source.destructive_epoch(),
            source,
            bitmap_registry: registry.cloned(),
        }))
    }
    fn validate_append_prefix(
        &self,
        prefix: &NativeAppendPrefix,
        sources: &[Arc<MutableSegment>],
        prepared: &[(u64, Vec<RecordBatch>)],
        table: &crate::catalog::TableMetadata,
    ) -> Result<()> {
        let current_matches = {
            let current = self
                .mutable_segments
                .read()
                .map_err(|error| anyhow::anyhow!("mutable list poisoned: {error}"))?;
            current.len() == 1 && Arc::ptr_eq(&current[0], &prefix.source)
        };
        let immutable = self
            .immutable_table
            .read()
            .map_err(|error| anyhow::anyhow!("immutable table poisoned: {error}"))?
            .clone();
        let identity_matches = sources.len() == 1
            && prepared.len() == 1
            && current_matches
            && Arc::ptr_eq(&sources[0], &prefix.source)
            && Arc::ptr_eq(&immutable, &prefix.immutable)
            && prefix.catalog.matches(table)
            && !prefix.source.is_upsert()
            && prefix.source.schema_matches(&prefix.catalog.schema)
            && prefix.source.destructive_epoch() == prefix.destructive_epoch
            && self.append_only_immutable(&immutable);
        if !identity_matches
            || Self::table_has_validity(prefix.bitmap_registry.as_ref(), &prefix.table_name)?
            || Self::table_has_validity(self.bitmap_registry.as_ref(), &prefix.table_name)?
        {
            return Err(crate::query_exec::publication_conflict(
                "native append prefix publication changed",
            )
            .into());
        }
        let rows = prepared[0].1.iter().try_fold(0_usize, |rows, batch| {
            rows.checked_add(batch.num_rows())
                .context("native prefix row count overflow")
        })?;
        if prepared[0].0 < prefix.start_generation || rows < prefix.start_rows {
            return Err(crate::query_exec::publication_conflict(
                "native append prefix predates capture",
            )
            .into());
        }
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn append_prefix_selections(&self) -> usize {
        self.append_prefix_selections
            .load(std::sync::atomic::Ordering::Relaxed)
    }
    pub(crate) fn prepare_native_publication(
        &self,
        prefix: Option<NativeAppendPrefix>,
    ) -> Result<PreparedNativePublication> {
        let sources = self
            .mutable_segments
            .read()
            .map_err(|error| anyhow::anyhow!("mutable list poisoned: {error}"))?
            .clone();
        let prepared = sources
            .iter()
            .map(|source| source.prepare_projected_snapshot(None))
            .collect::<Result<Vec<_>>>()?;
        Ok((sources, prepared, prefix))
    }

    pub(crate) fn validate_native_publication_unfenced(
        &self,
        sources: &[Arc<MutableSegment>],
        prepared: &[(u64, Vec<RecordBatch>)],
        metadata: &crate::catalog::TableMetadata,
        prefix: Option<&NativeAppendPrefix>,
    ) -> Result<std::collections::HashSet<String>> {
        if let Some(prefix) = prefix {
            self.validate_append_prefix(prefix, sources, prepared, metadata)?;
            let published = self.validate_published_catalog_unfenced(metadata)?;
            #[cfg(test)]
            self.append_prefix_selections
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Ok(published);
        }
        let current = self
            .mutable_segments
            .read()
            .map_err(|error| anyhow::anyhow!("mutable list poisoned: {error}"))?;
        if current.len() != sources.len()
            || !current
                .iter()
                .zip(sources)
                .all(|(left, right)| Arc::ptr_eq(left, right))
            || !sources
                .iter()
                .zip(prepared)
                .all(|(source, (generation, _))| source.publication_generation() == *generation)
        {
            return Err(crate::query_exec::publication_conflict(
                "mutable generation changed during admission",
            )
            .into());
        }
        drop(current);
        self.validate_published_catalog_unfenced(metadata)
    }

    pub(crate) fn validate_published_catalog_unfenced(
        &self,
        metadata: &crate::catalog::TableMetadata,
    ) -> Result<std::collections::HashSet<String>> {
        let immutable = self
            .immutable_table
            .read()
            .map_err(|error| anyhow::anyhow!("immutable provider poisoned: {error}"))?;
        let backing = immutable
            .downcast_ref::<crate::table_provider::SegmentTable>()
            .context("immutable backing must be a SegmentTable")?;
        for segment in backing.segments() {
            let id = segment
                .catalog_segment_id()
                .context("published segment has no identity")?;
            let valid = metadata
                .segments()
                .iter()
                .find(|candidate| candidate.id == id)
                .is_some_and(|candidate| {
                    segment.matches_published_catalog_file(
                        candidate.row_count,
                        candidate.size_bytes,
                        candidate.parquet_location.as_deref(),
                    )
                });
            if !valid {
                return Err(crate::query_exec::publication_conflict(
                    "published immutable generation differs from catalog",
                )
                .into());
            }
        }
        drop(immutable);
        self.published_segment_ids_unfenced()
    }

    fn capture_projected_publication(
        &self,
        source_segments: &[Arc<MutableSegment>],
        prepared: Vec<(u64, Vec<RecordBatch>)>,
    ) -> datafusion::common::Result<ProjectedPublication> {
        let _publication = self
            .publication_fence
            .try_lock()
            .map_err(|error| match error {
                std::sync::TryLockError::WouldBlock => {
                    crate::query_exec::publication_conflict("table publication busy; retry query")
                }
                std::sync::TryLockError::Poisoned(error) => {
                    datafusion::common::DataFusionError::Execution(format!(
                        "table publication poisoned: {error}"
                    ))
                }
            })?;
        let current = self.mutable_segments.read().map_err(|error| {
            datafusion::common::DataFusionError::Execution(format!(
                "mutable list poisoned: {error}"
            ))
        })?;
        let unchanged = current.len() == source_segments.len()
            && current
                .iter()
                .zip(source_segments)
                .all(|(current, captured)| Arc::ptr_eq(current, captured))
            && source_segments
                .iter()
                .zip(&prepared)
                .all(|(source, (generation, _))| source.publication_generation() == *generation);
        if !unchanged {
            return Err(crate::query_exec::publication_conflict(
                "mutable publication changed during capture; retry query",
            ));
        }
        drop(current);
        let immutable = {
            let guard = self.immutable_table.read().map_err(|error| {
                datafusion::common::DataFusionError::Execution(format!(
                    "immutable table poisoned: {error}"
                ))
            })?;
            Arc::clone(&*guard)
        };
        let immutable: Arc<dyn TableProvider> =
            match immutable.downcast_ref::<crate::table_provider::SegmentTable>() {
                Some(table) => Arc::new(table.publication_snapshot().map_err(|error| {
                    datafusion::common::DataFusionError::Execution(error.to_string())
                })?),
                None => immutable,
            };
        Ok((
            prepared.into_iter().map(|(_, batches)| batches).collect(),
            immutable,
        ))
    }

    /// Coordinate admission with the same table manager used by ingestion and compaction.
    #[must_use]
    pub fn with_upsert_registry(mut self, registry: crate::upsert::PkIndexRegistry) -> Self {
        self.upsert_registry = Some(registry);
        self
    }

    pub(crate) fn admission_manager(
        &self,
        table: &str,
    ) -> Result<Option<Arc<std::sync::Mutex<crate::upsert::manager::PartitionUpsertManager>>>> {
        self.upsert_registry
            .as_ref()
            .map(|registry| {
                registry
                    .read()
                    .map_err(|error| anyhow::anyhow!("PK registry poisoned: {error}"))
                    .map(|registry| registry.get(table).cloned())
            })
            .transpose()
            .map(Option::flatten)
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
        let _publication = self
            .publication_fence
            .lock()
            .map_err(|error| anyhow::anyhow!("publication fence poisoned: {error}"))?;
        *self
            .immutable_table
            .write()
            .map_err(|error| anyhow::anyhow!("immutable provider lock poisoned: {error}"))? =
            new_table;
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
        let guard = self
            .immutable_table
            .read()
            .expect("immutable_table lock poisoned");
        guard
            .as_ref()
            .downcast_ref::<crate::table_provider::SegmentTable>()
            .expect("immutable backing table is always a SegmentTable")
            .segments()
            .iter()
            .map(|seg| seg.valid_doc_ids_snapshot().is_some())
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
        let _publication = self
            .publication_fence
            .lock()
            .map_err(|error| anyhow::anyhow!("publication fence poisoned: {error}"))?;
        self.refresh_immutable_from_catalog_unfenced(catalog, table_name)
    }

    /// Caller holds the table publication fence.
    pub fn refresh_immutable_from_catalog_unfenced(
        &self,
        catalog: &Arc<RwLock<Catalog>>,
        table_name: &str,
    ) -> Result<()> {
        self.refresh_immutable_for_publication(catalog, table_name, None)
    }

    fn refresh_immutable_for_publication(
        &self,
        catalog: &Arc<RwLock<Catalog>>,
        table_name: &str,
        publishing_partition: Option<i32>,
    ) -> Result<()> {
        let excluded = {
            let staged = self
                .staged_flushes
                .lock()
                .map_err(|error| anyhow::anyhow!("flush lifecycle poisoned: {error}"))?;
            staged
                .iter()
                .filter(|(partition, _)| Some(*partition) != publishing_partition)
                .filter_map(|(_, id)| id.clone())
                .collect::<std::collections::HashSet<_>>()
        };
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found in catalog"))?;
        let reader_policy = table_meta.reader_policy().cloned();
        let data_dir = cat.data_dir().to_path_buf();
        let seg_data: Vec<_> = table_meta
            .segments()
            .iter()
            .filter(|segment| !excluded.contains(&segment.id))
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
                let ps = if parquet_location
                    .as_deref()
                    .is_some_and(|location| location.starts_with("s3://"))
                {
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
        let new_immutable = crate::table_provider::SegmentTable::new(
            Arc::clone(&self.schema),
            segments,
            Arc::clone(&self.parquet_metadata_cache),
        );
        let new_immutable = if let Some(policy) = reader_policy {
            new_immutable.with_reader_policy(policy)
        } else {
            new_immutable
        };
        let new_immutable = Arc::new(new_immutable);
        *self
            .immutable_table
            .write()
            .map_err(|error| anyhow::anyhow!("immutable provider lock poisoned: {error}"))? =
            new_immutable;
        Ok(())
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
        // Prepare complete managed reader backing before publication admission.
        // The fence only validates source generations and captures immutable
        // visibility; any stale prepared input is dropped when this query retries.
        let proj_slice = projection
            .filter(|v| !v.is_empty())
            .map(std::vec::Vec::as_slice);
        let (snapshots, immutable) = crate::query_exec::retry_publication_capture(|| async {
            let source_segments = self
                .mutable_segments
                .read()
                .map_err(|error| {
                    datafusion::common::DataFusionError::Execution(format!(
                        "mutable list poisoned: {error}"
                    ))
                })?
                .clone();
            let prepared_projection = proj_slice.map(<[usize]>::to_vec);
            let prepare_sources = source_segments.clone();
            let prepared = tokio::task::spawn_blocking(move || {
                prepare_sources
                    .iter()
                    .map(|segment| {
                        segment.prepare_projected_snapshot(prepared_projection.as_deref())
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .await
            .map_err(|error| {
                datafusion::common::DataFusionError::Execution(format!(
                    "mutable capture task failed: {error}"
                ))
            })?
            .map_err(|error| datafusion::common::DataFusionError::Execution(error.to_string()))?;
            self.capture_projected_publication(&source_segments, prepared)
        })
        .await?;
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

    struct AppendPrefixFixture {
        _directory: TempDir,
        catalog: Arc<RwLock<Catalog>>,
        provider: MutableTableProvider,
        source: Arc<MutableSegment>,
        registry: crate::bitmap_registry::BitmapRegistry,
    }
    impl AppendPrefixFixture {
        fn new(upsert: bool, sources: usize) -> Self {
            use crate::memory_budget::{Group, MemoryBudgets};
            use crate::memory_config::{
                DefaultCap, NodeEnvelope, Registration, RegistrationState, ResolveInput,
                RuntimeRole, ValueSources, resolve_profile,
            };
            let limit = 32 * 1024 * 1024;
            let profile = resolve_profile(&ResolveInput {
                envelope: NodeEnvelope {
                    explicit: ValueSources::fixed(limit * 6),
                    ..NodeEnvelope::default()
                },
                headroom: ValueSources::fixed(0),
                role: RuntimeRole::Writer,
                registrations: std::array::from_fn(|i| {
                    Some(Registration {
                        group: Group::ALL[i],
                        state: RegistrationState::Managed {
                            default: Some(DefaultCap::Fixed(limit)),
                            minimum: 1,
                        },
                    })
                }),
                overrides: std::array::from_fn(|_| ValueSources::default()),
            })
            .unwrap();
            let budget = MemoryBudgets::new(&profile)
                .budget(Group::Ingestion)
                .unwrap();
            let directory = TempDir::new().unwrap();
            let schema = test_schema();
            let mut catalog = Catalog::load(directory.path()).unwrap();
            catalog.create_table("cities", schema.clone()).unwrap();
            let source = Arc::new(
                MutableSegment::new_managed(schema.clone(), 0, 0, budget.clone(), upsert).unwrap(),
            );
            source
                .append(make_batch(&schema, &["Tokyo"], &["Japan"], &[1]), 1)
                .unwrap();
            let mut mutable = vec![source.clone()];
            for partition in 1..sources {
                mutable.push(Arc::new(
                    MutableSegment::new_managed(
                        schema.clone(),
                        i32::try_from(partition).unwrap(),
                        0,
                        budget.clone(),
                        false,
                    )
                    .unwrap(),
                ));
            }
            let provider = MutableTableProvider::new(
                schema.clone(),
                Arc::new(SegmentTable::new(
                    schema,
                    vec![],
                    Arc::new(ParquetMetadataCache::new(0)),
                )),
                Arc::new(RwLock::new(mutable)),
                Arc::new(ParquetMetadataCache::new(0)),
            )
            .unwrap();
            let registry = crate::bitmap_registry::new_bitmap_registry();
            crate::bitmap_registry::register_bitmap(
                &registry,
                "profiles",
                "p0",
                roaring::RoaringBitmap::from_iter([0]),
            )
            .unwrap();
            Self {
                _directory: directory,
                catalog: Arc::new(RwLock::new(catalog)),
                provider,
                source,
                registry,
            }
        }
        fn prepare(&self) -> PreparedNativePublication {
            let prefix = self
                .provider
                .prepare_native_append_prefix(&self.catalog, "cities", Some(&self.registry), true)
                .unwrap();
            assert!(prefix.is_some());
            self.provider.prepare_native_publication(prefix).unwrap()
        }
        fn validate(&self, prepared: &PreparedNativePublication) -> Result<()> {
            let _fence = self.provider.publication_fence.lock().unwrap();
            let catalog = self.catalog.read().unwrap();
            self.provider
                .validate_native_publication_unfenced(
                    &prepared.0,
                    &prepared.1,
                    catalog.get_table("cities").unwrap(),
                    prepared.2.as_ref(),
                )
                .map(|_| ())
        }
        fn assert_conflict(&self, prepared: &PreparedNativePublication) {
            let error = self.validate(prepared).unwrap_err();
            assert!(crate::query_exec::is_publication_conflict(
                error
                    .downcast_ref::<datafusion::common::DataFusionError>()
                    .unwrap()
            ));
            assert_eq!(self.provider.append_prefix_selections(), 0);
        }
    }

    #[test]
    fn append_prefix_guard_rejects_destructive_same_row_count_replacement() {
        for rollback in [false, true] {
            let fixture = AppendPrefixFixture::new(false, 1);
            let prepared = fixture.prepare();
            if rollback {
                let _fence = fixture.provider.publication_fence.lock().unwrap();
                fixture.source.rollback_append_unfenced(0, 0).unwrap();
            } else {
                fixture.source.drop_flushed().unwrap();
            }
            fixture
                .source
                .append(
                    make_batch(&fixture.provider.schema, &["Osaka"], &["Japan"], &[2]),
                    2,
                )
                .unwrap();
            assert_eq!(
                fixture.source.num_rows(),
                1,
                "row count restored, but the old data prefix was destroyed"
            );
            fixture.assert_conflict(&prepared);
        }
    }

    #[test]
    fn append_prefix_guard_rejects_selected_catalog_remove_restore_aba() {
        let fixture = AppendPrefixFixture::new(false, 1);
        let prepared = fixture.prepare();
        {
            let _fence = fixture.provider.publication_fence.lock().unwrap();
            let mut catalog = fixture.catalog.write().unwrap();
            let stale = catalog.get_table("cities").unwrap().clone();
            catalog.clear_ingestion_config("cities").unwrap();
            catalog.drop_table("cities").unwrap();
            catalog
                .insert_table_snapshot("cities".into(), stale)
                .unwrap();
        }
        fixture.assert_conflict(&prepared);
    }

    #[test]
    fn append_prefix_guard_rejects_source_and_provider_replacement() {
        for replace_source in [true, false] {
            let fixture = AppendPrefixFixture::new(false, 1);
            let prepared = fixture.prepare();
            {
                let _fence = fixture.provider.publication_fence.lock().unwrap();
                if replace_source {
                    let replacement =
                        Arc::new(MutableSegment::new(fixture.provider.schema.clone(), 0, 0));
                    replacement
                        .attach_publication_fence(fixture.provider.publication_fence_handle())
                        .unwrap();
                    *fixture.provider.mutable_segments.write().unwrap() = vec![replacement];
                } else {
                    *fixture.provider.immutable_table.write().unwrap() =
                        Arc::new(SegmentTable::new(
                            fixture.provider.schema.clone(),
                            vec![],
                            Arc::new(ParquetMetadataCache::new(0)),
                        ));
                }
            }
            fixture.assert_conflict(&prepared);
        }
    }

    #[test]
    fn append_prefix_guard_rejects_actual_selected_table_bitmap_owner() {
        let fixture = AppendPrefixFixture::new(false, 1);
        let prepared = fixture.prepare();
        crate::bitmap_registry::register_bitmap(
            &fixture.registry,
            "cities",
            "cold",
            roaring::RoaringBitmap::from_iter([0]),
        )
        .unwrap();
        fixture.assert_conflict(&prepared);
    }

    #[test]
    fn append_prefix_guard_excludes_upsert_multiple_sources_owned_and_remote() {
        for (upsert, count) in [(true, 1), (false, 2)] {
            let fixture = AppendPrefixFixture::new(upsert, count);
            assert!(
                fixture
                    .provider
                    .prepare_native_append_prefix(
                        &fixture.catalog,
                        "cities",
                        Some(&fixture.registry),
                        true
                    )
                    .unwrap()
                    .is_none()
            );
            let prepared = fixture.provider.prepare_native_publication(None).unwrap();
            fixture
                .source
                .append(
                    make_batch(&fixture.provider.schema, &["Osaka"], &["Japan"], &[2]),
                    2,
                )
                .unwrap();
            fixture.assert_conflict(&prepared);
        }
        let fixture = AppendPrefixFixture::new(false, 1);
        assert!(
            fixture
                .provider
                .prepare_native_append_prefix(
                    &fixture.catalog,
                    "cities",
                    Some(&fixture.registry),
                    false
                )
                .unwrap()
                .is_none(),
            "owned-sink participation retains the old strict contract"
        );
        let mut catalog = fixture.catalog.write().unwrap();
        catalog
            .add_segment(
                "cities",
                crate::catalog::SegmentMetadata {
                    id: "remote".into(),
                    row_count: 1,
                    size_bytes: 1,
                    created_at: chrono::Utc::now(),
                    index_config_hash: None,
                    index_size_bytes: None,
                    indexed_at: None,
                    invalid_row_count: None,
                    inverted_index_hash: None,
                    bloom_filter_hash: None,
                    range_index_hash: None,
                    parquet_location: Some("s3://bucket/immutable.parquet".into()),
                },
            )
            .unwrap();
        drop(catalog);
        assert!(
            fixture
                .provider
                .prepare_native_append_prefix(
                    &fixture.catalog,
                    "cities",
                    Some(&fixture.registry),
                    true
                )
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn staged_seal_stays_hidden_during_concurrent_refresh_and_checkpoint_failure() {
        let tmp = TempDir::new().unwrap();
        let schema = test_schema();
        let mut catalog = Catalog::load(tmp.path()).unwrap();
        catalog.create_table("cities", Arc::clone(&schema)).unwrap();
        let catalog = Arc::new(RwLock::new(catalog));
        let source = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        source
            .append(make_batch(&schema, &["Tokyo"], &["Japan"], &[10]), 1)
            .unwrap();
        let provider = Arc::new(
            MutableTableProvider::new(
                Arc::clone(&schema),
                Arc::new(SegmentTable::new(
                    Arc::clone(&schema),
                    vec![],
                    Arc::new(ParquetMetadataCache::new(0)),
                )),
                Arc::new(RwLock::new(vec![Arc::clone(&source)])),
                Arc::new(ParquetMetadataCache::new(0)),
            )
            .unwrap(),
        );
        let (captured, offset) = source.freeze_capture().unwrap();
        let meta = crate::ingestion::flush::flush_batches(
            captured.to_vec(),
            "cities",
            tmp.path(),
            schema,
            None,
            None,
            None,
            None,
            None,
            None,
            0,
            offset,
            None,
            None, // iceberg_write
        )
        .await
        .unwrap()
        .unwrap();
        {
            let _publication = provider.publication_fence().lock().unwrap();
            provider.stage_flush_unfenced(&source, &meta.id).unwrap();
            let mut catalog = catalog.write().unwrap();
            catalog.add_segment("cities", meta).unwrap();
            catalog.save().unwrap();
        }
        // This is the compaction publication refresh path while shared validity
        // persistence is still pending. The seal exists durably in the catalog.
        let refresh_provider = Arc::clone(&provider);
        let refresh_catalog = Arc::clone(&catalog);
        tokio::task::spawn_blocking(move || {
            let _publication = refresh_provider.publication_fence().lock().unwrap();
            refresh_provider
                .refresh_immutable_from_catalog_unfenced(&refresh_catalog, "cities")
                .unwrap();
        })
        .await
        .unwrap();
        assert_eq!(count_via_scan(&provider, "cities").await, 1);
        assert!(
            provider
                .finish_flush(&catalog, "cities", &source, || anyhow::bail!(
                    "checkpoint persistence failure"
                ))
                .is_err()
        );
        provider
            .refresh_immutable_from_catalog(&catalog, "cities")
            .unwrap();
        assert_eq!(count_via_scan(&provider, "cities").await, 1);
        provider
            .finish_flush(&catalog, "cities", &source, || Ok(()))
            .unwrap();
        assert_eq!(count_via_scan(&provider, "cities").await, 1);
        assert!(source.snapshot_projected(None).unwrap().is_empty());
    }

    #[test]
    fn prepared_reader_rechecks_mutation_before_publication_capture() {
        let schema = test_schema();
        let segment = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        segment
            .append(make_batch(&schema, &["Tokyo"], &["Japan"], &[10]), 1)
            .unwrap();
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
        let prepared = segment.prepare_projected_snapshot(None).unwrap();
        let old_batches = prepared.1.clone();
        segment
            .append(make_batch(&schema, &["Delhi"], &["India"], &[20]), 2)
            .unwrap();
        assert!(
            provider
                .capture_projected_publication(&[Arc::clone(&segment)], vec![prepared])
                .is_err()
        );
        assert_eq!(old_batches[0].num_rows(), 1);
        let fresh = segment.prepare_projected_snapshot(None).unwrap();
        let (visible, _) = provider
            .capture_projected_publication(&[segment], vec![fresh])
            .unwrap();
        assert_eq!(
            visible[0].iter().map(RecordBatch::num_rows).sum::<usize>(),
            2
        );
    }

    #[tokio::test]
    async fn reader_retries_while_table_publication_is_in_progress() {
        let schema = test_schema();
        let provider = Arc::new(
            MutableTableProvider::new(
                Arc::clone(&schema),
                Arc::new(SegmentTable::new(
                    Arc::clone(&schema),
                    vec![],
                    Arc::new(ParquetMetadataCache::new(0)),
                )),
                Arc::new(RwLock::new(vec![])),
                Arc::new(ParquetMetadataCache::new(0)),
            )
            .unwrap(),
        );
        let fence = provider.publication_fence_handle();
        let (entered, observed) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            let _publication = fence.lock().unwrap();
            entered.send(()).unwrap();
            released.recv().unwrap();
        });
        observed.await.unwrap();
        let context = SessionContext::new();
        let during_publication = provider.scan(&context.state(), None, &[], None).await;
        release.send(()).unwrap();
        writer.join().unwrap();
        assert!(during_publication.is_err());
        assert!(
            provider
                .scan(&context.state(), None, &[], None)
                .await
                .is_ok()
        );
    }

    #[test]
    fn failed_checkpoint_restores_provider_and_retains_mutable_input() {
        let tmp = TempDir::new().unwrap();
        let schema = test_schema();
        let mut catalog = Catalog::load(tmp.path()).unwrap();
        catalog.create_table("cities", Arc::clone(&schema)).unwrap();
        let catalog = Arc::new(RwLock::new(catalog));
        let segment = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        segment
            .append(make_batch(&schema, &["Tokyo"], &["Japan"], &[10]), 1)
            .unwrap();
        let immutable: Arc<dyn TableProvider> = Arc::new(SegmentTable::new(
            Arc::clone(&schema),
            vec![],
            Arc::new(ParquetMetadataCache::new(0)),
        ));
        let original = Arc::clone(&immutable);
        let provider = MutableTableProvider::new(
            schema,
            immutable,
            Arc::new(RwLock::new(vec![Arc::clone(&segment)])),
            Arc::new(ParquetMetadataCache::new(0)),
        )
        .unwrap();
        assert!(
            provider
                .finish_flush(&catalog, "cities", &segment, || anyhow::bail!(
                    "checkpoint injected failure"
                ))
                .is_err()
        );
        assert!(Arc::ptr_eq(
            &original,
            &provider.immutable_table.read().unwrap()
        ));
        assert_eq!(segment.snapshot_projected(None).unwrap()[0].num_rows(), 1);
        provider
            .finish_flush(&catalog, "cities", &segment, || Ok(()))
            .unwrap();
        assert!(segment.snapshot_projected(None).unwrap().is_empty());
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
    /// → `refresh_immutable_from_catalog` → `drop_flushed`) and probes
    /// `COUNT(*)` through the real scan path at every observable point. The
    /// visible total must be monotonic non-decreasing and never fall below the
    /// pre-flush total (N×S + F).
    ///
    /// The vulnerable point is immediately after `freeze_capture` (where the
    /// OLD atomic `freeze()` would have already zeroed the mutable rows) and
    /// before `refresh_immutable_from_catalog` makes the new segment visible.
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
        let new_meta = crate::ingestion::flush::flush_batches(
            frozen.to_vec(),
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
            None, // iceberg_write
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

        // 3. Commit to catalog.
        {
            let mut cat = catalog.write().expect("catalog lock");
            cat.add_segment(table_name, new_meta)
                .expect("add_segment should succeed");
            cat.save().expect("catalog save should succeed");
        }

        let at_commit = count_via_scan(&provider, table_name).await;
        assert!(
            at_commit >= pre_flush,
            "COUNT(*) dipped after catalog commit (FLA-118): expected >= {pre_flush}, got {at_commit}"
        );

        // 4. Make the new immutable segment query-visible.
        provider
            .refresh_immutable_from_catalog(&catalog, table_name)
            .expect("refresh_immutable_from_catalog should succeed");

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
