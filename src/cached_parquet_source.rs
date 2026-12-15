// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
// SPDX-License-Identifier: Apache-2.0

//! Cache complete decoded columns while retaining `DataFusion`'s file scan plan
//! shape and its pruning, projection, and selective streaming behavior.
//!
//! This is a local scan adapter: storage identity and retention live in
//! `DecodedColumnCache`, while `DataFusion` owns worker-local morsel execution.
//! File grouping here balances local reads; it carries no cluster placement,
//! remote dispatch, or exchange behavior.

use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{
    DefaultParquetFileReaderFactory, ParquetFileReaderFactory,
};
use datafusion::datasource::physical_plan::{
    FileGroup, FileOpener, FileScanConfig, FileSource, ParquetSource,
};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::DisplayFormatType;
use datafusion::physical_plan::SortOrderPushdownResult;
use datafusion::physical_plan::filter_pushdown::{FilterPushdownPropagation, PushedDown};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion_datasource::morsel::{
    Morsel, MorselPlan, MorselPlanner, Morselizer, PendingMorselPlanner,
};
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::{ObjectStore, ObjectStoreExt as _};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::errors::ParquetError;
use sha2::{Digest, Sha256};

use crate::cache_memory_pool::{
    DecodeReservation, DecoderRefusal, is_cache_admission_denied, surface_decoder_refusal,
};
use crate::column_cache::DecodedColumnCache;

struct SchemaHasher(Sha256);

impl Hasher for SchemaHasher {
    fn finish(&self) -> u64 {
        let digest = self.0.clone().finalize();
        let mut prefix = [0u8; 8];
        prefix.copy_from_slice(&digest[..8]);
        u64::from_be_bytes(prefix)
    }

    fn write(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }
}

/// Arrow's Schema/Field Hash implementations sort metadata map keys, so
/// independently reconstructed equivalent schemas share the same identity.
pub(crate) fn schema_fingerprint(schema: &datafusion::arrow::datatypes::Schema) -> String {
    let mut hasher = SchemaHasher(Sha256::new());
    schema.hash(&mut hasher);
    format!("{:x}", hasher.0.finalize())
}

/// The query pool's view of what Parquet decoders hold from storage, one
/// reservation per scan stream (partition).
///
/// The push decoder buffers a whole row group's projected column chunks before
/// decoding any batch from it. Those bytes are decode memory that no
/// `DataFusion` operator reserves; without this a scan of many files holds many
/// row groups of raw column bytes outside the pool.
#[derive(Debug)]
pub(crate) struct DecodePool {
    pool: Arc<dyn MemoryPool>,
    partitions:
        std::sync::Mutex<std::collections::HashMap<usize, std::sync::Weak<PartitionDecode>>>,
}

impl DecodePool {
    pub(crate) fn new(pool: Arc<dyn MemoryPool>) -> Arc<Self> {
        Arc::new(Self {
            pool,
            partitions: std::sync::Mutex::default(),
        })
    }

    /// The reservation shared by every reader of `partition`, created when the
    /// first asks and freed when the last user (readers and the morselizer that
    /// keeps it across file boundaries) is gone.
    pub(crate) fn partition(&self, partition: usize) -> Arc<PartitionDecode> {
        let mut partitions = self
            .partitions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(existing) = partitions
            .get(&partition)
            .and_then(std::sync::Weak::upgrade)
        {
            return existing;
        }
        let created = Arc::new(PartitionDecode::new(&self.pool));
        partitions.insert(partition, Arc::downgrade(&created));
        created
    }
}

/// One partition's decode reservation. It is resized between fetches, never
/// released and requested again, so another consumer cannot take the room a
/// running scan still needs (a spilling sort in another partition can otherwise
/// grow into it and leave the scan's next fetch refused).
#[derive(Debug)]
pub(crate) struct PartitionDecode {
    state: std::sync::Mutex<PartitionDecodeState>,
}

#[derive(Debug)]
struct PartitionDecodeState {
    reservation: DecodeReservation,
    /// What each live reader holds right now.
    held: std::collections::HashMap<u64, usize>,
    /// The most the reservation has been resized to. It only grows to this and
    /// is released once, when the stream ends (as a sort keeps its merge
    /// reservation): a scan that shrinks between row groups gives the room to
    /// a spilling operator in another partition and cannot get it back.
    high_water: usize,
    next_reader: u64,
    /// The byte span of each row group of the files this partition has read the
    /// footer of, by object location. The footer is read by one reader and the
    /// row groups by another, so the spans are shared here.
    row_groups: std::collections::HashMap<String, Arc<Vec<Range<u64>>>>,
}

impl PartitionDecode {
    fn new(pool: &Arc<dyn MemoryPool>) -> Self {
        Self {
            state: std::sync::Mutex::new(PartitionDecodeState {
                reservation: DecodeReservation::new(pool),
                held: std::collections::HashMap::new(),
                high_water: 0,
                next_reader: 0,
                row_groups: std::collections::HashMap::new(),
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, PartitionDecodeState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn register_reader(&self) -> u64 {
        let mut state = self.lock();
        state.next_reader += 1;
        state.next_reader
    }

    /// Set what reader `id` holds and resize the partition's reservation to the
    /// total. A refusal leaves everything as it was.
    fn set_held(&self, id: u64, bytes: usize) -> Result<(), DecoderRefusal> {
        let mut state = self.lock();
        let previous = state.held.insert(id, bytes);
        let total: usize = state.held.values().sum();
        let target = total.max(state.high_water);
        let resized = state.reservation.try_resize(target);
        if resized.is_ok() {
            state.high_water = target;
        } else {
            match previous {
                Some(previous) => state.held.insert(id, previous),
                None => state.held.remove(&id),
            };
        }
        drop(state);
        resized
    }

    fn set_row_groups(&self, location: &str, spans: Vec<Range<u64>>) {
        self.lock()
            .row_groups
            .insert(location.to_owned(), Arc::new(spans));
    }

    /// The row group of `location` that holds byte `offset`, if its footer has
    /// been read.
    fn row_group_of(&self, location: &str, offset: u64) -> Option<usize> {
        self.lock()
            .row_groups
            .get(location)?
            .iter()
            .position(|span| span.contains(&offset))
    }

    /// A finished reader stops counting at its next sibling's next fetch, not
    /// now: the room stays reserved across a file boundary.
    fn retire_reader(&self, id: u64) {
        self.lock().held.remove(&id);
    }
}

fn pooled_reader_factory(
    inner: Arc<dyn ParquetFileReaderFactory>,
    decode: Arc<DecodePool>,
) -> Arc<dyn ParquetFileReaderFactory> {
    Arc::new(PooledParquetFileReaderFactory { inner, decode })
}

/// Reserve the fetches of a reader from the query pool, as part of `partition`'s
/// reservation. Used for a foreign reader (an Iceberg data file), so it is
/// accounted the same way as a segment's.
#[must_use]
pub(crate) fn pooled_reader(
    reader: Box<dyn AsyncFileReader + Send>,
    partition: Arc<PartitionDecode>,
    location: String,
) -> Box<dyn AsyncFileReader + Send> {
    Box::new(PooledParquetFileReader::new(reader, partition, location))
}

#[derive(Debug)]
struct PooledParquetFileReaderFactory {
    inner: Arc<dyn ParquetFileReaderFactory>,
    decode: Arc<DecodePool>,
}

impl ParquetFileReaderFactory for PooledParquetFileReaderFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        partitioned_file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> Result<Box<dyn AsyncFileReader + Send>> {
        let location = partitioned_file.object_meta.location.to_string();
        Ok(Box::new(PooledParquetFileReader::new(
            self.inner.create_reader(
                partition_index,
                partitioned_file,
                metadata_size_hint,
                metrics,
            )?,
            self.decode.partition(partition_index),
            location,
        )))
    }
}

/// A reader that accounts what its decoder holds to its partition's decode
/// reservation.
///
/// What the decoder holds is the row group it is working on: a filtered scan
/// fetches the predicate columns of a row group first and the rest of the
/// projection later, keeping both, so a fetch for the same row group adds to
/// the reader's share and a fetch for another row group replaces it (the
/// decoder is done with the last one). The share is reserved before the bytes
/// are read, so a fetch the pool cannot hold is refused without allocating it.
/// It never follows the fetched `Bytes` downstream: a batch of view-type columns
/// may keep page buffers alive, and whoever holds such a batch (a sort, an
/// aggregate, the column cache) accounts for it itself, so the same bytes are
/// never reserved twice.
struct PooledParquetFileReader {
    inner: Box<dyn AsyncFileReader + Send>,
    partition: Arc<PartitionDecode>,
    id: u64,
    /// The object this reader reads, to look up its row groups.
    location: String,
    current_group: Option<usize>,
    held: usize,
}

impl fmt::Debug for PooledParquetFileReader {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PooledParquetFileReader")
            .finish_non_exhaustive()
    }
}

impl Drop for PooledParquetFileReader {
    fn drop(&mut self) {
        self.partition.retire_reader(self.id);
    }
}

fn row_group_spans(metadata: &parquet::file::metadata::ParquetMetaData) -> Vec<Range<u64>> {
    metadata
        .row_groups()
        .iter()
        .map(|group| {
            let chunks = group.columns().iter().map(|column| {
                let (start, length) = column.byte_range();
                start..start.saturating_add(length)
            });
            let start = chunks.clone().map(|chunk| chunk.start).min().unwrap_or(0);
            let end = chunks.map(|chunk| chunk.end).max().unwrap_or(0);
            start..end
        })
        .collect()
}

impl PooledParquetFileReader {
    fn new(
        inner: Box<dyn AsyncFileReader + Send>,
        partition: Arc<PartitionDecode>,
        location: String,
    ) -> Self {
        let id = partition.register_reader();
        Self {
            inner,
            partition,
            id,
            location,
            current_group: None,
            held: 0,
        }
    }

    fn reserve_fetch(&mut self, ranges: &[Range<u64>]) -> std::result::Result<(), ParquetError> {
        let total = ranges.iter().fold(0u64, |sum, range| {
            sum.saturating_add(range.end.saturating_sub(range.start))
        });
        let total =
            usize::try_from(total).map_err(|error| ParquetError::External(Box::new(error)))?;
        let group = ranges
            .first()
            .and_then(|range| self.partition.row_group_of(&self.location, range.start));
        let held = if group.is_some() && group == self.current_group {
            self.held.saturating_add(total)
        } else {
            total
        };
        self.partition
            .set_held(self.id, held)
            .map_err(|refusal| ParquetError::External(Box::new(refusal)))?;
        self.held = held;
        self.current_group = group;
        Ok(())
    }
}

impl AsyncFileReader for PooledParquetFileReader {
    fn get_bytes(
        &mut self,
        range: Range<u64>,
    ) -> BoxFuture<'_, std::result::Result<Bytes, ParquetError>> {
        if let Err(error) = self.reserve_fetch(std::slice::from_ref(&range)) {
            return futures::future::ready(Err(error)).boxed();
        }
        self.inner.get_bytes(range)
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, std::result::Result<Vec<Bytes>, ParquetError>> {
        if let Err(error) = self.reserve_fetch(&ranges) {
            return futures::future::ready(Err(error)).boxed();
        }
        self.inner.get_byte_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<
        'a,
        std::result::Result<Arc<parquet::file::metadata::ParquetMetaData>, ParquetError>,
    > {
        let Self {
            inner,
            partition,
            location,
            ..
        } = self;
        let metadata = inner.get_metadata(options);
        async move {
            let metadata = metadata.await?;
            partition.set_row_groups(location, row_group_spans(&metadata));
            Ok(metadata)
        }
        .boxed()
    }
}

/// Surfaces a decoder refusal from everything a morselizer plans or streams,
/// and keeps its partition's decode reservation across the files it scans.
#[derive(Debug)]
struct RefusalSurfacingMorselizer {
    inner: Box<dyn Morselizer>,
    _decode: Option<Arc<PartitionDecode>>,
}

impl Morselizer for RefusalSurfacingMorselizer {
    fn plan_file(&self, file: PartitionedFile) -> Result<Box<dyn MorselPlanner>> {
        self.inner
            .plan_file(file)
            .map(surface_planner)
            .map_err(surface_decoder_refusal)
    }
}

fn surface_planner(planner: Box<dyn MorselPlanner>) -> Box<dyn MorselPlanner> {
    Box::new(RefusalSurfacingPlanner(planner))
}

#[derive(Debug)]
struct RefusalSurfacingPlanner(Box<dyn MorselPlanner>);

impl MorselPlanner for RefusalSurfacingPlanner {
    fn plan(self: Box<Self>) -> Result<Option<MorselPlan>> {
        let Some(mut plan) = self.0.plan().map_err(surface_decoder_refusal)? else {
            return Ok(None);
        };
        let mut surfaced = MorselPlan::new()
            .with_morsels(
                plan.take_morsels()
                    .into_iter()
                    .map(|morsel| Box::new(RefusalSurfacingMorsel(morsel)) as Box<dyn Morsel>)
                    .collect(),
            )
            .with_planners(
                plan.take_ready_planners()
                    .into_iter()
                    .map(surface_planner)
                    .collect(),
            );
        if let Some(pending) = plan.take_pending_planner() {
            surfaced.set_pending_planner(async move {
                pending
                    .into_future()
                    .await
                    .map(surface_planner)
                    .map_err(surface_decoder_refusal)
            });
        }
        Ok(Some(surfaced))
    }
}

#[derive(Debug)]
struct RefusalSurfacingMorsel(Box<dyn Morsel>);

impl Morsel for RefusalSurfacingMorsel {
    fn into_stream(self: Box<Self>) -> BoxStream<'static, Result<RecordBatch>> {
        self.0
            .into_stream()
            .map_err(surface_decoder_refusal)
            .boxed()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum DecodedScanPolicy {
    #[default]
    Selective,
    PreferCompletePhysicalColumns,
}

#[derive(Clone)]
pub struct CachedParquetSource {
    inner: Arc<dyn FileSource>,
    cache: Arc<DecodedColumnCache>,
    store_authority: String,
    scan_policy: DecodedScanPolicy,
    metadata_cache: Option<Arc<crate::parquet_metadata_cache::ParquetMetadataCache>>,
    /// The query runtime's pool, which the Parquet decoder reserves its fetches
    /// from. Independent of the decoded-column cache and its retention budget.
    pool: Option<Arc<DecodePool>>,
    /// The source a sort negotiated: rows may be reordered, so it never reads
    /// through or fills the decoded-column cache, but its reads are still
    /// reserved and its refusals surfaced like any other scan's.
    bypass_cache: bool,
}

impl fmt::Debug for CachedParquetSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedParquetSource")
            .field("cache", &self.cache)
            .field("store_authority", &self.store_authority)
            .finish_non_exhaustive()
    }
}

impl CachedParquetSource {
    #[must_use]
    pub fn new(
        inner: Arc<dyn FileSource>,
        cache: Arc<DecodedColumnCache>,
        store_authority: String,
    ) -> Self {
        Self {
            inner,
            cache,
            store_authority,
            scan_policy: DecodedScanPolicy::Selective,
            metadata_cache: None,
            pool: None,
            bypass_cache: false,
        }
    }

    /// Reserve the Parquet decoder's fetches from the query runtime's pool.
    #[must_use]
    pub fn with_memory_pool(mut self, pool: Arc<dyn MemoryPool>) -> Self {
        self.pool = Some(DecodePool::new(pool));
        self
    }

    /// Reserve the Parquet decoder's fetches through a decode pool shared with
    /// other readers of the same scan stream.
    #[must_use]
    pub(crate) fn with_decode_pool(mut self, pool: Arc<DecodePool>) -> Self {
        self.pool = Some(pool);
        self
    }

    /// The Parquet source this adapter reads through.
    #[must_use]
    pub const fn inner_source(&self) -> &Arc<dyn FileSource> {
        &self.inner
    }

    pub(crate) const fn with_scan_policy(mut self, policy: DecodedScanPolicy) -> Self {
        self.scan_policy = policy;
        self
    }

    pub(crate) fn with_metadata_cache(
        mut self,
        cache: Arc<crate::parquet_metadata_cache::ParquetMetadataCache>,
    ) -> Self {
        self.metadata_cache = Some(cache);
        self
    }

    fn wrap(&self, inner: Arc<dyn FileSource>) -> Arc<dyn FileSource> {
        let mut source = Self::new(inner, Arc::clone(&self.cache), self.store_authority.clone())
            .with_scan_policy(self.scan_policy);
        source.metadata_cache.clone_from(&self.metadata_cache);
        source.pool.clone_from(&self.pool);
        source.bypass_cache = self.bypass_cache;
        Arc::new(source)
    }

    /// Install the pool-wrapped reader factory on a Parquet source so the push
    /// decoder's fetches are reserved. A source without a pool, or that is not
    /// Parquet, is returned unchanged. Without an object store (sort pushdown)
    /// only a factory the source already has is wrapped; no reader is invented.
    fn pooled_source(
        &self,
        source: Arc<dyn FileSource>,
        store: Option<&Arc<dyn ObjectStore>>,
    ) -> Arc<dyn FileSource> {
        let Some(pool) = &self.pool else {
            return source;
        };
        let Some(parquet) = source.downcast_ref::<ParquetSource>() else {
            return source;
        };
        let factory = match (parquet.parquet_file_reader_factory(), store) {
            (Some(factory), _) => Arc::clone(factory),
            (None, Some(store)) => {
                Arc::new(DefaultParquetFileReaderFactory::new(Arc::clone(store)))
            }
            (None, None) => return source,
        };
        Arc::new(
            parquet
                .clone()
                .with_parquet_file_reader_factory(pooled_reader_factory(factory, Arc::clone(pool))),
        )
    }

    fn build_morselizer(
        &self,
        store: Arc<dyn ObjectStore>,
        config: &FileScanConfig,
        partition: usize,
    ) -> Result<Box<dyn Morselizer>> {
        // Physical filter pushdown can attach predicates after provider.scan.
        // Bind metadata coverage to the final source rather than a stale
        // plan-time predicate. Complete decoded reads keep footer-only coverage.
        let mut inner = Arc::clone(&self.inner);
        if !self.bypass_cache
            && !self.store_authority.starts_with("file:")
            && let Some(cache) = self.metadata_cache.as_ref()
            && let Some(parquet) = inner.downcast_ref::<ParquetSource>()
        {
            let factory =
                crate::parquet_metadata_cache::CachedParquetFileReaderFactory::new_versioned(
                    Arc::clone(cache),
                    Arc::clone(&store),
                    self.store_authority.clone(),
                )
                .with_page_index_prefetch(
                    parquet.filter().is_some()
                        && parquet.table_parquet_options().global.enable_page_index,
                );
            inner = Arc::new(
                parquet
                    .clone()
                    .with_parquet_file_reader_factory(Arc::new(factory)),
            );
        }
        let inner = self.pooled_source(inner, Some(&store));
        let original = inner.create_morselizer(Arc::clone(&store), config, partition)?;
        // Caching a filtered or truncated stream would corrupt physical row
        // positions. Keep the original selective reader unchanged; its decoder
        // read-ahead is still reserved, but nothing is retained.
        if self.bypass_cache
            || self.cache.budget_bytes() == 0
            || self.inner.filter().is_some()
            || config.limit.is_some()
            || !config.table_partition_cols().is_empty()
            || !self.inner.table_schema().virtual_columns().is_empty()
        {
            return Ok(original);
        }
        let schema = Arc::clone(self.inner.table_schema().table_schema());
        let projection: Option<Vec<usize>> = self.inner.projection().map_or_else(
            || Some((0..schema.fields().len()).collect()),
            |projection| {
                projection
                    .iter()
                    .map(|expression| {
                        let column = expression.expr.downcast_ref::<Column>()?;
                        // Renamed/computed projections have different output schemas;
                        // preserve their existing reader rather than cache aliases.
                        (schema.field(column.index()).name() == &expression.alias)
                            .then_some(column.index())
                    })
                    .collect()
            },
        );
        let Some(projection) = projection.filter(|indices| !indices.is_empty()) else {
            return Ok(original);
        };
        Ok(Box::new(CachedMorselizer {
            original,
            scan: Arc::new(CachedScan {
                source: Arc::clone(&self.inner),
                cache: Arc::clone(&self.cache),
                store,
                config: config.clone(),
                partition,
                projection,
                store_authority: self.store_authority.clone(),
                schema_fingerprint: schema_fingerprint(&schema),
                metadata_cache: self.metadata_cache.clone(),
                pool: self.pool.clone(),
            }),
        }))
    }
}

impl FileSource for CachedParquetSource {
    fn create_file_opener(
        &self,
        _store: Arc<dyn ObjectStore>,
        _config: &FileScanConfig,
        _partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        Err(DataFusionError::Internal(
            "CachedParquetSource requires the DataFusion morsel API".into(),
        ))
    }

    fn create_morselizer(
        &self,
        store: Arc<dyn ObjectStore>,
        config: &FileScanConfig,
        partition: usize,
    ) -> Result<Box<dyn Morselizer>> {
        let morselizer = self.build_morselizer(store, config, partition)?;
        Ok(Box::new(RefusalSurfacingMorselizer {
            inner: morselizer,
            _decode: self.pool.as_ref().map(|pool| pool.partition(partition)),
        }))
    }

    fn table_schema(&self) -> &TableSchema {
        self.inner.table_schema()
    }
    fn reorder_files(&self, files: Vec<PartitionedFile>) -> Vec<PartitionedFile> {
        self.inner.reorder_files(files)
    }
    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> {
        self.wrap(self.inner.with_batch_size(batch_size))
    }
    fn filter(&self) -> Option<Arc<dyn PhysicalExpr>> {
        self.inner.filter()
    }
    fn projection(&self) -> Option<&ProjectionExprs> {
        self.inner.projection()
    }
    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        self.inner.metrics()
    }
    fn file_type(&self) -> &str {
        self.inner.file_type()
    }
    fn fmt_extra(&self, display: DisplayFormatType, formatter: &mut fmt::Formatter) -> fmt::Result {
        self.inner.fmt_extra(display, formatter)
    }
    fn supports_repartitioning(&self) -> bool {
        self.inner.supports_repartitioning()
    }
    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
        properties: &EquivalenceProperties,
    ) -> Result<SortOrderPushdownResult<Arc<dyn FileSource>>> {
        // A negotiated Parquet source may reorder or reverse physical rows, so
        // it keeps its existing reader and never populates the normal physical
        // column cache (`bypass_cache`). It stays this adapter so its decoder
        // reads join the partition's reservation, held for the stream's life,
        // and its refusals surface as a root resources-exhausted error.
        let result = self.inner.try_pushdown_sort(order, properties)?;
        let bypass = |inner: Arc<dyn FileSource>| {
            // Selective: the negotiated source accepts every pushdown (TopK's
            // dynamic filter included), as the plain source it replaces did.
            let mut source =
                Self::new(inner, Arc::clone(&self.cache), self.store_authority.clone());
            source.metadata_cache.clone_from(&self.metadata_cache);
            source.pool.clone_from(&self.pool);
            source.bypass_cache = true;
            Arc::new(source) as Arc<dyn FileSource>
        };
        Ok(match result {
            SortOrderPushdownResult::Exact { inner } => SortOrderPushdownResult::Exact {
                inner: bypass(inner),
            },
            SortOrderPushdownResult::Inexact { inner } => SortOrderPushdownResult::Inexact {
                inner: bypass(inner),
            },
            SortOrderPushdownResult::Unsupported => SortOrderPushdownResult::Unsupported,
        })
    }
    fn repartitioned(
        &self,
        target_partitions: usize,
        repartition_file_min_size: usize,
        output_ordering: Option<LexOrdering>,
        config: &FileScanConfig,
    ) -> Result<Option<FileScanConfig>> {
        let eligible = self.cache.budget_bytes() != 0
            && self.inner.filter().is_none()
            && config.limit.is_none()
            && output_ordering.is_none()
            && config.output_ordering.is_empty()
            && !config.preserve_order
            && config.table_partition_cols().is_empty()
            && !config.file_compression_type.is_compressed()
            && config
                .file_groups
                .iter()
                .flat_map(FileGroup::files)
                .all(|file| {
                    file.range.is_none()
                        && file.extensions.is_empty()
                        && file.partition_values.is_empty()
                });
        if !eligible {
            return self.inner.repartitioned(
                target_partitions,
                repartition_file_min_size,
                output_ordering,
                config,
            );
        }
        // Keep files complete so the cache can identify physical row positions.
        // Whole files still scan in parallel, with larger files assigned first
        // to the currently smallest partition to balance total input bytes.
        let mut files: Vec<_> = config
            .file_groups
            .iter()
            .flat_map(|group| group.files().iter().cloned())
            .collect();
        if files.is_empty() || target_partitions == 0 {
            return Ok(None);
        }
        let partitions = target_partitions.min(files.len());
        if partitions == config.file_groups.len() {
            return Ok(None);
        }
        files.sort_by_key(|file| std::cmp::Reverse(file.object_meta.size));
        let mut groups = vec![Vec::new(); partitions];
        let mut loads: std::collections::BinaryHeap<_> = (0..partitions)
            .map(|index| std::cmp::Reverse((0u64, index)))
            .collect();
        for file in files {
            let std::cmp::Reverse((bytes, index)) = loads.pop().ok_or_else(|| {
                DataFusionError::Internal("whole-file scan has no available partition".into())
            })?;
            loads.push(std::cmp::Reverse((
                bytes.saturating_add(file.object_meta.size),
                index,
            )));
            groups[index].push(file);
        }
        let mut result = config.clone();
        result.file_groups = groups.into_iter().map(FileGroup::new).collect();
        Ok(Some(result))
    }
    fn try_pushdown_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn FileSource>>> {
        Ok(self
            .inner
            .try_pushdown_projection(projection)?
            .map(|source| self.wrap(source)))
    }
    fn try_pushdown_filters(
        &self,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn FileSource>>> {
        if self.scan_policy == DecodedScanPolicy::PreferCompletePhysicalColumns {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                vec![PushedDown::No; filters.len()],
            ));
        }
        let mut result = self.inner.try_pushdown_filters(filters, config)?;
        result.updated_node = result.updated_node.map(|source| self.wrap(source));
        Ok(result)
    }

    fn apply_expressions(
        &self,
        apply: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.inner.apply_expressions(apply)
    }
}

#[derive(Debug)]
struct CachedMorselizer {
    original: Box<dyn Morselizer>,
    scan: Arc<CachedScan>,
}

impl Morselizer for CachedMorselizer {
    fn plan_file(&self, file: PartitionedFile) -> Result<Box<dyn MorselPlanner>> {
        if file.range.is_some() || !file.extensions.is_empty() || !file.partition_values.is_empty()
        {
            return self.original.plan_file(file);
        }
        Ok(Box::new(CachedFilePlanner::Unloaded {
            scan: Arc::clone(&self.scan),
            file: Box::new(file),
        }))
    }
}

struct CachedScan {
    source: Arc<dyn FileSource>,
    cache: Arc<DecodedColumnCache>,
    store: Arc<dyn ObjectStore>,
    config: FileScanConfig,
    partition: usize,
    projection: Vec<usize>,
    store_authority: String,
    schema_fingerprint: String,
    metadata_cache: Option<Arc<crate::parquet_metadata_cache::ParquetMetadataCache>>,
    pool: Option<Arc<DecodePool>>,
}

impl fmt::Debug for CachedScan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedScan")
            .field("projection", &self.projection)
            .field("partition", &self.partition)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
enum CachedFilePlanner {
    Unloaded {
        scan: Arc<CachedScan>,
        file: Box<PartitionedFile>,
    },
    Ready(Box<CachedFileView>),
}

impl MorselPlanner for CachedFilePlanner {
    fn plan(self: Box<Self>) -> Result<Option<MorselPlan>> {
        match *self {
            Self::Unloaded { scan, file } => {
                Ok(Some(MorselPlan::new().with_pending_planner(async move {
                    match Arc::clone(&scan).load_file((*file).clone()).await {
                        Ok(Some(view)) => {
                            Ok(Box::new(Self::Ready(Box::new(view))) as Box<dyn MorselPlanner>)
                        }
                        Ok(None) => scan.streaming_file(*file, None).await,
                        Err(error) if is_cache_admission_denied(&error) => {
                            // Admission is optional. Drop the partial fill and
                            // stream the existing physical scan without caching.
                            scan.streaming_file(*file, None).await
                        }
                        Err(error) => Err(error),
                    }
                })))
            }
            Self::Ready(view) => Ok(Some(
                MorselPlan::new().with_morsels(vec![Box::new(CachedBatchesMorsel { view: *view })]),
            )),
        }
    }
}

#[derive(Debug)]
struct CachedFileView {
    scan: Arc<CachedScan>,
    file: PartitionedFile,
    key: String,
    rows: usize,
}

#[derive(Debug)]
struct CachedBatchesMorsel {
    view: CachedFileView,
}

struct CachedStreamState {
    view: CachedFileView,
    next_row: usize,
    raw: Option<BoxStream<'static, Result<RecordBatch>>>,
    raw_skip: usize,
}

impl CachedStreamState {
    async fn next_batch(mut self) -> Result<Option<(RecordBatch, Self)>> {
        if self.next_row == self.view.rows {
            return Ok(None);
        }
        if self.raw.is_none() {
            let schema = self.view.scan.source.table_schema().table_schema();
            if let Some(batch) = self.view.scan.cache.get_cached_batch_range(
                &self.view.key,
                schema,
                &self.view.scan.projection,
                self.next_row,
                8192,
            )? {
                self.next_row += batch.num_rows();
                return Ok(Some((batch, self)));
            }
            // Only already emitted batches are pinned. Evicted future columns
            // resume at the same physical row in a checked immutable file.
            let planner = Arc::clone(&self.view.scan)
                .streaming_file(self.view.file.clone(), Some(&self.view.key))
                .await?;
            self.raw = Some(ordered_morsel_stream(planner));
            self.raw_skip = self.next_row;
        }
        let Some(stream) = self.raw.as_mut() else {
            return Err(DataFusionError::Internal(
                "missing cache continuation stream".into(),
            ));
        };
        while let Some(mut batch) = stream.try_next().await? {
            if self.raw_skip >= batch.num_rows() {
                self.raw_skip -= batch.num_rows();
                continue;
            }
            if self.raw_skip != 0 {
                batch = batch.slice(self.raw_skip, batch.num_rows() - self.raw_skip);
                self.raw_skip = 0;
            }
            if batch.num_rows() > self.view.rows - self.next_row {
                return Err(DataFusionError::Execution(
                    "physical file grew during cached scan continuation".into(),
                ));
            }
            self.next_row += batch.num_rows();
            return Ok(Some((batch, self)));
        }
        Err(DataFusionError::Execution(
            "physical file ended early during cached scan continuation".into(),
        ))
    }
}

impl Morsel for CachedBatchesMorsel {
    fn into_stream(self: Box<Self>) -> BoxStream<'static, Result<RecordBatch>> {
        futures::stream::try_unfold(
            CachedStreamState {
                view: self.view,
                next_row: 0,
                raw: None,
                raw_skip: 0,
            },
            CachedStreamState::next_batch,
        )
        .boxed()
    }
}

impl CachedScan {
    async fn load_file(
        self: Arc<Self>,
        mut file: PartitionedFile,
    ) -> Result<Option<CachedFileView>> {
        let schema = Arc::clone(self.source.table_schema().table_schema());
        let (key, location) = self.file_identity(&mut file).await?;
        let rows = if let Some(rows) = self.cache.cached_row_count(&key, &self.projection)? {
            rows
        } else {
            let scan = Arc::clone(&self);
            let raw_file = file.clone();
            let (estimates, row_group_bytes) = self.decoded_estimates(&file).await?;
            let batches = self
                .cache
                .get_or_load_at(
                    &location,
                    &key,
                    schema,
                    &self.projection,
                    crate::column_cache::FillSizes {
                        estimated_bytes: &estimates,
                        row_group_bytes: &row_group_bytes,
                    },
                    |missing| scan.load_missing(raw_file, key.clone(), missing),
                )
                .await?;
            let rows = batches.iter().map(RecordBatch::num_rows).sum();
            // The execution stream holds only the file identity and row count.
            // Future chunks remain cache-owned, never pinned by this Vec.
            drop(batches);
            rows
        };
        if !self.cache.contains_columns(&key, &self.projection) {
            return Ok(None);
        }
        Ok(Some(CachedFileView {
            scan: self,
            file,
            key,
            rows,
        }))
    }

    async fn file_identity(&self, file: &mut PartitionedFile) -> Result<(String, String)> {
        let (key, location) = if self.store_authority.starts_with("file:") {
            let path = std::path::PathBuf::from(format!("/{}", file.object_meta.location));
            let metadata = tokio::fs::metadata(&path).await?;
            file.object_meta.size = metadata.len();
            // Canonicalization prevents aliases from retaining duplicate data;
            // the canonical path is also the invalidation identity because the
            // committed file is immutable and never replaced in place.
            let canonical = tokio::fs::canonicalize(&path).await?;
            (
                format!(
                    "local|{}|{}|{:?}",
                    canonical.display(),
                    metadata.len(),
                    metadata.modified()?
                ),
                canonical.to_string_lossy().into_owned(),
            )
        } else {
            // Catalog metadata lacks ETags and can retain an outdated size.
            let meta = self.store.head(&file.object_meta.location).await?;
            let key = format!(
                "{}|{}|{}|{}|{:?}|{:?}",
                self.store_authority,
                meta.location,
                meta.size,
                meta.last_modified,
                meta.e_tag,
                meta.version
            );
            let location = format!(
                "{}/{}",
                self.store_authority.trim_end_matches('/'),
                meta.location
            );
            file.object_meta = meta;
            (key, location)
        };
        Ok((
            format!("{key}|schema:{}", self.schema_fingerprint),
            location,
        ))
    }

    /// Expected decoded size in bytes of each projected column, from the file's
    /// own Parquet metadata, so that cache admission knows the size of a fill
    /// before decoding it. The footer comes from the scan's own reader factory
    /// (the metadata cache or a preloaded footer), so this adds no read there.
    ///
    /// Booleans and fixed-width columns are exact (plus validity). Variable
    /// width columns use the uncompressed column-chunk bytes (value plus a
    /// 4-byte length per row, which matches the Arrow data plus offsets); a
    /// dictionary-encoded chunk is sized from its row count and the mean length
    /// of its minimum and maximum, because its pages hold only the dictionary
    /// and indices. Chunks without statistics, mixed encodings and nested types
    /// remain approximate. A decoded size measured by the cache replaces the
    /// estimate for that column.
    async fn decoded_estimates(
        &self,
        file: &PartitionedFile,
    ) -> Result<(
        std::collections::HashMap<usize, usize>,
        std::collections::HashMap<usize, Vec<usize>>,
    )> {
        let parquet = self.source.downcast_ref::<ParquetSource>().ok_or_else(|| {
            DataFusionError::Execution("decoded cache requires a Parquet source".into())
        })?;
        let factory = self.reader_factory(parquet, file);
        let mut reader = factory.create_reader(
            self.partition,
            file.clone(),
            None,
            &ExecutionPlanMetricsSet::new(),
        )?;
        let metadata = reader
            .get_metadata(None)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let descriptor = metadata.file_metadata().schema_descr();
        let schema = self.source.table_schema().table_schema();
        let mut rows = 0usize;
        for group in metadata.row_groups() {
            rows += to_usize(group.num_rows())?;
        }
        let mut estimates = std::collections::HashMap::new();
        let mut row_group_bytes = std::collections::HashMap::new();
        for &index in &self.projection {
            let field = schema.field(index);
            let root = descriptor
                .root_schema()
                .get_fields()
                .iter()
                .position(|root| root.name() == field.name())
                .ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "column {} is not in the Parquet file schema",
                        field.name()
                    ))
                })?;
            row_group_bytes.insert(index, column_row_group_bytes(&metadata, descriptor, root)?);
            let mut chunk_bytes = 0usize;
            for group in metadata.row_groups() {
                let group_rows = to_usize(group.num_rows())?;
                for (leaf, column) in group.columns().iter().enumerate() {
                    if descriptor.get_column_root_idx(leaf) == root {
                        chunk_bytes += chunk_decoded_bytes(column, group_rows)?;
                    }
                }
            }
            estimates.insert(
                index,
                decoded_estimate(field.data_type(), rows, chunk_bytes),
            );
        }
        Ok((estimates, row_group_bytes))
    }

    /// The reader factory for `file`. A remote object with a metadata cache
    /// gets the cache-backed factory bound to the identity `file_identity` has
    /// just verified, so reading its footer repeats no HEAD; anything else
    /// uses the source's own factory (an Iceberg preloaded footer, or the
    /// local metadata cache), and a plain reader only when it has none. The
    /// returned factory reserves every byte range it reads from the pool.
    fn reader_factory(
        &self,
        parquet: &ParquetSource,
        file: &PartitionedFile,
    ) -> Arc<dyn datafusion::datasource::physical_plan::ParquetFileReaderFactory> {
        let factory: Arc<dyn datafusion::datasource::physical_plan::ParquetFileReaderFactory> =
            if !self.store_authority.starts_with("file:")
                && let Some(cache) = self.metadata_cache.as_ref()
            {
                Arc::new(
                    crate::parquet_metadata_cache::CachedParquetFileReaderFactory::new_versioned(
                        Arc::clone(cache),
                        Arc::clone(&self.store),
                        self.store_authority.clone(),
                    )
                    .with_verified_metadata(file.object_meta.clone()),
                )
            } else {
                parquet.parquet_file_reader_factory().map_or_else(
                    || {
                        Arc::new(DefaultParquetFileReaderFactory::new(Arc::clone(
                            &self.store,
                        )))
                    },
                    Arc::clone,
                )
            };
        let Some(pool) = &self.pool else {
            return factory;
        };
        pooled_reader_factory(factory, Arc::clone(pool))
    }

    fn raw_source(&self, missing: &[usize], file: &PartitionedFile) -> Result<Arc<dyn FileSource>> {
        let position_by_index: std::collections::HashMap<_, _> = self
            .projection
            .iter()
            .enumerate()
            .map(|(position, &index)| (index, position))
            .collect();
        let positions: Vec<_> = missing
            .iter()
            .map(|index| {
                position_by_index.get(index).copied().ok_or_else(|| {
                    DataFusionError::Internal("missing column absent from cache projection".into())
                })
            })
            .collect::<Result<_>>()?;
        // ParquetSource composes projections against its current output.
        let output_schema = self.config.projected_schema()?;
        let narrowed = ProjectionExprs::from_indices(&positions, &output_schema);
        let raw_source = self
            .source
            .try_pushdown_projection(&narrowed)?
            .ok_or_else(|| {
                DataFusionError::Execution("Parquet reader rejected cache projection".into())
            })?;
        let Some(parquet) = raw_source.downcast_ref::<ParquetSource>() else {
            return Ok(raw_source);
        };
        // Never pair new object identity with URL-only cached footer offsets.
        let factory = self.reader_factory(parquet, file);
        Ok(Arc::new(
            parquet.clone().with_parquet_file_reader_factory(factory),
        ))
    }

    async fn streaming_file(
        self: Arc<Self>,
        mut file: PartitionedFile,
        expected_key: Option<&str>,
    ) -> Result<Box<dyn MorselPlanner>> {
        // Refresh metadata/factory together for a remote object rewritten at
        // the same URL, including when its complete decoded file is too large.
        let (key, _) = self.file_identity(&mut file).await?;
        if expected_key.is_some_and(|expected| expected != key) {
            return Err(DataFusionError::Execution(
                "immutable physical file changed during cached scan continuation".into(),
            ));
        }
        let source = self.raw_source(&self.projection, &file)?;
        let mut config = self.config.clone();
        config.file_source = Arc::clone(&source);
        config.preserve_order = true;
        source
            .create_morselizer(Arc::clone(&self.store), &config, self.partition)?
            .plan_file(file)
    }

    async fn load_missing(
        self: Arc<Self>,
        file: PartitionedFile,
        key: String,
        missing: Vec<usize>,
    ) -> Result<Vec<RecordBatch>> {
        let raw_source = self.raw_source(&missing, &file)?;
        let mut raw_config = self.config.clone();
        raw_config.file_source = Arc::clone(&raw_source);
        raw_config.limit = None;
        // Separate fills must share physical row order.
        raw_config.preserve_order = true;
        let morselizer =
            raw_source.create_morselizer(Arc::clone(&self.store), &raw_config, self.partition)?;
        // The rest of a refused decode is worth running only to learn sizes
        // that no earlier decode has measured.
        let collector = FillCollector::new(
            &self.cache,
            &key,
            &missing,
            missing
                .iter()
                .any(|&index| !self.cache.is_measured(&key, index)),
        );
        collect_ordered_morsels(morselizer.plan_file(file)?, Some(collector)).await
    }
}

/// Bytes of a 32-bit offset (or Parquet length prefix) per variable-width value.
const OFFSET_BYTES: usize = 4;
/// Bytes of one `Utf8View`/`BinaryView` view.
const VIEW_BYTES: usize = 16;

fn to_usize(value: i64) -> Result<usize> {
    usize::try_from(value).map_err(|error| DataFusionError::External(Box::new(error)))
}

/// Encoded bytes of one top-level column in each row group: what the push
/// decoder requests for it when it reads that row group.
fn column_row_group_bytes(
    metadata: &parquet::file::metadata::ParquetMetaData,
    descriptor: &parquet::schema::types::SchemaDescriptor,
    root: usize,
) -> Result<Vec<usize>> {
    metadata
        .row_groups()
        .iter()
        .map(|group| {
            group
                .columns()
                .iter()
                .enumerate()
                .filter(|(leaf, _)| descriptor.get_column_root_idx(*leaf) == root)
                .try_fold(0usize, |sum, (_, column)| {
                    let (_, length) = column.byte_range();
                    let length = usize::try_from(length)
                        .map_err(|error| DataFusionError::External(Box::new(error)))?;
                    Ok(sum.saturating_add(length))
                })
        })
        .collect()
}

/// Bytes one column chunk is expected to take once decoded, for a variable-width
/// column: its uncompressed bytes, or for a dictionary-encoded chunk with
/// statistics at least `rows * (4 + mean of the min and max length)`.
fn chunk_decoded_bytes(
    column: &parquet::file::metadata::ColumnChunkMetaData,
    rows: usize,
) -> Result<usize> {
    use parquet::basic::Encoding;

    let uncompressed = to_usize(column.uncompressed_size())?;
    let dictionary = column.encodings().any(|encoding| {
        matches!(
            encoding,
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
        )
    });
    let lengths = column
        .statistics()
        .and_then(|stats| Some((stats.min_bytes_opt()?.len(), stats.max_bytes_opt()?.len())));
    Ok(match lengths {
        Some((min, max)) if dictionary => {
            uncompressed.max(rows.saturating_mul(OFFSET_BYTES + (min + max).div_ceil(2)))
        }
        _ => uncompressed,
    })
}

/// Expected decoded Arrow size of a column of `rows` rows whose chunks sum to
/// `chunk_bytes` (see `chunk_decoded_bytes`), including the validity bitmap.
fn decoded_estimate(
    data_type: &datafusion::arrow::datatypes::DataType,
    rows: usize,
    chunk_bytes: usize,
) -> usize {
    use datafusion::arrow::datatypes::DataType;

    let values = match data_type {
        DataType::Boolean => rows.div_ceil(8),
        DataType::Utf8 | DataType::Binary => chunk_bytes.max(rows.saturating_mul(OFFSET_BYTES)),
        DataType::LargeUtf8 | DataType::LargeBinary => {
            chunk_bytes.max(rows.saturating_mul(OFFSET_BYTES)) + rows.saturating_mul(OFFSET_BYTES)
        }
        // 16-byte views plus the string bytes (chunk bytes less the lengths).
        DataType::Utf8View | DataType::BinaryView => {
            rows.saturating_mul(VIEW_BYTES)
                + chunk_bytes.saturating_sub(rows.saturating_mul(OFFSET_BYTES))
        }
        other => other.primitive_width().map_or_else(
            || chunk_bytes.max(rows.saturating_mul(OFFSET_BYTES)),
            |width| rows.saturating_mul(width),
        ),
    };
    values + rows.div_ceil(8)
}

enum StreamWork {
    Ready(Box<dyn MorselPlanner>),
    Pending(PendingMorselPlanner),
    Stream(BoxStream<'static, Result<RecordBatch>>),
}

fn ordered_morsel_stream(
    planner: Box<dyn MorselPlanner>,
) -> BoxStream<'static, Result<RecordBatch>> {
    futures::stream::try_unfold(vec![StreamWork::Ready(planner)], |mut work| async move {
        while let Some(next) = work.pop() {
            let planner = match next {
                StreamWork::Ready(planner) => planner,
                StreamWork::Pending(pending) => pending.await?,
                StreamWork::Stream(mut stream) => {
                    if let Some(batch) = stream.try_next().await? {
                        work.push(StreamWork::Stream(stream));
                        return Ok(Some((batch, work)));
                    }
                    continue;
                }
            };
            let Some(mut plan) = planner.plan()? else {
                continue;
            };
            if let Some(pending) = plan.take_pending_planner() {
                work.push(StreamWork::Pending(pending));
            }
            work.extend(
                plan.take_ready_planners()
                    .into_iter()
                    .rev()
                    .map(StreamWork::Ready),
            );
            work.extend(
                plan.take_morsels()
                    .into_iter()
                    .rev()
                    .map(|morsel| StreamWork::Stream(morsel.into_stream())),
            );
        }
        Ok(None)
    })
    .boxed()
}

enum OrderedWork {
    Ready(Box<dyn MorselPlanner>),
    Pending(PendingMorselPlanner),
}

/// Collects the batches of one cache fill and claims them for the pool.
///
/// When the pool refuses a batch the fill cannot be kept. If the fill's sizes
/// were only estimated (`keep_measuring`) the decode still runs to its end,
/// retaining nothing, so every column's real decoded size is recorded and the
/// next admission need not guess it. If every size was already measured there
/// is nothing to learn and the first refusal ends the decode.
struct FillCollector<'a> {
    cache: &'a DecodedColumnCache,
    file_key: &'a str,
    missing: &'a [usize],
    keep_measuring: bool,
    batches: Vec<RecordBatch>,
    refused: Option<DataFusionError>,
    rows: usize,
    column_bytes: Vec<usize>,
}

impl<'a> FillCollector<'a> {
    fn new(
        cache: &'a DecodedColumnCache,
        file_key: &'a str,
        missing: &'a [usize],
        keep_measuring: bool,
    ) -> Self {
        Self {
            cache,
            file_key,
            missing,
            keep_measuring,
            batches: Vec::new(),
            refused: None,
            rows: 0,
            column_bytes: vec![0; missing.len()],
        }
    }

    /// Take one decoded batch. An error ends the decode.
    fn push(&mut self, batch: RecordBatch) -> Result<()> {
        self.rows += batch.num_rows();
        for (size, column) in self.column_bytes.iter_mut().zip(batch.columns()) {
            *size += column.get_array_memory_size();
        }
        if self.refused.is_some() {
            return Ok(());
        }
        match self.cache.claim_fill_batch(self.file_key, batch) {
            Ok(batch) => self.batches.push(batch),
            Err(error) if is_cache_admission_denied(&error) && self.keep_measuring => {
                // Release the charge first: for an instant the pool then looks
                // fuller than it is, which can only under-admit.
                self.cache.forget_charge(self.file_key);
                self.batches.clear();
                self.refused = Some(error);
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }

    /// The claimed batches, or the refusal after recording what was measured.
    fn finish(self) -> Result<Vec<RecordBatch>> {
        if let Some(error) = self.refused {
            let measured: Vec<_> = self
                .missing
                .iter()
                .copied()
                .zip(self.column_bytes)
                .collect();
            self.cache
                .record_decode_sizes(self.file_key, self.rows, &measured)?;
            return Err(error);
        }
        Ok(self.batches)
    }
}

/// Drive the raw reader in its documented logical order: emitted morsels,
/// then ready child planners, then its pending continuation. This collector is
/// exclusively for complete physical column fills, never predicate scans.
async fn collect_ordered_morsels(
    planner: Box<dyn MorselPlanner>,
    mut fill: Option<FillCollector<'_>>,
) -> Result<Vec<RecordBatch>> {
    let mut work = vec![OrderedWork::Ready(planner)];
    let mut collected = Vec::new();
    while let Some(next) = work.pop() {
        let planner = match next {
            OrderedWork::Ready(planner) => planner,
            OrderedWork::Pending(pending) => pending.await?,
        };
        let Some(mut plan) = planner.plan()? else {
            continue;
        };
        if let Some(pending) = plan.take_pending_planner() {
            work.push(OrderedWork::Pending(pending));
        }
        work.extend(
            plan.take_ready_planners()
                .into_iter()
                .rev()
                .map(OrderedWork::Ready),
        );
        for morsel in plan.take_morsels() {
            let mut stream = morsel.into_stream();
            while let Some(batch) = stream.try_next().await? {
                match fill.as_mut() {
                    Some(fill) => fill.push(batch)?,
                    None => collected.push(batch),
                }
            }
        }
    }
    fill.map_or_else(|| Ok(collected), FillCollector::finish)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::execution::object_store::ObjectStoreUrl;

    fn int_batch(rows: usize) -> RecordBatch {
        use datafusion::arrow::array::Int64Array;
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from_iter_values(
                (0..rows).map(|row| i64::try_from(row).unwrap()),
            ))],
        )
        .unwrap()
    }

    #[test]
    fn a_refused_fill_releases_what_it_charged_to_the_pool() {
        use crate::cache_memory_pool::SharedCacheMemoryPool;
        use std::collections::HashMap;
        use std::num::NonZeroUsize;

        // The pool takes one 100-row batch (about 800 bytes) but not two.
        let pool = Arc::new(SharedCacheMemoryPool::new(1000));
        let cache = DecodedColumnCache::with_memory_pool(1 << 20, pool, NonZeroUsize::MIN);
        let _grant = cache
            .admit("fill", &[0], &HashMap::from([(0, 800)]), 0)
            .unwrap();
        let mut collector = FillCollector::new(&cache, "fill", &[0], true);
        collector.push(int_batch(100)).unwrap();
        assert!(
            cache.fill_charge("fill").unwrap() >= 800,
            "the claimed batch is charged to the fill"
        );
        collector.push(int_batch(100)).unwrap();
        assert_eq!(
            cache.fill_charge("fill"),
            Some(0),
            "once the pool refuses, the fill has nothing charged"
        );
        assert!(collector.finish().is_err());
    }

    #[test]
    fn refused_fill_with_measured_sizes_stops_at_the_first_refusal() {
        use crate::cache_memory_pool::SharedCacheMemoryPool;
        use std::num::NonZeroUsize;

        let pool = Arc::new(SharedCacheMemoryPool::new(16));
        let cache = DecodedColumnCache::with_memory_pool(1 << 20, pool, NonZeroUsize::MIN);
        // Every size was measured by an earlier decode: nothing left to learn.
        let mut measured = FillCollector::new(&cache, "measured", &[0], false);
        let error = measured.push(int_batch(100)).unwrap_err();
        assert!(is_cache_admission_denied(&error));
        assert!(!cache.is_measured("measured", 0));

        // A size that was only estimated is learned by decoding on to the end.
        let mut estimated = FillCollector::new(&cache, "estimated", &[0], true);
        estimated.push(int_batch(100)).unwrap();
        estimated.push(int_batch(50)).unwrap();
        let error = estimated.finish().unwrap_err();
        assert!(is_cache_admission_denied(&error));
        assert!(cache.is_measured("estimated", 0));
        assert_eq!(cache.stats().decoded_rows, 150);
    }

    #[test]
    fn footer_estimates_track_the_decoded_size_of_booleans_and_dictionary_strings() {
        use datafusion::arrow::array::{BooleanArray, Int64Array, StringArray};
        use parquet::arrow::ArrowWriter;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        const ROWS: usize = 20_000;
        let schema = Arc::new(Schema::new(vec![
            Field::new("flag", DataType::Boolean, false),
            Field::new("n", DataType::Int64, false),
            Field::new("label", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(BooleanArray::from_iter(
                    (0..ROWS).map(|row| Some(row % 3 == 0)),
                )),
                Arc::new(Int64Array::from_iter_values(
                    (0..ROWS).map(|row| i64::try_from(row).unwrap()),
                )),
                Arc::new(StringArray::from_iter_values(
                    (0..ROWS).map(|row| format!("{:0>40}", row % 5)),
                )),
            ],
        )
        .unwrap();
        let mut file = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut file, Arc::clone(&schema), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let bytes = bytes::Bytes::from(file);

        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        let metadata = Arc::clone(reader.metadata());
        let mut decoded = [0usize; 3];
        for batch in reader.build().unwrap() {
            for (size, column) in decoded.iter_mut().zip(batch.unwrap().columns()) {
                *size += column.get_array_memory_size();
            }
        }
        for (index, field) in schema.fields().iter().enumerate() {
            let mut chunk_bytes = 0;
            for group in metadata.row_groups() {
                chunk_bytes += chunk_decoded_bytes(
                    group.column(index),
                    usize::try_from(group.num_rows()).unwrap(),
                )
                .unwrap();
            }
            let estimate = decoded_estimate(field.data_type(), ROWS, chunk_bytes);
            let actual = decoded[index];
            // Within a factor of two either way, never the 32x of a 4-byte-per-row boolean.
            assert!(
                estimate * 2 >= actual && estimate <= actual * 2,
                "{}: estimated {estimate}, decoded {actual}",
                field.name()
            );
        }
        assert_eq!(
            decoded_estimate(&DataType::Boolean, 1000, 123),
            2 * 125,
            "a boolean is one bit per row plus one bit of validity"
        );
    }

    #[test]
    fn read_ahead_is_the_largest_row_group_of_the_columns_a_fill_loads() {
        use crate::column_cache::FillSizes;
        use datafusion::arrow::array::{Int64Array, StringArray};
        use parquet::arrow::ArrowWriter;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use parquet::file::properties::WriterProperties;
        use std::collections::HashMap;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values((0..3000).map(i64::from))),
                Arc::new(StringArray::from_iter_values(
                    (0..3000).map(|row| format!("label-{row:0>20}")),
                )),
            ],
        )
        .unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(1000))
            .build();
        let mut file = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut file, Arc::clone(&schema), Some(properties)).unwrap();
        for offset in [0, 1000, 2000] {
            writer.write(&batch.slice(offset, 1000)).unwrap();
        }
        writer.close().unwrap();

        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(file)).unwrap();
        let metadata = Arc::clone(reader.metadata());
        let descriptor = metadata.file_metadata().schema_descr();
        assert_eq!(metadata.num_row_groups(), 3);
        let row_group_bytes: HashMap<usize, Vec<usize>> = (0..2)
            .map(|column| {
                (
                    column,
                    column_row_group_bytes(&metadata, descriptor, column).unwrap(),
                )
            })
            .collect();
        let estimates = HashMap::new();
        let sizes = FillSizes {
            estimated_bytes: &estimates,
            row_group_bytes: &row_group_bytes,
        };
        let read_ahead = |missing: &[usize]| sizes.read_ahead(missing);

        assert_eq!(
            read_ahead(&[]),
            0,
            "a fill that loads no column reads nothing"
        );
        let id_bytes = read_ahead(&[0]);
        let label_bytes = read_ahead(&[1]);
        assert!(
            id_bytes >= 1000 * std::mem::size_of::<i64>(),
            "one fixed-width column chunk per row group"
        );
        assert!(label_bytes > id_bytes, "the string chunk is larger");
        assert_eq!(
            read_ahead(&[0, 1]),
            row_group_bytes[&0]
                .iter()
                .zip(&row_group_bytes[&1])
                .map(|(a, b)| a + b)
                .max()
                .unwrap(),
            "the read-ahead is the sum of the loaded columns in the largest row group"
        );
        let whole_file: usize = metadata
            .row_groups()
            .iter()
            .flat_map(|group| group.columns())
            .map(|column| usize::try_from(column.byte_range().1).unwrap())
            .sum();
        assert!(
            read_ahead(&[0, 1]) < whole_file,
            "the read-ahead is one row group, not the whole file"
        );
        // A partial fill (only `id` missing) is not charged for `label`.
        assert_eq!(read_ahead(&[0]), id_bytes);
        assert!(read_ahead(&[0]) < read_ahead(&[0, 1]));
    }

    /// A Parquet file of `groups` row groups of `rows_per_group` rows each, with
    /// an `id` and a `label` column, uncompressed like a sealed segment.
    struct DecodeFixture {
        _directory: tempfile::TempDir,
        path: String,
        size: u64,
        /// Encoded bytes of the largest row group's projected chunks.
        largest_row_group: usize,
    }

    fn decode_fixture(groups: usize, rows_per_group: usize) -> DecodeFixture {
        use datafusion::arrow::array::{Int64Array, StringArray};
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("scan.parquet");
        let file_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, false),
        ]));
        let rows = groups * rows_per_group;
        let batch = RecordBatch::try_new(
            Arc::clone(&file_schema),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    (0..rows).map(|row| i64::try_from(rows - row).unwrap()),
                )),
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|row| format!("label-{:0>40}", rows - row)),
                )),
            ],
        )
        .unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(rows_per_group))
            .build();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            file_schema,
            Some(properties),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        let metadata = writer.close().unwrap();
        let largest_row_group = metadata
            .row_groups()
            .iter()
            .map(|group| {
                group
                    .columns()
                    .iter()
                    .map(|column| usize::try_from(column.byte_range().1).unwrap())
                    .sum::<usize>()
            })
            .max()
            .unwrap();
        let size = std::fs::metadata(&path).unwrap().len();
        DecodeFixture {
            path: path.to_str().unwrap().to_owned(),
            _directory: directory,
            size,
            largest_row_group,
        }
    }

    fn table_schema(label: DataType) -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", label, false),
        ]))
    }

    /// A scan of the fixture whose decoder reserves from `pool`, run in a
    /// session whose runtime pool is the same `pool`. The decoded-column cache
    /// has retention disabled and no pool of its own: decode accounting must not
    /// depend on it.
    fn pooled_scan(
        fixture: &DecodeFixture,
        pool: &Arc<crate::cache_memory_pool::SharedCacheMemoryPool>,
        label: DataType,
    ) -> (
        Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        datafusion::prelude::SessionContext,
    ) {
        pooled_scan_of(&[&[fixture]], pool, label, None)
    }

    /// As `pooled_scan`, over one file group (partition) per entry of `groups`,
    /// optionally with a predicate pushed into the Parquet decoder.
    fn pooled_scan_of(
        groups: &[&[&DecodeFixture]],
        pool: &Arc<crate::cache_memory_pool::SharedCacheMemoryPool>,
        label: DataType,
        predicate: Option<Arc<dyn PhysicalExpr>>,
    ) -> (
        Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        datafusion::prelude::SessionContext,
    ) {
        use datafusion::datasource::source::DataSourceExec;

        let pool_trait: Arc<dyn MemoryPool> = Arc::clone(pool) as Arc<dyn MemoryPool>;
        let mut parquet = ParquetSource::new(table_schema(label));
        if let Some(predicate) = predicate {
            parquet = parquet
                .with_predicate(predicate)
                .with_pushdown_filters(true)
                // Whole column chunks, not the pages a row selection keeps.
                .with_enable_page_index(false);
        }
        let source = CachedParquetSource::new(
            Arc::new(parquet),
            Arc::new(DecodedColumnCache::new(0)),
            "file://".into(),
        )
        .with_memory_pool(Arc::clone(&pool_trait));
        let mut config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source));
        for group in groups {
            config = config.with_file_group(FileGroup::new(
                group
                    .iter()
                    .map(|fixture| PartitionedFile::new(fixture.path.clone(), fixture.size))
                    .collect(),
            ));
        }
        let runtime = datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
            .with_memory_pool(pool_trait)
            .build_arc()
            .unwrap();
        let mut session = datafusion::prelude::SessionConfig::new().with_batch_size(512);
        // The default 10 MiB merge reservation is larger than these small pools.
        session.options_mut().execution.sort_spill_reservation_bytes = 4096;
        let context = datafusion::prelude::SessionContext::new_with_config_rt(session, runtime);
        (DataSourceExec::from_data_source(config.build()), context)
    }

    #[tokio::test]
    async fn a_filtered_scan_holds_the_predicate_fetch_and_the_data_fetch_together() {
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{binary, col, lit};

        let fixture = decode_fixture(1, 4000);
        let pool = Arc::new(crate::cache_memory_pool::SharedCacheMemoryPool::new(
            64 << 20,
        ));
        let schema = table_schema(DataType::Utf8);
        // `id` counts down from 4000, so this keeps the first hundred rows and
        // the decoder fetches `id` first, then `label` for the same row group.
        let predicate = binary(
            col("id", &schema).unwrap(),
            Operator::Gt,
            lit(3900i64),
            &schema,
        )
        .unwrap();
        let (scan, context) =
            pooled_scan_of(&[&[&fixture]], &pool, DataType::Utf8, Some(predicate));
        let mut stream = scan.execute(0, context.task_ctx()).unwrap();
        let mut rows = 0;
        while let Some(batch) = stream.try_next().await.unwrap() {
            rows += batch.num_rows();
        }
        assert_eq!(rows, 100);
        assert!(
            pool.peak_reserved_bytes() >= fixture.largest_row_group,
            "the predicate column's chunk is still held when the rest of the row group is fetched: peak {} < predicate + data {}",
            pool.peak_reserved_bytes(),
            fixture.largest_row_group
        );
        drop(stream);
        assert_eq!(pool.reserved(), 0);
    }

    /// Records what the pool holds each time a reader is created.
    #[derive(Debug)]
    struct ReservedAtCreation {
        inner: Arc<dyn ParquetFileReaderFactory>,
        pool: Arc<crate::cache_memory_pool::SharedCacheMemoryPool>,
        seen: Arc<std::sync::Mutex<Vec<usize>>>,
    }

    impl ParquetFileReaderFactory for ReservedAtCreation {
        fn create_reader(
            &self,
            partition_index: usize,
            partitioned_file: PartitionedFile,
            metadata_size_hint: Option<usize>,
            metrics: &ExecutionPlanMetricsSet,
        ) -> Result<Box<dyn AsyncFileReader + Send>> {
            self.seen.lock().unwrap().push(self.pool.reserved());
            self.inner.create_reader(
                partition_index,
                partitioned_file,
                metadata_size_hint,
                metrics,
            )
        }
    }

    /// Reads nothing but answers every fetch with zeroed bytes of the right size.
    struct ZeroReader;

    impl AsyncFileReader for ZeroReader {
        fn get_bytes(
            &mut self,
            range: Range<u64>,
        ) -> BoxFuture<'_, std::result::Result<Bytes, ParquetError>> {
            let length = usize::try_from(range.end - range.start).unwrap();
            futures::future::ready(Ok(Bytes::from(vec![0u8; length]))).boxed()
        }

        fn get_metadata<'a>(
            &'a mut self,
            _options: Option<&'a ArrowReaderOptions>,
        ) -> BoxFuture<
            'a,
            std::result::Result<Arc<parquet::file::metadata::ParquetMetaData>, ParquetError>,
        > {
            futures::future::ready(Err(ParquetError::General("no footer".into()))).boxed()
        }
    }

    /// A filtered scan fetches a row group's predicate columns first and the
    /// rest later, and the next row group's predicate columns begin smaller than
    /// what the last row group held. The reservation only grows to its
    /// high-water mark: a smaller fetch must not give room back to a spilling
    /// operator in another partition, which the regrow could then not take.
    #[tokio::test]
    async fn a_reservation_grows_to_its_high_water_mark_and_is_released_once_at_the_end() {
        let pool = Arc::new(crate::cache_memory_pool::SharedCacheMemoryPool::new(
            1 << 20,
        ));
        let pool_trait: Arc<dyn MemoryPool> = Arc::clone(&pool) as Arc<dyn MemoryPool>;
        let partition = Arc::new(PartitionDecode::new(&pool_trait));
        partition.set_row_groups("file", vec![0..1000, 1000..2000, 2000..3000]);
        let mut reader = PooledParquetFileReader::new(
            Box::new(ZeroReader),
            Arc::clone(&partition),
            "file".to_owned(),
        );
        // Row group 0: predicate column, then the rest.
        reader.get_byte_ranges(vec![0..100]).await.unwrap();
        assert_eq!(pool.reserved(), 100);
        reader.get_byte_ranges(vec![100..900]).await.unwrap();
        assert_eq!(pool.reserved(), 900, "the same row group adds up");
        // Row group 1 starts with a small predicate fetch: nothing is given back.
        reader.get_byte_ranges(vec![1000..1100]).await.unwrap();
        assert_eq!(pool.reserved(), 900, "a new row group does not shrink it");
        reader.get_byte_ranges(vec![1100..2000]).await.unwrap();
        assert_eq!(
            pool.reserved(),
            1000,
            "it grows past the old high-water mark"
        );
        drop(reader);
        assert_eq!(
            pool.reserved(),
            1000,
            "the room stays until the stream ends"
        );
        drop(partition);
        assert_eq!(pool.reserved(), 0, "released once, at the end");
    }

    /// Two readers of one partition (consecutive files, or an Iceberg data file
    /// and its delete files) share one reservation.
    #[tokio::test]
    async fn readers_of_one_partition_share_its_reservation() {
        let pool = Arc::new(crate::cache_memory_pool::SharedCacheMemoryPool::new(
            1 << 20,
        ));
        let pool_trait: Arc<dyn MemoryPool> = Arc::clone(&pool) as Arc<dyn MemoryPool>;
        let partition = Arc::new(PartitionDecode::new(&pool_trait));
        let mut first = PooledParquetFileReader::new(
            Box::new(ZeroReader),
            Arc::clone(&partition),
            String::new(),
        );
        first.get_byte_ranges(vec![0..400]).await.unwrap();
        drop(first);
        assert_eq!(pool.reserved(), 400, "kept across the file boundary");
        let mut second = PooledParquetFileReader::new(
            Box::new(ZeroReader),
            Arc::clone(&partition),
            String::new(),
        );
        second.get_byte_ranges(vec![0..300]).await.unwrap();
        assert_eq!(pool.reserved(), 400, "the next file reuses it, not 700");
        second.get_byte_ranges(vec![0..500]).await.unwrap();
        assert_eq!(pool.reserved(), 500);
    }

    /// Readers of different files open at once in one partition (an Iceberg scan
    /// opens several) each map a fetch to their own file's row groups.
    #[tokio::test]
    async fn concurrent_readers_map_fetches_to_their_own_files_row_groups() {
        let pool = Arc::new(crate::cache_memory_pool::SharedCacheMemoryPool::new(
            1 << 20,
        ));
        let pool_trait: Arc<dyn MemoryPool> = Arc::clone(&pool) as Arc<dyn MemoryPool>;
        let partition = Arc::new(PartitionDecode::new(&pool_trait));
        partition.set_row_groups("a", vec![0..1000, 1000..2000]);
        partition.set_row_groups("b", vec![0..200, 200..1000]);
        let mut a = PooledParquetFileReader::new(
            Box::new(ZeroReader),
            Arc::clone(&partition),
            "a".to_owned(),
        );
        let mut b = PooledParquetFileReader::new(
            Box::new(ZeroReader),
            Arc::clone(&partition),
            "b".to_owned(),
        );
        a.get_byte_ranges(vec![0..100]).await.unwrap();
        b.get_byte_ranges(vec![0..100]).await.unwrap();
        // Offset 250 is row group 0 of file a, but row group 1 of file b.
        a.get_byte_ranges(vec![250..900]).await.unwrap();
        assert_eq!(
            pool.reserved(),
            100 + 750,
            "a's second fetch is the same row group as its first (100 + 650), b holds 100"
        );
    }

    /// A scan stream keeps its decode reservation across the boundary between
    /// its files, so other consumers cannot take the room in between (a spilling
    /// sort in another partition would, and the next fetch would be refused).
    async fn assert_a_stream_keeps_its_reservation_across_a_file_boundary(sort_pushed: bool) {
        use datafusion::datasource::source::DataSourceExec;
        use datafusion::physical_plan::ExecutionPlan;

        let first = decode_fixture(2, 2000);
        let second = decode_fixture(2, 2000);
        let pool = Arc::new(crate::cache_memory_pool::SharedCacheMemoryPool::new(
            64 << 20,
        ));
        let pool_trait: Arc<dyn MemoryPool> = Arc::clone(&pool) as Arc<dyn MemoryPool>;
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::local::LocalFileSystem::new());
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recording = ReservedAtCreation {
            inner: Arc::new(DefaultParquetFileReaderFactory::new(store)),
            pool: Arc::clone(&pool),
            seen: Arc::clone(&seen),
        };
        let source = CachedParquetSource::new(
            Arc::new(
                ParquetSource::new(table_schema(DataType::Utf8))
                    .with_parquet_file_reader_factory(Arc::new(recording)),
            ),
            Arc::new(DecodedColumnCache::new(0)),
            "file://".into(),
        )
        .with_memory_pool(Arc::clone(&pool_trait));
        let source: Arc<dyn FileSource> = if sort_pushed {
            use datafusion::arrow::compute::SortOptions;
            use datafusion::physical_expr::expressions::Column;
            // What Q46's `ORDER BY ... DESC LIMIT` negotiates with the scan.
            let order = [PhysicalSortExpr::new(
                Arc::new(Column::new("id", 0)),
                SortOptions {
                    descending: true,
                    nulls_first: false,
                },
            )];
            let properties = EquivalenceProperties::new(table_schema(DataType::Utf8));
            match source.try_pushdown_sort(&order, &properties).unwrap() {
                SortOrderPushdownResult::Exact { inner }
                | SortOrderPushdownResult::Inexact { inner } => inner,
                SortOrderPushdownResult::Unsupported => panic!("the scan must accept a sort"),
            }
        } else {
            Arc::new(source)
        };
        let config = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
            .with_file_group(FileGroup::new(
                [&first, &second]
                    .iter()
                    .map(|fixture| PartitionedFile::new(fixture.path.clone(), fixture.size))
                    .collect(),
            ))
            .build();
        let runtime = datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
            .with_memory_pool(pool_trait)
            .build_arc()
            .unwrap();
        let context = datafusion::prelude::SessionContext::new_with_config_rt(
            datafusion::prelude::SessionConfig::new().with_batch_size(512),
            runtime,
        );
        let mut stream = DataSourceExec::from_data_source(config)
            .execute(0, context.task_ctx())
            .unwrap();
        let mut rows = 0;
        while let Some(batch) = stream.try_next().await.unwrap() {
            rows += batch.num_rows();
        }
        assert_eq!(rows, 8000);
        drop(stream);
        assert_eq!(pool.reserved(), 0, "released when the stream ends");
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 2, "one reader per file: {seen:?}");
        assert!(
            seen[1] > 0,
            "the second file's reader is created while the partition still holds its reservation: {seen:?}"
        );
    }

    #[tokio::test]
    async fn a_scan_stream_keeps_its_decode_reservation_across_a_file_boundary() {
        assert_a_stream_keeps_its_reservation_across_a_file_boundary(false).await;
    }

    #[tokio::test]
    async fn a_sort_pushed_scan_stream_keeps_its_decode_reservation_across_a_file_boundary() {
        assert_a_stream_keeps_its_reservation_across_a_file_boundary(true).await;
    }

    async fn spilling_sort_finishes_beside_the_decoders(filtered: bool) {
        use datafusion::arrow::compute::SortOptions;
        use datafusion::physical_expr::PhysicalSortExpr;
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
        use datafusion::physical_plan::sorts::sort::SortExec;

        let files: Vec<_> = (0..4).map(|_| decode_fixture(3, 2000)).collect();
        // Two partitions of two files each. The pool holds both decoders' row
        // groups with little to spare, far less than the sort buffers, so the
        // sort must spill while the scans keep fetching.
        let row_group = files[0].largest_row_group;
        let limit = row_group * 5;
        let pool = Arc::new(crate::cache_memory_pool::SharedCacheMemoryPool::new(limit));
        let predicate: Option<Arc<dyn PhysicalExpr>> = filtered.then(|| {
            use datafusion::logical_expr::Operator;
            use datafusion::physical_expr::expressions::{binary, col, lit};
            let schema = table_schema(DataType::Utf8);
            binary(
                col("id", &schema).unwrap(),
                Operator::Gt,
                lit(10i64),
                &schema,
            )
            .unwrap()
        });
        let (scan, context) = pooled_scan_of(
            &[&[&files[0], &files[1]], &[&files[2], &files[3]]],
            &pool,
            DataType::Utf8,
            predicate,
        );
        let order = LexOrdering::new(vec![PhysicalSortExpr::new(
            Arc::new(Column::new("label", 1)),
            SortOptions::default(),
        )])
        .unwrap();
        let sort = SortExec::new(order, Arc::new(CoalescePartitionsExec::new(scan)));
        let batches: Vec<RecordBatch> = sort
            .execute(0, context.task_ctx())
            .unwrap()
            .try_collect()
            .await
            .expect("the sort spills and finishes, as it does without the decoder reservation");
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            if filtered { 24000 - 4 * 10 } else { 24000 }
        );
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn a_spilling_sort_over_a_multi_file_table_finishes_beside_the_decoders() {
        spilling_sort_finishes_beside_the_decoders(false).await;
    }

    #[tokio::test]
    async fn a_spilling_sort_over_a_filtered_multi_file_table_finishes_beside_the_decoders() {
        spilling_sort_finishes_beside_the_decoders(true).await;
    }

    #[tokio::test]
    async fn a_scan_reserves_one_fetch_at_a_time_and_releases_it() {
        let fixture = decode_fixture(4, 2000);
        let pool = Arc::new(crate::cache_memory_pool::SharedCacheMemoryPool::new(
            64 << 20,
        ));
        let (scan, context) = pooled_scan(&fixture, &pool, DataType::Utf8);
        let mut stream = scan.execute(0, context.task_ctx()).unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = stream.try_next().await.unwrap() {
            assert!(
                pool.reserved() <= fixture.largest_row_group,
                "never more than the fetch being decoded: {} > {}",
                pool.reserved(),
                fixture.largest_row_group
            );
            batches.push(batch);
        }
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            8000
        );
        let peak = pool.peak_reserved_bytes();
        assert!(peak > 0, "the decoder's fetch is reserved");
        assert!(
            peak <= fixture.largest_row_group,
            "the peak is one row group, not the file: {peak} vs row group {} / file {}",
            fixture.largest_row_group,
            fixture.size
        );
        drop(stream);
        assert_eq!(pool.reserved(), 0, "the scan releases every reservation");
    }

    /// The decode reservation must not follow buffers handed downstream: an
    /// operator that holds the scan's batches reserves them itself, so they must
    /// not also stay reserved by the decoder. View types append page buffers
    /// zero-copy, which is the case that would keep a fetch's lease alive.
    async fn assert_a_sort_holds_no_decode_reservation(label: DataType) {
        use datafusion::arrow::compute::SortOptions;
        use datafusion::physical_expr::PhysicalSortExpr;
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::physical_plan::sorts::sort::SortExec;

        let fixture = decode_fixture(3, 2000);
        let pool = Arc::new(crate::cache_memory_pool::SharedCacheMemoryPool::new(
            64 << 20,
        ));
        let (scan, context) = pooled_scan(&fixture, &pool, label.clone());
        let order = LexOrdering::new(vec![PhysicalSortExpr::new(
            Arc::new(Column::new("label", 1)),
            SortOptions::default(),
        )])
        .unwrap();
        let sort = SortExec::new(order, scan);
        let mut stream = sort.execute(0, context.task_ctx()).unwrap();
        let first = stream.try_next().await.unwrap().unwrap();
        assert!(first.num_rows() > 0);
        assert!(
            pool.peak_reserved_bytes() > 0,
            "the scan and the sort reserved"
        );
        // The scan has ended; the sort still holds every row it buffered.
        let report = pool.consumers_report();
        assert!(
            report.contains("ExternalSorter"),
            "the sort holds its own reservation: {report}"
        );
        assert!(
            !report.contains("parquet-decode-buffers"),
            "{label:?}: a finished fetch must not stay reserved behind the sort's batches: {report}"
        );
        drop(first);
        drop(stream);
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn a_sort_over_a_view_column_holds_no_decode_reservation() {
        assert_a_sort_holds_no_decode_reservation(DataType::Utf8View).await;
    }

    #[tokio::test]
    async fn a_sort_over_a_utf8_column_holds_no_decode_reservation() {
        assert_a_sort_holds_no_decode_reservation(DataType::Utf8).await;
    }

    #[tokio::test]
    async fn a_busy_pool_fails_the_scan_with_resources_exhausted_at_the_root() {
        use datafusion::execution::memory_pool::MemoryConsumer;

        let fixture = decode_fixture(1, 4000);
        let limit = fixture.largest_row_group + 8 * 1024;
        let pool = Arc::new(crate::cache_memory_pool::SharedCacheMemoryPool::new(limit));
        let (scan, context) = pooled_scan(&fixture, &pool, DataType::Utf8);
        let pool_trait: Arc<dyn MemoryPool> = Arc::clone(&pool) as Arc<dyn MemoryPool>;
        let holder = MemoryConsumer::new("concurrent-holder").register(&pool_trait);
        let held = limit - fixture.largest_row_group / 2;
        holder.try_grow(held).unwrap();

        let mut stream = scan.execute(0, context.task_ctx()).unwrap();
        let error = stream.try_next().await.unwrap_err();
        let DataFusionError::ResourcesExhausted(message) = &error else {
            panic!("expected ResourcesExhausted at the root, got {error:?}");
        };
        assert!(
            message.contains(&format!(
                "shared memory limit {limit} bytes (--memory-limit), {held} reserved"
            )) && message.contains("Parquet decoder fetch refused"),
            "the message names the bytes wanted, the limit and what is reserved: {message}"
        );
        assert!(
            !is_cache_admission_denied(&error),
            "a refused decoder fetch fails the query; it is not a cache denial"
        );
        assert_eq!(
            pool.reserved(),
            held,
            "a refused fetch holds no partial grant"
        );

        holder.free();
        // A scan plan hands each file out once, so the retry is a fresh plan.
        let (scan, context) = pooled_scan(&fixture, &pool, DataType::Utf8);
        let mut stream = scan.execute(0, context.task_ctx()).unwrap();
        assert!(stream.try_next().await.unwrap().unwrap().num_rows() > 0);
        drop(stream);
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn a_row_group_larger_than_the_pool_is_refused_at_the_root() {
        let fixture = decode_fixture(1, 4000);
        let pool = Arc::new(crate::cache_memory_pool::SharedCacheMemoryPool::new(1024));
        let (scan, context) = pooled_scan(&fixture, &pool, DataType::Utf8);
        let mut stream = scan.execute(0, context.task_ctx()).unwrap();
        let error = stream.try_next().await.unwrap_err();
        assert!(
            matches!(error, DataFusionError::ResourcesExhausted(ref message)
                if message.contains("shared memory limit 1024 bytes (--memory-limit)")),
            "{error:?}"
        );
        assert_eq!(pool.peak_reserved_bytes(), 0, "nothing was reserved");
    }

    #[tokio::test]
    async fn sort_pushdown_preserves_reverse_row_groups_and_bypasses_cache() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::compute::SortOptions;
        use datafusion::datasource::source::DataSourceExec;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("sorted.parquet");
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4]))],
        )
        .unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            Arc::clone(&schema),
            Some(properties),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let cache = Arc::new(DecodedColumnCache::new(1 << 20));
        let source = CachedParquetSource::new(
            Arc::new(
                ParquetSource::new(Arc::clone(&schema))
                    .with_bloom_filter_on_read(false)
                    .with_pushdown_filters(true)
                    .with_reorder_filters(true),
            ),
            Arc::clone(&cache),
            "file://".into(),
        );
        let order = [PhysicalSortExpr::new(
            Arc::new(Column::new("id", 0)),
            SortOptions {
                descending: true,
                nulls_first: false,
            },
        )];
        let SortOrderPushdownResult::Inexact { inner } = source
            .try_pushdown_sort(&order, &EquivalenceProperties::new(Arc::clone(&schema)))
            .unwrap()
        else {
            panic!("expected supported descending row-group ordering");
        };
        // The adapter around the negotiated source reserves its reads and
        // surfaces refusals; it never reads through or fills the cache.
        let adapter = inner.downcast_ref::<CachedParquetSource>().unwrap();
        assert!(adapter.bypass_cache);
        let parquet = adapter.inner.downcast_ref::<ParquetSource>().unwrap();
        assert!(!parquet.table_parquet_options().global.bloom_filter_on_read);
        assert!(parquet.table_parquet_options().global.pushdown_filters);
        assert!(parquet.table_parquet_options().global.reorder_filters);
        let size = std::fs::metadata(&path).unwrap().len();
        let config = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), inner)
            .with_file(PartitionedFile::new(path.to_str().unwrap(), size))
            .with_preserve_order(true)
            .build();
        let context = datafusion::prelude::SessionContext::new();
        let result = datafusion::physical_plan::collect(
            DataSourceExec::from_data_source(config),
            context.task_ctx(),
        )
        .await
        .unwrap();
        let values: Vec<_> = result
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(values, vec![3, 4, 1, 2]);
        assert_eq!(cache.stats().hits, 0);
        assert_eq!(cache.stats().misses, 0);
    }

    #[derive(Debug)]
    enum OrderedTestPlanner {
        Outer,
        Inner,
        Leaf(i64),
    }

    #[derive(Debug)]
    struct OrderedTestMorsel(Vec<RecordBatch>);

    impl Morsel for OrderedTestMorsel {
        fn into_stream(self: Box<Self>) -> BoxStream<'static, Result<RecordBatch>> {
            futures::stream::iter(self.0.into_iter().map(Ok)).boxed()
        }
    }

    fn ordered_test_morsel(value: i64) -> Box<dyn Morsel> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(datafusion::arrow::array::Int64Array::from(vec![
                value,
            ]))],
        )
        .unwrap();
        Box::new(OrderedTestMorsel(vec![batch]))
    }

    impl MorselPlanner for OrderedTestPlanner {
        fn plan(self: Box<Self>) -> Result<Option<MorselPlan>> {
            let plan = match *self {
                Self::Outer => MorselPlan::new()
                    .with_morsels(vec![ordered_test_morsel(0)])
                    .with_planners(vec![Box::new(Self::Leaf(1)), Box::new(Self::Inner)])
                    .with_pending_planner(async {
                        Ok(Box::new(Self::Leaf(5)) as Box<dyn MorselPlanner>)
                    }),
                Self::Inner => MorselPlan::new()
                    .with_morsels(vec![ordered_test_morsel(2)])
                    .with_planners(vec![Box::new(Self::Leaf(3))])
                    .with_pending_planner(async {
                        Ok(Box::new(Self::Leaf(4)) as Box<dyn MorselPlanner>)
                    }),
                Self::Leaf(value) => {
                    MorselPlan::new().with_morsels(vec![ordered_test_morsel(value)])
                }
            };
            Ok(Some(plan))
        }
    }

    #[tokio::test]
    async fn raw_collection_preserves_nested_ready_and_pending_morsel_order() {
        let batches = collect_ordered_morsels(Box::new(OrderedTestPlanner::Outer), None)
            .await
            .unwrap();
        let values: Vec<_> = batches
            .iter()
            .map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
                    .unwrap()
                    .value(0)
            })
            .collect();
        assert_eq!(values, vec![0, 1, 2, 3, 4, 5]);
        let streamed = ordered_morsel_stream(Box::new(OrderedTestPlanner::Outer))
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            streamed, batches,
            "raw streaming continuation preserves physical morsel order"
        );
    }

    #[test]
    fn schema_identity_is_independent_of_metadata_map_insertion_order() {
        let metadata: std::collections::HashMap<_, _> = [
            ("owner".to_owned(), "analytics".to_owned()),
            ("version".to_owned(), "1".to_owned()),
        ]
        .into_iter()
        .collect();
        let reordered: std::collections::HashMap<_, _> = [
            ("version".to_owned(), "1".to_owned()),
            ("owner".to_owned(), "analytics".to_owned()),
        ]
        .into_iter()
        .collect();
        let first = Schema::new_with_metadata(
            vec![Field::new("value", DataType::Int64, false).with_metadata(metadata.clone())],
            metadata.clone(),
        );
        let equivalent = Schema::new_with_metadata(
            vec![Field::new("value", DataType::Int64, false).with_metadata(reordered.clone())],
            reordered,
        );
        assert_eq!(first, equivalent);
        assert_eq!(schema_fingerprint(&first), schema_fingerprint(&equivalent));
        let different_type = Schema::new_with_metadata(
            vec![Field::new("value", DataType::Utf8, false).with_metadata(metadata.clone())],
            metadata.clone(),
        );
        assert_ne!(
            schema_fingerprint(&first),
            schema_fingerprint(&different_type)
        );
        let mut changed_metadata = metadata.clone();
        changed_metadata.insert("version".into(), "2".into());
        let different_metadata = Schema::new_with_metadata(
            vec![Field::new("value", DataType::Int64, false).with_metadata(metadata)],
            changed_metadata,
        );
        assert_ne!(
            schema_fingerprint(&first),
            schema_fingerprint(&different_metadata)
        );
    }

    #[test]
    fn balances_complete_files_without_introducing_byte_ranges() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let source = Arc::new(CachedParquetSource::new(
            Arc::new(ParquetSource::new(schema)),
            Arc::new(DecodedColumnCache::new(1 << 20)),
            "file://".into(),
        ));
        let mut builder =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source.clone());
        for (index, bytes) in [600u64, 500, 400, 300, 200, 100].into_iter().enumerate() {
            builder = builder.with_file(PartitionedFile::new(
                format!("/file-{index}.parquet"),
                bytes,
            ));
        }
        let config = builder.build();
        let result = source.repartitioned(2, 1, None, &config).unwrap().unwrap();
        assert_eq!(result.file_groups.len(), 2);
        let mut sizes = Vec::new();
        for group in &result.file_groups {
            assert_eq!(group.files().len(), 3);
            assert!(group.files().iter().all(|file| file.range.is_none()));
            sizes.push(
                group
                    .files()
                    .iter()
                    .map(|file| file.object_meta.size)
                    .sum::<u64>(),
            );
        }
        assert_eq!(sizes, vec![1100, 1000]);
        // More worker slots than files should retain one complete file per
        // partition rather than splitting files to meet the worker count.
        assert!(
            source
                .repartitioned(20, 1, None, &config)
                .unwrap()
                .is_none()
        );
    }
}
