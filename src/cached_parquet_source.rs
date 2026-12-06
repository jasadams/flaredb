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
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::DefaultParquetFileReaderFactory;
use datafusion::datasource::physical_plan::{
    FileGroup, FileOpener, FileScanConfig, FileSource, ParquetSource,
};
use datafusion::datasource::table_schema::TableSchema;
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
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::{ObjectStore, ObjectStoreExt as _};
use sha2::{Digest, Sha256};

use crate::cache_memory_pool::is_cache_admission_denied;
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
    /// PROTOTYPE (FLA-196): DataFusion's own file-embedded metadata cache.
    metadata_cache: Option<Arc<datafusion::execution::cache::cache_manager::FileMetadataCache>>,
    lifetime: Option<Arc<crate::read_lifetime::ReadLifetime>>,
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
            lifetime: None,
        }
    }

    pub(crate) fn with_lifetime(
        mut self,
        lifetime: Option<Arc<crate::read_lifetime::ReadLifetime>>,
    ) -> Self {
        self.lifetime = lifetime;
        self
    }

    pub(crate) const fn with_scan_policy(mut self, policy: DecodedScanPolicy) -> Self {
        self.scan_policy = policy;
        self
    }

    pub(crate) fn with_metadata_cache(
        mut self,
        cache: Arc<datafusion::execution::cache::cache_manager::FileMetadataCache>,
    ) -> Self {
        self.metadata_cache = Some(cache);
        self
    }

    fn wrap(&self, inner: Arc<dyn FileSource>) -> Arc<dyn FileSource> {
        let mut source = Self::new(inner, Arc::clone(&self.cache), self.store_authority.clone())
            .with_scan_policy(self.scan_policy);
        source.metadata_cache.clone_from(&self.metadata_cache);
        source.lifetime.clone_from(&self.lifetime);
        Arc::new(source)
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
        let store = if let Some(lifetime) = &self.lifetime {
            lifetime
                .check()
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            Arc::new(crate::deadline_storage::DeadlineObjectStore::new(
                store,
                Arc::clone(lifetime),
            )) as Arc<dyn ObjectStore>
        } else {
            store
        };
        // Physical filter pushdown can attach predicates after provider.scan.
        // Bind metadata coverage to the final source rather than a stale
        // plan-time predicate. Complete decoded reads keep footer-only coverage.
        let mut inner = Arc::clone(&self.inner);
        if !self.store_authority.starts_with("file:")
            && let Some(cache) = self.metadata_cache.as_ref()
            && let Some(parquet) = inner.downcast_ref::<ParquetSource>()
        {
            // PROTOTYPE (FLA-196): DataFusion's caching factory validates on
            // size + last_modified only, so it must be wired here and given the
            // live metadata that `file_identity` puts in each `PartitionedFile`.
            //
            // Review fix: the inner `ParquetSource` already carries whatever
            // factory the provider chose (plain caching, or the prefetching one
            // that asks for `Optional` so the cache's page-index write-back
            // runs). Keep it instead of overwriting it.
            let factory: Arc<
                dyn datafusion::datasource::physical_plan::ParquetFileReaderFactory,
            > = match parquet.parquet_file_reader_factory() {
                Some(existing) => Arc::clone(existing),
                None => Arc::new(
                    datafusion::datasource::physical_plan::parquet::CachedParquetFileReaderFactory::new(
                        Arc::clone(&store),
                        Arc::clone(cache),
                    ),
                ),
            };
            inner = Arc::new(parquet.clone().with_parquet_file_reader_factory(factory));
        }
        let original = inner.create_morselizer(Arc::clone(&store), config, partition)?;
        // Caching a filtered or truncated stream would corrupt physical row
        // positions. Keep the original selective reader unchanged.
        if self.cache.budget_bytes() == 0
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
                lifetime: self.lifetime.clone(),
            }),
        }))
    }

    fn table_schema(&self) -> &TableSchema {
        self.inner.table_schema()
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
        // A negotiated Parquet source may reorder or reverse physical rows.
        // Return that source directly so sorting retains its existing reader
        // optimizations and never populates the normal physical column cache.
        self.inner.try_pushdown_sort(order, properties)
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
    metadata_cache: Option<Arc<datafusion::execution::cache::cache_manager::FileMetadataCache>>,
    lifetime: Option<Arc<crate::read_lifetime::ReadLifetime>>,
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
        self.view.scan.check_lifetime()?;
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
    fn check_lifetime(&self) -> Result<()> {
        if let Some(lifetime) = &self.lifetime {
            lifetime
                .check()
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        }
        Ok(())
    }
    async fn load_file(
        self: Arc<Self>,
        mut file: PartitionedFile,
    ) -> Result<Option<CachedFileView>> {
        self.check_lifetime()?;
        let schema = Arc::clone(self.source.table_schema().table_schema());
        let (key, location) = self.file_identity(&mut file).await?;
        let rows = if let Some(rows) = self.cache.cached_row_count(&key, &self.projection)? {
            rows
        } else {
            let scan = Arc::clone(&self);
            let raw_file = file.clone();
            let batches = self
                .cache
                .get_or_load_at(&location, &key, schema, &self.projection, |missing| {
                    scan.load_missing(raw_file, missing)
                })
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
        self.check_lifetime()?;
        Ok(Some(CachedFileView {
            scan: self,
            file,
            key,
            rows,
        }))
    }

    async fn file_identity(&self, file: &mut PartitionedFile) -> Result<(String, String)> {
        self.check_lifetime()?;
        let (key, location) = if self.store_authority.starts_with("file:") {
            let path = std::path::PathBuf::from(format!("/{}", file.object_meta.location));
            let metadata = tokio::fs::metadata(&path).await?;
            file.object_meta.size = metadata.len();
            // Canonicalization prevents aliases from retaining duplicate data.
            let canonical = tokio::fs::canonicalize(&path).await?;
            // Invalidation follows the original storage location, while the
            // cache key below remains bound to the leased immutable generation.
            let lookup_path = canonical.clone();
            let location = tokio::task::spawn_blocking(move || {
                crate::file_lifetime::original_location(&lookup_path)
            })
            .await
            .map_err(|error| DataFusionError::External(error.into()))?
            .map_err(|error| DataFusionError::External(error.into()))?
            .unwrap_or_else(|| canonical.clone())
            .to_string_lossy()
            .into_owned();
            (
                format!(
                    "local|{}|{}|{:?}",
                    canonical.display(),
                    metadata.len(),
                    metadata.modified()?
                ),
                location,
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
        if self.store_authority.starts_with("file:") {
            return Ok(raw_source);
        }
        // Never pair new object identity with URL-only cached footer offsets.
        let parquet = raw_source.downcast_ref::<ParquetSource>().ok_or_else(|| {
            DataFusionError::Execution("decoded cache requires a Parquet source".into())
        })?;
        let factory: Arc<dyn datafusion::datasource::physical_plan::ParquetFileReaderFactory> =
            match self.metadata_cache.as_ref() {
                // PROTOTYPE (FLA-196): the decoded-cache fill path already
                // rewrote `file.object_meta` from a live HEAD, and DataFusion's
                // cache validates on exactly that, so no separate
                // `with_verified_metadata` handoff is needed.
                Some(cache) => Arc::new(
                    datafusion::datasource::physical_plan::parquet::CachedParquetFileReaderFactory::new(
                        Arc::clone(&self.store),
                        Arc::clone(cache),
                    ),
                ),
                None => Arc::new(DefaultParquetFileReaderFactory::new(Arc::clone(
                    &self.store,
                ))),
            };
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
        collect_ordered_morsels(morselizer.plan_file(file)?, Some(&self.cache)).await
    }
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

/// Drive the raw reader in its documented logical order: emitted morsels,
/// then ready child planners, then its pending continuation. This collector is
/// exclusively for complete physical column fills, never predicate scans.
async fn collect_ordered_morsels(
    planner: Box<dyn MorselPlanner>,
    cache: Option<&DecodedColumnCache>,
) -> Result<Vec<RecordBatch>> {
    let mut work = vec![OrderedWork::Ready(planner)];
    let mut batches = Vec::new();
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
                let batch = match cache {
                    Some(cache) => cache.claim_batch(batch)?,
                    None => batch,
                };
                batches.push(batch);
            }
        }
    }
    Ok(batches)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::execution::object_store::ObjectStoreUrl;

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
        let parquet = inner.downcast_ref::<ParquetSource>().unwrap();
        assert!(!inner.is::<CachedParquetSource>());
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
