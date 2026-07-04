use std::any::Any;
use std::fmt;
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::Statistics;
use datafusion::common::ToDFSchema;
use datafusion::common::stats::Precision;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::ParquetAccessPlan;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::scalar::ScalarValue;
use roaring::RoaringBitmap;

use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use parquet::file::metadata::ParquetMetaData;

use crate::parquet_metadata_cache::{CachedParquetFileReaderFactory, ParquetMetadataCache};
use crate::parquet_segment::ParquetSegment;
use crate::segment_query::Segment;

/// A `DataFusion` [`TableProvider`] backed by one or more Parquet segment files.
///
/// Each segment is an immutable Parquet file produced by the segment writer.
/// `SegmentTable` presents all segments as a single logical table, with
/// `DataFusion` handling projection pushdown, filter pushdown, and parallel
/// scanning across segments.
///
/// Index-based pruning (bloom filters, inverted indexes) is delegated to
/// each segment's own [`Segment`] trait methods, keeping the table provider
/// free from standalone pruning logic.
///
/// `Clone` is cheap: every field is either `Arc`-wrapped or a small `Option`,
/// so `SortHintOptimizer` can clone the table to attach a direction hint
/// without copying segment data.
#[derive(Clone)]
pub struct SegmentTable {
    schema: SchemaRef,
    segments: Vec<Arc<ParquetSegment>>,
    parquet_metadata_cache: Arc<ParquetMetadataCache>,
    /// The table's physical sort column (from the catalog's `sorted_column`
    /// config), if any. When set AND the column survives projection, the cold
    /// scan declares an ASC NULLS LAST `output_ordering` on it so `DataFusion`
    /// can eliminate the blocking `SortExec` for `ORDER BY <col> ASC LIMIT <n>`
    /// ("latest n" detail queries) and early-terminate (FLA-126). `None` ⇒ no
    /// ordering is declared (the pre-FLA-126 behaviour).
    sorted_column: Option<String>,
    /// FLA-131: when `Some(descending)`, file groups are ordered by each
    /// segment's `sorted_column` max value (descending for `ORDER BY ... DESC`,
    /// ascending otherwise) instead of insertion order — so a
    /// `SortPreservingMergeExec` reading `ORDER BY <sorted_column> DESC/ASC
    /// LIMIT N` hits the newest (or oldest) segment(s) first and can
    /// early-terminate after 1-2 segments instead of reading all survivors.
    /// Set by `SortHintOptimizer`, a logical-plan rule that inspects the
    /// `Sort` node before physical planning (works around `ScanArgs` having no
    /// ordering field in `DataFusion` 53.1/54.0). `None` (the default)
    /// preserves insertion order — this field must never change behavior for
    /// a query the optimizer rule doesn't match.
    sort_direction_hint: Option<bool>,
}

impl fmt::Debug for SegmentTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentTable")
            .field("schema", &self.schema)
            .field("segment_count", &self.segments.len())
            .finish_non_exhaustive()
    }
}

impl SegmentTable {
    /// Create a new `SegmentTable` from the table schema, a list of
    /// `ParquetSegment`s, and a shared Parquet metadata cache.
    pub const fn new(
        schema: SchemaRef,
        segments: Vec<Arc<ParquetSegment>>,
        parquet_metadata_cache: Arc<ParquetMetadataCache>,
    ) -> Self {
        Self {
            schema,
            segments,
            parquet_metadata_cache,
            sorted_column: None,
            sort_direction_hint: None,
        }
    }

    /// Attach the table's physical sort column (the catalog's `sorted_column`
    /// config) so the cold scan can declare an ASC NULLS LAST `output_ordering`
    /// on it (FLA-126). When `Some(col)` and `col` survives the query's
    /// projection, the scan advertises that ordering — letting `DataFusion` drop
    /// the blocking `SortExec` for `ORDER BY <col> ASC LIMIT <n>` and
    /// early-terminate. `None` (the default) declares no ordering, preserving the
    /// pre-FLA-126 plan byte-for-byte.
    #[must_use]
    pub fn with_sorted_column(mut self, sorted_column: Option<String>) -> Self {
        self.sorted_column = sorted_column;
        self
    }

    /// The immutable segments backing this table. Exposed so callers (and tests)
    /// can inspect per-segment state such as upsert validity bitmaps without
    /// going through the scan path.
    #[must_use]
    pub fn segments(&self) -> &[Arc<ParquetSegment>] {
        &self.segments
    }

    /// FLA-131: attach a sort-direction hint so `scan()` orders file groups by
    /// `sorted_column` max value instead of insertion order. `Some(true)` =
    /// descending (newest-first), `Some(false)` = ascending (oldest-first).
    /// Set by `SortHintOptimizer` after it confirms the hint's column matches
    /// this table's `sorted_column` — never fabricate a hint without that
    /// check, since ordering by an arbitrary column would be meaningless.
    #[must_use]
    pub const fn with_sort_direction_hint(mut self, descending: Option<bool>) -> Self {
        self.sort_direction_hint = descending;
        self
    }

    /// FLA-131: the table's declared `sorted_column` name, if any. Used by
    /// `SortHintOptimizer` to check whether a `Sort` node's key matches this
    /// table's physical sort column before attaching a direction hint.
    #[must_use]
    pub fn sorted_column_name(&self) -> Option<&str> {
        self.sorted_column.as_deref()
    }
}

#[allow(clippy::too_many_lines)]
#[async_trait]
impl TableProvider for SegmentTable {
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
        // Parquet's row-group and page-level statistics allow inexact pruning
        // of data that does not match filter predicates. We report `Inexact`
        // so DataFusion still applies a final filter operator above the scan,
        // but passes the predicates down to enable row-group/page skipping.
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let t_scan_total = std::time::Instant::now();

        tracing::debug!(
            target: "query_profile",
            segments = self.segments.len(),
            filters = filters.len(),
            ?limit,
            "SegmentTable::scan",
        );

        // If there are no segments, return an empty plan with the projected schema.
        if self.segments.is_empty() {
            let projected_schema = match projection {
                Some(indices) => Arc::new(self.schema.project(indices)?),
                None => Arc::clone(&self.schema),
            };
            return Ok(Arc::new(EmptyExec::new(projected_schema)));
        }

        // Extract equality predicates (column = 'literal') from the filters
        // for index-based segment pruning via build_filter().
        let equality_predicates = extract_equality_predicates(filters);

        // Build a minimal AggregationRequest from the equality predicates so
        // we can route all index checks through build_filter(). Stats, bloom,
        // and inverted index pruning all happen inside build_filter().
        let filter_request = crate::segment_query::AggregationRequest {
            group_by: vec![],
            aggregates: vec![],
            predicates: equality_predicates
                .iter()
                .map(|(c, v)| crate::segment_query::EqualityPredicate {
                    column: c.clone(),
                    value: v.clone(),
                })
                .collect(),
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        // FLA-124 / FLA-128: before the synchronous prune loop, concurrently
        // populate footer-derived column stats AND object-storage-loaded bloom
        // filters for any S3-backed segment that lacks them. Local segments
        // already have both (read from their local `data.parquet` at
        // construction / via `indexes.bloom()`), so `ensure_column_stats` /
        // `ensure_bloom` are no-ops for them and this pre-pass changes nothing on
        // the local / aggregation / star-tree paths. We only run it when there is
        // at least one equality predicate OR a sort-direction hint — with
        // neither, there is nothing to prune by and no sort key to compute, so
        // the byte-for-byte pre-FLA-131 path stays unchanged.
        //
        // This enables both plan-time pre-filters to prune non-matching S3
        // segments locally — so a point lookup no longer deserializes every
        // segment's multi-MB inverted index:
        //   - `stats_prove_no_match` (FLA-124) prunes when the value is outside a
        //     segment's min/max range, and
        //   - `bloom_proves_absent` (FLA-128) prunes high-cardinality equalities
        //     whose value falls WITHIN every segment's min/max range (stats
        //     useless) but is absent from a segment's bloom filter.
        //
        // FLA-131: a sort-direction hint ALSO needs column stats pre-loaded —
        // `sort_column_max_i64` (used below when building `surviving`) reads the
        // same `lazy_column_stats` this pre-pass populates, which is empty for
        // an S3 segment until this runs. Without it, every S3 segment's sort key
        // would be `None` and file groups would silently stay in insertion
        // order even with a hint present. Bloom is NOT pre-loaded for the
        // hint-only case (no equality predicate) — bloom has no bearing on sort
        // order, so loading it there would be pure waste.
        //
        // Each segment's stats+bloom load shares ONE footer read: `ensure_column_stats`
        // fetches and caches the footer, then `ensure_bloom` reuses the cached
        // `ParquetMetaData` and range-reads only the small bloom regions (never
        // the whole Parquet). The fan-out is bounded by
        // `max_concurrent_segment_scans()` (the same cap the scan path uses,
        // env-overridable via FLAREDB_MAX_CONCURRENT_SCANS, default 16) so a wide
        // table (122+ segments on the live stack) cannot issue an unbounded burst
        // of concurrent object-store reads.
        let has_predicates = !filter_request.predicates.is_empty();
        let needs_sort_stats = self.sort_direction_hint.is_some() && self.sorted_column.is_some();
        if has_predicates || needs_sort_stats {
            use futures::stream::{StreamExt as _, TryStreamExt as _};

            // Materialize the per-segment futures first: building the stream
            // directly from `iter().map(closure)` trips a higher-ranked-lifetime
            // inference limitation on the borrowing async closure. The futures
            // are lazy, so this is just a Vec of not-yet-polled futures.
            let prefilter_loads: Vec<_> = self
                .segments
                .iter()
                .map(|seg| async move {
                    // Stats first so it fetches+caches the footer; bloom then
                    // reuses the cached footer (one ranged footer read total).
                    seg.ensure_column_stats().await?;
                    if has_predicates {
                        seg.ensure_bloom().await?;
                    }
                    anyhow::Ok(())
                })
                .collect();

            // A failed footer/bloom fetch must not silently disable pruning for a
            // segment — surface it. The segment whose footer cannot be read
            // could not be scanned either, so failing here is correct.
            futures::stream::iter(prefilter_loads)
                .buffer_unordered(crate::query_exec::max_concurrent_segment_scans())
                .try_collect::<()>()
                .await
                .map_err(|e| {
                    datafusion::error::DataFusionError::External(
                        format!("failed to load footer stats/bloom for segment pruning: {e}")
                            .into(),
                    )
                })?;
        }

        // Prune via build_filter(): stats, bloom, and inverted index checks
        // are all handled inside each segment's build_filter() implementation.
        // Each surviving segment carries an optional bitmap of matching row
        // positions from the inverted index.
        let t_prune = std::time::Instant::now();
        let total_segments = self.segments.len();
        // (url_or_path, size_bytes, bitmap, sort_key)
        // FLA-131: sort_key is the segment's cached `sorted_column` max value
        // (`None` if stats aren't loaded, or no `sorted_column` is configured)
        // — used below to reorder file groups newest-/oldest-first when a
        // direction hint is present.
        let mut surviving: Vec<(String, u64, Option<RoaringBitmap>, Option<i64>, Option<i64>)> = self
            .segments
            .iter()
            .filter_map(|seg| {
                let url = seg.parquet_path()?;
                let size = seg.parquet_size_bytes().unwrap_or(0);
                // A segment that has a parquet_path() should always have a
                // non-zero size. Zero here means the catalog metadata is
                // missing size_bytes for an S3 segment, or the local fs stat
                // failed — either way it is a bug worth catching early.
                debug_assert!(
                    size > 0,
                    "parquet_size_bytes() returned None/0 for a segment that returned \
                     Some from parquet_path() — check catalog size_bytes field"
                );
                // Inverted-index match bitmap (predicate present only).
                let match_bitmap = if filter_request.predicates.is_empty() {
                    None
                } else {
                    match seg.build_filter(&filter_request) {
                        Some(filter) => {
                            let bm = filter.bitmap();
                            // Empty match → no rows can match → prune the segment.
                            if let Some(ref b) = bm
                                && b.is_empty()
                            {
                                return None;
                            }
                            bm
                        }
                        None => None,
                    }
                };
                // Upsert validity bitmap (single-copy step 4.4 / F2): the set of
                // still-valid rows. Skipped when it covers ALL physical rows (no
                // invalidations) so an all-valid upsert segment scans like
                // append-only (no needless footer load). NB: compare to the
                // PHYSICAL `catalog_row_count`, not `row_count()` (which is itself
                // the valid count for upsert). The effective row selection is
                // `match ∩ validity` — restricting a bare `SELECT *` (no
                // predicate) to valid rows is the F2 fix.
                let physical_rows = seg.catalog_row_count() as u64;
                let validity = seg
                    .valid_doc_ids_snapshot()
                    .filter(|bm| bm.len() < physical_rows);
                let effective = match (match_bitmap, validity) {
                    (Some(m), Some(v)) => {
                        let e = m & v;
                        if e.is_empty() {
                            return None; // matched rows are all dead → prune.
                        }
                        Some(e)
                    }
                    (Some(m), None) => Some(m),
                    (None, Some(v)) => Some(v),
                    (None, None) => None,
                };
                let sort_col = self.sorted_column.as_deref();
                let sort_key = sort_col.and_then(|col| seg.sort_column_max_i64(col));
                let sort_min = sort_col.and_then(|col| seg.sort_column_min_i64(col));
                Some((url, size, effective, sort_key, sort_min))
            })
            .collect();

        // FLA-131: reorder surviving file groups by `sorted_column` max value
        // when a direction hint is present, so a `SortPreservingMergeExec`
        // reading `ORDER BY <sorted_column> DESC/ASC LIMIT N` hits the
        // newest/oldest segment(s) first and can early-terminate instead of
        // reading every surviving segment. Segments with an unknown sort_key
        // (stats not loaded) sort LAST regardless of direction — conservative:
        // never claim a position we don't actually know.
        if let Some(descending) = self.sort_direction_hint {
            surviving.sort_by(|a, b| match (a.3, b.3) {
                (Some(x), Some(y)) => {
                    if descending {
                        y.cmp(&x)
                    } else {
                        x.cmp(&y)
                    }
                }
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            });
        }

        let prune_us = t_prune.elapsed().as_micros();
        let after_prune = surviving.len();

        // All segments were pruned — no rows can match.
        if surviving.is_empty() {
            let projected_schema = match projection {
                Some(indices) => Arc::new(self.schema.project(indices)?),
                None => Arc::clone(&self.schema),
            };
            return Ok(Arc::new(EmptyExec::new(projected_schema)));
        }

        // Compute row-count statistics from segment metadata so DataFusion
        // can optimise COUNT(*) without scanning.  When no filters are
        // applied, all segments survive pruning so we can sum directly.
        // `Segment::row_count` already returns the VALID count for upsert
        // segments (bitmap cardinality), so this sum stays consistent with the
        // validity-filtered scan below (single-copy step 4.4).
        let total_rows: Option<usize> = self.segments.iter().try_fold(0usize, |acc, seg| {
            seg.row_count().and_then(|n| acc.checked_add(n))
        });

        let t_plan = std::time::Instant::now();

        // Convert logical filter expressions to a single physical predicate
        // that the Parquet reader can use for row-group and page pruning.
        // The predicate is cloned into each per-store group's `ParquetSource`.
        let predicate = if filters.is_empty() {
            None
        } else {
            let df_schema = self.schema.clone().to_dfschema_ref()?;
            let physical_exprs = filters
                .iter()
                .map(|expr| {
                    datafusion::physical_expr::create_physical_expr(
                        expr,
                        &df_schema,
                        state.execution_props(),
                    )
                })
                .collect::<datafusion::common::Result<Vec<_>>>()?;

            // Conjoin all predicates with AND.
            Some(datafusion::physical_expr::conjunction(physical_exprs))
        };

        // Group surviving segments by their resolved ObjectStoreUrl. A table
        // mid-migration to object storage holds BOTH local segments and S3
        // segments until compaction migrates them all — this is the normal
        // transition state, not a configuration error. DataFusion resolves
        // every PartitionedFile in a FileScanConfig against that config's
        // single store, so local and remote files cannot share one config.
        // We build one FileScanConfig per store and union them.
        //
        // Ordering is preserved via a Vec keyed by the ObjectStoreUrl string so
        // the single-store common case produces a deterministic, byte-for-byte
        // identical plan to the pre-split implementation.
        let mut groups: Vec<(
            ObjectStoreUrl,
            bool,
            Vec<&(String, u64, Option<RoaringBitmap>, Option<i64>, Option<i64>)>,
        )> = Vec::new();
        for item in &surviving {
            let store_url = object_store_url_for_url(item.0.as_str())?;
            let is_local = !item.0.starts_with("s3://");
            if let Some(group) = groups
                .iter_mut()
                .find(|(url, _, _)| url.as_str() == store_url.as_str())
            {
                group.2.push(item);
            } else {
                groups.push((store_url, is_local, vec![item]));
            }
        }

        // Statistics (the COUNT(*) shortcut) are only sound for a single store:
        // total_rows is a whole-table count and cannot be attached to an
        // individual group without overcounting per store. Apply it only when
        // there is exactly one group; for the mixed case correctness wins over
        // the COUNT(*) optimisation and we skip statistics entirely.
        let single_group = groups.len() == 1;

        let mut group_plans: Vec<Arc<dyn ExecutionPlan>> = Vec::with_capacity(groups.len());
        for (store_url, is_local, files) in &groups {
            let config = self
                .build_group_scan_config(
                    state,
                    store_url,
                    *is_local,
                    files,
                    predicate.clone(),
                    projection,
                    limit,
                    single_group.then_some((total_rows, filters.is_empty())),
                )
                .await?;
            group_plans.push(DataSourceExec::from_data_source(config));
        }

        let plan_us = t_plan.elapsed().as_micros();

        tracing::debug!(
            target: "query_profile",
            total_segments,
            after_prune,
            prune_us,
            plan_us,
            store_groups = groups.len(),
            total_us = t_scan_total.elapsed().as_micros(),
            predicates = equality_predicates.len(),
            "TableProvider::scan pruning",
        );

        // Single store: return the DataSourceExec directly so the common case
        // plan is unchanged. Multiple stores: union the per-store scans.
        if group_plans.len() == 1 {
            Ok(group_plans.into_iter().next().expect("len checked == 1"))
        } else {
            Ok(datafusion::physical_plan::union::UnionExec::try_new(
                group_plans,
            )?)
        }
    }
}

impl SegmentTable {
    /// Build a [`FileScanConfig`](datafusion::datasource::physical_plan::FileScanConfig)
    /// for a single homogeneous group of surviving segments that all resolve to
    /// `store_url`.
    ///
    /// `is_local` selects how footer metadata is sourced, not *whether* we
    /// optimize: both local and S3 groups wire a [`CachedParquetFileReaderFactory`]
    /// and build per-file [`ParquetAccessPlan`]s from the inverted-index bitmap.
    /// Local groups load metadata via [`ParquetMetadataCache::get_or_load`]
    /// (size/mtime-validated, keyed by path); S3 groups load via
    /// [`ParquetMetadataCache::get_or_load_immutable`] (per-URL cache, footer
    /// offset derived from a live-size `HEAD`). The inverted-index bitmap holds
    /// global row positions within the segment's Parquet file, which align with
    /// the file's row groups identically for local and S3 segments.
    ///
    /// `statistics` is `Some((total_rows, filters_empty))` only in the
    /// single-group case; in the multi-store case it is `None` because the
    /// whole-table `total_rows` cannot be attached to an individual store group.
    #[expect(
        clippy::too_many_arguments,
        reason = "per-store scan config needs all shared scan params threaded through"
    )]
    async fn build_group_scan_config(
        &self,
        state: &dyn Session,
        store_url: &ObjectStoreUrl,
        is_local: bool,
        files: &[&(String, u64, Option<RoaringBitmap>, Option<i64>, Option<i64>)],
        predicate: Option<Arc<dyn datafusion::physical_expr::PhysicalExpr>>,
        projection: Option<&Vec<usize>>,
        limit: Option<usize>,
        statistics: Option<(Option<usize>, bool)>,
    ) -> datafusion::common::Result<datafusion::datasource::physical_plan::FileScanConfig> {
        // Build a ParquetSource with the table schema and optional predicate.
        //
        // FLA-132: honor the session-level `bloom_filter_on_read = false`
        // (default_session_config, src/lib.rs). A bare `ParquetSource::new()` resets
        // this to DataFusion's default `true`, and — unlike pushdown_filters, which
        // the FilterPushdown optimizer rescues via `|| config` — nothing reconciles
        // bloom_filter_on_read back from the session config. Left unset, DataFusion
        // re-reads each file's Parquet bloom bitset from object storage at scan time,
        // uncached, duplicating our own cached plan-time bloom pruning
        // (parquet_segment.rs `bloom_proves_absent`). We rely solely on that
        // plan-time pruning, so on-read bloom is pure wasted I/O here.
        let mut source =
            ParquetSource::new(Arc::clone(&self.schema)).with_bloom_filter_on_read(false);
        if let Some(pred) = predicate {
            source = source.with_predicate(pred);
        }

        // Resolve the object store once: it is needed both to wire the file
        // reader factory and to load footer metadata in the per-file loop below.
        // Local groups use the local filesystem store; S3 groups use the store
        // registered on the runtime env for `store_url` (via
        // register_s3_object_store in production).
        let store = if is_local {
            state
                .runtime_env()
                .object_store(ObjectStoreUrl::local_filesystem())?
        } else {
            state.runtime_env().object_store(store_url)?
        };

        // Wire the metadata cache as the file reader factory so footer reads are
        // served from the in-process cache on all queries after the first.
        // Planning pre-warms the cache (see the per-file loop) so that
        // execution's get_metadata call always gets a hit. Local groups validate
        // by size/mtime; S3 groups use immutable mode (keyed by the object URL,
        // no size/mtime validation) since remote segments are replaced in place
        // under a new key.
        if is_local {
            let factory = CachedParquetFileReaderFactory::new(
                Arc::clone(&self.parquet_metadata_cache),
                Arc::clone(&store),
            );
            source = source.with_parquet_file_reader_factory(Arc::new(factory));
        } else {
            let factory = CachedParquetFileReaderFactory::new_immutable(
                Arc::clone(&self.parquet_metadata_cache),
                Arc::clone(&store),
                store_url.as_str().to_owned(),
            );
            source = source.with_parquet_file_reader_factory(Arc::new(factory));
        }

        // Build a FileScanConfig with one file per segment. Each segment file
        // becomes its own partition, enabling parallel reads.
        let mut builder = FileScanConfigBuilder::new(store_url.clone(), Arc::new(source));

        // FLA-134: find the sort column's index in the table schema for
        // per-file statistics. Used by SegmentBoundaryTopKRule to skip
        // file groups whose min/max prove they can't contribute rows.
        let sort_col_idx = self
            .sorted_column
            .as_deref()
            .and_then(|col| self.schema.index_of(col).ok());

        for (url, file_size, bitmap, sort_max, sort_min) in files {
            // For local paths, strip the leading "/" so the object store path
            // doesn't double up the slash. For S3 URLs, strip the
            // "s3://bucket/" prefix — the object store path is relative to
            // the bucket root.
            let obj_path = url_to_object_store_path(url);
            // clone: PartitionedFile::new takes ownership; obj_path is reused below for the S3 metadata key
            let mut file = PartitionedFile::new(obj_path.clone(), *file_size);

            // If the inverted index produced a match bitmap for this segment,
            // load the Parquet footer metadata (pre-warming the cache for
            // execution) and build a ParquetAccessPlan that skips row groups
            // with zero matches. The bitmap holds global row positions within
            // the segment's Parquet file, which align with the file's row groups
            // identically for local and S3 segments — so both attach the access
            // plan. They differ only in how footer metadata is sourced: local
            // segments validate by path size/mtime; S3 segments load via the
            // per-URL immutable cache (footer offset from a live-size HEAD).
            if let Some(bm) = bitmap {
                let metadata = if is_local {
                    self.parquet_metadata_cache
                        .get_or_load(&store, Path::new(url))
                        .await
                } else {
                    let key = object_store::path::Path::from(obj_path.as_str());
                    // The location_key MUST be byte-identical to the one
                    // CachedParquetFileReaderFactory::create_reader builds at
                    // execution time (format!("{store_authority}|{path}") where
                    // store_authority == store_url.as_str() and path ==
                    // obj_location.as_ref()). Deriving it from key.as_ref()
                    // matches that path normalisation exactly, so this planning
                    // pre-warm lands a cache hit at execution instead of fetching
                    // the footer a second time.
                    let location_key = format!("{}|{}", store_url.as_str(), key.as_ref());
                    self.parquet_metadata_cache
                        .get_or_load_immutable(&store, &key, &location_key)
                        .await
                }
                .map_err(|e| {
                    datafusion::common::DataFusionError::Execution(format!(
                        "load parquet metadata for {url}: {e}"
                    ))
                })?;
                if let Some(access_plan) = build_access_plan_from_bitmap(&metadata, bm) {
                    file = file.with_extensions(Arc::new(access_plan));
                }
            }

            // FLA-134: set per-file statistics for the sort column so that
            // SegmentBoundaryTopKRule can extract min/max for boundary skip.
            // The rule reads these from the DataSourceExec's FileScanConfig
            // to build SegmentBoundaryTopKExec with per-partition boundary
            // stats.
            if let (Some(col_idx), Some(max_val), Some(min_val)) =
                (sort_col_idx, sort_max, sort_min)
            {
                let mut col_stats = vec![
                    datafusion::common::ColumnStatistics::new_unknown();
                    self.schema.fields().len()
                ];
                col_stats[col_idx] = datafusion::common::ColumnStatistics {
                    null_count: Precision::Absent,
                    min_value: Precision::Exact(ScalarValue::TimestampMillisecond(
                        Some(*min_val),
                        None,
                    )),
                    max_value: Precision::Exact(ScalarValue::TimestampMillisecond(
                        Some(*max_val),
                        None,
                    )),
                    sum_value: Precision::Absent,
                    byte_size: Precision::Absent,
                    distinct_count: Precision::Absent,
                };
                file = file.with_statistics(Arc::new(Statistics {
                    num_rows: Precision::Absent,
                    total_byte_size: Precision::Absent,
                    column_statistics: col_stats,
                }));
            }

            builder = builder.with_file(file);
        }

        // Apply projection pushdown.
        if let Some(indices) = projection {
            builder = builder.with_projection_indices(Some(indices.clone()))?;
        }

        // Apply limit pushdown.
        builder = builder.with_limit(limit);

        // Provide row-count statistics so DataFusion's AggregateStatistics
        // physical optimiser can replace COUNT(*) with a constant. Only applied
        // in the single-store case (see caller) — the whole-table count is not
        // a valid per-group statistic. Exact when no filters are applied;
        // inexact otherwise (pruning may have removed rows).
        if let Some((Some(n), filters_empty)) = statistics {
            let num_rows = if filters_empty {
                Precision::Exact(n)
            } else {
                Precision::Inexact(n)
            };
            let col_stats = vec![
                datafusion::common::ColumnStatistics::new_unknown();
                self.schema.fields().len()
            ];
            builder = builder.with_statistics(Statistics {
                num_rows,
                total_byte_size: Precision::Absent,
                column_statistics: col_stats,
            });
        }

        // FLA-126: declare the segment's physical sort ordering so DataFusion can
        // eliminate the blocking `SortExec` for `ORDER BY <sorted_column> ASC
        // LIMIT N` (the "latest N" detail-query pattern). Segments are written
        // ASC NULLS LAST on `sorted_column` (see `resolve_sorting_columns`), and
        // SQL's `ORDER BY col ASC` default is also NULLS LAST, so the declared
        // ordering matches the data exactly and the optimizer can satisfy the
        // ORDER BY directly from the scan.
        //
        // `with_output_ordering` expects the sort expression in terms of the FULL
        // table schema (DataFusion remaps it through the projection when building
        // `eq_properties`). We resolve the column against `self.schema` for that
        // reason, but only AFTER confirming the column survives this query's
        // projection — when the user projected `sorted_column` out (e.g.
        // `SELECT payload ... LIMIT N` with no ORDER BY on it), we declare NO
        // ordering rather than advertising an order over a column the output does
        // not contain. We never fabricate an ordering: resolution failure (column
        // absent from the schema) declares nothing.
        if let Some(ref col_name) = self.sorted_column
            && column_survives_projection(&self.schema, projection, col_name)
            && let Ok(col_expr) =
                datafusion::physical_expr::expressions::col(col_name, &self.schema)
            && let Some(ordering) = LexOrdering::new(vec![PhysicalSortExpr::new(
                col_expr,
                SortOptions {
                    descending: false,
                    nulls_first: false,
                },
            )])
        {
            builder = builder.with_output_ordering(vec![ordering]);
        }

        Ok(builder.build())
    }
}

// ---------------------------------------------------------------------------
// Filter extraction helpers
// ---------------------------------------------------------------------------

/// Extract equality predicates (`column = 'literal'`) from `DataFusion` filter
/// expressions. Only simple `col = scalar_string` patterns are recognized.
///
/// Returns a list of `(column_name, literal_value)` pairs.
fn extract_equality_predicates(filters: &[Expr]) -> Vec<(String, String)> {
    let mut predicates = Vec::new();
    for filter in filters {
        collect_equality_predicates(filter, &mut predicates);
    }
    predicates
}

/// Recursively walk an expression tree collecting `column = literal` pairs.
///
/// Handles AND conjunctions (both explicit `BinaryExpr { op: And }` and
/// `DataFusion`'s `Expr::and()` flattening), so that compound predicates like
/// `country = 'US' AND city = 'NYC'` produce two entries.
fn collect_equality_predicates(expr: &Expr, out: &mut Vec<(String, String)>) {
    match expr {
        Expr::BinaryExpr(binary) if binary.op == Operator::And => {
            collect_equality_predicates(&binary.left, out);
            collect_equality_predicates(&binary.right, out);
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::Eq => {
            // column = literal
            if let (Expr::Column(col), Expr::Literal(scalar, _)) =
                (binary.left.as_ref(), binary.right.as_ref())
                && let Some(s) = scalar_to_string(scalar)
            {
                out.push((col.name().to_owned(), s));
            }
            // literal = column (commutative)
            if let (Expr::Literal(scalar, _), Expr::Column(col)) =
                (binary.left.as_ref(), binary.right.as_ref())
                && let Some(s) = scalar_to_string(scalar)
            {
                out.push((col.name().to_owned(), s));
            }
        }
        _ => {}
    }
}

/// Convert a `ScalarValue` to its string representation for inverted index
/// lookup. Returns `None` for null values or unsupported types.
fn scalar_to_string(scalar: &ScalarValue) -> Option<String> {
    match scalar {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::Utf8View(Some(s))
        | ScalarValue::LargeUtf8(Some(s)) => Some(s.clone()),
        ScalarValue::Int8(Some(v)) => Some(v.to_string()),
        ScalarValue::Int16(Some(v)) => Some(v.to_string()),
        ScalarValue::Int32(Some(v)) => Some(v.to_string()),
        ScalarValue::Int64(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt8(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt16(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt32(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt64(Some(v)) => Some(v.to_string()),
        ScalarValue::Float32(Some(v)) => Some(v.to_string()),
        ScalarValue::Float64(Some(v)) => Some(v.to_string()),
        _ => None,
    }
}

/// Build a [`ParquetAccessPlan`] from a bitmap of global row positions
/// (inverted-index matches, or upsert validity bits).
///
/// Uses pre-loaded Parquet metadata to determine row group boundaries, then
/// checks whether any bitmap positions fall within each row group. Row groups
/// with zero matching rows are marked as skipped; partially-matching row
/// groups get a `RowSelection` so the reader emits exactly the bitmap's rows.
///
/// For well-formed metadata where every row offset fits in `u32`, the
/// returned plan selects exactly the bitmap positions, so it is safe to use
/// as a correctness filter (upsert validity), not just as a pruning
/// optimization. Callers relying on exactness must ensure the file's total
/// row count fits in `u32` — row groups past `u32::MAX` rows are
/// conservatively scanned in full.
///
/// Returns `None` when no plan can be built (zero row groups, or malformed
/// metadata reporting a negative row count).
pub(crate) fn build_access_plan_from_bitmap(
    metadata: &ParquetMetaData,
    bitmap: &RoaringBitmap,
) -> Option<ParquetAccessPlan> {
    let num_row_groups = metadata.num_row_groups();

    if num_row_groups == 0 {
        return None;
    }

    let mut access_plan = ParquetAccessPlan::new_all(num_row_groups);
    let mut skipped_count: usize = 0;
    let mut selection_count: usize = 0;
    let mut total_selected_rows: u64 = 0;
    let mut total_rg_rows: u64 = 0;
    let mut row_offset: u64 = 0;

    for rg_idx in 0..num_row_groups {
        let rg_meta = metadata.row_group(rg_idx);
        let rg_num_rows_i64 = rg_meta.num_rows();
        if rg_num_rows_i64 < 0 {
            tracing::debug!(
                "access plan: unexpected negative row count {} in row group {} — skipping access plan",
                rg_num_rows_i64,
                rg_idx
            );
            return None;
        }
        let rg_num_rows = rg_num_rows_i64.cast_unsigned();
        let rg_end = row_offset + rg_num_rows;

        // RoaringBitmap stores u32 values, so cap at u32::MAX.
        let start_u32 = u32::try_from(row_offset).unwrap_or(u32::MAX);
        let end_u32 = u32::try_from(rg_end).unwrap_or(u32::MAX);

        if start_u32 >= end_u32 {
            // Overflow — conservatively scan all rows in this row group.
            total_rg_rows += rg_num_rows;
            total_selected_rows += rg_num_rows;
            row_offset = rg_end;
            continue;
        }

        let cardinality = bitmap.range_cardinality(start_u32..end_u32);

        if cardinality == 0 {
            // No matching rows in this row group — skip entirely.
            access_plan.skip(rg_idx);
            skipped_count += 1;
            row_offset = rg_end;
            continue;
        }

        let rg_rows = end_u32 - start_u32;
        total_rg_rows += u64::from(rg_rows);

        if cardinality == u64::from(rg_rows) {
            // Bitmap covers ALL rows — leave as Scan (no selection needed).
            total_selected_rows += u64::from(rg_rows);
            row_offset = rg_end;
            continue;
        }

        // Build a RowSelection from the bitmap positions within this row group.
        let row_selection = bitmap_range_to_row_selection(bitmap, start_u32, end_u32);
        total_selected_rows += cardinality;
        selection_count += 1;

        access_plan.scan_selection(rg_idx, row_selection);

        row_offset = rg_end;
    }

    if skipped_count > 0 || selection_count > 0 {
        tracing::debug!(
            target: "query_profile",
            skipped_rgs = skipped_count,
            selection_rgs = selection_count,
            total_rgs = num_row_groups,
            selected_rows = total_selected_rows,
            total_rows = total_rg_rows,
            "inverted index access plan",
        );
    }

    Some(access_plan)
}

/// Convert a range of positions from a [`RoaringBitmap`] into a
/// [`RowSelection`] suitable for `DataFusion`'s Parquet reader.
///
/// The bitmap stores global row positions (u32). This function extracts
/// positions in `[rg_start, rg_end)`, converts them to row-group-local
/// offsets, and emits a sequence of `RowSelector::skip` / `select` runs.
/// Consecutive selected positions are merged into a single `select(N)` for
/// efficiency.
///
/// # Panics
///
/// Panics if `rg_start >= rg_end` (caller must ensure a valid range).
fn bitmap_range_to_row_selection(
    bitmap: &RoaringBitmap,
    rg_start: u32,
    rg_end: u32,
) -> RowSelection {
    debug_assert!(
        rg_start < rg_end,
        "bitmap_range_to_row_selection requires rg_start < rg_end"
    );

    let rg_rows = (rg_end - rg_start) as usize;
    let mut selectors: Vec<RowSelector> = Vec::new();
    let mut cursor: u32 = 0; // position within row group (0-based)

    // Iterate bitmap positions within this row group's range. Positions are
    // guaranteed to be in ascending order by RoaringBitmap.
    let mut run_start: Option<u32> = None;
    let mut run_len: u32 = 0;

    for global_pos in bitmap.range(rg_start..rg_end) {
        let local_pos = global_pos - rg_start;

        if let Some(rs) = run_start {
            if local_pos == rs + run_len {
                // Extend the current consecutive run.
                run_len += 1;
                continue;
            }
            // Flush the previous run: skip gap, then select run.
            if rs > cursor {
                selectors.push(RowSelector::skip((rs - cursor) as usize));
            }
            selectors.push(RowSelector::select(run_len as usize));
            cursor = rs + run_len;
        }

        // Start a new run at this position.
        run_start = Some(local_pos);
        run_len = 1;
    }

    // Flush the final run.
    if let Some(rs) = run_start {
        if rs > cursor {
            selectors.push(RowSelector::skip((rs - cursor) as usize));
        }
        selectors.push(RowSelector::select(run_len as usize));
        cursor = rs + run_len;
    }

    // Skip remaining rows after the last match.
    if (cursor as usize) < rg_rows {
        selectors.push(RowSelector::skip(rg_rows - cursor as usize));
    }

    RowSelection::from(selectors)
}

// ---------------------------------------------------------------------------
// Object store URL helpers
// ---------------------------------------------------------------------------

/// Determine the `ObjectStoreUrl` for a given segment URL or path string.
///
/// - `s3://bucket-name/…` → `ObjectStoreUrl::parse("s3://bucket-name/")`.
///   The store must be registered on the runtime env via
///   [`crate::register_s3_object_store`] before planning.
/// - Anything else → `ObjectStoreUrl::local_filesystem()`.
///
/// # Errors
///
/// Returns `DataFusionError::Execution` when an S3 URL is present but the
/// bucket component produces a malformed `ObjectStoreUrl`.
pub(crate) fn object_store_url_for_url(url: &str) -> datafusion::common::Result<ObjectStoreUrl> {
    url.strip_prefix("s3://").map_or_else(
        || Ok(ObjectStoreUrl::local_filesystem()),
        |rest| {
            let bucket = rest.split_once('/').map_or(rest, |(b, _)| b);
            ObjectStoreUrl::parse(format!("s3://{bucket}/")).map_err(|e| {
                datafusion::common::DataFusionError::Execution(format!(
                    "invalid S3 object store URL for segment '{url}': {e}"
                ))
            })
        },
    )
}

/// Convert a full URL or absolute path to the object store path component.
///
/// `DataFusion`'s `PartitionedFile` takes the path *within* the object store:
/// - For S3: strip `"s3://bucket-name/"` → `"tables/foo/seg/data.parquet"`
/// - For local: strip the leading `"/"` → `"data/tables/foo/seg/data.parquet"`
///
/// The `object_store` crate's `Path::from` normalises separators, so we just
/// do a string prefix strip.
fn url_to_object_store_path(url: &str) -> String {
    if let Some(rest) = url.strip_prefix("s3://") {
        // Strip "bucket/" prefix.
        return rest
            .split_once('/')
            .map_or(rest, |(_bucket, path)| path)
            .to_owned();
    }
    // Local path: strip leading "/" (object_store local fs expects no leading slash).
    url.trim_start_matches('/').to_owned()
}

/// Whether `col_name` is present in this query's projected output (FLA-126).
///
/// When `projection` is `None` every column is emitted, so any column in the
/// table schema survives. When `projection` is `Some(indices)`, the column
/// survives only if its index in the table schema appears in `indices`. A
/// column absent from the table schema entirely never survives (the caller then
/// declares no ordering rather than fabricating one).
fn column_survives_projection(
    schema: &SchemaRef,
    projection: Option<&Vec<usize>>,
    col_name: &str,
) -> bool {
    let Ok(col_idx) = schema.index_of(col_name) else {
        return false;
    };
    projection.is_none_or(|indices| indices.contains(&col_idx))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::parquet_metadata_cache::ParquetMetadataCache;
    use crate::segment::write_segment;
    use datafusion::prelude::*;
    use tempfile::TempDir;

    fn no_cache() -> Arc<ParquetMetadataCache> {
        Arc::new(ParquetMetadataCache::new(0))
    }

    /// Helper: create a small CSV file with the given rows and return its path.
    fn write_csv(dir: &std::path::Path, name: &str, content: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, content).expect("failed to write CSV file");
        path
    }

    #[tokio::test]
    async fn scan_two_segments_returns_all_rows() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).unwrap();

        // Create two CSV files with different data but the same schema.
        let csv1 = write_csv(
            &csv_dir,
            "batch1.csv",
            "city,country,population\nTokyo,Japan,13960000\nDelhi,India,11030000\n",
        );
        let csv2 = write_csv(
            &csv_dir,
            "batch2.csv",
            "city,country,population\nLondon,UK,8982000\nParis,France,2161000\nBerlin,Germany,3645000\n",
        );

        // Write two segments using the segment writer.
        let (schema1, meta1) = write_segment(
            &csv1,
            "test_table",
            &data_dir,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write_segment for batch1 should succeed");
        let (schema2, meta2) = write_segment(
            &csv2,
            "test_table",
            &data_dir,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write_segment for batch2 should succeed");

        // Schemas from both CSV files should match.
        assert_eq!(
            schema1, schema2,
            "both segments should produce the same schema"
        );

        // Collect segment directories.
        let seg1_dir = data_dir.join("tables").join("test_table").join(&meta1.id);
        let seg2_dir = data_dir.join("tables").join("test_table").join(&meta2.id);

        // Create ParquetSegments and wrap in a SegmentTable.
        let seg1 = Arc::new(ParquetSegment::new(
            seg1_dir,
            Arc::clone(&schema1),
            None,
            None,
            meta1.row_count,
        ));
        let seg2 = Arc::new(ParquetSegment::new(
            seg2_dir,
            Arc::clone(&schema1),
            None,
            None,
            meta2.row_count,
        ));
        let segment_table = SegmentTable::new(schema1, vec![seg1, seg2], no_cache());
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.register_table("test_table", Arc::new(segment_table))
            .expect("register_table should succeed");

        // Query: COUNT(*) should return 5 (2 + 3 rows).
        let df = ctx
            .sql("SELECT COUNT(*) AS cnt FROM test_table")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        assert_eq!(results.len(), 1, "should have one result batch");
        let batch = &results[0];
        let count_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .expect("count column should be Int64");
        assert_eq!(
            count_col.value(0),
            5,
            "COUNT(*) should return 5 (2 + 3 rows from two segments)"
        );
    }

    /// Single-copy step 4.4 (F2): a bare `SELECT *` (no predicate) on a segment
    /// with an upsert validity bitmap must EXCLUDE the invalidated (dead) rows.
    /// Before 4.4a the native scan applied validity only with an equality
    /// predicate, so a bare `SELECT *` returned dead rows.
    #[tokio::test]
    async fn scan_excludes_upsert_invalidated_rows_for_bare_select() {
        let tmp = TempDir::new().expect("tmp");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).unwrap();
        let csv = write_csv(
            &csv_dir,
            "b.csv",
            "city,country,population\nTokyo,Japan,1\nDelhi,India,2\nParis,France,3\n",
        );
        let (schema, meta) =
            write_segment(&csv, "t", &data_dir, None, None, None, None, None, None)
                .await
                .expect("write_segment");
        let seg_dir = data_dir.join("tables").join("t").join(&meta.id);

        // Row 1 (Delhi) is invalidated → only rows 0 (Tokyo) and 2 (Paris) valid.
        let mut valid = roaring::RoaringBitmap::new();
        valid.insert(0);
        valid.insert(2);
        let seg = Arc::new(ParquetSegment::with_index_cache_and_location(
            seg_dir,
            Arc::clone(&schema),
            None,
            None,
            Some(Arc::new(std::sync::RwLock::new(valid))),
            meta.row_count,
            Arc::new(crate::index_cache::StarTreeIndexCache::new(0)),
            None,
            None,
            None,
            None,
            meta.size_bytes,
        ));
        let segment_table = SegmentTable::new(Arc::clone(&schema), vec![seg], no_cache());
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.register_table("t", Arc::new(segment_table))
            .expect("register_table");

        // Bare SELECT * must exclude the invalidated row.
        let rows = ctx
            .sql("SELECT city FROM t ORDER BY city")
            .await
            .expect("sql")
            .collect()
            .await
            .expect("collect");
        let cities: Vec<String> = rows
            .iter()
            .flat_map(|b| {
                let c = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::StringArray>()
                    .expect("city column");
                (0..b.num_rows())
                    .map(|i| c.value(i).to_owned())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(
            cities,
            vec!["Paris".to_owned(), "Tokyo".to_owned()],
            "bare SELECT * must exclude the upsert-invalidated row (Delhi)"
        );

        // COUNT(*) must reflect validity (2, not the catalog's 3) — the
        // total_rows exact-count shortcut is disabled when invalidations exist.
        let cnt = ctx
            .sql("SELECT COUNT(*) AS c FROM t")
            .await
            .expect("sql")
            .collect()
            .await
            .expect("collect");
        let n = cnt[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .expect("count")
            .value(0);
        assert_eq!(n, 2, "COUNT(*) must exclude the invalidated row");
    }

    #[tokio::test]
    async fn scan_with_projection_pushdown() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).unwrap();

        let csv = write_csv(
            &csv_dir,
            "cities.csv",
            "city,country,population\nTokyo,Japan,13960000\nDelhi,India,11030000\n",
        );

        let (schema, meta) = write_segment(
            &csv,
            "proj_test",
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

        let seg_dir = data_dir.join("tables").join("proj_test").join(&meta.id);

        let seg = Arc::new(ParquetSegment::new(
            seg_dir,
            Arc::clone(&schema),
            None,
            None,
            meta.row_count,
        ));
        let segment_table = SegmentTable::new(schema, vec![seg], no_cache());
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.register_table("proj_test", Arc::new(segment_table))
            .expect("register_table should succeed");

        // Select only the "city" column — projection pushdown should apply.
        let df = ctx
            .sql("SELECT city FROM proj_test")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        // Verify only one column in the output.
        assert_eq!(
            results[0].num_columns(),
            1,
            "projected result should have exactly one column"
        );
        assert_eq!(
            results[0].schema().field(0).name(),
            "city",
            "projected column should be 'city'"
        );

        // Verify all rows are present.
        let row_count: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(row_count, 2, "should return 2 rows");
    }

    #[tokio::test]
    async fn scan_with_filter_pushdown() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).unwrap();

        let csv = write_csv(
            &csv_dir,
            "cities.csv",
            "city,country,population\nTokyo,Japan,13960000\nDelhi,India,11030000\nShanghai,China,24870000\n",
        );

        let (schema, meta) = write_segment(
            &csv,
            "filter_test",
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

        let seg_dir = data_dir.join("tables").join("filter_test").join(&meta.id);

        let seg = Arc::new(ParquetSegment::new(
            seg_dir,
            Arc::clone(&schema),
            None,
            None,
            meta.row_count,
        ));
        let segment_table = SegmentTable::new(schema, vec![seg], no_cache());
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.register_table("filter_test", Arc::new(segment_table))
            .expect("register_table should succeed");

        // Filter: only rows where population > 12_000_000.
        let df = ctx
            .sql("SELECT city, population FROM filter_test WHERE population > 12000000")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        let row_count: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(
            row_count, 2,
            "only Tokyo (13960000) and Shanghai (24870000) should match"
        );
    }

    #[tokio::test]
    async fn scan_empty_segments_returns_empty() {
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new(
                "id",
                datafusion::arrow::datatypes::DataType::Int64,
                false,
            ),
        ]));

        let segment_table = SegmentTable::new(schema, vec![], no_cache());
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.register_table("empty_table", Arc::new(segment_table))
            .expect("register_table should succeed");

        let df = ctx
            .sql("SELECT COUNT(*) AS cnt FROM empty_table")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        let batch = &results[0];
        let count_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .expect("count column should be Int64");
        assert_eq!(count_col.value(0), 0, "empty table should have 0 rows");
    }

    #[tokio::test]
    async fn scan_multi_segment_with_filter_across_segments() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).unwrap();

        // Segment 1: cities in Asia.
        let csv1 = write_csv(
            &csv_dir,
            "asia.csv",
            "city,country,population\nTokyo,Japan,13960000\nDelhi,India,11030000\n",
        );
        // Segment 2: cities in Europe.
        let csv2 = write_csv(
            &csv_dir,
            "europe.csv",
            "city,country,population\nLondon,UK,8982000\nParis,France,2161000\n",
        );

        let (schema, meta1) = write_segment(
            &csv1,
            "multi_test",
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
        let (_schema2, meta2) = write_segment(
            &csv2,
            "multi_test",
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

        let seg1_dir = data_dir.join("tables").join("multi_test").join(&meta1.id);
        let seg2_dir = data_dir.join("tables").join("multi_test").join(&meta2.id);

        let seg1 = Arc::new(ParquetSegment::new(
            seg1_dir,
            Arc::clone(&schema),
            None,
            None,
            meta1.row_count,
        ));
        let seg2 = Arc::new(ParquetSegment::new(
            seg2_dir,
            Arc::clone(&schema),
            None,
            None,
            meta2.row_count,
        ));
        let segment_table = SegmentTable::new(schema, vec![seg1, seg2], no_cache());
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.register_table("multi_test", Arc::new(segment_table))
            .expect("register_table should succeed");

        // Filter across both segments: country = 'Japan' should match only
        // Tokyo from segment 1.
        let df = ctx
            .sql("SELECT city FROM multi_test WHERE country = 'Japan'")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        let row_count: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(row_count, 1, "only Tokyo should match country = 'Japan'");

        // Verify the value.
        let city_col = results[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .expect("city column should be StringArray");
        assert_eq!(city_col.value(0), "Tokyo");
    }

    // -----------------------------------------------------------------------
    // Unit tests for bitmap_range_to_row_selection
    // -----------------------------------------------------------------------

    /// Helper: extract the (skip, select) run lengths from a `RowSelection`.
    fn selection_to_runs(selection: &RowSelection) -> Vec<(bool, usize)> {
        // RowSelection iterates as RowSelector values.
        selection.iter().map(|s| (s.skip, s.row_count)).collect()
    }

    #[test]
    fn bitmap_to_row_selection_single_position() {
        let mut bm = RoaringBitmap::new();
        bm.insert(5); // row 5 in a 10-row row group

        let sel = bitmap_range_to_row_selection(&bm, 0, 10);
        let runs = selection_to_runs(&sel);

        // skip(5), select(1), skip(4)
        assert_eq!(
            runs,
            vec![(true, 5), (false, 1), (true, 4)],
            "single position at index 5 in 10-row group"
        );
    }

    #[test]
    fn bitmap_to_row_selection_consecutive_positions() {
        let mut bm = RoaringBitmap::new();
        bm.insert(2);
        bm.insert(3);
        bm.insert(4);

        let sel = bitmap_range_to_row_selection(&bm, 0, 8);
        let runs = selection_to_runs(&sel);

        // skip(2), select(3), skip(3)
        assert_eq!(
            runs,
            vec![(true, 2), (false, 3), (true, 3)],
            "consecutive positions 2-4 in 8-row group"
        );
    }

    #[test]
    fn bitmap_to_row_selection_scattered_positions() {
        let mut bm = RoaringBitmap::new();
        bm.insert(0);
        bm.insert(3);
        bm.insert(7);

        let sel = bitmap_range_to_row_selection(&bm, 0, 10);
        let runs = selection_to_runs(&sel);

        // select(1), skip(2), select(1), skip(3), select(1), skip(2)
        assert_eq!(
            runs,
            vec![
                (false, 1),
                (true, 2),
                (false, 1),
                (true, 3),
                (false, 1),
                (true, 2)
            ],
            "scattered positions 0,3,7 in 10-row group"
        );
    }

    #[test]
    fn bitmap_to_row_selection_first_and_last() {
        let mut bm = RoaringBitmap::new();
        bm.insert(0);
        bm.insert(9);

        let sel = bitmap_range_to_row_selection(&bm, 0, 10);
        let runs = selection_to_runs(&sel);

        // select(1), skip(8), select(1)
        assert_eq!(
            runs,
            vec![(false, 1), (true, 8), (false, 1)],
            "first and last positions in 10-row group"
        );
    }

    #[test]
    fn bitmap_to_row_selection_with_offset() {
        // Simulate row group starting at global offset 1000.
        let mut bm = RoaringBitmap::new();
        bm.insert(1002);
        bm.insert(1003);
        bm.insert(1007);

        let sel = bitmap_range_to_row_selection(&bm, 1000, 1010);
        let runs = selection_to_runs(&sel);

        // skip(2), select(2), skip(3), select(1), skip(2)
        assert_eq!(
            runs,
            vec![(true, 2), (false, 2), (true, 3), (false, 1), (true, 2)],
            "positions 1002,1003,1007 with rg_start=1000 in 10-row group"
        );
    }

    #[test]
    fn bitmap_to_row_selection_all_selected() {
        let mut bm = RoaringBitmap::new();
        for i in 0..5 {
            bm.insert(i);
        }

        let sel = bitmap_range_to_row_selection(&bm, 0, 5);
        let runs = selection_to_runs(&sel);

        // select(5) — all rows
        assert_eq!(
            runs,
            vec![(false, 5)],
            "all positions selected in 5-row group"
        );
    }

    #[test]
    fn bitmap_to_row_selection_last_position_only() {
        let mut bm = RoaringBitmap::new();
        bm.insert(4);

        let sel = bitmap_range_to_row_selection(&bm, 0, 5);
        let runs = selection_to_runs(&sel);

        // skip(4), select(1)
        assert_eq!(
            runs,
            vec![(true, 4), (false, 1)],
            "last position only in 5-row group"
        );
    }

    #[test]
    fn bitmap_to_row_selection_mixed_runs() {
        // Two consecutive runs separated by a gap.
        let mut bm = RoaringBitmap::new();
        bm.insert(1);
        bm.insert(2);
        // gap at 3
        bm.insert(4);
        bm.insert(5);
        bm.insert(6);

        let sel = bitmap_range_to_row_selection(&bm, 0, 8);
        let runs = selection_to_runs(&sel);

        // skip(1), select(2), skip(1), select(3), skip(1)
        assert_eq!(
            runs,
            vec![(true, 1), (false, 2), (true, 1), (false, 3), (true, 1)],
            "two consecutive runs with a gap"
        );
    }

    // -----------------------------------------------------------------------
    // Unit test: build_access_plan_from_bitmap produces Selection variant
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn access_plan_uses_row_selection_for_sparse_bitmap() {
        use datafusion::arrow::array::{Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::datasource::physical_plan::parquet::RowGroupAccess;
        use parquet::arrow::ArrowWriter;
        use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};

        let tmp = TempDir::new().expect("create temp dir");
        let parquet_path = tmp.path().join("test.parquet");

        // Create a small Parquet file with 10 rows in a single row group.
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        let ids: Vec<i64> = (0..10).collect();
        let names: Vec<String> = (0..10).map(|i| format!("name_{i}")).collect();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )
        .expect("create RecordBatch");

        let file = std::fs::File::create(&parquet_path).expect("create Parquet file");
        let mut writer =
            ArrowWriter::try_new(file, Arc::clone(&schema), None).expect("create ArrowWriter");
        writer.write(&batch).expect("write batch");
        writer.close().expect("close writer");

        // Load ParquetMetaData directly — no path in build_access_plan_from_bitmap.
        let metadata = {
            let f = std::fs::File::open(&parquet_path).expect("open parquet file");
            ParquetMetaDataReader::new()
                .with_page_index_policy(PageIndexPolicy::Optional)
                .parse_and_finish(&f)
                .expect("load parquet metadata")
        };

        // Build a bitmap selecting rows 2, 5, 6 out of 10.
        let mut bitmap = RoaringBitmap::new();
        bitmap.insert(2);
        bitmap.insert(5);
        bitmap.insert(6);

        let access_plan = build_access_plan_from_bitmap(&metadata, &bitmap)
            .expect("should produce an access plan");

        // The file has 1 row group. With only 3 of 10 rows matching,
        // the access plan should use Selection (not Scan or Skip).
        let row_groups = access_plan.inner();
        assert_eq!(
            row_groups.len(),
            1,
            "access plan should have exactly 1 row group entry"
        );

        assert!(
            matches!(&row_groups[0], RowGroupAccess::Selection(_)),
            "expected RowGroupAccess::Selection for sparse bitmap, got {:?}",
            row_groups[0]
        );
    }

    /// A table with BOTH a local segment and an S3-backed segment must return
    /// all rows from both stores via per-store scan splitting. This exercises
    /// the raw-scan path (a non-aggregate `SELECT`), which previously built a
    /// single `ObjectStoreUrl` from the first surviving segment and silently
    /// failed to resolve the other store's files. The fix groups segments by
    /// resolved `ObjectStoreUrl` and unions one `DataSourceExec` per group.
    #[tokio::test]
    async fn scan_mixed_local_and_s3_segments_returns_all_rows() {
        use datafusion::arrow::array::Array;
        use datafusion::arrow::record_batch::RecordBatch;
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjPath;

        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).unwrap();

        // Local segment: Asian cities.
        let csv_local = write_csv(
            &csv_dir,
            "local.csv",
            "city,country,population\nTokyo,Japan,13960000\nDelhi,India,11030000\n",
        );
        // S3 segment source: European cities (written locally first so we can
        // read its parquet bytes, then served from the InMemory store).
        let csv_s3 = write_csv(
            &csv_dir,
            "s3.csv",
            "city,country,population\nLondon,UK,8982000\nParis,France,2161000\nBerlin,Germany,3645000\n",
        );

        let (schema, local_meta) = write_segment(
            &csv_local,
            "test_table",
            &data_dir,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write_segment for local should succeed");
        let (schema2, s3_meta) = write_segment(
            &csv_s3,
            "test_table",
            &data_dir,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write_segment for s3 source should succeed");
        assert_eq!(schema, schema2, "both segments should share a schema");

        let local_seg_dir = data_dir
            .join("tables")
            .join("test_table")
            .join(&local_meta.id);
        let s3_seg_dir = data_dir.join("tables").join("test_table").join(&s3_meta.id);

        // Read the S3 segment's parquet bytes from where write_segment placed
        // them, then publish them into an InMemory object store under an
        // s3-style key. parquet_path() will return the s3:// URL, so the local
        // copy is never read by the scan.
        let s3_parquet_path = s3_seg_dir.join("data.parquet");
        let s3_bytes = std::fs::read(&s3_parquet_path).expect("read s3 segment parquet bytes");
        let s3_len = s3_bytes.len() as u64;
        let object_key = format!("tables/test_table/{}/data.parquet", s3_meta.id);
        let s3_url = format!("s3://test-bucket/{object_key}");

        let in_memory = InMemory::new();
        in_memory
            .put(&ObjPath::from(object_key.as_str()), s3_bytes.into())
            .await
            .expect("put s3 segment bytes into InMemory store");

        // Local segment via the standard constructor.
        let local_seg = Arc::new(ParquetSegment::new(
            local_seg_dir,
            Arc::clone(&schema),
            None,
            None,
            local_meta.row_count,
        ));

        // S3 segment: parquet_location set to the s3:// URL, size from the
        // byte length. Its own (empty) segment_dir holds no data.parquet, so
        // the scan must resolve the file against the registered s3 store.
        let s3_seg = Arc::new(ParquetSegment::with_index_cache_and_location(
            s3_seg_dir,
            Arc::clone(&schema),
            None,
            None,
            None,
            s3_meta.row_count,
            Arc::new(crate::index_cache::StarTreeIndexCache::new(usize::MAX)),
            None,
            None,
            None,
            Some(s3_url.clone()),
            s3_len,
        ));

        assert_eq!(
            s3_seg.parquet_path().as_deref(),
            Some(s3_url.as_str()),
            "s3 segment should report its s3:// URL as the parquet path"
        );
        assert_eq!(
            s3_seg.parquet_size_bytes(),
            Some(s3_len),
            "s3 segment should report the byte length as its size"
        );

        let segment_table =
            SegmentTable::new(Arc::clone(&schema), vec![local_seg, s3_seg], no_cache());
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.runtime_env().register_object_store(
            &url::Url::parse("s3://test-bucket/").unwrap(),
            Arc::new(in_memory),
        );
        ctx.register_table("test_table", Arc::new(segment_table))
            .expect("register_table should succeed");

        // Raw scan (NOT an aggregate) — this is the broken path. Order by
        // population for deterministic comparison.
        let sql = "SELECT city, country, population FROM test_table ORDER BY population";
        let df = ctx.sql(sql).await.expect("SQL query should succeed");

        // Assert the physical plan is a UnionExec over two DataSourceExec —
        // proving per-store scan splitting actually happened.
        let plan = df
            .clone()
            .create_physical_plan()
            .await
            .expect("physical plan should build");
        let union = find_union_exec(plan.as_ref())
            .expect("mixed-store scan must produce a UnionExec over per-store DataSourceExec");
        assert_eq!(
            union.children().len(),
            2,
            "UnionExec should have one child per store group (local + s3)"
        );
        // Each union branch must bottom out in a DataSourceExec (the per-store
        // Parquet scan). The optimizer may wrap a branch in SortExec for the
        // ORDER BY, so search the subtree rather than expecting a bare scan.
        for child in union.children() {
            assert!(
                contains_data_source_exec(child.as_ref()),
                "each UnionExec branch must contain a DataSourceExec, got {child:?}"
            );
        }

        let results = df.collect().await.expect("collect should succeed");
        let row_count: usize = results.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(
            row_count, 5,
            "should return all 5 rows (2 local + 3 s3) — a partial scan would return fewer"
        );

        // Verify the exact set of cities, proving BOTH stores were scanned.
        let mut cities: Vec<String> = Vec::new();
        for batch in &results {
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
                .expect("city column should be Utf8");
            for i in 0..col.len() {
                cities.push(col.value(i).to_owned());
            }
        }
        cities.sort();
        assert_eq!(
            cities,
            vec![
                "Berlin".to_owned(),
                "Delhi".to_owned(),
                "London".to_owned(),
                "Paris".to_owned(),
                "Tokyo".to_owned(),
            ],
            "rows from both the local store (Tokyo, Delhi) and the s3 store \
             (London, Paris, Berlin) must be present"
        );
    }

    /// FLA-112 Gap #2: a `SegmentTable` over an S3-backed segment must serve
    /// the Parquet footer from the shared metadata cache on the second query
    /// instead of re-reading it from object storage. The immutable reader
    /// factory keys by the object URL and increments `miss_count` only on the
    /// first footer load, so a second identical query must NOT increase
    /// `miss_count`. A test that passed without the wiring (`DataFusion`'s
    /// default factory) would see `miss_count` stay at 0 — here it is exactly 1
    /// after the first query and unchanged after the second, proving the cache
    /// is on the S3 scan path.
    #[tokio::test]
    async fn s3_segment_footer_served_from_cache_on_second_query() {
        use datafusion::arrow::record_batch::RecordBatch;
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjPath;

        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).unwrap();

        let csv = write_csv(
            &csv_dir,
            "s3.csv",
            "city,country,population\nLondon,UK,8982000\nParis,France,2161000\nBerlin,Germany,3645000\n",
        );

        let (schema, s3_meta) = write_segment(
            &csv,
            "test_table",
            &data_dir,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write_segment for s3 source should succeed");

        let s3_seg_dir = data_dir.join("tables").join("test_table").join(&s3_meta.id);
        let s3_parquet_path = s3_seg_dir.join("data.parquet");
        let s3_bytes = std::fs::read(&s3_parquet_path).expect("read s3 segment parquet bytes");
        let s3_len = s3_bytes.len() as u64;
        let object_key = format!("tables/test_table/{}/data.parquet", s3_meta.id);
        let s3_url = format!("s3://test-bucket/{object_key}");

        let in_memory = InMemory::new();
        in_memory
            .put(&ObjPath::from(object_key.as_str()), s3_bytes.into())
            .await
            .expect("put s3 segment bytes into InMemory store");

        let s3_seg = Arc::new(ParquetSegment::with_index_cache_and_location(
            s3_seg_dir,
            Arc::clone(&schema),
            None,
            None,
            None,
            s3_meta.row_count,
            Arc::new(crate::index_cache::StarTreeIndexCache::new(usize::MAX)),
            None,
            None,
            None,
            Some(s3_url.clone()),
            s3_len,
        ));

        // Shared cache with a non-zero budget so footer metadata is retained.
        let cache = Arc::new(ParquetMetadataCache::new(1024));
        let segment_table =
            SegmentTable::new(Arc::clone(&schema), vec![s3_seg], Arc::clone(&cache));

        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.runtime_env().register_object_store(
            &url::Url::parse("s3://test-bucket/").unwrap(),
            Arc::new(in_memory),
        );
        ctx.register_table("test_table", Arc::new(segment_table))
            .expect("register_table should succeed");

        let sql = "SELECT city, country, population FROM test_table ORDER BY population";

        // First query — fetches and caches the footer (one miss).
        let results1 = ctx
            .sql(sql)
            .await
            .expect("sql1")
            .collect()
            .await
            .expect("collect1");
        let rows1: usize = results1.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows1, 3, "first query must return all S3 rows");
        let misses_after_first = cache.miss_count();
        assert_eq!(
            misses_after_first, 1,
            "first query must load the S3 footer exactly once (got {misses_after_first})"
        );

        // Second identical query — footer must come from the cache: no new miss.
        let results2 = ctx
            .sql(sql)
            .await
            .expect("sql2")
            .collect()
            .await
            .expect("collect2");
        let rows2: usize = results2.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows2, rows1, "second query must return identical row count");
        assert_eq!(
            cache.miss_count(),
            misses_after_first,
            "second query must serve the S3 footer from cache (no new miss)"
        );
    }

    /// Write a segment from `csv_content`, publish its Parquet bytes into a
    /// fresh `InMemory` store at `object_key`, register that store under
    /// `s3://{bucket}/`, and return an S3-backed [`ParquetSegment`] for it.
    ///
    /// Used by [`immutable_footer_cache_key_is_bucket_qualified`] to stand up
    /// two distinct buckets that hold different segments at the SAME relative
    /// key.
    async fn publish_s3_segment(
        ctx: &SessionContext,
        csv_dir: &std::path::Path,
        data_dir: &std::path::Path,
        bucket: &str,
        object_key: &str,
        csv_content: &str,
    ) -> (SchemaRef, Arc<ParquetSegment>) {
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjPath;

        let csv = write_csv(csv_dir, &format!("{bucket}.csv"), csv_content);
        let table_name = format!("{bucket}_table");
        let (schema, meta) = write_segment(
            &csv,
            &table_name,
            data_dir,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap_or_else(|e| panic!("write_segment for {bucket}: {e}"));

        let seg_dir = data_dir.join("tables").join(&table_name).join(&meta.id);
        let bytes = std::fs::read(seg_dir.join("data.parquet")).expect("read segment bytes");
        let len = bytes.len() as u64;

        let store = InMemory::new();
        store
            .put(&ObjPath::from(object_key), bytes.into())
            .await
            .expect("put segment bytes");
        ctx.runtime_env().register_object_store(
            &url::Url::parse(&format!("s3://{bucket}/")).unwrap(),
            Arc::new(store),
        );

        let segment = Arc::new(ParquetSegment::with_index_cache_and_location(
            seg_dir,
            Arc::clone(&schema),
            None,
            None,
            None,
            meta.row_count,
            Arc::new(crate::index_cache::StarTreeIndexCache::new(usize::MAX)),
            None,
            None,
            None,
            Some(format!("s3://{bucket}/{object_key}")),
            len,
        ));
        (schema, segment)
    }

    /// FLA-112 review fix: the immutable cache key must be qualified by the
    /// store authority (e.g. `s3://bucket/`) so two DIFFERENT buckets holding
    /// DISTINCT segments at the SAME bucket-relative object path never collide.
    ///
    /// The immutable path skips size/mtime validation, so a bare relative-path
    /// key would silently serve bucket-a's footer for bucket-b's file. Here we
    /// register two `InMemory` stores under different buckets, each holding a
    /// distinct segment at the identical relative key, share ONE
    /// `ParquetMetadataCache`, query both, and assert: (1) the query returns
    /// the rows of BOTH buckets (no cross-bucket footer mixup), and (2)
    /// `miss_count` reflects two distinct footer loads (one per bucket), not
    /// one. This test fails if the cache key is not bucket-qualified.
    #[tokio::test]
    async fn immutable_footer_cache_key_is_bucket_qualified() {
        use datafusion::arrow::record_batch::RecordBatch;

        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).unwrap();

        let ctx = SessionContext::new_with_config(crate::default_session_config());

        // SAME bucket-relative object key for BOTH segments — the collision
        // case. The bytes differ; only the bucket distinguishes them.
        let object_key = "tables/orders/seg/data.parquet";
        let (schema, seg_a) = publish_s3_segment(
            &ctx,
            &csv_dir,
            &data_dir,
            "bucket-a",
            object_key,
            "city,country,population\nTokyo,JP,13960000\nOsaka,JP,2700000\n",
        )
        .await;
        let (_schema_b, seg_b) = publish_s3_segment(
            &ctx,
            &csv_dir,
            &data_dir,
            "bucket-b",
            object_key,
            "city,country,population\nLondon,UK,8982000\nManchester,UK,553230\nLeeds,UK,789194\n",
        )
        .await;

        // ONE shared cache across both per-bucket groups.
        let cache = Arc::new(ParquetMetadataCache::new(1024));
        let segment_table =
            SegmentTable::new(Arc::clone(&schema), vec![seg_a, seg_b], Arc::clone(&cache));
        ctx.register_table("orders", Arc::new(segment_table))
            .expect("register_table should succeed");

        // The union of both segments must return all 5 rows with each bucket's
        // own data. If footers collided, one bucket's parquet would be read
        // with the other's metadata → wrong row counts or read errors.
        let results = ctx
            .sql("SELECT city, population FROM orders ORDER BY population")
            .await
            .expect("sql")
            .collect()
            .await
            .expect("collect");
        let total_rows: usize = results.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(
            total_rows, 5,
            "must return all rows from BOTH buckets (2 + 3), proving no cross-bucket footer mixup"
        );

        // Verify the actual values from BOTH buckets are present — a footer
        // mixup would not surface bucket-b's distinct cities/populations.
        let cities: Vec<String> = results
            .iter()
            .flat_map(|b| {
                let col = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::StringArray>()
                    .expect("city column is Utf8");
                (0..b.num_rows())
                    .map(|i| col.value(i).to_owned())
                    .collect::<Vec<_>>()
            })
            .collect();
        for expected in ["Tokyo", "Osaka", "London", "Manchester", "Leeds"] {
            assert!(
                cities.contains(&expected.to_owned()),
                "expected city '{expected}' from its bucket in results, got {cities:?}"
            );
        }

        // Two DISTINCT buckets → two distinct footer loads. With a bare
        // relative-path key the second bucket would hit the first's cached
        // footer and miss_count would be 1.
        assert_eq!(
            cache.miss_count(),
            2,
            "each bucket's footer must load independently (got {})",
            cache.miss_count()
        );
    }

    /// Recursively search a physical plan tree for a [`UnionExec`].
    fn find_union_exec(
        plan: &dyn ExecutionPlan,
    ) -> Option<&datafusion::physical_plan::union::UnionExec> {
        if let Some(u) = plan
            .as_any()
            .downcast_ref::<datafusion::physical_plan::union::UnionExec>()
        {
            return Some(u);
        }
        for child in plan.children() {
            if let Some(u) = find_union_exec(child.as_ref()) {
                return Some(u);
            }
        }
        None
    }

    /// Recursively check whether a physical plan subtree contains a
    /// [`DataSourceExec`](datafusion::datasource::source::DataSourceExec).
    fn contains_data_source_exec(plan: &dyn ExecutionPlan) -> bool {
        if plan
            .as_any()
            .downcast_ref::<datafusion::datasource::source::DataSourceExec>()
            .is_some()
        {
            return true;
        }
        plan.children()
            .iter()
            .any(|c| contains_data_source_exec(c.as_ref()))
    }
}
