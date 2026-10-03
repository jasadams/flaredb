use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{DFSchemaRef, DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, PlanProperties};
use datafusion::physical_plan::memory::MemoryStream;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, SendableRecordBatchStream,
};

use rayon::prelude::*;

use crate::catalog::Catalog;
use crate::column_cache::DecodedColumnCache;
use crate::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use crate::ingestion::mutable_segment::MutableSegment;
use crate::parquet_segment::ParquetSegment;
use crate::segment_query::{AggregationRequest, Segment};

/// Default cap on concurrent segment Parquet scans during a query's fan-out.
/// These scans are I/O-bound on object storage, so the cap is deliberately
/// higher than the CPU count (threads mostly wait on S3); it bounds how many
/// simultaneous object-store requests a wide fan-out may issue.
const DEFAULT_MAX_CONCURRENT_SEGMENT_SCANS: usize = 16;

/// Resolve the concurrent-scan cap, honoring the `FLAREDB_MAX_CONCURRENT_SCANS`
/// environment override (parsed once) so it can be tuned to the deployment's
/// object-store throughput without a rebuild. Falls back to
/// [`DEFAULT_MAX_CONCURRENT_SEGMENT_SCANS`] when unset or invalid.
pub(crate) fn max_concurrent_segment_scans() -> usize {
    static CAP: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *CAP.get_or_init(|| {
        std::env::var("FLAREDB_MAX_CONCURRENT_SCANS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_MAX_CONCURRENT_SEGMENT_SCANS)
    })
}

/// Scan I/O-bound segments concurrently, returning one result per segment.
///
/// Each scan is `tokio::spawn`ed as its own task so it runs across the runtime's
/// worker threads — overlapping both the S3 read latency AND the per-segment
/// `DataFusion` work (driving them all on a single `block_on` thread only
/// overlaps the I/O, leaving the CPU/setup serialized, which measured as
/// near-serial against real object storage). Bounded by
/// [`max_concurrent_segment_scans`] so a wide fan-out can't spawn unbounded
/// concurrent object-store requests. Requires a multi-threaded runtime.
fn scan_segments_concurrently(
    handle: &tokio::runtime::Handle,
    segments: Vec<Arc<dyn Segment>>,
    request: &AggregationRequest,
) -> Vec<std::result::Result<RecordBatch, String>> {
    if segments.is_empty() {
        return Vec::new();
    }
    let request = request.clone();
    tokio::task::block_in_place(|| {
        handle.block_on(async move {
            use futures::stream::StreamExt as _;
            futures::stream::iter(segments.into_iter().map(|seg| {
                let request = request.clone();
                // Spawn so the scan runs on a worker thread (true parallelism);
                // `seg` and `request` are moved in, making the task `'static`.
                async move {
                    tokio::spawn(async move { seg.query_async(&request).await })
                        .await
                        .map_err(|e| format!("segment scan task panicked: {e}"))?
                        .map_err(|e| format!("segment query failed: {e}"))
                }
            }))
            .buffer_unordered(max_concurrent_segment_scans())
            .collect::<Vec<_>>()
            .await
        })
    })
}

// ─── QueryStats ───────────────────────────────────────────────────────

/// Execution statistics for a single query, surfaced via the HTTP API
/// when the `X-Include-Stats: true` request header is present.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct QueryStats {
    /// Wall-clock time for segment execution in milliseconds.
    pub elapsed_ms: u64,
    /// Query execution path: `"STAR_TREE"`, `"FULL_SCAN"`, `"PARTIAL"`, or
    /// `"DATAFUSION"` (pure `DataFusion`, no segment query exec).
    pub path: String,
    /// Total number of segments queried.
    pub segments_total: usize,
    /// Number of segments that used a star-tree index.
    pub segments_indexed: usize,
    /// Total rows scanned across all segments (pre-reaggregation).
    pub rows_scanned: usize,
}

tokio::task_local! {
    /// Task-local slot for passing [`QueryStats`] from the DataFusion
    /// execution plan back to the HTTP handler without changing the
    /// `ExecutionPlan::execute()` return type.
    ///
    /// Each tokio task gets its own independent slot, so concurrent
    /// queries never interfere with each other.
    pub static QUERY_STATS: RefCell<Option<QueryStats>>;
}

/// Shared registry mapping table names to their active mutable segments.
///
/// Used by the [`SegmentQueryPlanner`] to include in-flight streaming data
/// in star-tree-optimized aggregation queries, and by `main.rs` to register
/// and unregister mutable segments as ingestion starts and stops.
pub type MutableSegmentsRegistry =
    Arc<RwLock<HashMap<String, Arc<RwLock<Vec<Arc<MutableSegment>>>>>>>;

// ─── SegmentQueryNode (custom logical plan node) ───────────────────────

/// A custom logical plan node that carries an [`AggregationRequest`] and a
/// (possibly qualified) [`TableReference`]. This is the logical representation
/// of a pushed-down aggregation query that will be executed against one or more
/// segments.
///
/// The reference is **bare** for owned native tables (`events`) and **fully
/// qualified** (`lake.demo.events`) for foreign Iceberg tables, so the physical
/// planner can route foreign tables to the Iceberg segment source without a
/// foreign `events` colliding with an owned `events` (Phase-2 Decision 1).
///
/// This node carries no filesystem paths or segment directories — the
/// physical planner resolves those from the catalog at planning time.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub(crate) struct SegmentQueryNode {
    table_ref: datafusion::common::TableReference,
    request: AggregationRequest,
    schema: DFSchemaRef,
}

impl SegmentQueryNode {
    /// Create a new `SegmentQueryNode` from a (bare or qualified) table
    /// reference.
    pub(crate) const fn new(
        table_ref: datafusion::common::TableReference,
        request: AggregationRequest,
        schema: DFSchemaRef,
    ) -> Self {
        Self {
            table_ref,
            request,
            schema,
        }
    }

    /// The bare table name (last component). Owned native tables look up by this
    /// name in the local catalog, exactly as before.
    pub(crate) fn table_name(&self) -> &str {
        self.table_ref.table()
    }

    /// The full (possibly qualified) reference. Used by the planner to detect a
    /// foreign Iceberg table (3-part reference whose catalog is attached).
    pub(crate) const fn table_ref(&self) -> &datafusion::common::TableReference {
        &self.table_ref
    }

    /// The aggregation request to execute against each segment.
    pub(crate) const fn request(&self) -> &AggregationRequest {
        &self.request
    }

    /// The output Arrow schema for execution.
    pub(crate) fn output_arrow_schema(&self) -> SchemaRef {
        Arc::clone(self.schema.inner())
    }
}

impl PartialOrd for SegmentQueryNode {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        self.table_ref
            .to_string()
            .partial_cmp(&other.table_ref.to_string())
    }
}

impl UserDefinedLogicalNodeCore for SegmentQueryNode {
    fn name(&self) -> &'static str {
        "SegmentQuery"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        // Leaf node — no inputs.
        vec![]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        // No expressions — all query info is stored in the node's fields.
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "SegmentQuery: table={}, group_by=[{}], aggregates={}, predicates={}",
            self.table_ref,
            self.request.group_by.join(", "),
            self.request.aggregates.len(),
            self.request.predicates.len(),
        )
    }

    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        // Nothing to rewrite — this is a leaf node with no expressions.
        Ok(self.clone())
    }
}

// ─── SegmentQueryExec (physical execution plan) ────────────────────────

/// Physical execution plan that calls `segment.query()` on each segment
/// and re-aggregates the results into a single output batch.
///
/// This plan is segment-implementation-agnostic: each segment decides
/// internally whether to use a star-tree index or scan raw Parquet data.
/// The exec only cares about the `Segment` trait.
pub(crate) struct SegmentQueryExec {
    table_name: String,
    segments: Vec<Arc<dyn Segment>>,
    request: AggregationRequest,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    /// Cached `SessionContext` with scan-path parquet files pre-registered.
    /// Built once in `new()`, reused on every `execute()` call.
    scan_ctx: Option<Arc<ScanContext>>,
    /// Cached `SessionContext` with cube index parquet files pre-registered.
    cube_ctx: Option<Arc<ScanContext>>,
}

/// Pre-built `DataFusion` context for batched parquet scanning.
struct ScanContext {
    ctx: datafusion::prelude::SessionContext,
    view_name: String,
}

impl fmt::Debug for SegmentQueryExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentQueryExec")
            .field("segments_count", &self.segments.len())
            .field("request", &self.request)
            .field("schema", &self.schema)
            .field("has_scan_ctx", &self.scan_ctx.is_some())
            .finish_non_exhaustive()
    }
}

impl SegmentQueryExec {
    /// Create a new `SegmentQueryExec`.
    ///
    /// Pre-registers scan-path parquet files into a cached
    /// `SessionContext` so `execute()` doesn't pay setup cost per query.
    #[cfg(test)]
    pub(crate) fn new(
        table_name: String,
        segments: Vec<Arc<dyn Segment>>,
        request: AggregationRequest,
        schema: SchemaRef,
        object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
    ) -> Self {
        Self::new_with_runtime(
            table_name,
            segments,
            request,
            schema,
            object_store_config,
            None,
        )
    }

    fn new_with_runtime(
        table_name: String,
        segments: Vec<Arc<dyn Segment>>,
        request: AggregationRequest,
        schema: SchemaRef,
        object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
        runtime: Option<&Arc<RuntimeEnv>>,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));

        // Prune segments whose cheap indexes (stats, bloom, inverted)
        // prove no rows can match. Uses `can_prune()` which avoids the
        // expensive validity bitmap intersection — O(1)/O(index) instead
        // of O(dead-rows) on upsert tables during compaction.
        let pre_prune = segments.len();
        let segments: Vec<Arc<dyn Segment>> = segments
            .into_iter()
            .filter(|seg| !seg.can_prune(&request))
            .collect();
        let pruned_count = pre_prune - segments.len();
        if pruned_count > 0 {
            tracing::debug!(
                target: "query_profile",
                table = %table_name,
                pruned = pruned_count,
                remaining = segments.len(),
                "index-based segment pruning",
            );
        }

        // Collect cube index paths from segments that have cube indexes
        // covering this query (but NOT star-tree — star-tree is faster
        // and handled via rayon).
        let mut cube_paths: Vec<String> = Vec::new();
        let mut cube_dimensions: Option<Vec<String>> = None;
        // Collect scan paths from segments that need full parquet scanning.
        let mut scan_paths: Vec<String> = Vec::new();

        for seg in &segments {
            if seg.can_use_index(&request) {
                // Check if it's cube-only (no star-tree). If can_use_index
                // is true due to cube, and we can get cube_index_info,
                // batch it. Otherwise it's star-tree → rayon.
                if let Some(info) = seg.cube_index_info(&request)
                    && let Some(s) = info.path.to_str()
                {
                    cube_paths.push(s.to_owned());
                    if cube_dimensions.is_none() {
                        cube_dimensions = Some(info.dimensions);
                    }
                }
                // Star-tree indexed — handled via rayon in execute(), no setup needed.
            } else if let Some(url) = seg.parquet_path()
                && !seg.has_validity_bitmap()
            {
                scan_paths.push(url);
            }
        }

        let scan_ctx = if scan_paths.is_empty() {
            None
        } else {
            match Self::build_scan_context(&scan_paths, &request, object_store_config, runtime) {
                Ok(sc) => Some(Arc::new(sc)),
                Err(e) => {
                    tracing::warn!("failed to build scan context: {e}");
                    None
                }
            }
        };

        let cube_ctx = if cube_paths.is_empty() {
            None
        } else {
            match Self::build_cube_context(
                &cube_paths,
                &request,
                cube_dimensions.as_deref().unwrap_or(&[]),
                object_store_config,
                runtime,
            ) {
                Ok(sc) => Some(Arc::new(sc)),
                Err(e) => {
                    tracing::warn!("failed to build cube context: {e}");
                    None
                }
            }
        };

        Self {
            table_name,
            segments,
            request,
            schema,
            properties,
            scan_ctx,
            cube_ctx,
        }
    }

    fn build_scan_context(
        scan_paths: &[String],
        request: &AggregationRequest,
        object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
        runtime: Option<&Arc<RuntimeEnv>>,
    ) -> anyhow::Result<ScanContext> {
        let handle = tokio::runtime::Handle::current();
        tokio::task::block_in_place(|| {
            handle.block_on(async {
                let ctx = Self::local_context(runtime);
                if let Some(s3_config) = object_store_config {
                    crate::register_s3_object_store(&ctx, s3_config)
                        .map_err(|e| anyhow::anyhow!("register S3 object store: {e}"))?;
                }
                for (i, path) in scan_paths.iter().enumerate() {
                    ctx.register_parquet(
                        &format!("_seg{i}"),
                        path,
                        datafusion::prelude::ParquetReadOptions::default(),
                    )
                    .await
                    .map_err(|e| anyhow::anyhow!("register parquet {path}: {e}"))?;
                }

                let needed = crate::parquet_segment::needed_columns(request);
                let col_list = needed.join(", ");
                let union_parts: Vec<String> = (0..scan_paths.len())
                    .map(|i| format!("SELECT {col_list} FROM _seg{i}"))
                    .collect();
                let view_sql = format!(
                    "CREATE VIEW _batched_scan AS {}",
                    union_parts.join(" UNION ALL ")
                );
                ctx.sql(&view_sql)
                    .await
                    .map_err(|e| anyhow::anyhow!("create view: {e}"))?
                    .collect()
                    .await
                    .map_err(|e| anyhow::anyhow!("execute view creation: {e}"))?;

                Ok(ScanContext {
                    ctx,
                    view_name: "_batched_scan".to_owned(),
                })
            })
        })
    }

    /// Worker-local scan and cube operators share the calling query's runtime
    /// so they reserve memory from the same pool as its other operators.
    fn local_context(runtime: Option<&Arc<RuntimeEnv>>) -> datafusion::prelude::SessionContext {
        runtime.map_or_else(
            || {
                datafusion::prelude::SessionContext::new_with_config(crate::default_session_config())
            },
            |runtime| {
                datafusion::prelude::SessionContext::new_with_config_rt(
                    crate::default_session_config(),
                    Arc::clone(runtime),
                )
            },
        )
    }

    fn build_cube_context(
        cube_paths: &[String],
        request: &AggregationRequest,
        dimensions: &[String],
        object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
        runtime: Option<&Arc<RuntimeEnv>>,
    ) -> anyhow::Result<ScanContext> {
        let handle = tokio::runtime::Handle::current();
        tokio::task::block_in_place(|| {
            handle.block_on(async {
                let ctx = Self::local_context(runtime);
                if let Some(s3_config) = object_store_config {
                    crate::register_s3_object_store(&ctx, s3_config)
                        .map_err(|e| anyhow::anyhow!("register S3 object store for cube: {e}"))?;
                }
                for (i, path) in cube_paths.iter().enumerate() {
                    ctx.register_parquet(
                        &format!("_cube{i}"),
                        path,
                        datafusion::prelude::ParquetReadOptions::default(),
                    )
                    .await
                    .map_err(|e| anyhow::anyhow!("register cube parquet {path}: {e}"))?;
                }

                // Compute the agg_mask for this query.
                let mask = compute_agg_mask(request, dimensions);

                // Build column list: group-by dims + re-aggregated metrics.
                let mut select_parts: Vec<String> = Vec::new();
                let mut group_parts: Vec<String> = Vec::new();

                for gb in &request.group_by {
                    select_parts.push(format!("\"{gb}\""));
                    group_parts.push(format!("\"{gb}\""));
                }

                for agg in &request.aggregates {
                    let cube_col = cube_metric_name(&agg.column, agg.function);
                    if agg.function == crate::segment_query::AggFunction::DistinctCountHll {
                        select_parts.push(format!("\"{cube_col}\""));
                    } else {
                        let reagg = reagg_sql(agg.function);
                        select_parts.push(format!("{reagg}(\"{cube_col}\")"));
                    }
                }

                let select_clause = select_parts.join(", ");

                // UNION ALL over all cube files, pre-filtered by mask.
                let union_parts: Vec<String> = (0..cube_paths.len())
                    .map(|i| {
                        format!("SELECT {select_clause} FROM _cube{i} WHERE _agg_mask = {mask}")
                    })
                    .collect();

                let view_body = if group_parts.is_empty() {
                    union_parts.join(" UNION ALL ")
                } else {
                    let group_clause = group_parts.join(", ");
                    format!(
                        "SELECT {select_clause} FROM ({}) GROUP BY {group_clause}",
                        union_parts.join(" UNION ALL ")
                    )
                };

                let view_sql = format!("CREATE VIEW _batched_cube AS {view_body}");
                ctx.sql(&view_sql)
                    .await
                    .map_err(|e| anyhow::anyhow!("create cube view: {e}"))?
                    .collect()
                    .await
                    .map_err(|e| anyhow::anyhow!("execute cube view creation: {e}"))?;

                Ok(ScanContext {
                    ctx,
                    view_name: "_batched_cube".to_owned(),
                })
            })
        })
    }

    /// Whether this exec will take the metadata-only `COUNT(*)` short-circuit.
    ///
    /// Used by [`crate::query_path::extract_query_path`] for plan
    /// introspection.
    pub(crate) fn is_metadata_only(&self) -> bool {
        crate::segment_query::is_metadata_count_star(&self.request)
            && self.segments.iter().all(|s| s.row_count().is_some())
    }

    /// Whether any segment can serve this request via the star-tree/cube index.
    ///
    /// When `true`, [`SegmentQueryExec::execute`] routes the request to the
    /// star-tree fan-out rather than the inverted `INDEX_COUNT` short-circuit,
    /// so the inverted index is never loaded. Shared by the runtime gate in
    /// `execute()` and the plan-time mirror [`Self::is_inverted_count`] so the
    /// two stay in lock-step.
    pub(crate) fn star_tree_servable(&self) -> bool {
        self.segments
            .iter()
            .any(|seg| seg.can_use_index(&self.request))
    }

    /// Whether this exec will take the inverted-index `COUNT(*)` short-circuit.
    ///
    /// Returns `true` when the request is a filtered `COUNT(*)`, NO segment is
    /// star-tree-servable, and every segment can produce an `IndexFilter` that
    /// supports `count()`. Mirrors the runtime gate in
    /// [`SegmentQueryExec::execute`]: a star-tree-servable filtered `COUNT(*)`
    /// is answered by the star-tree fan-out, not the inverted `INDEX_COUNT`
    /// fast-path, so it must NOT be classified as `InvertedCount`.
    /// Used by [`crate::query_path::extract_query_path`] for plan
    /// introspection.
    pub(crate) fn is_inverted_count(&self) -> bool {
        // FLA-119: if any segment is star-tree-servable, execute() routes to the
        // star-tree fan-out, not the inverted INDEX_COUNT short-circuit. Check
        // the cheap in-memory predicate FIRST so the expensive per-segment
        // build_filter() (which deserialises the inverted index) is skipped for
        // star-tree-servable shapes — mirrors the runtime gate in execute().
        !self.star_tree_servable()
            && crate::segment_query::is_filtered_count_star(&self.request)
            && self.segments.iter().all(|s| {
                s.build_filter(&self.request)
                    .is_some_and(|f| f.can_optimize_count())
            })
    }

    /// Count how many segments will use an index vs scan for this request.
    ///
    /// Used by [`crate::query_path::extract_query_path`] for plan
    /// introspection in optimization tests.
    pub(crate) fn segment_index_counts(&self) -> (usize, usize) {
        let indexed = self
            .segments
            .iter()
            .filter(|s| s.can_use_index(&self.request))
            .count();
        (indexed, self.segments.len())
    }
}

impl DisplayAs for SegmentQueryExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "SegmentQueryExec: segments={}, group_by=[{}], aggregates={}",
            self.segments.len(),
            self.request.group_by.join(", "),
            self.request.aggregates.len(),
        )
    }
}

impl ExecutionPlan for SegmentQueryExec {
    fn name(&self) -> &'static str {
        "SegmentQueryExec"
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ) -> Result<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> Result<datafusion::common::tree_node::TreeNodeRecursion> {
        // This leaf executes an aggregation request, with no physical expressions.
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        // Leaf node — no children.
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Leaf node — no children to replace.
        Ok(self)
    }

    #[allow(clippy::too_many_lines)]
    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let query_start = std::time::Instant::now();

        // Metadata-only COUNT(*): sum row counts from segment metadata without
        // touching star-tree or Parquet.
        if crate::segment_query::is_metadata_count_star(&self.request) {
            let total: Option<i64> = self.segments.iter().try_fold(0i64, |acc, seg| {
                seg.row_count()
                    .and_then(|n| i64::try_from(n).ok())
                    .and_then(|n| acc.checked_add(n))
            });
            if let Some(count) = total {
                let count_col: datafusion::arrow::array::ArrayRef =
                    Arc::new(datafusion::arrow::array::Int64Array::from(vec![count]));
                let batch = RecordBatch::try_new(Arc::clone(&self.schema), vec![count_col])
                    .map_err(|e| {
                        DataFusionError::Execution(format!("metadata count batch: {e}"))
                    })?;

                let elapsed = query_start.elapsed();
                tracing::info!(
                    "METADATA  | {table:<16} | {elapsed:>5.0?} | segments {seg_count} | count {count}",
                    table = self.table_name,
                    seg_count = self.segments.len(),
                );

                let _ = QUERY_STATS.try_with(|slot| {
                    *slot.borrow_mut() = Some(QueryStats {
                        elapsed_ms: u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
                        path: "METADATA".to_owned(),
                        segments_total: self.segments.len(),
                        segments_indexed: 0,
                        rows_scanned: 0,
                    });
                });

                let stream = MemoryStream::try_new(vec![batch], Arc::clone(&self.schema), None)?;
                return Ok(Box::pin(stream));
            }
            // If any segment returned None, fall through to normal path
        }

        // Index-filtered COUNT(*): use build_filter() to count matching rows
        // without scanning Parquet data.
        //
        // FLA-119: when the equality column is a star-tree split dimension (and
        // COUNT is a star-tree metric), the star-tree/cube fan-out below answers
        // the filtered count from the in-memory index with no inverted-index
        // load. Only take this inverted INDEX_COUNT fast-path when NO segment can
        // serve the request via the star-tree/cube index (genuine inverted-only
        // columns, e.g. a high-cardinality id, or tables with no star-tree) —
        // otherwise fall through to the star-tree fan-out below, which is the
        // exact path a non-inverted split dimension already takes. Same family
        // as #97 (gate the inverted load on star-tree serviceability).
        if crate::segment_query::is_filtered_count_star(&self.request) && !self.star_tree_servable()
        {
            let total: Option<i64> = self.segments.iter().try_fold(0i64, |acc, seg| {
                let filter = seg.build_filter(&self.request)?;
                if !filter.can_optimize_count() {
                    return None;
                }
                filter
                    .count()
                    .and_then(|n| i64::try_from(n).ok())
                    .and_then(|n| acc.checked_add(n))
            });
            if let Some(count) = total {
                let count_col: datafusion::arrow::array::ArrayRef =
                    Arc::new(datafusion::arrow::array::Int64Array::from(vec![count]));
                let batch = RecordBatch::try_new(Arc::clone(&self.schema), vec![count_col])
                    .map_err(|e| {
                        DataFusionError::Execution(format!("inverted count batch: {e}"))
                    })?;

                let elapsed = query_start.elapsed();
                tracing::info!(
                    "IDX_COUNT | {table:<16} | {elapsed:>5.0?} | segments {seg_count} | count {count}",
                    table = self.table_name,
                    seg_count = self.segments.len(),
                );

                let _ = QUERY_STATS.try_with(|slot| {
                    *slot.borrow_mut() = Some(QueryStats {
                        elapsed_ms: u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
                        path: "INDEX_COUNT".to_owned(),
                        segments_total: self.segments.len(),
                        segments_indexed: self.segments.len(),
                        rows_scanned: 0,
                    });
                });

                let stream = MemoryStream::try_new(vec![batch], Arc::clone(&self.schema), None)?;
                return Ok(Box::pin(stream));
            }
            // If any segment returned None or can't optimize count, fall through
        }

        // All segments pruned — return an empty batch with the exec's output
        // schema. This avoids a schema mismatch between reaggregate's default
        // schema (Float64 for Sum) and the optimizer's expected schema (Int64).
        if self.segments.is_empty() {
            let elapsed = query_start.elapsed();
            tracing::info!(
                "PRUNED    | {table:<16} | {elapsed:>5.0?} | all segments pruned by index",
                table = self.table_name,
            );
            let _ = QUERY_STATS.try_with(|slot| {
                *slot.borrow_mut() = Some(QueryStats {
                    elapsed_ms: u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
                    path: "PRUNED".to_owned(),
                    segments_total: 0,
                    segments_indexed: 0,
                    rows_scanned: 0,
                });
            });
            let empty = RecordBatch::new_empty(Arc::clone(&self.schema));
            let stream = MemoryStream::try_new(vec![empty], Arc::clone(&self.schema), None)?;
            return Ok(Box::pin(stream));
        }

        // Split segments into three groups:
        // 1. Star-tree indexed → query via rayon (sub-ms each)
        // 2. Cube indexed → batched into one DataFusion plan (if cube_ctx exists)
        // 3. Scan → batched into one DataFusion plan (if scan_ctx exists)
        // 4. Fallback → individual query via rayon
        let t_classify = std::time::Instant::now();
        let mut star_tree_segments: Vec<&Arc<dyn Segment>> = Vec::new();
        let mut cube_count: usize = 0;
        let mut scan_parquet_paths: Vec<String> = Vec::new();
        let mut individual_segments: Vec<&Arc<dyn Segment>> = Vec::new();

        for seg in &self.segments {
            if seg.cube_index_info(&self.request).is_some() && self.cube_ctx.is_some() {
                cube_count += 1;
            } else if seg.can_use_index(&self.request) {
                star_tree_segments.push(seg);
            } else if let Some(url) = seg.parquet_path() {
                let has_hll = self
                    .request
                    .aggregates
                    .iter()
                    .any(|a| a.function == crate::segment_query::AggFunction::DistinctCountHll);
                if self.scan_ctx.is_some() && !has_hll && !seg.has_validity_bitmap() {
                    scan_parquet_paths.push(url);
                } else {
                    individual_segments.push(seg);
                }
            } else {
                individual_segments.push(seg);
            }
        }
        let classify_us = t_classify.elapsed().as_micros();

        let index_segments = star_tree_segments.len() + cube_count;
        let scan_segments = scan_parquet_paths.len() + individual_segments.len();

        let handle = tokio::runtime::Handle::current();
        let request = &self.request;

        // Profiling: total wall-clock of the fan-out (NOT the sum of per-segment
        // times). Emitted under the `query_profile` tracing target; enable with
        // `RUST_LOG=query_profile=debug`.
        let t_fanout = std::time::Instant::now();
        let mut per_segment_batches = Vec::with_capacity(self.segments.len());

        // Star-tree segments answer from an in-memory index — CPU-bound, no I/O.
        // Run them on the rayon pool for parallel CPU.
        if !star_tree_segments.is_empty() {
            let star_results: Vec<std::result::Result<RecordBatch, String>> = star_tree_segments
                .par_iter()
                .map(|segment| {
                    let _guard = handle.enter();
                    segment
                        .query(request)
                        .map_err(|e| format!("segment query failed: {e}"))
                })
                .collect();
            for result in star_results {
                per_segment_batches.push(result.map_err(DataFusionError::Execution)?);
            }
        }

        // Individual scan segments (validity-bitmap / HLL / no-batch-context
        // fallback) read Parquet from object storage — I/O-bound. Run them as
        // bounded-concurrency async tasks so the runtime overlaps S3 read
        // latency across segments, instead of a thread blocking on each scan
        // (the cause of the analytics wedge under concurrent load: blocking
        // scans saturated the bounded pool and starved the catalog-lock holder).
        if !individual_segments.is_empty() {
            let owned: Vec<Arc<dyn Segment>> =
                individual_segments.iter().map(|s| Arc::clone(s)).collect();
            let scan_results = scan_segments_concurrently(&handle, owned, &self.request);
            for result in scan_results {
                per_segment_batches.push(result.map_err(DataFusionError::Execution)?);
            }
        }

        tracing::debug!(
            target: "query_profile",
            fanout_wall_us = t_fanout.elapsed().as_micros(),
            star_tree_segments = star_tree_segments.len(),
            scan_segments = individual_segments.len(),
            rayon_threads = rayon::current_num_threads(),
            "segment fan-out (parallel wall-clock)",
        );

        // Use the cached scan context for batched parquet scanning.
        if !scan_parquet_paths.is_empty() {
            let scan_batch = if let Some(ref sc) = self.scan_ctx {
                tokio::task::block_in_place(|| {
                    handle.block_on(execute_scan_query(&sc.ctx, &sc.view_name, request))
                })
                .map_err(|e| DataFusionError::Execution(format!("batched scan failed: {e}")))?
            } else {
                // Fallback: no cached context — scan each segment concurrently
                // (same bounded-async pattern, S3 latency overlaps).
                let fallback_segments: Vec<Arc<dyn Segment>> = self
                    .segments
                    .iter()
                    .filter(|s| !s.can_use_index(request))
                    .filter(|s| s.parquet_path().is_some())
                    .map(Arc::clone)
                    .collect();
                let results = scan_segments_concurrently(&handle, fallback_segments, request);
                let mut batches = Vec::new();
                for r in results {
                    batches.push(r.map_err(DataFusionError::Execution)?);
                }

                crate::segment_query::reaggregate(&batches, request)
                    .map_err(|e| DataFusionError::Execution(format!("reaggregate failed: {e}")))?
            };
            per_segment_batches.push(scan_batch);
        }

        // Use the cached cube context for batched cube index querying.
        // The cube view already includes _agg_mask filtering and
        // re-aggregation — just select from it directly.
        if cube_count > 0
            && let Some(ref cc) = self.cube_ctx
        {
            let cube_batch = tokio::task::block_in_place(|| {
                handle.block_on(async {
                    let batches = cc
                        .ctx
                        .sql(&format!("SELECT * FROM {}", cc.view_name))
                        .await
                        .map_err(|e| anyhow::anyhow!("cube query failed: {e}"))?
                        .collect()
                        .await
                        .map_err(|e| anyhow::anyhow!("cube collect failed: {e}"))?;
                    if batches.is_empty() {
                        let schema = crate::segment_query::build_reaggregate_schema(request);
                        Ok(RecordBatch::new_empty(schema))
                    } else if batches.len() == 1 {
                        Ok(batches.into_iter().next().unwrap())
                    } else {
                        let schema = batches[0].schema();
                        datafusion::arrow::compute::concat_batches(&schema, &batches)
                            .map_err(|e| anyhow::anyhow!("concat failed: {e}"))
                    }
                })
            })
            .map_err(|e| DataFusionError::Execution(format!("batched cube query failed: {e}")))?;
            per_segment_batches.push(cube_batch);
        }

        let rows_scanned: usize = per_segment_batches.iter().map(RecordBatch::num_rows).sum();

        // Normalize schemas: star-tree and scan paths produce identical
        // columns in the same order but with different field names
        // (e.g. "revenue_SUM" vs "sum(revenue)") and sometimes different
        // string types (Utf8 vs Utf8View). Align all batches to the first
        // non-empty schema so concat_batches in reaggregate succeeds.
        let t_normalize = std::time::Instant::now();
        if let Some(canonical) = per_segment_batches.iter().find(|b| b.num_rows() > 0) {
            let canonical_schema = canonical.schema();
            for batch in &mut per_segment_batches {
                if batch.schema() != canonical_schema
                    && batch.num_columns() == canonical_schema.fields().len()
                {
                    let columns: Vec<_> = batch
                        .columns()
                        .iter()
                        .enumerate()
                        .map(|(i, col)| {
                            let target_type = canonical_schema.field(i).data_type();
                            if col.data_type() == target_type {
                                Arc::clone(col)
                            } else {
                                datafusion::arrow::compute::cast(col.as_ref(), target_type)
                                    .unwrap_or_else(|_| Arc::clone(col))
                            }
                        })
                        .collect();
                    *batch = RecordBatch::try_new(Arc::clone(&canonical_schema), columns).map_err(
                        |e| DataFusionError::Execution(format!("schema normalization failed: {e}")),
                    )?;
                }
            }
        }
        let normalize_us = t_normalize.elapsed().as_micros();

        let t_reagg = std::time::Instant::now();
        let merged_batch =
            crate::segment_query::reaggregate(&per_segment_batches, &self.request)
                .map_err(|e| DataFusionError::Execution(format!("re-aggregation failed: {e}")))?;
        let reagg_us = t_reagg.elapsed().as_micros();

        let t_hll = std::time::Instant::now();
        let final_batch = crate::segment_query::finalize_hll_columns(&merged_batch, &self.request)
            .map_err(|e| DataFusionError::Execution(format!("HLL finalization failed: {e}")))?;
        let hll_us = t_hll.elapsed().as_micros();

        let elapsed = query_start.elapsed();

        let path_label = if scan_segments == 0 {
            "STAR_TREE"
        } else if index_segments == 0 {
            "FULL_SCAN"
        } else {
            "PARTIAL"
        };

        tracing::info!(
            "{path} | {table:<16} | {elapsed:>5.0?} | segments {idx}/{total} indexed | rows {rows}",
            path = path_label,
            table = self.table_name,
            elapsed = elapsed,
            idx = index_segments,
            total = self.segments.len(),
            rows = final_batch.num_rows(),
        );

        tracing::debug!(
            target: "query_profile",
            classify_us,
            normalize_us,
            reagg_us,
            hll_us,
            total_us = elapsed.as_micros(),
            batches = per_segment_batches.len(),
            rows_scanned,
            "execute phases",
        );

        // Store stats in the task-local if one is set by the HTTP handler.
        // The `try_with` silently succeeds if no task-local scope is active
        // (e.g. REPL queries), so this is zero-cost when stats are not requested.
        let _ = QUERY_STATS.try_with(|slot| {
            *slot.borrow_mut() = Some(QueryStats {
                elapsed_ms: u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
                path: path_label.to_owned(),
                segments_total: self.segments.len(),
                segments_indexed: index_segments,
                rows_scanned,
            });
        });

        let stream = MemoryStream::try_new(vec![final_batch], Arc::clone(&self.schema), None)?;
        Ok(Box::pin(stream))
    }
}

// ─── Cube index helpers ─────────────────────────────────────────────────

fn compute_agg_mask(request: &AggregationRequest, dimensions: &[String]) -> i32 {
    let num_dims = dimensions.len();
    #[allow(clippy::cast_possible_truncation)]
    let mut mask: i32 = (1i32 << num_dims) - 1;

    for gb in &request.group_by {
        if let Some(pos) = dimensions.iter().position(|d| d == gb) {
            mask &= !(1i32 << pos);
        }
    }
    for pred in &request.predicates {
        if let Some(pos) = dimensions.iter().position(|d| d == &pred.column) {
            mask &= !(1i32 << pos);
        }
    }
    mask
}

fn cube_metric_name(column: &str, function: crate::segment_query::AggFunction) -> String {
    let func_name = match function {
        crate::segment_query::AggFunction::Sum => "SUM",
        crate::segment_query::AggFunction::Count => "COUNT",
        crate::segment_query::AggFunction::Min => "MIN",
        crate::segment_query::AggFunction::Max => "MAX",
        crate::segment_query::AggFunction::DistinctCountHll => "DISTINCTCOUNTHLL",
    };
    format!("{column}_{func_name}")
}

const fn reagg_sql(function: crate::segment_query::AggFunction) -> &'static str {
    match function {
        crate::segment_query::AggFunction::Sum
        | crate::segment_query::AggFunction::Count
        | crate::segment_query::AggFunction::DistinctCountHll => "SUM",
        crate::segment_query::AggFunction::Min => "MIN",
        crate::segment_query::AggFunction::Max => "MAX",
    }
}

// ─── Batched scan execution ─────────────────────────────────────────────

/// Public wrapper for benchmarking the cached scan query path.
pub async fn execute_scan_query_public(
    ctx: &datafusion::prelude::SessionContext,
    view_name: &str,
    request: &AggregationRequest,
) -> anyhow::Result<RecordBatch> {
    execute_scan_query(ctx, view_name, request).await
}

/// Execute a query against a pre-registered scan context.
async fn execute_scan_query(
    ctx: &datafusion::prelude::SessionContext,
    view_name: &str,
    request: &AggregationRequest,
) -> anyhow::Result<RecordBatch> {
    use datafusion::prelude::*;

    let mut df = ctx
        .table(view_name)
        .await
        .map_err(|e| anyhow::anyhow!("failed to read scan view: {e}"))?;

    for pred in &request.predicates {
        df = df
            .filter(col(&pred.column).eq(lit(&pred.value)))
            .map_err(|e| anyhow::anyhow!("filter failed: {e}"))?;
    }

    // Range bound literals are typed to the column's schema type (raw
    // timestamp bounds arrive as epoch-millisecond strings). Collect the
    // exprs first: `df.schema()` borrows `df`, which the filter loop moves.
    let mut range_filters: Vec<Expr> = Vec::new();
    for rp in &request.range_predicates {
        let field = df
            .schema()
            .field_with_unqualified_name(&rp.column)
            .map_err(|e| {
                anyhow::anyhow!(
                    "range predicate column '{}' not in scan view: {e}",
                    rp.column
                )
            })?;
        range_filters.extend(rp.filter_exprs(field.data_type())?);
    }
    for bound_expr in range_filters {
        df = df
            .filter(bound_expr)
            .map_err(|e| anyhow::anyhow!("range filter failed: {e}"))?;
    }

    let non_hll_aggs: Vec<&crate::segment_query::AggregateExpr> = request
        .aggregates
        .iter()
        .filter(|a| a.function != crate::segment_query::AggFunction::DistinctCountHll)
        .collect();

    let group_exprs: Vec<Expr> = request.group_by.iter().map(col).collect();
    let agg_exprs: Vec<Expr> = non_hll_aggs
        .iter()
        .map(|a| crate::segment_query::build_datafusion_agg_expr(a))
        .collect();

    let df = df
        .aggregate(group_exprs, agg_exprs)
        .map_err(|e| anyhow::anyhow!("aggregate failed: {e}"))?;

    let batches = df
        .collect()
        .await
        .map_err(|e| anyhow::anyhow!("collect failed: {e}"))?;

    if batches.is_empty() {
        let schema = crate::segment_query::build_reaggregate_schema(request);
        return Ok(RecordBatch::new_empty(schema));
    }

    if batches.len() == 1 {
        return Ok(batches.into_iter().next().unwrap());
    }

    let schema = batches[0].schema();
    datafusion::arrow::compute::concat_batches(&schema, &batches)
        .map_err(|e| anyhow::anyhow!("concat failed: {e}"))
}

// ─── SegmentQueryPlanner (ExtensionPlanner) ────────────────────────────

/// Converts [`SegmentQueryNode`] logical nodes into [`SegmentQueryExec`]
/// physical execution plans.
///
/// The planner resolves the table name from the catalog to build the list
/// of concrete segment implementations. When mutable segments are registered
/// (via [`Self::with_mutable_segments`]), the planner includes them alongside
/// Parquet segments so real-time ingested data participates in optimized
/// aggregation queries.
#[derive(Debug)]
pub struct SegmentQueryPlanner {
    catalog: Arc<RwLock<Catalog>>,
    data_dir: PathBuf,
    mutable_segments: Option<MutableSegmentsRegistry>,
    /// In-memory bitmap registry for upsert invalidation bitmaps.
    /// When present, bitmap lookups avoid disk I/O entirely.
    bitmap_registry: Option<crate::bitmap_registry::BitmapRegistry>,
    /// Cache of `ParquetSegment` instances keyed by `"table_name/segment_id"`.
    /// Avoids re-reading star-tree indexes and validity bitmaps from disk on
    /// every query. Entries are evicted when a segment disappears from the
    /// catalog (e.g., after compaction replaces it).
    segment_cache: RwLock<HashMap<String, Arc<ParquetSegment>>>,
    /// Shared LRU cache for star-tree indexes. Segments created via this
    /// planner use lazy loading: indexes are loaded on first query and
    /// evicted under memory pressure.
    index_cache: Arc<StarTreeIndexCache>,
    /// Shared LRU cache for inverted indexes.
    inverted_cache: Option<Arc<InvertedIndexCache>>,
    /// Shared LRU cache for bloom filters.
    bloom_cache: Option<Arc<BloomFilterCache>>,
    /// Shared LRU cache for range indexes.
    range_cache: Option<Arc<RangeIndexCache>>,
    /// S3 object storage configuration. When set, the planner registers the
    /// S3 object store on each ephemeral `SessionContext` created by
    /// `SegmentQueryExec` and on each `ParquetSegment` that has a remote
    /// `parquet_location`.
    object_store_config: Option<std::sync::Arc<crate::object_storage::ObjectStorageConfig>>,
    /// Storage cache shared with native scans and fallback segment readers.
    column_cache: Option<Arc<DecodedColumnCache>>,
    /// SEAM 2: resolves foreign Iceberg tables to index-only star-tree segments.
    /// `None` until an Iceberg catalog is attached. When set, a qualified
    /// `SegmentQueryNode` naming a foreign catalog routes here instead of the
    /// owned `build_cached_segments` path.
    iceberg_segment_source: Option<Arc<crate::iceberg_startree::IcebergSegmentSource>>,
    /// Phase 4: the owned-table Iceberg sink. When set (alongside the segment
    /// source), an owned table's **committed** sealed segments are served from
    /// the owned Iceberg star-tree (cold tier) and only the uncommitted tail +
    /// mutable segments are served locally (hot tier). `None` → today's all-local
    /// path.
    iceberg_sink: Option<Arc<crate::iceberg_sink::IcebergSink>>,
}

/// Per-table index inputs threaded into [`SegmentQueryPlanner::build_cached_segments`].
///
/// All four are derived from the same `TableMetadata` under one catalog read
/// lock; bundling them keeps the builder signature small and the FLA-119
/// covered-column sets adjacent to the catalog seam they belong to.
#[derive(Clone, Copy)]
struct TableIndexInputs<'a> {
    star_tree_config: Option<&'a crate::star_tree::config::StarTreeConfig>,
    /// FLA-119 inverted covered-column set (drives `should_probe_inverted`).
    inverted_columns: Option<&'a Arc<[String]>>,
    /// FLA-119 bloom covered-column set (drives `should_probe_bloom`).
    bloom_columns: Option<&'a Arc<[String]>>,
    /// The shared index catalog seam used to resolve index artifacts.
    index_catalog: &'a Arc<dyn crate::index_catalog::IndexCatalog>,
}

impl SegmentQueryPlanner {
    /// Create a new `SegmentQueryPlanner` with shared index caches.
    pub fn new(
        catalog: Arc<RwLock<Catalog>>,
        data_dir: PathBuf,
        index_cache: Arc<StarTreeIndexCache>,
        inverted_cache: Option<Arc<InvertedIndexCache>>,
        bloom_cache: Option<Arc<BloomFilterCache>>,
        range_cache: Option<Arc<RangeIndexCache>>,
    ) -> Self {
        Self {
            catalog,
            data_dir,
            mutable_segments: None,
            bitmap_registry: None,
            segment_cache: RwLock::new(HashMap::new()),
            index_cache,
            inverted_cache,
            bloom_cache,
            range_cache,
            object_store_config: None,
            column_cache: None,
            iceberg_segment_source: None,
            iceberg_sink: None,
        }
    }

    /// Attach storage-owned decoded columns to fallback segment readers.
    #[must_use]
    pub fn with_column_cache(mut self, cache: Arc<DecodedColumnCache>) -> Self {
        self.column_cache = Some(cache);
        self
    }

    /// Attach the owned-table Iceberg sink (Phase 4 hybrid read). Owned tables
    /// whose committed sealed segments live in Iceberg are served from the owned
    /// Iceberg star-tree (cold) + the uncommitted local tail + mutable (hot).
    #[must_use]
    pub fn with_iceberg_sink(mut self, sink: Arc<crate::iceberg_sink::IcebergSink>) -> Self {
        self.iceberg_sink = Some(sink);
        self
    }

    /// Phase 4 hybrid split for an owned table's sealed segments.
    ///
    /// If the table has a sink AND a Ready owned Iceberg star-tree for its
    /// CURRENT snapshot (so `committed == covered`), returns `(cold_iceberg,
    /// local_tail)`: the Iceberg star-tree segment(s) for the committed data plus
    /// only the uncommitted local-tail metas. Otherwise returns
    /// `(empty, all_metas)` — today's all-local path. Never undercounts: the
    /// star-tree only serves when bound to the current snapshot, so excluding the
    /// committed local copies can never drop data Iceberg isn't covering.
    async fn owned_hybrid_split(
        &self,
        table_name: &str,
        segment_metas: Vec<crate::catalog::SegmentMetadata>,
    ) -> (Vec<Arc<dyn Segment>>, Vec<crate::catalog::SegmentMetadata>) {
        let (Some(sink), Some(source)) = (
            self.iceberg_sink.as_ref(),
            self.iceberg_segment_source.as_ref(),
        ) else {
            return (Vec::new(), segment_metas);
        };
        let owned_ref = crate::iceberg_startree::source::IcebergTableRef {
            catalog: crate::iceberg_sink::OWNED_CATALOG_NAME.to_owned(),
            namespace: sink.namespace().to_url_string(),
            table: table_name.to_owned(),
        };
        match source.segments_for(&owned_ref).await {
            Ok(cold) if !cold.is_empty() => {
                let committed = sink.committed_segment_ids(table_name).await;
                let tail = crate::iceberg_sink::local_tail_segments(&segment_metas, &committed)
                    .into_iter()
                    .cloned()
                    .collect();
                (cold, tail)
            }
            // No Ready owned star-tree. Phase 5d: serve the committed set from a
            // plain Iceberg scan (append-only only) so committed data is always
            // Iceberg-served and only the uncommitted tail stays local.
            Ok(_) => {
                self.owned_iceberg_scan_split(table_name, sink, segment_metas)
                    .await
            }
            Err(e) => {
                tracing::debug!(
                    table = %table_name,
                    error = %format!("{e:#}"),
                    "owned Iceberg cold star-tree unavailable; trying cold scan",
                );
                self.owned_iceberg_scan_split(table_name, sink, segment_metas)
                    .await
            }
        }
    }

    /// Phase 5d cold-scan split: when no owned star-tree serves, serve the
    /// committed set from an [`IcebergScanSegment`] (the current snapshot covers
    /// all committed data) and keep only the uncommitted tail local.
    ///
    /// Gated to **append-only** tables: `to_arrow` does not apply the upsert
    /// validity bitmap, so an upsert table falls back to today's all-local path
    /// until a validity-aware cold scan exists. Also all-local when nothing is
    /// committed yet (everything is the uncommitted tail) or the snapshot id is
    /// unavailable.
    async fn owned_iceberg_scan_split(
        &self,
        table_name: &str,
        sink: &Arc<crate::iceberg_sink::IcebergSink>,
        segment_metas: Vec<crate::catalog::SegmentMetadata>,
    ) -> (Vec<Arc<dyn Segment>>, Vec<crate::catalog::SegmentMetadata>) {
        if self.table_is_upsert(table_name) {
            return (Vec::new(), segment_metas);
        }
        // Append-only with locally-built per-segment star-trees (the writer builds
        // one per sealed segment at flush): serve the committed segments through
        // the normal `ParquetSegment` path so aggregations use the per-segment
        // star-tree (`startree.idx` on local disk) and only NON-covered queries
        // stream the data from the single Iceberg copy (`parquet_location` = S3).
        // A monolithic cold scan would orphan the star-tree entirely — making
        // COUNT/GROUP BY full-scan object storage and failing aggregations like
        // DISTINCTCOUNTHLL. The cold scan below is kept only for the stateless
        // replica, which has no local star-tree dirs.
        if self.has_local_star_tree(table_name, &segment_metas) {
            return (Vec::new(), segment_metas);
        }
        let committed = sink.committed_segment_ids(table_name).await;
        if committed.is_empty() {
            return (Vec::new(), segment_metas);
        }
        let Some(snapshot_id) = sink.current_snapshot_id(table_name).await else {
            return (Vec::new(), segment_metas);
        };
        let qualified = format!(
            "{}.{}.{table_name}",
            crate::iceberg_sink::OWNED_CATALOG_NAME,
            sink.namespace().to_url_string()
        );
        let scan = crate::iceberg_startree::IcebergScanSegment::new(
            sink.catalog(),
            sink.namespace().to_url_string(),
            table_name.to_owned(),
            crate::index_catalog::SnapshotId(snapshot_id),
            Arc::from(qualified.as_str()),
        );
        let tail = crate::iceberg_sink::local_tail_segments(&segment_metas, &committed)
            .into_iter()
            .cloned()
            .collect();
        (vec![Arc::new(scan) as Arc<dyn Segment>], tail)
    }

    /// Whether `table_name` is an upsert table (per the local catalog config).
    /// Cold-scan serving is gated off for these (validity not applied by scan).
    fn table_is_upsert(&self, table_name: &str) -> bool {
        self.catalog.read().is_ok_and(|cat| {
            cat.get_table(table_name)
                .is_some_and(|t| t.upsert_config().is_some())
        })
    }

    /// Whether any of `segment_metas` has a locally-built star-tree index on
    /// disk. The writer builds one per sealed segment at flush, so its committed
    /// (single-copy Iceberg) segments retain a local `startree.idx` even though
    /// their data lives only in Iceberg; a stateless replica has no local
    /// segment dirs and so returns `false` (keeping the cold-scan fallback).
    /// Used to route committed append-only serving through the per-segment
    /// star-tree path instead of a star-tree-less cold scan.
    fn has_local_star_tree(
        &self,
        table_name: &str,
        segment_metas: &[crate::catalog::SegmentMetadata],
    ) -> bool {
        let table_dir = self.data_dir.join("tables").join(table_name);
        segment_metas.iter().any(|m| {
            table_dir
                .join(&m.id)
                .join(crate::star_tree::optimizer::STAR_TREE_INDEX_FILENAME)
                .exists()
        })
    }

    /// Attach the foreign-Iceberg segment source (SEAM 2) so qualified
    /// `SegmentQueryNode`s naming an attached Iceberg catalog resolve to
    /// index-only star-tree segments.
    #[must_use]
    pub fn with_iceberg_segment_source(
        mut self,
        source: Arc<crate::iceberg_startree::IcebergSegmentSource>,
    ) -> Self {
        self.iceberg_segment_source = Some(source);
        self
    }

    /// Attach an S3 object storage configuration so S3-backed segments are
    /// queryable. When set, each `SegmentQueryExec` and each `ParquetSegment`
    /// with a remote `parquet_location` will have the S3 object store
    /// registered on their ephemeral `SessionContext`s.
    #[must_use]
    pub fn with_object_store_config(
        mut self,
        config: std::sync::Arc<crate::object_storage::ObjectStorageConfig>,
    ) -> Self {
        self.object_store_config = Some(config);
        self
    }

    /// Attach a mutable segments registry so the planner can include
    /// in-flight streaming data in query results.
    ///
    /// The registry maps table names to their active mutable segments.
    #[must_use]
    pub fn with_mutable_segments(mut self, mutable_segments: MutableSegmentsRegistry) -> Self {
        self.mutable_segments = Some(mutable_segments);
        self
    }

    /// Attach an in-memory bitmap registry so bitmap lookups avoid disk I/O.
    ///
    /// When set, `build_cached_segments` reads validity bitmaps from the
    /// registry (as shared `Arc<RwLock<RoaringBitmap>>` references) instead
    /// of loading from `valid_docs.bitmap` files on every query.
    #[must_use]
    pub fn with_bitmap_registry(
        mut self,
        bitmap_registry: crate::bitmap_registry::BitmapRegistry,
    ) -> Self {
        self.bitmap_registry = Some(bitmap_registry);
        self
    }

    /// Resolve a validity bitmap from the in-memory registry (zero disk I/O)
    /// or load from disk when no registry is available.
    ///
    /// Returns the shared `Arc<RwLock<RoaringBitmap>>` so that cached
    /// `ParquetSegment` instances always see live bitmap state — upsert
    /// invalidations modify the bitmap through the same `Arc`, eliminating
    /// the stale-cache problem that previously required `build_uncached_segments`.
    ///
    /// The registry path is the authoritative source during normal server
    /// operation. The disk path exists for tests and standalone queries
    /// that run without a registry.
    fn bitmap_from_registry_or_disk(
        &self,
        table_name: &str,
        segment_id: &str,
        segment_dir: &Path,
    ) -> Option<Arc<RwLock<roaring::RoaringBitmap>>> {
        if let Some(ref registry) = self.bitmap_registry
            && let Some(lock) = crate::bitmap_registry::get_bitmap(registry, table_name, segment_id)
        {
            return Some(lock);
        }

        // No registry or bitmap not registered — load from disk.
        // This path is used by tests and during startup before registration.
        match ParquetSegment::load_bitmap(segment_dir) {
            Ok(Some(bm)) => Some(Arc::new(RwLock::new(bm))),
            Ok(None) => None,
            Err(e) => {
                tracing::warn!(
                    segment_id = %segment_id,
                    error = %e,
                    "failed to load validity bitmap"
                );
                None
            }
        }
    }

    /// Build segments using the segment cache.
    ///
    /// Used for ALL tables (both upsert and non-upsert). For upsert tables,
    /// the cached `ParquetSegment` holds a shared `Arc<RwLock<RoaringBitmap>>`
    /// from the registry. Upsert invalidations modify the bitmap through the
    /// same `Arc`, so cached segments always see the live bitmap state — no
    /// separate uncached path is needed.
    ///
    /// Uses two-phase locking: first checks with a read lock whether all
    /// segments are cached (fast path for concurrent readers), only
    /// escalates to a write lock when there are cache misses.
    fn build_cached_segments(
        &self,
        table_name: &str,
        segment_metas: &[crate::catalog::SegmentMetadata],
        table_schema: &SchemaRef,
        index_inputs: &TableIndexInputs<'_>,
    ) -> Result<Vec<Arc<dyn Segment>>> {
        let TableIndexInputs {
            star_tree_config,
            inverted_columns,
            bloom_columns,
            index_catalog,
        } = *index_inputs;
        let current_keys: HashSet<String> = segment_metas
            .iter()
            .map(|s| format!("{table_name}/{}", s.id))
            .collect();

        // Phase 1: read lock — check if all segments are cached.
        let all_cached = {
            let cache = self.segment_cache.read().map_err(|e| {
                DataFusionError::Internal(format!("segment cache lock poisoned: {e}"))
            })?;
            current_keys.iter().all(|k| cache.contains_key(k))
        };

        if all_cached {
            // Fast path: serve entirely from read lock, no write contention.
            let cache = self.segment_cache.read().map_err(|e| {
                DataFusionError::Internal(format!("segment cache lock poisoned: {e}"))
            })?;
            return Ok(segment_metas
                .iter()
                .map(|seg| {
                    let key = format!("{table_name}/{}", seg.id);
                    Arc::clone(&cache[&key]) as Arc<dyn Segment>
                })
                .collect());
        }

        // Slow path: write lock to populate cache misses and evict stale entries.
        let mut cache = self
            .segment_cache
            .write()
            .map_err(|e| DataFusionError::Internal(format!("segment cache lock poisoned: {e}")))?;

        // Evict entries for THIS table that are no longer in the catalog
        // (e.g., after compaction replaced segments). Keep other tables' entries.
        let table_prefix = format!("{table_name}/");
        cache.retain(|key, _| {
            if key.starts_with(&table_prefix) {
                current_keys.contains(key)
            } else {
                true
            }
        });

        // Populate cache misses. Using an explicit loop (rather than
        // or_insert_with inside Iterator::map) lets us propagate errors — in
        // particular, the early-failure when a segment has a remote
        // parquet_location but no S3 config is available.
        for seg in segment_metas {
            let key = format!("{table_name}/{}", seg.id);
            if cache.contains_key(&key) {
                continue;
            }
            tracing::debug!(
                table = %table_name,
                segment_id = %seg.id,
                "segment cache miss — creating lazy-loaded segment"
            );
            let seg_dir = self.data_dir.join("tables").join(table_name).join(&seg.id);
            let bitmap = self.bitmap_from_registry_or_disk(table_name, &seg.id, &seg_dir);
            let ps = ParquetSegment::with_index_cache_and_location(
                seg_dir,
                Arc::clone(table_schema),
                star_tree_config.cloned(),
                None,
                bitmap,
                seg.row_count,
                Arc::clone(&self.index_cache),
                self.inverted_cache.as_ref().map(Arc::clone),
                self.bloom_cache.as_ref().map(Arc::clone),
                self.range_cache.as_ref().map(Arc::clone),
                seg.parquet_location.clone(),
                seg.size_bytes,
            );
            let ps = match &self.column_cache {
                Some(cache) => ps.with_column_cache(Arc::clone(cache)),
                None => ps,
            };
            // Wire in the S3 config for segments with remote Parquet locations
            // so query_via_scan_async can register the object store on its
            // ephemeral SessionContext. Fail early if the config is missing —
            // a late failure at query time produces a confusing error message.
            let ps = if seg.parquet_location.is_some() {
                let osc = self.object_store_config.as_ref().ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "segment '{}' in table '{table_name}' has a remote parquet_location \
                         but no S3 config is available — restart FlareDB with \
                         --s3-endpoint and --s3-bucket",
                        seg.id
                    ))
                })?;
                ps.with_object_store_config(Arc::clone(osc))
            } else {
                ps
            };
            // Carry the catalog's indexed-column sets so can_prune() can gate
            // inverted/bloom index-file loads on column membership (FLA-119).
            let ps = ps.with_index_columns(inverted_columns.cloned(), bloom_columns.cloned());
            // Route index artifact resolution through the shared index catalog
            // seam (FLA Phase 1).
            let ps = ps.with_index_catalog(Arc::clone(index_catalog), table_name);
            cache.insert(key, Arc::new(ps));
        }

        let segments: Vec<Arc<dyn Segment>> = segment_metas
            .iter()
            .map(|seg| {
                let key = format!("{table_name}/{}", seg.id);
                Arc::clone(&cache[&key]) as Arc<dyn Segment>
            })
            .collect();

        // Drop the write lock before returning to minimize hold time.
        drop(cache);

        Ok(segments)
    }
}

/// If `table_ref` is a fully-qualified `catalog.namespace.table` whose catalog
/// is an attached Iceberg catalog, return the foreign reference for SEAM 2.
///
/// Owned native tables are bare (no catalog component) and never match.
fn foreign_iceberg_ref(
    source: &crate::iceberg_startree::IcebergSegmentSource,
    table_ref: &datafusion::common::TableReference,
) -> Option<crate::iceberg_startree::source::IcebergTableRef> {
    let catalog = table_ref.catalog()?;
    let namespace = table_ref.schema()?;
    if !source.is_foreign_catalog(catalog) {
        return None;
    }
    Some(crate::iceberg_startree::source::IcebergTableRef {
        catalog: catalog.to_owned(),
        namespace: namespace.to_owned(),
        table: table_ref.table().to_owned(),
    })
}

#[async_trait]
impl datafusion::physical_planner::ExtensionPlanner for SegmentQueryPlanner {
    #[allow(clippy::significant_drop_tightening)]
    async fn plan_extension(
        &self,
        _planner: &dyn datafusion::physical_planner::PhysicalPlanner,
        node: &dyn datafusion::logical_expr::UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        _physical_inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn datafusion::catalog::Session,
        _planning_ctx: &datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(query_node) = node.as_any().downcast_ref::<SegmentQueryNode>() else {
            return Ok(None); // Not our node — delegate to another planner.
        };

        // SEAM 2: a qualified node naming an attached Iceberg catalog resolves to
        // index-only star-tree segments via the foreign source — never the owned
        // catalog path (which has no row for a foreign table).
        if let Some(source) = self.iceberg_segment_source.as_ref()
            && let Some(foreign) = foreign_iceberg_ref(source, query_node.table_ref())
        {
            let segments = source.segments_for(&foreign).await.map_err(|e| {
                DataFusionError::Execution(format!(
                    "failed to resolve Iceberg star-tree segments for '{}': {e:#}",
                    foreign.qualified()
                ))
            })?;
            let exec = SegmentQueryExec::new_with_runtime(
                foreign.qualified(),
                segments,
                query_node.request().clone(),
                query_node.output_arrow_schema(),
                self.object_store_config.as_deref(),
                Some(session.runtime_env()),
            );
            return Ok(Some(Arc::new(exec)));
        }

        let (
            table_schema,
            star_tree_config,
            segment_metas,
            inverted_columns,
            bloom_columns,
            index_catalog,
        ) = {
            let cat = self.catalog.read().map_err(|e| {
                DataFusionError::Internal(format!("failed to acquire catalog read lock: {e}"))
            })?;
            let table = cat.get_table(query_node.table_name()).ok_or_else(|| {
                DataFusionError::Plan(format!("table '{}' not found", query_node.table_name()))
            })?;
            // Build the per-table index overlay from catalog ground truth so
            // segment index resolution routes through the shared catalog seam
            // (FLA Phase 1). Rebuilt per plan; pure function of TableMetadata.
            let index_catalog: Arc<dyn crate::index_catalog::IndexCatalog> =
                Arc::new(crate::index_catalog::ManifestIndexCatalog::from_table(
                    query_node.table_name(),
                    table,
                ));
            (
                Arc::clone(table.schema()),
                table.star_tree_config().cloned(),
                table.segments().to_vec(),
                table.inverted_index_columns().map(Arc::<[String]>::from),
                Some(Arc::<[String]>::from(table.bloom_filter_column_names())),
                index_catalog,
            )
        };

        // Phase 4 hybrid split: committed sealed segments → owned Iceberg
        // star-tree (cold); only the uncommitted tail stays local.
        let (cold_iceberg, local_metas) = self
            .owned_hybrid_split(query_node.table_name(), segment_metas)
            .await;

        let mut segments: Vec<Arc<dyn Segment>> = self.build_cached_segments(
            query_node.table_name(),
            &local_metas,
            &table_schema,
            &TableIndexInputs {
                star_tree_config: star_tree_config.as_ref(),
                inverted_columns: inverted_columns.as_ref(),
                bloom_columns: bloom_columns.as_ref(),
                index_catalog: &index_catalog,
            },
        )?;
        // Cold tier: the owned Iceberg star-tree segment(s) for committed data.
        segments.extend(cold_iceberg);

        // Also add mutable segments if available for this table.
        if let Some(ms_registry) = &self.mutable_segments
            && let Ok(registry) = ms_registry.read()
            && let Some(table_segments) = registry.get(query_node.table_name())
            && let Ok(segs) = table_segments.read()
        {
            for seg in segs.iter() {
                segments.push(Arc::clone(seg) as Arc<dyn Segment>);
            }
        }

        let exec = SegmentQueryExec::new_with_runtime(
            query_node.table_name().to_owned(),
            segments,
            query_node.request().clone(),
            query_node.output_arrow_schema(),
            self.object_store_config.as_deref(),
            Some(session.runtime_env()),
        );
        Ok(Some(Arc::new(exec)))
    }
}

// ─── Tests ─────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::DFSchema;

    use crate::segment_query::{AggFunction, AggregateExpr, AggregationRequest, Segment};

    use super::*;

    // ─── SegmentQueryNode tests ────────────────────────────────────────

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new("sum(population)", DataType::Int64, true),
        ]))
    }

    fn test_request() -> AggregationRequest {
        AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        }
    }

    fn test_df_schema() -> DFSchemaRef {
        Arc::new(
            DFSchema::try_from(test_schema().as_ref().clone())
                .expect("should create DFSchema from Arrow schema"),
        )
    }

    #[test]
    fn segment_query_node_accessors() {
        let node = SegmentQueryNode::new(
            datafusion::common::TableReference::bare("cities"),
            test_request(),
            test_df_schema(),
        );

        assert_eq!(node.table_name(), "cities", "table_name should match");
        assert_eq!(
            node.request().group_by,
            vec!["country".to_owned()],
            "request group_by should match"
        );
        assert_eq!(
            node.output_arrow_schema(),
            test_schema(),
            "output_arrow_schema should match"
        );
    }

    #[test]
    fn segment_query_node_is_leaf() {
        let node = SegmentQueryNode::new(
            datafusion::common::TableReference::bare("cities"),
            test_request(),
            test_df_schema(),
        );

        assert!(
            <SegmentQueryNode as UserDefinedLogicalNodeCore>::inputs(&node).is_empty(),
            "should be a leaf node with no inputs"
        );
        assert!(
            <SegmentQueryNode as UserDefinedLogicalNodeCore>::expressions(&node).is_empty(),
            "should have no expressions"
        );
    }

    #[test]
    fn segment_query_node_partial_ord_by_table_name() {
        let node_a = SegmentQueryNode::new(
            datafusion::common::TableReference::bare("alpha"),
            test_request(),
            test_df_schema(),
        );
        let node_b = SegmentQueryNode::new(
            datafusion::common::TableReference::bare("beta"),
            test_request(),
            test_df_schema(),
        );

        assert!(node_a < node_b, "alpha should be ordered before beta");
    }

    // ─── SegmentQueryExec tests ────────────────────────────────────────

    /// A test-only Segment implementation that returns a fixed batch.
    #[derive(Debug)]
    struct FixedSegment {
        batch: RecordBatch,
    }

    impl Segment for FixedSegment {
        fn query(&self, _request: &AggregationRequest) -> anyhow::Result<RecordBatch> {
            Ok(self.batch.clone())
        }

        fn can_use_index(&self, _request: &AggregationRequest) -> bool {
            false
        }
    }

    fn make_test_batch(countries: &[&str], pops: &[i64]) -> RecordBatch {
        let schema = test_schema();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(
                    countries.iter().copied().collect::<Vec<&str>>(),
                )),
                Arc::new(Int64Array::from(pops.to_vec())),
            ],
        )
        .expect("should create test batch")
    }

    #[test]
    fn segment_query_exec_debug_output() {
        let exec = SegmentQueryExec::new(
            "test".to_owned(),
            vec![],
            test_request(),
            test_schema(),
            None,
        );
        let debug_str = format!("{exec:?}");
        assert!(
            debug_str.contains("SegmentQueryExec"),
            "debug output should contain SegmentQueryExec, got: {debug_str}"
        );
        assert!(
            debug_str.contains("segments_count: 0"),
            "debug output should show segment count, got: {debug_str}"
        );
    }

    #[test]
    fn segment_query_exec_is_leaf() {
        let exec = SegmentQueryExec::new(
            "test".to_owned(),
            vec![],
            test_request(),
            test_schema(),
            None,
        );
        assert!(
            exec.children().is_empty(),
            "exec should be a leaf node with no children"
        );
    }

    // execute() bridges to async via block_in_place for I/O-bound segment
    // scans, which requires a multi-threaded runtime (as production uses).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn segment_query_exec_executes_and_reaggregates() {
        // Two segments, each with partial data.
        let seg1 = Arc::new(FixedSegment {
            batch: make_test_batch(&["US", "DE"], &[100, 50]),
        }) as Arc<dyn Segment>;
        let seg2 = Arc::new(FixedSegment {
            batch: make_test_batch(&["US", "JP"], &[200, 80]),
        }) as Arc<dyn Segment>;

        let exec = SegmentQueryExec::new(
            "test".to_owned(),
            vec![seg1, seg2],
            test_request(),
            test_schema(),
            None,
        );

        let ctx = Arc::new(TaskContext::default());
        let batches = datafusion::physical_plan::collect(Arc::new(exec), ctx)
            .await
            .expect("collect should succeed");

        assert_eq!(batches.len(), 1, "should produce one output batch");
        let result = &batches[0];

        // After reaggregation: DE=50, JP=80, US=300 (sorted by reaggregate).
        assert_eq!(
            result.num_rows(),
            3,
            "should have 3 rows after reaggregation"
        );

        let countries: Vec<String> = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country column should be StringArray")
            .iter()
            .map(|v| v.expect("non-null").to_owned())
            .collect();

        let pops: Vec<i64> = result
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("pop column should be Int64Array")
            .iter()
            .map(|v| v.expect("non-null"))
            .collect();

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(pops).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 50),
                ("JP".to_owned(), 80),
                ("US".to_owned(), 300),
            ],
            "reaggregated results should be correct"
        );
    }

    #[tokio::test]
    async fn segment_query_exec_handles_empty_segments() {
        let exec = SegmentQueryExec::new(
            "test".to_owned(),
            vec![],
            test_request(),
            test_schema(),
            None,
        );

        let ctx = Arc::new(TaskContext::default());
        let batches = datafusion::physical_plan::collect(Arc::new(exec), ctx)
            .await
            .expect("collect should succeed");

        assert_eq!(batches.len(), 1, "should produce one output batch");
        assert_eq!(
            batches[0].num_rows(),
            0,
            "empty segments should produce zero rows"
        );
    }

    // ─── MutableSegment + FixedSegment integration tests ──────────────

    /// Schema used by the mutable segment integration test. Must have
    /// the raw column names (not aggregated names like "sum(population)")
    /// because the `MutableSegment` runs a full DataFusion aggregate
    /// internally.
    fn raw_table_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("population", DataType::Int64, false),
        ]))
    }

    fn make_raw_batch(countries: &[&str], pops: &[i64]) -> RecordBatch {
        let schema = raw_table_schema();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(
                    countries.iter().copied().collect::<Vec<&str>>(),
                )),
                Arc::new(Int64Array::from(pops.to_vec())),
            ],
        )
        .expect("should create raw test batch")
    }

    /// Verifies that a `SegmentQueryExec` containing both a FixedSegment
    /// (simulating a Parquet segment) and a `MutableSegment` (real-time
    /// data) re-aggregates results from both segment types correctly.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn segment_query_exec_includes_mutable_segment_data() {
        // FixedSegment: pre-aggregated result from a Parquet segment.
        // US=100, DE=50
        let fixed_seg = Arc::new(FixedSegment {
            batch: make_test_batch(&["US", "DE"], &[100, 50]),
        }) as Arc<dyn Segment>;

        // MutableSegment: raw rows that will be aggregated on the fly.
        let mutable_seg = Arc::new(MutableSegment::new(raw_table_schema(), 0, 0));
        mutable_seg
            .append(make_raw_batch(&["US", "JP", "US"], &[200, 80, 50]), 10)
            .expect("append should succeed");

        let segments: Vec<Arc<dyn Segment>> =
            vec![fixed_seg, Arc::clone(&mutable_seg) as Arc<dyn Segment>];

        let exec = SegmentQueryExec::new(
            "test".to_owned(),
            segments,
            test_request(),
            test_schema(),
            None,
        );

        let ctx = Arc::new(TaskContext::default());
        let batches = datafusion::physical_plan::collect(Arc::new(exec), ctx)
            .await
            .expect("collect should succeed");

        assert_eq!(batches.len(), 1, "should produce one output batch");
        let result = &batches[0];

        let countries: Vec<String> = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country column should be StringArray")
            .iter()
            .map(|v| v.expect("non-null").to_owned())
            .collect();

        let pops: Vec<i64> = result
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("pop column should be Int64Array")
            .iter()
            .map(|v| v.expect("non-null"))
            .collect();

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(pops).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        // FixedSegment: US=100, DE=50
        // MutableSegment (aggregated): US=250, JP=80
        // Re-aggregated: DE=50, JP=80, US=350
        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 50),
                ("JP".to_owned(), 80),
                ("US".to_owned(), 350),
            ],
            "re-aggregated results should include data from both fixed and mutable segments"
        );
    }

    // ─── QueryStats task-local tests ──────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn execute_populates_query_stats_in_task_local() {
        let seg = Arc::new(FixedSegment {
            batch: make_test_batch(&["US"], &[100]),
        }) as Arc<dyn Segment>;

        let exec = Arc::new(SegmentQueryExec::new(
            "test".to_owned(),
            vec![seg],
            test_request(),
            test_schema(),
            None,
        ));

        let stats = QUERY_STATS
            .scope(std::cell::RefCell::new(None), async {
                let ctx = Arc::new(TaskContext::default());
                let _batches = datafusion::physical_plan::collect(exec, ctx)
                    .await
                    .expect("collect should succeed");
                QUERY_STATS.with(|slot| slot.borrow().clone())
            })
            .await;

        let stats = stats.expect("stats should be populated after execution");
        assert_eq!(stats.segments_total, 1, "should report 1 total segment");
        assert_eq!(stats.segments_indexed, 0, "FixedSegment does not use index");
        assert_eq!(stats.path, "FULL_SCAN", "path should be FULL_SCAN");
        assert_eq!(
            stats.rows_scanned, 1,
            "should report 1 row scanned from the single segment batch"
        );
        assert!(
            stats.elapsed_ms < 10_000,
            "elapsed_ms should be reasonable, got {}",
            stats.elapsed_ms
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn execute_without_task_local_does_not_panic() {
        // When no QUERY_STATS scope is active (e.g. REPL usage), execute
        // should still work without errors.
        let seg = Arc::new(FixedSegment {
            batch: make_test_batch(&["US"], &[100]),
        }) as Arc<dyn Segment>;

        let exec = Arc::new(SegmentQueryExec::new(
            "test".to_owned(),
            vec![seg],
            test_request(),
            test_schema(),
            None,
        ));

        let ctx = Arc::new(TaskContext::default());
        let batches = datafusion::physical_plan::collect(exec, ctx)
            .await
            .expect("collect should succeed without task-local scope");

        assert_eq!(batches.len(), 1, "should produce one output batch");
        assert_eq!(batches[0].num_rows(), 1, "should have 1 row in result");
    }

    // ─── Segment cache tests ─────────────────────────────────────────

    #[test]
    fn segment_cache_reuses_parquet_segments() {
        use crate::catalog::{Catalog, SegmentMetadata};

        let tmp = tempfile::tempdir().expect("should create temp dir");
        let data_dir = tmp.path().to_path_buf();

        // Create a catalog with one table and one segment.
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let mut catalog = Catalog::load(&data_dir).expect("should load empty catalog");
        catalog
            .create_table("test_table", Arc::clone(&schema))
            .expect("should create table");
        catalog
            .add_segment(
                "test_table",
                SegmentMetadata {
                    id: "seg_001".to_owned(),
                    row_count: 3,
                    size_bytes: 100,
                    created_at: chrono::Utc::now(),
                    index_config_hash: None,
                    index_size_bytes: None,
                    indexed_at: None,
                    invalid_row_count: None,
                    inverted_index_hash: None,
                    bloom_filter_hash: None,
                    range_index_hash: None,
                    parquet_location: None,
                },
            )
            .expect("should add segment");
        catalog.save().expect("should save catalog");

        // Write a valid parquet file in the segment directory.
        let seg_dir = data_dir.join("tables").join("test_table").join("seg_001");
        crate::test_utils::write_valid_parquet(&seg_dir.join("data.parquet"));

        // Create the planner with a fresh catalog load.
        let catalog = Arc::new(std::sync::RwLock::new(
            Catalog::load(&data_dir).expect("should reload catalog"),
        ));
        let index_cache = Arc::new(crate::index_cache::StarTreeIndexCache::new(
            256 * 1024 * 1024,
        ));
        let planner = SegmentQueryPlanner::new(catalog, data_dir, index_cache, None, None, None);

        // Verify cache starts empty.
        assert!(
            planner.segment_cache.read().expect("read lock").is_empty(),
            "cache should start empty"
        );

        // First call to build_cached_segments — triggers cache miss.
        let segment_metas = vec![SegmentMetadata {
            id: "seg_001".to_owned(),
            row_count: 3,
            size_bytes: 100,
            created_at: chrono::Utc::now(),
            index_config_hash: None,
            index_size_bytes: None,
            indexed_at: None,
            invalid_row_count: None,
            inverted_index_hash: None,
            bloom_filter_hash: None,
            range_index_hash: None,
            parquet_location: None,
        }];
        let test_index_catalog: Arc<dyn crate::index_catalog::IndexCatalog> =
            Arc::new(crate::index_catalog::ManifestIndexCatalog::empty());
        let test_index_inputs = TableIndexInputs {
            star_tree_config: None,
            inverted_columns: None,
            bloom_columns: None,
            index_catalog: &test_index_catalog,
        };
        let first_segments = planner
            .build_cached_segments("test_table", &segment_metas, &schema, &test_index_inputs)
            .expect("first build_cached_segments should succeed");
        assert_eq!(first_segments.len(), 1, "should return one segment");

        // Verify cache now has one entry.
        assert_eq!(
            planner.segment_cache.read().expect("read lock").len(),
            1,
            "cache should have one entry after first call"
        );

        // Second call — should be a cache hit (same Arc returned).
        let second_segments = planner
            .build_cached_segments("test_table", &segment_metas, &schema, &test_index_inputs)
            .expect("second build_cached_segments should succeed");
        assert_eq!(second_segments.len(), 1, "should return one segment");

        // Prove pointer equality — the second call reused the cached Arc.
        let first_ptr = &first_segments[0] as *const Arc<dyn Segment> as *const u8;
        let second_ptr = &second_segments[0] as *const Arc<dyn Segment> as *const u8;

        // We can't use Arc::ptr_eq directly on Arc<dyn Segment> vs Arc<ParquetSegment>,
        // but we can compare the data pointers via Arc::as_ptr on the trait object.
        let first_data = Arc::as_ptr(&first_segments[0]);
        let second_data = Arc::as_ptr(&second_segments[0]);
        assert_eq!(
            first_data, second_data,
            "second call should return the same Arc (cache hit), \
             but got different pointers: first={first_ptr:?}, second={second_ptr:?}"
        );
    }

    // ─── has_local_star_tree tests ───────────────────────────────────

    /// Build a minimal planner rooted at `data_dir` for `has_local_star_tree`
    /// probing. The helper only reads `self.data_dir`, so the caches/catalog are
    /// inert here — an empty catalog and zero-byte caches suffice.
    fn planner_at(data_dir: std::path::PathBuf) -> SegmentQueryPlanner {
        let catalog = Arc::new(std::sync::RwLock::new(
            crate::catalog::Catalog::load(&data_dir).expect("load empty catalog"),
        ));
        let index_cache = Arc::new(crate::index_cache::StarTreeIndexCache::new(1024));
        SegmentQueryPlanner::new(catalog, data_dir, index_cache, None, None, None)
    }

    fn seg_meta(id: &str) -> crate::catalog::SegmentMetadata {
        crate::catalog::SegmentMetadata {
            id: id.to_owned(),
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
            // Single-copy committed segment: data lives in Iceberg (S3 URL).
            parquet_location: Some("s3://warehouse/wh/events/data-0.parquet".to_owned()),
        }
    }

    /// The single-copy writer builds a per-segment `startree.idx` on local disk
    /// even though the data copy lives only in Iceberg. `has_local_star_tree`
    /// must detect that file so committed serving routes through the per-segment
    /// star-tree path (`ParquetSegment`) instead of the star-tree-less cold scan.
    #[test]
    fn has_local_star_tree_true_when_index_file_present() {
        let tmp = tempfile::tempdir().expect("tmp");
        let data_dir = tmp.path().to_path_buf();

        // Materialize tables/events/<seg>/startree.idx (no local data.parquet —
        // this is the single-copy layout).
        let seg_dir = data_dir
            .join("tables")
            .join("events")
            .join("events__p0__o100");
        std::fs::create_dir_all(&seg_dir).expect("seg dir");
        std::fs::write(
            seg_dir.join(crate::star_tree::optimizer::STAR_TREE_INDEX_FILENAME),
            b"startree-bytes",
        )
        .expect("write startree.idx");

        let planner = planner_at(data_dir);
        assert!(
            planner.has_local_star_tree("events", &[seg_meta("events__p0__o100")]),
            "a present per-segment startree.idx must be detected (route to star-tree path)"
        );
    }

    /// The stateless replica has no local segment dirs — only the catalog entry
    /// pointing at the Iceberg copy. `has_local_star_tree` must return false so
    /// the cold-scan fallback engages.
    #[test]
    fn has_local_star_tree_false_when_index_file_absent() {
        let tmp = tempfile::tempdir().expect("tmp");
        let data_dir = tmp.path().to_path_buf();
        let planner = planner_at(data_dir);

        // No tables/events/<seg>/startree.idx on disk (replica layout).
        assert!(
            !planner.has_local_star_tree("events", &[seg_meta("events__p0__o100")]),
            "absent startree.idx must return false (keep the cold-scan fallback)"
        );
    }

    /// `any`-semantics: if even one committed segment carries a local star-tree,
    /// the table routes through the per-segment path. A sibling without an index
    /// dir must not flip the result back to false.
    #[test]
    fn has_local_star_tree_true_when_any_segment_has_index() {
        let tmp = tempfile::tempdir().expect("tmp");
        let data_dir = tmp.path().to_path_buf();

        let with_idx = data_dir
            .join("tables")
            .join("events")
            .join("events__p0__o100");
        std::fs::create_dir_all(&with_idx).expect("seg dir");
        std::fs::write(
            with_idx.join(crate::star_tree::optimizer::STAR_TREE_INDEX_FILENAME),
            b"startree-bytes",
        )
        .expect("write startree.idx");

        let planner = planner_at(data_dir);
        assert!(
            planner.has_local_star_tree(
                "events",
                &[seg_meta("events__p0__o100"), seg_meta("events__p0__o200")],
            ),
            "any segment with a local star-tree must route the table to the star-tree path"
        );
    }

    // ─── Metadata-only COUNT(*) tests ────────────────────────────────

    fn count_star_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new(
            "count(Int64(1))",
            DataType::Int64,
            true,
        )]))
    }

    fn count_star_request() -> AggregationRequest {
        AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        }
    }

    /// Stub segment that panics on `query()` but returns a known row count
    /// via `row_count()`. Used to prove the metadata path avoids star-tree/scan.
    #[derive(Debug)]
    struct MetadataOnlySegment {
        rows: usize,
    }

    impl Segment for MetadataOnlySegment {
        fn query(&self, _request: &AggregationRequest) -> anyhow::Result<RecordBatch> {
            panic!("query() should NOT be called on metadata-only path")
        }

        fn can_use_index(&self, _request: &AggregationRequest) -> bool {
            false
        }

        fn row_count(&self) -> Option<usize> {
            Some(self.rows)
        }
    }

    #[tokio::test]
    async fn metadata_count_star_avoids_query() {
        let seg1 = Arc::new(MetadataOnlySegment { rows: 100 }) as Arc<dyn Segment>;
        let seg2 = Arc::new(MetadataOnlySegment { rows: 250 }) as Arc<dyn Segment>;

        let exec = Arc::new(SegmentQueryExec::new(
            "test".to_owned(),
            vec![seg1, seg2],
            count_star_request(),
            count_star_schema(),
            None,
        ));

        let stats = QUERY_STATS
            .scope(std::cell::RefCell::new(None), async {
                let ctx = Arc::new(TaskContext::default());
                let batches = datafusion::physical_plan::collect(exec, ctx)
                    .await
                    .expect("collect should succeed");

                assert_eq!(batches.len(), 1, "should produce one output batch");
                let result = &batches[0];
                assert_eq!(result.num_rows(), 1, "COUNT(*) should produce one row");

                let count = result
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("count column should be Int64")
                    .value(0);
                assert_eq!(count, 350, "COUNT(*) should be 100 + 250 = 350");

                QUERY_STATS.with(|slot| slot.borrow().clone())
            })
            .await;

        let qs = stats.expect("stats should be populated");
        assert_eq!(qs.path, "METADATA", "path should be METADATA");
        assert_eq!(qs.segments_total, 2, "should report 2 segments");
        assert_eq!(qs.rows_scanned, 0, "metadata path scans zero rows");
    }

    /// Segment whose `row_count()` returns `None` — should fall through
    /// to the normal query path.
    #[derive(Debug)]
    struct NoMetadataSegment;

    impl Segment for NoMetadataSegment {
        fn query(&self, _request: &AggregationRequest) -> anyhow::Result<RecordBatch> {
            let schema = count_star_schema();
            Ok(
                RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![42]))])
                    .expect("should create batch"),
            )
        }

        fn can_use_index(&self, _request: &AggregationRequest) -> bool {
            false
        }
        // row_count() deliberately NOT implemented — uses default (None)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metadata_count_star_falls_through_when_row_count_unavailable() {
        let seg = Arc::new(NoMetadataSegment) as Arc<dyn Segment>;

        let exec = Arc::new(SegmentQueryExec::new(
            "test".to_owned(),
            vec![seg],
            count_star_request(),
            count_star_schema(),
            None,
        ));

        let stats = QUERY_STATS
            .scope(std::cell::RefCell::new(None), async {
                let ctx = Arc::new(TaskContext::default());
                let batches = datafusion::physical_plan::collect(exec, ctx)
                    .await
                    .expect("collect should succeed");

                assert_eq!(batches.len(), 1, "should produce one output batch");
                let result = &batches[0];
                let count = result
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("count column should be Int64")
                    .value(0);
                assert_eq!(count, 42, "should fall through to normal query() path");

                QUERY_STATS.with(|slot| slot.borrow().clone())
            })
            .await;

        let qs = stats.expect("stats should be populated");
        assert_ne!(
            qs.path, "METADATA",
            "path should NOT be METADATA when row_count returns None"
        );
    }

    #[tokio::test]
    async fn metadata_count_star_with_mutable_segment() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let ms = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .expect("batch");
        ms.append(batch, 10).expect("append");

        let stub = Arc::new(MetadataOnlySegment { rows: 50 }) as Arc<dyn Segment>;
        let mutable = ms as Arc<dyn Segment>;

        let exec = Arc::new(SegmentQueryExec::new(
            "test".to_owned(),
            vec![stub, mutable],
            count_star_request(),
            count_star_schema(),
            None,
        ));

        let stats = QUERY_STATS
            .scope(std::cell::RefCell::new(None), async {
                let ctx = Arc::new(TaskContext::default());
                let batches = datafusion::physical_plan::collect(exec, ctx)
                    .await
                    .expect("collect should succeed");

                let count = batches[0]
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("Int64")
                    .value(0);
                assert_eq!(count, 53, "50 from stub + 3 from mutable = 53");

                QUERY_STATS.with(|slot| slot.borrow().clone())
            })
            .await;

        let qs = stats.expect("stats should be populated");
        assert_eq!(
            qs.path, "METADATA",
            "mixed segments should use METADATA path"
        );
    }

    #[tokio::test]
    async fn metadata_count_star_upsert_mutable_excludes_invalidated() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let ms = Arc::new(MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50]))],
        )
        .expect("batch");
        ms.append(batch, 10).expect("append");
        ms.invalidate_row(1).expect("invalidate row 1");
        ms.invalidate_row(3).expect("invalidate row 3");

        let mutable = ms as Arc<dyn Segment>;

        let exec = Arc::new(SegmentQueryExec::new(
            "test".to_owned(),
            vec![mutable],
            count_star_request(),
            count_star_schema(),
            None,
        ));

        let stats = QUERY_STATS
            .scope(std::cell::RefCell::new(None), async {
                let ctx = Arc::new(TaskContext::default());
                let batches = datafusion::physical_plan::collect(exec, ctx)
                    .await
                    .expect("collect should succeed");

                let count = batches[0]
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("Int64")
                    .value(0);
                assert_eq!(count, 3, "5 rows - 2 invalidated = 3 live rows");

                QUERY_STATS.with(|slot| slot.borrow().clone())
            })
            .await;

        let qs = stats.expect("stats should be populated");
        assert_eq!(
            qs.path, "METADATA",
            "upsert mutable should use METADATA path"
        );
        assert_eq!(qs.rows_scanned, 0, "metadata path scans zero rows");
    }
}
