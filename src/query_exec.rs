use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};

use anyhow::Context as _;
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
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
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

/// A publication conflict occurs before execution and permits a fresh capture.
#[derive(Debug)]
struct PublicationConflict(String);
impl fmt::Display for PublicationConflict {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}
impl std::error::Error for PublicationConflict {}

pub(crate) fn publication_conflict(message: impl Into<String>) -> DataFusionError {
    DataFusionError::External(Box::new(PublicationConflict(message.into())))
}

pub(crate) fn is_publication_conflict(error: &DataFusionError) -> bool {
    matches!(error, DataFusionError::External(error) if error.is::<PublicationConflict>())
}

/// Preserve typed admission failures while allowing only transient bookkeeping
/// contention to take the same bounded fresh-capture path as publication races.
pub(crate) fn capture_admission_error(error: anyhow::Error) -> DataFusionError {
    if let Some(datafusion) = error.downcast_ref::<DataFusionError>()
        && is_publication_conflict(datafusion)
    {
        return error
            .downcast::<DataFusionError>()
            .expect("checked error type");
    }
    if let Some(capacity) = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<crate::memory_budget::CapacityError>())
    {
        return DataFusionError::External(Box::new(*capacity));
    }
    DataFusionError::External(error.into_boxed_dyn_error())
}

pub(crate) fn is_retryable_admission_error(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<DataFusionError>()
        .is_some_and(is_retryable_capture_error)
        || error.chain().any(|cause| {
            cause
                .downcast_ref::<crate::memory_budget::CapacityError>()
                .is_some_and(|capacity| {
                    capacity.kind == crate::memory_budget::CapacityErrorKind::Contended
                })
        })
}

pub(crate) fn is_retryable_capture_error(error: &DataFusionError) -> bool {
    is_publication_conflict(error)
        || std::iter::successors(Some(error as &dyn std::error::Error), |error| {
            error.source()
        })
        .any(|error| {
            error
                .downcast_ref::<crate::memory_budget::CapacityError>()
                .is_some_and(|error| {
                    error.kind == crate::memory_budget::CapacityErrorKind::Contended
                })
        })
}

/// Only typed transient capture conflicts retry; storage/query failures
/// remain errors. Each attempt prepares outside the publication fence and owns
/// its buffers until the attempt ends. Awaiting backoff allows cancellation.
pub(crate) async fn retry_publication_capture<T, F, Fut>(mut capture: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    const MAX_ATTEMPTS: u32 = 128;
    for attempt in 0..MAX_ATTEMPTS - 1 {
        match capture().await {
            Err(error) if is_retryable_capture_error(&error) => {
                tokio::time::sleep(std::time::Duration::from_millis(u64::from(
                    (attempt + 1).min(10),
                )))
                .await;
            }
            result => return result,
        }
    }
    capture().await
}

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

/// Drive bounded async scans in input order; dropping the driver drops active scans.
async fn scan_segments_concurrently(
    segments: Vec<Arc<dyn Segment>>,
    request: &AggregationRequest,
    execution: &ScanExecutionContext,
) -> Vec<std::result::Result<RecordBatch, String>> {
    use futures::{FutureExt as _, StreamExt as _};
    let scans: Vec<futures::future::BoxFuture<'static, std::result::Result<RecordBatch, String>>> =
        segments
            .into_iter()
            .map(|segment| {
                let request = request.clone();
                let execution = execution.clone();
                async move {
                    segment
                        .query_owned_with_execution(request, execution)
                        .await
                        .map_err(|error| format!("segment query failed: {error}"))
                }
                .boxed()
            })
            .collect();
    futures::stream::iter(scans)
        .buffered(max_concurrent_segment_scans())
        .collect()
        .await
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

/// Query-owned statistics shared with `DataFusion`'s spawned execution tasks.
/// Each query scope creates its own slot; cloning only shares that query's sink.
#[derive(Clone, Debug, Default)]
pub struct QueryStatsSlot {
    inner: Arc<Mutex<Option<QueryStats>>>,
}

impl QueryStatsSlot {
    /// Read the statistics published by this query, if execution has begun.
    ///
    /// # Errors
    /// Returns an error if the statistics lock was poisoned.
    pub fn snapshot(&self) -> Result<Option<QueryStats>> {
        self.inner
            .lock()
            .map(|stats| stats.clone())
            .map_err(|e| DataFusionError::Execution(format!("query statistics lock poisoned: {e}")))
    }

    fn publish(&self, stats: QueryStats) -> Result<()> {
        let mut slot = self.inner.lock().map_err(|e| {
            DataFusionError::Execution(format!("query statistics lock poisoned: {e}"))
        })?;
        *slot = Some(stats);
        drop(slot);
        Ok(())
    }
}

tokio::task_local! {
    /// Query scope whose shared sink is captured during planning/initialization,
    /// before `DataFusion` moves execution into spawned tasks.
    pub static QUERY_STATS: QueryStatsSlot;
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

type AdmittedScans = Vec<(Arc<dyn Segment>, Arc<SnapshotScanTable>)>;

/// Physical execution plan that calls `segment.query()` on each segment
/// and re-aggregates the results into a single output batch.
///
/// This plan is segment-implementation-agnostic: each segment decides
/// internally whether to use a star-tree index or scan raw Parquet data.
/// The exec only cares about the `Segment` trait.
#[derive(Clone)]
pub(crate) struct SegmentQueryExec {
    table_name: String,
    segments: Vec<Arc<dyn Segment>>,
    request: AggregationRequest,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    /// Worker context with common native providers registered as a union.
    /// Configuration and memory resources come from the invoking worker.
    scan_ctx: Option<Arc<ScanContext>>,
    batched_scan_segments: Vec<Arc<dyn Segment>>,
    admitted_scans: AdmittedScans,
    metadata_count_snapshot: Option<usize>,
    filtered_count_snapshot: Option<i64>,
    /// Cached `SessionContext` with cube index parquet files pre-registered.
    cube_ctx: Option<Arc<ScanContext>>,
    cube_segments: Vec<Arc<dyn Segment>>,
    /// Planning-time sink for child execution initialized on a spawned task.
    query_stats: Option<QueryStatsSlot>,
}

/// Pre-built `DataFusion` context for batched parquet scanning.
struct ScanContext {
    ctx: datafusion::prelude::SessionContext,
    view_name: String,
    _leases: Vec<Arc<crate::file_lifetime::FileLease>>,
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
    /// Registers native providers with explicit execution resources; covered
    /// index paths retain their specialized local execution.
    #[cfg(test)]
    pub(crate) async fn new(
        table_name: String,
        segments: Vec<Arc<dyn Segment>>,
        request: AggregationRequest,
        schema: SchemaRef,
        object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
    ) -> Self {
        Self::new_with_execution(
            table_name,
            segments,
            request,
            schema,
            object_store_config,
            None,
        )
        .await
        .expect("test segment execution context")
    }

    async fn new_with_execution(
        table_name: String,
        segments: Vec<Arc<dyn Segment>>,
        request: AggregationRequest,
        schema: SchemaRef,
        object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
        execution: Option<&ScanExecutionContext>,
    ) -> Result<Self> {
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
        let segments = Self::prune_segments(&table_name, segments, &request).await?;

        let admitted_scans =
            Self::admit_scan_providers(&segments, &request, object_store_config, execution)
                .await
                .map_err(|error| DataFusionError::External(error.into()))?;
        let metadata_count_snapshot = Self::snapshot_row_count(&segments, &admitted_scans);

        // Collect cube index paths from segments that have cube indexes
        // covering this query (but NOT star-tree — star-tree is faster
        // and handled via rayon).
        let mut cube_paths: Vec<crate::segment_query::CubeIndexInfo> = Vec::new();
        let mut cube_segments = Vec::new();
        let mut cube_dimensions: Option<Vec<String>> = None;
        // Collect scan paths from segments that need full parquet scanning.
        let mut scan_providers: Vec<Arc<dyn datafusion::catalog::TableProvider>> = Vec::new();
        let mut batched_scan_segments = Vec::new();

        for seg in &segments {
            if seg.can_use_index(&request) {
                // Check if it's cube-only (no star-tree). If can_use_index
                // is true due to cube, and we can get cube_index_info,
                // batch it. Otherwise it's star-tree → rayon.
                if let Some(info) = seg.cube_index_info(&request)
                    && info.path.to_str().is_some()
                {
                    if cube_dimensions.is_none() {
                        cube_dimensions = Some(info.dimensions.clone());
                    }
                    cube_paths.push(info);
                    cube_segments.push(Arc::clone(seg));
                }
                // Star-tree indexed — handled via rayon in execute(), no setup needed.
            } else if let Some((_, provider)) = admitted_scans
                .iter()
                .find(|(admitted, _)| Arc::ptr_eq(admitted, seg))
            {
                scan_providers
                    .push(Arc::clone(provider) as Arc<dyn datafusion::catalog::TableProvider>);
                batched_scan_segments.push(Arc::clone(seg));
            }
        }

        let scan_ctx = if scan_providers.is_empty() {
            None
        } else {
            Some(Arc::new(
                Self::build_scan_context(&scan_providers, &request, object_store_config, execution)
                    .await
                    .map_err(|error| DataFusionError::External(error.into()))?,
            ))
        };

        let cube_ctx = if cube_paths.is_empty() {
            None
        } else {
            match Self::build_cube_context(
                &cube_paths,
                &request,
                cube_dimensions.as_deref().unwrap_or(&[]),
                object_store_config,
                execution,
            )
            .await
            {
                Ok(sc) => Some(Arc::new(sc)),
                Err(e) => {
                    tracing::warn!("failed to build cube context: {e}");
                    None
                }
            }
        };

        let filtered_count_snapshot = Self::snapshot_filtered_count(&segments, &request).await?;
        Ok(Self {
            table_name,
            segments,
            request,
            schema,
            properties,
            scan_ctx,
            batched_scan_segments,
            admitted_scans,
            metadata_count_snapshot,
            filtered_count_snapshot,
            cube_ctx,
            cube_segments,
            query_stats: QUERY_STATS.try_with(Clone::clone).ok(),
        })
    }

    #[allow(clippy::too_many_lines)]
    async fn execute_async(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
        query_stats: Option<&QueryStatsSlot>,
    ) -> Result<SendableRecordBatchStream> {
        let lifetime = context
            .session_config()
            .get_extension::<crate::read_lifetime::ReadLifetime>();
        if let Some(lifetime) = &lifetime {
            lifetime.check()?;
        }
        let query_start = std::time::Instant::now();

        // Metadata-only COUNT(*): sum row counts from segment metadata without
        // touching star-tree or Parquet.
        if crate::segment_query::is_metadata_count_star(&self.request) {
            let total = self
                .metadata_count_snapshot
                .and_then(|count| i64::try_from(count).ok());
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

                if let Some(slot) = query_stats {
                    slot.publish(QueryStats {
                        elapsed_ms: u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
                        path: "METADATA".to_owned(),
                        segments_total: self.segments.len(),
                        segments_indexed: 0,
                        rows_scanned: 0,
                    })?;
                }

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
        if let Some(count) = self.filtered_count_snapshot {
            let count_col: datafusion::arrow::array::ArrayRef =
                Arc::new(datafusion::arrow::array::Int64Array::from(vec![count]));
            let batch = RecordBatch::try_new(Arc::clone(&self.schema), vec![count_col])
                .map_err(|e| DataFusionError::Execution(format!("inverted count batch: {e}")))?;

            let elapsed = query_start.elapsed();
            tracing::info!(
                "IDX_COUNT | {table:<16} | {elapsed:>5.0?} | segments {seg_count} | count {count}",
                table = self.table_name,
                seg_count = self.segments.len(),
            );

            if let Some(slot) = query_stats {
                slot.publish(QueryStats {
                    elapsed_ms: u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
                    path: "INDEX_COUNT".to_owned(),
                    segments_total: self.segments.len(),
                    segments_indexed: self.segments.len(),
                    rows_scanned: 0,
                })?;
            }

            let stream = MemoryStream::try_new(vec![batch], Arc::clone(&self.schema), None)?;
            return Ok(Box::pin(stream));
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
            if let Some(slot) = query_stats {
                slot.publish(QueryStats {
                    elapsed_ms: u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
                    path: "PRUNED".to_owned(),
                    segments_total: 0,
                    segments_indexed: 0,
                    rows_scanned: 0,
                })?;
            }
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
        // The prepared cube union owns every admitted cube. If any member can
        // no longer use its index, route the whole union through admitted raw
        // providers rather than also reading that member from the cube union.
        let plan = self.clone();
        let blocking_lifetime = lifetime.clone();
        let (star_tree_segments, cube_count, batched_scan_count, individual_segments) =
            tokio::task::spawn_blocking(move || -> Result<_> {
                if let Some(lifetime) = &blocking_lifetime {
                    lifetime.check()?;
                }
                let cube_batch_available = {
                    plan.cube_segments.iter().all(|segment| {
                        segment.cube_index_info(&plan.request).is_some()
                            && segment.index_storage_available(&plan.request)
                    })
                };
                let mut star_tree_segments: Vec<Arc<dyn Segment>> = Vec::new();
                let mut cube_count: usize = 0;
                let mut batched_scan_count = 0usize;
                let mut individual_segments: Vec<Arc<dyn Segment>> = Vec::new();

                for seg in &plan.segments {
                    if plan
                        .batched_scan_segments
                        .iter()
                        .any(|batched| Arc::ptr_eq(batched, seg))
                    {
                        batched_scan_count += 1;
                    } else if seg.cube_index_info(&plan.request).is_some()
                        && plan.cube_ctx.is_some()
                        && cube_batch_available
                    {
                        cube_count += 1;
                    } else if seg.can_use_index(&plan.request)
                        && !plan.cube_segments.iter().any(|cube| Arc::ptr_eq(cube, seg))
                        && seg.index_storage_available(&plan.request)
                    {
                        star_tree_segments.push(Arc::clone(seg));
                    } else if seg.parquet_path().is_some() {
                        if plan
                            .batched_scan_segments
                            .iter()
                            .any(|batched| Arc::ptr_eq(batched, seg))
                        {
                            batched_scan_count += 1;
                        } else {
                            individual_segments.push(Arc::clone(seg));
                        }
                    } else {
                        individual_segments.push(Arc::clone(seg));
                    }
                }
                Ok((
                    star_tree_segments,
                    cube_count,
                    batched_scan_count,
                    individual_segments,
                ))
            })
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))??;
        let classify_us = t_classify.elapsed().as_micros();

        let mut index_segments = star_tree_segments.len() + cube_count;
        let mut scan_segments = batched_scan_count + individual_segments.len();
        let mut prepared_fallbacks = Vec::new();
        let individual_count = individual_segments.len();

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
            let index_request = request.clone();
            let blocking_lifetime = lifetime.clone();
            let star_results = tokio::task::spawn_blocking(move || {
                let request = &index_request;
                let star_results: Vec<_> = star_tree_segments
                    .par_iter()
                    .map(|segment| {
                        let _guard = handle.enter();
                        let result = blocking_lifetime.as_ref().map_or_else(
                            || segment.query_prepared_index(request),
                            |lifetime| {
                                lifetime
                                    .check()
                                    .map_err(anyhow::Error::from)
                                    .and_then(|()| segment.query_prepared_index(request))
                            },
                        );
                        (Arc::clone(segment), result)
                    })
                    .collect();
                star_results
            })
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
            for (segment, result) in star_results {
                match result {
                    Ok(batch) => per_segment_batches.push(batch),
                    Err(error) => {
                        if error
                            .downcast_ref::<crate::segment_query::IndexSnapshotUnavailable>()
                            .is_none()
                        {
                            return Err(DataFusionError::Execution(format!(
                                "segment query failed: {error}"
                            )));
                        }
                        let provider = self
                            .admitted_scans
                            .iter()
                            .find(|(admitted, _)| Arc::ptr_eq(admitted, &segment))
                            .map(|(_, provider)| Arc::clone(provider))
                            .ok_or_else(|| DataFusionError::Execution(error.to_string()))?;
                        tracing::debug!(
                            %error,
                            "index no longer available; use admitted immutable raw scan"
                        );
                        prepared_fallbacks
                            .push(provider as Arc<dyn datafusion::catalog::TableProvider>);
                        index_segments -= 1;
                        scan_segments += 1;
                    }
                }
            }
        }

        // Individual scan segments (validity-bitmap / HLL / no-batch-context
        // fallback) read Parquet from object storage — I/O-bound. Run them as
        // bounded-concurrency async tasks so the runtime overlaps S3 read
        // latency across segments, instead of a thread blocking on each scan
        // (the cause of the analytics wedge under concurrent load: blocking
        // scans saturated the bounded pool and starved the catalog-lock holder).
        if !individual_segments.is_empty() {
            let mut owned = Vec::new();
            for segment in individual_segments {
                if let Some((_, provider)) = self
                    .admitted_scans
                    .iter()
                    .find(|(admitted, _)| Arc::ptr_eq(admitted, &segment))
                {
                    prepared_fallbacks
                        .push(Arc::clone(provider) as Arc<dyn datafusion::catalog::TableProvider>);
                } else {
                    owned.push(Arc::clone(&segment));
                }
            }
            let scan_results = scan_segments_concurrently(
                owned,
                &self.request,
                &ScanExecutionContext::from_task(&context),
            )
            .await;
            for result in scan_results {
                per_segment_batches.push(result.map_err(DataFusionError::Execution)?);
            }
        }

        if !prepared_fallbacks.is_empty() {
            let execution = ScanExecutionContext::from_task(&context);
            let scan =
                Self::build_scan_context(&prepared_fallbacks, request, None, Some(&execution))
                    .await
                    .map_err(|error| DataFusionError::External(error.into()))?;
            let batch = execute_scan_query(&scan.ctx, &scan.view_name, request)
                .await
                .map_err(|error| DataFusionError::External(error.into()))?;
            per_segment_batches.push(batch);
        }

        tracing::debug!(
            target: "query_profile",
            fanout_wall_us = t_fanout.elapsed().as_micros(),
            star_tree_segments = index_segments - cube_count,
            scan_segments = individual_count,
            rayon_threads = rayon::current_num_threads(),
            "segment fan-out (parallel wall-clock)",
        );

        // Use the cached scan context for batched parquet scanning.
        if batched_scan_count > 0 {
            let scan_batch = if let Some(ref sc) = self.scan_ctx {
                execute_scan_query(&sc.ctx, &sc.view_name, request)
                    .await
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
                let results = scan_segments_concurrently(
                    fallback_segments,
                    request,
                    &ScanExecutionContext::from_task(&context),
                )
                .await;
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
        // The cube view supplies filtered aggregate states; common final
        // reaggregation merges numeric values and HLL sketches.
        if cube_count > 0
            && let Some(ref cc) = self.cube_ctx
        {
            let cube_batch = async {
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
            }
            .await
            .map_err(|e| DataFusionError::Execution(format!("batched cube query failed: {e}")))?;
            per_segment_batches.push(cube_batch);
        }

        let rows_scanned: usize = per_segment_batches.iter().map(RecordBatch::num_rows).sum();

        // Normalize schemas: star-tree and scan paths produce identical
        // columns in the same order but with different field names
        // (e.g. "revenue_SUM" vs "sum(revenue)") and sometimes different
        // string types (Utf8 vs Utf8View). Align all batches to the first
        // non-empty names/types, merging original field nullability, so
        // concat_batches in reaggregate succeeds without rejecting NULL partials.
        let batch_count = per_segment_batches.len();
        let cpu_request = self.request.clone();
        let (final_batch, normalize_us, reagg_us, hll_us) =
            tokio::task::spawn_blocking(move || -> Result<_> {
                let t_normalize = std::time::Instant::now();
                if let Some(canonical_schema) = Self::partial_state_schema(&per_segment_batches) {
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
                            *batch = RecordBatch::try_new(Arc::clone(&canonical_schema), columns)
                                .map_err(|e| {
                                DataFusionError::Execution(format!(
                                    "schema normalization failed: {e}"
                                ))
                            })?;
                        }
                    }
                }
                let normalize_us = t_normalize.elapsed().as_micros();

                let t_reagg = std::time::Instant::now();
                let merged_batch =
                    crate::segment_query::reaggregate(&per_segment_batches, &cpu_request).map_err(
                        |e| DataFusionError::Execution(format!("re-aggregation failed: {e}")),
                    )?;
                let reagg_us = t_reagg.elapsed().as_micros();

                let t_hll = std::time::Instant::now();
                let final_batch =
                    crate::segment_query::finalize_hll_columns(&merged_batch, &cpu_request)
                        .map_err(|e| {
                            DataFusionError::Execution(format!("HLL finalization failed: {e}"))
                        })?;
                let hll_us = t_hll.elapsed().as_micros();

                Ok((final_batch, normalize_us, reagg_us, hll_us))
            })
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))??;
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
            batches = batch_count,
            rows_scanned,
            "execute phases",
        );

        // Publish to the captured query sink even when a spawned DataFusion task
        // polls this stream. Queries without a statistics scope need no sink.
        if let Some(slot) = query_stats {
            slot.publish(QueryStats {
                elapsed_ms: u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
                path: path_label.to_owned(),
                segments_total: self.segments.len(),
                segments_indexed: index_segments,
                rows_scanned,
            })?;
        }

        let stream = MemoryStream::try_new(vec![final_batch], Arc::clone(&self.schema), None)?;
        Ok(Box::pin(stream))
    }

    async fn prune_segments(
        table_name: &str,
        segments: Vec<Arc<dyn Segment>>,
        request: &AggregationRequest,
    ) -> Result<Vec<Arc<dyn Segment>>> {
        let pre_prune = segments.len();
        let prune_request = request.clone();
        let segments = tokio::task::spawn_blocking(move || {
            segments
                .into_iter()
                .filter(|segment| !segment.can_prune(&prune_request))
                .collect::<Vec<_>>()
        })
        .await
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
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

        Ok(segments)
    }

    async fn snapshot_filtered_count(
        segments: &[Arc<dyn Segment>],
        request: &AggregationRequest,
    ) -> Result<Option<i64>> {
        let count_segments = segments.to_vec();
        let count_request = request.clone();
        tokio::task::spawn_blocking(move || {
            if crate::segment_query::is_filtered_count_star(&count_request)
                && !count_segments
                    .iter()
                    .any(|segment| segment.can_use_index(&count_request))
            {
                count_segments.iter().try_fold(0i64, |total, segment| {
                    let filter = segment.build_filter(&count_request)?;
                    if !filter.can_optimize_count() {
                        return None;
                    }
                    total.checked_add(i64::try_from(filter.count()?).ok()?)
                })
            } else {
                None
            }
        })
        .await
        .map_err(|error| DataFusionError::External(Box::new(error)))
    }

    fn snapshot_row_count(
        segments: &[Arc<dyn Segment>],
        admitted_scans: &AdmittedScans,
    ) -> Option<usize> {
        segments.iter().try_fold(0usize, |total, segment| {
            let rows = match admitted_scans
                .iter()
                .find(|(admitted, _)| Arc::ptr_eq(admitted, segment))
            {
                Some((_, provider)) => {
                    match StatisticsContext::new()
                        .compute(provider.plan.as_ref(), &StatisticsArgs::new())
                        .ok()?
                        .num_rows
                    {
                        datafusion::common::stats::Precision::Exact(rows) => Some(rows),
                        _ => None,
                    }
                }
                None => segment.row_count(),
            }?;
            total.checked_add(rows)
        })
    }

    async fn admit_scan_providers(
        segments: &[Arc<dyn Segment>],
        request: &AggregationRequest,
        store: Option<&crate::object_storage::ObjectStorageConfig>,
        execution: Option<&ScanExecutionContext>,
    ) -> anyhow::Result<AdmittedScans> {
        let ctx = local_scan_context(execution, None)?;
        if let Some(store) = store {
            crate::register_s3_object_store(&ctx, store)?;
        }
        let needed = crate::parquet_segment::needed_columns(request);
        let mut admitted = Vec::new();
        for (index, segment) in segments.iter().enumerate() {
            let Some(provider) = Arc::clone(segment).prepare_scan_provider(request).await? else {
                continue;
            };
            let name = format!("_admit{index}");
            ctx.register_table(&name, provider)?;
            let df = filter_scan_dataframe(ctx.table(&name).await?, request)?
                .select(needed.iter().map(crate::segment_query::storage_column))?;
            let provider = Arc::new(SnapshotScanTable {
                plan: df.create_physical_plan().await?,
            });
            admitted.push((Arc::clone(segment), provider));
        }
        Ok(admitted)
    }

    async fn build_scan_context(
        providers: &[Arc<dyn datafusion::catalog::TableProvider>],
        request: &AggregationRequest,
        object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
        execution: Option<&ScanExecutionContext>,
    ) -> anyhow::Result<ScanContext> {
        let ctx = local_scan_context(execution, None)?;
        if let Some(config) = object_store_config {
            crate::register_s3_object_store(&ctx, config)?;
        }
        let needed = crate::parquet_segment::needed_columns(request);
        let projection: Vec<Expr> = needed
            .iter()
            .map(crate::segment_query::storage_column)
            .collect();
        let mut union: Option<datafusion::dataframe::DataFrame> = None;
        for (i, provider) in providers.iter().enumerate() {
            let name = format!("_seg{i}");
            ctx.register_table(&name, Arc::clone(provider))?;
            let df = ctx.table(&name).await?.select(projection.clone())?;
            union = Some(match union {
                None => df,
                Some(previous) => previous.union(df)?,
            });
        }
        let df = union.context("batched native scan requires at least one provider")?;
        ctx.register_table("_batched_scan", df.into_view())?;
        Ok(ScanContext {
            ctx,
            view_name: "_batched_scan".to_owned(),
            _leases: Vec::new(),
        })
    }

    /// Indexed states can be nonnullable while another worker's legal SUM,
    /// MIN or MAX partial is NULL. Preserve that original input nullability.
    fn partial_state_schema(batches: &[RecordBatch]) -> Option<SchemaRef> {
        let first = batches.iter().find(|batch| batch.num_rows() > 0)?.schema();
        let fields: Vec<_> = first
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                let nullable = batches.iter().any(|batch| {
                    batch.num_columns() == first.fields().len()
                        && batch.schema().field(index).is_nullable()
                });
                Arc::new(field.as_ref().clone().with_nullable(nullable))
            })
            .collect();
        Some(Arc::new(
            datafusion::arrow::datatypes::Schema::new_with_metadata(
                fields,
                first.metadata().clone(),
            ),
        ))
    }

    async fn build_cube_context(
        cube_paths: &[crate::segment_query::CubeIndexInfo],
        request: &AggregationRequest,
        dimensions: &[String],
        object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
        execution: Option<&ScanExecutionContext>,
    ) -> anyhow::Result<ScanContext> {
        let owned_paths: Vec<_> = cube_paths.iter().map(|input| input.path.clone()).collect();
        let mut leases = tokio::task::spawn_blocking(move || {
            owned_paths
                .iter()
                .map(|path| crate::file_lifetime::acquire_local(std::path::Path::new(path)))
                .collect::<anyhow::Result<Vec<_>>>()
        })
        .await??;
        leases.extend(
            cube_paths
                .iter()
                .flat_map(|input| input.leases.iter().cloned()),
        );
        let paths: Vec<_> = leases
            .iter()
            .take(cube_paths.len())
            .map(|lease| {
                lease
                    .path()
                    .context("cube admission missing immutable path")
                    .map(|path| path.to_string_lossy().into_owned())
            })
            .collect::<anyhow::Result<_>>()?;
        let ctx = local_scan_context(execution, None)?;
        if let Some(s3_config) = object_store_config {
            crate::register_s3_object_store(&ctx, s3_config)
                .map_err(|e| anyhow::anyhow!("register S3 object store for cube: {e}"))?;
        }
        for (i, path) in paths.iter().enumerate() {
            ctx.register_parquet(
                &format!("_cube{i}"),
                path,
                crate::cube_index::query::cube_read_options(),
            )
            .await
            .map_err(|e| anyhow::anyhow!("register cube parquet {path}: {e}"))?;
        }

        let tables = (0..paths.len())
            .map(|index| format!("_cube{index}"))
            .collect::<Vec<_>>();
        let proofs = tables
            .iter()
            .cloned()
            .zip(cube_paths.iter().map(|input| input.count_proofs.clone()))
            .collect();
        let df = crate::cube_index::query::scan_cube_states_with_count_proofs(
            &ctx, &tables, request, dimensions, &proofs,
        )
        .await?;
        ctx.register_table("_batched_cube", df.into_view())?;

        Ok(ScanContext {
            ctx,
            view_name: "_batched_cube".to_owned(),
            _leases: leases,
        })
    }

    /// Whether this exec will take the metadata-only `COUNT(*)` short-circuit.
    ///
    /// Used by [`crate::query_path::extract_query_path`] for plan
    /// introspection.
    pub(crate) fn is_metadata_only(&self) -> bool {
        crate::segment_query::is_metadata_count_star(&self.request)
            && self.metadata_count_snapshot.is_some()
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
    pub(crate) const fn is_inverted_count(&self) -> bool {
        self.filtered_count_snapshot.is_some()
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

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        use futures::TryStreamExt as _;
        // Repartition initializes child streams under its mutex, then may poll
        // them on spawned tasks. Keep execution lazy and carry the query-owned
        // statistics sink across that task boundary.
        let query_stats = QUERY_STATS
            .try_with(Clone::clone)
            .ok()
            .or_else(|| self.query_stats.clone());
        let plan = self.clone();
        let schema = Arc::clone(&self.schema);
        let lifetime = context
            .session_config()
            .get_extension::<crate::read_lifetime::ReadLifetime>();
        let future = async move {
            if let Some(lifetime) = lifetime {
                lifetime
                    .run(plan.execute_async(partition, context, query_stats.as_ref()))
                    .await?
            } else {
                plan.execute_async(partition, context, query_stats.as_ref())
                    .await
            }
        };
        Ok(Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                schema,
                futures::stream::once(future).try_flatten(),
            ),
        ))
    }
}

// ─── Cube index helpers ─────────────────────────────────────────────────

/// Explicit worker-local configuration supplied to storage adapters' consumers.
#[derive(Clone, Debug)]
pub struct ScanExecutionContext {
    pub config: datafusion::execution::context::SessionConfig,
    pub runtime: Arc<RuntimeEnv>,
}

impl ScanExecutionContext {
    fn from_task(context: &TaskContext) -> Self {
        Self {
            config: context.session_config().clone(),
            runtime: context.runtime_env(),
        }
    }
}

/// Worker-local execution configuration shared by native and adapted scans.
/// Storage caches supply their memory pool; they never plan or run operators.
pub(crate) fn local_scan_context(
    execution: Option<&ScanExecutionContext>,
    cache: Option<&Arc<DecodedColumnCache>>,
) -> anyhow::Result<datafusion::prelude::SessionContext> {
    let mut config = execution.map_or_else(crate::default_session_config, |execution| {
        execution.config.clone()
    })
    // This is a fresh worker-local context, not the admitted catalog clone.
    // It needs a private schema for its temporary scan provider while keeping
    // the invoking token, runtime and configured default namespace.
    .with_create_default_catalog_and_schema(true);
    if let Some(cache) = cache {
        config = config.with_extension(Arc::clone(cache));
    }
    let runtime = match execution {
        Some(execution) => Some(Arc::clone(&execution.runtime)),
        None => match cache.and_then(|cache| cache.memory_pool()) {
            Some(pool) => Some(
                datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
                    .with_memory_pool(pool)
                    .build_arc()?,
            ),
            None => None,
        },
    };
    Ok(runtime.map_or_else(
        || datafusion::prelude::SessionContext::new_with_config(config.clone()),
        |runtime| datafusion::prelude::SessionContext::new_with_config_rt(config.clone(), runtime),
    ))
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
    use crate::segment_query::{
        AggFunction, AggregateExpr, ScanHllAccumulator, build_datafusion_agg_expr,
        build_empty_result_schema, hll_column_names,
    };
    use datafusion::prelude::*;

    let mut df = ctx
        .table(view_name)
        .await
        .context("failed to read scan provider")?;
    let input_schema = Arc::new(df.schema().as_arrow().clone());
    let has_hll = request
        .aggregates
        .iter()
        .any(|a| a.function == AggFunction::DistinctCountHll);
    df = filter_scan_dataframe(df, request)?;

    // Both branches execute this one lease/visibility-backed storage plan.
    if has_hll {
        let mut columns = request.group_by.clone();
        for aggregate in &request.aggregates {
            if aggregate.column != "*" && !columns.contains(&aggregate.column) {
                columns.push(aggregate.column.clone());
            }
        }
        df = freeze_scan_dataframe(
            df.select(columns.iter().map(crate::segment_query::storage_column))?,
        )
        .await?;
    }

    // Retain the HLL branch's frozen plan and admission while the ordinary
    // aggregate reaches EOF. Creating its stream earlier can eagerly start
    // storage work before that branch completes. HLL later consumes batches
    // incrementally, retaining only sketches and group keys.
    let hll_input = if has_hll {
        let select_exprs: Vec<Expr> = hll_column_names(request)
            .iter()
            .map(|column| crate::segment_query::storage_column(*column))
            .collect();
        Some(df.clone().select(select_exprs)?)
    } else {
        None
    };

    let non_hll_aggs: Vec<&AggregateExpr> = request
        .aggregates
        .iter()
        .filter(|a| a.function != AggFunction::DistinctCountHll)
        .collect();

    let base_batch = if non_hll_aggs.is_empty() {
        // All aggregates are HLL — no DataFusion aggregate needed.
        // Build a base batch with just the distinct GROUP BY keys
        // (or a single empty row if no GROUP BY).
        build_group_keys_only(&df, &request.group_by).await?
    } else {
        let group_exprs: Vec<Expr> = request
            .group_by
            .iter()
            .map(crate::segment_query::storage_column)
            .collect();
        let agg_exprs: Vec<Expr> = non_hll_aggs
            .iter()
            .map(|a| build_datafusion_agg_expr(a))
            .collect();

        let df = df
            .aggregate(group_exprs, agg_exprs)
            .context("failed to run DataFrame aggregate")?;

        let batches = df
            .collect()
            .await
            .context("failed to collect aggregation results")?;

        if batches.is_empty() {
            let schema = build_empty_result_schema(request, &input_schema)?;
            RecordBatch::new_empty(schema)
        } else if batches.len() == 1 {
            batches
                .into_iter()
                .next()
                .context("internal error: batch count was 1 but iterator was empty")?
        } else {
            let result_schema = batches[0].schema();
            datafusion::arrow::compute::concat_batches(&result_schema, &batches)
                .context("failed to concatenate result batches")?
        }
    };

    if let Some(hll_input) = hll_input {
        use futures::TryStreamExt as _;
        let mut stream = hll_input.execute_stream().await?;
        let hll_aggs: Vec<_> = request
            .aggregates
            .iter()
            .enumerate()
            .filter(|(_, aggregate)| aggregate.function == AggFunction::DistinctCountHll)
            .collect();
        let mut accumulator = ScanHllAccumulator::new(hll_aggs.len());
        while let Some(batch) = stream.try_next().await? {
            accumulator.update(&batch, request, &hll_aggs)?;
        }
        accumulator.finish(&base_batch, request)
    } else {
        Ok(base_batch)
    }
}

pub(crate) fn filter_scan_dataframe(
    mut df: datafusion::dataframe::DataFrame,
    request: &AggregationRequest,
) -> anyhow::Result<datafusion::dataframe::DataFrame> {
    use datafusion::prelude::lit;
    let schema = Arc::new(df.schema().as_arrow().clone());
    // Apply equality predicates as filters.
    for predicate in &request.predicates {
        df = df
            .filter(
                crate::segment_query::storage_column(&predicate.column).eq(lit(&predicate.value)),
            )
            .with_context(|| {
                format!(
                    "failed to apply filter: {} = '{}'",
                    predicate.column, predicate.value
                )
            })?;
    }

    // Apply range predicates as filters, typed to the column's schema
    // type (raw timestamp bounds arrive as epoch-millisecond strings).
    for rp in &request.range_predicates {
        let field = schema.field_with_name(&rp.column).with_context(|| {
            format!(
                "range predicate column '{}' not in segment schema",
                rp.column
            )
        })?;
        for bound_expr in rp.filter_exprs(field.data_type())? {
            df = df
                .filter(bound_expr)
                .with_context(|| format!("failed to apply range filter on '{}'", rp.column))?;
        }
    }

    // Apply exclusion predicates as filters.
    for ep in &request.exclusion_predicates {
        for value in &ep.values {
            df = df
                .filter(
                    crate::segment_query::storage_column(&ep.column).not_eq(lit(value.as_str())),
                )
                .with_context(|| {
                    format!(
                        "failed to apply exclusion filter: {} != '{}'",
                        ep.column, value
                    )
                })?;
        }
    }

    Ok(df)
}

#[derive(Debug)]
struct SnapshotScanTable {
    plan: Arc<dyn ExecutionPlan>,
}

#[async_trait]
impl datafusion::catalog::TableProvider for SnapshotScanTable {
    fn schema(&self) -> SchemaRef {
        self.plan.schema()
    }

    fn table_type(&self) -> datafusion::logical_expr::TableType {
        datafusion::logical_expr::TableType::View
    }

    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Repartition and other local operators own execution state. Each
        // branch gets fresh operators over the same captured storage snapshot;
        // sharing their stream receivers would divide rows between aggregates.
        let plan =
            datafusion::physical_plan::execution_plan::reset_plan_states(Arc::clone(&self.plan))?;
        // Keep the captured storage tree visible: opaque PartitionStream wrappers
        // would hide inner Repartition state from a later HLL branch reset.
        let mut plan = plan;
        if let Some(indices) = projection {
            let schema = plan.schema();
            let expressions: Vec<_> = indices
                .iter()
                .map(|&index| {
                    (
                        Arc::new(datafusion::physical_expr::expressions::Column::new(
                            schema.field(index).name(),
                            index,
                        ))
                            as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
                        schema.field(index).name().clone(),
                    )
                })
                .collect();
            plan = Arc::new(
                datafusion::physical_plan::projection::ProjectionExec::try_new(expressions, plan)?,
            );
        }
        if let Some(limit) = limit {
            plan = Arc::new(datafusion::physical_plan::limit::GlobalLimitExec::new(
                plan,
                0,
                Some(limit),
            ));
        }
        let _ = (state, filters); // Unsupported filters remain enforced by the caller.
        Ok(plan)
    }
}

async fn freeze_scan_dataframe(
    df: datafusion::dataframe::DataFrame,
) -> anyhow::Result<datafusion::dataframe::DataFrame> {
    let provider = SnapshotScanTable {
        plan: df.create_physical_plan().await?,
    };
    let (state, _) = df.into_parts();
    datafusion::prelude::SessionContext::new_with_state(state)
        .read_table(Arc::new(provider))
        .context("failed to expose frozen provider snapshot to HLL operators")
}

async fn build_group_keys_only(
    df: &datafusion::dataframe::DataFrame,
    group_by: &[String],
) -> anyhow::Result<RecordBatch> {
    use datafusion::arrow::datatypes::{DataType as DT, Field as F, Schema as S};

    if group_by.is_empty() {
        let schema = Arc::new(S::empty());
        return Ok(RecordBatch::new_empty(schema));
    }

    let group_exprs: Vec<Expr> = group_by
        .iter()
        .map(crate::segment_query::storage_column)
        .collect();
    let df = df.clone().select(group_exprs)?.distinct()?;
    let batches = df
        .collect()
        .await
        .context("failed to collect distinct group keys")?;

    if batches.is_empty() {
        let fields: Vec<F> = group_by.iter().map(|n| F::new(n, DT::Utf8, true)).collect();
        return Ok(RecordBatch::new_empty(Arc::new(S::new(fields))));
    }

    if batches.len() == 1 {
        return batches
            .into_iter()
            .next()
            .context("expected one group-key batch");
    }

    let schema = batches[0].schema();
    datafusion::arrow::compute::concat_batches(&schema, &batches)
        .context("failed to concatenate group key batches")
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
#[derive(Clone, Debug)]
pub struct SegmentQueryPlanner {
    catalog: Arc<RwLock<Catalog>>,
    data_dir: PathBuf,
    mutable_segments: Option<MutableSegmentsRegistry>,
    admitted_hot_batches: Option<(SchemaRef, Arc<Vec<RecordBatch>>)>,
    read_lifetime: Option<Arc<crate::read_lifetime::ReadLifetime>>,
    admission_leases:
        std::collections::HashMap<std::path::PathBuf, Arc<crate::file_lifetime::FileLease>>,
    table_providers: Option<crate::ingestion::mutable_table_provider::TableProviderRegistry>,
    /// In-memory bitmap registry for upsert invalidation bitmaps.
    /// When present, bitmap lookups avoid disk I/O entirely.
    bitmap_registry: Option<crate::bitmap_registry::BitmapRegistry>,
    frozen_validity: bool,
    /// Cache of `ParquetSegment` instances keyed by `"table_name/segment_id"`.
    /// Avoids re-reading star-tree indexes and validity bitmaps from disk on
    /// every query. Entries are evicted when a segment disappears from the
    /// catalog (e.g., after compaction replaces it).
    segment_cache: Arc<RwLock<HashMap<String, Arc<ParquetSegment>>>>,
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
    metadata_cache: Arc<crate::parquet_metadata_cache::ParquetMetadataCache>,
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

struct OwnedQueryInputs {
    schema: SchemaRef,
    star_tree: Option<crate::star_tree::config::StarTreeConfig>,
    metas: Vec<crate::catalog::SegmentMetadata>,
    inverted: Option<Arc<[String]>>,
    bloom: Option<Arc<[String]>>,
    indexes: Arc<dyn crate::index_catalog::IndexCatalog>,
}
struct HybridSelection {
    provider: Option<Arc<crate::ingestion::mutable_table_provider::MutableTableProvider>>,
    published: Option<HashSet<String>>,
    cold: Vec<Arc<dyn Segment>>,
    local: Vec<crate::catalog::SegmentMetadata>,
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
            admitted_hot_batches: None,
            read_lifetime: None,
            admission_leases: std::collections::HashMap::new(),
            table_providers: None,
            bitmap_registry: None,
            frozen_validity: false,
            segment_cache: Arc::new(RwLock::new(HashMap::new())),
            index_cache,
            inverted_cache,
            bloom_cache,
            range_cache,
            object_store_config: None,
            column_cache: None,
            metadata_cache: Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(
                1024,
            )),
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

    /// Share the worker footer cache with SQL and fallback providers.
    #[must_use]
    pub fn with_metadata_cache(
        mut self,
        cache: Arc<crate::parquet_metadata_cache::ParquetMetadataCache>,
    ) -> Self {
        self.metadata_cache = cache;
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

    fn owned_query_inputs(&self, name: &str) -> Result<OwnedQueryInputs> {
        let catalog = self
            .catalog
            .read()
            .map_err(|error| DataFusionError::Execution(format!("catalog poisoned: {error}")))?;
        catalog
            .ensure_publication_ready()
            .map_err(|error| DataFusionError::External(error.into()))?;
        let table = catalog
            .get_table(name)
            .ok_or_else(|| DataFusionError::Plan(format!("table '{name}' not found")))?;
        let inputs = OwnedQueryInputs {
            schema: Arc::clone(table.schema()),
            star_tree: table.star_tree_config().cloned(),
            metas: table.segments().to_vec(),
            inverted: table.inverted_index_columns().map(Arc::<[String]>::from),
            bloom: Some(Arc::from(table.bloom_filter_column_names())),
            indexes: Arc::new(crate::index_catalog::ManifestIndexCatalog::from_table(
                name, table,
            )),
        };
        drop(catalog);
        Ok(inputs)
    }

    async fn select_hybrid_input(
        &self,
        name: &str,
        metas: Vec<crate::catalog::SegmentMetadata>,
    ) -> Result<HybridSelection> {
        let provider = self.table_providers.as_ref().and_then(|registry| {
            crate::ingestion::mutable_table_provider::get_table_provider(registry, name)
        });
        let published = provider
            .as_ref()
            .map(|provider| {
                let _publication =
                    provider
                        .publication_fence()
                        .try_lock()
                        .map_err(|error| match error {
                            std::sync::TryLockError::WouldBlock => {
                                publication_conflict("table publication busy; retry query")
                            }
                            std::sync::TryLockError::Poisoned(error) => DataFusionError::Execution(
                                format!("table publication poisoned: {error}"),
                            ),
                        })?;
                let catalog = self
                    .catalog
                    .read()
                    .map_err(|error| DataFusionError::Execution(error.to_string()))?;
                let metadata = catalog.get_table(name).ok_or_else(|| {
                    publication_conflict("table disappeared during publication capture")
                })?;
                let published = provider.validate_published_catalog_unfenced(metadata);
                drop(catalog);
                published.map_err(|error| match error.downcast::<DataFusionError>() {
                    Ok(error) => error,
                    Err(error) => DataFusionError::External(error.into()),
                })
            })
            .transpose()?;
        let planning = match &published {
            Some(published) => metas
                .into_iter()
                .filter(|meta| published.contains(&meta.id))
                .collect(),
            None => metas,
        };
        let before = self.hybrid_read_stamp(name).await;
        if let (Some(published), Some((_, committed))) = (&published, &before)
            && !committed.is_subset(published)
        {
            return Err(publication_conflict(
                "cold input is not yet locally published; retry query",
            ));
        }
        let (cold, local) = self.owned_hybrid_split(name, planning).await;
        if before != self.hybrid_read_stamp(name).await {
            return Err(publication_conflict(
                "cold snapshot changed during hybrid planning; retry query",
            ));
        }
        Ok(HybridSelection {
            provider,
            published,
            cold,
            local,
        })
    }

    fn mutable_query_sources(&self, name: &str) -> Result<Vec<Arc<MutableSegment>>> {
        let Some(registry) = &self.mutable_segments else {
            return Ok(Vec::new());
        };
        let registry = registry.read().map_err(|error| {
            DataFusionError::Execution(format!("mutable registry poisoned: {error}"))
        })?;
        registry.get(name).map_or_else(
            || Ok(Vec::new()),
            |segments| {
                segments
                    .read()
                    .map(|segments| segments.clone())
                    .map_err(|error| {
                        DataFusionError::Execution(format!("mutable list poisoned: {error}"))
                    })
            },
        )
    }

    fn capture_local_query_input(
        &self,
        name: &str,
        request: &AggregationRequest,
        inputs: &OwnedQueryInputs,
        selection: &HybridSelection,
    ) -> Result<Vec<Arc<dyn Segment>>> {
        let sources = self.mutable_query_sources(name)?;
        let prepared = sources
            .iter()
            .map(|segment| {
                segment
                    .prepare_publication_snapshot(request)
                    .map_err(|error| DataFusionError::External(error.into()))
            })
            .collect::<Result<Vec<_>>>()?;
        let _publication = selection
            .provider
            .as_ref()
            .map(|provider| {
                provider.publication_fence().lock().map_err(|error| {
                    DataFusionError::Execution(format!("publication fence poisoned: {error}"))
                })
            })
            .transpose()?;
        self.recheck_catalog_generation(name, &inputs.metas)?;
        if let Some(provider) = &selection.provider {
            let catalog = self
                .catalog
                .read()
                .map_err(|error| DataFusionError::Execution(error.to_string()))?;
            let metadata = catalog.get_table(name).ok_or_else(|| {
                publication_conflict("table disappeared during publication capture")
            })?;
            let validation = provider.validate_published_catalog_unfenced(metadata);
            drop(catalog);
            validation.map_err(|error| match error.downcast::<DataFusionError>() {
                Ok(error) => error,
                Err(error) => DataFusionError::External(error.into()),
            })?;
        }

        if let (Some(provider), Some(expected)) = (&selection.provider, &selection.published)
            && &provider
                .published_segment_ids_unfenced()
                .map_err(|error| DataFusionError::External(error.into()))?
                != expected
        {
            return Err(publication_conflict(
                "provider publication changed during hybrid planning; retry query",
            ));
        }
        let current = self.mutable_query_sources(name)?;
        let same_sources = current.len() == sources.len()
            && current
                .iter()
                .zip(&sources)
                .all(|(current, captured)| Arc::ptr_eq(current, captured));
        if !same_sources
            || sources
                .iter()
                .zip(&prepared)
                .any(|(source, (generation, _))| source.publication_generation() != *generation)
        {
            return Err(publication_conflict(
                "mutable publication changed during hybrid capture; retry query",
            ));
        }
        let mut segments = self.build_cached_segments(
            name,
            &selection.local,
            &inputs.schema,
            &TableIndexInputs {
                star_tree_config: inputs.star_tree.as_ref(),
                inverted_columns: inputs.inverted.as_ref(),
                bloom_columns: inputs.bloom.as_ref(),
                index_catalog: &inputs.indexes,
            },
        )?;
        segments.extend(prepared.into_iter().map(|(_, snapshot)| snapshot));
        Ok(segments)
    }

    async fn capture_owned_query_segments(
        &self,
        node: &SegmentQueryNode,
    ) -> Result<Vec<Arc<dyn Segment>>> {
        retry_publication_capture(|| self.capture_owned_query_attempt(node)).await
    }

    async fn capture_owned_query_attempt(
        &self,
        node: &SegmentQueryNode,
    ) -> Result<Vec<Arc<dyn Segment>>> {
        let inputs = self.owned_query_inputs(node.table_name())?;
        let selection = self
            .select_hybrid_input(node.table_name(), inputs.metas.clone())
            .await?;
        let planner = self.clone();
        let name = node.table_name().to_owned();
        let request = node.request().clone();
        tokio::task::spawn_blocking(move || {
            let mut segments =
                planner.capture_local_query_input(&name, &request, &inputs, &selection)?;
            segments.extend(selection.cold);
            Ok(segments)
        })
        .await
        .map_err(|error| {
            DataFusionError::Execution(format!("native provider construction failed: {error}"))
        })?
    }

    async fn hybrid_read_stamp(&self, table: &str) -> Option<(Option<i64>, HashSet<String>)> {
        let sink = self.iceberg_sink.as_ref()?;
        Some((
            sink.current_snapshot_id(table).await,
            sink.committed_segment_ids(table).await,
        ))
    }

    fn recheck_catalog_generation(
        &self,
        table_name: &str,
        expected: &[crate::catalog::SegmentMetadata],
    ) -> Result<()> {
        let catalog = self
            .catalog
            .read()
            .map_err(|error| DataFusionError::Execution(format!("catalog poisoned: {error}")))?;
        let table = catalog.get_table(table_name).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "table '{table_name}' retired during hybrid planning"
            ))
        })?;
        let unchanged = table.segments() == expected;
        drop(catalog);
        if !unchanged {
            return Err(publication_conflict(
                "catalog publication changed during hybrid planning; retry query",
            ));
        }
        Ok(())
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

    async fn admitted_owned_split(
        &self,
        table_name: &str,
        metas: Vec<crate::catalog::SegmentMetadata>,
        loaded: Arc<iceberg::table::Table>,
    ) -> Result<(Vec<Arc<dyn Segment>>, Vec<crate::catalog::SegmentMetadata>)> {
        if self.table_is_upsert(table_name) || self.has_local_star_tree(table_name, &metas) {
            return Ok((Vec::new(), metas));
        }
        let Some(snapshot) = loaded.metadata().current_snapshot_id() else {
            return Ok((Vec::new(), metas));
        };
        let sink = self
            .iceberg_sink
            .as_ref()
            .context("owned sink missing")
            .map_err(|error| DataFusionError::External(error.into()))?;
        let reference = crate::iceberg_startree::source::IcebergTableRef {
            catalog: crate::iceberg_sink::OWNED_CATALOG_NAME.to_owned(),
            namespace: sink.namespace().to_url_string(),
            table: table_name.to_owned(),
        };
        let cold = match &self.iceberg_segment_source {
            Some(source) => source
                .segments_for_bounded_snapshot(
                    &reference,
                    snapshot,
                    Some(Arc::clone(&loaded)),
                    self.read_lifetime.clone(),
                )
                .await
                .map_err(|error| DataFusionError::External(error.into()))?,
            None => Vec::new(),
        };
        let files =
            crate::iceberg_sink::IcebergSink::committed_data_files_from(&loaded, table_name)
                .await
                .map_err(|error| DataFusionError::External(error.into()))?;
        let committed: HashSet<String> = files.into_iter().map(|file| file.segment_id).collect();
        let tail = crate::iceberg_sink::local_tail_segments(&metas, &committed)
            .into_iter()
            .cloned()
            .collect();
        let cold = if cold.is_empty() {
            vec![Arc::new(
                crate::iceberg_startree::IcebergScanSegment::new(
                    sink.catalog(),
                    reference.namespace.clone(),
                    table_name.to_owned(),
                    crate::index_catalog::SnapshotId(snapshot),
                    Arc::from(reference.qualified()),
                )
                .with_admitted_table(loaded)
                .with_lifetime(self.read_lifetime.clone()),
            ) as Arc<dyn Segment>]
        } else {
            cold
        };
        Ok((cold, tail))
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

    /// Use the storage provider's table-local publication fence during capture.
    #[must_use]
    pub fn with_table_providers(
        mut self,
        providers: crate::ingestion::mutable_table_provider::TableProviderRegistry,
    ) -> Self {
        self.table_providers = Some(providers);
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

        // Absence in an admitted registry means all rows were valid at capture.
        // A later disk bitmap belongs to another publication.
        if self.frozen_validity {
            return None;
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

    /// Bind direct extension-planner callers to the original admission token too.
    fn bind_execution_lifetime(&self, plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        if let Some(lifetime) = &self.read_lifetime {
            Arc::new(crate::read_lifetime::LifetimeExec::new(
                plan,
                Arc::clone(lifetime),
            ))
        } else {
            plan
        }
    }

    fn append_admitted_hot(
        &self,
        segments: &mut Vec<Arc<dyn Segment>>,
        request: &AggregationRequest,
    ) -> Result<()> {
        if let Some((schema, batches)) = &self.admitted_hot_batches {
            segments.push(
                MutableSegment::admitted_snapshot(Arc::clone(schema), batches, request)
                    .map_err(|error| DataFusionError::External(error.into()))?,
            );
        }
        Ok(())
    }

    /// Bind planner inputs to the original admitted table view and lifetime.
    async fn admitted_planner(
        &self,
        session: &dyn datafusion::catalog::Session,
        query_node: &SegmentQueryNode,
    ) -> Result<(Self, Option<Arc<crate::read_replica::PreparedReplicaView>>)> {
        let admitted_view = if let Some(views) = session
            .config()
            .get_extension::<crate::read_replica::AdmittedViews>()
        {
            views
                .tables
                .lock()
                .await
                .get(query_node.table_name())
                .cloned()
        } else {
            None
        };
        let native_view = if let Some(views) = session
            .config()
            .get_extension::<crate::managed_query::NativeAdmittedViews>(
        ) {
            views
                .tables
                .lock()
                .await
                .get(query_node.table_name())
                .cloned()
        } else {
            None
        };
        if native_view.is_none()
            && self
                .catalog
                .read()
                .map_err(|error| DataFusionError::Internal(format!("catalog poisoned: {error}")))?
                .get_table(query_node.table_name())
                .is_some_and(|table| table.reader_policy().is_some())
        {
            if admitted_view.is_none() {
                return Err(crate::read_lifetime::ReadLifetimeError::MissingLifetime.into());
            }
            let token = session
                .config()
                .get_extension::<crate::read_lifetime::ReadLifetime>()
                .ok_or(crate::read_lifetime::ReadLifetimeError::MissingLifetime)?;
            token.check()?;
            if let Some(views) = session
                .config()
                .get_extension::<crate::read_replica::AdmittedViews>()
                && !Arc::ptr_eq(&token, &views.lifetime)
            {
                return Err(crate::read_lifetime::ReadLifetimeError::MissingLifetime.into());
            }
        }
        if let Some(view) = &native_view {
            let token = session
                .config()
                .get_extension::<crate::read_lifetime::ReadLifetime>()
                .ok_or(crate::read_lifetime::ReadLifetimeError::MissingLifetime)?;
            let bound = view
                .provider
                .downcast_ref::<crate::schema_provider::BoundNativeProvider>()
                .ok_or(crate::read_lifetime::ReadLifetimeError::MissingLifetime)?;
            if !Arc::ptr_eq(&token, bound.original_lifetime()) {
                return Err(crate::read_lifetime::ReadLifetimeError::MissingLifetime.into());
            }
            token.check()?;
        }
        let mut admitted_planner = self.clone();
        if let Some(view) = &admitted_view {
            admitted_planner.catalog = Arc::clone(&view.catalog);
            admitted_planner.bitmap_registry = Some(view.bitmaps.clone());
            admitted_planner.frozen_validity = true;
            admitted_planner.segment_cache = Arc::clone(&view.segment_cache);
        }
        if let Some(view) = &native_view {
            admitted_planner.catalog = Arc::clone(&view.catalog);
            admitted_planner.bitmap_registry = Some(view.bitmaps.clone());
            admitted_planner.frozen_validity = true;
            admitted_planner.segment_cache = Arc::clone(&view.segment_cache);
            admitted_planner.mutable_segments = None;
            admitted_planner.table_providers = None;
            admitted_planner
                .admitted_hot_batches
                .clone_from(&view.hot_batches);
        }
        admitted_planner.read_lifetime = session
            .config()
            .get_extension::<crate::read_lifetime::ReadLifetime>();
        if let Some(view) = &native_view {
            admitted_planner
                .admission_leases
                .clone_from(&view.local_leases);
        }
        Ok((admitted_planner, admitted_view))
    }

    async fn plan_foreign(
        &self,
        session: &dyn datafusion::catalog::Session,
        query_node: &SegmentQueryNode,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        // SEAM 2: a qualified node naming an attached Iceberg catalog resolves to
        // index-only star-tree segments via the foreign source — never the owned
        // catalog path (which has no row for a foreign table).
        if let Some(source) = self.iceberg_segment_source.as_ref()
            && let Some(foreign) = foreign_iceberg_ref(source, query_node.table_ref())
        {
            let loaded = if let Some(views) = session
                .config()
                .get_extension::<crate::managed_query::AdmittedIcebergTables>(
            ) {
                views.tables.lock().await.get(&foreign.qualified()).cloned()
            } else {
                None
            };
            let segments = if let Some(loaded) = loaded {
                if let Some(snapshot) = loaded.metadata().current_snapshot_id() {
                    let segments = source
                        .segments_for_bounded_snapshot(
                            &foreign,
                            snapshot,
                            Some(Arc::clone(&loaded)),
                            self.read_lifetime.clone(),
                        )
                        .await
                        .map_err(|error| DataFusionError::External(error.into()))?;
                    if segments.is_empty() {
                        vec![Arc::new(
                            crate::iceberg_startree::IcebergScanSegment::new(
                                self.iceberg_segment_source
                                    .as_ref()
                                    .context("Iceberg source missing")
                                    .map_err(|error| DataFusionError::External(error.into()))?
                                    .catalog_for(&foreign.catalog)
                                    .map_err(|error| DataFusionError::External(error.into()))?,
                                foreign.namespace.clone(),
                                foreign.table.clone(),
                                crate::index_catalog::SnapshotId(snapshot),
                                Arc::from(foreign.qualified()),
                            )
                            .with_admitted_table(loaded)
                            .with_lifetime(self.read_lifetime.clone()),
                        ) as Arc<dyn Segment>]
                    } else {
                        segments
                    }
                } else {
                    Vec::new()
                }
            } else {
                source.segments_for(&foreign).await.map_err(|e| {
                    DataFusionError::Execution(format!(
                        "failed to resolve Iceberg star-tree segments for '{}': {e:#}",
                        foreign.qualified()
                    ))
                })?
            };
            let exec = build_local_segment_exec(
                foreign.qualified(),
                segments,
                query_node.request().clone(),
                query_node.output_arrow_schema(),
                self.object_store_config.clone(),
                ScanExecutionContext {
                    config: session.config().clone(),
                    runtime: Arc::clone(session.runtime_env()),
                },
            )
            .await?;
            return Ok(Some(Arc::new(exec)));
        }

        Ok(None)
    }

    async fn split_admitted_segments(
        &self,
        session: &dyn datafusion::catalog::Session,
        query_node: &SegmentQueryNode,
        admitted_view: Option<&Arc<crate::read_replica::PreparedReplicaView>>,
        segment_metas: Vec<crate::catalog::SegmentMetadata>,
    ) -> Result<(Vec<Arc<dyn Segment>>, Vec<crate::catalog::SegmentMetadata>)> {
        // Phase 4 hybrid split: committed sealed segments → owned Iceberg
        // star-tree (cold); only the uncommitted tail stays local.
        let (cold_iceberg, local_metas) = if let Some(view) = admitted_view {
            if self.table_is_upsert(query_node.table_name()) {
                (Vec::new(), segment_metas)
            } else if let (Some(source), Some(snapshot)) = (
                &self.iceberg_segment_source,
                view.table.metadata().current_snapshot_id(),
            ) {
                let reference = crate::iceberg_startree::source::IcebergTableRef {
                    catalog: crate::iceberg_sink::OWNED_CATALOG_NAME.to_owned(),
                    namespace: self
                        .iceberg_sink
                        .as_ref()
                        .context("replica sink absent")
                        .map_err(|e| DataFusionError::External(e.into()))?
                        .namespace()
                        .to_url_string(),
                    table: query_node.table_name().to_owned(),
                };
                let cold = source
                    .segments_for_bounded_snapshot(
                        &reference,
                        snapshot,
                        Some(Arc::clone(&view.table)),
                        self.read_lifetime.clone(),
                    )
                    .await
                    .map_err(|e| DataFusionError::External(e.into()))?;
                if cold.is_empty() {
                    (Vec::new(), segment_metas)
                } else {
                    (cold, Vec::new())
                }
            } else {
                (Vec::new(), segment_metas)
            }
        } else if let Some(views) = session
            .config()
            .get_extension::<crate::managed_query::AdmittedIcebergTables>()
        {
            let loaded = views
                .tables
                .lock()
                .await
                .get(query_node.table_name())
                .cloned();
            if let Some(loaded) = loaded {
                self.admitted_owned_split(query_node.table_name(), segment_metas, loaded)
                    .await?
            } else {
                (Vec::new(), segment_metas)
            }
        } else {
            self.owned_hybrid_split(query_node.table_name(), segment_metas)
                .await
        };

        Ok((cold_iceberg, local_metas))
    }

    fn validate_segment_generations(
        table: &crate::catalog::TableMetadata,
        segment_metas: &[crate::catalog::SegmentMetadata],
    ) -> Result<()> {
        for expected in segment_metas {
            let unchanged = table.segments().iter().any(|current| {
                current.id == expected.id
                    && current.row_count == expected.row_count
                    && current.size_bytes == expected.size_bytes
                    && current.parquet_location == expected.parquet_location
            });
            if !unchanged {
                return Err(publication_conflict(format!(
                    "segment '{}' storage snapshot changed during planning; retry query",
                    expected.id
                )));
            }
        }
        Ok(())
    }

    /// Reuse cached segment payloads with this query's frozen validity and token.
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
    fn capture_cached_publication(
        cache: &HashMap<String, Arc<ParquetSegment>>,
        table: &str,
        metas: &[crate::catalog::SegmentMetadata],
    ) -> Result<Vec<Arc<dyn Segment>>> {
        metas
            .iter()
            .map(|meta| {
                let segment = &cache[&format!("{table}/{}", meta.id)];
                if segment.has_validity_bitmap() {
                    segment
                        .publication_snapshot()
                        .map(|snapshot| Arc::new(snapshot) as Arc<dyn Segment>)
                        .map_err(|error| DataFusionError::External(error.into()))
                } else {
                    Ok(Arc::clone(segment) as Arc<dyn Segment>)
                }
            })
            .collect()
    }

    fn build_cached_segments(
        &self,
        table_name: &str,
        segment_metas: &[crate::catalog::SegmentMetadata],
        table_schema: &SchemaRef,
        index_inputs: &TableIndexInputs<'_>,
    ) -> Result<Vec<Arc<dyn Segment>>> {
        // Compaction publishes catalog identity and bitmap under its write
        // lock. Keep the matching read guard through generation construction;
        // a metadata clone from an earlier async planning phase must retry if
        // publication changed instead of combining old visibility with new data.
        let catalog = self.catalog.read().map_err(|error| {
            DataFusionError::Internal(format!("catalog lock poisoned: {error}"))
        })?;
        let table = catalog.get_table(table_name).ok_or_else(|| {
            DataFusionError::Plan(format!("table '{table_name}' retired during planning"))
        })?;
        Self::validate_segment_generations(table, segment_metas)?;
        let current_keys: HashSet<String> = segment_metas
            .iter()
            .map(|s| format!("{table_name}/{}", s.id))
            .collect();

        // Phase 1: read lock — check if all segments are cached.
        let all_cached = {
            let cache = self.segment_cache.read().map_err(|e| {
                DataFusionError::Internal(format!("segment cache lock poisoned: {e}"))
            })?;
            segment_metas.iter().all(|segment| {
                cache
                    .get(&format!("{table_name}/{}", segment.id))
                    .is_some_and(|cached| {
                        cached.matches_catalog_file(
                            segment.row_count,
                            segment.size_bytes,
                            segment.parquet_location.as_deref(),
                        )
                    })
            })
        };

        if all_cached {
            let cache = self.segment_cache.read().map_err(|e| {
                DataFusionError::Internal(format!("segment cache lock poisoned: {e}"))
            })?;
            return self.bind_cached_segments(table_name, segment_metas, &cache);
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
            if let Some(token) = &self.read_lifetime {
                token.check()?;
            }
            let key = format!("{table_name}/{}", seg.id);
            if cache.get(&key).is_some_and(|cached| {
                cached.matches_catalog_file(
                    seg.row_count,
                    seg.size_bytes,
                    seg.parquet_location.as_deref(),
                )
            }) {
                continue;
            }
            cache.remove(&key);
            tracing::debug!(
                table = %table_name,
                segment_id = %seg.id,
                "segment cache miss — creating lazy-loaded segment"
            );
            let mut ps = self.create_cached_segment(table_name, seg, table_schema, index_inputs)?;
            let local_path = seg.local_parquet_path(
                &catalog
                    .data_dir()
                    .join("tables")
                    .join(table_name)
                    .join(&seg.id),
            );
            if let Some(lease) = local_path
                .as_ref()
                .and_then(|path| self.admission_leases.get(path))
            {
                ps = ps.with_admission_lease(Arc::clone(lease));
            }
            if let Some(token) = &self.read_lifetime {
                token.check()?;
            }
            cache.insert(key, Arc::new(ps));
        }

        let segments = self.bind_cached_segments(table_name, segment_metas, &cache)?;

        // Drop the write lock before returning to minimize hold time.
        drop(cache);
        drop(catalog);

        Ok(segments)
    }
    fn bind_cached_segments(
        &self,
        table_name: &str,
        segments: &[crate::catalog::SegmentMetadata],
        cache: &HashMap<String, Arc<ParquetSegment>>,
    ) -> Result<Vec<Arc<dyn Segment>>> {
        if self.read_lifetime.is_none() {
            return Self::capture_cached_publication(cache, table_name, segments);
        }
        Ok(segments
            .iter()
            .map(|segment| {
                let key = format!("{table_name}/{}", segment.id);
                Arc::new(
                    cache[&key]
                        .as_ref()
                        .clone()
                        .with_lifetime(self.read_lifetime.clone()),
                ) as Arc<dyn Segment>
            })
            .collect())
    }
    fn create_cached_segment(
        &self,
        table_name: &str,
        seg: &crate::catalog::SegmentMetadata,
        table_schema: &SchemaRef,
        index_inputs: &TableIndexInputs<'_>,
    ) -> Result<ParquetSegment> {
        let TableIndexInputs {
            star_tree_config,
            inverted_columns,
            bloom_columns,
            index_catalog,
        } = *index_inputs;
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
        let ps = ps.with_metadata_cache(Arc::clone(&self.metadata_cache));
        let ps = match &self.column_cache {
            Some(cache) => ps.with_column_cache(Arc::clone(cache)),
            None => ps,
        };
        // Wire in the S3 config for segments with remote Parquet locations
        // so query_via_scan_async can register the object store on its
        // ephemeral SessionContext. Fail early if the config is missing —
        // a late failure at query time produces a confusing error message.
        let ps = if seg
            .parquet_location
            .as_deref()
            .is_some_and(|location| location.starts_with("s3://"))
        {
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
        Ok(ps)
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

        let (admitted_planner, admitted_view) = self.admitted_planner(session, query_node).await?;
        let this = &admitted_planner;
        if let Some(plan) = this.plan_foreign(session, query_node).await? {
            return Ok(Some(plan));
        }

        let segments = if admitted_view.is_none() && this.read_lifetime.is_none() {
            this.capture_owned_query_segments(query_node).await?
        } else {
            let (
                table_schema,
                star_tree_config,
                segment_metas,
                inverted_columns,
                bloom_columns,
                index_catalog,
            ) = {
                let cat = this.catalog.read().map_err(|e| {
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

            let (cold_iceberg, local_metas) = this
                .split_admitted_segments(session, query_node, admitted_view.as_ref(), segment_metas)
                .await?;

            let planner = this.clone();
            let table_name = query_node.table_name().to_owned();
            let token = this.read_lifetime.clone();
            let request = query_node.request().clone();
            let building = tokio::task::spawn_blocking(move || {
                if let Some(token) = &planner.read_lifetime {
                    token.check()?;
                }
                let mut segments = planner.build_cached_segments(
                    &table_name,
                    &local_metas,
                    &table_schema,
                    &TableIndexInputs {
                        star_tree_config: star_tree_config.as_ref(),
                        inverted_columns: inverted_columns.as_ref(),
                        bloom_columns: bloom_columns.as_ref(),
                        index_catalog: &index_catalog,
                    },
                )?;
                planner.append_admitted_hot(&mut segments, &request)?;
                if let Some(token) = &planner.read_lifetime {
                    token.check()?;
                }
                Ok::<_, DataFusionError>(segments)
            });
            let mut segments: Vec<Arc<dyn Segment>> = if let Some(token) = token {
                token.run(building).await?
            } else {
                building.await
            }
            .map_err(|error| {
                DataFusionError::Execution(format!("native provider construction failed: {error}"))
            })??;
            // Cold tier: the owned Iceberg star-tree segment(s) for committed data.
            segments.extend(cold_iceberg);

            // Also add mutable segments if available for this table.
            if let Some(ms_registry) = &this.mutable_segments
                && let Ok(registry) = ms_registry.read()
                && let Some(table_segments) = registry.get(query_node.table_name())
                && let Ok(segs) = table_segments.read()
            {
                for seg in segs.iter() {
                    segments.push(Arc::clone(seg) as Arc<dyn Segment>);
                }
            }

            segments
        };

        let exec = build_local_segment_exec(
            query_node.table_name().to_owned(),
            segments,
            query_node.request().clone(),
            query_node.output_arrow_schema(),
            this.object_store_config.clone(),
            ScanExecutionContext {
                config: session.config().clone(),
                runtime: Arc::clone(session.runtime_env()),
            },
        )
        .await?;
        Ok(Some(this.bind_execution_lifetime(Arc::new(exec))))
    }
}

// Index/footer probing may perform local filesystem work. Keep it off the
// async planning worker while preserving its explicit execution resources.
async fn build_local_segment_exec(
    table: String,
    segments: Vec<Arc<dyn Segment>>,
    request: AggregationRequest,
    schema: SchemaRef,
    store: Option<Arc<crate::object_storage::ObjectStorageConfig>>,
    execution: ScanExecutionContext,
) -> Result<SegmentQueryExec> {
    SegmentQueryExec::new_with_execution(
        table,
        segments,
        request,
        schema,
        store.as_deref(),
        Some(&execution),
    )
    .await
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

    #[tokio::test]
    async fn local_scan_context_creates_private_custom_catalog_with_original_token() {
        let token =
            crate::read_lifetime::ReadLifetime::new(std::time::Duration::from_secs(30)).unwrap();
        let original = datafusion::prelude::SessionContext::new();
        let execution = ScanExecutionContext {
            config: original
                .state()
                .config()
                .clone()
                .with_default_catalog_and_schema("tenant", "analytics")
                .with_create_default_catalog_and_schema(false)
                .with_extension(Arc::clone(&token)),
            runtime: original.runtime_env(),
        };
        let local = local_scan_context(Some(&execution), None).unwrap();
        assert!(Arc::ptr_eq(&local.runtime_env(), &execution.runtime));
        assert!(Arc::ptr_eq(
            &local
                .state()
                .config()
                .get_extension::<crate::read_lifetime::ReadLifetime>()
                .unwrap(),
            &token,
        ));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![7]))],
        )
        .unwrap();
        let table = datafusion::datasource::MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        local
            .register_table("temporary_scan", Arc::new(table))
            .unwrap();
        let rows = local
            .sql("SELECT value FROM temporary_scan")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(rows[0].num_rows(), 1);
        assert!(original.catalog("tenant").is_none());
    }

    #[tokio::test]
    async fn publication_capture_retries_only_typed_conflicts() {
        let attempts = std::cell::Cell::new(0usize);
        let result = retry_publication_capture(|| {
            attempts.set(attempts.get() + 1);
            let generation = attempts.get();
            async move {
                if generation < 3 {
                    Err(publication_conflict("fresh capture required"))
                } else {
                    Ok(generation)
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(result, 3);
        assert_eq!(attempts.get(), 3);
        let attempts = std::cell::Cell::new(0usize);
        let error = retry_publication_capture(|| {
            attempts.set(attempts.get() + 1);
            async { Err::<(), _>(DataFusionError::Plan("actual storage failure".to_owned())) }
        })
        .await
        .unwrap_err();
        assert_eq!(attempts.get(), 1);
        assert!(error.to_string().contains("actual storage failure"));
    }

    #[tokio::test]
    async fn capture_retries_typed_contention_but_not_capacity_refusal() {
        use crate::memory_budget::{CapacityError, CapacityErrorKind, Group};
        for kind in [
            CapacityErrorKind::Contended,
            CapacityErrorKind::Saturated,
            CapacityErrorKind::Oversized,
            CapacityErrorKind::Disabled,
            CapacityErrorKind::Internal,
            CapacityErrorKind::Overflow,
            CapacityErrorKind::Misuse,
        ] {
            let attempts = std::cell::Cell::new(0);
            let result = retry_publication_capture(|| {
                attempts.set(attempts.get() + 1);
                let result = if attempts.get() == 1 {
                    Err(capture_admission_error(
                        anyhow::Error::new(CapacityError {
                            kind,
                            group: Group::Ingestion,
                            requested: 4,
                            used: 16,
                            limit: 1024,
                        })
                        .context("snapshot backing admission"),
                    ))
                } else {
                    Ok(42)
                };
                std::future::ready(result)
            })
            .await;
            if kind == CapacityErrorKind::Contended {
                assert_eq!(result.unwrap(), 42);
                assert_eq!(attempts.get(), 2);
            } else {
                let error = result.unwrap_err();
                assert_eq!(attempts.get(), 1);
                let DataFusionError::External(error) = error else {
                    panic!("typed capacity error lost")
                };
                assert_eq!(error.downcast_ref::<CapacityError>().unwrap().kind, kind);
            }
        }
    }

    #[test]
    fn capture_contention_keeps_type_through_datafusion_and_anyhow_context() {
        use crate::memory_budget::{CapacityError, CapacityErrorKind, Group};
        let capacity = CapacityError {
            kind: CapacityErrorKind::Contended,
            group: Group::Ingestion,
            requested: 4,
            used: 16,
            limit: 1024,
        };
        let nested = anyhow::Error::new(crate::memory_budget::AllocationError::Capacity(capacity))
            .context("backing allocation");
        assert!(is_retryable_admission_error(&nested));
        assert!(is_retryable_capture_error(&capture_admission_error(nested)));
        let wrapped = anyhow::Error::new(DataFusionError::External(Box::new(capacity)))
            .context("snapshot preparation");
        let error = capture_admission_error(wrapped);
        assert!(is_retryable_capture_error(&error));
        let lookalike = DataFusionError::Execution(capacity.to_string());
        assert!(!is_retryable_capture_error(&lookalike));
    }

    #[tokio::test]
    async fn fresh_catalog_capture_recovers_a_real_generation_conflict() {
        let dir = tempfile::tempdir().unwrap();
        let planner = planner_at(dir.path().to_path_buf());
        planner
            .catalog
            .write()
            .unwrap()
            .create_table("events", raw_table_schema())
            .unwrap();
        let stale = planner.owned_query_inputs("events").unwrap();
        planner
            .catalog
            .write()
            .unwrap()
            .add_segment("events", seg_meta("new"))
            .unwrap();
        let attempts = std::cell::Cell::new(0usize);
        let captured = retry_publication_capture(|| {
            let attempt = attempts.get();
            attempts.set(attempt + 1);
            let inputs = if attempt == 0 {
                Ok(stale.metas.clone())
            } else {
                planner
                    .owned_query_inputs("events")
                    .map(|inputs| inputs.metas)
            };
            let result = inputs.and_then(|metas| {
                planner.recheck_catalog_generation("events", &metas)?;
                Ok(metas)
            });
            std::future::ready(result)
        })
        .await
        .unwrap();
        assert_eq!(attempts.get(), 2);
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0].id, "new");
    }

    #[tokio::test]
    async fn publication_capture_backoff_is_cancellable() {
        let attempts = std::cell::Cell::new(0usize);
        let result = tokio::time::timeout(
            std::time::Duration::from_millis(15),
            retry_publication_capture(|| {
                attempts.set(attempts.get() + 1);
                async { Err::<(), _>(publication_conflict("concurrent publication")) }
            }),
        )
        .await;
        assert!(result.is_err());
        assert!((1..128).contains(&attempts.get()));
    }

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

    #[tokio::test]
    async fn segment_query_exec_debug_output() {
        let exec = SegmentQueryExec::new(
            "test".to_owned(),
            vec![],
            test_request(),
            test_schema(),
            None,
        )
        .await;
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

    #[tokio::test]
    async fn segment_query_exec_is_leaf() {
        let exec = SegmentQueryExec::new(
            "test".to_owned(),
            vec![],
            test_request(),
            test_schema(),
            None,
        )
        .await;
        assert!(
            exec.children().is_empty(),
            "exec should be a leaf node with no children"
        );
    }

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
        )
        .await;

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
        )
        .await;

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
        )
        .await;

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

    /// Counts actual fan-out calls independently of plan setup/pruning.
    #[derive(Debug)]
    struct CountingSegment {
        batch: RecordBatch,
        queries: Arc<std::sync::atomic::AtomicUsize>,
        indexed: bool,
    }

    impl Segment for CountingSegment {
        fn query(&self, _request: &AggregationRequest) -> anyhow::Result<RecordBatch> {
            self.queries
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(self.batch.clone())
        }

        fn can_use_index(&self, _request: &AggregationRequest) -> bool {
            self.indexed
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn execute_defers_fanout_until_stream_poll_and_preserves_query_path() {
        use futures::TryStreamExt as _;
        use std::sync::atomic::{AtomicUsize, Ordering};

        // Cover both the index path and the async individual-scan path.
        // In particular, DataFusion repartition may initialize this stream while
        // holding its mutex; execute must return before launching nested queries.
        for indexed in [false, true] {
            let queries = Arc::new(AtomicUsize::new(0));
            let segment = Arc::new(CountingSegment {
                batch: make_test_batch(&["US"], &[100]),
                queries: Arc::clone(&queries),
                indexed,
            }) as Arc<dyn Segment>;
            let exec = SegmentQueryExec::new(
                "test".to_owned(),
                vec![segment],
                test_request(),
                test_schema(),
                None,
            )
            .await;

            QUERY_STATS
                .scope(QueryStatsSlot::default(), async {
                    let stream = exec
                        .execute(0, Arc::new(TaskContext::default()))
                        .expect("stream initialization should succeed");
                    assert_eq!(
                        queries.load(Ordering::Relaxed),
                        0,
                        "execute must return without querying a segment"
                    );
                    assert!(
                        QUERY_STATS
                            .with(|slot| slot.snapshot().expect("query statistics lock").is_none()),
                        "unpolled streams must not publish execution statistics"
                    );

                    let batches: Vec<RecordBatch> = stream
                        .try_collect()
                        .await
                        .expect("polling should execute the query");
                    assert_eq!(queries.load(Ordering::Relaxed), 1);
                    assert_eq!(batches.len(), 1);
                    assert_eq!(
                        batches[0]
                            .column(1)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .expect("sum column")
                            .value(0),
                        100
                    );
                    let stats = QUERY_STATS
                        .with(|slot| slot.snapshot().expect("query statistics lock"))
                        .expect("polling task should receive query statistics");
                    assert_eq!(stats.segments_total, 1);
                    assert_eq!(stats.segments_indexed, usize::from(indexed));
                    assert_eq!(stats.path, if indexed { "STAR_TREE" } else { "FULL_SCAN" });
                })
                .await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reused_plan_publishes_to_current_query_scope() {
        let planning_slot = QueryStatsSlot::default();
        let exec = QUERY_STATS
            .scope(planning_slot.clone(), async {
                let segment = Arc::new(FixedSegment {
                    batch: make_test_batch(&["US"], &[100]),
                }) as Arc<dyn Segment>;
                Arc::new(
                    SegmentQueryExec::new(
                        "test".to_owned(),
                        vec![segment],
                        test_request(),
                        test_schema(),
                        None,
                    )
                    .await,
                )
            })
            .await;
        let execution_slot = QueryStatsSlot::default();
        QUERY_STATS
            .scope(execution_slot.clone(), async {
                datafusion::physical_plan::collect(exec, Arc::new(TaskContext::default()))
                    .await
                    .expect("collect reused plan");
            })
            .await;
        assert!(
            planning_slot
                .snapshot()
                .expect("planning stats lock")
                .is_none()
        );
        assert_eq!(
            execution_slot
                .snapshot()
                .expect("execution stats lock")
                .expect("current query receives statistics")
                .path,
            "FULL_SCAN",
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn nested_repartition_preserves_query_stats_and_concurrent_scope_isolation() {
        use datafusion::physical_plan::repartition::RepartitionExec;

        let run_query = |indexed, population| async move {
            QUERY_STATS
                .scope(QueryStatsSlot::default(), async move {
                    let segment = Arc::new(CountingSegment {
                        batch: make_test_batch(&["US"], &[population]),
                        queries: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                        indexed,
                    }) as Arc<dyn Segment>;
                    // Planning captures this query's shared sink before the
                    // outer repartition initializes children in a spawned task.
                    let exec = Arc::new(
                        SegmentQueryExec::new(
                            "test".to_owned(),
                            vec![segment],
                            test_request(),
                            test_schema(),
                            None,
                        )
                        .await,
                    ) as Arc<dyn ExecutionPlan>;
                    let inner = Arc::new(
                        RepartitionExec::try_new(exec, Partitioning::RoundRobinBatch(2))
                            .expect("inner repartition"),
                    ) as Arc<dyn ExecutionPlan>;
                    let outer = Arc::new(
                        RepartitionExec::try_new(inner, Partitioning::RoundRobinBatch(4))
                            .expect("outer repartition"),
                    ) as Arc<dyn ExecutionPlan>;
                    let batches = tokio::time::timeout(
                        std::time::Duration::from_secs(5),
                        datafusion::physical_plan::collect(outer, Arc::new(TaskContext::default())),
                    )
                    .await
                    .expect("repartition must finish without starving segment scans")
                    .expect("collect should succeed");
                    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
                    let batch = batches
                        .iter()
                        .find(|batch| batch.num_rows() > 0)
                        .expect("one output row");
                    assert_eq!(
                        batch
                            .column(1)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .expect("sum column")
                            .value(0),
                        population,
                    );
                    let stats = QUERY_STATS
                        .with(QueryStatsSlot::snapshot)
                        .expect("query statistics lock")
                        .expect("spawned repartition execution must publish query statistics");
                    assert_eq!(stats.path, if indexed { "STAR_TREE" } else { "FULL_SCAN" });
                    assert_eq!(stats.segments_indexed, usize::from(indexed));
                    assert_eq!(stats.segments_total, 1);
                })
                .await;
        };
        // Different paths make any cross-query sink contamination observable.
        tokio::join!(run_query(false, 100), run_query(true, 200));
    }

    // ─── QueryStats task-local tests ──────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn execute_populates_query_stats_in_task_local() {
        let seg = Arc::new(FixedSegment {
            batch: make_test_batch(&["US"], &[100]),
        }) as Arc<dyn Segment>;

        let exec = Arc::new(
            SegmentQueryExec::new(
                "test".to_owned(),
                vec![seg],
                test_request(),
                test_schema(),
                None,
            )
            .await,
        );

        let stats = QUERY_STATS
            .scope(QueryStatsSlot::default(), async {
                let ctx = Arc::new(TaskContext::default());
                let _batches = datafusion::physical_plan::collect(exec, ctx)
                    .await
                    .expect("collect should succeed");
                QUERY_STATS.with(|slot| slot.snapshot().expect("query statistics lock"))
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

        let exec = Arc::new(
            SegmentQueryExec::new(
                "test".to_owned(),
                vec![seg],
                test_request(),
                test_schema(),
                None,
            )
            .await,
        );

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

    #[tokio::test]
    async fn optimized_local_committed_scan_reuses_original_admission_pin_without_s3() {
        let directory = tempfile::tempdir().unwrap();
        let physical = directory.path().join("committed.parquet");
        let schema = raw_table_schema();
        let batch = make_raw_batch(&["a", "b"], &[10, 20]);
        let mut writer = parquet::arrow::ArrowWriter::try_new(
            std::fs::File::create(&physical).unwrap(),
            Arc::clone(&schema),
            None,
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let mut metadata = seg_meta("committed");
        metadata.parquet_location = Some(physical.to_string_lossy().into_owned());
        metadata.row_count = 2;
        metadata.size_bytes = std::fs::metadata(&physical).unwrap().len();
        let mut planner = planner_at(directory.path().to_path_buf());
        {
            let mut catalog = planner.catalog.write().unwrap();
            catalog.create_table("events", Arc::clone(&schema)).unwrap();
            catalog.add_segment("events", metadata.clone()).unwrap();
        }
        let token =
            crate::read_lifetime::ReadLifetime::new(std::time::Duration::from_secs(30)).unwrap();
        planner.read_lifetime = Some(Arc::clone(&token));
        let (pin, ()) =
            crate::file_lifetime::acquire_local_snapshot(&physical, |_| Ok(())).unwrap();
        planner.admission_leases.insert(physical.clone(), pin);
        let indexes: Arc<dyn crate::index_catalog::IndexCatalog> =
            Arc::new(crate::index_catalog::ManifestIndexCatalog::empty());
        let segments = planner
            .build_cached_segments(
                "events",
                &[metadata],
                &schema,
                &TableIndexInputs {
                    star_tree_config: None,
                    inverted_columns: None,
                    bloom_columns: None,
                    index_catalog: &indexes,
                },
            )
            .unwrap();
        assert_eq!(planner.segment_cache.read().unwrap().len(), 1);
        std::fs::remove_file(&physical).unwrap();
        let result = segments[0]
            .query_async(&AggregationRequest {
                group_by: vec![],
                aggregates: vec![AggregateExpr {
                    column: "population".into(),
                    function: AggFunction::Sum,
                }],
                predicates: vec![],
                range_predicates: vec![],
                exclusion_predicates: vec![],
            })
            .await
            .unwrap();
        assert_eq!(
            result
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            30
        );
        token.check().unwrap();
    }

    #[tokio::test]
    async fn hybrid_generation_recheck_rejects_concurrent_cold_catalog_publication() {
        let tmp = tempfile::tempdir().unwrap();
        let planner = planner_at(tmp.path().to_path_buf());
        let old = seg_meta("cold_old");
        {
            let mut catalog = planner.catalog.write().unwrap();
            catalog
                .create_table(
                    "events",
                    Arc::new(datafusion::arrow::datatypes::Schema::empty()),
                )
                .unwrap();
            catalog.add_segment("events", old.clone()).unwrap();
        }
        let expected = vec![old];
        planner
            .recheck_catalog_generation("events", &expected)
            .unwrap();
        let catalog = Arc::clone(&planner.catalog);
        let (published, observed) = tokio::sync::oneshot::channel();
        let writer = std::thread::spawn(move || {
            catalog
                .write()
                .unwrap()
                .add_segment("events", seg_meta("cold_new"))
                .unwrap();
            published.send(()).unwrap();
        });
        // A split selected before the asynchronous cold phase cannot discard
        // a later cold addition merely because its local-tail list is unchanged.
        let (_, local) = planner.owned_hybrid_split("events", expected.clone()).await;
        observed.await.unwrap();
        writer.join().unwrap();
        assert_eq!(local, expected);
        assert!(
            planner
                .recheck_catalog_generation("events", &expected)
                .is_err()
        );
        let fresh = planner
            .catalog
            .read()
            .unwrap()
            .get_table("events")
            .unwrap()
            .segments()
            .to_vec();
        planner
            .recheck_catalog_generation("events", &fresh)
            .unwrap();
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

        let exec = Arc::new(
            SegmentQueryExec::new(
                "test".to_owned(),
                vec![seg1, seg2],
                count_star_request(),
                count_star_schema(),
                None,
            )
            .await,
        );

        let stats = QUERY_STATS
            .scope(QueryStatsSlot::default(), async {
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

                QUERY_STATS.with(|slot| slot.snapshot().expect("query statistics lock"))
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

        let exec = Arc::new(
            SegmentQueryExec::new(
                "test".to_owned(),
                vec![seg],
                count_star_request(),
                count_star_schema(),
                None,
            )
            .await,
        );

        let stats = QUERY_STATS
            .scope(QueryStatsSlot::default(), async {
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

                QUERY_STATS.with(|slot| slot.snapshot().expect("query statistics lock"))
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

        let exec = Arc::new(
            SegmentQueryExec::new(
                "test".to_owned(),
                vec![stub, mutable],
                count_star_request(),
                count_star_schema(),
                None,
            )
            .await,
        );

        let stats = QUERY_STATS
            .scope(QueryStatsSlot::default(), async {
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

                QUERY_STATS.with(|slot| slot.snapshot().expect("query statistics lock"))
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

        let exec = Arc::new(
            SegmentQueryExec::new(
                "test".to_owned(),
                vec![mutable],
                count_star_request(),
                count_star_schema(),
                None,
            )
            .await,
        );

        let stats = QUERY_STATS
            .scope(QueryStatsSlot::default(), async {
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

                QUERY_STATS.with(|slot| slot.snapshot().expect("query statistics lock"))
            })
            .await;

        let qs = stats.expect("stats should be populated");
        assert_eq!(
            qs.path, "METADATA",
            "upsert mutable should use METADATA path"
        );
        assert_eq!(qs.rows_scanned, 0, "metadata path scans zero rows");
    }
    fn write_inverted_count_fixture(dir: &std::path::Path, schema: SchemaRef, ids: Vec<&str>) {
        use parquet::arrow::ArrowWriter;
        let batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(StringArray::from(ids))])
                .unwrap();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(dir.join("data.parquet")).unwrap(),
            schema,
            None,
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        crate::inverted_index::build_and_write(dir, &[batch], &["id".to_owned()]).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn inverted_count_captures_generation_before_same_path_replacement() {
        use crate::segment_query::EqualityPredicate;
        use datafusion::arrow::array::Int64Array;
        let tmp = tempfile::tempdir().unwrap();
        let directory = tmp.path().join("segment");
        std::fs::create_dir(&directory).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        write_inverted_count_fixture(&directory, Arc::clone(&schema), vec!["b", "a", "b", "a"]);
        let inverted = Arc::new(crate::index_cache::InvertedIndexCache::new(1 << 20));
        let make = |rows, validity| {
            Arc::new(ParquetSegment::with_index_cache(
                directory.clone(),
                Arc::clone(&schema),
                None,
                None,
                Some(Arc::new(RwLock::new(validity))),
                rows,
                Arc::new(StarTreeIndexCache::new(1 << 20)),
                Some(Arc::clone(&inverted)),
                None,
                None,
            ))
        };
        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![crate::segment_query::AggregateExpr {
                column: "*".to_owned(),
                function: crate::segment_query::AggFunction::Count,
            }],
            predicates: vec![EqualityPredicate {
                column: "id".to_owned(),
                value: "a".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };
        let output = Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::Int64,
            false,
        )]));
        let old = Arc::new(
            SegmentQueryExec::new(
                "events".to_owned(),
                vec![make(4, [1, 3].into_iter().collect())],
                request.clone(),
                Arc::clone(&output),
                None,
            )
            .await,
        );
        assert!(
            old.is_inverted_count(),
            "actual inverted filter captured during planning"
        );
        let warm_misses = inverted.miss_count();
        assert_eq!(warm_misses, 1);
        crate::file_lifetime::with_local_mutation(|| {
            std::fs::rename(&directory, tmp.path().join("old"))?;
            std::fs::create_dir(&directory)?;
            write_inverted_count_fixture(&directory, Arc::clone(&schema), vec!["a", "a", "a"]);
            Ok(())
        })
        .unwrap();
        let current = Arc::new(
            SegmentQueryExec::new(
                "events".to_owned(),
                vec![make(3, [0, 1, 2].into_iter().collect())],
                request,
                output,
                None,
            )
            .await,
        );
        assert!(current.is_inverted_count());
        assert!(
            inverted.miss_count() > warm_misses,
            "new generation reloads same-path index"
        );
        for (plan, expected) in [(old, 2), (current, 3)] {
            let result = datafusion::physical_plan::collect(plan, Arc::new(TaskContext::default()))
                .await
                .unwrap();
            assert_eq!(
                result[0]
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                expected
            );
        }
    }

    fn two_cube_segment(
        root: &std::path::Path,
        name: &str,
        values: &[i64],
        cache: &Arc<crate::column_cache::DecodedColumnCache>,
    ) -> (
        Arc<crate::parquet_segment::ParquetSegment>,
        Arc<RwLock<roaring::RoaringBitmap>>,
    ) {
        two_cube_segment_rows(root, name, &["US", "US"], values, cache)
    }

    fn two_cube_segment_rows(
        root: &std::path::Path,
        name: &str,
        countries: &[&str],
        values: &[i64],
        cache: &Arc<crate::column_cache::DecodedColumnCache>,
    ) -> (
        Arc<crate::parquet_segment::ParquetSegment>,
        Arc<RwLock<roaring::RoaringBitmap>>,
    ) {
        use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
        use parquet::arrow::ArrowWriter;

        let directory = root.join(name);
        std::fs::create_dir_all(&directory).unwrap();
        let raw = make_raw_batch(countries, values);
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![
                    AggregationFunction::Sum,
                    AggregationFunction::DistinctCountHll,
                ],
            }],
            max_leaf_records: 1,
        };
        let cube = crate::cube_index::CubeIndexBuilder::build(std::slice::from_ref(&raw), &config)
            .unwrap();
        for (filename, batch) in [
            ("data.parquet", raw),
            (crate::cube_index::CUBE_INDEX_FILENAME, cube),
        ] {
            let mut writer = ArrowWriter::try_new(
                std::fs::File::create(directory.join(filename)).unwrap(),
                batch.schema(),
                None,
            )
            .unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let bitmap = Arc::new(RwLock::new((0u32..2).collect()));
        let segment = crate::parquet_segment::ParquetSegment::with_index_cache(
            directory,
            raw_table_schema(),
            None,
            Some(config),
            Some(Arc::clone(&bitmap)),
            2,
            Arc::new(crate::index_cache::StarTreeIndexCache::new(0)),
            None,
            None,
            None,
        )
        .with_column_cache(Arc::clone(cache));
        (Arc::new(segment), bitmap)
    }

    async fn verify_grouped_cube_context(
        first: &crate::parquet_segment::ParquetSegment,
        second: &crate::parquet_segment::ParquetSegment,
    ) {
        let inputs = [first, second]
            .into_iter()
            .map(|segment| segment.cube_index_info(&test_request()).unwrap())
            .collect::<Vec<_>>();
        let context = SegmentQueryExec::build_cube_context(
            &inputs,
            &test_request(),
            &["country".to_owned()],
            None,
            None,
        )
        .await
        .expect("genuine grouped cube artifacts must build the cached union");
        drop(context);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mixed_cube_batch_admits_all_original_members_after_one_late_invalidation() {
        for invalidate in [false, true] {
            let temporary = tempfile::tempdir().unwrap();
            let cache = Arc::new(crate::column_cache::DecodedColumnCache::new(
                4 * 1024 * 1024,
            ));
            let (first, bitmap) = two_cube_segment(temporary.path(), "first", &[10, 20], &cache);
            let (second, _) = two_cube_segment(temporary.path(), "second", &[30, 40], &cache);
            verify_grouped_cube_context(&first, &second).await;
            let segments = vec![first as Arc<dyn Segment>, second as Arc<dyn Segment>];
            let old = Arc::new(
                SegmentQueryExec::new(
                    "events".to_owned(),
                    segments.clone(),
                    test_request(),
                    test_schema(),
                    None,
                )
                .await,
            );
            assert!(old.cube_ctx.is_some(), "actual cached two-cube union");
            assert_eq!(old.cube_segments.len(), 2);
            assert_eq!(cache.stats().decoded_rows, 0);
            if invalidate {
                bitmap.write().unwrap().remove(1);
            }
            let rows = datafusion::physical_plan::collect(old, Arc::new(TaskContext::default()))
                .await
                .unwrap();
            assert_eq!(
                rows[0]
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                100
            );
            assert_eq!(
                cache.stats().decoded_rows,
                if invalidate { 4 } else { 0 },
                "late invalidation uses both admitted raw members; unchanged union remains indexed"
            );
            let fresh = Arc::new(
                SegmentQueryExec::new(
                    "events".to_owned(),
                    segments,
                    test_request(),
                    test_schema(),
                    None,
                )
                .await,
            );
            let rows = datafusion::physical_plan::collect(fresh, Arc::new(TaskContext::default()))
                .await
                .unwrap();
            assert_eq!(
                rows[0]
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                if invalidate { 80 } else { 100 },
                "fresh admission captures current visibility"
            );
        }
    }

    async fn verify_single_blocking_thread_native_planning_and_warm_mixed_execution() {
        use datafusion::prelude::SessionContext;

        let temporary = tempfile::tempdir().unwrap();
        let cache = Arc::new(crate::column_cache::DecodedColumnCache::new(
            4 * 1024 * 1024,
        ));
        two_cube_segment(temporary.path(), "sealed", &[10, 20], &cache);
        let sealed = Arc::new(
            crate::parquet_segment::ParquetSegment::new(
                temporary.path().join("sealed"),
                raw_table_schema(),
                None,
                None,
                2,
            )
            .with_column_cache(Arc::clone(&cache)),
        );
        let config = crate::default_session_config()
            .with_batch_size(1)
            .with_target_partitions(1)
            .with_extension(Arc::clone(&cache));
        let ctx = SessionContext::new_with_config(config);
        let execution = ScanExecutionContext {
            config: ctx.copied_config(),
            runtime: ctx.runtime_env(),
        };
        for (pass, include_mutable) in [false, false, true].into_iter().enumerate() {
            let before = cache.stats().hits;
            let mut segments = vec![Arc::clone(&sealed) as Arc<dyn Segment>];
            if include_mutable {
                let mutable = Arc::new(MutableSegment::new(raw_table_schema(), 0, 0));
                mutable.append(make_raw_batch(&["US"], &[5]), 1).unwrap();
                segments.push(mutable);
            }
            let exec = build_local_segment_exec(
                "events".to_owned(),
                segments,
                test_request(),
                test_schema(),
                None,
                execution.clone(),
            )
            .await
            .unwrap();
            let scan = exec
                .scan_ctx
                .as_ref()
                .expect("actual admitted raw scan context");
            assert!(Arc::ptr_eq(&scan.ctx.runtime_env(), &ctx.runtime_env()));
            assert_eq!(scan.ctx.copied_config().batch_size(), 1);
            assert!(Arc::ptr_eq(
                &scan
                    .ctx
                    .copied_config()
                    .get_extension::<crate::column_cache::DecodedColumnCache>()
                    .unwrap(),
                &cache,
            ));
            let rows = datafusion::physical_plan::collect(Arc::new(exec), ctx.task_ctx())
                .await
                .unwrap();
            assert_eq!(
                rows[0]
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                if include_mutable { 35 } else { 30 }
            );
            if pass > 0 {
                assert!(cache.stats().hits > before);
            }
        }
        assert_eq!(
            cache.stats().decoded_rows,
            2,
            "warm sealed columns decode only once"
        );
        assert!(cache.stats().hits > 0);
        assert!(
            sealed.native_scan_count() >= 3,
            "production planning reaches the native provider"
        );
    }

    async fn verify_missing_cube_context_uses_all_admitted_raw_members() {
        use datafusion::prelude::SessionContext;

        let temporary = tempfile::tempdir().unwrap();
        let cache = Arc::new(crate::column_cache::DecodedColumnCache::new(
            4 * 1024 * 1024,
        ));
        let (first, _) = two_cube_segment(temporary.path(), "first", &[10, 20], &cache);
        let (second, _) = two_cube_segment(temporary.path(), "second", &[30, 40], &cache);
        std::fs::remove_file(
            temporary
                .path()
                .join("second")
                .join(crate::cube_index::CUBE_INDEX_FILENAME),
        )
        .unwrap();
        let ctx = SessionContext::new_with_config(
            crate::default_session_config()
                .with_target_partitions(1)
                .with_extension(Arc::clone(&cache)),
        );
        let exec = build_local_segment_exec(
            "events".to_owned(),
            vec![first as Arc<dyn Segment>, second as Arc<dyn Segment>],
            test_request(),
            test_schema(),
            None,
            ScanExecutionContext {
                config: ctx.copied_config(),
                runtime: ctx.runtime_env(),
            },
        )
        .await
        .unwrap();
        assert!(
            exec.cube_ctx.is_none(),
            "missing real artifact declines the cached cube union"
        );
        assert_eq!(exec.admitted_scans.len(), 2);
        let rows = datafusion::physical_plan::collect(Arc::new(exec), ctx.task_ctx())
            .await
            .unwrap();
        assert_eq!(
            rows[0]
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            100
        );
        assert_eq!(
            cache.stats().decoded_rows,
            4,
            "surviving cube also routes through admitted raw data"
        );
    }

    #[test]
    fn production_native_planning_and_execution_finish_with_one_blocking_thread() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let result = runtime.block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(8), async {
                verify_single_blocking_thread_native_planning_and_warm_mixed_execution().await;
                verify_missing_cube_context_uses_all_admitted_raw_members().await;
            })
            .await
        });
        // A failed timeout must report instead of hanging while joining blocked workers.
        runtime.shutdown_timeout(std::time::Duration::from_secs(1));
        result.expect("production planning/execution must not deadlock a single blocking worker");
    }

    fn distinct_cube_pair(
        root: &std::path::Path,
        cache: &Arc<crate::column_cache::DecodedColumnCache>,
    ) -> Vec<Arc<dyn Segment>> {
        let (first, _) = two_cube_segment_rows(root, "first", &["US", "DE"], &[10, 20], cache);
        let (second, _) = two_cube_segment_rows(root, "second", &["US", "JP"], &[30, 40], cache);
        vec![first as Arc<dyn Segment>, second as Arc<dyn Segment>]
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn genuine_two_cube_context_applies_equality_predicate_for_grouped_and_total_sum() {
        for grouped in [false, true] {
            let temporary = tempfile::tempdir().unwrap();
            let cache = Arc::new(crate::column_cache::DecodedColumnCache::new(
                4 * 1024 * 1024,
            ));
            let mut request = test_request();
            if !grouped {
                request.group_by.clear();
            }
            request
                .predicates
                .push(crate::segment_query::EqualityPredicate {
                    column: "country".to_owned(),
                    value: "US".to_owned(),
                });
            let schema =
                crate::segment_query::build_empty_result_schema(&request, &raw_table_schema())
                    .unwrap();
            let exec = Arc::new(
                SegmentQueryExec::new(
                    "events".to_owned(),
                    distinct_cube_pair(temporary.path(), &cache),
                    request,
                    schema,
                    None,
                )
                .await,
            );
            assert!(
                exec.cube_ctx.is_some(),
                "real filtered cube union is available"
            );
            assert_eq!(exec.cube_segments.len(), 2);
            assert_eq!(exec.segment_index_counts(), (2, 2));
            let rows = datafusion::physical_plan::collect(exec, Arc::new(TaskContext::default()))
                .await
                .unwrap();
            assert_eq!(rows[0].num_rows(), 1);
            let metric = usize::from(grouped);
            assert_eq!(
                rows[0]
                    .column(metric)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                40,
                "only matching US cube states may enter reaggregation"
            );
            if grouped {
                assert_eq!(
                    rows[0]
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap()
                        .value(0),
                    "US"
                );
            }
            assert_eq!(
                cache.stats().decoded_rows,
                0,
                "both genuine cubes remain on the specialized path"
            );
        }
    }

    fn assert_grouped_cube_hll_sketches(batch: &RecordBatch) {
        use datafusion::arrow::array::BinaryArray;

        let countries = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let sketches = batch
            .column(2)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert_eq!(batch.num_rows(), 3);
        for row in 0..batch.num_rows() {
            let (expected_sum, values) = match countries.value(row) {
                "US" => (40, vec!["10", "30"]),
                "DE" => (20, vec!["20"]),
                "JP" => (40, vec!["40"]),
                other => panic!("unexpected group {other}"),
            };
            let mut oracle = crate::hll::HyperLogLog::new(crate::hll::DEFAULT_LOG2M);
            for value in values {
                oracle.insert_value(value);
            }
            assert_eq!(sums.value(row), expected_sum);
            assert_eq!(sketches.value(row), oracle.serialize());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn genuine_grouped_two_cube_context_keeps_mixed_sum_and_hll_states_mergeable() {
        let temporary = tempfile::tempdir().unwrap();
        let cache = Arc::new(crate::column_cache::DecodedColumnCache::new(
            4 * 1024 * 1024,
        ));
        let mut request = test_request();
        request.aggregates.push(AggregateExpr {
            column: "population".to_owned(),
            function: AggFunction::DistinctCountHll,
        });
        let exec = Arc::new(
            SegmentQueryExec::new(
                "events".to_owned(),
                distinct_cube_pair(temporary.path(), &cache),
                request.clone(),
                crate::segment_query::build_empty_result_schema(&request, &raw_table_schema())
                    .unwrap(),
                None,
            )
            .await,
        );
        assert!(
            exec.cube_ctx.is_some(),
            "mixed Binary/numeric cube states form a valid context"
        );
        assert_eq!(exec.cube_segments.len(), 2);
        assert_eq!(exec.segment_index_counts(), (2, 2));
        let cube = exec.cube_ctx.as_ref().unwrap();
        let physical = cube
            .ctx
            .table(&cube.view_name)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let merged = crate::segment_query::reaggregate(&physical, &request).unwrap();
        assert_grouped_cube_hll_sketches(&merged);
        let expected = crate::segment_query::finalize_hll_columns(&merged, &request).unwrap();
        let rows = datafusion::physical_plan::collect(exec, Arc::new(TaskContext::default()))
            .await
            .unwrap();
        let sort_rows = |batch: &RecordBatch| {
            let countries = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let sums = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let counts = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let mut values = (0..batch.num_rows())
                .map(|row| {
                    (
                        countries.value(row).to_owned(),
                        sums.value(row),
                        counts.value(row),
                    )
                })
                .collect::<Vec<_>>();
            values.sort_unstable();
            values
        };
        assert_eq!(sort_rows(&rows[0]), sort_rows(&expected));
        assert_eq!(
            sort_rows(&rows[0]),
            vec![
                ("DE".to_owned(), 20, 1),
                ("JP".to_owned(), 40, 1),
                ("US".to_owned(), 40, 2)
            ]
        );
        assert_eq!(
            cache.stats().decoded_rows,
            0,
            "mixed aggregate states never fall back to raw data"
        );
    }

    fn batched_float_cube_segment(
        root: &std::path::Path,
        name: &str,
        values: &[f64],
        cache: &Arc<crate::column_cache::DecodedColumnCache>,
    ) -> Arc<dyn Segment> {
        use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
        use datafusion::arrow::array::Float64Array;
        use parquet::arrow::ArrowWriter;

        let directory = root.join(name);
        std::fs::create_dir(&directory).unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("Country", DataType::Utf8, false),
            Field::new("value", DataType::Float64, false),
        ]));
        let raw = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(
                    (0..values.len())
                        .map(|index| if index == 2 { "Other" } else { "O'Reilly" })
                        .collect::<Vec<_>>(),
                )),
                Arc::new(Float64Array::from(values.to_vec())),
            ],
        )
        .unwrap();
        let config = StarTreeConfig {
            dimensions_split_order: vec!["Country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "value".to_owned(),
                functions: vec![
                    AggregationFunction::Sum,
                    AggregationFunction::Min,
                    AggregationFunction::Max,
                    AggregationFunction::DistinctCountHll,
                ],
            }],
            max_leaf_records: 1,
        };
        let cube = crate::cube_index::CubeIndexBuilder::build(std::slice::from_ref(&raw), &config)
            .unwrap();
        for (filename, batch) in [
            ("data.parquet", raw),
            (crate::cube_index::CUBE_INDEX_FILENAME, cube),
        ] {
            let mut writer = ArrowWriter::try_new(
                std::fs::File::create(directory.join(filename)).unwrap(),
                batch.schema(),
                None,
            )
            .unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        Arc::new(
            crate::parquet_segment::ParquetSegment::with_cube_config(
                directory,
                schema,
                None,
                Some(config),
                None,
                values.len(),
            )
            .with_column_cache(Arc::clone(cache)),
        )
    }

    async fn assert_filtered_mixed_case_batched_float_cube(
        segments: Vec<Arc<dyn Segment>>,
        cache: &Arc<crate::column_cache::DecodedColumnCache>,
        request: &AggregationRequest,
        schema: &SchemaRef,
    ) {
        use datafusion::arrow::array::Float64Array;

        let mut filtered = request.clone();
        filtered.group_by = vec!["Country".to_owned()];
        filtered
            .predicates
            .push(crate::segment_query::EqualityPredicate {
                column: "Country".to_owned(),
                value: "O'Reilly".to_owned(),
            });
        let selected = Arc::new(
            SegmentQueryExec::new(
                "events".to_owned(),
                segments,
                filtered.clone(),
                crate::segment_query::build_empty_result_schema(&filtered, schema).unwrap(),
                None,
            )
            .await,
        );
        assert!(selected.cube_ctx.is_some());
        assert_eq!(selected.segment_index_counts(), (2, 2));
        let selected =
            datafusion::physical_plan::collect(selected, Arc::new(TaskContext::default()))
                .await
                .unwrap();
        assert_eq!(selected[0].num_rows(), 1);
        assert_eq!(
            selected[0]
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "O'Reilly"
        );
        assert_eq!(
            selected[0]
                .column(1)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0)
                .to_bits(),
            5.0_f64.to_bits()
        );
        assert_eq!(
            selected[0]
                .column(4)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            2
        );
        assert_eq!(cache.stats().decoded_rows, 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn genuine_batched_float_cubes_preserve_fractional_numeric_states_and_distinct_sketches()
    {
        use datafusion::arrow::array::{BinaryArray, Float64Array};

        let temporary = tempfile::tempdir().unwrap();
        let cache = Arc::new(crate::column_cache::DecodedColumnCache::new(
            4 * 1024 * 1024,
        ));
        let request = AggregationRequest {
            group_by: vec![],
            aggregates: [
                AggFunction::Sum,
                AggFunction::Min,
                AggFunction::Max,
                AggFunction::DistinctCountHll,
            ]
            .into_iter()
            .map(|function| AggregateExpr {
                column: "value".to_owned(),
                function,
            })
            .collect(),
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("Country", DataType::Utf8, false),
            Field::new("value", DataType::Float64, false),
        ]));
        let segments = vec![
            batched_float_cube_segment(temporary.path(), "first", &[1.25, 2.5, -0.5], &cache),
            batched_float_cube_segment(temporary.path(), "second", &[1.25], &cache),
        ];
        let exec = Arc::new(
            SegmentQueryExec::new(
                "events".to_owned(),
                segments.clone(),
                request.clone(),
                crate::segment_query::build_empty_result_schema(&request, &schema).unwrap(),
                None,
            )
            .await,
        );
        assert!(exec.cube_ctx.is_some());
        assert_eq!(exec.cube_segments.len(), 2);
        assert_eq!(exec.segment_index_counts(), (2, 2));
        let cube = exec.cube_ctx.as_ref().unwrap();
        let physical = cube
            .ctx
            .table(&cube.view_name)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let merged = crate::segment_query::reaggregate(&physical, &request).unwrap();
        let mut oracle = crate::hll::HyperLogLog::new(crate::hll::DEFAULT_LOG2M);
        for value in ["1.25", "2.5", "-0.5"] {
            oracle.insert_value(value);
        }
        assert_eq!(
            merged
                .column(3)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap()
                .value(0),
            oracle.serialize()
        );
        let result = datafusion::physical_plan::collect(exec, Arc::new(TaskContext::default()))
            .await
            .unwrap();
        for (column, expected) in [(0, 4.5_f64), (1, -0.5), (2, 2.5)] {
            assert_eq!(result[0].column(column).data_type(), &DataType::Float64);
            assert_eq!(
                result[0]
                    .column(column)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .value(0)
                    .to_bits(),
                expected.to_bits()
            );
        }
        assert_eq!(
            result[0]
                .column(3)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            3
        );
        assert_eq!(
            cache.stats().decoded_rows,
            0,
            "both fractional cubes stay on the specialized path"
        );
        assert_filtered_mixed_case_batched_float_cube(segments, &cache, &request, &schema).await;
    }
}
