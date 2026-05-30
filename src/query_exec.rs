use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{DFSchemaRef, DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, PlanProperties};
use datafusion::physical_plan::memory::MemoryStream;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, SendableRecordBatchStream,
};

use rayon::prelude::*;

use crate::catalog::Catalog;
use crate::ingestion::mutable_segment::MutableSegment;
use crate::parquet_segment::ParquetSegment;
use crate::segment_query::{AggregationRequest, Segment};

// ─── QueryStats ───────────────────────────────────────────────────────

/// Execution statistics for a single query, surfaced via the HTTP API
/// when the `X-Include-Stats: true` request header is present.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct QueryStats {
    /// Wall-clock time for segment execution in milliseconds.
    pub elapsed_ms: u64,
    /// Query execution path: `"STAR_TREE"`, `"FULL_SCAN"`, or `"PARTIAL"`.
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

/// A custom logical plan node that carries an [`AggregationRequest`] and
/// table name. This is the logical representation of a pushed-down
/// aggregation query that will be executed against one or more segments.
///
/// This node carries no filesystem paths or segment directories — the
/// physical planner resolves those from the catalog at planning time.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub(crate) struct SegmentQueryNode {
    table_name: String,
    request: AggregationRequest,
    schema: DFSchemaRef,
}

impl SegmentQueryNode {
    /// Create a new `SegmentQueryNode`.
    pub(crate) const fn new(
        table_name: String,
        request: AggregationRequest,
        schema: DFSchemaRef,
    ) -> Self {
        Self {
            table_name,
            request,
            schema,
        }
    }

    /// The name of the table this query targets.
    pub(crate) fn table_name(&self) -> &str {
        &self.table_name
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
        self.table_name.partial_cmp(&other.table_name)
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
            self.table_name,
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
}

impl fmt::Debug for SegmentQueryExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentQueryExec")
            .field("segments_count", &self.segments.len())
            .field("request", &self.request)
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

impl SegmentQueryExec {
    /// Create a new `SegmentQueryExec`.
    pub(crate) fn new(
        table_name: String,
        segments: Vec<Arc<dyn Segment>>,
        request: AggregationRequest,
        schema: SchemaRef,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));

        Self {
            table_name,
            segments,
            request,
            schema,
            properties,
        }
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

    fn as_any(&self) -> &dyn Any {
        self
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
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let query_start = std::time::Instant::now();

        let index_segments = self
            .segments
            .iter()
            .filter(|s| s.can_use_index(&self.request))
            .count();
        let scan_segments = self.segments.len() - index_segments;

        let handle = tokio::runtime::Handle::current();
        let request = &self.request;
        let results: Vec<std::result::Result<RecordBatch, String>> = self
            .segments
            .par_iter()
            .map(|segment| {
                let _guard = handle.enter();
                segment
                    .query(request)
                    .map_err(|e| format!("segment query failed: {e}"))
            })
            .collect();

        let mut per_segment_batches = Vec::with_capacity(results.len());
        for result in results {
            per_segment_batches.push(result.map_err(|e| DataFusionError::Execution(e))?);
        }

        let rows_scanned: usize = per_segment_batches.iter().map(RecordBatch::num_rows).sum();

        // Normalize schemas: star-tree and scan paths produce identical
        // columns in the same order but with different field names
        // (e.g. "revenue_SUM" vs "sum(revenue)") and sometimes different
        // string types (Utf8 vs Utf8View). Align all batches to the first
        // non-empty schema so concat_batches in reaggregate succeeds.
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

        let merged_batch =
            crate::segment_query::reaggregate(&per_segment_batches, &self.request)
                .map_err(|e| DataFusionError::Execution(format!("re-aggregation failed: {e}")))?;

        let final_batch = crate::segment_query::finalize_hll_columns(&merged_batch, &self.request)
            .map_err(|e| DataFusionError::Execution(format!("HLL finalization failed: {e}")))?;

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
}

impl SegmentQueryPlanner {
    /// Create a new `SegmentQueryPlanner`.
    pub const fn new(catalog: Arc<RwLock<Catalog>>, data_dir: PathBuf) -> Self {
        Self {
            catalog,
            data_dir,
            mutable_segments: None,
        }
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
        _session_state: &datafusion::execution::SessionState,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(query_node) = node.as_any().downcast_ref::<SegmentQueryNode>() else {
            return Ok(None); // Not our node — delegate to another planner.
        };

        let (table_schema, star_tree_config, segment_metas) = {
            let cat = self.catalog.read().map_err(|e| {
                DataFusionError::Internal(format!("failed to acquire catalog read lock: {e}"))
            })?;
            let table = cat.get_table(query_node.table_name()).ok_or_else(|| {
                DataFusionError::Plan(format!("table '{}' not found", query_node.table_name()))
            })?;
            (
                Arc::clone(table.schema()),
                table.star_tree_config().cloned(),
                table.segments().to_vec(),
            )
        };

        let mut segments: Vec<Arc<dyn Segment>> = segment_metas
            .iter()
            .map(|seg| {
                let seg_dir = self
                    .data_dir
                    .join("tables")
                    .join(query_node.table_name())
                    .join(&seg.id);
                Arc::new(ParquetSegment::new(
                    seg_dir,
                    Arc::clone(&table_schema),
                    star_tree_config.clone(),
                    None,
                )) as Arc<dyn Segment>
            })
            .collect();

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

        let exec = SegmentQueryExec::new(
            query_node.table_name().to_owned(),
            segments,
            query_node.request().clone(),
            query_node.output_arrow_schema(),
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
        let node = SegmentQueryNode::new("cities".to_owned(), test_request(), test_df_schema());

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
        let node = SegmentQueryNode::new("cities".to_owned(), test_request(), test_df_schema());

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
        let node_a = SegmentQueryNode::new("alpha".to_owned(), test_request(), test_df_schema());
        let node_b = SegmentQueryNode::new("beta".to_owned(), test_request(), test_df_schema());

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
        let exec = SegmentQueryExec::new("test".to_owned(), vec![], test_request(), test_schema());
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
        let exec = SegmentQueryExec::new("test".to_owned(), vec![], test_request(), test_schema());
        assert!(
            exec.children().is_empty(),
            "exec should be a leaf node with no children"
        );
    }

    #[tokio::test]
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
        let exec = SegmentQueryExec::new("test".to_owned(), vec![], test_request(), test_schema());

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

        let exec =
            SegmentQueryExec::new("test".to_owned(), segments, test_request(), test_schema());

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

    #[tokio::test]
    async fn execute_populates_query_stats_in_task_local() {
        let seg = Arc::new(FixedSegment {
            batch: make_test_batch(&["US"], &[100]),
        }) as Arc<dyn Segment>;

        let exec = Arc::new(SegmentQueryExec::new(
            "test".to_owned(),
            vec![seg],
            test_request(),
            test_schema(),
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

    #[tokio::test]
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
        ));

        let ctx = Arc::new(TaskContext::default());
        let batches = datafusion::physical_plan::collect(exec, ctx)
            .await
            .expect("collect should succeed without task-local scope");

        assert_eq!(batches.len(), 1, "should produce one output batch");
        assert_eq!(batches[0].num_rows(), 1, "should have 1 row in result");
    }
}
