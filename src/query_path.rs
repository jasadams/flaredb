use std::sync::Arc;

use datafusion::physical_plan::ExecutionPlan;

use crate::pk_optimizer::PkLookupExec;
use crate::query_exec::SegmentQueryExec;

/// Which top-level execution path a query took.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryPath {
    /// The optimizer rewrote the query to use segment-level execution.
    /// Individual segments may use an index or scan, depending on coverage.
    SegmentQuery,

    /// The PK index optimizer rewrote the query to a direct hash lookup
    /// against the in-memory PK index on an upsert table.
    PkLookup,

    /// The optimizer did not match — the query went through `DataFusion`'s
    /// normal execution path (Parquet scan, projection, etc.).
    DataFusionScan,

    /// Unfiltered `COUNT(*)` answered from segment metadata alone — no
    /// star-tree traversal, no Parquet scan. Sub-millisecond.
    MetadataOnly,

    /// Filtered `COUNT(*)` answered entirely from inverted indexes — no
    /// star-tree traversal, no Parquet scan. Uses `build_filter()` →
    /// `IndexFilter::count()` to compute the result.
    InvertedCount,
}

/// Detailed information about the execution path chosen for a query.
///
/// Obtained by inspecting a physical plan via [`extract_query_path`] —
/// does not execute the query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryPathInfo {
    /// The top-level execution path.
    pub path: QueryPath,

    /// Number of segments that will answer from a pre-computed index
    /// (star-tree today, bitmap/bloom in the future).
    pub indexed_segments: usize,

    /// Number of segments that will fall back to raw data scanning
    /// (Parquet or in-memory).
    pub scan_segments: usize,

    /// Total number of segments involved in the query.
    pub total_segments: usize,
}

/// Extract query path information from a physical execution plan.
///
/// Walks the plan tree looking for `SegmentQueryExec` nodes. If found,
/// reports how many segments will use an index vs scan. If not found,
/// the query bypassed the optimizer and will use `DataFusion`'s normal
/// scan path.
///
/// This function inspects the plan without executing it.
pub fn extract_query_path(plan: &Arc<dyn ExecutionPlan>) -> QueryPathInfo {
    let mut indexed = 0usize;
    let mut total = 0usize;
    let mut found = false;
    let mut pk_lookup_found = false;
    let mut metadata_only_found = false;
    let mut inverted_count_found = false;

    walk_plan(
        plan.as_ref(),
        &mut found,
        &mut indexed,
        &mut total,
        &mut pk_lookup_found,
        &mut metadata_only_found,
        &mut inverted_count_found,
    );

    if metadata_only_found {
        QueryPathInfo {
            path: QueryPath::MetadataOnly,
            indexed_segments: 0,
            scan_segments: 0,
            total_segments: total,
        }
    } else if inverted_count_found {
        QueryPathInfo {
            path: QueryPath::InvertedCount,
            indexed_segments: total,
            scan_segments: 0,
            total_segments: total,
        }
    } else if pk_lookup_found {
        QueryPathInfo {
            path: QueryPath::PkLookup,
            indexed_segments: 0,
            scan_segments: 0,
            total_segments: 0,
        }
    } else if found {
        QueryPathInfo {
            path: QueryPath::SegmentQuery,
            indexed_segments: indexed,
            scan_segments: total - indexed,
            total_segments: total,
        }
    } else {
        QueryPathInfo {
            path: QueryPath::DataFusionScan,
            indexed_segments: 0,
            scan_segments: 0,
            total_segments: 0,
        }
    }
}

fn walk_plan(
    plan: &dyn ExecutionPlan,
    found: &mut bool,
    indexed: &mut usize,
    total: &mut usize,
    pk_lookup_found: &mut bool,
    metadata_only_found: &mut bool,
    inverted_count_found: &mut bool,
) {
    if let Some(exec) = plan.as_any().downcast_ref::<SegmentQueryExec>() {
        *found = true;
        if exec.is_metadata_only() {
            *metadata_only_found = true;
        } else if exec.is_inverted_count() {
            *inverted_count_found = true;
        }
        let (idx, tot) = exec.segment_index_counts();
        *indexed += idx;
        *total += tot;
    }

    if plan.as_any().downcast_ref::<PkLookupExec>().is_some() {
        *pk_lookup_found = true;
    }

    for child in plan.children() {
        walk_plan(
            child.as_ref(),
            found,
            indexed,
            total,
            pk_lookup_found,
            metadata_only_found,
            inverted_count_found,
        );
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::arrow::record_batch::RecordBatch;

    use super::*;
    use crate::segment_query::{AggFunction, AggregateExpr, AggregationRequest, Segment};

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

    #[derive(Debug)]
    struct StubSegment {
        has_index: bool,
    }

    impl Segment for StubSegment {
        fn query(&self, _request: &AggregationRequest) -> anyhow::Result<RecordBatch> {
            Ok(RecordBatch::try_new(
                test_schema(),
                vec![
                    Arc::new(StringArray::from(vec!["US"])),
                    Arc::new(Int64Array::from(vec![100])),
                ],
            )
            .unwrap())
        }

        fn can_use_index(&self, _request: &AggregationRequest) -> bool {
            self.has_index
        }
    }

    #[test]
    fn extract_from_segment_query_exec_all_indexed() {
        let segments: Vec<Arc<dyn Segment>> = vec![
            Arc::new(StubSegment { has_index: true }),
            Arc::new(StubSegment { has_index: true }),
        ];
        let exec =
            SegmentQueryExec::new("test".to_owned(), segments, test_request(), test_schema());
        let plan: Arc<dyn ExecutionPlan> = Arc::new(exec);
        let info = extract_query_path(&plan);

        assert_eq!(info.path, QueryPath::SegmentQuery);
        assert_eq!(info.indexed_segments, 2);
        assert_eq!(info.scan_segments, 0);
        assert_eq!(info.total_segments, 2);
    }

    #[test]
    fn extract_from_segment_query_exec_partial() {
        let segments: Vec<Arc<dyn Segment>> = vec![
            Arc::new(StubSegment { has_index: true }),
            Arc::new(StubSegment { has_index: false }),
        ];
        let exec =
            SegmentQueryExec::new("test".to_owned(), segments, test_request(), test_schema());
        let plan: Arc<dyn ExecutionPlan> = Arc::new(exec);
        let info = extract_query_path(&plan);

        assert_eq!(info.path, QueryPath::SegmentQuery);
        assert_eq!(info.indexed_segments, 1);
        assert_eq!(info.scan_segments, 1);
        assert_eq!(info.total_segments, 2);
    }
}
