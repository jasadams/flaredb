use std::sync::Arc;

use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;

use crate::star_tree::scan::StarTreeStateExec;

/// Which top-level execution path a query took.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryPath {
    /// The optimizer rewrote the query to use segment-level execution.
    /// Individual segments may use an index or scan, depending on coverage.
    SegmentQuery,

    /// The optimizer did not match — the query went through `DataFusion`'s
    /// normal execution path (Parquet scan, projection, etc.).
    DataFusionScan,

    /// Answered from the table's row counts alone, without reading anything,
    /// as an unfiltered `COUNT(*)` is.
    MetadataOnly,

    /// Filtered `COUNT(*)` answered entirely from inverted or range indexes —
    /// no star-tree traversal, no Parquet scan.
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
/// Walks the plan tree looking for the source of star-tree states. If found,
/// reports how many segments will use an index vs scan. If not found, the
/// query bypassed the optimizer: `DataFusion` scans, or answers from the
/// table's row counts without reading anything.
///
/// This function inspects the plan without executing it.
pub fn extract_query_path(plan: &Arc<dyn ExecutionPlan>) -> QueryPathInfo {
    let mut seen = Seen::default();
    walk_plan(plan.as_ref(), &mut seen);

    let (path, indexed, total) = seen.coverage.map_or_else(
        || {
            let path = if seen.constant_rows && !seen.reads_data {
                QueryPath::MetadataOnly
            } else {
                QueryPath::DataFusionScan
            };
            (path, 0, 0)
        },
        |(indexed, total, counts_only)| {
            let path = if counts_only {
                QueryPath::InvertedCount
            } else {
                QueryPath::SegmentQuery
            };
            (path, indexed, total)
        },
    );
    QueryPathInfo {
        path,
        indexed_segments: indexed,
        scan_segments: total - indexed,
        total_segments: total,
    }
}

#[derive(Default)]
struct Seen {
    /// Indexed and total segments of the star-tree aggregates, and whether
    /// every one of them was answered by counting.
    coverage: Option<(usize, usize, bool)>,
    /// Rows `DataFusion` made up from what it already knew.
    constant_rows: bool,
    reads_data: bool,
}

fn walk_plan(plan: &dyn ExecutionPlan, seen: &mut Seen) {
    if let Some(exec) = plan.downcast_ref::<StarTreeStateExec>() {
        let coverage = exec.coverage();
        let (indexed, total, counts_only) = seen.coverage.unwrap_or((0, 0, true));
        seen.coverage = Some((
            indexed + coverage.indexed,
            total + coverage.segments,
            counts_only && coverage.counts_only,
        ));
    } else if plan.downcast_ref::<PlaceholderRowExec>().is_some() {
        seen.constant_rows = true;
    } else if plan.children().is_empty() && plan.downcast_ref::<EmptyExec>().is_none() {
        seen.reads_data = true;
    }

    for child in plan.children() {
        walk_plan(child.as_ref(), seen);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    use super::*;
    use crate::star_tree::scan::Coverage;

    fn states(segments: usize, indexed: usize, counts_only: bool) -> Arc<dyn ExecutionPlan> {
        Arc::new(StarTreeStateExec::new(
            crate::star_tree::scan::Stored {
                sources: Vec::new(),
                count: None,
                scan: None,
            },
            0,
            Coverage {
                table: "test".to_owned(),
                segments,
                indexed,
                counts_only,
            },
            Arc::new(Schema::new(vec![Field::new(
                "state",
                DataType::Int64,
                true,
            )])),
            1,
            None,
        ))
    }

    #[test]
    fn extract_from_star_tree_states_all_indexed() {
        let info = extract_query_path(&states(2, 2, false));
        assert_eq!(info.path, QueryPath::SegmentQuery);
        assert_eq!(info.indexed_segments, 2);
        assert_eq!(info.scan_segments, 0);
        assert_eq!(info.total_segments, 2);
    }

    #[test]
    fn extract_from_star_tree_states_partial() {
        let info = extract_query_path(&states(2, 1, false));
        assert_eq!(info.path, QueryPath::SegmentQuery);
        assert_eq!(info.indexed_segments, 1);
        assert_eq!(info.scan_segments, 1);
        assert_eq!(info.total_segments, 2);
    }

    #[test]
    fn extract_from_index_counts() {
        let info = extract_query_path(&states(3, 3, true));
        assert_eq!(info.path, QueryPath::InvertedCount);
        assert_eq!(info.indexed_segments, 3);
    }
}
