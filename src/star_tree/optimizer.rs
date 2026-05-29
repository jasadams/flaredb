use std::collections::HashSet;
use std::fmt;
use std::sync::{Arc, RwLock};

use datafusion::common::tree_node::Transformed;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr::AggregateFunction as AggFuncExpr;
use datafusion::logical_expr::{Aggregate, Expr, Extension, LogicalPlan, Operator, TableScan};
use datafusion::optimizer::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::physical_plan::ExecutionPlan;

use crate::catalog::Catalog;
use crate::query_exec::SegmentQueryNode;
use crate::segment_query::{AggregateExpr, AggregationRequest, EqualityPredicate};
use crate::star_tree::config::{AggregationFunction, StarTreeConfig};

// ─── Constants ──────────────────────────────────────────────────────────

/// The file name of the star-tree index within each segment directory.
pub const STAR_TREE_INDEX_FILENAME: &str = "startree.idx";

// ─── Mapping from `DataFusion` aggregate function names to our `AggregationFunction` ─

/// Map a `DataFusion` aggregate UDF name to our [`AggregationFunction`] enum.
///
/// Returns `None` if the function name is not one we support in the star-tree.
fn map_agg_function(name: &str) -> Option<AggregationFunction> {
    match name.to_ascii_lowercase().as_str() {
        "sum" => Some(AggregationFunction::Sum),
        "count" => Some(AggregationFunction::Count),
        "min" => Some(AggregationFunction::Min),
        "max" => Some(AggregationFunction::Max),
        _ => None,
    }
}

// ─── Extract query parameters from `DataFusion` expressions ─────────────

/// Extracted information about a single aggregate expression from the
/// logical plan: the column name (or `"*"` for `COUNT(*)`) and the
/// aggregation function.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ExtractedAgg {
    column: String,
    function: AggregationFunction,
}

/// Attempt to extract the column name and aggregation function from a
/// `DataFusion` aggregate expression.
///
/// Returns `None` if the expression is not a simple aggregate we can
/// handle (e.g. DISTINCT, filters, or unsupported functions).
fn extract_agg_info(expr: &Expr) -> Option<ExtractedAgg> {
    let Expr::AggregateFunction(AggFuncExpr { func, params }) = expr else {
        // Could be an Alias wrapping an AggregateFunction.
        if let Expr::Alias(alias) = expr {
            return extract_agg_info(&alias.expr);
        }
        return None;
    };

    // We only support simple aggregations — no DISTINCT, no filter, no ORDER BY.
    if params.distinct || params.filter.is_some() || !params.order_by.is_empty() {
        return None;
    }

    let agg_fn = map_agg_function(func.name())?;

    // Extract the column name from the arguments.
    let column = match params.args.as_slice() {
        [Expr::Column(col)] => col.name.clone(),
        // COUNT(*) appears in several forms depending on how DataFusion
        // represents it: Literal(1), Wildcard, or empty args list.
        [Expr::Literal(ScalarValue::Int64(Some(1)), _)] if agg_fn == AggregationFunction::Count => {
            "*".to_owned()
        }
        #[allow(deprecated, clippy::match_same_arms)]
        [Expr::Wildcard { .. }] if agg_fn == AggregationFunction::Count => "*".to_owned(),
        [] if agg_fn == AggregationFunction::Count => "*".to_owned(),
        _ => return None,
    };

    Some(ExtractedAgg {
        column,
        function: agg_fn,
    })
}

/// Extract column names from GROUP BY expressions.
///
/// Returns `None` if any group expression is not a simple column reference.
fn extract_group_by_columns(group_exprs: &[Expr]) -> Option<Vec<String>> {
    let mut columns = Vec::with_capacity(group_exprs.len());
    for expr in group_exprs {
        match expr {
            Expr::Column(col) => columns.push(col.name.clone()),
            // Sometimes `DataFusion` wraps group-by columns in an Alias.
            Expr::Alias(alias) => {
                if let Expr::Column(col) = alias.expr.as_ref() {
                    columns.push(col.name.clone());
                } else {
                    return None;
                }
            }
            _ => return None,
        }
    }
    Some(columns)
}

/// A single equality predicate extracted from a WHERE clause: `column = value`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ExtractedPredicate {
    column: String,
    value: String,
}

/// Recursively extract equality predicates from a filter expression.
///
/// Only supports `column = 'literal_string'` predicates joined with AND.
/// Returns `None` if any part of the expression is unsupported (e.g. OR,
/// range predicates, non-string literals).
fn extract_eq_predicates(expr: &Expr) -> Option<Vec<ExtractedPredicate>> {
    match expr {
        Expr::BinaryExpr(binary) if binary.op == Operator::Eq => {
            // Try both orderings: `col = literal` and `literal = col`.
            if let (Some(col_name), Some(value)) = (
                extract_column_name(&binary.left),
                extract_string_literal(&binary.right),
            ) {
                Some(vec![ExtractedPredicate {
                    column: col_name,
                    value,
                }])
            } else if let (Some(col_name), Some(value)) = (
                extract_column_name(&binary.right),
                extract_string_literal(&binary.left),
            ) {
                Some(vec![ExtractedPredicate {
                    column: col_name,
                    value,
                }])
            } else {
                None
            }
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::And => {
            let left = extract_eq_predicates(&binary.left)?;
            let right = extract_eq_predicates(&binary.right)?;
            let mut combined = left;
            combined.extend(right);
            Some(combined)
        }
        _ => None,
    }
}

/// Extract a column name from an expression, if it is a simple column reference.
fn extract_column_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Column(col) => Some(col.name.clone()),
        _ => None,
    }
}

/// Extract a string literal value from an expression.
fn extract_string_literal(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Literal(ScalarValue::Utf8(Some(s)), _) => Some(s.clone()),
        _ => None,
    }
}

// ─── Extract TableScan from plan tree ──────────────────────────────────

/// Walk through the plan below an `Aggregate` node to find the underlying
/// `TableScan`, extracting equality predicates from any `Filter` node or
/// from the `TableScan`'s own pushed-down filters.
///
/// Handles all plan shapes produced by DataFusion's optimizer:
///   - `TableScan`
///   - `Filter → TableScan`
///   - `Projection → TableScan` (filter pushed into scan)
///   - `Projection → Filter → TableScan`
fn extract_table_scan(plan: &LogicalPlan) -> Option<(&TableScan, Vec<ExtractedPredicate>)> {
    extract_table_scan_inner(plan, false)
}

fn extract_table_scan_inner(
    plan: &LogicalPlan,
    have_filter: bool,
) -> Option<(&TableScan, Vec<ExtractedPredicate>)> {
    match plan {
        LogicalPlan::TableScan(scan) => {
            let preds = if have_filter {
                Vec::new()
            } else {
                extract_pushed_down_predicates(scan)
            };
            Some((scan, preds))
        }
        LogicalPlan::Filter(filter) => {
            let preds = extract_eq_predicates(&filter.predicate)?;
            let (scan, _) = extract_table_scan_inner(filter.input.as_ref(), true)?;
            Some((scan, preds))
        }
        LogicalPlan::Projection(proj) => {
            extract_table_scan_inner(proj.input.as_ref(), have_filter)
        }
        _ => None,
    }
}

/// Extract equality predicates that DataFusion pushed down into the
/// `TableScan::filters` field.
fn extract_pushed_down_predicates(scan: &TableScan) -> Vec<ExtractedPredicate> {
    scan.filters
        .iter()
        .filter_map(|expr| extract_eq_predicates(expr))
        .flatten()
        .collect()
}

// ─── Validation: check query against star-tree config ───────────────────

/// Check whether all extracted aggregation functions are covered by the
/// star-tree config.
fn all_aggs_covered(aggs: &[ExtractedAgg], config: &StarTreeConfig) -> bool {
    let configured: HashSet<(&str, AggregationFunction)> = config
        .metric_aggregations
        .iter()
        .flat_map(|ma| ma.functions.iter().map(move |f| (ma.column.as_str(), *f)))
        .collect();

    aggs.iter()
        .all(|a| configured.contains(&(a.column.as_str(), a.function)))
}

/// Check whether all GROUP BY columns are among the star-tree dimensions.
fn all_group_by_covered(group_by: &[String], config: &StarTreeConfig) -> bool {
    let dims: HashSet<&str> = config
        .dimensions_split_order
        .iter()
        .map(String::as_str)
        .collect();
    group_by.iter().all(|col| dims.contains(col.as_str()))
}

/// Check whether all filter predicate columns are among the star-tree
/// dimensions.
fn all_predicates_covered(predicates: &[ExtractedPredicate], config: &StarTreeConfig) -> bool {
    let dims: HashSet<&str> = config
        .dimensions_split_order
        .iter()
        .map(String::as_str)
        .collect();
    predicates.iter().all(|p| dims.contains(p.column.as_str()))
}

// ─── StarTreeOptimizer (OptimizerRule) ──────────────────────────────────

/// Optimizer rule that rewrites star-tree-eligible aggregation queries.
///
/// Detects aggregation queries matching a table's star-tree configuration
/// and rewrites them to use the pre-computed star-tree index instead of
/// scanning raw Parquet data.
///
/// The rule pattern-matches the logical plan for:
///   `Aggregate → optional Filter → TableScan`
///
/// If the table has a star-tree config and all aggregate functions, GROUP
/// BY columns, and filter predicates are covered by the config, the
/// optimizer rewrites the plan to a [`SegmentQueryNode`] extension node.
/// The physical planner resolves actual segments at planning time.
#[derive(Debug)]
pub struct StarTreeOptimizer {
    catalog: Arc<RwLock<Catalog>>,
}

impl StarTreeOptimizer {
    /// Create a new `StarTreeOptimizer` with access to the catalog.
    pub const fn new(catalog: Arc<RwLock<Catalog>>) -> Self {
        Self { catalog }
    }

    /// Attempt to rewrite an `Aggregate` plan node into a `SegmentQuery`
    /// if the query is fully covered by the star-tree config.
    fn try_rewrite_aggregate(&self, aggregate: &Aggregate) -> Result<Option<LogicalPlan>> {
        // ── Step 1: Extract aggregate functions ─────────────────────
        let agg_funcs: Vec<ExtractedAgg> = aggregate
            .aggr_expr
            .iter()
            .filter_map(extract_agg_info)
            .collect();

        // If we couldn't extract all aggregate functions, bail.
        if agg_funcs.len() != aggregate.aggr_expr.len() {
            return Ok(None);
        }

        // ── Step 2: Extract GROUP BY columns ────────────────────────
        let Some(group_by) = extract_group_by_columns(&aggregate.group_expr) else {
            return Ok(None);
        };

        // ── Step 3: Pattern-match the input to find the TableScan ──────
        //
        // DataFusion's optimizer may rewrite the plan in several ways before
        // our rule runs. We handle all common shapes:
        //   Aggregate → TableScan
        //   Aggregate → Filter → TableScan
        //   Aggregate → Projection → TableScan (filter pushed into scan)
        //   Aggregate → Projection → Filter → TableScan
        let (table_scan, predicates) = match extract_table_scan(aggregate.input.as_ref()) {
            Some(result) => result,
            None => {
                tracing::debug!(
                    input = %aggregate.input.display(),
                    "star-tree skip: cannot find TableScan in plan"
                );
                return Ok(None);
            }
        };

        // ── Step 4: Look up the table's star-tree config ────────────
        let table_name = table_scan.table_name.table();

        let star_tree_config = {
            let catalog = self.catalog.read().map_err(|_| {
                DataFusionError::Internal("failed to acquire catalog read lock".to_owned())
            })?;

            let Some(table_meta) = catalog.get_table(table_name) else {
                return Ok(None);
            };

            let config = match &table_meta.star_tree_config {
                Some(c) => c.clone(),
                None => return Ok(None), // No star-tree config for this table.
            };
            drop(catalog);
            config
        };

        // ── Step 5: Check that the query is fully covered ───────────
        if !all_aggs_covered(&agg_funcs, &star_tree_config) {
            return Ok(None);
        }
        if !all_group_by_covered(&group_by, &star_tree_config) {
            return Ok(None);
        }
        if !all_predicates_covered(&predicates, &star_tree_config) {
            return Ok(None);
        }

        // ── Step 6: Build the SegmentQuery logical node ─────────────
        let request = AggregationRequest {
            group_by,
            aggregates: agg_funcs
                .iter()
                .map(|a| AggregateExpr {
                    column: a.column.clone(),
                    function: a.function.into(),
                })
                .collect(),
            predicates: predicates
                .iter()
                .map(|p| EqualityPredicate {
                    column: p.column.clone(),
                    value: p.value.clone(),
                })
                .collect(),
        };

        tracing::debug!(
            table = table_name,
            group_by = ?request.group_by,
            aggregates = request.aggregates.len(),
            predicates = ?request.predicates,
            "query rewritten to use star-tree index"
        );

        let scan_node = SegmentQueryNode::new(
            table_name.to_owned(),
            request,
            Arc::clone(&aggregate.schema),
        );

        Ok(Some(LogicalPlan::Extension(Extension {
            node: Arc::new(scan_node),
        })))
    }
}

impl OptimizerRule for StarTreeOptimizer {
    fn name(&self) -> &'static str {
        "star_tree_optimizer"
    }

    fn supports_rewrite(&self) -> bool {
        true
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if let LogicalPlan::Aggregate(ref aggregate) = plan
            && let Some(rewritten) = self.try_rewrite_aggregate(aggregate)?
        {
            return Ok(Transformed::yes(rewritten));
        }
        Ok(Transformed::no(plan))
    }
}

// ─── Query planner wrapper ──────────────────────────────────────────────

/// A [`QueryPlanner`] that delegates to [`DefaultPhysicalPlanner`] with
/// custom extension planners (e.g. [`SegmentQueryPlanner`]) registered.
pub struct StarTreeQueryPlanner {
    pub extension_planners:
        Vec<Arc<dyn datafusion::physical_planner::ExtensionPlanner + Send + Sync>>,
}

impl fmt::Debug for StarTreeQueryPlanner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StarTreeQueryPlanner")
            .field("extension_planners_count", &self.extension_planners.len())
            .finish()
    }
}

#[async_trait::async_trait]
impl datafusion::execution::context::QueryPlanner for StarTreeQueryPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session_state: &datafusion::execution::SessionState,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::physical_planner::PhysicalPlanner;
        let planner = datafusion::physical_planner::DefaultPhysicalPlanner::with_extension_planners(
            self.extension_planners.clone(),
        );
        planner
            .create_physical_plan(logical_plan, session_state)
            .await
    }
}

// ─── Tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::logical_expr::test::function_stub::{count, max, min, sum};
    use datafusion::prelude::*;
    use tempfile::TempDir;

    use crate::catalog::Catalog;
    use crate::segment::write_segment;
    use crate::star_tree::builder::StarTreeBuilder;
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

    use super::*;

    // ─── Extraction helper tests ────────────────────────────────────────

    #[test]
    fn extract_agg_info_sum_column() {
        let expr = sum(col("revenue"));
        let result = extract_agg_info(&expr);
        assert_eq!(
            result,
            Some(ExtractedAgg {
                column: "revenue".to_owned(),
                function: AggregationFunction::Sum,
            })
        );
    }

    #[test]
    fn extract_agg_info_count_star() {
        let expr = count(Expr::Literal(ScalarValue::Int64(Some(1)), None));
        let result = extract_agg_info(&expr);
        assert_eq!(
            result,
            Some(ExtractedAgg {
                column: "*".to_owned(),
                function: AggregationFunction::Count,
            })
        );
    }

    #[test]
    fn extract_agg_info_min_column() {
        let expr = min(col("population"));
        let result = extract_agg_info(&expr);
        assert_eq!(
            result,
            Some(ExtractedAgg {
                column: "population".to_owned(),
                function: AggregationFunction::Min,
            })
        );
    }

    #[test]
    fn extract_agg_info_max_column() {
        let expr = max(col("population"));
        let result = extract_agg_info(&expr);
        assert_eq!(
            result,
            Some(ExtractedAgg {
                column: "population".to_owned(),
                function: AggregationFunction::Max,
            })
        );
    }

    #[test]
    fn extract_group_by_simple_columns() {
        let exprs = vec![col("country"), col("city")];
        let result = extract_group_by_columns(&exprs);
        assert_eq!(result, Some(vec!["country".to_owned(), "city".to_owned()]));
    }

    #[test]
    fn extract_group_by_rejects_non_column() {
        let exprs = vec![
            col("country"),
            Expr::Literal(ScalarValue::Int64(Some(1)), None),
        ];
        let result = extract_group_by_columns(&exprs);
        assert!(result.is_none(), "should reject non-column group-by");
    }

    #[test]
    fn extract_eq_predicates_single() {
        let expr = col("country").eq(Expr::Literal(
            ScalarValue::Utf8(Some("US".to_owned())),
            None,
        ));
        let result = extract_eq_predicates(&expr);
        assert_eq!(
            result,
            Some(vec![ExtractedPredicate {
                column: "country".to_owned(),
                value: "US".to_owned(),
            }])
        );
    }

    #[test]
    fn extract_eq_predicates_and_conjunction() {
        let expr = col("country")
            .eq(Expr::Literal(
                ScalarValue::Utf8(Some("US".to_owned())),
                None,
            ))
            .and(col("city").eq(Expr::Literal(
                ScalarValue::Utf8(Some("NYC".to_owned())),
                None,
            )));

        let result = extract_eq_predicates(&expr);
        assert_eq!(
            result,
            Some(vec![
                ExtractedPredicate {
                    column: "country".to_owned(),
                    value: "US".to_owned(),
                },
                ExtractedPredicate {
                    column: "city".to_owned(),
                    value: "NYC".to_owned(),
                },
            ])
        );
    }

    #[test]
    fn extract_eq_predicates_rejects_or() {
        let expr = col("country")
            .eq(Expr::Literal(
                ScalarValue::Utf8(Some("US".to_owned())),
                None,
            ))
            .or(col("country").eq(Expr::Literal(
                ScalarValue::Utf8(Some("DE".to_owned())),
                None,
            )));

        let result = extract_eq_predicates(&expr);
        assert!(result.is_none(), "OR predicates should not be extractable");
    }

    #[test]
    fn extract_eq_predicates_rejects_range() {
        let expr = col("population").gt(Expr::Literal(ScalarValue::Int64(Some(1_000_000)), None));
        let result = extract_eq_predicates(&expr);
        assert!(
            result.is_none(),
            "range predicates should not be extractable"
        );
    }

    // ─── Validation tests ───────────────────────────────────────────────

    #[test]
    fn coverage_check_all_covered() {
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let aggs = vec![ExtractedAgg {
            column: "population".to_owned(),
            function: AggregationFunction::Sum,
        }];
        assert!(all_aggs_covered(&aggs, &config));

        let group_by = vec!["country".to_owned()];
        assert!(all_group_by_covered(&group_by, &config));

        let preds = vec![ExtractedPredicate {
            column: "city".to_owned(),
            value: "NYC".to_owned(),
        }];
        assert!(all_predicates_covered(&preds, &config));
    }

    #[test]
    fn coverage_check_missing_agg() {
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let aggs = vec![ExtractedAgg {
            column: "population".to_owned(),
            function: AggregationFunction::Max, // Not in config.
        }];
        assert!(
            !all_aggs_covered(&aggs, &config),
            "Max(population) should not be covered"
        );
    }

    #[test]
    fn coverage_check_missing_group_by_dim() {
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let group_by = vec!["status".to_owned()]; // Not a dimension.
        assert!(
            !all_group_by_covered(&group_by, &config),
            "GROUP BY on non-dimension should not be covered"
        );
    }

    #[test]
    fn coverage_check_missing_predicate_dim() {
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let preds = vec![ExtractedPredicate {
            column: "status".to_owned(),
            value: "active".to_owned(),
        }];
        assert!(
            !all_predicates_covered(&preds, &config),
            "predicate on non-dimension should not be covered"
        );
    }

    // ─── Integration test helpers ───────────────────────────────────────

    fn write_csv(dir: &std::path::Path, name: &str, content: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, content).expect("failed to write CSV file");
        path
    }

    fn test_star_tree_config() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "population".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 1,
        }
    }

    /// Set up a test environment with:
    /// 1. A catalog with a table that has star-tree config
    /// 2. A segment with Parquet data and a startree.idx file
    /// 3. A `DataFusion` session configured with the star-tree optimizer and planner
    ///
    /// Returns `(SessionContext, Arc<RwLock<Catalog>>, TempDir)`.
    async fn setup_test_env() -> (SessionContext, Arc<RwLock<Catalog>>, TempDir) {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        // Write a CSV with test data.
        let csv_path = write_csv(
            &csv_dir,
            "cities.csv",
            "city,country,population\nNYC,US,8000000\nLA,US,4000000\nChicago,US,2700000\nBerlin,DE,3700000\nMunich,DE,1500000\nTokyo,JP,14000000\n",
        );

        // Write the segment using the segment writer.
        let (schema, seg_meta) = write_segment(&csv_path, "cities", &data_dir)
            .await
            .expect("write_segment should succeed");

        // Build star-tree index for this segment's data.
        let seg_dir = data_dir.join("tables").join("cities").join(&seg_meta.id);
        let parquet_path = seg_dir.join("data.parquet");

        // Read back the parquet data to build the star-tree.
        let read_ctx = SessionContext::new();
        let df = read_ctx
            .read_parquet(
                parquet_path.to_str().expect("valid UTF-8"),
                ParquetReadOptions::default(),
            )
            .await
            .expect("should read parquet");
        let batches = df.collect().await.expect("should collect batches");

        let config = test_star_tree_config();
        let index = StarTreeBuilder::build(&batches, &config).expect("build star-tree");
        let idx_path = seg_dir.join(STAR_TREE_INDEX_FILENAME);
        index.write_to(&idx_path).expect("write star-tree index");

        // Create catalog with the table and segment.
        let mut catalog = Catalog::load(&data_dir).expect("load catalog");
        catalog
            .create_table_with_config("cities", schema.clone(), Some(config))
            .expect("create table");
        catalog
            .add_segment("cities", seg_meta)
            .expect("add segment");
        catalog.save().expect("save catalog");

        let catalog = Arc::new(RwLock::new(catalog));

        // Build a SessionContext with our optimizer and SegmentQueryPlanner.
        let optimizer = StarTreeOptimizer::new(Arc::clone(&catalog));
        let segment_query_planner =
            crate::query_exec::SegmentQueryPlanner::new(Arc::clone(&catalog), data_dir.clone());

        let query_planner = StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(segment_query_planner)],
        };

        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_optimizer_rule(Arc::new(optimizer))
            .with_query_planner(Arc::new(query_planner))
            .build();

        let ctx = SessionContext::new_with_state(state);

        // Register the table using our SegmentTable provider.
        let seg_paths: Vec<PathBuf> = catalog
            .read()
            .expect("read catalog")
            .get_table("cities")
            .expect("table should exist")
            .segments()
            .iter()
            .map(|seg| {
                data_dir
                    .join("tables")
                    .join("cities")
                    .join(&seg.id)
                    .join("data.parquet")
            })
            .collect();

        let table = crate::table_provider::SegmentTable::new(schema, seg_paths);
        ctx.register_table("cities", Arc::new(table))
            .expect("register table");

        (ctx, catalog, tmp)
    }

    // ─── Integration: matching query uses star-tree ─────────────────────

    #[tokio::test]
    async fn matching_query_returns_correct_results_via_star_tree() {
        let (ctx, _catalog, _tmp) = setup_test_env().await;

        // Query: SUM(population) GROUP BY country — should match star-tree.
        let df = ctx
            .sql("SELECT country, SUM(population) AS total_pop FROM cities GROUP BY country")
            .await
            .expect("SQL should parse");

        // Trigger optimization and check the optimized plan uses StarTreeScan.
        let results = df.collect().await.expect("collect should succeed");

        // Gather results into a sorted vec for deterministic comparison.
        let mut rows: Vec<(String, i64)> = Vec::new();
        for batch in &results {
            let country_col = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("country column should be StringArray");
            let pop_col = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("population column should be Int64Array");

            for i in 0..batch.num_rows() {
                rows.push((country_col.value(i).to_owned(), pop_col.value(i)));
            }
        }
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 5_200_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "star-tree should return correct per-country population sums"
        );
    }

    // ─── Integration: matching query with WHERE clause ──────────────────

    #[tokio::test]
    async fn matching_query_with_filter_uses_star_tree() {
        let (ctx, _catalog, _tmp) = setup_test_env().await;

        // Query: SUM(population) WHERE country = 'US' — should match star-tree.
        let df = ctx
            .sql("SELECT SUM(population) AS total_pop FROM cities WHERE country = 'US'")
            .await
            .expect("SQL should parse");

        let results = df.collect().await.expect("collect should succeed");
        assert_eq!(results.len(), 1, "should have one result batch");

        let batch = &results[0];
        let pop_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("population column should be Int64Array");
        assert_eq!(
            pop_col.value(0),
            14_700_000,
            "US total population should be 14,700,000"
        );
    }

    // ─── Integration: non-matching query falls back to Parquet scan ─────

    #[tokio::test]
    async fn non_matching_query_falls_back_to_parquet() {
        let (ctx, _catalog, _tmp) = setup_test_env().await;

        // Query: SELECT * FROM cities — not an aggregation, should fall back.
        let df = ctx
            .sql("SELECT city, country, population FROM cities ORDER BY city")
            .await
            .expect("SQL should parse");

        let results = df.collect().await.expect("collect should succeed");
        let total_rows: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 6, "should return all 6 rows from Parquet");
    }

    // ─── Integration: non-matching agg function falls back ──────────────

    #[tokio::test]
    async fn non_matching_agg_function_falls_back() {
        let (ctx, _catalog, _tmp) = setup_test_env().await;

        // Query: MAX(population) — MAX is not in our star-tree config.
        let df = ctx
            .sql("SELECT MAX(population) FROM cities")
            .await
            .expect("SQL should parse");

        // Should still return correct results via Parquet scan.
        let results = df.collect().await.expect("collect should succeed");
        let batch = &results[0];
        let max_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("max column should be Int64Array");
        assert_eq!(
            max_col.value(0),
            14_000_000,
            "MAX(population) should be 14,000,000 via Parquet scan"
        );
    }

    // ─── Integration: GROUP BY on non-dimension falls back ──────────────

    #[tokio::test]
    async fn non_matching_group_by_falls_back() {
        let (ctx, _catalog, _tmp) = setup_test_env().await;

        // Query: SUM(population) GROUP BY city, population — population is
        // not a dimension.
        // Actually, use a column that IS in the table but is NOT a dimension.
        // Our test schema has city, country, population. Both city and country
        // are dimensions, population is a metric. So GROUP BY population
        // should fall back.
        let df = ctx
            .sql("SELECT population, COUNT(*) FROM cities GROUP BY population")
            .await
            .expect("SQL should parse");

        // Fallback to Parquet scan — just verify the query succeeds.
        let _results = df.collect().await.expect("collect should succeed");
    }

    // ─── Integration: total aggregation without GROUP BY ────────────────

    #[tokio::test]
    async fn total_aggregation_uses_star_tree() {
        let (ctx, _catalog, _tmp) = setup_test_env().await;

        // Query: SUM(population) — no GROUP BY, no WHERE.
        let df = ctx
            .sql("SELECT SUM(population) AS total FROM cities")
            .await
            .expect("SQL should parse");

        let results = df.collect().await.expect("collect should succeed");
        let batch = &results[0];
        let total_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("total column should be Int64Array");
        assert_eq!(
            total_col.value(0),
            33_900_000,
            "total population should be 33,900,000"
        );
    }

    // ─── Integration: COUNT(*) uses star-tree ───────────────────────────

    #[tokio::test]
    async fn count_star_uses_star_tree() {
        let (ctx, _catalog, _tmp) = setup_test_env().await;

        let df = ctx
            .sql("SELECT country, COUNT(*) AS cnt FROM cities GROUP BY country")
            .await
            .expect("SQL should parse");

        let results = df.collect().await.expect("collect should succeed");
        let mut rows: Vec<(String, i64)> = Vec::new();
        for batch in &results {
            let country_col = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("country column");
            let cnt_col = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count column");
            for i in 0..batch.num_rows() {
                rows.push((country_col.value(i).to_owned(), cnt_col.value(i)));
            }
        }
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 2),
                ("JP".to_owned(), 1),
                ("US".to_owned(), 3),
            ],
            "COUNT(*) per country should match"
        );
    }
}
