use std::collections::HashSet;
use std::path::PathBuf;

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::functions_aggregate::expr_fn::{count, max, min, sum};
use datafusion::prelude::*;

use crate::segment_query::{AggFunction, AggregateExpr, AggregationRequest, Segment};
use crate::star_tree::builder::StarTreeIndex;
use crate::star_tree::config::{AggregationFunction, StarTreeConfig};
use crate::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;
use crate::star_tree::query::{DimensionPredicate, StarTreeQuerier};

// ─── ParquetSegment ─────────────────────────────────────────────────────

/// A queryable segment backed by a Parquet file on disk, with an optional
/// star-tree pre-aggregation index.
///
/// When the star-tree index exists and covers the query, the segment answers
/// from pre-computed aggregations. Otherwise, it falls back to scanning the
/// raw Parquet data via `DataFusion`.
#[derive(Debug)]
pub(crate) struct ParquetSegment {
    segment_dir: PathBuf,
    schema: SchemaRef,
    star_tree_config: Option<StarTreeConfig>,
}

impl ParquetSegment {
    /// Create a new `ParquetSegment` wrapping the given segment directory.
    ///
    /// The directory is expected to contain `data.parquet` and optionally
    /// `startree.idx`.
    #[must_use]
    pub(crate) const fn new(
        segment_dir: PathBuf,
        schema: SchemaRef,
        star_tree_config: Option<StarTreeConfig>,
    ) -> Self {
        Self {
            segment_dir,
            schema,
            star_tree_config,
        }
    }

    /// Query via the star-tree pre-aggregation index.
    fn query_star_tree(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        let idx_path = self.segment_dir.join(STAR_TREE_INDEX_FILENAME);
        let index = StarTreeIndex::read_from(&idx_path).with_context(|| {
            format!("failed to read star-tree index from {}", idx_path.display())
        })?;

        let querier = StarTreeQuerier::new(&index);

        let predicates: Vec<DimensionPredicate> = request
            .predicates
            .iter()
            .map(|p| DimensionPredicate {
                dimension: p.column.clone(),
                value: p.value.clone(),
            })
            .collect();

        let agg_funcs: Vec<(String, AggregationFunction)> = request
            .aggregates
            .iter()
            .map(|a| (a.column.clone(), a.function.into()))
            .collect();

        querier
            .query(&predicates, &request.group_by, &agg_funcs)
            .context("star-tree query failed")
    }

    /// Query by scanning the raw Parquet data via `DataFusion`.
    ///
    /// `DataFusion`'s `read_parquet` and `collect` are async, so we bridge to
    /// sync using `block_in_place` + `block_on`. `block_in_place` moves the
    /// blocking call off the tokio worker so `block_on` is safe even when
    /// called from inside the tokio runtime.
    fn query_via_scan(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        let handle = tokio::runtime::Handle::try_current()
            .context("query_via_scan requires an active tokio runtime")?;
        tokio::task::block_in_place(|| handle.block_on(self.query_via_scan_async(request)))
    }

    /// Async implementation of the Parquet scan query.
    async fn query_via_scan_async(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        let parquet_path = self.segment_dir.join("data.parquet");
        let parquet_str = parquet_path
            .to_str()
            .context("segment parquet path is not valid UTF-8")?;

        let ctx = SessionContext::new();
        let mut df = ctx
            .read_parquet(parquet_str, ParquetReadOptions::default())
            .await
            .with_context(|| format!("failed to read Parquet file: {}", parquet_path.display()))?;

        // Apply equality predicates as filters.
        for predicate in &request.predicates {
            df = df
                .filter(col(&predicate.column).eq(lit(&predicate.value)))
                .with_context(|| {
                    format!(
                        "failed to apply filter: {} = '{}'",
                        predicate.column, predicate.value
                    )
                })?;
        }

        // Build GROUP BY expressions.
        let group_exprs: Vec<Expr> = request.group_by.iter().map(col).collect();

        // Build aggregate expressions.
        let agg_exprs: Vec<Expr> = request
            .aggregates
            .iter()
            .map(build_datafusion_agg_expr)
            .collect();

        let df = df
            .aggregate(group_exprs, agg_exprs)
            .context("failed to run DataFrame aggregate")?;

        let batches = df
            .collect()
            .await
            .context("failed to collect aggregation results")?;

        // Concatenate all result batches into a single RecordBatch.
        if batches.is_empty() {
            // Return an empty batch with the expected schema.
            let schema = build_result_schema(request, &self.schema)?;
            return Ok(RecordBatch::new_empty(schema));
        }

        if batches.len() == 1 {
            return batches
                .into_iter()
                .next()
                .context("internal error: batch count was 1 but iterator was empty");
        }

        let result_schema = batches[0].schema();
        datafusion::arrow::compute::concat_batches(&result_schema, &batches)
            .context("failed to concatenate result batches")
    }
}

/// Build a `DataFusion` aggregate expression from our `AggregateExpr`.
fn build_datafusion_agg_expr(agg: &AggregateExpr) -> Expr {
    match agg.function {
        AggFunction::Sum => sum(col(&agg.column)),
        AggFunction::Count => {
            if agg.column == "*" {
                count(lit(1))
            } else {
                count(col(&agg.column))
            }
        }
        AggFunction::Min => min(col(&agg.column)),
        AggFunction::Max => max(col(&agg.column)),
    }
}

/// Build the expected result schema for an empty result set.
///
/// This is only used when `DataFusion` returns zero batches so we can
/// return a properly typed empty `RecordBatch`.
fn build_result_schema(
    request: &AggregationRequest,
    table_schema: &SchemaRef,
) -> Result<SchemaRef> {
    use datafusion::arrow::datatypes::{DataType, Field};

    let mut fields: Vec<Field> =
        Vec::with_capacity(request.group_by.len() + request.aggregates.len());

    for gb_col in &request.group_by {
        let source_field = table_schema
            .field_with_name(gb_col)
            .with_context(|| format!("group-by column '{gb_col}' not found in schema"))?;
        fields.push(source_field.clone());
    }

    for agg in &request.aggregates {
        let (name, data_type) = match agg.function {
            AggFunction::Count => {
                let name = if agg.column == "*" {
                    "count(Int64(1))".to_owned()
                } else {
                    format!("count({})", agg.column)
                };
                (name, DataType::Int64)
            }
            AggFunction::Sum => {
                let source_type = if agg.column == "*" {
                    DataType::Int64
                } else {
                    table_schema
                        .field_with_name(&agg.column)
                        .with_context(|| {
                            format!("metric column '{}' not found in schema", agg.column)
                        })?
                        .data_type()
                        .clone()
                };
                let name = format!("sum({})", agg.column);
                (name, source_type)
            }
            AggFunction::Min => {
                let source_type = table_schema
                    .field_with_name(&agg.column)
                    .with_context(|| format!("metric column '{}' not found in schema", agg.column))?
                    .data_type()
                    .clone();
                let name = format!("min({})", agg.column);
                (name, source_type)
            }
            AggFunction::Max => {
                let source_type = table_schema
                    .field_with_name(&agg.column)
                    .with_context(|| format!("metric column '{}' not found in schema", agg.column))?
                    .data_type()
                    .clone();
                let name = format!("max({})", agg.column);
                (name, source_type)
            }
        };
        fields.push(Field::new(name, data_type, true));
    }

    Ok(std::sync::Arc::new(
        datafusion::arrow::datatypes::Schema::new(fields),
    ))
}

// ─── Coverage checking ──────────────────────────────────────────────────

/// Check whether all aggregations in the request are covered by the config.
fn all_aggs_covered(request: &AggregationRequest, config: &StarTreeConfig) -> bool {
    let configured: HashSet<(&str, AggregationFunction)> = config
        .metric_aggregations
        .iter()
        .flat_map(|ma| ma.functions.iter().map(move |f| (ma.column.as_str(), *f)))
        .collect();

    request.aggregates.iter().all(|agg| {
        let func: AggregationFunction = agg.function.into();
        configured.contains(&(agg.column.as_str(), func))
    })
}

/// Check whether all GROUP BY columns are among the star-tree dimensions.
fn all_group_by_covered(request: &AggregationRequest, config: &StarTreeConfig) -> bool {
    let dims: HashSet<&str> = config
        .dimensions_split_order
        .iter()
        .map(String::as_str)
        .collect();
    request
        .group_by
        .iter()
        .all(|col| dims.contains(col.as_str()))
}

/// Check whether all predicate columns are among the star-tree dimensions.
fn all_predicates_covered(request: &AggregationRequest, config: &StarTreeConfig) -> bool {
    let dims: HashSet<&str> = config
        .dimensions_split_order
        .iter()
        .map(String::as_str)
        .collect();
    request
        .predicates
        .iter()
        .all(|p| dims.contains(p.column.as_str()))
}

// ─── Segment trait implementation ───────────────────────────────────────

impl Segment for ParquetSegment {
    fn can_use_index(&self, request: &AggregationRequest) -> bool {
        // Must have a star-tree config.
        let Some(config) = &self.star_tree_config else {
            return false;
        };

        // The index file must exist on disk.
        let idx_path = self.segment_dir.join(STAR_TREE_INDEX_FILENAME);
        if !idx_path.exists() {
            return false;
        }

        // All aggregates, group-by columns, and predicates must be covered.
        all_aggs_covered(request, config)
            && all_group_by_covered(request, config)
            && all_predicates_covered(request, config)
    }

    fn query(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        if self.can_use_index(request) {
            self.query_star_tree(request)
        } else {
            self.query_via_scan(request)
        }
    }
}

// ─── Tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Array, AsArray, Int64Array};
    use datafusion::arrow::datatypes::DataType;
    use tempfile::TempDir;

    use super::*;
    use crate::segment::build_star_tree_for_segment;
    use crate::segment::write_segment;
    use crate::segment_query::EqualityPredicate;
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

    // ─── Test helpers ───────────────────────────────────────────────────

    /// Extract string values from an Arrow array that may be Utf8 or Utf8View.
    ///
    /// DataFusion v53 returns `Utf8View` (StringViewArray) for string columns
    /// when reading Parquet, while the star-tree path returns `Utf8` (StringArray).
    /// This helper normalizes both to `Vec<String>` for test comparisons.
    fn extract_string_values(array: &dyn Array) -> Vec<String> {
        match array.data_type() {
            DataType::Utf8 => {
                let arr = array.as_string::<i32>();
                (0..arr.len()).map(|i| arr.value(i).to_owned()).collect()
            }
            DataType::Utf8View => {
                let arr = array.as_string_view();
                (0..arr.len()).map(|i| arr.value(i).to_owned()).collect()
            }
            other => panic!("expected Utf8 or Utf8View string column, got {other}"),
        }
    }

    /// Extract i64 values from an Arrow array.
    fn extract_i64_values(array: &dyn Array) -> Vec<i64> {
        let arr = array
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("expected Int64Array");
        (0..arr.len()).map(|i| arr.value(i)).collect()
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

    fn write_test_csv(dir: &std::path::Path) -> PathBuf {
        let csv_path = dir.join("cities.csv");
        std::fs::write(
            &csv_path,
            "city,country,population\n\
             NYC,US,8000000\n\
             LA,US,4000000\n\
             Chicago,US,2700000\n\
             Berlin,DE,3700000\n\
             Munich,DE,1500000\n\
             Tokyo,JP,14000000\n",
        )
        .expect("write CSV");
        csv_path
    }

    /// Set up a segment with a Parquet file and optionally a star-tree index.
    /// Returns (segment_dir, schema).
    async fn setup_segment(
        with_star_tree: bool,
    ) -> (TempDir, PathBuf, SchemaRef, Option<StarTreeConfig>) {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = write_test_csv(&csv_dir);

        let (schema, seg_meta) = write_segment(&csv_path, "cities", &data_dir)
            .await
            .expect("write_segment should succeed");

        let segment_dir = data_dir.join("tables").join("cities").join(&seg_meta.id);

        let config = if with_star_tree {
            let config = test_star_tree_config();
            build_star_tree_for_segment(&segment_dir, &config)
                .await
                .expect("build star-tree should succeed");
            Some(config)
        } else {
            None
        };

        (tmp, segment_dir, schema, config)
    }

    // ─── can_use_index tests ────────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_true_when_index_exists_and_covers_request() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        assert!(
            segment.can_use_index(&request),
            "should return true when index exists and covers the request"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_without_config() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(true).await;
        // Create segment without star-tree config.
        let segment = ParquetSegment::new(segment_dir, schema, None);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        assert!(
            !segment.can_use_index(&request),
            "should return false when no star-tree config"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_without_index_file() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        // Has config but no actual index file.
        let config = Some(test_star_tree_config());
        let segment = ParquetSegment::new(segment_dir, schema, config);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        assert!(
            !segment.can_use_index(&request),
            "should return false when index file does not exist"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_for_uncovered_agg() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Max, // Not in our config.
            }],
            predicates: vec![],
        };

        assert!(
            !segment.can_use_index(&request),
            "should return false when aggregate function is not covered"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_for_uncovered_group_by() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config);

        let request = AggregationRequest {
            group_by: vec!["population".to_owned()], // Not a dimension.
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        assert!(
            !segment.can_use_index(&request),
            "should return false when group-by column is not a dimension"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_for_uncovered_predicate() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config);

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![EqualityPredicate {
                column: "population".to_owned(), // Not a dimension.
                value: "8000000".to_owned(),
            }],
        };

        assert!(
            !segment.can_use_index(&request),
            "should return false when predicate column is not a dimension"
        );
    }

    // ─── Star-tree query path tests ─────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_via_star_tree_returns_correct_group_by_country() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        let result = segment.query(&request).expect("query should succeed");

        assert!(
            segment.can_use_index(&request),
            "this query should use the star-tree index"
        );

        // Should return 3 rows (DE, JP, US).
        assert_eq!(
            result.num_rows(),
            3,
            "GROUP BY country should return 3 rows"
        );
        assert_eq!(
            result.num_columns(),
            2,
            "should have 2 columns (country, population_SUM)"
        );

        let countries = extract_string_values(result.column(0).as_ref());
        let pops = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(pops).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 5_200_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "per-country population sums should be correct via star-tree"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_via_star_tree_with_predicate() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config);

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![EqualityPredicate {
                column: "country".to_owned(),
                value: "US".to_owned(),
            }],
        };

        let result = segment.query(&request).expect("query should succeed");

        assert_eq!(result.num_rows(), 1, "should return a single row");
        let pops = extract_i64_values(result.column(0).as_ref());
        assert_eq!(
            pops[0], 14_700_000,
            "US total population should be 14,700,000"
        );
    }

    // ─── Parquet scan fallback tests ────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_via_scan_returns_correct_group_by_country() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        // No star-tree config — forces scan path.
        let segment = ParquetSegment::new(segment_dir, schema, None);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        assert!(
            !segment.can_use_index(&request),
            "this query should NOT use the star-tree index"
        );

        let result = segment.query(&request).expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            3,
            "GROUP BY country should return 3 rows via scan"
        );

        let countries = extract_string_values(result.column(0).as_ref());
        let pops = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(pops).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 5_200_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "per-country population sums should be correct via Parquet scan"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_via_scan_with_predicate() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        let segment = ParquetSegment::new(segment_dir, schema, None);

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![EqualityPredicate {
                column: "country".to_owned(),
                value: "US".to_owned(),
            }],
        };

        let result = segment.query(&request).expect("query should succeed");

        assert_eq!(result.num_rows(), 1, "should return a single row");
        let pops = extract_i64_values(result.column(0).as_ref());
        assert_eq!(
            pops[0], 14_700_000,
            "US total population should be 14,700,000 via scan"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_via_scan_count_star() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        let segment = ParquetSegment::new(segment_dir, schema, None);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
        };

        let result = segment.query(&request).expect("query should succeed");

        assert_eq!(result.num_rows(), 3, "should return 3 rows");

        let countries = extract_string_values(result.column(0).as_ref());
        let counts = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(counts).collect();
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

    // ─── Both paths return same values ──────────────────────────────────

    /// Extract sorted `(String, i64)` rows from a batch with a string column
    /// at index 0 and an i64 column at index 1. Handles both Utf8 and Utf8View.
    fn extract_sorted_string_i64(batch: &RecordBatch) -> Vec<(String, i64)> {
        let strings = extract_string_values(batch.column(0).as_ref());
        let values = extract_i64_values(batch.column(1).as_ref());
        let mut rows: Vec<(String, i64)> = strings.into_iter().zip(values).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_and_scan_return_same_results() {
        // Set up segment WITH star-tree index.
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        let star_tree_segment =
            ParquetSegment::new(segment_dir.clone(), Arc::clone(&schema), config);
        let scan_segment = ParquetSegment::new(segment_dir, schema, None);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
        };

        assert!(
            star_tree_segment.can_use_index(&request),
            "star-tree segment should use index"
        );
        assert!(
            !scan_segment.can_use_index(&request),
            "scan segment should not use index"
        );

        let star_tree_result = star_tree_segment
            .query(&request)
            .expect("star-tree query should succeed");
        let scan_result = scan_segment
            .query(&request)
            .expect("scan query should succeed");

        // Both should return the same number of rows.
        assert_eq!(
            star_tree_result.num_rows(),
            scan_result.num_rows(),
            "both paths should return the same number of rows"
        );

        // Both should return the same number of columns.
        assert_eq!(
            star_tree_result.num_columns(),
            scan_result.num_columns(),
            "both paths should return the same number of columns"
        );

        let star_tree_rows = extract_sorted_string_i64(&star_tree_result);
        let scan_rows = extract_sorted_string_i64(&scan_result);

        assert_eq!(
            star_tree_rows, scan_rows,
            "star-tree and scan paths should return identical data"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_and_scan_return_same_results_with_predicate() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        let star_tree_segment =
            ParquetSegment::new(segment_dir.clone(), Arc::clone(&schema), config);
        let scan_segment = ParquetSegment::new(segment_dir, schema, None);

        let request = AggregationRequest {
            group_by: vec!["city".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![EqualityPredicate {
                column: "country".to_owned(),
                value: "US".to_owned(),
            }],
        };

        let star_tree_result = star_tree_segment
            .query(&request)
            .expect("star-tree query should succeed");
        let scan_result = scan_segment
            .query(&request)
            .expect("scan query should succeed");

        assert_eq!(
            star_tree_result.num_rows(),
            scan_result.num_rows(),
            "both paths should return same row count"
        );

        let star_tree_rows = extract_sorted_string_i64(&star_tree_result);
        let scan_rows = extract_sorted_string_i64(&scan_result);

        assert_eq!(
            star_tree_rows, scan_rows,
            "star-tree and scan should return identical filtered results"
        );
    }

    // ─── Total aggregation (no group-by) same results ───────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_and_scan_return_same_total() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        let star_tree_segment =
            ParquetSegment::new(segment_dir.clone(), Arc::clone(&schema), config);
        let scan_segment = ParquetSegment::new(segment_dir, schema, None);

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![
                AggregateExpr {
                    column: "population".to_owned(),
                    function: AggFunction::Sum,
                },
                AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                },
            ],
            predicates: vec![],
        };

        let star_result = star_tree_segment
            .query(&request)
            .expect("star-tree total query should succeed");
        let scan_result = scan_segment
            .query(&request)
            .expect("scan total query should succeed");

        assert_eq!(star_result.num_rows(), 1, "star-tree should return 1 row");
        assert_eq!(scan_result.num_rows(), 1, "scan should return 1 row");

        // Compare population sum.
        let star_pop = extract_i64_values(star_result.column(0).as_ref());
        let scan_pop = extract_i64_values(scan_result.column(0).as_ref());

        assert_eq!(
            star_pop[0], scan_pop[0],
            "total population sum should match between star-tree and scan"
        );
        assert_eq!(
            star_pop[0], 33_900_000,
            "total population should be 33,900,000"
        );

        // Compare count.
        let star_count = extract_i64_values(star_result.column(1).as_ref());
        let scan_count = extract_i64_values(scan_result.column(1).as_ref());

        assert_eq!(
            star_count[0], scan_count[0],
            "total count should match between star-tree and scan"
        );
        assert_eq!(star_count[0], 6, "total count should be 6");
    }
}
