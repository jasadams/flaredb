use std::sync::Arc;

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;

use super::builder::StarTreeIndex;
use super::config::AggregationFunction;
use super::dictionary::STAR_VALUE;

// ─── Public types ────────────────────────────────────────────────────────

/// An equality predicate on a dimension: `dimension = value`.
///
/// The `value` field is the raw string value (not dictionary-encoded).
/// The querier will encode it using the dimension's dictionary at query time.
#[derive(Debug, Clone)]
pub struct DimensionPredicate {
    pub dimension: String,
    pub value: String,
}

/// Queries a deserialized [`StarTreeIndex`] using tree traversal to return
/// pre-computed aggregation results.
///
/// The querier walks the star-tree matching predicates against dimension
/// values, follows star nodes for non-filtered non-grouped dimensions,
/// and collects `aggregated_doc_id`s from terminal nodes. It then indexes
/// into the aggregated `RecordBatch` to extract pre-computed values and
/// decodes dimension dictionaries back to string values in the output.
pub struct StarTreeQuerier<'a> {
    index: &'a StarTreeIndex,
}

impl<'a> StarTreeQuerier<'a> {
    /// Create a new querier wrapping the given star-tree index.
    pub const fn new(index: &'a StarTreeIndex) -> Self {
        Self { index }
    }

    /// Execute a query against the star-tree index.
    ///
    /// # Arguments
    ///
    /// - `predicates`: Equality filters on dimension columns (WHERE clauses).
    /// - `group_by`: Dimension columns to group results by.
    /// - `agg_funcs`: `(column_name, function)` pairs specifying which
    ///   pre-computed metrics to extract. Each pair must match an entry in
    ///   the index's `metric_specs`.
    ///
    /// # Returns
    ///
    /// A `RecordBatch` with:
    /// - One `Utf8` column per `group_by` dimension (decoded from dictionary)
    /// - One metric column per `agg_funcs` entry (Int64 or Float64)
    /// - If no `group_by`: a single row with just the metric columns
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - A predicate references a dimension not in the index
    /// - A predicate value is not found in the dimension's dictionary
    /// - A `group_by` dimension is not in the index
    /// - A requested `(column, function)` pair is not in the index's `metric_specs`
    pub fn query(
        &self,
        predicates: &[DimensionPredicate],
        group_by: &[String],
        agg_funcs: &[(String, AggregationFunction)],
    ) -> Result<RecordBatch> {
        let num_dimensions = self.index.dictionaries.len();

        // ── Validate and resolve predicates ──────────────────────────
        let resolved_predicates = self.resolve_predicates(predicates, num_dimensions)?;

        // ── Validate group-by dimensions ─────────────────────────────
        let resolved_group_by = self.resolve_group_by(group_by, num_dimensions)?;

        // ── Validate and resolve requested metric specs ──────────────
        let resolved_metrics = self.resolve_metrics(agg_funcs)?;

        // ── Walk the tree and collect matching aggregated doc IDs ─────
        let mut collected_docs: Vec<CollectedDoc> = Vec::new();
        self.traverse_node(
            0, // root node index
            0, // starting at dimension level 0
            num_dimensions,
            &resolved_predicates,
            &resolved_group_by,
            &mut Vec::with_capacity(num_dimensions),
            &mut collected_docs,
        );

        // ── Build output RecordBatch ─────────────────────────────────
        self.build_output(&collected_docs, group_by, &resolved_metrics)
    }

    /// Resolve predicate dimension names to dimension indices and
    /// dictionary-encode the filter values.
    fn resolve_predicates(
        &self,
        predicates: &[DimensionPredicate],
        num_dimensions: usize,
    ) -> Result<Vec<ResolvedPredicate>> {
        let mut resolved = Vec::with_capacity(predicates.len());

        for pred in predicates {
            let dim_idx = self.find_dimension_index(&pred.dimension, num_dimensions)?;
            let encoded_value = self.index.dictionaries[dim_idx]
                .encode(&pred.value)
                .with_context(|| {
                    format!(
                        "predicate value '{}' not found in dictionary for dimension '{}'",
                        pred.value, pred.dimension
                    )
                })?;

            resolved.push(ResolvedPredicate {
                dimension_idx: dim_idx,
                encoded_value,
            });
        }

        Ok(resolved)
    }

    /// Resolve group-by dimension names to dimension indices.
    fn resolve_group_by(
        &self,
        group_by: &[String],
        num_dimensions: usize,
    ) -> Result<Vec<usize>> {
        group_by
            .iter()
            .map(|dim_name| self.find_dimension_index(dim_name, num_dimensions))
            .collect()
    }

    /// Resolve requested `(column, function)` pairs to column indices in the
    /// aggregated `RecordBatch`.
    fn resolve_metrics(
        &self,
        agg_funcs: &[(String, AggregationFunction)],
    ) -> Result<Vec<ResolvedMetric>> {
        let num_dimensions = self.index.dictionaries.len();

        agg_funcs
            .iter()
            .map(|(col_name, func)| {
                let metric_offset = self
                    .index
                    .metric_specs
                    .iter()
                    .position(|(spec_col, spec_func)| spec_col == col_name && *spec_func == *func)
                    .with_context(|| {
                        format!(
                            "requested metric ({col_name}, {func:?}) not found in index metric_specs"
                        )
                    })?;

                let col_idx = num_dimensions + metric_offset;
                let data_type = self.index.records.schema().field(col_idx).data_type().clone();

                Ok(ResolvedMetric {
                    col_idx,
                    data_type,
                })
            })
            .collect()
    }

    /// Find the dimension index for a given dimension name.
    fn find_dimension_index(&self, dim_name: &str, num_dimensions: usize) -> Result<usize> {
        (0..num_dimensions)
            .find(|&i| self.index.dictionaries[i].column_name() == dim_name)
            .with_context(|| {
                format!("dimension '{dim_name}' not found in star-tree index")
            })
    }

    /// Recursively traverse the star-tree, collecting `aggregated_doc_id`s
    /// from terminal nodes that match the query predicates and group-by
    /// specification.
    ///
    /// `dim_values_so_far` tracks the encoded dimension values accumulated
    /// along the traversal path, used for building the output GROUP BY columns.
    #[allow(clippy::too_many_arguments)]
    fn traverse_node(
        &self,
        node_idx: usize,
        current_dim_level: usize,
        num_dimensions: usize,
        predicates: &[ResolvedPredicate],
        group_by_dims: &[usize],
        dim_values_so_far: &mut Vec<(usize, i32)>,
        collected: &mut Vec<CollectedDoc>,
    ) {
        let node = &self.index.nodes[node_idx];

        // If this node is a leaf or we have processed all dimensions,
        // collect the aggregated doc ID.
        if node.first_child_id == -1 || current_dim_level >= num_dimensions {
            collected.push(CollectedDoc {
                aggregated_doc_id: node.aggregated_doc_id,
                dim_values: dim_values_so_far.clone(),
            });
            return;
        }

        #[allow(clippy::cast_sign_loss)]
        let first_child = node.first_child_id as usize;
        #[allow(clippy::cast_sign_loss)]
        let last_child = node.last_child_id as usize;

        // Determine the dimension level of the children. Children always
        // represent the dimension at `current_dim_level` (for the root) or
        // the next dimension for deeper nodes. However, we should use the
        // actual dimension_id from the children to know what level they are at.
        // The children's dimension_id tells us which dimension they split on.
        let child_dim_id = self.index.nodes[first_child].dimension_id;
        #[allow(clippy::cast_sign_loss)]
        let child_dim_level = child_dim_id as usize;

        // Check what action to take at this dimension level.
        let predicate_for_dim = predicates
            .iter()
            .find(|p| p.dimension_idx == child_dim_level);
        let is_group_by = group_by_dims.contains(&child_dim_level);

        if let Some(pred) = predicate_for_dim {
            // Filtered dimension: find the child matching the predicate value.
            for idx in first_child..last_child {
                let child = &self.index.nodes[idx];
                if child.dimension_value == pred.encoded_value {
                    if is_group_by {
                        dim_values_so_far.push((child_dim_level, child.dimension_value));
                    }
                    self.traverse_node(
                        idx,
                        child_dim_level + 1,
                        num_dimensions,
                        predicates,
                        group_by_dims,
                        dim_values_so_far,
                        collected,
                    );
                    if is_group_by {
                        dim_values_so_far.pop();
                    }
                    return;
                }
            }
            // No child matched the predicate — no results for this path.
        } else if is_group_by {
            // GROUP BY dimension: follow all non-star children.
            for idx in first_child..last_child {
                let child = &self.index.nodes[idx];
                if child.dimension_value == STAR_VALUE {
                    continue; // Skip star nodes for GROUP BY.
                }
                dim_values_so_far.push((child_dim_level, child.dimension_value));
                self.traverse_node(
                    idx,
                    child_dim_level + 1,
                    num_dimensions,
                    predicates,
                    group_by_dims,
                    dim_values_so_far,
                    collected,
                );
                dim_values_so_far.pop();
            }
        } else {
            // Non-filtered, non-grouped dimension: follow the star node.
            for idx in first_child..last_child {
                let child = &self.index.nodes[idx];
                if child.dimension_value == STAR_VALUE {
                    self.traverse_node(
                        idx,
                        child_dim_level + 1,
                        num_dimensions,
                        predicates,
                        group_by_dims,
                        dim_values_so_far,
                        collected,
                    );
                    return;
                }
            }
            // No star node found — this happens when there was only one distinct
            // value at this dimension level, so no star node was created.
            // In this case, follow the single child (which aggregates the same
            // as what a star node would).
            if last_child - first_child == 1 {
                self.traverse_node(
                    first_child,
                    child_dim_level + 1,
                    num_dimensions,
                    predicates,
                    group_by_dims,
                    dim_values_so_far,
                    collected,
                );
            }
        }
    }

    /// Build the output `RecordBatch` from collected aggregated doc IDs.
    fn build_output(
        &self,
        collected: &[CollectedDoc],
        group_by: &[String],
        resolved_metrics: &[ResolvedMetric],
    ) -> Result<RecordBatch> {
        let num_rows = collected.len();

        let mut fields: Vec<Field> = Vec::with_capacity(group_by.len() + resolved_metrics.len());
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(group_by.len() + resolved_metrics.len());

        // ── Group-by dimension columns (Utf8, decoded from dictionaries) ──
        for (gb_idx, dim_name) in group_by.iter().enumerate() {
            fields.push(Field::new(dim_name, DataType::Utf8, false));

            let dim_idx = self
                .find_dimension_index(dim_name, self.index.dictionaries.len())
                .context("group-by dimension not found during output construction")?;

            let mut string_values: Vec<String> = Vec::with_capacity(num_rows);
            for doc in collected {
                // Find the dimension value for this group-by dimension in the
                // collected doc's dim_values.
                let encoded_value = doc
                    .dim_values
                    .iter()
                    .find(|(d, _)| *d == dim_idx)
                    .map(|(_, v)| *v)
                    .with_context(|| {
                        format!(
                            "group-by dimension '{}' (index {gb_idx}) not found in collected \
                             dimension values for doc with aggregated_doc_id={}",
                            dim_name, doc.aggregated_doc_id
                        )
                    })?;

                let decoded = self.index.dictionaries[dim_idx]
                    .decode(encoded_value)
                    .with_context(|| {
                        format!(
                            "failed to decode dimension value {encoded_value} for dimension '{dim_name}'"
                        )
                    })?;
                string_values.push(decoded.to_owned());
            }

            columns.push(Arc::new(StringArray::from(string_values)));
        }

        // ── Metric columns ───────────────────────────────────────────────
        for (m_idx, rm) in resolved_metrics.iter().enumerate() {
            let source_col = self.index.records.column(rm.col_idx);
            let field_name = self.index.records.schema().field(rm.col_idx).name().clone();
            fields.push(Field::new(&field_name, rm.data_type.clone(), false));

            let array: ArrayRef = match rm.data_type {
                DataType::Int64 => {
                    let src = source_col.as_any().downcast_ref::<Int64Array>().with_context(|| {
                        format!("metric column {m_idx} ('{field_name}') expected Int64")
                    })?;
                    let values: Vec<i64> = collected
                        .iter()
                        .map(|doc| {
                            #[allow(clippy::cast_sign_loss)]
                            let row = doc.aggregated_doc_id as usize;
                            src.value(row)
                        })
                        .collect();
                    Arc::new(Int64Array::from(values))
                }
                DataType::Float64 => {
                    let src = source_col.as_any().downcast_ref::<Float64Array>().with_context(|| {
                        format!("metric column {m_idx} ('{field_name}') expected Float64")
                    })?;
                    let values: Vec<f64> = collected
                        .iter()
                        .map(|doc| {
                            #[allow(clippy::cast_sign_loss)]
                            let row = doc.aggregated_doc_id as usize;
                            src.value(row)
                        })
                        .collect();
                    Arc::new(Float64Array::from(values))
                }
                ref other => bail!("unexpected metric data type: {other}"),
            };
            columns.push(array);
        }

        let schema = Arc::new(Schema::new(fields));
        RecordBatch::try_new(schema, columns)
            .context("failed to construct query output RecordBatch")
    }
}

// ─── Internal types ──────────────────────────────────────────────────────

/// A predicate resolved to dimension index and dictionary-encoded value.
struct ResolvedPredicate {
    dimension_idx: usize,
    encoded_value: i32,
}

/// A resolved metric: column index in the aggregated `RecordBatch` and its
/// data type.
struct ResolvedMetric {
    col_idx: usize,
    data_type: DataType,
}

/// A collected result from tree traversal: the aggregated doc ID and the
/// dimension values accumulated along the path (for GROUP BY output).
struct CollectedDoc {
    aggregated_doc_id: i32,
    dim_values: Vec<(usize, i32)>,
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{AsArray, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    use super::*;
    use crate::star_tree::builder::StarTreeBuilder;
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

    // ─── Test helpers ────────────────────────────────────────────────────

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("population", DataType::Int64, false),
        ]))
    }

    fn make_batch(countries: &[&str], cities: &[&str], populations: &[i64]) -> RecordBatch {
        RecordBatch::try_new(
            test_schema(),
            vec![
                Arc::new(StringArray::from(countries.to_vec())),
                Arc::new(StringArray::from(cities.to_vec())),
                Arc::new(Int64Array::from(populations.to_vec())),
            ],
        )
        .expect("test batch should be valid")
    }

    fn simple_config() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        }
    }

    fn build_city_index() -> StarTreeIndex {
        // Data: 3 countries, multiple cities per country.
        //   DE: Berlin (3_700_000), Munich (1_500_000) = 5_200_000
        //   JP: Tokyo (14_000_000) = 14_000_000
        //   US: NYC (8_000_000), LA (4_000_000), Chicago (2_700_000) = 14_700_000
        //   Total = 33_900_000
        let batch = make_batch(
            &["US", "US", "US", "DE", "DE", "JP"],
            &["NYC", "LA", "Chicago", "Berlin", "Munich", "Tokyo"],
            &[
                8_000_000, 4_000_000, 2_700_000, 3_700_000, 1_500_000, 14_000_000,
            ],
        );

        StarTreeBuilder::build(&[batch], &simple_config()).expect("build should succeed")
    }

    // ─── Acceptance test 1: no predicates, no group-by → total ──────────

    #[test]
    fn query_no_predicates_no_group_by_returns_total() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        let result = querier
            .query(
                &[],
                &[],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            1,
            "no predicates, no group-by should return a single row"
        );

        // Schema should have just the metric column (no group-by columns).
        assert_eq!(
            result.num_columns(),
            1,
            "should have 1 column (population_SUM)"
        );

        let pop_col = result.column(0).as_primitive::<Int64Type>();
        assert_eq!(
            pop_col.value(0),
            33_900_000,
            "total population should be 33,900,000"
        );
    }

    // ─── Acceptance test 2: GROUP BY country ────────────────────────────

    #[test]
    fn query_group_by_country_returns_per_country() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        let result = querier
            .query(
                &[],
                &["country".to_owned()],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            3,
            "GROUP BY country should return 3 rows (DE, JP, US)"
        );

        // Schema: [country (Utf8), population_SUM (Int64)].
        assert_eq!(result.num_columns(), 2);
        assert_eq!(result.schema().field(0).name(), "country");
        assert_eq!(result.schema().field(0).data_type(), &DataType::Utf8);

        // Collect results into a map for order-independent verification.
        let country_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country column should be StringArray");
        let pop_col = result.column(1).as_primitive::<Int64Type>();

        let mut results: Vec<(&str, i64)> = (0..result.num_rows())
            .map(|i| (country_col.value(i), pop_col.value(i)))
            .collect();
        results.sort_by_key(|(country, _)| country.to_owned());

        assert_eq!(
            results,
            vec![("DE", 5_200_000), ("JP", 14_000_000), ("US", 14_700_000)],
            "each country should have the correct aggregated population"
        );
    }

    // ─── Acceptance test 3: WHERE country='Japan' ───────────────────────

    #[test]
    fn query_where_country_japan_returns_filtered() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "country".to_owned(),
                    value: "JP".to_owned(),
                }],
                &[],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            1,
            "WHERE country='JP' with no group-by should return a single row"
        );

        let pop_col = result.column(0).as_primitive::<Int64Type>();
        assert_eq!(
            pop_col.value(0),
            14_000_000,
            "JP population should be 14,000,000"
        );
    }

    // ─── Acceptance test 4: WHERE country='Japan' GROUP BY city ─────────

    #[test]
    fn query_where_country_japan_group_by_city() {
        // For this test we need a deeper tree. Build with max_leaf_records=1
        // so the tree splits down to the city level.
        let batch = make_batch(
            &["US", "US", "US", "DE", "DE", "JP", "JP"],
            &["NYC", "LA", "Chicago", "Berlin", "Munich", "Tokyo", "Osaka"],
            &[
                8_000_000, 4_000_000, 2_700_000, 3_700_000, 1_500_000, 14_000_000, 2_000_000,
            ],
        );

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 1,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let querier = StarTreeQuerier::new(&index);

        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "country".to_owned(),
                    value: "JP".to_owned(),
                }],
                &["city".to_owned()],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            2,
            "WHERE country='JP' GROUP BY city should return 2 rows (Osaka, Tokyo)"
        );

        // Schema: [city (Utf8), population_SUM (Int64)].
        assert_eq!(result.num_columns(), 2);
        assert_eq!(result.schema().field(0).name(), "city");
        assert_eq!(result.schema().field(0).data_type(), &DataType::Utf8);

        let city_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("city column should be StringArray");
        let pop_col = result.column(1).as_primitive::<Int64Type>();

        let mut results: Vec<(&str, i64)> = (0..result.num_rows())
            .map(|i| (city_col.value(i), pop_col.value(i)))
            .collect();
        results.sort_by_key(|(city, _)| city.to_owned());

        assert_eq!(
            results,
            vec![("Osaka", 2_000_000), ("Tokyo", 14_000_000)],
            "each JP city should have the correct population"
        );
    }

    // ─── Edge case: filter returns no results ───────────────────────────

    #[test]
    fn query_nonexistent_predicate_value_returns_error() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        let err = querier
            .query(
                &[DimensionPredicate {
                    dimension: "country".to_owned(),
                    value: "FR".to_owned(),
                }],
                &[],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect_err("should fail for value not in dictionary");

        assert!(
            err.to_string().contains("not found in dictionary"),
            "error should mention missing dictionary value, got: {err}"
        );
    }

    // ─── Edge case: nonexistent dimension ───────────────────────────────

    #[test]
    fn query_nonexistent_dimension_returns_error() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        let err = querier
            .query(
                &[DimensionPredicate {
                    dimension: "region".to_owned(),
                    value: "APAC".to_owned(),
                }],
                &[],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect_err("should fail for nonexistent dimension");

        assert!(
            err.to_string().contains("not found in star-tree index"),
            "error should mention missing dimension, got: {err}"
        );
    }

    // ─── Edge case: nonexistent metric spec ─────────────────────────────

    #[test]
    fn query_nonexistent_metric_returns_error() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        let err = querier
            .query(
                &[],
                &[],
                &[("population".to_owned(), AggregationFunction::Max)],
            )
            .expect_err("should fail for metric not in index");

        assert!(
            err.to_string().contains("not found in index metric_specs"),
            "error should mention missing metric spec, got: {err}"
        );
    }

    // ─── GROUP BY city (without country filter) ─────────────────────────

    #[test]
    fn query_group_by_city_across_all_countries() {
        // Build with small threshold so city-level nodes exist.
        let batch = make_batch(
            &["US", "US", "DE", "DE"],
            &["NYC", "LA", "Berlin", "Munich"],
            &[100, 200, 300, 400],
        );

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 1,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let querier = StarTreeQuerier::new(&index);

        // GROUP BY city with no country filter → follow star for country,
        // then iterate non-star children at city level.
        let result = querier
            .query(
                &[],
                &["city".to_owned()],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            4,
            "GROUP BY city should return 4 rows (one per city)"
        );

        let city_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("city column should be StringArray");
        let pop_col = result.column(1).as_primitive::<Int64Type>();

        let mut results: Vec<(&str, i64)> = (0..result.num_rows())
            .map(|i| (city_col.value(i), pop_col.value(i)))
            .collect();
        results.sort_by_key(|(city, _)| city.to_owned());

        assert_eq!(
            results,
            vec![
                ("Berlin", 300),
                ("LA", 200),
                ("Munich", 400),
                ("NYC", 100),
            ],
            "each city should have the correct population"
        );
    }

    // ─── Multiple aggregation functions ─────────────────────────────────

    #[test]
    fn query_with_multiple_agg_functions() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("revenue", DataType::Float64, false),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["US", "US", "DE"])),
                Arc::new(datafusion::arrow::array::Float64Array::from(vec![
                    100.0, 300.0, 200.0,
                ])),
            ],
        )
        .expect("batch should be valid");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "revenue".to_owned(),
                    functions: vec![
                        AggregationFunction::Sum,
                        AggregationFunction::Min,
                        AggregationFunction::Max,
                    ],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 10_000,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let querier = StarTreeQuerier::new(&index);

        // Total aggregation: no predicates, no group-by.
        let result = querier
            .query(
                &[],
                &[],
                &[
                    ("revenue".to_owned(), AggregationFunction::Sum),
                    ("revenue".to_owned(), AggregationFunction::Min),
                    ("revenue".to_owned(), AggregationFunction::Max),
                    ("*".to_owned(), AggregationFunction::Count),
                ],
            )
            .expect("query should succeed");

        assert_eq!(result.num_rows(), 1);
        assert_eq!(result.num_columns(), 4);

        let rev_sum = result.column(0).as_primitive::<Float64Type>();
        assert!(
            (rev_sum.value(0) - 600.0).abs() < f64::EPSILON,
            "total revenue SUM should be 600.0, got {}",
            rev_sum.value(0)
        );

        let rev_min = result.column(1).as_primitive::<Float64Type>();
        assert!(
            (rev_min.value(0) - 100.0).abs() < f64::EPSILON,
            "total revenue MIN should be 100.0, got {}",
            rev_min.value(0)
        );

        let rev_max = result.column(2).as_primitive::<Float64Type>();
        assert!(
            (rev_max.value(0) - 300.0).abs() < f64::EPSILON,
            "total revenue MAX should be 300.0, got {}",
            rev_max.value(0)
        );

        let star_count = result.column(3).as_primitive::<Int64Type>();
        assert_eq!(
            star_count.value(0),
            3,
            "total *_COUNT should be 3, got {}",
            star_count.value(0)
        );
    }

    // ─── WHERE with GROUP BY on same dimension ──────────────────────────

    #[test]
    fn query_where_and_group_by_on_same_dimension() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        // WHERE country='US' GROUP BY country → single row for US.
        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "country".to_owned(),
                    value: "US".to_owned(),
                }],
                &["country".to_owned()],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            1,
            "WHERE country='US' GROUP BY country should return 1 row"
        );

        let country_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country column should be StringArray");
        assert_eq!(country_col.value(0), "US");

        let pop_col = result.column(1).as_primitive::<Int64Type>();
        assert_eq!(
            pop_col.value(0),
            14_700_000,
            "US population should be 14,700,000"
        );
    }

    // ─── Single dimension tree ──────────────────────────────────────────

    #[test]
    fn query_single_dimension_group_by() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["US", "DE", "JP"])),
                Arc::new(Int64Array::from(vec![100, 200, 300])),
            ],
        )
        .expect("batch should be valid");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "value".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let querier = StarTreeQuerier::new(&index);

        // Total.
        let total = querier
            .query(
                &[],
                &[],
                &[("value".to_owned(), AggregationFunction::Sum)],
            )
            .expect("total query should succeed");
        assert_eq!(total.num_rows(), 1);
        let total_val = total.column(0).as_primitive::<Int64Type>();
        assert_eq!(total_val.value(0), 600, "total should be 600");

        // Group by country.
        let grouped = querier
            .query(
                &[],
                &["country".to_owned()],
                &[("value".to_owned(), AggregationFunction::Sum)],
            )
            .expect("grouped query should succeed");
        assert_eq!(grouped.num_rows(), 3);

        let country_col = grouped
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country column should be StringArray");
        let val_col = grouped.column(1).as_primitive::<Int64Type>();

        let mut results: Vec<(&str, i64)> = (0..grouped.num_rows())
            .map(|i| (country_col.value(i), val_col.value(i)))
            .collect();
        results.sort_by_key(|(c, _)| c.to_owned());

        assert_eq!(
            results,
            vec![("DE", 200), ("JP", 300), ("US", 100)],
            "each country should have the correct value"
        );

        // Filter: WHERE country='DE'.
        let filtered = querier
            .query(
                &[DimensionPredicate {
                    dimension: "country".to_owned(),
                    value: "DE".to_owned(),
                }],
                &[],
                &[("value".to_owned(), AggregationFunction::Sum)],
            )
            .expect("filtered query should succeed");
        assert_eq!(filtered.num_rows(), 1);
        let filtered_val = filtered.column(0).as_primitive::<Int64Type>();
        assert_eq!(filtered_val.value(0), 200, "DE value should be 200");
    }

    // ─── GROUP BY both dimensions ───────────────────────────────────────

    #[test]
    fn query_group_by_country_and_city() {
        let batch = make_batch(
            &["US", "US", "DE", "DE"],
            &["NYC", "LA", "Berlin", "Munich"],
            &[100, 200, 300, 400],
        );

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 1,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let querier = StarTreeQuerier::new(&index);

        let result = querier
            .query(
                &[],
                &["country".to_owned(), "city".to_owned()],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            4,
            "GROUP BY country, city should return 4 rows"
        );

        let country_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country column");
        let city_col = result
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("city column");
        let pop_col = result.column(2).as_primitive::<Int64Type>();

        let mut results: Vec<(&str, &str, i64)> = (0..result.num_rows())
            .map(|i| (country_col.value(i), city_col.value(i), pop_col.value(i)))
            .collect();
        results.sort_by(|a, b| a.0.cmp(b.0).then(a.1.cmp(b.1)));

        assert_eq!(
            results,
            vec![
                ("DE", "Berlin", 300),
                ("DE", "Munich", 400),
                ("US", "LA", 200),
                ("US", "NYC", 100),
            ]
        );
    }
}
