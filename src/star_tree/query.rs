use std::sync::Arc;

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{
    ArrayRef, BinaryArray, Float64Array, Int32Array, Int64Array, StringArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;

use super::builder::StarTreeIndex;
use super::config::AggregationFunction;
use super::dictionary::STAR_VALUE;
use crate::hll::HyperLogLog;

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
#[derive(Debug)]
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
        let t_total = std::time::Instant::now();
        let num_dimensions = self.index.dictionaries.len();

        let Some(resolved_predicates) = self.resolve_predicates(predicates, num_dimensions)? else {
            return self.empty_result(group_by, agg_funcs);
        };

        let resolved_group_by = self.resolve_group_by(group_by, num_dimensions)?;
        let resolved_metrics = self.resolve_metrics(agg_funcs)?;

        // Phase 1: traverse tree, collect row IDs with integer-encoded
        // group-by keys. No string decoding, no RecordBatch construction.
        let t0 = std::time::Instant::now();
        let ctx = TraversalContext {
            predicates: &resolved_predicates,
            group_by_dims: &resolved_group_by,
        };
        let mut collected_rows: Vec<CollectedRow> = Vec::new();
        self.traverse_node(
            &ctx,
            0,
            &mut Vec::with_capacity(num_dimensions),
            &mut collected_rows,
        )?;
        let traverse_us = t0.elapsed().as_micros();

        // Phase 2: aggregate collected rows by integer group keys, then
        // decode strings only for the final output.
        let t0 = std::time::Instant::now();
        let result =
            self.aggregate_and_build(&collected_rows, &resolved_group_by, &resolved_metrics)?;
        let agg_us = t0.elapsed().as_micros();

        tracing::debug!(
            traverse_us,
            agg_us,
            collected = collected_rows.len(),
            output_rows = result.num_rows(),
            total_us = t_total.elapsed().as_micros(),
            "star-tree query"
        );

        Ok(result)
    }

    /// Resolve predicate dimension names to dimension indices and
    /// dictionary-encode the filter values.
    /// Returns `None` if any predicate value is absent from its dimension's
    /// dictionary — meaning zero rows can match in this segment.
    fn resolve_predicates(
        &self,
        predicates: &[DimensionPredicate],
        num_dimensions: usize,
    ) -> Result<Option<Vec<ResolvedPredicate>>> {
        let mut resolved = Vec::with_capacity(predicates.len());

        for pred in predicates {
            let dim_idx = self.find_dimension_index(&pred.dimension, num_dimensions)?;
            let Some(encoded_value) = self.index.dictionaries[dim_idx].encode(&pred.value) else {
                return Ok(None);
            };

            resolved.push(ResolvedPredicate {
                dimension_idx: dim_idx,
                encoded_value,
            });
        }

        Ok(Some(resolved))
    }

    /// Resolve group-by dimension names to dimension indices.
    /// Build an empty `RecordBatch` with the correct output schema.
    /// Used when a predicate value is absent from the dictionary.
    fn empty_result(
        &self,
        group_by: &[String],
        agg_funcs: &[(String, AggregationFunction)],
    ) -> Result<RecordBatch> {
        let num_dimensions = self.index.dictionaries.len();
        let resolved_group_by = self.resolve_group_by(group_by, num_dimensions)?;
        let resolved_metrics = self.resolve_metrics(agg_funcs)?;
        self.build_direct_output(&[], &resolved_group_by, &resolved_metrics)
    }

    fn resolve_group_by(&self, group_by: &[String], num_dimensions: usize) -> Result<Vec<usize>> {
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
                    function: *func,
                })
            })
            .collect()
    }

    /// Find the dimension index for a given dimension name.
    fn find_dimension_index(&self, dim_name: &str, num_dimensions: usize) -> Result<usize> {
        (0..num_dimensions)
            .find(|&i| self.index.dictionaries[i].column_name() == dim_name)
            .with_context(|| format!("dimension '{dim_name}' not found in star-tree index"))
    }

    /// Recursively traverse the star-tree, collecting row IDs with
    /// integer-encoded group-by keys. No string decoding happens here.
    fn traverse_node(
        &self,
        ctx: &TraversalContext<'_>,
        node_idx: usize,
        dim_values_so_far: &mut Vec<i32>,
        collected: &mut Vec<CollectedRow>,
    ) -> Result<()> {
        let node = &self.index.nodes[node_idx];

        if node.first_child_id == -1 {
            // Leaf node: check if group-by or predicate dimensions remain
            // unprocessed (the tree didn't split deep enough).
            #[allow(clippy::cast_sign_loss)]
            let next_dim = if node.dimension_id < 0 {
                0
            } else {
                (node.dimension_id as usize) + 1
            };

            let has_remaining = ctx.group_by_dims.iter().any(|&d| d >= next_dim)
                || ctx.predicates.iter().any(|p| p.dimension_idx >= next_dim);

            if has_remaining {
                self.scan_leaf_records(node, ctx, next_dim, dim_values_so_far, collected)?;
            } else {
                collected.push(CollectedRow {
                    row_id: node.aggregated_doc_id,
                    group_key: dim_values_so_far.clone(),
                });
            }
            return Ok(());
        }

        #[allow(clippy::cast_sign_loss)]
        let first_child = node.first_child_id as usize;
        #[allow(clippy::cast_sign_loss)]
        let last_child = node.last_child_id as usize;

        let child_dim_id = self.index.nodes[first_child].dimension_id;
        #[allow(clippy::cast_sign_loss)]
        let child_dim_level = child_dim_id as usize;

        // Early exit: all group-by and predicate dimensions are already
        // resolved (above child_dim_level). Use this node's pre-aggregated
        // value instead of descending through star nodes to the leaves.
        let all_resolved = ctx.group_by_dims.iter().all(|&d| d < child_dim_level)
            && ctx
                .predicates
                .iter()
                .all(|p| p.dimension_idx < child_dim_level);
        if all_resolved {
            collected.push(CollectedRow {
                row_id: node.aggregated_doc_id,
                group_key: dim_values_so_far.clone(),
            });
            return Ok(());
        }

        let predicate_for_dim = ctx
            .predicates
            .iter()
            .find(|p| p.dimension_idx == child_dim_level);
        let is_group_by = ctx.group_by_dims.contains(&child_dim_level);

        if let Some(pred) = predicate_for_dim {
            for idx in first_child..last_child {
                let child = &self.index.nodes[idx];
                if child.dimension_value == pred.encoded_value {
                    if is_group_by {
                        dim_values_so_far.push(child.dimension_value);
                    }
                    self.traverse_node(ctx, idx, dim_values_so_far, collected)?;
                    if is_group_by {
                        dim_values_so_far.pop();
                    }
                    return Ok(());
                }
            }
        } else if is_group_by {
            for idx in first_child..last_child {
                let child = &self.index.nodes[idx];
                if child.dimension_value == STAR_VALUE {
                    continue;
                }
                dim_values_so_far.push(child.dimension_value);
                self.traverse_node(ctx, idx, dim_values_so_far, collected)?;
                dim_values_so_far.pop();
            }
        } else {
            for idx in first_child..last_child {
                let child = &self.index.nodes[idx];
                if child.dimension_value == STAR_VALUE {
                    self.traverse_node(ctx, idx, dim_values_so_far, collected)?;
                    return Ok(());
                }
            }
            if last_child - first_child == 1 {
                self.traverse_node(ctx, first_child, dim_values_so_far, collected)?;
            } else {
                bail!(
                    "node {node_idx}: no star node found and {} children (expected 1)",
                    last_child - first_child
                );
            }
        }
        Ok(())
    }

    /// Scan raw records in a leaf node's range when the tree didn't split
    /// deep enough. Collects row IDs with integer-encoded group keys.
    #[allow(clippy::cast_sign_loss)]
    fn scan_leaf_records(
        &self,
        node: &super::builder::StarTreeNode,
        ctx: &TraversalContext<'_>,
        next_dim: usize,
        dim_keys_so_far: &[i32],
        collected: &mut Vec<CollectedRow>,
    ) -> Result<()> {
        let remaining_preds: Vec<&ResolvedPredicate> = ctx
            .predicates
            .iter()
            .filter(|p| p.dimension_idx >= next_dim)
            .collect();

        let remaining_gb: Vec<usize> = ctx
            .group_by_dims
            .iter()
            .copied()
            .filter(|&d| d >= next_dim)
            .collect();

        let pred_arrays: Vec<(&ResolvedPredicate, &Int32Array)> = remaining_preds
            .iter()
            .map(|p| {
                let arr = self
                    .index
                    .records
                    .column(p.dimension_idx)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .context("dimension column should be Int32 in star-tree records")?;
                Ok((*p, arr))
            })
            .collect::<Result<_>>()?;

        let gb_arrays: Vec<&Int32Array> = remaining_gb
            .iter()
            .map(|&dim_idx| {
                self.index
                    .records
                    .column(dim_idx)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .context("dimension column should be Int32 in star-tree records")
            })
            .collect::<Result<_>>()?;

        let start = node.start_doc_id as usize;
        let end = node.end_doc_id as usize;

        for row in start..end {
            if pred_arrays
                .iter()
                .any(|(p, arr)| arr.value(row) != p.encoded_value)
            {
                continue;
            }

            let mut key = Vec::with_capacity(dim_keys_so_far.len() + gb_arrays.len());
            key.extend_from_slice(dim_keys_so_far);
            for arr in &gb_arrays {
                key.push(arr.value(row));
            }

            #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
            collected.push(CollectedRow {
                row_id: row as i32,
                group_key: key,
            });
        }

        Ok(())
    }

    /// Phase 2: group collected rows by integer keys, aggregate metrics
    /// directly from the records table, decode strings only for output.
    ///
    /// Uses a single sorted pass when possible (records from leaf scans
    /// are sorted by dimension order, so same-key rows are contiguous).
    /// Falls back to HashMap grouping only when keys aren't sorted.
    #[allow(clippy::cast_sign_loss)]
    fn aggregate_and_build(
        &self,
        collected: &[CollectedRow],
        resolved_group_by: &[usize],
        resolved_metrics: &[ResolvedMetric],
    ) -> Result<RecordBatch> {
        if collected.is_empty() {
            return self.build_direct_output(&[], resolved_group_by, resolved_metrics);
        }

        if collected.len() == 1
            || collected
                .windows(2)
                .all(|w| w[0].group_key != w[1].group_key)
        {
            return self.build_direct_output(collected, resolved_group_by, resolved_metrics);
        }

        // Build groups as contiguous runs of matching keys. The records
        // table is sorted by dimension order, so rows from scan_leaf_records
        // come out grouped — no HashMap needed.
        let mut group_ranges: Vec<(&[i32], usize, usize)> = Vec::new();
        let mut run_start = 0;
        for i in 1..collected.len() {
            if collected[i].group_key != collected[run_start].group_key {
                group_ranges.push((&collected[run_start].group_key, run_start, i));
                run_start = i;
            }
        }
        group_ranges.push((&collected[run_start].group_key, run_start, collected.len()));

        let num_output = group_ranges.len();
        let mut fields: Vec<Field> =
            Vec::with_capacity(resolved_group_by.len() + resolved_metrics.len());
        let mut columns: Vec<ArrayRef> =
            Vec::with_capacity(resolved_group_by.len() + resolved_metrics.len());

        for (key_pos, &dim_idx) in resolved_group_by.iter().enumerate() {
            let dim_name = self.index.dictionaries[dim_idx].column_name();
            fields.push(Field::new(dim_name, DataType::Utf8, false));

            let mut values: Vec<String> = Vec::with_capacity(num_output);
            for &(key, _, _) in &group_ranges {
                let decoded = self.index.dictionaries[dim_idx]
                    .decode(key[key_pos])
                    .with_context(|| {
                        format!(
                            "failed to decode value {} for dimension '{dim_name}'",
                            key[key_pos]
                        )
                    })?;
                values.push(decoded.to_owned());
            }
            columns.push(Arc::new(StringArray::from(values)));
        }

        for rm in resolved_metrics {
            let source_col = self.index.records.column(rm.col_idx);
            let field_name = self.index.records.schema().field(rm.col_idx).name().clone();
            fields.push(Field::new(&field_name, rm.data_type.clone(), false));

            let array: ArrayRef = match rm.data_type {
                DataType::Int64 => {
                    let src = source_col
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .context("expected Int64Array for metric")?;
                    let values: Vec<i64> = group_ranges
                        .iter()
                        .map(|&(_, start, end)| {
                            Self::aggregate_i64_range(src, collected, start, end, rm.function)
                        })
                        .collect();
                    Arc::new(Int64Array::from(values))
                }
                DataType::Float64 => {
                    let src = source_col
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .context("expected Float64Array for metric")?;
                    let values: Vec<f64> = group_ranges
                        .iter()
                        .map(|&(_, start, end)| {
                            Self::aggregate_f64_range(src, collected, start, end, rm.function)
                        })
                        .collect();
                    Arc::new(Float64Array::from(values))
                }
                DataType::Binary => {
                    let src = source_col
                        .as_any()
                        .downcast_ref::<BinaryArray>()
                        .context("expected BinaryArray for HLL metric")?;
                    let values: Vec<Vec<u8>> = group_ranges
                        .iter()
                        .map(|&(_, start, end)| Self::merge_hll_range(src, collected, start, end))
                        .collect::<Result<_>>()?;
                    let refs: Vec<&[u8]> = values.iter().map(Vec::as_slice).collect();
                    Arc::new(BinaryArray::from(refs))
                }
                ref other => bail!("unexpected metric data type: {other}"),
            };
            columns.push(array);
        }

        let schema = Arc::new(Schema::new(fields));
        RecordBatch::try_new(schema, columns)
            .context("failed to construct query output RecordBatch")
    }

    /// Fast path: build output directly when every collected row is unique
    /// (no grouping needed). Avoids the HashMap entirely.
    #[allow(clippy::cast_sign_loss)]
    fn build_direct_output(
        &self,
        collected: &[CollectedRow],
        resolved_group_by: &[usize],
        resolved_metrics: &[ResolvedMetric],
    ) -> Result<RecordBatch> {
        let num_rows = collected.len();
        let mut fields: Vec<Field> =
            Vec::with_capacity(resolved_group_by.len() + resolved_metrics.len());
        let mut columns: Vec<ArrayRef> =
            Vec::with_capacity(resolved_group_by.len() + resolved_metrics.len());

        for (key_pos, &dim_idx) in resolved_group_by.iter().enumerate() {
            let dim_name = self.index.dictionaries[dim_idx].column_name();
            fields.push(Field::new(dim_name, DataType::Utf8, false));

            let mut values: Vec<String> = Vec::with_capacity(num_rows);
            for row in collected {
                let encoded = row.group_key[key_pos];
                let decoded = self.index.dictionaries[dim_idx]
                    .decode(encoded)
                    .with_context(|| {
                        format!("failed to decode value {encoded} for dimension '{dim_name}'")
                    })?;
                values.push(decoded.to_owned());
            }
            columns.push(Arc::new(StringArray::from(values)));
        }

        for rm in resolved_metrics {
            let source_col = self.index.records.column(rm.col_idx);
            let field_name = self.index.records.schema().field(rm.col_idx).name().clone();
            fields.push(Field::new(&field_name, rm.data_type.clone(), false));

            let array: ArrayRef = match rm.data_type {
                DataType::Int64 => {
                    let src = source_col
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .context("expected Int64Array")?;
                    let values: Vec<i64> = collected
                        .iter()
                        .map(|r| src.value(r.row_id as usize))
                        .collect();
                    Arc::new(Int64Array::from(values))
                }
                DataType::Float64 => {
                    let src = source_col
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .context("expected Float64Array")?;
                    let values: Vec<f64> = collected
                        .iter()
                        .map(|r| src.value(r.row_id as usize))
                        .collect();
                    Arc::new(Float64Array::from(values))
                }
                DataType::Binary => {
                    let src = source_col
                        .as_any()
                        .downcast_ref::<BinaryArray>()
                        .context("expected BinaryArray")?;
                    let values: Vec<&[u8]> = collected
                        .iter()
                        .map(|r| src.value(r.row_id as usize))
                        .collect();
                    Arc::new(BinaryArray::from(values))
                }
                ref other => bail!("unexpected metric data type: {other}"),
            };
            columns.push(array);
        }

        let schema = Arc::new(Schema::new(fields));
        RecordBatch::try_new(schema, columns)
            .context("failed to construct query output RecordBatch")
    }

    #[allow(clippy::cast_sign_loss)]
    fn aggregate_i64_range(
        src: &Int64Array,
        collected: &[CollectedRow],
        start: usize,
        end: usize,
        func: AggregationFunction,
    ) -> i64 {
        let mut iter = collected[start..end]
            .iter()
            .map(|r| src.value(r.row_id as usize));
        let first = iter.next().unwrap_or(0);
        match func {
            AggregationFunction::Sum | AggregationFunction::Count => {
                iter.fold(first, |acc, v| acc + v)
            }
            AggregationFunction::Min => iter.fold(first, |acc, v| acc.min(v)),
            AggregationFunction::Max => iter.fold(first, |acc, v| acc.max(v)),
            AggregationFunction::DistinctCountHll => first,
        }
    }

    #[allow(clippy::cast_sign_loss)]
    fn aggregate_f64_range(
        src: &Float64Array,
        collected: &[CollectedRow],
        start: usize,
        end: usize,
        func: AggregationFunction,
    ) -> f64 {
        let mut iter = collected[start..end]
            .iter()
            .map(|r| src.value(r.row_id as usize));
        let first = iter.next().unwrap_or(0.0);
        match func {
            AggregationFunction::Sum | AggregationFunction::Count => {
                iter.fold(first, |acc, v| acc + v)
            }
            AggregationFunction::Min => iter.fold(first, |acc, v| acc.min(v)),
            AggregationFunction::Max => iter.fold(first, |acc, v| acc.max(v)),
            AggregationFunction::DistinctCountHll => first,
        }
    }

    #[allow(clippy::cast_sign_loss)]
    fn merge_hll_range(
        src: &BinaryArray,
        collected: &[CollectedRow],
        start: usize,
        end: usize,
    ) -> Result<Vec<u8>> {
        let mut merged: Option<HyperLogLog> = None;
        for row in &collected[start..end] {
            let bytes = src.value(row.row_id as usize);
            let sketch = HyperLogLog::deserialize(bytes)
                .context("failed to deserialize HLL sketch in star-tree merge")?;
            match merged {
                Some(ref mut m) => m.merge(&sketch)?,
                None => merged = Some(sketch),
            }
        }
        Ok(merged.map_or_else(
            || HyperLogLog::new(crate::hll::DEFAULT_LOG2M).serialize(),
            |m| m.serialize(),
        ))
    }
}

// ─── Internal types ──────────────────────────────────────────────────────

/// Immutable context for tree traversal, avoiding parameter threading.
struct TraversalContext<'a> {
    predicates: &'a [ResolvedPredicate],
    group_by_dims: &'a [usize],
}

/// A predicate resolved to dimension index and dictionary-encoded value.
struct ResolvedPredicate {
    dimension_idx: usize,
    encoded_value: i32,
}

/// A resolved metric: column index in the aggregated `RecordBatch`, its
/// data type, and the aggregation function for merging duplicates.
struct ResolvedMetric {
    col_idx: usize,
    data_type: DataType,
    function: AggregationFunction,
}

/// A row collected during tree traversal: the row ID in the records table
/// and the integer-encoded group-by key accumulated along the tree path.
struct CollectedRow {
    row_id: i32,
    group_key: Vec<i32>,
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
    fn query_nonexistent_predicate_value_returns_empty() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "country".to_owned(),
                    value: "FR".to_owned(),
                }],
                &[],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("missing predicate value should return empty, not error");

        assert_eq!(
            result.num_rows(),
            0,
            "predicate value not in dictionary should yield zero rows"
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
            vec![("Berlin", 300), ("LA", 200), ("Munich", 400), ("NYC", 100),],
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
            .query(&[], &[], &[("value".to_owned(), AggregationFunction::Sum)])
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

    // ─── Leaf scanning: predicate on earlier dim, GROUP BY later dim ────

    #[test]
    fn query_predicate_on_earlier_dim_group_by_later_dim_at_leaf() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("device", DataType::Utf8, false),
            Field::new("browser", DataType::Utf8, false),
            Field::new("duration_ms", DataType::Int64, false),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["US", "US", "US", "DE", "DE"])),
                Arc::new(StringArray::from(vec![
                    "mobile", "desktop", "mobile", "desktop", "mobile",
                ])),
                Arc::new(StringArray::from(vec![
                    "Chrome", "Firefox", "Safari", "Chrome", "Firefox",
                ])),
                Arc::new(Int64Array::from(vec![100, 200, 300, 400, 500])),
            ],
        )
        .expect("batch should be valid");

        let config = StarTreeConfig {
            dimensions_split_order: vec![
                "country".to_owned(),
                "device".to_owned(),
                "browser".to_owned(),
            ],
            metric_aggregations: vec![MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![AggregationFunction::Sum, AggregationFunction::Count],
            }],
            max_leaf_records: 100,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let querier = StarTreeQuerier::new(&index);

        // WHERE country='US' GROUP BY device — country node is a leaf
        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "country".to_owned(),
                    value: "US".to_owned(),
                }],
                &["device".to_owned()],
                &[("duration_ms".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(result.num_rows(), 2, "US has 2 devices (desktop, mobile)");

        let device_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("device column should be StringArray");
        let sum_col = result.column(1).as_primitive::<Int64Type>();

        let mut results: Vec<(&str, i64)> = (0..result.num_rows())
            .map(|i| (device_col.value(i), sum_col.value(i)))
            .collect();
        results.sort_by_key(|(d, _)| d.to_owned());

        assert_eq!(
            results,
            vec![("desktop", 200), ("mobile", 400)],
            "device-level aggregation should be correct"
        );
    }

    #[test]
    fn query_group_by_deeper_dim_no_predicate_at_leaf() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("device", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["US", "US", "DE", "DE"])),
                Arc::new(StringArray::from(vec![
                    "mobile", "desktop", "mobile", "desktop",
                ])),
                Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
            ],
        )
        .expect("batch should be valid");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "device".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "value".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 100,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let querier = StarTreeQuerier::new(&index);

        // GROUP BY device (no predicate) — follow star node, which is a leaf
        let result = querier
            .query(
                &[],
                &["device".to_owned()],
                &[("value".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(result.num_rows(), 2, "should have 2 devices");

        let device_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("device column");
        let val_col = result.column(1).as_primitive::<Int64Type>();

        let mut results: Vec<(&str, i64)> = (0..result.num_rows())
            .map(|i| (device_col.value(i), val_col.value(i)))
            .collect();
        results.sort_by_key(|(d, _)| d.to_owned());

        assert_eq!(
            results,
            vec![("desktop", 60), ("mobile", 40)],
            "device aggregation across all countries should be correct"
        );
    }

    #[test]
    fn query_predicate_on_deeper_dim_at_leaf() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("device", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["US", "US", "DE", "DE"])),
                Arc::new(StringArray::from(vec![
                    "mobile", "desktop", "mobile", "desktop",
                ])),
                Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
            ],
        )
        .expect("batch should be valid");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "device".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "value".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 100,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let querier = StarTreeQuerier::new(&index);

        // SUM WHERE device='mobile' — predicate on deeper dimension at leaf
        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "device".to_owned(),
                    value: "mobile".to_owned(),
                }],
                &[],
                &[("value".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(result.num_rows(), 1);
        let val_col = result.column(0).as_primitive::<Int64Type>();
        assert_eq!(
            val_col.value(0),
            40,
            "SUM for mobile across all countries should be 10 + 30 = 40"
        );
    }
}
