use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, Float64Array, Int64Array, StringArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::functions_aggregate::expr_fn::{count, max, min, sum};
use datafusion::prelude::*;

use crate::hll::HyperLogLog;
use crate::star_tree::config::AggregationFunction;
use crate::udaf::distinctcounthll_udaf;

// ─── Public types ────────────────────────────────────────────────────────

/// Which aggregation function to apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AggFunction {
    Sum,
    Count,
    Min,
    Max,
    DistinctCountHll,
}

/// A single aggregation expression: apply `function` to `column`.
/// For `COUNT(*)`, `column` is `"*"`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AggregateExpr {
    pub column: String,
    pub function: AggFunction,
}

/// An equality predicate: `column = value`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EqualityPredicate {
    pub column: String,
    pub value: String,
}

/// A range predicate on a dimension column with optional lower and upper bounds.
///
/// Either bound may be `None` (unbounded). The `inclusive` flags control
/// whether each bound is inclusive (`>=`/`<=`) or exclusive (`>`/`<`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RangePredicate {
    pub column: String,
    pub lower: Option<String>,
    pub lower_inclusive: bool,
    pub upper: Option<String>,
    pub upper_inclusive: bool,
}

/// An exclusion predicate: `column != value` or `column NOT IN (v1, v2, ...)`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ExclusionPredicate {
    pub column: String,
    pub values: Vec<String>,
}

/// A pushed-down aggregation request.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AggregationRequest {
    pub group_by: Vec<String>,
    pub aggregates: Vec<AggregateExpr>,
    pub predicates: Vec<EqualityPredicate>,
    pub range_predicates: Vec<RangePredicate>,
    pub exclusion_predicates: Vec<ExclusionPredicate>,
}

// ─── Metadata-only detection ────────────────────────────────────────────

/// Detect an unfiltered, ungrouped `COUNT(*)` request.
///
/// Returns `true` when the request can be answered from segment metadata
/// alone, without touching the star-tree index or scanning Parquet data.
pub fn is_metadata_count_star(request: &AggregationRequest) -> bool {
    request.group_by.is_empty()
        && request.predicates.is_empty()
        && request.range_predicates.is_empty()
        && request.exclusion_predicates.is_empty()
        && request.aggregates.len() == 1
        && request.aggregates[0].function == AggFunction::Count
        && request.aggregates[0].column == "*"
}

// ─── Segment trait ───────────────────────────────────────────────────────

/// A queryable segment — the segment decides how to answer a query.
pub trait Segment: Send + Sync {
    /// Answer an aggregation query using the best available strategy.
    /// Returns a pre-aggregated `RecordBatch` (GROUP BY keys + metric values).
    fn query(&self, request: &AggregationRequest) -> anyhow::Result<RecordBatch>;

    /// Whether this segment can fully answer the request from its index.
    fn can_use_index(&self, request: &AggregationRequest) -> bool;

    /// Return the segment's total live row count from metadata, if available.
    ///
    /// Used by the metadata-only `COUNT(*)` path to avoid star-tree or scan
    /// execution entirely. Returns `None` when the count is unavailable
    /// (e.g. the segment doesn't track it), which causes the caller to
    /// fall through to the normal query path.
    fn row_count(&self) -> Option<usize> {
        None
    }

    /// Path to the backing parquet file, if this segment supports being
    /// included in a batched `DataFusion` scan plan. Returns `None` for
    /// in-memory segments (e.g. `MutableSegment`).
    fn parquet_path(&self) -> Option<std::path::PathBuf> {
        None
    }

    /// Path to the cube index parquet file and its dimension list, if this
    /// segment has a cube index that covers the request. Returns `None`
    /// if no cube index exists or it can't serve this query.
    fn cube_index_info(&self, _request: &AggregationRequest) -> Option<CubeIndexInfo> {
        None
    }

    /// Returns true if bloom filters prove the predicate values are absent.
    fn bloom_prune(&self, _predicates: &[(String, String)]) -> bool {
        false
    }

    /// Returns matching row bitmap from inverted index, if available.
    fn inverted_match(&self, _predicates: &[(String, String)]) -> Option<roaring::RoaringBitmap> {
        None
    }

    /// Returns true if column statistics prove no rows can match the request's predicates.
    fn stats_prune(&self, _request: &AggregationRequest) -> bool {
        false
    }
}

/// Info needed to include a segment's cube index in a batched query plan.
#[derive(Debug, Clone)]
pub struct CubeIndexInfo {
    pub path: std::path::PathBuf,
    pub dimensions: Vec<String>,
}

// ─── Shared helpers ─────────────────────────────────────────────────────

/// Build a `DataFusion` aggregate expression from our [`AggregateExpr`].
pub(crate) fn build_datafusion_agg_expr(agg: &AggregateExpr) -> Expr {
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
        AggFunction::DistinctCountHll => {
            Expr::AggregateFunction(datafusion::logical_expr::expr::AggregateFunction {
                func: distinctcounthll_udaf(),
                params: datafusion::logical_expr::expr::AggregateFunctionParams {
                    args: vec![col(&agg.column)],
                    distinct: false,
                    filter: None,
                    order_by: vec![],
                    null_treatment: None,
                },
            })
        }
    }
}

/// Build the expected result schema for an empty aggregation result.
///
/// Used when a segment has no data or `DataFusion` returns zero batches, so
/// callers can return a properly typed empty [`RecordBatch`].
pub(crate) fn build_empty_result_schema(
    request: &AggregationRequest,
    table_schema: &SchemaRef,
) -> Result<SchemaRef> {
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
                (format!("sum({})", agg.column), source_type)
            }
            AggFunction::Min => {
                let source_type = table_schema
                    .field_with_name(&agg.column)
                    .with_context(|| format!("metric column '{}' not found in schema", agg.column))?
                    .data_type()
                    .clone();
                (format!("min({})", agg.column), source_type)
            }
            AggFunction::Max => {
                let source_type = table_schema
                    .field_with_name(&agg.column)
                    .with_context(|| format!("metric column '{}' not found in schema", agg.column))?
                    .data_type()
                    .clone();
                (format!("max({})", agg.column), source_type)
            }
            AggFunction::DistinctCountHll => {
                (format!("distinctcounthll({})", agg.column), DataType::Int64)
            }
        };
        fields.push(Field::new(name, data_type, true));
    }

    Ok(Arc::new(Schema::new(fields)))
}

/// Gather the column names needed for HLL computation: group-by columns
/// plus all `DistinctCountHll` metric columns, deduplicated while
/// preserving insertion order (in case a group-by column is also an HLL
/// metric).
pub(crate) fn hll_column_names(request: &AggregationRequest) -> Vec<&str> {
    let mut seen = std::collections::HashSet::new();
    request
        .group_by
        .iter()
        .map(String::as_str)
        .chain(
            request
                .aggregates
                .iter()
                .filter(|a| a.function == AggFunction::DistinctCountHll)
                .map(|a| a.column.as_str()),
        )
        .filter(|name| seen.insert(*name))
        .collect()
}

// ─── Re-aggregation ────────────────────────────────────────────────────

/// Re-aggregate pre-aggregated batches from multiple segments into a single
/// result batch.
///
/// Each input batch is already partially aggregated (e.g., from a per-segment
/// star-tree query or a per-segment `DataFusion` aggregate). This function
/// merges them by applying the correct merge function per aggregate column:
/// - `Sum`/`Count` → sum all values
/// - `Min` → minimum of all values
/// - `Max` → maximum of all values
///
/// For grouped aggregations, rows with matching GROUP BY keys are merged.
pub fn reaggregate(batches: &[RecordBatch], request: &AggregationRequest) -> Result<RecordBatch> {
    // Filter out empty batches.
    let non_empty: Vec<&RecordBatch> = batches.iter().filter(|b| b.num_rows() > 0).collect();

    if non_empty.is_empty() {
        let schema = batches
            .first()
            .map_or_else(|| build_reaggregate_schema(request), RecordBatch::schema);
        return Ok(RecordBatch::new_empty(schema));
    }

    if non_empty.len() == 1 {
        let batch = non_empty[0];
        if request.group_by.is_empty() {
            if batch.num_rows() <= 1 {
                return Ok(batch.clone());
            }
            return reaggregate_total(batch, request);
        }
        // For grouped results, still run through reaggregate_grouped to
        // normalize Utf8View → Utf8 in GROUP BY columns.
        return reaggregate_grouped(batch, request);
    }

    // Concatenate all non-empty batches.
    let schema = non_empty[0].schema();
    let concatenated =
        datafusion::arrow::compute::concat_batches(&schema, non_empty.iter().copied())
            .context("failed to concatenate batches for re-aggregation")?;

    if request.group_by.is_empty() {
        reaggregate_total(&concatenated, request)
    } else {
        reaggregate_grouped(&concatenated, request)
    }
}

/// Convert intermediate HLL sketch columns (Binary) to final cardinality
/// values (Int64).
///
/// All re-aggregation layers keep HLL metrics as serialized `Binary`
/// sketches so they can be merged across segments. This function is the
/// final evaluation step — called once at the end of the pipeline to
/// produce the `Int64` cardinality that `DataFusion`'s plan expects.
pub fn finalize_hll_columns(
    batch: &RecordBatch,
    request: &AggregationRequest,
) -> Result<RecordBatch> {
    let num_gb = request.group_by.len();
    let has_hll = request
        .aggregates
        .iter()
        .any(|a| a.function == AggFunction::DistinctCountHll);
    if !has_hll {
        return Ok(batch.clone());
    }

    let schema = batch.schema();
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    let mut fields: Vec<Field> = Vec::with_capacity(schema.fields().len());

    for i in 0..num_gb {
        columns.push(Arc::clone(batch.column(i)));
        fields.push(schema.field(i).clone());
    }

    for (m_idx, agg) in request.aggregates.iter().enumerate() {
        let col_idx = num_gb + m_idx;
        let col = batch.column(col_idx);

        if agg.function == AggFunction::DistinctCountHll && col.data_type() == &DataType::Binary {
            let bin_arr = col
                .as_any()
                .downcast_ref::<BinaryArray>()
                .context("expected BinaryArray for HLL finalization")?;
            let mut cardinalities = Vec::with_capacity(bin_arr.len());
            for row in 0..bin_arr.len() {
                let sketch = HyperLogLog::deserialize(bin_arr.value(row))
                    .context("failed to deserialize HLL sketch during finalization")?;
                #[allow(clippy::cast_possible_wrap)]
                cardinalities.push(sketch.count() as i64);
            }
            columns.push(Arc::new(Int64Array::from(cardinalities)));
            fields.push(Field::new(
                schema.field(col_idx).name(),
                DataType::Int64,
                schema.field(col_idx).is_nullable(),
            ));
        } else {
            columns.push(Arc::clone(col));
            fields.push(schema.field(col_idx).clone());
        }
    }

    let out_schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(out_schema, columns).context("failed to build finalized HLL batch")
}

/// Project record batches down to only the columns needed by HLL
/// computation: group-by columns and `DistinctCountHll` metric columns.
///
/// This avoids cloning the entire batch (all columns) when only a subset
/// is needed by [`compute_hll_sketches_for_scan`].
pub(crate) fn project_batches_for_hll(
    batches: &[RecordBatch],
    request: &AggregationRequest,
) -> Result<Vec<RecordBatch>> {
    let hll_col_names = hll_column_names(request);

    batches
        .iter()
        .map(|batch| {
            let schema = batch.schema();
            let indices: Vec<usize> = hll_col_names
                .iter()
                .map(|name| {
                    schema.index_of(name).with_context(|| {
                        format!("HLL projection: column '{name}' not found in batch schema")
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let cols: Vec<ArrayRef> = indices
                .iter()
                .map(|&i| Arc::clone(batch.column(i)))
                .collect();
            let projected_schema = Arc::new(schema.project(&indices)?);
            RecordBatch::try_new(projected_schema, cols).context("failed to project batch for HLL")
        })
        .collect()
}

/// Compute HLL sketches from raw data and splice them into a base batch
/// that already contains non-HLL aggregates from `DataFusion`.
///
/// Used by scan-path segments (both `ParquetSegment` and `MutableSegment`)
/// to produce `Binary` HLL sketch columns instead of `Int64` cardinalities.
/// This ensures all segment query results use the same intermediate
/// representation regardless of whether the star-tree or scan path is used.
pub(crate) fn compute_hll_sketches_for_scan(
    raw_batches: &[RecordBatch],
    base_batch: &RecordBatch,
    request: &AggregationRequest,
) -> Result<RecordBatch> {
    let num_gb = request.group_by.len();

    let hll_aggs: Vec<(usize, &AggregateExpr)> = request
        .aggregates
        .iter()
        .enumerate()
        .filter(|(_, a)| a.function == AggFunction::DistinctCountHll)
        .collect();

    // Phase 1: Collect unique values per (group_key, hll_column) to avoid
    // redundant HLL hash operations on duplicate values.
    let mut unique_maps: Vec<HashMap<Vec<String>, HashSet<String>>> =
        vec![HashMap::new(); hll_aggs.len()];

    for batch in raw_batches {
        for row in 0..batch.num_rows() {
            let key: Vec<String> = if num_gb == 0 {
                vec![]
            } else {
                request
                    .group_by
                    .iter()
                    .map(|gb_col| {
                        let col = batch
                            .column_by_name(gb_col)
                            .with_context(|| format!("GROUP BY column '{gb_col}' not found"))?;
                        extract_string_from_scan_column(col.as_ref(), row)
                    })
                    .collect::<Result<Vec<_>>>()?
            };

            for (h_idx, (_, agg)) in hll_aggs.iter().enumerate() {
                let col = batch.column_by_name(&agg.column).with_context(|| {
                    format!("HLL column '{}' not found in raw data", agg.column)
                })?;
                if !col.is_null(row) {
                    let val = crate::hll::value_at_as_string(col.as_ref(), row);
                    unique_maps[h_idx]
                        .entry(key.clone())
                        .or_default()
                        .insert(val);
                }
            }
        }
    }

    // Phase 2: Build HLL sketches from only the unique values.
    let mut hll_maps: Vec<HashMap<Vec<String>, HyperLogLog>> = vec![HashMap::new(); hll_aggs.len()];

    for (h_idx, uniques_per_group) in unique_maps.into_iter().enumerate() {
        for (key, unique_vals) in uniques_per_group {
            let sketch = hll_maps[h_idx]
                .entry(key)
                .or_insert_with(|| HyperLogLog::new(crate::hll::DEFAULT_LOG2M));
            for val in &unique_vals {
                sketch.insert_value(val);
            }
        }
    }

    let base_schema = base_batch.schema();
    let mut out_columns: Vec<ArrayRef> = Vec::with_capacity(num_gb + request.aggregates.len());
    let mut out_fields: Vec<Field> = Vec::with_capacity(num_gb + request.aggregates.len());

    for i in 0..num_gb {
        out_columns.push(Arc::clone(base_batch.column(i)));
        out_fields.push(base_schema.field(i).clone());
    }

    let ordered_keys: Vec<Vec<String>> = if num_gb == 0 {
        vec![vec![]]
    } else {
        (0..base_batch.num_rows())
            .map(|row| {
                (0..num_gb)
                    .map(|g| extract_string_from_scan_column(base_batch.column(g).as_ref(), row))
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?
    };

    let mut base_metric_idx = 0;
    let mut hll_metric_idx = 0;
    for agg in &request.aggregates {
        if agg.function == AggFunction::DistinctCountHll {
            let map = &hll_maps[hll_metric_idx];
            let sketches: Vec<Vec<u8>> = ordered_keys
                .iter()
                .map(|key| {
                    map.get(key).map_or_else(
                        || HyperLogLog::new(crate::hll::DEFAULT_LOG2M).serialize(),
                        HyperLogLog::serialize,
                    )
                })
                .collect();
            let refs: Vec<&[u8]> = sketches.iter().map(Vec::as_slice).collect();
            out_columns.push(Arc::new(BinaryArray::from(refs)));
            let col_name = format!("distinctcounthll({})", agg.column);
            out_fields.push(Field::new(col_name, DataType::Binary, true));
            hll_metric_idx += 1;
        } else {
            let col_idx = num_gb + base_metric_idx;
            out_columns.push(Arc::clone(base_batch.column(col_idx)));
            out_fields.push(base_schema.field(col_idx).clone());
            base_metric_idx += 1;
        }
    }

    let out_schema = Arc::new(Schema::new(out_fields));
    RecordBatch::try_new(out_schema, out_columns)
        .context("failed to build scan result with HLL sketches")
}

fn extract_string_from_scan_column(col: &dyn Array, row: usize) -> Result<String> {
    match col.data_type() {
        DataType::Utf8 => Ok(col.as_string::<i32>().value(row).to_owned()),
        DataType::Utf8View => Ok(col.as_string_view().value(row).to_owned()),
        DataType::LargeUtf8 => Ok(col.as_string::<i64>().value(row).to_owned()),
        // Group-by columns may be emitted as Int32 dict IDs (the dict-ID fast
        // path). The value here is only used as a consistent grouping key, and
        // both sides (raw scan + aggregated keys) use this same encoding.
        DataType::Int32 => Ok(col.as_primitive::<Int32Type>().value(row).to_string()),
        other => bail!("expected string or dict-ID column for group-by, got {other}"),
    }
}

/// Build the expected result schema for re-aggregation when there are no
/// non-empty batches. Uses the request to determine column names and
/// reasonable default types (Int64 for Count, Float64 for Sum/Min/Max).
pub(crate) fn build_reaggregate_schema(request: &AggregationRequest) -> SchemaRef {
    let mut fields: Vec<Field> =
        Vec::with_capacity(request.group_by.len() + request.aggregates.len());

    for gb_col in &request.group_by {
        fields.push(Field::new(gb_col, DataType::Utf8, true));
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
            AggFunction::Sum => (format!("sum({})", agg.column), DataType::Float64),
            AggFunction::Min => (format!("min({})", agg.column), DataType::Float64),
            AggFunction::Max => (format!("max({})", agg.column), DataType::Float64),
            AggFunction::DistinctCountHll => {
                (format!("distinctcounthll({})", agg.column), DataType::Int64)
            }
        };
        fields.push(Field::new(name, data_type, true));
    }

    Arc::new(Schema::new(fields))
}

/// Re-aggregate a concatenated batch with no GROUP BY into a single row.
fn reaggregate_total(batch: &RecordBatch, request: &AggregationRequest) -> Result<RecordBatch> {
    let num_gb = request.group_by.len();
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(request.aggregates.len());
    let mut fields: Vec<Field> = Vec::with_capacity(request.aggregates.len());

    for (m_idx, agg) in request.aggregates.iter().enumerate() {
        let col_idx = num_gb + m_idx;
        let col = batch.column(col_idx);
        let merged = merge_metric_column(col.as_ref(), agg.function)?;
        fields.push(Field::new(
            batch.schema().field(col_idx).name(),
            merged.data_type().clone(),
            true,
        ));
        columns.push(merged);
    }

    let schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(schema, columns).context("failed to build reaggregate_total result")
}

/// Accumulated metric values for grouped re-aggregation.
struct GroupedMetricAccumulators {
    int_accumulators: Vec<Vec<i64>>,
    float_accumulators: Vec<Vec<f64>>,
    binary_accumulators: Vec<Vec<Vec<u8>>>,
    is_hll_metric: Vec<bool>,
}

impl GroupedMetricAccumulators {
    fn new(num_metrics: usize) -> Self {
        Self {
            int_accumulators: vec![Vec::new(); num_metrics],
            float_accumulators: vec![Vec::new(); num_metrics],
            binary_accumulators: vec![Vec::new(); num_metrics],
            is_hll_metric: vec![false; num_metrics],
        }
    }

    /// Accumulate metric values for one group's row indices.
    fn accumulate_group(
        &mut self,
        batch: &RecordBatch,
        num_gb: usize,
        aggregates: &[AggregateExpr],
        row_indices: &[usize],
    ) -> Result<()> {
        for (m_idx, agg) in aggregates.iter().enumerate() {
            let col_idx = num_gb + m_idx;
            let col = batch.column(col_idx);
            let dt = col.data_type();

            match dt {
                DataType::Int64 if agg.function != AggFunction::DistinctCountHll => {
                    let arr = col
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .context("expected Int64Array for metric column")?;
                    let merged = merge_i64_values(arr, row_indices, agg.function);
                    self.int_accumulators[m_idx].push(merged);
                }
                DataType::Float64 => {
                    let arr = col
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .context("expected Float64Array for metric column")?;
                    let merged = merge_f64_values(arr, row_indices, agg.function);
                    self.float_accumulators[m_idx].push(merged);
                }
                DataType::Binary if agg.function == AggFunction::DistinctCountHll => {
                    let arr = col
                        .as_any()
                        .downcast_ref::<BinaryArray>()
                        .context("expected BinaryArray for DistinctCountHll metric")?;
                    let merged_sketch = merge_hll_sketches(arr, row_indices)?;
                    self.binary_accumulators[m_idx].push(merged_sketch);
                    self.is_hll_metric[m_idx] = true;
                }
                _ if agg.function == AggFunction::DistinctCountHll => {
                    bail!("expected Binary column for DistinctCountHll metric, got {dt}");
                }
                other => {
                    bail!("unexpected metric type in re-aggregation: {other}");
                }
            }
        }
        Ok(())
    }

    /// Build the output metric columns and schema fields.
    ///
    /// HLL metrics are output as `Binary` (serialized sketches) so that
    /// downstream re-aggregation can merge them. The final conversion
    /// to `Int64` cardinality happens in `finalize_hll_columns`.
    fn into_columns_and_fields(
        self,
        batch: &RecordBatch,
        num_gb: usize,
        num_metrics: usize,
    ) -> Result<(Vec<ArrayRef>, Vec<Field>)> {
        let batch_schema = batch.schema();
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(num_metrics);
        let mut fields: Vec<Field> = Vec::with_capacity(num_metrics);

        for (m_idx, &is_hll) in self.is_hll_metric.iter().enumerate().take(num_metrics) {
            let source_field = batch_schema.field(num_gb + m_idx);
            if is_hll {
                fields.push(Field::new(
                    source_field.name(),
                    DataType::Binary,
                    source_field.is_nullable(),
                ));
                let refs: Vec<&[u8]> = self.binary_accumulators[m_idx]
                    .iter()
                    .map(Vec::as_slice)
                    .collect();
                columns.push(Arc::new(BinaryArray::from(refs)));
            } else {
                let col_idx = num_gb + m_idx;
                let dt = batch.column(col_idx).data_type();
                fields.push(source_field.clone());
                match dt {
                    DataType::Int64 => {
                        columns.push(Arc::new(Int64Array::from(
                            self.int_accumulators[m_idx].clone(),
                        )));
                    }
                    DataType::Float64 => {
                        columns.push(Arc::new(Float64Array::from(
                            self.float_accumulators[m_idx].clone(),
                        )));
                    }
                    other => {
                        bail!("unexpected metric type building output: {other}");
                    }
                }
            }
        }

        Ok((columns, fields))
    }
}

/// Re-aggregate a concatenated batch, merging rows with matching GROUP BY keys.
fn reaggregate_grouped(batch: &RecordBatch, request: &AggregationRequest) -> Result<RecordBatch> {
    let num_gb = request.group_by.len();
    let num_rows = batch.num_rows();

    // Build group key → list of row indices.
    let mut groups: HashMap<Vec<String>, Vec<usize>> = HashMap::new();
    let gb_columns: Vec<&dyn Array> = (0..num_gb).map(|i| batch.column(i).as_ref()).collect();

    for row in 0..num_rows {
        let key: Vec<String> = gb_columns
            .iter()
            .map(|col| extract_string_value(*col, row))
            .collect::<Result<Vec<_>>>()?;
        groups.entry(key).or_default().push(row);
    }

    // Sort group keys for deterministic output.
    let mut sorted_keys: Vec<Vec<String>> = groups.keys().cloned().collect();
    sorted_keys.sort();

    let out_rows = sorted_keys.len();
    let num_metrics = request.aggregates.len();
    let mut gb_builders: Vec<Vec<String>> = vec![Vec::with_capacity(out_rows); num_gb];
    let mut accumulators = GroupedMetricAccumulators::new(num_metrics);

    for key in &sorted_keys {
        let row_indices = &groups[key];
        for (g, val) in key.iter().enumerate() {
            gb_builders[g].push(val.clone());
        }
        accumulators.accumulate_group(batch, num_gb, &request.aggregates, row_indices)?;
    }

    // Build output columns.
    let mut all_columns: Vec<ArrayRef> = Vec::with_capacity(num_gb + num_metrics);
    for gb_col in &gb_builders {
        all_columns.push(Arc::new(StringArray::from(gb_col.clone())));
    }

    let (metric_columns, metric_fields) =
        accumulators.into_columns_and_fields(batch, num_gb, num_metrics)?;
    all_columns.extend(metric_columns);

    // Build output schema: Utf8 for group-by, then metric fields.
    let batch_schema = batch.schema();
    let mut out_fields: Vec<Field> = Vec::with_capacity(num_gb + num_metrics);
    for i in 0..num_gb {
        let source = batch_schema.field(i);
        out_fields.push(Field::new(
            source.name(),
            DataType::Utf8,
            source.is_nullable(),
        ));
    }
    out_fields.extend(metric_fields);

    let out_schema = Arc::new(Schema::new(out_fields));
    RecordBatch::try_new(out_schema, all_columns)
        .context("failed to build reaggregate_grouped result")
}

/// Extract a string value from a column that may be `Utf8` or `Utf8View`.
fn extract_string_value(col: &dyn Array, row: usize) -> Result<String> {
    match col.data_type() {
        DataType::Utf8 => {
            let arr = col.as_string::<i32>();
            Ok(arr.value(row).to_owned())
        }
        DataType::Utf8View => {
            let arr = col.as_string_view();
            Ok(arr.value(row).to_owned())
        }
        other => bail!("expected Utf8 or Utf8View for group-by column, got {other}"),
    }
}

/// Merge an entire metric column into a single scalar by applying the
/// aggregate function across all values.
fn merge_metric_column(col: &dyn Array, func: AggFunction) -> Result<ArrayRef> {
    match col.data_type() {
        DataType::Int64 => {
            let arr = col
                .as_any()
                .downcast_ref::<Int64Array>()
                .context("expected Int64Array for metric column")?;
            let indices: Vec<usize> = (0..arr.len()).collect();
            Ok(Arc::new(Int64Array::from(vec![merge_i64_values(
                arr, &indices, func,
            )])))
        }
        DataType::Float64 => {
            let arr = col
                .as_any()
                .downcast_ref::<Float64Array>()
                .context("expected Float64Array for metric column")?;
            let indices: Vec<usize> = (0..arr.len()).collect();
            Ok(Arc::new(Float64Array::from(vec![merge_f64_values(
                arr, &indices, func,
            )])))
        }
        DataType::Binary if func == AggFunction::DistinctCountHll => {
            let arr = col
                .as_any()
                .downcast_ref::<BinaryArray>()
                .context("expected BinaryArray for DistinctCountHll metric column")?;
            let indices: Vec<usize> = (0..arr.len()).collect();
            let merged = merge_hll_sketches(arr, &indices)?;
            Ok(Arc::new(BinaryArray::from(vec![merged.as_slice()])))
        }
        other => bail!("unexpected metric type in re-aggregation: {other}"),
    }
}

/// Merge selected i64 values from an array using the given aggregate function.
fn merge_i64_values(arr: &Int64Array, indices: &[usize], func: AggFunction) -> i64 {
    let mut acc = match func {
        AggFunction::Sum | AggFunction::Count => 0i64,
        AggFunction::Min => i64::MAX,
        AggFunction::Max => i64::MIN,
        AggFunction::DistinctCountHll => unreachable!("HLL metrics are always Binary"),
    };
    for &i in indices {
        let v = arr.value(i);
        match func {
            AggFunction::Sum | AggFunction::Count => acc += v,
            AggFunction::Min => {
                if v < acc {
                    acc = v;
                }
            }
            AggFunction::Max => {
                if v > acc {
                    acc = v;
                }
            }
            AggFunction::DistinctCountHll => unreachable!("HLL metrics are always Binary"),
        }
    }
    acc
}

/// Merge selected f64 values from an array using the given aggregate function.
fn merge_f64_values(arr: &Float64Array, indices: &[usize], func: AggFunction) -> f64 {
    let mut acc = match func {
        AggFunction::Sum | AggFunction::Count => 0.0f64,
        AggFunction::Min => f64::INFINITY,
        AggFunction::Max => f64::NEG_INFINITY,
        AggFunction::DistinctCountHll => unreachable!("HLL metrics are always Binary"),
    };
    for &i in indices {
        let v = arr.value(i);
        match func {
            AggFunction::Sum | AggFunction::Count => acc += v,
            AggFunction::Min => {
                if v < acc {
                    acc = v;
                }
            }
            AggFunction::Max => {
                if v > acc {
                    acc = v;
                }
            }
            AggFunction::DistinctCountHll => unreachable!("HLL metrics are always Binary"),
        }
    }
    acc
}

/// Merge HLL sketches from selected rows into a single serialized sketch.
///
/// Returns serialized bytes so the result can be re-merged with sketches
/// from other segments. Final cardinality evaluation happens in
/// `finalize_hll_columns`.
fn merge_hll_sketches(arr: &BinaryArray, indices: &[usize]) -> Result<Vec<u8>> {
    let first_idx = *indices
        .first()
        .context("cannot merge HLL with empty index list")?;
    let first_bytes = arr.value(first_idx);
    let mut merged =
        HyperLogLog::deserialize(first_bytes).context("failed to deserialize HLL sketch")?;

    for &i in &indices[1..] {
        let bytes = arr.value(i);
        let sketch = HyperLogLog::deserialize(bytes).context("failed to deserialize HLL sketch")?;
        merged
            .merge(&sketch)
            .context("failed to merge HLL sketches")?;
    }

    Ok(merged.serialize())
}

// ─── Conversions ─────────────────────────────────────────────────────────

impl From<AggFunction> for AggregationFunction {
    fn from(value: AggFunction) -> Self {
        match value {
            AggFunction::Sum => Self::Sum,
            AggFunction::Count => Self::Count,
            AggFunction::Min => Self::Min,
            AggFunction::Max => Self::Max,
            AggFunction::DistinctCountHll => Self::DistinctCountHll,
        }
    }
}

impl From<AggregationFunction> for AggFunction {
    fn from(value: AggregationFunction) -> Self {
        match value {
            AggregationFunction::Sum => Self::Sum,
            AggregationFunction::Count => Self::Count,
            AggregationFunction::Min => Self::Min,
            AggregationFunction::Max => Self::Max,
            AggregationFunction::DistinctCountHll => Self::DistinctCountHll,
        }
    }
}

// ─── Bitmap filtering ────────────────────────────────────────────────────

/// Filter a list of `RecordBatch`es using a validity bitmap.
///
/// Each bit in the bitmap corresponds to a global row index across all
/// batches (batch 0 rows 0..N, batch 1 rows N..N+M, etc.). Only rows
/// whose bit is set are retained. Empty batches are dropped.
///
/// Shared by both `MutableSegment` and `ParquetSegment` for upsert
/// validity filtering.
pub fn filter_batches_by_bitmap(
    batches: &[RecordBatch],
    bitmap: &roaring::RoaringBitmap,
) -> Result<Vec<RecordBatch>> {
    use datafusion::arrow::array::BooleanArray;
    use datafusion::arrow::compute;

    let mut result = Vec::with_capacity(batches.len());
    let mut global_offset: u32 = 0;

    for batch in batches {
        let num_rows =
            u32::try_from(batch.num_rows()).context("batch row count exceeds u32::MAX")?;

        let mut keep = vec![false; batch.num_rows()];
        let mut any_valid = false;
        for i in 0..num_rows {
            if bitmap.contains(global_offset + i) {
                keep[i as usize] = true;
                any_valid = true;
            }
        }

        if any_valid {
            let bool_array = BooleanArray::from(keep);
            let filtered = compute::filter_record_batch(batch, &bool_array)
                .context("failed to filter batch by validity bitmap")?;
            if filtered.num_rows() > 0 {
                result.push(filtered);
            }
        }

        global_offset += num_rows;
    }

    Ok(result)
}

// ─── Tests ───────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aggregation_request_construction() {
        let request = AggregationRequest {
            group_by: vec!["country".to_owned(), "city".to_owned()],
            aggregates: vec![
                AggregateExpr {
                    column: "revenue".to_owned(),
                    function: AggFunction::Sum,
                },
                AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                },
            ],
            predicates: vec![EqualityPredicate {
                column: "device".to_owned(),
                value: "mobile".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        assert_eq!(
            request.group_by.len(),
            2,
            "should have two group-by columns"
        );
        assert_eq!(
            request.group_by[0], "country",
            "first group-by should be country"
        );
        assert_eq!(
            request.group_by[1], "city",
            "second group-by should be city"
        );

        assert_eq!(
            request.aggregates.len(),
            2,
            "should have two aggregate expressions"
        );
        assert_eq!(
            request.aggregates[0].column, "revenue",
            "first aggregate column should be revenue"
        );
        assert_eq!(
            request.aggregates[0].function,
            AggFunction::Sum,
            "first aggregate function should be Sum"
        );
        assert_eq!(
            request.aggregates[1].column, "*",
            "second aggregate column should be wildcard"
        );
        assert_eq!(
            request.aggregates[1].function,
            AggFunction::Count,
            "second aggregate function should be Count"
        );

        assert_eq!(request.predicates.len(), 1, "should have one predicate");
        assert_eq!(
            request.predicates[0].column, "device",
            "predicate column should be device"
        );
        assert_eq!(
            request.predicates[0].value, "mobile",
            "predicate value should be mobile"
        );
    }

    #[test]
    fn agg_function_round_trip_to_star_tree_config() {
        let variants = [
            AggFunction::Sum,
            AggFunction::Count,
            AggFunction::Min,
            AggFunction::Max,
            AggFunction::DistinctCountHll,
        ];

        for original in variants {
            let config_func: AggregationFunction = original.into();
            let round_tripped: AggFunction = config_func.into();
            assert_eq!(
                original, round_tripped,
                "AggFunction::{original:?} should survive round-trip through AggregationFunction"
            );
        }
    }

    #[test]
    fn aggregation_function_round_trip_to_agg_function() {
        let variants = [
            AggregationFunction::Sum,
            AggregationFunction::Count,
            AggregationFunction::Min,
            AggregationFunction::Max,
            AggregationFunction::DistinctCountHll,
        ];

        for original in variants {
            let agg_func: AggFunction = original.into();
            let round_tripped: AggregationFunction = agg_func.into();
            assert_eq!(
                original, round_tripped,
                "AggregationFunction::{original:?} should survive round-trip through AggFunction"
            );
        }
    }

    #[test]
    fn agg_function_mapping_correctness() {
        // Verify each variant maps to the expected counterpart.
        assert_eq!(
            AggregationFunction::from(AggFunction::Sum),
            AggregationFunction::Sum
        );
        assert_eq!(
            AggregationFunction::from(AggFunction::Count),
            AggregationFunction::Count
        );
        assert_eq!(
            AggregationFunction::from(AggFunction::Min),
            AggregationFunction::Min
        );
        assert_eq!(
            AggregationFunction::from(AggFunction::Max),
            AggregationFunction::Max
        );
    }

    // ─── reaggregate tests ─────────────────────────────────────────────

    /// Helper to build a simple metric-only batch (no GROUP BY columns).
    fn make_metric_batch(sum_vals: &[i64], count_vals: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("sum(revenue)", DataType::Int64, true),
            Field::new("count(Int64(1))", DataType::Int64, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(sum_vals.to_vec())),
                Arc::new(Int64Array::from(count_vals.to_vec())),
            ],
        )
        .unwrap()
    }

    /// Helper to build a grouped batch (GROUP BY country + metric columns).
    fn make_grouped_batch(countries: &[&str], sum_vals: &[i64], count_vals: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new("sum(revenue)", DataType::Int64, true),
            Field::new("count(Int64(1))", DataType::Int64, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(
                    countries.iter().copied().collect::<Vec<&str>>(),
                )),
                Arc::new(Int64Array::from(sum_vals.to_vec())),
                Arc::new(Int64Array::from(count_vals.to_vec())),
            ],
        )
        .unwrap()
    }

    fn total_request() -> AggregationRequest {
        AggregationRequest {
            group_by: vec![],
            aggregates: vec![
                AggregateExpr {
                    column: "revenue".to_owned(),
                    function: AggFunction::Sum,
                },
                AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                },
            ],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        }
    }

    fn grouped_request() -> AggregationRequest {
        AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![
                AggregateExpr {
                    column: "revenue".to_owned(),
                    function: AggFunction::Sum,
                },
                AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                },
            ],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        }
    }

    #[test]
    fn reaggregate_total_sums_across_batches() {
        // Batch 1: sum(revenue)=100, count(*)=5
        // Batch 2: sum(revenue)=250, count(*)=10
        // Expected: sum(revenue)=350, count(*)=15
        let b1 = make_metric_batch(&[100], &[5]);
        let b2 = make_metric_batch(&[250], &[10]);

        let result = reaggregate(&[b1, b2], &total_request()).unwrap();

        assert_eq!(
            result.num_rows(),
            1,
            "total aggregation should produce one row"
        );
        assert_eq!(result.num_columns(), 2, "should have two metric columns");

        let sum_col = result
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum column should be Int64");
        assert_eq!(
            sum_col.value(0),
            350,
            "sum(revenue) should be 100 + 250 = 350"
        );

        let count_col = result
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be Int64");
        assert_eq!(count_col.value(0), 15, "count(*) should be 5 + 10 = 15");
    }

    #[test]
    fn reaggregate_grouped_merges_matching_keys() {
        // Batch 1: US→(100, 5), UK→(50, 3)
        // Batch 2: US→(200, 10), DE→(80, 4)
        // Expected after merge: DE→(80, 4), UK→(50, 3), US→(300, 15)  (sorted)
        let b1 = make_grouped_batch(&["US", "UK"], &[100, 50], &[5, 3]);
        let b2 = make_grouped_batch(&["US", "DE"], &[200, 80], &[10, 4]);

        let result = reaggregate(&[b1, b2], &grouped_request()).unwrap();

        assert_eq!(result.num_rows(), 3, "should have 3 distinct groups");
        assert_eq!(
            result.num_columns(),
            3,
            "should have 1 group-by + 2 metrics"
        );

        let country_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country column should be StringArray");
        assert_eq!(country_col.value(0), "DE", "first group should be DE");
        assert_eq!(country_col.value(1), "UK", "second group should be UK");
        assert_eq!(country_col.value(2), "US", "third group should be US");

        let sum_col = result
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum column should be Int64");
        assert_eq!(sum_col.value(0), 80, "DE sum(revenue) should be 80");
        assert_eq!(sum_col.value(1), 50, "UK sum(revenue) should be 50");
        assert_eq!(
            sum_col.value(2),
            300,
            "US sum(revenue) should be 100 + 200 = 300"
        );

        let count_col = result
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be Int64");
        assert_eq!(count_col.value(0), 4, "DE count(*) should be 4");
        assert_eq!(count_col.value(1), 3, "UK count(*) should be 3");
        assert_eq!(count_col.value(2), 15, "US count(*) should be 5 + 10 = 15");
    }

    #[test]
    fn reaggregate_single_batch_returns_unchanged() {
        let batch = make_metric_batch(&[42], &[7]);
        let result = reaggregate(&[batch], &total_request()).unwrap();

        assert_eq!(result.num_rows(), 1, "single batch should return as-is");
        assert_eq!(result.num_columns(), 2, "column count should match");

        let sum_col = result
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum column should be Int64");
        assert_eq!(sum_col.value(0), 42, "value should be unchanged");

        let count_col = result
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be Int64");
        assert_eq!(count_col.value(0), 7, "value should be unchanged");
    }

    #[test]
    fn reaggregate_empty_batches_returns_empty() {
        let result = reaggregate(&[], &total_request()).unwrap();
        assert_eq!(result.num_rows(), 0, "empty input should produce zero rows");
        assert_eq!(
            result.num_columns(),
            2,
            "empty result should still have the correct number of columns"
        );
    }

    // ─── project_batches_for_hll tests ────────────────────────────────

    fn hll_request(group_by: Vec<&str>, hll_columns: Vec<&str>) -> AggregationRequest {
        AggregationRequest {
            group_by: group_by.into_iter().map(String::from).collect(),
            aggregates: hll_columns
                .into_iter()
                .map(|col| AggregateExpr {
                    column: col.to_owned(),
                    function: AggFunction::DistinctCountHll,
                })
                .collect(),
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        }
    }

    #[test]
    fn project_batches_for_hll_selects_correct_columns() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, false),
            Field::new("b", DataType::Int64, false),
            Field::new("c", DataType::Utf8, false),
            Field::new("d", DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["x", "y"])),
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["p", "q"])),
                Arc::new(Float64Array::from(vec![1.0, 2.0])),
            ],
        )
        .unwrap();

        let request = hll_request(vec!["a"], vec!["c"]);
        let projected = project_batches_for_hll(&[batch], &request).unwrap();

        assert_eq!(projected.len(), 1, "should return one projected batch");
        let proj = &projected[0];
        assert_eq!(
            proj.num_columns(),
            2,
            "projected batch should have 2 columns (a, c)"
        );
        assert_eq!(
            proj.schema().field(0).name(),
            "a",
            "first projected column should be 'a'"
        );
        assert_eq!(
            proj.schema().field(1).name(),
            "c",
            "second projected column should be 'c'"
        );
        assert_eq!(proj.num_rows(), 2, "row count should be preserved");
    }

    #[test]
    fn project_batches_for_hll_empty_input_returns_empty() {
        let request = hll_request(vec!["a"], vec!["c"]);
        let projected = project_batches_for_hll(&[], &request).unwrap();
        assert!(
            projected.is_empty(),
            "empty input batches should produce empty output"
        );
    }

    #[test]
    fn project_batches_for_hll_missing_column_returns_error() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["x"])),
                Arc::new(Int64Array::from(vec![1])),
            ],
        )
        .unwrap();

        // Request column "c" which does not exist in the batch.
        let request = hll_request(vec!["a"], vec!["c"]);
        let result = project_batches_for_hll(&[batch], &request);

        assert!(result.is_err(), "should return an error for missing column");
        let err_msg = format!("{}", result.unwrap_err());
        assert!(
            err_msg.contains("HLL projection: column 'c' not found in batch schema"),
            "error message should identify the missing column, got: {err_msg}"
        );
    }

    // ─── hll_column_names tests ───────────────────────────────────────

    #[test]
    fn hll_column_names_deduplicates_overlap() {
        // When a group-by column is also an HLL metric column, it should
        // appear only once.
        let request = AggregationRequest {
            group_by: vec!["user_id".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "user_id".to_owned(),
                function: AggFunction::DistinctCountHll,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let names = hll_column_names(&request);
        assert_eq!(
            names,
            vec!["user_id"],
            "duplicated column should appear only once"
        );
    }

    // ─── is_metadata_count_star tests ─────────────────────────────────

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

    #[test]
    fn metadata_count_star_true_for_unfiltered_count_star() {
        assert!(
            is_metadata_count_star(&count_star_request()),
            "unfiltered COUNT(*) with no group-by should match"
        );
    }

    #[test]
    fn metadata_count_star_false_with_where_predicate() {
        let mut req = count_star_request();
        req.predicates.push(EqualityPredicate {
            column: "country".to_owned(),
            value: "US".to_owned(),
        });
        assert!(
            !is_metadata_count_star(&req),
            "COUNT(*) with WHERE predicate should NOT match"
        );
    }

    #[test]
    fn metadata_count_star_false_with_group_by() {
        let mut req = count_star_request();
        req.group_by.push("country".to_owned());
        assert!(
            !is_metadata_count_star(&req),
            "COUNT(*) with GROUP BY should NOT match"
        );
    }

    #[test]
    fn metadata_count_star_false_for_sum() {
        let req = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "revenue".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };
        assert!(!is_metadata_count_star(&req), "SUM(x) should NOT match");
    }

    #[test]
    fn metadata_count_star_false_for_count_column() {
        let req = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "user_id".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };
        assert!(
            !is_metadata_count_star(&req),
            "COUNT(column) should NOT match — only COUNT(*) qualifies"
        );
    }

    #[test]
    fn metadata_count_star_false_for_multiple_aggregates() {
        let req = AggregationRequest {
            group_by: vec![],
            aggregates: vec![
                AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                },
                AggregateExpr {
                    column: "revenue".to_owned(),
                    function: AggFunction::Sum,
                },
            ],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };
        assert!(
            !is_metadata_count_star(&req),
            "multiple aggregates should NOT match"
        );
    }

    #[test]
    fn metadata_count_star_false_with_range_predicate() {
        let mut req = count_star_request();
        req.range_predicates.push(RangePredicate {
            column: "date".to_owned(),
            lower: Some("2026-01-01".to_owned()),
            lower_inclusive: true,
            upper: None,
            upper_inclusive: false,
        });
        assert!(
            !is_metadata_count_star(&req),
            "COUNT(*) with range predicate should NOT match"
        );
    }

    #[test]
    fn metadata_count_star_false_with_exclusion_predicate() {
        let mut req = count_star_request();
        req.exclusion_predicates.push(ExclusionPredicate {
            column: "country".to_owned(),
            values: vec!["US".to_owned()],
        });
        assert!(
            !is_metadata_count_star(&req),
            "COUNT(*) with exclusion predicate should NOT match"
        );
    }

    // ─── compute_hll_sketches_for_scan tests ─────────────────────────

    #[test]
    fn hll_scan_dedup_no_group_by() {
        // 6 rows with 3 unique values — dedup should produce HLL count of 3.
        let schema = Arc::new(Schema::new(vec![Field::new(
            "session_id",
            DataType::Utf8,
            false,
        )]));
        let raw_batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![
                "a", "b", "a", "c", "b", "a",
            ]))],
        )
        .unwrap();

        // base_batch: 1 row for the no-GROUP-BY result (dummy Int64 column
        // that would normally hold DataFusion's COUNT — not used for HLL).
        let base_schema = Arc::new(Schema::new(vec![Field::new(
            "count(Int64(1))",
            DataType::Int64,
            true,
        )]));
        let base_batch =
            RecordBatch::try_new(base_schema, vec![Arc::new(Int64Array::from(vec![6]))]).unwrap();

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "session_id".to_owned(),
                function: AggFunction::DistinctCountHll,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let result = compute_hll_sketches_for_scan(&[raw_batch], &base_batch, &request).unwrap();

        assert_eq!(result.num_rows(), 1, "no-GROUP-BY should produce one row");
        assert_eq!(
            *result.schema().field(0).data_type(),
            DataType::Binary,
            "HLL column should be Binary type"
        );

        let hll_col = result
            .column(0)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("HLL column should downcast to BinaryArray");
        let sketch =
            crate::hll::HyperLogLog::deserialize(hll_col.value(0)).expect("deserialize sketch");
        assert_eq!(
            sketch.count(),
            3,
            "HLL sketch should report 3 unique values (a, b, c)"
        );
    }

    #[test]
    fn hll_scan_dedup_with_group_by() {
        // Raw data: tenant x has sessions [a, a, c], tenant y has sessions [b, b, b].
        let raw_schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, false),
            Field::new("session_id", DataType::Utf8, false),
        ]));
        let raw_batch = RecordBatch::try_new(
            raw_schema,
            vec![
                Arc::new(StringArray::from(vec!["x", "x", "y", "x", "y", "y"])),
                Arc::new(StringArray::from(vec!["a", "a", "b", "c", "b", "b"])),
            ],
        )
        .unwrap();

        // base_batch: 2 rows with GROUP BY column "tenant" and a dummy COUNT column.
        // The function reads group-by columns from base_batch to determine output
        // row ordering, and non-HLL aggregates from their positional index.
        let base_schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, true),
            Field::new("count(Int64(1))", DataType::Int64, true),
        ]));
        let base_batch = RecordBatch::try_new(
            base_schema,
            vec![
                Arc::new(StringArray::from(vec!["x", "y"])),
                Arc::new(Int64Array::from(vec![3, 3])),
            ],
        )
        .unwrap();

        let request = AggregationRequest {
            group_by: vec!["tenant".to_owned()],
            aggregates: vec![
                AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                },
                AggregateExpr {
                    column: "session_id".to_owned(),
                    function: AggFunction::DistinctCountHll,
                },
            ],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let result = compute_hll_sketches_for_scan(&[raw_batch], &base_batch, &request).unwrap();

        assert_eq!(result.num_rows(), 2, "should have 2 grouped rows");

        // Column layout: [tenant, count(*), distinctcounthll(session_id)]
        // The COUNT column is taken from base_batch; the HLL column is computed.
        let hll_col = result
            .column(2)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("HLL column should downcast to BinaryArray");

        // Tenant "x": unique sessions are {a, c} => 2
        let sketch_x =
            crate::hll::HyperLogLog::deserialize(hll_col.value(0)).expect("deserialize x");
        assert_eq!(
            sketch_x.count(),
            2,
            "tenant 'x' should have 2 unique sessions (a, c)"
        );

        // Tenant "y": unique sessions are {b} => 1
        let sketch_y =
            crate::hll::HyperLogLog::deserialize(hll_col.value(1)).expect("deserialize y");
        assert_eq!(
            sketch_y.count(),
            1,
            "tenant 'y' should have 1 unique session (b)"
        );
    }

    #[test]
    fn hll_scan_dedup_all_nulls() {
        // All values are null — HLL sketch should be empty (count = 0).
        let schema = Arc::new(Schema::new(vec![Field::new(
            "session_id",
            DataType::Utf8,
            true,
        )]));
        let raw_batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![None::<&str>, None, None]))],
        )
        .unwrap();

        let base_schema = Arc::new(Schema::new(vec![Field::new(
            "count(Int64(1))",
            DataType::Int64,
            true,
        )]));
        let base_batch =
            RecordBatch::try_new(base_schema, vec![Arc::new(Int64Array::from(vec![3]))]).unwrap();

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "session_id".to_owned(),
                function: AggFunction::DistinctCountHll,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let result = compute_hll_sketches_for_scan(&[raw_batch], &base_batch, &request).unwrap();

        assert_eq!(result.num_rows(), 1, "no-GROUP-BY should produce one row");

        let hll_col = result
            .column(0)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("HLL column should downcast to BinaryArray");
        let sketch =
            crate::hll::HyperLogLog::deserialize(hll_col.value(0)).expect("deserialize sketch");
        assert_eq!(
            sketch.count(),
            0,
            "all-null input should produce an empty HLL sketch with count 0"
        );
    }
}
