use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::{
    SortColumn, SortOptions, concat_batches, lexsort_to_indices, take,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;

use super::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use super::dictionary::{DimensionDictionary, EncodedDimensions, encode_dimensions};
use crate::hll::{self, HyperLogLog};

/// Result of the sort-and-aggregate phase of star-tree construction.
///
/// Contains the aggregated `RecordBatch` with one row per unique dimension
/// combination, plus the dimension dictionaries used for encoding.
#[derive(Debug)]
pub struct AggregatedResult {
    /// The aggregated `RecordBatch`. Schema:
    /// - For each dimension (in split order): `Int32` (dictionary-encoded ID)
    /// - For each metric aggregation: named `{column}_{function}`
    ///   (e.g. `revenue_SUM`, `*_COUNT`)
    pub batch: RecordBatch,

    /// One dictionary per dimension column, in split order.
    pub dictionaries: Vec<DimensionDictionary>,
}

/// Determines the output `DataType` for a given aggregation function applied
/// to a source column type. All integer types widen to `Int64`, all float
/// types widen to `Float64`, and `COUNT` always produces `Int64`.
const fn output_data_type(func: AggregationFunction, source_type: &DataType) -> DataType {
    match func {
        AggregationFunction::Count => DataType::Int64,
        AggregationFunction::DistinctCountHll => DataType::Binary,
        AggregationFunction::Sum | AggregationFunction::Min | AggregationFunction::Max => {
            match source_type {
                DataType::Float32 | DataType::Float64 => DataType::Float64,
                _ => DataType::Int64,
            }
        }
    }
}

/// Construct the metric output column name: `{column}_{FUNCTION}`.
fn metric_column_name(column: &str, func: AggregationFunction) -> String {
    let func_name = match func {
        AggregationFunction::Sum => "SUM",
        AggregationFunction::Count => "COUNT",
        AggregationFunction::Min => "MIN",
        AggregationFunction::Max => "MAX",
        AggregationFunction::DistinctCountHll => "DISTINCTCOUNTHLL",
    };
    format!("{column}_{func_name}")
}

/// A resolved metric aggregation: indices and types looked up once against the
/// concatenated batch schema, so we don't repeat schema lookups per row.
struct ResolvedMetric {
    /// Index of the source column in the concatenated batch (only meaningful
    /// for non-wildcard metrics; unused for `COUNT(*)`).
    source_col_idx: Option<usize>,

    /// Logical validity includes NULL dictionary values and the Null array type.
    count_nulls: Option<NullBuffer>,

    /// The aggregation function to apply.
    function: AggregationFunction,

    /// The output data type for this metric column.
    output_type: DataType,

    /// The output column name (e.g. `revenue_SUM`).
    output_name: String,
}

/// Accumulator for a single metric aggregation. Tracks the running
/// aggregate value across rows in a group.
enum MetricAccumulator {
    /// SUM/MIN/MAX on integer-typed source columns, outputting `Int64`.
    Int64 {
        value: i64,
        function: AggregationFunction,
    },
    /// SUM/MIN/MAX on float-typed source columns, outputting `Float64`.
    Float64 {
        value: f64,
        function: AggregationFunction,
    },
    /// COUNT — always `Int64`, counts rows.
    Count { value: i64 },
    /// `DistinctCountHll` — stores a `HyperLogLog` sketch, outputs `Binary`.
    Hll { sketch: HyperLogLog },
}

impl MetricAccumulator {
    fn new(function: AggregationFunction, output_type: &DataType) -> Self {
        match function {
            AggregationFunction::Count => Self::Count { value: 0 },
            AggregationFunction::DistinctCountHll => Self::Hll {
                sketch: HyperLogLog::new(hll::DEFAULT_LOG2M),
            },
            _ => match output_type {
                DataType::Float64 => Self::Float64 {
                    value: match function {
                        AggregationFunction::Sum => 0.0,
                        AggregationFunction::Min => f64::INFINITY,
                        AggregationFunction::Max => f64::NEG_INFINITY,
                        AggregationFunction::Count | AggregationFunction::DistinctCountHll => {
                            unreachable!()
                        }
                    },
                    function,
                },
                _ => Self::Int64 {
                    value: match function {
                        AggregationFunction::Sum => 0,
                        AggregationFunction::Min => i64::MAX,
                        AggregationFunction::Max => i64::MIN,
                        AggregationFunction::Count | AggregationFunction::DistinctCountHll => {
                            unreachable!()
                        }
                    },
                    function,
                },
            },
        }
    }

    /// Count all rows for COUNT(*), and only valid source values for COUNT(column).
    fn accumulate(
        &mut self,
        source_array: Option<&dyn Array>,
        row_idx: usize,
        count_nulls: Option<&NullBuffer>,
    ) -> Result<()> {
        match self {
            Self::Count { value } => {
                if count_nulls.is_none_or(|nulls| nulls.is_valid(row_idx)) {
                    *value += 1;
                }
            }
            Self::Hll { sketch } => {
                let arr = source_array.expect("HLL metric must have a source array");
                if arr.is_null(row_idx) {
                    return Ok(());
                }
                let str_val = hll::value_at_as_string(arr, row_idx);
                sketch.insert_value(&str_val);
            }
            Self::Int64 { value, function } => {
                let arr = source_array.expect("non-COUNT metric must have a source array");
                if arr.is_null(row_idx) {
                    return Ok(());
                }
                let raw = extract_i64(arr, row_idx)?;
                match function {
                    AggregationFunction::Sum => *value += raw,
                    AggregationFunction::Min => {
                        if raw < *value {
                            *value = raw;
                        }
                    }
                    AggregationFunction::Max => {
                        if raw > *value {
                            *value = raw;
                        }
                    }
                    AggregationFunction::Count | AggregationFunction::DistinctCountHll => {
                        unreachable!()
                    }
                }
            }
            Self::Float64 { value, function } => {
                let arr = source_array.expect("non-COUNT metric must have a source array");
                if arr.is_null(row_idx) {
                    return Ok(());
                }
                let raw = extract_f64(arr, row_idx);
                match function {
                    AggregationFunction::Sum => *value += raw,
                    AggregationFunction::Min => {
                        if raw < *value {
                            *value = raw;
                        }
                    }
                    AggregationFunction::Max => {
                        if raw > *value {
                            *value = raw;
                        }
                    }
                    AggregationFunction::Count | AggregationFunction::DistinctCountHll => {
                        unreachable!()
                    }
                }
            }
        }
        Ok(())
    }
}

/// Extract a value from any integer-typed Arrow array as `i64`.
fn extract_i64(array: &dyn Array, idx: usize) -> Result<i64> {
    let val = match array.data_type() {
        DataType::Int8 => i64::from(
            array
                .as_any()
                .downcast_ref::<Int8Array>()
                .expect("Int8Array")
                .value(idx),
        ),
        DataType::Int16 => i64::from(
            array
                .as_any()
                .downcast_ref::<Int16Array>()
                .expect("Int16Array")
                .value(idx),
        ),
        DataType::Int32 => i64::from(
            array
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("Int32Array")
                .value(idx),
        ),
        DataType::Int64 => array
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64Array")
            .value(idx),
        DataType::UInt8 => i64::from(
            array
                .as_any()
                .downcast_ref::<UInt8Array>()
                .expect("UInt8Array")
                .value(idx),
        ),
        DataType::UInt16 => i64::from(
            array
                .as_any()
                .downcast_ref::<UInt16Array>()
                .expect("UInt16Array")
                .value(idx),
        ),
        DataType::UInt32 => i64::from(
            array
                .as_any()
                .downcast_ref::<UInt32Array>()
                .expect("UInt32Array")
                .value(idx),
        ),
        DataType::UInt64 => {
            let v = array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("UInt64Array")
                .value(idx);
            i64::try_from(v).map_err(|_| {
                anyhow::anyhow!(
                    "UInt64 value {v} exceeds i64::MAX — cannot aggregate without data loss"
                )
            })?
        }
        other => bail!("extract_i64 called on unsupported type: {other}"),
    };
    Ok(val)
}

/// Extract a value from any float-typed Arrow array as `f64`.
fn extract_f64(array: &dyn Array, idx: usize) -> f64 {
    match array.data_type() {
        DataType::Float32 => f64::from(
            array
                .as_any()
                .downcast_ref::<Float32Array>()
                .expect("Float32Array")
                .value(idx),
        ),
        DataType::Float64 => array
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("Float64Array")
            .value(idx),
        other => panic!("extract_f64 called on unsupported type: {other}"),
    }
}

/// Sort and aggregate raw `RecordBatch`es according to the star-tree config.
///
/// This is Phase 1 of the star-tree construction algorithm:
///
/// 1. Dictionary-encodes all dimension columns using [`encode_dimensions`].
/// 2. Concatenates all encoded batches into a single batch.
/// 3. Sorts rows lexicographically by the dimension split order.
/// 4. Iterates sorted rows, merging consecutive rows with identical dimension
///    combinations by applying the configured aggregation functions.
/// 5. Returns an [`AggregatedResult`] containing the aggregated batch and
///    dimension dictionaries.
///
/// # Output schema
///
/// - For each dimension in split order: `Int32` column (dictionary-encoded ID)
/// - For each `(column, function)` pair in `metric_aggregations`:
///   - Column named `{column}_{FUNCTION}` (e.g. `revenue_SUM`, `*_COUNT`)
///   - `COUNT` → `Int64`
///   - `SUM` on int types → `Int64`, on float types → `Float64`
///   - `MIN`/`MAX` → `Int64` for int types, `Float64` for float types
///
/// # Errors
///
/// Returns an error if:
/// - The input batches or dimensions are empty
/// - A dimension column is not a `Utf8`/`StringArray`
/// - A metric column (except `"*"`) does not exist in the schema
/// - The concatenation or sorting operations fail
pub fn sort_and_aggregate(
    batches: &[RecordBatch],
    config: &StarTreeConfig,
) -> Result<AggregatedResult> {
    if batches.is_empty() {
        bail!("batches must not be empty");
    }

    // Step 1: Dictionary-encode dimension columns.
    let EncodedDimensions {
        dictionaries,
        batches: encoded_batches,
    } = encode_dimensions(batches, &config.dimensions_split_order)?;

    // Step 2: Concatenate all encoded batches into a single batch.
    let schema = encoded_batches[0].schema();
    let concatenated = concat_batches(&schema, &encoded_batches)
        .context("failed to concatenate encoded batches")?;

    let num_rows = concatenated.num_rows();
    if num_rows == 0 {
        bail!("no rows to aggregate");
    }

    // Step 3: Sort by dimension columns (lexicographic, ascending, nulls last).
    let sorted = sort_by_dimensions(&concatenated, &config.dimensions_split_order)?;

    // Step 4: Resolve metric columns against the sorted batch schema.
    let resolved_metrics =
        resolve_metrics(&sorted, &batches[0].schema(), &config.metric_aggregations)?;

    // Step 5: Aggregate consecutive rows with identical dimension values.
    let output = aggregate_sorted_rows(&sorted, &config.dimensions_split_order, &resolved_metrics)?;

    Ok(AggregatedResult {
        batch: output,
        dictionaries,
    })
}

/// Sort a `RecordBatch` by the given dimension columns in ascending order
/// (nulls last), returning a new reordered batch.
fn sort_by_dimensions(batch: &RecordBatch, dimensions: &[String]) -> Result<RecordBatch> {
    let sort_columns: Vec<SortColumn> = dimensions
        .iter()
        .map(|dim| {
            let col_idx = batch
                .schema()
                .index_of(dim)
                .with_context(|| format!("dimension '{dim}' not found in batch schema"))?;
            Ok(SortColumn {
                values: Arc::clone(batch.column(col_idx)),
                options: Some(SortOptions {
                    descending: false,
                    nulls_first: false,
                }),
            })
        })
        .collect::<Result<Vec<_>>>()?;

    let indices = lexsort_to_indices(&sort_columns, None).context("lexsort_to_indices failed")?;

    // Reorder every column according to the sort indices.
    let sorted_columns: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .map(|col| take(col.as_ref(), &indices, None).context("take failed during sort reorder"))
        .collect::<Result<Vec<_>>>()?;

    RecordBatch::try_new(batch.schema(), sorted_columns)
        .context("failed to construct sorted RecordBatch")
}

/// Resolve metric aggregations against the batch schemas, producing
/// `ResolvedMetric` entries with pre-computed column indices and types.
fn resolve_metrics(
    encoded: &RecordBatch,
    original_schema: &SchemaRef,
    metric_aggregations: &[MetricAggregation],
) -> Result<Vec<ResolvedMetric>> {
    let mut resolved = Vec::new();
    let encoded_schema = encoded.schema();
    let mut count_nulls = HashMap::new();

    for metric in metric_aggregations {
        for &func in &metric.functions {
            if metric.column == "*" {
                // COUNT(*): no source column needed.
                resolved.push(ResolvedMetric {
                    source_col_idx: None,
                    count_nulls: None,
                    function: func,
                    output_type: DataType::Int64,
                    output_name: metric_column_name(&metric.column, func),
                });
            } else {
                // Look up the source column in the encoded batch schema
                // (metric columns are passed through unchanged by encode_dimensions).
                let col_idx = encoded_schema.index_of(&metric.column).with_context(|| {
                    format!(
                        "metric column '{}' not found in batch schema",
                        metric.column
                    )
                })?;

                // Get the original data type to determine the output type.
                let original_field = original_schema
                    .field_with_name(&metric.column)
                    .with_context(|| {
                        format!(
                            "metric column '{}' not found in original schema",
                            metric.column
                        )
                    })?;

                let output_type = output_data_type(func, original_field.data_type());

                resolved.push(ResolvedMetric {
                    source_col_idx: Some(col_idx),
                    count_nulls: if func == AggregationFunction::Count {
                        count_nulls
                            .entry(col_idx)
                            .or_insert_with(|| encoded.column(col_idx).logical_nulls())
                            .clone()
                    } else {
                        None
                    },
                    function: func,
                    output_type,
                    output_name: metric_column_name(&metric.column, func),
                });
            }
        }
    }

    Ok(resolved)
}

/// Check whether two rows have identical dimension values.
fn dimensions_match(
    batch: &RecordBatch,
    dimensions: &[String],
    row_a: usize,
    row_b: usize,
) -> bool {
    for dim in dimensions {
        // We know dimensions are Int32 after encoding, so index_of is safe here.
        let col_idx = batch
            .schema()
            .index_of(dim)
            .expect("dimension column must exist in schema");
        let col = batch
            .column(col_idx)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("dimension column must be Int32 after encoding");

        if col.is_null(row_a) != col.is_null(row_b) {
            return false;
        }
        if !col.is_null(row_a) && col.value(row_a) != col.value(row_b) {
            return false;
        }
    }
    true
}

/// Aggregate the sorted batch by merging consecutive rows with identical
/// dimension values, applying the configured metric aggregations.
fn aggregate_sorted_rows(
    sorted: &RecordBatch,
    dimensions: &[String],
    resolved_metrics: &[ResolvedMetric],
) -> Result<RecordBatch> {
    let num_rows = sorted.num_rows();

    // Pre-compute dimension column indices.
    let dim_col_indices: Vec<usize> = dimensions
        .iter()
        .map(|d| {
            sorted
                .schema()
                .index_of(d)
                .expect("dimension column must exist")
        })
        .collect();

    // Builders for output columns: one Vec<i32> per dimension, one Vec per metric.
    let mut dim_builders: Vec<Vec<i32>> = vec![Vec::new(); dimensions.len()];
    let mut metric_builders: Vec<Vec<MetricOutputValue>> =
        resolved_metrics.iter().map(|_| Vec::new()).collect();

    // Pre-fetch source arrays for each resolved metric.
    let metric_source_arrays: Vec<Option<&dyn Array>> = resolved_metrics
        .iter()
        .map(|rm| rm.source_col_idx.map(|idx| sorted.column(idx).as_ref()))
        .collect();

    let mut group_start = 0;
    while group_start < num_rows {
        // Find the end of the current group (exclusive).
        let mut group_end = group_start + 1;
        while group_end < num_rows && dimensions_match(sorted, dimensions, group_start, group_end) {
            group_end += 1;
        }

        // Record dimension values from the first row of the group.
        for (i, &col_idx) in dim_col_indices.iter().enumerate() {
            let col = sorted
                .column(col_idx)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("dimension column must be Int32");
            dim_builders[i].push(col.value(group_start));
        }

        // Accumulate metrics across all rows in the group.
        for (m_idx, rm) in resolved_metrics.iter().enumerate() {
            let mut acc = MetricAccumulator::new(rm.function, &rm.output_type);
            for row in group_start..group_end {
                acc.accumulate(metric_source_arrays[m_idx], row, rm.count_nulls.as_ref())?;
            }
            metric_builders[m_idx].push(match acc {
                MetricAccumulator::Int64 { value, .. } | MetricAccumulator::Count { value } => {
                    MetricOutputValue::Int64(value)
                }
                MetricAccumulator::Float64 { value, .. } => MetricOutputValue::Float64(value),
                MetricAccumulator::Hll { sketch } => MetricOutputValue::Binary(sketch.serialize()),
            });
        }

        group_start = group_end;
    }

    // Build the output schema and arrays.
    let mut fields: Vec<Field> = Vec::with_capacity(dimensions.len() + resolved_metrics.len());
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(dimensions.len() + resolved_metrics.len());

    // Dimension columns.
    for (i, dim) in dimensions.iter().enumerate() {
        fields.push(Field::new(dim, DataType::Int32, false));
        columns.push(Arc::new(Int32Array::from(std::mem::take(
            &mut dim_builders[i],
        ))));
    }

    // Metric columns.
    for (m_idx, rm) in resolved_metrics.iter().enumerate() {
        fields.push(Field::new(&rm.output_name, rm.output_type.clone(), false));
        let values = std::mem::take(&mut metric_builders[m_idx]);
        let array: ArrayRef = match rm.output_type {
            DataType::Int64 => {
                let int_values: Vec<i64> = values
                    .into_iter()
                    .map(|v| match v {
                        MetricOutputValue::Int64(val) => val,
                        _ => unreachable!("type mismatch: expected Int64"),
                    })
                    .collect();
                Arc::new(Int64Array::from(int_values))
            }
            DataType::Float64 => {
                let float_values: Vec<f64> = values
                    .into_iter()
                    .map(|v| match v {
                        MetricOutputValue::Float64(val) => val,
                        _ => unreachable!("type mismatch: expected Float64"),
                    })
                    .collect();
                Arc::new(Float64Array::from(float_values))
            }
            DataType::Binary => {
                let binary_values: Vec<Vec<u8>> = values
                    .into_iter()
                    .map(|v| match v {
                        MetricOutputValue::Binary(val) => val,
                        _ => unreachable!("type mismatch: expected Binary"),
                    })
                    .collect();
                let refs: Vec<&[u8]> = binary_values.iter().map(Vec::as_slice).collect();
                Arc::new(BinaryArray::from(refs))
            }
            _ => unreachable!("output type must be Int64, Float64, or Binary"),
        };
        columns.push(array);
    }

    let output_schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(output_schema, columns)
        .context("failed to construct aggregated RecordBatch")
}

/// Tagged union for metric output values during accumulation.
enum MetricOutputValue {
    Int64(i64),
    Float64(f64),
    Binary(Vec<u8>),
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{AsArray, Float64Array, Int32Array, Int64Array};
    use datafusion::arrow::datatypes::{
        DataType, Field, Float64Type, Int32Type, Int64Type, Schema,
    };
    use datafusion::arrow::record_batch::RecordBatch;

    use super::*;
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

    /// Helper: build a schema with two string dimensions and two numeric metrics.
    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("revenue", DataType::Float64, false),
            Field::new("impressions", DataType::Int64, false),
        ]))
    }

    /// Helper: build a `RecordBatch` from raw slices.
    fn make_batch(
        countries: &[&str],
        cities: &[&str],
        revenues: &[f64],
        impressions: &[i64],
    ) -> RecordBatch {
        use datafusion::arrow::array::StringArray;

        RecordBatch::try_new(
            test_schema(),
            vec![
                Arc::new(StringArray::from(countries.to_vec())),
                Arc::new(StringArray::from(cities.to_vec())),
                Arc::new(Float64Array::from(revenues.to_vec())),
                Arc::new(Int64Array::from(impressions.to_vec())),
            ],
        )
        .expect("test batch should be valid")
    }

    /// Helper: standard config with SUM, COUNT, MIN, MAX on revenue and
    /// impressions, plus COUNT(*).
    fn full_config() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "revenue".to_owned(),
                    functions: vec![
                        AggregationFunction::Sum,
                        AggregationFunction::Count,
                        AggregationFunction::Min,
                        AggregationFunction::Max,
                    ],
                },
                MetricAggregation {
                    column: "impressions".to_owned(),
                    functions: vec![
                        AggregationFunction::Sum,
                        AggregationFunction::Count,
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
        }
    }

    // ─── Core acceptance test: 10 rows → 3 aggregated rows ──────────────

    #[test]
    fn ten_rows_three_unique_combos_aggregates_correctly() {
        // 10 rows with 3 unique (country, city) combos:
        //   (US, NYC)   — 4 rows
        //   (US, SF)    — 3 rows
        //   (DE, Berlin) — 3 rows
        let batch = make_batch(
            &["US", "US", "DE", "US", "DE", "US", "DE", "US", "US", "US"],
            &[
                "NYC", "SF", "Berlin", "NYC", "Berlin", "SF", "Berlin", "NYC", "NYC", "SF",
            ],
            &[
                100.0, 200.0, 300.0, 150.0, 250.0, 180.0, 350.0, 120.0, 130.0, 220.0,
            ],
            &[10, 20, 30, 15, 25, 18, 35, 12, 13, 22],
        );

        let config = full_config();
        let result =
            sort_and_aggregate(&[batch], &config).expect("sort_and_aggregate should succeed");

        assert_eq!(
            result.batch.num_rows(),
            3,
            "should have 3 aggregated rows for 3 unique dimension combos"
        );

        // After sorting by (country, city), the order should be:
        //   row 0: (DE, Berlin) — dictionary IDs: DE=0, Berlin=0
        //   row 1: (US, NYC)    — dictionary IDs: US=1, NYC=1
        //   row 2: (US, SF)     — dictionary IDs: US=1, SF=2

        let schema = result.batch.schema();

        // Verify schema column names.
        assert_eq!(schema.field(0).name(), "country");
        assert_eq!(schema.field(1).name(), "city");
        assert_eq!(schema.field(2).name(), "revenue_SUM");
        assert_eq!(schema.field(3).name(), "revenue_COUNT");
        assert_eq!(schema.field(4).name(), "revenue_MIN");
        assert_eq!(schema.field(5).name(), "revenue_MAX");
        assert_eq!(schema.field(6).name(), "impressions_SUM");
        assert_eq!(schema.field(7).name(), "impressions_COUNT");
        assert_eq!(schema.field(8).name(), "impressions_MIN");
        assert_eq!(schema.field(9).name(), "impressions_MAX");
        assert_eq!(schema.field(10).name(), "*_COUNT");

        // Verify dimension columns (Int32 dictionary-encoded IDs).
        let country_col = result.batch.column(0).as_primitive::<Int32Type>();
        let city_col = result.batch.column(1).as_primitive::<Int32Type>();

        // Country dict: DE=0, US=1
        assert_eq!(country_col.value(0), 0, "row 0 country should be DE=0");
        assert_eq!(country_col.value(1), 1, "row 1 country should be US=1");
        assert_eq!(country_col.value(2), 1, "row 2 country should be US=1");

        // City dict: Berlin=0, NYC=1, SF=2
        assert_eq!(city_col.value(0), 0, "row 0 city should be Berlin=0");
        assert_eq!(city_col.value(1), 1, "row 1 city should be NYC=1");
        assert_eq!(city_col.value(2), 2, "row 2 city should be SF=2");

        // ─── DE, Berlin: rows with revenue [300, 250, 350], impressions [30, 25, 35] ───
        let revenue_sum = result.batch.column(2).as_primitive::<Float64Type>();
        let revenue_count = result.batch.column(3).as_primitive::<Int64Type>();
        let revenue_min = result.batch.column(4).as_primitive::<Float64Type>();
        let revenue_max = result.batch.column(5).as_primitive::<Float64Type>();
        let impressions_sum = result.batch.column(6).as_primitive::<Int64Type>();
        let impressions_count = result.batch.column(7).as_primitive::<Int64Type>();
        let impressions_min = result.batch.column(8).as_primitive::<Int64Type>();
        let impressions_max = result.batch.column(9).as_primitive::<Int64Type>();
        let star_count = result.batch.column(10).as_primitive::<Int64Type>();

        // DE, Berlin: revenue [300, 250, 350] → SUM=900, COUNT=3, MIN=250, MAX=350
        assert!(
            (revenue_sum.value(0) - 900.0).abs() < f64::EPSILON,
            "DE,Berlin revenue SUM should be 900.0, got {}",
            revenue_sum.value(0)
        );
        assert_eq!(
            revenue_count.value(0),
            3,
            "DE,Berlin revenue COUNT should be 3"
        );
        assert!(
            (revenue_min.value(0) - 250.0).abs() < f64::EPSILON,
            "DE,Berlin revenue MIN should be 250.0, got {}",
            revenue_min.value(0)
        );
        assert!(
            (revenue_max.value(0) - 350.0).abs() < f64::EPSILON,
            "DE,Berlin revenue MAX should be 350.0, got {}",
            revenue_max.value(0)
        );

        // DE, Berlin: impressions [30, 25, 35] → SUM=90, COUNT=3, MIN=25, MAX=35
        assert_eq!(
            impressions_sum.value(0),
            90,
            "DE,Berlin impressions SUM should be 90"
        );
        assert_eq!(
            impressions_count.value(0),
            3,
            "DE,Berlin impressions COUNT should be 3"
        );
        assert_eq!(
            impressions_min.value(0),
            25,
            "DE,Berlin impressions MIN should be 25"
        );
        assert_eq!(
            impressions_max.value(0),
            35,
            "DE,Berlin impressions MAX should be 35"
        );
        assert_eq!(star_count.value(0), 3, "DE,Berlin *_COUNT should be 3");

        // ─── US, NYC: rows with revenue [100, 150, 120, 130], impressions [10, 15, 12, 13] ───
        assert!(
            (revenue_sum.value(1) - 500.0).abs() < f64::EPSILON,
            "US,NYC revenue SUM should be 500.0, got {}",
            revenue_sum.value(1)
        );
        assert_eq!(
            revenue_count.value(1),
            4,
            "US,NYC revenue COUNT should be 4"
        );
        assert!(
            (revenue_min.value(1) - 100.0).abs() < f64::EPSILON,
            "US,NYC revenue MIN should be 100.0, got {}",
            revenue_min.value(1)
        );
        assert!(
            (revenue_max.value(1) - 150.0).abs() < f64::EPSILON,
            "US,NYC revenue MAX should be 150.0, got {}",
            revenue_max.value(1)
        );
        assert_eq!(
            impressions_sum.value(1),
            50,
            "US,NYC impressions SUM should be 50"
        );
        assert_eq!(
            impressions_count.value(1),
            4,
            "US,NYC impressions COUNT should be 4"
        );
        assert_eq!(
            impressions_min.value(1),
            10,
            "US,NYC impressions MIN should be 10"
        );
        assert_eq!(
            impressions_max.value(1),
            15,
            "US,NYC impressions MAX should be 15"
        );
        assert_eq!(star_count.value(1), 4, "US,NYC *_COUNT should be 4");

        // ─── US, SF: rows with revenue [200, 180, 220], impressions [20, 18, 22] ───
        assert!(
            (revenue_sum.value(2) - 600.0).abs() < f64::EPSILON,
            "US,SF revenue SUM should be 600.0, got {}",
            revenue_sum.value(2)
        );
        assert_eq!(revenue_count.value(2), 3, "US,SF revenue COUNT should be 3");
        assert!(
            (revenue_min.value(2) - 180.0).abs() < f64::EPSILON,
            "US,SF revenue MIN should be 180.0, got {}",
            revenue_min.value(2)
        );
        assert!(
            (revenue_max.value(2) - 220.0).abs() < f64::EPSILON,
            "US,SF revenue MAX should be 220.0, got {}",
            revenue_max.value(2)
        );
        assert_eq!(
            impressions_sum.value(2),
            60,
            "US,SF impressions SUM should be 60"
        );
        assert_eq!(
            impressions_count.value(2),
            3,
            "US,SF impressions COUNT should be 3"
        );
        assert_eq!(
            impressions_min.value(2),
            18,
            "US,SF impressions MIN should be 18"
        );
        assert_eq!(
            impressions_max.value(2),
            22,
            "US,SF impressions MAX should be 22"
        );
        assert_eq!(star_count.value(2), 3, "US,SF *_COUNT should be 3");
    }

    // ─── Schema tests ────────────────────────────────────────────────────

    #[test]
    fn output_schema_has_correct_types() {
        let batch = make_batch(&["US"], &["NYC"], &[100.0], &[10]);
        let config = full_config();
        let result =
            sort_and_aggregate(&[batch], &config).expect("sort_and_aggregate should succeed");

        let schema = result.batch.schema();

        // Dimension columns: Int32.
        assert_eq!(
            schema.field(0).data_type(),
            &DataType::Int32,
            "country should be Int32"
        );
        assert_eq!(
            schema.field(1).data_type(),
            &DataType::Int32,
            "city should be Int32"
        );

        // revenue is Float64 source → SUM=Float64, COUNT=Int64, MIN=Float64, MAX=Float64
        assert_eq!(
            schema.field(2).data_type(),
            &DataType::Float64,
            "revenue_SUM should be Float64"
        );
        assert_eq!(
            schema.field(3).data_type(),
            &DataType::Int64,
            "revenue_COUNT should be Int64"
        );
        assert_eq!(
            schema.field(4).data_type(),
            &DataType::Float64,
            "revenue_MIN should be Float64"
        );
        assert_eq!(
            schema.field(5).data_type(),
            &DataType::Float64,
            "revenue_MAX should be Float64"
        );

        // impressions is Int64 source → SUM=Int64, COUNT=Int64, MIN=Int64, MAX=Int64
        assert_eq!(
            schema.field(6).data_type(),
            &DataType::Int64,
            "impressions_SUM should be Int64"
        );
        assert_eq!(
            schema.field(7).data_type(),
            &DataType::Int64,
            "impressions_COUNT should be Int64"
        );
        assert_eq!(
            schema.field(8).data_type(),
            &DataType::Int64,
            "impressions_MIN should be Int64"
        );
        assert_eq!(
            schema.field(9).data_type(),
            &DataType::Int64,
            "impressions_MAX should be Int64"
        );

        // COUNT(*) → Int64
        assert_eq!(
            schema.field(10).data_type(),
            &DataType::Int64,
            "*_COUNT should be Int64"
        );
    }

    #[test]
    fn output_metric_column_names_follow_convention() {
        let batch = make_batch(&["US"], &["NYC"], &[100.0], &[10]);
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "revenue".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 10_000,
        };

        let result =
            sort_and_aggregate(&[batch], &config).expect("sort_and_aggregate should succeed");
        let schema = result.batch.schema();

        assert_eq!(schema.field(2).name(), "revenue_SUM");
        assert_eq!(schema.field(3).name(), "*_COUNT");
    }

    // ─── Single row / single group ───────────────────────────────────────

    #[test]
    fn single_row_passes_through() {
        let batch = make_batch(&["US"], &["NYC"], &[42.5], &[7]);
        let config = full_config();
        let result =
            sort_and_aggregate(&[batch], &config).expect("sort_and_aggregate should succeed");

        assert_eq!(
            result.batch.num_rows(),
            1,
            "single row should produce one output row"
        );

        let revenue_sum = result.batch.column(2).as_primitive::<Float64Type>();
        assert!(
            (revenue_sum.value(0) - 42.5).abs() < f64::EPSILON,
            "single-row SUM should equal the value itself"
        );

        let revenue_count = result.batch.column(3).as_primitive::<Int64Type>();
        assert_eq!(revenue_count.value(0), 1, "single-row COUNT should be 1");

        let star_count = result.batch.column(10).as_primitive::<Int64Type>();
        assert_eq!(star_count.value(0), 1, "single-row *_COUNT should be 1");
    }

    #[test]
    fn all_rows_same_combo_merge_into_one() {
        let batch = make_batch(
            &["US", "US", "US"],
            &["NYC", "NYC", "NYC"],
            &[10.0, 20.0, 30.0],
            &[1, 2, 3],
        );
        let config = full_config();
        let result =
            sort_and_aggregate(&[batch], &config).expect("sort_and_aggregate should succeed");

        assert_eq!(
            result.batch.num_rows(),
            1,
            "all identical combos should merge into one row"
        );

        let revenue_sum = result.batch.column(2).as_primitive::<Float64Type>();
        assert!(
            (revenue_sum.value(0) - 60.0).abs() < f64::EPSILON,
            "SUM of [10, 20, 30] should be 60.0"
        );
    }

    // ─── Multiple batches ────────────────────────────────────────────────

    #[test]
    fn aggregates_across_multiple_input_batches() {
        let batch1 = make_batch(
            &["US", "DE"],
            &["NYC", "Berlin"],
            &[100.0, 200.0],
            &[10, 20],
        );
        let batch2 = make_batch(
            &["US", "DE"],
            &["NYC", "Berlin"],
            &[150.0, 250.0],
            &[15, 25],
        );

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "revenue".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 10_000,
        };

        let result = sort_and_aggregate(&[batch1, batch2], &config)
            .expect("sort_and_aggregate should succeed");

        assert_eq!(
            result.batch.num_rows(),
            2,
            "two unique dimension combos across two batches"
        );

        // DE, Berlin: revenue [200, 250] → SUM=450
        let revenue_sum = result.batch.column(2).as_primitive::<Float64Type>();
        assert!(
            (revenue_sum.value(0) - 450.0).abs() < f64::EPSILON,
            "DE,Berlin revenue SUM should be 450.0 across batches"
        );

        // US, NYC: revenue [100, 150] → SUM=250
        assert!(
            (revenue_sum.value(1) - 250.0).abs() < f64::EPSILON,
            "US,NYC revenue SUM should be 250.0 across batches"
        );
    }

    // ─── Dictionaries ────────────────────────────────────────────────────

    #[test]
    fn dictionaries_are_returned_correctly() {
        let batch = make_batch(
            &["US", "DE", "JP"],
            &["NYC", "Berlin", "Tokyo"],
            &[100.0, 200.0, 300.0],
            &[10, 20, 30],
        );

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "revenue".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let result =
            sort_and_aggregate(&[batch], &config).expect("sort_and_aggregate should succeed");

        assert_eq!(result.dictionaries.len(), 2, "should have two dictionaries");
        assert_eq!(result.dictionaries[0].column_name(), "country");
        assert_eq!(result.dictionaries[1].column_name(), "city");

        // Country dict sorted: DE=0, JP=1, US=2
        assert_eq!(
            result.dictionaries[0].utf8_values().unwrap(),
            &["DE", "JP", "US"]
        );
        // City dict sorted: Berlin=0, NYC=1, Tokyo=2
        assert_eq!(
            result.dictionaries[1].utf8_values().unwrap(),
            &["Berlin", "NYC", "Tokyo"]
        );
    }

    // ─── Sort order ──────────────────────────────────────────────────────

    #[test]
    fn output_is_sorted_by_dimension_split_order() {
        // Input in random order — output should be sorted by (country, city).
        let batch = make_batch(
            &["US", "JP", "DE", "JP", "US"],
            &["NYC", "Tokyo", "Berlin", "Osaka", "SF"],
            &[1.0, 2.0, 3.0, 4.0, 5.0],
            &[1, 2, 3, 4, 5],
        );

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "revenue".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let result =
            sort_and_aggregate(&[batch], &config).expect("sort_and_aggregate should succeed");

        assert_eq!(result.batch.num_rows(), 5, "5 unique combos, 5 output rows");

        // Expected sort order by dictionary IDs:
        // DE=0, Berlin=0 → (0, 0)
        // JP=1, Osaka=1  → (1, 1)
        // JP=1, Tokyo=3  → (1, 3)
        // US=2, NYC=2    → (2, 2)
        // US=2, SF=4     → (2, 4)
        let country_col = result.batch.column(0).as_primitive::<Int32Type>();
        let city_col = result.batch.column(1).as_primitive::<Int32Type>();

        // Verify monotonically sorted.
        for i in 1..result.batch.num_rows() {
            let prev = (country_col.value(i - 1), city_col.value(i - 1));
            let curr = (country_col.value(i), city_col.value(i));
            assert!(
                prev <= curr,
                "output should be sorted: row {} ({prev:?}) <= row {} ({curr:?})",
                i - 1,
                i
            );
        }
    }

    // ─── Error cases ─────────────────────────────────────────────────────

    #[test]
    fn rejects_empty_batches() {
        let config = full_config();
        let err = sort_and_aggregate(&[], &config).expect_err("should reject empty batches");
        assert!(
            err.to_string().contains("batches must not be empty"),
            "error should mention empty batches, got: {err}"
        );
    }

    #[test]
    fn rejects_missing_metric_column() {
        let batch = make_batch(&["US"], &["NYC"], &[100.0], &[10]);
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "nonexistent".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let err =
            sort_and_aggregate(&[batch], &config).expect_err("should reject missing metric column");
        assert!(
            err.to_string().contains("nonexistent"),
            "error should mention missing column, got: {err}"
        );
    }

    // ─── Edge case: single dimension ─────────────────────────────────────

    #[test]
    fn works_with_single_dimension() {
        let batch = make_batch(
            &["US", "DE", "US"],
            &["NYC", "Berlin", "SF"],
            &[10.0, 20.0, 30.0],
            &[1, 2, 3],
        );

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "revenue".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let result =
            sort_and_aggregate(&[batch], &config).expect("sort_and_aggregate should succeed");

        // Two unique countries: DE, US
        assert_eq!(result.batch.num_rows(), 2);

        let revenue_sum = result.batch.column(1).as_primitive::<Float64Type>();
        // DE: 20.0
        assert!((revenue_sum.value(0) - 20.0).abs() < f64::EPSILON);
        // US: 10.0 + 30.0 = 40.0
        assert!((revenue_sum.value(1) - 40.0).abs() < f64::EPSILON);
    }

    // ─── Metric column name convention ───────────────────────────────────

    #[test]
    fn metric_column_name_format() {
        assert_eq!(
            metric_column_name("revenue", AggregationFunction::Sum),
            "revenue_SUM"
        );
        assert_eq!(
            metric_column_name("revenue", AggregationFunction::Count),
            "revenue_COUNT"
        );
        assert_eq!(
            metric_column_name("*", AggregationFunction::Count),
            "*_COUNT"
        );
        assert_eq!(
            metric_column_name("impressions", AggregationFunction::Min),
            "impressions_MIN"
        );
        assert_eq!(
            metric_column_name("impressions", AggregationFunction::Max),
            "impressions_MAX"
        );
    }

    // ─── Output data type logic ──────────────────────────────────────────

    #[test]
    fn output_data_type_for_count_is_always_int64() {
        assert_eq!(
            output_data_type(AggregationFunction::Count, &DataType::Float64),
            DataType::Int64
        );
        assert_eq!(
            output_data_type(AggregationFunction::Count, &DataType::Int32),
            DataType::Int64
        );
    }

    #[test]
    fn output_data_type_for_sum_widens_correctly() {
        // Int types → Int64
        assert_eq!(
            output_data_type(AggregationFunction::Sum, &DataType::Int8),
            DataType::Int64
        );
        assert_eq!(
            output_data_type(AggregationFunction::Sum, &DataType::Int32),
            DataType::Int64
        );
        assert_eq!(
            output_data_type(AggregationFunction::Sum, &DataType::UInt16),
            DataType::Int64
        );

        // Float types → Float64
        assert_eq!(
            output_data_type(AggregationFunction::Sum, &DataType::Float32),
            DataType::Float64
        );
        assert_eq!(
            output_data_type(AggregationFunction::Sum, &DataType::Float64),
            DataType::Float64
        );
    }

    #[test]
    fn output_data_type_for_min_max_widens_correctly() {
        assert_eq!(
            output_data_type(AggregationFunction::Min, &DataType::Int16),
            DataType::Int64
        );
        assert_eq!(
            output_data_type(AggregationFunction::Max, &DataType::Float32),
            DataType::Float64
        );
    }

    // ─── Integer metric source types ─────────────────────────────────────

    #[test]
    fn handles_int32_metric_column() {
        // Schema with Int32 metric instead of Float64/Int64.
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("quantity", DataType::Int32, false),
        ]));

        use datafusion::arrow::array::StringArray;
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["US", "US", "DE"])),
                Arc::new(StringArray::from(vec!["NYC", "NYC", "Berlin"])),
                Arc::new(Int32Array::from(vec![10, 20, 30])),
            ],
        )
        .expect("batch should be valid");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "quantity".to_owned(),
                functions: vec![AggregationFunction::Sum, AggregationFunction::Min],
            }],
            max_leaf_records: 10_000,
        };

        let result =
            sort_and_aggregate(&[batch], &config).expect("sort_and_aggregate should succeed");

        assert_eq!(result.batch.num_rows(), 2);

        let quantity_sum = result.batch.column(2).as_primitive::<Int64Type>();
        // DE, Berlin: 30
        assert_eq!(quantity_sum.value(0), 30);
        // US, NYC: 10 + 20 = 30
        assert_eq!(quantity_sum.value(1), 30);

        let quantity_min = result.batch.column(3).as_primitive::<Int64Type>();
        assert_eq!(quantity_min.value(0), 30, "DE,Berlin MIN should be 30");
        assert_eq!(quantity_min.value(1), 10, "US,NYC MIN should be 10");
    }

    #[test]
    fn null_metric_values_are_skipped_in_aggregation() {
        use datafusion::arrow::array::StringArray;

        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("revenue", DataType::Float64, true),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["US", "US", "US"])),
                Arc::new(Float64Array::from(vec![Some(100.0), None, Some(300.0)])),
            ],
        )
        .expect("test batch should be valid");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "revenue".to_owned(),
                functions: vec![
                    AggregationFunction::Sum,
                    AggregationFunction::Min,
                    AggregationFunction::Max,
                ],
            }],
            max_leaf_records: 10_000,
        };

        let result =
            sort_and_aggregate(&[batch], &config).expect("sort_and_aggregate should succeed");

        assert_eq!(result.batch.num_rows(), 1);

        let sum = result.batch.column(1).as_primitive::<Float64Type>();
        assert!(
            (sum.value(0) - 400.0).abs() < f64::EPSILON,
            "SUM should be 100+300=400, skipping null, got: {}",
            sum.value(0)
        );

        let min = result.batch.column(2).as_primitive::<Float64Type>();
        assert!(
            (min.value(0) - 100.0).abs() < f64::EPSILON,
            "MIN should be 100 (null skipped), got: {}",
            min.value(0)
        );

        let max = result.batch.column(3).as_primitive::<Float64Type>();
        assert!(
            (max.value(0) - 300.0).abs() < f64::EPSILON,
            "MAX should be 300 (null skipped), got: {}",
            max.value(0)
        );
    }
}
