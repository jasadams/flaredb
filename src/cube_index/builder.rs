use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, Float64Array, Int32Array, Int64Array, StringArray,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;

use crate::hll::{self, HyperLogLog};
use crate::star_tree::config::{AggregationFunction, StarTreeConfig};

const AGG_MASK_COLUMN: &str = "_agg_mask";

#[derive(Debug)]
pub struct CubeIndexBuilder;

impl CubeIndexBuilder {
    /// Build a cube index from raw record batches and a star-tree config.
    ///
    /// Iterates all 2^N subsets of dimensions. For each subset, the set bits
    /// indicate which dimensions are rolled up. Groups the input by the
    /// non-rolled-up dimensions, computes the configured aggregates, and sets
    /// `_agg_mask` to the subset's bitmask value. Unions all subsets into one
    /// `RecordBatch`.
    pub fn build(batches: &[RecordBatch], config: &StarTreeConfig) -> Result<RecordBatch> {
        let merged = if batches.len() == 1 {
            batches[0].clone()
        } else {
            let schema = batches[0].schema();
            concat_batches(&schema, batches).context("failed to concatenate input batches")?
        };

        let dimensions = &config.dimensions_split_order;
        let num_dims = dimensions.len();
        let num_subsets = 1u32 << num_dims;

        let metric_specs = resolve_metrics(config, &merged);
        let output_schema = build_output_schema(dimensions, &metric_specs);

        let mut all_rows = CubeRows::new(dimensions.len(), metric_specs.len());

        for mask in 0..num_subsets {
            let rolled_up = rolled_up_dims(mask, num_dims);
            let group_dims: Vec<usize> = (0..num_dims).filter(|i| !rolled_up.contains(i)).collect();

            let groups = group_rows(&merged, dimensions, &group_dims);

            for (group_key, row_indices) in &groups {
                let mut dim_values: Vec<String> = vec![String::new(); num_dims];
                for (key_idx, &dim_idx) in group_dims.iter().enumerate() {
                    dim_values[dim_idx].clone_from(&group_key[key_idx]);
                }

                let metric_values = aggregate_group(&merged, &metric_specs, row_indices)?;

                #[allow(clippy::cast_possible_wrap)]
                all_rows.push(mask as i32, &dim_values, &metric_values);
            }
        }

        all_rows.into_record_batch(output_schema)
    }
}

struct ResolvedMetric {
    source_col_idx: Option<usize>,
    count_nulls: Option<NullBuffer>,
    function: AggregationFunction,
    output_type: DataType,
    output_name: String,
}

fn resolve_metrics(config: &StarTreeConfig, batch: &RecordBatch) -> Vec<ResolvedMetric> {
    let mut specs = Vec::new();
    let schema = batch.schema();
    let mut count_nulls = HashMap::new();
    for metric_agg in &config.metric_aggregations {
        for &func in &metric_agg.functions {
            let source_col_idx =
                if metric_agg.column == "*" {
                    None
                } else {
                    Some(schema.index_of(&metric_agg.column).expect(
                        "metric column should exist in schema (validated by StarTreeConfig)",
                    ))
                };

            let output_type = match func {
                AggregationFunction::Count => DataType::Int64,
                AggregationFunction::DistinctCountHll => DataType::Binary,
                AggregationFunction::Sum | AggregationFunction::Min | AggregationFunction::Max => {
                    source_col_idx.map_or(DataType::Int64, |idx| {
                        match schema.field(idx).data_type() {
                            DataType::Float32 | DataType::Float64 => DataType::Float64,
                            _ => DataType::Int64,
                        }
                    })
                }
            };

            let func_name = match func {
                AggregationFunction::Sum => "SUM",
                AggregationFunction::Count => "COUNT",
                AggregationFunction::Min => "MIN",
                AggregationFunction::Max => "MAX",
                AggregationFunction::DistinctCountHll => "DISTINCTCOUNTHLL",
            };
            let output_name = format!("{}_{func_name}", metric_agg.column);

            specs.push(ResolvedMetric {
                source_col_idx,
                count_nulls: if func == AggregationFunction::Count {
                    source_col_idx.and_then(|index| {
                        count_nulls
                            .entry(index)
                            .or_insert_with(|| batch.column(index).logical_nulls())
                            .clone()
                    })
                } else {
                    None
                },
                function: func,
                output_type,
                output_name,
            });
        }
    }
    specs
}

fn build_output_schema(dimensions: &[String], metrics: &[ResolvedMetric]) -> SchemaRef {
    let mut fields = Vec::with_capacity(1 + dimensions.len() + metrics.len());
    fields.push(Field::new(AGG_MASK_COLUMN, DataType::Int32, false));
    for dim in dimensions {
        fields.push(Field::new(dim, DataType::Utf8, true));
    }
    for metric in metrics {
        let field = Field::new(&metric.output_name, metric.output_type.clone(), true);
        fields.push(
            if metric.function == AggregationFunction::Count && metric.source_col_idx.is_some() {
                super::capabilities::certify_count_field(field)
            } else {
                field
            },
        );
    }
    Arc::new(Schema::new(fields))
}

fn rolled_up_dims(mask: u32, num_dims: usize) -> Vec<usize> {
    (0..num_dims).filter(|i| mask & (1 << i) != 0).collect()
}

fn group_rows(
    batch: &RecordBatch,
    dimensions: &[String],
    group_dim_indices: &[usize],
) -> Vec<(Vec<String>, Vec<usize>)> {
    let num_rows = batch.num_rows();
    let mut groups: HashMap<Vec<String>, Vec<usize>> = HashMap::new();

    if group_dim_indices.is_empty() {
        groups.insert(vec![], (0..num_rows).collect());
    } else {
        let dim_arrays: Vec<&dyn Array> = group_dim_indices
            .iter()
            .map(|&dim_idx| {
                batch
                    .column_by_name(&dimensions[dim_idx])
                    .expect("dimension column should exist")
                    .as_ref()
            })
            .collect();

        for row in 0..num_rows {
            let key: Vec<String> = dim_arrays
                .iter()
                .map(|col| extract_string(*col, row))
                .collect();
            groups.entry(key).or_default().push(row);
        }
    }

    let mut result: Vec<(Vec<String>, Vec<usize>)> = groups.into_iter().collect();
    result.sort_by(|a, b| a.0.cmp(&b.0));
    result
}

fn extract_string(col: &dyn Array, row: usize) -> String {
    if col.is_null(row) {
        return String::new();
    }
    match col.data_type() {
        DataType::Utf8 => col.as_string::<i32>().value(row).to_owned(),
        DataType::Utf8View => col.as_string_view().value(row).to_owned(),
        DataType::LargeUtf8 => col.as_string::<i64>().value(row).to_owned(),
        DataType::Int64 => {
            let arr = col
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64 downcast");
            arr.value(row).to_string()
        }
        DataType::Int32 => {
            let arr = col
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("Int32 downcast");
            arr.value(row).to_string()
        }
        _ => format!("{col:?}[{row}]"),
    }
}

#[derive(Clone)]
enum MetricValue {
    Int64(i64),
    Float64(f64),
    Binary(Vec<u8>),
}

fn aggregate_group(
    batch: &RecordBatch,
    metrics: &[ResolvedMetric],
    rows: &[usize],
) -> Result<Vec<MetricValue>> {
    let mut results = Vec::with_capacity(metrics.len());

    for metric in metrics {
        let value = match metric.function {
            AggregationFunction::Count => {
                let count = metric.count_nulls.as_ref().map_or(rows.len(), |nulls| {
                    rows.iter().filter(|&&row| nulls.is_valid(row)).count()
                });
                MetricValue::Int64(i64::try_from(count)?)
            }
            AggregationFunction::Sum => {
                let col_idx = metric
                    .source_col_idx
                    .context("SUM requires a source column")?;
                let col = batch.column(col_idx);
                sum_column(col.as_ref(), rows, &metric.output_type)
            }
            AggregationFunction::Min => {
                let col_idx = metric
                    .source_col_idx
                    .context("MIN requires a source column")?;
                let col = batch.column(col_idx);
                min_column(col.as_ref(), rows, &metric.output_type)
            }
            AggregationFunction::Max => {
                let col_idx = metric
                    .source_col_idx
                    .context("MAX requires a source column")?;
                let col = batch.column(col_idx);
                max_column(col.as_ref(), rows, &metric.output_type)
            }
            AggregationFunction::DistinctCountHll => {
                let col_idx = metric
                    .source_col_idx
                    .context("DistinctCountHll requires a source column")?;
                let col = batch.column(col_idx);
                hll_column(col.as_ref(), rows)
            }
        };
        results.push(value);
    }

    Ok(results)
}

fn extract_numeric_i64(col: &dyn Array, row: usize) -> i64 {
    match col.data_type() {
        DataType::Int8 => i64::from(
            col.as_any()
                .downcast_ref::<datafusion::arrow::array::Int8Array>()
                .unwrap()
                .value(row),
        ),
        DataType::Int16 => i64::from(
            col.as_any()
                .downcast_ref::<datafusion::arrow::array::Int16Array>()
                .unwrap()
                .value(row),
        ),
        DataType::Int32 => i64::from(
            col.as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(row),
        ),
        DataType::Int64 => col
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(row),
        DataType::UInt8 => i64::from(
            col.as_any()
                .downcast_ref::<datafusion::arrow::array::UInt8Array>()
                .unwrap()
                .value(row),
        ),
        DataType::UInt16 => i64::from(
            col.as_any()
                .downcast_ref::<datafusion::arrow::array::UInt16Array>()
                .unwrap()
                .value(row),
        ),
        DataType::UInt32 => i64::from(
            col.as_any()
                .downcast_ref::<datafusion::arrow::array::UInt32Array>()
                .unwrap()
                .value(row),
        ),
        #[allow(clippy::cast_possible_wrap)]
        DataType::UInt64 => col
            .as_any()
            .downcast_ref::<datafusion::arrow::array::UInt64Array>()
            .unwrap()
            .value(row) as i64,
        _ => 0,
    }
}

fn extract_numeric_f64(col: &dyn Array, row: usize) -> f64 {
    match col.data_type() {
        DataType::Float32 => f64::from(
            col.as_any()
                .downcast_ref::<datafusion::arrow::array::Float32Array>()
                .unwrap()
                .value(row),
        ),
        DataType::Float64 => col
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(row),
        #[allow(clippy::cast_precision_loss)]
        _ => extract_numeric_i64(col, row) as f64,
    }
}

fn sum_column(col: &dyn Array, rows: &[usize], output_type: &DataType) -> MetricValue {
    if matches!(output_type, DataType::Float64) {
        let sum: f64 = rows.iter().map(|&r| extract_numeric_f64(col, r)).sum();
        MetricValue::Float64(sum)
    } else {
        let sum: i64 = rows.iter().map(|&r| extract_numeric_i64(col, r)).sum();
        MetricValue::Int64(sum)
    }
}

fn min_column(col: &dyn Array, rows: &[usize], output_type: &DataType) -> MetricValue {
    if matches!(output_type, DataType::Float64) {
        let min = rows
            .iter()
            .map(|&r| extract_numeric_f64(col, r))
            .fold(f64::INFINITY, f64::min);
        MetricValue::Float64(min)
    } else {
        let min = rows
            .iter()
            .map(|&r| extract_numeric_i64(col, r))
            .fold(i64::MAX, i64::min);
        MetricValue::Int64(min)
    }
}

fn max_column(col: &dyn Array, rows: &[usize], output_type: &DataType) -> MetricValue {
    if matches!(output_type, DataType::Float64) {
        let max = rows
            .iter()
            .map(|&r| extract_numeric_f64(col, r))
            .fold(f64::NEG_INFINITY, f64::max);
        MetricValue::Float64(max)
    } else {
        let max = rows
            .iter()
            .map(|&r| extract_numeric_i64(col, r))
            .fold(i64::MIN, i64::max);
        MetricValue::Int64(max)
    }
}

fn hll_column(col: &dyn Array, rows: &[usize]) -> MetricValue {
    let mut sketch = HyperLogLog::new(hll::DEFAULT_LOG2M);
    for &row in rows {
        if !col.is_null(row) {
            let val = hll::value_at_as_string(col, row);
            sketch.insert_value(&val);
        }
    }
    MetricValue::Binary(sketch.serialize())
}

struct CubeRows {
    masks: Vec<i32>,
    dim_columns: Vec<Vec<String>>,
    metric_columns: Vec<Vec<MetricValue>>,
}

impl CubeRows {
    fn new(num_dims: usize, num_metrics: usize) -> Self {
        Self {
            masks: Vec::new(),
            dim_columns: vec![Vec::new(); num_dims],
            metric_columns: vec![Vec::new(); num_metrics],
        }
    }

    fn push(&mut self, mask: i32, dims: &[String], metrics: &[MetricValue]) {
        self.masks.push(mask);
        for (i, col) in self.dim_columns.iter_mut().enumerate() {
            col.push(dims[i].clone());
        }
        for (i, col) in self.metric_columns.iter_mut().enumerate() {
            col.push(metrics[i].clone());
        }
    }

    fn into_record_batch(self, schema: SchemaRef) -> Result<RecordBatch> {
        let mut columns: Vec<ArrayRef> =
            Vec::with_capacity(1 + self.dim_columns.len() + self.metric_columns.len());

        columns.push(Arc::new(Int32Array::from(self.masks)));

        for dim_col in &self.dim_columns {
            columns.push(Arc::new(StringArray::from(dim_col.clone())));
        }

        for metric_col in &self.metric_columns {
            let first = metric_col.first();
            match first {
                Some(MetricValue::Int64(_)) | None => {
                    let vals: Vec<i64> = metric_col
                        .iter()
                        .map(|v| match v {
                            MetricValue::Int64(x) => *x,
                            _ => 0,
                        })
                        .collect();
                    columns.push(Arc::new(Int64Array::from(vals)));
                }
                Some(MetricValue::Float64(_)) => {
                    let vals: Vec<f64> = metric_col
                        .iter()
                        .map(|v| match v {
                            MetricValue::Float64(x) => *x,
                            _ => 0.0,
                        })
                        .collect();
                    columns.push(Arc::new(Float64Array::from(vals)));
                }
                Some(MetricValue::Binary(_)) => {
                    let vals: Vec<Vec<u8>> = metric_col
                        .iter()
                        .map(|v| match v {
                            MetricValue::Binary(x) => x.clone(),
                            _ => vec![],
                        })
                        .collect();
                    let refs: Vec<&[u8]> = vals.iter().map(Vec::as_slice).collect();
                    columns.push(Arc::new(BinaryArray::from(refs)));
                }
            }
        }

        RecordBatch::try_new(schema, columns).context("failed to build cube index RecordBatch")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::star_tree::config::MetricAggregation;

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new("city", DataType::Utf8, true),
            Field::new("device", DataType::Utf8, true),
            Field::new("duration_ms", DataType::Int64, false),
        ]))
    }

    fn test_config() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec![
                "country".to_owned(),
                "city".to_owned(),
                "device".to_owned(),
            ],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "duration_ms".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 10_000,
        }
    }

    fn test_batch() -> RecordBatch {
        let schema = test_schema();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["US", "US", "DE"])),
                Arc::new(StringArray::from(vec!["NYC", "LA", "Berlin"])),
                Arc::new(StringArray::from(vec!["mobile", "desktop", "mobile"])),
                Arc::new(Int64Array::from(vec![100, 200, 300])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn build_produces_correct_number_of_levels() {
        let batch = test_batch();
        let config = test_config();

        let result = CubeIndexBuilder::build(&[batch], &config).unwrap();

        // 3 dimensions → 2^3 = 8 mask levels
        // Count distinct rows at each level:
        // mask 0b000 (0): 3 rows (each unique combo)
        // mask 0b001 (1): 2 rows (by city,device: NYC/mobile, LA/desktop, Berlin/mobile → 3)
        //   Actually: group by city,device (country rolled up)
        // mask 0b010 (2): 2 rows (by country,device)
        // mask 0b011 (3): 2 rows (by device: mobile, desktop)
        // mask 0b100 (4): 3 rows (by country,city)
        // mask 0b101 (5): 2 rows (by city)
        // mask 0b110 (6): 2 rows (by country)
        // mask 0b111 (7): 1 row (total)
        assert!(result.num_rows() > 0, "should produce non-empty result");

        // Check that we have the _agg_mask column
        assert!(
            result.schema().field_with_name(AGG_MASK_COLUMN).is_ok(),
            "_agg_mask column should exist"
        );

        // Check mask=7 (all rolled up) has exactly 1 row
        let mask_col = result
            .column_by_name(AGG_MASK_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();

        let total_rows: usize = (0..result.num_rows())
            .filter(|&i| mask_col.value(i) == 7)
            .count();
        assert_eq!(
            total_rows, 1,
            "mask=7 (all dims rolled up) should have exactly 1 row"
        );
    }

    #[test]
    fn build_total_aggregation_is_correct() {
        let batch = test_batch();
        let config = test_config();

        let result = CubeIndexBuilder::build(&[batch], &config).unwrap();

        let mask_col = result
            .column_by_name(AGG_MASK_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();

        let total_row_idx = (0..result.num_rows())
            .find(|&i| mask_col.value(i) == 7)
            .expect("should have a total row");

        let sum_col = result
            .column_by_name("duration_ms_SUM")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();

        assert_eq!(
            sum_col.value(total_row_idx),
            600,
            "total SUM should be 100 + 200 + 300 = 600"
        );

        let count_col = result
            .column_by_name("*_COUNT")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();

        assert_eq!(count_col.value(total_row_idx), 3, "total COUNT should be 3");
    }

    #[test]
    fn build_group_by_country_level() {
        let batch = test_batch();
        let config = test_config();

        let result = CubeIndexBuilder::build(&[batch], &config).unwrap();

        // mask 0b110 (6) = group by country (city+device rolled up)
        let mask_col = result
            .column_by_name(AGG_MASK_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();

        let country_col = result
            .column_by_name("country")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        let sum_col = result
            .column_by_name("duration_ms_SUM")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();

        let country_rows: Vec<(String, i64)> = (0..result.num_rows())
            .filter(|&i| mask_col.value(i) == 6)
            .map(|i| (country_col.value(i).to_owned(), sum_col.value(i)))
            .collect();

        let mut sorted = country_rows;
        sorted.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            sorted,
            vec![("DE".to_owned(), 300), ("US".to_owned(), 300),],
            "group-by-country level should have correct sums"
        );
    }

    #[test]
    fn build_full_detail_level() {
        let batch = test_batch();
        let config = test_config();

        let result = CubeIndexBuilder::build(&[batch], &config).unwrap();

        // mask 0b000 (0) = full detail (no rollup)
        let mask_col = result
            .column_by_name(AGG_MASK_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();

        let detail_count = (0..result.num_rows())
            .filter(|&i| mask_col.value(i) == 0)
            .count();

        assert_eq!(detail_count, 3, "full detail level should have 3 rows");
    }

    #[test]
    fn build_agg_mask_values_are_correct() {
        let batch = test_batch();
        let config = test_config();

        let result = CubeIndexBuilder::build(&[batch], &config).unwrap();

        let mask_col = result
            .column_by_name(AGG_MASK_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();

        let mut unique_masks: Vec<i32> = (0..result.num_rows())
            .map(|i| mask_col.value(i))
            .collect::<std::collections::HashSet<i32>>()
            .into_iter()
            .collect();
        unique_masks.sort_unstable();

        assert_eq!(
            unique_masks,
            vec![0, 1, 2, 3, 4, 5, 6, 7],
            "should have all 8 mask values for 3 dimensions"
        );
    }

    #[test]
    fn build_with_multiple_batches() {
        let schema = test_schema();
        let batch1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["US"])),
                Arc::new(StringArray::from(vec!["NYC"])),
                Arc::new(StringArray::from(vec!["mobile"])),
                Arc::new(Int64Array::from(vec![100])),
            ],
        )
        .unwrap();

        let batch2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["DE"])),
                Arc::new(StringArray::from(vec!["Berlin"])),
                Arc::new(StringArray::from(vec!["desktop"])),
                Arc::new(Int64Array::from(vec![200])),
            ],
        )
        .unwrap();

        let config = test_config();
        let result = CubeIndexBuilder::build(&[batch1, batch2], &config).unwrap();

        let mask_col = result
            .column_by_name(AGG_MASK_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();

        let total_row_idx = (0..result.num_rows())
            .find(|&i| mask_col.value(i) == 7)
            .unwrap();

        let sum_col = result
            .column_by_name("duration_ms_SUM")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();

        assert_eq!(
            sum_col.value(total_row_idx),
            300,
            "total should be 100 + 200"
        );
    }
}
