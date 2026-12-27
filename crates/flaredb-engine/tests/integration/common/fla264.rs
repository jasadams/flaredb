//! FLA-264 fixtures, shared by the engine's query-path tests and the server's
//! HTTP ones.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType as ArrowType, Field as ArrowField};
use flaredb_engine::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

use super::OptimizationTestHarness;

/// The metric columns: every integer and float type a star-tree accepts.
pub const FLA264_METRICS: [(&str, ArrowType); 10] = [
    ("c_i8", ArrowType::Int8),
    ("c_i16", ArrowType::Int16),
    ("c_i32", ArrowType::Int32),
    ("c_i64", ArrowType::Int64),
    ("c_u8", ArrowType::UInt8),
    ("c_u16", ArrowType::UInt16),
    ("c_u32", ArrowType::UInt32),
    ("c_u64", ArrowType::UInt64),
    ("c_f32", ArrowType::Float32),
    ("c_f64", ArrowType::Float64),
];

/// `(name, d, signed, unsigned, float)`: every signed column holds `signed`,
/// every unsigned one `unsigned` and every float one `float`.
pub type Fla264Row = (&'static str, i64, Option<i64>, Option<u64>, Option<f64>);

/// Negatives, NULLs, a group that is all NULL (`c`) and sums that the
/// column's own type cannot hold (`a`: 100 + 100 in `Int8`, 200 + 200 in
/// `UInt8`).
pub const FLA264_FIRST: &[Fla264Row] = &[
    ("a", 0, Some(100), Some(200), Some(1.5)),
    ("a", 1, Some(100), Some(200), Some(-2.25)),
    ("a", 2, Some(-3), Some(3), Some(3.5)),
    ("a", 0, None, None, None),
    ("b", 1, Some(-100), Some(100), Some(-0.5)),
    ("b", 2, Some(-7), Some(7), Some(8.0)),
    ("c", 0, None, None, None),
    ("c", 1, None, None, None),
];
pub const FLA264_SECOND: &[Fla264Row] = &[
    ("a", 0, Some(50), Some(50), Some(0.25)),
    ("b", 1, Some(-120), Some(240), Some(-9.0)),
    ("c", 2, None, None, None),
];
pub fn fla264_schema() -> Arc<datafusion::arrow::datatypes::Schema> {
    let mut fields = vec![
        // The type a loaded string column has in the table.
        ArrowField::new("name", ArrowType::Utf8View, true),
        ArrowField::new("d", ArrowType::Int64, true),
    ];
    for (column, data_type) in FLA264_METRICS {
        fields.push(ArrowField::new(column, data_type, true));
    }
    Arc::new(datafusion::arrow::datatypes::Schema::new(fields))
}

pub fn fla264_batch(rows: &[Fla264Row]) -> datafusion::arrow::record_batch::RecordBatch {
    use datafusion::arrow::array::{
        ArrayRef, Float64Array, Int64Array, StringViewArray, UInt64Array,
    };
    let signed: ArrayRef = Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.2)));
    let unsigned: ArrayRef = Arc::new(UInt64Array::from_iter(rows.iter().map(|r| r.3)));
    let float: ArrayRef = Arc::new(Float64Array::from_iter(rows.iter().map(|r| r.4)));
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(StringViewArray::from_iter_values(rows.iter().map(|r| r.0))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
    ];
    for (_, data_type) in FLA264_METRICS {
        let source = if data_type.is_unsigned_integer() {
            &unsigned
        } else if data_type.is_floating() {
            &float
        } else {
            &signed
        };
        columns.push(datafusion::arrow::compute::cast(source, &data_type).unwrap());
    }
    datafusion::arrow::record_batch::RecordBatch::try_new(fla264_schema(), columns).unwrap()
}

pub fn fla264_csv(rows: &[Fla264Row]) -> String {
    let batch = fla264_batch(rows);
    let mut out = Vec::new();
    datafusion::arrow::csv::Writer::new(&mut out)
        .write(&batch)
        .unwrap();
    String::from_utf8(out).unwrap()
}

pub fn fla264_parquet(dir: &std::path::Path, rows: &[Fla264Row]) -> std::path::PathBuf {
    let path = dir.join("fla264.parquet");
    let file = std::fs::File::create(&path).unwrap();
    let mut writer =
        datafusion::parquet::arrow::ArrowWriter::try_new(file, fla264_schema(), None).unwrap();
    writer.write(&fla264_batch(rows)).unwrap();
    writer.close().unwrap();
    path
}

pub fn fla264_config() -> StarTreeConfig {
    let mut metric_aggregations: Vec<MetricAggregation> = FLA264_METRICS
        .iter()
        .map(|(column, _)| {
            let mut functions = vec![
                AggregationFunction::Sum,
                AggregationFunction::Min,
                AggregationFunction::Max,
                AggregationFunction::Count,
            ];
            if *column == "c_i32" {
                functions.push(AggregationFunction::DistinctCountHll);
            }
            MetricAggregation {
                column: (*column).to_owned(),
                functions,
            }
        })
        .collect();
    metric_aggregations.push(MetricAggregation {
        column: "*".to_owned(),
        functions: vec![AggregationFunction::Count],
    });
    StarTreeConfig {
        dimensions_split_order: vec!["name".to_owned(), "d".to_owned()],
        metric_aggregations,
        max_leaf_records: 1,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Fla264Index {
    /// No star-tree: the reference every other table is compared with.
    None,
    /// Both sealed segments have the index.
    All,
    /// Only the first sealed segment has it.
    FirstOnly,
}

/// Two sealed segments, plus in-memory rows when `hot` is not empty. The files
/// the harness loads must outlive the build, so the directory comes back too.
pub async fn fla264_harness(
    index: Fla264Index,
    hot: &[Fla264Row],
) -> (OptimizationTestHarness, tempfile::TempDir) {
    let source = tempfile::TempDir::new().unwrap();
    let mut builder = OptimizationTestHarness::builder()
        .table("t", "")
        .source_file(fla264_parquet(source.path(), FLA264_FIRST))
        .extra_segment(&fla264_csv(FLA264_SECOND));
    if index != Fla264Index::None {
        builder = builder.star_tree_config(fla264_config());
    }
    if index == Fla264Index::FirstOnly {
        builder = builder.skip_index_on_second_segment();
    }
    if !hot.is_empty() {
        builder = builder.mutable_segment_batch(fla264_batch(hot));
    }
    (builder.build().await, source)
}

/// Every function of every metric column, unaliased.
pub fn fla264_all_aggregates() -> String {
    FLA264_METRICS
        .iter()
        .flat_map(|(column, _)| {
            ["SUM", "MIN", "MAX", "COUNT"].map(|function| format!("{function}({column})"))
        })
        .collect::<Vec<_>>()
        .join(", ")
}
