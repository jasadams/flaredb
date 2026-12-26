//! Parquet min/max statistics leave NaN out, so a row group holding NaN must
//! still be filtered row by row (FLA-274, apache/datafusion#15812).
//! `DataFusion` 56 skips that filter when the statistics say every row matches;
//! `vendor/datafusion-datasource-parquet` stops it for float columns.

use std::fmt::Write as _;
use std::sync::Arc;

use crate::common;

use common::*;
use datafusion::arrow::array::{
    Array, ArrayRef, Float32Array, Float64Array, Int64Array, RecordBatch,
};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::prelude::{ParquetReadOptions, SessionContext};

/// Ten rows each of 1.0, 2.0 and NaN, in one saved segment.
fn rows() -> String {
    let mut csv = "id,x\n".to_owned();
    for id in 0..30 {
        writeln!(csv, "{id},{}", ["1.0", "2.0", "NaN"][id % 3]).unwrap();
    }
    csv
}

#[tokio::test]
async fn a_range_filter_does_not_return_nan_rows() {
    let h = OptimizationTestHarness::builder()
        .table("t", &rows())
        .build()
        .await;
    for predicate in [
        "x < 5",
        "x <= 2",
        "x BETWEEN 0 AND 3",
        "x < 5 AND id >= 0",
        "x < CAST('NaN' AS DOUBLE)",
    ] {
        let sql = format!("SELECT id FROM t WHERE {predicate}");
        let found: usize = h
            .execute_sql(&sql)
            .await
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert_eq!(found, 20, "{predicate}");
    }
}

/// An unordered `LIMIT` reads only the row groups the statistics prove wholly
/// matching, when they hold enough rows. NaN rows must not count among them.
#[tokio::test]
async fn a_limit_after_a_float_filter_returns_that_many_matching_rows() {
    // Row group 1: 20 matching rows and 10 NaN. Row group 2: 30 matching rows
    // and one that does not match, so only group 1 looks wholly matching.
    let values: Vec<f64> = std::iter::repeat_n(1.0, 20)
        .chain(std::iter::repeat_n(f64::NAN, 10))
        .chain(std::iter::repeat_n(1.0, 29))
        .chain([100.0])
        .collect();
    let ids: Vec<i64> = (0..60).collect();
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(ids)) as ArrayRef),
        ("x", Arc::new(Float64Array::from(values)) as ArrayRef),
    ])
    .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("t.parquet");
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(30))
        .build();
    let file = std::fs::File::create(&path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let ctx = SessionContext::new_with_config(
        rust_olap::default_session_config().with_target_partitions(1),
    );
    ctx.register_parquet("t", path.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    let batches = ctx
        .sql("SELECT x FROM t WHERE x < 5 LIMIT 25")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let found: Vec<f64> = batches
        .iter()
        .flat_map(|batch| {
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            (0..column.len()).map(|row| column.value(row))
        })
        .collect();
    assert_eq!(found.len(), 25);
    assert!(found.iter().all(|x| *x < 5.0), "{found:?}");
}

/// A column holding one number and NaN has min = max, and the reader of the
/// source file replaced the whole column with that number. The saved file is
/// read directly: a query over it could take the same shortcut.
#[tokio::test]
async fn load_saves_the_nan_in_a_column_whose_statistics_look_constant() {
    let batch = RecordBatch::try_from_iter([
        (
            "single",
            Arc::new(Float32Array::from(vec![1.0, f32::NAN])) as ArrayRef,
        ),
        (
            "double",
            Arc::new(Float64Array::from(vec![1.0, f64::NAN])) as ArrayRef,
        ),
    ])
    .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("source.parquet");
    let file = std::fs::File::create(&path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let h = OptimizationTestHarness::builder()
        .table("t", "")
        .source_file(path)
        .build()
        .await;
    let location = h.catalog.read().unwrap().get_table("t").unwrap().segments()[0]
        .parquet_location
        .clone();
    let saved: Vec<RecordBatch> =
        ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(location.as_str()).unwrap())
            .unwrap()
            .build()
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
    assert_eq!(saved.len(), 1);
    let single = saved[0].column(0).as_any().downcast_ref::<Float32Array>();
    let double = saved[0].column(1).as_any().downcast_ref::<Float64Array>();
    assert!(single.unwrap().value(1).is_nan(), "{saved:?}");
    assert!(double.unwrap().value(1).is_nan(), "{saved:?}");
}
