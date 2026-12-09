//! FLA-221: streaming ingest accepts every integer, unsigned, date and float
//! column type, and the rows read back the same, with the same Arrow types, as
//! a plain `DataFusion` read of the same data — while still in the mutable
//! segment and after a seal.
//!
//! No Kafka broker: JSON messages go through the production deserializer
//! (`deserialize_json_batch`, the call `IngestionTask::process_record` makes)
//! into a `MutableSegment`, and a seal is `MutableSegment::freeze` plus the
//! production `flush_batches`.

mod common;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use common::{OptimizationTestHarness, oracle_session};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::parquet::arrow::ArrowWriter;
use rust_olap::ingestion::deserialize::deserialize_json_batch;
use rust_olap::ingestion::flush::flush_batches;
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use serde_json::{Value, json};
use tempfile::TempDir;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Int16, true),
        Field::new("small", DataType::Int8, true),
        Field::new("ucount", DataType::UInt8, true),
        Field::new("uid", DataType::UInt16, true),
        Field::new("ubig", DataType::UInt32, true),
        Field::new("huge", DataType::UInt64, true),
        Field::new("mid", DataType::Int32, true),
        Field::new("day", DataType::Date32, true),
        Field::new("day64", DataType::Date64, true),
        Field::new("ratio", DataType::Float32, true),
        Field::new("price", DataType::Float64, true),
        Field::new("ok", DataType::Boolean, true),
        Field::new("label", DataType::Utf8View, true),
        Field::new("amount", DataType::Int32, true),
    ]))
}

const ROWS: i64 = 24;
const DAY_MS: i64 = 86_400_000;

/// Row `i` as the JSON message a producer would send: type extremes,
/// negatives, dates before 1970, `UInt64` above `i64::MAX`, and NULLs.
fn message(i: i64) -> Vec<u8> {
    let k = usize::try_from(i % 6).unwrap();
    let pick = |values: [Value; 6]| values[k].clone();
    let days = [-25_567_i64, 0, 19_000, 19_000, -1, 20_000][k];
    let label = ["a", "b", "c"][usize::try_from(i % 3).unwrap()];
    let row = json!({
        "id": i,
        "region": pick([json!(10), json!(-5), json!(32767), json!(-32768), json!(10), Value::Null]),
        "small": pick([json!(-128), json!(127), json!(0), json!(-1), Value::Null, json!(7)]),
        "ucount": pick([json!(0), json!(255), json!(1), Value::Null, json!(128), json!(7)]),
        "uid": pick([json!(0), json!(65535), Value::Null, json!(1), json!(2), json!(3)]),
        "ubig": pick([json!(0), json!(4_294_967_295_u64), json!(1), Value::Null, json!(2), json!(3)]),
        "huge": pick([
            json!(0),
            json!(u64::MAX),
            json!(9_223_372_036_854_775_808_u64),
            json!(1),
            Value::Null,
            json!(5),
        ]),
        "mid": pick([json!(i32::MIN), json!(i32::MAX), json!(0), json!(-1), Value::Null, json!(100)]),
        "day": days,
        "day64": days * DAY_MS,
        "ratio": pick([json!(-1.5), json!(0.25), json!(0.1), Value::Null, json!(0.1), json!(2.5)]),
        "price": 0.1 * f64::from(i32::try_from(i).unwrap()),
        "ok": i % 2 == 0,
        "label": label,
        "amount": i * 3 + 1,
    });
    serde_json::to_vec(&row).unwrap()
}

/// Deserialize messages `range` with the production deserializer.
fn ingest(range: std::ops::Range<i64>) -> RecordBatch {
    let messages: Vec<Vec<u8>> = range.map(message).collect();
    let refs: Vec<&[u8]> = messages.iter().map(Vec::as_slice).collect();
    let (batch, errors) = deserialize_json_batch(&refs, &schema()).unwrap();
    assert_eq!(errors, 0, "every fixture message is valid");
    assert_eq!(batch.num_rows(), refs.len());
    batch
}

/// Seal rows `range`: buffer them in a mutable segment, freeze it and write
/// the segment with the production flush. Returns the sealed Parquet file.
async fn seal(range: std::ops::Range<i64>, dir: &Path) -> PathBuf {
    let segment = MutableSegment::new(schema(), 0, 0);
    segment.append(ingest(range), 0).unwrap();
    let (batches, offset) = segment.freeze().unwrap();
    let metadata = flush_batches(
        batches,
        "t",
        dir,
        schema(),
        None,
        None,
        None,
        None,
        None,
        None,
        0,
        offset,
        None,
        None,
    )
    .await
    .unwrap()
    .expect("rows were flushed");
    dir.join("tables")
        .join("t")
        .join(metadata.id)
        .join("data.parquet")
}

fn write_parquet(batch: &RecordBatch, path: &Path) {
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

fn rows_and_types(batches: &[RecordBatch]) -> (Vec<DataType>, Vec<String>) {
    let types = batches
        .first()
        .map(|b| {
            b.schema()
                .fields()
                .iter()
                .map(|f| f.data_type().clone())
                .collect()
        })
        .unwrap_or_default();
    let mut rows: Vec<String> = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(move |row| {
                (0..batch.num_columns())
                    .map(|c| array_value_to_string(batch.column(c), row).unwrap())
                    .collect::<Vec<_>>()
                    .join("|")
            })
        })
        .collect();
    rows.sort();
    (types, rows)
}

/// Plain `DataFusion` read of all rows as one Parquet table: the oracle.
async fn oracle(dir: &Path) -> datafusion::prelude::SessionContext {
    let path = dir.join("oracle.parquet");
    write_parquet(&ingest(0..ROWS), &path);
    let ctx = oracle_session();
    ctx.register_parquet("t", path.to_str().unwrap(), Default::default())
        .await
        .unwrap();
    ctx
}

async fn oracle_rows(
    ctx: &datafusion::prelude::SessionContext,
    sql: &str,
) -> (Vec<DataType>, Vec<String>) {
    rows_and_types(&ctx.sql(sql).await.unwrap().collect().await.unwrap())
}

/// Queries compared with the oracle: equality, range, IN, exclusion and
/// GROUP BY on an integer column, predicates on every other new type, and a
/// full-row read that exposes each column's Arrow type.
const QUERIES: &[&str] = &[
    "SELECT id, region, small, ucount, uid, ubig, huge, mid, day, day64, ratio, price, ok, label, amount FROM t",
    "SELECT COUNT(*), SUM(amount) FROM t WHERE region = 10",
    "SELECT COUNT(*), SUM(amount) FROM t WHERE region >= -5 AND region < 100",
    "SELECT COUNT(*), SUM(amount) FROM t WHERE region IN (10, 32767)",
    "SELECT COUNT(*), SUM(amount) FROM t WHERE region != 10",
    "SELECT region, COUNT(*), SUM(amount) FROM t GROUP BY region",
    "SELECT small, COUNT(*) FROM t GROUP BY small",
    "SELECT label, COUNT(*), SUM(amount) FROM t GROUP BY label",
    "SELECT COUNT(*) FROM t WHERE label = 'b'",
    "SELECT COUNT(*) FROM t WHERE label IN ('a', 'c') AND region = 10",
    "SELECT COUNT(*) FROM t WHERE small = -128",
    "SELECT COUNT(*) FROM t WHERE ucount >= 128",
    "SELECT COUNT(*) FROM t WHERE huge > 9223372036854775807",
    "SELECT COUNT(*) FROM t WHERE ubig = 4294967295",
    "SELECT COUNT(*) FROM t WHERE mid < 0",
    "SELECT COUNT(*) FROM t WHERE day < DATE '1970-01-01'",
    "SELECT COUNT(*) FROM t WHERE day = DATE '2022-01-01'",
    "SELECT COUNT(*) FROM t WHERE day64 = DATE '2022-01-01'",
    "SELECT COUNT(*) FROM t WHERE day64 >= DATE '2000-01-01'",
    "SELECT COUNT(*) FROM t WHERE ratio > 0.1",
    "SELECT COUNT(*) FROM t WHERE ratio = 0.1",
    "SELECT SUM(huge), MAX(huge), MIN(mid), MAX(ubig), MIN(small), AVG(ratio) FROM t",
];

fn star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["region".to_owned(), "small".to_owned()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "amount".to_owned(),
                functions: vec![AggregationFunction::Sum],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 2,
    }
}

async fn assert_matches_oracle(
    harness: &OptimizationTestHarness,
    oracle: &datafusion::prelude::SessionContext,
) {
    for sql in QUERIES {
        let (expected_types, expected_rows) = oracle_rows(oracle, sql).await;
        assert!(!expected_rows.is_empty(), "vacuous query: {sql}");
        // Straight through the session (no plan snapshot per statement): the
        // plan shapes are not under test here, the rows and types are.
        let (types, rows) = oracle_rows(&harness.ctx, sql).await;
        assert_eq!(types, expected_types, "Arrow types differ for: {sql}");
        assert_eq!(rows, expected_rows, "rows differ for: {sql}");
    }
}

/// Most rows live in the mutable segment; one batch is sealed.
#[tokio::test]
async fn rows_in_the_mutable_segment_match_a_plain_read() {
    let scratch = TempDir::new().unwrap();
    let sealed = seal(0..4, scratch.path()).await;
    let harness = OptimizationTestHarness::builder()
        .table("t", "")
        .source_file(sealed)
        .mutable_segment_batch(ingest(4..ROWS))
        .build()
        .await;
    let oracle = oracle(scratch.path()).await;
    assert_matches_oracle(&harness, &oracle).await;
}

/// Every row sealed; a star-tree on the Int16 `region` built after the seal.
#[tokio::test]
async fn sealed_rows_match_a_plain_read_and_use_the_star_tree() {
    let scratch = TempDir::new().unwrap();
    let sealed = seal(0..ROWS, scratch.path()).await;
    let harness = OptimizationTestHarness::builder()
        .table("t", "")
        .source_file(sealed)
        .star_tree_config(star_tree_config())
        .build()
        .await;
    let oracle = oracle(scratch.path()).await;
    assert_matches_oracle(&harness, &oracle).await;
    for sql in [
        "SELECT COUNT(*) FROM t WHERE region = 10",
        "SELECT COUNT(*) FROM t WHERE region >= -5 AND region < 100",
        "SELECT COUNT(*) FROM t WHERE region IN (10, 32767)",
        "SELECT COUNT(*) FROM t WHERE region != 10",
        "SELECT region, COUNT(*) FROM t GROUP BY region",
    ] {
        harness.assert_uses_index(sql).await;
    }
}

/// A JSON value that does not fit its column is a per-row error: that row is
/// skipped and counted, and the other rows of the batch are ingested.
#[test]
fn a_value_that_does_not_fit_its_column_skips_only_that_row() {
    let bad = |field: &str, value: Value| {
        let mut row: Value = serde_json::from_slice(&message(0)).unwrap();
        row[field] = value;
        serde_json::to_vec(&row).unwrap()
    };
    let messages = vec![
        message(1),
        bad("region", json!(70_000)),
        bad("ucount", json!(-1)),
        bad("day", json!("2022-01-01")),
        bad("huge", json!(-1)),
        bad("day64", json!(86_400_001)),
        message(2),
    ];
    let refs: Vec<&[u8]> = messages.iter().map(Vec::as_slice).collect();
    let (batch, errors) = deserialize_json_batch(&refs, &schema()).unwrap();
    assert_eq!(errors, 5);
    assert_eq!(batch.num_rows(), 2);
}

/// A table loaded from Parquet has `Utf8View` strings; a star-tree on such a
/// dimension serves equality and IN like it does for `Utf8`.
#[tokio::test]
async fn utf8_view_star_tree_dimension_serves_equality_and_in() {
    let scratch = TempDir::new().unwrap();
    let sealed = seal(0..ROWS, scratch.path()).await;
    let mut config = star_tree_config();
    config.dimensions_split_order = vec!["label".to_owned(), "region".to_owned()];
    let harness = OptimizationTestHarness::builder()
        .table("t", "")
        .source_file(sealed)
        .star_tree_config(config)
        .build()
        .await;
    let oracle = oracle(scratch.path()).await;
    for sql in [
        "SELECT COUNT(*) FROM t WHERE label = 'b'",
        "SELECT COUNT(*) FROM t WHERE label IN ('a', 'c')",
        "SELECT COUNT(*) FROM t WHERE label != 'a'",
        "SELECT label, COUNT(*) FROM t GROUP BY label",
    ] {
        harness.assert_uses_index(sql).await;
        let expected = oracle_rows(&oracle, sql).await;
        assert!(!expected.1.is_empty(), "vacuous query: {sql}");
        assert_eq!(oracle_rows(&harness.ctx, sql).await, expected, "{sql}");
    }
}
