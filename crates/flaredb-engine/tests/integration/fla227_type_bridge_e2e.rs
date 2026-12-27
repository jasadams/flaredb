//! FLA-227: a seal stores each declared scalar type as the nearest lossless
//! Iceberg type (Int8/Int16/UInt8/UInt16 as int, UInt32 as long, UInt64 as
//! decimal(20,0), Date64 as date) and every read returns the DECLARED Arrow
//! type. Sealed rows are compared, rows and Arrow types, with a plain
//! `DataFusion` read of the same data, including pruning on the bridged columns:
//! it must never be wrong, and for Int16/Int32 it must still prune.

use crate::common;

use std::sync::Arc;

use common::{SealedIndexes, build_sealed_fixture, oracle_session};
use datafusion::arrow::array::{
    ArrayRef, Date64Array, Int16Array, Int32Array, Int64Array, RecordBatch, UInt8Array, UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_plan::ExecutionPlan;
use tempfile::TempDir;

const DAY_MS: i64 = 86_400_000;
/// 2^63: the smallest UInt64 that is not an Int64.
const ABOVE_I64: u64 = 9_223_372_036_854_775_808;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Int16, false),
        Field::new("mid", DataType::Int32, false),
        Field::new("huge", DataType::UInt64, false),
        Field::new("day64", DataType::Date64, false),
        Field::new("ucount", DataType::UInt8, false),
    ]))
}

/// Ten rows starting at `first`. The first segment holds small values and one
/// date before 1970; the second holds values only the wider range can hold.
fn segment(first: i64, high: bool) -> RecordBatch {
    let ids: Vec<i64> = (first..first + 10).collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(ids.clone())),
        Arc::new(Int16Array::from_iter_values(ids.iter().map(|i| {
            i16::try_from(if high { 1000 + i - first } else { i + 1 }).unwrap()
        }))),
        Arc::new(Int32Array::from_iter_values(ids.iter().map(|i| {
            i32::try_from(if high { 100_000 + i - first } else { i + 1 }).unwrap()
        }))),
        Arc::new(UInt64Array::from_iter_values(ids.iter().map(|i| {
            let i = u64::try_from(*i).unwrap();
            if high { ABOVE_I64 + i } else { i * 10 }
        }))),
        Arc::new(Date64Array::from_iter_values(ids.iter().map(|i| {
            let days = if high {
                19_000 + i
            } else if *i == first {
                -25_567
            } else {
                18_000 + i
            };
            days * DAY_MS
        }))),
        Arc::new(UInt8Array::from_iter_values(ids.iter().map(|i| {
            u8::try_from(if high { 200 + i - first } else { i - first }).unwrap()
        }))),
    ];
    RecordBatch::try_new(schema(), columns).unwrap()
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

async fn run(ctx: &datafusion::prelude::SessionContext, sql: &str) -> (Vec<DataType>, Vec<String>) {
    rows_and_types(&ctx.sql(sql).await.unwrap().collect().await.unwrap())
}

/// A plain `DataFusion` read of both segments' rows: the oracle.
async fn oracle(dir: &std::path::Path) -> datafusion::prelude::SessionContext {
    let path = dir.join("oracle.parquet");
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema(), None).unwrap();
    writer.write(&segment(0, false)).unwrap();
    writer.write(&segment(10, true)).unwrap();
    writer.close().unwrap();
    let ctx = oracle_session();
    ctx.register_parquet("t", path.to_str().unwrap(), Default::default())
        .await
        .unwrap();
    ctx
}

fn date_of(days: i64) -> String {
    (chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap() + chrono::Duration::days(days))
        .format("%Y-%m-%d")
        .to_string()
}

fn scan_files(plan: &dyn ExecutionPlan) -> usize {
    use datafusion::datasource::physical_plan::FileScanConfig;
    use datafusion::datasource::source::DataSourceExec;
    if let Some(config) = plan
        .downcast_ref::<DataSourceExec>()
        .and_then(|exec| exec.data_source().downcast_ref::<FileScanConfig>())
    {
        return config.file_groups.iter().map(|group| group.len()).sum();
    }
    plan.children().iter().map(|c| scan_files(c.as_ref())).sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sealed_rows_read_back_with_the_declared_types_and_prune_correctly() {
    let scratch = TempDir::new().unwrap();
    let oracle = oracle(scratch.path()).await;
    let fixture = build_sealed_fixture(
        "t",
        None,
        schema(),
        vec![vec![segment(0, false)], vec![segment(10, true)]],
        SealedIndexes::default(),
        None,
    )
    .await;

    // Every column is Iceberg's type on disk, the declared type on read.
    let table = fixture.sink.load_owned_table("t").await.unwrap();
    let (declared, _) = fixture.sink.table_definition("t").await.unwrap();
    for (column, expected) in [
        ("region", DataType::Int16),
        ("huge", DataType::UInt64),
        ("day64", DataType::Date64),
        ("ucount", DataType::UInt8),
    ] {
        assert_eq!(
            declared.field_with_name(column).unwrap().data_type(),
            &expected,
            "the declared type of {column} is recorded so a restart restores it"
        );
    }
    assert!(
        table
            .metadata()
            .properties()
            .contains_key(flaredb_engine::iceberg_sink::PROP_DECLARED_SCHEMA)
    );

    let day = |days| format!("DATE '{}'", date_of(days));
    let queries = vec![
        "SELECT id, region, mid, huge, day64, ucount FROM t".to_owned(),
        "SELECT COUNT(*) FROM t WHERE region = 1005".to_owned(),
        "SELECT COUNT(*) FROM t WHERE region < 5".to_owned(),
        "SELECT COUNT(*) FROM t WHERE mid = 100003".to_owned(),
        "SELECT COUNT(*) FROM t WHERE mid <= 3".to_owned(),
        // UInt64 above i64::MAX: present, absent, and across the boundary.
        format!("SELECT COUNT(*) FROM t WHERE huge = {}", ABOVE_I64 + 12),
        format!("SELECT COUNT(*) FROM t WHERE huge = {}", u64::MAX),
        format!("SELECT COUNT(*) FROM t WHERE huge = {}", ABOVE_I64 + 100),
        format!("SELECT COUNT(*) FROM t WHERE huge > {}", i64::MAX),
        format!("SELECT COUNT(*) FROM t WHERE huge >= {}", ABOVE_I64 + 15),
        "SELECT COUNT(*) FROM t WHERE huge < 50".to_owned(),
        "SELECT MAX(huge), MIN(huge), SUM(ucount) FROM t".to_owned(),
        // Date64: a range, an equality, and before 1970.
        format!("SELECT COUNT(*) FROM t WHERE day64 >= {}", day(19_005)),
        format!("SELECT COUNT(*) FROM t WHERE day64 = {}", day(18_003)),
        format!("SELECT COUNT(*) FROM t WHERE day64 < {}", day(0)),
        format!("SELECT COUNT(*) FROM t WHERE day64 > {}", day(30_000)),
        "SELECT COUNT(*) FROM t WHERE ucount = 205".to_owned(),
        "SELECT COUNT(*) FROM t WHERE ucount > 250".to_owned(),
    ];
    for sql in &queries {
        let expected = run(&oracle, sql).await;
        assert!(!expected.1.is_empty(), "vacuous query: {sql}");
        assert_eq!(run(&fixture.harness.ctx, sql).await, expected, "{sql}");
    }

    // Int16 and Int32 still prune: the segment whose min/max cannot match is
    // not scanned.
    for sql in [
        "SELECT id FROM t WHERE region = 1005",
        "SELECT id FROM t WHERE mid = 100003",
        "SELECT id FROM t WHERE region < 5",
    ] {
        let plan = fixture.harness.plan_unrecorded(sql).await;
        assert_eq!(
            scan_files(plan.as_ref()),
            1,
            "stats must prune a segment: {sql}"
        );
    }
}
