//! FLA-219: plan-time bloom pruning must never drop a segment that holds the
//! searched value. The probe has to hash the same bytes the Parquet writer
//! hashed (little-endian integers), not the decimal text of the literal.

use crate::common;

use common::OptimizationTestHarness;
use datafusion::arrow::array::{Array, Int64Array};

/// Above 2^53 and above `i32`, like ClickBench `UserID`.
const BIG: i64 = 435_090_932_899_640_449;

fn csv() -> String {
    format!("user_id,name\n{BIG},alice\n7,bob\n{},carol\n", BIG + 2)
}

async fn harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("hits", &csv())
        .bloom_columns(vec!["user_id".to_owned()])
        .build()
        .await
}

async fn ids(h: &OptimizationTestHarness, sql: &str) -> Vec<i64> {
    let mut out = Vec::new();
    for batch in h.execute_sql(sql).await {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64 column");
        out.extend((0..col.len()).map(|i| col.value(i)));
    }
    out.sort_unstable();
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn int64_equality_on_large_value_returns_the_row() {
    let h = harness().await;
    let sql = format!("SELECT user_id FROM hits WHERE user_id = {BIG}");
    let plan = common::render_plan(h.plan_unrecorded(&sql).await.as_ref());
    assert!(
        !plan.contains("EmptyExec"),
        "segment holding the value was pruned:\n{plan}"
    );
    assert_eq!(ids(&h, &sql).await, vec![BIG]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn int64_in_list_on_large_value_returns_the_row() {
    let h = harness().await;
    let sql = format!("SELECT user_id FROM hits WHERE user_id IN ({BIG})");
    assert_eq!(ids(&h, &sql).await, vec![BIG]);
    let sql = format!("SELECT user_id FROM hits WHERE user_id IN ({BIG}, 7)");
    assert_eq!(ids(&h, &sql).await, vec![7, BIG]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn int64_value_that_is_truly_absent_still_prunes_the_segment() {
    let h = harness().await;
    // Inside the column's min/max, so statistics cannot prune; only bloom can.
    let sql = format!("SELECT user_id FROM hits WHERE user_id = {}", BIG + 1);
    let plan = common::render_plan(h.plan_unrecorded(&sql).await.as_ref());
    assert!(
        plan.contains("EmptyExec"),
        "bloom must still prune a segment that lacks the value:\n{plan}"
    );
    assert!(ids(&h, &sql).await.is_empty());
}

// ---------------------------------------------------------------------------
// Literal coercion and column types a CSV cannot express (Int16, Int32,
// Utf8View, BinaryView). Every answer is compared with the same predicate
// evaluated by a plain scan of the source rows.
// ---------------------------------------------------------------------------

use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, BinaryViewArray, Int16Array, Int32Array, StringViewArray, UInt32Array, UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::WriterProperties;

const I16: [i16; 4] = [-3, 5, 300, i16::MIN];
const I32: [i32; 4] = [-70_000, 5, 100_000, i32::MIN];
const U64: [u64; 4] = [5, 1 << 40, u64::MAX, u64::MAX - 1];
const U32: [u32; 4] = [1, 7, u32::MAX, 4_000_000_000];
const TEXT: [&str; 4] = ["alpha", "beta", "delta", "omega"];

/// One-row-per-value source with the bloom-eligible column types. Values are
/// spread so that "absent" probes (`6`, `-4`, `gamma`) lie inside min/max and
/// only the bloom filter can prune them.
fn typed_harness_source(dir: &std::path::Path) -> std::path::PathBuf {
    let columns: Vec<(&str, DataType, ArrayRef)> = vec![
        (
            "i16",
            DataType::Int16,
            Arc::new(Int16Array::from(I16.to_vec())),
        ),
        (
            "i32",
            DataType::Int32,
            Arc::new(Int32Array::from(I32.to_vec())),
        ),
        (
            "u32",
            DataType::UInt32,
            Arc::new(UInt32Array::from(U32.to_vec())),
        ),
        (
            "u64",
            DataType::UInt64,
            Arc::new(UInt64Array::from(U64.to_vec())),
        ),
        (
            "s",
            DataType::Utf8View,
            Arc::new(StringViewArray::from(TEXT.to_vec())),
        ),
        (
            "b",
            DataType::BinaryView,
            Arc::new(BinaryViewArray::from(
                TEXT.iter().map(|t| t.as_bytes()).collect::<Vec<_>>(),
            )),
        ),
    ];
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|(n, t, _)| Field::new(*n, t.clone(), false))
            .collect::<Vec<_>>(),
    ));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        columns.iter().map(|(_, _, a)| Arc::clone(a)).collect(),
    )
    .expect("batch");
    let path = dir.join("typed.parquet");
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(&path).expect("create"),
        schema,
        Some(WriterProperties::builder().build()),
    )
    .expect("writer");
    writer.write(&batch).expect("write");
    writer.close().expect("close");
    path
}

async fn typed_harness(src_dir: &std::path::Path) -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("t", "")
        .source_file(typed_harness_source(src_dir))
        .bloom_columns(vec![
            "i16".into(),
            "i32".into(),
            "u64".into(),
            "u32".into(),
            "s".into(),
            "b".into(),
        ])
        .build()
        .await
}

/// Rows `sql` returns, and whether the plan was pruned to `EmptyExec`.
async fn run(h: &OptimizationTestHarness, sql: &str) -> (usize, bool) {
    let plan = h.plan_unrecorded(sql).await;
    let pruned = common::render_plan(plan.as_ref()).contains("EmptyExec");
    let rows = datafusion::physical_plan::collect(plan, h.ctx.task_ctx())
        .await
        .unwrap_or_else(|e| panic!("collect failed for {sql}: {e}"))
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
    (rows, pruned)
}

/// Run each `(sql, expected rows from a plain scan, must be pruned)` case.
/// A query with matching rows must never be pruned; `must_prune` asserts the
/// bloom filter still prunes a value that is truly absent.
async fn check(h: &OptimizationTestHarness, cases: &[(&str, usize, bool)]) {
    for &(sql, expected, must_prune) in cases {
        let (rows, pruned) = run(h, sql).await;
        assert_eq!(rows, expected, "rows for {sql}");
        if expected > 0 {
            assert!(!pruned, "segment holding the value was pruned for {sql}");
        }
        if must_prune {
            assert!(pruned, "bloom should prune a truly absent value for {sql}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn int16_coerced_negative_and_out_of_range_literals_match_a_plain_scan() {
    let src = tempfile::tempdir().expect("tmp");
    let h = typed_harness(src.path()).await;
    check(
        &h,
        &[
            // `'5'` is coerced to a typed literal: present, kept.
            ("SELECT i16 FROM t WHERE i16 = '5'", 1, false),
            // absent but inside min/max, so only bloom can prune it.
            ("SELECT i16 FROM t WHERE i16 = '6'", 0, true),
            ("SELECT i16 FROM t WHERE i16 = -3", 1, false),
            ("SELECT i16 FROM t WHERE i16 = -4", 0, true),
            ("SELECT i16 FROM t WHERE i16 = -32768", 1, false),
            // 1.5 matches no integer; 5.0 equals the stored 5 and must be kept.
            ("SELECT i16 FROM t WHERE i16 = 1.5", 0, false),
            ("SELECT i16 FROM t WHERE i16 = 5.0", 1, false),
            // out of range for the column type: no row, never a wrong answer.
            ("SELECT i16 FROM t WHERE i16 = 70000", 0, false),
            ("SELECT i16 FROM t WHERE i16 IN (-3, 300)", 2, false),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn int32_coerced_negative_and_out_of_range_literals_match_a_plain_scan() {
    let src = tempfile::tempdir().expect("tmp");
    let h = typed_harness(src.path()).await;
    check(
        &h,
        &[
            ("SELECT i32 FROM t WHERE i32 = '5'", 1, false),
            ("SELECT i32 FROM t WHERE i32 = 6", 0, true),
            ("SELECT i32 FROM t WHERE i32 = -70000", 1, false),
            ("SELECT i32 FROM t WHERE i32 = -70001", 0, true),
            ("SELECT i32 FROM t WHERE i32 = -2147483648", 1, false),
            ("SELECT i32 FROM t WHERE i32 = 100000", 1, false),
            ("SELECT i32 FROM t WHERE i32 = 5000000000", 0, false),
            ("SELECT i32 FROM t WHERE i32 IN (5, 100000)", 2, false),
        ],
    )
    .await;
}

/// Unsigned stats must not be read as signed (FLA-219 also fixed): with bloom
/// absent, `u64::MAX` as a signed stat is -1 and inverts the min/max range.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unsigned_stats_do_not_prune_present_values_without_bloom() {
    let src = tempfile::tempdir().expect("tmp");
    let h = OptimizationTestHarness::builder()
        .table("t", "")
        .source_file(typed_harness_source(src.path()))
        .build()
        .await;
    check(
        &h,
        &[
            ("SELECT u64 FROM t WHERE u64 = 5", 1, false),
            (
                "SELECT u64 FROM t WHERE u64 = 18446744073709551615",
                1,
                false,
            ),
            ("SELECT u32 FROM t WHERE u32 = 1", 1, false),
            ("SELECT u32 FROM t WHERE u32 = 4294967295", 1, false),
            // Stats still prune what they can prove: outside [min, max] of the
            // column, with no bloom filter, as an unsigned comparison.
            ("SELECT u64 FROM t WHERE u64 = 4", 0, true),
            ("SELECT u32 FROM t WHERE u32 = 0", 0, true),
            ("SELECT u32 FROM t WHERE u32 = 7", 1, false),
        ],
    )
    .await;
}

/// Values above `i64::MAX` are stored as the signed bit pattern; the probe
/// must hash that, not the decimal text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn uint64_above_i64_max_matches_a_plain_scan() {
    let src = tempfile::tempdir().expect("tmp");
    let h = typed_harness(src.path()).await;
    check(
        &h,
        &[
            (
                "SELECT u64 FROM t WHERE u64 = 18446744073709551615",
                1,
                false,
            ),
            (
                "SELECT u64 FROM t WHERE u64 = 18446744073709551614",
                1,
                false,
            ),
            ("SELECT u64 FROM t WHERE u64 = 5", 1, false),
            (
                "SELECT u64 FROM t WHERE u64 = 18446744073709551613",
                0,
                true,
            ),
            ("SELECT u64 FROM t WHERE u64 = 6", 0, true),
            ("SELECT u32 FROM t WHERE u32 = 4294967295", 1, false),
            ("SELECT u32 FROM t WHERE u32 = 4000000000", 1, false),
            ("SELECT u32 FROM t WHERE u32 = 8", 0, true),
            (
                "SELECT u64 FROM t WHERE u64 IN (18446744073709551615, 5)",
                2,
                false,
            ),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn utf8view_equality_prunes_when_absent_and_returns_the_row_when_present() {
    let src = tempfile::tempdir().expect("tmp");
    let h = typed_harness(src.path()).await;
    let (rows, pruned) = run(&h, "SELECT s FROM t WHERE s = 'beta'").await;
    assert_eq!((rows, pruned), (1, false));
    let (rows, pruned) = run(&h, "SELECT s FROM t WHERE s = 'gamma'").await;
    assert_eq!((rows, pruned), (0, true), "absent string must prune");
}

/// Binary literals are not extracted as bloom predicates (`scalar_to_string`
/// has no Binary arm), so a BinaryView column is never pruned by bloom here:
/// results must still be exact.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binaryview_equality_returns_exact_results() {
    let src = tempfile::tempdir().expect("tmp");
    let h = typed_harness(src.path()).await;
    let (rows, pruned) = run(&h, "SELECT b FROM t WHERE b = X'62657461'").await;
    assert_eq!((rows, pruned), (1, false));
    let (rows, _) = run(&h, "SELECT b FROM t WHERE b = X'67616d6d61'").await;
    assert_eq!(rows, 0);
}

/// Range predicates over values above `i64::MAX` must match a plain scan, with
/// and without bloom.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn uint64_range_predicates_match_a_plain_scan() {
    let src = tempfile::tempdir().expect("tmp");
    let h = OptimizationTestHarness::builder()
        .table("t", "")
        .source_file(typed_harness_source(src.path()))
        .build()
        .await;
    // u64 values: 5, 2^40, u64::MAX - 1, u64::MAX.
    check(
        &h,
        &[
            (
                "SELECT u64 FROM t WHERE u64 > 9223372036854775807",
                2,
                false,
            ),
            (
                "SELECT u64 FROM t WHERE u64 >= 18446744073709551615",
                1,
                false,
            ),
            (
                "SELECT u64 FROM t WHERE u64 < 18446744073709551614",
                2,
                false,
            ),
            (
                "SELECT u64 FROM t WHERE u64 >= 5 AND u64 <= 1099511627776",
                2,
                false,
            ),
            (
                "SELECT u64 FROM t WHERE u64 BETWEEN 6 AND 1099511627775",
                0,
                false,
            ),
            // outside [min, max]: exact results (range extraction does not
            // reach stats pruning for these literals; that is unchanged).
            ("SELECT u64 FROM t WHERE u64 < 5", 0, false),
            (
                "SELECT u64 FROM t WHERE u64 > 18446744073709551615",
                0,
                false,
            ),
        ],
    )
    .await;
}
