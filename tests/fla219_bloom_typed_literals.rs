//! FLA-219: plan-time bloom pruning must never drop a segment that holds the
//! searched value. The probe has to hash the same bytes the Parquet writer
//! hashed (little-endian integers), not the decimal text of the literal.

mod common;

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
