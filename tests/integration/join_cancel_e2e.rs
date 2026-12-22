//! FLA-258: every join operator returns control while it works, so aborting its
//! task stops it. The vendored `datafusion-physical-plan` patch provides this
//! (see `vendor/datafusion-physical-plan/PATCHES.md`); these fail without it.
//!
//! Each join below would run for far longer than the test if left alone.

use std::time::{Duration, Instant};

use datafusion::physical_plan::{collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};

const ROWS: &str = "generate_series(1, 200000)";

async fn assert_abort_stops(sql: String, operator: &str, prefer_hash_join: bool) {
    // The planner picks a sort-merge join only for more than one partition.
    let mut config = SessionConfig::new().with_target_partitions(2);
    config.options_mut().optimizer.prefer_hash_join = prefer_hash_join;
    let ctx = SessionContext::new_with_config(config);
    let plan = ctx
        .sql(&sql)
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("physical plan");
    let shown = displayable(plan.as_ref()).indent(false).to_string();
    assert!(shown.contains(operator), "expected {operator} in:\n{shown}");

    // Its own runtime: a join that never yields must fail this test, not hang it.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("runtime");
    let task = runtime.spawn(collect(plan, ctx.task_ctx()));
    std::thread::sleep(Duration::from_secs(1));
    assert!(!task.is_finished(), "{operator} finished before the abort");
    task.abort();
    let aborted = Instant::now();
    while !task.is_finished() && aborted.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(20));
    }
    let stopped = task.is_finished();
    runtime.shutdown_background();
    assert!(stopped, "{operator} still running 5 s after the abort");
}

fn equal_keys(filter: &str) -> String {
    format!(
        "SELECT SUM(a.v * b.v) FROM (SELECT value % 1 AS k, value AS v FROM {ROWS}) a \
         JOIN (SELECT value % 1 AS k, value AS v FROM {ROWS}) b ON a.k = b.k {filter}"
    )
}

#[tokio::test]
async fn cross_join_stops_when_aborted() {
    let sql = format!("SELECT SUM(a.value * b.value) FROM {ROWS} a CROSS JOIN {ROWS} b");
    assert_abort_stops(sql, "CrossJoinExec", true).await;
}

#[tokio::test]
async fn nested_loop_join_matching_nothing_stops_when_aborted() {
    let sql = format!("SELECT COUNT(*) FROM {ROWS} a JOIN {ROWS} b ON a.value + b.value < 0");
    assert_abort_stops(sql, "NestedLoopJoinExec", true).await;
}

#[tokio::test]
async fn hash_join_with_many_matches_per_key_stops_when_aborted() {
    assert_abort_stops(equal_keys(""), "HashJoinExec", true).await;
}

#[tokio::test]
async fn hash_join_whose_filter_matches_nothing_stops_when_aborted() {
    assert_abort_stops(equal_keys("AND a.v + b.v < 0"), "HashJoinExec", true).await;
}

#[tokio::test]
async fn sort_merge_join_with_many_matches_per_key_stops_when_aborted() {
    assert_abort_stops(equal_keys(""), "SortMergeJoinExec", false).await;
}

#[tokio::test]
async fn sort_merge_join_whose_filter_matches_nothing_stops_when_aborted() {
    assert_abort_stops(equal_keys("AND a.v + b.v < 0"), "SortMergeJoinExec", false).await;
}

#[tokio::test]
async fn sort_merge_semi_join_whose_filter_matches_nothing_stops_when_aborted() {
    let sql = format!(
        "SELECT COUNT(*) FROM (SELECT value % 1 AS k, value AS v FROM {ROWS}) a WHERE EXISTS \
         (SELECT 1 FROM (SELECT value % 1 AS k, value AS v FROM {ROWS}) b \
         WHERE a.k = b.k AND a.v + b.v < 0)"
    );
    assert_abort_stops(sql, "SortMergeJoinExec", false).await;
}
