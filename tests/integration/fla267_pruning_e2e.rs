//! FLA-267: `=` and `IN` prune the same segments, on idle and streaming tables.

use datafusion::arrow::util::display::array_value_to_string;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::{ExecutionPlan, collect};

use crate::common::{HarnessBuilder, OptimizationTestHarness};

// Segments 1 and 2 have overlapping ids and cities, so only an index can tell
// which of them holds a value; segment 3 lies apart from both.
const SEGMENT1: &str = "id,city\n1,a\n3,c\n5,e\n";
const SEGMENT2: &str = "id,city\n2,b\n4,d\n6,f\n";
const SEGMENT3: &str = "id,city\n100,x\n102,z\n";
const HOT: &str = "id,city\n200,q\n";

fn table(streaming: bool) -> HarnessBuilder {
    let builder = OptimizationTestHarness::builder()
        .table("t", SEGMENT1)
        .extra_segment(SEGMENT2)
        .extra_segment(SEGMENT3);
    if streaming {
        builder.mutable_segment(HOT)
    } else {
        builder
    }
}

/// Data files the plan reads.
fn files_scanned(plan: &dyn ExecutionPlan) -> usize {
    let own = plan
        .downcast_ref::<DataSourceExec>()
        .and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>())
        .map_or(0, |config| {
            config.file_groups.iter().map(|group| group.len()).sum()
        });
    own + plan
        .children()
        .into_iter()
        .map(|child| files_scanned(child.as_ref()))
        .sum::<usize>()
}

/// Run `sql`, returning the data files read and the first column of the result,
/// sorted.
async fn run(h: &OptimizationTestHarness, sql: &str) -> (usize, Vec<String>) {
    let plan = h.plan_unrecorded(sql).await;
    let files = files_scanned(plan.as_ref());
    let batches = collect(plan, h.ctx.task_ctx()).await.expect(sql);
    let mut values: Vec<String> = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows())
                .map(|row| array_value_to_string(batch.column(0), row).expect("value"))
        })
        .collect();
    values.sort();
    (files, values)
}

async fn assert_scan(h: &OptimizationTestHarness, condition: &str, files: usize, ids: &[&str]) {
    let sql = format!("SELECT id FROM t WHERE {condition}");
    let (scanned, found) = run(h, &sql).await;
    assert_eq!(found, ids, "{sql}");
    assert_eq!(scanned, files, "files read by {sql}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn statistics_prune_equality_and_in_lists_alike() {
    for streaming in [false, true] {
        let h = table(streaming).build().await;
        assert_scan(&h, "id = 102", 1, &["102"]).await;
        assert_scan(&h, "id IN (102, 103)", 1, &["102"]).await;
        assert_scan(&h, "id IN (102, 103, 104, 105, 106)", 1, &["102"]).await;
        assert_scan(&h, "id IN (500, 501, 502, 503)", 0, &[]).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bloom_and_inverted_indexes_prune_equality_and_in_lists_alike() {
    let city = || vec!["city".to_owned()];
    for streaming in [false, true] {
        // The control: without an index both overlapping segments are read.
        let h = table(streaming).build().await;
        assert_scan(&h, "city IN ('c', 'c2', 'c3', 'c4')", 2, &["3"]).await;

        for h in [
            table(streaming).bloom_columns(city()).build().await,
            table(streaming)
                .inverted_index_columns(city())
                .build()
                .await,
        ] {
            assert_scan(&h, "city = 'c'", 1, &["3"]).await;
            assert_scan(&h, "city IN ('c', 'c2')", 1, &["3"]).await;
            assert_scan(&h, "city IN ('c', 'c2', 'c3', 'c4', 'e')", 1, &["3", "5"]).await;
            assert_scan(&h, "city IN ('c2', 'c3', 'c4', 'c5')", 0, &[]).await;
            assert_scan(&h, "city IN ('c', NULL)", 1, &["3"]).await;
            assert_scan(&h, "city IN ('c', NULL, 'c2', 'c3', 'c4')", 1, &["3"]).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_conjunct_no_index_understands_leaves_the_others_pruning() {
    let h = table(false)
        .inverted_index_columns(vec!["city".to_owned()])
        .build()
        .await;
    assert_scan(&h, "city = 'c' AND length(city) = 1", 1, &["3"]).await;
    // The count is not read off the index, which would drop the second condition.
    let sql = "SELECT COUNT(*) FROM t WHERE city = 'c' AND length(city) = 2";
    let plan = h.plan_unrecorded(sql).await;
    assert_ne!(
        rust_olap::query_path::extract_query_path(&plan).path,
        rust_olap::query_path::QueryPath::InvertedCount
    );
    assert_eq!(run(&h, sql).await.1, ["0"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn not_in_with_a_null_matches_nothing() {
    for streaming in [false, true] {
        let h = table(streaming)
            .inverted_index_columns(vec!["city".to_owned()])
            .build()
            .await;
        for condition in [
            "city NOT IN ('c', NULL)",
            "city NOT IN ('c', 'd', 'e', 'f', NULL)",
        ] {
            assert_eq!(
                run(&h, &format!("SELECT id FROM t WHERE {condition}"))
                    .await
                    .1,
                Vec::<String>::new(),
                "{condition}"
            );
            let count = format!("SELECT COUNT(*) FROM t WHERE {condition}");
            assert_eq!(run(&h, &count).await.1, ["0"], "{condition}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_count_over_an_in_list_is_read_off_the_indexes() {
    for streaming in [false, true] {
        let h = table(streaming)
            .inverted_index_columns(vec!["city".to_owned()])
            .range_index_columns(vec!["id".to_owned()])
            .build()
            .await;
        for (condition, expected) in [
            ("city IN ('c', 'd')", "2"),
            (
                "city IN ('c', 'd', 'q', 'yy')",
                if streaming { "3" } else { "2" },
            ),
            ("city IN ('a', 'c', 'e') AND id > 1", "2"),
        ] {
            let sql = format!("SELECT COUNT(*) FROM t WHERE {condition}");
            let (files, counted) = run(&h, &sql).await;
            assert_eq!((files, counted), (0, vec![expected.to_owned()]), "{sql}");
        }
    }
}

/// A bound between two milliseconds used to be cut to the earlier one, which
/// pruned away the segment holding the matching row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bound_between_milliseconds_does_not_prune_the_matching_row() {
    let h = OptimizationTestHarness::builder()
        .table("t", "id,ts\n1,2024-01-01T00:00:00.000100\n")
        .build()
        .await;
    for condition in [
        "ts < TIMESTAMP '2024-01-01T00:00:00.000500'",
        "ts <= TIMESTAMP '2024-01-01T00:00:00.000500'",
        "ts > TIMESTAMP '2024-01-01T00:00:00.000050'",
    ] {
        let sql = format!("SELECT id FROM t WHERE {condition}");
        assert_eq!(run(&h, &sql).await.1, ["1"], "{sql}");
        let count = format!("SELECT COUNT(*) FROM t WHERE {condition}");
        assert_eq!(run(&h, &count).await.1, ["1"], "{count}");
    }
}
