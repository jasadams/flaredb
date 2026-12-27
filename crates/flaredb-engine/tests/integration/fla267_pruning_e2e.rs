//! FLA-267: `=` and `IN` prune the same segments, on idle and streaming tables.

use std::sync::Arc;

use datafusion::arrow::util::display::array_value_to_string;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::{ExecutionPlan, collect};
use flaredb_engine::index_cache::{InvertedIndexCache, RangeIndexCache, StarTreeIndexCache};
use flaredb_engine::index_catalog::ManifestIndexCatalog;
use flaredb_engine::ingestion::flush::SealIndexConfig;
use flaredb_engine::parquet_segment::ParquetSegment;
use flaredb_engine::segment_query::{
    AggFunction, AggregateExpr, AggregationRequest, EqualityPredicate, InPredicate, RangePredicate,
};
use tempfile::TempDir;

use crate::common::{
    HarnessBuilder, OptimizationTestHarness, local_warehouse_sink, seal_test_segment, write_csv,
};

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

/// Rows in memory the plan reads.
fn rows_scanned_in_memory(plan: &dyn ExecutionPlan) -> usize {
    let own = plan
        .downcast_ref::<DataSourceExec>()
        .and_then(|scan| scan.data_source().downcast_ref::<MemorySourceConfig>())
        .map_or(0, |config| {
            config
                .partitions()
                .iter()
                .flatten()
                .map(|batch| batch.num_rows())
                .sum()
        });
    own + plan
        .children()
        .into_iter()
        .map(|child| rows_scanned_in_memory(child.as_ref()))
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

/// The rows in memory have statistics and dictionaries of their own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_in_memory_are_pruned_like_segments() {
    let h = table(true).build().await;
    for (condition, rows) in [
        ("id = 102", 0),
        ("id IN (1, 2, 3, 4, 5)", 0),
        ("city IN ('c', 'd')", 0),
        ("id = 200", 1),
        ("id IN (1, 200)", 1),
        ("city IN ('c', 'q')", 1),
        ("length(city) = 1", 1),
    ] {
        let sql = format!("SELECT id FROM t WHERE {condition}");
        let plan = h.plan_unrecorded(&sql).await;
        assert_eq!(rows_scanned_in_memory(plan.as_ref()), rows, "{sql}");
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
        flaredb_engine::query_path::extract_query_path(&plan).path,
        flaredb_engine::query_path::QueryPath::InvertedCount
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
        // Rows in memory do not answer counts, so once they can match, the
        // count is scanned.
        for (condition, expected, read_off_indexes) in [
            ("city IN ('c', 'd')", "2", true),
            (
                "city IN ('c', 'd', 'q', 'yy')",
                if streaming { "3" } else { "2" },
                !streaming,
            ),
            ("city IN ('a', 'c', 'e') AND id > 1", "2", true),
        ] {
            let sql = format!("SELECT COUNT(*) FROM t WHERE {condition}");
            let plan = h.plan_unrecorded(&sql).await;
            let path = flaredb_engine::query_path::extract_query_path(&plan).path;
            assert_eq!(
                path == flaredb_engine::query_path::QueryPath::InvertedCount,
                read_off_indexes,
                "{sql} streaming={streaming}: {path:?}"
            );
            assert_eq!(run(&h, &sql).await.1, [expected], "{sql}");
        }
    }
}

/// The range index answers range conditions only. On a column that has no other
/// index, `=` and `IN` prune by statistics, and a count keeps them: it is not
/// read off the range index, which would count every row in the range.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_count_over_an_in_list_on_a_range_indexed_column_keeps_the_in() {
    for streaming in [false, true] {
        let h = table(streaming)
            .range_index_columns(vec!["id".to_owned()])
            .build()
            .await;
        assert_scan(&h, "id IN (102, 103, 104, 105)", 1, &["102"]).await;
        for condition in [
            "id > 1 AND id IN (3, 4, 500, 501, 502)",
            "id > 1 AND id = 3 OR id > 1 AND id = 4",
        ] {
            let sql = format!("SELECT COUNT(*) FROM t WHERE {condition}");
            let plan = h.plan_unrecorded(&sql).await;
            assert_ne!(
                flaredb_engine::query_path::extract_query_path(&plan).path,
                flaredb_engine::query_path::QueryPath::InvertedCount,
                "{sql}"
            );
            assert_eq!(run(&h, &sql).await.1, ["2"], "{sql}");
        }
    }
}

/// A segment asked directly, as a count does, for a range and an `IN` over one
/// range-indexed column.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_segment_does_not_answer_an_in_count_from_its_range_index() {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path();
    let source = write_csv(data_dir, "rows.csv", "id\n1\n2\n3\n4\n5\n");
    let sink = local_warehouse_sink(data_dir).await;
    let columns = ["id".to_owned()];
    let (schema, meta) = seal_test_segment(
        &sink,
        data_dir,
        "t",
        &source,
        None,
        SealIndexConfig {
            range_index_columns: Some(&columns),
            ..Default::default()
        },
        Default::default(),
    )
    .await;
    let segment = ParquetSegment::with_index_cache_and_location(
        data_dir.join("tables/t").join(&meta.id),
        schema,
        None,
        None,
        meta.row_count,
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        Some(Arc::new(RangeIndexCache::new(usize::MAX))),
        meta.parquet_location.clone(),
        meta.size_bytes,
    )
    .with_index_catalog(
        Arc::new(ManifestIndexCatalog::empty()),
        "t",
        meta.indexes.clone(),
        None,
    );

    let mut request = AggregationRequest {
        group_by: vec![],
        aggregates: vec![AggregateExpr {
            column: "*".to_owned(),
            function: AggFunction::Count,
        }],
        predicates: vec![],
        range_predicates: vec![RangePredicate {
            column: "id".to_owned(),
            lower: Some("1".to_owned()),
            lower_inclusive: false,
            upper: None,
            upper_inclusive: false,
        }],
        in_predicates: vec![],
        exclusion_predicates: vec![],
    };
    let filter = segment
        .count_filter(&request)
        .unwrap()
        .expect("the range alone is read off the index");
    assert_eq!(filter.count(), Some(4));

    request.in_predicates = vec![InPredicate {
        column: "id".to_owned(),
        values: vec!["3".to_owned(), "4".to_owned()].into(),
    }];
    assert!(segment.count_filter(&request).unwrap().is_none());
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

/// A segment id can repeat after a drop and re-create, so the index files carry
/// generations that never do: a query still holding the old segment, with no
/// index loaded yet, finds its file gone and never opens the new table's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_old_segment_handle_never_reads_a_recreated_tables_index() {
    let tmp = TempDir::new().expect("temp dir");
    let columns = ["city".to_owned()];
    let seal = async |name: &str, csv: &str| {
        let data_dir = tmp.path().join(name);
        std::fs::create_dir_all(&data_dir).expect("data dir");
        let source = write_csv(&data_dir, "rows.csv", csv);
        let sink = local_warehouse_sink(&data_dir).await;
        let (schema, meta) = seal_test_segment(
            &sink,
            &data_dir,
            "t",
            &source,
            None,
            SealIndexConfig {
                inverted_index_columns: Some(&columns),
                ..Default::default()
            },
            Default::default(),
        )
        .await;
        (schema, data_dir.join("tables/t").join(&meta.id), meta)
    };
    let (schema, directory, old) = seal("old", "id,city\n1,tokyo\n").await;
    let held = ParquetSegment::with_index_cache_and_location(
        directory.clone(),
        schema,
        None,
        None,
        old.row_count,
        Arc::new(StarTreeIndexCache::new(0)),
        Some(Arc::new(InvertedIndexCache::new(usize::MAX))),
        None,
        None,
        old.parquet_location.clone(),
        old.size_bytes,
    )
    .with_index_catalog(
        Arc::new(ManifestIndexCatalog::empty()),
        "t",
        old.indexes.clone(),
        None,
    );

    let (_, rebuilt, new) = seal("new", "id,city\n7,tokyo\n8,tokyo\n9,tokyo\n").await;
    std::fs::remove_dir_all(&directory).expect("drop the old segment");
    std::fs::rename(&rebuilt, &directory).expect("the new table takes its path");

    let count = AggregationRequest {
        group_by: vec![],
        aggregates: vec![AggregateExpr {
            column: "*".to_owned(),
            function: AggFunction::Count,
        }],
        predicates: vec![EqualityPredicate {
            column: "city".to_owned(),
            value: "tokyo".to_owned(),
        }],
        range_predicates: vec![],
        in_predicates: vec![],
        exclusion_predicates: vec![],
    };
    assert_ne!(
        old.indexes.inverted.as_ref().map(|state| &state.files),
        new.indexes.inverted.as_ref().map(|state| &state.files),
    );
    assert!(held.count_filter(&count).unwrap().is_none());
}
