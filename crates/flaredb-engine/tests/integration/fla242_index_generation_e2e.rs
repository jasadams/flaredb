//! FLA-242: a rebuild publishes a new index generation instead of replacing
//! the file a running query resolved. The old query finishes from the old
//! index; the next query resolves the generation `indexes.json` records.

use crate::common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{build_indexed_harness, clickstream_star_tree_config};
use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::physical_plan::ExecutionPlan;
use flaredb_engine::index_state::{IndexRecord, SidecarKind};
use flaredb_engine::indexer::{BackgroundIndexer, IndexAction, IndexJob};
use flaredb_engine::query_exec::{QUERY_STATS, QueryStats, QueryStatsSlot};

/// Wait until the background indexer has completed every submitted job.
async fn drain_indexer(indexer: &mut BackgroundIndexer, jobs: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while indexer.status().completed < jobs {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {jobs} index jobs"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    indexer.shutdown().await;
}

/// Plan `sql` in a query-statistics scope, as the HTTP API does: the plan
/// reports to the scope it was made in.
async fn plan_in_stats_scope(
    harness: &common::OptimizationTestHarness,
    sql: &str,
) -> (Arc<dyn ExecutionPlan>, QueryStatsSlot) {
    let slot = QueryStatsSlot::default();
    let plan = QUERY_STATS
        .scope(slot.clone(), harness.plan_unrecorded(sql))
        .await;
    (plan, slot)
}

/// Execute `plan` in its query-statistics scope and return its rows and the
/// executed path. `segments_indexed` is the observable proof that a segment ran
/// through its index instead of the raw-scan fallback.
async fn collect_with_stats(
    (plan, slot): (Arc<dyn ExecutionPlan>, QueryStatsSlot),
    ctx: &datafusion::prelude::SessionContext,
) -> (
    Vec<datafusion::arrow::record_batch::RecordBatch>,
    QueryStats,
) {
    let rows = QUERY_STATS
        .scope(
            slot.clone(),
            datafusion::physical_plan::collect(plan, ctx.task_ctx()),
        )
        .await
        .expect("the plan executes");
    let stats = slot.snapshot().expect("query stats lock").expect("stats");
    (rows, stats)
}

fn answer(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> Vec<(String, i64)> {
    let mut pairs: Vec<(String, i64)> = batches
        .iter()
        .flat_map(|batch| {
            let countries = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("group key");
            let sums = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("sum");
            (0..batch.num_rows())
                .map(|row| (countries.value(row).to_owned(), sums.value(row)))
                .collect::<Vec<_>>()
        })
        .collect();
    pairs.sort();
    pairs
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_running_query_keeps_the_old_index_and_the_next_query_uses_the_new_generation() {
    let harness = build_indexed_harness().await;
    let data_dir = harness.tmp_dir.path().join("data");
    let sql = "SELECT country, SUM(duration_ms) FROM t GROUP BY country";

    // Planning resolves the segment and its indexes before the rebuild. The
    // plan keeps this storage snapshot when the index is rebuilt underneath it.
    let old_plan = plan_in_stats_scope(&harness, sql).await;
    let segment = harness
        .catalog
        .read()
        .unwrap()
        .get_table("t")
        .unwrap()
        .segments()[0]
        .clone();
    let segment_dir = data_dir.join("tables/t").join(&segment.id);
    let before = IndexRecord::read(&segment_dir)
        .unwrap()
        .expect("the seal records its star-tree");
    let before_star = before.indexes.star_tree.clone().expect("star-tree state");
    let before_file = segment_dir.join(&before_star.files[0]);
    assert!(before_file.exists());

    // Rebuild exactly the segment's current star-tree, as `.index set` does.
    let config = clickstream_star_tree_config();
    let mut indexer = BackgroundIndexer::new(Arc::clone(&harness.catalog), data_dir.clone());
    indexer.submit(vec![IndexJob {
        table_name: "t".to_owned(),
        segment_id: segment.id.clone(),
        action: IndexAction::StarTree {
            config: config.clone(),
            config_hash: crate::common::table_config_hash(&harness.catalog, "t", &config),
        },
    }]);
    indexer.start();
    drain_indexer(&mut indexer, 1).await;

    let after = IndexRecord::read(&segment_dir)
        .unwrap()
        .expect("the rebuild records its star-tree");
    let after_star = after.indexes.star_tree.clone().expect("star-tree state");
    let after_file = segment_dir.join(&after_star.files[0]);
    assert!(
        after_star.generation > before_star.generation,
        "a rebuild publishes a later generation"
    );
    assert_ne!(after_file, before_file, "the rebuild uses a new file name");
    assert!(before_file.exists(), "the old generation is not replaced");
    assert!(after_file.exists(), "the new generation exists");

    // The captured plan answers from the previous generation. The executed
    // stats prove it really ran the old index, not the raw-scan fallback.
    let (old_rows, old_stats) = collect_with_stats(old_plan, &harness.ctx).await;
    assert_eq!(
        old_stats.path, "STAR_TREE",
        "the captured plan must execute through its index, not a scan fallback: {old_stats:?}"
    );
    assert_eq!(
        old_stats.segments_indexed, old_stats.segments_total,
        "the captured plan must keep its old indexed segment: {old_stats:?}"
    );

    // Corrupt (do not delete) the old generation. A refreshed plan must now
    // resolve the new generation; a planner that keeps the cached old segment
    // fails loading this file instead of silently scanning the data file.
    std::fs::write(&before_file, b"corrupt old generation").unwrap();

    // The next query resolves the recorded new generation and uses its index.
    harness.assert_uses_index(sql).await;
    let new_plan = plan_in_stats_scope(&harness, sql).await;
    let (new_rows, new_stats) = collect_with_stats(new_plan, &harness.ctx).await;
    assert_eq!(
        new_stats.path, "STAR_TREE",
        "the refreshed plan must execute through the new index, not a scan fallback: {new_stats:?}"
    );
    assert_eq!(
        new_stats.segments_indexed, new_stats.segments_total,
        "the refreshed plan must use the recorded indexed segment: {new_stats:?}"
    );
    assert_eq!(
        answer(&old_rows),
        answer(&new_rows),
        "both generations answer identically"
    );
    assert_eq!(
        after.indexes.config_hash(SidecarKind::StarTree),
        Some(crate::common::table_config_hash(&harness.catalog, "t", &config).as_str())
    );
    assert!(
        std::fs::read(&before_file).unwrap() == b"corrupt old generation",
        "the old generation was not repaired or replaced"
    );
    assert!(after_file.exists(), "the new generation is the loaded one");
}
