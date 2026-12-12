//! FLA-242: a rebuild publishes a new index generation instead of replacing
//! the file a running query resolved. The old query finishes from the old
//! index; the next query resolves the generation `indexes.json` records.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{build_indexed_harness, clickstream_star_tree_config};
use datafusion::arrow::array::Int64Array;
use datafusion::arrow::array::StringArray;
use rust_olap::index_state::{IndexRecord, SidecarKind};
use rust_olap::indexer::{BackgroundIndexer, IndexAction, IndexJob};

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_running_query_keeps_the_old_index_and_the_next_query_uses_the_new_generation() {
    let harness = build_indexed_harness().await;
    let data_dir = harness.tmp_dir.path().join("data");
    let sql = "SELECT country, SUM(duration_ms) FROM t GROUP BY country";

    // Planning resolves the segment and its indexes before the rebuild. The
    // plan keeps this storage snapshot when the index is rebuilt underneath it.
    let old_plan = harness.plan_unrecorded(sql).await;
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
            config_hash: config.config_hash(),
        },
    }]);
    indexer.start();
    drain_indexer(&mut indexer, 1).await;

    let after = IndexRecord::read(&segment_dir)
        .unwrap()
        .expect("the rebuild records its star-tree");
    let after_star = after.indexes.star_tree.clone().expect("star-tree state");
    let after_file = segment_dir.join(&after_star.files[0]);
    assert_eq!(
        after_star.generation,
        before_star.generation + 1,
        "a rebuild publishes the next generation"
    );
    assert_ne!(after_file, before_file, "the rebuild uses a new file name");
    assert!(before_file.exists(), "the old generation is not replaced");
    assert!(after_file.exists(), "the new generation exists");

    // The query that resolved the old index completes from those bytes.
    let old_rows = datafusion::physical_plan::collect(old_plan, harness.ctx.task_ctx())
        .await
        .expect("the captured plan reads the previous generation");
    let sums: Vec<i64> = old_rows
        .iter()
        .flat_map(|batch| {
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("sum column")
                .values()
                .to_vec();
            values
        })
        .collect();
    assert!(
        !sums.is_empty() && sums.iter().all(|sum| *sum > 0),
        "the old plan returned the indexed aggregates: {sums:?}"
    );

    // The old generation sat in the shared index cache from the captured plan's
    // execution. Deleting it proves the next query cannot be served from that
    // cache entry by path: it must load the recorded new generation.
    std::fs::remove_file(&before_file).unwrap();

    // The next query resolves the new generation and still uses the index.
    let new_rows = harness.ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let answer = |batches: &[datafusion::arrow::record_batch::RecordBatch]| {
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
    };
    let old_answer = answer(&old_rows);
    let new_answer = answer(&new_rows);
    assert!(!old_answer.is_empty());
    assert_eq!(
        old_answer, new_answer,
        "both generations answer identically"
    );
    harness.assert_uses_index(sql).await;
    assert!(
        !before_file.exists() && after_file.exists(),
        "the query used the recorded new generation, not the cached old one"
    );
    assert_eq!(
        after.indexes.config_hash(SidecarKind::StarTree),
        Some(config.config_hash().as_str())
    );
}
