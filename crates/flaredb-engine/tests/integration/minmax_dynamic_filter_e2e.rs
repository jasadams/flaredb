//! FLA-269: an ungrouped `MIN`/`MAX` pushes a filter of its bounds so far into
//! the scan. `DataFusion` 55.1.0 left an aggregate out of that filter while it had
//! no bound, or when its argument was not a column, and the filter then pruned
//! rows only that aggregate needed. See
//! `vendor/datafusion-physical-plan/PATCHES.md`.

use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{Array, AsArray, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::metrics::MetricValue;
use datafusion::prelude::SessionContext;
use tempfile::TempDir;

use flaredb_engine::catalog::Catalog;

use crate::common;

const ROWS: usize = 200;
/// The answers depend on which partition reads first, so each query is repeated
/// until a build without the fix is all but certain to get one wrong.
const RUNS: usize = 100;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("i", DataType::Int64, true),
        Field::new("u", DataType::Int64, true),
    ]))
}

/// A table of one data file per `(i, u)` pair, each file holding that pair
/// `ROWS` times.
async fn table(files: &[(Option<i64>, i64)]) -> (SessionContext, TempDir) {
    let data = tempfile::tempdir().expect("temp dir");
    let catalog = Arc::new(RwLock::new(Catalog::new(data.path())));
    let sink = common::local_warehouse_sink(data.path()).await;
    catalog
        .write()
        .unwrap()
        .create_table("t", schema())
        .unwrap();
    for (offset, &(i, u)) in files.iter().enumerate() {
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(vec![i; ROWS])),
                Arc::new(Int64Array::from(vec![u; ROWS])),
            ],
        )
        .unwrap();
        let segment = common::seal_plain(
            &sink,
            data.path(),
            "t",
            schema(),
            vec![batch],
            0,
            i64::try_from(offset).unwrap(),
        )
        .await;
        catalog.write().unwrap().add_segment("t", segment).unwrap();
    }
    let (ctx, _, _) = common::create_test_session(&catalog, data.path(), None, None, None, sink);
    (ctx, data)
}

async fn assert_always(ctx: &SessionContext, sql: &str, expected: [i64; 2]) {
    for run in 0..RUNS {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let shown = pretty_format_batches(&batches).unwrap().to_string();
        let values: Vec<Option<i64>> = (0..2)
            .map(|column| {
                let array = batches[0].column(column).as_primitive::<Int64Type>();
                array.is_valid(0).then(|| array.value(0))
            })
            .collect();
        assert_eq!(values, expected.map(Some), "{sql}, run {run}:\n{shown}");
    }
}

/// One file has no `i` at all, so the aggregates of `i` have no bound after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aggregate_with_no_bound_yet_keeps_its_rows() {
    let mut files = vec![(None, 0)];
    files.extend((1..=8).map(|k| (Some(-k), 6)));
    let (ctx, _data) = table(&files).await;
    assert_always(&ctx, "SELECT MIN(i), MAX(i) FROM t", [-8, -1]).await;
    assert_always(&ctx, "SELECT MIN(i), MIN(u) FROM t", [-8, 0]).await;
}

/// `abs(i)` is not a column, so the filter cannot speak for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aggregate_of_an_expression_keeps_its_rows() {
    let files: Vec<_> = (0..8).map(|k| (Some(100 - k), k)).collect();
    let (ctx, _data) = table(&files).await;
    assert_always(&ctx, "SELECT MIN(abs(i)), MIN(u) FROM t", [93, 0]).await;
}

/// What the dynamic filter kept the scan under `plan` from reading: rows, and
/// whole files by their statistics.
fn data_skipped(plan: &dyn ExecutionPlan) -> usize {
    let here = plan.metrics().map_or(0, |metrics| {
        let rows = metrics
            .sum_by_name("pushdown_rows_pruned")
            .map_or(0, |value| value.as_usize());
        let files = metrics
            .sum_by_name("files_ranges_pruned_statistics")
            .map_or(0, |value| match value {
                MetricValue::PruningMetrics {
                    pruning_metrics, ..
                } => pruning_metrics.pruned(),
                other => panic!("unexpected metric {other}"),
            });
        rows + files
    });
    here + plan
        .children()
        .iter()
        .map(|child| data_skipped(child.as_ref()))
        .sum::<usize>()
}

/// The fix must not cost a single `MIN` its pruning. Which rows are skipped
/// depends on which file is read first, so the query is repeated until one run
/// skips some.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_single_min_still_skips_data() {
    let files: Vec<_> = (0..8).map(|k| (Some(k), k)).collect();
    let (ctx, _data) = table(&files).await;
    for _ in 0..RUNS {
        let plan = ctx
            .sql("SELECT MIN(i) FROM t")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx())
            .await
            .unwrap();
        if data_skipped(plan.as_ref()) > 0 {
            return;
        }
    }
    panic!("no run of a single MIN skipped a row or a file");
}
