//! FLA-195: release-mode latency for the `TopKPushdown` with/without
//! comparison on a multi-segment fixture.
//!
//! `tests/topk_pushdown_comparison.rs` answers the plan half of the design
//! doc's question. This file answers the timing half: the same
//! `ORDER BY ... LIMIT` / `LIMIT ... OFFSET` shapes, planned and executed
//! through two otherwise-identical sessions (production wiring and the same
//! wiring without `FlareDB`'s `TopKPushdown`), over a six-segment fixture of six
//! million rows. It records the median of 20 timed runs per shape per session
//! and asserts both sessions return the same rows.
//!
//! It is `#[ignore]`d because it takes over 60 s (observed 139 s on a 10-core
//! Apple M1 Max): a release build, a six-million-row fixture, and 10 × 20
//! timed executions including one 6M-row `OFFSET` shape per session. It also
//! needs a quiet machine and a few gigabytes of scratch space. Run it exactly
//! as:
//!
//! ```sh
//! scripts/dev-build cargo test --release --locked --test topk_pushdown_benchmark \
//!     -- --ignored --nocapture
//! ```
//!
//! The latencies are evidence for a documentation decision, not a regression
//! gate: the test asserts the results are identical and that the plans are
//! identical (the plan assertion is repeated at this scale so the timings are
//! known to compare the same execution plan), and it prints the medians. It
//! deliberately does not assert a latency ratio — a wall-clock threshold on a
//! shared machine is a flaky test, and the plan comparison is the real claim.

mod common;

use common::*;

use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::arrow::array::{Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;

use rust_olap::catalog::Catalog;
use rust_olap::ingestion::flush::flush_batches;
use rust_olap::topk_pushdown::TopKPushdown;

use std::sync::RwLock;

/// Rows per sealed segment, and the segment count. 6 × 1,000,000 = 6M rows,
/// above the ticket's 5M minimum and enough file groups that a
/// partition-per-segment scan really is multi-partition.
const ROWS_PER_SEGMENT: i64 = 1_000_000;
const SEGMENT_COUNT: i64 = 6;

/// Distinct `name` values: keeps the string dictionary page small (the
/// fixture's point is sort/limit work, not dictionary pressure) while making
/// the projection do real work.
const DISTINCT_NAMES: i64 = 1_000;

/// Timed runs per shape per session.
const RUNS: usize = 20;

fn bench_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

/// One segment's batch. `value` is a wide, well-mixed range so a top-K scan
/// has to look at many rows and the Top-K dynamic filter has something to
/// prune with; `id` is monotonically increasing across the whole fixture.
fn bench_batch(segment: i64) -> RecordBatch {
    let schema = bench_schema();
    let start = segment * ROWS_PER_SEGMENT;
    let ids: Vec<i64> = (start..start + ROWS_PER_SEGMENT).collect();
    let names: Vec<String> = ids
        .iter()
        .map(|id| format!("name_{}", id % DISTINCT_NAMES))
        .collect();
    // A multiplicative hash keeps `value` in a wide, non-monotonic range so
    // file statistics cannot answer the sort for free.
    let values: Vec<i64> = ids
        .iter()
        .map(|id| (id.wrapping_mul(2_654_435_761)) % 1_000_000_007)
        .collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(names)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .expect("valid benchmark batch")
}

/// The fixture: a local table with [`SEGMENT_COUNT`] sealed Parquet segments.
/// Returns the `TempDir` (kept alive by the caller so the data directory
/// survives the run) and the catalog.
async fn build_fixture() -> (tempfile::TempDir, Arc<RwLock<Catalog>>) {
    let tmp = tempfile::TempDir::new().expect("create benchmark temp dir");
    let data_dir = tmp.path().join("data");
    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));
    {
        let mut cat = catalog.write().expect("catalog write");
        cat.create_table("bench", bench_schema())
            .expect("create benchmark table");
    }
    let no_dictionary = vec!["name".to_owned()];
    for segment in 0..SEGMENT_COUNT {
        let meta = flush_batches(
            vec![bench_batch(segment)],
            "bench",
            &data_dir,
            bench_schema(),
            None,
            None,
            None,
            None,
            None,
            Some(&no_dictionary),
            0,
            segment * ROWS_PER_SEGMENT,
            None,
        )
        .await
        .expect("flush_batches should succeed")
        .expect("a non-empty batch yields a segment");
        let mut cat = catalog.write().expect("catalog write");
        cat.add_segment("bench", meta).expect("add segment");
        cat.save().expect("save catalog");
    }
    (tmp, catalog)
}

/// A short, human-readable description of the host, so a recorded median can
/// be read against the machine it came from. Best effort: it prints what the
/// OS exposes and never fails the benchmark.
fn machine_note() -> String {
    std::process::Command::new("sysctl")
        .args(["-n", "machdep.cpu.brand_string"])
        .output()
        .ok()
        .filter(|out| out.status.success())
        .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_owned())
        .filter(|text| !text.is_empty())
        .unwrap_or_else(|| "unknown CPU".to_owned())
}

fn session_for(
    catalog: &Arc<RwLock<Catalog>>,
    tmp: &tempfile::TempDir,
    topk: bool,
) -> SessionContext {
    let data_dir = tmp.path().join("data");
    common::create_test_session(catalog, &data_dir, None, None, None, topk).0
}

async fn plan_for(ctx: &SessionContext, sql: &str) -> Arc<dyn ExecutionPlan> {
    let df = ctx
        .sql(sql)
        .await
        .unwrap_or_else(|e| panic!("SQL parse failed for: {sql}\nerror: {e}"));
    df.create_physical_plan()
        .await
        .unwrap_or_else(|e| panic!("physical plan failed for: {sql}\nerror: {e}"))
}

/// A cheap, order-preserving fingerprint of a result set: every row's three
/// columns, in order.
fn rows_fingerprint(batches: &[RecordBatch]) -> (usize, String) {
    let mut rows = 0;
    let mut text = String::new();
    for batch in batches {
        rows += batch.num_rows();
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id column is Int64");
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("name column is Utf8");
        let values = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("value column is Int64");
        for row in 0..batch.num_rows() {
            use std::fmt::Write as _;
            writeln!(
                text,
                "{}|{}|{}",
                ids.value(row),
                names.value(row),
                values.value(row)
            )
            .expect("writing to a String cannot fail");
        }
    }
    (rows, text)
}

/// Execute `sql` through `ctx` `RUNS` times and return the median latency.
/// The first execution is untimed so page-cache and lazy-init cost does not
/// dominate the median of a short run.
async fn median_latency(ctx: &SessionContext, sql: &str) -> (Duration, (usize, String)) {
    // Warm-up (also gives us the result to compare).
    let warm_plan = plan_for(ctx, sql).await;
    let warm = datafusion::physical_plan::collect(Arc::clone(&warm_plan), ctx.task_ctx())
        .await
        .unwrap_or_else(|e| panic!("warm-up execution failed for: {sql}\nerror: {e}"));
    let fingerprint = rows_fingerprint(&warm);

    let mut samples = Vec::with_capacity(RUNS);
    for _ in 0..RUNS {
        let plan = plan_for(ctx, sql).await;
        let started = Instant::now();
        let batches = datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx())
            .await
            .unwrap_or_else(|e| panic!("execution failed for: {sql}\nerror: {e}"));
        samples.push(started.elapsed());
        assert_eq!(
            rows_fingerprint(&batches),
            fingerprint,
            "a timed run returned different rows for: {sql}"
        );
    }
    samples.sort_unstable();
    (samples[RUNS / 2], fingerprint)
}

/// The shapes whose latency the rule could plausibly change, plus the
/// back-half offset the rule's flip branch targets.
fn benchmark_shapes() -> Vec<&'static str> {
    vec![
        "SELECT id, name, value FROM bench ORDER BY value ASC LIMIT 3",
        "SELECT id, name, value FROM bench ORDER BY value DESC LIMIT 3",
        "SELECT id, name, value FROM bench WHERE value > 500000000 ORDER BY value ASC LIMIT 3",
        "SELECT id, name, value FROM bench ORDER BY value ASC LIMIT 3 OFFSET 1",
        "SELECT id, name, value FROM bench ORDER BY value ASC LIMIT 3 OFFSET 5999990",
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "runtime over 60 s (139 s observed on a 10-core Apple M1 Max): release build, \
            6M-row fixture and 10 x 20 timed runs. Needs a quiet machine; \
            run with `cargo test --release -- --ignored --nocapture`"]
async fn topk_pushdown_release_latency() {
    let (tmp, catalog) = build_fixture().await;
    let with_rule = session_for(&catalog, &tmp, true);
    let without_rule = session_for(&catalog, &tmp, false);

    // The fixture really is the multi-segment, >=5M-row shape the ticket asks
    // for, so a §"no difference" claim cannot come from a one-file table.
    let row_count = {
        let df = without_rule
            .sql("SELECT COUNT(*) AS n FROM bench")
            .await
            .expect("count SQL");
        let batches = df.collect().await.expect("count rows");
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column is Int64")
            .value(0)
    };
    assert_eq!(
        row_count,
        ROWS_PER_SEGMENT * SEGMENT_COUNT,
        "benchmark fixture row count"
    );

    println!(
        "\nFLA-195 TopKPushdown release-mode latency: {row_count} rows over {SEGMENT_COUNT} segments, median of {RUNS} runs"
    );
    println!(
        "machine: {} {} {}\n",
        std::env::consts::OS,
        std::env::consts::ARCH,
        machine_note()
    );
    println!(
        "{:<66} {:>14} {:>14} {:>10}",
        "shape", "with rule (ms)", "without (ms)", "delta"
    );

    for sql in benchmark_shapes() {
        // The plans must be identical, or the timings compare different work.
        // Grouping layout is normalised (segment acquisition order); see
        // `render_plan_for_comparison`.
        let with_text = render_plan_for_comparison(plan_for(&with_rule, sql).await.as_ref());
        let without_plan = plan_for(&without_rule, sql).await;
        let without_text = render_plan_for_comparison(without_plan.as_ref());
        assert_eq!(
            with_text, without_text,
            "TopKPushdown changed the plan at benchmark scale for: {sql}"
        );
        // Apply the rule to the *same* plan, so its file-group layout is fixed.
        let optimized = TopKPushdown
            .optimize(
                Arc::clone(&without_plan),
                &datafusion::config::ConfigOptions::default(),
            )
            .expect("TopKPushdown.optimize");
        assert_eq!(
            render_plan(optimized.as_ref()),
            render_plan(without_plan.as_ref()),
            "TopKPushdown rewrote the benchmark plan for: {sql}"
        );

        // Fixed order, with-rule then without-rule, for every shape. Results
        // are byte-identical, so the timings are supporting evidence only; a
        // systematic drift would show as a consistent same-sign delta, which
        // is why the doc reports the sign rather than a best-of.
        let (with_ms, with_rows) = median_latency(&with_rule, sql).await;
        let (without_ms, without_rows) = median_latency(&without_rule, sql).await;
        assert_eq!(
            with_rows, without_rows,
            "the two sessions returned different rows for: {sql}"
        );

        let delta_percent = 100.0 * (with_ms.as_secs_f64() - without_ms.as_secs_f64())
            / without_ms.as_secs_f64().max(f64::MIN_POSITIVE);
        println!(
            "{:<66} {:>14.2} {:>14.2} {:>9.1}%",
            sql,
            with_ms.as_secs_f64() * 1000.0,
            without_ms.as_secs_f64() * 1000.0,
            delta_percent
        );
    }
}
