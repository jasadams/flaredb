//! Integrated benchmark: the dict-ID fast path on the REAL `MutableSegment`
//! query vs the previous cast+DataFusion path, on the events-by-hour shape
//! (353K rows, `event_hour` with 24 distinct values, `COUNT(*)`).
//!
//! `seg.query()` now routes through `try_fast_count_group_by`; the slow baseline
//! replicates the old path (snapshot→Utf8→MemTable→DataFusion group-by) on the
//! same segment/data/machine for a fair comparison.
//!
//! Run: cargo run --release --example bench_mutable_fastpath

use std::sync::Arc;
use std::time::Instant;

use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::MemTable;
use datafusion::functions_aggregate::expr_fn::count;
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::segment_query::{AggFunction, AggregateExpr, AggregationRequest, Segment};

const N: usize = 353_000;
const CHUNK: usize = 5_000;
const RUNS: usize = 50;

fn request() -> AggregationRequest {
    AggregationRequest {
        group_by: vec!["event_hour".to_owned()],
        aggregates: vec![AggregateExpr {
            column: "*".to_owned(),
            function: AggFunction::Count,
        }],
        predicates: vec![],
        range_predicates: vec![],
        exclusion_predicates: vec![],
    }
}

fn pct(mut v: Vec<f64>) -> (f64, f64, f64) {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    (v[0], v[v.len() / 2], v[v.len() - 1])
}

/// The previous path: snapshot (casts dict→Utf8) → MemTable → DataFusion group-by.
async fn slow_baseline(ctx: &SessionContext, seg: &MutableSegment) -> usize {
    let batches = seg.snapshot().expect("snapshot");
    let schema = batches[0].schema();
    let mem = MemTable::try_new(schema, vec![batches]).unwrap();
    let out = ctx
        .read_table(Arc::new(mem))
        .unwrap()
        .aggregate(vec![col("event_hour")], vec![count(lit(1))])
        .unwrap()
        .collect()
        .await
        .unwrap();
    out.iter().map(RecordBatch::num_rows).sum()
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "event_hour",
        DataType::Utf8,
        false,
    )]));
    let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

    let mut produced = 0;
    let mut off = 0i64;
    while produced < N {
        let n = CHUNK.min(N - produced);
        let vals: Vec<String> = (0..n)
            .map(|i| format!("{:02}", (produced + i) % 24))
            .collect();
        let arr = StringArray::from(vals.iter().map(String::as_str).collect::<Vec<_>>());
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)]).unwrap();
        seg.append(batch, off).unwrap();
        produced += n;
        off += 1;
    }
    println!("Appended {N} rows, event_hour (24 distinct)\n");

    let req = request();
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));

    // Correctness: fast and slow must agree on the number of groups.
    let fast0 = seg.query(&req).unwrap();
    let slow0 = slow_baseline(&ctx, &seg).await;
    assert_eq!(fast0.num_rows(), slow0, "fast vs slow group count mismatch");
    println!("groups: {} (expect 24), fast==slow ✓\n", fast0.num_rows());

    let mut fast = Vec::new();
    for _ in 0..RUNS {
        let t = Instant::now();
        let _ = seg.query(&req).unwrap();
        fast.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    let mut slow = Vec::new();
    for _ in 0..RUNS {
        let t = Instant::now();
        let _ = slow_baseline(&ctx, &seg).await;
        slow.push(t.elapsed().as_secs_f64() * 1000.0);
    }

    let (f1, f2, f3) = pct(fast);
    let (s1, s2, s3) = pct(slow);
    println!("{:<36} {:>7} {:>7} {:>7}", "path (ms)", "min", "med", "max");
    println!("{}", "-".repeat(62));
    println!(
        "{:<36} {s1:>7.2} {s2:>7.2} {s3:>7.2}",
        "slow: snapshot+cast+DataFusion"
    );
    println!(
        "{:<36} {f1:>7.3} {f2:>7.3} {f3:>7.3}",
        "fast: dict-ID (seg.query)"
    );
    println!("{}", "-".repeat(62));
    println!("speedup (median): {:.1}x", s2 / f2);
}
