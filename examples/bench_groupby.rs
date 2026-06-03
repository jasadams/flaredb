//! Verifies the PERFORMANCE_LOG.md mutable-segment claim AND prototypes a
//! Pinot-style dictionary-ID group-by to see if we can close the ~9ms gap.
//!
//! Two paths, same 353K-row data, same result (asserted equal):
//!   PROD)  cast Dictionary<Int32,Utf8> -> Utf8, then DataFusion GROUP BY COUNT(*)
//!          (this is what mutable_segment.rs does today — the "9ms path")
//!   DICT)  hash-free dict-ID group-by: counts[dict_id] += 1 over raw Int32 keys,
//!          then merge per-batch local counts by string value (Pinot's algorithm)
//!
//! Run: cargo run --release --example bench_groupby

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result};
use datafusion::arrow::array::{
    Array, DictionaryArray, Int64Array, RecordBatch, StringArray, StringDictionaryBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema};
use datafusion::datasource::MemTable;
use datafusion::functions_aggregate::expr_fn::count;
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};

const N_ROWS: usize = 353_000;
const N_BATCHES: usize = 8;
const RUNS: usize = 50;

/// Build the mutable-segment snapshot shape: several batches, each with its OWN
/// dictionary. The per-batch value order is rotated so the dictionary ID
/// assignment differs across batches — exercising the cross-batch merge.
fn build_dict_batches() -> Vec<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "event_hour",
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        false,
    )]));
    let per = N_ROWS / N_BATCHES;
    let mut produced = 0;
    let mut batches = Vec::new();
    for b in 0..N_BATCHES {
        let rows = if b == N_BATCHES - 1 {
            N_ROWS - produced
        } else {
            per
        };
        produced += rows;
        let mut bld = StringDictionaryBuilder::<Int32Type>::new();
        for i in 0..rows {
            // rotate so each batch's dict assigns IDs in a different order
            let hour = (i + b * 7) % 24;
            bld.append_value(format!("{hour:02}"));
        }
        batches.push(RecordBatch::try_new(schema.clone(), vec![Arc::new(bld.finish())]).unwrap());
    }
    batches
}

/// PROD path: cast dict -> Utf8 (what snapshot does), then DataFusion GROUP BY.
async fn datafusion_count(
    ctx: &SessionContext,
    batches: &[RecordBatch],
) -> Result<BTreeMap<String, i64>> {
    let utf8_schema = Arc::new(Schema::new(vec![Field::new(
        "event_hour",
        DataType::Utf8,
        false,
    )]));
    let mut utf8 = Vec::with_capacity(batches.len());
    for b in batches {
        let casted = datafusion::arrow::compute::cast(b.column(0), &DataType::Utf8)?;
        utf8.push(RecordBatch::try_new(utf8_schema.clone(), vec![casted])?);
    }
    let mem = MemTable::try_new(utf8_schema, vec![utf8])?;
    let out = ctx
        .read_table(Arc::new(mem))?
        .aggregate(vec![col("event_hour")], vec![count(lit(1)).alias("c")])?
        .collect()
        .await?;

    let mut map = BTreeMap::new();
    for rb in &out {
        let hours = rb
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .context("group col not Utf8")?;
        let counts = rb
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .context("count col not Int64")?;
        for i in 0..rb.num_rows() {
            map.insert(hours.value(i).to_string(), counts.value(i));
        }
    }
    Ok(map)
}

/// DICT path: Pinot-style. Hot loop is `counts[dict_id] += 1` over the raw
/// Int32 keys — no hashing, no string materialization. Per-batch local counts
/// are merged by string value at the end (cardinality-many string hashes, not
/// one per row), so it is correct even when each batch has its own dictionary.
fn dict_id_count(batches: &[RecordBatch], col_idx: usize) -> Result<BTreeMap<String, i64>> {
    let mut global: BTreeMap<String, i64> = BTreeMap::new();
    let mut nulls: i64 = 0;
    for batch in batches {
        let dict = batch
            .column(col_idx)
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .context("expected Dictionary<Int32,Utf8>")?;
        let values = dict
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .context("expected Utf8 dictionary values")?;
        let keys = dict.keys();

        let mut local = vec![0i64; values.len()];
        if keys.null_count() == 0 {
            // hot path: tight loop over a raw &[i32], no per-row null check
            for &k in keys.values() {
                local[k as usize] += 1;
            }
        } else {
            for i in 0..keys.len() {
                if keys.is_null(i) {
                    nulls += 1;
                } else {
                    local[keys.value(i) as usize] += 1;
                }
            }
        }
        // merge the ~24 local buckets into the global map by string value
        for (v, &c) in local.iter().enumerate() {
            if c > 0 {
                *global.entry(values.value(v).to_owned()).or_insert(0) += c;
            }
        }
    }
    if nulls > 0 {
        global.insert("<null>".to_string(), nulls);
    }
    Ok(global)
}

fn percentiles(mut v: Vec<f64>) -> (f64, f64, f64) {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    (v[0], v[v.len() / 2], v[v.len() - 1])
}

#[tokio::main]
async fn main() -> Result<()> {
    println!(
        "Building {N_ROWS} rows across {N_BATCHES} batches (own dict each), 24 distinct hours\n"
    );
    let batches = build_dict_batches();
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));

    // correctness: both paths must produce identical results
    let prod = datafusion_count(&ctx, &batches).await?;
    let dict = dict_id_count(&batches, 0)?;
    assert_eq!(prod, dict, "DICT path disagrees with DataFusion path!");
    let total: i64 = dict.values().sum();
    println!(
        "Results MATCH: {} groups, {total} rows total (expect {N_ROWS})\n",
        dict.len()
    );

    // benchmark PROD (cast + DataFusion group-by)
    let mut prod_t = Vec::new();
    for _ in 0..RUNS {
        let t = Instant::now();
        let _ = datafusion_count(&ctx, &batches).await?;
        prod_t.push(t.elapsed().as_secs_f64() * 1000.0);
    }

    // benchmark DICT (hash-free dict-ID group-by)
    let mut dict_t = Vec::new();
    for _ in 0..RUNS {
        let t = Instant::now();
        let _ = dict_id_count(&batches, 0)?;
        dict_t.push(t.elapsed().as_secs_f64() * 1000.0);
    }

    let (p1, p2, p3) = percentiles(prod_t);
    let (d1, d2, d3) = percentiles(dict_t);
    println!("{:<46} {:>7} {:>7} {:>7}", "path (ms)", "min", "med", "max");
    println!("{}", "-".repeat(72));
    println!(
        "{:<46} {p1:>7.2} {p2:>7.2} {p3:>7.2}",
        "PROD) cast dict->Utf8 + DataFusion GROUP BY"
    );
    println!(
        "{:<46} {d1:>7.3} {d2:>7.3} {d3:>7.3}",
        "DICT) hash-free dict-ID group-by (Pinot-style)"
    );
    println!("{}", "-".repeat(72));
    println!("Speedup (median): {:.1}x", p2 / d2);
    Ok(())
}
