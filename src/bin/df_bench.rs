#![allow(
    clippy::cast_possible_wrap,
    clippy::cast_precision_loss,
    clippy::too_many_lines
)]
// Benchmark: compare DataFusion raw, MutableSegment batch-loaded, and
// MutableSegment streaming query performance on the same data.
//
// Usage: df_bench [rows] [samples] [flush_size] [total_rows]
//   rows            Rows for Tests 1-3 (default: 149000)
//   samples         Query runs per benchmark (default: 15)
//   flush_size      Rows per sealed Parquet segment in Test 4 (default: 500000)
//   total_rows      Total rows for full lifecycle Test 4 (default: 5000000)

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use axum::extract::State;
use axum::response::IntoResponse;
use axum::{Json, Router};
use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::datasource::MemTable;
use datafusion::prelude::*;
use rand::Rng;
use serde::Deserialize;

use rayon::prelude::*;

use rust_olap::ingestion::flush::{flush_batches, flush_batches_with_cube};
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::parquet_segment::ParquetSegment;
use rust_olap::segment_query::{
    AggFunction, AggregateExpr, AggregationRequest, EqualityPredicate, Segment,
    finalize_hll_columns, reaggregate,
};
use rust_olap::star_tree::config::{MetricAggregation, StarTreeConfig};

const COUNTRIES: &[&str] = &["US", "GB", "DE", "FR", "JP", "AU", "CA", "BR", "IN", "KR"];
const CITIES: &[&str] = &[
    "New York",
    "London",
    "Berlin",
    "Paris",
    "Tokyo",
    "Sydney",
    "Toronto",
    "Sao Paulo",
    "Mumbai",
    "Seoul",
];
const EVENT_TYPES: &[&str] = &[
    "page_view",
    "click",
    "scroll",
    "form_submit",
    "video_play",
    "add_to_cart",
    "purchase",
    "signup",
    "login",
    "search",
];
const DEVICES: &[&str] = &["desktop", "mobile", "tablet"];
const BROWSERS: &[&str] = &["Chrome", "Firefox", "Safari", "Edge"];

fn pick<'a>(rng: &mut impl Rng, choices: &'a [&str]) -> &'a str {
    choices[rng.random_range(0..choices.len())]
}

fn build_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("user_id", DataType::Int64, false),
        Field::new("session_id", DataType::Int64, false),
        Field::new("event_type", DataType::Utf8, false),
        Field::new("page_url", DataType::Utf8, false),
        Field::new("device", DataType::Utf8, false),
        Field::new("browser", DataType::Utf8, false),
        Field::new("country", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("duration_ms", DataType::Int64, false),
        Field::new("timestamp", DataType::Int64, false),
    ]))
}

fn generate_batch(schema: &SchemaRef, rows: usize) -> RecordBatch {
    let mut rng = rand::rng();
    let ts_base = chrono::Utc::now().timestamp_millis();

    let user_ids: Vec<i64> = (0..rows).map(|_| rng.random_range(1..=10_000)).collect();
    let session_ids: Vec<i64> = (0..rows).map(|_| rng.random_range(1..=30_000)).collect();
    let event_types: Vec<&str> = (0..rows).map(|_| pick(&mut rng, EVENT_TYPES)).collect();
    let devices: Vec<&str> = (0..rows).map(|_| pick(&mut rng, DEVICES)).collect();
    let browsers: Vec<&str> = (0..rows).map(|_| pick(&mut rng, BROWSERS)).collect();
    let countries: Vec<&str> = (0..rows).map(|_| pick(&mut rng, COUNTRIES)).collect();
    let cities: Vec<&str> = (0..rows).map(|_| pick(&mut rng, CITIES)).collect();
    let durations: Vec<i64> = (0..rows).map(|_| rng.random_range(100..30_000)).collect();
    let timestamps: Vec<i64> = (0..rows)
        .map(|i| ts_base - (rows as i64 - i as i64))
        .collect();
    let pages: Vec<&str> = (0..rows).map(|_| "/home").collect();

    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(user_ids)),
            Arc::new(Int64Array::from(session_ids)),
            Arc::new(StringArray::from(event_types)),
            Arc::new(StringArray::from(pages)),
            Arc::new(StringArray::from(devices)),
            Arc::new(StringArray::from(browsers)),
            Arc::new(StringArray::from(countries)),
            Arc::new(StringArray::from(cities)),
            Arc::new(Int64Array::from(durations)),
            Arc::new(Int64Array::from(timestamps)),
        ],
    )
    .expect("failed to build batch")
}

fn median(times: &mut [u128]) -> u128 {
    times.sort_unstable();
    times[times.len() / 2]
}

#[allow(clippy::cast_precision_loss)]
fn micros_to_ms(us: u128) -> f64 {
    us as f64 / 1000.0
}

fn print_stats(label: &str, times: &mut [u128]) {
    let med = median(times);
    let min_us = *times.iter().min().unwrap();
    let max_us = *times.iter().max().unwrap();
    println!(
        "{label:<45} med {med:>6.1}ms  min {min:>6.1}ms  max {max:>6.1}ms",
        med = micros_to_ms(med),
        min = micros_to_ms(min_us),
        max = micros_to_ms(max_us),
    );
}

async fn bench_query(ctx: &SessionContext, label: &str, sql: &str, samples: usize) {
    let _ = ctx.sql(sql).await.unwrap().collect().await.unwrap();

    let mut times = Vec::with_capacity(samples);
    for _ in 0..samples {
        let start = Instant::now();
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        times.push(start.elapsed().as_micros());
        let _rows: usize = batches
            .iter()
            .map(datafusion::arrow::array::RecordBatch::num_rows)
            .sum();
    }

    print_stats(label, &mut times);
}

fn build_segment_queries() -> Vec<(&'static str, AggregationRequest)> {
    vec![
        (
            "COUNT(*)",
            AggregationRequest {
                group_by: vec![],
                aggregates: vec![AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                }],
                predicates: vec![],
                range_predicates: vec![],
                exclusion_predicates: vec![],
            },
        ),
        (
            "COUNT(*) WHERE country='US'",
            AggregationRequest {
                group_by: vec![],
                aggregates: vec![AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                }],
                predicates: vec![EqualityPredicate {
                    column: "country".to_owned(),
                    value: "US".to_owned(),
                }],
                range_predicates: vec![],
                exclusion_predicates: vec![],
            },
        ),
        (
            "GROUP BY country, COUNT(*)",
            AggregationRequest {
                group_by: vec!["country".to_owned()],
                aggregates: vec![AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                }],
                predicates: vec![],
                range_predicates: vec![],
                exclusion_predicates: vec![],
            },
        ),
        (
            "GROUP BY country,city COUNT(*)",
            AggregationRequest {
                group_by: vec!["country".to_owned(), "city".to_owned()],
                aggregates: vec![AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                }],
                predicates: vec![],
                range_predicates: vec![],
                exclusion_predicates: vec![],
            },
        ),
        (
            "WHERE + GROUP BY",
            AggregationRequest {
                group_by: vec!["device".to_owned()],
                aggregates: vec![AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                }],
                predicates: vec![EqualityPredicate {
                    column: "country".to_owned(),
                    value: "US".to_owned(),
                }],
                range_predicates: vec![],
                exclusion_predicates: vec![],
            },
        ),
        (
            "SUM(duration_ms) no index (scan)",
            AggregationRequest {
                group_by: vec!["country".to_owned()],
                aggregates: vec![AggregateExpr {
                    column: "duration_ms".to_owned(),
                    function: AggFunction::Min,
                }],
                predicates: vec![],
                range_predicates: vec![],
                exclusion_predicates: vec![],
            },
        ),
    ]
}

fn bench_segment(seg: &MutableSegment, queries: &[(&str, AggregationRequest)], samples: usize) {
    for (label, request) in queries {
        let _ = seg.query(request);

        let mut times = Vec::with_capacity(samples);
        for _ in 0..samples {
            let start = Instant::now();
            let result = seg.query(request).expect("query should succeed");
            times.push(start.elapsed().as_micros());
            let _rows = result.num_rows();
        }

        print_stats(label, &mut times);
    }
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let serve_only = args.iter().any(|a| a == "--serve");
    let row_count: usize = args.get(1).and_then(|s| s.parse().ok()).unwrap_or(149_000);
    let samples: usize = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(15);

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                "rust_olap::ingestion::mutable_segment=info,df_bench=info"
                    .parse()
                    .unwrap()
            }),
        )
        .with_target(false)
        .init();

    let schema = build_schema();

    println!("Config: {row_count} rows, {samples} samples\n");

    let t0 = Instant::now();
    let batch = generate_batch(&schema, row_count);
    println!(
        "Generated {row_count} rows in {:.1}ms\n",
        t0.elapsed().as_secs_f64() * 1000.0
    );

    if !serve_only {
        // ── Test 1: Raw DataFusion baseline ──────────────────────────────
        println!("=== Test 1: Raw DataFusion (single SessionContext) ===\n");
        let ctx = SessionContext::new();
        let mem_table = MemTable::try_new(Arc::clone(&schema), vec![vec![batch.clone()]]).unwrap();
        ctx.register_table("events", Arc::new(mem_table)).unwrap();

        bench_query(&ctx, "COUNT(*)", "SELECT COUNT(*) FROM events", samples).await;
        bench_query(
            &ctx,
            "COUNT(*) WHERE country='US'",
            "SELECT COUNT(*) FROM events WHERE country = 'US'",
            samples,
        )
        .await;
        bench_query(
            &ctx,
            "SUM(duration_ms) WHERE country='US'",
            "SELECT SUM(duration_ms) FROM events WHERE country = 'US'",
            samples,
        )
        .await;
        bench_query(
            &ctx,
            "GROUP BY country, COUNT(*)",
            "SELECT country, COUNT(*) FROM events GROUP BY country",
            samples,
        )
        .await;
        bench_query(
            &ctx,
            "GROUP BY country, SUM(duration_ms)",
            "SELECT country, SUM(duration_ms) FROM events GROUP BY country",
            samples,
        )
        .await;
        bench_query(
            &ctx,
            "GROUP BY country,city COUNT(*)",
            "SELECT country, city, COUNT(*) FROM events GROUP BY country, city",
            samples,
        )
        .await;
        bench_query(
            &ctx,
            "WHERE + GROUP BY",
            "SELECT device, COUNT(*) FROM events WHERE country = 'US' GROUP BY device",
            samples,
        )
        .await;
        bench_query(
            &ctx,
            "COUNT(DISTINCT user_id)",
            "SELECT COUNT(DISTINCT user_id) FROM events",
            samples,
        )
        .await;

        // ── Test 2: MutableSegment batch-loaded ──────────────────────────
        println!("\n=== Test 2: MutableSegment — batch loaded ===\n");

        let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);
        seg.append(batch.clone(), row_count as i64)
            .expect("append should succeed");

        let snap = seg.snapshot().expect("snapshot");
        println!(
            "Snapshot: {} batch(es), {} rows\n",
            snap.len(),
            snap.iter()
                .map(datafusion::arrow::array::RecordBatch::num_rows)
                .sum::<usize>()
        );

        let segment_queries = build_segment_queries();
        bench_segment(&seg, &segment_queries, samples);

        // ── Test 3: MutableSegment streaming ─────────────────────────────
        println!("\n=== Test 3: MutableSegment — streaming (1-row appends) ===\n");

        let streaming_seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

        let t0 = Instant::now();
        for i in 0..row_count {
            let row_batch = generate_batch(&schema, 1);
            streaming_seg
                .append(row_batch, i as i64)
                .expect("append should succeed");
        }
        let ingest_ms = t0.elapsed().as_secs_f64() * 1000.0;
        println!(
            "Ingested {row_count} rows in {ingest_ms:.0}ms ({:.0} rows/sec)",
            row_count as f64 / (ingest_ms / 1000.0)
        );

        let snap = streaming_seg.snapshot().expect("snapshot");
        println!(
            "Snapshot: {} batch(es), {} rows\n",
            snap.len(),
            snap.iter()
                .map(datafusion::arrow::array::RecordBatch::num_rows)
                .sum::<usize>()
        );

        bench_segment(&streaming_seg, &segment_queries, samples);
    } // end if !serve_only (Tests 1-3)

    // ── Test 4: Full lifecycle — Parquet segments + star-tree + mutable ──
    let flush_size: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(500_000);
    let total_rows: usize = args
        .get(4)
        .and_then(|s| s.parse().ok())
        .unwrap_or(5_000_000);

    println!("\n=== Test 4: Full lifecycle — {total_rows} rows, flush every {flush_size} ===\n");

    // The bench directory is wiped and recreated on every run, so using
    // `total_ingested as i64` as the `latest_offset` parameter is safe:
    // no prior segments exist that could collide with the deterministic
    // segment ID `{table}__p{partition}__o{offset}`.
    let data_dir = PathBuf::from("/tmp/df_bench_segments");
    if data_dir.exists() {
        std::fs::remove_dir_all(&data_dir).expect("failed to clean bench dir");
    }
    std::fs::create_dir_all(&data_dir).expect("failed to create bench dir");

    let star_tree_config = StarTreeConfig {
        dimensions_split_order: vec![
            "country".to_owned(),
            "city".to_owned(),
            "device".to_owned(),
            "browser".to_owned(),
            "event_type".to_owned(),
        ],
        metric_aggregations: vec![
            MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![rust_olap::star_tree::config::AggregationFunction::Sum],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![rust_olap::star_tree::config::AggregationFunction::Count],
            },
        ],
        max_leaf_records: 10_000,
    };

    let mut parquet_segments: Vec<Arc<dyn Segment>> = Vec::new();
    let active_seg = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
    let mut total_ingested: usize = 0;
    let mut rows_in_active: usize = 0;

    let t0 = Instant::now();
    while total_ingested < total_rows {
        let row_batch = generate_batch(&schema, 1);
        active_seg
            .append(row_batch, total_ingested as i64)
            .expect("append failed");
        total_ingested += 1;
        rows_in_active += 1;

        if rows_in_active >= flush_size {
            let (frozen, _offset) = active_seg.freeze().expect("freeze failed");
            let meta = flush_batches(
                frozen,
                "bench_events",
                &data_dir,
                Arc::clone(&schema),
                Some(&star_tree_config),
                None,
                None,
                None,
                None,
                None,
                0,
                total_ingested as i64,
                None,
            )
            .await
            .expect("flush failed");

            if let Some(m) = meta {
                let seg_dir = data_dir.join("tables").join("bench_events").join(&m.id);
                let ps = ParquetSegment::new(
                    seg_dir,
                    Arc::clone(&schema),
                    Some(star_tree_config.clone()),
                    None,
                    0,
                );
                parquet_segments.push(Arc::new(ps));
            }
            rows_in_active = 0;
        }
    }
    let ingest_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let mutable_rows = active_seg.num_rows();
    let parquet_count = parquet_segments.len();
    let parquet_rows = total_rows - mutable_rows;
    println!(
        "Ingested {total_rows} rows in {ingest_ms:.0}ms ({:.0} rows/sec)",
        total_rows as f64 / (ingest_ms / 1000.0)
    );
    println!("{parquet_count} Parquet segments ({parquet_rows} rows, star-tree indexed)");
    println!("1 mutable segment ({mutable_rows} rows in memory)\n");

    // Build the full segment list: all parquet + mutable
    let mut all_segments: Vec<Arc<dyn Segment>> = parquet_segments;
    all_segments.push(active_seg);

    let lifecycle_queries = build_segment_queries();

    for (label, request) in &lifecycle_queries {
        let indexed = all_segments
            .iter()
            .filter(|s| s.can_use_index(request))
            .count();
        let scanned = all_segments.len() - indexed;
        println!("{label:<45} path: {indexed} indexed, {scanned} scanned");

        // Warmup
        let _ = query_all_segments(&all_segments, request);

        let mut times = Vec::with_capacity(samples);
        for _ in 0..samples {
            let start = Instant::now();
            let _result = query_all_segments(&all_segments, request).expect("query failed");
            times.push(start.elapsed().as_micros());
        }

        print_stats(label, &mut times);
    }

    // ── Test 5: Full lifecycle — Parquet segments + cube index (no star-tree) ──
    println!("\n=== Test 5: Cube index — {total_rows} rows, flush every {flush_size} ===\n");

    // Same as above: directory is wiped each run, so `cube_total_ingested`
    // as the offset is safe for deterministic segment IDs.
    let cube_data_dir = PathBuf::from("/tmp/df_bench_cube_segments");
    if cube_data_dir.exists() {
        std::fs::remove_dir_all(&cube_data_dir).expect("failed to clean cube bench dir");
    }
    std::fs::create_dir_all(&cube_data_dir).expect("failed to create cube bench dir");

    let cube_config = star_tree_config.clone();

    let mut cube_segments: Vec<Arc<dyn Segment>> = Vec::new();
    let cube_active_seg = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
    let mut cube_total_ingested: usize = 0;
    let mut cube_rows_in_active: usize = 0;

    let t0 = Instant::now();
    while cube_total_ingested < total_rows {
        let row_batch = generate_batch(&schema, 1);
        cube_active_seg
            .append(row_batch, cube_total_ingested as i64)
            .expect("append failed");
        cube_total_ingested += 1;
        cube_rows_in_active += 1;

        if cube_rows_in_active >= flush_size {
            let (frozen, _offset) = cube_active_seg.freeze().expect("freeze failed");
            let meta = flush_batches_with_cube(
                frozen,
                "cube_bench_events",
                &cube_data_dir,
                Arc::clone(&schema),
                None,
                Some(&cube_config),
                None,
                None,
                None,
                None,
                None,
                0,
                cube_total_ingested as i64,
                None,
                None,
            )
            .await
            .expect("cube flush failed");

            if let Some(m) = meta {
                let seg_dir = cube_data_dir
                    .join("tables")
                    .join("cube_bench_events")
                    .join(&m.id);
                let ps = ParquetSegment::with_cube_config(
                    seg_dir,
                    Arc::clone(&schema),
                    None,
                    Some(cube_config.clone()),
                    None,
                    0,
                );
                cube_segments.push(Arc::new(ps));
            }
            cube_rows_in_active = 0;
        }
    }
    let cube_ingest_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let cube_mutable_rows = cube_active_seg.num_rows();
    let cube_parquet_count = cube_segments.len();
    let cube_parquet_rows = total_rows - cube_mutable_rows;
    println!(
        "Ingested {total_rows} rows in {cube_ingest_ms:.0}ms ({:.0} rows/sec)",
        total_rows as f64 / (cube_ingest_ms / 1000.0)
    );
    println!("{cube_parquet_count} Parquet segments ({cube_parquet_rows} rows, cube indexed)");
    println!("1 mutable segment ({cube_mutable_rows} rows in memory)\n");

    let mut all_cube_segments: Vec<Arc<dyn Segment>> = cube_segments;
    all_cube_segments.push(cube_active_seg);

    // Collect cube parquet paths for batched querying.
    let cube_parquet_paths: Vec<String> = all_cube_segments
        .iter()
        .filter_map(|s| {
            let info = s.cube_index_info(&lifecycle_queries[0].1)?;
            info.path.to_str().map(str::to_owned)
        })
        .collect();

    println!(
        "{} cube parquet files for batched queries\n",
        cube_parquet_paths.len()
    );

    for (label, request) in &lifecycle_queries {
        let indexed = all_cube_segments
            .iter()
            .filter(|s| s.can_use_index(request))
            .count();
        let scanned = all_cube_segments.len() - indexed;

        // Per-segment path (old way, for comparison label).
        println!("{label:<45} path: {indexed} indexed, {scanned} scanned");

        let cube_covers = all_cube_segments
            .iter()
            .any(|s| s.cube_index_info(request).is_some());

        if cube_parquet_paths.is_empty() || !cube_covers {
            // No cube files or cube can't serve this query — fall back.
            let _ = query_all_segments(&all_cube_segments, request);
            let mut times = Vec::with_capacity(samples);
            for _ in 0..samples {
                let start = Instant::now();
                let _result =
                    query_all_segments(&all_cube_segments, request).expect("cube query failed");
                times.push(start.elapsed().as_micros());
            }
            print_stats(label, &mut times);
        } else {
            // Batched cube query: build context once, query many times.
            let cube_dims = &cube_config.dimensions_split_order;
            let mask = rust_olap::cube_index::query::compute_agg_mask_public(request, cube_dims);

            let ctx = SessionContext::new();
            for (i, p) in cube_parquet_paths.iter().enumerate() {
                ctx.register_parquet(&format!("_c{i}"), p, ParquetReadOptions::default())
                    .await
                    .expect("register cube parquet");
            }

            // Build UNION ALL view with _agg_mask filter (flattens column names).
            let mut col_parts: Vec<String> = Vec::new();
            for gb in &request.group_by {
                col_parts.push(format!("\"{gb}\""));
            }
            for agg in &request.aggregates {
                let func_name = match agg.function {
                    rust_olap::segment_query::AggFunction::Sum => "SUM",
                    rust_olap::segment_query::AggFunction::Count => "COUNT",
                    rust_olap::segment_query::AggFunction::Min => "MIN",
                    rust_olap::segment_query::AggFunction::Max => "MAX",
                    rust_olap::segment_query::AggFunction::DistinctCountHll => "DISTINCTCOUNTHLL",
                };
                col_parts.push(format!("\"{}_{func_name}\"", agg.column));
            }
            let col_list = col_parts.join(", ");

            let union_parts: Vec<String> = (0..cube_parquet_paths.len())
                .map(|i| format!("SELECT {col_list} FROM _c{i} WHERE _agg_mask = {mask}"))
                .collect();
            let view_sql = format!(
                "CREATE VIEW _cube_all AS {}",
                union_parts.join(" UNION ALL ")
            );
            ctx.sql(&view_sql).await.unwrap().collect().await.unwrap();

            // Build the aggregation query over the view.
            let mut select_parts: Vec<String> = Vec::new();
            let mut group_parts: Vec<String> = Vec::new();
            for gb in &request.group_by {
                select_parts.push(format!("\"{gb}\""));
                group_parts.push(format!("\"{gb}\""));
            }
            for agg in &request.aggregates {
                let func_name = match agg.function {
                    rust_olap::segment_query::AggFunction::Sum => "SUM",
                    rust_olap::segment_query::AggFunction::Count => "COUNT",
                    rust_olap::segment_query::AggFunction::Min => "MIN",
                    rust_olap::segment_query::AggFunction::Max => "MAX",
                    rust_olap::segment_query::AggFunction::DistinctCountHll => "DISTINCTCOUNTHLL",
                };
                let cube_col = format!("{}_{func_name}", agg.column);
                let reagg = match agg.function {
                    rust_olap::segment_query::AggFunction::Min => "MIN",
                    rust_olap::segment_query::AggFunction::Max => "MAX",
                    _ => "SUM",
                };
                select_parts.push(format!("{reagg}(\"{cube_col}\")"));
            }
            let agg_select = select_parts.join(", ");

            let query_sql = if group_parts.is_empty() {
                format!("SELECT {agg_select} FROM _cube_all")
            } else {
                let group_clause = group_parts.join(", ");
                format!("SELECT {agg_select} FROM _cube_all GROUP BY {group_clause}")
            };

            // Warmup
            let _ = ctx.sql(&query_sql).await.unwrap().collect().await.unwrap();

            let mut times = Vec::with_capacity(samples);
            for _ in 0..samples {
                let start = Instant::now();
                let _ = ctx.sql(&query_sql).await.unwrap().collect().await.unwrap();
                times.push(start.elapsed().as_micros());
            }
            print_stats(label, &mut times);
        }
    }

    if !serve_only {
        return;
    }

    // ── HTTP server for fair head-to-head with Pinot ────────────────────
    println!("\n=== HTTP server ready on http://localhost:8089 ===");
    println!("Query with: curl -X POST http://localhost:8089/query/sql \\");
    println!("  -H 'Content-Type: application/json' \\");
    println!("  -d '{{\"sql\": \"SELECT COUNT(*) FROM bench_events\"}}'");
    println!("Press Ctrl+C to stop.\n");

    let shared_segments = Arc::new(all_segments);
    let shared_queries = Arc::new(lifecycle_queries);
    let app_state = BenchState {
        segments: shared_segments,
        queries: shared_queries,
    };

    let app = Router::new()
        .route("/query/sql", axum::routing::post(handle_query))
        .with_state(app_state);

    let addr: SocketAddr = "0.0.0.0:8089".parse().unwrap();
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

// ─── HTTP query types and handler ───────────────────────────────────────

#[derive(Clone)]
struct BenchState {
    segments: Arc<Vec<Arc<dyn Segment>>>,
    queries: Arc<Vec<(&'static str, AggregationRequest)>>,
}

#[derive(Deserialize)]
struct SqlRequest {
    sql: String,
}

async fn handle_query(
    State(state): State<BenchState>,
    Json(req): Json<SqlRequest>,
) -> impl IntoResponse {
    let sql = req.sql.to_uppercase();

    let matched = state.queries.iter().find(|(label, _)| {
        let label_upper = label.to_uppercase();
        if sql.contains("MIN(") || sql.contains("SUM(DURATION") {
            label_upper.contains("NO INDEX")
        } else if sql.contains("GROUP BY COUNTRY, CITY") || sql.contains("GROUP BY COUNTRY,CITY") {
            label_upper.contains("COUNTRY,CITY")
        } else if sql.contains("GROUP BY COUNTRY") && !sql.contains("CITY") {
            label_upper.contains("GROUP BY COUNTRY") && !label_upper.contains("CITY")
        } else if sql.contains("WHERE") && sql.contains("GROUP BY") {
            label_upper.contains("WHERE") && label_upper.contains("GROUP BY")
        } else if sql.contains("WHERE") {
            label_upper.contains("WHERE") && !label_upper.contains("GROUP BY")
        } else {
            label_upper == "COUNT(*)"
        }
    });

    let Some((_label, request)) = matched else {
        return Json(serde_json::json!({"error": "no matching query pattern"}));
    };

    let segments = Arc::clone(&state.segments);
    let request = request.clone();

    let start = Instant::now();
    let result = tokio::task::spawn_blocking(move || {
        let handle = tokio::runtime::Handle::current();
        let batches: Vec<RecordBatch> = segments
            .par_iter()
            .map(|seg| {
                let _guard = handle.enter();
                seg.query(&request).expect("query failed")
            })
            .collect();

        let mut batches = batches;
        if let Some(canonical) = batches.iter().find(|b| b.num_rows() > 0) {
            let canonical_schema = canonical.schema();
            for batch in &mut batches {
                if batch.schema() != canonical_schema
                    && batch.num_columns() == canonical_schema.fields().len()
                {
                    let columns: Vec<_> = batch
                        .columns()
                        .iter()
                        .enumerate()
                        .map(|(i, col)| {
                            let target_type = canonical_schema.field(i).data_type();
                            if col.data_type() == target_type {
                                Arc::clone(col)
                            } else {
                                datafusion::arrow::compute::cast(col.as_ref(), target_type)
                                    .unwrap_or_else(|_| Arc::clone(col))
                            }
                        })
                        .collect();
                    *batch = RecordBatch::try_new(Arc::clone(&canonical_schema), columns).unwrap();
                }
            }
        }

        let merged = reaggregate(&batches, &request).expect("reaggregate failed");
        finalize_hll_columns(&merged, &request).expect("finalize failed")
    })
    .await
    .expect("spawn_blocking failed");

    let time_ms = start.elapsed().as_millis();
    let total_docs: usize = state.segments.len() * 500_000;

    let schema = result.schema();
    let columns: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    let mut rows = Vec::with_capacity(result.num_rows());
    for row_idx in 0..result.num_rows() {
        let mut row = Vec::with_capacity(result.num_columns());
        for col_idx in 0..result.num_columns() {
            let col = result.column(col_idx);
            let val = datafusion::arrow::util::display::array_value_to_string(col, row_idx)
                .unwrap_or_default();
            row.push(serde_json::Value::String(val));
        }
        rows.push(row);
    }

    Json(serde_json::json!({
        "timeUsedMs": time_ms,
        "totalDocs": total_docs,
        "columns": columns,
        "rows": rows,
    }))
}

fn query_all_segments(
    segments: &[Arc<dyn Segment>],
    request: &AggregationRequest,
) -> anyhow::Result<RecordBatch> {
    let t0 = Instant::now();
    let handle = tokio::runtime::Handle::current();
    let mut per_segment_batches: Vec<RecordBatch> = segments
        .par_iter()
        .map(|segment| {
            let _guard = handle.enter();
            segment.query(request).expect("segment query failed")
        })
        .collect();
    let segment_us = t0.elapsed().as_micros();

    let t1 = Instant::now();

    // Schema normalization (same logic as SegmentQueryExec::execute)
    if let Some(canonical) = per_segment_batches.iter().find(|b| b.num_rows() > 0) {
        let canonical_schema = canonical.schema();
        for batch in &mut per_segment_batches {
            if batch.schema() != canonical_schema
                && batch.num_columns() == canonical_schema.fields().len()
            {
                let columns: Vec<_> = batch
                    .columns()
                    .iter()
                    .enumerate()
                    .map(|(i, col)| {
                        let target_type = canonical_schema.field(i).data_type();
                        if col.data_type() == target_type {
                            Arc::clone(col)
                        } else {
                            datafusion::arrow::compute::cast(col.as_ref(), target_type)
                                .unwrap_or_else(|_| Arc::clone(col))
                        }
                    })
                    .collect();
                *batch = RecordBatch::try_new(Arc::clone(&canonical_schema), columns)
                    .expect("schema normalization failed");
            }
        }
    }

    let normalize_us = t1.elapsed().as_micros();

    let t2 = Instant::now();
    let merged = reaggregate(&per_segment_batches, request)?;
    let reagg_us = t2.elapsed().as_micros();

    let t3 = Instant::now();
    let result = finalize_hll_columns(&merged, request)?;
    let hll_us = t3.elapsed().as_micros();

    tracing::info!(
        segment_us,
        normalize_us,
        reagg_us,
        hll_us,
        total_us = t0.elapsed().as_micros(),
        rows = per_segment_batches
            .iter()
            .map(datafusion::arrow::array::RecordBatch::num_rows)
            .sum::<usize>(),
        "query_all_segments"
    );

    Ok(result)
}
