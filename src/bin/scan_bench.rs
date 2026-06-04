#![allow(
    clippy::cast_possible_wrap,
    clippy::cast_precision_loss,
    clippy::too_many_lines
)]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::prelude::*;
use rayon::prelude::*;

use rust_olap::parquet_segment::ParquetSegment;
use rust_olap::segment_query::{AggFunction, AggregateExpr, AggregationRequest, Segment};

#[allow(clippy::cast_precision_loss)]
fn micros_to_ms(us: u128) -> f64 {
    us as f64 / 1000.0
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

#[tokio::main]
async fn main() {
    let schema = build_schema();
    let samples = 10;
    let dir = "/tmp/scan_bench/large_20";

    let request = AggregationRequest {
        group_by: vec!["country".to_owned()],
        aggregates: vec![AggregateExpr {
            column: "duration_ms".to_owned(),
            function: AggFunction::Min,
        }],
        predicates: vec![],
        range_predicates: vec![],
        exclusion_predicates: vec![],
    };

    // Build segments
    let mut segments: Vec<Arc<dyn Segment>> = Vec::new();
    let mut parquet_paths: Vec<String> = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|e| e == "parquet") {
            parquet_paths.push(path.to_string_lossy().to_string());
            let tmp = PathBuf::from(format!(
                "/tmp/scan_bench_seg/{}",
                path.file_stem().unwrap().to_string_lossy()
            ));
            std::fs::create_dir_all(&tmp).unwrap();
            let link = tmp.join("data.parquet");
            if !link.exists() {
                std::os::unix::fs::symlink(&path, &link).unwrap();
            }
            let ps = ParquetSegment::new(tmp, Arc::clone(&schema), None, None, 0);
            segments.push(Arc::new(ps));
        }
    }
    parquet_paths.sort();
    println!(
        "{} segments, {} parquet files\n",
        segments.len(),
        parquet_paths.len()
    );

    // Warmup all paths
    for seg in &segments {
        let _ = seg.query(&request);
    }
    {
        let ctx = SessionContext::new();
        for (i, p) in parquet_paths.iter().enumerate() {
            ctx.register_parquet(&format!("t{i}"), p, ParquetReadOptions::default())
                .await
                .unwrap();
        }
        let union_sql: Vec<String> = (0..parquet_paths.len())
            .map(|i| format!("SELECT country, duration_ms FROM t{i}"))
            .collect();
        let view = format!("CREATE VIEW events AS {}", union_sql.join(" UNION ALL "));
        ctx.sql(&view).await.unwrap().collect().await.unwrap();
        let _ = ctx
            .sql("SELECT country, MIN(duration_ms) FROM events GROUP BY country")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
    }

    // ── Test A: FlareDB sequential (current behavior) ──
    {
        let mut times = Vec::with_capacity(samples);
        for _ in 0..samples {
            let start = Instant::now();
            for seg in &segments {
                let _ = seg.query(&request).unwrap();
            }
            times.push(start.elapsed().as_micros());
        }
        times.sort_unstable();
        println!(
            "A) FlareDB sequential           med {:.1}ms  min {:.1}ms",
            micros_to_ms(times[times.len() / 2]),
            micros_to_ms(times[0]),
        );
    }

    // ── Test B: FlareDB parallel via rayon (how df_bench does it) ──
    {
        let mut times = Vec::with_capacity(samples);
        let handle = tokio::runtime::Handle::current();
        for _ in 0..samples {
            let start = Instant::now();
            let _results: Vec<_> = segments
                .par_iter()
                .map(|seg| {
                    let _guard = handle.enter();
                    seg.query(&request).unwrap()
                })
                .collect();
            times.push(start.elapsed().as_micros());
        }
        times.sort_unstable();
        println!(
            "B) FlareDB rayon parallel        med {:.1}ms  min {:.1}ms",
            micros_to_ms(times[times.len() / 2]),
            micros_to_ms(times[0]),
        );
    }

    // ── Test C: Single DataFusion ctx, UNION ALL (what DF CLI does) ──
    {
        let ctx = SessionContext::new();
        for (i, p) in parquet_paths.iter().enumerate() {
            ctx.register_parquet(&format!("t{i}"), p, ParquetReadOptions::default())
                .await
                .unwrap();
        }
        let union_sql: Vec<String> = (0..parquet_paths.len())
            .map(|i| format!("SELECT country, duration_ms FROM t{i}"))
            .collect();
        let view = format!("CREATE VIEW events AS {}", union_sql.join(" UNION ALL "));
        ctx.sql(&view).await.unwrap().collect().await.unwrap();

        let sql = "SELECT country, MIN(duration_ms) FROM events GROUP BY country";
        // warmup
        let _ = ctx.sql(sql).await.unwrap().collect().await.unwrap();

        let mut times = Vec::with_capacity(samples);
        for _ in 0..samples {
            let start = Instant::now();
            let _ = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            times.push(start.elapsed().as_micros());
        }
        times.sort_unstable();
        println!(
            "C) DataFusion single ctx UNION   med {:.1}ms  min {:.1}ms",
            micros_to_ms(times[times.len() / 2]),
            micros_to_ms(times[0]),
        );
    }

    // ── Test D: 20 separate DataFusion contexts, sequential (isolate our overhead) ──
    {
        let mut times = Vec::with_capacity(samples);
        let sql = "SELECT country, MIN(duration_ms) FROM seg GROUP BY country";
        for _ in 0..samples {
            let start = Instant::now();
            for p in &parquet_paths {
                let ctx = SessionContext::new();
                ctx.register_parquet("seg", p, ParquetReadOptions::default())
                    .await
                    .unwrap();
                let _ = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            }
            times.push(start.elapsed().as_micros());
        }
        times.sort_unstable();
        println!(
            "D) 20x SessionContext sequential  med {:.1}ms  min {:.1}ms",
            micros_to_ms(times[times.len() / 2]),
            micros_to_ms(times[0]),
        );
    }

    // ── Test E: 20 separate DataFusion contexts, rayon parallel ──
    {
        let mut times = Vec::with_capacity(samples);
        let handle = tokio::runtime::Handle::current();
        for _ in 0..samples {
            let start = Instant::now();
            let _results: Vec<_> = parquet_paths
                .par_iter()
                .map(|p| {
                    let _guard = handle.enter();
                    let rt = tokio::runtime::Handle::current();
                    tokio::task::block_in_place(|| {
                        rt.block_on(async {
                            let ctx = SessionContext::new();
                            ctx.register_parquet("seg", p, ParquetReadOptions::default())
                                .await
                                .unwrap();
                            ctx.sql("SELECT country, MIN(duration_ms) FROM seg GROUP BY country")
                                .await
                                .unwrap()
                                .collect()
                                .await
                                .unwrap()
                        })
                    })
                })
                .collect();
            times.push(start.elapsed().as_micros());
        }
        times.sort_unstable();
        println!(
            "E) 20x SessionContext rayon      med {:.1}ms  min {:.1}ms",
            micros_to_ms(times[times.len() / 2]),
            micros_to_ms(times[0]),
        );
    }

    // ── Test F: 1 SessionContext reused, 20 sequential register+query ──
    {
        let mut times = Vec::with_capacity(samples);
        for _ in 0..samples {
            let ctx = SessionContext::new();
            let start = Instant::now();
            for (i, p) in parquet_paths.iter().enumerate() {
                let name = format!("seg_{i}");
                ctx.register_parquet(&name, p, ParquetReadOptions::default())
                    .await
                    .unwrap();
                let sql = format!("SELECT country, MIN(duration_ms) FROM {name} GROUP BY country");
                let _ = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
            }
            times.push(start.elapsed().as_micros());
        }
        times.sort_unstable();
        println!(
            "F) 1 ctx reused, 20 sequential   med {:.1}ms  min {:.1}ms",
            micros_to_ms(times[times.len() / 2]),
            micros_to_ms(times[0]),
        );
    }

    // ── Test G: FlareDB cached batched scan (setup once, query many) ──
    {
        // Setup once — register all files, create view
        let scan_ctx = SessionContext::new();
        let needed = rust_olap::parquet_segment::needed_columns(&request);
        let col_list = needed.join(", ");
        for (i, p) in parquet_paths.iter().enumerate() {
            scan_ctx
                .register_parquet(&format!("_seg{i}"), p, ParquetReadOptions::default())
                .await
                .unwrap();
        }
        let union_parts: Vec<String> = (0..parquet_paths.len())
            .map(|i| format!("SELECT {col_list} FROM _seg{i}"))
            .collect();
        let view_sql = format!("CREATE VIEW _scan AS {}", union_parts.join(" UNION ALL "));
        scan_ctx
            .sql(&view_sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        // Warmup query
        let _ = rust_olap::query_exec::execute_scan_query_public(&scan_ctx, "_scan", &request)
            .await
            .unwrap();

        let mut times = Vec::with_capacity(samples);
        for _ in 0..samples {
            let start = Instant::now();
            let _ = rust_olap::query_exec::execute_scan_query_public(&scan_ctx, "_scan", &request)
                .await
                .unwrap();
            times.push(start.elapsed().as_micros());
        }
        times.sort_unstable();
        println!(
            "G) FlareDB cached batched scan   med {:.1}ms  min {:.1}ms",
            micros_to_ms(times[times.len() / 2]),
            micros_to_ms(times[0]),
        );
    }
}
