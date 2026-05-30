use std::sync::Arc;
use std::time::Instant;

use datafusion::datasource::MemTable;
use datafusion::prelude::*;

#[tokio::main]
async fn main() {
    let base = "/tmp/df_bench_segments/tables/bench_events";
    let samples = 10;

    // Collect all data.parquet paths
    let mut parquet_files: Vec<String> = Vec::new();
    for entry in std::fs::read_dir(base).expect("read bench dir") {
        let path = entry.unwrap().path().join("data.parquet");
        if path.exists() {
            parquet_files.push(path.to_string_lossy().to_string());
        }
    }
    parquet_files.sort();
    println!("{} parquet files found", parquet_files.len());

    // --- Test A: One SessionContext per file (how FlareDB does it) ---
    {
        let mut times = Vec::with_capacity(samples);
        let sql = "SELECT country, MIN(duration_ms) FROM seg GROUP BY country";

        // warmup
        for f in &parquet_files {
            let ctx = SessionContext::new();
            ctx.register_parquet("seg", f, ParquetReadOptions::default())
                .await
                .unwrap();
            let _ = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        }

        for _ in 0..samples {
            let start = Instant::now();
            for f in &parquet_files {
                let ctx = SessionContext::new();
                ctx.register_parquet("seg", f, ParquetReadOptions::default())
                    .await
                    .unwrap();
                let _ = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            }
            times.push(start.elapsed().as_micros());
        }

        times.sort_unstable();
        let med = times[times.len() / 2];
        let min = times[0];
        let max = times[times.len() - 1];
        println!(
            "A) Per-file SessionContext (FlareDB-style):  med {:.1}ms  min {:.1}ms  max {:.1}ms",
            med as f64 / 1000.0,
            min as f64 / 1000.0,
            max as f64 / 1000.0,
        );
    }

    // --- Test B: Single SessionContext, all files as one table ---
    {
        let ctx = SessionContext::new();
        let sql = "SELECT country, MIN(duration_ms) FROM events GROUP BY country";

        // Read all parquet files into batches, combine into one MemTable
        let mut all_batches = Vec::new();
        for f in &parquet_files {
            let tmp = SessionContext::new();
            tmp.register_parquet("t", f, ParquetReadOptions::default())
                .await
                .unwrap();
            let batches = tmp
                .sql("SELECT * FROM t")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            all_batches.push(batches);
        }
        let schema = all_batches[0][0].schema();
        let mem = MemTable::try_new(schema, all_batches).unwrap();
        ctx.register_table("events", Arc::new(mem)).unwrap();

        // warmup
        let _ = ctx.sql(sql).await.unwrap().collect().await.unwrap();

        let mut times = Vec::with_capacity(samples);
        for _ in 0..samples {
            let start = Instant::now();
            let _ = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            times.push(start.elapsed().as_micros());
        }

        times.sort_unstable();
        let med = times[times.len() / 2];
        let min = times[0];
        let max = times[times.len() - 1];
        println!(
            "B) Single ctx, all data in MemTable:         med {:.1}ms  min {:.1}ms  max {:.1}ms",
            med as f64 / 1000.0,
            min as f64 / 1000.0,
            max as f64 / 1000.0,
        );
    }

    // --- Test C: Single SessionContext, register all parquet files ---
    {
        let ctx = SessionContext::new();
        let sql = "SELECT country, MIN(duration_ms) FROM events GROUP BY country";

        for (i, f) in parquet_files.iter().enumerate() {
            ctx.register_parquet(&format!("seg_{i}"), f, ParquetReadOptions::default())
                .await
                .unwrap();
        }
        // Create a UNION ALL view
        let union_sql: Vec<String> = (0..parquet_files.len())
            .map(|i| format!("SELECT country, duration_ms FROM seg_{i}"))
            .collect();
        let view_sql = format!("CREATE VIEW events AS {}", union_sql.join(" UNION ALL "));
        ctx.sql(&view_sql).await.unwrap().collect().await.unwrap();

        // warmup
        let _ = ctx.sql(sql).await.unwrap().collect().await.unwrap();

        let mut times = Vec::with_capacity(samples);
        for _ in 0..samples {
            let start = Instant::now();
            let _ = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            times.push(start.elapsed().as_micros());
        }

        times.sort_unstable();
        let med = times[times.len() / 2];
        let min = times[0];
        let max = times[times.len() - 1];
        println!(
            "C) Single ctx, parquet files via UNION ALL:   med {:.1}ms  min {:.1}ms  max {:.1}ms",
            med as f64 / 1000.0,
            min as f64 / 1000.0,
            max as f64 / 1000.0,
        );
    }
}
