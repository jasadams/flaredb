//! Reproducible native `SegmentTable` scan benchmark over a frozen local dataset.
//! Cold means first query in this process; the OS page cache is not flushed.
use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, ensure};
use clap::Parser;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::displayable;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use object_store::ObjectStoreExt;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rust_olap::column_cache::DecodedColumnCache;
use rust_olap::index_cache::StarTreeIndexCache;
use rust_olap::object_storage::ObjectStorageConfig;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::parquet_segment::ParquetSegment;
use rust_olap::table_provider::SegmentTable;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Parser)]
struct Args {
    /// Recursively discover data.parquet segments beneath this directory.
    #[arg(long, conflicts_with = "manifest")]
    data_dir: Option<PathBuf>,
    /// JSON array of local Parquet paths, including downloaded Iceberg files.
    #[arg(long, required_unless_present = "data_dir")]
    manifest: Option<PathBuf>,
    /// NAS provenance JSON: scan original S3 objects while using local footers for inventory.
    #[arg(long)]
    s3_provenance: Option<PathBuf>,
    /// JSON array of {name, sql}; table name is events.
    #[arg(long)]
    workload: Option<PathBuf>,
    #[arg(long, default_value_t = 10)]
    samples: usize,
    #[arg(long, default_value_t = 4)]
    threads: usize,
    #[arg(long)]
    output: PathBuf,
    /// Label stored with results (e.g. baseline or cached).
    #[arg(long, default_value = "baseline")]
    label: String,
    /// Limit sorted dataset paths for a smaller experiment; 0 means all.
    #[arg(long, default_value_t = 0)]
    max_files: usize,
    /// Decoded column retention ceiling; default auto, zero disables retention.
    #[arg(long)]
    cache_bytes: Option<usize>,
    /// Shared query and decoded-column budget in bytes.
    #[arg(long, default_value_t = 8 * 1024 * 1024 * 1024)]
    memory_limit_bytes: usize,
}

#[derive(Debug, Deserialize, Serialize)]
struct Query {
    name: String,
    sql: String,
}

#[derive(Debug, Deserialize)]
struct S3Provenance {
    endpoint: String,
    bucket: String,
    objects: Vec<S3Object>,
}

#[derive(Debug, Deserialize)]
struct S3Object {
    #[serde(rename = "Key")]
    key: String,
    #[serde(rename = "Size")]
    size: u64,
    #[serde(rename = "ETag")]
    etag: String,
}

fn discover(dir: &Path, files: &mut Vec<PathBuf>) -> Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            discover(&path, files)?;
        } else if path.file_name().is_some_and(|name| name == "data.parquet") {
            files.push(path.canonicalize()?);
        }
    }
    Ok(())
}

fn rss_kib(field: &str) -> Option<u64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find_map(|line| {
            line.strip_prefix(field)?
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        })
}

fn host_snapshot() -> Result<serde_json::Value> {
    let cpu = std::fs::read_to_string("/proc/cpuinfo")?;
    let status = std::fs::read_to_string("/proc/self/status")?;
    let activity = Command::new("ps")
        .args(["-eo", "pid,ppid,comm,pcpu,pmem,etime", "--sort=-pcpu"])
        .output()?;
    ensure!(
        activity.status.success(),
        "could not capture host process activity"
    );
    Ok(serde_json::json!({
        "captured_utc": chrono::Utc::now().to_rfc3339(),
        "cpu_model": cpu.lines().find_map(|line| line.strip_prefix("model name")?.split_once(':').map(|(_, model)| model.trim())),
        "cpu_affinity": status.lines().find_map(|line| line.strip_prefix("Cpus_allowed_list:").map(str::trim)),
        "available_parallelism": std::thread::available_parallelism()?.get(),
        "loadavg": std::fs::read_to_string("/proc/loadavg")?.trim(),
        "meminfo": std::fs::read_to_string("/proc/meminfo")?,
        // Process names only: command arguments can contain credentials.
        "top_cpu_processes": String::from_utf8(activity.stdout)?.lines().take(25).collect::<Vec<_>>(),
        "scan_concurrency_env": std::env::var("FLAREDB_MAX_CONCURRENT_SCANS").ok(),
        "tokio_worker_threads_env": std::env::var("TOKIO_WORKER_THREADS").ok(),
    }))
}

/// Preserve nulls and types, sort rows to ignore parallel execution order.
fn canonical_result(batches: &[RecordBatch]) -> Result<serde_json::Value> {
    let schema = batches.first().map(|batch| {
        batch.schema().fields().iter().map(|field| serde_json::json!({
            "name": field.name(), "type": field.data_type().to_string(), "nullable": field.is_nullable(),
        })).collect::<Vec<_>>()
    });
    let mut rows = Vec::<Vec<Option<String>>>::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|array| {
                        if array.is_null(row) {
                            Ok(None)
                        } else {
                            array_value_to_string(array, row).map(Some)
                        }
                    })
                    .collect::<Result<_, _>>()?,
            );
        }
    }
    rows.sort();
    Ok(serde_json::json!({"schema": schema, "rows": rows}))
}

fn scan_bytes(plan: &dyn ExecutionPlan) -> usize {
    let own = plan.metrics().map_or(0, |metrics| {
        metrics
            .iter()
            .filter(|metric| metric.value().name() == "bytes_scanned")
            .map(|metric| metric.value().as_usize())
            .sum::<usize>()
    });
    own + plan
        .children()
        .into_iter()
        .map(|child| scan_bytes(child.as_ref()))
        .sum::<usize>()
}

fn cache_stats(cache: &DecodedColumnCache) -> serde_json::Value {
    let stats = cache.stats();
    serde_json::json!({
        "budget_bytes": cache.budget_bytes(), "hits": stats.hits, "misses": stats.misses,
        "evictions": stats.evictions, "bytes": stats.bytes, "entries": stats.entries,
        "decoded_rows": stats.decoded_rows, "decoded_bytes": stats.decoded_bytes,
    })
}

#[derive(Debug)]
struct RemoteSource {
    provenance: Option<S3Provenance>,
    object_config: Option<Arc<ObjectStorageConfig>>,
}

#[derive(Debug)]
struct PreparedDataset {
    // Keep staged segment paths alive through all queries.
    scratch: tempfile::TempDir,
    table: SegmentTable,
    metadata_cache: Arc<ParquetMetadataCache>,
    inventory: Vec<serde_json::Value>,
}

fn dataset_files(args: &Args) -> Result<Vec<PathBuf>> {
    let mut files = if let Some(manifest) = &args.manifest {
        serde_json::from_reader::<_, Vec<PathBuf>>(File::open(manifest)?)?
            .into_iter()
            .map(|path| path.canonicalize())
            .collect::<Result<Vec<_>, _>>()?
    } else {
        let mut files = Vec::new();
        discover(
            args.data_dir
                .as_ref()
                .context("provide --data-dir or --manifest")?,
            &mut files,
        )?;
        files
    };
    files.sort();
    files.dedup();
    if args.max_files > 0 {
        files.truncate(args.max_files);
    }
    ensure!(!files.is_empty(), "dataset contains no Parquet files");
    Ok(files)
}

async fn remote_source(args: &Args) -> Result<RemoteSource> {
    let provenance: Option<S3Provenance> = args
        .s3_provenance
        .as_ref()
        .map(|path| -> Result<_> { Ok(serde_json::from_reader(File::open(path)?)?) })
        .transpose()?;
    let object_config = provenance
        .as_ref()
        .map(|p| -> Result<_> {
            Ok(Arc::new(ObjectStorageConfig {
                endpoint: p.endpoint.clone(),
                bucket: p.bucket.clone(),
                access_key_id: std::env::var("AWS_ACCESS_KEY_ID")
                    .context("AWS_ACCESS_KEY_ID required for S3")?,
                secret_access_key: std::env::var("AWS_SECRET_ACCESS_KEY")
                    .context("AWS_SECRET_ACCESS_KEY required for S3")?,
                region: "us-east-1".into(),
                allow_http: p.endpoint.starts_with("http://"),
            }))
        })
        .transpose()?;
    if let (Some(provenance), Some(config)) = (&provenance, &object_config) {
        let store = rust_olap::object_storage::build_object_store(config)?;
        let checks: Vec<Result<()>> =
            futures::stream::iter(provenance.objects.iter().map(|object| {
                let store = store.clone();
                async move {
                    let meta = store
                        .head(&object_store::path::Path::from(object.key.as_str()))
                        .await?;
                    ensure!(
                        meta.size == object.size,
                        "NAS object size changed: {}",
                        object.key
                    );
                    ensure!(
                        meta.e_tag.as_deref().map(|tag| tag.trim_matches('"'))
                            == Some(object.etag.trim_matches('"')),
                        "NAS object ETag changed: {}",
                        object.key
                    );
                    Ok(())
                }
            }))
            .buffer_unordered(4)
            .collect()
            .await;
        for check in checks {
            check?;
        }
    }
    Ok(RemoteSource {
        provenance,
        object_config,
    })
}

fn prepare_dataset(files: &[PathBuf], remote: &RemoteSource) -> Result<PreparedDataset> {
    let provenance = &remote.provenance;
    let object_config = &remote.object_config;
    let scratch = tempfile::tempdir()?;
    let mut schema = None;
    let mut segments = Vec::new();
    let mut inventory = Vec::new();
    for (index, path) in files.iter().enumerate() {
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)
            .with_context(|| format!("reading footer of {}", path.display()))?;
        let file_schema = builder.schema().clone();
        if let Some(expected) = &schema {
            ensure!(
                expected == &file_schema,
                "schema differs at {}",
                path.display()
            );
        } else {
            schema = Some(file_schema.clone());
        }
        let rows = usize::try_from(builder.metadata().file_metadata().num_rows())?;
        let bytes = std::fs::metadata(path)?.len();
        let valid =
            ParquetSegment::load_bitmap(path.parent().context("Parquet path has no parent")?)?;
        let directory = scratch.path().join(index.to_string());
        std::fs::create_dir(&directory)?;
        if provenance.is_none() {
            std::os::unix::fs::symlink(path, directory.join("data.parquet"))?;
        }
        inventory.push(
            serde_json::json!({"path": path, "bytes": bytes, "rows": rows,
            "valid_rows": valid.as_ref().map(roaring::RoaringBitmap::len)}),
        );
        let segment = if let Some(provenance) = provenance {
            let matching: Vec<_> = provenance
                .objects
                .iter()
                .filter(|o| path.ends_with(&o.key))
                .collect();
            ensure!(
                matching.len() == 1,
                "expected exactly one provenance object for {}",
                path.display()
            );
            let object = matching[0];
            ensure!(
                bytes == object.size,
                "local/provenance size mismatch for {}",
                path.display()
            );
            ParquetSegment::with_index_cache_and_location(
                directory,
                file_schema,
                None,
                None,
                valid.map(|bitmap| Arc::new(std::sync::RwLock::new(bitmap))),
                rows,
                Arc::new(StarTreeIndexCache::new(0)),
                None,
                None,
                None,
                Some(format!("s3://{}/{}", provenance.bucket, object.key)),
                bytes,
            )
            .with_object_store_config(
                object_config
                    .as_ref()
                    .context("S3 configuration missing")?
                    .clone(),
            )
        } else {
            ParquetSegment::new(directory, file_schema, None, valid, rows)
        };
        segments.push(Arc::new(segment));
    }
    let metadata_cache = Arc::new(ParquetMetadataCache::new(files.len() * 2));
    let table = SegmentTable::new(
        schema.context("dataset schema missing")?,
        segments,
        metadata_cache.clone(),
    );
    Ok(PreparedDataset {
        scratch,
        table,
        metadata_cache,
        inventory,
    })
}

fn workload(args: &Args) -> Result<Vec<Query>> {
    let queries: Vec<Query> = if let Some(path) = &args.workload {
        serde_json::from_reader(File::open(path)?)?
    } else {
        vec![
            Query { name: "browser_counts".into(), sql: "SELECT browser, COUNT(*) AS n FROM events GROUP BY browser".into() },
            Query { name: "os_browser_counts".into(), sql: "SELECT os, browser, COUNT(*) AS n FROM events GROUP BY os, browser".into() },
            Query { name: "tenant_device_filtered".into(), sql: "SELECT tenant_id, device_type, COUNT(*) AS n FROM events WHERE browser IS NOT NULL GROUP BY tenant_id, device_type".into() },
            Query { name: "event_time_bounds".into(), sql: "SELECT MIN(event_time) AS oldest, MAX(event_time) AS newest FROM events".into() },
            Query { name: "distinct_sessions".into(), sql: "SELECT event_type, COUNT(DISTINCT session_id) AS n FROM events GROUP BY event_type".into() },
            Query { name: "row_count_control".into(), sql: "SELECT COUNT(*) AS n FROM events".into() },
        ]
    };
    Ok(queries)
}

async fn benchmark_query(
    ctx: &SessionContext,
    query: &Query,
    samples: usize,
    metadata_cache: &ParquetMetadataCache,
    column_cache: &DecodedColumnCache,
) -> Result<serde_json::Value> {
    let query_started_utc = chrono::Utc::now().to_rfc3339();
    let host_before = host_snapshot()?;
    let cache_before = cache_stats(column_cache);
    let mut cold_ms = 0.0;
    let mut warm_ms = Vec::new();
    let mut expected = None;
    let mut physical_plan = String::new();
    let mut bytes_scanned = Vec::new();
    let mut cache_samples = Vec::new();
    for iteration in 0..=samples {
        let start = Instant::now();
        let frame = ctx.sql(&query.sql).await?;
        // Record the actual first execution plan without executing twice.
        let plan = frame.create_physical_plan().await?;
        let plan_text = if iteration == 0 {
            Some(displayable(plan.as_ref()).indent(true).to_string())
        } else {
            None
        };
        let batches = datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx()).await?;
        let elapsed = start.elapsed().as_secs_f64() * 1000.0;
        bytes_scanned.push(scan_bytes(plan.as_ref()));
        cache_samples.push(cache_stats(column_cache));
        let result = canonical_result(&batches)?;
        if iteration == 0 {
            cold_ms = elapsed;
            expected = Some(result);
            physical_plan = plan_text.context("first query plan missing")?;
        } else {
            ensure!(
                expected.as_ref() == Some(&result),
                "result changed for {} at sample {iteration}",
                query.name
            );
            warm_ms.push(elapsed);
        }
    }
    let mut sorted = warm_ms.clone();
    sorted.sort_by(f64::total_cmp);
    let median_ms = if sorted.len().is_multiple_of(2) {
        f64::midpoint(sorted[sorted.len() / 2 - 1], sorted[sorted.len() / 2])
    } else {
        sorted[sorted.len() / 2]
    };
    let result = expected.context("first query result missing")?;
    let digest = format!("{:x}", Sha256::digest(serde_json::to_vec(&result)?));
    eprintln!(
        "{}: first {cold_ms:.2} ms, warm median {median_ms:.2} ms",
        query.name
    );
    Ok(serde_json::json!({"query": query, "first_ms": cold_ms,
        "warm_ms": warm_ms, "median_ms": median_ms, "min_ms": sorted[0],
        "max_ms": sorted[sorted.len()-1], "result_sha256": digest,
        "bytes_scanned_first_then_warm": bytes_scanned,
        "started_utc": query_started_utc, "finished_utc": chrono::Utc::now().to_rfc3339(),
        "host_before": host_before, "host_after": host_snapshot()?,
        "cache_before": cache_before, "cache_after": cache_stats(column_cache),
        "cache_stats_first_then_warm": cache_samples,
        "result": result, "physical_plan": physical_plan, "rss_kib": rss_kib("VmRSS:"),
        "peak_rss_kib": rss_kib("VmHWM:"), "metadata_cache_misses": metadata_cache.miss_count()}))
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let started_utc = chrono::Utc::now().to_rfc3339();
    let host_before = host_snapshot()?;
    ensure!(
        args.samples > 0 && args.threads > 0,
        "samples and threads must be positive"
    );
    let files = dataset_files(&args)?;
    let remote = remote_source(&args).await?;
    let PreparedDataset {
        scratch: _scratch,
        table,
        metadata_cache,
        inventory,
    } = prepare_dataset(&files, &remote)?;
    ensure!(args.memory_limit_bytes > 0, "memory limit must be positive");
    let cache_bytes = args.cache_bytes.unwrap_or(args.memory_limit_bytes);
    ensure!(
        cache_bytes <= args.memory_limit_bytes,
        "cache ceiling exceeds memory limit"
    );
    let memory_pool = Arc::new(rust_olap::cache_memory_pool::SharedCacheMemoryPool::new(
        args.memory_limit_bytes,
    ));
    let column_cache = DecodedColumnCache::with_memory_pool(
        cache_bytes,
        Arc::clone(&memory_pool),
        const { std::num::NonZeroUsize::new(16).unwrap() },
    );
    let config = rust_olap::default_session_config()
        .with_target_partitions(args.threads)
        .with_extension(Arc::clone(&column_cache));
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&memory_pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let ctx = SessionContext::new_with_config_rt(config, runtime);
    if let Some(config) = &remote.object_config {
        rust_olap::register_s3_object_store(&ctx, config)?;
    }
    ctx.register_table("events", Arc::new(table))?;
    let queries = workload(&args)?;
    let start_rss = rss_kib("VmRSS:");
    let mut results = Vec::with_capacity(queries.len());
    for query in &queries {
        results.push(
            benchmark_query(&ctx, query, args.samples, &metadata_cache, &column_cache).await?,
        );
    }
    let result = serde_json::json!({"label": args.label, "samples": args.samples,
        "started_utc": started_utc, "finished_utc": chrono::Utc::now().to_rfc3339(),
        "host_before": host_before, "host_after": host_snapshot()?,
        "cache_bytes": cache_bytes, "cache_final": cache_stats(&column_cache),
        "memory_limit_bytes": args.memory_limit_bytes, "memory_reserved_final": memory_pool.reserved(),
        "memory_reserved_peak": memory_pool.peak_reserved_bytes(),
        "storage": if remote.provenance.is_some() { "nas_s3" } else { "local_download" },
        "threads": args.threads, "cold_definition": "First query execution in process; footer inventory read during setup; OS page cache retained. Later queries may reuse columns from earlier queries.",
        "schema": 1, "dataset": inventory, "start_rss_kib": start_rss,
        "end_rss_kib": rss_kib("VmRSS:"), "peak_rss_kib": rss_kib("VmHWM:"), "queries": results});
    if let Some(parent) = args
        .output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
    {
        std::fs::create_dir_all(parent)?;
    }
    serde_json::to_writer_pretty(File::create(&args.output)?, &result)?;
    Ok(())
}
