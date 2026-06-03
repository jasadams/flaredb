mod flight_sql;
mod http_api;

use std::collections::HashMap;
use std::io::IsTerminal;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::Parser;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::memory_pool::{FairSpillPool, TrackConsumersPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::*;
use rust_olap::catalog::{
    Catalog, FieldDef, compute_bloom_filter_hash, compute_inverted_index_hash,
};
use rust_olap::compaction::BackgroundCompactionTask;
use rust_olap::health::{BackgroundTaskHealth, HealthRegistry, TaskHealthRegistry};
use rust_olap::indexer::{BackgroundIndexer, IndexAction, IndexJob};
use rust_olap::ingestion::checkpoint::OffsetCheckpoint;
use rust_olap::ingestion::config::IngestionConfig;
use rust_olap::ingestion::flush::flush_batches;
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::ingestion::mutable_table_provider::MutableTableProvider;
use rust_olap::ingestion::task::IngestionTask;
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::retention::BackgroundRetentionTask;
use rust_olap::schema_provider::OlapSchema;
use rust_olap::segment::write_segment;
use rust_olap::star_tree::StarTreeConfig;
use rust_olap::star_tree::optimizer::{
    STAR_TREE_INDEX_FILENAME, StarTreeOptimizer, StarTreeQueryPlanner,
};
use rust_olap::table_config::TableConfig;
use rust_olap::table_provider::SegmentTable;
use rust_olap::upsert::UpsertConfig;
use rustyline::DefaultEditor;

/// rust-olap — a single-binary columnar OLAP database
#[derive(Debug, Parser)]
#[command(version, about)]
struct Cli {
    /// Directory for persistent data storage (catalog, segments)
    #[arg(long, default_value = "./data")]
    data_dir: PathBuf,

    /// Start HTTP query server on the given address (e.g. 0.0.0.0:8099)
    #[arg(long)]
    http: Option<String>,

    /// Start Arrow Flight SQL server on the given address (e.g. 0.0.0.0:8815)
    #[arg(long)]
    flight: Option<String>,

    /// Bearer token for Flight SQL authentication (env: `FLARE_FLIGHT_TOKEN`)
    #[arg(long, env = "FLARE_FLIGHT_TOKEN")]
    flight_token: Option<String>,

    /// Directory of JSON table configs to load on startup
    #[arg(long)]
    load_tables: Option<PathBuf>,

    /// Query timeout in seconds for the HTTP API (default: 30)
    #[arg(long, default_value = "30", env = "FLARE_QUERY_TIMEOUT_SECS")]
    query_timeout_secs: u64,

    /// Memory limit for `DataFusion` query execution (e.g. 3G, 512M, 1073741824).
    /// Defaults to 75% of available system memory.
    #[arg(long, env = "FLAREDB_MEMORY_LIMIT")]
    memory_limit: Option<String>,

    /// Maximum memory for the star-tree index LRU cache (e.g. 512M, 1G).
    /// Default: 256M. Indexes are loaded lazily on first query and evicted
    /// under memory pressure.
    #[arg(long, default_value = "256M", env = "FLAREDB_INDEX_CACHE_SIZE")]
    index_cache_size: String,

    /// Maximum memory for the inverted index LRU cache (e.g. 256M, 1G).
    /// Default: 256M. Inverted indexes are loaded lazily on first query and
    /// evicted under memory pressure.
    #[arg(
        long,
        default_value = "256M",
        env = "FLAREDB_INVERTED_INDEX_CACHE_SIZE"
    )]
    inverted_index_cache_size: String,

    /// Maximum memory for the bloom filter LRU cache (e.g. 64M, 256M).
    /// Default: 64M. Bloom filters are loaded lazily on first query and
    /// evicted under memory pressure.
    #[arg(long, default_value = "64M", env = "FLAREDB_BLOOM_FILTER_CACHE_SIZE")]
    bloom_filter_cache_size: String,

    /// Override the Kafka broker address for all tables loaded via --load-tables.
    /// Lets the same JSON config files work across environments (e.g. Docker
    /// Compose vs k8s) without duplication.
    #[arg(long, env = "FLAREDB_BROKERS")]
    brokers: Option<String>,
}

/// Tracks the state of a single active streaming ingestion pipeline.
struct ActiveIngestion {
    task: IngestionTask,
    mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>>,
    topic: String,
    partition: i32,
}

/// Mutable REPL state shared across command handlers.
struct ReplState {
    active_ingestions: HashMap<String, ActiveIngestion>,
    indexer: BackgroundIndexer,
    retention_task: BackgroundRetentionTask,
    compaction_task: BackgroundCompactionTask,
    mutable_segments_registry: rust_olap::query_exec::MutableSegmentsRegistry,
    health_registry: HealthRegistry,
    /// Keeps the `Arc` alive so task monitors and `AppState` share the same
    /// registry. Not read directly from `ReplState`.
    #[expect(
        dead_code,
        reason = "ownership anchor for Arc shared with AppState and task monitors"
    )]
    task_health: TaskHealthRegistry,
    /// Optional memory pressure monitor (only active when `--memory-limit` is
    /// set). Kept alive so the background polling task continues running and
    /// `shutdown()` can be called on cleanup. Not read directly — the shared
    /// `memory_pressure_flag` is what ingestion tasks poll.
    memory_pressure_monitor: Option<rust_olap::ingestion::memory_pressure::MemoryPressureMonitor>,
    /// Shared flag set by the memory pressure monitor. Ingestion tasks poll
    /// this to decide whether to trigger emergency flushes.
    memory_pressure_flag: Arc<std::sync::atomic::AtomicBool>,
    /// Shared PK index registry for upsert tables. Ingestion tasks register
    /// their `PartitionUpsertManager` here; the PK optimizer reads from it.
    pk_index_registry: rust_olap::upsert::PkIndexRegistry,
}

impl ReplState {
    fn new(
        catalog: Arc<RwLock<Catalog>>,
        data_dir: PathBuf,
        health_registry: HealthRegistry,
        task_health: TaskHealthRegistry,
    ) -> Self {
        Self {
            active_ingestions: HashMap::new(),
            indexer: BackgroundIndexer::new(Arc::clone(&catalog), data_dir.clone()),
            retention_task: BackgroundRetentionTask::new(Arc::clone(&catalog), data_dir.clone()),
            compaction_task: BackgroundCompactionTask::new(catalog, data_dir),
            mutable_segments_registry: Arc::new(RwLock::new(HashMap::new())),
            health_registry,
            task_health,
            memory_pressure_monitor: None,
            memory_pressure_flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            pk_index_registry: rust_olap::upsert::new_pk_index_registry(),
        }
    }
}

/// Spawn a monitoring task that awaits a background task's `JoinHandle` and
/// updates the [`TaskHealthRegistry`] when the task completes (normally, via
/// panic, or via cancellation).
///
/// The initial status is set to `"running"`. If the handle resolves with `Ok`,
/// the status is updated to `"stopped"`. If it resolves with a `JoinError`,
/// the status is set to `"panicked"` or `"error"` with the error message.
fn spawn_task_monitor(
    name: &str,
    handle: tokio::task::JoinHandle<()>,
    registry: &TaskHealthRegistry,
) {
    let name = name.to_owned();
    let registry = Arc::clone(registry);

    // Set initial "running" status.
    {
        let mut reg = registry
            .write()
            .expect("task health registry lock poisoned");
        reg.insert(
            name.clone(),
            BackgroundTaskHealth {
                name: name.clone(),
                status: "running".to_owned(),
                error: None,
            },
        );
    }

    tokio::spawn(async move {
        match handle.await {
            Ok(()) => {
                // Task completed normally (shutdown).
                let mut reg = registry
                    .write()
                    .expect("task health registry lock poisoned");
                if let Some(entry) = reg.get_mut(&name) {
                    "stopped".clone_into(&mut entry.status);
                }
            }
            Err(e) => {
                let (status, error_msg) = if e.is_panic() {
                    ("panicked", format!("task panicked: {e}"))
                } else {
                    ("error", format!("task cancelled: {e}"))
                };
                tracing::error!(task = %name, "background task failed: {error_msg}");
                let mut reg = registry
                    .write()
                    .expect("task health registry lock poisoned");
                if let Some(entry) = reg.get_mut(&name) {
                    status.clone_into(&mut entry.status);
                    entry.error = Some(error_msg);
                }
            }
        }
    });
}

/// Parse a human-readable memory size string into bytes.
///
/// Supports bare numbers (interpreted as bytes) and suffixes K/M/G/T
/// (case-insensitive, powers of 1024). Decimal values are supported
/// (e.g. "1.5G"). All arithmetic uses integer math (u128) to avoid
/// floating-point precision loss.
fn parse_memory_size(s: &str) -> Result<usize> {
    let s = s.trim();
    if s.is_empty() {
        bail!("empty memory size string");
    }

    let last = s.as_bytes()[s.len() - 1];
    let (num_str, multiplier) = if last.is_ascii_digit() {
        (s, 1_u128)
    } else {
        let suffix = last.to_ascii_uppercase();
        let mult: u128 = match suffix {
            b'K' => 1024,
            b'M' => 1024 * 1024,
            b'G' => 1024 * 1024 * 1024,
            b'T' => 1024 * 1024 * 1024 * 1024,
            _ => bail!(
                "unknown memory size suffix '{}': expected K, M, G, or T",
                last as char
            ),
        };
        (&s[..s.len() - 1], mult)
    };

    let bytes_u128 = if let Some((int_part, frac_part)) = num_str.split_once('.') {
        let whole: u128 = if int_part.is_empty() {
            0
        } else {
            int_part
                .parse()
                .with_context(|| format!("invalid memory size number: '{num_str}'"))?
        };
        let frac_val: u128 = frac_part
            .parse()
            .with_context(|| format!("invalid memory size number: '{num_str}'"))?;
        let frac_digits: u32 = frac_part
            .len()
            .try_into()
            .context("fractional part too long")?;
        let divisor: u128 = 10_u128.pow(frac_digits);
        whole * multiplier + (frac_val * multiplier) / divisor
    } else {
        let value: u128 = num_str
            .parse()
            .with_context(|| format!("invalid memory size number: '{num_str}'"))?;
        value * multiplier
    };

    usize::try_from(bytes_u128).with_context(|| format!("memory size too large: '{s}'"))
}

/// The cgroup v1 sentinel value for "no limit" (`LONG_MAX` page-aligned down to 4096 bytes).
const CGROUP_V1_NO_LIMIT: usize = 9_223_372_036_854_771_712;

/// Detect the available memory on the current system.
///
/// On Linux, tries cgroup limits first (v2, then v1), then falls back to
/// `/proc/meminfo`. This correctly handles containers where cgroup limits
/// are lower than the host's physical memory.
///
/// Returns `None` on non-Linux platforms or if detection fails.
#[cfg(target_os = "linux")]
fn detect_available_memory() -> Option<usize> {
    // Cgroup v2: /sys/fs/cgroup/memory.max
    if let Ok(contents) = std::fs::read_to_string("/sys/fs/cgroup/memory.max") {
        let trimmed = contents.trim();
        if trimmed != "max"
            && let Ok(bytes) = trimmed.parse::<usize>()
        {
            return Some(bytes);
        }
    }

    // Cgroup v1: /sys/fs/cgroup/memory/memory.limit_in_bytes
    if let Ok(contents) = std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes")
        && let Ok(bytes) = contents.trim().parse::<usize>()
        && bytes < CGROUP_V1_NO_LIMIT
    {
        return Some(bytes);
    }

    // /proc/meminfo: MemTotal line (value is in kB).
    if let Ok(contents) = std::fs::read_to_string("/proc/meminfo") {
        for line in contents.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                let rest = rest.trim();
                // Format is "12345 kB"
                if let Some(kb_str) = rest.strip_suffix("kB").or_else(|| rest.strip_suffix("KB"))
                    && let Ok(kb) = kb_str.trim().parse::<usize>()
                {
                    return Some(kb * 1024);
                }
            }
        }
    }

    None
}

#[cfg(not(target_os = "linux"))]
fn detect_available_memory() -> Option<usize> {
    None
}

/// Compute the `DataFusion` memory pool limit based on CLI flag, env var,
/// or auto-detection. Returns 0 if no limit could be determined.
fn resolve_memory_limit(cli_memory_limit: Option<&str>) -> Result<usize> {
    if let Some(limit_str) = cli_memory_limit {
        let bytes = parse_memory_size(limit_str)
            .with_context(|| format!("invalid --memory-limit value: '{limit_str}'"))?;
        if bytes == 0 {
            bail!("--memory-limit must be greater than zero");
        }
        return Ok(bytes);
    }

    // Auto-detect: 75% of available memory (integer math: total - total/4).
    if let Some(total) = detect_available_memory() {
        let limit = total - total / 4;
        tracing::info!(
            detected_mb = total / (1024 * 1024),
            limit_mb = limit / (1024 * 1024),
            "Auto-detected system memory, using 75% for DataFusion memory pool"
        );
        return Ok(limit);
    }

    tracing::warn!(
        "Could not detect system memory. DataFusion will run without a memory pool limit."
    );
    Ok(0)
}

#[tokio::main]
#[allow(clippy::too_many_lines)]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("rust_olap=info")),
        )
        .with_target(false)
        .without_time()
        .init();

    let cli = Cli::parse();
    let start_time = Instant::now();

    let metrics_handle = {
        let builder = metrics_exporter_prometheus::PrometheusBuilder::new();
        match builder.install_recorder() {
            Ok(handle) => Some(handle),
            Err(e) => {
                tracing::warn!("failed to install Prometheus recorder: {e}");
                None
            }
        }
    };

    std::fs::create_dir_all(&cli.data_dir).with_context(|| {
        format!(
            "failed to create data directory: {}",
            cli.data_dir.display()
        )
    })?;

    let data_dir = cli.data_dir.canonicalize().with_context(|| {
        format!(
            "failed to resolve data directory: {}",
            cli.data_dir.display()
        )
    })?;

    let catalog = Catalog::load(&data_dir).context("failed to load catalog")?;
    let catalog_arc = Arc::new(RwLock::new(catalog));
    let health_registry: HealthRegistry = Arc::new(RwLock::new(HashMap::new()));
    let task_health: TaskHealthRegistry = Arc::new(RwLock::new(HashMap::new()));

    // Parse inverted index cache size and create the shared LRU cache.
    let inverted_cache_bytes =
        parse_memory_size(&cli.inverted_index_cache_size).with_context(|| {
            format!(
                "invalid --inverted-index-cache-size value: '{}'",
                cli.inverted_index_cache_size
            )
        })?;
    let inverted_cache = Arc::new(rust_olap::index_cache::InvertedIndexCache::new(
        inverted_cache_bytes,
    ));
    tracing::info!(
        inverted_cache_mb = inverted_cache_bytes / (1024 * 1024),
        "Inverted index LRU cache configured"
    );

    // Parse bloom filter cache size and create the shared LRU cache.
    let bloom_cache_bytes =
        parse_memory_size(&cli.bloom_filter_cache_size).with_context(|| {
            format!(
                "invalid --bloom-filter-cache-size value: '{}'",
                cli.bloom_filter_cache_size
            )
        })?;
    let bloom_cache = Arc::new(rust_olap::index_cache::BloomFilterCache::new(
        bloom_cache_bytes,
    ));
    tracing::info!(
        bloom_cache_mb = bloom_cache_bytes / (1024 * 1024),
        "Bloom filter LRU cache configured"
    );

    let olap_schema = OlapSchema::new(
        Arc::clone(&catalog_arc),
        Arc::clone(&inverted_cache),
        Arc::clone(&bloom_cache),
    );

    let mut repl_state = ReplState::new(
        Arc::clone(&catalog_arc),
        data_dir.clone(),
        Arc::clone(&health_registry),
        Arc::clone(&task_health),
    );

    // Parse index cache size and create the shared LRU cache.
    let index_cache_bytes = parse_memory_size(&cli.index_cache_size).with_context(|| {
        format!(
            "invalid --index-cache-size value: '{}'",
            cli.index_cache_size
        )
    })?;
    let index_cache = Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(
        index_cache_bytes,
    ));
    tracing::info!(
        index_cache_mb = index_cache_bytes / (1024 * 1024),
        "Star-tree index LRU cache configured"
    );

    // Build a custom SessionState with the star-tree optimizer rule and PK
    // index optimizer, plus extension planners so aggregation queries can be
    // served from pre-computed star-tree indexes and point lookups on upsert
    // tables can use the in-memory PK index.
    let optimizer = StarTreeOptimizer::new(Arc::clone(&catalog_arc));
    let pk_optimizer = rust_olap::pk_optimizer::PkIndexOptimizer::new(Arc::clone(&catalog_arc));
    let segment_query_planner = SegmentQueryPlanner::new(
        Arc::clone(&catalog_arc),
        data_dir.clone(),
        index_cache,
        Some(Arc::clone(&inverted_cache)),
        Some(Arc::clone(&bloom_cache)),
    )
    .with_mutable_segments(Arc::clone(&repl_state.mutable_segments_registry));
    let pk_lookup_planner = rust_olap::pk_optimizer::PkLookupPlanner::new(
        Arc::clone(&repl_state.pk_index_registry),
        data_dir.clone(),
    );
    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(pk_lookup_planner), Arc::new(segment_query_planner)],
    };
    let config = SessionConfig::new().with_information_schema(true);

    let memory_limit_bytes = resolve_memory_limit(cli.memory_limit.as_deref())?;

    let state = if memory_limit_bytes > 0 {
        const TOP_CONSUMERS: std::num::NonZeroUsize = const {
            // 5 is non-zero; verified at compile time.
            std::num::NonZeroUsize::new(5).unwrap()
        };
        let pool = Arc::new(TrackConsumersPool::new(
            FairSpillPool::new(memory_limit_bytes),
            TOP_CONSUMERS,
        ));
        let runtime_env = RuntimeEnvBuilder::new()
            .with_memory_pool(pool)
            .build_arc()
            .context("failed to build DataFusion RuntimeEnv with memory pool")?;

        tracing::info!(
            memory_limit_mb = memory_limit_bytes / (1024 * 1024),
            "DataFusion memory pool configured"
        );

        SessionStateBuilder::new()
            .with_config(config)
            .with_runtime_env(runtime_env)
            .with_default_features()
            .with_optimizer_rule(Arc::new(pk_optimizer))
            .with_optimizer_rule(Arc::new(optimizer))
            .with_query_planner(Arc::new(query_planner))
            .build()
    } else {
        SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .with_optimizer_rule(Arc::new(pk_optimizer))
            .with_optimizer_rule(Arc::new(optimizer))
            .with_query_planner(Arc::new(query_planner))
            .build()
    };
    let ctx = SessionContext::new_with_state(state);

    ctx.register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());

    ctx.catalog("datafusion")
        .context("default catalog not found")?
        .register_schema("public", Arc::new(olap_schema))
        .context("failed to register OLAP schema")?;
    repl_state.indexer.start();
    repl_state.retention_task.start();
    repl_state.compaction_task.start();

    // Monitor background tasks for panics and update the health registry.
    if let Some(h) = repl_state.indexer.take_handle() {
        spawn_task_monitor("indexer", h, &task_health);
    }
    if let Some(h) = repl_state.retention_task.take_handle() {
        spawn_task_monitor("retention", h, &task_health);
    }
    if let Some(h) = repl_state.compaction_task.take_handle() {
        spawn_task_monitor("compaction", h, &task_health);
    }

    // Start memory pressure monitor when a memory limit is configured.
    // The monitor polls RSS and sets a shared flag that ingestion tasks
    // check to trigger emergency flushes and pause Kafka consumption.
    if memory_limit_bytes > 0 {
        let mut monitor =
            rust_olap::ingestion::memory_pressure::MemoryPressureMonitor::new(memory_limit_bytes);
        repl_state.memory_pressure_flag = monitor.pressure_flag();
        monitor.start();
        if let Some(h) = monitor.take_handle() {
            spawn_task_monitor("memory_pressure", h, &task_health);
        }
        repl_state.memory_pressure_monitor = Some(monitor);
    }

    // Recover any ingestions that were active before the last shutdown.
    recover_ingestions(&ctx, &data_dir, &catalog_arc, &mut repl_state)?;

    // Auto-load table configs from a directory if --load-tables was specified.
    // This must run BEFORE recover_indexes so that config changes from JSON
    // files are applied to the catalog first — otherwise recover_indexes
    // compares against stale config hashes and queues zero rebuild jobs.
    if let Some(ref tables_dir) = cli.load_tables {
        load_table_configs(
            &ctx,
            tables_dir,
            &data_dir,
            &catalog_arc,
            &mut repl_state,
            cli.brokers.as_deref(),
        )?;
    }

    recover_indexes(&catalog_arc, &data_dir, &repl_state)?;

    let http_addr: Option<SocketAddr> = cli
        .http
        .as_ref()
        .map(|addr_str| {
            addr_str
                .parse()
                .with_context(|| format!("invalid HTTP listen address: {addr_str}"))
        })
        .transpose()?;

    let flight_addr: Option<SocketAddr> = cli
        .flight
        .as_ref()
        .map(|addr_str| {
            addr_str
                .parse()
                .with_context(|| format!("invalid Flight SQL listen address: {addr_str}"))
        })
        .transpose()?;

    if std::io::stdin().is_terminal() {
        // Interactive mode — start HTTP server in the background if requested,
        // print help text, and run the REPL.
        if let Some(addr) = http_addr {
            let http_state = http_api::AppState {
                ctx: ctx.clone(),
                catalog: Arc::clone(&catalog_arc),
                start_time,
                ingestion_health: Arc::clone(&health_registry),
                task_health: Arc::clone(&task_health),
                query_timeout: Duration::from_secs(cli.query_timeout_secs),
                metrics_handle: metrics_handle.clone(),
            };
            tokio::spawn(async move {
                if let Err(e) = http_api::start_http_server(addr, http_state).await {
                    eprintln!("HTTP server error: {e:#}");
                }
            });
        }

        if let Some(addr) = flight_addr {
            let flight_ctx = ctx.clone();
            let flight_token = cli.flight_token.clone();
            tokio::spawn(async move {
                if let Err(e) =
                    flight_sql::start_flight_sql_server(addr, flight_ctx, flight_token).await
                {
                    eprintln!("Flight SQL server error: {e:#}");
                }
            });
        }

        println!("rust-olap v{}", env!("CARGO_PKG_VERSION"));
        println!("Data directory: {}", data_dir.display());
        println!("Commands:");
        println!(
            "  .table <config.json>                         — create table from config (schema + ingestion + indexes)"
        );
        println!(
            "  .load <path> <table_name>                    — load a CSV or Parquet file as a table"
        );
        println!(
            "  .create <table> '<schema_json>'               — create an empty table from schema"
        );
        println!("  .tables                                      — list registered tables");
        println!("  .schema <table_name>                         — show table schema");
        println!(
            "  .drop <table_name>                           — drop a table and delete its data"
        );
        println!(
            "  .index <table> set '<json>'                  — set star-tree index config on a table"
        );
        println!("  .index <table> drop                          — drop the star-tree index");
        println!("  .index <table> status                        — show index build status");
        println!("  .index <table> show                          — show current index config");
        println!("  .index                                       — list tables with indexes");
        println!(
            "  .ingest <topic> <table> [--brokers host:port] — start streaming ingestion from Kafka"
        );
        println!(
            "  .stop <table_name>                           — stop streaming ingestion and flush"
        );
        println!(
            "  .flush <table_name>                          — force-flush mutable segments to Parquet"
        );
        println!("  .transform <table> set '<json>'               — set transform configs");
        println!("  .transform <table> show                      — show current transforms");
        println!("  .transform <table> clear                     — clear transforms");
        println!(
            "  .retention <table> <duration>                — set retention (e.g. 90d, 24h, 30m)"
        );
        println!("  .retention <table> off                       — clear retention period");
        println!("  .retention <table>                           — show current retention period");
        println!("  .inverted <table> set <col1,col2,...>         — set inverted index columns");
        println!("  .inverted <table> show                       — show inverted index config");
        println!("  .inverted <table> clear                      — clear inverted index config");
        println!(
            "  .bloom <table> set <col1,col2,...>            — enable Parquet bloom filters on columns"
        );
        println!("  .bloom <table> show                          — show bloom filter config");
        println!("  .bloom <table> clear                         — clear bloom filter config");
        println!("  .status                                      — show active ingestion tasks");
        println!("  .quit                                        — exit");
        println!("  <SQL>                                        — run a SQL query");
        println!();

        repl_loop(&ctx, &data_dir, &catalog_arc, &mut repl_state).await?;
    } else if http_addr.is_some() || flight_addr.is_some() {
        // Server mode (non-TTY + --http and/or --flight): run the server(s)
        // in the foreground and block until Ctrl+C.
        println!("FlareDB server mode");
        println!("Data directory: {}", data_dir.display());
        println!("Running in server mode (no REPL). Press Ctrl+C to stop.");

        if let Some(addr) = http_addr {
            let http_state = http_api::AppState {
                ctx: ctx.clone(),
                catalog: Arc::clone(&catalog_arc),
                start_time,
                ingestion_health: Arc::clone(&health_registry),
                task_health: Arc::clone(&task_health),
                query_timeout: Duration::from_secs(cli.query_timeout_secs),
                metrics_handle: metrics_handle.clone(),
            };
            tokio::spawn(async move {
                if let Err(e) = http_api::start_http_server(addr, http_state).await {
                    eprintln!("HTTP server error: {e:#}");
                }
            });
        }

        if let Some(addr) = flight_addr {
            let flight_ctx = ctx.clone();
            let flight_token = cli.flight_token.clone();
            tokio::spawn(async move {
                if let Err(e) =
                    flight_sql::start_flight_sql_server(addr, flight_ctx, flight_token).await
                {
                    eprintln!("Flight SQL server error: {e:#}");
                }
            });
        }

        tokio::signal::ctrl_c()
            .await
            .context("failed to listen for Ctrl+C")?;
        println!("Shutting down...");
    } else {
        bail!(
            "stdin is not a terminal and neither --http nor --flight was specified. Nothing to do."
        );
    }

    // Flush all active ingestions before shutting down background tasks.
    // Each ingestion task's shutdown() performs a final flush of buffered
    // data to Parquet and checkpoints the Kafka offset.
    for (table_name, mut ingestion) in repl_state.active_ingestions.drain() {
        if let Err(e) = ingestion.task.shutdown().await {
            eprintln!("Warning: failed to flush ingestion for {table_name}: {e:#}");
        }
    }
    // Clear the mutable segments registry. Any ingestion that flushed
    // successfully has its data in Parquet; entries for failed flushes are
    // removed here too, since the process is exiting regardless.
    match repl_state.mutable_segments_registry.write() {
        Ok(mut registry) => registry.clear(),
        Err(e) => eprintln!("Warning: mutable segments registry lock poisoned on shutdown: {e}"),
    }

    repl_state.indexer.shutdown().await;
    repl_state.retention_task.shutdown().await;
    repl_state.compaction_task.shutdown().await;
    if let Some(ref monitor) = repl_state.memory_pressure_monitor {
        monitor.shutdown();
    }
    Ok(())
}

async fn repl_loop(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let mut rl = DefaultEditor::new()?;

    loop {
        let line = match rl.readline("sql> ") {
            Ok(line) => line,
            Err(
                rustyline::error::ReadlineError::Interrupted | rustyline::error::ReadlineError::Eof,
            ) => break,
            Err(e) => {
                eprintln!("Error: {e}");
                break;
            }
        };

        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        let _ = rl.add_history_entry(trimmed);

        match handle_input(ctx, trimmed, data_dir, catalog, repl_state).await {
            Ok(should_quit) => {
                if should_quit {
                    break;
                }
            }
            Err(e) => eprintln!("Error: {e:#}"),
        }
    }

    Ok(())
}

#[allow(clippy::too_many_lines)]
async fn handle_input(
    ctx: &SessionContext,
    input: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<bool> {
    if input.eq_ignore_ascii_case(".quit") || input.eq_ignore_ascii_case(".exit") {
        return Ok(true);
    }

    if input.eq_ignore_ascii_case(".tables") {
        handle_tables(catalog)?;
        return Ok(false);
    }

    if input.eq_ignore_ascii_case(".status") {
        handle_status(repl_state);
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".schema") {
        let table_name = rest.trim();
        if table_name.is_empty() {
            println!("Usage: .schema <table_name>");
            return Ok(false);
        }
        handle_schema(catalog, table_name)?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".drop") {
        let table_name = rest.trim();
        if table_name.is_empty() {
            println!("Usage: .drop <table_name>");
            return Ok(false);
        }
        if repl_state.active_ingestions.contains_key(table_name) {
            handle_stop(ctx, table_name, catalog, repl_state).await?;
        }
        handle_drop(catalog, data_dir, table_name)?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".index") {
        handle_index(catalog, data_dir, rest.trim(), repl_state)?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".transform") {
        handle_transform(catalog, rest.trim())?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".retention") {
        handle_retention(catalog, rest.trim())?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".inverted") {
        handle_inverted(catalog, rest.trim())?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".bloom") {
        handle_bloom(catalog, rest.trim())?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".table") {
        let path = rest.trim();
        if path.is_empty() {
            println!("Usage: .table <path_to_config.json>");
            return Ok(false);
        }
        apply_table_config(ctx, Path::new(path), data_dir, catalog, repl_state)?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".create") {
        handle_create(catalog, rest.trim())?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".load") {
        let parts: Vec<&str> = rest.split_whitespace().collect();
        if parts.len() != 2 {
            println!("Usage: .load <path> <table_name>");
            return Ok(false);
        }
        let path = parts[0];
        let table_name = parts[1];
        handle_load(catalog, data_dir, path, table_name, repl_state).await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".ingest") {
        handle_ingest(ctx, rest.trim(), data_dir, catalog, repl_state)?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".stop") {
        let table_name = rest.trim();
        if table_name.is_empty() {
            println!("Usage: .stop <table_name>");
            return Ok(false);
        }
        handle_stop(ctx, table_name, catalog, repl_state).await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".flush") {
        let table_name = rest.trim();
        if table_name.is_empty() {
            println!("Usage: .flush <table_name>");
            return Ok(false);
        }
        handle_flush(table_name, data_dir, catalog, repl_state).await?;
        return Ok(false);
    }

    if input.starts_with('.') {
        println!("Unknown command: {input}");
        return Ok(false);
    }

    let start = Instant::now();
    let df = ctx.sql(input).await?;
    let results = df.collect().await?;
    let elapsed = start.elapsed();

    let row_count: usize = results
        .iter()
        .map(datafusion::arrow::array::RecordBatch::num_rows)
        .sum();

    datafusion::common::arrow::util::pretty::print_batches(&results)?;
    println!("{row_count} row(s) in {elapsed:.2?}");

    Ok(false)
}

/// Scan the catalog for tables with star-tree configs and verify that every
/// segment has a valid, up-to-date index file on disk. Segments with missing
/// or outdated indexes are queued for background (re)building.
///
/// Also cleans up orphaned `.startree.idx.tmp` files left behind by incomplete
/// builds (e.g. from a crash during index construction).
///
/// Called once during startup, after the background indexer is started.
struct TableIndexInfo {
    name: String,
    star_tree_config: Option<StarTreeConfig>,
    inverted_columns: Option<Vec<String>>,
    bloom_configs: Option<Vec<rust_olap::catalog::BloomFilterColumnConfig>>,
    segments: Vec<rust_olap::catalog::SegmentMetadata>,
}

fn collect_star_tree_jobs(table: &TableIndexInfo, table_dir: &Path) -> Vec<IndexJob> {
    let Some(ref config) = table.star_tree_config else {
        return Vec::new();
    };
    let config_hash = config.config_hash();
    let mut jobs = Vec::new();
    for seg in &table.segments {
        let seg_dir = table_dir.join(&seg.id);
        let tmp_path = seg_dir.join(format!("{STAR_TREE_INDEX_FILENAME}.tmp"));
        if tmp_path.exists() {
            if let Err(e) = std::fs::remove_file(&tmp_path) {
                eprintln!("Warning: failed to clean up {}: {e}", tmp_path.display());
            }
        }
        let needs_build = match &seg.index_config_hash {
            None => true,
            Some(existing_hash) if existing_hash != &config_hash => true,
            Some(_) => !seg_dir.join(STAR_TREE_INDEX_FILENAME).exists(),
        };
        if needs_build {
            jobs.push(IndexJob {
                table_name: table.name.clone(),
                segment_id: seg.id.clone(),
                action: IndexAction::StarTree {
                    config: config.clone(),
                    config_hash: config_hash.clone(),
                },
            });
        }
    }
    jobs
}

fn collect_inverted_index_jobs(table: &TableIndexInfo, table_dir: &Path) -> Vec<IndexJob> {
    let Some(ref columns) = table.inverted_columns else {
        return Vec::new();
    };
    let config_hash = compute_inverted_index_hash(columns);
    let mut jobs = Vec::new();
    for seg in &table.segments {
        let seg_dir = table_dir.join(&seg.id);
        let tmp_path = seg_dir.join(format!(
            "{}.tmp",
            rust_olap::inverted_index::INVERTED_INDEX_FILENAME
        ));
        if tmp_path.exists() {
            if let Err(e) = std::fs::remove_file(&tmp_path) {
                eprintln!("Warning: failed to clean up {}: {e}", tmp_path.display());
            }
        }
        let needs_build = match &seg.inverted_index_hash {
            None => true,
            Some(existing_hash) if existing_hash != &config_hash => true,
            Some(_) => !seg_dir
                .join(rust_olap::inverted_index::INVERTED_INDEX_FILENAME)
                .exists(),
        };
        if needs_build {
            jobs.push(IndexJob {
                table_name: table.name.clone(),
                segment_id: seg.id.clone(),
                action: IndexAction::InvertedIndex {
                    columns: columns.clone(),
                    config_hash: config_hash.clone(),
                },
            });
        }
    }
    jobs
}

fn collect_bloom_filter_jobs(table: &TableIndexInfo, table_dir: &Path) -> Vec<IndexJob> {
    let Some(ref configs) = table.bloom_configs else {
        return Vec::new();
    };
    let config_hash = compute_bloom_filter_hash(configs);
    let mut jobs = Vec::new();
    for seg in &table.segments {
        let seg_dir = table_dir.join(&seg.id);
        let rebuilding_path = seg_dir.join("data.parquet.rebuilding");
        if rebuilding_path.exists() {
            if let Err(e) = std::fs::remove_file(&rebuilding_path) {
                eprintln!(
                    "Warning: failed to clean up {}: {e}",
                    rebuilding_path.display()
                );
            }
        }
        let needs_build = seg
            .bloom_filter_hash
            .as_ref()
            .map_or(true, |existing_hash| existing_hash != &config_hash);
        if needs_build {
            jobs.push(IndexJob {
                table_name: table.name.clone(),
                segment_id: seg.id.clone(),
                action: IndexAction::BloomFilter {
                    configs: configs.clone(),
                    config_hash: config_hash.clone(),
                },
            });
        }
    }
    jobs
}

fn recover_indexes(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    repl_state: &ReplState,
) -> Result<()> {
    let tables: Vec<TableIndexInfo> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.list_tables()
            .into_iter()
            .filter_map(|name| {
                let table = cat.get_table(name)?;
                let has_any_index = table.star_tree_config().is_some()
                    || table.inverted_index_columns().is_some()
                    || table.bloom_filter_columns().is_some();
                if !has_any_index {
                    return None;
                }
                Some(TableIndexInfo {
                    name: name.to_owned(),
                    star_tree_config: table.star_tree_config().cloned(),
                    inverted_columns: table.inverted_index_columns().map(<[String]>::to_vec),
                    bloom_configs: table
                        .bloom_filter_columns()
                        .map(<[rust_olap::catalog::BloomFilterColumnConfig]>::to_vec),
                    segments: table.segments().to_vec(),
                })
            })
            .collect()
    };

    if tables.is_empty() {
        return Ok(());
    }

    let mut all_jobs: Vec<IndexJob> = Vec::new();
    for table in &tables {
        let table_dir = data_dir.join("tables").join(&table.name);
        all_jobs.extend(collect_star_tree_jobs(table, &table_dir));
        all_jobs.extend(collect_inverted_index_jobs(table, &table_dir));
        all_jobs.extend(collect_bloom_filter_jobs(table, &table_dir));
    }

    if all_jobs.is_empty() {
        return Ok(());
    }

    let job_count = all_jobs.len();
    let tables_needing_indexing = all_jobs
        .iter()
        .map(|j| j.table_name.as_str())
        .collect::<std::collections::HashSet<_>>()
        .len();
    repl_state.indexer.submit(all_jobs);

    println!(
        "Index recovery: {job_count} segments need indexing across {tables_needing_indexing} tables",
    );

    Ok(())
}

/// Scan the catalog for tables with saved ingestion configs and auto-resume
/// ingestion from the checkpointed offsets.
///
/// This is called once during startup, after the catalog and `DataFusion` schema
/// have been initialized. Each table that has a saved `ingestion_config` is
/// treated as if the user had typed `.ingest` for it.
fn recover_ingestions(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    // Collect tables that need recovery while holding the read lock briefly.
    let tables_to_recover: Vec<(String, IngestionConfig)> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.list_tables()
            .into_iter()
            .filter_map(|name| {
                let table = cat.get_table(name)?;
                let config = table.ingestion_config()?.clone();
                Some((name.to_owned(), config))
            })
            .collect()
    };

    if tables_to_recover.is_empty() {
        return Ok(());
    }

    let total = tables_to_recover.len();
    println!("Recovering {total} ingestion(s)...");

    let mut failures = 0;
    for (table_name, config) in tables_to_recover {
        if let Err(e) = resume_ingestion(ctx, data_dir, catalog, repl_state, &table_name, config) {
            eprintln!("Failed to recover ingestion for '{table_name}': {e:#}");
            failures += 1;
        }
    }

    if failures > 0 {
        eprintln!("{failures} of {total} ingestion(s) failed to recover — run .status for details");
    }

    Ok(())
}

/// Resume ingestion for a single table using a saved ingestion config.
fn resume_ingestion(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
    table_name: &str,
    config: IngestionConfig,
) -> Result<()> {
    let topic = config.topic.clone();

    start_ingestion_pipeline(ctx, data_dir, catalog, repl_state, table_name, config)?;

    // Log recovery with partition and offset details.
    let active = repl_state
        .active_ingestions
        .get(table_name)
        .context("pipeline just started but not in active map")?;
    let checkpoint_path = data_dir
        .join("tables")
        .join(table_name)
        .join("offsets.json");
    if let Ok(checkpoint) = OffsetCheckpoint::load(&checkpoint_path, &topic) {
        for (&p, &offset) in &checkpoint.partitions {
            println!(
                "  Resuming ingestion for '{table_name}' from {topic} partition {p} offset {offset}"
            );
        }
        if checkpoint.partitions.is_empty() {
            println!("  Resuming ingestion for '{table_name}' from {topic} (no prior offsets)");
        }
    } else {
        println!(
            "  Resuming ingestion for '{table_name}' from {topic} partition {} (no prior offsets)",
            active.partition
        );
    }

    Ok(())
}

/// Shared pipeline assembly: load checkpoint, create mutable segment +
/// table provider, register with `DataFusion`, start `IngestionTask`.
///
/// Called by both `handle_ingest` (new ingestion from REPL) and
/// `resume_ingestion` (auto-recovery on startup).
#[allow(clippy::significant_drop_tightening)]
fn start_ingestion_pipeline(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
    table_name: &str,
    config: IngestionConfig,
) -> Result<()> {
    let (schema, transform_configs, upsert_config, segment_dirs) = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found in catalog"))?;
        // The catalog schema already includes derived columns (added by
        // set_transform_configs), so use it directly — do NOT call
        // compute_full_schema again, which would duplicate them.
        let schema = Arc::clone(table_meta.schema());
        let transforms = table_meta.transform_configs().map(<[_]>::to_vec);
        let upsert = table_meta.upsert_config().cloned();
        let dirs: Vec<(String, PathBuf)> = table_meta
            .segments()
            .iter()
            .map(|seg| {
                (
                    seg.id.clone(),
                    cat.data_dir().join("tables").join(table_name).join(&seg.id),
                )
            })
            .collect();
        (schema, transforms, upsert, dirs)
    };

    let checkpoint_path = data_dir
        .join("tables")
        .join(table_name)
        .join("offsets.json");
    let checkpoint = OffsetCheckpoint::load(&checkpoint_path, &config.topic)
        .context("failed to load offset checkpoint")?;

    let partition: i32 = 0;
    let start_offset = checkpoint.get(partition).map_or(0, |o| o + 1);

    let mutable_segment = Arc::new(if upsert_config.is_some() {
        MutableSegment::new_with_upsert(Arc::clone(&schema), partition, start_offset)
    } else {
        MutableSegment::new(Arc::clone(&schema), partition, start_offset)
    });
    let mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>> =
        Arc::new(RwLock::new(vec![Arc::clone(&mutable_segment)]));

    let segments: Vec<Arc<rust_olap::parquet_segment::ParquetSegment>> = segment_dirs
        .iter()
        .map(|(_, dir)| {
            Arc::new(rust_olap::parquet_segment::ParquetSegment::new(
                dir.clone(),
                Arc::clone(&schema),
                None,
                None,
                0,
            ))
        })
        .collect();
    let immutable_table: Arc<dyn datafusion::catalog::TableProvider> =
        Arc::new(SegmentTable::new(Arc::clone(&schema), segments));

    let mutable_provider = Arc::new(MutableTableProvider::new(
        Arc::clone(&schema),
        immutable_table,
        Arc::clone(&mutable_segments),
    ));
    let table_ref = format!("public.{table_name}");
    if let Err(e) = ctx.deregister_table(&table_ref) {
        eprintln!("Warning: failed to deregister existing table '{table_name}': {e:#}");
    }
    ctx.register_table(
        table_ref,
        Arc::clone(&mutable_provider) as Arc<dyn datafusion::catalog::TableProvider>,
    )
    .context("failed to register MutableTableProvider with DataFusion")?;

    let topic = config.topic.clone();

    let task = IngestionTask::start(
        config,
        Arc::clone(&schema),
        Arc::clone(&mutable_segment),
        Arc::clone(catalog),
        data_dir.to_path_buf(),
        &checkpoint,
        partition,
        mutable_provider,
        transform_configs,
        upsert_config,
        &segment_dirs,
        Arc::clone(&repl_state.health_registry),
        Arc::clone(&repl_state.memory_pressure_flag),
        Arc::clone(&repl_state.mutable_segments_registry),
        Some(Arc::clone(&repl_state.pk_index_registry)),
    )
    .context("failed to start ingestion task")?;

    // Register the mutable segments in the shared registry so the
    // SegmentQueryPlanner can include them in optimized aggregation queries.
    {
        let mut registry = repl_state
            .mutable_segments_registry
            .write()
            .map_err(|e| anyhow::anyhow!("mutable segments registry lock poisoned: {e}"))?;
        registry.insert(table_name.to_owned(), Arc::clone(&mutable_segments));
    }

    repl_state.active_ingestions.insert(
        table_name.to_owned(),
        ActiveIngestion {
            task,
            mutable_segments,
            topic,
            partition,
        },
    );

    Ok(())
}

fn handle_tables(catalog: &Arc<RwLock<Catalog>>) -> Result<()> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
    let mut names: Vec<&str> = cat.list_tables();
    names.sort_unstable();
    let table_info: Vec<(String, usize, usize)> = names
        .iter()
        .filter_map(|name| {
            cat.get_table(name).map(|table| {
                let segment_count = table.segments().len();
                let total_rows: usize = table.segments().iter().map(|s| s.row_count).sum();
                ((*name).to_owned(), segment_count, total_rows)
            })
        })
        .collect();
    drop(cat);

    if table_info.is_empty() {
        println!("No tables registered. Use .load <path> <table_name>");
        return Ok(());
    }

    for (name, segment_count, total_rows) in &table_info {
        println!("  {name}  ({segment_count} segments, {total_rows} rows)");
    }

    Ok(())
}

fn handle_schema(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
    let table = cat
        .get_table(table_name)
        .with_context(|| format!("table '{table_name}' not found"))?;
    let schema = Arc::clone(table.schema());
    drop(cat);

    for field in schema.fields() {
        println!("  {:<30} {}", field.name(), field.data_type());
    }

    Ok(())
}

fn handle_drop(catalog: &Arc<RwLock<Catalog>>, data_dir: &Path, table_name: &str) -> Result<()> {
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.drop_table(table_name)?;
        cat.save().context("failed to save catalog after drop")?;
    }

    let table_dir = data_dir.join("tables").join(table_name);
    if table_dir.exists() {
        std::fs::remove_dir_all(&table_dir).with_context(|| {
            format!("failed to delete table directory: {}", table_dir.display())
        })?;
    }

    println!("Dropped table '{table_name}'");
    Ok(())
}

fn apply_table_config(
    ctx: &SessionContext,
    config_path: &Path,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let contents = std::fs::read_to_string(config_path)
        .with_context(|| format!("failed to read config file: {}", config_path.display()))?;
    let config: TableConfig = serde_json::from_str(&contents)
        .with_context(|| format!("failed to parse table config: {}", config_path.display()))?;
    apply_parsed_table_config(ctx, &config, data_dir, catalog, repl_state)
}

fn apply_parsed_table_config(
    ctx: &SessionContext,
    config: &TableConfig,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let table_name = &config.table_name;
    println!("Creating table '{table_name}'");

    // 1. Parse schema
    if config.schema.is_empty() {
        bail!("table config must have at least one schema field");
    }
    let fields: Vec<datafusion::arrow::datatypes::Field> = config
        .schema
        .iter()
        .map(FieldDef::to_arrow_field)
        .collect::<anyhow::Result<_>>()?;
    let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(fields));

    // 2. Extract star-tree config from index config (applied AFTER transforms
    // so derived columns are available for validation).
    let star_tree_config = config
        .index_config
        .as_ref()
        .and_then(|ic| ic.star_tree_config.clone());

    // 3. Create table WITHOUT star-tree config — derived columns from
    // transforms don't exist yet, so star-tree validation would fail.
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        cat.create_table_with_config(table_name, schema, None, config.upsert_config.clone())?;

        // 4. Set transforms (must happen before star-tree config)
        if let Some(ref transforms) = config.transform_configs {
            cat.set_transform_configs(table_name, transforms.clone())
                .with_context(|| format!("failed to set transforms on '{table_name}'"))?;
            println!("  Transforms: {} derived columns", transforms.len());
        }

        // 5. Set inverted indexes
        if let Some(ref ic) = config.index_config {
            if let Some(ref cols) = ic.inverted_index_columns {
                cat.set_inverted_index_columns(table_name, cols.clone())
                    .with_context(|| format!("failed to set inverted indexes on '{table_name}'"))?;
                println!("  Inverted indexes: {}", cols.join(", "));
            }
            if let Some(bloom_configs) = ic.bloom_filter_column_configs() {
                let col_names: Vec<String> =
                    bloom_configs.iter().map(|c| c.column.clone()).collect();
                cat.set_bloom_filter_columns(table_name, bloom_configs)
                    .with_context(|| format!("failed to set bloom filters on '{table_name}'"))?;
                println!("  Bloom filters: {}", col_names.join(", "));
            }
        }

        // 6. Set star-tree config AFTER transforms so derived columns exist
        if let Some(ref stc) = star_tree_config {
            cat.set_star_tree_config(table_name, stc.clone())?;
            println!("  Star-tree index: configured");
        }

        // 6b. Set sorted column
        if let Some(ref ic) = config.index_config {
            if let Some(ref col) = ic.sorted_column {
                cat.set_sorted_column(table_name, col.clone())
                    .with_context(|| format!("failed to set sorted column on '{table_name}'"))?;
                println!("  Sorted column: {col}");
            }
        }

        // 7. Set retention
        if let Some(ref rc) = config.retention_config {
            let duration = parse_duration(&rc.period)?;
            cat.set_retention_period(table_name, duration)
                .with_context(|| format!("failed to set retention on '{table_name}'"))?;
            println!("  Retention: {}", rc.period);
        }

        // 8. Save catalog
        cat.save().context("failed to save catalog")?;
    }

    if let Some(ref uc) = config.upsert_config {
        println!("  Upsert: PK({})", uc.primary_key_columns.join(", "));
    }

    // 8. Start ingestion if configured
    if let Some(ref ingestion) = config.ingestion_config {
        let ic = IngestionConfig::new(
            ingestion.brokers.clone(),
            ingestion.topic.clone(),
            table_name.clone(),
            format!("rust-olap-{table_name}"),
        )
        .with_table_overrides(
            ingestion.max_rows_per_segment,
            ingestion.max_segment_bytes,
            ingestion.max_segment_duration_secs,
        );
        ic.validate()
            .with_context(|| format!("invalid ingestion config for table '{table_name}'"))?;

        {
            let mut cat = catalog
                .write()
                .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
            cat.set_ingestion_config(table_name, ic.clone())?;
            cat.save()?;
        }

        start_ingestion_pipeline(ctx, data_dir, catalog, repl_state, table_name, ic)?;
        println!("  Ingestion: {} → {table_name}", ingestion.topic);
    }

    println!("Table '{table_name}' ready.");
    Ok(())
}

/// Load all `*.json` table configs from a directory.
///
/// For each config file, checks whether the table already exists in the
/// catalog. New tables are created via [`apply_table_config`], which handles
/// schema creation, index setup, transforms, and ingestion startup. Tables
/// that already exist are skipped (their ingestion will have been recovered
/// by [`recover_ingestions`] which runs before this function).
///
/// Files are sorted alphabetically for deterministic ordering.
fn load_table_configs(
    ctx: &SessionContext,
    tables_dir: &Path,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
    broker_override: Option<&str>,
) -> Result<()> {
    let mut configs: Vec<PathBuf> = std::fs::read_dir(tables_dir)
        .with_context(|| {
            format!(
                "failed to read table configs directory: {}",
                tables_dir.display()
            )
        })?
        .filter_map(|entry| match entry {
            Ok(entry) => {
                let path = entry.path();
                if path.extension().and_then(|e| e.to_str()) == Some("json") {
                    Some(path)
                } else {
                    None
                }
            }
            Err(e) => {
                eprintln!("Warning: failed to read directory entry: {e}");
                None
            }
        })
        .collect();
    configs.sort();

    if configs.is_empty() {
        println!("No table configs found in {}", tables_dir.display());
        return Ok(());
    }

    let mut loaded = 0;
    let mut skipped = 0;

    for config_path in &configs {
        let contents = std::fs::read_to_string(config_path)
            .with_context(|| format!("failed to read config: {}", config_path.display()))?;
        let mut config: TableConfig = serde_json::from_str(&contents)
            .with_context(|| format!("failed to parse config: {}", config_path.display()))?;

        if let Some(brokers) = broker_override {
            if let Some(ref mut ingestion) = config.ingestion_config {
                ingestion.brokers = brokers.to_owned();
            }
        }

        let table_name = &config.table_name;

        let exists = {
            let cat = catalog
                .read()
                .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
            cat.get_table(table_name).is_some()
        };

        if exists {
            let updated = sync_index_config_from_file(catalog, &config).with_context(|| {
                format!("failed to sync index config for existing table '{table_name}'")
            })?;
            if updated {
                println!("Table '{table_name}' already exists, index config updated");
            } else {
                println!("Table '{table_name}' already exists, config unchanged");
            }
            skipped += 1;
            continue;
        }

        apply_parsed_table_config(ctx, &config, data_dir, catalog, repl_state).with_context(
            || {
                format!(
                    "failed to apply table config from {}",
                    config_path.display()
                )
            },
        )?;
        loaded += 1;
    }

    println!("Table configs: {loaded} loaded, {skipped} already existed");
    Ok(())
}

/// Compare index configs from a config file against the catalog and update if
/// they differ. Returns `true` if any config was changed.
fn sync_index_config_from_file(
    catalog: &Arc<RwLock<Catalog>>,
    config: &TableConfig,
) -> Result<bool> {
    let table_name = &config.table_name;
    let mut cat = catalog
        .write()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

    let Some(ref ic) = config.index_config else {
        return Ok(false);
    };

    let mut changed = false;

    let desired_inverted = ic.inverted_index_columns.clone();
    let current_inverted = {
        let table = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        table.inverted_index_columns().map(<[String]>::to_vec)
    };
    if desired_inverted != current_inverted {
        if let Some(ref cols) = desired_inverted {
            println!("  Updating inverted indexes: {}", cols.join(", "));
            cat.set_inverted_index_columns(table_name, cols.clone())?;
        } else {
            println!("  Clearing inverted indexes");
            cat.clear_inverted_index_columns(table_name)?;
        }
        changed = true;
    }

    let desired_bloom = ic.bloom_filter_column_configs();
    let current_bloom = {
        let table = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        table
            .bloom_filter_columns()
            .map(<[rust_olap::catalog::BloomFilterColumnConfig]>::to_vec)
    };
    if desired_bloom != current_bloom {
        if let Some(configs) = desired_bloom {
            let col_names: Vec<String> = configs.iter().map(|c| c.column.clone()).collect();
            println!("  Updating bloom filters: {}", col_names.join(", "));
            cat.set_bloom_filter_columns(table_name, configs)?;
        } else {
            println!("  Clearing bloom filters");
            cat.clear_bloom_filter_columns(table_name)?;
        }
        changed = true;
    }

    let desired_star_tree = ic.star_tree_config.clone();
    let current_star_tree = {
        let table = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        table.star_tree_config().cloned()
    };
    if desired_star_tree != current_star_tree {
        if let Some(ref stc) = desired_star_tree {
            println!("  Updating star-tree config");
            cat.set_star_tree_config(table_name, stc.clone())?;
        } else {
            println!("  Clearing star-tree config");
            cat.clear_star_tree_config(table_name)?;
        }
        changed = true;
    }

    if changed {
        cat.save()
            .context("failed to save catalog after index config sync")?;
    }

    Ok(changed)
}

fn handle_create(catalog: &Arc<RwLock<Catalog>>, args: &str) -> Result<()> {
    let (table_name, schema_json, upsert_json) = parse_create_args(args)?;

    let field_defs: Vec<FieldDef> =
        serde_json::from_str(&schema_json).context("failed to parse schema JSON")?;

    if field_defs.is_empty() {
        bail!("schema must have at least one field");
    }

    let fields: Vec<datafusion::arrow::datatypes::Field> = field_defs
        .iter()
        .map(FieldDef::to_arrow_field)
        .collect::<anyhow::Result<_>>()?;

    let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(fields));

    let upsert_config: Option<UpsertConfig> = upsert_json
        .map(|json| serde_json::from_str(&json))
        .transpose()
        .context("failed to parse upsert config JSON")?;

    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.create_table_with_config(&table_name, schema, None, upsert_config)?;
        cat.save().context("failed to save catalog")?;
    }

    println!("Created table '{table_name}'");
    Ok(())
}

fn parse_create_args(args: &str) -> Result<(String, String, Option<String>)> {
    let args = args.trim();
    let space_idx = args
        .find(char::is_whitespace)
        .context("Usage: .create <table_name> '<schema_json>' [--upsert '<upsert_json>']")?;

    let table_name = args[..space_idx].to_owned();
    let rest = args[space_idx..].trim();

    let (schema_json, rest) =
        extract_single_quoted(rest).context("schema JSON must be wrapped in single quotes")?;

    let upsert_json = if let Some(after_flag) = rest.strip_prefix("--upsert") {
        let (json, _) = extract_single_quoted(after_flag.trim())
            .context("upsert JSON must be wrapped in single quotes")?;
        Some(json)
    } else {
        None
    };

    Ok((table_name, schema_json, upsert_json))
}

fn extract_single_quoted(s: &str) -> Option<(String, &str)> {
    let s = s.trim();
    let s = s.strip_prefix('\'')?;
    let end = s.find('\'')?;
    let content = s[..end].to_owned();
    let rest = s[end + 1..].trim();
    Some((content, rest))
}

async fn handle_load(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    path: &str,
    table_name: &str,
    repl_state: &ReplState,
) -> Result<()> {
    let source_path = Path::new(path);
    if !source_path.exists() {
        bail!("File not found: {path}");
    }

    // Look up transform configs, inverted index columns, and bloom filter
    // columns from the catalog if the table already exists.
    let (transforms, inverted_index_columns, bloom_filter_columns) = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table = cat.get_table(table_name);
        let t = table.and_then(|t| t.transform_configs().map(<[_]>::to_vec));
        let inv = table.and_then(|t| t.inverted_index_columns().map(<[_]>::to_vec));
        let bloom = table.and_then(|t| t.bloom_filter_columns().map(<[_]>::to_vec));
        drop(cat);
        (t, inv, bloom)
    };

    let (schema, metadata) = write_segment(
        source_path,
        table_name,
        data_dir,
        transforms.as_deref(),
        inverted_index_columns.as_deref(),
        bloom_filter_columns.as_deref(),
    )
    .await?;
    let row_count = metadata.row_count;
    let segment_id = metadata.id.clone();

    let cleanup_segment = |reason: &str| {
        let segment_dir = data_dir.join("tables").join(table_name).join(&segment_id);
        if segment_dir.exists() {
            match std::fs::remove_dir_all(&segment_dir) {
                Ok(()) => {
                    eprintln!("Cleaned up orphaned segment {segment_id} after {reason}");
                }
                Err(e) => {
                    eprintln!("Warning: failed to clean up orphaned segment {segment_id}: {e}");
                }
            }
        }
    };

    let save_result = {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        // Validate schema compatibility before modifying the catalog.
        if let Err(e) = cat.validate_schema(table_name, &schema) {
            cleanup_segment("schema validation failure");
            return Err(e);
        }

        if cat.get_table(table_name).is_none() {
            cat.create_table(table_name, schema)?;
        }

        cat.add_segment(table_name, metadata)?;
        cat.save().context("failed to save catalog after load")
    };

    if let Err(e) = &save_result {
        cleanup_segment("save failure");
        return Err(anyhow::anyhow!("{e:#}"));
    }

    // If the table has a star-tree config, submit a background index build
    // job for the newly loaded segment.
    let star_tree_config = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.get_table(table_name)
            .and_then(|t| t.star_tree_config().cloned())
    };

    if let Some(config) = star_tree_config {
        let config_hash = config.config_hash();
        repl_state.indexer.submit(vec![IndexJob {
            table_name: table_name.to_owned(),
            segment_id: segment_id.clone(),
            action: IndexAction::StarTree {
                config,
                config_hash,
            },
        }]);
    }

    println!("Loaded {row_count} rows into '{table_name}' from {path}");
    Ok(())
}

/// Dispatch `.index` subcommands.
///
/// Parses the subcommand from the rest of the input after `.index` and
/// delegates to the appropriate handler.
fn handle_index(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    rest: &str,
    repl_state: &ReplState,
) -> Result<()> {
    if rest.is_empty() {
        handle_index_list(catalog)?;
        return Ok(());
    }

    // Extract table name (first token) and subcommand (everything after).
    let Some(space_idx) = rest.find(char::is_whitespace) else {
        println!("Usage: .index <table> set '<json>' | drop | status | show");
        return Ok(());
    };
    let table_name = rest[..space_idx].trim();
    let subcmd = rest[space_idx..].trim();

    if table_name.is_empty() || subcmd.is_empty() {
        println!("Usage: .index <table> set '<json>' | drop | status | show");
        return Ok(());
    }

    if let Some(set_args) = subcmd.strip_prefix("set") {
        let json_config = set_args.trim();
        if json_config.is_empty() {
            println!("Usage: .index <table> set '<json_config>'");
            return Ok(());
        }
        handle_index_set(catalog, table_name, json_config, repl_state)?;
    } else if subcmd == "drop" {
        handle_index_drop(catalog, data_dir, table_name, repl_state)?;
    } else if subcmd == "status" {
        handle_index_status(catalog, table_name, repl_state)?;
    } else if subcmd == "show" {
        handle_index_show(catalog, table_name)?;
    } else {
        println!("Unknown .index subcommand: {subcmd}");
        println!("Usage: .index <table> set '<json>' | drop | status | show");
    }

    Ok(())
}

/// Set or update the star-tree index configuration for a table.
///
/// Parses the JSON config, validates it against the table schema, computes
/// its config hash, persists it in the catalog, and submits background
/// `IndexJob`s for all segments that need building or rebuilding.
fn handle_index_set(
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
    json_config: &str,
    repl_state: &ReplState,
) -> Result<()> {
    // Strip optional surrounding single quotes from the JSON config.
    let json_config = json_config
        .strip_prefix('\'')
        .and_then(|s| s.strip_suffix('\''))
        .unwrap_or(json_config)
        .trim();

    // Parse the JSON config.
    let config: StarTreeConfig = serde_json::from_str(json_config)
        .with_context(|| format!("failed to parse star-tree config JSON: {json_config}"))?;

    let config_hash = config.config_hash();

    // Check if the table already has a star-tree config and whether the new
    // config actually differs. This avoids unnecessary rebuilds when the user
    // re-runs the same `.index set` command.
    let existing_hash = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.get_table(table_name)
            .and_then(|t| t.star_tree_config())
            .map(StarTreeConfig::config_hash)
    };

    let is_unchanged = existing_hash.as_deref() == Some(config_hash.as_str());
    if is_unchanged {
        println!("Index config unchanged");
        return Ok(());
    }

    let is_rebuild = existing_hash.is_some();

    // If the config changed (not a first-time set), cancel any in-progress
    // jobs for this table before submitting new ones.
    if is_rebuild {
        repl_state.indexer.cancel_jobs_for_table(table_name);
    }

    // Validate and persist the config in the catalog.
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        cat.set_star_tree_config(table_name, config.clone())?;
        cat.save()
            .context("failed to save catalog after setting star-tree config")?;
    }

    // Scan all segments and create index jobs. When the config has changed
    // (is_rebuild), ALL segments get Rebuild jobs regardless of their current
    // index state. For a first-time set, only segments without a matching
    // hash get Build jobs.
    let jobs: Vec<IndexJob> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .context("table disappeared after setting config")?;

        let collected: Vec<IndexJob> = table_meta
            .segments()
            .iter()
            .filter_map(|seg| {
                // On rebuild (config changed), ALL segments are rebuilt.
                // On first-time set, skip segments whose hash already matches.
                if !is_rebuild
                    && seg
                        .index_config_hash
                        .as_ref()
                        .is_some_and(|h| h == &config_hash)
                {
                    return None;
                }

                Some(IndexJob {
                    table_name: table_name.to_owned(),
                    segment_id: seg.id.clone(),
                    action: IndexAction::StarTree {
                        config: config.clone(),
                        config_hash: config_hash.clone(),
                    },
                })
            })
            .collect();
        drop(cat);
        collected
    };

    let job_count = jobs.len();
    repl_state.indexer.submit(jobs);

    if is_rebuild {
        println!("Index config updated for '{table_name}'. Rebuilding all {job_count} segments.");
    } else {
        println!(
            "Index config saved for '{table_name}'. \
             Background indexing started for {job_count} segments."
        );
    }

    Ok(())
}

/// Drop the star-tree index for a table.
///
/// Clears the `star_tree_config` from the catalog, saves it, and submits
/// background `Delete` jobs for every segment that has an index.
#[allow(clippy::significant_drop_tightening)]
fn handle_index_drop(
    catalog: &Arc<RwLock<Catalog>>,
    _data_dir: &Path,
    table_name: &str,
    repl_state: &ReplState,
) -> Result<()> {
    // Read phase: collect segment info under a read lock.
    let indexed_segment_ids = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        // Verify the table actually has a star-tree config to drop.
        if table_meta.star_tree_config().is_none() {
            anyhow::bail!("no star-tree index configured for '{table_name}'");
        }

        table_meta
            .segments()
            .iter()
            .filter(|seg| seg.index_config_hash.is_some())
            .map(|seg| seg.id.clone())
            .collect::<Vec<String>>()
    };

    // Write phase: clear config and save (minimal lock hold time).
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.clear_star_tree_config(table_name)?;
        cat.save()
            .context("failed to save catalog after dropping star-tree config")?;
    }

    // Build jobs from the collected data (no lock held).
    let jobs: Vec<IndexJob> = indexed_segment_ids
        .into_iter()
        .map(|seg_id| IndexJob {
            table_name: table_name.to_owned(),
            segment_id: seg_id,
            action: IndexAction::DeleteStarTree,
        })
        .collect();

    // Cancel any pending build/rebuild jobs for this table before submitting
    // delete jobs, to avoid races.
    repl_state.indexer.cancel_jobs_for_table(table_name);

    let job_count = jobs.len();
    repl_state.indexer.submit(jobs);

    println!("Index dropped for '{table_name}'. Cleaning up {job_count} star-tree files.");

    Ok(())
}

/// Display indexing progress for a table.
///
/// Shows the config summary, total/indexed/pending segment counts, and a
/// progress percentage.
fn handle_index_status(
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
    repl_state: &ReplState,
) -> Result<()> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

    let table_meta = cat
        .get_table(table_name)
        .with_context(|| format!("table '{table_name}' not found"))?;

    let config = table_meta
        .star_tree_config()
        .with_context(|| format!("no star-tree index configured for '{table_name}'"))?;

    let config_hash = config.config_hash();
    let dim_count = config.dimensions_split_order.len();
    let metric_count = config.metric_aggregations.len();

    let total_segments = table_meta.segments().len();
    let indexed_segments = table_meta
        .segments()
        .iter()
        .filter(|seg| seg.index_config_hash.as_deref() == Some(config_hash.as_str()))
        .count();

    drop(cat);

    let pending = repl_state.indexer.pending_for_table(table_name);

    let progress_pct = (indexed_segments * 100)
        .checked_div(total_segments)
        .unwrap_or(0);

    println!("Index status for '{table_name}':");
    println!("  Config: {dim_count} dimensions, {metric_count} metrics");
    println!("  Segments: {total_segments} total, {indexed_segments} indexed, {pending} pending");
    println!("  Progress: {progress_pct}%");

    Ok(())
}

/// Display the current `StarTreeConfig` as formatted JSON.
fn handle_index_show(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    let config = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        let config = table_meta.star_tree_config().cloned();
        drop(cat);
        config
    };

    let Some(config) = config else {
        println!("No star-tree index configured for '{table_name}'.");
        return Ok(());
    };

    let json = serde_json::to_string_pretty(&config)
        .context("failed to serialize star-tree config for display")?;

    println!("Star-tree config for '{table_name}':");
    println!("{json}");

    Ok(())
}

/// List all tables that have star-tree index configurations.
fn handle_index_list(catalog: &Arc<RwLock<Catalog>>) -> Result<()> {
    let mut indexed_tables: Vec<(String, usize, usize)> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        cat.list_tables()
            .into_iter()
            .filter_map(|name| {
                let table = cat.get_table(name)?;
                let config = table.star_tree_config()?;
                Some((
                    name.to_owned(),
                    config.dimensions_split_order.len(),
                    config.metric_aggregations.len(),
                ))
            })
            .collect()
    };

    if indexed_tables.is_empty() {
        println!("No tables have star-tree indexes configured.");
        return Ok(());
    }

    indexed_tables.sort_unstable_by(|(a, _, _), (b, _, _)| a.cmp(b));

    println!("Tables with star-tree indexes:");
    for (name, dim_count, metric_count) in &indexed_tables {
        println!("  {name}  ({dim_count} dimensions, {metric_count} metrics)");
    }

    Ok(())
}

/// Dispatch `.transform` subcommands.
///
/// Parses the subcommand from the rest of the input after `.transform` and
/// delegates to the appropriate handler.
fn handle_transform(catalog: &Arc<RwLock<Catalog>>, rest: &str) -> Result<()> {
    if rest.is_empty() {
        println!("Usage: .transform <table> set '<json>' | show | clear");
        return Ok(());
    }

    // Extract table name (first token) and subcommand (everything after).
    let Some(space_idx) = rest.find(char::is_whitespace) else {
        println!("Usage: .transform <table> set '<json>' | show | clear");
        return Ok(());
    };
    let table_name = rest[..space_idx].trim();
    let subcmd = rest[space_idx..].trim();

    if table_name.is_empty() || subcmd.is_empty() {
        println!("Usage: .transform <table> set '<json>' | show | clear");
        return Ok(());
    }

    if let Some(set_args) = subcmd.strip_prefix("set") {
        let json_config = set_args.trim();
        if json_config.is_empty() {
            println!("Usage: .transform <table> set '<json_array>'");
            return Ok(());
        }
        handle_transform_set(catalog, table_name, json_config)?;
    } else if subcmd == "show" {
        handle_transform_show(catalog, table_name)?;
    } else if subcmd == "clear" {
        handle_transform_clear(catalog, table_name)?;
    } else {
        println!("Unknown .transform subcommand: {subcmd}");
        println!("Usage: .transform <table> set '<json>' | show | clear");
    }

    Ok(())
}

/// Set transform configs for a table.
fn handle_transform_set(
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
    json_config: &str,
) -> Result<()> {
    // Strip optional surrounding single quotes.
    let json_config = json_config
        .strip_prefix('\'')
        .and_then(|s| s.strip_suffix('\''))
        .unwrap_or(json_config)
        .trim();

    let configs: Vec<rust_olap::ingestion::transform::TransformConfig> =
        serde_json::from_str(json_config)
            .with_context(|| format!("failed to parse transform config JSON: {json_config}"))?;

    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        cat.set_transform_configs(table_name, configs)?;
        cat.save()
            .context("failed to save catalog after setting transform configs")?;
    }

    println!("Transform configs saved for '{table_name}'");
    Ok(())
}

/// Show the current transform configs for a table.
fn handle_transform_show(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    let configs = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        let configs = table_meta.transform_configs().map(<[_]>::to_vec);
        drop(cat);
        configs
    };

    let Some(configs) = configs else {
        println!("No transform configs set for '{table_name}'.");
        return Ok(());
    };

    let json = serde_json::to_string_pretty(&configs)
        .context("failed to serialize transform configs for display")?;
    println!("Transform configs for '{table_name}':");
    println!("{json}");

    Ok(())
}

/// Clear transform configs for a table.
fn handle_transform_clear(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        cat.clear_transform_configs(table_name)?;
        cat.save()
            .context("failed to save catalog after clearing transform configs")?;
    }

    println!("Transform configs cleared for '{table_name}'");
    Ok(())
}

/// Dispatch `.retention` subcommands.
///
/// Parses the table name and optional duration or `off` from the rest of the
/// input after `.retention` and delegates to the appropriate handler.
fn handle_retention(catalog: &Arc<RwLock<Catalog>>, rest: &str) -> Result<()> {
    if rest.is_empty() {
        println!("Usage: .retention <table> <duration>  (e.g. 90d, 24h, 30m)");
        println!("       .retention <table> off         (clear retention)");
        println!("       .retention <table>             (show current)");
        return Ok(());
    }

    let parts: Vec<&str> = rest.split_whitespace().collect();
    let table_name = parts[0];

    if parts.len() > 2 {
        bail!("unexpected extra arguments: {}", parts[2..].join(" "));
    }

    if parts.len() == 1 {
        // Show current retention period.
        handle_retention_show(catalog, table_name)?;
    } else if parts[1].eq_ignore_ascii_case("off") {
        handle_retention_clear(catalog, table_name)?;
    } else {
        handle_retention_set(catalog, table_name, parts[1])?;
    }

    Ok(())
}

/// Show the current retention period for a table.
fn handle_retention_show(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
    let table = cat
        .get_table(table_name)
        .with_context(|| format!("table '{table_name}' not found"))?;
    let retention = table.retention_period().copied();
    drop(cat);

    match retention {
        Some(period) => {
            println!(
                "Retention period for '{table_name}': {}",
                format_duration(&period)
            );
        }
        None => {
            println!("No retention period set for '{table_name}'.");
        }
    }

    Ok(())
}

/// Set the retention period for a table.
fn handle_retention_set(
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
    duration_str: &str,
) -> Result<()> {
    let period = parse_duration(duration_str)?;

    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.set_retention_period(table_name, period)?;
        cat.save()
            .context("failed to save catalog after setting retention period")?;
    }

    println!(
        "Retention period set for '{table_name}': {}",
        format_duration(&period)
    );

    Ok(())
}

/// Clear the retention period for a table.
fn handle_retention_clear(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.clear_retention_period(table_name)?;
        cat.save()
            .context("failed to save catalog after clearing retention period")?;
    }

    println!("Retention period cleared for '{table_name}'");
    Ok(())
}

/// Dispatch `.inverted` subcommands.
///
/// Parses the table name and subcommand from the rest of the input after
/// `.inverted` and delegates to the appropriate handler.
fn handle_inverted(catalog: &Arc<RwLock<Catalog>>, rest: &str) -> Result<()> {
    if rest.is_empty() {
        println!("Usage: .inverted <table> set <col1,col2,...>");
        println!("       .inverted <table> show");
        println!("       .inverted <table> clear");
        return Ok(());
    }

    let Some(space_idx) = rest.find(char::is_whitespace) else {
        println!("Usage: .inverted <table> set <col1,col2,...> | show | clear");
        return Ok(());
    };
    let table_name = rest[..space_idx].trim();
    let subcmd = rest[space_idx..].trim();

    if table_name.is_empty() || subcmd.is_empty() {
        println!("Usage: .inverted <table> set <col1,col2,...> | show | clear");
        return Ok(());
    }

    if let Some(set_args) = subcmd.strip_prefix("set") {
        let columns_str = set_args.trim();
        if columns_str.is_empty() {
            println!("Usage: .inverted <table> set <col1,col2,...>");
            return Ok(());
        }
        handle_inverted_set(catalog, table_name, columns_str)?;
    } else if subcmd == "show" {
        handle_inverted_show(catalog, table_name)?;
    } else if subcmd == "clear" {
        handle_inverted_clear(catalog, table_name)?;
    } else {
        println!("Unknown .inverted subcommand: {subcmd}");
        println!("Usage: .inverted <table> set <col1,col2,...> | show | clear");
    }

    Ok(())
}

/// Set inverted index columns for a table.
fn handle_inverted_set(
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
    columns_str: &str,
) -> Result<()> {
    let columns: Vec<String> = columns_str
        .split(',')
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .collect();

    if columns.is_empty() {
        bail!("no columns specified");
    }

    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        cat.set_inverted_index_columns(table_name, columns.clone())?;
        cat.save()
            .context("failed to save catalog after setting inverted index columns")?;
    }

    println!(
        "Inverted index columns set for '{table_name}': {}",
        columns.join(", ")
    );

    Ok(())
}

/// Show the current inverted index columns for a table.
fn handle_inverted_show(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    let columns = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        let cols = table_meta.inverted_index_columns().map(<[_]>::to_vec);
        drop(cat);
        cols
    };

    match columns {
        Some(cols) if !cols.is_empty() => {
            println!(
                "Inverted index columns for '{table_name}': {}",
                cols.join(", ")
            );
        }
        _ => {
            println!("No inverted index columns configured for '{table_name}'.");
        }
    }

    Ok(())
}

/// Clear inverted index columns for a table.
fn handle_inverted_clear(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        cat.clear_inverted_index_columns(table_name)?;
        cat.save()
            .context("failed to save catalog after clearing inverted index columns")?;
    }

    println!("Inverted index columns cleared for '{table_name}'");

    Ok(())
}

/// Dispatch `.bloom` subcommands.
///
/// Parses the table name and subcommand from the rest of the input after
/// `.bloom` and delegates to the appropriate handler.
fn handle_bloom(catalog: &Arc<RwLock<Catalog>>, rest: &str) -> Result<()> {
    if rest.is_empty() {
        println!("Usage: .bloom <table> set <col1,col2,...>");
        println!("       .bloom <table> show");
        println!("       .bloom <table> clear");
        return Ok(());
    }

    let Some(space_idx) = rest.find(char::is_whitespace) else {
        println!("Usage: .bloom <table> set <col1,col2,...> | show | clear");
        return Ok(());
    };
    let table_name = rest[..space_idx].trim();
    let subcmd = rest[space_idx..].trim();

    if table_name.is_empty() || subcmd.is_empty() {
        println!("Usage: .bloom <table> set <col1,col2,...> | show | clear");
        return Ok(());
    }

    if let Some(set_args) = subcmd.strip_prefix("set") {
        let columns_str = set_args.trim();
        if columns_str.is_empty() {
            println!("Usage: .bloom <table> set <col1,col2,...>");
            return Ok(());
        }
        handle_bloom_set(catalog, table_name, columns_str)?;
    } else if subcmd == "show" {
        handle_bloom_show(catalog, table_name)?;
    } else if subcmd == "clear" {
        handle_bloom_clear(catalog, table_name)?;
    } else {
        println!("Unknown .bloom subcommand: {subcmd}");
        println!("Usage: .bloom <table> set <col1,col2,...> | show | clear");
    }

    Ok(())
}

/// Set bloom filter columns for a table (default FPP 0.01).
fn handle_bloom_set(
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
    columns_str: &str,
) -> Result<()> {
    let columns: Vec<String> = columns_str
        .split(',')
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .collect();

    if columns.is_empty() {
        bail!("no columns specified");
    }

    let configs: Vec<rust_olap::catalog::BloomFilterColumnConfig> = columns
        .iter()
        .map(|column| rust_olap::catalog::BloomFilterColumnConfig {
            column: column.clone(),
            fpp: 0.01,
            ndv: None,
        })
        .collect();

    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        cat.set_bloom_filter_columns(table_name, configs)?;
        cat.save()
            .context("failed to save catalog after setting bloom filter columns")?;
    }

    println!(
        "Bloom filter columns set for '{table_name}': {}",
        columns.join(", ")
    );

    Ok(())
}

/// Show the current bloom filter config for a table.
fn handle_bloom_show(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    let configs = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        let cfgs = table_meta.bloom_filter_columns().map(<[_]>::to_vec);
        drop(cat);
        cfgs
    };

    match configs {
        Some(cfgs) if !cfgs.is_empty() => {
            println!("Bloom filter columns for '{table_name}':");
            for cfg in &cfgs {
                if let Some(ndv) = cfg.ndv {
                    println!("  {} (fpp={}, ndv={})", cfg.column, cfg.fpp, ndv);
                } else {
                    println!("  {} (fpp={})", cfg.column, cfg.fpp);
                }
            }
        }
        _ => {
            println!("No bloom filter columns configured for '{table_name}'.");
        }
    }

    Ok(())
}

/// Clear bloom filter columns for a table.
fn handle_bloom_clear(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        cat.clear_bloom_filter_columns(table_name)?;
        cat.save()
            .context("failed to save catalog after clearing bloom filter columns")?;
    }

    println!("Bloom filter columns cleared for '{table_name}'");

    Ok(())
}

/// Parse a human-friendly duration string like `90d`, `24h`, or `30m`.
///
/// Supported suffixes:
/// - `d` — days
/// - `h` — hours
/// - `m` — minutes
fn parse_duration(s: &str) -> Result<chrono::Duration> {
    let s = s.trim();
    if s.len() < 2 {
        bail!("invalid duration '{s}': expected a number followed by d, h, or m");
    }

    let (num_str, suffix) = s.split_at(s.len() - 1);
    let value: i64 = num_str
        .parse()
        .with_context(|| format!("invalid duration number: '{num_str}'"))?;

    if value <= 0 {
        bail!("duration must be positive, got '{s}'");
    }

    let duration = match suffix {
        "d" => chrono::Duration::try_days(value),
        "h" => chrono::Duration::try_hours(value),
        "m" => chrono::Duration::try_minutes(value),
        _ => bail!("unknown duration suffix '{suffix}': expected d, h, or m"),
    };

    duration.with_context(|| format!("duration overflow for '{s}'"))
}

/// Format a `chrono::Duration` for display (e.g. "90 days", "24 hours").
fn format_duration(d: &chrono::Duration) -> String {
    let total_secs = d.num_seconds();
    if total_secs % (24 * 3600) == 0 {
        let days = total_secs / (24 * 3600);
        if days == 1 {
            "1 day".to_owned()
        } else {
            format!("{days} days")
        }
    } else if total_secs % 3600 == 0 {
        let hours = total_secs / 3600;
        if hours == 1 {
            "1 hour".to_owned()
        } else {
            format!("{hours} hours")
        }
    } else if total_secs % 60 == 0 {
        let minutes = total_secs / 60;
        if minutes == 1 {
            "1 minute".to_owned()
        } else {
            format!("{minutes} minutes")
        }
    } else {
        format!("{total_secs} seconds")
    }
}

/// Parse the `.ingest` command arguments.
///
/// Expects: `<topic> <table_name> [--brokers host:port]`
/// Returns `(topic, table_name, brokers)`.
fn parse_ingest_args(args: &str) -> Result<(&str, &str, String)> {
    let parts: Vec<&str> = args.split_whitespace().collect();

    if parts.len() < 2 {
        bail!("Usage: .ingest <topic> <table_name> [--brokers host:port]");
    }

    let topic = parts[0];
    let table_name = parts[1];
    let mut brokers = "localhost:9092".to_owned();

    // Parse optional --brokers flag.
    let mut i = 2;
    while i < parts.len() {
        if parts[i] == "--brokers" {
            if i + 1 >= parts.len() {
                bail!("--brokers requires a value (e.g. --brokers localhost:9092)");
            }
            parts[i + 1].clone_into(&mut brokers);
            i += 2;
        } else {
            bail!("Unknown argument: {}", parts[i]);
        }
    }

    Ok((topic, table_name, brokers))
}

/// Start streaming ingestion from a Kafka topic into an existing table.
fn handle_ingest(
    ctx: &SessionContext,
    args: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let (topic, table_name, brokers) = parse_ingest_args(args)?;

    if repl_state.active_ingestions.contains_key(table_name) {
        bail!("ingestion is already active for table '{table_name}'");
    }

    // Validate table exists.
    {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        if cat.get_table(table_name).is_none() {
            bail!("table '{table_name}' not found in catalog");
        }
    }

    let config = IngestionConfig::new(
        brokers,
        topic.to_owned(),
        table_name.to_owned(),
        format!("rust-olap-{table_name}"),
    )
    .with_table_overrides(None, None, None);
    config
        .validate()
        .with_context(|| format!("invalid ingestion config for table '{table_name}'"))?;

    // Persist the ingestion config before starting the task so a crash
    // between here and task startup doesn't lose recoverability.
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.set_ingestion_config(table_name, config.clone())
            .context("failed to save ingestion config to catalog")?;
        cat.save()
            .context("failed to save catalog after setting ingestion config")?;
    }

    start_ingestion_pipeline(ctx, data_dir, catalog, repl_state, table_name, config)?;

    println!("Ingestion started: {topic} (partition 0) -> {table_name}");

    Ok(())
}

/// Stop streaming ingestion for a table, flush remaining data, and restore
/// the immutable table provider.
async fn handle_stop(
    ctx: &SessionContext,
    table_name: &str,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let mut active = repl_state
        .active_ingestions
        .remove(table_name)
        .with_context(|| format!("no active ingestion for table '{table_name}'"))?;

    // Shutdown the task first (this flushes remaining data to Parquet and
    // updates the catalog). Only then remove from the registry — this
    // ensures queries never see a gap where data is neither in the mutable
    // segment registry nor in the catalog.
    active
        .task
        .shutdown()
        .await
        .context("failed to shut down ingestion task")?;

    {
        let mut registry = repl_state
            .mutable_segments_registry
            .write()
            .map_err(|e| anyhow::anyhow!("mutable segments registry lock poisoned: {e}"))?;
        registry.remove(table_name);
    }

    // Clear the ingestion config so it won't auto-resume on next startup.
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.clear_ingestion_config(table_name)
            .context("failed to clear ingestion config from catalog")?;
        cat.save()
            .context("failed to save catalog after clearing ingestion config")?;
    }

    // Re-register the table with a fresh SegmentTable built from the updated
    // catalog (which now includes any segments flushed during ingestion).
    let (table_schema, segment_dirs) = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .with_context(|| format!("table '{table_name}' not found in catalog after stop"))?;
        let dirs: Vec<PathBuf> = table_meta
            .segments()
            .iter()
            .map(|seg| {
                cat.data_dir()
                    .join("tables")
                    .join(table_name)
                    .join(&seg.id)
            })
            .collect();
        let s = Arc::clone(table_meta.schema());
        drop(cat);
        (s, dirs)
    };

    // Deregister the MutableTableProvider and register a fresh SegmentTable.
    let table_ref = format!("public.{table_name}");
    if let Err(e) = ctx.deregister_table(&table_ref) {
        eprintln!("Warning: failed to deregister table '{table_name}' during stop: {e:#}");
    }
    let segments: Vec<Arc<rust_olap::parquet_segment::ParquetSegment>> = segment_dirs
        .iter()
        .map(|dir| {
            Arc::new(rust_olap::parquet_segment::ParquetSegment::new(
                dir.clone(),
                Arc::clone(&table_schema),
                None,
                None,
                0,
            ))
        })
        .collect();
    let segment_table = SegmentTable::new(table_schema, segments);
    ctx.register_table(table_ref, Arc::new(segment_table))
        .context("failed to re-register SegmentTable after ingestion stop")?;

    println!("Ingestion stopped for '{table_name}'");

    Ok(())
}

/// Force-flush mutable segments to Parquet without stopping ingestion.
///
/// Freezes each mutable segment (which atomically drains the internal buffer),
/// writes the frozen data to disk, and updates the catalog and checkpoint.
/// The existing `MutableSegment` objects remain valid — `freeze()` resets their
/// internal buffer so the `IngestionTask` naturally continues writing new data
/// into the same segment reference.
async fn handle_flush(
    table_name: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &ReplState,
) -> Result<()> {
    let active = repl_state
        .active_ingestions
        .get(table_name)
        .with_context(|| format!("no active ingestion for table '{table_name}'"))?;

    let segments_snapshot: Vec<Arc<MutableSegment>> = {
        let guard = active
            .mutable_segments
            .read()
            .map_err(|e| anyhow::anyhow!("mutable segments lock poisoned: {e}"))?;
        guard.clone()
    };

    let (schema, star_tree_config, inverted_index_columns, bloom_filter_columns, sorted_column) = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table_meta = cat
            .get_table(table_name)
            .context("table disappeared from catalog during flush")?;
        let s = Arc::clone(table_meta.schema());
        let stc = table_meta.star_tree_config().cloned();
        let inv = table_meta.inverted_index_columns().map(<[_]>::to_vec);
        let bloom = table_meta.bloom_filter_columns().map(<[_]>::to_vec);
        let sc = table_meta.sorted_column().map(String::from);
        drop(cat);
        (s, stc, inv, bloom, sc)
    };

    let mut total_flushed: usize = 0;

    for seg in &segments_snapshot {
        let (frozen, latest_offset) = seg
            .freeze()
            .context("failed to freeze mutable segment during manual flush")?;

        if frozen.is_empty() {
            continue;
        }

        let row_count: usize = frozen
            .iter()
            .map(datafusion::arrow::array::RecordBatch::num_rows)
            .sum();
        total_flushed += row_count;

        let segment_meta = flush_batches(
            frozen,
            table_name,
            data_dir,
            Arc::clone(&schema),
            star_tree_config.as_ref(),
            inverted_index_columns.as_deref(),
            bloom_filter_columns.as_deref(),
            sorted_column.as_deref(),
        )
        .await
        .context("failed to flush batches to Parquet during manual flush")?;

        if let Some(meta) = segment_meta {
            let mut cat = catalog
                .write()
                .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
            cat.add_segment(table_name, meta)
                .context("failed to add flushed segment to catalog")?;
            cat.save()
                .context("failed to save catalog after manual flush")?;
        }

        // Update the offset checkpoint.
        let checkpoint_path = data_dir
            .join("tables")
            .join(table_name)
            .join("offsets.json");
        let mut checkpoint = OffsetCheckpoint::load(&checkpoint_path, &active.topic)
            .context("failed to load offset checkpoint during manual flush")?;
        checkpoint.update(seg.partition(), latest_offset);
        checkpoint
            .save(&checkpoint_path)
            .context("failed to save offset checkpoint during manual flush")?;
    }

    println!("Flushed {total_flushed} rows for '{table_name}'");

    Ok(())
}

/// Display the status of all active ingestion tasks.
fn handle_status(repl_state: &ReplState) {
    if repl_state.active_ingestions.is_empty() {
        println!("No active ingestion tasks.");
        return;
    }

    for (table_name, active) in &repl_state.active_ingestions {
        let stats = active.task.stats();
        let rows = stats.rows_ingested();
        let errors = stats.errors();
        let flushes = stats.flushes();

        // Summarize mutable segment state.
        let (seg_rows, seg_age_secs) = {
            let guard = active.mutable_segments.read();
            match guard {
                Ok(segs) => {
                    let r: usize = segs.iter().map(|s| s.num_rows()).sum();
                    let age = segs
                        .first()
                        .map_or(0.0, |s| s.created_at().elapsed().as_secs_f64());
                    (r, age)
                }
                Err(e) => {
                    eprintln!("Warning: mutable segments lock poisoned for '{table_name}': {e}");
                    (0, 0.0)
                }
            }
        };

        println!(
            "  {table_name}: ingesting from {} (partition {})",
            active.topic, active.partition
        );
        println!("    rows: {rows}  errors: {errors}  flushes: {flushes}");
        println!("    mutable segment: {seg_rows} rows ({seg_age_secs:.1}s old)");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringArray};
    use tempfile::TempDir;

    fn write_csv(dir: &Path, name: &str, content: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, content).expect("failed to write CSV file");
        path
    }

    /// Create a `ReplState` for testing, with a background indexer that is
    /// started and ready to process jobs.
    fn test_repl_state(catalog: &Arc<RwLock<Catalog>>, data_dir: &Path) -> ReplState {
        let mut state = ReplState::new(
            Arc::clone(catalog),
            data_dir.to_path_buf(),
            Arc::new(RwLock::new(HashMap::new())),
            Arc::new(RwLock::new(HashMap::new())),
        );
        state.indexer.start();
        state
    }

    #[tokio::test]
    async fn handle_load_rejects_incompatible_schema() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_a = write_csv(
            &csv_dir,
            "cities.csv",
            "city,country,population\nTokyo,Japan,13960000\n",
        );
        let csv_b = write_csv(
            &csv_dir,
            "weather.csv",
            "location,temperature,humidity\nTokyo,25,60\n",
        );

        let catalog = Catalog::load(&data_dir).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut repl_state = test_repl_state(&catalog_arc, &data_dir);

        handle_load(
            &catalog_arc,
            &data_dir,
            csv_a.to_str().unwrap(),
            "cities",
            &repl_state,
        )
        .await
        .expect("first load should succeed");

        {
            let cat = catalog_arc.read().unwrap();
            let table = cat.get_table("cities").expect("table should exist");
            assert_eq!(
                table.segments().len(),
                1,
                "should have 1 segment after first load"
            );
        }

        let result = handle_load(
            &catalog_arc,
            &data_dir,
            csv_b.to_str().unwrap(),
            "cities",
            &repl_state,
        )
        .await;
        assert!(
            result.is_err(),
            "second load should fail due to schema mismatch"
        );

        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("schema mismatch"),
            "error should mention schema mismatch, got: {err_msg}"
        );

        {
            let cat = catalog_arc.read().unwrap();
            let table = cat.get_table("cities").expect("table should still exist");
            assert_eq!(
                table.segments().len(),
                1,
                "should still have 1 segment — incompatible load should not add a segment"
            );
        }

        let tables_dir = data_dir.join("tables").join("cities");
        let segment_dirs: Vec<_> = std::fs::read_dir(&tables_dir)
            .expect("read tables/cities dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().is_dir())
            .collect();
        assert_eq!(
            segment_dirs.len(),
            1,
            "should have exactly 1 segment directory — rejected segment should be cleaned up"
        );

        repl_state.indexer.shutdown().await;
    }

    /// Helper: set up a session context with the star-tree optimizer and
    /// planner. Does not wire mutable segments (tests here use Parquet only).
    fn create_star_tree_session(catalog: &Arc<RwLock<Catalog>>, data_dir: &Path) -> SessionContext {
        let inverted_cache = Arc::new(rust_olap::index_cache::InvertedIndexCache::new(
            256 * 1024 * 1024,
        ));
        let bloom_cache = Arc::new(rust_olap::index_cache::BloomFilterCache::new(
            64 * 1024 * 1024,
        ));
        let olap_schema = OlapSchema::new(
            Arc::clone(catalog),
            Arc::clone(&inverted_cache),
            Arc::clone(&bloom_cache),
        );

        let optimizer = StarTreeOptimizer::new(Arc::clone(catalog));
        let index_cache = Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(
            256 * 1024 * 1024,
        ));
        let segment_query_planner = SegmentQueryPlanner::new(
            Arc::clone(catalog),
            data_dir.to_path_buf(),
            index_cache,
            Some(inverted_cache),
            Some(bloom_cache),
        );
        let query_planner = StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(segment_query_planner)],
        };
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_optimizer_rule(Arc::new(optimizer))
            .with_query_planner(Arc::new(query_planner))
            .build();
        let ctx = SessionContext::new_with_state(state);

        ctx.catalog("datafusion")
            .expect("default catalog should exist")
            .register_schema("public", Arc::new(olap_schema))
            .expect("should register OLAP schema");

        ctx
    }

    /// End-to-end test: load CSV data, configure star-tree, load more data
    /// (which triggers background star-tree build), run aggregation query,
    /// verify results come from the star-tree.
    #[tokio::test]
    async fn end_to_end_star_tree_integration() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        // Step 1: Load initial CSV data (no star-tree config yet).
        let csv_a = write_csv(
            &csv_dir,
            "cities1.csv",
            "city,country,population\nNYC,US,8000000\nLA,US,4000000\nBerlin,DE,3700000\n",
        );

        let catalog = Catalog::load(&data_dir).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut repl_state = test_repl_state(&catalog_arc, &data_dir);

        handle_load(
            &catalog_arc,
            &data_dir,
            csv_a.to_str().unwrap(),
            "cities",
            &repl_state,
        )
        .await
        .expect("first load should succeed");

        // Verify: no star-tree index exists yet.
        {
            let cat = catalog_arc.read().unwrap();
            let table = cat.get_table("cities").expect("table should exist");
            assert!(
                table.star_tree_config().is_none(),
                "star-tree config should be None before .index set command"
            );
            let seg_dir = data_dir
                .join("tables")
                .join("cities")
                .join(&table.segments()[0].id);
            assert!(
                !seg_dir.join("startree.idx").exists(),
                "startree.idx should not exist before config is set"
            );
        }

        // Step 2: Set star-tree config (triggers background build for existing
        // segment). Shut down and restart indexer to ensure jobs complete.
        let json_config = r#"{"dimensions_split_order":["country","city"],"metric_aggregations":[{"column":"population","functions":["SUM"]},{"column":"*","functions":["COUNT"]}],"max_leaf_records":1}"#;
        handle_index_set(&catalog_arc, "cities", json_config, &repl_state)
            .expect("handle_index_set should succeed");

        // Drain background indexer to ensure index files are written.
        repl_state.indexer.shutdown().await;
        repl_state.indexer = BackgroundIndexer::new(Arc::clone(&catalog_arc), data_dir.clone());
        repl_state.indexer.start();

        // Verify: config is persisted and star-tree index was built for
        // the existing segment.
        {
            let cat = catalog_arc.read().unwrap();
            let table = cat.get_table("cities").expect("table should exist");
            assert!(
                table.star_tree_config().is_some(),
                "star-tree config should be persisted after .index set command"
            );
            let seg_dir = data_dir
                .join("tables")
                .join("cities")
                .join(&table.segments()[0].id);
            assert!(
                seg_dir.join("startree.idx").exists(),
                "startree.idx should exist after config is set"
            );
        }

        // Verify: config survives catalog round-trip.
        {
            let reloaded = Catalog::load(&data_dir).expect("reload catalog");
            let table = reloaded.get_table("cities").expect("table should exist");
            assert!(
                table.star_tree_config().is_some(),
                "star-tree config should survive catalog round-trip"
            );
        }

        // Step 3: Load more data (triggers background star-tree build for the
        // new segment).
        let csv_b = write_csv(
            &csv_dir,
            "cities2.csv",
            "city,country,population\nTokyo,JP,14000000\nMunich,DE,1500000\nChicago,US,2700000\n",
        );
        handle_load(
            &catalog_arc,
            &data_dir,
            csv_b.to_str().unwrap(),
            "cities",
            &repl_state,
        )
        .await
        .expect("second load should succeed");

        // Drain background indexer to ensure index files are written.
        repl_state.indexer.shutdown().await;
        repl_state.indexer = BackgroundIndexer::new(Arc::clone(&catalog_arc), data_dir.clone());
        repl_state.indexer.start();

        // Verify: second segment also has a star-tree index.
        {
            let cat = catalog_arc.read().unwrap();
            let table = cat.get_table("cities").expect("table should exist");
            assert_eq!(table.segments().len(), 2, "should have 2 segments");
            for seg in table.segments() {
                let seg_dir = data_dir.join("tables").join("cities").join(&seg.id);
                assert!(
                    seg_dir.join("startree.idx").exists(),
                    "segment {} should have startree.idx",
                    seg.id
                );
            }
        }

        // Step 4: Run aggregation query.
        let ctx = create_star_tree_session(&catalog_arc, &data_dir);

        // SUM(population) GROUP BY country — with 2 segments, the star-tree
        // returns per-segment aggregations. We verify all rows are present and
        // the per-segment sums are correct by collecting all (country, pop) pairs.
        let df = ctx
            .sql("SELECT country, SUM(population) AS total_pop FROM cities GROUP BY country")
            .await
            .expect("SQL should parse");

        let results = df.collect().await.expect("collect should succeed");

        let mut rows: Vec<(String, i64)> = Vec::new();
        for batch in &results {
            let country_col = batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
                .expect("country column should be StringArray");
            let pop_col = batch
                .column(1)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("population column should be Int64Array");

            for i in 0..batch.num_rows() {
                rows.push((country_col.value(i).to_owned(), pop_col.value(i)));
            }
        }

        // Aggregate rows by country to verify total correctness across segments
        // (the star-tree currently returns per-segment results which are
        // concatenated; this may include duplicate country keys).
        let mut country_totals: HashMap<String, i64> = HashMap::new();
        for (country, pop) in &rows {
            *country_totals.entry(country.clone()).or_insert(0) += pop;
        }
        let mut totals: Vec<(String, i64)> = country_totals.into_iter().collect();
        totals.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            totals,
            vec![
                ("DE".to_owned(), 5_200_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "cross-segment country totals should be correct"
        );

        // Step 5: Verify non-matching query still falls back to Parquet.
        let df = ctx
            .sql("SELECT city, population FROM cities ORDER BY population DESC LIMIT 1")
            .await
            .expect("SQL should parse");
        let results = df.collect().await.expect("collect should succeed");
        let batch = &results[0];
        let city_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .expect("city column should be StringArray");
        assert_eq!(
            city_col.value(0),
            "Tokyo",
            "highest population city should be Tokyo via Parquet fallback"
        );

        repl_state.indexer.shutdown().await;
    }

    /// Test that `.index set` rejects invalid JSON config.
    #[tokio::test]
    async fn handle_index_set_rejects_invalid_json() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv = write_csv(
            &csv_dir,
            "t.csv",
            "city,country,population\nNYC,US,8000000\n",
        );

        let catalog = Catalog::load(&data_dir).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut repl_state = test_repl_state(&catalog_arc, &data_dir);
        handle_load(
            &catalog_arc,
            &data_dir,
            csv.to_str().unwrap(),
            "t",
            &repl_state,
        )
        .await
        .expect("load should succeed");

        // Invalid JSON.
        let result = handle_index_set(&catalog_arc, "t", "not json", &repl_state);
        assert!(result.is_err(), "should reject invalid JSON");

        // Valid JSON but invalid config (nonexistent dimension).
        let bad_config = r#"{"dimensions_split_order":["nope"],"metric_aggregations":[{"column":"population","functions":["SUM"]}]}"#;
        let result = handle_index_set(&catalog_arc, "t", bad_config, &repl_state);
        assert!(result.is_err(), "should reject invalid star-tree config");

        // Config should NOT be set.
        let cat = catalog_arc.read().unwrap();
        let table = cat.get_table("t").expect("table should exist");
        assert!(
            table.star_tree_config().is_none(),
            "star-tree config should not be set after failed command"
        );

        drop(cat);
        repl_state.indexer.shutdown().await;
    }

    /// Test that `.index set` on a nonexistent table fails gracefully.
    #[tokio::test]
    async fn handle_index_set_rejects_missing_table() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");

        let catalog = Catalog::load(&data_dir).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut repl_state = test_repl_state(&catalog_arc, &data_dir);

        let json_config = r#"{"dimensions_split_order":["x"],"metric_aggregations":[{"column":"y","functions":["SUM"]}]}"#;
        let result = handle_index_set(&catalog_arc, "nonexistent", json_config, &repl_state);
        assert!(result.is_err(), "should fail for nonexistent table");

        repl_state.indexer.shutdown().await;
    }

    /// Multi-segment test: two segments with overlapping dimension values must
    /// produce correctly re-aggregated results (not duplicate rows).
    #[tokio::test]
    async fn multi_segment_star_tree_reaggregates_group_by() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_a = write_csv(
            &csv_dir,
            "seg1.csv",
            "country,city,population\nUS,NYC,8000000\nUS,LA,4000000\nDE,Berlin,3700000\n",
        );
        let csv_b = write_csv(
            &csv_dir,
            "seg2.csv",
            "country,city,population\nUS,Chicago,2700000\nDE,Munich,1500000\nJP,Tokyo,14000000\n",
        );

        let catalog = Catalog::load(&data_dir).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut repl_state = test_repl_state(&catalog_arc, &data_dir);

        // Load first segment.
        handle_load(
            &catalog_arc,
            &data_dir,
            csv_a.to_str().unwrap(),
            "cities",
            &repl_state,
        )
        .await
        .expect("load seg1");

        // Configure star-tree.
        let json_config = r#"{"dimensions_split_order":["country","city"],"metric_aggregations":[{"column":"population","functions":["SUM","COUNT"]}]}"#;
        handle_index_set(&catalog_arc, "cities", json_config, &repl_state)
            .expect("set star-tree config");

        // Drain indexer to ensure first segment's index is built.
        repl_state.indexer.shutdown().await;
        repl_state.indexer = BackgroundIndexer::new(Arc::clone(&catalog_arc), data_dir.clone());
        repl_state.indexer.start();

        // Load second segment (triggers background star-tree build).
        handle_load(
            &catalog_arc,
            &data_dir,
            csv_b.to_str().unwrap(),
            "cities",
            &repl_state,
        )
        .await
        .expect("load seg2");

        // Drain indexer to ensure second segment's index is built.
        repl_state.indexer.shutdown().await;
        repl_state.indexer = BackgroundIndexer::new(Arc::clone(&catalog_arc), data_dir.clone());
        repl_state.indexer.start();

        // Verify both segments have star-tree indexes.
        {
            let cat = catalog_arc.read().unwrap();
            let table = cat.get_table("cities").expect("table");
            assert_eq!(table.segments().len(), 2, "should have 2 segments");
            for seg in table.segments() {
                let idx_path = data_dir
                    .join("tables")
                    .join("cities")
                    .join(&seg.id)
                    .join("startree.idx");
                assert!(
                    idx_path.exists(),
                    "segment {} should have startree.idx",
                    seg.id
                );
            }
        }

        // Set up DataFusion session with star-tree optimizer.
        let optimizer = StarTreeOptimizer::new(Arc::clone(&catalog_arc));
        let index_cache = Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(
            256 * 1024 * 1024,
        ));
        let segment_query_planner = SegmentQueryPlanner::new(
            Arc::clone(&catalog_arc),
            data_dir.clone(),
            index_cache,
            None,
            None,
        );
        let query_planner = StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(segment_query_planner)],
        };
        let state = datafusion::execution::SessionStateBuilder::new()
            .with_default_features()
            .with_optimizer_rule(Arc::new(optimizer))
            .with_query_planner(Arc::new(query_planner))
            .build();
        let ctx = SessionContext::new_with_state(state);

        let cat = catalog_arc.read().unwrap();
        let table_meta = cat.get_table("cities").expect("table");
        let segments: Vec<Arc<rust_olap::parquet_segment::ParquetSegment>> = table_meta
            .segments()
            .iter()
            .map(|seg| {
                let seg_dir = data_dir.join("tables").join("cities").join(&seg.id);
                Arc::new(rust_olap::parquet_segment::ParquetSegment::new(
                    seg_dir,
                    Arc::clone(table_meta.schema()),
                    None,
                    None,
                    seg.row_count,
                ))
            })
            .collect();
        let schema = Arc::clone(table_meta.schema());
        drop(cat);

        let table = rust_olap::table_provider::SegmentTable::new(schema, segments);
        ctx.register_table("cities", Arc::new(table))
            .expect("register");

        // GROUP BY country — US appears in both segments, must be merged.
        let df = ctx
            .sql("SELECT country, SUM(population) AS total_pop FROM cities GROUP BY country ORDER BY country")
            .await
            .expect("SQL should parse");
        let results = df.collect().await.expect("collect");

        let mut rows: Vec<(String, i64)> = Vec::new();
        for batch in &results {
            let country_col = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("StringArray");
            let pop_col = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64Array");
            for i in 0..batch.num_rows() {
                rows.push((country_col.value(i).to_owned(), pop_col.value(i)));
            }
        }
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(rows.len(), 3, "should have 3 countries: DE, JP, US");
        assert_eq!(
            rows[0],
            ("DE".to_owned(), 5_200_000),
            "DE: 3700000 + 1500000"
        );
        assert_eq!(rows[1], ("JP".to_owned(), 14_000_000), "JP: 14000000");
        assert_eq!(
            rows[2],
            ("US".to_owned(), 14_700_000),
            "US: 8000000 + 4000000 + 2700000"
        );

        repl_state.indexer.shutdown().await;
    }

    // -- parse_duration tests --

    #[test]
    fn parse_duration_days() {
        let d = parse_duration("90d").expect("should parse 90d");
        assert_eq!(
            d.num_seconds(),
            90 * 86400,
            "90d should be 90*86400 seconds"
        );
    }

    #[test]
    fn parse_duration_hours() {
        let d = parse_duration("24h").expect("should parse 24h");
        assert_eq!(d.num_seconds(), 24 * 3600, "24h should be 24*3600 seconds");
    }

    #[test]
    fn parse_duration_minutes() {
        let d = parse_duration("30m").expect("should parse 30m");
        assert_eq!(d.num_seconds(), 1800, "30m should be 1800 seconds");
    }

    #[test]
    fn parse_duration_rejects_zero() {
        let result = parse_duration("0d");
        assert!(result.is_err(), "0d should be rejected");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("positive"),
            "error should mention 'positive', got: {err}"
        );
    }

    #[test]
    fn parse_duration_rejects_unknown_suffix() {
        let result = parse_duration("10s");
        assert!(result.is_err(), "10s should be rejected (unknown suffix)");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("unknown duration suffix"),
            "error should mention unknown suffix, got: {err}"
        );
    }

    #[test]
    fn parse_duration_rejects_too_short() {
        let result = parse_duration("d");
        assert!(result.is_err(), "'d' alone should be rejected");
    }

    // -- parse_memory_size tests --

    #[test]
    fn parse_memory_size_gigabytes() {
        let bytes = parse_memory_size("3G").expect("should parse 3G");
        assert_eq!(
            bytes,
            3 * 1024 * 1024 * 1024,
            "3G should be 3 * 1024^3 bytes"
        );
    }

    #[test]
    fn parse_memory_size_megabytes() {
        let bytes = parse_memory_size("512M").expect("should parse 512M");
        assert_eq!(
            bytes,
            512 * 1024 * 1024,
            "512M should be 512 * 1024^2 bytes"
        );
    }

    #[test]
    fn parse_memory_size_bare_bytes() {
        let bytes = parse_memory_size("1024").expect("should parse bare number");
        assert_eq!(bytes, 1024, "bare 1024 should be 1024 bytes");
    }

    #[test]
    fn parse_memory_size_decimal() {
        let bytes = parse_memory_size("1.5G").expect("should parse 1.5G");
        let expected = (1.5 * 1024.0 * 1024.0 * 1024.0) as usize;
        assert_eq!(bytes, expected, "1.5G should be 1.5 * 1024^3 bytes");
    }

    #[test]
    fn parse_memory_size_kilobytes() {
        let bytes = parse_memory_size("100k").expect("should parse 100k (lowercase)");
        assert_eq!(bytes, 100 * 1024, "100k should be 100 * 1024 bytes");
    }

    #[test]
    fn parse_memory_size_terabytes() {
        let bytes = parse_memory_size("1T").expect("should parse 1T");
        assert_eq!(
            bytes,
            1024 * 1024 * 1024 * 1024,
            "1T should be 1024^4 bytes"
        );
    }

    #[test]
    fn parse_memory_size_rejects_invalid_suffix() {
        let result = parse_memory_size("100X");
        assert!(result.is_err(), "unknown suffix X should be rejected");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("unknown memory size suffix"),
            "error should mention unknown suffix, got: {err}"
        );
    }

    #[test]
    fn parse_memory_size_rejects_empty() {
        let result = parse_memory_size("");
        assert!(result.is_err(), "empty string should be rejected");
    }

    #[test]
    fn parse_memory_size_rejects_non_numeric() {
        let result = parse_memory_size("abcG");
        assert!(result.is_err(), "non-numeric value should be rejected");
    }

    // -- format_duration tests --

    #[test]
    fn format_duration_days() {
        let d = chrono::Duration::try_days(2).expect("valid duration");
        assert_eq!(format_duration(&d), "2 days");
    }

    #[test]
    fn format_duration_singular() {
        let d = chrono::Duration::try_days(1).expect("valid duration");
        assert_eq!(format_duration(&d), "1 day");
    }

    #[tokio::test]
    async fn http_server_stays_alive_and_serves_queries() {
        use rust_olap::catalog::Catalog;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("should bind to ephemeral port");
        let addr = listener.local_addr().expect("should have local addr");
        let ctx = SessionContext::new();
        let tmp = tempfile::TempDir::new().expect("create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("load empty catalog");
        let state = http_api::AppState {
            ctx,
            catalog: Arc::new(RwLock::new(catalog)),
            start_time: Instant::now(),
            ingestion_health: Arc::new(RwLock::new(HashMap::new())),
            task_health: Arc::new(RwLock::new(HashMap::new())),
            query_timeout: Duration::from_secs(30),
            metrics_handle: None,
        };
        let router = http_api::create_router(state);
        let server_handle = tokio::spawn(async move {
            axum::serve(listener, router)
                .await
                .expect("server should run");
        });
        tokio::task::yield_now().await;
        let client = reqwest::Client::new();
        let response = client
            .post(format!("http://{addr}/query/sql"))
            .json(&serde_json::json!({ "sql": "SELECT 42 AS answer" }))
            .send()
            .await
            .expect("request should succeed");
        assert_eq!(response.status(), 200);
        let body: serde_json::Value = response.json().await.expect("should parse JSON");
        let rows = body["result_table"]["rows"]
            .as_array()
            .expect("should have rows");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], serde_json::json!(42));
        server_handle.abort();
    }

    #[test]
    fn sync_index_config_from_file_syncs_star_tree_changes() {
        use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation};

        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");

        let catalog = Catalog::load(&data_dir).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));

        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new(
                "city",
                datafusion::arrow::datatypes::DataType::Utf8,
                false,
            ),
            datafusion::arrow::datatypes::Field::new(
                "country",
                datafusion::arrow::datatypes::DataType::Utf8,
                false,
            ),
            datafusion::arrow::datatypes::Field::new(
                "pop",
                datafusion::arrow::datatypes::DataType::Int64,
                false,
            ),
        ]));

        let old_stc = StarTreeConfig {
            dimensions_split_order: vec!["city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            }],
            max_leaf_records: 10_000,
        };

        {
            let mut cat = catalog_arc.write().unwrap();
            cat.create_table_with_config("test_table", schema, None, None)
                .expect("create table");
            cat.set_star_tree_config("test_table", old_stc.clone())
                .expect("set old star-tree config");
        }

        let new_stc = StarTreeConfig {
            dimensions_split_order: vec!["city".to_owned(), "country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            }],
            max_leaf_records: 10_000,
        };

        let table_config = TableConfig {
            table_name: "test_table".to_owned(),
            schema: vec![],
            ingestion_config: None,
            transform_configs: None,
            index_config: Some(rust_olap::table_config::IndexConfig {
                inverted_index_columns: None,
                bloom_filter_columns: None,
                star_tree_config: Some(new_stc.clone()),
                sorted_column: None,
            }),
            upsert_config: None,
            retention_config: None,
        };

        let updated =
            sync_index_config_from_file(&catalog_arc, &table_config).expect("sync should succeed");
        assert!(updated, "config change should be detected");

        let cat = catalog_arc.read().unwrap();
        let table = cat.get_table("test_table").expect("table exists");
        let stored_stc = table
            .star_tree_config()
            .expect("star-tree config should exist");
        assert_eq!(
            stored_stc.dimensions_split_order,
            vec!["city", "country"],
            "star-tree config should be updated to include 'country'"
        );
    }

    #[test]
    fn recover_indexes_queues_rebuild_after_config_sync() {
        use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation};

        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");

        let catalog = Catalog::load(&data_dir).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));

        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new(
                "city",
                datafusion::arrow::datatypes::DataType::Utf8,
                false,
            ),
            datafusion::arrow::datatypes::Field::new(
                "pop",
                datafusion::arrow::datatypes::DataType::Int64,
                false,
            ),
        ]));

        let old_stc = StarTreeConfig {
            dimensions_split_order: vec!["city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            }],
            max_leaf_records: 10_000,
        };
        let old_hash = old_stc.config_hash();

        {
            let mut cat = catalog_arc.write().unwrap();
            cat.create_table_with_config("test_table", schema, None, None)
                .expect("create table");
            cat.set_star_tree_config("test_table", old_stc.clone())
                .expect("set old star-tree config");
        }

        let seg_dir = data_dir.join("tables").join("test_table").join("seg_001");
        std::fs::create_dir_all(&seg_dir).expect("create segment dir");
        std::fs::write(seg_dir.join("data.parquet"), b"fake").expect("write parquet");

        {
            let mut cat = catalog_arc.write().unwrap();
            cat.add_segment(
                "test_table",
                rust_olap::catalog::SegmentMetadata {
                    id: "seg_001".to_owned(),
                    row_count: 100,
                    size_bytes: 1024,
                    created_at: chrono::Utc::now(),
                    index_config_hash: Some(old_hash.clone()),
                    index_size_bytes: None,
                    indexed_at: None,
                    invalid_row_count: None,
                    inverted_index_hash: None,
                    bloom_filter_hash: None,
                },
            )
            .expect("add segment");
        }

        // Simulate --load-tables updating the config
        let new_stc = StarTreeConfig {
            dimensions_split_order: vec!["city".to_owned(), "pop".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            }],
            max_leaf_records: 10_000,
        };
        let new_hash = new_stc.config_hash();
        assert_ne!(old_hash, new_hash, "config hashes must differ");

        let table_config = TableConfig {
            table_name: "test_table".to_owned(),
            schema: vec![],
            ingestion_config: None,
            transform_configs: None,
            index_config: Some(rust_olap::table_config::IndexConfig {
                inverted_index_columns: None,
                bloom_filter_columns: None,
                star_tree_config: Some(new_stc.clone()),
                sorted_column: None,
            }),
            upsert_config: None,
            retention_config: None,
        };

        sync_index_config_from_file(&catalog_arc, &table_config).expect("sync should succeed");

        // Now collect_star_tree_jobs should detect the mismatch
        let table_info = {
            let cat = catalog_arc.read().unwrap();
            let table = cat.get_table("test_table").unwrap();
            TableIndexInfo {
                name: "test_table".to_owned(),
                star_tree_config: table.star_tree_config().cloned(),
                inverted_columns: table.inverted_index_columns().map(<[String]>::to_vec),
                bloom_configs: table
                    .bloom_filter_columns()
                    .map(<[rust_olap::catalog::BloomFilterColumnConfig]>::to_vec),
                segments: table.segments().to_vec(),
            }
        };

        let table_dir = data_dir.join("tables").join("test_table");
        let jobs = collect_star_tree_jobs(&table_info, &table_dir);
        assert_eq!(
            jobs.len(),
            1,
            "should queue exactly 1 rebuild job for the segment with stale hash"
        );
        assert_eq!(jobs[0].segment_id, "seg_001");
        match &jobs[0].action {
            IndexAction::StarTree { config_hash, .. } => {
                assert_eq!(
                    config_hash, &new_hash,
                    "job should carry the new config hash"
                );
            }
            other => panic!("expected StarTree action, got {other:?}"),
        }
    }
}
