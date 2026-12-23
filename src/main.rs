mod cli;
mod flight_sql;
mod http_api;
mod recovery;
mod repl;
mod system_memory;
mod table_config_loader;
mod table_source;
#[cfg(test)]
mod test_support;

use std::collections::HashMap;
use std::io::IsTerminal;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::Parser;
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::*;
use rust_olap::catalog::Catalog;
use rust_olap::health::{HealthRegistry, TaskHealthRegistry};
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::schema_provider::OlapSchema;
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use tokio::net::TcpListener;

use cli::{
    Cli, parse_memory_size, resolve_column_cache_size, resolve_memory_limit,
    resolve_upsert_key_memory,
};
use recovery::{recover_indexes, recover_ingestions};
use repl::{ReplState, repl_loop, spawn_task_monitor};

// FLA-262: glibc's per-thread arenas keep freed memory, so ingest memory climbs.
#[cfg(target_os = "linux")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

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
    // A bad ingestion override fails the process before any table reads it.
    rust_olap::ingestion::config::validate_environment()?;
    let kafka_read_ahead_bytes = cli::resolve_kafka_read_ahead(&cli.kafka_read_ahead)?.bytes();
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

    let catalog = Catalog::new(&data_dir);
    let catalog_arc = Arc::new(RwLock::new(catalog));
    let health_registry: HealthRegistry = Arc::new(RwLock::new(HashMap::new()));
    let task_health: TaskHealthRegistry = Arc::new(RwLock::new(HashMap::new()));

    // Recovery registry (FLA-121): the HTTP listener binds BEFORE synchronous
    // recovery completes, so it can serve degraded during the recovery window.
    // It is seeded once the catalog has been built from Iceberg (see
    // `recovery::prepare_committed_state`): a table whose PK index must be rebuilt
    // (has an ingestion config AND an upsert config) is gated `Recovering` until
    // its pipeline resumes; every other table carries no recovery-dependent state
    // and is seeded `Ready` so it serves immediately.
    let recovery_registry = rust_olap::health::new_recovery_registry();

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

    let bloom_cache_bytes = parse_memory_size(&cli.bloom_filter_cache_size).with_context(|| {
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

    let range_cache = Arc::new(rust_olap::index_cache::RangeIndexCache::new(
        256 * 1024 * 1024,
    ));

    let memory_budget = resolve_memory_limit(cli.memory_limit.as_deref())?;
    let memory_limit_bytes = memory_budget.bytes;
    let column_cache_bytes = resolve_column_cache_size(&cli.column_cache_size, memory_limit_bytes)?;
    let memory_pool = Arc::new(rust_olap::cache_memory_pool::SharedCacheMemoryPool::new(
        memory_limit_bytes,
    ));
    let upsert_key_bytes = resolve_upsert_key_memory(
        cli.upsert_key_memory.as_deref(),
        memory_limit_bytes,
        rust_olap::upsert::key_store::available_cpus(),
    )?;
    // The store directory is deleted and rebuilt from Iceberg at every start.
    let upsert_key_store = rust_olap::upsert::key_store::UpsertKeyStore::open(
        &data_dir.join("upsert-keys"),
        upsert_key_bytes,
        &(Arc::clone(&memory_pool) as Arc<dyn MemoryPool>),
    )?;
    let column_cache = rust_olap::column_cache::DecodedColumnCache::with_memory_pool(
        column_cache_bytes,
        Arc::clone(&memory_pool),
        const { std::num::NonZeroUsize::new(16).unwrap() },
    );
    tracing::info!(
        memory_limit_bytes,
        column_cache_bytes,
        upsert_key_bytes,
        memory_limit_from = memory_budget.source,
        "Shared memory pool sized; the column cache and upsert key store are used from it"
    );

    let parquet_metadata_cache =
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(1024));

    let olap_schema = OlapSchema::new(
        Arc::clone(&catalog_arc),
        Arc::clone(&inverted_cache),
        Arc::clone(&bloom_cache),
        Some(Arc::clone(&range_cache)),
        Arc::clone(&parquet_metadata_cache),
    );

    // Build the S3 config early so it can be shared with the indexer
    // and the SessionContext object-store registry below.
    let object_store_config = build_object_store_config(&cli)?;

    // Make the catalog-backed scan path (used by queries the optimizer does not
    // rewrite to SegmentQuery) S3-aware: segments carry their parquet_location
    // and store config so remote Parquet resolves correctly. Applied here since
    // `object_store_config` is built above.
    let olap_schema = olap_schema
        .with_object_store_config(object_store_config.clone())
        .with_recovery_registry(Arc::clone(&recovery_registry));

    // Every writer seals through an Iceberg sink: the file catalog by default,
    // the REST catalog when `--iceberg-sink-uri` is set. Fail loudly if
    // half-configured (no degraded mode).
    let iceberg_sink = build_iceberg_sink(&cli, &data_dir, object_store_config.as_deref()).await?;

    let mut repl_state = ReplState::new(
        &catalog_arc,
        &data_dir,
        Arc::clone(&health_registry),
        Arc::clone(&task_health),
        Arc::clone(&parquet_metadata_cache),
        crate::repl::StorageWiring {
            object_store_config: object_store_config.clone(),
            iceberg_sink: Arc::clone(&iceberg_sink),
            upsert_key_store: Arc::clone(&upsert_key_store),
            memory_pool: Arc::clone(&memory_pool) as Arc<dyn MemoryPool>,
        },
        crate::repl::IndexCaches {
            // Zero budget: the SegmentTable native-scan path threaded through
            // ReplState does not consult star-tree indexes (the non-zero
            // star-tree budget lives only on the SegmentQueryPlanner path),
            // mirroring OlapSchema::table.
            star_tree: Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(0)),
            inverted: Arc::clone(&inverted_cache),
            bloom: Arc::clone(&bloom_cache),
            range: Some(Arc::clone(&range_cache)),
        },
    );
    repl_state.kafka_read_ahead_bytes = kafka_read_ahead_bytes;
    repl_state.source_refresh_interval =
        std::time::Duration::from_secs(cli.ingestion_metadata_refresh_secs);

    repl_state.ingestion_memory_pool = Some(Arc::clone(&memory_pool) as Arc<dyn MemoryPool>);
    tracing::info!(
        "Ingestion segment memory is reserved per table from the shared pool (partitions x 2 x max_segment_bytes for the segment and its dictionary capture during a seal, plus sorted chunks for an unordered sort column); each partition's Kafka client buffers (its read-ahead and any compressed batch unpacked whole) are outside the pool in the --memory-limit headroom; what the upsert primary-key store holds (limited by --upsert-key-memory) and the validity bitmaps are counted as they grow; segments kept alive by readers' snapshots after a seal, the aggregation snapshot caches, the inverted/range index builders' working memory and the plain-text copy built for the indexes are unaccounted; a star-tree build counts what it holds while it runs"
    );

    if column_cache_bytes > 0 {
        repl_state.set_decoded_column_cache(Arc::clone(&column_cache));
    }

    // Single-copy step 4.4 (F2): share the validity-bitmap registry (populated by
    // recovery) with the native-scan provider so a bare `SELECT *` on an upsert
    // table excludes invalidated (dead) rows, not just predicated queries.
    let olap_schema = olap_schema.with_bitmap_registry(Arc::clone(&repl_state.bitmap_registry));

    // Register the sink's catalog on the read-side registry under the reserved
    // owned name so the `IcebergSegmentSource` (and the `CREATE STARTREE INDEX`
    // DDL) can resolve owned tables for cold reads.
    repl_state
        .iceberg_startree_registry
        .register_catalog(
            rust_olap::iceberg_sink::OWNED_CATALOG_NAME,
            iceberg_sink.catalog(),
            object_store_config.clone(),
        )
        .context("failed to register owned Iceberg catalog for reads")?;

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

    repl_state.recovery = Arc::clone(&recovery_registry);

    // The config files' tables, then every table's sealed state (and, for an
    // upsert table, its key index and validity) from Iceberg, before any query
    // is served.
    recovery::prepare_committed_state(
        cli.load_tables.as_deref(),
        cli.brokers.as_deref(),
        &data_dir,
        &catalog_arc,
        &repl_state,
    )
    .await?;

    // Nothing reads the local state older versions left behind: `reader-retirement/`
    // (dropped table directories no collector ever emptied) and
    // `reader-pending-drops/` (descriptors the FLA-240 startup path no longer
    // replays). The catalog above is loaded from Iceberg, so a table that is
    // still there stays: a pending descriptor only means that DROP was never
    // durable and therefore never happened.
    rust_olap::storage_drop::delete_legacy_retirement_dirs(&data_dir)?;

    // Phase 2a: share the foreign-Iceberg star-tree registry from ReplState with
    // the optimizer (SEAM 1) and the segment source (SEAM 2). Configure the
    // separate index store (FlareDB's own bucket — NEVER the user's data bucket)
    // when S3 is available, so `CREATE STARTREE INDEX` can write artifacts.
    let iceberg_registry = Arc::clone(&repl_state.iceberg_startree_registry);
    if let Some(ref s3_config) = object_store_config {
        let prefix = std::env::var("FLAREDB_ICEBERG_INDEX_PREFIX")
            .unwrap_or_else(|_| "flaredb-iceberg-startree".to_owned());
        iceberg_registry
            .set_index_store(std::sync::Arc::clone(s3_config), &prefix)
            .context("failed to configure Iceberg star-tree index store")?;
    }
    let iceberg_source = Arc::new(rust_olap::iceberg_startree::IcebergSegmentSource::new(
        Arc::clone(&iceberg_registry),
        Arc::clone(&index_cache),
        data_dir.join("iceberg_startree_cache"),
    ));

    let optimizer = StarTreeOptimizer::new(Arc::clone(&catalog_arc))
        .with_iceberg_registry(Arc::clone(&iceberg_registry));
    let mut segment_query_planner = SegmentQueryPlanner::new(
        Arc::clone(&catalog_arc),
        data_dir.clone(),
        index_cache,
        Some(Arc::clone(&inverted_cache)),
        Some(Arc::clone(&bloom_cache)),
        Some(Arc::clone(&range_cache)),
        Arc::clone(&repl_state.iceberg_sink),
    )
    .with_column_cache(Arc::clone(&column_cache))
    .with_metadata_cache(Arc::clone(&parquet_metadata_cache))
    .with_bitmap_registry(Arc::clone(&repl_state.bitmap_registry))
    .with_iceberg_segment_source(Arc::clone(&iceberg_source));
    if let Some(ref s3_config) = object_store_config {
        segment_query_planner =
            segment_query_planner.with_object_store_config(std::sync::Arc::clone(s3_config));
    }
    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(segment_query_planner)],
    };
    let mut query_config = rust_olap::default_session_config();
    query_config = query_config.with_extension(Arc::clone(&repl_state.iceberg_sink));
    let config = query_config.with_extension(Arc::clone(&column_cache));

    let runtime_env = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&memory_pool) as Arc<dyn MemoryPool>)
        .build_arc()
        .context("failed to build DataFusion RuntimeEnv")?;
    let config = config.with_extension(
        rust_olap::iceberg_startree::cache_hooks::WorkerIcebergReadHooks::extension(
            Arc::clone(&parquet_metadata_cache),
            Arc::clone(&column_cache),
        ),
    );
    let ctx = rust_olap::session::build_session(rust_olap::session::SessionParts {
        config,
        runtime_env: Some(runtime_env),
        optimizer,
        query_planner,
        object_store: object_store_config.clone(),
    })?;
    if let Some(ref s3_config) = object_store_config {
        tracing::info!(
            endpoint = %s3_config.endpoint,
            bucket = %s3_config.bucket,
            "S3 object storage configured"
        );
    }

    ctx.catalog("datafusion")
        .context("default catalog not found")?
        .register_schema("public", Arc::new(olap_schema))
        .context("failed to register OLAP schema")?;
    repl_state.indexer.start();
    if let Some(h) = repl_state.indexer.take_handle() {
        spawn_task_monitor("indexer", h, &task_health);
    }

    // NOTE (FLA-121): recovery used to run synchronously HERE, before the HTTP
    // listener bound — so the whole DB was connection-refused for the entire
    // recovery window (the upsert PK-index rebuild streams every S3 segment,
    // which scales with data). The listener is now bound first (below) and
    // recovery runs afterwards: in the server/no-REPL branch it runs in a
    // background task (serve-during-recovery), in the REPL branch it stays
    // synchronous but after the listener spawns.
    let default_http = match std::env::var(cli::DEFAULT_HTTP_ENV) {
        Ok(address) => Some(address),
        Err(std::env::VarError::NotPresent) => None,
        Err(error) => return Err(error).context(cli::DEFAULT_HTTP_ENV),
    };
    if cli.flight.is_some() && cli.flight_token.as_deref() == Some("") {
        bail!("--flight-token must not be empty; omit the flag to disable authentication");
    }
    // Both listeners are bound before anything is served, so a taken address
    // stops the process instead of leaving it running without a listener.
    let http_listener = bind_listener(
        "HTTP",
        cli::http_address(
            cli.http.as_deref(),
            cli.flight.as_deref(),
            default_http.as_deref(),
        ),
    )
    .await?;
    let flight_listener = bind_listener("Flight SQL", cli.flight.as_deref()).await?;

    if std::io::stdin().is_terminal() {
        if let Some(listener) = http_listener {
            let http_state = http_api::AppState {
                ctx: ctx.clone(),
                catalog: Arc::clone(&catalog_arc),
                start_time,
                ingestion_health: Arc::clone(&health_registry),
                task_health: Arc::clone(&task_health),
                recovery: Arc::clone(&recovery_registry),
                query_timeout: Duration::from_secs(cli.query_timeout_secs),
                metrics_handle: metrics_handle.clone(),
            };
            tokio::spawn(async move {
                if let Err(e) = http_api::start_http_server(listener, http_state).await {
                    eprintln!("HTTP server error: {e:#}");
                }
            });
        }

        if let Some(listener) = flight_listener {
            let flight_ctx = ctx.clone();
            let flight_token = cli.flight_token.clone();
            let query_timeout = Duration::from_secs(cli.query_timeout_secs);
            tokio::spawn(async move {
                if let Err(e) = flight_sql::start_flight_sql_server(
                    listener,
                    flight_ctx,
                    flight_token,
                    query_timeout,
                )
                .await
                {
                    eprintln!("Flight SQL server error: {e:#}");
                }
            });
        }

        // REPL branch asymmetry (FLA-121): the local REPL borrows `repl_state`
        // via `repl_loop`, so recovery cannot be moved into a task that owns it.
        // Recovery stays SYNCHRONOUS here — but the listener already spawned
        // above, so /health and the HTTP API are reachable during recovery.
        // Seed every table `Ready` so the local REPL itself is never gated; the
        // production serve-during-recovery target is the server branch below.
        mark_all_ready(&recovery_registry, &catalog_arc);
        if let Err(e) = recover_ingestions(&ctx, &data_dir, &catalog_arc, &mut repl_state) {
            record_startup_error(&repl_state.task_health, "ingestion-recovery", &e);
        }
        if let Err(e) = recover_indexes(&catalog_arc, &data_dir, &repl_state) {
            eprintln!("Index recovery error (continuing): {e:#}");
        }
        mark_all_ready(&recovery_registry, &catalog_arc);

        println!("rust-olap v{}", env!("CARGO_PKG_VERSION"));
        println!("Data directory: {}", data_dir.display());
        println!("{}", repl::help::HELP);

        repl_loop(
            &ctx,
            &data_dir,
            &catalog_arc,
            &mut repl_state,
            Duration::from_secs(cli.query_timeout_secs),
        )
        .await?;
        shutdown_repl_state(&mut repl_state).await;
    } else if http_listener.is_some() || flight_listener.is_some() {
        println!("FlareDB server mode");
        println!("Data directory: {}", data_dir.display());
        println!("Running in server mode (no REPL). Press Ctrl+C to stop.");
        // Installed before anything is served or recovered, so a signal that
        // arrives from here on ends in the orderly shutdown below.
        let shutdown = shutdown_signal()?;

        if let Some(listener) = http_listener {
            let http_state = http_api::AppState {
                ctx: ctx.clone(),
                catalog: Arc::clone(&catalog_arc),
                start_time,
                ingestion_health: Arc::clone(&health_registry),
                task_health: Arc::clone(&task_health),
                recovery: Arc::clone(&recovery_registry),
                query_timeout: Duration::from_secs(cli.query_timeout_secs),
                metrics_handle: metrics_handle.clone(),
            };
            tokio::spawn(async move {
                if let Err(e) = http_api::start_http_server(listener, http_state).await {
                    eprintln!("HTTP server error: {e:#}");
                }
            });
        }

        if let Some(listener) = flight_listener {
            let flight_ctx = ctx.clone();
            let flight_token = cli.flight_token.clone();
            let query_timeout = Duration::from_secs(cli.query_timeout_secs);
            tokio::spawn(async move {
                if let Err(e) = flight_sql::start_flight_sql_server(
                    listener,
                    flight_ctx,
                    flight_token,
                    query_timeout,
                )
                .await
                {
                    eprintln!("Flight SQL server error: {e:#}");
                }
            });
        }

        // Serve-during-recovery (FLA-121): the listener is already bound above.
        // Run recovery in a background task that OWNS `repl_state` — this both
        // satisfies the `&mut ReplState` requirement and keeps `repl_state`
        // (and its spawned IngestionTasks) alive for the lifetime of the
        // process. The task marks each table `Ready` as its pipeline resumes
        // (`Failed` on a per-table error, without aborting the others), then
        // awaits Ctrl+C or SIGTERM and performs the orderly shutdown.
        let recovery_ctx = ctx.clone();
        let recovery_catalog = Arc::clone(&catalog_arc);
        let recovery_data_dir = data_dir.clone();
        let recovery_reg = Arc::clone(&recovery_registry);
        let recovery_handle = tokio::spawn(async move {
            run_background_recovery(
                &recovery_ctx,
                &recovery_data_dir,
                &recovery_catalog,
                &mut repl_state,
                &recovery_reg,
            );

            shutdown.await;
            println!("Shutting down...");
            shutdown_repl_state(&mut repl_state).await;
        });

        if let Err(e) = recovery_handle.await {
            eprintln!("background recovery/shutdown task failed: {e}");
        }
    } else {
        bail!(
            "stdin is not a terminal and neither --http nor --flight was specified. Nothing to do."
        );
    }

    Ok(())
}

/// Bind a listener for `address`, when one was given.
async fn bind_listener(name: &str, address: Option<&str>) -> Result<Option<TcpListener>> {
    let Some(address) = address else {
        return Ok(None);
    };
    let socket: SocketAddr = address
        .parse()
        .with_context(|| format!("invalid {name} listen address: {address}"))?;
    let listener = TcpListener::bind(socket)
        .await
        .with_context(|| format!("failed to bind {name} server to {address}"))?;
    Ok(Some(listener))
}

/// Resolves on the first Ctrl+C (SIGINT) or SIGTERM (`docker stop`, Kubernetes).
/// The handlers are installed when this returns.
#[cfg(unix)]
fn shutdown_signal() -> Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut interrupt = signal(SignalKind::interrupt()).context("failed to listen for SIGINT")?;
    let mut terminate = signal(SignalKind::terminate()).context("failed to listen for SIGTERM")?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    })
}

#[cfg(not(unix))]
fn shutdown_signal() -> Result<impl Future<Output = ()>> {
    Ok(async {
        if let Err(e) = tokio::signal::ctrl_c().await {
            eprintln!("failed to listen for Ctrl+C: {e:#}");
        }
    })
}

/// Build the S3/`MinIO` object-store config from the CLI, or `None` when S3 is
/// not configured. Validates credentials upfront: empty strings are accepted by
/// the S3 builder but deferred to the first I/O call with an opaque auth error,
/// so fail fast with a clear message instead.
fn build_object_store_config(
    cli: &Cli,
) -> Result<Option<Arc<rust_olap::object_storage::ObjectStorageConfig>>> {
    let (Some(endpoint), Some(bucket)) = (&cli.s3_endpoint, &cli.s3_bucket) else {
        return Ok(None);
    };
    anyhow::ensure!(
        cli.s3_access_key_id
            .as_deref()
            .is_some_and(|s| !s.is_empty()),
        "S3 credentials are required: set --s3-access-key-id (or FLAREDB_S3_ACCESS_KEY_ID)"
    );
    anyhow::ensure!(
        cli.s3_secret_access_key
            .as_deref()
            .is_some_and(|s| !s.is_empty()),
        "S3 credentials are required: set --s3-secret-access-key (or FLAREDB_S3_SECRET_ACCESS_KEY)"
    );
    Ok(Some(Arc::new(
        rust_olap::object_storage::ObjectStorageConfig {
            endpoint: endpoint.clone(),
            bucket: bucket.clone(),
            access_key_id: cli.s3_access_key_id.clone().expect("validated above"),
            secret_access_key: cli.s3_secret_access_key.clone().expect("validated above"),
            region: cli.s3_region.clone(),
            allow_http: cli.s3_allow_http,
        },
    )))
}

/// Build the sink every writer seals through. With `--iceberg-sink-uri`, the
/// REST catalog (which requires S3 and `--iceberg-sink-warehouse`); otherwise the
/// file catalog with its warehouse at `--iceberg-warehouse` (default
/// `<data-dir>/warehouse`), local or `s3://`.
async fn build_iceberg_sink(
    cli: &Cli,
    data_dir: &std::path::Path,
    object_store: Option<&rust_olap::object_storage::ObjectStorageConfig>,
) -> Result<Arc<rust_olap::iceberg_sink::IcebergSink>> {
    let sink = if let Some(uri) = cli.iceberg_sink_uri.as_deref() {
        let warehouse = cli.iceberg_sink_warehouse.clone().context(
            "--iceberg-sink-warehouse (FLAREDB_ICEBERG_SINK_WAREHOUSE) is required when \
             --iceberg-sink-uri is set",
        )?;
        let store = object_store.context(
            "the Iceberg REST sink requires the S3 object store: set \
             --s3-endpoint/--s3-bucket and credentials",
        )?;
        let sink = rust_olap::iceberg_sink::IcebergSink::connect(
            &rust_olap::iceberg_sink::IcebergSinkConfig {
                catalog_name: "flaredb-owned".to_owned(),
                uri: uri.to_owned(),
                warehouse: warehouse.clone(),
                namespace: cli.iceberg_sink_namespace.clone(),
                object_store: store.clone(),
            },
        )
        .await
        .context("failed to connect the owned Iceberg sink")?;
        tracing::info!(
            %uri,
            %warehouse,
            namespace = %cli.iceberg_sink_namespace,
            "Iceberg REST sink configured for seal commits"
        );
        sink
    } else {
        let sink = rust_olap::iceberg_sink::IcebergSink::open_writer_warehouse(
            data_dir,
            cli.iceberg_warehouse.as_deref(),
            &cli.iceberg_sink_namespace,
            object_store,
        )
        .await
        .context("failed to open the Iceberg file catalog")?;
        tracing::info!(
            warehouse = cli.iceberg_warehouse.as_deref().unwrap_or("<data-dir>/warehouse"),
            namespace = %cli.iceberg_sink_namespace,
            "Iceberg file catalog configured for seal commits"
        );
        sink
    };
    Ok(Arc::new(sink))
}

/// Seed the recovery registry from the catalog (FLA-121).
///
/// A table whose PK index must be rebuilt on restart (has an `ingestion_config`
/// AND an upsert config) is gated `Recovering`; every other table is seeded
/// `Ready` so it serves immediately.
fn seed_recovery_registry(
    registry: &rust_olap::health::RecoveryRegistry,
    catalog: &Arc<RwLock<Catalog>>,
) -> Result<()> {
    // Snapshot table→status under the catalog read lock, then release it before
    // writing the registry (avoids holding two locks at once).
    let statuses: Vec<(String, rust_olap::health::RecoveryStatus)> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.list_tables()
            .into_iter()
            .filter_map(|name| {
                let table = cat.get_table(name)?;
                let needs_recovery =
                    table.running_ingestion_config().is_some() && table.upsert_config().is_some();
                let status = if needs_recovery {
                    rust_olap::health::RecoveryStatus::Recovering
                } else {
                    rust_olap::health::RecoveryStatus::Ready
                };
                Some((name.to_owned(), status))
            })
            .collect()
    };
    for (name, status) in statuses {
        rust_olap::health::mark(registry, &name, status)
            .context("failed to seed recovery registry")?;
    }
    Ok(())
}

/// Mark every table currently in the catalog `Ready` (used by the REPL branch,
/// which is never gated).
fn mark_all_ready(registry: &rust_olap::health::RecoveryRegistry, catalog: &Arc<RwLock<Catalog>>) {
    let names: Vec<String> = {
        let Ok(cat) = catalog.read() else {
            eprintln!("BUG: catalog lock poisoned while marking tables ready");
            return;
        };
        cat.list_tables().into_iter().map(str::to_owned).collect()
    };
    for name in names {
        // A table whose committed state could not be rebuilt stays refused.
        if rust_olap::health::status_nonblocking(registry, &name)
            == Some(rust_olap::health::RecoveryStatus::Unavailable)
        {
            continue;
        }
        if let Err(e) =
            rust_olap::health::mark(registry, &name, rust_olap::health::RecoveryStatus::Ready)
        {
            eprintln!("Warning: failed to mark '{name}' ready: {e}");
        }
    }
}

fn record_startup_error(registry: &TaskHealthRegistry, name: &str, error: &anyhow::Error) {
    eprintln!("{name} error (continuing): {error:#}");
    match registry.write() {
        Ok(mut health) => {
            health.insert(
                name.to_owned(),
                rust_olap::health::BackgroundTaskHealth {
                    name: name.to_owned(),
                    status: "error".to_owned(),
                    error: Some(format!("{error:#}")),
                },
            );
        }
        Err(poisoned) => eprintln!("failed to record startup error: {poisoned}"),
    }
}

fn seed_unstarted_tables(
    registry: &rust_olap::health::RecoveryRegistry,
    catalog: &Arc<RwLock<Catalog>>,
) -> Result<()> {
    let pending = {
        let catalog = catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?;
        catalog
            .list_tables()
            .into_iter()
            .map(|name| {
                let table = catalog
                    .get_table(name)
                    .context("listed table disappeared")?;
                let status = if table.running_ingestion_config().is_some() {
                    rust_olap::health::RecoveryStatus::Failed
                } else {
                    rust_olap::health::RecoveryStatus::Ready
                };
                Ok((name.to_owned(), status))
            })
            .collect::<Result<Vec<_>>>()?
    };
    for (name, status) in pending {
        // Preserve explicit successful and failed source-start statuses.
        rust_olap::health::mark_if_absent(registry, &name, status)?;
    }
    Ok(())
}

/// Run startup recovery in the background, flipping each table to `Ready` as its
/// ingestion pipeline resumes (`Failed` on a per-table error). A single table's
/// failure never aborts the others or process startup (FLA-121).
fn run_background_recovery(
    ctx: &SessionContext,
    data_dir: &std::path::Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
    recovery_registry: &rust_olap::health::RecoveryRegistry,
) {
    if let Err(e) = recovery::recover_ingestions_tracked(ctx, data_dir, catalog, repl_state) {
        record_startup_error(&repl_state.task_health, "ingestion-recovery", &e);
    }
    if let Err(e) = seed_unstarted_tables(recovery_registry, catalog) {
        record_startup_error(&repl_state.task_health, "recovery-status", &e);
    }

    if let Err(e) = recover_indexes(catalog, data_dir, repl_state) {
        eprintln!("Index recovery error (continuing): {e:#}");
    }
}

/// Orderly shutdown of ingestion tasks and background workers owned by
/// `repl_state`.
async fn shutdown_repl_state(repl_state: &mut ReplState) {
    for ingestion in repl_state.active_ingestions.values() {
        ingestion.source.request_shutdown();
    }
    for (table_name, mut ingestion) in repl_state.active_ingestions.drain() {
        if let Err(e) = ingestion.stop().await {
            eprintln!("Warning: failed to flush ingestion for {table_name}: {e:#}");
        }
    }
    if let Some(runtime) = &repl_state.ingestion_runtime
        && let Err(error) = runtime.shutdown().await
    {
        eprintln!("Warning: ingestion runtime shutdown failed: {error:#}");
    }
    match repl_state.mutable_segments_registry.write() {
        Ok(mut registry) => registry.clear(),
        Err(e) => eprintln!("Warning: mutable segments registry lock poisoned on shutdown: {e}"),
    }

    repl_state.indexer.shutdown().await;
}

#[cfg(test)]
mod tests {
    use super::{
        Cli, Parser as _, Result, build_iceberg_sink, build_object_store_config,
        record_startup_error, seed_unstarted_tables,
    };
    use std::collections::HashMap;
    use std::path::Path;
    use std::sync::{Arc, RwLock};
    use std::time::{Duration, Instant};

    use datafusion::execution::memory_pool::MemoryPool;

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::prelude::SessionContext;
    use tempfile::TempDir;

    use rust_olap::catalog::Catalog;
    use rust_olap::indexer::BackgroundIndexer;
    use rust_olap::query_exec::SegmentQueryPlanner;
    use rust_olap::schema_provider::OlapSchema;
    use rust_olap::star_tree::StarTreeConfig;
    use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
    use rust_olap::table_config::TableConfig;

    use crate::recovery::{
        TableIndexInfo, collect_inverted_index_jobs, collect_star_tree_jobs, recover_indexes,
    };
    use crate::repl::ReplState;
    use crate::repl::commands::index::handle_index_set;
    use crate::repl::commands::load::handle_load;
    use crate::table_config_loader::sync_index_config_from_file;

    fn write_csv(dir: &Path, name: &str, content: &str) -> std::path::PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, content).expect("failed to write CSV file");
        path
    }

    /// Poll `/health` until the freshly-spawned server accepts connections, so
    /// server tests don't flake on a loaded machine where a single
    /// `yield_now()` isn't enough for `axum::serve` to start listening. Bounded
    /// (~20 tries × 5 ms) and only gates the readiness wait, never the
    /// assertions.
    async fn wait_for_server_ready(client: &reqwest::Client, addr: std::net::SocketAddr) {
        for _ in 0..20 {
            if client
                .get(format!("http://{addr}/health"))
                .send()
                .await
                .is_ok()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("server at {addr} did not become ready within the readiness window");
    }

    async fn test_repl_state(catalog: &Arc<RwLock<Catalog>>, data_dir: &Path) -> ReplState {
        let data_dir_buf = data_dir.to_path_buf();
        let sink = rust_olap::iceberg_sink::IcebergSink::open_writer_warehouse(
            data_dir, None, "flaredb", None,
        )
        .await
        .expect("open the default file-catalog sink");
        let key_store = rust_olap::upsert::key_store::UpsertKeyStore::open_temporary(16 << 20)
            .expect("open a temporary upsert key store");
        let memory_pool = Arc::clone(key_store.pool());
        let mut state = ReplState::new(
            catalog,
            &data_dir_buf,
            Arc::new(RwLock::new(HashMap::new())),
            Arc::new(RwLock::new(HashMap::new())),
            Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
            crate::repl::StorageWiring {
                object_store_config: None, // no S3 config in tests
                iceberg_sink: Arc::new(sink),
                upsert_key_store: key_store,
                memory_pool,
            },
            crate::repl::IndexCaches {
                // Zero budget mirrors OlapSchema::table — the SegmentTable path
                // does not use star-tree indexes.
                star_tree: Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(0)),
                inverted: Arc::new(rust_olap::index_cache::InvertedIndexCache::new(0)),
                bloom: Arc::new(rust_olap::index_cache::BloomFilterCache::new(0)),
                range: None,
            },
        );
        state.indexer.start();
        state
    }

    const UPSERT_SCHEMA: &str = r#"[{"name":"id","type":"Int64","nullable":false},{"name":"v","type":"Int64","nullable":false}]"#;

    fn upsert_table_config(table: &str, extra: &str) -> String {
        format!(
            r#"{{"tableName":"{table}","schema":{UPSERT_SCHEMA},"upsertConfig":{{"mode":"FULL","primary_key_columns":["id"]}}{extra}}}"#
        )
    }

    async fn command(
        state: &mut ReplState,
        catalog: &Arc<RwLock<Catalog>>,
        data_dir: &Path,
        input: &str,
    ) -> Result<bool> {
        crate::repl::handle_input(
            &SessionContext::new(),
            input,
            data_dir,
            catalog,
            state,
            Duration::from_secs(30),
        )
        .await
    }

    /// Every `(id, v)` row a query of `table` returns, in order.
    async fn id_values(
        state: &ReplState,
        catalog: &Arc<RwLock<Catalog>>,
        data_dir: &Path,
        table: &str,
    ) -> Vec<(i64, i64)> {
        let olap_schema = OlapSchema::new(
            Arc::clone(catalog),
            Arc::new(rust_olap::index_cache::InvertedIndexCache::new(0)),
            Arc::new(rust_olap::index_cache::BloomFilterCache::new(0)),
            None,
            Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        )
        .with_bitmap_registry(Arc::clone(&state.bitmap_registry));
        let parts = rust_olap::session::SessionParts::new(
            StarTreeOptimizer::new(Arc::clone(catalog)),
            StarTreeQueryPlanner {
                extension_planners: vec![],
            },
            planner_sink(data_dir),
        );
        let ctx = rust_olap::session::build_session(parts).expect("session");
        ctx.catalog("datafusion")
            .expect("default catalog")
            .register_schema("public", Arc::new(olap_schema))
            .expect("register schema");
        let batches = ctx
            .sql(&format!("SELECT id, v FROM {table} ORDER BY id, v"))
            .await
            .expect("plan")
            .collect()
            .await
            .expect("query");
        batches
            .iter()
            .flat_map(|batch| {
                let column = |i: usize| {
                    batch
                        .column(i)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("Int64")
                };
                let (ids, values) = (column(0), column(1));
                (0..batch.num_rows()).map(|row| (ids.value(row), values.value(row)))
            })
            .collect()
    }

    /// FLA-266: updating the oldest key returns one row, before and after a
    /// restart.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn updating_the_oldest_key_returns_one_row_across_a_restart() {
        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(data_dir.join("tables")).expect("data dir");
        let files = [
            write_csv(tmp.path(), "a.csv", "id,v\n1,10\n2,20\n"),
            write_csv(tmp.path(), "b.csv", "id,v\n3,30\n"),
            write_csv(tmp.path(), "c.csv", "id,v\n1,11\n"),
        ];
        let expected = vec![(1, 11), (2, 20), (3, 30)];
        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        let mut state = test_repl_state(&catalog, &data_dir).await;
        let create = format!(
            r#".create t '{UPSERT_SCHEMA}' --upsert '{{"mode":"FULL","primary_key_columns":["id"]}}'"#
        );
        command(&mut state, &catalog, &data_dir, &create)
            .await
            .expect("create");
        for file in &files {
            let load = format!(".load {} t", file.display());
            command(&mut state, &catalog, &data_dir, &load)
                .await
                .expect("load");
        }
        assert_eq!(id_values(&state, &catalog, &data_dir, "t").await, expected);
        state.indexer.shutdown().await;
        drop(state);

        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        let state = test_repl_state(&catalog, &data_dir).await;
        crate::recovery::prepare_committed_state(None, None, &data_dir, &catalog, &state)
            .await
            .expect("restart");
        assert_eq!(id_values(&state, &catalog, &data_dir, "t").await, expected);
    }

    /// A table made from a config file, by `.table` or from the startup folder,
    /// takes loads and keeps one row per key.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn config_file_upsert_tables_take_loads_and_keep_one_row_per_key() {
        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(data_dir.join("tables")).expect("data dir");
        let configs = tmp.path().join("configs");
        std::fs::create_dir_all(&configs).expect("configs dir");
        std::fs::write(
            configs.join("folder.json"),
            upsert_table_config("folder", ""),
        )
        .expect("config");
        let command_config = tmp.path().join("by_command.json");
        std::fs::write(&command_config, upsert_table_config("by_command", "")).expect("config");
        let first = write_csv(tmp.path(), "a.csv", "id,v\n1,10\n2,20\n");
        let second = write_csv(tmp.path(), "c.csv", "id,v\n1,11\n");
        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        let mut state = test_repl_state(&catalog, &data_dir).await;
        crate::table_config_loader::load_table_configs(
            &configs,
            &catalog,
            None,
            &state.iceberg_sink,
            &state.pk_index_registry,
            &std::collections::HashSet::new(),
        )
        .await
        .expect("folder");
        let table = format!(".table {}", command_config.display());
        command(&mut state, &catalog, &data_dir, &table)
            .await
            .expect(".table");

        for name in ["folder", "by_command"] {
            for file in [&first, &second] {
                let load = format!(".load {} {name}", file.display());
                command(&mut state, &catalog, &data_dir, &load)
                    .await
                    .expect("load");
            }
            assert_eq!(
                id_values(&state, &catalog, &data_dir, name).await,
                vec![(1, 11), (2, 20)],
                "{name}"
            );
        }
        state.indexer.shutdown().await;
    }

    /// `.table` with an ingestion source starts it for an upsert table.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_config_file_upsert_table_starts_streaming() {
        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(data_dir.join("tables")).expect("data dir");
        let config = tmp.path().join("s.json");
        std::fs::write(
            &config,
            upsert_table_config(
                "s",
                r#","ingestionConfig":{"topic":"events","brokers":"127.0.0.1:1"}"#,
            ),
        )
        .expect("config");
        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        let mut state = test_repl_state(&catalog, &data_dir).await;
        state.ingestion_memory_pool = Some(Arc::new(
            datafusion::execution::memory_pool::UnboundedMemoryPool::default(),
        ));

        let table = format!(".table {}", config.display());
        command(&mut state, &catalog, &data_dir, &table)
            .await
            .expect(".table starts the source");
        assert!(state.active_ingestions.contains_key("s"));
        command(&mut state, &catalog, &data_dir, ".stop s")
            .await
            .expect("stop");
        state.indexer.shutdown().await;
    }

    /// A load finds out that an upsert table has no key index before it commits.
    #[tokio::test]
    async fn a_load_into_a_table_without_a_key_index_commits_nothing() {
        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(data_dir.join("tables")).expect("data dir");
        let csv = write_csv(tmp.path(), "a.csv", "id,v\n1,10\n");
        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        let mut state = test_repl_state(&catalog, &data_dir).await;
        let create = format!(
            r#".create t '{UPSERT_SCHEMA}' --upsert '{{"mode":"FULL","primary_key_columns":["id"]}}'"#
        );
        command(&mut state, &catalog, &data_dir, &create)
            .await
            .expect("create");
        state.pk_index_registry.release_table("t").expect("release");

        let load = format!(".load {} t", csv.display());
        let error = command(&mut state, &catalog, &data_dir, &load)
            .await
            .expect_err("no key index");
        assert!(
            format!("{error:#}").contains("has no key index"),
            "{error:#}"
        );
        let committed = state
            .iceberg_sink
            .capture_committed_snapshot("t")
            .await
            .expect("snapshot")
            .expect("table");
        assert!(committed.data_files.is_empty());
        state.indexer.shutdown().await;
    }

    /// FLA-266: `max_entries` is an unknown upsert field, refused by name.
    #[tokio::test]
    async fn upsert_settings_with_an_unknown_field_are_refused_by_name() {
        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(data_dir.join("tables")).expect("data dir");
        let config = tmp.path().join("c.json");
        std::fs::write(
            &config,
            upsert_table_config("c", "").replace(r#"["id"]"#, r#"["id"],"max_entries":100"#),
        )
        .expect("config");
        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        let mut state = test_repl_state(&catalog, &data_dir).await;

        let create = format!(
            r#".create t '{UPSERT_SCHEMA}' --upsert '{{"mode":"FULL","primary_key_columns":["id"],"max_entries":100}}'"#
        );
        let table = format!(".table {}", config.display());
        for input in [create, table] {
            let error = command(&mut state, &catalog, &data_dir, &input)
                .await
                .expect_err("refused");
            assert!(
                format!("{error:#}").contains("unknown field `max_entries`"),
                "{error:#}"
            );
        }
        let names: Vec<String> = catalog
            .read()
            .expect("catalog")
            .list_tables()
            .into_iter()
            .map(str::to_owned)
            .collect();
        assert!(names.is_empty(), "{names:?}");
        state.indexer.shutdown().await;
    }

    /// FLA-263: a failed index job waits to be retried. It goes when its table
    /// or configuration does, and only then.
    #[tokio::test]
    async fn waiting_index_jobs_go_with_the_table_or_config_they_were_for() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        let csv = write_csv(tmp.path(), "t.csv", "id,name\n1,a\n");
        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        let mut state = test_repl_state(&catalog, &data_dir).await;
        let ctx = SessionContext::new();
        let create = r#".create t '[{"name":"id","type":"Int64","nullable":true},{"name":"name","type":"Utf8","nullable":true}]'"#;
        let load = format!(".load {} t", csv.display());
        // A plain file where the table's directory goes: no index can be written.
        std::fs::create_dir_all(data_dir.join("tables")).expect("tables dir");
        let block = || std::fs::write(data_dir.join("tables/t"), "x").expect("block the table");
        macro_rules! run {
            ($command:expr) => {
                crate::repl::handle_input(
                    &ctx,
                    $command,
                    &data_dir,
                    &catalog,
                    &mut state,
                    Duration::from_secs(30),
                )
                .await
                .expect("command")
            };
        }
        let waiting = |state: &ReplState| state.indexer.pending_for_table("t");
        // A job the indexer is running is out of the queue until it is put back.
        macro_rules! eventually {
            ($condition:expr) => {
                tokio::time::timeout(Duration::from_secs(30), async {
                    while !$condition {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("the job returns to the queue")
            };
        }

        run!(create);
        block();
        run!(".inverted t set name");
        run!(&load);
        assert_eq!(waiting(&state), 1);

        // The same columns again queue nothing, so the job is still wanted.
        run!(".inverted t set name");
        assert_eq!(waiting(&state), 1);

        // Another index coming and going leaves it.
        run!(
            r#".index t set '{"dimensions_split_order":["name"],"metric_aggregations":[{"column":"id","functions":["SUM"]}]}'"#
        );
        run!(".index t drop");
        eventually!(state.indexer.queue().waiting_for_table("t").is_some());

        run!(".inverted t clear");
        assert_eq!(waiting(&state), 0);

        run!(".inverted t set name");
        // Setting them again queues the segment the table already has.
        assert_eq!(waiting(&state), 1);
        run!(&load);
        eventually!(waiting(&state) == 2);
        std::fs::remove_file(data_dir.join("tables/t")).expect("unblock");
        run!(".drop t");
        run!(create);
        assert_eq!(waiting(&state), 0);
        assert!(state.indexer.queue().waiting_for_table("t").is_none());
        state.indexer.shutdown().await;
    }

    const NAMED: &str = r#".create t '[{"name":"id","type":"Int64","nullable":true},{"name":"name","type":"Utf8","nullable":true}]'"#;

    async fn run(
        state: &mut ReplState,
        catalog: &Arc<RwLock<Catalog>>,
        data_dir: &Path,
        command: &str,
    ) {
        crate::repl::handle_input(
            &SessionContext::new(),
            command,
            data_dir,
            catalog,
            state,
            Duration::from_secs(30),
        )
        .await
        .expect("command");
    }

    /// Wait until every segment of `t` has the inverted index of `columns`.
    async fn wait_inverted(catalog: &Arc<RwLock<Catalog>>, columns: &[&str]) {
        let columns: Vec<String> = columns.iter().map(|&column| column.to_owned()).collect();
        let hash = rust_olap::catalog::compute_inverted_index_hash(&columns);
        tokio::time::timeout(Duration::from_secs(60), async {
            while !catalog
                .read()
                .expect("catalog")
                .get_table("t")
                .expect("table")
                .segments()
                .iter()
                .all(|segment| {
                    segment
                        .indexes
                        .config_hash(rust_olap::index_state::SidecarKind::Inverted)
                        == Some(hash.as_str())
                })
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the background indexer builds the inverted index");
    }

    /// FLA-263: `.inverted set` indexes the segments the table already has.
    #[tokio::test]
    async fn setting_inverted_columns_builds_them_for_existing_segments() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        let csv = write_csv(tmp.path(), "t.csv", "id,name\n1,a\n2,b\n3,a\n");
        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        let mut state = test_repl_state(&catalog, &data_dir).await;
        run(&mut state, &catalog, &data_dir, NAMED).await;
        let load = format!(".load {} t", csv.display());
        run(&mut state, &catalog, &data_dir, &load).await;

        run(&mut state, &catalog, &data_dir, ".inverted t set name").await;
        wait_inverted(&catalog, &["name"]).await;

        let ctx = create_star_tree_session(&catalog, &data_dir);
        let plan = ctx
            .sql("SELECT COUNT(*) FROM t WHERE name = 'a'")
            .await
            .expect("plan")
            .create_physical_plan()
            .await
            .expect("physical plan");
        let info = rust_olap::query_path::extract_query_path(&plan);
        assert_eq!(
            info.path,
            rust_olap::query_path::QueryPath::InvertedCount,
            "{info:?}"
        );

        // Indexed already: the same columns queue nothing.
        run(&mut state, &catalog, &data_dir, ".inverted t set name").await;
        assert_eq!(state.indexer.pending_for_table("t"), 0);
        state.indexer.shutdown().await;
    }

    /// FLA-263: new columns replace the job waiting to build the old ones.
    #[tokio::test]
    async fn changing_inverted_columns_replaces_a_waiting_build() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(data_dir.join("tables")).expect("create data dir");
        let csv = write_csv(tmp.path(), "t.csv", "id,name\n1,a\n");
        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        let mut state = test_repl_state(&catalog, &data_dir).await;
        run(&mut state, &catalog, &data_dir, NAMED).await;
        // A plain file where the table's directory goes: no index can be written.
        std::fs::write(data_dir.join("tables/t"), "x").expect("block the table");
        run(&mut state, &catalog, &data_dir, ".inverted t set name").await;
        let load = format!(".load {} t", csv.display());
        run(&mut state, &catalog, &data_dir, &load).await;
        assert_eq!(state.indexer.pending_for_table("t"), 1);

        run(&mut state, &catalog, &data_dir, ".inverted t set id").await;
        assert_eq!(state.indexer.pending_for_table("t"), 1);

        std::fs::remove_file(data_dir.join("tables/t")).expect("unblock");
        wait_inverted(&catalog, &["id"]).await;
        state.indexer.shutdown().await;
    }

    /// FLA-263: a segment a rebuild from Iceberg brings back may never have had
    /// a job; the rebuild queues what it is missing.
    #[tokio::test]
    async fn a_table_rebuilt_from_iceberg_queues_its_missing_indexes() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(data_dir.join("tables")).expect("create data dir");
        let csv = write_csv(tmp.path(), "t.csv", "id,name\n1,a\n");
        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        let mut state = test_repl_state(&catalog, &data_dir).await;
        run(&mut state, &catalog, &data_dir, NAMED).await;
        run(&mut state, &catalog, &data_dir, ".inverted t set name").await;
        std::fs::write(data_dir.join("tables/t"), "x").expect("block the table");
        // A committed segment nothing queued a job for.
        let registries = rust_olap::file_load::LoadRegistries {
            index_queue: rust_olap::indexer::IndexQueue::default(),
            ..state.load_registries()
        };
        rust_olap::file_load::load_file_reporting(
            &catalog,
            &data_dir,
            &csv,
            "t",
            &state.iceberg_sink,
            &registries,
        )
        .await
        .expect("load");
        std::fs::remove_file(data_dir.join("tables/t")).expect("unblock");
        assert_eq!(state.indexer.pending_for_table("t"), 0);

        crate::repl::rebuild_table_from_iceberg(&catalog, &data_dir, &state, "t")
            .await
            .expect("rebuild");

        wait_inverted(&catalog, &["name"]).await;
        state.indexer.shutdown().await;
    }

    /// FLA-263: a refused DROP puts the table back with its missing indexes
    /// queued, on a table that was not ingesting too.
    #[tokio::test]
    async fn a_refused_drop_queues_the_missing_indexes() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(data_dir.join("tables")).expect("create data dir");
        let csv = write_csv(tmp.path(), "t.csv", "id,name\n1,a\n");
        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        let mut state = test_repl_state(&catalog, &data_dir).await;
        run(&mut state, &catalog, &data_dir, NAMED).await;
        run(&mut state, &catalog, &data_dir, ".inverted t set name").await;
        std::fs::write(data_dir.join("tables/t"), "x").expect("block the table");
        // A committed segment with no job, as when the DROP discarded it.
        let registries = rust_olap::file_load::LoadRegistries {
            index_queue: rust_olap::indexer::IndexQueue::default(),
            ..state.load_registries()
        };
        rust_olap::file_load::load_file_reporting(
            &catalog,
            &data_dir,
            &csv,
            "t",
            &state.iceberg_sink,
            &registries,
        )
        .await
        .expect("load");
        std::fs::remove_file(data_dir.join("tables/t")).expect("unblock");

        // The catalog's pointer directory is read-only: the drop is refused.
        let pointers = data_dir.join("iceberg_catalog/tables");
        let mode = |mode| {
            std::fs::set_permissions(&pointers, std::fs::Permissions::from_mode(mode))
                .expect("set permissions");
        };
        mode(0o555);
        let refused = crate::repl::handle_input(
            &SessionContext::new(),
            ".drop t",
            &data_dir,
            &catalog,
            &mut state,
            Duration::from_secs(30),
        )
        .await;
        mode(0o755);
        assert!(
            catalog.read().expect("catalog").get_table("t").is_some(),
            "{refused:?}"
        );

        wait_inverted(&catalog, &["name"]).await;
        state.indexer.shutdown().await;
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

        let catalog = Catalog::new(&data_dir);
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut repl_state = test_repl_state(&catalog_arc, &data_dir).await;

        handle_load(
            &catalog_arc,
            &data_dir,
            csv_a.to_str().unwrap(),
            "cities",
            &repl_state.iceberg_sink,
            &repl_state.load_registries(),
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
            &repl_state.iceberg_sink,
            &repl_state.load_registries(),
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

    /// A real sink over its own empty warehouse under `dir`, for a hand-built
    /// session whose planner needs the writer's sink.
    fn planner_sink(dir: &Path) -> Arc<rust_olap::iceberg_sink::IcebergSink> {
        let dir = dir.join("planner-sink");
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    tokio::runtime::Runtime::new()
                        .expect("runtime")
                        .block_on(rust_olap::iceberg_sink::IcebergSink::open_writer_warehouse(
                            &dir, None, "flaredb", None,
                        ))
                        .expect("open planner sink")
                })
                .join()
                .expect("sink thread")
        })
        .into()
    }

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
            None,
            Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        );

        let optimizer = StarTreeOptimizer::new(Arc::clone(catalog));
        let index_cache = Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(
            256 * 1024 * 1024,
        ));
        let sink = planner_sink(data_dir);
        let segment_query_planner = SegmentQueryPlanner::new(
            Arc::clone(catalog),
            data_dir.to_path_buf(),
            index_cache,
            Some(inverted_cache),
            Some(bloom_cache),
            None,
            Arc::clone(&sink),
        );
        let query_planner = StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(segment_query_planner)],
        };
        let parts = rust_olap::session::SessionParts::new(optimizer, query_planner, sink);
        let ctx = rust_olap::session::build_session(parts).expect("build FlareDB session");

        ctx.catalog("datafusion")
            .expect("default catalog should exist")
            .register_schema("public", Arc::new(olap_schema))
            .expect("should register OLAP schema");

        ctx
    }

    #[tokio::test]
    async fn end_to_end_star_tree_integration() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_a = write_csv(
            &csv_dir,
            "cities1.csv",
            "city,country,population\nNYC,US,8000000\nLA,US,4000000\nBerlin,DE,3700000\n",
        );

        let catalog = Catalog::new(&data_dir);
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut repl_state = test_repl_state(&catalog_arc, &data_dir).await;

        handle_load(
            &catalog_arc,
            &data_dir,
            csv_a.to_str().unwrap(),
            "cities",
            &repl_state.iceberg_sink,
            &repl_state.load_registries(),
        )
        .await
        .expect("first load should succeed");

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
                !std::fs::read_dir(&seg_dir)
                    .unwrap()
                    .flatten()
                    .any(|entry| entry.file_name().to_string_lossy().starts_with("startree.")),
                "no star-tree index should exist before config is set"
            );
        }

        let json_config = r#"{"dimensions_split_order":["country","city"],"metric_aggregations":[{"column":"population","functions":["SUM"]},{"column":"*","functions":["COUNT"]}],"max_leaf_records":1}"#;
        handle_index_set(
            &catalog_arc,
            &repl_state.iceberg_sink,
            "cities",
            json_config,
            &repl_state.indexer,
        )
        .await
        .expect("handle_index_set should succeed");

        repl_state.indexer.shutdown().await;
        repl_state.indexer = BackgroundIndexer::new(Arc::clone(&catalog_arc), data_dir.clone())
            .with_provider_registry(Arc::clone(&repl_state.table_provider_registry))
            .with_object_store_config(None);
        repl_state.indexer.start();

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
            let state = table.segments()[0]
                .indexes
                .star_tree
                .as_ref()
                .expect("the rebuild records its star-tree");
            assert!(
                seg_dir.join(&state.files[0]).exists(),
                "the recorded star-tree should exist after config is set"
            );
        }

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
            &repl_state.iceberg_sink,
            &repl_state.load_registries(),
        )
        .await
        .expect("second load should succeed");

        repl_state.indexer.shutdown().await;
        repl_state.indexer = BackgroundIndexer::new(Arc::clone(&catalog_arc), data_dir.clone())
            .with_provider_registry(Arc::clone(&repl_state.table_provider_registry))
            .with_object_store_config(None);
        repl_state.indexer.start();

        {
            let cat = catalog_arc.read().unwrap();
            let table = cat.get_table("cities").expect("table should exist");
            assert_eq!(table.segments().len(), 2, "should have 2 segments");
            for seg in table.segments() {
                let seg_dir = data_dir.join("tables").join("cities").join(&seg.id);
                let state = seg
                    .indexes
                    .star_tree
                    .as_ref()
                    .expect("each segment records its star-tree");
                assert!(
                    seg_dir.join(&state.files[0]).exists(),
                    "segment {} should have its recorded star-tree",
                    seg.id
                );
            }
        }

        let ctx = create_star_tree_session(&catalog_arc, &data_dir);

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

        let catalog = Catalog::new(&data_dir);
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut repl_state = test_repl_state(&catalog_arc, &data_dir).await;
        handle_load(
            &catalog_arc,
            &data_dir,
            csv.to_str().unwrap(),
            "t",
            &repl_state.iceberg_sink,
            &repl_state.load_registries(),
        )
        .await
        .expect("load should succeed");

        let result = handle_index_set(
            &catalog_arc,
            &repl_state.iceberg_sink,
            "t",
            "not json",
            &repl_state.indexer,
        )
        .await;
        assert!(result.is_err(), "should reject invalid JSON");

        let bad_config = r#"{"dimensions_split_order":["nope"],"metric_aggregations":[{"column":"population","functions":["SUM"]}]}"#;
        let result = handle_index_set(
            &catalog_arc,
            &repl_state.iceberg_sink,
            "t",
            bad_config,
            &repl_state.indexer,
        )
        .await;
        assert!(result.is_err(), "should reject invalid star-tree config");

        let cat = catalog_arc.read().unwrap();
        let table = cat.get_table("t").expect("table should exist");
        assert!(
            table.star_tree_config().is_none(),
            "star-tree config should not be set after failed command"
        );

        drop(cat);
        repl_state.indexer.shutdown().await;
    }

    #[tokio::test]
    async fn handle_index_set_rejects_missing_table() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");

        let catalog = Catalog::new(&data_dir);
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut repl_state = test_repl_state(&catalog_arc, &data_dir).await;

        let json_config = r#"{"dimensions_split_order":["x"],"metric_aggregations":[{"column":"y","functions":["SUM"]}]}"#;
        let result = handle_index_set(
            &catalog_arc,
            &repl_state.iceberg_sink,
            "nonexistent",
            json_config,
            &repl_state.indexer,
        )
        .await;
        assert!(result.is_err(), "should fail for nonexistent table");

        repl_state.indexer.shutdown().await;
    }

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

        let catalog = Catalog::new(&data_dir);
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut repl_state = test_repl_state(&catalog_arc, &data_dir).await;

        handle_load(
            &catalog_arc,
            &data_dir,
            csv_a.to_str().unwrap(),
            "cities",
            &repl_state.iceberg_sink,
            &repl_state.load_registries(),
        )
        .await
        .expect("load seg1");

        let json_config = r#"{"dimensions_split_order":["country","city"],"metric_aggregations":[{"column":"population","functions":["SUM","COUNT"]}]}"#;
        handle_index_set(
            &catalog_arc,
            &repl_state.iceberg_sink,
            "cities",
            json_config,
            &repl_state.indexer,
        )
        .await
        .expect("set star-tree config");

        repl_state.indexer.shutdown().await;
        repl_state.indexer = BackgroundIndexer::new(Arc::clone(&catalog_arc), data_dir.clone())
            .with_provider_registry(Arc::clone(&repl_state.table_provider_registry))
            .with_object_store_config(None);
        repl_state.indexer.start();

        handle_load(
            &catalog_arc,
            &data_dir,
            csv_b.to_str().unwrap(),
            "cities",
            &repl_state.iceberg_sink,
            &repl_state.load_registries(),
        )
        .await
        .expect("load seg2");

        repl_state.indexer.shutdown().await;
        repl_state.indexer = BackgroundIndexer::new(Arc::clone(&catalog_arc), data_dir.clone())
            .with_provider_registry(Arc::clone(&repl_state.table_provider_registry))
            .with_object_store_config(None);
        repl_state.indexer.start();

        {
            let cat = catalog_arc.read().unwrap();
            let table = cat.get_table("cities").expect("table");
            assert_eq!(table.segments().len(), 2, "should have 2 segments");
            for seg in table.segments() {
                let state = seg
                    .indexes
                    .star_tree
                    .as_ref()
                    .expect("each segment records its star-tree");
                let idx_path = data_dir
                    .join("tables")
                    .join("cities")
                    .join(&seg.id)
                    .join(&state.files[0]);
                assert!(
                    idx_path.exists(),
                    "segment {} should have its recorded star-tree",
                    seg.id
                );
            }
        }

        // Resolve through OlapSchema (production's capture point) so the
        // aggregation rewrite and its planning use this statement's one view.
        let ctx = create_star_tree_session(&catalog_arc, &data_dir);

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

    /// FLA-121: the HTTP listener binds and serves degraded *during* recovery.
    ///
    /// Drives the real `AppState` / `OlapSchema` / `start_http_server` path with
    /// two catalog-backed tables: a `ready_table` (seeded Ready) and a
    /// `recovering_table` (seeded `Recovering`, simulating an upsert table whose
    /// PK-index rebuild has not finished). Asserts:
    ///   - AC1/AC4: `/health` returns 200 immediately (before any recovery) and
    ///     reports the recovering table with overall status `degraded`.
    ///   - AC2: a query against the ready table returns 200 with correct rows
    ///     while the other table is still recovering.
    ///   - AC3: a query against the recovering table returns a clear error
    ///     (HTTP 4xx/5xx with a "recovering" message) — not connection-refused,
    ///     not a silently-wrong result.
    ///   - AC5: after flipping the recovering table to Ready, the same query
    ///     returns 200 with complete rows.
    #[tokio::test]
    async fn serves_degraded_during_recovery() {
        use crate::http_api;

        let tmp = tempfile::TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        // Load two real, queryable tables into the catalog.
        let catalog = Catalog::new(&data_dir);
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut repl_state = test_repl_state(&catalog_arc, &data_dir).await;

        let ready_csv = write_csv(&csv_dir, "ready.csv", "id,name\n1,alice\n2,bob\n3,carol\n");
        handle_load(
            &catalog_arc,
            &data_dir,
            ready_csv.to_str().unwrap(),
            "ready_table",
            &repl_state.iceberg_sink,
            &repl_state.load_registries(),
        )
        .await
        .expect("load ready_table");

        let recovering_csv = write_csv(&csv_dir, "recovering.csv", "id,name\n10,dave\n20,erin\n");
        handle_load(
            &catalog_arc,
            &data_dir,
            recovering_csv.to_str().unwrap(),
            "recovering_table",
            &repl_state.iceberg_sink,
            &repl_state.load_registries(),
        )
        .await
        .expect("load recovering_table");

        repl_state.indexer.shutdown().await;

        // Recovery registry seeded BEFORE the server binds: ready_table is Ready
        // (serve immediately), recovering_table is Recovering (gate it).
        let recovery = rust_olap::health::new_recovery_registry();
        rust_olap::health::mark(
            &recovery,
            "ready_table",
            rust_olap::health::RecoveryStatus::Ready,
        )
        .expect("mark ready");
        rust_olap::health::mark(
            &recovery,
            "recovering_table",
            rust_olap::health::RecoveryStatus::Recovering,
        )
        .expect("mark recovering");

        // Build the real OlapSchema (with the recovery gate) + SessionContext.
        let inverted_cache = Arc::new(rust_olap::index_cache::InvertedIndexCache::new(
            64 * 1024 * 1024,
        ));
        let bloom_cache = Arc::new(rust_olap::index_cache::BloomFilterCache::new(
            16 * 1024 * 1024,
        ));
        let olap_schema = OlapSchema::new(
            Arc::clone(&catalog_arc),
            Arc::clone(&inverted_cache),
            Arc::clone(&bloom_cache),
            None,
            Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        )
        .with_recovery_registry(Arc::clone(&recovery));

        let optimizer = StarTreeOptimizer::new(Arc::clone(&catalog_arc));
        let sink = planner_sink(&data_dir);
        let planner = SegmentQueryPlanner::new(
            Arc::clone(&catalog_arc),
            data_dir.clone(),
            Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(
                256 * 1024 * 1024,
            )),
            Some(Arc::clone(&inverted_cache)),
            Some(Arc::clone(&bloom_cache)),
            None,
            Arc::clone(&sink),
        );
        let query_planner = StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(planner)],
        };
        let ctx = rust_olap::session::build_session(rust_olap::session::SessionParts::new(
            optimizer,
            query_planner,
            sink,
        ))
        .expect("build FlareDB session");
        ctx.catalog("datafusion")
            .expect("default catalog")
            .register_schema("public", Arc::new(olap_schema))
            .expect("register schema");

        // Bind the server on an ephemeral port and serve — recovery is NOT
        // complete (recovering_table is still gated), proving the listener
        // serves during recovery (AC1).
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral port");
        let addr = listener.local_addr().expect("local addr");
        let state = http_api::AppState {
            ctx,
            catalog: Arc::clone(&catalog_arc),
            start_time: Instant::now(),
            ingestion_health: Arc::new(RwLock::new(HashMap::new())),
            task_health: Arc::new(RwLock::new(HashMap::new())),
            recovery: Arc::clone(&recovery),
            query_timeout: Duration::from_secs(30),
            metrics_handle: None,
        };
        let router = http_api::create_router(state);
        let server_handle = tokio::spawn(async move {
            axum::serve(listener, router).await.expect("server runs");
        });

        let client = reqwest::Client::new();
        wait_for_server_ready(&client, addr).await;

        // AC1/AC4: /health responds 200 immediately and reports the recovering
        // table with overall status "degraded".
        let health = client
            .get(format!("http://{addr}/health"))
            .send()
            .await
            .expect("health request should succeed");
        assert_eq!(health.status(), 200, "AC1: /health serves during recovery");
        let health_body: serde_json::Value = health.json().await.expect("parse health JSON");
        assert_eq!(
            health_body["status"], "degraded",
            "AC4: overall status degraded while a table recovers"
        );
        assert_eq!(
            health_body["recovery"]["recovering_table"], "recovering",
            "AC4: /health reports recovering_table as recovering"
        );

        // AC2: query the ready table — 200 with correct rows.
        let ready_resp = client
            .post(format!("http://{addr}/query/sql"))
            .json(&serde_json::json!({
                "sql": "SELECT COUNT(*) AS cnt FROM ready_table"
            }))
            .send()
            .await
            .expect("ready query request should succeed");
        assert_eq!(ready_resp.status(), 200, "AC2: ready table serves");
        let ready_json: serde_json::Value = ready_resp.json().await.expect("parse ready JSON");
        assert_eq!(
            ready_json["result_table"]["rows"][0][0],
            serde_json::json!(3),
            "AC2: ready_table returns its 3 rows"
        );

        // AC3: query the recovering table — clear error (not 200, not refused).
        let recovering_resp = client
            .post(format!("http://{addr}/query/sql"))
            .json(&serde_json::json!({
                "sql": "SELECT COUNT(*) AS cnt FROM recovering_table"
            }))
            .send()
            .await
            .expect("recovering query request should reach the server (not refused)");
        assert!(
            !recovering_resp.status().is_success(),
            "AC3: recovering table must NOT return a (silently-wrong) 200"
        );
        let recovering_status = recovering_resp.status();
        let recovering_body = recovering_resp.text().await.expect("read error body");
        assert!(
            recovering_status.is_client_error() || recovering_status.is_server_error(),
            "AC3: recovering table returns a 4xx/5xx, got {recovering_status}"
        );
        assert!(
            recovering_body.contains("recovering"),
            "AC3: error message should mention recovering, got: {recovering_body}"
        );

        // AC5: flip recovering_table to Ready (recovery completed) — same query
        // now returns 200 with complete results.
        rust_olap::health::mark(
            &recovery,
            "recovering_table",
            rust_olap::health::RecoveryStatus::Ready,
        )
        .expect("mark ready after recovery");
        let recovered_resp = client
            .post(format!("http://{addr}/query/sql"))
            .json(&serde_json::json!({
                "sql": "SELECT COUNT(*) AS cnt FROM recovering_table"
            }))
            .send()
            .await
            .expect("post-recovery query request should succeed");
        assert_eq!(
            recovered_resp.status(),
            200,
            "AC5: table serves after recovery"
        );
        let recovered_json: serde_json::Value =
            recovered_resp.json().await.expect("parse recovered JSON");
        assert_eq!(
            recovered_json["result_table"]["rows"][0][0],
            serde_json::json!(2),
            "AC5: recovering_table returns its 2 rows after recovery completes"
        );

        // /health should now report healthy (no table recovering).
        let health2 = client
            .get(format!("http://{addr}/health"))
            .send()
            .await
            .expect("second health request should succeed");
        let health2_body: serde_json::Value = health2.json().await.expect("parse health2 JSON");
        assert_eq!(
            health2_body["status"], "healthy",
            "AC5: status healthy once all tables recovered"
        );

        server_handle.abort();
    }

    #[tokio::test]
    async fn http_server_stays_alive_and_serves_queries() {
        use crate::http_api;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("should bind to ephemeral port");
        let addr = listener.local_addr().expect("should have local addr");
        let ctx = SessionContext::new();
        let tmp = tempfile::TempDir::new().expect("create temp dir");
        let catalog = Catalog::new(tmp.path());
        let state = http_api::AppState {
            ctx,
            catalog: Arc::new(RwLock::new(catalog)),
            start_time: Instant::now(),
            ingestion_health: Arc::new(RwLock::new(HashMap::new())),
            task_health: Arc::new(RwLock::new(HashMap::new())),
            recovery: rust_olap::health::new_recovery_registry(),
            query_timeout: Duration::from_secs(30),
            metrics_handle: None,
        };
        let router = http_api::create_router(state);
        let server_handle = tokio::spawn(async move {
            axum::serve(listener, router)
                .await
                .expect("server should run");
        });
        let client = reqwest::Client::new();
        wait_for_server_ready(&client, addr).await;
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
    fn startup_failure_health_and_failed_recovery_status_are_preserved() {
        let task_health = Arc::new(RwLock::new(HashMap::new()));
        record_startup_error(
            &task_health,
            "table-config-loader",
            &anyhow::anyhow!("source registration failed"),
        );
        assert_eq!(
            task_health.read().unwrap()["table-config-loader"].status,
            "error"
        );
        let dir = tempfile::tempdir().unwrap();
        let mut cat = Catalog::new(dir.path());
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new(
                "id",
                datafusion::arrow::datatypes::DataType::Int64,
                false,
            ),
        ]));
        cat.create_table("failed", schema).unwrap();
        let cat = Arc::new(RwLock::new(cat));
        let registry = rust_olap::health::new_recovery_registry();
        rust_olap::health::mark(
            &registry,
            "failed",
            rust_olap::health::RecoveryStatus::Failed,
        )
        .unwrap();
        seed_unstarted_tables(&registry, &cat).unwrap();
        assert_eq!(
            rust_olap::health::status_nonblocking(&registry, "failed"),
            Some(rust_olap::health::RecoveryStatus::Failed)
        );
    }

    #[tokio::test]
    async fn sync_index_config_from_file_syncs_star_tree_changes() {
        use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation};

        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");

        let catalog = Catalog::new(&data_dir);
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

        let sink = rust_olap::iceberg_sink::IcebergSink::open_writer_warehouse(
            &data_dir, None, "flaredb", None,
        )
        .await
        .expect("open sink");
        sink.create_table(
            &catalog_arc,
            "test_table",
            &schema,
            rust_olap::table_settings::TableSettings {
                star_tree: Some(old_stc.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("create table");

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
                range_index_columns: None,
                star_tree_config: Some(new_stc.clone()),
                sorted_column: None,
            }),
            upsert_config: None,
        };

        let updated = sync_index_config_from_file(&catalog_arc, &table_config, &sink)
            .await
            .expect("sync should succeed");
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
        let declared = sink
            .table_definition("test_table")
            .await
            .expect("definition")
            .1;
        assert_eq!(
            declared.star_tree.as_ref(),
            Some(&new_stc),
            "the new config is the one Iceberg holds"
        );
    }

    #[tokio::test]
    async fn recover_indexes_queues_rebuild_after_config_sync() {
        use rust_olap::indexer::IndexAction;
        use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation};

        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");

        let catalog = Catalog::new(&data_dir);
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

        let sink = rust_olap::iceberg_sink::IcebergSink::open_writer_warehouse(
            &data_dir, None, "flaredb", None,
        )
        .await
        .expect("open sink");
        sink.create_table(
            &catalog_arc,
            "test_table",
            &schema,
            rust_olap::table_settings::TableSettings {
                star_tree: Some(old_stc.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("create table");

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
                    parquet_location: seg_dir.join("data.parquet").to_string_lossy().into_owned(),
                    indexes: rust_olap::index_state::SegmentIndexes {
                        star_tree: Some(rust_olap::index_state::IndexState::built_now(
                            old_hash.clone(),
                            None,
                            1,
                            vec![rust_olap::index_state::SidecarKind::StarTree.file_name(None, 1)],
                        )),
                        ..Default::default()
                    },
                },
            )
            .expect("add segment");
        }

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
                range_index_columns: None,
                star_tree_config: Some(new_stc.clone()),
                sorted_column: None,
            }),
            upsert_config: None,
        };

        sync_index_config_from_file(&catalog_arc, &table_config, &sink)
            .await
            .expect("sync should succeed");

        let table_info = {
            let cat = catalog_arc.read().unwrap();
            let table = cat.get_table("test_table").unwrap();
            TableIndexInfo {
                name: "test_table".to_owned(),
                star_tree_config: table.star_tree_config().cloned(),
                inverted_columns: table.inverted_index_columns().map(<[String]>::to_vec),
                range_columns: table.range_index_columns().map(<[String]>::to_vec),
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

    /// Build a real Parquet segment on disk plus its `inverted.idx`, then build
    /// a `Catalog` whose segment carries the committed inverted index state,
    /// and return the catalog as a restart rebuilds it. This models the exact state
    /// at process restart: index files on local disk, state persisted in
    /// `indexes.json`.
    fn build_persisted_inverted_segment(
        data_dir: &Path,
        table: &str,
        seg_id: &str,
        columns: &[String],
    ) -> (Arc<RwLock<Catalog>>, String) {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::parquet::arrow::ArrowWriter;

        let schema = Arc::new(Schema::new(vec![
            Field::new("city", DataType::Utf8, false),
            Field::new("pop", DataType::Int64, false),
        ]));

        let seg_dir = data_dir.join("tables").join(table).join(seg_id);
        std::fs::create_dir_all(&seg_dir).expect("create segment dir");

        // Write a real, readable Parquet segment.
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["nyc", "sf", "nyc"])),
                Arc::new(Int64Array::from(vec![1_i64, 2, 3])),
            ],
        )
        .expect("create batch");
        let parquet_path = seg_dir.join("data.parquet");
        let file = std::fs::File::create(&parquet_path).expect("create parquet");
        let mut writer =
            ArrowWriter::try_new(file, Arc::clone(&schema), None).expect("create writer");
        writer.write(&batch).expect("write batch");
        writer.close().expect("close writer");

        // Build the REAL inverted index file the same way the indexer does.
        let inverted_filename = rust_olap::index_state::SidecarKind::Inverted.file_name(None, 1);
        rust_olap::inverted_index::build_and_write(
            &seg_dir,
            std::slice::from_ref(&batch),
            columns,
            &inverted_filename,
        )
        .expect("build inverted index");
        assert!(
            seg_dir.join(&inverted_filename).exists(),
            "the recorded inverted index must exist before save/reload"
        );

        let inverted_hash = rust_olap::catalog::compute_inverted_index_hash(columns);

        let segment_location = parquet_path.to_string_lossy().into_owned();
        let mut cat = Catalog::new(data_dir);
        cat.create_table_with_settings(
            table,
            &schema,
            rust_olap::table_settings::TableSettings {
                ..Default::default()
            },
        )
        .expect("create table");
        cat.apply_config(table, |s| s.inverted_columns = Some(columns.to_vec()))
            .expect("set inverted columns");
        cat.add_segment(
            table,
            rust_olap::catalog::SegmentMetadata {
                id: seg_id.to_owned(),
                row_count: 3,
                size_bytes: 1024,
                parquet_location: segment_location.clone(),
                indexes: Default::default(),
            },
        )
        .expect("add segment");
        // Commit the inverted-index state exactly as the background indexer does
        // after it finishes building: into the segment's `indexes.json`.
        cat.set_segment_index(
            table,
            seg_id,
            rust_olap::index_state::SidecarKind::Inverted,
            Some(rust_olap::index_state::IndexState::built_now(
                inverted_hash.clone(),
                None,
                1,
                vec![inverted_filename],
            )),
        )
        .expect("commit inverted index state");

        // Restart boundary: the segment list is rebuilt from Iceberg, the
        // configuration comes from Iceberg, and the only local state is the
        // segment's `indexes.json`.
        let record = rust_olap::index_state::IndexRecord::read(&seg_dir)
            .expect("read index record")
            .expect("the record is written beside the index file");
        let mut reloaded = Catalog::new(data_dir);
        reloaded
            .create_table_with_settings(
                table,
                &schema,
                rust_olap::table_settings::TableSettings::default(),
            )
            .expect("create table");
        reloaded
            .apply_config(table, |s| s.inverted_columns = Some(columns.to_vec()))
            .expect("install the configuration Iceberg holds");
        reloaded
            .add_segment(
                table,
                rust_olap::catalog::SegmentMetadata {
                    id: seg_id.to_owned(),
                    row_count: record.row_count,
                    size_bytes: 1024,
                    parquet_location: record.parquet_location,
                    indexes: record.indexes,
                },
            )
            .expect("add segment");
        (Arc::new(RwLock::new(reloaded)), inverted_hash)
    }

    fn table_index_info(catalog_arc: &Arc<RwLock<Catalog>>, table: &str) -> TableIndexInfo {
        let cat = catalog_arc.read().unwrap();
        let meta = cat.get_table(table).unwrap();
        TableIndexInfo {
            name: table.to_owned(),
            star_tree_config: meta.star_tree_config().cloned(),
            inverted_columns: meta.inverted_index_columns().map(<[String]>::to_vec),
            range_columns: meta.range_index_columns().map(<[String]>::to_vec),
            segments: meta.segments().to_vec(),
        }
    }

    /// FLA-122: after a restart, a segment whose inverted index file is present
    /// on disk AND whose `indexes.json` state survived the restart
    /// must NOT be queued for a rebuild.
    #[test]
    fn inverted_index_skips_rebuild_when_persisted_and_valid() {
        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");

        let columns = vec!["city".to_owned()];
        let (catalog_arc, inverted_hash) =
            build_persisted_inverted_segment(&data_dir, "events", "seg_001", &columns);

        // Sanity: the state actually round-tripped through indexes.json.
        {
            let cat = catalog_arc.read().unwrap();
            let seg = &cat.get_table("events").unwrap().segments()[0];
            assert_eq!(
                seg.indexes
                    .config_hash(rust_olap::index_state::SidecarKind::Inverted),
                Some(inverted_hash.as_str()),
                "the inverted index state must survive a restart"
            );
        }

        let table_info = table_index_info(&catalog_arc, "events");
        let table_dir = data_dir.join("tables").join("events");
        let jobs = collect_inverted_index_jobs(&table_info, &table_dir);
        assert_eq!(
            jobs.len(),
            0,
            "persisted+valid inverted index must NOT be rebuilt on restart, got {jobs:?}"
        );
    }

    /// AC3 guard: a genuinely missing inverted index file (hash present) must
    /// still be rebuilt.
    #[test]
    fn inverted_index_rebuilds_when_file_missing() {
        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");

        let columns = vec!["city".to_owned()];
        let (catalog_arc, _hash) =
            build_persisted_inverted_segment(&data_dir, "events", "seg_001", &columns);

        // Delete the recorded index file to simulate a lost/corrupt index.
        let seg_dir = data_dir.join("tables").join("events").join("seg_001");
        let recorded = rust_olap::index_state::IndexRecord::read(&seg_dir)
            .unwrap()
            .expect("the persisted segment records its index")
            .indexes
            .inverted
            .expect("inverted state");
        std::fs::remove_file(seg_dir.join(&recorded.files[0])).expect("remove inverted index");

        let table_info = table_index_info(&catalog_arc, "events");
        let table_dir = data_dir.join("tables").join("events");
        let jobs = collect_inverted_index_jobs(&table_info, &table_dir);
        assert_eq!(
            jobs.len(),
            1,
            "missing inverted index file MUST be rebuilt (AC3)"
        );
    }

    /// AC3 guard: a hash mismatch (config changed) must still rebuild even when
    /// the file is present.
    #[test]
    fn inverted_index_rebuilds_when_hash_mismatched() {
        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");

        let columns = vec!["city".to_owned()];
        let (catalog_arc, _hash) =
            build_persisted_inverted_segment(&data_dir, "events", "seg_001", &columns);

        // Change the configured columns so the live config hash no longer
        // matches the persisted segment hash.
        {
            let mut cat = catalog_arc.write().unwrap();
            cat.apply_config("events", |s| {
                s.inverted_columns = Some(vec!["city".to_owned(), "pop".to_owned()])
            })
            .expect("update inverted columns");
        }

        let table_info = table_index_info(&catalog_arc, "events");
        let table_dir = data_dir.join("tables").join("events");
        let jobs = collect_inverted_index_jobs(&table_info, &table_dir);
        assert_eq!(
            jobs.len(),
            1,
            "hash-mismatched inverted index MUST be rebuilt (AC3)"
        );
    }

    /// A bloom config applies to segments sealed after it is set. A table with an
    /// already-sealed segment that has no bloom filter gets no index job on
    /// restart: there is no in-place Parquet rewrite to queue.
    #[tokio::test]
    async fn bloom_config_on_sealed_segment_queues_no_index_job_after_restart() {
        use rust_olap::catalog::BloomFilterColumnConfig;

        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");

        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new(
                "city",
                datafusion::arrow::datatypes::DataType::Utf8,
                false,
            ),
        ]));
        let sealed = {
            let mut cat = Catalog::new(&data_dir);
            cat.create_table_with_settings(
                "events",
                &schema,
                rust_olap::table_settings::TableSettings {
                    ..Default::default()
                },
            )
            .expect("create table");
            cat.add_segment(
                "events",
                rust_olap::catalog::SegmentMetadata {
                    id: "seg_001".to_owned(),
                    row_count: 2,
                    size_bytes: 1024,
                    parquet_location: data_dir
                        .join("tables/events/seg_001/data.parquet")
                        .to_string_lossy()
                        .into_owned(),
                    indexes: Default::default(),
                },
            )
            .expect("add sealed segment");
            cat.apply_config("events", |s| {
                s.bloom_columns = Some(vec![BloomFilterColumnConfig {
                    column: "city".to_owned(),
                    fpp: 0.01,
                    ndv: None,
                }])
            })
            .expect("set bloom columns");
            cat
        };

        // Restart: the sealed segment list comes from Iceberg; run startup index
        // recovery over it.
        let reloaded = Arc::new(RwLock::new(sealed));
        let mut repl_state = test_repl_state(&reloaded, &data_dir).await;
        recover_indexes(&reloaded, &data_dir, &repl_state).expect("recover indexes");
        let status = repl_state.indexer.status();
        assert_eq!(status.total, 0, "no index job may be queued for bloom");
        assert_eq!(status.pending, 0);
        repl_state.indexer.shutdown().await;
    }

    /// The writer options a server is started with for an `s3://` Iceberg
    /// warehouse in the in-memory object store.
    fn s3_warehouse_cli(data_dir: &Path, bucket: &str, warehouse: Option<&str>) -> Cli {
        let mut args = vec![
            "rust-olap".to_owned(),
            "--data-dir".to_owned(),
            data_dir.display().to_string(),
        ];
        if let Some(warehouse) = warehouse {
            args.extend(["--iceberg-warehouse".to_owned(), warehouse.to_owned()]);
        }
        for (flag, value) in [
            (
                "--s3-endpoint",
                rust_olap::object_storage::IN_MEMORY_ENDPOINT,
            ),
            ("--s3-bucket", bucket),
            ("--s3-access-key-id", "test"),
            ("--s3-secret-access-key", "test"),
        ] {
            args.extend([flag.to_owned(), value.to_owned()]);
        }
        args.push("--s3-allow-http".to_owned());
        Cli::try_parse_from(args).expect("parse the writer options")
    }

    async fn sink_for(
        cli: &Cli,
        data_dir: &Path,
    ) -> Result<Arc<rust_olap::iceberg_sink::IcebergSink>> {
        let store = build_object_store_config(cli)?;
        build_iceberg_sink(cli, data_dir, store.as_deref()).await
    }

    fn events_batch() -> datafusion::arrow::record_batch::RecordBatch {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        datafusion::arrow::record_batch::RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .expect("events batch")
    }

    async fn keys(store: &Arc<dyn object_store::ObjectStore>) -> Vec<String> {
        use futures::StreamExt as _;
        store
            .list(None)
            .map(|meta| meta.expect("list object").location.to_string())
            .collect()
            .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_s3_warehouse_writer_seals_into_the_store_and_keeps_its_pointers_local() {
        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("data dir");
        let bucket = "fla227-cli-warehouse";
        let cli = s3_warehouse_cli(&data_dir, bucket, Some(&format!("s3://{bucket}/lake")));
        let sink = sink_for(&cli, &data_dir).await.expect("open the sink");

        sink.create_iceberg_table(
            "events",
            &events_batch().schema(),
            &rust_olap::table_settings::TableSettings::default(),
            "native-uuid",
        )
        .await
        .expect("create the table");
        let meta = {
            let watermark = rust_olap::iceberg_sink::OffsetWatermark::new("events", vec![(0, 5)]);
            rust_olap::ingestion::flush::seal_segment(
                &sink,
                rust_olap::ingestion::flush::SealInput {
                    batches: vec![events_batch()],
                    table_name: "events",
                    data_dir: &data_dir,
                    schema: events_batch().schema(),
                    indexes: rust_olap::ingestion::flush::SealIndexConfig::default(),
                    segment_id: rust_olap::ingestion::flush::streaming_segment_id("events", 0, 5),
                    watermark: &watermark,
                    native_uuid: None,
                    write_config: rust_olap::iceberg_sink::SegmentWriteConfig::default(),
                    memory_pool: &(Arc::new(
                        datafusion::execution::memory_pool::UnboundedMemoryPool::default(),
                    ) as Arc<dyn MemoryPool>),
                    key_columns: None,
                },
            )
            .await
            .expect("seal")
            .expect("rows were sealed")
            .metadata
        };

        // The data file and the table's metadata files are objects in the store.
        let store_config = build_object_store_config(&cli).unwrap().unwrap();
        let store = rust_olap::object_storage::build_object_store(&store_config).unwrap();
        let location = meta.parquet_location.clone();
        assert!(
            location.starts_with(&format!("s3://{bucket}/lake/")),
            "{location}"
        );
        let objects = keys(&store).await;
        let key = location.strip_prefix(&format!("s3://{bucket}/")).unwrap();
        assert!(objects.iter().any(|k| k == key), "data file in the store");
        assert!(
            objects.iter().any(|k| k.ends_with(".metadata.json")),
            "table metadata in the store: {objects:?}"
        );
        assert!(
            objects.iter().all(|k| k.starts_with("lake/")),
            "everything under the warehouse prefix: {objects:?}"
        );
        // The pointer and lock files are on local disk, not in the store.
        let catalog_dir = data_dir.join("iceberg_catalog");
        assert!(catalog_dir.is_dir());
        assert!(!objects.iter().any(|k| k.contains("iceberg_catalog")));
        assert!(!data_dir.join("warehouse").exists(), "no local warehouse");
        // The pointer and lock files exist in the local catalog directory.
        assert!(catalog_dir.join("LOCK").is_file());
        let pointers = std::fs::read_dir(catalog_dir.join("tables"))
            .expect("pointer directory")
            .count();
        assert_eq!(pointers, 1, "one pointer for the one table");

        // A query returns the rows: the sealed segment served from the store.
        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        {
            let mut cat = catalog.write().expect("catalog lock");
            cat.create_table("events", events_batch().schema())
                .expect("create table");
            cat.add_segment("events", meta.clone())
                .expect("add segment");
        }
        let olap_schema = OlapSchema::new(
            Arc::clone(&catalog),
            Arc::new(rust_olap::index_cache::InvertedIndexCache::new(0)),
            Arc::new(rust_olap::index_cache::BloomFilterCache::new(0)),
            None,
            Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        )
        .with_object_store_config(Some(Arc::clone(&store_config)));
        let mut parts = rust_olap::session::SessionParts::new(
            StarTreeOptimizer::new(Arc::clone(&catalog)),
            StarTreeQueryPlanner {
                extension_planners: vec![],
            },
            planner_sink(&data_dir),
        );
        parts.object_store = Some(Arc::clone(&store_config));
        let ctx = rust_olap::session::build_session(parts).expect("session");
        ctx.catalog("datafusion")
            .expect("default catalog")
            .register_schema("public", Arc::new(olap_schema))
            .expect("register schema");
        let rows = ctx
            .sql("SELECT COUNT(*), SUM(id) FROM events")
            .await
            .expect("plan")
            .collect()
            .await
            .expect("query the sealed segment");
        let value = |column: usize| {
            rows[0]
                .column(column)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64")
                .value(0)
        };
        assert_eq!((value(0), value(1)), (3, 6));

        // Reopening from the same data directory sees the same snapshot.
        let before = sink
            .capture_committed_snapshot("events")
            .await
            .unwrap()
            .expect("committed table")
            .snapshot_id;
        drop(sink);
        let reopened = sink_for(&cli, &data_dir).await.expect("reopen the sink");
        let after = reopened
            .capture_committed_snapshot("events")
            .await
            .unwrap()
            .expect("committed table after reopen");
        assert_eq!(after.snapshot_id, before);
        assert_eq!(after.data_files.len(), 1);
        assert_eq!(after.data_files[0].url, location);
    }

    #[tokio::test]
    async fn an_s3_warehouse_without_s3_options_is_a_startup_error() {
        let tmp = TempDir::new().expect("temp dir");
        let cli = Cli::try_parse_from([
            "rust-olap",
            "--data-dir",
            tmp.path().to_str().unwrap(),
            "--iceberg-warehouse",
            "s3://bucket/lake",
        ])
        .expect("parse");
        let error = sink_for(&cli, tmp.path())
            .await
            .expect_err("no S3 object store is configured");
        let message = format!("{error:#}");
        assert!(
            message.contains("no S3 object store is configured")
                && message.contains("--s3-endpoint"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn an_s3_warehouse_in_another_bucket_is_a_startup_error() {
        let tmp = TempDir::new().expect("temp dir");
        let cli = s3_warehouse_cli(tmp.path(), "configured", Some("s3://other/lake"));
        let error = sink_for(&cli, tmp.path())
            .await
            .expect_err("the warehouse is not in the configured bucket");
        assert!(format!("{error:#}").contains("not in the configured S3 bucket"));
    }

    #[tokio::test]
    async fn without_an_iceberg_option_the_warehouse_is_under_the_data_directory() {
        let tmp = TempDir::new().expect("temp dir");
        let cli = Cli::try_parse_from(["rust-olap", "--data-dir", tmp.path().to_str().unwrap()])
            .expect("parse");
        let _sink = sink_for(&cli, tmp.path()).await.expect("open the sink");
        assert!(tmp.path().join("warehouse").is_dir());
        assert!(tmp.path().join("iceberg_catalog").is_dir());
    }
}
