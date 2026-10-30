mod cli;
mod flight_sql;
mod http_api;
mod recovery;
mod repl;
mod table_config_loader;

use std::collections::HashMap;
use std::io::IsTerminal;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::Parser;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::*;
use rust_olap::catalog::Catalog;
use rust_olap::health::{HealthRegistry, TaskHealthRegistry};
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::schema_provider::OlapSchema;
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use rust_olap::topk_pushdown::TopKPushdown;

use cli::{
    Cli, parse_memory_size, resolve_column_cache_size, resolve_ingestion_memory,
    resolve_memory_limit,
};
use recovery::{recover_indexes, recover_ingestions};
use repl::{ReplState, repl_loop, spawn_task_monitor};
use table_config_loader::load_table_configs;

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
    let query_ms = cli
        .query_timeout_secs
        .checked_mul(1000)
        .context("query timeout overflow")?;
    let maximum_ms = cli
        .reader_lifetime_max_secs
        .checked_mul(1000)
        .context("reader lifetime overflow")?;
    let hold_ms = cli
        .reader_retirement_hold_secs
        .checked_mul(1000)
        .context("reader retirement hold overflow")?;
    let reader_policy = rust_olap::read_lifetime::ReaderPolicy::new(
        format!("reader-v1-{maximum_ms}-{hold_ms}"),
        maximum_ms,
        hold_ms,
    )?;
    reader_policy.validate_timeout(Duration::from_millis(query_ms))?;
    if cli.reader_safe_gc {
        rust_olap::read_lifetime::ReadLifetime::new(Duration::from_millis(query_ms))?.check()?;
    }
    let ingestion_profile = resolve_ingestion_memory(&cli)?;
    let memory_budgets = rust_olap::memory_budget::MemoryBudgets::new(&ingestion_profile);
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

    // Phase 5a: stateless cold READ replica. A self-contained, read-only server
    // path that hydrates its catalog from Iceberg (no local `catalog.json`), with
    // no ingestion/recovery/mutable tier. Returns early — none of the writer's
    // ingestion machinery below runs.
    if cli.read_replica {
        return run_read_replica(&cli, &data_dir, start_time, metrics_handle).await;
    }

    let mut catalog = Catalog::load(&data_dir).context("failed to load catalog")?;
    catalog.set_reader_policy(&reader_policy)?;
    catalog.save()?;
    let catalog_arc = Arc::new(RwLock::new(catalog));
    let health_registry: HealthRegistry = Arc::new(RwLock::new(HashMap::new()));
    let task_health: TaskHealthRegistry = Arc::new(RwLock::new(HashMap::new()));

    // Recovery registry (FLA-121): the HTTP listener binds BEFORE synchronous
    // recovery completes, so it can serve degraded during the recovery window.
    // Seed it from the catalog now: a table whose PK index must be rebuilt (has
    // an ingestion_config AND an upsert config) is gated `Recovering` until its
    // pipeline resumes; every other table (append-only, config-less) carries no
    // recovery-dependent state and is seeded `Ready` so it serves immediately.
    let recovery_registry = seed_recovery_registry(&catalog_arc)?;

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

    let memory_limit_bytes = resolve_memory_limit(cli.memory_limit.as_deref())?;
    let column_cache_bytes = resolve_column_cache_size(&cli.column_cache_size, memory_limit_bytes)?;
    let memory_pool = Arc::new(rust_olap::cache_memory_pool::SharedCacheMemoryPool::new(
        if memory_limit_bytes == 0 {
            usize::MAX
        } else {
            memory_limit_bytes
        },
    ));
    let column_cache = rust_olap::column_cache::DecodedColumnCache::with_memory_pool(
        column_cache_bytes,
        Arc::clone(&memory_pool),
        const { std::num::NonZeroUsize::new(16).unwrap() },
    );
    tracing::info!(
        column_cache_bytes,
        memory_limit_bytes,
        "Decoded columns share query memory"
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

    // Build the S3 config early so it can be shared with both the compaction
    // task and the SessionContext object-store registry below.
    let object_store_config = build_object_store_config(&cli)?;

    // Make the catalog-backed scan path (used by queries the optimizer does not
    // rewrite to SegmentQuery) S3-aware: segments carry their parquet_location
    // and store config so remote Parquet resolves correctly. Applied here since
    // `object_store_config` is built above.
    let olap_schema = olap_schema
        .with_object_store_config(object_store_config.clone())
        .with_recovery_registry(Arc::clone(&recovery_registry));

    let mut repl_state = ReplState::new(
        &catalog_arc,
        &data_dir,
        Arc::clone(&health_registry),
        Arc::clone(&task_health),
        Arc::clone(&parquet_metadata_cache),
        object_store_config.clone(),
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

    repl_state.ingestion_budget = memory_budgets.budget(rust_olap::memory_config::Group::Ingestion);

    if column_cache_bytes > 0 {
        repl_state.set_decoded_column_cache(Arc::clone(&column_cache));
    }

    // Single-copy step 4.4 (F2): share the validity-bitmap registry (populated by
    // recovery) with the native-scan provider so a bare `SELECT *` on an upsert
    // table excludes invalidated (dead) rows, not just predicated queries.
    let olap_schema = olap_schema.with_bitmap_registry(Arc::clone(&repl_state.bitmap_registry));

    // Phase 3: build the owned-table Iceberg sink if configured. When set, each
    // sealed segment is also committed as an Iceberg snapshot (best-effort, never
    // blocking the seal). Requires the S3 object store + a warehouse; fail loudly
    // if half-configured (no degraded mode).
    if let Some(uri) = cli.iceberg_sink_uri.clone() {
        let warehouse = cli.iceberg_sink_warehouse.clone().context(
            "--iceberg-sink-warehouse (FLAREDB_ICEBERG_SINK_WAREHOUSE) is required when \
             --iceberg-sink-uri is set",
        )?;
        let store = object_store_config.as_ref().context(
            "the Iceberg sink requires the S3 object store: set \
             --s3-endpoint/--s3-bucket and credentials",
        )?;
        let sink = rust_olap::iceberg_sink::IcebergSink::connect(&iceberg_sink_config(
            &uri,
            &warehouse,
            &cli.iceberg_sink_namespace,
            store,
        ))
        .await
        .context("failed to connect the owned Iceberg sink")?
        .with_reader_policy(reader_policy.clone())?;
        let sink = Arc::new(sink);
        tracing::info!(
            %uri,
            %warehouse,
            namespace = %cli.iceberg_sink_namespace,
            "Iceberg sink configured for owned-table seal commits"
        );

        // Phase 4: register the sink's catalog on the read-side registry under
        // the reserved owned name so the `IcebergSegmentSource` (and the
        // `CREATE STARTREE INDEX` DDL) can resolve owned tables for cold reads.
        repl_state
            .iceberg_startree_registry
            .register_catalog(
                rust_olap::iceberg_sink::OWNED_CATALOG_NAME,
                sink.catalog(),
                object_store_config.clone(),
            )
            .context("failed to register owned Iceberg catalog for reads")?;

        // Single-copy (M3): no reconciliation pass — a sealed segment's seal IS
        // its Iceberg commit (the ONE write), so a locally-sealed-but-uncommitted
        // segment can no longer exist (the dual-write crash window is gone).

        repl_state.iceberg_sink = Some(sink);
    }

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

    rust_olap::reader_retirement::install_writer_gate(
        &data_dir,
        reader_policy.clone(),
        cli.reader_safe_gc,
        Arc::new(rust_olap::reader_retirement::NativeRetirementAuthority {
            data_dir: data_dir.clone(),
            policy: reader_policy.clone(),
            native_remote: repl_state.iceberg_sink.is_none(),
            owned: repl_state.iceberg_sink.as_ref().map(|sink| {
                Arc::new(rust_olap::owned_retirement::OwnedRetirementAuthority {
                    sink: Arc::clone(sink),
                    policy: reader_policy.clone(),
                }) as Arc<dyn rust_olap::reader_retirement::RetirementAuthority>
            }),
        }),
    )?;

    rust_olap::storage_drop::recover_pending_drops(
        &data_dir,
        &catalog_arc,
        repl_state.iceberg_sink.as_ref(),
    )
    .await?;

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
        rust_olap::owned_recovery::register_owned_recovery_index_store(
            &data_dir,
            Arc::clone(s3_config),
            prefix,
        )?;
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
    )
    .with_column_cache(Arc::clone(&column_cache))
    .with_metadata_cache(Arc::clone(&parquet_metadata_cache))
    .with_mutable_segments(Arc::clone(&repl_state.mutable_segments_registry))
    .with_table_providers(Arc::clone(&repl_state.table_provider_registry))
    .with_bitmap_registry(Arc::clone(&repl_state.bitmap_registry))
    .with_iceberg_segment_source(Arc::clone(&iceberg_source));
    if let Some(ref s3_config) = object_store_config {
        segment_query_planner =
            segment_query_planner.with_object_store_config(std::sync::Arc::clone(s3_config));
    }
    // Phase 4: thread the owned Iceberg sink so the planner serves an owned
    // table's committed sealed data from its Iceberg star-tree (cold tier).
    if let Some(sink) = repl_state.iceberg_sink.as_ref() {
        segment_query_planner = segment_query_planner.with_iceberg_sink(Arc::clone(sink));
    }
    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(segment_query_planner)],
    };
    let mut query_config = rust_olap::default_session_config();
    if let Some(sink) = &repl_state.iceberg_sink {
        query_config = query_config.with_extension(Arc::clone(sink));
    }
    let config = query_config
        .with_extension(Arc::new(rust_olap::managed_query::QuerySettings {
            timeout: Duration::from_secs(cli.query_timeout_secs),
            managed_gc: cli.reader_safe_gc,
        }))
        .with_information_schema(true)
        .with_extension(Arc::clone(&column_cache));

    let runtime_builder = RuntimeEnvBuilder::new();
    let runtime_builder = if memory_limit_bytes > 0 {
        tracing::info!(
            memory_limit_mb = memory_limit_bytes / (1024 * 1024),
            "Shared query and decoded-column memory pool configured"
        );
        runtime_builder.with_memory_pool(memory_pool)
    } else {
        runtime_builder
    };
    let runtime_env = runtime_builder
        .build_arc()
        .context("failed to build DataFusion RuntimeEnv")?;
    let config = config.with_extension(
        rust_olap::iceberg_startree::cache_hooks::WorkerIcebergReadHooks::extension(
            Arc::clone(&parquet_metadata_cache),
            Arc::clone(&column_cache),
        ),
    );
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(runtime_env)
        .with_default_features()
        .with_optimizer_rule(Arc::new(optimizer))
        .with_physical_optimizer_rule(Arc::new(TopKPushdown))
        .with_query_planner(Arc::new(query_planner))
        .build();
    let ctx = SessionContext::new_with_state(state);

    ctx.register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());

    // Register S3/MinIO object store when --s3-endpoint and --s3-bucket are set.
    // All subsequent Parquet reads for S3-backed segments resolve through this store.
    if let Some(ref s3_config) = object_store_config {
        rust_olap::register_s3_object_store(&ctx, s3_config)
            .context("failed to register S3 object store")?;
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
    // Single-copy (M3): when the Iceberg sink is configured, every sealed segment
    // is a committed Iceberg data file. Retention and upsert compaction REMOVE or
    // REWRITE segments by deleting their S3 object, but iceberg-rust b4c73df has no
    // delete-commit API — so the Iceberg snapshot keeps referencing the deleted
    // data file, dangling into a 404 for every reader (the replica AND this
    // writer's committed-scan path). Disable both until the dep supports
    // delete-commits; correctness is unaffected (the validity bitmap keeps dead
    // upsert rows masked) — only space reclamation waits. See project memory
    // "retention/compaction segment-removal is dep-blocked".
    if repl_state.iceberg_sink.is_some() {
        tracing::warn!(
            "Iceberg sink configured (single-copy M3): retention + compaction are \
             DISABLED — segment removal/rewrite is dep-blocked on iceberg-rust \
             delete-commit support. Dead upsert rows stay masked by the validity \
             bitmap; space reclamation resumes when the dependency supports deletes."
        );
    } else {
        repl_state.retention_task.start();
        repl_state.compaction_task.start();
    }

    if let Some(h) = repl_state.indexer.take_handle() {
        spawn_task_monitor("indexer", h, &task_health);
    }
    if let Some(h) = repl_state.retention_task.take_handle() {
        spawn_task_monitor("retention", h, &task_health);
    }
    if let Some(h) = repl_state.compaction_task.take_handle() {
        spawn_task_monitor("compaction", h, &task_health);
    }

    {
        let mut monitor = rust_olap::ingestion::memory_pressure::MemoryPressureMonitor::new(
            ingestion_profile.envelope(),
        );
        repl_state.memory_pressure_flag = monitor.pressure_level();
        monitor.start();
        if let Some(h) = monitor.take_handle() {
            spawn_task_monitor("memory_pressure", h, &task_health);
        }
        repl_state.memory_pressure_monitor = Some(monitor);
    }

    // NOTE (FLA-121): recovery used to run synchronously HERE, before the HTTP
    // listener bound — so the whole DB was connection-refused for the entire
    // recovery window (the upsert PK-index rebuild streams every S3 segment,
    // which scales with data). The listener is now bound first (below) and
    // recovery runs afterwards: in the server/no-REPL branch it runs in a
    // background task (serve-during-recovery), in the REPL branch it stays
    // synchronous but after the listener spawns.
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
        if let Some(addr) = http_addr {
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

        // REPL branch asymmetry (FLA-121): the local REPL borrows `repl_state`
        // via `repl_loop`, so recovery cannot be moved into a task that owns it.
        // Recovery stays SYNCHRONOUS here — but the listener already spawned
        // above, so /health and the HTTP API are reachable during recovery.
        // Seed every table `Ready` so the local REPL itself is never gated; the
        // production serve-during-recovery target is the server branch below.
        mark_all_ready(&recovery_registry, &catalog_arc);
        if let Some(ref tables_dir) = cli.load_tables
            && let Err(e) = load_table_configs(tables_dir, &catalog_arc, cli.brokers.as_deref())
        {
            record_startup_error(&repl_state.task_health, "table-config-loader", &e);
        }
        if let Err(e) = recover_ingestions(&ctx, &data_dir, &catalog_arc, &mut repl_state) {
            record_startup_error(&repl_state.task_health, "ingestion-recovery", &e);
        }
        if let Err(e) = recover_indexes(&catalog_arc, &data_dir, &repl_state) {
            eprintln!("Index recovery error (continuing): {e:#}");
        }
        mark_all_ready(&recovery_registry, &catalog_arc);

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
        shutdown_repl_state(&mut repl_state).await;
    } else if http_addr.is_some() || flight_addr.is_some() {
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
                recovery: Arc::clone(&recovery_registry),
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

        // Serve-during-recovery (FLA-121): the listener is already bound above.
        // Run recovery in a background task that OWNS `repl_state` — this both
        // satisfies the `&mut ReplState` requirement and keeps `repl_state`
        // (and its spawned IngestionTasks) alive for the lifetime of the
        // process. The task marks each table `Ready` as its pipeline resumes
        // (`Failed` on a per-table error, without aborting the others), then
        // awaits Ctrl+C and performs the orderly shutdown.
        let recovery_ctx = ctx.clone();
        let recovery_catalog = Arc::clone(&catalog_arc);
        let recovery_data_dir = data_dir.clone();
        let recovery_reg = Arc::clone(&recovery_registry);
        let load_tables = cli.load_tables.clone();
        let brokers = cli.brokers.clone();
        let recovery_handle = tokio::spawn(async move {
            run_background_recovery(
                &recovery_ctx,
                &recovery_data_dir,
                &recovery_catalog,
                &mut repl_state,
                &recovery_reg,
                load_tables.as_deref(),
                brokers.as_deref(),
            );

            if let Err(e) = tokio::signal::ctrl_c().await {
                eprintln!("failed to listen for Ctrl+C: {e:#}");
            }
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

/// Build the S3/`MinIO` object-store config from the CLI, or `None` when S3 is
/// not configured. Validates credentials upfront: empty strings are accepted by
/// the S3 builder but deferred to the first I/O call with an opaque auth error,
/// so fail fast with a clear message instead. Shared by the writer path and the
/// read-replica path.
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

/// Build the canonical owned-table Iceberg sink config. Shared by the writer
/// (seal → commit) and the read replica (hydrate-from-Iceberg) so both connect
/// to the same catalog identically.
fn iceberg_sink_config(
    uri: &str,
    warehouse: &str,
    namespace: &str,
    store: &Arc<rust_olap::object_storage::ObjectStorageConfig>,
) -> rust_olap::iceberg_sink::IcebergSinkConfig {
    rust_olap::iceberg_sink::IcebergSinkConfig {
        catalog_name: "flaredb-owned".to_owned(),
        uri: uri.to_owned(),
        warehouse: warehouse.to_owned(),
        namespace: namespace.to_owned(),
        object_store: store.as_ref().clone(),
    }
}

/// Run as a stateless cold READ replica (Phase 5a).
///
/// A self-contained, read-only server: it hydrates its catalog purely from the
/// shared Iceberg catalog + the shared index store (NO local `catalog.json`),
/// serves owned tables' committed cold data via the Phase-4a owned-star-tree
/// path, and runs **no ingestion, recovery, or mutable tier**. This is the
/// "spin up a node, query terabytes in S3" differentiator.
///
/// Fails loudly (no degraded mode) if the prerequisites are missing: the shared
/// Iceberg catalog (`--iceberg-sink-uri`/`-warehouse`), the S3 object store, and
/// at least one server listener (`--http`/`--flight`). `--load-tables` is
/// rejected — a replica does not ingest.
async fn run_read_replica(
    cli: &Cli,
    data_dir: &std::path::Path,
    start_time: Instant,
    metrics_handle: Option<metrics_exporter_prometheus::PrometheusHandle>,
) -> Result<()> {
    let http_addr = replica_listener(cli.http.as_deref(), "HTTP")?;
    let flight_addr = replica_listener(cli.flight.as_deref(), "Flight SQL")?;
    anyhow::ensure!(
        http_addr.is_some() || flight_addr.is_some(),
        "--read-replica requires a server listener: set --http and/or --flight \
         (a replica has no REPL and does not ingest)"
    );
    anyhow::ensure!(
        cli.load_tables.is_none(),
        "--load-tables is incompatible with --read-replica: a replica does not ingest, \
         it learns tables from the shared Iceberg catalog"
    );

    // The replica reads everything from the shared Iceberg catalog + the S3 index
    // store; both are mandatory (fail loud — no local fallback).
    let store = build_object_store_config(cli)?.context(
        "--read-replica requires the S3 object store: set --s3-endpoint/--s3-bucket \
         and credentials",
    )?;
    let uri = cli.iceberg_sink_uri.as_deref().context(
        "--read-replica requires --iceberg-sink-uri (FLAREDB_ICEBERG_SINK_URI): \
         the shared Iceberg catalog to read from",
    )?;
    let warehouse = cli.iceberg_sink_warehouse.as_deref().context(
        "--read-replica requires --iceberg-sink-warehouse (FLAREDB_ICEBERG_SINK_WAREHOUSE)",
    )?;

    let sink = Arc::new(
        rust_olap::iceberg_sink::IcebergSink::connect(&iceberg_sink_config(
            uri,
            warehouse,
            &cli.iceberg_sink_namespace,
            &store,
        ))
        .await
        .context("read-replica: failed to connect the shared Iceberg catalog")?,
    );

    let replica_config = build_replica_config(cli)?;
    let mut engine =
        rust_olap::read_replica::build_engine(&sink, &store, data_dir, &replica_config)
            .await
            .context("read-replica: failed to build the query engine from Iceberg")?;
    engine.ctx = with_query_settings(&engine.ctx, cli);

    // A replica has no recovery/ingestion in flight; every hydrated table is
    // immediately servable (committed cold data via the owned star-tree).
    let recovery_registry = rust_olap::health::new_recovery_registry();
    mark_all_ready(&recovery_registry, &engine.catalog);
    let health_registry: HealthRegistry = Arc::new(RwLock::new(HashMap::new()));
    let task_health: TaskHealthRegistry = Arc::new(RwLock::new(HashMap::new()));

    let table_count = engine
        .catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?
        .list_tables()
        .len();
    tracing::info!(
        %uri,
        %warehouse,
        namespace = %cli.iceberg_sink_namespace,
        tables = table_count,
        "Read-replica engine hydrated from Iceberg (no local catalog.json)"
    );
    println!("FlareDB read-replica mode (stateless cold reads from Iceberg)");
    println!(
        "Hydrated {table_count} owned table(s) from Iceberg; index cache at {}",
        data_dir.display()
    );
    println!("Running in server mode (no REPL, no ingestion). Press Ctrl+C to stop.");

    let http = http_addr.map(|addr| {
        (
            addr,
            http_api::AppState {
                ctx: engine.ctx.clone(),
                catalog: Arc::clone(&engine.catalog),
                start_time,
                ingestion_health: Arc::clone(&health_registry),
                task_health: Arc::clone(&task_health),
                recovery: Arc::clone(&recovery_registry),
                query_timeout: Duration::from_secs(cli.query_timeout_secs),
                metrics_handle: metrics_handle.clone(),
            },
        )
    });
    let flight = flight_addr.map(|addr| (addr, engine.ctx.clone(), cli.flight_token.clone()));
    spawn_replica_servers(http, flight);

    tokio::signal::ctrl_c()
        .await
        .context("failed to listen for Ctrl+C")?;
    println!("Shutting down read replica...");
    Ok(())
}

fn replica_listener(address: Option<&str>, protocol: &str) -> Result<Option<SocketAddr>> {
    address
        .map(|address| {
            address
                .parse()
                .with_context(|| format!("invalid {protocol} listen address: {address}"))
        })
        .transpose()
}

fn with_query_settings(ctx: &SessionContext, cli: &Cli) -> SessionContext {
    let mut state = ctx.state();
    let config =
        state
            .config()
            .clone()
            .with_extension(Arc::new(rust_olap::managed_query::QuerySettings {
                timeout: Duration::from_secs(cli.query_timeout_secs),
                managed_gc: cli.reader_safe_gc,
            }));
    *state.config_mut() = config;
    SessionContext::new_with_state(state)
}

/// Build the read-replica cache/memory tuning config from the CLI. The shared
/// index-store prefix mirrors the writer's (`FLAREDB_ICEBERG_INDEX_PREFIX`,
/// same default) so the replica can rediscover committed star-tree artifacts.
fn build_replica_config(cli: &Cli) -> Result<rust_olap::read_replica::ReadReplicaConfig> {
    let index_prefix = std::env::var("FLAREDB_ICEBERG_INDEX_PREFIX")
        .unwrap_or_else(|_| "flaredb-iceberg-startree".to_owned());
    let memory_limit_bytes = resolve_memory_limit(cli.memory_limit.as_deref())?;
    Ok(rust_olap::read_replica::ReadReplicaConfig {
        index_cache_bytes: parse_memory_size(&cli.index_cache_size).with_context(|| {
            format!(
                "invalid --index-cache-size value: '{}'",
                cli.index_cache_size
            )
        })?,
        inverted_cache_bytes: parse_memory_size(&cli.inverted_index_cache_size).with_context(
            || {
                format!(
                    "invalid --inverted-index-cache-size value: '{}'",
                    cli.inverted_index_cache_size
                )
            },
        )?,
        bloom_cache_bytes: parse_memory_size(&cli.bloom_filter_cache_size).with_context(|| {
            format!(
                "invalid --bloom-filter-cache-size value: '{}'",
                cli.bloom_filter_cache_size
            )
        })?,
        column_cache_bytes: resolve_column_cache_size(&cli.column_cache_size, memory_limit_bytes)?,
        range_cache_bytes: 256 * 1024 * 1024,
        memory_limit_bytes,
        index_prefix,
    })
}

/// Spawn the read replica's HTTP and/or Flight SQL servers as background tasks.
/// Each is started only when its listen address is present.
fn spawn_replica_servers(
    http: Option<(SocketAddr, http_api::AppState)>,
    flight: Option<(SocketAddr, SessionContext, Option<String>)>,
) {
    if let Some((addr, http_state)) = http {
        tokio::spawn(async move {
            if let Err(e) = http_api::start_http_server(addr, http_state).await {
                eprintln!("HTTP server error: {e:#}");
            }
        });
    }
    if let Some((addr, flight_ctx, flight_token)) = flight {
        tokio::spawn(async move {
            if let Err(e) =
                flight_sql::start_flight_sql_server(addr, flight_ctx, flight_token).await
            {
                eprintln!("Flight SQL server error: {e:#}");
            }
        });
    }
}

/// Seed the recovery registry from the catalog (FLA-121).
///
/// A table whose PK index must be rebuilt on restart (has an `ingestion_config`
/// AND an upsert config) is gated `Recovering`; every other table is seeded
/// `Ready` so it serves immediately.
fn seed_recovery_registry(
    catalog: &Arc<RwLock<Catalog>>,
) -> Result<rust_olap::health::RecoveryRegistry> {
    let registry = rust_olap::health::new_recovery_registry();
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
                    table.ingestion_config().is_some() && table.upsert_config().is_some();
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
        rust_olap::health::mark(&registry, &name, status)
            .context("failed to seed recovery registry")?;
    }
    Ok(registry)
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
                let status = if table.ingestion_config().is_some() {
                    rust_olap::health::RecoveryStatus::Failed
                } else {
                    rust_olap::health::RecoveryStatus::Ready
                };
                Ok((name.to_owned(), status))
            })
            .collect::<Result<Vec<_>>>()?
    };
    {
        let mut statuses = registry
            .write()
            .map_err(|error| anyhow::anyhow!("recovery statuses poisoned: {error}"))?;
        for (name, status) in pending {
            // Preserve explicit successful and failed source-start statuses.
            statuses.entry(name).or_insert(status);
        }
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
    load_tables: Option<&std::path::Path>,
    brokers: Option<&str>,
) {
    // All new and persisted sources must be known before sizing/finalizing intake.
    if let Some(tables_dir) = load_tables
        && let Err(e) = load_table_configs(tables_dir, catalog, brokers)
    {
        record_startup_error(&repl_state.task_health, "table-config-loader", &e);
    }
    if let Err(e) =
        recovery::recover_ingestions_tracked(ctx, data_dir, catalog, repl_state, recovery_registry)
    {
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
        for task in &ingestion.tasks {
            task.request_shutdown();
        }
    }
    for (table_name, mut ingestion) in repl_state.active_ingestions.drain() {
        for (i, task) in ingestion.tasks.iter_mut().enumerate() {
            if let Err(e) = task.shutdown().await {
                eprintln!(
                    "Warning: failed to flush ingestion for {table_name} partition {i}: {e:#}"
                );
            }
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
    repl_state.retention_task.shutdown().await;
    repl_state.compaction_task.shutdown().await;
    if let Some(ref monitor) = repl_state.memory_pressure_monitor {
        monitor.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::{record_startup_error, seed_unstarted_tables};
    use std::collections::HashMap;
    use std::path::Path;
    use std::sync::{Arc, RwLock};
    use std::time::{Duration, Instant};

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::execution::SessionStateBuilder;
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
        TableIndexInfo, collect_bloom_filter_jobs, collect_inverted_index_jobs,
        collect_star_tree_jobs,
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

    fn test_repl_state(catalog: &Arc<RwLock<Catalog>>, data_dir: &Path) -> ReplState {
        let data_dir_buf = data_dir.to_path_buf();
        let mut state = ReplState::new(
            catalog,
            &data_dir_buf,
            Arc::new(RwLock::new(HashMap::new())),
            Arc::new(RwLock::new(HashMap::new())),
            Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
            None, // no S3 config in tests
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
            &repl_state.indexer,
            None,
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
            &repl_state.indexer,
            None,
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
        let segment_query_planner = SegmentQueryPlanner::new(
            Arc::clone(catalog),
            data_dir.to_path_buf(),
            index_cache,
            Some(inverted_cache),
            Some(bloom_cache),
            None,
        );
        let query_planner = StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(segment_query_planner)],
        };
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_optimizer_rule(Arc::new(optimizer))
            .with_physical_optimizer_rule(Arc::new(rust_olap::topk_pushdown::TopKPushdown))
            .with_query_planner(Arc::new(query_planner))
            .build();
        let ctx = SessionContext::new_with_state(state);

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

        let catalog = Catalog::load(&data_dir).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut repl_state = test_repl_state(&catalog_arc, &data_dir);

        handle_load(
            &catalog_arc,
            &data_dir,
            csv_a.to_str().unwrap(),
            "cities",
            &repl_state.indexer,
            None,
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
                !seg_dir.join("startree.idx").exists(),
                "startree.idx should not exist before config is set"
            );
        }

        let json_config = r#"{"dimensions_split_order":["country","city"],"metric_aggregations":[{"column":"population","functions":["SUM"]},{"column":"*","functions":["COUNT"]}],"max_leaf_records":1}"#;
        handle_index_set(&catalog_arc, "cities", json_config, &repl_state.indexer)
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
            assert!(
                seg_dir.join("startree.idx").exists(),
                "startree.idx should exist after config is set"
            );
        }

        {
            let reloaded = Catalog::load(&data_dir).expect("reload catalog");
            let table = reloaded.get_table("cities").expect("table should exist");
            assert!(
                table.star_tree_config().is_some(),
                "star-tree config should survive catalog round-trip"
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
            &repl_state.indexer,
            None,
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
                assert!(
                    seg_dir.join("startree.idx").exists(),
                    "segment {} should have startree.idx",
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

        let catalog = Catalog::load(&data_dir).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut repl_state = test_repl_state(&catalog_arc, &data_dir);
        handle_load(
            &catalog_arc,
            &data_dir,
            csv.to_str().unwrap(),
            "t",
            &repl_state.indexer,
            None,
        )
        .await
        .expect("load should succeed");

        let result = handle_index_set(&catalog_arc, "t", "not json", &repl_state.indexer);
        assert!(result.is_err(), "should reject invalid JSON");

        let bad_config = r#"{"dimensions_split_order":["nope"],"metric_aggregations":[{"column":"population","functions":["SUM"]}]}"#;
        let result = handle_index_set(&catalog_arc, "t", bad_config, &repl_state.indexer);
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

        let catalog = Catalog::load(&data_dir).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut repl_state = test_repl_state(&catalog_arc, &data_dir);

        let json_config = r#"{"dimensions_split_order":["x"],"metric_aggregations":[{"column":"y","functions":["SUM"]}]}"#;
        let result = handle_index_set(
            &catalog_arc,
            "nonexistent",
            json_config,
            &repl_state.indexer,
        );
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

        let catalog = Catalog::load(&data_dir).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut repl_state = test_repl_state(&catalog_arc, &data_dir);

        handle_load(
            &catalog_arc,
            &data_dir,
            csv_a.to_str().unwrap(),
            "cities",
            &repl_state.indexer,
            None,
        )
        .await
        .expect("load seg1");

        let json_config = r#"{"dimensions_split_order":["country","city"],"metric_aggregations":[{"column":"population","functions":["SUM","COUNT"]}]}"#;
        handle_index_set(&catalog_arc, "cities", json_config, &repl_state.indexer)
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
            &repl_state.indexer,
            None,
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
            None,
        );
        let query_planner = StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(segment_query_planner)],
        };
        let state = datafusion::execution::SessionStateBuilder::new()
            .with_default_features()
            .with_optimizer_rule(Arc::new(optimizer))
            .with_physical_optimizer_rule(Arc::new(rust_olap::topk_pushdown::TopKPushdown))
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

        let table = rust_olap::table_provider::SegmentTable::new(
            schema,
            segments,
            Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        );
        ctx.register_table("cities", Arc::new(table))
            .expect("register");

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
        let catalog = Catalog::load(&data_dir).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut repl_state = test_repl_state(&catalog_arc, &data_dir);

        let ready_csv = write_csv(&csv_dir, "ready.csv", "id,name\n1,alice\n2,bob\n3,carol\n");
        handle_load(
            &catalog_arc,
            &data_dir,
            ready_csv.to_str().unwrap(),
            "ready_table",
            &repl_state.indexer,
            None,
        )
        .await
        .expect("load ready_table");

        let recovering_csv = write_csv(&csv_dir, "recovering.csv", "id,name\n10,dave\n20,erin\n");
        handle_load(
            &catalog_arc,
            &data_dir,
            recovering_csv.to_str().unwrap(),
            "recovering_table",
            &repl_state.indexer,
            None,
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
            inverted_cache,
            bloom_cache,
            None,
            Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        )
        .with_recovery_registry(Arc::clone(&recovery));

        let session_state = SessionStateBuilder::new()
            .with_config(rust_olap::default_session_config().with_information_schema(true))
            .with_default_features()
            .build();
        let ctx = SessionContext::new_with_state(session_state);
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
        let catalog = Catalog::load(tmp.path()).expect("load empty catalog");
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
        let mut cat = Catalog::load(dir.path()).unwrap();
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
                range_index_columns: None,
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
        use rust_olap::indexer::IndexAction;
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
                    range_index_hash: None,
                    parquet_location: None,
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
            retention_config: None,
        };

        sync_index_config_from_file(&catalog_arc, &table_config).expect("sync should succeed");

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

    /// Build a real Parquet segment on disk plus its `inverted.idx`, then build
    /// a `Catalog` whose segment carries the committed `inverted_index_hash`,
    /// save it, and return the *reloaded* catalog. This models the exact state
    /// at process restart: index files on local disk, hash persisted in
    /// `catalog.json`.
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

        // Write a real, readable Parquet so validate_segments keeps the segment.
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
        rust_olap::inverted_index::build_and_write(&seg_dir, std::slice::from_ref(&batch), columns)
            .expect("build inverted index");
        assert!(
            seg_dir
                .join(rust_olap::inverted_index::INVERTED_INDEX_FILENAME)
                .exists(),
            "inverted.idx must exist before save/reload"
        );

        let inverted_hash = rust_olap::catalog::compute_inverted_index_hash(columns);

        let mut cat = Catalog::load(data_dir).expect("load empty catalog");
        cat.create_table_with_config(table, schema, None, None)
            .expect("create table");
        cat.set_inverted_index_columns(table, columns.to_vec())
            .expect("set inverted columns");
        cat.add_segment(
            table,
            rust_olap::catalog::SegmentMetadata {
                id: seg_id.to_owned(),
                row_count: 3,
                size_bytes: 1024,
                created_at: chrono::Utc::now(),
                index_config_hash: None,
                index_size_bytes: None,
                indexed_at: None,
                invalid_row_count: None,
                inverted_index_hash: None,
                bloom_filter_hash: None,
                range_index_hash: None,
                parquet_location: None,
            },
        )
        .expect("add segment");
        // Commit the inverted-index hash exactly as the background indexer does
        // after it finishes building (indexer.rs update_segment_inverted_index +
        // save).
        cat.update_segment_inverted_index(table, seg_id, &inverted_hash)
            .expect("commit inverted hash");
        cat.save().expect("save catalog");

        // Reload from disk — this is the restart boundary.
        let reloaded = Catalog::load(data_dir).expect("reload catalog");
        (Arc::new(RwLock::new(reloaded)), inverted_hash)
    }

    fn table_index_info(catalog_arc: &Arc<RwLock<Catalog>>, table: &str) -> TableIndexInfo {
        let cat = catalog_arc.read().unwrap();
        let meta = cat.get_table(table).unwrap();
        TableIndexInfo {
            name: table.to_owned(),
            star_tree_config: meta.star_tree_config().cloned(),
            inverted_columns: meta.inverted_index_columns().map(<[String]>::to_vec),
            bloom_configs: meta
                .bloom_filter_columns()
                .map(<[rust_olap::catalog::BloomFilterColumnConfig]>::to_vec),
            segments: meta.segments().to_vec(),
        }
    }

    /// FLA-122: after a restart, a segment whose inverted index file is present
    /// on disk AND whose `inverted_index_hash` survived a catalog save+reload
    /// must NOT be queued for a rebuild.
    #[test]
    fn inverted_index_skips_rebuild_when_persisted_and_valid() {
        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");

        let columns = vec!["city".to_owned()];
        let (catalog_arc, inverted_hash) =
            build_persisted_inverted_segment(&data_dir, "events", "seg_001", &columns);

        // Sanity: the hash actually round-tripped through catalog.json.
        {
            let cat = catalog_arc.read().unwrap();
            let seg = &cat.get_table("events").unwrap().segments()[0];
            assert_eq!(
                seg.inverted_index_hash.as_deref(),
                Some(inverted_hash.as_str()),
                "inverted_index_hash must survive save+reload"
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

        // Delete the index file to simulate a lost/corrupt index.
        let idx_path = data_dir
            .join("tables")
            .join("events")
            .join("seg_001")
            .join(rust_olap::inverted_index::INVERTED_INDEX_FILENAME);
        std::fs::remove_file(&idx_path).expect("remove inverted index");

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
            cat.set_inverted_index_columns("events", vec!["city".to_owned(), "pop".to_owned()])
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

    /// FLA-122 bloom path: a segment whose bloom filter hash survived a
    /// save+reload (and whose Parquet carries the bloom filters) must NOT be
    /// rebuilt on every restart.
    #[test]
    fn bloom_filter_skips_rebuild_when_persisted_and_valid() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::parquet::arrow::ArrowWriter;
        use rust_olap::catalog::BloomFilterColumnConfig;

        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");

        let schema = Arc::new(Schema::new(vec![
            Field::new("city", DataType::Utf8, false),
            Field::new("pop", DataType::Int64, false),
        ]));
        let seg_dir = data_dir.join("tables").join("events").join("seg_001");
        std::fs::create_dir_all(&seg_dir).expect("create segment dir");
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["nyc", "sf"])),
                Arc::new(Int64Array::from(vec![1_i64, 2])),
            ],
        )
        .expect("create batch");
        let file = std::fs::File::create(seg_dir.join("data.parquet")).expect("create parquet");
        let mut writer =
            ArrowWriter::try_new(file, Arc::clone(&schema), None).expect("create writer");
        writer.write(&batch).expect("write batch");
        writer.close().expect("close writer");

        let bloom_configs = vec![BloomFilterColumnConfig {
            column: "city".to_owned(),
            fpp: 0.01,
            ndv: None,
        }];
        let bloom_hash = rust_olap::catalog::compute_bloom_filter_hash(&bloom_configs);

        let mut cat = Catalog::load(&data_dir).expect("load catalog");
        cat.create_table_with_config("events", schema, None, None)
            .expect("create table");
        cat.set_bloom_filter_columns("events", bloom_configs.clone())
            .expect("set bloom columns");
        cat.add_segment(
            "events",
            rust_olap::catalog::SegmentMetadata {
                id: "seg_001".to_owned(),
                row_count: 2,
                size_bytes: 1024,
                created_at: chrono::Utc::now(),
                index_config_hash: None,
                index_size_bytes: None,
                indexed_at: None,
                invalid_row_count: None,
                inverted_index_hash: None,
                bloom_filter_hash: None,
                range_index_hash: None,
                parquet_location: None,
            },
        )
        .expect("add segment");
        cat.update_segment_bloom_filter("events", "seg_001", &bloom_hash)
            .expect("commit bloom hash");
        cat.save().expect("save catalog");

        let reloaded = Catalog::load(&data_dir).expect("reload catalog");
        let catalog_arc = Arc::new(RwLock::new(reloaded));

        let table_info = table_index_info(&catalog_arc, "events");
        let table_dir = data_dir.join("tables").join("events");
        let jobs = collect_bloom_filter_jobs(&table_info, &table_dir);
        assert_eq!(
            jobs.len(),
            0,
            "persisted+valid bloom filter must NOT be rebuilt on restart, got {jobs:?}"
        );
    }
}
