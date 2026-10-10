pub mod commands;

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::Instant;

use anyhow::Result;
use datafusion::prelude::SessionContext;
use rustyline::DefaultEditor;

use rust_olap::catalog::Catalog;
use rust_olap::compaction::BackgroundCompactionTask;
use rust_olap::health::{BackgroundTaskHealth, HealthRegistry, TaskHealthRegistry};
use rust_olap::indexer::BackgroundIndexer;
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::ingestion::task::IngestionTask;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::retention::BackgroundRetentionTask;

use crate::table_config_loader::apply_table_config;
use commands::bloom::handle_bloom;
use commands::index::handle_index;
use commands::ingestion::{handle_flush, handle_ingest, handle_status, handle_stop};
use commands::inverted::handle_inverted;
use commands::load::handle_load;
use commands::retention::handle_retention;
use commands::table::{handle_create, handle_drop, handle_schema, handle_tables};
use commands::transform::handle_transform;

/// Tracks the state of an active streaming ingestion pipeline.
///
/// With multi-partition support, a single table may have one task per Kafka
/// partition. All partition tasks share the same `mutable_segments` vec (one
/// entry per partition) so query-time reads see all in-flight data.
pub struct ActiveIngestion {
    pub tasks: Vec<IngestionTask>,
    pub mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>>,
    pub topic: String,
    pub partition_count: i32,
}

/// The process-wide index LRU caches threaded into [`ReplState`] so the live
/// `MutableTableProvider` native-scan path shares the same cache instances as
/// `OlapSchema` and the `SegmentQuery` path (FLA-113).
///
/// Bundled into one struct so [`ReplState::new`] stays under the argument-count
/// limit and callers pass the caches as a single named group.
pub struct IndexCaches {
    /// Star-tree LRU cache. The `MutableTableProvider` native-scan path uses a
    /// zero-budget instance (the star-tree optimizer owns the non-zero budget on
    /// the `SegmentQueryPlanner` path), mirroring `OlapSchema::table`. The
    /// zero-budget intent lives at the single construction point in `main.rs`.
    pub star_tree: Arc<rust_olap::index_cache::StarTreeIndexCache>,
    pub inverted: Arc<rust_olap::index_cache::InvertedIndexCache>,
    pub bloom: Arc<rust_olap::index_cache::BloomFilterCache>,
    /// Optional because the range index is optional / being phased in — match
    /// `OlapSchema`, where `range_cache` is `Option` for the same reason.
    pub range: Option<Arc<rust_olap::index_cache::RangeIndexCache>>,
}

/// Mutable REPL state shared across command handlers.
pub struct ReplState {
    pub memory_admission_guard:
        Option<Arc<rust_olap::ingestion::memory_pressure::ObservedMemoryGuard>>,
    pub worker_memory_pool: Option<Arc<rust_olap::cache_memory_pool::SharedCacheMemoryPool>>,
    pub seal_limiter: Arc<rust_olap::ingestion::seal_resources::SealLimiter>,
    pub active_ingestions: HashMap<String, ActiveIngestion>,
    pub indexer: BackgroundIndexer,
    pub retention_task: BackgroundRetentionTask,
    pub compaction_task: BackgroundCompactionTask,
    pub mutable_segments_registry: rust_olap::query_exec::MutableSegmentsRegistry,
    pub health_registry: HealthRegistry,
    /// Keeps the `Arc` alive so task monitors and `AppState` share the same
    /// registry. Not read directly from `ReplState`.
    #[expect(
        dead_code,
        reason = "ownership anchor for Arc shared with AppState and task monitors"
    )]
    pub task_health: TaskHealthRegistry,
    /// Optional memory pressure monitor (only active when `--memory-limit` is
    /// set). Kept alive so the background polling task continues running and
    /// `shutdown()` can be called on cleanup. Not read directly — the shared
    /// `memory_pressure_flag` is what ingestion tasks poll.
    pub memory_pressure_monitor:
        Option<rust_olap::ingestion::memory_pressure::MemoryPressureMonitor>,
    /// Shared pressure level set by the memory pressure monitor. Ingestion
    /// tasks poll this to decide whether to throttle or trigger emergency
    /// flushes.
    pub memory_pressure_flag: Arc<std::sync::atomic::AtomicU8>,
    /// Shared PK index registry for upsert tables. Ingestion tasks register
    /// their `PartitionUpsertManager` here; the PK optimizer reads from it.
    pub pk_index_registry: rust_olap::upsert::PkIndexRegistry,
    /// Shared in-memory bitmap registry for upsert tables. Stores validity
    /// bitmaps so upsert invalidations use in-memory bit flips instead of
    /// per-row disk I/O.
    pub bitmap_registry: rust_olap::bitmap_registry::BitmapRegistry,
    /// Shared registry of live table providers. Ingestion registers each
    /// table's `MutableTableProvider` here so background tasks (compaction)
    /// can refresh the immutable segment snapshot after deleting segments.
    pub table_provider_registry:
        rust_olap::ingestion::mutable_table_provider::TableProviderRegistry,
    /// Process-wide LRU cache for Parquet footer metadata. Shared with
    /// background retention/compaction tasks so file replacements and
    /// deletions can invalidate stale entries.
    pub parquet_metadata_cache: Arc<ParquetMetadataCache>,
    /// Shared storage cache, invalidated by retention, compaction, and DROP.
    pub decoded_column_cache: Option<Arc<rust_olap::column_cache::DecodedColumnCache>>,
    /// Zero-budget star-tree LRU cache shared with the live
    /// `MutableTableProvider` native-scan path so all four index caches are
    /// threaded from the single construction point in `main.rs` (FLA-113). The
    /// non-zero star-tree budget lives exclusively on the `SegmentQueryPlanner`
    /// path; this path uses zero budget, mirroring `OlapSchema::table`.
    pub star_tree_cache: Arc<rust_olap::index_cache::StarTreeIndexCache>,
    /// Process-wide LRU cache for inverted indexes. The same `Arc` is shared
    /// with `OlapSchema` and the `SegmentQuery` path so the live
    /// `MutableTableProvider` native-scan path reuses one cache instance
    /// (FLA-113).
    pub inverted_cache: Arc<rust_olap::index_cache::InvertedIndexCache>,
    /// Process-wide LRU cache for bloom filters (see `inverted_cache`).
    pub bloom_cache: Arc<rust_olap::index_cache::BloomFilterCache>,
    /// Process-wide LRU cache for range indexes (see `inverted_cache`).
    pub range_cache: Option<Arc<rust_olap::index_cache::RangeIndexCache>>,
    /// S3 object storage configuration. When set, newly flushed segments from
    /// Kafka ingestion are uploaded to S3 so the catalog remains in a
    /// consistent all-local or all-remote state.
    pub object_store_config: Option<std::sync::Arc<rust_olap::object_storage::ObjectStorageConfig>>,
    /// Shared foreign-Iceberg star-tree registry (Phase 2a). Threaded into the
    /// `StarTreeOptimizer` (SEAM 1), the `IcebergSegmentSource` (SEAM 2), the
    /// `ATTACH ICEBERG CATALOG` handler (catalog registration), and the
    /// `CREATE/DROP STARTREE INDEX` DDL handler from this single construction
    /// point so they all see the same state.
    pub iceberg_startree_registry: Arc<rust_olap::iceberg_startree::IcebergStarTreeRegistry>,
    /// Optional owned-table Iceberg sink (Phase 3). When `Some`, sealed segments
    /// are committed as Iceberg snapshots (best-effort, never blocking the seal).
    /// `None` (the default) preserves the pre-Phase-3 local-only seal behavior.
    /// Built from startup config in `main.rs` and set after construction.
    pub iceberg_sink: Option<Arc<rust_olap::iceberg_sink::IcebergSink>>,
}

impl ReplState {
    pub(crate) fn set_decoded_column_cache(
        &mut self,
        cache: Arc<rust_olap::column_cache::DecodedColumnCache>,
    ) {
        self.retention_task
            .set_decoded_column_cache(Arc::clone(&cache));
        self.compaction_task
            .set_decoded_column_cache(Arc::clone(&cache));
        self.decoded_column_cache = Some(cache);
    }

    pub(crate) fn new(
        catalog: &Arc<RwLock<Catalog>>,
        data_dir: &std::path::Path,
        health_registry: HealthRegistry,
        task_health: TaskHealthRegistry,
        parquet_metadata_cache: Arc<ParquetMetadataCache>,
        object_store_config: Option<Arc<rust_olap::object_storage::ObjectStorageConfig>>,
        index_caches: IndexCaches,
    ) -> Self {
        let IndexCaches {
            star_tree: star_tree_cache,
            inverted: inverted_cache,
            bloom: bloom_cache,
            range: range_cache,
        } = index_caches;
        let bitmap_registry = rust_olap::bitmap_registry::new_bitmap_registry();
        let pk_index_registry = rust_olap::upsert::new_pk_index_registry();
        let table_provider_registry =
            rust_olap::ingestion::mutable_table_provider::new_table_provider_registry();

        let compaction_task = {
            let task = BackgroundCompactionTask::new(
                Arc::clone(catalog),
                data_dir.to_path_buf(),
                Arc::clone(&bitmap_registry),
                Arc::clone(&pk_index_registry),
                Arc::clone(&table_provider_registry),
                Arc::clone(&parquet_metadata_cache),
            );
            if let Some(ref config) = object_store_config {
                task.with_object_store_config(Arc::clone(config))
            } else {
                task
            }
        };

        Self {
            memory_admission_guard: None,
            worker_memory_pool: None,
            seal_limiter: Arc::new(
                rust_olap::ingestion::seal_resources::SealLimiter::new(1)
                    .expect("one seal permit is a valid concurrency limit"),
            ),
            active_ingestions: HashMap::new(),
            indexer: BackgroundIndexer::new(Arc::clone(catalog), data_dir.to_path_buf())
                .with_object_store_config(object_store_config.clone()),
            retention_task: BackgroundRetentionTask::new(
                Arc::clone(catalog),
                data_dir.to_path_buf(),
                Arc::clone(&parquet_metadata_cache),
            )
            .with_upsert_registries(
                Arc::clone(&pk_index_registry),
                Arc::clone(&bitmap_registry),
                Arc::clone(&table_provider_registry),
            ),
            compaction_task,
            mutable_segments_registry: Arc::new(RwLock::new(HashMap::new())),
            health_registry,
            task_health,
            memory_pressure_monitor: None,
            memory_pressure_flag: Arc::new(std::sync::atomic::AtomicU8::new(0)),
            pk_index_registry,
            bitmap_registry,
            table_provider_registry,
            parquet_metadata_cache,
            decoded_column_cache: None,
            object_store_config,
            star_tree_cache,
            inverted_cache,
            bloom_cache,
            range_cache,
            iceberg_startree_registry: Arc::new(
                rust_olap::iceberg_startree::IcebergStarTreeRegistry::new(),
            ),
            iceberg_sink: None,
        }
    }
}

/// Spawn a monitoring task that awaits a background task's `JoinHandle` and
/// updates the [`TaskHealthRegistry`] when the task completes (normally, via
/// panic, or via cancellation).
pub fn spawn_task_monitor(
    name: &str,
    handle: tokio::task::JoinHandle<()>,
    registry: &TaskHealthRegistry,
) {
    let name = name.to_owned();
    let registry = Arc::clone(registry);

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

pub async fn repl_loop(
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
        handle_drop(
            catalog,
            data_dir,
            table_name,
            repl_state.decoded_column_cache.as_deref(),
        )?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".index") {
        handle_index(catalog, data_dir, rest.trim(), &repl_state.indexer)?;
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
        handle_load(
            catalog,
            data_dir,
            path,
            table_name,
            &repl_state.indexer,
            repl_state.object_store_config.as_deref(),
        )
        .await?;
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

    // `ATTACH ICEBERG CATALOG ...` is not in DataFusion's SQL grammar, so
    // intercept it before the SQL fall-through. Connection/auth errors surface
    // explicitly via the `?` — no fallback/degraded mode. The registry is also
    // handed the raw catalog handle so foreign star-trees can resolve it.
    if let Some(request) = rust_olap::iceberg_attach::parse_attach_iceberg_catalog(input)? {
        rust_olap::iceberg_attach::attach_iceberg_catalog_with_registry(
            ctx,
            &request,
            repl_state.object_store_config.as_deref(),
            Some((
                &repl_state.iceberg_startree_registry,
                repl_state.object_store_config.clone(),
            )),
        )
        .await?;
        println!(
            "Attached Iceberg catalog '{}' ({} namespace(s) available)",
            request.catalog_name,
            ctx.catalog(&request.catalog_name)
                .map_or(0, |c| c.schema_names().len())
        );
        return Ok(false);
    }

    // `CREATE/DROP STARTREE INDEX ...` is likewise not in DataFusion's grammar.
    // Intercept it before the SQL fall-through. The build runs asynchronously
    // (queryable-before-indexed); MoR tables are rejected loudly here.
    if let Some(ddl) = rust_olap::iceberg_startree::ddl::parse_startree_ddl(input)? {
        let qualified = rust_olap::iceberg_startree::ddl::execute_startree_ddl(
            &ddl,
            &repl_state.iceberg_startree_registry,
        )
        .await?;
        match ddl {
            rust_olap::iceberg_startree::ddl::StarTreeDdl::Create { .. } => {
                println!(
                    "Defined star-tree on '{qualified}' (building in background; \
                     queries scan until the build completes)"
                );
            }
            rust_olap::iceberg_startree::ddl::StarTreeDdl::Drop { .. } => {
                println!("Dropped star-tree on '{qualified}'");
            }
        }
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
