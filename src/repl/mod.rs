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

/// Mutable REPL state shared across command handlers.
pub struct ReplState {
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
    /// S3 object storage configuration. When set, newly flushed segments from
    /// Kafka ingestion are uploaded to S3 so the catalog remains in a
    /// consistent all-local or all-remote state.
    pub object_store_config: Option<std::sync::Arc<rust_olap::object_storage::ObjectStorageConfig>>,
}

impl ReplState {
    pub(crate) fn new(
        catalog: &Arc<RwLock<Catalog>>,
        data_dir: &std::path::Path,
        health_registry: HealthRegistry,
        task_health: TaskHealthRegistry,
        parquet_metadata_cache: Arc<ParquetMetadataCache>,
        object_store_config: Option<Arc<rust_olap::object_storage::ObjectStorageConfig>>,
        min_segment_age_secs: Option<u64>,
    ) -> Self {
        let bitmap_registry = rust_olap::bitmap_registry::new_bitmap_registry();
        let pk_index_registry = rust_olap::upsert::new_pk_index_registry();
        let table_provider_registry =
            rust_olap::ingestion::mutable_table_provider::new_table_provider_registry();

        let compaction_task = {
            let mut task = BackgroundCompactionTask::new(
                Arc::clone(catalog),
                data_dir.to_path_buf(),
                Arc::clone(&bitmap_registry),
                Arc::clone(&pk_index_registry),
                Arc::clone(&table_provider_registry),
                Arc::clone(&parquet_metadata_cache),
            );
            if let Some(ref config) = object_store_config {
                task = task.with_object_store_config(Arc::clone(config));
            }
            if let Some(secs) = min_segment_age_secs {
                task = task.with_min_segment_age(std::time::Duration::from_secs(secs));
            }
            task
        };

        Self {
            active_ingestions: HashMap::new(),
            indexer: BackgroundIndexer::new(Arc::clone(catalog), data_dir.to_path_buf())
                .with_object_store_config(object_store_config.clone()),
            retention_task: BackgroundRetentionTask::new(
                Arc::clone(catalog),
                data_dir.to_path_buf(),
                Arc::clone(&parquet_metadata_cache),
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
            object_store_config,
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
        handle_drop(catalog, data_dir, table_name)?;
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
