pub mod commands;

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::Instant;

use anyhow::{Context as _, Result};
use datafusion::prelude::SessionContext;
use rustyline::DefaultEditor;

use rust_olap::catalog::Catalog;
use rust_olap::health::{BackgroundTaskHealth, HealthRegistry, TaskHealthRegistry};
use rust_olap::indexer::BackgroundIndexer;
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;

use crate::table_config_loader::apply_table_config;
use commands::bloom::handle_bloom;
use commands::index::handle_index;
use commands::ingestion::{handle_flush, handle_ingest, handle_status, handle_stop};
use commands::inverted::handle_inverted;
use commands::load::handle_load;
use commands::table::{handle_create, handle_schema, handle_tables};
use commands::transform::handle_transform;

/// Tracks the state of an active streaming ingestion pipeline.
///
/// A table may have one task per Kafka partition, added as the topic and its
/// partitions appear. All partition tasks share the same `mutable_segments` vec
/// (one entry per partition) so query-time reads see all in-flight data.
pub struct ActiveIngestion {
    pub source: Arc<crate::table_source::LiveSource>,
    /// The metadata watcher; ended by [`ActiveIngestion::stop`].
    pub watcher: Option<tokio::task::JoinHandle<()>>,
    pub mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>>,
    pub topic: String,
}

/// A failed stop before a DROP. `tasks_stopped` says whether every partition
/// task has finished (possibly after being aborted): only then may the DROP
/// rebuild from Iceberg and restart ingestion.
#[derive(Debug)]
pub struct StopForDropError {
    pub error: anyhow::Error,
    pub tasks_stopped: bool,
}

impl std::fmt::Display for StopForDropError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "failed to stop ingestion")
    }
}

impl std::error::Error for StopForDropError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.error.as_ref())
    }
}

impl ActiveIngestion {
    /// Partitions that have a source now (zero while the topic is missing).
    #[must_use]
    pub fn partition_count(&self) -> i32 {
        self.source.partition_count()
    }

    /// Stop the watcher and every partition task, and wait for them to finish.
    ///
    /// # Errors
    /// A partition task failed to persist admitted input or panicked.
    pub async fn stop(&mut self) -> anyhow::Result<()> {
        let (tasks, source_error) = self.release_source().await;
        let mut failures = Vec::new();
        if let Some(error) = source_error {
            failures.push(format!("{error:#}"));
        }
        for (i, task) in tasks.iter().enumerate() {
            if let Err(error) = task.shutdown().await {
                failures.push(format!("partition {i}: {error:#}"));
            }
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(anyhow::anyhow!(
                "failed to stop ingestion: {}",
                failures.join("; ")
            ))
        }
    }

    /// Stop for a DROP: wait for every partition task to finish.
    ///
    /// A task that finished after reporting a persistence failure counts as
    /// stopped, because its unsaved input belongs to the table being dropped.
    /// A task that misses the deadline is aborted and awaited again. The error
    /// says whether every task is now finished (`tasks_stopped`), which decides
    /// whether the caller may rebuild and restart.
    ///
    /// # Errors
    /// A partition task did not finish, the watcher failed, or pending
    /// partitions could not be released.
    pub async fn stop_for_drop(&mut self, timeout: std::time::Duration) -> anyhow::Result<()> {
        let (tasks, source_error) = self.release_source().await;
        let tasks_result =
            rust_olap::ingestion::task::shutdown_tasks_for_drop(&tasks, timeout).await;
        let tasks_stopped = match &tasks_result {
            Ok(()) => true,
            Err(error) => matches!(
                error.downcast_ref::<rust_olap::ingestion::task::DropTaskStopError>(),
                Some(rust_olap::ingestion::task::DropTaskStopError::Aborted { .. })
            ),
        };
        let mut causes = Vec::new();
        if let Some(error) = source_error {
            causes.push(format!("{error:#}"));
        }
        if let Err(error) = &tasks_result {
            causes.push(format!("{error:#}"));
        }
        if causes.is_empty() {
            Ok(())
        } else {
            Err(anyhow::Error::new(StopForDropError {
                error: anyhow::anyhow!(causes.join("; ")),
                tasks_stopped,
            }))
        }
    }

    /// Ask the source and its watcher to stop, release partitions that never
    /// activated, and return the partition tasks plus any watcher/release
    /// error. Pending partitions are released even when the watcher join fails,
    /// and the tasks are returned so the caller can abort them.
    async fn release_source(
        &mut self,
    ) -> (
        Vec<Arc<rust_olap::ingestion::task::IngestionTask>>,
        Option<anyhow::Error>,
    ) {
        self.source.request_shutdown();
        let watcher_error = if let Some(watcher) = self.watcher.take() {
            watcher
                .await
                .err()
                .map(|error| anyhow::anyhow!("ingestion watcher panicked: {error}"))
        } else {
            None
        };
        let pending_error = self.source.release_pending().err();
        let tasks = self.source.tasks();
        let mut causes = Vec::new();
        if let Some(error) = watcher_error {
            causes.push(format!("{error:#}"));
        }
        if let Some(error) = pending_error {
            causes.push(format!("releasing pending partitions: {error:#}"));
        }
        let error = if causes.is_empty() {
            None
        } else {
            Some(anyhow::anyhow!(causes.join("; ")))
        };
        match tasks {
            Ok(tasks) => (tasks, error),
            Err(error) => (Vec::new(), Some(error)),
        }
    }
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

/// Where sealed data goes: the optional S3 object store and the Iceberg sink
/// every writer seals through.
pub struct StorageWiring {
    /// S3 object storage configuration, when S3 is configured.
    pub object_store_config: Option<Arc<rust_olap::object_storage::ObjectStorageConfig>>,
    /// The sink every seal commits through.
    pub iceberg_sink: Arc<rust_olap::iceberg_sink::IcebergSink>,
}

/// Mutable REPL state shared across command handlers.
pub struct ReplState {
    pub ingestion_budget: Option<rust_olap::memory_budget::Budget>,
    pub ingestion_runtime: Option<Arc<rust_olap::ingestion::task::IngestionRuntime>>,
    pub active_ingestions: HashMap<String, ActiveIngestion>,
    /// How often each ingestion source asks the brokers whether its topic or
    /// partition count changed.
    pub source_refresh_interval: std::time::Duration,
    /// How long one topic metadata request may take before it fails.
    pub source_metadata_timeout: std::time::Duration,
    /// How long DROP waits for one ingestion task to finish before aborting it.
    pub drop_task_timeout: std::time::Duration,
    pub indexer: BackgroundIndexer,
    pub mutable_segments_registry: rust_olap::query_exec::MutableSegmentsRegistry,
    pub health_registry: HealthRegistry,
    /// Per-table recovery status. A server replaces it with the registry its
    /// query path reads; an `Unavailable` table starts no ingestion.
    pub recovery: rust_olap::health::RecoveryRegistry,
    /// Shared startup and background-task failures exposed by `AppState`.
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
    /// Shared in-memory bitmap registry for upsert tables: the one validity
    /// store. In memory only; rebuilt from Iceberg at startup by
    /// `committed_recovery`.
    pub bitmap_registry: rust_olap::bitmap_registry::BitmapRegistry,
    /// Shared registry of live table providers. Ingestion registers each
    /// table's `MutableTableProvider` here so background tasks (index builds)
    /// can refresh the immutable segment snapshot.
    pub table_provider_registry:
        rust_olap::ingestion::mutable_table_provider::TableProviderRegistry,
    /// Process-wide LRU cache for Parquet footer metadata. Shared with
    /// background tasks so file replacements and deletions can invalidate
    /// stale entries.
    pub parquet_metadata_cache: Arc<ParquetMetadataCache>,
    /// Shared storage cache, invalidated by DROP.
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
    /// The Iceberg sink every writer seals through: the file catalog by default,
    /// the REST catalog when configured. Built from startup config in `main.rs`.
    pub iceberg_sink: Arc<rust_olap::iceberg_sink::IcebergSink>,
}

impl ReplState {
    /// The in-memory state `.load` updates for upsert tables.
    pub fn load_registries(&self) -> rust_olap::file_load::LoadRegistries {
        rust_olap::file_load::LoadRegistries {
            pk_index: Arc::clone(&self.pk_index_registry),
            bitmaps: Arc::clone(&self.bitmap_registry),
            providers: Arc::clone(&self.table_provider_registry),
        }
    }

    pub(crate) fn set_decoded_column_cache(
        &mut self,
        cache: Arc<rust_olap::column_cache::DecodedColumnCache>,
    ) {
        self.decoded_column_cache = Some(cache);
    }

    pub(crate) fn new(
        catalog: &Arc<RwLock<Catalog>>,
        data_dir: &std::path::Path,
        health_registry: HealthRegistry,
        task_health: TaskHealthRegistry,
        parquet_metadata_cache: Arc<ParquetMetadataCache>,
        storage: StorageWiring,
        index_caches: IndexCaches,
    ) -> Self {
        let StorageWiring {
            object_store_config,
            iceberg_sink,
        } = storage;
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

        Self {
            ingestion_budget: None,
            ingestion_runtime: None,
            active_ingestions: HashMap::new(),
            source_refresh_interval: std::time::Duration::from_secs(
                crate::cli::DEFAULT_INGESTION_METADATA_REFRESH_SECS,
            ),
            source_metadata_timeout: rust_olap::ingestion::task::TopicMetadata::DEFAULT_TIMEOUT,
            drop_task_timeout: rust_olap::ingestion::task::DROP_TASK_TIMEOUT,
            indexer: BackgroundIndexer::new(Arc::clone(catalog), data_dir.to_path_buf())
                .with_provider_registry(Arc::clone(&table_provider_registry))
                .with_object_store_config(object_store_config.clone()),
            mutable_segments_registry: Arc::new(RwLock::new(HashMap::new())),
            health_registry,
            recovery: rust_olap::health::new_recovery_registry(),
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
            iceberg_sink,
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

        // A paste arrives as one input holding every pasted line (bracketed
        // paste), so each command in it runs on its own, in order.
        for command in split_pasted_input(trimmed) {
            match handle_input(ctx, &command, data_dir, catalog, repl_state).await {
                Ok(true) => return Ok(()),
                Ok(false) => {}
                Err(e) => eprintln!("Error: {e:#}"),
            }
        }
    }

    Ok(())
}

/// Whether `line` is a dot-command: `.` followed by a letter (so `.5 AS x`, a
/// continuation of a statement, is not).
fn is_dot_command(line: &str) -> bool {
    line.strip_prefix('.')
        .and_then(|rest| rest.chars().next())
        .is_some_and(|c| c.is_ascii_alphabetic())
}

/// The SQL code of `line` (the text before a `--` comment, outside quotes), and
/// whether a single-quoted string is still open at its end, given whether one was
/// open at its start.
fn sql_code_of(line: &str, mut in_string: bool) -> (&str, bool) {
    let bytes = line.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => in_string = !in_string,
            b'-' if !in_string && bytes.get(i + 1) == Some(&b'-') => {
                return (&line[..i], in_string);
            }
            _ => {}
        }
        i += 1;
    }
    (line, in_string)
}

/// The commands in one input line or paste, in order. A line starting with a
/// dot-command (`.` and a letter) is a command of its own. SQL lines, kept as they
/// were pasted and joined by newlines, accumulate until a line whose code ends
/// with `;` outside a quoted string and `--` comment, so a multi-line statement
/// stays one statement; SQL still open at the end of the input, or at the next
/// dot-command, runs as it is. Blank and comment-only lines outside a statement
/// run nothing. An input of one line is that line.
fn split_pasted_input(input: &str) -> Vec<String> {
    let mut commands = Vec::new();
    let mut statement = String::new();
    let mut has_code = false;
    let mut in_string = false;
    for line in input.lines() {
        let trimmed = line.trim();
        if !in_string && is_dot_command(trimmed) {
            if has_code {
                commands.push(std::mem::take(&mut statement));
            }
            statement.clear();
            has_code = false;
            commands.push(trimmed.to_owned());
            continue;
        }
        let (code, open) = sql_code_of(line, in_string);
        in_string = open;
        let code = code.trim();
        if !has_code && code.is_empty() && !in_string {
            continue;
        }
        if !statement.is_empty() {
            statement.push('\n');
        }
        statement.push_str(if statement.is_empty() { trimmed } else { line });
        has_code |= !code.is_empty() || in_string;
        if !in_string && code.ends_with(';') {
            commands.push(std::mem::take(&mut statement));
            has_code = false;
        }
    }
    if has_code {
        commands.push(statement);
    }
    commands
}

#[cfg(test)]
mod paste_tests {
    use super::split_pasted_input;

    #[test]
    fn a_paste_of_several_load_lines_is_one_command_per_line() {
        assert_eq!(
            split_pasted_input(".load a.parquet t\n.load b.parquet t\r\n\n.load c.csv t\n"),
            [".load a.parquet t", ".load b.parquet t", ".load c.csv t"]
        );
    }

    #[test]
    fn a_multi_line_select_is_one_statement() {
        assert_eq!(
            split_pasted_input("SELECT a,\n  COUNT(*)\nFROM t\nGROUP BY a;"),
            ["SELECT a,\n  COUNT(*)\nFROM t\nGROUP BY a;"]
        );
    }

    #[test]
    fn a_paste_mixing_a_load_and_sql_keeps_the_order() {
        assert_eq!(
            split_pasted_input(".load a.csv t\nSELECT COUNT(*)\nFROM t;\n.tables\nSELECT 1"),
            [
                ".load a.csv t",
                "SELECT COUNT(*)\nFROM t;",
                ".tables",
                "SELECT 1"
            ]
        );
    }

    #[test]
    fn a_typed_line_is_unchanged() {
        assert_eq!(split_pasted_input("SELECT 1"), ["SELECT 1"]);
        assert_eq!(split_pasted_input(".tables"), [".tables"]);
    }

    #[test]
    fn open_sql_before_a_dot_command_runs_first() {
        assert_eq!(
            split_pasted_input("SELECT 1\n.tables"),
            ["SELECT 1", ".tables"]
        );
    }

    #[test]
    fn a_continuation_line_starting_with_a_dot_stays_in_the_statement() {
        assert_eq!(
            split_pasted_input("SELECT 1 +\n.5 AS x;\n.tables"),
            ["SELECT 1 +\n.5 AS x;", ".tables"]
        );
    }

    #[test]
    fn a_semicolon_inside_a_string_or_comment_does_not_end_the_statement() {
        assert_eq!(
            split_pasted_input("SELECT 'a;\n  .load x t;\nb' AS s -- note;\nFROM t;"),
            ["SELECT 'a;\n  .load x t;\nb' AS s -- note;\nFROM t;"]
        );
    }

    #[test]
    fn a_comment_only_line_runs_nothing() {
        assert_eq!(
            split_pasted_input("-- note;\n.tables\n\n-- more\nSELECT 1;"),
            [".tables", "SELECT 1;"]
        );
    }
}

/// The production DROP TABLE command.
///
/// Ingestion is stopped and joined first, so no seal can commit into the
/// Iceberg table after it is dropped. Then the table leaves memory, its Iceberg
/// table is dropped (the durable step), its per-table registries are released
/// and its local directory is deleted.
pub async fn drop_table_command(
    ctx: &SessionContext,
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    table_name: &str,
    repl_state: &mut ReplState,
) -> Result<()> {
    let had_ingestion = repl_state.active_ingestions.contains_key(table_name);
    // What a refused DROP puts back: the published provider (session and
    // registry) and the partition mutable-segment list.
    let provider_handle = rust_olap::ingestion::mutable_table_provider::get_table_provider(
        &repl_state.table_provider_registry,
        table_name,
    );
    let mutable_segments = repl_state
        .mutable_segments_registry
        .read()
        .map_err(|error| anyhow::anyhow!("mutable segments registry poisoned: {error}"))?
        .get(table_name)
        .cloned();
    if let Err(stop_error) = stop_ingestion_for_drop(table_name, repl_state).await {
        return handle_failed_ingestion_stop(
            FailedIngestionStop {
                ctx,
                catalog,
                data_dir,
                table_name,
                stop_error,
                provider_handle,
                mutable_segments,
            },
            repl_state,
        )
        .await;
    }
    // An ingestion-registered provider (OlapSchema override) must not keep the
    // dropped table planable after its catalog entry is gone. Keep it so a
    // refused DROP can put it back.
    let session_provider = ctx
        .deregister_table(format!("public.{table_name}"))
        .with_context(|| format!("failed to deregister table '{table_name}' from the session"))?;
    let dropped = commands::table::handle_drop(
        catalog,
        data_dir,
        table_name,
        repl_state.decoded_column_cache.as_deref(),
        &repl_state.iceberg_sink,
        &repl_state.recovery,
        rust_olap::storage_drop::DropRegistries {
            bitmaps: &repl_state.bitmap_registry,
            pk_index: &repl_state.pk_index_registry,
            table_providers: &repl_state.table_provider_registry,
            mutable_segments: &repl_state.mutable_segments_registry,
            health: &repl_state.health_registry,
        },
    )
    .await;
    let refusal = dropped.as_ref().err().and_then(|error| {
        error
            .downcast_ref::<rust_olap::storage_drop::DropNotPublished>()
            .map(ToString::to_string)
    });
    if let Some(refusal) = refusal {
        restore_after_refused_drop(
            RefusedDropRestore {
                ctx,
                catalog,
                data_dir,
                table_name,
                session_provider,
                provider_handle,
                mutable_segments,
                had_ingestion,
                refusal: &refusal,
            },
            repl_state,
        )?;
    }
    dropped
}

/// A DROP whose ingestion stop failed before the table was touched.
struct FailedIngestionStop<'a> {
    ctx: &'a SessionContext,
    catalog: &'a Arc<RwLock<Catalog>>,
    data_dir: &'a Path,
    table_name: &'a str,
    stop_error: anyhow::Error,
    provider_handle:
        Option<Arc<rust_olap::ingestion::mutable_table_provider::MutableTableProvider>>,
    mutable_segments:
        Option<Arc<RwLock<Vec<Arc<rust_olap::ingestion::mutable_segment::MutableSegment>>>>>,
}

/// React to a failed ingestion stop: only restart when every old task has
/// ended; rebuild from Iceberg first because an aborted seal may have committed.
async fn handle_failed_ingestion_stop(
    failure: FailedIngestionStop<'_>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let FailedIngestionStop {
        ctx,
        catalog,
        data_dir,
        table_name,
        stop_error,
        provider_handle,
        mutable_segments,
    } = failure;
    let tasks_stopped = stop_error
        .downcast_ref::<StopForDropError>()
        .is_some_and(|error| error.tasks_stopped);
    let reason = format!("{stop_error:#}");
    if !tasks_stopped {
        // Nothing may restart while the old tasks still run.
        let failure = anyhow::anyhow!("DROP aborted: {stop_error:#}");
        crate::recovery::record_ingestion_start_failure(repl_state, table_name, &failure)?;
        return Err(failure);
    }
    // The old tasks are finished. A seal already in flight may have committed
    // to Iceberg but not reached memory, so rebuild from Iceberg before reading
    // the watermark and restarting.
    let mut causes = Vec::new();
    match rebuild_table_from_iceberg(catalog, data_dir, repl_state, table_name).await {
        Ok(()) => {
            if let Err(error) =
                refresh_captured_provider(provider_handle.as_ref(), catalog, table_name)
            {
                causes.push(format!(
                    "refreshing the captured provider failed: {error:#}"
                ));
            }
        }
        Err(error) => causes.push(format!("rebuilding from Iceberg failed: {error:#}")),
    }
    if !causes.is_empty() {
        let failure = anyhow::anyhow!("DROP aborted: {stop_error:#}; {}", causes.join("; "));
        crate::recovery::record_ingestion_start_failure(repl_state, table_name, &failure)?;
        return Err(failure);
    }
    let restored = restore_after_refused_drop(
        RefusedDropRestore {
            ctx,
            catalog,
            data_dir,
            table_name,
            session_provider: None,
            provider_handle,
            mutable_segments,
            had_ingestion: true,
            refusal: &reason,
        },
        repl_state,
    );
    match restored {
        Ok(()) => Err(stop_error).context(
            "DROP aborted; the table's ingestion was restarted after rebuilding from Iceberg",
        ),
        Err(restore_error) => Err(restore_error),
    }
}

/// What [`restore_after_refused_drop`] puts back after a refused Iceberg drop.
struct RefusedDropRestore<'a> {
    ctx: &'a SessionContext,
    catalog: &'a Arc<RwLock<Catalog>>,
    data_dir: &'a Path,
    table_name: &'a str,
    session_provider: Option<Arc<dyn datafusion::catalog::TableProvider>>,
    provider_handle:
        Option<Arc<rust_olap::ingestion::mutable_table_provider::MutableTableProvider>>,
    mutable_segments:
        Option<Arc<RwLock<Vec<Arc<rust_olap::ingestion::mutable_segment::MutableSegment>>>>>,
    had_ingestion: bool,
    /// The refusal, so a restart failure reports both causes.
    refusal: &'a str,
}

/// Put back what [`drop_table_command`] stopped before a refused Iceberg drop.
///
/// An ingesting table restarts through the normal start path from its Iceberg
/// configuration. When that start fails, its partial registrations are undone,
/// the captured provider and mutable segments are restored in both the session
/// and the registries, and the table is marked `Failed` with its error recorded
/// exactly as a normal start failure does.
fn restore_after_refused_drop(
    restore: RefusedDropRestore<'_>,
    repl_state: &mut ReplState,
) -> Result<()> {
    let RefusedDropRestore {
        ctx,
        catalog,
        data_dir,
        table_name,
        session_provider,
        provider_handle,
        mutable_segments,
        had_ingestion,
        refusal,
    } = restore;
    if had_ingestion {
        let config = catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
            .get_table(table_name)
            .and_then(|table| table.ingestion_config().cloned());
        let Some(config) = config else {
            let inconsistency = anyhow::anyhow!(
                "the table has no ingestion configuration to restart, though it was ingesting"
            );
            let restore = restore_captured_provider(
                ctx,
                table_name,
                session_provider,
                provider_handle,
                mutable_segments,
                repl_state,
            );
            let record = crate::recovery::record_ingestion_start_failure(
                repl_state,
                table_name,
                &inconsistency,
            );
            let mut causes = vec![format!("{inconsistency:#}")];
            if let Err(error) = restore {
                causes.push(format!("restoring the captured provider failed: {error:#}"));
            }
            if let Err(error) = record {
                causes.push(format!("recording the failure failed: {error:#}"));
            }
            return Err(anyhow::anyhow!(
                "DROP of '{table_name}' aborted ({refusal}) and the table's ingestion could not be restarted: {}",
                causes.join("; ")
            ));
        };
        match crate::recovery::start_ingestion_pipeline(
            ctx, data_dir, catalog, repl_state, table_name, &config,
        ) {
            Ok(()) => {
                // A normal recovered start marks the table Ready once its
                // pipeline resumes; do the same for a restarted one.
                if let Err(error) = rust_olap::health::mark(
                    &repl_state.recovery,
                    table_name,
                    rust_olap::health::RecoveryStatus::Ready,
                ) {
                    eprintln!("Warning: failed to mark '{table_name}' ready: {error}");
                }
                return Ok(());
            }
            Err(restart) => {
                let undo = undo_partial_start(ctx, table_name, repl_state);
                let restore = restore_captured_provider(
                    ctx,
                    table_name,
                    session_provider,
                    provider_handle,
                    mutable_segments,
                    repl_state,
                );
                let record = crate::recovery::record_ingestion_start_failure(
                    repl_state, table_name, &restart,
                );
                let mut causes = vec![format!("restarting its ingestion failed ({restart:#})")];
                if let Err(error) = undo {
                    causes.push(format!("undoing the partial start failed: {error:#}"));
                }
                if let Err(error) = restore {
                    causes.push(format!("restoring the captured provider failed: {error:#}"));
                }
                if let Err(error) = record {
                    causes.push(format!("recording the failure failed: {error:#}"));
                }
                return Err(anyhow::anyhow!(
                    "DROP of '{table_name}' aborted ({refusal}) and {}",
                    causes.join("; ")
                ));
            }
        }
    }
    restore_captured_provider(
        ctx,
        table_name,
        session_provider,
        provider_handle,
        mutable_segments,
        repl_state,
    )
}

/// Remove what a failed restart registered, so the captured pre-drop provider
/// and segments are the only ones left. Every step is attempted and every
/// failure is returned.
fn undo_partial_start(
    ctx: &SessionContext,
    table_name: &str,
    repl_state: &mut ReplState,
) -> Result<()> {
    let mut failures = Vec::new();
    if let Err(error) = ctx.deregister_table(format!("public.{table_name}")) {
        failures.push(format!("session deregistration: {error}"));
    }
    if let Err(error) = rust_olap::ingestion::mutable_table_provider::deregister_table_provider(
        &repl_state.table_provider_registry,
        table_name,
    ) {
        failures.push(format!("provider registry: {error}"));
    }
    match repl_state.mutable_segments_registry.write() {
        Ok(mut registry) => {
            registry.remove(table_name);
        }
        Err(error) => failures.push(format!("mutable segments registry: {error}")),
    }
    repl_state.active_ingestions.remove(table_name);
    if failures.is_empty() {
        Ok(())
    } else {
        Err(anyhow::anyhow!(
            "failed to undo the partial restart: {}",
            failures.join("; ")
        ))
    }
}

/// Re-register the captured provider and mutable-segment list in the session and
/// the registries, so they agree with what queries and the planner see.
fn restore_captured_provider(
    ctx: &SessionContext,
    table_name: &str,
    session_provider: Option<Arc<dyn datafusion::catalog::TableProvider>>,
    provider_handle: Option<
        Arc<rust_olap::ingestion::mutable_table_provider::MutableTableProvider>,
    >,
    mutable_segments: Option<
        Arc<RwLock<Vec<Arc<rust_olap::ingestion::mutable_segment::MutableSegment>>>>,
    >,
    repl_state: &ReplState,
) -> Result<()> {
    if let Some(provider) = provider_handle {
        rust_olap::ingestion::mutable_table_provider::register_table_provider(
            &repl_state.table_provider_registry,
            table_name,
            Arc::clone(&provider),
        )?;
        ctx.register_table(
            format!("public.{table_name}"),
            provider as Arc<dyn datafusion::catalog::TableProvider>,
        )?;
    } else if let Some(provider) = session_provider {
        ctx.register_table(format!("public.{table_name}"), provider)?;
    }
    if let Some(segments) = mutable_segments {
        repl_state
            .mutable_segments_registry
            .write()
            .map_err(|error| anyhow::anyhow!("mutable segments registry poisoned: {error}"))?
            .insert(table_name.to_owned(), segments);
    }
    Ok(())
}

/// Stop and join the table's ingestion, if it has one. The table's entry stays
/// visible until its tasks have finished; a failed join puts it back. The
/// Iceberg ingestion configuration is not rewritten: the table is about to be
/// dropped.
async fn stop_ingestion_for_drop(table_name: &str, repl_state: &mut ReplState) -> Result<()> {
    let Some(mut active) = repl_state.active_ingestions.remove(table_name) else {
        return Ok(());
    };
    // A failed stop is not put back: its watcher is gone and its tasks were
    // asked to stop (or aborted). The caller rebuilds and restarts the table's
    // ingestion from its Iceberg configuration.
    let timeout = repl_state.drop_task_timeout;
    active.stop_for_drop(timeout).await?;
    if repl_state.active_ingestions.is_empty()
        && let Some(runtime) = repl_state.ingestion_runtime.take()
    {
        runtime.shutdown().await.map_err(|error| {
            anyhow::Error::new(StopForDropError {
                error: anyhow::anyhow!("ingestion runtime shutdown failed: {error:#}"),
                tasks_stopped: true,
            })
        })?;
    }
    Ok(())
}

/// Rebuild one table's in-memory committed state from Iceberg, as startup does.
async fn rebuild_table_from_iceberg(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    repl_state: &ReplState,
    table_name: &str,
) -> Result<()> {
    rust_olap::committed_recovery::recover_committed_table(
        data_dir,
        catalog,
        rust_olap::committed_recovery::RecoveryTargets {
            sink: &repl_state.iceberg_sink,
            bitmap_registry: &repl_state.bitmap_registry,
            pk_index_registry: &repl_state.pk_index_registry,
            parquet_metadata_cache: &repl_state.parquet_metadata_cache,
            star_tree_cache: &repl_state.star_tree_cache,
            inverted_cache: &repl_state.inverted_cache,
            bloom_cache: &repl_state.bloom_cache,
            range_cache: repl_state.range_cache.as_deref(),
        },
        table_name,
    )
    .await
}

/// Point the captured provider at the rebuilt catalog: its mutable rows belong
/// to the aborted tasks and its sealed segments may predate an in-flight seal.
fn refresh_captured_provider(
    provider: Option<&Arc<rust_olap::ingestion::mutable_table_provider::MutableTableProvider>>,
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
) -> Result<()> {
    if let Some(provider) = provider {
        provider.clear_mutable(table_name)?;
        provider.refresh_from_catalog(catalog, table_name)?;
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
        drop_table_command(ctx, catalog, data_dir, table_name, repl_state).await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".index") {
        handle_index(
            catalog,
            &repl_state.iceberg_sink,
            data_dir,
            rest.trim(),
            &repl_state.indexer,
        )
        .await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".transform") {
        handle_transform(catalog, &repl_state.iceberg_sink, rest.trim()).await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".inverted") {
        handle_inverted(catalog, &repl_state.iceberg_sink, rest.trim()).await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".bloom") {
        handle_bloom(catalog, &repl_state.iceberg_sink, rest.trim()).await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".table") {
        let path = rest.trim();
        if path.is_empty() {
            println!("Usage: .table <path_to_config.json>");
            return Ok(false);
        }
        apply_table_config(ctx, Path::new(path), data_dir, catalog, repl_state).await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".create") {
        handle_create(catalog, &repl_state.iceberg_sink, rest.trim()).await?;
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
            &repl_state.iceberg_sink,
            &repl_state.load_registries(),
        )
        .await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".ingest") {
        handle_ingest(ctx, rest.trim(), data_dir, catalog, repl_state).await?;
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
    let query = rust_olap::managed_query::ManagedQuery::begin(ctx, None).await?;
    let results = query.collect(input).await?;
    let elapsed = start.elapsed();

    let row_count: usize = results
        .iter()
        .map(datafusion::arrow::array::RecordBatch::num_rows)
        .sum();

    datafusion::common::arrow::util::pretty::print_batches(&results)?;
    println!("{row_count} row(s) in {elapsed:.2?}");

    Ok(false)
}
