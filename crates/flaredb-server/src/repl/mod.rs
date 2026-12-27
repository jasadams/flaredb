pub mod commands;
pub mod help;

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::Instant;

use anyhow::{Context as _, Result};
use datafusion::prelude::SessionContext;
use rustyline::DefaultEditor;

use flaredb_engine::catalog::Catalog;
use flaredb_engine::health::{BackgroundTaskHealth, HealthRegistry, TaskHealthRegistry};
use flaredb_engine::indexer::BackgroundIndexer;
use flaredb_engine::ingestion::mutable_segment::MutableSegment;

use crate::table_config_loader::apply_table_config;
use commands::bloom::handle_bloom;
use commands::describe::handle_describe;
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
        // A failed stop leaves unsealed rows in the provider: keep the table's
        // worst-case reservation until they leave memory.
        if failures.is_empty() {
            self.source.release_memory();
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

    /// Abort every partition task for a DROP and wait, without a deadline, for
    /// each to finish. Unsaved input belongs to the table being dropped; a seal
    /// already inside an Iceberg commit finishes that commit first.
    ///
    /// A DROP's stop step does not fail: a panicked watcher or task and a
    /// release error count as ended, are logged with their causes, and the
    /// caller continues to the Iceberg drop. Every task is abortable and
    /// awaitable because the task list recovers its poisoned lock.
    pub async fn stop_for_drop(&mut self) {
        let initial = self.source.tasks();
        // Set abort before the shutdown flag, so a partition that notices the
        // shutdown skips its final drain instead of sealing once more.
        for task in &initial {
            task.abort();
        }
        let (tasks, source_error) = self.release_source().await;
        if let Some(error) = source_error {
            tracing::error!(
                topic = %self.topic,
                "ingestion did not stop cleanly before a DROP; its tasks have ended and the DROP continues: {error:#}"
            );
        }
        for task in &tasks {
            task.abort();
        }
        for task in &tasks {
            task.abort_and_wait().await;
        }
        // A task added while the watcher was stopping may not be in the second
        // listing; the initial list is still aborted and awaited.
        for task in &initial {
            if !tasks.iter().any(|listed| Arc::ptr_eq(listed, task)) {
                task.abort_and_wait().await;
            }
        }
        self.source.release_memory();
    }

    /// Ask the source and its watcher to stop, release partitions that never
    /// activated, and return the partition tasks plus any watcher/release
    /// error. Pending partitions are released even when the watcher join fails,
    /// and the tasks are returned so the caller can abort them.
    async fn release_source(
        &mut self,
    ) -> (
        Vec<Arc<flaredb_engine::ingestion::task::IngestionTask>>,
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
        self.source.release_pending();
        let tasks = self.source.tasks();
        let mut causes = Vec::new();
        if let Some(error) = watcher_error {
            causes.push(format!("{error:#}"));
        }
        let error = if causes.is_empty() {
            None
        } else {
            Some(anyhow::anyhow!(causes.join("; ")))
        };
        (tasks, error)
    }
}

/// The process-wide index LRU caches threaded into [`ReplState`] so the live
/// `LiveTable` native-scan path shares the same cache instances as
/// `OlapSchema` and the `SegmentQuery` path (FLA-113).
///
/// Bundled into one struct so [`ReplState::new`] stays under the argument-count
/// limit and callers pass the caches as a single named group.
pub struct IndexCaches {
    /// Star-tree LRU cache of a live table's segment handles, which serve both
    /// its scans and its index-answered queries.
    pub star_tree: Arc<flaredb_engine::index_cache::StarTreeIndexCache>,
    pub inverted: Arc<flaredb_engine::index_cache::InvertedIndexCache>,
    pub bloom: Arc<flaredb_engine::index_cache::BloomFilterCache>,
    /// Optional because the range index is optional / being phased in — match
    /// `OlapSchema`, where `range_cache` is `Option` for the same reason.
    pub range: Option<Arc<flaredb_engine::index_cache::RangeIndexCache>>,
}

/// Where sealed data goes: the optional S3 object store and the Iceberg sink
/// every writer seals through.
pub struct StorageWiring {
    /// S3 object storage configuration, when S3 is configured.
    pub object_store_config: Option<Arc<flaredb_engine::object_storage::ObjectStorageConfig>>,
    /// The sink every seal commits through.
    pub iceberg_sink: Arc<flaredb_engine::iceberg_sink::IcebergSink>,
    /// The upsert primary-key store, which charges what it holds to the shared
    /// pool.
    pub upsert_key_store: Arc<flaredb_engine::upsert::key_store::UpsertKeyStore>,
    /// The shared memory pool the upsert validity bitmaps are counted in.
    pub memory_pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
}

/// Mutable REPL state shared across command handlers.
pub struct ReplState {
    /// The session's shared memory pool: ingestion tables reserve their
    /// worst-case memory here once, when they start.
    pub ingestion_memory_pool: Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,
    /// The shared pool index builds are counted in.
    memory_pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    pub ingestion_runtime: Option<Arc<flaredb_engine::ingestion::task::IngestionRuntime>>,
    pub active_ingestions: HashMap<String, ActiveIngestion>,
    /// How often each ingestion source asks the brokers whether its topic or
    /// partition count changed.
    pub source_refresh_interval: std::time::Duration,
    /// How long one topic metadata request may take before it fails.
    pub source_metadata_timeout: std::time::Duration,
    /// Node default per-partition Kafka read-ahead for tables without their own
    /// setting, from `--kafka-read-ahead`.
    pub kafka_read_ahead_bytes: usize,
    pub indexer: BackgroundIndexer,
    pub mutable_segments_registry: flaredb_engine::query_exec::MutableSegmentsRegistry,
    pub health_registry: HealthRegistry,
    /// Per-table recovery status. A server replaces it with the registry its
    /// query path reads; an `Unavailable` table starts no ingestion.
    pub recovery: flaredb_engine::health::RecoveryRegistry,
    /// Tables whose rebuild after a failed stop did not finish: `.stop` or
    /// `.ingest` retries it.
    pub stop_recovery_pending: HashSet<String>,
    /// Shared startup and background-task failures exposed by `AppState`.
    pub task_health: TaskHealthRegistry,
    /// Shared PK index registry for upsert tables. Ingestion tasks register
    /// their `PartitionUpsertManager` here; the PK optimizer reads from it.
    pub pk_index_registry: flaredb_engine::upsert::PkIndexRegistry,
    /// Shared in-memory bitmap registry for upsert tables: the one validity
    /// store. In memory only; rebuilt from Iceberg at startup by
    /// `committed_recovery`.
    pub bitmap_registry: flaredb_engine::bitmap_registry::BitmapRegistry,
    /// Shared registry of live table providers. Ingestion registers each
    /// table's `LiveTable` here so background tasks (index builds)
    /// can refresh the immutable segment snapshot.
    pub table_provider_registry: flaredb_engine::ingestion::live_table::LiveTableRegistry,
    /// Process-wide LRU cache for Parquet footer metadata. Shared with
    /// background tasks so file replacements and deletions can invalidate
    /// stale entries.
    /// Shared storage cache, invalidated by DROP.
    pub decoded_column_cache: Option<Arc<flaredb_engine::column_cache::DecodedColumnCache>>,
    /// Process-wide star-tree LRU cache, shared with live tables so all four
    /// index caches are threaded from the single construction point in
    /// `main.rs` (FLA-113).
    pub star_tree_cache: Arc<flaredb_engine::index_cache::StarTreeIndexCache>,
    /// Process-wide LRU cache for inverted indexes. The same `Arc` is shared
    /// with `OlapSchema` and the `SegmentQuery` path so the live
    /// `LiveTable` native-scan path reuses one cache instance
    /// (FLA-113).
    pub inverted_cache: Arc<flaredb_engine::index_cache::InvertedIndexCache>,
    /// Process-wide LRU cache for bloom filters (see `inverted_cache`).
    pub bloom_cache: Arc<flaredb_engine::index_cache::BloomFilterCache>,
    /// Process-wide LRU cache for range indexes (see `inverted_cache`).
    pub range_cache: Option<Arc<flaredb_engine::index_cache::RangeIndexCache>>,
    /// S3 object storage configuration. When set, newly flushed segments from
    /// Kafka ingestion are uploaded to S3 so the catalog remains in a
    /// consistent all-local or all-remote state.
    pub object_store_config:
        Option<std::sync::Arc<flaredb_engine::object_storage::ObjectStorageConfig>>,
    /// Shared foreign-Iceberg star-tree registry (Phase 2a). Threaded into the
    /// `StarTreeOptimizer` (SEAM 1), the `IcebergSegmentSource` (SEAM 2), the
    /// `ATTACH ICEBERG CATALOG` handler (catalog registration), and the
    /// `CREATE/DROP STARTREE INDEX` DDL handler from this single construction
    /// point so they all see the same state.
    pub iceberg_startree_registry: Arc<flaredb_engine::iceberg_startree::IcebergStarTreeRegistry>,
    /// The Iceberg sink every writer seals through: the file catalog by default,
    /// the REST catalog when configured. Built from startup config in `main.rs`.
    pub iceberg_sink: Arc<flaredb_engine::iceberg_sink::IcebergSink>,
}

impl ReplState {
    /// The in-memory state `.load` updates for upsert tables.
    pub fn load_registries(&self, table_name: &str) -> flaredb_engine::file_load::LoadRegistries {
        flaredb_engine::file_load::LoadRegistries {
            pk_index: Arc::clone(&self.pk_index_registry),
            bitmaps: Arc::clone(&self.bitmap_registry),
            providers: Arc::clone(&self.table_provider_registry),
            memory_pool: Arc::clone(&self.memory_pool),
            index_queue: self.indexer.queue(),
            streams: self.active_ingestions.get(table_name).map(|active| {
                Arc::clone(&active.source) as Arc<dyn flaredb_engine::file_load::TableStreams>
            }),
        }
    }

    pub(crate) fn set_decoded_column_cache(
        &mut self,
        cache: Arc<flaredb_engine::column_cache::DecodedColumnCache>,
    ) {
        self.decoded_column_cache = Some(cache);
    }

    pub(crate) fn new(
        catalog: &Arc<RwLock<Catalog>>,
        data_dir: &std::path::Path,
        health_registry: HealthRegistry,
        task_health: TaskHealthRegistry,
        storage: StorageWiring,
        index_caches: IndexCaches,
    ) -> Self {
        let StorageWiring {
            object_store_config,
            iceberg_sink,
            upsert_key_store,
            memory_pool,
        } = storage;
        let IndexCaches {
            star_tree: star_tree_cache,
            inverted: inverted_cache,
            bloom: bloom_cache,
            range: range_cache,
        } = index_caches;
        let bitmap_registry =
            flaredb_engine::bitmap_registry::new_accounted_bitmap_registry(&memory_pool);
        let pk_index_registry = flaredb_engine::upsert::new_pk_index_registry(&upsert_key_store);
        let table_provider_registry =
            flaredb_engine::ingestion::live_table::new_live_table_registry();

        Self {
            ingestion_memory_pool: None,
            ingestion_runtime: None,
            active_ingestions: HashMap::new(),
            stop_recovery_pending: HashSet::new(),
            source_refresh_interval: std::time::Duration::from_secs(
                crate::cli::DEFAULT_INGESTION_METADATA_REFRESH_SECS,
            ),
            source_metadata_timeout:
                flaredb_engine::ingestion::task::TopicMetadata::DEFAULT_TIMEOUT,
            kafka_read_ahead_bytes:
                flaredb_engine::ingestion::read_ahead::DEFAULT_KAFKA_READ_AHEAD_BYTES,
            indexer: BackgroundIndexer::new(Arc::clone(catalog), data_dir.to_path_buf())
                .with_provider_registry(Arc::clone(&table_provider_registry))
                .with_object_store_config(object_store_config.clone())
                .with_memory_pool(Arc::clone(&memory_pool)),
            memory_pool,
            mutable_segments_registry: Arc::new(RwLock::new(HashMap::new())),
            health_registry,
            recovery: flaredb_engine::health::new_recovery_registry(),
            task_health,
            pk_index_registry,
            bitmap_registry,
            table_provider_registry,
            decoded_column_cache: None,
            object_store_config,
            star_tree_cache,
            inverted_cache,
            bloom_cache,
            range_cache,
            iceberg_startree_registry: Arc::new(
                flaredb_engine::iceberg_startree::IcebergStarTreeRegistry::new(),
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
    query_timeout: std::time::Duration,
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
            match handle_input(ctx, &command, data_dir, catalog, repl_state, query_timeout).await {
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
mod load_args_tests {
    use super::parse_load_args;

    #[test]
    fn a_path_may_hold_spaces_and_the_last_word_is_the_table() {
        assert_eq!(
            parse_load_args(" ~/Application Support/a b.csv  t "),
            Some(("~/Application Support/a b.csv", "t"))
        );
        assert_eq!(parse_load_args(" a.csv t"), Some(("a.csv", "t")));
        assert_eq!(parse_load_args(" a.csv"), None);
        assert_eq!(parse_load_args(""), None);
    }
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
    let provider_handle = flaredb_engine::ingestion::live_table::get_live_table(
        &repl_state.table_provider_registry,
        table_name,
    );
    let mutable_segments = repl_state
        .mutable_segments_registry
        .read()
        .map_err(|error| anyhow::anyhow!("mutable segments registry poisoned: {error}"))?
        .get(table_name)
        .cloned();
    stop_ingestion_for_drop(table_name, repl_state).await;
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
        flaredb_engine::storage_drop::DropRegistries {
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
            .downcast_ref::<flaredb_engine::storage_drop::DropNotPublished>()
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
        )
        .await?;
    }
    // A DROP can fail after the table has left; nothing pending may outlive it.
    if catalog
        .read()
        .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
        .get_table(table_name)
        .is_none()
    {
        repl_state.stop_recovery_pending.remove(table_name);
    }
    dropped
}

/// What [`restore_after_refused_drop`] puts back after a refused Iceberg drop.
struct RefusedDropRestore<'a> {
    ctx: &'a SessionContext,
    catalog: &'a Arc<RwLock<Catalog>>,
    data_dir: &'a Path,
    table_name: &'a str,
    session_provider: Option<Arc<dyn datafusion::catalog::TableProvider>>,
    provider_handle: Option<Arc<flaredb_engine::ingestion::live_table::LiveTable>>,
    mutable_segments:
        Option<Arc<RwLock<Vec<Arc<flaredb_engine::ingestion::mutable_segment::MutableSegment>>>>>,
    had_ingestion: bool,
    /// The refusal, so a restart failure reports both causes.
    refusal: &'a str,
}

/// Put back what [`drop_table_command`] stopped before a refused Iceberg drop.
///
/// Ingestion was aborted, so memory may lag a seal that committed before the
/// abort: rebuild the table from Iceberg first. An ingesting table then restarts
/// through the normal start path and the DROP checks that all its partitions
/// registered; a failed restart stops its new source, restores the captured
/// provider and mutable segments, and records the failure like a normal start.
async fn restore_after_refused_drop(
    restore: RefusedDropRestore<'_>,
    repl_state: &mut ReplState,
) -> Result<()> {
    if !restore.had_ingestion {
        restore_captured_provider(
            restore.ctx,
            restore.table_name,
            restore.session_provider,
            restore.provider_handle,
            restore.mutable_segments,
            repl_state,
        )?;
        // A build that fell due while the table was out of the catalog was
        // discarded as no longer applying.
        return repl_state.indexer.queue().submit_missing(
            restore.catalog,
            restore.data_dir,
            restore.table_name,
        );
    }
    if let Err(error) = rebuild_table_from_iceberg(
        restore.catalog,
        restore.data_dir,
        repl_state,
        restore.table_name,
    )
    .await
    {
        let failure = anyhow::anyhow!(
            "DROP of '{}' aborted ({}); rebuilding from Iceberg failed: {error:#}",
            restore.table_name,
            restore.refusal
        );
        let record =
            crate::recovery::record_unavailable_table(repl_state, restore.table_name, &error);
        return match record {
            Ok(()) => Err(failure),
            Err(record_error) => Err(anyhow::anyhow!(
                "{failure:#}; recording the failure failed: {record_error:#}"
            )),
        };
    }
    if let Err(error) = refresh_captured_provider(
        restore.provider_handle.as_ref(),
        restore.catalog,
        restore.table_name,
    ) {
        let failure = anyhow::anyhow!(
            "DROP of '{}' aborted ({}); refreshing the rebuilt provider failed: {error:#}",
            restore.table_name,
            restore.refusal
        );
        let record =
            crate::recovery::record_ingestion_start_failure(repl_state, restore.table_name, &error);
        return match record {
            Ok(()) => Err(failure),
            Err(record_error) => Err(anyhow::anyhow!(
                "{failure:#}; recording the failure failed: {record_error:#}"
            )),
        };
    }
    restart_refused_drop(restore, repl_state).await
}

/// Restart a refused drop's ingestion from Iceberg and verify every broker
/// partition registered; a failed start is stopped completely and undone once.
async fn restart_refused_drop(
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
        had_ingestion: _,
        refusal,
    } = restore;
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
        let record =
            crate::recovery::record_ingestion_start_failure(repl_state, table_name, &inconsistency);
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
    let restarted = crate::recovery::start_ingestion_pipeline(
        ctx, data_dir, catalog, repl_state, table_name, &config,
    );
    let registered =
        restarted.and_then(|()| all_partitions_registered(repl_state, table_name, &config));
    match registered {
        Ok(()) => {
            // A normal recovered start marks the table Ready once its pipeline
            // resumes; do the same for a restarted one.
            if let Err(error) = flaredb_engine::health::mark(
                &repl_state.recovery,
                table_name,
                flaredb_engine::health::RecoveryStatus::Ready,
            ) {
                eprintln!("Warning: failed to mark '{table_name}' ready: {error}");
            }
            Ok(())
        }
        Err(restart) => {
            let undo = undo_started_source(ctx, table_name, repl_state).await;
            let restore = restore_captured_provider(
                ctx,
                table_name,
                session_provider,
                provider_handle,
                mutable_segments,
                repl_state,
            );
            let record =
                crate::recovery::record_ingestion_start_failure(repl_state, table_name, &restart);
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
            Err(anyhow::anyhow!(
                "DROP of '{table_name}' aborted ({refusal}) and {}",
                causes.join("; ")
            ))
        }
    }
}

/// Stop a failed restart's new source completely (its tasks are aborted and
/// awaited) and remove its session, provider and mutable-segment registrations.
async fn undo_started_source(
    ctx: &SessionContext,
    table_name: &str,
    repl_state: &mut ReplState,
) -> Result<()> {
    let mut failures = Vec::new();
    if let Some(mut active) = repl_state.active_ingestions.remove(table_name) {
        active.stop_for_drop().await;
    }
    if let Err(error) = ctx.deregister_table(format!("public.{table_name}")) {
        failures.push(format!("session deregistration: {error}"));
    }
    if let Err(error) = flaredb_engine::ingestion::live_table::deregister_live_table(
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
    if failures.is_empty() {
        Ok(())
    } else {
        Err(anyhow::anyhow!(
            "failed to undo the started ingestion: {}",
            failures.join("; ")
        ))
    }
}

/// Whether every partition the broker reports for the table is registered on its
/// restarted source. A missing topic has nothing to register.
fn all_partitions_registered(
    repl_state: &ReplState,
    table_name: &str,
    config: &flaredb_engine::ingestion::config::IngestionConfig,
) -> Result<()> {
    let metadata = flaredb_engine::ingestion::task::TopicMetadata::new(
        config,
        repl_state.source_metadata_timeout,
    )?;
    let expected = tokio::task::block_in_place(|| metadata.partitions())?;
    let Some(expected) = expected else {
        return Ok(());
    };
    let active = repl_state
        .active_ingestions
        .get(table_name)
        .with_context(|| format!("restarted ingestion for '{table_name}' is missing"))?;
    anyhow::ensure!(
        active.source.partition_count() >= expected,
        "registered {} of {expected} partitions",
        active.source.partition_count()
    );
    Ok(())
}

/// Re-register the captured provider and mutable-segment list in the session and
/// the registries, so they agree with what queries and the planner see.
fn restore_captured_provider(
    ctx: &SessionContext,
    table_name: &str,
    session_provider: Option<Arc<dyn datafusion::catalog::TableProvider>>,
    provider_handle: Option<Arc<flaredb_engine::ingestion::live_table::LiveTable>>,
    mutable_segments: Option<
        Arc<RwLock<Vec<Arc<flaredb_engine::ingestion::mutable_segment::MutableSegment>>>>,
    >,
    repl_state: &ReplState,
) -> Result<()> {
    if let Some(provider) = provider_handle {
        flaredb_engine::ingestion::live_table::register_live_table(
            &repl_state.table_provider_registry,
            table_name,
            Arc::clone(&provider),
        )?;
        ctx.register_table(
            format!("public.{table_name}"),
            Arc::new(flaredb_engine::table_provider::FlareTable::live(provider)),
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

/// Stop the table's ingestion, if it has one. Every partition task is aborted
/// and awaited with no deadline; a task that ended with an error has still
/// ended, which is all the DROP needs. The Iceberg ingestion configuration is
/// not rewritten: the table is about to be dropped.
async fn stop_ingestion_for_drop(table_name: &str, repl_state: &mut ReplState) {
    let Some(mut active) = repl_state.active_ingestions.remove(table_name) else {
        return;
    };
    active.stop_for_drop().await;
    if repl_state.active_ingestions.is_empty()
        && let Some(runtime) = repl_state.ingestion_runtime.take()
        && let Err(error) = runtime.shutdown().await
    {
        tracing::error!(
            table = %table_name,
            "ingestion runtime did not shut down cleanly before a DROP; the DROP continues: {error:#}"
        );
    }
}

/// Rebuild one table's in-memory committed state from Iceberg, as startup does.
pub async fn rebuild_table_from_iceberg(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    repl_state: &ReplState,
    table_name: &str,
) -> Result<()> {
    flaredb_engine::committed_recovery::recover_committed_table(
        data_dir,
        catalog,
        recovery_targets(repl_state),
        table_name,
    )
    .await?;
    repl_state
        .indexer
        .queue()
        .submit_missing(catalog, data_dir, table_name)
}

/// The process state a rebuild from Iceberg fills or invalidates.
pub fn recovery_targets(
    repl_state: &ReplState,
) -> flaredb_engine::committed_recovery::RecoveryTargets<'_> {
    flaredb_engine::committed_recovery::RecoveryTargets {
        sink: &repl_state.iceberg_sink,
        bitmap_registry: &repl_state.bitmap_registry,
        pk_index_registry: &repl_state.pk_index_registry,
        star_tree_cache: &repl_state.star_tree_cache,
        inverted_cache: &repl_state.inverted_cache,
        bloom_cache: &repl_state.bloom_cache,
        range_cache: repl_state.range_cache.as_deref(),
    }
}

/// Point the captured provider at the rebuilt catalog: its mutable rows belong
/// to the aborted tasks and its sealed segments may predate an in-flight seal.
fn refresh_captured_provider(
    provider: Option<&Arc<flaredb_engine::ingestion::live_table::LiveTable>>,
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
) -> Result<()> {
    if let Some(provider) = provider {
        provider.clear_mutable(table_name)?;
        provider.refresh_from_catalog(catalog, table_name)?;
    }
    Ok(())
}

/// `.load <path> <table_name>`: the table name is the last word, and everything
/// before it is the path, which may hold spaces.
fn parse_load_args(args: &str) -> Option<(&str, &str)> {
    let (path, table_name) = args.trim().rsplit_once(char::is_whitespace)?;
    Some((path.trim_end(), table_name))
}

/// Run one command or statement.
pub async fn handle_input(
    ctx: &SessionContext,
    input: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
    query_timeout: std::time::Duration,
) -> Result<bool> {
    let outcome = run_input(ctx, input, data_dir, catalog, repl_state, query_timeout).await;
    // A command can drop a table or change its index configuration, including
    // one that then fails.
    repl_state.indexer.cancel_stale_jobs();
    outcome
}

#[allow(clippy::too_many_lines)]
async fn run_input(
    ctx: &SessionContext,
    input: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut ReplState,
    query_timeout: std::time::Duration,
) -> Result<bool> {
    if input.eq_ignore_ascii_case(".quit") || input.eq_ignore_ascii_case(".exit") {
        return Ok(true);
    }

    if input.eq_ignore_ascii_case(".tables") {
        handle_tables(
            catalog,
            &repl_state.table_provider_registry,
            &repl_state.bitmap_registry,
            &repl_state.recovery,
        )?;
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

    if let Some(rest) = input.strip_prefix(".describe") {
        let table_name = rest.trim();
        if table_name.is_empty() {
            println!("Usage: .describe <table_name>");
            return Ok(false);
        }
        handle_describe(table_name, data_dir, catalog, repl_state).await?;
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
        handle_inverted(
            catalog,
            &repl_state.iceberg_sink,
            data_dir,
            rest.trim(),
            &repl_state.indexer,
        )
        .await?;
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
        handle_create(
            catalog,
            &repl_state.iceberg_sink,
            &repl_state.pk_index_registry,
            rest.trim(),
        )
        .await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".load") {
        let Some((path, table_name)) = parse_load_args(rest) else {
            println!("Usage: .load <path> <table_name>");
            return Ok(false);
        };
        anyhow::ensure!(
            !repl_state.stop_recovery_pending.contains(table_name),
            "table '{table_name}' has not been rebuilt since its failed stop: run `.stop {table_name}` or `.ingest <topic> {table_name}` first"
        );
        handle_load(
            catalog,
            data_dir,
            path,
            table_name,
            &repl_state.iceberg_sink,
            &repl_state.load_registries(table_name),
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
        handle_stop(table_name, data_dir, catalog, repl_state).await?;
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
    if let Some(request) = flaredb_engine::iceberg_attach::parse_attach_iceberg_catalog(input)? {
        flaredb_engine::iceberg_attach::attach_iceberg_catalog_with_registry(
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
    if let Some(ddl) = flaredb_engine::iceberg_startree::ddl::parse_startree_ddl(input)? {
        let qualified = flaredb_engine::iceberg_startree::ddl::execute_startree_ddl(
            &ddl,
            &repl_state.iceberg_startree_registry,
            &flaredb_engine::iceberg_startree::build::BuildResources {
                data_dir: data_dir.to_path_buf(),
                memory_pool: Arc::clone(&repl_state.memory_pool),
            },
        )
        .await?;
        match ddl {
            flaredb_engine::iceberg_startree::ddl::StarTreeDdl::Create { .. } => {
                println!(
                    "Defined star-tree on '{qualified}' (building in background; \
                     queries scan until the build completes)"
                );
            }
            flaredb_engine::iceberg_startree::ddl::StarTreeDdl::Drop { .. } => {
                println!("Dropped star-tree on '{qualified}'");
            }
        }
        return Ok(false);
    }

    let start = Instant::now();
    // One budget for planning and execution, on the one session. The query runs
    // in its own task (a CPU-bound operator can poll without an await point), so
    // the budget is enforced by the REPL even while the query runs; on expiry the
    // task is aborted and its stream dropped.
    let session = ctx.clone();
    let sql = input.to_owned();
    let mut execution = flaredb_engine::bounded_query::QueryTask::new(tokio::spawn(async move {
        let df = match flaredb_engine::bounded_query::plan_entry_query(&session, &sql).await? {
            flaredb_engine::bounded_query::EntryQuery::NoopStatement => {
                return Ok::<_, anyhow::Error>(None);
            }
            flaredb_engine::bounded_query::EntryQuery::Query(df) => df,
        };
        let plan = df.create_physical_plan().await?;
        let results = datafusion::physical_plan::collect(plan, session.task_ctx()).await?;
        Ok::<_, anyhow::Error>(Some(results))
    }));
    let results =
        match flaredb_engine::bounded_query::await_bounded(&mut execution, query_timeout).await {
            flaredb_engine::bounded_query::BoundedTask::Completed(Ok(results)) => results?,
            flaredb_engine::bounded_query::BoundedTask::Completed(Err(error)) => {
                return Err(anyhow::anyhow!("query task failed: {error}"));
            }
            flaredb_engine::bounded_query::BoundedTask::TimedOut => {
                println!("query timed out after {}s", query_timeout.as_secs());
                return Ok(false);
            }
        };
    // Printing is outside the budget: it cannot be interrupted, and a result that
    // is ready has not timed out.
    let mut row_count = 0;
    if let Some(results) = results {
        row_count = results
            .iter()
            .map(datafusion::arrow::array::RecordBatch::num_rows)
            .sum();
        datafusion::common::arrow::util::pretty::print_batches(&results)?;
    }
    println!("{row_count} row(s) in {:.2?}", start.elapsed());

    Ok(false)
}
