//! The assembled database: the state every table operation works on, startup
//! recovery, and the operations themselves (FLA-275).

pub mod config_files;
pub mod drop;
pub mod indexes;
pub mod notice;
mod open;
pub mod recovery;
pub mod startup;
pub mod streaming;
pub mod tables;

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::Result;

pub use open::{
    Engine, EngineOptions, IcebergCatalog, MemoryBudget, default_column_cache_bytes,
    open_iceberg_sink,
};

use crate::catalog::Catalog;
use crate::health::{BackgroundTaskHealth, HealthRegistry, TaskHealthRegistry};
use crate::indexer::BackgroundIndexer;
use crate::ingestion::mutable_segment::MutableSegment;

/// How often an ingestion source asks the brokers about its topic.
pub const DEFAULT_INGESTION_METADATA_REFRESH_SECS: u64 = 10;

/// Tracks the state of an active streaming ingestion pipeline.
///
/// A table may have one task per Kafka partition, added as the topic and its
/// partitions appear. All partition tasks share the same `mutable_segments` vec
/// (one entry per partition) so query-time reads see all in-flight data.
#[derive(Debug)]
pub struct ActiveIngestion {
    pub source: Arc<crate::ingestion::source::LiveSource>,
    /// The metadata watcher; ended by [`ActiveIngestion::stop`].
    pub(crate) watcher: Option<tokio::task::JoinHandle<()>>,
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
        // First the writer, so a save that is waiting to retry gives up.
        self.source.abort_writer();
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
        Vec<Arc<crate::ingestion::task::IngestionTask>>,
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

/// The process-wide index LRU caches threaded into [`EngineState`] so the live
/// `LiveTable` native-scan path shares the same cache instances as
/// `OlapSchema` and the `SegmentQuery` path (FLA-113).
///
/// Bundled into one struct so [`EngineState::new`] stays under the argument-count
/// limit and callers pass the caches as a single named group.
#[derive(Debug)]
pub struct IndexCaches {
    /// Star-tree LRU cache of a live table's segment handles, which serve both
    /// its scans and its index-answered queries.
    pub star_tree: Arc<crate::index_cache::StarTreeIndexCache>,
    pub inverted: Arc<crate::index_cache::InvertedIndexCache>,
    pub bloom: Arc<crate::index_cache::BloomFilterCache>,
    /// Optional because the range index is optional / being phased in — match
    /// `OlapSchema`, where `range_cache` is `Option` for the same reason.
    pub range: Option<Arc<crate::index_cache::RangeIndexCache>>,
}

/// Where sealed data goes: the optional S3 object store and the Iceberg sink
/// every writer seals through.
#[derive(Debug)]
pub struct StorageWiring {
    /// S3 object storage configuration, when S3 is configured.
    pub object_store_config: Option<Arc<crate::object_storage::ObjectStorageConfig>>,
    /// The sink every seal commits through.
    pub iceberg_sink: Arc<crate::iceberg_sink::IcebergSink>,
    /// The upsert primary-key store, which charges what it holds to the shared
    /// pool.
    pub upsert_key_store: Arc<crate::upsert::key_store::UpsertKeyStore>,
    /// The shared memory pool the upsert validity bitmaps are counted in.
    pub memory_pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
}

/// Mutable REPL state shared across command handlers.
#[derive(Debug)]
pub struct EngineState {
    /// Where progress and warnings go.
    pub notices: notice::Notices,
    /// The session's shared memory pool: ingestion tables reserve their
    /// worst-case memory here once, when they start.
    pub ingestion_memory_pool: Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,
    /// The shared pool index builds are counted in.
    pub memory_pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    pub ingestion_runtime: Option<Arc<crate::ingestion::task::IngestionRuntime>>,
    pub active_ingestions: HashMap<String, ActiveIngestion>,
    /// How often each ingestion source asks the brokers whether its topic or
    /// partition count changed.
    pub(crate) source_refresh_interval: std::time::Duration,
    /// How long one topic metadata request may take before it fails.
    pub(crate) source_metadata_timeout: std::time::Duration,
    /// Node default per-partition Kafka read-ahead for tables without their own
    /// setting, from `--kafka-read-ahead`.
    pub kafka_read_ahead_bytes: usize,
    pub indexer: BackgroundIndexer,
    pub(crate) mutable_segments_registry: crate::query_exec::MutableSegmentsRegistry,
    pub health_registry: HealthRegistry,
    /// Per-table recovery status. A server replaces it with the registry its
    /// query path reads; an `Unavailable` table starts no ingestion.
    pub recovery: crate::health::RecoveryRegistry,
    /// Tables whose rebuild after a failed stop did not finish: `.stop` or
    /// `.ingest` retries it.
    pub stop_recovery_pending: HashSet<String>,
    /// Shared startup and background-task failures exposed by `AppState`.
    pub task_health: TaskHealthRegistry,
    /// Shared PK index registry for upsert tables. Ingestion tasks register
    /// their `PartitionUpsertManager` here; the PK optimizer reads from it.
    pub pk_index_registry: crate::upsert::PkIndexRegistry,
    /// Shared in-memory bitmap registry for upsert tables: the one validity
    /// store. In memory only; rebuilt from Iceberg at startup by
    /// `committed_recovery`.
    pub bitmap_registry: crate::bitmap_registry::BitmapRegistry,
    /// Shared registry of live table providers. Ingestion registers each
    /// table's `LiveTable` here so background tasks (index builds)
    /// can refresh the immutable segment snapshot.
    pub table_provider_registry: crate::ingestion::live_table::LiveTableRegistry,
    /// Process-wide LRU cache for Parquet footer metadata. Shared with
    /// background tasks so file replacements and deletions can invalidate
    /// stale entries.
    /// Shared storage cache, invalidated by DROP.
    pub(crate) decoded_column_cache: Option<Arc<crate::column_cache::DecodedColumnCache>>,
    /// Process-wide star-tree LRU cache, shared with live tables so all four
    /// index caches are threaded from the single construction point in
    /// [`Engine::open`] (FLA-113).
    pub star_tree_cache: Arc<crate::index_cache::StarTreeIndexCache>,
    /// Process-wide LRU cache for inverted indexes. The same `Arc` is shared
    /// with `OlapSchema` and the `SegmentQuery` path so the live
    /// `LiveTable` native-scan path reuses one cache instance
    /// (FLA-113).
    pub inverted_cache: Arc<crate::index_cache::InvertedIndexCache>,
    /// Process-wide LRU cache for bloom filters (see `inverted_cache`).
    pub bloom_cache: Arc<crate::index_cache::BloomFilterCache>,
    /// Process-wide LRU cache for range indexes (see `inverted_cache`).
    pub range_cache: Option<Arc<crate::index_cache::RangeIndexCache>>,
    /// S3 object storage configuration. When set, newly flushed segments from
    /// Kafka ingestion are uploaded to S3 so the catalog remains in a
    /// consistent all-local or all-remote state.
    pub object_store_config: Option<std::sync::Arc<crate::object_storage::ObjectStorageConfig>>,
    /// Shared foreign-Iceberg star-tree registry (Phase 2a). Threaded into the
    /// `StarTreeOptimizer` (SEAM 1), the `IcebergSegmentSource` (SEAM 2), the
    /// `ATTACH ICEBERG CATALOG` handler (catalog registration), and the
    /// `CREATE/DROP STARTREE INDEX` DDL handler from this single construction
    /// point so they all see the same state.
    pub iceberg_startree_registry: Arc<crate::iceberg_startree::IcebergStarTreeRegistry>,
    /// The Iceberg sink every writer seals through: the file catalog by default,
    /// the REST catalog when configured. Built by [`Engine::open`].
    pub iceberg_sink: Arc<crate::iceberg_sink::IcebergSink>,
}

impl EngineState {
    /// Refuse to add rows to a table that a failed stop left unbuilt. `remedy`
    /// names the caller's way to rebuild it.
    ///
    /// # Errors
    /// The table is waiting on its rebuild.
    pub fn ensure_rebuilt(&self, table_name: &str, remedy: &str) -> Result<()> {
        anyhow::ensure!(
            !self.stop_recovery_pending.contains(table_name),
            "table '{table_name}' has not been rebuilt since its failed stop: {remedy} first"
        );
        Ok(())
    }

    /// The in-memory state `.load` updates for upsert tables.
    pub fn load_registries(&self, table_name: &str) -> crate::file_load::LoadRegistries {
        crate::file_load::LoadRegistries {
            pk_index: Arc::clone(&self.pk_index_registry),
            bitmaps: Arc::clone(&self.bitmap_registry),
            providers: Arc::clone(&self.table_provider_registry),
            memory_pool: Arc::clone(&self.memory_pool),
            index_queue: self.indexer.queue(),
            streams: self.active_ingestions.get(table_name).map(|active| {
                Arc::clone(&active.source) as Arc<dyn crate::file_load::TableStreams>
            }),
        }
    }

    pub fn set_decoded_column_cache(
        &mut self,
        cache: Arc<crate::column_cache::DecodedColumnCache>,
    ) {
        self.decoded_column_cache = Some(cache);
    }

    pub fn new(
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
        let bitmap_registry = crate::bitmap_registry::new_accounted_bitmap_registry(&memory_pool);
        let pk_index_registry = crate::upsert::new_pk_index_registry(&upsert_key_store);
        let table_provider_registry = crate::ingestion::live_table::new_live_table_registry();

        Self {
            notices: notice::Notices::default(),
            ingestion_memory_pool: None,
            ingestion_runtime: None,
            active_ingestions: HashMap::new(),
            stop_recovery_pending: HashSet::new(),
            source_refresh_interval: std::time::Duration::from_secs(
                DEFAULT_INGESTION_METADATA_REFRESH_SECS,
            ),
            source_metadata_timeout: crate::ingestion::task::TopicMetadata::DEFAULT_TIMEOUT,
            kafka_read_ahead_bytes: crate::ingestion::read_ahead::DEFAULT_KAFKA_READ_AHEAD_BYTES,
            indexer: BackgroundIndexer::new(Arc::clone(catalog), data_dir.to_path_buf())
                .with_provider_registry(Arc::clone(&table_provider_registry))
                .with_object_store_config(object_store_config.clone())
                .with_memory_pool(Arc::clone(&memory_pool)),
            memory_pool,
            mutable_segments_registry: Arc::new(RwLock::new(HashMap::new())),
            health_registry,
            recovery: crate::health::new_recovery_registry(),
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
                crate::iceberg_startree::IcebergStarTreeRegistry::new(),
            ),
            iceberg_sink,
        }
    }
}

/// Spawn a monitoring task that awaits a background task's `JoinHandle` and
/// updates the [`TaskHealthRegistry`] when the task completes (normally, via
/// panic, or via cancellation).
pub(crate) fn spawn_task_monitor(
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

/// Rebuild one table's in-memory committed state from Iceberg, as startup does.
pub async fn rebuild_table_from_iceberg(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    state: &EngineState,
    table_name: &str,
) -> Result<()> {
    crate::committed_recovery::recover_committed_table(
        data_dir,
        catalog,
        recovery_targets(state),
        table_name,
    )
    .await?;
    state
        .indexer
        .queue()
        .submit_missing(catalog, data_dir, table_name)
}

/// The process state a rebuild from Iceberg fills or invalidates.
pub(crate) fn recovery_targets(
    state: &EngineState,
) -> crate::committed_recovery::RecoveryTargets<'_> {
    crate::committed_recovery::RecoveryTargets {
        sink: &state.iceberg_sink,
        bitmap_registry: &state.bitmap_registry,
        pk_index_registry: &state.pk_index_registry,
        star_tree_cache: &state.star_tree_cache,
        inverted_cache: &state.inverted_cache,
        bloom_cache: &state.bloom_cache,
        range_cache: state.range_cache.as_deref(),
        notices: &state.notices,
    }
}
