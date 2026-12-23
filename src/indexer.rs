use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::{Duration, Instant};

use anyhow::Context;
use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use tokio::task::JoinHandle;

use crate::catalog::Catalog;
use crate::index_staging::{INDEX_BUILD_DIR, IndexStaging};
use crate::index_state::UnindexableData;
use crate::index_state::{IndexState, SidecarKind};
use crate::ingestion::flush::IndexFailure;
use crate::inverted_index;
use crate::star_tree::StarTreeConfig;
use crate::star_tree::memory::BuildMemory;

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/// A single index build/rebuild/delete job for the background indexer.
#[derive(Debug, Clone)]
pub struct IndexJob {
    pub table_name: String,
    pub segment_id: String,
    pub action: IndexAction,
}

/// The action to perform on a segment's index.
///
/// Each variant carries the data needed to execute that specific action,
/// keeping the `IndexJob` struct clean and avoiding optional fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexAction {
    /// Build or rebuild a star-tree index.
    StarTree {
        config: StarTreeConfig,
        config_hash: String,
    },
    /// Delete the star-tree index file and clear catalog metadata.
    DeleteStarTree,
    /// Build or rebuild an inverted index for the given columns.
    InvertedIndex {
        columns: Vec<String>,
        config_hash: String,
    },
    /// Build or rebuild a range index for the given columns.
    RangeIndex {
        columns: Vec<String>,
        config_hash: String,
    },
}

impl IndexAction {
    /// The hash of the configuration a build is for.
    fn config_hash(&self) -> Option<&str> {
        match self {
            Self::StarTree { config_hash, .. }
            | Self::InvertedIndex { config_hash, .. }
            | Self::RangeIndex { config_hash, .. } => Some(config_hash),
            Self::DeleteStarTree => None,
        }
    }
}

/// A table's index settings and segments, as needed to decide which indexes are
/// missing.
#[derive(Debug)]
pub struct TableIndexInfo {
    pub name: String,
    pub star_tree_config: Option<StarTreeConfig>,
    pub inverted_columns: Option<Vec<String>>,
    pub range_columns: Option<Vec<String>>,
    pub segments: Vec<crate::catalog::SegmentMetadata>,
}

impl TableIndexInfo {
    #[must_use]
    pub fn new(
        name: &str,
        table: &crate::catalog::TableMetadata,
        segments: Vec<crate::catalog::SegmentMetadata>,
    ) -> Self {
        Self {
            name: name.to_owned(),
            star_tree_config: table.star_tree_config().cloned(),
            inverted_columns: table.inverted_index_columns().map(<[String]>::to_vec),
            range_columns: table.range_index_columns().map(<[String]>::to_vec),
            segments,
        }
    }
}

/// Whether a segment's `state` does not serve the index of `config_hash`.
fn needs_build(state: Option<&IndexState>, config_hash: &str, segment_dir: &Path) -> bool {
    state.is_none_or(|state| state.config_hash != config_hash || !state.files_exist(segment_dir))
}

/// The star-tree builds the table's segments are missing.
#[must_use]
pub fn collect_star_tree_jobs(table: &TableIndexInfo, table_dir: &Path) -> Vec<IndexJob> {
    let Some(ref config) = table.star_tree_config else {
        return Vec::new();
    };
    let config_hash = config.config_hash();
    table
        .segments
        .iter()
        .filter(|seg| {
            needs_build(
                seg.indexes.star_tree.as_ref(),
                &config_hash,
                &table_dir.join(&seg.id),
            )
        })
        .map(|seg| IndexJob {
            table_name: table.name.clone(),
            segment_id: seg.id.clone(),
            action: IndexAction::StarTree {
                config: config.clone(),
                config_hash: config_hash.clone(),
            },
        })
        .collect()
}

/// The inverted-index builds the table's segments are missing.
#[must_use]
pub fn collect_inverted_index_jobs(table: &TableIndexInfo, table_dir: &Path) -> Vec<IndexJob> {
    // An empty column list asks for no index, as at seal.
    let Some(columns) = table.inverted_columns.as_ref().filter(|c| !c.is_empty()) else {
        return Vec::new();
    };
    let config_hash = crate::catalog::compute_inverted_index_hash(columns);
    table
        .segments
        .iter()
        .filter(|seg| {
            needs_build(
                seg.indexes.inverted.as_ref(),
                &config_hash,
                &table_dir.join(&seg.id),
            )
        })
        .map(|seg| IndexJob {
            table_name: table.name.clone(),
            segment_id: seg.id.clone(),
            action: IndexAction::InvertedIndex {
                columns: columns.clone(),
                config_hash: config_hash.clone(),
            },
        })
        .collect()
}

/// The range-index builds the table's segments are missing.
#[must_use]
pub fn collect_range_index_jobs(table: &TableIndexInfo, table_dir: &Path) -> Vec<IndexJob> {
    // An empty column list asks for no index, as at seal.
    let Some(columns) = table.range_columns.as_ref().filter(|c| !c.is_empty()) else {
        return Vec::new();
    };
    let config_hash = crate::catalog::compute_range_index_hash(columns);
    table
        .segments
        .iter()
        .filter(|seg| {
            needs_build(
                seg.indexes.range.as_ref(),
                &config_hash,
                &table_dir.join(&seg.id),
            )
        })
        .map(|seg| IndexJob {
            table_name: table.name.clone(),
            segment_id: seg.id.clone(),
            action: IndexAction::RangeIndex {
                columns: columns.clone(),
                config_hash: config_hash.clone(),
            },
        })
        .collect()
}

/// The builds missing from the segments of `table_name` that `wanted` selects,
/// by the table's configuration as it is now. A dropped table has none.
fn missing_jobs(
    catalog: &RwLock<Catalog>,
    data_dir: &Path,
    table_name: &str,
    wanted: impl Fn(&str) -> bool,
) -> anyhow::Result<Vec<IndexJob>> {
    let info = {
        let cat = catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
        let Some(table) = cat.get_table(table_name) else {
            return Ok(Vec::new());
        };
        let segments = table
            .segments()
            .iter()
            .filter(|segment| wanted(&segment.id))
            .cloned()
            .collect();
        let info = TableIndexInfo::new(table_name, table, segments);
        drop(cat);
        info
    };
    let table_dir = data_dir.join("tables").join(table_name);
    Ok([
        collect_star_tree_jobs(&info, &table_dir),
        collect_inverted_index_jobs(&info, &table_dir),
        collect_range_index_jobs(&info, &table_dir),
    ]
    .concat())
}

/// The longest a failed job waits before it is tried again.
const MAX_RETRY_DELAY: Duration = Duration::from_mins(5);

/// How long a job waits after its `failures`th failure: one second, doubling up
/// to five minutes (`ClickHouse`'s policy for failed mutations,
/// `PartMutationBackoffPolicy`, with a base of one second).
fn retry_delay(failures: u32) -> Duration {
    let doublings = failures.saturating_sub(1).min(31);
    Duration::from_secs(1_u64 << doublings).min(MAX_RETRY_DELAY)
}

/// A job in the queue, with what its earlier attempts left.
#[derive(Debug)]
struct QueuedJob {
    job: IndexJob,
    failures: u32,
    not_before: Instant,
    last_error: Option<String>,
    failed_at: Option<Instant>,
    /// Never due again: the data cannot be indexed. The job stays queued so the
    /// table's status can say why, until its table or configuration goes.
    unindexable: bool,
}

impl QueuedJob {
    fn new(job: IndexJob) -> Self {
        Self {
            job,
            failures: 0,
            not_before: Instant::now(),
            last_error: None,
            failed_at: None,
            unindexable: false,
        }
    }

    /// Count one failed attempt and set when the next one is due.
    fn failed(&mut self, error: String, unindexable: bool) {
        let now = Instant::now();
        self.failures = self.failures.saturating_add(1);
        self.not_before = now + retry_delay(self.failures);
        self.failed_at = Some(now);
        self.unindexable = unindexable;
        self.last_error = Some(error);
    }
}

/// The indexer's job queue. A handle: clones share the queue, so what commits
/// segments can queue the indexes it could not build.
#[derive(Debug, Clone, Default)]
pub struct IndexQueue {
    pending: Arc<Mutex<VecDeque<QueuedJob>>>,
    total: Arc<AtomicUsize>,
}

impl IndexQueue {
    fn jobs(&self) -> std::sync::MutexGuard<'_, VecDeque<QueuedJob>> {
        self.pending
            .lock()
            .expect("indexer pending queue lock poisoned")
    }

    /// Add jobs to the queue and update the total counter.
    pub fn submit(&self, jobs: Vec<IndexJob>) {
        self.push(jobs.into_iter().map(QueuedJob::new).collect());
    }

    /// Queue `incoming`, leaving out a job that is already queued: a seal and
    /// the startup recovery can both find the same index missing.
    fn push(&self, incoming: Vec<QueuedJob>) {
        let mut jobs = self.jobs();
        let fresh: Vec<QueuedJob> = {
            let mut held: HashMap<(&str, &str), Vec<&IndexAction>> = HashMap::new();
            for queued in jobs.iter() {
                held.entry((&queued.job.table_name, &queued.job.segment_id))
                    .or_default()
                    .push(&queued.job.action);
            }
            incoming
                .into_iter()
                .filter(|new| {
                    let segment = (new.job.table_name.as_str(), new.job.segment_id.as_str());
                    !held
                        .get(&segment)
                        .is_some_and(|actions| actions.contains(&&new.job.action))
                })
                .collect()
        };
        self.total.fetch_add(fresh.len(), Ordering::Relaxed);
        jobs.extend(fresh);
    }

    /// Put a failed job back, unless the same job was queued while it ran.
    fn requeue(&self, failed: QueuedJob) {
        let mut jobs = self.jobs();
        if jobs.iter().any(|queued| {
            queued.job.table_name == failed.job.table_name
                && queued.job.segment_id == failed.job.segment_id
                && queued.job.action == failed.job.action
        }) {
            self.total.fetch_sub(1, Ordering::Relaxed);
        } else {
            jobs.push_back(failed);
        }
    }

    /// Queue the indexes a just-published segment is missing, built from the
    /// table's configuration as it is now, which may have changed while the
    /// segment sealed. A job for an index the seal failed to build, with the
    /// same configuration, counts that as its first attempt.
    ///
    /// # Errors
    /// The catalog lock is poisoned.
    pub fn submit_unbuilt(
        &self,
        catalog: &RwLock<Catalog>,
        data_dir: &Path,
        table_name: &str,
        segment_id: &str,
        failures: &[IndexFailure],
    ) -> anyhow::Result<()> {
        let jobs = missing_jobs(catalog, data_dir, table_name, |id| id == segment_id)?
            .into_iter()
            .map(|job| {
                let kind = sidecar_kind(&job.action);
                let mut queued = QueuedJob::new(job);
                if let Some(failure) = failures.iter().find(|failure| {
                    failure.kind == kind
                        && queued.job.action.config_hash() == Some(&failure.config_hash)
                }) {
                    queued.failed(failure.cause.clone(), failure.unindexable);
                }
                queued
            })
            .collect();
        self.push(jobs);
        Ok(())
    }

    /// Queue every index the table's segments are missing. For a table whose
    /// segments were just rebuilt from Iceberg, any of which may never have had
    /// a job queued.
    ///
    /// # Errors
    /// The catalog lock is poisoned.
    pub fn submit_missing(
        &self,
        catalog: &RwLock<Catalog>,
        data_dir: &Path,
        table_name: &str,
    ) -> anyhow::Result<()> {
        self.submit(missing_jobs(catalog, data_dir, table_name, |_| true)?);
        Ok(())
    }

    /// Take the first job that is due. While `draining` for a shutdown, a job
    /// that has failed stays: retrying could keep the drain from ever ending.
    fn pop_due(&self, draining: bool) -> Option<QueuedJob> {
        let mut jobs = self.jobs();
        let now = Instant::now();
        let position = jobs.iter().position(|queued| {
            !queued.unindexable && queued.not_before <= now && !(draining && queued.failures > 0)
        })?;
        jobs.remove(position)
    }

    /// Jobs queued for a table, waiting ones included.
    #[must_use]
    pub fn pending_for_table(&self, table_name: &str) -> usize {
        self.jobs()
            .iter()
            .filter(|queued| queued.job.table_name == table_name)
            .count()
    }

    /// The table's jobs that failed and wait to be tried again, and the error of
    /// the one that failed most recently.
    #[must_use]
    pub fn waiting_for_table(&self, table_name: &str) -> Option<(usize, String)> {
        self.failed_for_table(table_name, false)
    }

    /// The table's jobs that are not tried again because the data cannot be
    /// indexed, and the error of the one that failed most recently.
    #[must_use]
    pub fn unindexable_for_table(&self, table_name: &str) -> Option<(usize, String)> {
        self.failed_for_table(table_name, true)
    }

    fn failed_for_table(&self, table_name: &str, unindexable: bool) -> Option<(usize, String)> {
        let jobs = self.jobs();
        let mut count = 0;
        let mut latest: Option<(Option<Instant>, &str)> = None;
        for queued in jobs.iter().filter(|queued| {
            queued.job.table_name == table_name && queued.unindexable == unindexable
        }) {
            let Some(error) = queued.last_error.as_deref() else {
                continue;
            };
            count += 1;
            if latest.is_none_or(|(at, _)| queued.failed_at >= at) {
                latest = Some((queued.failed_at, error));
            }
        }
        let error = latest.map(|(_, error)| error.to_owned());
        drop(jobs);
        error.map(|error| (count, error))
    }

    /// Remove queued jobs that no longer apply to `catalog`, adjusting the
    /// total so the status stays consistent.
    fn retain_current(&self, catalog: &RwLock<Catalog>) {
        let mut jobs = self.jobs();
        let Ok(cat) = catalog.read() else {
            return;
        };
        // Each table's segment ids, collected once however many jobs it has.
        let mut live: HashMap<String, HashSet<&str>> = HashMap::new();
        let before = jobs.len();
        jobs.retain(|queued| {
            let job = &queued.job;
            cat.get_table(&job.table_name).is_some_and(|table| {
                action_matches(table, &job.action)
                    && live
                        .entry(job.table_name.clone())
                        .or_insert_with(|| {
                            table
                                .segments()
                                .iter()
                                .map(|segment| segment.id.as_str())
                                .collect()
                        })
                        .contains(job.segment_id.as_str())
            })
        });
        self.total.fetch_sub(before - jobs.len(), Ordering::Relaxed);
    }
}

/// Snapshot of the indexer's progress.
#[derive(Debug)]
pub struct IndexerStatus {
    /// Number of jobs still waiting in the queue.
    pub pending: usize,
    /// Number of jobs completed so far.
    pub completed: usize,
    /// Total number of jobs submitted (completed + pending + in-progress).
    pub total: usize,
}

// ---------------------------------------------------------------------------
// BackgroundIndexer
// ---------------------------------------------------------------------------

/// Runs star-tree index build/rebuild/delete jobs in a background tokio task.
///
/// Jobs are submitted via [`submit`] and processed one at a time, the first due
/// job first, by a single background loop. A job that fails is queued again with
/// a growing delay ([`retry_delay`]) for as long as its table, segment and
/// configuration are there (one whose data cannot be indexed is kept but not
/// run again, [`UnindexableData`]); it holds nothing while it waits, and other jobs run
/// meanwhile. The loop is started lazily on the first call
/// to [`start`] and runs until [`shutdown`] is called.
#[derive(Debug)]
pub struct BackgroundIndexer {
    catalog: Arc<RwLock<Catalog>>,
    provider_registry: Option<crate::ingestion::mutable_table_provider::TableProviderRegistry>,
    data_dir: PathBuf,
    queue: IndexQueue,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
    completed: Arc<AtomicUsize>,
    /// S3 object storage config. When set, index jobs whose segment Parquet
    /// lives in object storage fetch it to the local read-through cache before
    /// building (see [`process_job`]); without it, a remote segment's index
    /// build fails fast rather than reading a missing local file.
    object_store_config: Option<Arc<crate::object_storage::ObjectStorageConfig>>,
    /// The shared pool a rebuild's memory is counted in.
    memory_pool: Arc<dyn MemoryPool>,
}

impl BackgroundIndexer {
    /// Refresh active table providers through the shared snapshot publication.
    #[must_use]
    pub fn with_provider_registry(
        mut self,
        registry: crate::ingestion::mutable_table_provider::TableProviderRegistry,
    ) -> Self {
        self.provider_registry = Some(registry);
        self
    }

    /// Create a new `BackgroundIndexer` that is not yet running.
    ///
    /// Call [`start`] to spawn the background processing loop.
    pub fn new(catalog: Arc<RwLock<Catalog>>, data_dir: PathBuf) -> Self {
        Self {
            catalog,
            provider_registry: None,
            data_dir,
            queue: IndexQueue::default(),
            shutdown: Arc::new(AtomicBool::new(false)),
            handle: None,
            completed: Arc::new(AtomicUsize::new(0)),
            object_store_config: None,
            memory_pool: Arc::new(UnboundedMemoryPool::default()),
        }
    }

    /// Count what index builds hold in this shared pool.
    #[must_use]
    pub fn with_memory_pool(mut self, memory_pool: Arc<dyn MemoryPool>) -> Self {
        self.memory_pool = memory_pool;
        self
    }

    /// Attach an S3 object storage config so index jobs for S3-backed segments
    /// fetch the Parquet to the local read-through cache before building.
    #[must_use]
    pub fn with_object_store_config(
        mut self,
        config: Option<Arc<crate::object_storage::ObjectStorageConfig>>,
    ) -> Self {
        self.object_store_config = config;
        self
    }

    /// Add jobs to the processing queue and update the total counter.
    pub fn submit(&self, jobs: Vec<IndexJob>) {
        self.queue.submit(jobs);
    }

    /// A handle on this indexer's queue.
    #[must_use]
    pub fn queue(&self) -> IndexQueue {
        self.queue.clone()
    }

    /// Spawn the background processing loop if it is not already running.
    ///
    /// The loop takes the first due job, processes one at a time, and sleeps
    /// briefly when none is due. It exits when the shutdown flag is set and no
    /// job that has not failed is due (see [`Self::shutdown`]).
    pub fn start(&mut self) {
        if self.handle.is_some() {
            return;
        }

        self.shutdown.store(false, Ordering::SeqCst);

        let catalog = Arc::clone(&self.catalog);
        let data_dir = self.data_dir.clone();
        let queue = self.queue.clone();
        let shutdown = Arc::clone(&self.shutdown);
        let completed = Arc::clone(&self.completed);
        let object_store_config = self.object_store_config.clone();
        let provider_registry = self.provider_registry.clone();
        let memory_pool = Arc::clone(&self.memory_pool);

        let handle = tokio::spawn(async move {
            loop {
                let Some(mut queued) = queue.pop_due(shutdown.load(Ordering::SeqCst)) else {
                    // No job is due — check if we should shut down.
                    if shutdown.load(Ordering::SeqCst) {
                        break;
                    }
                    // Sleep briefly before polling again to avoid busy-waiting.
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    continue;
                };

                let result = run_index_job(
                    &catalog,
                    &data_dir,
                    object_store_config.as_deref(),
                    &queued.job,
                    provider_registry.as_ref(),
                    &memory_pool,
                )
                .await;
                match result {
                    Ok(()) => {
                        if queued.failures > 0 {
                            tracing::info!(
                                table = queued.job.table_name,
                                segment = queued.job.segment_id,
                                failures = queued.failures,
                                "index job succeeded after failing"
                            );
                        }
                        completed.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(error) if job_is_current(&catalog, &queued.job) => {
                        let unindexable = error.is::<UnindexableData>();
                        queued.failed(format!("{error:#}"), unindexable);
                        log_failed_job(&queued);
                        queue.requeue(queued);
                    }
                    Err(error) => {
                        tracing::info!(
                            table = queued.job.table_name,
                            segment = queued.job.segment_id,
                            "dropped a failed index job that no longer applies: {error:#}"
                        );
                        completed.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        });

        self.handle = Some(handle);
    }

    /// Signal the background loop to stop and wait for it to finish.
    ///
    /// The loop runs the queued jobs that have not failed before it exits. A
    /// job that has failed is discarded; the next start queues its segment
    /// again.
    pub async fn shutdown(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);

        if let Some(handle) = self.handle.take() {
            // Await the background task. If it panicked, log but don't
            // propagate — shutdown should be best-effort.
            if let Err(e) = handle.await {
                eprintln!("Warning: background indexer task panicked during shutdown: {e}");
            }
        }
    }

    /// Take ownership of the background task's `JoinHandle`, if running.
    ///
    /// After calling this, the caller is responsible for awaiting the handle
    /// (e.g. for health monitoring). [`shutdown`] will no longer be able to
    /// await the task, so the caller must ensure the task is monitored
    /// externally.
    pub const fn take_handle(&mut self) -> Option<JoinHandle<()>> {
        self.handle.take()
    }

    /// Return a snapshot of the indexer's current progress.
    pub fn status(&self) -> IndexerStatus {
        let pending = self.queue.jobs().len();
        let completed = self.completed.load(Ordering::Relaxed);
        let total = self.queue.total.load(Ordering::Relaxed);

        IndexerStatus {
            pending,
            completed,
            total,
        }
    }

    /// Count pending jobs for a specific table in the queue.
    pub fn pending_for_table(&self, table_name: &str) -> usize {
        self.queue.pending_for_table(table_name)
    }

    /// Remove queued jobs that no longer apply: the table or segment is gone,
    /// or the index configuration they were queued for has changed. A job
    /// waiting to be retried would otherwise stay, with its error, until it
    /// fell due. Call after anything that drops a table or changes its
    /// configuration.
    pub fn cancel_stale_jobs(&self) {
        self.queue.retain_current(&self.catalog);
    }
}

/// Whether the job's table, segment and configuration are all still there.
fn job_is_current(catalog: &RwLock<Catalog>, job: &IndexJob) -> bool {
    let Ok(cat) = catalog.read() else {
        return false;
    };
    cat.get_table(&job.table_name).is_some_and(|table| {
        action_matches(table, &job.action)
            && table
                .segments()
                .iter()
                .any(|segment| segment.id == job.segment_id)
    })
}

/// A job's first failure is an error; repeats are logged at debug level, so a
/// cause that stays does not flood the log. `.index <table> status` shows it.
fn log_failed_job(queued: &QueuedJob) {
    let IndexJob {
        table_name,
        segment_id,
        ..
    } = &queued.job;
    let error = queued.last_error.as_deref().unwrap_or_default();
    if queued.unindexable {
        tracing::error!(
            table = table_name,
            segment = segment_id,
            "index job failed and will not be retried: {error}"
        );
    } else if queued.failures == 1 {
        tracing::error!(
            table = table_name,
            segment = segment_id,
            "index job failed and will be retried: {error}"
        );
    } else {
        tracing::debug!(
            table = table_name,
            segment = segment_id,
            failures = queued.failures,
            "index job failed again: {error}"
        );
    }
}

// ---------------------------------------------------------------------------
// Job processing
// ---------------------------------------------------------------------------

/// A build reads exactly the immutable data file the catalog holds for the job.
struct IndexSource {
    table: crate::catalog::TableMetadata,
    segment: crate::catalog::SegmentMetadata,
}

impl IndexSource {
    fn capture(catalog: &RwLock<Catalog>, job: &IndexJob) -> anyhow::Result<Self> {
        let cat = catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?;
        let table = cat
            .get_table(&job.table_name)
            .context("index table missing")?
            .clone();
        let segment = table
            .segments()
            .iter()
            .find(|segment| segment.id == job.segment_id)
            .context("index segment missing")?
            .clone();
        drop(cat);
        Ok(Self { table, segment })
    }

    fn matches(&self, table: &crate::catalog::TableMetadata, job: &IndexJob) -> bool {
        if table.table_uuid() != self.table.table_uuid()
            || table.transform_configs() != self.table.transform_configs()
            || table.sorted_column() != self.table.sorted_column()
            || table.no_dictionary_columns() != self.table.no_dictionary_columns()
            || !action_matches(table, &job.action)
        {
            return false;
        }
        let Some(segment) = table
            .segments()
            .iter()
            .find(|segment| segment.id == job.segment_id)
        else {
            return false;
        };
        segment.parquet_location == self.segment.parquet_location
    }
}

fn action_matches(table: &crate::catalog::TableMetadata, action: &IndexAction) -> bool {
    match action {
        IndexAction::StarTree {
            config,
            config_hash,
        } => table.star_tree_config() == Some(config) && config.config_hash() == *config_hash,
        IndexAction::DeleteStarTree => table.star_tree_config().is_none(),
        IndexAction::InvertedIndex {
            columns,
            config_hash,
        } => {
            table.inverted_index_columns() == Some(columns.as_slice())
                && crate::catalog::compute_inverted_index_hash(columns) == *config_hash
        }
        IndexAction::RangeIndex {
            columns,
            config_hash,
        } => {
            table.range_index_columns() == Some(columns.as_slice())
                && crate::catalog::compute_range_index_hash(columns) == *config_hash
        }
    }
}

async fn run_index_job(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
    job: &IndexJob,
    provider_registry: Option<&crate::ingestion::mutable_table_provider::TableProviderRegistry>,
    memory_pool: &Arc<dyn MemoryPool>,
) -> anyhow::Result<()> {
    if matches!(job.action, IndexAction::DeleteStarTree) {
        let catalog = Arc::clone(catalog);
        let job = job.clone();
        let providers = provider_registry.cloned();
        return tokio::task::spawn_blocking(move || {
            clear_deleted_star_tree(&catalog, &job, providers.as_ref())
        })
        .await
        .context("index removal panicked")?;
    }
    let directory = data_dir
        .join("tables")
        .join(&job.table_name)
        .join(&job.segment_id);
    // The blocking task owns all publication guards; none cross an await.
    let capture_catalog = Arc::clone(catalog);
    let capture_job = job.clone();
    let source =
        tokio::task::spawn_blocking(move || IndexSource::capture(&capture_catalog, &capture_job))
            .await
            .context("index source capture panicked")??;
    if !action_matches(&source.table, &job.action) {
        return Ok(());
    }
    let generation = crate::index_state::next_generation(
        &directory,
        sidecar_kind(&job.action),
        &source.segment.indexes,
    )?;
    let staging = IndexStaging::new_in(&data_dir.join(INDEX_BUILD_DIR))?;
    // The rebuild of a segment's index has to finish, so it is counted and
    // never refused.
    let memory = BuildMemory::counted(memory_pool);
    let batches = load_index_source_batches(&source, object_store_config, &job.action).await?;
    let build_job = job.clone();
    let build_table = source.table.clone();
    let (staging, index_size) = tokio::task::spawn_blocking(move || {
        let size = build_staged_index(
            staging.path(),
            &build_job.action,
            &build_table,
            batches,
            generation,
            &memory,
        )?;
        Ok::<_, anyhow::Error>((staging, size))
    })
    .await
    .context("index build panicked")??;
    let attach_catalog = Arc::clone(catalog);
    let attach_job = job.clone();
    let attach_directory = directory.clone();
    let providers = provider_registry.cloned();
    let attached = tokio::task::spawn_blocking(move || {
        // Cancellation of the async waiter must not remove rollback files
        // while the publication worker is still using them.
        let staging_owner = staging;
        attach_staged_index(
            &attach_catalog,
            &attach_directory,
            staging_owner.path(),
            &attach_job,
            &source,
            IndexAttachOptions {
                index_size,
                generation,
                provider_registry: providers.as_ref(),
            },
        )
    })
    .await
    .context("index attachment panicked")??;
    if !attached {
        tracing::info!(
            table = job.table_name,
            segment = job.segment_id,
            "discarded stale index build; current generation is unchanged"
        );
    }
    Ok(())
}

fn clear_deleted_star_tree(
    catalog: &Arc<RwLock<Catalog>>,
    job: &IndexJob,
    providers: Option<&crate::ingestion::mutable_table_provider::TableProviderRegistry>,
) -> anyhow::Result<()> {
    let provider = providers.and_then(|registry| {
        crate::ingestion::mutable_table_provider::get_table_provider(registry, &job.table_name)
    });
    let change = || -> anyhow::Result<()> {
        let mut cat = catalog
            .write()
            .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?;
        let table = cat
            .get_table(&job.table_name)
            .context("index table missing")?;
        if !action_matches(table, &job.action) {
            return Ok(());
        }
        anyhow::ensure!(
            table
                .segments()
                .iter()
                .any(|segment| segment.id == job.segment_id),
            "index segment missing"
        );
        cat.set_segment_index(
            &job.table_name,
            &job.segment_id,
            SidecarKind::StarTree,
            None,
        )?;
        // Clear the record only. The files stay for the startup sweep because
        // no path deletes index files at runtime: a query may have resolved the
        // name without loading it yet, and DROP deletes the whole directory.
        drop(cat);
        Ok(())
    };
    if let Some(provider) = provider.as_ref() {
        provider.with_publication(catalog, &job.table_name, change)?;
    } else {
        change()?;
    }
    // Managed artifacts remain with their owning generation until retirement.
    Ok(())
}

async fn load_index_source_batches(
    source: &IndexSource,
    object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
    action: &IndexAction,
) -> anyhow::Result<Vec<datafusion::arrow::record_batch::RecordBatch>> {
    if matches!(action, IndexAction::DeleteStarTree) {
        return Ok(Vec::new());
    }
    let batches = if let Some(path) = source.segment.local_parquet_path() {
        tokio::task::spawn_blocking(move || {
            read_segment_batches_from_path(&path).map(|(_, batches)| batches)
        })
        .await
        .context("index data read panicked")??
    } else {
        let config =
            object_store_config.context("remote index job requires object storage config")?;
        crate::object_storage::read_record_batches(config, &source.segment.parquet_location, None)
            .await?
            .1
    };
    // Iceberg stores some types wider than the table declares them. An index
    // records the types it was built from, so build from the table's. Each
    // original is released as its copy is made.
    crate::blocking::in_place(|| {
        batches
            .into_iter()
            .map(|batch| crate::iceberg_schema::cast_batch_to_schema(&batch, source.table.schema()))
            .collect()
    })
}

fn build_staged_index(
    directory: &Path,
    action: &IndexAction,
    table: &crate::catalog::TableMetadata,
    batches: Vec<datafusion::arrow::record_batch::RecordBatch>,
    generation: u64,
    memory: &BuildMemory,
) -> anyhow::Result<Option<u64>> {
    match action {
        IndexAction::StarTree { config, .. } => {
            let filename = SidecarKind::StarTree.file_name(None, generation);
            crate::segment::build_star_tree_from_batches(
                directory,
                batches,
                config,
                table.transform_configs(),
                &filename,
                directory,
                memory,
            )
            .map(Some)
        }
        IndexAction::InvertedIndex { columns, .. } => {
            let schema = batches
                .first()
                .context("inverted source has no batches")?
                .schema();
            for column in columns {
                schema
                    .index_of(column)
                    .with_context(|| format!("inverted column {column} absent from source"))?;
            }
            inverted_index::build_and_write(
                directory,
                &batches,
                columns,
                &SidecarKind::Inverted.file_name(None, generation),
            )?;
            Ok(None)
        }
        IndexAction::RangeIndex { columns, .. } => {
            crate::ingestion::flush::build_range_indexes_from_batches(
                &batches, directory, columns, generation,
            )?;
            Ok(None)
        }
        IndexAction::DeleteStarTree => Ok(None),
    }
}

/// The index kind a job builds.
const fn sidecar_kind(action: &IndexAction) -> SidecarKind {
    match action {
        IndexAction::StarTree { .. } | IndexAction::DeleteStarTree => SidecarKind::StarTree,
        IndexAction::InvertedIndex { .. } => SidecarKind::Inverted,
        IndexAction::RangeIndex { .. } => SidecarKind::Range,
    }
}

/// The columns a job's sidecars are named for (range indexes need them).
fn action_columns(action: &IndexAction) -> &[String] {
    match action {
        IndexAction::RangeIndex { columns, .. } => columns,
        IndexAction::StarTree { .. }
        | IndexAction::InvertedIndex { .. }
        | IndexAction::DeleteStarTree => &[],
    }
}

/// The index kind a job builds and the state to record for it once built.
fn built_index(
    action: &IndexAction,
    index_size: Option<u64>,
    generation: u64,
    files: Vec<String>,
) -> (SidecarKind, Option<IndexState>) {
    match action {
        IndexAction::StarTree { config_hash, .. } => (
            SidecarKind::StarTree,
            Some(IndexState::built_now(
                config_hash.clone(),
                index_size,
                generation,
                files,
            )),
        ),
        IndexAction::DeleteStarTree => (SidecarKind::StarTree, None),
        IndexAction::InvertedIndex { config_hash, .. } => (
            SidecarKind::Inverted,
            Some(IndexState::built_now(
                config_hash.clone(),
                None,
                generation,
                files,
            )),
        ),
        IndexAction::RangeIndex { config_hash, .. } => (
            SidecarKind::Range,
            Some(IndexState::built_now(
                config_hash.clone(),
                None,
                generation,
                files,
            )),
        ),
    }
}

/// Remove files published by a failed attachment. They were never recorded, so
/// no reader can hold them; the next rebuild reuses a fresh generation.
fn remove_published_files(directory: &Path, filenames: &[String]) -> anyhow::Result<()> {
    for filename in filenames {
        let path = directory.join(filename);
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("remove unpublished index file {}", path.display()));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
thread_local! { static INDEX_PUBLICATION_CRASH: std::cell::Cell<u8> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
fn index_publication_checkpoint(stage: u8) {
    INDEX_PUBLICATION_CRASH.with(|point| {
        assert_ne!(
            point.get(),
            stage,
            "simulated process interruption at index publication stage {stage}"
        );
    });
}

/// Publish a staged generation under names it has never used before.
///
/// The whole set is validated first; each file is then renamed into place. A new
/// generation never overwrites a file a reader may have resolved, so there is no
/// backup or restore step: a failure removes only the files this call published.
fn promote_index_files(
    directory: &Path,
    staging: &Path,
    filenames: &[String],
) -> anyhow::Result<Vec<String>> {
    for filename in filenames {
        anyhow::ensure!(
            staging.join(filename).is_file(),
            "missing staged index artifact {filename}"
        );
        anyhow::ensure!(
            !directory.join(filename).exists(),
            "refusing to overwrite published index artifact {filename}"
        );
    }
    let mut promoted = Vec::new();
    for filename in filenames {
        if let Err(error) = std::fs::rename(staging.join(filename), directory.join(filename)) {
            remove_published_files(directory, &promoted)?;
            return Err(error).context("publish staged index artifact");
        }
        #[cfg(test)]
        index_publication_checkpoint(1);
        promoted.push(filename.clone());
    }
    if !promoted.is_empty()
        && let Err(error) =
            std::fs::File::open(directory).and_then(|directory| directory.sync_all())
    {
        remove_published_files(directory, &promoted)?;
        return Err(error).context("sync published index artifacts before catalog commit");
    }
    Ok(promoted)
}

#[derive(Clone, Copy, Default)]
struct IndexAttachOptions<'a> {
    index_size: Option<u64>,
    generation: u64,
    provider_registry: Option<&'a crate::ingestion::mutable_table_provider::TableProviderRegistry>,
}

fn attach_staged_index(
    catalog: &Arc<RwLock<Catalog>>,
    directory: &Path,
    staging: &Path,
    job: &IndexJob,
    source: &IndexSource,
    options: IndexAttachOptions<'_>,
) -> anyhow::Result<bool> {
    let IndexAttachOptions {
        index_size,
        generation,
        provider_registry,
    } = options;
    let provider = provider_registry.and_then(|registry| {
        crate::ingestion::mutable_table_provider::get_table_provider(registry, &job.table_name)
    });
    let change = || -> anyhow::Result<bool> {
        let mut cat = catalog
            .write()
            .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?;
        let Some(table) = cat.get_table(&job.table_name).cloned() else {
            return Ok(false);
        };
        if !source.matches(&table, job) {
            return Ok(false);
        }
        let kind = sidecar_kind(&job.action);
        let filenames = kind.file_names(action_columns(&job.action), generation);
        let (kind, state) = built_index(&job.action, index_size, generation, filenames.clone());
        // Consume the generation durably before any file gets its new name: a
        // crash after the rename must not make the next build reuse it, even if
        // the startup sweep later removes the unrecorded file.
        // A seal that could not create the segment's directory left none. It is
        // created only here, under the catalog lock, so no DROP is undone.
        std::fs::create_dir_all(directory)
            .with_context(|| format!("create segment directory {}", directory.display()))?;
        cat.advance_segment_index_generation(&job.table_name, &job.segment_id, kind, generation)?;
        let promoted = promote_index_files(directory, staging, &filenames)?;
        if let Err(error) = cat.set_segment_index(&job.table_name, &job.segment_id, kind, state) {
            remove_published_files(directory, &promoted)?;
            return Err(error).context("publish index record");
        }
        drop(cat);
        Ok(true)
    };
    provider.as_ref().map_or_else(change, |provider| {
        provider.with_publication(catalog, &job.table_name, change)
    })
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn read_segment_batches_from_path(
    parquet_path: &Path,
) -> anyhow::Result<(
    datafusion::arrow::datatypes::SchemaRef,
    Vec<datafusion::arrow::record_batch::RecordBatch>,
)> {
    let file = std::fs::File::open(parquet_path)
        .with_context(|| format!("failed to open Parquet file: {}", parquet_path.display()))?;

    let reader_builder = ParquetRecordBatchReaderBuilder::try_new(file).with_context(|| {
        format!(
            "failed to create Parquet reader: {}",
            parquet_path.display()
        )
    })?;

    let schema = reader_builder.schema().clone();
    let reader = reader_builder
        .build()
        .with_context(|| format!("failed to build Parquet reader: {}", parquet_path.display()))?;

    let mut batches = Vec::new();
    for batch_result in reader {
        let batch = batch_result
            .with_context(|| format!("failed to read batch from: {}", parquet_path.display()))?;
        batches.push(batch);
    }

    Ok((schema, batches))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// Helper: create a `BackgroundIndexer` with a temporary catalog.
    fn create_test_indexer(data_dir: &std::path::Path) -> BackgroundIndexer {
        let catalog = Catalog::new(data_dir);
        let catalog_arc = Arc::new(RwLock::new(catalog));
        BackgroundIndexer::new(catalog_arc, data_dir.to_path_buf())
    }

    /// Helper: create an `IndexJob` for testing (does not need real files).
    fn test_job(table_name: &str, segment_id: &str, action: IndexAction) -> IndexJob {
        IndexJob {
            table_name: table_name.to_owned(),
            segment_id: segment_id.to_owned(),
            action,
        }
    }

    /// Convenience: create a star-tree build action for tests.
    fn star_tree_build_action() -> IndexAction {
        IndexAction::StarTree {
            config: StarTreeConfig {
                dimensions_split_order: vec!["dim".to_owned()],
                metric_aggregations: vec![crate::star_tree::config::MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![crate::star_tree::config::AggregationFunction::Count],
                }],
                max_leaf_records: 10_000,
            },
            config_hash: "test_hash_abc".to_owned(),
        }
    }

    // -- submit and status tests --

    #[test]
    fn submit_empty_vec_does_not_change_status() {
        let tmp = tempfile::TempDir::new().expect("should create temp dir");
        let indexer = create_test_indexer(tmp.path());

        indexer.submit(vec![]);

        let status = indexer.status();
        assert_eq!(status.pending, 0, "pending should be 0 after empty submit");
        assert_eq!(
            status.completed, 0,
            "completed should be 0 after empty submit"
        );
        assert_eq!(status.total, 0, "total should be 0 after empty submit");
    }

    #[test]
    fn submit_updates_pending_and_total() {
        let tmp = tempfile::TempDir::new().expect("should create temp dir");
        let indexer = create_test_indexer(tmp.path());

        indexer.submit(vec![
            test_job("t1", "seg1", star_tree_build_action()),
            test_job("t1", "seg2", star_tree_build_action()),
        ]);

        let status = indexer.status();
        assert_eq!(
            status.pending, 2,
            "pending should be 2 after submitting 2 jobs"
        );
        assert_eq!(
            status.completed, 0,
            "completed should be 0 before processing"
        );
        assert_eq!(status.total, 2, "total should be 2 after submitting 2 jobs");
    }

    #[test]
    fn multiple_submits_accumulate() {
        let tmp = tempfile::TempDir::new().expect("should create temp dir");
        let indexer = create_test_indexer(tmp.path());

        indexer.submit(vec![test_job("t1", "seg1", star_tree_build_action())]);
        indexer.submit(vec![
            test_job("t1", "seg2", star_tree_build_action()),
            test_job("t2", "seg3", IndexAction::DeleteStarTree),
        ]);

        let status = indexer.status();
        assert_eq!(
            status.pending, 3,
            "pending should accumulate across submits"
        );
        assert_eq!(status.total, 3, "total should accumulate across submits");
    }

    // -- cancel_stale_jobs --

    #[test]
    fn stale_jobs_are_removed_and_current_ones_kept() {
        let tmp = tempfile::TempDir::new().expect("should create temp dir");
        let indexer = create_test_indexer(tmp.path());
        {
            let mut cat = indexer.catalog.write().expect("write lock");
            cat.create_table(
                "events",
                Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            )
            .expect("create table");
            cat.add_segment(
                "events",
                crate::catalog::SegmentMetadata {
                    id: "seg1".to_owned(),
                    row_count: 1,
                    size_bytes: 1,
                    parquet_location: "data.parquet".to_owned(),
                    indexes: crate::index_state::SegmentIndexes::default(),
                },
            )
            .expect("add segment");
        }

        indexer.submit(vec![
            test_job("events", "seg1", IndexAction::DeleteStarTree),
            test_job("events", "gone", IndexAction::DeleteStarTree),
            test_job("dropped", "seg1", IndexAction::DeleteStarTree),
            test_job("events", "seg1", star_tree_build_action()),
        ]);
        indexer.cancel_stale_jobs();

        let status = indexer.status();
        assert_eq!((status.pending, status.total), (1, 1));
        assert_eq!(indexer.pending_for_table("events"), 1);
    }

    // -- queue --

    #[test]
    fn a_job_is_queued_once() {
        let tmp = tempfile::TempDir::new().expect("should create temp dir");
        let indexer = create_test_indexer(tmp.path());
        let job = test_job("events", "seg1", star_tree_build_action());

        indexer.submit(vec![job.clone()]);
        indexer.submit(vec![
            job,
            test_job("events", "seg1", IndexAction::DeleteStarTree),
        ]);

        let status = indexer.status();
        assert_eq!((status.pending, status.total), (2, 2));
    }

    #[test]
    fn a_shutdown_drain_leaves_a_failed_job() {
        let queue = IndexQueue::default();
        queue.submit(vec![test_job("events", "seg1", star_tree_build_action())]);
        let mut failed = queue.pop_due(false).expect("a new job is due");
        failed.failed("disk full".to_owned(), false);
        failed.not_before = Instant::now();
        queue.requeue(failed);

        assert!(queue.pop_due(true).is_none());
        assert!(queue.pop_due(false).is_some());
    }

    #[test]
    fn a_job_whose_data_cannot_be_indexed_is_kept_and_never_due() {
        let queue = IndexQueue::default();
        queue.submit(vec![test_job("events", "seg1", star_tree_build_action())]);
        let mut failed = queue.pop_due(false).expect("a new job is due");
        failed.failed("value too large".to_owned(), true);
        failed.not_before = Instant::now();
        queue.requeue(failed);

        assert!(queue.pop_due(false).is_none());
        assert_eq!(queue.pending_for_table("events"), 1);
        assert!(queue.waiting_for_table("events").is_none());
        assert_eq!(
            queue.unindexable_for_table("events"),
            Some((1, "value too large".to_owned()))
        );
    }

    #[test]
    fn a_seal_marks_only_the_job_of_the_configuration_it_built_with() {
        let (temp, catalog, _directory, job) = staged_inverted_fixture();
        let submitted = |failures: &[IndexFailure]| {
            let queue = IndexQueue::default();
            queue
                .submit_unbuilt(&catalog, temp.path(), "cities", "seg1", failures)
                .expect("queue");
            queue
        };
        let failure = |config_hash: &str| IndexFailure {
            kind: SidecarKind::Inverted,
            cause: "too large".to_owned(),
            unindexable: true,
            config_hash: config_hash.to_owned(),
        };

        let current = job.action.config_hash().expect("a build job");
        assert!(
            submitted(&[failure(current)])
                .unindexable_for_table("cities")
                .is_some()
        );
        // The configuration changed during the seal: whether it failed with the
        // old one or succeeded, the new one's index has not been tried.
        for failures in [vec![failure("an older configuration")], Vec::new()] {
            let queue = submitted(&failures);
            assert_eq!(queue.pop_due(false).expect("due at once").failures, 0);
        }
    }

    #[test]
    fn an_empty_column_list_queues_no_build() {
        let (temp, catalog, _directory, _job) = staged_inverted_fixture();
        catalog
            .write()
            .expect("catalog")
            .apply_config("cities", |s| {
                s.inverted_columns = Some(Vec::new());
                s.range_columns = Some(Vec::new());
            })
            .expect("configure empty lists");
        let queue = IndexQueue::default();
        queue
            .submit_unbuilt(&catalog, temp.path(), "cities", "seg1", &[])
            .expect("queue");
        assert_eq!(queue.pending_for_table("cities"), 0);
    }

    // -- shutdown tests --

    #[tokio::test]
    async fn shutdown_without_start_is_no_op() {
        let tmp = tempfile::TempDir::new().expect("should create temp dir");
        let mut indexer = create_test_indexer(tmp.path());

        // Should not panic or hang.
        indexer.shutdown().await;
    }

    #[tokio::test]
    async fn start_and_shutdown_with_empty_queue() {
        let tmp = tempfile::TempDir::new().expect("should create temp dir");
        let mut indexer = create_test_indexer(tmp.path());

        indexer.start();
        // Give the loop a moment to start polling.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        indexer.shutdown().await;

        // After shutdown, the handle should be consumed.
        assert!(
            indexer.handle.is_none(),
            "handle should be None after shutdown"
        );
    }

    #[tokio::test]
    async fn start_is_idempotent() {
        let tmp = tempfile::TempDir::new().expect("should create temp dir");
        let mut indexer = create_test_indexer(tmp.path());

        indexer.start();
        indexer.start(); // Should be a no-op since handle already exists.

        indexer.shutdown().await;
    }

    #[tokio::test]
    async fn completed_counter_increments_after_processing_delete_job() {
        let tmp = tempfile::TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Set up a catalog with a table and segment so the delete job can
        // clear the segment index metadata.
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new(
                "id",
                datafusion::arrow::datatypes::DataType::Int64,
                false,
            ),
        ]));
        let catalog = Catalog::new(data_dir);
        let catalog_arc = Arc::new(RwLock::new(catalog));
        {
            let mut cat = catalog_arc.write().expect("write lock");
            cat.create_table("test_table", schema)
                .expect("create table");
            cat.add_segment(
                "test_table",
                crate::catalog::SegmentMetadata {
                    id: "seg1".to_owned(),
                    row_count: 100,
                    size_bytes: 5000,
                    parquet_location: data_dir
                        .join("tables/test_table/seg1/data.parquet")
                        .to_string_lossy()
                        .into_owned(),
                    indexes: Default::default(),
                },
            )
            .expect("add segment");
        }

        // Create the segment directory (delete job needs it to exist).
        let seg_dir = data_dir.join("tables").join("test_table").join("seg1");
        std::fs::create_dir_all(&seg_dir).expect("create segment dir");

        let mut indexer = BackgroundIndexer::new(Arc::clone(&catalog_arc), data_dir.to_path_buf());

        indexer.submit(vec![test_job(
            "test_table",
            "seg1",
            IndexAction::DeleteStarTree,
        )]);
        indexer.start();

        // Wait for the job to be processed.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let status = indexer.status();
            if status.completed >= 1 {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!(
                    "timed out waiting for job completion (completed={})",
                    status.completed
                );
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }

        indexer.shutdown().await;

        let status = indexer.status();
        assert_eq!(
            status.completed, 1,
            "completed should be 1 after processing"
        );
        assert_eq!(status.pending, 0, "pending should be 0 after processing");
        assert_eq!(status.total, 1, "total should remain 1");
    }

    // -- Inverted index rebuild tests --

    /// Helper: write a Parquet file with string columns for inverted index tests.
    fn write_test_parquet_with_strings(path: &std::path::Path) {
        use datafusion::arrow::array::StringArray;
        use datafusion::arrow::record_batch::RecordBatch;

        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create parent dirs");
        }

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
                "population",
                datafusion::arrow::datatypes::DataType::Int64,
                false,
            ),
        ]));

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["NYC", "LA", "Berlin"])),
                Arc::new(StringArray::from(vec!["US", "US", "DE"])),
                Arc::new(datafusion::arrow::array::Int64Array::from(vec![
                    8_000_000, 4_000_000, 3_700_000,
                ])),
            ],
        )
        .expect("create test batch");

        let file = std::fs::File::create(path).expect("create parquet file");
        let mut writer = datafusion::parquet::arrow::ArrowWriter::try_new(file, schema, None)
            .expect("create writer");
        writer.write(&batch).expect("write batch");
        writer.close().expect("close writer");
    }

    #[tokio::test]
    async fn inverted_index_rebuild_creates_index_file() {
        let tmp = tempfile::TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        // Set up catalog with a table and segment.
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
                "population",
                datafusion::arrow::datatypes::DataType::Int64,
                false,
            ),
        ]));

        let catalog = Catalog::new(data_dir);
        let catalog_arc = Arc::new(RwLock::new(catalog));
        {
            let mut cat = catalog_arc.write().expect("write lock");
            cat.create_table("cities", schema).expect("create table");
            cat.add_segment(
                "cities",
                crate::catalog::SegmentMetadata {
                    id: "seg1".to_owned(),
                    row_count: 3,
                    size_bytes: 5000,
                    parquet_location: data_dir
                        .join("tables/cities/seg1/data.parquet")
                        .to_string_lossy()
                        .into_owned(),
                    indexes: Default::default(),
                },
            )
            .expect("add segment");
        }

        // Write a Parquet file in the segment directory.
        let seg_dir = data_dir.join("tables").join("cities").join("seg1");
        write_test_parquet_with_strings(&seg_dir.join("data.parquet"));

        // Submit an inverted index build job.
        let columns = vec!["city".to_owned(), "country".to_owned()];
        let config_hash = crate::catalog::compute_inverted_index_hash(&columns);
        catalog_arc
            .write()
            .expect("catalog")
            .apply_config("cities", |s| s.inverted_columns = Some(columns.clone()))
            .expect("configure inverted");

        let mut indexer = BackgroundIndexer::new(Arc::clone(&catalog_arc), data_dir.to_path_buf());
        indexer.submit(vec![IndexJob {
            table_name: "cities".to_owned(),
            segment_id: "seg1".to_owned(),
            action: IndexAction::InvertedIndex {
                columns,
                config_hash: config_hash.clone(),
            },
        }]);
        indexer.start();

        // Wait for the job to complete.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let status = indexer.status();
            if status.completed >= 1 {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("timed out waiting for inverted index job");
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        indexer.shutdown().await;

        // Verify the recorded inverted index file was created.
        let recorded = crate::index_state::IndexRecord::read(&seg_dir)
            .expect("read index record")
            .expect("index record written with the index")
            .indexes
            .inverted
            .expect("inverted index recorded");
        let idx_path = seg_dir.join(&recorded.files[0]);
        assert!(
            idx_path.exists(),
            "the recorded inverted index should exist after the build job"
        );

        // Verify the catalog was updated with the hash.
        let cat = catalog_arc.read().expect("read lock");
        let table = cat.get_table("cities").expect("table should exist");
        let seg = table
            .segments()
            .iter()
            .find(|s| s.id == "seg1")
            .expect("segment should exist");
        assert_eq!(
            seg.indexes.config_hash(SidecarKind::Inverted),
            Some(config_hash.as_str()),
            "catalog should have the inverted index config hash"
        );
        // The same state is recorded beside the index files, where a restart
        // finds it.
        let record = crate::index_state::IndexRecord::read(
            &data_dir.join("tables").join("cities").join("seg1"),
        )
        .expect("read index record")
        .expect("index record written with the index");
        assert_eq!(&record.indexes, &seg.indexes);

        // Verify the index is readable and contains expected data.
        let mut file = std::fs::File::open(&idx_path).expect("open inverted.idx");
        let index = crate::inverted_index::InvertedIndex::read_from(&mut file).expect("read index");
        let nyc = index.lookup("city", "NYC");
        assert!(nyc.is_some(), "inverted index should contain city=NYC");
    }

    #[tokio::test]
    async fn no_rebuild_when_hash_matches() {
        let tmp = tempfile::TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new(
                "city",
                datafusion::arrow::datatypes::DataType::Utf8,
                false,
            ),
        ]));

        let columns = vec!["city".to_owned()];
        let config_hash = crate::catalog::compute_inverted_index_hash(&columns);

        let catalog = Catalog::new(data_dir);
        let catalog_arc = Arc::new(RwLock::new(catalog));
        {
            let mut cat = catalog_arc.write().expect("write lock");
            cat.create_table("test", schema).expect("create table");
            // Segment already has a matching inverted_index_hash.
            cat.add_segment(
                "test",
                crate::catalog::SegmentMetadata {
                    id: "seg1".to_owned(),
                    row_count: 3,
                    size_bytes: 5000,
                    parquet_location: data_dir
                        .join("tables/test/seg1/data.parquet")
                        .to_string_lossy()
                        .into_owned(),
                    indexes: crate::index_state::SegmentIndexes {
                        inverted: Some(IndexState::built_now(
                            config_hash.clone(),
                            None,
                            1,
                            vec![SidecarKind::Inverted.file_name(None, 1)],
                        )),
                        ..Default::default()
                    },
                },
            )
            .expect("add segment");
        }

        // The segment already has a matching hash — no job should be needed.
        // This tests the detection logic in recover_indexes, but we can verify
        // it by checking that a hash comparison works correctly.
        let seg = {
            let cat = catalog_arc.read().expect("read lock");
            let table = cat.get_table("test").expect("table");
            table.segments()[0].clone()
        };

        let needs_rebuild = match seg.indexes.config_hash(SidecarKind::Inverted) {
            None => true,
            Some(existing) => existing != config_hash,
        };

        assert!(
            !needs_rebuild,
            "segment with matching inverted_index_hash should NOT need rebuild"
        );
    }

    #[test]
    fn config_hash_change_detected() {
        let columns_a = vec!["city".to_owned()];
        let columns_b = vec!["city".to_owned(), "country".to_owned()];

        let hash_a = crate::catalog::compute_inverted_index_hash(&columns_a);
        let hash_b = crate::catalog::compute_inverted_index_hash(&columns_b);

        assert_ne!(
            hash_a, hash_b,
            "different column lists should produce different hashes"
        );

        // Same columns in different order should produce the same hash.
        let columns_c = vec!["country".to_owned(), "city".to_owned()];
        let hash_c = crate::catalog::compute_inverted_index_hash(&columns_c);
        assert_eq!(
            hash_b, hash_c,
            "same columns in different order should produce same hash"
        );
    }

    fn staged_inverted_fixture() -> (tempfile::TempDir, Arc<RwLock<Catalog>>, PathBuf, IndexJob) {
        let temp = tempfile::TempDir::new().expect("temporary directory");
        let directory = temp.path().join("tables/cities/seg1");
        write_test_parquet_with_strings(&directory.join("data.parquet"));
        let (schema, _) = read_segment_batches_from_path(&directory.join("data.parquet"))
            .expect("fixture schema");
        let mut catalog = Catalog::new(temp.path());
        catalog.create_table("cities", schema).expect("table");
        let columns = vec!["city".to_owned(), "country".to_owned()];
        catalog
            .apply_config("cities", |s| s.inverted_columns = Some(columns.clone()))
            .expect("configure inverted");
        catalog
            .add_segment(
                "cities",
                crate::catalog::SegmentMetadata {
                    id: "seg1".to_owned(),
                    row_count: 3,
                    size_bytes: 5000,
                    parquet_location: temp
                        .path()
                        .join("tables/cities/seg1/data.parquet")
                        .to_string_lossy()
                        .into_owned(),
                    indexes: Default::default(),
                },
            )
            .expect("segment");
        let config_hash = crate::catalog::compute_inverted_index_hash(&columns);
        let job = test_job(
            "cities",
            "seg1",
            IndexAction::InvertedIndex {
                columns,
                config_hash,
            },
        );
        (temp, Arc::new(RwLock::new(catalog)), directory, job)
    }

    fn stage_inverted_fixture(
        directory: &Path,
        source: &IndexSource,
        job: &IndexJob,
        generation: u64,
    ) -> tempfile::TempDir {
        let staging = tempfile::TempDir::new_in(directory.parent().expect("table directory"))
            .expect("staging");
        let (_, batches) = read_segment_batches_from_path(
            &source.segment.local_parquet_path().expect("local source"),
        )
        .expect("source rows");
        build_staged_index(
            staging.path(),
            &job.action,
            &source.table,
            batches,
            generation,
            &BuildMemory::unbounded(),
        )
        .expect("build staged index");
        staging
    }

    #[test]
    fn changed_config_rejects_staged_index_without_stamping_hash() {
        let (_temp, catalog, directory, job) = staged_inverted_fixture();
        let source = IndexSource::capture(&catalog, &job).expect("pin source");
        let staging = stage_inverted_fixture(&directory, &source, &job, 1);
        catalog
            .write()
            .expect("catalog")
            .apply_config("cities", |s| {
                s.inverted_columns = Some(vec!["country".to_owned()])
            })
            .expect("change config");
        assert!(
            !attach_staged_index(
                &catalog,
                &directory,
                staging.path(),
                &job,
                &source,
                IndexAttachOptions {
                    generation: 1,
                    ..IndexAttachOptions::default()
                }
            )
            .expect("reject changed config")
        );
        assert!(
            !directory
                .join(SidecarKind::Inverted.file_name(None, 1))
                .exists()
        );
    }

    #[test]
    fn a_failed_index_record_write_publishes_nothing() {
        let (_temp, catalog, directory, job) = staged_inverted_fixture();
        let source = IndexSource::capture(&catalog, &job).expect("pin source");
        let staging = stage_inverted_fixture(&directory, &source, &job, 1);
        let live_index = directory.join(SidecarKind::Inverted.file_name(None, 1));
        // A directory where the record belongs makes publishing the record fail.
        std::fs::create_dir(directory.join(crate::index_state::INDEXES_FILENAME))
            .expect("force the index record write to fail");
        assert!(
            attach_staged_index(
                &catalog,
                &directory,
                staging.path(),
                &job,
                &source,
                IndexAttachOptions {
                    generation: 1,
                    ..IndexAttachOptions::default()
                }
            )
            .is_err()
        );
        assert!(
            !live_index.exists(),
            "an unrecorded generation is removed again"
        );
        assert!(
            catalog
                .read()
                .expect("catalog")
                .get_table("cities")
                .expect("table")
                .segments()[0]
                .indexes
                .inverted
                .is_none()
        );
    }

    #[test]
    fn missing_physical_column_cannot_publish_inverted_hash() {
        let (_temp, _catalog, directory, job) = staged_inverted_fixture();
        let (_, batches) =
            read_segment_batches_from_path(&directory.join("data.parquet")).expect("source");
        let staging = tempfile::TempDir::new().expect("staging");
        let action = IndexAction::InvertedIndex {
            columns: vec!["missing".to_owned()],
            config_hash: "unused".to_owned(),
        };
        // The configured runtime schema can legitimately be newer than physical data.
        let (_, actual_catalog, _, _) = staged_inverted_fixture();
        let table = actual_catalog
            .read()
            .expect("catalog")
            .get_table(&job.table_name)
            .expect("table")
            .clone();
        let memory = BuildMemory::unbounded();
        assert!(build_staged_index(staging.path(), &action, &table, batches, 1, &memory).is_err());
        assert!(
            !staging
                .path()
                .join(SidecarKind::Inverted.file_name(None, 1))
                .exists()
        );
    }
    #[test]
    fn promotion_refuses_to_overwrite_a_published_file() {
        let live = tempfile::TempDir::new().expect("live directory");
        let staging = tempfile::TempDir::new().expect("staging directory");
        let filename = SidecarKind::Inverted.file_name(None, 1);
        std::fs::write(live.path().join(&filename), b"published").expect("published artifact");
        std::fs::write(staging.path().join(&filename), b"staged").expect("staged artifact");
        assert!(
            promote_index_files(live.path(), staging.path(), &[filename.clone()]).is_err(),
            "a rebuild must never replace a name a reader may have resolved"
        );
        assert_eq!(
            std::fs::read(live.path().join(&filename)).expect("published artifact"),
            b"published"
        );
        assert!(
            staging.path().join(&filename).exists(),
            "the refused staged file is kept"
        );
    }

    #[test]
    fn promotion_publishes_new_names_without_touching_the_previous_generation() {
        let live = tempfile::TempDir::new().expect("live directory");
        let staging = tempfile::TempDir::new().expect("staging directory");
        let previous = SidecarKind::Inverted.file_name(None, 1);
        let next = SidecarKind::Inverted.file_name(None, 2);
        std::fs::write(live.path().join(&previous), b"previous").expect("previous artifact");
        std::fs::write(staging.path().join(&next), b"next").expect("next artifact");
        promote_index_files(live.path(), staging.path(), &[next.clone()])
            .expect("publish next generation");
        assert_eq!(
            std::fs::read(live.path().join(&previous)).expect("previous artifact"),
            b"previous"
        );
        assert_eq!(
            std::fs::read(live.path().join(&next)).expect("next artifact"),
            b"next"
        );
    }
}
