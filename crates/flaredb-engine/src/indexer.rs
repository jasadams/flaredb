use datafusion::arrow::datatypes::SchemaRef;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::{Duration, Instant};

use anyhow::Context;
use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::catalog::Catalog;
use crate::iceberg_sink::IcebergSink;
use crate::index_build::IndexBuild;
use crate::index_memory::BuildMemory;
use crate::index_parts::{PartLimits, SegmentRows};
use crate::index_staging::{INDEX_BUILD_DIR, IndexStaging};
use crate::index_state::{IndexState, SidecarKind};
use crate::ingestion::flush::IndexFailure;
use crate::merge::MergeOutcome;
use crate::merge::{Blocked, MergeControl, Merger};
use crate::star_tree::StarTreeConfig;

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
    pub schema: SchemaRef,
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
            schema: Arc::clone(table.schema()),
            star_tree_config: table.star_tree_config().cloned(),
            inverted_columns: table.inverted_index_columns().map(<[String]>::to_vec),
            range_columns: table.range_index_columns().map(<[String]>::to_vec),
            segments,
        }
    }
}

/// Whether a segment's `state` does not serve the index of `config_hash`.
pub(crate) fn needs_build(
    state: Option<&IndexState>,
    config_hash: &str,
    segment_dir: &Path,
) -> bool {
    state.is_none_or(|state| state.config_hash != config_hash || !state.files_exist(segment_dir))
}

/// The indexes a table asks of each file, with the hash of each configuration.
#[derive(Debug, Clone)]
pub(crate) struct Wanted {
    pub star_tree: Option<(StarTreeConfig, String)>,
    pub inverted: Option<(Vec<String>, String)>,
    pub range: Option<(Vec<String>, String)>,
}

impl Wanted {
    pub(crate) fn of(name: &str, table: &crate::catalog::TableMetadata) -> Self {
        Self {
            star_tree: wanted_star_tree(name, table.star_tree_config(), table.schema()),
            inverted: wanted_columns(
                table.inverted_index_columns(),
                crate::catalog::compute_inverted_index_hash,
            ),
            range: wanted_columns(
                table.range_index_columns(),
                crate::catalog::compute_range_index_hash,
            ),
        }
    }

    /// Whether every index is built for `segment` and matches the settings.
    pub(crate) fn built(
        &self,
        segment: &crate::catalog::SegmentMetadata,
        table_dir: &Path,
    ) -> bool {
        let directory = table_dir.join(&segment.id);
        let indexes = &segment.indexes;
        [
            (
                self.star_tree.as_ref().map(|(_, hash)| hash),
                &indexes.star_tree,
            ),
            (
                self.inverted.as_ref().map(|(_, hash)| hash),
                &indexes.inverted,
            ),
            (self.range.as_ref().map(|(_, hash)| hash), &indexes.range),
        ]
        .into_iter()
        .all(|(hash, state)| hash.is_none_or(|hash| !needs_build(state.as_ref(), hash, &directory)))
    }
}

fn wanted_star_tree(
    table: &str,
    config: Option<&StarTreeConfig>,
    schema: &SchemaRef,
) -> Option<(StarTreeConfig, String)> {
    let config = config?;
    // A config naming a column the table lacks cannot be built.
    match config.config_hash(schema) {
        Ok(hash) => Some((config.clone(), hash)),
        Err(error) => {
            tracing::warn!(table, "star-tree config not usable: {error:#}");
            None
        }
    }
}

fn wanted_columns(
    columns: Option<&[String]>,
    hash: fn(&[String]) -> String,
) -> Option<(Vec<String>, String)> {
    // An empty column list asks for no index, as at seal.
    columns
        .filter(|columns| !columns.is_empty())
        .map(|columns| (columns.to_vec(), hash(columns)))
}

/// The star-tree builds the table's segments are missing.
#[must_use]
pub fn collect_star_tree_jobs(table: &TableIndexInfo, table_dir: &Path) -> Vec<IndexJob> {
    let Some((config, config_hash)) =
        wanted_star_tree(&table.name, table.star_tree_config.as_ref(), &table.schema)
    else {
        return Vec::new();
    };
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
    let Some((columns, config_hash)) = wanted_columns(
        table.inverted_columns.as_deref(),
        crate::catalog::compute_inverted_index_hash,
    ) else {
        return Vec::new();
    };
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
    let Some((columns, config_hash)) = wanted_columns(
        table.range_columns.as_deref(),
        crate::catalog::compute_range_index_hash,
    ) else {
        return Vec::new();
    };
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
pub(crate) fn retry_delay(failures: u32) -> Duration {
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
}

impl QueuedJob {
    fn new(job: IndexJob) -> Self {
        Self {
            job,
            failures: 0,
            not_before: Instant::now(),
            last_error: None,
            failed_at: None,
        }
    }

    /// Count one failed attempt and set when the next one is due.
    fn failed(&mut self, error: String) {
        let now = Instant::now();
        self.failures = self.failures.saturating_add(1);
        self.not_before = now + retry_delay(self.failures);
        self.failed_at = Some(now);
        self.last_error = Some(error);
    }
}

/// The indexer's job queue. A handle: clones share the queue, so what commits
/// segments can queue the indexes it could not build.
#[derive(Debug, Clone, Default)]
pub struct IndexQueue {
    pending: Arc<Mutex<VecDeque<QueuedJob>>>,
    total: Arc<AtomicUsize>,
    /// Tables to look at for files to merge, once no index job is due.
    merges: Arc<Mutex<BTreeMap<String, MergeLook>>>,
    /// When each table's old history is next to be removed.
    histories: Arc<Mutex<BTreeMap<String, History>>>,
}

/// The least time between two removals of a table's old history: each is a
/// commit of its own, and commits of a table that saves often must not double.
const REMOVAL_INTERVAL: Duration = Duration::from_hours(1);

/// A table's place in the removal of old history.
#[derive(Debug, Clone, Copy, Default)]
struct History {
    /// When to look next; `None` while nothing but the current snapshot is left.
    due: Option<Instant>,
    last_run: Option<Instant>,
    failures: u32,
}

impl History {
    /// `at`, or a removal interval after the last look if that is later.
    fn paced(&self, at: Instant) -> Instant {
        self.last_run
            .map_or(at, |last| at.max(last + REMOVAL_INTERVAL))
    }
}

/// A table waiting to be looked at for files to merge.
#[derive(Debug, Clone, Copy)]
struct MergeLook {
    /// Failed merges of the table since the last that did not fail.
    failures: u32,
    not_before: Instant,
}

impl IndexQueue {
    fn jobs(&self) -> std::sync::MutexGuard<'_, VecDeque<QueuedJob>> {
        self.pending
            .lock()
            .expect("indexer pending queue lock poisoned")
    }

    fn merges(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, MergeLook>> {
        self.merges
            .lock()
            .expect("indexer merge queue lock poisoned")
    }

    fn histories(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, History>> {
        self.histories
            .lock()
            .expect("indexer history queue lock poisoned")
    }

    /// Have `table`, whose history may have grown, looked at for old snapshots
    /// to remove. A look already scheduled stands: nothing newer becomes
    /// removable sooner than what was there.
    fn request_removal(&self, table: &str) {
        let mut histories = self.histories();
        let history = histories.entry(table.to_owned()).or_default();
        if history.due.is_none() {
            history.due = Some(history.paced(Instant::now()));
        }
        drop(histories);
    }

    /// Take the table that has waited longest among those whose history is due.
    fn pop_due_removal(&self, now: Instant) -> Option<String> {
        let mut histories = self.histories();
        let (table, history) = histories
            .iter_mut()
            .filter(|(_, history)| history.due.is_some_and(|due| due <= now))
            .min_by_key(|(_, history)| history.due)?;
        history.due = None;
        history.last_run = Some(now);
        let table = table.clone();
        drop(histories);
        Some(table)
    }

    /// A look at `table` ended; its oldest snapshot can next be removed after
    /// `wait`, if it has one to remove.
    fn removed(&self, table: &str, wait: Option<Duration>) {
        let mut histories = self.histories();
        let history = histories.entry(table.to_owned()).or_default();
        history.failures = 0;
        if let Some(wait) = wait {
            let at = history.paced(Instant::now() + wait);
            history.due = Some(history.due.map_or(at, |due| due.min(at)));
        }
        drop(histories);
    }

    /// A look at `table` failed: try again after a growing wait.
    fn retry_removal(&self, table: &str) -> u32 {
        let mut histories = self.histories();
        let history = histories.entry(table.to_owned()).or_default();
        history.failures = history.failures.saturating_add(1);
        history.due = Some(Instant::now() + retry_delay(history.failures));
        let failures = history.failures;
        drop(histories);
        failures
    }

    /// `table` is gone.
    fn forget_history(&self, table: &str) {
        self.histories().remove(table);
    }

    /// `table` was saved to, merged, or read again: have it looked at for files
    /// to merge and for old history to remove. A table waiting after a failed
    /// merge keeps its wait.
    pub(crate) fn request_maintenance(&self, table: &str) {
        self.request_removal(table);
        self.merges()
            .entry(table.to_owned())
            .or_insert_with(|| MergeLook {
                failures: 0,
                not_before: Instant::now(),
            });
    }

    /// Have `table`, whose merge failed, looked at again after a growing wait.
    fn retry_merge(&self, table: &str, failures: u32) {
        let failures = failures.saturating_add(1);
        self.merges().insert(
            table.to_owned(),
            MergeLook {
                failures,
                not_before: Instant::now() + retry_delay(failures),
            },
        );
    }

    /// Take the table that has waited longest among those due.
    fn pop_due_merge(&self) -> Option<(String, u32)> {
        let now = Instant::now();
        let mut merges = self.merges();
        let due = merges
            .iter()
            .filter(|(_, look)| look.not_before <= now)
            .min_by_key(|(_, look)| look.not_before)
            .map(|(table, look)| (table.clone(), look.failures));
        if let Some((table, _)) = &due {
            merges.remove(table);
        }
        drop(merges);
        due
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
                    queued.failed(failure.cause.clone());
                }
                queued
            })
            .collect();
        self.push(jobs);
        self.request_maintenance(table_name);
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
        self.request_maintenance(table_name);
        Ok(())
    }

    /// Take the first job that is due. While `draining` for a shutdown, a job
    /// that has failed stays: retrying could keep the drain from ever ending.
    fn pop_due(&self, draining: bool) -> Option<QueuedJob> {
        let mut jobs = self.jobs();
        let now = Instant::now();
        let position = jobs
            .iter()
            .position(|queued| queued.not_before <= now && !(draining && queued.failures > 0))?;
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
        self.failed_for_table(table_name)
    }

    fn failed_for_table(&self, table_name: &str) -> Option<(usize, String)> {
        let jobs = self.jobs();
        let mut count = 0;
        let mut latest: Option<(Option<Instant>, &str)> = None;
        for queued in jobs
            .iter()
            .filter(|queued| queued.job.table_name == table_name)
        {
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
/// configuration are there; it holds nothing while it waits, and other jobs run
/// meanwhile. The loop is started lazily on the first call
/// to [`start`] and runs until [`shutdown`] is called.
#[derive(Debug)]
pub struct BackgroundIndexer {
    catalog: Arc<RwLock<Catalog>>,
    provider_registry: Option<crate::ingestion::live_table::LiveTableRegistry>,
    data_dir: PathBuf,
    queue: IndexQueue,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
    /// Closed when the running task ends, whoever holds its `handle`.
    ended: Option<oneshot::Receiver<()>>,
    completed: Arc<AtomicUsize>,
    /// S3 object storage config. When set, index jobs whose segment Parquet
    /// lives in object storage fetch it to the local read-through cache before
    /// building (see [`process_job`]); without it, a remote segment's index
    /// build fails fast rather than reading a missing local file.
    object_store_config: Option<Arc<crate::object_storage::ObjectStorageConfig>>,
    /// The shared pool a rebuild's memory is counted in.
    memory_pool: Arc<dyn MemoryPool>,
    /// Where merges commit. Without it nothing is merged.
    sink: Option<Arc<IcebergSink>>,
    /// The running task's means to merge, lent to it for one merge at a time.
    /// [`Self::shutdown`] takes it back before the task has drained its index
    /// jobs, so that nothing is merged meanwhile.
    merger: Arc<tokio::sync::Mutex<Option<Merger>>>,
    merging: Arc<MergeControl>,
}

impl BackgroundIndexer {
    /// Refresh active table providers through the shared snapshot publication.
    #[must_use]
    pub fn with_provider_registry(
        mut self,
        registry: crate::ingestion::live_table::LiveTableRegistry,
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
            ended: None,
            completed: Arc::new(AtomicUsize::new(0)),
            object_store_config: None,
            memory_pool: Arc::new(UnboundedMemoryPool::default()),
            sink: None,
            merger: Arc::default(),
            merging: Arc::new(MergeControl::default()),
        }
    }

    /// Count what index builds hold in this shared pool.
    #[must_use]
    pub fn with_memory_pool(mut self, memory_pool: Arc<dyn MemoryPool>) -> Self {
        self.memory_pool = memory_pool;
        self
    }

    /// Merge tables' small files, committing through `sink`.
    #[must_use]
    pub fn with_merges(mut self, sink: Arc<IcebergSink>) -> Self {
        self.sink = Some(sink);
        self
    }

    /// Cancel a merge of `table` and wait for it to end; none starts while the
    /// returned value is held.
    pub(crate) async fn block_merges(&self, table: &str) -> Blocked {
        self.merging.block(table).await
    }

    /// Whether a merge of `table` was called off without knowing whether its
    /// commit landed, and the table has not been read from Iceberg since.
    pub(crate) fn merge_unresolved(&self, table: &str) -> bool {
        self.merging.is_unresolved(table)
    }

    #[cfg(test)]
    pub(crate) const fn merge_control(&self) -> &Arc<MergeControl> {
        &self.merging
    }

    /// `table` was read from Iceberg again, or is gone.
    pub(crate) fn merge_resolved(&self, table: &str) {
        self.merging.resolved(table);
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
        let merger = self.sink.clone().map(|sink| Merger {
            catalog: Arc::clone(&catalog),
            data_dir: data_dir.clone(),
            sink,
            providers: provider_registry.clone(),
            object_store_config: object_store_config.clone(),
            memory_pool: Arc::clone(&memory_pool),
            control: Arc::clone(&self.merging),
        });
        self.merger = Arc::new(tokio::sync::Mutex::new(merger));
        let merger = Arc::clone(&self.merger);
        let merging = Arc::clone(&self.merging);

        let (ending, ended) = oneshot::channel::<()>();
        self.ended = Some(ended);

        let handle = tokio::spawn(async move {
            // Dropped with the task, however it ends.
            let _ending = ending;
            loop {
                let Some(mut queued) = queue.pop_due(shutdown.load(Ordering::SeqCst)) else {
                    // No job is due — check if we should shut down.
                    if shutdown.load(Ordering::SeqCst) {
                        break;
                    }
                    // A merge whose commit is being repeated keeps the next
                    // one waiting; index jobs go on.
                    if !merging.is_running()
                        && let Some(merger) = merger.lock().await.as_ref()
                    {
                        if let Some(table) = queue.pop_due_removal(Instant::now()) {
                            let now = chrono::Utc::now().timestamp_millis();
                            run_removal(merger, &queue, &table, now).await;
                            continue;
                        }
                        if let Some((table, failures)) = queue.pop_due_merge() {
                            run_merge(merger, &queue, &table, failures).await;
                            continue;
                        }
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
                        // The segment may now be ready to merge.
                        queue.request_maintenance(&queued.job.table_name);
                    }
                    Err(error) if job_is_current(&catalog, &queued.job) => {
                        queued.failed(format!("{error:#}"));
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
    /// again. A running merge is cancelled, not finished.
    pub async fn shutdown(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        self.merging.shut_down().await;
        // After the merge the task was running has returned it.
        self.merger.lock().await.take();

        if let Some(ended) = self.ended.take() {
            // The sender is never used: this returns when it is dropped.
            let _ = ended.await;
        }
        if let Some(handle) = self.handle.take() {
            // The task has ended. If it panicked, log but don't
            // propagate — shutdown should be best-effort.
            if let Err(e) = handle.await {
                eprintln!("Warning: background indexer task panicked during shutdown: {e}");
            }
        }
    }

    /// Take ownership of the background task's `JoinHandle`, if running.
    ///
    /// After calling this, the caller is responsible for awaiting the handle
    /// (e.g. for health monitoring). [`Self::shutdown`] still waits for the
    /// task to end.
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

/// Remove `table`'s history that was old at `now_ms`, and schedule the next
/// look. It holds the right to merge, so a DROP or shutdown stops it and waits
/// as it does for a merge.
pub(crate) async fn run_removal(merger: &Merger, queue: &IndexQueue, table: &str, now_ms: i64) {
    let exists = merger
        .catalog
        .read()
        .is_ok_and(|catalog| catalog.get_table(table).is_some());
    if !exists {
        queue.forget_history(table);
        return;
    }
    let Some(running) = merger.control.begin(table).await else {
        // Being dropped, or a merge's commit is unsettled: look again later.
        queue.removed(table, Some(REMOVAL_INTERVAL));
        return;
    };
    match crate::expiry::expire(
        &merger.sink,
        &merger.data_dir,
        table,
        now_ms,
        &running.cancel,
    )
    .await
    {
        Ok(next) => {
            let wait = next.map(|at| {
                Duration::from_millis(u64::try_from(at.saturating_sub(now_ms)).unwrap_or(0))
            });
            queue.removed(table, wait);
        }
        Err(error) => {
            if queue.retry_removal(table) == 1 {
                tracing::error!(
                    table,
                    "removing old history failed and will be tried again: {error:#}"
                );
            } else {
                tracing::debug!(table, "removing old history failed again: {error:#}");
            }
        }
    }
}

/// Merge one run of `table`'s files. After one the table is looked at again;
/// after a failure, later. A commit whose outcome is unknown is repeated in a
/// task of its own, so index jobs do not wait for it.
pub(crate) async fn run_merge(merger: &Merger, queue: &IndexQueue, table: &str, failures: u32) {
    match merger.merge_table(table).await {
        Ok(MergeOutcome::CommitUnknown(commit)) => {
            let catalog = Arc::clone(&merger.catalog);
            let data_dir = merger.data_dir.clone();
            let queue = queue.clone();
            let table = table.to_owned();
            tokio::spawn(async move {
                let outcome = commit.settle().await;
                after_merge(&catalog, &data_dir, &queue, &table, failures, outcome);
            });
        }
        outcome => after_merge(
            &merger.catalog,
            &merger.data_dir,
            queue,
            table,
            failures,
            outcome,
        ),
    }
}

/// Queue what a merge of `table` leaves to do.
fn after_merge(
    catalog: &RwLock<Catalog>,
    data_dir: &Path,
    queue: &IndexQueue,
    table: &str,
    failures: u32,
    outcome: anyhow::Result<MergeOutcome>,
) {
    let queued = match outcome {
        // The settings may have changed since the merge last read them.
        Ok(MergeOutcome::Merged(segment)) => {
            queue.submit_unbuilt(catalog, data_dir, table, &segment, &[])
        }
        // What the changed settings ask for is built before the next merge.
        Ok(MergeOutcome::Outdated) => {
            queue.request_maintenance(table);
            queue.submit_missing(catalog, data_dir, table)
        }
        Ok(MergeOutcome::Nothing | MergeOutcome::CommitUnknown(_)) => return,
        Err(error) => {
            if failures == 0 {
                tracing::error!(
                    table,
                    "a merge of files failed and will be tried again: {error:#}"
                );
            } else {
                tracing::debug!(table, failures, "a merge of files failed again: {error:#}");
            }
            queue.retry_merge(table, failures);
            // It may have failed on a missing index file.
            queue.submit_missing(catalog, data_dir, table)
        }
    };
    if let Err(error) = queued {
        tracing::error!(table, "could not queue after a merge: {error:#}");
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
    if queued.failures == 1 {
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
        } => {
            table.star_tree_config() == Some(config)
                && config
                    .config_hash(table.schema())
                    .is_ok_and(|current| current == *config_hash)
        }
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
    provider_registry: Option<&crate::ingestion::live_table::LiveTableRegistry>,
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
    let rows = index_source_rows(&source.segment, object_store_config)?;
    let limits = PartLimits::for_table(source.table.settings())?;
    let scratch = data_dir.join(INDEX_BUILD_DIR);
    let build_job = job.clone();
    let build_table = source.table.clone();
    let (staging, index_size) = tokio::task::spawn_blocking(move || {
        let size = build_staged_index(
            staging.path(),
            &build_job.action,
            &IndexBuild {
                rows,
                schema: build_table.schema(),
                transforms: build_table.transform_configs(),
                limits,
                scratch: &scratch,
                memory: &memory,
            },
            generation,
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
    providers: Option<&crate::ingestion::live_table::LiveTableRegistry>,
) -> anyhow::Result<()> {
    let provider = providers.and_then(|registry| {
        crate::ingestion::live_table::get_live_table(registry, &job.table_name)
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

/// Where the rows of the job's segment are.
pub(crate) fn index_source_rows(
    segment: &crate::catalog::SegmentMetadata,
    object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
) -> anyhow::Result<SegmentRows<'static>> {
    if let Some(path) = segment.local_parquet_path() {
        return Ok(SegmentRows::File(path));
    }
    let config = object_store_config.context("remote index job requires object storage config")?;
    Ok(SegmentRows::Object {
        config: config.clone(),
        location: segment.parquet_location.clone(),
        runtime: tokio::runtime::Handle::current(),
    })
}

fn build_staged_index(
    directory: &Path,
    action: &IndexAction,
    build: &IndexBuild<'_>,
    generation: u64,
) -> anyhow::Result<Option<u64>> {
    match action {
        IndexAction::StarTree { config, .. } => {
            let filename = SidecarKind::StarTree.file_name(None, generation);
            build.star_tree(config, &directory.join(filename)).map(Some)
        }
        IndexAction::InvertedIndex { columns, .. } => {
            let filename = SidecarKind::Inverted.file_name(None, generation);
            build.inverted(columns, &directory.join(filename))?;
            Ok(None)
        }
        IndexAction::RangeIndex { columns, .. } => {
            build.range(columns, directory, generation)?;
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
    provider_registry: Option<&'a crate::ingestion::live_table::LiveTableRegistry>,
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
        crate::ingestion::live_table::get_live_table(registry, &job.table_name)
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
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    /// A table that saves often is looked at for old history once an interval,
    /// and a table left with its current snapshot not again until it saves.
    #[test]
    fn a_table_is_looked_at_for_old_history_at_most_once_an_interval() {
        let queue = super::IndexQueue::default();
        let start = std::time::Instant::now();
        queue.request_maintenance("t");
        let later = start + std::time::Duration::from_secs(1);
        assert_eq!(queue.pop_due_removal(later).as_deref(), Some("t"));

        // Nothing left to remove: no look is scheduled.
        queue.removed("t", None);
        assert_eq!(
            queue.pop_due_removal(later + super::REMOVAL_INTERVAL * 100),
            None
        );

        // A save schedules one, but not within the interval of the last.
        queue.request_maintenance("t");
        let soon = later + super::REMOVAL_INTERVAL / 2;
        assert_eq!(queue.pop_due_removal(soon), None);
        let due = later + super::REMOVAL_INTERVAL * 2;
        assert_eq!(queue.pop_due_removal(due).as_deref(), Some("t"));

        // A removal due in a day is not brought forward by later saves.
        queue.removed("t", Some(std::time::Duration::from_hours(24)));
        queue.request_maintenance("t");
        assert_eq!(
            queue.pop_due_removal(due + super::REMOVAL_INTERVAL * 2),
            None
        );
        let tomorrow = std::time::Instant::now() + std::time::Duration::from_hours(25);
        assert_eq!(queue.pop_due_removal(tomorrow).as_deref(), Some("t"));
    }
    use super::*;
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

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
                    sorted: None,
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
        failed.failed("disk full".to_owned());
        failed.not_before = Instant::now();
        queue.requeue(failed);

        assert!(queue.pop_due(true).is_none());
        assert!(queue.pop_due(false).is_some());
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
            config_hash: config_hash.to_owned(),
        };

        let current = job.action.config_hash().expect("a build job");
        assert!(
            submitted(&[failure(current)])
                .waiting_for_table("cities")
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
                    sorted: None,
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
                    sorted: None,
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
        let nyc = crate::inverted_index::rows_in_file(&idx_path, "city", "NYC");
        assert!(
            nyc.is_some_and(|rows| !rows.is_empty()),
            "inverted index should contain city=NYC"
        );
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
                    sorted: None,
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
        let schema = ParquetRecordBatchReaderBuilder::try_new(
            std::fs::File::open(directory.join("data.parquet")).expect("fixture file"),
        )
        .expect("fixture schema")
        .schema()
        .clone();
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
                    sorted: None,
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
        let memory = BuildMemory::unbounded();
        build_staged_index(
            staging.path(),
            &job.action,
            &IndexBuild {
                rows: SegmentRows::File(source.segment.local_parquet_path().expect("local source")),
                schema: source.table.schema(),
                transforms: None,
                limits: PartLimits::node_default().expect("save limits"),
                scratch: staging.path(),
                memory: &memory,
            },
            generation,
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
        let build = IndexBuild {
            rows: SegmentRows::File(directory.join("data.parquet")),
            schema: table.schema(),
            transforms: None,
            limits: PartLimits::node_default().expect("save limits"),
            scratch: staging.path(),
            memory: &memory,
        };
        assert!(build_staged_index(staging.path(), &action, &build, 1).is_err());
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
