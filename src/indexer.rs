use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use anyhow::Context;
use chrono::Utc;
use tokio::task::JoinHandle;

use crate::catalog::Catalog;
use crate::segment::build_star_tree_for_segment;
use crate::star_tree::StarTreeConfig;
use crate::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/// A single index build/rebuild/delete job for the background indexer.
#[derive(Debug)]
pub struct IndexJob {
    pub table_name: String,
    pub segment_id: String,
    pub config: StarTreeConfig,
    pub config_hash: String,
    pub action: IndexAction,
}

/// The action to perform on a segment's star-tree index.
#[derive(Debug)]
pub enum IndexAction {
    /// Build a new star-tree index (segment has no index yet).
    Build,
    /// Rebuild an existing star-tree index (config has changed).
    Rebuild,
    /// Delete the star-tree index file and clear catalog metadata.
    Delete,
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
/// Jobs are submitted via [`submit`] and processed sequentially in FIFO order
/// by a single background loop. The loop is started lazily on the first call
/// to [`start`] and runs until [`shutdown`] is called.
#[derive(Debug)]
pub struct BackgroundIndexer {
    catalog: Arc<RwLock<Catalog>>,
    data_dir: PathBuf,
    pending: Arc<Mutex<VecDeque<IndexJob>>>,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
    completed: Arc<AtomicUsize>,
    total: Arc<AtomicUsize>,
}

impl BackgroundIndexer {
    /// Create a new `BackgroundIndexer` that is not yet running.
    ///
    /// Call [`start`] to spawn the background processing loop.
    pub fn new(catalog: Arc<RwLock<Catalog>>, data_dir: PathBuf) -> Self {
        Self {
            catalog,
            data_dir,
            pending: Arc::new(Mutex::new(VecDeque::new())),
            shutdown: Arc::new(AtomicBool::new(false)),
            handle: None,
            completed: Arc::new(AtomicUsize::new(0)),
            total: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Add jobs to the processing queue and update the total counter.
    pub fn submit(&self, jobs: Vec<IndexJob>) {
        let count = jobs.len();
        if count == 0 {
            return;
        }

        {
            let mut queue = self
                .pending
                .lock()
                .expect("indexer pending queue lock poisoned");
            for job in jobs {
                queue.push_back(job);
            }
        }
        self.total.fetch_add(count, Ordering::Relaxed);
    }

    /// Spawn the background processing loop if it is not already running.
    ///
    /// The loop polls the pending queue, processes one job at a time, and
    /// sleeps briefly when the queue is empty. It exits when the shutdown
    /// flag is set and the queue is drained (or immediately if the flag is
    /// set while sleeping).
    pub fn start(&mut self) {
        if self.handle.is_some() {
            return;
        }

        self.shutdown.store(false, Ordering::SeqCst);

        let catalog = Arc::clone(&self.catalog);
        let data_dir = self.data_dir.clone();
        let pending = Arc::clone(&self.pending);
        let shutdown = Arc::clone(&self.shutdown);
        let completed = Arc::clone(&self.completed);

        let handle = tokio::spawn(async move {
            loop {
                // Try to pop the next job.
                let job = {
                    let mut queue = pending.lock().expect("indexer pending queue lock poisoned");
                    queue.pop_front()
                };

                let Some(job) = job else {
                    // No jobs available — check if we should shut down.
                    if shutdown.load(Ordering::SeqCst) {
                        break;
                    }
                    // Sleep briefly before polling again to avoid busy-waiting.
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    continue;
                };

                process_job(&catalog, &data_dir, &job).await;
                completed.fetch_add(1, Ordering::Relaxed);
            }
        });

        self.handle = Some(handle);
    }

    /// Signal the background loop to stop and wait for it to finish.
    ///
    /// The loop will drain remaining queued jobs before exiting, so all
    /// pending work completes before this method returns.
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
        let pending = self
            .pending
            .lock()
            .expect("indexer pending queue lock poisoned")
            .len();
        let completed = self.completed.load(Ordering::Relaxed);
        let total = self.total.load(Ordering::Relaxed);

        IndexerStatus {
            pending,
            completed,
            total,
        }
    }

    /// Count pending jobs for a specific table in the queue.
    pub fn pending_for_table(&self, table_name: &str) -> usize {
        let queue = self
            .pending
            .lock()
            .expect("indexer pending queue lock poisoned");
        queue
            .iter()
            .filter(|job| job.table_name == table_name)
            .count()
    }

    /// Remove all pending jobs for a specific table from the queue.
    ///
    /// Jobs that are currently being processed are not affected. The total
    /// counter is adjusted downward to reflect the cancelled jobs so that
    /// the status remains consistent.
    pub fn cancel_jobs_for_table(&self, table_name: &str) {
        let removed = {
            let mut queue = self
                .pending
                .lock()
                .expect("indexer pending queue lock poisoned");

            let before = queue.len();
            queue.retain(|job| job.table_name != table_name);
            before - queue.len()
        };

        if removed > 0 {
            // Decrease the total counter so `total == completed + pending +
            // in_progress` remains consistent.
            self.total.fetch_sub(removed, Ordering::Relaxed);
        }
    }
}

// ---------------------------------------------------------------------------
// Job processing
// ---------------------------------------------------------------------------

/// Process a single index job, logging errors rather than propagating them.
///
/// Index builds are best-effort: a failure for one segment should not prevent
/// other segments from being indexed. Errors are logged to stderr.
async fn process_job(catalog: &Arc<RwLock<Catalog>>, data_dir: &Path, job: &IndexJob) {
    let segment_dir = data_dir
        .join("tables")
        .join(&job.table_name)
        .join(&job.segment_id);

    match job.action {
        IndexAction::Build | IndexAction::Rebuild => {
            if let Err(e) = process_build(catalog, &segment_dir, job).await {
                eprintln!(
                    "Error: failed to {} star-tree index for segment '{}' in table '{}': {e:#}",
                    match job.action {
                        IndexAction::Build => "build",
                        IndexAction::Rebuild => "rebuild",
                        IndexAction::Delete => unreachable!(),
                    },
                    job.segment_id,
                    job.table_name,
                );
            }
        }
        IndexAction::Delete => {
            if let Err(e) = process_delete(catalog, &segment_dir, job).await {
                eprintln!(
                    "Error: failed to delete star-tree index for segment '{}' in table '{}': {e:#}",
                    job.segment_id, job.table_name,
                );
            }
        }
    }
}

/// Build or rebuild a star-tree index for a segment.
async fn process_build(
    catalog: &Arc<RwLock<Catalog>>,
    segment_dir: &Path,
    job: &IndexJob,
) -> anyhow::Result<()> {
    // Read transform configs from the catalog so that derived columns are
    // available as star-tree dimensions even when the Parquet was written
    // before transforms were configured.
    let transforms = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.get_table(&job.table_name)
            .and_then(|t| t.transform_configs().map(<[_]>::to_vec))
    };

    // DataFusion's execution engine already uses spawn_blocking internally
    // for CPU-heavy work, so we can call the async function directly here.
    let index_size = build_star_tree_for_segment(segment_dir, &job.config, transforms.as_deref())
        .await
        .with_context(|| format!("star-tree build failed for segment '{}'", job.segment_id))?;

    // Update the catalog with the new index metadata.
    let now = Utc::now();
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        cat.update_segment_index(
            &job.table_name,
            &job.segment_id,
            &job.config_hash,
            index_size,
            now,
        )
        .with_context(|| format!("failed to update catalog for segment '{}'", job.segment_id))?;

        cat.save()
            .context("failed to save catalog after index build")?;
    }

    let action_word = match job.action {
        IndexAction::Build => "Built",
        IndexAction::Rebuild => "Rebuilt",
        IndexAction::Delete => unreachable!(),
    };
    println!(
        "{action_word} star-tree index for segment '{}' in table '{}' ({index_size} bytes)",
        job.segment_id, job.table_name,
    );

    Ok(())
}

/// Delete a star-tree index file and clear the catalog metadata.
async fn process_delete(
    catalog: &Arc<RwLock<Catalog>>,
    segment_dir: &Path,
    job: &IndexJob,
) -> anyhow::Result<()> {
    let idx_path = segment_dir.join(STAR_TREE_INDEX_FILENAME);

    if idx_path.exists() {
        tokio::fs::remove_file(&idx_path).await.with_context(|| {
            format!(
                "failed to remove star-tree index file: {}",
                idx_path.display()
            )
        })?;
    }

    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        cat.clear_segment_index(&job.table_name, &job.segment_id)
            .with_context(|| {
                format!(
                    "failed to clear catalog index metadata for segment '{}'",
                    job.segment_id
                )
            })?;

        cat.save()
            .context("failed to save catalog after index delete")?;
    }

    println!(
        "Deleted star-tree index for segment '{}' in table '{}'",
        job.segment_id, job.table_name,
    );

    Ok(())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// Helper: create a `BackgroundIndexer` with a temporary catalog.
    fn create_test_indexer(data_dir: &std::path::Path) -> BackgroundIndexer {
        let catalog = Catalog::load(data_dir).expect("should load empty catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        BackgroundIndexer::new(catalog_arc, data_dir.to_path_buf())
    }

    /// Helper: create an `IndexJob` for testing (does not need real files).
    fn test_job(table_name: &str, segment_id: &str, action: IndexAction) -> IndexJob {
        IndexJob {
            table_name: table_name.to_owned(),
            segment_id: segment_id.to_owned(),
            config: StarTreeConfig {
                dimensions_split_order: vec!["dim".to_owned()],
                metric_aggregations: vec![crate::star_tree::config::MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![crate::star_tree::config::AggregationFunction::Count],
                }],
                max_leaf_records: 10_000,
            },
            config_hash: "test_hash_abc".to_owned(),
            action,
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
            test_job("t1", "seg1", IndexAction::Build),
            test_job("t1", "seg2", IndexAction::Build),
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

        indexer.submit(vec![test_job("t1", "seg1", IndexAction::Build)]);
        indexer.submit(vec![
            test_job("t1", "seg2", IndexAction::Rebuild),
            test_job("t2", "seg3", IndexAction::Delete),
        ]);

        let status = indexer.status();
        assert_eq!(
            status.pending, 3,
            "pending should accumulate across submits"
        );
        assert_eq!(status.total, 3, "total should accumulate across submits");
    }

    // -- cancel_jobs_for_table tests --

    #[test]
    fn cancel_removes_jobs_for_target_table_only() {
        let tmp = tempfile::TempDir::new().expect("should create temp dir");
        let indexer = create_test_indexer(tmp.path());

        indexer.submit(vec![
            test_job("orders", "seg1", IndexAction::Build),
            test_job("events", "seg2", IndexAction::Build),
            test_job("orders", "seg3", IndexAction::Rebuild),
            test_job("events", "seg4", IndexAction::Delete),
            test_job("orders", "seg5", IndexAction::Delete),
        ]);

        indexer.cancel_jobs_for_table("orders");

        let status = indexer.status();
        assert_eq!(
            status.pending, 2,
            "should have 2 pending jobs after cancelling 3 'orders' jobs"
        );
        assert_eq!(
            status.total, 2,
            "total should be adjusted down by cancelled count"
        );

        // Verify the remaining jobs are all for 'events'.
        let queue = indexer.pending.lock().expect("lock pending");
        for job in queue.iter() {
            assert_eq!(
                job.table_name, "events",
                "only 'events' jobs should remain in queue"
            );
        }
    }

    #[test]
    fn cancel_nonexistent_table_is_no_op() {
        let tmp = tempfile::TempDir::new().expect("should create temp dir");
        let indexer = create_test_indexer(tmp.path());

        indexer.submit(vec![test_job("events", "seg1", IndexAction::Build)]);
        indexer.cancel_jobs_for_table("nonexistent");

        let status = indexer.status();
        assert_eq!(
            status.pending, 1,
            "pending should not change when cancelling nonexistent table"
        );
        assert_eq!(
            status.total, 1,
            "total should not change when cancelling nonexistent table"
        );
    }

    #[test]
    fn cancel_on_empty_queue_is_no_op() {
        let tmp = tempfile::TempDir::new().expect("should create temp dir");
        let indexer = create_test_indexer(tmp.path());

        indexer.cancel_jobs_for_table("events");

        let status = indexer.status();
        assert_eq!(status.pending, 0, "pending should remain 0");
        assert_eq!(status.total, 0, "total should remain 0");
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
        let catalog = Catalog::load(data_dir).expect("load catalog");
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
                    created_at: Utc::now(),
                    index_config_hash: None,
                    index_size_bytes: None,
                    indexed_at: None,
                    invalid_row_count: None,
                },
            )
            .expect("add segment");
            cat.save().expect("save catalog");
        }

        // Create the segment directory (delete job needs it to exist).
        let seg_dir = data_dir.join("tables").join("test_table").join("seg1");
        std::fs::create_dir_all(&seg_dir).expect("create segment dir");

        let mut indexer = BackgroundIndexer::new(Arc::clone(&catalog_arc), data_dir.to_path_buf());

        indexer.submit(vec![test_job("test_table", "seg1", IndexAction::Delete)]);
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
}
