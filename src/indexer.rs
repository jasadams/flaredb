use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, RwLock};

use anyhow::Context;
use chrono::Utc;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use tokio::task::JoinHandle;

use crate::catalog::{BloomFilterColumnConfig, Catalog};
use crate::inverted_index;
use crate::segment::build_writer_properties;
use crate::star_tree::StarTreeConfig;
use crate::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;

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
#[derive(Debug, Clone)]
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
    /// Rewrite Parquet with bloom filter properties.
    BloomFilter {
        configs: Vec<BloomFilterColumnConfig>,
        config_hash: String,
    },
    /// Build or rebuild a range index for the given columns.
    RangeIndex {
        columns: Vec<String>,
        config_hash: String,
    },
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
    provider_registry: Option<crate::ingestion::mutable_table_provider::TableProviderRegistry>,
    deferred_deletes: crate::compaction::DeferredDeleteQueue,
    data_dir: PathBuf,
    pending: Arc<Mutex<VecDeque<IndexJob>>>,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
    completed: Arc<AtomicUsize>,
    total: Arc<AtomicUsize>,
    /// S3 object storage config. When set, index jobs whose segment Parquet
    /// lives in object storage fetch it to the local read-through cache before
    /// building (see [`process_job`]); without it, a remote segment's index
    /// build fails fast rather than reading a missing local file.
    object_store_config: Option<Arc<crate::object_storage::ObjectStorageConfig>>,
}

impl BackgroundIndexer {
    /// Refresh active table providers under their existing publication fence.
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
            deferred_deletes: Arc::new(Mutex::new(Vec::new())),
            data_dir,
            pending: Arc::new(Mutex::new(VecDeque::new())),
            shutdown: Arc::new(AtomicBool::new(false)),
            handle: None,
            completed: Arc::new(AtomicUsize::new(0)),
            total: Arc::new(AtomicUsize::new(0)),
            object_store_config: None,
        }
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
        let object_store_config = self.object_store_config.clone();
        let deferred_deletes = Arc::clone(&self.deferred_deletes);
        let provider_registry = self.provider_registry.clone();

        let handle = tokio::spawn(async move {
            let cleanup_directory = data_dir.clone();
            let cleanup = tokio::task::spawn_blocking(move || {
                cleanup_interrupted_index_builds(&cleanup_directory)
            })
            .await;
            if !matches!(cleanup, Ok(Ok(()))) {
                tracing::error!("could not clean interrupted index builds: {cleanup:?}");
            }
            let mut next_retirement = std::time::Instant::now();
            loop {
                if std::time::Instant::now() >= next_retirement {
                    let drain_queue = Arc::clone(&deferred_deletes);
                    let drain_config = object_store_config.clone();
                    if let Err(error) = tokio::task::spawn_blocking(move || {
                        crate::compaction::drain_deferred_deletes(
                            &drain_queue,
                            drain_config.as_deref(),
                            Utc::now(),
                            None,
                            crate::compaction::RetirementMode::Unmanaged,
                        );
                    })
                    .await
                    {
                        tracing::error!("index retirement drain panicked: {error}");
                    }
                    next_retirement =
                        std::time::Instant::now() + std::time::Duration::from_secs(60);
                }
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

                process_job(
                    &catalog,
                    &data_dir,
                    object_store_config.as_deref(),
                    &job,
                    &deferred_deletes,
                    provider_registry.as_ref(),
                )
                .await;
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
/// A build pins exactly one immutable data generation until attachment finishes.
struct IndexSource {
    table: crate::catalog::TableMetadata,
    segment: crate::catalog::SegmentMetadata,
    lease: Arc<crate::file_lifetime::FileLease>,
}

impl IndexSource {
    fn capture(
        catalog: &RwLock<Catalog>,
        directory: &Path,
        job: &IndexJob,
        remote_authority: Option<&str>,
    ) -> anyhow::Result<Self> {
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
        let lease = if let Some(path) = segment.local_parquet_path(directory) {
            crate::file_lifetime::acquire_local(&path)?
        } else {
            let location = segment
                .parquet_location
                .as_deref()
                .context("remote identity missing")?;
            let authority =
                remote_authority.context("remote index job requires storage authority")?;
            crate::file_lifetime::acquire_remote(&crate::file_lifetime::scoped_remote_key(
                authority, location,
            ))?
        };
        drop(cat);
        Ok(Self {
            table,
            segment,
            lease,
        })
    }

    fn matches(
        &self,
        table: &crate::catalog::TableMetadata,
        directory: &Path,
        job: &IndexJob,
    ) -> anyhow::Result<bool> {
        if table.table_uuid() != self.table.table_uuid()
            || table.reader_policy() != self.table.reader_policy()
            || table.transform_configs() != self.table.transform_configs()
            || table.sorted_column() != self.table.sorted_column()
            || table.no_dictionary_columns() != self.table.no_dictionary_columns()
            || !action_matches(table, &job.action)
        {
            return Ok(false);
        }
        let Some(segment) = table
            .segments()
            .iter()
            .find(|segment| segment.id == job.segment_id)
        else {
            return Ok(false);
        };
        if segment.parquet_location != self.segment.parquet_location {
            return Ok(false);
        }
        if let Some(path) = segment.local_parquet_path(directory) {
            return Ok(
                Some(crate::file_lifetime::local_generation(&path)?.as_str())
                    == self.lease.generation(),
            );
        }
        Ok(true)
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
        IndexAction::BloomFilter {
            configs,
            config_hash,
        } => {
            table.bloom_filter_columns() == Some(configs.as_slice())
                && crate::catalog::compute_bloom_filter_hash(configs) == *config_hash
        }
    }
}

fn cleanup_interrupted_index_builds(data_dir: &Path) -> std::io::Result<()> {
    match std::fs::remove_dir_all(data_dir.join(".index-builds")) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// Temporary build files are never visible to readers or compaction.
struct IndexStaging(PathBuf);

impl Drop for IndexStaging {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!("index staging cleanup failed: {error}");
        }
    }
}

async fn process_job(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
    job: &IndexJob,
    deferred_deletes: &crate::compaction::DeferredDeleteQueue,
    provider_registry: Option<&crate::ingestion::mutable_table_provider::TableProviderRegistry>,
) {
    if let Err(error) = run_index_job(
        catalog,
        data_dir,
        object_store_config,
        job,
        deferred_deletes,
        provider_registry,
    )
    .await
    {
        tracing::error!(
            table = job.table_name,
            segment = job.segment_id,
            "index job failed: {error:#}"
        );
    }
}

async fn run_index_job(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
    job: &IndexJob,
    deferred_deletes: &crate::compaction::DeferredDeleteQueue,
    provider_registry: Option<&crate::ingestion::mutable_table_provider::TableProviderRegistry>,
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
    let capture_directory = directory.clone();
    let capture_job = job.clone();
    let authority = object_store_config
        .map(crate::file_lifetime::remote_store_config_authority)
        .transpose()?;
    let source = tokio::task::spawn_blocking(move || {
        IndexSource::capture(
            &capture_catalog,
            &capture_directory,
            &capture_job,
            authority.as_deref(),
        )
    })
    .await
    .context("index source capture panicked")??;
    if !action_matches(&source.table, &job.action) {
        return Ok(());
    }
    validate_bloom_storage(&source, &directory, job, object_store_config)?;
    let staging = IndexStaging(
        data_dir
            .join(".index-builds")
            .join(uuid::Uuid::new_v4().to_string()),
    );
    tokio::fs::create_dir_all(&staging.0)
        .await
        .context("create index staging")?;
    let batches = load_index_source_batches(&source, object_store_config, &job.action).await?;
    let build_job = job.clone();
    let build_table = source.table.clone();
    let build_lease = Arc::clone(&source.lease);
    let (staging, index_size) = tokio::task::spawn_blocking(move || {
        // A cancelled waiter cannot remove files while this worker builds them.
        let _source_lease = build_lease;
        let size = build_staged_index(&staging.0, &build_job.action, &build_table, batches)?;
        Ok::<_, anyhow::Error>((staging, size))
    })
    .await
    .context("index build panicked")??;
    let remote =
        if matches!(job.action, IndexAction::BloomFilter { .. }) && source.lease.path().is_none() {
            Some(
                prepare_remote_bloom(
                    data_dir,
                    object_store_config.context("remote bloom config missing")?,
                    &source,
                    &staging.0,
                    job,
                    deferred_deletes,
                )
                .await?,
            )
        } else {
            None
        };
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
            &staging_owner.0,
            &attach_job,
            &source,
            IndexAttachOptions {
                index_size,
                remote: remote.as_ref(),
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

/// This maintenance path publishes native catalog pointers, not Iceberg commits.
/// Factory round-tripping enforces the supported native layout; it does not
/// claim universal ownership of arbitrary objects in the configured bucket.
fn validate_bloom_storage(
    source: &IndexSource,
    directory: &Path,
    job: &IndexJob,
    storage: Option<&crate::object_storage::ObjectStorageConfig>,
) -> anyhow::Result<()> {
    if !matches!(job.action, IndexAction::BloomFilter { .. }) {
        return Ok(());
    }
    if let Some(path) = source.segment.local_parquet_path(directory) {
        anyhow::ensure!(
            path == directory.join("data.parquet"),
            "bloom rewrite requires canonical native segment storage; external local Parquet maintenance is unsupported"
        );
        return Ok(());
    }
    let config = storage.context("remote bloom requires native object storage config")?;
    let location = source
        .segment
        .parquet_location
        .as_deref()
        .context("remote bloom identity missing")?;
    let key = crate::object_storage::key_from_s3_url(location, &config.bucket)
        .context("remote bloom source does not match the configured native bucket")?;
    let unversioned = config.segment_key(&job.table_name, &job.segment_id);
    let versioned = key
        .rsplit('/')
        .next()
        .and_then(|name| name.strip_prefix("data-"))
        .and_then(|name| name.strip_suffix(".parquet"))
        .filter(|version| !version.is_empty())
        .is_some_and(|version| {
            key == config.segment_key_versioned(&job.table_name, &job.segment_id, version)
        });
    anyhow::ensure!(
        key == unversioned || versioned,
        "bloom rewrite requires the canonical native segment layout; Iceberg or external Parquet maintenance requires its owning catalog commit (FLA-150)"
    );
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
    let _fence = provider
        .as_ref()
        .map(|provider| {
            provider
                .publication_fence()
                .lock()
                .map_err(|error| anyhow::anyhow!("publication fence poisoned: {error}"))
        })
        .transpose()?;
    let mut cat = catalog
        .write()
        .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?;
    cat.ensure_publication_ready()?;
    let table = cat
        .get_table(&job.table_name)
        .context("index table missing")?;
    if !action_matches(table, &job.action) {
        return Ok(());
    }
    let original = table
        .segments()
        .iter()
        .find(|segment| segment.id == job.segment_id)
        .context("index segment missing")?
        .clone();
    let unmanaged_index = table.reader_policy().is_none().then(|| {
        cat.data_dir()
            .join("tables")
            .join(&job.table_name)
            .join(&job.segment_id)
            .join(STAR_TREE_INDEX_FILENAME)
    });
    cat.clear_segment_index(&job.table_name, &job.segment_id)?;
    if let Err(error) = cat.save() {
        if !error.is::<crate::catalog::CatalogPublicationUncertain>() {
            cat.remove_segment(&job.table_name, &job.segment_id)?;
            cat.add_segment(&job.table_name, original)?;
        }
        return Err(error);
    }
    if let Some(path) = unmanaged_index {
        // Local reader generations retain hardlinks under the same barrier.
        // Retiring the canonical name cannot remove their captured bytes.
        crate::file_lifetime::with_local_mutation(|| {
            anyhow::ensure!(
                cat.get_table(&job.table_name)
                    .is_some_and(|table| action_matches(table, &job.action)),
                "index configuration changed before deletion"
            );
            match std::fs::remove_file(&path) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(error).context("retire unmanaged star-tree index"),
            }
        })?;
    }
    drop(cat);
    if let Some(provider) = provider.as_ref() {
        provider.refresh_immutable_from_catalog_unfenced(catalog, &job.table_name)?;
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
        Ok(Vec::new())
    } else if source.lease.path().is_some() {
        let lease = Arc::clone(&source.lease);
        Ok(tokio::task::spawn_blocking(move || {
            read_segment_batches_from_path(
                lease
                    .path()
                    .context("local index source lease missing path")?,
            )
            .map(|(_, batches)| batches)
        })
        .await
        .context("index data read panicked")??)
    } else {
        let config =
            object_store_config.context("remote index job requires object storage config")?;
        let location = source
            .segment
            .parquet_location
            .as_deref()
            .context("remote identity missing")?;
        let (_, batches) =
            crate::object_storage::read_record_batches(config, location, None).await?;
        batches
            .iter()
            .map(|batch| crate::iceberg_schema::cast_batch_to_schema(batch, source.table.schema()))
            .collect::<anyhow::Result<Vec<_>>>()
    }
}

fn build_staged_index(
    directory: &Path,
    action: &IndexAction,
    table: &crate::catalog::TableMetadata,
    batches: Vec<datafusion::arrow::record_batch::RecordBatch>,
) -> anyhow::Result<Option<u64>> {
    match action {
        IndexAction::StarTree { config, .. } => crate::segment::build_star_tree_from_batches(
            directory,
            batches,
            config,
            table.transform_configs(),
        )
        .map(Some),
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
            inverted_index::build_and_write(directory, &batches, columns)?;
            Ok(None)
        }
        IndexAction::RangeIndex { columns, .. } => {
            crate::ingestion::flush::build_range_indexes_from_batches(
                &batches, directory, columns,
            )?;
            Ok(None)
        }
        IndexAction::BloomFilter { configs, .. } => {
            let schema = batches
                .first()
                .context("bloom source has no batches")?
                .schema();
            let bytes = build_bloom_parquet_bytes(
                &schema,
                &batches,
                configs,
                table.sorted_column(),
                table.no_dictionary_columns(),
            )?;
            write_local_parquet_atomic(directory, &bytes)?;
            crate::compaction::validate_compacted_bloom(directory, Some(configs))?;
            Ok(None)
        }
        IndexAction::DeleteStarTree => Ok(None),
    }
}

struct RemoteBloom {
    location: String,
    // An in-progress upload cannot be collected as an unreferenced root.
    _lease: Arc<crate::file_lifetime::FileLease>,
    retirement: Option<(
        crate::compaction::DeferredDeleteQueue,
        Mutex<Option<String>>,
    )>,
}

impl Drop for RemoteBloom {
    fn drop(&mut self) {
        if let Some((queue, retired)) = &self.retirement {
            match retired.lock() {
                Ok(retired) => crate::compaction::enqueue_deferred_delete(
                    queue,
                    retired.as_deref(),
                    crate::compaction::ORPHAN_DIR_MIN_AGE,
                ),
                Err(error) => tracing::error!("index retirement decision poisoned: {error}"),
            }
        }
    }
}

async fn prepare_remote_bloom(
    data_dir: &Path,
    config: &crate::object_storage::ObjectStorageConfig,
    source: &IndexSource,
    staging: &Path,
    job: &IndexJob,
    deferred_deletes: &crate::compaction::DeferredDeleteQueue,
) -> anyhow::Result<RemoteBloom> {
    let version = uuid::Uuid::new_v4().simple().to_string();
    let location = config.segment_url_versioned(&job.table_name, &job.segment_id, &version);
    let key = config.segment_key_versioned(&job.table_name, &job.segment_id, &version);
    let bytes = tokio::fs::read(staging.join("data.parquet")).await?;
    let authority = crate::file_lifetime::remote_store_config_authority(config)?;
    let table = source.table.clone();
    let root_directory = data_dir.to_owned();
    let upload_location = location.clone();
    let retained_bytes = u64::try_from(bytes.len())?;
    let deferred_deletes = Arc::clone(deferred_deletes);
    let prepared = tokio::task::spawn_blocking(move || {
        let lease = crate::file_lifetime::acquire_remote(
            &crate::file_lifetime::scoped_remote_key(&authority, &upload_location),
        )?;
        crate::compaction::journal_remote_object(
            &root_directory,
            &table,
            &upload_location,
            retained_bytes,
        )?;
        Ok::<_, anyhow::Error>(RemoteBloom {
            retirement: table
                .reader_policy()
                .is_none()
                .then(|| (deferred_deletes, Mutex::new(Some(upload_location.clone())))),
            location: upload_location,
            _lease: lease,
        })
    })
    .await
    .context("remote bloom preparation panicked")??;
    crate::object_storage::put_object_bytes(config, &key, bytes).await?;
    Ok(prepared)
}

fn staged_filenames(action: &IndexAction, remote: bool) -> Vec<String> {
    match action {
        IndexAction::StarTree { .. } => vec![STAR_TREE_INDEX_FILENAME.to_owned()],
        IndexAction::InvertedIndex { .. } => {
            vec![inverted_index::INVERTED_INDEX_FILENAME.to_owned()]
        }
        IndexAction::RangeIndex { columns, .. } => columns
            .iter()
            .map(|column| format!("range_{column}.idx"))
            .collect(),
        IndexAction::BloomFilter { .. } if !remote => vec!["data.parquet".to_owned()],
        IndexAction::BloomFilter { .. } | IndexAction::DeleteStarTree => Vec::new(),
    }
}

fn update_index_metadata(
    segment: &mut crate::catalog::SegmentMetadata,
    action: &IndexAction,
    index_size: Option<u64>,
    remote: Option<&RemoteBloom>,
) {
    match action {
        IndexAction::StarTree { config_hash, .. } => {
            segment.index_config_hash = Some(config_hash.clone());
            segment.index_size_bytes = index_size;
            segment.indexed_at = Some(Utc::now());
        }
        IndexAction::DeleteStarTree => {
            segment.index_config_hash = None;
            segment.index_size_bytes = None;
            segment.indexed_at = None;
        }
        IndexAction::InvertedIndex { config_hash, .. } => {
            segment.inverted_index_hash = Some(config_hash.clone());
        }
        IndexAction::RangeIndex { config_hash, .. } => {
            segment.range_index_hash = Some(config_hash.clone());
        }
        IndexAction::BloomFilter { config_hash, .. } => {
            segment.bloom_filter_hash = Some(config_hash.clone());
            if let Some(remote) = remote {
                segment.parquet_location = Some(remote.location.clone());
            }
        }
    }
}

fn restore_index_files(
    directory: &Path,
    staging: &Path,
    promoted: &[String],
) -> anyhow::Result<()> {
    for filename in promoted.iter().rev() {
        let backup = staging.join(format!("{filename}.previous"));
        if backup.exists() {
            // Restore atomically: interruption must never remove live raw data.
            std::fs::rename(backup, directory.join(filename))?;
        } else {
            std::fs::remove_file(directory.join(filename))?;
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

fn promote_index_files(
    directory: &Path,
    staging: &Path,
    filenames: &[String],
) -> anyhow::Result<Vec<String>> {
    // Validate the whole set before touching any live artifact.
    for filename in filenames {
        anyhow::ensure!(
            staging.join(filename).is_file(),
            "missing staged index artifact {filename}"
        );
    }
    let mut promoted = Vec::new();
    for filename in filenames {
        let live = directory.join(filename);
        let backup = staging.join(format!("{filename}.previous"));
        if live.exists()
            && let Err(error) = std::fs::hard_link(&live, &backup)
        {
            restore_index_files(directory, staging, &promoted)?;
            return Err(error).context("back up previous index artifact");
        }
        #[cfg(test)]
        index_publication_checkpoint(1);
        if let Err(error) = std::fs::rename(staging.join(filename), &live) {
            if backup.exists() {
                std::fs::rename(&backup, &live)?;
            }
            restore_index_files(directory, staging, &promoted)?;
            return Err(error).context("publish staged index artifact");
        }
        #[cfg(test)]
        index_publication_checkpoint(2);
        promoted.push(filename.clone());
    }
    if !promoted.is_empty()
        && let Err(error) =
            std::fs::File::open(directory).and_then(|directory| directory.sync_all())
    {
        restore_index_files(directory, staging, &promoted)?;
        return Err(error).context("sync published index artifacts before catalog commit");
    }
    Ok(promoted)
}

fn journal_index_predecessor(
    directory: &Path,
    table: &crate::catalog::TableMetadata,
    original: &crate::catalog::SegmentMetadata,
    remote: Option<&RemoteBloom>,
) -> anyhow::Result<()> {
    if let Some(remote) = remote {
        let data_dir = directory
            .parent()
            .and_then(Path::parent)
            .and_then(Path::parent)
            .context("index data directory missing")?;
        let predecessor = original
            .parquet_location
            .as_deref()
            .context("remote predecessor missing")?;
        crate::compaction::journal_remote_object(
            data_dir,
            table,
            predecessor,
            original.size_bytes,
        )?;
        anyhow::ensure!(
            remote.location != predecessor,
            "bloom rewrite must have a new object identity"
        );
    }
    Ok(())
}

#[derive(Clone, Copy, Default)]
struct IndexAttachOptions<'a> {
    index_size: Option<u64>,
    remote: Option<&'a RemoteBloom>,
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
        remote,
        provider_registry,
    } = options;
    let provider = provider_registry.and_then(|registry| {
        crate::ingestion::mutable_table_provider::get_table_provider(registry, &job.table_name)
    });
    let _publication = provider
        .as_ref()
        .map(|provider| {
            provider
                .publication_fence()
                .lock()
                .map_err(|error| anyhow::anyhow!("publication fence poisoned: {error}"))
        })
        .transpose()?;
    let mut cat = catalog
        .write()
        .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?;
    cat.ensure_publication_ready()?;
    let Some(table) = cat.get_table(&job.table_name).cloned() else {
        return Ok(false);
    };
    if !source.matches(&table, directory, job)? {
        return Ok(false);
    }
    let original = table
        .segments()
        .iter()
        .find(|segment| segment.id == job.segment_id)
        .context("index segment disappeared")?
        .clone();
    journal_index_predecessor(directory, &table, &original, remote)?;
    // Catalog-first storage-barrier order matches compaction and reader capture.
    let attached = crate::file_lifetime::with_local_mutation(|| {
        if !source.matches(&table, directory, job)? {
            return Ok(false);
        }
        let mut updated = original.clone();
        update_index_metadata(&mut updated, &job.action, index_size, remote);
        let filenames = staged_filenames(&job.action, remote.is_some());
        if matches!(job.action, IndexAction::BloomFilter { .. }) {
            updated.size_bytes = std::fs::metadata(staging.join("data.parquet"))?.len();
        }
        let promoted = promote_index_files(directory, staging, &filenames)?;
        let publication = (|| {
            cat.remove_segment(&job.table_name, &job.segment_id)?;
            cat.add_segment(&job.table_name, updated)?;
            cat.save()
        })();
        if let Err(error) = publication {
            if error.is::<crate::catalog::CatalogPublicationUncertain>() {
                if let Some((_, retirement)) = remote.and_then(|remote| remote.retirement.as_ref())
                {
                    *retirement.lock().map_err(|error| {
                        anyhow::anyhow!("retirement decision poisoned: {error}")
                    })? = None;
                }
            } else {
                cat.remove_segment(&job.table_name, &job.segment_id)?;
                cat.add_segment(&job.table_name, original)?;
                restore_index_files(directory, staging, &promoted)?;
            }
            return Err(error).context("publish index metadata");
        }
        if let Some((_, retirement)) = remote.and_then(|remote| remote.retirement.as_ref()) {
            *retirement
                .lock()
                .map_err(|error| anyhow::anyhow!("retirement decision poisoned: {error}"))? =
                original.parquet_location;
        }
        Ok(true)
    })?;
    drop(cat);
    if attached && let Some(provider) = provider.as_ref() {
        provider.refresh_immutable_from_catalog_unfenced(catalog, &job.table_name)?;
    }
    Ok(attached)
}

/// Serialize record batches to a Parquet byte buffer with the given bloom
/// filter / encoding writer properties. Produced once and then either uploaded
/// to S3 or written to the local segment directory.
fn build_bloom_parquet_bytes(
    schema: &datafusion::arrow::datatypes::SchemaRef,
    batches: &[datafusion::arrow::record_batch::RecordBatch],
    configs: &[BloomFilterColumnConfig],
    sorted_column: Option<&str>,
    no_dictionary_columns: Option<&[String]>,
) -> anyhow::Result<Vec<u8>> {
    let mut buf = Vec::new();
    let sorting = crate::segment::resolve_sorting_columns(schema, sorted_column);
    let props = build_writer_properties(
        Some(configs),
        sorting,
        schema,
        sorted_column,
        no_dictionary_columns,
    );
    let mut writer =
        datafusion::parquet::arrow::ArrowWriter::try_new(&mut buf, Arc::clone(schema), Some(props))
            .context("failed to create ArrowWriter for bloom filter rebuild")?;
    for batch in batches {
        writer
            .write(batch)
            .context("failed to write batch during bloom filter rebuild")?;
    }
    writer
        .close()
        .context("failed to close ArrowWriter for bloom filter rebuild")?;
    Ok(buf)
}

/// Write the rewritten Parquet bytes into the segment dir via tmp + fsync +
/// atomic rename (crash-safe), replacing the existing `data.parquet`.
fn write_local_parquet_atomic(segment_dir: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    use std::io::Write as _;
    let staging_path = segment_dir.join("data.parquet.rebuilding");
    let mut file = std::fs::File::create(&staging_path).with_context(|| {
        format!(
            "failed to create staging Parquet: {}",
            staging_path.display()
        )
    })?;
    file.write_all(bytes)
        .context("failed to write staging Parquet bytes")?;
    file.sync_all()
        .context("failed to fsync staging Parquet before rename")?;
    drop(file);
    let final_path = segment_dir.join("data.parquet");
    std::fs::rename(&staging_path, &final_path).with_context(|| {
        format!(
            "failed to rename {} -> {}",
            staging_path.display(),
            final_path.display()
        )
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
        let catalog = Catalog::load(data_dir).expect("should load empty catalog");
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

    // -- cancel_jobs_for_table tests --

    #[test]
    fn cancel_removes_jobs_for_target_table_only() {
        let tmp = tempfile::TempDir::new().expect("should create temp dir");
        let indexer = create_test_indexer(tmp.path());

        indexer.submit(vec![
            test_job("orders", "seg1", star_tree_build_action()),
            test_job("events", "seg2", star_tree_build_action()),
            test_job("orders", "seg3", star_tree_build_action()),
            test_job("events", "seg4", IndexAction::DeleteStarTree),
            test_job("orders", "seg5", IndexAction::DeleteStarTree),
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

        indexer.submit(vec![test_job("events", "seg1", star_tree_build_action())]);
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
                    inverted_index_hash: None,
                    bloom_filter_hash: None,
                    range_index_hash: None,
                    parquet_location: None,
                },
            )
            .expect("add segment");
            cat.save().expect("save catalog");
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

        let catalog = Catalog::load(data_dir).expect("load catalog");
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
                    created_at: Utc::now(),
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
            cat.save().expect("save catalog");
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
            .set_inverted_index_columns("cities", columns.clone())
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

        // Verify the inverted index file was created.
        let idx_path = seg_dir.join(crate::inverted_index::INVERTED_INDEX_FILENAME);
        assert!(
            idx_path.exists(),
            "inverted.idx should exist after build job"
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
            seg.inverted_index_hash.as_deref(),
            Some(config_hash.as_str()),
            "catalog should have the inverted index config hash"
        );

        // Verify the index is readable and contains expected data.
        let mut file = std::fs::File::open(&idx_path).expect("open inverted.idx");
        let index = crate::inverted_index::InvertedIndex::read_from(&mut file).expect("read index");
        let nyc = index.lookup("city", "NYC");
        assert!(nyc.is_some(), "inverted index should contain city=NYC");
    }

    #[tokio::test]
    async fn bloom_filter_rebuild_rewrites_parquet() {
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

        let catalog = Catalog::load(data_dir).expect("load catalog");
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
                    created_at: Utc::now(),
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
            cat.save().expect("save catalog");
        }

        // Write a Parquet file without bloom filters.
        let seg_dir = data_dir.join("tables").join("cities").join("seg1");
        write_test_parquet_with_strings(&seg_dir.join("data.parquet"));

        // Record original file size for comparison.
        let original_size = std::fs::metadata(seg_dir.join("data.parquet"))
            .expect("parquet metadata")
            .len();

        // Submit a bloom filter rebuild job.
        let configs = vec![BloomFilterColumnConfig {
            column: "city".to_owned(),
            fpp: 0.01,
            ndv: None,
        }];
        let config_hash = crate::catalog::compute_bloom_filter_hash(&configs);
        catalog_arc
            .write()
            .expect("catalog")
            .set_bloom_filter_columns("cities", configs.clone())
            .expect("configure bloom");

        let mut indexer = BackgroundIndexer::new(Arc::clone(&catalog_arc), data_dir.to_path_buf());
        indexer.submit(vec![IndexJob {
            table_name: "cities".to_owned(),
            segment_id: "seg1".to_owned(),
            action: IndexAction::BloomFilter {
                configs,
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
                panic!("timed out waiting for bloom filter job");
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        indexer.shutdown().await;

        // Verify the Parquet file was rewritten (size should differ since
        // bloom filters add per-column metadata).
        let new_size = std::fs::metadata(seg_dir.join("data.parquet"))
            .expect("parquet metadata")
            .len();
        assert_ne!(
            original_size, new_size,
            "Parquet file should be rewritten with different size after adding bloom filters"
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
            seg.bloom_filter_hash.as_deref(),
            Some(config_hash.as_str()),
            "catalog should have the bloom filter config hash"
        );

        // Verify the rewritten Parquet file is still readable.
        let file = std::fs::File::open(seg_dir.join("data.parquet")).expect("open parquet");
        let reader = ParquetRecordBatchReaderBuilder::try_new(file).expect("create reader");
        let batches: Vec<_> = reader
            .build()
            .expect("build reader")
            .collect::<Result<Vec<_>, _>>()
            .expect("read batches");
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(
            total_rows, 3,
            "rewritten Parquet should have same row count"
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

        let catalog = Catalog::load(data_dir).expect("load catalog");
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
                    created_at: Utc::now(),
                    index_config_hash: None,
                    index_size_bytes: None,
                    indexed_at: None,
                    invalid_row_count: None,
                    inverted_index_hash: Some(config_hash.clone()),
                    bloom_filter_hash: None,
                    range_index_hash: None,
                    parquet_location: None,
                },
            )
            .expect("add segment");
            cat.save().expect("save catalog");
        }

        // The segment already has a matching hash — no job should be needed.
        // This tests the detection logic in recover_indexes, but we can verify
        // it by checking that a hash comparison works correctly.
        let seg = {
            let cat = catalog_arc.read().expect("read lock");
            let table = cat.get_table("test").expect("table");
            table.segments()[0].clone()
        };

        let needs_rebuild = match &seg.inverted_index_hash {
            None => true,
            Some(existing) => existing != &config_hash,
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

    #[test]
    fn bloom_filter_hash_deterministic() {
        let configs = vec![
            BloomFilterColumnConfig {
                column: "city".to_owned(),
                fpp: 0.01,
                ndv: None,
            },
            BloomFilterColumnConfig {
                column: "country".to_owned(),
                fpp: 0.05,
                ndv: Some(100),
            },
        ];

        let hash1 = crate::catalog::compute_bloom_filter_hash(&configs);
        let hash2 = crate::catalog::compute_bloom_filter_hash(&configs);
        assert_eq!(hash1, hash2, "same configs should produce same hash");

        // Reversed order should produce the same hash (sorted internally).
        let reversed = vec![configs[1].clone(), configs[0].clone()];
        let hash3 = crate::catalog::compute_bloom_filter_hash(&reversed);
        assert_eq!(
            hash1, hash3,
            "same configs in different order should produce same hash"
        );

        // Different fpp should produce different hash.
        let different = vec![BloomFilterColumnConfig {
            column: "city".to_owned(),
            fpp: 0.05,
            ndv: None,
        }];
        let hash4 = crate::catalog::compute_bloom_filter_hash(&different);
        assert_ne!(hash1, hash4, "different fpp should produce different hash");
    }
    fn staged_inverted_fixture() -> (tempfile::TempDir, Arc<RwLock<Catalog>>, PathBuf, IndexJob) {
        let temp = tempfile::TempDir::new().expect("temporary directory");
        let directory = temp.path().join("tables/cities/seg1");
        write_test_parquet_with_strings(&directory.join("data.parquet"));
        let (schema, _) = read_segment_batches_from_path(&directory.join("data.parquet"))
            .expect("fixture schema");
        let mut catalog = Catalog::load(temp.path()).expect("catalog");
        catalog.create_table("cities", schema).expect("table");
        let columns = vec!["city".to_owned(), "country".to_owned()];
        catalog
            .set_inverted_index_columns("cities", columns.clone())
            .expect("configure inverted");
        catalog
            .add_segment(
                "cities",
                crate::catalog::SegmentMetadata {
                    id: "seg1".to_owned(),
                    row_count: 3,
                    size_bytes: 5000,
                    created_at: Utc::now(),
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
            .expect("segment");
        catalog.save().expect("save");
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
    ) -> tempfile::TempDir {
        let staging = tempfile::TempDir::new_in(directory.parent().expect("table directory"))
            .expect("staging");
        let (_, batches) =
            read_segment_batches_from_path(source.lease.path().expect("local source"))
                .expect("source rows");
        build_staged_index(staging.path(), &job.action, &source.table, batches)
            .expect("build staged index");
        staging
    }

    #[test]
    fn stale_index_job_cannot_attach_after_data_generation_replacement() {
        let (_temp, catalog, directory, job) = staged_inverted_fixture();
        let source = IndexSource::capture(&catalog, &directory, &job, None).expect("pin source");
        let staging = stage_inverted_fixture(&directory, &source, &job);
        let live_index = directory.join(inverted_index::INVERTED_INDEX_FILENAME);
        std::fs::write(&live_index, b"new generation index").expect("current artifact");
        let replacement = directory.join("replacement.parquet");
        write_test_parquet_with_strings(&replacement);
        crate::file_lifetime::with_local_mutation(|| {
            std::fs::rename(replacement, directory.join("data.parquet"))?;
            Ok(())
        })
        .expect("replace generation");
        assert!(
            !attach_staged_index(
                &catalog,
                &directory,
                staging.path(),
                &job,
                &source,
                IndexAttachOptions::default()
            )
            .expect("reject stale build")
        );
        assert_eq!(
            std::fs::read(live_index).expect("live artifact"),
            b"new generation index"
        );
        assert!(
            catalog
                .read()
                .expect("catalog")
                .get_table("cities")
                .expect("table")
                .segments()[0]
                .inverted_index_hash
                .is_none()
        );
    }

    #[test]
    fn changed_config_rejects_staged_index_without_stamping_hash() {
        let (_temp, catalog, directory, job) = staged_inverted_fixture();
        let source = IndexSource::capture(&catalog, &directory, &job, None).expect("pin source");
        let staging = stage_inverted_fixture(&directory, &source, &job);
        catalog
            .write()
            .expect("catalog")
            .set_inverted_index_columns("cities", vec!["country".to_owned()])
            .expect("change config");
        assert!(
            !attach_staged_index(
                &catalog,
                &directory,
                staging.path(),
                &job,
                &source,
                IndexAttachOptions::default()
            )
            .expect("reject changed config")
        );
        assert!(
            !directory
                .join(inverted_index::INVERTED_INDEX_FILENAME)
                .exists()
        );
    }

    #[test]
    fn failed_catalog_save_restores_previous_index_and_metadata() {
        let (temp, catalog, directory, job) = staged_inverted_fixture();
        let source = IndexSource::capture(&catalog, &directory, &job, None).expect("pin source");
        let staging = stage_inverted_fixture(&directory, &source, &job);
        let live_index = directory.join(inverted_index::INVERTED_INDEX_FILENAME);
        std::fs::write(&live_index, b"previous index").expect("previous artifact");
        std::fs::create_dir(temp.path().join("catalog.json.tmp"))
            .expect("force prepublication save failure");
        assert!(
            attach_staged_index(
                &catalog,
                &directory,
                staging.path(),
                &job,
                &source,
                IndexAttachOptions::default()
            )
            .is_err()
        );
        assert_eq!(
            std::fs::read(live_index).expect("restored artifact"),
            b"previous index"
        );
        assert!(
            catalog
                .read()
                .expect("catalog")
                .get_table("cities")
                .expect("table")
                .segments()[0]
                .inverted_index_hash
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
        assert!(build_staged_index(staging.path(), &action, &table, batches).is_err());
        assert!(
            !staging
                .path()
                .join(inverted_index::INVERTED_INDEX_FILENAME)
                .exists()
        );
    }
    #[test]
    fn partial_artifact_promotion_restores_every_previous_file() {
        let live = tempfile::TempDir::new().expect("live directory");
        let staging = tempfile::TempDir::new().expect("staging directory");
        for filename in ["one.idx", "two.idx"] {
            std::fs::write(live.path().join(filename), b"old artifact").expect("old artifact");
            std::fs::write(staging.path().join(filename), b"new artifact").expect("new artifact");
        }
        std::fs::create_dir(staging.path().join("two.idx.previous")).expect("block second backup");
        assert!(
            promote_index_files(
                live.path(),
                staging.path(),
                &["one.idx".to_owned(), "two.idx".to_owned()]
            )
            .is_err()
        );
        for filename in ["one.idx", "two.idx"] {
            assert_eq!(
                std::fs::read(live.path().join(filename)).expect("restored live artifact"),
                b"old artifact"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn local_bloom_rewrite_preserves_captured_generation_and_truthful_metadata() {
        let (temp, catalog, directory, _) = staged_inverted_fixture();
        let configs = vec![BloomFilterColumnConfig {
            column: "city".to_owned(),
            fpp: 0.01,
            ndv: None,
        }];
        catalog
            .write()
            .expect("catalog")
            .set_bloom_filter_columns("cities", configs.clone())
            .expect("bloom config");
        let config_hash = crate::catalog::compute_bloom_filter_hash(&configs);
        let job = test_job(
            "cities",
            "seg1",
            IndexAction::BloomFilter {
                configs: configs.clone(),
                config_hash: config_hash.clone(),
            },
        );
        let captured = crate::file_lifetime::acquire_local(&directory.join("data.parquet"))
            .expect("captured generation");
        let captured_path = captured.path().expect("captured local path");
        let original_bytes = std::fs::read(captured_path).expect("captured bytes");
        let queue = Arc::new(Mutex::new(Vec::new()));
        run_index_job(&catalog, temp.path(), None, &job, &queue, None)
            .await
            .expect("bloom rewrite");
        assert_eq!(
            std::fs::read(captured_path).expect("old reader bytes"),
            original_bytes
        );
        assert_ne!(
            captured.generation(),
            Some(
                crate::file_lifetime::local_generation(&directory.join("data.parquet"))
                    .expect("new generation")
                    .as_str()
            )
        );
        crate::compaction::validate_compacted_bloom(&directory, Some(&configs))
            .expect("physical bloom coverage");
        let (_, rows) =
            read_segment_batches_from_path(&directory.join("data.parquet")).expect("new rows");
        assert_eq!(
            rows.iter()
                .map(datafusion::arrow::record_batch::RecordBatch::num_rows)
                .sum::<usize>(),
            3
        );
        assert_eq!(
            catalog
                .read()
                .expect("catalog")
                .get_table("cities")
                .expect("table")
                .segments()[0]
                .bloom_filter_hash
                .as_deref(),
            Some(config_hash.as_str())
        );
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bloom_restart_keeps_raw_data_at_both_atomic_publication_boundaries() {
        use datafusion::arrow::array::{Int64Array, StringArray};
        use datafusion::prelude::SessionContext;

        for crash_stage in [1, 2] {
            let (temp, catalog, directory, _) = staged_inverted_fixture();
            let configs = vec![BloomFilterColumnConfig {
                column: "city".to_owned(),
                fpp: 0.01,
                ndv: None,
            }];
            {
                let mut cat = catalog.write().expect("catalog");
                cat.set_bloom_filter_columns("cities", configs.clone())
                    .expect("bloom config");
                cat.save().expect("persist prepublication catalog");
            }
            let job = test_job(
                "cities",
                "seg1",
                IndexAction::BloomFilter {
                    config_hash: crate::catalog::compute_bloom_filter_hash(&configs),
                    configs: configs.clone(),
                },
            );
            let source = IndexSource::capture(&catalog, &directory, &job, None).expect("source");
            let (_, batches) =
                read_segment_batches_from_path(source.lease.path().expect("local source"))
                    .expect("rows");
            let staging = temp.path().join(".index-builds/interrupted");
            std::fs::create_dir_all(&staging).expect("staging");
            build_staged_index(&staging, &job.action, &source.table, batches)
                .expect("real staged bloom");
            INDEX_PUBLICATION_CRASH.with(|point| point.set(crash_stage));
            let interrupted = std::panic::catch_unwind(|| {
                promote_index_files(&directory, &staging, &["data.parquet".to_owned()])
            });
            INDEX_PUBLICATION_CRASH.with(|point| point.set(0));
            assert!(
                interrupted.is_err(),
                "crash checkpoint must interrupt actual promotion"
            );
            drop(source);
            drop(catalog);
            // Reproduce startup cleanup without running any rollback path.
            cleanup_interrupted_index_builds(temp.path()).expect("startup cleanup");
            let reopened = Arc::new(RwLock::new(
                Catalog::load(temp.path()).expect("restart catalog"),
            ));
            assert!(
                reopened
                    .read()
                    .expect("catalog")
                    .get_table("cities")
                    .expect("table")
                    .segments()[0]
                    .bloom_filter_hash
                    .is_none(),
                "an interrupted build must not falsely stamp completion"
            );
            let actual_bloom =
                crate::compaction::validate_compacted_bloom(&directory, Some(&configs));
            assert_eq!(actual_bloom.is_ok(), crash_stage == 2);
            let schema = crate::schema_provider::OlapSchema::new(
                reopened,
                Arc::new(crate::index_cache::InvertedIndexCache::new(1024 * 1024)),
                Arc::new(crate::index_cache::BloomFilterCache::new(1024 * 1024)),
                None,
                Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
            );
            let context = SessionContext::new();
            context
                .catalog("datafusion")
                .expect("default catalog")
                .register_schema("public", Arc::new(schema))
                .expect("register restarted schema");
            let batches = context
                .sql("SELECT city, population FROM cities ORDER BY city")
                .await
                .expect("restart query")
                .collect()
                .await
                .expect("restart rows");
            let mut actual = Vec::new();
            for batch in batches {
                let cities = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("typed city");
                let populations = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("typed population");
                for row in 0..batch.num_rows() {
                    actual.push((cities.value(row).to_owned(), populations.value(row)));
                }
            }
            assert_eq!(
                actual,
                vec![
                    ("Berlin".to_owned(), 3_700_000),
                    ("LA".to_owned(), 4_000_000),
                    ("NYC".to_owned(), 8_000_000)
                ]
            );
        }
    }

    #[tokio::test]
    async fn bloom_job_rejects_external_local_pointer_without_stamping_coverage() {
        let (temp, catalog, directory, _) = staged_inverted_fixture();
        let external = temp.path().join("external.parquet");
        let native = directory.join("data.parquet");
        std::fs::rename(&native, &external).expect("external data placement");
        let original = std::fs::read(&external).expect("external bytes");
        let configs = vec![BloomFilterColumnConfig {
            column: "city".to_owned(),
            fpp: 0.01,
            ndv: None,
        }];
        {
            let mut cat = catalog.write().expect("catalog");
            cat.set_bloom_filter_columns("cities", configs.clone())
                .expect("bloom config");
            let mut segment = cat.get_table("cities").expect("table").segments()[0].clone();
            segment.parquet_location = Some(external.to_string_lossy().into_owned());
            cat.remove_segment("cities", "seg1")
                .expect("remove old pointer");
            cat.add_segment("cities", segment)
                .expect("external pointer");
            cat.save().expect("save external pointer");
        }
        let job = test_job(
            "cities",
            "seg1",
            IndexAction::BloomFilter {
                config_hash: crate::catalog::compute_bloom_filter_hash(&configs),
                configs,
            },
        );
        let queue = Arc::new(Mutex::new(Vec::new()));
        assert!(
            run_index_job(&catalog, temp.path(), None, &job, &queue, None)
                .await
                .is_err()
        );
        assert!(
            !native.exists(),
            "unsupported external rewrite cannot create a misleading native copy"
        );
        assert_eq!(
            std::fs::read(external).expect("external data preserved"),
            original
        );
        assert!(
            catalog
                .read()
                .expect("catalog")
                .get_table("cities")
                .expect("table")
                .segments()[0]
                .bloom_filter_hash
                .is_none()
        );
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bloom_rejects_iceberg_and_noncanonical_remote_layouts_without_mutation() {
        use futures::TryStreamExt as _;
        use object_store::ObjectStoreExt as _;
        for object_key in [
            "warehouse/iceberg/data/file.parquet",
            "tables/other/seg1/data.parquet",
            "tables/cities/other/data-version.parquet",
        ] {
            let (temp, catalog, directory, _) = staged_inverted_fixture();
            let config = crate::object_storage::ObjectStorageConfig {
                endpoint: crate::object_storage::IN_MEMORY_ENDPOINT.to_owned(),
                bucket: format!("indexer-boundary-{}", uuid::Uuid::new_v4()),
                access_key_id: String::new(),
                secret_access_key: String::new(),
                region: "test".to_owned(),
                allow_http: true,
            };
            let location = format!("s3://{}/{object_key}", config.bucket);
            let original = std::fs::read(directory.join("data.parquet")).unwrap();
            crate::object_storage::put_object_bytes(&config, object_key, original.clone())
                .await
                .unwrap();
            let configs = vec![BloomFilterColumnConfig {
                column: "city".to_owned(),
                fpp: 0.01,
                ndv: None,
            }];
            {
                let mut cat = catalog.write().unwrap();
                cat.set_bloom_filter_columns("cities", configs.clone())
                    .unwrap();
                let mut segment = cat.get_table("cities").unwrap().segments()[0].clone();
                segment.parquet_location = Some(location.clone());
                cat.remove_segment("cities", "seg1").unwrap();
                cat.add_segment("cities", segment).unwrap();
                cat.save().unwrap();
            }
            let persisted = std::fs::read(temp.path().join("catalog.json")).unwrap();
            let job = test_job(
                "cities",
                "seg1",
                IndexAction::BloomFilter {
                    config_hash: crate::catalog::compute_bloom_filter_hash(&configs),
                    configs,
                },
            );
            let queue = Arc::new(Mutex::new(Vec::new()));
            assert!(
                run_index_job(&catalog, temp.path(), Some(&config), &job, &queue, None)
                    .await
                    .is_err()
            );
            assert_eq!(
                std::fs::read(temp.path().join("catalog.json")).unwrap(),
                persisted
            );
            assert!(!temp.path().join(".index-builds").exists());
            assert!(queue.lock().unwrap().is_empty());
            let store = crate::object_storage::build_object_store(&config).unwrap();
            let objects: Vec<_> = store.list(None).try_collect().await.unwrap();
            assert_eq!(
                objects.len(),
                1,
                "refusal must never upload a native replacement"
            );
            assert_eq!(
                store
                    .get(&object_store::path::Path::from(object_key))
                    .await
                    .unwrap()
                    .bytes()
                    .await
                    .unwrap()
                    .as_ref(),
                original.as_slice()
            );
            let cat = catalog.read().unwrap();
            let segment = &cat.get_table("cities").unwrap().segments()[0];
            assert_eq!(segment.parquet_location.as_deref(), Some(location.as_str()));
            assert!(segment.bloom_filter_hash.is_none());
        }
    }

    #[test]
    fn bloom_storage_guard_accepts_both_native_key_factories() {
        let (temp, catalog, directory, _) = staged_inverted_fixture();
        let config = crate::object_storage::ObjectStorageConfig {
            endpoint: crate::object_storage::IN_MEMORY_ENDPOINT.to_owned(),
            bucket: format!("indexer-layout-{}", uuid::Uuid::new_v4()),
            access_key_id: String::new(),
            secret_access_key: String::new(),
            region: "test".to_owned(),
            allow_http: true,
        };
        let configs = vec![BloomFilterColumnConfig {
            column: "city".to_owned(),
            fpp: 0.01,
            ndv: None,
        }];
        let job = test_job(
            "cities",
            "seg1",
            IndexAction::BloomFilter {
                config_hash: crate::catalog::compute_bloom_filter_hash(&configs),
                configs,
            },
        );
        let authority = crate::file_lifetime::remote_store_config_authority(&config).unwrap();
        for location in [
            config.segment_url("cities", "seg1"),
            config.segment_url_versioned("cities", "seg1", "abc123"),
        ] {
            let mut cat = catalog.write().unwrap();
            let mut segment = cat.get_table("cities").unwrap().segments()[0].clone();
            segment.parquet_location = Some(location);
            cat.remove_segment("cities", "seg1").unwrap();
            cat.add_segment("cities", segment).unwrap();
            drop(cat);
            let source =
                IndexSource::capture(&catalog, &directory, &job, Some(&authority)).unwrap();
            validate_bloom_storage(&source, &directory, &job, Some(&config)).unwrap();
        }
        assert!(!temp.path().join(".index-builds").exists());
    }
}
