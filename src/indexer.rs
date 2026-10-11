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
#[derive(Debug)]
pub struct IndexJob {
    pub table_name: String,
    pub segment_id: String,
    pub action: IndexAction,
}

/// The action to perform on a segment's index.
///
/// Each variant carries the data needed to execute that specific action,
/// keeping the `IndexJob` struct clean and avoiding optional fields.
#[derive(Debug)]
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

                process_job(&catalog, &data_dir, object_store_config.as_deref(), &job).await;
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
async fn process_job(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
    job: &IndexJob,
) {
    let segment_dir = data_dir
        .join("tables")
        .join(&job.table_name)
        .join(&job.segment_id);

    // DeleteStarTree only touches a local index file — no segment data needed.
    if matches!(job.action, IndexAction::DeleteStarTree) {
        if let Err(e) = process_delete_star_tree(catalog, &segment_dir, job).await {
            eprintln!(
                "Error: failed to delete star-tree index for segment '{}' in table '{}': {e:#}",
                job.segment_id, job.table_name,
            );
        }
        return;
    }

    // Every other action needs the segment's record batches. Read them into
    // memory: streamed from object storage for S3-backed segments (no local
    // copy — compute/storage separation), or read from the local file
    // otherwise. Without this an S3 segment's index build fails with "No such
    // file" → no indexes → analytics full-scans (FLA-108 bug #2).
    let (batches, parquet_location) = match load_segment_batches(
        catalog,
        object_store_config,
        &job.table_name,
        &job.segment_id,
        &segment_dir,
    )
    .await
    {
        Ok(v) => v,
        Err(e) => {
            eprintln!(
                "Error: failed to read segment '{}' in table '{}' for indexing: {e:#}",
                job.segment_id, job.table_name,
            );
            return;
        }
    };

    if batches.is_empty() {
        return;
    }

    // S3 target (URL + store config) for actions that write back to object
    // storage — only the bloom rewrite, which produces a new Parquet.
    let s3 = parquet_location.as_deref().zip(object_store_config);

    let result = match &job.action {
        IndexAction::StarTree {
            config,
            config_hash,
        } => process_star_tree(catalog, &segment_dir, job, batches, config, config_hash).await,
        IndexAction::DeleteStarTree => unreachable!("handled above"),
        IndexAction::InvertedIndex {
            columns,
            config_hash,
        } => {
            process_inverted_index(catalog, &segment_dir, job, batches, columns, config_hash).await
        }
        IndexAction::BloomFilter {
            configs,
            config_hash,
        } => {
            process_bloom_filter(
                catalog,
                &segment_dir,
                job,
                batches,
                configs,
                config_hash,
                s3,
            )
            .await
        }
        IndexAction::RangeIndex {
            columns,
            config_hash,
        } => process_range_index(catalog, &segment_dir, job, batches, columns, config_hash).await,
    };

    if let Err(e) = result {
        eprintln!(
            "Error: index job ({:?}) failed for segment '{}' in table '{}': {e:#}",
            job.action, job.segment_id, job.table_name,
        );
    }
}

/// Read a segment's record batches into memory for indexing.
///
/// For S3-backed segments (catalog `parquet_location` is set) the Parquet is
/// streamed from object storage via ranged reads — nothing is written to local
/// disk (compute/storage separation: raw data stays in S3). Local segments are
/// read from `segment_dir/data.parquet`. Returns the schema, batches, and the
/// `parquet_location` (`Some` for S3 — the bloom rewrite re-uploads to it).
async fn load_segment_batches(
    catalog: &Arc<RwLock<Catalog>>,
    object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
    table_name: &str,
    segment_id: &str,
    segment_dir: &Path,
) -> anyhow::Result<(
    Vec<datafusion::arrow::record_batch::RecordBatch>,
    Option<String>,
)> {
    let parquet_location: Option<String> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.get_table(table_name)
            .and_then(|t| t.segments().iter().find(|s| s.id == segment_id))
            .and_then(|s| s.parquet_location.clone())
    };
    // Declared schema (ms precision) for the µs→ms cast of an S3 read below.
    let declared_schema: Option<datafusion::arrow::datatypes::SchemaRef> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.get_table(table_name).map(|t| t.schema().clone())
    };

    if let Some(ref url) = parquet_location {
        let config = object_store_config.with_context(|| {
            format!(
                "segment '{segment_id}' in table '{table_name}' is stored in S3 ({url}) but the \
                 indexer has no object storage config — restart with --s3-endpoint and --s3-bucket"
            )
        })?;
        let (_, batches) = crate::object_storage::read_record_batches(config, url, None)
            .await
            .with_context(|| {
                format!("failed to stream S3 Parquet for segment '{segment_id}' to build index")
            })?;
        // An owned M3 segment's parquet_location is the Iceberg copy (timestamps
        // stored as µs); cast back to the table's declared precision (ms) so a
        // rebuilt index over a ms timestamp column matches query predicates.
        // No-op for non-timestamp columns and for M2 copies already written in ms.
        let batches = match declared_schema {
            Some(schema) => batches
                .iter()
                .map(|b| crate::iceberg_schema::cast_batch_to_schema(b, &schema))
                .collect::<anyhow::Result<Vec<_>>>()
                .with_context(|| {
                    format!("cast rebuilt-index batches to declared schema for '{segment_id}'")
                })?,
            None => batches,
        };
        Ok((batches, parquet_location))
    } else {
        let (_, batches) = read_segment_batches_with_schema(segment_dir)?;
        Ok((batches, None))
    }
}

/// Build or rebuild a star-tree index from a segment's in-memory batches.
async fn process_star_tree(
    catalog: &Arc<RwLock<Catalog>>,
    segment_dir: &Path,
    job: &IndexJob,
    batches: Vec<datafusion::arrow::record_batch::RecordBatch>,
    config: &StarTreeConfig,
    config_hash: &str,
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

    // CPU-heavy build off the async runtime.
    let seg_dir = segment_dir.to_path_buf();
    let config = config.clone();
    let index_size = tokio::task::spawn_blocking(move || {
        crate::segment::build_star_tree_from_batches(
            &seg_dir,
            batches,
            &config,
            transforms.as_deref(),
        )
    })
    .await
    .context("star-tree build task panicked")?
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
            config_hash,
            index_size,
            now,
        )
        .with_context(|| format!("failed to update catalog for segment '{}'", job.segment_id))?;

        cat.save()
            .context("failed to save catalog after index build")?;
    }

    println!(
        "Built star-tree index for segment '{}' in table '{}' ({index_size} bytes)",
        job.segment_id, job.table_name,
    );

    Ok(())
}

/// Delete a star-tree index file and clear the catalog metadata.
async fn process_delete_star_tree(
    catalog: &Arc<RwLock<Catalog>>,
    segment_dir: &Path,
    job: &IndexJob,
) -> anyhow::Result<()> {
    let idx_path = segment_dir.join(STAR_TREE_INDEX_FILENAME);

    let managed = {
        let catalog = catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?;
        catalog
            .get_table(&job.table_name)
            .context("index table missing")?
            .reader_policy()
            .is_some()
    };
    if !managed && idx_path.exists() {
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

/// Build or rebuild an inverted index for a segment.
///
/// Reads the segment's `data.parquet` into `RecordBatch`es, builds the
/// inverted index for the specified columns, and writes `inverted.idx`
/// atomically (write to `.tmp`, fsync, rename).
async fn process_inverted_index(
    catalog: &Arc<RwLock<Catalog>>,
    segment_dir: &Path,
    job: &IndexJob,
    batches: Vec<datafusion::arrow::record_batch::RecordBatch>,
    columns: &[String],
    config_hash: &str,
) -> anyhow::Result<()> {
    // CPU-heavy work: build and write the inverted index.
    let seg_dir = segment_dir.to_path_buf();
    let cols = columns.to_vec();
    tokio::task::spawn_blocking(move || inverted_index::build_and_write(&seg_dir, &batches, &cols))
        .await
        .context("inverted index build task panicked")?
        .with_context(|| {
            format!(
                "inverted index build failed for segment '{}'",
                job.segment_id
            )
        })?;

    // Update the catalog with the new inverted index hash.
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        cat.update_segment_inverted_index(&job.table_name, &job.segment_id, config_hash)
            .with_context(|| {
                format!(
                    "failed to update catalog inverted index for segment '{}'",
                    job.segment_id
                )
            })?;

        cat.save()
            .context("failed to save catalog after inverted index build")?;
    }

    println!(
        "Built inverted index for segment '{}' in table '{}' (columns: {columns:?})",
        job.segment_id, job.table_name,
    );

    Ok(())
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

/// Rewrite a segment's Parquet with bloom filter properties.
///
/// The Parquet is rebuilt in memory once, then for S3-backed segments
/// (`s3 = Some`) PUT back to the same object-storage key (no local file is
/// written), or for local segments written into the segment dir via an atomic
/// rename.
async fn process_bloom_filter(
    catalog: &Arc<RwLock<Catalog>>,
    segment_dir: &Path,
    job: &IndexJob,
    batches: Vec<datafusion::arrow::record_batch::RecordBatch>,
    configs: &[BloomFilterColumnConfig],
    config_hash: &str,
    s3: Option<(&str, &crate::object_storage::ObjectStorageConfig)>,
) -> anyhow::Result<()> {
    // Read the sorted column and no-dictionary column configs from the catalog
    // so we can preserve encoding metadata when rewriting the Parquet file.
    let (sorted_column, no_dictionary_columns) = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table = cat.get_table(&job.table_name);
        let sc = table.and_then(|t| t.sorted_column().map(String::from));
        let ndc = table.and_then(|t| t.no_dictionary_columns().map(<[_]>::to_vec));
        drop(cat);
        (sc, ndc)
    };

    let schema = batches[0].schema();
    let configs_owned = configs.to_vec();
    let bytes = tokio::task::spawn_blocking(move || {
        build_bloom_parquet_bytes(
            &schema,
            &batches,
            &configs_owned,
            sorted_column.as_deref(),
            no_dictionary_columns.as_deref(),
        )
    })
    .await
    .context("bloom filter rebuild task panicked")?
    .with_context(|| {
        format!(
            "bloom filter rebuild failed for segment '{}'",
            job.segment_id
        )
    })?;

    if let Some((url, config)) = s3 {
        // S3-backed: PUT the rewritten Parquet to the same key. Object storage
        // stays authoritative and no local file is written.
        let key = crate::object_storage::key_from_s3_url(url, &config.bucket)
            .with_context(|| format!("malformed S3 parquet_location URL: {url}"))?;
        crate::object_storage::put_object_bytes(config, key, bytes)
            .await
            .with_context(|| {
                format!(
                    "failed to upload bloom-rewritten segment '{}' to S3",
                    job.segment_id
                )
            })?;
    } else {
        write_local_parquet_atomic(segment_dir, &bytes)?;
    }

    // Update the catalog with the new bloom filter hash.
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        cat.update_segment_bloom_filter(&job.table_name, &job.segment_id, config_hash)
            .with_context(|| {
                format!(
                    "failed to update catalog bloom filter for segment '{}'",
                    job.segment_id
                )
            })?;

        cat.save()
            .context("failed to save catalog after bloom filter rebuild")?;
    }

    println!(
        "Rebuilt Parquet with bloom filters for segment '{}' in table '{}'",
        job.segment_id, job.table_name,
    );

    Ok(())
}

/// Build or rebuild a range index for a segment.
///
/// Reads the segment's `data.parquet` into `RecordBatch`es, builds a
/// `RangeBitmap` for each specified column, and writes
/// `range_{column}.idx` atomically (write to `.tmp`, fsync, rename).
async fn process_range_index(
    catalog: &Arc<RwLock<Catalog>>,
    segment_dir: &Path,
    job: &IndexJob,
    batches: Vec<datafusion::arrow::record_batch::RecordBatch>,
    columns: &[String],
    config_hash: &str,
) -> anyhow::Result<()> {
    let cols = columns.to_vec();
    let seg_dir = segment_dir.to_path_buf();
    tokio::task::spawn_blocking(move || {
        crate::ingestion::flush::build_range_indexes_from_batches(&batches, &seg_dir, &cols)
    })
    .await
    .context("range index build task panicked")?
    .with_context(|| format!("range index build failed for segment '{}'", job.segment_id))?;

    // Update the catalog with the new range index hash.
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        cat.update_segment_range_index(&job.table_name, &job.segment_id, config_hash)
            .with_context(|| {
                format!(
                    "failed to update catalog range index for segment '{}'",
                    job.segment_id
                )
            })?;

        cat.save()
            .context("failed to save catalog after range index build")?;
    }

    println!(
        "Built range index for segment '{}' in table '{}' (columns: {columns:?})",
        job.segment_id, job.table_name,
    );

    Ok(())
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Read all record batches and the schema from a segment's `data.parquet`.
fn read_segment_batches_with_schema(
    segment_dir: &Path,
) -> anyhow::Result<(
    datafusion::arrow::datatypes::SchemaRef,
    Vec<datafusion::arrow::record_batch::RecordBatch>,
)> {
    let parquet_path = segment_dir.join("data.parquet");
    let file = std::fs::File::open(&parquet_path)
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
}
