use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use roaring::RoaringBitmap;
use tokio::task::JoinHandle;

use object_store::ObjectStoreExt as _;

use crate::bitmap_registry::BitmapRegistry;
use crate::catalog::Catalog;
use crate::column_cache::DecodedColumnCache;
use crate::ingestion::mutable_table_provider::TableProviderRegistry;
use crate::object_storage::ObjectStorageConfig;
use crate::parquet_metadata_cache::ParquetMetadataCache;
use crate::parquet_segment::ParquetSegment;
use crate::segment::build_writer_properties;
use crate::segment_query::filter_batches_by_bitmap;
use crate::upsert::PkIndexRegistry;

/// A list of `(table_name, segment_id)` pairs identifying segments.
type SegmentList = Vec<(String, String)>;

/// An S3 object that has become unreferenced (superseded by a compaction
/// rewrite, or belonging to a fully-dead segment) and is queued for deletion
/// once the grace period elapses.
///
/// Deleting the object immediately is the FLA-117 bug: an in-flight query that
/// planned against the old `parquet_location` lazily GETs row-group byte ranges
/// at exec time, so removing the object mid-scan produces a Parquet range/decode
/// error → HTTP 500. We instead record WHEN the object became unreferenced and
/// only delete it after `eligible_after`, by which point any reader that planned
/// against it has drained.
#[derive(Clone, Debug)]
struct DeferredDelete {
    /// The `s3://…` URL of the now-unreferenced object.
    s3_url: String,
    /// Wall-clock instant after which the object is safe to physically delete.
    eligible_after: DateTime<Utc>,
}

/// Shared, lock-light queue of S3 objects awaiting deferred deletion.
///
/// Owned by [`BackgroundCompactionTask`] and shared with each scan pass. Queries
/// never touch it, so its lock never serializes the read path. The lock is held
/// only to push or to swap out the drained batch — never across an `.await` of
/// the actual `store.delete`.
type DeferredDeleteQueue = Arc<Mutex<Vec<DeferredDelete>>>;

/// Enqueue an `s3://` object for deferred deletion `grace` from now.
///
/// Non-S3 URLs (or `None`) are ignored — only object-storage objects need the
/// drain-protection grace; local segment directories are swept separately by
/// [`remove_orphan_segment_dirs`].
fn enqueue_deferred_delete(queue: &DeferredDeleteQueue, s3_url: Option<&str>, grace: Duration) {
    let Some(url) = s3_url else { return };
    if !url.starts_with("s3://") {
        return;
    }
    let eligible_after = Utc::now()
        + chrono::Duration::from_std(grace)
            .expect("grace duration exceeds chrono i64::MAX nanoseconds (~292 years)");
    match queue.lock() {
        Ok(mut q) => q.push(DeferredDelete {
            s3_url: url.to_owned(),
            eligible_after,
        }),
        Err(e) => tracing::warn!(
            "compaction: deferred-delete queue poisoned, dropping enqueue of '{url}': {e}"
        ),
    }
}

/// Drain and physically delete every queued object whose grace has elapsed.
///
/// Called once per scan pass. Entries not yet eligible are retained. A delete
/// that fails (e.g. the object is already gone) is non-fatal: it is logged and
/// the entry is dropped, since a failed delete of an unreferenced object never
/// affects correctness.
fn drain_deferred_deletes(
    queue: &DeferredDeleteQueue,
    config: Option<&ObjectStorageConfig>,
    now: DateTime<Utc>,
    decoded_column_cache: Option<&DecodedColumnCache>,
) {
    let Some(config) = config else { return };
    let authority = match crate::file_lifetime::remote_store_config_authority(config) {
        Ok(authority) => authority,
        Err(error) => {
            tracing::warn!("compaction: invalid deferred-delete storage authority: {error:#}");
            return;
        }
    };

    // Take only the eligible entries out under the lock; keep the rest. The
    // lock is released before any `store.delete().await` so scans never block.
    let due: Vec<DeferredDelete> = {
        let mut q = match queue.lock() {
            Ok(q) => q,
            Err(e) => {
                tracing::warn!("compaction: deferred-delete queue poisoned, skipping drain: {e}");
                return;
            }
        };
        let (due, pending): (Vec<_>, Vec<_>) = q.drain(..).partition(|d| d.eligible_after <= now);
        *q = pending;
        due
    };

    if due.is_empty() {
        return;
    }

    let store = match crate::object_storage::build_object_store(config) {
        Ok(store) => store,
        Err(e) => {
            tracing::warn!("compaction: failed to build S3 store for deferred deletes: {e:#}");
            return;
        }
    };
    let handle = tokio::runtime::Handle::current();
    for entry in due {
        let Some(key) = crate::object_storage::key_from_s3_url(&entry.s3_url, &config.bucket)
        else {
            tracing::warn!(
                "compaction: malformed deferred-delete URL '{}', dropping",
                entry.s3_url
            );
            continue;
        };
        let obj_path = object_store::path::Path::from(key);
        let lease_key = crate::file_lifetime::scoped_remote_key(&authority, &entry.s3_url);
        match crate::file_lifetime::try_retire_remote(&lease_key) {
            Ok(true) => {}
            Ok(false) => {
                match queue.lock() {
                    Ok(mut pending) => pending.push(entry),
                    Err(error) => tracing::error!(
                        "compaction: cannot preserve leased deferred delete: {error}"
                    ),
                }
                continue;
            }
            Err(error) => {
                tracing::error!("compaction: cannot retire leased object: {error:#}");
                continue;
            }
        }
        let deleted = handle.block_on(store.delete(&obj_path));
        if let Err(error) = crate::file_lifetime::finish_remote_retirement(&lease_key) {
            tracing::error!("compaction: cannot release completed remote retirement: {error:#}");
        }
        // A query planned before logical retirement can fill during the grace
        // window. Physical deletion retires those late cache fills as well.
        if let Some(cache) = decoded_column_cache {
            cache.invalidate_location(&entry.s3_url);
        }
        match deleted {
            Ok(()) => tracing::debug!(
                "compaction: deferred-deleted superseded S3 object '{}'",
                entry.s3_url
            ),
            Err(e) => tracing::warn!(
                "compaction: deferred delete of '{}' failed (already gone?): {e:#}",
                entry.s3_url
            ),
        }
    }
}

/// Shared infrastructure parameters threaded through compaction functions.
///
/// Bundles the catalog, directories, registries, and object storage config
/// that every stage of the compaction pipeline needs. Passing a single
/// `&CompactionContext` instead of eight individual arguments keeps function
/// signatures below the `clippy::too_many_arguments` threshold without
/// artificially grouping unrelated concerns.
struct CompactionContext<'a> {
    catalog: &'a Arc<RwLock<Catalog>>,
    data_dir: &'a std::path::Path,
    bitmap_registry: &'a BitmapRegistry,
    pk_index_registry: &'a PkIndexRegistry,
    provider_registry: &'a TableProviderRegistry,
    parquet_metadata_cache: &'a ParquetMetadataCache,
    decoded_column_cache: Option<&'a DecodedColumnCache>,
    object_store_config: Option<&'a ObjectStorageConfig>,
    shared_validity_store: Option<&'a (Arc<ObjectStorageConfig>, Arc<str>)>,
    /// Queue of superseded S3 objects awaiting deferred deletion (FLA-117).
    /// Enqueues here protect in-flight readers from a mid-scan object delete.
    deferred_deletes: &'a DeferredDeleteQueue,
    /// Grace period applied when enqueuing a superseded object: the object is
    /// not physically deleted until `now + orphan_grace`, by which point readers
    /// that planned against it have drained.
    orphan_grace: Duration,
}

/// Minimum age of an unreferenced segment directory before the orphan
/// sweep deletes it. The grace period lets in-flight queries that hold a
/// provider snapshot referencing a just-deleted segment finish before the
/// files disappear, and protects segment directories that a concurrent
/// flush has written but not yet added to the catalog.
const ORPHAN_DIR_MIN_AGE: Duration = Duration::from_hours(1);

// ---------------------------------------------------------------------------
// CompactionPolicy
// ---------------------------------------------------------------------------

/// Thresholds that control when a segment is eligible for compaction.
#[derive(Clone)]
pub struct CompactionPolicy {
    /// Segments younger than this are not compacted — avoids rewriting
    /// recently created segments that are still receiving upsert traffic.
    pub min_segment_age: Duration,
    /// Minimum number of invalid rows before compaction is worthwhile.
    pub min_invalid_rows: usize,
    /// Minimum ratio of invalid rows to total rows (0.0 – 1.0).
    pub min_invalid_ratio: f64,
    /// How often the background task scans the catalog.
    pub scan_interval: Duration,
}

impl Default for CompactionPolicy {
    fn default() -> Self {
        Self {
            // S3-backed segments carrying an upsert validity bitmap cannot be
            // scanned until compaction materializes the invalidations (the
            // segment-query guard rejects them). A 1-hour floor left freshly
            // flushed upsert segments UNQUERYABLE for up to an hour under heavy
            // churn (observed wedging the profiles dashboard after a reprocess).
            // A few minutes still amortizes compaction cost while keeping the
            // unqueryable window short. The orphan-dir physical-delete guard
            // (ORPHAN_DIR_MIN_AGE) stays at 1h to protect in-flight queries.
            min_segment_age: Duration::from_mins(2),
            min_invalid_rows: 1000,
            min_invalid_ratio: 0.20,
            scan_interval: Duration::from_mins(1),
        }
    }
}

// ---------------------------------------------------------------------------
// BackgroundCompactionTask
// ---------------------------------------------------------------------------

/// Periodically scans upsert-enabled tables for segments with significant
/// invalid (superseded) rows and rewrites them with only live rows, reclaiming
/// disk space.
///
/// Structural twin of [`crate::retention::BackgroundRetentionTask`]: uses
/// `Arc<RwLock<Catalog>>`, `AtomicBool` for shutdown, and a `JoinHandle` for
/// the background loop.
#[derive(Debug)]
pub struct BackgroundCompactionTask {
    catalog: Arc<RwLock<Catalog>>,
    data_dir: PathBuf,
    bitmap_registry: BitmapRegistry,
    pk_index_registry: PkIndexRegistry,
    provider_registry: TableProviderRegistry,
    parquet_metadata_cache: Arc<ParquetMetadataCache>,
    decoded_column_cache: Option<Arc<DecodedColumnCache>>,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
    policy: CompactionPolicy,
    /// Optional S3/MinIO configuration for segments stored in object storage.
    /// When set, compaction downloads remote Parquet files, compacts them locally,
    /// re-uploads the result, and deletes the old S3 objects.
    object_store_config: Option<Arc<ObjectStorageConfig>>,
    shared_validity_store: Option<(Arc<ObjectStorageConfig>, Arc<str>)>,
    /// Queue of superseded S3 objects awaiting deferred deletion (FLA-117).
    /// Shared between the scan body (which enqueues) and the loop (which drains
    /// eligible entries each pass). Queries never touch this.
    deferred_deletes: DeferredDeleteQueue,
    /// Grace period before a superseded S3 object is physically deleted. Defaults
    /// to [`ORPHAN_DIR_MIN_AGE`] (1h); tests set it near zero. This is the window
    /// that lets in-flight readers holding the old `parquet_location` drain.
    orphan_grace: Duration,
}

impl BackgroundCompactionTask {
    /// Create a new `BackgroundCompactionTask` that is not yet running.
    ///
    /// The bitmap, PK index, and provider registries are the live in-memory
    /// state that segment deletion and rewriting must keep consistent:
    /// deleting a segment without removing its registry bitmap halts
    /// ingestion on the next bitmap flush, and without refreshing the live
    /// provider every data-scanning query on the table fails (FLA-88).
    /// Rewriting a segment renumbers `doc_id`s, so the registry bitmap and
    /// the PK index must be moved into the new `doc_id` space in lockstep
    /// (FLA-89).
    ///
    /// Call [`start`] to spawn the background scanning loop.
    #[must_use]
    pub fn new(
        catalog: Arc<RwLock<Catalog>>,
        data_dir: PathBuf,
        bitmap_registry: BitmapRegistry,
        pk_index_registry: PkIndexRegistry,
        provider_registry: TableProviderRegistry,
        parquet_metadata_cache: Arc<ParquetMetadataCache>,
    ) -> Self {
        Self {
            catalog,
            data_dir,
            bitmap_registry,
            pk_index_registry,
            provider_registry,
            parquet_metadata_cache,
            decoded_column_cache: None,
            shutdown: Arc::new(AtomicBool::new(false)),
            handle: None,
            policy: CompactionPolicy::default(),
            object_store_config: None,
            shared_validity_store: None,
            deferred_deletes: Arc::new(Mutex::new(Vec::new())),
            orphan_grace: ORPHAN_DIR_MIN_AGE,
        }
    }

    /// Share storage cache invalidation with segment retirement and rewrites.
    pub fn set_decoded_column_cache(&mut self, cache: Arc<DecodedColumnCache>) {
        self.decoded_column_cache = Some(cache);
    }

    /// Configure object storage so compaction can handle remote (S3-backed)
    /// segments. When set, compaction will download remote Parquet files,
    /// rewrite them locally, re-upload the compacted result, and update the
    /// catalog's `parquet_location`.
    #[must_use]
    pub fn with_object_store_config(mut self, config: Arc<ObjectStorageConfig>) -> Self {
        self.object_store_config = Some(config);
        self
    }

    /// Configure the authoritative validity store before starting compaction.
    /// Its namespace may differ from the Parquet data bucket.
    pub fn set_shared_validity_store(
        &mut self,
        store: Option<(Arc<ObjectStorageConfig>, Arc<str>)>,
    ) -> Result<()> {
        anyhow::ensure!(
            self.handle.is_none(),
            "configure validity storage before starting compaction"
        );
        self.shared_validity_store = store;
        Ok(())
    }

    /// Override the grace period before a superseded S3 object is physically
    /// deleted (FLA-117). The default ([`ORPHAN_DIR_MIN_AGE`], 1h) protects
    /// in-flight readers that planned against the old `parquet_location`; tests
    /// set this near zero to exercise the eventual-delete path quickly.
    #[must_use]
    pub const fn with_orphan_grace(mut self, grace: Duration) -> Self {
        self.orphan_grace = grace;
        self
    }

    /// Override the compaction policy (thresholds + scan interval). Mainly for
    /// tests that need an aggressive policy to force rewrites quickly; production
    /// uses [`CompactionPolicy::default`].
    #[must_use]
    pub const fn with_policy(mut self, policy: CompactionPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Spawn the background scanning loop if it is not already running.
    ///
    /// The loop scans all upsert tables for compaction candidates at the
    /// configured scan interval. It exits when the shutdown flag is set.
    pub fn start(&mut self) {
        if self.handle.is_some() {
            return;
        }

        self.shutdown.store(false, Ordering::SeqCst);

        let catalog = Arc::clone(&self.catalog);
        let data_dir = self.data_dir.clone();
        let bitmap_registry = Arc::clone(&self.bitmap_registry);
        let pk_index_registry = Arc::clone(&self.pk_index_registry);
        let provider_registry = Arc::clone(&self.provider_registry);
        let parquet_metadata_cache = Arc::clone(&self.parquet_metadata_cache);
        let decoded_column_cache = self.decoded_column_cache.clone();
        let shutdown = Arc::clone(&self.shutdown);
        let scan_interval_secs = self.policy.scan_interval.as_secs();
        let policy = self.policy.clone();
        let object_store_config = self.object_store_config.clone();
        let shared_validity_store = self.shared_validity_store.clone();
        let deferred_deletes = Arc::clone(&self.deferred_deletes);
        let orphan_grace = self.orphan_grace;

        let handle = tokio::spawn(async move {
            // Crash backstop (FLA-117): one-shot startup sweep of S3 objects no
            // longer referenced by the catalog. Safe because a restart killed
            // every in-flight query, so no reader holds any old object. The
            // in-memory deferred-delete queue cannot survive a crash, so without
            // this sweep superseded objects orphaned by the crash would leak.
            if let Some(ref config) = object_store_config {
                sweep_orphaned_s3_objects(&catalog, config).await;
            }

            loop {
                if shutdown.load(Ordering::Relaxed) {
                    break;
                }

                {
                    let catalog_c = Arc::clone(&catalog);
                    let data_dir_c = data_dir.clone();
                    let policy_c = policy.clone();
                    let bitmap_registry_c = Arc::clone(&bitmap_registry);
                    let pk_index_registry_c = Arc::clone(&pk_index_registry);
                    let provider_registry_c = Arc::clone(&provider_registry);
                    let cache_c = Arc::clone(&parquet_metadata_cache);
                    let decoded_cache_c = decoded_column_cache.clone();
                    let osc_c = object_store_config.clone();
                    let validity_c = shared_validity_store.clone();
                    let deferred_c = Arc::clone(&deferred_deletes);
                    if let Err(e) = tokio::task::spawn_blocking(move || {
                        let ctx = CompactionContext {
                            catalog: &catalog_c,
                            data_dir: &data_dir_c,
                            bitmap_registry: &bitmap_registry_c,
                            pk_index_registry: &pk_index_registry_c,
                            provider_registry: &provider_registry_c,
                            parquet_metadata_cache: &cache_c,
                            decoded_column_cache: decoded_cache_c.as_deref(),
                            object_store_config: osc_c.as_deref(),
                            shared_validity_store: validity_c.as_ref(),
                            deferred_deletes: &deferred_c,
                            orphan_grace,
                        };
                        // Drain superseded objects whose grace has elapsed, then
                        // run the compaction scan (which may enqueue more).
                        drain_deferred_deletes(
                            &deferred_c,
                            osc_c.as_deref(),
                            Utc::now(),
                            decoded_cache_c.as_deref(),
                        );
                        scan_and_compact(&ctx, &policy_c);
                        drain_deferred_deletes(
                            &deferred_c,
                            osc_c.as_deref(),
                            Utc::now(),
                            decoded_cache_c.as_deref(),
                        );
                    })
                    .await
                    {
                        tracing::error!("compaction: scan task panicked: {e}");
                    }
                }

                // Sleep in 1-second increments so we can respond to shutdown
                // promptly without waiting the full scan interval.
                for _ in 0..scan_interval_secs {
                    if shutdown.load(Ordering::Relaxed) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        });

        self.handle = Some(handle);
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

    /// Signal the background loop to stop and wait for it to finish.
    pub async fn shutdown(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);

        if let Some(handle) = self.handle.take()
            && let Err(e) = handle.await
        {
            eprintln!("Warning: background compaction task panicked during shutdown: {e}");
        }
    }
}

// Manual `Debug` for `CompactionPolicy` since `Duration` debug output is fine.
impl std::fmt::Debug for CompactionPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompactionPolicy")
            .field("min_segment_age", &self.min_segment_age)
            .field("min_invalid_rows", &self.min_invalid_rows)
            .field("min_invalid_ratio", &self.min_invalid_ratio)
            .field("scan_interval", &self.scan_interval)
            .finish()
    }
}

// ---------------------------------------------------------------------------
// Scanning logic
// ---------------------------------------------------------------------------

/// Recover from incomplete compaction operations that were interrupted by a
/// crash.
///
/// Scans table directories for segment directories with `.compacting` or `.old`
/// suffixes and applies the appropriate recovery action:
///
/// - **Case 1**: `seg.compacting` + `seg` exist → interrupted staging write,
///   old data intact → delete `.compacting/`
/// - **Case 2**: `seg.compacting` + `seg.old` exist, `seg` absent → crash
///   after backup but before promotion → rename `.old/` back to `seg/`, delete
///   `.compacting/`
/// - **Case 3**: `seg` + `seg.old` exist → promotion completed, cleanup
///   interrupted → delete `.old/`
/// - **Case 4**: `seg.old` exists alone, no `.compacting` → rename `.old/` back
///   to `seg/` as safest recovery
/// - **Case 5**: `seg.compacting` alone (no `seg`, no `seg.old`) → orphaned
///   from very early failure before backup was attempted → delete `.compacting/`
type CompactionAuthority<'a> = dyn Fn(&str, &str) -> Result<Option<&'a str>> + 'a;

#[cfg(test)]
pub(crate) fn recover_incomplete_compactions(data_dir: &std::path::Path) {
    // Legacy callers have no selected authority. Native-marker generations
    // remain untouched until a caller supplies a committed checkpoint view.
    recover_incomplete_compactions_with_authority(data_dir, &|_, _| Ok(None));
}

pub(crate) fn recover_incomplete_compactions_with_authority(
    data_dir: &std::path::Path,
    authority: &CompactionAuthority<'_>,
) {
    let Ok(table_entries) = std::fs::read_dir(data_dir.join("tables")) else {
        return; // No tables directory — nothing to recover.
    };

    for table_entry in table_entries {
        let Ok(table_entry) = table_entry else {
            continue;
        };

        if !table_entry.path().is_dir() {
            continue;
        }

        recover_table_compactions(&table_entry.path(), authority);
    }
}

/// Recover incomplete compactions within a single table directory.
fn recover_table_compactions(dir: &std::path::Path, authority: &CompactionAuthority<'_>) {
    let Ok(segment_entries) = std::fs::read_dir(dir) else {
        tracing::warn!(
            "compaction recovery: failed to read table dir {}",
            dir.display()
        );
        return;
    };

    let mut dir_names: Vec<String> = Vec::new();
    for entry in segment_entries {
        let Ok(entry) = entry else {
            continue;
        };
        if entry.path().is_dir()
            && let Some(name) = entry.file_name().to_str()
        {
            dir_names.push(name.to_owned());
        }
    }

    recover_staging_dirs(dir, &dir_names);
    recover_old_dirs(dir, &dir_names, authority);
}

/// Process `.compacting` directories: Cases 1, 2, and 5.
fn recover_staging_dirs(dir: &std::path::Path, dir_names: &[String]) {
    for name in dir_names.iter().filter(|n| {
        std::path::Path::new(n)
            .extension()
            .is_some_and(|ext| ext == "compacting")
    }) {
        let base_id = &name[..name.len() - ".compacting".len()];
        let staging_path = dir.join(name);
        let segment_path = dir.join(base_id);
        let old_path = dir.join(format!("{base_id}.old"));

        if segment_path.exists() {
            // Case 1: staging + segment both exist → old data intact, delete staging.
            tracing::info!(
                "compaction recovery: removing incomplete staging dir {}",
                staging_path.display()
            );
            if let Err(e) = std::fs::remove_dir_all(&staging_path) {
                tracing::warn!(
                    "compaction recovery: failed to remove staging dir {}: {e}",
                    staging_path.display()
                );
            }
        } else if old_path.exists() {
            // Case 2: staging + old exist, segment absent → crash after
            // backup rename but before promotion → restore from old.
            tracing::info!(
                "compaction recovery: restoring {} from backup {}",
                segment_path.display(),
                old_path.display()
            );
            if let Err(e) = std::fs::rename(&old_path, &segment_path) {
                tracing::warn!("compaction recovery: failed to restore from old: {e}");
                continue;
            }
            if let Err(e) = std::fs::remove_dir_all(&staging_path) {
                tracing::warn!(
                    "compaction recovery: failed to remove staging dir {}: {e}",
                    staging_path.display()
                );
            }
        } else {
            // Case 5: staging exists alone — orphaned from very early failure.
            tracing::info!(
                "compaction recovery: removing orphaned staging dir {}",
                staging_path.display()
            );
            if let Err(e) = std::fs::remove_dir_all(&staging_path) {
                tracing::warn!(
                    "compaction recovery: failed to remove orphaned staging dir {}: {e}",
                    staging_path.display()
                );
            }
        }
    }
}

/// Process `.old` directories not already handled by staging recovery: Cases 3 and 4.
fn recover_old_dirs(
    dir: &std::path::Path,
    dir_names: &[String],
    authority: &CompactionAuthority<'_>,
) {
    for name in dir_names.iter().filter(|n| {
        std::path::Path::new(n)
            .extension()
            .is_some_and(|ext| ext == "old")
    }) {
        let base_id = &name[..name.len() - ".old".len()];
        let old_path = dir.join(name);
        let segment_path = dir.join(base_id);
        let staging_path = dir.join(format!("{base_id}.compacting"));

        // Skip if the staging dir was present — already handled by recover_staging_dirs.
        if staging_path.exists() || !old_path.exists() {
            continue;
        }

        if segment_path.exists() {
            match recover_native_publication(dir, base_id, &segment_path, &old_path, authority)
                .and_then(|handled| {
                    if handled {
                        Ok(true)
                    } else {
                        recover_remote_publication(dir, base_id, &segment_path, &old_path)
                    }
                }) {
                Ok(true) => continue,
                Ok(false) => {}
                Err(error) => {
                    tracing::error!(
                        "compaction recovery: cannot resolve storage publication: {error:#}"
                    );
                    continue;
                }
            }
            // Case 3: segment + old exist → promotion completed, cleanup
            // interrupted → delete old.
            tracing::info!(
                "compaction recovery: removing leftover backup dir {}",
                old_path.display()
            );
            if let Err(e) = std::fs::remove_dir_all(&old_path) {
                tracing::warn!(
                    "compaction recovery: failed to remove backup dir {}: {e}",
                    old_path.display()
                );
            }
        } else {
            // Case 4: old exists alone, no segment, no staging → rename
            // old back to segment as safest recovery.
            tracing::info!(
                "compaction recovery: restoring {} from orphaned backup {}",
                segment_path.display(),
                old_path.display()
            );
            if let Err(e) = std::fs::rename(&old_path, &segment_path)
                .and_then(|()| std::fs::File::open(dir)?.sync_all())
            {
                tracing::warn!("compaction recovery: failed to durably restore orphaned old: {e}");
            }
        }
    }
}

/// Scan upsert tables for compaction candidates, then compact or delete each.
fn scan_and_compact(ctx: &CompactionContext<'_>, policy: &CompactionPolicy) {
    // Borrow one selected catalog view for recovery; never parse history per
    // segment. An ambiguous checkpoint is not permission to delete a backup.
    {
        let Ok(catalog) = ctx.catalog.read() else {
            tracing::error!("compaction recovery: catalog lock poisoned");
            return;
        };
        match catalog.checkpoint_durability_pending() {
            Ok(false) => {}
            Ok(true) => return,
            Err(error) => {
                tracing::error!("compaction recovery: checkpoint unavailable: {error:#}");
                return;
            }
        }
        recover_incomplete_compactions_with_authority(ctx.data_dir, &|table, segment| {
            Ok(catalog
                .get_table(table)
                .and_then(|metadata| metadata.committed_validity().get(segment))
                .map(|reference| reference.data_identity.as_str()))
        });
    }

    // Sweep segment directories that were logically deleted on an earlier
    // pass (or orphaned by a crash). The age guard gives in-flight queries
    // time to drain and protects mid-flush directories.
    if let Err(e) = remove_orphan_segment_dirs(
        ctx.catalog,
        ctx.data_dir,
        ORPHAN_DIR_MIN_AGE,
        ctx.parquet_metadata_cache,
        ctx.decoded_column_cache,
    ) {
        tracing::warn!("compaction: orphan directory sweep failed: {e:#}");
    }

    let (to_compact, to_delete) =
        match collect_compaction_candidates(ctx.catalog, ctx.bitmap_registry, policy) {
            Ok(result) => result,
            Err(e) => {
                tracing::warn!("compaction: failed to scan for candidates: {e:#}");
                return;
            }
        };

    if to_compact.is_empty() && to_delete.is_empty() {
        return;
    }

    // Process full deletions first (cheaper).
    for (table_name, segment_id) in to_delete {
        // Read parquet_location before taking the catalog write lock inside
        // delete_dead_segment so we know whether to also delete an S3 object.
        let parquet_location: Option<String> = {
            let cat = match ctx.catalog.read() {
                Ok(c) => c,
                Err(e) => {
                    tracing::warn!(
                        "compaction: catalog lock poisoned, skipping delete of segment \
                         {segment_id}: {e}"
                    );
                    continue;
                }
            };
            cat.get_table(&table_name)
                .and_then(|t| t.segments().iter().find(|s| s.id == segment_id))
                .and_then(|s| s.parquet_location.clone())
        };
        if let Err(e) =
            delete_dead_segment(ctx, &table_name, &segment_id, parquet_location.as_deref())
        {
            tracing::warn!(
                "compaction: failed to delete dead segment {segment_id} from {table_name}: {e:#}"
            );
        }
    }

    // Process compactions.
    for (table_name, segment_id) in to_compact {
        if let Err(e) = compact_segment(ctx, &table_name, &segment_id) {
            tracing::warn!(
                "compaction: failed to compact segment {segment_id} from {table_name}: {e:#}"
            );
        }
    }
}

/// Scan all upsert tables for segments eligible for compaction.
///
/// Returns two lists:
/// - `to_compact`: segments with enough invalid rows to justify rewriting
/// - `to_delete`: segments where 100% of rows are invalid (fully dead)
///
/// Only acquires a read lock on the catalog (and the in-memory bitmap registry).
///
/// The invalid-row count is read from the LIVE in-memory bitmap registry, not
/// the catalog's `invalid_row_count` field. The catalog field is only refreshed
/// by `flush_dirty_bitmaps` during a flush of that table, so on an idle table it
/// goes stale: upserts that invalidated rows in already-uploaded S3 segments are
/// never reflected, and those bitmap-carrying segments would never be compacted
/// back to a clean (fast-path, bitmap-free) form (FLA-108 bug #4). Consulting
/// the registry gives an up-to-date count even when the table stops ingesting.
/// Falls back to the catalog field when no registry bitmap exists (e.g. a
/// segment whose bitmap has not been loaded).
fn collect_compaction_candidates(
    catalog: &Arc<RwLock<Catalog>>,
    bitmap_registry: &BitmapRegistry,
    policy: &CompactionPolicy,
) -> Result<(SegmentList, SegmentList)> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

    let now = chrono::Utc::now();
    let min_age = chrono::Duration::from_std(policy.min_segment_age)
        .context("min_segment_age overflow in chrono conversion")?;

    let mut to_compact = Vec::new();
    let mut to_delete = Vec::new();

    for table_name in cat.list_tables() {
        let Some(table) = cat.get_table(table_name) else {
            continue;
        };

        // Only upsert tables have validity bitmaps.
        if table.upsert_config().is_none() {
            continue;
        }

        for seg in table.segments() {
            // Check segment age — skip segments that are too young.
            if seg.created_at + min_age > now {
                continue;
            }

            if crate::bitmap_registry::has_pending_replacement(
                bitmap_registry,
                table_name,
                &seg.id,
            )? {
                continue;
            }

            // Live invalid count from the in-memory registry bitmap (current
            // even on idle tables); fall back to the catalog's recorded count.
            let invalid_count =
                live_invalid_count(bitmap_registry, table_name, &seg.id, seg.row_count)
                    .or(seg.invalid_row_count);

            let Some(invalid_count) = invalid_count else {
                continue;
            };

            if invalid_count == 0 {
                continue;
            }

            // 100% invalid — mark for deletion.
            if invalid_count >= seg.row_count {
                to_delete.push((table_name.to_owned(), seg.id.clone()));
                continue;
            }

            // Check minimum thresholds.
            #[expect(
                clippy::cast_precision_loss,
                reason = "row counts are well below f64 mantissa limit"
            )]
            let ratio = invalid_count as f64 / seg.row_count as f64;
            if invalid_count >= policy.min_invalid_rows && ratio >= policy.min_invalid_ratio {
                to_compact.push((table_name.to_owned(), seg.id.clone()));
            }
        }
    }

    drop(cat);
    Ok((to_compact, to_delete))
}

/// Live invalid-row count for a segment from the in-memory bitmap registry.
///
/// Returns `Some(row_count - live_valid_rows)` when a registry bitmap exists,
/// or `None` when the segment has no registered bitmap (the caller then falls
/// back to the catalog's recorded `invalid_row_count`).
fn live_invalid_count(
    bitmap_registry: &BitmapRegistry,
    table_name: &str,
    segment_id: &str,
    row_count: usize,
) -> Option<usize> {
    let bitmap_lock = crate::bitmap_registry::get_bitmap(bitmap_registry, table_name, segment_id)?;
    let valid = bitmap_lock.read().ok()?.len();
    let valid = usize::try_from(valid).unwrap_or(usize::MAX);
    Some(row_count.saturating_sub(valid))
}

/// Remove a fully-dead segment from all live state: catalog first, then the
/// in-memory bitmap registry, then the table's live provider snapshot.
///
/// Catalog-first ordering means no new query snapshot can reference the
/// segment once removal begins. The segment's registry bitmap is removed so
/// the next `flush_dirty_bitmaps` does not try to write into the deleted
/// directory (which would fail and halt ingestion — FLA-88). The live
/// `MutableTableProvider` snapshot is rebuilt so running ingestion tables
/// stop serving the deleted segment immediately.
///
/// The directory itself is NOT deleted here: it becomes unreferenced and is
/// swept by [`remove_orphan_segment_dirs`] on a later pass, once the
/// [`ORPHAN_DIR_MIN_AGE`] grace period lets in-flight queries drain.
///
/// The S3 object (if remote) is NOT deleted immediately either (FLA-117): it is
/// enqueued for deferred deletion on the [`CompactionContext::deferred_deletes`]
/// queue with the configured grace, so an in-flight query that planned against
/// this `parquet_location` finishes its lazy byte-range GETs before the object
/// disappears. Deleting it in place here caused HTTP 500s under active
/// compaction.
#[expect(
    clippy::significant_drop_tightening,
    reason = "the catalog write lock is deliberately held across remove_segment_bitmap so the \
              catalog mutation and the registry bitmap removal are applied atomically (FLA-89); \
              dropping it early after cat.save() would reopen the flush/orphan-sweep race the \
              comment below describes"
)]
fn delete_dead_segment(
    ctx: &CompactionContext<'_>,
    table_name: &str,
    segment_id: &str,
    parquet_location: Option<&str>,
) -> Result<()> {
    let gate = crate::bitmap_registry::publication_lock(ctx.bitmap_registry, table_name)?;
    let Ok(_publication) = gate.try_lock() else {
        return Ok(());
    };
    let manager = ctx
        .pk_index_registry
        .read()
        .map_err(|e| anyhow::anyhow!("PK registry lock poisoned: {e}"))?
        .get(table_name)
        .map(Arc::clone);
    let mut manager_guard = manager
        .as_ref()
        .map(|manager| {
            manager
                .lock()
                .map_err(|e| anyhow::anyhow!("PK manager lock poisoned: {e}"))
        })
        .transpose()?;
    if crate::bitmap_registry::has_pending_replacement(ctx.bitmap_registry, table_name, segment_id)?
    {
        return Ok(());
    }
    if let Some(manager) = &manager_guard {
        manager.prepare_retirement(segment_id)?;
    }
    {
        let mut cat = ctx
            .catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.remove_segment(table_name, segment_id)?;
        cat.save()?;

        // Remove the registry bitmap WHILE STILL HOLDING the catalog write lock.
        // `flush_dirty_bitmaps` snapshots the registry under this same lock and
        // relies on the FLA-89 invariant that the catalog mutation and the
        // registry bitmap removal are applied atomically under it (see
        // `swap_segment_and_live_state`, which does its dir swap + bitmap replace
        // + catalog update all under this lock). Removing the bitmap *after*
        // releasing the lock opened a window where a concurrent flush snapshotted
        // the still-present bitmap and wrote `valid_docs.bitmap` into the segment
        // directory the orphan sweep then removed — failing the flush and halting
        // the table's consumer. Lock order stays catalog -> registry, matching
        // every other writer, so no deadlock.
        crate::bitmap_registry::remove_segment_bitmap(ctx.bitmap_registry, table_name, segment_id)
            .with_context(|| {
                format!("failed to remove bitmap registry entry for segment '{segment_id}'")
            })?;
    }

    if let Some(manager) = manager_guard.as_deref_mut() {
        manager.remove_segment(segment_id)?;
        manager.flush()?;
    }
    drop(manager_guard);
    invalidate_segment_columns(
        ctx,
        &ctx.data_dir
            .join("tables")
            .join(table_name)
            .join(segment_id),
        parquet_location,
    )?;

    // Enqueue the S3 object for DEFERRED deletion (FLA-117). The catalog entry
    // is already removed so no NEW query can plan against this object, but an
    // already-planned in-flight query may still be issuing byte-range GETs
    // against it — deleting now would fault that scan. The drain pass removes it
    // once the grace period elapses.
    if parquet_location.is_some_and(|u| u.starts_with("s3://")) {
        if ctx.object_store_config.is_some() {
            enqueue_deferred_delete(ctx.deferred_deletes, parquet_location, ctx.orphan_grace);
        } else {
            tracing::warn!(
                "compaction: dead segment '{segment_id}' has S3 parquet_location '{}' \
                 but no object storage config — S3 object will not be deleted",
                parquet_location.expect("guarded by is_some_and above")
            );
        }
    }

    if let Some(provider) = crate::ingestion::mutable_table_provider::get_table_provider(
        ctx.provider_registry,
        table_name,
    ) {
        provider
            .refresh_immutable_from_catalog(ctx.catalog, table_name)
            .with_context(|| format!("failed to refresh live provider for table '{table_name}'"))?;
    }

    tracing::info!("compaction: deleted fully-dead segment {segment_id} from table {table_name}");
    Ok(())
}

/// Evict retired storage data without altering in-flight query-owned arrays.
fn invalidate_segment_columns(
    ctx: &CompactionContext<'_>,
    segment_dir: &std::path::Path,
    parquet_location: Option<&str>,
) -> Result<()> {
    let Some(cache) = ctx.decoded_column_cache else {
        return Ok(());
    };
    if let Some(location) = parquet_location {
        cache.invalidate_location(location);
    }
    let path = segment_dir.join("data.parquet");
    if path.exists() {
        let canonical = std::fs::canonicalize(&path)
            .with_context(|| format!("resolve retired Parquet identity: {}", path.display()))?;
        cache.invalidate_location(&canonical.to_string_lossy());
    }
    Ok(())
}

/// Delete segment directories that are no longer referenced by the catalog
/// and are older than `min_age`.
///
/// This is the physical-deletion half of dead-segment removal (the logical
/// half is [`delete_dead_segment`]) and also cleans up directories orphaned
/// by a crash between catalog update and sweep. The age guard (directory
/// mtime) protects two windows:
/// - in-flight queries holding a provider snapshot that still references a
///   just-removed segment
/// - segment directories a concurrent flush has written but not yet added
///   to the catalog
///
/// Staging (`.compacting`) and backup (`.old`) directories are owned by
/// [`recover_incomplete_compactions`] and are skipped here.
fn remove_orphan_segment_dirs(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &std::path::Path,
    min_age: Duration,
    parquet_metadata_cache: &ParquetMetadataCache,
    decoded_column_cache: Option<&DecodedColumnCache>,
) -> Result<()> {
    // Snapshot the referenced segment ids per table under a read lock.
    let referenced: Vec<(String, std::collections::HashSet<String>)> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.list_tables()
            .iter()
            .filter_map(|table_name| {
                cat.get_table(table_name).map(|t| {
                    (
                        (*table_name).to_owned(),
                        t.segments().iter().map(|s| s.id.clone()).collect(),
                    )
                })
            })
            .collect()
    };

    let now = std::time::SystemTime::now();

    for (table_name, segment_ids) in referenced {
        let table_dir = data_dir.join("tables").join(&table_name);
        let Ok(entries) = std::fs::read_dir(&table_dir) else {
            continue;
        };

        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            // Compaction staging/backup dirs are handled by crash recovery.
            let is_special = std::path::Path::new(name)
                .extension()
                .is_some_and(|ext| ext == "compacting" || ext == "old");
            if is_special {
                continue;
            }
            if segment_ids.contains(name) {
                continue;
            }

            let old_enough = entry
                .metadata()
                .and_then(|m| m.modified())
                .ok()
                .and_then(|mtime| now.duration_since(mtime).ok())
                .is_some_and(|age| age >= min_age);
            if !old_enough {
                continue;
            }

            let retired_location = if decoded_column_cache.is_some() {
                let parquet_path = path.join("data.parquet");
                let canonical = if parquet_path.exists() {
                    std::fs::canonicalize(&parquet_path)
                } else {
                    std::fs::canonicalize(&path).map(|directory| directory.join("data.parquet"))
                }
                .with_context(|| format!("resolve orphan Parquet identity: {}", path.display()))?;
                Some(canonical.to_string_lossy().into_owned())
            } else {
                None
            };
            if let Err(e) = std::fs::remove_dir_all(&path) {
                tracing::warn!(
                    "compaction: failed to remove orphan segment dir {}: {e}",
                    path.display()
                );
            } else {
                parquet_metadata_cache.invalidate(&path.join("data.parquet"));
                if let Some(cache) = decoded_column_cache
                    && let Some(location) = retired_location
                {
                    cache.invalidate_location(&location);
                }
                tracing::info!(
                    "compaction: removed orphan segment dir {} (not referenced by catalog)",
                    path.display()
                );
            }
        }
    }

    Ok(())
}

/// Per-column Parquet writer config extracted from the catalog for compaction.
struct CompactionWriterConfig {
    bloom_filter_columns: Option<Vec<crate::catalog::BloomFilterColumnConfig>>,
    sorted_column: Option<String>,
    no_dictionary_columns: Option<Vec<String>>,
}

/// Fetch the bloom filter, sorted column, and no-dictionary column config
/// for a table from the catalog (read lock).
fn table_compaction_config(
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
) -> Result<CompactionWriterConfig> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
    let table = cat
        .get_table(table_name)
        .context("table disappeared during compaction")?;
    let bloom_filter_columns = table.bloom_filter_columns().map(<[_]>::to_vec);
    let sorted_column = table.sorted_column().map(String::from);
    let no_dictionary_columns = table.no_dictionary_columns().map(<[_]>::to_vec);
    drop(cat);
    Ok(CompactionWriterConfig {
        bloom_filter_columns,
        sorted_column,
        no_dictionary_columns,
    })
}

/// Read all batches from a Parquet file synchronously and return them with
/// the schema.
fn read_parquet_batches(
    parquet_path: &std::path::Path,
) -> Result<(datafusion::arrow::datatypes::SchemaRef, Vec<RecordBatch>)> {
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

/// Write filtered batches and a fresh bitmap to a staging directory.
///
/// The caller is responsible for the directory swap that promotes the staging
/// directory into the final segment location. This function only writes the
/// data files — it does not rename or move anything.
fn write_compacted_files(
    staging_dir: &std::path::Path,
    schema: &datafusion::arrow::datatypes::SchemaRef,
    filtered: &[RecordBatch],
    live_row_count: usize,
    bloom_configs: Option<&[crate::catalog::BloomFilterColumnConfig]>,
    sorted_column: Option<&str>,
    no_dictionary_columns: Option<&[String]>,
) -> Result<()> {
    std::fs::create_dir_all(staging_dir)
        .with_context(|| format!("failed to create staging dir: {}", staging_dir.display()))?;

    let parquet_path = staging_dir.join("data.parquet");
    let bitmap_path = staging_dir.join("valid_docs.bitmap");

    // Write the compacted Parquet file.
    {
        let file = std::fs::File::create(&parquet_path).with_context(|| {
            format!(
                "failed to create staging Parquet file: {}",
                parquet_path.display()
            )
        })?;
        let sorting = crate::segment::resolve_sorting_columns(schema, sorted_column);
        let props = build_writer_properties(
            bloom_configs,
            sorting,
            schema,
            sorted_column,
            no_dictionary_columns,
        );
        let mut writer = ArrowWriter::try_new(file, Arc::clone(schema), Some(props))
            .context("failed to create ArrowWriter for compaction")?;

        for batch in filtered {
            writer
                .write(batch)
                .context("failed to write compacted batch")?;
        }

        writer
            .close()
            .context("failed to close compacted Parquet")?;
    }

    // Write a fresh bitmap with all bits set for the new row count.
    {
        let new_row_count =
            u32::try_from(live_row_count).context("compacted row count exceeds u32::MAX")?;
        let new_bitmap: RoaringBitmap = (0..new_row_count).collect();
        let file = std::fs::File::create(&bitmap_path).with_context(|| {
            format!(
                "failed to create staging bitmap file: {}",
                bitmap_path.display()
            )
        })?;
        let mut writer = std::io::BufWriter::new(file);
        new_bitmap
            .serialize_into(&mut writer)
            .context("failed to serialize compacted bitmap")?;
    }

    Ok(())
}

/// Rewrite a segment, keeping only live rows according to its validity bitmap,
/// coordinating with the live in-memory upsert state (FLA-89).
///
/// The rewrite renumbers `doc_id`s (only live rows remain, `0..N`), so three
/// pieces of in-memory state must move in lockstep with the directory swap:
/// the segment's registry bitmap, the PK index entries pointing at the
/// segment, and the table's live provider snapshot.
///
/// **Phase 1 (no locks, expensive)**: [`stage_live_rows`] snapshots the LIVE
/// bitmap, filters the Parquet data to live rows, and writes the staging
/// directory.
///
/// **Phase 2 (critical section, cheap)**: lock the table's
/// `PartitionUpsertManager` (freezes all upsert processing — invalidations
/// are applied under that lock), then the catalog write lock (serializes
/// against `flush_dirty_bitmaps`, which snapshots registry bitmaps under it).
/// Re-check that the live bitmap still equals the Phase 1 snapshot — if
/// upserts landed during the rewrite, abort and let the next scan retry.
/// Then swap directories, replace the registry bitmap with a fresh all-valid
/// bitmap in the new `doc_id` space, update the catalog, rebuild the PK
/// index for the segment, and refresh the live provider.
///
/// Lock order is manager → catalog → registries; no other path acquires the
/// manager while holding the catalog, so the order is acyclic.
///
/// The directory swap itself is the same crash-safe sequence as before
/// (backup rename → promote rename), repaired on restart by
/// [`recover_incomplete_compactions`].
fn compact_segment(ctx: &CompactionContext<'_>, table_name: &str, segment_id: &str) -> Result<()> {
    let segment_dir = ctx
        .data_dir
        .join("tables")
        .join(table_name)
        .join(segment_id);
    let staging_dir = segment_dir.with_file_name(format!("{segment_id}.compacting"));
    let backup_dir = segment_dir.with_file_name(format!("{segment_id}.old"));

    // Look up the original parquet_location before any modifications —
    // we need it after the swap to delete the old S3 object.
    let original_parquet_location: Option<String> = {
        let cat = ctx
            .catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.get_table(table_name)
            .and_then(|t| t.segments().iter().find(|s| s.id == segment_id))
            .and_then(|s| s.parquet_location.clone())
    };

    // ---- Phase 1: snapshot, filter, and stage (no locks held) ----

    let Some((bitmap_snapshot, live_row_count, new_size)) =
        stage_live_rows(ctx, table_name, segment_id, &segment_dir, &staging_dir)?
    else {
        // No live rows remain — delete the segment entirely. A fully-dead
        // segment has no PK index entries pointing at it (upserts repoint
        // entries as they invalidate rows), so no PK coordination is needed.
        return delete_dead_segment(
            ctx,
            table_name,
            segment_id,
            original_parquet_location.as_deref(),
        );
    };

    // Upload immutable remote data before publishing its new row positions.
    // Failure here cannot change the original sidecars, bitmap, or catalog.
    let remote = original_parquet_location
        .as_deref()
        .map(|original| {
            upload_staged_segment_to_s3(ctx, table_name, segment_id, original, &staging_dir)
        })
        .transpose()?;

    // ---- Phase 2: critical section ----

    let committed = commit_segment_rewrite(
        ctx,
        table_name,
        segment_id,
        &StagedRewrite {
            segment_dir: &segment_dir,
            staging_dir: &staging_dir,
            backup_dir: &backup_dir,
            bitmap_snapshot: &bitmap_snapshot,
            live_row_count,
            new_size,
            remote: remote.as_ref(),
        },
    );
    if let Some(remote) = &remote {
        retire_unreferenced_rewrite(ctx, table_name, segment_id, remote)?;
    }
    let committed = committed?;

    if !committed {
        return Ok(());
    }

    // Remote identity is already committed. The temporary local copy was
    // retained through PK-index rebuild, and is no longer needed afterward.
    if remote.is_some() {
        crate::file_lifetime::with_local_mutation(|| {
            std::fs::remove_file(segment_dir.join("data.parquet"))?;
            Ok(())
        })?;
    }

    // Refresh the live provider so queries stop using the stale snapshot
    // (pre-compaction row_count and segment metadata). Done after releasing
    // the catalog write lock — the refresh takes a catalog read lock.
    if let Some(provider) = crate::ingestion::mutable_table_provider::get_table_provider(
        ctx.provider_registry,
        table_name,
    ) {
        provider
            .refresh_immutable_from_catalog(ctx.catalog, table_name)
            .with_context(|| format!("failed to refresh live provider for table '{table_name}'"))?;
    }

    tracing::info!(
        "compaction: compacted segment {segment_id} in table {table_name}: \
         {live_row_count} live rows, {new_size} bytes"
    );

    Ok(())
}

struct PreparedCompactionPublication {
    original: crate::catalog::SegmentMetadata,
    updated: crate::catalog::SegmentMetadata,
    previous_reference: Option<crate::catalog::CommittedValidityReference>,
    renewed_reference: Option<crate::catalog::CommittedValidityReference>,
    source_identity: String,
    fresh: crate::bitmap_registry::BitmapHandle,
}

fn prepare_compaction_publication(
    ctx: &CompactionContext<'_>,
    table_name: &str,
    segment_id: &str,
    staged: &StagedRewrite<'_>,
) -> Result<PreparedCompactionPublication> {
    let catalog = ctx
        .catalog
        .read()
        .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
    let metadata = catalog
        .get_table(table_name)
        .context("compaction table missing")?;
    let original = metadata
        .segment(segment_id)
        .context("compaction segment missing")?
        .clone();
    let previous_reference = metadata.committed_validity().get(segment_id).cloned();
    drop(catalog);
    if let Some(remote) = staged.remote {
        anyhow::ensure!(
            original.parquet_location.as_deref() == Some(remote.original_location.as_str()),
            "remote compaction snapshot changed before validity staging"
        );
    }
    let source_identity =
        crate::local_validity::data_identity(ctx.data_dir, table_name, &original)?;
    let updated = compacted_metadata(&original, staged);
    let fresh = crate::bitmap_journal::JournalBitmap::all_valid(
        staged.live_row_count,
        &crate::bitmap_registry::allocator(ctx.bitmap_registry)?,
    )?;
    let renewed_reference = previous_reference
        .as_ref()
        .map(|previous| {
            tokio::runtime::Handle::current().block_on(
                crate::local_validity::stage_compaction_reference(
                    crate::local_validity::CompactionValiditySource {
                        root: ctx.data_dir,
                        table: table_name,
                        segment: &updated,
                        staging_directory: staged.staging_dir,
                        previous,
                    },
                    &fresh,
                    ctx.shared_validity_store,
                    &crate::bitmap_registry::allocator(ctx.bitmap_registry)?,
                ),
            )
        })
        .transpose()?;
    let (fresh, charge) = Arc::try_unwrap(fresh)
        .map_err(|_| anyhow::anyhow!("compaction target unexpectedly shared"))?
        .into_parts();
    let fresh =
        crate::bitmap_registry::owned_bitmap_with_charge(ctx.bitmap_registry, fresh, charge)?;
    Ok(PreparedCompactionPublication {
        original,
        updated,
        previous_reference,
        renewed_reference,
        source_identity,
        fresh,
    })
}

fn checkpoint_original_compaction_authority(
    ctx: &CompactionContext<'_>,
    table_name: &str,
    segment_id: &str,
) -> Result<()> {
    let catalog = ctx
        .catalog
        .write()
        .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
    let metadata = catalog
        .get_table(table_name)
        .context("compaction table disappeared")?;
    if let Some(reference) = metadata.committed_validity().get(segment_id) {
        let segment = metadata
            .segment(segment_id)
            .context("compaction segment disappeared")?;
        anyhow::ensure!(
            crate::local_validity::data_identity(ctx.data_dir, table_name, segment)?
                == reference.data_identity,
            "original compaction authority differs from selected data"
        );
        // Maintenance only; ordinary seals continue writing changed descriptors.
        // An ambiguous rename/fsync failure aborts before journal or promotion.
        catalog
            .save()
            .context("checkpoint original authority before compaction rewrite")?;
    }
    drop(catalog);
    Ok(())
}

/// Phase 2 of [`compact_segment`]: acquire the upsert manager lock, atomically
/// swap the segment directory and live bitmap state, evict the metadata cache
/// entry, and rebuild the PK index in the new `doc_id` space.
///
/// Returns `true` when the swap succeeded (the bitmap snapshot matched the
/// live registry) and `false` when the snapshot was stale (upserts invalidated
/// more rows while staging was in progress). On `false` the aborted staging
/// directory is cleaned up and the caller should return `Ok(())`.
fn commit_segment_rewrite(
    ctx: &CompactionContext<'_>,
    table_name: &str,
    segment_id: &str,
    staged: &StagedRewrite<'_>,
) -> Result<bool> {
    // Fallible local/shared staging completes before any manager, publication,
    // catalog-write, bitmap-write or global file-lifetime lock is held.
    let prepared = prepare_compaction_publication(ctx, table_name, segment_id, staged)?;
    // Freeze upsert processing for the table. Multi-partition tables share
    // one manager, so this blocks every partition's upsert path at once.
    let manager_arc = ctx
        .pk_index_registry
        .read()
        .map_err(|e| anyhow::anyhow!("PK index registry lock poisoned: {e}"))?
        .get(table_name)
        .map(Arc::clone);
    let mut manager_guard = match manager_arc.as_ref() {
        Some(mutex) => Some(
            mutex
                .lock()
                .map_err(|e| anyhow::anyhow!("upsert manager lock poisoned: {e}"))?,
        ),
        None => None,
    };

    // Checkpoint descriptor-backed originals before beginning the persistent
    // rewrite journal. Failure here leaves the manager and doc space untouched.
    checkpoint_original_compaction_authority(ctx, table_name, segment_id)?;
    if let Some(manager) = manager_guard.as_ref() {
        manager.begin_segment_rewrite(segment_id)?;
    }
    let (swapped, durability_error) = swap_segment_and_live_state(
        ctx.catalog,
        table_name,
        segment_id,
        ctx.bitmap_registry,
        staged,
        prepared,
    )?;
    if !swapped {
        if let Some(manager) = manager_guard.as_ref() {
            manager.cancel_segment_rewrite(segment_id)?;
        }
        // Upserts invalidated more rows while the staging files were being
        // written — the rewrite is stale. Abort; the segment remains a
        // candidate and the next scan retries against the newer bitmap.
        drop(manager_guard);
        std::fs::remove_dir_all(staged.staging_dir).with_context(|| {
            format!(
                "failed to remove aborted staging dir: {}",
                staged.staging_dir.display()
            )
        })?;
        tracing::info!(
            "compaction: live bitmap for segment {segment_id} in table {table_name} \
             changed during rewrite; retrying on next scan"
        );
        return Ok(false);
    }

    // The Parquet file at segment_dir/data.parquet was just atomically
    // replaced by the compacted version — evict the stale footer from the
    // metadata cache so the next query loads the new file.
    ctx.parquet_metadata_cache
        .invalidate(&staged.segment_dir.join("data.parquet"));
    invalidate_segment_columns(ctx, staged.segment_dir, None)?;

    // Still under the manager lock: repoint the PK index at the new doc_id
    // space by re-scanning the compacted file — the same correction the
    // flush path performs after freeze() compacts out invalidated rows.
    if let Some(mgr) = manager_guard.as_deref_mut() {
        mgr.rebuild_segment_index(segment_id, staged.segment_dir)
            .with_context(|| {
                format!("failed to rebuild PK index for compacted segment '{segment_id}'")
            })?;
    }
    drop(manager_guard);

    if let Some(error) = durability_error {
        // The renamed checkpoint already describes the promoted generation.
        // Finish live publication, but retain both recovery generations and
        // report the failed durability barrier rather than rolling data back.
        if let Some(provider) = crate::ingestion::mutable_table_provider::get_table_provider(
            ctx.provider_registry,
            table_name,
        ) {
            provider.refresh_immutable_from_catalog(ctx.catalog, table_name)?;
        }
        return Err(error)
            .context("compacted generation visible with pending checkpoint durability");
    }

    // Clean up the backup directory.
    if staged.backup_dir.exists() {
        std::fs::remove_dir_all(staged.backup_dir).with_context(|| {
            format!(
                "failed to remove backup dir: {}",
                staged.backup_dir.display()
            )
        })?;
    }

    Ok(true)
}

/// An uploaded immutable object that can be published with staged sidecars.
struct PreparedRemoteRewrite {
    original_location: String,
    location: String,
}

/// Upload staged data without changing any live storage or catalog state.
fn upload_staged_segment_to_s3(
    ctx: &CompactionContext<'_>,
    table_name: &str,
    segment_id: &str,
    original_location: &str,
    staging_dir: &std::path::Path,
) -> Result<PreparedRemoteRewrite> {
    let config = ctx.object_store_config.with_context(|| format!(
        "compaction: segment '{segment_id}' in table '{table_name}' is remote ({original_location}) but object storage config is unavailable"
    ))?;
    let version = uuid::Uuid::new_v4().simple().to_string();
    let key = config.segment_key_versioned(table_name, segment_id, &version);
    let location = config.segment_url_versioned(table_name, segment_id, &version);
    let store = crate::object_storage::build_object_store(config)
        .context("compaction: failed to build S3 object store")?;
    tokio::runtime::Handle::current()
        .block_on(crate::object_storage::upload_to_object_store(
            &store,
            &staging_dir.join("data.parquet"),
            &key,
        ))
        .with_context(|| format!("compaction: failed to upload staged segment '{segment_id}'"))?;
    if let Err(error) = std::fs::write(staging_dir.join("compaction.remote"), &location) {
        enqueue_deferred_delete(ctx.deferred_deletes, Some(&location), ctx.orphan_grace);
        return Err(error).context("write staged remote compaction recovery identity");
    }
    Ok(PreparedRemoteRewrite {
        original_location: original_location.to_owned(),
        location,
    })
}

/// Retire only the object excluded by the final publication decision.
/// This also handles a failure in post-commit PK rebuild or backup cleanup:
/// the committed object remains live, and only its predecessor is retired.
fn retire_unreferenced_rewrite(
    ctx: &CompactionContext<'_>,
    table_name: &str,
    segment_id: &str,
    remote: &PreparedRemoteRewrite,
) -> Result<()> {
    let published = {
        let cat = ctx
            .catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
        if cat.checkpoint_durability_pending()? {
            return Ok(());
        }
        cat.get_table(table_name)
            .and_then(|table| {
                table
                    .segments()
                    .iter()
                    .find(|segment| segment.id == segment_id)
            })
            .and_then(|segment| segment.parquet_location.as_deref())
            == Some(remote.location.as_str())
    };
    let retired = if published {
        &remote.original_location
    } else {
        &remote.location
    };
    if let Some(cache) = ctx.decoded_column_cache {
        cache.invalidate_location(retired);
    }
    enqueue_deferred_delete(ctx.deferred_deletes, Some(retired), ctx.orphan_grace);
    Ok(())
}

/// Crash backstop (FLA-117): delete S3 objects under the table prefixes that the
/// catalog no longer references.
///
/// The deferred-delete queue lives only in memory, so a crash/restart leaks any
/// superseded object that was still awaiting its grace. This one-shot sweep runs
/// once at startup, where it is SAFE to delete unreferenced objects immediately:
/// the restart killed every in-flight query, so no reader holds any old URL.
///
/// Best-effort: every failure logs and continues — it must never block serving.
/// Referenced keys are computed from the catalog's `parquet_location`s (which
/// reload verbatim, including versioned `data-{version}.parquet` URLs).
async fn sweep_orphaned_s3_objects(catalog: &Arc<RwLock<Catalog>>, config: &ObjectStorageConfig) {
    use std::collections::HashSet;

    // Snapshot (table, referenced-key-set) under a read lock.
    let referenced: HashSet<String> = {
        let cat = match catalog.read() {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!("compaction: catalog poisoned, skipping S3 orphan sweep: {e}");
                return;
            }
        };
        cat.list_tables()
            .iter()
            .filter_map(|t| cat.get_table(t))
            .flat_map(crate::catalog::TableMetadata::segments)
            .filter_map(|s| s.parquet_location.as_deref())
            .filter_map(|url| {
                crate::object_storage::key_from_s3_url(url, &config.bucket).map(str::to_owned)
            })
            .collect()
    };

    // Tables to sweep: the catalog's table names define the prefixes.
    let table_names: Vec<String> = {
        let Ok(cat) = catalog.read() else { return };
        cat.list_tables().iter().map(|t| (*t).to_owned()).collect()
    };

    let mut swept = 0usize;
    for table in table_names {
        let prefix = format!("tables/{table}/");
        let keys = match crate::object_storage::list_object_keys(config, &prefix).await {
            Ok(keys) => keys,
            Err(e) => {
                tracing::warn!(
                    "compaction: S3 orphan sweep failed to list prefix '{prefix}': {e:#}"
                );
                continue;
            }
        };
        for key in keys {
            if referenced.contains(&key) {
                continue;
            }
            let url = format!("s3://{}/{key}", config.bucket);
            match crate::object_storage::delete_object(config, &key).await {
                Ok(()) => {
                    swept += 1;
                    tracing::info!("compaction: startup sweep deleted orphaned S3 object '{url}'");
                }
                Err(e) => tracing::warn!(
                    "compaction: startup sweep failed to delete orphaned S3 object '{url}': {e:#}"
                ),
            }
        }
    }

    if swept > 0 {
        tracing::info!(
            "compaction: startup S3 orphan sweep deleted {swept} unreferenced object(s)"
        );
    }
}

/// Phase 1 of [`compact_segment`]: snapshot the live validity bitmap, filter
/// the segment's rows by it, and write the staged files (no locks held).
///
/// The in-memory registry bitmap is authoritative — it holds invalidations
/// that have not been flushed to disk yet (vector 1 of FLA-89). The on-disk
/// bitmap is used only when no registry entry exists, i.e. no ingestion has
/// ever registered in-memory state for the segment, in which case disk is
/// the only source and no concurrent upserts are possible.
///
/// For S3-backed segments (`parquet_location` is set in the catalog), the
/// Parquet file is downloaded to a temporary location under `segment_dir`
/// before reading. The temporary file is removed after reading (regardless
/// of success or failure) so no local copy persists after staging completes.
///
/// Returns `None` when no rows are live (the caller deletes the segment
/// instead of rewriting it), otherwise the bitmap snapshot the staged files
/// were filtered by, the live row count, and the staged Parquet file size.
fn stage_live_rows(
    ctx: &CompactionContext<'_>,
    table_name: &str,
    segment_id: &str,
    segment_dir: &std::path::Path,
    staging_dir: &std::path::Path,
) -> Result<Option<(RoaringBitmap, usize, u64)>> {
    // Clean up any leftover staging directory from a previous interrupted attempt.
    if staging_dir.exists() {
        std::fs::remove_dir_all(staging_dir).with_context(|| {
            format!(
                "failed to remove stale staging dir: {}",
                staging_dir.display()
            )
        })?;
    }

    // Determine the local Parquet path, downloading from S3 if needed.
    // For remote segments we write to a temp path so we don't clobber
    // the permanent segment directory (which has no data.parquet for S3
    // segments). The temp file is cleaned up below unconditionally.
    let parquet_location: Option<String> = {
        let cat = ctx
            .catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.get_table(table_name)
            .and_then(|t| t.segments().iter().find(|s| s.id == segment_id))
            .and_then(|s| s.parquet_location.clone())
    };

    // Returns (temp_path_to_cleanup, parquet_path_to_read).
    // For remote segments we download to a temp file and return Some(tmp) for cleanup.
    let (temp_parquet, parquet_path): (Option<PathBuf>, PathBuf) =
        if let Some(ref s3_url) = parquet_location {
            // Remote segment — download to a temp file.
            let config = ctx.object_store_config.with_context(|| {
                format!(
                    "compaction: segment '{segment_id}' in table '{table_name}' is stored in S3 \
                     ({s3_url}) but no object storage config is available"
                )
            })?;
            let key = crate::object_storage::key_from_s3_url(s3_url, &config.bucket)
                .with_context(|| format!("compaction: cannot parse S3 key from URL '{s3_url}'"))?
                .to_owned();

            std::fs::create_dir_all(segment_dir).with_context(|| {
                format!(
                    "compaction: failed to create segment dir for S3 download: {}",
                    segment_dir.display()
                )
            })?;

            let tmp_path = segment_dir.join("data.parquet.compaction_tmp");
            let store = crate::object_storage::build_object_store(config)
                .context("compaction: failed to build S3 object store for download")?;

            tokio::runtime::Handle::current()
            .block_on(crate::object_storage::download_from_object_store(
                &store, &key, &tmp_path,
            ))
            .with_context(|| {
                format!(
                    "compaction: failed to download segment '{segment_id}' from S3 URL '{s3_url}'"
                )
            })?;

            let tmp = tmp_path.clone();
            (Some(tmp_path), tmp)
        } else {
            (None, segment_dir.join("data.parquet"))
        };

    let read_result = read_parquet_batches(&parquet_path);

    // Clean up the temp download file regardless of read success/failure.
    if let Some(ref tmp) = temp_parquet
        && let Err(e) = std::fs::remove_file(tmp)
    {
        tracing::warn!(
            "compaction: failed to remove temp download file {}: {e}",
            tmp.display()
        );
    }

    let (schema, batches) = read_result?;

    let bitmap_snapshot: RoaringBitmap =
        match crate::bitmap_registry::get_bitmap(ctx.bitmap_registry, table_name, segment_id) {
            Some(bitmap_lock) => bitmap_lock
                .read()
                .map_err(|e| {
                    anyhow::anyhow!("bitmap lock poisoned for segment '{segment_id}': {e}")
                })?
                .clone(),
            None => ParquetSegment::load_bitmap(segment_dir)?
                .context("compaction target has no validity bitmap")?,
        };

    let filtered = filter_batches_by_bitmap(&batches, &bitmap_snapshot)?;

    let live_row_count: usize = filtered.iter().map(RecordBatch::num_rows).sum();
    if live_row_count == 0 {
        return Ok(None);
    }

    let writer_config = table_compaction_config(ctx.catalog, table_name)?;

    write_compacted_files(
        staging_dir,
        &schema,
        &filtered,
        live_row_count,
        writer_config.bloom_filter_columns.as_deref(),
        writer_config.sorted_column.as_deref(),
        writer_config.no_dictionary_columns.as_deref(),
    )?;

    // Size of the compacted file for the catalog update (rename-invariant).
    let new_size = std::fs::metadata(staging_dir.join("data.parquet"))
        .context("failed to read metadata for compacted staging file")?
        .len();

    Ok(Some((bitmap_snapshot, live_row_count, new_size)))
}

/// A segment rewrite staged on disk by [`stage_live_rows`], ready for the
/// atomic swap.
struct StagedRewrite<'a> {
    segment_dir: &'a std::path::Path,
    staging_dir: &'a std::path::Path,
    backup_dir: &'a std::path::Path,
    /// The live bitmap the staged files were filtered by.
    bitmap_snapshot: &'a RoaringBitmap,
    live_row_count: usize,
    new_size: u64,
    remote: Option<&'a PreparedRemoteRewrite>,
}

/// The atomic half of [`compact_segment`]: under the catalog write lock,
/// verify the live bitmap is unchanged, swap the segment directories, replace
/// the registry bitmap with a fresh all-valid bitmap in the new `doc_id`
/// space, and update the catalog metadata.
///
/// Returns `Ok(false)` if the live bitmap diverged from the staged snapshot
/// (the caller aborts and retries on a later scan). The caller must hold the
/// table's upsert manager lock, which freezes the only writer of the
/// segment's bitmap; the catalog write lock serializes the swap against
/// `flush_dirty_bitmaps`, which snapshots registry bitmaps under it.
fn swap_segment_and_live_state(
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
    segment_id: &str,
    bitmap_registry: &BitmapRegistry,
    staged: &StagedRewrite<'_>,
    prepared: PreparedCompactionPublication,
) -> Result<(bool, Option<anyhow::Error>)> {
    let gate = crate::bitmap_registry::publication_lock(bitmap_registry, table_name)?;
    let Ok(_publication) = gate.try_lock() else {
        return Ok((false, None));
    };
    let mut cat = catalog
        .write()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

    // Optimistic re-check: the Phase 1 snapshot is only valid if no upsert
    // invalidated further rows while the staging files were written.
    let registry_entry =
        crate::bitmap_registry::get_bitmap(bitmap_registry, table_name, segment_id);
    if !compaction_bitmap_matches(registry_entry.as_ref(), staged.bitmap_snapshot)? {
        return Ok((false, None));
    }

    let PreparedCompactionPublication {
        original,
        updated,
        previous_reference,
        renewed_reference,
        source_identity,
        fresh,
    } = prepared;
    let metadata = cat
        .get_table(table_name)
        .context("table disappeared during compaction")?;
    let current = metadata
        .segment(segment_id)
        .context("segment disappeared during compaction")?;
    if crate::local_validity::data_identity(
        staged
            .segment_dir
            .parent()
            .and_then(std::path::Path::parent)
            .and_then(std::path::Path::parent)
            .context("compaction root missing")?,
        table_name,
        current,
    )? != source_identity
        || metadata.committed_validity().get(segment_id) != previous_reference.as_ref()
    {
        return Ok((false, None));
    }

    let result = crate::file_lifetime::with_local_mutation(|| {
        // Resolve fallible locks before touching live files. Snapshot readers
        // acquire this same storage barrier before examining registry/sidecars.
        let mut bitmaps = bitmap_registry
            .write()
            .map_err(|error| anyhow::anyhow!("bitmap registry lock poisoned: {error}"))?;
        if let Some(current) = bitmaps
            .get(table_name)
            .and_then(|table| table.get(segment_id))
        {
            let live = current
                .read()
                .map_err(|e| anyhow::anyhow!("bitmap lock poisoned: {e}"))?;
            if *live != *staged.bitmap_snapshot {
                return Ok((false, None));
            }
        }
        if crate::bitmap_registry::has_pending_replacement(bitmap_registry, table_name, segment_id)?
        {
            return Ok((false, None));
        }
        let replacement_slot = bitmaps
            .get_mut(table_name)
            .and_then(|table| table.get_mut(segment_id));
        anyhow::ensure!(
            registry_entry.is_none() || replacement_slot.is_some(),
            "compaction bitmap identity disappeared before publication"
        );
        let mut maintenance = registry_entry
            .as_ref()
            .map(|current| {
                crate::bitmap_registry::prepare_maintenance_publication(
                    bitmap_registry,
                    table_name,
                    segment_id,
                    current,
                    &fresh,
                )
            })
            .transpose()?;
        let durability_error = publish_compaction_storage(
            &mut cat,
            table_name,
            staged,
            CompactionChange {
                segment_id,
                original,
                updated,
                previous_reference,
                renewed_reference,
            },
        )?;
        if let Some(slot) = replacement_slot {
            *slot = fresh;
        }
        commit_compaction_maintenance(maintenance.take());
        drop(maintenance);
        drop(bitmaps);
        Ok((true, durability_error))
    })?;
    drop(cat);

    Ok(result)
}

fn commit_compaction_maintenance(
    maintenance: Option<crate::bitmap_registry::MaintenancePublication<'_>>,
) {
    if let Some(maintenance) = maintenance {
        maintenance.commit();
    }
}

fn compaction_bitmap_matches(
    bitmap: Option<&crate::bitmap_registry::BitmapHandle>,
    snapshot: &RoaringBitmap,
) -> Result<bool> {
    let Some(bitmap) = bitmap else {
        return Ok(true);
    };
    let live = bitmap
        .read()
        .map_err(|error| anyhow::anyhow!("compaction bitmap poisoned: {error}"))?;
    Ok(*live == *snapshot)
}

struct CompactionChange<'a> {
    segment_id: &'a str,
    original: crate::catalog::SegmentMetadata,
    updated: crate::catalog::SegmentMetadata,
    previous_reference: Option<crate::catalog::CommittedValidityReference>,
    renewed_reference: Option<crate::catalog::CommittedValidityReference>,
}

fn publish_compaction_storage(
    cat: &mut Catalog,
    table_name: &str,
    staged: &StagedRewrite<'_>,
    change: CompactionChange<'_>,
) -> Result<Option<anyhow::Error>> {
    let CompactionChange {
        segment_id,
        original,
        updated,
        previous_reference,
        renewed_reference,
    } = change;
    if staged.remote.is_none()
        && let Some(reference) = &previous_reference
    {
        write_native_authority_marker(staged.staging_dir, &reference.data_identity)?;
    }
    promote_staged_directory(staged)?;
    #[cfg(test)]
    FAIL_NATIVE_REWRITE_CHECKPOINT.with(|fail| {
        if fail.replace(false) {
            cat.fail_next_checkpoint_syncs(1);
        }
    });
    #[cfg(test)]
    if FAIL_COMPACTION_ROLLBACK_FSYNC.with(std::cell::Cell::get) {
        // Fail the rewrite checkpoint before rename, after the maintenance
        // checkpoint already succeeded; then fail rollback's final fsync.
        let root = staged
            .segment_dir
            .parent()
            .and_then(std::path::Path::parent)
            .and_then(std::path::Path::parent)
            .context("compaction root missing")?;
        std::fs::create_dir(root.join("catalog.json.tmp"))?;
    }
    let publication = (|| {
        // No upload/admission here: verify the staged object's predicted
        // identity after rename, before committing its data/validity generation.
        if let Some(reference) = &renewed_reference {
            let root = staged
                .segment_dir
                .parent()
                .and_then(std::path::Path::parent)
                .and_then(std::path::Path::parent)
                .context("compaction root missing")?;
            anyhow::ensure!(
                crate::local_validity::data_identity(root, table_name, &updated)?
                    == reference.data_identity,
                "promoted data differs from staged validity identity"
            );
        }
        cat.remove_segment(table_name, segment_id)?;
        cat.add_segment(table_name, updated)?;
        if let Some(reference) = renewed_reference {
            cat.replace_committed_validity(table_name, segment_id, reference)?;
        }
        cat.save()
    })();
    match publication {
        Ok(()) => Ok(None),
        Err(error) if Catalog::checkpoint_visible_after_failure(&error) => Ok(Some(error)),
        Err(error) => {
            rollback_compaction_storage(
                cat,
                table_name,
                segment_id,
                staged,
                original,
                previous_reference,
            )?;
            Err(error).context("publish compacted storage generation")
        }
    }
}

fn rollback_compaction_storage(
    cat: &mut Catalog,
    table_name: &str,
    segment_id: &str,
    staged: &StagedRewrite<'_>,
    original: crate::catalog::SegmentMetadata,
    previous_reference: Option<crate::catalog::CommittedValidityReference>,
) -> Result<()> {
    // Fence before the first fallible rename. Every error retains this fence.
    cat.fence_compaction_repair();
    std::fs::rename(staged.segment_dir, staged.staging_dir)
        .context("rollback compacted directory after catalog publication failure")?;
    std::fs::rename(staged.backup_dir, staged.segment_dir)
        .context("restore original directory after catalog publication failure")?;
    cat.remove_segment(table_name, segment_id)?;
    cat.add_segment(table_name, original)?;
    if let Some(reference) = previous_reference {
        cat.replace_committed_validity(table_name, segment_id, reference)?;
    }
    // Restore authority before the barrier; even a failed fsync leaves the
    // in-memory metadata complete, with publication still fenced.
    sync_compaction_rollback(staged.segment_dir)?;
    cat.finish_compaction_repair();
    Ok(())
}

fn compacted_metadata(
    original: &crate::catalog::SegmentMetadata,
    staged: &StagedRewrite<'_>,
) -> crate::catalog::SegmentMetadata {
    let mut updated = original.clone();
    updated.row_count = staged.live_row_count;
    updated.size_bytes = staged.new_size;
    updated.invalid_row_count = Some(0);
    updated.index_config_hash = None;
    updated.index_size_bytes = None;
    updated.indexed_at = None;
    updated.inverted_index_hash = None;
    updated.bloom_filter_hash = None;
    updated.range_index_hash = None;
    if let Some(remote) = staged.remote {
        updated.parquet_location = Some(remote.location.clone());
    }
    updated
}

/// Promote staged sidecars/data, restoring the original if promotion fails.
fn promote_staged_directory(staged: &StagedRewrite<'_>) -> Result<()> {
    std::fs::rename(staged.segment_dir, staged.backup_dir)
        .context("backup original compaction directory")?;
    if let Err(error) = std::fs::rename(staged.staging_dir, staged.segment_dir) {
        std::fs::rename(staged.backup_dir, staged.segment_dir)
            .context("restore original directory after failed compaction promotion")?;
        return Err(error).context("promote compacted directory");
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    // Runs only on the synchronous compaction worker, after the originals'
    // mandatory maintenance checkpoint and before the rewrite checkpoint.
    static FAIL_NATIVE_REWRITE_CHECKPOINT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
thread_local! {
    static FAIL_COMPACTION_ROLLBACK_FSYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn sync_compaction_rollback(segment: &std::path::Path) -> Result<()> {
    #[cfg(test)]
    if FAIL_COMPACTION_ROLLBACK_FSYNC.with(|fail| fail.replace(false)) {
        anyhow::bail!("injected rollback directory fsync failure after exact-ref restoration");
    }
    std::fs::File::open(
        segment
            .parent()
            .context("rollback table directory missing")?,
    )?
    .sync_all()?;
    Ok(())
}

const NATIVE_AUTHORITY_MARKER: &str = "compaction.native-authority";

fn write_native_authority_marker(staging: &std::path::Path, previous: &str) -> Result<()> {
    use std::io::Write;
    let mut marker = std::fs::File::create(staging.join(NATIVE_AUTHORITY_MARKER))?;
    marker.write_all(previous.as_bytes())?;
    marker.sync_all()?;
    std::fs::File::open(staging)?.sync_all()?;
    Ok(())
}

/// Promotion is not a native commit. Retain the old generation unless the
/// persisted exact reference selects the promoted object.
fn recover_native_publication(
    table_dir: &std::path::Path,
    segment_id: &str,
    segment_dir: &std::path::Path,
    backup_dir: &std::path::Path,
    authority: &CompactionAuthority<'_>,
) -> Result<bool> {
    crate::file_lifetime::with_local_mutation(|| {
        use std::io::Read;
        let marker = segment_dir.join(NATIVE_AUTHORITY_MARKER);
        if !marker.try_exists()? {
            return Ok(false);
        }
        let mut marker_file = std::fs::File::open(&marker)?;
        anyhow::ensure!(
            marker_file.metadata()?.len() == 70,
            "invalid native recovery marker extent"
        );
        let mut marker_bytes = [0; 70];
        marker_file.read_exact(&mut marker_bytes)?;
        let previous = std::str::from_utf8(&marker_bytes)?;
        anyhow::ensure!(
            previous.starts_with("local:"),
            "invalid native compaction recovery identity"
        );
        let table = table_dir
            .file_name()
            .and_then(|name| name.to_str())
            .context("compaction table name missing")?;
        let reference = authority(table, segment_id)?.context(
            "native compaction requires selected checkpoint authority; retain both generations",
        )?;
        let current = format!(
            "local:{}",
            crate::file_lifetime::local_generation(&segment_dir.join("data.parquet"))?
        );
        if reference == current {
            // Leave backup cleanup to the existing caller. Marker removal is
            // optional cleanup; a crash before removal remains deterministic.
            std::fs::remove_file(marker)?;
            return Ok(false);
        }
        anyhow::ensure!(
            reference == previous,
            "native compaction authority selects neither generation; retain both"
        );
        std::fs::remove_dir_all(segment_dir)?;
        std::fs::rename(backup_dir, segment_dir)?;
        std::fs::File::open(table_dir)?.sync_all()?;
        Ok(true)
    })
}

/// Restore the preceding remote generation when promotion preceded the durable
/// catalog commit. Returns true when rollback handled the backup directory.
fn recover_remote_publication(
    table_dir: &std::path::Path,
    segment_id: &str,
    segment_dir: &std::path::Path,
    backup_dir: &std::path::Path,
) -> Result<bool> {
    // Recovery also runs before periodic compaction scans. Use the same
    // barrier as query storage snapshots, rather than relying on startup-only
    // execution when repairing an interrupted directory promotion.
    crate::file_lifetime::with_local_mutation(|| {
        recover_remote_publication_locked(table_dir, segment_id, segment_dir, backup_dir)
    })
}

fn recover_remote_publication_locked(
    table_dir: &std::path::Path,
    segment_id: &str,
    segment_dir: &std::path::Path,
    backup_dir: &std::path::Path,
) -> Result<bool> {
    let marker = segment_dir.join("compaction.remote");
    if !marker.try_exists()? {
        return Ok(false);
    }
    let proposed = std::fs::read_to_string(&marker)?;
    let data_dir = table_dir
        .parent()
        .and_then(std::path::Path::parent)
        .context("compaction table directory has no data root")?;
    let table_name = table_dir
        .file_name()
        .and_then(|name| name.to_str())
        .context("compaction table name is not UTF-8")?;
    let catalog: serde_json::Value =
        serde_json::from_slice(&std::fs::read(data_dir.join("catalog.json"))?)?;
    let segments = catalog
        .get("tables")
        .and_then(|tables| tables.get(table_name))
        .and_then(|table| table.get("segments"))
        .and_then(serde_json::Value::as_array)
        .context("compaction recovery cannot resolve persisted table segments")?;
    let segment = segments
        .iter()
        .find(|segment| segment.get("id").and_then(serde_json::Value::as_str) == Some(segment_id))
        .context("compaction recovery segment absent from persisted catalog")?;
    if segment
        .get("parquet_location")
        .and_then(serde_json::Value::as_str)
        == Some(proposed.as_str())
    {
        return Ok(false);
    }
    std::fs::remove_dir_all(segment_dir)?;
    std::fs::rename(backup_dir, segment_dir)
        .context("restore uncommitted remote compaction sidecars")?;
    Ok(true)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{Catalog, SegmentMetadata};
    use crate::upsert::{UpsertConfig, UpsertMode};
    use chrono::Utc;
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::arrow::record_batch::RecordBatch;
    use tempfile::TempDir;

    /// Helper: a fresh, empty deferred-delete queue for `CompactionContext`
    /// literals in tests. Local-only tests never enqueue (no S3 config), so the
    /// queue stays empty.
    fn test_deferred_queue() -> DeferredDeleteQueue {
        Arc::new(Mutex::new(Vec::new()))
    }

    async fn warm_decoded_columns(cache: &DecodedColumnCache, path: &std::path::Path) {
        let path = std::fs::canonicalize(path).unwrap();
        let location = path.to_string_lossy().into_owned();
        let batches: Vec<RecordBatch> =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap())
                .unwrap()
                .build()
                .unwrap()
                .collect::<std::result::Result<_, _>>()
                .unwrap();
        cache
            .get_or_load_at(
                &location,
                &location,
                test_schema(),
                &[0],
                |projection| async move {
                    Ok(batches
                        .iter()
                        .map(|batch| batch.project(&projection).unwrap())
                        .collect())
                },
            )
            .await
            .unwrap();
    }

    /// Helper: create a simple schema for testing.
    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]))
    }

    /// Helper: create an upsert config using "id" as primary key.
    fn test_upsert_config() -> UpsertConfig {
        UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["id".to_owned()],
            comparison_column: None,
            max_entries: None,
        }
    }

    /// Helper: create a segment with a specific created_at and invalid count.
    fn segment_with_invalids(
        id: &str,
        created_at: chrono::DateTime<Utc>,
        row_count: usize,
        invalid_count: Option<usize>,
    ) -> SegmentMetadata {
        SegmentMetadata {
            id: id.to_owned(),
            row_count,
            size_bytes: 5000,
            created_at,
            index_config_hash: None,
            index_size_bytes: None,
            indexed_at: None,
            invalid_row_count: invalid_count,
            inverted_index_hash: None,
            bloom_filter_hash: None,
            range_index_hash: None,
            parquet_location: None,
        }
    }

    /// Helper: write a test Parquet file and bitmap to a segment directory.
    fn write_test_segment(
        data_dir: &std::path::Path,
        table_name: &str,
        segment_id: &str,
        ids: &[i64],
        names: &[&str],
        valid_rows: &[u32],
    ) -> PathBuf {
        let segment_dir = data_dir.join("tables").join(table_name).join(segment_id);
        std::fs::create_dir_all(&segment_dir).expect("create segment dir");

        let schema = test_schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(
                    names.iter().map(|s| Some(*s)).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("create test batch");

        // Write Parquet.
        let parquet_path = segment_dir.join("data.parquet");
        let file = std::fs::File::create(&parquet_path).expect("create parquet file");
        let mut writer = ArrowWriter::try_new(file, schema, None).expect("create writer");
        writer.write(&batch).expect("write batch");
        writer.close().expect("close writer");

        // Write bitmap.
        let bitmap: RoaringBitmap = valid_rows.iter().copied().collect();
        let bitmap_path = segment_dir.join("valid_docs.bitmap");
        let bmp_file = std::fs::File::create(&bitmap_path).expect("create bitmap file");
        let mut bmp_writer = std::io::BufWriter::new(bmp_file);
        bitmap
            .serialize_into(&mut bmp_writer)
            .expect("serialize bitmap");

        segment_dir
    }

    // -- deferred-delete queue tests (FLA-117) --

    #[test]
    fn enqueue_deferred_delete_only_accepts_s3_urls() {
        let queue = test_deferred_queue();
        // Non-S3 and None are ignored — only object-storage objects need the
        // drain-protection grace.
        enqueue_deferred_delete(&queue, None, Duration::from_secs(1));
        enqueue_deferred_delete(
            &queue,
            Some("file:///tmp/x/data.parquet"),
            Duration::from_secs(1),
        );
        assert!(
            queue.lock().expect("queue lock").is_empty(),
            "only s3:// URLs should be enqueued for deferred deletion"
        );

        enqueue_deferred_delete(
            &queue,
            Some("s3://bucket/tables/t/seg/data.parquet"),
            Duration::from_hours(1),
        );
        let (len, eligible_after) = {
            let q = queue.lock().expect("queue lock");
            (q.len(), q[0].eligible_after)
        };
        assert_eq!(len, 1, "s3:// URL must be enqueued");
        assert!(
            eligible_after > Utc::now(),
            "eligible_after must be set in the future by the grace"
        );
    }

    #[test]
    fn drain_keeps_not_yet_eligible_entries() {
        // A drain with no object-store config is a no-op (cannot delete).
        let queue = test_deferred_queue();
        queue.lock().expect("lock").push(DeferredDelete {
            s3_url: "s3://bucket/tables/t/seg/data.parquet".to_owned(),
            // Eligible far in the future — a drain at `now` must retain it.
            eligible_after: Utc::now() + chrono::Duration::hours(1),
        });
        drain_deferred_deletes(&queue, None, Utc::now(), None);
        assert_eq!(
            queue.lock().expect("lock").len(),
            1,
            "a not-yet-eligible entry (and a None config) must be retained, not dropped"
        );
    }

    // -- collect_compaction_candidates tests --

    #[test]
    fn candidates_only_from_upsert_tables() {
        let tmp = TempDir::new().expect("create temp dir");

        let mut catalog = Catalog::load(tmp.path()).expect("load catalog");

        // Create an append-only table with "invalid" rows — should be ignored.
        catalog
            .create_table("append_table", test_schema())
            .expect("create append table");
        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        catalog
            .add_segment(
                "append_table",
                segment_with_invalids("seg-a", old, 5000, Some(2000)),
            )
            .expect("add segment");

        // Create an upsert table with invalid rows — should be picked up.
        catalog
            .create_table_with_config(
                "upsert_table",
                test_schema(),
                None,
                Some(test_upsert_config()),
            )
            .expect("create upsert table");
        catalog
            .add_segment(
                "upsert_table",
                segment_with_invalids("seg-u", old, 5000, Some(2000)),
            )
            .expect("add segment");

        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let policy = CompactionPolicy::default();

        let (to_compact, to_delete) = collect_compaction_candidates(
            &catalog_arc,
            &crate::bitmap_registry::new_bitmap_registry(),
            &policy,
        )
        .expect("collect candidates");

        // Only the upsert table should be considered.
        assert!(
            to_compact.iter().any(|(t, _)| t == "upsert_table"),
            "upsert table segment should be a compaction candidate"
        );
        assert!(
            !to_compact.iter().any(|(t, _)| t == "append_table"),
            "append-only table should not be a compaction candidate"
        );
        assert!(to_delete.is_empty(), "no segments should be fully dead");
    }

    #[test]
    fn candidates_use_live_registry_bitmap_when_catalog_count_is_stale() {
        // FLA-108 bug #4: on an idle upsert table the catalog's
        // invalid_row_count goes stale (only flush_dirty_bitmaps refreshes it),
        // so a bitmap-carrying S3 segment would never be compaction-eligible.
        // collect_compaction_candidates must consult the LIVE registry bitmap.
        let tmp = TempDir::new().expect("create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("load catalog");
        catalog
            .create_table_with_config("profiles", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        // Catalog records NO invalid rows (stale) — without the registry this
        // segment would be skipped entirely.
        catalog
            .add_segment(
                "profiles",
                segment_with_invalids("seg-idle", old, 5000, None),
            )
            .expect("add segment");
        catalog.save().expect("save");
        let catalog_arc = Arc::new(RwLock::new(catalog));

        // Live registry: 2000 of 5000 rows have been invalidated by later
        // upserts (3000 still valid).
        let registry = crate::bitmap_registry::new_bitmap_registry();
        let live: RoaringBitmap = (0u32..3000).collect();
        crate::bitmap_registry::register_bitmap(&registry, "profiles", "seg-idle", live)
            .expect("register bitmap");

        let policy = CompactionPolicy::default();
        let (to_compact, _) = collect_compaction_candidates(&catalog_arc, &registry, &policy)
            .expect("collect candidates");

        assert!(
            to_compact.iter().any(|(_, id)| id == "seg-idle"),
            "idle segment with live registry invalidations must be a compaction candidate \
             even though the catalog's invalid_row_count is stale (None)"
        );
    }

    #[test]
    fn candidates_use_registry_for_fully_dead_segment() {
        // A segment whose live bitmap is entirely empty (every row superseded)
        // must be selected for deletion from the registry alone.
        let tmp = TempDir::new().expect("create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("load catalog");
        catalog
            .create_table_with_config("profiles", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");
        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        catalog
            .add_segment(
                "profiles",
                segment_with_invalids("seg-dead", old, 100, None),
            )
            .expect("add segment");
        catalog.save().expect("save");
        let catalog_arc = Arc::new(RwLock::new(catalog));

        let registry = crate::bitmap_registry::new_bitmap_registry();
        crate::bitmap_registry::register_bitmap(
            &registry,
            "profiles",
            "seg-dead",
            RoaringBitmap::new(),
        )
        .expect("register empty bitmap");

        let policy = CompactionPolicy::default();
        let (_, to_delete) = collect_compaction_candidates(&catalog_arc, &registry, &policy)
            .expect("collect candidates");

        assert!(
            to_delete.iter().any(|(_, id)| id == "seg-dead"),
            "fully-invalidated segment (empty live bitmap) must be marked for deletion"
        );
    }

    #[test]
    fn candidates_respect_min_segment_age() {
        let tmp = TempDir::new().expect("create temp dir");

        let mut catalog = Catalog::load(tmp.path()).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        // Fresh segment (just created) — should not be picked up.
        let fresh = Utc::now();
        catalog
            .add_segment(
                "events",
                segment_with_invalids("fresh-seg", fresh, 5000, Some(2000)),
            )
            .expect("add segment");

        // Old segment — should be picked up.
        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        catalog
            .add_segment(
                "events",
                segment_with_invalids("old-seg", old, 5000, Some(2000)),
            )
            .expect("add segment");

        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let policy = CompactionPolicy::default();

        let (to_compact, _) = collect_compaction_candidates(
            &catalog_arc,
            &crate::bitmap_registry::new_bitmap_registry(),
            &policy,
        )
        .expect("collect candidates");

        let compact_ids: Vec<&str> = to_compact.iter().map(|(_, id)| id.as_str()).collect();
        assert!(
            compact_ids.contains(&"old-seg"),
            "old segment should be a compaction candidate"
        );
        assert!(
            !compact_ids.contains(&"fresh-seg"),
            "fresh segment should NOT be a compaction candidate"
        );
    }

    #[test]
    fn candidates_respect_min_invalid_rows_threshold() {
        let tmp = TempDir::new().expect("create temp dir");

        let mut catalog = Catalog::load(tmp.path()).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");

        // Segment with too few invalid rows — below the default 1000 threshold.
        catalog
            .add_segment(
                "events",
                segment_with_invalids("few-invalid", old, 5000, Some(100)),
            )
            .expect("add segment");

        // Segment with enough invalid rows.
        catalog
            .add_segment(
                "events",
                segment_with_invalids("many-invalid", old, 5000, Some(2000)),
            )
            .expect("add segment");

        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let policy = CompactionPolicy::default();

        let (to_compact, _) = collect_compaction_candidates(
            &catalog_arc,
            &crate::bitmap_registry::new_bitmap_registry(),
            &policy,
        )
        .expect("collect candidates");

        let compact_ids: Vec<&str> = to_compact.iter().map(|(_, id)| id.as_str()).collect();
        assert!(
            compact_ids.contains(&"many-invalid"),
            "segment with many invalid rows should be a candidate"
        );
        assert!(
            !compact_ids.contains(&"few-invalid"),
            "segment with few invalid rows should not be a candidate"
        );
    }

    #[test]
    fn candidates_respect_min_invalid_ratio() {
        let tmp = TempDir::new().expect("create temp dir");

        let mut catalog = Catalog::load(tmp.path()).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");

        // Segment with 10% invalid (below 20% threshold) but > 1000 invalid rows.
        catalog
            .add_segment(
                "events",
                segment_with_invalids("low-ratio", old, 20_000, Some(1500)),
            )
            .expect("add segment");

        // Segment with 50% invalid (above 20% threshold).
        catalog
            .add_segment(
                "events",
                segment_with_invalids("high-ratio", old, 4000, Some(2000)),
            )
            .expect("add segment");

        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let policy = CompactionPolicy::default();

        let (to_compact, _) = collect_compaction_candidates(
            &catalog_arc,
            &crate::bitmap_registry::new_bitmap_registry(),
            &policy,
        )
        .expect("collect candidates");

        let compact_ids: Vec<&str> = to_compact.iter().map(|(_, id)| id.as_str()).collect();
        assert!(
            compact_ids.contains(&"high-ratio"),
            "segment with high invalid ratio should be a candidate"
        );
        assert!(
            !compact_ids.contains(&"low-ratio"),
            "segment with low invalid ratio should not be a candidate"
        );
    }

    #[test]
    fn fully_dead_segments_marked_for_deletion() {
        let tmp = TempDir::new().expect("create temp dir");

        let mut catalog = Catalog::load(tmp.path()).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");

        // 100% invalid — all rows dead.
        catalog
            .add_segment(
                "events",
                segment_with_invalids("all-dead", old, 1000, Some(1000)),
            )
            .expect("add segment");

        // More invalid than total (edge case: invalid_count > row_count).
        catalog
            .add_segment(
                "events",
                segment_with_invalids("over-dead", old, 500, Some(600)),
            )
            .expect("add segment");

        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let policy = CompactionPolicy::default();

        let (to_compact, to_delete) = collect_compaction_candidates(
            &catalog_arc,
            &crate::bitmap_registry::new_bitmap_registry(),
            &policy,
        )
        .expect("collect candidates");

        let delete_ids: Vec<&str> = to_delete.iter().map(|(_, id)| id.as_str()).collect();
        assert!(
            delete_ids.contains(&"all-dead"),
            "100% dead segment should be in delete list"
        );
        assert!(
            delete_ids.contains(&"over-dead"),
            "over-dead segment should be in delete list"
        );
        assert!(
            to_compact.is_empty(),
            "fully-dead segments should not be in compact list"
        );
    }

    #[test]
    fn segments_without_invalid_count_skipped() {
        let tmp = TempDir::new().expect("create temp dir");

        let mut catalog = Catalog::load(tmp.path()).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");

        // Segment with no invalid_row_count set (None).
        catalog
            .add_segment("events", segment_with_invalids("no-count", old, 1000, None))
            .expect("add segment");

        // Segment with invalid_count = 0.
        catalog
            .add_segment(
                "events",
                segment_with_invalids("zero-invalid", old, 1000, Some(0)),
            )
            .expect("add segment");

        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let policy = CompactionPolicy::default();

        let (to_compact, to_delete) = collect_compaction_candidates(
            &catalog_arc,
            &crate::bitmap_registry::new_bitmap_registry(),
            &policy,
        )
        .expect("collect candidates");

        assert!(
            to_compact.is_empty(),
            "segments with no/zero invalid count should not be candidates"
        );
        assert!(
            to_delete.is_empty(),
            "segments with no/zero invalid count should not be in delete list"
        );
    }

    struct RemoteRewriteFixture {
        root: TempDir,
        catalog: Arc<RwLock<Catalog>>,
        config: ObjectStorageConfig,
        bitmaps: BitmapRegistry,
        pk: PkIndexRegistry,
        providers: TableProviderRegistry,
        cache: ParquetMetadataCache,
        deferred: DeferredDeleteQueue,
    }

    struct RemoteStage {
        segment: PathBuf,
        staging: PathBuf,
        backup: PathBuf,
        bitmap: RoaringBitmap,
        rows: usize,
        size: u64,
        remote: PreparedRemoteRewrite,
    }

    impl RemoteStage {
        fn staged(&self) -> StagedRewrite<'_> {
            StagedRewrite {
                segment_dir: &self.segment,
                staging_dir: &self.staging,
                backup_dir: &self.backup,
                bitmap_snapshot: &self.bitmap,
                live_row_count: self.rows,
                new_size: self.size,
                remote: Some(&self.remote),
            }
        }
    }

    impl RemoteRewriteFixture {
        fn new() -> Self {
            let root = TempDir::new().expect("remote rewrite root");
            let config = ObjectStorageConfig {
                endpoint: crate::object_storage::IN_MEMORY_ENDPOINT.to_owned(),
                bucket: format!("rewrite-{}", uuid::Uuid::new_v4()),
                access_key_id: String::new(),
                secret_access_key: String::new(),
                region: "us-east-1".to_owned(),
                allow_http: true,
            };
            let segment_dir = write_test_segment(
                root.path(),
                "users",
                "remote",
                &[1, 2, 3, 4],
                &["a", "b", "c", "d"],
                &[1, 3],
            );
            let parquet = segment_dir.join("data.parquet");
            let size = std::fs::metadata(&parquet)
                .expect("original metadata")
                .len();
            let store = crate::object_storage::build_object_store(&config).expect("memory store");
            tokio::runtime::Handle::current()
                .block_on(crate::object_storage::upload_to_object_store(
                    &store,
                    &parquet,
                    &config.segment_key("users", "remote"),
                ))
                .expect("upload original generation");
            std::fs::remove_file(parquet).expect("remote storage only");
            let mut catalog = Catalog::load(root.path()).expect("catalog");
            catalog
                .create_table_with_config("users", test_schema(), None, Some(test_upsert_config()))
                .expect("table");
            let mut metadata = segment_with_invalids("remote", Utc::now(), 4, Some(2));
            metadata.size_bytes = size;
            metadata.parquet_location = Some(config.segment_url("users", "remote"));
            catalog
                .add_segment("users", metadata)
                .expect("original catalog entry");
            catalog.save().expect("persist original catalog");
            let bitmaps = crate::bitmap_registry::new_bitmap_registry();
            crate::bitmap_registry::register_bitmap(
                &bitmaps,
                "users",
                "remote",
                [1, 3].into_iter().collect(),
            )
            .expect("original bitmap");
            Self {
                root,
                catalog: Arc::new(RwLock::new(catalog)),
                config,
                bitmaps,
                pk: crate::upsert::new_pk_index_registry(),
                providers: crate::ingestion::mutable_table_provider::new_table_provider_registry(),
                cache: ParquetMetadataCache::new(0),
                deferred: test_deferred_queue(),
            }
        }

        fn prepare(&self) -> RemoteStage {
            let segment = self.directory();
            let staging = segment.with_extension("compacting");
            let backup = segment.with_extension("old");
            let (bitmap, rows, size) =
                stage_live_rows(&self.context(), "users", "remote", &segment, &staging)
                    .expect("stage live rows")
                    .expect("live rows remain");
            let remote = upload_staged_segment_to_s3(
                &self.context(),
                "users",
                "remote",
                &self.config.segment_url("users", "remote"),
                &staging,
            )
            .expect("prepare immutable remote object");
            RemoteStage {
                segment,
                staging,
                backup,
                bitmap,
                rows,
                size,
                remote,
            }
        }

        fn context(&self) -> CompactionContext<'_> {
            CompactionContext {
                catalog: &self.catalog,
                data_dir: self.root.path(),
                bitmap_registry: &self.bitmaps,
                pk_index_registry: &self.pk,
                provider_registry: &self.providers,
                parquet_metadata_cache: &self.cache,
                decoded_column_cache: None,
                object_store_config: Some(&self.config),
                shared_validity_store: None,
                deferred_deletes: &self.deferred,
                orphan_grace: Duration::ZERO,
            }
        }

        fn directory(&self) -> PathBuf {
            self.root.path().join("tables/users/remote")
        }

        fn metadata(&self) -> SegmentMetadata {
            self.catalog
                .read()
                .expect("catalog")
                .get_table("users")
                .expect("table")
                .segments()[0]
                .clone()
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn remote_rewrite_publishes_url_bitmap_and_rows_together_and_preserves_active_object() {
        tokio::task::block_in_place(|| {
            let fixture = RemoteRewriteFixture::new();
            let original = fixture.config.segment_url("users", "remote");
            let authority = crate::file_lifetime::remote_store_config_authority(&fixture.config)
                .expect("storage authority");
            let lease_key = crate::file_lifetime::scoped_remote_key(&authority, &original);
            let old_lease = crate::file_lifetime::acquire_remote(&lease_key).expect("active query");
            let old_bitmap =
                crate::bitmap_registry::get_bitmap(&fixture.bitmaps, "users", "remote")
                    .expect("old bitmap");
            compact_segment(&fixture.context(), "users", "remote").expect("remote rewrite");
            let metadata = fixture.metadata();
            let published = metadata.parquet_location.expect("published remote URL");
            assert_ne!(published, original);
            assert_eq!(metadata.row_count, 2);
            let current = crate::bitmap_registry::get_bitmap(&fixture.bitmaps, "users", "remote")
                .expect("new bitmap");
            assert!(!Arc::ptr_eq(&old_bitmap, &current));
            assert_eq!(
                *current.read().expect("current visibility"),
                [0, 1].into_iter().collect()
            );
            assert_eq!(
                *old_bitmap.read().expect("old visibility"),
                [1, 3].into_iter().collect()
            );
            assert!(!fixture.directory().join("data.parquet").exists());
            let store = crate::object_storage::build_object_store(&fixture.config).expect("store");
            let new_key =
                crate::object_storage::key_from_s3_url(&published, &fixture.config.bucket)
                    .expect("new key");
            let downloaded = fixture.root.path().join("new.parquet");
            tokio::runtime::Handle::current()
                .block_on(crate::object_storage::download_from_object_store(
                    &store,
                    new_key,
                    &downloaded,
                ))
                .expect("read committed object");
            let (_, batches) = read_parquet_batches(&downloaded).expect("new generation rows");
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
            assert_eq!(fixture.deferred.lock().expect("queue")[0].s3_url, original);
            drain_deferred_deletes(&fixture.deferred, Some(&fixture.config), Utc::now(), None);
            let old_key =
                object_store::path::Path::from(fixture.config.segment_key("users", "remote"));
            assert!(
                tokio::runtime::Handle::current()
                    .block_on(store.head(&old_key))
                    .is_ok(),
                "active old snapshot survives deferred deletion"
            );
            drop(old_lease);
            drain_deferred_deletes(&fixture.deferred, Some(&fixture.config), Utc::now(), None);
            assert!(
                tokio::runtime::Handle::current()
                    .block_on(store.head(&old_key))
                    .is_err()
            );
        });
    }

    fn publish_new_remote_source_before_prepare(
        fixture: &RemoteRewriteFixture,
        shared: &(Arc<ObjectStorageConfig>, Arc<str>),
    ) -> (SegmentMetadata, Vec<RecordBatch>) {
        let directory = write_test_segment(
            fixture.root.path(),
            "alternate",
            "source-b",
            &[11, 12, 13, 14],
            &["w", "x", "y", "z"],
            &[1, 3],
        );
        let data = directory.join("data.parquet");
        let store = crate::object_storage::build_object_store(&fixture.config).unwrap();
        tokio::runtime::Handle::current()
            .block_on(crate::object_storage::upload_to_object_store(
                &store,
                &data,
                &fixture
                    .config
                    .segment_key_versioned("users", "remote", "current-b"),
            ))
            .unwrap();
        let mut next = fixture.metadata();
        next.parquet_location = Some(fixture.config.segment_url_versioned(
            "users",
            "remote",
            "current-b",
        ));
        next.size_bytes = std::fs::metadata(&data).unwrap().len();
        let mut references = crate::local_validity::StartupValidity::new(1, &None).unwrap();
        tokio::runtime::Handle::current()
            .block_on(references.stage(
                fixture.root.path(),
                "users",
                &next,
                &[1, 3].into_iter().collect(),
                Some(shared),
                &None,
            ))
            .unwrap();
        let mut catalog = fixture.catalog.write().unwrap();
        catalog.remove_segment("users", "remote").unwrap();
        catalog.add_segment("users", next.clone()).unwrap();
        catalog
            .publish_native_validity_migration("users", references)
            .unwrap();
        drop(catalog);
        (next, read_parquet_batches(&data).unwrap().1)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn staged_remote_a_is_rejected_if_catalog_selects_b_before_prepare() {
        tokio::task::block_in_place(|| {
            let fixture = RemoteRewriteFixture::new();
            let prepared_a = fixture.prepare();
            let shared = (
                Arc::new(fixture.config.clone()),
                Arc::<str>::from("validity-only"),
            );
            let (selected_b, batches) = publish_new_remote_source_before_prepare(&fixture, &shared);
            let bitmap: RoaringBitmap = [1, 3].into_iter().collect();
            let mut manager =
                crate::upsert::manager::PartitionUpsertManager::new(vec!["id".to_owned()]).unwrap();
            manager
                .index_segment_batches("remote", &batches, Some(&bitmap))
                .unwrap();
            let manager = Arc::new(Mutex::new(manager));
            fixture
                .pk
                .write()
                .unwrap()
                .insert("users".to_owned(), Arc::clone(&manager));
            // Equal bitmaps cannot establish that staged rows came from B.
            assert_eq!(
                *crate::bitmap_registry::get_bitmap(&fixture.bitmaps, "users", "remote")
                    .unwrap()
                    .read()
                    .unwrap(),
                prepared_a.bitmap
            );
            let mut context = fixture.context();
            context.shared_validity_store = Some(&shared);
            crate::shared_validity::fail_local_stage_after(&shared.0, 0);
            let error = commit_segment_rewrite(&context, "users", "remote", &prepared_a.staged())
                .unwrap_err();
            assert!(format!("{error:#}").contains("snapshot changed before validity staging"));
            assert_eq!(
                fixture.metadata().parquet_location,
                selected_b.parquet_location
            );
            assert_eq!(fixture.metadata().row_count, 4);
            assert!(!prepared_a.backup.exists());
            let incoming = RecordBatch::try_new(
                test_schema(),
                vec![
                    Arc::new(Int64Array::from(vec![99])),
                    Arc::new(StringArray::from(vec!["new"])),
                ],
            )
            .unwrap();
            let mutable = Arc::new(crate::ingestion::mutable_segment::MutableSegment::new(
                test_schema(),
                0,
                0,
            ));
            manager
                .lock()
                .unwrap()
                .prepare_append(&mutable, 0, &incoming)
                .unwrap();
            assert_eq!(
                manager
                    .lock()
                    .unwrap()
                    .segment_valid_doc_ids("remote")
                    .unwrap(),
                bitmap
            );
            // The upload-failure hook must remain unused: rejection happened
            // before required immutable validity upload as well as REWRITE.
            let reference = fixture
                .catalog
                .read()
                .unwrap()
                .get_table("users")
                .unwrap()
                .committed_validity()["remote"]
                .clone();
            let stage_error = tokio::runtime::Handle::current()
                .block_on(crate::shared_validity::stage_local_version(
                    &shared.0, &shared.1, "users", &reference, &bitmap, &None,
                ))
                .unwrap_err();
            assert!(format!("{stage_error:#}").contains("injected required shared bitmap upload"));
        });
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stale_remote_rewrite_retires_only_unpublished_upload() {
        tokio::task::block_in_place(|| {
            let fixture = RemoteRewriteFixture::new();
            let prepared = fixture.prepare();
            let bitmap = crate::bitmap_registry::get_bitmap(&fixture.bitmaps, "users", "remote")
                .expect("live bitmap");
            bitmap
                .write()
                .expect("invalidate while uploading")
                .remove(1);
            assert!(
                !commit_segment_rewrite(&fixture.context(), "users", "remote", &prepared.staged())
                    .expect("reject stale staging")
            );
            retire_unreferenced_rewrite(&fixture.context(), "users", "remote", &prepared.remote)
                .expect("retire aborted upload");
            assert_eq!(
                fixture.metadata().parquet_location.as_deref(),
                Some(prepared.remote.original_location.as_str())
            );
            assert_eq!(fixture.metadata().row_count, 4);
            assert_eq!(
                fixture.deferred.lock().expect("queue")[0].s3_url,
                prepared.remote.location
            );
            assert!(!prepared.staging.exists());
            let store = crate::object_storage::build_object_store(&fixture.config).expect("store");
            drain_deferred_deletes(&fixture.deferred, Some(&fixture.config), Utc::now(), None);
            let old_key =
                object_store::path::Path::from(fixture.config.segment_key("users", "remote"));
            assert!(
                tokio::runtime::Handle::current()
                    .block_on(store.head(&old_key))
                    .is_ok(),
                "uncommitted rewrite cannot delete original data"
            );
        });
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn renamed_checkpoint_sync_failure_preserves_compacted_generation_and_both_objects() {
        tokio::task::block_in_place(|| {
            let fixture = RemoteRewriteFixture::new();
            let prepared = fixture.prepare();
            fixture
                .catalog
                .read()
                .unwrap()
                .fail_next_checkpoint_syncs(1);
            assert!(
                commit_segment_rewrite(&fixture.context(), "users", "remote", &prepared.staged())
                    .is_err()
            );
            assert_eq!(fixture.metadata().row_count, 2);
            assert_eq!(
                fixture.metadata().parquet_location.as_deref(),
                Some(prepared.remote.location.as_str())
            );
            assert!(
                prepared.backup.exists(),
                "ambiguous directory durability retains rollback data"
            );
            let current =
                crate::bitmap_registry::get_bitmap(&fixture.bitmaps, "users", "remote").unwrap();
            assert_eq!(*current.read().unwrap(), [0, 1].into_iter().collect());
            retire_unreferenced_rewrite(&fixture.context(), "users", "remote", &prepared.remote)
                .unwrap();
            assert!(
                fixture.deferred.lock().unwrap().is_empty(),
                "neither object retires behind an uncertain checkpoint"
            );
            recover_incomplete_compactions(fixture.root.path());
            let recovered = Catalog::load(fixture.root.path()).unwrap();
            let metadata = recovered
                .get_table("users")
                .unwrap()
                .segment("remote")
                .unwrap();
            assert_eq!(metadata.row_count, 2);
            assert_eq!(
                metadata.parquet_location.as_deref(),
                Some(prepared.remote.location.as_str())
            );
            assert_eq!(
                ParquetSegment::load_bitmap(&prepared.segment)
                    .unwrap()
                    .unwrap(),
                [0, 1].into_iter().collect()
            );
        });
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn pending_replacement_blocks_candidate_rewrite_and_dead_segment_deletion() {
        tokio::task::block_in_place(|| {
            let fixture = RemoteRewriteFixture::new();
            let prepared = fixture.prepare();
            let bitmap =
                crate::bitmap_registry::get_bitmap(&fixture.bitmaps, "users", "remote").unwrap();
            let mut live = bitmap.write().unwrap();
            crate::bitmap_registry::invalidate_for_partition(
                &fixture.bitmaps,
                "users",
                "remote",
                &bitmap,
                &mut live,
                1,
                7,
            )
            .unwrap();
            drop(live);
            let policy = CompactionPolicy {
                min_segment_age: Duration::ZERO,
                min_invalid_rows: 1,
                min_invalid_ratio: 0.0,
                ..CompactionPolicy::default()
            };
            let (compact, delete) =
                collect_compaction_candidates(&fixture.catalog, &fixture.bitmaps, &policy).unwrap();
            assert!(compact.is_empty() && delete.is_empty());
            assert!(
                !commit_segment_rewrite(&fixture.context(), "users", "remote", &prepared.staged())
                    .unwrap()
            );
            delete_dead_segment(
                &fixture.context(),
                "users",
                "remote",
                Some(&prepared.remote.original_location),
            )
            .unwrap();
            assert_eq!(fixture.metadata().row_count, 4);
            assert!(fixture.deferred.lock().unwrap().is_empty());
        });
    }

    async fn migrate_compaction_fixture(root: &std::path::Path) -> Arc<RwLock<Catalog>> {
        let catalog = setup_compaction_fixture(root, &[0, 2, 4], 2);
        let metadata = catalog
            .read()
            .unwrap()
            .get_table("users")
            .unwrap()
            .segment("seg-live")
            .unwrap()
            .clone();
        let bitmap = [0, 2, 4].into_iter().collect();
        let mut startup = crate::local_validity::StartupValidity::new(1, &None).unwrap();
        startup
            .stage(root, "users", &metadata, &bitmap, None, &None)
            .await
            .unwrap();
        catalog
            .write()
            .unwrap()
            .publish_native_validity_migration("users", startup)
            .unwrap();
        catalog
    }

    async fn assert_native_restart_query(root: &std::path::Path) {
        let catalog = Catalog::load(root).unwrap();
        let table = catalog.get_table("users").unwrap();
        let metadata = table.segment("seg-live").unwrap();
        let registry = crate::bitmap_registry::new_bitmap_registry();
        crate::local_validity::load_committed(
            root,
            "users",
            metadata,
            &table.committed_validity()["seg-live"],
            &None,
        )
        .unwrap()
        .install(&registry, "users", "seg-live")
        .unwrap();
        // Registry hydration uses exact authority. Later sidecar damage must
        // not replace the selected mask used to build the production provider.
        let mut sidecar =
            std::fs::File::create(root.join("tables/users/seg-live/valid_docs.bitmap")).unwrap();
        RoaringBitmap::new().serialize_into(&mut sidecar).unwrap();
        sidecar.sync_all().unwrap();
        let schema = test_schema();
        let cache = Arc::new(ParquetMetadataCache::new(0));
        let immutable = Arc::new(crate::table_provider::SegmentTable::new(
            Arc::clone(&schema),
            vec![],
            Arc::clone(&cache),
        ));
        let provider = crate::ingestion::mutable_table_provider::MutableTableProvider::new(
            schema,
            immutable,
            Arc::new(RwLock::new(vec![])),
            cache,
        )
        .with_bitmap_registry(registry);
        let catalog = Arc::new(RwLock::new(catalog));
        provider
            .refresh_immutable_from_catalog(&catalog, "users")
            .unwrap();
        let context =
            datafusion::prelude::SessionContext::new_with_config(crate::default_session_config());
        context.register_table("users", Arc::new(provider)).unwrap();
        let batches = context
            .sql("SELECT id FROM users ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let ids: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(ids, [1, 3, 5]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn migrated_native_compaction_renews_exact_authority_on_restart() {
        let root = TempDir::new().unwrap();
        let catalog = migrate_compaction_fixture(root.path()).await;
        let old_identity = catalog
            .read()
            .unwrap()
            .get_table("users")
            .unwrap()
            .committed_validity()["seg-live"]
            .data_identity
            .clone();
        tokio::task::block_in_place(|| {
            let bitmaps = crate::bitmap_registry::new_bitmap_registry();
            crate::bitmap_registry::register_bitmap(
                &bitmaps,
                "users",
                "seg-live",
                [0, 2, 4].into_iter().collect(),
            )
            .unwrap();
            let pk = crate::upsert::new_pk_index_registry();
            let providers = crate::ingestion::mutable_table_provider::new_table_provider_registry();
            let cache = ParquetMetadataCache::new(0);
            let deferred = test_deferred_queue();
            compact_segment(
                &CompactionContext {
                    catalog: &catalog,
                    data_dir: root.path(),
                    bitmap_registry: &bitmaps,
                    pk_index_registry: &pk,
                    provider_registry: &providers,
                    parquet_metadata_cache: &cache,
                    decoded_column_cache: None,
                    object_store_config: None,
                    shared_validity_store: None,
                    deferred_deletes: &deferred,
                    orphan_grace: ORPHAN_DIR_MIN_AGE,
                },
                "users",
                "seg-live",
            )
            .unwrap();
            let reopened = Catalog::load(root.path()).unwrap();
            let table = reopened.get_table("users").unwrap();
            let segment = table.segment("seg-live").unwrap();
            let reference = &table.committed_validity()["seg-live"];
            assert_ne!(reference.data_identity, old_identity);
            assert_eq!(segment.row_count, 3);
            assert!(table.native_validity_migration().is_some());
            assert_eq!(
                *crate::local_validity::load_committed(
                    root.path(),
                    "users",
                    segment,
                    reference,
                    &None
                )
                .unwrap(),
                [0, 1, 2].into_iter().collect()
            );
        });
        assert_native_restart_query(root.path()).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn native_promotion_before_checkpoint_restores_exact_old_generation() {
        let root = TempDir::new().unwrap();
        let catalog = migrate_compaction_fixture(root.path()).await;
        tokio::task::block_in_place(|| {
            let segment = root.path().join("tables/users/seg-live");
            let staging = segment.with_extension("compacting");
            let backup = segment.with_extension("old");
            write_test_segment(
                root.path(),
                "users",
                "seg-live.compacting",
                &[1, 3, 5],
                &["Alice", "Charlie", "Eve"],
                &[0, 1, 2],
            );
            let previous = catalog
                .read()
                .unwrap()
                .get_table("users")
                .unwrap()
                .committed_validity()["seg-live"]
                .data_identity
                .clone();
            write_native_authority_marker(&staging, &previous).unwrap();
            std::fs::rename(&segment, &backup).unwrap();
            std::fs::rename(&staging, &segment).unwrap();
            // A real startup runs directory recovery before exact-ref restore.
            let reopened = Catalog::load(root.path()).unwrap();
            let table = reopened.get_table("users").unwrap();
            let selected = table.segment("seg-live").unwrap();
            assert_eq!(selected.row_count, 5);
            assert_eq!(
                crate::local_validity::data_identity(root.path(), "users", selected).unwrap(),
                previous
            );
            assert_eq!(
                *crate::local_validity::load_committed(
                    root.path(),
                    "users",
                    selected,
                    &table.committed_validity()["seg-live"],
                    &None
                )
                .unwrap(),
                [0, 2, 4].into_iter().collect()
            );
            assert!(!backup.exists());
        });
        assert_native_restart_query(root.path()).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn native_checkpoint_visible_fsync_failure_keeps_new_authority() {
        let root = TempDir::new().unwrap();
        let catalog = migrate_compaction_fixture(root.path()).await;
        tokio::task::block_in_place(|| {
            let segment = root.path().join("tables/users/seg-live");
            let staging = segment.with_extension("compacting");
            let backup = segment.with_extension("old");
            let bitmaps = crate::bitmap_registry::new_bitmap_registry();
            crate::bitmap_registry::register_bitmap(
                &bitmaps,
                "users",
                "seg-live",
                [0, 2, 4].into_iter().collect(),
            )
            .unwrap();
            let pk = crate::upsert::new_pk_index_registry();
            let providers = crate::ingestion::mutable_table_provider::new_table_provider_registry();
            let cache = ParquetMetadataCache::new(0);
            let deferred = test_deferred_queue();
            let context = CompactionContext {
                catalog: &catalog,
                data_dir: root.path(),
                bitmap_registry: &bitmaps,
                pk_index_registry: &pk,
                provider_registry: &providers,
                parquet_metadata_cache: &cache,
                decoded_column_cache: None,
                object_store_config: None,
                shared_validity_store: None,
                deferred_deletes: &deferred,
                orphan_grace: ORPHAN_DIR_MIN_AGE,
            };
            let (bitmap, rows, size) =
                stage_live_rows(&context, "users", "seg-live", &segment, &staging)
                    .unwrap()
                    .unwrap();
            FAIL_NATIVE_REWRITE_CHECKPOINT.with(|fail| fail.set(true));
            assert!(
                commit_segment_rewrite(
                    &context,
                    "users",
                    "seg-live",
                    &StagedRewrite {
                        segment_dir: &segment,
                        staging_dir: &staging,
                        backup_dir: &backup,
                        bitmap_snapshot: &bitmap,
                        live_row_count: rows,
                        new_size: size,
                        remote: None,
                    }
                )
                .is_err()
            );
            assert!(backup.exists());
            assert_eq!(
                catalog
                    .read()
                    .unwrap()
                    .get_table("users")
                    .unwrap()
                    .segment("seg-live")
                    .unwrap()
                    .row_count,
                3
            );
            let reopened = Catalog::load(root.path()).unwrap();
            let table = reopened.get_table("users").unwrap();
            assert_eq!(table.segment("seg-live").unwrap().row_count, 3);
            assert_eq!(
                table.committed_validity()["seg-live"].data_identity,
                crate::local_validity::data_identity(
                    root.path(),
                    "users",
                    table.segment("seg-live").unwrap()
                )
                .unwrap()
            );
            assert!(!backup.exists());
        });
        assert_native_restart_query(root.path()).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn native_rollback_interrupted_after_remove_restores_orphan_backup() {
        let root = TempDir::new().unwrap();
        let catalog = migrate_compaction_fixture(root.path()).await;
        let segment = root.path().join("tables/users/seg-live");
        let staging = segment.with_extension("compacting");
        let backup = segment.with_extension("old");
        write_test_segment(
            root.path(),
            "users",
            "seg-live.compacting",
            &[1, 3, 5],
            &["Alice", "Charlie", "Eve"],
            &[0, 1, 2],
        );
        let previous = catalog
            .read()
            .unwrap()
            .get_table("users")
            .unwrap()
            .committed_validity()["seg-live"]
            .data_identity
            .clone();
        write_native_authority_marker(&staging, &previous).unwrap();
        std::fs::rename(&segment, &backup).unwrap();
        std::fs::rename(&staging, &segment).unwrap();
        // Crash point inside recovery: new generation removed, old not yet restored.
        std::fs::remove_dir_all(&segment).unwrap();
        let reopened = Catalog::load(root.path()).unwrap();
        let table = reopened.get_table("users").unwrap();
        assert_eq!(table.segment("seg-live").unwrap().row_count, 5);
        assert_eq!(
            table.committed_validity()["seg-live"].data_identity,
            previous
        );
        assert!(!backup.exists());
        assert_native_restart_query(root.path()).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn descriptor_only_original_is_checkpointed_before_compaction_promotion() {
        let root = TempDir::new().unwrap();
        let catalog = migrate_compaction_fixture(root.path()).await;
        // Keep the migrated table but remove its segment from the checkpoint,
        // then republish it exclusively through a normal-seal descriptor.
        let metadata = {
            let mut catalog = catalog.write().unwrap();
            let original = catalog
                .get_table("users")
                .unwrap()
                .segment("seg-live")
                .unwrap()
                .clone();
            catalog.remove_segment("users", "seg-live").unwrap();
            catalog.save().unwrap();
            original
        };
        let mut references = crate::local_validity::StartupValidity::new(1, &None).unwrap();
        references
            .stage(
                root.path(),
                "users",
                &metadata,
                &[0, 2, 4].into_iter().collect(),
                None,
                &None,
            )
            .await
            .unwrap();
        catalog
            .write()
            .unwrap()
            .persist_sealed_segment_with_validity("users", metadata, references.references, 0, 17)
            .unwrap();
        let raw: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.path().join("catalog.json")).unwrap())
                .unwrap();
        assert!(
            raw["tables"]["users"]["committed_validity"]
                .get("seg-live")
                .is_none()
        );
        tokio::task::block_in_place(|| {
            let bitmaps = crate::bitmap_registry::new_bitmap_registry();
            crate::bitmap_registry::register_bitmap(
                &bitmaps,
                "users",
                "seg-live",
                [0, 2, 4].into_iter().collect(),
            )
            .unwrap();
            let pk = crate::upsert::new_pk_index_registry();
            let providers = crate::ingestion::mutable_table_provider::new_table_provider_registry();
            let cache = ParquetMetadataCache::new(0);
            let deferred = test_deferred_queue();
            let context = CompactionContext {
                catalog: &catalog,
                data_dir: root.path(),
                bitmap_registry: &bitmaps,
                pk_index_registry: &pk,
                provider_registry: &providers,
                parquet_metadata_cache: &cache,
                decoded_column_cache: None,
                object_store_config: None,
                shared_validity_store: None,
                deferred_deletes: &deferred,
                orphan_grace: ORPHAN_DIR_MIN_AGE,
            };
            // A failed originals checkpoint must abort before directory mutation.
            catalog.read().unwrap().fail_next_checkpoint_syncs(1);
            assert!(compact_segment(&context, "users", "seg-live").is_err());
            let directory = root.path().join("tables/users/seg-live");
            assert!(!directory.with_extension("old").exists());
            assert!(!directory.join(NATIVE_AUTHORITY_MARKER).exists());
            let reopened = Catalog::load(root.path()).unwrap();
            let table = reopened.get_table("users").unwrap();
            assert_eq!(table.segment("seg-live").unwrap().row_count, 5);
            assert_eq!(table.committed_offsets().get(&0), Some(&17));
            assert_eq!(
                table.committed_validity()["seg-live"].data_identity,
                crate::local_validity::data_identity(
                    root.path(),
                    "users",
                    table.segment("seg-live").unwrap()
                )
                .unwrap()
            );
        });
        assert_native_restart_query(root.path()).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn original_checkpoint_failure_leaves_nonempty_disk_manager_writable() {
        let root = TempDir::new().unwrap();
        let catalog = migrate_compaction_fixture(root.path()).await;
        tokio::task::block_in_place(|| {
            let directory = root.path().join("tables/users/seg-live");
            let bitmap: RoaringBitmap = [0, 2, 4].into_iter().collect();
            let mut manager =
                crate::upsert::manager::PartitionUpsertManager::new(vec!["id".to_owned()]).unwrap();
            let (_, batches) = read_parquet_batches(&directory.join("data.parquet")).unwrap();
            manager
                .index_segment_batches("seg-live", &batches, Some(&bitmap))
                .unwrap();
            assert_eq!(manager.segment_valid_doc_ids("seg-live").unwrap(), bitmap);
            let manager = Arc::new(Mutex::new(manager));
            let pk = crate::upsert::new_pk_index_registry();
            pk.write()
                .unwrap()
                .insert("users".to_owned(), Arc::clone(&manager));
            let bitmaps = crate::bitmap_registry::new_bitmap_registry();
            crate::bitmap_registry::register_bitmap(&bitmaps, "users", "seg-live", bitmap.clone())
                .unwrap();
            let providers = crate::ingestion::mutable_table_provider::new_table_provider_registry();
            let cache = ParquetMetadataCache::new(0);
            let deferred = test_deferred_queue();
            let context = CompactionContext {
                catalog: &catalog,
                data_dir: root.path(),
                bitmap_registry: &bitmaps,
                pk_index_registry: &pk,
                provider_registry: &providers,
                parquet_metadata_cache: &cache,
                decoded_column_cache: None,
                object_store_config: None,
                shared_validity_store: None,
                deferred_deletes: &deferred,
                orphan_grace: ORPHAN_DIR_MIN_AGE,
            };
            catalog.read().unwrap().fail_next_checkpoint_syncs(1);
            assert!(compact_segment(&context, "users", "seg-live").is_err());
            assert!(!directory.with_extension("old").exists());
            let mutable = Arc::new(crate::ingestion::mutable_segment::MutableSegment::new(
                test_schema(),
                0,
                0,
            ));
            let incoming = RecordBatch::try_new(
                test_schema(),
                vec![
                    Arc::new(Int64Array::from(vec![99])),
                    Arc::new(StringArray::from(vec!["new"])),
                ],
            )
            .unwrap();
            // This actual manager API rejects any leftover REWRITE journal.
            manager
                .lock()
                .unwrap()
                .prepare_append(&mutable, 0, &incoming)
                .unwrap();
            assert_eq!(
                manager
                    .lock()
                    .unwrap()
                    .segment_valid_doc_ids("seg-live")
                    .unwrap(),
                bitmap
            );
            compact_segment(&context, "users", "seg-live").unwrap();
            assert_eq!(
                manager
                    .lock()
                    .unwrap()
                    .segment_valid_doc_ids("seg-live")
                    .unwrap(),
                [0, 1, 2].into_iter().collect()
            );
            manager
                .lock()
                .unwrap()
                .prepare_append(&mutable, 0, &incoming)
                .unwrap();
        });
        assert_native_restart_query(root.path()).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn restored_reference_survives_rollback_fsync_failure_and_fences_publication() {
        let root = TempDir::new().unwrap();
        let catalog = migrate_compaction_fixture(root.path()).await;
        tokio::task::block_in_place(|| {
            let bitmaps = crate::bitmap_registry::new_bitmap_registry();
            crate::bitmap_registry::register_bitmap(
                &bitmaps,
                "users",
                "seg-live",
                [0, 2, 4].into_iter().collect(),
            )
            .unwrap();
            let pk = crate::upsert::new_pk_index_registry();
            let providers = crate::ingestion::mutable_table_provider::new_table_provider_registry();
            let cache = ParquetMetadataCache::new(0);
            let deferred = test_deferred_queue();
            let context = CompactionContext {
                catalog: &catalog,
                data_dir: root.path(),
                bitmap_registry: &bitmaps,
                pk_index_registry: &pk,
                provider_registry: &providers,
                parquet_metadata_cache: &cache,
                decoded_column_cache: None,
                object_store_config: None,
                shared_validity_store: None,
                deferred_deletes: &deferred,
                orphan_grace: ORPHAN_DIR_MIN_AGE,
            };
            FAIL_COMPACTION_ROLLBACK_FSYNC.with(|fail| fail.set(true));
            let error = compact_segment(&context, "users", "seg-live").unwrap_err();
            assert!(format!("{error:#}").contains("rollback directory fsync"));
            std::fs::remove_dir(root.path().join("catalog.json.tmp")).unwrap();
            let blocked = catalog.read().unwrap();
            assert!(blocked.checkpoint_durability_pending().unwrap());
            assert!(blocked.get_table("users").is_none());
            assert!(blocked.save().is_err());
            assert!(
                blocked
                    .preflight_local_seal("users", "other", 0, 99)
                    .is_err()
            );
            drop(blocked);
            assert!(
                checkpoint_original_compaction_authority(&context, "users", "seg-live").is_err()
            );
            // Fresh startup resolves directories and exact authority, clearing
            // the runtime fence only by reconstructing a verified storage view.
            let restarted = Catalog::load(root.path()).unwrap();
            let table = restarted.get_table("users").unwrap();
            assert_eq!(table.segment("seg-live").unwrap().row_count, 5);
            assert_eq!(
                table.committed_validity()["seg-live"].data_identity,
                crate::local_validity::data_identity(
                    root.path(),
                    "users",
                    table.segment("seg-live").unwrap()
                )
                .unwrap()
            );
            restarted.save().unwrap();
        });
        assert_native_restart_query(root.path()).await;
    }

    struct M2CompactionFixture {
        root: TempDir,
        catalog: Arc<RwLock<Catalog>>,
        bitmaps: BitmapRegistry,
        pk: PkIndexRegistry,
        providers: TableProviderRegistry,
        cache: ParquetMetadataCache,
        deferred: DeferredDeleteQueue,
        shared: (Arc<ObjectStorageConfig>, Arc<str>),
    }

    impl M2CompactionFixture {
        async fn new() -> Self {
            let root = TempDir::new().unwrap();
            let catalog = setup_compaction_fixture(root.path(), &[0, 2, 4], 2);
            let shared = (
                Arc::new(ObjectStorageConfig {
                    endpoint: crate::object_storage::IN_MEMORY_ENDPOINT.to_owned(),
                    bucket: format!("m2-compact-{}", uuid::Uuid::new_v4()),
                    access_key_id: String::new(),
                    secret_access_key: String::new(),
                    region: "us-east-1".to_owned(),
                    allow_http: true,
                }),
                Arc::<str>::from("validity-only"),
            );
            let metadata = catalog
                .read()
                .unwrap()
                .get_table("users")
                .unwrap()
                .segment("seg-live")
                .unwrap()
                .clone();
            let bitmap: RoaringBitmap = [0, 2, 4].into_iter().collect();
            let mut migration = crate::local_validity::StartupValidity::new(1, &None).unwrap();
            migration
                .stage(
                    root.path(),
                    "users",
                    &metadata,
                    &bitmap,
                    Some(&shared),
                    &None,
                )
                .await
                .unwrap();
            catalog
                .write()
                .unwrap()
                .publish_native_validity_migration("users", migration)
                .unwrap();
            {
                let mut catalog = catalog.write().unwrap();
                let references = catalog
                    .get_table("users")
                    .unwrap()
                    .committed_validity()
                    .clone();
                catalog
                    .persist_sealed_segment_with_validity("users", metadata, references, 0, 17)
                    .unwrap();
                catalog.save().unwrap();
            }
            let bitmaps = crate::bitmap_registry::new_bitmap_registry();
            crate::bitmap_registry::register_bitmap(&bitmaps, "users", "seg-live", bitmap.clone())
                .unwrap();
            let mut manager =
                crate::upsert::manager::PartitionUpsertManager::new(vec!["id".to_owned()]).unwrap();
            let (_, batches) =
                read_parquet_batches(&root.path().join("tables/users/seg-live/data.parquet"))
                    .unwrap();
            manager
                .index_segment_batches("seg-live", &batches, Some(&bitmap))
                .unwrap();
            let pk = crate::upsert::new_pk_index_registry();
            pk.write()
                .unwrap()
                .insert("users".to_owned(), Arc::new(Mutex::new(manager)));
            Self {
                root,
                catalog,
                bitmaps,
                pk,
                providers: crate::ingestion::mutable_table_provider::new_table_provider_registry(),
                cache: ParquetMetadataCache::new(0),
                deferred: test_deferred_queue(),
                shared,
            }
        }
        fn context(&self) -> CompactionContext<'_> {
            CompactionContext {
                catalog: &self.catalog,
                data_dir: self.root.path(),
                bitmap_registry: &self.bitmaps,
                pk_index_registry: &self.pk,
                provider_registry: &self.providers,
                parquet_metadata_cache: &self.cache,
                decoded_column_cache: None,
                object_store_config: None,
                shared_validity_store: Some(&self.shared),
                deferred_deletes: &self.deferred,
                orphan_grace: ORPHAN_DIR_MIN_AGE,
            }
        }
    }

    async fn native_live_query_ids(
        catalog: Arc<RwLock<Catalog>>,
        registry: BitmapRegistry,
    ) -> Vec<i64> {
        let schema = test_schema();
        let cache = Arc::new(ParquetMetadataCache::new(0));
        let immutable = Arc::new(crate::table_provider::SegmentTable::new(
            Arc::clone(&schema),
            vec![],
            Arc::clone(&cache),
        ));
        let provider = crate::ingestion::mutable_table_provider::MutableTableProvider::new(
            schema,
            immutable,
            Arc::new(RwLock::new(vec![])),
            cache,
        )
        .with_bitmap_registry(registry);
        provider
            .refresh_immutable_from_catalog(&catalog, "users")
            .unwrap();
        let context =
            datafusion::prelude::SessionContext::new_with_config(crate::default_session_config());
        context.register_table("users", Arc::new(provider)).unwrap();
        let batches = context
            .sql("SELECT id FROM users ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn m2_validity_upload_pause_allows_actual_query_before_publication() {
        let fixture = Arc::new(M2CompactionFixture::new().await);
        let pause = crate::shared_validity::pause_next_local_stage(&fixture.shared.0);
        let worker = Arc::clone(&fixture);
        let publication = tokio::task::spawn_blocking(move || {
            compact_segment(&worker.context(), "users", "seg-live")
        });
        tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
            .await
            .unwrap();
        let catalog_available = fixture.catalog.try_read().is_ok();
        let bitmap_available = fixture.bitmaps.try_read().is_ok();
        // Keep the supervising task separate: a regression blocking a query
        // worker on a std lock must still release the paused writer after timeout.
        let mut query = tokio::spawn(native_live_query_ids(
            Arc::clone(&fixture.catalog),
            Arc::clone(&fixture.bitmaps),
        ));
        let progress = tokio::time::timeout(Duration::from_secs(10), &mut query).await;
        let before_release = progress.is_ok();
        pause.release.notify_one();
        publication.await.unwrap().unwrap();
        let ids = match progress {
            Ok(result) => result.unwrap(),
            Err(_) => query.await.unwrap(),
        };
        assert!(
            catalog_available && bitmap_available,
            "upload must not hold metadata/bitmap locks"
        );
        assert!(
            before_release,
            "real query must finish while required shared upload is paused"
        );
        assert_eq!(ids, [1, 3, 5]);
        let reopened = Catalog::load(fixture.root.path()).unwrap();
        let table = reopened.get_table("users").unwrap();
        let reference = &table.committed_validity()["seg-live"];
        assert_eq!(
            reference.shared.as_ref().unwrap().data_identity,
            reference.data_identity
        );
        assert_eq!(table.segment("seg-live").unwrap().row_count, 3);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn configured_compaction_replacement_keeps_admitted_snapshot_policy() {
        use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerMemoryKind};
        let mut fixture = M2CompactionFixture::new().await;
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(32 << 20, 0, 4 << 20).unwrap());
        let registry = crate::bitmap_registry::new_bitmap_registry();
        crate::bitmap_registry::configure_memory(&registry, Arc::clone(&pool)).unwrap();
        crate::bitmap_registry::register_durable_bitmap(
            &registry,
            "users",
            "seg-live",
            [0, 2, 4].into_iter().collect(),
        )
        .unwrap();
        fixture.bitmaps = registry;
        let old =
            crate::bitmap_registry::get_bitmap(&fixture.bitmaps, "users", "seg-live").unwrap();
        tokio::task::block_in_place(|| {
            compact_segment(&fixture.context(), "users", "seg-live").unwrap();
        });
        let replacement =
            crate::bitmap_registry::get_bitmap(&fixture.bitmaps, "users", "seg-live").unwrap();
        assert!(!Arc::ptr_eq(&old, &replacement));
        assert_eq!(replacement.read().unwrap().len(), 3);
        let held = pool
            .try_reserve(WorkerMemoryKind::QueryScratch, pool.available_bytes())
            .unwrap();
        let before = pool.snapshot().total_bytes;
        assert!(
            replacement.snapshot().is_err(),
            "compacted query mask must retain worker policy"
        );
        assert_eq!(pool.snapshot().total_bytes, before);
        drop(held);
        assert_eq!(replacement.snapshot().unwrap().len(), 3);
        assert_eq!(
            native_live_query_ids(Arc::clone(&fixture.catalog), Arc::clone(&fixture.bitmaps)).await,
            [1, 3, 5]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn required_m2_compaction_stage_failure_preserves_disk_manager_and_offsets() {
        let fixture = M2CompactionFixture::new().await;
        let previous = fixture
            .catalog
            .read()
            .unwrap()
            .get_table("users")
            .unwrap()
            .committed_validity()["seg-live"]
            .clone();
        let offsets = fixture
            .catalog
            .read()
            .unwrap()
            .get_table("users")
            .unwrap()
            .committed_offsets()
            .clone();
        assert_eq!(offsets.get(&0), Some(&17));
        crate::shared_validity::fail_local_stage_after(&fixture.shared.0, 0);
        tokio::task::block_in_place(|| {
            assert!(compact_segment(&fixture.context(), "users", "seg-live").is_err());
            assert!(
                !fixture
                    .root
                    .path()
                    .join("tables/users/seg-live.old")
                    .exists()
            );
            let catalog = fixture.catalog.read().unwrap();
            let table = catalog.get_table("users").unwrap();
            assert_eq!(table.committed_offsets(), &offsets);
            assert_eq!(table.committed_validity()["seg-live"], previous);
            assert_eq!(table.segment("seg-live").unwrap().row_count, 5);
            drop(catalog);
            let manager = fixture.pk.read().unwrap().get("users").unwrap().clone();
            let mutable = Arc::new(crate::ingestion::mutable_segment::MutableSegment::new(
                test_schema(),
                0,
                0,
            ));
            let batch = RecordBatch::try_new(
                test_schema(),
                vec![
                    Arc::new(Int64Array::from(vec![99])),
                    Arc::new(StringArray::from(vec!["new"])),
                ],
            )
            .unwrap();
            manager
                .lock()
                .unwrap()
                .prepare_append(&mutable, 0, &batch)
                .unwrap();
            assert_eq!(
                manager
                    .lock()
                    .unwrap()
                    .segment_valid_doc_ids("seg-live")
                    .unwrap(),
                [0, 2, 4].into_iter().collect()
            );
        });
        assert_eq!(
            native_live_query_ids(Arc::clone(&fixture.catalog), Arc::clone(&fixture.bitmaps)).await,
            [1, 3, 5]
        );
        let recovered = Catalog::load(fixture.root.path()).unwrap();
        assert_eq!(
            recovered.get_table("users").unwrap().committed_validity()["seg-live"],
            previous
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn remote_crash_recovery_uses_persisted_object_publication() {
        tokio::task::block_in_place(|| {
            for committed in [false, true] {
                let fixture = RemoteRewriteFixture::new();
                let prepared = fixture.prepare();
                if committed {
                    assert!(
                        swap_segment_and_live_state(
                            &fixture.catalog,
                            "users",
                            "remote",
                            &fixture.bitmaps,
                            &prepared.staged(),
                            prepare_compaction_publication(
                                &fixture.context(),
                                "users",
                                "remote",
                                &prepared.staged()
                            )
                            .unwrap(),
                        )
                        .expect("atomic publication")
                        .0
                    );
                } else {
                    crate::file_lifetime::with_local_mutation(|| {
                        promote_staged_directory(&prepared.staged())
                    })
                    .expect("crash after directory promotion before catalog commit");
                }
                assert!(prepared.backup.exists());
                recover_incomplete_compactions(fixture.root.path());
                assert!(!prepared.backup.exists());
                let recovered = ParquetSegment::load_bitmap(&prepared.segment)
                    .expect("recovered visibility")
                    .expect("bitmap");
                let expected = if committed { [0, 1] } else { [1, 3] };
                assert_eq!(
                    recovered,
                    expected.into_iter().collect(),
                    "recovered sidecars match persisted object generation"
                );
                let disk_catalog = Catalog::load(fixture.root.path()).expect("durable catalog");
                let segment = &disk_catalog.get_table("users").expect("table").segments()[0];
                assert_eq!(segment.row_count, if committed { 2 } else { 4 });
                let expected_url = if committed {
                    &prepared.remote.location
                } else {
                    &prepared.remote.original_location
                };
                assert_eq!(segment.parquet_location.as_ref(), Some(expected_url));
            }
        });
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn failed_remote_upload_preserves_original_catalog_bitmap_and_sidecars() {
        tokio::task::block_in_place(|| {
            let fixture = RemoteRewriteFixture::new();
            let original = fixture.metadata();
            let bitmap = std::fs::read(fixture.directory().join("valid_docs.bitmap"))
                .expect("original sidecar");
            let original_handle =
                crate::bitmap_registry::get_bitmap(&fixture.bitmaps, "users", "remote")
                    .expect("original handle");
            let failure = upload_staged_segment_to_s3(
                &fixture.context(),
                "users",
                "remote",
                original.parquet_location.as_deref().expect("original URL"),
                &fixture.root.path().join("missing-stage"),
            );
            assert!(failure.is_err(), "failed staged upload cannot publish");
            let current = fixture.metadata();
            assert_eq!(current.parquet_location, original.parquet_location);
            assert_eq!(current.row_count, original.row_count);
            assert_eq!(
                std::fs::read(fixture.directory().join("valid_docs.bitmap"))
                    .expect("sidecar after failure"),
                bitmap
            );
            let current_handle =
                crate::bitmap_registry::get_bitmap(&fixture.bitmaps, "users", "remote")
                    .expect("current handle");
            assert!(Arc::ptr_eq(&original_handle, &current_handle));
            assert!(fixture.deferred.lock().expect("queue").is_empty());
        });
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn catalog_publication_failure_rolls_back_remote_sidecars_and_retires_aborted_upload() {
        tokio::task::block_in_place(|| {
            let fixture = RemoteRewriteFixture::new();
            let original = fixture.metadata();
            let original_bitmap =
                crate::bitmap_registry::get_bitmap(&fixture.bitmaps, "users", "remote")
                    .expect("original bitmap");
            std::fs::create_dir(fixture.root.path().join("catalog.json.tmp"))
                .expect("make catalog write fail");
            assert!(compact_segment(&fixture.context(), "users", "remote").is_err());
            let current = fixture.metadata();
            assert_eq!(current.parquet_location, original.parquet_location);
            assert_eq!(current.row_count, original.row_count);
            assert_eq!(
                ParquetSegment::load_bitmap(&fixture.directory())
                    .expect("restored sidecar")
                    .expect("bitmap"),
                [1, 3].into_iter().collect()
            );
            let current_bitmap =
                crate::bitmap_registry::get_bitmap(&fixture.bitmaps, "users", "remote")
                    .expect("unchanged registry");
            assert!(Arc::ptr_eq(&original_bitmap, &current_bitmap));
            assert!(!fixture.directory().with_extension("old").exists());
            let queue = fixture.deferred.lock().expect("aborted-object queue");
            assert_eq!(queue.len(), 1);
            assert_ne!(queue[0].s3_url, original.parquet_location.expect("old URL"));
        });
    }

    // -- compact_segment tests --

    #[test]
    fn compact_segment_rewrites_with_only_live_rows() {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("load catalog");
        catalog
            .create_table_with_config("users", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        // Write a segment with 5 rows where rows 1 and 3 are invalid.
        let ids = [1, 2, 3, 4, 5];
        let names = ["Alice", "Bob", "Charlie", "Dave", "Eve"];
        let valid_rows = [0, 2, 4]; // rows 0 (Alice), 2 (Charlie), 4 (Eve) are valid
        write_test_segment(data_dir, "users", "seg-compact", &ids, &names, &valid_rows);

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        let seg_dir = data_dir.join("tables").join("users").join("seg-compact");
        let size_bytes = std::fs::metadata(seg_dir.join("data.parquet"))
            .expect("parquet meta")
            .len();

        catalog
            .add_segment(
                "users",
                SegmentMetadata {
                    id: "seg-compact".to_owned(),
                    row_count: 5,
                    size_bytes,
                    created_at: old,
                    index_config_hash: None,
                    index_size_bytes: None,
                    indexed_at: None,
                    invalid_row_count: Some(2),
                    inverted_index_hash: None,
                    bloom_filter_hash: None,
                    range_index_hash: None,
                    parquet_location: None,
                },
            )
            .expect("add segment");
        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));

        // Run compaction.
        let dq = test_deferred_queue();
        let ctx = CompactionContext {
            catalog: &catalog_arc,
            data_dir,
            bitmap_registry: &crate::bitmap_registry::new_bitmap_registry(),
            pk_index_registry: &crate::upsert::new_pk_index_registry(),
            provider_registry:
                &crate::ingestion::mutable_table_provider::new_table_provider_registry(),
            parquet_metadata_cache: &crate::parquet_metadata_cache::ParquetMetadataCache::new(0),
            decoded_column_cache: None,
            object_store_config: None,
            shared_validity_store: None,
            deferred_deletes: &dq,
            orphan_grace: ORPHAN_DIR_MIN_AGE,
        };
        compact_segment(&ctx, "users", "seg-compact").expect("compact should succeed");

        // Verify catalog was updated.
        let cat = catalog_arc.read().expect("read lock");
        let table = cat.get_table("users").expect("table exists");
        let seg = table
            .segments()
            .iter()
            .find(|s| s.id == "seg-compact")
            .expect("segment should still exist");

        assert_eq!(seg.row_count, 3, "should have 3 live rows after compaction");
        assert_eq!(
            seg.invalid_row_count,
            Some(0),
            "invalid row count should be 0 after compaction"
        );

        drop(cat);

        // Verify the Parquet file was rewritten.
        let parquet_path = seg_dir.join("data.parquet");
        let file = std::fs::File::open(&parquet_path).expect("open compacted parquet");
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .expect("reader builder")
            .build()
            .expect("reader");

        let batches: Vec<_> = reader.map(|r| r.expect("read batch")).collect();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 3, "compacted Parquet should have 3 rows");

        // Verify the bitmap was rewritten (all bits set for 3 rows).
        let bitmap = ParquetSegment::load_bitmap(&seg_dir)
            .expect("load bitmap")
            .expect("bitmap should exist");
        assert_eq!(bitmap.len(), 3, "new bitmap should have 3 valid rows");
        for i in 0..3 {
            assert!(
                bitmap.contains(i),
                "row {i} should be valid in compacted bitmap"
            );
        }

        // Verify no staging or backup directories remain.
        let staging_dir = seg_dir.with_file_name("seg-compact.compacting");
        let backup_dir = seg_dir.with_file_name("seg-compact.old");
        assert!(
            !staging_dir.exists(),
            "staging directory should not exist after compaction"
        );
        assert!(
            !backup_dir.exists(),
            "backup directory should not exist after compaction"
        );
    }

    #[tokio::test]
    async fn compact_segment_deletes_when_no_live_rows() {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("load catalog");
        catalog
            .create_table_with_config("users", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        // Write a segment where all rows are invalid (empty valid set).
        let ids = [1, 2, 3];
        let names = ["Alice", "Bob", "Charlie"];
        let valid_rows: &[u32] = &[]; // no valid rows
        write_test_segment(data_dir, "users", "seg-dead", &ids, &names, valid_rows);

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        let seg_dir = data_dir.join("tables").join("users").join("seg-dead");
        let size_bytes = std::fs::metadata(seg_dir.join("data.parquet"))
            .expect("parquet meta")
            .len();

        catalog
            .add_segment(
                "users",
                SegmentMetadata {
                    id: "seg-dead".to_owned(),
                    row_count: 3,
                    size_bytes,
                    created_at: old,
                    index_config_hash: None,
                    index_size_bytes: None,
                    indexed_at: None,
                    invalid_row_count: Some(3),
                    inverted_index_hash: None,
                    bloom_filter_hash: None,
                    range_index_hash: None,
                    parquet_location: None,
                },
            )
            .expect("add segment");
        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));

        // Warm the retired file's real physical id column. Correct catalog
        // removal alone would not prove that the storage cache was invalidated.
        let decoded_cache = DecodedColumnCache::new(1 << 20);
        warm_decoded_columns(&decoded_cache, &seg_dir.join("data.parquet")).await;
        assert!(decoded_cache.stats().bytes > 0);
        assert_eq!(decoded_cache.stats().entries, 1);

        // Run compaction — should delete the segment and retained columns.
        let dq = test_deferred_queue();
        let ctx = CompactionContext {
            catalog: &catalog_arc,
            data_dir,
            bitmap_registry: &crate::bitmap_registry::new_bitmap_registry(),
            pk_index_registry: &crate::upsert::new_pk_index_registry(),
            provider_registry:
                &crate::ingestion::mutable_table_provider::new_table_provider_registry(),
            parquet_metadata_cache: &crate::parquet_metadata_cache::ParquetMetadataCache::new(0),
            decoded_column_cache: Some(&decoded_cache),
            object_store_config: None,
            shared_validity_store: None,
            deferred_deletes: &dq,
            orphan_grace: ORPHAN_DIR_MIN_AGE,
        };
        compact_segment(&ctx, "users", "seg-dead").expect("compact should succeed");
        assert_eq!(
            decoded_cache.stats().bytes,
            0,
            "retirement must release cached buffers"
        );
        assert_eq!(decoded_cache.stats().entries, 0);

        // Segment should be removed from catalog.
        {
            let cat = catalog_arc.read().expect("read lock");
            let table = cat.get_table("users").expect("table exists");
            assert!(
                table.segments().is_empty(),
                "segment should be removed when all rows are dead"
            );
        }

        // The directory survives until the orphan sweep (grace period for
        // in-flight queries).
        assert!(
            seg_dir.exists(),
            "segment directory should survive until the orphan sweep"
        );
        // An already-planned query can start its fill during the grace window.
        warm_decoded_columns(&decoded_cache, &seg_dir.join("data.parquet")).await;
        assert_eq!(decoded_cache.stats().entries, 1);
        remove_orphan_segment_dirs(
            &catalog_arc,
            data_dir,
            Duration::ZERO,
            &crate::parquet_metadata_cache::ParquetMetadataCache::new(0),
            Some(&decoded_cache),
        )
        .expect("orphan sweep should succeed");
        assert_eq!(decoded_cache.stats().entries, 0);
        assert_eq!(decoded_cache.stats().bytes, 0);
        assert!(
            !seg_dir.exists(),
            "segment directory should be swept once unreferenced"
        );
    }

    #[test]
    fn delete_dead_segment_removes_from_catalog_and_disk() {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        catalog
            .add_segment(
                "events",
                segment_with_invalids("dead-seg", old, 100, Some(100)),
            )
            .expect("add segment");
        catalog.save().expect("save");

        // Create the segment directory.
        let seg_dir = data_dir.join("tables").join("events").join("dead-seg");
        std::fs::create_dir_all(&seg_dir).expect("create dir");
        std::fs::write(seg_dir.join("data.parquet"), b"fake").expect("write fake parquet");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let registry = crate::bitmap_registry::new_bitmap_registry();
        let providers = crate::ingestion::mutable_table_provider::new_table_provider_registry();
        let cache = crate::parquet_metadata_cache::ParquetMetadataCache::new(0);
        let pk = crate::upsert::new_pk_index_registry();
        let dq = test_deferred_queue();
        let ctx = CompactionContext {
            catalog: &catalog_arc,
            data_dir,
            bitmap_registry: &registry,
            pk_index_registry: &pk,
            provider_registry: &providers,
            parquet_metadata_cache: &cache,
            decoded_column_cache: None,
            object_store_config: None,
            shared_validity_store: None,
            deferred_deletes: &dq,
            orphan_grace: ORPHAN_DIR_MIN_AGE,
        };

        delete_dead_segment(&ctx, "events", "dead-seg", None).expect("delete should succeed");

        // Verify removal from catalog.
        let cat = catalog_arc.read().expect("read lock");
        assert!(
            cat.get_table("events")
                .expect("table exists")
                .segments()
                .is_empty(),
            "segment should be removed from catalog"
        );
        drop(cat);

        // The directory survives the logical delete (grace period for
        // in-flight queries) and is removed by the orphan sweep.
        assert!(
            seg_dir.exists(),
            "segment directory should survive until the orphan sweep"
        );
        remove_orphan_segment_dirs(
            &catalog_arc,
            data_dir,
            Duration::ZERO,
            &crate::parquet_metadata_cache::ParquetMetadataCache::new(0),
            None,
        )
        .expect("orphan sweep should succeed");
        assert!(
            !seg_dir.exists(),
            "segment directory should be deleted by the orphan sweep"
        );
    }

    #[test]
    fn delete_dead_segment_handles_missing_directory() {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        catalog
            .add_segment(
                "events",
                segment_with_invalids("ghost-seg", old, 100, Some(100)),
            )
            .expect("add segment");
        catalog.save().expect("save");

        // Do NOT create the directory — should not error.
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let registry = crate::bitmap_registry::new_bitmap_registry();
        let providers = crate::ingestion::mutable_table_provider::new_table_provider_registry();
        let cache = crate::parquet_metadata_cache::ParquetMetadataCache::new(0);
        let pk = crate::upsert::new_pk_index_registry();
        let dq = test_deferred_queue();
        let ctx = CompactionContext {
            catalog: &catalog_arc,
            data_dir,
            bitmap_registry: &registry,
            pk_index_registry: &pk,
            provider_registry: &providers,
            parquet_metadata_cache: &cache,
            decoded_column_cache: None,
            object_store_config: None,
            shared_validity_store: None,
            deferred_deletes: &dq,
            orphan_grace: ORPHAN_DIR_MIN_AGE,
        };

        delete_dead_segment(&ctx, "events", "ghost-seg", None)
            .expect("delete should succeed even if dir is missing");

        let cat = catalog_arc.read().expect("read lock");
        assert!(
            cat.get_table("events")
                .expect("table exists")
                .segments()
                .is_empty(),
            "segment should be removed from catalog even if dir is missing"
        );
    }

    // -- scan_and_compact integration test --

    #[test]
    fn scan_and_compact_processes_eligible_segments() {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("load catalog");
        catalog
            .create_table_with_config("users", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        // Create a segment with 50% invalid rows.
        let ids = [1, 2, 3, 4];
        let names = ["Alice", "Bob", "Charlie", "Dave"];
        let valid_rows = [0, 2]; // Alice and Charlie are valid
        write_test_segment(data_dir, "users", "seg-scan", &ids, &names, &valid_rows);

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        let seg_dir = data_dir.join("tables").join("users").join("seg-scan");
        let size_bytes = std::fs::metadata(seg_dir.join("data.parquet"))
            .expect("parquet meta")
            .len();

        catalog
            .add_segment(
                "users",
                SegmentMetadata {
                    id: "seg-scan".to_owned(),
                    row_count: 4,
                    size_bytes,
                    created_at: old,
                    index_config_hash: None,
                    index_size_bytes: None,
                    indexed_at: None,
                    invalid_row_count: Some(2),
                    inverted_index_hash: None,
                    bloom_filter_hash: None,
                    range_index_hash: None,
                    parquet_location: None,
                },
            )
            .expect("add segment");
        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));

        // Use a policy with low thresholds to trigger compaction.
        let (to_compact, to_delete) = collect_compaction_candidates(
            &catalog_arc,
            &crate::bitmap_registry::new_bitmap_registry(),
            &CompactionPolicy {
                min_segment_age: Duration::from_secs(0),
                min_invalid_rows: 1,
                min_invalid_ratio: 0.10,
                scan_interval: Duration::from_secs(60),
            },
        )
        .expect("collect candidates");

        assert_eq!(to_compact.len(), 1, "should find 1 compaction candidate");
        assert!(to_delete.is_empty(), "should find no deletion candidates");
        assert_eq!(to_compact[0].1, "seg-scan");
    }

    // -- crash-safety recovery tests --

    #[test]
    fn recover_removes_incomplete_staging() {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        // Set up: create a table directory with a normal segment and a stale
        // staging directory (simulates a crash during write_compacted_files).
        let table_dir = data_dir.join("tables").join("events");
        let seg_dir = table_dir.join("seg-1");
        let staging_dir = table_dir.join("seg-1.compacting");
        std::fs::create_dir_all(&seg_dir).expect("create segment dir");
        std::fs::write(seg_dir.join("data.parquet"), b"original").expect("write parquet");
        std::fs::create_dir_all(&staging_dir).expect("create staging dir");
        std::fs::write(staging_dir.join("data.parquet"), b"partial").expect("write staging");

        recover_incomplete_compactions(data_dir);

        // Staging should be removed, segment should be untouched.
        assert!(!staging_dir.exists(), "staging dir should be removed");
        assert!(seg_dir.exists(), "segment dir should be untouched");
        let content = std::fs::read(seg_dir.join("data.parquet")).expect("read parquet");
        assert_eq!(content, b"original", "segment data should be unchanged");
    }

    #[test]
    fn recover_rolls_back_after_backup() {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        // Set up: seg-2.old and seg-2.compacting exist, but seg-2 does not.
        // This simulates a crash after rename(seg → seg.old) but before
        // rename(staging → seg).
        let table_dir = data_dir.join("tables").join("events");
        let seg_dir = table_dir.join("seg-2");
        let old_dir = table_dir.join("seg-2.old");
        let staging_dir = table_dir.join("seg-2.compacting");
        std::fs::create_dir_all(&old_dir).expect("create old dir");
        std::fs::write(old_dir.join("data.parquet"), b"backup-data").expect("write old data");
        std::fs::create_dir_all(&staging_dir).expect("create staging dir");
        std::fs::write(staging_dir.join("data.parquet"), b"new-data").expect("write staging");

        recover_incomplete_compactions(data_dir);

        // seg-2 should be restored from old, staging and old should be gone.
        assert!(seg_dir.exists(), "segment should be restored from backup");
        assert!(!old_dir.exists(), "old dir should be gone after restore");
        assert!(!staging_dir.exists(), "staging dir should be removed");
        let content = std::fs::read(seg_dir.join("data.parquet")).expect("read parquet");
        assert_eq!(
            content, b"backup-data",
            "restored data should be the backup"
        );
    }

    #[test]
    fn recover_cleans_up_old_after_promotion() {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        // Set up: seg-3 (new data) and seg-3.old both exist.
        // This simulates a crash after the staging was promoted but before
        // the old backup was deleted.
        let table_dir = data_dir.join("tables").join("events");
        let seg_dir = table_dir.join("seg-3");
        let old_dir = table_dir.join("seg-3.old");
        std::fs::create_dir_all(&seg_dir).expect("create segment dir");
        std::fs::write(seg_dir.join("data.parquet"), b"new-data").expect("write new data");
        std::fs::create_dir_all(&old_dir).expect("create old dir");
        std::fs::write(old_dir.join("data.parquet"), b"old-data").expect("write old data");

        recover_incomplete_compactions(data_dir);

        // Old should be deleted, segment should be untouched.
        assert!(!old_dir.exists(), "old dir should be removed");
        assert!(seg_dir.exists(), "segment dir should be untouched");
        let content = std::fs::read(seg_dir.join("data.parquet")).expect("read parquet");
        assert_eq!(content, b"new-data", "segment data should be the new data");
    }

    #[test]
    fn recover_restores_from_orphaned_old() {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        // Case 4: seg-4.old exists, but seg-4 and seg-4.compacting do not.
        // Simulates crash after backup rename where both staging and promoted
        // segment were somehow lost (e.g., rename failed and staging was
        // partially cleaned up).
        let table_dir = data_dir.join("tables").join("events");
        let old_dir = table_dir.join("seg-4.old");
        let seg_dir = table_dir.join("seg-4");
        std::fs::create_dir_all(&old_dir).expect("create old dir");
        std::fs::write(old_dir.join("data.parquet"), b"old-data").expect("write old data");

        recover_incomplete_compactions(data_dir);

        // Old should be renamed back to segment.
        assert!(!old_dir.exists(), "old dir should be gone after recovery");
        assert!(seg_dir.exists(), "segment dir should be restored from old");
        let content = std::fs::read(seg_dir.join("data.parquet")).expect("read parquet");
        assert_eq!(content, b"old-data", "restored data should match old data");
    }

    #[test]
    fn recover_removes_orphaned_staging() {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        // Case 5: seg-5.compacting exists, but seg-5 and seg-5.old do not.
        // Simulates crash during staging write before backup was attempted.
        let table_dir = data_dir.join("tables").join("events");
        let staging_dir = table_dir.join("seg-5.compacting");
        let seg_dir = table_dir.join("seg-5");
        std::fs::create_dir_all(&staging_dir).expect("create staging dir");
        std::fs::write(staging_dir.join("data.parquet"), b"partial").expect("write partial data");

        recover_incomplete_compactions(data_dir);

        // Staging should be deleted, segment should not exist.
        assert!(
            !staging_dir.exists(),
            "orphaned staging dir should be deleted"
        );
        assert!(!seg_dir.exists(), "segment dir should not magically appear");
    }

    #[test]
    fn compact_segment_clears_index_fields() {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("load catalog");
        catalog
            .create_table_with_config("users", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        // Write a segment with 4 rows, 2 invalid.
        let ids = [1, 2, 3, 4];
        let names = ["Alice", "Bob", "Charlie", "Dave"];
        let valid_rows = [0, 2]; // Alice and Charlie valid
        write_test_segment(data_dir, "users", "seg-idx", &ids, &names, &valid_rows);

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        let seg_dir = data_dir.join("tables").join("users").join("seg-idx");
        let size_bytes = std::fs::metadata(seg_dir.join("data.parquet"))
            .expect("parquet meta")
            .len();

        // Create segment metadata with index fields set.
        catalog
            .add_segment(
                "users",
                SegmentMetadata {
                    id: "seg-idx".to_owned(),
                    row_count: 4,
                    size_bytes,
                    created_at: old,
                    index_config_hash: Some("abc123".to_owned()),
                    index_size_bytes: Some(8192),
                    indexed_at: Some(old),
                    invalid_row_count: Some(2),
                    inverted_index_hash: None,
                    bloom_filter_hash: None,
                    range_index_hash: None,
                    parquet_location: None,
                },
            )
            .expect("add segment");
        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));

        let dq = test_deferred_queue();
        let ctx = CompactionContext {
            catalog: &catalog_arc,
            data_dir,
            bitmap_registry: &crate::bitmap_registry::new_bitmap_registry(),
            pk_index_registry: &crate::upsert::new_pk_index_registry(),
            provider_registry:
                &crate::ingestion::mutable_table_provider::new_table_provider_registry(),
            parquet_metadata_cache: &crate::parquet_metadata_cache::ParquetMetadataCache::new(0),
            decoded_column_cache: None,
            object_store_config: None,
            shared_validity_store: None,
            deferred_deletes: &dq,
            orphan_grace: ORPHAN_DIR_MIN_AGE,
        };
        compact_segment(&ctx, "users", "seg-idx").expect("compact should succeed");

        // Verify index fields were cleared.
        let cat = catalog_arc.read().expect("read lock");
        let table = cat.get_table("users").expect("table exists");
        let seg = table
            .segments()
            .iter()
            .find(|s| s.id == "seg-idx")
            .expect("segment should still exist");

        assert_eq!(
            seg.index_config_hash, None,
            "index_config_hash should be cleared after compaction"
        );
        assert_eq!(
            seg.index_size_bytes, None,
            "index_size_bytes should be cleared after compaction"
        );
        assert_eq!(
            seg.indexed_at, None,
            "indexed_at should be cleared after compaction"
        );
    }

    #[test]
    fn delete_dead_segment_catalog_first_dir_deferred() {
        // The catalog must be updated (and persisted) by the logical delete,
        // while the directory survives until the orphan sweep — so no query
        // snapshot built from the catalog can ever reference a missing
        // directory, and in-flight queries can drain before files disappear.
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        catalog
            .add_segment(
                "events",
                segment_with_invalids("deferred-seg", old, 100, Some(100)),
            )
            .expect("add segment");
        catalog.save().expect("save");

        // Create the segment directory with some files.
        let seg_dir = data_dir.join("tables").join("events").join("deferred-seg");
        std::fs::create_dir_all(&seg_dir).expect("create dir");
        std::fs::write(seg_dir.join("data.parquet"), b"test-data").expect("write file");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let registry = crate::bitmap_registry::new_bitmap_registry();
        let providers = crate::ingestion::mutable_table_provider::new_table_provider_registry();
        let cache = crate::parquet_metadata_cache::ParquetMetadataCache::new(0);
        let pk = crate::upsert::new_pk_index_registry();
        let dq = test_deferred_queue();
        let ctx = CompactionContext {
            catalog: &catalog_arc,
            data_dir,
            bitmap_registry: &registry,
            pk_index_registry: &pk,
            provider_registry: &providers,
            parquet_metadata_cache: &cache,
            decoded_column_cache: None,
            object_store_config: None,
            shared_validity_store: None,
            deferred_deletes: &dq,
            orphan_grace: ORPHAN_DIR_MIN_AGE,
        };

        delete_dead_segment(&ctx, "events", "deferred-seg", None).expect("delete should succeed");

        // Catalog updated and persisted; directory still present.
        let cat = catalog_arc.read().expect("read lock");
        assert!(
            cat.get_table("events")
                .expect("table exists")
                .segments()
                .is_empty(),
            "segment should be removed from catalog"
        );
        drop(cat);

        let reloaded = Catalog::load(data_dir).expect("reload catalog");
        assert!(
            reloaded
                .get_table("events")
                .expect("table exists")
                .segments()
                .is_empty(),
            "segment removal should be persisted to disk"
        );

        assert!(
            seg_dir.exists(),
            "directory must survive the logical delete for in-flight queries"
        );
    }

    #[test]
    fn orphan_sweep_respects_age_guard_and_special_dirs() {
        // Young unreferenced dirs (e.g. a concurrent flush that has not yet
        // updated the catalog) and compaction staging/backup dirs must not
        // be swept; referenced dirs must never be swept regardless of age.
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");
        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        catalog
            .add_segment(
                "events",
                segment_with_invalids("referenced-seg", old, 100, Some(0)),
            )
            .expect("add segment");
        catalog.save().expect("save");

        let table_dir = data_dir.join("tables").join("events");
        let referenced = table_dir.join("referenced-seg");
        let orphan = table_dir.join("orphan-seg");
        let staging = table_dir.join("orphan-seg.compacting");
        let backup = table_dir.join("orphan-seg.old");
        for dir in [&referenced, &orphan, &staging, &backup] {
            std::fs::create_dir_all(dir).expect("create dir");
        }

        let catalog_arc = Arc::new(RwLock::new(catalog));

        // With a large min_age nothing is old enough — the orphan survives.
        remove_orphan_segment_dirs(
            &catalog_arc,
            data_dir,
            Duration::from_secs(3600),
            &crate::parquet_metadata_cache::ParquetMetadataCache::new(0),
            None,
        )
        .expect("sweep should succeed");
        assert!(orphan.exists(), "young orphan must survive the age guard");

        // With zero min_age the orphan is swept; referenced and
        // staging/backup dirs are untouched.
        remove_orphan_segment_dirs(
            &catalog_arc,
            data_dir,
            Duration::ZERO,
            &crate::parquet_metadata_cache::ParquetMetadataCache::new(0),
            None,
        )
        .expect("sweep should succeed");
        assert!(!orphan.exists(), "old orphan dir should be swept");
        assert!(referenced.exists(), "referenced dir must never be swept");
        assert!(
            staging.exists(),
            ".compacting dir is owned by crash recovery"
        );
        assert!(backup.exists(), ".old dir is owned by crash recovery");
    }

    // -- FLA-88: coordination with live in-memory state --

    #[test]
    fn delete_dead_segment_cleans_bitmap_registry() {
        // FLA-88 repro: a fully-dead segment is deleted while its validity
        // bitmap is still registered in the in-memory registry. The next
        // flush_dirty_bitmaps must succeed (it previously tried to write
        // into the deleted directory, failed, and halted ingestion).
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        catalog
            .add_segment("events", segment_with_invalids("dead-seg", old, 4, Some(4)))
            .expect("add dead segment");
        // A second, live segment so flush_dirty_bitmaps has real work to do.
        catalog
            .add_segment("events", segment_with_invalids("live-seg", old, 4, Some(1)))
            .expect("add live segment");
        catalog.save().expect("save");

        write_test_segment(
            data_dir,
            "events",
            "dead-seg",
            &[1, 2, 3, 4],
            &["a", "b", "c", "d"],
            &[],
        );
        write_test_segment(
            data_dir,
            "events",
            "live-seg",
            &[5, 6, 7, 8],
            &["e", "f", "g", "h"],
            &[0, 1, 2],
        );

        let registry = crate::bitmap_registry::new_bitmap_registry();
        crate::bitmap_registry::register_bitmap(
            &registry,
            "events",
            "dead-seg",
            RoaringBitmap::new(),
        )
        .expect("register dead bitmap");
        let live_bitmap: RoaringBitmap = [0u32, 1, 2].into_iter().collect();
        crate::bitmap_registry::register_bitmap(&registry, "events", "live-seg", live_bitmap)
            .expect("register live bitmap");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let providers = crate::ingestion::mutable_table_provider::new_table_provider_registry();
        let cache = crate::parquet_metadata_cache::ParquetMetadataCache::new(0);
        let pk = crate::upsert::new_pk_index_registry();
        let dq = test_deferred_queue();
        let ctx = CompactionContext {
            catalog: &catalog_arc,
            data_dir,
            bitmap_registry: &registry,
            pk_index_registry: &pk,
            provider_registry: &providers,
            parquet_metadata_cache: &cache,
            decoded_column_cache: None,
            object_store_config: None,
            shared_validity_store: None,
            deferred_deletes: &dq,
            orphan_grace: ORPHAN_DIR_MIN_AGE,
        };

        delete_dead_segment(&ctx, "events", "dead-seg", None).expect("delete should succeed");

        // The deleted segment's bitmap must be gone from the registry so the
        // next flush does not try to write into the deleted directory.
        assert!(
            crate::bitmap_registry::get_bitmap(&registry, "events", "dead-seg").is_none(),
            "deleted segment's bitmap must be removed from the registry"
        );

        // The next bitmap flush for the table must succeed — this is the call
        // that halted ingestion in the incident.
        crate::bitmap_registry::flush_dirty_bitmaps(&registry, &catalog_arc, data_dir, "events")
            .expect("flush_dirty_bitmaps must succeed after dead segment deletion");
    }

    #[test]
    fn flush_dirty_bitmaps_skips_segment_absent_from_catalog() {
        // FLA-88 hardening: even if a registry bitmap outlives its catalog
        // entry (segment deleted by compaction), flush_dirty_bitmaps must SKIP
        // it rather than try to write into the — possibly already orphan-swept
        // — directory. Writing there previously failed the flush and halted the
        // table's consumer. This guards the catalog-membership check.
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");
        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        catalog
            .add_segment("events", segment_with_invalids("live-seg", old, 4, Some(1)))
            .expect("add live segment");
        catalog.save().expect("save");

        write_test_segment(
            data_dir,
            "events",
            "live-seg",
            &[5, 6, 7, 8],
            &["e", "f", "g", "h"],
            &[0, 1, 2],
        );

        let registry = crate::bitmap_registry::new_bitmap_registry();
        let live_bitmap: RoaringBitmap = [0u32, 1, 2].into_iter().collect();
        crate::bitmap_registry::register_bitmap(&registry, "events", "live-seg", live_bitmap)
            .expect("register live bitmap");
        // Ghost: registered bitmap, NOT in the catalog, NO directory on disk.
        crate::bitmap_registry::register_bitmap(
            &registry,
            "events",
            "ghost-seg",
            RoaringBitmap::new(),
        )
        .expect("register ghost bitmap");

        let catalog_arc = Arc::new(RwLock::new(catalog));

        // Must succeed despite the ghost segment having no directory.
        crate::bitmap_registry::flush_dirty_bitmaps(&registry, &catalog_arc, data_dir, "events")
            .expect("flush must skip the catalog-absent ghost segment, not error");

        assert!(
            !data_dir
                .join("tables")
                .join("events")
                .join("ghost-seg")
                .exists(),
            "flush must not create a directory for a catalog-absent segment"
        );
        assert!(
            data_dir
                .join("tables")
                .join("events")
                .join("live-seg")
                .join("valid_docs.bitmap")
                .exists(),
            "the live segment's bitmap must still be flushed"
        );
    }

    #[tokio::test]
    async fn delete_dead_segment_refreshes_live_provider() {
        // FLA-88 repro: queries on actively-ingesting tables go through a
        // registered MutableTableProvider whose immutable SegmentTable
        // snapshot references segment files directly. Deleting a dead
        // segment must refresh that snapshot, otherwise every data-scanning
        // query on the table fails with "No such file or directory".
        use crate::ingestion::mutable_segment::MutableSegment;
        use crate::ingestion::mutable_table_provider::MutableTableProvider;
        use crate::parquet_segment::ParquetSegment;
        use crate::table_provider::SegmentTable;
        use datafusion::prelude::SessionContext;

        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        catalog
            .add_segment("events", segment_with_invalids("dead-seg", old, 4, Some(4)))
            .expect("add dead segment");
        catalog
            .add_segment("events", segment_with_invalids("live-seg", old, 4, Some(0)))
            .expect("add live segment");
        catalog.save().expect("save");

        let dead_dir = write_test_segment(
            data_dir,
            "events",
            "dead-seg",
            &[1, 2, 3, 4],
            &["a", "b", "c", "d"],
            &[],
        );
        let live_dir = write_test_segment(
            data_dir,
            "events",
            "live-seg",
            &[5, 6, 7, 8],
            &["e", "f", "g", "h"],
            &[0, 1, 2, 3],
        );

        // Build the live provider exactly as ingestion does: an immutable
        // SegmentTable snapshot wrapped in a MutableTableProvider.
        let schema = test_schema();
        let segments = vec![
            Arc::new(ParquetSegment::new(
                dead_dir,
                Arc::clone(&schema),
                None,
                None,
                4,
            )),
            Arc::new(ParquetSegment::new(
                live_dir,
                Arc::clone(&schema),
                None,
                None,
                4,
            )),
        ];
        let immutable: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(SegmentTable::new(
            Arc::clone(&schema),
            segments,
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        ));
        let mutable_segments = Arc::new(RwLock::new(vec![Arc::new(MutableSegment::new(
            Arc::clone(&schema),
            0,
            0,
        ))]));
        let provider = Arc::new(MutableTableProvider::new(
            Arc::clone(&schema),
            immutable,
            mutable_segments,
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        ));

        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.register_table("events", Arc::clone(&provider) as _)
            .expect("register provider");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let registry = crate::bitmap_registry::new_bitmap_registry();
        let providers = crate::ingestion::mutable_table_provider::new_table_provider_registry();
        crate::ingestion::mutable_table_provider::register_table_provider(
            &providers,
            "events",
            Arc::clone(&provider),
        )
        .expect("register provider in registry");

        let cache = crate::parquet_metadata_cache::ParquetMetadataCache::new(0);
        let pk = crate::upsert::new_pk_index_registry();
        let dq = test_deferred_queue();
        let cctx = CompactionContext {
            catalog: &catalog_arc,
            data_dir,
            bitmap_registry: &registry,
            pk_index_registry: &pk,
            provider_registry: &providers,
            parquet_metadata_cache: &cache,
            decoded_column_cache: None,
            object_store_config: None,
            shared_validity_store: None,
            deferred_deletes: &dq,
            orphan_grace: ORPHAN_DIR_MIN_AGE,
        };

        delete_dead_segment(&cctx, "events", "dead-seg", None).expect("delete should succeed");

        // Simulate the post-grace-period state: the orphan sweep physically
        // removes the now-unreferenced directory. If the provider snapshot
        // was not refreshed it would still reference the deleted files and
        // the query below would fail.
        remove_orphan_segment_dirs(
            &catalog_arc,
            data_dir,
            Duration::ZERO,
            &crate::parquet_metadata_cache::ParquetMetadataCache::new(0),
            None,
        )
        .expect("orphan sweep should succeed");
        let dead_dir = data_dir.join("tables").join("events").join("dead-seg");
        assert!(
            !dead_dir.exists(),
            "unreferenced dead segment dir should be swept"
        );

        // A data-scanning query through the live provider must succeed after
        // the deletion (this is what broke the profiles table in the
        // incident). COUNT(*) is excluded on purpose — it is served from
        // metadata and masks the breakage.
        let df = ctx
            .sql("SELECT name FROM events ORDER BY name")
            .await
            .expect("plan query");
        let batches = df
            .collect()
            .await
            .expect("query through live provider must succeed after dead segment deletion");
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 4, "only the live segment's rows should remain");
    }

    // -- FLA-89: partial compaction must coordinate with live upsert state --

    /// Read all `id` column values from a segment's `data.parquet`, in row order.
    fn read_segment_ids(seg_dir: &std::path::Path) -> Vec<i64> {
        let file = std::fs::File::open(seg_dir.join("data.parquet")).expect("open parquet");
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .expect("reader builder")
            .build()
            .expect("reader");
        let mut ids = Vec::new();
        for batch in reader {
            let batch = batch.expect("read batch");
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id column is Int64");
            ids.extend(col.iter().map(|v| v.expect("non-null id")));
        }
        ids
    }

    /// Catalog + on-disk segment fixture for the FLA-89 tests: 5 rows
    /// (ids 1..=5), `disk_valid` rows valid in the on-disk bitmap.
    fn setup_compaction_fixture(
        data_dir: &std::path::Path,
        disk_valid: &[u32],
        invalid_count: usize,
    ) -> Arc<RwLock<Catalog>> {
        let mut catalog = Catalog::load(data_dir).expect("load catalog");
        catalog
            .create_table_with_config("users", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        let ids = [1, 2, 3, 4, 5];
        let names = ["Alice", "Bob", "Charlie", "Dave", "Eve"];
        let seg_dir = write_test_segment(data_dir, "users", "seg-live", &ids, &names, disk_valid);

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        let size_bytes = std::fs::metadata(seg_dir.join("data.parquet"))
            .expect("parquet meta")
            .len();
        catalog
            .add_segment(
                "users",
                SegmentMetadata {
                    id: "seg-live".to_owned(),
                    row_count: 5,
                    size_bytes,
                    created_at: old,
                    index_config_hash: None,
                    index_size_bytes: None,
                    indexed_at: None,
                    invalid_row_count: Some(invalid_count),
                    inverted_index_hash: None,
                    bloom_filter_hash: None,
                    range_index_hash: None,
                    parquet_location: None,
                },
            )
            .expect("add segment");
        catalog.save().expect("save");
        Arc::new(RwLock::new(catalog))
    }

    #[test]
    fn compact_uses_live_registry_bitmap_not_stale_disk_bitmap() {
        // Vector 1: rows invalidated via the in-memory registry since the
        // last bitmap flush must NOT survive compaction. The on-disk bitmap
        // is stale (all rows valid); the authoritative live bitmap in the
        // registry has rows 1 and 3 (ids 2 and 4) upsert-invalidated.
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        // Disk bitmap: ALL rows valid (stale — last flushed before the upserts).
        let catalog_arc = setup_compaction_fixture(data_dir, &[0, 1, 2, 3, 4], 2);

        // Live registry bitmap: rows 1 and 3 invalidated, not yet flushed.
        let registry = crate::bitmap_registry::new_bitmap_registry();
        let live: RoaringBitmap = [0u32, 2, 4].into_iter().collect();
        crate::bitmap_registry::register_bitmap(&registry, "users", "seg-live", live)
            .expect("register live bitmap");

        let dq = test_deferred_queue();
        let ctx = CompactionContext {
            catalog: &catalog_arc,
            data_dir,
            bitmap_registry: &registry,
            pk_index_registry: &crate::upsert::new_pk_index_registry(),
            provider_registry:
                &crate::ingestion::mutable_table_provider::new_table_provider_registry(),
            parquet_metadata_cache: &crate::parquet_metadata_cache::ParquetMetadataCache::new(0),
            decoded_column_cache: None,
            object_store_config: None,
            shared_validity_store: None,
            deferred_deletes: &dq,
            orphan_grace: ORPHAN_DIR_MIN_AGE,
        };
        compact_segment(&ctx, "users", "seg-live").expect("compact should succeed");

        let seg_dir = data_dir.join("tables").join("users").join("seg-live");
        let ids = read_segment_ids(&seg_dir);
        assert_eq!(
            ids,
            vec![1, 3, 5],
            "compaction must drop rows invalidated in the live registry bitmap \
             (ids 2 and 4 were upsert-superseded after the last bitmap flush)"
        );
    }

    #[test]
    fn flush_after_compaction_does_not_clobber_rewritten_bitmap() {
        // Vector 2: after compaction renumbers doc_ids, the registry must
        // hold a fresh all-valid bitmap in the NEW doc_id space so the next
        // flush_dirty_bitmaps does not write the old-space bitmap over the
        // rewritten segment.
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        // Disk and registry agree: rows 0, 2, 4 valid (vector 2 isolated).
        let catalog_arc = setup_compaction_fixture(data_dir, &[0, 2, 4], 2);

        let registry = crate::bitmap_registry::new_bitmap_registry();
        let live: RoaringBitmap = [0u32, 2, 4].into_iter().collect();
        crate::bitmap_registry::register_bitmap(&registry, "users", "seg-live", live)
            .expect("register live bitmap");

        let dq = test_deferred_queue();
        let ctx = CompactionContext {
            catalog: &catalog_arc,
            data_dir,
            bitmap_registry: &registry,
            pk_index_registry: &crate::upsert::new_pk_index_registry(),
            provider_registry:
                &crate::ingestion::mutable_table_provider::new_table_provider_registry(),
            parquet_metadata_cache: &crate::parquet_metadata_cache::ParquetMetadataCache::new(0),
            decoded_column_cache: None,
            object_store_config: None,
            shared_validity_store: None,
            deferred_deletes: &dq,
            orphan_grace: ORPHAN_DIR_MIN_AGE,
        };
        compact_segment(&ctx, "users", "seg-live").expect("compact should succeed");

        // The next bitmap flush must not clobber the rewritten segment.
        crate::bitmap_registry::flush_dirty_bitmaps(&registry, &catalog_arc, data_dir, "users")
            .expect("flush_dirty_bitmaps should succeed");

        let seg_dir = data_dir.join("tables").join("users").join("seg-live");
        let on_disk = ParquetSegment::load_bitmap(&seg_dir)
            .expect("load bitmap")
            .expect("bitmap exists");
        let expected: RoaringBitmap = (0u32..3).collect();
        assert_eq!(
            on_disk, expected,
            "after compaction + flush, the on-disk bitmap must be all-valid \
             in the new doc_id space {{0,1,2}} — not the stale old-space bitmap"
        );
    }

    #[test]
    fn compaction_rebuilds_pk_index_doc_ids() {
        // Vector 3: the PK index maps PK → (segment_id, doc_id). After
        // compaction renumbers doc_ids, upserting a PK whose row survived
        // must invalidate the CORRECT row in the new doc_id space.
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let catalog_arc = setup_compaction_fixture(data_dir, &[0, 2, 4], 2);
        let seg_dir = data_dir.join("tables").join("users").join("seg-live");

        let registry = crate::bitmap_registry::new_bitmap_registry();
        let live: RoaringBitmap = [0u32, 2, 4].into_iter().collect();
        crate::bitmap_registry::register_bitmap(&registry, "users", "seg-live", live)
            .expect("register live bitmap");

        // Build the PK index exactly as ingestion startup does, and register
        // it so compaction can coordinate with it.
        let mut mgr = crate::upsert::manager::PartitionUpsertManager::new(vec!["id".to_owned()])
            .expect("create primary-key store");
        mgr.rebuild_from_segments(&[("seg-live".to_owned(), seg_dir.clone())])
            .expect("rebuild PK index");
        let mgr_arc = Arc::new(std::sync::Mutex::new(mgr));
        let pk_registry = crate::upsert::new_pk_index_registry();
        pk_registry
            .write()
            .expect("pk registry lock")
            .insert("users".to_owned(), Arc::clone(&mgr_arc));

        let dq = test_deferred_queue();
        let ctx = CompactionContext {
            catalog: &catalog_arc,
            data_dir,
            bitmap_registry: &registry,
            pk_index_registry: &pk_registry,
            provider_registry:
                &crate::ingestion::mutable_table_provider::new_table_provider_registry(),
            parquet_metadata_cache: &crate::parquet_metadata_cache::ParquetMetadataCache::new(0),
            decoded_column_cache: None,
            object_store_config: None,
            shared_validity_store: None,
            deferred_deletes: &dq,
            orphan_grace: ORPHAN_DIR_MIN_AGE,
        };
        compact_segment(&ctx, "users", "seg-live").expect("compact should succeed");

        // Locate the surviving row for id=5 in the rewritten file.
        let new_ids = read_segment_ids(&seg_dir);
        let expected_doc_id = u32::try_from(
            new_ids
                .iter()
                .position(|&id| id == 5)
                .expect("id 5 survived compaction"),
        )
        .expect("doc_id fits u32");

        // Simulate the upsert of PK id=5: the old location returned by the
        // index is the row that gets invalidated.
        let schema = test_schema();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![5_i64])),
                Arc::new(StringArray::from(vec![Some("Eve v2")])),
            ],
        )
        .expect("create upsert batch");

        let mgr = mgr_arc.lock().expect("manager lock");
        let key = mgr.key(&batch, 0).expect("typed PK");
        let old = mgr
            .lookup(&key)
            .expect("authoritative lookup")
            .expect("PK id=5 must already be in the index");
        drop(mgr);

        assert!(
            matches!(
                &old.segment_ref,
                crate::upsert::manager::SegmentRef::Immutable { segment_id } if segment_id == "seg-live"
            ),
            "old location should reference the compacted segment"
        );
        assert_eq!(
            old.doc_id, expected_doc_id,
            "PK index must hold the post-compaction doc_id for id=5 — a stale \
             old-space doc_id would invalidate the wrong row"
        );
    }

    #[tokio::test]
    async fn compaction_refreshes_live_provider_row_count() {
        // Shared with FLA-88: the live MutableTableProvider caches an
        // immutable SegmentTable snapshot with the pre-compaction row_count.
        // COUNT(*) is served from that metadata, so a stale snapshot reports
        // phantom rows after compaction.
        use crate::ingestion::mutable_segment::MutableSegment;
        use crate::ingestion::mutable_table_provider::MutableTableProvider;
        use crate::table_provider::SegmentTable;
        use datafusion::prelude::SessionContext;

        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let catalog_arc = setup_compaction_fixture(data_dir, &[0, 2, 4], 2);
        let seg_dir = data_dir.join("tables").join("users").join("seg-live");

        let registry = crate::bitmap_registry::new_bitmap_registry();
        let live: RoaringBitmap = [0u32, 2, 4].into_iter().collect();
        crate::bitmap_registry::register_bitmap(&registry, "users", "seg-live", live)
            .expect("register live bitmap");

        // Build the live provider exactly as ingestion does.
        let schema = test_schema();
        let segments = vec![Arc::new(crate::parquet_segment::ParquetSegment::new(
            seg_dir,
            Arc::clone(&schema),
            None,
            None,
            5,
        ))];
        let immutable: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(SegmentTable::new(
            Arc::clone(&schema),
            segments,
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        ));
        let mutable_segments = Arc::new(RwLock::new(vec![Arc::new(MutableSegment::new(
            Arc::clone(&schema),
            0,
            0,
        ))]));
        let provider = Arc::new(MutableTableProvider::new(
            Arc::clone(&schema),
            immutable,
            mutable_segments,
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        ));

        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.register_table("users", Arc::clone(&provider) as _)
            .expect("register provider");

        let providers = crate::ingestion::mutable_table_provider::new_table_provider_registry();
        crate::ingestion::mutable_table_provider::register_table_provider(
            &providers,
            "users",
            Arc::clone(&provider),
        )
        .expect("register provider in registry");

        let dq = test_deferred_queue();
        let cctx = CompactionContext {
            catalog: &catalog_arc,
            data_dir,
            bitmap_registry: &registry,
            pk_index_registry: &crate::upsert::new_pk_index_registry(),
            provider_registry: &providers,
            parquet_metadata_cache: &crate::parquet_metadata_cache::ParquetMetadataCache::new(0),
            decoded_column_cache: None,
            object_store_config: None,
            shared_validity_store: None,
            deferred_deletes: &dq,
            orphan_grace: ORPHAN_DIR_MIN_AGE,
        };
        compact_segment(&cctx, "users", "seg-live").expect("compact should succeed");

        let df = ctx
            .sql("SELECT COUNT(*) AS cnt FROM users")
            .await
            .expect("plan query");
        let batches = df.collect().await.expect("collect");
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count is Int64")
            .value(0);
        assert_eq!(
            count, 3,
            "live provider must reflect the post-compaction row_count, \
             not the stale pre-compaction snapshot"
        );
    }

    // -- Lifecycle tests --

    #[tokio::test]
    async fn shutdown_without_start_is_no_op() {
        let tmp = TempDir::new().expect("create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut task = BackgroundCompactionTask::new(
            catalog_arc,
            tmp.path().to_path_buf(),
            crate::bitmap_registry::new_bitmap_registry(),
            crate::upsert::new_pk_index_registry(),
            crate::ingestion::mutable_table_provider::new_table_provider_registry(),
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        );

        // Should not panic or hang.
        task.shutdown().await;
    }

    #[tokio::test]
    async fn start_and_shutdown_completes() {
        let tmp = TempDir::new().expect("create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut task = BackgroundCompactionTask::new(
            catalog_arc,
            tmp.path().to_path_buf(),
            crate::bitmap_registry::new_bitmap_registry(),
            crate::upsert::new_pk_index_registry(),
            crate::ingestion::mutable_table_provider::new_table_provider_registry(),
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        );

        task.start();
        // Give the loop a moment to start.
        tokio::time::sleep(Duration::from_millis(50)).await;

        task.shutdown().await;

        assert!(
            task.handle.is_none(),
            "handle should be None after shutdown"
        );
    }

    #[tokio::test]
    async fn start_is_idempotent() {
        let tmp = TempDir::new().expect("create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut task = BackgroundCompactionTask::new(
            catalog_arc,
            tmp.path().to_path_buf(),
            crate::bitmap_registry::new_bitmap_registry(),
            crate::upsert::new_pk_index_registry(),
            crate::ingestion::mutable_table_provider::new_table_provider_registry(),
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        );

        task.start();
        task.start(); // Should be a no-op since handle already exists.

        task.shutdown().await;
    }
}
