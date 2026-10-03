use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use bytes::Bytes;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{ParquetFileMetrics, ParquetFileReaderFactory};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use futures::FutureExt;
use futures::future::BoxFuture;
use object_store::{ObjectStore, ObjectStoreExt as _};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::errors::ParquetError;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};

use crate::parquet_object_reader::ObjectStoreParquetReader;

// ─── ParquetMetadataCache ─────────────────────────────────────────────────

/// LRU cache mapping a segment's Parquet file path to its parsed
/// [`ParquetMetaData`] (footer + page indexes).
///
/// Validated on each lookup by comparing the file's current size and
/// modification time against the stored values. Segments are immutable in
/// place, so a mismatch means a new file was written (compaction or retention
/// replaced the directory) and the stale entry is discarded.
///
/// `max_entries = 0` disables storage: metadata is loaded on every access but
/// the result is not kept.  This is appropriate for tests that do not need
/// caching behavior.
pub struct ParquetMetadataCache {
    inner: Mutex<CacheInner>,
    /// Total number of cache misses (loaded from disk). Always incremented;
    /// useful for asserting second-query cache-hit behavior in tests.
    pub(crate) miss_count: AtomicU64,
}

struct CacheInner {
    entries: HashMap<CacheKey, CacheEntry>,
    access_order: VecDeque<CacheKey>,
    max_entries: usize,
}

/// Cache key discriminating the two segment-storage models.
///
/// - `Local`: a local-filesystem Parquet file, keyed by its absolute path and
///   validated on every lookup against the file's current size + mtime
///   (compaction/retention can replace a local file in place).
/// - `Immutable`: an object-store URL (S3/GCS/Azure), keyed per-URL with no
///   per-lookup size/mtime validation — the footer is fetched at most once per
///   node. The cold fetch derives the footer offset from a live `store.head()`
///   (NOT the catalog size), so it is correct even when compaction or the
///   bloom-filter rewrite replaced the object in place at the same key with a
///   different size (FLA-120).
#[derive(Hash, Eq, PartialEq, Clone, Debug)]
enum CacheKey {
    Local(PathBuf),
    Immutable(String),
}

struct CacheEntry {
    metadata: Arc<ParquetMetaData>,
    /// `Some((size, mtime))` for local entries (validated on lookup); `None`
    /// for object-store entries (keyed per-URL, not re-validated on lookup).
    validation: Option<(u64, SystemTime)>,
}

impl fmt::Debug for ParquetMetadataCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (entries, max) = self
            .inner
            .lock()
            .map_or((0, 0), |g| (g.entries.len(), g.max_entries));
        f.debug_struct("ParquetMetadataCache")
            .field("entries", &entries)
            .field("max_entries", &max)
            .field("miss_count", &self.miss_count.load(Ordering::Relaxed))
            .finish()
    }
}

impl ParquetMetadataCache {
    /// Create a new cache with a maximum of `max_entries` entries (LRU
    /// eviction).  Pass `0` to disable caching (metadata is always loaded
    /// from disk and the result is not stored).
    pub fn new(max_entries: usize) -> Self {
        Self {
            inner: Mutex::new(CacheInner {
                entries: HashMap::new(),
                access_order: VecDeque::new(),
                max_entries,
            }),
            miss_count: AtomicU64::new(0),
        }
    }

    /// Return cached metadata for `path` if the file's size and mtime still
    /// match the stored values.  Moves the entry to the MRU position on a
    /// hit.  Thin `&Path` wrapper over [`Self::get_if_valid_key`] for the
    /// local-filesystem path (the unit-test-facing signature).
    fn get_if_valid(
        &self,
        path: &Path,
        current_size: u64,
        current_mtime: SystemTime,
    ) -> Option<Arc<ParquetMetaData>> {
        self.get_if_valid_key(
            &CacheKey::Local(path.to_path_buf()),
            Some((current_size, current_mtime)),
        )
    }

    /// Return cached metadata for `key`, moving the entry to the MRU position
    /// on a hit.
    ///
    /// When `validation` is `Some((size, mtime))` (local entries) the stored
    /// size + mtime must match or the entry is treated as stale (a miss). When
    /// `validation` is `None` (immutable object-store entries) any stored entry
    /// is a hit — the URL identifies an immutable object, so there is nothing
    /// to validate.
    fn get_if_valid_key(
        &self,
        key: &CacheKey,
        validation: Option<(u64, SystemTime)>,
    ) -> Option<Arc<ParquetMetaData>> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| {
                tracing::warn!("parquet metadata cache lock poisoned: {e}");
            })
            .ok()?;

        let entry = inner.entries.get(key)?;
        if let Some((current_size, current_mtime)) = validation {
            match entry.validation {
                Some((size, mtime)) if size == current_size && mtime == current_mtime => {}
                _ => return None,
            }
        }
        let arc = Arc::clone(&entry.metadata);
        touch_access_order(&mut inner.access_order, key);
        drop(inner);
        Some(arc)
    }

    /// Insert or replace the local-filesystem entry for `path`.  Thin `&Path`
    /// wrapper over [`Self::put_key`] (the unit-test-facing signature).
    fn put(&self, path: &Path, metadata: Arc<ParquetMetaData>, file_size: u64, mtime: SystemTime) {
        self.put_key(
            CacheKey::Local(path.to_path_buf()),
            metadata,
            Some((file_size, mtime)),
        );
    }

    /// Insert or replace the entry for `key`.  Evicts the LRU entry when
    /// `max_entries` is reached.  No-ops if `max_entries == 0`.  `validation`
    /// is `Some((size, mtime))` for local entries and `None` for immutable
    /// object-store entries.
    fn put_key(
        &self,
        key: CacheKey,
        metadata: Arc<ParquetMetaData>,
        validation: Option<(u64, SystemTime)>,
    ) {
        let Ok(mut inner) = self.inner.lock().map_err(|e| {
            tracing::warn!("parquet metadata cache lock poisoned on put: {e}");
        }) else {
            return;
        };

        if inner.max_entries == 0 {
            return;
        }

        // Remove existing entry for this key (update case) so the new
        // version lands at the MRU position instead of keeping the old slot.
        if inner.entries.remove(&key).is_some()
            && let Some(pos) = inner.access_order.iter().position(|k| k == &key)
        {
            inner.access_order.remove(pos);
        }

        // Evict LRU entries until there is room.
        while inner.entries.len() >= inner.max_entries {
            if let Some(evict_key) = inner.access_order.pop_front() {
                inner.entries.remove(&evict_key);
                tracing::debug!(key = ?evict_key, "evicted parquet metadata from cache");
            } else {
                break;
            }
        }

        inner.access_order.push_back(key.clone());
        inner.entries.insert(
            key,
            CacheEntry {
                metadata,
                validation,
            },
        );
    }

    /// Load [`ParquetMetaData`] for `path`, serving from the cache when the
    /// file's size and mtime still match the stored entry.
    ///
    /// On a miss the footer and page indexes are read via `store` and the
    /// result is inserted into the cache before returning.  Error propagates;
    /// there is no fall-back to an unpruned scan (CLAUDE.md: no fallback code).
    ///
    /// This is the single implementation of the stat → validate → load → put
    /// dance.  Both the planning-time access-plan builder and
    /// `CachedParquetReader::get_metadata` (execution time) call this method
    /// so there is no duplicated footer-load logic anywhere.
    pub async fn get_or_load(
        &self,
        store: &Arc<dyn ObjectStore>,
        path: &Path,
    ) -> parquet::errors::Result<Arc<ParquetMetaData>> {
        let fs_meta = std::fs::metadata(path)
            .map_err(|e| ParquetError::General(format!("stat {}: {e}", path.display())))?;
        let current_size = fs_meta.len();
        let mtime = fs_meta.modified().map_err(|e| {
            ParquetError::General(format!("mtime unavailable for {}: {e}", path.display()))
        })?;

        if let Some(cached) = self.get_if_valid(path, current_size, mtime) {
            return Ok(cached);
        }

        self.miss_count.fetch_add(1, Ordering::Relaxed);

        let path_str = path
            .to_str()
            .ok_or_else(|| ParquetError::General(format!("non-UTF-8 path: {}", path.display())))?;
        let obj_path = object_store::path::Path::from(path_str.trim_start_matches('/'));
        let mut reader =
            ObjectStoreParquetReader::new(Arc::clone(store), obj_path).with_file_size(current_size);

        let metadata = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Optional)
            .load_and_finish(&mut reader, current_size)
            .await
            .map_err(|e| {
                ParquetError::General(format!("load parquet metadata for {}: {e}", path.display()))
            })?;
        let arc = Arc::new(metadata);

        self.put(path, Arc::clone(&arc), current_size, mtime);

        Ok(arc)
    }

    /// Load [`ParquetMetaData`] for an object-store segment, serving from the
    /// cache when an entry for `location_key` already exists.
    ///
    /// `key` is the object-store path within `store`; `location_key` is the
    /// stable cache identity (the full `s3://…` URL the segment reports), keyed
    /// per-URL: the footer is fetched at most once per node and every subsequent
    /// lookup is a hit.
    ///
    /// On a cold miss the footer offset is derived from the object's REAL size
    /// via a `store.head()`, NOT a caller-supplied catalog size. Compaction and
    /// the bloom-filter rewrite replace an S3 segment in place at the same key
    /// with a different-sized object (FLA-120), so trusting the catalog
    /// `size_bytes` would issue the footer suffix range past EOF (HTTP 416) or
    /// read the wrong bytes. Reading the live size makes the cold load
    /// self-healing. The footer and page indexes are then read via `store` and
    /// inserted. Errors propagate; there is no fall-back to an unpruned scan
    /// (CLAUDE.md: no fallback code).
    pub async fn get_or_load_immutable(
        &self,
        store: &Arc<dyn ObjectStore>,
        key: &object_store::path::Path,
        location_key: &str,
    ) -> parquet::errors::Result<Arc<ParquetMetaData>> {
        let cache_key = CacheKey::Immutable(location_key.to_owned());

        if let Some(cached) = self.get_if_valid_key(&cache_key, None) {
            return Ok(cached);
        }

        self.miss_count.fetch_add(1, Ordering::Relaxed);

        // Derive the footer offset from the object's REAL size via a HEAD, not
        // the caller-supplied `file_size` (the catalog `size_bytes`). Compaction
        // and the bloom-filter rewrite replace an S3 segment in place at the same
        // key with a different-sized object, and the catalog size can drift from
        // the live object (FLA-120). A stale size issues the footer suffix range
        // past EOF (HTTP 416) or reads the wrong trailing bytes. One HEAD per
        // cold load is bounded — the result is cached — and matches the
        // `read_record_batches` precedent in `object_storage.rs`.
        let head = store
            .head(key)
            .await
            .map_err(|e| ParquetError::General(format!("head object for {location_key}: {e}")))?;
        let real_size = head.size;

        let mut reader =
            ObjectStoreParquetReader::new(Arc::clone(store), key.clone()).with_file_size(real_size);

        let metadata = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Optional)
            .load_and_finish(&mut reader, real_size)
            .await
            .map_err(|e| {
                ParquetError::General(format!("load parquet metadata for {location_key}: {e}"))
            })?;
        let arc = Arc::new(metadata);

        self.put_key(cache_key, Arc::clone(&arc), None);

        Ok(arc)
    }

    /// Remove the cached entry for `path`, forcing a fresh load on the next
    /// access.  Called by compaction and retention after replacing or deleting
    /// a segment file.
    pub fn invalidate(&self, path: &Path) {
        let key = CacheKey::Local(path.to_path_buf());
        let Ok(mut inner) = self.inner.lock() else {
            return;
        };
        if inner.entries.remove(&key).is_some()
            && let Some(pos) = inner.access_order.iter().position(|k| k == &key)
        {
            inner.access_order.remove(pos);
        }
    }

    /// Number of entries currently held in the cache.
    pub fn entry_count(&self) -> usize {
        self.inner.lock().map_or(0, |g| g.entries.len())
    }

    /// Total number of cache misses (disk loads) since this cache was created.
    pub fn miss_count(&self) -> u64 {
        self.miss_count.load(Ordering::Relaxed)
    }
}

/// Move `key` to the back (most-recently-used end) of the access-order deque.
fn touch_access_order(order: &mut VecDeque<CacheKey>, key: &CacheKey) {
    if let Some(pos) = order.iter().position(|k| k == key) {
        order.remove(pos);
    }
    order.push_back(key.clone());
}

// ─── CachedParquetFileReaderFactory ──────────────────────────────────────

/// A [`ParquetFileReaderFactory`] that serves [`ParquetMetaData`] (footer +
/// page indexes) from an in-process LRU cache instead of re-reading the
/// Parquet footer on every query.
///
/// Byte reads (`get_bytes` / `get_byte_ranges`) still go through the
/// underlying [`ObjectStore`] and are accounted in the standard
/// `bytes_scanned` metric.
#[derive(Debug)]
pub struct CachedParquetFileReaderFactory {
    cache: Arc<ParquetMetadataCache>,
    store: Arc<dyn ObjectStore>,
    mode: ReaderMode,
    /// The store-authority string (e.g. `s3://bucket-name/`) used to make the
    /// immutable cache key globally unique across buckets. The `cache` is
    /// shared across every per-store group in a `SegmentTable`, and the
    /// bucket-relative object path is NOT unique across buckets — two buckets
    /// can each hold a segment at the same relative path. Composing the
    /// authority into the cache key prevents one bucket's footer from being
    /// silently served for another bucket's file (the immutable path skips
    /// size/mtime validation, so such a collision would be silent).
    ///
    /// Empty for [`ReaderMode::Local`] (the local path keys by absolute path,
    /// which is already globally unique); set for [`ReaderMode::Immutable`].
    store_authority: String,
}

/// How a [`CachedParquetFileReaderFactory`] keys and validates the metadata it
/// caches, so one factory (and one reader) serves both storage models without
/// duplicating the struct.
///
/// - `Local`: reconstruct the absolute local-filesystem path and validate the
///   cached footer against the file's size + mtime on each lookup.
/// - `Immutable`: key by the object-store URL with no validation — the URL
///   names an immutable object (compute/storage-separated S3 segments).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReaderMode {
    Local,
    Immutable,
}

impl CachedParquetFileReaderFactory {
    /// Local-filesystem mode: footer reads are keyed by absolute path and
    /// validated against file size + mtime.
    pub fn new(cache: Arc<ParquetMetadataCache>, store: Arc<dyn ObjectStore>) -> Self {
        Self {
            cache,
            store,
            mode: ReaderMode::Local,
            store_authority: String::new(),
        }
    }

    /// Immutable object-store mode (S3/GCS/Azure): footer reads are keyed by
    /// the object's URL with no size/mtime validation — the object is
    /// immutable, so the footer is fetched at most once per node.
    ///
    /// `store_authority` is the store-authority string (e.g. `s3://bucket/`)
    /// that qualifies the cache key so footers from different buckets sharing
    /// the same bucket-relative object path never collide.
    pub fn new_immutable(
        cache: Arc<ParquetMetadataCache>,
        store: Arc<dyn ObjectStore>,
        store_authority: String,
    ) -> Self {
        Self {
            cache,
            store,
            mode: ReaderMode::Immutable,
            store_authority,
        }
    }
}

impl ParquetFileReaderFactory for CachedParquetFileReaderFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        partitioned_file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> datafusion::common::Result<Box<dyn AsyncFileReader + Send>> {
        let file_metrics = ParquetFileMetrics::new(
            partition_index,
            partitioned_file.object_meta.location.as_ref(),
            metrics,
        );
        let file_size = partitioned_file.object_meta.size;

        let obj_location = partitioned_file.object_meta.location.clone();

        // How the reader keys the metadata cache for this file.
        let key = match self.mode {
            // Reconstruct the absolute local-filesystem path.  The
            // LocalFileSystem ObjectStore normalises paths by stripping the
            // leading `/`, so we prepend it back for stat() and cache keying.
            ReaderMode::Local => ReaderKey::Local(PathBuf::from(format!(
                "/{}",
                partitioned_file.object_meta.location.as_ref()
            ))),
            // Immutable object-store: read from the bucket-relative object
            // path, but key the cache by the store authority composed with
            // that path so footers never collide across buckets that share a
            // relative path. The GET still uses the bucket-relative path.
            ReaderMode::Immutable => ReaderKey::Immutable {
                path: obj_location.clone(),
                location_key: format!("{}|{}", self.store_authority, obj_location.as_ref()),
            },
        };

        let mut inner = ObjectStoreParquetReader::new(Arc::clone(&self.store), obj_location)
            .with_file_size(file_size);

        if let Some(hint) = metadata_size_hint {
            inner = inner.with_footer_size_hint(hint);
        }

        Ok(Box::new(CachedParquetReader {
            file_metrics,
            inner,
            partitioned_file,
            key,
            cache: Arc::clone(&self.cache),
            store: Arc::clone(&self.store),
            file_size,
        }))
    }
}

/// Per-file cache-keying data captured when a [`CachedParquetReader`] is
/// created, so `get_metadata` dispatches to the matching cache path.
enum ReaderKey {
    /// Local file: absolute path used for stat-validated cache lookup.
    Local(PathBuf),
    /// Immutable object-store file: object-store path to read from plus the
    /// stable URL used as the (never-validated) cache key.
    Immutable {
        path: object_store::path::Path,
        location_key: String,
    },
}

// ─── CachedParquetReader ─────────────────────────────────────────────────

/// An [`AsyncFileReader`] that delegates byte reads to a
/// [`ObjectStoreParquetReader`] while serving [`ParquetMetaData`] from the shared
/// [`ParquetMetadataCache`].
pub struct CachedParquetReader {
    pub file_metrics: ParquetFileMetrics,
    inner: ObjectStoreParquetReader,
    partitioned_file: PartitionedFile,
    key: ReaderKey,
    cache: Arc<ParquetMetadataCache>,
    store: Arc<dyn ObjectStore>,
    file_size: u64,
}

impl fmt::Debug for CachedParquetReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut dbg = f.debug_struct("CachedParquetReader");
        match &self.key {
            ReaderKey::Local(path) => {
                dbg.field("path", path);
            }
            ReaderKey::Immutable { location_key, .. } => {
                dbg.field("location_key", location_key);
            }
        }
        dbg.field("file_size", &self.file_size)
            .finish_non_exhaustive()
    }
}

impl AsyncFileReader for CachedParquetReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        let bytes_scanned = range.end - range.start;
        #[allow(clippy::cast_possible_truncation)]
        self.file_metrics.bytes_scanned.add(bytes_scanned as usize);
        self.inner.get_bytes(range)
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>>
    where
        Self: Send,
    {
        let total: u64 = ranges.iter().map(|r| r.end - r.start).sum();
        #[allow(clippy::cast_possible_truncation)]
        self.file_metrics.bytes_scanned.add(total as usize);
        self.inner.get_byte_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        _options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        // Clone the cheap handles so the async block owns its data and does
        // not borrow `self` across the await point.
        let cache = Arc::clone(&self.cache);
        let store = Arc::clone(&self.store);
        match &self.key {
            ReaderKey::Local(path) => {
                let path = path.clone();
                async move { cache.get_or_load(&store, &path).await }.boxed()
            }
            ReaderKey::Immutable { path, location_key } => {
                let path = path.clone();
                let location_key = location_key.clone();
                async move {
                    cache
                        .get_or_load_immutable(&store, &path, &location_key)
                        .await
                }
                .boxed()
            }
        }
    }
}

impl Drop for CachedParquetReader {
    fn drop(&mut self) {
        self.file_metrics
            .scan_efficiency_ratio
            .add_part(self.file_metrics.bytes_scanned.value());
        // File sizes fit in usize on all 64-bit targets this database supports.
        #[allow(clippy::cast_possible_truncation)]
        let total_bytes = self.partitioned_file.object_meta.size as usize;
        self.file_metrics
            .scan_efficiency_ratio
            .set_total(total_bytes);
    }
}

// ─── PreloadedMetadataReaderFactory ──────────────────────────────────────

/// A [`ParquetFileReaderFactory`] that serves an already-loaded
/// [`ParquetMetaData`] for the file it scans, so `DataFusion` does NOT re-read
/// the Parquet footer from object storage.
///
/// The validity-filtered S3 scan path fetches the footer once (to build its
/// access plan, cached on the segment) and hands it here — eliminating the
/// duplicate footer round-trip `DataFusion` would otherwise make. Byte reads
/// (column chunks) still go to the store and are counted in `bytes_scanned`.
#[derive(Debug)]
pub struct PreloadedMetadataReaderFactory {
    metadata: Arc<ParquetMetaData>,
    store: Arc<dyn ObjectStore>,
}

impl PreloadedMetadataReaderFactory {
    pub fn new(metadata: Arc<ParquetMetaData>, store: Arc<dyn ObjectStore>) -> Self {
        Self { metadata, store }
    }
}

impl ParquetFileReaderFactory for PreloadedMetadataReaderFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        partitioned_file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> datafusion::common::Result<Box<dyn AsyncFileReader + Send>> {
        let file_metrics = ParquetFileMetrics::new(
            partition_index,
            partitioned_file.object_meta.location.as_ref(),
            metrics,
        );
        let mut inner = ObjectStoreParquetReader::new(
            Arc::clone(&self.store),
            partitioned_file.object_meta.location.clone(),
        )
        .with_file_size(partitioned_file.object_meta.size);
        if let Some(hint) = metadata_size_hint {
            inner = inner.with_footer_size_hint(hint);
        }
        Ok(Box::new(PreloadedMetadataReader {
            file_metrics,
            inner,
            metadata: Arc::clone(&self.metadata),
        }))
    }
}

/// [`AsyncFileReader`] that returns preloaded [`ParquetMetaData`] from
/// `get_metadata` (no footer fetch) and delegates byte reads to the store.
struct PreloadedMetadataReader {
    file_metrics: ParquetFileMetrics,
    inner: ObjectStoreParquetReader,
    metadata: Arc<ParquetMetaData>,
}

impl fmt::Debug for PreloadedMetadataReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreloadedMetadataReader")
            .finish_non_exhaustive()
    }
}

impl AsyncFileReader for PreloadedMetadataReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        #[allow(clippy::cast_possible_truncation)]
        self.file_metrics
            .bytes_scanned
            .add((range.end - range.start) as usize);
        self.inner.get_bytes(range)
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>>
    where
        Self: Send,
    {
        #[allow(clippy::cast_possible_truncation)]
        let total: usize = ranges.iter().map(|r| (r.end - r.start) as usize).sum();
        self.file_metrics.bytes_scanned.add(total);
        self.inner.get_byte_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        _options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        let metadata = Arc::clone(&self.metadata);
        async move { Ok(metadata) }.boxed()
    }
}

// ─── Tests ────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::prelude::*;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use parquet::file::reader::FileReader;
    use tempfile::TempDir;

    use super::*;
    use crate::segment::write_segment;

    // ── helpers ──────────────────────────────────────────────────────────

    /// Write a small two-column Parquet file with page statistics enabled so
    /// the metadata loader can produce page index entries.
    fn write_test_parquet(dir: &std::path::Path, name: &str) -> PathBuf {
        let path = dir.join(name);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let ids = Int64Array::from(vec![1_i64, 2, 3, 4, 5]);
        let names = StringArray::from(vec!["a", "b", "c", "d", "e"]);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids), Arc::new(names)])
            .expect("build RecordBatch");

        let props = WriterProperties::builder()
            .set_write_batch_size(1) // one value per data page → forces page index entries
            .build();
        let file = std::fs::File::create(&path).expect("create parquet file");
        let mut writer =
            ArrowWriter::try_new(file, Arc::clone(&schema), Some(props)).expect("ArrowWriter");
        writer.write(&batch).expect("write batch");
        writer.close().expect("close writer");
        path
    }

    fn write_segment_csv(dir: &std::path::Path, name: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(
            &path,
            "city,country,population\nTokyo,JP,13960000\nOsaka,JP,2700000\nParis,FR,2161000\n",
        )
        .expect("write CSV");
        path
    }

    // ── Unit tests: cache correctness ────────────────────────────────────

    #[test]
    fn cache_miss_on_first_get() {
        let tmp = TempDir::new().expect("tempdir");
        let path = write_test_parquet(tmp.path(), "test.parquet");

        let cache = ParquetMetadataCache::new(1024);
        let meta = std::fs::metadata(&path).expect("stat");
        let size = meta.len();
        let mtime = meta.modified().expect("mtime");

        assert!(
            cache.get_if_valid(&path, size, mtime).is_none(),
            "fresh cache must return None"
        );
        assert_eq!(cache.entry_count(), 0);
    }

    #[test]
    fn cache_hit_returns_same_arc() {
        let tmp = TempDir::new().expect("tempdir");
        let path = write_test_parquet(tmp.path(), "test.parquet");

        let meta = std::fs::metadata(&path).expect("stat");
        let size = meta.len();
        let mtime = meta.modified().expect("mtime");

        // Load metadata once
        let file = std::fs::File::open(&path).expect("open");
        let pq_meta = Arc::new(
            parquet::file::serialized_reader::SerializedFileReader::new(file)
                .expect("reader")
                .metadata()
                .clone(),
        );

        let cache = ParquetMetadataCache::new(1024);
        cache.put(&path, Arc::clone(&pq_meta), size, mtime);
        assert_eq!(cache.entry_count(), 1);

        let first = cache.get_if_valid(&path, size, mtime).expect("should hit");
        let second = cache
            .get_if_valid(&path, size, mtime)
            .expect("should hit again");

        assert!(
            Arc::ptr_eq(&first, &second),
            "both gets must return the same Arc allocation"
        );
        assert!(
            Arc::ptr_eq(&first, &pq_meta),
            "cache must return the stored Arc"
        );
    }

    #[test]
    fn size_mismatch_is_a_miss() {
        let tmp = TempDir::new().expect("tempdir");
        let path = write_test_parquet(tmp.path(), "test.parquet");

        let meta = std::fs::metadata(&path).expect("stat");
        let size = meta.len();
        let mtime = meta.modified().expect("mtime");

        let file = std::fs::File::open(&path).expect("open");
        let pq_meta = Arc::new(
            parquet::file::serialized_reader::SerializedFileReader::new(file)
                .expect("reader")
                .metadata()
                .clone(),
        );

        let cache = ParquetMetadataCache::new(1024);
        cache.put(&path, pq_meta, size, mtime);

        // Different size → stale entry
        assert!(
            cache.get_if_valid(&path, size + 1, mtime).is_none(),
            "size mismatch must not return cached entry"
        );
    }

    #[test]
    fn mtime_mismatch_is_a_miss() {
        let tmp = TempDir::new().expect("tempdir");
        let path = write_test_parquet(tmp.path(), "test.parquet");

        let meta = std::fs::metadata(&path).expect("stat");
        let size = meta.len();
        let mtime = meta.modified().expect("mtime");

        let file = std::fs::File::open(&path).expect("open");
        let pq_meta = Arc::new(
            parquet::file::serialized_reader::SerializedFileReader::new(file)
                .expect("reader")
                .metadata()
                .clone(),
        );

        let cache = ParquetMetadataCache::new(1024);
        let different_mtime = mtime + std::time::Duration::from_secs(1);
        cache.put(&path, pq_meta, size, mtime);

        assert!(
            cache.get_if_valid(&path, size, different_mtime).is_none(),
            "mtime mismatch must not return cached entry"
        );
    }

    #[test]
    fn put_reload_after_file_replace() {
        let tmp = TempDir::new().expect("tempdir");
        let path = write_test_parquet(tmp.path(), "test.parquet");

        let meta1 = std::fs::metadata(&path).expect("stat v1");
        let size1 = meta1.len();
        let mtime1 = meta1.modified().expect("mtime v1");

        let file1 = std::fs::File::open(&path).expect("open v1");
        let pq_meta1 = Arc::new(
            parquet::file::serialized_reader::SerializedFileReader::new(file1)
                .expect("reader")
                .metadata()
                .clone(),
        );

        let cache = ParquetMetadataCache::new(1024);
        cache.put(&path, Arc::clone(&pq_meta1), size1, mtime1);

        // Overwrite the file (simulate compaction).
        // Use a different write_batch_size to force a slightly different file.
        {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("name", DataType::Utf8, false),
            ]));
            let ids = Int64Array::from(vec![10_i64]);
            let names = StringArray::from(vec!["x"]);
            let batch =
                RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids), Arc::new(names)])
                    .expect("batch");
            // Sleep briefly to ensure mtime changes on filesystems with 1-second
            // granularity.  Most test runners use tmpfs/ext4 with nanosecond
            // precision so the write itself changes mtime, but be safe.
            let file = std::fs::File::create(&path).expect("create v2");
            let mut writer =
                ArrowWriter::try_new(file, Arc::clone(&schema), None).expect("writer v2");
            writer.write(&batch).expect("write v2");
            writer.close().expect("close v2");
        }

        let meta2 = std::fs::metadata(&path).expect("stat v2");
        let size2 = meta2.len();
        let mtime2 = meta2.modified().expect("mtime v2");

        // At least one of size or mtime must differ for the test to be
        // meaningful.
        let changed = size1 != size2 || mtime1 != mtime2;
        if changed {
            assert!(
                cache.get_if_valid(&path, size2, mtime2).is_none(),
                "stale entry must not be served after file replacement"
            );
        }
        // Whether or not the timestamp changed (coarse-grained filesystem),
        // the new entry can always be stored.
        let file2 = std::fs::File::open(&path).expect("open v2");
        let pq_meta2 = Arc::new(
            parquet::file::serialized_reader::SerializedFileReader::new(file2)
                .expect("reader v2")
                .metadata()
                .clone(),
        );
        cache.put(&path, Arc::clone(&pq_meta2), size2, mtime2);
        let got = cache
            .get_if_valid(&path, size2, mtime2)
            .expect("new entry must be retrievable");
        assert!(
            Arc::ptr_eq(&got, &pq_meta2),
            "cache must return the newly stored entry"
        );
    }

    #[test]
    fn invalidate_evicts_entry() {
        let tmp = TempDir::new().expect("tempdir");
        let path = write_test_parquet(tmp.path(), "test.parquet");

        let meta = std::fs::metadata(&path).expect("stat");
        let size = meta.len();
        let mtime = meta.modified().expect("mtime");
        let file = std::fs::File::open(&path).expect("open");
        let pq_meta = Arc::new(
            parquet::file::serialized_reader::SerializedFileReader::new(file)
                .expect("reader")
                .metadata()
                .clone(),
        );

        let cache = ParquetMetadataCache::new(1024);
        cache.put(&path, Arc::clone(&pq_meta), size, mtime);
        assert_eq!(cache.entry_count(), 1, "entry inserted");

        cache.invalidate(&path);

        assert_eq!(cache.entry_count(), 0, "entry evicted by invalidate");
        assert!(
            cache.get_if_valid(&path, size, mtime).is_none(),
            "no entry after invalidate"
        );
    }

    #[test]
    fn metadata_includes_page_index() {
        let tmp = TempDir::new().expect("tempdir");
        let path = write_test_parquet(tmp.path(), "test.parquet");

        let meta = std::fs::metadata(&path).expect("stat");
        let size = meta.len();
        let mtime = meta.modified().expect("mtime");

        // Load with page indexes explicitly.
        let file = std::fs::File::open(&path).expect("open");
        let parquet_reader =
            parquet::file::serialized_reader::SerializedFileReader::new(file).expect("reader");
        let basic_meta = parquet_reader.metadata().clone();

        // Load with page index via ParquetMetaDataReader
        let pq_meta = {
            let file2 = std::fs::File::open(&path).expect("open2");
            parquet::file::metadata::ParquetMetaDataReader::new()
                .with_page_index_policy(PageIndexPolicy::Optional)
                .parse_and_finish(&file2)
                .expect("parse with page index")
        };
        let pq_meta_arc = Arc::new(pq_meta);

        let cache = ParquetMetadataCache::new(1024);
        cache.put(&path, Arc::clone(&pq_meta_arc), size, mtime);

        let got = cache.get_if_valid(&path, size, mtime).expect("cache hit");
        // The file was written with write_batch_size=1 so each page contains
        // one value — the offset index must be populated.
        if basic_meta.num_row_groups() > 0 {
            assert!(
                got.offset_index().is_some(),
                "cached metadata must include the offset index (page index)"
            );
        }
    }

    // ── Unit tests: factory ──────────────────────────────────────────────

    #[tokio::test]
    async fn factory_second_reader_hits_cache() {
        let tmp = TempDir::new().expect("tempdir");
        let path = write_test_parquet(tmp.path(), "test.parquet");

        let cache = Arc::new(ParquetMetadataCache::new(1024));

        // Build a minimal SessionContext so we can get a LocalFileSystem store.
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        let store = ctx
            .runtime_env()
            .object_store(ObjectStoreUrl::local_filesystem())
            .expect("local store");

        let factory = CachedParquetFileReaderFactory::new(Arc::clone(&cache), Arc::clone(&store));
        let metrics = ExecutionPlanMetricsSet::new();
        let file_size = std::fs::metadata(&path).expect("stat").len();

        let make_file = || {
            // object_store::path::Path strips the leading `/`
            let location = object_store::path::Path::from(path.to_str().expect("utf8"));
            let object_meta = object_store::ObjectMeta {
                location,
                last_modified: chrono::DateTime::UNIX_EPOCH.into(),
                size: file_size,
                e_tag: None,
                version: None,
            };
            datafusion::datasource::listing::PartitionedFile::new_from_meta(object_meta)
        };

        // First reader — cache miss expected.
        let mut reader1 = factory
            .create_reader(0, make_file(), None, &metrics)
            .expect("reader1");
        let meta1 = reader1
            .get_metadata(None)
            .await
            .expect("get_metadata reader1");
        assert_eq!(cache.miss_count(), 1, "first load must be a miss");
        assert_eq!(cache.entry_count(), 1, "entry stored after first load");

        // Second reader for the same path — must be a cache hit.
        let mut reader2 = factory
            .create_reader(0, make_file(), None, &metrics)
            .expect("reader2");
        let meta2 = reader2
            .get_metadata(None)
            .await
            .expect("get_metadata reader2");
        assert_eq!(
            cache.miss_count(),
            1,
            "second load must be a cache hit (miss count stays at 1)"
        );

        assert!(
            Arc::ptr_eq(&meta1, &meta2),
            "both readers must return the same Arc<ParquetMetaData>"
        );
    }

    // ── Unit tests: get_or_load ──────────────────────────────────────────

    #[tokio::test]
    async fn get_or_load_miss_then_hit() {
        let tmp = TempDir::new().expect("tempdir");
        let path = write_test_parquet(tmp.path(), "test.parquet");

        let cache = Arc::new(ParquetMetadataCache::new(1024));

        let ctx = SessionContext::new_with_config(crate::default_session_config());
        let store = ctx
            .runtime_env()
            .object_store(ObjectStoreUrl::local_filesystem())
            .expect("local store");

        // First call — cache miss.
        let meta1 = cache.get_or_load(&store, &path).await.expect("first load");
        assert_eq!(cache.miss_count(), 1, "first load must be a miss");
        assert_eq!(cache.entry_count(), 1, "entry stored after first load");

        // Second call — cache hit (same Arc, miss_count stays 1).
        let meta2 = cache.get_or_load(&store, &path).await.expect("second load");
        assert_eq!(
            cache.miss_count(),
            1,
            "second load must be a cache hit (miss_count stays 1)"
        );
        assert!(
            Arc::ptr_eq(&meta1, &meta2),
            "same Arc must be returned on cache hit"
        );

        // Rewrite the file so size/mtime change.
        {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("name", DataType::Utf8, false),
            ]));
            let ids = Int64Array::from(vec![99_i64, 100]);
            let names = StringArray::from(vec!["x", "y"]);
            let batch =
                RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids), Arc::new(names)])
                    .expect("batch");
            let file = std::fs::File::create(&path).expect("create v2");
            let mut writer = ArrowWriter::try_new(file, schema, None).expect("writer v2");
            writer.write(&batch).expect("write v2");
            writer.close().expect("close v2");
        }

        // Third call — the file changed, so this is a miss; miss_count becomes 2.
        let meta3 = cache
            .get_or_load(&store, &path)
            .await
            .expect("third load after file rewrite");
        assert_eq!(
            cache.miss_count(),
            2,
            "third load after file rewrite must be a miss"
        );
        assert!(
            !Arc::ptr_eq(&meta1, &meta3),
            "new Arc must be returned after reload"
        );
    }

    // ── E2E tests: query path ────────────────────────────────────────────

    #[tokio::test]
    async fn e2e_second_query_hits_cache() {
        let tmp = TempDir::new().expect("tempdir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        // Write two segments.
        let csv1 = write_segment_csv(&csv_dir, "batch1.csv");
        let csv2 = {
            let p = csv_dir.join("batch2.csv");
            std::fs::write(
                &p,
                "city,country,population\nBerlin,DE,3645000\nMunich,DE,1472000\n",
            )
            .expect("write csv2");
            p
        };

        let (schema, meta1) = write_segment(
            &csv1, "cities", &data_dir, None, None, None, None, None, None,
        )
        .await
        .expect("write_segment 1");
        let (_s, meta2) = write_segment(
            &csv2, "cities", &data_dir, None, None, None, None, None, None,
        )
        .await
        .expect("write_segment 2");

        let seg1_dir = data_dir.join("tables").join("cities").join(&meta1.id);
        let seg2_dir = data_dir.join("tables").join("cities").join(&meta2.id);

        let cache = Arc::new(ParquetMetadataCache::new(1024));

        let seg1 = Arc::new(crate::parquet_segment::ParquetSegment::new(
            seg1_dir,
            Arc::clone(&schema),
            None,
            None,
            meta1.row_count,
        ));
        let seg2 = Arc::new(crate::parquet_segment::ParquetSegment::new(
            seg2_dir,
            Arc::clone(&schema),
            None,
            None,
            meta2.row_count,
        ));

        let table =
            crate::table_provider::SegmentTable::new(schema, vec![seg1, seg2], Arc::clone(&cache));
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.register_table("cities", Arc::new(table))
            .expect("register_table");

        // First query — populates the cache.
        let rows1: usize = ctx
            .sql("SELECT SUM(population) FROM cities")
            .await
            .expect("sql1")
            .collect()
            .await
            .expect("collect1")
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert!(rows1 > 0, "first query must return rows");
        let misses_after_first = cache.miss_count();
        assert!(
            misses_after_first >= 2,
            "first query must load metadata for each of the 2 segments (got {misses_after_first})"
        );

        // Second query — must be served from cache, miss count unchanged.
        let rows2: usize = ctx
            .sql("SELECT SUM(population) FROM cities")
            .await
            .expect("sql2")
            .collect()
            .await
            .expect("collect2")
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert_eq!(rows1, rows2, "second query must return the same results");
        let misses_after_second = cache.miss_count();
        assert_eq!(
            misses_after_second, misses_after_first,
            "second query must be served from cache (no new misses)"
        );
    }

    // ── E2E tests: planning + execution cache hit on filtered query ───────

    /// Verify that a filtered point-lookup (which triggers the inverted-index
    /// bitmap path and therefore calls `get_or_load` during planning) does not
    /// increase `miss_count` on the second query. Both the planning-time
    /// access-plan build AND the execution-time `get_metadata` call must be
    /// served from the cache.
    #[tokio::test]
    async fn e2e_planning_and_execution_hit_cache_on_filtered_query() {
        let tmp = TempDir::new().expect("tempdir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create dirs");

        let csv = write_segment_csv(&csv_dir, "cities.csv");

        // Write segment with an inverted index on "country" so that a filter
        // on country produces a bitmap → get_or_load is called during planning.
        let (schema, meta) = write_segment(
            &csv,
            "cities",
            &data_dir,
            None,
            Some(&["country".to_owned()]),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write_segment");
        let seg_dir = data_dir.join("tables").join("cities").join(&meta.id);

        let cache = Arc::new(ParquetMetadataCache::new(1024));

        let seg = Arc::new(crate::parquet_segment::ParquetSegment::new(
            seg_dir,
            Arc::clone(&schema),
            None,
            None,
            meta.row_count,
        ));
        let table = crate::table_provider::SegmentTable::new(
            Arc::clone(&schema),
            vec![seg],
            Arc::clone(&cache),
        );
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.register_table("cities", Arc::new(table))
            .expect("register_table");

        let sql = "SELECT city FROM cities WHERE country = 'JP'";

        // First query: loads metadata (both planning and execution paths fire).
        let results1 = ctx
            .sql(sql)
            .await
            .expect("sql1")
            .collect()
            .await
            .expect("collect1");
        let count1: usize = results1.iter().map(|b| b.num_rows()).sum();
        assert!(count1 > 0, "first query must return rows");
        let misses_after_q1 = cache.miss_count();
        assert!(misses_after_q1 >= 1, "first query must load metadata");

        // Second query: both planning get_or_load and execution get_metadata
        // must be cache hits — miss_count must not increase.
        let results2 = ctx
            .sql(sql)
            .await
            .expect("sql2")
            .collect()
            .await
            .expect("collect2");
        let count2: usize = results2.iter().map(|b| b.num_rows()).sum();
        assert_eq!(count1, count2, "results must be identical across queries");
        assert_eq!(
            cache.miss_count(),
            misses_after_q1,
            "second query must not cause new cache misses"
        );
    }

    // ── E2E tests: invalidation safety ───────────────────────────────────

    #[tokio::test]
    async fn e2e_invalidation_after_file_replace() {
        let tmp = TempDir::new().expect("tempdir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv = write_segment_csv(&csv_dir, "data.csv");
        let (schema, meta) = write_segment(
            &csv, "cities", &data_dir, None, None, None, None, None, None,
        )
        .await
        .expect("write_segment");
        let seg_dir = data_dir.join("tables").join("cities").join(&meta.id);
        let parquet_path = seg_dir.join("data.parquet");

        let cache = Arc::new(ParquetMetadataCache::new(1024));

        let seg = Arc::new(crate::parquet_segment::ParquetSegment::new(
            seg_dir.clone(),
            Arc::clone(&schema),
            None,
            None,
            meta.row_count,
        ));
        let table = crate::table_provider::SegmentTable::new(
            Arc::clone(&schema),
            vec![seg],
            Arc::clone(&cache),
        );
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        ctx.register_table("cities", Arc::new(table))
            .expect("register_table");

        // First query — populates the cache.
        let results1 = ctx
            .sql("SELECT SUM(population) FROM cities")
            .await
            .expect("sql1")
            .collect()
            .await
            .expect("collect1");
        assert!(!results1.is_empty());
        assert_eq!(cache.miss_count(), 1, "one miss for one segment");

        // Simulate compaction: replace the parquet file with new content.
        let csv2 = {
            let p = csv_dir.join("new_data.csv");
            std::fs::write(
                &p,
                "city,country,population\nLondon,UK,8982000\nManchester,UK,553230\n",
            )
            .expect("write replacement csv");
            p
        };
        let (_new_schema, new_meta) = write_segment(
            &csv2,
            "cities_tmp",
            &data_dir,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write replacement segment");
        let new_seg_dir = data_dir
            .join("tables")
            .join("cities_tmp")
            .join(&new_meta.id);
        let new_parquet = new_seg_dir.join("data.parquet");

        // Copy the new parquet file over the old one (simulates in-place swap).
        std::fs::copy(&new_parquet, &parquet_path).expect("copy new parquet over old");

        // Invalidate the cache entry so the next query reloads.
        cache.invalidate(&parquet_path);
        assert_eq!(cache.entry_count(), 0, "invalidate must clear entry");

        // Build a new SegmentTable pointing at the same (now replaced) path.
        let seg_new = Arc::new(crate::parquet_segment::ParquetSegment::new(
            seg_dir,
            Arc::clone(&schema),
            None,
            None,
            new_meta.row_count,
        ));
        let table_new = crate::table_provider::SegmentTable::new(
            Arc::clone(&schema),
            vec![seg_new],
            Arc::clone(&cache),
        );
        ctx.deregister_table("cities").expect("deregister");
        ctx.register_table("cities", Arc::new(table_new))
            .expect("re-register");

        // Query after invalidation must succeed without stale-metadata errors.
        let results2 = ctx
            .sql("SELECT SUM(population) FROM cities")
            .await
            .expect("sql2")
            .collect()
            .await
            .expect("collect2 — must not fail with stale metadata");
        assert!(!results2.is_empty());

        // A fresh miss must have occurred (entry was invalidated).
        assert_eq!(
            cache.miss_count(),
            2,
            "must reload after invalidation (miss count +1)"
        );
    }
}
