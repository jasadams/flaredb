use std::collections::{HashMap, VecDeque};
#[cfg(unix)]
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};

use crate::bloom_filter::BloomFilterSet;
use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerCacheReclaimer};
use crate::index_memory::{IndexAllocation, hash_slots, slots};
pub use crate::index_memory::{IndexHandle, LoadedIndex};
use crate::inverted_index::InvertedIndex;
use crate::range_bitmap::RangeBitmap;
use crate::star_tree::builder::StarTreeIndex;

// ─── CacheableIndex trait ──────────────────────────────────────────────

/// Trait for types that can be loaded from a file path and cached.
pub trait CacheableIndex: Send + Sync + 'static {
    /// Load the index from the file at `path`.
    fn load_from_path(path: &Path) -> Result<Self>
    where
        Self: Sized;

    /// Load with storage-owned admission and returned payload lifetime.
    ///
    /// # Errors
    /// Rejects a managed load when this type has no admitted decoder.
    fn load_admitted(
        path: &Path,
        pool: Option<Arc<SharedCacheMemoryPool>>,
    ) -> Result<LoadedIndex<Self>>
    where
        Self: Sized,
    {
        anyhow::ensure!(
            pool.is_none(),
            "{} has no admitted decoder",
            Self::cache_name()
        );
        Self::load_from_path(path).map(LoadedIndex::untracked)
    }

    /// Retire an idle lazy payload while a reader pins the index itself.
    fn reclaim_cached_payload(&self) -> bool {
        false
    }

    /// Estimated in-memory byte size for cache accounting.
    fn estimated_byte_size(&self) -> usize;

    /// Human-readable name for log messages (e.g., "star-tree", "inverted").
    fn cache_name() -> &'static str;
}

impl CacheableIndex for StarTreeIndex {
    fn load_admitted(
        path: &Path,
        pool: Option<Arc<SharedCacheMemoryPool>>,
    ) -> Result<LoadedIndex<Self>> {
        let mut allocation = IndexAllocation::new(pool)?;
        allocation
            .charge(std::mem::size_of::<LoadedIndex<Self>>() + 2 * std::mem::size_of::<usize>())?;
        let value = Self::read_admitted(path, &mut allocation)?;
        Ok(LoadedIndex::admitted(value, allocation))
    }

    fn load_from_path(path: &Path) -> Result<Self> {
        Self::read_from(path)
    }

    fn reclaim_cached_payload(&self) -> bool {
        self.metric_store.reclaim_cached_chunk()
    }

    fn estimated_byte_size(&self) -> usize {
        self.estimated_byte_size()
    }

    fn cache_name() -> &'static str {
        "star-tree"
    }
}

impl CacheableIndex for InvertedIndex {
    fn load_admitted(
        path: &Path,
        pool: Option<Arc<SharedCacheMemoryPool>>,
    ) -> Result<LoadedIndex<Self>> {
        let mut allocation = IndexAllocation::new(pool)?;
        allocation
            .charge(std::mem::size_of::<LoadedIndex<Self>>() + 2 * std::mem::size_of::<usize>())?;
        let value = Self::read_admitted(&mut std::fs::File::open(path)?, &mut allocation)?;
        Ok(LoadedIndex::admitted(value, allocation))
    }

    fn load_from_path(path: &Path) -> Result<Self> {
        let mut file = std::fs::File::open(path)
            .with_context(|| format!("failed to open inverted index: {}", path.display()))?;
        Self::read_from(&mut file)
    }

    fn estimated_byte_size(&self) -> usize {
        self.estimated_byte_size()
    }

    fn cache_name() -> &'static str {
        "inverted"
    }
}

impl CacheableIndex for RangeBitmap {
    fn load_admitted(
        path: &Path,
        pool: Option<Arc<SharedCacheMemoryPool>>,
    ) -> Result<LoadedIndex<Self>> {
        let mut allocation = IndexAllocation::new(pool)?;
        allocation
            .charge(std::mem::size_of::<LoadedIndex<Self>>() + 2 * std::mem::size_of::<usize>())?;
        let value = Self::deserialize_admitted(&mut std::fs::File::open(path)?, &mut allocation)?;
        Ok(LoadedIndex::admitted(value, allocation))
    }

    fn load_from_path(path: &Path) -> Result<Self> {
        let mut file = std::fs::File::open(path)
            .with_context(|| format!("failed to open range index: {}", path.display()))?;
        Self::deserialize(&mut file)
    }

    fn estimated_byte_size(&self) -> usize {
        self.estimated_byte_size()
    }

    fn cache_name() -> &'static str {
        "range"
    }
}

// ─── IndexLruCache<T> ──────────────────────────────────────────────────

/// Generic LRU cache for index types.
///
/// Indexes are loaded lazily on first query and evicted (least-recently-used
/// first) when the total byte budget is exceeded. Thread-safe via a `Mutex`
/// over the inner state. The lock is NOT held during disk I/O — cache misses
/// release the lock before loading, then re-acquire to insert (with
/// deduplication against concurrent loads of the same index).
///
/// When an index is evicted, the next query on the owning segment re-loads it
/// from disk (cache miss). Scan fallback only occurs when no index file exists
/// on disk.
pub struct IndexLruCache<T: CacheableIndex> {
    inner: Mutex<LruCacheInner<T>>,
    /// Count of disk loads (cache misses) since construction. A miss is any
    /// `get_or_load` call that read the index from disk rather than returning
    /// a resident `Arc`. Used to assert index-load behavior in tests (the
    /// CLAUDE.md query-path rule): a query that never touches a given index
    /// leaves this at its prior value, and a retained cache produces zero new
    /// misses on a repeated query.
    miss_count: AtomicU64,
    memory_pool: Mutex<Option<Arc<SharedCacheMemoryPool>>>,
}

struct LruCacheInner<T> {
    /// Cached indexes keyed by the absolute path of the index file.
    entries: HashMap<PathBuf, LruEntry<T>>,

    /// LRU ordering: the back of the deque is the most-recently-used entry.
    /// On access, the entry is moved to the back. On eviction, entries are
    /// removed from the front via `pop_front()` (O(1) with `VecDeque`).
    ///
    /// Note: `touch_access_order` still does a linear scan to find and
    /// remove the existing position before pushing to the back. A
    /// `LinkedHashMap` would make this O(1), but at typical cache sizes
    /// (tens of segments) the linear scan is acceptable.
    access_order: VecDeque<PathBuf>,

    /// Sum of `byte_size` across all cached entries.
    current_bytes: usize,

    /// Maximum total bytes allowed in the cache.
    max_bytes: usize,
    metadata: IndexAllocation,
}

struct LruEntry<T> {
    value: IndexHandle<T>,
    byte_size: usize,
    generation: IndexFileGeneration,
    _key_memory: IndexAllocation,
}

/// Identity of the immutable file backing a decoded index. Path reuse after
/// compaction or index rebuild must not reuse a previous row-position space.
#[derive(Clone, Debug, PartialEq, Eq)]
struct IndexFileGeneration {
    size: u64,
    modified: std::time::SystemTime,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
}

impl IndexFileGeneration {
    fn read(path: &Path) -> Result<Self> {
        let metadata = std::fs::metadata(path)
            .with_context(|| format!("read immutable index generation: {}", path.display()))?;
        Ok(Self {
            size: metadata.len(),
            modified: metadata.modified()?,
            #[cfg(unix)]
            device: metadata.dev(),
            #[cfg(unix)]
            inode: metadata.ino(),
        })
    }
}

impl<T: CacheableIndex> IndexLruCache<T> {
    /// Create a new cache with the given byte budget.
    ///
    /// A `max_bytes` of 0 means every load is a cache miss — the index is
    /// read from disk each time but still returned as an `Arc`.
    pub fn new(max_bytes: usize) -> Self {
        Self {
            inner: Mutex::new(LruCacheInner {
                entries: HashMap::new(),
                access_order: VecDeque::new(),
                current_bytes: 0,
                max_bytes,
                metadata: IndexAllocation::default(),
            }),
            miss_count: AtomicU64::new(0),
            memory_pool: Mutex::new(None),
        }
    }

    /// Return a cached index or load it from disk, evicting LRU entries as
    /// needed to stay within the byte budget.
    ///
    /// The returned `Arc<T>` is safe to hold across queries — it remains
    /// valid even if the cache evicts the entry later.
    ///
    /// Uses a two-phase approach to avoid holding the mutex during disk I/O:
    /// 1. Check cache under lock, return immediately on hit.
    /// 2. Drop lock, load from disk (potentially slow).
    /// 3. Re-acquire lock, check if another thread loaded it (dedup), insert.
    pub fn get_or_load(&self, idx_path: &Path) -> Result<IndexHandle<T>> {
        let cache_name = T::cache_name();

        // Profiling: timing fields are nanosecond-cheap and always computed;
        // emission is gated by the `query_profile` tracing target. Enable with
        // `RUST_LOG=query_profile=debug`.
        let t_lock = std::time::Instant::now();

        // Bind hits and loads to the selected immutable file generation.
        // Storage snapshot callers hold their replacement barrier across this
        // lookup; cache callers outside that barrier still reject raced fills.
        let generation = IndexFileGeneration::read(idx_path)?;

        // Phase 1: Check cache (fast path).
        {
            let mut inner = self
                .inner
                .lock()
                .map_err(|e| anyhow::anyhow!("{cache_name} index cache lock poisoned: {e}"))?;
            let lock_wait_us = t_lock.elapsed().as_micros();

            if let Some(entry) = inner.entries.get(idx_path)
                && entry.generation == generation
            {
                let arc = Arc::clone(&entry.value);
                touch_access_order(&mut inner.access_order, idx_path);
                drop(inner);
                tracing::debug!(
                    target: "query_profile",
                    cache = cache_name,
                    event = "hit",
                    lock_wait_us,
                    path = %idx_path.display(),
                    "index cache get_or_load",
                );
                return Ok(arc);
            }
            if inner.entries.contains_key(idx_path) {
                anyhow::ensure!(
                    IndexFileGeneration::read(idx_path)? == generation,
                    "{cache_name} index generation changed during cache lookup: {}",
                    idx_path.display()
                );
                remove_cached_entry(&mut inner, idx_path);
            }
        } // Lock dropped here.

        // Phase 2: Load from disk without holding the lock. This is the cache
        // miss — count it for index-load assertions in tests.
        self.miss_count.fetch_add(1, Ordering::Relaxed);
        let t_disk = std::time::Instant::now();
        let pool = self
            .memory_pool
            .lock()
            .map_err(|e| anyhow::anyhow!("index memory policy lock poisoned: {e}"))?
            .clone();
        let index = T::load_admitted(idx_path, pool).with_context(|| {
            format!("failed to load {cache_name} index: {}", idx_path.display())
        })?;
        let disk_load_us = t_disk.elapsed().as_micros();
        let byte_size = index.estimated_byte_size();
        let arc = Arc::new(index);
        tracing::debug!(
            target: "query_profile",
            cache = cache_name,
            event = "miss",
            disk_load_us,
            byte_size,
            path = %idx_path.display(),
            "index cache get_or_load",
        );

        self.insert_loaded(idx_path, generation, arc, byte_size)
    }

    fn insert_loaded(
        &self,
        idx_path: &Path,
        generation: IndexFileGeneration,
        arc: IndexHandle<T>,
        byte_size: usize,
    ) -> Result<IndexHandle<T>> {
        let cache_name = T::cache_name();
        // Revalidate before deduplication/admission. A slow old-generation
        // fill must never substitute its row IDs for a newer resident index.
        let current = IndexFileGeneration::read(idx_path)?;
        anyhow::ensure!(
            current == generation,
            "{cache_name} index generation changed during load: {}",
            idx_path.display()
        );
        // Phase 3: Re-acquire lock and insert (check for concurrent load).
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| anyhow::anyhow!("{cache_name} index cache lock poisoned: {e}"))?;

        // Check again under the cache lock before replacing an entry. A new
        // generation may have been admitted between our stat and this lock.
        anyhow::ensure!(
            IndexFileGeneration::read(idx_path)? == generation,
            "{cache_name} index generation changed before cache admission: {}",
            idx_path.display()
        );
        // Another thread may have loaded this exact generation while we read.
        if let Some(entry) = inner.entries.get(idx_path)
            && entry.generation == generation
        {
            let existing = Arc::clone(&entry.value);
            touch_access_order(&mut inner.access_order, idx_path);
            drop(inner);
            return Ok(existing);
        }
        remove_cached_entry(&mut inner, idx_path);

        // Evict LRU entries until there is room for the new entry.
        while inner.current_bytes + byte_size > inner.max_bytes && !inner.access_order.is_empty() {
            if let Some(evict_key) = inner.access_order.pop_front()
                && let Some(evicted) = inner.entries.remove(&evict_key)
            {
                inner.current_bytes -= evicted.byte_size;
                tracing::debug!(
                    path = %evict_key.display(),
                    freed_bytes = evicted.byte_size,
                    "evicted {cache_name} index from cache"
                );
            }
        }

        // Only insert if the entry fits within the budget (it may not if
        // the single entry exceeds max_bytes, e.g. max_bytes=0).
        if inner.current_bytes + byte_size <= inner.max_bytes {
            let key_memory = prepare_cache_entry(&mut inner, idx_path)?;
            inner.current_bytes += byte_size;
            inner.access_order.push_back(idx_path.to_path_buf());
            inner.entries.insert(
                idx_path.to_path_buf(),
                LruEntry {
                    value: Arc::clone(&arc),
                    byte_size,
                    generation,
                    _key_memory: key_memory,
                },
            );
        }
        drop(inner);

        Ok(arc)
    }

    /// Remove a cached entry, forcing re-load on next access.
    ///
    /// Called by the background indexer after rebuilding an index file
    /// to ensure queries pick up the new version.
    pub fn invalidate(&self, idx_path: &Path) {
        if let Ok(mut inner) = self.inner.lock() {
            remove_cached_entry(&mut inner, idx_path);
        }
    }

    /// Configure the worker policy before any index is loaded.
    ///
    /// # Errors
    /// Rejects late configuration or a poisoned cache lock.
    pub fn configure_memory(self: &Arc<Self>, pool: Arc<SharedCacheMemoryPool>) -> Result<()> {
        anyhow::ensure!(
            self.miss_count.load(Ordering::Relaxed) == 0,
            "index memory policy must be configured before loads"
        );
        self.inner
            .lock()
            .map_err(|e| anyhow::anyhow!("index cache lock poisoned: {e}"))?
            .metadata = IndexAllocation::new(Some(pool.clone()))?;
        let reclaimer: Arc<dyn WorkerCacheReclaimer> = self.clone();
        pool.register_cache_reclaimer(Arc::downgrade(&reclaimer));
        *self
            .memory_pool
            .lock()
            .map_err(|e| anyhow::anyhow!("index memory policy lock poisoned: {e}"))? = Some(pool);
        Ok(())
    }

    /// Resource owner for storage transfer scratch before index decoding.
    pub(crate) fn memory_pool(&self) -> Result<Option<Arc<SharedCacheMemoryPool>>> {
        Ok(self
            .memory_pool
            .lock()
            .map_err(|e| anyhow::anyhow!("index memory policy lock poisoned: {e}"))?
            .clone())
    }

    /// Total bytes currently used by cached indexes.
    pub fn current_bytes(&self) -> usize {
        self.inner.lock().map_or(0, |inner| inner.current_bytes)
    }

    /// Number of indexes currently in the cache.
    pub fn entry_count(&self) -> usize {
        self.inner.lock().map_or(0, |inner| inner.entries.len())
    }

    /// Total number of disk loads (cache misses) since construction.
    ///
    /// A miss is any `get_or_load` call that read the index from disk rather
    /// than returning a resident `Arc`. This is monotonic and never decreases.
    /// Used by index-path tests to assert that a query does NOT load a given
    /// index (count stays flat) and that a retained cache serves a repeated
    /// query without new disk loads (no new misses).
    pub fn miss_count(&self) -> u64 {
        self.miss_count.load(Ordering::Relaxed)
    }
}

fn prepare_cache_entry<T>(inner: &mut LruCacheInner<T>, path: &Path) -> Result<IndexAllocation> {
    let count = inner
        .entries
        .len()
        .checked_add(1)
        .context("index cache entry count overflow")?;
    let map_bytes = hash_slots(count, std::mem::size_of::<(PathBuf, LruEntry<T>)>())?;
    let deque_slots = count
        .checked_next_power_of_two()
        .context("index cache order capacity overflow")?
        .max(4);
    let order_bytes = slots(deque_slots, std::mem::size_of::<PathBuf>())?;
    let required = map_bytes
        .checked_add(order_bytes)
        .context("index cache metadata overflow")?;
    let old_bytes = inner.metadata.reserved_bytes();
    let _replacement = if required > old_bytes {
        inner.metadata.temporary(old_bytes)?
    } else {
        None
    };
    inner.metadata.resize(required.max(old_bytes))?;
    let mut key_memory = IndexAllocation::new(inner.metadata.pool().cloned())?;
    key_memory.charge(slots(path.as_os_str().as_encoded_bytes().len(), 2)?)?;
    inner.entries.try_reserve(1)?;
    inner.access_order.try_reserve(1)?;
    Ok(key_memory)
}

impl<T: CacheableIndex> WorkerCacheReclaimer for IndexLruCache<T> {
    fn reclaim_one(&self) -> bool {
        let Ok(mut inner) = self.inner.try_lock() else {
            return false;
        };
        let candidate = inner.access_order.iter().position(|path| {
            inner
                .entries
                .get(path)
                .is_some_and(|entry| Arc::strong_count(&entry.value) == 1)
        });
        let Some(position) = candidate else {
            return inner
                .entries
                .values()
                .any(|entry| entry.value.reclaim_cached_payload());
        };
        let Some(path) = inner.access_order.remove(position) else {
            return false;
        };
        if let Some(entry) = inner.entries.remove(&path) {
            inner.current_bytes -= entry.byte_size;
            true
        } else {
            false
        }
    }
}

/// Retire one generation while preserving resident-byte and LRU accounting.
fn remove_cached_entry<T>(inner: &mut LruCacheInner<T>, path: &Path) {
    if let Some(entry) = inner.entries.remove(path) {
        inner.current_bytes -= entry.byte_size;
        if let Some(position) = inner.access_order.iter().position(|key| key == path) {
            inner.access_order.remove(position);
        }
    }
}

/// Move `key` to the back of the access order deque (most recently used).
///
/// The linear scan via `position()` is O(n) but acceptable at typical cache
/// sizes (tens of segments). A `LinkedHashMap` would make this O(1) if
/// cache sizes grow significantly.
fn touch_access_order(order: &mut VecDeque<PathBuf>, key: &Path) {
    if let Some(pos) = order.iter().position(|p| p == key) {
        order.remove(pos);
    }
    order.push_back(key.to_path_buf());
}

impl<T: CacheableIndex> std::fmt::Debug for IndexLruCache<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (entries, bytes, max) = self.inner.lock().map_or((0, 0, 0), |inner| {
            (inner.entries.len(), inner.current_bytes, inner.max_bytes)
        });
        f.debug_struct("IndexLruCache")
            .field("type", &T::cache_name())
            .field("entries", &entries)
            .field("current_bytes", &bytes)
            .field("max_bytes", &max)
            .field("miss_count", &self.miss_count.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

// ─── Type aliases ──────────────────────────────────────────────────────

/// Shared LRU cache for star-tree indexes across all segments.
pub type StarTreeIndexCache = IndexLruCache<StarTreeIndex>;

/// Shared LRU cache for inverted indexes across all segments.
pub type InvertedIndexCache = IndexLruCache<InvertedIndex>;

/// Shared LRU cache for bloom filters across all segments.
pub type BloomFilterCache = IndexLruCache<BloomFilterSet>;

/// Shared LRU cache for range indexes across all segments.
pub type RangeIndexCache = IndexLruCache<RangeBitmap>;

// ─── Tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tempfile::TempDir;

    use super::*;
    use crate::segment::build_star_tree_for_segment;
    use crate::segment::write_segment;
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
    use crate::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;

    fn test_star_tree_config() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "population".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 1,
        }
    }

    fn write_test_csv(dir: &std::path::Path) -> std::path::PathBuf {
        let csv_path = dir.join("cities.csv");
        std::fs::write(
            &csv_path,
            "city,country,population\n\
             NYC,US,8000000\n\
             LA,US,4000000\n\
             Chicago,US,2700000\n\
             Berlin,DE,3700000\n\
             Munich,DE,1500000\n\
             Tokyo,JP,14000000\n",
        )
        .expect("write CSV");
        csv_path
    }

    /// Set up a segment directory with a Parquet file and a star-tree index.
    /// Returns (tmp_dir_guard, index_file_path).
    async fn setup_indexed_segment() -> (TempDir, PathBuf) {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = write_test_csv(&csv_dir);

        let (_schema, seg_meta) = write_segment(
            &csv_path, "cities", &data_dir, None, None, None, None, None, None,
        )
        .await
        .expect("write_segment should succeed");

        let segment_dir = data_dir.join("tables").join("cities").join(&seg_meta.id);

        let config = test_star_tree_config();
        build_star_tree_for_segment(&segment_dir, &config, None)
            .await
            .expect("build star-tree should succeed");

        let idx_path = segment_dir.join(STAR_TREE_INDEX_FILENAME);
        assert!(idx_path.exists(), "star-tree index file should exist");

        (tmp, idx_path)
    }

    /// Exercise the identical generation checks used by every cache adapter,
    /// including an old fill finishing after a newer generation was admitted.
    fn replace_warm_generation<T: CacheableIndex>(
        path: &Path,
        replacement: &Path,
    ) -> (IndexHandle<T>, IndexHandle<T>) {
        let cache = IndexLruCache::<T>::new(usize::MAX);
        let generation = IndexFileGeneration::read(path).expect("original generation");
        let original = cache.get_or_load(path).expect("warm original");
        let original_bytes = original.estimated_byte_size();
        // Preserve mtime deliberately: Unix inode identity detects replacement
        // even when a rebuilt sidecar retains its predecessor's timestamp.
        std::fs::File::open(replacement)
            .expect("replacement file")
            .set_times(std::fs::FileTimes::new().set_modified(generation.modified))
            .expect("preserve timestamp");
        let retired = path.with_extension("retired");
        std::fs::rename(path, &retired).expect("retire original filename");
        std::fs::rename(replacement, path).expect("publish replacement at same path");
        let current = cache
            .get_or_load(path)
            .expect("load replacement generation");
        assert!(
            !Arc::ptr_eq(&original, &current),
            "same path cannot return old generation"
        );
        assert_eq!(cache.entry_count(), 1);
        assert_eq!(cache.current_bytes(), current.estimated_byte_size());
        assert_eq!(cache.miss_count(), 2);
        assert!(
            cache
                .insert_loaded(path, generation, Arc::clone(&original), original_bytes)
                .is_err(),
            "late old fill cannot replace the new resident generation"
        );
        assert!(Arc::ptr_eq(
            &current,
            &cache.get_or_load(path).expect("new generation cache hit")
        ));
        assert_eq!(
            cache.miss_count(),
            2,
            "rejected old fill leaves newer cache entry resident"
        );
        std::fs::remove_file(retired).expect("unlink original file");
        (original, current)
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_same_path_rebuild_reloads_generation_and_keeps_old_lazy_arc_valid() {
        let (_old_root, path) = setup_indexed_segment().await;
        let (_new_root, replacement) = setup_indexed_segment_alt().await;
        let (original, current) = replace_warm_generation::<StarTreeIndex>(&path, &replacement);
        assert!(original.dictionaries[0].encode("US").is_some());
        assert!(current.dictionaries[0].encode("US").is_none());
        assert!(current.dictionaries[0].encode("FR").is_some());
        assert!(
            !original
                .metric_store
                .get_chunk(0, 0)
                .expect("old lazy metrics survive unlink")
                .is_empty()
        );
    }

    fn string_batch(values: Vec<&str>) -> datafusion::arrow::record_batch::RecordBatch {
        use datafusion::arrow::array::StringArray;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        datafusion::arrow::record_batch::RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from(values))],
        )
        .expect("index fixture batch")
    }

    #[test]
    fn managed_inverted_reader_keeps_charge_after_eviction_until_last_reader() {
        let root = TempDir::new().expect("fixture directory");
        let path = root.path().join("inverted.idx");
        let index = InvertedIndex::build(&[string_batch(vec!["a", "b", "a"])], &["key".to_owned()])
            .expect("build fixture");
        index
            .write_to(&mut std::fs::File::create(&path).expect("create index"))
            .expect("write fixture");
        let pool = Arc::new(SharedCacheMemoryPool::new(2 * 1024 * 1024));
        let cache = Arc::new(InvertedIndexCache::new(1024 * 1024));
        cache
            .configure_memory(pool.clone())
            .expect("configure worker");
        let reader = cache.get_or_load(&path).expect("admitted load");
        let charge = reader.reserved_bytes();
        assert!(charge > 0);
        assert_eq!(reader.lookup("key", "a").expect("index result").len(), 2);
        cache.invalidate(&path);
        drop(cache);
        assert_eq!(pool.snapshot().metadata_bytes, charge);
        assert!(
            reader
                .lookup("key", "b")
                .expect("pinned index result")
                .contains(1)
        );
        drop(reader);
        assert_eq!(pool.snapshot().metadata_bytes, 0);
    }

    #[test]
    fn managed_reader_rejects_huge_header_before_payload_read_and_releases_charge() {
        let root = TempDir::new().expect("fixture directory");
        let path = root.path().join("inverted.idx");
        let mut wire = b"FLIDX\x01".to_vec();
        wire.extend_from_slice(&u32::MAX.to_le_bytes());
        std::fs::write(&path, wire).expect("write malformed header");
        let pool = Arc::new(SharedCacheMemoryPool::new(1024));
        let cache = Arc::new(InvertedIndexCache::new(1024));
        cache
            .configure_memory(pool.clone())
            .expect("configure worker");
        let error = cache
            .get_or_load(&path)
            .expect_err("header allocation must be denied");
        assert!(error.chain().any(|cause| matches!(
            cause.downcast_ref::<datafusion::common::DataFusionError>(),
            Some(datafusion::common::DataFusionError::ResourcesExhausted(_))
        )));
        assert_eq!(pool.snapshot().metadata_bytes, 0);
    }

    #[test]
    fn pressure_reclaims_idle_index_and_preserves_pinned_reader() {
        let root = TempDir::new().expect("fixture directory");
        let pool = Arc::new(SharedCacheMemoryPool::new(2 * 1024 * 1024));
        let cache = Arc::new(InvertedIndexCache::new(1024 * 1024));
        cache
            .configure_memory(pool.clone())
            .expect("configure worker");
        let mut paths = Vec::new();
        for number in 0..2 {
            let path = root.path().join(format!("{number}.idx"));
            let index = InvertedIndex::build(&[string_batch(vec!["a", "b"])], &["key".to_owned()])
                .expect("index fixture");
            index
                .write_to(&mut std::fs::File::create(&path).expect("create index"))
                .expect("write index");
            paths.push(path);
        }
        let pinned = cache.get_or_load(&paths[0]).expect("pinned load");
        drop(cache.get_or_load(&paths[1]).expect("idle load"));
        let before = pool.snapshot().metadata_bytes;
        assert!(cache.reclaim_one());
        assert!(pool.snapshot().metadata_bytes < before);
        assert_eq!(cache.entry_count(), 1);
        assert!(!cache.reclaim_one());
        assert!(
            pinned
                .lookup("key", "a")
                .expect("pinned indexed result")
                .contains(0)
        );
        assert_eq!(cache.miss_count(), 2);
        drop(pinned);
        assert!(cache.reclaim_one());
        drop(cache);
        assert_eq!(pool.snapshot().metadata_bytes, 0);
    }

    #[cfg(unix)]
    #[test]
    fn inverted_same_path_rebuild_refreshes_row_ids_while_old_arc_remains_valid() {
        let root = TempDir::new().expect("fixture root");
        let path = root.path().join("inverted.idx");
        let replacement = root.path().join("replacement.idx");
        for (file, values) in [
            (&path, vec!["old", "new", "old"]),
            (&replacement, vec!["new", "old", "new"]),
        ] {
            let index = InvertedIndex::build(&[string_batch(values)], &["key".to_owned()])
                .expect("build inverted index");
            index
                .write_to(&mut std::fs::File::create(file).expect("sidecar file"))
                .expect("write inverted index");
        }
        let (original, current) = replace_warm_generation::<InvertedIndex>(&path, &replacement);
        assert_eq!(
            original
                .lookup("key", "old")
                .expect("old row IDs")
                .iter()
                .collect::<Vec<_>>(),
            vec![0, 2]
        );
        assert_eq!(
            current
                .lookup("key", "old")
                .expect("new row IDs")
                .iter()
                .collect::<Vec<_>>(),
            vec![1]
        );
    }

    #[cfg(unix)]
    #[test]
    fn range_same_path_rebuild_refreshes_row_ids_while_old_arc_remains_valid() {
        let root = TempDir::new().expect("fixture root");
        let path = root.path().join("range.idx");
        let replacement = root.path().join("replacement.idx");
        for (file, values) in [(&path, [0, 1, 0]), (&replacement, [1, 0, 1])] {
            let mut builder = crate::range_bitmap::RangeBitmapBuilder::new(1);
            for value in values {
                builder.add(value);
            }
            builder
                .build()
                .serialize(&mut std::fs::File::create(file).expect("sidecar file"))
                .expect("write range index");
        }
        let (original, current) = replace_warm_generation::<RangeBitmap>(&path, &replacement);
        assert_eq!(original.eq(0).iter().collect::<Vec<_>>(), vec![0, 2]);
        assert_eq!(current.eq(0).iter().collect::<Vec<_>>(), vec![1]);
    }

    #[cfg(unix)]
    #[test]
    fn bloom_same_path_rebuild_refreshes_filters_while_old_arc_remains_valid() {
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;
        let root = TempDir::new().expect("fixture root");
        let path = root.path().join("data.parquet");
        let replacement = root.path().join("replacement.parquet");
        for (file, value) in [(&path, "old"), (&replacement, "new")] {
            let batch = string_batch(vec![value; 3]);
            let properties = WriterProperties::builder()
                .set_bloom_filter_enabled(true)
                .build();
            let mut writer = ArrowWriter::try_new(
                std::fs::File::create(file).expect("parquet file"),
                batch.schema(),
                Some(properties),
            )
            .expect("parquet writer");
            writer.write(&batch).expect("write batch");
            writer.close().expect("close parquet");
        }
        let (original, current) = replace_warm_generation::<BloomFilterSet>(&path, &replacement);
        assert!(!original.is_absent("key", b"old"));
        assert!(original.is_absent("key", b"new"));
        assert!(!current.is_absent("key", b"new"));
        assert!(current.is_absent("key", b"old"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cache_loads_on_first_access() {
        let (_tmp, idx_path) = setup_indexed_segment().await;

        let cache = StarTreeIndexCache::new(100 * 1024 * 1024); // 100 MB budget
        assert_eq!(cache.entry_count(), 0, "cache should start empty");

        let index = cache
            .get_or_load(&idx_path)
            .expect("get_or_load should succeed");

        assert_eq!(cache.entry_count(), 1, "cache should have one entry");
        assert!(
            cache.current_bytes() > 0,
            "cache should track non-zero bytes"
        );
        assert!(
            !index.nodes.is_empty(),
            "loaded index should have tree nodes"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cache_returns_same_arc_on_second_access() {
        let (_tmp, idx_path) = setup_indexed_segment().await;

        let cache = StarTreeIndexCache::new(100 * 1024 * 1024);

        let first = cache
            .get_or_load(&idx_path)
            .expect("first load should succeed");
        let second = cache
            .get_or_load(&idx_path)
            .expect("second load should succeed");

        assert!(
            Arc::ptr_eq(&first, &second),
            "second access should return the same Arc (cache hit)"
        );
        assert_eq!(
            cache.entry_count(),
            1,
            "cache should still have just one entry"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn estimated_byte_size_reflects_lazy_model() {
        // With the lazy chunked format (v4), the estimated in-memory size
        // reflects only the resident data: tree nodes, bit-packed dimension
        // columns, chunk directories, chunk cache budget (1 MB), and
        // dictionaries. The full metric data lives on disk and is NOT
        // counted in the estimate.
        //
        // The estimate will be dominated by the 1 MB chunk cache budget for
        // small indexes, and by tree + dim data for large indexes.
        use std::fmt::Write as _;

        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("csv dir");

        let mut csv = String::from("city,country,population\n");
        for i in 0..10_000 {
            let _ = writeln!(csv, "city{i},C{},{}", i % 200, 1000 + i);
        }
        let csv_path = csv_dir.join("cities.csv");
        std::fs::write(&csv_path, csv).expect("write csv");

        let (_schema, seg_meta) = write_segment(
            &csv_path, "cities", &data_dir, None, None, None, None, None, None,
        )
        .await
        .expect("write_segment should succeed");
        let segment_dir = data_dir.join("tables").join("cities").join(&seg_meta.id);

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
                MetricAggregation {
                    column: "city".to_owned(),
                    functions: vec![AggregationFunction::DistinctCountHll],
                },
            ],
            max_leaf_records: 10,
        };
        build_star_tree_for_segment(&segment_dir, &config, None)
            .await
            .expect("build star-tree should succeed");

        let idx_path = segment_dir.join(STAR_TREE_INDEX_FILENAME);

        let cache = StarTreeIndexCache::new(usize::MAX);
        cache.get_or_load(&idx_path).expect("load should succeed");
        let estimated = cache.current_bytes();

        assert!(estimated > 0, "estimate must be non-zero");

        // The estimate should be modest: tree nodes + bit-packed dims +
        // chunk directories + 1 MB cache budget + dict overhead. For this
        // test data, the on-disk size is ~30KB and the in-memory resident
        // size is dominated by the 1 MB chunk cache budget, so the estimate
        // should be roughly 1-2 MB.
        let max_reasonable = 3 * 1024 * 1024; // 3 MB
        assert!(
            estimated <= max_reasonable,
            "estimated in-memory size {estimated} should be <= {max_reasonable} \
             (lazy model: tree + dims + cache budget, not full metric data)",
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn eviction_under_budget() {
        let (_tmp, idx_path) = setup_indexed_segment().await;

        // First load to determine actual byte size.
        let probe_cache = StarTreeIndexCache::new(usize::MAX);
        probe_cache
            .get_or_load(&idx_path)
            .expect("probe load should succeed");
        let single_index_bytes = probe_cache.current_bytes();
        assert!(
            single_index_bytes > 0,
            "index should have non-zero byte size"
        );

        // Create a cache that can hold exactly one index.
        // Loading the same path twice won't trigger eviction (same key),
        // so we verify by checking the budget is respected.
        let tiny_cache = StarTreeIndexCache::new(single_index_bytes);
        let loaded = tiny_cache
            .get_or_load(&idx_path)
            .expect("load should succeed");
        assert_eq!(tiny_cache.entry_count(), 1, "cache should hold one entry");
        assert!(!loaded.nodes.is_empty(), "loaded index should be valid");
    }

    /// Write a different CSV so `write_segment` produces a distinct segment
    /// directory (different table name) with its own star-tree index file.
    fn write_test_csv_alt(dir: &std::path::Path) -> std::path::PathBuf {
        let csv_path = dir.join("countries.csv");
        std::fs::write(
            &csv_path,
            "city,country,population\n\
             Paris,FR,2200000\n\
             Lyon,FR,500000\n\
             Madrid,ES,3200000\n\
             Barcelona,ES,1600000\n",
        )
        .expect("write CSV alt");
        csv_path
    }

    /// Set up a second, distinct segment directory with a Parquet file and
    /// a star-tree index. Uses a different table name so the index file path
    /// is different from `setup_indexed_segment()`.
    async fn setup_indexed_segment_alt() -> (TempDir, PathBuf) {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = write_test_csv_alt(&csv_dir);

        let (_schema, seg_meta) = write_segment(
            &csv_path,
            "countries",
            &data_dir,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write_segment should succeed");

        let segment_dir = data_dir.join("tables").join("countries").join(&seg_meta.id);

        let config = test_star_tree_config();
        build_star_tree_for_segment(&segment_dir, &config, None)
            .await
            .expect("build star-tree should succeed");

        let idx_path = segment_dir.join(STAR_TREE_INDEX_FILENAME);
        assert!(idx_path.exists(), "star-tree index file should exist");

        (tmp, idx_path)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn eviction_cross_entry_evicts_first_when_second_loaded() {
        let (_tmp_a, idx_path_a) = setup_indexed_segment().await;
        let (_tmp_b, idx_path_b) = setup_indexed_segment_alt().await;

        // Probe to determine index byte sizes.
        let probe_cache = StarTreeIndexCache::new(usize::MAX);
        probe_cache
            .get_or_load(&idx_path_a)
            .expect("probe load A should succeed");
        let size_a = probe_cache.current_bytes();

        probe_cache
            .get_or_load(&idx_path_b)
            .expect("probe load B should succeed");
        let size_b = probe_cache.current_bytes() - size_a;

        assert!(size_a > 0, "index A should have non-zero byte size");
        assert!(size_b > 0, "index B should have non-zero byte size");

        // Create a cache sized to hold only one index (the larger of the
        // two, so whichever is loaded second will fit but NOT both).
        let max_bytes = std::cmp::max(size_a, size_b);
        let cache = StarTreeIndexCache::new(max_bytes);

        // Load first index.
        let first = cache
            .get_or_load(&idx_path_a)
            .expect("load A should succeed");
        assert_eq!(
            cache.entry_count(),
            1,
            "cache should have one entry after A"
        );
        assert!(!first.nodes.is_empty(), "index A should be valid");

        // Load second index — should evict the first.
        let second = cache
            .get_or_load(&idx_path_b)
            .expect("load B should succeed");
        assert_eq!(
            cache.entry_count(),
            1,
            "cache should still have exactly one entry after eviction"
        );
        assert!(!second.nodes.is_empty(), "index B should be valid");

        // The surviving entry should be the second index (B), not the first.
        let reloaded_b = cache
            .get_or_load(&idx_path_b)
            .expect("reload B should succeed");
        assert!(
            Arc::ptr_eq(&second, &reloaded_b),
            "B should still be in cache (not re-loaded from disk)"
        );

        // Loading A again should require a disk load (not a cache hit).
        let reloaded_a = cache
            .get_or_load(&idx_path_a)
            .expect("reload A should succeed");
        assert!(
            !Arc::ptr_eq(&first, &reloaded_a),
            "A was evicted and re-loaded, so it should be a different Arc"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn startup_does_not_load_indexes() {
        let (_tmp, idx_path) = setup_indexed_segment().await;
        let segment_dir = idx_path.parent().expect("idx_path should have parent");

        let cache = Arc::new(StarTreeIndexCache::new(100 * 1024 * 1024));

        // Create a ParquetSegment with the cache — should NOT load the index.
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::empty());
        let config = test_star_tree_config();
        let _segment = crate::parquet_segment::ParquetSegment::with_index_cache(
            segment_dir.to_path_buf(),
            schema,
            Some(config),
            None,
            None,
            0,
            Arc::clone(&cache),
            None,
            None,
            None,
        );

        assert_eq!(
            cache.entry_count(),
            0,
            "creating a segment with cache should NOT eagerly load the index"
        );
        assert_eq!(
            cache.current_bytes(),
            0,
            "no bytes should be used before any query"
        );
    }

    // ─── InvertedIndexCache tests ──────────────────────────────────────

    use crate::inverted_index::INVERTED_INDEX_FILENAME;

    /// Set up a segment directory with a Parquet file and an inverted index.
    /// Returns (tmp_dir_guard, inverted_index_file_path).
    async fn setup_inverted_indexed_segment() -> (TempDir, PathBuf) {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = write_test_csv(&csv_dir);

        let (_schema, seg_meta) = write_segment(
            &csv_path,
            "cities",
            &data_dir,
            None,
            Some(&["city".to_owned(), "country".to_owned()]),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write_segment with inverted index should succeed");

        let segment_dir = data_dir.join("tables").join("cities").join(&seg_meta.id);
        let idx_path = segment_dir.join(INVERTED_INDEX_FILENAME);
        assert!(idx_path.exists(), "inverted index file should exist");

        (tmp, idx_path)
    }

    /// Set up a second, distinct segment with an inverted index (different
    /// table name) so the index file path is different.
    async fn setup_inverted_indexed_segment_alt() -> (TempDir, PathBuf) {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = write_test_csv_alt(&csv_dir);

        let (_schema, seg_meta) = write_segment(
            &csv_path,
            "countries",
            &data_dir,
            None,
            Some(&["city".to_owned(), "country".to_owned()]),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write_segment with inverted index should succeed");

        let segment_dir = data_dir.join("tables").join("countries").join(&seg_meta.id);
        let idx_path = segment_dir.join(INVERTED_INDEX_FILENAME);
        assert!(idx_path.exists(), "inverted index file should exist");

        (tmp, idx_path)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn inverted_cache_loads_on_first_access() {
        let (_tmp, idx_path) = setup_inverted_indexed_segment().await;

        let cache = InvertedIndexCache::new(100 * 1024 * 1024); // 100 MB budget
        assert_eq!(cache.entry_count(), 0, "cache should start empty");

        let index = cache
            .get_or_load(&idx_path)
            .expect("get_or_load should succeed");

        assert_eq!(cache.entry_count(), 1, "cache should have one entry");
        assert!(
            cache.current_bytes() > 0,
            "cache should track non-zero bytes"
        );
        // Verify the loaded index has content — the CSV has city and country columns.
        assert!(
            index.lookup("city", "NYC").is_some(),
            "loaded inverted index should have city=NYC"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn inverted_cache_returns_same_arc_on_second_access() {
        let (_tmp, idx_path) = setup_inverted_indexed_segment().await;

        let cache = InvertedIndexCache::new(100 * 1024 * 1024);

        let first = cache
            .get_or_load(&idx_path)
            .expect("first load should succeed");
        let second = cache
            .get_or_load(&idx_path)
            .expect("second load should succeed");

        assert!(
            Arc::ptr_eq(&first, &second),
            "second access should return the same Arc (cache hit)"
        );
        assert_eq!(
            cache.entry_count(),
            1,
            "cache should still have just one entry"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn inverted_cache_evicts_under_budget() {
        let (_tmp_a, idx_path_a) = setup_inverted_indexed_segment().await;
        let (_tmp_b, idx_path_b) = setup_inverted_indexed_segment_alt().await;

        // Probe to determine index byte sizes.
        let probe_cache = InvertedIndexCache::new(usize::MAX);
        probe_cache
            .get_or_load(&idx_path_a)
            .expect("probe load A should succeed");
        let size_a = probe_cache.current_bytes();

        probe_cache
            .get_or_load(&idx_path_b)
            .expect("probe load B should succeed");
        let size_b = probe_cache.current_bytes() - size_a;

        assert!(size_a > 0, "index A should have non-zero byte size");
        assert!(size_b > 0, "index B should have non-zero byte size");

        // Create a cache sized to hold only one index (the larger of the
        // two, so whichever is loaded second will fit but NOT both).
        let max_bytes = std::cmp::max(size_a, size_b);
        let cache = InvertedIndexCache::new(max_bytes);

        // Load first index.
        let first = cache
            .get_or_load(&idx_path_a)
            .expect("load A should succeed");
        assert_eq!(
            cache.entry_count(),
            1,
            "cache should have one entry after A"
        );
        assert!(
            first.lookup("city", "NYC").is_some(),
            "index A should be valid"
        );

        // Load second index — should evict the first.
        let second = cache
            .get_or_load(&idx_path_b)
            .expect("load B should succeed");
        assert_eq!(
            cache.entry_count(),
            1,
            "cache should still have exactly one entry after eviction"
        );
        assert!(
            second.lookup("city", "Paris").is_some(),
            "index B should be valid"
        );

        // The surviving entry should be the second index (B), not the first.
        let reloaded_b = cache
            .get_or_load(&idx_path_b)
            .expect("reload B should succeed");
        assert!(
            Arc::ptr_eq(&second, &reloaded_b),
            "B should still be in cache (not re-loaded from disk)"
        );

        // Loading A again should require a disk load (not a cache hit).
        let reloaded_a = cache
            .get_or_load(&idx_path_a)
            .expect("reload A should succeed");
        assert!(
            !Arc::ptr_eq(&first, &reloaded_a),
            "A was evicted and re-loaded, so it should be a different Arc"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn inverted_cache_zero_budget_still_returns() {
        let (_tmp, idx_path) = setup_inverted_indexed_segment().await;

        let cache = InvertedIndexCache::new(0);

        // Even with a zero budget, the index should be loaded and returned.
        let index = cache
            .get_or_load(&idx_path)
            .expect("get_or_load with zero budget should succeed");

        assert!(
            index.lookup("city", "NYC").is_some(),
            "loaded index should be usable even with zero-budget cache"
        );
        assert_eq!(
            cache.entry_count(),
            0,
            "zero-budget cache should not retain entries"
        );
        assert_eq!(
            cache.current_bytes(),
            0,
            "zero-budget cache should have zero bytes used"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn invalidate_removes_cached_entry() {
        let (_tmp, idx_path) = setup_indexed_segment().await;

        let cache = StarTreeIndexCache::new(100 * 1024 * 1024);

        let first = cache
            .get_or_load(&idx_path)
            .expect("first load should succeed");
        assert_eq!(cache.entry_count(), 1);
        assert!(cache.current_bytes() > 0);

        // Invalidate the entry.
        cache.invalidate(&idx_path);

        assert_eq!(
            cache.entry_count(),
            0,
            "cache should be empty after invalidation"
        );
        assert_eq!(
            cache.current_bytes(),
            0,
            "bytes should be zero after invalidation"
        );

        // Re-load should give a different Arc (disk re-read).
        let second = cache
            .get_or_load(&idx_path)
            .expect("reload after invalidation should succeed");
        assert!(
            !Arc::ptr_eq(&first, &second),
            "re-loaded index should be a new Arc after invalidation"
        );
        assert_eq!(cache.entry_count(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn invalidate_noop_for_missing_key() {
        let cache = StarTreeIndexCache::new(100 * 1024 * 1024);

        // Invalidating a key that was never cached should not panic.
        cache.invalidate(Path::new("/nonexistent/path/star_tree.idx"));

        assert_eq!(cache.entry_count(), 0);
        assert_eq!(cache.current_bytes(), 0);
    }
}
