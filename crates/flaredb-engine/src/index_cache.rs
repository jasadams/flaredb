use std::collections::{BTreeMap, HashMap};
use std::io::BufReader;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};

use crate::bloom_filter::BloomFilterSet;
use crate::inverted_index::InvertedDirectory;
use crate::range_bitmap::RangeBitmap;
use crate::star_tree::builder::StarTreeIndex;

// ─── CacheableIndex trait ──────────────────────────────────────────────

/// Trait for types that can be loaded from a file path and cached.
pub trait CacheableIndex: Send + Sync + 'static {
    /// Load the index from the file at `path`.
    fn load_from_path(path: &Path) -> Result<Self>
    where
        Self: Sized;

    /// Estimated in-memory byte size for cache accounting.
    fn estimated_byte_size(&self) -> usize;

    /// Human-readable name for log messages (e.g., "star-tree", "inverted").
    fn cache_name() -> &'static str;
}

impl CacheableIndex for StarTreeIndex {
    fn load_from_path(path: &Path) -> Result<Self> {
        Self::read_from(path)
    }

    fn estimated_byte_size(&self) -> usize {
        self.estimated_byte_size()
    }

    fn cache_name() -> &'static str {
        "star-tree"
    }
}

impl CacheableIndex for InvertedDirectory {
    fn load_from_path(path: &Path) -> Result<Self> {
        let file = std::fs::File::open(path)
            .with_context(|| format!("failed to open inverted index: {}", path.display()))?;
        Self::read(&file)
    }

    fn estimated_byte_size(&self) -> usize {
        self.estimated_byte_size()
    }

    fn cache_name() -> &'static str {
        "inverted"
    }
}

impl CacheableIndex for RangeBitmap {
    fn load_from_path(path: &Path) -> Result<Self> {
        let file = std::fs::File::open(path)
            .with_context(|| format!("failed to open range index: {}", path.display()))?;
        // Parsed a few bytes at a time, so unbuffered it is a system call each.
        Self::deserialize(&mut BufReader::new(file))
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
    /// `get_or_load` or `get_or_load_open` call that read the index from disk
    /// rather than returning a resident `Arc`. Used to assert index-load behavior in tests (the
    /// CLAUDE.md query-path rule): a query that never touches a given index
    /// leaves this at its prior value, and a retained cache produces zero new
    /// misses on a repeated query.
    miss_count: AtomicU64,
}

struct LruCacheInner<T> {
    /// Cached indexes keyed by the absolute path of the index file.
    entries: HashMap<PathBuf, LruEntry<T>>,

    /// LRU ordering: every entry's path under the number of its latest use, so
    /// the first is the least recently used. No operation walks the entries.
    access_order: BTreeMap<u64, PathBuf>,

    /// The number the next use takes. Never reused.
    next_use: u64,

    /// Sum of `byte_size` across all cached entries.
    current_bytes: usize,

    /// Maximum total bytes allowed in the cache.
    max_bytes: usize,
}

struct LruEntry<T> {
    value: Arc<T>,
    byte_size: usize,
    /// The local file the value was decoded from. `None` for a value read from
    /// an immutable object, whose key names its one version.
    generation: Option<IndexFileGeneration>,
    /// This entry's place in `access_order`.
    last_use: u64,
}

/// Identity of the immutable file backing a decoded index. Path reuse after
/// an index rebuild must not reuse a previous row-position space.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IndexFileGeneration {
    size: u64,
    modified: std::time::SystemTime,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
}

impl IndexFileGeneration {
    pub(crate) fn read(path: &Path) -> Result<Self> {
        let metadata = std::fs::metadata(path)
            .with_context(|| format!("read immutable index generation: {}", path.display()))?;
        Self::of(&metadata)
    }

    /// The identity `metadata` describes; of an open file, the one it holds.
    pub(crate) fn of(metadata: &std::fs::Metadata) -> Result<Self> {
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
                access_order: BTreeMap::new(),
                next_use: 0,
                current_bytes: 0,
                max_bytes,
            }),
            miss_count: AtomicU64::new(0),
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
    pub fn get_or_load(&self, idx_path: &Path) -> Result<Arc<T>> {
        let cache_name = T::cache_name();

        // Bind hits and loads to the selected immutable file generation.
        // Storage snapshot callers hold their replacement barrier across this
        // lookup; cache callers outside that barrier still reject raced fills.
        let generation = IndexFileGeneration::read(idx_path)?;

        // Phase 1: Check cache (fast path).
        if let Some(value) = self.cached(idx_path, &generation)? {
            return Ok(value);
        }
        {
            let mut inner = self.lock()?;
            if inner
                .entries
                .get(idx_path)
                .is_some_and(|entry| entry.generation.as_ref() != Some(&generation))
            {
                anyhow::ensure!(
                    IndexFileGeneration::read(idx_path)? == generation,
                    "{cache_name} index generation changed during cache lookup: {}",
                    idx_path.display()
                );
                inner.remove(idx_path);
            }
        } // Lock dropped here.

        // Phase 2: Load from disk without holding the lock.
        let (value, byte_size) = self.load_missed(idx_path, || {
            T::load_from_path(idx_path).with_context(|| {
                format!("failed to load {cache_name} index: {}", idx_path.display())
            })
        })?;

        self.insert_loaded(idx_path, generation, value, byte_size)
    }

    /// [`Self::get_or_load`] for a caller that holds the file open: the cached
    /// value is used only if it was read from that `generation`, and `load`
    /// reads it from the caller's handle, so the two cannot differ.
    pub(crate) fn get_or_load_open(
        &self,
        idx_path: &Path,
        generation: IndexFileGeneration,
        load: impl FnOnce() -> Result<T>,
    ) -> Result<Arc<T>> {
        if let Some(value) = self.cached(idx_path, &generation)? {
            return Ok(value);
        }
        let (value, byte_size) = self.load_missed(idx_path, load)?;
        admit(
            &mut *self.lock()?,
            idx_path,
            Arc::clone(&value),
            byte_size,
            Some(generation),
        );
        Ok(value)
    }

    /// A cache miss: the value `load` reads, and its size. Misses are counted
    /// for the index-load assertions in tests.
    fn load_missed(
        &self,
        idx_path: &Path,
        load: impl FnOnce() -> Result<T>,
    ) -> Result<(Arc<T>, usize)> {
        self.miss_count.fetch_add(1, Ordering::Relaxed);
        let t_disk = std::time::Instant::now();
        let value = load()?;
        let byte_size = value.estimated_byte_size();
        tracing::debug!(
            target: "query_profile",
            cache = T::cache_name(),
            event = "miss",
            disk_load_us = t_disk.elapsed().as_micros(),
            byte_size,
            path = %idx_path.display(),
            "index cache load",
        );
        Ok((Arc::new(value), byte_size))
    }

    /// The resident value of `key`, if it was read from `generation`.
    fn cached(&self, key: &Path, generation: &IndexFileGeneration) -> Result<Option<Arc<T>>> {
        // Emitted only with `RUST_LOG=query_profile=debug`.
        let t_lock = std::time::Instant::now();
        let mut inner = self.lock()?;
        let lock_wait_us = t_lock.elapsed().as_micros();
        let value = inner.use_entry(key, |entry| entry.generation.as_ref() == Some(generation));
        drop(inner);
        if value.is_some() {
            tracing::debug!(
                target: "query_profile",
                cache = T::cache_name(),
                event = "hit",
                lock_wait_us,
                path = %key.display(),
                "index cache hit",
            );
        }
        Ok(value)
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, LruCacheInner<T>>> {
        self.inner
            .lock()
            .map_err(|_| anyhow::anyhow!("{} index cache lock poisoned", T::cache_name()))
    }

    fn insert_loaded(
        &self,
        idx_path: &Path,
        generation: IndexFileGeneration,
        arc: Arc<T>,
        byte_size: usize,
    ) -> Result<Arc<T>> {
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
        let mut inner = self.lock()?;

        // Check again under the cache lock before replacing an entry. A new
        // generation may have been admitted between our stat and this lock.
        anyhow::ensure!(
            IndexFileGeneration::read(idx_path)? == generation,
            "{cache_name} index generation changed before cache admission: {}",
            idx_path.display()
        );
        // Another thread may have loaded this exact generation while we read.
        if let Some(existing) = inner.use_entry(idx_path, |entry| {
            entry.generation.as_ref() == Some(&generation)
        }) {
            drop(inner);
            return Ok(existing);
        }
        admit(
            &mut inner,
            idx_path,
            Arc::clone(&arc),
            byte_size,
            Some(generation),
        );
        drop(inner);

        Ok(arc)
    }

    /// The value resident under `key`, which names one immutable object.
    pub(crate) fn get_immutable(&self, key: &Path) -> Option<Arc<T>> {
        self.inner.lock().ok()?.use_entry(key, |_| true)
    }

    /// Keep a value just read from the immutable object `key` names.
    pub(crate) fn insert_immutable(&self, key: &Path, value: &Arc<T>) {
        if let Ok(mut inner) = self.inner.lock() {
            admit(
                &mut inner,
                key,
                Arc::clone(value),
                value.estimated_byte_size(),
                None,
            );
        }
    }

    /// Remove a cached entry, forcing re-load on next access.
    ///
    /// Called by the background indexer after rebuilding an index file
    /// to ensure queries pick up the new version.
    pub fn invalidate(&self, idx_path: &Path) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.remove(idx_path);
        }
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
    /// A miss is any `get_or_load` or `get_or_load_open` call that read the
    /// index from disk rather than returning a resident `Arc`. This is monotonic and never decreases.
    /// Used by index-path tests to assert that a query does NOT load a given
    /// index (count stays flat) and that a retained cache serves a repeated
    /// query without new disk loads (no new misses).
    pub fn miss_count(&self) -> u64 {
        self.miss_count.load(Ordering::Relaxed)
    }
}

impl<T> LruCacheInner<T> {
    /// The value under `key` if `wanted` accepts its entry, which becomes the
    /// most recently used.
    fn use_entry(
        &mut self,
        key: &Path,
        wanted: impl FnOnce(&LruEntry<T>) -> bool,
    ) -> Option<Arc<T>> {
        let entry = self.entries.get_mut(key).filter(|entry| wanted(entry))?;
        // The path moves to its new place: nothing is copied on a hit.
        let path = self
            .access_order
            .remove(&entry.last_use)
            .expect("every cached entry has its place in the access order");
        entry.last_use = self.next_use;
        self.access_order.insert(self.next_use, path);
        self.next_use += 1;
        Some(Arc::clone(&entry.value))
    }

    /// Retire one generation while preserving resident-byte and LRU accounting.
    fn remove(&mut self, path: &Path) {
        if let Some(entry) = self.entries.remove(path) {
            self.current_bytes -= entry.byte_size;
            self.access_order.remove(&entry.last_use);
        }
    }
}

/// Replace the entry under `key`, evicting least recently used entries until the
/// new one fits. A value larger than the whole budget is not kept.
fn admit<T: CacheableIndex>(
    inner: &mut LruCacheInner<T>,
    key: &Path,
    value: Arc<T>,
    byte_size: usize,
    generation: Option<IndexFileGeneration>,
) {
    inner.remove(key);
    while inner.current_bytes + byte_size > inner.max_bytes
        && let Some((_, evict_key)) = inner.access_order.pop_first()
    {
        if let Some(evicted) = inner.entries.remove(&evict_key) {
            inner.current_bytes -= evicted.byte_size;
            tracing::debug!(
                path = %evict_key.display(),
                freed_bytes = evicted.byte_size,
                "evicted {} index from cache",
                T::cache_name()
            );
        }
    }
    if inner.current_bytes + byte_size <= inner.max_bytes {
        let last_use = inner.next_use;
        inner.next_use += 1;
        inner.current_bytes += byte_size;
        inner.access_order.insert(last_use, key.to_path_buf());
        inner.entries.insert(
            key.to_path_buf(),
            LruEntry {
                value,
                byte_size,
                generation,
                last_use,
            },
        );
    }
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
            .finish()
    }
}

// ─── Type aliases ──────────────────────────────────────────────────────

/// Shared LRU cache for star-tree indexes across all segments.
pub type StarTreeIndexCache = IndexLruCache<StarTreeIndex>;

/// Shared LRU cache for inverted indexes across all segments.
pub type InvertedIndexCache = IndexLruCache<InvertedDirectory>;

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
    use crate::ingestion::flush::SealIndexConfig;
    use crate::inverted_index::{InvertedIndex, InvertedIndexReader};
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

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

        let config = test_star_tree_config();
        let (_schema, seg_meta) = crate::test_utils::seal_csv_segment(
            &data_dir,
            "cities",
            &csv_path,
            SealIndexConfig {
                star_tree: Some(&config),
                ..Default::default()
            },
            Default::default(),
        )
        .await;

        let idx_path = crate::index_state::recorded_sidecar(
            &crate::test_utils::segment_dir(&data_dir, "cities", &seg_meta),
            &seg_meta.indexes,
            crate::index_state::SidecarKind::StarTree,
            None,
        )
        .expect("the seal records its star-tree");
        assert!(
            idx_path.exists(),
            "the recorded star-tree index should exist"
        );

        (tmp, idx_path)
    }

    /// Exercise the identical generation checks used by every cache adapter,
    /// including an old fill finishing after a newer generation was admitted.
    fn replace_warm_generation<T: CacheableIndex>(
        path: &Path,
        replacement: &Path,
    ) -> (Arc<T>, Arc<T>) {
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

    /// An index of a chosen size, for tests of the cache's own bookkeeping.
    struct Blob(usize);

    impl CacheableIndex for Blob {
        fn load_from_path(_: &Path) -> Result<Self> {
            anyhow::bail!("a blob is only inserted")
        }

        fn estimated_byte_size(&self) -> usize {
            self.0
        }

        fn cache_name() -> &'static str {
            "blob"
        }
    }

    /// The cached keys, least recently used first, without using any of them.
    fn eviction_order(cache: &IndexLruCache<Blob>) -> Vec<String> {
        let inner = cache.inner.lock().expect("cache lock");
        assert_eq!(inner.access_order.len(), inner.entries.len());
        inner
            .access_order
            .values()
            .map(|path| path.display().to_string())
            .collect()
    }

    #[test]
    fn eviction_order_follows_hits_inserts_replacements_and_removals() {
        let cache = IndexLruCache::<Blob>::new(3);
        let insert =
            |key: &str, size| cache.insert_immutable(Path::new(key), &Arc::new(Blob(size)));
        let hit = |key: &str| assert!(cache.get_immutable(Path::new(key)).is_some());

        insert("a", 1);
        insert("b", 1);
        insert("c", 1);
        assert_eq!(eviction_order(&cache), ["a", "b", "c"]);
        hit("a");
        assert_eq!(eviction_order(&cache), ["b", "c", "a"]);
        insert("d", 1);
        assert_eq!(eviction_order(&cache), ["c", "a", "d"]);
        // Replacing makes an entry the most recent and counts its new size.
        insert("c", 1);
        assert_eq!(eviction_order(&cache), ["a", "d", "c"]);
        insert("d", 2);
        assert_eq!(eviction_order(&cache), ["c", "d"]);
        assert_eq!(cache.current_bytes(), 3);
        cache.invalidate(Path::new("c"));
        assert_eq!(eviction_order(&cache), ["d"]);
        assert_eq!(cache.current_bytes(), 2);
        insert("e", 1);
        assert_eq!(eviction_order(&cache), ["d", "e"]);
        insert("f", 1);
        assert_eq!(eviction_order(&cache), ["e", "f"]);
        // Larger than the whole budget: not kept, after making all the room.
        insert("g", 4);
        assert!(eviction_order(&cache).is_empty());
        assert_eq!(cache.current_bytes(), 0);
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_same_path_rebuild_reloads_generation_and_keeps_old_lazy_arc_valid() {
        let (_old_root, path) = setup_indexed_segment().await;
        let (_new_root, replacement) = setup_indexed_segment_alt().await;
        let (original, current) = replace_warm_generation::<StarTreeIndex>(&path, &replacement);
        assert!(original.dictionaries[0].lookup("US").unwrap().is_some());
        assert!(current.dictionaries[0].lookup("US").unwrap().is_none());
        assert!(current.dictionaries[0].lookup("FR").unwrap().is_some());
        assert!(
            !original
                .metric_store
                .chunk(0, 0)
                .expect("old lazy metrics survive unlink")
                .columns()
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

    #[cfg(unix)]
    #[test]
    fn inverted_same_path_rebuild_refreshes_row_ids_while_an_open_reader_keeps_its_own() {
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
        let cache = InvertedIndexCache::new(usize::MAX);
        let open = || {
            InvertedIndexReader::open(&path, &cache)
                .expect("open")
                .expect("the file exists")
        };
        let rows = |reader: &InvertedIndexReader| -> Vec<u32> {
            let found = reader.lookup("key", &["old"]).expect("read");
            found.expect("covered").iter().flatten().collect()
        };

        let original = open();
        std::fs::rename(&replacement, &path).expect("publish replacement at same path");
        let current = open();
        assert_eq!(rows(&original), [0, 2]);
        assert_eq!(rows(&current), [1]);
        assert_eq!(cache.miss_count(), 2, "a new file reloads the block lists");
        assert_eq!(rows(&open()), [1]);
        assert_eq!(cache.miss_count(), 2, "the same file does not");
        assert_eq!(cache.entry_count(), 1);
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
        assert_eq!(
            original.between(0, 0).iter().collect::<Vec<_>>(),
            vec![0, 2]
        );
        assert_eq!(current.between(0, 0).iter().collect::<Vec<_>>(), vec![1]);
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
        let (_schema, seg_meta) = crate::test_utils::seal_csv_segment(
            &data_dir,
            "cities",
            &csv_path,
            SealIndexConfig {
                star_tree: Some(&config),
                ..Default::default()
            },
            Default::default(),
        )
        .await;
        let idx_path = crate::index_state::recorded_sidecar(
            &crate::test_utils::segment_dir(&data_dir, "cities", &seg_meta),
            &seg_meta.indexes,
            crate::index_state::SidecarKind::StarTree,
            None,
        )
        .expect("the seal records its star-tree");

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

    /// Write a different CSV so the seal produces a distinct segment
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

        let config = test_star_tree_config();
        let (_schema, seg_meta) = crate::test_utils::seal_csv_segment(
            &data_dir,
            "countries",
            &csv_path,
            SealIndexConfig {
                star_tree: Some(&config),
                ..Default::default()
            },
            Default::default(),
        )
        .await;

        let idx_path = crate::index_state::recorded_sidecar(
            &crate::test_utils::segment_dir(&data_dir, "countries", &seg_meta),
            &seg_meta.indexes,
            crate::index_state::SidecarKind::StarTree,
            None,
        )
        .expect("the seal records its star-tree");
        assert!(
            idx_path.exists(),
            "the recorded star-tree index should exist"
        );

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
        let _segment = crate::parquet_segment::ParquetSegment::with_index_cache_and_location(
            segment_dir.to_path_buf(),
            schema,
            Some(config),
            None,
            0,
            Arc::clone(&cache),
            None,
            None,
            None,
            segment_dir
                .join("data.parquet")
                .to_string_lossy()
                .into_owned(),
            std::fs::metadata(segment_dir.join("data.parquet")).map_or(0, |m| m.len()),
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

    /// Set up a segment directory with a Parquet file and an inverted index.
    /// Returns (tmp_dir_guard, inverted_index_file_path).
    async fn setup_inverted_indexed_segment() -> (TempDir, PathBuf) {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = write_test_csv(&csv_dir);

        let (_schema, seg_meta) = crate::test_utils::seal_csv_segment(
            &data_dir,
            "cities",
            &csv_path,
            SealIndexConfig {
                inverted_index_columns: Some(&["city".to_owned(), "country".to_owned()]),
                ..Default::default()
            },
            Default::default(),
        )
        .await;

        let idx_path = crate::index_state::recorded_sidecar(
            &crate::test_utils::segment_dir(&data_dir, "cities", &seg_meta),
            &seg_meta.indexes,
            crate::index_state::SidecarKind::Inverted,
            None,
        )
        .expect("the seal records its inverted index");
        assert!(
            idx_path.exists(),
            "the recorded inverted index should exist"
        );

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

        let (_schema, seg_meta) = crate::test_utils::seal_csv_segment(
            &data_dir,
            "countries",
            &csv_path,
            SealIndexConfig {
                inverted_index_columns: Some(&["city".to_owned(), "country".to_owned()]),
                ..Default::default()
            },
            Default::default(),
        )
        .await;

        let idx_path = crate::index_state::recorded_sidecar(
            &crate::test_utils::segment_dir(&data_dir, "countries", &seg_meta),
            &seg_meta.indexes,
            crate::index_state::SidecarKind::Inverted,
            None,
        )
        .expect("the seal records its inverted index");
        assert!(
            idx_path.exists(),
            "the recorded inverted index should exist"
        );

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
            index.covers("city"),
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
        assert!(first.covers("city"), "index A should be valid");

        // Load second index — should evict the first.
        let second = cache
            .get_or_load(&idx_path_b)
            .expect("load B should succeed");
        assert_eq!(
            cache.entry_count(),
            1,
            "cache should still have exactly one entry after eviction"
        );
        assert!(second.covers("city"), "index B should be valid");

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
            index.covers("city"),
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
