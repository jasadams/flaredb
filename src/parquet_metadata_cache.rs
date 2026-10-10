use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use anyhow::Context as _;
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

use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerCacheReclaimer};
use crate::index_memory::{IndexAllocation, hash_slots, slots};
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
    metadata_memory: IndexAllocation,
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
    /// Configured-reader key, including immutable generation and load policy.
    Configured(String),
}

struct CacheEntry {
    metadata: Arc<ParquetMetaData>,
    /// `Some((size, mtime))` for local entries (validated on lookup); `None`
    /// for object-store entries (keyed per-URL, not re-validated on lookup).
    validation: Option<(u64, SystemTime)>,
    /// Original segment path, retained only with this bounded LRU entry.
    original_source: Option<PathBuf>,
    key_memory: IndexAllocation,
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
                metadata_memory: IndexAllocation::default(),
            }),
            miss_count: AtomicU64::new(0),
        }
    }

    /// Configure worker admission before metadata is loaded.
    ///
    /// # Errors
    /// Rejects configuration after a retained entry exists, or insufficient
    /// worker capacity for the cache headers.
    pub fn configure_memory(
        self: &Arc<Self>,
        pool: Arc<SharedCacheMemoryPool>,
    ) -> anyhow::Result<()> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|error| anyhow::anyhow!("Parquet metadata cache poisoned: {error}"))?;
        anyhow::ensure!(
            inner.entries.is_empty(),
            "configure Parquet metadata admission before loading"
        );
        anyhow::ensure!(
            inner.metadata_memory.pool().is_none(),
            "Parquet metadata admission is already configured"
        );
        crate::parquet_memory::configure_metadata_reclamation(&pool);
        let cache: Arc<dyn WorkerCacheReclaimer> = Arc::clone(self) as Arc<_>;
        pool.register_cache_reclaimer(Arc::downgrade(&cache));
        let mut memory = IndexAllocation::new(Some(pool))?;
        memory.charge(std::mem::size_of::<CacheInner>())?;
        inner.metadata_memory = memory;
        drop(inner);
        Ok(())
    }

    pub(crate) fn memory_pool(
        &self,
    ) -> parquet::errors::Result<Option<Arc<SharedCacheMemoryPool>>> {
        let inner = self.inner.lock().map_err(|error| {
            ParquetError::General(format!("Parquet metadata policy lock poisoned: {error}"))
        })?;
        Ok(inner.metadata_memory.pool().cloned())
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
        self.get_if_valid_key_for_source(key, validation, None)
    }

    fn get_if_valid_key_for_source(
        &self,
        key: &CacheKey,
        validation: Option<(u64, SystemTime)>,
        original_source: Option<&Path>,
    ) -> Option<Arc<ParquetMetaData>> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| {
                tracing::warn!("parquet metadata cache lock poisoned: {e}");
            })
            .ok()?;

        let entry = inner.entries.get_mut(key)?;
        if let Some((current_size, current_mtime)) = validation {
            match entry.validation {
                Some((size, mtime)) if size == current_size && mtime == current_mtime => {}
                _ => return None,
            }
        }
        if let Some(original) = original_source
            && entry.original_source.as_deref() != Some(original)
        {
            entry.key_memory.charge(original.as_os_str().len()).ok()?;
            entry.original_source = Some(original.to_path_buf());
        }
        let arc = Arc::clone(&entry.metadata);
        touch_access_order(&mut inner.access_order, key);
        drop(inner);
        Some(arc)
    }

    /// Insert or replace the local-filesystem entry for `path`.  Thin `&Path`
    /// wrapper over [`Self::put_key`] (the unit-test-facing signature).
    #[cfg(test)]
    fn put(&self, path: &Path, metadata: Arc<ParquetMetaData>, file_size: u64, mtime: SystemTime) {
        self.put_key(
            CacheKey::Local(path.to_path_buf()),
            metadata,
            Some((file_size, mtime)),
            None,
        )
        .expect("test metadata cache insertion");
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
        original_source: Option<PathBuf>,
    ) -> parquet::errors::Result<()> {
        let mut inner = self.inner.lock().map_err(|error| {
            ParquetError::General(format!(
                "Parquet metadata cache poisoned on insert: {error}"
            ))
        })?;

        if inner.max_entries == 0 {
            return Ok(());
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

        let key_memory = prepare_metadata_entry(&mut inner, &key, original_source.as_deref())
            .map_err(|error| ParquetError::External(error.into()))?;
        inner.access_order.push_back(key.clone());
        inner.entries.insert(
            key,
            CacheEntry {
                metadata,
                validation,
                original_source,
                key_memory,
            },
        );
        drop(inner);
        Ok(())
    }

    /// Load metadata through a caller's already configured reader.
    ///
    /// `key` must identify an immutable generation, storage authority and all
    /// metadata decoding/index policies. The closure receives no substitute
    /// reader or options: callers preserve their original `get_metadata` call.
    /// This uses the same bounded LRU and miss counter as native scans.
    ///
    /// # Errors
    /// Propagates the configured reader's metadata error without caching it.
    pub(crate) async fn get_or_load_reader<F, Fut>(
        &self,
        key: &str,
        load: F,
    ) -> parquet::errors::Result<Arc<ParquetMetaData>>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = parquet::errors::Result<Arc<ParquetMetaData>>>,
    {
        // Configured loaders must return storage-admitted metadata when the
        // cache has a worker policy. Fund the temporary lookup key as well.
        let mut key_memory = IndexAllocation::new(self.memory_pool()?).map_err(|error| {
            ParquetError::General(format!("admit configured metadata key: {error}"))
        })?;
        key_memory.charge(key.len()).map_err(|error| {
            ParquetError::General(format!("admit configured metadata key: {error}"))
        })?;
        let cache_key = CacheKey::Configured(key.to_owned());
        if let Some(cached) = self.get_if_valid_key(&cache_key, None) {
            return Ok(cached);
        }
        self.miss_count.fetch_add(1, Ordering::Relaxed);
        let metadata = load().await?;
        self.put_key(cache_key, Arc::clone(&metadata), None, None)?;
        Ok(metadata)
    }

    /// Capture current object identity before looking up native metadata.
    pub(crate) async fn get_or_load_native(
        &self,
        store: &Arc<dyn ObjectStore>,
        path: &object_store::path::Path,
        authority: &str,
        options: Option<&ArrowReaderOptions>,
    ) -> parquet::errors::Result<Arc<ParquetMetaData>> {
        let metadata = store.head(path).await.map_err(ParquetError::from)?;
        self.get_or_load_versioned(store, &metadata, authority, options)
            .await
    }

    /// Load native metadata for an already validated physical object generation.
    /// Footer-only requests never fetch page indexes. Index coverage is upgraded
    /// from that footer under a separate policy-qualified entry, without another
    /// footer read. Encryption stays on the original configured reader path.
    pub(crate) async fn get_or_load_versioned(
        &self,
        store: &Arc<dyn ObjectStore>,
        metadata: &object_store::ObjectMeta,
        authority: &str,
        options: Option<&ArrowReaderOptions>,
    ) -> parquet::errors::Result<Arc<ParquetMetaData>> {
        use sha2::{Digest as _, Sha256};

        let default_options = ArrowReaderOptions::default();
        let options = options.unwrap_or(&default_options);
        let mut request_memory = IndexAllocation::new(self.memory_pool()?)
            .map_err(|error| ParquetError::General(error.to_string()))?;
        // Fixed-size digest keys, lookup clone, and both reader path owners.
        let path_bytes = metadata.location.as_ref().len();
        request_memory
            .charge(
                path_bytes
                    .checked_mul(2)
                    .and_then(|n| n.checked_add(512))
                    .ok_or_else(|| {
                        ParquetError::General("native metadata request size overflow".into())
                    })?,
            )
            .map_err(|error| ParquetError::General(error.to_string()))?;
        let mut reader =
            ObjectStoreParquetReader::new(Arc::clone(store), metadata.location.clone())
                .with_file_size(metadata.size)
                .with_memory(self.memory_pool()?);
        if options.file_decryption_properties().is_some() {
            self.miss_count.fetch_add(1, Ordering::Relaxed);
            return reader.get_metadata(Some(options)).await;
        }
        let mut identity = Sha256::new();
        crate::parquet_memory::hash_debug(
            &mut identity,
            &(
                authority,
                &metadata.location,
                metadata.size,
                metadata.last_modified,
                &metadata.e_tag,
                &metadata.version,
                options.metadata_options(),
            ),
        )
        .map_err(|_| ParquetError::General("hash native metadata identity".into()))?;
        let footer_key = format!("native|{:x}", identity.finalize());
        let columns = options.column_index_policy();
        let offsets = options.offset_index_policy();
        let key = format!("{footer_key}|columns:{columns:?}|offsets:{offsets:?}");
        if let Some(cached) = self.get_if_valid_key(&CacheKey::Configured(key.clone()), None) {
            return Ok(cached);
        }
        let footer_options = options
            .clone()
            .with_page_index_policy(PageIndexPolicy::Skip);
        let footer = self
            .get_or_load_reader(&footer_key, || async {
                reader.get_metadata(Some(&footer_options)).await
            })
            .await?;
        if columns == PageIndexPolicy::Skip && offsets == PageIndexPolicy::Skip {
            return Ok(footer);
        }
        self.get_or_load_reader(&key, || async {
            if let Some(pool) = self.memory_pool()? {
                return crate::parquet_memory::upgrade_admitted_metadata(
                    &mut reader,
                    &footer,
                    pool,
                    options,
                )
                .await
                .map_err(|error| ParquetError::External(error.into()));
            }
            let mut indexes = ParquetMetaDataReader::new_with_metadata((*footer).clone())
                .with_arrow_reader_options(Some(options));
            indexes.load_page_index(&mut reader).await?;
            Ok(Arc::new(indexes.finish()?))
        })
        .await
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
        self.get_or_load_local(store, path, None).await
    }

    /// Load a leased local generation tagged with its original segment path.
    ///
    /// Reads/cache identity use `path`; invalidating `original_source` also removes
    /// this generation. The tag is inserted atomically with the bounded entry.
    ///
    /// # Errors
    /// Propagates filesystem and footer read failures.
    pub async fn get_or_load_for_source(
        &self,
        store: &Arc<dyn ObjectStore>,
        path: &Path,
        original_source: &Path,
    ) -> parquet::errors::Result<Arc<ParquetMetaData>> {
        self.get_or_load_local(store, path, Some(original_source))
            .await
    }

    async fn get_or_load_local(
        &self,
        store: &Arc<dyn ObjectStore>,
        path: &Path,
        original_source: Option<&Path>,
    ) -> parquet::errors::Result<Arc<ParquetMetaData>> {
        let mut stat_memory = IndexAllocation::new(self.memory_pool()?)
            .map_err(|error| ParquetError::General(error.to_string()))?;
        stat_memory
            .charge(path.as_os_str().len())
            .map_err(|error| ParquetError::General(error.to_string()))?;
        let stat_path = path.to_path_buf();
        let (current_size, mtime) = tokio::task::spawn_blocking(move || {
            let _memory = stat_memory;
            let metadata = std::fs::metadata(&stat_path).map_err(|error| {
                ParquetError::General(format!("stat {}: {error}", stat_path.display()))
            })?;
            let mtime = metadata.modified().map_err(|error| {
                ParquetError::General(format!(
                    "mtime unavailable for {}: {error}",
                    stat_path.display()
                ))
            })?;
            Ok::<_, ParquetError>((metadata.len(), mtime))
        })
        .await
        .map_err(|error| ParquetError::General(format!("local footer stat worker: {error}")))??;

        let mut request_memory = IndexAllocation::new(self.memory_pool()?)
            .map_err(|error| ParquetError::General(error.to_string()))?;
        request_memory
            .charge(path.as_os_str().len().checked_mul(2).ok_or_else(|| {
                ParquetError::General("local metadata request size overflow".into())
            })?)
            .map_err(|error| ParquetError::General(error.to_string()))?;
        let cached = original_source.map_or_else(
            || self.get_if_valid(path, current_size, mtime),
            |original| {
                self.get_if_valid_key_for_source(
                    &CacheKey::Local(path.to_path_buf()),
                    Some((current_size, mtime)),
                    Some(original),
                )
            },
        );
        if let Some(cached) = cached {
            return Ok(cached);
        }

        self.miss_count.fetch_add(1, Ordering::Relaxed);

        let path_str = path
            .to_str()
            .ok_or_else(|| ParquetError::General(format!("non-UTF-8 path: {}", path.display())))?;
        let obj_path = object_store::path::Path::from(path_str.trim_start_matches('/'));
        let mut reader = ObjectStoreParquetReader::new(Arc::clone(store), obj_path)
            .with_file_size(current_size)
            .with_memory(self.memory_pool()?);

        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
        let arc = reader.get_metadata(Some(&options)).await.map_err(|e| {
            ParquetError::General(format!("load parquet metadata for {}: {e}", path.display()))
        })?;
        self.put_key(
            CacheKey::Local(path.to_path_buf()),
            Arc::clone(&arc),
            Some((current_size, mtime)),
            original_source.map(Path::to_path_buf),
        )?;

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

        let mut reader = ObjectStoreParquetReader::new(Arc::clone(store), key.clone())
            .with_file_size(real_size)
            .with_memory(self.memory_pool()?);

        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
        let arc = reader.get_metadata(Some(&options)).await.map_err(|e| {
            ParquetError::General(format!("load parquet metadata for {location_key}: {e}"))
        })?;
        self.put_key(cache_key, Arc::clone(&arc), None, None)?;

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
        inner.entries.retain(|entry_key, entry| {
            entry_key != &key && entry.original_source.as_deref() != Some(path)
        });
        let CacheInner {
            entries,
            access_order,
            ..
        } = &mut *inner;
        access_order.retain(|entry_key| entries.contains_key(entry_key));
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

impl WorkerCacheReclaimer for ParquetMetadataCache {
    fn reclaim_one(&self) -> bool {
        let Ok(mut inner) = self.inner.try_lock() else {
            return false;
        };
        let Some(position) = inner.access_order.iter().position(|key| {
            inner
                .entries
                .get(key)
                .is_some_and(|entry| Arc::strong_count(&entry.metadata) == 1)
        }) else {
            return false;
        };
        let Some(key) = inner.access_order.remove(position) else {
            return false;
        };
        inner.entries.remove(&key);
        drop(inner);
        crate::parquet_memory::reap_expired_metadata();
        true
    }
}

fn prepare_metadata_entry(
    inner: &mut CacheInner,
    key: &CacheKey,
    source: Option<&Path>,
) -> anyhow::Result<IndexAllocation> {
    let key_bytes = match key {
        CacheKey::Local(path) => path.as_os_str().len(),
        CacheKey::Immutable(value) | CacheKey::Configured(value) => value.len(),
    };
    let mut key_memory = IndexAllocation::new(inner.metadata_memory.pool().cloned())?;
    key_memory.charge(
        key_bytes
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(source.map_or(0, |path| path.as_os_str().len())))
            .context("Parquet metadata key allocation overflow")?,
    )?;
    let needed = inner
        .entries
        .len()
        .checked_add(1)
        .context("Parquet metadata cache entry count overflow")?;
    let map_grows = needed > inner.entries.capacity();
    let order_grows = needed > inner.access_order.capacity();
    let map_bytes = hash_slots(
        if map_grows {
            needed
        } else {
            inner.entries.capacity()
        },
        std::mem::size_of::<(CacheKey, CacheEntry)>(),
    )?;
    let order_capacity = if order_grows {
        needed
            .max(4)
            .checked_next_power_of_two()
            .context("Parquet metadata LRU capacity overflow")?
    } else {
        inner.access_order.capacity()
    };
    let order_bytes = slots(order_capacity, std::mem::size_of::<CacheKey>())?;
    let target = std::mem::size_of::<CacheInner>()
        .checked_add(map_bytes)
        .and_then(|bytes| bytes.checked_add(order_bytes))
        .context("Parquet metadata cache header allocation overflow")?;
    let replacement_bytes = if map_grows {
        hash_slots(
            inner.entries.capacity(),
            std::mem::size_of::<(CacheKey, CacheEntry)>(),
        )?
    } else {
        0
    }
    .checked_add(if order_grows {
        slots(
            inner.access_order.capacity(),
            std::mem::size_of::<CacheKey>(),
        )?
    } else {
        0
    })
    .context("Parquet metadata cache replacement allocation overflow")?;
    let _old_headers = inner.metadata_memory.temporary(replacement_bytes)?;
    inner.metadata_memory.resize(target)?;
    if map_grows {
        inner
            .entries
            .try_reserve(needed - inner.entries.len())
            .context("grow admitted Parquet metadata cache")?;
    }
    if order_grows {
        inner
            .access_order
            .try_reserve_exact(order_capacity - inner.access_order.len())
            .context("grow admitted Parquet metadata LRU")?;
    }
    Ok(key_memory)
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
    /// Query-owned alias mapping; never retained outside the provider factory.
    local_sources: HashMap<PathBuf, PathBuf>,
    /// Set only after an actual storage HEAD, never from catalog metadata.
    verified_metadata: Option<object_store::ObjectMeta>,
    /// Native selective readers cache index coverage before `DataFusion`'s deferred loader.
    page_index_prefetch: bool,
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
    Versioned,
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
            local_sources: HashMap::new(),
            verified_metadata: None,
            page_index_prefetch: false,
        }
    }

    /// Bind local immutable aliases to their original segment invalidation path.
    #[must_use]
    pub fn with_local_sources(mut self, sources: HashMap<PathBuf, PathBuf>) -> Self {
        self.local_sources = sources;
        self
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
            local_sources: HashMap::new(),
            verified_metadata: None,
            page_index_prefetch: false,
        }
    }
    /// Native remote mode, with generation- and reader-policy-qualified metadata.
    pub(crate) fn new_versioned(
        cache: Arc<ParquetMetadataCache>,
        store: Arc<dyn ObjectStore>,
        authority: String,
    ) -> Self {
        let mut factory = Self::new_immutable(cache, store, authority);
        factory.mode = ReaderMode::Versioned;
        factory
    }

    /// `DataFusion` requests a footer with Skip before its deferred page-index
    /// loader. Selective native scans may explicitly retain Optional coverage
    /// here so that later scans reuse the same generation-qualified indexes.
    pub(crate) const fn with_page_index_prefetch(mut self, enabled: bool) -> Self {
        self.page_index_prefetch = enabled;
        self
    }

    /// Reuse the physical generation validated by the decoded scan's HEAD.
    pub(crate) fn with_verified_metadata(mut self, metadata: object_store::ObjectMeta) -> Self {
        self.verified_metadata = Some(metadata);
        self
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
            ReaderMode::Local => {
                let path = PathBuf::from(format!(
                    "/{}",
                    partitioned_file.object_meta.location.as_ref()
                ));
                let original_source = self.local_sources.get(&path).cloned();
                ReaderKey::Local {
                    path,
                    original_source,
                }
            }
            // Immutable object-store: read from the bucket-relative object
            // path, but key the cache by the store authority composed with
            // that path so footers never collide across buckets that share a
            // relative path. The GET still uses the bucket-relative path.
            ReaderMode::Immutable => ReaderKey::Immutable {
                path: obj_location.clone(),
                location_key: format!("{}|{}", self.store_authority, obj_location.as_ref()),
            },
            ReaderMode::Versioned => ReaderKey::Versioned {
                path: obj_location.clone(),
                authority: self.store_authority.clone(),
                page_index_prefetch: self.page_index_prefetch,
                metadata: self
                    .verified_metadata
                    .as_ref()
                    .filter(|metadata| metadata.location == obj_location)
                    .cloned(),
            },
        };

        let mut inner = ObjectStoreParquetReader::new(Arc::clone(&self.store), obj_location)
            .with_file_size(file_size)
            .with_memory(self.cache.memory_pool()?);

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
    Local {
        path: PathBuf,
        original_source: Option<PathBuf>,
    },
    /// Immutable object-store file: object-store path to read from plus the
    /// stable URL used as the (never-validated) cache key.
    Immutable {
        path: object_store::path::Path,
        location_key: String,
    },
    Versioned {
        path: object_store::path::Path,
        authority: String,
        page_index_prefetch: bool,
        metadata: Option<object_store::ObjectMeta>,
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
            ReaderKey::Local { path, .. } => {
                dbg.field("path", path);
            }
            ReaderKey::Immutable { location_key, .. } => {
                dbg.field("location_key", location_key);
            }
            ReaderKey::Versioned {
                path, authority, ..
            } => {
                dbg.field("path", path).field("authority", authority);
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
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        // Clone the cheap handles so the async block owns its data and does
        // not borrow `self` across the await point.
        let cache = Arc::clone(&self.cache);
        let store = Arc::clone(&self.store);
        match &self.key {
            ReaderKey::Local {
                path,
                original_source,
            } => {
                let path = path.clone();
                let original_source = original_source.clone();
                async move {
                    if options.is_some_and(|options| options.file_decryption_properties().is_some())
                    {
                        let object_path = object_store::path::Path::from_filesystem_path(&path)
                            .map_err(|error| ParquetError::General(error.to_string()))?;
                        return cache
                            .get_or_load_native(&store, &object_path, "file://", options)
                            .await;
                    }
                    cache
                        .get_or_load_local(&store, &path, original_source.as_deref())
                        .await
                }
                .boxed()
            }
            ReaderKey::Immutable { path, location_key } => {
                let path = path.clone();
                let location_key = location_key.clone();
                async move {
                    if options.is_some_and(|options| options.file_decryption_properties().is_some())
                    {
                        return cache
                            .get_or_load_native(&store, &path, &location_key, options)
                            .await;
                    }
                    cache
                        .get_or_load_immutable(&store, &path, &location_key)
                        .await
                }
                .boxed()
            }
            ReaderKey::Versioned {
                path,
                authority,
                metadata,
                page_index_prefetch,
            } => {
                let path = path.clone();
                let authority = authority.clone();
                let metadata = metadata.clone();
                let mut options = options.cloned().unwrap_or_default();
                // Preserve configured encryption semantics; encrypted readers
                // retain their original options and bypass metadata retention.
                if *page_index_prefetch
                    && options.file_decryption_properties().is_none()
                    && options.column_index_policy() == PageIndexPolicy::Skip
                    && options.offset_index_policy() == PageIndexPolicy::Skip
                {
                    options = options.with_page_index_policy(PageIndexPolicy::Optional);
                }
                async move {
                    let metadata = match metadata {
                        Some(metadata) => metadata,
                        None => store.head(&path).await.map_err(ParquetError::from)?,
                    };
                    cache
                        .get_or_load_versioned(&store, &metadata, &authority, Some(&options))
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

    #[tokio::test]
    async fn disabled_metadata_cache_still_admits_and_tracks_pinned_footer() {
        use datafusion::execution::memory_pool::MemoryPool;

        let directory = tempfile::tempdir().unwrap();
        let path = write_test_parquet(directory.path(), "managed.parquet");
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::local::LocalFileSystem::new());
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(4 * 1024 * 1024, 0, 0).unwrap());
        let cache = Arc::new(ParquetMetadataCache::new(0));
        cache.configure_memory(pool.clone()).unwrap();
        let metadata = cache.get_or_load(&store, &path).await.unwrap();
        assert_eq!(metadata.file_metadata().num_rows(), 5);
        assert!(pool.snapshot().metadata_bytes > 0);
        let schema = metadata.file_metadata().schema_descr_ptr();
        drop(cache);
        drop(metadata);
        crate::parquet_memory::reap_expired_metadata();
        assert!(
            pool.reserved() > 0,
            "detached schema must retain footer admission"
        );
        drop(schema);
        crate::parquet_memory::reap_expired_metadata();
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn managed_metadata_quota_failure_releases_partial_load_and_allows_retry() {
        use crate::cache_memory_pool::WorkerMemoryKind;
        use datafusion::execution::memory_pool::MemoryPool;

        let directory = tempfile::tempdir().unwrap();
        let path = write_test_parquet(directory.path(), "managed.parquet");
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::local::LocalFileSystem::new());
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(4 * 1024 * 1024, 0, 0).unwrap());
        let cache = Arc::new(ParquetMetadataCache::new(0));
        cache.configure_memory(pool.clone()).unwrap();
        let cache_headers = pool.reserved();
        let blocker = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, pool.available_bytes())
            .unwrap();
        assert!(
            cache.get_or_load(&store, &path).await.is_err(),
            "load must reject allocations when the worker is full"
        );
        drop(blocker);
        crate::parquet_memory::reap_expired_metadata();
        assert_eq!(
            pool.reserved(),
            cache_headers,
            "failed load must release temporary metadata charges"
        );
        let metadata = cache.get_or_load(&store, &path).await.unwrap();
        assert_eq!(metadata.file_metadata().num_rows(), 5);
        drop(metadata);
        drop(cache);
        crate::parquet_memory::reap_expired_metadata();
        assert_eq!(pool.reserved(), 0);
    }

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

    #[tokio::test]
    async fn tagged_local_generations_share_footer_and_invalidate_without_source_lookup() {
        let tmp = TempDir::new().expect("fixture");
        let original = write_test_parquet(tmp.path(), "original.parquet");
        let other = write_test_parquet(tmp.path(), "other.parquet");
        let aliases: Vec<_> = ["alias-1.parquet", "alias-2.parquet"]
            .into_iter()
            .map(|name| tmp.path().join(name))
            .collect();
        for alias in &aliases {
            std::fs::hard_link(&original, alias).expect("immutable alias");
        }
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::local::LocalFileSystem::new());
        let cache = Arc::new(ParquetMetadataCache::new(2));
        let untagged = cache
            .get_or_load(&store, &aliases[0])
            .await
            .expect("pre-existing untagged footer");
        let held = cache
            .get_or_load_for_source(&store, &aliases[0], &original)
            .await
            .expect("cold tagged footer");
        assert!(
            Arc::ptr_eq(&untagged, &held),
            "tagging a cache hit keeps the same footer Arc"
        );
        let factory = CachedParquetFileReaderFactory::new(cache.clone(), store.clone())
            .with_local_sources(HashMap::from([(aliases[0].clone(), original.clone())]));
        let file = PartitionedFile::new(
            aliases[0].to_string_lossy().into_owned(),
            std::fs::metadata(&aliases[0]).expect("alias size").len(),
        );
        let mut reader = factory
            .create_reader(0, file, None, &ExecutionPlanMetricsSet::new())
            .expect("configured factory reader");
        let warm = reader
            .get_metadata(None)
            .await
            .expect("execution reuses planning footer");
        assert!(Arc::ptr_eq(&held, &warm));
        assert_eq!(cache.miss_count(), 1);
        cache
            .get_or_load_for_source(&store, &aliases[1], &original)
            .await
            .expect("second leased generation");
        cache
            .get_or_load(&store, &other)
            .await
            .expect("unrelated segment causes LRU eviction");
        assert_eq!(cache.entry_count(), 2);
        std::fs::remove_file(&original).expect("source removed before invalidation");
        cache.invalidate(&original);
        assert_eq!(
            cache.entry_count(),
            1,
            "only matching original-source tags removed"
        );
        assert_eq!(
            held.file_metadata().num_rows(),
            5,
            "active footer Arc survives eviction/invalidation"
        );
        let misses = cache.miss_count();
        cache
            .get_or_load(&store, &other)
            .await
            .expect("unrelated footer retained");
        assert_eq!(cache.miss_count(), misses);
    }

    #[tokio::test]
    async fn tagged_source_retention_is_disabled_with_zero_entry_budget() {
        let tmp = TempDir::new().expect("fixture");
        let original = write_test_parquet(tmp.path(), "original.parquet");
        let alias = tmp.path().join("alias.parquet");
        std::fs::hard_link(&original, &alias).expect("immutable alias");
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::local::LocalFileSystem::new());
        let cache = ParquetMetadataCache::new(0);
        for _ in 0..2 {
            cache
                .get_or_load_for_source(&store, &alias, &original)
                .await
                .expect("uncached tagged footer");
        }
        assert_eq!(cache.miss_count(), 2);
        assert_eq!(cache.entry_count(), 0);
        cache.invalidate(&original);
        assert_eq!(
            cache.entry_count(),
            0,
            "tags have no separate retained alias registry"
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
#[cfg(test)]
mod versioned_footer_tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use futures::stream::BoxStream;
    use object_store::path::Path as ObjectPath;
    use object_store::{
        CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta,
        PutMultipartOptions, PutOptions, PutPayload, PutResult,
    };
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::{EnabledStatistics, WriterProperties};
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use std::ops::Range;
    #[derive(Debug, Default)]
    struct RangeStore {
        inner: object_store::memory::InMemory,
        ranges: Mutex<Vec<Range<u64>>>,
        heads: std::sync::atomic::AtomicUsize,
    }
    impl std::fmt::Display for RangeStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("FooterRangeStore")
        }
    }
    #[async_trait::async_trait]
    impl ObjectStore for RangeStore {
        async fn put_opts(
            &self,
            path: &ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(path, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            path: &ObjectPath,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(path, opts).await
        }
        async fn get_opts(
            &self,
            path: &ObjectPath,
            opts: GetOptions,
        ) -> object_store::Result<GetResult> {
            if opts.head {
                self.heads.fetch_add(1, Ordering::Relaxed);
                return self.inner.get_opts(path, opts).await;
            }
            let Some(GetRange::Bounded(range)) = &opts.range else {
                panic!("metadata GET must have a bounded range")
            };
            self.ranges.lock().unwrap().push(range.clone());
            self.inner.get_opts(path, opts).await
        }
        fn delete_stream(
            &self,
            paths: BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
            self.inner.delete_stream(paths)
        }
        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            opts: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, opts).await
        }
    }

    fn indexed_bytes(rows: usize) -> (bytes::Bytes, Arc<ParquetMetaData>, Range<u64>) {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let values = (0..rows)
            .map(|row| i64::try_from(row).unwrap())
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(values))],
        )
        .unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .set_data_page_row_count_limit(1)
            .set_write_batch_size(1)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_bloom_filter_enabled(true)
            .build();
        let mut output = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut output, schema, Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let bytes = bytes::Bytes::from(output);
        let reader = SerializedFileReader::new(bytes.clone()).unwrap();
        let metadata = Arc::new(reader.metadata().clone());
        assert!(metadata.num_row_groups() >= 2);
        let length =
            u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap());
        let start = bytes.len() - 8 - usize::try_from(length).unwrap();
        let footer = u64::try_from(start).unwrap()..u64::try_from(bytes.len()).unwrap();
        (bytes, metadata, footer)
    }

    async fn published(bytes: bytes::Bytes) -> (Arc<RangeStore>, Arc<dyn ObjectStore>, ObjectMeta) {
        let store = Arc::new(RangeStore::default());
        let path = ObjectPath::from("actual.parquet");
        store.put(&path, bytes.into()).await.unwrap();
        let actual = store.head(&path).await.unwrap();
        let erased: Arc<dyn ObjectStore> = store.clone();
        (store, erased, actual)
    }

    fn take_reads(store: &RangeStore) -> Vec<Range<u64>> {
        std::mem::take(&mut *store.ranges.lock().unwrap())
    }

    fn index_region(metadata: &ParquetMetaData) -> Range<u64> {
        let mut ranges = Vec::new();
        for group in metadata.row_groups() {
            for column in group.columns() {
                for (offset, length) in [
                    (column.column_index_offset(), column.column_index_length()),
                    (column.offset_index_offset(), column.offset_index_length()),
                ] {
                    let start = u64::try_from(offset.unwrap()).unwrap();
                    ranges.push(start..start + u64::try_from(length.unwrap()).unwrap());
                }
            }
        }
        ranges.iter().map(|range| range.start).min().unwrap()
            ..ranges.iter().map(|range| range.end).max().unwrap()
    }

    #[tokio::test]
    async fn versioned_footer_only_load_and_native_factory_share_real_footer() {
        let (bytes, _, footer) = indexed_bytes(4);
        let (recording, store, actual) = published(bytes).await;
        let cache = Arc::new(ParquetMetadataCache::new(16));
        let loaded = cache
            .get_or_load_versioned(&store, &actual, "authority", None)
            .await
            .unwrap();
        assert_eq!(loaded.file_metadata().num_rows(), 4);
        assert!(loaded.column_index().is_none());
        assert!(loaded.offset_index().is_none());
        let reads = take_reads(&recording);
        assert!(!reads.is_empty());
        assert!(
            reads
                .iter()
                .all(|read| footer.start <= read.start && read.end <= footer.end),
            "default metadata loading must read footer only: {reads:?}"
        );
        let reused = cache
            .get_or_load_versioned(&store, &actual, "authority", None)
            .await
            .unwrap();
        assert_eq!(reused.file_metadata().num_rows(), 4);
        assert!(take_reads(&recording).is_empty());
        let factory = CachedParquetFileReaderFactory::new_versioned(
            Arc::clone(&cache),
            store,
            "authority".to_owned(),
        )
        .with_verified_metadata(actual.clone());
        let mut reader = factory
            .create_reader(0, actual.into(), None, &ExecutionPlanMetricsSet::new())
            .unwrap();
        let from_factory = reader.get_metadata(None).await.unwrap();
        assert_eq!(
            recording.heads.load(Ordering::Relaxed),
            1,
            "verified native factory must not repeat fresh HEAD"
        );
        assert_eq!(from_factory.file_metadata().num_rows(), 4);
        assert!(
            take_reads(&recording).is_empty(),
            "native factory must reuse verified prepass footer"
        );
        assert_eq!(cache.miss_count(), 1);
    }

    #[tokio::test]
    async fn required_page_indexes_upgrade_cached_footer_without_rereading_it() {
        let (bytes, physical, footer) = indexed_bytes(4);
        let indexes = index_region(&physical);
        assert!(indexes.end <= footer.start);
        let (recording, store, actual) = published(bytes).await;
        let cache = ParquetMetadataCache::new(16);
        let skipped = cache
            .get_or_load_versioned(&store, &actual, "authority", None)
            .await
            .unwrap();
        assert!(skipped.column_index().is_none());
        assert!(skipped.offset_index().is_none());
        take_reads(&recording);
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
        let required = cache
            .get_or_load_versioned(&store, &actual, "authority", Some(&options))
            .await
            .unwrap();
        assert!(required.column_index().is_some());
        assert!(required.offset_index().is_some());
        assert_eq!(required.column_index().unwrap().len(), 2);
        assert_eq!(required.offset_index().unwrap().len(), 2);
        let reads = take_reads(&recording);
        assert!(!reads.is_empty());
        assert!(
            reads
                .iter()
                .all(|read| indexes.start <= read.start && read.end <= indexes.end),
            "coverage upgrade must read indexes without footer or data: {reads:?}"
        );
        let again = cache
            .get_or_load_versioned(&store, &actual, "authority", Some(&options))
            .await
            .unwrap();
        assert!(again.offset_index().is_some());
        let skip_again = cache
            .get_or_load_versioned(&store, &actual, "authority", None)
            .await
            .unwrap();
        assert!(skip_again.column_index().is_none());
        assert!(
            take_reads(&recording).is_empty(),
            "both same-generation option variants must stay cached"
        );
    }

    #[tokio::test]
    async fn actual_head_generation_and_authority_isolate_same_path_footers() {
        let (bytes, _, _) = indexed_bytes(4);
        let (recording, store, old_head) = published(bytes).await;
        let cache = ParquetMetadataCache::new(16);
        let old = cache
            .get_or_load_versioned(&store, &old_head, "first", None)
            .await
            .unwrap();
        assert_eq!(old.file_metadata().num_rows(), 4);
        take_reads(&recording);
        let other = cache
            .get_or_load_versioned(&store, &old_head, "second", None)
            .await
            .unwrap();
        assert_eq!(other.file_metadata().num_rows(), 4);
        assert!(
            !take_reads(&recording).is_empty(),
            "different authority must load its own footer"
        );
        let (replacement, _, _) = indexed_bytes(6);
        recording
            .put(&old_head.location, replacement.into())
            .await
            .unwrap();
        let new_head = recording.head(&old_head.location).await.unwrap();
        let new = cache
            .get_or_load_versioned(&store, &new_head, "first", None)
            .await
            .unwrap();
        assert_eq!(
            new.file_metadata().num_rows(),
            6,
            "fresh actual HEAD must reject old same-path footer"
        );
        assert_eq!(
            old.file_metadata().num_rows(),
            4,
            "held old footer remains immutable"
        );
        assert!(!take_reads(&recording).is_empty());
        let again = cache
            .get_or_load_versioned(&store, &new_head, "first", None)
            .await
            .unwrap();
        assert_eq!(again.file_metadata().num_rows(), 6);
        assert!(take_reads(&recording).is_empty());
    }

    fn missing_offset_index(bytes: &bytes::Bytes, metadata: &ParquetMetaData) -> bytes::Bytes {
        use parquet::file::metadata::ParquetMetaDataWriter;
        use parquet::file::writer::TrackedWrite;
        use std::io::Write as _;
        let mut groups = metadata.row_groups().to_vec();
        let mut columns = groups[1].columns().to_vec();
        columns[0] = columns[0]
            .clone()
            .into_builder()
            .set_offset_index_offset(None)
            .set_offset_index_length(None)
            .build()
            .unwrap();
        groups[1] = groups[1]
            .clone()
            .into_builder()
            .set_column_metadata(columns)
            .build()
            .unwrap();
        let incomplete = metadata
            .clone()
            .into_builder()
            .set_row_groups(groups)
            .build();
        let length =
            u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap());
        let start = bytes.len() - 8 - usize::try_from(length).unwrap();
        let mut result = Vec::new();
        let mut output = TrackedWrite::new(&mut result);
        output.write_all(&bytes[..start]).unwrap();
        ParquetMetaDataWriter::new_with_tracked(output, &incomplete)
            .finish()
            .unwrap();
        bytes::Bytes::from(result)
    }

    #[tokio::test]
    async fn required_missing_row_group_index_errors_while_skip_footer_stays_reusable() {
        let (bytes, physical, _) = indexed_bytes(4);
        let bytes = missing_offset_index(&bytes, &physical);
        let (recording, store, actual) = published(bytes).await;
        let cache = ParquetMetadataCache::new(16);
        let skipped = cache
            .get_or_load_versioned(&store, &actual, "authority", None)
            .await
            .unwrap();
        assert_eq!(skipped.file_metadata().num_rows(), 4);
        take_reads(&recording);
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
        assert!(
            cache
                .get_or_load_versioned(&store, &actual, "authority", Some(&options))
                .await
                .is_err(),
            "required incomplete index coverage must remain an error"
        );
        take_reads(&recording);
        let again = cache
            .get_or_load_versioned(&store, &actual, "authority", None)
            .await
            .unwrap();
        assert_eq!(again.file_metadata().num_rows(), 4);
        assert!(take_reads(&recording).is_empty());
    }

    #[tokio::test]
    async fn required_index_variant_hits_with_one_entry_lru_after_footer_eviction() {
        let (bytes, _, _) = indexed_bytes(4);
        let (recording, store, actual) = published(bytes).await;
        let cache = ParquetMetadataCache::new(1);
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
        let first = cache
            .get_or_load_versioned(&store, &actual, "authority", Some(&options))
            .await
            .unwrap();
        assert_eq!(first.file_metadata().num_rows(), 4);
        assert_eq!(first.column_index().unwrap().len(), 2);
        assert_eq!(first.offset_index().unwrap().len(), 2);
        assert_eq!(cache.entry_count(), 1);
        assert!(!take_reads(&recording).is_empty());
        let misses = cache.miss_count();
        let repeated = cache
            .get_or_load_versioned(&store, &actual, "authority", Some(&options))
            .await
            .unwrap();
        assert_eq!(repeated.column_index().unwrap().len(), 2);
        assert_eq!(repeated.offset_index().unwrap().len(), 2);
        assert_eq!(repeated.file_metadata().num_rows(), 4);
        assert_eq!(cache.miss_count(), misses);
        assert!(
            take_reads(&recording).is_empty(),
            "retained index variant must not reload its evicted footer variant"
        );
    }

    #[tokio::test]
    async fn column_statistics_decode_policy_has_independent_warm_footer_entries() {
        use parquet::file::metadata::ParquetStatisticsPolicy;

        let (bytes, _, footer) = indexed_bytes(4);
        let (recording, store, actual) = published(bytes).await;
        let cache = ParquetMetadataCache::new(8);
        let default = cache
            .get_or_load_versioned(&store, &actual, "authority", None)
            .await
            .unwrap();
        assert!(
            default
                .row_groups()
                .iter()
                .all(|group| group.column(0).statistics().is_some())
        );
        assert_eq!(default.file_metadata().num_rows(), 4);
        take_reads(&recording);
        let options =
            ArrowReaderOptions::new().with_column_stats_policy(ParquetStatisticsPolicy::SkipAll);
        let skipped = cache
            .get_or_load_versioned(&store, &actual, "authority", Some(&options))
            .await
            .unwrap();
        assert!(
            skipped
                .row_groups()
                .iter()
                .all(|group| group.column(0).statistics().is_none())
        );
        assert_eq!(skipped.file_metadata().num_rows(), 4);
        assert_eq!(
            skipped.file_metadata().schema_descr(),
            default.file_metadata().schema_descr()
        );
        let reads = take_reads(&recording);
        assert!(
            !reads.is_empty(),
            "different decoding policy must load a separately decoded footer"
        );
        assert!(
            reads
                .iter()
                .all(|read| footer.start <= read.start && read.end <= footer.end)
        );
        let misses = cache.miss_count();
        let warm_default = cache
            .get_or_load_versioned(&store, &actual, "authority", None)
            .await
            .unwrap();
        let warm_skipped = cache
            .get_or_load_versioned(&store, &actual, "authority", Some(&options))
            .await
            .unwrap();
        assert!(
            warm_default
                .row_groups()
                .iter()
                .all(|group| group.column(0).statistics().is_some())
        );
        assert!(
            warm_skipped
                .row_groups()
                .iter()
                .all(|group| group.column(0).statistics().is_none())
        );
        assert_eq!(cache.miss_count(), misses);
        assert!(
            take_reads(&recording).is_empty(),
            "both same-generation statistics policies must hit retained entries"
        );
    }

    fn selective_page_index_plan(
        cache: &Arc<ParquetMetadataCache>,
        store: &Arc<dyn ObjectStore>,
        actual: &ObjectMeta,
        budget: usize,
        selective: bool,
    ) -> (
        datafusion::prelude::SessionContext,
        Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    ) {
        use datafusion::common::ScalarValue;
        use datafusion::common::config::TableParquetOptions;
        use datafusion::datasource::physical_plan::{
            FileScanConfigBuilder, FileSource, ParquetSource,
        };
        use datafusion::datasource::source::DataSourceExec;
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
        use datafusion::physical_plan::filter::FilterExec;

        let ctx = datafusion::prelude::SessionContext::new();
        let store_url = ObjectStoreUrl::parse("s3://page-index-fixture").unwrap();
        ctx.runtime_env()
            .register_object_store(store_url.as_ref(), Arc::clone(store));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let predicate: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("value", 0)),
                Operator::Eq,
                Arc::new(Literal::new(ScalarValue::Int64(Some(1)))),
            ));
        let mut options = TableParquetOptions::default();
        options.global.enable_page_index = selective;
        options.global.pushdown_filters = true;
        options.global.bloom_filter_on_read = false;
        let factory = CachedParquetFileReaderFactory::new_versioned(
            Arc::clone(cache),
            Arc::clone(store),
            "authority".to_owned(),
        )
        .with_verified_metadata(actual.clone())
        .with_page_index_prefetch(false);
        let source = ParquetSource::new(schema)
            .with_table_parquet_options(options)
            .with_parquet_file_reader_factory(Arc::new(factory));
        let decoded_cache = cache.memory_pool().unwrap().map_or_else(
            || Arc::new(crate::column_cache::DecodedColumnCache::new(budget)),
            |pool| {
                crate::column_cache::DecodedColumnCache::with_memory_pool(
                    budget,
                    pool,
                    std::num::NonZeroUsize::MIN,
                )
            },
        );
        let source = crate::cached_parquet_source::CachedParquetSource::new(
            Arc::new(source),
            decoded_cache,
            "s3://page-index-fixture/".to_owned(),
        )
        .with_admitted_metadata_reader()
        .with_metadata_cache(Arc::clone(cache));
        assert!(
            source.filter().is_none(),
            "factory is configured before late predicate pushdown"
        );
        let source: Arc<dyn FileSource> = if selective {
            let pushed = source
                .try_pushdown_filters(vec![Arc::clone(&predicate)], ctx.copied_config().options())
                .unwrap();
            let updated = pushed
                .updated_node
                .expect("actual Parquet source accepts late predicate");
            assert!(updated.filter().is_some());
            updated
        } else {
            Arc::new(source)
        };
        let scan = FileScanConfigBuilder::new(store_url, source)
            .with_file(actual.clone().into())
            .build();
        let scan = DataSourceExec::from_data_source(scan);
        let plan: Arc<dyn datafusion::physical_plan::ExecutionPlan> = if selective {
            Arc::new(FilterExec::try_new(predicate, scan).unwrap())
        } else {
            scan
        };
        (ctx, plan)
    }

    async fn assert_selective_page_result(
        ctx: &datafusion::prelude::SessionContext,
        plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    ) {
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .unwrap();
        let values = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        assert_eq!(values, vec![1]);
    }

    #[tokio::test]
    async fn native_selective_datafusion_scan_reuses_prefetched_page_indexes() {
        for (budget, managed) in [
            (0, false),
            (1024 * 1024, false),
            (0, true),
            (1024 * 1024, true),
        ] {
            let (bytes, physical, _) = indexed_bytes(4);
            let indexes = index_region(&physical);
            let (recording, store, actual) = published(bytes).await;
            let cache = Arc::new(ParquetMetadataCache::new(16));
            if managed {
                cache
                    .configure_memory(Arc::new(
                        crate::cache_memory_pool::SharedCacheMemoryPool::with_policy(
                            16 << 20,
                            0,
                            0,
                        )
                        .unwrap(),
                    ))
                    .unwrap();
            }
            let mut cold_misses = 0;
            for execution in 0..2 {
                let (ctx, plan) = selective_page_index_plan(&cache, &store, &actual, budget, true);
                assert_selective_page_result(&ctx, plan).await;
                let reads = take_reads(&recording);
                let index_reads = reads
                    .iter()
                    .filter(|read| read.start < indexes.end && indexes.start < read.end)
                    .count();
                if execution == 0 {
                    assert!(
                        index_reads > 0,
                        "cold real selective scan must load page indexes: {reads:?}"
                    );
                    cold_misses = cache.miss_count();
                } else {
                    assert_eq!(
                        index_reads, 0,
                        "warm real selective scan must reuse indexes rather than bypass the metadata cache: {reads:?}"
                    );
                    assert_eq!(cache.miss_count(), cold_misses);
                }
            }
        }
    }

    #[tokio::test]
    async fn native_factory_without_page_prefetch_keeps_skip_footer_only() {
        let (bytes, _, footer) = indexed_bytes(4);
        let (recording, store, actual) = published(bytes).await;
        let factory = CachedParquetFileReaderFactory::new_versioned(
            Arc::new(ParquetMetadataCache::new(16)),
            store,
            "authority".to_owned(),
        )
        .with_verified_metadata(actual.clone())
        .with_page_index_prefetch(false);
        let mut reader = factory
            .create_reader(0, actual.into(), None, &ExecutionPlanMetricsSet::new())
            .unwrap();
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Skip);
        let metadata = reader.get_metadata(Some(&options)).await.unwrap();
        assert_eq!(metadata.file_metadata().num_rows(), 4);
        assert!(metadata.column_index().is_none());
        assert!(metadata.offset_index().is_none());
        let reads = take_reads(&recording);
        assert!(!reads.is_empty());
        assert!(
            reads
                .iter()
                .all(|read| footer.start <= read.start && read.end <= footer.end),
            "disabled prefetch must not fetch index, bloom or data bytes: {reads:?}"
        );
    }

    #[tokio::test]
    async fn unfiltered_cached_native_source_with_disabled_page_indexes_reads_no_index_bytes() {
        let (bytes, physical, _) = indexed_bytes(4);
        let indexes = index_region(&physical);
        let (recording, store, actual) = published(bytes).await;
        let cache = Arc::new(ParquetMetadataCache::new(16));
        let (ctx, plan) = selective_page_index_plan(&cache, &store, &actual, 1024 * 1024, false);
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .unwrap();
        let values = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        assert_eq!(values, vec![0, 1, 2, 3]);
        let reads = take_reads(&recording);
        assert!(!reads.is_empty());
        assert!(
            reads
                .iter()
                .all(|read| read.end <= indexes.start || indexes.end <= read.start),
            "unfiltered page-index-disabled source must not prefetch index bytes: {reads:?}"
        );
    }

    fn segment_table_page_index_context(
        store: &Arc<dyn ObjectStore>,
        actual: &ObjectMeta,
        cache: &Arc<ParquetMetadataCache>,
        decoded: &Arc<crate::column_cache::DecodedColumnCache>,
        page_indexes: bool,
    ) -> (
        tempfile::TempDir,
        datafusion::prelude::SessionContext,
        Arc<crate::parquet_segment::ParquetSegment>,
    ) {
        use datafusion::execution::object_store::ObjectStoreUrl;

        let temporary = tempfile::tempdir().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let segment = Arc::new(
            crate::parquet_segment::ParquetSegment::with_index_cache_and_location(
                temporary.path().to_owned(),
                Arc::clone(&schema),
                None,
                None,
                None,
                4,
                Arc::new(crate::index_cache::StarTreeIndexCache::new(0)),
                None,
                None,
                None,
                Some(format!("s3://page-index-fixture/{}", actual.location)),
                actual.size,
            )
            .with_column_cache(Arc::clone(decoded))
            .with_metadata_cache(Arc::clone(cache)),
        );
        let mut config = crate::default_session_config().with_extension(Arc::clone(decoded));
        config.options_mut().execution.parquet.enable_page_index = page_indexes;
        config.options_mut().execution.parquet.pushdown_filters = true;
        let ctx = datafusion::prelude::SessionContext::new_with_config(config);
        let store_url = ObjectStoreUrl::parse("s3://page-index-fixture").unwrap();
        ctx.runtime_env()
            .register_object_store(store_url.as_ref(), Arc::clone(store));
        ctx.register_table(
            "events",
            Arc::new(crate::table_provider::SegmentTable::new(
                schema,
                vec![Arc::clone(&segment)],
                Arc::clone(cache),
            )),
        )
        .unwrap();
        (temporary, ctx, segment)
    }

    fn page_index_rows_pruned(plan: &dyn datafusion::physical_plan::ExecutionPlan) -> usize {
        use datafusion::physical_plan::metrics::MetricValue;

        let own = plan
            .metrics()
            .and_then(|metrics| metrics.sum_by_name("page_index_rows_pruned"))
            .map_or(0, |metric| match metric {
                MetricValue::PruningMetrics {
                    pruning_metrics, ..
                } => pruning_metrics.pruned(),
                _ => 0,
            });
        own + plan
            .children()
            .iter()
            .map(|child| page_index_rows_pruned(child.as_ref()))
            .sum::<usize>()
    }

    async fn execute_segment_table_sql(
        ctx: &datafusion::prelude::SessionContext,
        sql: &str,
    ) -> (Vec<i64>, usize) {
        let plan = ctx
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let batches = datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx())
            .await
            .unwrap();
        let values = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        (values, page_index_rows_pruned(plan.as_ref()))
    }

    #[tokio::test]
    async fn actual_segment_table_selective_sql_reuses_page_indexes_with_zero_or_enabled_decoded_budget()
     {
        for budget in [0, 1024 * 1024] {
            let (bytes, physical, _) = indexed_bytes(4);
            let indexes = index_region(&physical);
            let (recording, store, actual) = published(bytes).await;
            let cache = Arc::new(ParquetMetadataCache::new(16));
            let decoded = Arc::new(crate::column_cache::DecodedColumnCache::new(budget));
            let (_temporary, ctx, segment) =
                segment_table_page_index_context(&store, &actual, &cache, &decoded, true);
            let mut cold_misses = 0;
            for execution in 0..2 {
                let (values, pruned) =
                    execute_segment_table_sql(&ctx, "SELECT value FROM events WHERE value = 1")
                        .await;
                assert_eq!(values, vec![1]);
                assert!(
                    pruned > 0,
                    "actual SegmentTable SQL must use page-index pruning"
                );
                let reads = take_reads(&recording);
                let index_reads = reads
                    .iter()
                    .filter(|read| read.start < indexes.end && indexes.start < read.end)
                    .count();
                if execution == 0 {
                    assert!(
                        index_reads > 0,
                        "cold SegmentTable SQL must load actual indexes: {reads:?}"
                    );
                    cold_misses = cache.miss_count();
                } else {
                    assert_eq!(
                        index_reads, 0,
                        "warm SegmentTable SQL must retain indexes: {reads:?}"
                    );
                    assert_eq!(cache.miss_count(), cold_misses);
                }
            }
            assert!(segment.native_scan_count() >= 2);
            assert_eq!(
                decoded.stats().entries,
                0,
                "selective row SQL must not retain partial columns"
            );
        }
    }

    #[tokio::test]
    async fn actual_segment_table_unfiltered_or_disabled_sql_reads_no_indexes() {
        for (enabled, sql, expected) in [
            (true, "SELECT value FROM events", vec![0, 1, 2, 3]),
            (false, "SELECT value FROM events", vec![0, 1, 2, 3]),
            (false, "SELECT value FROM events WHERE value = 1", vec![1]),
        ] {
            let (bytes, physical, _) = indexed_bytes(4);
            let indexes = index_region(&physical);
            let (recording, store, actual) = published(bytes).await;
            let cache = Arc::new(ParquetMetadataCache::new(16));
            let decoded = Arc::new(crate::column_cache::DecodedColumnCache::new(1024 * 1024));
            let (_temporary, ctx, segment) =
                segment_table_page_index_context(&store, &actual, &cache, &decoded, enabled);
            let (values, pruned) = execute_segment_table_sql(&ctx, sql).await;
            assert_eq!(values, expected);
            assert_eq!(pruned, 0);
            assert!(segment.native_scan_count() > 0);
            let reads = take_reads(&recording);
            assert!(!reads.is_empty());
            assert!(
                reads
                    .iter()
                    .all(|read| read.end <= indexes.start || indexes.end <= read.start),
                "unfiltered or disabled actual SegmentTable SQL must not read page indexes: {reads:?}"
            );
        }
    }
}
