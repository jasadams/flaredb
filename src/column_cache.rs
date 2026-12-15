// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
// SPDX-License-Identifier: Apache-2.0

//! Shared byte-bounded cache of unfiltered physical Parquet columns.
//!
//! Callers must identify immutable file contents in `file_key` and load the
//! entire file in physical row order. Filters, validity and limits belong AFTER
//! this cache. The retention cap is separate from the shared memory pool: buffer
//! reservations survive eviction until the final Arrow reference is released.
//!
//! A fill that does not fit in free budget and free pool memory is admitted
//! only if its columns have been accessed more often than the least recently
//! used entries it would displace (frequency-based admission, as in `TinyLFU`);
//! otherwise it is refused before any decoding and the caller streams the file
//! uncached. A scan larger than the cache therefore keeps a stable subset
//! instead of decoding and discarding the whole table on every run.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, Weak};

use datafusion::arrow::array::{ArrayRef, RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result};

use crate::cache_memory_pool::SharedCacheMemoryPool;

type ColumnKey = (String, usize);

/// Counts are halved every `DECAY_ACCESSES_PER_ENTRY * max(entries,
/// MIN_DECAY_ENTRIES)` accesses, so that old popularity decays and the access
/// table holds only the keys seen in the last two windows.
const DECAY_ACCESSES_PER_ENTRY: usize = 10;
const MIN_DECAY_ENTRIES: usize = 64;

/// Decoded sizes measured by finished decodes. They do not decay with the
/// access counts (a column read rarely is not measured again each cycle) but
/// are bounded: the least recently measured is forgotten beyond
/// `DECAY_ACCESSES_PER_ENTRY * max(entries, MIN_DECAY_ENTRIES)` keys.
#[derive(Debug, Default)]
struct Measured {
    sizes: HashMap<ColumnKey, (usize, u64)>,
    order: BTreeMap<u64, ColumnKey>,
    tick: u64,
}

impl Measured {
    fn get(&self, key: &ColumnKey) -> Option<usize> {
        self.sizes.get(key).map(|(bytes, _)| *bytes)
    }

    fn record(&mut self, key: ColumnKey, bytes: usize, capacity: usize) {
        if let Some((_, tick)) = self.sizes.remove(&key) {
            self.order.remove(&tick);
        }
        self.tick += 1;
        self.order.insert(self.tick, key.clone());
        self.sizes.insert(key, (bytes, self.tick));
        while self.sizes.len() > capacity {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            self.sizes.remove(&oldest);
        }
    }
}

#[derive(Debug)]
struct Column {
    arrays: Vec<ArrayRef>,
    row_ends: Vec<usize>,
    rows: usize,
    bytes: usize,
}

impl Column {
    /// True while a running query still holds one of the column's buffers, so
    /// evicting the entry would not free any pool memory.
    fn is_pinned(&self) -> bool {
        fn data_pinned(data: &datafusion::arrow::array::ArrayData) -> bool {
            // `to_data` took one reference of its own, so the cache alone is two.
            data.buffers()
                .iter()
                .any(|buffer| buffer.strong_count() > 2)
                || data
                    .nulls()
                    .is_some_and(|nulls| nulls.buffer().strong_count() > 2)
                || data.child_data().iter().any(data_pinned)
        }
        self.arrays
            .iter()
            .any(|array| data_pinned(&array.to_data()))
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct ColumnCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub bytes: usize,
    pub entries: usize,
    /// Physical rows decoded by loaders (one count per file load).
    pub decoded_rows: u64,
    /// Arrow memory allocated for newly decoded columns, including bypasses.
    pub decoded_bytes: u64,
}

/// What one fill in flight was granted and has used.
#[derive(Debug, Default, Clone, Copy)]
struct FillAccount {
    /// Decoded-column room granted and not yet stored.
    remaining: usize,
    /// Bytes this fill has charged to the shared pool, so already out of the
    /// pool's own free figure, and not yet stored.
    charged: usize,
}

#[derive(Debug, Default)]
struct Inner {
    columns: HashMap<ColumnKey, Arc<Column>>,
    lru: BTreeSet<(u64, ColumnKey)>,
    access_ticks: HashMap<ColumnKey, u64>,
    tick: u64,
    /// Decayed access counts by column, including columns not resident.
    seen: HashMap<ColumnKey, u32>,
    measured: Measured,
    accesses_since_decay: usize,
    /// Fills in flight, by file key.
    fills: HashMap<String, FillAccount>,
    loads: HashMap<String, Weak<tokio::sync::Mutex<()>>>,
    files: HashMap<String, FileState>,
    locations: HashMap<String, LocationState>,
    stats: ColumnCacheStats,
}

#[derive(Debug)]
struct FileState {
    location: String,
    columns: HashSet<usize>,
}

#[derive(Debug, Default)]
struct LocationState {
    generation: Arc<()>,
    files: HashSet<String>,
    active_users: usize,
}

impl Inner {
    fn touch(&mut self, key: ColumnKey) {
        if let Some(previous) = self.access_ticks.remove(&key) {
            self.lru.remove(&(previous, key.clone()));
        }
        self.tick = self.tick.saturating_add(1);
        self.access_ticks.insert(key.clone(), self.tick);
        self.lru.insert((self.tick, key));
    }

    /// Count one access (hit or miss) of `key`.
    fn record_access(&mut self, key: &ColumnKey) {
        let count = self.seen.entry(key.clone()).or_default();
        *count = count.saturating_add(1);
        self.accesses_since_decay += 1;
        if self.accesses_since_decay >= self.window() {
            self.accesses_since_decay = 0;
            self.seen.retain(|_, count| {
                *count /= 2;
                *count > 0
            });
        }
    }

    fn frequency_of(&self, key: &ColumnKey) -> u32 {
        self.seen.get(key).copied().unwrap_or(0)
    }

    /// Entries after which the decaying tables turn over.
    fn window(&self) -> usize {
        DECAY_ACCESSES_PER_ENTRY * self.columns.len().max(MIN_DECAY_ENTRIES)
    }

    fn measured_capacity(&self) -> usize {
        self.window()
    }

    /// Room granted to fills that have not stored it yet.
    fn pending_total(&self) -> usize {
        self.fills.values().map(|fill| fill.remaining).sum()
    }

    /// Room the pool still owes to fills in flight: per fill, what it was
    /// granted beyond what it has already charged. A fill that outgrew its grant
    /// owes nothing and must not hide another fill's grant.
    fn pool_owed(&self) -> usize {
        self.fills
            .values()
            .map(|fill| fill.remaining.saturating_sub(fill.charged))
            .sum()
    }

    /// Evict least recently used entries of other files that are strictly
    /// less popular than the candidate until `shortfall` bytes are freed.
    /// Entries a running query still pins are skipped: evicting them frees no
    /// pool memory. Nothing is evicted unless the whole shortfall can be freed.
    fn displace(&mut self, file_key: &str, shortfall: usize, candidate: u32) -> bool {
        let mut victims = Vec::new();
        let mut freed = 0usize;
        for (_, key) in &self.lru {
            if freed >= shortfall {
                break;
            }
            let Some(column) = self.columns.get(key) else {
                continue;
            };
            if key.0 == file_key || column.is_pinned() {
                continue;
            }
            if self.frequency_of(key) >= candidate {
                return false;
            }
            freed += column.bytes;
            victims.push(key.clone());
        }
        if freed < shortfall {
            return false;
        }
        for key in victims {
            self.remove_column(&key);
            self.stats.evictions += 1;
        }
        true
    }

    fn prune_location(&mut self, location: &str) {
        if self
            .locations
            .get(location)
            .is_some_and(|state| state.files.is_empty() && state.active_users == 0)
        {
            self.locations.remove(location);
        }
    }

    fn remove_column(&mut self, key: &ColumnKey) {
        if let Some(column) = self.columns.remove(key) {
            self.stats.bytes -= column.bytes;
        }
        if let Some(tick) = self.access_ticks.remove(key) {
            self.lru.remove(&(tick, key.clone()));
        }
        let retired_location = self.files.get_mut(&key.0).and_then(|file| {
            file.columns.remove(&key.1);
            file.columns.is_empty().then(|| file.location.clone())
        });
        if let Some(location) = retired_location {
            self.files.remove(&key.0);
            if let Some(state) = self.locations.get_mut(&location) {
                state.files.remove(&key.0);
            }
            self.prune_location(&location);
        }
    }

    fn remove_file(&mut self, key: &str) {
        let Some(file) = self.files.get(key) else {
            return;
        };
        let indices: Vec<_> = file.columns.iter().copied().collect();
        for index in indices {
            self.remove_column(&(key.to_owned(), index));
        }
    }
}

/// Room granted to one fill, released as its columns are stored and, for
/// whatever remains, when the fill ends, fails or is cancelled.
pub(crate) struct Admission<'a> {
    cache: &'a DecodedColumnCache,
    file_key: String,
}

impl Admission<'_> {
    /// A column of `bytes` now counts in the cache's own accounting (or was
    /// dropped): take that much out of the grant, and out of what the fill has
    /// charged to the pool, so it is not counted twice. Runs under the cache
    /// lock the caller already holds.
    fn settle(&self, inner: &mut Inner, bytes: usize) {
        if let Some(fill) = inner.fills.get_mut(&self.file_key) {
            fill.remaining = fill.remaining.saturating_sub(bytes);
            fill.charged = fill.charged.saturating_sub(bytes);
        }
    }
}

impl Drop for Admission<'_> {
    fn drop(&mut self) {
        let mut inner = self
            .cache
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.fills.remove(&self.file_key);
    }
}

/// Remove the weak lock registry entry when its last user finishes, including
/// cancellation and failures. Waiting users keep the same lock alive.
struct FileLoadLease<'a> {
    cache: &'a DecodedColumnCache,
    key: String,
    lock: Arc<tokio::sync::Mutex<()>>,
    location: String,
    generation: Arc<()>,
}

impl Drop for FileLoadLease<'_> {
    fn drop(&mut self) {
        let mut inner = self
            .cache
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if Arc::strong_count(&self.lock) == 1
            && inner
                .loads
                .get(&self.key)
                .is_some_and(|weak| weak.ptr_eq(&Arc::downgrade(&self.lock)))
        {
            inner.loads.remove(&self.key);
        }
        if let Some(state) = inner.locations.get_mut(&self.location) {
            state.active_users -= 1;
        }
        inner.prune_location(&self.location);
    }
}

#[derive(Debug, Default)]
struct CacheLookup {
    columns: HashMap<usize, Arc<Column>>,
    missing: Vec<usize>,
}

/// The sizes admission uses for one fill: each missing column's expected
/// decoded bytes, and the largest row group's encoded column bytes.
#[derive(Debug)]
pub struct FillSizes<'a> {
    /// Expected decoded size by column index, from the file's own metadata.
    pub estimated_bytes: &'a HashMap<usize, usize>,
    /// Each column's encoded bytes in each row group, from the file's footer.
    /// The Parquet decoder will reserve, from the pool, the largest row group's
    /// share of the columns a fill actually loads while it decodes them.
    /// Admission only checks that this fits beside the decoded columns. It is
    /// never granted or retained: the decoder's own reservation is the only
    /// accounting for it.
    pub row_group_bytes: &'a HashMap<usize, Vec<usize>>,
}

impl FillSizes<'_> {
    /// The decoder's fetch for a fill of `missing`: the largest row group's
    /// encoded bytes over just those columns.
    pub(crate) fn read_ahead(&self, missing: &[usize]) -> usize {
        let groups = missing
            .iter()
            .filter_map(|column| self.row_group_bytes.get(column))
            .map(Vec::len)
            .max()
            .unwrap_or(0);
        (0..groups)
            .map(|group| {
                missing
                    .iter()
                    .filter_map(|column| self.row_group_bytes.get(column)?.get(group))
                    .sum::<usize>()
            })
            .max()
            .unwrap_or(0)
    }
}

/// A process-shared LRU cache. A zero-byte budget disables retention.
#[derive(Debug)]
pub struct DecodedColumnCache {
    budget: usize,
    memory_pool: Option<Arc<SharedCacheMemoryPool>>,
    inner: Mutex<Inner>,
    /// Bound simultaneous full-file collection across distinct files.
    fills: tokio::sync::Semaphore,
}

impl DecodedColumnCache {
    #[must_use]
    pub fn new(budget_bytes: usize) -> Self {
        Self::create(budget_bytes, 16)
    }

    /// Configure storage read concurrency explicitly, independently of local
    /// operator fan-out or future worker scheduling.
    #[must_use]
    pub fn with_fill_limit(budget_bytes: usize, fill_limit: NonZeroUsize) -> Self {
        Self::create(budget_bytes, fill_limit.get())
    }

    fn create(budget_bytes: usize, fill_limit: usize) -> Self {
        Self {
            budget: budget_bytes,
            memory_pool: None,
            inner: Mutex::new(Inner::default()),
            fills: tokio::sync::Semaphore::new(fill_limit),
        }
    }

    /// Use a process-shared query memory pool as well as a cache retention cap.
    #[must_use]
    pub fn with_memory_pool(
        budget_bytes: usize,
        pool: Arc<SharedCacheMemoryPool>,
        fill_limit: NonZeroUsize,
    ) -> Arc<Self> {
        let mut cache = Self::create(budget_bytes, fill_limit.get());
        cache.memory_pool = Some(Arc::clone(&pool));
        let cache = Arc::new(cache);
        pool.attach_cache(Arc::downgrade(&cache));
        drop(pool);
        cache
    }

    /// Standalone retention-only caches have no query pool. Production uses
    /// `with_memory_pool` to account both pinned and retained decoded data.
    #[must_use]
    pub fn memory_pool(&self) -> Option<Arc<SharedCacheMemoryPool>> {
        self.memory_pool.as_ref().map(Arc::clone)
    }

    /// Account a decoded batch before retaining it. Concrete Arrow array types
    /// and zero-copy slicing are preserved; repeated claims share reservations.
    ///
    /// # Errors
    /// Returns an admission error if the shared memory budget cannot fit the
    /// batch, or an Arrow error for an invalid batch layout.
    pub fn claim_batch(&self, batch: RecordBatch) -> Result<RecordBatch> {
        let Some(pool) = &self.memory_pool else {
            return Ok(batch);
        };
        pool.claim_batch(batch)
    }

    /// Remove one LRU entry. Actual memory is released only when its buffers
    /// have no remaining query references; the pool must retry its reservation.
    pub(crate) fn reclaim_one(&self) -> bool {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some((_, key)) = inner.lru.first().cloned() else {
            return false;
        };
        inner.stats.evictions += 1;
        inner.remove_column(&key);
        true
    }

    #[must_use]
    pub const fn budget_bytes(&self) -> usize {
        self.budget
    }

    #[must_use]
    pub fn stats(&self) -> ColumnCacheStats {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        ColumnCacheStats {
            entries: inner.columns.len(),
            ..inner.stats
        }
    }

    /// Probe a complete projection without changing recency or hit counters.
    /// Empty projections are deliberately excluded: their row count comes from
    /// file metadata or the underlying scan rather than cached columns.
    #[must_use]
    pub fn contains_columns(&self, file_key: &str, projection: &[usize]) -> bool {
        if self.budget == 0 || projection.is_empty() {
            return false;
        }
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        projection
            .iter()
            .all(|&index| inner.columns.contains_key(&(file_key.to_owned(), index)))
    }

    /// Read a complete warm projection without performing I/O. If any column
    /// has been evicted, return `None` and leave recency unchanged.
    ///
    /// # Errors
    /// Returns an error for invalid projection indices or inconsistent physical
    /// row counts under the same file identity.
    pub fn get_cached(
        &self,
        file_key: &str,
        schema: &SchemaRef,
        projection: &[usize],
    ) -> Result<Option<Vec<RecordBatch>>> {
        if self.budget == 0 || projection.is_empty() {
            return Ok(None);
        }
        let projected_schema = Arc::new(schema.project(projection)?);
        let ordered = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut ordered = Vec::with_capacity(projection.len());
            for &index in projection {
                let Some(column) = inner.columns.get(&(file_key.to_owned(), index)).cloned() else {
                    return Ok(None);
                };
                ordered.push(column);
            }
            for &index in projection {
                let key = (file_key.to_owned(), index);
                inner.stats.hits += 1;
                inner.record_access(&key);
                inner.touch(key);
            }
            ordered
        };
        Ok(Some(assemble(&projected_schema, &ordered)?))
    }

    /// Probe a warm file without pinning its buffers for the entire scan.
    ///
    /// # Errors
    /// Returns an error if cached columns disagree on physical row counts.
    pub fn cached_row_count(&self, file_key: &str, projection: &[usize]) -> Result<Option<usize>> {
        if projection.is_empty() || self.budget == 0 {
            return Ok(None);
        }
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut rows = None;
        for &index in projection {
            let Some(column) = inner.columns.get(&(file_key.to_owned(), index)) else {
                return Ok(None);
            };
            if rows.is_some_and(|rows| rows != column.rows) {
                return Err(DataFusionError::Execution(
                    "column cache physical row counts differ".into(),
                ));
            }
            rows = Some(column.rows);
        }
        for &index in projection {
            let key = (file_key.to_owned(), index);
            inner.stats.hits += 1;
            inner.record_access(&key);
            inner.touch(key);
        }
        drop(inner);
        Ok(rows)
    }

    /// Read one physical row range. Only this batch pins backing buffers; later
    /// chunks remain cache-owned and reclaimable by query operators.
    ///
    /// # Errors
    /// Rejects invalid projections and inconsistent cached row counts.
    pub fn get_cached_batch_range(
        &self,
        file_key: &str,
        schema: &SchemaRef,
        projection: &[usize],
        start_row: usize,
        max_rows: usize,
    ) -> Result<Option<RecordBatch>> {
        if projection.is_empty() || max_rows == 0 || self.budget == 0 {
            return Ok(None);
        }
        let projected_schema = Arc::new(schema.project(projection)?);
        let (arrays, batch_rows) = {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let columns: Option<Vec<_>> = projection
                .iter()
                .map(|&index| inner.columns.get(&(file_key.to_owned(), index)).cloned())
                .collect();
            let Some(columns) = columns else {
                return Ok(None);
            };
            let rows = columns[0].rows;
            if columns.iter().any(|column| column.rows != rows) {
                return Err(DataFusionError::Execution(
                    "column cache physical row counts differ".into(),
                ));
            }
            if start_row >= rows {
                return Ok(None);
            }
            let positions: Vec<_> = columns
                .iter()
                .map(|column| {
                    let chunk = column.row_ends.partition_point(|&end| end <= start_row);
                    let chunk_start = if chunk == 0 {
                        0
                    } else {
                        column.row_ends[chunk - 1]
                    };
                    (chunk, start_row - chunk_start)
                })
                .collect();
            let batch_rows = columns
                .iter()
                .zip(&positions)
                .map(|(column, &(chunk, offset))| column.arrays[chunk].len() - offset)
                .fold(max_rows, usize::min);
            let arrays = columns
                .iter()
                .zip(&positions)
                .map(|(column, &(chunk, offset))| column.arrays[chunk].slice(offset, batch_rows))
                .collect();
            for &index in projection {
                inner.touch((file_key.to_owned(), index));
            }
            drop(inner);
            (arrays, batch_rows)
        };
        Ok(Some(RecordBatch::try_new_with_options(
            projected_schema,
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(batch_rows)),
        )?))
    }

    /// Remove retained columns for a specific version fingerprint.
    pub fn remove_file(&self, file_key: &str) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.remove_file(file_key);
    }

    /// Retire every retained version of a storage location and prevent fills
    /// already in progress from repopulating it. Locations are canonical local
    /// paths or fully qualified object URLs. No permanent tombstones remain.
    pub fn invalidate_location(&self, location: &str) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(state) = inner.locations.get_mut(location) else {
            return;
        };
        state.generation = Arc::new(());
        let files: Vec<_> = state.files.iter().cloned().collect();
        for key in files {
            inner.remove_file(&key);
        }
        inner.prune_location(location);
    }

    /// Return projected raw batches, invoking `loader` once with only missing
    /// column indices. The loader's schema must match those columns in that
    /// order. Per-file locks coalesce concurrent fills and are weakly held.
    ///
    /// # Errors
    /// Propagates loader errors and rejects mismatched schemas or row counts.
    pub async fn get_or_load<F, Fut>(
        &self,
        file_key: &str,
        schema: SchemaRef,
        projection: &[usize],
        estimated_bytes: &HashMap<usize, usize>,
        loader: F,
    ) -> Result<Vec<RecordBatch>>
    where
        F: FnOnce(Vec<usize>) -> Fut,
        Fut: Future<Output = Result<Vec<RecordBatch>>>,
    {
        self.get_or_load_at(
            file_key,
            file_key,
            schema,
            projection,
            FillSizes {
                estimated_bytes,
                row_group_bytes: &HashMap::new(),
            },
            loader,
        )
        .await
    }

    /// Load a version fingerprint associated with its logical storage location.
    /// Lifecycle invalidation uses the location; ordinary lookups use the
    /// immutable version fingerprint and retain per-column reuse.
    ///
    /// `sizes` holds each column's expected decoded size (from the file's own
    /// metadata) and the largest row group's encoded size for the same columns:
    /// the decoder buffers one whole row group before decoding any batch, so
    /// the grant includes it as well as the decoded result. Admission uses a
    /// measured size first, then the estimate; a column with neither is an
    /// internal error.
    ///
    /// # Errors
    /// Propagates loader errors and rejects mismatched schemas or row counts.
    pub async fn get_or_load_at<F, Fut>(
        &self,
        location: &str,
        file_key: &str,
        schema: SchemaRef,
        projection: &[usize],
        sizes: FillSizes<'_>,
        loader: F,
    ) -> Result<Vec<RecordBatch>>
    where
        F: FnOnce(Vec<usize>) -> Fut,
        Fut: Future<Output = Result<Vec<RecordBatch>>>,
    {
        let projected_schema = Arc::new(schema.project(projection)?);
        // Preserve zero-column row counts and avoid caching COUNT(*) scans.
        if self.budget == 0 || projection.is_empty() {
            return loader(projection.to_vec()).await;
        }
        if let Some(batches) = self.get_cached(file_key, &schema, projection)? {
            return Ok(batches);
        }
        let lease = self.begin_load(location, file_key);
        let _guard = lease.lock.lock().await;
        let CacheLookup {
            mut columns,
            missing,
        } = self.cached_or_missing(file_key, projection);
        if !missing.is_empty() {
            let permit = self.fills.acquire().await.map_err(|error| {
                DataFusionError::Execution(format!("column cache fill semaphore closed: {error}"))
            })?;
            // Held until the columns are stored (or the fill fails or is
            // cancelled), so concurrent fills see what this one was granted.
            let admission = self.admit(
                file_key,
                &missing,
                sizes.estimated_bytes,
                sizes.read_ahead(&missing),
            )?;
            let batches = loader(missing.clone())
                .await?
                .into_iter()
                .map(|batch| self.claim_batch(batch))
                .collect::<Result<Vec<_>>>()?;
            drop(permit);
            self.store_missing(
                &schema,
                &missing,
                &batches,
                &mut columns,
                &lease,
                &admission,
            )?;
        }
        drop(schema);
        let ordered: Vec<_> = projection
            .iter()
            .map(|index| Arc::clone(&columns[index]))
            .collect();
        assemble(&projected_schema, &ordered)
    }

    /// Decide, before decoding anything, whether a fill of `missing` columns
    /// may enter the cache, and grant it the room it needs.
    ///
    /// A fill that fits in free retention budget and free pool memory (less
    /// what other admitted fills were already granted) is admitted. Otherwise
    /// it must have been accessed more often, before this access, than every
    /// least recently used entry it would displace; those entries are evicted
    /// now. Entries a running query pins are not displaced, because that frees
    /// no pool memory. A refused fill returns an admission denial, so the
    /// caller streams the file once instead of decoding it twice.
    ///
    /// Sizes come from the size measured when the column was last decoded,
    /// else from `estimated_bytes`; a column with neither is an error.
    /// `read_ahead_bytes`, the largest row group's encoded column bytes, is the
    /// fetch the Parquet decoder will reserve from the pool while it decodes the
    /// fill. Admission checks that it fits beside the decoded columns in free
    /// pool memory, but it is not part of the grant and not retention: the
    /// decoder's own reservation is the only accounting for it.
    pub(crate) fn admit(
        &self,
        file_key: &str,
        missing: &[usize],
        estimated_bytes: &HashMap<usize, usize>,
        read_ahead_bytes: usize,
    ) -> Result<Admission<'_>> {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let decoded: usize = missing
            .iter()
            .map(|&index| {
                inner
                    .measured
                    .get(&(file_key.to_owned(), index))
                    .or_else(|| estimated_bytes.get(&index).copied())
                    .ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "no decoded size estimate for column {index}"
                        ))
                    })
            })
            .sum::<Result<usize>>()?;
        if decoded > self.budget {
            return Err(crate::cache_memory_pool::admission_denied(
                "the file's columns are larger than the cache budget",
            ));
        }
        let pending = inner.pending_total();
        // Only what the pool still owes to fills counts against its free
        // memory: the rest of a grant is already out of that figure.
        let owed = inner.pool_owed();
        let budget_free = self.budget.saturating_sub(inner.stats.bytes + pending);
        // Retention needs the decoded columns only. The pool must also hold
        // what scans decode at once: the largest fetch this fill needs, or more
        // once scans have shown more. That room is measured against the pool
        // without what decoders hold at this instant, so the decision does not
        // depend on how busy they are. A cache that fills the pool makes every
        // later fetch evict what the cache holds, and the columns it evicts are
        // decoded again by the next scan.
        let pool_free_of_decoders = self.memory_pool.as_ref().map_or(usize::MAX, |pool| {
            pool.free_bytes()
                .saturating_add(pool.decode_reserved_bytes())
                .saturating_sub(owed)
        });
        let decode_room = self
            .memory_pool
            .as_ref()
            .map_or(0, |pool| pool.decode_peak_bytes())
            .max(read_ahead_bytes);
        let shortfall = decoded.saturating_sub(budget_free).max(
            decoded
                .saturating_add(decode_room)
                .saturating_sub(pool_free_of_decoders),
        );
        if shortfall > 0 {
            // The access that led here is already counted; the candidate
            // competes on its earlier accesses, so equal popularity never
            // displaces and a cyclic scan keeps a stable subset.
            let candidate = missing
                .iter()
                .map(|&index| {
                    inner
                        .frequency_of(&(file_key.to_owned(), index))
                        .saturating_sub(1)
                })
                .max()
                .unwrap_or(0);
            if !inner.displace(file_key, shortfall, candidate) {
                return Err(crate::cache_memory_pool::admission_denied(
                    "the cache is full of columns that are at least as popular",
                ));
            }
        }
        inner.fills.insert(
            file_key.to_owned(),
            FillAccount {
                remaining: decoded,
                charged: 0,
            },
        );
        drop(inner);
        Ok(Admission {
            cache: self,
            file_key: file_key.to_owned(),
        })
    }

    fn begin_load<'a>(&'a self, location: &str, file_key: &str) -> FileLoadLease<'a> {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = inner.locations.entry(location.to_owned()).or_default();
        state.active_users += 1;
        let generation = Arc::clone(&state.generation);
        let existing = inner.loads.get(file_key).and_then(Weak::upgrade);
        let lock = existing.unwrap_or_else(|| {
            let lock = Arc::new(tokio::sync::Mutex::new(()));
            inner
                .loads
                .insert(file_key.to_owned(), Arc::downgrade(&lock));
            lock
        });
        drop(inner);
        FileLoadLease {
            cache: self,
            key: file_key.to_owned(),
            lock,
            location: location.to_owned(),
            generation,
        }
    }

    fn cached_or_missing(&self, file_key: &str, projection: &[usize]) -> CacheLookup {
        let mut result = CacheLookup::default();
        let mut seen = HashSet::with_capacity(projection.len());
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for &index in projection {
            if !seen.insert(index) {
                continue;
            }
            let key = (file_key.to_owned(), index);
            inner.record_access(&key);
            if let Some(column) = inner.columns.get(&key).cloned() {
                inner.stats.hits += 1;
                inner.touch(key);
                result.columns.insert(index, column);
            } else {
                inner.stats.misses += 1;
                result.missing.push(index);
            }
        }
        drop(inner);
        result
    }

    fn store_missing(
        &self,
        schema: &datafusion::arrow::datatypes::Schema,
        missing: &[usize],
        batches: &[RecordBatch],
        columns: &mut HashMap<usize, Arc<Column>>,
        lease: &FileLoadLease<'_>,
        admission: &Admission<'_>,
    ) -> Result<()> {
        let expected_schema = schema.project(missing)?;
        if batches
            .iter()
            .any(|batch| batch.schema().as_ref() != &expected_schema)
        {
            return Err(DataFusionError::Execution(
                "column cache loader returned a mismatched projected schema".into(),
            ));
        }
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if columns.values().any(|column| column.rows != rows) {
            return Err(DataFusionError::Execution(
                "column cache file identity changed: physical row counts differ".into(),
            ));
        }
        let mut built = Vec::with_capacity(missing.len());
        for (position, &index) in missing.iter().enumerate() {
            let arrays: Vec<_> = batches
                .iter()
                .filter(|batch| batch.num_rows() != 0)
                .map(|batch| Arc::clone(batch.column(position)))
                .collect();
            let bytes = arrays
                .iter()
                .map(|array| {
                    self.memory_pool.as_ref().map_or_else(
                        || array.get_array_memory_size(),
                        |pool| pool.array_memory_size(array.as_ref()),
                    )
                })
                .sum();
            built.push((index, arrays, bytes));
        }
        self.record_decode_sizes(
            &lease.key,
            rows,
            &built
                .iter()
                .map(|(index, _, bytes)| (*index, *bytes))
                .collect::<Vec<_>>(),
        )?;
        for (index, arrays, bytes) in built {
            let mut end = 0;
            let row_ends = arrays
                .iter()
                .map(|array| {
                    end += array.len();
                    end
                })
                .collect();
            let column = Arc::new(Column {
                arrays,
                row_ends,
                rows,
                bytes,
            });
            self.insert((lease.key.clone(), index), &column, lease, admission);
            columns.insert(index, column);
        }
        Ok(())
    }

    /// True if a finished decode has measured this column's decoded size.
    pub(crate) fn is_measured(&self, file_key: &str, index: usize) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .measured
            .get(&(file_key.to_owned(), index))
            .is_some()
    }

    /// Claim a decoded batch for the fill of `file_key` and count what it
    /// charged to the pool against that fill's grant, so admission does not
    /// count the same bytes as both granted and already used.
    ///
    /// # Errors
    /// Returns an admission error if the pool cannot take the batch.
    pub(crate) fn claim_fill_batch(
        &self,
        file_key: &str,
        batch: RecordBatch,
    ) -> Result<RecordBatch> {
        let claimed = self.claim_batch(batch)?;
        if let Some(pool) = &self.memory_pool {
            let charged: usize = claimed
                .columns()
                .iter()
                .map(|array| pool.array_memory_size(array.as_ref()))
                .sum();
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(fill) = inner.fills.get_mut(file_key) {
                fill.charged += charged;
            }
        }
        Ok(claimed)
    }

    /// Bytes `file_key`'s fill in flight has charged to the pool and not stored.
    #[cfg(test)]
    pub(crate) fn fill_charge(&self, file_key: &str) -> Option<usize> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .fills
            .get(file_key)
            .map(|fill| fill.charged)
    }

    /// A refused fill dropped every batch it had claimed: they no longer charge
    /// the pool, so the fill's charge returns to zero.
    pub(crate) fn forget_charge(&self, file_key: &str) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(fill) = inner.fills.get_mut(file_key) {
            fill.charged = 0;
        }
    }

    /// Count a finished decode and remember each column's decoded size, so
    /// that a wrong estimate costs at most one decode per column.
    pub(crate) fn record_decode_sizes(
        &self,
        file_key: &str,
        rows: usize,
        sizes: &[(usize, usize)],
    ) -> Result<()> {
        let rows =
            u64::try_from(rows).map_err(|error| DataFusionError::External(Box::new(error)))?;
        let total = u64::try_from(sizes.iter().map(|(_, bytes)| bytes).sum::<usize>())
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let capacity = inner.measured_capacity();
        for &(index, bytes) in sizes {
            inner
                .measured
                .record((file_key.to_owned(), index), bytes, capacity);
        }
        inner.stats.decoded_rows += rows;
        inner.stats.decoded_bytes += total;
        drop(inner);
        Ok(())
    }

    fn insert(
        &self,
        key: ColumnKey,
        column: &Arc<Column>,
        lease: &FileLoadLease<'_>,
        admission: &Admission<'_>,
    ) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Room granted to other fills is theirs; this fill's own grant is free
        // for its own columns.
        let this_grant = inner
            .fills
            .get(&admission.file_key)
            .map_or(0, |fill| fill.remaining);
        let others = inner.pending_total().saturating_sub(this_grant);
        self.store_column(&mut inner, key, column, lease, others);
        // Stored or dropped, the column leaves the grant in the same critical
        // section, so no other fill ever sees it counted twice.
        admission.settle(&mut inner, column.bytes);
        drop(inner);
    }

    fn store_column(
        &self,
        inner: &mut Inner,
        key: ColumnKey,
        column: &Arc<Column>,
        lease: &FileLoadLease<'_>,
        others: usize,
    ) {
        // Admission normally rules this out before decoding; this guards a
        // column that turned out larger than its estimate or than the budget.
        if column.rows == 0 || column.bytes > self.budget {
            return;
        }
        if !inner
            .locations
            .get(&lease.location)
            .is_some_and(|state| Arc::ptr_eq(&state.generation, &lease.generation))
        {
            return;
        }
        // If the real size does not fit, the same popularity rule decides; the
        // measured size is already remembered, so the next run is refused
        // before decoding.
        let free = self
            .budget
            .saturating_sub(inner.stats.bytes.saturating_add(others));
        if column.bytes > free {
            let candidate = inner.frequency_of(&key).saturating_sub(1);
            if !inner.displace(&key.0, column.bytes - free, candidate) {
                return;
            }
        }
        inner
            .files
            .entry(key.0.clone())
            .or_insert_with(|| FileState {
                location: lease.location.clone(),
                columns: HashSet::new(),
            })
            .columns
            .insert(key.1);
        if let Some(state) = inner.locations.get_mut(&lease.location) {
            state.files.insert(key.0.clone());
        }
        inner.stats.bytes += column.bytes;
        inner.columns.insert(key.clone(), Arc::clone(column));
        inner.touch(key);
    }
}

/// Align independent column chunk boundaries without copying Arrow buffers.
fn assemble(schema: &SchemaRef, columns: &[Arc<Column>]) -> Result<Vec<RecordBatch>> {
    let rows = columns.first().map_or(0, |column| column.rows);
    if columns.iter().any(|column| column.rows != rows) {
        return Err(DataFusionError::Execution(
            "column cache file identity changed: cached physical row counts differ".into(),
        ));
    }
    if rows == 0 {
        return Ok(Vec::new());
    }
    let mut positions = vec![(0usize, 0usize); columns.len()];
    let mut remaining = rows;
    let mut batches = Vec::new();
    while remaining != 0 {
        let batch_rows = columns
            .iter()
            .zip(&positions)
            .map(|(column, &(chunk, offset))| column.arrays[chunk].len() - offset)
            .min()
            .unwrap_or(remaining)
            .min(8192);
        let arrays = columns
            .iter()
            .zip(&positions)
            .map(|(column, &(chunk, offset))| column.arrays[chunk].slice(offset, batch_rows))
            .collect();
        batches.push(RecordBatch::try_new_with_options(
            Arc::clone(schema),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(batch_rows)),
        )?);
        for (column, position) in columns.iter().zip(&mut positions) {
            position.1 += batch_rows;
            if position.1 == column.arrays[position.0].len() {
                position.0 += 1;
                position.1 = 0;
            }
        }
        remaining -= batch_rows;
    }
    Ok(batches)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]))
    }
    /// A generous size estimate for each of `indices`.
    fn est(indices: &[usize]) -> HashMap<usize, usize> {
        indices.iter().map(|&index| (index, 4096)).collect()
    }
    fn data(indices: &[usize], count: usize) -> Vec<RecordBatch> {
        let arrays = indices
            .iter()
            .map(|&index| {
                Arc::new(Int64Array::from_iter_values(
                    (0..count).map(move |row| i64::try_from(row + index * 100).unwrap()),
                )) as ArrayRef
            })
            .collect();
        vec![RecordBatch::try_new(Arc::new(schema().project(indices).unwrap()), arrays).unwrap()]
    }

    #[tokio::test]
    async fn shares_columns_between_different_projections_and_chunk_boundaries() {
        let cache = DecodedColumnCache::new(1 << 20);
        cache
            .get_or_load("file", schema(), &[0], &est(&[0]), |missing| async move {
                assert_eq!(missing, vec![0]);
                Ok(data(&missing, 10))
            })
            .await
            .unwrap();
        let result = cache
            .get_or_load(
                "file",
                schema(),
                &[1, 0],
                &est(&[1, 0]),
                |missing| async move {
                    assert_eq!(missing, vec![1]);
                    let batch = data(&missing, 10).remove(0);
                    Ok(vec![batch.slice(0, 3), batch.slice(3, 7)])
                },
            )
            .await
            .unwrap();
        assert_eq!(
            result.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(),
            vec![3, 7]
        );
        assert_eq!(
            result[1]
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            3
        );
        assert_eq!(cache.stats().hits, 1);
        assert_eq!(cache.stats().misses, 2);
        assert!(cache.contains_columns("file", &[0, 1]));
        assert!(!cache.contains_columns("file", &[]));
        assert_eq!(cache.cached_row_count("file", &[1, 0]).unwrap(), Some(10));
        let range = cache
            .get_cached_batch_range("file", &schema(), &[1, 0], 2, 5)
            .unwrap()
            .unwrap();
        assert_eq!(
            range.num_rows(),
            1,
            "stop at independently loaded chunk boundary"
        );
        assert_eq!(
            range
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            102
        );
        let next = cache
            .get_cached_batch_range("file", &schema(), &[1, 0], 3, 5)
            .unwrap()
            .unwrap();
        assert_eq!(next.num_rows(), 5);
        assert_eq!(
            next.column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            3
        );

        assert!(
            cache
                .get_cached("file", &schema(), &[0, 1])
                .unwrap()
                .is_some()
        );
        assert!(
            cache
                .get_cached("absent", &schema(), &[0])
                .unwrap()
                .is_none()
        );
    }

    /// Load column 0 of `key` with its decoded size estimated up front.
    async fn load_column_zero(
        cache: &DecodedColumnCache,
        key: &str,
        rows: usize,
        estimate: usize,
    ) -> Result<Vec<RecordBatch>> {
        cache
            .get_or_load_at(
                key,
                key,
                schema(),
                &[0],
                FillSizes {
                    estimated_bytes: &HashMap::from([(0, estimate)]),
                    row_group_bytes: &HashMap::new(),
                },
                |missing| async move { Ok(data(&missing, rows)) },
            )
            .await
    }

    #[tokio::test]
    async fn full_cache_refuses_an_equally_popular_fill_before_decoding() {
        let one_column_bytes = data(&[0], 8)[0].column(0).get_array_memory_size();
        let cache = DecodedColumnCache::new(one_column_bytes);
        load_column_zero(&cache, "old", 8, one_column_bytes)
            .await
            .unwrap();
        let refused = cache
            .get_or_load_at(
                "new",
                "new",
                schema(),
                &[0],
                FillSizes {
                    estimated_bytes: &HashMap::from([(0, one_column_bytes)]),
                    row_group_bytes: &HashMap::new(),
                },
                |_| async move {
                    Err(DataFusionError::Internal(
                        "a refused fill must not decode".into(),
                    ))
                },
            )
            .await
            .unwrap_err();
        assert!(crate::cache_memory_pool::is_cache_admission_denied(
            &refused
        ));
        assert_eq!(cache.stats().entries, 1);
        assert_eq!(cache.stats().evictions, 0);
        assert!(cache.get_cached("old", &schema(), &[0]).unwrap().is_some());
    }

    #[tokio::test]
    async fn more_popular_fill_displaces_the_least_recently_used_entry() {
        let one_column_bytes = data(&[0], 8)[0].column(0).get_array_memory_size();
        let cache = DecodedColumnCache::new(one_column_bytes);
        load_column_zero(&cache, "old", 8, one_column_bytes)
            .await
            .unwrap();
        // Each refused attempt counts as an access of "new" and "old" is idle.
        let mut attempts = 0;
        loop {
            attempts += 1;
            assert!(
                attempts < 10,
                "a repeatedly requested file must be admitted"
            );
            if load_column_zero(&cache, "new", 8, one_column_bytes)
                .await
                .is_ok()
            {
                break;
            }
        }
        assert_eq!(
            attempts, 3,
            "admitted once its earlier accesses exceed the victim's"
        );
        assert_eq!(cache.stats().evictions, 1);
        assert!(cache.get_cached("old", &schema(), &[0]).unwrap().is_none());
        assert!(cache.get_cached("new", &schema(), &[0]).unwrap().is_some());
    }

    #[tokio::test]
    async fn a_pinned_entry_is_not_displaced() {
        let one_column_bytes = data(&[0], 8)[0].column(0).get_array_memory_size();
        let cache = DecodedColumnCache::new(one_column_bytes);
        let pinned = load_column_zero(&cache, "old", 8, one_column_bytes)
            .await
            .unwrap();
        // The loaded batches still reference the cached buffers, so evicting
        // them would free no memory: the fill is refused however popular.
        for _ in 0..8 {
            let result = load_column_zero(&cache, "new", 8, one_column_bytes).await;
            assert!(result.is_err());
        }
        assert_eq!(cache.stats().evictions, 0);
        drop(pinned);
        let mut admitted = false;
        for _ in 0..3 {
            admitted |= load_column_zero(&cache, "new", 8, one_column_bytes)
                .await
                .is_ok();
        }
        assert!(admitted, "once unpinned the popular fill displaces it");
    }

    #[test]
    fn measured_sizes_survive_decay_and_stay_bounded() {
        let mut inner = Inner::default();
        let rare = ("rare".to_owned(), 0);
        let capacity = inner.measured_capacity();
        inner.measured.record(rare.clone(), 123, capacity);
        inner.record_access(&rare);
        // A whole decay window of other accesses drops the access count...
        let hot = ("hot".to_owned(), 0);
        for _ in 0..DECAY_ACCESSES_PER_ENTRY * MIN_DECAY_ENTRIES {
            inner.record_access(&hot);
        }
        assert_eq!(inner.frequency_of(&rare), 0);
        // ...but not the measured size, so the column is not measured again.
        assert_eq!(inner.measured.get(&rare), Some(123));
        // The table is bounded: the least recently measured key goes first.
        for index in 0..capacity + 10 {
            inner
                .measured
                .record((format!("file{index}"), 0), 1, capacity);
        }
        assert_eq!(inner.measured.sizes.len(), capacity);
        assert_eq!(inner.measured.order.len(), capacity);
        assert_eq!(inner.measured.get(&rare), None);
        assert_eq!(inner.measured.get(&("file0".to_owned(), 0)), None);
        assert_eq!(
            inner.measured.get(&(format!("file{}", capacity + 9), 0)),
            Some(1)
        );
    }

    fn pending(cache: &DecodedColumnCache) -> usize {
        cache.inner.lock().unwrap().pending_total()
    }

    #[test]
    fn the_decoders_fetch_must_fit_the_pool_but_is_not_granted_or_retained() {
        let pool = Arc::new(SharedCacheMemoryPool::new(1000));
        let cache =
            DecodedColumnCache::with_memory_pool(10_000, Arc::clone(&pool), NonZeroUsize::MIN);
        let columns = HashMap::from([(0, 800)]);
        // Without a fetch the decoded columns fit the pool.
        drop(cache.admit("decoded", &[0], &columns, 0).unwrap());
        // The same columns plus a 300-byte fetch do not fit it.
        assert!(cache.admit("too-big", &[0], &columns, 300).is_err());
        assert_eq!(pending(&cache), 0, "a refused fill grants nothing");
        // One that fits is granted its decoded columns only.
        let admitted = cache.admit("fits", &[0], &columns, 100).unwrap();
        assert_eq!(pending(&cache), 800, "the fetch is not part of the grant");
        drop(admitted);
        assert_eq!(pending(&cache), 0);
    }

    #[test]
    fn admission_leaves_the_room_scans_have_shown_they_decode_in() {
        let pool = Arc::new(SharedCacheMemoryPool::new(1000));
        let cache =
            DecodedColumnCache::with_memory_pool(10_000, Arc::clone(&pool), NonZeroUsize::MIN);
        let pool_trait: Arc<dyn datafusion::execution::memory_pool::MemoryPool> =
            Arc::clone(&pool) as _;
        // Scans held 400 bytes at once, then finished.
        let decode = crate::cache_memory_pool::DecodeReservation::new(&pool_trait);
        decode.try_resize(400).unwrap();
        decode.try_resize(0).unwrap();
        assert_eq!(pool.decode_peak_bytes(), 400);

        // 700 would leave less than the 400 scans have needed at once.
        assert!(
            cache
                .admit("too-big", &[0], &HashMap::from([(0, 700)]), 0)
                .is_err()
        );
        // Concurrent fills are admitted only while the observed room remains:
        // two of 300 fit beside 400 of headroom, a third does not.
        let first = cache
            .admit("first", &[0], &HashMap::from([(0, 300)]), 0)
            .unwrap();
        let second = cache
            .admit("second", &[0], &HashMap::from([(0, 300)]), 0)
            .unwrap();
        assert!(
            cache
                .admit("third", &[0], &HashMap::from([(0, 300)]), 0)
                .is_err(),
            "N fills admitted before any decoder reserves cannot all take the decode room"
        );
        assert_eq!(cache.stats().evictions, 0);
        drop((first, second));
    }

    #[test]
    fn a_fetch_does_not_count_against_the_retention_budget() {
        // Decoded 800 in a budget of 1000, with a 300-byte fetch the pool holds
        // easily: the file is cached exactly as it was before fetches counted.
        let pool = Arc::new(SharedCacheMemoryPool::new(10_000));
        let cache =
            DecodedColumnCache::with_memory_pool(1000, Arc::clone(&pool), NonZeroUsize::MIN);
        assert!(
            cache
                .admit("fits", &[0], &HashMap::from([(0, 800)]), 300)
                .is_ok()
        );
    }

    #[test]
    fn two_concurrent_fills_see_no_phantom_shortfall() {
        // The first fill's fetch is already reserved by its decoder (300 in the
        // pool) and is not also owed by its grant, so the second fill, whose own
        // fetch fits beside it, is admitted without evicting anything.
        let pool = Arc::new(SharedCacheMemoryPool::new(2000));
        let cache =
            DecodedColumnCache::with_memory_pool(10_000, Arc::clone(&pool), NonZeroUsize::MIN);
        let pool_trait: Arc<dyn datafusion::execution::memory_pool::MemoryPool> =
            Arc::clone(&pool) as _;
        let first = cache
            .admit("first", &[0], &HashMap::from([(0, 600)]), 300)
            .unwrap();
        let first_fetch = crate::cache_memory_pool::DecodeReservation::new(&pool_trait);
        first_fetch.try_resize(300).unwrap();
        let second = cache
            .admit("second", &[0], &HashMap::from([(0, 600)]), 300)
            .unwrap();
        assert_eq!(cache.stats().evictions, 0);
        assert_eq!(pending(&cache), 1200);
        drop((first, second, first_fetch));
    }

    #[tokio::test]
    async fn one_fills_overcharge_does_not_hide_another_fills_grant() {
        let pool = Arc::new(SharedCacheMemoryPool::new(4000));
        let cache =
            DecodedColumnCache::with_memory_pool(4000, Arc::clone(&pool), NonZeroUsize::MIN);
        // A was granted 100 but its decode charges about 800 to the pool.
        let _first = cache
            .admit("a", &[0], &HashMap::from([(0, 100)]), 0)
            .unwrap();
        let _claimed = cache
            .claim_fill_batch("a", data(&[0], 100).remove(0))
            .unwrap();
        let charged = pool.limit_bytes() - pool.free_bytes();
        assert!((800..=900).contains(&charged), "charged {charged}");
        // B was granted 1500 and has charged nothing yet.
        let _second = cache
            .admit("b", &[0], &HashMap::from([(0, 1500)]), 0)
            .unwrap();
        // The pool really has 4000 - charged - 1500 left for a third fill; A's
        // overcharge must not be netted against B's grant.
        let free = 4000 - charged - 1500;
        assert!(
            cache
                .admit("c", &[0], &HashMap::from([(0, free + 1)]), 0)
                .is_err(),
            "one byte more than is really free is refused"
        );
        assert!(
            cache
                .admit("c", &[0], &HashMap::from([(0, free)]), 0)
                .is_ok(),
            "exactly what is really free is admitted"
        );
    }

    #[tokio::test]
    async fn a_refused_fills_charge_returns_to_zero() {
        let pool = Arc::new(SharedCacheMemoryPool::new(4000));
        let cache =
            DecodedColumnCache::with_memory_pool(4000, Arc::clone(&pool), NonZeroUsize::MIN);
        let _fill = cache
            .admit("a", &[0], &HashMap::from([(0, 800)]), 0)
            .unwrap();
        let claimed = cache
            .claim_fill_batch("a", data(&[0], 100).remove(0))
            .unwrap();
        assert!(cache.inner.lock().unwrap().fills["a"].charged > 0);
        drop(claimed);
        cache.forget_charge("a");
        assert_eq!(cache.inner.lock().unwrap().fills["a"].charged, 0);
        assert_eq!(cache.inner.lock().unwrap().pool_owed(), 800);
    }

    #[tokio::test]
    async fn bytes_a_fill_already_charged_to_the_pool_are_not_counted_twice() {
        // 100 Int64 rows charge about 800 bytes to a pool of 4000.
        let pool = Arc::new(SharedCacheMemoryPool::new(4000));
        let cache =
            DecodedColumnCache::with_memory_pool(4000, Arc::clone(&pool), NonZeroUsize::MIN);
        let first = cache
            .admit("a", &[0], &HashMap::from([(0, 800)]), 0)
            .unwrap();
        // The fill decodes and charges its whole grant to the pool.
        let claimed = cache
            .claim_fill_batch("a", data(&[0], 100).remove(0))
            .unwrap();
        let charged = pool.limit_bytes() - pool.free_bytes();
        assert!((800..=900).contains(&charged), "charged {charged}");
        // 3000 is free in the pool and in the budget. Counting the first grant
        // against the pool a second time would leave only 2200, so this fill
        // would have to displace someone; there is no one, so it would fail.
        let second = cache
            .admit("b", &[0], &HashMap::from([(0, 3000)]), 0)
            .unwrap();
        assert_eq!(cache.stats().evictions, 0);
        drop((first, second, claimed));
        assert_eq!(pending(&cache), 0);
        assert!(cache.inner.lock().unwrap().fills.is_empty());
    }

    #[tokio::test]
    async fn a_fills_grant_is_returned_on_every_outcome() {
        let col = data(&[0], 8)[0].column(0).get_array_memory_size();
        let estimate = HashMap::from([(0, col)]);
        let cache = DecodedColumnCache::new(col * 8);

        load_column_zero(&cache, "stored", 8, col).await.unwrap();
        assert_eq!(pending(&cache), 0, "after a stored fill");

        let failed = cache
            .get_or_load_at(
                "failed",
                "failed",
                schema(),
                &[0],
                FillSizes {
                    estimated_bytes: &estimate,
                    row_group_bytes: &HashMap::new(),
                },
                |_| async { Err(DataFusionError::Internal("loader failed".into())) },
            )
            .await;
        assert!(failed.is_err());
        assert_eq!(pending(&cache), 0, "after a loader error");

        let cancelled = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            cache.get_or_load_at(
                "cancelled",
                "cancelled",
                schema(),
                &[0],
                FillSizes {
                    estimated_bytes: &estimate,
                    row_group_bytes: &HashMap::new(),
                },
                |_| {
                    assert_eq!(pending(&cache), col, "the grant is held while decoding");
                    std::future::pending::<Result<Vec<RecordBatch>>>()
                },
            ),
        )
        .await;
        assert!(cancelled.is_err(), "the fill was still decoding");
        assert_eq!(pending(&cache), 0, "after a cancelled fill");
    }

    #[tokio::test]
    async fn a_second_admission_sees_exactly_the_room_the_first_left() {
        let col = data(&[0], 8)[0].column(0).get_array_memory_size();
        let cache = DecodedColumnCache::new(col * 3);
        load_column_zero(&cache, "resident", 8, col).await.unwrap();
        for _ in 0..3 {
            assert!(
                cache
                    .get_cached("resident", &schema(), &[0])
                    .unwrap()
                    .is_some()
            );
        }
        // Two columns fit in the two free slots; a third would need the
        // resident, which is more popular than either newcomer.
        let first = cache
            .admit("a", &[0], &HashMap::from([(0, col * 2)]), 0)
            .unwrap();
        assert_eq!(pending(&cache), col * 2);
        assert!(
            cache
                .admit("b", &[0], &HashMap::from([(0, col)]), 0)
                .is_err()
        );
        assert_eq!(
            cache.stats().evictions,
            0,
            "no entry is evicted for nothing"
        );
        drop(first);
        assert_eq!(pending(&cache), 0);
        assert!(
            cache
                .admit("b", &[0], &HashMap::from([(0, col)]), 0)
                .is_ok()
        );
    }

    #[tokio::test]
    async fn an_underestimated_fill_does_not_take_room_granted_to_another() {
        let col = data(&[0], 8)[0].column(0).get_array_memory_size();
        let cache = DecodedColumnCache::new(col * 3);
        let granted = cache
            .admit("granted", &[0], &HashMap::from([(0, col * 2)]), 0)
            .unwrap();
        // Estimated at one column, it decodes to three: only one column of room
        // is not promised to the other fill, so it is dropped, not stored.
        let served = load_column_zero(&cache, "wide", 24, col).await.unwrap();
        assert_eq!(served[0].num_rows(), 24);
        assert_eq!(cache.stats().entries, 0);
        assert_eq!(pending(&cache), col * 2, "the other grant is untouched");
        drop(granted);
        assert_eq!(pending(&cache), 0);
    }

    #[test]
    fn access_counts_decay_and_the_table_stays_bounded() {
        let mut inner = Inner::default();
        let idle = ("idle".to_owned(), 0);
        let hot = ("hot".to_owned(), 0);
        inner.record_access(&idle);
        let window = DECAY_ACCESSES_PER_ENTRY * MIN_DECAY_ENTRIES;
        for _ in 0..window - 2 {
            inner.record_access(&hot);
        }
        assert_eq!(inner.frequency_of(&hot), u32::try_from(window - 2).unwrap());
        assert_eq!(inner.seen.len(), 2);
        // The access that completes the window halves every count.
        inner.record_access(&hot);
        assert_eq!(
            inner.frequency_of(&idle),
            0,
            "an idle key's count decays to zero"
        );
        assert!(!inner.seen.contains_key(&idle), "and the key is dropped");
        assert_eq!(
            inner.frequency_of(&hot),
            u32::try_from((window - 1) / 2).unwrap()
        );
        assert_eq!(inner.seen.len(), 1);
        assert_eq!(inner.accesses_since_decay, 0);
    }

    #[tokio::test]
    async fn oversized_column_is_served_but_never_retained() {
        let one_column_bytes = data(&[0], 8)[0].column(0).get_array_memory_size();
        let cache = DecodedColumnCache::new(one_column_bytes);
        // Estimated to fit, it decodes larger than the whole budget: it is
        // served to the query but cannot be retained.
        let huge = load_column_zero(&cache, "huge", 1000, one_column_bytes)
            .await
            .unwrap();
        assert_eq!(huge[0].num_rows(), 1000);
        assert_eq!(cache.stats().entries, 0);
        assert_eq!(cache.stats().bytes, 0);
        // Its measured size is remembered, so the next request is refused
        // before decoding.
        let refused = cache
            .get_or_load_at(
                "huge",
                "huge",
                schema(),
                &[0],
                FillSizes {
                    estimated_bytes: &HashMap::from([(0, one_column_bytes)]),
                    row_group_bytes: &HashMap::new(),
                },
                |_| async move { Err(DataFusionError::Internal("must not decode".into())) },
            )
            .await
            .unwrap_err();
        assert!(crate::cache_memory_pool::is_cache_admission_denied(
            &refused
        ));
    }

    #[tokio::test]
    async fn coalesces_concurrent_file_loads() {
        let cache = Arc::new(DecodedColumnCache::new(1 << 20));
        let loads = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let cache = Arc::clone(&cache);
            let loads = Arc::clone(&loads);
            tasks.push(tokio::spawn(async move {
                cache
                    .get_or_load("file", schema(), &[0], &est(&[0]), |missing| async move {
                        loads.fetch_add(1, Ordering::SeqCst);
                        tokio::task::yield_now().await;
                        Ok(data(&missing, 10))
                    })
                    .await
                    .unwrap();
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(loads.load(Ordering::SeqCst), 1);
        assert_eq!(cache.stats().hits, 7);
        assert!(cache.inner.lock().unwrap().loads.is_empty());
    }

    #[tokio::test]
    async fn disabled_cache_always_loads_and_retains_nothing() {
        let cache = DecodedColumnCache::new(0);
        for _ in 0..2 {
            cache
                .get_or_load("file", schema(), &[0], &est(&[0]), |missing| async move {
                    Ok(data(&missing, 10))
                })
                .await
                .unwrap();
        }
        assert_eq!(cache.stats().entries, 0);
        assert_eq!(cache.stats().bytes, 0);
    }

    #[tokio::test]
    async fn rejects_changed_physical_row_counts_without_caching_misaligned_columns() {
        let cache = DecodedColumnCache::new(1 << 20);
        cache
            .get_or_load("file", schema(), &[0], &est(&[0]), |missing| async move {
                Ok(data(&missing, 10))
            })
            .await
            .unwrap();
        let result = cache
            .get_or_load(
                "file",
                schema(),
                &[0, 1],
                &est(&[0, 1]),
                |missing| async move { Ok(data(&missing, 9)) },
            )
            .await;
        assert!(result.is_err());
        assert!(!cache.contains_columns("file", &[1]));
        assert!(cache.contains_columns("file", &[0]));
    }

    #[tokio::test]
    async fn canceled_loader_releases_file_lock_and_fill_permit() {
        let cache = Arc::new(DecodedColumnCache::new(1 << 20));
        let available = cache.fills.available_permits();
        let started = Arc::new(tokio::sync::Notify::new());
        let task = {
            let cache = Arc::clone(&cache);
            let started = Arc::clone(&started);
            tokio::spawn(async move {
                cache
                    .get_or_load("file", schema(), &[0], &est(&[0]), |_| async move {
                        started.notify_one();
                        futures::future::pending::<Result<Vec<RecordBatch>>>().await
                    })
                    .await
            })
        };
        started.notified().await;
        assert_eq!(cache.fills.available_permits(), available - 1);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(cache.fills.available_permits(), available);
        assert!(cache.inner.lock().unwrap().loads.is_empty());
        cache
            .get_or_load("file", schema(), &[0], &est(&[0]), |missing| async move {
                Ok(data(&missing, 10))
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn rejects_mismatched_disjoint_cached_projections_without_panicking() {
        let cache = DecodedColumnCache::new(1 << 20);
        cache
            .get_or_load(
                "bad-identity",
                schema(),
                &[0],
                &est(&[0]),
                |missing| async move { Ok(data(&missing, 10)) },
            )
            .await
            .unwrap();
        cache
            .get_or_load(
                "bad-identity",
                schema(),
                &[1],
                &est(&[1]),
                |missing| async move { Ok(data(&missing, 9)) },
            )
            .await
            .unwrap();
        assert!(
            cache
                .get_cached("bad-identity", &schema(), &[0, 1])
                .is_err()
        );
    }

    #[tokio::test]
    async fn invalidates_all_location_versions_without_evicting_unrelated_files() {
        let cache = DecodedColumnCache::new(1 << 20);
        for (location, key) in [
            ("/retired.parquet", "v1"),
            ("/retired.parquet", "v2"),
            ("/live.parquet", "other"),
        ] {
            cache
                .get_or_load_at(
                    location,
                    key,
                    schema(),
                    &[0],
                    FillSizes {
                        estimated_bytes: &est(&[0]),
                        row_group_bytes: &HashMap::new(),
                    },
                    |missing| async move { Ok(data(&missing, 10)) },
                )
                .await
                .unwrap();
        }
        cache.invalidate_location("/retired.parquet");
        assert!(!cache.contains_columns("v1", &[0]));
        assert!(!cache.contains_columns("v2", &[0]));
        assert!(cache.contains_columns("other", &[0]));
        assert_eq!(cache.stats().entries, 1);
    }

    #[tokio::test]
    async fn empty_files_emit_no_batches_and_retain_no_entries() {
        let cache = DecodedColumnCache::new(1 << 20);
        let batches = cache
            .get_or_load("empty", schema(), &[0], &est(&[0]), |missing| async move {
                Ok(data(&missing, 0))
            })
            .await
            .unwrap();
        assert!(batches.is_empty());
        assert_eq!(cache.stats().entries, 0);
        assert_eq!(cache.stats().bytes, 0);
        assert!(cache.inner.lock().unwrap().locations.is_empty());
    }

    #[tokio::test]
    async fn retiring_location_prevents_inflight_fill_from_repopulating_cache() {
        let cache = Arc::new(DecodedColumnCache::new(1 << 20));
        let started = Arc::new(tokio::sync::Notify::new());
        let finish = Arc::new(tokio::sync::Notify::new());
        let task = {
            let cache = Arc::clone(&cache);
            let started = Arc::clone(&started);
            let finish = Arc::clone(&finish);
            tokio::spawn(async move {
                cache
                    .get_or_load_at(
                        "s3://bucket/retired",
                        "v1",
                        schema(),
                        &[0],
                        FillSizes {
                            estimated_bytes: &est(&[0]),
                            row_group_bytes: &HashMap::new(),
                        },
                        |missing| async move {
                            started.notify_one();
                            finish.notified().await;
                            Ok(data(&missing, 10))
                        },
                    )
                    .await
                    .unwrap()
            })
        };
        started.notified().await;
        cache.invalidate_location("s3://bucket/retired");
        finish.notify_one();
        let batches = task.await.unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
        assert_eq!(cache.stats().entries, 0);
        assert_eq!(cache.stats().bytes, 0);
        assert!(cache.inner.lock().unwrap().locations.is_empty());
    }
}
