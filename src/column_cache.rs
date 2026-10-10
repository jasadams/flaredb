// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
// SPDX-License-Identifier: Apache-2.0

//! Shared byte-bounded cache of unfiltered physical Parquet columns.
//!
//! Callers must identify immutable file contents in `file_key` and load the
//! entire file in physical row order. Filters, validity and limits belong AFTER
//! this cache. The retention cap is separate from the shared memory pool: buffer
//! reservations survive eviction until the final Arrow reference is released.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, Weak};

use datafusion::arrow::array::{ArrayRef, RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result};

use crate::cache_memory_pool::SharedCacheMemoryPool;

type ColumnKey = (String, usize);

#[derive(Debug)]
struct Column {
    arrays: Vec<ArrayRef>,
    row_ends: Vec<usize>,
    rows: usize,
    bytes: usize,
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

#[derive(Debug, Default)]
struct Inner {
    columns: HashMap<ColumnKey, Arc<Column>>,
    lru: BTreeSet<(u64, ColumnKey)>,
    access_ticks: HashMap<ColumnKey, u64>,
    tick: u64,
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
        let reclaimer: Arc<dyn crate::cache_memory_pool::WorkerCacheReclaimer> = cache.clone();
        pool.register_cache_reclaimer(Arc::downgrade(&reclaimer));
        drop(pool);
        cache
    }

    /// Standalone retention-only caches have no query pool. Production uses
    /// `with_memory_pool` to account both pinned and retained decoded data.
    #[must_use]
    pub fn memory_pool(&self) -> Option<Arc<SharedCacheMemoryPool>> {
        self.memory_pool.as_ref().map(Arc::clone)
    }

    /// Return the attached pool only when worker allocation policy was enabled
    /// explicitly. Automatic storage/ingestion admission uses this accessor;
    /// [`memory_pool`](Self::memory_pool) retains legacy query/cache ownership.
    #[must_use]
    pub fn worker_memory_pool(&self) -> Option<Arc<SharedCacheMemoryPool>> {
        self.memory_pool
            .as_ref()
            .filter(|pool| pool.has_worker_policy())
            .map(Arc::clone)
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
        let mut inner = match self.inner.try_lock() {
            Ok(inner) => inner,
            Err(std::sync::TryLockError::Poisoned(error)) => error.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return false,
        };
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
            inner.stats.hits += 1;
            inner.touch((file_key.to_owned(), index));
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
        loader: F,
    ) -> Result<Vec<RecordBatch>>
    where
        F: FnOnce(Vec<usize>) -> Fut,
        Fut: Future<Output = Result<Vec<RecordBatch>>>,
    {
        self.get_or_load_at(file_key, file_key, schema, projection, loader)
            .await
    }

    /// Load a version fingerprint associated with its logical storage location.
    /// Lifecycle invalidation uses the location; ordinary lookups use the
    /// immutable version fingerprint and retain per-column reuse.
    ///
    /// # Errors
    /// Propagates loader errors and rejects mismatched schemas or row counts.
    pub async fn get_or_load_at<F, Fut>(
        &self,
        location: &str,
        file_key: &str,
        schema: SchemaRef,
        projection: &[usize],
        loader: F,
    ) -> Result<Vec<RecordBatch>>
    where
        F: FnOnce(Vec<usize>) -> Fut,
        Fut: Future<Output = Result<Vec<RecordBatch>>>,
    {
        self.get_or_try_load_at(
            location,
            file_key,
            schema,
            projection,
            |missing| async move { loader(missing).await.map(Some) },
        )
        .await?
        .ok_or_else(|| DataFusionError::Internal("unconditional cache loader bypassed".into()))
    }

    /// Fill under the file lock and shared permit, or explicitly bypass retention.
    /// A bypass publishes no columns; loader errors remain errors.
    ///
    /// # Errors
    /// Propagates loader errors and rejects mismatched schemas or row counts.
    pub(crate) async fn get_or_try_load_at<F, Fut>(
        &self,
        location: &str,
        file_key: &str,
        schema: SchemaRef,
        projection: &[usize],
        loader: F,
    ) -> Result<Option<Vec<RecordBatch>>>
    where
        F: FnOnce(Vec<usize>) -> Fut,
        Fut: Future<Output = Result<Option<Vec<RecordBatch>>>>,
    {
        let projected_schema = Arc::new(schema.project(projection)?);
        // Preserve zero-column row counts and avoid caching COUNT(*) scans.
        if self.budget == 0 || projection.is_empty() {
            return loader(projection.to_vec()).await;
        }
        if let Some(batches) = self.get_cached(file_key, &schema, projection)? {
            return Ok(Some(batches));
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
            let Some(batches) = loader(missing.clone()).await? else {
                return Ok(None);
            };
            let batches = batches
                .into_iter()
                .map(|batch| self.claim_batch(batch))
                .collect::<Result<Vec<_>>>()?;
            drop(permit);
            self.store_missing(&schema, &missing, &batches, &mut columns, &lease)?;
        }
        drop(schema);
        let ordered: Vec<_> = projection
            .iter()
            .map(|index| Arc::clone(&columns[index]))
            .collect();
        assemble(&projected_schema, &ordered).map(Some)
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
        let mut decoded_bytes = 0usize;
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
            decoded_bytes += bytes;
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
            self.insert((lease.key.clone(), index), Arc::clone(&column), lease);
            columns.insert(index, column);
        }
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.stats.decoded_rows +=
            u64::try_from(rows).map_err(|error| DataFusionError::External(Box::new(error)))?;
        inner.stats.decoded_bytes += u64::try_from(decoded_bytes)
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        drop(inner);
        Ok(())
    }

    fn insert(&self, key: ColumnKey, column: Arc<Column>, lease: &FileLoadLease<'_>) {
        // An oversized column is usable for this query but must not displace
        // the working set when it cannot be retained itself.
        if column.rows == 0 || column.bytes > self.budget {
            return;
        }
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !inner
            .locations
            .get(&lease.location)
            .is_some_and(|state| Arc::ptr_eq(&state.generation, &lease.generation))
        {
            return;
        }
        while column.bytes > self.budget - inner.stats.bytes {
            let Some((_, old_key)) = inner.lru.pop_first() else {
                break;
            };
            inner.remove_column(&old_key);
            inner.stats.evictions += 1;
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
        inner.columns.insert(key.clone(), column);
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

impl crate::cache_memory_pool::WorkerCacheReclaimer for DecodedColumnCache {
    fn reclaim_one(&self) -> bool {
        Self::reclaim_one(self)
    }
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
            .get_or_load("file", schema(), &[0], |missing| async move {
                assert_eq!(missing, vec![0]);
                Ok(data(&missing, 10))
            })
            .await
            .unwrap();
        let result = cache
            .get_or_load("file", schema(), &[1, 0], |missing| async move {
                assert_eq!(missing, vec![1]);
                let batch = data(&missing, 10).remove(0);
                Ok(vec![batch.slice(0, 3), batch.slice(3, 7)])
            })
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

    #[tokio::test]
    async fn evicts_lru_and_bypasses_oversized_columns() {
        let one_column_bytes = data(&[0], 8)[0].column(0).get_array_memory_size();
        let cache = DecodedColumnCache::new(one_column_bytes);
        for key in ["old", "new"] {
            cache
                .get_or_load(key, schema(), &[0], |missing| async move {
                    Ok(data(&missing, 8))
                })
                .await
                .unwrap();
        }
        assert_eq!(cache.stats().entries, 1);
        assert_eq!(cache.stats().evictions, 1);
        cache
            .get_or_load("huge", schema(), &[0], |missing| async move {
                Ok(data(&missing, 1000))
            })
            .await
            .unwrap();
        assert_eq!(cache.stats().entries, 1);
        assert!(cache.stats().bytes <= one_column_bytes);
        cache.remove_file("new");
        assert_eq!(cache.stats().bytes, 0);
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
                    .get_or_load("file", schema(), &[0], |missing| async move {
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
                .get_or_load("file", schema(), &[0], |missing| async move {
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
            .get_or_load("file", schema(), &[0], |missing| async move {
                Ok(data(&missing, 10))
            })
            .await
            .unwrap();
        let result = cache
            .get_or_load("file", schema(), &[0, 1], |missing| async move {
                Ok(data(&missing, 9))
            })
            .await;
        assert!(result.is_err());
        assert!(!cache.contains_columns("file", &[1]));
        assert!(cache.contains_columns("file", &[0]));
    }

    #[tokio::test]
    async fn typed_bypass_publishes_nothing_and_preserves_loader_errors() {
        let cache = DecodedColumnCache::new(1 << 20);
        let permits = cache.fills.available_permits();
        let bypass = cache
            .get_or_try_load_at("file", "file", schema(), &[0], |_| async { Ok(None) })
            .await
            .unwrap();
        assert!(bypass.is_none());
        assert_eq!(cache.stats().entries, 0);
        assert_eq!(cache.fills.available_permits(), permits);
        assert!(cache.inner.lock().unwrap().loads.is_empty());
        let error = cache
            .get_or_try_load_at("file", "file", schema(), &[0], |_| async {
                Err(DataFusionError::Execution("immutable reader failed".into()))
            })
            .await
            .unwrap_err();
        assert!(error.to_string().contains("immutable reader failed"));
        assert_eq!(cache.stats().entries, 0);
        assert_eq!(cache.fills.available_permits(), permits);
    }

    #[tokio::test]
    async fn preparation_is_fill_bounded_and_cancellation_releases_owned_grants() {
        use crate::cache_memory_pool::WorkerMemoryKind;
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(1 << 20, 0, 0).unwrap());
        let cache =
            DecodedColumnCache::with_memory_pool(1 << 19, Arc::clone(&pool), NonZeroUsize::MIN);
        let started = Arc::new(tokio::sync::Notify::new());
        let preparations = Arc::new(AtomicUsize::new(0));
        let first = {
            let cache = Arc::clone(&cache);
            let pool = Arc::clone(&pool);
            let started = Arc::clone(&started);
            let preparations = Arc::clone(&preparations);
            tokio::spawn(async move {
                cache
                    .get_or_try_load_at("first", "first", schema(), &[0], |_| async move {
                        let _workspace = pool.try_reserve(WorkerMemoryKind::QueryScratch, 4096)?;
                        preparations.fetch_add(1, Ordering::SeqCst);
                        started.notify_one();
                        futures::future::pending::<Result<Option<Vec<RecordBatch>>>>().await
                    })
                    .await
            })
        };
        started.notified().await;
        assert_eq!(pool.snapshot().query_bytes, 4096);
        let second = {
            let cache = Arc::clone(&cache);
            let preparations = Arc::clone(&preparations);
            tokio::spawn(async move {
                cache
                    .get_or_try_load_at("second", "second", schema(), &[0], |missing| async move {
                        preparations.fetch_add(1, Ordering::SeqCst);
                        Ok(Some(data(&missing, 3)))
                    })
                    .await
            })
        };
        // Observe that both leases exist, so the second has reached permit wait.
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if cache.inner.lock().unwrap().loads.len() == 2 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("second fill reaches the occupied permit");
        assert_eq!(preparations.load(Ordering::SeqCst), 1);
        assert_eq!(cache.fills.available_permits(), 0);
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        assert!(second.await.unwrap().unwrap().is_some());
        assert_eq!(pool.snapshot().query_bytes, 0);
        assert_eq!(preparations.load(Ordering::SeqCst), 2);
        assert_eq!(cache.fills.available_permits(), 1);
        assert!(cache.inner.lock().unwrap().loads.is_empty());
        let retry = cache
            .get_or_try_load_at("first", "first", schema(), &[0], |missing| async move {
                Ok(Some(data(&missing, 3)))
            })
            .await
            .unwrap();
        assert!(retry.is_some());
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
                    .get_or_load("file", schema(), &[0], |_| async move {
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
            .get_or_load("file", schema(), &[0], |missing| async move {
                Ok(data(&missing, 10))
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn rejects_mismatched_disjoint_cached_projections_without_panicking() {
        let cache = DecodedColumnCache::new(1 << 20);
        cache
            .get_or_load("bad-identity", schema(), &[0], |missing| async move {
                Ok(data(&missing, 10))
            })
            .await
            .unwrap();
        cache
            .get_or_load("bad-identity", schema(), &[1], |missing| async move {
                Ok(data(&missing, 9))
            })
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
                .get_or_load_at(location, key, schema(), &[0], |missing| async move {
                    Ok(data(&missing, 10))
                })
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
            .get_or_load("empty", schema(), &[0], |missing| async move {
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
