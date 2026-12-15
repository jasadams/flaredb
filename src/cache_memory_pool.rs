// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
// SPDX-License-Identifier: Apache-2.0

//! One worker-local memory budget shared by query operators and decoded storage
//! buffers. Queries reclaim idle cache entries before the normal spill policy.

use std::collections::HashMap;
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

use datafusion::arrow::array::ArrayData;
use datafusion::arrow::array::{Array, RecordBatch, RecordBatchOptions, make_array};
use datafusion::arrow::buffer::{BooleanBuffer, Buffer, NullBuffer};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::{
    FairSpillPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation, TrackConsumersPool,
};

use crate::column_cache::DecodedColumnCache;

/// Consumer name of the reservations that hold decoded column buffers.
const CACHE_FILL_CONSUMER: &str = "decoded-column-buffers";
/// Consumer name of the Parquet decoder's in-flight fetch reservation.
const PARQUET_DECODE_CONSUMER: &str = "parquet-decode-buffers";

/// A Parquet decoder fetch that the shared pool refused. Distinct from a cache
/// fill's admission denial: a decoder refusal fails the query, it never
/// re-streams a file uncached.
#[derive(Debug)]
pub(crate) struct DecoderRefusal {
    bytes: usize,
    limit: Option<usize>,
    reserved: usize,
}

impl fmt::Display for DecoderRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.limit {
            Some(limit) => write!(
                formatter,
                "Parquet decoder fetch refused: {} bytes requested, shared memory limit {} bytes (--memory-limit), {} reserved",
                self.bytes, limit, self.reserved
            ),
            None => write!(
                formatter,
                "Parquet decoder fetch refused: {} bytes requested, no finite shared memory limit (--memory-limit), {} reserved",
                self.bytes, self.reserved
            ),
        }
    }
}

impl std::error::Error for DecoderRefusal {}

/// One scan stream's reservation for what its Parquet decoder holds from
/// storage. It is registered once and resized between fetches, so the room is
/// never released to other consumers and asked for again; dropping it frees it.
#[derive(Debug)]
pub(crate) struct DecodeReservation {
    reservation: MemoryReservation,
    limit: Option<usize>,
    pool: Arc<dyn MemoryPool>,
}

impl DecodeReservation {
    pub(crate) fn new(pool: &Arc<dyn MemoryPool>) -> Self {
        let limit = match pool.memory_limit() {
            MemoryLimit::Finite(limit) if limit != usize::MAX => Some(limit),
            _ => None,
        };
        Self {
            reservation: MemoryConsumer::new(PARQUET_DECODE_CONSUMER).register(pool),
            limit,
            pool: Arc::clone(pool),
        }
    }

    /// Make the reservation exactly `bytes`, growing from the shared pool
    /// (reclaiming idle cached columns when needed) or returning the
    /// difference. A size larger than the whole limit is refused before any
    /// reclaim, so a request that can never fit does not evict a warm cache.
    /// A refused growth leaves the reservation as it was.
    ///
    /// # Errors
    /// Returns a [`DecoderRefusal`] naming the bytes wanted, the pool limit and
    /// the bytes currently reserved.
    pub(crate) fn try_resize(&self, bytes: usize) -> Result<(), DecoderRefusal> {
        let refusal = |pool: &Arc<dyn MemoryPool>, limit| DecoderRefusal {
            bytes,
            limit,
            reserved: pool.reserved(),
        };
        if self.limit.is_some_and(|limit| bytes > limit) {
            return Err(refusal(&self.pool, self.limit));
        }
        self.reservation
            .try_resize(bytes)
            .map_err(|_| refusal(&self.pool, self.limit))
    }
}

/// A decoder refusal as a root resources-exhausted error; any other error as is.
pub(crate) fn surface_decoder_refusal(error: DataFusionError) -> DataFusionError {
    decoder_refusal_message(&error).map_or(error, DataFusionError::ResourcesExhausted)
}

/// The message of a [`DecoderRefusal`], or of a resources-exhausted error that
/// already carries one, found anywhere in an error's source chain, so a scan
/// can surface it as a root resources-exhausted error.
pub(crate) fn decoder_refusal_message(error: &(dyn std::error::Error + 'static)) -> Option<String> {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(current) = source {
        if let Some(refusal) = current.downcast_ref::<DecoderRefusal>() {
            return Some(refusal.to_string());
        }
        if let Some(DataFusionError::ResourcesExhausted(message)) =
            current.downcast_ref::<DataFusionError>()
        {
            return Some(message.clone());
        }
        source = current.source();
    }
    None
}

/// Retains spill fairness and consumer diagnostics while enforcing the total
/// across both spillable query reservations and unspillable decoded buffers.
#[derive(Debug)]
pub struct SharedCacheMemoryPool {
    limit: usize,
    inner: TrackConsumersPool<FairSpillPool>,
    total: Mutex<usize>,
    peak: AtomicUsize,
    /// Bytes the Parquet decoders hold now, and the most they have held at once.
    decode_reserved: AtomicUsize,
    decode_peak: AtomicUsize,
    cache: Mutex<Weak<DecodedColumnCache>>,
    buffers: Mutex<HashMap<usize, Weak<BufferLease>>>,
}

impl SharedCacheMemoryPool {
    #[must_use]
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            inner: TrackConsumersPool::new(FairSpillPool::new(limit), NonZeroUsize::MIN),
            total: Mutex::new(0),
            peak: AtomicUsize::new(0),
            decode_reserved: AtomicUsize::new(0),
            decode_peak: AtomicUsize::new(0),
            cache: Mutex::new(Weak::new()),
            buffers: Mutex::new(HashMap::new()),
        }
    }

    #[must_use]
    pub const fn limit_bytes(&self) -> usize {
        self.limit
    }

    /// The consumers holding memory, as the pool reports them in its errors.
    #[cfg(test)]
    pub(crate) fn consumers_report(&self) -> String {
        self.inner.report_top(32)
    }

    /// The most the Parquet decoders have held at once. Cache admission keeps
    /// this much of the pool out of retention, so a scan's next fetch never has
    /// to evict what the cache holds.
    #[must_use]
    pub fn decode_peak_bytes(&self) -> usize {
        self.decode_peak.load(Ordering::Relaxed)
    }

    /// What the Parquet decoders hold right now.
    #[must_use]
    pub fn decode_reserved_bytes(&self) -> usize {
        self.decode_reserved.load(Ordering::Relaxed)
    }

    fn note_decode_growth(&self, reservation: &MemoryReservation, additional: usize) {
        if reservation.consumer().name() == PARQUET_DECODE_CONSUMER {
            let now = self
                .decode_reserved
                .fetch_add(additional, Ordering::Relaxed)
                + additional;
            self.decode_peak.fetch_max(now, Ordering::Relaxed);
        }
    }

    /// Memory the pool can still grant without reclaiming anything.
    #[must_use]
    pub fn free_bytes(&self) -> usize {
        self.limit.saturating_sub(self.reserved())
    }

    #[must_use]
    pub fn peak_reserved_bytes(&self) -> usize {
        self.peak.load(Ordering::Relaxed)
    }

    pub(crate) fn attach_cache(&self, cache: Weak<DecodedColumnCache>) {
        *self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = cache;
    }

    fn reclaim_one(&self) -> bool {
        let cache = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .upgrade();
        cache.is_some_and(|cache| cache.reclaim_one())
    }

    /// Attach checked reservations to actual Arrow backing buffers. Repeated
    /// claims share existing reservations, including slices and nested arrays.
    ///
    /// # Errors
    /// Returns an admission error if the decoded buffers do not fit in free pool memory,
    /// or an Arrow error if reconstructing the unchanged data layout fails.
    pub fn claim_batch(self: &Arc<Self>, batch: RecordBatch) -> Result<RecordBatch> {
        let columns = batch
            .columns()
            .iter()
            .map(|array| self.claim_data(array.to_data()).map(make_array))
            .collect::<Result<Vec<_>>>()?;
        let schema = batch.schema();
        let rows = batch.num_rows();
        drop(batch);
        Ok(RecordBatch::try_new_with_options(
            schema,
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?)
    }

    /// Bytes-owned buffers report zero Arrow capacity. Restore their charged
    /// backing sizes for cache retention accounting, including nested/null data.
    pub(crate) fn array_memory_size(&self, array: &dyn Array) -> usize {
        array.get_array_memory_size() + self.claimed_capacity(&array.to_data())
    }

    fn claimed_capacity(&self, data: &ArrayData) -> usize {
        let buffers = data
            .buffers()
            .iter()
            .chain(data.nulls().map(NullBuffer::buffer));
        let own: usize = buffers
            .map(|buffer| {
                let key = buffer.data_ptr().as_ptr() as usize;
                let lease = self
                    .buffers
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(&key)
                    .and_then(Weak::upgrade);
                lease.map_or(0, |lease| {
                    lease.reservation.size().saturating_sub(buffer.capacity())
                })
            })
            .sum();
        own + data
            .child_data()
            .iter()
            .map(|child| self.claimed_capacity(child))
            .sum::<usize>()
    }

    fn claim_data(self: &Arc<Self>, data: ArrayData) -> Result<ArrayData> {
        let buffers = data
            .buffers()
            .iter()
            .map(|buffer| self.claim_buffer(buffer))
            .collect::<Result<Vec<_>>>()?;
        let children = data
            .child_data()
            .iter()
            .map(|child| self.claim_data(child.clone()))
            .collect::<Result<Vec<_>>>()?;
        let nulls = data
            .nulls()
            .map(|nulls| {
                self.claim_buffer(nulls.buffer()).map(|buffer| {
                    NullBuffer::new(BooleanBuffer::new(buffer, nulls.offset(), nulls.len()))
                })
            })
            .transpose()?;
        Ok(data
            .into_builder()
            .buffers(buffers)
            .child_data(children)
            .nulls(nulls)
            .build()?)
    }

    fn claim_buffer(self: &Arc<Self>, buffer: &Buffer) -> Result<Buffer> {
        if buffer.is_empty() && buffer.capacity() == 0 {
            return Ok(buffer.clone());
        }
        let key = buffer.data_ptr().as_ptr() as usize;
        let existing = self
            .buffers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&key)
            .and_then(Weak::upgrade);
        let lease = existing.map_or_else(|| self.reserve_buffer(key, buffer), Ok)?;
        let wrapped = Buffer::from(bytes::Bytes::from_owner(BufferOwner {
            buffer: buffer.clone(),
            _lease: Arc::clone(&lease),
        }));
        let alias = wrapped.data_ptr().as_ptr() as usize;
        if alias != key {
            let inserted = {
                let mut buffers = self
                    .buffers
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let existing = buffers
                    .get(&alias)
                    .is_some_and(|existing| std::ptr::eq(existing.as_ptr(), Arc::as_ptr(&lease)));
                if !existing {
                    buffers.insert(alias, Arc::downgrade(&lease));
                }
                drop(buffers);
                !existing
            };
            if inserted {
                lease
                    .aliases
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(alias);
            }
        }
        Ok(wrapped)
    }

    fn reserve_buffer(self: &Arc<Self>, key: usize, buffer: &Buffer) -> Result<Arc<BufferLease>> {
        let pool: Arc<dyn MemoryPool> = Arc::clone(self) as Arc<dyn MemoryPool>;
        let reservation = MemoryConsumer::new(CACHE_FILL_CONSUMER).register(&pool);
        reservation
            .try_grow(buffer.capacity().max(buffer.len()))
            .map_err(|error| DataFusionError::External(Box::new(CacheAdmissionDenied(error))))?;
        let lease = Arc::new(BufferLease {
            _backing: buffer.clone(),
            reservation,
            pool: Arc::downgrade(self),
            aliases: Mutex::new(vec![key]),
        });
        let previous = {
            let mut buffers = self
                .buffers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let previous = buffers.get(&key).and_then(Weak::upgrade);
            let previous = previous.map_or_else(
                || {
                    buffers.insert(key, Arc::downgrade(&lease));
                    None
                },
                Some,
            );
            drop(buffers);
            previous
        };
        Ok(previous.unwrap_or(lease))
    }
}

impl fmt::Display for SharedCacheMemoryPool {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "shared-cache({})", self.inner)
    }
}

impl MemoryPool for SharedCacheMemoryPool {
    fn name(&self) -> &'static str {
        "shared-cache"
    }
    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer);
    }
    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer);
    }
    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        // The DataFusion trait cannot deny infallible growth. Reclaim idle
        // buffers first, then record any unavoidable pinned/transient overcommit.
        while additional > self.limit.saturating_sub(self.reserved()) && self.reclaim_one() {}
        let mut total = self
            .total
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.inner.grow(reservation, additional);
        self.note_decode_growth(reservation, additional);
        *total += additional;
        self.peak.fetch_max(*total, Ordering::Relaxed);
    }
    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        let mut total = self
            .total
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.inner.shrink(reservation, shrink);
        if reservation.consumer().name() == PARQUET_DECODE_CONSUMER {
            self.decode_reserved.fetch_sub(shrink, Ordering::Relaxed);
        }
        *total -= shrink;
    }
    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        loop {
            let result = {
                let mut total = self
                    .total
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if additional > self.limit.saturating_sub(*total) {
                    let reserved = *total;
                    drop(total);
                    Err(DataFusionError::ResourcesExhausted(format!(
                        "shared memory budget (--memory-limit) {} bytes: {} reserved, {} requested",
                        self.limit, reserved, additional
                    )))
                } else {
                    let result = self.inner.try_grow(reservation, additional).map(|()| {
                        self.note_decode_growth(reservation, additional);
                        *total += additional;
                        self.peak.fetch_max(*total, Ordering::Relaxed);
                    });
                    drop(total);
                    result
                }
            };
            match result {
                Ok(()) => return Ok(()),
                Err(error) => {
                    // Admission already made room for a cache fill by evicting
                    // less popular entries (see `DecodedColumnCache::admit`). A
                    // fill that still does not fit is denied rather than
                    // evicting more: only query operators reclaim on demand.
                    if reservation.consumer().name() == CACHE_FILL_CONSUMER || !self.reclaim_one() {
                        return Err(error);
                    }
                }
            }
        }
    }
    fn reserved(&self) -> usize {
        *self
            .total
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.limit)
    }
}

#[derive(Debug)]
struct BufferLease {
    // Retain the allocation through alias removal, preventing address reuse
    // while another thread could still upgrade the weak registry entry.
    _backing: Buffer,
    reservation: MemoryReservation,
    pool: Weak<SharedCacheMemoryPool>,
    aliases: Mutex<Vec<usize>>,
}

impl Drop for BufferLease {
    fn drop(&mut self) {
        if let Some(pool) = self.pool.upgrade() {
            let mut buffers = pool
                .buffers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let aliases = self
                .aliases
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for alias in aliases.iter() {
                if buffers
                    .get(alias)
                    .is_some_and(|weak| std::ptr::eq(weak.as_ptr(), self))
                {
                    buffers.remove(alias);
                }
            }
        }
        // The reservation releases after registry locks have been dropped.
    }
}

struct BufferOwner {
    buffer: Buffer,
    _lease: Arc<BufferLease>,
}

impl AsRef<[u8]> for BufferOwner {
    fn as_ref(&self) -> &[u8] {
        self.buffer.as_slice()
    }
}

/// The error for a cache fill that must stream uncached instead.
pub(crate) fn admission_denied(reason: impl Into<String>) -> DataFusionError {
    DataFusionError::External(Box::new(CacheAdmissionDenied(
        DataFusionError::ResourcesExhausted(reason.into()),
    )))
}

/// A cache-fill admission failure, distinguishable from errors in the reader.
#[derive(Debug)]
struct CacheAdmissionDenied(DataFusionError);

impl fmt::Display for CacheAdmissionDenied {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "shared memory admission denied: {}", self.0)
    }
}

impl std::error::Error for CacheAdmissionDenied {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

pub(crate) fn is_cache_admission_denied(error: &DataFusionError) -> bool {
    matches!(error, DataFusionError::External(error) if error.is::<CacheAdmissionDenied>())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, ArrayRef, Int64Array, StringArray, StructArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    #[test]
    fn recursive_claim_preserves_types_nulls_and_sliced_buffer_pins() {
        let fields = vec![
            Arc::new(Field::new("id", DataType::Int64, true)),
            Arc::new(Field::new("name", DataType::Utf8, true)),
        ];
        let array = StructArray::new(
            fields.clone().into(),
            vec![
                Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("one"), None, Some("three")])) as ArrayRef,
            ],
            None,
        );
        let schema = Arc::new(Schema::new(vec![Field::new(
            "nested",
            DataType::Struct(fields.into()),
            false,
        )]));
        let original = RecordBatch::try_new(schema, vec![Arc::new(array)]).unwrap();
        let pool = Arc::new(SharedCacheMemoryPool::new(1 << 20));
        let claimed = pool.claim_batch(original.clone()).unwrap();
        assert_eq!(claimed, original);
        assert_eq!(
            pool.array_memory_size(claimed.column(0).as_ref()),
            original.column(0).get_array_memory_size(),
            "retention footprint preserves original backing capacities"
        );
        let bytes = pool.reserved();
        assert!(bytes > 0);
        let slice = claimed.slice(1, 1);
        let second = pool.claim_batch(slice).unwrap();
        assert_eq!(
            pool.reserved(),
            bytes,
            "repeated sliced claims share backing reservations"
        );
        drop(original);
        drop(claimed);
        assert_eq!(
            pool.reserved(),
            bytes,
            "nested slice retains all referenced buffers"
        );
        let nested = second
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(nested.column(0).is_null(0));
        assert!(nested.column(1).is_null(0));
        drop(second);
        assert_eq!(pool.reserved(), 0);
        assert!(pool.buffers.lock().unwrap().is_empty());
    }

    #[test]
    fn empty_slice_still_accounts_its_backing_allocation() {
        let values = Int64Array::from(vec![1, 2, 3, 4]);
        let slice = values.slice(0, 0);
        let pool = Arc::new(SharedCacheMemoryPool::new(1 << 20));
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(slice)]).unwrap();
        let batch = pool.claim_batch(batch).unwrap();
        assert!(
            pool.reserved() > 0,
            "zero rows do not imply zero allocated buffers"
        );
        drop(values);
        drop(batch);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn a_decoder_fetch_reserves_once_and_releases_on_drop() {
        let pool = Arc::new(SharedCacheMemoryPool::new(1 << 20));
        let pool_trait: Arc<dyn MemoryPool> = Arc::clone(&pool) as Arc<dyn MemoryPool>;
        let decode = DecodeReservation::new(&pool_trait);
        decode.try_resize(5120).unwrap();
        assert_eq!(pool.reserved(), 5120, "a fetch reserves its bytes");
        decode.try_resize(1000).unwrap();
        assert_eq!(
            pool.reserved(),
            1000,
            "a smaller next fetch gives the rest back"
        );
        drop(decode);
        assert_eq!(pool.reserved(), 0, "the end of the scan releases it");
    }

    #[test]
    fn a_decoder_fetch_larger_than_the_limit_is_refused_without_charging() {
        let pool = Arc::new(SharedCacheMemoryPool::new(1024));
        let pool_trait: Arc<dyn MemoryPool> = Arc::clone(&pool) as Arc<dyn MemoryPool>;
        let error = DecodeReservation::new(&pool_trait)
            .try_resize(2048)
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("2048 bytes requested, shared memory limit 1024 bytes (--memory-limit)"),
            "the refusal names the bytes and the limit: {error}"
        );
        assert_eq!(pool.reserved(), 0, "a refused fetch charges nothing");
        assert_eq!(
            pool.peak_reserved_bytes(),
            0,
            "a refused fetch never raises the peak"
        );
    }

    #[tokio::test]
    async fn a_fetch_bigger_than_the_limit_keeps_the_warm_cache_but_one_that_fits_reclaims_it() {
        use std::collections::HashMap;

        let limit = 1 << 20;
        let pool = Arc::new(SharedCacheMemoryPool::new(limit));
        let pool_trait: Arc<dyn MemoryPool> = Arc::clone(&pool) as Arc<dyn MemoryPool>;
        let cache =
            DecodedColumnCache::with_memory_pool(limit, Arc::clone(&pool), NonZeroUsize::MIN);
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(0..100))],
        )
        .unwrap();
        cache
            .get_or_load(
                "warm",
                Arc::clone(&schema),
                &[0],
                &HashMap::from([(0, 800)]),
                |_| async move { Ok(vec![batch]) },
            )
            .await
            .unwrap();
        assert_eq!(cache.stats().entries, 1);

        // Nothing can make room for more than the whole limit, so the warm
        // entry must survive the refusal.
        let decode = DecodeReservation::new(&pool_trait);
        assert!(decode.try_resize(limit + 1).is_err());
        assert_eq!(cache.stats().entries, 1, "a hopeless fetch evicts nothing");
        assert_eq!(cache.stats().evictions, 0);

        // A fetch that fits only once the idle entry is gone reclaims it.
        decode.try_resize(limit).unwrap();
        assert_eq!(cache.stats().entries, 0, "idle cached columns make room");
        assert_eq!(pool.reserved(), limit);
        drop(decode);
    }

    #[test]
    fn a_decoder_refusal_is_found_through_the_parquet_error_chain() {
        let pool = Arc::new(SharedCacheMemoryPool::new(1024));
        let pool_trait: Arc<dyn MemoryPool> = Arc::clone(&pool) as Arc<dyn MemoryPool>;
        let refusal = DecodeReservation::new(&pool_trait)
            .try_resize(2048)
            .unwrap_err();
        let error =
            DataFusionError::from(parquet::errors::ParquetError::External(Box::new(refusal)));
        let message = decoder_refusal_message(&error).expect("refusal is in the chain");
        assert!(message.contains("2048 bytes requested"));
        assert!(decoder_refusal_message(&DataFusionError::Execution("x".into())).is_none());
    }

    #[test]
    fn dictionary_keys_and_values_are_zero_copy_and_accounted() {
        use datafusion::arrow::array::{DictionaryArray, Int8Array};
        use datafusion::arrow::datatypes::Int8Type;

        let dictionary = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(0), None, Some(1)]),
            Arc::new(StringArray::from(vec!["red", "blue"])),
        )
        .unwrap();
        let data = dictionary.to_data();
        let keys = data.buffers()[0].as_ptr();
        let values = data.child_data()[0].buffers()[1].as_ptr();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "label",
            dictionary.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(dictionary)]).unwrap();
        let pool = Arc::new(SharedCacheMemoryPool::new(1 << 20));
        let claimed = pool.claim_batch(batch).unwrap();
        let claimed_data = claimed.column(0).to_data();
        assert_eq!(claimed_data.buffers()[0].as_ptr(), keys);
        assert_eq!(claimed_data.child_data()[0].buffers()[1].as_ptr(), values);
        assert!(claimed.column(0).is_null(1));
        assert!(pool.reserved() > 0);
        drop(data);
        drop(claimed);
        assert!(
            pool.reserved() > 0,
            "ArrayData copies retain buffer reservations"
        );
        drop(claimed_data);
        assert_eq!(pool.reserved(), 0);
    }
}
