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
use tokio::sync::Notify;

// The metrics crate supports IntoF64 only for integers through u32. Preserve
// the full practical byte range, accepting rounding above 2^53 bytes (8 PiB).
#[expect(
    clippy::cast_precision_loss,
    reason = "byte gauges may round above 8 PiB; admission uses exact usize accounting"
)]
const fn metric_bytes(bytes: usize) -> f64 {
    bytes as f64
}

/// A cache owner that can retire one idle entry without waiting on its locks.
pub trait WorkerCacheReclaimer: std::fmt::Debug + Send + Sync {
    fn reclaim_one(&self) -> bool;
}

/// Allocation policy based on an external observed worker envelope. It owns no
/// scheduling: callers retry or wait on the pool's capacity notifications.
pub trait WorkerAdmissionGate: std::fmt::Debug + Send + Sync {
    fn try_admit(&self, kind: WorkerMemoryKind, bytes: usize, outstanding: usize) -> Result<()>;
    fn allocation_limit(&self, kind: WorkerMemoryKind) -> Option<usize>;
}

/// Explicit worker allocation owner. Seal scratch may consume the configured
/// seal headroom; ingestion, queries and decoded cache buffers may not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerMemoryKind {
    IngestionBuffers,
    NativeIngress,
    DecodedBuffers,
    QueryScratch,
    ResidentMetadata,
    SealScratch,
}

/// Accounted allocations, not process RSS. Infallible `DataFusion` allocations
/// can exceed the admission budget and are reported explicitly.
#[derive(Debug, Clone, Copy, Default)]
pub struct WorkerMemorySnapshot {
    pub total_bytes: usize,
    pub configured_limit_bytes: usize,
    pub unmanaged_headroom_bytes: usize,
    pub seal_headroom_bytes: usize,
    pub query_bytes: usize,
    pub cache_bytes: usize,
    pub ingestion_bytes: usize,
    pub native_ingress_bytes: usize,
    pub metadata_bytes: usize,
    pub seal_scratch_bytes: usize,
    pub peak_bytes: usize,
    pub overcommit_bytes: usize,
    pub non_seal_overcommit_bytes: usize,
    pub infallible_overcommit_events: usize,
}

#[derive(Debug, Default)]
struct BudgetState {
    total: usize,
    query: usize,
    cache: usize,
    ingestion: usize,
    native_ingress: usize,
    metadata: usize,
    seal_scratch: usize,
}

impl BudgetState {
    const fn non_seal_bytes(&self) -> usize {
        self.total - self.seal_scratch
    }

    fn available_normal_bytes(&self, normal_limit: usize, admission_limit: usize) -> usize {
        normal_limit
            .saturating_sub(self.non_seal_bytes())
            .min(admission_limit.saturating_sub(self.total))
    }

    const fn worker_bytes(&mut self, kind: WorkerMemoryKind) -> &mut usize {
        match kind {
            WorkerMemoryKind::IngestionBuffers => &mut self.ingestion,
            WorkerMemoryKind::NativeIngress => &mut self.native_ingress,
            WorkerMemoryKind::DecodedBuffers => &mut self.cache,
            WorkerMemoryKind::QueryScratch => &mut self.query,
            WorkerMemoryKind::ResidentMetadata => &mut self.metadata,
            WorkerMemoryKind::SealScratch => &mut self.seal_scratch,
        }
    }

    fn operator_bytes(&mut self, reservation: &MemoryReservation) -> &mut usize {
        if reservation.consumer().name() == "decoded-column-buffers" {
            &mut self.cache
        } else {
            &mut self.query
        }
    }
}

/// Owned byte charge released on drop, including cancellation and error paths.
#[derive(Debug)]
pub struct WorkerMemoryReservation {
    pool: Arc<SharedCacheMemoryPool>,
    kind: WorkerMemoryKind,
    bytes: usize,
    return_headers: Option<Weak<RegistryCredits>>,
}

impl WorkerMemoryReservation {
    #[must_use]
    pub const fn size(&self) -> usize {
        self.bytes
    }

    /// # Errors
    /// Returns resource exhaustion when additional bytes cannot fit.
    pub fn try_grow(&mut self, additional: usize) -> Result<()> {
        self.pool.try_charge_worker(self.kind, additional)?;
        self.bytes += additional;
        Ok(())
    }

    /// Merge admitted charges without releasing capacity.
    /// # Errors
    /// Rejects different workers or allocation owners.
    pub fn merge(&mut self, mut other: Self) -> Result<()> {
        if !Arc::ptr_eq(&self.pool, &other.pool) || self.kind != other.kind {
            return Err(DataFusionError::Configuration(
                "cannot merge different worker allocation owners".into(),
            ));
        }
        self.bytes += other.bytes;
        other.bytes = 0;
        Ok(())
    }

    /// Split already admitted bytes without releasing capacity.
    /// # Errors
    /// Rejects a split larger than the existing reservation.
    pub fn split_off(&mut self, bytes: usize) -> Result<Self> {
        if bytes > self.bytes {
            return Err(DataFusionError::ResourcesExhausted(format!(
                "pre-admitted reservation has {} bytes, {bytes} needed for backing buffer",
                self.bytes
            )));
        }
        self.bytes -= bytes;
        Ok(Self {
            pool: Arc::clone(&self.pool),
            kind: self.kind,
            bytes,
            return_headers: self.return_headers.clone(),
        })
    }

    fn try_reclassify_with(&mut self, companion: &mut Self, kind: WorkerMemoryKind) -> Result<()> {
        if self.kind == kind {
            return Ok(());
        }
        if !Arc::ptr_eq(&self.pool, &companion.pool)
            || (self.kind != companion.kind && companion.kind != WorkerMemoryKind::ResidentMetadata)
        {
            return Err(DataFusionError::Configuration(
                "canonical buffer owners disagree".into(),
            ));
        }
        let transfer_headers = self.kind == companion.kind;
        let bytes = self
            .bytes
            .checked_add(if transfer_headers { companion.bytes } else { 0 })
            .ok_or_else(|| {
                DataFusionError::ResourcesExhausted("canonical owner extent overflow".into())
            })?;
        let mut state = self
            .pool
            .total
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.kind == WorkerMemoryKind::SealScratch
            && kind != WorkerMemoryKind::SealScratch
            && bytes
                > self
                    .pool
                    .normal_limit_bytes()
                    .saturating_sub(state.non_seal_bytes())
        {
            return Err(self.pool.admission_error(
                self.pool.normal_limit_bytes(),
                state.non_seal_bytes(),
                bytes,
            ));
        }
        *state.worker_bytes(self.kind) -= bytes;
        *state.worker_bytes(kind) += bytes;
        self.kind = kind;
        if transfer_headers {
            companion.kind = kind;
        }
        drop(state);
        self.pool.capacity_changed.notify_waiters();
        Ok(())
    }

    /// Reconcile to measured allocation capacity.
    /// # Errors
    /// Growth failure leaves the charge unchanged.
    pub fn try_resize(&mut self, bytes: usize) -> Result<()> {
        if bytes > self.bytes {
            self.try_grow(bytes - self.bytes)?;
        } else {
            self.shrink(self.bytes - bytes);
        }
        Ok(())
    }

    /// Release at most the requested number of bytes.
    pub fn shrink(&mut self, bytes: usize) {
        let released = bytes.min(self.bytes);
        if self.kind == WorkerMemoryKind::ResidentMetadata
            && let Some(credits) = self.return_headers.as_ref().and_then(Weak::upgrade)
        {
            credits
                .ownership
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .bytes += released;
        } else {
            self.pool.release_worker(self.kind, released);
        }
        self.bytes -= released;
    }
}

impl Drop for WorkerMemoryReservation {
    fn drop(&mut self) {
        if self.kind == WorkerMemoryKind::ResidentMetadata
            && let Some(credits) = self.return_headers.as_ref().and_then(Weak::upgrade)
        {
            credits
                .ownership
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .bytes += self.bytes;
        } else {
            self.pool.release_worker(self.kind, self.bytes);
        }
    }
}

#[derive(Debug)]
struct WeakWorkerReservation {
    pool: Weak<SharedCacheMemoryPool>,
    kind: WorkerMemoryKind,
    bytes: usize,
}

impl Drop for WeakWorkerReservation {
    fn drop(&mut self) {
        if let Some(pool) = self.pool.upgrade() {
            pool.release_worker(self.kind, self.bytes);
        }
    }
}

#[derive(Debug)]
struct RegistryAdmissionDenied {
    required: usize,
    source: DataFusionError,
}
impl std::fmt::Display for RegistryAdmissionDenied {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.source.fmt(formatter)
    }
}
impl std::error::Error for RegistryAdmissionDenied {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// Exact additional ordinary grant that a registry allocation could not admit.
#[must_use]
pub fn registry_admission_required(error: &DataFusionError) -> Option<usize> {
    match error {
        DataFusionError::External(error) => error
            .downcast_ref::<RegistryAdmissionDenied>()
            .map(|denied| denied.required),
        _ => None,
    }
}

/// Retained prospective registry entries and ownership metadata.
/// Splits transfer already admitted liability; tokens hold no strong pool reference.
#[derive(Debug)]
pub struct BufferRegistryPlan {
    pool: Weak<SharedCacheMemoryPool>,
    credits: Arc<RegistryCredits>,
    header: WeakWorkerReservation,
}

#[derive(Debug)]
struct RegistryCredits {
    pool: Weak<SharedCacheMemoryPool>,
    remaining: AtomicUsize,
    ownership: Mutex<WeakWorkerReservation>,
}

impl BufferRegistryPlan {
    #[must_use]
    pub fn remaining_slots(&self) -> usize {
        self.credits.remaining.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn remaining_header_bytes(&self) -> usize {
        self.credits
            .ownership
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .bytes
    }

    const fn token_header_bytes() -> usize {
        std::mem::size_of::<Self>()
            + std::mem::size_of::<RegistryCredits>()
            + 2 * std::mem::size_of::<usize>()
    }

    /// Fund split token storage before ordinary capacity fills.
    /// # Errors
    /// Fails before allocation when metadata cannot fit.
    pub fn prepare_splits(&mut self, count: usize) -> Result<()> {
        let required = count
            .checked_add(1)
            .and_then(|n| n.checked_mul(Self::token_header_bytes()))
            .ok_or_else(|| {
                DataFusionError::ResourcesExhausted("registry token extent overflow".into())
            })?;
        if required > self.header.bytes {
            let pool = self.pool.upgrade().ok_or_else(|| {
                DataFusionError::Configuration("registry plan worker expired".into())
            })?;
            let mut charge = pool.try_reserve_registry_metadata(required - self.header.bytes)?;
            self.header.bytes += charge.bytes;
            charge.bytes = 0;
        }
        Ok(())
    }

    /// Retain metadata for future leases, wrappers, and Arrow layouts.
    /// # Errors
    /// Fails before allocation when ordinary metadata capacity is exhausted.
    pub fn reserve_headers(&mut self, bytes: usize) -> Result<()> {
        let existing = self.remaining_header_bytes();
        if bytes > existing {
            let pool = self.pool.upgrade().ok_or_else(|| {
                DataFusionError::Configuration("registry plan worker expired".into())
            })?;
            let mut charge = pool.try_reserve_registry_metadata(bytes - existing)?;
            self.credits
                .ownership
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .bytes += charge.bytes;
            charge.bytes = 0;
        }
        Ok(())
    }

    /// Retain aggregate future slots without consuming another producer's plan.
    /// # Errors
    /// Fails before map growth when its replacement cannot fit.
    pub fn try_grow(&mut self, slots: usize) -> Result<()> {
        self.remaining_slots().checked_add(slots).ok_or_else(|| {
            DataFusionError::ResourcesExhausted("registry plan extent overflow".into())
        })?;
        let pool = self
            .pool
            .upgrade()
            .ok_or_else(|| DataFusionError::Configuration("registry plan worker expired".into()))?;
        let growth = pool
            .buffer_registry_growth
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        pool.reserve_registry_slots(slots)?;
        pool.pending_buffer_slots
            .fetch_add(slots, Ordering::Relaxed);
        self.credits.remaining.fetch_add(slots, Ordering::Relaxed);
        drop(growth);
        Ok(())
    }

    /// Split slots and proportional header credit without admission.
    /// # Errors
    /// Rejects insufficient slots or split headers that were not pre-admitted.
    pub fn split_off(&mut self, slots: usize) -> Result<Self> {
        self.split_off_with_splits(slots, 0)
    }

    /// Transfer slots and prepaid storage for further splits to the new owner.
    /// # Errors
    /// Rejects missing slot or token-header credit before allocation.
    pub fn split_off_with_splits(&mut self, slots: usize, further_splits: usize) -> Result<Self> {
        let bytes = further_splits
            .checked_add(1)
            .and_then(|count| count.checked_mul(Self::token_header_bytes()))
            .ok_or_else(|| {
                DataFusionError::ResourcesExhausted("split header extent overflow".into())
            })?;
        let remaining = self.remaining_slots();
        if slots > remaining || self.header.bytes.saturating_sub(Self::token_header_bytes()) < bytes
        {
            return Err(DataFusionError::ResourcesExhausted(
                "registry plan split was not pre-admitted".into(),
            ));
        }
        let mut ownership = self
            .credits
            .ownership
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let ownership_bytes = if slots == remaining {
            ownership.bytes
        } else {
            ownership.bytes.checked_div(remaining).unwrap_or(0) * slots
        };
        self.credits.remaining.fetch_sub(slots, Ordering::Relaxed);
        ownership.bytes -= ownership_bytes;
        self.header.bytes -= bytes;
        drop(ownership);
        Ok(Self {
            pool: Weak::clone(&self.pool),
            credits: Arc::new(RegistryCredits {
                pool: Weak::clone(&self.pool),
                remaining: AtomicUsize::new(slots),
                ownership: Mutex::new(WeakWorkerReservation {
                    pool: Weak::clone(&self.pool),
                    kind: WorkerMemoryKind::ResidentMetadata,
                    bytes: ownership_bytes,
                }),
            }),
            header: WeakWorkerReservation {
                pool: Weak::clone(&self.pool),
                kind: WorkerMemoryKind::ResidentMetadata,
                bytes,
            },
        })
    }

    fn take_headers(
        &self,
        pool: &Arc<SharedCacheMemoryPool>,
        bytes: usize,
    ) -> Result<WorkerMemoryReservation> {
        let mut ownership = self
            .credits
            .ownership
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if bytes > ownership.bytes {
            return Err(DataFusionError::ResourcesExhausted(
                "buffer ownership header plan exhausted".into(),
            ));
        }
        ownership.bytes -= bytes;
        drop(ownership);
        Ok(WorkerMemoryReservation {
            pool: Arc::clone(pool),
            kind: WorkerMemoryKind::ResidentMetadata,
            bytes,
            return_headers: Some(Arc::downgrade(&self.credits)),
        })
    }

    fn consume(&self, pool: &SharedCacheMemoryPool) {
        self.credits.remaining.fetch_sub(1, Ordering::Relaxed);
        pool.pending_buffer_slots.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Drop for RegistryCredits {
    fn drop(&mut self) {
        if let Some(pool) = self.pool.upgrade() {
            pool.pending_buffer_slots
                .fetch_sub(self.remaining.load(Ordering::Relaxed), Ordering::Relaxed);
            pool.reclaim_idle_buffer_registry();
        }
    }
}

/// Spill fairness and diagnostics sharing one worker allocation budget.
#[derive(Debug)]
pub struct SharedCacheMemoryPool {
    limit: usize,
    worker_policy: bool,
    inner: TrackConsumersPool<FairSpillPool>,
    total: Mutex<BudgetState>,
    seal_headroom: usize,
    unmanaged_headroom: usize,
    capacity_changed: Notify,
    overcommit_events: AtomicUsize,
    peak: AtomicUsize,
    cache: Mutex<Weak<DecodedColumnCache>>,
    cache_reclaimers: Mutex<Vec<Weak<dyn WorkerCacheReclaimer>>>,
    admission_gate: Mutex<Option<Weak<dyn WorkerAdmissionGate>>>,
    buffers: Mutex<HashMap<usize, Weak<BufferLease>>>,
    buffer_registry_growth: Mutex<()>,
    pending_buffer_slots: AtomicUsize,
    buffer_registry_charge: Mutex<Option<WeakWorkerReservation>>,
}

/// Reclaim failed partial claims only after releasing the registry growth lock.
struct RegistryClaimScope<'a> {
    pool: &'a SharedCacheMemoryPool,
    growth: Option<std::sync::MutexGuard<'a, ()>>,
}

impl Drop for RegistryClaimScope<'_> {
    fn drop(&mut self) {
        drop(self.growth.take());
        self.pool.reclaim_idle_buffer_registry();
    }
}

impl SharedCacheMemoryPool {
    /// Create the legacy shared query/cache quota. Automatic storage and
    /// ingestion admission is disabled; explicitly requested worker reservations
    /// still enforce this quota. This does not impose a process RSS cap.
    #[must_use]
    pub fn new(limit: usize) -> Self {
        Self::build(limit, 0, 0, false)
    }

    /// Set aside admission capacity for explicitly accounted seal scratch.
    /// The reserve is part of `limit`, and does not promise a process RSS cap.
    ///
    /// # Errors
    /// Returns a configuration error when headroom exceeds the total limit.
    pub fn with_seal_headroom(limit: usize, seal_headroom: usize) -> Result<Self> {
        Self::with_policy(limit, 0, seal_headroom)
    }

    /// Enable worker allocation policy, including when both headrooms are zero.
    /// Headroom for unaccounted allocations is excluded from every admission;
    /// seal headroom is excluded only from ordinary admissions.
    ///
    /// # Errors
    /// Returns a configuration error if combined headroom exceeds the limit,
    /// including arithmetic overflow in the supplied headroom sizes.
    pub fn with_policy(
        limit: usize,
        unmanaged_headroom: usize,
        seal_headroom: usize,
    ) -> Result<Self> {
        if unmanaged_headroom
            .checked_add(seal_headroom)
            .is_none_or(|headroom| headroom > limit)
        {
            return Err(DataFusionError::Configuration(format!(
                "worker memory headroom exceeds limit: unmanaged {unmanaged_headroom}, seal {seal_headroom}, limit {limit}"
            )));
        }
        Ok(Self::build(limit, unmanaged_headroom, seal_headroom, true))
    }

    /// Whether automatic storage and ingestion wiring should use this pool for
    /// worker admission. Direct reservation APIs enforce their quota in either
    /// mode; this flag does not promise a process RSS cap.
    #[must_use]
    pub const fn has_worker_policy(&self) -> bool {
        self.worker_policy
    }

    fn build(
        limit: usize,
        unmanaged_headroom: usize,
        seal_headroom: usize,
        worker_policy: bool,
    ) -> Self {
        Self {
            limit,
            worker_policy,
            unmanaged_headroom,
            seal_headroom,
            capacity_changed: Notify::new(),
            overcommit_events: AtomicUsize::new(0),
            inner: TrackConsumersPool::new(FairSpillPool::new(limit), NonZeroUsize::MIN),
            total: Mutex::new(BudgetState::default()),
            peak: AtomicUsize::new(0),
            cache: Mutex::new(Weak::new()),
            cache_reclaimers: Mutex::new(Vec::new()),
            admission_gate: Mutex::new(None),
            buffers: Mutex::new(HashMap::new()),
            buffer_registry_growth: Mutex::new(()),
            pending_buffer_slots: AtomicUsize::new(0),
            buffer_registry_charge: Mutex::new(None),
        }
    }

    pub fn register_cache_reclaimer(&self, cache: Weak<dyn WorkerCacheReclaimer>) {
        let mut caches = self
            .cache_reclaimers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        caches.retain(|cache| cache.strong_count() != 0);
        if !caches.iter().any(|existing| Weak::ptr_eq(existing, &cache)) {
            caches.push(cache);
        }
    }

    pub fn configure_admission_gate(&self, gate: Weak<dyn WorkerAdmissionGate>) {
        *self
            .admission_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(gate);
    }

    fn admission_gate(&self) -> Result<Option<Arc<dyn WorkerAdmissionGate>>> {
        let gate = self
            .admission_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        gate.as_ref().map(|gate| gate.upgrade().ok_or_else(|| DataFusionError::ResourcesExhausted("configured physical-memory admission owner expired; allocations remain blocked".to_owned()))).transpose()
    }

    /// Observed capacity can change without an allocation owner being dropped.
    pub fn wake_capacity_waiters(&self) {
        self.capacity_changed.notify_waiters();
    }

    /// Retire cache owners before waiting for observed physical headroom. Pinned
    /// payloads keep their charges; released managed bytes do not imply RSS fell.
    pub fn reclaim_cached_owners(&self) -> usize {
        let before = self.reserved();
        while self.reclaim_one() {}
        let released = before.saturating_sub(self.reserved());
        metrics::counter!("flaredb_worker_memory_pressure_reclaimed_managed_bytes_total")
            .increment(u64::try_from(released).unwrap_or(u64::MAX));
        released
    }

    // Caller holds total: admission and its prospective liability are atomic.
    // The gate never invokes eviction while this accounting mutex is held.
    fn check_observed_admission(
        &self,
        kind: WorkerMemoryKind,
        bytes: usize,
        outstanding: usize,
    ) -> Result<()> {
        if let Some(gate) = self.admission_gate()? {
            gate.try_admit(kind, bytes, outstanding)?;
        }
        Ok(())
    }

    #[must_use]
    pub const fn limit_bytes(&self) -> usize {
        self.limit
    }

    #[must_use]
    pub const fn unmanaged_headroom_bytes(&self) -> usize {
        self.unmanaged_headroom
    }

    #[must_use]
    pub const fn seal_headroom_bytes(&self) -> usize {
        self.seal_headroom
    }

    #[must_use]
    pub const fn admission_limit_bytes(&self) -> usize {
        self.limit - self.unmanaged_headroom
    }

    #[must_use]
    pub const fn normal_limit_bytes(&self) -> usize {
        self.admission_limit_bytes() - self.seal_headroom
    }

    #[must_use]
    pub fn available_bytes(&self) -> usize {
        self.total
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .available_normal_bytes(self.normal_limit_bytes(), self.admission_limit_bytes())
    }

    #[must_use]
    pub fn can_admit(&self, bytes: usize) -> bool {
        bytes <= self.available_bytes()
    }

    /// Register a release notification immediately, before returning the future.
    /// Create this future before checking capacity to avoid missing a release.
    pub fn capacity_available(&self) -> impl std::future::Future<Output = ()> + '_ {
        let mut changed = Box::pin(self.capacity_changed.notified());
        changed.as_mut().enable();
        changed
    }

    #[must_use]
    pub fn peak_reserved_bytes(&self) -> usize {
        self.peak.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn buffer_registry_reserved_bytes(&self) -> usize {
        self.buffer_registry_charge
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .map_or(0, |charge| charge.bytes)
    }

    /// Named ownership allocations required when claiming one new backing buffer.
    #[must_use]
    pub const fn buffer_claim_header_bytes() -> usize {
        std::mem::size_of::<BufferLease>()
            + 2 * std::mem::size_of::<usize>()
            + 2 * std::mem::size_of::<RegistryAlias>()
            + std::mem::size_of::<RegistryCredits>()
            + 2 * std::mem::size_of::<usize>()
            + std::mem::size_of::<BufferOwner>()
            + 2 * std::mem::size_of::<usize>()
    }

    /// Ownership header plan for an existing recursive Arrow layout. A nullable
    /// buffer slot is included even when this particular input has no nulls.
    #[must_use]
    pub fn array_claim_header_bytes(data: &ArrayData) -> usize {
        Self::array_node_header_bytes(data)
            + (data.buffers().len() + 1) * Self::buffer_claim_header_bytes()
            + data
                .child_data()
                .iter()
                .map(Self::array_claim_header_bytes)
                .sum::<usize>()
    }

    /// Ownership headers for type-known output before its Arrow arrays exist.
    /// Excludes backing payload; includes canonical lease/first wrapper, batch and
    /// column-vector allocation, and recursive ArrayData/Array/Arc layout bounds.
    /// `nested_rows` must bound every variable-length list, map, and dictionary
    /// child; use the effective decoder output schema, including supplied options.
    /// # Errors
    /// Rejects overflow or an unsupported recursive Arrow representation.
    pub fn projected_batch_claim_header_bytes(
        schema: &datafusion::arrow::datatypes::Schema,
        rows: usize,
        nested_rows: usize,
    ) -> Result<usize> {
        let columns = schema
            .fields()
            .len()
            .max(4)
            .checked_mul(std::mem::size_of::<datafusion::arrow::array::ArrayRef>())
            .ok_or_else(|| {
                DataFusionError::ResourcesExhausted("column header extent overflow".into())
            })?;
        schema.fields().iter().try_fold(
            std::mem::size_of::<RecordBatch>()
                .checked_add(columns)
                .ok_or_else(|| {
                    DataFusionError::ResourcesExhausted("batch header extent overflow".into())
                })?,
            |bytes, field| {
                bytes
                    .checked_add(Self::projected_array_claim_header_bytes(
                        field.data_type(),
                        rows,
                        nested_rows,
                    )?)
                    .ok_or_else(|| {
                        DataFusionError::ResourcesExhausted("batch header extent overflow".into())
                    })
            },
        )
    }

    fn projected_array_claim_header_bytes(
        data_type: &datafusion::arrow::datatypes::DataType,
        rows: usize,
        nested_rows: usize,
    ) -> Result<usize> {
        let overflow =
            || DataFusionError::ResourcesExhausted("Arrow header extent overflow".into());
        let layout = datafusion::arrow::array::layout(data_type);
        let buffers = layout
            .buffers
            .len()
            .checked_add(if layout.variadic { rows } else { 0 })
            .ok_or_else(overflow)?;
        let own_slots = buffers
            .checked_add(usize::from(layout.can_contain_null_mask))
            .ok_or_else(overflow)?;
        let (children, child_headers) =
            Self::projected_array_child_headers(data_type, rows, nested_rows)?;
        let buffer_vector = if buffers == 0 {
            0
        } else {
            buffers
                .max(4)
                .checked_mul(std::mem::size_of::<Buffer>())
                .ok_or_else(overflow)?
        };
        let child_vector = if children == 0 {
            0
        } else {
            children
                .max(4)
                .checked_mul(std::mem::size_of::<ArrayData>())
                .ok_or_else(overflow)?
        };
        std::mem::size_of::<ArrayData>()
            .checked_add(data_type.size())
            .and_then(|bytes| bytes.checked_add(buffer_vector))
            .and_then(|bytes| bytes.checked_add(child_vector))
            .and_then(|bytes| {
                bytes.checked_add(std::mem::size_of::<datafusion::arrow::array::ArrayRef>())
            })
            .and_then(|bytes| bytes.checked_add(2 * std::mem::size_of::<usize>()))
            .and_then(|bytes| {
                bytes.checked_add(own_slots.checked_mul(Self::buffer_claim_header_bytes())?)
            })
            .and_then(|bytes| bytes.checked_add(child_headers))
            .ok_or_else(overflow)
    }

    fn projected_array_child_headers(
        data_type: &datafusion::arrow::datatypes::DataType,
        rows: usize,
        nested_rows: usize,
    ) -> Result<(usize, usize)> {
        use datafusion::arrow::datatypes::DataType;
        let overflow =
            || DataFusionError::ResourcesExhausted("Arrow child header extent overflow".into());
        Ok(match data_type {
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::ListView(field)
            | DataType::LargeListView(field)
            | DataType::Map(field, _) => (
                1,
                Self::projected_array_claim_header_bytes(
                    field.data_type(),
                    nested_rows,
                    nested_rows,
                )?,
            ),
            DataType::FixedSizeList(field, width) => (
                1,
                Self::projected_array_claim_header_bytes(
                    field.data_type(),
                    rows.checked_mul(usize::try_from(*width).map_err(|_| overflow())?)
                        .ok_or_else(overflow)?,
                    nested_rows,
                )?,
            ),
            DataType::Struct(fields) => (
                fields.len(),
                fields.iter().try_fold(0usize, |bytes, field| {
                    bytes
                        .checked_add(Self::projected_array_claim_header_bytes(
                            field.data_type(),
                            rows,
                            nested_rows,
                        )?)
                        .ok_or_else(overflow)
                })?,
            ),
            DataType::Dictionary(_, value) => (
                1,
                Self::projected_array_claim_header_bytes(value, nested_rows, nested_rows)?,
            ),
            DataType::Union(_, _) | DataType::RunEndEncoded(_, _) => {
                return Err(DataFusionError::ResourcesExhausted(
                    "unsupported projected recursive Arrow header layout".into(),
                ));
            }
            _ => (0, 0),
        })
    }

    /// Conservatively attribute live canonical owner metadata to a producer's
    /// retained chunk. Shared aliases remain counted once in the worker budget.
    #[must_use]
    pub fn array_owner_header_bytes(&self, data: &ArrayData) -> usize {
        let own = data
            .buffers()
            .iter()
            .chain(data.nulls().map(NullBuffer::buffer))
            .map(|buffer| {
                let lease = self
                    .buffers
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(&(buffer.data_ptr().as_ptr() as usize))
                    .and_then(Weak::upgrade);
                lease.map_or(0, |lease| {
                    lease
                        .headers
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .size()
                })
            })
            .sum::<usize>();
        own + data
            .child_data()
            .iter()
            .map(|child| self.array_owner_header_bytes(child))
            .sum::<usize>()
    }

    /// Potential output buffers for the actual recursive value extents. View
    /// outputs may allocate one backing buffer per logical child value.
    #[must_use]
    pub fn array_buffer_slot_bound(data: &ArrayData) -> usize {
        let layout = datafusion::arrow::array::layout(data.data_type());
        layout.buffers.len()
            + usize::from(layout.can_contain_null_mask)
            + if layout.variadic { data.len() } else { 0 }
            + data
                .child_data()
                .iter()
                .map(Self::array_buffer_slot_bound)
                .sum::<usize>()
    }

    /// Bound named Arrow layout/array owners without reading or copying payloads.
    #[must_use]
    pub fn array_node_header_bytes(data: &ArrayData) -> usize {
        std::mem::size_of::<ArrayData>()
            + data.data_type().size()
            + if data.buffers().is_empty() {
                0
            } else {
                data.buffers().len().max(4) * std::mem::size_of::<Buffer>()
            }
            + if data.child_data().is_empty() {
                0
            } else {
                data.child_data().len().max(4) * std::mem::size_of::<ArrayData>()
            }
            + std::mem::size_of::<datafusion::arrow::array::ArrayRef>()
            + 2 * std::mem::size_of::<usize>()
    }

    #[must_use]
    pub fn batch_claim_header_bytes(batch: &RecordBatch) -> usize {
        std::mem::size_of::<RecordBatch>()
            + batch.num_columns().max(4) * std::mem::size_of::<datafusion::arrow::array::ArrayRef>()
            + batch
                .columns()
                .iter()
                .map(|array| Self::array_claim_header_bytes(&array.to_data()))
                .sum::<usize>()
    }

    #[must_use]
    pub fn snapshot(&self) -> WorkerMemorySnapshot {
        let state = self
            .total
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        WorkerMemorySnapshot {
            total_bytes: state.total,
            configured_limit_bytes: self.limit,
            unmanaged_headroom_bytes: self.unmanaged_headroom,
            seal_headroom_bytes: self.seal_headroom,
            query_bytes: state.query,
            cache_bytes: state.cache,
            ingestion_bytes: state.ingestion,
            native_ingress_bytes: state.native_ingress,
            metadata_bytes: state.metadata,
            seal_scratch_bytes: state.seal_scratch,
            peak_bytes: self.peak_reserved_bytes(),
            overcommit_bytes: state.total.saturating_sub(self.admission_limit_bytes()),
            non_seal_overcommit_bytes: state
                .non_seal_bytes()
                .saturating_sub(self.normal_limit_bytes()),
            infallible_overcommit_events: self.overcommit_events.load(Ordering::Relaxed),
        }
    }

    /// Publish one coherent sample of accounted worker allocations. Process RSS
    /// is monitored independently because these reservations cover selected
    /// allocation owners, not every allocation in the process.
    pub fn publish_metrics(&self) {
        let state = self.snapshot();
        for (name, bytes) in [
            ("flaredb_worker_memory_reserved_bytes", state.total_bytes),
            ("flaredb_worker_memory_query_bytes", state.query_bytes),
            ("flaredb_worker_memory_cache_bytes", state.cache_bytes),
            (
                "flaredb_worker_memory_ingestion_bytes",
                state.ingestion_bytes,
            ),
            ("flaredb_worker_memory_metadata_bytes", state.metadata_bytes),
            (
                "flaredb_worker_memory_native_ingress_bytes",
                state.native_ingress_bytes,
            ),
            (
                "flaredb_worker_memory_seal_scratch_bytes",
                state.seal_scratch_bytes,
            ),
            ("flaredb_worker_memory_peak_bytes", state.peak_bytes),
            (
                "flaredb_worker_memory_overcommit_bytes",
                state.overcommit_bytes,
            ),
            (
                "flaredb_worker_memory_non_seal_overcommit_bytes",
                state.non_seal_overcommit_bytes,
            ),
            (
                "flaredb_worker_memory_limit_bytes",
                state.configured_limit_bytes,
            ),
            (
                "flaredb_worker_memory_unmanaged_headroom_bytes",
                state.unmanaged_headroom_bytes,
            ),
            (
                "flaredb_worker_memory_seal_headroom_bytes",
                state.seal_headroom_bytes,
            ),
        ] {
            metrics::gauge!(name).set(metric_bytes(bytes));
        }
    }

    /// # Errors
    /// Returns resource exhaustion when bytes cannot fit after cache eviction.
    pub fn try_reserve(
        self: &Arc<Self>,
        kind: WorkerMemoryKind,
        bytes: usize,
    ) -> Result<WorkerMemoryReservation> {
        self.try_charge_worker(kind, bytes)?;
        Ok(WorkerMemoryReservation {
            pool: Arc::clone(self),
            kind,
            bytes,
            return_headers: None,
        })
    }

    /// Wait for accounted allocations to be released. Dropping this future
    /// cancels the wait without retaining any capacity.
    ///
    /// # Errors
    /// Rejects requests exceeding their entire admission budget immediately.
    pub async fn reserve(
        self: &Arc<Self>,
        kind: WorkerMemoryKind,
        bytes: usize,
    ) -> Result<WorkerMemoryReservation> {
        let limit = self.worker_limit(kind);
        if bytes > limit {
            return Err(self.admission_error(limit, self.reserved(), bytes));
        }
        loop {
            let changed = self.capacity_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if let Ok(reservation) = self.try_reserve(kind, bytes) {
                return Ok(reservation);
            }
            changed.await;
        }
    }

    fn worker_limit(&self, kind: WorkerMemoryKind) -> usize {
        let managed = match kind {
            WorkerMemoryKind::IngestionBuffers
            | WorkerMemoryKind::NativeIngress
            | WorkerMemoryKind::DecodedBuffers
            | WorkerMemoryKind::QueryScratch
            | WorkerMemoryKind::ResidentMetadata => self.normal_limit_bytes(),
            WorkerMemoryKind::SealScratch => self.admission_limit_bytes(),
        };
        self.admission_gate()
            .ok()
            .flatten()
            .and_then(|gate| gate.allocation_limit(kind))
            .map_or(managed, |limit| limit.min(managed))
    }

    fn admission_error(&self, limit: usize, reserved: usize, bytes: usize) -> DataFusionError {
        DataFusionError::ResourcesExhausted(format!(
            "worker memory admission budget {limit} bytes ({} total): {reserved} reserved, {bytes} requested",
            self.limit,
        ))
    }

    fn try_charge_worker(&self, kind: WorkerMemoryKind, bytes: usize) -> Result<()> {
        let limit = self.worker_limit(kind);
        if bytes > limit {
            return Err(self.admission_error(limit, self.reserved(), bytes));
        }
        loop {
            let mut state = self
                .total
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Err(error) = self.check_observed_admission(kind, bytes, state.total) {
                let outstanding = state.total;
                drop(state);
                // Retiring a pinned cache owner is not released liability. Try
                // owners incrementally until one actually reduces accounting,
                // then re-run the unchanged physical guard before charging.
                let mut released = false;
                while self.reclaim_one() {
                    let remaining = self.reserved();
                    if remaining < outstanding {
                        metrics::counter!(
                            "flaredb_worker_memory_pressure_reclaimed_managed_bytes_total"
                        )
                        .increment(u64::try_from(outstanding - remaining).unwrap_or(u64::MAX));
                        released = true;
                        break;
                    }
                }
                if released {
                    continue;
                }
                metrics::counter!("flaredb_worker_memory_observed_guard_denials_total")
                    .increment(1);
                return Err(error);
            }
            let available = match kind {
                WorkerMemoryKind::SealScratch => {
                    self.admission_limit_bytes().saturating_sub(state.total)
                }
                WorkerMemoryKind::IngestionBuffers
                | WorkerMemoryKind::NativeIngress
                | WorkerMemoryKind::DecodedBuffers
                | WorkerMemoryKind::QueryScratch
                | WorkerMemoryKind::ResidentMetadata => state.available_normal_bytes(
                    self.normal_limit_bytes(),
                    self.admission_limit_bytes(),
                ),
            };
            if bytes <= available {
                state.total += bytes;
                *state.worker_bytes(kind) += bytes;
                self.peak.fetch_max(state.total, Ordering::Relaxed);
                return Ok(());
            }
            let reserved = state.total;
            drop(state);
            if !self.reclaim_one() {
                return Err(self.admission_error(limit, reserved, bytes));
            }
        }
    }

    fn release_worker(&self, kind: WorkerMemoryKind, bytes: usize) {
        let mut state = self
            .total
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.total -= bytes;
        *state.worker_bytes(kind) -= bytes;
        drop(state);
        if bytes != 0 {
            self.capacity_changed.notify_waiters();
        }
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
        if cache.is_some_and(|cache| cache.reclaim_one()) {
            return true;
        }
        self.cache_reclaimers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter_map(Weak::upgrade)
            .any(|cache| cache.reclaim_one())
    }

    /// Attach checked reservations to actual Arrow backing buffers. Repeated
    /// claims share existing reservations, including slices and nested arrays.
    ///
    /// # Errors
    /// Returns an admission error if decoded buffers cannot fit after eviction,
    /// or an Arrow error if reconstructing the unchanged data layout fails.
    pub fn claim_batch(self: &Arc<Self>, batch: RecordBatch) -> Result<RecordBatch> {
        let mut layout_headers = std::mem::size_of::<RecordBatch>()
            + batch.num_columns().max(4)
                * std::mem::size_of::<datafusion::arrow::array::ArrayRef>();
        let columns = batch
            .columns()
            .iter()
            .map(|array| {
                self.claim_data(array.to_data(), None, None, &mut layout_headers)
                    .map(make_array)
            })
            .collect::<Result<Vec<_>>>()
            .map_err(|error| {
                if !self.has_worker_policy()
                    && (registry_admission_required(&error).is_some()
                        || matches!(error, DataFusionError::ResourcesExhausted(_)))
                {
                    DataFusionError::External(Box::new(CacheAdmissionDenied(error)))
                } else {
                    error
                }
            })?;
        let schema = batch.schema();
        let rows = batch.num_rows();
        drop(batch);
        Ok(RecordBatch::try_new_with_options(
            schema,
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?)
    }

    /// Bytes needed for backing buffers that this worker has not already
    /// leased. Allocates only pointer-set/Arrow layout metadata, never data.
    #[must_use]
    pub fn unclaimed_batch_bytes(&self, batch: &RecordBatch) -> usize {
        fn visit(
            data: &ArrayData,
            seen: &mut std::collections::HashSet<usize>,
            buffers: &HashMap<usize, Weak<BufferLease>>,
        ) -> usize {
            let own = data
                .buffers()
                .iter()
                .chain(data.nulls().map(NullBuffer::buffer))
                .filter_map(|buffer| {
                    let key = buffer.data_ptr().as_ptr() as usize;
                    (seen.insert(key)
                        && buffers
                            .get(&key)
                            .is_none_or(|lease| lease.strong_count() == 0))
                    .then_some(buffer.capacity().max(buffer.len()))
                })
                .sum::<usize>();
            own + data
                .child_data()
                .iter()
                .map(|child| visit(child, seen, buffers))
                .sum::<usize>()
        }
        let registry = self
            .buffers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut seen = std::collections::HashSet::new();
        batch
            .columns()
            .iter()
            .map(|array| visit(&array.to_data(), &mut seen, &registry))
            .sum()
    }

    /// Attach a pre-admitted worker charge to actual backing buffers. The
    /// transferred charges remain alive through Arrow clones and slices.
    /// A normal claim of a seal-owned alias first transfers its complete backing
    /// and header liability into ordinary capacity. Existing backing aliases
    /// consume only their new drop-owned wrapper headers.
    ///
    /// # Errors
    /// Fails if the reservation belongs to another pool, is insufficient, or
    /// reconstructing the unchanged Arrow layout fails.
    pub fn claim_batch_with_reservation(
        self: &Arc<Self>,
        batch: RecordBatch,
        reservation: &mut WorkerMemoryReservation,
    ) -> Result<RecordBatch> {
        if !Arc::ptr_eq(self, &reservation.pool) {
            return Err(DataFusionError::Configuration(
                "backing buffer charge belongs to another worker".into(),
            ));
        }
        let mut layout_headers = std::mem::size_of::<RecordBatch>()
            + batch.num_columns().max(4)
                * std::mem::size_of::<datafusion::arrow::array::ArrayRef>();
        let columns = batch
            .columns()
            .iter()
            .map(|array| {
                self.claim_data(
                    array.to_data(),
                    Some(&mut *reservation),
                    None,
                    &mut layout_headers,
                )
                .map(make_array)
            })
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

    /// Claim using retained registry capacity rather than late metadata admission.
    /// # Errors
    /// Rejects another worker's token or insufficient pre-admitted entries.
    pub fn claim_batch_with_reservation_and_plan(
        self: &Arc<Self>,
        batch: RecordBatch,
        reservation: &mut WorkerMemoryReservation,
        plan: &mut BufferRegistryPlan,
    ) -> Result<RecordBatch> {
        if !Arc::ptr_eq(self, &reservation.pool) || !Weak::ptr_eq(&Arc::downgrade(self), &plan.pool)
        {
            return Err(DataFusionError::Configuration(
                "buffer plan belongs to another worker".into(),
            ));
        }
        let mut layout_headers = std::mem::size_of::<RecordBatch>()
            + batch.num_columns().max(4)
                * std::mem::size_of::<datafusion::arrow::array::ArrayRef>();
        let columns = batch
            .columns()
            .iter()
            .map(|array| {
                self.claim_data(
                    array.to_data(),
                    Some(&mut *reservation),
                    Some(&mut *plan),
                    &mut layout_headers,
                )
                .map(make_array)
            })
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

    fn try_reserve_registry_metadata(
        self: &Arc<Self>,
        bytes: usize,
    ) -> Result<WorkerMemoryReservation> {
        self.try_reserve(WorkerMemoryKind::ResidentMetadata, bytes)
            .map_err(|source| {
                DataFusionError::External(Box::new(RegistryAdmissionDenied {
                    required: bytes,
                    source,
                }))
            })
    }

    /// Retain aggregate capacity for future jobs from every producer.
    /// # Errors
    /// Fails before growth when token or table metadata cannot be admitted.
    pub fn reserve_future_buffer_slots(
        self: &Arc<Self>,
        slots: usize,
    ) -> Result<BufferRegistryPlan> {
        let mut charge =
            self.try_reserve_registry_metadata(BufferRegistryPlan::token_header_bytes())?;
        let mut plan = BufferRegistryPlan {
            pool: Arc::downgrade(self),
            credits: Arc::new(RegistryCredits {
                pool: Arc::downgrade(self),
                remaining: AtomicUsize::new(0),
                ownership: Mutex::new(WeakWorkerReservation {
                    pool: Arc::downgrade(self),
                    kind: WorkerMemoryKind::ResidentMetadata,
                    bytes: 0,
                }),
            }),
            header: WeakWorkerReservation {
                pool: Arc::downgrade(self),
                kind: charge.kind,
                bytes: charge.bytes,
            },
        };
        charge.bytes = 0;
        plan.try_grow(slots)?;
        Ok(plan)
    }

    /// Destroy only idle, unplanned registry storage, without invoking eviction.
    pub fn reclaim_idle_buffer_registry(&self) {
        let Ok(growth) = self.buffer_registry_growth.try_lock() else {
            return;
        };
        let Ok(mut buffers) = self.buffers.try_lock() else {
            return;
        };
        let retired = (buffers.is_empty()
            && self.pending_buffer_slots.load(Ordering::Relaxed) == 0)
            .then(|| std::mem::take(&mut *buffers));
        drop(buffers);
        let charge = if retired.is_some() {
            self.buffer_registry_charge
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
        } else {
            None
        };
        drop(retired);
        drop(growth);
        drop(charge);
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
                    lease.backing_bytes.saturating_sub(buffer.capacity())
                })
            })
            .sum();
        own + data
            .child_data()
            .iter()
            .map(|child| self.claimed_capacity(child))
            .sum::<usize>()
    }

    fn claim_data(
        self: &Arc<Self>,
        data: ArrayData,
        mut reservation: Option<&mut WorkerMemoryReservation>,
        mut plan: Option<&mut BufferRegistryPlan>,
        layout_headers: &mut usize,
    ) -> Result<ArrayData> {
        *layout_headers = layout_headers
            .checked_add(Self::array_node_header_bytes(&data))
            .ok_or_else(|| {
                DataFusionError::ResourcesExhausted("Arrow layout ownership extent overflow".into())
            })?;
        let buffers = data
            .buffers()
            .iter()
            .map(|buffer| {
                self.claim_buffer(
                    buffer,
                    reservation.as_deref_mut(),
                    plan.as_deref_mut(),
                    layout_headers,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let children = data
            .child_data()
            .iter()
            .map(|child| {
                self.claim_data(
                    child.clone(),
                    reservation.as_deref_mut(),
                    plan.as_deref_mut(),
                    layout_headers,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let nulls = data
            .nulls()
            .map(|nulls| {
                self.claim_buffer(nulls.buffer(), reservation, plan, layout_headers)
                    .map(|buffer| {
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

    /// Prepare persistent buffer-registry slots before filling ordinary capacity.
    /// Existing entries remain charged while the replacement table is allocated.
    ///
    /// # Errors
    /// Fails before growth when resident metadata cannot fit.
    pub fn preflight_buffer_registry(self: &Arc<Self>, additional: usize) -> Result<()> {
        let _growth = self
            .buffer_registry_growth
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.reserve_registry_slots(additional)
    }

    fn reserve_registry_slots(self: &Arc<Self>, additional: usize) -> Result<()> {
        let entries = self
            .buffers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let required = entries
            .len()
            .checked_add(self.pending_buffer_slots.load(Ordering::Relaxed))
            .and_then(|entries| entries.checked_add(additional))
            .ok_or_else(|| {
                DataFusionError::ResourcesExhausted("buffer registry extent overflow".into())
            })?;
        if required <= entries.capacity() {
            return Ok(());
        }
        drop(entries);
        let buckets = required
            .max(4)
            .checked_mul(8)
            .and_then(|bytes| bytes.checked_add(6))
            .map(|bytes| bytes / 7)
            .and_then(usize::checked_next_power_of_two)
            .ok_or_else(|| {
                DataFusionError::ResourcesExhausted("buffer registry capacity overflow".into())
            })?;
        let bytes = buckets
            .checked_mul(std::mem::size_of::<(usize, Weak<BufferLease>)>() + 1)
            .and_then(|bytes| bytes.checked_add(16))
            .ok_or_else(|| {
                DataFusionError::ResourcesExhausted("buffer registry allocation overflow".into())
            })?;
        let mut charge = self.try_reserve_registry_metadata(bytes)?;
        let mut entries = self
            .buffers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let growth = required.saturating_sub(entries.len());
        entries.try_reserve(growth).map_err(|error| {
            DataFusionError::ResourcesExhausted(format!(
                "buffer registry allocation failed: {error}"
            ))
        })?;
        drop(entries);
        let weak_charge = WeakWorkerReservation {
            pool: Arc::downgrade(self),
            kind: charge.kind,
            bytes: charge.bytes,
        };
        charge.bytes = 0;
        let old_charge = self
            .buffer_registry_charge
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .replace(weak_charge);
        drop(old_charge);
        Ok(())
    }

    fn claim_buffer(
        self: &Arc<Self>,
        buffer: &Buffer,
        reservation: Option<&mut WorkerMemoryReservation>,
        mut plan: Option<&mut BufferRegistryPlan>,
        layout_headers: &mut usize,
    ) -> Result<Buffer> {
        if buffer.is_empty() && buffer.capacity() == 0 {
            return Ok(buffer.clone());
        }
        let _claim_scope = RegistryClaimScope {
            pool: self,
            growth: Some(
                self.buffer_registry_growth
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            ),
        };
        if plan.is_none() {
            self.reserve_registry_slots(2)?;
        }
        let key = buffer.data_ptr().as_ptr() as usize;
        let existing = self
            .buffers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&key)
            .and_then(Weak::upgrade);
        if let Some(plan) = &plan {
            let alias = buffer.as_ptr() as usize;
            let buffers = self
                .buffers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let needed = usize::from(existing.is_none())
                + usize::from(alias != key && !buffers.contains_key(&alias));
            drop(buffers);
            if needed > plan.remaining_slots() {
                return Err(DataFusionError::ResourcesExhausted(
                    "buffer registry plan exhausted before claim".into(),
                ));
            }
        }
        let desired_kind = reservation
            .as_ref()
            .map_or(WorkerMemoryKind::DecodedBuffers, |owner| owner.kind);
        let (lease, wrapper_header) = if let Some(lease) = existing {
            lease.admit_alias(desired_kind)?;
            let header = lease.reserve_wrapper_header(plan.as_deref_mut(), *layout_headers)?;
            (lease, header)
        } else {
            self.reserve_buffer(
                key,
                buffer,
                reservation,
                plan.as_deref_mut(),
                *layout_headers,
            )?
        };
        lease.reserve_alias_slot(plan.as_deref_mut())?;
        *layout_headers = 0;
        let wrapped = Buffer::from(bytes::Bytes::from_owner(BufferOwner {
            buffer: buffer.clone(),
            _header: wrapper_header,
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
                    if let Some(plan) = plan.as_deref_mut() {
                        plan.consume(self);
                    }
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
                    .push(RegistryAlias {
                        key: alias,
                        credits: plan
                            .as_ref()
                            .map_or_else(Weak::new, |plan| Arc::downgrade(&plan.credits)),
                    });
            }
        }
        Ok(wrapped)
    }

    fn reserve_buffer(
        self: &Arc<Self>,
        key: usize,
        buffer: &Buffer,
        mut precharge: Option<&mut WorkerMemoryReservation>,
        mut plan: Option<&mut BufferRegistryPlan>,
        layout_headers: usize,
    ) -> Result<(Arc<BufferLease>, WrapperHeader)> {
        let bytes = buffer.capacity().max(buffer.len());
        let header_bytes = Self::buffer_claim_header_bytes()
            .checked_add(layout_headers)
            .ok_or_else(|| {
                DataFusionError::ResourcesExhausted("buffer header extent overflow".into())
            })?;
        let header_kind = precharge
            .as_ref()
            .map_or(WorkerMemoryKind::ResidentMetadata, |owner| owner.kind);
        let headers = if let Some(plan) = plan.as_deref_mut() {
            plan.take_headers(self, header_bytes)?
        } else if let Some(precharge) = precharge.as_deref_mut() {
            let required = bytes.checked_add(header_bytes).ok_or_else(|| {
                DataFusionError::ResourcesExhausted("buffer allocation extent overflow".into())
            })?;
            precharge.try_grow(required.saturating_sub(precharge.size()))?;
            precharge.split_off(header_bytes)?
        } else {
            self.try_reserve(header_kind, header_bytes)?
        };
        let reservation = if let Some(precharge) = precharge {
            BufferCharge::Worker(precharge.split_off(bytes)?)
        } else {
            let pool: Arc<dyn MemoryPool> = Arc::clone(self) as Arc<dyn MemoryPool>;
            let reservation = MemoryConsumer::new("decoded-column-buffers").register(&pool);
            reservation.try_grow(bytes).map_err(|error| {
                DataFusionError::External(Box::new(CacheAdmissionDenied(error)))
            })?;
            BufferCharge::Cache {
                _reservation: reservation,
            }
        };
        let lease = Arc::new(BufferLease {
            _backing: buffer.clone(),
            backing_bytes: bytes,
            reservation: Mutex::new(reservation),
            headers: Mutex::new(headers),
            pool: Arc::downgrade(self),
            future_headers: plan
                .as_ref()
                .map_or_else(Weak::new, |plan| Arc::downgrade(&plan.credits)),
            aliases: Mutex::new({
                let mut aliases = Vec::with_capacity(2);
                aliases.push(RegistryAlias {
                    key,
                    credits: plan
                        .as_ref()
                        .map_or_else(Weak::new, |plan| Arc::downgrade(&plan.credits)),
                });
                aliases
            }),
        });
        if let Some(plan) = plan.as_deref_mut() {
            plan.consume(self);
        }
        self.buffers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key, Arc::downgrade(&lease));
        let header = WrapperHeader {
            credits: plan
                .as_ref()
                .map_or_else(Weak::new, |plan| Arc::downgrade(&plan.credits)),
            lease: Arc::clone(&lease),
            bytes: std::mem::size_of::<BufferOwner>()
                + 2 * std::mem::size_of::<usize>()
                + layout_headers,
        };
        Ok((lease, header))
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
        while additional > self.available_bytes() && self.reclaim_one() {}
        let mut total = self
            .total
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self
            .check_observed_admission(WorkerMemoryKind::QueryScratch, additional, total.total)
            .is_err()
        {
            metrics::counter!("flaredb_worker_memory_infallible_observed_guard_bypass_total")
                .increment(1);
        }
        self.inner.grow(reservation, additional);
        total.total += additional;
        *total.operator_bytes(reservation) += additional;
        self.peak.fetch_max(total.total, Ordering::Relaxed);
        if additional != 0
            && (total.non_seal_bytes() > self.normal_limit_bytes()
                || total.total > self.admission_limit_bytes())
        {
            self.overcommit_events.fetch_add(1, Ordering::Relaxed);
            metrics::counter!("flaredb_worker_memory_infallible_overcommit_total").increment(1);
        }
    }
    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        let mut total = self
            .total
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.inner.shrink(reservation, shrink);
        total.total -= shrink;
        *total.operator_bytes(reservation) -= shrink;
        drop(total);
        if shrink != 0 {
            self.capacity_changed.notify_waiters();
        }
    }
    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        loop {
            let result = {
                let mut total = self
                    .total
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Err(error) = self.check_observed_admission(
                    WorkerMemoryKind::QueryScratch,
                    additional,
                    total.total,
                ) {
                    drop(total);
                    Err(error)
                } else if additional
                    > total.available_normal_bytes(
                        self.normal_limit_bytes(),
                        self.admission_limit_bytes(),
                    )
                {
                    let reserved = total.total;
                    drop(total);
                    Err(self.admission_error(self.normal_limit_bytes(), reserved, additional))
                } else {
                    let result = self.inner.try_grow(reservation, additional).map(|()| {
                        total.total += additional;
                        *total.operator_bytes(reservation) += additional;
                        self.peak.fetch_max(total.total, Ordering::Relaxed);
                    });
                    drop(total);
                    result
                }
            };
            match result {
                Ok(()) => return Ok(()),
                Err(error) => {
                    if !self.reclaim_one() {
                        return Err(error);
                    }
                }
            }
        }
    }
    fn reserved(&self) -> usize {
        self.total
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .total
    }
    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.limit)
    }
}

#[derive(Debug)]
enum BufferCharge {
    Cache { _reservation: MemoryReservation },
    Worker(WorkerMemoryReservation),
}

#[derive(Debug)]
struct BufferLease {
    // Retain the allocation through alias removal, preventing address reuse
    // while another thread could still upgrade the weak registry entry.
    _backing: Buffer,
    backing_bytes: usize,
    reservation: Mutex<BufferCharge>,
    headers: Mutex<WorkerMemoryReservation>,
    pool: Weak<SharedCacheMemoryPool>,
    aliases: Mutex<Vec<RegistryAlias>>,
    future_headers: Weak<RegistryCredits>,
}

#[derive(Debug)]
struct RegistryAlias {
    key: usize,
    credits: Weak<RegistryCredits>,
}

impl BufferLease {
    fn admit_alias(&self, kind: WorkerMemoryKind) -> Result<()> {
        let mut charge = self
            .reservation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut headers = self
            .headers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let BufferCharge::Worker(owner) = &mut *charge
            && owner.kind == WorkerMemoryKind::SealScratch
            && kind != WorkerMemoryKind::SealScratch
        {
            owner.try_reclassify_with(&mut headers, kind)?;
        }
        drop(headers);
        drop(charge);
        Ok(())
    }

    // Called under buffer_registry_growth, which also serializes class
    // transfers. Never admit while holding headers: reclaiming a cached
    // wrapper can synchronously drop its WrapperHeader on this same lease.
    fn header_charge(&self, bytes: usize) -> Result<WorkerMemoryReservation> {
        let (pool, kind) = {
            let headers = self
                .headers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (Arc::clone(&headers.pool), headers.kind)
        };
        pool.try_reserve(kind, bytes)
    }

    fn reserve_wrapper_header(
        self: &Arc<Self>,
        plan: Option<&mut BufferRegistryPlan>,
        layout_headers: usize,
    ) -> Result<WrapperHeader> {
        let bytes =
            std::mem::size_of::<BufferOwner>() + 2 * std::mem::size_of::<usize>() + layout_headers;
        let credits = plan
            .as_ref()
            .map_or_else(Weak::new, |plan| Arc::downgrade(&plan.credits));
        let charge = if let Some(plan) = plan {
            let pool = self
                .pool
                .upgrade()
                .ok_or_else(|| DataFusionError::Configuration("buffer worker expired".into()))?;
            plan.take_headers(&pool, bytes)?
        } else {
            self.header_charge(bytes)?
        };
        let mut headers = self
            .headers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if headers.kind != charge.kind {
            if headers.kind == WorkerMemoryKind::SealScratch {
                return Err(DataFusionError::ResourcesExhausted(
                    "legacy seal-owned headers require ordinary transfer before a planned alias"
                        .into(),
                ));
            }
            let mut state = headers
                .pool
                .total
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *state.worker_bytes(headers.kind) -= headers.bytes;
            *state.worker_bytes(charge.kind) += headers.bytes;
            drop(state);
            headers.kind = charge.kind;
        }
        headers.merge(charge)?;
        drop(headers);
        Ok(WrapperHeader {
            credits,
            lease: Arc::clone(self),
            bytes,
        })
    }

    fn reserve_alias_slot(&self, plan: Option<&mut BufferRegistryPlan>) -> Result<()> {
        let aliases = self
            .aliases
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if aliases.len() < aliases.capacity() {
            return Ok(());
        }
        let next = aliases.capacity().max(2).checked_mul(2).ok_or_else(|| {
            DataFusionError::ResourcesExhausted("buffer alias capacity overflow".into())
        })?;
        drop(aliases);
        let bytes = next
            .checked_mul(std::mem::size_of::<RegistryAlias>())
            .ok_or_else(|| {
                DataFusionError::ResourcesExhausted("buffer alias allocation overflow".into())
            })?;
        let charge = if let Some(plan) = plan {
            let pool = self
                .pool
                .upgrade()
                .ok_or_else(|| DataFusionError::Configuration("buffer worker expired".into()))?;
            plan.take_headers(&pool, bytes)?
        } else {
            self.header_charge(bytes)?
        };
        let mut aliases = self
            .aliases
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let old_bytes = aliases.capacity() * std::mem::size_of::<RegistryAlias>();
        let additional = next - aliases.len();
        aliases.try_reserve_exact(additional).map_err(|error| {
            DataFusionError::ResourcesExhausted(format!("buffer alias allocation failed: {error}"))
        })?;
        drop(aliases);
        let mut headers = self
            .headers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        headers.merge(charge)?;
        headers.shrink(old_bytes);
        drop(headers);
        Ok(())
    }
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
                    .get(&alias.key)
                    .is_some_and(|weak| std::ptr::eq(weak.as_ptr(), self))
                {
                    buffers.remove(&alias.key);
                    if let Some(credits) = alias.credits.upgrade() {
                        credits.remaining.fetch_add(1, Ordering::Relaxed);
                        pool.pending_buffer_slots.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            drop(aliases);
            drop(buffers);
        }
        // Retire an empty table only when no claim owns its growth permit.
        // Error cleanup inside a claim uses try_lock and never recursively
        // waits for that permit; its bounded empty table can be reused later.
        if let Some(pool) = self.pool.upgrade()
            && let Ok(growth) = pool.buffer_registry_growth.try_lock()
        {
            let mut buffers = pool
                .buffers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let retired = (buffers.is_empty()
                && pool.pending_buffer_slots.load(Ordering::Relaxed) == 0)
                .then(|| std::mem::take(&mut *buffers));
            drop(buffers);
            let charge = if retired.is_some() {
                pool.buffer_registry_charge
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take()
            } else {
                None
            };
            drop(retired);
            drop(growth);
            drop(charge);
        }
        if let Some(credits) = self.future_headers.upgrade() {
            let headers = self
                .headers
                .get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if headers.kind == WorkerMemoryKind::ResidentMetadata {
                credits
                    .ownership
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .bytes += headers.bytes;
                headers.bytes = 0;
            }
        }
        // The reservation releases after registry locks have been dropped.
    }
}

struct BufferOwner {
    buffer: Buffer,
    _header: WrapperHeader,
}

struct WrapperHeader {
    lease: Arc<BufferLease>,
    bytes: usize,
    credits: Weak<RegistryCredits>,
}

impl Drop for WrapperHeader {
    fn drop(&mut self) {
        let mut headers = self
            .lease
            .headers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if headers.kind == WorkerMemoryKind::ResidentMetadata
            && let Some(credits) = self.credits.upgrade()
        {
            headers.bytes -= self.bytes;
            credits
                .ownership
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .bytes += self.bytes;
        } else {
            headers.shrink(self.bytes);
        }
    }
}

impl AsRef<[u8]> for BufferOwner {
    fn as_ref(&self) -> &[u8] {
        self.buffer.as_slice()
    }
}

/// A cache-fill admission failure, distinguishable from errors in the reader.
#[derive(Debug)]
struct CacheAdmissionDenied(DataFusionError);

impl fmt::Display for CacheAdmissionDenied {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "decoded column cache admission denied: {}",
            self.0
        )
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

    fn small_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3]))]).unwrap()
    }

    fn planned(pool: &Arc<SharedCacheMemoryPool>, slots: usize) -> BufferRegistryPlan {
        let mut plan = pool.reserve_future_buffer_slots(slots).unwrap();
        plan.reserve_headers(32 * 1024).unwrap();
        plan.prepare_splits(3).unwrap();
        plan
    }

    #[test]
    fn worker_policy_is_explicit_without_weakening_legacy_reservations() {
        let legacy = Arc::new(SharedCacheMemoryPool::new(1));
        assert!(!legacy.has_worker_policy());
        let cache = DecodedColumnCache::with_memory_pool(1, Arc::clone(&legacy), NonZeroUsize::MIN);
        assert!(Arc::ptr_eq(&cache.memory_pool().unwrap(), &legacy));
        assert!(cache.worker_memory_pool().is_none());
        let charge = legacy
            .try_reserve(WorkerMemoryKind::ResidentMetadata, 1)
            .unwrap();
        assert!(
            legacy
                .try_reserve(WorkerMemoryKind::ResidentMetadata, 1)
                .is_err()
        );
        drop(charge);
        assert_eq!(legacy.snapshot().total_bytes, 0);

        let worker = Arc::new(SharedCacheMemoryPool::with_policy(1, 0, 0).unwrap());
        assert!(worker.has_worker_policy());
        assert!(
            SharedCacheMemoryPool::with_seal_headroom(1, 0)
                .unwrap()
                .has_worker_policy()
        );
        let cache = DecodedColumnCache::with_memory_pool(1, Arc::clone(&worker), NonZeroUsize::MIN);
        assert!(Arc::ptr_eq(&cache.worker_memory_pool().unwrap(), &worker));
        assert!(Arc::ptr_eq(&cache.memory_pool().unwrap(), &worker));
        assert!(
            worker
                .try_reserve(WorkerMemoryKind::ResidentMetadata, 2)
                .is_err()
        );
    }

    #[test]
    fn declined_legacy_claim_reclaims_empty_registry_and_classifies_admission() {
        let sizing = Arc::new(SharedCacheMemoryPool::new(4096));
        sizing.preflight_buffer_registry(2).unwrap();
        let registry_bytes = sizing.snapshot().metadata_bytes;
        assert!(registry_bytes > 0);
        sizing.reclaim_idle_buffer_registry();
        assert_eq!(sizing.snapshot().total_bytes, 0);

        for limit in [1, registry_bytes] {
            let pool = Arc::new(SharedCacheMemoryPool::new(limit));
            let error = pool.claim_batch(small_batch()).unwrap_err();
            assert!(is_cache_admission_denied(&error));
            assert_eq!(pool.snapshot().total_bytes, 0);
            assert_eq!(pool.buffers.lock().unwrap().capacity(), 0);
        }
        let worker = Arc::new(SharedCacheMemoryPool::with_policy(1, 0, 0).unwrap());
        let error = worker.claim_batch(small_batch()).unwrap_err();
        assert!(!is_cache_admission_denied(&error));
        assert!(registry_admission_required(&error).is_some());
        assert_eq!(worker.snapshot().total_bytes, 0);
    }

    #[test]
    fn declined_claim_preserves_prospective_and_pinned_registry_owners() {
        let pool = Arc::new(SharedCacheMemoryPool::new(1 << 20));
        let plan = planned(&pool, 4);
        let pinned = pool.claim_batch(small_batch()).unwrap();
        let occupied = pool.snapshot().total_bytes;
        let blocker = pool
            .try_reserve(WorkerMemoryKind::ResidentMetadata, pool.available_bytes())
            .unwrap();
        assert!(is_cache_admission_denied(
            &pool.claim_batch(small_batch()).unwrap_err()
        ));
        assert_eq!(pool.snapshot().total_bytes, occupied + blocker.size());
        assert!(pool.buffers.lock().unwrap().capacity() > 0);
        drop(blocker);
        drop(pinned);
        assert!(pool.snapshot().total_bytes > 0);
        assert!(pool.buffers.lock().unwrap().capacity() > 0);
        assert_eq!(plan.remaining_slots(), 4);
        drop(plan);
        assert_eq!(pool.snapshot().total_bytes, 0);
        assert_eq!(pool.buffers.lock().unwrap().capacity(), 0);
    }

    #[test]
    fn projected_headers_fund_batch_and_nodes_with_every_nullable_buffer_present() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("label", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])),
                Arc::new(StringArray::from(vec![Some("one"), None, Some("three")])),
            ],
        )
        .unwrap();
        assert!(batch.columns().iter().all(|array| array.nulls().is_some()));
        let physical_slots = batch
            .columns()
            .iter()
            .map(|array| array.to_data().buffers().len() + 1)
            .sum::<usize>();
        let header_bytes =
            SharedCacheMemoryPool::projected_batch_claim_header_bytes(&schema, 3, 3).unwrap();
        assert!(header_bytes >= SharedCacheMemoryPool::batch_claim_header_bytes(&batch));
        assert!(
            header_bytes > physical_slots * SharedCacheMemoryPool::buffer_claim_header_bytes(),
            "batch and recursive nodes require credit beyond physical buffer ownership"
        );
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(1 << 20, 0, 1 << 19).unwrap());
        let mut plan = pool
            .reserve_future_buffer_slots(2 * physical_slots)
            .unwrap();
        plan.reserve_headers(header_bytes).unwrap();
        let mut payload = pool
            .try_reserve(WorkerMemoryKind::SealScratch, 4096)
            .unwrap();
        let ordinary = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, pool.available_bytes())
            .unwrap();
        let claimed = pool
            .claim_batch_with_reservation_and_plan(batch, &mut payload, &mut plan)
            .unwrap();
        assert_eq!(claimed.column(0).null_count(), 1);
        assert_eq!(claimed.column(1).null_count(), 1);
        drop((claimed, ordinary, payload, plan));
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn producer_plans_protect_metadata_with_full_normal_lane_and_query_pins() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(1 << 20, 0, 1 << 19).unwrap());
        let mut first = planned(&pool, 32);
        let mut second = planned(&pool, 32);
        let ordinary = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, pool.available_bytes())
            .unwrap();
        let mut scratch = pool
            .try_reserve(WorkerMemoryKind::SealScratch, 4096)
            .unwrap();
        let captured = pool
            .claim_batch_with_reservation_and_plan(small_batch(), &mut scratch, &mut first)
            .unwrap();
        drop(scratch);
        let before = pool.snapshot();
        assert!(before.seal_scratch_bytes > 0);
        assert!(before.metadata_bytes > 0);
        assert!(pool.claim_batch(captured.clone()).is_err());
        assert_eq!(
            pool.snapshot().seal_scratch_bytes,
            before.seal_scratch_bytes
        );
        drop(ordinary);
        let query = pool.claim_batch(captured.clone()).unwrap();
        assert_eq!(pool.snapshot().seal_scratch_bytes, 0);
        drop(captured);
        let ordinary = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, pool.available_bytes())
            .unwrap();
        let mut scratch = pool
            .try_reserve(WorkerMemoryKind::SealScratch, 4096)
            .unwrap();
        let next = pool
            .claim_batch_with_reservation_and_plan(small_batch(), &mut scratch, &mut second)
            .unwrap();
        assert_eq!(query.num_rows(), 3);
        assert_eq!(next.num_rows(), 3);
        drop((ordinary, scratch, query, next, first, second));
        assert_eq!(pool.pending_buffer_slots.load(Ordering::Relaxed), 0);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn failed_planned_claim_restores_credits_and_cancel_reclaims_registry() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(1 << 20, 0, 1 << 19).unwrap());
        let mut plan = planned(&pool, 32);
        let slots = plan.remaining_slots();
        let headers = plan.remaining_header_bytes();
        let schema = Arc::new(Schema::new(vec![
            Field::new("first", DataType::Int64, false),
            Field::new("second", DataType::Int64, false),
        ]));
        let first: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let bytes = first.to_data().buffers()[0].capacity();
        let batch = RecordBatch::try_new(
            schema,
            vec![first, Arc::new(Int64Array::from(vec![4, 5, 6]))],
        )
        .unwrap();
        let mut scratch = pool
            .try_reserve(WorkerMemoryKind::SealScratch, bytes)
            .unwrap();
        assert!(
            pool.claim_batch_with_reservation_and_plan(batch, &mut scratch, &mut plan)
                .is_err()
        );
        assert_eq!(plan.remaining_slots(), slots);
        assert_eq!(plan.remaining_header_bytes(), headers);
        assert_eq!(pool.snapshot().seal_scratch_bytes, 0);
        drop((scratch, plan));
        assert_eq!(pool.pending_buffer_slots.load(Ordering::Relaxed), 0);
        assert_eq!(pool.buffers.lock().unwrap().capacity(), 0);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn planned_split_forwards_future_splits_without_new_admission() {
        let pool = Arc::new(SharedCacheMemoryPool::new(1 << 20));
        let mut producer = planned(&pool, 32);
        let ordinary = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, pool.available_bytes())
            .unwrap();
        let before = pool.reserved();
        let mut capture = producer.split_off_with_splits(32, 2).unwrap();
        let concat = capture.split_off(8).unwrap();
        let take = capture.split_off(8).unwrap();
        assert_eq!(producer.remaining_slots(), 0);
        assert_eq!(capture.remaining_slots(), 16);
        assert_eq!(pool.pending_buffer_slots.load(Ordering::Relaxed), 32);
        assert_eq!(pool.reserved(), before);
        drop(concat);
        assert_eq!(pool.pending_buffer_slots.load(Ordering::Relaxed), 24);
        drop((ordinary, producer, capture, take));
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn prospective_token_does_not_keep_its_worker_alive() {
        let pool = Arc::new(SharedCacheMemoryPool::new(1 << 20));
        let weak = Arc::downgrade(&pool);
        let token = planned(&pool, 32);
        drop(pool);
        assert!(weak.upgrade().is_none());
        drop(token);
    }

    #[test]
    fn normal_query_alias_releases_seal_lane_while_pinned() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(1 << 20, 0, 1 << 19).unwrap());
        let mut charge = pool
            .try_reserve(WorkerMemoryKind::SealScratch, 4096)
            .unwrap();
        let captured = pool
            .claim_batch_with_reservation(small_batch(), &mut charge)
            .unwrap();
        drop(charge);
        assert!(pool.snapshot().seal_scratch_bytes > 0);
        let query = pool.claim_batch(captured.clone()).unwrap();
        assert_eq!(pool.snapshot().seal_scratch_bytes, 0);
        drop(captured);
        let next_seal = pool
            .try_reserve(WorkerMemoryKind::SealScratch, 1 << 19)
            .unwrap();
        assert_eq!(query.num_rows(), 3);
        drop(next_seal);
        drop(query);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn denied_query_alias_preserves_canonical_seal_owner() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(1 << 20, 0, 1 << 19).unwrap());
        let mut charge = pool
            .try_reserve(WorkerMemoryKind::SealScratch, 4096)
            .unwrap();
        let captured = pool
            .claim_batch_with_reservation(small_batch(), &mut charge)
            .unwrap();
        drop(charge);
        let ordinary = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, pool.available_bytes())
            .unwrap();
        let before = pool.snapshot().seal_scratch_bytes;
        assert!(pool.claim_batch(captured.clone()).is_err());
        assert_eq!(pool.snapshot().seal_scratch_bytes, before);
        assert_eq!(captured.num_rows(), 3);
        drop(ordinary);
        let query = pool.claim_batch(captured.clone()).unwrap();
        assert_eq!(pool.snapshot().seal_scratch_bytes, 0);
        drop(captured);
        drop(query);
        assert_eq!(pool.reserved(), 0);
    }

    #[derive(Debug)]
    struct WrapperCache(Mutex<Option<RecordBatch>>);
    impl WorkerCacheReclaimer for WrapperCache {
        fn reclaim_one(&self) -> bool {
            let batch = self.0.lock().unwrap().take();
            let reclaimed = batch.is_some();
            drop(batch);
            reclaimed
        }
    }

    #[test]
    fn header_admission_can_evict_a_wrapper_of_the_same_backing() {
        let pool = Arc::new(SharedCacheMemoryPool::new(1 << 20));
        let original = pool.claim_batch(small_batch()).unwrap();
        let wrapper = pool.claim_batch(original.clone()).unwrap();
        let cache = Arc::new(WrapperCache(Mutex::new(Some(wrapper))));
        let reclaimer: Arc<dyn WorkerCacheReclaimer> = cache.clone();
        pool.register_cache_reclaimer(Arc::downgrade(&reclaimer));
        let blocker = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, pool.available_bytes())
            .unwrap();
        let (sender, receiver) = std::sync::mpsc::channel();
        let worker_pool = Arc::clone(&pool);
        let worker_batch = original.clone();
        let worker = std::thread::spawn(move || {
            sender.send(worker_pool.claim_batch(worker_batch)).unwrap();
        });
        let query = receiver
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("same-backing wrapper eviction must not reacquire a held header mutex")
            .unwrap();
        worker.join().unwrap();
        assert!(cache.0.lock().unwrap().is_none());
        assert_eq!(query.num_rows(), 3);
        drop(blocker);
        drop(query);
        drop(original);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn repeated_wrapper_claims_release_header_liability() {
        let pool = Arc::new(SharedCacheMemoryPool::new(1 << 20));
        let cached = pool.claim_batch(small_batch()).unwrap();
        let baseline = pool.reserved();
        for _ in 0..2000 {
            let query = pool.claim_batch(cached.clone()).unwrap();
            assert!(pool.reserved() > baseline);
            drop(query);
            assert_eq!(pool.reserved(), baseline);
        }
        drop(cached);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn preadmitted_seal_charge_transfers_without_double_charge_and_pins() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(4096, 0, 2048).unwrap());
        let mut charge = pool
            .try_reserve(WorkerMemoryKind::SealScratch, 2048)
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let original =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3]))]).unwrap();
        let claimed = pool
            .claim_batch_with_reservation(original, &mut charge)
            .unwrap();
        assert!(pool.snapshot().seal_scratch_bytes >= 2048);
        assert!(pool.reserved() > 2048);
        assert!(charge.size() < 2048);
        assert_eq!(pool.unclaimed_batch_bytes(&claimed), 0);
        let shared = pool
            .claim_batch_with_reservation(claimed.clone(), &mut charge)
            .unwrap();
        drop(charge);
        let pinned = pool.reserved();
        assert!(pinned > 0);
        assert!(pool.snapshot().seal_scratch_bytes > 0);
        assert!(pool.snapshot().metadata_bytes > 0);
        drop(claimed);
        assert_eq!(pool.reserved(), pinned);
        drop(shared);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn invalid_headroom_is_rejected_instead_of_clamped() {
        assert!(SharedCacheMemoryPool::with_policy(100, 101, 0).is_err());
        assert!(SharedCacheMemoryPool::with_policy(100, 80, 21).is_err());
        assert!(SharedCacheMemoryPool::with_policy(usize::MAX, usize::MAX, 1).is_err());
        assert!(SharedCacheMemoryPool::with_seal_headroom(100, 101).is_err());
        let pool = SharedCacheMemoryPool::with_policy(100, 10, 20).unwrap();
        let state = pool.snapshot();
        assert_eq!(state.configured_limit_bytes, 100);
        assert_eq!(state.unmanaged_headroom_bytes, 10);
        assert_eq!(state.seal_headroom_bytes, 20);
        assert_eq!(pool.normal_limit_bytes(), 70);
    }

    #[test]
    fn subsystem_reservations_share_budget_and_preserve_seal_headroom() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(100, 10, 20).unwrap());
        let mut ingestion = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, 50)
            .unwrap();
        let metadata = pool
            .try_reserve(WorkerMemoryKind::ResidentMetadata, 20)
            .unwrap();
        assert!(!pool.can_admit(1));
        assert!(
            pool.try_reserve(WorkerMemoryKind::IngestionBuffers, 1)
                .is_err()
        );
        let scratch = pool.try_reserve(WorkerMemoryKind::SealScratch, 20).unwrap();
        assert!(pool.try_reserve(WorkerMemoryKind::SealScratch, 1).is_err());
        let state = pool.snapshot();
        assert_eq!(state.total_bytes, 90);
        assert_eq!(state.ingestion_bytes, 50);
        assert_eq!(state.metadata_bytes, 20);
        assert_eq!(state.seal_scratch_bytes, 20);
        assert_eq!(state.overcommit_bytes, 0);
        assert!(ingestion.try_resize(51).is_err());
        assert_eq!(
            ingestion.size(),
            50,
            "failed growth preserves the existing charge"
        );
        ingestion.try_resize(30).unwrap();
        assert_eq!(pool.reserved(), 70);
        drop((ingestion, metadata, scratch));
        assert_eq!(pool.reserved(), 0);
        assert_eq!(pool.snapshot().peak_bytes, 90);
    }

    #[test]
    fn query_and_cache_accounting_share_explicit_worker_charges() {
        let pool = Arc::new(SharedCacheMemoryPool::with_seal_headroom(100, 20).unwrap());
        let dynamic: Arc<dyn MemoryPool> = pool.clone();
        let query = MemoryConsumer::new("query-test")
            .with_can_spill(true)
            .register(&dynamic);
        let metadata = pool
            .try_reserve(WorkerMemoryKind::ResidentMetadata, 50)
            .unwrap();
        query.try_grow(30).unwrap();
        assert!(query.try_grow(1).is_err());
        assert_eq!(pool.snapshot().query_bytes, 30);
        assert_eq!(pool.snapshot().metadata_bytes, 50);
        drop(metadata);
        query.try_grow(20).unwrap();
        drop(query);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn infallible_operator_overcommit_is_reported_and_released() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(100, 10, 20).unwrap());
        let dynamic: Arc<dyn MemoryPool> = pool.clone();
        let query = MemoryConsumer::new("infallible-query").register(&dynamic);
        query.grow(110);
        let state = pool.snapshot();
        assert_eq!(state.query_bytes, 110);
        assert_eq!(state.overcommit_bytes, 20);
        assert_eq!(state.infallible_overcommit_events, 1);
        assert!(pool.try_reserve(WorkerMemoryKind::SealScratch, 1).is_err());
        drop(query);
        assert_eq!(pool.snapshot().overcommit_bytes, 0);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn seal_lane_and_ordinary_allocations_admit_independently_with_shared_total() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(100, 10, 20).unwrap());
        let mut seal = pool.try_reserve(WorkerMemoryKind::SealScratch, 20).unwrap();
        assert_eq!(pool.available_bytes(), 70);
        let ingestion = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, 50)
            .unwrap();
        let dynamic: Arc<dyn MemoryPool> = pool.clone();
        let query = MemoryConsumer::new("query-test")
            .with_can_spill(true)
            .register(&dynamic);
        query.try_grow(20).unwrap();
        assert_eq!(pool.reserved(), 90);
        assert_eq!(pool.available_bytes(), 0);
        assert!(query.try_grow(1).is_err());
        assert!(
            pool.try_reserve(WorkerMemoryKind::ResidentMetadata, 1)
                .is_err()
        );
        drop((query, ingestion));
        seal.try_resize(60).unwrap();
        assert_eq!(
            pool.available_bytes(),
            30,
            "shared cap constrains ordinary allocations even with normal lane free"
        );
        assert!(
            pool.try_reserve(WorkerMemoryKind::ResidentMetadata, 31)
                .is_err()
        );
        drop(seal);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn legitimate_seal_lane_occupancy_does_not_count_as_query_overcommit() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(100, 10, 20).unwrap());
        let seal = pool.try_reserve(WorkerMemoryKind::SealScratch, 20).unwrap();
        let dynamic: Arc<dyn MemoryPool> = pool.clone();
        let query = MemoryConsumer::new("infallible-query").register(&dynamic);
        query.grow(70);
        let state = pool.snapshot();
        assert_eq!(state.total_bytes, 90);
        assert_eq!(state.non_seal_overcommit_bytes, 0);
        assert_eq!(state.overcommit_bytes, 0);
        assert_eq!(state.infallible_overcommit_events, 0);
        drop((query, seal));
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn infallible_query_consumption_of_seal_headroom_is_observable() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(100, 10, 20).unwrap());
        let dynamic: Arc<dyn MemoryPool> = pool.clone();
        let query = MemoryConsumer::new("infallible-query").register(&dynamic);
        query.grow(80);
        let state = pool.snapshot();
        assert_eq!(state.overcommit_bytes, 0);
        assert_eq!(state.non_seal_overcommit_bytes, 10);
        assert_eq!(state.infallible_overcommit_events, 1);
        drop(query);
        assert_eq!(pool.snapshot().non_seal_overcommit_bytes, 0);
    }

    #[tokio::test]
    async fn capacity_notification_registers_before_capacity_check() {
        let pool = Arc::new(SharedCacheMemoryPool::new(100));
        let held = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, 100)
            .unwrap();
        let changed = pool.capacity_available();
        assert!(!pool.can_admit(1));
        drop(held);
        tokio::time::timeout(std::time::Duration::from_secs(1), changed)
            .await
            .unwrap();
        assert!(pool.can_admit(100));
    }

    #[tokio::test]
    async fn oversize_wait_is_rejected_without_holding_capacity() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(100, 10, 20).unwrap());
        assert!(
            pool.reserve(WorkerMemoryKind::IngestionBuffers, 71)
                .await
                .is_err()
        );
        assert!(
            pool.reserve(WorkerMemoryKind::SealScratch, 91)
                .await
                .is_err()
        );
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn release_wakes_waiter_and_cancellation_releases_owned_charge() {
        let pool = Arc::new(SharedCacheMemoryPool::new(100));
        let held = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, 100)
            .unwrap();
        let waiting_pool = Arc::clone(&pool);
        let waiting = tokio::spawn(async move {
            waiting_pool
                .reserve(WorkerMemoryKind::ResidentMetadata, 60)
                .await
        });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        drop(held);
        let acquired = tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(pool.snapshot().metadata_bytes, 60);
        let (ready, receiver) = tokio::sync::oneshot::channel();
        let owner = tokio::spawn(async move {
            let _held = acquired;
            ready.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        receiver.await.unwrap();
        owner.abort();
        assert!(owner.await.unwrap_err().is_cancelled());
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn cancelled_wait_never_charges_and_error_path_releases() {
        let pool = Arc::new(SharedCacheMemoryPool::new(100));
        let held = pool
            .try_reserve(WorkerMemoryKind::SealScratch, 100)
            .unwrap();
        let waiting_pool = Arc::clone(&pool);
        let waiter = tokio::spawn(async move {
            waiting_pool
                .reserve(WorkerMemoryKind::IngestionBuffers, 50)
                .await
        });
        tokio::task::yield_now().await;
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());
        assert_eq!(pool.reserved(), 100);
        drop(held);
        let fails = || -> Result<()> {
            let _charge = pool.try_reserve(WorkerMemoryKind::ResidentMetadata, 40)?;
            Err(DataFusionError::Execution("injected failure".into()))
        };
        assert!(fails().is_err());
        assert_eq!(pool.reserved(), 0);
    }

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
        assert!(pool.snapshot().cache_bytes > 0);
        assert!(pool.snapshot().metadata_bytes > 0);
        assert_eq!(pool.snapshot().query_bytes, 0);
        let slice = claimed.slice(1, 1);
        let second = pool.claim_batch(slice).unwrap();
        assert_eq!(
            pool.snapshot().cache_bytes,
            original
                .columns()
                .iter()
                .map(|column| {
                    fn backing(data: &ArrayData) -> usize {
                        data.buffers()
                            .iter()
                            .chain(data.nulls().map(NullBuffer::buffer))
                            .map(|buffer| buffer.capacity().max(buffer.len()))
                            .sum::<usize>()
                            + data.child_data().iter().map(backing).sum::<usize>()
                    }
                    backing(&column.to_data())
                })
                .sum::<usize>(),
            "repeated sliced claims share backing reservations"
        );
        drop(original);
        drop(claimed);
        assert!(
            pool.reserved() >= bytes,
            "nested slice retains all referenced buffers and wrapper headers"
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
