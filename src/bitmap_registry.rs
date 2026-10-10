// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! In-memory bitmap registry for upsert invalidation.
//!
//! Stores validity bitmaps for immutable segments in memory so that upsert
//! invalidations can flip bits without per-row disk I/O. Bitmaps are flushed
//! to disk atomically during segment flush for crash consistency.

use std::fmt::Debug;
use std::io::Write;
use std::ops::Deref;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};

use anyhow::{Context, Result};
use roaring::RoaringBitmap;

pub use crate::bitmap_journal::BitmapAllocator;
use crate::bitmap_journal::{
    Allocator, ChargedKey, ChargedMap, Grant, JournalBitmap, reserve, reserve_seal_scratch,
};
use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerMemoryKind, WorkerMemoryReservation};
use crate::catalog::Catalog;
use crate::parquet_segment::ParquetSegment;

/// A live bitmap whose resident grant follows every reader handle.
#[derive(Debug)]
pub struct OwnedBitmap {
    bitmap: RwLock<RoaringBitmap>,
    _resident_charge: Option<Box<dyn Debug + Send + Sync>>,
    memory: Option<Arc<SharedCacheMemoryPool>>,
    mutation_grant: Mutex<crate::bitmap_journal::Grant>,
}

impl OwnedBitmap {
    pub const fn new(bitmap: RoaringBitmap) -> Self {
        Self {
            bitmap: RwLock::new(bitmap),
            _resident_charge: None,
            memory: None,
            mutation_grant: Mutex::new(None),
        }
    }

    pub fn with_charge(bitmap: RoaringBitmap, charge: Box<dyn Debug + Send + Sync>) -> Self {
        Self {
            bitmap: RwLock::new(bitmap),
            _resident_charge: Some(charge),
            memory: None,
            mutation_grant: Mutex::new(None),
        }
    }

    /// Admission precedes the deep clone while holding the source read lock.
    pub fn snapshot(&self) -> Result<BitmapSnapshot> {
        self.snapshot_as(WorkerMemoryKind::ResidentMetadata)
    }

    fn snapshot_as(&self, kind: WorkerMemoryKind) -> Result<BitmapSnapshot> {
        let bitmap = self
            .read()
            .map_err(|e| anyhow::anyhow!("validity lock poisoned: {e}"))?;
        self.snapshot_locked_as(&bitmap, kind)
    }

    /// Capture bytes under an existing read guard without recursively locking.
    /// The caller must keep the guard held through this admission and clone.
    pub fn snapshot_locked(&self, bitmap: &RoaringBitmap) -> Result<BitmapSnapshot> {
        self.snapshot_locked_as(bitmap, WorkerMemoryKind::ResidentMetadata)
    }

    pub(crate) fn snapshot_locked_as(
        &self,
        bitmap: &RoaringBitmap,
        kind: WorkerMemoryKind,
    ) -> Result<BitmapSnapshot> {
        let charge = self
            .memory
            .as_ref()
            .map(|pool| -> Result<_> { Ok(pool.try_reserve(kind, bitmap_clone_bytes(bitmap)?)?) })
            .transpose()?;
        Ok(BitmapSnapshot {
            bitmap: bitmap.clone(),
            charge,
            memory: self.memory.clone(),
        })
    }
}

impl OwnedBitmap {
    pub fn memory_pool(&self) -> Option<Arc<SharedCacheMemoryPool>> {
        self.memory.clone()
    }

    /// Preserve live mutation backing liability independently of baseline and
    /// future committed generations, including after registry removal.
    fn prepare_mutation(&self, bitmap: &RoaringBitmap, policy: &Allocator) -> Result<()> {
        let mut grant = self
            .mutation_grant
            .lock()
            .map_err(|error| anyhow::anyhow!("live validity grant poisoned: {error}"))?;
        if grant.is_none() {
            *grant = reserve(policy, JournalBitmap::generation_bound(bitmap)?)?;
        }
        drop(grant);
        Ok(())
    }
}

impl Deref for OwnedBitmap {
    type Target = RwLock<RoaringBitmap>;
    fn deref(&self) -> &Self::Target {
        &self.bitmap
    }
}

pub type BitmapHandle = Arc<OwnedBitmap>;

/// Immutable visibility copy, retaining its separate allocation grant.
#[derive(Debug)]
pub struct BitmapSnapshot {
    bitmap: RoaringBitmap,
    charge: Option<WorkerMemoryReservation>,
    memory: Option<Arc<SharedCacheMemoryPool>>,
}
impl BitmapSnapshot {
    /// Move a detached snapshot into a read owner without cloning its bitmap.
    /// Admission covers the owner Arc and boxed charge storage before allocation.
    pub(crate) fn into_owned(self) -> Result<OwnedBitmap> {
        let headers = self
            .memory
            .as_ref()
            .map(|pool| {
                pool.try_reserve(
                    WorkerMemoryKind::QueryScratch,
                    std::mem::size_of::<OwnedBitmap>()
                        + 2 * std::mem::size_of::<usize>()
                        + std::mem::size_of::<(
                            Option<WorkerMemoryReservation>,
                            Option<WorkerMemoryReservation>,
                        )>(),
                )
            })
            .transpose()?;
        Ok(OwnedBitmap {
            bitmap: RwLock::new(self.bitmap),
            _resident_charge: Some(Box::new((self.charge, headers))),
            memory: self.memory,
            mutation_grant: Mutex::new(None),
        })
    }

    pub const fn untracked(bitmap: RoaringBitmap) -> Self {
        Self {
            bitmap,
            charge: None,
            memory: None,
        }
    }
    /// Transfer an already admitted allocation into the returned bitmap owner.
    pub fn from_admitted(
        bitmap: RoaringBitmap,
        memory: Option<Arc<SharedCacheMemoryPool>>,
        mut charge: Option<WorkerMemoryReservation>,
    ) -> Result<Self> {
        if let Some(charge) = &mut charge {
            charge.try_resize(bitmap_clone_bytes(&bitmap)?)?;
        }
        Ok(Self {
            bitmap,
            charge,
            memory,
        })
    }
    /// Some Roaring container intersections allocate a temporary bitset.
    pub fn intersect(&mut self, matches: &RoaringBitmap) -> Result<()> {
        let extra = usize::try_from(self.bitmap.statistics().n_containers)?
            .checked_mul(8192)
            .context("bitmap intersection bound overflow")?;
        let scratch = self
            .memory
            .as_ref()
            .map(|pool| pool.try_reserve(WorkerMemoryKind::ResidentMetadata, extra))
            .transpose()?;
        self.bitmap &= matches;
        if let Some(scratch) = scratch
            && let Some(charge) = &mut self.charge
        {
            charge.merge(scratch)?;
        }
        Ok(())
    }
    /// Pre-admit physical row selection Vec growth before building the mask.
    pub fn selection_charge(
        &self,
        rows: usize,
        groups: usize,
    ) -> Result<Option<WorkerMemoryReservation>> {
        let selectors = rows
            .checked_add(groups)
            .and_then(|v| v.checked_mul(2))
            .context("row selection bound overflow")?;
        let capacity = selectors
            .checked_next_power_of_two()
            .context("row selection capacity overflow")?;
        let bytes = capacity
            .checked_mul(2 * std::mem::size_of::<parquet::arrow::arrow_reader::RowSelector>())
            .and_then(|v| {
                v.checked_add(groups.checked_mul(
                    std::mem::size_of::<
                        datafusion::datasource::physical_plan::parquet::RowGroupAccess,
                    >() + std::mem::size_of::<bool>(),
                )?)
            })
            .context("row selection bound overflow")?;
        self.memory
            .as_ref()
            .map(|pool| pool.try_reserve(WorkerMemoryKind::ResidentMetadata, bytes))
            .transpose()
            .map_err(Into::into)
    }
}
impl std::borrow::Borrow<RoaringBitmap> for BitmapSnapshot {
    fn borrow(&self) -> &RoaringBitmap {
        &self.bitmap
    }
}
impl Deref for BitmapSnapshot {
    type Target = RoaringBitmap;
    fn deref(&self) -> &Self::Target {
        &self.bitmap
    }
}

/// Clone Vec storage is bounded by the source's measured container capacities.
pub fn bitmap_clone_bytes(bitmap: &RoaringBitmap) -> Result<usize> {
    let stats = bitmap.statistics();
    let payload = stats
        .n_bytes_array_containers
        .checked_add(stats.n_bytes_bitset_containers)
        .and_then(|v| v.checked_add(stats.n_bytes_run_containers))
        .context("bitmap size overflow")?;
    let container_bytes = std::mem::size_of::<Vec<u16>>() + 2 * std::mem::size_of::<usize>();
    usize::try_from(payload)
        .context("bitmap size exceeds usize")?
        .checked_add(
            usize::try_from(stats.n_containers)?
                .checked_mul(container_bytes)
                .context("bitmap size overflow")?,
        )
        .context("bitmap size overflow")
}

/// Bound for live run-container capacity, including one doubling from a
/// non-power-of-two clone capacity, plus its container vector.
///
/// Malformed decoder input uses a larger transient bound in
/// `bitmap_allocation_bound`.
pub fn bitmap_bytes_for_rows(rows: usize) -> Result<usize> {
    anyhow::ensure!(
        u32::try_from(rows).is_ok(),
        "bitmap row count exceeds u32::MAX"
    );
    let containers = rows.div_ceil(65536);
    containers
        .checked_mul(262_144 + std::mem::size_of::<Vec<u16>>() + 2 * std::mem::size_of::<usize>())
        .context("bitmap allocation bound overflow")
}

/// Shared registry mapping `table_name → segment_id → live bitmap`.
///
/// Used by the ingestion path to perform in-memory bit flips during upsert
/// invalidation instead of per-row disk I/O. Bitmaps are periodically
/// flushed to disk alongside offset checkpoints.
#[derive(Debug, Default)]
pub struct RegistryMap {
    tables: ChargedMap<ChargedKey, RegistryTable>,
}
impl Deref for RegistryMap {
    type Target = std::collections::HashMap<ChargedKey, RegistryTable>;
    fn deref(&self) -> &Self::Target {
        &self.tables
    }
}
impl RegistryMap {
    pub fn get_mut(&mut self, table: &str) -> Option<&mut RegistryTable> {
        self.tables.get_mut(table)
    }
    pub fn remove(&mut self, table: &str) -> Option<RegistryTable> {
        self.tables.remove(table)
    }
}

#[derive(Debug, Default)]
pub struct RegistryTable {
    entries: ChargedMap<RegistryKey, BitmapHandle>,
    pending_installs: usize,
    epoch: u64,
}
impl Deref for RegistryTable {
    type Target = ChargedMap<RegistryKey, BitmapHandle>;
    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}
impl RegistryTable {
    pub fn get_mut(&mut self, segment: &str) -> Option<&mut BitmapHandle> {
        self.entries.get_mut(segment)
    }
    pub fn remove(&mut self, segment: &str) -> Option<BitmapHandle> {
        self.entries.remove(segment)
    }
}

/// A registry key whose preallocated storage and admission have the same owner.
#[derive(Debug)]
pub struct RegistryKey {
    text: String,
    _allocation: Grant,
}
impl RegistryKey {
    pub fn as_str(&self) -> &str {
        &self.text
    }
    fn new(text: &str, policy: &Allocator) -> Result<Self> {
        let allocation = reserve(policy, text.len())?;
        Ok(Self {
            text: text.to_owned(),
            _allocation: allocation,
        })
    }
}
impl std::borrow::Borrow<str> for RegistryKey {
    fn borrow(&self) -> &str {
        &self.text
    }
}
impl Deref for RegistryKey {
    type Target = str;
    fn deref(&self) -> &Self::Target {
        &self.text
    }
}
impl std::hash::Hash for RegistryKey {
    fn hash<H: std::hash::Hasher>(&self, hasher: &mut H) {
        std::hash::Hash::hash(&self.text, hasher);
    }
}
impl PartialEq for RegistryKey {
    fn eq(&self, other: &Self) -> bool {
        self.text == other.text
    }
}
impl Eq for RegistryKey {}

/// The mutex and its allocation charge share one Arc lifetime. Gates remain
/// registered when a table is removed: recreating a table must not bypass a
/// still-pinned writer using the original gate.
#[derive(Debug)]
pub struct PublicationGate {
    mutex: tokio::sync::Mutex<()>,
    _allocation: Grant,
}
impl Deref for PublicationGate {
    type Target = tokio::sync::Mutex<()>;
    fn deref(&self) -> &Self::Target {
        &self.mutex
    }
}

/// Ordinary-lane capacity held before accepting rows for a future segment.
/// The exact segment key can be bound later without growing its allocation.
#[derive(Debug)]
pub struct RegistryInstallPlan {
    registry: Weak<BitmapRegistryState>,
    table: RegistryKey,
    table_epoch: u64,
    key: Option<RegistryKey>,
    dirty_key: Option<RegistryKey>,
    owner_headers: Arc<Grant>,
    identity_busy: Arc<AtomicBool>,
    consumed: bool,
    _allocation: Grant,
}
#[derive(Debug)]
struct RegistryIdentityCharge {
    _payload: Grant,
    _headers: Arc<Grant>,
    busy: Arc<AtomicBool>,
}
impl Drop for RegistryIdentityCharge {
    fn drop(&mut self) {
        // OwnedBitmap drops bitmap backing before this charge wrapper.
        self.busy.store(false, Ordering::Release);
    }
}
impl RegistryInstallPlan {
    /// Transfer prepaid owner headers into one target identity. Retry callers
    /// retain this identity instead of allocating another target under its grant.
    pub(crate) fn prepare_identity(
        &mut self,
        bitmap: RoaringBitmap,
        payload: Grant,
    ) -> Result<BitmapHandle> {
        let registry = self
            .registry
            .upgrade()
            .context("registry install owner dropped")?;
        let memory = registry.memory_pool()?;
        anyhow::ensure!(
            bitmap.is_empty() || payload.is_some() || allocator(&registry)?.is_none(),
            "configured registry identity requires prepaid bitmap payload"
        );
        // Require the previous charge's actual Arc field to be released,
        // rather than reusing credits while its destructor is still running.
        let busy = Arc::get_mut(&mut self.identity_busy)
            .context("prepared bitmap owner header already in use")?;
        *busy.get_mut() = true;
        Ok(Arc::new(OwnedBitmap {
            bitmap: RwLock::new(bitmap),
            _resident_charge: Some(Box::new(RegistryIdentityCharge {
                _payload: payload,
                _headers: Arc::clone(&self.owner_headers),
                busy: Arc::clone(&self.identity_busy),
            })),
            memory,
            mutation_grant: Mutex::new(None),
        }))
    }
}
impl Drop for RegistryInstallPlan {
    fn drop(&mut self) {
        if self.consumed {
            return;
        }
        if let Some(registry) = self.registry.upgrade() {
            let mut maps = registry
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(table) = maps.get_mut(self.table.text.as_str()) {
                // A removed table no longer owns the pending credit.
                if table.epoch == self.table_epoch {
                    table.pending_installs = table
                        .pending_installs
                        .checked_sub(1)
                        .expect("live registry install plan owns one pending slot");
                    let mut dirty = registry
                        .dirty
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if let Some(entries) = dirty.get_mut(self.table.text.as_str()) {
                        entries.pending_installs = entries
                            .pending_installs
                            .checked_sub(1)
                            .expect("live registry plan owns one dirty pending slot");
                    }
                    if dirty
                        .get(self.table.text.as_str())
                        .is_some_and(DirtyRegistryTable::is_empty)
                    {
                        dirty.remove(self.table.text.as_str());
                    }
                }
            }
        }
    }
}

#[derive(Debug, Default)]
pub struct BitmapRegistryState {
    bitmaps: RwLock<RegistryMap>,
    dirty: Mutex<ChargedMap<ChargedKey, DirtyRegistryTable>>,
    allocator: RwLock<Allocator>,
    memory: RwLock<Option<Arc<SharedCacheMemoryPool>>>,
    generation: AtomicU64,
    bitmap_clones: AtomicU64,
    bitmap_writes: AtomicU64,
    publications: Mutex<ChargedMap<ChargedKey, Arc<PublicationGate>>>,
}

impl Deref for BitmapRegistryState {
    type Target = RwLock<RegistryMap>;
    fn deref(&self) -> &Self::Target {
        &self.bitmaps
    }
}

#[derive(Debug, Default)]
struct DirtyRegistryTable {
    entries: ChargedMap<RegistryKey, DirtyValidity>,
    pending_installs: usize,
}
impl Deref for DirtyRegistryTable {
    type Target = ChargedMap<RegistryKey, DirtyValidity>;
    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}
impl std::ops::DerefMut for DirtyRegistryTable {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.entries
    }
}
impl DirtyRegistryTable {
    fn admit_insert(&mut self, allocator: &Allocator) -> Result<()> {
        let additional = self
            .pending_installs
            .checked_add(1)
            .context("dirty future slots overflow")?;
        self.entries.reserve_additional(additional, allocator)
    }
    fn is_empty(&self) -> bool {
        self.entries.is_empty() && self.pending_installs == 0
    }
}

#[derive(Debug)]
struct DirtyValidity {
    generation: u64,
    identity: BitmapHandle,
    committed: Option<Arc<JournalBitmap>>,
    committed_generation: u64,
    pending: ChargedMap<u32, PendingRow>,
    generations: ChargedMap<i32, PreparedGeneration>,
    maintenance: bool,
}

#[derive(Debug)]
struct PreparedGeneration {
    bytes: usize,
    grant: Arc<crate::bitmap_journal::Grant>,
    active: Weak<JournalBitmap>,
    busy: Arc<AtomicBool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PendingRow {
    partition: i32,
    generation: u64,
}

pub type BitmapRegistry = Arc<BitmapRegistryState>;

/// A captured validity generation, acknowledged only after local and required
/// shared publication finish. Identity protects against compaction replacement.
#[derive(Debug)]
pub struct ValiditySnapshot {
    pub segment_id: String,
    pub bitmap: Arc<JournalBitmap>,
    pub(crate) generation: u64,
    owner_partition: Option<i32>,
    identity: BitmapHandle,
    captured: Vec<(u32, PendingRow)>,
    dirty_generation: u64,
    _capture_grant: Option<Box<dyn std::fmt::Debug + Send + Sync>>,
    _output_grant: Arc<Option<Box<dyn std::fmt::Debug + Send + Sync>>>,
}

/// Serialize publication and compaction for this table without holding storage
/// locks across asynchronous object-store requests.
pub fn publication_lock(registry: &BitmapRegistry, table: &str) -> Result<Arc<PublicationGate>> {
    let policy = allocator(registry)?;
    let mut locks = registry
        .publications
        .lock()
        .map_err(|e| anyhow::anyhow!("validity publication registry poisoned: {e}"))?;
    if let Some(gate) = locks.get(table) {
        return Ok(Arc::clone(gate));
    }
    let key = ChargedKey::new(table, &policy)?;
    let allocation = reserve(
        &policy,
        std::mem::size_of::<PublicationGate>() + 2 * std::mem::size_of::<usize>(),
    )?;
    locks.admit_insert(&policy)?;
    let gate = Arc::new(PublicationGate {
        mutex: tokio::sync::Mutex::new(()),
        _allocation: allocation,
    });
    locks.insert(key, Arc::clone(&gate));
    drop(locks);
    Ok(gate)
}

/// Reserve key storage and aggregate live+future bucket capacity before ingress.
/// A producer keeps this token across capture/retry, and consumes it at install.
pub fn reserve_segment_install(
    registry: &BitmapRegistry,
    table: &str,
    segment_key_bytes: usize,
) -> Result<RegistryInstallPlan> {
    let policy = allocator(registry)?;
    // Prepare the stable publication owner before any table-local mutation.
    publication_lock(registry, table)?;
    let table_allocation = reserve(&policy, table.len())?;
    let key_allocation = reserve(&policy, segment_key_bytes)?;
    let dirty_key_allocation = reserve(&policy, segment_key_bytes)?;
    let owner_headers = reserve(
        &policy,
        std::mem::size_of::<OwnedBitmap>()
            + 2 * std::mem::size_of::<usize>()
            + std::mem::size_of::<RegistryIdentityCharge>()
            + std::mem::size_of::<Grant>() + 2 * std::mem::size_of::<usize>()
            + std::mem::size_of::<AtomicBool>() + 2 * std::mem::size_of::<usize>()
            // Journal target and its grant owner may coexist during transfer.
            + std::mem::size_of::<JournalBitmap>()
            + std::mem::size_of::<Grant>() + 4 * std::mem::size_of::<usize>(),
    )?;
    let plan_allocation = reserve(&policy, std::mem::size_of::<RegistryInstallPlan>())?;
    let mut maps = registry
        .write()
        .map_err(|e| anyhow::anyhow!("bitmap registry lock poisoned: {e}"))?;
    if !maps.contains_key(table) {
        let key = ChargedKey::new(table, &policy)?;
        maps.tables.admit_insert(&policy)?;
        maps.tables.insert(
            key,
            RegistryTable {
                epoch: next_generation(registry)?,
                ..RegistryTable::default()
            },
        );
    }
    let target = maps
        .get_mut(table)
        .context("prepared registry table missing")?;
    let pending = target
        .pending_installs
        .checked_add(1)
        .context("registry pending slots overflow")?;
    target.entries.reserve_additional(pending, &policy)?;
    let mut dirty = registry
        .dirty
        .lock()
        .map_err(|e| anyhow::anyhow!("validity dirty lock poisoned: {e}"))?;
    if !dirty.contains_key(table) {
        let key = ChargedKey::new(table, &policy)?;
        dirty.admit_insert(&policy)?;
        dirty.insert(key, DirtyRegistryTable::default());
    }
    let dirty_table = dirty
        .get_mut(table)
        .context("prepared dirty table missing")?;
    let dirty_pending = dirty_table
        .pending_installs
        .checked_add(1)
        .context("dirty pending slots overflow")?;
    dirty_table
        .entries
        .reserve_additional(dirty_pending, &policy)?;
    // Allocate token strings only after every fallible reservation succeeds.
    let plan = RegistryInstallPlan {
        registry: Arc::downgrade(registry),
        table: RegistryKey {
            text: table.to_owned(),
            _allocation: table_allocation,
        },
        table_epoch: target.epoch,
        key: Some(RegistryKey {
            text: String::with_capacity(segment_key_bytes),
            _allocation: key_allocation,
        }),
        dirty_key: Some(RegistryKey {
            text: String::with_capacity(segment_key_bytes),
            _allocation: dirty_key_allocation,
        }),
        owner_headers: Arc::new(owner_headers),
        identity_busy: Arc::new(AtomicBool::new(false)),
        consumed: false,
        _allocation: plan_allocation,
    };
    target.pending_installs = pending;
    dirty_table.pending_installs = dirty_pending;
    drop(dirty);
    drop(maps);
    Ok(plan)
}

/// Install with an existing future credit; no registry key or bucket allocation
/// occurs after dirty bookkeeping is admitted. Failure preserves old visibility.
pub fn install_bitmap_with_plan(
    plan: &mut RegistryInstallPlan,
    segment: &str,
    identity: BitmapHandle,
    dirty: bool,
) -> Result<()> {
    let registry = plan
        .registry
        .upgrade()
        .context("registry install owner dropped")?;
    anyhow::ensure!(!plan.consumed, "registry install plan already committed");
    let key = plan
        .key
        .as_mut()
        .context("registry install key already consumed")?;
    anyhow::ensure!(
        segment.len() <= key.text.capacity(),
        "registry segment key exceeds prepared extent"
    );
    anyhow::ensure!(
        key.text.is_empty() || key.text == segment,
        "registry plan bound to another segment"
    );
    if key.text.is_empty() {
        key.text.push_str(segment);
    }
    if dirty {
        let key = plan
            .dirty_key
            .as_mut()
            .context("prepared dirty key missing")?;
        anyhow::ensure!(
            segment.len() <= key.text.capacity(),
            "dirty key exceeds prepared extent"
        );
        anyhow::ensure!(
            key.text.is_empty() || key.text == segment,
            "dirty plan bound to another segment"
        );
        if key.text.is_empty() {
            key.text.push_str(segment);
        }
    }
    let mut maps = registry
        .write()
        .map_err(|e| anyhow::anyhow!("bitmap registry lock poisoned: {e}"))?;
    let target = maps
        .get_mut(plan.table.text.as_str())
        .context("prepared registry table removed")?;
    anyhow::ensure!(
        target.epoch == plan.table_epoch,
        "prepared registry table generation changed"
    );
    anyhow::ensure!(target.pending_installs > 0, "registry future slot missing");
    let mut dirty_state = registry
        .dirty
        .lock()
        .map_err(|e| anyhow::anyhow!("validity dirty lock poisoned: {e}"))?;
    let entries = dirty_state
        .get_mut(plan.table.text.as_str())
        .context("prepared dirty table removed")?;
    anyhow::ensure!(entries.pending_installs > 0, "dirty future slot missing");
    if dirty {
        anyhow::ensure!(
            entries
                .get(segment)
                .is_none_or(|entry| entry.pending.is_empty()),
            "registry install cannot overwrite pending replacements"
        );
        let generation = next_generation(&registry)?;
        let dirty_key = plan
            .dirty_key
            .take()
            .context("prepared dirty key missing")?;
        entries.insert(
            dirty_key,
            DirtyValidity {
                generation,
                identity: Arc::clone(&identity),
                committed: None,
                committed_generation: 0,
                pending: ChargedMap::default(),
                generations: ChargedMap::default(),
                maintenance: true,
            },
        );
    }
    let key = plan.key.take().context("prepared registry key missing")?;
    target.entries.insert(key, identity);
    target.pending_installs -= 1;
    entries.pending_installs -= 1;
    if entries.is_empty() {
        dirty_state.remove(plan.table.text.as_str());
    }
    plan.consumed = true;
    drop(dirty_state);
    drop(maps);
    Ok(())
}

/// Configure byte admission before startup hydration or ingestion. The allocator
/// is supplied by coordination; storage retains only its opaque grants.
pub fn configure_bitmap_allocator(
    registry: &BitmapRegistry,
    allocator: Arc<dyn BitmapAllocator>,
) -> Result<()> {
    let bitmaps = registry
        .read()
        .map_err(|e| anyhow::anyhow!("bitmap registry poisoned: {e}"))?;
    anyhow::ensure!(
        bitmaps.is_empty(),
        "configure bitmap allocator before hydration"
    );
    drop(bitmaps);
    anyhow::ensure!(
        registry
            .publications
            .lock()
            .map_err(|e| anyhow::anyhow!("publication registry poisoned: {e}"))?
            .is_empty(),
        "configure bitmap allocator before publication gates"
    );
    anyhow::ensure!(
        registry
            .dirty
            .lock()
            .map_err(|e| anyhow::anyhow!("dirty registry poisoned: {e}"))?
            .is_empty(),
        "configure bitmap allocator before dirty preparation"
    );
    *registry
        .allocator
        .write()
        .map_err(|e| anyhow::anyhow!("bitmap allocator poisoned: {e}"))? = Some(allocator);
    Ok(())
}

pub fn allocator(registry: &BitmapRegistry) -> Result<Allocator> {
    Ok(registry
        .allocator
        .read()
        .map_err(|e| anyhow::anyhow!("bitmap allocator poisoned: {e}"))?
        .clone())
}

fn next_generation(registry: &BitmapRegistry) -> Result<u64> {
    Ok(registry
        .generation
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
            value.checked_add(1)
        })
        .map_err(|_| anyhow::anyhow!("validity generation overflow"))?
        + 1)
}

fn dirty_entry<'a>(
    dirty: &'a mut ChargedMap<ChargedKey, DirtyRegistryTable>,
    table: &str,
    segment: &str,
    identity: &BitmapHandle,
    policy: &Allocator,
) -> Result<&'a mut DirtyValidity> {
    if !dirty.contains_key(table) {
        let key = ChargedKey::new(table, policy)?;
        dirty.admit_insert(policy)?;
        dirty.insert(key, DirtyRegistryTable::default());
    }
    let entries = dirty
        .get_mut(table)
        .context("validity dirty table missing")?;
    if !entries.contains_key(segment) {
        let key = RegistryKey::new(segment, policy)?;
        entries.admit_insert(policy)?;
        entries.insert(
            key,
            DirtyValidity {
                generation: 0,
                identity: Arc::clone(identity),
                committed: None,
                committed_generation: 0,
                pending: ChargedMap::default(),
                generations: ChargedMap::default(),
                maintenance: false,
            },
        );
    }
    let entry = entries
        .get_mut(segment)
        .context("validity dirty segment missing")?;
    if !Arc::ptr_eq(&entry.identity, identity) {
        *entry = DirtyValidity {
            generation: 0,
            identity: Arc::clone(identity),
            committed: None,
            committed_generation: 0,
            pending: ChargedMap::default(),
            generations: ChargedMap::default(),
            maintenance: false,
        };
    }
    Ok(entry)
}

/// Mark a whole maintenance generation. Compaction must reject pending hot
/// successors before changing row-ID space; it cannot overwrite their journal.
pub fn mark_dirty(
    registry: &BitmapRegistry,
    table: &str,
    segment: &str,
    identity: &BitmapHandle,
) -> Result<()> {
    let policy = allocator(registry)?;
    let mut dirty = registry
        .dirty
        .lock()
        .map_err(|e| anyhow::anyhow!("validity dirty lock poisoned: {e}"))?;
    let entry = dirty_entry(&mut dirty, table, segment, identity, &policy)?;
    anyhow::ensure!(
        entry.pending.is_empty(),
        "maintenance cannot overwrite pending replacements"
    );
    entry.generation = next_generation(registry)?;
    entry.maintenance = true;
    drop(dirty);
    Ok(())
}

/// Holds pre-admitted maintenance bookkeeping through physical publication.
/// Failure restores the original dirty generation before releasing its lock.
pub(crate) struct MaintenancePublication<'a> {
    dirty: std::sync::MutexGuard<'a, ChargedMap<ChargedKey, DirtyRegistryTable>>,
    table: &'a str,
    segment: &'a str,
    previous: Option<DirtyValidity>,
}
impl MaintenancePublication<'_> {
    pub(crate) fn commit(mut self) {
        self.previous = None;
    }
}
impl Drop for MaintenancePublication<'_> {
    fn drop(&mut self) {
        if let Some(previous) = self.previous.take()
            && let Some(entry) = self
                .dirty
                .get_mut(self.table)
                .and_then(|table| table.get_mut(self.segment))
        {
            *entry = previous;
        }
    }
}

/// Prepare all fallible dirty admission before the compaction's durable swap.
/// The caller holds registry and publication barriers in the existing lock order.
pub(crate) fn prepare_maintenance_publication<'a>(
    registry: &'a BitmapRegistry,
    table: &'a str,
    segment: &'a str,
    current: &BitmapHandle,
    replacement: &BitmapHandle,
) -> Result<MaintenancePublication<'a>> {
    let policy = allocator(registry)?;
    let mut dirty = registry
        .dirty
        .lock()
        .map_err(|e| anyhow::anyhow!("validity dirty lock poisoned: {e}"))?;
    let entry = dirty_entry(&mut dirty, table, segment, current, &policy)?;
    anyhow::ensure!(
        entry.pending.is_empty(),
        "maintenance cannot overwrite pending replacements"
    );
    let generation = next_generation(registry)?;
    let previous = std::mem::replace(
        entry,
        DirtyValidity {
            generation,
            identity: Arc::clone(replacement),
            committed: None,
            committed_generation: 0,
            pending: ChargedMap::default(),
            generations: ChargedMap::default(),
            maintenance: true,
        },
    );
    Ok(MaintenancePublication {
        dirty,
        table,
        segment,
        previous: Some(previous),
    })
}

/// Preparation ownership retained until the caller resolves its upsert attempt.
///
/// Unused preparations release their baseline and table capacity on drop. An
/// unresolved durable PK intent must preserve its resources for exact-event retry.
#[derive(Debug)]
#[must_use]
pub struct InvalidationPreflight {
    registry: BitmapRegistry,
    table: String,
    segment: String,
    identity: BitmapHandle,
    owner: i32,
    preserve: bool,
    _token_grant: crate::bitmap_journal::Grant,
}

impl InvalidationPreflight {
    pub fn table_name(&self) -> &str {
        &self.table
    }

    pub fn segment_id(&self) -> &str {
        &self.segment
    }

    pub const fn owner_partition(&self) -> i32 {
        self.owner
    }

    /// Keep completion resources after an unresolved durable upsert failure.
    pub const fn preserve_for_retry(&mut self) {
        self.preserve = true;
    }
}

impl Drop for InvalidationPreflight {
    fn drop(&mut self) {
        if self.preserve {
            return;
        }
        let Ok(mut dirty) = self.registry.dirty.lock() else {
            // Poison is fail-closed: no visibility mutation or ownership release.
            return;
        };
        if let Some(entries) = dirty.get_mut(self.table.as_str()) {
            if let Some(entry) = entries.get_mut(self.segment.as_str())
                && Arc::ptr_eq(&entry.identity, &self.identity)
                && !entry
                    .pending
                    .values()
                    .any(|row| row.partition == self.owner)
            {
                entry.generations.remove(&self.owner);
            }
            let unused = entries.get(self.segment.as_str()).is_some_and(|entry| {
                Arc::ptr_eq(&entry.identity, &self.identity)
                    && entry.pending.is_empty()
                    && !entry.maintenance
            });
            if unused {
                entries.remove(self.segment.as_str());
            }
            if entries.is_empty() {
                dirty.remove(self.table.as_str());
            }
        }
        if dirty.is_empty() {
            *dirty = ChargedMap::default();
        }
    }
}

/// Reserve baseline and pending-document capacity before creating a PK intent.
///
/// Coordination must serialize this preparation and the corresponding callbacks
/// against other mutations. Preparation changes no row, owner, or generation.
pub fn preflight_segment_invalidations(
    registry: &BitmapRegistry,
    table: &str,
    segment: &str,
    docs: &[u32],
    owner: i32,
) -> Result<InvalidationPreflight> {
    let identity =
        get_bitmap(registry, table, segment).context("invalidation preflight bitmap missing")?;
    let policy = allocator(registry)?;
    let token_bytes = table
        .len()
        .checked_add(segment.len())
        .and_then(|bytes| bytes.checked_add(std::mem::size_of::<InvalidationPreflight>()))
        .context("validity preflight token allocation overflow")?;
    let token_grant = reserve(&policy, token_bytes)?;
    // Declare ownership before locks so error unwinding drops the locks first.
    let preparation = InvalidationPreflight {
        registry: Arc::clone(registry),
        table: table.to_owned(),
        segment: segment.to_owned(),
        identity: Arc::clone(&identity),
        owner,
        preserve: false,
        _token_grant: token_grant,
    };
    let bitmap = identity
        .read()
        .map_err(|e| anyhow::anyhow!("invalidation preflight bitmap poisoned: {e}"))?;
    identity.prepare_mutation(&bitmap, &policy)?;
    let mut dirty = registry
        .dirty
        .lock()
        .map_err(|e| anyhow::anyhow!("validity dirty lock poisoned: {e}"))?;
    let entry = dirty_entry(&mut dirty, table, segment, &identity, &policy)?;
    let additional = docs
        .iter()
        .filter(|doc| bitmap.contains(**doc) && !entry.pending.contains_key(*doc))
        .count();
    entry.pending.reserve_additional(additional, &policy)?;
    if entry.committed.is_none() && additional != 0 {
        entry.committed = Some(JournalBitmap::capture(
            &bitmap,
            &policy,
            std::iter::empty(),
        )?);
    }
    if !docs.is_empty() {
        let source = entry
            .committed
            .as_deref()
            .map_or(&*bitmap, |baseline| baseline);
        let bytes = JournalBitmap::generation_bound(source)?;
        let reusable = entry.generations.get(&owner).is_some_and(|generation| {
            generation.bytes >= bytes
                && !generation.busy.load(Ordering::Acquire)
                && generation.active.upgrade().is_none()
        });
        if !reusable {
            let grant = Arc::new(reserve(&policy, bytes)?);
            if !entry.generations.contains_key(&owner) {
                entry.generations.admit_insert(&policy)?;
            }
            entry.generations.insert(
                owner,
                PreparedGeneration {
                    bytes,
                    grant,
                    active: Weak::new(),
                    busy: Arc::new(AtomicBool::new(false)),
                },
            );
        }
    }
    drop(dirty);
    drop(bitmap);
    anyhow::ensure!(
        registry.generation.load(Ordering::Relaxed) <= u64::MAX - u64::try_from(docs.len())?,
        "validity generation overflow"
    );
    Ok(preparation)
}

/// Record and apply one invalidation atomically under its bitmap write lock.
/// A mutable successor inherits the exact immutable ancestor: ownership may
/// transfer even when its live bit is already false, without transferring any
/// other key in that segment. Admission failures preserve row visibility.
pub(crate) fn invalidate_for_partition(
    registry: &BitmapRegistry,
    table: &str,
    segment: &str,
    identity: &BitmapHandle,
    bitmap: &mut RoaringBitmap,
    doc: u32,
    partition: i32,
) -> Result<()> {
    let policy = allocator(registry)?;
    let mut dirty = registry
        .dirty
        .lock()
        .map_err(|e| anyhow::anyhow!("validity dirty lock poisoned: {e}"))?;
    let previous = dirty
        .get(table)
        .and_then(|entries| entries.get(segment))
        .filter(|entry| Arc::ptr_eq(&entry.identity, identity));
    let pending = previous.and_then(|entry| entry.pending.get(&doc));
    let prior_owner = pending.map(|row| row.partition);
    if pending.is_some_and(|row| row.partition == partition)
        || (pending.is_none() && !bitmap.contains(doc))
    {
        return Ok(());
    }
    identity.prepare_mutation(bitmap, &policy)?;
    let baseline = if previous.is_none_or(|entry| entry.committed.is_none()) {
        Some(JournalBitmap::capture(bitmap, &policy, std::iter::empty())?)
    } else {
        None
    };
    let entry = dirty_entry(&mut dirty, table, segment, identity, &policy)?;
    if !entry.pending.contains_key(&doc) {
        entry.pending.admit_insert(&policy)?;
    }
    let generation = next_generation(registry)?;
    if let Some(baseline) = baseline {
        entry.committed = Some(baseline);
    }
    entry.pending.insert(
        doc,
        PendingRow {
            partition,
            generation,
        },
    );
    entry.generation = generation;
    if let Some(previous_owner) = prior_owner.filter(|owner| *owner != partition)
        && !entry
            .pending
            .values()
            .any(|row| row.partition == previous_owner)
    {
        entry.generations.remove(&previous_owner);
    }
    bitmap.remove(doc);
    drop(dirty);
    Ok(())
}

/// Maintenance must retain durable old rows while their replacement is hot.
pub(crate) fn has_pending_replacement(
    registry: &BitmapRegistry,
    table: &str,
    segment: &str,
) -> Result<bool> {
    let dirty = registry
        .dirty
        .lock()
        .map_err(|e| anyhow::anyhow!("validity dirty lock poisoned: {e}"))?;
    Ok(dirty
        .get(table)
        .and_then(|entries| entries.get(segment))
        .is_some_and(|entry| !entry.pending.is_empty()))
}

/// Preserve changes made during publication and ignore superseded object IDs.
pub fn acknowledge_validity(
    registry: &BitmapRegistry,
    table: &str,
    snapshots: &[ValiditySnapshot],
) -> Result<()> {
    let mut dirty = registry
        .dirty
        .lock()
        .map_err(|e| anyhow::anyhow!("validity dirty lock poisoned: {e}"))?;
    if let Some(entries) = dirty.get_mut(table) {
        for snapshot in snapshots {
            let Some(entry) = entries.get_mut(snapshot.segment_id.as_str()) else {
                continue;
            };
            if !Arc::ptr_eq(&entry.identity, &snapshot.identity) {
                continue;
            }
            if entry.pending.is_empty() {
                if entry.generation == snapshot.dirty_generation {
                    entries.remove(snapshot.segment_id.as_str());
                }
                continue;
            }
            if snapshot.generation <= entry.committed_generation {
                continue;
            }
            entry.committed = Some(Arc::clone(&snapshot.bitmap));
            entry.committed_generation = snapshot.generation;
            for (doc, captured) in &snapshot.captured {
                if entry.pending.get(doc) == Some(captured) {
                    entry.pending.remove(doc);
                }
            }
            if entry.pending.is_empty()
                && (!entry.maintenance || entry.generation == snapshot.dirty_generation)
            {
                entries.remove(snapshot.segment_id.as_str());
            }
        }
    }
    if dirty.get(table).is_some_and(DirtyRegistryTable::is_empty) {
        dirty.remove(table);
    }
    if dirty.is_empty() {
        *dirty = ChargedMap::default();
    }
    drop(dirty);
    Ok(())
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct PendingValidity {
    owner_partition: Option<i32>,
}

/// Complete durable publication, cleaning restart markers before acknowledging.
/// The table publication gate serializes writers of these marker files.
pub fn acknowledge_durable_validity(
    registry: &BitmapRegistry,
    data_dir: &Path,
    table: &str,
    snapshots: &[ValiditySnapshot],
) -> Result<()> {
    for snapshot in snapshots {
        let directory = data_dir
            .join("tables")
            .join(table)
            .join(&snapshot.segment_id);
        let marker = directory.join("validity-pending");
        match std::fs::remove_file(&marker) {
            Ok(()) => std::fs::File::open(&directory)?.sync_all()?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(e).with_context(|| {
                    format!(
                        "failed to clear validity publication marker {}",
                        marker.display()
                    )
                });
            }
        }
    }
    acknowledge_validity(registry, table, snapshots)
}

/// Restore only unfinished publications as dirty; clean history stays clean.
pub fn register_persisted_bitmap(
    registry: &BitmapRegistry,
    table: &str,
    segment: &str,
    directory: &Path,
    bitmap: RoaringBitmap,
) -> Result<()> {
    if directory.join("validity-pending").try_exists()? {
        register_durable_bitmap(registry, table, segment, bitmap)?;
        let marker: PendingValidity =
            serde_json::from_slice(&std::fs::read(directory.join("validity-pending"))?)
                .context("invalid pending validity marker")?;
        let identity =
            get_bitmap(registry, table, segment).context("persisted bitmap was not registered")?;
        let _ = marker.owner_partition;
        mark_dirty(registry, table, segment, &identity)
    } else {
        register_durable_bitmap(registry, table, segment, bitmap)
    }
}

pub(crate) fn record_bitmap_write(registry: &BitmapRegistry) {
    registry.bitmap_writes.fetch_add(1, Ordering::Relaxed);
    metrics::counter!("flaredb_seal_bitmap_writes_total").increment(1);
}

#[cfg(test)]
pub(crate) fn work_counters(registry: &BitmapRegistry) -> (u64, u64) {
    (
        registry.bitmap_clones.load(Ordering::Relaxed),
        registry.bitmap_writes.load(Ordering::Relaxed),
    )
}

/// Create a new empty bitmap registry.
pub fn new_bitmap_registry() -> BitmapRegistry {
    Arc::new(BitmapRegistryState::default())
}

/// The existing registry identity is retained when attaching worker policy.
pub fn new_bitmap_registry_with_memory(pool: Arc<SharedCacheMemoryPool>) -> Result<BitmapRegistry> {
    let registry = new_bitmap_registry();
    configure_memory(&registry, pool)?;
    Ok(registry)
}

#[derive(Debug)]
struct WorkerBitmapAllocator {
    pool: Arc<SharedCacheMemoryPool>,
    _allocation: WorkerMemoryReservation,
}

/// Inspectable worker bridge denial. Storage allocators remain opaque; only
/// this configured bridge supplies the exact rejected additional grant size.
#[derive(Debug)]
pub struct BitmapAdmissionDenied {
    pub required: usize,
    source: datafusion::common::DataFusionError,
}
impl std::fmt::Display for BitmapAdmissionDenied {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "bitmap metadata requires {} additional bytes: {}",
            self.required, self.source
        )
    }
}
impl std::error::Error for BitmapAdmissionDenied {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

impl BitmapAllocator for WorkerBitmapAllocator {
    fn reserve(&self, bytes: usize) -> Result<Box<dyn Debug + Send + Sync>> {
        Ok(Box::new(
            self.pool
                .try_reserve(WorkerMemoryKind::ResidentMetadata, bytes)
                .map_err(|source| BitmapAdmissionDenied {
                    required: bytes,
                    source,
                })?,
        ))
    }

    fn reserve_transient(&self, bytes: usize) -> Result<Box<dyn Debug + Send + Sync>> {
        Ok(Box::new(
            self.pool
                .try_reserve(WorkerMemoryKind::QueryScratch, bytes)
                .map_err(|source| BitmapAdmissionDenied {
                    required: bytes,
                    source,
                })?,
        ))
    }

    fn reserve_seal_scratch(&self, bytes: usize) -> Result<Box<dyn Debug + Send + Sync>> {
        Ok(Box::new(
            self.pool
                .try_reserve(WorkerMemoryKind::SealScratch, bytes)
                .map_err(|source| BitmapAdmissionDenied {
                    required: bytes,
                    source,
                })?,
        ))
    }
}

impl BitmapRegistryState {
    pub fn memory_pool(&self) -> Result<Option<Arc<SharedCacheMemoryPool>>> {
        Ok(self
            .memory
            .read()
            .map_err(|e| anyhow::anyhow!("bitmap memory lock poisoned: {e}"))?
            .clone())
    }
}
/// Attach admission policy before recovery creates any registered bitmaps.
pub fn configure_memory(registry: &BitmapRegistry, pool: Arc<SharedCacheMemoryPool>) -> Result<()> {
    let allocation = pool.try_reserve(
        WorkerMemoryKind::ResidentMetadata,
        std::mem::size_of::<WorkerBitmapAllocator>() + 2 * std::mem::size_of::<usize>(),
    )?;
    let map = registry
        .read()
        .map_err(|e| anyhow::anyhow!("bitmap registry lock poisoned: {e}"))?;
    anyhow::ensure!(
        map.is_empty(),
        "bitmap memory policy must be configured before recovery"
    );
    drop(map);
    configure_bitmap_allocator(
        registry,
        Arc::new(WorkerBitmapAllocator {
            pool: Arc::clone(&pool),
            _allocation: allocation,
        }),
    )?;
    *registry
        .memory
        .write()
        .map_err(|e| anyhow::anyhow!("bitmap memory lock poisoned: {e}"))? = Some(pool);
    Ok(())
}

/// Attach admission and clone policy to an already constructed legacy bitmap.
pub fn owned_bitmap_with_memory(
    registry: &BitmapRegistry,
    bitmap: RoaringBitmap,
) -> Result<BitmapHandle> {
    let memory = registry.memory_pool()?;
    let charge = memory
        .as_ref()
        .map(|pool| -> Result<_> {
            Ok(pool.try_reserve(
                WorkerMemoryKind::ResidentMetadata,
                bitmap_clone_bytes(&bitmap)?,
            )?)
        })
        .transpose()?;
    Ok(Arc::new(OwnedBitmap {
        bitmap: RwLock::new(bitmap),
        _resident_charge: charge.map(|v| Box::new(v) as Box<dyn Debug + Send + Sync>),
        memory,
        mutation_grant: Mutex::new(None),
    }))
}

/// Move a prepaid bitmap payload into a live owner with the registry's clone
/// policy. Ownership headers are independently admitted before allocation.
pub(crate) fn owned_bitmap_with_charge(
    registry: &BitmapRegistry,
    bitmap: RoaringBitmap,
    charge: Grant,
) -> Result<BitmapHandle> {
    let policy = allocator(registry)?;
    let headers = reserve(
        &policy,
        std::mem::size_of::<OwnedBitmap>()
            + 2 * std::mem::size_of::<usize>()
            + std::mem::size_of::<(Grant, Grant)>(),
    )?;
    Ok(Arc::new(OwnedBitmap {
        bitmap: RwLock::new(bitmap),
        _resident_charge: Some(Box::new((charge, headers))),
        memory: registry.memory_pool()?,
        mutation_grant: Mutex::new(None),
    }))
}

/// Insert a bitmap for a `(table_name, segment_id)` pair.
///
/// Used when a new segment is flushed (to register the initial all-valid
/// bitmap) and when loading existing bitmaps from disk at startup.
pub fn register_bitmap(
    registry: &BitmapRegistry,
    table_name: &str,
    segment_id: &str,
    bitmap: RoaringBitmap,
) -> Result<()> {
    let mut plan = reserve_segment_install(registry, table_name, segment_id.len())?;
    let payload = reserve(&allocator(registry)?, bitmap_clone_bytes(&bitmap)?)?;
    let identity = plan.prepare_identity(bitmap, payload)?;
    install_bitmap_with_plan(&mut plan, segment_id, identity, true)
}

/// Register already durable startup validity without scheduling historical writes.
pub fn register_durable_bitmap(
    registry: &BitmapRegistry,
    table: &str,
    segment: &str,
    bitmap: RoaringBitmap,
) -> Result<()> {
    let mut plan = reserve_segment_install(registry, table, segment.len())?;
    let payload = reserve(&allocator(registry)?, bitmap_clone_bytes(&bitmap)?)?;
    let identity = plan.prepare_identity(bitmap, payload)?;
    install_bitmap_with_plan(&mut plan, segment, identity, false)
}

/// Move the staged initial bitmap/grant into its live resident owner after its
/// descriptor commits. No additional bitmap clone or allocation is performed.
pub(crate) fn register_local_snapshot(
    registry: &BitmapRegistry,
    table: &str,
    segment: &str,
    snapshot: Arc<JournalBitmap>,
) -> Result<()> {
    let mut plan = reserve_segment_install(registry, table, segment.len())?;
    let snapshot = Arc::try_unwrap(snapshot)
        .map_err(|_| anyhow::anyhow!("staged bitmap unexpectedly shared"))?;
    let (bitmap, charge) = snapshot.into_parts();
    let identity = plan.prepare_identity(bitmap, charge)?;
    install_bitmap_with_plan(&mut plan, segment, identity, false)
}

/// Install a newly staged target using the source window's retained ordinary
/// credits. Caller skips this seam when the exact target is already registered.
pub(crate) fn register_local_snapshot_with_plan(
    plan: &mut RegistryInstallPlan,
    segment: &str,
    snapshot: Arc<JournalBitmap>,
) -> Result<()> {
    let snapshot = Arc::try_unwrap(snapshot)
        .map_err(|_| anyhow::anyhow!("staged bitmap unexpectedly shared"))?;
    let (bitmap, charge) = snapshot.into_parts();
    let identity = plan.prepare_identity(bitmap, charge)?;
    install_bitmap_with_plan(plan, segment, identity, false)
}

/// Install a charged validity bitmap. Pinned providers retain its grant after
/// removal/replacement in the registry. `dirty` distinguishes new generations
/// from already durable startup hydration.
pub fn register_bitmap_with_charge(
    registry: &BitmapRegistry,
    table: &str,
    segment: &str,
    bitmap: RoaringBitmap,
    charge: Box<dyn std::fmt::Debug + Send + Sync>,
    dirty: bool,
) -> Result<()> {
    let mut plan = reserve_segment_install(registry, table, segment.len())?;
    let identity = plan.prepare_identity(bitmap, Some(charge))?;
    install_bitmap_with_plan(&mut plan, segment, identity, dirty)
}

pub fn preload_bitmap(
    registry: &BitmapRegistry,
    table: &str,
    segment: &str,
    dir: &Path,
    rows: usize,
) -> Result<bool> {
    let mut plan = reserve_segment_install(registry, table, segment.len())?;
    let Some(bitmap) = load_bitmap_with_memory(registry.memory_pool()?, dir, rows)? else {
        return Ok(false);
    };
    install_bitmap_with_plan(&mut plan, segment, bitmap, false)?;
    Ok(true)
}

/// Load with decoder admission before allocation; query handles retain policy.
pub fn load_bitmap_with_memory(
    memory: Option<Arc<SharedCacheMemoryPool>>,
    dir: &Path,
    rows: usize,
) -> Result<Option<BitmapHandle>> {
    let Some(bytes) = bitmap_decode_bound(dir, rows)? else {
        return Ok(None);
    };
    let mut charge = memory
        .as_ref()
        .map(|pool| pool.try_reserve(WorkerMemoryKind::ResidentMetadata, bytes))
        .transpose()?;
    let Some(bitmap) = ParquetSegment::load_bitmap(dir)? else {
        return Ok(None);
    };
    anyhow::ensure!(
        bitmap
            .max()
            .is_none_or(|v| usize::try_from(v).is_ok_and(|v| v < rows)),
        "validity bitmap exceeds segment row bound"
    );
    if let Some(charge) = &mut charge {
        charge.try_resize(
            bitmap_clone_bytes(&bitmap)?
                .checked_add(std::mem::size_of::<OwnedBitmap>())
                .and_then(|bytes| bytes.checked_add(2 * std::mem::size_of::<usize>()))
                .and_then(|bytes| bytes.checked_add(std::mem::size_of::<WorkerMemoryReservation>()))
                .context("decoded bitmap owner extent overflow")?,
        )?;
    }
    Ok(Some(Arc::new(OwnedBitmap {
        bitmap: RwLock::new(bitmap),
        _resident_charge: charge.map(|v| Box::new(v) as Box<dyn Debug + Send + Sync>),
        memory,
        mutation_grant: Mutex::new(None),
    })))
}

/// Worst possible portable decoder footprint under a validated row extent.
pub fn bitmap_allocation_bound(rows: usize) -> Result<usize> {
    anyhow::ensure!(
        u32::try_from(rows).is_ok(),
        "bitmap row count exceeds u32::MAX"
    );
    rows.div_ceil(65536)
        .checked_mul(
            524_288 + 8 + std::mem::size_of::<Vec<u16>>() + 2 * std::mem::size_of::<usize>(),
        )
        .and_then(|v| v.checked_add(rows.div_ceil(65536).div_ceil(8)))
        .and_then(|v| v.checked_add(8192))
        .context("bitmap decode bound overflow")
}

/// Validate header and keys before the decoder allocates from serialized input.
pub fn deserialize_bitmap_with_extent(bytes: &[u8], rows: usize) -> Result<RoaringBitmap> {
    validate_bitmap_header(&mut std::io::Cursor::new(bytes), rows)?;
    let bitmap = RoaringBitmap::deserialize_from(bytes)?;
    anyhow::ensure!(
        bitmap
            .max()
            .is_none_or(|v| usize::try_from(v).is_ok_and(|v| v < rows)),
        "validity bitmap exceeds segment row bound"
    );
    Ok(bitmap)
}

/// Inspect the portable header and descriptions using stack buffers before
/// allowing the decoder to allocate. Bounds include malformed run payloads,
/// both run conversion vectors, header buffers, and the buffered reader.
fn bitmap_decode_bound(dir: &Path, rows: usize) -> Result<Option<usize>> {
    let path = dir.join("valid_docs.bitmap");
    let mut file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    Ok(Some(validate_bitmap_header(&mut file, rows)?))
}

pub(crate) fn validate_bitmap_header(
    file: &mut (impl std::io::Read + std::io::Seek),
    rows: usize,
) -> Result<usize> {
    use std::io::SeekFrom;
    let mut word = [0; 4];
    file.read_exact(&mut word)?;
    let cookie = u32::from_le_bytes(word);
    let run = cookie & 65535 == 12347;
    let count = if cookie == 12346 {
        file.read_exact(&mut word)?;
        usize::try_from(u32::from_le_bytes(word))?
    } else {
        anyhow::ensure!(run, "invalid Roaring cookie");
        usize::try_from(cookie >> 16)? + 1
    };
    anyhow::ensure!(
        count <= rows.div_ceil(65536) && count <= 65536,
        "bitmap header exceeds catalog row bound"
    );
    if run {
        file.seek(SeekFrom::Current(i64::try_from(count.div_ceil(8))?))?;
    }
    let mut previous = None;
    for _ in 0..count {
        file.read_exact(&mut word)?;
        let key = usize::from(u16::from_le_bytes([word[0], word[1]]));
        anyhow::ensure!(
            key * 65536 < rows && previous.is_none_or(|old| old < key),
            "invalid bitmap container extent"
        );
        previous = Some(key);
    }
    let per_container = if run { 524_288 } else { 8192 };
    let bytes = count
        .checked_mul(
            per_container + 8 + std::mem::size_of::<Vec<u16>>() + 2 * std::mem::size_of::<usize>(),
        )
        .and_then(|v| v.checked_add(count.div_ceil(8)))
        .and_then(|v| v.checked_add(8192))
        .context("bitmap decode bound overflow")?;
    Ok(bytes)
}

/// Look up a bitmap by `(table_name, segment_id)`.
///
/// Returns the shared `BitmapHandle` so callers see live upsert
/// invalidations, or `None` if no bitmap is registered for the given pair.
pub fn get_bitmap(
    registry: &BitmapRegistry,
    table_name: &str,
    segment_id: &str,
) -> Option<BitmapHandle> {
    let reg = registry.read().ok()?;
    reg.get(table_name)
        .and_then(|table_bitmaps| table_bitmaps.get(segment_id))
        .map(Arc::clone)
}

/// Resolve a segment's upsert validity bitmap.
///
/// In-memory registry first (so the caller sees live upsert invalidations), else
/// the local `valid_docs.bitmap` sidecar. `None` ⇒ no bitmap ⇒ every physical
/// row is valid (append-only).
///
/// This is the single source of truth for validity resolution shared by every
/// read path that builds a [`ParquetSegment`] over committed data:
/// `OlapSchema::table` (the catalog-backed `SegmentTable`) and
/// `MutableTableProvider::refresh_immutable_from_catalog` (the streaming
/// override). Keeping them on one function prevents the two paths from drifting
/// — a divergence is exactly how FLA-127 (the streaming override served
/// physical, un-deduplicated counts) arose.
///
/// A local-load failure is surfaced (logged) and treated as "no bitmap" rather
/// than aborting the query: a missing/corrupt sidecar must not wedge a read, but
/// it must not be silent either.
#[must_use]
pub fn resolve_validity(
    registry: Option<&BitmapRegistry>,
    table_name: &str,
    segment_id: &str,
    segment_dir: &Path,
) -> Option<BitmapHandle> {
    if let Some(registry) = registry
        && let Some(lock) = get_bitmap(registry, table_name, segment_id)
    {
        return Some(lock);
    }
    match ParquetSegment::load_bitmap(segment_dir) {
        Ok(Some(bm)) => Some(Arc::new(OwnedBitmap::new(bm))),
        Ok(None) => None,
        Err(e) => {
            tracing::warn!(
                segment_id = %segment_id,
                error = %e,
                "failed to load validity bitmap; treating segment as all-valid"
            );
            None
        }
    }
}

/// Capture and durably write only dirty validity generations for a table.
/// New segments are dirty once; unchanged historical segments are never cloned
/// or written. Capture pairs bitmap bytes with a generation while holding its
/// read lock. Shared publication receives the captured bytes and acknowledges
/// only that generation, preserving subsequent invalidations.
///
/// The registry snapshot is taken while holding the catalog write lock:
/// compaction holds that lock across its directory swap and registry bitmap
/// replacement, so snapshotting under it guarantees we never write a
/// pre-compaction (old `doc_id` space) bitmap into a post-compaction segment
/// directory (FLA-89).
///
/// Returns the `(segment_id, bitmap)` pairs actually written (those still
/// referenced by the catalog). The ingestion flush path uses this to also
/// publish each as a shared, immutable validity version (Phase 5c.2) — the
/// validity bitmap is the one piece of owned-segment state that is not
/// rebuildable from the Parquet, so for stateless/multi-writer it must reach the
/// shared store. Synchronous (local write only); the async publish happens at the
/// call site from the returned pairs.
#[allow(clippy::significant_drop_tightening)]
#[cfg(test)]
pub(crate) fn flush_dirty_bitmaps(
    registry: &BitmapRegistry,
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    table_name: &str,
) -> Result<Vec<ValiditySnapshot>> {
    flush_selected_bitmaps(registry, catalog, data_dir, table_name, None, None)
}

/// Capture only this partition's replacement validity, plus committed metadata
/// generations. Requires its owning Kafka task to pause appends until commit.
#[cfg(test)]
pub(crate) fn flush_partition_bitmaps(
    registry: &BitmapRegistry,
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    table_name: &str,
    partition: i32,
) -> Result<Vec<ValiditySnapshot>> {
    flush_selected_bitmaps(
        registry,
        catalog,
        data_dir,
        table_name,
        None,
        Some(partition),
    )
}

/// Persist only the newly sealed segment after a snapshot-aware Iceberg commit.
/// Other generations may describe uncommitted hot replacements and stay dirty.
pub(crate) fn flush_selected_bitmaps(
    registry: &BitmapRegistry,
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    table_name: &str,
    selected: Option<&str>,
    owner_partition: Option<i32>,
) -> Result<Vec<ValiditySnapshot>> {
    let mut cat = catalog
        .write()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

    let bitmaps_snapshot = capture_validity(registry, table_name, selected, owner_partition)?;

    if bitmaps_snapshot.is_empty() {
        return Ok(Vec::new());
    }

    let mut flushed = Vec::with_capacity(bitmaps_snapshot.len());
    for snapshot in bitmaps_snapshot {
        let segment_id = &snapshot.segment_id;
        let bitmap = &snapshot.bitmap;
        // Only flush bitmaps for segments the catalog still references, checked
        // under the catalog write lock we hold here. `delete_dead_segment`
        // removes a segment's catalog entry and its registry bitmap atomically
        // under this same lock, but if a stale registry entry ever outlives its
        // catalog entry, the segment directory may already have been removed by
        // the orphan sweep — and writing its now-moot validity bitmap there
        // would fail the flush and HALT the table's consumer (FLA-88). A segment
        // absent from the catalog has no live data, so its bitmap is irrelevant;
        // skip it rather than letting one deleted segment wedge ingestion.
        let Some(total_rows) = cat
            .get_table(table_name)
            .and_then(|t| t.segment(segment_id))
            .map(|s| s.row_count)
        else {
            continue;
        };

        let segment_dir = data_dir.join("tables").join(table_name).join(segment_id);

        // Atomic write: serialize to .tmp, then rename.
        let bitmap_path = segment_dir.join("valid_docs.bitmap");
        let tmp_path = segment_dir.join("valid_docs.bitmap.tmp");
        {
            let _writer_scratch = reserve_seal_scratch(&allocator(registry)?, 8_192)?;
            let file = std::fs::File::create(&tmp_path).with_context(|| {
                format!("failed to create temp bitmap file: {}", tmp_path.display())
            })?;
            let mut writer = std::io::BufWriter::with_capacity(8_192, file);
            bitmap
                .serialize_into(&mut writer)
                .with_context(|| format!("failed to serialize bitmap to {}", tmp_path.display()))?;
            writer.flush()?;
            writer.get_ref().sync_all()?;
        }
        let mut marker = std::fs::File::create(segment_dir.join("validity-pending"))?;
        serde_json::to_writer(
            &mut marker,
            &PendingValidity {
                owner_partition: snapshot.owner_partition,
            },
        )?;
        marker.flush()?;
        marker.sync_all()?;
        drop(marker);
        std::fs::File::open(&segment_dir)?.sync_all()?;
        std::fs::rename(&tmp_path, &bitmap_path).with_context(|| {
            format!(
                "failed to rename {} to {}",
                tmp_path.display(),
                bitmap_path.display()
            )
        })?;

        std::fs::File::open(&segment_dir)?.sync_all()?;

        // Update the catalog's invalid_row_count for this segment.
        let valid_rows = usize::try_from(bitmap.len()).context("bitmap length exceeds usize")?;
        let invalid_count = total_rows.saturating_sub(valid_rows);
        cat.update_segment_invalid_rows(table_name, segment_id, invalid_count)?;

        record_bitmap_write(registry);
        flushed.push(snapshot);
    }

    drop(cat);

    Ok(flushed)
}

type CandidateCapture = (Vec<(String, BitmapHandle)>, crate::bitmap_journal::Grant);

fn capture_candidates(
    registry: &BitmapRegistry,
    table_name: &str,
    selected: Option<&str>,
    owner_partition: Option<i32>,
    policy: &Allocator,
) -> Result<CandidateCapture> {
    let dirty = registry
        .dirty
        .lock()
        .map_err(|e| anyhow::anyhow!("validity dirty lock poisoned: {e}"))?;
    let eligible = |id: &RegistryKey, state: &DirtyValidity| {
        selected.is_none_or(|selected| id.as_str() == selected)
            && (state.maintenance
                || state
                    .pending
                    .values()
                    .any(|row| owner_partition.is_none_or(|owner| row.partition == owner)))
    };
    let entries = dirty.get(table_name);
    let count = entries.map_or(0, |entries| {
        entries
            .iter()
            .filter(|(id, state)| eligible(id, state))
            .count()
    });
    let key_bytes = entries.map_or(0, |entries| {
        entries
            .iter()
            .filter(|(id, state)| eligible(id, state))
            .map(|(id, _)| id.as_str().len())
            .sum::<usize>()
    });
    let bytes = count
        .checked_mul(std::mem::size_of::<(String, BitmapHandle)>())
        .and_then(|n| n.checked_add(key_bytes))
        .context("validity candidate allocation overflow")?;
    let grant = reserve_seal_scratch(policy, bytes)?;
    let mut candidates = Vec::with_capacity(count);
    if let Some(entries) = entries {
        candidates.extend(
            entries
                .iter()
                .filter(|(id, state)| eligible(id, state))
                .map(|(id, state)| (id.as_str().to_owned(), Arc::clone(&state.identity))),
        );
    }
    drop(dirty);
    Ok((candidates, grant))
}

fn capture_owner_generation(
    entry: &mut DirtyValidity,
    source: &RoaringBitmap,
    captured: &[(u32, PendingRow)],
    owner_partition: Option<i32>,
    policy: &Allocator,
) -> Result<Arc<JournalBitmap>> {
    let mutation_scratch =
        reserve_seal_scratch(policy, JournalBitmap::generation_scratch_bound(source)?)?;
    let captured_bitmap = if let Some(owner) = owner_partition
        && let Some(prepared) = entry.generations.get_mut(&owner)
    {
        anyhow::ensure!(
            !prepared.busy.load(Ordering::Acquire) && prepared.active.upgrade().is_none(),
            "validity generation still pinned; reserve before the next upsert intent"
        );
        anyhow::ensure!(
            prepared.bytes >= JournalBitmap::generation_bound(source)?,
            "prepared validity generation extent changed"
        );
        let snapshot = JournalBitmap::capture_preowned(
            source,
            captured.iter().map(|(doc, _)| *doc),
            Arc::clone(&prepared.grant),
            Arc::clone(&prepared.busy),
        );
        prepared.active = Arc::downgrade(&snapshot);
        snapshot
    } else {
        anyhow::ensure!(
            policy.is_none() || captured.is_empty(),
            "reserve owner validity generation before creating an upsert intent"
        );
        JournalBitmap::capture_seal_scratch(source, policy, captured.iter().map(|(doc, _)| *doc))?
    };
    drop(mutation_scratch);
    Ok(captured_bitmap)
}

pub(crate) fn capture_validity(
    registry: &BitmapRegistry,
    table_name: &str,
    selected: Option<&str>,
    owner_partition: Option<i32>,
) -> Result<Vec<ValiditySnapshot>> {
    let policy = allocator(registry)?;
    let (candidates, _candidates_grant) =
        capture_candidates(registry, table_name, selected, owner_partition, &policy)?;
    let output_bytes = candidates
        .len()
        .checked_mul(2 * std::mem::size_of::<ValiditySnapshot>())
        .and_then(|bytes| {
            bytes.checked_add(
                std::mem::size_of::<Option<Box<dyn std::fmt::Debug + Send + Sync>>>()
                    + std::mem::size_of::<Vec<ValiditySnapshot>>()
                    + 4 * std::mem::size_of::<usize>(),
            )
        })
        .context("validity output allocation overflow")?;
    let output_grant = Arc::new(reserve_seal_scratch(&policy, output_bytes)?);
    let mut bitmaps_snapshot = Vec::with_capacity(candidates.len());
    for (segment_id, identity) in candidates {
        let Some(current) = get_bitmap(registry, table_name, &segment_id) else {
            continue;
        };
        if !Arc::ptr_eq(&current, &identity) {
            continue;
        }
        let bitmap = current
            .read()
            .map_err(|e| anyhow::anyhow!("validity bitmap lock poisoned: {e}"))?;
        let mut dirty = registry
            .dirty
            .lock()
            .map_err(|e| anyhow::anyhow!("validity dirty lock poisoned: {e}"))?;
        let Some(entry) = dirty
            .get_mut(table_name)
            .and_then(|entries| entries.get_mut(segment_id.as_str()))
        else {
            continue;
        };
        if !Arc::ptr_eq(&current, &entry.identity) {
            continue;
        }
        let count = entry
            .pending
            .values()
            .filter(|row| owner_partition.is_none_or(|owner| row.partition == owner))
            .count();
        if count == 0 && !entry.maintenance {
            continue;
        }
        let capture_bytes = count
            .checked_mul(std::mem::size_of::<(u32, PendingRow)>())
            .and_then(|n| n.checked_add(segment_id.len() + std::mem::size_of::<ValiditySnapshot>()))
            .context("validity capture allocation overflow")?;
        let capture_grant = reserve_seal_scratch(&policy, capture_bytes)?;
        let mut captured = Vec::with_capacity(count);
        captured.extend(
            entry
                .pending
                .iter()
                .filter(|(_, row)| owner_partition.is_none_or(|owner| row.partition == owner))
                .map(|(doc, row)| (*doc, *row)),
        );
        let baseline = entry.committed.clone();
        let source: &RoaringBitmap = baseline.as_deref().map_or(&bitmap, |baseline| baseline);
        let generation = next_generation(registry)?;
        let captured_bitmap =
            capture_owner_generation(entry, source, &captured, owner_partition, &policy)?;
        bitmaps_snapshot.push(ValiditySnapshot {
            segment_id,
            bitmap: captured_bitmap,
            generation,
            dirty_generation: entry.generation,
            owner_partition,
            identity: Arc::clone(&current),
            captured,
            _capture_grant: capture_grant,
            _output_grant: Arc::clone(&output_grant),
        });
        drop(dirty);
        drop(bitmap);
        registry.bitmap_clones.fetch_add(1, Ordering::Relaxed);
        metrics::counter!("flaredb_seal_bitmap_clones_total").increment(1);
    }

    Ok(bitmaps_snapshot)
}

/// Remove a single segment's bitmap from the registry.
///
/// Must be called when a segment is deleted (e.g. by compaction removing a
/// fully-dead segment) so that subsequent [`flush_dirty_bitmaps`] calls do
/// not attempt to write into the deleted segment directory.
pub fn remove_segment_bitmap(
    registry: &BitmapRegistry,
    table_name: &str,
    segment_id: &str,
) -> Result<()> {
    let mut reg = registry
        .write()
        .map_err(|e| anyhow::anyhow!("bitmap registry lock poisoned: {e}"))?;

    if let Some(table_bitmaps) = reg.get_mut(table_name) {
        table_bitmaps.remove(segment_id);
    }
    if let Some(entries) = registry
        .dirty
        .lock()
        .map_err(|e| anyhow::anyhow!("validity dirty lock poisoned: {e}"))?
        .get_mut(table_name)
    {
        entries.remove(segment_id);
    }
    drop(reg);
    Ok(())
}

/// Remove all bitmaps for a table from the registry.
pub fn remove_table_bitmaps(registry: &BitmapRegistry, table_name: &str) -> Result<()> {
    let mut reg = registry
        .write()
        .map_err(|e| anyhow::anyhow!("bitmap registry lock poisoned: {e}"))?;

    reg.remove(table_name);
    registry
        .dirty
        .lock()
        .map_err(|e| anyhow::anyhow!("validity dirty lock poisoned: {e}"))?
        .remove(table_name);
    drop(reg);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_install_keeps_header_credit_and_retries_without_readmission() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(1 << 20, 0, 0).unwrap());
        let registry = new_bitmap_registry_with_memory(Arc::clone(&pool)).unwrap();
        let mut plan = reserve_segment_install(&registry, "t", 16).unwrap();
        let identity = plan.prepare_identity(RoaringBitmap::new(), None).unwrap();
        let held = pool
            .try_reserve(WorkerMemoryKind::QueryScratch, pool.available_bytes())
            .unwrap();
        registry.generation.store(u64::MAX, Ordering::Relaxed);
        let before = pool.snapshot().total_bytes;
        assert!(install_bitmap_with_plan(&mut plan, "s", Arc::clone(&identity), true).is_err());
        assert!(get_bitmap(&registry, "t", "s").is_none());
        assert_eq!(
            registry.read().unwrap().get("t").unwrap().pending_installs,
            1
        );
        assert_eq!(pool.snapshot().total_bytes, before);
        assert!(plan.prepare_identity(RoaringBitmap::new(), None).is_err());
        drop(identity);
        let identity = plan.prepare_identity(RoaringBitmap::new(), None).unwrap();
        registry.generation.store(1, Ordering::Relaxed);
        install_bitmap_with_plan(&mut plan, "s", identity, true).unwrap();
        assert!(get_bitmap(&registry, "t", "s").is_some());
        drop((held, registry, plan));
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn unrelated_dirty_growth_cannot_consume_future_install_slots() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(4 << 20, 0, 0).unwrap());
        let registry = new_bitmap_registry_with_memory(Arc::clone(&pool)).unwrap();
        register_durable_bitmap(&registry, "t", "a", RoaringBitmap::new()).unwrap();
        register_durable_bitmap(&registry, "t", "b", RoaringBitmap::new()).unwrap();
        let mut first = reserve_segment_install(&registry, "t", 16).unwrap();
        let mut second = reserve_segment_install(&registry, "t", 16).unwrap();
        let identity1 = first.prepare_identity(RoaringBitmap::new(), None).unwrap();
        let identity2 = second.prepare_identity(RoaringBitmap::new(), None).unwrap();
        mark_dirty(
            &registry,
            "t",
            "a",
            &get_bitmap(&registry, "t", "a").unwrap(),
        )
        .unwrap();
        let held = pool
            .try_reserve(WorkerMemoryKind::QueryScratch, pool.available_bytes() - 1)
            .unwrap();
        let before = pool.snapshot().total_bytes;
        assert!(
            mark_dirty(
                &registry,
                "t",
                "b",
                &get_bitmap(&registry, "t", "b").unwrap()
            )
            .is_err()
        );
        assert_eq!(pool.snapshot().total_bytes, before);
        install_bitmap_with_plan(&mut first, "first", identity1, true).unwrap();
        install_bitmap_with_plan(&mut second, "second", identity2, true).unwrap();
        assert!(get_bitmap(&registry, "t", "first").is_some());
        assert!(get_bitmap(&registry, "t", "second").is_some());
        drop((held, registry, first, second));
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn two_future_installs_consume_prepaid_capacity_at_full_normal_budget() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(4 << 20, 0, 1 << 20).unwrap());
        let registry = new_bitmap_registry_with_memory(Arc::clone(&pool)).unwrap();
        let mut first = reserve_segment_install(&registry, "t", 32).unwrap();
        let mut second = reserve_segment_install(&registry, "t", 32).unwrap();
        let payload = reserve(
            &allocator(&registry).unwrap(),
            bitmap_clone_bytes(&(0..3).collect()).unwrap(),
        )
        .unwrap();
        let first_bitmap = first.prepare_identity((0..3).collect(), payload).unwrap();
        let payload = reserve(
            &allocator(&registry).unwrap(),
            bitmap_clone_bytes(&(0..4).collect()).unwrap(),
        )
        .unwrap();
        let second_bitmap = second.prepare_identity((0..4).collect(), payload).unwrap();
        let gate = publication_lock(&registry, "t").unwrap();
        let held = pool
            .try_reserve(WorkerMemoryKind::QueryScratch, pool.available_bytes())
            .unwrap();
        let before = pool.snapshot().total_bytes;
        assert!(reserve_segment_install(&registry, "t", 32).is_err());
        assert!(Arc::ptr_eq(
            &gate,
            &publication_lock(&registry, "t").unwrap()
        ));
        install_bitmap_with_plan(&mut first, "partition0", first_bitmap, true).unwrap();
        install_bitmap_with_plan(&mut second, "partition1", second_bitmap, true).unwrap();
        assert_eq!(
            get_bitmap(&registry, "t", "partition0")
                .unwrap()
                .read()
                .unwrap()
                .len(),
            3
        );
        assert_eq!(
            get_bitmap(&registry, "t", "partition1")
                .unwrap()
                .read()
                .unwrap()
                .len(),
            4
        );
        assert!(pool.snapshot().total_bytes <= before);
        assert_eq!(
            registry.read().unwrap().get("t").unwrap().pending_installs,
            0
        );
        drop((held, gate, registry, first, second));
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn cancelled_install_returns_credit_but_keeps_allocated_buckets_charged() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(1 << 20, 0, 0).unwrap());
        let registry = new_bitmap_registry_with_memory(Arc::clone(&pool)).unwrap();
        let token = reserve_segment_install(&registry, "t", 80).unwrap();
        let occupied = pool.snapshot().total_bytes;
        drop(token);
        assert_eq!(
            registry.read().unwrap().get("t").unwrap().pending_installs,
            0
        );
        assert!(pool.snapshot().total_bytes < occupied);
        assert!(pool.snapshot().metadata_bytes > 0);
        assert!(
            registry
                .read()
                .unwrap()
                .get("t")
                .unwrap()
                .entries
                .capacity()
                > 0
        );
        drop(registry);
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn removed_table_keeps_same_publication_mutex_and_pinned_gate_charge() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(1 << 20, 0, 0).unwrap());
        let registry = new_bitmap_registry_with_memory(Arc::clone(&pool)).unwrap();
        let gate = publication_lock(&registry, "t").unwrap();
        let writer = gate.try_lock().unwrap();
        remove_table_bitmaps(&registry, "t").unwrap();
        let recreated = publication_lock(&registry, "t").unwrap();
        assert!(Arc::ptr_eq(&gate, &recreated));
        assert!(recreated.try_lock().is_err());
        drop(writer);
        drop((registry, recreated));
        assert!(pool.snapshot().metadata_bytes > 0);
        drop(gate);
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn stale_future_token_cannot_consume_recreated_table_credit() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(1 << 20, 0, 0).unwrap());
        let registry = new_bitmap_registry_with_memory(Arc::clone(&pool)).unwrap();
        let mut stale = reserve_segment_install(&registry, "t", 16).unwrap();
        remove_table_bitmaps(&registry, "t").unwrap();
        let mut fresh = reserve_segment_install(&registry, "t", 16).unwrap();
        let identity = fresh.prepare_identity(RoaringBitmap::new(), None).unwrap();
        assert!(
            install_bitmap_with_plan(&mut stale, "stale", Arc::clone(&identity), false).is_err()
        );
        assert_eq!(
            registry.read().unwrap().get("t").unwrap().pending_installs,
            1
        );
        install_bitmap_with_plan(&mut fresh, "fresh", identity, false).unwrap();
        assert!(get_bitmap(&registry, "t", "stale").is_none());
        assert!(get_bitmap(&registry, "t", "fresh").is_some());
    }

    #[test]
    fn denied_or_oversize_install_preserves_old_visible_identity() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(1 << 20, 0, 0).unwrap());
        let registry = new_bitmap_registry_with_memory(Arc::clone(&pool)).unwrap();
        register_durable_bitmap(&registry, "t", "s", (0..3).collect()).unwrap();
        let old = get_bitmap(&registry, "t", "s").unwrap();
        let mut token = reserve_segment_install(&registry, "t", 1).unwrap();
        assert!(install_bitmap_with_plan(&mut token, "oversize", Arc::clone(&old), true).is_err());
        assert!(Arc::ptr_eq(&old, &get_bitmap(&registry, "t", "s").unwrap()));
        let held = pool
            .try_reserve(WorkerMemoryKind::QueryScratch, pool.available_bytes())
            .unwrap();
        let before = pool.snapshot().total_bytes;
        assert!(register_bitmap(&registry, "t", "s", RoaringBitmap::new()).is_err());
        assert_eq!(pool.snapshot().total_bytes, before);
        assert!(Arc::ptr_eq(&old, &get_bitmap(&registry, "t", "s").unwrap()));
        assert_eq!(old.read().unwrap().len(), 3);
        drop((held, registry, token));
        assert!(pool.snapshot().total_bytes > 0);
        drop(old);
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn maintenance_preparation_rolls_back_and_commits_exact_identity() {
        let registry = new_bitmap_registry();
        register_durable_bitmap(&registry, "t", "s", (0..10).collect()).unwrap();
        let old = get_bitmap(&registry, "t", "s").unwrap();
        let replacement = owned_bitmap_with_charge(&registry, (0..5).collect(), None).unwrap();
        drop(prepare_maintenance_publication(&registry, "t", "s", &old, &replacement).unwrap());
        {
            let dirty = registry.dirty.lock().unwrap();
            let entry = &dirty.get("t").unwrap()["s"];
            assert!(Arc::ptr_eq(&entry.identity, &old));
            assert!(!entry.maintenance);
        }
        prepare_maintenance_publication(&registry, "t", "s", &old, &replacement)
            .unwrap()
            .commit();
        let dirty = registry.dirty.lock().unwrap();
        let entry = &dirty.get("t").unwrap()["s"];
        assert!(Arc::ptr_eq(&entry.identity, &replacement));
        assert!(entry.maintenance);
        assert_eq!(entry.identity.read().unwrap().len(), 5);
    }

    #[test]
    fn charged_replacement_denies_query_clone_and_maintenance_before_publication() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(2 << 20, 0, 512 << 10).unwrap());
        let registry = new_bitmap_registry();
        configure_memory(&registry, Arc::clone(&pool)).unwrap();
        register_durable_bitmap(&registry, "t", "s", (0..10).collect()).unwrap();
        let old = get_bitmap(&registry, "t", "s").unwrap();
        let target = JournalBitmap::all_valid(5, &allocator(&registry).unwrap()).unwrap();
        let (bitmap, grant) = Arc::try_unwrap(target).unwrap().into_parts();
        let replacement = owned_bitmap_with_charge(&registry, bitmap, grant).unwrap();
        let occupied = pool
            .try_reserve(WorkerMemoryKind::QueryScratch, pool.available_bytes())
            .unwrap();
        let before = pool.snapshot().total_bytes;
        assert!(replacement.snapshot().is_err());
        assert!(prepare_maintenance_publication(&registry, "t", "s", &old, &replacement).is_err());
        assert!(Arc::ptr_eq(&old, &get_bitmap(&registry, "t", "s").unwrap()));
        assert_eq!(pool.snapshot().total_bytes, before);
        drop(occupied);
        let snapshot = replacement.snapshot().unwrap();
        assert_eq!(snapshot.len(), 5);
    }

    #[test]
    fn admitted_index_mask_retains_query_charge_until_owner_drop() {
        let pool = Arc::new(SharedCacheMemoryPool::new(1 << 20));
        let grant = crate::index_filter::reserve_filter_workspace(Some(&pool), 20, 1, 0).unwrap();
        let mut bitmap = RoaringBitmap::new();
        bitmap.insert(3);
        let snapshot =
            BitmapSnapshot::from_admitted(bitmap, Some(Arc::clone(&pool)), grant).unwrap();
        assert!(pool.snapshot().query_bytes > 0);
        assert!(snapshot.contains(3));
        drop(snapshot);
        assert_eq!(pool.snapshot().query_bytes, 0);
    }

    #[test]
    fn resident_grant_survives_registry_removal_until_last_handle() {
        let pool = Arc::new(SharedCacheMemoryPool::new(65536));
        let registry = new_bitmap_registry_with_memory(Arc::clone(&pool)).unwrap();
        register_durable_bitmap(&registry, "t", "s", (0..100u32).collect()).unwrap();
        let handle = get_bitmap(&registry, "t", "s").unwrap();
        let remaining = pool.available_bytes();
        assert!(remaining < 65536);
        let before = pool.snapshot().metadata_bytes;
        remove_segment_bitmap(&registry, "t", "s").unwrap();
        // The removed key's String has a different lifetime from the pinned
        // bitmap and retained bucket tables; return only that exact key charge.
        assert_eq!(pool.available_bytes(), remaining + "s".len());
        assert_eq!(pool.snapshot().metadata_bytes, before - "s".len());
        assert_eq!(handle.read().unwrap().len(), 100);
        let pinned = pool.snapshot().metadata_bytes;
        drop(handle);
        assert!(pool.snapshot().metadata_bytes < pinned);
        assert!(
            pool.snapshot().metadata_bytes > 0,
            "registry buckets/gate stay resident"
        );
        drop(registry);
        assert_eq!(pool.available_bytes(), 65536);
    }

    #[test]
    fn snapshot_admission_fails_before_clone_and_releases_on_drop() {
        let pool = Arc::new(SharedCacheMemoryPool::new(65536));
        let registry = new_bitmap_registry_with_memory(Arc::clone(&pool)).unwrap();
        register_durable_bitmap(&registry, "t", "s", (0..100u32).collect()).unwrap();
        let handle = get_bitmap(&registry, "t", "s").unwrap();
        let blocker = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, pool.available_bytes())
            .unwrap();
        assert!(handle.snapshot().is_err());
        assert_eq!(pool.available_bytes(), 0);
        assert_eq!(handle.read().unwrap().len(), 100);
        drop(blocker);
        let before = pool.available_bytes();
        let snapshot = handle.snapshot().unwrap();
        assert!(pool.available_bytes() < before);
        handle.write().unwrap().remove(0);
        assert!(snapshot.contains(0));
        drop(snapshot);
        assert_eq!(pool.available_bytes(), before);
    }

    #[test]
    fn seal_snapshot_uses_reserved_lane_and_keeps_grant() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(65536, 0, 32768).unwrap());
        let registry = new_bitmap_registry_with_memory(Arc::clone(&pool)).unwrap();
        register_durable_bitmap(&registry, "t", "s", (0..100u32).collect()).unwrap();
        let handle = get_bitmap(&registry, "t", "s").unwrap();
        let blocker = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, pool.available_bytes())
            .unwrap();
        assert!(handle.snapshot().is_err());
        let snapshot = handle.snapshot_as(WorkerMemoryKind::SealScratch).unwrap();
        assert_eq!(snapshot.len(), 100);
        drop(blocker);
        drop(snapshot);
        drop(handle);
        remove_segment_bitmap(&registry, "t", "s").unwrap();
        drop(registry);
        assert_eq!(pool.available_bytes(), pool.normal_limit_bytes());
    }

    #[test]
    fn corrupt_header_rejected_before_decoder_allocates() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&12346u32.to_le_bytes());
        bytes.extend_from_slice(&65536u32.to_le_bytes());
        let error = deserialize_bitmap_with_extent(&bytes, 10).unwrap_err();
        assert!(error.to_string().contains("catalog row bound"));
        let bitmap: RoaringBitmap = (0..10).collect();
        let mut valid = Vec::new();
        bitmap.serialize_into(&mut valid).unwrap();
        assert_eq!(deserialize_bitmap_with_extent(&valid, 10).unwrap(), bitmap);
    }

    #[test]
    fn prepaid_bitmap_opaque_grant_is_shared_with_retry_owner() {
        let pool = Arc::new(SharedCacheMemoryPool::new(65536));
        let registry = new_bitmap_registry_with_memory(Arc::clone(&pool)).unwrap();
        let charge = Arc::new(
            pool.try_reserve(WorkerMemoryKind::ResidentMetadata, 8192)
                .unwrap(),
        );
        register_bitmap_with_charge(
            &registry,
            "t",
            "s",
            (0..100u32).collect(),
            Box::new(Arc::clone(&charge)),
            false,
        )
        .unwrap();
        remove_segment_bitmap(&registry, "t", "s").unwrap();
        drop(registry);
        assert_eq!(pool.available_bytes(), 65536 - 8192);
        drop(charge);
        assert_eq!(pool.available_bytes(), 65536);
    }

    #[test]
    fn configured_bridge_separates_ordinary_working_from_seal_scratch() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(1 << 20, 0, 1 << 19).unwrap());
        let registry = new_bitmap_registry_with_memory(Arc::clone(&pool)).unwrap();
        let policy = allocator(&registry).unwrap();
        let blocker = pool
            .try_reserve(WorkerMemoryKind::ResidentMetadata, pool.available_bytes())
            .unwrap();
        assert!(crate::bitmap_journal::reserve_transient(&policy, 16).is_err());
        let scratch = reserve_seal_scratch(&policy, 16).unwrap();
        assert_eq!(pool.snapshot().seal_scratch_bytes, 16);
        drop(scratch);
        assert_eq!(pool.snapshot().seal_scratch_bytes, 0);
        drop(blocker);
        drop(policy);
        drop(registry);
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn full_normal_capture_keeps_live_baseline_future_and_query_grants_distinct() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(2 << 20, 0, 1 << 20).unwrap());
        let registry = new_bitmap_registry_with_memory(Arc::clone(&pool)).unwrap();
        register_durable_bitmap(&registry, "events", "s", (0..10).collect()).unwrap();
        let reader = get_bitmap(&registry, "events", "s").unwrap();
        let preparation =
            preflight_segment_invalidations(&registry, "events", "s", &[3], 0).unwrap();
        assert!(pool.snapshot().metadata_bytes > 2 * 262_144);
        {
            let mut live = reader.write().unwrap();
            invalidate_for_partition(&registry, "events", "s", &reader, &mut live, 3, 0).unwrap();
        }
        drop(preparation);
        let blocker = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, pool.available_bytes())
            .unwrap();
        assert!(reader.snapshot().is_err());
        let captured = capture_validity(&registry, "events", None, Some(0)).unwrap();
        assert_eq!(captured.len(), 1);
        assert!(!captured[0].bitmap.contains(3));
        assert!(pool.snapshot().seal_scratch_bytes > 0);
        drop(captured);
        assert_eq!(pool.snapshot().seal_scratch_bytes, 0);
        drop(blocker);
        let before_query = pool.snapshot().total_bytes;
        let query = reader.snapshot().unwrap();
        assert!(pool.snapshot().total_bytes > before_query);
        remove_segment_bitmap(&registry, "events", "s").unwrap();
        drop(registry);
        assert!(pool.snapshot().metadata_bytes > 0);
        assert!(!query.contains(3));
        drop(reader);
        assert!(pool.snapshot().metadata_bytes > 0);
        drop(query);
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn live_mutation_denial_preserves_visibility_before_journal_or_clone() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(1 << 17, 0, 0).unwrap());
        let registry = new_bitmap_registry_with_memory(Arc::clone(&pool)).unwrap();
        register_durable_bitmap(&registry, "events", "s", (0..10).collect()).unwrap();
        let resident = pool.snapshot().total_bytes;
        // Durable registration leaves the empty dirty map's allocated buckets
        // owned and charged. Failed preflight drops that map, not the live owner.
        let released_empty_buckets = {
            let dirty = registry.dirty.lock().unwrap();
            assert!(dirty.is_empty());
            assert!(dirty.capacity() > 0);
            dirty.capacity().next_power_of_two()
                * (std::mem::size_of::<(ChargedKey, DirtyRegistryTable)>() + 1)
                + 16
        };
        let reader = get_bitmap(&registry, "events", "s").unwrap();
        assert!(preflight_segment_invalidations(&registry, "events", "s", &[3], 0).is_err());
        assert!(reader.read().unwrap().contains(3));
        assert!(Arc::ptr_eq(
            &reader,
            &get_bitmap(&registry, "events", "s").unwrap(),
        ));
        let after_denial = pool.snapshot().total_bytes;
        assert_eq!(after_denial, resident - released_empty_buckets);
        assert!(reader.mutation_grant.lock().unwrap().is_none());
        assert!(registry.dirty.lock().unwrap().is_empty());
        // With no old empty map left to reclaim, repeated denial is charge-neutral.
        assert!(preflight_segment_invalidations(&registry, "events", "s", &[3], 0).is_err());
        assert_eq!(pool.snapshot().total_bytes, after_denial);
        remove_segment_bitmap(&registry, "events", "s").unwrap();
        drop(registry);
        assert!(pool.snapshot().total_bytes > 0);
        drop(reader);
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[test]
    fn maintenance_capture_uses_seal_lane_with_normal_capacity_full() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(1 << 20, 0, 1 << 19).unwrap());
        let registry = new_bitmap_registry_with_memory(Arc::clone(&pool)).unwrap();
        register_bitmap(&registry, "events", "s", (0..10).collect()).unwrap();
        let blocker = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, pool.available_bytes())
            .unwrap();
        let captured = capture_validity(&registry, "events", None, None).unwrap();
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0].bitmap.len(), 10);
        assert!(pool.snapshot().seal_scratch_bytes > 0);
        acknowledge_validity(&registry, "events", &captured).unwrap();
        drop(captured);
        assert_eq!(pool.snapshot().seal_scratch_bytes, 0);
        drop(blocker);
        remove_segment_bitmap(&registry, "events", "s").unwrap();
        drop(registry);
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    fn pending_row(registry: &BitmapRegistry, doc: u32, owner: i32) {
        let identity = get_bitmap(registry, "events", "segment-0").unwrap();
        let mut live = identity.write().unwrap();
        invalidate_for_partition(
            registry,
            "events",
            "segment-0",
            &identity,
            &mut live,
            doc,
            owner,
        )
        .unwrap();
    }

    #[test]
    fn owner_transfer_preserves_other_keys_and_committed_baseline() {
        let (temporary, catalog, registry) = validity_fixture(1);
        let directory = temporary.path().join("tables/events/segment-0");
        std::fs::create_dir_all(&directory).unwrap();
        pending_row(&registry, 0, 1);
        pending_row(&registry, 1, 1);
        pending_row(&registry, 0, 2); // mutable A -> B inherits already-false cold doc
        let first = capture_validity(&registry, "events", None, Some(2)).unwrap();
        assert!(!first[0].bitmap.contains(0));
        assert!(
            first[0].bitmap.contains(1),
            "other owner's uncovered replacement stays visible"
        );
        acknowledge_validity(&registry, "events", &first).unwrap();
        let other =
            flush_partition_bitmaps(&registry, &catalog, temporary.path(), "events", 1).unwrap();
        assert!(!other[0].bitmap.contains(0));
        assert!(!other[0].bitmap.contains(1));
        acknowledge_durable_validity(&registry, temporary.path(), "events", &other).unwrap();
        let restarted = new_bitmap_registry();
        register_persisted_bitmap(
            &restarted,
            "events",
            "segment-0",
            &directory,
            ParquetSegment::load_bitmap(&directory).unwrap().unwrap(),
        )
        .unwrap();
        let recovered = get_bitmap(&restarted, "events", "segment-0").unwrap();
        assert!(!recovered.read().unwrap().contains(0));
        assert!(!recovered.read().unwrap().contains(1));
        assert!(
            capture_validity(&restarted, "events", None, Some(1))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn transfer_back_and_stale_ack_preserve_new_pending_generation() {
        let (_, _, registry) = validity_fixture(1);
        pending_row(&registry, 0, 1);
        pending_row(&registry, 1, 1);
        let first = capture_validity(&registry, "events", None, Some(1)).unwrap();
        pending_row(&registry, 0, 2);
        pending_row(&registry, 0, 1);
        acknowledge_validity(&registry, "events", &first).unwrap();
        let pending = registry.dirty.lock().unwrap();
        assert_eq!(pending["events"]["segment-0"].pending.len(), 1);
        assert_eq!(pending["events"]["segment-0"].pending[&0].partition, 1);
        drop(pending);
        let next = capture_validity(&registry, "events", None, Some(1)).unwrap();
        assert!(!next[0].bitmap.contains(0) && !next[0].bitmap.contains(1));
        acknowledge_validity(&registry, "events", &first).unwrap();
        assert_eq!(
            registry.dirty.lock().unwrap()["events"]["segment-0"]
                .pending
                .len(),
            1
        );
        acknowledge_validity(&registry, "events", &next).unwrap();
        assert!(
            capture_validity(&registry, "events", None, None)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn funded_owner_generations_progress_after_resident_admission_closes() {
        use std::sync::atomic::AtomicUsize;
        #[derive(Debug)]
        struct Charge {
            bytes: usize,
            used: Arc<AtomicUsize>,
        }
        impl Drop for Charge {
            fn drop(&mut self) {
                self.used.fetch_sub(self.bytes, Ordering::Relaxed);
            }
        }
        #[derive(Debug, Default)]
        struct Policy {
            closed: std::sync::atomic::AtomicBool,
            resident: Arc<AtomicUsize>,
            transient: Arc<AtomicUsize>,
        }
        impl Policy {
            fn charge(
                used: &Arc<AtomicUsize>,
                bytes: usize,
            ) -> Box<dyn std::fmt::Debug + Send + Sync> {
                used.fetch_add(bytes, Ordering::Relaxed);
                Box::new(Charge {
                    bytes,
                    used: Arc::clone(used),
                })
            }
        }
        impl BitmapAllocator for Policy {
            fn reserve(&self, bytes: usize) -> Result<Box<dyn std::fmt::Debug + Send + Sync>> {
                anyhow::ensure!(
                    !self.closed.load(Ordering::Relaxed),
                    "resident admission closed"
                );
                Ok(Self::charge(&self.resident, bytes))
            }
            fn reserve_seal_scratch(
                &self,
                bytes: usize,
            ) -> Result<Box<dyn std::fmt::Debug + Send + Sync>> {
                Ok(Self::charge(&self.transient, bytes))
            }
        }
        let registry = new_bitmap_registry();
        let policy = Arc::new(Policy::default());
        configure_bitmap_allocator(&registry, policy.clone()).unwrap();
        register_durable_bitmap(&registry, "events", "segment-0", (0..10).collect()).unwrap();
        let first =
            preflight_segment_invalidations(&registry, "events", "segment-0", &[0], 1).unwrap();
        let second =
            preflight_segment_invalidations(&registry, "events", "segment-0", &[1], 2).unwrap();
        pending_row(&registry, 0, 1);
        pending_row(&registry, 1, 2);
        drop(first);
        drop(second);
        policy.closed.store(true, Ordering::Relaxed);
        let first = capture_validity(&registry, "events", None, Some(1)).unwrap();
        let pinned = Arc::clone(&first[0].bitmap);
        assert!(!pinned.contains(0) && pinned.contains(1));
        acknowledge_validity(&registry, "events", &first).unwrap();
        let second = capture_validity(&registry, "events", None, Some(2)).unwrap();
        assert!(!second[0].bitmap.contains(0) && !second[0].bitmap.contains(1));
        acknowledge_validity(&registry, "events", &second).unwrap();
        drop(first);
        drop(second);
        assert_eq!(policy.transient.load(Ordering::Relaxed), 0);
        let with_pinned = policy.resident.load(Ordering::Relaxed);
        assert!(with_pinned > 0);
        drop(pinned);
        let registry_owned = policy.resident.load(Ordering::Relaxed);
        assert!(registry_owned < with_pinned);
        // The registered live bitmap, mutation allowance, key/bucket storage,
        // and stable publication gate remain owned independently of the snapshot.
        assert!(registry_owned > 0);
        drop(registry);
        assert_eq!(policy.resident.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn owned_preflight_outlives_blocking_validation_inputs() {
        let (_, _, registry) = validity_fixture(1);
        let worker_registry = Arc::clone(&registry);
        let preparation = std::thread::spawn(move || {
            let table = String::from("events");
            let segment = String::from("segment-0");
            preflight_segment_invalidations(&worker_registry, &table, &segment, &[0], 7).unwrap()
        })
        .join()
        .unwrap();
        assert_eq!(preparation.table_name(), "events");
        assert_eq!(preparation.segment_id(), "segment-0");
        assert_eq!(preparation.owner_partition(), 7);
        assert!(!registry.dirty.lock().unwrap().is_empty());
        drop(preparation);
        assert!(registry.dirty.lock().unwrap().is_empty());
    }

    #[test]
    fn generation_reuse_waits_for_storage_destructor_completion() {
        let (_, _, registry) = validity_fixture(1);
        let preparation =
            preflight_segment_invalidations(&registry, "events", "segment-0", &[0], 1).unwrap();
        pending_row(&registry, 0, 1);
        drop(preparation);
        let busy = {
            let mut dirty = registry.dirty.lock().unwrap();
            let generation = dirty
                .get_mut("events")
                .unwrap()
                .get_mut("segment-0")
                .unwrap()
                .generations
                .get_mut(&1)
                .unwrap();
            // Model the interval after the final Arc strong count becomes zero,
            // while the old bitmap's destructor still owns its allocation.
            assert!(generation.active.upgrade().is_none());
            generation.busy.store(true, Ordering::Release);
            Arc::clone(&generation.busy)
        };
        let error = capture_validity(&registry, "events", None, Some(1)).unwrap_err();
        assert!(error.to_string().contains("still pinned"));
        busy.store(false, Ordering::Release);
        assert_eq!(
            capture_validity(&registry, "events", None, Some(1))
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn unused_preflight_releases_clean_history_preparation() {
        let (_, _, registry) = validity_fixture(1);
        let preparation =
            preflight_segment_invalidations(&registry, "events", "segment-0", &[0, 1], 1).unwrap();
        assert!(
            registry.dirty.lock().unwrap()["events"]["segment-0"]
                .committed
                .is_some()
        );
        drop(preparation);
        assert!(registry.dirty.lock().unwrap().is_empty());
        let mut unresolved =
            preflight_segment_invalidations(&registry, "events", "segment-0", &[0], 1).unwrap();
        unresolved.preserve_for_retry();
        drop(unresolved);
        assert!(
            registry.dirty.lock().unwrap()["events"]["segment-0"]
                .committed
                .is_some()
        );
        let retry =
            preflight_segment_invalidations(&registry, "events", "segment-0", &[0], 1).unwrap();
        pending_row(&registry, 0, 1);
        drop(retry);
        assert_eq!(
            registry.dirty.lock().unwrap()["events"]["segment-0"]
                .pending
                .len(),
            1
        );
    }

    #[test]
    fn preflight_capacity_allows_callbacks_after_admission_closes() {
        #[derive(Debug, Default)]
        struct Switch(std::sync::atomic::AtomicBool);
        impl BitmapAllocator for Switch {
            fn reserve(&self, _: usize) -> Result<Box<dyn std::fmt::Debug + Send + Sync>> {
                anyhow::ensure!(!self.0.load(Ordering::Relaxed), "admission closed");
                Ok(Box::new(()))
            }
        }
        let registry = new_bitmap_registry();
        let policy = Arc::new(Switch::default());
        configure_bitmap_allocator(&registry, policy.clone()).unwrap();
        register_durable_bitmap(&registry, "events", "segment-0", (0..10).collect()).unwrap();
        // Registration assigns a table epoch; preparation must not advance it.
        let generation = registry.generation.load(Ordering::Relaxed);
        let _preflight =
            preflight_segment_invalidations(&registry, "events", "segment-0", &[0, 1, 2, 3], 1)
                .unwrap();
        assert_eq!(registry.generation.load(Ordering::Relaxed), generation);
        assert!(
            registry.dirty.lock().unwrap()["events"]["segment-0"]
                .pending
                .is_empty()
        );
        assert_eq!(
            get_bitmap(&registry, "events", "segment-0")
                .unwrap()
                .read()
                .unwrap()
                .len(),
            10
        );
        policy.0.store(true, Ordering::Relaxed);
        for doc in 0..4 {
            pending_row(&registry, doc, 1);
        }
        pending_row(&registry, 0, 2);
        assert_eq!(
            registry.dirty.lock().unwrap()["events"]["segment-0"]
                .pending
                .len(),
            4
        );
    }

    #[test]
    fn denied_journal_admission_and_generation_overflow_leave_live_rows() {
        #[derive(Debug, Default)]
        struct Denied(AtomicBool);
        impl BitmapAllocator for Denied {
            fn reserve(&self, _: usize) -> Result<Box<dyn std::fmt::Debug + Send + Sync>> {
                anyhow::ensure!(!self.0.load(Ordering::Relaxed), "fixture capacity denied");
                Ok(Box::new(()))
            }
        }
        let registry = new_bitmap_registry();
        let policy = Arc::new(Denied::default());
        configure_bitmap_allocator(&registry, policy.clone()).unwrap();
        register_durable_bitmap(&registry, "events", "segment-0", (0..10).collect()).unwrap();
        let generation = registry.generation.load(Ordering::Relaxed);
        // Fund initial registry ownership, then deny the actual journal callback.
        policy.0.store(true, Ordering::Relaxed);
        let identity = get_bitmap(&registry, "events", "segment-0").unwrap();
        let mut live = identity.write().unwrap();
        let error =
            invalidate_for_partition(&registry, "events", "segment-0", &identity, &mut live, 0, 1)
                .unwrap_err();
        assert!(error.to_string().contains("fixture capacity denied"));
        assert!(live.contains(0));
        assert_eq!(registry.generation.load(Ordering::Relaxed), generation);
        drop(live);
        let (_, _, registry) = validity_fixture(1);
        registry.generation.store(u64::MAX, Ordering::Relaxed);
        let identity = get_bitmap(&registry, "events", "segment-0").unwrap();
        let mut live = identity.write().unwrap();
        assert!(
            invalidate_for_partition(&registry, "events", "segment-0", &identity, &mut live, 0, 1)
                .is_err()
        );
        assert!(live.contains(0));
    }

    #[test]
    fn register_and_get_bitmap() {
        let registry = new_bitmap_registry();
        let mut bm = RoaringBitmap::new();
        bm.insert_range(0..100);

        register_bitmap(&registry, "orders", "seg_001", bm).unwrap();

        let retrieved = get_bitmap(&registry, "orders", "seg_001");
        assert!(retrieved.is_some(), "bitmap should be found after register");

        let bitmap_lock = retrieved.unwrap();
        let bitmap = bitmap_lock.read().unwrap();
        assert_eq!(bitmap.len(), 100, "bitmap should contain 100 entries");
    }

    #[test]
    fn get_missing_bitmap_returns_none() {
        let registry = new_bitmap_registry();
        assert!(
            get_bitmap(&registry, "orders", "seg_001").is_none(),
            "missing bitmap should return None"
        );
    }

    #[test]
    fn remove_table_bitmaps_clears_all() {
        let registry = new_bitmap_registry();

        let bm = RoaringBitmap::new();
        register_bitmap(&registry, "orders", "seg_001", bm.clone()).unwrap();
        register_bitmap(&registry, "orders", "seg_002", bm).unwrap();

        remove_table_bitmaps(&registry, "orders").unwrap();

        assert!(
            get_bitmap(&registry, "orders", "seg_001").is_none(),
            "bitmap should be gone after removal"
        );
        assert!(
            get_bitmap(&registry, "orders", "seg_002").is_none(),
            "bitmap should be gone after removal"
        );
    }

    #[test]
    fn invalidate_via_registry() {
        let registry = new_bitmap_registry();
        let mut bm = RoaringBitmap::new();
        bm.insert_range(0..10);
        register_bitmap(&registry, "events", "seg_a", bm).unwrap();

        // Simulate invalidation: remove doc_id 5.
        let bitmap_lock = get_bitmap(&registry, "events", "seg_a").unwrap();
        bitmap_lock.write().unwrap().remove(5);

        // Verify.
        let bitmap = bitmap_lock.read().unwrap();
        assert!(!bitmap.contains(5), "doc_id 5 should be invalidated");
        assert!(bitmap.contains(4), "doc_id 4 should remain valid");
        assert_eq!(bitmap.len(), 9, "9 valid docs should remain");
    }
    fn validity_fixture(
        history: usize,
    ) -> (tempfile::TempDir, Arc<RwLock<Catalog>>, BitmapRegistry) {
        let temporary = tempfile::tempdir().unwrap();
        let mut catalog = Catalog::load(temporary.path()).unwrap();
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::empty());
        catalog.create_table("events", schema).unwrap();
        let registry = new_bitmap_registry();
        for index in 0..history {
            let id = format!("segment-{index}");
            catalog
                .add_segment(
                    "events",
                    crate::catalog::SegmentMetadata {
                        id: id.clone(),
                        row_count: 10,
                        size_bytes: 100,
                        created_at: chrono::Utc::now(),
                        index_config_hash: None,
                        index_size_bytes: None,
                        indexed_at: None,
                        invalid_row_count: None,
                        inverted_index_hash: None,
                        bloom_filter_hash: None,
                        range_index_hash: None,
                        parquet_location: Some(format!("s3://test/{id}")),
                    },
                )
                .unwrap();
            register_durable_bitmap(&registry, "events", &id, (0..10).collect()).unwrap();
        }
        catalog.save().unwrap();
        (temporary, Arc::new(RwLock::new(catalog)), registry)
    }

    fn invalidate(registry: &BitmapRegistry, id: &str, row: u32) {
        let identity = get_bitmap(registry, "events", id).unwrap();
        let mut bitmap = identity.write().unwrap();
        assert!(bitmap.remove(row));
        mark_dirty(registry, "events", id, &identity).unwrap();
    }

    #[test]
    fn thousand_clean_segments_flush_only_changed_old_and_new() {
        let (temporary, catalog, registry) = validity_fixture(1001);
        invalidate(&registry, "segment-0", 5);
        register_bitmap(&registry, "events", "segment-1000", (0..10).collect()).unwrap();
        for id in ["segment-0", "segment-1000"] {
            std::fs::create_dir_all(temporary.path().join("tables/events").join(id)).unwrap();
        }
        let captured =
            flush_dirty_bitmaps(&registry, &catalog, temporary.path(), "events").unwrap();
        let mut ids: Vec<_> = captured
            .iter()
            .map(|entry| entry.segment_id.as_str())
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, ["segment-0", "segment-1000"]);
        assert_eq!(registry.bitmap_clones.load(Ordering::Relaxed), 2);
        assert_eq!(registry.bitmap_writes.load(Ordering::Relaxed), 2);
        acknowledge_durable_validity(&registry, temporary.path(), "events", &captured).unwrap();
        assert!(
            flush_dirty_bitmaps(&registry, &catalog, temporary.path(), "events")
                .unwrap()
                .is_empty()
        );
        assert_eq!(registry.bitmap_clones.load(Ordering::Relaxed), 2);
        assert_eq!(registry.bitmap_writes.load(Ordering::Relaxed), 2);
        assert!(
            !temporary
                .path()
                .join("tables/events/segment-1/valid_docs.bitmap")
                .exists()
        );
    }

    #[test]
    fn concurrent_invalidation_survives_old_generation_acknowledgement() {
        let (temporary, catalog, registry) = validity_fixture(1);
        std::fs::create_dir_all(temporary.path().join("tables/events/segment-0")).unwrap();
        invalidate(&registry, "segment-0", 5);
        let first = flush_dirty_bitmaps(&registry, &catalog, temporary.path(), "events").unwrap();
        let concurrent = Arc::clone(&registry);
        std::thread::spawn(move || invalidate(&concurrent, "segment-0", 6))
            .join()
            .unwrap();
        acknowledge_durable_validity(&registry, temporary.path(), "events", &first).unwrap();
        let second = flush_dirty_bitmaps(&registry, &catalog, temporary.path(), "events").unwrap();
        assert_eq!(second.len(), 1);
        assert!(!second[0].bitmap.contains(5));
        assert!(!second[0].bitmap.contains(6));
        assert!(second[0].generation > first[0].generation);
        acknowledge_validity(&registry, "events", &first).unwrap();
        assert_eq!(registry.dirty.lock().unwrap()["events"].len(), 1);
        acknowledge_durable_validity(&registry, temporary.path(), "events", &second).unwrap();
        assert!(
            registry
                .dirty
                .lock()
                .unwrap()
                .get("events")
                .is_none_or(|entries| entries.is_empty())
        );
    }

    #[test]
    fn failed_publication_restart_retries_only_pending_segment() {
        let (temporary, catalog, registry) = validity_fixture(2);
        let directory = temporary.path().join("tables/events/segment-0");
        std::fs::create_dir_all(&directory).unwrap();
        invalidate(&registry, "segment-0", 5);
        let first = flush_dirty_bitmaps(&registry, &catalog, temporary.path(), "events").unwrap();
        assert!(directory.join("validity-pending").exists());
        // Simulate crash before remote publication/acknowledgement.
        let restarted = new_bitmap_registry();
        register_persisted_bitmap(
            &restarted,
            "events",
            "segment-0",
            &directory,
            ParquetSegment::load_bitmap(&directory).unwrap().unwrap(),
        )
        .unwrap();
        register_durable_bitmap(&restarted, "events", "segment-1", (0..10).collect()).unwrap();
        let replay = flush_dirty_bitmaps(&restarted, &catalog, temporary.path(), "events").unwrap();
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].bitmap, first[0].bitmap);
        acknowledge_durable_validity(&restarted, temporary.path(), "events", &replay).unwrap();
        assert!(!directory.join("validity-pending").exists());
        assert!(
            flush_dirty_bitmaps(&restarted, &catalog, temporary.path(), "events")
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn local_write_failure_retains_dirty_generation_for_retry() {
        let (temporary, catalog, registry) = validity_fixture(1);
        invalidate(&registry, "segment-0", 5);
        assert!(flush_dirty_bitmaps(&registry, &catalog, temporary.path(), "events").is_err());
        assert_eq!(registry.dirty.lock().unwrap()["events"].len(), 1);
        assert_eq!(registry.bitmap_writes.load(Ordering::Relaxed), 0);
        std::fs::create_dir_all(temporary.path().join("tables/events/segment-0")).unwrap();
        let retry = flush_dirty_bitmaps(&registry, &catalog, temporary.path(), "events").unwrap();
        assert_eq!(retry.len(), 1);
        assert!(!retry[0].bitmap.contains(5));
    }
    #[test]
    fn pinned_reader_retains_resident_charge_after_registry_removal() {
        #[derive(Debug)]
        struct Grant(Arc<std::sync::atomic::AtomicUsize>);
        impl Drop for Grant {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let releases = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let registry = new_bitmap_registry();
        register_bitmap_with_charge(
            &registry,
            "events",
            "charged",
            (0..10).collect(),
            Box::new(Grant(Arc::clone(&releases))),
            false,
        )
        .unwrap();
        let reader = get_bitmap(&registry, "events", "charged").unwrap();
        remove_segment_bitmap(&registry, "events", "charged").unwrap();
        assert_eq!(releases.load(Ordering::SeqCst), 0);
        assert_eq!(reader.read().unwrap().len(), 10);
        drop(reader);
        assert_eq!(releases.load(Ordering::SeqCst), 1);
    }
}
