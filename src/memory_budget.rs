//! Fixed, immediate memory-credit accounting independent of runtime subsystems.
//!
//! Admission, transfer and snapshots use one `try_lock` gate. Releases only
//! subtract atomics, so Drop never waits or allocates. Credit includes admitted
//! backing that has not yet been allocated; it is not measured process RSS.
pub use crate::memory_config::Group;
use crate::memory_config::{Coverage, ResolvedProfile};
use bytes::Bytes;
use datafusion::arrow::buffer::Buffer;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};

/// Generic allocation lifecycle classes; every admitted byte has exactly one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(usize)]
pub enum AllocationClass {
    Unclassified,
    MutableInput,
    DecodedInput,
    CaptureReservation,
    FrozenInput,
    SnapshotCache,
    RetiredInput,
    RuntimeOverhead,
}
impl AllocationClass {
    pub const ALL: [Self; 8] = [
        Self::Unclassified,
        Self::MutableInput,
        Self::DecodedInput,
        Self::CaptureReservation,
        Self::FrozenInput,
        Self::SnapshotCache,
        Self::RetiredInput,
        Self::RuntimeOverhead,
    ];
    pub const fn name(self) -> &'static str {
        match self {
            Self::Unclassified => "unclassified",
            Self::MutableInput => "mutable_input",
            Self::DecodedInput => "decoded_input",
            Self::CaptureReservation => "capture_reservation",
            Self::FrozenInput => "frozen_input",
            Self::SnapshotCache => "snapshot_cache",
            Self::RetiredInput => "retired_input",
            Self::RuntimeOverhead => "runtime_overhead",
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ComponentSnapshot {
    pub class: AllocationClass,
    pub used: usize,
}
/// One admission/transfer/classification-coherent component sample. Its reported
/// group usage is the component sum; concurrent refunds may lower it while read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ComponentGroupSnapshot {
    pub group: GroupSnapshot,
    pub components: [ComponentSnapshot; 8],
}
const RELEASED_CLASS: usize = AllocationClass::ALL.len();

/// An owner identity independent of payload addresses. This handle does not pin
/// backing or credit; final backing destruction retires it permanently.
#[derive(Clone, Debug)]
pub struct AllocationTag {
    state: Arc<Classification>,
}
#[derive(Debug)]
struct Classification {
    ledger: Arc<Ledger>,
    group: AtomicUsize,
    bytes: AtomicUsize,
    class: AtomicUsize,
}
impl AllocationTag {
    /// Metadata-only lifecycle transition. Released owners stay inert. Atomic
    /// updates need no ledger gate, allocation, parking or deferred refund.
    pub fn set_class(&self, class: AllocationClass) {
        self.state.ledger.classifying.fetch_add(1, Ordering::AcqRel);
        let group = self.state.group.load(Ordering::Acquire);
        let bytes = self.state.bytes.load(Ordering::Acquire);
        let previous = self
            .state
            .class
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |old| {
                (old != RELEASED_CLASS).then_some(class as usize)
            });
        if let Ok(old) = previous
            && old != class as usize
        {
            self.state.ledger.groups[group].components[old].fetch_sub(bytes, Ordering::AcqRel);
            self.state.ledger.groups[group].components[class as usize]
                .fetch_add(bytes, Ordering::AcqRel);
        }
        self.state
            .ledger
            .classification_epoch
            .fetch_add(1, Ordering::Release);
        self.state
            .ledger
            .classifying
            .fetch_sub(1, Ordering::Release);
    }
    /// Mark logically removed backing as reader-held without changing credit.
    pub fn retire(&self) {
        self.set_class(AllocationClass::RetiredInput);
    }
    fn new(ledger: &Arc<Ledger>, group: Group, bytes: usize, class: AllocationClass) -> Self {
        Self {
            state: Arc::new(Classification {
                ledger: Arc::clone(ledger),
                group: AtomicUsize::new(group.index()),
                bytes: AtomicUsize::new(bytes),
                class: AtomicUsize::new(class as usize),
            }),
        }
    }
    /// Reclassify immutable backing once its source lifecycle changes. Admission
    /// is unchanged, aliases are charged once, and released tags stay inert.
    pub fn reclassify(&self, class: AllocationClass) -> Result<(), CapacityError> {
        let group = Group::ALL[self.state.group.load(Ordering::Acquire)];
        let bytes = self.state.bytes.load(Ordering::Acquire);
        let _gate = self.state.ledger.gate(group, 0)?;
        let old = self.state.class.load(Ordering::Acquire);
        if old == RELEASED_CLASS || old == class as usize {
            return Ok(());
        }
        // Drop can mark RELEASED without the gate. If it wins, no credit moves.
        if self
            .state
            .class
            .compare_exchange(old, class as usize, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Ok(());
        }
        self.state.ledger.groups[group.index()].components[old].fetch_sub(bytes, Ordering::AcqRel);
        self.state.ledger.groups[group.index()].components[class as usize]
            .fetch_add(bytes, Ordering::AcqRel);
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CapacityErrorKind {
    Overflow,
    Oversized,
    Saturated,
    Contended,
    Internal,
    Disabled,
    Misuse,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CapacityError {
    pub kind: CapacityErrorKind,
    pub group: Group,
    pub requested: usize,
    pub used: usize,
    pub limit: usize,
}
impl fmt::Display for CapacityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:?}: group={} increment={} used={} limit={}",
            self.kind, self.group, self.requested, self.used, self.limit
        )
    }
}
impl std::error::Error for CapacityError {}
#[derive(Debug)]
struct Counters {
    used: AtomicUsize,
    peak: AtomicUsize,
    limit: usize,
    coverage: Coverage,
    components: [AtomicUsize; 8],
}
#[derive(Debug)]
struct Ledger {
    groups: [Counters; 6],
    gate: Mutex<()>,
    classifying: AtomicUsize,
    classification_epoch: AtomicUsize,
    #[cfg(test)]
    observed_contention: AtomicUsize,
}
impl Ledger {
    fn error(&self, group: Group, requested: usize, kind: CapacityErrorKind) -> CapacityError {
        let counter = &self.groups[group.index()];
        CapacityError {
            kind,
            group,
            requested,
            used: counter.used.load(Ordering::Acquire),
            limit: counter.limit,
        }
    }
    fn gate(&self, group: Group, requested: usize) -> Result<MutexGuard<'_, ()>, CapacityError> {
        self.gate.try_lock().map_err(|error| {
            self.error(
                group,
                requested,
                match error {
                    TryLockError::WouldBlock => {
                        #[cfg(test)]
                        self.observed_contention.fetch_add(1, Ordering::Release);
                        CapacityErrorKind::Contended
                    }
                    TryLockError::Poisoned(_) => CapacityErrorKind::Internal,
                },
            )
        })
    }
    fn admit(
        &self,
        group: Group,
        class: AllocationClass,
        increment: usize,
        existing: usize,
    ) -> Result<(), CapacityError> {
        let counter = &self.groups[group.index()];
        let reservation_size = existing
            .checked_add(increment)
            .ok_or_else(|| self.error(group, increment, CapacityErrorKind::Overflow))?;
        if increment == 0 {
            return Ok(());
        }
        if counter.coverage == Coverage::Disabled {
            return Err(self.error(group, increment, CapacityErrorKind::Disabled));
        }
        if reservation_size > counter.limit {
            return Err(self.error(group, increment, CapacityErrorKind::Oversized));
        }
        let _gate = self.gate(group, increment)?;
        let used = counter.used.load(Ordering::Acquire);
        let post = used
            .checked_add(increment)
            .ok_or_else(|| self.error(group, increment, CapacityErrorKind::Overflow))?;
        if post > counter.limit {
            return Err(self.error(group, increment, CapacityErrorKind::Saturated));
        }
        let actual_post = counter.used.fetch_add(increment, Ordering::AcqRel) + increment;
        counter.peak.fetch_max(actual_post, Ordering::AcqRel);
        counter.components[class as usize].fetch_add(increment, Ordering::AcqRel);
        Ok(())
    }
    fn release(&self, group: Group, bytes: usize) {
        self.groups[group.index()]
            .used
            .fetch_sub(bytes, Ordering::AcqRel);
    }
}
/// Handles share fixed ledger metadata; constructing these does not activate any
/// runtime subsystem or guarantee that unmanaged paths fit the remaining envelope.
#[derive(Clone, Debug)]
pub struct MemoryBudgets {
    ledger: Arc<Ledger>,
}
impl MemoryBudgets {
    pub fn new(profile: &ResolvedProfile) -> Self {
        Self {
            ledger: Arc::new(Ledger {
                groups: std::array::from_fn(|index| {
                    let group = &profile.groups()[index];
                    Counters {
                        used: AtomicUsize::new(0),
                        peak: AtomicUsize::new(0),
                        limit: group.cap.as_ref().map_or(0, |v| v.bytes),
                        coverage: group.coverage,
                        components: std::array::from_fn(|_| AtomicUsize::new(0)),
                    }
                }),
                gate: Mutex::new(()),
                classifying: AtomicUsize::new(0),
                classification_epoch: AtomicUsize::new(0),
                #[cfg(test)]
                observed_contention: AtomicUsize::new(0),
            }),
        }
    }
    pub fn budget(&self, group: Group) -> Option<Budget> {
        (self.ledger.groups[group.index()].coverage != Coverage::Unmanaged).then(|| Budget {
            ledger: Arc::clone(&self.ledger),
            group,
            class: AllocationClass::Unclassified,
        })
    }
    /// Transfer/admission-coherent reads, but concurrent releases can lower usage
    /// during this snapshot. Never use a snapshot to make an admission decision.
    pub fn try_snapshot(&self) -> Result<Snapshot, CapacityError> {
        let _gate = self.ledger.gate(Group::Ingestion, 0)?;
        Ok(Snapshot {
            groups: std::array::from_fn(|index| {
                let counter = &self.ledger.groups[index];
                GroupSnapshot {
                    group: Group::ALL[index],
                    coverage: counter.coverage,
                    limit: counter.limit,
                    used: counter.used.load(Ordering::Acquire),
                    peak: counter.peak.load(Ordering::Acquire),
                }
            }),
        })
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GroupSnapshot {
    pub group: Group,
    pub coverage: Coverage,
    pub limit: usize,
    pub used: usize,
    pub peak: usize,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Snapshot {
    pub groups: [GroupSnapshot; 6],
}
#[derive(Clone, Debug)]
pub struct Budget {
    ledger: Arc<Ledger>,
    group: Group,
    class: AllocationClass,
}
impl Budget {
    /// Select the default allocation class on this handle; limits stay shared.
    #[must_use]
    pub const fn with_class(mut self, class: AllocationClass) -> Self {
        self.class = class;
        self
    }

    pub const fn group(&self) -> Group {
        self.group
    }
    pub fn limit(&self) -> usize {
        self.ledger.groups[self.group.index()].limit
    }
    /// Admission-coherent reporting; concurrent Drop can lower usage.
    pub fn try_snapshot(&self) -> Result<GroupSnapshot, CapacityError> {
        let _gate = self.ledger.gate(self.group, 0)?;
        let counter = &self.ledger.groups[self.group.index()];
        Ok(GroupSnapshot {
            group: self.group,
            coverage: counter.coverage,
            limit: counter.limit,
            used: counter.used.load(Ordering::Acquire),
            peak: counter.peak.load(Ordering::Acquire),
        })
    }
    /// Classes reconcile at quiescence; concurrent nonblocking releases can
    /// lower individual components during this admission-coherent snapshot.
    pub fn try_component_snapshot(&self) -> Result<ComponentGroupSnapshot, CapacityError> {
        let _gate = self.ledger.gate(self.group, 0)?;
        let epoch = self.ledger.classification_epoch.load(Ordering::Acquire);
        if self.ledger.classifying.load(Ordering::Acquire) != 0 {
            return Err(self
                .ledger
                .error(self.group, 0, CapacityErrorKind::Contended));
        }
        let counter = &self.ledger.groups[self.group.index()];
        let components: [ComponentSnapshot; 8] = std::array::from_fn(|index| ComponentSnapshot {
            class: AllocationClass::ALL[index],
            used: counter.components[index].load(Ordering::Acquire),
        });
        if self.ledger.classifying.load(Ordering::Acquire) != 0
            || self.ledger.classification_epoch.load(Ordering::Acquire) != epoch
        {
            return Err(self
                .ledger
                .error(self.group, 0, CapacityErrorKind::Contended));
        }
        let used = components.iter().map(|component| component.used).sum();
        Ok(ComponentGroupSnapshot {
            group: GroupSnapshot {
                group: self.group,
                coverage: counter.coverage,
                limit: counter.limit,
                used,
                peak: counter.peak.load(Ordering::Acquire),
            },
            components,
        })
    }
    pub fn try_components(&self) -> Result<[ComponentSnapshot; 8], CapacityError> {
        self.try_component_snapshot()
            .map(|snapshot| snapshot.components)
    }
    pub fn try_reserve(&self, bytes: usize) -> Result<Reservation, CapacityError> {
        self.try_reserve_class(bytes, self.class)
    }
    pub fn try_reserve_class(
        &self,
        bytes: usize,
        class: AllocationClass,
    ) -> Result<Reservation, CapacityError> {
        self.ledger.admit(self.group, class, bytes, 0)?;
        Ok(Reservation {
            ledger: Arc::clone(&self.ledger),
            group: self.group,
            bytes,
            tag: AllocationTag::new(&self.ledger, self.group, bytes, class),
        })
    }
    pub fn try_allocate_mutable_class(
        &self,
        bytes: usize,
        class: AllocationClass,
    ) -> Result<OwnedMutableBytes, AllocationError> {
        self.try_reserve_class(bytes, class)
            .map_err(AllocationError::Capacity)?
            .into_mutable_backing()
    }
    /// Admit before allocating exclusive, fixed-size, zero-filled backing.
    pub fn try_allocate_mutable(&self, bytes: usize) -> Result<OwnedMutableBytes, AllocationError> {
        self.try_reserve(bytes)
            .map_err(AllocationError::Capacity)?
            .into_mutable_backing()
    }
    /// Admit before allocating immutable, zero-filled owned backing.
    pub fn try_allocate(&self, bytes: usize) -> Result<OwnedBytes, AllocationError> {
        self.try_reserve(bytes)
            .map_err(AllocationError::Capacity)?
            .into_backing()
    }
}
/// Exclusive preallocation credit. This is deliberately non-cloneable.
#[derive(Debug)]
pub struct Reservation {
    ledger: Arc<Ledger>,
    group: Group,
    bytes: usize,
    tag: AllocationTag,
}
impl Reservation {
    pub const fn bytes(&self) -> usize {
        self.bytes
    }
    pub const fn group(&self) -> Group {
        self.group
    }
    pub fn class(&self) -> AllocationClass {
        AllocationClass::ALL[self.tag.state.class.load(Ordering::Acquire)]
    }
    pub fn reclassify(&mut self, class: AllocationClass) -> Result<(), CapacityError> {
        self.tag.reclassify(class)
    }
    pub fn set_class(&mut self, class: AllocationClass) {
        self.tag.set_class(class);
    }

    pub fn try_grow(&mut self, increment: usize) -> Result<(), CapacityError> {
        self.ledger
            .admit(self.group, self.class(), increment, self.bytes)?;
        self.bytes += increment;
        self.tag.state.bytes.store(self.bytes, Ordering::Release);
        Ok(())
    }
    pub fn shrink(&mut self, release: usize) -> Result<(), CapacityError> {
        let remaining = self.bytes.checked_sub(release).ok_or_else(|| {
            self.ledger
                .error(self.group, release, CapacityErrorKind::Misuse)
        })?;
        self.bytes = remaining;
        self.tag.state.bytes.store(remaining, Ordering::Release);
        self.ledger.groups[self.group.index()].components[self.class() as usize]
            .fetch_sub(release, Ordering::AcqRel);
        self.ledger.release(self.group, release);
        Ok(())
    }
    pub fn split(&mut self, bytes: usize) -> Result<Self, CapacityError> {
        let remaining = self.bytes.checked_sub(bytes).ok_or_else(|| {
            self.ledger
                .error(self.group, bytes, CapacityErrorKind::Misuse)
        })?;
        self.bytes = remaining;
        self.tag.state.bytes.store(remaining, Ordering::Release);
        Ok(Self {
            ledger: Arc::clone(&self.ledger),
            group: self.group,
            bytes,
            tag: AllocationTag::new(&self.ledger, self.group, bytes, self.class()),
        })
    }
    /// On success consume the other reservation's credit, leaving it empty.
    pub fn merge(&mut self, other: &mut Self) -> Result<(), CapacityError> {
        if self.group != other.group || !Arc::ptr_eq(&self.ledger, &other.ledger) {
            return Err(self
                .ledger
                .error(self.group, other.bytes, CapacityErrorKind::Misuse));
        }
        let sum = self.bytes.checked_add(other.bytes).ok_or_else(|| {
            self.ledger
                .error(self.group, other.bytes, CapacityErrorKind::Overflow)
        })?;
        if self.class() != other.class() {
            other.set_class(self.class());
        }
        self.bytes = sum;
        self.tag.state.bytes.store(sum, Ordering::Release);
        other.bytes = 0;
        other.tag.state.bytes.store(0, Ordering::Release);
        Ok(())
    }
    /// Exclusive ownership handoff; failure retains the original reservation.
    pub fn transfer(&mut self, destination: &Budget) -> Result<(), CapacityError> {
        if !Arc::ptr_eq(&self.ledger, &destination.ledger) {
            return Err(self
                .ledger
                .error(self.group, self.bytes, CapacityErrorKind::Misuse));
        }
        if self.group == destination.group {
            return Ok(());
        }
        let counter = &self.ledger.groups[destination.group.index()];
        if self.bytes > 0 && counter.coverage == Coverage::Disabled {
            return Err(self.ledger.error(
                destination.group,
                self.bytes,
                CapacityErrorKind::Disabled,
            ));
        }
        if self.bytes > counter.limit {
            return Err(self.ledger.error(
                destination.group,
                self.bytes,
                CapacityErrorKind::Oversized,
            ));
        }
        let _gate = self.ledger.gate(destination.group, self.bytes)?;
        let used = counter.used.load(Ordering::Acquire);
        let post = used.checked_add(self.bytes).ok_or_else(|| {
            self.ledger
                .error(destination.group, self.bytes, CapacityErrorKind::Overflow)
        })?;
        if post > counter.limit {
            return Err(self.ledger.error(
                destination.group,
                self.bytes,
                CapacityErrorKind::Saturated,
            ));
        }
        let actual_post = counter.used.fetch_add(self.bytes, Ordering::AcqRel) + self.bytes;
        counter.peak.fetch_max(actual_post, Ordering::AcqRel);
        let class = self.class() as usize;
        self.ledger.groups[self.group.index()].components[class]
            .fetch_sub(self.bytes, Ordering::AcqRel);
        counter.components[class].fetch_add(self.bytes, Ordering::AcqRel);
        self.ledger.release(self.group, self.bytes);
        self.group = destination.group;
        self.tag
            .state
            .group
            .store(destination.group.index(), Ordering::Release);
        Ok(())
    }
    /// Finalize exact logical backing capacity. No credit can be detached from
    /// this immutable owner, including through a Bytes/Arrow slice.
    pub fn into_backing(self) -> Result<OwnedBytes, AllocationError> {
        self.allocate_with(allocate_zeroed)
    }
    /// Allocate exclusive 8-byte-aligned backing, admitting rounding before
    /// allocation. Logical length stays unchanged; all rounded capacity is charged.
    pub fn into_mutable_backing(self) -> Result<OwnedMutableBytes, AllocationError> {
        self.allocate_mutable_with(|words| {
            let mut data = Vec::new();
            data.try_reserve_exact(words)
                .map_err(|_| AllocationError::AllocationFailed)?;
            data.resize(words, 0_u64);
            Ok(data.into_boxed_slice())
        })
    }
    /// Allocate exclusive backing while preserving admitted credit on failure.
    pub fn try_into_mutable_backing(self) -> Result<OwnedMutableBytes, (Self, AllocationError)> {
        self.try_allocate_mutable_with(|words| {
            let mut data = Vec::new();
            data.try_reserve_exact(words)
                .map_err(|_| AllocationError::AllocationFailed)?;
            data.resize(words, 0_u64);
            Ok(data.into_boxed_slice())
        })
    }
    fn allocate_with(
        self,
        allocate: impl FnOnce(usize) -> Result<Box<[u8]>, AllocationError>,
    ) -> Result<OwnedBytes, AllocationError> {
        let data = allocate(self.bytes)?;
        if data.len() != self.bytes {
            return Err(AllocationError::AllocationFailed);
        }
        let tag = self.tag.clone();
        Ok(OwnedBytes {
            tag,
            bytes: Bytes::from_owner(Backing {
                data,
                reservation: self,
            }),
        })
    }
    fn allocate_mutable_with(
        self,
        allocate: impl FnOnce(usize) -> Result<Box<[u64]>, AllocationError>,
    ) -> Result<OwnedMutableBytes, AllocationError> {
        self.try_allocate_mutable_with(allocate)
            .map_err(|(_, error)| error)
    }
    fn try_allocate_mutable_with(
        mut self,
        allocate: impl FnOnce(usize) -> Result<Box<[u64]>, AllocationError>,
    ) -> Result<OwnedMutableBytes, (Self, AllocationError)> {
        let len = self.bytes;
        let increment = (8 - len % 8) % 8;
        if let Err(error) = self.try_grow(increment) {
            return Err((self, AllocationError::Capacity(error)));
        }
        let data = match allocate(self.bytes / 8) {
            Ok(data) => data,
            Err(error) => return Err((self, error)),
        };
        if data.len() != self.bytes / 8 {
            return Err((self, AllocationError::AllocationFailed));
        }
        Ok(OwnedMutableBytes {
            data,
            len,
            reservation: self,
        })
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        let class = self.tag.state.class.swap(RELEASED_CLASS, Ordering::AcqRel);
        self.ledger.groups[self.group.index()].components[class]
            .fetch_sub(self.bytes, Ordering::AcqRel);
        self.tag.state.bytes.store(0, Ordering::Release);
        self.ledger.release(self.group, self.bytes);
    }
}
fn allocate_zeroed(bytes: usize) -> Result<Box<[u8]>, AllocationError> {
    let mut data = Vec::new();
    data.try_reserve_exact(bytes)
        .map_err(|_| AllocationError::AllocationFailed)?;
    data.resize(bytes, 0);
    Ok(data.into_boxed_slice())
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AllocationError {
    Capacity(CapacityError),
    AllocationFailed,
}
impl fmt::Display for AllocationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Capacity(error) => error.fmt(f),
            Self::AllocationFailed => f.write_str("backing allocation failed"),
        }
    }
}
impl std::error::Error for AllocationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Capacity(error) => Some(error),
            Self::AllocationFailed => None,
        }
    }
}
/// Data is declared before credit so Rust drops backing before refunding credit.
#[derive(Debug)]
struct Backing {
    data: Box<[u8]>,
    reservation: Reservation,
}
impl AsRef<[u8]> for Backing {
    fn as_ref(&self) -> &[u8] {
        debug_assert_eq!(self.data.len(), self.reservation.bytes);
        &self.data
    }
}
/// Required charged capacity for 8-byte-aligned mutable backing. Consumers use
/// this before admission to include rounding in complete-record feasibility.
pub const fn mutable_backing_capacity(bytes: usize) -> Option<usize> {
    bytes.checked_add((8 - bytes % 8) % 8)
}

/// Exclusive 8-byte-aligned backing. Logical length excludes admitted padding.
/// Data drops before credit. Freezing moves the
/// same backing and credit into the immutable shared owner without copying data.
#[derive(Debug)]
pub struct OwnedMutableBytes {
    data: Box<[u64]>,
    len: usize,
    reservation: Reservation,
}
impl AsRef<[u8]> for OwnedMutableBytes {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}
impl OwnedMutableBytes {
    pub fn set_class(&mut self, class: AllocationClass) {
        self.reservation.set_class(class);
    }
    pub fn reclassify(&mut self, class: AllocationClass) -> Result<(), CapacityError> {
        self.reservation.reclassify(class)
    }

    pub fn as_slice(&self) -> &[u8] {
        debug_assert_eq!(self.data.len() * 8, self.reservation.bytes);
        &bytemuck::cast_slice(&self.data)[..self.len]
    }
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut bytemuck::cast_slice_mut(&mut self.data)[..self.len]
    }
    pub const fn len(&self) -> usize {
        self.len
    }
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }
    /// Destroy unpublished exclusive backing while retaining its admission.
    pub fn into_reservation(self) -> Reservation {
        let Self {
            data, reservation, ..
        } = self;
        drop(data);
        reservation
    }
    pub fn freeze(self) -> OwnedBytes {
        let tag = self.reservation.tag.clone();
        OwnedBytes {
            tag,
            bytes: Bytes::from_owner(self),
        }
    }
}
/// A non-cloneable finalized owner exposing only immutable shared backing views.
/// Copying/materializing any view requires separate admission for its new backing.
#[derive(Debug)]
pub struct OwnedBytes {
    bytes: Bytes,
    tag: AllocationTag,
}
impl OwnedBytes {
    pub fn set_class(&self, class: AllocationClass) {
        self.tag.set_class(class);
    }
    pub fn allocation_tag(&self) -> AllocationTag {
        self.tag.clone()
    }
    pub fn reclassify(&self, class: AllocationClass) -> Result<(), CapacityError> {
        self.tag.reclassify(class)
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.bytes
    }
    pub fn bytes_view(&self) -> Bytes {
        self.bytes.clone()
    }
    pub fn arrow_view(&self) -> Buffer {
        Buffer::from(self.bytes.clone())
    }
    pub const fn len(&self) -> usize {
        self.bytes.len()
    }
    pub const fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }
}

/// Preserve a typed capacity refusal as a `DataFusionError` in tests.
#[cfg(test)]
pub(crate) fn capture_test_admission_error(
    error: anyhow::Error,
) -> datafusion::common::DataFusionError {
    if let Some(capacity) = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<CapacityError>())
    {
        return datafusion::common::DataFusionError::External(Box::new(*capacity));
    }
    datafusion::common::DataFusionError::External(error.into_boxed_dyn_error())
}

#[cfg(test)]
mod tests {
    use super::*;

    use super::capture_test_admission_error as capture_admission_error;
    use crate::memory_config::{
        DefaultCap, NodeEnvelope, Registration, RegistrationState, ResolveInput, RuntimeRole,
        ValueSources, resolve_profile,
    };
    fn budgets(limit: usize) -> MemoryBudgets {
        let profile = resolve_profile(&ResolveInput {
            envelope: NodeEnvelope {
                explicit: ValueSources::fixed(limit.checked_mul(6).unwrap()),
                ..NodeEnvelope::default()
            },
            headroom: ValueSources::fixed(0),
            role: RuntimeRole::Writer,
            registrations: std::array::from_fn(|i| {
                Some(Registration {
                    group: Group::ALL[i],
                    state: RegistrationState::Managed {
                        default: Some(DefaultCap::Fixed(limit)),
                        minimum: 1,
                    },
                })
            }),
            overrides: std::array::from_fn(|_| ValueSources::default()),
        })
        .unwrap();
        MemoryBudgets::new(&profile)
    }
    fn class_bytes(budget: &Budget, class: AllocationClass) -> usize {
        budget.try_components().unwrap()[class as usize].used
    }
    fn assert_components_reconcile(budget: &Budget) {
        assert_eq!(
            budget
                .try_components()
                .unwrap()
                .iter()
                .map(|component| component.used)
                .sum::<usize>(),
            budget.try_snapshot().unwrap().used
        );
    }
    #[test]
    fn component_tags_follow_shared_backing_retirement_and_final_drop() {
        let budgets = budgets(64);
        let budget = budgets
            .budget(Group::Ingestion)
            .unwrap()
            .with_class(AllocationClass::MutableInput);
        let source = budget.try_allocate_mutable(32).unwrap().freeze();
        let child = source.arrow_view().slice_with_length(1, 1);
        let tag = source.allocation_tag();
        assert_eq!(class_bytes(&budget, AllocationClass::MutableInput), 32);
        source.reclassify(AllocationClass::RetiredInput).unwrap();
        assert_eq!(class_bytes(&budget, AllocationClass::MutableInput), 0);
        assert_eq!(class_bytes(&budget, AllocationClass::RetiredInput), 32);
        drop(source);
        let replacement = budget.try_allocate_mutable(32).unwrap().freeze();
        assert_eq!(budget.try_snapshot().unwrap().used, 64);
        assert_components_reconcile(&budget);
        drop(child);
        assert_eq!(class_bytes(&budget, AllocationClass::RetiredInput), 0);
        tag.reclassify(AllocationClass::FrozenInput).unwrap();
        assert_eq!(class_bytes(&budget, AllocationClass::FrozenInput), 0);
        assert_components_reconcile(&budget);
        drop(replacement);
        assert_eq!(budget.try_snapshot().unwrap().used, 0);
    }
    #[test]
    fn component_credit_preserves_growth_split_merge_and_transfer() {
        let budgets = budgets(64);
        let source = budgets
            .budget(Group::Ingestion)
            .unwrap()
            .with_class(AllocationClass::CaptureReservation);
        let destination = budgets.budget(Group::Sealing).unwrap();
        let mut credit = source.try_reserve(16).unwrap();
        credit.try_grow(16).unwrap();
        let mut part = credit.split(8).unwrap();
        part.reclassify(AllocationClass::FrozenInput).unwrap();
        assert_eq!(
            class_bytes(&source, AllocationClass::CaptureReservation),
            24
        );
        assert_eq!(class_bytes(&source, AllocationClass::FrozenInput), 8);
        credit.merge(&mut part).unwrap();
        assert_eq!(
            class_bytes(&source, AllocationClass::CaptureReservation),
            32
        );
        assert_eq!(class_bytes(&source, AllocationClass::FrozenInput), 0);
        credit.transfer(&destination).unwrap();
        assert_eq!(class_bytes(&source, AllocationClass::CaptureReservation), 0);
        assert_eq!(
            class_bytes(&destination, AllocationClass::CaptureReservation),
            32
        );
        credit.shrink(8).unwrap();
        assert_components_reconcile(&source);
        assert_components_reconcile(&destination);
        drop(part);
        drop(credit);
        assert_eq!(destination.try_snapshot().unwrap().used, 0);
    }
    #[tokio::test]
    async fn query_capture_retries_real_ledger_collision_without_leaking_credit() {
        let budgets = budgets(64);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let attempts = std::cell::Cell::new(0);
        let owner = crate::query_exec::retry_contended_capture(|| {
            attempts.set(attempts.get() + 1);
            assert_eq!(budget.try_snapshot().unwrap().used, 0);
            let partial = budget.try_reserve(8).unwrap();
            let collision = (attempts.get() == 1).then(|| budgets.ledger.gate.try_lock().unwrap());
            let result = budget
                .try_reserve(16)
                .map_err(|error| capture_admission_error(error.into()));
            drop(collision);
            drop(partial);
            std::future::ready(result)
        })
        .await
        .unwrap();
        assert_eq!(attempts.get(), 2);
        assert_eq!(budget.try_snapshot().unwrap().used, 16);
        drop(owner);
        assert_eq!(budget.try_snapshot().unwrap().used, 0);
        assert_components_reconcile(&budget);
    }

    #[tokio::test]
    async fn native_schema_admission_retries_snapshot_ledger_contention() {
        use datafusion::arrow::{
            array::Int64Array,
            datatypes::{DataType, Field, Schema},
            record_batch::RecordBatch,
        };
        use datafusion::catalog::SchemaProvider;
        use datafusion::prelude::SessionContext;
        use std::sync::RwLock;
        let budgets = budgets(1024 * 1024);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let segment = Arc::new(
            crate::ingestion::mutable_segment::MutableSegment::new_managed(
                Arc::clone(&schema),
                0,
                0,
                budget.clone(),
                false,
            )
            .unwrap(),
        );
        segment
            .append(
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
                )
                .unwrap(),
                2,
            )
            .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let mut catalog = crate::catalog::Catalog::new(directory.path());
        catalog.create_table("items", Arc::clone(&schema)).unwrap();
        let cache = Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0));
        let native = Arc::new(crate::schema_provider::OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            Arc::new(crate::index_cache::InvertedIndexCache::new(0)),
            Arc::new(crate::index_cache::BloomFilterCache::new(0)),
            None,
            Arc::clone(&cache),
        ));
        let cold = Arc::new(crate::table_provider::SegmentTable::new(
            Arc::clone(&schema),
            Vec::new(),
            Arc::clone(&cache),
        ));
        let provider = crate::ingestion::mutable_table_provider::MutableTableProvider::new(
            schema,
            cold,
            Arc::new(RwLock::new(vec![segment])),
            cache,
        )
        .unwrap();
        native
            .register_table("items".into(), Arc::new(provider))
            .unwrap();
        let ledger = Arc::clone(&budgets.ledger);
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let _guard = ledger.gate.lock().unwrap();
            held_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        held_rx.recv().unwrap();
        let native = Arc::clone(&native);
        let mut capture = tokio::spawn(async move { native.table("items").await });
        let observed = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while budgets.ledger.observed_contention.load(Ordering::Acquire) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        let pending =
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut capture).await;
        release_tx.send(()).unwrap();
        holder.join().unwrap();
        assert!(
            observed.is_ok(),
            "native admission never attempted a contended reservation"
        );
        assert!(
            pending.is_err(),
            "transient capture contention became a terminal query failure"
        );
        let admitted = capture.await.unwrap().unwrap().unwrap();
        let ctx = SessionContext::new_with_config(datafusion::prelude::SessionConfig::new());
        ctx.register_table("items", admitted).unwrap();
        let rows = ctx
            .sql("SELECT id FROM items ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let values: Vec<_> = rows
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
        assert_eq!(values, vec![1, 2, 3]);
        assert_components_reconcile(&budget);
    }

    #[tokio::test]
    async fn query_capture_ledger_contention_obeys_cancellation() {
        let budgets = budgets(64);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let attempts = std::cell::Cell::new(0);
        let result = tokio::time::timeout(
            std::time::Duration::from_millis(15),
            crate::query_exec::retry_contended_capture(|| {
                attempts.set(attempts.get() + 1);
                let partial = budget.try_reserve(8).unwrap();
                let collision = budgets.ledger.gate.try_lock().unwrap();
                let result = budget
                    .try_reserve(16)
                    .map_err(|error| capture_admission_error(error.into()));
                drop(collision);
                drop(partial);
                std::future::ready(result)
            }),
        )
        .await;
        assert!(result.is_err());
        assert!((1..128).contains(&attempts.get()));
        assert_eq!(budget.try_snapshot().unwrap().used, 0);
        assert_components_reconcile(&budget);
    }

    #[test]
    fn retirement_is_nonblocking_even_when_admission_gate_is_held() {
        let budgets = budgets(64);
        let budget = budgets
            .budget(Group::Ingestion)
            .unwrap()
            .with_class(AllocationClass::MutableInput);
        let owner = budget.try_allocate(32).unwrap();
        let child = owner.bytes_view();
        let tag = owner.allocation_tag();
        let guard = budgets.ledger.gate.try_lock().unwrap();
        tag.retire();
        drop(owner);
        assert_eq!(
            budgets.ledger.groups[Group::Ingestion.index()].components
                [AllocationClass::RetiredInput as usize]
                .load(Ordering::Acquire),
            32
        );
        drop(guard);
        assert_components_reconcile(&budget);
        drop(child);
        assert_eq!(budget.try_snapshot().unwrap().used, 0);
        assert_components_reconcile(&budget);
    }
    #[test]
    fn component_snapshot_rejects_in_progress_lifecycle_change() {
        let budgets = budgets(64);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        budgets.ledger.classifying.fetch_add(1, Ordering::AcqRel);
        assert_eq!(
            budget.try_component_snapshot().unwrap_err().kind,
            CapacityErrorKind::Contended
        );
        budgets.ledger.classifying.fetch_sub(1, Ordering::AcqRel);
        assert_components_reconcile(&budget);
    }
    #[test]
    fn component_reclassification_contention_leaves_owner_intact() {
        let budgets = budgets(64);
        let budget = budgets
            .budget(Group::Ingestion)
            .unwrap()
            .with_class(AllocationClass::MutableInput);
        let owner = budget.try_allocate(32).unwrap();
        let tag = owner.allocation_tag();
        let guard = budgets.ledger.gate.try_lock().unwrap();
        assert_eq!(
            tag.reclassify(AllocationClass::RetiredInput)
                .unwrap_err()
                .kind,
            CapacityErrorKind::Contended
        );
        drop(owner);
        assert_eq!(
            budgets.ledger.groups[Group::Ingestion.index()].components
                [AllocationClass::MutableInput as usize]
                .load(Ordering::Acquire),
            0
        );
        assert_eq!(
            budgets.ledger.groups[Group::Ingestion.index()]
                .used
                .load(Ordering::Acquire),
            0
        );
        drop(guard);
        assert_components_reconcile(&budget);
    }
    #[test]
    fn final_drop_and_shared_tag_reclassification_can_race() {
        for _ in 0..64 {
            let budgets = budgets(64);
            let budget = budgets
                .budget(Group::Ingestion)
                .unwrap()
                .with_class(AllocationClass::MutableInput);
            let source = budget.try_allocate(32).unwrap();
            let tag = source.allocation_tag();
            let child = source.bytes_view();
            drop(source);
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let drop_barrier = Arc::clone(&barrier);
            let release = std::thread::spawn(move || {
                drop_barrier.wait();
                drop(child);
            });
            barrier.wait();
            tag.retire();
            release.join().unwrap();
            assert_eq!(budget.try_snapshot().unwrap().used, 0);
            assert_components_reconcile(&budget);
        }
    }
    #[test]
    fn contended_gate_never_blocks_refund() {
        let budgets = budgets(64);
        let source = budgets.budget(Group::Query).unwrap();
        let target = budgets.budget(Group::Cache).unwrap();
        let reservation = source.try_reserve(16).unwrap();
        let mut transfer = source.try_reserve(16).unwrap();
        let guard = budgets.ledger.gate.try_lock().unwrap();
        assert_eq!(
            source.try_reserve(1).unwrap_err().kind,
            CapacityErrorKind::Contended
        );
        assert_eq!(
            budgets.try_snapshot().unwrap_err().kind,
            CapacityErrorKind::Contended
        );
        assert_eq!(
            transfer.transfer(&target).unwrap_err().kind,
            CapacityErrorKind::Contended
        );
        drop(reservation);
        assert_eq!(
            budgets.ledger.groups[Group::Query.index()]
                .used
                .load(Ordering::Acquire),
            16
        );
        drop(guard);
        drop(transfer);
        assert_eq!(
            budgets.try_snapshot().unwrap().groups[Group::Query.index()].used,
            0
        );
    }
    #[test]
    fn allocation_failure_refunds_admitted_credit() {
        let budgets = budgets(64);
        let budget = budgets.budget(Group::Storage).unwrap();
        let reservation = budget.try_reserve(32).unwrap();
        assert_eq!(
            reservation
                .allocate_with(|_| Err(AllocationError::AllocationFailed))
                .unwrap_err(),
            AllocationError::AllocationFailed
        );
        assert_eq!(
            budgets.try_snapshot().unwrap().groups[Group::Storage.index()].used,
            0
        );
    }
    #[test]
    fn mutable_freeze_preserves_backing_and_child_credit() {
        let budgets = budgets(64);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let mut backing = budget.try_allocate_mutable(32).unwrap();
        backing.as_mut_slice()[3] = 7;
        let original = backing.as_slice().as_ptr();
        let frozen = backing.freeze();
        let view = frozen.bytes_view();
        assert_eq!(view.as_ptr(), original);
        assert_eq!(view[3], 7);
        let child = frozen.arrow_view().slice_with_length(3, 1);
        drop(frozen);
        drop(view);
        assert_eq!(budgets.try_snapshot().unwrap().groups[0].used, 32);
        assert_eq!(
            budget.try_allocate_mutable(33).unwrap_err(),
            AllocationError::Capacity(CapacityError {
                kind: CapacityErrorKind::Saturated,
                group: Group::Ingestion,
                requested: 33,
                used: 32,
                limit: 64,
            })
        );
        let replacement = budget.try_allocate_mutable(32).unwrap();
        assert_eq!(budgets.try_snapshot().unwrap().groups[0].used, 64);
        drop(child);
        assert_eq!(budgets.try_snapshot().unwrap().groups[0].used, 32);
        drop(replacement);
        assert_eq!(budgets.try_snapshot().unwrap().groups[0].used, 0);
    }
    #[test]
    fn mutable_alignment_rounding_is_preadmitted() {
        let budgets = budgets(16);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        assert_eq!(mutable_backing_capacity(9), Some(16));
        assert_eq!(mutable_backing_capacity(usize::MAX), None);
        let backing = budget.try_allocate_mutable(9).unwrap();
        assert_eq!(backing.len(), 9);
        assert_eq!(backing.as_slice().as_ptr().align_offset(8), 0);
        assert_eq!(budgets.try_snapshot().unwrap().groups[0].used, 16);
        drop(backing);
        let held = budget.try_reserve(8).unwrap();
        assert!(budget.try_allocate_mutable(9).is_err());
        assert_eq!(budgets.try_snapshot().unwrap().groups[0].used, 8);
        drop(held);
    }
    #[test]
    fn unpublished_mutable_allocation_restores_credit_for_retry() {
        let budgets = budgets(32);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let (credit, error) = budget
            .try_reserve(9)
            .unwrap()
            .try_allocate_mutable_with(|_| Err(AllocationError::AllocationFailed))
            .unwrap_err();
        assert_eq!(error, AllocationError::AllocationFailed);
        assert_eq!(credit.bytes(), 16);
        assert_eq!(budget.try_snapshot().unwrap().used, 16);
        let backing = credit.try_into_mutable_backing().unwrap();
        let restored = backing.into_reservation();
        assert_eq!(restored.bytes(), 16);
        assert_eq!(budget.try_snapshot().unwrap().used, 16);
        let other = budget.try_allocate_mutable(16).unwrap();
        drop(restored);
        assert_eq!(budget.try_snapshot().unwrap().used, 16);
        drop(other);
        assert_eq!(budget.try_snapshot().unwrap().used, 0);
    }
    #[test]
    fn rounding_failure_returns_original_credit() {
        let budgets = budgets(16);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let held = budget.try_reserve(1).unwrap();
        let (credit, error) = budget
            .try_reserve(9)
            .unwrap()
            .try_into_mutable_backing()
            .unwrap_err();
        assert!(matches!(error, AllocationError::Capacity(_)));
        assert_eq!(credit.bytes(), 9);
        assert_eq!(budget.try_snapshot().unwrap().used, 10);
        drop(credit);
        drop(held);
        assert_eq!(budget.try_snapshot().unwrap().used, 0);
    }
    #[test]
    fn mutable_failed_allocation_refunds_credit() {
        let budgets = budgets(64);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        assert_eq!(
            budget
                .try_reserve(32)
                .unwrap()
                .allocate_mutable_with(|_| Err(AllocationError::AllocationFailed))
                .unwrap_err(),
            AllocationError::AllocationFailed
        );
        assert_eq!(budgets.try_snapshot().unwrap().groups[0].used, 0);
    }
    #[test]
    fn poison_is_internal_error() {
        let budgets = budgets(64);
        let ledger = Arc::clone(&budgets.ledger);
        assert!(
            std::thread::spawn(move || {
                let _guard = ledger.gate.try_lock().unwrap();
                panic!("inject poison");
            })
            .join()
            .is_err()
        );
        assert_eq!(
            budgets
                .budget(Group::Query)
                .unwrap()
                .try_reserve(1)
                .unwrap_err()
                .kind,
            CapacityErrorKind::Internal
        );
    }
}
