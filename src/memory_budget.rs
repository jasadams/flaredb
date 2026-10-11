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
}
#[derive(Debug)]
struct Ledger {
    groups: [Counters; 6],
    gate: Mutex<()>,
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
                    TryLockError::WouldBlock => CapacityErrorKind::Contended,
                    TryLockError::Poisoned(_) => CapacityErrorKind::Internal,
                },
            )
        })
    }
    fn admit(&self, group: Group, increment: usize, existing: usize) -> Result<(), CapacityError> {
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
                    }
                }),
                gate: Mutex::new(()),
            }),
        }
    }
    pub fn budget(&self, group: Group) -> Option<Budget> {
        (self.ledger.groups[group.index()].coverage != Coverage::Unmanaged).then(|| Budget {
            ledger: Arc::clone(&self.ledger),
            group,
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
}
impl Budget {
    pub const fn group(&self) -> Group {
        self.group
    }
    pub fn limit(&self) -> usize {
        self.ledger.groups[self.group.index()].limit
    }
    pub fn try_reserve(&self, bytes: usize) -> Result<Reservation, CapacityError> {
        self.ledger.admit(self.group, bytes, 0)?;
        Ok(Reservation {
            ledger: Arc::clone(&self.ledger),
            group: self.group,
            bytes,
        })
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
}
impl Reservation {
    pub const fn bytes(&self) -> usize {
        self.bytes
    }
    pub const fn group(&self) -> Group {
        self.group
    }
    pub fn try_grow(&mut self, increment: usize) -> Result<(), CapacityError> {
        self.ledger.admit(self.group, increment, self.bytes)?;
        self.bytes += increment;
        Ok(())
    }
    pub fn shrink(&mut self, release: usize) -> Result<(), CapacityError> {
        let remaining = self.bytes.checked_sub(release).ok_or_else(|| {
            self.ledger
                .error(self.group, release, CapacityErrorKind::Misuse)
        })?;
        self.bytes = remaining;
        self.ledger.release(self.group, release);
        Ok(())
    }
    pub fn split(&mut self, bytes: usize) -> Result<Self, CapacityError> {
        let remaining = self.bytes.checked_sub(bytes).ok_or_else(|| {
            self.ledger
                .error(self.group, bytes, CapacityErrorKind::Misuse)
        })?;
        self.bytes = remaining;
        Ok(Self {
            ledger: Arc::clone(&self.ledger),
            group: self.group,
            bytes,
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
        self.bytes = sum;
        other.bytes = 0;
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
        self.ledger.release(self.group, self.bytes);
        self.group = destination.group;
        Ok(())
    }
    /// Finalize exact logical backing capacity. No credit can be detached from
    /// this immutable owner, including through a Bytes/Arrow slice.
    pub fn into_backing(self) -> Result<OwnedBytes, AllocationError> {
        self.allocate_with(allocate_zeroed)
    }
    fn allocate_with(
        self,
        allocate: impl FnOnce(usize) -> Result<Box<[u8]>, AllocationError>,
    ) -> Result<OwnedBytes, AllocationError> {
        let data = allocate(self.bytes)?;
        if data.len() != self.bytes {
            return Err(AllocationError::AllocationFailed);
        }
        Ok(OwnedBytes {
            bytes: Bytes::from_owner(Backing {
                data,
                reservation: self,
            }),
        })
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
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
/// A non-cloneable finalized owner exposing only immutable shared backing views.
/// Copying/materializing any view requires separate admission for its new backing.
#[derive(Debug)]
pub struct OwnedBytes {
    bytes: Bytes,
}
impl OwnedBytes {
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

#[cfg(test)]
mod tests {
    use super::*;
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
