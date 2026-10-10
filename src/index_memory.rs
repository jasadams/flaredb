//! Storage-owned admission and lifetime for decoded index payloads.

use std::ops::Deref;
use std::sync::Arc;

use anyhow::{Context, Result};

use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerMemoryKind, WorkerMemoryReservation};

/// A decoded index whose charge follows readers across cache eviction.
#[derive(Debug)]
pub struct LoadedIndex<T> {
    value: T,
    allocation: IndexAllocation,
}

impl<T> LoadedIndex<T> {
    /// Construct an index for standalone callers without a worker policy.
    #[must_use]
    pub fn untracked(value: T) -> Self {
        Self {
            value,
            allocation: IndexAllocation::default(),
        }
    }

    pub(crate) const fn admitted(value: T, allocation: IndexAllocation) -> Self {
        Self { value, allocation }
    }

    /// Bytes admitted for this index, excluding separate lazy metric chunks.
    #[must_use]
    pub fn reserved_bytes(&self) -> usize {
        self.allocation.reserved_bytes()
    }
}

impl<T> Deref for LoadedIndex<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

/// Shared decoded index ownership. Cache and query references share one charge.
pub type IndexHandle<T> = Arc<LoadedIndex<T>>;

#[derive(Debug, Default)]
pub(crate) struct IndexAllocation {
    pool: Option<Arc<SharedCacheMemoryPool>>,
    reservation: Option<WorkerMemoryReservation>,
}

impl IndexAllocation {
    pub(crate) const fn deferred(pool: Option<Arc<SharedCacheMemoryPool>>) -> Self {
        Self {
            pool,
            reservation: None,
        }
    }

    pub(crate) fn new(pool: Option<Arc<SharedCacheMemoryPool>>) -> Result<Self> {
        let reservation = pool
            .as_ref()
            .map(|pool| pool.try_reserve(WorkerMemoryKind::ResidentMetadata, 0))
            .transpose()?;
        Ok(Self { pool, reservation })
    }

    pub(crate) const fn pool(&self) -> Option<&Arc<SharedCacheMemoryPool>> {
        self.pool.as_ref()
    }

    /// Admit a persistent representation before its allocation.
    pub(crate) fn charge(&mut self, bytes: usize) -> Result<()> {
        if self.reservation.is_none()
            && let Some(pool) = &self.pool
        {
            self.reservation = Some(pool.try_reserve(WorkerMemoryKind::ResidentMetadata, 0)?);
        }
        if let Some(reservation) = &mut self.reservation {
            reservation
                .try_grow(bytes)
                .context("admit decoded index representation")?;
        }
        Ok(())
    }

    pub(crate) fn temporary(&self, bytes: usize) -> Result<Option<WorkerMemoryReservation>> {
        self.pool
            .as_ref()
            .map(|pool| pool.try_reserve(WorkerMemoryKind::ResidentMetadata, bytes))
            .transpose()
            .context("admit index decode scratch")
    }

    pub(crate) fn resize(&mut self, bytes: usize) -> Result<()> {
        if self.reservation.is_none()
            && let Some(pool) = &self.pool
        {
            self.reservation = Some(pool.try_reserve(WorkerMemoryKind::ResidentMetadata, 0)?);
        }
        if let Some(charge) = &mut self.reservation {
            charge.try_resize(bytes)?;
        }
        Ok(())
    }

    pub(crate) fn retain(
        &mut self,
        mut charge: Option<WorkerMemoryReservation>,
        bytes: usize,
    ) -> Result<()> {
        if let Some(mut charge) = charge.take() {
            anyhow::ensure!(
                bytes <= charge.size(),
                "decoded index exceeds its admitted representation"
            );
            charge.try_resize(bytes)?;
            if let Some(owner) = &mut self.reservation {
                owner.merge(charge)?;
            }
        }
        Ok(())
    }

    pub(crate) fn reserved_bytes(&self) -> usize {
        self.reservation
            .as_ref()
            .map_or(0, WorkerMemoryReservation::size)
    }
}

pub(crate) fn slots(count: usize, width: usize) -> Result<usize> {
    count
        .checked_mul(width)
        .context("decoded index allocation size overflow")
}

pub(crate) fn hash_slots(entries: usize, entry_width: usize) -> Result<usize> {
    let buckets = entries
        .checked_mul(8)
        .and_then(|n| n.checked_add(6))
        .map(|n| n / 7)
        .and_then(usize::checked_next_power_of_two)
        .context("decoded index map capacity overflow")?
        .max(4);
    slots(
        buckets,
        entry_width
            .checked_add(1)
            .context("index bucket size overflow")?,
    )?
    .checked_add(16)
    .context("decoded index map size overflow")
}
