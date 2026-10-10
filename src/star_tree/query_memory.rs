//! Admission for local star-tree query collections and Arrow output buffers.

use std::cell::RefCell;
use std::mem::size_of;
use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::record_batch::RecordBatch;

use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerMemoryKind, WorkerMemoryReservation};
use crate::index_memory::{hash_slots, slots};

pub(super) struct QueryMemory {
    pool: Option<Arc<SharedCacheMemoryPool>>,
    reservation: RefCell<Option<WorkerMemoryReservation>>,
}

impl QueryMemory {
    pub(super) fn new(pool: Option<Arc<SharedCacheMemoryPool>>) -> Result<Self> {
        let reservation = pool
            .as_ref()
            .map(|pool| pool.try_reserve(WorkerMemoryKind::QueryScratch, 0))
            .transpose()?;
        Ok(Self {
            pool,
            reservation: RefCell::new(reservation),
        })
    }

    pub(super) fn charge(&self, bytes: usize) -> Result<()> {
        if let Some(reservation) = &mut *self.reservation.borrow_mut() {
            reservation
                .try_grow(bytes)
                .context("admit star-tree query allocation")?;
        }
        Ok(())
    }

    pub(super) fn temporary(&self, bytes: usize) -> Result<Option<WorkerMemoryReservation>> {
        self.pool
            .as_ref()
            .map(|pool| pool.try_reserve(WorkerMemoryKind::QueryScratch, bytes))
            .transpose()
            .context("admit star-tree query scratch")
    }

    /// The old vector and replacement allocation coexist while growing.
    pub(super) fn prepare_push<T>(&self, values: &mut Vec<T>, payload: usize) -> Result<()> {
        self.charge(payload)?;
        if values.len() == values.capacity() {
            let capacity = values
                .capacity()
                .checked_mul(2)
                .context("star-tree query vector capacity overflow")?
                .max(4);
            self.charge(slots(capacity - values.capacity(), size_of::<T>())?)?;
            let _old = self.temporary(slots(values.capacity(), size_of::<T>())?)?;
            values.try_reserve_exact(capacity - values.len())?;
        }
        Ok(())
    }

    pub(super) fn prepare_group<K, V>(
        &self,
        groups: &mut std::collections::HashMap<K, V>,
        payload: usize,
    ) -> Result<()>
    where
        K: std::hash::Hash + Eq,
    {
        self.charge(payload)?;
        if groups.len() == groups.capacity() {
            let entries = groups
                .len()
                .checked_add(1)
                .context("star-tree query group count overflow")?;
            let bytes = hash_slots(entries, size_of::<(K, V)>())?;
            let old_bytes = if groups.capacity() == 0 {
                0
            } else {
                hash_slots(groups.capacity(), size_of::<(K, V)>())?
            };
            self.charge(
                bytes
                    .checked_sub(old_bytes)
                    .context("star-tree map capacity plan decreased")?,
            )?;
            let _old = self.temporary(old_bytes)?;
            groups.try_reserve(1)?;
        }
        Ok(())
    }

    pub(super) fn claim_output(&self, batch: RecordBatch) -> Result<RecordBatch> {
        match (&self.pool, &mut *self.reservation.borrow_mut()) {
            (Some(pool), Some(reservation)) => {
                Ok(pool.claim_batch_with_reservation(batch, reservation)?)
            }
            _ => Ok(batch),
        }
    }
}
