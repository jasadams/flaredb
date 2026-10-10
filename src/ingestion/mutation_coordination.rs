//! Table-local mutation/capture exclusion. This is ingestion coordination, not
//! storage scheduling. Dependency-specific admission can refine this fence.

use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use anyhow::{Context, Result};
use tokio::sync::{Notify, OwnedMutexGuard};

use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerMemoryKind, WorkerMemoryReservation};

const IDLE: u8 = 0;
const CAPTURED: u8 = 1;
const FAILED: u8 = 2;

#[derive(Debug)]
pub struct TableMutationCoordinator {
    gate: Arc<tokio::sync::Mutex<()>>,
    partitions: Vec<AtomicU8>,
    changed: Notify,
    _allocation: Option<WorkerMemoryReservation>,
}

impl TableMutationCoordinator {
    pub fn new(partitions: usize, pool: Option<&Arc<SharedCacheMemoryPool>>) -> Result<Arc<Self>> {
        let bytes = partitions
            .checked_mul(std::mem::size_of::<AtomicU8>())
            .and_then(|bytes| {
                bytes.checked_add(
                    std::mem::size_of::<Self>()
                        + std::mem::size_of::<tokio::sync::Mutex<()>>()
                        + 4 * std::mem::size_of::<usize>(),
                )
            })
            .context("table mutation coordinator allocation overflow")?;
        let allocation = pool
            .map(|pool| pool.try_reserve(WorkerMemoryKind::ResidentMetadata, bytes))
            .transpose()?;
        Ok(Arc::new(Self {
            gate: Arc::new(tokio::sync::Mutex::new(())),
            partitions: (0..partitions).map(|_| AtomicU8::new(IDLE)).collect(),
            changed: Notify::new(),
            _allocation: allocation,
        }))
    }

    pub async fn gate(&self) -> OwnedMutexGuard<()> {
        Arc::clone(&self.gate).lock_owned().await
    }

    /// Called while the mutation gate is held. No mutation may pass a failed
    /// publication until the owning partition successfully resolves its retry.
    pub fn can_append(&self) -> Result<bool> {
        anyhow::ensure!(
            !self
                .partitions
                .iter()
                .any(|state| state.load(Ordering::Acquire) == FAILED),
            "table mutation blocked: a captured seal failed before durable retirement; retry the owning partition seal before consuming later offsets"
        );
        Ok(self
            .partitions
            .iter()
            .all(|state| state.load(Ordering::Acquire) == IDLE))
    }

    pub fn capacity_changed(&self) -> std::pin::Pin<Box<tokio::sync::futures::Notified<'_>>> {
        let mut notified = Box::pin(self.changed.notified());
        notified.as_mut().enable();
        notified
    }

    /// Begin capture while holding the table mutation gate. The fence survives
    /// publication errors and cancellation; success is explicit after retirement.
    pub fn begin_capture(self: &Arc<Self>, partition: i32) -> Result<CaptureFence> {
        let partition = usize::try_from(partition).context("negative capture partition")?;
        let state = self
            .partitions
            .get(partition)
            .context("capture partition outside table coordinator")?;
        anyhow::ensure!(
            state.load(Ordering::Acquire) != CAPTURED,
            "partition capture already active"
        );
        state.store(CAPTURED, Ordering::Release);
        Ok(CaptureFence {
            coordinator: Arc::clone(self),
            partition,
            completed: false,
        })
    }
}

#[derive(Debug)]
pub struct CaptureFence {
    coordinator: Arc<TableMutationCoordinator>,
    partition: usize,
    completed: bool,
}

impl CaptureFence {
    pub fn complete(mut self) {
        self.coordinator.partitions[self.partition].store(IDLE, Ordering::Release);
        self.completed = true;
        self.coordinator.changed.notify_waiters();
    }
}

impl Drop for CaptureFence {
    fn drop(&mut self) {
        if !self.completed {
            self.coordinator.partitions[self.partition].store(FAILED, Ordering::Release);
            self.coordinator.changed.notify_waiters();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn capture_fences_other_partitions_until_explicit_retirement() {
        let coordinator = TableMutationCoordinator::new(2, None).unwrap();
        let gate = coordinator.gate().await;
        let capture = coordinator.begin_capture(0).unwrap();
        drop(gate);
        let changed = coordinator.capacity_changed();
        let gate = coordinator.gate().await;
        assert!(!coordinator.can_append().unwrap());
        drop(gate);
        capture.complete();
        changed.await;
        assert!(coordinator.can_append().unwrap());
    }

    #[tokio::test]
    async fn cancellation_retains_failed_fence_until_same_partition_retry_succeeds() {
        let coordinator = TableMutationCoordinator::new(2, None).unwrap();
        drop(coordinator.begin_capture(0).unwrap());
        assert!(coordinator.can_append().is_err());
        coordinator.begin_capture(1).unwrap().complete();
        assert!(coordinator.can_append().is_err());
        coordinator.begin_capture(0).unwrap().complete();
        assert!(coordinator.can_append().unwrap());
    }
}
