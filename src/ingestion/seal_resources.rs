// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
// SPDX-License-Identifier: Apache-2.0

//! Worker-local seal scheduling and lifetime-aware phase observations.
//!
//! The permit covers capture through durable publication and provider handoff.
//! Blocking index/encoding jobs retain a clone so cancellation of their async
//! caller cannot admit another job while the blocking allocation remains live.
//! A concurrency bound is not a bound on a seal's byte footprint.

use std::future::Future;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, ensure};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerMemoryKind, WorkerMemoryReservation};

tokio::task_local! {
    static SEAL_LIFETIME: Arc<OwnedSemaphorePermit>;
    static SEAL_MEMORY: Option<Arc<SharedCacheMemoryPool>>;
    static SEAL_WORK: Arc<SealWorkState>;
}

/// Shared by all ingestion partitions in one worker.
#[derive(Debug)]
pub struct SealLimiter {
    permits: Arc<Semaphore>,
    memory: Option<Arc<SharedCacheMemoryPool>>,
}

impl SealLimiter {
    /// # Errors
    /// Rejects zero concurrency and values exceeding Tokio's semaphore limit.
    pub fn new(max_concurrent: usize) -> Result<Self> {
        ensure!(
            (1..=Semaphore::MAX_PERMITS).contains(&max_concurrent),
            "max concurrent seals must be between 1 and {}",
            Semaphore::MAX_PERMITS,
        );
        Ok(Self {
            permits: Arc::new(Semaphore::new(max_concurrent)),
            memory: None,
        })
    }

    /// Use the worker's shared byte policy for all allocations within a seal.
    ///
    /// # Errors
    /// Rejects an invalid concurrency limit.
    pub fn with_memory(max_concurrent: usize, memory: Arc<SharedCacheMemoryPool>) -> Result<Self> {
        let mut limiter = Self::new(max_concurrent)?;
        limiter.memory = Some(memory);
        Ok(limiter)
    }

    /// Executes an entire seal under a worker-wide permit.
    ///
    /// # Errors
    /// Propagates seal failures and semaphore closure.
    pub async fn run<T>(&self, table: &str, seal: impl Future<Output = Result<T>>) -> Result<T> {
        let _total = SealPhaseTimer::start(table, "total");
        let wait = SealPhaseTimer::start(table, "queue_wait");
        let permit = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .context("worker seal admission closed")?;
        drop(wait);
        SEAL_MEMORY
            .scope(
                self.memory.clone(),
                SEAL_LIFETIME.scope(Arc::new(permit), seal),
            )
            .await
    }
}

#[derive(Debug, Default)]
pub(crate) struct SealWorkState {
    active: std::sync::atomic::AtomicUsize,
    changed: tokio::sync::Notify,
}
impl SealWorkState {
    pub async fn wait_idle(&self) {
        loop {
            let mut changed = Box::pin(self.changed.notified());
            changed.as_mut().enable();
            if self.active.load(std::sync::atomic::Ordering::Acquire) == 0 {
                return;
            }
            changed.await;
        }
    }
}
struct SealWorkGuard(Arc<SealWorkState>);
impl Drop for SealWorkGuard {
    fn drop(&mut self) {
        self.0
            .active
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        self.0.changed.notify_waiters();
    }
}
pub(crate) async fn with_seal_work<T>(
    work: Arc<SealWorkState>,
    future: impl Future<Output = T>,
) -> T {
    SEAL_WORK.scope(work, future).await
}

/// Explicit storage-allocation budget passed into encoding and index builders.
/// Standalone tools without a worker policy retain their existing behavior.
#[derive(Debug, Clone, Default)]
pub(crate) struct SealMemory {
    pool: Option<Arc<SharedCacheMemoryPool>>,
    registry: Option<super::pending_seal::RetainedRegistryPlan>,
}

impl SealMemory {
    pub(crate) fn current() -> Self {
        Self {
            pool: SEAL_MEMORY.try_with(Clone::clone).ok().flatten(),
            registry: None,
        }
    }

    pub(crate) fn with_registry(
        mut self,
        registry: Option<super::pending_seal::RetainedRegistryPlan>,
    ) -> Self {
        self.registry = registry;
        self
    }

    pub(crate) fn reserve(&self, bytes: usize) -> Result<Option<WorkerMemoryReservation>> {
        self.pool
            .as_ref()
            .map(|pool| pool.try_reserve(WorkerMemoryKind::SealScratch, bytes))
            .transpose()
            .context("seal allocation cannot fit worker memory budget")
    }

    pub(crate) fn claim_batch(
        &self,
        batch: datafusion::arrow::record_batch::RecordBatch,
        reservation: &mut Option<WorkerMemoryReservation>,
    ) -> Result<datafusion::arrow::record_batch::RecordBatch> {
        match (&self.pool, reservation) {
            (Some(pool), Some(reservation)) => {
                if let Some(registry) = &self.registry {
                    let mut registry = registry.lock().map_err(|error| {
                        anyhow::anyhow!("pending seal registry plan poisoned: {error}")
                    })?;
                    pool.claim_batch_with_reservation_and_plan(batch, reservation, &mut registry)
                        .context("attach prepaid seal allocation lifetime")
                } else {
                    pool.claim_batch_with_reservation(batch, reservation)
                        .context("attach seal allocation lifetime to Arrow buffers")
                }
            }
            _ => Ok(batch),
        }
    }

    /// A declared encoding quota, independent of Arrow size or segment rows.
    /// Reserve one quarter of the seal lane for simultaneous capture, sort and
    /// index work, capping each encoder at 64 MiB. This is a policy split, not
    /// a universal peak bound; encoder observations must still fit admission.
    /// A zero seal lane retains the ordinary quota policy.
    pub(crate) fn writer_capacity(&self) -> Option<usize> {
        self.pool.as_ref().map(|pool| {
            let lane = pool.seal_headroom_bytes();
            let quota = if lane == 0 {
                pool.admission_limit_bytes() / 8
            } else {
                lane - lane / 4
            };
            quota.min(64 * 1024 * 1024)
        })
    }
}

/// Retain this token inside a blocking closure before awaiting its join handle.
/// `None` means the caller is a standalone flush, outside streaming ingestion.
pub(crate) fn blocking_seal_lifetime() -> Option<Arc<OwnedSemaphorePermit>> {
    SEAL_LIFETIME.try_with(Arc::clone).ok()
}

/// Spawn CPU work retaining its seal permit through actual thread completion.
pub(crate) fn spawn_seal_blocking<F, T>(
    work: F,
) -> impl Future<Output = std::result::Result<T, tokio::task::JoinError>> + Send
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    struct WorkResult<T> {
        value: T,
        _lifetime: Option<Arc<OwnedSemaphorePermit>>,
        _busy: Option<SealWorkGuard>,
    }
    let lifetime = blocking_seal_lifetime();
    let busy = SEAL_WORK.try_with(Arc::clone).ok().map(|state| {
        state
            .active
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        SealWorkGuard(state)
    });
    let handle = tokio::task::spawn_blocking(move || {
        // Guards are part of the actual result owner. A detached result drops
        // its allocation-bearing value before releasing busy state/permit.
        let lifetime = lifetime;
        let busy = busy;
        WorkResult {
            value: work(),
            _lifetime: lifetime,
            _busy: busy,
        }
    });
    async move { handle.await.map(|result| result.value) }
}

/// Records phases on success, error and cancellation, including finalization.
pub(crate) struct SealPhaseTimer {
    table: String,
    phase: &'static str,
    started: Instant,
}

impl SealPhaseTimer {
    pub(crate) fn start(table: &str, phase: &'static str) -> Self {
        Self {
            table: table.to_owned(),
            phase,
            started: Instant::now(),
        }
    }
}

impl Drop for SealPhaseTimer {
    fn drop(&mut self) {
        metrics::histogram!(
            "flaredb_seal_phase_duration_seconds",
            "table" => self.table.clone(),
            "phase" => self.phase,
        )
        .record(self.started.elapsed().as_secs_f64());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writer_quota_uses_reserved_lane_without_changing_normal_budget() {
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(8 << 20, 0, 2 << 20).unwrap());
        let memory = SealMemory {
            pool: Some(Arc::clone(&pool)),
            registry: None,
        };
        assert_eq!(pool.normal_limit_bytes(), 6 << 20);
        assert_eq!(memory.writer_capacity(), Some(1536 << 10));
        let occupied = pool
            .try_reserve(WorkerMemoryKind::QueryScratch, pool.available_bytes())
            .unwrap();
        let writer = memory.reserve(memory.writer_capacity().unwrap()).unwrap();
        let remaining = memory.reserve(512 << 10).unwrap();
        assert_eq!(pool.available_bytes(), 0);
        assert_eq!(pool.normal_limit_bytes(), 6 << 20);
        assert!(memory.reserve(1).is_err());
        drop((remaining, writer, occupied));
        assert_eq!(pool.available_bytes(), 6 << 20);
    }

    #[test]
    fn writer_quota_caps_large_lane_and_preserves_zero_lane_policy() {
        let large = SealMemory {
            pool: Some(Arc::new(
                SharedCacheMemoryPool::with_policy(4 << 30, 256 << 20, 256 << 20).unwrap(),
            )),
            registry: None,
        };
        assert_eq!(large.writer_capacity(), Some(64 << 20));
        let unreserved = SealMemory {
            pool: Some(Arc::new(
                SharedCacheMemoryPool::with_policy(8 << 20, 0, 0).unwrap(),
            )),
            registry: None,
        };
        assert_eq!(unreserved.writer_capacity(), Some(1 << 20));
    }

    #[tokio::test]
    async fn complete_seal_error_records_end_to_end_duration() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _recorder_guard = metrics::set_default_local_recorder(&recorder);
        let limiter = SealLimiter::new(1).unwrap();
        let result: Result<()> = limiter
            .run("sessions", async {
                let _finalization = SealPhaseTimer::start("sessions", "finalization");
                anyhow::bail!("catalog publication failed");
            })
            .await;
        assert!(result.is_err());
        let observations = handle.render();
        for phase in ["total", "queue_wait", "finalization"] {
            assert!(
                observations.lines().any(|line| {
                    line.starts_with("flaredb_seal_phase_duration_seconds_count")
                        && line.contains(&format!("phase=\"{phase}\""))
                        && line.contains("table=\"sessions\"")
                        && line.ends_with(" 1")
                }),
                "missing completed {phase} observation: {observations}"
            );
        }
    }

    #[test]
    fn zero_concurrency_is_rejected() {
        assert!(SealLimiter::new(0).is_err());
    }

    #[tokio::test]
    async fn success_and_error_release_complete_seal_permits() {
        let limiter = SealLimiter::new(1).unwrap();
        limiter.run("events", async { Ok(()) }).await.unwrap();
        assert_eq!(limiter.permits.available_permits(), 1);
        let failure: Result<()> = limiter
            .run("events", async { anyhow::bail!("upload failed") })
            .await;
        assert!(failure.is_err());
        assert_eq!(limiter.permits.available_permits(), 1);
    }

    #[tokio::test]
    async fn canceled_seal_retains_permit_until_blocking_work_finishes() {
        let limiter = Arc::new(SealLimiter::new(1).unwrap());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        let task_limiter = Arc::clone(&limiter);
        let task = tokio::spawn(async move {
            task_limiter
                .run("events", async move {
                    spawn_seal_blocking(move || {
                        started_tx.send(()).unwrap();
                        release_rx.recv().unwrap();
                        finished_tx.send(()).unwrap();
                    })
                    .await?;
                    Ok(())
                })
                .await
        });
        started_rx.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(
            limiter.permits.available_permits(),
            0,
            "canceled async caller still has live encoding/index work",
        );
        release_tx.send(()).unwrap();
        finished_rx.await.unwrap();
        let permit = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            Arc::clone(&limiter.permits).acquire_owned(),
        )
        .await
        .unwrap()
        .unwrap();
        drop(permit);
        assert_eq!(limiter.permits.available_permits(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn detached_result_drops_payload_before_pending_busy_and_permit() {
        struct Payload {
            work: Arc<SealWorkState>,
            limiter: Arc<SealLimiter>,
            checked: std::sync::mpsc::Sender<()>,
        }
        impl Drop for Payload {
            fn drop(&mut self) {
                assert_eq!(
                    self.work.active.load(std::sync::atomic::Ordering::Acquire),
                    1
                );
                assert_eq!(self.limiter.permits.available_permits(), 0);
                self.checked.send(()).unwrap();
            }
        }
        let work = Arc::new(SealWorkState::default());
        let limiter = Arc::new(SealLimiter::new(1).unwrap());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (checked_tx, checked_rx) = std::sync::mpsc::channel();
        let attempt_work = Arc::clone(&work);
        let attempt_limiter = Arc::clone(&limiter);
        let task = tokio::spawn(async move {
            attempt_limiter
                .run(
                    "events",
                    with_seal_work(Arc::clone(&attempt_work), async {
                        let payload_limiter = Arc::clone(&attempt_limiter);
                        let output = spawn_seal_blocking(move || {
                            started_tx.send(()).unwrap();
                            release_rx.recv().unwrap();
                            Payload {
                                work: attempt_work,
                                limiter: payload_limiter,
                                checked: checked_tx,
                            }
                        })
                        .await?;
                        drop(output);
                        Ok(())
                    }),
                )
                .await
        });
        started_rx.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(work.active.load(std::sync::atomic::Ordering::Acquire), 1);
        release_tx.send(()).unwrap();
        tokio::task::spawn_blocking(move || {
            checked_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap()
        })
        .await
        .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), work.wait_idle())
            .await
            .unwrap();
        assert_eq!(limiter.permits.available_permits(), 1);
    }
}
