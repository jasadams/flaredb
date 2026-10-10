//! Managed worker accounting and separately observed process/cgroup memory.
//!
//! RSS pressure levels remain diagnostic. A weak pool admission gate checks a
//! fresh finite cgroup ceiling and explicit headroom before managed allocation;
//! capacity waiters wake on new samples. Samples do not prove an arbitrary
//! allocator/native memory cap and released charges do not imply RSS fell.

use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::task::JoinHandle;

#[derive(Debug, Clone, Copy, Default)]
struct EnvelopeSample {
    sampled_at: Option<std::time::Instant>,
    observation: Option<CgroupMemory>,
    known_limit: Option<usize>,
    rss: Option<usize>,
}

/// O(1) observation policy used by the shared pool without worker scheduling.
///
/// The pool serializes admission with its accounting mutex. Every outstanding
/// charge is prospective liability in addition to observed physical usage,
/// including charges whose allocation has not happened yet. Already materialized
/// managed owners are deliberately counted twice; this conservative policy does
/// not infer which physical bytes belong to a charge or that release lowers RSS.
#[derive(Debug, Default)]
pub struct ObservedMemoryGuard {
    sample: Mutex<EnvelopeSample>,
    normal_margin: std::sync::atomic::AtomicUsize,
    seal_margin: std::sync::atomic::AtomicUsize,
    sampled: tokio::sync::Notify,
}

impl ObservedMemoryGuard {
    fn configure(&self, pool: &crate::cache_memory_pool::SharedCacheMemoryPool) {
        self.normal_margin.store(
            pool.unmanaged_headroom_bytes()
                .saturating_add(pool.seal_headroom_bytes()),
            Ordering::Relaxed,
        );
        self.seal_margin
            .store(pool.unmanaged_headroom_bytes(), Ordering::Relaxed);
    }

    fn snapshot(&self) -> EnvelopeSample {
        *self
            .sample
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn observe(&self, observation: Option<CgroupMemory>, rss: Option<usize>) {
        let mut sample = self
            .sample
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(observation) = observation {
            sample.known_limit = observation.limit_bytes;
        }
        sample.observation = observation;
        sample.sampled_at = Some(std::time::Instant::now());
        sample.rss = rss;
        drop(sample);
        self.sampled.notify_waiters();
    }

    async fn wait_ready(&self) {
        loop {
            let sampled = self.sampled.notified();
            tokio::pin!(sampled);
            sampled.as_mut().enable();
            if self.snapshot().sampled_at.is_some() {
                return;
            }
            sampled.await;
        }
    }

    fn margin(&self, kind: crate::cache_memory_pool::WorkerMemoryKind) -> usize {
        if kind == crate::cache_memory_pool::WorkerMemoryKind::SealScratch {
            self.seal_margin.load(Ordering::Relaxed)
        } else {
            self.normal_margin.load(Ordering::Relaxed)
        }
    }
}

impl crate::cache_memory_pool::WorkerAdmissionGate for ObservedMemoryGuard {
    fn allocation_limit(&self, kind: crate::cache_memory_pool::WorkerMemoryKind) -> Option<usize> {
        self.snapshot()
            .known_limit
            .map(|limit| limit.saturating_sub(self.margin(kind)))
    }

    fn try_admit(
        &self,
        kind: crate::cache_memory_pool::WorkerMemoryKind,
        bytes: usize,
        outstanding: usize,
    ) -> datafusion::common::Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        let sample = self.snapshot();
        if sample
            .sampled_at
            .is_some_and(|at| at.elapsed() > Duration::from_secs(1))
        {
            return Err(datafusion::common::DataFusionError::ResourcesExhausted(
                "waiting for fresh physical-memory observation (sample expired)".to_owned(),
            ));
        }
        let Some(limit) = sample.known_limit else {
            if sample.sampled_at.is_some() {
                return Ok(());
            }
            return Err(datafusion::common::DataFusionError::ResourcesExhausted(
                "waiting for initial physical-memory observation".to_owned(),
            ));
        };
        let margin = self.margin(kind);
        let Some(observation) = sample.observation else {
            return Err(datafusion::common::DataFusionError::ResourcesExhausted(
                format!(
                    "waiting for fresh cgroup memory observation; last finite ceiling {limit} bytes"
                ),
            ));
        };
        if sample
            .sampled_at
            .is_none_or(|at| at.elapsed() > Duration::from_secs(1))
        {
            return Err(datafusion::common::DataFusionError::ResourcesExhausted(
                "waiting for fresh cgroup memory observation (sample expired)".to_owned(),
            ));
        }
        let available = limit
            .saturating_sub(margin)
            .saturating_sub(observation.working_set_bytes())
            .saturating_sub(outstanding);
        if bytes > available {
            return Err(datafusion::common::DataFusionError::ResourcesExhausted(
                format!(
                    "waiting for observed physical headroom: requested {bytes}, prospective managed liability {outstanding}, cgroup working set {} (current {}, inactive file {:?}), ceiling {limit}, declared margin {margin}, RSS {:?}; managed release does not imply physical release",
                    observation.working_set_bytes(),
                    observation.current_bytes,
                    observation.inactive_file_bytes,
                    sample.rss
                ),
            ));
        }
        Ok(())
    }
}

/// Pressure level reported to ingestion tasks.
///
/// Encoded as `u8` for lock-free storage in an [`AtomicU8`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PressureLevel {
    /// RSS is healthy — consume at full speed.
    None = 0,
    /// Legacy diagnostic: RSS is at least 70% of the configured managed limit.
    Throttle = 1,
    /// Legacy diagnostic: RSS is at least 80% of the configured managed limit.
    Critical = 2,
}

impl PressureLevel {
    /// Convert a `u8` back to a `PressureLevel`.
    ///
    /// Unknown values map to `Critical` (fail-safe: treat unexpected values
    /// as the most aggressive pressure level).
    #[must_use]
    pub const fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::None,
            1 => Self::Throttle,
            _ => Self::Critical,
        }
    }
}

/// Throttle threshold: slow consumption when RSS exceeds 70% of memory
/// limit. Expressed as a numerator/denominator pair for integer math
/// (7/10 = 70%).
const THROTTLE_NUMERATOR: usize = 7;
const THROTTLE_DENOMINATOR: usize = 10;

/// Critical threshold: emergency flush when RSS exceeds 80% of memory
/// limit. Expressed as a numerator/denominator pair for integer math
/// (4/5 = 80%).
const PRESSURE_NUMERATOR: usize = 4;
const PRESSURE_DENOMINATOR: usize = 5;

/// Recovery threshold: clear pressure when RSS drops below 70% of memory
/// limit. Expressed as a numerator/denominator pair (7/10 = 70%).
const RECOVERY_NUMERATOR: usize = 7;
const RECOVERY_DENOMINATOR: usize = 10;

/// How often to check RSS.
const POLL_INTERVAL: Duration = Duration::from_secs(5);

/// Samples process/cgroup memory and publishes worker admission observations.
///
/// The legacy RSS level is diagnostic; allocation grants and the observed
/// cgroup working envelope control admission and capacity notifications.
///
/// # Usage
///
/// ```ignore
/// let mut monitor = MemoryPressureMonitor::new(memory_limit_bytes);
/// let level = monitor.pressure_level();
/// monitor.start();
/// // Pass `level` to ingestion tasks...
/// // On shutdown:
/// monitor.shutdown();
/// ```
#[derive(Debug)]
pub struct MemoryPressureMonitor {
    memory_limit: usize,
    pressure_level: Arc<AtomicU8>,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
    observations: Option<MemoryObservationSources>,
    observed_guard: Arc<ObservedMemoryGuard>,
}

impl MemoryPressureMonitor {
    /// Create a new monitor for the given memory limit (in bytes).
    ///
    /// The monitor is not started until [`start`] is called.
    pub fn new(memory_limit: usize) -> Self {
        Self {
            memory_limit,
            pressure_level: Arc::new(AtomicU8::new(PressureLevel::None as u8)),
            shutdown: Arc::new(AtomicBool::new(false)),
            handle: None,
            observations: None,
            observed_guard: Arc::new(ObservedMemoryGuard::default()),
        }
    }

    /// Attach worker-local observation sources. These are observations, not
    /// reservations and not an allocator/process memory cap.
    #[must_use]
    pub fn with_observations(mut self, sources: MemoryObservationSources) -> Self {
        self.observed_guard.configure(&sources.pool);
        let gate: Arc<dyn crate::cache_memory_pool::WorkerAdmissionGate> =
            self.observed_guard.clone();
        sources.pool.configure_admission_gate(Arc::downgrade(&gate));
        self.observations = Some(sources);
        self
    }

    pub fn admission_guard(&self) -> Arc<ObservedMemoryGuard> {
        Arc::clone(&self.observed_guard)
    }

    /// Wait until the first physical-memory availability sample is published.
    pub async fn wait_initial_sample(&self) {
        self.observed_guard.wait_ready().await;
    }

    /// Return a clone of the shared pressure level.
    ///
    /// Health reporting can convert this diagnostic with
    /// [`PressureLevel::from_u8`]. It does not schedule sleeps or seals.
    pub fn pressure_level(&self) -> Arc<AtomicU8> {
        Arc::clone(&self.pressure_level)
    }

    /// Read the current pressure level.
    #[must_use]
    pub fn current_level(&self) -> PressureLevel {
        PressureLevel::from_u8(self.pressure_level.load(Ordering::Relaxed))
    }

    /// Spawn the background polling loop.
    ///
    /// Physical observations refresh every 250ms; subsystem estimates and the
    /// legacy RSS diagnostic refresh at [`POLL_INTERVAL`]. Waiters are notified
    /// when a new observation can change admission.
    pub fn start(&mut self) {
        if self.handle.is_some() {
            return;
        }

        self.shutdown.store(false, Ordering::Relaxed);

        let memory_limit = self.memory_limit;
        let observations = self.observations.clone();
        let observed_guard = Arc::clone(&self.observed_guard);
        let pressure_level = Arc::clone(&self.pressure_level);
        let shutdown = Arc::clone(&self.shutdown);

        // Precompute integer thresholds to avoid floating-point casts.
        let throttle_threshold = memory_limit / THROTTLE_DENOMINATOR * THROTTLE_NUMERATOR;
        let critical_threshold = memory_limit / PRESSURE_DENOMINATOR * PRESSURE_NUMERATOR;
        let recovery_threshold = memory_limit / RECOVERY_DENOMINATOR * RECOVERY_NUMERATOR;

        let handle = tokio::spawn(async move {
            let mut last_subsystem_sample = None;
            loop {
                if shutdown.load(Ordering::Relaxed) {
                    break;
                }

                if last_subsystem_sample
                    .is_none_or(|at: std::time::Instant| at.elapsed() >= POLL_INTERVAL)
                {
                    if let Some(ref sources) = observations {
                        sources.publish_metrics();
                    }
                    last_subsystem_sample = Some(std::time::Instant::now());
                }
                let cgroup = read_cgroup_memory().await;
                let rss = get_process_rss().await;
                publish_cgroup_metrics(cgroup);
                observed_guard.observe(cgroup, rss);
                crate::parquet_memory::reap_expired_metadata();
                if let Some(ref sources) = observations {
                    sources.pool.wake_capacity_waiters();
                }
                if let Some(rss) = rss {
                    let current = PressureLevel::from_u8(pressure_level.load(Ordering::Relaxed));

                    let new_level = if rss > critical_threshold {
                        PressureLevel::Critical
                    } else if rss > throttle_threshold {
                        PressureLevel::Throttle
                    } else if current != PressureLevel::None && rss < recovery_threshold {
                        PressureLevel::None
                    } else {
                        current
                    };

                    if new_level != current {
                        tracing::info!(
                            rss_mb = rss / (1024 * 1024),
                            limit_mb = memory_limit / (1024 * 1024),
                            ?new_level,
                            ?current,
                            "memory pressure level changed",
                        );
                    }

                    pressure_level.store(new_level as u8, Ordering::Relaxed);

                    publish_byte_gauge("flaredb_process_rss_bytes", rss);
                }

                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        });

        self.handle = Some(handle);
    }

    /// Take the `JoinHandle` for external monitoring (e.g. via
    /// `spawn_task_monitor`). After this call, [`shutdown`] can no longer
    /// await the task — the caller must ensure the handle is monitored.
    pub const fn take_handle(&mut self) -> Option<JoinHandle<()>> {
        self.handle.take()
    }

    /// Signal the background loop to stop.
    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Relaxed);
    }
}

/// Storage observation sources shared by the worker, read without awaiting or
/// waiting on ingestion's locks. No worker scheduling lives in storage objects.
#[derive(Debug, Clone)]
pub struct MemoryObservationSources {
    pub pool: Arc<crate::cache_memory_pool::SharedCacheMemoryPool>,
    pub mutable_segments: crate::query_exec::MutableSegmentsRegistry,
    pub primary_keys: crate::upsert::PkIndexRegistry,
    pub validity: crate::bitmap_registry::BitmapRegistry,
}

impl MemoryObservationSources {
    fn sample(&self) -> Option<(usize, usize, usize)> {
        let mutable_bytes = self
            .mutable_segments
            .try_read()
            .ok()?
            .values()
            .map(|segments| {
                let segments = segments.try_read().ok()?;
                segments
                    .iter()
                    .map(|segment| usize::try_from(segment.estimated_bytes()).ok())
                    .sum::<Option<usize>>()
            })
            .sum::<Option<usize>>()?;
        let primary_key_bytes = self
            .primary_keys
            .try_read()
            .ok()?
            .values()
            .map(|manager| {
                manager
                    .try_lock()
                    .ok()
                    .and_then(|manager| manager.cache_stats().ok())
                    .and_then(|stats| stats.bytes.checked_add(stats.page_payload_bytes))
            })
            .sum::<Option<usize>>()?;
        let validity_bytes = self
            .validity
            .try_read()
            .ok()?
            .values()
            .flat_map(|table| table.values())
            .map(|bitmap| {
                let stats = bitmap.try_read().ok()?.statistics();
                usize::try_from(
                    stats.n_bytes_array_containers
                        + stats.n_bytes_run_containers
                        + stats.n_bytes_bitset_containers,
                )
                .ok()
            })
            .sum::<Option<usize>>()?;
        Some((mutable_bytes, primary_key_bytes, validity_bytes))
    }

    fn publish_metrics(&self) {
        self.pool.publish_metrics();
        let started = std::time::Instant::now();
        if let Some((mutable_bytes, primary_key_bytes, validity_bytes)) = self.sample() {
            metrics::gauge!("flaredb_memory_subsystem_sample_complete").set(1.0);
            publish_byte_gauge("flaredb_mutable_input_estimated_bytes", mutable_bytes);
            publish_byte_gauge("flaredb_primary_keys_estimated_bytes", primary_key_bytes);
            publish_byte_gauge("flaredb_validity_container_bytes", validity_bytes);
        } else {
            // Keep the last complete observation. A busy subsystem is not a
            // zero-byte subsystem; freshness is exposed separately.
            metrics::gauge!("flaredb_memory_subsystem_sample_complete").set(0.0);
        }
        metrics::histogram!("flaredb_memory_observation_duration_seconds")
            .record(started.elapsed().as_secs_f64());
    }
}

#[expect(
    clippy::cast_precision_loss,
    reason = "metrics gauges use f64; byte-scale rounding above 2^53 is acceptable for observations"
)]
fn publish_byte_gauge(name: &'static str, bytes: usize) {
    metrics::gauge!(name).set(bytes as f64);
}

/// Linux cgroup observations cover the whole cgroup, separately from worker
/// reservations and this process's RSS. An unlimited cgroup has no byte limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CgroupMemory {
    pub current_bytes: usize,
    pub limit_bytes: Option<usize>,
    pub anon_bytes: Option<usize>,
    pub file_bytes: Option<usize>,
    pub inactive_file_bytes: Option<usize>,
}

impl CgroupMemory {
    /// The Linux inactive-file LRU is observed reclaimable page cache, not
    /// managed allocation ownership. Clamp subtraction to file/current bytes;
    /// missing stat leaves the conservative full-current observation in place.
    fn working_set_bytes(self) -> usize {
        let reclaimable = self
            .inactive_file_bytes
            .unwrap_or(0)
            .min(self.file_bytes.unwrap_or(0))
            .min(self.current_bytes);
        self.current_bytes - reclaimable
    }
}

fn with_cgroup_stat(mut observation: CgroupMemory, stat: &str) -> CgroupMemory {
    for line in stat.lines() {
        let mut fields = line.split_whitespace();
        let name = fields.next();
        let value = fields.next().and_then(|value| value.parse::<usize>().ok());
        match name {
            Some("anon") => observation.anon_bytes = value,
            Some("file") => observation.file_bytes = value,
            Some("inactive_file") => observation.inactive_file_bytes = value,
            _ => {}
        }
    }
    observation
}

fn publish_cgroup_metrics(observation: Option<CgroupMemory>) {
    if let Some(observation) = observation {
        metrics::gauge!("flaredb_cgroup_memory_observation_available").set(1.0);
        publish_byte_gauge(
            "flaredb_cgroup_memory_current_bytes",
            observation.current_bytes,
        );
        publish_byte_gauge(
            "flaredb_cgroup_memory_working_set_bytes",
            observation.working_set_bytes(),
        );
        for (name, value) in [
            ("flaredb_cgroup_memory_anon_bytes", observation.anon_bytes),
            ("flaredb_cgroup_memory_file_bytes", observation.file_bytes),
            (
                "flaredb_cgroup_memory_inactive_file_bytes",
                observation.inactive_file_bytes,
            ),
        ] {
            publish_byte_gauge(name, value.unwrap_or(0));
        }
        metrics::gauge!("flaredb_cgroup_memory_stat_available").set(
            if observation.file_bytes.is_some() && observation.inactive_file_bytes.is_some() {
                1.0
            } else {
                0.0
            },
        );
        if let Some(limit) = observation.limit_bytes {
            metrics::gauge!("flaredb_cgroup_memory_has_finite_limit").set(1.0);
            publish_byte_gauge("flaredb_cgroup_memory_limit_bytes", limit);
        } else {
            metrics::gauge!("flaredb_cgroup_memory_has_finite_limit").set(0.0);
            publish_byte_gauge("flaredb_cgroup_memory_limit_bytes", 0);
        }
    } else {
        metrics::gauge!("flaredb_cgroup_memory_observation_available").set(0.0);
        metrics::gauge!("flaredb_cgroup_memory_stat_available").set(0.0);
    }
}

fn parse_cgroup_memory(current: &str, limit: &str) -> Option<CgroupMemory> {
    Some(CgroupMemory {
        current_bytes: current.trim().parse().ok()?,
        anon_bytes: None,
        file_bytes: None,
        inactive_file_bytes: None,
        limit_bytes: if limit.trim() == "max" {
            None
        } else {
            Some(limit.trim().parse().ok()?)
        },
    })
}

/// Read cgroup v2 usage for this process (including container-root namespaces).
/// Returns no observation when cgroup memory accounting is unavailable.
pub async fn read_cgroup_memory() -> Option<CgroupMemory> {
    let memberships = tokio::fs::read_to_string("/proc/self/cgroup").await.ok()?;
    let relative = memberships
        .lines()
        .find_map(|line| line.strip_prefix("0::"))?;
    // A cgroup namespace may expose membership outside the visible mount.
    // Probe the process path first, then the visible mount root.
    let membership_path =
        std::path::Path::new("/sys/fs/cgroup").join(relative.trim_start_matches('/'));
    for path in [membership_path, std::path::PathBuf::from("/sys/fs/cgroup")] {
        let current = tokio::fs::read_to_string(path.join("memory.current")).await;
        let limit = tokio::fs::read_to_string(path.join("memory.max")).await;
        if let (Ok(current), Ok(limit)) = (current, limit) {
            let observation = parse_cgroup_memory(&current, &limit)?;
            let stat = tokio::fs::read_to_string(path.join("memory.stat"))
                .await
                .ok();
            return Some(
                stat.as_deref()
                    .map_or(observation, |stat| with_cgroup_stat(observation, stat)),
            );
        }
    }
    None
}

/// Read the process RSS from `/proc/self/status` (Linux only).
///
/// Parses the `VmRSS:` line, which reports RSS in kB. Returns `None` on
/// non-Linux platforms or if the file cannot be read/parsed.
#[cfg(target_os = "linux")]
async fn get_process_rss() -> Option<usize> {
    let status = tokio::fs::read_to_string("/proc/self/status").await.ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let trimmed = rest.trim();
            let kb_str = trimmed.split_whitespace().next()?;
            let kb: usize = kb_str.parse().ok()?;
            return Some(kb * 1024);
        }
    }
    None
}

#[cfg(not(target_os = "linux"))]
async fn get_process_rss() -> Option<usize> {
    None
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::memory_pool::MemoryPool as _;

    fn finite_gate(
        pool: &Arc<crate::cache_memory_pool::SharedCacheMemoryPool>,
        current: usize,
        limit: usize,
    ) -> Arc<ObservedMemoryGuard> {
        let gate = Arc::new(ObservedMemoryGuard::default());
        gate.configure(pool);
        gate.observe(
            Some(CgroupMemory {
                current_bytes: current,
                limit_bytes: Some(limit),
                anon_bytes: None,
                file_bytes: None,
                inactive_file_bytes: None,
            }),
            Some(current),
        );
        let erased: Arc<dyn crate::cache_memory_pool::WorkerAdmissionGate> = gate.clone();
        pool.configure_admission_gate(Arc::downgrade(&erased));
        gate
    }

    #[derive(Debug)]
    struct ReservationCache {
        owners: std::sync::Mutex<Vec<Arc<crate::cache_memory_pool::WorkerMemoryReservation>>>,
        attempts: std::sync::atomic::AtomicUsize,
    }

    impl crate::cache_memory_pool::WorkerCacheReclaimer for ReservationCache {
        fn reclaim_one(&self) -> bool {
            self.attempts.fetch_add(1, Ordering::Relaxed);
            self.owners.lock().unwrap().pop().is_some()
        }
    }

    #[test]
    fn observed_admission_retries_actual_reclamation_with_unchanged_sample() {
        use crate::cache_memory_pool::{
            SharedCacheMemoryPool, WorkerCacheReclaimer, WorkerMemoryKind,
        };
        let pool = Arc::new(SharedCacheMemoryPool::new(2000));
        let owner = Arc::new(
            pool.try_reserve(WorkerMemoryKind::DecodedBuffers, 300)
                .unwrap(),
        );
        let cache = Arc::new(ReservationCache {
            owners: std::sync::Mutex::new(vec![owner]),
            attempts: std::sync::atomic::AtomicUsize::new(0),
        });
        let erased: Arc<dyn WorkerCacheReclaimer> = cache.clone();
        pool.register_cache_reclaimer(Arc::downgrade(&erased));
        let gate = finite_gate(&pool, 500, 1000);
        let before = gate.snapshot();
        let grant = pool
            .try_reserve(WorkerMemoryKind::QueryScratch, 300)
            .unwrap();
        assert_eq!(gate.snapshot().sampled_at, before.sampled_at);
        assert_eq!(gate.snapshot().observation.unwrap().current_bytes, 500);
        assert_eq!(cache.attempts.load(Ordering::Relaxed), 1);
        assert_eq!(pool.reserved(), 300);
        drop(grant);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn observed_reclamation_preserves_pinned_and_insufficient_physical_denials() {
        use crate::cache_memory_pool::{
            SharedCacheMemoryPool, WorkerCacheReclaimer, WorkerMemoryKind,
        };
        for (current, pinned) in [(500, true), (800, false)] {
            let pool = Arc::new(SharedCacheMemoryPool::new(2000));
            let owner = Arc::new(
                pool.try_reserve(WorkerMemoryKind::DecodedBuffers, 300)
                    .unwrap(),
            );
            let pin = pinned.then(|| Arc::clone(&owner));
            let cache = Arc::new(ReservationCache {
                owners: std::sync::Mutex::new(vec![owner]),
                attempts: std::sync::atomic::AtomicUsize::new(0),
            });
            let erased: Arc<dyn WorkerCacheReclaimer> = cache.clone();
            pool.register_cache_reclaimer(Arc::downgrade(&erased));
            let gate = finite_gate(&pool, current, 1000);
            let before = gate.snapshot().sampled_at;
            assert!(
                pool.try_reserve(WorkerMemoryKind::QueryScratch, 300)
                    .is_err()
            );
            assert_eq!(gate.snapshot().sampled_at, before);
            assert!(cache.owners.lock().unwrap().is_empty());
            assert_eq!(pool.reserved(), if pinned { 300 } else { 0 });
            assert!(cache.attempts.load(Ordering::Relaxed) <= 3);
            drop(pin);
            assert_eq!(pool.reserved(), 0);
        }
    }

    #[test]
    fn observed_room_is_not_reused_by_delayed_or_concurrent_grants() {
        use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerMemoryKind};
        let pool = Arc::new(SharedCacheMemoryPool::new(2000));
        let gate = finite_gate(&pool, 500, 1000);
        let pending = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, 300)
            .unwrap();
        assert!(
            pool.try_reserve(WorkerMemoryKind::IngestionBuffers, 300)
                .is_err()
        );
        gate.observe(
            Some(CgroupMemory {
                current_bytes: 500,
                limit_bytes: Some(1000),
                anon_bytes: None,
                file_bytes: None,
                inactive_file_bytes: None,
            }),
            Some(500),
        );
        assert!(
            pool.try_reserve(WorkerMemoryKind::IngestionBuffers, 300)
                .is_err(),
            "refresh cannot forget a delayed allocation"
        );
        drop(pending);
        gate.observe(
            Some(CgroupMemory {
                current_bytes: 900,
                limit_bytes: Some(1000),
                anon_bytes: None,
                file_bytes: None,
                inactive_file_bytes: None,
            }),
            Some(900),
        );
        assert!(
            pool.try_reserve(WorkerMemoryKind::IngestionBuffers, 300)
                .is_err(),
            "released ownership does not imply physical release"
        );
        gate.observe(
            Some(CgroupMemory {
                current_bytes: 500,
                limit_bytes: Some(1000),
                anon_bytes: None,
                file_bytes: None,
                inactive_file_bytes: None,
            }),
            Some(500),
        );
        let barrier = Arc::new(std::sync::Barrier::new(3));
        let mut jobs = Vec::new();
        for _ in 0..2 {
            let pool = pool.clone();
            let barrier = barrier.clone();
            jobs.push(std::thread::spawn(move || {
                barrier.wait();
                pool.try_reserve(WorkerMemoryKind::IngestionBuffers, 300)
            }));
        }
        barrier.wait();
        let results = jobs
            .into_iter()
            .map(|job| job.join().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
    }

    #[test]
    fn observed_inactive_file_cache_does_not_permanently_block_ingress() {
        use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerMemoryKind};
        let pool = Arc::new(SharedCacheMemoryPool::new(2000));
        let gate = finite_gate(&pool, 950, 1000);
        assert!(
            pool.try_reserve(WorkerMemoryKind::IngestionBuffers, 100)
                .is_err()
        );
        let sample = with_cgroup_stat(
            CgroupMemory {
                current_bytes: 950,
                limit_bytes: Some(1000),
                anon_bytes: None,
                file_bytes: None,
                inactive_file_bytes: None,
            },
            "anon 300\nfile 650\ninactive_file 500\n",
        );
        assert_eq!(sample.working_set_bytes(), 450);
        gate.observe(Some(sample), Some(300));
        assert!(
            pool.try_reserve(WorkerMemoryKind::IngestionBuffers, 100)
                .is_ok()
        );
        let malicious = with_cgroup_stat(sample, "file 20\ninactive_file 999999\n");
        assert_eq!(malicious.working_set_bytes(), 930);
    }

    #[test]
    fn observed_gate_requires_live_owner_and_fresh_known_finite_sample() {
        use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerMemoryKind};
        let pool = Arc::new(SharedCacheMemoryPool::new(2000));
        let gate = finite_gate(&pool, 500, 1000);
        gate.observe(None, Some(500));
        assert!(
            pool.try_reserve(WorkerMemoryKind::IngestionBuffers, 1)
                .is_err()
        );
        gate.observe(
            Some(CgroupMemory {
                current_bytes: 500,
                limit_bytes: None,
                anon_bytes: None,
                file_bytes: None,
                inactive_file_bytes: None,
            }),
            Some(500),
        );
        assert!(
            pool.try_reserve(WorkerMemoryKind::IngestionBuffers, 1)
                .is_ok()
        );
        gate.sample.lock().unwrap().sampled_at =
            Some(std::time::Instant::now() - Duration::from_secs(2));
        assert!(
            pool.try_reserve(WorkerMemoryKind::IngestionBuffers, 1)
                .is_err()
        );
        drop(gate);
        assert!(
            pool.try_reserve(WorkerMemoryKind::IngestionBuffers, 1)
                .is_err(),
            "configured expired owner fails closed"
        );
    }

    #[test]
    fn cgroup_metrics_mark_unlimited_and_unavailable_observations() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            publish_cgroup_metrics(Some(CgroupMemory {
                current_bytes: 4096,
                limit_bytes: Some(8192),
                anon_bytes: None,
                file_bytes: None,
                inactive_file_bytes: None,
            }));
        });
        assert!(
            handle
                .render()
                .contains("flaredb_cgroup_memory_limit_bytes 8192")
        );
        metrics::with_local_recorder(&recorder, || {
            publish_cgroup_metrics(Some(CgroupMemory {
                current_bytes: 2048,
                limit_bytes: None,
                anon_bytes: None,
                file_bytes: None,
                inactive_file_bytes: None,
            }));
        });
        let unlimited = handle.render();
        assert!(unlimited.contains("flaredb_cgroup_memory_limit_bytes 0"));
        assert!(unlimited.contains("flaredb_cgroup_memory_has_finite_limit 0"));
        assert!(unlimited.contains("flaredb_cgroup_memory_observation_available 1"));
        metrics::with_local_recorder(&recorder, || {
            publish_cgroup_metrics(None);
        });
        assert!(
            handle
                .render()
                .contains("flaredb_cgroup_memory_observation_available 0")
        );
    }

    #[test]
    fn contended_metadata_does_not_report_zero_memory() {
        let keys = crate::upsert::new_pk_index_registry();
        let manager = Arc::new(std::sync::Mutex::new(
            crate::upsert::manager::PartitionUpsertManager::new(vec!["id".to_owned()]).unwrap(),
        ));
        keys.write()
            .unwrap()
            .insert("events".to_owned(), Arc::clone(&manager));
        let sources = MemoryObservationSources {
            pool: Arc::new(crate::cache_memory_pool::SharedCacheMemoryPool::new(1024)),
            mutable_segments: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            primary_keys: keys,
            validity: crate::bitmap_registry::new_bitmap_registry(),
        };
        // Populate one real authoritative key and warm its exact hot-cache
        // entry. Page-cache occupancy may legitimately change independently.
        let batch = datafusion::arrow::record_batch::RecordBatch::try_from_iter([(
            "id",
            Arc::new(datafusion::arrow::array::Int64Array::from(vec![1]))
                as datafusion::arrow::array::ArrayRef,
        )])
        .unwrap();
        let stats = {
            let mut guard = manager.lock().unwrap();
            guard
                .index_segment_batches("sealed", std::slice::from_ref(&batch), None)
                .unwrap();
            let key = guard.key(&batch, 0).unwrap();
            assert!(guard.lookup(&key).unwrap().is_some());
            guard.cache_stats().unwrap()
        };
        assert_eq!(stats.entries, 1);
        assert!(stats.bytes > 0);
        let check_sample = || {
            let (mutable, keys, validity) =
                sources.sample().expect("uncontended observation available");
            assert_eq!((mutable, validity), (0, 0));
            assert!(
                keys >= stats.bytes,
                "actual hot-cache ownership cannot report zero"
            );
            assert!(
                keys <= stats.bytes.checked_add(stats.page_payload_target).unwrap(),
                "observed page payload stays within the unchanged configured target"
            );
        };
        check_sample();
        let guard = manager.lock().unwrap();
        assert_eq!(
            sources.sample(),
            None,
            "locked data is unavailable, not zero bytes"
        );
        drop(guard);
        check_sample();
    }

    #[test]
    fn cgroup_memory_reports_finite_and_unlimited_limits_separately() {
        assert_eq!(
            parse_cgroup_memory("4096\n", "8192\n"),
            Some(CgroupMemory {
                current_bytes: 4096,
                limit_bytes: Some(8192),
                anon_bytes: None,
                file_bytes: None,
                inactive_file_bytes: None
            })
        );
        assert_eq!(
            parse_cgroup_memory("4096", "max"),
            Some(CgroupMemory {
                current_bytes: 4096,
                limit_bytes: None,
                anon_bytes: None,
                file_bytes: None,
                inactive_file_bytes: None
            })
        );
        assert_eq!(parse_cgroup_memory("bad", "8192"), None);
        assert_eq!(parse_cgroup_memory("4096", "bad"), None);
    }

    #[test]
    fn pressure_level_starts_at_none() {
        let monitor = MemoryPressureMonitor::new(1024 * 1024 * 1024);
        assert_eq!(
            monitor.current_level(),
            PressureLevel::None,
            "pressure level should start as None",
        );
    }

    #[test]
    fn pressure_level_from_u8_roundtrip() {
        assert_eq!(PressureLevel::from_u8(0), PressureLevel::None);
        assert_eq!(PressureLevel::from_u8(1), PressureLevel::Throttle);
        assert_eq!(PressureLevel::from_u8(2), PressureLevel::Critical);
        // Unknown values map to Critical (fail-safe).
        assert_eq!(PressureLevel::from_u8(255), PressureLevel::Critical);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn get_process_rss_returns_value() {
        let rss = get_process_rss().await;
        assert!(rss.is_some(), "should be able to read RSS on Linux");
        assert!(
            rss.expect("just checked is_some") > 0,
            "RSS should be greater than zero",
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn monitor_detects_pressure_with_low_threshold() {
        // Set memory limit to 1 byte — any process RSS will exceed 80% of that.
        let mut monitor = MemoryPressureMonitor::new(1);
        monitor.start();

        // Give the polling loop time to run at least once.
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert_eq!(
            monitor.current_level(),
            PressureLevel::Critical,
            "pressure level should be Critical when RSS exceeds the threshold",
        );

        monitor.shutdown();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn monitor_no_pressure_with_high_threshold() {
        // Set memory limit to 1 TiB — no process will exceed 80% of that.
        let limit = 1024 * 1024 * 1024 * 1024;
        let mut monitor = MemoryPressureMonitor::new(limit);
        monitor.start();

        // Give the polling loop time to run at least once.
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert_eq!(
            monitor.current_level(),
            PressureLevel::None,
            "pressure level should be None when RSS is well below threshold",
        );

        monitor.shutdown();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn monitor_throttle_level_between_thresholds() {
        // We cannot easily control actual RSS, so test the logic by setting
        // the memory limit such that current RSS falls between 70% and 80%.
        //
        // Strategy: read current RSS, then set limit to RSS * 1.1 (so RSS is
        // ~91% of limit → Critical). Then set limit to RSS * 1.3 (so RSS is
        // ~77% of limit → Throttle). Then set limit to RSS * 0.5 (so RSS is
        // ~200% of limit → still Critical, but recovery at limit * 0.7 is
        // above RSS → will recover).
        //
        // The simplest reproducible test: use the current RSS to compute a
        // limit where RSS is between throttle (70%) and critical (80%).
        let Some(rss) = get_process_rss().await else {
            return; // Skip on non-Linux.
        };

        // Set limit so that RSS is ~75% of limit (between 70% and 80%).
        // rss / limit = 0.75  →  limit = rss / 0.75 = rss * 4 / 3
        let limit = rss * 4 / 3;
        // Sanity: throttle_threshold = limit * 7/10, critical = limit * 4/5
        // rss > throttle? rss > limit * 0.7? rss > rss*4/3*0.7 = rss*0.933? No.
        // We need rss > limit * 0.7, i.e. rss > rss * 4/3 * 7/10 = rss * 28/30 ≈ rss * 0.933
        // That means rss needs to be > 0.933 * rss, which is true.
        // rss > limit * 0.8? rss > rss * 4/3 * 4/5 = rss * 16/15 ≈ rss * 1.067? No.
        // So level should be Throttle.

        let mut monitor = MemoryPressureMonitor::new(limit);
        monitor.start();

        tokio::time::sleep(Duration::from_millis(100)).await;

        assert_eq!(
            monitor.current_level(),
            PressureLevel::Throttle,
            "pressure level should be Throttle when RSS is between 70% and 80% \
             of limit (rss={rss}, limit={limit}, ratio={:.2})",
            rss as f64 / limit as f64,
        );

        monitor.shutdown();
    }
}
