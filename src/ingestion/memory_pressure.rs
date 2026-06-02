//! Process memory pressure monitor for emergency segment flushing.
//!
//! When the process RSS approaches the configured memory limit, the monitor
//! sets a shared [`AtomicBool`] flag that ingestion tasks poll. On seeing the
//! flag, each task performs an emergency flush of its mutable segment and
//! pauses Kafka consumption until pressure clears.
//!
//! Hysteresis prevents oscillation: the flag is set when RSS exceeds 80% of
//! the limit and cleared only when RSS drops below 70%.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::task::JoinHandle;

/// Default pressure threshold: flush when RSS exceeds 80% of memory limit.
/// Expressed as a numerator/denominator pair for integer math (4/5 = 80%).
const PRESSURE_NUMERATOR: usize = 4;
const PRESSURE_DENOMINATOR: usize = 5;

/// Recovery threshold: clear pressure when RSS drops below 70% of memory
/// limit. Expressed as a numerator/denominator pair (7/10 = 70%).
const RECOVERY_NUMERATOR: usize = 7;
const RECOVERY_DENOMINATOR: usize = 10;

/// How often to check RSS.
const POLL_INTERVAL: Duration = Duration::from_secs(5);

/// Monitors process RSS and sets a shared flag when memory pressure is
/// detected. Ingestion tasks poll this flag to decide whether to trigger
/// emergency flushes and pause consumption.
///
/// # Usage
///
/// ```ignore
/// let mut monitor = MemoryPressureMonitor::new(memory_limit_bytes);
/// let flag = monitor.pressure_flag();
/// monitor.start();
/// // Pass `flag` to ingestion tasks...
/// // On shutdown:
/// monitor.shutdown();
/// ```
#[derive(Debug)]
pub struct MemoryPressureMonitor {
    memory_limit: usize,
    pressure_flag: Arc<AtomicBool>,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl MemoryPressureMonitor {
    /// Create a new monitor for the given memory limit (in bytes).
    ///
    /// The monitor is not started until [`start`] is called.
    pub fn new(memory_limit: usize) -> Self {
        Self {
            memory_limit,
            pressure_flag: Arc::new(AtomicBool::new(false)),
            shutdown: Arc::new(AtomicBool::new(false)),
            handle: None,
        }
    }

    /// Return a clone of the shared pressure flag.
    ///
    /// Ingestion tasks should poll this flag (via `load(Relaxed)`) to decide
    /// whether to perform an emergency flush.
    pub fn pressure_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.pressure_flag)
    }

    /// Spawn the background polling loop.
    ///
    /// The loop reads `/proc/self/status` every [`POLL_INTERVAL`] seconds,
    /// compares RSS against the pressure and recovery thresholds, and
    /// updates the shared flag accordingly.
    pub fn start(&mut self) {
        if self.handle.is_some() {
            return;
        }

        self.shutdown.store(false, Ordering::Relaxed);

        let memory_limit = self.memory_limit;
        let pressure_flag = Arc::clone(&self.pressure_flag);
        let shutdown = Arc::clone(&self.shutdown);

        // Precompute integer thresholds to avoid floating-point casts.
        let pressure_threshold = memory_limit / PRESSURE_DENOMINATOR * PRESSURE_NUMERATOR;
        let recovery_threshold = memory_limit / RECOVERY_DENOMINATOR * RECOVERY_NUMERATOR;

        let handle = tokio::spawn(async move {
            loop {
                if shutdown.load(Ordering::Relaxed) {
                    break;
                }

                if let Some(rss) = get_process_rss().await {
                    let was_under_pressure = pressure_flag.load(Ordering::Relaxed);

                    if rss > pressure_threshold {
                        if !was_under_pressure {
                            tracing::warn!(
                                rss_mb = rss / (1024 * 1024),
                                limit_mb = memory_limit / (1024 * 1024),
                                threshold_mb = pressure_threshold / (1024 * 1024),
                                "memory pressure detected, triggering emergency flush",
                            );
                        }
                        pressure_flag.store(true, Ordering::Relaxed);
                    } else if was_under_pressure && rss < recovery_threshold {
                        tracing::info!(
                            rss_mb = rss / (1024 * 1024),
                            recovery_mb = recovery_threshold / (1024 * 1024),
                            "memory pressure cleared",
                        );
                        pressure_flag.store(false, Ordering::Relaxed);
                    }

                    // Emit gauge metric. Precision loss is acceptable: RSS
                    // values won't exceed 2^52 bytes in practice.
                    #[allow(clippy::cast_precision_loss)]
                    let rss_f64 = rss as f64;
                    metrics::gauge!("flaredb_process_rss_bytes").set(rss_f64);
                }

                tokio::time::sleep(POLL_INTERVAL).await;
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

    #[test]
    fn pressure_flag_starts_false() {
        let monitor = MemoryPressureMonitor::new(1024 * 1024 * 1024);
        assert!(
            !monitor.pressure_flag().load(Ordering::Relaxed),
            "pressure flag should start as false",
        );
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
        let flag = monitor.pressure_flag();
        monitor.start();

        // Give the polling loop time to run at least once.
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert!(
            flag.load(Ordering::Relaxed),
            "pressure flag should be set when RSS exceeds the threshold",
        );

        monitor.shutdown();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn monitor_no_pressure_with_high_threshold() {
        // Set memory limit to 1 TiB — no process will exceed 80% of that.
        let limit = 1024 * 1024 * 1024 * 1024;
        let mut monitor = MemoryPressureMonitor::new(limit);
        let flag = monitor.pressure_flag();
        monitor.start();

        // Give the polling loop time to run at least once.
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert!(
            !flag.load(Ordering::Relaxed),
            "pressure flag should NOT be set when RSS is well below threshold",
        );

        monitor.shutdown();
    }
}
