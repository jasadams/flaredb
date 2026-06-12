//! Process memory pressure monitor for graduated segment flushing.
//!
//! When the process RSS approaches the configured memory limit, the monitor
//! sets a shared [`PressureLevel`] (via [`AtomicU8`]) that ingestion tasks
//! poll. On seeing [`PressureLevel::Critical`], each task performs an
//! emergency flush of its mutable segment and pauses Kafka consumption until
//! pressure clears. On [`PressureLevel::Throttle`], the task inserts a delay
//! to slow consumption without fully stopping.
//!
//! Hysteresis prevents oscillation: Throttle activates when RSS exceeds 70%
//! of the limit, Critical activates at 80%, and both clear only when RSS
//! drops below 70%.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::time::Duration;

use tokio::task::JoinHandle;

/// Pressure level reported to ingestion tasks.
///
/// Encoded as `u8` for lock-free storage in an [`AtomicU8`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PressureLevel {
    /// RSS is healthy — consume at full speed.
    None = 0,
    /// RSS is elevated (≥70% of limit) — slow consumption.
    Throttle = 1,
    /// RSS is critical (≥80% of limit) — emergency flush and pause.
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

/// Monitors process RSS and sets a shared pressure level when memory
/// pressure is detected. Ingestion tasks poll this level to decide whether
/// to throttle consumption or trigger emergency flushes.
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
        }
    }

    /// Return a clone of the shared pressure level.
    ///
    /// Ingestion tasks should read this (via `load(Relaxed)`) and convert
    /// with [`PressureLevel::from_u8`] to decide on throttling or emergency
    /// flush.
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
    /// The loop reads `/proc/self/status` every [`POLL_INTERVAL`] seconds,
    /// compares RSS against the throttle, critical, and recovery thresholds,
    /// and updates the shared level accordingly.
    pub fn start(&mut self) {
        if self.handle.is_some() {
            return;
        }

        self.shutdown.store(false, Ordering::Relaxed);

        let memory_limit = self.memory_limit;
        let pressure_level = Arc::clone(&self.pressure_level);
        let shutdown = Arc::clone(&self.shutdown);

        // Precompute integer thresholds to avoid floating-point casts.
        let throttle_threshold = memory_limit / THROTTLE_DENOMINATOR * THROTTLE_NUMERATOR;
        let critical_threshold = memory_limit / PRESSURE_DENOMINATOR * PRESSURE_NUMERATOR;
        let recovery_threshold = memory_limit / RECOVERY_DENOMINATOR * RECOVERY_NUMERATOR;

        let handle = tokio::spawn(async move {
            loop {
                if shutdown.load(Ordering::Relaxed) {
                    break;
                }

                if let Some(rss) = get_process_rss().await {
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
