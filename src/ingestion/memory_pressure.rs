//! Best-effort node emergency RSS detector, separate from ingestion admission.
//!
//! Intake stops above 95% of the effective envelope and resumes below 90%.
//! Native receive/decoder and neighboring storage/query work remain unmanaged.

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
    /// Legacy wire value; never produced by the emergency detector.
    Throttle = 1,
    /// True node emergency (above 95%): stop intake and request drain.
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

const PRESSURE_NUMERATOR: usize = 95;
const PRESSURE_DENOMINATOR: usize = 100;
const RECOVERY_NUMERATOR: usize = 90;
const RECOVERY_DENOMINATOR: usize = 100;

/// How often to check RSS.
const POLL_INTERVAL: Duration = Duration::from_secs(1);

const fn emergency_level(rss: usize, envelope: usize, current: PressureLevel) -> PressureLevel {
    let emergency = envelope / PRESSURE_DENOMINATOR * PRESSURE_NUMERATOR;
    let recovery = envelope / RECOVERY_DENOMINATOR * RECOVERY_NUMERATOR;
    if rss > emergency {
        PressureLevel::Critical
    } else if rss < recovery {
        PressureLevel::None
    } else {
        current
    }
}

/// Monitors process RSS and sets a shared pressure level when memory
/// emergency pressure is detected. Ingestion tasks pause intake and drain
/// admitted input; ordinary ingestion uses its managed allowance.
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
    /// with [`PressureLevel::from_u8`] to decide on emergency pause and drain.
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
    /// compares RSS against the emergency and recovery thresholds,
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

        let handle = tokio::spawn(async move {
            loop {
                if shutdown.load(Ordering::Relaxed) {
                    break;
                }

                if let Some(rss) = get_process_rss().await {
                    let current = PressureLevel::from_u8(pressure_level.load(Ordering::Relaxed));

                    let new_level = emergency_level(rss, memory_limit, current);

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
/// Parses the `VmRSS:` line, which reports RSS in kB. Returns `None` if the
/// file cannot be read or parsed.
#[cfg(target_os = "linux")]
async fn read_process_rss() -> Option<usize> {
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

/// No RSS source on this platform. `ready` keeps the monitor's single
/// `.await` call site unchanged; the other platforms read `/proc` with
/// [`read_process_rss`].
#[cfg(not(target_os = "linux"))]
fn get_process_rss() -> std::future::Ready<Option<usize>> {
    std::future::ready(None)
}

#[cfg(target_os = "linux")]
fn get_process_rss() -> impl std::future::Future<Output = Option<usize>> {
    read_process_rss()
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
        let rss = read_process_rss().await;
        assert!(rss.is_some(), "should be able to read RSS on Linux");
        assert!(
            rss.expect("just checked is_some") > 0,
            "RSS should be greater than zero",
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn monitor_detects_pressure_with_low_threshold() {
        // Set memory limit to 1 byte — any process RSS will exceed 95% of that.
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
        // Set memory limit to 1 TiB — no process will exceed 95% of that.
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
    #[test]
    fn emergency_hysteresis_has_no_ordinary_throttle() {
        assert_eq!(
            emergency_level(800, 1000, PressureLevel::None),
            PressureLevel::None
        );
        assert_eq!(
            emergency_level(951, 1000, PressureLevel::None),
            PressureLevel::Critical
        );
        assert_eq!(
            emergency_level(920, 1000, PressureLevel::Critical),
            PressureLevel::Critical
        );
        assert_eq!(
            emergency_level(899, 1000, PressureLevel::Critical),
            PressureLevel::None
        );
    }
}
