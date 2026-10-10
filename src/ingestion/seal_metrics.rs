//! Full seal phase timings, including error and cancellation exits.

use std::time::Instant;

#[derive(Debug)]
pub(super) struct SealTimer {
    table: String,
    phase: &'static str,
    started: Instant,
}

impl SealTimer {
    pub(super) fn new(table: &str, phase: &'static str) -> Self {
        Self {
            table: table.to_owned(),
            phase,
            started: Instant::now(),
        }
    }
}

impl Drop for SealTimer {
    fn drop(&mut self) {
        metrics::histogram!("flaredb_seal_phase_duration_seconds", "table" => self.table.clone(), "phase" => self.phase)
            .record(self.started.elapsed().as_secs_f64());
    }
}
