// Per-table ingestion health tracking, shared between the ingestion layer
// (writer) and the HTTP API (reader).

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use chrono::{DateTime, Utc};
use serde::Serialize;

/// Per-table ingestion health snapshot, exposed via the `/health` endpoint.
#[derive(Debug, Clone, Serialize)]
pub struct TableHealth {
    /// Current ingestion status: "connecting", "consuming", "paused", "stopped", or "error".
    pub status: String,
    /// Timestamp of the last successful flush, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_flush_at: Option<DateTime<Utc>>,
    /// Number of successful flushes since ingestion started.
    pub flush_count: u64,
    /// Latest consumed Kafka offset, if any messages have been consumed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latest_offset: Option<i64>,
    /// Kafka partition this ingestion task is assigned to.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition: Option<i32>,
    /// Error message, present only when status is "error".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Shared registry of per-table ingestion health, written by ingestion tasks
/// and read by the health endpoint.
pub type HealthRegistry = Arc<RwLock<HashMap<String, TableHealth>>>;

/// Health snapshot for a single background task (indexer, retention, compaction).
///
/// Written by the task monitor spawned in `main.rs` and read by the `/health`
/// endpoint.
#[derive(Debug, Clone, Serialize)]
pub struct BackgroundTaskHealth {
    /// Human-readable task name (e.g. "indexer", "retention", "compaction").
    pub name: String,
    /// Current status: "running", "stopped", "panicked", or "error".
    pub status: String,
    /// Error or panic message, present only when status is "panicked" or "error".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Shared registry of background task health, written by task monitors and
/// read by the health endpoint.
pub type TaskHealthRegistry = Arc<RwLock<HashMap<String, BackgroundTaskHealth>>>;

/// Per-table recovery status, tracked during the startup recovery window so the
/// HTTP listener can serve degraded (FLA-121).
///
/// On restart the upsert PK-index rebuild streams every S3 segment, which scales
/// with data. Append-only tables (and config-less tables) carry no
/// recovery-dependent state and are seeded [`RecoveryStatus::Ready`] immediately;
/// only upsert tables whose PK index has not finished rebuilding are gated as
/// [`RecoveryStatus::Recovering`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum RecoveryStatus {
    /// The table's recovery (PK-index rebuild) is still in progress. Queries
    /// against it must be rejected with a clear "recovering" error rather than
    /// served a silently-wrong (un-deduplicated) result.
    Recovering,
    /// The table is fully recovered and safe to query.
    Ready,
    /// The table's recovery failed. It is no longer gated (queries proceed and
    /// surface the underlying fault) but the failure is recorded for `/health`.
    Failed,
}

/// Shared registry of per-table recovery status, written by the background
/// recovery task and read (non-blocking) by the query path and `/health`.
pub type RecoveryRegistry = Arc<RwLock<HashMap<String, RecoveryStatus>>>;

/// Construct an empty recovery registry.
#[must_use]
pub fn new_recovery_registry() -> RecoveryRegistry {
    Arc::new(RwLock::new(HashMap::new()))
}

/// Mark a table's recovery status in the registry.
///
/// A poisoned lock is a real fault — surface it to the caller rather than
/// silently dropping the update.
///
/// # Errors
/// Returns an error if the registry `RwLock` is poisoned.
pub fn mark(
    registry: &RecoveryRegistry,
    table: &str,
    status: RecoveryStatus,
) -> anyhow::Result<()> {
    registry
        .write()
        .map_err(|e| anyhow::anyhow!("recovery registry lock poisoned: {e}"))?
        .insert(table.to_owned(), status);
    Ok(())
}

/// Read a single table's recovery status without ever blocking on the lock.
///
/// Mirrors the non-blocking discipline of `/health`'s segment-count reader:
/// the query path must never wedge behind the recovery writer. The writer
/// ([`mark`]) holds the write lock only for a single `HashMap::insert`, so a
/// bounded `try_read` with no retry is sufficient — and, being called from
/// async contexts (`OlapSchema::table`, `health_check`), MUST NOT spin/sleep on
/// a tokio worker. Returns `None` when the table is absent, the lock is
/// momentarily contended (`WouldBlock`), or poisoned — callers treat `None` as
/// "not gated".
#[must_use]
pub fn status_nonblocking(registry: &RecoveryRegistry, table: &str) -> Option<RecoveryStatus> {
    registry.try_read().ok().and_then(|g| g.get(table).copied())
}

/// Snapshot the entire recovery registry without ever blocking on the lock.
///
/// Returns `None` when the lock is momentarily contended or poisoned, so
/// `/health` stays responsive and never blocks a tokio worker. Callers treat
/// `None` as an empty snapshot.
#[must_use]
pub fn snapshot_nonblocking(
    registry: &RecoveryRegistry,
) -> Option<HashMap<String, RecoveryStatus>> {
    registry.try_read().ok().map(|g| g.clone())
}
