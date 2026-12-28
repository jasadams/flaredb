// Per-table ingestion health tracking, shared between the ingestion layer
// (writer) and the HTTP API (reader).

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, RwLock};

use chrono::{DateTime, Utc};
use serde::{Serialize, Serializer};

use crate::write::PartitionStats;

/// Health status of a table or partition the broker has not answered for yet.
pub const CONNECTING: &str = "connecting";

/// Health status of a partition the broker has answered for since it started.
/// It does not say that the connection is up now.
pub const CONSUMING: &str = "consuming";

/// Health status of a partition that stopped because another partition's
/// failure stopped the whole table.
pub const STOPPED: &str = "stopped";

/// Health status of a table whose topic does not exist yet.
pub const WAITING_FOR_TOPIC: &str = "waiting_for_topic";

/// Per-table ingestion health snapshot, exposed via the `/health` endpoint.
#[derive(Debug, Clone, Serialize)]
pub struct TableHealth {
    /// Current ingestion status: [`CONNECTING`], [`CONSUMING`], [`STOPPED`],
    /// [`WAITING_FOR_TOPIC`] (the table exists, its topic does not yet), or the
    /// name of a failure: "error", "`offset_went_back`", "`record_cannot_fit`",
    /// "`persistence_failed`", "`publication_failed`", "internal" or
    /// "`native_source_identity_failed`".
    pub status: String,
    /// What the partition's writer has saved, read when the entry is:
    /// `flush_count`, the saves completed since ingestion started, and
    /// `last_flush_at`. A table's own entry has no writer.
    #[serde(flatten, serialize_with = "serialize_saves")]
    pub writer: Option<Arc<PartitionStats>>,
    /// Latest consumed Kafka offset, absent until a record has been consumed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latest_offset: Option<i64>,
    /// Kafka partition this ingestion task is assigned to.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition: Option<i32>,
    /// Why the entry failed or is waiting, or the last error that did not stop
    /// it, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[expect(
    clippy::ref_option,
    reason = "serde calls this with a reference to the field"
)]
fn serialize_saves<S: Serializer>(
    writer: &Option<Arc<PartitionStats>>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    #[derive(Serialize)]
    struct Saves {
        #[serde(skip_serializing_if = "Option::is_none")]
        last_flush_at: Option<DateTime<Utc>>,
        flush_count: u64,
    }
    Saves {
        last_flush_at: writer.as_ref().and_then(|writer| writer.last_save_at()),
        flush_count: writer.as_ref().map_or(0, |writer| writer.saves()),
    }
    .serialize(serializer)
}

impl TableHealth {
    /// An entry with nothing read or saved yet.
    #[must_use]
    pub fn new(status: &str, partition: Option<i32>, error: Option<String>) -> Self {
        Self {
            status: status.to_owned(),
            writer: None,
            latest_offset: None,
            partition,
            error,
        }
    }

    /// Whether this entry says ingestion has failed, which makes `/health`
    /// degraded. A [`STOPPED`] partition is not counted: the partition that
    /// stopped the table is.
    #[must_use]
    pub fn is_failure(&self) -> bool {
        !matches!(
            self.status.as_str(),
            CONNECTING | CONSUMING | STOPPED | WAITING_FOR_TOPIC
        )
    }
}

/// Shared registry of per-table ingestion health, written by ingestion tasks
/// and read by the health endpoint.
pub type HealthRegistry = Arc<RwLock<HashMap<String, TableHealth>>>;

/// Whether the health entry named `entry` belongs to `table`: its own entry
/// (`<table>`) or a partition's (`<table>:p<partition>`).
#[must_use]
pub fn is_table_entry(entry: &str, table: &str) -> bool {
    entry
        .strip_prefix(table)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with(":p"))
}

/// Forget a table's ingestion health entries.
///
/// # Errors
/// Returns an error if the registry `RwLock` is poisoned.
pub fn clear_table_health(registry: &HealthRegistry, table: &str) -> anyhow::Result<()> {
    registry
        .write()
        .map_err(|error| anyhow::anyhow!("ingestion health registry poisoned: {error}"))?
        .retain(|entry, _| !is_table_entry(entry, table));
    Ok(())
}

/// Health snapshot for a single background task (indexer, ingestion).
///
/// Written by the task monitor [`Engine::open`](crate::engine::Engine::open)
/// starts, and read by the server's `/health` endpoint.
#[derive(Debug, Clone, Serialize)]
pub struct BackgroundTaskHealth {
    /// Human-readable task name (e.g. "indexer").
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
    /// The table's committed state could not be rebuilt from Iceberg (at startup,
    /// or after a failed stop), so its data is not known. Queries against it are refused with the cause
    /// (see [`query_gate_nonblocking`]) instead of answering from stale or
    /// empty state.
    Unavailable,
}

/// One table's registry entry: its status and, for
/// [`RecoveryStatus::Unavailable`], why.
#[derive(Debug, Clone)]
pub struct RecoveryEntry {
    status: RecoveryStatus,
    cause: Option<Arc<str>>,
}

/// Shared registry of per-table recovery status, written by the background
/// recovery task and read (non-blocking) by the query path and `/health`.
pub type RecoveryRegistry = Arc<RwLock<HashMap<String, RecoveryEntry>>>;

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
        .insert(
            table.to_owned(),
            RecoveryEntry {
                status,
                cause: None,
            },
        );
    Ok(())
}

/// Forget everything recorded about a table (it was dropped).
///
/// # Errors
/// Returns an error if the registry `RwLock` is poisoned.
pub fn remove(registry: &RecoveryRegistry, table: &str) -> anyhow::Result<()> {
    registry
        .write()
        .map_err(|e| anyhow::anyhow!("recovery registry lock poisoned: {e}"))?
        .remove(table);
    Ok(())
}

/// Mark a table's recovery status only when the registry has none for it,
/// preserving an explicit earlier status.
///
/// # Errors
/// Returns an error if the registry `RwLock` is poisoned.
pub fn mark_if_absent(
    registry: &RecoveryRegistry,
    table: &str,
    status: RecoveryStatus,
) -> anyhow::Result<()> {
    registry
        .write()
        .map_err(|e| anyhow::anyhow!("recovery registry lock poisoned: {e}"))?
        .entry(table.to_owned())
        .or_insert(RecoveryEntry {
            status,
            cause: None,
        });
    Ok(())
}

/// Mark a table [`RecoveryStatus::Unavailable`], keeping the cause queries are
/// refused with.
///
/// # Errors
/// Returns an error if the registry `RwLock` is poisoned.
pub fn mark_unavailable(
    registry: &RecoveryRegistry,
    table: &str,
    cause: &str,
) -> anyhow::Result<()> {
    registry
        .write()
        .map_err(|e| anyhow::anyhow!("recovery registry lock poisoned: {e}"))?
        .insert(
            table.to_owned(),
            RecoveryEntry {
                status: RecoveryStatus::Unavailable,
                cause: Some(Arc::from(cause)),
            },
        );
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
    registry
        .try_read()
        .ok()
        .and_then(|g| g.get(table).map(|entry| entry.status))
}

/// What the query path may do with a table, decided without ever blocking.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryGate {
    /// Queries proceed.
    Open,
    /// The table's key index is being rebuilt; retry shortly.
    Recovering,
    /// The table's committed state could not be rebuilt; the cause.
    Unavailable(String),
    /// The registry could not be read right now. The answer is unknown, so the
    /// query is refused rather than served from a table that might be gated.
    Unknown,
}

/// The query gate for `table`. Never blocks and never fails open: contention or
/// poisoning yields [`QueryGate::Unknown`].
#[must_use]
pub fn query_gate_nonblocking(registry: &RecoveryRegistry, table: &str) -> QueryGate {
    let Ok(guard) = registry.try_read() else {
        return QueryGate::Unknown;
    };
    guard
        .get(table)
        .map_or(QueryGate::Open, |entry| match entry.status {
            RecoveryStatus::Recovering => QueryGate::Recovering,
            RecoveryStatus::Unavailable => QueryGate::Unavailable(
                entry
                    .cause
                    .as_deref()
                    .unwrap_or("its committed state could not be rebuilt")
                    .to_owned(),
            ),
            RecoveryStatus::Ready | RecoveryStatus::Failed => QueryGate::Open,
        })
}

/// Every [`RecoveryStatus::Unavailable`] table and its cause, in name order.
///
/// # Errors
/// Returns an error if the registry `RwLock` is poisoned.
pub fn unavailable_tables(registry: &RecoveryRegistry) -> anyhow::Result<BTreeMap<String, String>> {
    Ok(registry
        .read()
        .map_err(|e| anyhow::anyhow!("recovery registry lock poisoned: {e}"))?
        .iter()
        .filter(|(_, entry)| entry.status == RecoveryStatus::Unavailable)
        .filter_map(|(table, entry)| {
            entry
                .cause
                .as_deref()
                .map(|cause| (table.clone(), cause.to_owned()))
        })
        .collect())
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
    registry.try_read().ok().map(|g| {
        g.iter()
            .map(|(table, entry)| (table.clone(), entry.status))
            .collect()
    })
}

#[cfg(test)]
mod gate_tests {
    use super::*;

    #[test]
    fn the_query_gate_never_fails_open_when_the_registry_cannot_be_read() {
        let registry = new_recovery_registry();
        mark_unavailable(&registry, "events", "data file missing").unwrap();
        mark(&registry, "orders", RecoveryStatus::Ready).unwrap();
        assert_eq!(
            query_gate_nonblocking(&registry, "events"),
            QueryGate::Unavailable("data file missing".to_owned())
        );
        assert_eq!(query_gate_nonblocking(&registry, "orders"), QueryGate::Open);
        let writer = registry.write().unwrap();
        assert_eq!(
            query_gate_nonblocking(&registry, "events"),
            QueryGate::Unknown,
            "a contended registry is unknown, not open"
        );
        drop(writer);
    }
}
