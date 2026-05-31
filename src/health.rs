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
