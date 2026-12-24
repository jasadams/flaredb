//! What the query path shares: statistics, the registry of rows in memory and
//! the worker-local context a storage adapter scans with.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use datafusion::common::{DataFusionError, Result};
use datafusion::execution::runtime_env::RuntimeEnv;

use crate::column_cache::DecodedColumnCache;
use crate::ingestion::mutable_segment::MutableSegment;

/// Default cap on concurrent segment Parquet scans during a query's fan-out.
/// These scans are I/O-bound on object storage, so the cap is deliberately
/// higher than the CPU count (threads mostly wait on S3); it bounds how many
/// simultaneous object-store requests a wide fan-out may issue.
const DEFAULT_MAX_CONCURRENT_SEGMENT_SCANS: usize = 16;

/// Resolve the concurrent-scan cap, honoring the `FLAREDB_MAX_CONCURRENT_SCANS`
/// environment override (parsed once) so it can be tuned to the deployment's
/// object-store throughput without a rebuild. Falls back to
/// [`DEFAULT_MAX_CONCURRENT_SEGMENT_SCANS`] when unset or invalid.
pub(crate) fn max_concurrent_segment_scans() -> usize {
    static CAP: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *CAP.get_or_init(|| {
        std::env::var("FLAREDB_MAX_CONCURRENT_SCANS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_MAX_CONCURRENT_SEGMENT_SCANS)
    })
}

// ─── QueryStats ───────────────────────────────────────────────────────

/// Execution statistics for a single query, surfaced via the HTTP API
/// when the `X-Include-Stats: true` request header is present.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct QueryStats {
    /// Wall-clock time for segment execution in milliseconds.
    pub elapsed_ms: u64,
    /// Query execution path: `"STAR_TREE"`, `"FULL_SCAN"`, `"PARTIAL"`, or
    /// `"DATAFUSION"` (pure `DataFusion`, no segment query exec).
    pub path: String,
    /// Total number of segments queried.
    pub segments_total: usize,
    /// Number of segments that used a star-tree index.
    pub segments_indexed: usize,
    /// Total rows scanned across all segments (before the final aggregate).
    pub rows_scanned: usize,
}

/// Query-owned statistics shared with `DataFusion`'s spawned execution tasks.
/// Each query scope creates its own slot; cloning only shares that query's sink.
#[derive(Clone, Debug, Default)]
pub struct QueryStatsSlot {
    inner: Arc<Mutex<Option<QueryStats>>>,
}

impl QueryStatsSlot {
    /// Read the statistics published by this query, if execution has begun.
    ///
    /// # Errors
    /// Returns an error if the statistics lock was poisoned.
    pub fn snapshot(&self) -> Result<Option<QueryStats>> {
        self.inner
            .lock()
            .map(|stats| stats.clone())
            .map_err(|e| DataFusionError::Execution(format!("query statistics lock poisoned: {e}")))
    }

    /// The slot of the query scope this runs in, if it has one.
    pub(crate) fn current() -> Option<Self> {
        QUERY_STATS.try_with(Clone::clone).ok()
    }

    pub(crate) fn publish(&self, stats: QueryStats) -> Result<()> {
        let mut slot = self.inner.lock().map_err(|e| {
            DataFusionError::Execution(format!("query statistics lock poisoned: {e}"))
        })?;
        *slot = Some(stats);
        drop(slot);
        Ok(())
    }
}

tokio::task_local! {
    /// Query scope whose shared sink is captured during planning/initialization,
    /// before `DataFusion` moves execution into spawned tasks.
    pub static QUERY_STATS: QueryStatsSlot;
}

/// Shared registry mapping table names to their active mutable segments.
///
/// Used by `main.rs` to register
/// and unregister mutable segments as ingestion starts and stops.
pub type MutableSegmentsRegistry =
    Arc<RwLock<HashMap<String, Arc<RwLock<Vec<Arc<MutableSegment>>>>>>>;

/// Explicit worker-local configuration supplied to storage adapters' consumers.
#[derive(Clone, Debug)]
pub struct ScanExecutionContext {
    pub config: datafusion::execution::context::SessionConfig,
    pub runtime: Arc<RuntimeEnv>,
}

/// Worker-local execution configuration shared by native and adapted scans.
/// Storage caches supply their memory pool; they never plan or run operators.
pub(crate) fn local_scan_context(
    execution: Option<&ScanExecutionContext>,
    cache: Option<&Arc<DecodedColumnCache>>,
) -> anyhow::Result<datafusion::prelude::SessionContext> {
    let mut config = execution.map_or_else(crate::default_session_config, |execution| {
        execution.config.clone()
    })
    // This is a fresh worker-local context for one temporary scan provider. It
    // needs a private schema while keeping the invoking runtime, memory pool and
    // configured default namespace.
    .with_create_default_catalog_and_schema(true);
    if let Some(cache) = cache {
        config = config.with_extension(Arc::clone(cache));
    }
    let runtime = match execution {
        Some(execution) => Some(Arc::clone(&execution.runtime)),
        None => match cache.and_then(|cache| cache.memory_pool()) {
            Some(pool) => Some(
                datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
                    .with_memory_pool(pool)
                    .build_arc()?,
            ),
            None => None,
        },
    };
    Ok(runtime.map_or_else(
        || datafusion::prelude::SessionContext::new_with_config(config.clone()),
        |runtime| datafusion::prelude::SessionContext::new_with_config_rt(config.clone(), runtime),
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    use super::*;

    #[tokio::test]
    async fn local_scan_context_creates_private_custom_catalog() {
        let original = datafusion::prelude::SessionContext::new();
        let execution = ScanExecutionContext {
            config: original
                .state()
                .config()
                .clone()
                .with_default_catalog_and_schema("tenant", "analytics")
                .with_create_default_catalog_and_schema(false),
            runtime: original.runtime_env(),
        };
        let local = local_scan_context(Some(&execution), None).unwrap();
        assert!(Arc::ptr_eq(&local.runtime_env(), &execution.runtime));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![7]))],
        )
        .unwrap();
        let table = datafusion::datasource::MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        local
            .register_table("temporary_scan", Arc::new(table))
            .unwrap();
        let rows = local
            .sql("SELECT value FROM temporary_scan")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(rows[0].num_rows(), 1);
        assert!(original.catalog("tenant").is_none());
    }
}
