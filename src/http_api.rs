use std::collections::HashMap;
use std::fmt;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use datafusion::arrow::array::{
    self, Array, BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, RecordBatch, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use datafusion::arrow::datatypes::DataType;
use datafusion::prelude::SessionContext;
use serde::{Deserialize, Serialize};

use rust_olap::catalog::Catalog;
pub use rust_olap::health::{
    BackgroundTaskHealth, HealthRegistry, RecoveryRegistry, RecoveryStatus, TableHealth,
    TaskHealthRegistry,
};

/// Shared application state for all HTTP handlers.
#[derive(Clone)]
pub struct AppState {
    pub(crate) ctx: SessionContext,
    pub(crate) catalog: Arc<RwLock<Catalog>>,
    pub(crate) start_time: Instant,
    pub(crate) ingestion_health: HealthRegistry,
    pub(crate) task_health: TaskHealthRegistry,
    pub(crate) recovery: RecoveryRegistry,
    pub(crate) query_timeout: Duration,
    pub(crate) metrics_handle: Option<metrics_exporter_prometheus::PrometheusHandle>,
}

#[derive(Debug, Deserialize)]
pub struct SqlRequest {
    sql: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct QueryResponse {
    result_table: ResultTable,
    #[serde(skip_serializing_if = "Option::is_none")]
    query_stats: Option<rust_olap::query_exec::QueryStats>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ResultTable {
    data_schema: DataSchema,
    rows: Vec<Vec<serde_json::Value>>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DataSchema {
    column_names: Vec<String>,
    column_data_types: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ErrorResponse {
    error: String,
}

enum QueryError {
    Planning(datafusion::error::DataFusionError),
    Execution(datafusion::error::DataFusionError),
    Timeout(Duration),
}

impl fmt::Display for QueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Planning(e) => write!(f, "SQL planning failed: {e}"),
            Self::Execution(e) => write!(f, "SQL execution failed: {e}"),
            Self::Timeout(d) => write!(f, "query timed out after {}s", d.as_secs()),
        }
    }
}

pub fn record_batches_to_response(batches: &[RecordBatch]) -> QueryResponse {
    let (column_names, column_data_types) = batches.first().map_or_else(
        || (Vec::new(), Vec::new()),
        |first| {
            let schema = first.schema();
            let names = schema.fields().iter().map(|f| f.name().clone()).collect();
            let types = schema
                .fields()
                .iter()
                .map(|f| format!("{}", f.data_type()))
                .collect();
            (names, types)
        },
    );

    let mut rows = Vec::new();
    for batch in batches {
        let columns: Vec<Vec<serde_json::Value>> = (0..batch.num_columns())
            .map(|col_idx| column_to_json_values(batch.column(col_idx)))
            .collect();
        for row_idx in 0..batch.num_rows() {
            let row: Vec<serde_json::Value> =
                columns.iter().map(|col| col[row_idx].clone()).collect();
            rows.push(row);
        }
    }

    QueryResponse {
        result_table: ResultTable {
            data_schema: DataSchema {
                column_names,
                column_data_types,
            },
            rows,
        },
        query_stats: None,
    }
}

/// Convert a signed integer column to JSON values (one downcast for the whole column).
fn signed_int_column_to_json(col: &dyn Array) -> Vec<serde_json::Value> {
    let len = col.len();
    match col.data_type() {
        DataType::Int8 => {
            let arr = col
                .as_any()
                .downcast_ref::<Int8Array>()
                .expect("data_type matched Int8");
            (0..len)
                .map(|i| {
                    if col.is_null(i) {
                        serde_json::Value::Null
                    } else {
                        serde_json::Value::from(arr.value(i))
                    }
                })
                .collect()
        }
        DataType::Int16 => {
            let arr = col
                .as_any()
                .downcast_ref::<Int16Array>()
                .expect("data_type matched Int16");
            (0..len)
                .map(|i| {
                    if col.is_null(i) {
                        serde_json::Value::Null
                    } else {
                        serde_json::Value::from(arr.value(i))
                    }
                })
                .collect()
        }
        DataType::Int32 => {
            let arr = col
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("data_type matched Int32");
            (0..len)
                .map(|i| {
                    if col.is_null(i) {
                        serde_json::Value::Null
                    } else {
                        serde_json::Value::from(arr.value(i))
                    }
                })
                .collect()
        }
        DataType::Int64 => {
            let arr = col
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("data_type matched Int64");
            (0..len)
                .map(|i| {
                    if col.is_null(i) {
                        serde_json::Value::Null
                    } else {
                        serde_json::Value::from(arr.value(i))
                    }
                })
                .collect()
        }
        _ => unreachable!("signed_int_column_to_json called with non-signed-integer type"),
    }
}

/// Convert an unsigned integer column to JSON values (one downcast for the whole column).
fn unsigned_int_column_to_json(col: &dyn Array) -> Vec<serde_json::Value> {
    let len = col.len();
    match col.data_type() {
        DataType::UInt8 => {
            let arr = col
                .as_any()
                .downcast_ref::<UInt8Array>()
                .expect("data_type matched UInt8");
            (0..len)
                .map(|i| {
                    if col.is_null(i) {
                        serde_json::Value::Null
                    } else {
                        serde_json::Value::from(arr.value(i))
                    }
                })
                .collect()
        }
        DataType::UInt16 => {
            let arr = col
                .as_any()
                .downcast_ref::<UInt16Array>()
                .expect("data_type matched UInt16");
            (0..len)
                .map(|i| {
                    if col.is_null(i) {
                        serde_json::Value::Null
                    } else {
                        serde_json::Value::from(arr.value(i))
                    }
                })
                .collect()
        }
        DataType::UInt32 => {
            let arr = col
                .as_any()
                .downcast_ref::<UInt32Array>()
                .expect("data_type matched UInt32");
            (0..len)
                .map(|i| {
                    if col.is_null(i) {
                        serde_json::Value::Null
                    } else {
                        serde_json::Value::from(arr.value(i))
                    }
                })
                .collect()
        }
        DataType::UInt64 => {
            let arr = col
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("data_type matched UInt64");
            (0..len)
                .map(|i| {
                    if col.is_null(i) {
                        serde_json::Value::Null
                    } else {
                        serde_json::Value::from(arr.value(i))
                    }
                })
                .collect()
        }
        _ => unreachable!("unsigned_int_column_to_json called with non-unsigned-integer type"),
    }
}

/// Convert an unsupported column type to JSON by attempting a Utf8 cast,
/// falling back to a type-name placeholder on failure.
fn fallback_column_to_json(col: &dyn Array) -> Vec<serde_json::Value> {
    let len = col.len();
    datafusion::arrow::compute::cast(col, &DataType::Utf8).map_or_else(
        |_| {
            (0..len)
                .map(|i| {
                    if col.is_null(i) {
                        serde_json::Value::Null
                    } else {
                        serde_json::Value::String(format!("<{}>", col.data_type()))
                    }
                })
                .collect()
        },
        |casted| {
            let arr = array::cast::as_string_array(&casted);
            (0..len)
                .map(|i| {
                    if col.is_null(i) {
                        serde_json::Value::Null
                    } else {
                        serde_json::Value::String(arr.value(i).to_owned())
                    }
                })
                .collect()
        },
    )
}

/// Convert an entire Arrow column to a Vec of JSON values. Downcasts once per column
/// and iterates all rows, following the columnar-first pattern.
#[allow(clippy::too_many_lines)]
fn column_to_json_values(col: &dyn Array) -> Vec<serde_json::Value> {
    let len = col.len();
    match col.data_type() {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            signed_int_column_to_json(col)
        }
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            unsigned_int_column_to_json(col)
        }
        DataType::Float32 => {
            let arr = col
                .as_any()
                .downcast_ref::<Float32Array>()
                .expect("data_type matched Float32");
            (0..len)
                .map(|i| {
                    if col.is_null(i) {
                        serde_json::Value::Null
                    } else {
                        serde_json::json!(arr.value(i))
                    }
                })
                .collect()
        }
        DataType::Float64 => {
            let arr = col
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("data_type matched Float64");
            (0..len)
                .map(|i| {
                    if col.is_null(i) {
                        serde_json::Value::Null
                    } else {
                        serde_json::json!(arr.value(i))
                    }
                })
                .collect()
        }
        DataType::Utf8 => {
            let arr = col
                .as_any()
                .downcast_ref::<array::StringArray>()
                .expect("data_type matched Utf8");
            (0..len)
                .map(|i| {
                    if col.is_null(i) {
                        serde_json::Value::Null
                    } else {
                        serde_json::Value::from(arr.value(i))
                    }
                })
                .collect()
        }
        DataType::LargeUtf8 => {
            let arr = col
                .as_any()
                .downcast_ref::<array::LargeStringArray>()
                .expect("data_type matched LargeUtf8");
            (0..len)
                .map(|i| {
                    if col.is_null(i) {
                        serde_json::Value::Null
                    } else {
                        serde_json::Value::from(arr.value(i))
                    }
                })
                .collect()
        }
        DataType::Boolean => {
            let arr = col
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("data_type matched Boolean");
            (0..len)
                .map(|i| {
                    if col.is_null(i) {
                        serde_json::Value::Null
                    } else {
                        serde_json::Value::from(arr.value(i))
                    }
                })
                .collect()
        }
        DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Millisecond, _) => {
            let arr = col
                .as_any()
                .downcast_ref::<datafusion::arrow::array::TimestampMillisecondArray>()
                .expect("data_type matched Timestamp(Millisecond)");
            (0..len)
                .map(|i| {
                    if col.is_null(i) {
                        serde_json::Value::Null
                    } else {
                        let ms = arr.value(i);
                        let secs = ms.div_euclid(1000);
                        #[expect(
                            clippy::cast_possible_truncation,
                            reason = "rem_euclid(1000) is always 0..=999, fits in u32"
                        )]
                        let nanos = (ms.rem_euclid(1000) as u32) * 1_000_000;
                        chrono::DateTime::from_timestamp(secs, nanos).map_or_else(
                            || serde_json::Value::from(ms),
                            |dt| {
                                serde_json::Value::from(
                                    dt.naive_utc().format("%Y-%m-%d %H:%M:%S%.3f").to_string(),
                                )
                            },
                        )
                    }
                })
                .collect()
        }
        DataType::List(field) if field.data_type() == &DataType::Utf8 => {
            let lists = array::cast::as_list_array(col);
            (0..len)
                .map(|row| {
                    if lists.is_null(row) {
                        return serde_json::Value::Null;
                    }
                    // Arrow slicing shares the child buffers; only the response's
                    // JSON strings and array are materialized, never an intermediate
                    // display string or a copy of the complete child column.
                    let child = lists.value(row);
                    let strings = array::cast::as_string_array(child.as_ref());
                    serde_json::Value::Array(
                        strings
                            .iter()
                            .map(|value| {
                                value.map_or(serde_json::Value::Null, serde_json::Value::from)
                            })
                            .collect(),
                    )
                })
                .collect()
        }
        DataType::Null => vec![serde_json::Value::Null; len],
        _ => fallback_column_to_json(col),
    }
}

#[derive(Debug, Serialize)]
struct HealthResponse {
    version: &'static str,
    image_tag: &'static str,
    status: String,
    uptime_seconds: u64,
    tables: usize,
    total_segments: usize,
    ingestion: HashMap<String, TableHealth>,
    background_tasks: HashMap<String, BackgroundTaskHealth>,
    /// Per-table recovery status during the startup recovery window (FLA-121).
    /// Empty once all tables are recovered.
    recovery: HashMap<String, RecoveryStatus>,
}

async fn health_check(
    State(state): State<AppState>,
) -> Result<Json<HealthResponse>, (StatusCode, Json<serde_json::Value>)> {
    // /health is a liveness probe and MUST stay responsive even when the
    // catalog write lock is contended (flush). Blocking on
    // `catalog.read()` would queue this handler behind a pending writer, so a
    // slow query holding read locks could wedge /health entirely (FLA-108
    // bug #3). Use a bounded non-blocking `try_read` instead: the segment count
    // is best-effort (`None` when momentarily contended), liveness never blocks.
    let segment_counts = read_segment_counts_nonblocking(&state.catalog);
    let (tables, total_segments) = segment_counts.unwrap_or((0, 0));

    let ingestion = state.ingestion_health.read().map_err(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": "health registry lock poisoned"})),
        )
    })?;
    let ingestion_snapshot = ingestion.clone();
    drop(ingestion);

    let task_health = state.task_health.read().map_err(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": "task health registry lock poisoned"})),
        )
    })?;
    let task_health_snapshot = task_health.clone();
    drop(task_health);

    // Snapshot the recovery registry non-blocking — /health must never wedge
    // behind the recovery writer. `None` (contended/poisoned) is treated as an
    // empty snapshot so liveness still responds (FLA-121).
    let recovery_snapshot =
        rust_olap::health::snapshot_nonblocking(&state.recovery).unwrap_or_default();

    // Derive overall status: "degraded" if any table is still recovering or
    // unavailable, any
    // ingestion has an error, OR any background task has panicked/errored;
    // "healthy" otherwise.
    let has_recovering = recovery_snapshot
        .values()
        .any(|s| matches!(s, RecoveryStatus::Recovering | RecoveryStatus::Unavailable));
    let has_ingestion_error = ingestion_snapshot.values().any(|h| h.status == "error");
    let has_task_error = task_health_snapshot
        .values()
        .any(|h| h.status == "panicked" || h.status == "error");
    let status = if has_recovering || has_ingestion_error || has_task_error {
        "degraded".to_owned()
    } else {
        "healthy".to_owned()
    };

    Ok(Json(HealthResponse {
        version: env!("CARGO_PKG_VERSION"),
        // Image builds set this at application compile time, after dependency cooking.
        image_tag: option_env!("FLAREDB_IMAGE_TAG").unwrap_or("dev"),
        status,
        uptime_seconds: state.start_time.elapsed().as_secs(),
        tables,
        total_segments,
        ingestion: ingestion_snapshot,
        background_tasks: task_health_snapshot,
        recovery: recovery_snapshot,
    }))
}

/// Best-effort `(table_count, total_segment_count)` from the catalog without
/// ever blocking on the lock.
///
/// Tries `try_read` a few times with tiny pauses (writers hold the catalog only
/// briefly), returning `None` if the lock stays contended. This keeps /health
/// non-blocking — a liveness probe must not queue behind a pending writer.
fn read_segment_counts_nonblocking(catalog: &Arc<RwLock<Catalog>>) -> Option<(usize, usize)> {
    for _ in 0..8 {
        match catalog.try_read() {
            Ok(cat) => {
                let table_names = cat.list_tables();
                let total_segments: usize = table_names
                    .iter()
                    .filter_map(|name| cat.get_table(name))
                    .map(|t| t.segments().len())
                    .sum();
                return Some((table_names.len(), total_segments));
            }
            Err(std::sync::TryLockError::WouldBlock) => {
                std::thread::sleep(Duration::from_millis(2));
            }
            // A poisoned lock is a real fault, not contention — give up.
            Err(std::sync::TryLockError::Poisoned(_)) => return None,
        }
    }
    None
}

async fn metrics_handler(State(state): State<AppState>) -> impl IntoResponse {
    state.metrics_handle.as_ref().map_or_else(
        || {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "metrics not initialized".to_owned(),
            )
        },
        |handle| (StatusCode::OK, handle.render()),
    )
}

async fn query_sql(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
    Json(req): Json<SqlRequest>,
) -> impl IntoResponse {
    let include_stats = headers
        .get("X-Include-Stats")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));

    let start = Instant::now();
    let (result, path_label, captured_stats) = rust_olap::query_exec::QUERY_STATS
        .scope(rust_olap::query_exec::QueryStatsSlot::default(), async {
            let r = match rust_olap::managed_query::ManagedQuery::begin(
                &state.ctx,
                Some(state.query_timeout),
            )
            .await
            {
                Ok(query) => match query
                    .lifetime
                    .run(execute_query(&query.ctx, &req.sql))
                    .await
                {
                    Ok(result) => result,
                    Err(error) => Err(lifetime_query_error(error, state.query_timeout)),
                },
                Err(error) => match error.downcast::<rust_olap::read_lifetime::ReadLifetimeError>()
                {
                    Ok(error) => Err(lifetime_query_error(error, state.query_timeout)),
                    Err(error) => Err(QueryError::Planning(
                        datafusion::common::DataFusionError::External(error.into()),
                    )),
                },
            };
            let captured = match rust_olap::query_exec::QUERY_STATS
                .with(rust_olap::query_exec::QueryStatsSlot::snapshot)
            {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    return (
                        Err(QueryError::Execution(error)),
                        "DATAFUSION".to_owned(),
                        None,
                    );
                }
            };
            let path = captured
                .as_ref()
                .map_or_else(|| "DATAFUSION".to_owned(), |s| s.path.clone());
            (r, path, captured)
        })
        .await;
    let elapsed = start.elapsed();
    metrics::histogram!("flaredb_query_duration_seconds", "path" => path_label)
        .record(elapsed.as_secs_f64());

    match result {
        Ok(mut response) => {
            if include_stats {
                let mut qs = captured_stats.unwrap_or_else(|| rust_olap::query_exec::QueryStats {
                    elapsed_ms: 0,
                    path: "DATAFUSION".to_owned(),
                    segments_total: 0,
                    segments_indexed: 0,
                    rows_scanned: 0,
                });
                qs.elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
                response.query_stats = Some(qs);
            }
            (StatusCode::OK, Json(response)).into_response()
        }
        Err(QueryError::Planning(e)) => {
            tracing::warn!(sql = %req.sql, error = %e, "SQL planning failed");
            (
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: format!("SQL planning failed: {e}"),
                }),
            )
                .into_response()
        }
        Err(QueryError::Execution(e)) => {
            // Surface execution failures at ERROR with the SQL + underlying cause
            // — these are the 500s. Before FLA-117 this arm was silent, so a
            // Parquet range/decode fault produced an opaque
            // 500 with no server-side breadcrumb.
            tracing::error!(sql = %req.sql, error = %e, "SQL execution failed (HTTP 500)");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorResponse {
                    error: format!("SQL execution failed: {e}"),
                }),
            )
                .into_response()
        }
        Err(QueryError::Timeout(d)) => {
            tracing::warn!(sql = %req.sql, timeout_s = d.as_secs(), "SQL query timed out (HTTP 408)");
            (
                StatusCode::REQUEST_TIMEOUT,
                Json(ErrorResponse {
                    error: format!("query timed out after {}s", d.as_secs()),
                }),
            )
                .into_response()
        }
    }
}

/// Only a real deadline expiry is a timeout. Every other reader-lifetime failure
/// (an unusable clock, a cancelled or missing lifetime) is a server fault and keeps
/// its own message, instead of being reported to the client as a 30s timeout.
fn lifetime_query_error(
    error: rust_olap::read_lifetime::ReadLifetimeError,
    timeout: Duration,
) -> QueryError {
    use rust_olap::read_lifetime::ReadLifetimeError;
    match error {
        ReadLifetimeError::DeadlineExceeded => QueryError::Timeout(timeout),
        other => QueryError::Execution(datafusion::error::DataFusionError::External(Box::new(
            other,
        ))),
    }
}

async fn execute_query(ctx: &SessionContext, sql: &str) -> Result<QueryResponse, QueryError> {
    let t_parse = Instant::now();
    let df = ctx.sql(sql).await.map_err(QueryError::Planning)?;
    let sql_parse_us = t_parse.elapsed().as_micros();

    let t_physical = Instant::now();
    let physical_plan = df
        .create_physical_plan()
        .await
        .map_err(QueryError::Planning)?;
    let physical_plan_us = t_physical.elapsed().as_micros();

    let t_execute = Instant::now();
    let task_ctx = ctx.task_ctx();
    let batches = datafusion::physical_plan::collect(physical_plan, task_ctx)
        .await
        .map_err(QueryError::Execution)?;
    let execute_us = t_execute.elapsed().as_micros();

    tracing::debug!(
        target: "query_profile",
        sql_parse_us,
        physical_plan_us,
        execute_us,
        "query phases",
    );

    Ok(record_batches_to_response(&batches))
}

pub fn create_router(state: AppState) -> Router {
    Router::new()
        .route("/query/sql", post(query_sql))
        .route("/health", get(health_check))
        .route("/metrics", get(metrics_handler))
        .with_state(state)
}

pub async fn start_http_server(addr: SocketAddr, state: AppState) -> Result<()> {
    let router = create_router(state);
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("failed to bind HTTP server to {addr}"))?;
    println!("HTTP server listening on {addr}");
    axum::serve(listener, router)
        .await
        .context("HTTP server error")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use datafusion::arrow::array::{BooleanArray, Float64Array, Int64Array, NullArray};
    use datafusion::arrow::datatypes::{Field, Schema};
    use tower::ServiceExt;

    /// Create a minimal `AppState` with an empty catalog for tests that only
    /// need a `SessionContext` (e.g. SQL query tests).
    fn test_state_with_ctx(ctx: SessionContext) -> AppState {
        let tmp = tempfile::TempDir::new().expect("create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("load empty catalog");
        AppState {
            ctx,
            catalog: Arc::new(RwLock::new(catalog)),
            start_time: Instant::now(),
            ingestion_health: Arc::new(RwLock::new(HashMap::new())),
            task_health: Arc::new(RwLock::new(HashMap::new())),
            recovery: rust_olap::health::new_recovery_registry(),
            query_timeout: Duration::from_secs(30),
            metrics_handle: None,
        }
    }

    fn build_test_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("score", DataType::Float64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("active", DataType::Boolean, true),
            Field::new("empty", DataType::Null, true),
        ]));

        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Float64Array::from(vec![9.5, 8.0, 7.25])),
                Arc::new(array::StringArray::from(vec![
                    Some("alice"),
                    None,
                    Some("charlie"),
                ])),
                Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
                Arc::new(NullArray::new(3)),
            ],
        )
        .expect("valid test batch")
    }

    #[test]
    fn arrow_to_json_conversion() {
        let batch = build_test_batch();
        let response = record_batches_to_response(&[batch]);
        let table = &response.result_table;

        assert_eq!(
            table.data_schema.column_names,
            vec!["id", "score", "name", "active", "empty"],
            "column names should match schema"
        );
        assert_eq!(
            table.data_schema.column_data_types,
            vec!["Int64", "Float64", "Utf8", "Boolean", "Null"],
            "column data types should match schema"
        );
        assert_eq!(table.rows.len(), 3, "should have 3 rows");

        // Row 0: 1, 9.5, "alice", true, null
        assert_eq!(table.rows[0][0], serde_json::json!(1));
        assert_eq!(table.rows[0][1], serde_json::json!(9.5));
        assert_eq!(table.rows[0][2], serde_json::json!("alice"));
        assert_eq!(table.rows[0][3], serde_json::json!(true));
        assert_eq!(table.rows[0][4], serde_json::Value::Null);

        // Row 1: 2, 8.0, null, false, null
        assert_eq!(table.rows[1][0], serde_json::json!(2));
        assert_eq!(table.rows[1][1], serde_json::json!(8.0));
        assert_eq!(table.rows[1][2], serde_json::Value::Null);
        assert_eq!(table.rows[1][3], serde_json::json!(false));
        assert_eq!(table.rows[1][4], serde_json::Value::Null);

        // Row 2: 3, 7.25, "charlie", null, null
        assert_eq!(table.rows[2][0], serde_json::json!(3));
        assert_eq!(table.rows[2][1], serde_json::json!(7.25));
        assert_eq!(table.rows[2][2], serde_json::json!("charlie"));
        assert_eq!(table.rows[2][3], serde_json::Value::Null);
        assert_eq!(table.rows[2][4], serde_json::Value::Null);
    }

    #[tokio::test]
    async fn native_string_lists_preserve_typed_http_json() {
        use datafusion::arrow::array::builder::{ListBuilder, StringBuilder};

        let mut lists = ListBuilder::new(StringBuilder::new());
        lists.values().append_value("discarded prefix");
        lists.append(true);
        for value in ["a,b", "quote\"", "slash\\", "☃", "", "null"] {
            lists.values().append_value(value);
        }
        lists.values().append_null();
        lists.append(true);
        lists.append(true);
        // A null parent may still own child values; these must never leak.
        lists.values().append_value("hidden by null parent");
        lists.append(false);
        lists.values().append_value("tail");
        lists.append(true);
        let lists = lists.finish().slice(1, 4);
        let batch = RecordBatch::try_from_iter([("rankings", Arc::new(lists) as array::ArrayRef)])
            .expect("valid sliced list batch");
        let ctx = SessionContext::new();
        ctx.register_batch("native_lists", batch)
            .expect("register native lists");
        let router = create_router(test_state_with_ctx(ctx));
        let request = Request::builder()
            .method("POST")
            .uri("/query/sql")
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::to_vec(&serde_json::json!({
                    "sql": "SELECT rankings FROM native_lists"
                }))
                .expect("serialize query"),
            ))
            .expect("build request");
        let response = router.oneshot(request).await.expect("HTTP response");
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read HTTP bytes");
        let raw: serde_json::Value = serde_json::from_slice(&bytes).expect("JSON response");
        assert_eq!(
            raw["result_table"]["rows"],
            serde_json::json!([
                [["a,b", "quote\"", "slash\\", "☃", "", "null", null]],
                [[]],
                [null],
                [["tail"]]
            ])
        );
    }

    #[test]
    fn arrow_to_json_empty_batches() {
        let response = record_batches_to_response(&[]);
        let table = &response.result_table;

        assert!(
            table.data_schema.column_names.is_empty(),
            "empty batches should produce no column names"
        );
        assert!(
            table.rows.is_empty(),
            "empty batches should produce no rows"
        );
    }

    #[tokio::test]
    async fn handler_executes_sql_and_returns_result() {
        let ctx = SessionContext::new();
        let router = create_router(test_state_with_ctx(ctx));

        let body = serde_json::json!({ "sql": "SELECT 1 AS num, 'hello' AS greeting" });
        let request = Request::builder()
            .method("POST")
            .uri("/query/sql")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&body).expect("serialize")))
            .expect("build request");

        let response = router.oneshot(request).await.expect("oneshot should work");

        assert_eq!(
            response.status(),
            StatusCode::OK,
            "valid SQL should return 200"
        );

        let body_bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let query_response: QueryResponse =
            serde_json::from_slice(&body_bytes).expect("deserialize QueryResponse");

        assert_eq!(
            query_response.result_table.data_schema.column_names,
            vec!["num", "greeting"]
        );
        assert_eq!(query_response.result_table.rows.len(), 1);
        assert_eq!(query_response.result_table.rows[0][0], serde_json::json!(1));
        assert_eq!(
            query_response.result_table.rows[0][1],
            serde_json::json!("hello")
        );
    }

    #[tokio::test]
    async fn handler_returns_400_for_invalid_sql() {
        let ctx = SessionContext::new();
        let router = create_router(test_state_with_ctx(ctx));

        let body = serde_json::json!({ "sql": "SELECT FROM WHERE INVALID" });
        let request = Request::builder()
            .method("POST")
            .uri("/query/sql")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&body).expect("serialize")))
            .expect("build request");

        let response = router.oneshot(request).await.expect("oneshot should work");

        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "invalid SQL should return 400"
        );

        let body_bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let error_response: ErrorResponse =
            serde_json::from_slice(&body_bytes).expect("deserialize ErrorResponse");
        assert!(
            !error_response.error.is_empty(),
            "error message should not be empty"
        );
    }

    #[tokio::test]
    async fn handler_returns_400_for_malformed_json() {
        let ctx = SessionContext::new();
        let router = create_router(test_state_with_ctx(ctx));

        let request = Request::builder()
            .method("POST")
            .uri("/query/sql")
            .header("content-type", "application/json")
            .body(Body::from("this is not json"))
            .expect("build request");

        let response = router.oneshot(request).await.expect("oneshot should work");

        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "malformed JSON should return 400 (axum 0.8 Json extractor rejection)"
        );
    }

    #[tokio::test]
    async fn http_query_information_schema_tables() {
        use datafusion::arrow::datatypes::{Field, Schema};
        use rust_olap::query_exec::SegmentQueryPlanner;
        use rust_olap::schema_provider::OlapSchema;
        use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};

        let tmp = tempfile::TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));

        let mut catalog = Catalog::load(&data_dir).expect("load catalog");
        catalog
            .create_table("http_test_table", schema)
            .expect("create table");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let inverted_cache = Arc::new(rust_olap::index_cache::InvertedIndexCache::new(
            256 * 1024 * 1024,
        ));
        let bloom_cache = Arc::new(rust_olap::index_cache::BloomFilterCache::new(
            64 * 1024 * 1024,
        ));
        let olap_schema = OlapSchema::new(
            Arc::clone(&catalog_arc),
            Arc::clone(&inverted_cache),
            Arc::clone(&bloom_cache),
            None,
            Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        );

        let optimizer = StarTreeOptimizer::new(Arc::clone(&catalog_arc));
        let sink = Arc::new(
            rust_olap::iceberg_sink::IcebergSink::open_writer_warehouse(
                &data_dir, None, "flaredb", None,
            )
            .await
            .expect("open sink"),
        );
        let planner = SegmentQueryPlanner::new(
            Arc::clone(&catalog_arc),
            data_dir.clone(),
            Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(
                256 * 1024 * 1024,
            )),
            Some(Arc::clone(&inverted_cache)),
            Some(Arc::clone(&bloom_cache)),
            None,
            Arc::clone(&sink),
        );
        let query_planner = StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(planner)],
        };
        let ctx = rust_olap::session::build_session(rust_olap::session::SessionParts::new(
            optimizer,
            query_planner,
            sink,
        ))
        .expect("build FlareDB session");
        ctx.catalog("datafusion")
            .expect("default catalog")
            .register_schema("public", Arc::new(olap_schema))
            .expect("register schema");

        let state = AppState {
            ctx,
            catalog: catalog_arc,
            start_time: Instant::now(),
            ingestion_health: Arc::new(RwLock::new(HashMap::new())),
            task_health: Arc::new(RwLock::new(HashMap::new())),
            recovery: rust_olap::health::new_recovery_registry(),
            query_timeout: Duration::from_secs(30),
            metrics_handle: None,
        };
        let router = create_router(state);

        let body = serde_json::json!({
            "sql": "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'"
        });
        let request = Request::builder()
            .method("POST")
            .uri("/query/sql")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&body).expect("serialize")))
            .expect("build request");

        let response = router.oneshot(request).await.expect("oneshot should work");

        assert_eq!(
            response.status(),
            StatusCode::OK,
            "information_schema query should return 200"
        );

        let body_bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let query_response: QueryResponse =
            serde_json::from_slice(&body_bytes).expect("deserialize QueryResponse");

        assert_eq!(
            query_response.result_table.data_schema.column_names,
            vec!["table_name"],
            "should return table_name column"
        );

        let table_names: Vec<&str> = query_response
            .result_table
            .rows
            .iter()
            .filter_map(|row| row.first().and_then(|v| v.as_str()))
            .collect();
        assert!(
            table_names.contains(&"http_test_table"),
            "should contain 'http_test_table' in results, got: {table_names:?}"
        );
    }

    #[tokio::test]
    async fn health_endpoint_returns_status() {
        let router = create_router(test_state_with_ctx(SessionContext::new()));

        let response = router
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/health")
                    .body(Body::empty())
                    .expect("build request"),
            )
            .await
            .expect("oneshot should work");

        assert_eq!(
            response.status(),
            StatusCode::OK,
            "health endpoint should return 200"
        );

        let body_bytes = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .expect("read body");
        let health: serde_json::Value =
            serde_json::from_slice(&body_bytes).expect("deserialize health response");

        assert_eq!(health["status"], "healthy", "status should be 'healthy'");
        assert!(
            health["uptime_seconds"].as_u64().is_some(),
            "uptime_seconds should be a valid u64"
        );
        assert!(
            health["tables"].as_u64().is_some(),
            "tables should be a valid number"
        );
        assert!(
            health["total_segments"].as_u64().is_some(),
            "total_segments should be a valid number"
        );
        assert!(
            health["ingestion"].is_object(),
            "ingestion should be a JSON object"
        );
        assert!(
            health["background_tasks"].is_object(),
            "background_tasks should be a JSON object"
        );
    }

    #[tokio::test]
    async fn query_timeout_returns_408() {
        let ctx = SessionContext::new();
        let state = AppState {
            query_timeout: Duration::from_nanos(1),
            ..test_state_with_ctx(ctx)
        };
        let router = create_router(state);

        // generate_series produces enough work that 1ns is guaranteed to elapse.
        let body = serde_json::json!({
            "sql": "SELECT COUNT(*) FROM generate_series(1, 10000000)"
        });
        let request = Request::builder()
            .method("POST")
            .uri("/query/sql")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&body).expect("serialize")))
            .expect("build request");

        let response = router.oneshot(request).await.expect("oneshot should work");

        assert_eq!(
            response.status(),
            StatusCode::REQUEST_TIMEOUT,
            "timed-out query should return 408"
        );

        let body_bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let error_response: ErrorResponse =
            serde_json::from_slice(&body_bytes).expect("deserialize ErrorResponse");
        assert!(
            error_response.error.contains("timed out"),
            "error message should mention timeout, got: {}",
            error_response.error
        );
    }

    #[tokio::test]
    async fn query_completes_within_timeout() {
        let ctx = SessionContext::new();
        let router = create_router(test_state_with_ctx(ctx));

        let body = serde_json::json!({ "sql": "SELECT 1 AS num" });
        let request = Request::builder()
            .method("POST")
            .uri("/query/sql")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&body).expect("serialize")))
            .expect("build request");

        let response = router.oneshot(request).await.expect("oneshot should work");

        assert_eq!(
            response.status(),
            StatusCode::OK,
            "fast query should complete within default 30s timeout"
        );
    }

    #[tokio::test]
    async fn health_endpoint_reports_degraded_on_error() {
        let state = test_state_with_ctx(SessionContext::new());

        // Insert a table health entry with error status.
        {
            let mut registry = state.ingestion_health.write().expect("write lock");
            registry.insert(
                "broken_table".to_owned(),
                TableHealth {
                    status: "error".to_owned(),
                    last_flush_at: None,
                    flush_count: 0,
                    latest_offset: None,
                    partition: Some(0),
                    error: Some("disk full".to_owned()),
                },
            );
        }

        let router = create_router(state);

        let response = router
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/health")
                    .body(Body::empty())
                    .expect("build request"),
            )
            .await
            .expect("oneshot should work");

        assert_eq!(
            response.status(),
            StatusCode::OK,
            "health endpoint should return 200 even when degraded"
        );

        let body_bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .expect("read body");
        let health: serde_json::Value =
            serde_json::from_slice(&body_bytes).expect("deserialize health response");

        assert_eq!(
            health["status"], "degraded",
            "status should be 'degraded' when a table has error status"
        );
        assert!(
            health["ingestion"]["broken_table"].is_object(),
            "ingestion should contain the broken_table entry"
        );
        assert_eq!(
            health["ingestion"]["broken_table"]["status"], "error",
            "broken_table status should be 'error'"
        );
        assert_eq!(
            health["ingestion"]["broken_table"]["error"], "disk full",
            "error message should be present"
        );
    }

    #[tokio::test]
    async fn health_endpoint_reports_degraded_on_task_panic() {
        let state = test_state_with_ctx(SessionContext::new());

        // Insert a background task health entry with panicked status.
        {
            let mut registry = state.task_health.write().expect("write lock");
            registry.insert(
                "indexer".to_owned(),
                BackgroundTaskHealth {
                    name: "indexer".to_owned(),
                    status: "panicked".to_owned(),
                    error: Some("task panicked: thread panic".to_owned()),
                },
            );
        }

        let router = create_router(state);

        let response = router
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/health")
                    .body(Body::empty())
                    .expect("build request"),
            )
            .await
            .expect("oneshot should work");

        assert_eq!(
            response.status(),
            StatusCode::OK,
            "health endpoint should return 200 even when degraded"
        );

        let body_bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .expect("read body");
        let health: serde_json::Value =
            serde_json::from_slice(&body_bytes).expect("deserialize health response");

        assert_eq!(
            health["status"], "degraded",
            "status should be 'degraded' when a background task has panicked"
        );
        assert!(
            health["background_tasks"]["indexer"].is_object(),
            "background_tasks should contain the indexer entry"
        );
        assert_eq!(
            health["background_tasks"]["indexer"]["status"], "panicked",
            "indexer status should be 'panicked'"
        );
        assert_eq!(
            health["background_tasks"]["indexer"]["error"], "task panicked: thread panic",
            "error message should be present"
        );
    }

    #[tokio::test]
    async fn health_endpoint_shows_running_tasks() {
        let state = test_state_with_ctx(SessionContext::new());

        // Insert a running background task.
        {
            let mut registry = state.task_health.write().expect("write lock");
            registry.insert(
                "indexer".to_owned(),
                BackgroundTaskHealth {
                    name: "indexer".to_owned(),
                    status: "running".to_owned(),
                    error: None,
                },
            );
        }

        let router = create_router(state);

        let response = router
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/health")
                    .body(Body::empty())
                    .expect("build request"),
            )
            .await
            .expect("oneshot should work");

        let body_bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .expect("read body");
        let health: serde_json::Value =
            serde_json::from_slice(&body_bytes).expect("deserialize health response");

        assert_eq!(
            health["status"], "healthy",
            "status should be 'healthy' when all tasks are running"
        );
        assert_eq!(
            health["background_tasks"]["indexer"]["status"], "running",
            "indexer status should be 'running'"
        );
        assert!(
            health["background_tasks"]["indexer"]["error"].is_null(),
            "error should be absent for running task"
        );
    }

    #[tokio::test]
    async fn metrics_endpoint_returns_503_when_no_handle() {
        let router = create_router(test_state_with_ctx(SessionContext::new()));

        let response = router
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/metrics")
                    .body(Body::empty())
                    .expect("build request"),
            )
            .await
            .expect("oneshot should work");

        assert_eq!(
            response.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "metrics endpoint should return 503 when no handle is configured"
        );

        let body_bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .expect("read body");
        let body_str = String::from_utf8(body_bytes.to_vec()).expect("valid utf8");
        assert_eq!(
            body_str, "metrics not initialized",
            "body should indicate metrics are not initialized"
        );
    }

    #[tokio::test]
    async fn metrics_endpoint_returns_200_with_handle() {
        use metrics::Recorder;

        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();

        let key = metrics::Key::from_parts("flaredb_test_counter", vec![]);
        let metadata = metrics::Metadata::new(module_path!(), metrics::Level::INFO, None);
        recorder.register_counter(&key, &metadata).increment(1);

        let mut state = test_state_with_ctx(SessionContext::new());
        state.metrics_handle = Some(handle);
        let router = create_router(state);

        let response = router
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/metrics")
                    .body(Body::empty())
                    .expect("build request"),
            )
            .await
            .expect("oneshot should work");

        assert_eq!(
            response.status(),
            StatusCode::OK,
            "metrics endpoint should return 200 when handle is configured"
        );

        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .expect("read body");
        let text = String::from_utf8_lossy(&body);
        assert!(
            text.contains("flaredb_test_counter"),
            "response should contain registered metric name, got: {text}"
        );
    }

    #[tokio::test]
    async fn include_stats_header_returns_datafusion_path_for_non_segment_queries() {
        let ctx = SessionContext::new();
        let router = create_router(test_state_with_ctx(ctx));

        let body = serde_json::json!({ "sql": "SELECT 1 AS num" });
        let request = Request::builder()
            .method("POST")
            .uri("/query/sql")
            .header("content-type", "application/json")
            .header("X-Include-Stats", "true")
            .body(Body::from(serde_json::to_vec(&body).expect("serialize")))
            .expect("build request");

        let response = router.oneshot(request).await.expect("oneshot should work");
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "valid SQL with X-Include-Stats should return 200"
        );

        let body_bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let json: serde_json::Value =
            serde_json::from_slice(&body_bytes).expect("deserialize response");

        assert!(
            json["result_table"].is_object(),
            "response should contain result_table"
        );
        // Non-segment queries (like SELECT 1) bypass SegmentQueryExec but
        // should still return stats with path="DATAFUSION" when the header
        // is present.
        let qs = json
            .get("query_stats")
            .expect("all queries with X-Include-Stats should return query_stats");
        assert_eq!(
            qs.get("path").and_then(|v| v.as_str()),
            Some("DATAFUSION"),
            "non-segment queries should report DATAFUSION path"
        );
        assert!(
            qs.get("elapsed_ms").is_some(),
            "query_stats should include elapsed_ms"
        );
    }

    #[tokio::test]
    async fn without_include_stats_header_omits_query_stats() {
        let ctx = SessionContext::new();
        let router = create_router(test_state_with_ctx(ctx));

        let body = serde_json::json!({ "sql": "SELECT 1 AS num" });
        let request = Request::builder()
            .method("POST")
            .uri("/query/sql")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&body).expect("serialize")))
            .expect("build request");

        let response = router.oneshot(request).await.expect("oneshot should work");
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "valid SQL without X-Include-Stats should return 200"
        );

        let body_bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let json: serde_json::Value =
            serde_json::from_slice(&body_bytes).expect("deserialize response");

        assert!(
            json["result_table"].is_object(),
            "response should contain result_table"
        );
        assert!(
            json.get("query_stats").is_none(),
            "response should NOT contain query_stats without the header, got: {json}"
        );
    }

    #[tokio::test]
    async fn stats_for_pure_datafusion_query_shows_datafusion_path() {
        // SELECT 1+1 goes through pure DataFusion — never SegmentQueryExec.
        // With X-Include-Stats the response must include fallback stats.
        let ctx = SessionContext::new();
        let router = create_router(test_state_with_ctx(ctx));

        let body = serde_json::json!({ "sql": "SELECT 1 + 1 AS two" });
        let request = Request::builder()
            .method("POST")
            .uri("/query/sql")
            .header("content-type", "application/json")
            .header("X-Include-Stats", "true")
            .body(Body::from(serde_json::to_vec(&body).expect("serialize")))
            .expect("build request");

        let response = router.oneshot(request).await.expect("oneshot should work");
        assert_eq!(response.status(), StatusCode::OK);

        let body_bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let json: serde_json::Value =
            serde_json::from_slice(&body_bytes).expect("deserialize response");

        let qs = json
            .get("query_stats")
            .expect("pure DataFusion query should return query_stats with header");

        assert_eq!(
            qs.get("path").and_then(|v| v.as_str()),
            Some("DATAFUSION"),
            "path should be DATAFUSION for non-segment queries"
        );
        assert!(
            qs.get("elapsed_ms").and_then(|v| v.as_u64()).is_some(),
            "elapsed_ms must be present and numeric"
        );
        assert_eq!(
            qs.get("segments_total").and_then(|v| v.as_u64()),
            Some(0),
            "segments_total should be 0 for pure DataFusion queries"
        );
        assert_eq!(
            qs.get("segments_indexed").and_then(|v| v.as_u64()),
            Some(0),
            "segments_indexed should be 0 for pure DataFusion queries"
        );
        assert_eq!(
            qs.get("rows_scanned").and_then(|v| v.as_u64()),
            Some(0),
            "rows_scanned should be 0 for pure DataFusion queries"
        );
    }

    #[test]
    fn only_deadline_expiry_is_reported_as_a_timeout() {
        use rust_olap::read_lifetime::ReadLifetimeError as E;
        let timeout = Duration::from_secs(30);
        assert!(matches!(
            lifetime_query_error(E::DeadlineExceeded, timeout),
            QueryError::Timeout(d) if d == timeout
        ));
        for error in [
            E::UnsupportedClock,
            E::ClockInvalid,
            E::Cancelled,
            E::MissingLifetime,
            E::InvalidTimeout,
        ] {
            let mapped = lifetime_query_error(error, timeout);
            assert!(matches!(mapped, QueryError::Execution(_)), "{error:?}");
            let message = mapped.to_string();
            assert!(message.contains(&error.to_string()), "{message}");
            assert!(!message.contains("timed out"), "{message}");
        }
    }
}
