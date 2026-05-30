use std::cell::RefCell;
use std::fmt;
use std::net::SocketAddr;

use anyhow::{Context, Result};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use datafusion::arrow::array::{
    self, Array, BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, RecordBatch, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use datafusion::arrow::datatypes::DataType;
use datafusion::prelude::SessionContext;
use rust_olap::query_exec::{QUERY_STATS, QueryStats};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize)]
pub struct SqlRequest {
    sql: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct QueryResponse {
    result_table: ResultTable,
    #[serde(skip_serializing_if = "Option::is_none")]
    query_stats: Option<QueryStats>,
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
}

impl fmt::Display for QueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Planning(e) => write!(f, "SQL planning failed: {e}"),
            Self::Execution(e) => write!(f, "SQL execution failed: {e}"),
        }
    }
}

pub fn record_batches_to_response(
    batches: &[RecordBatch],
    query_stats: Option<QueryStats>,
) -> QueryResponse {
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
        query_stats,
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
        DataType::Null => vec![serde_json::Value::Null; len],
        _ => fallback_column_to_json(col),
    }
}

async fn query_sql(
    State(ctx): State<SessionContext>,
    headers: HeaderMap,
    Json(req): Json<SqlRequest>,
) -> impl IntoResponse {
    let include_stats = headers
        .get("x-include-stats")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));

    let result = if include_stats {
        execute_query_with_stats(&ctx, &req.sql).await
    } else {
        execute_query(&ctx, &req.sql).await
    };

    match result {
        Ok(response) => (StatusCode::OK, Json(response)).into_response(),
        Err(QueryError::Planning(e)) => (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: format!("SQL planning failed: {e}"),
            }),
        )
            .into_response(),
        Err(QueryError::Execution(e)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("SQL execution failed: {e}"),
            }),
        )
            .into_response(),
    }
}

async fn execute_query(ctx: &SessionContext, sql: &str) -> Result<QueryResponse, QueryError> {
    let df = ctx.sql(sql).await.map_err(QueryError::Planning)?;
    let batches = df.collect().await.map_err(QueryError::Execution)?;
    Ok(record_batches_to_response(&batches, None))
}

/// Execute a query inside a [`QUERY_STATS`] task-local scope so that
/// [`SegmentQueryExec::execute()`] can deposit its stats for us to read.
async fn execute_query_with_stats(
    ctx: &SessionContext,
    sql: &str,
) -> Result<QueryResponse, QueryError> {
    let query_start = std::time::Instant::now();
    QUERY_STATS
        .scope(RefCell::new(None), async {
            let df = ctx.sql(sql).await.map_err(QueryError::Planning)?;
            let batches = df.collect().await.map_err(QueryError::Execution)?;
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            let stats = QUERY_STATS.with(|slot| slot.borrow_mut().take());
            let stats = Some(stats.unwrap_or_else(|| QueryStats {
                elapsed_ms: u64::try_from(query_start.elapsed().as_millis()).unwrap_or(u64::MAX),
                path: "DATASOURCE_SCAN".to_owned(),
                segments_total: 0,
                segments_indexed: 0,
                rows_scanned: rows,
            }));
            Ok(record_batches_to_response(&batches, stats))
        })
        .await
}

async fn index() -> axum::response::Html<&'static str> {
    axum::response::Html(
        r#"<!DOCTYPE html>
<html>
<head>
<title>FlareDB</title>
<style>
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', system-ui, sans-serif;
         background: #0a0a0a; color: #e0e0e0; padding: 2rem; }
  h1 { font-size: 1.5rem; margin-bottom: 1.5rem; color: #ff6b35; }
  h1 span { color: #666; font-weight: 400; font-size: 0.9rem; }
  textarea { width: 100%; height: 80px; background: #1a1a2e; color: #e0e0e0;
             border: 1px solid #333; border-radius: 6px; padding: 12px;
             font-family: 'JetBrains Mono', 'Fira Code', monospace; font-size: 14px;
             resize: vertical; }
  textarea:focus { outline: none; border-color: #ff6b35; }
  button { background: #ff6b35; color: #fff; border: none; padding: 8px 24px;
           border-radius: 6px; cursor: pointer; font-size: 14px; margin-top: 8px; }
  button:hover { background: #ff8c5a; }
  #result { margin-top: 1.5rem; overflow-x: auto; }
  table { border-collapse: collapse; width: 100%; font-size: 13px;
          font-family: 'JetBrains Mono', monospace; }
  th { background: #1a1a2e; padding: 8px 12px; text-align: left; border-bottom: 2px solid #ff6b35;
       color: #ff6b35; font-weight: 600; white-space: nowrap; }
  td { padding: 6px 12px; border-bottom: 1px solid #222; white-space: nowrap; }
  tr:hover td { background: #1a1a2e; }
  .meta { color: #666; font-size: 12px; margin-top: 8px; }
  .error { color: #ff4444; background: #2a1a1a; padding: 12px; border-radius: 6px;
           font-family: monospace; font-size: 13px; }
  .examples { margin-top: 2rem; }
  .examples h2 { font-size: 0.9rem; color: #666; margin-bottom: 0.5rem; }
  .examples code { display: block; background: #1a1a2e; padding: 8px 12px; margin: 4px 0;
                   border-radius: 4px; cursor: pointer; font-size: 12px; color: #aaa; }
  .examples code:hover { color: #ff6b35; border-left: 2px solid #ff6b35; }
</style>
</head>
<body>
<h1>FlareDB <span>columnar OLAP engine</span></h1>
<textarea id="sql" placeholder="SELECT COUNT(*) FROM events">SELECT tenant_id, COUNT(*) as events, DISTINCTCOUNTHLL(canonical_id) as unique_users FROM events GROUP BY tenant_id</textarea>
<button onclick="run()">Run Query</button>
<div id="result"></div>
<div class="examples">
  <h2>Events <span style="color:#666;font-weight:400">(star-tree indexed, append-only)</span></h2>
  <code onclick="q(this)">SELECT tenant_id, event_date, COUNT(*) as events FROM events GROUP BY tenant_id, event_date ORDER BY event_date DESC</code>
  <code onclick="q(this)">SELECT tenant_id, COUNT(*) as events, DISTINCTCOUNTHLL(canonical_id) as unique_users, DISTINCTCOUNTHLL(session_id) as unique_sessions FROM events GROUP BY tenant_id</code>
  <code onclick="q(this)">SELECT event_type, country, COUNT(*) as cnt FROM events WHERE tenant_id = 'acme-corp' GROUP BY event_type, country ORDER BY cnt DESC LIMIT 20</code>
  <code onclick="q(this)">SELECT country, COUNT(*) as events, DISTINCTCOUNTHLL(canonical_id) as users FROM events WHERE event_type = 'page_view' GROUP BY country ORDER BY events DESC</code>
  <h2>Sessions <span style="color:#666;font-weight:400">(star-tree indexed, append-only)</span></h2>
  <code onclick="q(this)">SELECT tenant_id, session_date, COUNT(*) as sessions, SUM(duration_sec) as total_sec, SUM(event_count) as total_events FROM sessions GROUP BY tenant_id, session_date ORDER BY session_date DESC</code>
  <code onclick="q(this)">SELECT country, device_type, COUNT(*) as sessions, SUM(event_count) as events FROM sessions WHERE tenant_id = 'globex-inc' GROUP BY country, device_type ORDER BY sessions DESC LIMIT 15</code>
  <h2>Profiles <span style="color:#666;font-weight:400">(upsert on tenant_id + canonical_id)</span></h2>
  <code onclick="q(this)">SELECT tenant_id, COUNT(*) as total_rows, COUNT(DISTINCT canonical_id) as unique_users FROM profiles GROUP BY tenant_id</code>
  <code onclick="q(this)">SELECT canonical_id, user_id, total_events, total_sessions, page_views, clicks, last_country, last_device FROM profiles WHERE tenant_id = 'acme-corp' ORDER BY total_events DESC LIMIT 10</code>
  <code onclick="q(this)">SELECT last_country, COUNT(*) as users, SUM(total_events) as events, SUM(total_sessions) as sessions FROM profiles WHERE tenant_id = 'globex-inc' GROUP BY last_country ORDER BY users DESC</code>
</div>
<script>
function q(el) { document.getElementById('sql').value = el.textContent; run(); }
async function run() {
  const sql = document.getElementById('sql').value.trim();
  if (!sql) return;
  const t0 = performance.now();
  try {
    const r = await fetch('/query/sql', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({sql})});
    const d = await r.json();
    const ms = (performance.now()-t0).toFixed(0);
    if (d.error) { document.getElementById('result').innerHTML = `<div class="error">${d.error}</div>`; return; }
    const cols = d.result_table.data_schema.column_names;
    const rows = d.result_table.rows;
    let h = `<table><tr>${cols.map(c=>`<th>${c}</th>`).join('')}</tr>`;
    rows.forEach(r => { h += `<tr>${r.map(v=>`<td>${v===null?'NULL':typeof v==='number'?v.toLocaleString():v}</td>`).join('')}</tr>`; });
    h += `</table><div class="meta">${rows.length} row${rows.length!==1?'s':''} in ${ms}ms</div>`;
    document.getElementById('result').innerHTML = h;
  } catch(e) { document.getElementById('result').innerHTML = `<div class="error">${e}</div>`; }
}
document.getElementById('sql').addEventListener('keydown', e => { if ((e.metaKey||e.ctrlKey) && e.key==='Enter') run(); });
</script>
</body>
</html>"#,
    )
}

pub fn create_router(ctx: SessionContext) -> Router {
    Router::new()
        .route("/", axum::routing::get(index))
        .route("/query/sql", post(query_sql))
        .with_state(ctx)
}

pub async fn start_http_server(addr: SocketAddr, ctx: SessionContext) -> Result<()> {
    let router = create_router(ctx);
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
    use std::sync::Arc;
    use tower::ServiceExt;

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
        let response = record_batches_to_response(&[batch], None);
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

    #[test]
    fn arrow_to_json_empty_batches() {
        let response = record_batches_to_response(&[], None);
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
        let router = create_router(ctx);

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
        assert!(
            query_response.query_stats.is_none(),
            "query_stats should be absent when X-Include-Stats header is not set"
        );
    }

    #[tokio::test]
    async fn handler_returns_400_for_invalid_sql() {
        let ctx = SessionContext::new();
        let router = create_router(ctx);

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
        let router = create_router(ctx);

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

    #[test]
    fn query_stats_omitted_from_json_when_none() {
        let response = record_batches_to_response(&[], None);
        let json = serde_json::to_value(&response).expect("serialize");

        assert!(
            json.get("query_stats").is_none(),
            "query_stats key should be absent from JSON when stats are None"
        );
    }

    #[test]
    fn query_stats_included_in_json_when_present() {
        let stats = QueryStats {
            elapsed_ms: 42,
            path: "STAR_TREE".to_owned(),
            segments_total: 10,
            segments_indexed: 8,
            rows_scanned: 50_000,
        };
        let response = record_batches_to_response(&[], Some(stats));
        let json = serde_json::to_value(&response).expect("serialize");

        let stats_json = json
            .get("query_stats")
            .expect("query_stats should be present");
        assert_eq!(stats_json["elapsed_ms"], 42);
        assert_eq!(stats_json["path"], "STAR_TREE");
        assert_eq!(stats_json["segments_total"], 10);
        assert_eq!(stats_json["segments_indexed"], 8);
        assert_eq!(stats_json["rows_scanned"], 50_000);
    }

    #[tokio::test]
    async fn handler_omits_stats_without_header() {
        let ctx = SessionContext::new();
        let router = create_router(ctx);

        let body = serde_json::json!({ "sql": "SELECT 1 AS n" });
        let request = Request::builder()
            .method("POST")
            .uri("/query/sql")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&body).expect("serialize")))
            .expect("build request");

        let response = router.oneshot(request).await.expect("oneshot");
        assert_eq!(response.status(), StatusCode::OK);

        let body_bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let json: serde_json::Value = serde_json::from_slice(&body_bytes).expect("deserialize");

        assert!(
            json.get("query_stats").is_none(),
            "query_stats should be absent from response without X-Include-Stats header"
        );
    }

    #[tokio::test]
    async fn handler_includes_stats_with_header() {
        // For a plain DataFusion query (no SegmentQueryExec), the task-local
        // will not be populated. The response should still succeed with stats
        // as None because no segment executor ran to deposit stats.
        let ctx = SessionContext::new();
        let router = create_router(ctx);

        let body = serde_json::json!({ "sql": "SELECT 1 AS n" });
        let request = Request::builder()
            .method("POST")
            .uri("/query/sql")
            .header("content-type", "application/json")
            .header("x-include-stats", "true")
            .body(Body::from(serde_json::to_vec(&body).expect("serialize")))
            .expect("build request");

        let response = router.oneshot(request).await.expect("oneshot");
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "query with X-Include-Stats header should succeed"
        );

        let body_bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let query_response: QueryResponse =
            serde_json::from_slice(&body_bytes).expect("deserialize QueryResponse");

        assert_eq!(query_response.result_table.rows.len(), 1);
        assert!(
            query_response.query_stats.is_none(),
            "plain DataFusion queries don't go through SegmentQueryExec, so stats should be None"
        );
    }
}
