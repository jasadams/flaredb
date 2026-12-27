//! The query-path cases that go through the HTTP handler. Their engine-only
//! siblings are in the engine crate's `query_path_e2e.rs`.

use std::sync::{Arc, RwLock};

use crate::common;
use crate::http_api;
use common::fla264::*;
use common::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_http_managed_streaming_uses_sealed_indexes() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;
    for hot in ["", FLA189_HOT] {
        let h = fla189_harness(hot, false).await;
        let state = http_api::AppState {
            ctx: h.ctx.clone(),
            catalog: Arc::clone(&h.catalog),
            start_time: std::time::Instant::now(),
            ingestion_health: Arc::new(RwLock::new(std::collections::HashMap::new())),
            task_health: Arc::new(RwLock::new(std::collections::HashMap::new())),
            recovery: flaredb_engine::health::new_recovery_registry(),
            query_timeout: std::time::Duration::from_secs(30),
            metrics_handle: None,
        };
        let sql = "SELECT event_hour AS time_bucket,event_type,COUNT(*) AS value FROM events WHERE event_hour >= '2026-10-29 13' GROUP BY time_bucket,event_type ORDER BY time_bucket ASC,event_type ASC LIMIT 480";
        // The HTTP handler plans on the same session `query_path` uses;
        // recording it here guards the plan the endpoint executes (FLA-201).
        let _ = h.query_path(sql).await;
        let response = http_api::create_router(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/query/sql")
                    .header("content-type", "application/json")
                    .header("X-Include-Stats", "true")
                    .body(Body::from(serde_json::json!({"sql": sql}).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let response: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            response["query_stats"]["segments_indexed"], 2,
            "HTTP must report actual sealed index contribution: {response}"
        );
        let first = if hot.is_empty() { 1 } else { 2 };
        assert_eq!(
            response["result_table"]["rows"],
            serde_json::json!([
                ["2026-10-29 13", "click", first],
                ["2026-10-29 13", "view", 1],
                ["2026-10-29 14", "click", 1],
                ["2026-10-29 14", "view", first],
                ["2026-10-29 15", "click", 1]
            ])
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla264_http_returns_the_same_columns_with_and_without_the_index() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    async fn post(h: &OptimizationTestHarness, sql: &str) -> serde_json::Value {
        let state = http_api::AppState {
            ctx: h.ctx.clone(),
            catalog: Arc::clone(&h.catalog),
            start_time: std::time::Instant::now(),
            ingestion_health: Arc::new(RwLock::new(std::collections::HashMap::new())),
            task_health: Arc::new(RwLock::new(std::collections::HashMap::new())),
            recovery: flaredb_engine::health::new_recovery_registry(),
            query_timeout: std::time::Duration::from_secs(30),
            metrics_handle: None,
        };
        let response = http_api::create_router(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/query/sql")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::json!({ "sql": sql }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK, "{sql}");
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice::<serde_json::Value>(&body).unwrap()["result_table"].take()
    }

    let (indexed, _a) = fla264_harness(Fla264Index::All, &[]).await;
    let (partial, _b) = fla264_harness(Fla264Index::FirstOnly, &[]).await;
    let (scan, _c) = fla264_harness(Fla264Index::None, &[]).await;
    let all = fla264_all_aggregates();
    for sql in [
        format!("SELECT name, {all} FROM t GROUP BY name ORDER BY name"),
        format!("SELECT {all} FROM t"),
    ] {
        indexed.assert_uses_index(&sql).await;
        partial.assert_partial_index(&sql).await;
        let expected = post(&scan, &sql).await;
        assert_eq!(post(&indexed, &sql).await, expected, "{sql}");
        assert_eq!(post(&partial, &sql).await, expected, "{sql}");
    }
    // No matching rows: the columns are still named.
    let sql = format!("SELECT name, {all} FROM t WHERE name = 'b' AND d = 0 GROUP BY name");
    let expected = post(&scan, &sql).await;
    assert_eq!(expected["rows"], serde_json::json!([]), "{sql}");
    assert_eq!(expected["data_schema"]["column_names"][0], "name", "{sql}");
    assert_eq!(post(&indexed, &sql).await, expected, "{sql}");
    assert_eq!(post(&partial, &sql).await, expected, "{sql}");
}
