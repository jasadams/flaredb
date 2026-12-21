//! FLA-108 acceptance test: S3-backed segments under a live upsert + append
//! workload, validated under concurrent analytics load.
//!
//! This is the concurrency test the FLA-108 fixes are gated on — the bugs only
//! manifest when ingestion (flush → S3 upload, upsert invalidation)
//! runs at the same time as a mix of analytics scans. It runs
//! against an in-process shared in-memory object store
//! ([`rust_olap::object_storage::IN_MEMORY_ENDPOINT`]) so the full
//! upload/download/delete code paths execute without a network service.
//!
//! It asserts:
//!   (a) the actual /health HTTP handler returns healthy within 500ms while
//!       writers churn the catalog write lock and many scans run concurrently;
//!       a held writer also verifies its documented fallback counts;
//!   (b) no flush hits the "data.parquet not found" showstopper that stopped
//!       consumption (bug #1) — the flush → PK-index-rebuild → local-removal
//!       ordering is reproduced exactly;
//!   (c) results are correct — validity bitmaps are applied to S3-backed upsert
//!       segments, and the append table's S3 segments are fully scanned.

use crate::http_api;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use datafusion::arrow::array::{AsArray, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::prelude::*;
use tempfile::TempDir;

use rust_olap::bitmap_registry::{self, BitmapRegistry};
use rust_olap::catalog::Catalog;
use rust_olap::object_storage::{self, ObjectStorageConfig};
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::schema_provider::OlapSchema;
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use rust_olap::upsert::manager::PartitionUpsertManager;
use rust_olap::upsert::{UpsertConfig, UpsertMode};

use crate::common;

// ─── Fixtures ──────────────────────────────────────────────────────────────

const ROWS_PER_SEGMENT: i64 = 2_000;

fn profiles_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("user_id", DataType::Int64, false),
        Field::new("country", DataType::Utf8, false),
        Field::new("score", DataType::Int64, false),
    ]))
}

fn events_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("event_id", DataType::Int64, false),
        Field::new("country", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
    ]))
}

const COUNTRIES: [&str; 4] = ["US", "DE", "JP", "BR"];

fn country_for(id: i64) -> &'static str {
    COUNTRIES[(id as usize) % COUNTRIES.len()]
}

/// Build one profiles segment batch: `user_id` in `[base, base+ROWS)`.
fn profiles_batch(base: i64) -> RecordBatch {
    let ids: Vec<i64> = (base..base + ROWS_PER_SEGMENT).collect();
    let countries: Vec<&str> = ids.iter().map(|id| country_for(*id)).collect();
    let scores: Vec<i64> = ids.iter().map(|id| id % 100).collect();
    RecordBatch::try_new(
        profiles_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(countries)),
            Arc::new(Int64Array::from(scores)),
        ],
    )
    .expect("build profiles batch")
}

fn events_batch(base: i64) -> RecordBatch {
    let ids: Vec<i64> = (base..base + ROWS_PER_SEGMENT).collect();
    let countries: Vec<&str> = ids.iter().map(|id| country_for(*id)).collect();
    let amounts: Vec<i64> = ids.iter().map(|id| id % 50).collect();
    RecordBatch::try_new(
        events_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(countries)),
            Arc::new(Int64Array::from(amounts)),
        ],
    )
    .expect("build events batch")
}

fn s3_config(bucket: &str) -> Arc<ObjectStorageConfig> {
    common::in_memory_s3_config(bucket)
}

// ─── Ingestion helpers (mirror the production flush → post-flush sequence) ────

/// Seal a batch into an S3-warehouse segment, reproducing the EXACT production
/// ordering from `IngestionTask::post_flush_updates`:
///   1. `seal_segment` commits the rows to Iceberg in the S3 warehouse — NO local
///      `data.parquet` (FLA-125),
///   2. publish catalog membership and the initial live bitmap atomically
///      under the production catalog -> registry transaction,
///   3. make the same registry available to both native schema and planner,
///   4. rebuild the PK index by STREAMING the PK columns from S3 — the FLA-108
///      "data.parquet not found" showstopper cannot recur because the flush
///      never depends on a local file.
///
/// Returns the new segment id.
#[allow(clippy::too_many_arguments)]
async fn flush_segment_to_s3(
    batch: RecordBatch,
    table: &str,
    data_dir: &Path,
    schema: &SchemaRef,
    catalog: &Arc<RwLock<Catalog>>,
    bitmaps: &BitmapRegistry,
    upsert_mgr: Option<&Arc<std::sync::Mutex<PartitionUpsertManager>>>,
    config: &ObjectStorageConfig,
    partition: i32,
    offset: i64,
) -> String {
    let row_count = batch.num_rows();
    let sink = common::s3_warehouse_sink(data_dir, config, "warehouse").await;
    let meta = common::seal_plain(
        &sink,
        data_dir,
        table,
        Arc::clone(schema),
        vec![batch],
        partition,
        offset,
    )
    .await;

    let parquet_location = meta.parquet_location.clone();
    let segment_id = meta.id.clone();
    let segment_dir = data_dir.join("tables").join(table).join(&segment_id);

    // FLA-125: the M2 seal writes the Parquet directly to S3 — there is NO local
    // data.parquet (nor .tmp). The PK rebuild below therefore cannot depend on a
    // local file (the FLA-108 showstopper), it streams from S3.
    assert!(
        !segment_dir.join("data.parquet").exists(),
        "M2 seal must NOT write a local data.parquet (FLA-125)"
    );
    assert!(
        !segment_dir.join("data.parquet.tmp").exists(),
        "M2 seal must NOT write a local data.parquet.tmp (FLA-125)"
    );

    let initial_bitmap = upsert_mgr.map(|_| {
        let mut bitmap = roaring::RoaringBitmap::new();
        bitmap.insert_range(0..u32::try_from(row_count).expect("row count fits u32"));
        bitmap
    });
    let table_uuid = catalog
        .read()
        .expect("catalog read")
        .get_table(table)
        .expect("table exists")
        .table_uuid()
        .to_owned();
    rust_olap::bitmap_registry::publish_segment(
        catalog,
        bitmaps,
        table,
        &table_uuid,
        meta,
        initial_bitmap,
        std::iter::empty(),
    )
    .expect("publish segment membership and initial live bitmap together");

    if let Some(mgr) = upsert_mgr {
        // Rebuild the PK index by STREAMING the PK columns from S3 — the FLA-108
        // showstopper ("data.parquet not found") cannot recur because the rebuild
        // never reads a local file. Read the PK columns under a short lock, then
        // release it before the await so the helper stays `Send` (it runs inside
        // `tokio::spawn` in the concurrent tests).
        let pk_cols = {
            let guard = mgr.lock().expect("upsert manager lock");
            guard.primary_key_columns().to_vec()
        };
        let (_, batches) =
            object_storage::read_record_batches(config, &parquet_location, Some(&pk_cols))
                .await
                .expect("stream S3 segment for PK rebuild");
        let mut guard = mgr.lock().expect("upsert manager lock");
        guard
            .rebuild_segment_index_from_batches(&segment_id, &batches, None)
            .expect("PK index rebuild must succeed (FLA-125: streamed from S3)");
    }

    segment_id
}

// ─── Session wiring (mirrors recovery.rs / main.rs) ──────────────────────────

fn build_session(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    bitmaps: &BitmapRegistry,
    config: &Arc<ObjectStorageConfig>,
) -> SessionContext {
    let inverted_cache = Arc::new(rust_olap::index_cache::InvertedIndexCache::new(
        64 * 1024 * 1024,
    ));
    let bloom_cache = Arc::new(rust_olap::index_cache::BloomFilterCache::new(
        32 * 1024 * 1024,
    ));
    let pq_cache = Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(256));

    let olap_schema = OlapSchema::new(
        Arc::clone(catalog),
        Arc::clone(&inverted_cache),
        Arc::clone(&bloom_cache),
        None,
        Arc::clone(&pq_cache),
    )
    .with_object_store_config(Some(Arc::clone(config)))
    .with_bitmap_registry(Arc::clone(bitmaps));

    let optimizer = StarTreeOptimizer::new(Arc::clone(catalog));
    let index_cache = Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(
        64 * 1024 * 1024,
    ));
    let planner_sink = common::planner_sink(&data_dir);
    let segment_query_planner = SegmentQueryPlanner::new(
        Arc::clone(catalog),
        data_dir.to_path_buf(),
        index_cache,
        Some(inverted_cache),
        Some(bloom_cache),
        None,
        Arc::clone(&planner_sink),
    )
    .with_bitmap_registry(Arc::clone(bitmaps))
    .with_object_store_config(Arc::clone(config));

    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(segment_query_planner)],
    };
    let mut parts =
        rust_olap::session::SessionParts::new(optimizer, query_planner, Arc::clone(&planner_sink));
    parts.object_store = Some(config.clone());
    let ctx = rust_olap::session::build_session(parts).expect("build FlareDB session");
    ctx.catalog("datafusion")
        .expect("default catalog")
        .register_schema("public", Arc::new(olap_schema))
        .expect("register schema");
    ctx
}

// ─── Query helpers ───────────────────────────────────────────────────────────

async fn scalar_count(ctx: &SessionContext, sql: &str) -> i64 {
    let batches = ctx
        .sql(sql)
        .await
        .unwrap_or_else(|e| panic!("SQL parse failed: {sql}: {e:#}"))
        .collect()
        .await
        .unwrap_or_else(|e| panic!("SQL collect failed: {sql}: {e:#}"));
    let batch = &batches[0];
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count is Int64")
        .value(0)
}

/// GROUP BY country → sorted (country, count) pairs (handles Utf8/Utf8View).
async fn group_by_country(ctx: &SessionContext, table: &str) -> Vec<(String, i64)> {
    let sql =
        format!("SELECT country, COUNT(*) AS c FROM {table} GROUP BY country ORDER BY country");
    let batches = ctx
        .sql(&sql)
        .await
        .unwrap_or_else(|e| panic!("group by parse failed: {e:#}"))
        .collect()
        .await
        .unwrap_or_else(|e| panic!("group by collect failed: {e:#}"));
    let mut pairs = Vec::new();
    for batch in &batches {
        let countries = batch.column(0);
        let counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count Int64");
        for i in 0..batch.num_rows() {
            let c = match countries.data_type() {
                DataType::Utf8 => countries.as_string::<i32>().value(i).to_owned(),
                DataType::Utf8View => countries.as_string_view().value(i).to_owned(),
                other => panic!("unexpected country type {other}"),
            };
            pairs.push((c, counts.value(i)));
        }
    }
    pairs.sort();
    pairs
}

fn health_state(ctx: SessionContext, catalog: Arc<RwLock<Catalog>>) -> http_api::AppState {
    http_api::AppState {
        ctx,
        catalog,
        start_time: Instant::now(),
        ingestion_health: Arc::new(RwLock::new(std::collections::HashMap::new())),
        task_health: Arc::new(RwLock::new(std::collections::HashMap::new())),
        recovery: rust_olap::health::new_recovery_registry(),
        query_timeout: Duration::from_secs(30),
        metrics_handle: None,
    }
}

fn health_router(ctx: SessionContext, catalog: Arc<RwLock<Catalog>>) -> axum::Router {
    http_api::create_router(health_state(ctx, catalog))
}

#[tokio::test]
async fn http_startup_reports_occupied_listener() {
    let occupied = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve HTTP address");
    let address = occupied.local_addr().expect("occupied address");
    let tmp = TempDir::new().expect("HTTP catalog directory");
    let catalog = Arc::new(RwLock::new(Catalog::new(tmp.path())));
    let state = health_state(SessionContext::new(), catalog);
    let error = http_api::start_http_server(address, state)
        .await
        .expect_err("HTTP startup must reject an occupied listener");
    let source = error
        .downcast_ref::<std::io::Error>()
        .expect("startup preserves the socket bind error");
    assert_eq!(source.kind(), std::io::ErrorKind::AddrInUse);
    assert!(error.to_string().contains("failed to bind HTTP server"));
    drop(occupied);
}

async fn request_health(router: axum::Router) -> serde_json::Value {
    let response = router
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .expect("health request"),
        )
        .await
        .expect("health handler response");
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .expect("health response body");
    let health: serde_json::Value = serde_json::from_slice(&body).expect("health JSON");
    assert_eq!(health["status"], "healthy");
    health
}

/// Hold a real writer until the HTTP handler has returned, so retry exhaustion
/// must produce healthy fallback counts rather than waiting for the writer.
async fn assert_health_with_held_writer(router: axum::Router, catalog: Arc<RwLock<Catalog>>) {
    let (acquired_tx, acquired_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        let _guard = catalog.write().expect("held catalog writer");
        acquired_tx.send(()).expect("signal held writer");
        release_rx.recv().expect("release held writer");
    });
    acquired_rx.await.expect("writer acquired lock");
    let request = tokio::spawn(request_health(router));
    let response = tokio::time::timeout(Duration::from_millis(500), request).await;
    release_tx.send(()).expect("release catalog writer");
    writer.join().expect("writer must not panic");
    let health = response
        .expect("health must respond within 500ms with a held catalog writer")
        .expect("health request must not panic");
    assert_eq!(health["tables"], 0, "contended counts use the fallback");
    assert_eq!(
        health["total_segments"], 0,
        "contended counts use the fallback"
    );
}

// ─── The test ────────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3_upsert_append_stay_correct_and_responsive_under_concurrency() {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&data_dir).expect("create data dir");
    // Unique bucket so the process-global in-memory store does not collide with
    // other tests running in the same process.
    let config = s3_config("fla108-concurrent-bucket");

    let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
    let bitmaps = bitmap_registry::new_bitmap_registry();

    // ── Create the two tables ──
    {
        let mut cat = catalog.write().expect("catalog write");
        cat.create_table_with_settings(
            "profiles",
            &profiles_schema(),
            rust_olap::table_settings::TableSettings {
                star_tree: None,
                upsert: Some(UpsertConfig {
                    mode: UpsertMode::Full,
                    primary_key_columns: vec!["user_id".to_owned()],
                    comparison_column: None,
                    max_entries: None,
                }),
                ..Default::default()
            },
        )
        .expect("create profiles");
        cat.create_table("events", events_schema())
            .expect("create events");
    }

    let upsert_mgr = Arc::new(std::sync::Mutex::new(
        PartitionUpsertManager::new_in_temporary_store(vec!["user_id".to_owned()]).unwrap(),
    ));

    // ── Initial ingest: 3 profiles segments + 3 events segments, all to S3 ──
    const INITIAL_SEGMENTS: i64 = 3;
    let mut profile_segment_ids = Vec::new();
    for s in 0..INITIAL_SEGMENTS {
        let base = s * ROWS_PER_SEGMENT;
        let id = flush_segment_to_s3(
            profiles_batch(base),
            "profiles",
            &data_dir,
            &profiles_schema(),
            &catalog,
            &bitmaps,
            Some(&upsert_mgr),
            &config,
            0,
            base + ROWS_PER_SEGMENT - 1,
        )
        .await;
        profile_segment_ids.push(id);

        flush_segment_to_s3(
            events_batch(base),
            "events",
            &data_dir,
            &events_schema(),
            &catalog,
            &bitmaps,
            None,
            &config,
            0,
            base + ROWS_PER_SEGMENT - 1,
        )
        .await;
    }

    // ── Apply upsert invalidations to the FIRST profiles segment: supersede
    //    the first 500 rows (simulating later upserts of those user_ids). The
    //    registry bitmap is what the scan path consults. ──
    const INVALIDATED: u32 = 500;
    {
        assert!(
            bitmap_registry::get_bitmap(&bitmaps, "profiles", &profile_segment_ids[0]).is_some(),
            "first profiles segment has a registry bitmap"
        );
        let mut invalidations = std::collections::HashMap::new();
        invalidations.insert(profile_segment_ids[0].clone(), (0..INVALIDATED).collect());
        bitmap_registry::invalidate_rows(&bitmaps, "profiles", &invalidations)
            .expect("publish invalidation batch");
    }

    let total_profile_rows = INITIAL_SEGMENTS * ROWS_PER_SEGMENT;
    let live_profile_rows = total_profile_rows - i64::from(INVALIDATED);
    let total_event_rows = INITIAL_SEGMENTS * ROWS_PER_SEGMENT;

    let ctx = build_session(&catalog, &data_dir, &bitmaps, &config);

    // ── Sanity check BEFORE concurrency: results already reflect the bitmap. ──
    assert_eq!(
        scalar_count(&ctx, "SELECT COUNT(*) FROM profiles").await,
        live_profile_rows,
        "profiles COUNT(*) must exclude superseded rows"
    );
    assert_eq!(
        scalar_count(&ctx, "SELECT COUNT(*) FROM events").await,
        total_event_rows,
        "events COUNT(*) must read all S3 segments"
    );

    let router = health_router(ctx.clone(), Arc::clone(&catalog));
    assert_health_with_held_writer(router.clone(), Arc::clone(&catalog)).await;

    // ── Concurrent phase ──
    let stop = Arc::new(AtomicBool::new(false));
    let query_errors = Arc::new(AtomicU64::new(0));
    let query_runs = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::new();

    // (1) Analytics query tasks: a mix of GROUP BY, COUNT-with-filter, ORDER BY.
    for worker in 0..3u64 {
        let ctx = ctx.clone();
        let stop = Arc::clone(&stop);
        let errors = Arc::clone(&query_errors);
        let runs = Arc::clone(&query_runs);
        handles.push(tokio::spawn(async move {
            let queries = [
                "SELECT country, COUNT(*) AS c FROM profiles GROUP BY country ORDER BY c DESC",
                "SELECT COUNT(*) FROM profiles WHERE country = 'US'",
                "SELECT country, SUM(amount) AS s FROM events GROUP BY country ORDER BY country",
                "SELECT COUNT(*) FROM events WHERE country = 'DE'",
            ];
            while !stop.load(Ordering::Relaxed) {
                let sql = queries
                    [(worker as usize + runs.load(Ordering::Relaxed) as usize) % queries.len()];
                match ctx.sql(sql).await {
                    Ok(df) => match df.collect().await {
                        Ok(_) => {
                            runs.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) => {
                            eprintln!("query collect error: {sql}: {e:#}");
                            errors.fetch_add(1, Ordering::Relaxed);
                        }
                    },
                    Err(e) => {
                        eprintln!("query plan error: {sql}: {e:#}");
                        errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
                tokio::task::yield_now().await;
            }
        }));
    }

    // (2) Ingestion task: keep flushing new S3 segments and applying upserts
    //     while queries run. Each flush exercises the bug #1 ordering.
    let flush_errors = Arc::new(AtomicU64::new(0));
    {
        let catalog = Arc::clone(&catalog);
        let bitmaps = Arc::clone(&bitmaps);
        let upsert_mgr = Arc::clone(&upsert_mgr);
        let config = Arc::clone(&config);
        let data_dir = data_dir.clone();
        let stop = Arc::clone(&stop);
        let flush_errors = Arc::clone(&flush_errors);
        handles.push(tokio::spawn(async move {
            let mut next = INITIAL_SEGMENTS;
            while !stop.load(Ordering::Relaxed) {
                let base = next * ROWS_PER_SEGMENT;
                // Catch any panic-free error path: flush_segment_to_s3 panics on
                // failure, so wrap in catch_unwind via a Result-returning probe
                // is overkill — instead we just run it; a "stopping consumption"
                // style failure would surface as a panic and fail the test.
                let id = flush_segment_to_s3(
                    profiles_batch(base),
                    "profiles",
                    &data_dir,
                    &profiles_schema(),
                    &catalog,
                    &bitmaps,
                    Some(&upsert_mgr),
                    &config,
                    0,
                    base + ROWS_PER_SEGMENT - 1,
                )
                .await;
                // Supersede a few rows in this fresh segment immediately.
                if bitmap_registry::get_bitmap(&bitmaps, "profiles", &id).is_some() {
                    let mut invalidations = std::collections::HashMap::new();
                    invalidations.insert(id.clone(), (0..50u32).collect());
                    bitmap_registry::invalidate_rows(&bitmaps, "profiles", &invalidations)
                        .expect("publish invalidation batch");
                }
                let _ = flush_errors; // reserved for future non-panic error paths
                next += 1;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }));
    }

    // (3) Writer-contention task: churn the catalog write lock the way
    //     flush does, to prove /health's read never wedges behind a
    //     pending writer.
    {
        let catalog = Arc::clone(&catalog);
        let stop = Arc::clone(&stop);
        handles.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                {
                    let _write_lock = catalog.write().expect("catalog write");
                    // Holding the write lock contends with the lock flush takes.
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }));
    }

    // (4) Exercise the actual HTTP route, including its response status/body.
    // Exhausted count retries are a healthy fallback, not a wedged endpoint.
    let max_health_wait_us = Arc::new(AtomicU64::new(0));
    let health_runs = Arc::new(AtomicU64::new(0));
    {
        let stop = Arc::clone(&stop);
        let max_wait = Arc::clone(&max_health_wait_us);
        let runs = Arc::clone(&health_runs);
        handles.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let start = Instant::now();
                tokio::time::timeout(Duration::from_millis(500), request_health(router.clone()))
                    .await
                    .expect("health HTTP response must remain below 500ms");
                let elapsed_us = u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX);
                max_wait.fetch_max(elapsed_us, Ordering::Relaxed);
                runs.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }));
    }

    // Let the concurrent mix run.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    stop.store(true, Ordering::Relaxed);
    for h in handles {
        h.await
            .expect("task must not panic (no flush stopping consumption)");
    }

    // ── Assertions ──

    // (a) Actual HTTP health responses stayed healthy and below 500ms.
    assert!(
        health_runs.load(Ordering::Relaxed) > 0,
        "health probes made progress"
    );
    let worst_us = max_health_wait_us.load(Ordering::Relaxed);
    assert!(
        worst_us < 500_000,
        "/health HTTP response took {worst_us}us — must stay below 500ms under contention"
    );

    // (b) no flush hit the showstopper (flush_segment_to_s3 panics on failure,
    //     so a surviving task join above already proves this). Also assert the
    //     query workers made progress and never errored.
    assert_eq!(
        query_errors.load(Ordering::Relaxed),
        0,
        "analytics queries must not error under concurrent ingestion"
    );
    assert!(
        query_runs.load(Ordering::Relaxed) > 0,
        "analytics queries should have executed"
    );

    // (c) results remain correct after the concurrent phase. New profiles
    //     segments were added during the run, so re-derive the expectation from
    //     the live catalog + registry instead of a fixed number.
    let (expected_profiles_live, expected_events) = {
        let cat = catalog.read().expect("catalog read");
        let profiles_live: i64 = cat
            .get_table("profiles")
            .expect("profiles table")
            .segments()
            .iter()
            .map(|seg| {
                let valid = bitmap_registry::get_bitmap(&bitmaps, "profiles", &seg.id)
                    .map_or(seg.row_count as u64, |b| b.len());
                i64::try_from(valid).expect("valid count fits i64")
            })
            .sum();
        let events: i64 = cat
            .get_table("events")
            .expect("events table")
            .segments()
            .iter()
            .map(|seg| seg.row_count as i64)
            .sum();
        (profiles_live, events)
    };

    assert_eq!(
        scalar_count(&ctx, "SELECT COUNT(*) FROM profiles").await,
        expected_profiles_live,
        "final profiles COUNT(*) must equal live (non-superseded) rows"
    );
    assert_eq!(
        scalar_count(&ctx, "SELECT COUNT(*) FROM events").await,
        expected_events,
        "final events COUNT(*) must equal all ingested rows"
    );

    // GROUP BY across S3 segments + bitmaps sums back to the live total.
    let by_country = group_by_country(&ctx, "profiles").await;
    let grouped_total: i64 = by_country.iter().map(|(_, c)| *c).sum();
    assert_eq!(
        grouped_total, expected_profiles_live,
        "profiles GROUP BY counts must sum to the live row total"
    );
}

// ─── Real MinIO test (gated; run explicitly) ────────────────────────────────
//
// Exercises the streaming path against a real S3-compatible service over the
// network, where round-trip latency actually exists (the in-memory store has
// none). Verifies correctness AND that the concurrent async fan-out overlaps
// S3 latency: a GROUP BY scanning N bitmap-carrying S3 segments should finish
// in roughly one segment's round-trips, not N times that.
//
// Ignored by default (needs network + credentials). Run with:
//   FLA108_MINIO_ENDPOINT=http://192.168.1.100:9000 \
//   FLA108_MINIO_BUCKET=flaredb \
//   FLA108_MINIO_KEY=... FLA108_MINIO_SECRET=... \
//   cargo test --test integration s3_upsert_concurrent_e2e:: -- --ignored --nocapture

/// Process-unique suffix for test table names so segment keys never collide
/// with (or pollute) real data in a shared bucket.
fn unique_suffix() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!("{}_{nanos}", std::process::id())
}

fn real_minio_config() -> Arc<ObjectStorageConfig> {
    let endpoint = std::env::var("FLA108_MINIO_ENDPOINT")
        .expect("set FLA108_MINIO_ENDPOINT to run the real-MinIO test");
    let bucket =
        std::env::var("FLA108_MINIO_BUCKET").expect("set FLA108_MINIO_BUCKET (e.g. flaredb)");
    Arc::new(ObjectStorageConfig {
        endpoint,
        bucket,
        access_key_id: std::env::var("FLA108_MINIO_KEY").expect("set FLA108_MINIO_KEY"),
        secret_access_key: std::env::var("FLA108_MINIO_SECRET").expect("set FLA108_MINIO_SECRET"),
        region: "us-east-1".to_owned(),
        allow_http: true,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a real MinIO endpoint + credentials (network); run with --ignored"]
async fn real_minio_streaming_overlaps_latency_and_is_correct() {
    const NUM_SEGMENTS: i64 = 12;
    const INVALIDATED_PER_SEG: u32 = 100;

    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&data_dir).expect("create data dir");
    let config = real_minio_config();

    // Unique table name so we never collide with (or pollute) real data; the
    // segment keys live under tables/<table>/... and are deleted at the end.
    let table = format!("fla108_real_{}", unique_suffix());

    let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
    let bitmaps = bitmap_registry::new_bitmap_registry();
    {
        let mut cat = catalog.write().expect("catalog write");
        cat.create_table_with_settings(
            &table,
            &profiles_schema(),
            rust_olap::table_settings::TableSettings {
                star_tree: None,
                upsert: Some(UpsertConfig {
                    mode: UpsertMode::Full,
                    primary_key_columns: vec!["user_id".to_owned()],
                    comparison_column: None,
                    max_entries: None,
                }),
                ..Default::default()
            },
        )
        .expect("create table");
    }
    let upsert_mgr = Arc::new(std::sync::Mutex::new(
        PartitionUpsertManager::new_in_temporary_store(vec!["user_id".to_owned()]).unwrap(),
    ));

    // Ingest N segments to real MinIO; supersede some rows in each so every
    // segment carries a partial validity bitmap (the streaming-with-access-plan
    // path, the one that previously required a local download).
    let mut segment_ids = Vec::new();
    for s in 0..NUM_SEGMENTS {
        let base = s * ROWS_PER_SEGMENT;
        let id = flush_segment_to_s3(
            profiles_batch(base),
            &table,
            &data_dir,
            &profiles_schema(),
            &catalog,
            &bitmaps,
            Some(&upsert_mgr),
            &config,
            0,
            base + ROWS_PER_SEGMENT - 1,
        )
        .await;
        if bitmap_registry::get_bitmap(&bitmaps, &table, &id).is_some() {
            let mut invalidations = std::collections::HashMap::new();
            invalidations.insert(id.clone(), (0..INVALIDATED_PER_SEG).collect());
            bitmap_registry::invalidate_rows(&bitmaps, &table, &invalidations)
                .expect("publish invalidation batch");
        }
        segment_ids.push(id);
    }

    let live_rows = NUM_SEGMENTS * ROWS_PER_SEGMENT - NUM_SEGMENTS * i64::from(INVALIDATED_PER_SEG);
    let ctx = build_session(&catalog, &data_dir, &bitmaps, &config);

    // Cold: footers fetched + segments streamed for the first time.
    let t_cold = Instant::now();
    let cold_total: i64 = scalar_count(&ctx, &format!("SELECT COUNT(*) FROM {table}")).await;
    let cold_ms = t_cold.elapsed().as_millis();

    // Warm: footer metadata cached on the segment instances.
    let t_warm = Instant::now();
    let warm_total: i64 = scalar_count(&ctx, &format!("SELECT COUNT(*) FROM {table}")).await;
    let warm_ms = t_warm.elapsed().as_millis();

    let t_grp = Instant::now();
    let grouped: i64 = group_by_country(&ctx, &table)
        .await
        .iter()
        .map(|(_, c)| *c)
        .sum();
    let grp_ms = t_grp.elapsed().as_millis();

    println!(
        "real-MinIO: {NUM_SEGMENTS} bitmap segments | COUNT(*) cold={cold_ms}ms warm={warm_ms}ms \
         | GROUP BY={grp_ms}ms | live_rows={live_rows}"
    );

    // Correctness: validity bitmaps applied to streamed S3 segments.
    assert_eq!(
        cold_total, live_rows,
        "COUNT(*) must exclude superseded rows"
    );
    assert_eq!(warm_total, live_rows, "warm COUNT(*) must match");
    assert_eq!(grouped, live_rows, "GROUP BY must sum to live rows");

    // Overlap: scanning all N segments concurrently must finish far faster than
    // doing them one-after-another. Measure one segment's round-trip cost, then
    // assert the N-segment scan is well under N x that. (Footers are cached, so
    // both measurements are warm and comparable.)
    let single_table = format!("fla108_single_{}", unique_suffix());
    {
        let mut cat = catalog.write().expect("catalog write");
        cat.create_table_with_settings(
            &single_table,
            &profiles_schema(),
            rust_olap::table_settings::TableSettings {
                star_tree: None,
                upsert: Some(UpsertConfig {
                    mode: UpsertMode::Full,
                    primary_key_columns: vec!["user_id".to_owned()],
                    comparison_column: None,
                    max_entries: None,
                }),
                ..Default::default()
            },
        )
        .expect("create single-seg table");
    }
    let single_mgr = Arc::new(std::sync::Mutex::new(
        PartitionUpsertManager::new_in_temporary_store(vec!["user_id".to_owned()]).unwrap(),
    ));
    let single_id = flush_segment_to_s3(
        profiles_batch(0),
        &single_table,
        &data_dir,
        &profiles_schema(),
        &catalog,
        &bitmaps,
        Some(&single_mgr),
        &config,
        0,
        ROWS_PER_SEGMENT - 1,
    )
    .await;
    if bitmap_registry::get_bitmap(&bitmaps, &single_table, &single_id).is_some() {
        let mut invalidations = std::collections::HashMap::new();
        invalidations.insert(single_id.clone(), std::iter::once(0u32).collect());
        bitmap_registry::invalidate_rows(&bitmaps, &single_table, &invalidations)
            .expect("publish invalidation batch");
    }
    let ctx2 = build_session(&catalog, &data_dir, &bitmaps, &config);
    // warm the single-segment footer
    let _ = scalar_count(&ctx2, &format!("SELECT COUNT(*) FROM {single_table}")).await;
    let t_single = Instant::now();
    let _ = group_by_country(&ctx2, &single_table).await;
    let single_ms = t_single.elapsed().as_millis().max(1);

    println!(
        "real-MinIO overlap: single-segment scan={single_ms}ms, {NUM_SEGMENTS}-segment scan={grp_ms}ms \
         (serialized would be ~{}ms)",
        single_ms * u128::try_from(NUM_SEGMENTS).unwrap()
    );
    // Concurrent fan-out should be far below fully-serialized cost. Use a loose
    // bound (half of serialized) to stay robust against network jitter.
    let serialized = single_ms * u128::try_from(NUM_SEGMENTS).unwrap();
    assert!(
        u128::from(grp_ms) < serialized / 2 + u128::from(single_ms),
        "N-segment scan ({grp_ms}ms) should overlap S3 latency, not serialize \
         (single={single_ms}ms, serialized≈{serialized}ms)"
    );

    // ── Cleanup: sweep every object under the test prefix (this run plus any
    //    left by an earlier interrupted run). Test tables are all named
    //    fla108_*, so their segment keys live under tables/fla108_. ──
    let _ = (&segment_ids, &single_id); // keys are covered by the prefix sweep
    match rust_olap::object_storage::delete_fixture_prefix(&config, "tables/fla108_").await {
        Ok(n) => println!("real-MinIO cleanup: deleted {n} test object(s)"),
        Err(e) => eprintln!("cleanup warning: prefix delete failed: {e:#}"),
    }
}
