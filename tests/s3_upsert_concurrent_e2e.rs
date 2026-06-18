//! FLA-108 acceptance test: S3-backed segments under a live upsert + append
//! workload, validated under concurrent analytics load.
//!
//! This is the concurrency test the FLA-108 fixes are gated on — the bugs only
//! manifest when ingestion (flush → S3 upload, upsert invalidation, compaction
//! candidate scans) runs at the same time as a mix of analytics scans. It runs
//! against an in-process shared in-memory object store
//! ([`rust_olap::object_storage::IN_MEMORY_ENDPOINT`]) so the full
//! upload/download/delete code paths execute without a network service.
//!
//! It asserts:
//!   (a) /health stays responsive throughout — a non-blocking catalog read (the
//!       operation `health_check` performs) always succeeds quickly even while
//!       writers churn the catalog write lock and many scans run concurrently;
//!   (b) no flush hits the "data.parquet not found" showstopper that stopped
//!       consumption (bug #1) — the flush → PK-index-rebuild → local-removal
//!       ordering is reproduced exactly;
//!   (c) results are correct — validity bitmaps are applied to S3-backed upsert
//!       segments, and the append table's S3 segments are fully scanned.

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use datafusion::arrow::array::{AsArray, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::*;
use tempfile::TempDir;

use rust_olap::bitmap_registry::{self, BitmapRegistry};
use rust_olap::catalog::Catalog;
use rust_olap::ingestion::flush::flush_batches;
use rust_olap::object_storage::{IN_MEMORY_ENDPOINT, ObjectStorageConfig};
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::schema_provider::OlapSchema;
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use rust_olap::upsert::manager::PartitionUpsertManager;
use rust_olap::upsert::{UpsertConfig, UpsertMode};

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
    Arc::new(ObjectStorageConfig {
        endpoint: IN_MEMORY_ENDPOINT.to_owned(),
        bucket: bucket.to_owned(),
        access_key_id: "test".to_owned(),
        secret_access_key: "test".to_owned(),
        region: "us-east-1".to_owned(),
        allow_http: true,
    })
}

// ─── Ingestion helpers (mirror the production flush → post-flush sequence) ────

/// Flush a batch to an S3-backed segment, reproducing the EXACT production
/// ordering from `IngestionTask::post_flush_updates`:
///   1. flush_batches uploads to S3 and KEEPS the local data.parquet,
///   2. register the segment in the catalog,
///   3. register an all-valid bitmap (upsert only),
///   4. rebuild the PK index by scanning the LOCAL data.parquet (bug #1: this
///      must NOT fail with "data.parquet not found"),
///   5. remove the local data.parquet as the LAST step.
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
    let meta = flush_batches(
        vec![batch],
        table,
        data_dir,
        Arc::clone(schema),
        None,
        None,
        None,
        None,
        None,
        None,
        partition,
        offset,
        Some(config),
    )
    .await
    .expect("flush_batches should succeed")
    .expect("non-empty batch yields a segment");

    assert!(
        meta.parquet_location.is_some(),
        "S3-backed flush must record a parquet_location"
    );
    let segment_id = meta.id.clone();
    let segment_dir = data_dir.join("tables").join(table).join(&segment_id);
    let local_parquet = segment_dir.join("data.parquet");

    // After upload the local cache copy must still be present so the PK-index
    // rebuild below can read it (this is the heart of bug #1).
    assert!(
        local_parquet.exists(),
        "flush must retain the local data.parquet until indexes are built"
    );

    {
        let mut cat = catalog.write().expect("catalog write");
        cat.add_segment(table, meta).expect("add segment");
        cat.save().expect("save catalog");
    }

    if let Some(mgr) = upsert_mgr {
        // All-valid bitmap for the new segment.
        let mut bitmap = roaring::RoaringBitmap::new();
        bitmap.insert_range(0..u32::try_from(row_count).expect("row count fits u32"));
        bitmap_registry::register_bitmap(bitmaps, table, &segment_id, bitmap)
            .expect("register bitmap");

        // Rebuild the PK index by scanning the local Parquet — the step that
        // failed in FLA-108 when flush deleted data.parquet too early.
        let mut guard = mgr.lock().expect("upsert manager lock");
        guard
            .rebuild_segment_index(&segment_id, &segment_dir)
            .expect("PK index rebuild must succeed (bug #1: data.parquet present)");
    }

    // LAST step: drop the local cache copy (read path re-fetches from S3).
    std::fs::remove_file(&local_parquet).expect("remove local cache copy");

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
    .with_object_store_config(Some(Arc::clone(config)));

    let optimizer = StarTreeOptimizer::new(Arc::clone(catalog));
    let index_cache = Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(
        64 * 1024 * 1024,
    ));
    let segment_query_planner = SegmentQueryPlanner::new(
        Arc::clone(catalog),
        data_dir.to_path_buf(),
        index_cache,
        Some(inverted_cache),
        Some(bloom_cache),
        None,
    )
    .with_bitmap_registry(Arc::clone(bitmaps))
    .with_object_store_config(Arc::clone(config));

    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(segment_query_planner)],
    };
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_optimizer_rule(Arc::new(optimizer))
        .with_query_planner(Arc::new(query_planner))
        .build();
    let ctx = SessionContext::new_with_state(state);
    // Production parity (main.rs): register the S3 object store so the
    // DataFusion-native SegmentTable scan path (append tables / queries not
    // rewritten to SegmentQuery) can stream S3-backed Parquet directly.
    rust_olap::register_s3_object_store(&ctx, config).expect("register S3 object store");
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

// ─── The test ────────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3_upsert_append_stay_correct_and_responsive_under_concurrency() {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&data_dir).expect("create data dir");
    // Unique bucket so the process-global in-memory store does not collide with
    // other tests running in the same process.
    let config = s3_config("fla108-concurrent-bucket");

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));
    let bitmaps = bitmap_registry::new_bitmap_registry();

    // ── Create the two tables ──
    {
        let mut cat = catalog.write().expect("catalog write");
        cat.create_table_with_config(
            "profiles",
            profiles_schema(),
            None,
            Some(UpsertConfig {
                mode: UpsertMode::Full,
                primary_key_columns: vec!["user_id".to_owned()],
                comparison_column: None,
                max_entries: None,
            }),
        )
        .expect("create profiles");
        cat.create_table("events", events_schema())
            .expect("create events");
        cat.save().expect("save");
    }

    let upsert_mgr = Arc::new(std::sync::Mutex::new(PartitionUpsertManager::new(vec![
        "user_id".to_owned(),
    ])));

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
        let lock = bitmap_registry::get_bitmap(&bitmaps, "profiles", &profile_segment_ids[0])
            .expect("first profiles segment has a registry bitmap");
        let mut bm = lock.write().expect("bitmap write");
        for doc in 0..INVALIDATED {
            bm.remove(doc);
        }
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
                if let Some(lock) = bitmap_registry::get_bitmap(&bitmaps, "profiles", &id) {
                    let mut bm = lock.write().expect("bitmap write");
                    for doc in 0..50u32 {
                        bm.remove(doc);
                    }
                }
                let _ = flush_errors; // reserved for future non-panic error paths
                next += 1;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }));
    }

    // (3) Writer-contention task: churn the catalog write lock the way
    //     flush/compaction do, to prove /health's read never wedges behind a
    //     pending writer.
    {
        let catalog = Arc::clone(&catalog);
        let stop = Arc::clone(&stop);
        handles.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                {
                    let cat = catalog.write().expect("catalog write");
                    // A cheap save touches the same write lock flush/compaction take.
                    cat.save().expect("save");
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }));
    }

    // (4) /health responsiveness probe: the exact operation health_check does —
    //     a bounded non-blocking catalog read. It must ALWAYS succeed quickly.
    let max_health_wait_us = Arc::new(AtomicU64::new(0));
    let health_wedged = Arc::new(AtomicBool::new(false));
    {
        let catalog = Arc::clone(&catalog);
        let stop = Arc::clone(&stop);
        let max_wait = Arc::clone(&max_health_wait_us);
        let wedged = Arc::clone(&health_wedged);
        handles.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let start = Instant::now();
                // Mirror http_api::read_segment_counts_nonblocking: bounded
                // try_read, never block.
                let mut got = None;
                for _ in 0..8 {
                    match catalog.try_read() {
                        Ok(cat) => {
                            got = Some(cat.list_tables().len());
                            break;
                        }
                        Err(std::sync::TryLockError::WouldBlock) => {
                            std::thread::sleep(Duration::from_millis(2));
                        }
                        Err(std::sync::TryLockError::Poisoned(_)) => break,
                    }
                }
                let elapsed_us = u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX);
                max_wait.fetch_max(elapsed_us, Ordering::Relaxed);
                if got.is_none() {
                    wedged.store(true, Ordering::Relaxed);
                }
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

    // (a) /health stayed responsive: never wedged, and the worst-case
    //     non-blocking read stayed well under a second.
    assert!(
        !health_wedged.load(Ordering::Relaxed),
        "/health non-blocking catalog read wedged under concurrent load"
    );
    let worst_us = max_health_wait_us.load(Ordering::Relaxed);
    assert!(
        worst_us < 500_000,
        "/health read took {worst_us}us — should stay sub-second under contention"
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
                    .map_or(seg.row_count as u64, |b| b.read().expect("bitmap").len());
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
//   cargo test --test s3_upsert_concurrent_e2e -- --ignored --nocapture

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

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));
    let bitmaps = bitmap_registry::new_bitmap_registry();
    {
        let mut cat = catalog.write().expect("catalog write");
        cat.create_table_with_config(
            &table,
            profiles_schema(),
            None,
            Some(UpsertConfig {
                mode: UpsertMode::Full,
                primary_key_columns: vec!["user_id".to_owned()],
                comparison_column: None,
                max_entries: None,
            }),
        )
        .expect("create table");
        cat.save().expect("save");
    }
    let upsert_mgr = Arc::new(std::sync::Mutex::new(PartitionUpsertManager::new(vec![
        "user_id".to_owned(),
    ])));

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
        if let Some(lock) = bitmap_registry::get_bitmap(&bitmaps, &table, &id) {
            let mut bm = lock.write().expect("bitmap write");
            for doc in 0..INVALIDATED_PER_SEG {
                bm.remove(doc);
            }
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
        cat.create_table_with_config(
            &single_table,
            profiles_schema(),
            None,
            Some(UpsertConfig {
                mode: UpsertMode::Full,
                primary_key_columns: vec!["user_id".to_owned()],
                comparison_column: None,
                max_entries: None,
            }),
        )
        .expect("create single-seg table");
        cat.save().expect("save");
    }
    let single_mgr = Arc::new(std::sync::Mutex::new(PartitionUpsertManager::new(vec![
        "user_id".to_owned(),
    ])));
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
    if let Some(lock) = bitmap_registry::get_bitmap(&bitmaps, &single_table, &single_id) {
        lock.write().expect("bitmap write").remove(0);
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
    match rust_olap::object_storage::delete_prefix(&config, "tables/fla108_").await {
        Ok(n) => println!("real-MinIO cleanup: deleted {n} test object(s)"),
        Err(e) => eprintln!("cleanup warning: prefix delete failed: {e:#}"),
    }
}
