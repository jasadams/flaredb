//! FLA-120 regression test: S3 upsert tables must stay readable after a restart
//! even when the catalog's recorded `size_bytes` has drifted from the actual S3
//! object.
//!
//! ## The bug
//!
//! In split-storage (S3) mode a segment's Parquet object is rewritten IN PLACE
//! at the same S3 key by two real in-tree paths:
//!   * compaction (`BackgroundCompactionTask`) — rewrites with only live rows
//!     (smaller object), and correctly updates the catalog `size_bytes`; and
//!   * the bloom-filter rebuild (`BackgroundIndexer`) — re-uploads a
//!     bloom-augmented Parquet (DIFFERENT size) to the SAME key, updating ONLY
//!     the bloom-filter hash and leaving `size_bytes` untouched.
//!
//! After the bloom rewrite the catalog `size_bytes` no longer matches the live
//! object. On a warm node an in-memory footer cache hides this. After a restart
//! (warm cache gone) the cold footer-load path used to issue its Parquet footer
//! suffix range from the stale catalog `size_bytes`, reading the wrong bytes (or
//! past EOF → HTTP 416) → the whole table becomes unreadable.
//!
//! ## What this test does (real paths only — no faked sizes)
//!
//! 1. Ingest an upsert table into an in-memory S3 store.
//! 2. Invalidate 75% of the rows and run the REAL `BackgroundCompactionTask` so
//!    the segment object is genuinely rewritten + re-uploaded smaller in place.
//! 3. Run the REAL `BackgroundIndexer` bloom-filter rebuild on the same segment,
//!    which genuinely re-uploads a different-sized object to the same key while
//!    leaving the catalog `size_bytes` stale. This produces the drift through a
//!    real code path — the catalog is never hand-edited.
//! 4. Simulate a restart by reloading the catalog and building a fresh session
//!    (new per-segment footer `OnceLock`s AND a fresh `ParquetMetadataCache`), so
//!    no warm footer survives.
//! 5. Query the table through the real S3 segment scan path.
//!
//! On current `main` step 5 fails with a "load parquet metadata" footer error
//! because the read path trusts the stale `size_bytes`. After the fix (the read
//! path HEADs the object for its true size) the query succeeds and returns the
//! correct upsert-deduped results.

use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::*;
use tempfile::TempDir;

use rust_olap::bitmap_registry::{self, BitmapRegistry};
use rust_olap::catalog::{BloomFilterColumnConfig, Catalog, compute_bloom_filter_hash};
use rust_olap::compaction::BackgroundCompactionTask;
use rust_olap::indexer::{BackgroundIndexer, IndexAction, IndexJob};
use rust_olap::ingestion::flush::flush_batches;
use rust_olap::ingestion::mutable_table_provider::new_table_provider_registry;
use rust_olap::object_storage::{self, IN_MEMORY_ENDPOINT, ObjectStorageConfig};
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::schema_provider::OlapSchema;
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use rust_olap::upsert::manager::PartitionUpsertManager;
use rust_olap::upsert::{UpsertConfig, UpsertMode, new_pk_index_registry};

use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt as _};

// ─── Fixtures ──────────────────────────────────────────────────────────────

fn profiles_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("user_id", DataType::Int64, false),
        Field::new("country", DataType::Utf8, false),
        Field::new("score", DataType::Int64, false),
    ]))
}

/// `country` is built so the bloom-filter rebuild on it has real distinct
/// values to index (which is what makes the rewritten object change size).
fn profiles_batch(base: i64, rows: i64) -> RecordBatch {
    let ids: Vec<i64> = (base..base + rows).collect();
    let countries: Vec<String> = ids.iter().map(|id| format!("c{}", id % 256)).collect();
    let country_refs: Vec<&str> = countries.iter().map(String::as_str).collect();
    let scores: Vec<i64> = ids.iter().map(|id| id % 100).collect();
    RecordBatch::try_new(
        profiles_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(country_refs)),
            Arc::new(Int64Array::from(scores)),
        ],
    )
    .expect("build profiles batch")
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

fn upsert_config() -> UpsertConfig {
    UpsertConfig {
        mode: UpsertMode::Full,
        primary_key_columns: vec!["user_id".to_owned()],
        comparison_column: None,
        max_entries: None,
    }
}

// ─── Ingestion helper (mirrors IngestionTask::post_flush_updates) ─────────────

#[allow(clippy::too_many_arguments)]
async fn flush_segment_to_s3(
    batch: RecordBatch,
    table: &str,
    data_dir: &Path,
    schema: &SchemaRef,
    catalog: &Arc<RwLock<Catalog>>,
    bitmaps: &BitmapRegistry,
    upsert_mgr: &Arc<std::sync::Mutex<PartitionUpsertManager>>,
    config: &ObjectStorageConfig,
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
        0,
        i64::try_from(row_count).expect("row count fits i64") - 1,
        Some(config),
    )
    .await
    .expect("flush_batches should succeed")
    .expect("non-empty batch yields a segment");

    let parquet_location = meta
        .parquet_location
        .clone()
        .expect("S3-backed flush must record a parquet_location");
    let segment_id = meta.id.clone();
    let segment_dir = data_dir.join("tables").join(table).join(&segment_id);
    // FLA-125: the M2 seal writes the Parquet directly to S3 — no local file.
    assert!(
        !segment_dir.join("data.parquet").exists(),
        "M2 seal must NOT write a local data.parquet (FLA-125)"
    );
    assert!(
        !segment_dir.join("data.parquet.tmp").exists(),
        "M2 seal must NOT write a local data.parquet.tmp (FLA-125)"
    );

    {
        let mut cat = catalog.write().expect("catalog write");
        cat.add_segment(table, meta).expect("add segment");
        cat.save().expect("save catalog");
    }

    let mut bitmap = roaring::RoaringBitmap::new();
    bitmap.insert_range(0..u32::try_from(row_count).expect("row count fits u32"));
    bitmap_registry::register_bitmap(bitmaps, table, &segment_id, bitmap).expect("register bitmap");

    {
        // No local file: stream the PK columns from S3, exactly as
        // `post_flush_updates` does for object-store-backed segments. Read the PK
        // columns under a short lock, then release it before the await so the
        // guard is never held across an await point.
        let pk_cols = {
            let guard = upsert_mgr.lock().expect("upsert manager lock");
            guard.primary_key_columns().to_vec()
        };
        let (_, batches) =
            object_storage::read_record_batches(config, &parquet_location, Some(&pk_cols))
                .await
                .expect("stream S3 segment for PK rebuild");
        let mut guard = upsert_mgr.lock().expect("upsert manager lock");
        guard
            .rebuild_segment_index_from_batches(&segment_id, &batches, None)
            .expect("PK index rebuild must succeed");
    }

    segment_id
}

// ─── Catalog probes ──────────────────────────────────────────────────────────

fn backdate_segment(catalog: &Arc<RwLock<Catalog>>, table: &str, segment_id: &str) {
    let mut cat = catalog.write().expect("catalog write");
    let seg = cat
        .get_table(table)
        .expect("table exists")
        .segments()
        .iter()
        .find(|s| s.id == segment_id)
        .expect("segment exists")
        .clone();
    let mut modified = seg;
    modified.created_at = chrono::Utc::now() - chrono::Duration::minutes(5);
    cat.remove_segment(table, segment_id).expect("remove");
    cat.add_segment(table, modified).expect("add");
    cat.save().expect("save");
}

fn invalidate_rows(bitmaps: &BitmapRegistry, table: &str, segment_id: &str, count: u32) {
    let lock = bitmap_registry::get_bitmap(bitmaps, table, segment_id)
        .expect("segment has a registry bitmap");
    let mut bm = lock.write().expect("bitmap write");
    for doc in 0..count {
        bm.remove(doc);
    }
}

fn catalog_row_count(
    catalog: &Arc<RwLock<Catalog>>,
    table: &str,
    segment_id: &str,
) -> Option<usize> {
    let cat = catalog.read().expect("catalog read");
    cat.get_table(table)?
        .segments()
        .iter()
        .find(|s| s.id == segment_id)
        .map(|s| s.row_count)
}

fn catalog_size_bytes(
    catalog: &Arc<RwLock<Catalog>>,
    table: &str,
    segment_id: &str,
) -> Option<u64> {
    let cat = catalog.read().expect("catalog read");
    cat.get_table(table)?
        .segments()
        .iter()
        .find(|s| s.id == segment_id)
        .map(|s| s.size_bytes)
}

fn catalog_bloom_hash(
    catalog: &Arc<RwLock<Catalog>>,
    table: &str,
    segment_id: &str,
) -> Option<String> {
    let cat = catalog.read().expect("catalog read");
    cat.get_table(table)?
        .segments()
        .iter()
        .find(|s| s.id == segment_id)
        .and_then(|s| s.bloom_filter_hash.clone())
}

async fn head_size(store: &Arc<dyn ObjectStore>, key: &str) -> u64 {
    store
        .head(&ObjPath::from(key))
        .await
        .expect("S3 object must exist")
        .size
}

/// Drive the real `BackgroundCompactionTask` until `predicate` holds.
async fn run_compaction_until<F: FnMut() -> bool>(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    bitmaps: &BitmapRegistry,
    config: &Arc<ObjectStorageConfig>,
    mut predicate: F,
) {
    let mut task = BackgroundCompactionTask::new(
        Arc::clone(catalog),
        data_dir.to_path_buf(),
        Arc::clone(bitmaps),
        new_pk_index_registry(),
        new_table_provider_registry(),
        Arc::new(ParquetMetadataCache::new(256)),
    )
    .with_object_store_config(Arc::clone(config));
    task.start();

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut satisfied = false;
    while Instant::now() < deadline {
        if predicate() {
            satisfied = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    task.shutdown().await;
    assert!(
        satisfied,
        "compaction did not reach the expected state within 10s"
    );
}

/// Drive the real `BackgroundIndexer` to rewrite the segment Parquet with a
/// bloom filter on `country`, re-uploading a different-sized object to the same
/// S3 key. Returns once the catalog records the bloom-filter hash.
async fn run_bloom_rewrite(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    config: &Arc<ObjectStorageConfig>,
    table: &str,
    segment_id: &str,
) {
    let configs = vec![BloomFilterColumnConfig {
        column: "country".to_owned(),
        fpp: 0.001,
        ndv: Some(256),
    }];
    let config_hash = compute_bloom_filter_hash(&configs);

    let mut indexer = BackgroundIndexer::new(Arc::clone(catalog), data_dir.to_path_buf())
        .with_object_store_config(Some(Arc::clone(config)));
    indexer.submit(vec![IndexJob {
        table_name: table.to_owned(),
        segment_id: segment_id.to_owned(),
        action: IndexAction::BloomFilter {
            configs,
            config_hash: config_hash.clone(),
        },
    }]);
    indexer.start();

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut satisfied = false;
    while Instant::now() < deadline {
        if catalog_bloom_hash(catalog, table, segment_id).as_deref() == Some(config_hash.as_str()) {
            satisfied = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    indexer.shutdown().await;
    assert!(
        satisfied,
        "bloom-filter rewrite did not complete within 10s (catalog hash never set)"
    );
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
    let pq_cache = Arc::new(ParquetMetadataCache::new(256));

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
    rust_olap::register_s3_object_store(&ctx, config).expect("register S3 object store");
    ctx.catalog("datafusion")
        .expect("default catalog")
        .register_schema("public", Arc::new(olap_schema))
        .expect("register schema");
    ctx
}

/// Run a scalar `i64` aggregation through the real S3 segment scan path,
/// surfacing the footer-load error verbatim so a stale-`size_bytes` failure is
/// visible (rather than swallowed by `expect`). This deliberately uses an
/// aggregation that reads a Parquet COLUMN (`SUM(score)`), NOT `COUNT(*)`: the
/// `COUNT(*)` path short-circuits on segment-metadata row counts and never reads
/// the Parquet footer, so it would not exercise the drifted footer offset.
async fn scalar_sum(ctx: &SessionContext, sql: &str) -> Result<i64, String> {
    let df = ctx.sql(sql).await.map_err(|e| format!("{e:#}"))?;
    let batches = df.collect().await.map_err(|e| format!("{e:#}"))?;
    Ok(batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("sum is Int64")
        .value(0))
}

/// Expected `SUM(score)` over the LIVE rows. Compaction keeps the last
/// `LIVE` rows (doc ids `INVALID..TOTAL` in the original space), and `score`
/// for `user_id = id` is `id % 100`.
fn expected_live_score_sum(invalid: i64, total: i64) -> i64 {
    (invalid..total).map(|id| id % 100).sum()
}

// ─── The regression test ──────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3_upsert_table_readable_after_compaction_and_bloom_rewrite_drift_post_restart() {
    const TOTAL: i64 = 2_000;
    const INVALID: u32 = 1_500; // 75% ≥ 20% ratio, 1500 ≥ 1000 min_invalid_rows
    const LIVE: usize = 500; // TOTAL - INVALID

    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&data_dir).expect("create data dir");
    let config = s3_config("fla120-footer-drift");
    let store = object_storage::build_object_store(&config).expect("build store");

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));
    let bitmaps = bitmap_registry::new_bitmap_registry();
    {
        let mut cat = catalog.write().expect("catalog write");
        cat.create_table_with_config("profiles", profiles_schema(), None, Some(upsert_config()))
            .expect("create profiles");
        cat.save().expect("save");
    }
    let upsert_mgr = Arc::new(std::sync::Mutex::new(
        PartitionUpsertManager::new(vec!["user_id".to_owned()]).expect("create primary-key store"),
    ));

    let segment_id = flush_segment_to_s3(
        profiles_batch(0, TOTAL),
        "profiles",
        &data_dir,
        &profiles_schema(),
        &catalog,
        &bitmaps,
        &upsert_mgr,
        &config,
    )
    .await;

    let key = config.segment_key("profiles", &segment_id);

    // ── Step 2: REAL compaction shrinks the object in place (size_bytes tracks it). ──
    backdate_segment(&catalog, "profiles", &segment_id);
    invalidate_rows(&bitmaps, "profiles", &segment_id, INVALID);
    {
        let probe = Arc::clone(&catalog);
        let seg = segment_id.clone();
        run_compaction_until(&catalog, &data_dir, &bitmaps, &config, move || {
            catalog_row_count(&probe, "profiles", &seg) == Some(LIVE)
        })
        .await;
    }

    // ── Step 3: REAL bloom rewrite re-uploads a different-sized object to the SAME
    //    key, updating only the bloom hash — leaving size_bytes stale. ──
    let size_before_bloom = catalog_size_bytes(&catalog, "profiles", &segment_id).expect("size");
    run_bloom_rewrite(&catalog, &data_dir, &config, "profiles", &segment_id).await;

    // The drift is now genuine and came entirely from real in-tree paths.
    let object_size = head_size(&store, &key).await;
    let catalog_size = catalog_size_bytes(&catalog, "profiles", &segment_id).expect("size");
    assert_eq!(
        catalog_size, size_before_bloom,
        "the bloom rewrite must NOT have updated size_bytes (that is the bug source)"
    );
    assert_ne!(
        catalog_size, object_size,
        "the bloom rewrite must have changed the actual object size, drifting it from \
         the stale catalog size_bytes (catalog={catalog_size}, object={object_size}); \
         without real drift this test would not exercise the bug"
    );

    // ── Step 4: simulate a restart — reload the catalog and build a fresh session
    //    so neither the per-segment footer OnceLock nor the shared
    //    ParquetMetadataCache holds a warm footer. ──
    drop(catalog);
    drop(bitmaps);
    let catalog2 = Arc::new(RwLock::new(
        Catalog::load(&data_dir).expect("reload catalog"),
    ));

    // The reloaded catalog still carries the drifted size_bytes and no local file.
    let reloaded_size = catalog_size_bytes(&catalog2, "profiles", &segment_id).expect("size");
    assert_eq!(
        reloaded_size, catalog_size,
        "drifted size_bytes must persist across the restart"
    );
    let local_parquet = data_dir
        .join("tables")
        .join("profiles")
        .join(&segment_id)
        .join("data.parquet");
    assert!(
        !local_parquet.exists(),
        "segment must have no local data.parquet (query must hit S3)"
    );

    let bitmaps2 = bitmap_registry::new_bitmap_registry();
    let mut bitmap = roaring::RoaringBitmap::new();
    bitmap.insert_range(0..u32::try_from(LIVE).expect("fits u32"));
    bitmap_registry::register_bitmap(&bitmaps2, "profiles", &segment_id, bitmap)
        .expect("register reloaded bitmap");

    let ctx = build_session(&catalog2, &data_dir, &bitmaps2, &config);

    // ── Step 5: query through the real S3 segment scan path. `SUM(score)` reads a
    //    Parquet COLUMN, so it forces a cold footer load using the (drifted)
    //    catalog size_bytes. On `main` this fails with a "load parquet metadata"
    //    footer error (wrong suffix range against the rewritten object). With the
    //    fix the read path HEADs the object for its true size and the query
    //    succeeds, returning the correct live-row sum. ──
    let expected = expected_live_score_sum(i64::from(INVALID), TOTAL);
    match scalar_sum(&ctx, "SELECT SUM(score) FROM profiles").await {
        Ok(sum) => assert_eq!(
            sum, expected,
            "post-restart SUM(score) must read the compacted S3 segment correctly \
             despite catalog size_bytes drift"
        ),
        Err(e) => panic!(
            "post-restart SUM(score) failed to read the S3 segment — the read path \
             trusted the stale catalog size_bytes instead of HEADing the object \
             (FLA-120): {e}"
        ),
    }
}
