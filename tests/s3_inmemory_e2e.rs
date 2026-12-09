//! FLA-110 acceptance tests: S3-backed segment compaction and catalog reload
//! against an in-process shared in-memory object store
//! ([`rust_olap::object_storage::IN_MEMORY_ENDPOINT`]).
//!
//! These cover two FLA-108 acceptance criteria not exercised elsewhere:
//!
//!   AC4 — Compacting a remote (S3-backed) segment runs the REAL compaction
//!         pipeline ([`BackgroundCompactionTask`]) against object storage:
//!           * partial compaction re-uploads a clean compacted Parquet IN PLACE
//!             (same key) and updates the catalog `row_count` to the live count;
//!           * a fully-dead segment is genuinely DELETED from object storage and
//!             dropped from the catalog.
//!         Each assertion inspects the actual S3 object (via the
//!         `object_store::ObjectStore` trait) and the catalog — a test that
//!         passed without the compaction/S3 path running would be rejected.
//!
//!   AC5 — Reloading the catalog ([`Catalog::load`]) restores remote segments
//!         (their `parquet_location` survives) with NO local `data.parquet`, and
//!         a fresh session built from the reloaded catalog returns the SAME
//!         correct query results — which proves the S3 read path after restart,
//!         since there is no local file to read from.

use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use datafusion::arrow::array::{AsArray, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::*;
use tempfile::TempDir;

use rust_olap::bitmap_registry::{self, BitmapRegistry};
use rust_olap::catalog::Catalog;
use rust_olap::compaction::{BackgroundCompactionTask, CompactionPolicy};
use rust_olap::ingestion::mutable_table_provider::new_table_provider_registry;
use rust_olap::object_storage::{self, ObjectStorageConfig};
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::schema_provider::OlapSchema;
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use rust_olap::upsert::manager::PartitionUpsertManager;
use rust_olap::upsert::{UpsertConfig, UpsertMode, new_pk_index_registry};

use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt as _};

mod common;
use common::{in_memory_s3_config, s3_country_for, s3_events_batch, s3_events_schema};

// ─── Fixtures ──────────────────────────────────────────────────────────────
//
// The S3 events schema/batch live in `tests/common` (shared with
// `tests/plan_baseline.rs`, FLA-194 finding 8).

const ROWS_PER_SEGMENT: i64 = 2_000;

fn profiles_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("user_id", DataType::Int64, false),
        Field::new("country", DataType::Utf8, false),
        Field::new("score", DataType::Int64, false),
    ]))
}

/// Build one profiles segment batch with `rows` rows: `user_id` in `[base, base+rows)`.
fn profiles_batch(base: i64, rows: i64) -> RecordBatch {
    let ids: Vec<i64> = (base..base + rows).collect();
    let countries: Vec<&str> = ids.iter().map(|id| s3_country_for(*id)).collect();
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

// ─── Ingestion helper (mirrors the production flush → post-flush sequence) ────

/// Seal a batch into an S3-warehouse segment, reproducing the production
/// ordering from `IngestionTask::post_flush_updates`:
///   1. `seal_segment` commits the rows to Iceberg in the S3 warehouse — NO local
///      data.parquet (FLA-125),
///   2. register the segment in the catalog,
///   3. register an all-valid bitmap (upsert only),
///   4. rebuild the PK index by STREAMING the PK columns from S3 (no local file
///      to scan).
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
    publish_s3_segment(
        meta, row_count, table, data_dir, catalog, bitmaps, upsert_mgr, config,
    )
    .await
}

/// As [`flush_segment_to_s3`], but the object is a plain Parquet file at the
/// native `tables/{table}/{segment}/data.parquet` key, registered directly in
/// the catalog. The compaction tests rewrite and delete exactly that native
/// layout (compaction is removed by FLA-230, with these fixtures).
#[allow(clippy::too_many_arguments)]
async fn put_native_segment_to_s3(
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
    let segment_id = format!("{table}__p{partition}__o{offset}");
    let mut buffer = Vec::new();
    let mut writer =
        datafusion::parquet::arrow::ArrowWriter::try_new(&mut buffer, Arc::clone(schema), None)
            .expect("create Parquet writer");
    writer.write(&batch).expect("write batch");
    writer.close().expect("close Parquet writer");
    let size_bytes = u64::try_from(buffer.len()).expect("size fits u64");
    object_storage::put_object_bytes(config, &config.segment_key(table, &segment_id), buffer)
        .await
        .expect("upload the segment object");
    let meta = rust_olap::catalog::SegmentMetadata {
        id: segment_id.clone(),
        row_count,
        size_bytes,
        created_at: chrono::Utc::now(),
        index_config_hash: None,
        index_size_bytes: None,
        indexed_at: None,
        invalid_row_count: None,
        inverted_index_hash: None,
        bloom_filter_hash: None,
        range_index_hash: None,
        parquet_location: Some(config.segment_url(table, &segment_id)),
    };
    publish_s3_segment(
        meta, row_count, table, data_dir, catalog, bitmaps, upsert_mgr, config,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn publish_s3_segment(
    meta: rust_olap::catalog::SegmentMetadata,
    row_count: usize,
    table: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    bitmaps: &BitmapRegistry,
    upsert_mgr: Option<&Arc<std::sync::Mutex<PartitionUpsertManager>>>,
    config: &ObjectStorageConfig,
) -> String {
    let parquet_location = meta
        .parquet_location
        .clone()
        .expect("S3-backed flush must record a parquet_location");
    let segment_id = meta.id.clone();
    let segment_dir = data_dir.join("tables").join(table).join(&segment_id);
    // FLA-125: the M2 seal writes the Parquet directly to S3 — there is NO local
    // data.parquet (nor .tmp) at any point.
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

    if let Some(mgr) = upsert_mgr {
        let mut bitmap = roaring::RoaringBitmap::new();
        bitmap.insert_range(0..u32::try_from(row_count).expect("row count fits u32"));
        bitmap_registry::register_bitmap(bitmaps, table, &segment_id, bitmap)
            .expect("register bitmap");

        // No local file: stream the PK columns from S3, exactly as
        // `post_flush_updates` does for object-store-backed segments. Read the PK
        // columns under a short lock, then release it before the await so the
        // guard is never held across an await point.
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
            .expect("PK index rebuild must succeed");
    }

    segment_id
}

/// Backdate a segment's `created_at` so it clears the compaction age gate
/// (`CompactionPolicy::min_segment_age` = 2 min). Reads the segment, clones it,
/// rewinds `created_at`, and rewrites it via remove+add+save.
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

/// Invalidate the first `count` doc ids of a segment's registry bitmap, the
/// authoritative live-row source the compaction candidate scan consults.
fn invalidate_rows(bitmaps: &BitmapRegistry, table: &str, segment_id: &str, count: u32) {
    let lock = bitmap_registry::get_bitmap(bitmaps, table, segment_id)
        .expect("segment has a registry bitmap");
    let mut bm = lock.write().expect("bitmap write");
    for doc in 0..count {
        bm.remove(doc);
    }
}

/// Look up a segment's catalog `row_count`, or `None` if the segment is gone.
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

/// Whether a segment id is still listed in the catalog for `table`.
fn segment_in_catalog(catalog: &Arc<RwLock<Catalog>>, table: &str, segment_id: &str) -> bool {
    let cat = catalog.read().expect("catalog read");
    cat.get_table(table)
        .is_some_and(|t| t.segments().iter().any(|s| s.id == segment_id))
}

/// Build a [`BackgroundCompactionTask`] wired for S3, run its first scan, poll
/// `predicate` (against the catalog/store mutations the scan makes) until it
/// returns `true` or the timeout elapses, then shut the task down. Panics on
/// timeout so a swap that never happens FAILS the test (no soft pass).
async fn run_compaction_until<F>(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    bitmaps: &BitmapRegistry,
    config: &Arc<ObjectStorageConfig>,
    grace: Duration,
    description: &str,
    mut predicate: F,
) where
    F: FnMut() -> bool,
{
    let mut task = BackgroundCompactionTask::new(
        Arc::clone(catalog),
        data_dir.to_path_buf(),
        Arc::clone(bitmaps),
        new_pk_index_registry(),
        new_table_provider_registry(),
        Arc::new(ParquetMetadataCache::new(256)),
    )
    .with_object_store_config(Arc::clone(config))
    .with_orphan_grace(grace);

    // start() runs the FIRST scan immediately on loop entry, then sleeps.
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
        "compaction did not produce the expected state within 10s: {description}"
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
    let mut parts = rust_olap::session::SessionParts::new(optimizer, query_planner);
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

/// `store.head` size for a key, or `None` if the object does not exist.
async fn head_size(store: &Arc<dyn ObjectStore>, key: &str) -> Option<u64> {
    match store.head(&ObjPath::from(key)).await {
        Ok(meta) => Some(meta.size),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(e) => panic!("unexpected head error for '{key}': {e}"),
    }
}

fn upsert_config() -> UpsertConfig {
    UpsertConfig {
        mode: UpsertMode::Full,
        primary_key_columns: vec!["user_id".to_owned()],
        comparison_column: None,
        max_entries: None,
    }
}

// ─── AC4: compact a remote (S3-backed) segment ────────────────────────────────

/// Partial compaction (75% invalid): the compacted Parquet is uploaded to a NEW
/// VERSIONED S3 key (`data-<version>.parquet`) rather than overwriting the live
/// object in place (FLA-117). Asserts the catalog now points at the versioned
/// URL with the live row count, the OLD object still exists (deferred deletion —
/// the default 1h grace protects in-flight readers), the local file is gone, and
/// the new versioned object is a clean compacted Parquet holding exactly the live
/// rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compaction_partial_overwrites_s3_object_with_live_rows() {
    const TOTAL: i64 = 2_000;
    const INVALID: u32 = 1_500; // 75% ≥ 20% ratio, 1500 ≥ 1000 min_invalid_rows
    const LIVE: usize = (TOTAL as usize) - (INVALID as usize); // 500

    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&data_dir).expect("create data dir");
    let config = in_memory_s3_config("fla110-compact-partial");
    let store = object_storage::build_object_store(&config).expect("build store");

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));
    let bitmaps = bitmap_registry::new_bitmap_registry();
    {
        let mut cat = catalog.write().expect("catalog write");
        cat.create_table_with_config("profiles", profiles_schema(), None, Some(upsert_config()))
            .expect("create profiles");
        cat.save().expect("save");
    }
    let upsert_mgr = Arc::new(std::sync::Mutex::new(PartitionUpsertManager::new(vec![
        "user_id".to_owned(),
    ])));

    let segment_id = put_native_segment_to_s3(
        profiles_batch(0, TOTAL),
        "profiles",
        &data_dir,
        &profiles_schema(),
        &catalog,
        &bitmaps,
        Some(&upsert_mgr),
        &config,
        0,
        TOTAL - 1,
    )
    .await;

    let key = config.segment_key("profiles", &segment_id);
    let url = config.segment_url("profiles", &segment_id);

    // BEFORE: object exists in S3, catalog has the full row count.
    let size_before = head_size(&store, &key)
        .await
        .expect("S3 object must exist before compaction");
    assert_eq!(
        catalog_row_count(&catalog, "profiles", &segment_id),
        Some(TOTAL as usize),
        "catalog should record the full row count before compaction"
    );

    // Make the segment a compaction candidate: clear the age gate and
    // invalidate 1500 of 2000 live rows in the registry bitmap.
    backdate_segment(&catalog, "profiles", &segment_id);
    invalidate_rows(&bitmaps, "profiles", &segment_id, INVALID);

    // Drive the real compaction task; wait for the catalog row_count to drop
    // to the live count (the observable result of the swap).
    {
        let catalog_probe = Arc::clone(&catalog);
        let seg = segment_id.clone();
        run_compaction_until(
            &catalog,
            &data_dir,
            &bitmaps,
            &config,
            // Long grace so the pre-compaction object survives for the old-key
            // survival assertion (in-flight readers are protected for the grace).
            Duration::from_secs(3600),
            "partial compaction should rewrite row_count to the live count",
            move || catalog_row_count(&catalog_probe, "profiles", &seg) == Some(LIVE),
        )
        .await;
    }

    // AFTER: the catalog segment now points at a NEW versioned S3 URL (FLA-117),
    // with the live row count; the local cache copy never reappears.
    let new_url = {
        let cat = catalog.read().expect("catalog read");
        let seg = cat
            .get_table("profiles")
            .expect("profiles table")
            .segments()
            .iter()
            .find(|s| s.id == segment_id)
            .expect("segment still present after partial compaction")
            .clone();
        let loc = seg
            .parquet_location
            .clone()
            .expect("compacted segment must keep an S3 parquet_location");
        assert_ne!(
            loc, url,
            "compaction must repoint to a NEW versioned object, not overwrite in place (FLA-117)"
        );
        assert!(
            loc.contains("/data-") && loc.ends_with(".parquet"),
            "compacted segment must use a versioned data-<version>.parquet key, got {loc}"
        );
        assert_eq!(
            seg.row_count, LIVE,
            "catalog row_count must equal live rows"
        );
        loc
    };
    let local_parquet = data_dir
        .join("tables")
        .join("profiles")
        .join(&segment_id)
        .join("data.parquet");
    assert!(
        !local_parquet.exists(),
        "compaction must remove the local Parquet after re-uploading to S3"
    );

    // Strongest assertion: read the NEW versioned object back from S3 and count
    // the PHYSICAL rows — proves a clean compacted Parquet was actually uploaded.
    let (_, batches) = object_storage::read_record_batches(&config, &new_url, None)
        .await
        .expect("read compacted versioned S3 object");
    let physical_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(
        physical_rows, LIVE,
        "compacted versioned S3 Parquet must contain exactly the live rows"
    );

    // Old-key survival: the pre-compaction object is NOT deleted in place. With
    // the default 1h grace it remains until a future drain pass, so an in-flight
    // reader that planned against it can still GET it (FLA-117).
    assert!(
        head_size(&store, &key).await.is_some(),
        "pre-compaction S3 object must survive the swap (deferred deletion, not in-place)"
    );

    // The new versioned object is smaller than the original (500 < 2000 rows).
    let new_key =
        object_storage::key_from_s3_url(&new_url, &config.bucket).expect("parse versioned key");
    let size_after = head_size(&store, new_key)
        .await
        .expect("compacted versioned S3 object must exist");
    assert!(
        size_after < size_before,
        "compacted object ({size_after} bytes) should be smaller than the original \
         ({size_before} bytes)"
    );
}

#[derive(Debug, Default)]
struct PhysicalGcReaderClock(std::sync::atomic::AtomicU64);
impl rust_olap::read_lifetime::ReaderClock for PhysicalGcReaderClock {
    fn now_ns(&self) -> Result<u64, rust_olap::read_lifetime::ReadLifetimeError> {
        Ok(self.0.load(std::sync::atomic::Ordering::SeqCst))
    }
}
async fn physical_gc_admission(
    ctx: &SessionContext,
    catalog: &Arc<RwLock<Catalog>>,
    bitmaps: &BitmapRegistry,
    config: &Arc<ObjectStorageConfig>,
    lifetime: Arc<rust_olap::read_lifetime::ReadLifetime>,
) -> rust_olap::managed_query::ManagedQuery {
    use datafusion::catalog::{CatalogProvider, CatalogProviderList};
    let storage = OlapSchema::new(
        Arc::clone(catalog),
        Arc::new(rust_olap::index_cache::InvertedIndexCache::new(0)),
        Arc::new(rust_olap::index_cache::BloomFilterCache::new(0)),
        None,
        Arc::new(ParquetMetadataCache::new(16)),
    )
    .with_object_store_config(Some(Arc::clone(config)))
    .with_bitmap_registry(Arc::clone(bitmaps));
    let admitted = Arc::new(
        storage
            .admit_native("profiles", Arc::clone(&lifetime), Duration::from_secs(1))
            .await
            .expect("managed original admission")
            .expect("profiles"),
    );
    let views = Arc::new(rust_olap::managed_query::NativeAdmittedViews::default());
    views
        .tables
        .lock()
        .await
        .insert("profiles".into(), Arc::clone(&admitted));
    let schema = Arc::new(datafusion::catalog::MemorySchemaProvider::new());
    datafusion::catalog::SchemaProvider::register_table(
        schema.as_ref(),
        "profiles".into(),
        Arc::clone(&admitted.provider),
    )
    .expect("register frozen original provider");
    let catalog_view = Arc::new(datafusion::catalog::MemoryCatalogProvider::new());
    catalog_view
        .register_schema("public", schema)
        .expect("register frozen schema");
    let catalogs = Arc::new(datafusion::catalog::MemoryCatalogProviderList::new());
    catalogs.register_catalog("datafusion".into(), catalog_view);
    let state = SessionStateBuilder::new_from_existing(ctx.state())
        .with_config(
            ctx.copied_config()
                .with_create_default_catalog_and_schema(false)
                .with_extension(Arc::clone(&lifetime))
                .with_extension(views),
        )
        .with_catalog_list(catalogs)
        .build();
    rust_olap::managed_query::ManagedQuery {
        ctx: SessionContext::new_with_state(state),
        lifetime,
    }
}

/// Fully-dead compaction (100% invalid) logically removes the segment,
/// preserves the original admission, and lets the managed collector delete
/// its object only after the production hold (HEAD -> NotFound).

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compaction_fully_dead_deletes_s3_object() {
    const TOTAL: i64 = 2_000;
    const INVALID: u32 = 2_000; // 100% invalid → fully dead

    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&data_dir).expect("create data dir");
    let config = in_memory_s3_config("fla110-compact-dead");
    let store = object_storage::build_object_store(&config).expect("build store");

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));
    let bitmaps = bitmap_registry::new_bitmap_registry();
    let reader_policy =
        rust_olap::read_lifetime::ReaderPolicy::new("physical-gc-fixture".into(), 1000, 4000)
            .expect("valid Q/H policy");
    {
        let mut cat = catalog.write().expect("catalog write");
        cat.set_reader_policy(&reader_policy)
            .expect("persist policy before table publication");
        cat.create_table_with_config("profiles", profiles_schema(), None, Some(upsert_config()))
            .expect("create profiles");
        cat.save().expect("save");
    }
    rust_olap::reader_retirement::install_writer_gate(
        &data_dir,
        reader_policy.clone(),
        true,
        Arc::new(rust_olap::reader_retirement::NativeRetirementAuthority {
            data_dir: data_dir.clone(),
            policy: reader_policy.clone(),
            owned: None,
            native_remote: true,
        }),
    )
    .expect("explicit native-only managed GC owner");
    let upsert_mgr = Arc::new(std::sync::Mutex::new(PartitionUpsertManager::new(vec![
        "user_id".to_owned(),
    ])));

    let segment_id = put_native_segment_to_s3(
        profiles_batch(0, TOTAL),
        "profiles",
        &data_dir,
        &profiles_schema(),
        &catalog,
        &bitmaps,
        Some(&upsert_mgr),
        &config,
        0,
        TOTAL - 1,
    )
    .await;

    let key = config.segment_key("profiles", &segment_id);

    // BEFORE: object exists, segment listed.
    assert!(
        head_size(&store, &key).await.is_some(),
        "S3 object must exist before compaction"
    );
    assert!(
        segment_in_catalog(&catalog, "profiles", &segment_id),
        "segment must be listed before compaction"
    );

    // Make it a delete candidate: clear age gate, invalidate ALL rows.
    backdate_segment(&catalog, "profiles", &segment_id);
    invalidate_rows(&bitmaps, "profiles", &segment_id, INVALID);

    let ctx = build_session(&catalog, &data_dir, &bitmaps, &config);
    let clock = Arc::new(PhysicalGcReaderClock::default());
    let lifetime = rust_olap::read_lifetime::ReadLifetime::with_clock(
        Duration::from_millis(reader_policy.max_query_ms),
        clock.clone(),
    )
    .expect("original finite deadline");
    let query =
        physical_gc_admission(&ctx, &catalog, &bitmaps, &config, Arc::clone(&lifetime)).await;
    let planned = query
        .plan(
            query
                .sql("SELECT COUNT(*) FROM profiles")
                .await
                .expect("original count"),
        )
        .await
        .expect("freeze fully-dead original view");
    // The production task journals and observes noncurrent before full H can
    // authorize deletion; legacy orphan grace has no role in managed GC.
    let mut task = BackgroundCompactionTask::new(
        Arc::clone(&catalog),
        data_dir.clone(),
        Arc::clone(&bitmaps),
        new_pk_index_registry(),
        new_table_provider_registry(),
        Arc::new(ParquetMetadataCache::new(256)),
    )
    .with_policy(CompactionPolicy {
        // Exercise production authoritative collection frequently while the
        // independent monotonic hold controls destructive eligibility.
        scan_interval: Duration::from_millis(50),
        ..CompactionPolicy::default()
    })
    .with_object_store_config(Arc::clone(&config));
    task.start();

    let logical_deadline = Instant::now() + Duration::from_secs(10);
    while segment_in_catalog(&catalog, "profiles", &segment_id) {
        assert!(
            Instant::now() < logical_deadline,
            "fully-dead logical removal must complete"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        head_size(&store, &key).await.is_some(),
        "logical removal must preserve original object before H"
    );
    lifetime
        .check()
        .expect("same original reader stays within controlled Q");
    let original = lifetime
        .run(datafusion::physical_plan::collect(
            Arc::clone(&planned),
            query.ctx.task_ctx(),
        ))
        .await
        .expect("within original Q")
        .expect("original fully-dead scan survives removal");
    assert_eq!(
        original[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("COUNT")
            .value(0),
        0
    );
    drop(planned);
    drop(query);
    clock
        .0
        .store(1_000_000_000, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        lifetime.check(),
        Err(rust_olap::read_lifetime::ReadLifetimeError::DeadlineExceeded)
    );
    tokio::time::sleep(Duration::from_millis(reader_policy.retirement_hold_ms + 50)).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut object_deleted = false;
    while Instant::now() < deadline {
        if !segment_in_catalog(&catalog, "profiles", &segment_id)
            && head_size(&store, &key).await.is_none()
        {
            object_deleted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    task.shutdown().await;

    // AFTER: the production managed collector genuinely deletes the S3 object,
    // and the catalog no longer lists the segment.
    assert!(
        object_deleted,
        "fully-dead managed compaction must delete after full H (HEAD -> NotFound)"
    );
    assert!(
        !segment_in_catalog(&catalog, "profiles", &segment_id),
        "fully-dead segment must be removed from the catalog"
    );
}

// ─── AC5: restart (reload catalog) with remote segments ───────────────────────

/// After a simulated restart (drop session + bitmap registry, then
/// `Catalog::load`), remote segments survive with their `parquet_location` and
/// no local `data.parquet`, and a fresh session returns identical correct
/// results — proving the S3 read path after reload.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_reloads_remote_segments_and_queries_correctly() {
    const SEGMENTS: i64 = 3;

    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&data_dir).expect("create data dir");
    let config = in_memory_s3_config("fla110-restart");

    // ── Pre-restart process state ──
    let catalog1 = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));
    let bitmaps1 = bitmap_registry::new_bitmap_registry();
    {
        let mut cat = catalog1.write().expect("catalog write");
        // Append table (no upsert) — the simplest remote-segment read path.
        cat.create_table("events", s3_events_schema())
            .expect("create events");
        // One upsert table too, to cover the bitmap-carrying reload path.
        cat.create_table_with_config("profiles", profiles_schema(), None, Some(upsert_config()))
            .expect("create profiles");
        cat.save().expect("save");
    }
    let upsert_mgr = Arc::new(std::sync::Mutex::new(PartitionUpsertManager::new(vec![
        "user_id".to_owned(),
    ])));

    let mut event_segment_ids = Vec::new();
    let mut profile_segment_ids = Vec::new();
    for s in 0..SEGMENTS {
        let base = s * ROWS_PER_SEGMENT;
        event_segment_ids.push(
            flush_segment_to_s3(
                s3_events_batch(base, ROWS_PER_SEGMENT),
                "events",
                &data_dir,
                &s3_events_schema(),
                &catalog1,
                &bitmaps1,
                None,
                &config,
                0,
                base + ROWS_PER_SEGMENT - 1,
            )
            .await,
        );
        profile_segment_ids.push(
            flush_segment_to_s3(
                profiles_batch(base, ROWS_PER_SEGMENT),
                "profiles",
                &data_dir,
                &profiles_schema(),
                &catalog1,
                &bitmaps1,
                Some(&upsert_mgr),
                &config,
                0,
                base + ROWS_PER_SEGMENT - 1,
            )
            .await,
        );
    }
    {
        let cat = catalog1.read().expect("catalog read");
        cat.save().expect("save catalog");
    }

    let expected_total = SEGMENTS * ROWS_PER_SEGMENT;

    // Session #1: capture correct baseline results.
    let ctx1 = build_session(&catalog1, &data_dir, &bitmaps1, &config);
    let events_count_1 = scalar_count(&ctx1, "SELECT COUNT(*) FROM events").await;
    let profiles_count_1 = scalar_count(&ctx1, "SELECT COUNT(*) FROM profiles").await;
    let events_group_1 = group_by_country(&ctx1, "events").await;
    assert_eq!(
        events_count_1, expected_total,
        "pre-restart events COUNT(*) must read all S3 segments"
    );
    assert_eq!(
        profiles_count_1, expected_total,
        "pre-restart profiles COUNT(*) must read all S3 segments"
    );

    // The S3 location each event segment was sealed at, to compare after reload.
    let sealed_locations: std::collections::HashMap<String, Option<String>> = catalog1
        .read()
        .expect("catalog read")
        .get_table("events")
        .expect("events table")
        .segments()
        .iter()
        .map(|segment| (segment.id.clone(), segment.parquet_location.clone()))
        .collect();

    // ── Simulate a process restart: drop session #1 and the bitmap registry. ──
    drop(ctx1);
    drop(catalog1);
    drop(bitmaps1);

    // ── Reload the catalog from disk into fresh process state. ──
    let catalog2 = Arc::new(RwLock::new(
        Catalog::load(&data_dir).expect("reload catalog"),
    ));

    // Every reloaded segment must still be remote (parquet_location persisted)
    // and have NO local data.parquet — so the queries below MUST hit S3.
    {
        let cat = catalog2.read().expect("catalog read");
        for table in ["events", "profiles"] {
            let segs = cat.get_table(table).expect("table reloaded").segments();
            assert_eq!(
                i64::try_from(segs.len()).expect("segment count fits i64"),
                SEGMENTS,
                "all {SEGMENTS} {table} segments must survive reload"
            );
            for seg in segs {
                assert!(
                    seg.parquet_location.is_some(),
                    "reloaded {table} segment {} must keep its remote parquet_location",
                    seg.id
                );
                let local = data_dir
                    .join("tables")
                    .join(table)
                    .join(&seg.id)
                    .join("data.parquet");
                assert!(
                    !local.exists(),
                    "reloaded {table} segment {} must have no local data.parquet \
                     (query must hit S3)",
                    seg.id
                );
            }
        }
    }

    // Fresh bitmap registry; re-register all-valid bitmaps for the upsert
    // table's reloaded segments (append tables need none).
    let bitmaps2 = bitmap_registry::new_bitmap_registry();
    for seg_id in &profile_segment_ids {
        let mut bitmap = roaring::RoaringBitmap::new();
        bitmap.insert_range(0..u32::try_from(ROWS_PER_SEGMENT).expect("fits u32"));
        bitmap_registry::register_bitmap(&bitmaps2, "profiles", seg_id, bitmap)
            .expect("register reloaded bitmap");
    }

    // AC5 per-segment: every collected event segment id must survive the reload
    // with its exact S3 parquet_location intact.
    for seg_id in &event_segment_ids {
        let cat = catalog2.read().expect("catalog read");
        let seg = cat
            .get_table("events")
            .expect("events table reloaded")
            .segments()
            .iter()
            .find(|s| s.id == *seg_id)
            .unwrap_or_else(|| panic!("event segment {seg_id} missing from reloaded catalog"));
        assert_eq!(
            seg.parquet_location.as_deref(),
            sealed_locations[seg_id].as_deref(),
            "reloaded event segment {seg_id} must keep its S3 parquet_location"
        );
    }

    // Session #2 from the reloaded catalog.
    let ctx2 = build_session(&catalog2, &data_dir, &bitmaps2, &config);
    let events_count_2 = scalar_count(&ctx2, "SELECT COUNT(*) FROM events").await;
    let profiles_count_2 = scalar_count(&ctx2, "SELECT COUNT(*) FROM profiles").await;
    let events_group_2 = group_by_country(&ctx2, "events").await;

    // Results after reload must match the pre-restart baseline. Since the
    // segments have no local file, correctness PROVES the S3 read path.
    assert_eq!(
        events_count_2, events_count_1,
        "post-restart events COUNT(*) must match pre-restart (read from S3)"
    );
    assert_eq!(
        profiles_count_2, profiles_count_1,
        "post-restart profiles COUNT(*) must match pre-restart (read from S3)"
    );
    assert_eq!(
        events_group_2, events_group_1,
        "post-restart events GROUP BY must match pre-restart (read from S3)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_remote_sealed_index_and_admitted_hot() {
    use rust_olap::ingestion::{
        mutable_segment::MutableSegment, mutable_table_provider::MutableTableProvider,
    };
    use rust_olap::query_path::{QueryPath, extract_query_path};
    use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
    let tmp = TempDir::new().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::load(tmp.path()).unwrap()));
    let schema = s3_events_schema();
    let config = in_memory_s3_config("fla189-managed-indexed-hot");
    let index = StarTreeConfig {
        dimensions_split_order: vec!["country".into()],
        metric_aggregations: vec![MetricAggregation {
            column: "*".into(),
            functions: vec![AggregationFunction::Count],
        }],
        max_leaf_records: 1,
    };
    {
        let mut cat = catalog.write().unwrap();
        cat.create_table("events", Arc::clone(&schema)).unwrap();
        cat.set_star_tree_config("events", index.clone()).unwrap();
    }
    let sink = common::s3_warehouse_sink(tmp.path(), &config, "warehouse").await;
    let metadata = common::seal_with(
        &sink,
        tmp.path(),
        "events",
        Arc::clone(&schema),
        vec![s3_events_batch(0, 8)],
        0,
        7,
        rust_olap::ingestion::flush::SealIndexConfig {
            star_tree: Some(&index),
            ..Default::default()
        },
        rust_olap::iceberg_sink::SegmentWriteConfig::default(),
    )
    .await;
    assert!(metadata.parquet_location.is_some());
    assert!(
        !tmp.path()
            .join("tables/events")
            .join(&metadata.id)
            .join("data.parquet")
            .exists(),
        "remote fixture must not have local raw Parquet"
    );
    {
        let mut cat = catalog.write().unwrap();
        cat.add_segment("events", metadata).unwrap();
        cat.save().unwrap();
    }
    let bitmaps = bitmap_registry::new_bitmap_registry();
    let ctx = build_session(&catalog, tmp.path(), &bitmaps, &config);
    let source = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 8));
    source.append(s3_events_batch(8, 4), 11).unwrap();
    let cache = Arc::new(ParquetMetadataCache::new(0));
    let empty = Arc::new(rust_olap::table_provider::SegmentTable::new(
        Arc::clone(&schema),
        Vec::new(),
        Arc::clone(&cache),
    ));
    let provider = Arc::new(
        MutableTableProvider::new(
            Arc::clone(&schema),
            empty,
            Arc::new(RwLock::new(vec![Arc::clone(&source)])),
            cache,
        )
        .unwrap()
        .with_object_store_config(Some(Arc::clone(&config))),
    );
    provider
        .refresh_immutable_from_catalog(&catalog, "events")
        .unwrap();
    ctx.register_table("public.events", provider).unwrap();
    let query = rust_olap::managed_query::ManagedQuery::begin(&ctx, None)
        .await
        .unwrap();
    let sql = "SELECT country,COUNT(*) FROM events GROUP BY country ORDER BY country";
    let df = query.sql(sql).await.unwrap();
    source.append(s3_events_batch(12, 4), 15).unwrap();
    let plan = query.plan(df).await.unwrap();
    let path = extract_query_path(&plan);
    assert_eq!(path.path, QueryPath::SegmentQuery);
    assert_eq!(
        path.indexed_segments, 1,
        "remote sealed contribution must use its local star-tree index: {path:?}"
    );
    let batches = datafusion::physical_plan::collect(plan, query.ctx.task_ctx())
        .await
        .unwrap();
    let rows: Vec<(String, i64)> = batches
        .iter()
        .flat_map(|batch| {
            let countries = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let counts = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            (0..batch.num_rows())
                .map(|row| (countries.value(row).to_owned(), counts.value(row)))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        rows,
        vec![
            ("BR".into(), 3),
            ("DE".into(), 3),
            ("JP".into(), 3),
            ("US".into(), 3)
        ],
        "captured hot contributes one row per country and later append is invisible"
    );
    assert_eq!(
        rust_olap::managed_query::ManagedQuery::begin(&ctx, None)
            .await
            .unwrap()
            .collect("SELECT COUNT(*) FROM events")
            .await
            .unwrap()[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        16
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla191_managed_remote_legacy_count_falls_back_and_rebuilt_count_indexes() {
    use rust_olap::ingestion::{
        mutable_segment::MutableSegment, mutable_table_provider::MutableTableProvider,
    };
    use rust_olap::query_path::{QueryPath, extract_query_path};
    use rust_olap::star_tree::config::StarTreeConfig;
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fla191");
    let batch = datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        std::fs::File::open(fixtures.join("raw.parquet")).unwrap(),
    )
    .unwrap()
    .build()
    .unwrap()
    .next()
    .unwrap()
    .unwrap();
    let index: StarTreeConfig =
        serde_json::from_slice(&std::fs::read(fixtures.join("config.json")).unwrap()).unwrap();
    for legacy in [true, false] {
        let tmp = TempDir::new().unwrap();
        let catalog = Arc::new(RwLock::new(Catalog::load(tmp.path()).unwrap()));
        let schema = batch.schema();
        let config = in_memory_s3_config(if legacy {
            "fla191-legacy-nullable-count"
        } else {
            "fla191-rebuilt-nullable-count"
        });
        {
            let mut cat = catalog.write().unwrap();
            cat.create_table("events", Arc::clone(&schema)).unwrap();
            cat.set_star_tree_config("events", index.clone()).unwrap();
        }
        let sink = common::s3_warehouse_sink(tmp.path(), &config, "warehouse").await;
        let metadata = common::seal_with(
            &sink,
            tmp.path(),
            "events",
            Arc::clone(&schema),
            vec![batch.clone()],
            0,
            1,
            rust_olap::ingestion::flush::SealIndexConfig {
                star_tree: Some(&index),
                ..Default::default()
            },
            rust_olap::iceberg_sink::SegmentWriteConfig::default(),
        )
        .await;
        let directory = tmp.path().join("tables/events").join(&metadata.id);
        assert!(metadata.parquet_location.is_some());
        assert!(
            !directory.join("data.parquet").exists(),
            "COUNT fallback must use shared S3 raw reader, no local copy"
        );
        if legacy {
            std::fs::copy(
                fixtures.join("legacy-star-tree.idx"),
                directory.join(rust_olap::star_tree::optimizer::STAR_TREE_INDEX_FILENAME),
            )
            .unwrap();
        }
        {
            let mut cat = catalog.write().unwrap();
            cat.add_segment("events", metadata).unwrap();
            cat.save().unwrap();
        }
        let bitmaps = bitmap_registry::new_bitmap_registry();
        let ctx = build_session(&catalog, tmp.path(), &bitmaps, &config);
        let source = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 2));
        let mut columns = batch.columns().to_vec();
        columns[4] = Arc::new(Int64Array::from(vec![Some(20), None]));
        columns[5] = Arc::new(StringArray::from(vec!["a", "b"]));
        source
            .append(
                RecordBatch::try_new(Arc::clone(&schema), columns).unwrap(),
                3,
            )
            .unwrap();
        let cache = Arc::new(ParquetMetadataCache::new(0));
        let empty = Arc::new(rust_olap::table_provider::SegmentTable::new(
            Arc::clone(&schema),
            Vec::new(),
            Arc::clone(&cache),
        ));
        let provider = Arc::new(
            MutableTableProvider::new(
                Arc::clone(&schema),
                empty,
                Arc::new(RwLock::new(vec![Arc::clone(&source)])),
                cache,
            )
            .unwrap()
            .with_object_store_config(Some(Arc::clone(&config))),
        );
        provider
            .refresh_immutable_from_catalog(&catalog, "events")
            .unwrap();
        ctx.register_table("public.events", provider).unwrap();
        let query = rust_olap::managed_query::ManagedQuery::begin(&ctx, None)
            .await
            .unwrap();
        let sql =
            "SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM events WHERE country = 'US'";
        let df = query.sql(sql).await.unwrap();
        source.append(batch.slice(0, 1), 4).unwrap();
        let plan = query.plan(df).await.unwrap();
        let path = extract_query_path(&plan);
        assert_eq!(path.path, QueryPath::SegmentQuery);
        assert_eq!(
            path.indexed_segments,
            usize::from(!legacy),
            "legacy nullable COUNT must use shared S3 fallback and rebuilt COUNT must really use its index: legacy={legacy}, {path:?}"
        );
        let results = datafusion::physical_plan::collect(plan, query.ctx.task_ctx())
            .await
            .unwrap();
        assert_eq!(results.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        let row = results.iter().find(|batch| batch.num_rows() > 0).unwrap();
        let values: Vec<_> = (0..3)
            .map(|column| {
                row.column(column)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0)
            })
            .collect();
        assert_eq!(
            values,
            vec![2, 4, 30],
            "admitted hot NULLs and remote sealed NULLs must be excluded without observing later append"
        );
    }
}
