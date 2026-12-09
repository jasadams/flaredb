//! FLA-120 regression test: S3 upsert tables must stay readable after a restart
//! even when the catalog's recorded `size_bytes` has drifted from the actual S3
//! object.
//!
//! Current native writers publish immutable versioned objects and record their
//! real sizes. This test first verifies those production paths, then exercises
//! the legacy unmanaged-reader contract: a backend updates only standard Parquet
//! key-value metadata at the selected key before any query is admitted. The data
//! pages, bloom filters and page indexes remain byte-for-byte unchanged, while
//! the real object grows and the persisted catalog size becomes stale.
//!
//! The fixture never edits a catalog size or fabricates an invalid footer. After
//! reloading the catalog and creating fresh footer caches, `SUM(score)` must read
//! the real S3 column data using the object's actual size. Trusting the stale
//! catalog size instead of HEAD would select the wrong footer suffix.
//!
//! This legacy backend mutation is deliberately confined to a table without a
//! managed reader policy; it is not an allowed publication path for modern owned
//! immutable objects or for an already admitted reader.

use std::io::Write as _;
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::parquet::file::metadata::{
    FileMetaData, KeyValue, ParquetMetaData, ParquetMetaDataReader, ParquetMetaDataWriter,
};
use datafusion::parquet::file::writer::TrackedWrite;
use datafusion::prelude::*;
use tempfile::TempDir;

use rust_olap::bitmap_registry::{self, BitmapRegistry};
use rust_olap::catalog::{BloomFilterColumnConfig, Catalog, compute_bloom_filter_hash};
use rust_olap::compaction::BackgroundCompactionTask;
use rust_olap::indexer::{BackgroundIndexer, IndexAction, IndexJob};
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

async fn flush_segment_to_s3(
    batch: RecordBatch,
    table: &str,
    schema: &SchemaRef,
    catalog: &Arc<RwLock<Catalog>>,
    bitmaps: &BitmapRegistry,
    upsert_mgr: &Arc<std::sync::Mutex<PartitionUpsertManager>>,
    config: &ObjectStorageConfig,
) -> String {
    // Built directly, not through the seal: this test guards the footer-cache
    // HEAD for an S3 object whose catalog size can drift, and must own the
    // object's bytes. The object is a plain Parquet file at the segment's key.
    let row_count = batch.num_rows();
    let segment_id = format!(
        "{table}__p0__o{}",
        i64::try_from(row_count).expect("row count fits i64") - 1
    );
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
    let parquet_location = config.segment_url(table, &segment_id);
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
        parquet_location: Some(parquet_location.clone()),
    };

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

fn catalog_parquet_location(
    catalog: &Arc<RwLock<Catalog>>,
    table: &str,
    segment_id: &str,
) -> String {
    catalog
        .read()
        .expect("catalog read")
        .get_table(table)
        .expect("table exists")
        .segments()
        .iter()
        .find(|segment| segment.id == segment_id)
        .expect("segment exists")
        .parquet_location
        .clone()
        .expect("remote Parquet location")
}

/// Add valid footer metadata without changing any data, bloom, or index bytes.
/// The public reader supplies the real footer boundary; the public writer
/// serializes its replacement and maintains all embedded offsets.
fn grow_legacy_footer(original: &bytes::Bytes) -> Vec<u8> {
    let mut reader = ParquetMetaDataReader::new();
    reader.try_parse(original).expect("parse original footer");
    let prefix_length = original
        .len()
        .checked_sub(reader.metadata_size().expect("parsed footer size"))
        .expect("footer is inside the object");
    let metadata = reader.finish().expect("original metadata");
    let file = metadata.file_metadata();
    assert!(
        metadata.row_groups().iter().all(|group| {
            group.columns().iter().any(|column| {
                column.column_path().string() == "country" && column.bloom_filter_offset().is_some()
            })
        }),
        "the native object must contain real country bloom blocks"
    );
    let mut key_values = match file.key_value_metadata() {
        Some(values) => values.clone(),
        None => Vec::new(),
    };
    key_values.push(KeyValue::new(
        "fla120.legacy.writer.annotation".to_owned(),
        "metadata-only growth".repeat(256),
    ));
    let replacement = ParquetMetaData::new(
        FileMetaData::new(
            file.version(),
            file.num_rows(),
            file.created_by().map(str::to_owned),
            Some(key_values),
            file.schema_descr_ptr(),
            file.column_orders().cloned(),
        ),
        metadata.row_groups().to_vec(),
    );
    let mut rewritten = Vec::new();
    {
        let mut output = TrackedWrite::new(&mut rewritten);
        output
            .write_all(&original[..prefix_length])
            .expect("preserve all bytes before the footer");
        ParquetMetaDataWriter::new_with_tracked(output, &replacement)
            .finish()
            .expect("write genuine replacement metadata and footer");
    }
    assert_eq!(
        &rewritten[..prefix_length],
        &original[..prefix_length],
        "data pages, bloom blocks and page indexes must remain untouched"
    );
    assert!(rewritten.len() > original.len());
    let changed_bytes = bytes::Bytes::from(rewritten.clone());
    let changed = ParquetMetaDataReader::new()
        .parse_and_finish(&changed_bytes)
        .expect("replacement must be valid Parquet metadata");
    assert_eq!(changed.file_metadata().num_rows(), file.num_rows());
    assert_eq!(changed.num_row_groups(), metadata.num_row_groups());
    for (before, after) in metadata.row_groups().iter().zip(changed.row_groups()) {
        assert_eq!(before.num_rows(), after.num_rows());
        assert_eq!(before.num_columns(), after.num_columns());
        for (before, after) in before.columns().iter().zip(after.columns()) {
            assert_eq!(before.data_page_offset(), after.data_page_offset());
            assert_eq!(before.bloom_filter_offset(), after.bloom_filter_offset());
            assert_eq!(before.bloom_filter_length(), after.bloom_filter_length());
            assert_eq!(before.num_values(), after.num_values());
        }
    }
    rewritten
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
/// bloom filter on `country`, publishing a new versioned native object.
/// Returns once the catalog records the bloom-filter hash.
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
    {
        let mut cat = catalog.write().expect("catalog write");
        cat.set_bloom_filter_columns(table, configs.clone())
            .expect("configure the desired bloom index before queuing its job");
        cat.save().expect("save bloom configuration");
    }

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
    let mut parts = rust_olap::session::SessionParts::new(optimizer, query_planner);
    parts.object_store = Some(config.clone());
    let ctx = rust_olap::session::build_session(parts).expect("build FlareDB session");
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
    let upsert_mgr = Arc::new(std::sync::Mutex::new(PartitionUpsertManager::new(vec![
        "user_id".to_owned(),
    ])));

    let segment_id = flush_segment_to_s3(
        profiles_batch(0, TOTAL),
        "profiles",
        &profiles_schema(),
        &catalog,
        &bitmaps,
        &upsert_mgr,
        &config,
    )
    .await;

    let initial_location = catalog_parquet_location(&catalog, "profiles", &segment_id);

    // Real compaction publishes a smaller immutable object with truthful size.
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

    let compacted_location = catalog_parquet_location(&catalog, "profiles", &segment_id);
    assert_ne!(compacted_location, initial_location);
    let compacted_key = object_storage::key_from_s3_url(&compacted_location, &config.bucket)
        .expect("compacted native key");
    let size_before_bloom = catalog_size_bytes(&catalog, "profiles", &segment_id).expect("size");
    assert_eq!(head_size(&store, compacted_key).await, size_before_bloom);

    // Healthy native bloom publication changes identity and records real size.
    run_bloom_rewrite(&catalog, &data_dir, &config, "profiles", &segment_id).await;
    let native_location = catalog_parquet_location(&catalog, "profiles", &segment_id);
    assert_ne!(native_location, compacted_location);
    let key = object_storage::key_from_s3_url(&native_location, &config.bucket)
        .expect("published native key");
    let catalog_size = catalog_size_bytes(&catalog, "profiles", &segment_id).expect("size");
    assert_eq!(head_size(&store, key).await, catalog_size);
    assert_ne!(
        catalog_size, size_before_bloom,
        "real bloom data changes the object's size"
    );
    assert_eq!(
        head_size(&store, compacted_key).await,
        size_before_bloom,
        "native publication must retain the immutable predecessor"
    );

    // Model a legacy backend metadata update BEFORE any reader is admitted.
    // No modern managed policy, content hash, or frozen view is bypassed.
    assert!(
        catalog
            .read()
            .expect("catalog")
            .get_table("profiles")
            .expect("table")
            .reader_policy()
            .is_none()
    );
    let catalog_path = data_dir.join("catalog.json");
    let persisted_catalog = std::fs::read(&catalog_path).expect("persisted native catalog");
    let before = store
        .get(&ObjPath::from(key))
        .await
        .expect("native object")
        .bytes()
        .await
        .expect("native bytes");
    let rewritten = grow_legacy_footer(&before);
    object_storage::put_object_bytes(&config, key, rewritten)
        .await
        .expect("legacy backend publishes a valid metadata-only rewrite");
    let object_size = head_size(&store, key).await;
    assert_ne!(
        catalog_size, object_size,
        "real backend HEAD must witness actual footer growth"
    );
    assert_eq!(
        catalog_size_bytes(&catalog, "profiles", &segment_id),
        Some(catalog_size)
    );
    assert_eq!(
        std::fs::read(&catalog_path).expect("unchanged catalog"),
        persisted_catalog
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
    //    catalog size_bytes. The read path must HEAD the legacy object for its
    //    true size, returning the correct live-row sum. ──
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
