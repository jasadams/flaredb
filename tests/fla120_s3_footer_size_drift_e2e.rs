//! FLA-120 regression test: S3 upsert tables must stay readable after a restart
//! even when the catalog's recorded `size_bytes` has drifted from the actual S3
//! object.
//!
//! Current native writers publish immutable versioned objects and record their
//! real sizes. This test first verifies those production paths, then exercises
//! the legacy unmanaged-reader contract: a backend updates only standard Parquet
//! key-value metadata at the selected key before any query is admitted. The data
//! pages and page indexes remain byte-for-byte unchanged, while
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

mod common;

use std::io::Write as _;
use std::path::Path;
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::parquet::file::metadata::{
    FileMetaData, KeyValue, ParquetMetaData, ParquetMetaDataReader, ParquetMetaDataWriter,
};
use datafusion::parquet::file::writer::TrackedWrite;
use datafusion::prelude::*;
use tempfile::TempDir;

use rust_olap::bitmap_registry::{self, BitmapRegistry};
use rust_olap::catalog::Catalog;
use rust_olap::object_storage::{self, IN_MEMORY_ENDPOINT, ObjectStorageConfig};
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::schema_provider::OlapSchema;
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use rust_olap::upsert::manager::PartitionUpsertManager;
use rust_olap::upsert::{UpsertConfig, UpsertMode};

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
    // object's bytes.
    let row_count = batch.num_rows();
    let meta = common::put_native_s3_segment(
        config,
        table,
        schema,
        &batch,
        0,
        i64::try_from(row_count).expect("row count fits i64") - 1,
    )
    .await;
    let segment_id = meta.id.clone();
    let parquet_location = meta.parquet_location.clone();

    {
        let mut cat = catalog.write().expect("catalog write");
        cat.add_segment(table, meta).expect("add segment");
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

fn invalidate_rows(bitmaps: &BitmapRegistry, table: &str, segment_id: &str, count: u32) {
    let mut invalidations = std::collections::HashMap::new();
    invalidations.insert(segment_id.to_owned(), (0..count).collect());
    bitmap_registry::invalidate_rows(bitmaps, table, &invalidations)
        .expect("segment has a registry bitmap and the batch publishes");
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
}

/// Add valid footer metadata without changing any data or index bytes.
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

/// Expected `SUM(score)` over the LIVE rows. The live rows are the last
/// `LIVE` rows (doc ids `INVALID..TOTAL` in the original space), and `score`
/// for `user_id = id` is `id % 100`.
fn expected_live_score_sum(invalid: i64, total: i64) -> i64 {
    (invalid..total).map(|id| id % 100).sum()
}

// ─── The regression test ──────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3_upsert_table_readable_after_footer_drift_post_restart() {
    const TOTAL: i64 = 2_000;
    const INVALID: u32 = 1_500; // 75% ≥ 20% ratio, 1500 ≥ 1000 min_invalid_rows
    const LIVE: usize = 500; // TOTAL - INVALID

    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&data_dir).expect("create data dir");
    let config = s3_config("fla120-footer-drift");
    let store = object_storage::build_object_store(&config).expect("build store");

    let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
    let bitmaps = bitmap_registry::new_bitmap_registry();
    {
        let mut cat = catalog.write().expect("catalog write");
        cat.create_table_with_settings(
            "profiles",
            &profiles_schema(),
            rust_olap::table_settings::TableSettings {
                upsert: Some(upsert_config()),
                ..Default::default()
            },
        )
        .expect("create profiles");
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

    // The flushed segment is a native object with a truthful catalog size.
    invalidate_rows(&bitmaps, "profiles", &segment_id, INVALID);
    let native_location = catalog_parquet_location(&catalog, "profiles", &segment_id);
    assert_eq!(native_location, initial_location);
    let key = object_storage::key_from_s3_url(&native_location, &config.bucket)
        .expect("published native key");
    let catalog_size = catalog_size_bytes(&catalog, "profiles", &segment_id).expect("size");
    assert_eq!(head_size(&store, key).await, catalog_size);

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

    // ── Step 4: simulate a restart — rebuild the catalog and build a fresh session
    //    so neither the per-segment footer OnceLock nor the shared
    //    ParquetMetadataCache holds a warm footer. ──
    let published = catalog
        .read()
        .expect("catalog")
        .get_table("profiles")
        .expect("table")
        .segments()
        .to_vec();
    drop(catalog);
    drop(bitmaps);
    let catalog2 = Arc::new(RwLock::new(Catalog::new(&data_dir)));

    // The startup step installs the table and configuration Iceberg holds and
    // its committed segment, whose recorded size is the one the seal committed.
    {
        let mut restarted = catalog2.write().unwrap();
        restarted
            .create_table_with_settings(
                "profiles",
                &profiles_schema(),
                rust_olap::table_settings::TableSettings {
                    upsert: Some(upsert_config()),
                    ..Default::default()
                },
            )
            .expect("install the table Iceberg holds");
        for segment in published {
            restarted
                .add_segment("profiles", segment)
                .expect("install the committed segment");
        }
    }

    // The reloaded catalog still carries the drifted size_bytes and no local file.
    let reloaded_size = catalog_size_bytes(&catalog2, "profiles", &segment_id).expect("size");
    assert_eq!(
        reloaded_size, catalog_size,
        "the drifted size_bytes is the one the restart installs"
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
            "post-restart SUM(score) must read the S3 segment correctly \
             despite catalog size_bytes drift"
        ),
        Err(e) => panic!(
            "post-restart SUM(score) failed to read the S3 segment — the read path \
             trusted the stale catalog size_bytes instead of HEADing the object \
             (FLA-120): {e}"
        ),
    }
}
