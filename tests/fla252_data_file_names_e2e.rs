//! FLA-252: data files are named by Iceberg's own convention, so a path is never
//! reused.
//!
//! Iceberg's writers give every write's data file unique names. FlareDB used to
//! pass the (deterministic) segment id as the name prefix, so dropping a table,
//! recreating it under the same name and ingesting the same offsets reproduced
//! the same data-file paths with different contents. A still-running server
//! could then serve a cached Parquet footer (or a cached decoded column) from
//! the old file: a wrong-result or corrupt-read risk.
//!
//! This test keeps the process-level footer cache warm by querying the first
//! table, then DROPs it through the production `storage_drop::drop_table` (which
//! does NOT clear the footer / decoded-column caches — the point is that it must
//! not need to), recreates it, seals the same partition + offset with different
//! rows, and queries again through the same session.
//!
//! The assertion that catches the bug is the data-file path inequality (it fails
//! under the old deterministic naming). Today's footer and decoded-column caches
//! revalidate on the live object identity, so they would notice a same-path
//! rewrite; Phase 4's manifest-sourced identity (decision 7: manifest size + a
//! fixed modified time) cannot, which is why the path must never be reused.

mod common;

use std::path::Path;
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::prelude::SessionContext;
use rust_olap::catalog::{Catalog, SegmentMetadata};
use rust_olap::column_cache::DecodedColumnCache;
use rust_olap::iceberg_sink::{IcebergSink, OffsetWatermark, SegmentWriteConfig};
use rust_olap::index_cache::{BloomFilterCache, InvertedIndexCache, StarTreeIndexCache};
use rust_olap::ingestion::flush::{SealIndexConfig, SealInput, seal_segment, streaming_segment_id};
use rust_olap::object_storage::ObjectStorageConfig;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::query_exec::{MutableSegmentsRegistry, SegmentQueryPlanner};
use rust_olap::schema_provider::OlapSchema;
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use rust_olap::storage_drop::{DropRegistries, drop_table};
use rust_olap::table_settings::TableSettings;
use tempfile::TempDir;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("country", DataType::Utf8, false),
    ]))
}

fn batch(rows: &[(i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
        ],
    )
    .expect("build the events batch")
}

fn table_uuid(catalog: &Arc<RwLock<Catalog>>, table: &str) -> String {
    catalog
        .read()
        .unwrap()
        .get_table(table)
        .expect("the table is in the in-memory catalog")
        .table_uuid()
        .to_owned()
}

/// Seal `rows` as `events`' segment at partition 0, offset 10, exactly as the
/// streaming seal does: the same segment id, the same offset watermark.
async fn seal(
    sink: &IcebergSink,
    data_dir: &Path,
    rows: &[(i64, &str)],
    native_uuid: &str,
) -> SegmentMetadata {
    let (partition, offset) = (0, 10);
    let watermark = OffsetWatermark::new("events", vec![(partition, offset)]);
    seal_segment(
        sink,
        SealInput {
            batches: vec![batch(rows)],
            table_name: "events",
            data_dir,
            schema: schema(),
            indexes: SealIndexConfig::default(),
            segment_id: streaming_segment_id("events", partition, offset),
            watermark: &watermark,
            native_uuid: Some(native_uuid),
            write_config: SegmentWriteConfig::default(),
        },
    )
    .await
    .expect("seal the events segment")
    .expect("a non-empty batch yields a segment")
}

/// The `id` column of a one-column query, in result order.
async fn ids(ctx: &SessionContext, sql: &str) -> Vec<i64> {
    let batches = ctx
        .sql(sql)
        .await
        .expect("plan the query")
        .collect()
        .await
        .expect("run the query");
    batches
        .iter()
        .flat_map(|batch| {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("the queried column is id");
            (0..ids.len())
                .map(|index| ids.value(index))
                .collect::<Vec<_>>()
        })
        .collect()
}

/// The production session wiring (what `common::create_test_session_with_bitmaps`
/// mirrors) with a footer cache that actually retains entries: that helper builds
/// `ParquetMetadataCache::new(0)`, a disabled cache, so "warm" would be false.
fn build_session(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    bitmaps: &rust_olap::bitmap_registry::BitmapRegistry,
    config: &Arc<ObjectStorageConfig>,
    sink: &Arc<IcebergSink>,
    metadata_cache: Arc<ParquetMetadataCache>,
) -> SessionContext {
    let inverted_cache = Arc::new(InvertedIndexCache::new(64 * 1024 * 1024));
    let bloom_cache = Arc::new(BloomFilterCache::new(32 * 1024 * 1024));
    let column_cache = Arc::new(DecodedColumnCache::new(64 * 1024 * 1024));
    let olap_schema = OlapSchema::new(
        Arc::clone(catalog),
        Arc::clone(&inverted_cache),
        Arc::clone(&bloom_cache),
        None,
        Arc::clone(&metadata_cache),
    )
    .with_bitmap_registry(Arc::clone(bitmaps))
    .with_object_store_config(Some(Arc::clone(config)));
    let optimizer = StarTreeOptimizer::new(Arc::clone(catalog));
    let index_cache = Arc::new(StarTreeIndexCache::new(64 * 1024 * 1024));
    let planner = SegmentQueryPlanner::new(
        Arc::clone(catalog),
        data_dir.to_path_buf(),
        index_cache,
        Some(inverted_cache),
        Some(bloom_cache),
        None,
        Arc::clone(sink),
    )
    .with_column_cache(column_cache)
    .with_metadata_cache(Arc::clone(&metadata_cache))
    .with_bitmap_registry(Arc::clone(bitmaps))
    .with_object_store_config(Arc::clone(config));
    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(planner)],
    };
    let mut parts =
        rust_olap::session::SessionParts::new(optimizer, query_planner, Arc::clone(sink));
    parts.object_store = Some(Arc::clone(config));
    let ctx = rust_olap::session::build_session(parts).expect("build the FlareDB session");
    ctx.catalog("datafusion")
        .expect("default catalog")
        .register_schema("public", Arc::new(olap_schema))
        .expect("register schema");
    ctx
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recreated_table_seals_the_same_offsets_at_new_data_file_paths() {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&data_dir).expect("create data dir");
    // A per-run bucket: the in-memory stores are process-global per bucket, so a
    // fixed name would share data with another run in the same test binary.
    let config = common::in_memory_s3_config(&format!("fla252-{}", ulid::Ulid::new()));
    let sink = common::s3_warehouse_sink(&data_dir, &config, "warehouse").await;
    let catalog = common::new_harness_catalog(&data_dir, false);
    let settings = TableSettings {
        // An indexed column exercises the optimizer's index path as well as the
        // native scan on the recreated table.
        inverted_columns: Some(vec!["country".to_owned()]),
        ..TableSettings::default()
    };
    sink.create_table(&catalog, "events", &schema(), settings.clone())
        .await
        .expect("create events");

    let first = seal(
        &sink,
        &data_dir,
        &[(1, "US"), (2, "DE")],
        &table_uuid(&catalog, "events"),
    )
    .await;
    assert_eq!(
        first.id,
        streaming_segment_id("events", 0, 10),
        "the seal names the segment after the source offsets"
    );
    catalog
        .write()
        .unwrap()
        .add_segment("events", first.clone())
        .expect("publish the first segment");

    let bitmaps = rust_olap::bitmap_registry::new_bitmap_registry();
    // The shared session builder disables the footer cache (`new(0)`), so build
    // the production wiring here with a cache that actually retains entries.
    let metadata_cache = Arc::new(ParquetMetadataCache::new(64));
    let ctx = build_session(
        &catalog,
        &data_dir,
        &bitmaps,
        &config,
        &sink,
        Arc::clone(&metadata_cache),
    );

    // Warm the caches over the first table's data file before it is dropped.
    assert_eq!(
        ids(&ctx, "SELECT id FROM events WHERE country = 'US'").await,
        vec![1],
        "the first table serves its own rows"
    );
    assert_eq!(
        ids(&ctx, "SELECT id FROM events WHERE country = 'DE'").await,
        vec![2]
    );
    assert!(
        metadata_cache.entry_count() > 0,
        "the footer cache holds the first table's data file"
    );

    // DROP through the production path. It deliberately does not clear the
    // footer / decoded-column caches: their stale entries must never match the
    // recreated table's files.
    let pk_index = rust_olap::upsert::new_pk_index_registry();
    let providers = rust_olap::ingestion::mutable_table_provider::new_table_provider_registry();
    let mutable_segments: MutableSegmentsRegistry =
        Arc::new(RwLock::new(std::collections::HashMap::new()));
    let health = rust_olap::health::HealthRegistry::default();
    drop_table(
        Arc::clone(&catalog),
        data_dir.clone(),
        "events".to_owned(),
        Arc::clone(&sink),
        DropRegistries {
            bitmaps: &bitmaps,
            pk_index: &pk_index,
            table_providers: &providers,
            mutable_segments: &mutable_segments,
            health: &health,
        },
    )
    .await
    .expect("drop events");

    // Recreate under the same name and ingest the SAME partition + offset, with
    // different rows. The segment id is therefore identical (`events__p0__o10`),
    // but the data file must be a new one.
    sink.create_table(&catalog, "events", &schema(), settings)
        .await
        .expect("recreate events");
    let second = seal(
        &sink,
        &data_dir,
        &[(1, "JP"), (2, "FR")],
        &table_uuid(&catalog, "events"),
    )
    .await;
    catalog
        .write()
        .unwrap()
        .add_segment("events", second.clone())
        .expect("publish the recreated segment");

    assert_eq!(
        second.id, first.id,
        "the second table's seal is at the same offsets, so the same segment id"
    );
    assert_ne!(
        second.parquet_location, first.parquet_location,
        "Iceberg names every write's data file uniquely, so the path is not reused: \
         first={:?}",
        first.parquet_location
    );
    let files = sink
        .committed_data_files("events")
        .await
        .expect("committed data files");
    assert_eq!(files.len(), 1, "the recreated table has one data file");
    assert_eq!(
        files[0].segment_id, second.id,
        "the segment id comes from the commit summary, not the file name"
    );
    assert_eq!(files[0].url, second.parquet_location);
    assert!(
        files.iter().all(|file| file.url != first.parquet_location),
        "no data file of the recreated table reuses the dropped table's path"
    );

    // Same session, same process, same caches: only the recreated table's rows
    // are served. Today's footer and decoded-column caches key on the live
    // object identity and would notice a same-path rewrite; Phase 4's
    // manifest-sourced file identity cannot (decision 7: manifest size + a fixed
    // modified time), so the path uniqueness asserted above is what stops a
    // running server from serving the dropped table's footer for the new one.
    assert_eq!(
        ids(&ctx, "SELECT id FROM events WHERE country = 'JP'").await,
        vec![1],
        "the recreated table's rows are served from its own data file"
    );
    assert_eq!(
        ids(&ctx, "SELECT id FROM events WHERE country = 'FR'").await,
        vec![2]
    );
    assert!(
        ids(&ctx, "SELECT id FROM events WHERE country = 'US'")
            .await
            .is_empty(),
        "the dropped table's rows must not be served"
    );
}
