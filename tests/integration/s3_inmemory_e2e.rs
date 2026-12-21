//! FLA-110 acceptance tests: S3-backed segments against an in-process shared
//! in-memory object store ([`rust_olap::object_storage::IN_MEMORY_ENDPOINT`]).
//!
//! Includes the restart test: remote segments are rebuilt from the Iceberg tables
//! in the S3 warehouse and queried through the SQL path.

use std::path::Path;
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{AsArray, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::prelude::*;
use tempfile::TempDir;

use rust_olap::bitmap_registry::{self, BitmapRegistry};
use rust_olap::catalog::Catalog;
use rust_olap::object_storage::ObjectStorageConfig;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::schema_provider::OlapSchema;
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use rust_olap::upsert::{UpsertConfig, UpsertMode};

use crate::common;
use common::{in_memory_s3_config, s3_country_for, s3_events_batch, s3_events_schema};

// ─── Fixtures ──────────────────────────────────────────────────────────────
//
// The S3 events schema/batch live in `tests/integration/common` (shared with
// `tests/integration/plan_baseline.rs`, FLA-194 finding 8).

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

fn upsert_config() -> UpsertConfig {
    UpsertConfig {
        mode: UpsertMode::Full,
        primary_key_columns: vec!["user_id".to_owned()],
        comparison_column: None,
        max_entries: None,
    }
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

// ─── Restart: remote segments are rebuilt from Iceberg ──────────────────────

/// After a simulated restart (every in-memory object dropped, the catalog and the
/// validity bitmaps rebuilt from the Iceberg tables in the S3 warehouse alone),
/// remote segments come back with their `s3://` locations and no local data file,
/// and a fresh session returns the same results through the SQL path: for an
/// append table and for an upsert table (whose bitmaps are rebuilt too).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_rebuilds_remote_segments_from_iceberg_and_queries_correctly() {
    const SEGMENTS: i64 = 3;

    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&data_dir).expect("create data dir");
    let config = in_memory_s3_config("fla110-restart");

    // ── Pre-restart process state ──
    let sink = common::s3_warehouse_sink(&data_dir, &config, "warehouse").await;
    let catalog1 = Arc::new(RwLock::new(Catalog::new(&data_dir)));
    sink.create_table(
        &catalog1,
        "events",
        &s3_events_schema(),
        rust_olap::table_settings::TableSettings::default(),
    )
    .await
    .expect("create events");
    sink.create_table(
        &catalog1,
        "profiles",
        &profiles_schema(),
        rust_olap::table_settings::TableSettings {
            upsert: Some(upsert_config()),
            ..Default::default()
        },
    )
    .await
    .expect("create profiles");
    let bitmaps1 = bitmap_registry::new_bitmap_registry();
    for s in 0..SEGMENTS {
        let base = s * ROWS_PER_SEGMENT;
        let offset = base + ROWS_PER_SEGMENT - 1;
        let events = common::seal_plain(
            &sink,
            &data_dir,
            "events",
            s3_events_schema(),
            vec![s3_events_batch(base, ROWS_PER_SEGMENT)],
            0,
            offset,
        )
        .await;
        catalog1
            .write()
            .unwrap()
            .add_segment("events", events)
            .unwrap();
        let profiles = common::seal_plain(
            &sink,
            &data_dir,
            "profiles",
            profiles_schema(),
            vec![profiles_batch(base, ROWS_PER_SEGMENT)],
            0,
            offset,
        )
        .await;
        let mut valid = roaring::RoaringBitmap::new();
        valid.insert_range(0..u32::try_from(ROWS_PER_SEGMENT).expect("fits u32"));
        bitmap_registry::register_bitmap(&bitmaps1, "profiles", &profiles.id, valid)
            .expect("register bitmap");
        catalog1
            .write()
            .unwrap()
            .add_segment("profiles", profiles)
            .unwrap();
    }
    let expected_total = SEGMENTS * ROWS_PER_SEGMENT;

    // Session #1: the baseline.
    let ctx1 = build_session(&catalog1, &data_dir, &bitmaps1, &config);
    let events_count_1 = scalar_count(&ctx1, "SELECT COUNT(*) FROM events").await;
    let profiles_count_1 = scalar_count(&ctx1, "SELECT COUNT(*) FROM profiles").await;
    let events_group_1 = group_by_country(&ctx1, "events").await;
    let profiles_group_1 = group_by_country(&ctx1, "profiles").await;
    assert_eq!(events_count_1, expected_total);
    assert_eq!(profiles_count_1, expected_total);
    let sealed_locations: std::collections::HashMap<(String, String), String> =
        ["events", "profiles"]
            .into_iter()
            .flat_map(|table| {
                catalog1
                    .read()
                    .unwrap()
                    .get_table(table)
                    .unwrap()
                    .segments()
                    .iter()
                    .map(|segment| {
                        (
                            (table.to_owned(), segment.id.clone()),
                            segment.parquet_location.clone(),
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .collect();

    // ── Restart: drop every in-memory object, then rebuild from Iceberg alone. ──
    drop(ctx1);
    drop(catalog1);
    drop(bitmaps1);
    drop(sink);

    let sink2 = common::s3_warehouse_sink(&data_dir, &config, "warehouse").await;
    let catalog2 = Arc::new(RwLock::new(Catalog::new(&data_dir)));
    let bitmaps2 = bitmap_registry::new_bitmap_registry();
    let pk = rust_olap::upsert::new_temporary_pk_index_registry().unwrap();
    let metadata = ParquetMetadataCache::new(16);
    let star_tree = rust_olap::index_cache::StarTreeIndexCache::new(1 << 20);
    let inverted = rust_olap::index_cache::InvertedIndexCache::new(1 << 20);
    let bloom = rust_olap::index_cache::BloomFilterCache::new(1 << 20);
    let definitions = rust_olap::committed_recovery::load_catalog_from_iceberg(&catalog2, &sink2)
        .await
        .expect("load the tables Iceberg holds")
        .failures;
    assert!(definitions.is_empty(), "{definitions:?}");
    let failures = rust_olap::committed_recovery::recover_committed_tables(
        &data_dir,
        &catalog2,
        rust_olap::committed_recovery::RecoveryTargets {
            sink: &sink2,
            bitmap_registry: &bitmaps2,
            pk_index_registry: &pk,
            parquet_metadata_cache: &metadata,
            star_tree_cache: &star_tree,
            inverted_cache: &inverted,
            bloom_cache: &bloom,
            range_cache: None,
        },
    )
    .await
    .expect("rebuild the committed state");
    assert!(failures.is_empty(), "{failures:?}");

    // Every rebuilt segment is remote at the location it was sealed at, with NO
    // local data.parquet, so the queries below MUST hit S3.
    {
        let cat = catalog2.read().expect("catalog read");
        for table in ["events", "profiles"] {
            let segments = cat.get_table(table).expect("table rebuilt").segments();
            assert_eq!(
                i64::try_from(segments.len()).expect("segment count fits i64"),
                SEGMENTS,
                "all {SEGMENTS} {table} segments are rebuilt"
            );
            for segment in segments {
                assert!(
                    segment.parquet_location.starts_with("s3://"),
                    "{table} segment {} is remote: {}",
                    segment.id,
                    segment.parquet_location
                );
                assert_eq!(
                    segment.parquet_location,
                    sealed_locations[&(table.to_owned(), segment.id.clone())],
                    "{table} segment {} keeps the location it was sealed at",
                    segment.id
                );
                assert!(
                    !data_dir
                        .join("tables")
                        .join(table)
                        .join(&segment.id)
                        .join("data.parquet")
                        .exists(),
                    "{table} segment {} has no local data.parquet",
                    segment.id
                );
            }
        }
    }
    // The upsert table's validity was rebuilt for every segment.
    for segment in catalog2
        .read()
        .unwrap()
        .get_table("profiles")
        .unwrap()
        .segments()
    {
        assert!(
            bitmap_registry::get_bitmap(&bitmaps2, "profiles", &segment.id).is_some(),
            "validity of {} is rebuilt",
            segment.id
        );
    }

    // Session #2 from the rebuilt state returns the baseline results.
    let ctx2 = build_session(&catalog2, &data_dir, &bitmaps2, &config);
    assert_eq!(
        scalar_count(&ctx2, "SELECT COUNT(*) FROM events").await,
        events_count_1
    );
    assert_eq!(
        scalar_count(&ctx2, "SELECT COUNT(*) FROM profiles").await,
        profiles_count_1
    );
    assert_eq!(group_by_country(&ctx2, "events").await, events_group_1);
    assert_eq!(group_by_country(&ctx2, "profiles").await, profiles_group_1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_remote_sealed_index_and_admitted_hot() {
    use rust_olap::ingestion::{
        mutable_segment::MutableSegment, mutable_table_provider::MutableTableProvider,
    };
    use rust_olap::query_path::{QueryPath, extract_query_path};
    use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
    let tmp = TempDir::new().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(tmp.path())));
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
        cat.apply_config("events", |s| s.star_tree = Some(index.clone()))
            .unwrap();
    }
    let sink = common::s3_warehouse_sink(tmp.path(), &config, "warehouse").await;
    let metadata = common::seal_with(
        &sink,
        common::SealSpec::new(
            tmp.path(),
            "events",
            Arc::clone(&schema),
            vec![s3_events_batch(0, 8)],
            0,
            7,
        )
        .indexes(rust_olap::ingestion::flush::SealIndexConfig {
            star_tree: Some(&index),
            ..Default::default()
        }),
    )
    .await;
    assert!(!metadata.parquet_location.is_empty());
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
    provider.refresh_from_catalog(&catalog, "events").unwrap();
    ctx.register_table(
        "public.events",
        Arc::clone(&provider) as Arc<dyn datafusion::catalog::TableProvider>,
    )
    .unwrap();
    let sql = "SELECT country,COUNT(*) FROM events GROUP BY country ORDER BY country";
    // Planning captures the published snapshot before the later append.
    let plan = ctx
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    source.append(s3_events_batch(12, 4), 15).unwrap();
    provider.publish_current("events").unwrap();
    let path = extract_query_path(&plan);
    assert_eq!(path.path, QueryPath::SegmentQuery);
    assert_eq!(
        path.indexed_segments, 1,
        "remote sealed contribution must use its local star-tree index: {path:?}"
    );
    let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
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
        ctx.sql("SELECT COUNT(*) FROM events")
            .await
            .unwrap()
            .collect()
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
        let catalog = Arc::new(RwLock::new(Catalog::new(tmp.path())));
        let schema = batch.schema();
        let config = in_memory_s3_config(if legacy {
            "fla191-legacy-nullable-count"
        } else {
            "fla191-rebuilt-nullable-count"
        });
        {
            let mut cat = catalog.write().unwrap();
            cat.create_table("events", Arc::clone(&schema)).unwrap();
            cat.apply_config("events", |s| s.star_tree = Some(index.clone()))
                .unwrap();
        }
        let sink = common::s3_warehouse_sink(tmp.path(), &config, "warehouse").await;
        let metadata = common::seal_with(
            &sink,
            common::SealSpec::new(
                tmp.path(),
                "events",
                Arc::clone(&schema),
                vec![batch.clone()],
                0,
                1,
            )
            .indexes(rust_olap::ingestion::flush::SealIndexConfig {
                star_tree: Some(&index),
                ..Default::default()
            }),
        )
        .await;
        let directory = tmp.path().join("tables/events").join(&metadata.id);
        assert!(!metadata.parquet_location.is_empty());
        assert!(
            !directory.join("data.parquet").exists(),
            "COUNT fallback must use shared S3 raw reader, no local copy"
        );
        if legacy {
            // Replace the sealed generation's bytes with the legacy artifact: the
            // record still names that file, but its bytes lack nullable COUNT.
            let recorded = rust_olap::index_state::IndexRecord::read(&directory)
                .unwrap()
                .expect("the seal records its indexes")
                .indexes
                .star_tree
                .expect("star-tree state");
            std::fs::copy(
                fixtures.join("legacy-star-tree.idx"),
                directory.join(&recorded.files[0]),
            )
            .unwrap();
        }
        {
            let mut cat = catalog.write().unwrap();
            cat.add_segment("events", metadata).unwrap();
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
        provider.refresh_from_catalog(&catalog, "events").unwrap();
        ctx.register_table("public.events", provider).unwrap();
        let sql =
            "SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM events WHERE country = 'US'";
        // Planning captures the published snapshot before the later append.
        let plan = ctx
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        source.append(batch.slice(0, 1), 4).unwrap();
        let path = extract_query_path(&plan);
        assert_eq!(path.path, QueryPath::SegmentQuery);
        assert_eq!(
            path.indexed_segments,
            usize::from(!legacy),
            "legacy nullable COUNT must use shared S3 fallback and rebuilt COUNT must really use its index: legacy={legacy}, {path:?}"
        );
        let results = datafusion::physical_plan::collect(plan, ctx.task_ctx())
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
