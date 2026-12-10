//! FLA-110 acceptance test: S3-backed catalog reload against an in-process
//! shared in-memory object store
//! ([`rust_olap::object_storage::IN_MEMORY_ENDPOINT`]).
//!
//! This covers a FLA-108 acceptance criterion not exercised elsewhere:
//!
//!   AC5 — Reloading the catalog ([`Catalog::load`]) restores remote segments
//!         (their `parquet_location` survives) with NO local `data.parquet`, and
//!         a fresh session built from the reloaded catalog returns the SAME
//!         correct query results — which proves the S3 read path after restart,
//!         since there is no local file to read from.

use std::path::Path;
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{AsArray, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::prelude::*;
use tempfile::TempDir;

use rust_olap::bitmap_registry::{self, BitmapRegistry};
use rust_olap::catalog::Catalog;
use rust_olap::object_storage::{self, ObjectStorageConfig};
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::schema_provider::OlapSchema;
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use rust_olap::upsert::manager::PartitionUpsertManager;
use rust_olap::upsert::{UpsertConfig, UpsertMode};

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

/// The table, stores and registries a segment is published into.
struct S3Fixture<'a> {
    table: &'a str,
    data_dir: &'a Path,
    schema: &'a SchemaRef,
    catalog: &'a Arc<RwLock<Catalog>>,
    bitmaps: &'a BitmapRegistry,
    upsert_mgr: Option<&'a Arc<std::sync::Mutex<PartitionUpsertManager>>>,
    config: &'a ObjectStorageConfig,
}

impl S3Fixture<'_> {
    /// Seal a batch into an S3-warehouse segment, reproducing the production
    /// ordering from `IngestionTask::post_flush_updates`:
    ///   1. `seal_segment` commits the rows to Iceberg in the S3 warehouse — NO
    ///      local data.parquet (FLA-125),
    ///   2. register the segment in the catalog,
    ///   3. register an all-valid bitmap (upsert only),
    ///   4. rebuild the PK index by STREAMING the PK columns from S3 (no local
    ///      file to scan).
    ///
    /// Returns the new segment id.
    async fn seal(&self, batch: RecordBatch, partition: i32, offset: i64) -> String {
        let row_count = batch.num_rows();
        let sink = common::s3_warehouse_sink(self.data_dir, self.config, "warehouse").await;
        let meta = common::seal_plain(
            &sink,
            self.data_dir,
            self.table,
            Arc::clone(self.schema),
            vec![batch],
            partition,
            offset,
        )
        .await;
        self.publish(meta, row_count).await
    }

    async fn publish(&self, meta: rust_olap::catalog::SegmentMetadata, row_count: usize) -> String {
        let Self {
            table,
            data_dir,
            catalog,
            bitmaps,
            upsert_mgr,
            config,
            ..
        } = *self;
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
        cat.create_table_with_settings(
            "profiles",
            &profiles_schema(),
            rust_olap::table_settings::TableSettings {
                star_tree: None,
                upsert: Some(upsert_config()),
                ..Default::default()
            },
        )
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
            S3Fixture {
                table: "events",
                data_dir: &data_dir,
                schema: &s3_events_schema(),
                catalog: &catalog1,
                bitmaps: &bitmaps1,
                upsert_mgr: None,
                config: &config,
            }
            .seal(
                s3_events_batch(base, ROWS_PER_SEGMENT),
                0,
                base + ROWS_PER_SEGMENT - 1,
            )
            .await,
        );
        profile_segment_ids.push(
            S3Fixture {
                table: "profiles",
                data_dir: &data_dir,
                schema: &profiles_schema(),
                catalog: &catalog1,
                bitmaps: &bitmaps1,
                upsert_mgr: Some(&upsert_mgr),
                config: &config,
            }
            .seal(
                profiles_batch(base, ROWS_PER_SEGMENT),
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
