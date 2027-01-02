//! FLA-243: a statement sees one snapshot of a foreign Iceberg table even when
//! it scans that table twice.
//!
//! The setup is a real attached catalog: the writer's own file-catalog handle is
//! registered read-only under another catalog name, so the second commit below
//! is a real Iceberg commit. It lands after the statement resolved its table
//! reference and before physical planning. The pinned provider must still serve
//! the snapshot both sides of the self-join were resolved with; if resolution
//! stops pinning (the vendored catalog-backed provider reloads the table on every
//! scan), both sides would see three rows and this test fails.

use crate::common;

use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::physical_plan::collect;
use flaredb_engine::bitmap_registry::new_bitmap_registry;
use flaredb_engine::iceberg_attach::attach_iceberg_catalog_from_handle;
use flaredb_engine::iceberg_startree::build::artifact_key;
use flaredb_engine::iceberg_startree::{IcebergSegmentSource, IcebergStarTreeRegistry};
use flaredb_engine::index_cache::{BloomFilterCache, InvertedIndexCache, StarTreeIndexCache};
use flaredb_engine::query_path::{QueryPath, extract_query_path};
use flaredb_engine::schema_provider::OlapSchema;
use flaredb_engine::session::{SessionParts, build_session};
use flaredb_engine::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use flaredb_engine::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use flaredb_engine::star_tree::planner::StarTreePlanner;
use tempfile::TempDir;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn batch(ids: &[i64]) -> RecordBatch {
    RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(ids.to_vec()))])
        .expect("foreign fixture batch")
}

async fn count(ctx: &datafusion::prelude::SessionContext, sql: &str) -> i64 {
    let batches = ctx
        .sql(sql)
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    batches
        .iter()
        .map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count")
                .value(0)
        })
        .sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_foreign_self_join_reads_one_snapshot_while_another_commit_lands() {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    let catalog = common::new_harness_catalog(&data_dir);
    let sink = common::local_warehouse_sink(&data_dir).await;
    sink.create_table(
        &catalog,
        "events",
        &schema(),
        flaredb_engine::table_settings::TableSettings::default(),
    )
    .await
    .expect("create foreign table");
    // Snapshot 1: two rows.
    common::seal_plain(
        &sink,
        &data_dir,
        "events",
        schema(),
        vec![batch(&[1, 2])],
        0,
        0,
    )
    .await;

    let bitmaps = new_bitmap_registry();
    let (ctx, _inverted, _providers) = common::create_test_session_with_bitmaps(
        &catalog,
        &data_dir,
        None,
        None,
        None,
        Arc::clone(&sink),
        bitmaps,
    );
    // The writer's own catalog handle, attached read-only as a foreign catalog.
    attach_iceberg_catalog_from_handle(&ctx, "lake", sink.catalog())
        .await
        .expect("attach the foreign catalog");

    let sql = "SELECT COUNT(*) FROM lake.flaredb.events a CROSS JOIN lake.flaredb.events b";
    // Logical planning resolves each distinct table reference once, which pins
    // the snapshot both sides of the join will read.
    let dataframe = ctx.sql(sql).await.expect("logical plan");

    // Snapshot 2: one more row, committed before physical planning.
    common::seal_plain(
        &sink,
        &data_dir,
        "events",
        schema(),
        vec![batch(&[3])],
        0,
        1,
    )
    .await;

    let plan = dataframe
        .create_physical_plan()
        .await
        .expect("physical plan");
    let batches = collect(plan, ctx.task_ctx()).await.expect("collect");
    let printed: i64 = batches
        .iter()
        .map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count")
                .value(0)
        })
        .sum();
    assert_eq!(
        printed, 4,
        "both sides of the self-join must read snapshot 1 (2 x 2 rows); a \
         re-resolved side would see 3 rows"
    );

    // A statement planned after the commit reads the new snapshot.
    assert_eq!(
        count(&ctx, sql).await,
        9,
        "a fresh statement sees 3 x 3 rows"
    );
}

/// A session whose optimizer knows the foreign star-tree registry and whose
/// extension planner can resolve its segments — the production wiring.
fn star_tree_session(
    catalog: &Arc<std::sync::RwLock<flaredb_engine::catalog::Catalog>>,
    data_dir: &std::path::Path,
    sink: Arc<flaredb_engine::iceberg_sink::IcebergSink>,
    bitmaps: flaredb_engine::bitmap_registry::BitmapRegistry,
    registry: Arc<IcebergStarTreeRegistry>,
) -> datafusion::prelude::SessionContext {
    let inverted = Arc::new(InvertedIndexCache::new(16 * 1024 * 1024));
    let bloom = Arc::new(BloomFilterCache::new(16 * 1024 * 1024));
    let source = Arc::new(IcebergSegmentSource::new(
        Arc::clone(&registry),
        Arc::new(StarTreeIndexCache::new(0)),
        data_dir.join("artifacts"),
    ));
    let planner = StarTreePlanner::new(Arc::clone(catalog)).with_iceberg_segment_source(source);
    let optimizer =
        StarTreeOptimizer::new(Arc::clone(catalog)).with_iceberg_registry(Arc::clone(&registry));
    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(planner)],
    };
    let parts = SessionParts::new(optimizer, query_planner, sink);
    let ctx = build_session(parts).expect("session");
    ctx.catalog("datafusion")
        .expect("catalog")
        .register_schema(
            "public",
            Arc::new(
                OlapSchema::new(
                    Arc::clone(catalog),
                    Arc::clone(&inverted),
                    Arc::clone(&bloom),
                    None,
                )
                .with_bitmap_registry(bitmaps),
            ),
        )
        .expect("schema");
    ctx
}

/// An empty foreign table must also be pinned at resolution: a commit that
/// lands before physical planning is invisible to that statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_foreign_table_is_pinned_at_resolution() {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    let catalog = common::new_harness_catalog(&data_dir);
    let sink = common::local_warehouse_sink(&data_dir).await;
    sink.create_table(
        &catalog,
        "empty_events",
        &schema(),
        flaredb_engine::table_settings::TableSettings::default(),
    )
    .await
    .expect("create empty table");
    let bitmaps = new_bitmap_registry();
    let (ctx, _inverted, _providers) = common::create_test_session_with_bitmaps(
        &catalog,
        &data_dir,
        None,
        None,
        None,
        Arc::clone(&sink),
        bitmaps,
    );
    attach_iceberg_catalog_from_handle(&ctx, "lake", sink.catalog())
        .await
        .expect("attach");

    let sql = "SELECT COUNT(*) FROM lake.flaredb.empty_events";
    let dataframe = ctx.sql(sql).await.expect("logical plan");
    // A commit lands after resolution, before physical planning.
    common::seal_plain(
        &sink,
        &data_dir,
        "empty_events",
        schema(),
        vec![batch(&[1, 2, 3])],
        0,
        2,
    )
    .await;
    let plan = dataframe
        .create_physical_plan()
        .await
        .expect("physical plan");
    let batches = collect(plan, ctx.task_ctx()).await.expect("collect");
    assert_eq!(
        batches
            .iter()
            .map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("count")
                    .value(0)
            })
            .sum::<i64>(),
        0,
        "the empty table was pinned while empty"
    );
    assert_eq!(
        count(&ctx, sql).await,
        3,
        "a statement planned after the commit sees the rows"
    );
}

/// A foreign Iceberg aggregate with a `Ready` artifact bound to the provider's
/// pinned snapshot must use the index and return the ground-truth result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ready_foreign_star_tree_serves_the_pinned_snapshot_from_the_index() {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    let catalog = common::new_harness_catalog(&data_dir);
    let sink = common::local_warehouse_sink(&data_dir).await;
    let events = events_schema();
    sink.create_table(
        &catalog,
        "events",
        &events,
        flaredb_engine::table_settings::TableSettings::default(),
    )
    .await
    .expect("create table");
    let initial = events_batch(&[("US", 10), ("DE", 20), ("US", 30)]);
    common::seal_plain(
        &sink,
        &data_dir,
        "events",
        Arc::clone(&events),
        vec![initial.clone()],
        0,
        0,
    )
    .await;
    let snapshot = sink.current_snapshot_id("events").await.expect("snapshot");

    let s3 = common::in_memory_s3_config("foreign-index");
    let registry = Arc::new(IcebergStarTreeRegistry::new());
    registry
        .register_catalog("lake", sink.catalog(), Some(Arc::clone(&s3)))
        .expect("register catalog");
    registry
        .set_index_store(Arc::clone(&s3), "index-store")
        .expect("index store");
    publish_ready_foreign_artifact(
        &registry,
        &s3,
        "lake",
        sink.namespace().to_url_string(),
        "events",
        snapshot,
        &star_tree_config(),
        &[initial],
    )
    .await;

    let ctx = star_tree_session(
        &catalog,
        &data_dir,
        Arc::clone(&sink),
        new_bitmap_registry(),
        Arc::clone(&registry),
    );
    attach_iceberg_catalog_from_handle(&ctx, "lake", sink.catalog())
        .await
        .expect("attach");

    let sql = "SELECT country, SUM(duration_ms) FROM lake.flaredb.events GROUP BY country";
    let plan = ctx
        .sql(sql)
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("physical plan");
    let path = extract_query_path(&plan);
    assert_eq!(
        path.path,
        QueryPath::SegmentQuery,
        "the Ready artifact must serve the foreign aggregate: {path:?}"
    );
    assert!(
        path.indexed_segments > 0,
        "at least one indexed segment: {path:?}"
    );
    assert_eq!(
        path.scan_segments, 0,
        "the index must answer without a raw scan: {path:?}"
    );
    let batches = collect(plan, ctx.task_ctx()).await.expect("collect");
    assert_eq!(
        collect_sums(&batches),
        vec![("DE".to_owned(), 20), ("US".to_owned(), 40)],
        "the index result must match the pinned snapshot"
    );
}

/// One statement reads one pinned snapshot: an indexed aggregate and a raw
/// scan of the same foreign table, with a commit landing between resolution
/// and physical planning. If physical planning loads the table itself, the
/// aggregate side sees the later snapshot while the raw side stays pinned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_indexed_aggregate_and_a_raw_scan_share_the_pinned_snapshot() {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    let catalog = common::new_harness_catalog(&data_dir);
    let sink = common::local_warehouse_sink(&data_dir).await;
    let events = events_schema();
    sink.create_table(
        &catalog,
        "events",
        &events,
        flaredb_engine::table_settings::TableSettings::default(),
    )
    .await
    .expect("create table");
    let initial = events_batch(&[("US", 10), ("DE", 20)]);
    common::seal_plain(
        &sink,
        &data_dir,
        "events",
        Arc::clone(&events),
        vec![initial.clone()],
        0,
        0,
    )
    .await;
    let pinned = sink.current_snapshot_id("events").await.expect("snapshot");
    let s3 = common::in_memory_s3_config("foreign-index");
    let registry = Arc::new(IcebergStarTreeRegistry::new());
    registry
        .register_catalog("lake", sink.catalog(), Some(Arc::clone(&s3)))
        .expect("register catalog");
    registry
        .set_index_store(Arc::clone(&s3), "index-store")
        .expect("index store");
    publish_ready_foreign_artifact(
        &registry,
        &s3,
        "lake",
        sink.namespace().to_url_string(),
        "events",
        pinned,
        &star_tree_config(),
        &[initial.clone()],
    )
    .await;

    let ctx = star_tree_session(
        &catalog,
        &data_dir,
        Arc::clone(&sink),
        new_bitmap_registry(),
        Arc::clone(&registry),
    );
    attach_iceberg_catalog_from_handle(&ctx, "lake", sink.catalog())
        .await
        .expect("attach");

    let sql = "SELECT a.country, a.total, b.c FROM \
         (SELECT country, SUM(duration_ms) AS total FROM lake.flaredb.events GROUP BY country) a \
         CROSS JOIN \
         (SELECT COUNT(*) AS c FROM lake.flaredb.events WHERE country = 'US') b";
    let dataframe = ctx.sql(sql).await.expect("logical plan");

    // A later commit between resolution and physical planning, with a Ready
    // artifact for the NEW snapshot too: loading "current" at physical planning
    // would therefore serve different data, while the pinned path cannot.
    let added = events_batch(&[("US", 100), ("JP", 300), ("DE", 200)]);
    common::seal_plain(
        &sink,
        &data_dir,
        "events",
        Arc::clone(&events),
        vec![added.clone()],
        0,
        2,
    )
    .await;
    let newer = sink
        .current_snapshot_id("events")
        .await
        .expect("newer snapshot");
    let all =
        datafusion::arrow::compute::concat_batches(&events, &[initial, added]).expect("concat");
    publish_ready_foreign_artifact(
        &registry,
        &s3,
        "lake",
        sink.namespace().to_url_string(),
        "events",
        newer,
        &star_tree_config(),
        &[all],
    )
    .await;

    let plan = dataframe
        .create_physical_plan()
        .await
        .expect("physical plan");
    assert_eq!(
        extract_query_path(&plan).path,
        QueryPath::SegmentQuery,
        "the aggregate side must use the index"
    );
    let batches = collect(plan, ctx.task_ctx()).await.expect("collect");
    assert_eq!(
        collect_country_total_counts(&batches),
        vec![("DE".to_owned(), 20, 1), ("US".to_owned(), 10, 1),],
        "both sides must read the snapshot resolved before the commit"
    );
}

/// An artifact bound to an older snapshot than the provider's pinned one must
/// not rewrite; the pinned snapshot is scanned correctly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_artifact_for_an_older_snapshot_does_not_rewrite() {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    let catalog = common::new_harness_catalog(&data_dir);
    let sink = common::local_warehouse_sink(&data_dir).await;
    let events = events_schema();
    sink.create_table(
        &catalog,
        "events",
        &events,
        flaredb_engine::table_settings::TableSettings::default(),
    )
    .await
    .expect("create table");
    let initial = events_batch(&[("US", 10)]);
    common::seal_plain(
        &sink,
        &data_dir,
        "events",
        Arc::clone(&events),
        vec![initial.clone()],
        0,
        0,
    )
    .await;
    let older = sink.current_snapshot_id("events").await.expect("snapshot");
    let s3 = common::in_memory_s3_config("foreign-index");
    let registry = Arc::new(IcebergStarTreeRegistry::new());
    registry
        .register_catalog("lake", sink.catalog(), Some(Arc::clone(&s3)))
        .expect("register catalog");
    registry
        .set_index_store(Arc::clone(&s3), "index-store")
        .expect("index store");
    publish_ready_foreign_artifact(
        &registry,
        &s3,
        "lake",
        sink.namespace().to_url_string(),
        "events",
        older,
        &star_tree_config(),
        &[initial],
    )
    .await;
    common::seal_plain(
        &sink,
        &data_dir,
        "events",
        Arc::clone(&events),
        vec![events_batch(&[("JP", 300)])],
        0,
        1,
    )
    .await;

    let ctx = star_tree_session(
        &catalog,
        &data_dir,
        Arc::clone(&sink),
        new_bitmap_registry(),
        Arc::clone(&registry),
    );
    attach_iceberg_catalog_from_handle(&ctx, "lake", sink.catalog())
        .await
        .expect("attach");

    let sql = "SELECT country, SUM(duration_ms) FROM lake.flaredb.events GROUP BY country";
    let plan = ctx
        .sql(sql)
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("physical plan");
    assert_eq!(
        extract_query_path(&plan).path,
        QueryPath::DataFusionScan,
        "an artifact for another snapshot must not rewrite"
    );
    let batches = collect(plan, ctx.task_ctx()).await.expect("collect");
    assert_eq!(
        collect_sums(&batches),
        vec![("JP".to_owned(), 300), ("US".to_owned(), 10)],
        "the plain scan reads the pinned current snapshot"
    );
}

/// `AVG` of a foreign table comes from the artifact, with the column names,
/// types and values `DataFusion` gives over the same rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ready_foreign_star_tree_serves_an_average() {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    let catalog = common::new_harness_catalog(&data_dir);
    let sink = common::local_warehouse_sink(&data_dir).await;
    let events = events_schema();
    sink.create_table(
        &catalog,
        "events",
        &events,
        flaredb_engine::table_settings::TableSettings::default(),
    )
    .await
    .expect("create table");
    let initial = events_batch(&[("US", 10), ("DE", 21), ("US", 35), ("DE", 22)]);
    common::seal_plain(
        &sink,
        &data_dir,
        "events",
        Arc::clone(&events),
        vec![initial.clone()],
        0,
        0,
    )
    .await;
    let snapshot = sink.current_snapshot_id("events").await.expect("snapshot");

    let s3 = common::in_memory_s3_config("foreign-average");
    let registry = Arc::new(IcebergStarTreeRegistry::new());
    registry
        .register_catalog("lake", sink.catalog(), Some(Arc::clone(&s3)))
        .expect("register catalog");
    registry
        .set_index_store(Arc::clone(&s3), "index-store")
        .expect("index store");
    let mut config = star_tree_config();
    config.metric_aggregations[0]
        .functions
        .push(AggregationFunction::Avg);
    publish_ready_foreign_artifact(
        &registry,
        &s3,
        "lake",
        sink.namespace().to_url_string(),
        "events",
        snapshot,
        &config,
        std::slice::from_ref(&initial),
    )
    .await;

    let ctx = star_tree_session(
        &catalog,
        &data_dir,
        Arc::clone(&sink),
        new_bitmap_registry(),
        Arc::clone(&registry),
    );
    attach_iceberg_catalog_from_handle(&ctx, "lake", sink.catalog())
        .await
        .expect("attach");
    let oracle = common::oracle_session();
    oracle.register_batch("events", initial).expect("oracle");

    for (sql, expected_sql) in [
        (
            "SELECT AVG(duration_ms) AS a, SUM(duration_ms) AS s FROM lake.flaredb.events",
            "SELECT AVG(duration_ms) AS a, SUM(duration_ms) AS s FROM events",
        ),
        (
            "SELECT country, AVG(duration_ms) AS a FROM lake.flaredb.events \
             GROUP BY country ORDER BY country",
            "SELECT country, AVG(duration_ms) AS a FROM events GROUP BY country ORDER BY country",
        ),
    ] {
        let frame = ctx.sql(sql).await.expect("plan");
        let plan = frame.create_physical_plan().await.expect("physical plan");
        let path = extract_query_path(&plan);
        assert_eq!(path.path, QueryPath::SegmentQuery, "{sql}: {path:?}");
        assert!(path.indexed_segments > 0, "{sql}: {path:?}");
        assert_eq!(path.scan_segments, 0, "{sql}: {path:?}");
        let actual = collect(plan, ctx.task_ctx()).await.expect("collect");
        let expected = oracle
            .sql(expected_sql)
            .await
            .expect("oracle plan")
            .collect()
            .await
            .expect("oracle rows");
        let render = |batches: &[RecordBatch]| {
            let schema = batches[0].schema();
            let columns: Vec<_> = schema
                .fields()
                .iter()
                .map(|f| (f.name().clone(), f.data_type().clone()))
                .collect();
            let rows = datafusion::arrow::util::pretty::pretty_format_batches(batches)
                .expect("format")
                .to_string();
            (columns, rows)
        };
        assert_eq!(render(&actual), render(&expected), "{sql}");
    }
}

fn events_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("country", DataType::Utf8, false),
        Field::new("duration_ms", DataType::Int64, false),
    ]))
}

fn events_batch(rows: &[(&str, i64)]) -> RecordBatch {
    RecordBatch::try_new(
        events_schema(),
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|(country, _)| *country).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|(_, value)| *value).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("events batch")
}

fn star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["country".to_owned()],
        metric_aggregations: vec![MetricAggregation {
            column: "duration_ms".to_owned(),
            functions: vec![AggregationFunction::Sum],
        }],
        max_leaf_records: 10,
    }
}

async fn upload_foreign_artifact(
    s3: &Arc<flaredb_engine::object_storage::ObjectStorageConfig>,
    key: &str,
    config: &StarTreeConfig,
    batches: &[RecordBatch],
) -> Arc<str> {
    let tmp = tempfile::Builder::new()
        .prefix("foreign-ready-")
        .suffix(".idx")
        .tempfile()
        .expect("temp artifact");
    let memory = flaredb_engine::index_memory::BuildMemory::unbounded();
    let mut parts = flaredb_engine::star_tree::merge::StarTreeParts::new(
        config,
        &std::env::temp_dir(),
        &memory,
    )
    .expect("create the index staging directory");
    parts.add(batches).expect("index the rows");
    parts.finish(tmp.path()).expect("build artifact index");
    let bytes = std::fs::read(tmp.path()).expect("read artifact");
    flaredb_engine::object_storage::put_object_bytes(s3, key, bytes)
        .await
        .expect("upload artifact");
    Arc::from(format!("s3://{}/{}", s3.bucket, key).as_str())
}

async fn publish_ready_foreign_artifact(
    registry: &Arc<IcebergStarTreeRegistry>,
    s3: &Arc<flaredb_engine::object_storage::ObjectStorageConfig>,
    catalog: &str,
    namespace: String,
    table: &str,
    snapshot: i64,
    config: &StarTreeConfig,
    batches: &[RecordBatch],
) {
    let config_hash = crate::common::config_hash(config, &batches[0].schema());
    let key = artifact_key(
        "index-store",
        catalog,
        &namespace,
        table,
        snapshot,
        &config_hash,
        &uuid::Uuid::new_v4().to_string(),
    );
    let url = upload_foreign_artifact(s3, &key, config, batches).await;
    let qualified = format!("{catalog}.{namespace}.{table}");
    registry.register_config(&qualified, config.clone(), snapshot);
    assert!(
        registry.mark_ready(&qualified, snapshot, config, url),
        "the configured build must publish"
    );
}

fn collect_sums(batches: &[RecordBatch]) -> Vec<(String, i64)> {
    let mut rows = Vec::new();
    for batch in batches {
        let countries = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country");
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum");
        for i in 0..batch.num_rows() {
            rows.push((countries.value(i).to_owned(), sums.value(i)));
        }
    }
    rows.sort();
    rows
}

fn collect_country_total_counts(batches: &[RecordBatch]) -> Vec<(String, i64, i64)> {
    let mut rows = Vec::new();
    for batch in batches {
        let countries = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country");
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum");
        let counts = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count");
        for i in 0..batch.num_rows() {
            rows.push((
                countries.value(i).to_owned(),
                sums.value(i),
                counts.value(i),
            ));
        }
    }
    rows.sort();
    rows
}

/// The rewrite's chosen artifact is the one planned: changing the registered
/// config/artifact between `ctx.sql` and `create_physical_plan` must not change
/// the index a started statement reads (and must never mix configs).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_artifact_chosen_by_the_rewrite_is_the_one_planned() {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    let catalog = common::new_harness_catalog(&data_dir);
    let sink = common::local_warehouse_sink(&data_dir).await;
    let events = events_schema();
    sink.create_table(
        &catalog,
        "events",
        &events,
        flaredb_engine::table_settings::TableSettings::default(),
    )
    .await
    .expect("create table");
    let initial = events_batch(&[("US", 10)]);
    common::seal_plain(
        &sink,
        &data_dir,
        "events",
        Arc::clone(&events),
        vec![initial.clone()],
        0,
        0,
    )
    .await;
    let snapshot = sink.current_snapshot_id("events").await.expect("snapshot");
    let s3 = common::in_memory_s3_config("foreign-index");
    let registry = Arc::new(IcebergStarTreeRegistry::new());
    registry
        .register_catalog("lake", sink.catalog(), Some(Arc::clone(&s3)))
        .expect("register catalog");
    registry
        .set_index_store(Arc::clone(&s3), "index-store")
        .expect("index store");
    publish_ready_foreign_artifact(
        &registry,
        &s3,
        "lake",
        sink.namespace().to_url_string(),
        "events",
        snapshot,
        &star_tree_config(),
        &[initial],
    )
    .await;

    let ctx = star_tree_session(
        &catalog,
        &data_dir,
        Arc::clone(&sink),
        new_bitmap_registry(),
        Arc::clone(&registry),
    );
    attach_iceberg_catalog_from_handle(&ctx, "lake", sink.catalog())
        .await
        .expect("attach");

    let sql = "SELECT country, SUM(duration_ms) FROM lake.flaredb.events GROUP BY country";
    let dataframe = ctx.sql(sql).await.expect("logical plan");
    // `DataFrame::create_physical_plan` runs the optimizer itself, so optimize
    // first to make the rewrite (and its chosen artifact) concrete.
    let state = ctx.state();
    let optimized = state
        .optimize(dataframe.logical_plan())
        .expect("optimize logical plan");

    // Re-register a different config with a different artifact for the SAME
    // snapshot after the rewrite and before physical planning. The started
    // statement must keep the artifact its rewrite chose (US 10), not this
    // one (US 999).
    let mut changed = star_tree_config();
    changed.metric_aggregations[0]
        .functions
        .push(AggregationFunction::Count);
    // Production key derivation gives every build a unique URL, so publishing
    // the replacement cannot overwrite the statement's captured bytes.
    publish_ready_foreign_artifact(
        &registry,
        &s3,
        "lake",
        sink.namespace().to_url_string(),
        "events",
        snapshot,
        &changed,
        &[events_batch(&[("US", 999)])],
    )
    .await;

    let plan = state
        .create_physical_plan(&optimized)
        .await
        .expect("physical plan");
    let batches = collect(plan, ctx.task_ctx()).await.expect("collect");
    assert_eq!(
        collect_sums(&batches),
        vec![("US".to_owned(), 10)],
        "the started statement keeps the artifact/config its rewrite chose"
    );
}

/// A Ready artifact is not enough when its catalog was never registered with
/// the registry: the node cannot be routed, so it must scan rather than fail
/// in physical planning with a misrouted capture.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ready_artifact_for_an_unregistered_catalog_does_not_rewrite() {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    let catalog = common::new_harness_catalog(&data_dir);
    let sink = common::local_warehouse_sink(&data_dir).await;
    let events = events_schema();
    sink.create_table(
        &catalog,
        "events",
        &events,
        flaredb_engine::table_settings::TableSettings::default(),
    )
    .await
    .expect("create table");
    let initial = events_batch(&[("US", 10), ("DE", 20)]);
    common::seal_plain(
        &sink,
        &data_dir,
        "events",
        Arc::clone(&events),
        vec![initial.clone()],
        0,
        0,
    )
    .await;
    let snapshot = sink.current_snapshot_id("events").await.expect("snapshot");
    let s3 = common::in_memory_s3_config("foreign-index");
    let registry = Arc::new(IcebergStarTreeRegistry::new());
    // Deliberately NOT registered: registry.has_catalog("lake") stays false.
    registry
        .set_index_store(Arc::clone(&s3), "index-store")
        .expect("index store");
    publish_ready_foreign_artifact(
        &registry,
        &s3,
        "lake",
        sink.namespace().to_url_string(),
        "events",
        snapshot,
        &star_tree_config(),
        &[initial],
    )
    .await;

    let ctx = star_tree_session(
        &catalog,
        &data_dir,
        Arc::clone(&sink),
        new_bitmap_registry(),
        Arc::clone(&registry),
    );
    attach_iceberg_catalog_from_handle(&ctx, "lake", sink.catalog())
        .await
        .expect("attach");

    let sql = "SELECT country, SUM(duration_ms) FROM lake.flaredb.events GROUP BY country";
    let plan = ctx
        .sql(sql)
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("the unregistered catalog must scan, not fail planning");
    assert_eq!(
        extract_query_path(&plan).path,
        QueryPath::DataFusionScan,
        "an unregistered catalog cannot route a foreign capture"
    );
    let batches = collect(plan, ctx.task_ctx()).await.expect("collect");
    assert_eq!(
        collect_sums(&batches),
        vec![("DE".to_owned(), 20), ("US".to_owned(), 10)],
        "the plain scan returns the correct result"
    );
}

/// Rebuilding the same snapshot after DROP+CREATE STARTREE must serve the new
/// config's bytes: production keys include the config fingerprint and a unique
/// build id, and the local cache is keyed by the artifact URL, so the C1 object
/// is never reused for C2.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rebuilding_the_same_snapshot_serves_the_new_config_artifact() {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    let catalog = common::new_harness_catalog(&data_dir);
    let sink = common::local_warehouse_sink(&data_dir).await;
    let events = events_schema();
    sink.create_table(
        &catalog,
        "events",
        &events,
        flaredb_engine::table_settings::TableSettings::default(),
    )
    .await
    .expect("create table");
    let rows = events_batch(&[("US", 10), ("DE", 20)]);
    common::seal_plain(
        &sink,
        &data_dir,
        "events",
        Arc::clone(&events),
        vec![rows.clone()],
        0,
        0,
    )
    .await;
    let snapshot = sink.current_snapshot_id("events").await.expect("snapshot");
    let s3 = common::in_memory_s3_config("foreign-index");
    let registry = Arc::new(IcebergStarTreeRegistry::new());
    registry
        .register_catalog("lake", sink.catalog(), Some(Arc::clone(&s3)))
        .expect("register catalog");
    registry
        .set_index_store(Arc::clone(&s3), "index-store")
        .expect("index store");
    let c1 = star_tree_config();
    let namespace = sink.namespace().to_url_string();
    publish_ready_foreign_artifact(
        &registry,
        &s3,
        "lake",
        namespace.clone(),
        "events",
        snapshot,
        &c1,
        &[rows.clone()],
    )
    .await;

    let ctx = star_tree_session(
        &catalog,
        &data_dir,
        Arc::clone(&sink),
        new_bitmap_registry(),
        Arc::clone(&registry),
    );
    attach_iceberg_catalog_from_handle(&ctx, "lake", sink.catalog())
        .await
        .expect("attach");
    assert_eq!(
        count(&ctx, "SELECT SUM(duration_ms) FROM lake.flaredb.events").await,
        30,
        "C1 SUM works before the rebuild"
    );

    // DROP + CREATE STARTREE with a new config (SUM + COUNT), same snapshot.
    let qualified = format!("lake.{namespace}.events");
    registry.drop_config(&qualified);
    let mut c2 = c1.clone();
    c2.metric_aggregations[0]
        .functions
        .push(AggregationFunction::Count);
    publish_ready_foreign_artifact(
        &registry,
        &s3,
        "lake",
        namespace,
        "events",
        snapshot,
        &c2,
        &[rows],
    )
    .await;

    let sql = "SELECT COUNT(duration_ms) FROM lake.flaredb.events";
    let plan = ctx
        .sql(sql)
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("physical plan");
    assert_eq!(
        extract_query_path(&plan).path,
        QueryPath::SegmentQuery,
        "the rebuilt C2 artifact must serve"
    );
    let batches = collect(plan, ctx.task_ctx()).await.expect("collect");
    let total: i64 = batches
        .iter()
        .map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count")
                .value(0)
        })
        .sum();
    assert_eq!(total, 2, "the C2-only metric comes from the C2 artifact");
}
