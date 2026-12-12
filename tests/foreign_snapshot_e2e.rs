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

mod common;

use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::physical_plan::collect;
use rust_olap::bitmap_registry::new_bitmap_registry;
use rust_olap::iceberg_attach::attach_iceberg_catalog_from_handle;
use rust_olap::iceberg_startree::{IcebergSegmentSource, IcebergStarTreeRegistry};
use rust_olap::index_cache::{BloomFilterCache, InvertedIndexCache, StarTreeIndexCache};
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::schema_provider::OlapSchema;
use rust_olap::session::{SessionParts, build_session};
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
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
        rust_olap::table_settings::TableSettings::default(),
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
    catalog: &Arc<std::sync::RwLock<rust_olap::catalog::Catalog>>,
    data_dir: &std::path::Path,
    sink: Arc<rust_olap::iceberg_sink::IcebergSink>,
    bitmaps: rust_olap::bitmap_registry::BitmapRegistry,
    registry: Arc<IcebergStarTreeRegistry>,
) -> datafusion::prelude::SessionContext {
    let inverted = Arc::new(InvertedIndexCache::new(16 * 1024 * 1024));
    let bloom = Arc::new(BloomFilterCache::new(16 * 1024 * 1024));
    let metadata = Arc::new(ParquetMetadataCache::new(0));
    let source = Arc::new(IcebergSegmentSource::new(
        Arc::clone(&registry),
        Arc::new(StarTreeIndexCache::new(0)),
        data_dir.join("artifacts"),
    ));
    let planner = SegmentQueryPlanner::new(
        Arc::clone(catalog),
        data_dir.to_path_buf(),
        Arc::new(StarTreeIndexCache::new(0)),
        Some(Arc::clone(&inverted)),
        Some(Arc::clone(&bloom)),
        None,
        Arc::clone(&sink),
    )
    .with_bitmap_registry(bitmaps.clone())
    .with_iceberg_segment_source(source)
    .with_metadata_cache(Arc::clone(&metadata));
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
                    Arc::clone(&metadata),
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
        rust_olap::table_settings::TableSettings::default(),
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

/// Decision A: a foreign table still resolves to our snapshot-bound
/// `IcebergScanProvider`, so the optimizer's guard keeps foreign star-tree
/// rewrites OFF (as base production did) and the raw scan stays `IcebergScanExec`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ready_foreign_star_tree_does_not_take_the_segment_query_path() {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    let catalog = common::new_harness_catalog(&data_dir);
    let sink = common::local_warehouse_sink(&data_dir).await;
    let countries = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
        datafusion::arrow::datatypes::Field::new(
            "country",
            datafusion::arrow::datatypes::DataType::Utf8,
            false,
        ),
    ]));
    sink.create_table(
        &catalog,
        "countries",
        &countries,
        rust_olap::table_settings::TableSettings::default(),
    )
    .await
    .expect("create table");
    let rows = RecordBatch::try_new(
        Arc::clone(&countries),
        vec![Arc::new(datafusion::arrow::array::StringArray::from(vec![
            "US", "DE",
        ]))],
    )
    .expect("rows");
    common::seal_plain(
        &sink,
        &data_dir,
        "countries",
        Arc::clone(&countries),
        vec![rows],
        0,
        0,
    )
    .await;

    let qualified = "lake.flaredb.countries";
    let snapshot = sink
        .current_snapshot_id("countries")
        .await
        .expect("snapshot");
    let registry = Arc::new(IcebergStarTreeRegistry::new());
    registry
        .register_catalog("lake", sink.catalog(), None)
        .expect("register catalog");
    let config = StarTreeConfig {
        dimensions_split_order: vec!["country".to_owned()],
        metric_aggregations: vec![MetricAggregation {
            column: "*".to_owned(),
            functions: vec![AggregationFunction::Count],
        }],
        max_leaf_records: 10,
    };
    registry.register_config(qualified, config, snapshot);
    registry.mark_ready(qualified, snapshot, Arc::from("s3://index-store/x.idx"));
    registry.observe_current_snapshot(qualified, snapshot);
    assert!(
        registry.should_rewrite(qualified),
        "the test needs a servable foreign star-tree"
    );

    let bitmaps = new_bitmap_registry();
    let ctx = star_tree_session(
        &catalog,
        &data_dir,
        Arc::clone(&sink),
        bitmaps,
        Arc::clone(&registry),
    );
    attach_iceberg_catalog_from_handle(&ctx, "lake", sink.catalog())
        .await
        .expect("attach");

    let sql = "SELECT country, COUNT(*) FROM lake.flaredb.countries WHERE country = 'US' GROUP BY country";
    let plan = ctx
        .sql(sql)
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("physical plan");
    assert_ne!(
        rust_olap::query_path::extract_query_path(&plan).path,
        rust_olap::query_path::QueryPath::SegmentQuery,
        "the optimizer guard must keep the foreign star-tree rewrite off"
    );
    let text = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(true)
        .to_string();
    assert!(
        text.contains("IcebergScanExec"),
        "the raw foreign scan must stay on our IcebergScanExec: {text}"
    );
}
