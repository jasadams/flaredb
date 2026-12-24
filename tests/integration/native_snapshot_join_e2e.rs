//! FLA-243: one native table view per SQL statement, shared by both sides of a
//! self-join, even when a seal lands between planning and execution.
//!
//! Resolution (DataFusion's `statement_to_plan`) captures the table once and
//! hands the same capture to the `DataFusionScan` provider and to the extension
//! planner. The plan below is built before the seal commits the new hot row;
//! executing it afterwards must still read the pre-seal rows on both sides. A
//! fresh statement sees the sealed row.

use crate::common;

use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::physical_plan::collect;
use rust_olap::ingestion::live_table::LiveTable;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn batch(ids: &[i64]) -> RecordBatch {
    RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(ids.to_vec()))])
        .expect("native fixture batch")
}

/// A cross join `COUNT(*)` with a filter, so DataFusion cannot fold the count
/// from statistics: the plan must read both sides.
const SELF_JOIN: &str =
    "SELECT COUNT(*) FROM events a CROSS JOIN events b WHERE a.id >= 0 AND b.id >= 0";

fn scalar(batches: &[RecordBatch]) -> i64 {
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
async fn a_native_self_join_reads_one_snapshot_while_a_seal_lands() {
    let tmp = tempfile::TempDir::new().expect("temp dir");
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
    .expect("create table");
    // One sealed row plus one live hot row: a statement planned now sees 2 rows
    // per side of the self-join.
    let sealed = common::seal_plain(
        &sink,
        &data_dir,
        "events",
        schema(),
        vec![batch(&[1])],
        0,
        0,
    )
    .await;
    catalog
        .write()
        .expect("catalog")
        .add_segment("events", sealed)
        .expect("add sealed segment");

    let source = Arc::new(rust_olap::ingestion::mutable_segment::MutableSegment::new(
        schema(),
        0,
        1,
    ));
    source.append(batch(&[2]), 1).expect("hot row");
    let cache = Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0));
    let cold = Vec::new();
    let provider = Arc::new(
        LiveTable::new(
            schema(),
            cold,
            Arc::new(std::sync::RwLock::new(vec![Arc::clone(&source)])),
            cache,
        )
        .expect("mutable provider")
        .with_bitmap_registry(rust_olap::bitmap_registry::new_bitmap_registry()),
    );
    provider
        .refresh_from_catalog(&catalog, "events")
        .expect("refresh");
    let bitmaps = rust_olap::bitmap_registry::new_bitmap_registry();
    let (ctx, _inverted, _providers) = common::create_test_session_with_bitmaps(
        &catalog,
        &data_dir,
        None,
        None,
        None,
        Arc::clone(&sink),
        bitmaps,
    );
    ctx.register_table(
        "public.events",
        Arc::new(rust_olap::table_provider::FlareTable::live(Arc::clone(
            &provider,
        ))) as Arc<dyn datafusion::catalog::TableProvider>,
    )
    .expect("register provider");

    // Resolution captures one view (the sealed row plus the hot row), shared by
    // both aliases and by the extension planner.
    let dataframe = ctx.sql(SELF_JOIN).await.expect("logical plan");

    // A writer seal lands between resolution and physical planning: the second
    // hot row is appended, sealed as its own segment and published.
    source.append(batch(&[3]), 2).expect("second hot row");
    let (captured, offset) = source.freeze_capture().expect("freeze");
    let second = common::seal_with(
        &sink,
        common::SealSpec::new(&data_dir, "events", schema(), captured.to_vec(), 0, offset),
    )
    .await;
    {
        let mut catalog = catalog.write().expect("catalog");
        catalog
            .add_segment("events", second)
            .expect("add second segment");
    }
    provider
        .publish_sealed(&catalog, "events", &source)
        .expect("publish seal");
    let plan = dataframe
        .create_physical_plan()
        .await
        .expect("physical plan");

    let frozen = scalar(&collect(plan, ctx.task_ctx()).await.expect("collect"));
    assert_eq!(
        frozen, 4,
        "both side of the self-join must read the captured 2 rows; a side \
         re-captured at execution would see 3 rows"
    );
    let fresh = scalar(
        &ctx.sql(SELF_JOIN)
            .await
            .expect("fresh plan")
            .collect()
            .await
            .expect("fresh collect"),
    );
    assert_eq!(
        fresh, 9,
        "a statement planned after the seal sees 3 rows per side"
    );
}

/// The aggregate path: each scalar subquery is rewritten to a `SegmentQuery`
/// node, whose physical plan must build from the capture resolution made, not
/// from a fresh physical-planning capture.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aggregate_aliases_read_the_capture_taken_at_resolution() {
    let h = common::OptimizationTestHarness::builder()
        .table("events", "id\n1\n1\n")
        .inverted_index_columns(vec!["id".to_owned()])
        .mutable_segment("id\n1\n")
        .build()
        .await;
    // Two aggregate scans of the one table reference in one statement. Both
    // rewrite to `SegmentQuery`; a seal lands before physical planning.
    let sql = "SELECT COUNT(*) FROM events WHERE id = 1 UNION ALL SELECT COUNT(*) FROM events WHERE id = 1";
    // Resolution captures the sealed rows plus the one hot row for both nodes.
    let dataframe = h.ctx.sql(sql).await.expect("logical plan");
    let source = h.mutable_segment.as_ref().expect("live segment");
    let provider = h.mutable_provider.as_ref().expect("live provider");
    let hot_schema = source
        .snapshot()
        .expect("live snapshot")
        .first()
        .expect("hot batch")
        .schema();
    source
        .append(
            RecordBatch::try_new(hot_schema, vec![Arc::new(Int64Array::from(vec![1_i64]))])
                .expect("second hot row"),
            2,
        )
        .expect("append second hot row");
    let (captured, offset) = source.freeze_capture().expect("freeze");
    let config = h
        .catalog
        .read()
        .expect("catalog")
        .get_table("events")
        .expect("table")
        .star_tree_config()
        .cloned();
    let sink = h
        .ctx
        .state()
        .config()
        .get_extension::<rust_olap::iceberg_sink::IcebergSink>()
        .expect("sink");
    let metadata = common::seal_with(
        &sink,
        common::SealSpec::new(
            &h.tmp_dir.path().join("data"),
            "events",
            schema(),
            captured.to_vec(),
            0,
            offset,
        )
        .indexes(rust_olap::ingestion::flush::SealIndexConfig {
            star_tree: config.as_ref(),
            ..Default::default()
        }),
    )
    .await;
    {
        let mut catalog = h.catalog.write().expect("catalog");
        catalog
            .add_segment("events", metadata)
            .expect("add segment");
    }
    provider
        .publish_sealed(&h.catalog, "events", source)
        .expect("publish seal");
    let plan = dataframe
        .create_physical_plan()
        .await
        .expect("physical plan");

    let frozen = datafusion::physical_plan::collect(Arc::clone(&plan), h.ctx.task_ctx())
        .await
        .expect("collect");
    assert_eq!(
        scalar(&frozen),
        6,
        "both aggregate sides must build from the 3-row resolution capture"
    );
    let fresh = h
        .ctx
        .sql(sql)
        .await
        .expect("fresh plan")
        .collect()
        .await
        .expect("fresh collect");
    assert_eq!(
        scalar(&fresh),
        8,
        "a statement planned after the seal sees 4 rows per side"
    );
}

/// The capture and the live catalog settings must be the same table
/// generation. A DROP + CREATE between resolution and physical planning is an
/// error, not a mix of two generations.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_recreated_between_resolution_and_planning_fails_clearly() {
    let tmp = tempfile::TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    let catalog = common::new_harness_catalog(&data_dir);
    let sink = common::local_warehouse_sink(&data_dir).await;
    sink.create_table(
        &catalog,
        "events",
        &schema(),
        rust_olap::table_settings::TableSettings {
            upsert: Some(rust_olap::upsert::UpsertConfig {
                mode: rust_olap::upsert::UpsertMode::Full,
                primary_key_columns: vec!["id".to_owned()],
                comparison_column: None,
            }),
            // Only an aggregate the indexes take part in looks the table up
            // again while it is planned.
            inverted_columns: Some(vec!["id".to_owned()]),
            ..Default::default()
        },
    )
    .await
    .expect("create table");
    let sealed = common::seal_plain(
        &sink,
        &data_dir,
        "events",
        schema(),
        vec![batch(&[1])],
        0,
        0,
    )
    .await;
    catalog
        .write()
        .expect("catalog")
        .add_segment("events", sealed.clone())
        .expect("add segment");
    let bitmaps = rust_olap::bitmap_registry::new_bitmap_registry();
    rust_olap::bitmap_registry::register_bitmap(
        &bitmaps,
        "events",
        &sealed.id,
        roaring::RoaringBitmap::from_iter([0]),
    )
    .expect("validity");
    let (ctx, _inverted, _providers) = common::create_test_session_with_bitmaps(
        &catalog,
        &data_dir,
        None,
        None,
        None,
        Arc::clone(&sink),
        bitmaps,
    );

    // Resolution captures the original table generation.
    let dataframe = ctx
        .sql("SELECT COUNT(*) FROM events WHERE id = 1")
        .await
        .expect("logical plan");
    catalog
        .write()
        .expect("catalog")
        .drop_table("events")
        .expect("drop table");
    catalog
        .write()
        .expect("catalog")
        .create_table_with_settings(
            "events",
            &schema(),
            rust_olap::table_settings::TableSettings {
                upsert: Some(rust_olap::upsert::UpsertConfig {
                    mode: rust_olap::upsert::UpsertMode::Full,
                    primary_key_columns: vec!["id".to_owned()],
                    comparison_column: None,
                }),
                inverted_columns: Some(vec!["id".to_owned()]),
                ..Default::default()
            },
        )
        .expect("recreate table");

    let error = dataframe
        .create_physical_plan()
        .await
        .expect_err("a recreated table must fail physical planning");
    assert!(
        error
            .to_string()
            .contains("native table generation changed"),
        "names the generation change, got: {error}"
    );
}

/// A fully-qualified native reference (`datafusion.public.events`) is still a
/// native table: it must take the owned path, rewrite and return the same rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fully_qualified_native_reference_still_rewrites() {
    let h = common::build_events_harness().await;
    let bare = "SELECT event_date, SUM(duration_ms) FROM events GROUP BY event_date";
    let qualified =
        "SELECT event_date, SUM(duration_ms) FROM datafusion.public.events GROUP BY event_date";

    let plan = h
        .ctx
        .sql(qualified)
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("physical plan");
    let path = rust_olap::query_path::extract_query_path(&plan);
    assert_eq!(
        path.path,
        rust_olap::query_path::QueryPath::SegmentQuery,
        "a 3-part native reference must still be rewritten: {path:?}"
    );
    assert!(path.indexed_segments > 0, "index used: {path:?}");

    let qualified_rows = collect(plan, h.ctx.task_ctx())
        .await
        .expect("qualified collect");
    let bare_rows = h
        .ctx
        .sql(bare)
        .await
        .expect("bare plan")
        .collect()
        .await
        .expect("bare collect");
    // Without their headers: a column is named after the reference the query
    // used, as it is without the index.
    let render = |batches: &[RecordBatch]| {
        let mut rows = batches
            .iter()
            .flat_map(|batch| {
                (0..batch.num_rows()).map(|row| {
                    batch
                        .columns()
                        .iter()
                        .map(|column| {
                            datafusion::arrow::util::display::array_value_to_string(column, row)
                                .expect("render")
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect::<Vec<_>>();
        rows.sort();
        rows
    };
    assert_eq!(
        render(&qualified_rows),
        render(&bare_rows),
        "the 3-part native reference returns the same aggregate"
    );
    assert_eq!(
        qualified_rows[0].schema().field(1).name(),
        "sum(datafusion.public.events.duration_ms)"
    );
}
