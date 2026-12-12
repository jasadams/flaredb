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
