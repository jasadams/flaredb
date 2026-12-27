//! FLA-267: pruning on float statistics keeps every row the query's own filter
//! keeps: a `Float32` value is compared as `f32`, and a `NaN` hides no row.

use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{Float32Array, Float64Array, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::prelude::SessionContext;
use flaredb_engine::catalog::Catalog;
use tempfile::TempDir;

use crate::common::{self, SealSpec, seal_with};

// Neither value of either segment is exact in f64, so reading a literal's text
// as f64 puts it just outside the segment's range.
const SEGMENTS: [[(i64, f32); 2]; 2] = [[(1, -3.7), (2, -0.1)], [(3, 0.1), (4, 3.7)]];

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("f", DataType::Float32, false),
    ]))
}

fn batch(rows: &[(i64, f32)]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(Float32Array::from_iter_values(rows.iter().map(|row| row.1))),
        ],
    )
    .expect("batch")
}

async fn ids(ctx: &SessionContext, condition: &str) -> Vec<i64> {
    let sql = format!("SELECT id FROM t WHERE {condition} ORDER BY id");
    let batches = ctx
        .sql(&sql)
        .await
        .expect(&sql)
        .collect()
        .await
        .expect(&sql);
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("ids")
                .values()
                .to_vec()
        })
        .collect()
}

fn real(value: f32) -> String {
    format!("arrow_cast({value}, 'Float32')")
}

/// Every value, the smallest and largest of its two-row segment, by `=` and by
/// `IN`.
async fn assert_every_edge_is_found(ctx: &SessionContext) {
    for (id, value) in SEGMENTS.into_iter().flatten() {
        let value = real(value);
        assert_eq!(ids(ctx, &format!("f = {value}")).await, [id], "= {value}");
        for list in [
            format!("f IN ({value})"),
            format!(
                "f IN ({value}, {}, {}, {})",
                real(9.1),
                real(9.2),
                real(9.3)
            ),
        ] {
            assert_eq!(ids(ctx, &list).await, [id], "{list}");
        }
    }
    let all: Vec<String> = SEGMENTS
        .into_iter()
        .flatten()
        .map(|row| real(row.1))
        .collect();
    let list = format!("f IN ({})", all.join(", "));
    assert_eq!(ids(ctx, &list).await, [1, 2, 3, 4], "{list}");
    let count = format!("SELECT COUNT(*) FROM t WHERE {list}");
    let counted = ctx.sql(&count).await.expect("count").collect().await;
    let counted = counted.expect("count");
    assert_eq!(
        counted[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count")
            .value(0),
        4
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_float32_at_the_edge_of_a_saved_segment_is_found() {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    let sink = common::local_warehouse_sink(&data_dir).await;
    let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
    sink.create_table(&catalog, "t", &schema(), Default::default())
        .await
        .expect("create table");
    for (offset, rows) in (1..).zip(SEGMENTS) {
        let spec = SealSpec::new(&data_dir, "t", schema(), vec![batch(&rows)], 0, offset);
        let segment = seal_with(&sink, spec).await;
        catalog
            .write()
            .expect("catalog")
            .add_segment("t", segment)
            .expect("add segment");
    }
    let (ctx, _inverted, _providers) = common::create_test_session_with_bitmaps(
        &catalog,
        &data_dir,
        None,
        None,
        None,
        sink,
        flaredb_engine::bitmap_registry::new_bitmap_registry(),
    );

    assert_every_edge_is_found(&ctx).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_float32_at_the_edge_of_rows_in_memory_is_found() {
    let partitions = SEGMENTS.map(|rows| vec![batch(&rows)]);
    let (_tmp, ctx) = common::live_session(&schema(), &partitions).await;

    assert_every_edge_is_found(&ctx).await;
}

/// A table `t(id, f Float64)` of one streaming partition holding `values`, one
/// append per group.
async fn doubles(values: &[&[f64]]) -> (TempDir, SessionContext) {
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("f", DataType::Float64, false),
    ]));
    let mut id = 0_i64;
    let batches = values
        .iter()
        .map(|group| {
            let ids = id..id + i64::try_from(group.len()).expect("rows");
            id = ids.end;
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from_iter_values(ids)),
                    Arc::new(Float64Array::from(group.to_vec())),
                ],
            )
            .expect("batch")
        })
        .collect();
    common::live_session(&schema, &[batches]).await
}

/// `NaN` sorts above every number in the query's filter.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nan_in_memory_does_not_hide_rows() {
    let (_tmp, ctx) = doubles(&[&[1.0], &[f64::NAN]]).await;
    assert_eq!(ids(&ctx, "f > 100.0").await, [1]);

    let (_tmp, ctx) = doubles(&[&[1.0, f64::NAN]]).await;
    assert_eq!(ids(&ctx, "f IN (1.0, 2.0, 3.0, 4.0)").await, [0]);
}
