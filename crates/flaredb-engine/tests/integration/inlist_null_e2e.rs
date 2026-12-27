//! `IN` combined with `NOT IN (.., NULL)` must return no rows (FLA-274):
//! `DataFusion` 55.1 merged the two lists and dropped the NULL.

use std::fmt::Write as _;

use crate::common;

use common::*;
use datafusion::arrow::array::Int64Array;
use datafusion::arrow::record_batch::RecordBatch;
use flaredb_engine::query_path::QueryPath;
use flaredb_engine::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use flaredb_engine::upsert::{UpsertConfig, UpsertMode};

const NONE: &str =
    "SELECT COUNT(*) FROM t WHERE (i = 100 OR i = 99) AND i NOT IN (5, 6, 7, 8, NULL)";
const ALL: &str = "SELECT COUNT(*) FROM t WHERE (i = 100 OR i = 99) AND i NOT IN (5, 6, 7, 8)";

/// 200 rows of `i = 100` and 200 of `i = 99`, with distinct keys.
fn rows() -> String {
    let mut csv = "id,i\n".to_owned();
    for id in 0..400 {
        writeln!(csv, "{id},{}", if id < 200 { 100 } else { 99 }).unwrap();
    }
    csv
}

fn count(batches: &[RecordBatch]) -> i64 {
    batches
        .iter()
        .filter(|batch| batch.num_rows() > 0)
        .map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("a count")
                .value(0)
        })
        .sum()
}

async fn assert_counts(h: &OptimizationTestHarness) {
    assert_eq!(count(&h.execute_sql(NONE).await), 0);
    assert_eq!(count(&h.execute_sql(ALL).await), 400);
}

#[tokio::test]
async fn sealed_rows() {
    let h = OptimizationTestHarness::builder()
        .table("t", &rows())
        .build()
        .await;
    assert_counts(&h).await;
}

#[tokio::test]
async fn with_a_star_tree() {
    let h = OptimizationTestHarness::builder()
        .table("t", &rows())
        .star_tree_config(StarTreeConfig {
            dimensions_split_order: vec!["i".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            }],
            max_leaf_records: 1,
        })
        .build()
        .await;
    h.assert_uses_index(ALL).await;
    assert_counts(&h).await;
}

#[tokio::test]
async fn with_an_inverted_index() {
    let h = OptimizationTestHarness::builder()
        .table("t", &rows())
        .inverted_index_columns(vec!["i".to_owned()])
        .build()
        .await;
    h.assert_inverted_count("SELECT COUNT(*) FROM t WHERE i = 100 OR i = 99")
        .await;
    assert_counts(&h).await;
}

#[tokio::test]
async fn on_an_upsert_table() {
    let h = OptimizationTestHarness::builder()
        .table("t", &rows())
        .upsert(UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["id".to_owned()],
            comparison_column: None,
        })
        .build()
        .await;
    assert_counts(&h).await;
}

#[tokio::test]
async fn over_rows_in_memory() {
    let h = OptimizationTestHarness::builder()
        .table("t", "id,i\n1000,1\n")
        .mutable_segment(&rows())
        .build()
        .await;
    assert_ne!(h.query_path(NONE).await.path, QueryPath::MetadataOnly);
    assert_counts(&h).await;
}
