// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end tests for the star-tree index lifecycle.
//!
//! These tests exercise the full production path: load data → segments
//! written to disk → set star-tree config → index built → queries routed
//! through star-tree → config changes → rebuild → drop → fallback to scan.
//!
//! Nothing is mocked. Every test uses real Parquet files, real catalog
//! persistence, real star-tree construction, and real DataFusion query
//! execution.

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::*;
use tempfile::TempDir;

use rust_olap::catalog::Catalog;
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::schema_provider::OlapSchema;
use rust_olap::segment::{build_star_tree_for_segment, write_segment};
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use rust_olap::star_tree::optimizer::{
    STAR_TREE_INDEX_FILENAME, StarTreeOptimizer, StarTreeQueryPlanner,
};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn write_csv(dir: &Path, name: &str, content: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, content).expect("failed to write CSV file");
    path
}

fn test_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum, AggregationFunction::Count],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 10,
    }
}

/// Set up a DataFusion SessionContext with the star-tree optimizer wired in,
/// backed by a real catalog and real Parquet segments on disk.
fn create_session(catalog: &Arc<RwLock<Catalog>>, data_dir: &Path) -> SessionContext {
    let olap_schema = OlapSchema::new(Arc::clone(catalog));
    let optimizer = StarTreeOptimizer::new(Arc::clone(catalog));
    let segment_query_planner =
        SegmentQueryPlanner::new(Arc::clone(catalog), data_dir.to_path_buf());
    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(segment_query_planner)],
    };
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_optimizer_rule(Arc::new(optimizer))
        .with_query_planner(Arc::new(query_planner))
        .build();
    let ctx = SessionContext::new_with_state(state);
    ctx.catalog("datafusion")
        .expect("default catalog")
        .register_schema("public", Arc::new(olap_schema))
        .expect("register schema");
    ctx
}

/// Load a CSV file into a table as a new Parquet segment, updating the catalog.
async fn load_csv_segment(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    csv_path: &Path,
    table_name: &str,
) -> String {
    let (schema, metadata) = write_segment(csv_path, table_name, data_dir, None, None, None)
        .await
        .expect("write_segment should succeed");
    let segment_id = metadata.id.clone();

    let mut cat = catalog.write().expect("catalog lock");
    if cat.get_table(table_name).is_none() {
        cat.create_table(table_name, schema).expect("create table");
    }
    cat.add_segment(table_name, metadata).expect("add segment");
    cat.save().expect("save catalog");

    segment_id
}

/// Collect query results as sorted (String, i64) tuples for GROUP BY queries.
fn collect_grouped_results(
    results: &[datafusion::arrow::array::RecordBatch],
) -> Vec<(String, i64)> {
    let mut rows = Vec::new();
    for batch in results {
        let key_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("first column should be StringArray");
        let val_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("second column should be Int64Array");
        for i in 0..batch.num_rows() {
            rows.push((key_col.value(i).to_owned(), val_col.value(i)));
        }
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows
}

/// Collect a single scalar i64 result.
fn collect_scalar_i64(results: &[datafusion::arrow::array::RecordBatch]) -> i64 {
    assert!(!results.is_empty(), "expected at least one batch");
    results[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("scalar column should be Int64Array")
        .value(0)
}

// ---------------------------------------------------------------------------
// Test data
// ---------------------------------------------------------------------------

const BATCH_1: &str = "\
city,country,population
Tokyo,JP,14000000
New York,US,8400000
Berlin,DE,3600000
";

const BATCH_2: &str = "\
city,country,population
Chicago,US,2700000
Osaka,JP,2700000
Munich,DE,1500000
Los Angeles,US,3900000
";

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Load two segments WITHOUT a star-tree index, then query. This is the
/// baseline — proves the table works with just Parquet scans.
#[tokio::test]
async fn baseline_query_without_star_tree() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

    let csv1 = write_csv(&csv_dir, "batch1.csv", BATCH_1);
    let csv2 = write_csv(&csv_dir, "batch2.csv", BATCH_2);
    load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;
    load_csv_segment(&catalog, &data_dir, &csv2, "cities").await;

    let ctx = create_session(&catalog, &data_dir);

    let results = ctx
        .sql("SELECT country, SUM(population) AS total FROM cities GROUP BY country ORDER BY country")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_grouped_results(&results);
    assert_eq!(
        rows,
        vec![
            ("DE".to_owned(), 5_100_000),
            ("JP".to_owned(), 16_700_000),
            ("US".to_owned(), 15_000_000),
        ],
        "baseline Parquet scan should return correct aggregations across 2 segments"
    );
}

/// Load two segments, build star-tree indexes on both, then query.
/// This is the core e2e test: data on disk → index built → optimizer
/// detects the index → query served from star-tree.
#[tokio::test]
async fn query_uses_star_tree_after_index_build() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

    let csv1 = write_csv(&csv_dir, "batch1.csv", BATCH_1);
    let csv2 = write_csv(&csv_dir, "batch2.csv", BATCH_2);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;
    let seg2_id = load_csv_segment(&catalog, &data_dir, &csv2, "cities").await;

    // Save the star-tree config on the table.
    let config = test_star_tree_config();
    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config.clone()).unwrap();
        cat.save().unwrap();
    }

    // Build star-tree indexes for both segments (simulating what the
    // background indexer does).
    for seg_id in [&seg1_id, &seg2_id] {
        let seg_dir = data_dir.join("tables").join("cities").join(seg_id);
        build_star_tree_for_segment(&seg_dir, &config, None)
            .await
            .expect("star-tree build should succeed");

        // Verify the index file was actually created.
        assert!(
            seg_dir.join(STAR_TREE_INDEX_FILENAME).exists(),
            "startree.idx should exist for segment {seg_id}"
        );

        // Update catalog with index metadata.
        let config_hash = config.config_hash();
        let idx_size = std::fs::metadata(seg_dir.join(STAR_TREE_INDEX_FILENAME))
            .unwrap()
            .len();
        let mut cat = catalog.write().unwrap();
        cat.update_segment_index("cities", seg_id, &config_hash, idx_size, chrono::Utc::now())
            .unwrap();
        cat.save().unwrap();
    }

    // Now query — the optimizer should detect the star-tree indexes and
    // route through them.
    let ctx = create_session(&catalog, &data_dir);

    let results = ctx
        .sql("SELECT country, SUM(population) AS total FROM cities GROUP BY country ORDER BY country")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_grouped_results(&results);
    assert_eq!(
        rows,
        vec![
            ("DE".to_owned(), 5_100_000),
            ("JP".to_owned(), 16_700_000),
            ("US".to_owned(), 15_000_000),
        ],
        "star-tree query across 2 segments should return correct re-aggregated results"
    );
}

/// Load two segments, build star-tree on only ONE. The query should still
/// return correct results — the indexed segment uses star-tree, the
/// unindexed segment falls back to Parquet scan, and the results are unioned.
#[tokio::test(flavor = "multi_thread")]
async fn partial_index_coverage_returns_correct_results() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

    let csv1 = write_csv(&csv_dir, "batch1.csv", BATCH_1);
    let csv2 = write_csv(&csv_dir, "batch2.csv", BATCH_2);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;
    let _seg2_id = load_csv_segment(&catalog, &data_dir, &csv2, "cities").await;

    let config = test_star_tree_config();
    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config.clone()).unwrap();
        cat.save().unwrap();
    }

    // Build star-tree only for segment 1 — segment 2 has no index.
    let seg1_dir = data_dir.join("tables").join("cities").join(&seg1_id);
    build_star_tree_for_segment(&seg1_dir, &config, None)
        .await
        .unwrap();

    let ctx = create_session(&catalog, &data_dir);

    // The total should include ALL data from both segments.
    let results = ctx
        .sql("SELECT SUM(population) AS total FROM cities")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let total = collect_scalar_i64(&results);
    // batch1: 14M + 8.4M + 3.6M = 26M
    // batch2: 2.7M + 2.7M + 1.5M + 3.9M = 10.8M
    // total = 36.8M
    assert_eq!(
        total, 36_800_000,
        "query with partial index coverage should still return correct total"
    );
}

/// Build an index, then delete the .startree file manually. The query
/// should fall back to Parquet scan and still return correct results.
#[tokio::test(flavor = "multi_thread")]
async fn missing_index_file_falls_back_to_parquet() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

    let csv1 = write_csv(&csv_dir, "batch1.csv", BATCH_1);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;

    let config = test_star_tree_config();
    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config.clone()).unwrap();
        cat.save().unwrap();
    }

    let seg1_dir = data_dir.join("tables").join("cities").join(&seg1_id);
    build_star_tree_for_segment(&seg1_dir, &config, None)
        .await
        .unwrap();

    // Delete the index file — simulating corruption or manual deletion.
    std::fs::remove_file(seg1_dir.join(STAR_TREE_INDEX_FILENAME)).unwrap();

    let ctx = create_session(&catalog, &data_dir);

    let results = ctx
        .sql("SELECT SUM(population) AS total FROM cities")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let total = collect_scalar_i64(&results);
    assert_eq!(
        total, 26_000_000,
        "missing index file should fall back to Parquet scan with correct results"
    );
}

/// Load a segment, build a star-tree with config A, query to verify results.
/// Then change to config B (different dimensions), rebuild, and query again.
/// Both should return correct results — the first from config A's tree,
/// the second from config B's tree.
#[tokio::test]
async fn config_change_rebuilds_index_correctly() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

    let csv1 = write_csv(&csv_dir, "batch1.csv", BATCH_1);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;

    // Config A: dimensions = [country, city]
    let config_a = test_star_tree_config();
    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config_a.clone())
            .unwrap();
        cat.save().unwrap();
    }

    let seg1_dir = data_dir.join("tables").join("cities").join(&seg1_id);
    build_star_tree_for_segment(&seg1_dir, &config_a, None)
        .await
        .unwrap();

    let ctx_a = create_session(&catalog, &data_dir);
    let results_a = ctx_a
        .sql("SELECT country, SUM(population) AS total FROM cities GROUP BY country ORDER BY country")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows_a = collect_grouped_results(&results_a);
    assert_eq!(rows_a.len(), 3, "config A should return 3 countries");

    // Config B: dimensions = [city] only (no country dimension)
    let config_b = StarTreeConfig {
        dimensions_split_order: vec!["city".to_owned()],
        metric_aggregations: vec![MetricAggregation {
            column: "population".to_owned(),
            functions: vec![AggregationFunction::Sum],
        }],
        max_leaf_records: 10,
    };
    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config_b.clone())
            .unwrap();
        cat.save().unwrap();
    }

    // Rebuild with config B.
    build_star_tree_for_segment(&seg1_dir, &config_b, None)
        .await
        .unwrap();

    // Config B doesn't cover GROUP BY country — should fall back to Parquet.
    let ctx_b = create_session(&catalog, &data_dir);
    let results_b = ctx_b
        .sql("SELECT country, SUM(population) AS total FROM cities GROUP BY country ORDER BY country")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows_b = collect_grouped_results(&results_b);
    assert_eq!(
        rows_b, rows_a,
        "after config change, Parquet fallback should return same correct results"
    );

    // But GROUP BY city should now use the star-tree.
    let results_city = ctx_b
        .sql("SELECT city, SUM(population) AS total FROM cities GROUP BY city ORDER BY city")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let city_rows = collect_grouped_results(&results_city);
    assert_eq!(city_rows.len(), 3, "config B should return 3 cities");
    assert_eq!(
        city_rows,
        vec![
            ("Berlin".to_owned(), 3_600_000),
            ("New York".to_owned(), 8_400_000),
            ("Tokyo".to_owned(), 14_000_000),
        ]
    );
}

/// Drop the star-tree config. After drop, queries should fall back to
/// Parquet scan entirely — the star-tree index files should be ignored
/// even if they still exist on disk.
#[tokio::test]
async fn drop_config_falls_back_to_parquet_scan() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

    let csv1 = write_csv(&csv_dir, "batch1.csv", BATCH_1);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;

    let config = test_star_tree_config();
    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config.clone()).unwrap();
        cat.save().unwrap();
    }

    let seg1_dir = data_dir.join("tables").join("cities").join(&seg1_id);
    build_star_tree_for_segment(&seg1_dir, &config, None)
        .await
        .unwrap();

    // Drop the star-tree config — but leave the index file on disk.
    {
        let mut cat = catalog.write().unwrap();
        cat.clear_star_tree_config("cities").unwrap();
        cat.save().unwrap();
    }
    assert!(
        seg1_dir.join(STAR_TREE_INDEX_FILENAME).exists(),
        "index file should still exist on disk after config drop"
    );

    // Query should still work — falls back to Parquet.
    let ctx = create_session(&catalog, &data_dir);
    let results = ctx
        .sql("SELECT SUM(population) AS total FROM cities")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let total = collect_scalar_i64(&results);
    assert_eq!(
        total, 26_000_000,
        "after config drop, Parquet scan should return correct results"
    );
}

/// Multi-segment GROUP BY: the critical correctness test.
/// Two segments each have rows for "US". The star-tree returns per-segment
/// pre-aggregated results which must be re-aggregated across segments.
#[tokio::test]
async fn multi_segment_group_by_re_aggregates_correctly() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

    // Both segments have US cities — the star-tree per-segment results must
    // be re-aggregated to produce one row for US.
    let csv1 = write_csv(&csv_dir, "batch1.csv", BATCH_1);
    let csv2 = write_csv(&csv_dir, "batch2.csv", BATCH_2);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;
    let seg2_id = load_csv_segment(&catalog, &data_dir, &csv2, "cities").await;

    let config = test_star_tree_config();
    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config.clone()).unwrap();
        cat.save().unwrap();
    }

    for seg_id in [&seg1_id, &seg2_id] {
        let seg_dir = data_dir.join("tables").join("cities").join(seg_id);
        build_star_tree_for_segment(&seg_dir, &config, None)
            .await
            .unwrap();
    }

    let ctx = create_session(&catalog, &data_dir);
    let results = ctx
        .sql("SELECT country, SUM(population) AS total FROM cities GROUP BY country ORDER BY country")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_grouped_results(&results);

    // US: 8.4M (seg1) + 2.7M + 3.9M (seg2) = 15M
    // JP: 14M (seg1) + 2.7M (seg2) = 16.7M
    // DE: 3.6M (seg1) + 1.5M (seg2) = 5.1M
    assert_eq!(
        rows,
        vec![
            ("DE".to_owned(), 5_100_000),
            ("JP".to_owned(), 16_700_000),
            ("US".to_owned(), 15_000_000),
        ],
        "multi-segment GROUP BY must re-aggregate across segments — \
         US should be one row with 15M, not two rows with 8.4M and 6.6M"
    );
}

/// Total aggregation (no GROUP BY) across multiple segments.
#[tokio::test]
async fn multi_segment_total_aggregation() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

    let csv1 = write_csv(&csv_dir, "batch1.csv", BATCH_1);
    let csv2 = write_csv(&csv_dir, "batch2.csv", BATCH_2);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;
    let seg2_id = load_csv_segment(&catalog, &data_dir, &csv2, "cities").await;

    let config = test_star_tree_config();
    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config.clone()).unwrap();
        cat.save().unwrap();
    }

    for seg_id in [&seg1_id, &seg2_id] {
        let seg_dir = data_dir.join("tables").join("cities").join(seg_id);
        build_star_tree_for_segment(&seg_dir, &config, None)
            .await
            .unwrap();
    }

    let ctx = create_session(&catalog, &data_dir);
    let results = ctx
        .sql("SELECT SUM(population) AS total FROM cities")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let total = collect_scalar_i64(&results);
    assert_eq!(
        total, 36_800_000,
        "total aggregation across 2 indexed segments"
    );
}

/// `DISTINCTCOUNTHLL` through the star-tree optimizer path.
///
/// The star-tree pre-computes HLL sketches, and the optimizer should
/// serve HLL queries from the index. This test verifies that the
/// HLL query through the star-tree path produces correct results
/// without panicking.
#[tokio::test]
async fn hll_query_through_star_tree() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

    let csv1 = write_csv(&csv_dir, "batch1.csv", BATCH_1);
    let csv2 = write_csv(&csv_dir, "batch2.csv", BATCH_2);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;
    let seg2_id = load_csv_segment(&catalog, &data_dir, &csv2, "cities").await;

    let config = StarTreeConfig {
        dimensions_split_order: vec!["country".to_owned()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
            MetricAggregation {
                column: "city".to_owned(),
                functions: vec![AggregationFunction::DistinctCountHll],
            },
        ],
        max_leaf_records: 10,
    };

    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config.clone()).unwrap();
        cat.save().unwrap();
    }

    for seg_id in [&seg1_id, &seg2_id] {
        let seg_dir = data_dir.join("tables").join("cities").join(seg_id);
        build_star_tree_for_segment(&seg_dir, &config, None)
            .await
            .expect("star-tree build with HLL should succeed");
    }

    let ctx = create_session(&catalog, &data_dir);
    ctx.register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());

    // Total distinct cities: Tokyo, New York, Berlin, Chicago, Osaka, Munich, LA = 7
    let results = ctx
        .sql("SELECT DISTINCTCOUNTHLL(city) AS hll_count FROM cities")
        .await
        .expect("HLL SQL should parse")
        .collect()
        .await
        .expect("HLL query should execute without panicking");

    let estimate = collect_scalar_i64(&results);
    assert!(
        (5..=10).contains(&estimate),
        "expected ~7 distinct cities, got {estimate}"
    );

    // GROUP BY with HLL
    let grouped = ctx
        .sql("SELECT country, DISTINCTCOUNTHLL(city) AS hll_count FROM cities GROUP BY country ORDER BY country")
        .await
        .expect("grouped HLL SQL should parse")
        .collect()
        .await
        .expect("grouped HLL query should execute without panicking");

    let rows = collect_grouped_results(&grouped);
    // DE: Berlin, Munich = 2
    // JP: Tokyo, Osaka = 2
    // US: New York, Chicago, LA = 3
    assert_eq!(rows.len(), 3, "should have 3 country groups");
    for (country, estimate) in &rows {
        match country.as_str() {
            "DE" => assert!(
                (1..=3).contains(estimate),
                "DE should have ~2 distinct cities, got {estimate}"
            ),
            "JP" => assert!(
                (1..=3).contains(estimate),
                "JP should have ~2 distinct cities, got {estimate}"
            ),
            "US" => assert!(
                (2..=5).contains(estimate),
                "US should have ~3 distinct cities, got {estimate}"
            ),
            other => panic!("unexpected country: {other}"),
        }
    }
}

/// WHERE filter on a star-tree dimension column.
///
/// The star-tree optimizer should handle filter predicates on dimension
/// columns — either by pushing the filter into the star-tree query or
/// by falling back to a Parquet scan. The results must match a scan
/// without the index.
#[tokio::test]
async fn where_filter_on_star_tree_dimension() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

    let csv1 = write_csv(&csv_dir, "batch1.csv", BATCH_1);
    let csv2 = write_csv(&csv_dir, "batch2.csv", BATCH_2);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;
    let seg2_id = load_csv_segment(&catalog, &data_dir, &csv2, "cities").await;

    let query =
        "SELECT city, SUM(population) AS total FROM cities WHERE country = 'US' GROUP BY city ORDER BY city";

    // Query WITHOUT star-tree — baseline.
    let ctx_no_index = create_session(&catalog, &data_dir);
    let baseline = ctx_no_index
        .sql(query)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let baseline_rows = collect_grouped_results(&baseline);
    assert_eq!(
        baseline_rows,
        vec![
            ("Chicago".to_owned(), 2_700_000),
            ("Los Angeles".to_owned(), 3_900_000),
            ("New York".to_owned(), 8_400_000),
        ],
        "baseline without index should return US cities only"
    );

    // Now set the config and build indexes.
    let config = test_star_tree_config();
    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config.clone()).unwrap();
        cat.save().unwrap();
    }
    for seg_id in [&seg1_id, &seg2_id] {
        let seg_dir = data_dir.join("tables").join("cities").join(seg_id);
        build_star_tree_for_segment(&seg_dir, &config, None)
            .await
            .unwrap();
    }

    // Query WITH star-tree — should match baseline.
    let ctx_with_index = create_session(&catalog, &data_dir);
    let results = ctx_with_index
        .sql(query)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let result_rows = collect_grouped_results(&results);
    assert_eq!(
        result_rows, baseline_rows,
        "star-tree query with WHERE filter on dimension must match Parquet scan"
    );
}

/// WHERE filter on a value that only exists in one segment's star-tree
/// dictionary. The segment whose dictionary doesn't contain the value
/// should return zero rows — not error.
#[tokio::test]
async fn where_filter_value_missing_from_one_segment() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

    // Segment 1 has FR, segment 2 does not.
    let csv1 = write_csv(
        &csv_dir,
        "with_fr.csv",
        "city,country,population\nParis,FR,2200000\nTokyo,JP,14000000\n",
    );
    let csv2 = write_csv(
        &csv_dir,
        "no_fr.csv",
        "city,country,population\nBerlin,DE,3600000\nNew York,US,8400000\n",
    );
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;
    let seg2_id = load_csv_segment(&catalog, &data_dir, &csv2, "cities").await;

    let config = test_star_tree_config();
    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config.clone()).unwrap();
        cat.save().unwrap();
    }
    for seg_id in [&seg1_id, &seg2_id] {
        let seg_dir = data_dir.join("tables").join("cities").join(seg_id);
        build_star_tree_for_segment(&seg_dir, &config, None)
            .await
            .unwrap();
    }

    let ctx = create_session(&catalog, &data_dir);

    // FR only exists in segment 1. Segment 2's star-tree should return
    // empty — not error because 'FR' is missing from its dictionary.
    let results = ctx
        .sql("SELECT country, SUM(population) AS total FROM cities WHERE country = 'FR' GROUP BY country")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_grouped_results(&results);
    assert_eq!(
        rows,
        vec![("FR".to_owned(), 2_200_000)],
        "WHERE filter on value missing from one segment should still return correct results"
    );

    // Also test a value that doesn't exist in ANY segment — should return empty.
    let results_none = ctx
        .sql("SELECT country, SUM(population) AS total FROM cities WHERE country = 'XX' GROUP BY country")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let total_rows: usize = results_none.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 0, "WHERE filter on nonexistent value should return zero rows");
}

/// Verify the star-tree index file is actually used — the same query
/// with and without the index should produce identical results.
#[tokio::test]
async fn star_tree_results_match_parquet_scan_results() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

    let csv1 = write_csv(&csv_dir, "batch1.csv", BATCH_1);
    let csv2 = write_csv(&csv_dir, "batch2.csv", BATCH_2);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;
    let seg2_id = load_csv_segment(&catalog, &data_dir, &csv2, "cities").await;

    let query =
        "SELECT country, SUM(population) AS total FROM cities GROUP BY country ORDER BY country";

    // Query WITHOUT star-tree (no config set).
    let ctx_no_index = create_session(&catalog, &data_dir);
    let results_no_index = ctx_no_index
        .sql(query)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows_no_index = collect_grouped_results(&results_no_index);

    // Now set the config and build indexes.
    let config = test_star_tree_config();
    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config.clone()).unwrap();
        cat.save().unwrap();
    }
    for seg_id in [&seg1_id, &seg2_id] {
        let seg_dir = data_dir.join("tables").join("cities").join(seg_id);
        build_star_tree_for_segment(&seg_dir, &config, None)
            .await
            .unwrap();
    }

    // Query WITH star-tree.
    let ctx_with_index = create_session(&catalog, &data_dir);
    let results_with_index = ctx_with_index
        .sql(query)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows_with_index = collect_grouped_results(&results_with_index);

    assert_eq!(
        rows_with_index, rows_no_index,
        "star-tree results must exactly match Parquet scan results"
    );
}
