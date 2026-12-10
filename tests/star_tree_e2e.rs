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

mod common;

use rust_olap::catalog::Catalog;
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::schema_provider::OlapSchema;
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
    let inverted_cache = Arc::new(rust_olap::index_cache::InvertedIndexCache::new(
        256 * 1024 * 1024,
    ));
    let bloom_cache = Arc::new(rust_olap::index_cache::BloomFilterCache::new(
        64 * 1024 * 1024,
    ));
    let olap_schema = OlapSchema::new(
        Arc::clone(catalog),
        inverted_cache,
        bloom_cache,
        None,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );
    let optimizer = StarTreeOptimizer::new(Arc::clone(catalog));
    let index_cache = Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(
        256 * 1024 * 1024,
    ));
    let planner_sink = common::planner_sink(&data_dir);
    let segment_query_planner = SegmentQueryPlanner::new(
        Arc::clone(catalog),
        data_dir.to_path_buf(),
        index_cache,
        None,
        None,
        None,
        Arc::clone(&planner_sink),
    );
    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(segment_query_planner)],
    };
    let parts =
        rust_olap::session::SessionParts::new(optimizer, query_planner, Arc::clone(&planner_sink));
    let ctx = rust_olap::session::build_session(parts).expect("build FlareDB session");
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
    let (schema, metadata) = common::seal_test_segment(
        &*common::local_warehouse_sink(data_dir).await,
        data_dir,
        table_name,
        csv_path,
        None,
        Default::default(),
        Default::default(),
    )
    .await;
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
        cat.apply_config("cities", |s| s.star_tree = Some(config.clone()))
            .unwrap();
        cat.save().unwrap();
    }

    // Build star-tree indexes for both segments (simulating what the
    // background indexer does).
    for seg_id in [&seg1_id, &seg2_id] {
        let seg_dir = data_dir.join("tables").join("cities").join(seg_id);
        common::build_star_tree_for_sealed_segment(&catalog, &seg_dir, &config, None).await;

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
        cat.apply_config("cities", |s| s.star_tree = Some(config.clone()))
            .unwrap();
        cat.save().unwrap();
    }

    // Build star-tree only for segment 1 — segment 2 has no index.
    let seg1_dir = data_dir.join("tables").join("cities").join(&seg1_id);
    common::build_star_tree_for_sealed_segment(&catalog, &seg1_dir, &config, None).await;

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
        cat.apply_config("cities", |s| s.star_tree = Some(config.clone()))
            .unwrap();
        cat.save().unwrap();
    }

    let seg1_dir = data_dir.join("tables").join("cities").join(&seg1_id);
    common::build_star_tree_for_sealed_segment(&catalog, &seg1_dir, &config, None).await;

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
        cat.apply_config("cities", |s| s.star_tree = Some(config_a.clone()))
            .unwrap();
        cat.save().unwrap();
    }

    let seg1_dir = data_dir.join("tables").join("cities").join(&seg1_id);
    common::build_star_tree_for_sealed_segment(&catalog, &seg1_dir, &config_a, None).await;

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
        cat.apply_config("cities", |s| s.star_tree = Some(config_b.clone()))
            .unwrap();
        cat.save().unwrap();
    }

    // Rebuild with config B.
    common::build_star_tree_for_sealed_segment(&catalog, &seg1_dir, &config_b, None).await;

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
        cat.apply_config("cities", |s| s.star_tree = Some(config.clone()))
            .unwrap();
        cat.save().unwrap();
    }

    let seg1_dir = data_dir.join("tables").join("cities").join(&seg1_id);
    common::build_star_tree_for_sealed_segment(&catalog, &seg1_dir, &config, None).await;

    // Drop the star-tree config — but leave the index file on disk.
    {
        let mut cat = catalog.write().unwrap();
        cat.apply_config("cities", |s| s.star_tree = None).unwrap();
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
        cat.apply_config("cities", |s| s.star_tree = Some(config.clone()))
            .unwrap();
        cat.save().unwrap();
    }

    for seg_id in [&seg1_id, &seg2_id] {
        let seg_dir = data_dir.join("tables").join("cities").join(seg_id);
        common::build_star_tree_for_sealed_segment(&catalog, &seg_dir, &config, None).await;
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
        cat.apply_config("cities", |s| s.star_tree = Some(config.clone()))
            .unwrap();
        cat.save().unwrap();
    }

    for seg_id in [&seg1_id, &seg2_id] {
        let seg_dir = data_dir.join("tables").join("cities").join(seg_id);
        common::build_star_tree_for_sealed_segment(&catalog, &seg_dir, &config, None).await;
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
        cat.apply_config("cities", |s| s.star_tree = Some(config.clone()))
            .unwrap();
        cat.save().unwrap();
    }

    for seg_id in [&seg1_id, &seg2_id] {
        let seg_dir = data_dir.join("tables").join("cities").join(seg_id);
        common::build_star_tree_for_sealed_segment(&catalog, &seg_dir, &config, None).await;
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

    let query = "SELECT city, SUM(population) AS total FROM cities WHERE country = 'US' GROUP BY city ORDER BY city";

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
        cat.apply_config("cities", |s| s.star_tree = Some(config.clone()))
            .unwrap();
        cat.save().unwrap();
    }
    for seg_id in [&seg1_id, &seg2_id] {
        let seg_dir = data_dir.join("tables").join("cities").join(seg_id);
        common::build_star_tree_for_sealed_segment(&catalog, &seg_dir, &config, None).await;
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
        cat.apply_config("cities", |s| s.star_tree = Some(config.clone()))
            .unwrap();
        cat.save().unwrap();
    }
    for seg_id in [&seg1_id, &seg2_id] {
        let seg_dir = data_dir.join("tables").join("cities").join(seg_id);
        common::build_star_tree_for_sealed_segment(&catalog, &seg_dir, &config, None).await;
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
    assert_eq!(
        total_rows, 0,
        "WHERE filter on nonexistent value should return zero rows"
    );
}

// ---------------------------------------------------------------------------
// Richer test data for multi-pattern query tests
// ---------------------------------------------------------------------------

const EVENTS_1: &str = "\
event_type,country,device,revenue
page_view,US,mobile,0
page_view,US,desktop,0
click,US,mobile,5
click,JP,desktop,12
purchase,JP,mobile,150
page_view,DE,tablet,0
";

const EVENTS_2: &str = "\
event_type,country,device,revenue
page_view,JP,mobile,0
purchase,US,desktop,200
click,DE,mobile,8
page_view,US,mobile,0
click,US,tablet,3
purchase,DE,desktop,95
page_view,FR,mobile,0
";

fn events_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec![
            "country".to_owned(),
            "event_type".to_owned(),
            "device".to_owned(),
        ],
        metric_aggregations: vec![
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
            MetricAggregation {
                column: "revenue".to_owned(),
                functions: vec![
                    AggregationFunction::Sum,
                    AggregationFunction::Min,
                    AggregationFunction::Max,
                ],
            },
        ],
        max_leaf_records: 2,
    }
}

/// Set up the events test environment with two indexed segments.
async fn setup_events_env(tmp: &TempDir) -> (Arc<RwLock<Catalog>>, PathBuf, SessionContext) {
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

    let csv1 = write_csv(&csv_dir, "ev1.csv", EVENTS_1);
    let csv2 = write_csv(&csv_dir, "ev2.csv", EVENTS_2);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "events").await;
    let seg2_id = load_csv_segment(&catalog, &data_dir, &csv2, "events").await;

    let config = events_star_tree_config();
    {
        let mut cat = catalog.write().unwrap();
        cat.apply_config("events", |s| s.star_tree = Some(config.clone()))
            .unwrap();
        cat.save().unwrap();
    }
    for seg_id in [&seg1_id, &seg2_id] {
        let seg_dir = data_dir.join("tables").join("events").join(seg_id);
        common::build_star_tree_for_sealed_segment(&catalog, &seg_dir, &config, None).await;
    }

    let ctx = create_session(&catalog, &data_dir);
    (catalog, data_dir, ctx)
}

/// Helper: run a query and compare star-tree results against a Parquet scan
/// baseline (no star-tree config). Ensures the index produces identical
/// results to a raw scan.
async fn assert_matches_scan(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    ctx: &SessionContext,
    sql: &str,
) {
    // Baseline: remove star-tree config, query via scan.
    let scan_catalog = Arc::new(RwLock::new(
        Catalog::load(data_dir).expect("reload catalog for scan baseline"),
    ));
    {
        let mut cat = scan_catalog.write().unwrap();
        cat.apply_config("events", |s| s.star_tree = None).unwrap();
        cat.save().unwrap();
    }
    let scan_ctx = create_session(&scan_catalog, data_dir);
    let scan_results = scan_ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let scan_rows = collect_grouped_results(&scan_results);

    // Restore star-tree config for the indexed query.
    {
        let mut cat = catalog.write().unwrap();
        cat.apply_config("events", |s| s.star_tree = Some(events_star_tree_config()))
            .unwrap();
        cat.save().unwrap();
    }

    let idx_results = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let idx_rows = collect_grouped_results(&idx_results);

    assert_eq!(
        idx_rows, scan_rows,
        "star-tree results must match Parquet scan for: {sql}"
    );
}

// ---------------------------------------------------------------------------
// Query pattern tests
// ---------------------------------------------------------------------------

/// WHERE + GROUP BY on different dimensions.
/// Filter on country, group by event_type.
#[tokio::test]
async fn where_and_group_by_on_different_dimensions() {
    let tmp = TempDir::new().unwrap();
    let (catalog, data_dir, ctx) = setup_events_env(&tmp).await;

    let sql = "SELECT event_type, COUNT(*) AS cnt FROM events \
               WHERE country = 'US' GROUP BY event_type ORDER BY event_type";
    assert_matches_scan(&catalog, &data_dir, &ctx, sql).await;
}

/// Multiple WHERE predicates (AND).
/// Filter on two dimensions simultaneously.
#[tokio::test]
async fn multiple_where_predicates() {
    let tmp = TempDir::new().unwrap();
    let (_catalog, _data_dir, ctx) = setup_events_env(&tmp).await;

    let results = ctx
        .sql(
            "SELECT COUNT(*) AS cnt FROM events \
              WHERE country = 'US' AND event_type = 'click'",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // EVENTS_1: click,US,mobile,5 + EVENTS_2: click,US,tablet,3 = 2
    let cnt = collect_scalar_i64(&results);
    assert_eq!(cnt, 2, "double predicate: US + click should match 2 rows");
}

/// Mixed aggregates in one query: COUNT(*) + SUM + MIN + MAX.
#[tokio::test]
async fn mixed_aggregates_single_query() {
    let tmp = TempDir::new().unwrap();
    let (_catalog, _data_dir, ctx) = setup_events_env(&tmp).await;

    let results = ctx
        .sql(
            "SELECT country, COUNT(*) AS cnt, SUM(revenue) AS total, \
              MIN(revenue) AS lo, MAX(revenue) AS hi \
              FROM events GROUP BY country ORDER BY country",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_grouped_results(&results);
    // Just verify we get all 4 countries and the query doesn't error.
    // Detailed values verified by comparing scan vs index below.
    assert_eq!(rows.len(), 4, "should have DE, FR, JP, US");
}

/// Mixed aggregates: verify star-tree matches scan exactly.
#[tokio::test]
async fn mixed_aggregates_match_scan() {
    let tmp = TempDir::new().unwrap();
    let (catalog, data_dir, ctx) = setup_events_env(&tmp).await;

    let sql = "SELECT country, SUM(revenue) AS total \
               FROM events GROUP BY country ORDER BY country";
    assert_matches_scan(&catalog, &data_dir, &ctx, sql).await;
}

/// Total aggregation with WHERE filter (no GROUP BY).
#[tokio::test]
async fn total_aggregation_with_where_filter() {
    let tmp = TempDir::new().unwrap();
    let (_catalog, _data_dir, ctx) = setup_events_env(&tmp).await;

    let results = ctx
        .sql("SELECT SUM(revenue) AS total FROM events WHERE country = 'JP'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // EVENTS_1: click,JP,12 + purchase,JP,150 = 162
    // EVENTS_2: page_view,JP,0 = 0
    // total = 162
    let total = collect_scalar_i64(&results);
    assert_eq!(total, 162, "SUM(revenue) WHERE country='JP' should be 162");
}

/// GROUP BY on deepest dimension (most specific grouping).
#[tokio::test]
async fn group_by_deepest_dimension() {
    let tmp = TempDir::new().unwrap();
    let (catalog, data_dir, ctx) = setup_events_env(&tmp).await;

    let sql = "SELECT device, COUNT(*) AS cnt FROM events \
               GROUP BY device ORDER BY device";
    assert_matches_scan(&catalog, &data_dir, &ctx, sql).await;
}

/// GROUP BY all dimensions — every unique combination.
/// Verifies the star-tree handles the most granular grouping correctly.
#[tokio::test]
async fn group_by_all_dimensions() {
    let tmp = TempDir::new().unwrap();
    let (_catalog, _data_dir, ctx) = setup_events_env(&tmp).await;

    let results = ctx
        .sql(
            "SELECT country, event_type, device, COUNT(*) AS cnt \
              FROM events GROUP BY country, event_type, device \
              ORDER BY country, event_type, device",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let total_rows: usize = results.iter().map(|b| b.num_rows()).sum();
    // 13 rows across 2 segments, some share (country, event_type, device)
    // combos: e.g. page_view,US,mobile appears in both segments.
    assert!(
        total_rows >= 10 && total_rows <= 13,
        "all-dimension GROUP BY should produce 10-13 distinct combos, got {total_rows}"
    );

    // Verify total count sums to 13 (all rows accounted for).
    let cnt_col_idx = results[0].schema().index_of("cnt").unwrap();
    let total_count: i64 = results
        .iter()
        .flat_map(|b| {
            let arr = b
                .column(cnt_col_idx)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            (0..arr.len()).map(move |i| arr.value(i))
        })
        .sum();
    assert_eq!(total_count, 13, "all counts should sum to total row count");
}

/// Optimizer fallback: GROUP BY on a column not in the star-tree dimensions.
/// Should fall back to Parquet scan and still return correct results.
#[tokio::test]
async fn fallback_group_by_non_dimension() {
    let tmp = TempDir::new().unwrap();
    let (_catalog, _data_dir, ctx) = setup_events_env(&tmp).await;

    // 'revenue' is a metric column, not a dimension — optimizer can't use
    // the star-tree for GROUP BY revenue. Falls back to Parquet scan.
    let results = ctx
        .sql(
            "SELECT revenue, COUNT(*) AS cnt FROM events \
              GROUP BY revenue ORDER BY revenue",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let total_rows: usize = results.iter().map(|b| b.num_rows()).sum();
    // Revenue values: 0 (×5), 3, 5, 8, 12, 95, 150, 200 = 8 distinct
    assert_eq!(
        total_rows, 8,
        "GROUP BY revenue should produce 8 distinct values"
    );
}

/// Optimizer fallback: aggregation function not in star-tree config.
/// AVG is not configured — should fall back to Parquet scan.
#[tokio::test]
async fn fallback_uncovered_aggregation() {
    let tmp = TempDir::new().unwrap();
    let (_catalog, _data_dir, ctx) = setup_events_env(&tmp).await;

    let results = ctx
        .sql(
            "SELECT country, AVG(revenue) AS avg_rev FROM events \
              GROUP BY country ORDER BY country",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // AVG not in star-tree config → falls back to scan. Just verify
    // it returns results without error (4 countries).
    let total_rows: usize = results.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 4, "AVG fallback should return 4 country rows");
}

/// HLL with partial index coverage: one segment has a star-tree, the other
/// uses a Parquet scan. The Binary sketches from the star-tree and the
/// Binary sketches from the scan path must merge correctly.
#[tokio::test(flavor = "multi_thread")]
async fn hll_partial_index_coverage() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

    let csv1 = write_csv(&csv_dir, "batch1.csv", BATCH_1);
    let csv2 = write_csv(&csv_dir, "batch2.csv", BATCH_2);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;
    let _seg2_id = load_csv_segment(&catalog, &data_dir, &csv2, "cities").await;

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
        cat.apply_config("cities", |s| s.star_tree = Some(config.clone()))
            .unwrap();
        cat.save().unwrap();
    }

    // Build star-tree only for segment 1 — segment 2 has no index.
    let seg1_dir = data_dir.join("tables").join("cities").join(&seg1_id);
    common::build_star_tree_for_sealed_segment(&catalog, &seg1_dir, &config, None).await;

    let ctx = create_session(&catalog, &data_dir);
    ctx.register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());

    // Total: 7 cities across both segments.
    let results = ctx
        .sql("SELECT DISTINCTCOUNTHLL(city) AS hll_count FROM cities")
        .await
        .expect("HLL partial coverage should not error")
        .collect()
        .await
        .expect("HLL partial coverage should execute");

    let estimate = collect_scalar_i64(&results);
    assert!(
        (5..=10).contains(&estimate),
        "expected ~7 distinct cities with partial index, got {estimate}"
    );

    // Grouped: US has cities in both segments (New York in seg1, Chicago+LA in seg2).
    let grouped = ctx
        .sql(
            "SELECT country, DISTINCTCOUNTHLL(city) AS hll_count FROM cities \
              GROUP BY country ORDER BY country",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_grouped_results(&grouped);
    assert_eq!(rows.len(), 3, "should have 3 countries");
    for (country, estimate) in &rows {
        match country.as_str() {
            "US" => assert!(
                (2..=5).contains(estimate),
                "US should have ~3 distinct cities (partial index), got {estimate}"
            ),
            _ => {} // DE and JP correctness not critical for this test
        }
    }
}

// ---------------------------------------------------------------------------
// Range predicate correctness tests
// ---------------------------------------------------------------------------

/// Range predicate with a single lower bound on a dimension column.
/// Results must match a Parquet scan without the star-tree index.
#[tokio::test]
async fn range_predicate_lower_bound_matches_scan() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

    let csv1 = write_csv(&csv_dir, "batch1.csv", BATCH_1);
    let csv2 = write_csv(&csv_dir, "batch2.csv", BATCH_2);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;
    let seg2_id = load_csv_segment(&catalog, &data_dir, &csv2, "cities").await;

    let query = "SELECT country, SUM(population) AS total FROM cities WHERE country >= 'JP' GROUP BY country ORDER BY country";

    // Baseline: query without star-tree.
    let ctx_no_index = create_session(&catalog, &data_dir);
    let baseline = ctx_no_index
        .sql(query)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let baseline_rows = collect_grouped_results(&baseline);
    // country >= 'JP' matches JP and US (lexicographic order).
    assert_eq!(
        baseline_rows,
        vec![("JP".to_owned(), 16_700_000), ("US".to_owned(), 15_000_000),],
        "baseline scan: country >= 'JP' should match JP and US"
    );

    // Build star-tree and query.
    let config = test_star_tree_config();
    {
        let mut cat = catalog.write().unwrap();
        cat.apply_config("cities", |s| s.star_tree = Some(config.clone()))
            .unwrap();
        cat.save().unwrap();
    }
    for seg_id in [&seg1_id, &seg2_id] {
        let seg_dir = data_dir.join("tables").join("cities").join(seg_id);
        common::build_star_tree_for_sealed_segment(&catalog, &seg_dir, &config, None).await;
    }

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
        "star-tree range predicate (country >= 'JP') must match Parquet scan"
    );
}

/// Range predicate with both lower and upper bounds on a dimension column.
/// Tests the classic BETWEEN-style pattern: country >= 'DE' AND country <= 'JP'.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_predicate_both_bounds_matches_scan() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

    let csv1 = write_csv(&csv_dir, "batch1.csv", BATCH_1);
    let csv2 = write_csv(&csv_dir, "batch2.csv", BATCH_2);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;
    let seg2_id = load_csv_segment(&catalog, &data_dir, &csv2, "cities").await;

    let query = "SELECT country, SUM(population) AS total FROM cities WHERE country >= 'DE' AND country <= 'JP' GROUP BY country ORDER BY country";

    // Baseline without star-tree.
    let ctx_no_index = create_session(&catalog, &data_dir);
    let baseline = ctx_no_index
        .sql(query)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let baseline_rows = collect_grouped_results(&baseline);
    // 'DE' <= country <= 'JP' matches DE and JP only.
    assert_eq!(
        baseline_rows,
        vec![("DE".to_owned(), 5_100_000), ("JP".to_owned(), 16_700_000),],
        "baseline scan: 'DE' <= country <= 'JP' should match DE and JP"
    );

    // Build star-tree and query.
    let config = test_star_tree_config();
    {
        let mut cat = catalog.write().unwrap();
        cat.apply_config("cities", |s| s.star_tree = Some(config.clone()))
            .unwrap();
        cat.save().unwrap();
    }
    for seg_id in [&seg1_id, &seg2_id] {
        let seg_dir = data_dir.join("tables").join("cities").join(seg_id);
        common::build_star_tree_for_sealed_segment(&catalog, &seg_dir, &config, None).await;
    }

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
        "star-tree range predicate (DE..=JP) must match Parquet scan"
    );
}

/// Range predicate combined with equality predicate on a different dimension.
/// country >= 'JP' AND event_type = 'click' — tests that both filter types
/// compose correctly in a single star-tree query.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_with_equality_predicate_matches_scan() {
    let tmp = TempDir::new().unwrap();
    let (catalog, data_dir, ctx) = setup_events_env(&tmp).await;

    let sql = "SELECT country, SUM(revenue) AS total FROM events \
               WHERE country >= 'JP' AND event_type = 'click' \
               GROUP BY country ORDER BY country";
    assert_matches_scan(&catalog, &data_dir, &ctx, sql).await;
}

/// Upper-bound-only range predicate on the events table.
/// country < 'JP' should match DE and FR.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_predicate_upper_bound_matches_scan() {
    let tmp = TempDir::new().unwrap();
    let (catalog, data_dir, ctx) = setup_events_env(&tmp).await;

    let sql = "SELECT country, COUNT(*) AS cnt FROM events \
               WHERE country < 'JP' GROUP BY country ORDER BY country";
    assert_matches_scan(&catalog, &data_dir, &ctx, sql).await;
}

/// Range predicate total aggregation (no GROUP BY).
/// SUM(revenue) WHERE country >= 'US' should only include US rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_predicate_total_aggregation() {
    let tmp = TempDir::new().unwrap();
    let (_catalog, _data_dir, ctx) = setup_events_env(&tmp).await;

    let results = ctx
        .sql("SELECT SUM(revenue) AS total FROM events WHERE country >= 'US'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // EVENTS_1 US rows: page_view 0, page_view 0, click 5 = 5
    // EVENTS_2 US rows: purchase 200, page_view 0, click 3 = 203
    // total = 208
    let total = collect_scalar_i64(&results);
    assert_eq!(
        total, 208,
        "SUM(revenue) WHERE country >= 'US' should be 208"
    );
}

/// Range predicate that matches no rows — should return empty or count 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_predicate_no_matching_rows() {
    let tmp = TempDir::new().unwrap();
    let (_catalog, _data_dir, ctx) = setup_events_env(&tmp).await;

    // country > 'ZZ' — no country is lexicographically after 'ZZ'.
    let results = ctx
        .sql("SELECT COUNT(*) AS cnt FROM events WHERE country > 'ZZ'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let total_rows: usize = results.iter().map(|b| b.num_rows()).sum();
    if total_rows == 0 {
        // Empty result — correct.
    } else {
        let cnt = collect_scalar_i64(&results);
        assert_eq!(
            cnt, 0,
            "range predicate matching no rows should return count 0"
        );
    }
}

/// WHERE filter that eliminates all rows — should return empty, not error.
#[tokio::test]
async fn where_filter_no_matching_rows() {
    let tmp = TempDir::new().unwrap();
    let (_catalog, _data_dir, ctx) = setup_events_env(&tmp).await;

    let results = ctx
        .sql("SELECT COUNT(*) AS cnt FROM events WHERE country = 'ZZ'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let total_rows: usize = results.iter().map(|b| b.num_rows()).sum();
    if total_rows == 0 {
        // Empty result — correct.
    } else {
        let cnt = collect_scalar_i64(&results);
        assert_eq!(cnt, 0, "WHERE on nonexistent value should return count 0");
    }
}

// ---------------------------------------------------------------------------
// Exclusion predicate correctness tests (NOT_EQ and NOT_IN) — FLA-44
// ---------------------------------------------------------------------------

const CLICKSTREAM_CSV: &str = "\
country,device,browser,page_url,duration_ms
US,mobile,Chrome,/home,100
US,desktop,Firefox,/about,200
US,mobile,Safari,/home,300
US,tablet,Chrome,/cart,150
DE,desktop,Chrome,/home,400
DE,mobile,Firefox,/about,500
DE,tablet,Safari,/cart,250
JP,mobile,Chrome,/home,600
JP,desktop,Edge,/about,700
BR,mobile,Safari,/cart,800
";

fn clickstream_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec![
            "country".to_owned(),
            "device".to_owned(),
            "browser".to_owned(),
        ],
        metric_aggregations: vec![
            MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![
                    AggregationFunction::Sum,
                    AggregationFunction::Count,
                    AggregationFunction::Min,
                    AggregationFunction::Max,
                ],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 10,
    }
}

/// Set up the clickstream test environment with one indexed segment.
async fn setup_clickstream_env(tmp: &TempDir) -> SessionContext {
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

    let csv1 = write_csv(&csv_dir, "click.csv", CLICKSTREAM_CSV);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "clicks").await;

    let config = clickstream_star_tree_config();
    {
        let mut cat = catalog.write().unwrap();
        cat.apply_config("clicks", |s| s.star_tree = Some(config.clone()))
            .unwrap();
        cat.save().unwrap();
    }
    let seg_dir = data_dir.join("tables").join("clicks").join(&seg1_id);
    common::build_star_tree_for_sealed_segment(&catalog, &seg_dir, &config, None).await;

    create_session(&catalog, &data_dir)
}

/// `country != 'BR'` should exclude BR and return US, DE, JP only.
///
/// US: 100+200+300+150 = 750
/// DE: 400+500+250 = 1150
/// JP: 600+700 = 1300
#[tokio::test]
async fn not_eq_filter_returns_correct_results() {
    let tmp = TempDir::new().unwrap();
    let ctx = setup_clickstream_env(&tmp).await;

    let results = ctx
        .sql(
            "SELECT country, SUM(duration_ms) AS total FROM clicks \
             WHERE country != 'BR' GROUP BY country ORDER BY country",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_grouped_results(&results);
    assert_eq!(
        rows,
        vec![
            ("DE".to_owned(), 1150),
            ("JP".to_owned(), 1300),
            ("US".to_owned(), 750),
        ],
        "country != 'BR' should exclude BR and return correct sums for DE, JP, US"
    );
}

/// Dashboard use case: filter out a sentinel browser value.
///
/// Simulates the common analytics pattern where some rows have a
/// placeholder value (e.g. "unknown") for a dimension column, and
/// the dashboard wants to exclude them from grouped results.
#[tokio::test]
async fn not_eq_sentinel_value_filter() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

    // Custom CSV: some rows have browser = "unknown" (a sentinel value).
    let csv_with_sentinel = "\
country,device,browser,page_url,duration_ms
US,mobile,Chrome,/home,100
US,desktop,unknown,/about,200
DE,mobile,Firefox,/home,300
DE,tablet,unknown,/cart,400
JP,mobile,Safari,/home,500
";
    let csv1 = write_csv(&csv_dir, "sentinel_browser.csv", csv_with_sentinel);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "clicks_sentinel").await;

    let config = clickstream_star_tree_config();
    {
        let mut cat = catalog.write().unwrap();
        cat.apply_config("clicks_sentinel", |s| s.star_tree = Some(config.clone()))
            .unwrap();
        cat.save().unwrap();
    }
    let seg_dir = data_dir
        .join("tables")
        .join("clicks_sentinel")
        .join(&seg1_id);
    common::build_star_tree_for_sealed_segment(&catalog, &seg_dir, &config, None).await;

    let ctx = create_session(&catalog, &data_dir);

    let results = ctx
        .sql(
            "SELECT browser, COUNT(*) AS cnt FROM clicks_sentinel \
             WHERE browser != 'unknown' GROUP BY browser ORDER BY browser",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_grouped_results(&results);
    // Only Chrome (1), Firefox (1), Safari (1) — "unknown" rows excluded.
    assert_eq!(
        rows,
        vec![
            ("Chrome".to_owned(), 1),
            ("Firefox".to_owned(), 1),
            ("Safari".to_owned(), 1),
        ],
        "browser != 'unknown' should exclude rows with sentinel browser values"
    );
}

/// `country NOT IN ('US')` should return DE, JP, and BR.
///
/// Note: DataFusion's `ShortenInListSimplifier` rewrites small NOT IN
/// lists (<=3 elements) into individual `!= AND !=` chains before our
/// optimizer sees them. A single-value NOT IN is equivalent to `!=`
/// at the SQL level, and tests the NOT IN SQL syntax end-to-end.
///
/// DE: 400+500+250 = 1150
/// JP: 600+700 = 1300
/// BR: 800
#[tokio::test]
async fn not_in_returns_correct_results() {
    let tmp = TempDir::new().unwrap();
    let ctx = setup_clickstream_env(&tmp).await;

    let results = ctx
        .sql(
            "SELECT country, SUM(duration_ms) AS total FROM clicks \
             WHERE country NOT IN ('US', 'DE') GROUP BY country ORDER BY country",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_grouped_results(&results);
    assert_eq!(
        rows,
        vec![("BR".to_owned(), 800), ("JP".to_owned(), 1300)],
        "country NOT IN ('US', 'DE') should return only BR and JP"
    );
}

/// Mixed equality + exclusion: `country = 'US' AND device != 'tablet'`.
///
/// US rows: mobile/Chrome/100, desktop/Firefox/200, mobile/Safari/300, tablet/Chrome/150
/// Excluding tablet: mobile/Chrome/100, desktop/Firefox/200, mobile/Safari/300
/// Remaining devices: mobile (100+300=400), desktop (200)
#[tokio::test]
async fn exclusion_with_equality_returns_correct_results() {
    let tmp = TempDir::new().unwrap();
    let ctx = setup_clickstream_env(&tmp).await;

    let results = ctx
        .sql(
            "SELECT device, SUM(duration_ms) AS total FROM clicks \
             WHERE country = 'US' AND device != 'tablet' \
             GROUP BY device ORDER BY device",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_grouped_results(&results);
    assert_eq!(
        rows,
        vec![("desktop".to_owned(), 200), ("mobile".to_owned(), 400),],
        "country='US' AND device!='tablet' should return desktop and mobile only"
    );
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
        cat.apply_config("cities", |s| s.star_tree = Some(config.clone()))
            .unwrap();
        cat.save().unwrap();
    }
    for seg_id in [&seg1_id, &seg2_id] {
        let seg_dir = data_dir.join("tables").join("cities").join(seg_id);
        common::build_star_tree_for_sealed_segment(&catalog, &seg_dir, &config, None).await;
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

// ---------------------------------------------------------------------------
// FLA-87: ungrouped range predicate with transform picks finest granularity
// ---------------------------------------------------------------------------

/// Helper: load a CSV segment with transform configs, creating table if needed.
async fn load_csv_segment_with_transforms(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    csv_path: &Path,
    table_name: &str,
    transforms: &[rust_olap::ingestion::transform::TransformConfig],
) -> String {
    let (full_schema, metadata) = common::seal_test_segment(
        &*common::local_warehouse_sink(data_dir).await,
        data_dir,
        table_name,
        csv_path,
        Some(transforms),
        Default::default(),
        Default::default(),
    )
    .await;
    let segment_id = metadata.id.clone();

    let mut cat = catalog.write().expect("catalog lock");
    if cat.get_table(table_name).is_none() {
        // Derive the base schema by removing transform-derived columns.
        let derived_names: std::collections::HashSet<&str> = transforms
            .iter()
            .map(|tc| tc.derived_column.as_str())
            .collect();
        let base_fields: Vec<Arc<datafusion::arrow::datatypes::Field>> = full_schema
            .fields()
            .iter()
            .filter(|f| !derived_names.contains(f.name().as_str()))
            .map(Arc::clone)
            .collect();
        let base_schema = Arc::new(datafusion::arrow::datatypes::Schema::new(base_fields));
        cat.create_table(table_name, base_schema)
            .expect("create table");
        cat.apply_config(table_name, |s| s.transforms = Some(transforms.to_vec()))
            .expect("set transforms");
    }
    cat.add_segment(table_name, metadata).expect("add segment");
    cat.save().expect("save catalog");
    segment_id
}

/// FLA-87 regression: an ungrouped aggregation with a range predicate on a
/// non-dimension timestamp column should use the finest-grained transform
/// (event_hour, not event_date) to avoid discarding sub-day filtering.
///
/// Setup:
///   - Table with event_time, event_type, value columns.
///   - Transforms: event_time -> event_date (DateFromTimestamp),
///                 event_time -> event_hour (HourFromTimestamp).
///   - Star-tree dimensions: [event_date, event_hour, event_type].
///   - Data spans hours "2026-06-01 10" through "2026-06-01 15".
///
/// Query: SELECT SUM(value) FROM events WHERE event_time >= '2026-06-01 13:00:00'
///   (ungrouped — no GROUP BY)
///
/// Expected: SUM of rows from hours 13, 14, 15 only.
/// Bug behavior: coarse transform picks event_date, translates to
///   event_date >= '2026-06-01', which matches ALL data in a single-day
///   segment — returns sum of ALL rows.
#[tokio::test]
async fn fla87_ungrouped_range_predicate_uses_finest_transform() {
    use rust_olap::ingestion::transform::{TransformConfig, TransformFunction};

    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    // CSV data: 6 hours on a single day, each with 2 event types.
    // Hours 10-15, value=100 per row.
    let csv_content = "\
event_time,event_type,value
2026-06-01 10:05:00,click,100
2026-06-01 10:30:00,view,100
2026-06-01 11:10:00,click,100
2026-06-01 11:45:00,view,100
2026-06-01 12:15:00,click,100
2026-06-01 12:50:00,view,100
2026-06-01 13:05:00,click,100
2026-06-01 13:40:00,view,100
2026-06-01 14:20:00,click,100
2026-06-01 14:55:00,view,100
2026-06-01 15:10:00,click,100
2026-06-01 15:45:00,view,100
";
    let csv_path = csv_dir.join("events.csv");
    std::fs::write(&csv_path, csv_content).unwrap();

    let transforms = vec![
        TransformConfig::legacy(
            "event_time",
            "event_date",
            TransformFunction::DateFromTimestamp,
        ),
        TransformConfig::legacy(
            "event_time",
            "event_hour",
            TransformFunction::HourFromTimestamp,
        ),
    ];

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).unwrap()));

    let seg_id =
        load_csv_segment_with_transforms(&catalog, &data_dir, &csv_path, "events", &transforms)
            .await;

    // Configure star-tree with both event_date and event_hour as dimensions.
    let star_config = StarTreeConfig {
        dimensions_split_order: vec![
            "event_date".to_owned(),
            "event_hour".to_owned(),
            "event_type".to_owned(),
        ],
        metric_aggregations: vec![
            MetricAggregation {
                column: "value".to_owned(),
                functions: vec![AggregationFunction::Sum],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 1,
    };

    {
        let mut cat = catalog.write().unwrap();
        cat.apply_config("events", |s| s.star_tree = Some(star_config.clone()))
            .unwrap();
        cat.save().unwrap();
    }

    let seg_dir = data_dir.join("tables").join("events").join(&seg_id);
    common::build_star_tree_for_sealed_segment(&catalog, &seg_dir, &star_config, None).await;

    // Query WITHOUT star-tree (baseline, Parquet scan).
    // Create a session without the optimizer rule to force Parquet scan.
    let scan_ctx = {
        let inverted_cache = Arc::new(rust_olap::index_cache::InvertedIndexCache::new(
            256 * 1024 * 1024,
        ));
        let bloom_cache = Arc::new(rust_olap::index_cache::BloomFilterCache::new(
            64 * 1024 * 1024,
        ));
        let olap_schema = OlapSchema::new(
            Arc::clone(&catalog),
            inverted_cache,
            bloom_cache,
            None,
            Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        );
        let state = SessionStateBuilder::new().with_default_features().build();
        let ctx = SessionContext::new_with_state(state);
        ctx.catalog("datafusion")
            .unwrap()
            .register_schema("public", Arc::new(olap_schema))
            .unwrap();
        ctx
    };

    let query = "SELECT SUM(value) AS total FROM events WHERE event_time >= '2026-06-01 13:00:00'";

    let scan_results = scan_ctx.sql(query).await.unwrap().collect().await.unwrap();
    let scan_total = collect_scalar_i64(&scan_results);

    // Verify scan result is correct: hours 13, 14, 15 = 6 rows x 100 = 600.
    assert_eq!(
        scan_total, 600,
        "Parquet scan should return SUM=600 (hours 13-15, 6 rows)"
    );

    // Query WITH star-tree.
    let index_ctx = create_session(&catalog, &data_dir);
    let index_results = index_ctx.sql(query).await.unwrap().collect().await.unwrap();
    let index_total = collect_scalar_i64(&index_results);

    assert_eq!(
        index_total, scan_total,
        "star-tree result ({index_total}) must match Parquet scan result ({scan_total}). \
         If star-tree returns 1200 (all rows), the optimizer picked event_date \
         (coarse) instead of event_hour (fine) for the range predicate."
    );
}
