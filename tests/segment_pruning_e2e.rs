// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end tests for segment pruning optimizations.
//!
//! These tests verify that bloom filter segment pruning and inverted index
//! row-group pruning actually fire in the query path — not just that results
//! are correct. Per CLAUDE.md: "Correct results alone do not prove an index
//! feature works."
//!
//! Phase A: Bloom-filter-based segment pruning — skip entire segments when
//! the bloom filter says a value is definitely absent.
//!
//! Phase B: Inverted index row-group pruning — use inverted index bitmaps to
//! skip row groups within surviving segments via `ParquetAccessPlan`.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::arrow::array::{Array, StringArray};
use datafusion::execution::TaskContext;
use datafusion::parquet::file::reader::FileReader;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::*;
use tempfile::TempDir;

use rust_olap::catalog::BloomFilterColumnConfig;
use rust_olap::parquet_segment::ParquetSegment;
use rust_olap::segment::write_segment;
use rust_olap::table_provider::SegmentTable;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn write_csv(dir: &Path, name: &str, content: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, content).expect("failed to write CSV file");
    path
}

/// Write a segment from a CSV file with optional inverted index and bloom
/// filter columns. Returns the schema and the segment directory path.
async fn write_test_segment(
    csv_path: &Path,
    table_name: &str,
    data_dir: &Path,
    inverted_columns: Option<&[String]>,
    bloom_configs: Option<&[BloomFilterColumnConfig]>,
) -> (datafusion::arrow::datatypes::SchemaRef, PathBuf, usize) {
    let (schema, meta) = write_segment(
        csv_path,
        table_name,
        data_dir,
        None,
        inverted_columns,
        bloom_configs,
        None,
        None,
        None,
    )
    .await
    .expect("write_segment should succeed");

    let seg_dir = data_dir.join("tables").join(table_name).join(&meta.id);

    (schema, seg_dir, meta.row_count)
}

/// Collect all string values from a named column across result batches.
fn collect_string_column(
    results: &[datafusion::arrow::array::RecordBatch],
    col_name: &str,
) -> Vec<String> {
    let mut values = Vec::new();
    for batch in results {
        let col_idx = batch
            .schema()
            .index_of(col_name)
            .expect("column should exist in result");
        let array = batch
            .column(col_idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("column should be StringArray");
        for i in 0..array.len() {
            if !array.is_null(i) {
                values.push(array.value(i).to_owned());
            }
        }
    }
    values
}

/// Count total rows across result batches.
fn total_rows(results: &[datafusion::arrow::array::RecordBatch]) -> usize {
    results
        .iter()
        .map(datafusion::arrow::array::RecordBatch::num_rows)
        .sum()
}

/// Check if the physical plan contains an `EmptyExec` (meaning all segments
/// were pruned before execution). `DataFusion` may wrap `EmptyExec` in a
/// `FilterExec` (because `supports_filters_pushdown` returns `Inexact`), so
/// we walk the plan tree to find it.
fn contains_empty_exec(plan: &dyn ExecutionPlan) -> bool {
    if plan.as_any().downcast_ref::<EmptyExec>().is_some() {
        return true;
    }
    for child in plan.children() {
        if contains_empty_exec(child.as_ref()) {
            return true;
        }
    }
    false
}

/// Check that the plan does NOT contain an `EmptyExec` — meaning segments
/// were NOT pruned and will actually be scanned.
fn has_no_empty_exec(plan: &dyn ExecutionPlan) -> bool {
    !contains_empty_exec(plan)
}

/// Walk the plan tree looking for a `PruningMetrics` metric by name.
///
/// Returns `(matched, pruned)` where:
/// - `matched` = number of items that passed the filter
/// - `pruned` = number of items that were pruned
///
/// For row groups pruned by an inverted-index-provided `ParquetAccessPlan`,
/// the access plan filters row groups BEFORE statistics evaluation. So
/// `matched + pruned` will be less than the total row groups in the file,
/// with the difference being the count pre-filtered by the access plan.
fn find_pruning_metric(plan: &dyn ExecutionPlan, name: &str) -> Option<(usize, usize)> {
    use datafusion::physical_plan::metrics::MetricValue;

    if let Some(metrics) = plan.metrics()
        && let Some(MetricValue::PruningMetrics {
            pruning_metrics, ..
        }) = metrics.sum_by_name(name)
    {
        return Some((pruning_metrics.matched(), pruning_metrics.pruned()));
    }
    for child in plan.children() {
        if let Some(v) = find_pruning_metric(child.as_ref(), name) {
            return Some(v);
        }
    }
    None
}

/// Count the number of file partitions (segments) in the scan node.
///
/// Walks the plan tree to find the `DataSourceExec` node (which is where our
/// `SegmentTable` produces its scan) and returns its partition count. Each
/// surviving segment file becomes one partition.
fn count_scan_partitions(plan: &dyn ExecutionPlan) -> Option<usize> {
    // DataSourceExec is the leaf scan node produced by SegmentTable::scan().
    if plan.name() == "DataSourceExec" {
        return Some(plan.properties().output_partitioning().partition_count());
    }
    for child in plan.children() {
        if let Some(count) = count_scan_partitions(child.as_ref()) {
            return Some(count);
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Test data
// ---------------------------------------------------------------------------

const SEGMENT1_CSV: &str = "\
city,country,population
Tokyo,Japan,13960000
Delhi,India,11030000
";

const SEGMENT2_CSV: &str = "\
city,country,population
London,UK,8982000
Paris,France,2161000
";

fn city_bloom_configs() -> Vec<BloomFilterColumnConfig> {
    vec![BloomFilterColumnConfig {
        column: "city".to_owned(),
        fpp: 0.01,
        ndv: Some(100),
    }]
}

// ---------------------------------------------------------------------------
// Test 1: bloom_filter_prunes_absent_segment
// ---------------------------------------------------------------------------

#[tokio::test]
async fn bloom_filter_prunes_absent_segment() {
    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let bloom_configs = city_bloom_configs();

    // Write segment 1: Tokyo, Delhi
    let csv1 = write_csv(&csv_dir, "seg1.csv", SEGMENT1_CSV);
    let (schema1, seg1_path, rc1) =
        write_test_segment(&csv1, "cities", &data_dir, None, Some(&bloom_configs)).await;

    // Write segment 2: London, Paris
    let csv2 = write_csv(&csv_dir, "seg2.csv", SEGMENT2_CSV);
    let (_schema2, seg2_path, rc2) =
        write_test_segment(&csv2, "cities", &data_dir, None, Some(&bloom_configs)).await;

    // Create SegmentTable WITH bloom filter pruning enabled via ParquetSegments.
    let segments: Vec<Arc<ParquetSegment>> = vec![
        Arc::new(ParquetSegment::new(
            seg1_path,
            Arc::clone(&schema1),
            None,
            None,
            rc1,
        )),
        Arc::new(ParquetSegment::new(
            seg2_path,
            Arc::clone(&schema1),
            None,
            None,
            rc2,
        )),
    ];
    let segment_table = SegmentTable::new(
        schema1,
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(segment_table)).unwrap();

    // Query for Tokyo — should return exactly 1 row from segment 1.
    let df = ctx
        .sql("SELECT city, country FROM t WHERE city = 'Tokyo'")
        .await
        .expect("SQL should parse");
    let results = df.collect().await.expect("query should succeed");

    assert_eq!(
        total_rows(&results),
        1,
        "should return exactly 1 row for Tokyo"
    );
    let cities = collect_string_column(&results, "city");
    assert_eq!(cities, vec!["Tokyo"], "returned city should be Tokyo");

    // Verify pruning: the scan node should only have 1 file partition
    // (segment 2 pruned by bloom filter since Tokyo is absent from it).
    let df2 = ctx
        .sql("SELECT city, country FROM t WHERE city = 'Tokyo'")
        .await
        .unwrap();
    let plan = df2.create_physical_plan().await.unwrap();
    let partition_count =
        count_scan_partitions(plan.as_ref()).expect("should find DataSourceExec scan node in plan");
    assert_eq!(
        partition_count, 1,
        "bloom filter should prune segment 2 — only 1 scan partition expected, got {partition_count}"
    );

    // Query for NONEXISTENT value — should return empty AND produce an EmptyExec
    // (both segments pruned by bloom filter).
    let df3 = ctx
        .sql("SELECT * FROM t WHERE city = 'NONEXISTENT'")
        .await
        .unwrap();
    let plan3 = df3.create_physical_plan().await.unwrap();
    assert!(
        contains_empty_exec(plan3.as_ref()),
        "query for NONEXISTENT should produce EmptyExec (all segments pruned by bloom filter)"
    );

    let task_ctx = Arc::new(TaskContext::default());
    let results3 = collect(Arc::clone(&plan3), task_ctx)
        .await
        .expect("collect should succeed");
    assert_eq!(
        total_rows(&results3),
        0,
        "NONEXISTENT query should return 0 rows"
    );
}

// ---------------------------------------------------------------------------
// Test 2: bloom_filter_safe_fallback_without_bloom_data
// ---------------------------------------------------------------------------

#[tokio::test]
async fn bloom_filter_safe_fallback_without_bloom_data() {
    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    // Write a segment WITHOUT bloom filters — no bloom_configs passed.
    let csv1 = write_csv(&csv_dir, "seg1.csv", SEGMENT1_CSV);
    let (schema, seg_path, rc) =
        write_test_segment(&csv1, "fallback_test", &data_dir, None, None).await;

    let segments: Vec<Arc<ParquetSegment>> = vec![Arc::new(ParquetSegment::new(
        seg_path,
        Arc::clone(&schema),
        None,
        None,
        rc,
    ))];
    let segment_table = SegmentTable::new(
        schema,
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(segment_table)).unwrap();

    // Query for existing value — should return correct results via normal scan.
    let df = ctx
        .sql("SELECT city FROM t WHERE city = 'Tokyo'")
        .await
        .expect("SQL should parse");
    let results = df.collect().await.expect("query should succeed");

    assert_eq!(total_rows(&results), 1, "should return 1 row for Tokyo");
    let cities = collect_string_column(&results, "city");
    assert_eq!(cities, vec!["Tokyo"], "returned city should be Tokyo");

    // Without bloom filter data in the Parquet file, no pruning can happen.
    // The plan should NOT be EmptyExec even for absent values.
    let df2 = ctx
        .sql("SELECT city FROM t WHERE city = 'NONEXISTENT'")
        .await
        .unwrap();
    let plan = df2.create_physical_plan().await.unwrap();
    assert!(
        has_no_empty_exec(plan.as_ref()),
        "without bloom filter data in Parquet, plan should NOT be EmptyExec (segment is scanned)"
    );

    // Result should still be correct (0 rows via DataFusion's filter).
    let task_ctx = Arc::new(TaskContext::default());
    let results2 = collect(plan, task_ctx)
        .await
        .expect("collect should succeed");
    assert_eq!(
        total_rows(&results2),
        0,
        "NONEXISTENT query should return 0 rows via normal scan"
    );
}

// ---------------------------------------------------------------------------
// Test 3: inverted_index_prunes_segments
// ---------------------------------------------------------------------------

#[tokio::test]
async fn inverted_index_prunes_segments() {
    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let inv_columns = vec!["city".to_owned()];

    // Write segment 1: Tokyo, Delhi — WITH inverted index on "city".
    let csv1 = write_csv(&csv_dir, "seg1.csv", SEGMENT1_CSV);
    let (schema1, seg1_path, rc1) =
        write_test_segment(&csv1, "inv_test", &data_dir, Some(&inv_columns), None).await;

    // Write segment 2: London, Paris — WITH inverted index on "city".
    let csv2 = write_csv(&csv_dir, "seg2.csv", SEGMENT2_CSV);
    let (_schema2, seg2_path, rc2) =
        write_test_segment(&csv2, "inv_test", &data_dir, Some(&inv_columns), None).await;

    // Create SegmentTable — inverted indexes loaded lazily by ParquetSegments.
    let segments: Vec<Arc<ParquetSegment>> = vec![
        Arc::new(ParquetSegment::new(
            seg1_path,
            Arc::clone(&schema1),
            None,
            None,
            rc1,
        )),
        Arc::new(ParquetSegment::new(
            seg2_path,
            Arc::clone(&schema1),
            None,
            None,
            rc2,
        )),
    ];
    let segment_table = SegmentTable::new(
        schema1,
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(segment_table)).unwrap();

    // Query for Tokyo — only segment 1 has it.
    let df = ctx
        .sql("SELECT city, country FROM t WHERE city = 'Tokyo'")
        .await
        .expect("SQL should parse");
    let results = df.collect().await.expect("query should succeed");

    assert_eq!(total_rows(&results), 1, "should return 1 row for Tokyo");
    let cities = collect_string_column(&results, "city");
    assert_eq!(cities, vec!["Tokyo"], "returned city should be Tokyo");

    // Verify pruning: the scan node should only have 1 file partition
    // (segment 2 pruned by inverted index since Tokyo is absent from it).
    let df2 = ctx
        .sql("SELECT city, country FROM t WHERE city = 'Tokyo'")
        .await
        .unwrap();
    let plan = df2.create_physical_plan().await.unwrap();
    let partition_count =
        count_scan_partitions(plan.as_ref()).expect("should find DataSourceExec scan node in plan");
    assert_eq!(
        partition_count, 1,
        "inverted index should prune segment 2 — only 1 scan partition expected, got {partition_count}"
    );

    // Query for NONEXISTENT — both segments pruned, should produce EmptyExec.
    let df3 = ctx
        .sql("SELECT * FROM t WHERE city = 'NONEXISTENT'")
        .await
        .unwrap();
    let plan3 = df3.create_physical_plan().await.unwrap();
    assert!(
        contains_empty_exec(plan3.as_ref()),
        "query for NONEXISTENT should produce EmptyExec (both segments pruned by inverted index)"
    );

    let task_ctx = Arc::new(TaskContext::default());
    let results3 = collect(Arc::clone(&plan3), task_ctx)
        .await
        .expect("collect should succeed");
    assert_eq!(
        total_rows(&results3),
        0,
        "NONEXISTENT query should return 0 rows"
    );
}

// ---------------------------------------------------------------------------
// Test 4: inverted_index_row_group_pruning
// ---------------------------------------------------------------------------

#[tokio::test]
async fn inverted_index_row_group_pruning() {
    use datafusion::arrow::array::{Int64Array, RecordBatch, StringBuilder};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::properties::WriterProperties;

    let tmp = TempDir::new().expect("create temp dir");
    let seg_dir = tmp.path().join("segment");
    std::fs::create_dir_all(&seg_dir).unwrap();
    let parquet_path = seg_dir.join("data.parquet");

    // Build 60 rows as RecordBatches. Place "TARGET" city only in rows 0-4
    // (first row group when row_group_size=10).
    let schema = Arc::new(Schema::new(vec![
        Field::new("city", DataType::Utf8, false),
        Field::new("country", DataType::Utf8, false),
        Field::new("population", DataType::Int64, false),
    ]));

    let num_rows = 60;
    let mut city_builder = StringBuilder::with_capacity(num_rows, num_rows * 10);
    let mut country_builder = StringBuilder::with_capacity(num_rows, num_rows * 12);
    let mut pop_values = Vec::with_capacity(num_rows);

    for i in 0..num_rows {
        let country = format!("Country_{i}");
        if i < 5 {
            city_builder.append_value("TARGET");
        } else {
            city_builder.append_value(format!("Other_{i}"));
        }
        country_builder.append_value(&country);
        pop_values.push(1_000_000_i64 + i64::try_from(i).expect("i < 60, fits in i64"));
    }

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(city_builder.finish()),
            Arc::new(country_builder.finish()),
            Arc::new(Int64Array::from(pop_values)),
        ],
    )
    .expect("build RecordBatch");

    // Write Parquet with row_group_size=10 to force multiple row groups.
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(10))
        .build();
    let file = std::fs::File::create(&parquet_path).expect("create parquet file");
    let mut writer =
        ArrowWriter::try_new(file, Arc::clone(&schema), Some(props)).expect("create ArrowWriter");
    writer.write(&batch).expect("write batch");
    writer.close().expect("close writer");

    // Verify we got multiple row groups.
    let parquet_file = std::fs::File::open(&parquet_path).expect("open parquet file");
    let reader = datafusion::parquet::file::reader::SerializedFileReader::new(parquet_file)
        .expect("create parquet reader");
    let num_row_groups = reader.metadata().num_row_groups();
    assert!(
        num_row_groups >= 5,
        "with row_group_size=10 and 60 rows, expected at least 5 row groups, got {num_row_groups}"
    );

    // Build inverted index on "city" column from the batch.
    let inv_columns = vec!["city".to_owned()];
    rust_olap::inverted_index::build_and_write(&seg_dir, &[batch], &inv_columns)
        .expect("build inverted index");

    // Create SegmentTable and query for TARGET.
    let segments: Vec<Arc<ParquetSegment>> = vec![Arc::new(ParquetSegment::new(
        seg_dir.clone(),
        Arc::clone(&schema),
        None,
        None,
        num_rows,
    ))];
    let segment_table = SegmentTable::new(
        schema,
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(segment_table)).unwrap();

    let df = ctx
        .sql("SELECT city, country FROM t WHERE city = 'TARGET'")
        .await
        .expect("SQL should parse");

    // Execute the plan and collect metrics.
    let task_ctx = Arc::new(df.task_ctx());
    let plan = df
        .create_physical_plan()
        .await
        .expect("should create physical plan");
    let results = collect(Arc::clone(&plan), task_ctx)
        .await
        .expect("query should succeed");

    // Correctness: should return exactly 5 rows (all TARGET rows).
    assert_eq!(
        total_rows(&results),
        5,
        "should return exactly 5 TARGET rows"
    );

    // Verify row group pruning via DataFusion metrics.
    // The inverted index bitmap tells us TARGET is only in rows 0-4, which
    // maps to the first row group. All other row groups should be skipped
    // via the ParquetAccessPlan.
    //
    // The access plan pre-filters row groups BEFORE DataFusion's statistics
    // evaluation runs. So `matched + pruned` from `row_groups_pruned_statistics`
    // will be much less than the total row groups in the file. The difference
    // represents row groups skipped by our inverted index access plan.
    let (matched, stats_pruned) =
        find_pruning_metric(plan.as_ref(), "row_groups_pruned_statistics")
            .expect("should find row_groups_pruned_statistics metric in execution plan");
    let stats_evaluated = matched + stats_pruned;
    let access_plan_skipped = num_row_groups - stats_evaluated;
    assert!(
        access_plan_skipped >= 4,
        "expected at least 4 row groups skipped by inverted index access plan \
         (only first row group has TARGET), but only {access_plan_skipped} were skipped. \
         total={num_row_groups}, stats_evaluated={stats_evaluated} (matched={matched}, pruned={stats_pruned})"
    );
}

// ---------------------------------------------------------------------------
// Test 5: correctness_regression_results_identical
// ---------------------------------------------------------------------------

/// Assert that two result sets are identical (same row count, same values
/// in every column). Used by the correctness regression test to compare
/// pruning-enabled vs pruning-disabled results.
fn assert_results_identical(
    results_a: &[datafusion::arrow::array::RecordBatch],
    results_b: &[datafusion::arrow::array::RecordBatch],
    sql: &str,
) {
    let rows_a = total_rows(results_a);
    let rows_b = total_rows(results_b);
    assert_eq!(
        rows_a, rows_b,
        "row count mismatch for query: {sql}\npruning={rows_a}, no_pruning={rows_b}"
    );

    if rows_a > 0 {
        let schema = results_a[0].schema();
        for field in schema.fields() {
            let col_name = field.name();
            let vals_a = collect_column_as_strings(results_a, col_name);
            let vals_b = collect_column_as_strings(results_b, col_name);
            assert_eq!(
                vals_a, vals_b,
                "value mismatch in column '{col_name}' for query: {sql}"
            );
        }
    }
}

#[tokio::test]
async fn correctness_regression_results_identical() {
    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let bloom_configs = city_bloom_configs();
    let inv_columns = vec!["city".to_owned()];

    // Write segments with BOTH bloom filters AND inverted indexes.
    let csv1 = write_csv(&csv_dir, "seg1.csv", SEGMENT1_CSV);
    let (schema1, seg1_path, rc1) = write_test_segment(
        &csv1,
        "regression_test",
        &data_dir,
        Some(&inv_columns),
        Some(&bloom_configs),
    )
    .await;

    let csv2 = write_csv(&csv_dir, "seg2.csv", SEGMENT2_CSV);
    let (_schema2, seg2_path, rc2) = write_test_segment(
        &csv2,
        "regression_test",
        &data_dir,
        Some(&inv_columns),
        Some(&bloom_configs),
    )
    .await;

    // Session A: pruning ENABLED (indexes loaded lazily via ParquetSegments).
    let pruning_segments: Vec<Arc<ParquetSegment>> = vec![
        Arc::new(ParquetSegment::new(
            seg1_path,
            Arc::clone(&schema1),
            None,
            None,
            rc1,
        )),
        Arc::new(ParquetSegment::new(
            seg2_path,
            Arc::clone(&schema1),
            None,
            None,
            rc2,
        )),
    ];
    let pruning_table = SegmentTable::new(
        Arc::clone(&schema1),
        pruning_segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );
    let ctx_pruning = SessionContext::new();
    ctx_pruning
        .register_table("t", Arc::new(pruning_table))
        .unwrap();

    // Session B: pruning DISABLED — write fresh segments without any indexes.
    let csv1b = write_csv(&csv_dir, "seg1b.csv", SEGMENT1_CSV);
    let (schema1b, seg1b_path, rc1b) =
        write_test_segment(&csv1b, "regression_noidx", &data_dir, None, None).await;

    let csv2b = write_csv(&csv_dir, "seg2b.csv", SEGMENT2_CSV);
    let (_schema2b, seg2b_path, rc2b) =
        write_test_segment(&csv2b, "regression_noidx", &data_dir, None, None).await;

    let no_pruning_segments: Vec<Arc<ParquetSegment>> = vec![
        Arc::new(ParquetSegment::new(
            seg1b_path,
            Arc::clone(&schema1b),
            None,
            None,
            rc1b,
        )),
        Arc::new(ParquetSegment::new(
            seg2b_path,
            Arc::clone(&schema1b),
            None,
            None,
            rc2b,
        )),
    ];
    let no_pruning_table = SegmentTable::new(
        schema1b,
        no_pruning_segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );
    let ctx_no_pruning = SessionContext::new();
    ctx_no_pruning
        .register_table("t", Arc::new(no_pruning_table))
        .unwrap();

    // Run the same queries against both sessions and compare results.
    let queries = [
        "SELECT city, country, population FROM t WHERE city = 'Tokyo' ORDER BY city",
        "SELECT city, country, population FROM t WHERE city = 'London' ORDER BY city",
        "SELECT city, country, population FROM t WHERE city = 'NONEXISTENT' ORDER BY city",
        "SELECT city, country, population FROM t ORDER BY city",
        "SELECT COUNT(*) AS cnt FROM t WHERE city = 'Delhi'",
    ];

    for sql in &queries {
        let results_pruning = ctx_pruning.sql(sql).await.unwrap().collect().await.unwrap();
        let results_no_pruning = ctx_no_pruning
            .sql(sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_results_identical(&results_pruning, &results_no_pruning, sql);
    }
}

/// Collect all values from a named column across result batches as strings.
fn collect_column_as_strings(
    results: &[datafusion::arrow::array::RecordBatch],
    col_name: &str,
) -> Vec<String> {
    use datafusion::arrow::array::Array;
    use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};

    let mut values = Vec::new();
    let opts = FormatOptions::default();
    for batch in results {
        let col_idx = batch
            .schema()
            .index_of(col_name)
            .expect("column should exist in result");
        let array = batch.column(col_idx);
        let formatter =
            ArrayFormatter::try_new(array.as_ref(), &opts).expect("should create array formatter");
        for i in 0..array.len() {
            values.push(format!("{}", formatter.value(i)));
        }
    }
    values
}
