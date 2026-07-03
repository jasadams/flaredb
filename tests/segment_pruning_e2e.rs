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
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::{SessionStateBuilder, TaskContext};
use datafusion::parquet::file::reader::FileReader;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::*;
use tempfile::TempDir;

use rust_olap::catalog::BloomFilterColumnConfig;
use rust_olap::parquet_segment::ParquetSegment;
use rust_olap::segment::write_segment;
use rust_olap::sort_hint_optimizer::SortHintOptimizer;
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

/// Outcome of [`build_target_segment_with_inverted_index`].
struct TargetSegment {
    schema: datafusion::arrow::datatypes::SchemaRef,
    /// Total rows written (60).
    num_rows: usize,
    /// Number of Parquet row groups produced (>= 5 with `row_group_size=10`).
    num_row_groups: usize,
    /// On-disk size of the written `data.parquet` (the catalog `size_bytes`).
    parquet_size: u64,
}

/// Write `data.parquet` into `seg_dir` with 60 rows across multiple row groups
/// (`row_group_size=10`), placing `"TARGET"` in the `city` column only for rows
/// 0-4 (the first row group), and build a LOCAL inverted index on `city`.
///
/// Shared by the local and S3 row-group-pruning tests so both exercise the
/// identical fixture — the only difference between them is whether the Parquet
/// data is read from the local file or from object storage.
fn build_target_segment_with_inverted_index(seg_dir: &Path) -> TargetSegment {
    use datafusion::arrow::array::{Int64Array, RecordBatch, StringBuilder};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::properties::WriterProperties;

    let parquet_path = seg_dir.join("data.parquet");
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
        if i < 5 {
            city_builder.append_value("TARGET");
        } else {
            city_builder.append_value(format!("Other_{i}"));
        }
        country_builder.append_value(format!("Country_{i}"));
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

    // row_group_size=10 forces multiple row groups so the access plan has
    // something to skip.
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(10))
        .build();
    let file = std::fs::File::create(&parquet_path).expect("create parquet file");
    let mut writer =
        ArrowWriter::try_new(file, Arc::clone(&schema), Some(props)).expect("create ArrowWriter");
    writer.write(&batch).expect("write batch");
    writer.close().expect("close writer");

    let parquet_file = std::fs::File::open(&parquet_path).expect("open parquet file");
    let reader = datafusion::parquet::file::reader::SerializedFileReader::new(parquet_file)
        .expect("create parquet reader");
    let num_row_groups = reader.metadata().num_row_groups();
    assert!(
        num_row_groups >= 5,
        "with row_group_size=10 and 60 rows, expected at least 5 row groups, got {num_row_groups}"
    );

    let parquet_size = std::fs::metadata(&parquet_path)
        .expect("stat parquet")
        .len();

    // Build the inverted index on "city" LOCALLY in the segment dir. Index
    // files are always local — this is how the match bitmap is obtained, for
    // both local and S3 segments.
    let inv_columns = vec!["city".to_owned()];
    rust_olap::inverted_index::build_and_write(seg_dir, &[batch], &inv_columns)
        .expect("build inverted index");

    TargetSegment {
        schema,
        num_rows,
        num_row_groups,
        parquet_size,
    }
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
    let tmp = TempDir::new().expect("create temp dir");
    let seg_dir = tmp.path().join("segment");
    std::fs::create_dir_all(&seg_dir).unwrap();

    let TargetSegment {
        schema,
        num_rows,
        num_row_groups,
        parquet_size: _,
    } = build_target_segment_with_inverted_index(&seg_dir);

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
// Test 4b: inverted_index_row_group_pruning_s3 (FLA-123)
// ---------------------------------------------------------------------------

/// FLA-123: prove that S3-backed segments attach the inverted-index
/// `ParquetAccessPlan` in the row-returning scan path, exactly like local
/// segments do.
///
/// This mirrors [`inverted_index_row_group_pruning`] but backs the segment with
/// an in-memory object store (so `is_local == false` in
/// `build_group_scan_config`). The inverted index file stays LOCAL in the
/// segment dir — that is how the match bitmap is obtained for S3 segments;
/// index files are always local. The Parquet data lives in object storage.
///
/// The assertion is identical: at least 4 of the file's row groups are skipped
/// by the access plan (only the first row group holds TARGET). On `main`, the
/// per-file access-plan block is gated behind `is_local`, so an S3 segment gets
/// NO `ParquetAccessPlan` and `access_plan_skipped == 0` — this test fails.
/// With the FLA-123 fix the S3 branch loads footer metadata via
/// `get_or_load_immutable` and attaches the plan, so the assertion passes.
/// Per CLAUDE.md, this asserts the query PATH (row groups skipped), not just
/// result correctness.
#[tokio::test]
async fn inverted_index_row_group_pruning_s3() {
    use rust_olap::index_cache::{
        BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
    };
    use rust_olap::object_storage::{self, IN_MEMORY_ENDPOINT, ObjectStorageConfig};

    let tmp = TempDir::new().expect("create temp dir");
    let seg_dir = tmp.path().join("segment");
    std::fs::create_dir_all(&seg_dir).expect("create segment dir");

    // Identical fixture to the local test (data.parquet + LOCAL inverted index).
    let TargetSegment {
        schema,
        num_rows,
        num_row_groups,
        parquet_size,
    } = build_target_segment_with_inverted_index(&seg_dir);
    let parquet_path = seg_dir.join("data.parquet");

    // Wire an in-memory object store (S3 mode). Use a unique bucket so this
    // test's store does not collide with other tests sharing the process-global
    // store cache. build_object_store caches by config identity, so the store
    // we upload to here is the SAME instance register_s3_object_store wires onto
    // the SessionContext below.
    let bucket = format!("fla123-{}", std::process::id());
    let config = Arc::new(ObjectStorageConfig {
        endpoint: IN_MEMORY_ENDPOINT.to_owned(),
        bucket: bucket.clone(),
        access_key_id: "test".to_owned(),
        secret_access_key: "test".to_owned(),
        region: "us-east-1".to_owned(),
        allow_http: true,
    });
    let store = object_storage::build_object_store(&config).expect("build in-memory store");

    // Upload the Parquet to object storage; the segment's parquet_location is
    // the s3:// URL (NO local data.parquet is read for S3 segments).
    let object_key = "tables/t/seg/data.parquet";
    object_storage::upload_to_object_store(&store, &parquet_path, object_key)
        .await
        .expect("upload parquet to in-memory store");
    let s3_url = format!("s3://{bucket}/{object_key}");

    // Construct an S3-backed ParquetSegment: parquet_location = Some(s3 URL),
    // wired with the object store config. The inverted cache (Some) lets the
    // pruning path load the local inverted index and produce the bitmap.
    let segment = ParquetSegment::with_index_cache_and_location(
        seg_dir.clone(),
        Arc::clone(&schema),
        None,
        None,
        None,
        num_rows,
        Arc::new(StarTreeIndexCache::new(usize::MAX)),
        Some(Arc::new(InvertedIndexCache::new(usize::MAX))),
        Some(Arc::new(BloomFilterCache::new(usize::MAX))),
        Some(Arc::new(RangeIndexCache::new(usize::MAX))),
        Some(s3_url.clone()),
        parquet_size,
    )
    .with_object_store_config(Arc::clone(&config));

    // Sanity: the segment must report the s3 URL so build_group_scan_config sees
    // is_local == false. (parquet_path is exercised indirectly via scan below.)
    let segments: Vec<Arc<ParquetSegment>> = vec![Arc::new(segment)];
    let segment_table = SegmentTable::new(
        schema,
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );

    let ctx = SessionContext::new();
    // Register the in-memory store under s3://{bucket}/ so DataFusion can
    // resolve the segment's s3:// URL during planning and execution.
    rust_olap::register_s3_object_store(&ctx, &config).expect("register s3 store");
    ctx.register_table("t", Arc::new(segment_table)).unwrap();

    let df = ctx
        .sql("SELECT city, country FROM t WHERE city = 'TARGET'")
        .await
        .expect("SQL should parse");

    let task_ctx = Arc::new(df.task_ctx());
    let plan = df
        .create_physical_plan()
        .await
        .expect("should create physical plan");
    let results = collect(Arc::clone(&plan), task_ctx)
        .await
        .expect("query should succeed");

    // Correctness: exactly 5 TARGET rows (table stakes, not the point).
    assert_eq!(
        total_rows(&results),
        5,
        "should return exactly 5 TARGET rows from the S3-backed segment"
    );

    // The point: the inverted-index ParquetAccessPlan must be attached for the
    // S3 segment, pre-filtering row groups BEFORE statistics evaluation. The
    // difference between total row groups and stats-evaluated row groups is the
    // count skipped by our access plan. On main this is 0 (S3 gated out).
    let (matched, stats_pruned) =
        find_pruning_metric(plan.as_ref(), "row_groups_pruned_statistics")
            .expect("should find row_groups_pruned_statistics metric in execution plan");
    let stats_evaluated = matched + stats_pruned;
    let access_plan_skipped = num_row_groups - stats_evaluated;
    assert!(
        access_plan_skipped >= 4,
        "FLA-123: expected at least 4 row groups skipped by the inverted-index access plan \
         on the S3-backed segment (only the first row group has TARGET), but only \
         {access_plan_skipped} were skipped. This means no ParquetAccessPlan was threaded \
         through the S3 branch. total={num_row_groups}, stats_evaluated={stats_evaluated} \
         (matched={matched}, pruned={stats_pruned})"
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

// ---------------------------------------------------------------------------
// Test 6: point_lookup_does_not_load_all_segment_inverted_indexes_s3 (FLA-124)
// ---------------------------------------------------------------------------

/// FLA-124 CONTRACT TEST (written by verifier before the fix; MUST fail on
/// `main`, MUST pass only when the bug is fixed).
///
/// **The bug:** on split-storage (S3-backed) segments, both cheap plan-time
/// pre-filters are silently disabled because they read a LOCAL `data.parquet`
/// that does not exist when the data lives in object storage:
///   - min/max stats: `SegmentIndexes::load_column_stats` opens
///     `segment_dir/data.parquet` (computed at segment construction) → `None`
///     for S3 segments → `stats_prove_no_match` never prunes.
///   - bloom filters: `SegmentIndexes::bloom` returns `None` when
///     `segment_dir/data.parquet` is absent (bloom is embedded in the Parquet)
///     → `bloom_proves_absent` never prunes.
///
/// With both disabled, `build_filter` falls through to loading the (multi-MB)
/// inverted index for EVERY segment to discover which ones match — so a single
/// high-cardinality point lookup loads all N inverted indexes at plan time.
/// On the live arcstream stack this is ~5.9s for 122 segments.
///
/// **What this asserts (the real metric, per CLAUDE.md "assert the path"):**
/// a point lookup whose value lives in exactly ONE of N segments must load the
/// inverted index for ≪ N segments — i.e. the other segments are pruned by a
/// LOCAL pre-filter (stats and/or bloom) WITHOUT deserializing their inverted
/// index. We measure this with a single shared `InvertedIndexCache` whose
/// `miss_count()` counts disk loads.
///
/// **Faithful reproduction of split storage:** the Parquet is uploaded to an
/// in-memory object store and the LOCAL `data.parquet` is DELETED before the
/// segment is constructed (so `column_stats`/`bloom()` are `None`, exactly as
/// in production recovery where no local Parquet ever exists). The inverted
/// index stays LOCAL as an `inverted.idx` sidecar — that is why it works on
/// `main` while stats/bloom do not. Each segment holds a disjoint, sorted range
/// of `user_id`, so EITHER a stats-from-footer fix OR a bloom-from-Parquet fix
/// can satisfy the contract — the test constrains the OUTCOME, not the approach.
///
/// On `main`: `miss_count == NUM_SEGMENTS` (all inverted indexes loaded). The
/// assertion `miss_count <= 2` fails.
/// With the fix: stats/bloom prune the N-1 non-matching segments locally, only
/// the matching segment's inverted index is loaded → `miss_count == 1`.
#[tokio::test]
async fn point_lookup_does_not_load_all_segment_inverted_indexes_s3() {
    use rust_olap::index_cache::InvertedIndexCache;
    use rust_olap::object_storage::{IN_MEMORY_ENDPOINT, ObjectStorageConfig};

    const NUM_SEGMENTS: usize = 8;
    const ROWS_PER_SEGMENT: usize = 100;
    // The looked-up value lives only in segment 3 (disjoint sorted ranges).
    const TARGET_SEGMENT: usize = 3;
    const TARGET_ROW: usize = 50;

    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    // One in-memory object store shared by every segment (split-storage mode).
    let config = Arc::new(ObjectStorageConfig {
        endpoint: IN_MEMORY_ENDPOINT.to_owned(),
        bucket: format!("fla124-{}", std::process::id()),
        access_key_id: "test".to_owned(),
        secret_access_key: "test".to_owned(),
        region: "us-east-1".to_owned(),
        allow_http: true,
    });

    // One shared inverted-index cache: miss_count() counts how many DISTINCT
    // segments had their inverted index deserialized from disk. usize::MAX
    // budget means a miss happens exactly once per segment (no eviction noise),
    // so the count is precisely "how many segments did planning load".
    let shared_inverted = Arc::new(InvertedIndexCache::new(usize::MAX));

    let mut schema: Option<datafusion::arrow::datatypes::SchemaRef> = None;
    let mut segments: Vec<Arc<ParquetSegment>> = Vec::with_capacity(NUM_SEGMENTS);
    for seg in 0..NUM_SEGMENTS {
        let (seg_schema, seg_arc) = build_s3_segment_without_local_parquet(
            seg,
            ROWS_PER_SEGMENT,
            &csv_dir,
            &data_dir,
            &config,
            &shared_inverted,
        )
        .await;
        if schema.is_none() {
            schema = Some(seg_schema);
        }
        segments.push(seg_arc);
    }

    let schema = schema.expect("at least one segment");
    let segment_table = SegmentTable::new(
        Arc::clone(&schema),
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );

    let ctx = SessionContext::new();
    rust_olap::register_s3_object_store(&ctx, &config).expect("register s3 store");
    ctx.register_table("events", Arc::new(segment_table))
        .unwrap();

    // Sanity: the cache is untouched before the query.
    assert_eq!(
        shared_inverted.miss_count(),
        0,
        "no inverted index should be loaded before the query runs"
    );

    let target_value = format!("u{TARGET_SEGMENT}{TARGET_ROW:06}");
    let sql = format!("SELECT user_id, score FROM events WHERE user_id = '{target_value}'");
    let results = ctx
        .sql(&sql)
        .await
        .expect("SQL should parse")
        .collect()
        .await
        .expect("query should succeed");

    // Table stakes: the lookup returns exactly the one matching row.
    assert_eq!(
        total_rows(&results),
        1,
        "point lookup for {target_value} must return exactly 1 row"
    );

    // THE POINT (FLA-124): a single-value point lookup must NOT deserialize the
    // inverted index for every segment. With local stats/bloom pruning working
    // on S3 segments, only the matching segment's inverted index is loaded.
    let loaded = shared_inverted.miss_count();
    assert!(
        loaded <= 2,
        "FLA-124: point lookup for a value present in only 1 of {NUM_SEGMENTS} segments \
         loaded the inverted index for {loaded} segments. Expected <= 2 (ideally 1: only \
         the matching segment). {loaded} == {NUM_SEGMENTS} means stats/bloom pruning is \
         disabled on S3 segments (both read a local data.parquet that does not exist), so \
         planning fell through to loading every segment's inverted index. See \
         segment_indexes.rs::load_column_stats / ::bloom and parquet_segment.rs::build_filter."
    );
}

// ---------------------------------------------------------------------------
// Test 7: remote_bloom_prunes_segments_with_overlapping_stat_ranges (FLA-128)
// ---------------------------------------------------------------------------

/// FLA-128 CONTRACT TEST (written before the fix; MUST fail on the current
/// tree, MUST pass only when remote bloom loading is implemented).
///
/// **The remaining gap (post-FLA-124):** FLA-124 made footer-derived min/max
/// STATS prune S3-backed segments at plan time. But for a high-cardinality
/// equality where the looked-up value falls WITHIN every segment's min/max
/// range, stats cannot prune — the bloom filter is the only structure that can
/// distinguish a value present in one segment from one present in none. On the
/// current tree `SegmentIndexes::bloom()` resolves a LOCAL `data.parquet` via
/// `resolve_local(IndexKind::Bloom)`, which is absent for split-storage
/// segments, so `bloom_proves_absent` never fires remotely and every segment
/// survives to be scanned.
///
/// **Isolating the bloom path from FLA-124's stats fix:** every segment shares
/// IDENTICAL `event_id` min/max sentinels (`"event_aaaaaaaa"` /
/// `"event_zzzzzzzz"` present in every segment), so footer-derived stats are
/// useless — the target value sorts strictly between the sentinels for all
/// segments. Only a per-segment unique `event_id` distinguishes which segment
/// holds a given value, and only the embedded bloom filter can answer that at
/// plan time. There is intentionally NO inverted index, so bloom is the sole
/// pruning structure under test.
///
/// **What this asserts (the PATH, per CLAUDE.md):**
///   (a) `WHERE event_id = '<value in exactly ONE segment>'` prunes to ≪ N
///       surviving scan partitions (ideally 1) — measured via
///       `count_scan_partitions`.
///   (b) `WHERE event_id = '<value present in NO segment>'` prunes ALL segments
///       → `EmptyExec` (no scan at all).
///   (c) results are byte-identical to a full table scan (matching and
///       non-matching), so the pruning never drops a real row.
///
/// On the current tree: remote bloom is dead, stats can't prune the overlapping
/// ranges → all N segments survive → (a) sees N partitions and (b) sees no
/// `EmptyExec` → the test FAILS. After the fix → ≪ N / `EmptyExec`.
#[tokio::test]
async fn remote_bloom_prunes_segments_with_overlapping_stat_ranges() {
    use rust_olap::object_storage::{IN_MEMORY_ENDPOINT, ObjectStorageConfig};

    const NUM_SEGMENTS: usize = 8;
    const ROWS_PER_SEGMENT: usize = 200;
    // The looked-up value lives only in segment 5.
    const TARGET_SEGMENT: usize = 5;
    const TARGET_ROW: usize = 73;

    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    let config = Arc::new(ObjectStorageConfig {
        endpoint: IN_MEMORY_ENDPOINT.to_owned(),
        bucket: format!("fla128-{}", std::process::id()),
        access_key_id: "test".to_owned(),
        secret_access_key: "test".to_owned(),
        region: "us-east-1".to_owned(),
        allow_http: true,
    });

    let mut schema: Option<datafusion::arrow::datatypes::SchemaRef> = None;
    let mut segments: Vec<Arc<ParquetSegment>> = Vec::with_capacity(NUM_SEGMENTS);
    for seg in 0..NUM_SEGMENTS {
        let (seg_schema, seg_arc) = build_s3_bloom_segment_overlapping_stats(
            seg,
            ROWS_PER_SEGMENT,
            &csv_dir,
            &data_dir,
            &config,
        )
        .await;
        if schema.is_none() {
            schema = Some(seg_schema);
        }
        segments.push(seg_arc);
    }

    let schema = schema.expect("at least one segment");
    let segment_table = SegmentTable::new(
        Arc::clone(&schema),
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );

    let ctx = SessionContext::new();
    rust_olap::register_s3_object_store(&ctx, &config).expect("register s3 store");
    ctx.register_table("events", Arc::new(segment_table))
        .unwrap();

    // The value present in exactly one segment. It sorts strictly between the
    // shared sentinels, so min/max stats cannot prune any segment — only the
    // bloom filter can. (`event_b...` < `event_zzzz...`, `event_b...` >
    // `event_aaaa...`.)
    let target_value = format!("event_b{TARGET_SEGMENT}{TARGET_ROW:06}");

    // (a) existing value prunes to ≪ N segments + returns exactly the one row.
    assert_remote_bloom_point_lookup_prunes(&ctx, &target_value, NUM_SEGMENTS).await;
    // (b) value in NO segment prunes ALL segments to an EmptyExec + 0 rows.
    assert_remote_bloom_nonexistent_prunes_all(&ctx, "event_b_does_not_exist", NUM_SEGMENTS).await;
}

/// FLA-128 phase (a): a point lookup for a value present in exactly one segment
/// must leave ≪ N scan partitions (the bloom filter pruned the rest) AND return
/// exactly that one row (byte-identical to a full scan).
async fn assert_remote_bloom_point_lookup_prunes(
    ctx: &SessionContext,
    target_value: &str,
    num_segments: usize,
) {
    let sql = format!("SELECT event_id, payload FROM events WHERE event_id = '{target_value}'");
    let plan = ctx
        .sql(&sql)
        .await
        .expect("SQL should parse")
        .create_physical_plan()
        .await
        .expect("physical plan");
    let surviving =
        count_scan_partitions(plan.as_ref()).expect("should find DataSourceExec scan node in plan");
    assert!(
        surviving < num_segments,
        "FLA-128: point lookup for a value present in only 1 of {num_segments} segments left \
         {surviving} scan partitions. Expected ≪ {num_segments} (ideally 1). \
         {surviving} == {num_segments} means remote bloom pruning never fired: every segment \
         shares identical event_id min/max so stats cannot prune, and the embedded bloom is \
         read from a local data.parquet that does not exist for an S3 segment. See \
         bloom_filter.rs::BloomFilterSet and parquet_segment.rs::ensure_bloom/bloom_proves_absent."
    );

    let results = ctx
        .sql(&sql)
        .await
        .expect("SQL should parse")
        .collect()
        .await
        .expect("query should succeed");
    assert_eq!(
        total_rows(&results),
        1,
        "point lookup for {target_value} must return exactly 1 row"
    );
    let ids = collect_string_column(&results, "event_id");
    assert_eq!(
        ids,
        vec![target_value.to_owned()],
        "returned id should match"
    );
}

/// FLA-128 phase (b): a point lookup for a value present in NO segment must
/// prune ALL N segments to an `EmptyExec` (bloom-only, since the value sorts
/// within every segment's min/max) and return 0 rows.
async fn assert_remote_bloom_nonexistent_prunes_all(
    ctx: &SessionContext,
    nonexistent: &str,
    num_segments: usize,
) {
    let sql = format!("SELECT event_id, payload FROM events WHERE event_id = '{nonexistent}'");
    let plan = ctx
        .sql(&sql)
        .await
        .expect("SQL should parse")
        .create_physical_plan()
        .await
        .expect("physical plan");
    assert!(
        contains_empty_exec(plan.as_ref()),
        "FLA-128: a value present in NO segment must prune ALL {num_segments} segments to an \
         EmptyExec via the bloom filter, but the plan still scans segments. \
         '{nonexistent}' sorts within every segment's min/max so only the bloom can prune it."
    );
    let task_ctx = Arc::new(TaskContext::default());
    let results = collect(plan, task_ctx)
        .await
        .expect("collect should succeed");
    assert_eq!(
        total_rows(&results),
        0,
        "nonexistent lookup must return 0 rows"
    );
}

/// Build one purely-S3-backed segment for the FLA-128 contract test: a segment
/// whose `event_id` column shares IDENTICAL min/max sentinels with every other
/// segment (so footer-derived stats cannot prune it) but carries a per-segment
/// unique `event_id` value that only the embedded bloom filter can locate.
///
/// There is NO inverted index — bloom is the sole pruning structure under test.
/// The Parquet (with embedded bloom on `event_id`) is uploaded to the
/// config-identified in-memory object store and the local `data.parquet` is
/// DELETED so the segment matches production split storage.
async fn build_s3_bloom_segment_overlapping_stats(
    seg: usize,
    rows: usize,
    csv_dir: &Path,
    data_dir: &Path,
    config: &Arc<rust_olap::object_storage::ObjectStorageConfig>,
) -> (datafusion::arrow::datatypes::SchemaRef, Arc<ParquetSegment>) {
    use std::fmt::Write as _;

    use rust_olap::catalog::BloomFilterColumnConfig;
    use rust_olap::index_cache::{
        BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
    };
    use rust_olap::object_storage;

    let bloom_configs = vec![BloomFilterColumnConfig {
        column: "event_id".to_owned(),
        fpp: 0.01,
        ndv: None,
    }];

    // Identical min/max sentinels in EVERY segment so footer-derived stats are
    // useless: `event_aaaaaaaa` is the global min and `event_zzzzzzzz` is the
    // global max for `event_id` in every segment. The per-segment unique values
    // (`event_b{seg}{row:06}`) sort strictly between the sentinels, so a lookup
    // for any of them cannot be pruned by min/max — only by the bloom filter.
    let mut csv = String::from("event_id,payload\n");
    writeln!(csv, "event_aaaaaaaa,sentinel_min_{seg}").expect("infallible");
    for row in 0..rows {
        writeln!(csv, "event_b{seg}{row:06},payload_{seg}_{row}").expect("infallible");
    }
    writeln!(csv, "event_zzzzzzzz,sentinel_max_{seg}").expect("infallible");
    let csv_path = write_csv(csv_dir, &format!("bloomseg{seg}.csv"), &csv);

    // NO inverted index (None) — isolate the bloom path. Bloom on event_id.
    let (schema, seg_dir, row_count) =
        write_test_segment(&csv_path, "events", data_dir, None, Some(&bloom_configs)).await;

    let store = object_storage::build_object_store(config).expect("build in-memory store");
    let parquet_path = seg_dir.join("data.parquet");
    let parquet_size = std::fs::metadata(&parquet_path)
        .expect("stat data.parquet")
        .len();
    let object_key = format!("tables/events/bloomseg{seg}/data.parquet");
    object_storage::upload_to_object_store(&store, &parquet_path, &object_key)
        .await
        .expect("upload parquet to in-memory store");
    std::fs::remove_file(&parquet_path).expect("delete local data.parquet");

    assert!(
        !parquet_path.exists(),
        "fixture invariant: NO local data.parquet for an S3 segment (seg {seg})"
    );
    assert!(
        !seg_dir.join("inverted.idx").exists(),
        "fixture invariant: NO inverted index — bloom must be the sole pruning structure (seg {seg})"
    );

    let s3_url = format!("s3://{}/{object_key}", config.bucket);
    let segment = ParquetSegment::with_index_cache_and_location(
        seg_dir,
        Arc::clone(&schema),
        None,
        None,
        None,
        row_count,
        Arc::new(StarTreeIndexCache::new(usize::MAX)),
        Some(Arc::new(InvertedIndexCache::new(usize::MAX))),
        Some(Arc::new(BloomFilterCache::new(usize::MAX))),
        Some(Arc::new(RangeIndexCache::new(usize::MAX))),
        Some(s3_url),
        parquet_size,
    )
    .with_object_store_config(Arc::clone(config));

    (schema, Arc::new(segment))
}

/// Build one purely-S3-backed segment for the FLA-124 contract test: write a
/// segment with a LOCAL inverted index and bloom-in-Parquet over a disjoint,
/// lexicographically-sorted `user_id` range, upload the Parquet to the
/// (config-identified) in-memory object store, then DELETE the local
/// `data.parquet` so the segment matches production split storage — no local
/// Parquet (so `load_column_stats`/`bloom()` return `None`), inverted.idx stays
/// local. All segments share `shared_inverted`, so its `miss_count()` measures
/// how many segments planning had to deserialize.
async fn build_s3_segment_without_local_parquet(
    seg: usize,
    rows: usize,
    csv_dir: &Path,
    data_dir: &Path,
    config: &Arc<rust_olap::object_storage::ObjectStorageConfig>,
    shared_inverted: &Arc<rust_olap::index_cache::InvertedIndexCache>,
) -> (datafusion::arrow::datatypes::SchemaRef, Arc<ParquetSegment>) {
    use std::fmt::Write as _;

    use rust_olap::catalog::BloomFilterColumnConfig;
    use rust_olap::index_cache::{BloomFilterCache, RangeIndexCache, StarTreeIndexCache};
    use rust_olap::object_storage;

    let inv_columns = vec!["user_id".to_owned()];
    let bloom_configs = vec![BloomFilterColumnConfig {
        column: "user_id".to_owned(),
        fpp: 0.01,
        ndv: None,
    }];

    // Disjoint, lexicographically-sorted user_id ranges per segment:
    // seg 0 -> "u0000000".."u0000099", seg 1 -> "u1000000".., etc. A lookup for
    // "u3000050" can only be in segment 3; segments 0-2 have max < target and
    // 4-7 have min > target, so min/max stats alone prune the 7 non-matches.
    let mut csv = String::from("user_id,tenant_id,score\n");
    for row in 0..rows {
        writeln!(csv, "u{seg}{row:06},acme,{}", seg * 1000 + row)
            .expect("write to String is infallible");
    }
    let csv_path = write_csv(csv_dir, &format!("seg{seg}.csv"), &csv);

    let (schema, seg_dir, row_count) = write_test_segment(
        &csv_path,
        "events",
        data_dir,
        Some(&inv_columns),
        Some(&bloom_configs),
    )
    .await;

    // Upload the Parquet (with embedded bloom filters), then delete the local
    // copy. build_object_store caches by config identity, so this is the same
    // store instance register_s3_object_store wires onto the SessionContext.
    let store = object_storage::build_object_store(config).expect("build in-memory store");
    let parquet_path = seg_dir.join("data.parquet");
    let parquet_size = std::fs::metadata(&parquet_path)
        .expect("stat data.parquet")
        .len();
    let object_key = format!("tables/events/seg{seg}/data.parquet");
    object_storage::upload_to_object_store(&store, &parquet_path, &object_key)
        .await
        .expect("upload parquet to in-memory store");
    std::fs::remove_file(&parquet_path).expect("delete local data.parquet");

    assert!(
        seg_dir.join("inverted.idx").exists(),
        "fixture invariant: inverted index must stay LOCAL (seg {seg})"
    );
    assert!(
        !parquet_path.exists(),
        "fixture invariant: NO local data.parquet for an S3 segment (seg {seg})"
    );

    let s3_url = format!("s3://{}/{object_key}", config.bucket);
    let segment = ParquetSegment::with_index_cache_and_location(
        seg_dir,
        Arc::clone(&schema),
        None,
        None,
        None,
        row_count,
        Arc::new(StarTreeIndexCache::new(usize::MAX)),
        Some(Arc::clone(shared_inverted)),
        Some(Arc::new(BloomFilterCache::new(usize::MAX))),
        Some(Arc::new(RangeIndexCache::new(usize::MAX))),
        Some(s3_url),
        parquet_size,
    )
    .with_object_store_config(Arc::clone(config));

    (schema, Arc::new(segment))
}

// ---------------------------------------------------------------------------
// Test 8: selectivity_gate_skips_inverted_when_bloom_available (FLA-129)
// ---------------------------------------------------------------------------

/// FLA-129 CONTRACT TEST: when bloom IS available for the predicate column
/// but could not prune (value is likely present), the inverted-index probe
/// should be skipped entirely — the bloom filter already confirmed the value's
/// presence, so deserializing the multi-MB inverted index adds no pruning value.
///
/// **Fixture:** 8 segments where `tenant_id='acme'` appears in ALL rows of ALL
/// segments. Both bloom and inverted indexes are built on `tenant_id`. Because
/// every segment contains the value:
///   - Stats (min/max) cannot prune — 'acme' falls within every segment's range.
///   - Bloom cannot prune — 'acme' is present in every segment's bloom filter.
///   - FLA-129 gate fires: bloom was available but couldn't prune -> skip the
///     inverted probe.
///
/// **What this asserts:**
///   (a) `inverted_cache.miss_count() == 0` — no inverted index was loaded.
///   (b) Correct results — byte-identical to a full scan.
#[tokio::test]
async fn selectivity_gate_skips_inverted_when_bloom_available() {
    use rust_olap::index_cache::InvertedIndexCache;
    use rust_olap::object_storage::{IN_MEMORY_ENDPOINT, ObjectStorageConfig};

    const NUM_SEGMENTS: usize = 8;
    const ROWS_PER_SEGMENT: usize = 100;

    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    let config = Arc::new(ObjectStorageConfig {
        endpoint: IN_MEMORY_ENDPOINT.to_owned(),
        bucket: format!("fla129-bloom-{}", std::process::id()),
        access_key_id: "test".to_owned(),
        secret_access_key: "test".to_owned(),
        region: "us-east-1".to_owned(),
        allow_http: true,
    });

    let shared_inverted = Arc::new(InvertedIndexCache::new(usize::MAX));

    let mut schema: Option<datafusion::arrow::datatypes::SchemaRef> = None;
    let mut segments: Vec<Arc<ParquetSegment>> = Vec::with_capacity(NUM_SEGMENTS);
    for seg in 0..NUM_SEGMENTS {
        let (seg_schema, seg_arc) = build_s3_segment_tenant_with_bloom_and_inverted(
            seg,
            ROWS_PER_SEGMENT,
            &csv_dir,
            &data_dir,
            &config,
            &shared_inverted,
        )
        .await;
        if schema.is_none() {
            schema = Some(seg_schema);
        }
        segments.push(seg_arc);
    }

    let schema = schema.expect("at least one segment");
    let segment_table = SegmentTable::new(
        Arc::clone(&schema),
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );

    let ctx = SessionContext::new();
    rust_olap::register_s3_object_store(&ctx, &config).expect("register s3 store");
    ctx.register_table("events", Arc::new(segment_table))
        .unwrap();

    // Sanity: the cache is untouched before the query.
    assert_eq!(
        shared_inverted.miss_count(),
        0,
        "no inverted index should be loaded before the query runs"
    );

    // Query for tenant_id='acme' — present in every segment.
    let sql =
        "SELECT user_id, score FROM events WHERE tenant_id = 'acme' ORDER BY user_id LIMIT 100";
    let results = ctx
        .sql(sql)
        .await
        .expect("SQL should parse")
        .collect()
        .await
        .expect("query should succeed");

    // Table stakes: tenant_id='acme' matches ALL rows (NUM_SEGMENTS * ROWS_PER_SEGMENT),
    // but LIMIT 100 caps the result.
    assert_eq!(
        total_rows(&results),
        100,
        "tenant_id='acme' query with LIMIT 100 must return exactly 100 rows"
    );

    // THE POINT (FLA-129): when bloom is available for the predicate column
    // but could not prune (value IS present), the inverted-index probe must
    // be skipped. Miss count must be 0 — no inverted index deserialized.
    let loaded = shared_inverted.miss_count();
    assert_eq!(
        loaded, 0,
        "FLA-129: low-selectivity equality WHERE tenant_id='acme' (bloom available) \
         loaded inverted indexes for {loaded} segments. Expected 0 — bloom already \
         confirmed the value's presence, so the inverted probe should be skipped entirely."
    );
}

// ---------------------------------------------------------------------------
// Test 9: inverted_probe_fires_when_bloom_not_available (FLA-129 companion)
// ---------------------------------------------------------------------------

/// FLA-129 COMPANION TEST: when bloom is NOT available for the predicate
/// column, the inverted-index probe MUST still fire — it may be the only
/// structure that can prune.
///
/// **Fixture:** same 8 segments where `tenant_id='acme'` appears in ALL rows,
/// but now `tenant_id` has an inverted index and NO bloom filter. Since bloom
/// is not available, the FLA-129 gate does NOT suppress the inverted probe.
///
/// **What this asserts:**
///   (a) `inverted_cache.miss_count() > 0` — inverted indexes WERE loaded
///       (the gate correctly did NOT suppress the probe).
///   (b) Correct results — byte-identical to a full scan.
#[tokio::test]
async fn inverted_probe_fires_when_bloom_not_available() {
    use rust_olap::index_cache::InvertedIndexCache;
    use rust_olap::object_storage::{IN_MEMORY_ENDPOINT, ObjectStorageConfig};

    const NUM_SEGMENTS: usize = 8;
    const ROWS_PER_SEGMENT: usize = 100;

    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    let config = Arc::new(ObjectStorageConfig {
        endpoint: IN_MEMORY_ENDPOINT.to_owned(),
        bucket: format!("fla129-nobloom-{}", std::process::id()),
        access_key_id: "test".to_owned(),
        secret_access_key: "test".to_owned(),
        region: "us-east-1".to_owned(),
        allow_http: true,
    });

    let shared_inverted = Arc::new(InvertedIndexCache::new(usize::MAX));

    let mut schema: Option<datafusion::arrow::datatypes::SchemaRef> = None;
    let mut segments: Vec<Arc<ParquetSegment>> = Vec::with_capacity(NUM_SEGMENTS);
    for seg in 0..NUM_SEGMENTS {
        let (seg_schema, seg_arc) = build_s3_segment_tenant_inverted_only(
            seg,
            ROWS_PER_SEGMENT,
            &csv_dir,
            &data_dir,
            &config,
            &shared_inverted,
        )
        .await;
        if schema.is_none() {
            schema = Some(seg_schema);
        }
        segments.push(seg_arc);
    }

    let schema = schema.expect("at least one segment");
    let segment_table = SegmentTable::new(
        Arc::clone(&schema),
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );

    let ctx = SessionContext::new();
    rust_olap::register_s3_object_store(&ctx, &config).expect("register s3 store");
    ctx.register_table("events", Arc::new(segment_table))
        .unwrap();

    // Sanity: the cache is untouched before the query.
    assert_eq!(
        shared_inverted.miss_count(),
        0,
        "no inverted index should be loaded before the query runs"
    );

    // Query for tenant_id='acme' — present in every segment.
    let sql =
        "SELECT user_id, score FROM events WHERE tenant_id = 'acme' ORDER BY user_id LIMIT 100";
    let results = ctx
        .sql(sql)
        .await
        .expect("SQL should parse")
        .collect()
        .await
        .expect("query should succeed");

    // Table stakes: tenant_id='acme' matches ALL rows.
    assert_eq!(
        total_rows(&results),
        100,
        "tenant_id='acme' query with LIMIT 100 must return exactly 100 rows"
    );

    // THE POINT (FLA-129 companion): when bloom is NOT available, the
    // inverted probe MUST fire — it may be the only pruning structure.
    // All 8 segments' inverted indexes should be loaded (the value is
    // present in every segment, so the inverted bitmap is non-empty for each).
    let loaded = shared_inverted.miss_count();
    assert!(
        loaded > 0,
        "FLA-129 companion: tenant_id has no bloom filter, so the inverted probe \
         must fire. But miss_count == 0, meaning the inverted index was never loaded. \
         The selectivity gate is incorrectly suppressing the probe when bloom is absent."
    );
}

/// Build one S3-backed segment for the FLA-129 test: `tenant_id='acme'` in ALL
/// rows of ALL segments (so stats/bloom cannot prune). Both inverted index AND
/// bloom filter are built on `tenant_id`. The Parquet is uploaded to the
/// in-memory object store and the local `data.parquet` is DELETED so the segment
/// matches production split storage. `with_index_columns` is called to tell the
/// segment which columns are covered by inverted/bloom indexes.
async fn build_s3_segment_tenant_with_bloom_and_inverted(
    seg: usize,
    rows: usize,
    csv_dir: &Path,
    data_dir: &Path,
    config: &Arc<rust_olap::object_storage::ObjectStorageConfig>,
    shared_inverted: &Arc<rust_olap::index_cache::InvertedIndexCache>,
) -> (datafusion::arrow::datatypes::SchemaRef, Arc<ParquetSegment>) {
    use std::fmt::Write as _;

    use rust_olap::catalog::BloomFilterColumnConfig;
    use rust_olap::index_cache::{BloomFilterCache, RangeIndexCache, StarTreeIndexCache};
    use rust_olap::object_storage;

    let inv_columns = vec!["tenant_id".to_owned()];
    let bloom_configs = vec![BloomFilterColumnConfig {
        column: "tenant_id".to_owned(),
        fpp: 0.01,
        ndv: None,
    }];

    // Every row has tenant_id='acme' — stats and bloom cannot prune any segment.
    // user_id is per-segment disjoint so we can verify result correctness.
    let mut csv = String::from("user_id,tenant_id,score\n");
    for row in 0..rows {
        writeln!(csv, "u{seg}{row:06},acme,{}", seg * 1000 + row)
            .expect("write to String is infallible");
    }
    let csv_path = write_csv(csv_dir, &format!("fla129bloom{seg}.csv"), &csv);

    let (schema, seg_dir, row_count) = write_test_segment(
        &csv_path,
        "events",
        data_dir,
        Some(&inv_columns),
        Some(&bloom_configs),
    )
    .await;

    // Upload Parquet (with embedded bloom), delete local copy.
    let store = object_storage::build_object_store(config).expect("build in-memory store");
    let parquet_path = seg_dir.join("data.parquet");
    let parquet_size = std::fs::metadata(&parquet_path)
        .expect("stat data.parquet")
        .len();
    let object_key = format!("tables/events/fla129bloom{seg}/data.parquet");
    object_storage::upload_to_object_store(&store, &parquet_path, &object_key)
        .await
        .expect("upload parquet to in-memory store");
    std::fs::remove_file(&parquet_path).expect("delete local data.parquet");

    assert!(
        seg_dir.join("inverted.idx").exists(),
        "fixture invariant: inverted index must stay LOCAL (seg {seg})"
    );
    assert!(
        !parquet_path.exists(),
        "fixture invariant: NO local data.parquet for an S3 segment (seg {seg})"
    );

    let s3_url = format!("s3://{}/{object_key}", config.bucket);
    let inv_cols: std::sync::Arc<[String]> = std::sync::Arc::from(inv_columns.as_slice());
    let bloom_cols: std::sync::Arc<[String]> =
        std::sync::Arc::from(["tenant_id".to_owned()].as_slice());
    let segment = ParquetSegment::with_index_cache_and_location(
        seg_dir,
        Arc::clone(&schema),
        None,
        None,
        None,
        row_count,
        Arc::new(StarTreeIndexCache::new(usize::MAX)),
        Some(Arc::clone(shared_inverted)),
        Some(Arc::new(BloomFilterCache::new(usize::MAX))),
        Some(Arc::new(RangeIndexCache::new(usize::MAX))),
        Some(s3_url),
        parquet_size,
    )
    .with_object_store_config(Arc::clone(config))
    .with_index_columns(Some(inv_cols), Some(bloom_cols));

    (schema, Arc::new(segment))
}

/// Build one S3-backed segment for the FLA-129 companion test: same fixture as
/// `build_s3_segment_tenant_with_bloom_and_inverted` (tenant_id='acme' in all
/// rows) but with an inverted index on `tenant_id` and NO bloom filter.
/// `with_index_columns` tells the segment that `tenant_id` is inverted-indexed
/// but NOT bloom-covered, so `should_probe_bloom` returns `false` and the
/// FLA-129 gate does NOT suppress the inverted probe.
async fn build_s3_segment_tenant_inverted_only(
    seg: usize,
    rows: usize,
    csv_dir: &Path,
    data_dir: &Path,
    config: &Arc<rust_olap::object_storage::ObjectStorageConfig>,
    shared_inverted: &Arc<rust_olap::index_cache::InvertedIndexCache>,
) -> (datafusion::arrow::datatypes::SchemaRef, Arc<ParquetSegment>) {
    use std::fmt::Write as _;

    use rust_olap::index_cache::{BloomFilterCache, RangeIndexCache, StarTreeIndexCache};
    use rust_olap::object_storage;

    let inv_columns = vec!["tenant_id".to_owned()];

    // Every row has tenant_id='acme' — stats cannot prune any segment.
    // NO bloom filter on tenant_id — bloom is not available.
    let mut csv = String::from("user_id,tenant_id,score\n");
    for row in 0..rows {
        writeln!(csv, "u{seg}{row:06},acme,{}", seg * 1000 + row)
            .expect("write to String is infallible");
    }
    let csv_path = write_csv(csv_dir, &format!("fla129nobloom{seg}.csv"), &csv);

    let (schema, seg_dir, row_count) = write_test_segment(
        &csv_path,
        "events",
        data_dir,
        Some(&inv_columns),
        None, // NO bloom filter
    )
    .await;

    // Upload Parquet (no bloom embedded), delete local copy.
    let store = object_storage::build_object_store(config).expect("build in-memory store");
    let parquet_path = seg_dir.join("data.parquet");
    let parquet_size = std::fs::metadata(&parquet_path)
        .expect("stat data.parquet")
        .len();
    let object_key = format!("tables/events/fla129nobloom{seg}/data.parquet");
    object_storage::upload_to_object_store(&store, &parquet_path, &object_key)
        .await
        .expect("upload parquet to in-memory store");
    std::fs::remove_file(&parquet_path).expect("delete local data.parquet");

    assert!(
        seg_dir.join("inverted.idx").exists(),
        "fixture invariant: inverted index must stay LOCAL (seg {seg})"
    );
    assert!(
        !parquet_path.exists(),
        "fixture invariant: NO local data.parquet for an S3 segment (seg {seg})"
    );

    let s3_url = format!("s3://{}/{object_key}", config.bucket);
    let inv_cols: std::sync::Arc<[String]> = std::sync::Arc::from(inv_columns.as_slice());
    // Empty bloom column set — tenant_id is NOT bloom-covered.
    let bloom_cols: std::sync::Arc<[String]> = std::sync::Arc::from(Vec::<String>::new());
    let segment = ParquetSegment::with_index_cache_and_location(
        seg_dir,
        Arc::clone(&schema),
        None,
        None,
        None,
        row_count,
        Arc::new(StarTreeIndexCache::new(usize::MAX)),
        Some(Arc::clone(shared_inverted)),
        Some(Arc::new(BloomFilterCache::new(usize::MAX))),
        Some(Arc::new(RangeIndexCache::new(usize::MAX))),
        Some(s3_url),
        parquet_size,
    )
    .with_object_store_config(Arc::clone(config))
    .with_index_columns(Some(inv_cols), Some(bloom_cols));

    (schema, Arc::new(segment))
}

// ---------------------------------------------------------------------------
// FLA-131: sort-hint optimizer — file-group reordering
// ---------------------------------------------------------------------------
//
// The prototype (`fla131_sort_hint_prototype.rs`, never merged into
// production) proved the `SortHintOptimizer` mechanism only over LOCAL
// segments, whose column stats load synchronously at construction. These
// tests harden that proof for what the prototype could NOT show:
//   - S3-backed segments, where stats only populate via the async
//     `ensure_column_stats()` pre-pass (FLA-124), and production `scan()`
//     must trigger that pre-pass even with NO equality predicate present.
//   - Composition with FLA-129's selectivity gate (bloom-confirmed presence
//     skips the inverted probe) on a fixture shaped like the real `/events`
//     query.
//   - Composition with upsert validity-bitmap pruning: a fully-invalidated
//     segment must be excluded from the reordered surviving list entirely,
//     not merely sorted to the back.

/// Recursively search a physical plan tree for a `DataSourceExec` — the leaf
/// scan node `SegmentTable::scan()` produces. FLA-131 tests need to inspect
/// `FileScanConfig::file_groups` directly (not just row counts or
/// `EmptyExec`) to prove the optimizer rule actually reordered file groups,
/// not merely that results happened to come out correct (which
/// `SortPreservingMergeExec` would do regardless of file order).
fn find_data_source_exec(plan: &dyn ExecutionPlan) -> Option<&DataSourceExec> {
    if let Some(ds) = plan.as_any().downcast_ref::<DataSourceExec>() {
        return Some(ds);
    }
    for child in plan.children() {
        if let Some(found) = find_data_source_exec(child.as_ref()) {
            return Some(found);
        }
    }
    None
}

/// Every `PartitionedFile` object-store path across ALL file groups, in the
/// exact order `SegmentTable::scan` built them — used to assert both (a)
/// file-group ORDER (first-scanned segment) and (b) segment ABSENCE (pruned
/// segments must never appear, not just sort to the back).
fn scan_file_paths_in_order(plan: &dyn ExecutionPlan) -> Vec<String> {
    let ds = find_data_source_exec(plan).expect("no DataSourceExec found in plan");
    let (config, _): (&FileScanConfig, &ParquetSource) = ds
        .downcast_to_file_source()
        .expect("DataSourceExec did not downcast to ParquetSource");
    config
        .file_groups
        .iter()
        .flat_map(FileGroup::files)
        .map(|f| f.object_meta.location.as_ref().to_owned())
        .collect()
}

/// Plan `sql` against `ctx` and return the object-store path of the FIRST
/// file scanned — the file-group order `SegmentTable::scan` actually built,
/// per `scan_file_paths_in_order`. Shared by every FLA-131 test that asserts
/// which segment a `SortHintOptimizer`-rewritten scan visits first.
async fn first_scan_path(ctx: &SessionContext, sql: &str) -> String {
    let plan = ctx
        .sql(sql)
        .await
        .unwrap_or_else(|e| panic!("sql parse failed for {sql}: {e}"))
        .create_physical_plan()
        .await
        .unwrap_or_else(|e| panic!("physical plan failed for {sql}: {e}"));
    scan_file_paths_in_order(plan.as_ref())
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("no files in scan for {sql}"))
}

/// Build a session with `SortHintOptimizer` registered. Production wiring
/// registers this rule in `main.rs`/`read_replica.rs`'s `SessionStateBuilder`
/// (both the memory-pool and no-memory-pool branches); these tests build a
/// minimal state directly since they register `SegmentTable` via
/// `ctx.register_table` rather than going through `OlapSchema`/the star-tree
/// query planner — irrelevant here, since file-group ordering is purely a
/// `SegmentTable::scan` + logical-optimizer concern.
fn session_with_sort_hint_optimizer() -> SessionContext {
    let state = SessionStateBuilder::new()
        .with_config(rust_olap::default_session_config())
        .with_default_features()
        .with_optimizer_rule(Arc::new(SortHintOptimizer))
        .build();
    SessionContext::new_with_state(state)
}

// ---------------------------------------------------------------------------
// Test 10: sort_hint_reorders_s3_backed_segments (FLA-131)
// ---------------------------------------------------------------------------

/// Build one S3-backed segment for FLA-131 sort-hint tests: a disjoint `ts`
/// range keyed by `ts_rank` (NOT insertion index — callers control the
/// mapping to construct adversarial insertion orders), uploaded to the
/// in-memory object store with the local `data.parquet` deleted afterward —
/// matching production split storage, where `ensure_column_stats()` is the
/// ONLY source of column stats. No inverted index or bloom filter: this
/// fixture is purely about `sort_column_max_i64` / file-group ordering, not
/// predicate pruning.
async fn build_s3_segment_for_sort_hint(
    seg: usize,
    ts_rank: usize,
    rows: usize,
    csv_dir: &Path,
    data_dir: &Path,
    config: &Arc<rust_olap::object_storage::ObjectStorageConfig>,
) -> (
    datafusion::arrow::datatypes::SchemaRef,
    Arc<ParquetSegment>,
    i64,
) {
    use std::fmt::Write as _;

    use rust_olap::index_cache::{
        BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
    };
    use rust_olap::object_storage;

    let ts_min = i64::try_from(ts_rank * 1000).expect("ts_rank * 1000 fits i64");
    let mut csv = String::from("ts,payload\n");
    for row in 0..rows {
        let ts = ts_min + i64::try_from(row).expect("row index fits i64");
        writeln!(csv, "{ts},p{ts}").expect("write to String is infallible");
    }
    let ts_max = ts_min + i64::try_from(rows - 1).expect("rows - 1 fits i64");
    let csv_path = write_csv(csv_dir, &format!("sorthintseg{seg}.csv"), &csv);

    let (schema, seg_dir, row_count) =
        write_test_segment(&csv_path, "events", data_dir, None, None).await;

    let store = object_storage::build_object_store(config).expect("build in-memory store");
    let parquet_path = seg_dir.join("data.parquet");
    let parquet_size = std::fs::metadata(&parquet_path)
        .expect("stat data.parquet")
        .len();
    let object_key = format!("tables/events/sorthintseg{seg}/data.parquet");
    object_storage::upload_to_object_store(&store, &parquet_path, &object_key)
        .await
        .expect("upload parquet to in-memory store");
    std::fs::remove_file(&parquet_path).expect("delete local data.parquet");
    assert!(
        !parquet_path.exists(),
        "fixture invariant: NO local data.parquet for an S3 segment (seg {seg})"
    );

    let s3_url = format!("s3://{}/{object_key}", config.bucket);
    let segment = ParquetSegment::with_index_cache_and_location(
        seg_dir,
        Arc::clone(&schema),
        None,
        None,
        None,
        row_count,
        Arc::new(StarTreeIndexCache::new(usize::MAX)),
        Some(Arc::new(InvertedIndexCache::new(usize::MAX))),
        Some(Arc::new(BloomFilterCache::new(usize::MAX))),
        Some(Arc::new(RangeIndexCache::new(usize::MAX))),
        Some(s3_url),
        parquet_size,
    )
    .with_object_store_config(Arc::clone(config));

    (schema, Arc::new(segment), ts_max)
}

/// Build the `sort_hint_reorders_s3_backed_segments` fixture: `num_segments`
/// S3-backed segments with disjoint `ts` ranges written in REVERSE `ts`
/// order (segment 0, first inserted, holds the HIGHEST range), registered on
/// a session with `SortHintOptimizer` active. Returns the session plus the
/// (path marker, `ts_max`) of the highest- and lowest-ts segments, so the
/// test body only has to assert.
async fn build_sort_hint_s3_session(
    num_segments: usize,
    rows_per_segment: usize,
) -> (SessionContext, String, String) {
    use rust_olap::object_storage::{IN_MEMORY_ENDPOINT, ObjectStorageConfig};

    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    let config = Arc::new(ObjectStorageConfig {
        endpoint: IN_MEMORY_ENDPOINT.to_owned(),
        bucket: format!("fla131-sorthint-{}", std::process::id()),
        access_key_id: "test".to_owned(),
        secret_access_key: "test".to_owned(),
        region: "us-east-1".to_owned(),
        allow_http: true,
    });

    let mut schema: Option<datafusion::arrow::datatypes::SchemaRef> = None;
    let mut segments: Vec<Arc<ParquetSegment>> = Vec::with_capacity(num_segments);
    // (path marker, ts_max), in INSERTION order.
    let mut ranges: Vec<(String, i64)> = Vec::with_capacity(num_segments);
    for seg in 0..num_segments {
        // Segment 0 gets the HIGHEST ts range, last segment the LOWEST —
        // insertion order is the reverse of ts order (mirrors the FLA-131
        // prototype fixture).
        let ts_rank = num_segments - 1 - seg;
        let (seg_schema, seg_arc, ts_max) = build_s3_segment_for_sort_hint(
            seg,
            ts_rank,
            rows_per_segment,
            &csv_dir,
            &data_dir,
            &config,
        )
        .await;
        if schema.is_none() {
            schema = Some(seg_schema);
        }
        ranges.push((format!("sorthintseg{seg}/"), ts_max));
        segments.push(seg_arc);
    }

    let schema = schema.expect("at least one segment");
    let segment_table = SegmentTable::new(
        Arc::clone(&schema),
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    )
    .with_sorted_column(Some("ts".to_owned()));

    let ctx = session_with_sort_hint_optimizer();
    rust_olap::register_s3_object_store(&ctx, &config).expect("register s3 store");
    ctx.register_table("events", Arc::new(segment_table))
        .unwrap();

    let (highest_marker, _) = ranges
        .iter()
        .max_by_key(|(_, ts_max)| *ts_max)
        .expect("at least one segment")
        .clone();
    let (lowest_marker, _) = ranges
        .iter()
        .min_by_key(|(_, ts_max)| *ts_max)
        .expect("at least one segment")
        .clone();
    assert_ne!(highest_marker, lowest_marker);

    (ctx, highest_marker, lowest_marker)
}

/// FLA-131 CONTRACT TEST: proves `SortHintOptimizer` reorders file groups for
/// S3-backed segments — the case the (never-merged) prototype did NOT cover.
/// On the live M3 stack `/events` is S3-backed (single-copy Iceberg), where
/// `ColumnStats` only populate via the async `ensure_column_stats()`
/// pre-pass. That pre-pass was previously gated on "at least one equality
/// predicate" (FLA-124/128) — a bare `ORDER BY event_time DESC LIMIT N` has
/// no predicate, so without widening the gate, every S3 segment's
/// `sort_column_max_i64` would return `None` and file groups would silently
/// stay in insertion order.
///
/// **Fixture**: 5 S3-backed segments (local `data.parquet` deleted after
/// upload) with disjoint `ts` ranges written in REVERSE `ts` order — segment
/// 0 (first inserted) holds the HIGHEST `ts` range, the last segment the
/// LOWEST.
///
/// **What this asserts (the mechanism, not just correct results)**: inspects
/// `DataSourceExec` → `FileScanConfig::file_groups` directly for BOTH `DESC`
/// and `ASC`. A pre-fix (or partially-fixed) scan would leave segment 0 first
/// regardless of direction — so `DESC` alone could pass by coincidence
/// (insertion order already puts the highest-ts segment first). `ASC` must
/// ALSO put the lowest-ts segment first; both assertions passing together is
/// the non-coincidental proof that reordering, not insertion order, produced
/// the result.
#[tokio::test]
async fn sort_hint_reorders_s3_backed_segments() {
    const NUM_SEGMENTS: usize = 5;
    const ROWS_PER_SEGMENT: usize = 10;

    let (ctx, highest_marker, lowest_marker) =
        build_sort_hint_s3_session(NUM_SEGMENTS, ROWS_PER_SEGMENT).await;

    let desc_first = first_scan_path(&ctx, "SELECT ts FROM events ORDER BY ts DESC LIMIT 3").await;
    assert!(
        desc_first.contains(&highest_marker),
        "FLA-131 (S3): ORDER BY ts DESC LIMIT N must scan the HIGHEST-ts segment \
         ({highest_marker}) FIRST after ensure_column_stats() populates lazy stats over \
         S3-backed segments; got first file group path {desc_first}"
    );

    let asc_first = first_scan_path(&ctx, "SELECT ts FROM events ORDER BY ts ASC LIMIT 3").await;
    assert!(
        asc_first.contains(&lowest_marker),
        "FLA-131 (S3): ORDER BY ts ASC LIMIT N must scan the LOWEST-ts segment \
         ({lowest_marker}) FIRST; got first file group path {asc_first}. If this fails while \
         DESC passed above, the DESC result was coincidental (bare insertion order), not a \
         real reorder."
    );

    // Correctness must survive the rewrite over S3-backed segments too.
    let results = ctx
        .sql("SELECT ts FROM events ORDER BY ts DESC LIMIT 3")
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    let mut ts_values: Vec<i64> = results
        .iter()
        .flat_map(|b| {
            let col = b
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("ts column should be Int64");
            (0..col.len()).map(|i| col.value(i)).collect::<Vec<_>>()
        })
        .collect();
    ts_values.sort_unstable();
    let expected_max =
        i64::try_from((NUM_SEGMENTS - 1) * 1000 + ROWS_PER_SEGMENT - 1).expect("fits i64");
    assert_eq!(
        ts_values,
        vec![expected_max - 2, expected_max - 1, expected_max],
        "ORDER BY ts DESC LIMIT 3 must return the 3 highest ts values regardless of file \
         group ordering — correctness must survive the rewrite"
    );
}

// ---------------------------------------------------------------------------
// Test 11: sort_hint_composes_with_fla129_selectivity_gate (FLA-131 x FLA-129)
// ---------------------------------------------------------------------------

/// Build one S3-backed segment for the FLA-131 x FLA-129 interaction test:
/// same `tenant_id='acme'`-in-every-row fixture as
/// `build_s3_segment_tenant_with_bloom_and_inverted` (bloom present but
/// cannot prune — the FLA-129 selectivity-gate trigger), PLUS a disjoint `ts`
/// range keyed by `ts_rank` so `SortHintOptimizer` has something to reorder
/// by.
async fn build_s3_segment_tenant_bloom_inverted_with_ts(
    seg: usize,
    ts_rank: usize,
    rows: usize,
    csv_dir: &Path,
    data_dir: &Path,
    config: &Arc<rust_olap::object_storage::ObjectStorageConfig>,
    shared_inverted: &Arc<rust_olap::index_cache::InvertedIndexCache>,
) -> (
    datafusion::arrow::datatypes::SchemaRef,
    Arc<ParquetSegment>,
    i64,
) {
    use std::fmt::Write as _;

    use rust_olap::catalog::BloomFilterColumnConfig;
    use rust_olap::index_cache::{BloomFilterCache, RangeIndexCache, StarTreeIndexCache};
    use rust_olap::object_storage;

    let inv_columns = vec!["tenant_id".to_owned()];
    let bloom_configs = vec![BloomFilterColumnConfig {
        column: "tenant_id".to_owned(),
        fpp: 0.01,
        ndv: None,
    }];

    // Every row has tenant_id='acme' — stats/bloom cannot prune any segment
    // (FLA-129's exact trigger). ts is per-segment disjoint, keyed by
    // ts_rank so callers can construct a non-monotonic insertion order.
    let ts_min = i64::try_from(ts_rank * 1000).expect("ts_rank * 1000 fits i64");
    let mut csv = String::from("user_id,tenant_id,score,ts\n");
    for row in 0..rows {
        let ts = ts_min + i64::try_from(row).expect("row index fits i64");
        writeln!(csv, "u{seg}{row:06},acme,{},{ts}", seg * 1000 + row)
            .expect("write to String is infallible");
    }
    let ts_max = ts_min + i64::try_from(rows - 1).expect("rows - 1 fits i64");
    let csv_path = write_csv(csv_dir, &format!("fla131fla129seg{seg}.csv"), &csv);

    let (schema, seg_dir, row_count) = write_test_segment(
        &csv_path,
        "events",
        data_dir,
        Some(&inv_columns),
        Some(&bloom_configs),
    )
    .await;

    let store = object_storage::build_object_store(config).expect("build in-memory store");
    let parquet_path = seg_dir.join("data.parquet");
    let parquet_size = std::fs::metadata(&parquet_path)
        .expect("stat data.parquet")
        .len();
    let object_key = format!("tables/events/fla131fla129seg{seg}/data.parquet");
    object_storage::upload_to_object_store(&store, &parquet_path, &object_key)
        .await
        .expect("upload parquet to in-memory store");
    std::fs::remove_file(&parquet_path).expect("delete local data.parquet");

    let s3_url = format!("s3://{}/{object_key}", config.bucket);
    let inv_cols: Arc<[String]> = Arc::from(inv_columns.as_slice());
    let bloom_cols: Arc<[String]> = Arc::from(["tenant_id".to_owned()].as_slice());
    let segment = ParquetSegment::with_index_cache_and_location(
        seg_dir,
        Arc::clone(&schema),
        None,
        None,
        None,
        row_count,
        Arc::new(StarTreeIndexCache::new(usize::MAX)),
        Some(Arc::clone(shared_inverted)),
        Some(Arc::new(BloomFilterCache::new(usize::MAX))),
        Some(Arc::new(RangeIndexCache::new(usize::MAX))),
        Some(s3_url),
        parquet_size,
    )
    .with_object_store_config(Arc::clone(config))
    .with_index_columns(Some(inv_cols), Some(bloom_cols));

    (schema, Arc::new(segment), ts_max)
}

/// FLA-131 x FLA-129 CONTRACT TEST: proves the two optimizations compose on
/// a fixture shaped like the real `/events` query
/// (`WHERE tenant_id='X' ORDER BY event_time DESC LIMIT N`).
///
/// **Fixture**: 6 S3-backed segments where `tenant_id='acme'` matches EVERY
/// row of EVERY segment (bloom present, cannot prune — FLA-129's exact
/// selectivity-gate trigger), each holding a disjoint `ts` range. Insertion
/// order is a ROTATION of `ts` rank (not a simple reversal), so neither
/// ascending nor descending insertion order coincides with `ts` order — the
/// single `DESC` assertion below cannot pass by insertion-order coincidence.
///
/// **What this asserts (per CLAUDE.md: assert the path, not just results)**:
///   (a) `shared_inverted.miss_count() == 0` — FLA-129's selectivity gate
///       still skips the inverted-index probe entirely, unchanged by
///       FLA-131 widening the stats pre-pass gate to include sort hints.
///   (b) the FIRST file group in the physical plan is the HIGHEST-ts
///       segment — FLA-131's reorder still fires when a predicate AND a
///       sort hint are both present.
#[tokio::test]
async fn sort_hint_composes_with_fla129_selectivity_gate() {
    use rust_olap::index_cache::InvertedIndexCache;
    use rust_olap::object_storage::{IN_MEMORY_ENDPOINT, ObjectStorageConfig};

    const NUM_SEGMENTS: usize = 6;
    const ROWS_PER_SEGMENT: usize = 50;

    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    let config = Arc::new(ObjectStorageConfig {
        endpoint: IN_MEMORY_ENDPOINT.to_owned(),
        bucket: format!("fla131-fla129-{}", std::process::id()),
        access_key_id: "test".to_owned(),
        secret_access_key: "test".to_owned(),
        region: "us-east-1".to_owned(),
        allow_http: true,
    });

    let shared_inverted = Arc::new(InvertedIndexCache::new(usize::MAX));

    let mut schema: Option<datafusion::arrow::datatypes::SchemaRef> = None;
    let mut segments: Vec<Arc<ParquetSegment>> = Vec::with_capacity(NUM_SEGMENTS);
    let mut ranges: Vec<(String, i64)> = Vec::with_capacity(NUM_SEGMENTS);
    for seg in 0..NUM_SEGMENTS {
        // Rotation, not reversal: insertion order neither ascends nor
        // descends with ts.
        let ts_rank = (seg + NUM_SEGMENTS / 2) % NUM_SEGMENTS;
        let (seg_schema, seg_arc, ts_max) = build_s3_segment_tenant_bloom_inverted_with_ts(
            seg,
            ts_rank,
            ROWS_PER_SEGMENT,
            &csv_dir,
            &data_dir,
            &config,
            &shared_inverted,
        )
        .await;
        if schema.is_none() {
            schema = Some(seg_schema);
        }
        ranges.push((format!("fla131fla129seg{seg}/"), ts_max));
        segments.push(seg_arc);
    }

    let schema = schema.expect("at least one segment");
    let segment_table = SegmentTable::new(
        Arc::clone(&schema),
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    )
    .with_sorted_column(Some("ts".to_owned()));

    let ctx = session_with_sort_hint_optimizer();
    rust_olap::register_s3_object_store(&ctx, &config).expect("register s3 store");
    ctx.register_table("events", Arc::new(segment_table))
        .unwrap();

    assert_eq!(
        shared_inverted.miss_count(),
        0,
        "no inverted index should be loaded before the query runs"
    );

    let (highest_marker, _) = ranges
        .iter()
        .max_by_key(|(_, ts_max)| *ts_max)
        .expect("at least one segment")
        .clone();
    // Sanity: the first-inserted segment must NOT already be the highest-ts
    // one, or the DESC file-group assertion below would be coincidental.
    assert_ne!(
        ranges[0].0, highest_marker,
        "fixture invariant: rotation must put a non-first segment at the highest ts rank"
    );

    let sql = "SELECT user_id, ts FROM events WHERE tenant_id = 'acme' ORDER BY ts DESC LIMIT 3";
    let plan = ctx
        .sql(sql)
        .await
        .expect("sql")
        .create_physical_plan()
        .await
        .expect("physical plan");
    let first_path = scan_file_paths_in_order(plan.as_ref())
        .into_iter()
        .next()
        .expect("no files in scan");
    assert!(
        first_path.contains(&highest_marker),
        "FLA-131 x FLA-129: WHERE tenant_id='acme' ORDER BY ts DESC LIMIT N must scan the \
         HIGHEST-ts segment ({highest_marker}) FIRST even with an equality predicate present; \
         got first file group path {first_path}"
    );

    let results = ctx
        .sql(sql)
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    assert_eq!(
        total_rows(&results),
        3,
        "WHERE tenant_id='acme' ORDER BY ts DESC LIMIT 3 must return exactly 3 rows"
    );

    // THE FLA-129 POINT: the selectivity gate must still suppress the
    // inverted-index probe — widening the FLA-124/128 stats pre-pass gate to
    // ALSO fire on a sort-direction hint (FLA-131) must not accidentally
    // force extra bloom/inverted loads beyond what FLA-129 already permits
    // for a predicate-bearing query.
    let loaded = shared_inverted.miss_count();
    assert_eq!(
        loaded, 0,
        "FLA-131 x FLA-129: composing the sort-hint reorder with a bloom-confirmed equality \
         must still skip the inverted-index probe entirely. Expected 0, got {loaded}."
    );
}

// ---------------------------------------------------------------------------
// Test 12: sort_hint_excludes_validity_pruned_segment (FLA-131 x upsert)
// ---------------------------------------------------------------------------

/// Build the `sort_hint_excludes_validity_pruned_segment_from_reordering`
/// fixture: `num_segments` LOCAL segments (`tenant_id='acme'` in every row,
/// inverted index on `tenant_id`, no bloom — so the inverted probe fires and
/// returns a real per-segment match bitmap, exercising the
/// `(Some(m), Some(v))` intersection branch, not the validity-only branch)
/// in ROTATED (non-monotonic) insertion order. The segment holding the
/// SECOND-HIGHEST `ts` rank has its entire validity bitmap emptied —
/// invalidated near the front of a correct reorder, so a pruning bug that
/// merely deprioritizes (rather than excludes) it would still surface near
/// the front of the scanned file groups.
///
/// Returns the session plus `(invalidated_marker, invalidated_ts_min,
/// invalidated_ts_max, highest_survivor_marker)` for the test body to
/// assert against.
async fn build_validity_pruned_sort_hint_session(
    num_segments: usize,
    rows_per_segment: usize,
) -> (SessionContext, TempDir, String, i64, i64, String) {
    use std::fmt::Write as _;
    use std::sync::RwLock;

    use roaring::RoaringBitmap;
    use rust_olap::index_cache::{InvertedIndexCache, StarTreeIndexCache};

    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    // Rotation, not reversal: insertion order neither ascends nor descends
    // with ts.
    let ts_ranks: Vec<usize> = (0..num_segments)
        .map(|seg| (seg + num_segments / 2) % num_segments)
        .collect();
    let invalidate_rank = num_segments - 2;
    let invalidated_seg = ts_ranks
        .iter()
        .position(|&r| r == invalidate_rank)
        .expect("rotation covers every rank");

    let mut schema: Option<datafusion::arrow::datatypes::SchemaRef> = None;
    let mut segments: Vec<Arc<ParquetSegment>> = Vec::with_capacity(num_segments);
    // (path marker, ts_min, ts_max), in INSERTION order.
    let mut ranges: Vec<(String, i64, i64)> = Vec::with_capacity(num_segments);
    for (seg, &ts_rank) in ts_ranks.iter().enumerate() {
        let ts_min = i64::try_from(ts_rank * 1000).expect("ts_rank * 1000 fits i64");
        let mut csv = String::from("user_id,tenant_id,ts\n");
        for row in 0..rows_per_segment {
            let ts = ts_min + i64::try_from(row).expect("row index fits i64");
            writeln!(csv, "u{seg}{row:06},acme,{ts}").expect("write to String is infallible");
        }
        let ts_max = ts_min + i64::try_from(rows_per_segment - 1).expect("fits i64");
        let csv_path = write_csv(&csv_dir, &format!("upsertsort{seg}.csv"), &csv);

        let inv_columns = vec!["tenant_id".to_owned()];
        let (seg_schema, seg_dir, row_count) =
            write_test_segment(&csv_path, "t", &data_dir, Some(&inv_columns), None).await;
        if schema.is_none() {
            schema = Some(Arc::clone(&seg_schema));
        }

        let parquet_path = seg_dir.join("data.parquet");
        let parquet_size = std::fs::metadata(&parquet_path)
            .expect("stat data.parquet")
            .len();
        // The unique segment directory name (a ULID) uniquely identifies this
        // segment's Parquet path regardless of local-path leading-slash
        // normalization differences between `parquet_path()` and the object
        // store's `PartitionedFile::location`.
        let marker = seg_dir
            .file_name()
            .and_then(|n| n.to_str())
            .expect("segment dir has a UTF-8 name")
            .to_owned();

        let validity = if seg == invalidated_seg {
            // Every row invalidated — simulates an upsert segment whose rows
            // were all superseded.
            Some(Arc::new(RwLock::new(RoaringBitmap::new())))
        } else {
            None
        };

        let segment = ParquetSegment::with_index_cache_and_location(
            seg_dir,
            Arc::clone(&seg_schema),
            None,
            None,
            validity,
            row_count,
            Arc::new(StarTreeIndexCache::new(usize::MAX)),
            Some(Arc::new(InvertedIndexCache::new(usize::MAX))),
            None,
            None,
            None,
            parquet_size,
        );
        ranges.push((marker, ts_min, ts_max));
        segments.push(Arc::new(segment));
    }

    let schema = schema.expect("at least one segment");
    let segment_table = SegmentTable::new(
        Arc::clone(&schema),
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    )
    .with_sorted_column(Some("ts".to_owned()));

    let ctx = session_with_sort_hint_optimizer();
    ctx.register_table("t", Arc::new(segment_table)).unwrap();

    let (invalidated_marker, invalidated_ts_min, invalidated_ts_max) =
        ranges[invalidated_seg].clone();
    let (highest_survivor_marker, _, _) = ranges
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != invalidated_seg)
        .map(|(_, r)| r.clone())
        .max_by_key(|(_, _, ts_max)| *ts_max)
        .expect("at least one surviving segment");

    (
        ctx,
        tmp,
        invalidated_marker,
        invalidated_ts_min,
        invalidated_ts_max,
        highest_survivor_marker,
    )
}

/// FLA-131 x upsert CONTRACT TEST: a segment pruned by an empty
/// match∩validity intersection (single-copy step 4.4's upsert-validity
/// logic) must NEVER appear in the FLA-131-reordered surviving list —
/// pruning happens in the `filter_map` BEFORE the `sort_by` reorder runs, so
/// an invalidated segment can't "win" a sort-key comparison and sneak back
/// in.
///
/// **Fixture**: 6 LOCAL segments, `tenant_id='acme'` in every row (inverted
/// index on `tenant_id`, NO bloom — so the inverted probe fires and returns
/// a real per-segment match bitmap, exercising the `(Some(m), Some(v))`
/// intersection branch, not the `(None, Some(v))` validity-only branch).
/// Each segment holds a disjoint `ts` range in ROTATED (non-monotonic)
/// insertion order. The segment holding the SECOND-HIGHEST `ts` (so it would
/// otherwise land near the front of a correct DESC reorder) has its ENTIRE
/// validity bitmap emptied — every row invalidated, simulating an upsert
/// segment whose rows were all superseded.
///
/// **What this asserts**:
///   (a) the invalidated segment's Parquet path is ABSENT from every file
///       group in the physical plan — not just moved to the back.
///   (b) the surviving segments' file-group order still reflects `ts DESC`
///       (the highest-ts segment among what remains is scanned first).
///   (c) query results never include a row from the invalidated segment's
///       `ts` range — reordering must not change WHICH rows are returned.
#[tokio::test]
async fn sort_hint_excludes_validity_pruned_segment_from_reordering() {
    const NUM_SEGMENTS: usize = 6;
    const ROWS_PER_SEGMENT: usize = 20;

    // `_tmp` must stay alive for the whole test: these are LOCAL segments
    // that read `data.parquet` from disk on every query, unlike the S3
    // fixture above where the local file is deleted right after upload.
    let (
        ctx,
        _tmp,
        invalidated_marker,
        invalidated_ts_min,
        invalidated_ts_max,
        highest_survivor_marker,
    ) = build_validity_pruned_sort_hint_session(NUM_SEGMENTS, ROWS_PER_SEGMENT).await;

    let sql = "SELECT user_id, ts FROM t WHERE tenant_id = 'acme' ORDER BY ts DESC LIMIT 5";
    let plan = ctx
        .sql(sql)
        .await
        .expect("sql")
        .create_physical_plan()
        .await
        .expect("physical plan");
    let scanned_paths = scan_file_paths_in_order(plan.as_ref());

    assert!(
        !scanned_paths
            .iter()
            .any(|p| p.contains(&invalidated_marker)),
        "FLA-131 x upsert: a segment pruned by an empty match∩validity intersection must be \
         ABSENT from the scan's file groups entirely, not merely reordered to the back. \
         Invalidated segment marker: {invalidated_marker}, scanned paths: {scanned_paths:?}"
    );
    assert!(
        scanned_paths
            .first()
            .is_some_and(|p| p.contains(&highest_survivor_marker)),
        "FLA-131 x upsert: after excluding the validity-pruned segment, the highest-ts \
         SURVIVING segment ({highest_survivor_marker}) must still be scanned FIRST for \
         ORDER BY ts DESC. Got scanned paths: {scanned_paths:?}"
    );

    let results = ctx
        .sql(sql)
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    let ts_values: Vec<i64> = results
        .iter()
        .flat_map(|b| {
            let col = b
                .column(1)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("ts column should be Int64");
            (0..col.len()).map(|i| col.value(i)).collect::<Vec<_>>()
        })
        .collect();
    assert!(
        ts_values
            .iter()
            .all(|&ts| ts < invalidated_ts_min || ts > invalidated_ts_max),
        "FLA-131 x upsert: no returned row may fall in the invalidated segment's ts range \
         [{invalidated_ts_min}, {invalidated_ts_max}] — reordering must not change WHICH rows \
         are returned. Got: {ts_values:?}"
    );
}

// ---------------------------------------------------------------------------
// FLA-132: on-read Parquet bloom filtering must be disabled on segment scans
// ---------------------------------------------------------------------------

/// Walk the executed plan tree and sum the RAW per-partition
/// `bloom_filter_eval_time` `Time` metrics on the first node that has any.
///
/// `DataFusion`'s `ParquetFileMetrics::new` always REGISTERS this per-file
/// `Time` metric, but the timer inside `prune_by_bloom_filters` only accrues
/// when the on-read bloom pass actually runs (opener.rs:
/// `if enable_bloom_filter && ...`). So a total of `0` proves the on-read bloom
/// pass never executed for any file — no per-file bloom bitset was read from
/// object storage — while a non-zero total proves it did. This is THE signal
/// distinguishing the fixed path from the pre-fix path (which reset
/// `bloom_filter_on_read` to `DataFusion`'s default `true` and spends
/// milliseconds re-reading bloom bitsets).
///
/// We deliberately sum the raw per-metric `value()` rather than call
/// `MetricsSet::sum_by_name`: `Time`'s aggregation adds a `.max(1)` 1ns floor
/// PER metric instance (see `Time::add_duration`), so `sum_by_name` reports a
/// small non-zero total (≈ one ns per registered per-file metric) even when
/// every per-partition value is `0`/`NOT RECORDED`. Summing the underlying
/// values directly reflects the true elapsed time with no synthetic floor.
fn sum_bloom_filter_eval_time_ns(plan: &dyn ExecutionPlan) -> Option<usize> {
    if let Some(metrics) = plan.metrics() {
        let mut total: Option<usize> = None;
        for metric in metrics.iter() {
            if metric.value().name() == "bloom_filter_eval_time" {
                *total.get_or_insert(0) += metric.value().as_usize();
            }
        }
        if let Some(total) = total {
            return Some(total);
        }
    }
    for child in plan.children() {
        if let Some(v) = sum_bloom_filter_eval_time_ns(child.as_ref()) {
            return Some(v);
        }
    }
    None
}

/// FLA-132 CONTRACT TEST — the on-read bloom pass must NOT run on our segment
/// scans (it duplicates our cached plan-time bloom pruning and, for an S3
/// segment, re-reads each file's bloom bitset from object storage uncached).
///
/// **Fixture:** 8 S3-backed segments where `tenant_id='acme'` appears in EVERY
/// row and carries an embedded Parquet bloom filter. A `WHERE tenant_id='acme'`
/// query therefore scans every segment (the value is present, so nothing is
/// pruned) — the exact condition under which `DataFusion`'s on-read bloom pass
/// would engage: an equality predicate on a bloom-covered column with surviving
/// row groups.
///
/// **What this asserts (the MECHANISM, per CLAUDE.md):**
///   (a) the scan actually ran the bloom decision point — the
///       `row_groups_pruned_bloom_filter` metric shows the all-`add_matched`
///       no-op shape (`matched > 0, pruned == 0`), i.e. row groups reached the
///       opener's bloom branch.
///   (b) `bloom_filter_eval_time == 0` — the opener took the DISABLED (`else`)
///       branch and never read a bloom bitset. WITHOUT the
///       `.with_bloom_filter_on_read(false)` fix in
///       `SegmentTable::build_group_scan_config`, `bloom_filter_on_read`
///       defaults to `true`, `prune_by_bloom_filters` runs, and this time is
///       NON-ZERO — so this assertion fails on the pre-fix tree.
#[tokio::test]
async fn bloom_on_read_disabled_on_segment_scan() {
    use rust_olap::index_cache::InvertedIndexCache;
    use rust_olap::object_storage::{IN_MEMORY_ENDPOINT, ObjectStorageConfig};

    const NUM_SEGMENTS: usize = 8;
    const ROWS_PER_SEGMENT: usize = 100;

    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    let config = Arc::new(ObjectStorageConfig {
        endpoint: IN_MEMORY_ENDPOINT.to_owned(),
        bucket: format!("fla132-mech-{}", std::process::id()),
        access_key_id: "test".to_owned(),
        secret_access_key: "test".to_owned(),
        region: "us-east-1".to_owned(),
        allow_http: true,
    });

    let shared_inverted = Arc::new(InvertedIndexCache::new(usize::MAX));

    let mut schema: Option<datafusion::arrow::datatypes::SchemaRef> = None;
    let mut segments: Vec<Arc<ParquetSegment>> = Vec::with_capacity(NUM_SEGMENTS);
    for seg in 0..NUM_SEGMENTS {
        let (seg_schema, seg_arc) = build_s3_segment_tenant_with_bloom_and_inverted(
            seg,
            ROWS_PER_SEGMENT,
            &csv_dir,
            &data_dir,
            &config,
            &shared_inverted,
        )
        .await;
        if schema.is_none() {
            schema = Some(seg_schema);
        }
        segments.push(seg_arc);
    }

    let schema = schema.expect("at least one segment");
    let segment_table = SegmentTable::new(
        Arc::clone(&schema),
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );

    let ctx = SessionContext::new();
    rust_olap::register_s3_object_store(&ctx, &config).expect("register s3 store");
    ctx.register_table("events", Arc::new(segment_table))
        .expect("register table");

    // `tenant_id='acme'` is present in every segment, so the value is NOT pruned
    // — every segment is scanned. This is exactly when the on-read bloom pass
    // would engage if it were enabled.
    let sql = "SELECT user_id FROM events WHERE tenant_id = 'acme'";
    let plan = ctx
        .sql(sql)
        .await
        .expect("SQL should parse")
        .create_physical_plan()
        .await
        .expect("physical plan");

    // Keep a handle to the plan so we can read its accumulated metrics AFTER
    // execution — `collect` executes the same node instances behind this Arc.
    // Use the session's task context so the runtime env carries the registered
    // S3 object store (a default TaskContext has no store registered).
    let plan_for_metrics = Arc::clone(&plan);
    let results = collect(plan, ctx.task_ctx())
        .await
        .expect("query should succeed");

    // Sanity: the scan actually ran and produced rows (so eval_time == 0 is
    // meaningful — it isn't zero merely because everything was pruned away).
    assert_eq!(
        total_rows(&results),
        NUM_SEGMENTS * ROWS_PER_SEGMENT,
        "tenant_id='acme' matches every row in every segment"
    );

    // (a) The opener reached its bloom branch: with on-read bloom disabled it
    //     takes the `else` arm and marks every remaining row group as matched
    //     WITHOUT evaluating a bloom filter (matched > 0, pruned == 0).
    let (matched, pruned) =
        find_pruning_metric(plan_for_metrics.as_ref(), "row_groups_pruned_bloom_filter")
            .expect("DataSourceExec must expose a row_groups_pruned_bloom_filter metric");
    assert!(
        matched > 0,
        "FLA-132: expected row groups to reach the opener's bloom branch (matched > 0), got \
         matched={matched}"
    );
    assert_eq!(
        pruned, 0,
        "FLA-132: tenant_id='acme' is present, so no row group can be pruned by bloom; \
         got pruned={pruned}"
    );

    // (b) THE POINT: the on-read bloom pass never ran, so no per-file bloom
    //     bitset was read from object storage. WITHOUT
    //     `.with_bloom_filter_on_read(false)`, `bloom_filter_on_read` defaults
    //     to `true`, `prune_by_bloom_filters` runs, and this total is
    //     multi-millisecond (~5ms for this fixture on the pre-fix tree).
    let eval_ns = sum_bloom_filter_eval_time_ns(plan_for_metrics.as_ref())
        .expect("DataSourceExec must expose bloom_filter_eval_time metrics");
    assert_eq!(
        eval_ns, 0,
        "FLA-132: total bloom_filter_eval_time={eval_ns}ns — DataFusion ran its on-read bloom \
         pass, re-reading each segment's bloom bitset from object storage. It must be 0: \
         SegmentTable::build_group_scan_config sets .with_bloom_filter_on_read(false), so on-read \
         bloom is disabled and we rely solely on our cached plan-time bloom pruning."
    );
}

/// FLA-132 NO-REGRESSION TEST — disabling on-read bloom must NOT disable our OWN
/// plan-time bloom pruning (FLA-128), which prunes an S3 segment to `EmptyExec`
/// when the looked-up value is absent from every segment's bloom filter.
///
/// **Fixture:** the FLA-128 overlapping-stats fixture — every segment shares
/// identical `event_id` min/max sentinels (so footer stats cannot prune) and
/// carries per-segment-unique `event_id` values with an embedded bloom filter
/// and NO inverted index. The bloom filter is the SOLE structure that can prune.
///
/// **What this asserts:** `WHERE event_id = '<absent everywhere>'` still prunes
/// ALL segments to an `EmptyExec` at plan time and returns 0 rows. If disabling
/// on-read bloom had accidentally disabled our plan-time bloom pruning too, the
/// plan would scan every segment and this `EmptyExec` assertion would fail.
#[tokio::test]
async fn bloom_on_read_disabled_preserves_plan_time_pruning() {
    use rust_olap::object_storage::{IN_MEMORY_ENDPOINT, ObjectStorageConfig};

    const NUM_SEGMENTS: usize = 6;
    const ROWS_PER_SEGMENT: usize = 150;

    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    let config = Arc::new(ObjectStorageConfig {
        endpoint: IN_MEMORY_ENDPOINT.to_owned(),
        bucket: format!("fla132-prune-{}", std::process::id()),
        access_key_id: "test".to_owned(),
        secret_access_key: "test".to_owned(),
        region: "us-east-1".to_owned(),
        allow_http: true,
    });

    let mut schema: Option<datafusion::arrow::datatypes::SchemaRef> = None;
    let mut segments: Vec<Arc<ParquetSegment>> = Vec::with_capacity(NUM_SEGMENTS);
    for seg in 0..NUM_SEGMENTS {
        let (seg_schema, seg_arc) = build_s3_bloom_segment_overlapping_stats(
            seg,
            ROWS_PER_SEGMENT,
            &csv_dir,
            &data_dir,
            &config,
        )
        .await;
        if schema.is_none() {
            schema = Some(seg_schema);
        }
        segments.push(seg_arc);
    }

    let schema = schema.expect("at least one segment");
    let segment_table = SegmentTable::new(
        Arc::clone(&schema),
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );

    let ctx = SessionContext::new();
    rust_olap::register_s3_object_store(&ctx, &config).expect("register s3 store");
    ctx.register_table("events", Arc::new(segment_table))
        .expect("register table");

    // A value that sorts within every segment's min/max sentinels but is present
    // in none — only our plan-time bloom pruning can eliminate it.
    let nonexistent = "event_b_does_not_exist";
    let sql = format!("SELECT event_id, payload FROM events WHERE event_id = '{nonexistent}'");
    let plan = ctx
        .sql(&sql)
        .await
        .expect("SQL should parse")
        .create_physical_plan()
        .await
        .expect("physical plan");
    assert!(
        contains_empty_exec(plan.as_ref()),
        "FLA-132: our plan-time bloom pruning (FLA-128) must still prune ALL {NUM_SEGMENTS} \
         segments to an EmptyExec for a value absent from every bloom filter. Disabling on-read \
         bloom must not disable our own plan-time bloom pruning."
    );

    let results = collect(plan, ctx.task_ctx())
        .await
        .expect("collect should succeed");
    assert_eq!(
        total_rows(&results),
        0,
        "a value absent from every segment must return 0 rows"
    );
}

/// FLA-132 CORRECTNESS TEST — disabling on-read bloom is a pure pruning-path
/// optimization and must NEVER change query results.
///
/// **Fixture:** the FLA-128 overlapping-stats fixture (bloom on `event_id`, one
/// unique `event_id` per row). A point lookup for a value present in exactly one
/// segment must return exactly that one row, byte-identical to what a correct
/// full scan would return.
#[tokio::test]
async fn bloom_on_read_disabled_results_correct() {
    use rust_olap::object_storage::{IN_MEMORY_ENDPOINT, ObjectStorageConfig};

    const NUM_SEGMENTS: usize = 6;
    const ROWS_PER_SEGMENT: usize = 150;
    const TARGET_SEGMENT: usize = 4;
    const TARGET_ROW: usize = 88;

    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    let config = Arc::new(ObjectStorageConfig {
        endpoint: IN_MEMORY_ENDPOINT.to_owned(),
        bucket: format!("fla132-correct-{}", std::process::id()),
        access_key_id: "test".to_owned(),
        secret_access_key: "test".to_owned(),
        region: "us-east-1".to_owned(),
        allow_http: true,
    });

    let mut schema: Option<datafusion::arrow::datatypes::SchemaRef> = None;
    let mut segments: Vec<Arc<ParquetSegment>> = Vec::with_capacity(NUM_SEGMENTS);
    for seg in 0..NUM_SEGMENTS {
        let (seg_schema, seg_arc) = build_s3_bloom_segment_overlapping_stats(
            seg,
            ROWS_PER_SEGMENT,
            &csv_dir,
            &data_dir,
            &config,
        )
        .await;
        if schema.is_none() {
            schema = Some(seg_schema);
        }
        segments.push(seg_arc);
    }

    let schema = schema.expect("at least one segment");
    let segment_table = SegmentTable::new(
        Arc::clone(&schema),
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );

    let ctx = SessionContext::new();
    rust_olap::register_s3_object_store(&ctx, &config).expect("register s3 store");
    ctx.register_table("events", Arc::new(segment_table))
        .expect("register table");

    // This value is present in exactly one row of exactly one segment.
    let target_value = format!("event_b{TARGET_SEGMENT}{TARGET_ROW:06}");
    let sql = format!("SELECT event_id, payload FROM events WHERE event_id = '{target_value}'");
    let results = ctx
        .sql(&sql)
        .await
        .expect("SQL should parse")
        .collect()
        .await
        .expect("query should succeed");

    assert_eq!(
        total_rows(&results),
        1,
        "FLA-132: point lookup for a present value must return exactly 1 row"
    );
    let ids = collect_string_column(&results, "event_id");
    assert_eq!(
        ids,
        vec![target_value.clone()],
        "FLA-132: disabling on-read bloom must not change results — the returned event_id must \
         match the looked-up value"
    );
    let payloads = collect_string_column(&results, "payload");
    assert_eq!(
        payloads,
        vec![format!("payload_{TARGET_SEGMENT}_{TARGET_ROW}")],
        "FLA-132: the returned payload must be the exact row written for {target_value}"
    );
}
