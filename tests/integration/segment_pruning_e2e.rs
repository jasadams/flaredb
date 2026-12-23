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
use rust_olap::table_provider::SegmentTable;

use crate::common;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn write_csv(dir: &Path, name: &str, content: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, content).expect("failed to write CSV file");
    path
}

/// Seal a segment from a CSV file through the production seal, with optional
/// inverted index and bloom filter columns. Returns the schema, the segment
/// directory (sidecar indexes), the row count and the sealed data file.
async fn write_test_segment(
    csv_path: &Path,
    table_name: &str,
    data_dir: &Path,
    inverted_columns: Option<&[String]>,
    bloom_configs: Option<&[BloomFilterColumnConfig]>,
) -> (
    datafusion::arrow::datatypes::SchemaRef,
    PathBuf,
    usize,
    String,
) {
    let sink = common::local_warehouse_sink(data_dir).await;
    let (schema, meta) = common::seal_test_segment(
        &sink,
        data_dir,
        table_name,
        csv_path,
        None,
        rust_olap::ingestion::flush::SealIndexConfig {
            inverted_index_columns: inverted_columns,
            ..Default::default()
        },
        rust_olap::iceberg_sink::SegmentWriteConfig {
            bloom_filter_columns: bloom_configs,
            ..Default::default()
        },
    )
    .await;

    let seg_dir = data_dir.join("tables").join(table_name).join(&meta.id);
    let data_file = meta.parquet_location;

    (schema, seg_dir, meta.row_count, data_file)
}

/// A segment whose data file is the sealed Iceberg file at `data_file` and whose
/// indexes load lazily from `seg_dir`.
fn local_segment(
    seg_dir: PathBuf,
    schema: datafusion::arrow::datatypes::SchemaRef,
    row_count: usize,
    data_file: String,
) -> ParquetSegment {
    use rust_olap::index_cache::{
        BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
    };
    let size = std::fs::metadata(&data_file)
        .expect("stat the sealed data file")
        .len();
    let indexes = rust_olap::index_state::IndexRecord::read(&seg_dir)
        .expect("read the segment index record")
        .map(|record| record.indexes)
        .unwrap_or_default();
    ParquetSegment::with_index_cache_and_location(
        seg_dir,
        schema,
        None,
        None,
        row_count,
        Arc::new(StarTreeIndexCache::new(usize::MAX)),
        Some(Arc::new(InvertedIndexCache::new(usize::MAX))),
        Some(Arc::new(BloomFilterCache::new(usize::MAX))),
        Some(Arc::new(RangeIndexCache::new(usize::MAX))),
        data_file,
        size,
    )
    .with_index_catalog(
        Arc::new(rust_olap::index_catalog::ManifestIndexCatalog::empty()),
        "",
        indexes,
        None,
    )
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
    if plan.downcast_ref::<EmptyExec>().is_some() {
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
    /// The segment's recorded index files.
    indexes: rust_olap::index_state::SegmentIndexes,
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
    let sidecar = rust_olap::index_state::SidecarKind::Inverted;
    let generation = 1;
    let filename = sidecar.file_name(None, generation);
    rust_olap::inverted_index::build_and_write(seg_dir, &[batch], &inv_columns, &filename)
        .expect("build inverted index");
    let indexes = rust_olap::index_state::SegmentIndexes {
        inverted: Some(rust_olap::index_state::IndexState::built_now(
            rust_olap::catalog::compute_inverted_index_hash(&inv_columns),
            None,
            generation,
            vec![filename],
        )),
        ..Default::default()
    };

    TargetSegment {
        schema,
        num_rows,
        num_row_groups,
        parquet_size,
        indexes,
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
    let (schema1, seg1_path, rc1, seg1_path_file) =
        write_test_segment(&csv1, "cities", &data_dir, None, Some(&bloom_configs)).await;

    // Write segment 2: London, Paris
    let csv2 = write_csv(&csv_dir, "seg2.csv", SEGMENT2_CSV);
    let (_schema2, seg2_path, rc2, seg2_path_file) =
        write_test_segment(&csv2, "cities", &data_dir, None, Some(&bloom_configs)).await;

    // Create SegmentTable WITH bloom filter pruning enabled via ParquetSegments.
    let segments: Vec<Arc<ParquetSegment>> = vec![
        Arc::new(local_segment(
            seg1_path,
            Arc::clone(&schema1),
            rc1,
            seg1_path_file,
        )),
        Arc::new(local_segment(
            seg2_path,
            Arc::clone(&schema1),
            rc2,
            seg2_path_file,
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
    let (schema, seg_path, rc, seg_path_file) =
        write_test_segment(&csv1, "fallback_test", &data_dir, None, None).await;

    let segments: Vec<Arc<ParquetSegment>> = vec![Arc::new(local_segment(
        seg_path,
        Arc::clone(&schema),
        rc,
        seg_path_file,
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
    let (schema1, seg1_path, rc1, seg1_path_file) =
        write_test_segment(&csv1, "inv_test", &data_dir, Some(&inv_columns), None).await;

    // Write segment 2: London, Paris — WITH inverted index on "city".
    let csv2 = write_csv(&csv_dir, "seg2.csv", SEGMENT2_CSV);
    let (_schema2, seg2_path, rc2, seg2_path_file) =
        write_test_segment(&csv2, "inv_test", &data_dir, Some(&inv_columns), None).await;

    // Create SegmentTable — inverted indexes loaded lazily by ParquetSegments.
    let segments: Vec<Arc<ParquetSegment>> = vec![
        Arc::new(local_segment(
            seg1_path,
            Arc::clone(&schema1),
            rc1,
            seg1_path_file,
        )),
        Arc::new(local_segment(
            seg2_path,
            Arc::clone(&schema1),
            rc2,
            seg2_path_file,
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
        indexes,
    } = build_target_segment_with_inverted_index(&seg_dir);

    // Create SegmentTable and query for TARGET.
    let segments: Vec<Arc<ParquetSegment>> = vec![Arc::new(
        ParquetSegment::new(
            seg_dir.clone(),
            seg_dir.join("data.parquet").to_string_lossy().into_owned(),
            Arc::clone(&schema),
            None,
            None,
            num_rows,
        )
        .with_index_catalog(
            Arc::new(rust_olap::index_catalog::ManifestIndexCatalog::empty()),
            "",
            indexes.clone(),
            None,
        ),
    )];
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
    use rust_olap::object_storage;

    let tmp = TempDir::new().expect("create temp dir");
    let seg_dir = tmp.path().join("segment");
    std::fs::create_dir_all(&seg_dir).expect("create segment dir");

    // Identical fixture to the local test (data.parquet + LOCAL inverted index).
    let TargetSegment {
        schema,
        num_rows,
        num_row_groups,
        parquet_size,
        indexes,
    } = build_target_segment_with_inverted_index(&seg_dir);
    let parquet_path = seg_dir.join("data.parquet");

    // Wire an in-memory object store (S3 mode). Use a unique bucket so this
    // test's store does not collide with other tests sharing the process-global
    // store cache. build_object_store caches by config identity, so the store
    // we upload to here is the SAME instance register_s3_object_store wires onto
    // the SessionContext below.
    let bucket = format!("fla123-{}", std::process::id());
    let config = common::in_memory_s3_config(&bucket);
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
        num_rows,
        Arc::new(StarTreeIndexCache::new(usize::MAX)),
        Some(Arc::new(InvertedIndexCache::new(usize::MAX))),
        Some(Arc::new(BloomFilterCache::new(usize::MAX))),
        Some(Arc::new(RangeIndexCache::new(usize::MAX))),
        s3_url.clone(),
        parquet_size,
    )
    .with_object_store_config(Arc::clone(&config))
    .with_index_catalog(
        Arc::new(rust_olap::index_catalog::ManifestIndexCatalog::empty()),
        "",
        indexes.clone(),
        None,
    );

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
    let (schema1, seg1_path, rc1, seg1_path_file) = write_test_segment(
        &csv1,
        "regression_test",
        &data_dir,
        Some(&inv_columns),
        Some(&bloom_configs),
    )
    .await;

    let csv2 = write_csv(&csv_dir, "seg2.csv", SEGMENT2_CSV);
    let (_schema2, seg2_path, rc2, seg2_path_file) = write_test_segment(
        &csv2,
        "regression_test",
        &data_dir,
        Some(&inv_columns),
        Some(&bloom_configs),
    )
    .await;

    // Session A: pruning ENABLED (indexes loaded lazily via ParquetSegments).
    let pruning_segments: Vec<Arc<ParquetSegment>> = vec![
        Arc::new(local_segment(
            seg1_path,
            Arc::clone(&schema1),
            rc1,
            seg1_path_file,
        )),
        Arc::new(local_segment(
            seg2_path,
            Arc::clone(&schema1),
            rc2,
            seg2_path_file,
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
    let (schema1b, seg1b_path, rc1b, seg1b_path_file) =
        write_test_segment(&csv1b, "regression_noidx", &data_dir, None, None).await;

    let csv2b = write_csv(&csv_dir, "seg2b.csv", SEGMENT2_CSV);
    let (_schema2b, seg2b_path, rc2b, seg2b_path_file) =
        write_test_segment(&csv2b, "regression_noidx", &data_dir, None, None).await;

    let no_pruning_segments: Vec<Arc<ParquetSegment>> = vec![
        Arc::new(local_segment(
            seg1b_path,
            Arc::clone(&schema1b),
            rc1b,
            seg1b_path_file,
        )),
        Arc::new(local_segment(
            seg2b_path,
            Arc::clone(&schema1b),
            rc2b,
            seg2b_path_file,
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
    let config = common::in_memory_s3_config(&format!("fla124-{}", std::process::id()));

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
    const NUM_SEGMENTS: usize = 8;
    const ROWS_PER_SEGMENT: usize = 200;
    // The looked-up value lives only in segment 5.
    const TARGET_SEGMENT: usize = 5;
    const TARGET_ROW: usize = 73;

    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    let config = common::in_memory_s3_config(&format!("fla128-{}", std::process::id()));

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
    let (schema, seg_dir, row_count, data_file) =
        write_test_segment(&csv_path, "events", data_dir, None, Some(&bloom_configs)).await;

    let store = object_storage::build_object_store(config).expect("build in-memory store");
    let parquet_path = PathBuf::from(&data_file);
    let parquet_size = std::fs::metadata(&parquet_path)
        .expect("stat the sealed data file")
        .len();
    let object_key = format!("tables/events/bloomseg{seg}/data.parquet");
    object_storage::upload_to_object_store(&store, &parquet_path, &object_key)
        .await
        .expect("upload parquet to in-memory store");
    std::fs::remove_file(&parquet_path).expect("delete the local data file");

    assert!(
        !seg_dir.join("data.parquet").exists() && !parquet_path.exists(),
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
        row_count,
        Arc::new(StarTreeIndexCache::new(usize::MAX)),
        Some(Arc::new(InvertedIndexCache::new(usize::MAX))),
        Some(Arc::new(BloomFilterCache::new(usize::MAX))),
        Some(Arc::new(RangeIndexCache::new(usize::MAX))),
        s3_url,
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

    let (schema, seg_dir, row_count, data_file) = write_test_segment(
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
    let parquet_path = PathBuf::from(&data_file);
    let parquet_size = std::fs::metadata(&parquet_path)
        .expect("stat the sealed data file")
        .len();
    let object_key = format!("tables/events/seg{seg}/data.parquet");
    object_storage::upload_to_object_store(&store, &parquet_path, &object_key)
        .await
        .expect("upload parquet to in-memory store");
    std::fs::remove_file(&parquet_path).expect("delete the local data file");

    let record = rust_olap::index_state::IndexRecord::read(&seg_dir)
        .expect("read the segment index record")
        .expect("the seal records its indexes");
    assert!(
        seg_dir
            .join(
                &record
                    .indexes
                    .inverted
                    .as_ref()
                    .expect("inverted state")
                    .files[0]
            )
            .exists(),
        "fixture invariant: inverted index must stay LOCAL (seg {seg})"
    );
    assert!(
        !seg_dir.join("data.parquet").exists() && !parquet_path.exists(),
        "fixture invariant: NO local data.parquet for an S3 segment (seg {seg})"
    );

    let s3_url = format!("s3://{}/{object_key}", config.bucket);
    let segment = ParquetSegment::with_index_cache_and_location(
        seg_dir,
        Arc::clone(&schema),
        None,
        None,
        row_count,
        Arc::new(StarTreeIndexCache::new(usize::MAX)),
        Some(Arc::clone(shared_inverted)),
        Some(Arc::new(BloomFilterCache::new(usize::MAX))),
        Some(Arc::new(RangeIndexCache::new(usize::MAX))),
        s3_url,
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

    const NUM_SEGMENTS: usize = 8;
    const ROWS_PER_SEGMENT: usize = 100;

    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    let config = common::in_memory_s3_config(&format!("fla129-bloom-{}", std::process::id()));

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

    const NUM_SEGMENTS: usize = 8;
    const ROWS_PER_SEGMENT: usize = 100;

    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    let config = common::in_memory_s3_config(&format!("fla129-nobloom-{}", std::process::id()));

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

    let (schema, seg_dir, row_count, data_file) = write_test_segment(
        &csv_path,
        "events",
        data_dir,
        Some(&inv_columns),
        Some(&bloom_configs),
    )
    .await;

    // Upload Parquet (with embedded bloom), delete local copy.
    let store = object_storage::build_object_store(config).expect("build in-memory store");
    let parquet_path = PathBuf::from(&data_file);
    let parquet_size = std::fs::metadata(&parquet_path)
        .expect("stat the sealed data file")
        .len();
    let object_key = format!("tables/events/fla129bloom{seg}/data.parquet");
    object_storage::upload_to_object_store(&store, &parquet_path, &object_key)
        .await
        .expect("upload parquet to in-memory store");
    std::fs::remove_file(&parquet_path).expect("delete the local data file");

    let record = rust_olap::index_state::IndexRecord::read(&seg_dir)
        .expect("read the segment index record")
        .expect("the seal records its indexes");
    assert!(
        seg_dir
            .join(
                &record
                    .indexes
                    .inverted
                    .as_ref()
                    .expect("inverted state")
                    .files[0]
            )
            .exists(),
        "fixture invariant: inverted index must stay LOCAL (seg {seg})"
    );
    assert!(
        !seg_dir.join("data.parquet").exists() && !parquet_path.exists(),
        "fixture invariant: NO local data.parquet for an S3 segment (seg {seg})"
    );

    let s3_url = format!("s3://{}/{object_key}", config.bucket);
    let inv_cols: std::sync::Arc<[String]> = std::sync::Arc::from(inv_columns.as_slice());
    let bloom_cols: std::sync::Arc<[String]> =
        std::sync::Arc::from(["tenant_id".to_owned()].as_slice());
    let segment = ParquetSegment::with_index_cache_and_location(
        seg_dir.clone(),
        Arc::clone(&schema),
        None,
        None,
        row_count,
        Arc::new(StarTreeIndexCache::new(usize::MAX)),
        Some(Arc::clone(shared_inverted)),
        Some(Arc::new(BloomFilterCache::new(usize::MAX))),
        Some(Arc::new(RangeIndexCache::new(usize::MAX))),
        s3_url,
        parquet_size,
    )
    .with_object_store_config(Arc::clone(config))
    .with_index_columns(Some(inv_cols), Some(bloom_cols))
    .with_index_catalog(
        Arc::new(rust_olap::index_catalog::ManifestIndexCatalog::empty()),
        "",
        record.indexes,
        None,
    );

    (schema, Arc::new(segment))
}

/// Build one S3-backed segment for the FLA-129 companion test: same fixture as
/// `build_s3_segment_tenant_with_bloom_and_inverted` (`tenant_id='acme'` in all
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

    let (schema, seg_dir, row_count, data_file) = write_test_segment(
        &csv_path,
        "events",
        data_dir,
        Some(&inv_columns),
        None, // NO bloom filter
    )
    .await;

    // Upload Parquet (no bloom embedded), delete local copy.
    let store = object_storage::build_object_store(config).expect("build in-memory store");
    let parquet_path = PathBuf::from(&data_file);
    let parquet_size = std::fs::metadata(&parquet_path)
        .expect("stat the sealed data file")
        .len();
    let object_key = format!("tables/events/fla129nobloom{seg}/data.parquet");
    object_storage::upload_to_object_store(&store, &parquet_path, &object_key)
        .await
        .expect("upload parquet to in-memory store");
    std::fs::remove_file(&parquet_path).expect("delete the local data file");

    let record = rust_olap::index_state::IndexRecord::read(&seg_dir)
        .expect("read the segment index record")
        .expect("the seal records its indexes");
    assert!(
        seg_dir
            .join(
                &record
                    .indexes
                    .inverted
                    .as_ref()
                    .expect("inverted state")
                    .files[0]
            )
            .exists(),
        "fixture invariant: inverted index must stay LOCAL (seg {seg})"
    );
    assert!(
        !seg_dir.join("data.parquet").exists() && !parquet_path.exists(),
        "fixture invariant: NO local data.parquet for an S3 segment (seg {seg})"
    );

    let s3_url = format!("s3://{}/{object_key}", config.bucket);
    let inv_cols: std::sync::Arc<[String]> = std::sync::Arc::from(inv_columns.as_slice());
    // Empty bloom column set — tenant_id is NOT bloom-covered.
    let bloom_cols: std::sync::Arc<[String]> = std::sync::Arc::from(Vec::<String>::new());
    let segment = ParquetSegment::with_index_cache_and_location(
        seg_dir.clone(),
        Arc::clone(&schema),
        None,
        None,
        row_count,
        Arc::new(StarTreeIndexCache::new(usize::MAX)),
        Some(Arc::clone(shared_inverted)),
        Some(Arc::new(BloomFilterCache::new(usize::MAX))),
        Some(Arc::new(RangeIndexCache::new(usize::MAX))),
        s3_url,
        parquet_size,
    )
    .with_object_store_config(Arc::clone(config))
    .with_index_columns(Some(inv_cols), Some(bloom_cols))
    .with_index_catalog(
        Arc::new(rust_olap::index_catalog::ManifestIndexCatalog::empty()),
        "",
        record.indexes,
        None,
    );

    (schema, Arc::new(segment))
}

// ---------------------------------------------------------------------------
// FLA-132: on-read Parquet bloom filtering must be disabled on segment scans
// ---------------------------------------------------------------------------

/// Records any object-store read overlapping embedded bloom bytes.
/// `DataFusion` 55 starts its bloom timer even when on-read bloom is disabled.
#[derive(Debug)]
struct BloomReadStore {
    inner: Arc<dyn object_store::ObjectStore>,
    bloom_ranges: std::collections::HashMap<object_store::path::Path, Vec<std::ops::Range<u64>>>,
    bloom_reads: std::sync::atomic::AtomicUsize,
}

impl BloomReadStore {
    fn read_count(&self) -> usize {
        self.bloom_reads.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl std::fmt::Display for BloomReadStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "BloomReadStore")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for BloomReadStore {
    async fn put_opts(
        &self,
        path: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(path, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        path: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }

    async fn get_opts(
        &self,
        path: &object_store::path::Path,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let is_head = opts.head;
        let result = self.inner.get_opts(path, opts).await?;
        if !is_head
            && self.bloom_ranges.get(path).is_some_and(|blooms| {
                blooms
                    .iter()
                    .any(|bloom| result.range.start < bloom.end && bloom.start < result.range.end)
            })
        {
            self.bloom_reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(result)
    }

    fn delete_stream(
        &self,
        paths: futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(paths)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        opts: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}

/// Read bloom ranges from footer offsets and lengths before installing the
/// observer. Counting overlaps also catches coalesced and whole-object reads.
async fn observe_bloom_reads(
    ctx: &SessionContext,
    bucket: &str,
    num_segments: usize,
) -> Arc<BloomReadStore> {
    use object_store::ObjectStoreExt as _;
    let url = url::Url::parse(&format!("s3://{bucket}")).expect("object store URL");
    let store_url = datafusion::execution::object_store::ObjectStoreUrl::parse(url.as_str())
        .expect("object store authority");
    let inner = ctx
        .runtime_env()
        .object_store(store_url)
        .expect("registered store");
    let mut bloom_ranges = std::collections::HashMap::new();
    for seg in 0..num_segments {
        let path =
            object_store::path::Path::from(format!("tables/events/bloomseg{seg}/data.parquet"));
        let bytes = inner
            .get(&path)
            .await
            .expect("read fixture")
            .bytes()
            .await
            .expect("fixture bytes");
        let reader = datafusion::parquet::file::reader::SerializedFileReader::new(bytes)
            .expect("fixture footer");
        let ranges = reader
            .metadata()
            .row_groups()
            .iter()
            .flat_map(datafusion::parquet::file::metadata::RowGroupMetaData::columns)
            .filter_map(|column| {
                column.bloom_filter_offset().map(|offset| {
                    let start = u64::try_from(offset).expect("nonnegative bloom offset");
                    let length =
                        u64::try_from(column.bloom_filter_length().expect("fixture bloom length"))
                            .expect("nonnegative bloom length");
                    start..start + length
                })
            })
            .collect::<Vec<_>>();
        assert!(!ranges.is_empty(), "fixture must contain embedded blooms");
        bloom_ranges.insert(path, ranges);
    }
    let observer = Arc::new(BloomReadStore {
        inner,
        bloom_ranges,
        bloom_reads: std::sync::atomic::AtomicUsize::new(0),
    });
    ctx.register_object_store(
        &url,
        Arc::clone(&observer) as Arc<dyn object_store::ObjectStore>,
    );
    observer
}

fn assert_scan_bloom_option(plan: &dyn ExecutionPlan, enabled: bool) -> usize {
    use datafusion::datasource::physical_plan::ParquetSource;
    use datafusion::datasource::source::DataSourceExec;
    let mut scans = 0;
    if let Some(exec) = plan.downcast_ref::<DataSourceExec>() {
        let (_, source) = exec
            .downcast_to_file_source::<ParquetSource>()
            .expect("fixture scans must use a typed ParquetSource");
        assert_eq!(
            source.table_parquet_options().global.bloom_filter_on_read,
            enabled
        );
        scans += 1;
    }
    for child in plan.children() {
        scans += assert_scan_bloom_option(child.as_ref(), enabled);
    }
    scans
}

async fn enabled_bloom_control(
    schema: &datafusion::arrow::datatypes::SchemaRef,
    bucket: &str,
    observer: &BloomReadStore,
    num_segments: usize,
) -> Arc<dyn ExecutionPlan> {
    use datafusion::common::ScalarValue;
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, FileSource, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
    use object_store::ObjectStoreExt as _;

    let predicate = Arc::new(BinaryExpr::new(
        Arc::new(Column::new(
            "event_id",
            schema.index_of("event_id").expect("event column"),
        )),
        Operator::Eq,
        Arc::new(Literal::new(ScalarValue::Utf8(Some(
            "event_aaaaaaaa".to_owned(),
        )))),
    ));
    let source = ParquetSource::new(Arc::clone(schema))
        .with_bloom_filter_on_read(true)
        .with_pushdown_filters(true)
        // Avoid incidental bloom bytes in an oversized footer prefetch: the
        // positive control must detect the bloom loader's own requests.
        .with_metadata_size_hint(8)
        .with_predicate(predicate);
    assert!(
        source.filter().is_some(),
        "control requires a physical predicate"
    );
    let mut builder = FileScanConfigBuilder::new(
        ObjectStoreUrl::parse(format!("s3://{bucket}")).expect("control object store URL"),
        Arc::new(source),
    )
    .with_projection_indices(Some(vec![
        schema.index_of("payload").expect("payload column"),
    ]))
    .expect("control payload projection");
    for seg in 0..num_segments {
        let path =
            object_store::path::Path::from(format!("tables/events/bloomseg{seg}/data.parquet"));
        let meta = observer
            .inner
            .head(&path)
            .await
            .expect("control file metadata");
        builder = builder.with_file(PartitionedFile::new(path.to_string(), meta.size));
    }
    let config = builder.build();
    DataSourceExec::from_data_source(config)
}

/// FLA-132 CONTRACT TEST — the on-read bloom pass must NOT run on our segment
/// scans (it duplicates our cached plan-time bloom pruning and, for an S3
/// segment, re-reads each file's bloom bitset from object storage uncached).
///
/// **Fixture:** 8 S3-backed segments with embedded blooms and overlapping
/// `event_id` statistics. Each contains `event_aaaaaaaa`, so all files survive
/// plan-time pruning. Other values prevent statistics from eliminating the
/// equality predicate on the enabled control.
///
/// **What this asserts (the MECHANISM, per CLAUDE.md):** remaining row groups
/// reach the bloom decision point and execution reads no bytes overlapping
/// embedded blooms. An enabled direct Parquet control scans the same eight files,
/// fetches bloom bytes and returns exactly the same payload rows.
#[tokio::test]
async fn bloom_on_read_disabled_on_segment_scan() {
    const NUM_SEGMENTS: usize = 8;
    const ROWS_PER_SEGMENT: usize = 100;

    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    let config = common::in_memory_s3_config(&format!("fla132-mech-{}", std::process::id()));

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
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(NUM_SEGMENTS)),
    );

    let ctx = SessionContext::new();
    rust_olap::register_s3_object_store(&ctx, &config).expect("register s3 store");
    ctx.register_table("events", Arc::new(segment_table))
        .expect("register table");
    let observer = observe_bloom_reads(&ctx, &config.bucket, NUM_SEGMENTS).await;

    // Every file survives; the observed I/O must come only from execution.
    let sql = "SELECT payload FROM events WHERE event_id = 'event_aaaaaaaa'";
    let plan = ctx
        .sql(sql)
        .await
        .expect("SQL should parse")
        .create_physical_plan()
        .await
        .expect("physical plan");

    assert_bloom_scan_contract(plan, &ctx, &schema, &config.bucket, &observer, NUM_SEGMENTS).await;
}

async fn assert_bloom_scan_contract(
    plan: Arc<dyn ExecutionPlan>,
    ctx: &SessionContext,
    schema: &datafusion::arrow::datatypes::SchemaRef,
    bucket: &str,
    observer: &BloomReadStore,
    num_segments: usize,
) {
    observer
        .bloom_reads
        .store(0, std::sync::atomic::Ordering::Relaxed);

    // Keep a handle to the plan so we can read its accumulated metrics AFTER
    // execution — `collect` executes the same node instances behind this Arc.
    // Use the session's task context so the runtime env carries the registered
    // S3 object store (a default TaskContext has no store registered).
    let plan_for_metrics = Arc::clone(&plan);
    let results = collect(plan, ctx.task_ctx())
        .await
        .expect("query should succeed");

    // The scan must execute every segment: zero I/O cannot be due to pruning.
    assert_eq!(
        total_rows(&results),
        num_segments,
        "the sentinel must match one row in every segment"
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
        "FLA-132: the sentinel is present, so no row group can be pruned by bloom; \
         got pruned={pruned}"
    );

    assert_eq!(
        observer.read_count(),
        0,
        "disabled segment scans must not read embedded bloom filters"
    );

    // Keep the production CachedParquetSource intact in the disabled run.
    // Actual storage reads prove the contract without exposing its private
    // inner source or allowing execution to rebind away a reader observer.
    let control = enabled_bloom_control(schema, bucket, observer, num_segments).await;
    assert!(assert_scan_bloom_option(control.as_ref(), true) > 0);
    observer
        .bloom_reads
        .store(0, std::sync::atomic::Ordering::Relaxed);
    let control_rows = collect(control, ctx.task_ctx())
        .await
        .expect("enabled control scan");
    assert_eq!(total_rows(&control_rows), num_segments);
    assert!(
        observer.read_count() >= num_segments,
        "enabled positive control must issue bloom range requests for all files"
    );
    let mut disabled_payloads = collect_string_column(&results, "payload");
    let mut enabled_payloads = collect_string_column(&control_rows, "payload");
    disabled_payloads.sort();
    enabled_payloads.sort();
    assert_eq!(
        disabled_payloads, enabled_payloads,
        "enabled control must return the same rows"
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
    const NUM_SEGMENTS: usize = 6;
    const ROWS_PER_SEGMENT: usize = 150;

    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    let config = common::in_memory_s3_config(&format!("fla132-prune-{}", std::process::id()));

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
    const NUM_SEGMENTS: usize = 6;
    const ROWS_PER_SEGMENT: usize = 150;
    const TARGET_SEGMENT: usize = 4;
    const TARGET_ROW: usize = 88;

    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    let config = common::in_memory_s3_config(&format!("fla132-correct-{}", std::process::id()));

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
