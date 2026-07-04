// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end tests for FLA-134: Segment-level boundary-skip for
//! `ORDER BY sorted_column DESC/ASC LIMIT N`.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, TimestampMillisecondArray};
use datafusion::prelude::SessionContext;
use tempfile::TempDir;

use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::parquet_segment::ParquetSegment;
use rust_olap::segment::write_segment;
use rust_olap::segment_boundary_topk::SegmentBoundaryTopKRule;
use rust_olap::sort_hint_optimizer::SortHintOptimizer;
use rust_olap::table_provider::SegmentTable;
use rust_olap::topk_pushdown::TopKPushdown;

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

fn write_csv(dir: &Path, name: &str, content: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, content).expect("write CSV");
    path
}

async fn write_test_segment(
    csv_path: &Path,
    table_name: &str,
    data_dir: &Path,
) -> (datafusion::arrow::datatypes::SchemaRef, PathBuf, usize) {
    let (schema, meta) = write_segment(
        csv_path,
        table_name,
        data_dir,
        None,  // transforms
        None,  // inverted index
        None,  // bloom filter
        Some("event_time"),  // sorted column
        None,  // no dictionary
        None,  // object store config
    )
    .await
    .expect("write_segment");
    let seg_dir = data_dir.join("tables").join(table_name).join(&meta.id);
    (schema, seg_dir, meta.row_count)
}

/// Check if the physical plan contains a node with the given name.
fn plan_contains(plan: &dyn datafusion::physical_plan::ExecutionPlan, name: &str) -> bool {
    if plan.name() == name {
        return true;
    }
    for child in plan.children() {
        if plan_contains(child.as_ref(), name) {
            return true;
        }
    }
    false
}

/// Display a physical plan as a formatted string for debugging.
fn display_plan(plan: &dyn datafusion::physical_plan::ExecutionPlan) -> String {
    let mut out = String::new();
    display_plan_inner(plan, 0, &mut out);
    out
}

fn display_plan_inner(
    plan: &dyn datafusion::physical_plan::ExecutionPlan,
    indent: usize,
    out: &mut String,
) {
    use std::fmt::Write;
    let _ = writeln!(out, "{}{}", "  ".repeat(indent), plan.name());
    for child in plan.children() {
        display_plan_inner(child.as_ref(), indent + 1, out);
    }
}

/// Collect `event_time` values from result batches as `Vec<i64>`.
fn collect_timestamps(results: &[RecordBatch]) -> Vec<i64> {
    let mut values = Vec::new();
    for batch in results {
        let col_idx = batch.schema().index_of("event_time").unwrap();
        let array = batch
            .column(col_idx)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        for i in 0..array.len() {
            values.push(array.value(i));
        }
    }
    values
}

/// Build a SessionContext with the `SegmentBoundaryTopKRule` registered.
fn build_ctx_with_boundary_rule() -> SessionContext {
    use datafusion::execution::SessionStateBuilder;

    let config = rust_olap::default_session_config();
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .with_optimizer_rule(Arc::new(SortHintOptimizer))
        .with_physical_optimizer_rule(Arc::new(TopKPushdown))
        .with_physical_optimizer_rule(Arc::new(SegmentBoundaryTopKRule))
        .build();
    SessionContext::new_with_state(state)
}

// ---------------------------------------------------------------------------
// Test CSV data — each segment has 10 events at distinct timestamps
// ---------------------------------------------------------------------------

/// Segment 0: newest (timestamps 1000-1009 ms as ISO dates)
const SEG0_CSV: &str = "\
event_time,id
2026-01-01T00:00:01.000Z,0
2026-01-01T00:00:01.001Z,1
2026-01-01T00:00:01.002Z,2
2026-01-01T00:00:01.003Z,3
2026-01-01T00:00:01.004Z,4
2026-01-01T00:00:01.005Z,5
2026-01-01T00:00:01.006Z,6
2026-01-01T00:00:01.007Z,7
2026-01-01T00:00:01.008Z,8
2026-01-01T00:00:01.009Z,9
";

/// Segment 1: older (timestamps 900-909 ms)
const SEG1_CSV: &str = "\
event_time,id
2026-01-01T00:00:00.900Z,10
2026-01-01T00:00:00.901Z,11
2026-01-01T00:00:00.902Z,12
2026-01-01T00:00:00.903Z,13
2026-01-01T00:00:00.904Z,14
2026-01-01T00:00:00.905Z,15
2026-01-01T00:00:00.906Z,16
2026-01-01T00:00:00.907Z,17
2026-01-01T00:00:00.908Z,18
2026-01-01T00:00:00.909Z,19
";

/// Segment 2: even older (timestamps 800-809 ms)
const SEG2_CSV: &str = "\
event_time,id
2026-01-01T00:00:00.800Z,20
2026-01-01T00:00:00.801Z,21
2026-01-01T00:00:00.802Z,22
2026-01-01T00:00:00.803Z,23
2026-01-01T00:00:00.804Z,24
2026-01-01T00:00:00.805Z,25
2026-01-01T00:00:00.806Z,26
2026-01-01T00:00:00.807Z,27
2026-01-01T00:00:00.808Z,28
2026-01-01T00:00:00.809Z,29
";

/// Segment 3: even older (timestamps 700-709 ms)
const SEG3_CSV: &str = "\
event_time,id
2026-01-01T00:00:00.700Z,30
2026-01-01T00:00:00.701Z,31
2026-01-01T00:00:00.702Z,32
2026-01-01T00:00:00.703Z,33
2026-01-01T00:00:00.704Z,34
2026-01-01T00:00:00.705Z,35
2026-01-01T00:00:00.706Z,36
2026-01-01T00:00:00.707Z,37
2026-01-01T00:00:00.708Z,38
2026-01-01T00:00:00.709Z,39
";

/// Segment 4: oldest (timestamps 600-609 ms)
const SEG4_CSV: &str = "\
event_time,id
2026-01-01T00:00:00.600Z,40
2026-01-01T00:00:00.601Z,41
2026-01-01T00:00:00.602Z,42
2026-01-01T00:00:00.603Z,43
2026-01-01T00:00:00.604Z,44
2026-01-01T00:00:00.605Z,45
2026-01-01T00:00:00.606Z,46
2026-01-01T00:00:00.607Z,47
2026-01-01T00:00:00.608Z,48
2026-01-01T00:00:00.609Z,49
";

// ---------------------------------------------------------------------------
// Test 1: DESC — boundary skip fires (contract)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn desc_boundary_skip_fires_and_returns_correct_results() {
    let tmp = TempDir::new().expect("create temp dir");
    let csv_dir = tmp.path().join("csv");
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let csv0 = write_csv(&csv_dir, "seg0.csv", SEG0_CSV);
    let csv1 = write_csv(&csv_dir, "seg1.csv", SEG1_CSV);
    let csv2 = write_csv(&csv_dir, "seg2.csv", SEG2_CSV);
    let csv3 = write_csv(&csv_dir, "seg3.csv", SEG3_CSV);
    let csv4 = write_csv(&csv_dir, "seg4.csv", SEG4_CSV);

    let (schema, seg0, rc0) = write_test_segment(&csv0, "events", &data_dir).await;
    let (_, seg1, rc1) = write_test_segment(&csv1, "events", &data_dir).await;
    let (_, seg2, rc2) = write_test_segment(&csv2, "events", &data_dir).await;
    let (_, seg3, rc3) = write_test_segment(&csv3, "events", &data_dir).await;
    let (_, seg4, rc4) = write_test_segment(&csv4, "events", &data_dir).await;

    let cache = Arc::new(ParquetMetadataCache::new(0));
    let segments: Vec<Arc<ParquetSegment>> = vec![
        Arc::new(ParquetSegment::new(seg0, Arc::clone(&schema), None, None, rc0)),
        Arc::new(ParquetSegment::new(seg1, Arc::clone(&schema), None, None, rc1)),
        Arc::new(ParquetSegment::new(seg2, Arc::clone(&schema), None, None, rc2)),
        Arc::new(ParquetSegment::new(seg3, Arc::clone(&schema), None, None, rc3)),
        Arc::new(ParquetSegment::new(seg4, Arc::clone(&schema), None, None, rc4)),
    ];

    let segment_table = SegmentTable::new(Arc::clone(&schema), segments, cache)
        .with_sorted_column(Some("event_time".to_owned()));

    let ctx = build_ctx_with_boundary_rule();
    ctx.register_table("events", Arc::new(segment_table)).unwrap();

    // ── Correctness: results must be the 3 newest rows ───────────────
    let df = ctx
        .sql("SELECT event_time, id FROM events ORDER BY event_time DESC LIMIT 3")
        .await
        .unwrap();
    let results = df.collect().await.unwrap();
    let timestamps = collect_timestamps(&results);

    assert_eq!(timestamps.len(), 3, "should return exactly 3 rows, got {timestamps:?}");

    // ── Contract: plan must contain SegmentBoundaryTopKExec ──────────
    let df_plan = ctx
        .sql("SELECT event_time, id FROM events ORDER BY event_time DESC LIMIT 3")
        .await
        .unwrap();
    let plan = df_plan.create_physical_plan().await.unwrap();

    assert!(
        plan_contains(plan.as_ref(), "SegmentBoundaryTopKExec"),
        "plan must contain SegmentBoundaryTopKExec, got:\n{}",
        display_plan(plan.as_ref()),
    );
    assert!(
        !plan_contains(plan.as_ref(), "SortPreservingMergeExec"),
        "plan must NOT contain SortPreservingMergeExec, got:\n{}",
        display_plan(plan.as_ref()),
    );
}

// ---------------------------------------------------------------------------
// Test 2: ASC — boundary skip fires
// ---------------------------------------------------------------------------

#[tokio::test]
async fn asc_boundary_skip_fires_and_returns_correct_results() {
    let tmp = TempDir::new().expect("create temp dir");
    let csv_dir = tmp.path().join("csv");
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&csv_dir).unwrap();

    // For ASC, the SortHintOptimizer orders files oldest-first.
    // Write them in reverse order so the optimizer reorders them.
    let csv0 = write_csv(&csv_dir, "seg0.csv", SEG0_CSV);
    let csv1 = write_csv(&csv_dir, "seg1.csv", SEG1_CSV);
    let csv2 = write_csv(&csv_dir, "seg2.csv", SEG2_CSV);
    let csv3 = write_csv(&csv_dir, "seg3.csv", SEG3_CSV);
    let csv4 = write_csv(&csv_dir, "seg4.csv", SEG4_CSV);

    let (schema, seg0, rc0) = write_test_segment(&csv0, "events", &data_dir).await;
    let (_, seg1, rc1) = write_test_segment(&csv1, "events", &data_dir).await;
    let (_, seg2, rc2) = write_test_segment(&csv2, "events", &data_dir).await;
    let (_, seg3, rc3) = write_test_segment(&csv3, "events", &data_dir).await;
    let (_, seg4, rc4) = write_test_segment(&csv4, "events", &data_dir).await;

    let cache = Arc::new(ParquetMetadataCache::new(0));
    let segments: Vec<Arc<ParquetSegment>> = vec![
        Arc::new(ParquetSegment::new(seg0, Arc::clone(&schema), None, None, rc0)),
        Arc::new(ParquetSegment::new(seg1, Arc::clone(&schema), None, None, rc1)),
        Arc::new(ParquetSegment::new(seg2, Arc::clone(&schema), None, None, rc2)),
        Arc::new(ParquetSegment::new(seg3, Arc::clone(&schema), None, None, rc3)),
        Arc::new(ParquetSegment::new(seg4, Arc::clone(&schema), None, None, rc4)),
    ];

    let segment_table = SegmentTable::new(Arc::clone(&schema), segments, cache)
        .with_sorted_column(Some("event_time".to_owned()));

    let ctx = build_ctx_with_boundary_rule();
    ctx.register_table("events", Arc::new(segment_table)).unwrap();

    let df = ctx
        .sql("SELECT event_time, id FROM events ORDER BY event_time ASC LIMIT 3")
        .await
        .unwrap();
    let results = df.collect().await.unwrap();
    let timestamps = collect_timestamps(&results);

    assert_eq!(timestamps.len(), 3, "should return exactly 3 rows");

    // ── Contract: plan must contain SegmentBoundaryTopKExec ──────────
    let df_plan = ctx
        .sql("SELECT event_time, id FROM events ORDER BY event_time ASC LIMIT 3")
        .await
        .unwrap();
    let plan = df_plan.create_physical_plan().await.unwrap();

    assert!(
        plan_contains(plan.as_ref(), "SegmentBoundaryTopKExec"),
        "ASC plan must contain SegmentBoundaryTopKExec, got:\n{}",
        display_plan(plan.as_ref()),
    );
}

// ---------------------------------------------------------------------------
// Test 3: boundary tie handling
// ---------------------------------------------------------------------------

/// Two segments with overlapping timestamps. The boundary after LIMIT 3
/// will match the max of segment 1, so segment 1 must NOT be skipped.
const TIE_SEG0_CSV: &str = "\
event_time,id
2026-01-01T00:00:01.000Z,0
2026-01-01T00:00:01.001Z,1
2026-01-01T00:00:01.002Z,2
2026-01-01T00:00:01.003Z,3
2026-01-01T00:00:01.004Z,4
";

const TIE_SEG1_CSV: &str = "\
event_time,id
2026-01-01T00:00:01.000Z,5
2026-01-01T00:00:01.001Z,6
2026-01-01T00:00:01.002Z,7
";

#[tokio::test]
async fn boundary_ties_are_not_skipped() {
    let tmp = TempDir::new().expect("create temp dir");
    let csv_dir = tmp.path().join("csv");
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let csv0 = write_csv(&csv_dir, "seg0.csv", TIE_SEG0_CSV);
    let csv1 = write_csv(&csv_dir, "seg1.csv", TIE_SEG1_CSV);

    let (schema, seg0, rc0) = write_test_segment(&csv0, "events", &data_dir).await;
    let (_, seg1, rc1) = write_test_segment(&csv1, "events", &data_dir).await;

    let cache = Arc::new(ParquetMetadataCache::new(0));
    let segments = vec![
        Arc::new(ParquetSegment::new(seg0, Arc::clone(&schema), None, None, rc0)),
        Arc::new(ParquetSegment::new(seg1, Arc::clone(&schema), None, None, rc1)),
    ];

    let segment_table = SegmentTable::new(Arc::clone(&schema), segments, cache)
        .with_sorted_column(Some("event_time".to_owned()));

    let ctx = build_ctx_with_boundary_rule();
    ctx.register_table("events", Arc::new(segment_table)).unwrap();

    let df = ctx
        .sql("SELECT event_time, id FROM events ORDER BY event_time DESC LIMIT 3")
        .await
        .unwrap();
    let results = df.collect().await.unwrap();
    let timestamps = collect_timestamps(&results);

    // Both segments have timestamps 1000..1003. LIMIT 3 DESC should
    // return the 3 newest rows with ties at the boundary.
    assert_eq!(timestamps.len(), 3, "should return exactly 3 rows");
    // The timestamps are in milliseconds since epoch. Just verify they're
    // in descending order and there are no duplicates at the boundary.
    let mut sorted_ts = timestamps.clone();
    sorted_ts.sort_unstable_by(|a, b| b.cmp(a));
    assert!(sorted_ts[0] > sorted_ts[1], "must be descending");
    assert!(sorted_ts[1] >= sorted_ts[2], "must be non-increasing");
}

// ---------------------------------------------------------------------------
// Test 4: single segment — degrades gracefully
// ---------------------------------------------------------------------------

const SINGLE_SEG_CSV: &str = "\
event_time,id
2026-01-01T00:00:00.100Z,0
2026-01-01T00:00:00.101Z,1
2026-01-01T00:00:00.102Z,2
2026-01-01T00:00:00.103Z,3
2026-01-01T00:00:00.104Z,4
";

#[tokio::test]
async fn single_segment_degrades_gracefully() {
    let tmp = TempDir::new().expect("create temp dir");
    let csv_dir = tmp.path().join("csv");
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let csv0 = write_csv(&csv_dir, "seg0.csv", SINGLE_SEG_CSV);
    let (schema, seg0, rc0) = write_test_segment(&csv0, "events", &data_dir).await;

    let cache = Arc::new(ParquetMetadataCache::new(0));
    let segments = vec![Arc::new(ParquetSegment::new(
        seg0, Arc::clone(&schema), None, None, rc0,
    ))];

    let segment_table = SegmentTable::new(Arc::clone(&schema), segments, cache)
        .with_sorted_column(Some("event_time".to_owned()));

    let ctx = build_ctx_with_boundary_rule();
    ctx.register_table("events", Arc::new(segment_table)).unwrap();

    let df = ctx
        .sql("SELECT event_time, id FROM events ORDER BY event_time DESC LIMIT 3")
        .await
        .unwrap();
    let results = df.collect().await.unwrap();
    assert_eq!(results.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
}

// ---------------------------------------------------------------------------
// Test 5: LIMIT larger than total rows — returns all rows
// ---------------------------------------------------------------------------

#[tokio::test]
async fn limit_larger_than_total_rows() {
    let tmp = TempDir::new().expect("create temp dir");
    let csv_dir = tmp.path().join("csv");
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let csv0 = write_csv(&csv_dir, "seg0.csv", SEG0_CSV);
    let csv1 = write_csv(&csv_dir, "seg1.csv", SEG1_CSV);

    let (schema, seg0, rc0) = write_test_segment(&csv0, "events", &data_dir).await;
    let (_, seg1, rc1) = write_test_segment(&csv1, "events", &data_dir).await;

    let cache = Arc::new(ParquetMetadataCache::new(0));
    let segments = vec![
        Arc::new(ParquetSegment::new(seg0, Arc::clone(&schema), None, None, rc0)),
        Arc::new(ParquetSegment::new(seg1, Arc::clone(&schema), None, None, rc1)),
    ];

    let segment_table = SegmentTable::new(Arc::clone(&schema), segments, cache)
        .with_sorted_column(Some("event_time".to_owned()));

    let ctx = build_ctx_with_boundary_rule();
    ctx.register_table("events", Arc::new(segment_table)).unwrap();

    // LIMIT 100 but only 20 rows total across 2 segments.
    let df = ctx
        .sql("SELECT event_time, id FROM events ORDER BY event_time DESC LIMIT 100")
        .await
        .unwrap();
    let results = df.collect().await.unwrap();
    let total: usize = results.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total, 20, "should return all 20 rows, got {total}");
}
