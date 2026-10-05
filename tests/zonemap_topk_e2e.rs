// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end contract test for zone-map top-N segment pruning (FLA-135).
//!
//! `ORDER BY <col> LIMIT n` over many segments should scan only the segments a
//! zone map (min/max + valid row count) proves can hold a top-`n` row. This is
//! the general, sound replacement for the three reverted query-shape hacks
//! (FLA-126 / 131 / 134) and is the direct analogue of Pinot's
//! `MinMaxValueBasedSelectionOrderByCombineOperator`.
//!
//! Per CLAUDE.md ("Correct results alone do not prove an index feature works"):
//! every assertion here compares the SAME query run **with** the pruning rule
//! against the SAME query run **without** it. The correctness asserts (results
//! identical) would pass either way; the *partition-count* asserts fail unless
//! the rule actually removes segment files from the scan — so this test cannot
//! pass by accident on a build where the rule is a no-op.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::arrow::array::{Array, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::*;

use rust_olap::parquet_segment::ParquetSegment;
use rust_olap::segment::write_segment;
use rust_olap::table_provider::SegmentTable;
use rust_olap::topk_pushdown::TopKPushdown;
use rust_olap::zonemap_prune::ZoneMapRegistry;
use rust_olap::zonemap_topk::ZoneMapTopKPrune;

const TABLE: &str = "events";
const SEGMENTS: usize = 4;
const ROWS_PER_SEGMENT: i64 = 10;

/// Write `SEGMENTS` segments with disjoint, ordered `ts` ranges. Segment `i`
/// owns `ts ∈ [i*1000, i*1000 + ROWS_PER_SEGMENT)` — so a top-N over `ts` is
/// covered by the newest segment(s) alone and the rest are provably displaced.
async fn build_disjoint_segments(
    data_dir: &Path,
    csv_dir: &Path,
) -> (SchemaRef, Vec<Arc<ParquetSegment>>) {
    let mut segments = Vec::new();
    let mut schema_ref: Option<SchemaRef> = None;
    for seg in 0..SEGMENTS {
        let mut csv = String::from("ts,city\n");
        for row in 0..ROWS_PER_SEGMENT {
            let ts = seg as i64 * 1000 + row;
            writeln!(csv, "{ts},c{seg}_{row}").expect("write to String");
        }
        let csv_path = csv_dir.join(format!("seg{seg}.csv"));
        std::fs::write(&csv_path, csv).expect("write csv");

        let (schema, meta) = write_segment(
            &csv_path, TABLE, data_dir, None, None, None, None, None, None,
        )
        .await
        .expect("write_segment should succeed");

        let seg_dir: PathBuf = data_dir.join("tables").join(TABLE).join(&meta.id);
        segments.push(Arc::new(ParquetSegment::new(
            seg_dir,
            Arc::clone(&schema),
            None,
            None,
            meta.row_count,
        )));
        schema_ref = Some(schema);
    }
    (schema_ref.expect("at least one segment"), segments)
}

/// Build a `SessionContext` that registers `TABLE` as a `SegmentTable`. When
/// `prune` is true, the zone-map registry is threaded into the scan path and the
/// `ZoneMapTopKPrune` rule is registered over the same registry — exactly the
/// wiring `read_replica::build_engine` and `main.rs` use.
fn build_ctx(schema: SchemaRef, segments: Vec<Arc<ParquetSegment>>, prune: bool) -> SessionContext {
    let cache = Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0));

    let mut builder = SessionStateBuilder::new()
        .with_default_features()
        .with_physical_optimizer_rule(Arc::new(TopKPushdown));

    let mut table = SegmentTable::new(schema, segments, cache);
    if prune {
        let registry = Arc::new(ZoneMapRegistry::new());
        table = table.with_zone_map_registry(Some(Arc::clone(&registry)));
        builder = builder.with_physical_optimizer_rule(Arc::new(ZoneMapTopKPrune::new(registry)));
    }

    let ctx = SessionContext::new_with_state(builder.build());
    ctx.register_table(TABLE, Arc::new(table)).unwrap();
    ctx
}

/// Count file partitions in the scan node (each surviving segment file = one).
fn count_scan_partitions(plan: &dyn ExecutionPlan) -> Option<usize> {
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

/// Flatten the `ts` column across result batches in row order.
fn ts_values(results: &[RecordBatch]) -> Vec<i64> {
    let mut out = Vec::new();
    for batch in results {
        let idx = batch.schema().index_of("ts").expect("ts column");
        let arr = batch
            .column(idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("ts is Int64");
        for i in 0..arr.len() {
            out.push(arr.value(i));
        }
    }
    out
}

async fn scan_partitions_for(ctx: &SessionContext, sql: &str) -> usize {
    let plan = ctx
        .sql(sql)
        .await
        .expect("SQL should parse")
        .create_physical_plan()
        .await
        .expect("physical plan");
    count_scan_partitions(plan.as_ref()).expect("DataSourceExec scan node in plan")
}

async fn run(ctx: &SessionContext, sql: &str) -> Vec<RecordBatch> {
    ctx.sql(sql)
        .await
        .expect("SQL should parse")
        .collect()
        .await
        .expect("query should succeed")
}

/// DESC top-N: the newest segment alone covers `LIMIT 3`, so the rule prunes the
/// other three — and the results are unchanged vs. the no-rule build.
#[tokio::test]
async fn desc_limit_prunes_to_newest_segment() {
    let tmp = tempfile::TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let (schema, segments) = build_disjoint_segments(&data_dir, &csv_dir).await;

    let ctx_prune = build_ctx(Arc::clone(&schema), segments.clone(), true);
    let ctx_plain = build_ctx(schema, segments, false);

    let sql = "SELECT ts, city FROM events ORDER BY ts DESC LIMIT 3";

    // Control: without the rule, every segment is scanned.
    let plain_parts = scan_partitions_for(&ctx_plain, sql).await;
    assert_eq!(
        plain_parts, SEGMENTS,
        "without ZoneMapTopKPrune all {SEGMENTS} segments must be scanned (control)"
    );

    // With the rule, only the newest segment survives.
    let pruned_parts = scan_partitions_for(&ctx_prune, sql).await;
    assert_eq!(
        pruned_parts, 1,
        "zone-map top-N pruning must scan exactly 1 segment for DESC LIMIT 3, got {pruned_parts}"
    );

    // Results must be identical to the un-pruned build (top 3 = ts 3009,3008,3007).
    let pruned = ts_values(&run(&ctx_prune, sql).await);
    let plain = ts_values(&run(&ctx_plain, sql).await);
    assert_eq!(pruned, vec![3009, 3008, 3007], "top-3 DESC must be exact");
    assert_eq!(pruned, plain, "pruning must not change results");
}

/// ASC top-N is symmetric: the oldest segment covers `LIMIT 3`.
#[tokio::test]
async fn asc_limit_prunes_to_oldest_segment() {
    let tmp = tempfile::TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let (schema, segments) = build_disjoint_segments(&data_dir, &csv_dir).await;
    let ctx_prune = build_ctx(Arc::clone(&schema), segments.clone(), true);
    let ctx_plain = build_ctx(schema, segments, false);

    let sql = "SELECT ts, city FROM events ORDER BY ts ASC LIMIT 3";

    assert_eq!(scan_partitions_for(&ctx_plain, sql).await, SEGMENTS);
    assert_eq!(
        scan_partitions_for(&ctx_prune, sql).await,
        1,
        "ASC LIMIT 3 must prune to the oldest segment only"
    );

    let pruned = ts_values(&run(&ctx_prune, sql).await);
    assert_eq!(pruned, vec![0, 1, 2], "top-3 ASC must be exact");
    assert_eq!(pruned, ts_values(&run(&ctx_plain, sql).await));
}

/// A `LIMIT` larger than one segment keeps exactly as many segments as the math
/// requires (2 of 4 for `LIMIT 15` over 10-row segments) — never over-prunes.
#[tokio::test]
async fn limit_spanning_two_segments_keeps_two() {
    let tmp = tempfile::TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let (schema, segments) = build_disjoint_segments(&data_dir, &csv_dir).await;
    let ctx_prune = build_ctx(Arc::clone(&schema), segments.clone(), true);
    let ctx_plain = build_ctx(schema, segments, false);

    let sql = "SELECT ts, city FROM events ORDER BY ts DESC LIMIT 15";

    assert_eq!(scan_partitions_for(&ctx_plain, sql).await, SEGMENTS);
    assert_eq!(
        scan_partitions_for(&ctx_prune, sql).await,
        2,
        "DESC LIMIT 15 over 10-row segments must keep exactly 2 segments"
    );

    let pruned = ts_values(&run(&ctx_prune, sql).await);
    // Newest segment (ts 3000..=3009, all 10) then the next segment's top 5
    // (ts 2009..=2005) — disjoint ranges 1000 apart, 10 rows each.
    let mut expected: Vec<i64> = (3000..=3009).rev().collect();
    expected.extend((2005..=2009).rev());
    assert_eq!(pruned, expected, "top-15 DESC must be exact");
    assert_eq!(pruned, ts_values(&run(&ctx_plain, sql).await));
}

/// A `WHERE` predicate leaves a `FilterExec` between the sort and the scan, so
/// the stored row count is only an upper bound — the rule MUST bail and keep
/// every (stats-surviving) segment rather than prune on unreliable counts.
#[tokio::test]
async fn predicate_disables_topk_pruning() {
    let tmp = tempfile::TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let (schema, segments) = build_disjoint_segments(&data_dir, &csv_dir).await;
    let ctx_prune = build_ctx(Arc::clone(&schema), segments, true);

    // `city LIKE` touches all segments (no stats pruning), so if the top-N rule
    // wrongly fired it would drop segments; it must not. All 4 survive.
    let sql = "SELECT ts, city FROM events WHERE city LIKE 'c%' ORDER BY ts DESC LIMIT 3";
    assert_eq!(
        scan_partitions_for(&ctx_prune, sql).await,
        SEGMENTS,
        "a row-reducing predicate must disable zone-map top-N pruning"
    );
}
