// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end tests for the upsert (primary-key deduplication) feature.
//!
//! These tests exercise the full upsert stack without Kafka — they test the
//! upsert machinery (`MutableSegment` + bitmap filtering + catalog mutual
//! exclusion) through direct API calls.
//!
//! Nothing is mocked. Every test uses real `MutableSegment` instances, real
//! bitmap filtering, real Parquet files, and real catalog persistence.

use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::*;
use tempfile::TempDir;

use rust_olap::bitmap_registry;
use rust_olap::catalog::Catalog;
use rust_olap::ingestion::flush::flush_batches;
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::schema_provider::OlapSchema;
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use rust_olap::upsert::manager::PartitionUpsertManager;
use rust_olap::upsert::{UpsertConfig, UpsertMode};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Schema for upsert tests: (id: Int64, name: Utf8, value: Int64).
fn upsert_test_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

/// Build a `RecordBatch` with the upsert test schema.
fn make_batch(ids: &[i64], names: &[&str], values: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        upsert_test_schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
            Arc::new(Int64Array::from(values.to_vec())),
        ],
    )
    .expect("failed to create test RecordBatch")
}

/// Extract all (id, name, value) tuples from a list of record batches,
/// sorted by id for deterministic comparison.
fn extract_rows(batches: &[RecordBatch]) -> Vec<(i64, String, i64)> {
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id column should be Int64Array");
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("name column should be StringArray");
        let vals = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("value column should be Int64Array");

        for i in 0..batch.num_rows() {
            rows.push((ids.value(i), names.value(i).to_owned(), vals.value(i)));
        }
    }
    rows.sort_by_key(|r| r.0);
    rows
}

/// Compute an xxhash64 of the PK column value(s) for a single row in a batch.
///
/// Mirrors the hashing logic from `PartitionUpsertManager::hash_primary_key`
/// but operates on a single Int64 PK column (sufficient for our tests).
/// Uses the same byte layout: raw little-endian bytes of the Int64 value.
fn hash_int64_pk(batch: &RecordBatch, pk_column: &str, row: usize) -> u64 {
    let col_idx = batch
        .schema()
        .index_of(pk_column)
        .expect("PK column should exist");
    let array = batch
        .column(col_idx)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("PK column should be Int64Array");
    let bytes = array.value(row).to_le_bytes();
    xxhash_rust::xxh64::xxh64(&bytes, 0)
}

/// Write a `RoaringBitmap` to `valid_docs.bitmap` inside the given directory.
fn write_validity_bitmap(dir: &std::path::Path, bitmap: &roaring::RoaringBitmap) {
    let bitmap_path = dir.join("valid_docs.bitmap");
    let file = std::fs::File::create(&bitmap_path).expect("should create bitmap file");
    let mut writer = std::io::BufWriter::new(file);
    bitmap
        .serialize_into(&mut writer)
        .expect("should serialize bitmap");
}

/// Read all `RecordBatch`es from a Parquet file at the given path.
fn read_parquet_batches(parquet_path: &std::path::Path) -> Vec<RecordBatch> {
    let file = std::fs::File::open(parquet_path).expect("should open parquet");
    let reader =
        datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .expect("should create reader builder")
            .build()
            .expect("should build reader");

    reader.map(|r| r.expect("should read batch")).collect()
}

/// Schema with both OLAP dimensions (for star-tree) and a PK column (for upsert).
fn dual_purpose_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("country", DataType::Utf8, true),
        Field::new("city", DataType::Utf8, true),
        Field::new("revenue", DataType::Int64, false),
    ]))
}

fn dual_purpose_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
        metric_aggregations: vec![MetricAggregation {
            column: "revenue".to_owned(),
            functions: vec![AggregationFunction::Sum, AggregationFunction::Count],
        }],
        max_leaf_records: 10,
    }
}

fn dual_purpose_upsert_config() -> UpsertConfig {
    UpsertConfig {
        mode: UpsertMode::Full,
        primary_key_columns: vec!["id".to_owned()],
        comparison_column: None,
        max_entries: None,
    }
}

// ---------------------------------------------------------------------------
// Test 1: Basic upsert dedup within mutable segment
// ---------------------------------------------------------------------------

/// Create a `MutableSegment` with upsert enabled, append two batches where the
/// second batch contains a row with the same PK as a row in the first batch.
/// After manually invalidating the old row (simulating what the
/// `PartitionUpsertManager` does), the snapshot should show only the valid rows.
#[test]
fn basic_upsert_dedup_within_mutable_segment() {
    let schema = upsert_test_schema();
    let seg = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0);

    // Append batch 1: (id=1, name="alice", value=100), (id=2, name="bob", value=200).
    let batch1 = make_batch(&[1, 2], &["alice", "bob"], &[100, 200]);
    let start_row_0 = seg
        .append(batch1.clone(), 10)
        .expect("append batch 1 should succeed");
    assert_eq!(start_row_0, 0, "first batch starts at row 0");

    // Track PKs: hash row 0 (id=1) and row 1 (id=2).
    let pk_hash_id1 = hash_int64_pk(&batch1, "id", 0);
    let pk_hash_id2 = hash_int64_pk(&batch1, "id", 1);
    assert_ne!(
        pk_hash_id1, pk_hash_id2,
        "different PKs should have different hashes"
    );

    // Append batch 2: (id=1, name="alice_updated", value=300) — same PK as row 0.
    let batch2 = make_batch(&[1], &["alice_updated"], &[300]);
    let start_row_1 = seg
        .append(batch2.clone(), 20)
        .expect("append batch 2 should succeed");
    assert_eq!(start_row_1, 2, "second batch starts at row 2");

    // Detect PK collision: hash row 0 of batch 2 matches hash of row 0 of batch 1.
    let pk_hash_updated = hash_int64_pk(&batch2, "id", 0);
    assert_eq!(
        pk_hash_id1, pk_hash_updated,
        "same PK (id=1) should produce the same hash"
    );

    // Invalidate the old row (row 0 in batch 1) — simulating what the
    // PartitionUpsertManager does when it detects a collision.
    seg.invalidate_row(start_row_0)
        .expect("invalidate should succeed");

    // Verify: segment has 3 physical rows but only 2 are valid.
    assert_eq!(seg.num_rows(), 3, "physical row count should be 3");

    let snap = seg.snapshot().expect("snapshot should succeed");
    let rows = extract_rows(&snap);

    assert_eq!(rows.len(), 2, "snapshot should contain only 2 valid rows");

    // The old (id=1, value=100) should be filtered out.
    // Remaining: (id=1, "alice_updated", 300) and (id=2, "bob", 200).
    assert_eq!(
        rows,
        vec![
            (1, "alice_updated".to_owned(), 300),
            (2, "bob".to_owned(), 200),
        ],
        "snapshot should contain the updated id=1 row and the unchanged id=2 row"
    );
}

// ---------------------------------------------------------------------------
// Test 2: Upsert dedup across freeze boundary
// ---------------------------------------------------------------------------

/// Create an upsert `MutableSegment`, append rows, invalidate one, then freeze.
/// Verify that the frozen batches contain only valid rows and that the segment
/// resets correctly for new data.
#[test]
fn upsert_dedup_across_freeze_boundary() {
    let schema = upsert_test_schema();
    let seg = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0);

    // Append (id=1, value=100), (id=2, value=200).
    let batch1 = make_batch(&[1, 2], &["alice", "bob"], &[100, 200]);
    seg.append(batch1.clone(), 10)
        .expect("append should succeed");

    // Track PKs.
    let _pk1 = hash_int64_pk(&batch1, "id", 0);
    let _pk2 = hash_int64_pk(&batch1, "id", 1);

    // Append (id=1, value=300) — upsert collision.
    let batch2 = make_batch(&[1], &["alice_updated"], &[300]);
    seg.append(batch2, 20).expect("append should succeed");

    // Invalidate old row 0 (id=1, value=100).
    seg.invalidate_row(0).expect("invalidate should succeed");

    // Verify pre-freeze snapshot.
    let snap = seg.snapshot().expect("snapshot should succeed");
    let pre_freeze_rows = extract_rows(&snap);
    assert_eq!(
        pre_freeze_rows.len(),
        2,
        "pre-freeze snapshot should have 2 valid rows"
    );

    // Freeze the segment — should return only valid rows.
    let (frozen, offset) = seg.freeze().expect("freeze should succeed");
    assert_eq!(
        offset, 20,
        "frozen offset should be the last appended offset"
    );

    let frozen_rows = extract_rows(&frozen);
    assert_eq!(
        frozen_rows.len(),
        2,
        "frozen batches should contain only 2 valid rows"
    );
    assert_eq!(
        frozen_rows,
        vec![
            (1, "alice_updated".to_owned(), 300),
            (2, "bob".to_owned(), 200),
        ],
        "frozen batches should contain the updated rows"
    );

    // After freeze, segment should be empty and ready for new data.
    assert_eq!(seg.num_rows(), 0, "row count should be 0 after freeze");

    let snap_after = seg.snapshot().expect("snapshot should succeed");
    assert!(
        snap_after.is_empty(),
        "snapshot after freeze should be empty"
    );

    // Verify the segment can accept new data after freeze.
    let batch3 = make_batch(&[3], &["charlie"], &[400]);
    let start = seg
        .append(batch3, 30)
        .expect("post-freeze append should succeed");
    assert_eq!(start, 0, "new data after freeze should start at row 0");
    assert_eq!(seg.num_rows(), 1);

    let snap_new = seg.snapshot().expect("snapshot should succeed");
    let new_rows = extract_rows(&snap_new);
    assert_eq!(new_rows.len(), 1);
    assert_eq!(new_rows[0], (3, "charlie".to_owned(), 400));
}

// ---------------------------------------------------------------------------
// Test 3: Star-tree and upsert mutual exclusion
// ---------------------------------------------------------------------------

/// Verify that the catalog enforces mutual exclusion between star-tree index
/// and upsert configuration on the same table.
#[test]
fn star_tree_and_upsert_mutual_exclusion() {
    let tmp = TempDir::new().expect("should create temp dir");
    let mut catalog = Catalog::load(tmp.path()).expect("should load catalog");

    let schema = dual_purpose_schema();
    let star_tree = dual_purpose_star_tree_config();
    let upsert = dual_purpose_upsert_config();

    // Case 1: Attempt to create a table with both configs at creation time.
    let result = catalog.create_table_with_config(
        "both",
        Arc::clone(&schema),
        Some(star_tree.clone()),
        Some(upsert.clone()),
    );
    assert!(
        result.is_err(),
        "creating a table with both star-tree and upsert should fail"
    );
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("cannot have both star-tree index and upsert config"),
        "error should mention incompatibility, got: {err}"
    );

    // Case 2: Create a table with upsert, then try to set star-tree.
    catalog
        .create_table_with_config(
            "upsert_table",
            Arc::clone(&schema),
            None,
            Some(upsert.clone()),
        )
        .expect("should create upsert table");

    let result = catalog.set_star_tree_config("upsert_table", star_tree.clone());
    assert!(
        result.is_err(),
        "setting star-tree on an upsert table should fail"
    );
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("mutually exclusive"),
        "error should mention mutual exclusion, got: {err}"
    );

    // Case 3: Create a table with star-tree, then try to set upsert.
    catalog
        .create_table_with_config(
            "star_tree_table",
            Arc::clone(&schema),
            Some(star_tree),
            None,
        )
        .expect("should create star-tree table");

    let result = catalog.set_upsert_config("star_tree_table", upsert);
    assert!(
        result.is_err(),
        "setting upsert on a star-tree table should fail"
    );
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("mutually exclusive"),
        "error should mention mutual exclusion, got: {err}"
    );
}

// ---------------------------------------------------------------------------
// Test 4: Append-only table unaffected by upsert machinery
// ---------------------------------------------------------------------------

/// Create a regular (non-upsert) `MutableSegment` and verify that all rows are
/// returned, `is_upsert()` returns false, and `invalidate_row()` is a no-op.
#[test]
fn append_only_table_unaffected() {
    let schema = upsert_test_schema();
    let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

    // Verify is_upsert() returns false.
    assert!(
        !seg.is_upsert(),
        "append-only segment should not report is_upsert"
    );

    // Append rows.
    let batch1 = make_batch(&[1, 2], &["alice", "bob"], &[100, 200]);
    seg.append(batch1, 10).expect("append should succeed");

    let batch2 = make_batch(&[3], &["charlie"], &[300]);
    seg.append(batch2, 20).expect("append should succeed");

    // Snapshot should return ALL rows — no bitmap filtering.
    let snap = seg.snapshot().expect("snapshot should succeed");
    let rows = extract_rows(&snap);
    assert_eq!(
        rows.len(),
        3,
        "append-only snapshot should return all 3 rows"
    );
    assert_eq!(
        rows,
        vec![
            (1, "alice".to_owned(), 100),
            (2, "bob".to_owned(), 200),
            (3, "charlie".to_owned(), 300),
        ],
    );

    // invalidate_row() should be a no-op (not an error) for non-upsert segments.
    seg.invalidate_row(0)
        .expect("invalidate_row should succeed (no-op) on append-only segment");
    seg.invalidate_row(1)
        .expect("invalidate_row should succeed (no-op) on append-only segment");

    // Snapshot should still return all rows — invalidate was a no-op.
    let snap_after = seg.snapshot().expect("snapshot should succeed");
    let rows_after = extract_rows(&snap_after);
    assert_eq!(
        rows_after.len(),
        3,
        "append-only snapshot should still return all rows after invalidate_row"
    );

    // Freeze should also return all rows.
    let (frozen, offset) = seg.freeze().expect("freeze should succeed");
    assert_eq!(offset, 20);
    let frozen_rows = extract_rows(&frozen);
    assert_eq!(
        frozen_rows.len(),
        3,
        "append-only freeze should return all rows"
    );
}

// ---------------------------------------------------------------------------
// Test 5: Overlapping PK segments — flush, bitmap, and data verification
// ---------------------------------------------------------------------------

/// Write two Parquet segments with overlapping PKs through `flush_batches`,
/// then write a validity bitmap to the older segment (simulating what the
/// upsert manager does to mark superseded rows as invalid). Verify that:
/// - Both segments are written correctly
/// - The validity bitmap correctly filters out invalidated rows
/// - Reading the newer segment shows the updated values
///
/// This exercises the same Parquet + bitmap mechanics that
/// `PartitionUpsertManager::rebuild_from_segments` depends on.
#[tokio::test]
async fn overlapping_pk_segments_with_bitmap_filtering() {
    use roaring::RoaringBitmap;
    use rust_olap::segment_query::filter_batches_by_bitmap;

    let tmp = TempDir::new().expect("should create temp dir");
    let data_dir = tmp.path();
    let schema = upsert_test_schema();

    // Segment 1 (older): (id=1, value=100), (id=2, value=200), (id=3, value=300).
    let batch1 = make_batch(&[1, 2, 3], &["alice", "bob", "charlie"], &[100, 200, 300]);
    let meta1 = flush_batches(
        vec![batch1],
        "profiles",
        data_dir,
        Arc::clone(&schema),
        None,
        None,
        None,
        None,
        None,
        None,
        0,
        0,
        None,
    )
    .await
    .expect("flush should succeed")
    .expect("should return Some for non-empty batch");

    // Segment 2 (newer): (id=1, value=999), (id=4, value=400) — id=1 overwrites.
    let batch2 = make_batch(&[1, 4], &["alice_updated", "dave"], &[999, 400]);
    let meta2 = flush_batches(
        vec![batch2],
        "profiles",
        data_dir,
        Arc::clone(&schema),
        None,
        None,
        None,
        None,
        None,
        None,
        0,
        1,
        None,
    )
    .await
    .expect("flush should succeed")
    .expect("should return Some for non-empty batch");

    assert_eq!(meta1.row_count, 3, "segment 1 should have 3 rows");
    assert_eq!(meta2.row_count, 2, "segment 2 should have 2 rows");

    // Simulate what the upsert manager does on rebuild: write a validity
    // bitmap to the older segment marking id=1 (row 0) as invalidated.
    let seg1_dir = data_dir.join("tables").join("profiles").join(&meta1.id);
    let mut bitmap = RoaringBitmap::new();
    bitmap.insert(1); // row 1 (id=2) is valid
    bitmap.insert(2); // row 2 (id=3) is valid
    // Row 0 (id=1) is NOT in the bitmap — it's been superseded.
    write_validity_bitmap(&seg1_dir, &bitmap);

    // Read segment 1 and apply bitmap filter.
    let seg1_batches = read_parquet_batches(&seg1_dir.join("data.parquet"));
    let filtered = filter_batches_by_bitmap(&seg1_batches, &bitmap).expect("filter should succeed");
    let seg1_rows = extract_rows(&filtered);

    assert_eq!(seg1_rows.len(), 2, "segment 1 should have 2 valid rows");
    assert_eq!(
        seg1_rows,
        vec![(2, "bob".to_owned(), 200), (3, "charlie".to_owned(), 300)],
        "segment 1 should only contain id=2 and id=3 (id=1 was superseded)"
    );

    // Read segment 2 — no bitmap, all rows are valid.
    let seg2_dir = data_dir.join("tables").join("profiles").join(&meta2.id);
    let seg2_rows = extract_rows(&read_parquet_batches(&seg2_dir.join("data.parquet")));

    assert_eq!(seg2_rows.len(), 2, "segment 2 should have 2 rows");
    assert_eq!(
        seg2_rows,
        vec![
            (1, "alice_updated".to_owned(), 999),
            (4, "dave".to_owned(), 400)
        ],
        "segment 2 should contain the newer id=1 and the new id=4"
    );

    // Combined valid view across both segments should show 4 unique PKs.
    let mut combined = seg1_rows;
    combined.extend(seg2_rows);
    combined.sort_by_key(|r| r.0);

    assert_eq!(combined.len(), 4, "combined view should have 4 unique PKs");
    assert_eq!(
        combined,
        vec![
            (1, "alice_updated".to_owned(), 999),
            (2, "bob".to_owned(), 200),
            (3, "charlie".to_owned(), 300),
            (4, "dave".to_owned(), 400),
        ],
        "combined valid view should show the newest version of every PK"
    );
}

// ---------------------------------------------------------------------------
// Test 5b: Verify PK hash consistency across batches
// ---------------------------------------------------------------------------

/// Verify that the same PK value produces the same hash regardless of which
/// batch it appears in. This is the foundational invariant that makes PK
/// collision detection work across appends.
#[test]
fn pk_hash_consistency_across_batches() {
    let batch1 = make_batch(&[42, 99], &["a", "b"], &[1, 2]);
    let batch2 = make_batch(&[42], &["c"], &[3]);
    let batch3 = make_batch(&[99, 42], &["d", "e"], &[4, 5]);

    // Same PK value (42) should hash the same regardless of batch or position.
    let h1 = hash_int64_pk(&batch1, "id", 0);
    let h2 = hash_int64_pk(&batch2, "id", 0);
    let h3 = hash_int64_pk(&batch3, "id", 1);

    assert_eq!(
        h1, h2,
        "id=42 should hash the same across batch1 and batch2"
    );
    assert_eq!(
        h1, h3,
        "id=42 should hash the same across batch1 and batch3"
    );

    // Different PK values should hash differently.
    let h_99_a = hash_int64_pk(&batch1, "id", 1);
    let h_99_b = hash_int64_pk(&batch3, "id", 0);

    assert_eq!(h_99_a, h_99_b, "id=99 should hash the same across batches");
    assert_ne!(h1, h_99_a, "id=42 and id=99 should hash differently");
}

// ---------------------------------------------------------------------------
// Test 5c: Multiple invalidations within same mutable segment
// ---------------------------------------------------------------------------

/// Verify that multiple upserts on the same PK within the same mutable segment
/// correctly invalidate all prior versions, leaving only the latest.
#[test]
fn multiple_upserts_on_same_pk() {
    let schema = upsert_test_schema();
    let seg = MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0);

    // First version: id=1, value=100.
    let batch1 = make_batch(&[1], &["v1"], &[100]);
    let start0 = seg.append(batch1, 1).expect("append should succeed");
    assert_eq!(start0, 0);

    // Second version: id=1, value=200 (supersedes first).
    let batch2 = make_batch(&[1], &["v2"], &[200]);
    let start1 = seg.append(batch2, 2).expect("append should succeed");
    assert_eq!(start1, 1);
    seg.invalidate_row(0).expect("invalidate row 0");

    // Third version: id=1, value=300 (supersedes second).
    let batch3 = make_batch(&[1], &["v3"], &[300]);
    let start2 = seg.append(batch3, 3).expect("append should succeed");
    assert_eq!(start2, 2);
    seg.invalidate_row(1).expect("invalidate row 1");

    // Physical row count is 3, but only 1 is valid.
    assert_eq!(seg.num_rows(), 3);

    let snap = seg.snapshot().expect("snapshot should succeed");
    let rows = extract_rows(&snap);
    assert_eq!(rows.len(), 1, "only the latest version should be visible");
    assert_eq!(
        rows[0],
        (1, "v3".to_owned(), 300),
        "the latest version (v3) should be the visible one"
    );
}

// ---------------------------------------------------------------------------
// Test: Upsert catalog persistence round-trip
// ---------------------------------------------------------------------------

/// Create a table with upsert config, save the catalog, reload, and verify
/// the upsert config persists correctly.
#[test]
fn upsert_config_persists_across_catalog_reload() {
    let tmp = TempDir::new().expect("should create temp dir");
    let data_dir = tmp.path();

    let schema = upsert_test_schema();
    let config = UpsertConfig {
        mode: UpsertMode::Full,
        primary_key_columns: vec!["id".to_owned()],
        comparison_column: None,
        max_entries: None,
    };

    // Create a catalog, add a table with upsert config, and save.
    {
        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table_with_config("profiles", Arc::clone(&schema), None, Some(config.clone()))
            .expect("should create upsert table");
        catalog.save().expect("should save");
    }

    // Reload the catalog from disk and verify.
    let reloaded = Catalog::load(data_dir).expect("should reload");
    let table = reloaded
        .get_table("profiles")
        .expect("table should exist after reload");

    assert_eq!(
        table.upsert_config(),
        Some(&config),
        "upsert config should persist across catalog save/reload"
    );
    assert!(
        table.star_tree_config().is_none(),
        "star-tree config should be None for an upsert table"
    );
}

// ---------------------------------------------------------------------------
// Test: BitmapRegistry invalidation across segments (full E2E)
// ---------------------------------------------------------------------------

/// Exercise the full upsert invalidation path through the `BitmapRegistry`:
/// ingest batch 1, flush to an immutable Parquet segment, register the bitmap
/// in the registry, use the `PartitionUpsertManager` to detect a PK collision
/// from batch 2, flip the bitmap bit in the registry, flush batch 2, then
/// verify that:
///   (a) reading both segments with bitmaps sourced from the registry (not
///       disk) produces the correct non-invalidated rows, and
///   (b) a `SELECT COUNT(*)` through the full DataFusion pipeline (which
///       routes through `SegmentQueryPlanner` with the bitmap registry
///       attached) returns the correct count.
///
/// No `valid_docs.bitmap` file is written to disk — the in-memory registry
/// is the sole source of truth.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bitmap_registry_invalidation_across_segments() {
    use rust_olap::segment_query::filter_batches_by_bitmap;

    let tmp = TempDir::new().expect("should create temp dir");
    let data_dir = tmp.path();
    let schema = upsert_test_schema();
    let table_name = "bm_upsert";

    // ── Step 1: Create catalog with an upsert-enabled table ──────────
    let catalog = Arc::new(RwLock::new(
        Catalog::load(data_dir).expect("should load catalog"),
    ));
    {
        let mut cat = catalog.write().expect("catalog write lock");
        cat.create_table_with_config(
            table_name,
            Arc::clone(&schema),
            None,
            Some(UpsertConfig {
                mode: UpsertMode::Full,
                primary_key_columns: vec!["id".to_owned()],
                comparison_column: None,
                max_entries: None,
            }),
        )
        .expect("should create upsert table");
        cat.save().expect("should save catalog");
    }

    // ── Step 2: Create a BitmapRegistry and PartitionUpsertManager ───
    let bitmap_registry = bitmap_registry::new_bitmap_registry();
    let mut upsert_mgr =
        PartitionUpsertManager::new(vec!["id".to_owned()]).expect("create primary-key store");

    // ── Step 3: Ingest batch 1 into a MutableSegment ─────────────────
    let seg1 = Arc::new(MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0));

    let batch1 = make_batch(&[1, 2, 3], &["alice", "bob", "carol"], &[100, 200, 300]);
    seg1.append(batch1, 10)
        .expect("append batch 1 should succeed");

    // ── Step 4: Freeze and flush batch 1 to an immutable segment ─────
    let (frozen1, _offset1) = seg1.freeze().expect("freeze should succeed");
    let meta1 = flush_batches(
        frozen1,
        table_name,
        data_dir,
        Arc::clone(&schema),
        None,
        None,
        None,
        None,
        None,
        None,
        0,
        10,
        None,
    )
    .await
    .expect("flush batch 1 should succeed")
    .expect("should return Some for non-empty batch");

    let seg1_id = meta1.id.clone();
    let seg1_dir = data_dir.join("tables").join(table_name).join(&seg1_id);

    // Register segment 1 in the catalog.
    {
        let mut cat = catalog.write().expect("catalog write lock");
        cat.add_segment(table_name, meta1)
            .expect("should add segment 1");
        cat.save().expect("should save catalog");
    }

    // ── Step 5: Register an all-valid bitmap in the BitmapRegistry ───
    let mut bitmap1 = roaring::RoaringBitmap::new();
    bitmap1.insert_range(0..3); // All 3 rows valid: alice(0), bob(1), carol(2).
    bitmap_registry::register_bitmap(&bitmap_registry, table_name, &seg1_id, bitmap1)
        .expect("register bitmap should succeed");

    // ── Step 6: Build the upsert manager's PK index from the flushed segment ─
    upsert_mgr
        .rebuild_from_segments(&[(seg1_id.clone(), seg1_dir.clone())])
        .expect("rebuild from segments should succeed");

    assert_eq!(
        upsert_mgr.len().expect("read cardinality"),
        3,
        "PK index should contain 3 entries after rebuild"
    );

    // ── Step 7: Detect PK collision for id=2 (bob) ───────────────────
    // Use the same hashing as the upsert manager to look up bob's existing
    // location. hash_pk_bytes uses the same xxhash64 algorithm as the manager.
    let bob_key = rust_olap::upsert::identity::PrimaryKey::from_scalars(&[
        datafusion::common::ScalarValue::Int64(Some(2)),
    ])
    .expect("typed key");
    let old_location = upsert_mgr.lookup(&bob_key).expect("authoritative lookup");

    assert!(
        old_location.is_some(),
        "bob's PK (id=2) should exist in the index after rebuild"
    );
    let bob_doc_id = old_location.unwrap().doc_id;
    assert_eq!(
        bob_doc_id, 1,
        "bob should be at doc_id 1 in segment 1 (row order: alice=0, bob=1, carol=2)"
    );

    // ── Step 8: Flip the bitmap bit — simulate upsert invalidation ───
    // Access the bitmap through the registry's public type alias and flip
    // bob's bit to mark the old row as invalidated. No valid_docs.bitmap
    // file is written to disk — the registry is the sole source of truth.
    let bitmap1_lock = {
        let reg = bitmap_registry.read().expect("registry read lock");
        let table_bitmaps = reg.get(table_name).expect("table should exist in registry");
        Arc::clone(
            table_bitmaps
                .get(seg1_id.as_str())
                .expect("segment bitmap should exist in registry"),
        )
    };
    bitmap1_lock
        .write()
        .expect("bitmap write lock")
        .remove(bob_doc_id);

    // ── Step 9: Verify the bitmap state ──────────────────────────────
    {
        let bm = bitmap1_lock.read().expect("bitmap read lock");
        assert!(bm.contains(0), "alice (doc_id 0) should still be valid");
        assert!(!bm.contains(1), "bob (doc_id 1) should be invalidated");
        assert!(bm.contains(2), "carol (doc_id 2) should still be valid");
        assert_eq!(
            bm.len(),
            2,
            "2 valid rows should remain in the bitmap after invalidation"
        );
    }

    // Confirm no bitmap file exists on disk — the in-memory registry
    // is the sole source of truth.
    assert!(
        !seg1_dir.join("valid_docs.bitmap").exists(),
        "no bitmap file should exist on disk for segment 1"
    );

    // ── Step 10: Ingest batch 2, freeze, and flush to segment 2 ──────
    let seg2 = Arc::new(MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0));
    let batch2 = make_batch(&[2], &["bob_updated"], &[999]);
    seg2.append(batch2, 20)
        .expect("append batch 2 should succeed");

    let (frozen2, _offset2) = seg2.freeze().expect("freeze seg2 should succeed");
    let meta2 = flush_batches(
        frozen2,
        table_name,
        data_dir,
        Arc::clone(&schema),
        None,
        None,
        None,
        None,
        None,
        None,
        0,
        20,
        None,
    )
    .await
    .expect("flush batch 2 should succeed")
    .expect("should return Some for non-empty batch");

    let seg2_id = meta2.id.clone();
    let seg2_dir = data_dir.join("tables").join(table_name).join(&seg2_id);

    // Register segment 2 in the catalog.
    {
        let mut cat = catalog.write().expect("catalog write lock");
        cat.add_segment(table_name, meta2)
            .expect("should add segment 2");
        cat.save().expect("should save catalog");
    }

    // Register an all-valid bitmap for segment 2 (single row: bob_updated).
    let mut bitmap2 = roaring::RoaringBitmap::new();
    bitmap2.insert(0);
    bitmap_registry::register_bitmap(&bitmap_registry, table_name, &seg2_id, bitmap2)
        .expect("register bitmap for seg2 should succeed");

    // ── Step 11: Read both segments, apply bitmaps from registry ─────
    // This proves the BitmapRegistry is the source of truth at query
    // time: bitmaps are read from the in-memory registry (not disk).

    // Segment 1: read raw Parquet, filter by the registry bitmap.
    let seg1_batches = read_parquet_batches(&seg1_dir.join("data.parquet"));
    let seg1_bitmap = bitmap1_lock.read().expect("bitmap read lock").clone();
    let seg1_filtered =
        filter_batches_by_bitmap(&seg1_batches, &seg1_bitmap).expect("filter should succeed");

    // Segment 2: read raw Parquet; all rows valid.
    let seg2_batches = read_parquet_batches(&seg2_dir.join("data.parquet"));
    let seg2_bitmap_lock = {
        let reg = bitmap_registry.read().expect("registry read lock");
        let table_bitmaps = reg.get(table_name).expect("table should exist in registry");
        Arc::clone(
            table_bitmaps
                .get(seg2_id.as_str())
                .expect("segment 2 bitmap should exist in registry"),
        )
    };
    let seg2_bitmap = seg2_bitmap_lock.read().expect("bitmap read lock").clone();
    let seg2_filtered =
        filter_batches_by_bitmap(&seg2_batches, &seg2_bitmap).expect("filter should succeed");

    // Combine filtered results from both segments.
    let mut combined = extract_rows(&seg1_filtered);
    combined.extend(extract_rows(&seg2_filtered));
    combined.sort_by_key(|r| r.0);

    assert_eq!(
        combined.len(),
        3,
        "combined valid rows should be 3 (alice, bob_updated, carol)"
    );
    assert_eq!(
        combined,
        vec![
            (1, "alice".to_owned(), 100),
            (2, "bob_updated".to_owned(), 999),
            (3, "carol".to_owned(), 300),
        ],
        "bob's old row should be replaced by the updated version via BitmapRegistry invalidation"
    );

    // ── Step 12: Query COUNT(*) through full DataFusion pipeline ─────
    // The COUNT(*) query goes through StarTreeOptimizer -> SegmentQueryNode
    // -> SegmentQueryPlanner -> build_cached_segments, which reads bitmaps
    // from the in-memory registry via bitmap_from_registry_or_disk.
    let inverted_cache = Arc::new(rust_olap::index_cache::InvertedIndexCache::new(
        256 * 1024 * 1024,
    ));
    let bloom_cache = Arc::new(rust_olap::index_cache::BloomFilterCache::new(
        64 * 1024 * 1024,
    ));
    let olap_schema = OlapSchema::new(
        Arc::clone(&catalog),
        Arc::clone(&inverted_cache),
        Arc::clone(&bloom_cache),
        None,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );
    let optimizer = StarTreeOptimizer::new(Arc::clone(&catalog));
    let index_cache = Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(
        256 * 1024 * 1024,
    ));
    let segment_query_planner = SegmentQueryPlanner::new(
        Arc::clone(&catalog),
        data_dir.to_path_buf(),
        index_cache,
        Some(inverted_cache),
        Some(bloom_cache),
        None,
    )
    .with_bitmap_registry(bitmap_registry.clone());

    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(segment_query_planner)],
    };
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_optimizer_rule(Arc::new(optimizer))
        .with_physical_optimizer_rule(Arc::new(rust_olap::topk_pushdown::TopKPushdown))
        .with_query_planner(Arc::new(query_planner))
        .build();
    let ctx = SessionContext::new_with_state(state);
    ctx.catalog("datafusion")
        .expect("default catalog")
        .register_schema("public", Arc::new(olap_schema))
        .expect("register schema");

    // COUNT(*) on an upsert table routes through the SegmentQuery path
    // where the bitmap registry determines valid-row cardinality.
    let df = ctx
        .sql(&format!("SELECT COUNT(*) FROM {table_name}"))
        .await
        .expect("SQL should parse");
    let count_batches = df.collect().await.expect("query should execute");

    assert_eq!(count_batches.len(), 1, "COUNT(*) should return one batch");
    let count_array = count_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("COUNT(*) should return Int64Array");
    assert_eq!(
        count_array.value(0),
        3,
        "COUNT(*) should be 3 (alice + bob_updated + carol) — bob's old row excluded by BitmapRegistry"
    );
}

// ---------------------------------------------------------------------------
// Test 8: GROUP BY on upsert table excludes dead rows via batched scan path
// ---------------------------------------------------------------------------

/// Regression test for FLA-96: two fix layers ensure GROUP BY queries on
/// upsert tables exclude dead/superseded rows:
///
/// 1. **Optimizer routing**: `try_upsert_aggregate` in `StarTreeOptimizer`
///    rewrites aggregate queries on upsert tables to `SegmentQueryExec`,
///    ensuring they go through the segment query path (not DataFusion's
///    native scan which is unaware of validity bitmaps).
///
/// 2. **Bitmap filtering in scan path**: within `SegmentQueryExec`, segments
///    with validity bitmaps are excluded from the batched scan path and
///    instead routed to the individual query path, which correctly applies
///    bitmap filtering to exclude dead rows.
///
/// This test creates an upsert table with two segments where the second
/// segment supersedes a row in the first, then runs a `GROUP BY name,
/// COUNT(*)` query through the full DataFusion pipeline. It asserts both
/// result correctness (GROUP BY totals match COUNT(*)) and query path
/// correctness (the query uses `SegmentQuery` path, not `DataFusionScan`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_by_on_upsert_table_excludes_dead_rows() {
    let tmp = TempDir::new().expect("should create temp dir");
    let data_dir = tmp.path();
    let schema = upsert_test_schema();
    let table_name = "group_by_upsert";

    // ── Step 1: Create catalog with an upsert-enabled table ──────────
    let catalog = Arc::new(RwLock::new(
        Catalog::load(data_dir).expect("should load catalog"),
    ));
    {
        let mut cat = catalog.write().expect("catalog write lock");
        cat.create_table_with_config(
            table_name,
            Arc::clone(&schema),
            None,
            Some(UpsertConfig {
                mode: UpsertMode::Full,
                primary_key_columns: vec!["id".to_owned()],
                comparison_column: None,
                max_entries: None,
            }),
        )
        .expect("should create upsert table");
        cat.save().expect("should save catalog");
    }

    // ── Step 2: Create a BitmapRegistry and PartitionUpsertManager ───
    let bitmap_registry = bitmap_registry::new_bitmap_registry();
    let mut upsert_mgr =
        PartitionUpsertManager::new(vec!["id".to_owned()]).expect("create primary-key store");

    // ── Step 3: Ingest batch 1 — three rows with two distinct names ──
    let seg1 = Arc::new(MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0));
    // id=1 "alice", id=2 "bob", id=3 "alice" — two "alice" rows, one "bob".
    let batch1 = make_batch(&[1, 2, 3], &["alice", "bob", "alice"], &[100, 200, 300]);
    seg1.append(batch1, 10)
        .expect("append batch 1 should succeed");

    // ── Step 4: Freeze and flush batch 1 to immutable segment ────────
    let (frozen1, _offset1) = seg1.freeze().expect("freeze should succeed");
    let meta1 = flush_batches(
        frozen1,
        table_name,
        data_dir,
        Arc::clone(&schema),
        None,
        None,
        None,
        None,
        None,
        None,
        0,
        10,
        None,
    )
    .await
    .expect("flush batch 1 should succeed")
    .expect("should return Some for non-empty batch");

    let seg1_id = meta1.id.clone();
    let seg1_dir = data_dir.join("tables").join(table_name).join(&seg1_id);

    // Register segment 1 in catalog.
    {
        let mut cat = catalog.write().expect("catalog write lock");
        cat.add_segment(table_name, meta1)
            .expect("should add segment 1");
        cat.save().expect("should save catalog");
    }

    // Register all-valid bitmap for segment 1.
    let mut bitmap1 = roaring::RoaringBitmap::new();
    bitmap1.insert_range(0..3); // All 3 rows valid.
    bitmap_registry::register_bitmap(&bitmap_registry, table_name, &seg1_id, bitmap1)
        .expect("register bitmap should succeed");

    // Build upsert manager's PK index from segment 1.
    upsert_mgr
        .rebuild_from_segments(&[(seg1_id.clone(), seg1_dir.clone())])
        .expect("rebuild from segments should succeed");

    // ── Step 5: Ingest batch 2 — supersedes id=1 ("alice" → "carol") ─
    let seg2 = Arc::new(MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0));
    let batch2 = make_batch(&[1], &["carol"], &[999]);
    seg2.append(batch2, 20)
        .expect("append batch 2 should succeed");

    let (frozen2, _offset2) = seg2.freeze().expect("freeze seg2 should succeed");
    let meta2 = flush_batches(
        frozen2,
        table_name,
        data_dir,
        Arc::clone(&schema),
        None,
        None,
        None,
        None,
        None,
        None,
        0,
        20,
        None,
    )
    .await
    .expect("flush batch 2 should succeed")
    .expect("should return Some for non-empty batch");

    let seg2_id = meta2.id.clone();

    // Register segment 2 in catalog.
    {
        let mut cat = catalog.write().expect("catalog write lock");
        cat.add_segment(table_name, meta2)
            .expect("should add segment 2");
        cat.save().expect("should save catalog");
    }

    // Register all-valid bitmap for segment 2 (single row).
    let mut bitmap2 = roaring::RoaringBitmap::new();
    bitmap2.insert(0);
    bitmap_registry::register_bitmap(&bitmap_registry, table_name, &seg2_id, bitmap2)
        .expect("register bitmap for seg2 should succeed");

    // ── Step 6: Invalidate id=1 in segment 1's bitmap ────────────────
    // id=1 is row 0 in segment 1. Flip its bit to mark it dead.
    let bitmap1_lock = {
        let reg = bitmap_registry.read().expect("registry read lock");
        let table_bitmaps = reg.get(table_name).expect("table should exist in registry");
        Arc::clone(
            table_bitmaps
                .get(seg1_id.as_str())
                .expect("segment bitmap should exist in registry"),
        )
    };
    bitmap1_lock.write().expect("bitmap write lock").remove(0); // Remove id=1 (row 0) from validity bitmap.

    // Verify bitmap state: rows 1 and 2 valid, row 0 dead.
    {
        let bm = bitmap1_lock.read().expect("bitmap read lock");
        assert!(
            !bm.contains(0),
            "id=1 (row 0) should be invalidated in segment 1"
        );
        assert!(bm.contains(1), "id=2 (row 1) should still be valid");
        assert!(bm.contains(2), "id=3 (row 2) should still be valid");
        assert_eq!(bm.len(), 2, "segment 1 should have 2 valid rows");
    }

    // ── Step 7: Build DataFusion session with segment query pipeline ─
    let inverted_cache = Arc::new(rust_olap::index_cache::InvertedIndexCache::new(
        256 * 1024 * 1024,
    ));
    let bloom_cache = Arc::new(rust_olap::index_cache::BloomFilterCache::new(
        64 * 1024 * 1024,
    ));
    let olap_schema = OlapSchema::new(
        Arc::clone(&catalog),
        Arc::clone(&inverted_cache),
        Arc::clone(&bloom_cache),
        None,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );
    let optimizer = StarTreeOptimizer::new(Arc::clone(&catalog));
    let index_cache = Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(
        256 * 1024 * 1024,
    ));
    let segment_query_planner = SegmentQueryPlanner::new(
        Arc::clone(&catalog),
        data_dir.to_path_buf(),
        index_cache,
        Some(inverted_cache),
        Some(bloom_cache),
        None,
    )
    .with_bitmap_registry(bitmap_registry.clone());

    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(segment_query_planner)],
    };
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_optimizer_rule(Arc::new(optimizer))
        .with_physical_optimizer_rule(Arc::new(rust_olap::topk_pushdown::TopKPushdown))
        .with_query_planner(Arc::new(query_planner))
        .build();
    let ctx = SessionContext::new_with_state(state);
    ctx.catalog("datafusion")
        .expect("default catalog")
        .register_schema("public", Arc::new(olap_schema))
        .expect("register schema");

    // ── Step 8: Run COUNT(*) via metadata path ───────────────────────
    // Expected: 3 live rows (id=1/carol from seg2, id=2/bob from seg1,
    // id=3/alice from seg1).
    let count_df = ctx
        .sql(&format!("SELECT COUNT(*) FROM {table_name}"))
        .await
        .expect("COUNT(*) SQL should parse");
    let count_batches = count_df.collect().await.expect("COUNT(*) should execute");
    let count_array = count_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("COUNT(*) should return Int64Array");
    let metadata_count = count_array.value(0);

    assert_eq!(
        metadata_count, 3,
        "COUNT(*) should be 3 (id=2/bob + id=3/alice from seg1 + id=1/carol from seg2)"
    );

    // ── Step 9: Run GROUP BY name, COUNT(*) ──────────────────────────
    // Before FLA-96 fix: batched scan path would include the dead row
    // (id=1/alice from seg1), inflating the "alice" count and total.
    //
    // After fix: segments with validity bitmaps route to the individual
    // path, which applies bitmap filtering correctly.
    //
    // Expected groups:
    //   alice → 1 (only id=3 from seg1; id=1 was superseded)
    //   bob   → 1 (id=2 from seg1)
    //   carol → 1 (id=1 from seg2)
    let group_df = ctx
        .sql(&format!(
            "SELECT name, COUNT(*) AS cnt FROM {table_name} GROUP BY name ORDER BY name"
        ))
        .await
        .expect("GROUP BY SQL should parse");
    let group_batches = group_df
        .collect()
        .await
        .expect("GROUP BY query should execute");

    // Collect results into (name, count) pairs.
    let mut group_results: Vec<(String, i64)> = Vec::new();
    for batch in &group_batches {
        let name_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("name column should be StringArray");
        let cnt_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("cnt column should be Int64Array");
        for i in 0..batch.num_rows() {
            group_results.push((name_col.value(i).to_owned(), cnt_col.value(i)));
        }
    }
    group_results.sort_by(|a, b| a.0.cmp(&b.0));

    assert_eq!(
        group_results,
        vec![
            ("alice".to_owned(), 1),
            ("bob".to_owned(), 1),
            ("carol".to_owned(), 1),
        ],
        "GROUP BY should only count live rows — dead row (id=1/alice in seg1) must be excluded"
    );

    // ── Step 10: Verify GROUP BY total matches COUNT(*) ──────────────
    let group_by_total: i64 = group_results.iter().map(|(_, cnt)| cnt).sum();
    assert_eq!(
        group_by_total, metadata_count,
        "GROUP BY total ({group_by_total}) must match COUNT(*) ({metadata_count}) — both must agree on live-row semantics"
    );

    // ── Step 11: Assert query path is SegmentQuery (not DataFusionScan) ─
    // Per CLAUDE.md: "Every ticket that adds or modifies index behavior MUST
    // include tests that assert the query path." The GROUP BY query must be
    // rewritten by try_upsert_aggregate to SegmentQueryExec, proving the
    // optimizer routes upsert aggregates through the bitmap-aware path.
    let group_sql =
        format!("SELECT name, COUNT(*) AS cnt FROM {table_name} GROUP BY name ORDER BY name");
    let group_df2 = ctx
        .sql(&group_sql)
        .await
        .expect("GROUP BY SQL should parse for path check");
    let group_plan = group_df2
        .create_physical_plan()
        .await
        .expect("physical plan should succeed for GROUP BY");
    let path_info = rust_olap::query_path::extract_query_path(&group_plan);
    assert_eq!(
        path_info.path,
        rust_olap::query_path::QueryPath::SegmentQuery,
        "GROUP BY on upsert table must use SegmentQuery path (not DataFusionScan) — \
         try_upsert_aggregate should rewrite the query to SegmentQueryExec. Got: {path_info:?}"
    );
    assert!(
        path_info.total_segments > 0,
        "SegmentQuery path should involve at least one segment, got: {path_info:?}"
    );
}
