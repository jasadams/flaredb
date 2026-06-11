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

use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use tempfile::TempDir;

use rust_olap::catalog::Catalog;
use rust_olap::ingestion::flush::flush_batches;
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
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
        0,
        0,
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
        0,
        1,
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
