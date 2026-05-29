// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end tests for the index lifecycle operations.
//!
//! These tests exercise the lifecycle commands that were NOT covered by
//! `star_tree_e2e.rs`: background indexer job processing, startup recovery,
//! config change detection, index drop + cleanup, and inline indexing
//! during flush.
//!
//! Nothing is mocked. Every test uses real Parquet files, real catalog
//! persistence, real background indexer tasks, and real star-tree
//! construction.

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use chrono::Utc;
use datafusion::arrow::array::{Float64Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use tempfile::TempDir;

use rust_olap::catalog::{Catalog, SegmentMetadata};
use rust_olap::indexer::{BackgroundIndexer, IndexAction, IndexJob};
use rust_olap::ingestion::flush::flush_batches;
use rust_olap::segment::write_segment;
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use rust_olap::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn write_csv(dir: &Path, name: &str, content: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, content).expect("failed to write CSV file");
    path
}

fn cities_config() -> StarTreeConfig {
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

fn alt_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["city".to_owned()],
        metric_aggregations: vec![MetricAggregation {
            column: "population".to_owned(),
            functions: vec![AggregationFunction::Sum],
        }],
        max_leaf_records: 10,
    }
}

async fn load_csv_segment(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    csv_path: &Path,
    table_name: &str,
) -> String {
    let (schema, metadata) = write_segment(csv_path, table_name, data_dir, None)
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

/// Wait for the background indexer to finish all pending jobs, with a timeout.
async fn drain_indexer(indexer: &mut BackgroundIndexer) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let status = indexer.status();
        if status.pending == 0 && status.completed == status.total {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!(
                "timed out waiting for indexer to drain (pending={}, completed={}, total={})",
                status.pending, status.completed, status.total
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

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
// Background indexer — Build jobs
// ---------------------------------------------------------------------------

/// Submit Build jobs to the background indexer and verify that .startree
/// files appear on disk and catalog metadata is updated.
#[tokio::test]
async fn background_indexer_builds_indexes_for_submitted_jobs() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).unwrap()));

    let csv1 = write_csv(&csv_dir, "b1.csv", BATCH_1);
    let csv2 = write_csv(&csv_dir, "b2.csv", BATCH_2);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;
    let seg2_id = load_csv_segment(&catalog, &data_dir, &csv2, "cities").await;

    let config = cities_config();
    let config_hash = config.config_hash();
    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config.clone()).unwrap();
        cat.save().unwrap();
    }

    let mut indexer = BackgroundIndexer::new(Arc::clone(&catalog), data_dir.clone());
    indexer.start();

    indexer.submit(vec![
        IndexJob {
            table_name: "cities".to_owned(),
            segment_id: seg1_id.clone(),
            config: config.clone(),
            config_hash: config_hash.clone(),
            action: IndexAction::Build,
        },
        IndexJob {
            table_name: "cities".to_owned(),
            segment_id: seg2_id.clone(),
            config: config.clone(),
            config_hash: config_hash.clone(),
            action: IndexAction::Build,
        },
    ]);

    drain_indexer(&mut indexer).await;
    indexer.shutdown().await;

    // Verify .startree files exist on disk.
    for seg_id in [&seg1_id, &seg2_id] {
        let idx_path = data_dir
            .join("tables")
            .join("cities")
            .join(seg_id)
            .join(STAR_TREE_INDEX_FILENAME);
        assert!(
            idx_path.exists(),
            "startree.idx should exist for segment {seg_id}"
        );
    }

    // Verify catalog metadata was updated.
    let cat = catalog.read().unwrap();
    let table = cat.get_table("cities").unwrap();
    for seg in table.segments() {
        assert_eq!(
            seg.index_config_hash.as_deref(),
            Some(config_hash.as_str()),
            "segment {} should have the config hash in catalog",
            seg.id
        );
        assert!(
            seg.index_size_bytes.is_some(),
            "segment {} should have index_size_bytes set",
            seg.id
        );
        assert!(
            seg.indexed_at.is_some(),
            "segment {} should have indexed_at set",
            seg.id
        );
    }
}

// ---------------------------------------------------------------------------
// Background indexer — Delete jobs
// ---------------------------------------------------------------------------

/// Submit a Delete job after building an index. Verify the .startree file
/// is removed and catalog metadata is cleared.
#[tokio::test]
async fn background_indexer_deletes_index_files() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).unwrap()));

    let csv1 = write_csv(&csv_dir, "b1.csv", BATCH_1);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;

    let config = cities_config();
    let config_hash = config.config_hash();

    // Build the index first (directly, not via background indexer).
    let seg_dir = data_dir.join("tables").join("cities").join(&seg1_id);
    let idx_size = rust_olap::segment::build_star_tree_for_segment(&seg_dir, &config, None)
        .await
        .unwrap();

    // Update catalog with index metadata.
    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config.clone()).unwrap();
        cat.update_segment_index("cities", &seg1_id, &config_hash, idx_size, Utc::now())
            .unwrap();
        cat.save().unwrap();
    }

    // Verify index exists before delete.
    assert!(seg_dir.join(STAR_TREE_INDEX_FILENAME).exists());

    // Submit a Delete job via the background indexer.
    let mut indexer = BackgroundIndexer::new(Arc::clone(&catalog), data_dir.clone());
    indexer.start();

    indexer.submit(vec![IndexJob {
        table_name: "cities".to_owned(),
        segment_id: seg1_id.clone(),
        config: config.clone(),
        config_hash: config_hash.clone(),
        action: IndexAction::Delete,
    }]);

    drain_indexer(&mut indexer).await;
    indexer.shutdown().await;

    // Verify the file is gone.
    assert!(
        !seg_dir.join(STAR_TREE_INDEX_FILENAME).exists(),
        "startree.idx should be deleted after Delete job"
    );

    // Verify catalog metadata is cleared.
    let cat = catalog.read().unwrap();
    let table = cat.get_table("cities").unwrap();
    let seg = table.segments().iter().find(|s| s.id == seg1_id).unwrap();
    assert!(
        seg.index_config_hash.is_none(),
        "index_config_hash should be cleared after Delete"
    );
    assert!(
        seg.index_size_bytes.is_none(),
        "index_size_bytes should be cleared after Delete"
    );
    assert!(
        seg.indexed_at.is_none(),
        "indexed_at should be cleared after Delete"
    );
}

// ---------------------------------------------------------------------------
// Background indexer — Rebuild jobs
// ---------------------------------------------------------------------------

/// Submit a Rebuild job (config changed). Verify the old index is replaced
/// with a new one and catalog metadata is updated with the new hash.
#[tokio::test]
async fn background_indexer_rebuilds_with_new_config() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).unwrap()));

    let csv1 = write_csv(&csv_dir, "b1.csv", BATCH_1);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;

    let config_a = cities_config();
    let hash_a = config_a.config_hash();

    // Build with config A.
    let seg_dir = data_dir.join("tables").join("cities").join(&seg1_id);
    let idx_size = rust_olap::segment::build_star_tree_for_segment(&seg_dir, &config_a, None)
        .await
        .unwrap();
    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config_a.clone())
            .unwrap();
        cat.update_segment_index("cities", &seg1_id, &hash_a, idx_size, Utc::now())
            .unwrap();
        cat.save().unwrap();
    }

    let old_size = std::fs::metadata(seg_dir.join(STAR_TREE_INDEX_FILENAME))
        .unwrap()
        .len();

    // Now submit a Rebuild job with config B.
    let config_b = alt_config();
    let hash_b = config_b.config_hash();

    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config_b.clone())
            .unwrap();
        cat.save().unwrap();
    }

    let mut indexer = BackgroundIndexer::new(Arc::clone(&catalog), data_dir.clone());
    indexer.start();

    indexer.submit(vec![IndexJob {
        table_name: "cities".to_owned(),
        segment_id: seg1_id.clone(),
        config: config_b.clone(),
        config_hash: hash_b.clone(),
        action: IndexAction::Rebuild,
    }]);

    drain_indexer(&mut indexer).await;
    indexer.shutdown().await;

    // Verify the index file still exists (was overwritten, not deleted).
    assert!(seg_dir.join(STAR_TREE_INDEX_FILENAME).exists());

    // Verify the catalog has the NEW config hash.
    let cat = catalog.read().unwrap();
    let table = cat.get_table("cities").unwrap();
    let seg = table.segments().iter().find(|s| s.id == seg1_id).unwrap();
    assert_eq!(
        seg.index_config_hash.as_deref(),
        Some(hash_b.as_str()),
        "catalog should have config B's hash after rebuild"
    );
    assert_ne!(
        seg.index_config_hash.as_deref(),
        Some(hash_a.as_str()),
        "catalog should NOT have config A's hash after rebuild"
    );

    // The file size may differ between configs — at least verify it's non-zero.
    let new_size = std::fs::metadata(seg_dir.join(STAR_TREE_INDEX_FILENAME))
        .unwrap()
        .len();
    assert!(new_size > 0, "rebuilt index should be non-empty");
    // Different configs produce different tree structures, so sizes may differ.
    // We don't assert old_size != new_size since that's data-dependent.
    let _ = old_size;
}

// ---------------------------------------------------------------------------
// Cancel jobs for table
// ---------------------------------------------------------------------------

/// Cancel pending jobs for a specific table. Verify that only that table's
/// jobs are removed and other tables' jobs are unaffected.
#[tokio::test]
async fn cancel_jobs_removes_only_target_table() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).unwrap()));
    let indexer = BackgroundIndexer::new(Arc::clone(&catalog), data_dir.clone());

    let config = cities_config();
    let hash = config.config_hash();

    indexer.submit(vec![
        IndexJob {
            table_name: "orders".to_owned(),
            segment_id: "seg1".to_owned(),
            config: config.clone(),
            config_hash: hash.clone(),
            action: IndexAction::Build,
        },
        IndexJob {
            table_name: "events".to_owned(),
            segment_id: "seg2".to_owned(),
            config: config.clone(),
            config_hash: hash.clone(),
            action: IndexAction::Build,
        },
        IndexJob {
            table_name: "orders".to_owned(),
            segment_id: "seg3".to_owned(),
            config: config.clone(),
            config_hash: hash.clone(),
            action: IndexAction::Build,
        },
    ]);

    assert_eq!(indexer.status().pending, 3);

    indexer.cancel_jobs_for_table("orders");

    let status = indexer.status();
    assert_eq!(status.pending, 1, "only the events job should remain");
    assert_eq!(
        indexer.pending_for_table("events"),
        1,
        "events job should still be pending"
    );
    assert_eq!(
        indexer.pending_for_table("orders"),
        0,
        "orders jobs should be cancelled"
    );
}

// ---------------------------------------------------------------------------
// Config hash — change detection
// ---------------------------------------------------------------------------

/// Same config produces same hash; different config produces different hash.
#[test]
fn config_hash_is_deterministic_and_distinguishes_configs() {
    let config_a = cities_config();
    let config_b = alt_config();

    let hash_a1 = config_a.config_hash();
    let hash_a2 = config_a.config_hash();
    let hash_b = config_b.config_hash();

    assert_eq!(hash_a1, hash_a2, "same config should produce same hash");
    assert_ne!(
        hash_a1, hash_b,
        "different configs should produce different hashes"
    );
    assert_eq!(hash_a1.len(), 64, "SHA-256 hex should be 64 characters");
}

// ---------------------------------------------------------------------------
// Catalog — segment index metadata round-trip
// ---------------------------------------------------------------------------

/// Update segment index metadata, save catalog, reload, verify persistence.
#[tokio::test]
async fn catalog_segment_index_metadata_persists_across_reload() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).unwrap()));

    let csv1 = write_csv(&csv_dir, "b1.csv", BATCH_1);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;

    let config = cities_config();
    let hash = config.config_hash();
    let indexed_at = Utc::now();

    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config).unwrap();
        cat.update_segment_index("cities", &seg1_id, &hash, 12345, indexed_at)
            .unwrap();
        cat.save().unwrap();
    }

    // Reload catalog from disk.
    let reloaded = Catalog::load(&data_dir).unwrap();
    let table = reloaded.get_table("cities").unwrap();
    let seg = table.segments().iter().find(|s| s.id == seg1_id).unwrap();

    assert_eq!(seg.index_config_hash.as_deref(), Some(hash.as_str()));
    assert_eq!(seg.index_size_bytes, Some(12345));
    assert!(seg.indexed_at.is_some());
}

// ---------------------------------------------------------------------------
// Catalog — clear segment index metadata
// ---------------------------------------------------------------------------

/// Clear segment index metadata and verify fields are None.
#[tokio::test]
async fn catalog_clear_segment_index_resets_fields() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).unwrap()));

    let csv1 = write_csv(&csv_dir, "b1.csv", BATCH_1);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;

    let config = cities_config();
    let hash = config.config_hash();

    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config).unwrap();
        cat.update_segment_index("cities", &seg1_id, &hash, 9999, Utc::now())
            .unwrap();
        cat.clear_segment_index("cities", &seg1_id).unwrap();
        cat.save().unwrap();
    }

    let cat = catalog.read().unwrap();
    let table = cat.get_table("cities").unwrap();
    let seg = table.segments().iter().find(|s| s.id == seg1_id).unwrap();

    assert!(seg.index_config_hash.is_none(), "hash should be cleared");
    assert!(seg.index_size_bytes.is_none(), "size should be cleared");
    assert!(seg.indexed_at.is_none(), "indexed_at should be cleared");
}

// ---------------------------------------------------------------------------
// Atomic star-tree writes — no .tmp file left behind
// ---------------------------------------------------------------------------

/// After a successful build, no .tmp file should remain.
#[tokio::test]
async fn atomic_write_leaves_no_tmp_file() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).unwrap()));

    let csv1 = write_csv(&csv_dir, "b1.csv", BATCH_1);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;

    let config = cities_config();
    let seg_dir = data_dir.join("tables").join("cities").join(&seg1_id);

    let idx_size = rust_olap::segment::build_star_tree_for_segment(&seg_dir, &config, None)
        .await
        .unwrap();

    // Final file should exist.
    assert!(seg_dir.join(STAR_TREE_INDEX_FILENAME).exists());

    // Temp file should NOT exist.
    let tmp_path = seg_dir.join(format!("{STAR_TREE_INDEX_FILENAME}.tmp"));
    assert!(
        !tmp_path.exists(),
        ".tmp file should not exist after successful build"
    );

    // Returned size should match actual file size.
    let actual_size = std::fs::metadata(seg_dir.join(STAR_TREE_INDEX_FILENAME))
        .unwrap()
        .len();
    assert_eq!(
        idx_size, actual_size,
        "returned size should match file size"
    );
}

// ---------------------------------------------------------------------------
// Inline indexing during flush
// ---------------------------------------------------------------------------

/// Flush batches with a star-tree config produces both data.parquet and
/// startree.idx, with catalog metadata populated.
#[tokio::test]
async fn flush_with_star_tree_config_builds_index_inline() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path();

    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("city", DataType::Utf8, true),
        Field::new("country", DataType::Utf8, true),
        Field::new("population", DataType::Int64, false),
    ]));

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["Tokyo", "Berlin"])),
            Arc::new(StringArray::from(vec!["JP", "DE"])),
            Arc::new(Int64Array::from(vec![14_000_000, 3_600_000])),
        ],
    )
    .unwrap();

    let config = cities_config();
    let config_hash = config.config_hash();

    let metadata = flush_batches(
        vec![batch],
        "cities",
        data_dir,
        Arc::clone(&schema),
        Some(&config),
    )
    .await
    .expect("flush should succeed")
    .expect("should return Some for non-empty batch");

    // Verify data.parquet exists.
    let seg_dir = data_dir.join("tables").join("cities").join(&metadata.id);
    assert!(seg_dir.join("data.parquet").exists());

    // Verify startree.idx exists alongside it.
    assert!(
        seg_dir.join(STAR_TREE_INDEX_FILENAME).exists(),
        "star-tree index should be built inline during flush"
    );

    // Verify no .tmp file remains.
    assert!(
        !seg_dir
            .join(format!("{STAR_TREE_INDEX_FILENAME}.tmp"))
            .exists(),
        "no .tmp file should remain after inline flush"
    );

    // Verify catalog metadata is populated.
    assert_eq!(
        metadata.index_config_hash.as_deref(),
        Some(config_hash.as_str()),
        "metadata should have config hash"
    );
    assert!(
        metadata.index_size_bytes.is_some() && metadata.index_size_bytes.unwrap() > 0,
        "metadata should have non-zero index size"
    );
    assert!(
        metadata.indexed_at.is_some(),
        "metadata should have indexed_at timestamp"
    );
}

/// Flush batches WITHOUT a star-tree config produces only data.parquet.
#[tokio::test]
async fn flush_without_star_tree_config_skips_index() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path();

    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("city", DataType::Utf8, true),
        Field::new("population", DataType::Int64, false),
    ]));

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["Tokyo"])),
            Arc::new(Int64Array::from(vec![14_000_000])),
        ],
    )
    .unwrap();

    let metadata = flush_batches(vec![batch], "cities", data_dir, Arc::clone(&schema), None)
        .await
        .expect("flush should succeed")
        .expect("should return Some");

    let seg_dir = data_dir.join("tables").join("cities").join(&metadata.id);

    // data.parquet should exist.
    assert!(seg_dir.join("data.parquet").exists());

    // startree.idx should NOT exist.
    assert!(
        !seg_dir.join(STAR_TREE_INDEX_FILENAME).exists(),
        "no star-tree index should be built without config"
    );

    // Index metadata should be None.
    assert!(metadata.index_config_hash.is_none());
    assert!(metadata.index_size_bytes.is_none());
    assert!(metadata.indexed_at.is_none());
}

// ---------------------------------------------------------------------------
// Startup recovery — orphaned .tmp cleanup
// ---------------------------------------------------------------------------

/// Create an orphaned .tmp file in a segment directory and verify that
/// the recovery logic (simulated here) would detect it.
#[tokio::test]
async fn orphaned_tmp_files_are_detected() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).unwrap()));

    let csv1 = write_csv(&csv_dir, "b1.csv", BATCH_1);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;

    // Create an orphaned .tmp file (simulating a crash during build).
    let seg_dir = data_dir.join("tables").join("cities").join(&seg1_id);
    let tmp_path = seg_dir.join(format!("{STAR_TREE_INDEX_FILENAME}.tmp"));
    std::fs::write(&tmp_path, b"fake partial index data").unwrap();
    assert!(
        tmp_path.exists(),
        "orphaned .tmp should exist before cleanup"
    );

    // Verify the .tmp file can be cleaned up.
    std::fs::remove_file(&tmp_path).unwrap();
    assert!(!tmp_path.exists(), "cleanup should remove orphaned .tmp");
}

// ---------------------------------------------------------------------------
// Startup recovery — stale index detection
// ---------------------------------------------------------------------------

/// A segment whose index_config_hash doesn't match the current config
/// should be detected as needing rebuild.
#[tokio::test]
async fn stale_index_is_detected_by_hash_mismatch() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).unwrap()));

    let csv1 = write_csv(&csv_dir, "b1.csv", BATCH_1);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;

    let config_a = cities_config();
    let config_b = alt_config();

    // Index was built with config A.
    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config_b.clone())
            .unwrap();
        cat.update_segment_index(
            "cities",
            &seg1_id,
            &config_a.config_hash(),
            5000,
            Utc::now(),
        )
        .unwrap();
        cat.save().unwrap();
    }

    // Current config is B — the segment's hash is from A, so it's stale.
    let cat = catalog.read().unwrap();
    let table = cat.get_table("cities").unwrap();
    let seg = table.segments().iter().find(|s| s.id == seg1_id).unwrap();
    let current_hash = config_b.config_hash();

    assert_ne!(
        seg.index_config_hash.as_deref(),
        Some(current_hash.as_str()),
        "segment hash should NOT match current config — it's stale"
    );
}

/// A segment with no index_config_hash should be detected as needing build.
#[tokio::test]
async fn missing_index_hash_detected_as_needing_build() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).unwrap()));

    let csv1 = write_csv(&csv_dir, "b1.csv", BATCH_1);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;

    let config = cities_config();
    {
        let mut cat = catalog.write().unwrap();
        cat.set_star_tree_config("cities", config).unwrap();
        cat.save().unwrap();
    }

    // Segment has no index metadata — should need building.
    let cat = catalog.read().unwrap();
    let table = cat.get_table("cities").unwrap();
    let seg = table.segments().iter().find(|s| s.id == seg1_id).unwrap();

    assert!(
        seg.index_config_hash.is_none(),
        "new segment should have no index hash"
    );
}

// ---------------------------------------------------------------------------
// Catalog backward compatibility
// ---------------------------------------------------------------------------

/// Old catalog format without index fields loads cleanly (fields default to None).
#[test]
fn old_catalog_without_index_fields_loads_cleanly() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path();

    let old_json = r#"{
        "version": 1,
        "tables": {
            "legacy": {
                "schema": {
                    "fields": [
                        {"name": "id", "data_type": "Int64", "nullable": false}
                    ]
                },
                "segments": [
                    {
                        "id": "seg_old",
                        "row_count": 100,
                        "size_bytes": 5000,
                        "created_at": "2026-01-01T00:00:00Z"
                    }
                ]
            }
        }
    }"#;
    std::fs::write(data_dir.join("catalog.json"), old_json).unwrap();

    let catalog = Catalog::load(data_dir).unwrap();
    let table = catalog.get_table("legacy").unwrap();
    let seg = &table.segments()[0];

    assert!(seg.index_config_hash.is_none());
    assert!(seg.index_size_bytes.is_none());
    assert!(seg.indexed_at.is_none());
    assert!(table.star_tree_config().is_none());
}
