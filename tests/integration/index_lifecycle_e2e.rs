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

use crate::common;

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use chrono::Utc;
use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use tempfile::TempDir;

use rust_olap::catalog::Catalog;
use rust_olap::index_state::{IndexRecord, IndexState, SidecarKind};

/// The sidecar path `indexes.json` records for `kind` in a sealed segment.
///
/// Reads the record, then delegates naming to the one shared helper.
fn recorded_sidecar(
    segment_dir: &std::path::Path,
    kind: SidecarKind,
    column: Option<&str>,
) -> std::path::PathBuf {
    let record = IndexRecord::read(segment_dir)
        .expect("read the segment index record")
        .expect("the segment records its indexes");
    rust_olap::index_state::recorded_sidecar(segment_dir, &record.indexes, kind, column)
        .expect("the segment records this index kind")
}
use rust_olap::indexer::{BackgroundIndexer, IndexAction, IndexJob};
use rust_olap::ingestion::flush::SealIndexConfig;
use rust_olap::parquet_segment::ParquetSegment;
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use rust_olap::table_provider::SegmentTable;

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
    load_csv_segment_with(catalog, data_dir, csv_path, table_name, None)
        .await
        .0
}

/// As [`load_csv_segment`], with the star-tree `config` built by the seal.
/// Returns the segment id and the star-tree index size in bytes.
async fn load_indexed_csv_segment(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    csv_path: &Path,
    table_name: &str,
    config: &StarTreeConfig,
) -> (String, u64) {
    let (id, size) =
        load_csv_segment_with(catalog, data_dir, csv_path, table_name, Some(config)).await;
    (id, size.expect("the seal built the star-tree"))
}

async fn load_csv_segment_with(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    csv_path: &Path,
    table_name: &str,
    star_tree: Option<&StarTreeConfig>,
) -> (String, Option<u64>) {
    let sink = common::local_warehouse_sink(data_dir).await;
    let (schema, metadata) = common::seal_test_segment(
        &sink,
        data_dir,
        table_name,
        csv_path,
        None,
        SealIndexConfig {
            star_tree,
            ..Default::default()
        },
        rust_olap::iceberg_sink::SegmentWriteConfig::default(),
    )
    .await;
    let segment_id = metadata.id.clone();
    let index_size = metadata
        .indexes
        .star_tree
        .as_ref()
        .and_then(|state| state.size_bytes);

    let mut cat = catalog.write().expect("catalog lock");
    if cat.get_table(table_name).is_none() {
        cat.create_table(table_name, schema).expect("create table");
    }
    cat.add_segment(table_name, metadata).expect("add segment");

    (segment_id, index_size)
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

async fn indexed_population_sum_plan(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
) -> (
    datafusion::prelude::SessionContext,
    Arc<dyn datafusion::physical_plan::ExecutionPlan>,
) {
    use rust_olap::index_cache::{BloomFilterCache, InvertedIndexCache, StarTreeIndexCache};
    use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
    use rust_olap::query_exec::SegmentQueryPlanner;
    use rust_olap::query_path::{QueryPath, extract_query_path};
    use rust_olap::schema_provider::OlapSchema;
    use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
    let inverted = Arc::new(InvertedIndexCache::new(1024 * 1024));
    let bloom = Arc::new(BloomFilterCache::new(1024 * 1024));
    let schema = OlapSchema::new(
        Arc::clone(catalog),
        Arc::clone(&inverted),
        Arc::clone(&bloom),
        None,
        Arc::new(ParquetMetadataCache::new(0)),
    );
    let planner_sink = common::planner_sink(&data_dir);
    let planner = SegmentQueryPlanner::new(
        Arc::clone(catalog),
        data_dir.to_path_buf(),
        Arc::new(StarTreeIndexCache::new(1024 * 1024)),
        Some(inverted),
        Some(bloom),
        None,
        Arc::clone(&planner_sink),
    );
    let parts = rust_olap::session::SessionParts::new(
        StarTreeOptimizer::new(Arc::clone(catalog)),
        StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(planner)],
        },
        Arc::clone(&planner_sink),
    );
    let context = rust_olap::session::build_session(parts).expect("build FlareDB session");
    context
        .catalog("datafusion")
        .unwrap()
        .register_schema("public", Arc::new(schema))
        .unwrap();
    let plan = context
        .sql("SELECT SUM(population) FROM cities")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let path = extract_query_path(&plan);
    assert_eq!(path.path, QueryPath::SegmentQuery);
    assert_eq!(path.indexed_segments, 1);
    assert_eq!(path.scan_segments, 0);
    (context, plan)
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

    let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));

    let csv1 = write_csv(&csv_dir, "b1.csv", BATCH_1);
    let csv2 = write_csv(&csv_dir, "b2.csv", BATCH_2);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;
    let seg2_id = load_csv_segment(&catalog, &data_dir, &csv2, "cities").await;

    let config = cities_config();
    let config_hash = config.config_hash();
    {
        let mut cat = catalog.write().unwrap();
        cat.apply_config("cities", |s| s.star_tree = Some(config.clone()))
            .unwrap();
    }

    let mut indexer = BackgroundIndexer::new(Arc::clone(&catalog), data_dir.clone());
    indexer.start();

    indexer.submit(vec![
        IndexJob {
            table_name: "cities".to_owned(),
            segment_id: seg1_id.clone(),
            action: IndexAction::StarTree {
                config: config.clone(),
                config_hash: config_hash.clone(),
            },
        },
        IndexJob {
            table_name: "cities".to_owned(),
            segment_id: seg2_id.clone(),
            action: IndexAction::StarTree {
                config: config.clone(),
                config_hash: config_hash.clone(),
            },
        },
    ]);

    drain_indexer(&mut indexer).await;
    indexer.shutdown().await;

    // Verify each segment's recorded star-tree file exists on disk.
    for seg_id in [&seg1_id, &seg2_id] {
        let idx_path = recorded_sidecar(
            &data_dir.join("tables").join("cities").join(seg_id),
            SidecarKind::StarTree,
            None,
        );
        assert!(
            idx_path.exists(),
            "the recorded star-tree should exist for segment {seg_id}"
        );
    }

    // Verify catalog metadata was updated.
    let cat = catalog.read().unwrap();
    let table = cat.get_table("cities").unwrap();
    for seg in table.segments() {
        assert_eq!(
            seg.indexes.config_hash(SidecarKind::StarTree),
            Some(config_hash.as_str()),
            "segment {} should have the config hash in catalog",
            seg.id
        );
        assert!(
            seg.indexes
                .star_tree
                .as_ref()
                .is_some_and(|state| state.size_bytes.is_some()),
            "segment {} should have its index size recorded",
            seg.id
        );
    }
}

// ---------------------------------------------------------------------------
// Background indexer — Delete jobs
// ---------------------------------------------------------------------------

/// Submit a Delete job after building an index. Verify the record is cleared
/// and the file is kept for the startup sweep; nothing deletes index files at
/// runtime.
#[tokio::test]
async fn background_indexer_clears_the_record_and_keeps_the_file_for_startup() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));

    let csv1 = write_csv(&csv_dir, "b1.csv", BATCH_1);
    let config = cities_config();

    // The seal builds the index.
    let (seg1_id, idx_size) =
        load_indexed_csv_segment(&catalog, &data_dir, &csv1, "cities", &config).await;
    let seg_dir = data_dir.join("tables").join("cities").join(&seg1_id);

    // The seal already recorded the generation; only the desired config changes.
    catalog
        .write()
        .unwrap()
        .apply_config("cities", |s| s.star_tree = Some(config.clone()))
        .unwrap();
    assert!(idx_size > 0, "the seal built the star-tree");

    // Verify the recorded index file exists before the delete.
    let recorded = IndexRecord::read(&seg_dir)
        .unwrap()
        .expect("the seal records its indexes")
        .indexes
        .star_tree
        .expect("star-tree state");
    let index_path = seg_dir.join(&recorded.files[0]);
    assert!(index_path.is_file());
    let original_bytes = std::fs::read(&index_path).unwrap();
    let (context, captured_plan) = indexed_population_sum_plan(&catalog, &data_dir).await;
    // Match the real DROP INDEX command: desired config is cleared before jobs.
    {
        let mut cat = catalog.write().unwrap();
        cat.apply_config("cities", |s| s.star_tree = None).unwrap();
    }

    // Submit a Delete job via the background indexer.
    let mut indexer = BackgroundIndexer::new(Arc::clone(&catalog), data_dir.clone());
    indexer.start();

    indexer.submit(vec![IndexJob {
        table_name: "cities".to_owned(),
        segment_id: seg1_id.clone(),
        action: IndexAction::DeleteStarTree,
    }]);

    drain_indexer(&mut indexer).await;
    indexer.shutdown().await;

    // The file is untouched: a query may hold the name without having loaded it,
    // and only the startup sweep may delete superseded index files.
    assert!(
        index_path.exists(),
        "a Delete job must leave the index file for the startup sweep"
    );
    assert_eq!(
        std::fs::read(&index_path).unwrap(),
        original_bytes,
        "the index bytes are unchanged by the Delete job"
    );

    // The plan captured before the delete still answers from the same bytes.
    let rows = datafusion::physical_plan::collect(captured_plan, context.task_ctx())
        .await
        .unwrap();
    assert_eq!(
        rows[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        26_000_000
    );

    // Verify catalog metadata is cleared.
    let cat = catalog.read().unwrap();
    let table = cat.get_table("cities").unwrap();
    let seg = table.segments().iter().find(|s| s.id == seg1_id).unwrap();
    assert!(
        seg.indexes.star_tree.is_none(),
        "the star-tree state should be cleared after Delete"
    );
}

#[tokio::test]
async fn stale_delete_after_config_reenabled_preserves_actual_index_use() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
    let csv = write_csv(&csv_dir, "cities.csv", BATCH_1);
    let config = cities_config();
    let hash = config.config_hash();
    let (segment, size) =
        load_indexed_csv_segment(&catalog, &data_dir, &csv, "cities", &config).await;
    let directory = data_dir.join("tables/cities").join(&segment);
    {
        let mut cat = catalog.write().unwrap();
        cat.apply_config("cities", |s| s.star_tree = Some(config.clone()))
            .unwrap();
        cat.set_segment_index(
            "cities",
            &segment,
            SidecarKind::StarTree,
            Some(IndexState::built_now(
                (hash).to_owned(),
                Some(size),
                1,
                vec![SidecarKind::StarTree.file_name(None, 1)],
            )),
        )
        .unwrap();
        cat.apply_config("cities", |s| s.star_tree = None).unwrap();
        // A queued delete must not undo a later desired configuration.
        cat.apply_config("cities", |s| s.star_tree = Some(config))
            .unwrap();
    }
    let index_path = recorded_sidecar(&directory, SidecarKind::StarTree, None);
    let original = std::fs::read(&index_path).unwrap();
    let mut indexer = BackgroundIndexer::new(Arc::clone(&catalog), data_dir.clone());
    indexer.submit(vec![IndexJob {
        table_name: "cities".to_owned(),
        segment_id: segment,
        action: IndexAction::DeleteStarTree,
    }]);
    indexer.start();
    indexer.shutdown().await;
    assert_eq!(
        std::fs::read(&index_path).unwrap(),
        original,
        "a stale delete must leave the recorded index unchanged"
    );
    assert_eq!(
        catalog
            .read()
            .unwrap()
            .get_table("cities")
            .unwrap()
            .segments()[0]
            .indexes
            .config_hash(SidecarKind::StarTree),
        Some(hash.as_str())
    );
    let (context, plan) = indexed_population_sum_plan(&catalog, &data_dir).await;
    let rows = datafusion::physical_plan::collect(plan, context.task_ctx())
        .await
        .unwrap();
    assert_eq!(
        rows[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        26_000_000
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

    let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));

    let csv1 = write_csv(&csv_dir, "b1.csv", BATCH_1);
    let config_a = cities_config();
    let hash_a = config_a.config_hash();

    // Seal with config A.
    let (seg1_id, idx_size) =
        load_indexed_csv_segment(&catalog, &data_dir, &csv1, "cities", &config_a).await;
    let seg_dir = data_dir.join("tables").join("cities").join(&seg1_id);
    {
        let mut cat = catalog.write().unwrap();
        cat.apply_config("cities", |s| s.star_tree = Some(config_a.clone()))
            .unwrap();
        cat.set_segment_index(
            "cities",
            &seg1_id,
            SidecarKind::StarTree,
            Some(IndexState::built_now(
                (hash_a).to_owned(),
                Some(idx_size),
                1,
                vec![SidecarKind::StarTree.file_name(None, 1)],
            )),
        )
        .unwrap();
    }

    let old_size = std::fs::metadata(recorded_sidecar(&seg_dir, SidecarKind::StarTree, None))
        .unwrap()
        .len();

    // Now submit a Rebuild job with config B.
    let config_b = alt_config();
    let hash_b = config_b.config_hash();

    {
        let mut cat = catalog.write().unwrap();
        cat.apply_config("cities", |s| s.star_tree = Some(config_b.clone()))
            .unwrap();
    }

    let mut indexer = BackgroundIndexer::new(Arc::clone(&catalog), data_dir.clone());
    indexer.start();

    indexer.submit(vec![IndexJob {
        table_name: "cities".to_owned(),
        segment_id: seg1_id.clone(),
        action: IndexAction::StarTree {
            config: config_b.clone(),
            config_hash: hash_b.clone(),
        },
    }]);

    drain_indexer(&mut indexer).await;
    indexer.shutdown().await;

    // Verify a new generation exists; the previous one is retained until startup.
    let rebuilt_path = recorded_sidecar(&seg_dir, SidecarKind::StarTree, None);
    assert!(rebuilt_path.exists());
    assert!(
        rebuilt_path.to_string_lossy().contains(".2.idx"),
        "the rebuild records the next generation: {}",
        rebuilt_path.display()
    );

    // Verify the catalog has the NEW config hash.
    let cat = catalog.read().unwrap();
    let table = cat.get_table("cities").unwrap();
    let seg = table.segments().iter().find(|s| s.id == seg1_id).unwrap();
    assert_eq!(
        seg.indexes.config_hash(SidecarKind::StarTree),
        Some(hash_b.as_str()),
        "catalog should have config B's hash after rebuild"
    );
    assert_ne!(
        seg.indexes.config_hash(SidecarKind::StarTree),
        Some(hash_a.as_str()),
        "catalog should NOT have config A's hash after rebuild"
    );

    // The file size may differ between configs — at least verify it's non-zero.
    let new_size = std::fs::metadata(&rebuilt_path).unwrap().len();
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

    let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
    let indexer = BackgroundIndexer::new(Arc::clone(&catalog), data_dir.clone());

    let config = cities_config();
    let hash = config.config_hash();

    indexer.submit(vec![
        IndexJob {
            table_name: "orders".to_owned(),
            segment_id: "seg1".to_owned(),
            action: IndexAction::StarTree {
                config: config.clone(),
                config_hash: hash.clone(),
            },
        },
        IndexJob {
            table_name: "events".to_owned(),
            segment_id: "seg2".to_owned(),
            action: IndexAction::StarTree {
                config: config.clone(),
                config_hash: hash.clone(),
            },
        },
        IndexJob {
            table_name: "orders".to_owned(),
            segment_id: "seg3".to_owned(),
            action: IndexAction::StarTree {
                config: config.clone(),
                config_hash: hash.clone(),
            },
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

/// Setting a segment's index state records it beside the segment's index files,
/// where a restart reads it back.
#[tokio::test]
async fn catalog_segment_index_metadata_persists_across_restart() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));

    let csv1 = write_csv(&csv_dir, "b1.csv", BATCH_1);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;

    let config = cities_config();
    let hash = config.config_hash();
    let built_at = Utc::now();

    {
        let mut cat = catalog.write().unwrap();
        cat.apply_config("cities", |s| s.star_tree = Some(config))
            .unwrap();
        cat.set_segment_index(
            "cities",
            &seg1_id,
            SidecarKind::StarTree,
            Some(IndexState {
                config_hash: hash.clone(),
                size_bytes: Some(12345),
                built_at,
                generation: 1,
                files: vec![SidecarKind::StarTree.file_name(None, 1)],
            }),
        )
        .unwrap();
    }

    let record = IndexRecord::read(&data_dir.join("tables").join("cities").join(&seg1_id))
        .unwrap()
        .expect("the record is written beside the index files");
    let state = record.indexes.star_tree.expect("star-tree state");
    assert_eq!(state.config_hash, hash);
    assert_eq!(state.size_bytes, Some(12345));
    assert_eq!(state.built_at, built_at);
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

    let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));

    let csv1 = write_csv(&csv_dir, "b1.csv", BATCH_1);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;

    let config = cities_config();
    let hash = config.config_hash();

    {
        let mut cat = catalog.write().unwrap();
        cat.apply_config("cities", |s| s.star_tree = Some(config))
            .unwrap();
        cat.set_segment_index(
            "cities",
            &seg1_id,
            SidecarKind::StarTree,
            Some(IndexState::built_now(
                hash.clone(),
                Some(9999),
                1,
                vec![SidecarKind::StarTree.file_name(None, 1)],
            )),
        )
        .unwrap();
        cat.set_segment_index("cities", &seg1_id, SidecarKind::StarTree, None)
            .unwrap();
    }

    let cat = catalog.read().unwrap();
    let table = cat.get_table("cities").unwrap();
    let seg = table.segments().iter().find(|s| s.id == seg1_id).unwrap();

    assert!(
        seg.indexes.star_tree.is_none(),
        "star-tree state should be cleared"
    );
    let record = IndexRecord::read(&data_dir.join("tables").join("cities").join(&seg1_id))
        .unwrap()
        .expect("record");
    assert!(
        record.indexes.star_tree.is_none(),
        "and so should its record"
    );
}

// ---------------------------------------------------------------------------
// Atomic star-tree writes — no .tmp file left behind
// ---------------------------------------------------------------------------

/// After a successful seal, no .tmp file should remain.
#[tokio::test]
async fn atomic_write_leaves_no_tmp_file() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));

    let csv1 = write_csv(&csv_dir, "b1.csv", BATCH_1);
    let config = cities_config();
    let (seg1_id, idx_size) =
        load_indexed_csv_segment(&catalog, &data_dir, &csv1, "cities", &config).await;
    let seg_dir = data_dir.join("tables").join("cities").join(&seg1_id);

    // Final file should exist.
    let index_path = recorded_sidecar(&seg_dir, SidecarKind::StarTree, None);
    assert!(index_path.exists());

    // Temp file should NOT exist.
    let tmp_path = std::path::PathBuf::from(format!("{}.tmp", index_path.display()));
    assert!(
        !tmp_path.exists(),
        ".tmp file should not exist after successful build"
    );

    // Returned size should match actual file size.
    let actual_size = std::fs::metadata(&index_path).unwrap().len();
    assert_eq!(
        idx_size, actual_size,
        "returned size should match file size"
    );
}

// ---------------------------------------------------------------------------
// Inline indexing during flush
// ---------------------------------------------------------------------------

/// Sealing batches with a star-tree config produces both the Iceberg data file and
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

    let sink = common::local_warehouse_sink(data_dir).await;
    let metadata = common::seal_with(
        &sink,
        common::SealSpec::new(data_dir, "cities", Arc::clone(&schema), vec![batch], 0, 0).indexes(
            SealIndexConfig {
                star_tree: Some(&config),
                ..Default::default()
            },
        ),
    )
    .await;

    // The data file is the committed Iceberg file; the segment directory holds
    // only the sidecar indexes.
    let seg_dir = data_dir.join("tables").join("cities").join(&metadata.id);
    assert!(std::path::Path::new(metadata.parquet_location.as_str()).exists());
    assert!(!seg_dir.join("data.parquet").exists());

    // Verify the recorded star-tree file exists alongside it.
    let index_path = recorded_sidecar(&seg_dir, SidecarKind::StarTree, None);
    assert!(
        index_path.exists(),
        "the recorded star-tree should be built inline during flush"
    );

    // Verify no .tmp file remains.
    assert!(
        !std::path::PathBuf::from(format!("{}.tmp", index_path.display())).exists(),
        "no .tmp file should remain after inline flush"
    );

    // Verify catalog metadata is populated.
    assert_eq!(
        metadata.indexes.config_hash(SidecarKind::StarTree),
        Some(config_hash.as_str()),
        "metadata should have config hash"
    );
    assert!(
        metadata
            .indexes
            .star_tree
            .as_ref()
            .and_then(|state| state.size_bytes)
            .is_some_and(|size| size > 0),
        "metadata should have non-zero index size"
    );
}

/// Sealing batches WITHOUT a star-tree config produces only the Iceberg data file.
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

    let sink = common::local_warehouse_sink(data_dir).await;
    let metadata = common::seal_plain(
        &sink,
        data_dir,
        "cities",
        Arc::clone(&schema),
        vec![batch],
        0,
        0,
    )
    .await;

    let seg_dir = data_dir.join("tables").join("cities").join(&metadata.id);

    // The committed data file exists.
    assert!(std::path::Path::new(metadata.parquet_location.as_str()).exists());

    // No star-tree sidecar should exist.
    assert!(
        !std::fs::read_dir(&seg_dir)
            .unwrap()
            .flatten()
            .any(|entry| entry.file_name().to_string_lossy().starts_with("startree.")),
        "no star-tree index should be built without config"
    );

    // Index metadata should be None.
    assert!(metadata.indexes.star_tree.is_none());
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

    let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));

    let csv1 = write_csv(&csv_dir, "b1.csv", BATCH_1);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;

    let config_a = cities_config();
    let config_b = alt_config();

    // Index was built with config A.
    {
        let mut cat = catalog.write().unwrap();
        cat.apply_config("cities", |s| s.star_tree = Some(config_b.clone()))
            .unwrap();
        cat.set_segment_index(
            "cities",
            &seg1_id,
            SidecarKind::StarTree,
            Some(IndexState::built_now(
                (config_a.config_hash()).to_owned(),
                Some(5000),
                1,
                vec![SidecarKind::StarTree.file_name(None, 1)],
            )),
        )
        .unwrap();
    }

    // Current config is B — the segment's hash is from A, so it's stale.
    let cat = catalog.read().unwrap();
    let table = cat.get_table("cities").unwrap();
    let seg = table.segments().iter().find(|s| s.id == seg1_id).unwrap();
    let current_hash = config_b.config_hash();

    assert_ne!(
        seg.indexes.config_hash(SidecarKind::StarTree),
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

    let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));

    let csv1 = write_csv(&csv_dir, "b1.csv", BATCH_1);
    let seg1_id = load_csv_segment(&catalog, &data_dir, &csv1, "cities").await;

    let config = cities_config();
    {
        let mut cat = catalog.write().unwrap();
        cat.apply_config("cities", |s| s.star_tree = Some(config))
            .unwrap();
    }

    // Segment has no index metadata — should need building.
    let cat = catalog.read().unwrap();
    let table = cat.get_table("cities").unwrap();
    let seg = table.segments().iter().find(|s| s.id == seg1_id).unwrap();

    assert!(
        seg.indexes.star_tree.is_none(),
        "new segment should have no index hash"
    );
}

// ---------------------------------------------------------------------------
// Catalog backward compatibility
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Inverted index — query path integration
// ---------------------------------------------------------------------------

/// Write two segments with inverted indexes on the `country` column.
/// Query with `WHERE country = 'JP'` — the inverted index should prune the
/// segment that contains no JP rows, and the results should be correct.
#[tokio::test]
async fn inverted_index_prunes_segments_during_query() {
    use datafusion::prelude::SessionContext;

    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    // Segment 1: JP and US cities.
    let csv1 = write_csv(
        &csv_dir,
        "seg1.csv",
        "city,country,population\nTokyo,JP,14000000\nNew York,US,8400000\n",
    );
    // Segment 2: only DE and FR cities (no JP).
    let csv2 = write_csv(
        &csv_dir,
        "seg2.csv",
        "city,country,population\nBerlin,DE,3600000\nParis,FR,2200000\n",
    );

    let inv_cols = vec!["country".to_owned()];

    // Write both segments with inverted index on `country`.
    let (schema1, meta1) = common::seal_test_segment(
        &*common::local_warehouse_sink(&data_dir).await,
        &data_dir,
        "cities",
        &csv1,
        None,
        SealIndexConfig {
            inverted_index_columns: Some(&inv_cols),
            ..Default::default()
        },
        rust_olap::iceberg_sink::SegmentWriteConfig::default(),
    )
    .await;
    let (_schema2, meta2) = common::seal_test_segment(
        &*common::local_warehouse_sink(&data_dir).await,
        &data_dir,
        "cities",
        &csv2,
        None,
        SealIndexConfig {
            inverted_index_columns: Some(&inv_cols),
            ..Default::default()
        },
        rust_olap::iceberg_sink::SegmentWriteConfig::default(),
    )
    .await;

    // Verify that inverted.idx files were created for both segments.
    let seg1_dir = data_dir.join("tables").join("cities").join(&meta1.id);
    let seg2_dir = data_dir.join("tables").join("cities").join(&meta2.id);
    assert!(
        recorded_sidecar(&seg1_dir, SidecarKind::Inverted, None).exists(),
        "the recorded inverted index should exist for segment 1"
    );
    assert!(
        recorded_sidecar(&seg2_dir, SidecarKind::Inverted, None).exists(),
        "the recorded inverted index should exist for segment 2"
    );

    // Build the SegmentTable from ParquetSegments.
    let segments: Vec<Arc<ParquetSegment>> = vec![
        Arc::new(common::sealed_parquet_segment(
            seg1_dir,
            Arc::clone(&schema1),
            &meta1,
        )),
        Arc::new(common::sealed_parquet_segment(
            seg2_dir,
            Arc::clone(&schema1),
            &meta2,
        )),
    ];
    let segment_table = SegmentTable::new(
        schema1,
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );
    let ctx = SessionContext::new();
    ctx.register_table("cities", Arc::new(segment_table))
        .expect("register_table should succeed");

    // Query: WHERE country = 'JP' — should return only Tokyo.
    let df = ctx
        .sql("SELECT city, country, population FROM cities WHERE country = 'JP'")
        .await
        .expect("SQL query should succeed");
    let results = df.collect().await.expect("collect should succeed");

    let row_count: usize = results.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        row_count, 1,
        "only Tokyo should match country = 'JP', got {row_count} rows"
    );

    // Verify it's Tokyo.
    let city_col = results[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("city column should be StringArray");
    assert_eq!(city_col.value(0), "Tokyo", "matched city should be Tokyo");

    // Query: WHERE country = 'NONEXISTENT' — inverted index should prune both
    // segments, returning zero rows.
    let df = ctx
        .sql("SELECT city FROM cities WHERE country = 'NONEXISTENT'")
        .await
        .expect("SQL query should succeed");
    let results = df.collect().await.expect("collect should succeed");

    let row_count: usize = results.iter().map(|b| b.num_rows()).sum();
    assert_eq!(row_count, 0, "no rows should match country = 'NONEXISTENT'");
}

/// Write segments with inverted indexes and query with compound equality
/// predicates (`country = 'US' AND city = 'NYC'`).
#[tokio::test]
async fn inverted_index_handles_compound_equality_predicates() {
    use datafusion::prelude::SessionContext;

    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    let csv = write_csv(
        &csv_dir,
        "cities.csv",
        "city,country,population\nNYC,US,8400000\nLA,US,4000000\nBerlin,DE,3600000\nChicago,US,2700000\n",
    );

    let inv_cols = vec!["city".to_owned(), "country".to_owned()];

    let (schema, meta) = common::seal_test_segment(
        &*common::local_warehouse_sink(&data_dir).await,
        &data_dir,
        "cities",
        &csv,
        None,
        SealIndexConfig {
            inverted_index_columns: Some(&inv_cols),
            ..Default::default()
        },
        rust_olap::iceberg_sink::SegmentWriteConfig::default(),
    )
    .await;

    let seg_dir = data_dir.join("tables").join("cities").join(&meta.id);
    assert!(
        recorded_sidecar(&seg_dir, SidecarKind::Inverted, None).exists(),
        "the recorded inverted index should exist"
    );

    let segments: Vec<Arc<ParquetSegment>> = vec![Arc::new(common::sealed_parquet_segment(
        seg_dir,
        Arc::clone(&schema),
        &meta,
    ))];
    let segment_table = SegmentTable::new(
        schema,
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );
    let ctx = SessionContext::new();
    ctx.register_table("cities", Arc::new(segment_table))
        .expect("register_table should succeed");

    // Compound predicate: country = 'US' AND city = 'NYC'
    let df = ctx
        .sql("SELECT population FROM cities WHERE country = 'US' AND city = 'NYC'")
        .await
        .expect("SQL query should succeed");
    let results = df.collect().await.expect("collect should succeed");

    let row_count: usize = results.iter().map(|b| b.num_rows()).sum();
    assert_eq!(row_count, 1, "only NYC/US should match compound predicate");

    let pop_col = results[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("population should be Int64");
    assert_eq!(
        pop_col.value(0),
        8_400_000,
        "NYC population should be 8400000"
    );
}

/// Verify that segments without inverted index files still work correctly
/// (no pruning, full Parquet scan).
#[tokio::test]
async fn query_works_without_inverted_index() {
    use datafusion::prelude::SessionContext;

    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).unwrap();

    // Write segment WITHOUT inverted index columns.
    let csv = write_csv(
        &csv_dir,
        "cities.csv",
        "city,country,population\nTokyo,JP,14000000\nBerlin,DE,3600000\n",
    );
    let (schema, meta) = common::seal_test_segment(
        &*common::local_warehouse_sink(&data_dir).await,
        &data_dir,
        "cities",
        &csv,
        None,
        SealIndexConfig::default(),
        rust_olap::iceberg_sink::SegmentWriteConfig::default(),
    )
    .await;

    let seg_dir = data_dir.join("tables").join("cities").join(&meta.id);
    assert!(
        !std::fs::read_dir(&seg_dir)
            .unwrap()
            .flatten()
            .any(|entry| entry.file_name().to_string_lossy().starts_with("inverted.")),
        "no inverted index should exist when no columns are configured"
    );

    let segments: Vec<Arc<ParquetSegment>> = vec![Arc::new(common::sealed_parquet_segment(
        seg_dir,
        Arc::clone(&schema),
        &meta,
    ))];
    let segment_table = SegmentTable::new(
        schema,
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );
    let ctx = SessionContext::new();
    ctx.register_table("cities", Arc::new(segment_table))
        .expect("register_table should succeed");

    // Query still works via standard Parquet scan.
    let df = ctx
        .sql("SELECT city FROM cities WHERE country = 'JP'")
        .await
        .expect("SQL query should succeed");
    let results = df.collect().await.expect("collect should succeed");

    let row_count: usize = results.iter().map(|b| b.num_rows()).sum();
    assert_eq!(row_count, 1, "only Tokyo should match");
}

/// Flush ingestion batches with inverted index columns and verify the query
/// path reads the index correctly.
#[tokio::test]
async fn flush_with_inverted_index_then_query() {
    use datafusion::prelude::SessionContext;

    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path();

    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("city", DataType::Utf8, true),
        Field::new("country", DataType::Utf8, true),
        Field::new("population", DataType::Int64, false),
    ]));

    let batch1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["Tokyo", "Osaka"])),
            Arc::new(StringArray::from(vec!["JP", "JP"])),
            Arc::new(Int64Array::from(vec![14_000_000, 2_700_000])),
        ],
    )
    .unwrap();

    let batch2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["Berlin", "Munich"])),
            Arc::new(StringArray::from(vec!["DE", "DE"])),
            Arc::new(Int64Array::from(vec![3_600_000, 1_500_000])),
        ],
    )
    .unwrap();

    let inv_cols = vec!["country".to_owned()];

    let sink = common::local_warehouse_sink(data_dir).await;
    let inverted = SealIndexConfig {
        inverted_index_columns: Some(&inv_cols),
        ..Default::default()
    };
    let write_config = rust_olap::iceberg_sink::SegmentWriteConfig::default();

    // Seal segment 1 (JP cities).
    let meta1 = common::seal_with(
        &sink,
        common::SealSpec::new(data_dir, "cities", Arc::clone(&schema), vec![batch1], 0, 0)
            .indexes(inverted)
            .write_config(write_config),
    )
    .await;

    // Seal segment 2 (DE cities).
    let meta2 = common::seal_with(
        &sink,
        common::SealSpec::new(data_dir, "cities", Arc::clone(&schema), vec![batch2], 0, 1)
            .indexes(inverted)
            .write_config(write_config),
    )
    .await;

    // Verify inverted.idx exists for both segments.
    let seg1_dir = data_dir.join("tables").join("cities").join(&meta1.id);
    let seg2_dir = data_dir.join("tables").join("cities").join(&meta2.id);
    assert!(recorded_sidecar(&seg1_dir, SidecarKind::Inverted, None).exists());
    assert!(recorded_sidecar(&seg2_dir, SidecarKind::Inverted, None).exists());

    // Register with DataFusion and query.
    let segments: Vec<Arc<ParquetSegment>> = vec![
        common::sealed_segment(data_dir, "cities", &meta1, Arc::clone(&schema), None),
        common::sealed_segment(data_dir, "cities", &meta2, Arc::clone(&schema), None),
    ];
    let segment_table = SegmentTable::new(
        schema,
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );
    let ctx = SessionContext::new();
    ctx.register_table("cities", Arc::new(segment_table))
        .expect("register_table should succeed");

    // WHERE country = 'JP' should return 2 rows (Tokyo + Osaka), segment 2
    // (DE only) should be pruned by the inverted index.
    let df = ctx
        .sql("SELECT city FROM cities WHERE country = 'JP' ORDER BY city")
        .await
        .expect("SQL query should succeed");
    let results = df.collect().await.expect("collect should succeed");

    let row_count: usize = results.iter().map(|b| b.num_rows()).sum();
    assert_eq!(row_count, 2, "should find Tokyo and Osaka");

    // WHERE country = 'DE' should return 2 rows (Berlin + Munich), segment 1
    // (JP only) should be pruned.
    let df = ctx
        .sql("SELECT city FROM cities WHERE country = 'DE' ORDER BY city")
        .await
        .expect("SQL query should succeed");
    let results = df.collect().await.expect("collect should succeed");

    let row_count: usize = results.iter().map(|b| b.num_rows()).sum();
    assert_eq!(row_count, 2, "should find Berlin and Munich");

    // COUNT(*) without filters should return all 4 rows (no pruning).
    let df = ctx
        .sql("SELECT COUNT(*) AS cnt FROM cities")
        .await
        .expect("SQL query should succeed");
    let results = df.collect().await.expect("collect should succeed");
    let count_col = results[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count should be Int64");
    assert_eq!(count_col.value(0), 4, "total should be 4 rows");
}
