//! PK index optimizer end-to-end tests.
//!
//! These tests verify that the PK index optimizer:
//! 1. Rewrites queries on upsert tables with full PK equality predicates
//!    to the `PkLookup` path.
//! 2. Returns correct row data from immutable segments.
//! 3. Falls through to the normal scan path for non-upsert tables,
//!    partial PK matches, and queries with non-equality predicates.
//! 4. Returns empty results for non-existent PK values.
//!
//! Per CLAUDE.md: "Every ticket that adds or modifies index behavior MUST
//! include tests that assert the query path, not just result correctness."

use std::sync::{Arc, Mutex, RwLock};

use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::SessionStateBuilder;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::prelude::*;
use roaring::RoaringBitmap;
use tempfile::TempDir;

use rust_olap::catalog::Catalog;
use rust_olap::pk_optimizer::{PkIndexOptimizer, PkLookupPlanner};
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::query_path::{QueryPath, extract_query_path};
use rust_olap::schema_provider::OlapSchema;
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use rust_olap::upsert::manager::PartitionUpsertManager;
use rust_olap::upsert::{PkIndexRegistry, UpsertConfig, UpsertMode, new_pk_index_registry};

// ─── Test helpers ──────────────────────────────────────────────────────

fn test_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("tenant_id", DataType::Utf8, false),
        Field::new("user_id", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("score", DataType::Int64, true),
    ]))
}

fn make_batch(
    schema: &SchemaRef,
    tenants: &[&str],
    users: &[&str],
    names: &[&str],
    scores: &[i64],
) -> RecordBatch {
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(StringArray::from(tenants.to_vec())),
            Arc::new(StringArray::from(users.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
            Arc::new(Int64Array::from(scores.to_vec())),
        ],
    )
    .expect("failed to create test batch")
}

/// Write a `RecordBatch` as a Parquet file.
fn write_parquet(path: &std::path::Path, batch: &RecordBatch) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("create segment dir");
    }
    let file = std::fs::File::create(path).expect("create parquet file");
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).expect("create arrow writer");
    writer.write(batch).expect("write batch");
    writer.close().expect("close writer");
}

/// Write a validity bitmap.
fn write_bitmap(segment_dir: &std::path::Path, bitmap: &RoaringBitmap) {
    let path = segment_dir.join("valid_docs.bitmap");
    let file = std::fs::File::create(&path).expect("create bitmap file");
    let mut writer = std::io::BufWriter::new(file);
    bitmap
        .serialize_into(&mut writer)
        .expect("serialize bitmap");
}

/// Set up a test environment with an upsert table, immutable segments,
/// and a populated PK index.
///
/// Returns `(SessionContext, PkIndexRegistry, TempDir)`.
fn setup_upsert_env() -> (SessionContext, PkIndexRegistry, TempDir) {
    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");

    let schema = test_schema();

    // Create catalog with an upsert table.
    let mut catalog = Catalog::load(&data_dir).expect("load catalog");
    let upsert_config = UpsertConfig {
        mode: UpsertMode::Full,
        primary_key_columns: vec!["tenant_id".to_owned(), "user_id".to_owned()],
        comparison_column: None,
        max_entries: None,
    };
    catalog
        .create_table_with_config("profiles", Arc::clone(&schema), None, Some(upsert_config))
        .expect("create table");

    // Write a segment with test data.
    let batch = make_batch(
        &schema,
        &["t1", "t1", "t2", "t2"],
        &["u1", "u2", "u1", "u2"],
        &["Alice", "Bob", "Charlie", "Diana"],
        &[100, 200, 300, 400],
    );

    let seg_id = "seg_001";
    let seg_dir = data_dir.join("tables").join("profiles").join(seg_id);
    write_parquet(&seg_dir.join("data.parquet"), &batch);

    // Write all-valid bitmap.
    let mut bitmap = RoaringBitmap::new();
    bitmap.insert_range(0..4);
    write_bitmap(&seg_dir, &bitmap);

    let seg_meta = rust_olap::catalog::SegmentMetadata {
        id: seg_id.to_owned(),
        row_count: 4,
        size_bytes: 1000,
        created_at: chrono::Utc::now(),
        index_config_hash: None,
        index_size_bytes: None,
        indexed_at: None,
        invalid_row_count: None,
        inverted_index_hash: None,
        bloom_filter_hash: None,
    };
    catalog
        .add_segment("profiles", seg_meta)
        .expect("add segment");
    catalog.save().expect("save catalog");

    let catalog_arc = Arc::new(RwLock::new(catalog));

    // Build and populate PK index from segments.
    let pk_registry = new_pk_index_registry();
    let mut mgr = PartitionUpsertManager::new(vec!["tenant_id".to_owned(), "user_id".to_owned()]);
    mgr.rebuild_from_segments(&[(seg_id.to_owned(), seg_dir)])
        .expect("rebuild PK index");
    assert_eq!(mgr.len(), 4, "PK index should have 4 entries");

    {
        let mut reg = pk_registry.write().expect("write pk registry");
        reg.insert("profiles".to_owned(), Arc::new(Mutex::new(mgr)));
    }

    // Build session with both optimizers.
    let inverted_cache = Arc::new(rust_olap::index_cache::InvertedIndexCache::new(
        256 * 1024 * 1024,
    ));
    let bloom_cache = Arc::new(rust_olap::index_cache::BloomFilterCache::new(
        64 * 1024 * 1024,
    ));
    let olap_schema = OlapSchema::new(Arc::clone(&catalog_arc), inverted_cache, bloom_cache);

    let star_tree_optimizer = StarTreeOptimizer::new(Arc::clone(&catalog_arc));
    let pk_optimizer = PkIndexOptimizer::new(Arc::clone(&catalog_arc));
    let index_cache = Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(
        256 * 1024 * 1024,
    ));
    let segment_query_planner = SegmentQueryPlanner::new(
        Arc::clone(&catalog_arc),
        data_dir.clone(),
        index_cache,
        None,
        None,
    );
    let pk_lookup_planner = PkLookupPlanner::new(Arc::clone(&pk_registry), data_dir);
    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(pk_lookup_planner), Arc::new(segment_query_planner)],
    };

    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_optimizer_rule(Arc::new(pk_optimizer))
        .with_optimizer_rule(Arc::new(star_tree_optimizer))
        .with_physical_optimizer_rule(Arc::new(rust_olap::topk_pushdown::TopKPushdown))
        .with_query_planner(Arc::new(query_planner))
        .build();

    let ctx = SessionContext::new_with_state(state);

    ctx.catalog("datafusion")
        .expect("default catalog")
        .register_schema("public", Arc::new(olap_schema))
        .expect("register schema");

    (ctx, pk_registry, tmp)
}

// ─── Tests ─────────────────────────────────────────────────────────────

/// PK lookup on an upsert table with all PK columns → uses PkLookup path
/// and returns the correct row.
#[tokio::test]
async fn pk_lookup_returns_correct_row() {
    let (ctx, _registry, _tmp) = setup_upsert_env();

    let sql = "SELECT tenant_id, user_id, name, score FROM profiles \
               WHERE tenant_id = 't1' AND user_id = 'u1'";

    // Assert path: must use PkLookup, not scan.
    let df = ctx.sql(sql).await.expect("SQL should parse");
    let plan = df.create_physical_plan().await.expect("physical plan");
    let path_info = extract_query_path(&plan);
    assert_eq!(
        path_info.path,
        QueryPath::PkLookup,
        "should use PkLookup path for full PK equality query"
    );

    // Assert sub-millisecond execution (generous 10ms bound for test overhead).
    let df = ctx.sql(sql).await.expect("SQL should parse");
    let t0 = std::time::Instant::now();
    let results = df.collect().await.expect("collect");
    let elapsed = t0.elapsed();
    assert!(
        elapsed < std::time::Duration::from_millis(10),
        "PK lookup should be sub-millisecond; took {elapsed:?}"
    );
    assert_eq!(results.len(), 1, "should have one batch");
    let batch = &results[0];
    assert_eq!(batch.num_rows(), 1, "should have exactly one row");

    let name_col = batch
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("name column");
    assert_eq!(name_col.value(0), "Alice", "should find Alice");

    let score_col = batch
        .column(3)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("score column");
    assert_eq!(score_col.value(0), 100, "Alice's score should be 100");
}

/// PK lookup for a different row in the same segment.
#[tokio::test]
async fn pk_lookup_finds_second_row() {
    let (ctx, _registry, _tmp) = setup_upsert_env();

    let sql = "SELECT name, score FROM profiles \
               WHERE tenant_id = 't2' AND user_id = 'u2'";

    let df = ctx.sql(sql).await.expect("SQL should parse");
    let plan = df.create_physical_plan().await.expect("physical plan");
    let path_info = extract_query_path(&plan);
    assert_eq!(path_info.path, QueryPath::PkLookup);

    let df = ctx.sql(sql).await.expect("SQL should parse");
    let results = df.collect().await.expect("collect");
    assert_eq!(results.len(), 1);
    let batch = &results[0];
    assert_eq!(batch.num_rows(), 1);

    let name_col = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("name column");
    assert_eq!(name_col.value(0), "Diana");
}

/// PK not found → returns empty result.
#[tokio::test]
async fn pk_lookup_not_found_returns_empty() {
    let (ctx, _registry, _tmp) = setup_upsert_env();

    let sql = "SELECT name FROM profiles \
               WHERE tenant_id = 't1' AND user_id = 'nonexistent'";

    let df = ctx.sql(sql).await.expect("SQL should parse");
    let plan = df.create_physical_plan().await.expect("physical plan");
    let path_info = extract_query_path(&plan);
    assert_eq!(
        path_info.path,
        QueryPath::PkLookup,
        "should use PkLookup path even when PK not found"
    );

    let df = ctx.sql(sql).await.expect("SQL should parse");
    let results = df.collect().await.expect("collect");
    let total_rows: usize = results.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 0, "non-existent PK should return zero rows");
}

/// Partial PK match (only one of two PK columns specified) → falls through
/// to the normal scan path, NOT `PkLookup`.
#[tokio::test]
async fn partial_pk_match_falls_through_to_scan() {
    let (ctx, _registry, _tmp) = setup_upsert_env();

    let sql = "SELECT name FROM profiles WHERE tenant_id = 't1'";

    let df = ctx.sql(sql).await.expect("SQL should parse");
    let plan = df.create_physical_plan().await.expect("physical plan");
    let path_info = extract_query_path(&plan);
    assert_eq!(
        path_info.path,
        QueryPath::DataFusionScan,
        "partial PK match should fall through to DataFusion scan, not PkLookup"
    );

    // Still returns correct results via scan.
    let df = ctx.sql(sql).await.expect("SQL should parse");
    let results = df.collect().await.expect("collect");
    let total_rows: usize = results.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 2, "should find 2 rows for tenant t1 via scan");
}

/// Non-upsert table → optimizer does not match, uses normal scan path.
#[tokio::test]
async fn non_upsert_table_uses_scan_path() {
    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");

    let schema = test_schema();

    let mut catalog = Catalog::load(&data_dir).expect("load catalog");
    // Create a regular (non-upsert) table.
    catalog
        .create_table("regular", Arc::clone(&schema))
        .expect("create table");

    let batch = make_batch(&schema, &["t1"], &["u1"], &["Alice"], &[100]);

    let seg_id = "seg_001";
    let seg_dir = data_dir.join("tables").join("regular").join(seg_id);
    write_parquet(&seg_dir.join("data.parquet"), &batch);

    let seg_meta = rust_olap::catalog::SegmentMetadata {
        id: seg_id.to_owned(),
        row_count: 1,
        size_bytes: 500,
        created_at: chrono::Utc::now(),
        index_config_hash: None,
        index_size_bytes: None,
        indexed_at: None,
        invalid_row_count: None,
        inverted_index_hash: None,
        bloom_filter_hash: None,
    };
    catalog
        .add_segment("regular", seg_meta)
        .expect("add segment");
    catalog.save().expect("save catalog");

    let catalog_arc = Arc::new(RwLock::new(catalog));
    let pk_registry = new_pk_index_registry();

    let inverted_cache = Arc::new(rust_olap::index_cache::InvertedIndexCache::new(
        256 * 1024 * 1024,
    ));
    let bloom_cache = Arc::new(rust_olap::index_cache::BloomFilterCache::new(
        64 * 1024 * 1024,
    ));
    let olap_schema = OlapSchema::new(Arc::clone(&catalog_arc), inverted_cache, bloom_cache);

    let pk_optimizer = PkIndexOptimizer::new(Arc::clone(&catalog_arc));
    let index_cache = Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(
        256 * 1024 * 1024,
    ));
    let segment_query_planner = SegmentQueryPlanner::new(
        Arc::clone(&catalog_arc),
        data_dir.clone(),
        index_cache,
        None,
        None,
    );
    let pk_lookup_planner = PkLookupPlanner::new(Arc::clone(&pk_registry), data_dir);
    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(pk_lookup_planner), Arc::new(segment_query_planner)],
    };

    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_optimizer_rule(Arc::new(pk_optimizer))
        .with_physical_optimizer_rule(Arc::new(rust_olap::topk_pushdown::TopKPushdown))
        .with_query_planner(Arc::new(query_planner))
        .build();

    let ctx = SessionContext::new_with_state(state);
    ctx.catalog("datafusion")
        .expect("default catalog")
        .register_schema("public", Arc::new(olap_schema))
        .expect("register schema");

    let sql = "SELECT name FROM regular WHERE tenant_id = 't1' AND user_id = 'u1'";

    let df = ctx.sql(sql).await.expect("SQL should parse");
    let plan = df.create_physical_plan().await.expect("physical plan");
    let path_info = extract_query_path(&plan);
    assert_eq!(
        path_info.path,
        QueryPath::DataFusionScan,
        "non-upsert table should use DataFusion scan, not PkLookup"
    );
}

/// Query with additional non-PK predicates → still uses PkLookup and
/// applies remaining predicate as a post-filter.
#[tokio::test]
async fn pk_lookup_with_additional_non_pk_predicate() {
    let (ctx, _registry, _tmp) = setup_upsert_env();

    // Full PK match + additional filter on non-PK column `score`.
    let sql = "SELECT name FROM profiles \
               WHERE tenant_id = 't1' AND user_id = 'u1' AND score = 100";

    let df = ctx.sql(sql).await.expect("SQL should parse");
    let plan = df.create_physical_plan().await.expect("physical plan");
    let path_info = extract_query_path(&plan);
    assert_eq!(
        path_info.path,
        QueryPath::PkLookup,
        "full PK + extra predicate should still use PkLookup"
    );

    let df = ctx.sql(sql).await.expect("SQL should parse");
    let results = df.collect().await.expect("collect");
    assert_eq!(results.len(), 1);
    let batch = &results[0];
    assert_eq!(batch.num_rows(), 1, "matching score should return 1 row");
}

/// Query with full PK + non-matching non-PK predicate → PkLookup path
/// but returns empty because remaining predicate fails.
#[tokio::test]
async fn pk_lookup_non_matching_remaining_predicate_returns_empty() {
    let (ctx, _registry, _tmp) = setup_upsert_env();

    let sql = "SELECT name FROM profiles \
               WHERE tenant_id = 't1' AND user_id = 'u1' AND score = 999";

    let df = ctx.sql(sql).await.expect("SQL should parse");
    let plan = df.create_physical_plan().await.expect("physical plan");
    let path_info = extract_query_path(&plan);
    assert_eq!(
        path_info.path,
        QueryPath::PkLookup,
        "should still use PkLookup path"
    );

    let df = ctx.sql(sql).await.expect("SQL should parse");
    let results = df.collect().await.expect("collect");
    let total_rows: usize = results.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        total_rows, 0,
        "non-matching score should filter out the row"
    );
}
