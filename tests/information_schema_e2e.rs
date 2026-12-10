//! Integration tests for DataFusion's `information_schema` virtual schema.
//!
//! These tests verify that enabling `information_schema` on the `SessionConfig`
//! correctly exposes catalog metadata (tables, columns, schemata) through
//! standard SQL queries. The `OlapSchema` provider already implements
//! `SchemaProvider`, so enabling this feature makes metadata discovery
//! work automatically.

use std::path::Path;
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::prelude::*;
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use tempfile::TempDir;

mod common;

use rust_olap::catalog::Catalog;
use rust_olap::schema_provider::OlapSchema;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Create a `SessionContext` with `information_schema` enabled and the
/// `OlapSchema` registered under the `public` schema.
fn create_info_schema_session(catalog: &Arc<RwLock<Catalog>>, data_dir: &Path) -> SessionContext {
    let inverted_cache = Arc::new(rust_olap::index_cache::InvertedIndexCache::new(
        256 * 1024 * 1024,
    ));
    let bloom_cache = Arc::new(rust_olap::index_cache::BloomFilterCache::new(
        64 * 1024 * 1024,
    ));
    let olap_schema = OlapSchema::new(
        Arc::clone(catalog),
        Arc::clone(&inverted_cache),
        Arc::clone(&bloom_cache),
        None,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );
    let optimizer = StarTreeOptimizer::new(Arc::clone(&catalog));
    let planner_sink = common::planner_sink(&data_dir);
    let planner = SegmentQueryPlanner::new(
        Arc::clone(&catalog),
        data_dir.to_path_buf(),
        Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(
            256 * 1024 * 1024,
        )),
        Some(Arc::clone(&inverted_cache)),
        Some(Arc::clone(&bloom_cache)),
        None,
        Arc::clone(&planner_sink),
    );
    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(planner)],
    };
    let ctx = rust_olap::session::build_session(rust_olap::session::SessionParts::new(
        optimizer,
        query_planner,
        Arc::clone(&planner_sink),
    ))
    .expect("build FlareDB session");
    ctx.catalog("datafusion")
        .expect("default catalog should exist")
        .register_schema("public", Arc::new(olap_schema))
        .expect("should register OLAP schema");
    ctx
}

fn write_csv(dir: &Path, name: &str, content: &str) -> std::path::PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, content).expect("failed to write CSV file");
    path
}

/// Collect all string values from the first column across all result batches.
fn collect_first_column_strings(batches: &[datafusion::arrow::array::RecordBatch]) -> Vec<String> {
    let mut values = Vec::new();
    for batch in batches {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("first column should be StringArray");
        for i in 0..col.len() {
            if !col.is_null(i) {
                values.push(col.value(i).to_owned());
            }
        }
    }
    values
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Verify that a table registered in the catalog appears in
/// `information_schema.tables` with `table_schema = 'public'`.
#[tokio::test]
async fn information_schema_tables_lists_registered_table() {
    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    let csv = write_csv(
        &csv_dir,
        "orders.csv",
        "id,name,amount\n1,alice,99.5\n2,bob,42.0\n",
    );

    let (schema, metadata) = common::seal_test_segment(
        &*common::local_warehouse_sink(&data_dir).await,
        &data_dir,
        "orders",
        &csv,
        None,
        Default::default(),
        Default::default(),
    )
    .await;

    let mut catalog = Catalog::load(&data_dir).expect("load catalog");
    catalog
        .create_table("orders", schema)
        .expect("create table");
    catalog
        .add_segment("orders", metadata)
        .expect("add segment");

    let catalog_arc = Arc::new(RwLock::new(catalog));
    let ctx = create_info_schema_session(&catalog_arc, &data_dir);

    let df = ctx
        .sql(
            "SELECT table_name FROM information_schema.tables \
             WHERE table_schema = 'public'",
        )
        .await
        .expect("SQL should parse");
    let results = df.collect().await.expect("collect should succeed");

    let table_names = collect_first_column_strings(&results);
    assert!(
        table_names.contains(&"orders".to_owned()),
        "information_schema.tables should contain 'orders', got: {table_names:?}"
    );
}

/// Verify that `information_schema.columns` reports the correct column names
/// and data types for a registered table.
#[tokio::test]
async fn information_schema_columns_shows_schema() {
    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    let csv = write_csv(
        &csv_dir,
        "products.csv",
        "id,name,amount\n1,widget,10.5\n2,gadget,20.0\n",
    );

    let (schema, metadata) = common::seal_test_segment(
        &*common::local_warehouse_sink(&data_dir).await,
        &data_dir,
        "products",
        &csv,
        None,
        Default::default(),
        Default::default(),
    )
    .await;

    let mut catalog = Catalog::load(&data_dir).expect("load catalog");
    catalog
        .create_table("products", schema)
        .expect("create table");
    catalog
        .add_segment("products", metadata)
        .expect("add segment");

    let catalog_arc = Arc::new(RwLock::new(catalog));
    let ctx = create_info_schema_session(&catalog_arc, &data_dir);

    let df = ctx
        .sql(
            "SELECT column_name, data_type \
             FROM information_schema.columns \
             WHERE table_name = 'products' \
             ORDER BY ordinal_position",
        )
        .await
        .expect("SQL should parse");
    let results = df.collect().await.expect("collect should succeed");

    let mut column_names = Vec::new();
    let mut data_types = Vec::new();
    for batch in &results {
        let name_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("column_name should be StringArray");
        let type_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("data_type should be StringArray");
        for i in 0..batch.num_rows() {
            column_names.push(name_col.value(i).to_owned());
            data_types.push(type_col.value(i).to_owned());
        }
    }

    assert_eq!(
        column_names,
        vec!["id", "name", "amount"],
        "column names should match the table schema"
    );

    assert_eq!(
        data_types,
        vec!["Int64", "Utf8", "Float64"],
        "data types should match the Arrow schema types"
    );
}

/// Verify that `information_schema.schemata` includes the 'public' schema
/// that our `OlapSchema` is registered under.
///
/// Note: DataFusion's `information_schema` is a virtual schema that does not
/// list itself in `schemata` -- it only lists schemas registered in the
/// catalog. So we verify `public` is present and that the query succeeds
/// (proving `information_schema` is functional).
#[tokio::test]
async fn information_schema_schemata_includes_public() {
    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");

    let catalog = Catalog::load(&data_dir).expect("load catalog");
    let catalog_arc = Arc::new(RwLock::new(catalog));
    let ctx = create_info_schema_session(&catalog_arc, &data_dir);

    let df = ctx
        .sql("SELECT schema_name FROM information_schema.schemata")
        .await
        .expect("SQL should parse");
    let results = df.collect().await.expect("collect should succeed");

    let schema_names = collect_first_column_strings(&results);
    assert!(
        schema_names.contains(&"public".to_owned()),
        "schemata should contain 'public', got: {schema_names:?}"
    );
    assert!(
        !schema_names.is_empty(),
        "schemata should return at least one schema"
    );
}

/// Verify that a table with no segments still appears in
/// `information_schema.tables`. The catalog knows about the table, and the
/// `OlapSchema` should report it even without data.
#[tokio::test]
async fn information_schema_tables_includes_empty_table() {
    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("amount", DataType::Float64, false),
    ]));

    let mut catalog = Catalog::load(&data_dir).expect("load catalog");
    catalog
        .create_table("empty_table", schema)
        .expect("create table");

    let catalog_arc = Arc::new(RwLock::new(catalog));
    let ctx = create_info_schema_session(&catalog_arc, &data_dir);

    let df = ctx
        .sql(
            "SELECT table_name FROM information_schema.tables \
             WHERE table_schema = 'public'",
        )
        .await
        .expect("SQL should parse");
    let results = df.collect().await.expect("collect should succeed");

    let table_names = collect_first_column_strings(&results);
    assert!(
        table_names.contains(&"empty_table".to_owned()),
        "information_schema.tables should include table with no segments, got: {table_names:?}"
    );
}

/// Verify that `information_schema.columns` works for a table with no
/// segments (schema-only registration).
#[tokio::test]
async fn information_schema_columns_for_empty_table() {
    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("amount", DataType::Float64, false),
    ]));

    let mut catalog = Catalog::load(&data_dir).expect("load catalog");
    catalog
        .create_table("empty_cols", schema)
        .expect("create table");

    let catalog_arc = Arc::new(RwLock::new(catalog));
    let ctx = create_info_schema_session(&catalog_arc, &data_dir);

    let df = ctx
        .sql(
            "SELECT column_name FROM information_schema.columns \
             WHERE table_name = 'empty_cols' \
             ORDER BY ordinal_position",
        )
        .await
        .expect("SQL should parse");
    let results = df.collect().await.expect("collect should succeed");

    let column_names = collect_first_column_strings(&results);
    assert_eq!(
        column_names,
        vec!["id", "name", "amount"],
        "columns should be reported even for a table with no segments"
    );
}

/// Verify that multiple tables all appear in `information_schema.tables`.
#[tokio::test]
async fn information_schema_tables_multiple_tables() {
    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    let csv_a = write_csv(&csv_dir, "alpha.csv", "id,name,amount\n1,a,1.0\n");
    let csv_b = write_csv(&csv_dir, "beta.csv", "id,name,amount\n2,b,2.0\n");

    let (schema_a, meta_a) = common::seal_test_segment(
        &*common::local_warehouse_sink(&data_dir).await,
        &data_dir,
        "alpha",
        &csv_a,
        None,
        Default::default(),
        Default::default(),
    )
    .await;
    let (schema_b, meta_b) = common::seal_test_segment(
        &*common::local_warehouse_sink(&data_dir).await,
        &data_dir,
        "beta",
        &csv_b,
        None,
        Default::default(),
        Default::default(),
    )
    .await;

    let mut catalog = Catalog::load(&data_dir).expect("load catalog");
    catalog
        .create_table("alpha", schema_a)
        .expect("create alpha");
    catalog.add_segment("alpha", meta_a).expect("add alpha seg");
    catalog.create_table("beta", schema_b).expect("create beta");
    catalog.add_segment("beta", meta_b).expect("add beta seg");

    let catalog_arc = Arc::new(RwLock::new(catalog));
    let ctx = create_info_schema_session(&catalog_arc, &data_dir);

    let df = ctx
        .sql(
            "SELECT table_name FROM information_schema.tables \
             WHERE table_schema = 'public' \
             ORDER BY table_name",
        )
        .await
        .expect("SQL should parse");
    let results = df.collect().await.expect("collect should succeed");

    let table_names = collect_first_column_strings(&results);
    assert!(
        table_names.contains(&"alpha".to_owned()),
        "should contain 'alpha', got: {table_names:?}"
    );
    assert!(
        table_names.contains(&"beta".to_owned()),
        "should contain 'beta', got: {table_names:?}"
    );
}

/// Verify that `SELECT COUNT(*) FROM information_schema.tables WHERE
/// table_schema = 'public'` returns the correct count.
#[tokio::test]
async fn information_schema_tables_count() {
    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));

    let mut catalog = Catalog::load(&data_dir).expect("load catalog");
    catalog.create_table("t1", schema.clone()).expect("t1");
    catalog.create_table("t2", schema).expect("t2");

    let catalog_arc = Arc::new(RwLock::new(catalog));
    let ctx = create_info_schema_session(&catalog_arc, &data_dir);

    let df = ctx
        .sql(
            "SELECT COUNT(*) AS cnt FROM information_schema.tables \
             WHERE table_schema = 'public'",
        )
        .await
        .expect("SQL should parse");
    let results = df.collect().await.expect("collect should succeed");

    assert_eq!(results.len(), 1, "should have one batch");
    let cnt_col = results[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count should be Int64");
    assert_eq!(cnt_col.value(0), 2, "should count exactly 2 public tables");
}
