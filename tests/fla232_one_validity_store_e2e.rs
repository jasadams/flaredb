//! Upsert validity lives only in the in-memory registry (FLA-232).
//!
//! Two segments are streamed through the production seal, the startup step
//! rebuilds the registries from Iceberg, then `.load` overwrites keys. Managed
//! queries through the production session show only the winning rows after the
//! load and after a second restart, and no validity file is ever written.

mod common;

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use rust_olap::bitmap_registry::{BitmapRegistry, new_bitmap_registry};
use rust_olap::catalog::Catalog;
use rust_olap::committed_recovery::{RecoveryTargets, recover_committed_tables};
use rust_olap::file_load::{LoadRegistries, load_file};
use rust_olap::iceberg_sink::IcebergSink;
use rust_olap::managed_query::ManagedQuery;
use rust_olap::query_path::{QueryPath, extract_query_path};
use rust_olap::upsert::{PkIndexRegistry, UpsertConfig, UpsertMode};
use tempfile::TempDir;

use common::{SealSpec, seal_with};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]))
}

fn batch(rows: &[(i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
        ],
    )
    .unwrap()
}

fn upsert() -> UpsertConfig {
    UpsertConfig {
        mode: UpsertMode::Full,
        primary_key_columns: vec!["id".to_owned()],
        comparison_column: None,
        max_entries: None,
    }
}

/// What the startup step leaves in memory.
struct Server {
    catalog: Arc<RwLock<Catalog>>,
    sink: Arc<IcebergSink>,
    bitmaps: BitmapRegistry,
    pk: PkIndexRegistry,
    ctx: datafusion::prelude::SessionContext,
}

async fn start(data_dir: &Path) -> Server {
    let sink = common::local_warehouse_sink(data_dir).await;
    let catalog = Arc::new(RwLock::new(Catalog::load(data_dir).unwrap()));
    let bitmaps = new_bitmap_registry();
    let pk = rust_olap::upsert::new_pk_index_registry();
    let metadata = rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(16);
    let star_tree = rust_olap::index_cache::StarTreeIndexCache::new(1 << 20);
    let inverted = rust_olap::index_cache::InvertedIndexCache::new(1 << 20);
    let bloom = rust_olap::index_cache::BloomFilterCache::new(1 << 20);
    let failures = recover_committed_tables(
        data_dir,
        &catalog,
        RecoveryTargets {
            sink: &sink,
            bitmap_registry: &bitmaps,
            pk_index_registry: &pk,
            parquet_metadata_cache: &metadata,
            star_tree_cache: &star_tree,
            inverted_cache: &inverted,
            bloom_cache: &bloom,
            range_cache: None,
        },
    )
    .await
    .unwrap();
    assert!(failures.is_empty(), "{failures:?}");
    let (ctx, _inverted, _providers) = common::create_test_session_with_bitmaps(
        &catalog,
        data_dir,
        None,
        None,
        None,
        Arc::clone(&sink),
        Arc::clone(&bitmaps),
    );
    Server {
        catalog,
        sink,
        bitmaps,
        pk,
        ctx,
    }
}

/// One managed query: the rows it returns and the query path it planned.
async fn managed(
    server: &Server,
    sql: &str,
) -> (Vec<String>, rust_olap::query_path::QueryPathInfo) {
    let query = ManagedQuery::begin(&server.ctx, None).await.unwrap();
    let plan = query.plan(query.sql(sql).await.unwrap()).await.unwrap();
    let path = extract_query_path(&plan);
    let batches = datafusion::physical_plan::collect(plan, query.ctx.task_ctx())
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        datafusion::arrow::util::display::array_value_to_string(column, row)
                            .unwrap()
                    })
                    .collect::<Vec<_>>()
                    .join(","),
            );
        }
    }
    (rows, path)
}

async fn assert_winners(server: &Server, expected: &[&str]) {
    let (rows, _) = managed(server, "SELECT * FROM accounts ORDER BY id").await;
    assert_eq!(rows, expected, "SELECT * excludes replaced rows");
    let (count, path) = managed(server, "SELECT COUNT(*) FROM accounts").await;
    assert_eq!(count, [expected.len().to_string()]);
    assert_eq!(
        path.path,
        QueryPath::SegmentQuery,
        "upsert COUNT(*) takes the SegmentQuery path: {path:?}"
    );
    assert_eq!(path.total_segments, 3, "{path:?}");
    let (filtered, _) = managed(server, "SELECT * FROM accounts WHERE id >= 4 ORDER BY id").await;
    let from_four: Vec<&str> = expected
        .iter()
        .copied()
        .filter(|row| row.split(',').next().unwrap().parse::<i64>().unwrap() >= 4)
        .collect();
    assert_eq!(
        filtered, from_four,
        "a filtered scan excludes replaced rows"
    );
}

/// Every segment directory holds exactly the files the seal wrote (none), and no
/// file anywhere under the data directory is a validity file.
fn assert_only_expected_files(data_dir: &Path) {
    fn walk(directory: &Path, found: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, found);
            } else {
                found.push(path);
            }
        }
    }
    let tables = data_dir.join("tables/accounts");
    if tables.exists() {
        for segment in std::fs::read_dir(&tables).unwrap() {
            let segment = segment.unwrap().path();
            let mut files = Vec::new();
            walk(&segment, &mut files);
            assert!(
                files.is_empty(),
                "a segment directory holds files nobody asked for: {files:?}"
            );
        }
    }
    let mut all = Vec::new();
    walk(data_dir, &mut all);
    let stray: Vec<_> = all
        .iter()
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .to_lowercase()
                .contains("valid")
        })
        .collect();
    assert!(stray.is_empty(), "validity stored on disk: {stray:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn load_into_an_upsert_table_invalidates_overwritten_rows_live_and_after_restart() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    {
        let sink = common::local_warehouse_sink(&data_dir).await;
        let mut catalog = Catalog::load(&data_dir).unwrap();
        catalog
            .set_reader_policy(&common::harness_reader_policy())
            .unwrap();
        catalog.create_table("accounts", schema()).unwrap();
        catalog.set_upsert_config("accounts", upsert()).unwrap();
        sink.prepare_upsert_table("accounts", &schema(), &upsert())
            .await
            .unwrap();
        for (offset, rows) in [
            (10, vec![(1, "a1"), (2, "a2"), (3, "a3")]),
            (20, vec![(2, "b2"), (3, "b3"), (4, "a4")]),
        ] {
            let segment = seal_with(
                &sink,
                SealSpec::new(
                    &data_dir,
                    "accounts",
                    schema(),
                    vec![batch(&rows)],
                    0,
                    offset,
                ),
            )
            .await;
            catalog.add_segment("accounts", segment).unwrap();
        }
        catalog.save().unwrap();
    }

    // Streamed rows only, after the startup step.
    let server = start(&data_dir).await;
    let (rows, _) = managed(&server, "SELECT * FROM accounts ORDER BY id").await;
    assert_eq!(rows, ["1,a1", "2,b2", "3,b3", "4,a4"]);

    // `.load` overwrites keys 1 and 4 and holds key 5 twice: the later row wins.
    let source = tmp.path().join("accounts.csv");
    std::fs::write(&source, "id,name\n1,l1\n4,l4\n5,c5\n5,d5\n").unwrap();
    let loaded = load_file(
        &server.catalog,
        &data_dir,
        &source,
        "accounts",
        &server.sink,
        &LoadRegistries {
            pk_index: Arc::clone(&server.pk),
            bitmaps: Arc::clone(&server.bitmaps),
        },
    )
    .await
    .unwrap();
    assert_eq!(loaded, 4);
    let winners = ["1,l1", "2,b2", "3,b3", "4,l4", "5,d5"];
    assert_winners(&server, &winners).await;
    assert_only_expected_files(&data_dir);

    // A later streamed key still finds the loaded row in the key index.
    assert_eq!(
        server.pk.read().unwrap()["accounts"].lock().unwrap().len(),
        5
    );

    drop(server);
    let restarted = start(&data_dir).await;
    assert_winners(&restarted, &winners).await;
    assert_only_expected_files(&data_dir);
}
