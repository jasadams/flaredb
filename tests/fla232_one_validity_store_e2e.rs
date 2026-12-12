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
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::ingestion::mutable_table_provider::{MutableTableProvider, register_table_provider};
use rust_olap::managed_query::ManagedQuery;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::query_exec::MutableSegmentsRegistry;
use rust_olap::query_path::{QueryPath, extract_query_path};
use rust_olap::table_provider::SegmentTable;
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
    // The startup policy, as the server installs it before loading any table.
    let mut started = Catalog::new(data_dir);
    started
        .set_reader_policy(&common::harness_reader_policy())
        .unwrap();
    let catalog = Arc::new(RwLock::new(started));
    let bitmaps = new_bitmap_registry();
    let pk = rust_olap::upsert::new_pk_index_registry();
    let metadata = rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(16);
    let star_tree = rust_olap::index_cache::StarTreeIndexCache::new(1 << 20);
    let inverted = rust_olap::index_cache::InvertedIndexCache::new(1 << 20);
    let bloom = rust_olap::index_cache::BloomFilterCache::new(1 << 20);
    rust_olap::committed_recovery::load_catalog_from_iceberg(&catalog, &sink)
        .await
        .unwrap();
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
    ctx: &datafusion::prelude::SessionContext,
    sql: &str,
) -> (Vec<String>, rust_olap::query_path::QueryPathInfo) {
    let query = ManagedQuery::begin(ctx, None).await.unwrap();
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

async fn assert_winners(
    ctx: &datafusion::prelude::SessionContext,
    expected: &[&str],
    total_segments: usize,
) {
    let (rows, _) = managed(ctx, "SELECT * FROM accounts ORDER BY id").await;
    assert_eq!(rows, expected, "SELECT * excludes replaced rows");
    let (count, path) = managed(ctx, "SELECT COUNT(*) FROM accounts").await;
    assert_eq!(count, [expected.len().to_string()]);
    assert_eq!(
        path.path,
        QueryPath::SegmentQuery,
        "upsert COUNT(*) takes the SegmentQuery path: {path:?}"
    );
    assert_eq!(path.total_segments, total_segments, "{path:?}");
    let (filtered, _) = managed(ctx, "SELECT * FROM accounts WHERE id >= 4 ORDER BY id").await;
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

/// The production session with the table's `MutableTableProvider` override
/// registered as `recovery.rs` wires it: sharing the key index and the validity
/// registry, over the live mutable segment.
fn live_session(
    server: &Server,
    mutable: &Arc<MutableSegment>,
) -> (
    datafusion::prelude::SessionContext,
    rust_olap::ingestion::mutable_table_provider::TableProviderRegistry,
) {
    let list = Arc::new(RwLock::new(vec![Arc::clone(mutable)]));
    let registry: MutableSegmentsRegistry = Arc::new(RwLock::new(std::collections::HashMap::from(
        [("accounts".to_owned(), Arc::clone(&list))],
    )));
    let data_dir = server.catalog.read().unwrap().data_dir().to_path_buf();
    let (ctx, _inverted, providers) = common::create_test_session_with_bitmaps(
        &server.catalog,
        &data_dir,
        None,
        Some(registry),
        None,
        Arc::clone(&server.sink),
        Arc::clone(&server.bitmaps),
    );
    let cache = Arc::new(ParquetMetadataCache::new(0));
    let provider = Arc::new(
        MutableTableProvider::new(
            schema(),
            Arc::new(SegmentTable::new(schema(), Vec::new(), Arc::clone(&cache))),
            list,
            cache,
        )
        .unwrap()
        .with_bitmap_registry(Arc::clone(&server.bitmaps)),
    );
    provider
        .refresh_from_catalog(&server.catalog, "accounts")
        .unwrap();
    ctx.register_table(
        "public.accounts",
        Arc::clone(&provider) as Arc<dyn datafusion::catalog::TableProvider>,
    )
    .unwrap();
    register_table_provider(&providers, "accounts", provider).unwrap();
    (ctx, providers)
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
            if !segment.is_dir() {
                // The table directory also holds the generation marker.
                continue;
            }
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
        let mut local = Catalog::new(&data_dir);
        local
            .set_reader_policy(&common::harness_reader_policy())
            .unwrap();
        let catalog = std::sync::RwLock::new(local);
        sink.create_table(
            &catalog,
            "accounts",
            &schema(),
            rust_olap::table_settings::TableSettings {
                upsert: Some(upsert()),
                ..Default::default()
            },
        )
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
            catalog
                .write()
                .unwrap()
                .add_segment("accounts", segment)
                .unwrap();
        }
    }

    // Streamed rows only, after the startup step.
    let server = start(&data_dir).await;
    let (rows, _) = managed(&server.ctx, "SELECT * FROM accounts ORDER BY id").await;
    assert_eq!(rows, ["1,a1", "2,b2", "3,b3", "4,a4"]);

    // Streaming is running on the table: its provider is registered, with an
    // empty mutable tier, before the load.
    let mutable = Arc::new(MutableSegment::new_with_upsert(schema(), 0, 30));
    let (live, providers) = live_session(&server, &mutable);
    let live_provider =
        rust_olap::ingestion::mutable_table_provider::get_table_provider(&providers, "accounts")
            .expect("the live provider is registered");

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
            providers,
        },
    )
    .await
    .unwrap();
    assert_eq!(loaded, 4);
    let winners = ["1,l1", "2,b2", "3,b3", "4,l4", "5,d5"];
    // No manual refresh: the load publishes through the provider.
    assert_winners(&live, &winners, 3).await;
    assert_only_expected_files(&data_dir);

    // The mutable tier: key 2 arrives again (superseding the sealed row of the
    // second segment) and key 6 is new. The superseded sealed row is invalidated
    // in the registry, as the ingestion task does when the row is admitted.
    mutable.append(batch(&[(2, "m2"), (6, "m6")]), 30).unwrap();
    let second = server
        .catalog
        .read()
        .unwrap()
        .get_table("accounts")
        .unwrap()
        .segments()[1]
        .id
        .clone();
    let mut invalidations = std::collections::HashMap::new();
    invalidations.insert(second.clone(), std::iter::once(0u32).collect());
    rust_olap::bitmap_registry::invalidate_rows(&server.bitmaps, "accounts", &invalidations)
        .unwrap();
    // The ingestion writer publishes the appended row and the sealed-row
    // invalidation as one snapshot.
    live_provider.publish_current("accounts").unwrap();
    let with_mutable = ["1,l1", "2,m2", "3,b3", "4,l4", "5,d5", "6,m6"];
    assert_winners(&live, &with_mutable, 4).await;

    // A later streamed key still finds the loaded row in the key index.
    assert_eq!(
        server.pk.read().unwrap()["accounts"].lock().unwrap().len(),
        5
    );

    // The mutable rows are sealed, as the next flush does; the restart rebuilds the
    // registry from Iceberg and the sealed rows win in commit order.
    let sealed = seal_with(
        &server.sink,
        SealSpec::new(
            &data_dir,
            "accounts",
            schema(),
            vec![batch(&[(2, "m2"), (6, "m6")])],
            0,
            30,
        ),
    )
    .await;
    drop(live);
    drop(server);
    drop(sealed);
    let restarted = start(&data_dir).await;
    assert_winners(&restarted.ctx, &with_mutable, 4).await;
    assert_only_expected_files(&data_dir);
}
