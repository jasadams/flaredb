//! A restart builds every table, its configuration and its segments from Iceberg
//! alone (FLA-231, FLA-233).
//!
//! Each test seals segments through the production seal function over a file
//! catalog, drops every in-memory object, reopens the data directory and runs
//! the startup step. No Kafka and no
//! containers are involved.

use crate::common;

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use flaredb_engine::bitmap_registry::{BitmapRegistry, get_bitmap, new_bitmap_registry};
use flaredb_engine::catalog::{BloomFilterColumnConfig, Catalog, SegmentMetadata};
use flaredb_engine::committed_recovery::{
    RecoveryTargets, load_catalog_from_iceberg, recover_committed_table,
};
use flaredb_engine::iceberg_sink::{IcebergSink, RowGroupLimit, SegmentWriteConfig};
use flaredb_engine::index_state::{
    INDEXES_FILENAME, IndexRecord, IndexState, SegmentIndexes, SidecarKind,
};
use flaredb_engine::indexer::{BackgroundIndexer, IndexAction, IndexJob};
use flaredb_engine::ingestion::flush::SealIndexConfig;
use flaredb_engine::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use flaredb_engine::table_settings::TableSettings;
use flaredb_engine::upsert::{UpsertConfig, UpsertMode};
use iceberg::Catalog as _;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use tempfile::TempDir;

use common::{OptimizationTestHarness, SealSpec, seal_with};

fn sales_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("country", DataType::Utf8, false),
        Field::new("code", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
    ]))
}

fn sales_batch(rows: &[(&str, &str, i64)]) -> RecordBatch {
    RecordBatch::try_new(
        sales_schema(),
        vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
        ],
    )
    .unwrap()
}

fn star_tree() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["country".to_owned()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "amount".to_owned(),
                functions: vec![AggregationFunction::Sum],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 2,
    }
}

fn bloom() -> Vec<BloomFilterColumnConfig> {
    vec![BloomFilterColumnConfig {
        column: "code".to_owned(),
        fpp: 0.01,
        ndv: None,
    }]
}

fn inverted() -> Vec<String> {
    vec!["country".to_owned()]
}

fn range() -> Vec<String> {
    vec!["amount".to_owned()]
}

fn accounts_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]))
}

fn accounts_batch(rows: &[(i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        accounts_schema(),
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
    }
}

/// A data directory whose tables are configured and sealed, then closed.
struct Sealed {
    tmp: TempDir,
    sales: Vec<SegmentMetadata>,
}

impl Sealed {
    fn data_dir(&self) -> PathBuf {
        self.tmp.path().join("data")
    }
}

/// Seal the two segments of `sales` (star-tree, inverted index, range index and bloom
/// filter on) and the two of `accounts` (an upsert table whose second segment
/// overwrites keys 2 and 3). The sink and the catalog are dropped on return.
async fn seal() -> Sealed {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let sink = common::local_warehouse_sink(&data_dir).await;
    let catalog = RwLock::new(Catalog::new(&data_dir));
    sink.create_table(
        &catalog,
        "sales",
        &sales_schema(),
        TableSettings {
            star_tree: Some(star_tree()),
            inverted_columns: Some(inverted()),
            range_columns: Some(range()),
            bloom_columns: Some(bloom()),
            ..TableSettings::default()
        },
    )
    .await
    .unwrap();
    sink.create_table(
        &catalog,
        "accounts",
        &accounts_schema(),
        TableSettings {
            upsert: Some(upsert()),
            ..TableSettings::default()
        },
    )
    .await
    .unwrap();

    let star = star_tree();
    let inverted = inverted();
    let range = range();
    let bloom = bloom();
    let mut sales = Vec::new();
    for (offset, rows) in [
        (
            10,
            vec![("US", "aaa", 10), ("US", "bbb", 20), ("DE", "ccc", 30)],
        ),
        (20, vec![("DE", "ddd", 40), ("FR", "eee", 50)]),
    ] {
        let metadata = seal_with(
            &sink,
            SealSpec::new(
                &data_dir,
                "sales",
                sales_schema(),
                vec![sales_batch(&rows)],
                0,
                offset,
            )
            .indexes(SealIndexConfig {
                star_tree: Some(&star),
                inverted_index_columns: Some(&inverted),
                range_index_columns: Some(&range),
            })
            .write_config(SegmentWriteConfig {
                bloom_filter_columns: Some(&bloom),
                ..Default::default()
            }),
        )
        .await;
        sales.push(metadata);
    }
    let mut accounts = Vec::new();
    for (offset, rows) in [
        (10, vec![(1, "a1"), (2, "a2"), (3, "a3")]),
        (20, vec![(2, "b2"), (3, "b3"), (4, "a4")]),
    ] {
        accounts.push(
            seal_with(
                &sink,
                SealSpec::new(
                    &data_dir,
                    "accounts",
                    accounts_schema(),
                    vec![accounts_batch(&rows)],
                    0,
                    offset,
                ),
            )
            .await,
        );
    }
    drop(accounts);
    Sealed { tmp, sales }
}

/// What a restarted server holds after the startup step.
struct Restarted {
    catalog: Arc<RwLock<Catalog>>,
    sink: Arc<IcebergSink>,
    bitmaps: BitmapRegistry,
    pk: flaredb_engine::upsert::PkIndexRegistry,
}

/// Reopen `data_dir` and run the startup step with fresh in-memory state.
async fn restart(data_dir: &Path) -> Restarted {
    restart_with(data_dir, &common::RecoveryCaches::new()).await
}

async fn restart_with(data_dir: &Path, caches: &common::RecoveryCaches) -> Restarted {
    let sink = common::local_warehouse_sink(data_dir).await;
    let recovered = common::recover_from_iceberg(data_dir, &sink, caches).await;
    Restarted {
        catalog: recovered.catalog,
        sink,
        bitmaps: recovered.bitmaps,
        pk: recovered.pk,
    }
}

/// The queries a restarted server answers, behind the production session over the
/// startup step's registries, with the indexes the restart queues rebuilt.
async fn serve(
    restarted: &Restarted,
    data_dir: &Path,
    tmp: TempDir,
    expected_index_jobs: usize,
) -> OptimizationTestHarness {
    let indexed = index_recovery(&restarted.catalog, data_dir, "sales").await;
    assert_eq!(
        indexed, expected_index_jobs,
        "the index jobs the restart queues"
    );
    let (ctx, inverted_cache, _providers) = common::create_test_session_with_bitmaps(
        &restarted.catalog,
        data_dir,
        None,
        None,
        None,
        Arc::clone(&restarted.sink),
        Arc::clone(&restarted.bitmaps),
    );
    OptimizationTestHarness {
        ctx,
        catalog: Arc::clone(&restarted.catalog),
        mutable_provider: None,
        mutable_segment: None,
        inverted_cache,
        bitmaps: Arc::clone(&restarted.bitmaps),
        tmp_dir: tmp,
    }
}

/// What `recover_indexes` does after the startup step: queue a star-tree and an
/// inverted-index build for each segment of an indexed table that lacks one (or
/// whose star-tree was built under another configuration), and
/// wait for them. Returns how many jobs ran.
async fn index_recovery(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    table_name: &str,
) -> usize {
    let jobs: Vec<IndexJob> = {
        let cat = catalog.read().unwrap();
        let table = cat.get_table(table_name).unwrap();
        let star = table.star_tree_config().unwrap().clone();
        let columns = table.inverted_index_columns().unwrap().to_vec();
        let range_columns = table.range_index_columns().map(<[String]>::to_vec);
        table
            .segments()
            .iter()
            .flat_map(|segment| {
                let mut jobs = Vec::new();
                let current = crate::common::config_hash(&star, table.schema());
                if segment
                    .indexes
                    .star_tree
                    .as_ref()
                    .is_none_or(|state| state.config_hash != current)
                {
                    jobs.push(IndexJob {
                        table_name: table_name.to_owned(),
                        segment_id: segment.id.clone(),
                        action: IndexAction::StarTree {
                            config: star.clone(),
                            config_hash: current.clone(),
                        },
                    });
                }
                if segment.indexes.inverted.is_none() {
                    jobs.push(IndexJob {
                        table_name: table_name.to_owned(),
                        segment_id: segment.id.clone(),
                        action: IndexAction::InvertedIndex {
                            config_hash: flaredb_engine::catalog::compute_inverted_index_hash(
                                &columns,
                            ),
                            columns: columns.clone(),
                        },
                    });
                }
                if let Some(range_columns) = range_columns
                    .as_ref()
                    .filter(|_| segment.indexes.range.is_none())
                {
                    jobs.push(IndexJob {
                        table_name: table_name.to_owned(),
                        segment_id: segment.id.clone(),
                        action: IndexAction::RangeIndex {
                            config_hash: flaredb_engine::catalog::compute_range_index_hash(
                                &range_columns,
                            ),
                            columns: range_columns.clone(),
                        },
                    });
                }
                jobs
            })
            .collect()
    };
    let count = jobs.len();
    let mut indexer = BackgroundIndexer::new(Arc::clone(catalog), data_dir.to_path_buf());
    indexer.start();
    indexer.submit(jobs);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let status = indexer.status();
        if status.pending == 0 && status.completed == status.total {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the indexer did not drain: {status:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    indexer.shutdown().await;
    count
}

fn contains_empty_exec(plan: &dyn datafusion::physical_plan::ExecutionPlan) -> bool {
    plan.downcast_ref::<datafusion::physical_plan::empty::EmptyExec>()
        .is_some()
        || plan
            .children()
            .iter()
            .any(|child| contains_empty_exec(child.as_ref()))
}

/// The plan of a lookup that no sealed segment's bloom filter admits is empty:
/// every segment was pruned before any row was read. A present value is not.
async fn assert_bloom_prunes(harness: &OptimizationTestHarness) {
    // Each absent value lies inside one segment's min/max, so only that
    // segment's bloom filter can prune it (the other falls to its statistics).
    for absent in ["absent", "dzz"] {
        let plan = harness
            .plan_unrecorded(&format!("SELECT * FROM sales WHERE code = '{absent}'"))
            .await;
        assert!(
            contains_empty_exec(plan.as_ref()),
            "{absent} is pruned by the bloom filters"
        );
    }
    let present = harness
        .plan_unrecorded("SELECT * FROM sales WHERE code = 'ccc'")
        .await;
    assert!(
        !contains_empty_exec(present.as_ref()),
        "a present value is not pruned"
    );
}

async fn rows(harness: &OptimizationTestHarness, sql: &str) -> Vec<String> {
    let batches = harness.ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut out = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            out.push(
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
    out
}

/// A restart answers the same queries from Iceberg alone, with the indexes its
/// segments already have: no index job is queued, a covered `GROUP BY` is served
/// from the star-tree, an absent value is pruned by its bloom filter, and the
/// overwritten rows of the upsert table are excluded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_serves_the_same_data_with_the_indexes_it_already_has() {
    let sealed = seal().await;
    let data_dir = sealed.data_dir();
    // Sidecars of a segment Iceberg does not hold are cache, not data.
    let ghost = data_dir.join("tables/sales/sales__p0__o99");
    std::fs::create_dir_all(&ghost).unwrap();
    std::fs::write(ghost.join("startree.idx"), b"left by a lost generation").unwrap();
    let restarted = restart(&data_dir).await;
    assert!(
        !ghost.exists(),
        "the sidecars of an uncommitted segment are removed"
    );
    {
        let catalog = restarted.catalog.read().unwrap();
        for table in ["sales", "accounts"] {
            assert_eq!(
                catalog.get_table(table).unwrap().segments().len(),
                2,
                "{table}: one entry per committed data file"
            );
        }
        let ids: Vec<_> = catalog
            .get_table("sales")
            .unwrap()
            .segments()
            .iter()
            .map(|segment| segment.id.clone())
            .collect();
        let expected: Vec<_> = sealed
            .sales
            .iter()
            .map(|segment| segment.id.clone())
            .collect();
        assert_eq!(ids, expected, "committed segments in commit order");
    }
    for segment in restarted
        .catalog
        .read()
        .unwrap()
        .get_table("sales")
        .unwrap()
        .segments()
    {
        let sealed_segment = sealed.sales.iter().find(|s| s.id == segment.id).unwrap();
        assert_eq!(
            segment, sealed_segment,
            "the restart keeps the indexes the seal recorded"
        );
    }
    let harness = serve(&restarted, &data_dir, sealed.tmp, 0).await;

    harness
        .assert_uses_index("SELECT country, SUM(amount) FROM sales GROUP BY country")
        .await;
    assert_eq!(
        rows(
            &harness,
            "SELECT country, SUM(amount) FROM sales GROUP BY country ORDER BY country"
        )
        .await,
        ["DE,70", "FR,50", "US,30"]
    );
    assert_bloom_prunes(&harness).await;
    assert!(
        rows(&harness, "SELECT * FROM sales WHERE code = 'absent'")
            .await
            .is_empty()
    );
    assert_eq!(
        rows(&harness, "SELECT * FROM sales WHERE code = 'ccc'").await,
        ["DE,ccc,30"]
    );

    assert_eq!(
        rows(&harness, "SELECT * FROM accounts ORDER BY id").await,
        ["1,a1", "2,b2", "3,b3", "4,a4"],
        "overwritten rows are excluded"
    );
    assert_eq!(rows(&harness, "SELECT COUNT(*) FROM accounts").await, ["4"]);
    let catalog = restarted.catalog.read().unwrap();
    let segments = catalog.get_table("accounts").unwrap().segments();
    let valid = |segment: &SegmentMetadata| -> Vec<u32> {
        get_bitmap(&restarted.bitmaps, "accounts", &segment.id)
            .unwrap()
            .iter()
            .collect()
    };
    assert_eq!(valid(&segments[0]), [0]);
    assert_eq!(valid(&segments[1]), [0, 1, 2]);
    assert_eq!(
        restarted
            .pk
            .get("accounts")
            .unwrap()
            .unwrap()
            .lock()
            .unwrap()
            .len(),
        4
    );
}

/// A table that was loaded from a file and then streamed into recovers: the
/// loaded segment has a ULID id and no source offsets, so recovery must not read a
/// position out of segment ids. A key held by both is decided by commit order,
/// the order ingestion applied; the committed offsets are the streamed ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_loaded_table_that_was_then_streamed_into_recovers_with_commit_order_winners() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let source = tmp.path().join("accounts.csv");
    std::fs::write(&source, "id,name\n1,l1\n2,l2\n").unwrap();
    let sink = common::local_warehouse_sink(&data_dir).await;
    let (schema, _) = flaredb_engine::segment::read_source_batches(&source, None)
        .await
        .unwrap();
    let setup = RwLock::new(Catalog::new(&data_dir));
    sink.create_table(
        &setup,
        "accounts",
        &schema,
        TableSettings {
            upsert: Some(upsert()),
            ..TableSettings::default()
        },
    )
    .await
    .unwrap();
    let (schema, loaded) = common::seal_test_segment(
        &sink,
        &data_dir,
        "accounts",
        &source,
        None,
        SealIndexConfig::default(),
        SegmentWriteConfig::default(),
    )
    .await;
    let batch = |rows: &[(i64, &str)]| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
            ],
        )
        .unwrap()
    };
    let mut streamed = Vec::new();
    for (partition, offset, rows) in [(0, 5, vec![(2, "s2"), (3, "s3")]), (1, 9, vec![(7, "t7")])] {
        streamed.push(
            seal_with(
                &sink,
                SealSpec::new(
                    &data_dir,
                    "accounts",
                    Arc::clone(&schema),
                    vec![batch(&rows)],
                    partition,
                    offset,
                ),
            )
            .await,
        );
    }
    drop(sink);

    let restarted = restart(&data_dir).await;
    let ids: Vec<String> = restarted
        .catalog
        .read()
        .unwrap()
        .get_table("accounts")
        .unwrap()
        .segments()
        .iter()
        .map(|segment| segment.id.clone())
        .collect();
    assert_eq!(
        ids,
        [
            loaded.id.clone(),
            streamed[0].id.clone(),
            streamed[1].id.clone()
        ],
        "commit order, whatever the ids look like"
    );
    let valid = |segment: &SegmentMetadata| -> Vec<u32> {
        get_bitmap(&restarted.bitmaps, "accounts", &segment.id)
            .unwrap()
            .iter()
            .collect()
    };
    assert_eq!(valid(&loaded), [0], "key 2 was overwritten by the stream");
    assert_eq!(valid(&streamed[0]), [0, 1]);
    assert_eq!(valid(&streamed[1]), [0]);
    let watermark = restarted
        .sink
        .committed_watermark("accounts")
        .await
        .unwrap()
        .expect("the streamed commits carry offsets");
    assert_eq!(watermark.offset(0), Some(5));
    assert_eq!(watermark.offset(1), Some(9));
    assert_eq!(watermark.offset(2), None);

    let (ctx, _inverted, _providers) = common::create_test_session_with_bitmaps(
        &restarted.catalog,
        &data_dir,
        None,
        None,
        None,
        Arc::clone(&restarted.sink),
        Arc::clone(&restarted.bitmaps),
    );
    let harness = OptimizationTestHarness {
        ctx,
        catalog: Arc::clone(&restarted.catalog),
        mutable_provider: None,
        mutable_segment: None,
        inverted_cache: Arc::new(flaredb_engine::index_cache::InvertedIndexCache::new(0)),
        bitmaps: Arc::clone(&restarted.bitmaps),
        tmp_dir: tmp,
    };
    assert_eq!(
        rows(&harness, "SELECT * FROM accounts ORDER BY id").await,
        ["1,l1", "2,s2", "3,s3", "7,t7"]
    );
}

/// An index record that describes another file than the one Iceberg committed
/// under that id is dropped with its stale index files, and their cache entries,
/// before anything is served; the indexes are then rebuilt from the committed
/// file. A record that still describes its file is kept as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_record_for_another_file_is_reset_and_its_old_sidecars_retired() {
    let sealed = seal().await;
    let data_dir = sealed.data_dir();
    let (stale, kept) = (&sealed.sales[0], &sealed.sales[1]);
    let stale_dir = data_dir.join("tables/sales").join(&stale.id);
    let aged = IndexRecord::read(&stale_dir)
        .unwrap()
        .expect("the seal records its indexes")
        .indexes;
    let startree = stale_dir.join(&aged.star_tree.as_ref().unwrap().files[0]);
    let inverted_file = stale_dir.join(&aged.inverted.as_ref().unwrap().files[0]);
    assert!(startree.exists() && inverted_file.exists());
    assert!(stale.indexes.star_tree.is_some() && stale.indexes.inverted.is_some());

    // The record now names another object, as after a replaced generation.
    let mut record = IndexRecord::read(&stale_dir).unwrap().unwrap();
    record.parquet_location = "/an/older/generation.parquet".to_owned();
    record.write(&stale_dir).unwrap();

    let caches = common::RecoveryCaches::new();
    caches.inverted.get_or_load(&inverted_file).unwrap();
    assert_eq!(caches.inverted.entry_count(), 1);

    let restarted = restart_with(&data_dir, &caches).await;
    assert_eq!(
        caches.inverted.entry_count(),
        0,
        "old index cache entry retired"
    );
    assert!(
        !startree.exists() && !inverted_file.exists(),
        "old index files removed"
    );
    assert!(
        !stale_dir.join(INDEXES_FILENAME).exists(),
        "the record that described another file is removed"
    );
    {
        let catalog = restarted.catalog.read().unwrap();
        let segments = catalog.get_table("sales").unwrap().segments();
        let reset = &segments[0];
        assert_eq!(reset.id, stale.id);
        assert_eq!(
            reset.parquet_location, stale.parquet_location,
            "the committed file"
        );
        assert_eq!(reset.indexes, SegmentIndexes::default());
        assert_eq!(segments[1], *kept, "a matching record is kept as it was");
    }

    assert!(
        !startree.exists() && !inverted_file.exists(),
        "startup retired the superseded files before anything was served"
    );
    // The restart rebuilds what was retired from the committed file as the
    // segment's first generation.
    let harness = serve(&restarted, &data_dir, sealed.tmp, 3).await;
    let rebuilt = IndexRecord::read(&stale_dir)
        .unwrap()
        .expect("the rebuild records its indexes")
        .indexes;
    for file in rebuilt
        .star_tree
        .iter()
        .chain(rebuilt.inverted.iter())
        .flat_map(|state| state.files.iter())
    {
        assert!(stale_dir.join(file).exists(), "rebuilt file {file} exists");
    }
    harness
        .assert_uses_index("SELECT country, SUM(amount) FROM sales GROUP BY country")
        .await;
}

/// A table's identity is its Iceberg UUID, so it is the same after every restart:
/// every local record keyed by it stays valid.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tables_id_is_its_iceberg_uuid_and_survives_restarts() {
    let sealed = seal().await;
    let data_dir = sealed.data_dir();
    let ids = |restarted: &Restarted| -> Vec<(String, String)> {
        let catalog = restarted.catalog.read().unwrap();
        let mut ids: Vec<_> = catalog
            .list_tables()
            .into_iter()
            .map(|name| {
                (
                    name.to_owned(),
                    catalog.get_table(name).unwrap().table_uuid().to_owned(),
                )
            })
            .collect();
        ids.sort();
        ids
    };
    let first = restart(&data_dir).await;
    let before = ids(&first);
    assert_eq!(before.len(), 2);
    for (name, id) in &before {
        let iceberg = first.sink.load_owned_table(name).await.unwrap();
        assert_eq!(*id, iceberg.metadata().uuid().to_string());
    }
    drop(first);
    let second = restart(&data_dir).await;
    assert_eq!(ids(&second), before);
}

/// FLA-243 removed reader policies and lifetimes entirely. Tables written by an
/// older server still carry `flaredb.reader-lifetime.*` Iceberg properties; they
/// are inert now, so the table still loads and serves.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_with_the_legacy_reader_policy_identity_still_loads_and_serves() {
    let sealed = seal().await;
    let data_dir = sealed.data_dir();

    // Rewrite both owned tables exactly as an older server wrote them: the
    // policy id and the retirement hold are still in the table properties.
    let file_io =
        iceberg::io::FileIOBuilder::new(Arc::new(iceberg::io::LocalFsStorageFactory)).build();
    let catalog = flaredb_engine::iceberg_file_catalog::FileCatalog::open(
        &data_dir.join("iceberg_catalog"),
        data_dir
            .join("warehouse")
            .to_str()
            .expect("utf8 warehouse path"),
        file_io,
    )
    .expect("open the sealed file catalog");
    let namespace = iceberg::NamespaceIdent::new("flaredb".to_owned());
    for name in ["sales", "accounts"] {
        let ident = iceberg::TableIdent::new(namespace.clone(), name.to_owned());
        let table = catalog.load_table(&ident).await.unwrap();
        let transaction = Transaction::new(&table);
        let transaction = transaction
            .update_table_properties()
            .set(
                "flaredb.reader-lifetime.policy-id".to_owned(),
                "reader-v1-30000-3600000".to_owned(),
            )
            .set(
                "flaredb.reader-lifetime.retirement-hold-ms".to_owned(),
                "3600000".to_owned(),
            )
            .apply(transaction)
            .unwrap();
        transaction.commit(&catalog).await.unwrap();
    }
    drop(catalog);

    let restarted = restart(&data_dir).await;
    let harness = serve(&restarted, &data_dir, sealed.tmp, 0).await;
    assert_eq!(
        rows(
            &harness,
            "SELECT country, SUM(amount) FROM sales GROUP BY country ORDER BY country"
        )
        .await,
        ["DE,70", "FR,50", "US,30"]
    );
}

/// A segment whose `indexes.json` is gone has exactly its own indexes rebuilt at
/// the next restart; the other segments' indexes are kept, and the rebuild
/// records the state again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deleted_index_record_rebuilds_exactly_that_segments_indexes() {
    let sealed = seal().await;
    let data_dir = sealed.data_dir();
    let (lost, kept) = (&sealed.sales[0], &sealed.sales[1]);
    let lost_dir = data_dir.join("tables/sales").join(&lost.id);
    std::fs::remove_file(lost_dir.join(INDEXES_FILENAME)).unwrap();

    let tmp_dir = {
        let restarted = restart(&data_dir).await;
        {
            let catalog = restarted.catalog.read().unwrap();
            let segments = catalog.get_table("sales").unwrap().segments();
            assert_eq!(segments[0].indexes, SegmentIndexes::default());
            assert_eq!(segments[1], *kept, "the other segment keeps its indexes");
        }
        // One star-tree, one inverted-index and one range-index job, for the one segment.
        let harness = serve(&restarted, &data_dir, sealed.tmp, 3).await;
        {
            let catalog = restarted.catalog.read().unwrap();
            let rebuilt = &catalog.get_table("sales").unwrap().segments()[0];
            assert!(
                rebuilt.indexes.star_tree.is_some()
                    && rebuilt.indexes.inverted.is_some()
                    && rebuilt.indexes.range.is_some()
            );
        }
        assert!(
            IndexRecord::read(&lost_dir).unwrap().is_some(),
            "the rebuild records the segment's indexes again"
        );
        harness
            .assert_uses_index("SELECT country, SUM(amount) FROM sales GROUP BY country")
            .await;
        harness.tmp_dir
    };
    // A second restart finds everything recorded: no index job is queued.
    let again = restart(&data_dir).await;
    assert_eq!(
        index_recovery(&again.catalog, &data_dir, "sales").await,
        0,
        "nothing left to rebuild after a restart that found every record"
    );
    drop(tmp_dir);
}

/// Superseded index generations left by rebuilds are removed at startup, when
/// no query can be running; the generation `indexes.json` names is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_removes_superseded_index_generations_and_keeps_the_current_one() {
    let sealed = seal().await;
    let data_dir = sealed.data_dir();
    let segment = &sealed.sales[0];
    let directory = data_dir.join("tables/sales").join(&segment.id);
    let record = IndexRecord::read(&directory)
        .unwrap()
        .expect("the seal records its indexes");
    let current = record.indexes.star_tree.as_ref().expect("star-tree state");
    let current_file = directory.join(&current.files[0]);

    // The state a completed rebuild leaves: a new generation recorded, its
    // predecessor still on disk until the next startup.
    let generation = current.generation + 1;
    let next_file = SidecarKind::StarTree.file_name(None, generation);
    std::fs::copy(&current_file, directory.join(&next_file)).unwrap();
    let mut rebuilt = record.clone();
    rebuilt.indexes.star_tree = Some(IndexState::built_now(
        current.config_hash.clone(),
        current.size_bytes,
        generation,
        vec![next_file.clone()],
    ));
    rebuilt.write(&directory).unwrap();
    let staged = directory.join(format!(
        "{}.tmp",
        SidecarKind::Inverted.file_name(None, generation)
    ));
    std::fs::write(&staged, b"partial build").unwrap();
    // The crash window after the rename but before `indexes.json` is written:
    // the new-name files exist while the record still names the old generation.
    let orphan = directory.join(SidecarKind::StarTree.file_name(None, generation + 1));
    std::fs::copy(&current_file, &orphan).unwrap();
    std::fs::write(&orphan, b"renamed but unrecorded").unwrap();
    let staging = data_dir.join(".index-builds/crashed");
    std::fs::create_dir_all(&staging).unwrap();
    std::fs::write(staging.join("startree.9.idx"), b"partial").unwrap();

    let restarted = restart(&data_dir).await;
    assert!(
        !current_file.exists(),
        "the superseded generation is removed at startup"
    );
    assert!(
        directory.join(&next_file).exists(),
        "the recorded generation is kept"
    );
    assert!(!staged.exists(), "a staging leftover is removed");
    assert!(
        !orphan.exists(),
        "an unrecorded renamed file is removed, the record still names the intact generation"
    );
    assert!(
        !data_dir.join(".index-builds").exists(),
        "a crashed build's staging directory is removed at startup"
    );
    assert!(
        !directory
            .join(SidecarKind::StarTree.file_name(None, generation + 1))
            .exists(),
        "nothing new is invented"
    );
    {
        let catalog = restarted.catalog.read().unwrap();
        let rebuilt_segment = &catalog.get_table("sales").unwrap().segments()[0];
        assert_eq!(rebuilt_segment.indexes, rebuilt.indexes);
    }
}

/// A runtime recovery (the refused-DROP restore path) recovers one table but
/// never sweeps: a superseded generation file is left for the next startup.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_runtime_recovery_leaves_superseded_index_files_in_place() {
    let sealed = seal().await;
    let data_dir = sealed.data_dir();
    let segment = &sealed.sales[0];
    let directory = data_dir.join("tables/sales").join(&segment.id);
    let record = IndexRecord::read(&directory)
        .unwrap()
        .expect("the seal records its indexes");
    let current = record.indexes.star_tree.as_ref().expect("star-tree state");
    let superseded = directory.join(SidecarKind::StarTree.file_name(None, current.generation + 1));
    std::fs::copy(directory.join(&current.files[0]), &superseded).unwrap();

    let sink = common::local_warehouse_sink(&data_dir).await;
    let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
    let bitmaps = new_bitmap_registry();
    let pk = flaredb_engine::upsert::new_temporary_pk_index_registry().unwrap();
    let caches = common::RecoveryCaches::new();
    let failures = load_catalog_from_iceberg(&catalog, &sink)
        .await
        .unwrap()
        .failures;
    assert!(failures.is_empty(), "{failures:?}");
    recover_committed_table(
        &data_dir,
        &catalog,
        RecoveryTargets {
            sink: &sink,
            bitmap_registry: &bitmaps,
            pk_index_registry: &pk,
            star_tree_cache: &caches.star_tree,
            inverted_cache: &caches.inverted,
            bloom_cache: &caches.bloom,
            range_cache: None,
            notices: &flaredb_engine::engine::notice::Notices::default(),
        },
        "sales",
    )
    .await
    .unwrap();

    assert!(
        superseded.exists(),
        "runtime recovery must leave superseded index files for the startup sweep"
    );
    assert_eq!(
        catalog
            .read()
            .unwrap()
            .get_table("sales")
            .unwrap()
            .segments()[0]
            .indexes,
        record.indexes,
        "runtime recovery binds the recorded generation unchanged"
    );
}

/// A seal consumes generation 1 in the high-water mark even though nothing
/// advanced it by hand. Delete that kind, restart (the sweep removes its file),
/// and the next build publishes generation 2, not a reused generation 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seal_raises_the_high_water_so_a_delete_then_rebuild_uses_the_next_generation() {
    let sealed = seal().await;
    let data_dir = sealed.data_dir();
    let segment = &sealed.sales[0];
    let directory = data_dir.join("tables/sales").join(&segment.id);
    let seeded = IndexRecord::read(&directory)
        .unwrap()
        .expect("the seal records its indexes");
    let star = seeded.indexes.star_tree.as_ref().expect("star-tree state");
    let sealed_generation = star.generation;
    assert_eq!(
        seeded.indexes.high_water.get(SidecarKind::StarTree),
        sealed_generation,
        "the seal's set() consumed its generation"
    );
    let sealed_file = directory.join(&star.files[0]);

    // Delete the star-tree record through the writer path.
    let restarted = restart(&data_dir).await;
    restarted
        .catalog
        .write()
        .unwrap()
        .set_segment_index("sales", &segment.id, SidecarKind::StarTree, None)
        .unwrap();
    drop(restarted);

    // Restart: the sweep removes the unrecorded file, the mark survives.
    let restarted = restart(&data_dir).await;
    assert!(
        !sealed_file.exists(),
        "the startup sweep removed the cleared generation"
    );
    {
        let catalog = restarted.catalog.read().unwrap();
        let cleared = &catalog.get_table("sales").unwrap().segments()[0];
        assert!(cleared.indexes.star_tree.is_none());
        assert_eq!(
            cleared.indexes.high_water.get(SidecarKind::StarTree),
            sealed_generation,
            "the consumed generation survives the delete and restart"
        );
    }

    // The startup index plan rebuilds it under a later generation.
    let harness = serve(&restarted, &data_dir, sealed.tmp, 1).await;
    let rebuilt = IndexRecord::read(&directory)
        .unwrap()
        .expect("the rebuild records its indexes");
    let rebuilt = rebuilt.indexes.star_tree.as_ref().expect("star-tree state");
    assert!(
        rebuilt.generation > sealed_generation,
        "a consumed generation is never reused"
    );
    assert!(directory.join(&rebuilt.files[0]).exists());
    harness
        .assert_uses_index("SELECT country, SUM(amount) FROM sales GROUP BY country")
        .await;
}

/// A pre-generation `indexes.json` (no generation, no file names) is a cache
/// miss: the segment's indexes are rebuilt at startup, and the old fixed-name
/// files are retired. There is no migration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pre_generation_index_record_is_rebuilt_instead_of_read() {
    let sealed = seal().await;
    let data_dir = sealed.data_dir();
    let segment = &sealed.sales[0];
    let directory = data_dir.join("tables/sales").join(&segment.id);
    let record = IndexRecord::read(&directory)
        .unwrap()
        .expect("the seal records its indexes");
    let current = record.indexes.star_tree.as_ref().expect("star-tree state");
    let old_file = directory.join(&current.files[0]);
    assert!(old_file.exists());

    // Recreate the exact pre-FLA-242 layout: fixed sidecar names and an
    // indexes.json with no format version and no generation/file names.
    let legacy_star = directory.join("startree.idx");
    let legacy_inverted = directory.join("inverted.idx");
    let legacy_range = directory.join("range_amount.idx");
    std::fs::copy(&old_file, &legacy_star).unwrap();
    if let Some(inverted) = record.indexes.inverted.as_ref() {
        std::fs::copy(directory.join(&inverted.files[0]), &legacy_inverted).unwrap();
    }
    if let Some(range) = record.indexes.range.as_ref() {
        std::fs::copy(directory.join(&range.files[0]), &legacy_range).unwrap();
    }
    for state in [
        record.indexes.star_tree.as_ref(),
        record.indexes.inverted.as_ref(),
        record.indexes.range.as_ref(),
    ] {
        if let Some(state) = state {
            for file in &state.files {
                std::fs::remove_file(directory.join(file)).unwrap();
            }
        }
    }
    let old = serde_json::json!({
        "parquet_location": record.parquet_location,
        "row_count": record.row_count,
        "table_uuid": record.table_uuid,
        "star_tree": {
            "config_hash": current.config_hash,
            "size_bytes": current.size_bytes,
            "built_at": current.built_at.to_rfc3339(),
        },
    });
    std::fs::write(
        directory.join(INDEXES_FILENAME),
        serde_json::to_vec_pretty(&old).unwrap(),
    )
    .unwrap();
    assert_eq!(
        IndexRecord::read(&directory).unwrap(),
        None,
        "a pre-generation record is a cache miss"
    );

    let restarted = restart(&data_dir).await;
    {
        let catalog = restarted.catalog.read().unwrap();
        let reset = &catalog.get_table("sales").unwrap().segments()[0];
        assert_eq!(reset.indexes, SegmentIndexes::default());
    }
    assert!(!old_file.exists(), "old generation-named files are swept");
    assert!(
        !legacy_star.exists() && !legacy_inverted.exists() && !legacy_range.exists(),
        "the startup sweep removes the pre-FLA-242 fixed-name files"
    );

    // The startup index plan rebuilds that segment under generation names.
    let harness = serve(&restarted, &data_dir, sealed.tmp, 3).await;
    let rebuilt = IndexRecord::read(&directory)
        .unwrap()
        .expect("the rebuild records its indexes");
    let rebuilt = rebuilt.indexes.star_tree.as_ref().expect("star-tree state");
    assert!(rebuilt.generation > 0, "the rebuild records a generation");
    for file in &rebuilt.files {
        assert!(directory.join(file).exists(), "rebuilt file {file} exists");
    }
    harness
        .assert_uses_index("SELECT country, SUM(amount) FROM sales GROUP BY country")
        .await;
}

/// A corrupt `indexes.json` keeps the pre-FLA-242 behaviour: the record and
/// the segment's index files are retired, and the indexes are rebuilt. It is
/// not read as a legacy record and never trusted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_corrupt_index_record_is_retired_like_before() {
    let sealed = seal().await;
    let data_dir = sealed.data_dir();
    let segment = &sealed.sales[0];
    let directory = data_dir.join("tables/sales").join(&segment.id);
    let record = IndexRecord::read(&directory)
        .unwrap()
        .expect("the seal records its indexes");
    let current = record.indexes.star_tree.as_ref().expect("star-tree state");
    let old_file = directory.join(&current.files[0]);
    assert!(old_file.exists());
    std::fs::write(directory.join(INDEXES_FILENAME), b"{not json").unwrap();
    assert!(matches!(
        IndexRecord::read_state(&directory).unwrap(),
        flaredb_engine::index_state::IndexRecordState::Unreadable
    ));

    let restarted = restart(&data_dir).await;
    {
        let catalog = restarted.catalog.read().unwrap();
        let reset = &catalog.get_table("sales").unwrap().segments()[0];
        assert_eq!(reset.indexes, SegmentIndexes::default());
    }
    assert!(
        !old_file.exists(),
        "a corrupt record retires the segment's sidecars as before"
    );
    assert!(
        !directory.join(INDEXES_FILENAME).exists(),
        "the unreadable record itself is removed"
    );
}

// ---------------------------------------------------------------------------
// FLA-233: table configuration lives in Iceberg table properties
// ---------------------------------------------------------------------------

fn metrics_base_schema() -> Schema {
    Schema::new(vec![
        Field::new("country", DataType::Utf8, false),
        Field::new("code", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
        Field::new(
            "ts",
            DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Millisecond, None),
            false,
        ),
    ])
}

fn initial_transform(length: usize) -> Vec<flaredb_engine::ingestion::transform::TransformConfig> {
    vec![flaredb_engine::ingestion::transform::TransformConfig {
        derived_column: "initial".to_owned(),
        expression: flaredb_engine::ingestion::transform::TransformExpression::Substr {
            column: "country".to_owned(),
            start: 0,
            length,
        },
    }]
}

fn metrics_ingestion(
    topic: &str,
    rows: usize,
) -> flaredb_engine::ingestion::config::IngestionConfig {
    let mut config = flaredb_engine::ingestion::config::IngestionConfig::new(
        "broker:9092".to_owned(),
        topic.to_owned(),
        "metrics".to_owned(),
        format!("group-{topic}"),
    );
    config.max_rows_per_segment = rows;
    config.max_segment_duration = Some(Duration::from_secs(90));
    config.max_segment_bytes = 4 * 1024 * 1024;
    config
}

/// The table `.table` creates from a config file that sets every setting but
/// upsert, which star-tree excludes.
fn metrics_settings() -> TableSettings {
    TableSettings {
        star_tree: Some(star_tree()),
        upsert: None,
        inverted_columns: Some(vec!["country".to_owned()]),
        bloom_columns: Some(bloom()),
        range_columns: Some(vec!["amount".to_owned()]),
        sorted_column: Some("amount".to_owned()),
        no_dictionary_columns: Some(vec!["code".to_owned()]),
        transforms: Some(initial_transform(1)),
        ingestion: Some(metrics_ingestion("events", 1000)),
        merge: Some(flaredb_engine::merge::MergeConfig {
            max_file_rows: std::num::NonZeroU64::new(2_000_000),
            max_file_bytes: None,
        }),
    }
}

fn metrics_batch(rows: &[(&str, &str, i64, i64)]) -> RecordBatch {
    let base = metrics_base_schema();
    let full =
        flaredb_engine::catalog::runtime_schema("metrics", &base, &metrics_settings()).unwrap();
    RecordBatch::try_new(
        full,
        vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
            Arc::new(
                datafusion::arrow::array::TimestampMillisecondArray::from_iter_values(
                    rows.iter().map(|r| r.3),
                ),
            ),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| &r.0[..1]),
            )),
        ],
    )
    .unwrap()
}

/// Every setting is written at creation, changed once through the one write
/// API, and then a restart rebuilds the table,
/// its schema (derived column and millisecond timestamps included) and every
/// setting from Iceberg, and serves a covered `GROUP BY` from the star-tree.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_setting_is_rebuilt_from_iceberg_alone_and_the_index_is_used() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let sink = common::local_warehouse_sink(&data_dir).await;
    let catalog = RwLock::new(Catalog::new(&data_dir));
    sink.create_table(
        &catalog,
        "metrics",
        &metrics_base_schema(),
        metrics_settings(),
    )
    .await
    .unwrap();
    // The Iceberg table exists, with every setting as a property, before any seal.
    let (declared_schema, created) = sink.table_definition("metrics").await.unwrap();
    assert_eq!(
        created.to_properties().unwrap(),
        metrics_settings().to_properties().unwrap()
    );
    assert_eq!(
        declared_schema.field_with_name("ts").unwrap().data_type(),
        &DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Millisecond, None),
        "the declared millisecond precision is kept"
    );
    assert!(declared_schema.field_with_name("initial").is_ok());

    let star = star_tree();
    let inverted = vec!["country".to_owned()];
    for (offset, rows) in [
        (10, vec![("US", "aaa", 10, 1_000), ("US", "bbb", 20, 2_000)]),
        (20, vec![("DE", "ccc", 30, 3_000), ("FR", "ddd", 40, 4_000)]),
    ] {
        let segment = seal_with(
            &sink,
            SealSpec::new(
                &data_dir,
                "metrics",
                metrics_batch(&rows).schema(),
                vec![metrics_batch(&rows)],
                0,
                offset,
            )
            .indexes(SealIndexConfig {
                star_tree: Some(&star),
                inverted_index_columns: Some(&inverted),
                range_index_columns: None,
            }),
        )
        .await;
        catalog
            .write()
            .unwrap()
            .add_segment("metrics", segment)
            .unwrap();
    }

    // Each setting changes once.
    let mut changed_star = star_tree();
    changed_star.max_leaf_records = 3;
    let changes: Vec<Box<dyn FnOnce(&mut TableSettings) + Send>> = vec![
        Box::new(|s| s.inverted_columns = Some(vec!["country".to_owned(), "code".to_owned()])),
        Box::new(|s| {
            s.bloom_columns = Some(vec![BloomFilterColumnConfig {
                column: "country".to_owned(),
                fpp: 0.05,
                ndv: Some(10),
            }]);
        }),
        Box::new(|s| s.range_columns = None),
        Box::new(|s| s.sorted_column = Some("country".to_owned())),
        Box::new(|s| s.no_dictionary_columns = Some(vec!["country".to_owned()])),
        Box::new(move |s| s.star_tree = Some(changed_star)),
        Box::new(|s| s.transforms = Some(initial_transform(2))),
        Box::new(|s| s.ingestion = Some(metrics_ingestion("events-v2", 2000))),
    ];
    let mut expected = metrics_settings();
    for change in changes {
        sink.update_table_config(&catalog, "metrics", change)
            .await
            .unwrap();
        expected = catalog
            .read()
            .unwrap()
            .get_table("metrics")
            .unwrap()
            .settings()
            .clone();
    }
    assert_eq!(
        expected.ingestion.as_ref().map(|i| i.topic.as_str()),
        Some("events-v2")
    );
    assert_eq!(expected.star_tree.as_ref().unwrap().max_leaf_records, 3);
    let expected_schema = Arc::clone(
        catalog
            .read()
            .unwrap()
            .get_table("metrics")
            .unwrap()
            .schema(),
    );
    drop(catalog);
    drop(sink);

    // The restart reads Iceberg alone.
    let restarted = restart(&data_dir).await;
    {
        let catalog = restarted.catalog.read().unwrap();
        let table = catalog.get_table("metrics").unwrap();
        assert_eq!(
            table.settings().to_properties().unwrap(),
            expected.to_properties().unwrap(),
            "every setting matches"
        );
        assert_eq!(table.schema().fields(), expected_schema.fields());
        assert_eq!(table.segments().len(), 2);
    }
    let indexed = index_recovery(&restarted.catalog, &data_dir, "metrics").await;
    assert_eq!(
        indexed, 2,
        "both star-trees were built under the configuration before the change"
    );
    let (ctx, inverted_cache, _providers) = common::create_test_session_with_bitmaps(
        &restarted.catalog,
        &data_dir,
        None,
        None,
        None,
        Arc::clone(&restarted.sink),
        Arc::clone(&restarted.bitmaps),
    );
    let harness = OptimizationTestHarness {
        ctx,
        catalog: Arc::clone(&restarted.catalog),
        mutable_provider: None,
        mutable_segment: None,
        inverted_cache,
        bitmaps: Arc::clone(&restarted.bitmaps),
        tmp_dir: tmp,
    };
    harness
        .assert_uses_index("SELECT country, SUM(amount) FROM metrics GROUP BY country")
        .await;
    assert_eq!(
        rows(
            &harness,
            "SELECT country, SUM(amount) FROM metrics GROUP BY country ORDER BY country"
        )
        .await,
        ["DE,30", "FR,40", "US,30"]
    );
}

/// A change that is not valid commits nothing: not an Iceberg snapshot of the
/// properties, and not a change in memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_invalid_change_is_rejected_and_commits_nothing() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let sink = common::local_warehouse_sink(&data_dir).await;
    let catalog = RwLock::new(Catalog::new(&data_dir));
    sink.create_table(
        &catalog,
        "accounts",
        &accounts_schema(),
        TableSettings {
            upsert: Some(upsert()),
            ..TableSettings::default()
        },
    )
    .await
    .unwrap();
    sink.create_table(
        &catalog,
        "metrics",
        &metrics_base_schema(),
        metrics_settings(),
    )
    .await
    .unwrap();
    let located = |table: &'static str| {
        let sink = &sink;
        async move {
            sink.load_owned_table(table)
                .await
                .unwrap()
                .metadata_location()
                .map(str::to_owned)
        }
    };
    let before_accounts = (
        located("accounts").await,
        catalog
            .read()
            .unwrap()
            .get_table("accounts")
            .unwrap()
            .settings()
            .to_properties()
            .unwrap(),
    );
    let before_metrics = located("metrics").await;

    // Star-tree on an upsert table.
    let error = sink
        .update_table_config(&catalog, "accounts", |s| s.star_tree = Some(star_tree()))
        .await
        .unwrap_err();
    assert!(
        format!("{error:#}").contains("mutually exclusive"),
        "{error:#}"
    );
    // A column the table does not have.
    assert!(
        sink.update_table_config(&catalog, "metrics", |s| {
            s.inverted_columns = Some(vec!["absent".to_owned()]);
        })
        .await
        .is_err()
    );
    // A range index on a column that is not Int64.
    assert!(
        sink.update_table_config(&catalog, "metrics", |s| {
            s.range_columns = Some(vec!["country".to_owned()]);
        })
        .await
        .is_err()
    );
    // Transforms that would change the table's columns.
    let error = sink
        .update_table_config(&catalog, "metrics", |s| {
            s.transforms = Some(vec![
                flaredb_engine::ingestion::transform::TransformConfig {
                    derived_column: "another".to_owned(),
                    expression: flaredb_engine::ingestion::transform::TransformExpression::Substr {
                        column: "country".to_owned(),
                        start: 0,
                        length: 1,
                    },
                },
            ]);
        })
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("columns"), "{error:#}");
    // The unknown table.
    assert!(
        sink.update_table_config(&catalog, "absent", |s| s.sorted_column = None)
            .await
            .is_err()
    );

    assert_eq!(
        located("accounts").await,
        before_accounts.0,
        "no Iceberg commit"
    );
    assert_eq!(
        located("metrics").await,
        before_metrics,
        "no Iceberg commit"
    );
    assert_eq!(
        catalog
            .read()
            .unwrap()
            .get_table("accounts")
            .unwrap()
            .settings()
            .to_properties()
            .unwrap(),
        before_accounts.1,
        "nothing changed in memory"
    );

    // A change that alters no property commits nothing either.
    sink.update_table_config(&catalog, "metrics", |s| {
        s.sorted_column = Some("amount".to_owned())
    })
    .await
    .unwrap();
    assert_eq!(
        located("metrics").await,
        before_metrics,
        "no property changed"
    );
}

/// A table created and never loaded exists after a restart, with its settings.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_that_was_created_and_never_loaded_exists_after_a_restart() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    {
        let sink = common::local_warehouse_sink(&data_dir).await;
        let catalog = RwLock::new(Catalog::new(&data_dir));
        sink.create_table(
            &catalog,
            "accounts",
            &accounts_schema(),
            TableSettings {
                upsert: Some(upsert()),
                ..TableSettings::default()
            },
        )
        .await
        .unwrap();
    }
    let local_catalog_files: Vec<_> = std::fs::read_dir(&data_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .filter(|name| name.to_string_lossy().starts_with("catalog"))
        .collect();
    assert!(
        local_catalog_files.is_empty(),
        "no local catalog file is written: {local_catalog_files:?}"
    );
    let restarted = restart(&data_dir).await;
    let catalog = restarted.catalog.read().unwrap();
    let table = catalog.get_table("accounts").expect("the table exists");
    assert!(table.segments().is_empty());
    assert_eq!(table.upsert_config(), Some(&upsert()));
    assert_eq!(table.schema().fields(), accounts_schema().fields());
}

fn write_parquet(path: &Path, rows: &[(&str, i64)]) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("n", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
        ],
    )
    .unwrap();
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema, None)
            .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// DataFusion reads Parquet strings as `Utf8View`. A table created by the first
/// `.load` keeps exactly that schema across a restart, so the next `.load` of the
/// same kind of file is accepted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_created_by_loading_parquet_loads_again_after_a_restart() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let (first, second) = (tmp.path().join("a.parquet"), tmp.path().join("b.parquet"));
    write_parquet(&first, &[("a", 1), ("b", 2)]);
    write_parquet(&second, &[("c", 3)]);
    let (loaded_schema, _) = flaredb_engine::segment::read_source_batches(&first, None)
        .await
        .unwrap();
    {
        let sink = common::local_warehouse_sink(&data_dir).await;
        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        flaredb_engine::file_load::load_file(
            &catalog,
            &data_dir,
            &first,
            "t",
            &sink,
            &flaredb_engine::file_load::LoadRegistries::temporary().expect("temporary key store"),
        )
        .await
        .unwrap();
    }
    let restarted = restart(&data_dir).await;
    assert_eq!(
        restarted
            .catalog
            .read()
            .unwrap()
            .get_table("t")
            .unwrap()
            .schema()
            .fields(),
        loaded_schema.fields(),
        "the schema the first load declared is the schema after the restart"
    );
    let loaded = flaredb_engine::file_load::load_file(
        &restarted.catalog,
        &data_dir,
        &second,
        "t",
        &restarted.sink,
        &flaredb_engine::file_load::LoadRegistries::temporary().expect("temporary key store"),
    )
    .await
    .unwrap();
    assert_eq!(loaded, 1);
}

// FLA-285: restarting a table whose history holds merges and removed snapshots

/// The rows of `sales`' two first seals and of the save of partition 1, as a
/// merge of those files holds them.
const MERGED_ROWS: [(&str, &str, i64); 6] = [
    ("US", "aaa", 10),
    ("US", "bbb", 20),
    ("DE", "ccc", 30),
    ("DE", "ddd", 40),
    ("FR", "eee", 50),
    ("JP", "fff", 60),
];

/// A merge of `sales` files that is written and indexed but not committed.
struct PreparedMerge {
    replaced: Vec<String>,
    file: iceberg::spec::DataFile,
    id: String,
    indexes: SegmentIndexes,
}

/// Seal one more row of `sales` from `partition`.
async fn seal_sales_row(
    sink: &IcebergSink,
    data_dir: &Path,
    partition: i32,
    offset: i64,
    row: (&str, &str, i64),
) -> SegmentMetadata {
    let (star, inverted, range, bloom) = (star_tree(), inverted(), range(), bloom());
    seal_with(
        sink,
        SealSpec::new(
            data_dir,
            "sales",
            sales_schema(),
            vec![sales_batch(&[row])],
            partition,
            offset,
        )
        .indexes(SealIndexConfig {
            star_tree: Some(&star),
            inverted_index_columns: Some(&inverted),
            range_index_columns: Some(&range),
        })
        .write_config(SegmentWriteConfig {
            bloom_filter_columns: Some(&bloom),
            ..Default::default()
        }),
    )
    .await
}

/// Write the merged file of `replaced` with the normal writer, and build its
/// indexes under its own name before anything is committed.
async fn prepare_merge(
    sink: &IcebergSink,
    data_dir: &Path,
    replaced: &[&SegmentMetadata],
) -> PreparedMerge {
    let bloom = bloom();
    let file = sink
        .write_data_file(
            "sales",
            futures::stream::iter([Ok(sales_batch(&MERGED_ROWS))]),
            SegmentWriteConfig {
                bloom_filter_columns: Some(&bloom),
                ..Default::default()
            },
            RowGroupLimit {
                rows: usize::MAX,
                bytes: usize::MAX,
            },
        )
        .await
        .unwrap();
    let id = flaredb_engine::iceberg_sink::data_file_id(file.file_path()).unwrap();
    let scratch = Arc::new(RwLock::new(Catalog::new(data_dir)));
    load_catalog_from_iceberg(&scratch, sink).await.unwrap();
    scratch
        .write()
        .unwrap()
        .add_segment(
            "sales",
            SegmentMetadata {
                sorted: None,
                id: id.clone(),
                row_count: MERGED_ROWS.len(),
                size_bytes: file.file_size_in_bytes(),
                parquet_location: file.file_path().to_owned(),
                indexes: SegmentIndexes::default(),
            },
        )
        .unwrap();
    assert_eq!(index_recovery(&scratch, data_dir, "sales").await, 3);
    let indexes = scratch
        .read()
        .unwrap()
        .get_table("sales")
        .unwrap()
        .segments()[0]
        .indexes
        .clone();
    PreparedMerge {
        replaced: replaced
            .iter()
            .map(|segment| segment.parquet_location.clone())
            .collect(),
        file,
        id,
        indexes,
    }
}

/// Remove every snapshot of `table` but the current one, through the sink.
async fn remove_old_snapshots(sink: &IcebergSink, table: &str) {
    let loaded = sink.load_owned_table(table).await.unwrap();
    let current = loaded.metadata().current_snapshot_id().unwrap();
    let old: Vec<i64> = loaded
        .metadata()
        .snapshots()
        .map(|snapshot| snapshot.snapshot_id())
        .filter(|id| *id != current)
        .collect();
    assert!(!old.is_empty());
    sink.remove_snapshots(table, &old).await.unwrap();
    let loaded = sink.load_owned_table(table).await.unwrap();
    assert_eq!(loaded.metadata().snapshots().count(), 1);
}

fn segment_ids(restarted: &Restarted, table: &str) -> Vec<String> {
    restarted
        .catalog
        .read()
        .unwrap()
        .get_table(table)
        .unwrap()
        .segments()
        .iter()
        .map(|segment| segment.id.clone())
        .collect()
}

const SALES_BY_COUNTRY: &str =
    "SELECT country, SUM(amount) FROM sales GROUP BY country ORDER BY country";

/// A server killed just after a merge's commit restarts on the merged file.
/// Saves go on top of it, and once the older snapshots are removed the restart
/// still has the merged file with the indexes
/// built for it, the rows, and every partition's position, also of a partition
/// whose only save was merged and removed. A save that committed while the merge
/// was prepared is kept. An upsert table restarts with the same winners.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merged_table_with_removed_snapshots_restarts_with_its_rows_indexes_and_positions() {
    let sealed = seal().await;
    let data_dir = sealed.data_dir();
    let sink = common::local_warehouse_sink(&data_dir).await;
    let quiet = seal_sales_row(&sink, &data_dir, 1, 5, ("JP", "fff", 60)).await;
    let merge = prepare_merge(
        &sink,
        &data_dir,
        &[&sealed.sales[0], &sealed.sales[1], &quiet],
    )
    .await;
    // A save commits while the merge is prepared.
    let during = seal_sales_row(&sink, &data_dir, 0, 30, ("FR", "ggg", 5)).await;
    let merged = sink
        .commit_merge(
            "sales",
            &merge.replaced,
            merge.file.clone(),
            "sales__merge__1",
            None,
        )
        .await
        .unwrap();
    assert_eq!(merged.id, merge.id);
    // A retried commit of the same merge commits nothing more.
    assert_eq!(
        sink.commit_merge(
            "sales",
            &merge.replaced,
            merge.file.clone(),
            "sales__merge__1",
            None
        )
        .await
        .unwrap()
        .url,
        merged.url
    );
    drop(sink);

    // Killed just after the commit: every older snapshot is still there.
    let restarted = restart(&data_dir).await;
    // The merged file keeps the commit order of the files it replaced, which is
    // before the save that committed meanwhile.
    assert_eq!(
        segment_ids(&restarted, "sales"),
        [merged.id.clone(), during.id.clone()]
    );
    assert_eq!(
        restarted
            .catalog
            .read()
            .unwrap()
            .get_table("sales")
            .unwrap()
            .segments()[0]
            .indexes,
        merge.indexes,
        "the indexes are kept"
    );
    let after = seal_sales_row(&restarted.sink, &data_dir, 0, 40, ("DE", "hhh", 1)).await;
    remove_old_snapshots(&restarted.sink, "sales").await;
    remove_old_snapshots(&restarted.sink, "accounts").await;
    // The merge repeated once its snapshot is gone: its file is live, so it is
    // done, and nothing more is committed.
    let snapshot = current_snapshot(&restarted.sink, "sales").await;
    let repeated = restarted
        .sink
        .commit_merge(
            "sales",
            &merge.replaced,
            merge.file,
            "sales__merge__1",
            None,
        )
        .await
        .unwrap();
    assert_eq!(repeated.url, merged.url);
    assert_eq!(current_snapshot(&restarted.sink, "sales").await, snapshot);
    assert!(file_exists(&restarted.sink, "sales", &merged.url).await);
    drop(restarted);

    let restarted = restart(&data_dir).await;
    assert_eq!(
        segment_ids(&restarted, "sales"),
        [merged.id.clone(), during.id.clone(), after.id.clone()]
    );
    let segments = restarted
        .catalog
        .read()
        .unwrap()
        .get_table("sales")
        .unwrap()
        .segments()
        .to_vec();
    assert_eq!(segments[0].indexes, merge.indexes, "the indexes are kept");
    for gone in [&sealed.sales[0], &sealed.sales[1], &quiet] {
        assert!(!data_dir.join("tables/sales").join(&gone.id).exists());
    }
    let watermark = restarted
        .sink
        .committed_watermark("sales")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(watermark.offset(0), Some(40));
    assert_eq!(watermark.offset(1), Some(5), "the quiet partition");

    let harness = serve(&restarted, &data_dir, sealed.tmp, 0).await;
    harness.assert_uses_index(SALES_BY_COUNTRY).await;
    assert_eq!(
        rows(&harness, SALES_BY_COUNTRY).await,
        ["DE,71", "FR,55", "JP,60", "US,30"]
    );
    // `amount` is not in the star-tree: the count is read off the inverted index
    // of `country` and the range index of `amount`.
    let filtered = "SELECT COUNT(*) FROM sales WHERE country = 'DE' AND amount > 35";
    harness.assert_inverted_count(filtered).await;
    assert_eq!(rows(&harness, filtered).await, ["1"]);
    harness
        .assert_uses_index("SELECT COUNT(*) FROM sales WHERE country = 'DE'")
        .await;
    assert_eq!(
        rows(&harness, "SELECT * FROM sales WHERE code = 'ccc'").await,
        ["DE,ccc,30"]
    );
    assert_eq!(
        rows(&harness, "SELECT * FROM accounts ORDER BY id").await,
        ["1,a1", "2,b2", "3,b3", "4,a4"],
        "overwritten rows stay excluded"
    );
}

async fn current_snapshot(sink: &IcebergSink, table: &str) -> Option<i64> {
    let loaded = sink.load_owned_table(table).await.unwrap();
    loaded.metadata().current_snapshot_id()
}

async fn file_exists(sink: &IcebergSink, table: &str, url: &str) -> bool {
    let loaded = sink.load_owned_table(table).await.unwrap();
    loaded.file_io().exists(url).await.unwrap()
}

/// A merge of a file that is not live is refused and removes the file written
/// for it, and no other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_of_a_file_that_is_not_live_removes_its_file() {
    let sealed = seal().await;
    let sink = common::local_warehouse_sink(&sealed.data_dir()).await;
    let file = sink
        .write_data_file(
            "sales",
            futures::stream::iter([Ok(sales_batch(&MERGED_ROWS))]),
            SegmentWriteConfig::default(),
            RowGroupLimit {
                rows: usize::MAX,
                bytes: usize::MAX,
            },
        )
        .await
        .unwrap();
    let url = file.file_path().to_owned();
    assert!(file_exists(&sink, "sales", &url).await);
    let error = sink
        .commit_merge(
            "sales",
            &["gone.parquet".to_owned()],
            file,
            "refused__merge",
            None,
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("not live"), "{error:#}");
    assert!(!file_exists(&sink, "sales", &url).await);
    for segment in &sealed.sales {
        assert!(file_exists(&sink, "sales", &segment.parquet_location).await);
    }
}

/// A server killed just before a merge's commit restarts on the old files, and
/// the index folder of the merged file is removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_that_never_committed_leaves_the_old_files_and_no_index_folder() {
    let sealed = seal().await;
    let data_dir = sealed.data_dir();
    let sink = common::local_warehouse_sink(&data_dir).await;
    let merge = prepare_merge(&sink, &data_dir, &[&sealed.sales[0], &sealed.sales[1]]).await;
    let folder = data_dir.join("tables/sales").join(&merge.id);
    assert!(folder.join(INDEXES_FILENAME).exists());
    drop(sink);

    let restarted = restart(&data_dir).await;
    assert!(!folder.exists(), "no index folder is left behind");
    assert_eq!(
        segment_ids(&restarted, "sales"),
        [sealed.sales[0].id.clone(), sealed.sales[1].id.clone()]
    );
    let harness = serve(&restarted, &data_dir, sealed.tmp, 0).await;
    harness.assert_uses_index(SALES_BY_COUNTRY).await;
    assert_eq!(
        rows(&harness, SALES_BY_COUNTRY).await,
        ["DE,70", "FR,50", "US,30"]
    );
}
