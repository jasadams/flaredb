//! A restart builds every table, its configuration and its segments from Iceberg
//! alone (FLA-231, FLA-233).
//!
//! Each test seals segments through the production seal function over a file
//! catalog, drops every in-memory object, deletes what `catalog.json` says,
//! reopens the data directory and runs the startup step. No Kafka and no
//! containers are involved.

mod common;

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use rust_olap::bitmap_registry::{BitmapRegistry, get_bitmap, new_bitmap_registry};
use rust_olap::catalog::{BloomFilterColumnConfig, Catalog, SegmentMetadata};
use rust_olap::committed_recovery::{
    RecoveryTargets, load_catalog_from_iceberg, recover_committed_tables,
};
use rust_olap::iceberg_sink::{IcebergSink, SegmentWriteConfig};
use rust_olap::indexer::{BackgroundIndexer, IndexAction, IndexJob};
use rust_olap::ingestion::flush::SealIndexConfig;
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use rust_olap::table_settings::TableSettings;
use rust_olap::upsert::{UpsertConfig, UpsertMode};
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
        max_entries: None,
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

/// Seal the two segments of `sales` (star-tree, inverted index and bloom filter
/// on) and the two of `accounts` (an upsert table whose second segment
/// overwrites keys 2 and 3), recording in `catalog.json` only the first
/// `recorded` segments of each table. The sink and the catalog are dropped on
/// return.
async fn seal(recorded: usize) -> Sealed {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let sink = common::local_warehouse_sink(&data_dir).await;
    let catalog = RwLock::new(Catalog::load(&data_dir).unwrap());
    sink.create_table(
        &catalog,
        "sales",
        &sales_schema(),
        TableSettings {
            star_tree: Some(star_tree()),
            inverted_columns: Some(inverted()),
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
                range_index_columns: None,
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
    let mut catalog = catalog.write().unwrap();
    for (table, segments) in [("sales", &sales), ("accounts", &accounts)] {
        for segment in segments.iter().take(recorded) {
            catalog.add_segment(table, segment.clone()).unwrap();
        }
    }
    catalog.save().unwrap();
    drop(catalog);
    Sealed { tmp, sales }
}

/// What a restarted server holds after the startup step.
struct Restarted {
    catalog: Arc<RwLock<Catalog>>,
    sink: Arc<IcebergSink>,
    bitmaps: BitmapRegistry,
    pk: rust_olap::upsert::PkIndexRegistry,
}

/// The caches a restarted server's startup step invalidates.
struct Caches {
    metadata: rust_olap::parquet_metadata_cache::ParquetMetadataCache,
    star_tree: rust_olap::index_cache::StarTreeIndexCache,
    inverted: rust_olap::index_cache::InvertedIndexCache,
    bloom: rust_olap::index_cache::BloomFilterCache,
}

impl Caches {
    fn new() -> Self {
        Self {
            metadata: rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(16),
            star_tree: rust_olap::index_cache::StarTreeIndexCache::new(1 << 20),
            inverted: rust_olap::index_cache::InvertedIndexCache::new(1 << 20),
            bloom: rust_olap::index_cache::BloomFilterCache::new(1 << 20),
        }
    }
}

/// Reopen `data_dir` and run the startup step with fresh in-memory state.
async fn restart(data_dir: &Path) -> Restarted {
    restart_with(data_dir, &Caches::new()).await
}

async fn restart_with(data_dir: &Path, caches: &Caches) -> Restarted {
    let sink = common::local_warehouse_sink(data_dir).await;
    let catalog = Arc::new(RwLock::new(Catalog::load(data_dir).unwrap()));
    let bitmaps = new_bitmap_registry();
    let pk = rust_olap::upsert::new_pk_index_registry();
    let definitions = load_catalog_from_iceberg(&catalog, &sink).await.unwrap();
    assert!(definitions.is_empty(), "{definitions:?}");
    let failures = recover_committed_tables(
        data_dir,
        &catalog,
        RecoveryTargets {
            sink: &sink,
            bitmap_registry: &bitmaps,
            pk_index_registry: &pk,
            parquet_metadata_cache: &caches.metadata,
            star_tree_cache: &caches.star_tree,
            inverted_cache: &caches.inverted,
            bloom_cache: &caches.bloom,
            range_cache: None,
        },
    )
    .await
    .unwrap();
    assert!(failures.is_empty(), "{failures:?}");
    Restarted {
        catalog,
        sink,
        bitmaps,
        pk,
    }
}

/// Remove every segment entry `catalog.json` holds, as a lost or stale file.
fn erase_catalog_segments(data_dir: &Path) {
    let path = data_dir.join("catalog.json");
    let mut json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    for table in json["tables"].as_object_mut().unwrap().values_mut() {
        table["segments"] = serde_json::json!([]);
    }
    std::fs::write(path, serde_json::to_vec(&json).unwrap()).unwrap();
}

/// The queries a restarted server answers, behind the production session over the
/// startup step's registries, with the indexes the restart queues rebuilt.
async fn serve(restarted: &Restarted, data_dir: &Path, tmp: TempDir) -> OptimizationTestHarness {
    let indexed = index_recovery(&restarted.catalog, data_dir, "sales").await;
    assert!(
        indexed > 0,
        "the restart queues the star-tree and inverted rebuilds"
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
        managed: false,
        catalog: Arc::clone(&restarted.catalog),
        mutable_provider: None,
        mutable_segment: None,
        inverted_cache,
        bitmaps: Arc::clone(&restarted.bitmaps),
        tmp_dir: tmp,
    }
}

/// What `recover_indexes` does after the startup step: queue a star-tree and an
/// inverted-index build for each segment of an indexed table that lacks one, and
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
        table
            .segments()
            .iter()
            .flat_map(|segment| {
                let mut jobs = Vec::new();
                if segment.index_config_hash.is_none() {
                    jobs.push(IndexJob {
                        table_name: table_name.to_owned(),
                        segment_id: segment.id.clone(),
                        action: IndexAction::StarTree {
                            config: star.clone(),
                            config_hash: star.config_hash(),
                        },
                    });
                }
                if segment.inverted_index_hash.is_none() {
                    jobs.push(IndexJob {
                        table_name: table_name.to_owned(),
                        segment_id: segment.id.clone(),
                        action: IndexAction::InvertedIndex {
                            config_hash: rust_olap::catalog::compute_inverted_index_hash(&columns),
                            columns: columns.clone(),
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

/// A restart with no segment list on disk answers the same queries, serves a
/// covered `GROUP BY` from the star-tree, prunes an absent value by its bloom
/// filter, and excludes the overwritten rows of the upsert table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_without_a_segment_list_serves_the_same_data_with_the_same_indexes() {
    let sealed = seal(2).await;
    let data_dir = sealed.data_dir();
    erase_catalog_segments(&data_dir);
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
    let harness = serve(&restarted, &data_dir, sealed.tmp).await;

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
            .read()
            .unwrap()
            .iter()
            .collect()
    };
    assert_eq!(valid(&segments[0]), [0]);
    assert_eq!(valid(&segments[1]), [0, 1, 2]);
    assert_eq!(
        restarted.pk.read().unwrap()["accounts"]
            .lock()
            .unwrap()
            .len(),
        4
    );
}

/// A segment committed to Iceberg whose catalog entry was never written (the
/// crash between the commit and the catalog save) is there after the restart.
/// The index files its seal built are not trusted, but the bloom filters inside
/// the committed file are recorded, so no bloom rebuild is queued and the filter
/// still prunes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_committed_segment_missing_from_the_catalog_appears_with_its_bloom_filters() {
    let sealed = seal(1).await;
    let data_dir = sealed.data_dir();
    let recorded = &sealed.sales[0];
    let missing = &sealed.sales[1];
    assert!(recorded.bloom_filter_hash.is_some());
    let restarted = restart(&data_dir).await;
    {
        let catalog = restarted.catalog.read().unwrap();
        let segments = catalog.get_table("sales").unwrap().segments();
        assert_eq!(segments.len(), 2, "the crashed seal's segment appears");
        assert_eq!(
            segments[0], *recorded,
            "a described entry is kept as it was"
        );
        let found = &segments[1];
        assert_eq!(found.id, missing.id);
        assert_eq!(found.parquet_location, missing.parquet_location);
        assert_eq!(found.row_count, missing.row_count);
        assert_eq!(
            found.bloom_filter_hash, missing.bloom_filter_hash,
            "the filters inside the committed file are recorded, not cleared"
        );
        assert!(found.bloom_filter_hash.is_some());
        assert!(
            found.index_config_hash.is_none() && found.inverted_index_hash.is_none(),
            "sidecars with no recorded hash are rebuilt"
        );
    }
    let harness = serve(&restarted, &data_dir, sealed.tmp).await;
    assert_bloom_prunes(&harness).await;
    assert_eq!(rows(&harness, "SELECT COUNT(*) FROM sales").await, ["5"]);
}

/// A table with no bloom config records no bloom hash for a found segment, and a
/// bloom config whose columns the file does not carry records none either.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_found_segment_records_only_the_bloom_filters_its_file_carries() {
    let sealed = seal(0).await;
    let data_dir = sealed.data_dir();
    {
        // The table is now configured for a column the sealed files have no filter on.
        let sink = common::local_warehouse_sink(&data_dir).await;
        let catalog = RwLock::new(Catalog::load(&data_dir).unwrap());
        load_catalog_from_iceberg(&catalog, &sink).await.unwrap();
        sink.update_table_config(&catalog, "sales", |s| {
            s.bloom_columns = Some(vec![BloomFilterColumnConfig {
                column: "country".to_owned(),
                fpp: 0.01,
                ndv: None,
            }]);
        })
        .await
        .unwrap();
    }
    let restarted = restart(&data_dir).await;
    let catalog = restarted.catalog.read().unwrap();
    for segment in catalog.get_table("sales").unwrap().segments() {
        assert_eq!(segment.bloom_filter_hash, None, "{}", segment.id);
    }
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
    let (schema, _) = rust_olap::segment::read_source_batches(&source, None)
        .await
        .unwrap();
    let setup = RwLock::new(Catalog::load(&data_dir).unwrap());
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
    {
        let mut catalog = setup.write().unwrap();
        catalog.add_segment("accounts", loaded.clone()).unwrap();
        for segment in &streamed {
            catalog.add_segment("accounts", segment.clone()).unwrap();
        }
        catalog.save().unwrap();
    }
    drop(sink);
    erase_catalog_segments(&data_dir);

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
            .read()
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
        managed: false,
        catalog: Arc::clone(&restarted.catalog),
        mutable_provider: None,
        mutable_segment: None,
        inverted_cache: Arc::new(rust_olap::index_cache::InvertedIndexCache::new(0)),
        bitmaps: Arc::clone(&restarted.bitmaps),
        tmp_dir: tmp,
    };
    assert_eq!(
        rows(&harness, "SELECT * FROM accounts ORDER BY id").await,
        ["1,l1", "2,s2", "3,s3", "7,t7"]
    );
}

/// A catalog entry that describes another file than the one Iceberg committed
/// under that id loses every index hash, its stale index files are removed and
/// their cache entries dropped before anything is served; the indexes are then
/// rebuilt from the committed file. An entry that still describes its file is
/// kept as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_entry_for_another_file_is_reset_and_its_old_sidecars_retired() {
    let sealed = seal(2).await;
    let data_dir = sealed.data_dir();
    let (stale, kept) = (&sealed.sales[0], &sealed.sales[1]);
    let stale_dir = data_dir.join("tables/sales").join(&stale.id);
    let startree = stale_dir.join("startree.idx");
    let inverted_file = stale_dir.join(rust_olap::inverted_index::INVERTED_INDEX_FILENAME);
    assert!(startree.exists() && inverted_file.exists());
    assert!(stale.index_config_hash.is_some() && stale.inverted_index_hash.is_some());

    // The file's entry now names another object, as after a replaced generation.
    let path = data_dir.join("catalog.json");
    let mut json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    json["tables"]["sales"]["segments"][0]["parquet_location"] =
        serde_json::json!("/an/older/generation.parquet");
    std::fs::write(&path, serde_json::to_vec(&json).unwrap()).unwrap();

    let caches = Caches::new();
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
    {
        let catalog = restarted.catalog.read().unwrap();
        let segments = catalog.get_table("sales").unwrap().segments();
        let reset = &segments[0];
        assert_eq!(reset.id, stale.id);
        assert_eq!(
            reset.parquet_location, stale.parquet_location,
            "the committed file"
        );
        assert!(reset.index_config_hash.is_none());
        assert!(reset.index_size_bytes.is_none() && reset.indexed_at.is_none());
        assert!(reset.inverted_index_hash.is_none() && reset.range_index_hash.is_none());
        assert_eq!(
            reset.bloom_filter_hash, stale.bloom_filter_hash,
            "bloom filters are recorded as the committed file carries them"
        );
        assert_eq!(segments[1], *kept, "a matching entry is kept as it was");
    }

    // The restart rebuilds what was retired from the committed file.
    let harness = serve(&restarted, &data_dir, sealed.tmp).await;
    assert!(startree.exists() && inverted_file.exists());
    harness
        .assert_uses_index("SELECT country, SUM(amount) FROM sales GROUP BY country")
        .await;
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

fn initial_transform(length: usize) -> Vec<rust_olap::ingestion::transform::TransformConfig> {
    vec![rust_olap::ingestion::transform::TransformConfig {
        derived_column: "initial".to_owned(),
        expression: rust_olap::ingestion::transform::TransformExpression::Substr {
            column: "country".to_owned(),
            start: 0,
            length,
        },
    }]
}

fn metrics_ingestion(topic: &str, rows: usize) -> rust_olap::ingestion::config::IngestionConfig {
    let mut config = rust_olap::ingestion::config::IngestionConfig::new(
        "broker:9092".to_owned(),
        topic.to_owned(),
        "metrics".to_owned(),
        format!("group-{topic}"),
    );
    config.max_rows_per_segment = rows;
    config.max_segment_duration = Some(Duration::from_secs(90));
    config.max_segment_bytes = Some(4 * 1024 * 1024);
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
    }
}

fn metrics_batch(rows: &[(&str, &str, i64, i64)]) -> RecordBatch {
    let base = metrics_base_schema();
    let full = rust_olap::catalog::runtime_schema("metrics", &base, &metrics_settings()).unwrap();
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
/// API, and then a restart that has no `catalog.json` at all rebuilds the table,
/// its schema (derived column and millisecond timestamps included) and every
/// setting from Iceberg, and serves a covered `GROUP BY` from the star-tree.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_setting_is_rebuilt_from_iceberg_alone_and_the_index_is_used() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let sink = common::local_warehouse_sink(&data_dir).await;
    let catalog = RwLock::new(Catalog::load(&data_dir).unwrap());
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
    catalog.read().unwrap().save().unwrap();
    drop(catalog);
    drop(sink);

    // The restart has no catalog file: Iceberg is all there is.
    std::fs::remove_file(data_dir.join("catalog.json")).unwrap();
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
    assert!(indexed > 0, "the indexes are rebuilt for the rebuilt table");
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
        managed: false,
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
    let catalog = RwLock::new(Catalog::load(&data_dir).unwrap());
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
            s.transforms = Some(vec![rust_olap::ingestion::transform::TransformConfig {
                derived_column: "another".to_owned(),
                expression: rust_olap::ingestion::transform::TransformExpression::Substr {
                    column: "country".to_owned(),
                    start: 0,
                    length: 1,
                },
            }]);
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
        let catalog = RwLock::new(Catalog::load(&data_dir).unwrap());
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
    assert!(
        !data_dir.join("catalog.json").exists(),
        "nothing local was written"
    );
    let restarted = restart(&data_dir).await;
    let catalog = restarted.catalog.read().unwrap();
    let table = catalog.get_table("accounts").expect("the table exists");
    assert!(table.segments().is_empty());
    assert_eq!(table.upsert_config(), Some(&upsert()));
    assert_eq!(table.schema().fields(), accounts_schema().fields());
}

/// What `catalog.json` says about a table's configuration is not read, and a
/// table it holds that Iceberg does not is not loaded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_catalog_file_neither_configures_a_table_nor_keeps_one_alive() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let sink = common::local_warehouse_sink(&data_dir).await;
    let local = RwLock::new(Catalog::load(&data_dir).unwrap());
    sink.create_table(&local, "sales", &sales_schema(), TableSettings::default())
        .await
        .unwrap();
    {
        // The file says the table has a star-tree, and holds a table of its own.
        let mut file = local.write().unwrap();
        file.apply_config("sales", |s| s.star_tree = Some(star_tree()))
            .unwrap();
        file.create_table("only_in_the_file", accounts_schema())
            .unwrap();
        file.save().unwrap();
    }
    drop(local);
    drop(sink);

    let restarted = restart(&data_dir).await;
    let catalog = restarted.catalog.read().unwrap();
    assert!(
        catalog
            .get_table("sales")
            .unwrap()
            .star_tree_config()
            .is_none(),
        "Iceberg says no star-tree"
    );
    assert!(catalog.get_table("only_in_the_file").is_none());
    assert_eq!(catalog.list_tables(), ["sales"]);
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
    let (loaded_schema, _) = rust_olap::segment::read_source_batches(&first, None)
        .await
        .unwrap();
    {
        let sink = common::local_warehouse_sink(&data_dir).await;
        let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).unwrap()));
        rust_olap::file_load::load_file(
            &catalog,
            &data_dir,
            &first,
            "t",
            &sink,
            &rust_olap::file_load::LoadRegistries::default(),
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
    let loaded = rust_olap::file_load::load_file(
        &restarted.catalog,
        &data_dir,
        &second,
        "t",
        &restarted.sink,
        &rust_olap::file_load::LoadRegistries::default(),
    )
    .await
    .unwrap();
    assert_eq!(loaded, 1);
}
