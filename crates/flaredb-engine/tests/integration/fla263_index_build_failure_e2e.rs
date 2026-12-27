//! FLA-263: an index that cannot be built after the Iceberg commit does not hide
//! the committed rows. The `.load` path; the streaming seal is covered in
//! `kafka_ingest_e2e`.
//!
//! The star-tree build is made to fail with a plain file where its scratch
//! directory goes; every index of a segment with a table directory that cannot be
//! written to.

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::prelude::SessionContext;
use flaredb_engine::bitmap_registry::BitmapRegistry;
use flaredb_engine::catalog::Catalog;
use flaredb_engine::file_load::{LoadRegistries, load_file_reporting};
use flaredb_engine::iceberg_sink::IcebergSink;
use flaredb_engine::index_cache::RangeIndexCache;
use flaredb_engine::index_state::SidecarKind;
use flaredb_engine::indexer::BackgroundIndexer;
use flaredb_engine::query_path::{QueryPath, extract_query_path};
use flaredb_engine::star_tree::StarTreeConfig;
use flaredb_engine::star_tree::config::{AggregationFunction, MetricAggregation};
use flaredb_engine::table_settings::TableSettings;
use flaredb_engine::upsert::{UpsertConfig, UpsertMode};
use tempfile::TempDir;

use crate::common;

fn star_tree() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["name".to_owned()],
        metric_aggregations: vec![MetricAggregation {
            column: "id".to_owned(),
            functions: vec![AggregationFunction::Sum],
        }],
        max_leaf_records: 1,
    }
}

fn upsert() -> UpsertConfig {
    UpsertConfig {
        mode: UpsertMode::Full,
        primary_key_columns: vec!["id".to_owned()],
        comparison_column: None,
    }
}

/// A writer's state over a data directory: the tables, the in-memory
/// registries and an indexer that is not started.
struct Node {
    _tmp: TempDir,
    dir: PathBuf,
    sink: Arc<IcebergSink>,
    catalog: Arc<RwLock<Catalog>>,
    indexer: BackgroundIndexer,
    registries: LoadRegistries,
}

impl Node {
    async fn new() -> Self {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("data");
        let sink = common::local_warehouse_sink(&dir).await;
        let catalog = common::new_harness_catalog(&dir);
        let indexer = BackgroundIndexer::new(Arc::clone(&catalog), dir.clone());
        let registries = LoadRegistries {
            index_queue: indexer.queue(),
            ..LoadRegistries::temporary().unwrap()
        };
        Self {
            _tmp: tmp,
            dir,
            sink,
            catalog,
            indexer,
            registries,
        }
    }

    /// A table `(id Int64, name Utf8, seq Int64)`.
    async fn create(&self, table: &str, settings: TableSettings) {
        if settings.upsert.is_some() {
            self.registries
                .pk_index
                .create_table_index(table, &upsert())
                .unwrap();
        }
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("seq", DataType::Int64, true),
        ]);
        self.sink
            .create_table(&self.catalog, table, &schema, settings)
            .await
            .unwrap();
    }

    /// Load `rows` (`id,name,seq`), returning the row count and the kinds of
    /// index that were not built.
    async fn load(&self, table: &str, rows: &str) -> anyhow::Result<(usize, Vec<SidecarKind>)> {
        let csv = self.dir.parent().unwrap().join(format!("{table}.csv"));
        std::fs::write(&csv, format!("id,name,seq\n{rows}")).unwrap();
        let (loaded, failures) = load_file_reporting(
            &self.catalog,
            &self.dir,
            &csv,
            table,
            &self.sink,
            &self.registries,
        )
        .await?;
        assert!(failures.iter().all(|failure| !failure.cause.is_empty()));
        Ok((
            loaded,
            failures.iter().map(|failure| failure.kind).collect(),
        ))
    }

    fn segments(&self, table: &str) -> Vec<flaredb_engine::catalog::SegmentMetadata> {
        self.catalog
            .read()
            .unwrap()
            .get_table(table)
            .unwrap()
            .segments()
            .to_vec()
    }

    /// Wait until every segment of `table` has `kind`.
    async fn wait_indexed(&self, table: &str, kind: SidecarKind) {
        tokio::time::timeout(Duration::from_secs(60), async {
            while self
                .segments(table)
                .iter()
                .any(|segment| segment.indexes.get(kind).is_none())
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the background indexer builds the missing index");
    }

    /// Wait until a job of `table` has failed in the indexer itself.
    async fn wait_waiting(&self, table: &str) -> String {
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                if let Some((_, error)) = self.indexer.queue().waiting_for_table(table) {
                    // The seal's own cause says "failed to build"; the
                    // indexer's does not.
                    if !error.starts_with("failed to build") {
                        return error;
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the indexer retries the job and fails")
    }

    fn session(&self, range: Option<Arc<RangeIndexCache>>) -> (SessionContext, BitmapRegistry) {
        let bitmaps = Arc::clone(&self.registries.bitmaps);
        let (ctx, _, _) = common::create_test_session_with_bitmaps(
            &self.catalog,
            &self.dir,
            range,
            None,
            None,
            Arc::clone(&self.sink),
            Arc::clone(&bitmaps),
        );
        (ctx, bitmaps)
    }
}

/// Make the star-tree build fail, and put it right again.
fn block_star_tree(dir: &Path) -> impl FnOnce() + use<> {
    let scratch = dir.join(".index-builds");
    std::fs::write(&scratch, "in the way").unwrap();
    move || std::fs::remove_file(scratch).unwrap()
}

/// Make every index of the table's next segments fail, and put it right again.
fn block_table_dir(dir: &Path, table: &str) -> impl FnOnce() + use<> {
    let table_dir = dir.join("tables").join(table);
    std::fs::create_dir_all(&table_dir).unwrap();
    std::fs::set_permissions(&table_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    move || {
        std::fs::set_permissions(&table_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
}

async fn path(ctx: &SessionContext, sql: &str) -> flaredb_engine::query_path::QueryPathInfo {
    let plan = ctx.sql(sql).await.unwrap().create_physical_plan().await;
    extract_query_path(&plan.unwrap())
}

async fn assert_uses_index(ctx: &SessionContext, sql: &str) {
    let info = path(ctx, sql).await;
    assert_eq!(info.path, QueryPath::SegmentQuery, "{sql}: {info:?}");
    assert_eq!(info.scan_segments, 0, "{sql}: {info:?}");
    assert!(info.indexed_segments > 0, "{sql}: {info:?}");
}

const SUMS: &str = "SELECT name, SUM(id) FROM t GROUP BY name ORDER BY name";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_load_whose_star_tree_fails_is_visible_at_once_and_indexed_later() {
    let mut node = Node::new().await;
    node.create(
        "t",
        TableSettings {
            star_tree: Some(star_tree()),
            ..Default::default()
        },
    )
    .await;
    let unblock = block_star_tree(&node.dir);

    let loaded = node.load("t", "1,a,1\n2,b,2\n3,a,3\n").await.unwrap();
    assert_eq!(loaded, (3, vec![SidecarKind::StarTree]));
    assert_eq!(node.segments("t").len(), 1);
    assert_eq!(node.sink.committed_data_files("t").await.unwrap().len(), 1);
    assert!(node.segments("t")[0].indexes.star_tree.is_none());
    let (ctx, _) = node.session(None);
    assert_eq!(common::query_rows(&ctx, SUMS).await, ["a,4", "b,2"]);
    assert_eq!(path(&ctx, SUMS).await.indexed_segments, 0);

    // The cause stays: the indexer fails too, and waits without blocking
    // shutdown.
    node.indexer.start();
    node.wait_waiting("t").await;
    assert_eq!(node.indexer.pending_for_table("t"), 1);
    assert!(node.segments("t")[0].indexes.star_tree.is_none());
    tokio::time::timeout(Duration::from_secs(2), node.indexer.shutdown())
        .await
        .expect("shutdown does not wait out a retry delay");

    node.load("t", "4,b,4\n").await.unwrap();
    node.indexer.start();
    unblock();
    node.wait_indexed("t", SidecarKind::StarTree).await;

    let (ctx, _) = node.session(None);
    assert_uses_index(&ctx, SUMS).await;
    assert_eq!(common::query_rows(&ctx, SUMS).await, ["a,4", "b,6"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_load_whose_inverted_and_range_indexes_fail_builds_both_later() {
    let mut node = Node::new().await;
    node.create(
        "t",
        TableSettings {
            inverted_columns: Some(vec!["name".to_owned()]),
            range_columns: Some(vec!["seq".to_owned()]),
            ..Default::default()
        },
    )
    .await;
    let unblock = block_table_dir(&node.dir, "t");

    let loaded = node.load("t", "1,a,1\n2,b,2\n3,a,3\n").await.unwrap();
    assert_eq!(loaded, (3, vec![SidecarKind::Inverted, SidecarKind::Range]));
    let count = "SELECT COUNT(*) FROM t WHERE name = 'a'";
    let filtered = "SELECT id FROM t WHERE seq > 1 ORDER BY id";
    let (ctx, _) = node.session(None);
    assert_eq!(common::query_rows(&ctx, count).await, ["2"]);
    assert_eq!(common::query_rows(&ctx, filtered).await, ["2", "3"]);

    node.indexer.start();
    unblock();
    node.wait_indexed("t", SidecarKind::Inverted).await;
    node.wait_indexed("t", SidecarKind::Range).await;

    let range = Arc::new(RangeIndexCache::new(1 << 20));
    let (ctx, _) = node.session(Some(Arc::clone(&range)));
    assert_eq!(path(&ctx, count).await.path, QueryPath::InvertedCount);
    assert_eq!(common::query_rows(&ctx, count).await, ["2"]);
    assert_eq!(common::query_rows(&ctx, filtered).await, ["2", "3"]);
    assert!(range.miss_count() > 0, "the rebuilt range index is read");
    node.indexer.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_index_that_builds_is_used_while_another_one_is_missing() {
    let node = Node::new().await;
    node.create(
        "t",
        TableSettings {
            star_tree: Some(star_tree()),
            inverted_columns: Some(vec!["name".to_owned()]),
            ..Default::default()
        },
    )
    .await;
    let _unblock = block_star_tree(&node.dir);

    let loaded = node.load("t", "1,a,1\n2,b,2\n3,a,3\n").await.unwrap();
    assert_eq!(loaded, (3, vec![SidecarKind::StarTree]));

    assert!(node.segments("t")[0].indexes.inverted.is_some());
    let (ctx, inverted, _) = common::create_test_session_with_bitmaps(
        &node.catalog,
        &node.dir,
        None,
        None,
        None,
        Arc::clone(&node.sink),
        Arc::clone(&node.registries.bitmaps),
    );
    let filtered = "SELECT id FROM t WHERE name = 'a' ORDER BY id";
    assert_eq!(common::query_rows(&ctx, filtered).await, ["1", "3"]);
    assert!(inverted.miss_count() > 0, "the inverted index is read");
}

/// A failing job holds up nothing else, and goes away with its configuration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failing_job_does_not_block_other_tables_and_is_dropped_when_stale() {
    let mut node = Node::new().await;
    for table in ["t", "other"] {
        node.create(
            table,
            TableSettings {
                inverted_columns: Some(vec!["name".to_owned()]),
                ..Default::default()
            },
        )
        .await;
    }
    let _keep_blocked = block_table_dir(&node.dir, "t");
    let unblock_other = block_table_dir(&node.dir, "other");
    node.load("t", "1,a,1\n").await.unwrap();
    node.load("other", "1,a,1\n").await.unwrap();
    unblock_other();

    node.indexer.start();
    node.wait_indexed("other", SidecarKind::Inverted).await;
    assert_eq!(node.indexer.pending_for_table("t"), 1);

    node.sink
        .update_table_config(&node.catalog, "t", |settings| {
            settings.inverted_columns = None;
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(60), async {
        while node.indexer.pending_for_table("t") > 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a job of a configuration that is gone is dropped");
    node.indexer.shutdown().await;
}

/// The last row of a file wins its key, also on a sorted table: a key repeated
/// inside one file and across two answers the same as after a rebuild from
/// Iceberg.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_load_whose_index_fails_shows_each_key_once_as_a_restart_does() {
    let mut node = Node::new().await;
    node.create(
        "t",
        TableSettings {
            upsert: Some(upsert()),
            sorted_column: Some("seq".to_owned()),
            inverted_columns: Some(vec!["name".to_owned()]),
            ..Default::default()
        },
    )
    .await;
    let unblock = block_table_dir(&node.dir, "t");

    // The file's last row of key 1 is `b`, though `c` sorts after it by `seq`.
    let first = node.load("t", "1,c,30\n2,a,10\n1,b,20\n").await.unwrap();
    assert_eq!(first, (2, vec![SidecarKind::Inverted]));
    let second = node.load("t", "3,z,9\n2,y,7\n").await.unwrap();
    assert_eq!(second, (2, vec![SidecarKind::Inverted]));

    let all = "SELECT id, name, seq FROM t ORDER BY id";
    let expected = ["1,b,20", "2,y,7", "3,z,9"];
    let count = "SELECT COUNT(*) FROM t WHERE name = 'a'";
    let (ctx, _) = node.session(None);
    assert_eq!(common::query_rows(&ctx, all).await, expected);
    assert_eq!(
        common::query_rows(&ctx, count).await,
        ["0"],
        "the replaced row is gone"
    );

    // A restart before the index is built: rebuilt from Iceberg alone.
    unblock();
    let restarted =
        common::recover_from_iceberg(&node.dir, &node.sink, &common::RecoveryCaches::new()).await;
    let (after, _, _) = common::create_test_session_with_bitmaps(
        &restarted.catalog,
        &node.dir,
        None,
        None,
        None,
        Arc::clone(&node.sink),
        restarted.bitmaps,
    );
    assert_eq!(common::query_rows(&after, all).await, expected);

    node.indexer.start();
    node.wait_indexed("t", SidecarKind::Inverted).await;
    let (ctx, _) = node.session(None);
    assert_eq!(path(&ctx, count).await.path, QueryPath::InvertedCount);
    assert_eq!(common::query_rows(&ctx, count).await, ["0"]);
    assert_eq!(common::query_rows(&ctx, all).await, expected);
    node.indexer.shutdown().await;
}

/// A record that names an index file which never reached the disk is not
/// trusted at startup.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recorded_index_whose_file_is_missing_is_not_there_after_a_restart() {
    let node = Node::new().await;
    node.create(
        "t",
        TableSettings {
            inverted_columns: Some(vec!["name".to_owned()]),
            range_columns: Some(vec!["seq".to_owned()]),
            ..Default::default()
        },
    )
    .await;
    node.load("t", "1,a,1\n").await.unwrap();
    let segment = node.segments("t").remove(0);
    let file = &segment.indexes.inverted.as_ref().unwrap().files[0];
    std::fs::remove_file(node.dir.join("tables/t").join(&segment.id).join(file)).unwrap();

    let restarted =
        common::recover_from_iceberg(&node.dir, &node.sink, &common::RecoveryCaches::new()).await;

    let indexes = restarted
        .catalog
        .read()
        .unwrap()
        .get_table("t")
        .unwrap()
        .segments()[0]
        .indexes
        .clone();
    assert!(indexes.inverted.is_none());
    assert!(indexes.range.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_commit_fails_the_load_and_publishes_nothing() {
    let node = Node::new().await;
    node.create("t", TableSettings::default()).await;
    let data = node.dir.join("warehouse/flaredb/t/data");
    std::fs::create_dir_all(&data).unwrap();
    std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o555)).unwrap();

    let error = node.load("t", "1,a,1\n").await.unwrap_err();
    std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o755)).unwrap();

    assert!(
        format!("{error:#}").contains("Iceberg commit failed"),
        "{error:#}"
    );
    assert!(node.segments("t").is_empty());
}

/// Iceberg stores `Int16`, `UInt32` and millisecond timestamps as wider types. An
/// index rebuilt from the local data file is the one the seal would have built.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rebuild_from_a_local_file_builds_the_same_index_as_the_seal() {
    use datafusion::arrow::array::{
        Int16Array, RecordBatch, TimestampMillisecondArray, UInt32Array,
    };
    use datafusion::arrow::datatypes::TimeUnit;

    let mut node = Node::new().await;
    let schema = Arc::new(Schema::new(vec![
        Field::new("small", DataType::Int16, true),
        Field::new("count", DataType::UInt32, true),
        Field::new("at", DataType::Timestamp(TimeUnit::Millisecond, None), true),
    ]));
    let settings = || TableSettings {
        star_tree: Some(StarTreeConfig {
            dimensions_split_order: vec!["small".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "count".to_owned(),
                functions: vec![AggregationFunction::Sum, AggregationFunction::Max],
            }],
            max_leaf_records: 1,
        }),
        inverted_columns: Some(vec!["at".to_owned(), "small".to_owned()]),
        ..Default::default()
    };
    let file = node.dir.parent().unwrap().join("typed.parquet");
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int16Array::from(vec![1, 2, 1])),
            Arc::new(UInt32Array::from(vec![10, 20, 30])),
            Arc::new(TimestampMillisecondArray::from(vec![1000, 2000, 3000])),
        ],
    )
    .unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&file).unwrap(),
        Arc::clone(&schema),
        None,
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    for table in ["sealed", "rebuilt"] {
        node.sink
            .create_table(&node.catalog, table, &schema, settings())
            .await
            .unwrap();
    }
    let unblock = block_table_dir(&node.dir, "rebuilt");
    for table in ["sealed", "rebuilt"] {
        load_file_reporting(
            &node.catalog,
            &node.dir,
            &file,
            table,
            &node.sink,
            &node.registries,
        )
        .await
        .unwrap();
    }

    node.indexer.start();
    unblock();
    node.wait_indexed("rebuilt", SidecarKind::StarTree).await;
    node.wait_indexed("rebuilt", SidecarKind::Inverted).await;
    node.indexer.shutdown().await;

    for kind in [SidecarKind::StarTree, SidecarKind::Inverted] {
        let [sealed, rebuilt] = ["sealed", "rebuilt"].map(|table| {
            let segment = node.segments(table).remove(0);
            let file = &segment.indexes.get(kind).unwrap().files[0];
            std::fs::read(
                node.dir
                    .join("tables")
                    .join(table)
                    .join(&segment.id)
                    .join(file),
            )
            .unwrap()
        });
        assert_eq!(sealed, rebuilt, "{kind:?}");
    }
}

/// Iceberg stores a `Date64` as a date: the keys a `.load` publishes are the
/// ones a read of its file gives, so two times on one day are one key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_load_decides_a_date64_key_as_a_restart_does() {
    let node = Node::new().await;
    let config = UpsertConfig {
        primary_key_columns: vec!["day".to_owned()],
        ..upsert()
    };
    node.registries
        .pk_index
        .create_table_index("t", &config)
        .unwrap();
    let schema = Schema::new(vec![
        Field::new("day", DataType::Date64, true),
        Field::new("name", DataType::Utf8, true),
    ]);
    node.sink
        .create_table(
            &node.catalog,
            "t",
            &schema,
            TableSettings {
                upsert: Some(config),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let csv = node.dir.parent().unwrap().join("t.csv");
    std::fs::write(
        &csv,
        "day,name\n2024-01-01T10:00:00,a\n2024-01-01T12:00:00,b\n",
    )
    .unwrap();
    load_file_reporting(
        &node.catalog,
        &node.dir,
        &csv,
        "t",
        &node.sink,
        &node.registries,
    )
    .await
    .unwrap();

    let names = "SELECT name FROM t";
    let (ctx, _) = node.session(None);
    assert_eq!(common::query_rows(&ctx, names).await, ["b"]);
    let restarted =
        common::recover_from_iceberg(&node.dir, &node.sink, &common::RecoveryCaches::new()).await;
    let (after, _, _) = common::create_test_session_with_bitmaps(
        &restarted.catalog,
        &node.dir,
        None,
        None,
        None,
        Arc::clone(&node.sink),
        restarted.bitmaps,
    );
    assert_eq!(common::query_rows(&after, names).await, ["b"]);
}

/// The cause that kept a segment's directory from being made can outlast a
/// restart: the committed rows are still served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_serves_a_segment_that_has_no_directory() {
    let node = Node::new().await;
    node.create(
        "t",
        TableSettings {
            inverted_columns: Some(vec!["name".to_owned()]),
            ..Default::default()
        },
    )
    .await;
    let unblock = block_table_dir(&node.dir, "t");
    node.load("t", "1,a,1\n2,b,2\n").await.unwrap();

    let restarted =
        common::recover_from_iceberg(&node.dir, &node.sink, &common::RecoveryCaches::new()).await;
    let (after, _, _) = common::create_test_session_with_bitmaps(
        &restarted.catalog,
        &node.dir,
        None,
        None,
        None,
        Arc::clone(&node.sink),
        restarted.bitmaps,
    );
    assert_eq!(
        common::query_rows(&after, "SELECT id FROM t ORDER BY id").await,
        ["1", "2"]
    );
    unblock();
}
