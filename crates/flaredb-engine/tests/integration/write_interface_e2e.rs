//! A program writing its own rows through `flaredb_engine::write`, with no
//! stream connector and no broker.

use crate::common::query_rows;
use crate::common::step_catalog::StepCatalog;
use crate::embedding_e2e::totals_from_the_star_tree;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::array::{Array, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use flaredb_engine::engine::streaming::{IngestionRequest, ReadAheadArg};
use flaredb_engine::engine::{Engine, EngineOptions};
use flaredb_engine::health::{RecoveryStatus, status_nonblocking};
use flaredb_engine::iceberg_file_catalog::FileCatalog;
use flaredb_engine::iceberg_sink::IcebergSink;
use flaredb_engine::ingestion::config::IngestionConfig;
use flaredb_engine::ingestion::transform::{TransformConfig, TransformExpression};
use flaredb_engine::star_tree::StarTreeConfig;
use flaredb_engine::star_tree::config::{AggregationFunction, MetricAggregation};
use flaredb_engine::table_settings::TableSettings;
use flaredb_engine::upsert::{UpsertConfig, UpsertMode};
use flaredb_engine::write::{PartitionWriter, SegmentLimits, TableWriter, WriteError};
use futures::TryStreamExt;
use iceberg::io::{FileIOBuilder, LocalFsStorageFactory};
use iceberg::{Catalog as _, NamespaceIdent};
use tempfile::TempDir;

const SOURCE: &str = "events";

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("city", DataType::Utf8, false),
        Field::new("population", DataType::Int64, false),
    ]))
}

fn batch(rows: &[(&str, i64)]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
        ],
    )
    .unwrap()
}

/// An engine whose saves go through a catalog that can hold a commit.
struct Database {
    _dir: TempDir,
    engine: Engine,
    sink: Arc<IcebergSink>,
    commits: Arc<StepCatalog>,
}

impl Database {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut engine = Engine::open(EngineOptions::new(dir.path().join("data")))
            .await
            .unwrap();
        // The same file catalog the engine would open, in a place of its own.
        let warehouse = dir.path().join("held-warehouse");
        std::fs::create_dir_all(&warehouse).unwrap();
        let commits = StepCatalog::new(Arc::new(
            FileCatalog::open(
                &dir.path().join("held-catalog"),
                warehouse.to_str().unwrap(),
                FileIOBuilder::new(Arc::new(LocalFsStorageFactory)).build(),
            )
            .unwrap(),
        ));
        commits
            .create_namespace(&NamespaceIdent::new("flaredb".to_owned()), HashMap::new())
            .await
            .unwrap();
        let sink = Arc::new(IcebergSink::with_catalog(
            Arc::clone(&commits) as _,
            "flaredb",
        ));
        engine.parts().3.iceberg_sink = Arc::clone(&sink);
        Self {
            _dir: dir,
            engine,
            sink,
            commits,
        }
    }

    async fn create(&mut self, table: &str, upsert: bool) {
        let settings = TableSettings {
            upsert: upsert.then(|| UpsertConfig {
                mode: UpsertMode::Full,
                primary_key_columns: vec!["city".to_owned()],
                comparison_column: None,
            }),
            ..TableSettings::default()
        };
        self.engine
            .create_table(table, &schema(), settings)
            .await
            .unwrap();
    }

    async fn writer(&mut self, table: &str, limits: SegmentLimits) -> TableWriter {
        self.engine
            .open_writer(table, SOURCE, limits)
            .await
            .unwrap()
    }

    /// `city=population` of every row Iceberg holds, sorted.
    async fn saved(&self, table: &str) -> Vec<String> {
        saved(&self.sink, table).await
    }
}

async fn saved(sink: &IcebergSink, table: &str) -> Vec<String> {
    let batches: Vec<RecordBatch> = sink
        .load_owned_table(table)
        .await
        .unwrap()
        .scan()
        .build()
        .unwrap()
        .to_arrow(iceberg::arrow::ArrowReaderOptions::default())
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let city = datafusion::arrow::compute::cast(
            batch.column_by_name("city").unwrap(),
            &DataType::Utf8,
        )
        .unwrap();
        let city = city.as_any().downcast_ref::<StringArray>().unwrap();
        let population = batch
            .column_by_name("population")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        rows.extend(
            (0..batch.num_rows())
                .map(|row| format!("{}={}", city.value(row), population.value(row))),
        );
    }
    rows.sort();
    rows
}

fn partitions(writer: &TableWriter, count: i32) -> Vec<PartitionWriter> {
    writer.open_partitions(0..count).unwrap()
}

/// A caller that gives up on a flush while its commit is in flight must not
/// leave rows that are committed and still unpublished: the next save would
/// commit them a second time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_dropped_mid_commit_saves_each_row_once() {
    for (table, upsert, expected) in [
        ("appended", false, &["a=1", "a=2", "b=1"][..]),
        ("upserted", true, &["a=2", "b=1"][..]),
    ] {
        let mut database = Database::new().await;
        database.create(table, upsert).await;
        let writer = database.writer(table, SegmentLimits::default()).await;
        let partition = partitions(&writer, 1).remove(0);
        partition.write(&batch(&[("a", 1)]), 0).await.unwrap();

        let (held, release) = database.commits.hold_after_next_update();
        tokio::select! {
            result = writer.flush() => panic!("the commit is held: {result:?}"),
            reached = held => reached.unwrap(),
        }
        // The old code dropped the commit with the flush, so nothing listens.
        let _ = release.send(());

        partition
            .write(&batch(&[("a", 2), ("b", 1)]), 2)
            .await
            .unwrap();
        writer.flush().await.unwrap();
        assert_eq!(database.saved(table).await, expected, "{table}");
        assert_eq!(partition.saved_offset(), Some(2));
        database.engine.shutdown().await;
    }
}

/// Every write that returned `Ok` is in Iceberg after `close`, including one
/// made through a clone while the close was saving.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_during_close_is_refused_or_saved() {
    let mut database = Database::new().await;
    database.create("closing", false).await;
    let writer = database.writer("closing", SegmentLimits::default()).await;
    let parts = partitions(&writer, 2);
    parts[1].write(&batch(&[("before", 1)]), 0).await.unwrap();

    let (held, release) = database.commits.hold_after_next_update();
    let (closed, during) = tokio::join!(writer.close(), async {
        held.await.unwrap();
        // Partition 0 has been passed over already.
        let during = parts[0].write(&batch(&[("during", 2)]), 0).await;
        release.send(()).unwrap();
        during
    });
    closed.unwrap();
    assert!(matches!(during, Err(WriteError::Closed)), "{during:?}");
    assert_eq!(database.saved("closing").await, ["before=1"]);
    database.engine.shutdown().await;
}

/// A close that is given up on does not reopen a writer another close is still
/// saving.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_close_leaves_another_close_refusing_writes() {
    let mut database = Database::new().await;
    database.create("closed_twice", false).await;
    let writer = database
        .writer("closed_twice", SegmentLimits::default())
        .await;
    let parts = partitions(&writer, 2);
    parts[1].write(&batch(&[("before", 1)]), 0).await.unwrap();

    let (held, release) = database.commits.hold_after_next_update();
    let mut first = Box::pin(writer.close());
    tokio::select! {
        result = &mut first => panic!("the commit is held: {result:?}"),
        reached = held => reached.unwrap(),
    }
    let second = writer.clone();
    let second = tokio::spawn(async move { second.close().await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    // The second is waiting behind the held save; the first gives up.
    drop(first);
    // Partition 0 has been passed over by the close still running.
    let during = parts[0].write(&batch(&[("during", 2)]), 0).await;
    release.send(()).unwrap();
    second.await.unwrap().unwrap();
    assert!(matches!(during, Err(WriteError::Closed)), "{during:?}");
    assert_eq!(database.saved("closed_twice").await, ["before=1"]);
    database.engine.shutdown().await;
}

/// A save that panics fails the writer also when its caller has stopped
/// waiting: how far it got is unknown.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_panic_in_a_save_nobody_is_waiting_for_fails_the_writer() {
    let mut database = Database::new().await;
    database.create("panicked", false).await;
    let writer = database.writer("panicked", SegmentLimits::default()).await;
    let partition = partitions(&writer, 1).remove(0);
    partition.write(&batch(&[("a", 1)]), 0).await.unwrap();

    let (reached, committing) = tokio::sync::oneshot::channel();
    let (given_up, gone) = std::sync::mpsc::channel();
    database.commits.before_next_update(move || {
        reached.send(()).unwrap();
        gone.recv().unwrap();
        panic!("injected into a save");
    });
    tokio::select! {
        result = writer.flush() => panic!("the commit is held: {result:?}"),
        reached = committing => reached.unwrap(),
    }
    given_up.send(()).unwrap();

    let after = partition.write(&batch(&[("b", 1)]), 1).await;
    assert!(matches!(after, Err(WriteError::Failed(_))), "{after:?}");
    assert_eq!(partition.saved_offset(), None);
    database.engine.shutdown().await;
}

/// A save that waited its turn behind one that failed writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_save_queued_behind_a_failed_save_writes_nothing() {
    let mut database = Database::new().await;
    database.create("queued", false).await;
    let writer = database.writer("queued", SegmentLimits::default()).await;
    let partitions = partitions(&writer, 2);
    for partition in &partitions {
        partition.write(&batch(&[("a", 1)]), 0).await.unwrap();
    }

    let (reached, committing) = tokio::sync::oneshot::channel();
    let (queued, second_is_queued) = std::sync::mpsc::channel();
    database.commits.before_next_update(move || {
        reached.send(()).unwrap();
        second_is_queued.recv().unwrap();
        panic!("injected into a save");
    });
    let (first, second) = tokio::join!(partitions[0].flush(), async {
        committing.await.unwrap();
        let waiting = partitions[1].flush();
        tokio::pin!(waiting);
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut waiting)
                .await
                .is_err(),
            "the save did not wait its turn"
        );
        queued.send(()).unwrap();
        waiting.await
    });

    assert!(matches!(first, Err(WriteError::Failed(_))), "{first:?}");
    assert!(matches!(second, Err(WriteError::Failed(_))), "{second:?}");
    assert_eq!(partitions[1].saved_offset(), None);
    assert!(!partitions[1].stats().save_failed());
    assert_eq!(database.saved("queued").await, Vec::<String>::new());
    database.engine.shutdown().await;
}

/// A save whose caller stopped waiting is still running: stopping or dropping
/// its table waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_and_a_drop_wait_for_a_save_nobody_is_waiting_for() {
    for drop_the_table in [false, true] {
        let mut database = Database::new().await;
        database.create("saving", false).await;
        let writer = database.writer("saving", SegmentLimits::default()).await;
        partitions(&writer, 1)[0]
            .write(&batch(&[("a", 1)]), 0)
            .await
            .unwrap();

        let (held, release) = database.commits.hold_after_next_update();
        tokio::select! {
            result = writer.flush() => panic!("the commit is held: {result:?}"),
            reached = held => reached.unwrap(),
        }
        {
            let engine = &mut database.engine;
            let mut ending = Box::pin(async move {
                if drop_the_table {
                    engine.drop_table("saving").await
                } else {
                    engine.stop_ingestion("saving").await
                }
            });
            assert!(
                tokio::time::timeout(Duration::from_millis(200), &mut ending)
                    .await
                    .is_err(),
                "did not wait for the save, drop: {drop_the_table}"
            );
            release.send(()).unwrap();
            ending.await.unwrap();
        }
        if !drop_the_table {
            assert_eq!(database.saved("saving").await, ["a=1"]);
        }
        database.engine.shutdown().await;
    }
}

/// The same for the engine's shutdown.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_during_shutdown_is_refused_or_saved() {
    let mut database = Database::new().await;
    database.create("stopping", false).await;
    let writer = database.writer("stopping", SegmentLimits::default()).await;
    let parts = partitions(&writer, 2);
    parts[1].write(&batch(&[("before", 1)]), 0).await.unwrap();

    let (held, release) = database.commits.hold_after_next_update();
    let ((), during) = tokio::join!(database.engine.shutdown(), async {
        held.await.unwrap();
        let during = parts[0].write(&batch(&[("during", 2)]), 0).await;
        release.send(()).unwrap();
        during
    });
    assert!(matches!(during, Err(WriteError::Closed)), "{during:?}");
    assert_eq!(saved(&database.sink, "stopping").await, ["before=1"]);
}

/// Segments are sized by the rows written, not by the buffers a slice shares
/// with the batch it was cut from.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slices_of_a_large_batch_fill_segments_like_separate_batches() {
    const SLICES: usize = 100;
    const ROWS: usize = 100;
    let cities: Vec<String> = (0..SLICES * ROWS)
        .map(|row| format!("{row:0>200}"))
        .collect();
    let rows: Vec<(&str, i64)> = cities.iter().map(|city| (city.as_str(), 1)).collect();
    let whole = batch(&rows);
    let limits = SegmentLimits {
        max_bytes: 1024 * 1024,
        ..SegmentLimits::default()
    };
    assert!(whole.get_array_memory_size() as u64 > limits.max_bytes);

    let mut database = Database::new().await;
    let mut saves = Vec::new();
    for (table, sliced) in [("sliced", true), ("separate", false)] {
        database.create(table, false).await;
        let writer = database.writer(table, limits).await;
        let partition = partitions(&writer, 1).remove(0);
        for (offset, chunk) in (0..).zip(rows.chunks(ROWS)) {
            let piece = if sliced {
                whole.slice(usize::try_from(offset).unwrap() * ROWS, ROWS)
            } else {
                batch(chunk)
            };
            partition.write(&piece, offset).await.unwrap();
        }
        writer.flush().await.unwrap();
        saves.push(partition.stats().saves());
    }
    assert_eq!(saves[0], saves[1]);
    assert!(saves[0] < 10, "{saves:?}");
    database.engine.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn open_writer_checks_its_source_limits_and_table() {
    let mut database = Database::new().await;
    database.create("t", false).await;

    for source in ["", "a:b", "a=b", "a,b"] {
        let error = database
            .engine
            .open_writer("t", source, SegmentLimits::default())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("source"), "{source}: {error:#}");
    }
    let default = SegmentLimits::default();
    for limits in [
        SegmentLimits {
            max_rows: 1,
            ..default
        },
        SegmentLimits {
            max_bytes: 0,
            ..default
        },
        SegmentLimits {
            max_duration: Some(Duration::from_secs(1)),
            ..default
        },
    ] {
        assert!(
            database
                .engine
                .open_writer("t", SOURCE, limits)
                .await
                .is_err(),
            "{limits:?}"
        );
    }

    database
        .engine
        .open_writer("t", SOURCE, default)
        .await
        .unwrap();
    database.engine.shutdown().await;
}

async fn open(data_dir: &std::path::Path) -> Engine {
    let mut engine = Engine::open(EngineOptions::new(data_dir)).await.unwrap();
    engine.resume();
    engine
}

async fn rows(engine: &Engine, table: &str) -> Vec<String> {
    let sql = format!("SELECT city, population FROM {table} ORDER BY city, population");
    query_rows(engine.session(), &sql).await
}

fn keyed_on_city() -> TableSettings {
    TableSettings {
        upsert: Some(UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["city".to_owned()],
            comparison_column: None,
        }),
        ..TableSettings::default()
    }
}

/// Rows are queried as soon as they are written, the same after they are saved,
/// and after a restart, which also reads back where the source was saved to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn written_rows_are_visible_saved_and_resumed_after_a_restart() {
    for (table, settings, first, last) in [
        (
            "appended",
            TableSettings::default(),
            &["a,1", "a,2", "b,1"][..],
            &["a,1", "a,2", "b,1", "c,1"][..],
        ),
        (
            "upserted",
            keyed_on_city(),
            &["a,2", "b,1"][..],
            &["a,2", "b,1", "c,1"][..],
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        let mut engine = open(&data_dir).await;
        engine
            .create_table(table, &schema(), settings)
            .await
            .unwrap();
        let writer = engine
            .open_writer(table, SOURCE, SegmentLimits::default())
            .await
            .unwrap();
        let partition = partitions(&writer, 1).remove(0);

        partition
            .write(&batch(&[("a", 1), ("b", 1)]), 0)
            .await
            .unwrap();
        partition.write(&batch(&[("a", 2)]), 1).await.unwrap();
        assert_eq!(partition.saved_offset(), None);
        assert_eq!(rows(&engine, table).await, first);

        writer.flush().await.unwrap();
        assert_eq!(partition.saved_offset(), Some(1));
        assert_eq!(rows(&engine, table).await, first);

        // Not flushed: shutting down saves it.
        partition.write(&batch(&[("c", 1)]), 2).await.unwrap();
        engine.shutdown().await;
        // A writer keeps the database open, so it goes with the engine.
        drop((partition, writer, engine));

        let mut engine = open(&data_dir).await;
        assert_eq!(rows(&engine, table).await, last);
        let writer = engine
            .open_writer(table, SOURCE, SegmentLimits::default())
            .await
            .unwrap();
        let partition = partitions(&writer, 1).remove(0);
        assert_eq!(partition.saved_offset(), Some(2));
        let again = partition.write(&batch(&[("c", 9)]), 2).await;
        assert!(
            matches!(
                again,
                Err(WriteError::OffsetNotIncreasing { offset: 2, last: 2 })
            ),
            "{again:?}"
        );
        assert_eq!(rows(&engine, table).await, last);
        engine.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_star_tree_answers_for_saved_rows() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = open(&dir.path().join("data")).await;
    let settings = TableSettings {
        star_tree: Some(StarTreeConfig {
            dimensions_split_order: vec!["city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 1,
        }),
        ..TableSettings::default()
    };
    engine
        .create_table("sizes", &schema(), settings)
        .await
        .unwrap();
    let writer = engine
        .open_writer("sizes", SOURCE, SegmentLimits::default())
        .await
        .unwrap();
    partitions(&writer, 1)
        .remove(0)
        .write(&batch(&[("a", 1), ("b", 2), ("a", 3)]), 2)
        .await
        .unwrap();
    writer.flush().await.unwrap();

    let query = "SELECT city, SUM(population) AS total FROM sizes GROUP BY city ORDER BY city";
    assert_eq!(
        totals_from_the_star_tree(&engine, query).await,
        [("a".to_owned(), 4), ("b".to_owned(), 2)]
    );
    engine.shutdown().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_save_leaves_the_saved_position_where_it_was() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let mut engine = open(&data_dir).await;
    engine
        .create_table("kept", &schema(), TableSettings::default())
        .await
        .unwrap();
    let writer = engine
        .open_writer("kept", SOURCE, SegmentLimits::default())
        .await
        .unwrap();
    let partition = partitions(&writer, 1).remove(0);
    partition.write(&batch(&[("a", 1)]), 0).await.unwrap();
    writer.flush().await.unwrap();

    let warehouse = data_dir.join("warehouse");
    let access = |mode| {
        std::fs::set_permissions(&warehouse, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    partition.write(&batch(&[("b", 1)]), 1).await.unwrap();
    access(0o000);
    let flushed = writer.flush().await;
    access(0o755);
    assert!(flushed.is_err());
    assert_eq!(partition.saved_offset(), Some(0));
    let refused = partition.write(&batch(&[("c", 1)]), 2).await;
    assert!(matches!(refused, Err(WriteError::Failed(_))), "{refused:?}");
    engine.shutdown().await;
    drop((partition, writer, engine));

    let mut engine = open(&data_dir).await;
    assert_eq!(rows(&engine, "kept").await, ["a,1"]);
    let writer = engine
        .open_writer("kept", SOURCE, SegmentLimits::default())
        .await
        .unwrap();
    assert_eq!(partitions(&writer, 1)[0].saved_offset(), Some(0));
    engine.shutdown().await;
}

/// A full segment being saved takes no more rows until the commit is done.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_waits_while_the_full_segment_is_saved() {
    let cities: Vec<String> = (0..1_000).map(|row| row.to_string()).collect();
    let full: Vec<(&str, i64)> = cities.iter().map(|city| (city.as_str(), 1)).collect();
    let limits = SegmentLimits {
        max_rows: full.len(),
        ..SegmentLimits::default()
    };
    let mut database = Database::new().await;
    database.create("full", false).await;
    let writer = database.writer("full", limits).await;
    let partition = partitions(&writer, 1).remove(0);

    let (held, release) = database.commits.hold_after_next_update();
    let (filling, next) = (batch(&full), batch(&[("next", 1)]));
    let ((), ()) = tokio::join!(
        async { partition.write(&filling, 0).await.unwrap() },
        async {
            held.await.unwrap();
            let waiting = partition.write(&next, 1);
            tokio::pin!(waiting);
            assert!(
                tokio::time::timeout(Duration::from_millis(200), &mut waiting)
                    .await
                    .is_err(),
                "the write did not wait"
            );
            release.send(()).unwrap();
            waiting.await.unwrap();
        }
    );
    writer.flush().await.unwrap();
    assert_eq!(database.saved("full").await.len(), full.len() + 1);
    database.engine.shutdown().await;
}

/// Without a stream connector a table that declares a stream still opens and
/// answers queries; its health says why nothing arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streaming_table_opens_without_a_connector() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let mut engine = open(&data_dir).await;
    let settings = TableSettings {
        ingestion: Some(IngestionConfig::new(
            "localhost:9092".to_owned(),
            "cities".to_owned(),
            "cities".to_owned(),
            "flaredb".to_owned(),
        )),
        ..TableSettings::default()
    };
    engine
        .create_table("cities", &schema(), settings)
        .await
        .unwrap();
    engine.shutdown().await;
    drop(engine);

    let mut engine = open(&data_dir).await;
    assert_eq!(
        status_nonblocking(engine.recovery_status(), "cities"),
        Some(RecoveryStatus::Ready)
    );
    assert!(rows(&engine, "cities").await.is_empty());
    let health = engine.parts().3.health_registry.read().unwrap()["cities"].clone();
    assert_eq!(health.status, "error");
    let error = health.error.unwrap();
    assert!(error.contains("no stream connector"), "{error}");
    assert!(error.contains("saved rows can be queried"), "{error}");
    let refused = engine
        .start_ingestion(IngestionRequest {
            topic: "cities",
            table_name: "cities",
            brokers: None,
            read_ahead: ReadAheadArg::Keep,
        })
        .await
        .unwrap_err();
    assert!(
        format!("{refused:#}").contains("no stream connector"),
        "{refused:#}"
    );
    engine.shutdown().await;
}

/// A batch is measured as it is stored, derived columns included: one that would
/// not fit with them saves the segment first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_is_measured_with_its_derived_columns() {
    const ROWS: usize = 300;
    let text: Vec<String> = (0..2 * ROWS).map(|row| format!("{row:0>1000}")).collect();
    let rows: Vec<(&str, i64)> = text.iter().map(|city| (city.as_str(), 1)).collect();
    let limits = SegmentLimits {
        max_bytes: 1024 * 1024,
        ..SegmentLimits::default()
    };
    let cities = |rows: &[(&str, i64)]| {
        let schema = Arc::new(Schema::new(vec![Field::new("city", DataType::Utf8, false)]));
        let column = StringArray::from_iter_values(rows.iter().map(|row| row.0));
        RecordBatch::try_new(schema, vec![Arc::new(column)]).unwrap()
    };

    let mut database = Database::new().await;
    let schema = Schema::new(vec![Field::new("city", DataType::Utf8, false)]);
    let settings = TableSettings {
        transforms: Some(vec![TransformConfig {
            derived_column: "copy".to_owned(),
            expression: TransformExpression::Substr {
                column: "city".to_owned(),
                start: 0,
                length: 1_000,
            },
        }]),
        ..TableSettings::default()
    };
    database
        .engine
        .create_table("derived", &schema, settings)
        .await
        .unwrap();
    let writer = database.writer("derived", limits).await;
    let partition = partitions(&writer, 1).remove(0);

    partition.write(&cities(&rows[..ROWS]), 0).await.unwrap();
    assert_eq!(partition.stats().saves(), 0, "the first batch fits");
    partition.write(&cities(&rows[ROWS..]), 1).await.unwrap();

    assert_eq!(partition.stats().saves(), 1);
    assert_eq!(
        partition.saved_offset(),
        Some(0),
        "the second batch went into a new segment"
    );
    database.engine.shutdown().await;
}

/// A segment whose rows were all replaced has nothing to seal. Its position is
/// committed once and later rows go into a new segment, not on top of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_segment_of_replaced_rows_gives_way_to_an_empty_one() {
    const ROWS: usize = 1_000;
    let cities: Vec<String> = (0..ROWS).map(|row| row.to_string()).collect();
    let full: Vec<(&str, i64)> = cities.iter().map(|city| (city.as_str(), 1)).collect();
    let full = batch(&full);
    let limits = SegmentLimits {
        max_rows: ROWS,
        ..SegmentLimits::default()
    };
    let mut database = Database::new().await;
    database.create("replaced", true).await;
    let writer = database.writer("replaced", limits).await;
    let parts = partitions(&writer, 3);
    parts[2].write(&batch(&[("z", 1)]), 0).await.unwrap();

    // Hold the table's turn to save while both partitions fill a segment with
    // the same keys: the first one's rows are replaced before it saves them.
    let (held, release) = database.commits.hold_after_next_update();
    let spawn_write = |partition: &PartitionWriter| {
        let (partition, full) = (partition.clone(), full.clone());
        tokio::spawn(async move { partition.write(&full, 1).await })
    };
    let holding = parts[2].clone();
    let holding = tokio::spawn(async move { holding.flush().await });
    held.await.unwrap();
    let first = spawn_write(&parts[0]);
    wait_for_rows(&parts[0], 1_000).await;
    let second = spawn_write(&parts[1]);
    wait_for_rows(&parts[1], 1_000).await;
    release.send(()).unwrap();
    holding.await.unwrap().unwrap();
    first.await.unwrap().unwrap();
    second.await.unwrap().unwrap();
    assert_eq!(parts[0].saved_offset(), Some(1));
    assert_eq!(parts[0].stats().saves(), 1, "the position");

    parts[0].write(&batch(&[("c", 1)]), 2).await.unwrap();
    assert_eq!(parts[0].stats().saves(), 1, "the new segment is not full");

    writer.flush().await.unwrap();
    // The full batch once, with "c" and "z".
    assert_eq!(database.saved("replaced").await.len(), ROWS + 2);
    database.engine.shutdown().await;
}

/// The same for a segment that fell due by its age: afterwards nothing is due.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_segment_of_replaced_rows_is_not_due_again() {
    let age = Duration::from_secs(10);
    let limits = SegmentLimits {
        max_duration: Some(age),
        ..SegmentLimits::default()
    };
    let mut database = Database::new().await;
    database.create("aged", true).await;
    let writer = database.writer("aged", limits).await;
    let parts = partitions(&writer, 2);
    parts[0].write(&batch(&[("a", 1)]), 0).await.unwrap();
    parts[1].write(&batch(&[("a", 2)]), 0).await.unwrap();
    tokio::time::sleep(age).await;

    assert_eq!(parts[0].save_due().await.unwrap(), None);
    assert_eq!(parts[0].saved_offset(), Some(0));
    assert_eq!(parts[0].stats().saves(), 1, "the position");

    writer.flush().await.unwrap();
    assert_eq!(database.saved("aged").await, ["a=2"]);
    database.engine.shutdown().await;
}

/// Wait until `partition` has accepted `rows` rows.
async fn wait_for_rows(partition: &PartitionWriter, rows: u64) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while partition.stats().rows_written() < rows {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

/// FLA-281: a reopened upsert table that had a stream is queryable at once, one
/// row per key. A program's writer waits for `resume`, which starts the stream;
/// here there is no stream connector, so `resume` has none to start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reopened_upsert_table_with_a_stream_is_queryable_before_resume() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let mut engine = open(&data_dir).await;
    let settings = TableSettings {
        ingestion: Some(IngestionConfig::new(
            "localhost:9092".to_owned(),
            "cities".to_owned(),
            "cities".to_owned(),
            "flaredb".to_owned(),
        )),
        ..keyed_on_city()
    };
    engine
        .create_table("cities", &schema(), settings)
        .await
        .unwrap();
    let writer = engine
        .open_writer("cities", SOURCE, SegmentLimits::default())
        .await
        .unwrap();
    let partition = partitions(&writer, 1).remove(0);
    partition
        .write(&batch(&[("a", 1), ("b", 2)]), 0)
        .await
        .unwrap();
    writer.flush().await.unwrap();
    partition.write(&batch(&[("a", 3)]), 1).await.unwrap();
    engine.shutdown().await;
    // The writer's handles keep the data directory open.
    drop((partition, writer, engine));

    let mut engine = Engine::open(EngineOptions::new(&data_dir)).await.unwrap();
    assert_eq!(rows(&engine, "cities").await, ["a,3", "b,2"]);
    let refused = engine
        .open_writer("cities", SOURCE, SegmentLimits::default())
        .await
        .unwrap_err();
    assert!(refused.to_string().contains("resume"), "{refused:#}");

    engine.resume();
    engine
        .open_writer("cities", SOURCE, SegmentLimits::default())
        .await
        .unwrap();
    assert_eq!(rows(&engine, "cities").await, ["a,3", "b,2"]);
    engine.shutdown().await;
}
