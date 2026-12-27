//! A program writing its own rows through `flaredb_engine::write`, with no
//! stream connector and no broker.

use crate::common::step_catalog::StepCatalog;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::array::{Array, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use flaredb_engine::engine::{Engine, EngineOptions};
use flaredb_engine::health::{RecoveryStatus, mark};
use flaredb_engine::iceberg_file_catalog::FileCatalog;
use flaredb_engine::iceberg_sink::IcebergSink;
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

    mark(
        database.engine.recovery_status(),
        "t",
        RecoveryStatus::Recovering,
    )
    .unwrap();
    let error = database
        .engine
        .open_writer("t", SOURCE, default)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("resume"), "{error:#}");
    database.engine.resume();
    database
        .engine
        .open_writer("t", SOURCE, default)
        .await
        .unwrap();
    database.engine.shutdown().await;
}
