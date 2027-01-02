//! FLA-246: the Kafka ingestion task, driven through its public entry points
//! against a real Redpanda broker.
//!
//! These tests started life inside `src/task.rs`, calling the private
//! per-record and per-seal steps. They now produce real records and observe what
//! a user can: the rows a query returns, the offsets Iceberg has committed, the
//! health the table reports, and the counters the task exposes.
//!
//! Each test starts a private Redpanda broker (`redpanda.rs`) and a data
//! directory of its own.

use crate::common;
use crate::redpanda;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool, UnboundedMemoryPool};
use datafusion::prelude::SessionContext;
use flaredb_engine::bitmap_registry::{BitmapRegistry, new_bitmap_registry};
use flaredb_engine::catalog::Catalog;
use flaredb_engine::file_load::{LoadRegistries, load_file};
use flaredb_engine::health::HealthRegistry;
use flaredb_engine::iceberg_sink::{IcebergSink, OffsetWatermark};
use flaredb_engine::index_state::SidecarKind;
use flaredb_engine::indexer::{BackgroundIndexer, IndexQueue};
use flaredb_engine::ingestion::config::IngestionConfig;
use flaredb_engine::ingestion::live_table::register_live_table;
use flaredb_engine::ingestion::live_table::{LiveTable, new_live_table_registry};
use flaredb_engine::ingestion::mutable_segment::MutableSegment;
use flaredb_engine::ingestion::reservation::IngestMemoryReservation;
use flaredb_engine::query_path::{QueryPath, extract_query_path};
use flaredb_engine::star_tree::StarTreeConfig;
use flaredb_engine::star_tree::config::{AggregationFunction, MetricAggregation};
use flaredb_engine::table_provider::FlareTable;
use flaredb_engine::table_settings::TableSettings;
use flaredb_engine::upsert::manager::PartitionUpsertManager;
use flaredb_engine::upsert::{UpsertConfig, UpsertMode};
use flaredb_engine::write::{SegmentLimits, TableWriter, WriterParts};
use flaredb_kafka::batch::{BatchError, PartitionBatches, Record};
use flaredb_kafka::task::{IngestionRuntime, IngestionTask, SourceSignals};
use futures::TryStreamExt;
use std::fmt::Write as _;
use tempfile::TempDir;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("city", DataType::Utf8, true),
        Field::new("country", DataType::Utf8, true),
        Field::new("population", DataType::Int64, true),
    ]))
}

fn record(city: &str, population: i64) -> String {
    format!(r#"{{"city":"{city}","country":"US","population":{population}}}"#)
}

async fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(120), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

/// An ingestion runtime, and what its tables' writers are given.
struct Node {
    runtime: Arc<IngestionRuntime>,
    pool: Arc<dyn MemoryPool>,
    queue: IndexQueue,
}

impl std::ops::Deref for Node {
    type Target = Arc<IngestionRuntime>;

    fn deref(&self) -> &Self::Target {
        &self.runtime
    }
}

fn runtime(cap: usize) -> Node {
    runtime_queueing_to(cap, IndexQueue::default())
}

/// A runtime whose seals hand the indexes they could not build to `queue`.
fn runtime_queueing_to(cap: usize, queue: IndexQueue) -> Node {
    Node {
        runtime: Arc::new(IngestionRuntime::new()),
        pool: Arc::new(GreedyMemoryPool::new(cap)),
        queue,
    }
}

/// A data directory with its Iceberg warehouse and catalog.
struct Warehouse {
    _tmp: TempDir,
    dir: std::path::PathBuf,
    sink: Arc<IcebergSink>,
    catalog: Arc<RwLock<Catalog>>,
}

impl Warehouse {
    async fn new() -> Self {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("data");
        let sink = common::local_warehouse_sink(&dir).await;
        let catalog = common::new_harness_catalog(&dir);
        Self {
            _tmp: tmp,
            dir,
            sink,
            catalog,
        }
    }

    /// The offset `partition` of `table` last committed to Iceberg.
    async fn committed(&self, table: &str, partition: i32) -> Option<i64> {
        self.sink
            .committed_watermark(table)
            .await
            .unwrap()
            .and_then(|watermark| watermark.offset(partition))
    }
}

/// One table's ingestion: its sealed and mutable data behind one provider, its
/// writer, and a task per partition.
struct Source {
    provider: Arc<LiveTable>,
    bitmaps: BitmapRegistry,
    segments: Vec<Arc<MutableSegment>>,
    writer: TableWriter,
    tasks: Vec<Arc<IngestionTask>>,
    /// The key index of an upsert table.
    manager: Option<Arc<Mutex<PartitionUpsertManager>>>,
    health: HealthRegistry,
    config: IngestionConfig,
}

impl Source {
    fn stats(&self, partition: usize) -> &flaredb_kafka::task::IngestionStats {
        self.tasks[partition].stats()
    }

    /// Stop the tasks and save what they wrote, as the engine stops a table.
    async fn stop(&self) {
        for task in &self.tasks {
            task.shutdown().await.unwrap();
        }
        self.writer.flush().await.unwrap();
    }

    async fn count(&self) -> i64 {
        let ctx = SessionContext::new();
        ctx.register_table(
            "t",
            Arc::new(FlareTable::live(Arc::clone(&self.provider))) as _,
        )
        .unwrap();
        let batches = ctx
            .sql("SELECT COUNT(*) FROM t")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0)
    }

    /// The health the table reports for `partition`: status and error.
    fn health(&self, table: &str, partition: i32) -> Option<(String, Option<String>)> {
        self.health
            .read()
            .unwrap()
            .get(&format!("{table}:p{partition}"))
            .map(|health| (health.status.clone(), health.error.clone()))
    }
}

struct Spec<'a> {
    table: &'a str,
    topic: &'a str,
    partitions: &'a [i32],
    upsert: bool,
    resume: Option<i64>,
}

/// A table's writer, with no partition open yet and the limits of `config`.
#[allow(clippy::too_many_arguments)]
fn table_writer(
    node: &Node,
    warehouse: &Warehouse,
    config: &IngestionConfig,
    provider: &Arc<LiveTable>,
    manager: Option<&Arc<Mutex<PartitionUpsertManager>>>,
    bitmaps: &BitmapRegistry,
    resume: Option<i64>,
    partitions: &[i32],
    schema: &SchemaRef,
) -> TableWriter {
    // What a table reserves has its own tests: here nothing is refused.
    let reservation = IngestMemoryReservation::register(
        &(Arc::new(UnboundedMemoryPool::default()) as Arc<dyn MemoryPool>),
        &config.table_name,
        config.max_segment_bytes,
    )
    .unwrap();
    TableWriter::new(
        WriterParts {
            table_name: config.table_name.clone(),
            source: config.topic.clone(),
            limits: SegmentLimits {
                max_rows: config.max_rows_per_segment,
                max_bytes: config.max_segment_bytes,
                max_duration: config.max_segment_duration,
            },
            schema: Arc::clone(schema),
            transforms: None,
            upsert_manager: manager.map(Arc::clone),
            catalog: Arc::clone(&warehouse.catalog),
            data_dir: warehouse.dir.clone(),
            provider: Arc::clone(provider),
            bitmap_registry: Arc::clone(bitmaps),
            iceberg_sink: Arc::clone(&warehouse.sink),
            memory_pool: Arc::clone(&node.pool),
            index_queue: node.queue.clone(),
            watermark: resume.map(|offset| {
                OffsetWatermark::new(
                    config.topic.clone(),
                    partitions
                        .iter()
                        .map(|partition| (*partition, offset))
                        .collect(),
                )
            }),
        },
        reservation,
    )
    .unwrap()
}

/// Create `spec.table` if the warehouse does not hold it, and register one task
/// per partition with `node`'s runtime. The tasks are inactive until
/// `IngestionRuntime::start_source`.
async fn register(
    node: &Node,
    warehouse: &Warehouse,
    brokers: &str,
    spec: &Spec<'_>,
    tune: impl FnOnce(&mut IngestionConfig),
) -> Source {
    register_with_schema(node, warehouse, brokers, &schema(), spec, tune).await
}

async fn register_with_schema(
    node: &Node,
    warehouse: &Warehouse,
    brokers: &str,
    schema: &SchemaRef,
    spec: &Spec<'_>,
    tune: impl FnOnce(&mut IngestionConfig),
) -> Source {
    let upsert_config = spec.upsert.then(|| UpsertConfig {
        mode: UpsertMode::Full,
        primary_key_columns: vec!["city".to_owned()],
        comparison_column: None,
    });
    if warehouse
        .catalog
        .read()
        .unwrap()
        .get_table(spec.table)
        .is_none()
    {
        warehouse
            .sink
            .create_table(
                &warehouse.catalog,
                spec.table,
                schema,
                TableSettings {
                    upsert: upsert_config.clone(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }
    let manager = spec.upsert.then(|| {
        Arc::new(Mutex::new(
            PartitionUpsertManager::new_in_temporary_store(vec!["city".to_owned()]).unwrap(),
        ))
    });
    let bitmaps: BitmapRegistry = new_bitmap_registry();
    let mutable_segments = Arc::new(RwLock::new(Vec::new()));
    let provider = Arc::new(
        LiveTable::new(
            Arc::clone(schema),
            Vec::new(),
            Arc::clone(&mutable_segments),
        )
        .unwrap()
        .with_bitmap_registry(Arc::clone(&bitmaps)),
    );
    provider
        .refresh_from_catalog(&warehouse.catalog, spec.table)
        .unwrap();
    let health: HealthRegistry = Arc::new(RwLock::new(HashMap::new()));
    let signals = SourceSignals::default();
    let mut config = IngestionConfig::new(
        brokers.to_owned(),
        spec.topic.to_owned(),
        spec.table.to_owned(),
        format!("e2e-{}", spec.table),
    );
    tune(&mut config);
    let writer = table_writer(
        node,
        warehouse,
        &config,
        &provider,
        manager.as_ref(),
        &bitmaps,
        spec.resume,
        spec.partitions,
        schema,
    );
    let tasks = spec
        .partitions
        .iter()
        .map(|&partition| {
            let writer = writer
                .open_partitions(partition..partition + 1)
                .unwrap()
                .remove(0);
            IngestionTask::start(
                config.clone(),
                writer,
                Arc::clone(&health),
                &signals,
                &node.runtime,
            )
            .map(Arc::new)
            .unwrap()
        })
        .collect();
    let segments = mutable_segments.read().unwrap().clone();
    Source {
        provider,
        bitmaps,
        segments,
        writer,
        tasks,
        manager,
        health,
        config,
    }
}

/// Produce `rows` small records to `partition` of `topic`; returns the last offset.
async fn produce(
    broker: &redpanda::Broker,
    topic: &str,
    partition: i32,
    rows: std::ops::Range<i64>,
) -> i64 {
    let producer = broker.producer();
    let mut last = -1;
    for row in rows {
        last = redpanda::send(
            &producer,
            topic,
            partition,
            &record(&format!("c{row}"), row),
        )
        .await;
    }
    last
}

fn unused_brokers() -> &'static str {
    "127.0.0.1:1"
}

/// Rows of the table as `city` sorted, read through a plain session.
async fn cities(source: &Source) -> Vec<String> {
    let ctx = SessionContext::new();
    ctx.register_table(
        "t",
        Arc::new(FlareTable::live(Arc::clone(&source.provider))) as _,
    )
    .unwrap();
    let batches: Vec<RecordBatch> = ctx
        .sql("SELECT city FROM t ORDER BY city")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let column = datafusion::arrow::compute::cast(batch.column(0), &DataType::Utf8).unwrap();
        let column = column.as_any().downcast_ref::<StringArray>().unwrap();
        rows.extend(column.iter().map(|value| value.unwrap().to_owned()));
    }
    rows
}

// ---------------------------------------------------------------------------
// Sources join a running runtime and give their admission back
// ---------------------------------------------------------------------------

/// FLA-236: a source registered after others are running is served, and a
/// stopped source gives its admission back. No broker is needed: a consumer connects lazily.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sources_join_a_running_pool_and_release_their_admission() {
    let runtime = runtime(8 * 1024 * 1024);
    let first_warehouse = Warehouse::new().await;
    let first = register(
        &runtime,
        &first_warehouse,
        unused_brokers(),
        &Spec {
            table: "late",
            topic: "late-topic",
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    runtime.start_source(&first.config).unwrap();
    wait_until("the first source's consumer", || {
        runtime.consumer_count() == 1
    })
    .await;

    // A source joining later gets its own consumer; the first is undisturbed.
    let second_warehouse = Warehouse::new().await;
    let second = register(
        &runtime,
        &second_warehouse,
        unused_brokers(),
        &Spec {
            table: "late2",
            topic: "late-topic",
            partitions: &[1],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    runtime.start_source(&second.config).unwrap();
    wait_until("the second source's consumer", || {
        runtime.consumer_count() == 2
    })
    .await;

    // Stopping one source releases its consumer and slot.
    first.stop().await;
    wait_until("the first source's consumer to go", || {
        runtime.consumer_count() == 1
    })
    .await;

    second.stop().await;
    runtime.shutdown().await.unwrap();
    assert_eq!(runtime.consumer_count(), 0);
    assert!(
        runtime.start_source(&second.config).is_err(),
        "a shut-down pool takes no further source"
    );
}

/// FLA-181: a partition is listed as connecting from the moment its task starts,
/// and stays so while no broker answers for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partition_no_broker_has_answered_for_is_connecting() {
    let runtime = runtime(8 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let source = register(
        &runtime,
        &warehouse,
        unused_brokers(),
        &Spec {
            table: "unheard",
            topic: "unheard",
            partitions: &[0],
            upsert: false,
            resume: Some(41),
        },
        |_| {},
    )
    .await;
    let connecting = Some(("connecting".to_owned(), None));
    assert_eq!(source.health("unheard", 0), connecting);
    assert_eq!(
        source.health.read().unwrap()["unheard:p0"].latest_offset,
        None,
        "a resumed offset has not been observed"
    );
    runtime.start_source(&source.config).unwrap();
    wait_until("the source's consumer", || runtime.consumer_count() == 1).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(source.health("unheard", 0), connecting);
    source.stop().await;
    runtime.shutdown().await.unwrap();
}

/// An error from receiving is cleared once the broker answers for the partition
/// again, here with a record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_receive_error_is_cleared_when_the_partition_is_answered_again() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(8 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    broker.create_topic("vanishing", 1).await;
    let source = register(
        &runtime,
        &warehouse,
        broker.brokers(),
        &Spec {
            table: "vanishing",
            topic: "vanishing",
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    runtime.start_source(&source.config).unwrap();
    let consuming = Some(("consuming".to_owned(), None));
    wait_until("the empty partition to be answered", || {
        source.health("vanishing", 0) == consuming
    })
    .await;
    broker.delete_topic("vanishing").await;
    wait_until("the receive error", || {
        source
            .health("vanishing", 0)
            .is_some_and(|(_, error)| error.is_some())
    })
    .await;
    broker.create_topic("vanishing", 1).await;
    produce(&broker, "vanishing", 0, 0..1).await;
    wait_until("the error to clear", || {
        source.health("vanishing", 0) == consuming
    })
    .await;
    source.stop().await;
    runtime.shutdown().await.unwrap();
}

/// A partition has at most one source: registering an active partition again is
/// refused, not served by a second consumer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_active_partition_cannot_be_registered_again() {
    let runtime = runtime(8 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let spec = Spec {
        table: "dup",
        topic: "dup-topic",
        partitions: &[0],
        upsert: false,
        resume: None,
    };
    let first = register(&runtime, &warehouse, unused_brokers(), &spec, |_| {}).await;
    runtime.start_source(&first.config).unwrap();
    wait_until("the source's consumer", || runtime.consumer_count() == 1).await;

    // The same partition again, from another warehouse: refused by the runtime.
    let other = Warehouse::new().await;
    let schema = schema();
    other
        .sink
        .create_table(&other.catalog, "dup", &schema, TableSettings::default())
        .await
        .unwrap();
    let provider = Arc::new(
        LiveTable::new(
            Arc::clone(&schema),
            Vec::new(),
            Arc::new(RwLock::new(Vec::new())),
        )
        .unwrap(),
    );
    provider
        .refresh_from_catalog(&other.catalog, "dup")
        .unwrap();
    let mut config = first.config.clone();
    config.table_name = "dup".to_owned();
    let writer = table_writer(
        &runtime,
        &other,
        &config,
        &provider,
        None,
        &new_bitmap_registry(),
        None,
        &[0],
        &schema,
    )
    .open_partitions(0..1)
    .unwrap()
    .remove(0);
    let refused = IngestionTask::start(
        first.config.clone(),
        writer,
        Arc::new(RwLock::new(HashMap::new())),
        &SourceSignals::default(),
        &runtime.runtime,
    );
    let error = refused.expect_err("an active partition cannot be registered again");
    assert!(
        format!("{error:#}").contains("duplicate source partition assignment"),
        "{error:#}"
    );
    first.stop().await;
    runtime.shutdown().await.unwrap();
}

/// A table's own sources are activated and given back on their own: another
/// table's sources that never activated neither delay it nor keep it from
/// stopping.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_activates_and_stops_without_another_tables_pending_sources() {
    let runtime = runtime(8 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let live = register(
        &runtime,
        &warehouse,
        unused_brokers(),
        &Spec {
            table: "live",
            topic: "live-topic",
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    let stuck = register(
        &runtime,
        &warehouse,
        unused_brokers(),
        &Spec {
            table: "stuck",
            topic: "stuck-topic",
            partitions: &[0, 1],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    assert!(runtime.diagnostics().contains("partition_slots=3"));

    // Only the live table activates; the other stays registered.
    runtime.start_source(&live.config).unwrap();
    wait_until("the live table's consumer", || {
        runtime.consumer_count() == 1
    })
    .await;
    assert!(runtime.diagnostics().contains("partition_slots=3"));

    // Stopping the table that never activated returns its admission and does
    // not wait for a task that was never started.
    runtime.unregister_pending_source(&stuck.config);
    for task in &stuck.tasks {
        tokio::time::timeout(Duration::from_secs(5), task.shutdown())
            .await
            .expect("a never-activated source completes when given back")
            .unwrap();
    }
    assert!(runtime.diagnostics().contains("partition_slots=1"));

    // The partition can be registered again: its assignment was released.
    let again = register(
        &runtime,
        &warehouse,
        unused_brokers(),
        &Spec {
            table: "stuck",
            topic: "stuck-topic",
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    assert!(runtime.diagnostics().contains("partition_slots=2"));
    runtime.unregister_pending_source(&again.config);
    live.stop().await;
    runtime.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// Stop and flush are scoped to one table
// ---------------------------------------------------------------------------

/// FLA-244: stopping one table of a runtime seals only that table's
/// partitions; another table's mutable segment is untouched, and a manual flush
/// of that other table is just as narrow. Also: a shutdown with buffered rows
/// commits them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_of_one_table_commits_its_buffered_rows_and_leaves_the_other_tables_alone() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let (first_topic, second_topic) = ("stop-first", "stop-second");
    broker.create_topic(first_topic, 1).await;
    broker.create_topic(second_topic, 1).await;
    produce(&broker, first_topic, 0, 0..1).await;
    produce(&broker, second_topic, 0, 0..1).await;
    let brokers = broker.brokers();
    let first = register(
        &runtime,
        &warehouse,
        brokers,
        &Spec {
            table: "first_table",
            topic: first_topic,
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    let second = register(
        &runtime,
        &warehouse,
        brokers,
        &Spec {
            table: "second_table",
            topic: second_topic,
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    runtime.start_source(&first.config).unwrap();
    runtime.start_source(&second.config).unwrap();
    wait_until("both tables to buffer their record", || {
        first.stats(0).rows_ingested() == 1 && second.stats(0).rows_ingested() == 1
    })
    .await;
    assert_eq!(warehouse.committed("first_table", 0).await, None);

    first.stop().await;
    assert_eq!(
        warehouse.committed("first_table", 0).await,
        Some(0),
        "the stopping table's buffered row is committed"
    );
    assert_eq!(
        first.count().await,
        1,
        "its row is served from the sealed segment"
    );
    assert_eq!(
        second.segments[0].num_rows(),
        1,
        "the other table's rows stay"
    );
    assert_eq!(warehouse.committed("second_table", 0).await, None);
    assert_eq!(second.count().await, 1);

    second.writer.flush().await.unwrap();
    assert_eq!(warehouse.committed("second_table", 0).await, Some(0));
    assert_eq!(second.count().await, 1);
    second.stop().await;
    runtime.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// The seal lock: a `.load` or a sibling partition's seal holds it
// ---------------------------------------------------------------------------

const LIMIT: u64 = 512 * 1024;
const RECORD_FILL: usize = 8 * 1024;

fn big_record(city: &str) -> String {
    record(&format!("{city}-{}", "H".repeat(RECORD_FILL)), 1)
}

/// Produce `rows` distinct 8 KiB records to partition 0 of `topic`.
async fn produce_big(broker: &redpanda::Broker, topic: &str, rows: std::ops::Range<i64>) -> i64 {
    let producer = broker.producer();
    let mut last = -1;
    for row in rows {
        last = redpanda::send(&producer, topic, 0, &big_record(&format!("r{row:05}"))).await;
    }
    last
}

/// Wait until `source`'s ingested row count has not moved for `quiet`.
async fn wait_for_rows_to_settle(source: &Source, quiet: Duration) -> u64 {
    let mut last = source.stats(0).rows_ingested();
    let mut since = tokio::time::Instant::now();
    loop {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let now = source.stats(0).rows_ingested();
        if now != last {
            last = now;
            since = tokio::time::Instant::now();
        } else if since.elapsed() >= quiet {
            return now;
        }
    }
}

/// FLA-244 D3: when the table's seal lock is held (a `.load`, or another
/// partition sealing), a due partition waits instead of growing past
/// `max_segment_bytes`; other tables keep loading; it saves and carries on as
/// soon as the lock frees. Every record sits in the topic before the table
/// starts, so batches are larger than a segment: none is lost or taken twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_due_partition_holds_while_the_seal_lock_is_busy_and_resumes_exactly_once() {
    let broker = redpanda::Broker::start().await;
    const ROWS: i64 = 100;
    let runtime = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let (held_topic, flowing_topic) = ("hold-held", "hold-flowing");
    broker.create_topic(held_topic, 1).await;
    broker.create_topic(flowing_topic, 1).await;
    let last = produce_big(&broker, held_topic, 0..ROWS).await;
    let brokers = broker.brokers();
    let held = register(
        &runtime,
        &warehouse,
        brokers,
        &Spec {
            table: "held",
            topic: held_topic,
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |config| config.max_segment_bytes = LIMIT,
    )
    .await;
    let flowing = register(
        &runtime,
        &warehouse,
        brokers,
        &Spec {
            table: "flowing",
            topic: flowing_topic,
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;

    // The seal lock stands for a `.load` or a sibling partition's seal.
    let seal = held.provider.seal_lock().lock_owned().await;
    runtime.start_source(&held.config).unwrap();
    runtime.start_source(&flowing.config).unwrap();
    let settled = wait_for_rows_to_settle(&held, Duration::from_secs(2)).await;
    assert!(
        settled < u64::try_from(ROWS).unwrap(),
        "the due partition must stop ingesting while the seal lock is busy: {settled} rows"
    );
    assert!(
        held.segments[0].estimated_bytes() <= LIMIT + 16 * 1024,
        "a held segment stays within its limit plus one record: {}",
        held.segments[0].estimated_bytes()
    );
    assert_eq!(warehouse.committed("held", 0).await, None);
    // A partition is held only once it has rows, so the broker has answered it.
    assert_eq!(held.health("held", 0), Some(("consuming".to_owned(), None)));

    // Another table keeps ingesting while the first is held.
    let flowing_last = produce(&broker, flowing_topic, 0, 0..1).await;
    wait_until("the other table to ingest", || {
        flowing.stats(0).rows_ingested() == 1
    })
    .await;
    assert_eq!(flowing.stats(0).source_offset(), flowing_last);

    // The lock frees: the partition seals and resumes, and every record ends up
    // in the table once.
    drop(seal);
    wait_until("every record to be ingested", || {
        held.stats(0).rows_ingested() == u64::try_from(ROWS).unwrap()
    })
    .await;
    held.stop().await;
    assert_eq!(warehouse.committed("held", 0).await, Some(last));
    let rows = cities(&held).await;
    assert_eq!(rows.len(), usize::try_from(ROWS).unwrap());
    let distinct: std::collections::BTreeSet<_> = rows.iter().collect();
    assert_eq!(distinct.len(), rows.len(), "no record was ingested twice");
    // `/health` reports the saves the writer made.
    let entry = serde_json::to_value(&held.health.read().unwrap()["held:p0"]).unwrap();
    assert!(held.stats(0).flushes() > 0);
    assert_eq!(entry["flush_count"], held.stats(0).flushes(), "{entry}");
    assert!(entry["last_flush_at"].is_string(), "{entry}");
    flowing.stop().await;
    runtime.shutdown().await.unwrap();
}

/// FLA-279: a save that takes long holds up its own partition only. The first
/// table's commit fails and is retried for seven seconds; the second table
/// loads meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_whose_save_is_blocked_does_not_stop_another_table() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let (blocked_topic, flowing_topic) = ("blocked-save", "blocked-flowing");
    broker.create_topic(blocked_topic, 1).await;
    broker.create_topic(flowing_topic, 1).await;
    let brokers = broker.brokers();
    let blocked = register(
        &runtime,
        &warehouse,
        brokers,
        &Spec {
            table: "blocked",
            topic: blocked_topic,
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |config| config.max_rows_per_segment = 1,
    )
    .await;
    let flowing = register(
        &runtime,
        &warehouse,
        brokers,
        &Spec {
            table: "flowing",
            topic: flowing_topic,
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    let uuid = warehouse
        .catalog
        .read()
        .unwrap()
        .get_table("blocked")
        .unwrap()
        .table_uuid()
        .to_owned();
    warehouse
        .sink
        .fence_table_generation("blocked", &uuid)
        .unwrap();
    runtime.start_source(&blocked.config).unwrap();
    runtime.start_source(&flowing.config).unwrap();
    produce(&broker, blocked_topic, 0, 0..1).await;
    wait_until("the record that makes the save due", || {
        blocked.stats(0).rows_ingested() == 1
    })
    .await;

    produce(&broker, flowing_topic, 0, 0..50).await;
    wait_until("the other table to load", || {
        flowing.stats(0).rows_ingested() == 50
    })
    .await;
    assert!(
        !blocked.stats(0).flush_failed(),
        "the other table loaded while the save was still being retried"
    );

    wait_until("the blocked save to give up", || {
        blocked.stats(0).flush_failed()
    })
    .await;
    flowing.stop().await;
    runtime.shutdown().await.unwrap();
}

/// The offset a source reports as read never runs ahead of the rows added, so
/// a save made once it shows a record holds that record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_read_offset_moves_only_after_its_record_is_added() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(8 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let topic = "read-after-add";
    broker.create_topic(topic, 1).await;
    let source = register(
        &runtime,
        &warehouse,
        broker.brokers(),
        &Spec {
            table: "read_after_add",
            topic,
            partitions: &[0],
            upsert: true,
            resume: None,
        },
        |_| {},
    )
    .await;
    runtime.start_source(&source.config).unwrap();
    produce(&broker, topic, 0, 0..1).await;
    wait_until("the first record", || source.stats(0).source_offset() == 0).await;

    // An upsert add waits for the key index, so holding it holds the add.
    let manager = Arc::clone(source.manager.as_ref().unwrap());
    let (held, is_held) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let holder = std::thread::spawn(move || {
        let _manager = manager.lock().unwrap();
        held.send(()).unwrap();
        released.recv().unwrap();
    });
    is_held.recv().unwrap();
    let offset = produce(&broker, topic, 0, 1..2).await;
    wait_until("the task to receive the record", || {
        source
            .health
            .read()
            .unwrap()
            .values()
            .any(|health| health.latest_offset == Some(offset))
    })
    .await;
    assert_eq!(source.stats(0).source_offset(), 0);

    release.send(()).unwrap();
    holder.join().unwrap();
    wait_until("the second record", || {
        source.stats(0).source_offset() == offset
    })
    .await;
    assert_eq!(source.stats(0).rows_ingested(), 2);
    source.stop().await;
    runtime.shutdown().await.unwrap();
}

/// FLA-244 major 3: a partition that waited for the seal lock and whose seal
/// then fails stops the table. The
/// seal fails for real: the table's Iceberg generation is closed while the
/// partition waits for the lock, as a DROP closes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_partition_whose_seal_fails_stops_the_table() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let topic = "held-fail";
    broker.create_topic(topic, 1).await;
    produce_big(&broker, topic, 0..100).await;
    let held = register(
        &runtime,
        &warehouse,
        broker.brokers(),
        &Spec {
            table: "held_fail",
            topic,
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |config| config.max_segment_bytes = LIMIT,
    )
    .await;
    let seal = held.provider.seal_lock().lock_owned().await;
    runtime.start_source(&held.config).unwrap();
    wait_for_rows_to_settle(&held, Duration::from_secs(2)).await;
    let uuid = warehouse
        .catalog
        .read()
        .unwrap()
        .get_table("held_fail")
        .unwrap()
        .table_uuid()
        .to_owned();
    warehouse
        .sink
        .fence_table_generation("held_fail", &uuid)
        .unwrap();

    drop(seal);
    // The health status is written after the flush's own failure flag.
    wait_until("the failed seal to stop the table", || {
        held.health("held_fail", 0)
            .is_some_and(|(status, _)| status == "persistence_failed")
    })
    .await;
    assert!(held.stats(0).flush_failed());
    let (_, error) = held
        .health("held_fail", 0)
        .expect("the table reports health");
    assert!(error.is_some_and(|error| !error.is_empty()));
    assert_eq!(warehouse.committed("held_fail", 0).await, None);
    let before = held.stats(0).rows_ingested();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        held.stats(0).rows_ingested(),
        before,
        "the table stays stopped"
    );
    runtime.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// One record larger than the segment limit
// ---------------------------------------------------------------------------

/// A record bigger than `max_segment_bytes` can never be buffered. The table
/// stops with the cause named, nothing of that record is stored, and the offset
/// stays where it was; a restart with a larger limit replays from the committed
/// offset and ingests every record once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_oversize_record_stops_the_table_with_the_cause_and_replays_at_a_larger_limit() {
    let broker = redpanda::Broker::start().await;
    let warehouse = Warehouse::new().await;
    let topic = "oversize";
    broker.create_topic(topic, 1).await;
    let producer = broker.producer();
    redpanda::send(&producer, topic, 0, &record("before", 1)).await;
    let large = record(&"L".repeat(1024 * 1024), 2);
    redpanda::send(&producer, topic, 0, &large).await;
    let last = redpanda::send(&producer, topic, 0, &record("after", 3)).await;
    let brokers = broker.brokers();

    let runtime_small = runtime(8 * 1024 * 1024);
    let small = register(
        &runtime_small,
        &warehouse,
        brokers,
        &Spec {
            table: "oversize",
            topic,
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |config| config.max_segment_bytes = LIMIT,
    )
    .await;
    runtime_small.start_source(&small.config).unwrap();
    wait_until("the oversize record to stop the table", || {
        small.stats(0).flush_failed()
    })
    .await;
    let (status, error) = small.health("oversize", 0).expect("health");
    assert_eq!(status, "record_cannot_fit");
    assert_eq!(
        small.stats(0).source_offset(),
        0,
        "the offset read stops at the last record added"
    );
    let error = error.expect("the cause is reported");
    assert!(error.contains("record cannot fit"), "{error}");
    assert!(error.contains("table=oversize"), "{error}");
    assert!(
        cities(&small).await.iter().all(|city| city.len() < 100),
        "nothing of the oversize record is stored"
    );
    assert_eq!(
        small.stats(0).rows_ingested(),
        1,
        "only the record before it"
    );
    let _ = small.tasks[0].shutdown().await;
    runtime_small.shutdown().await.unwrap();
    let committed = warehouse.committed("oversize", 0).await;
    assert!(
        committed.is_none_or(|offset| offset == 0),
        "the oversize record's offset is never committed: {committed:?}"
    );
    drop(small);

    // A restart with a larger limit: the table's state is rebuilt from Iceberg,
    // ingestion resumes one past the commit and takes every record once.
    let runtime_large = runtime(16 * 1024 * 1024);
    let resumed = register(
        &runtime_large,
        &warehouse,
        brokers,
        &Spec {
            table: "oversize",
            topic,
            partitions: &[0],
            upsert: false,
            resume: committed,
        },
        |config| config.max_segment_bytes = 8 * LIMIT,
    )
    .await;
    runtime_large.start_source(&resumed.config).unwrap();
    wait_until("the replay to reach the last record", || {
        resumed.stats(0).source_offset() == last
    })
    .await;
    resumed.stop().await;
    runtime_large.shutdown().await.unwrap();
    assert_eq!(warehouse.committed("oversize", 0).await, Some(last));
    assert_eq!(resumed.count().await, 3);
}

/// A seal's successor takes its age at the seal: a record appended right after a
/// time-due seal does not make the new segment immediately due.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sealed_segments_successor_is_not_immediately_due() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(8 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let topic = "successor-age";
    broker.create_topic(topic, 1).await;
    let age = Duration::from_millis(1500);
    let source = register(
        &runtime,
        &warehouse,
        broker.brokers(),
        &Spec {
            table: "aged",
            topic,
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |config| config.max_segment_duration = Some(age),
    )
    .await;
    runtime.start_source(&source.config).unwrap();
    produce(&broker, topic, 0, 0..1).await;
    wait_until("the first segment to seal on age", || {
        source.stats(0).durable_offset() == 0
    })
    .await;
    let sealed_at = tokio::time::Instant::now();

    // A record arrives right after the seal.
    produce(&broker, topic, 0, 1..2).await;
    wait_until("the second record", || source.stats(0).rows_ingested() == 2).await;
    // Well inside the new segment's own age: it is not sealed yet.
    assert!(
        sealed_at.elapsed() < age / 2,
        "the machine was too slow for the check"
    );
    assert_eq!(
        warehouse.committed("aged", 0).await,
        Some(0),
        "a fresh successor must not inherit the sealed segment's age"
    );
    // It does seal once its own age passes.
    wait_until("the successor to seal on its own age", || {
        source.stats(0).durable_offset() == 1
    })
    .await;
    source.stop().await;
    runtime.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// Continuous ingest inside the pool, while queries reserve from it
// ---------------------------------------------------------------------------

/// FLA-244: continuous ingest from one size-exact shared pool while reserving
/// queries run. The segment stays inside its share, seals on `max_segment_bytes`,
/// and the reader never fails or goes backwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn continuous_ingest_stays_in_its_share_and_reserving_queries_succeed() {
    let broker = redpanda::Broker::start().await;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::SessionConfig;

    const TOTAL: i64 = 200_000;
    let max_segment_bytes = 1024 * 1024_u64;
    let warehouse = Warehouse::new().await;
    let topic = "continuous";
    broker.create_topic(topic, 1).await;
    let countries = ["US", "GB", "DE", "FR", "IN", "BR", "JP", "CA"];
    let payloads: Vec<String> = (0..TOTAL)
        .map(|offset| {
            format!(
                r#"{{"city":"{}","country":"{}","population":{offset}}}"#,
                countries[usize::try_from(offset).unwrap() % countries.len()],
                countries[usize::try_from(offset / 2).unwrap() % countries.len()]
            )
        })
        .collect();
    redpanda::send_all(&broker.producer(), topic, 0, &payloads).await;

    // The pool is the ingest figure plus 32 MiB for queries.
    let probe = IngestionConfig::new(
        broker.brokers().to_owned(),
        topic.to_owned(),
        "continuous".to_owned(),
        "probe".to_owned(),
    );
    let mut sized = probe.clone();
    sized.max_segment_bytes = max_segment_bytes;
    let measure =
        Arc::new(flaredb_engine::cache_memory_pool::SharedCacheMemoryPool::new(usize::MAX / 2));
    let measure_pool = Arc::clone(&measure) as Arc<dyn MemoryPool>;
    let mut figure_reservation = IngestMemoryReservation::register(
        &measure_pool,
        &sized.table_name,
        sized.max_segment_bytes,
    )
    .unwrap();
    figure_reservation.grow(1).unwrap();
    let figure = measure.reserved();
    drop(figure_reservation);
    let limit = figure + 32 * 1024 * 1024;
    let pool = Arc::new(flaredb_engine::cache_memory_pool::SharedCacheMemoryPool::new(limit));
    let ingest_pool = Arc::clone(&pool) as Arc<dyn MemoryPool>;
    let runtime = Node {
        runtime: Arc::new(IngestionRuntime::new()),
        pool: Arc::clone(&ingest_pool),
        queue: IndexQueue::default(),
    };
    let source = register(
        &runtime,
        &warehouse,
        broker.brokers(),
        &Spec {
            table: "continuous",
            topic,
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |config| config.max_segment_bytes = max_segment_bytes,
    )
    .await;
    let mut reservation = IngestMemoryReservation::register(
        &ingest_pool,
        &source.config.table_name,
        source.config.max_segment_bytes,
    )
    .unwrap();
    reservation.grow(1).unwrap();
    assert_eq!(pool.reserved(), figure);

    let runtime_env = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()
        .unwrap();
    let query = SessionContext::new_with_config_rt(SessionConfig::new(), runtime_env);
    query
        .register_table(
            "continuous",
            Arc::new(FlareTable::live(Arc::clone(&source.provider))) as _,
        )
        .unwrap();
    runtime.start_source(&source.config).unwrap();

    let mut last_count = 0_i64;
    while source.stats(0).rows_ingested() < u64::try_from(TOTAL).unwrap() {
        let stored: u64 = source
            .provider
            .snapshot()
            .unwrap()
            .mutable()
            .iter()
            .map(|view| view.segment().estimated_bytes())
            .sum();
        assert!(
            stored <= 2 * max_segment_bytes,
            "a segment stays inside the share the table reserved (twice max_segment_bytes): {stored}"
        );
        assert!(pool.reserved() <= limit);
        let batches = query
            .sql("SELECT country, COUNT(*) FROM continuous GROUP BY country ORDER BY COUNT(*) DESC")
            .await
            .expect("the reader plans")
            .collect()
            .await
            .expect("the reader never fails");
        let count: i64 = batches
            .iter()
            .map(|batch| {
                batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .sum::<i64>()
            })
            .sum();
        assert!(count >= last_count, "a reader must never go backwards");
        last_count = count;
    }
    source.stop().await;
    runtime.shutdown().await.unwrap();
    assert!(
        source.stats(0).flushes() >= 2,
        "the run must seal more than once"
    );
    assert_eq!(
        source.count().await,
        TOTAL,
        "every ingested row is queryable"
    );
    assert_eq!(warehouse.committed("continuous", 0).await, Some(TOTAL - 1));
    assert!(pool.reserved() <= limit);
    assert!(
        pool.peak_reserved_bytes() > figure,
        "the queries must actually reserve from the same pool: peak {} vs ingest figure {figure}",
        pool.peak_reserved_bytes()
    );
    drop(reservation);
    assert_eq!(pool.reserved(), 0, "stopping releases the reservation");
}

// ---------------------------------------------------------------------------
// Ordering, lifecycle and broker-wide behaviour (FLA-187, FLA-214, FLA-168)
// ---------------------------------------------------------------------------

/// The `population` of every committed row, as another engine reads the table:
/// an Iceberg scan, which applies position deletes.
async fn populations(warehouse: &Warehouse, table: &str) -> Vec<i64> {
    let batches: Vec<RecordBatch> = warehouse
        .sink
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
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("population")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect()
}

/// Records that were already waiting when the table started reading must not
/// overtake newer records of the same key: the last record produced is the one
/// row an upsert table holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn older_records_never_overtake_newer_ones_of_the_same_key() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(8 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let topic = "native-ordering";
    broker.create_topic(topic, 1).await;
    let producer = broker.producer();
    let backlog: Vec<String> = (0..100).map(|n| record("one-key", n)).collect();
    redpanda::send_all(&producer, topic, 0, &backlog).await;
    let source = register(
        &runtime,
        &warehouse,
        broker.brokers(),
        &Spec {
            table: "native_ordering",
            topic,
            partitions: &[0],
            upsert: true,
            resume: None,
        },
        |_| {},
    )
    .await;
    runtime.start_source(&source.config).unwrap();
    // Records produced while the backlog is being consumed.
    redpanda::send(&producer, topic, 0, &record("one-key", 100)).await;
    let final_offset = redpanda::send(&producer, topic, 0, &record("one-key", 101)).await;
    wait_until("the last record", || {
        source.stats(0).source_offset() == final_offset
    })
    .await;
    assert_eq!(source.stats(0).errors(), 0);
    source.writer.flush().await.unwrap();

    let ctx = SessionContext::new();
    ctx.register_table(
        "native_ordering",
        Arc::new(FlareTable::live(Arc::clone(&source.provider))) as _,
    )
    .unwrap();
    let batches = ctx
        .sql("SELECT population FROM native_ordering")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let values: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(values, [101], "an older record overwrote the newest winner");

    // FLA-270: the next seal replaces the committed row and deletes it in its
    // commit, so an Iceberg scan returns one row for the key too.
    assert_eq!(populations(&warehouse, "native_ordering").await, [101]);
    let newest = redpanda::send(&producer, topic, 0, &record("one-key", 102)).await;
    wait_until("the newer record", || {
        source.stats(0).source_offset() == newest
    })
    .await;
    source.writer.flush().await.unwrap();
    assert_eq!(populations(&warehouse, "native_ordering").await, [102]);
    source.stop().await;
    runtime.shutdown().await.unwrap();
    assert_eq!(runtime.consumer_count(), 0);
}

/// A source of two partitions, no data-dependent timer progress, and one
/// independent source that must stay serviceable after the first shuts down: a
/// time-due seal with no further data, a manual flush that drains every
/// partition, and the release of the partitions' consumers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_time_and_manual_flushes_seal_and_a_shared_shutdown_leaves_an_independent_source_running()
 {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(8 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let (topic, idle_topic) = ("lifecycle", "lifecycle-idle");
    broker.create_topic(topic, 2).await;
    broker.create_topic(idle_topic, 1).await;
    let brokers = broker.brokers();
    let shared = register(
        &runtime,
        &warehouse,
        brokers,
        &Spec {
            table: "lifecycle",
            topic,
            partitions: &[0, 1],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    let idle = register(
        &runtime,
        &warehouse,
        brokers,
        &Spec {
            table: "independent",
            topic: idle_topic,
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |config| config.max_segment_duration = Some(Duration::from_secs(1)),
    )
    .await;
    runtime.start_source(&shared.config).unwrap();
    runtime.start_source(&idle.config).unwrap();
    wait_until("both consumers", || runtime.consumer_count() == 3).await;

    let first_offset = produce(&broker, topic, 0, 0..1).await;
    let cold_offset = produce(&broker, topic, 1, 0..1).await;
    wait_until("both partitions' records", || {
        shared.stats(0).rows_ingested() == 1 && shared.stats(1).rows_ingested() == 1
    })
    .await;
    assert!(
        shared.stats(1).durable_offset() < cold_offset,
        "manual-flush input must still be unsealed"
    );
    shared.writer.flush().await.unwrap();
    assert_eq!(shared.stats(0).durable_offset(), first_offset);
    assert_eq!(
        shared.stats(1).durable_offset(),
        cold_offset,
        "a manual flush drains every partition of the table"
    );
    assert_eq!(warehouse.committed("lifecycle", 1).await, Some(cold_offset));

    for task in &shared.tasks {
        task.request_shutdown();
    }
    for task in &shared.tasks {
        task.shutdown().await.unwrap();
    }
    wait_until("the two consumers to go", || runtime.consumer_count() == 1).await;
    assert!(
        !idle.tasks[0].is_completed(),
        "shared shutdown stopped an independent source"
    );
    let idle_offset = produce(&broker, idle_topic, 0, 0..1).await;
    wait_until("the timed record", || idle.stats(0).rows_ingested() == 1).await;
    // No further data: the wall-time seal completes on its own.
    wait_until("the time-due seal", || {
        idle.stats(0).durable_offset() == idle_offset
    })
    .await;
    idle.stop().await;
    runtime.shutdown().await.unwrap();
    assert_eq!(runtime.consumer_count(), 0);
}

/// FLA-214: the read-ahead's fetch limit is small, so a single record can be
/// many times larger than the fetch limit. Each one must still be
/// delivered whole, in order, with the small records around it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Kafka: moves 13 MiB of records"]
async fn records_larger_than_the_native_fetch_limit_are_delivered_in_order() {
    let broker = redpanda::Broker::start().await;
    const SMALL: i64 = 200;
    const LARGE: [usize; 4] = [200_000, 900_000, 3 * 1024 * 1024, 9 * 1024 * 1024];
    let runtime = runtime(64 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let topic = "native-queue-large-records";
    broker.create_topic(topic, 1).await;
    let mut payloads: Vec<String> = (0..SMALL).map(|n| record(&format!("s{n}"), n)).collect();
    payloads.extend(LARGE.iter().map(|size| {
        format!(
            r#"{{"city":"{}","country":"US","population":{size}}}"#,
            "L".repeat(*size)
        )
    }));
    payloads.extend((0..SMALL).map(|n| record(&format!("t{n}"), n)));
    let total = payloads.len();
    redpanda::send_all(&broker.producer(), topic, 0, &payloads).await;
    let source = register(
        &runtime,
        &warehouse,
        broker.brokers(),
        &Spec {
            table: "large",
            topic,
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |config| config.max_segment_bytes = 64 * 1024 * 1024,
    )
    .await;
    runtime.start_source(&source.config).unwrap();
    wait_until("every record", || {
        source.stats(0).rows_ingested() == u64::try_from(total).unwrap()
    })
    .await;
    assert_eq!(source.stats(0).errors(), 0);
    assert_eq!(
        source.stats(0).source_offset(),
        i64::try_from(total).unwrap() - 1,
        "the last record, behind four oversized ones, was consumed"
    );
    source.stop().await;
    runtime.shutdown().await.unwrap();
    assert_eq!(source.count().await, i64::try_from(total).unwrap());
}

/// Several tables on one topic and broker, each with its own checkpoint: a cold
/// partition is not stranded behind a hot backlog, malformed input is counted
/// and leaves a legal gap in the offsets, and every table commits its own
/// offsets.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Kafka: 4 partitions, three tables, a 2,000-record backlog"]
async fn multi_partition_ingestion_consumes_all_partitions() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(64 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let topic = "retained-input-acceptance";
    broker.create_topic(topic, 4).await;
    let producer = broker.producer();
    let hot: Vec<String> = (0..2000).map(|n| record(&format!("hot-{n}"), n)).collect();
    redpanda::send_all(&producer, topic, 0, &hot).await;
    redpanda::send(&producer, topic, 2, "invalid-json").await;
    let brokers = broker.brokers();
    let a = register(
        &runtime,
        &warehouse,
        brokers,
        &Spec {
            table: "table_a",
            topic,
            partitions: &[0, 1, 2, 3],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    // The same topic and partition, with its own checkpoint.
    let b = register(
        &runtime,
        &warehouse,
        brokers,
        &Spec {
            table: "table_b",
            topic,
            partitions: &[0],
            upsert: false,
            resume: Some(49),
        },
        |_| {},
    )
    .await;
    runtime.start_source(&a.config).unwrap();
    runtime.start_source(&b.config).unwrap();
    wait_until("both consumers", || runtime.consumer_count() == 5).await;
    wait_until("the hot backlog to start", || {
        a.stats(0).rows_ingested() >= 50
    })
    .await;
    let cold = r#"{"city":"cold","country":"CA","population":7000}"#;
    redpanda::send(&producer, topic, 3, cold).await;
    wait_until("the cold partition", || a.stats(3).rows_ingested() == 1).await;
    assert!(
        a.stats(0).rows_ingested() < 2000,
        "the cold partition was stranded behind the hot backlog"
    );
    wait_until("every record", || {
        a.stats(0).rows_ingested() == 2000 && b.stats(0).rows_ingested() == 1950
    })
    .await;
    assert_eq!(a.stats(2).errors(), 1, "the malformed record is counted");
    for task in a.tasks.iter().chain(&b.tasks) {
        task.request_shutdown();
    }
    a.stop().await;
    b.stop().await;
    runtime.shutdown().await.unwrap();
    assert_eq!(runtime.consumer_count(), 0);
    assert_eq!(warehouse.committed("table_a", 0).await, Some(1999));
    assert_eq!(warehouse.committed("table_b", 0).await, Some(1999));
    assert_eq!(a.count().await, 2001);
    assert_eq!(b.count().await, 1950);
}

/// The seal builds the range index the table configures: the segment's index
/// state records the configured columns' hash and its file is on disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seal_builds_the_range_index_the_table_configures() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(8 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let topic = "ranged";
    broker.create_topic(topic, 1).await;
    let columns = vec!["population".to_owned()];
    warehouse
        .sink
        .create_table(
            &warehouse.catalog,
            "ranged",
            &schema(),
            TableSettings {
                range_columns: Some(columns.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let source = register(
        &runtime,
        &warehouse,
        broker.brokers(),
        &Spec {
            table: "ranged",
            topic,
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    runtime.start_source(&source.config).unwrap();
    produce(&broker, topic, 0, 0..2).await;
    wait_until("both records", || source.stats(0).rows_ingested() == 2).await;
    source.writer.flush().await.unwrap();

    let segment = warehouse
        .catalog
        .read()
        .unwrap()
        .get_table("ranged")
        .unwrap()
        .segments()[0]
        .clone();
    assert_eq!(
        segment
            .indexes
            .config_hash(flaredb_engine::index_state::SidecarKind::Range),
        Some(flaredb_engine::catalog::compute_range_index_hash(&columns).as_str())
    );
    let range_state = segment
        .indexes
        .range
        .as_ref()
        .expect("the seal records the range index");
    let index = warehouse
        .dir
        .join("tables/ranged")
        .join(&segment.id)
        .join(&range_state.files[0]);
    assert!(index.exists(), "seal must build {}", index.display());
    source.stop().await;
    runtime.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// FLA-263: a seal whose index cannot be built still publishes its rows
// ---------------------------------------------------------------------------

/// A session over the table's sealed segments, as queries see it once nothing
/// is buffered.
fn sealed_session(warehouse: &Warehouse, source: &Source) -> SessionContext {
    common::create_test_session_with_bitmaps(
        &warehouse.catalog,
        &warehouse.dir,
        None,
        None,
        None,
        Arc::clone(&warehouse.sink),
        Arc::clone(&source.bitmaps),
    )
    .0
}

fn live_session(source: &Source) -> SessionContext {
    let ctx = SessionContext::new();
    ctx.register_table(
        "t",
        Arc::new(FlareTable::live(Arc::clone(&source.provider))) as _,
    )
    .unwrap();
    ctx
}

async fn wait_indexed(warehouse: &Warehouse, table: &str, kind: SidecarKind) {
    wait_until("the background indexer builds the missing index", || {
        warehouse
            .catalog
            .read()
            .unwrap()
            .get_table(table)
            .unwrap()
            .segments()
            .iter()
            .all(|segment| segment.indexes.get(kind).is_some())
    })
    .await;
}

/// Seal twice while no index can be built, check the rows and that ingestion
/// carries on, then remove the cause and wait for the indexes.
async fn seal_twice_with_blocked_indexes(
    table: &str,
    settings: TableSettings,
    kinds: &[SidecarKind],
    batches: [&[(&str, i64)]; 2],
    expected: [&[&str]; 2],
) -> (Warehouse, Source) {
    use std::os::unix::fs::PermissionsExt;

    let broker = redpanda::Broker::start().await;
    let warehouse = Warehouse::new().await;
    let registry = new_live_table_registry();
    let mut indexer = BackgroundIndexer::new(Arc::clone(&warehouse.catalog), warehouse.dir.clone())
        .with_provider_registry(Arc::clone(&registry));
    let runtime = runtime_queueing_to(8 * 1024 * 1024, indexer.queue());
    broker.create_topic(table, 1).await;
    let upsert = settings.upsert.is_some();
    warehouse
        .sink
        .create_table(&warehouse.catalog, table, &schema(), settings)
        .await
        .unwrap();

    let table_dir = warehouse.dir.join("tables").join(table);
    std::fs::create_dir_all(&table_dir).unwrap();
    let _restore = Writable(table_dir.clone());
    std::fs::set_permissions(&table_dir, std::fs::Permissions::from_mode(0o555)).unwrap();

    let source = register(
        &runtime,
        &warehouse,
        broker.brokers(),
        &Spec {
            table,
            topic: table,
            partitions: &[0],
            upsert,
            resume: None,
        },
        |_| {},
    )
    .await;
    registry
        .write()
        .unwrap()
        .insert(table.to_owned(), Arc::clone(&source.provider));
    runtime.start_source(&source.config).unwrap();

    let producer = broker.producer();
    let mut sent = 0;
    for (batch, expected) in batches.into_iter().zip(expected) {
        for (city, population) in batch {
            redpanda::send(&producer, table, 0, &record(city, *population)).await;
            sent += 1;
        }
        wait_until("the records", || source.stats(0).rows_ingested() == sent).await;
        source.writer.flush().await.unwrap();
        assert_eq!(
            warehouse.committed(table, 0).await,
            Some(i64::try_from(sent).unwrap() - 1)
        );
        let sql = "SELECT city, population FROM t ORDER BY city, population";
        assert_eq!(
            common::query_rows(&live_session(&source), sql).await,
            expected
        );
    }
    for segment in warehouse
        .catalog
        .read()
        .unwrap()
        .get_table(table)
        .unwrap()
        .segments()
    {
        for kind in kinds {
            assert!(segment.indexes.get(*kind).is_none(), "{kind:?}");
        }
    }
    assert_eq!(indexer.pending_for_table(table), 2 * kinds.len());

    indexer.start();
    std::fs::set_permissions(&table_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    for kind in kinds {
        wait_indexed(&warehouse, table, *kind).await;
    }
    indexer.shutdown().await;
    source.stop().await;
    runtime.shutdown().await.unwrap();
    drop(broker);
    (warehouse, source)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seal_whose_indexes_fail_publishes_its_rows_and_ingestion_carries_on() {
    let star_tree = StarTreeConfig {
        dimensions_split_order: vec!["city".to_owned()],
        metric_aggregations: vec![MetricAggregation {
            column: "population".to_owned(),
            functions: vec![AggregationFunction::Sum],
        }],
        max_leaf_records: 1,
    };
    let (warehouse, source) = seal_twice_with_blocked_indexes(
        "unindexed",
        TableSettings {
            star_tree: Some(star_tree),
            inverted_columns: Some(vec!["city".to_owned()]),
            range_columns: Some(vec!["population".to_owned()]),
            ..Default::default()
        },
        &[
            SidecarKind::StarTree,
            SidecarKind::Inverted,
            SidecarKind::Range,
        ],
        [&[("a", 1), ("b", 2)], &[("a", 3)]],
        [&["a,1", "b,2"], &["a,1", "a,3", "b,2"]],
    )
    .await;

    let ctx = sealed_session(&warehouse, &source);
    let sums = "SELECT city, SUM(population) FROM unindexed GROUP BY city ORDER BY city";
    let info = extract_query_path(
        &ctx.sql(sums)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap(),
    );
    assert_eq!(info.path, QueryPath::SegmentQuery, "{info:?}");
    assert_eq!(info.scan_segments, 0, "{info:?}");
    assert_eq!(info.indexed_segments, 2, "{info:?}");
    assert_eq!(common::query_rows(&ctx, sums).await, ["a,4", "b,2"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_seal_whose_indexes_fail_shows_each_key_once_with_its_latest_row() {
    let (warehouse, source) = seal_twice_with_blocked_indexes(
        "upserted",
        TableSettings {
            upsert: Some(UpsertConfig {
                mode: UpsertMode::Full,
                primary_key_columns: vec!["city".to_owned()],
                comparison_column: None,
            }),
            inverted_columns: Some(vec!["city".to_owned()]),
            ..Default::default()
        },
        &[SidecarKind::Inverted],
        [&[("a", 1), ("b", 2), ("a", 3)], &[("b", 4), ("c", 5)]],
        [&["a,3", "b,2"], &["a,3", "b,4", "c,5"]],
    )
    .await;

    let ctx = sealed_session(&warehouse, &source);
    let count = "SELECT COUNT(*) FROM upserted WHERE city = 'b'";
    let info = extract_query_path(
        &ctx.sql(count)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap(),
    );
    assert_eq!(info.path, QueryPath::InvertedCount, "{info:?}");
    assert_eq!(common::query_rows(&ctx, count).await, ["1"]);
    let all = "SELECT city, population FROM upserted ORDER BY city";
    assert_eq!(common::query_rows(&ctx, all).await, ["a,3", "b,4", "c,5"]);
}

// ---------------------------------------------------------------------------
// DROP while a task is ingesting (the library half: `storage_drop::drop_table`)
// ---------------------------------------------------------------------------

fn drop_registries() -> (
    flaredb_engine::bitmap_registry::BitmapRegistry,
    flaredb_engine::upsert::PkIndexRegistry,
    flaredb_engine::ingestion::live_table::LiveTableRegistry,
    flaredb_engine::query_exec::MutableSegmentsRegistry,
    HealthRegistry,
) {
    (
        new_bitmap_registry(),
        flaredb_engine::upsert::new_temporary_pk_index_registry().unwrap(),
        Arc::default(),
        Arc::default(),
        Arc::default(),
    )
}

async fn drop_table(warehouse: &Warehouse, table: &str) -> anyhow::Result<Vec<String>> {
    let (bitmaps, pk_index, table_providers, mutable_segments, health) = drop_registries();
    flaredb_engine::storage_drop::drop_table(
        Arc::clone(&warehouse.catalog),
        warehouse.dir.clone(),
        table.to_owned(),
        Arc::clone(&warehouse.sink),
        flaredb_engine::storage_drop::DropRegistries {
            bitmaps: &bitmaps,
            pk_index: &pk_index,
            table_providers: &table_providers,
            mutable_segments: &mutable_segments,
            health: &health,
        },
    )
    .await
}

/// A DROP closes the table's Iceberg generation: a seal the task still attempts
/// after it can neither commit into the dropped table nor bring it back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seal_after_a_drop_cannot_commit_into_the_dropped_table() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(8 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let topic = "drop-fence";
    broker.create_topic(topic, 1).await;
    let source = register(
        &runtime,
        &warehouse,
        broker.brokers(),
        &Spec {
            table: "dropped",
            topic,
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    runtime.start_source(&source.config).unwrap();
    produce(&broker, topic, 0, 0..3).await;
    wait_until("the records", || source.stats(0).rows_ingested() == 3).await;

    drop_table(&warehouse, "dropped").await.unwrap();
    assert!(
        !warehouse
            .sink
            .list_owned_tables()
            .await
            .unwrap()
            .contains(&"dropped".to_owned()),
        "the table left Iceberg"
    );

    // The task still holds three buffered rows and tries to seal them.
    assert!(
        source.writer.flush().await.is_err(),
        "a seal of the dropped generation must fail"
    );
    assert!(
        !warehouse
            .sink
            .list_owned_tables()
            .await
            .unwrap()
            .contains(&"dropped".to_owned()),
        "the seal did not bring the dropped table back"
    );
    assert_eq!(warehouse.committed("dropped", 0).await, None);
    let _ = source.tasks[0].shutdown().await;
    runtime.shutdown().await.unwrap();
}

/// Restores a directory's permissions when dropped, so a failed assertion does not
/// leave a temp directory nobody can delete.
struct Writable(std::path::PathBuf);

impl Drop for Writable {
    fn drop(&mut self) {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
    }
}

/// A DROP whose Iceberg drop is refused for real (the catalog's pointer directory
/// is read-only) changes nothing: the table is still in Iceberg and in memory,
/// its generation is open again, and the task keeps sealing past its last commit
/// with no row lost or repeated.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_drop_changes_nothing_and_ingestion_continues_exactly_once() {
    use std::os::unix::fs::PermissionsExt;

    let broker = redpanda::Broker::start().await;
    let runtime = runtime(8 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let topic = "refused-drop";
    broker.create_topic(topic, 1).await;
    let source = register(
        &runtime,
        &warehouse,
        broker.brokers(),
        &Spec {
            table: "refused",
            topic,
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    runtime.start_source(&source.config).unwrap();
    produce(&broker, topic, 0, 0..3).await;
    wait_until("the first records", || source.stats(0).rows_ingested() == 3).await;
    source.writer.flush().await.unwrap();
    assert_eq!(warehouse.committed("refused", 0).await, Some(2));

    let pointers = warehouse.dir.join("iceberg_catalog").join("tables");
    let _restore = Writable(pointers.clone());
    std::fs::set_permissions(&pointers, std::fs::Permissions::from_mode(0o555)).unwrap();
    let error = drop_table(&warehouse, "refused")
        .await
        .expect_err("the Iceberg drop is refused");
    assert!(
        error
            .downcast_ref::<flaredb_engine::storage_drop::DropNotPublished>()
            .is_some(),
        "the refusal is reported as not published: {error:#}"
    );
    std::fs::set_permissions(&pointers, std::fs::Permissions::from_mode(0o755)).unwrap();

    assert!(
        warehouse
            .catalog
            .read()
            .unwrap()
            .get_table("refused")
            .is_some(),
        "the table is back in memory"
    );
    assert!(
        warehouse
            .sink
            .list_owned_tables()
            .await
            .unwrap()
            .contains(&"refused".to_owned()),
        "the table is still in Iceberg"
    );
    // The generation is open again: the task seals the next records.
    produce(&broker, topic, 0, 3..5).await;
    wait_until("the next records", || source.stats(0).rows_ingested() == 5).await;
    source.writer.flush().await.unwrap();
    assert_eq!(warehouse.committed("refused", 0).await, Some(4));
    assert_eq!(source.count().await, 5, "every row once");
    source.stop().await;
    runtime.shutdown().await.unwrap();
}

/// Stopping a task saves nothing by itself: the engine saves the writer after a
/// stop, and does not for a DROP, whose rows belong to the dropped table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_task_saves_nothing_by_itself() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(8 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let topic = "stop-unsaved";
    broker.create_topic(topic, 1).await;
    let source = register(
        &runtime,
        &warehouse,
        broker.brokers(),
        &Spec {
            table: "stopped",
            topic,
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    runtime.start_source(&source.config).unwrap();
    produce(&broker, topic, 0, 0..3).await;
    wait_until("the records", || source.stats(0).rows_ingested() == 3).await;

    tokio::time::timeout(Duration::from_secs(60), source.tasks[0].shutdown())
        .await
        .expect("a stopped task completes")
        .unwrap();
    assert!(source.tasks[0].is_completed());
    assert_eq!(
        warehouse.committed("stopped", 0).await,
        None,
        "a stopped task leaves saving to whoever holds the writer"
    );
    runtime.shutdown().await.unwrap();
}

/// A DROP succeeds after a task failed to persist: the failure's unsaved input
/// belongs to the table being dropped and must not block the drop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drop_succeeds_after_a_task_failed_to_persist() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(8 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let topic = "failed-persist";
    broker.create_topic(topic, 2).await;
    let source = register(
        &runtime,
        &warehouse,
        broker.brokers(),
        &Spec {
            table: "failing",
            topic,
            partitions: &[0, 1],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    runtime.start_source(&source.config).unwrap();
    produce(&broker, topic, 0, 0..3).await;
    wait_until("the records", || source.stats(0).rows_ingested() == 3).await;
    // The seal fails for real: the table's generation is closed under the task.
    let uuid = warehouse
        .catalog
        .read()
        .unwrap()
        .get_table("failing")
        .unwrap()
        .table_uuid()
        .to_owned();
    warehouse
        .sink
        .fence_table_generation("failing", &uuid)
        .unwrap();
    assert!(source.writer.flush().await.is_err());
    // Only partition 0 had rows to save. Which partition's task sees the failed
    // writer first does not change what either reports.
    wait_until("the failed save to stop the table", || {
        let status = |partition| {
            source
                .health("failing", partition)
                .map(|(status, _)| status)
        };
        status(0).as_deref() == Some("persistence_failed")
            && status(1).as_deref() == Some("stopped")
    })
    .await;
    assert!(source.stats(0).flush_failed());
    assert!(!source.stats(1).flush_failed());

    drop_table(&warehouse, "failing")
        .await
        .expect("the drop is not blocked by the failed persist");
    assert!(
        !warehouse
            .sink
            .list_owned_tables()
            .await
            .unwrap()
            .contains(&"failing".to_owned())
    );
    for task in &source.tasks {
        let _ = task.shutdown().await;
    }
    runtime.shutdown().await.unwrap();
}

/// FLA-259: a resumed partition shows the offsets it resumed from, so `.status`
/// carries them across a stop or restart instead of starting at none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resumed_partition_shows_its_committed_offsets_before_any_new_record() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    broker.create_topic("resumed", 1).await;
    let source = register(
        &runtime,
        &warehouse,
        broker.brokers(),
        &Spec {
            table: "resumed",
            topic: "resumed",
            partitions: &[0],
            upsert: false,
            resume: Some(41),
        },
        |_| {},
    )
    .await;
    assert_eq!(source.stats(0).source_offset(), 41);
    assert_eq!(source.stats(0).durable_offset(), 41);
    // A registered task is stopped only once its source is running.
    runtime.start_source(&source.config).unwrap();
    source.stop().await;
    runtime.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// `.load` over streamed rows that are not saved yet (FLA-273)
// ---------------------------------------------------------------------------

impl Source {
    /// What `.load` into this table updates, as the REPL gives it.
    fn load_registries(&self, warehouse: &Warehouse, table: &str) -> LoadRegistries {
        let registries = LoadRegistries {
            bitmaps: Arc::clone(&self.bitmaps),
            writer: Some(self.writer.clone()),
            ..LoadRegistries::temporary().unwrap()
        };
        registries
            .pk_index
            .restore(table, self.manager.clone())
            .unwrap();
        register_live_table(
            &registries.providers,
            &warehouse.catalog,
            table,
            Arc::clone(&self.provider),
        )
        .unwrap();
        registries
    }
}

/// `.load` of one row per `(city, population)` into `table`.
async fn load_cities(
    warehouse: &Warehouse,
    registries: &LoadRegistries,
    table: &str,
    rows: &[(&str, i64)],
) -> anyhow::Result<usize> {
    let mut text = String::from("city,country,population\n");
    for (city, population) in rows {
        writeln!(text, "{city},US,{population}").unwrap();
    }
    let file = warehouse.dir.join("load.csv");
    std::fs::write(&file, text).unwrap();
    load_file(
        &warehouse.catalog,
        &warehouse.dir,
        &file,
        table,
        &warehouse.sink,
        registries,
    )
    .await
}

/// `city=population` of every row, sorted.
async fn populations_by_city(source: &Source) -> Vec<String> {
    let ctx = SessionContext::new();
    ctx.register_table(
        "t",
        Arc::new(FlareTable::live(Arc::clone(&source.provider))) as _,
    )
    .unwrap();
    let batches = ctx
        .sql("SELECT city || '=' || CAST(population AS VARCHAR) FROM t ORDER BY 1")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows())
                .map(|row| array_value_to_string(batch.column(0), row).unwrap())
                .collect::<Vec<_>>()
        })
        .collect()
}

/// A table with one row per city streamed to each of `partitions` partitions,
/// admitted and not saved.
async fn unsaved_cities(
    broker: &redpanda::Broker,
    runtime: &Node,
    warehouse: &Warehouse,
    table: &str,
    records: &[(i32, &str)],
    partitions: &[i32],
) -> Source {
    broker
        .create_topic(table, i32::try_from(partitions.len()).unwrap())
        .await;
    let producer = broker.producer();
    for &(partition, city) in records {
        redpanda::send(&producer, table, partition, &record(city, 1)).await;
    }
    let source = register(
        runtime,
        warehouse,
        broker.brokers(),
        &Spec {
            table,
            topic: table,
            partitions,
            upsert: true,
            resume: None,
        },
        |_| {},
    )
    .await;
    runtime.start_source(&source.config).unwrap();
    wait_until("the records to be admitted", || {
        let admitted: u64 = (0..partitions.len())
            .map(|partition| source.stats(partition).rows_ingested())
            .sum();
        admitted == records.len() as u64
    })
    .await;
    assert_eq!(warehouse.committed(table, 0).await, None);
    source
}

async fn stop(source: &Source, runtime: &Node) {
    source.stop().await;
    runtime.shutdown().await.unwrap();
}

/// Every unsaved row is replaced, so there is nothing to save but the position;
/// a row of another key is saved with its position; each partition has its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_load_over_unsaved_rows_saves_the_stream_position_of_every_partition() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let source = unsaved_cities(
        &broker,
        &runtime,
        &warehouse,
        "positions",
        &[(0, "a"), (1, "b"), (1, "c")],
        &[0, 1],
    )
    .await;

    let registries = source.load_registries(&warehouse, "positions");
    load_cities(&warehouse, &registries, "positions", &[("a", 9), ("b", 9)])
        .await
        .unwrap();

    // Partition 0's only row was replaced; partition 1 still had `c` to save.
    assert_eq!(warehouse.committed("positions", 0).await, Some(0));
    assert_eq!(warehouse.committed("positions", 1).await, Some(1));
    assert_eq!(populations_by_city(&source).await, ["a=9", "b=9", "c=1"]);
    stop(&source, &runtime).await;
    // The broker outlives the tasks that read it.
    drop(broker);
}

/// A record of a loaded key that arrives after the load and before the save is
/// newer than the loaded row, and is saved with the position.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_between_a_load_and_its_save_wins_and_is_saved() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let source = unsaved_cities(&broker, &runtime, &warehouse, "between", &[(0, "a")], &[0]).await;

    // The load without its save, so the record surely arrives in between.
    let mut registries = source.load_registries(&warehouse, "between");
    let writer = registries.writer.take().unwrap();
    load_cities(&warehouse, &registries, "between", &[("a", 9)])
        .await
        .unwrap();
    redpanda::send(&broker.producer(), "between", 0, &record("a", 10)).await;
    wait_until("the later record to be admitted", || {
        source.stats(0).rows_ingested() == 2
    })
    .await;
    writer.flush().await.unwrap();

    assert_eq!(warehouse.committed("between", 0).await, Some(1));
    assert_eq!(populations_by_city(&source).await, ["a=10"]);
    stop(&source, &runtime).await;
    // The broker outlives the tasks that read it.
    drop(broker);
}

/// The load is saved, the stream is not: the user is told which, and what it
/// can cost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_load_whose_stream_cannot_be_saved_says_so() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let source = unsaved_cities(&broker, &runtime, &warehouse, "unsaved", &[(0, "a")], &[0]).await;
    let registries = source.load_registries(&warehouse, "unsaved");
    // The partition gives up, leaving its row unsaved.
    source
        .writer
        .open_partitions(0..1)
        .unwrap()
        .remove(0)
        .abandon();

    let error = load_cities(&warehouse, &registries, "unsaved", &[("a", 9)])
        .await
        .unwrap_err();
    let message = format!("{error:#}");
    assert!(
        message.contains("the stream could not be saved")
            && message.contains("can come back after a restart"),
        "{message}"
    );
    assert_eq!(populations_by_city(&source).await, ["a=9"]);
    assert_eq!(warehouse.committed("unsaved", 0).await, None);
    runtime.shutdown().await.unwrap();
    // The broker outlives the tasks that read it.
    drop(broker);
}

/// A load that replaces no unsaved row saves nothing early, and one into a table
/// whose ingestion is stopped has nothing to save.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_load_saves_the_stream_only_when_it_replaced_unsaved_rows() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let source = unsaved_cities(&broker, &runtime, &warehouse, "only", &[(0, "a")], &[0]).await;
    let mut registries = source.load_registries(&warehouse, "only");

    load_cities(&warehouse, &registries, "only", &[("z", 9)])
        .await
        .unwrap();
    assert_eq!(warehouse.committed("only", 0).await, None);

    // Stopping saves what is left, and the REPL then has no task for the table.
    source.stop().await;
    registries.writer = None;
    load_cities(&warehouse, &registries, "only", &[("a", 9)])
        .await
        .unwrap();
    assert_eq!(warehouse.committed("only", 0).await, Some(0));
    assert_eq!(populations_by_city(&source).await, ["a=9", "z=9"]);
    runtime.shutdown().await.unwrap();
    // The broker outlives the tasks that read it.
    drop(broker);
}

/// A partition that starts after the load has begun, as when a topic appears
/// late, is saved too: the partitions are read when the stream is saved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_load_saves_a_partition_that_started_after_the_load_began() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let source = unsaved_cities(&broker, &runtime, &warehouse, "late", &[(0, "a")], &[0]).await;
    let registries = source.load_registries(&warehouse, "late");

    // The load waits for this lock, so the partition opens while it runs.
    let seal = source.provider.seal_lock().lock_owned().await;
    let load = load_cities(&warehouse, &registries, "late", &[("a", 9)]);
    let open = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let late = source.writer.open_partitions(1..2).unwrap().remove(0);
        let row = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(StringArray::from(vec!["b"])),
                Arc::new(StringArray::from(vec!["US"])),
                Arc::new(Int64Array::from(vec![1])),
            ],
        )
        .unwrap();
        late.write(&row, 5).await.unwrap();
        drop(seal);
    };
    tokio::join!(load, open).0.unwrap();

    assert_eq!(warehouse.committed("late", 0).await, Some(0));
    assert_eq!(warehouse.committed("late", 1).await, Some(5));
    stop(&source, &runtime).await;
    // The broker outlives the tasks that read it.
    drop(broker);
}

/// Make every later write to the key store fail, as a disk that stops taking
/// flushes does: reads keep working.
async fn fail_key_writes(source: &Source) {
    let store = Arc::clone(source.manager.as_ref().unwrap().lock().unwrap().store());
    let victim = store.open_table().unwrap();
    let write = || {
        let mut batch = store.batch();
        batch.insert(victim.keyspace(), 0_u64.to_be_bytes(), [0_u8]);
        store.commit(batch)
    };
    write().unwrap();
    // A file where the table's disk tables go makes the flush fail.
    let tables = victim.keyspace().path().join("tables");
    std::fs::remove_dir_all(&tables).unwrap();
    std::fs::write(&tables, b"").unwrap();
    victim.keyspace().rotate_memtable().unwrap();
    wait_until("key writes to fail", || write().is_err()).await;
}

/// The load's rows are published and the stream's row replaced before the key
/// index is written, so a failed write still saves the stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_load_whose_key_write_fails_still_saves_the_stream() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let source = unsaved_cities(
        &broker,
        &runtime,
        &warehouse,
        "unwritten",
        &[(0, "a")],
        &[0],
    )
    .await;
    let registries = source.load_registries(&warehouse, "unwritten");
    fail_key_writes(&source).await;

    let error = load_cities(&warehouse, &registries, "unwritten", &[("a", 9)])
        .await
        .unwrap_err();

    let message = format!("{error:#}");
    assert!(
        message.contains("write the upsert key index") && message.contains("are saved"),
        "{message}"
    );
    // It replaced an unsaved row, so it may have to be loaded again.
    assert!(!message.contains("do not load"), "{message}");
    assert_eq!(warehouse.committed("unwritten", 0).await, Some(0));
    stop(&source, &runtime).await;
    // The broker outlives the tasks that read it.
    drop(broker);
}

/// A later piece that fails before its own commit leaves the earlier pieces,
/// and the stream rows they replaced are saved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_load_that_fails_in_a_later_piece_still_saves_the_stream() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let source = unsaved_cities(&broker, &runtime, &warehouse, "partial", &[(0, "a")], &[0]).await;
    let mut registries = source.load_registries(&warehouse, "partial");
    // A share of about 1 MiB, so the file is several pieces.
    registries.memory_pool = Arc::new(GreedyMemoryPool::new(4 * 1024 * 1024));
    let mut text = String::from("city,country,population\na,US,9\n");
    for n in 0..60_000 {
        writeln!(text, "c{n},US,1").unwrap();
    }
    text.push_str("b,US,not a number\n");
    let file = warehouse.dir.join("load.csv");
    std::fs::write(&file, text).unwrap();

    let error = load_file(
        &warehouse.catalog,
        &warehouse.dir,
        &file,
        "partial",
        &warehouse.sink,
        &registries,
    )
    .await
    .unwrap_err();

    let message = format!("{error:#}");
    assert!(message.contains("are saved"), "{message}");
    assert_eq!(warehouse.committed("partial", 0).await, Some(0));
    stop(&source, &runtime).await;
    // The broker outlives the tasks that read it.
    drop(broker);
}

/// The position alone is saved with the retries of any save.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_position_commit_that_fails_once_is_retried() {
    use std::os::unix::fs::PermissionsExt as _;
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let source = unsaved_cities(&broker, &runtime, &warehouse, "retried", &[(0, "a")], &[0]).await;
    let mut registries = source.load_registries(&warehouse, "retried");
    // The load without its save, so the save below commits the position alone.
    registries.writer = None;
    load_cities(&warehouse, &registries, "retried", &[("a", 9)])
        .await
        .unwrap();
    let metadata = warehouse.dir.join("warehouse/flaredb/retried/metadata");
    let writable = std::fs::metadata(&metadata).unwrap().permissions();
    std::fs::set_permissions(&metadata, std::fs::Permissions::from_mode(0o555)).unwrap();

    let writer = source.writer.clone();
    let save = tokio::spawn(async move { writer.flush().await });
    // Attempts come at 0 s, 1 s and 3 s: the first two find the folder read-only.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    std::fs::set_permissions(&metadata, writable).unwrap();
    save.await.unwrap().unwrap();

    assert_eq!(warehouse.committed("retried", 0).await, Some(0));
    stop(&source, &runtime).await;
    // The broker outlives the tasks that read it.
    drop(broker);
}

// ---------------------------------------------------------------------------
// One batch of a partition's records (FLA-279). No broker: a topic cannot hand
// out an offset that goes back inside what one read takes, so the records and
// their offsets are given to the batch step directly.
// ---------------------------------------------------------------------------

/// A table with one partition open and no task reading it.
async fn batch_table(
    node: &Node,
    warehouse: &Warehouse,
    table: &str,
    upsert: bool,
    tune: impl FnOnce(&mut IngestionConfig),
) -> (Source, PartitionBatches) {
    let source = register(
        node,
        warehouse,
        unused_brokers(),
        &Spec {
            table,
            topic: table,
            partitions: &[],
            upsert,
            resume: None,
        },
        tune,
    )
    .await;
    let writer = source.writer.open_partitions(0..1).unwrap().remove(0);
    let batches = PartitionBatches::new(writer, table.to_owned(), table.to_owned());
    (source, batches)
}

fn records(payloads: &[(i64, String)]) -> Vec<Record<'_>> {
    payloads
        .iter()
        .map(|(offset, payload)| (*offset, payload.as_bytes()))
        .collect()
}

fn numbered(cities: &[&str]) -> Vec<(i64, String)> {
    (0..)
        .zip(cities)
        .map(|(offset, city)| (offset, record(city, offset)))
        .collect()
}

/// A value its column cannot hold costs its own record only, in a column with or
/// without a timezone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bad_timestamp_is_skipped_and_its_partition_carries_on() {
    let node = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    for (table, timezone) in [("plain_time", None), ("zoned_time", Some("UTC".into()))] {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("city", DataType::Utf8, false),
            Field::new(
                "at",
                DataType::Timestamp(TimeUnit::Millisecond, timezone),
                false,
            ),
        ]));
        let spec = Spec {
            table,
            topic: table,
            partitions: &[],
            upsert: false,
            resume: None,
        };
        let source =
            register_with_schema(&node, &warehouse, unused_brokers(), &schema, &spec, |_| {}).await;
        let writer = source.writer.open_partitions(0..1).unwrap().remove(0);
        let mut batches = PartitionBatches::new(writer, table.to_owned(), table.to_owned());
        let payloads: Vec<(i64, String)> = (0..)
            .zip([("a", "1"), ("b", "\"garbage\""), ("c", "2")])
            .map(|(offset, (city, at))| (offset, format!(r#"{{"city":"{city}","at":{at}}}"#)))
            .collect();
        let skipped = AtomicU64::new(0);

        batches.add(&records(&payloads), &skipped).await.unwrap();
        let next = [(3, r#"{"city":"d","at":3}"#.to_owned())];
        batches.add(&records(&next), &skipped).await.unwrap();

        assert_eq!(skipped.load(Ordering::Relaxed), 1, "{table}");
        assert_eq!(cities(&source).await, ["a", "c", "d"], "{table}");
    }
    node.shutdown().await.unwrap();
}

/// A save that fails while the table stops for an offset that went back is
/// reported on the partition whose rows it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_save_while_stopping_for_an_offset_is_reported() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let topic = "back-unsaved";
    broker.create_topic(topic, 2).await;
    let source = register(
        &runtime,
        &warehouse,
        broker.brokers(),
        &Spec {
            table: "back_unsaved",
            topic,
            partitions: &[0, 1],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    // Partition 1 already holds offset 100, so the topic's offset 0 goes back.
    let ahead = source.writer.open_partitions(1..2).unwrap().remove(0);
    let rows = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(StringArray::from(vec!["ahead"])),
            Arc::new(StringArray::from(vec!["US"])),
            Arc::new(Int64Array::from(vec![1])),
        ],
    )
    .unwrap();
    ahead.write(&rows, 100).await.unwrap();
    runtime.start_source(&source.config).unwrap();
    produce(&broker, topic, 0, 0..3).await;
    wait_until("the rows of the first partition", || {
        source.stats(0).rows_ingested() == 3
    })
    .await;
    let uuid = warehouse
        .catalog
        .read()
        .unwrap()
        .get_table("back_unsaved")
        .unwrap()
        .table_uuid()
        .to_owned();
    warehouse
        .sink
        .fence_table_generation("back_unsaved", &uuid)
        .unwrap();

    produce(&broker, topic, 1, 0..1).await;
    wait_until("the table to stop", || {
        source
            .health("back_unsaved", 1)
            .is_some_and(|(status, _)| status == "offset_went_back")
    })
    .await;

    let (status, _) = source.health("back_unsaved", 0).expect("health");
    assert_eq!(status, "persistence_failed");
    assert!(source.stats(0).flush_failed());
    assert!(source.tasks[0].shutdown().await.is_err());
    runtime.shutdown().await.unwrap();
}

/// A save made from outside the task, as `.flush` makes one, that fails stops a
/// partition that has nothing to read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quiet_partition_reports_a_save_that_failed_without_it() {
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let topic = "quiet-failed-save";
    broker.create_topic(topic, 1).await;
    let source = register(
        &runtime,
        &warehouse,
        broker.brokers(),
        &Spec {
            table: "quiet_failed_save",
            topic,
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    runtime.start_source(&source.config).unwrap();
    produce(&broker, topic, 0, 0..1).await;
    wait_until("the record", || source.stats(0).source_offset() == 0).await;
    // Long enough for the end of the partition to have been reported too: from
    // then on nothing arrives.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let uuid = warehouse
        .catalog
        .read()
        .unwrap()
        .get_table("quiet_failed_save")
        .unwrap()
        .table_uuid()
        .to_owned();
    warehouse
        .sink
        .fence_table_generation("quiet_failed_save", &uuid)
        .unwrap();

    source.writer.flush().await.expect_err("the save fails");

    wait_until("the partition to report it", || {
        source
            .health("quiet_failed_save", 0)
            .is_some_and(|(status, _)| status == "persistence_failed")
    })
    .await;
    assert!(source.tasks[0].shutdown().await.is_err());
    runtime.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_makes_one_key_store_commit_and_the_last_record_of_a_key_wins() {
    let node = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let (source, mut batches) = batch_table(&node, &warehouse, "one_commit", true, |_| {}).await;
    let store = Arc::clone(source.manager.as_ref().unwrap().lock().unwrap().store());
    let payloads = numbered(&["a", "b", "a", "c", "a"]);
    let before = store.sequence_number();

    let skipped = AtomicU64::new(0);
    batches.add(&records(&payloads), &skipped).await.unwrap();

    assert_eq!(
        store.sequence_number() - before,
        1,
        "one commit for the batch"
    );
    assert_eq!(populations_by_city(&source).await, ["a=4", "b=1", "c=3"]);
    node.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_malformed_record_in_the_middle_of_a_batch_is_skipped_on_its_own() {
    let node = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let (source, mut batches) = batch_table(&node, &warehouse, "malformed", false, |_| {}).await;
    let mut payloads = numbered(&["a", "b", "c", "d"]);
    payloads[1].1 = "not json".to_owned();
    payloads[2].1 = "[1]".to_owned();

    let skipped = AtomicU64::new(0);
    batches.add(&records(&payloads), &skipped).await.unwrap();

    assert_eq!(skipped.load(Ordering::Relaxed), 2);
    assert_eq!(cities(&source).await, ["a", "d"]);
    source.writer.flush().await.unwrap();
    assert_eq!(warehouse.committed("malformed", 0).await, Some(3));
    node.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_offset_that_goes_back_in_a_batch_keeps_the_records_before_it() {
    let node = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let (source, mut batches) = batch_table(&node, &warehouse, "went_back", false, |_| {}).await;
    let mut payloads = numbered(&["a", "b", "c", "d", "e"]);
    payloads[3].0 = 1;

    let skipped = AtomicU64::new(0);
    let error = batches
        .add(&records(&payloads), &skipped)
        .await
        .unwrap_err();

    assert!(
        matches!(error, BatchError::OffsetWentBack { offset: 1, last: 2 }),
        "{error:?}"
    );
    assert_eq!(cities(&source).await, ["a", "b", "c"]);
    node.shutdown().await.unwrap();
}

/// The batch's first record is checked against the last one taken, although its
/// last record is past it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_that_starts_before_the_last_offset_adds_nothing() {
    let node = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let (source, mut batches) = batch_table(&node, &warehouse, "stale_start", false, |_| {}).await;
    let skipped = AtomicU64::new(0);
    let taken = vec![(10, record("z", 0))];
    batches.add(&records(&taken), &skipped).await.unwrap();
    let payloads = vec![(5, record("a", 1)), (20, record("b", 2))];

    let error = batches
        .add(&records(&payloads), &skipped)
        .await
        .unwrap_err();

    assert!(
        matches!(
            error,
            BatchError::OffsetWentBack {
                offset: 5,
                last: 10
            }
        ),
        "{error:?}"
    );
    assert_eq!(cities(&source).await, ["z"]);
    node.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_record_no_segment_can_hold_is_named_with_its_offset() {
    let node = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let (source, mut batches) = batch_table(&node, &warehouse, "too_large", false, |config| {
        config.max_segment_bytes = LIMIT;
    })
    .await;
    let large = "L".repeat(1024 * 1024);
    let payloads = numbered(&["a", "b", &large, "c"]);

    let skipped = AtomicU64::new(0);
    let error = batches
        .add(&records(&payloads), &skipped)
        .await
        .unwrap_err();

    let BatchError::CannotFit(error) = error else {
        panic!("{error:?}");
    };
    assert!(error.to_string().contains("offset=2 "), "{error}");
    assert_eq!(cities(&source).await, ["a", "b"]);
    node.shutdown().await.unwrap();
}

/// A batch that does not fit the rows left in the segment saves it first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_past_the_segments_row_limit_saves_the_segment_first() {
    let node = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let (source, mut batches) = batch_table(&node, &warehouse, "row_limit", false, |config| {
        config.max_rows_per_segment = 5;
    })
    .await;
    let payloads = numbered(&["a", "b", "c", "d", "e", "f"]);
    let records = records(&payloads);

    let skipped = AtomicU64::new(0);
    batches.add(&records[..3], &skipped).await.unwrap();
    batches.add(&records[3..], &skipped).await.unwrap();

    assert_eq!(warehouse.committed("row_limit", 0).await, Some(2));
    assert_eq!(cities(&source).await, ["a", "b", "c", "d", "e", "f"]);
    node.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// Compressed Kafka batches (FLA-282)
// ---------------------------------------------------------------------------

/// The compression codec (attributes bits 0-2) of each data batch in a
/// Redpanda segment file: 0 none, 3 lz4, 4 zstd. Redpanda stores each batch
/// with a 4-byte header CRC, a little-endian 4-byte total size, then the batch
/// header; the record batch type at offset 16 is 1 for topic data (2 is the
/// partition's configuration batch) and the attributes are at offset 21.
fn stored_batch_codecs(log: &[u8]) -> Vec<u8> {
    let mut codecs = Vec::new();
    let mut offset = 0;
    while offset + 61 <= log.len() {
        let size = u32::from_le_bytes(log[offset + 4..offset + 8].try_into().unwrap()) as usize;
        if size < 61 || offset + size > log.len() {
            break;
        }
        if log[offset + 16] == 1 {
            let attributes = u16::from_le_bytes(log[offset + 21..offset + 23].try_into().unwrap());
            codecs.push((attributes & 0x07) as u8);
        }
        offset += size;
    }
    codecs
}

/// FLA-282: a topic holding uncompressed, lz4 and zstd batches together is
/// ingested completely with the right values. The batches are produced with
/// `rpk` inside the broker container, so the test also proves the codecs are
/// really stored before our client reads them and runs before zstd support
/// exists in our producer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_uncompressed_lz4_and_zstd_batches_are_ingested_completely() {
    const PER_CODEC: usize = 50;
    let broker = redpanda::Broker::start().await;
    let runtime = runtime(16 * 1024 * 1024);
    let warehouse = Warehouse::new().await;
    let topic = "compressed-batches";
    broker.create_topic(topic, 1).await;

    produce(&broker, topic, 0, 0..1).await;
    let mut expected_rows = vec![("c0".to_owned(), 0_i64)];
    let lz4_payloads: Vec<String> = (0..PER_CODEC)
        .map(|row| {
            let population = 1000 + i64::try_from(row).unwrap();
            let city = format!("lz4-{row:02}-{}", "x".repeat(240));
            expected_rows.push((city.clone(), population));
            record(&city, population)
        })
        .collect();
    broker
        .produce_with_rpk(topic, 0, "lz4", &lz4_payloads)
        .await;
    let zstd_payloads: Vec<String> = (0..PER_CODEC)
        .map(|row| {
            let population = 2000 + i64::try_from(row).unwrap();
            let city = format!("zstd-{row:02}-{}", "y".repeat(240));
            expected_rows.push((city.clone(), population));
            record(&city, population)
        })
        .collect();
    broker
        .produce_with_rpk(topic, 0, "zstd", &zstd_payloads)
        .await;
    expected_rows.sort();
    let expected_count = expected_rows.len();
    let last_offset = i64::try_from(expected_count).unwrap() - 1;

    let codecs = stored_batch_codecs(&broker.topic_log(topic).await);
    assert_eq!(
        codecs,
        [0, 3, 4],
        "the topic must store one uncompressed, one lz4 and one zstd batch"
    );

    let source = register(
        &runtime,
        &warehouse,
        broker.brokers(),
        &Spec {
            table: "compressed",
            topic,
            partitions: &[0],
            upsert: false,
            resume: None,
        },
        |_| {},
    )
    .await;
    runtime.start_source(&source.config).unwrap();
    let ready = tokio::time::timeout(Duration::from_secs(30), async {
        while source.stats(0).rows_ingested() < u64::try_from(expected_count).unwrap() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        ready.is_ok(),
        "timed out with {}/{} rows, source_offset {}, health {:?}, errors {}",
        source.stats(0).rows_ingested(),
        expected_count,
        source.stats(0).source_offset(),
        source.health("compressed", 0),
        source.stats(0).errors(),
    );
    assert_eq!(source.stats(0).source_offset(), last_offset);
    source.stop().await;
    runtime.shutdown().await.unwrap();

    assert_eq!(source.count().await, i64::try_from(expected_count).unwrap());
    assert_eq!(
        warehouse.committed("compressed", 0).await,
        Some(last_offset)
    );
    let ctx = SessionContext::new();
    ctx.register_table(
        "t",
        Arc::new(FlareTable::live(Arc::clone(&source.provider))) as _,
    )
    .unwrap();
    let batches = ctx
        .sql("SELECT city, population FROM t ORDER BY city")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let cities = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let populations = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((cities.value(row).to_owned(), populations.value(row)));
        }
    }
    assert_eq!(rows, expected_rows);
}
