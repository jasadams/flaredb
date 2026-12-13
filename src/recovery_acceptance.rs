//! Real startup recovery acceptance. These fixtures call the production tracked
//! recovery entry point, including Kafka metadata, provider installation, Ready
//! publication and the pooled dispatcher. Iceberg uses real physical Parquet in
//! a MemoryCatalog warehouse; container-backed Kafka tests require an explicit
//! `--ignored` run, like the ingestion dispatcher acceptance suite.

use super::*;
use std::collections::HashMap;
use std::time::Duration;

use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::{CatalogBuilder, NamespaceIdent, TableIdent};
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewPartitions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rust_olap::health::{RecoveryRegistry, RecoveryStatus};
use rust_olap::iceberg_sink::{IcebergSink, SegmentCommit, SegmentWriteConfig};
use rust_olap::index_cache::{BloomFilterCache, InvertedIndexCache, StarTreeIndexCache};
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::upsert::{UpsertConfig, UpsertMode};
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{GenericImage, ImageExt};

const TOPIC: &str = "iceberg-recovery-acceptance";

fn ingestion_pool() -> Arc<dyn MemoryPool> {
    ingestion_pool_at(64 * 1024 * 1024)
}

fn ingestion_pool_at(cap: usize) -> Arc<dyn MemoryPool> {
    Arc::new(GreedyMemoryPool::new(cap))
}

fn upsert_config() -> UpsertConfig {
    UpsertConfig {
        mode: UpsertMode::Full,
        primary_key_columns: vec!["id".to_owned()],
        comparison_column: None,
        max_entries: None,
    }
}

struct Startup {
    data: tempfile::TempDir,
    _warehouse: tempfile::TempDir,
    schema: SchemaRef,
    sink: Arc<IcebergSink>,
    /// The writable catalog behind the sink (the sink's `catalog()` is read-only).
    backend: Arc<dyn iceberg::Catalog>,
    catalog: Arc<RwLock<Catalog>>,
    state: ReplState,
    context: SessionContext,
    recovery: RecoveryRegistry,
}

impl Startup {
    async fn new(brokers: &str, tables: &[&str]) -> Self {
        Self::new_with_upsert(brokers, tables, true).await
    }

    async fn new_append_only(brokers: &str, tables: &[&str]) -> Self {
        Self::new_with_upsert(brokers, tables, false).await
    }

    async fn new_with_upsert(brokers: &str, tables: &[&str], upsert: bool) -> Self {
        let data = tempfile::tempdir().unwrap();
        let warehouse = tempfile::tempdir().unwrap();
        let memory = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory))
            .load(
                "owned",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_owned(),
                    warehouse.path().to_str().unwrap().to_owned(),
                )]),
            )
            .await
            .unwrap();
        let memory: Arc<dyn iceberg::Catalog> = Arc::new(memory);
        let sink = Arc::new(IcebergSink::with_catalog(Arc::clone(&memory), "recovery"));
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let catalog = Arc::new(RwLock::new(Catalog::new(data.path())));
        for table in tables {
            let mut ingestion = IngestionConfig::new(
                brokers.to_owned(),
                TOPIC.to_owned(),
                (*table).to_owned(),
                // The same broker/group/topic must still have separate
                // table replay assignments in the production pool.
                "recovery-same-group".to_owned(),
            );
            ingestion.max_segment_bytes = 4 * 1024 * 1024;
            sink.create_table(
                &catalog,
                table,
                &schema,
                rust_olap::table_settings::TableSettings {
                    upsert: upsert.then(upsert_config),
                    ingestion: Some(ingestion),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        }
        let mut state = ReplState::new(
            &catalog,
            data.path(),
            Arc::new(RwLock::new(HashMap::new())),
            Arc::new(RwLock::new(HashMap::new())),
            Arc::new(ParquetMetadataCache::new(16)),
            crate::repl::StorageWiring {
                object_store_config: None,
                iceberg_sink: Arc::clone(&sink),
            },
            crate::repl::IndexCaches {
                star_tree: Arc::new(StarTreeIndexCache::new(0)),
                inverted: Arc::new(InvertedIndexCache::new(1024 * 1024)),
                bloom: Arc::new(BloomFilterCache::new(0)),
                range: None,
            },
        );
        state.ingestion_memory_pool = Some(ingestion_pool());
        let recovery = rust_olap::health::new_recovery_registry();
        crate::seed_recovery_registry(&recovery, &catalog).unwrap();
        // As `main` does: the state's query-side registry is the server's.
        state.recovery = Arc::clone(&recovery);
        Self {
            data,
            _warehouse: warehouse,
            schema,
            sink,
            backend: memory,
            catalog,
            state,
            context: SessionContext::new(),
            recovery,
        }
    }

    fn batch(&self, keys: Vec<i64>) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(&self.schema),
            vec![Arc::new(Int64Array::from(keys))],
        )
        .unwrap()
    }

    async fn commit(&self, table: &str, partition: i32, offset: i64, keys: Vec<i64>) {
        self.sink
            .commit_segment(SegmentCommit {
                table,
                arrow_schema: &self.schema,
                batches: &[self.batch(keys)],
                segment_id: &format!("{table}__p{partition}__o{offset}"),
                watermark: &rust_olap::iceberg_sink::OffsetWatermark::new(
                    TOPIC,
                    vec![(partition, offset)],
                ),
                schema_id: 0,
                write_config: SegmentWriteConfig::default(),
            })
            .await
            .unwrap();
    }

    /// Production restart: the catalog is read from disk, every table's committed
    /// state is rebuilt from Iceberg, then ingestion resumes.
    async fn recover(&mut self) {
        *self.catalog.write().unwrap() = Catalog::new(self.data.path());
        rust_olap::committed_recovery::load_catalog_from_iceberg(&self.catalog, &self.sink)
            .await
            .unwrap();
        self.recover_committed().await;
        recover_ingestions_tracked(
            &self.context,
            self.data.path(),
            &self.catalog,
            &mut self.state,
        )
        .unwrap();
    }

    async fn delete_committed_file(&self, table: &str) {
        let view = self
            .sink
            .capture_committed_snapshot(table)
            .await
            .unwrap()
            .unwrap();
        let loaded = self
            .sink
            .catalog()
            .load_table(&TableIdent::new(
                NamespaceIdent::new("recovery".to_owned()),
                table.to_owned(),
            ))
            .await
            .unwrap();
        loaded
            .file_io()
            .delete(&view.data_files[0].url)
            .await
            .unwrap();
    }

    /// A table whose committed input is gone is `Unavailable`: it installs no
    /// provider or primary-key index, starts no ingestion, and serves no segments
    /// from memory.
    fn assert_refused_without_consumption(&self) {
        assert_eq!(
            rust_olap::health::status_nonblocking(&self.recovery, "events"),
            Some(RecoveryStatus::Unavailable)
        );
        assert!(self.state.active_ingestions.is_empty());
        assert!(
            self.state.ingestion_runtime.is_none()
                || self
                    .state
                    .ingestion_runtime
                    .as_ref()
                    .is_some_and(|runtime| runtime.native_queue_counts() == (0, 0))
        );
        assert!(
            self.state
                .table_provider_registry
                .read()
                .unwrap()
                .is_empty()
        );
        assert!(self.state.pk_index_registry.read().unwrap().is_empty());
        assert_eq!(
            self.catalog
                .read()
                .unwrap()
                .get_table("events")
                .unwrap()
                .segments()
                .len(),
            0,
            "failed reconstruction cannot install the unverified committed segment"
        );
    }

    /// Queries through the production schema refuse the table, naming it and the
    /// failure, instead of reading an empty or stale table.
    async fn assert_queries_name_the_table_and_cause(&self) {
        let schema = rust_olap::schema_provider::OlapSchema::new(
            Arc::clone(&self.catalog),
            Arc::new(InvertedIndexCache::new(0)),
            Arc::new(BloomFilterCache::new(0)),
            None,
            Arc::new(ParquetMetadataCache::new(0)),
        )
        .with_recovery_registry(Arc::clone(&self.recovery));
        let ctx = SessionContext::new();
        ctx.catalog("datafusion")
            .unwrap()
            .register_schema("public", Arc::new(schema))
            .unwrap();
        let error = ctx
            .sql("SELECT * FROM events")
            .await
            .expect_err("the unavailable table cannot be queried")
            .to_string();
        assert!(
            error.contains("table 'events' is unavailable")
                && error.contains("could not be rebuilt from Iceberg at startup"),
            "got: {error}"
        );
    }

    async fn recover_committed(&self) {
        crate::recovery::prepare_committed_state(
            None,
            None,
            self.data.path(),
            &self.catalog,
            &self.state,
        )
        .await
        .unwrap();
    }

    fn assert_validity(&self, table: &str, id: &str, expected: &[u32]) {
        let bitmap = rust_olap::bitmap_registry::get_bitmap(&self.state.bitmap_registry, table, id)
            .expect("production recovery installed segment validity");
        assert_eq!(bitmap.iter().collect::<Vec<_>>(), expected);
    }

    fn assert_start_offsets(&self, table: &str, expected: &[(i32, i64)]) {
        let active = self.state.active_ingestions.get(table).unwrap();
        let mut actual: Vec<_> = active
            .mutable_segments
            .read()
            .unwrap()
            .iter()
            .map(|segment| (segment.partition(), segment.start_offset()))
            .collect();
        actual.sort_unstable();
        assert_eq!(
            actual, expected,
            "each table resumes its own durable source position"
        );
    }

    async fn shutdown(&mut self) {
        for active in self.state.active_ingestions.values_mut() {
            active.stop().await.unwrap();
        }
        if let Some(runtime) = &self.state.ingestion_runtime {
            runtime.shutdown().await.unwrap();
        }
    }
}

async fn seed_kafka(brokers: &str) {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    admin
        .create_topics(
            &[NewTopic::new(TOPIC, 2, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .unwrap()[0]
        .as_ref()
        .unwrap();
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("message.timeout.ms", "30000")
        .create()
        .unwrap();
    for partition in 0..2 {
        let count = if partition == 0 { 26 } else { 8 };
        for offset in 0..count {
            let id = match (partition, offset) {
                (1, _) => 200,
                (0, 0..=5) => {
                    if offset % 2 == 0 {
                        30
                    } else {
                        20
                    }
                }
                (0, 6..=10) => {
                    if offset % 2 == 0 {
                        10
                    } else {
                        20
                    }
                }
                (0, 11..=20) => 20,
                _ => {
                    if offset % 2 == 0 {
                        40
                    } else {
                        10
                    }
                }
            };
            let payload = format!("{{\"id\":{id}}}");
            let delivery = producer
                .send(
                    FutureRecord::to(TOPIC)
                        .partition(partition)
                        .payload(&payload)
                        .key("pk"),
                    Duration::from_secs(30),
                )
                .await
                .unwrap();
            assert_eq!(delivery.offset, i64::from(offset));
        }
    }
}

async fn recover_committed_history(brokers: &str) {
    let mut startup = Startup::new(brokers, &["events", "mirror"]).await;
    startup.commit("events", 0, 10, vec![20, 10]).await;
    startup.commit("events", 1, 7, vec![200]).await;
    // A later commit supersedes committed key 10.
    startup.commit("events", 0, 25, vec![40, 10]).await;
    startup.commit("mirror", 0, 3, vec![30, 20]).await;
    startup.commit("mirror", 1, 7, vec![200]).await;
    startup.recover().await;
    for table in ["events", "mirror"] {
        assert_eq!(
            rust_olap::health::status_nonblocking(&startup.recovery, table),
            Some(RecoveryStatus::Ready)
        );
        assert!(
            startup
                .state
                .table_provider_registry
                .read()
                .unwrap()
                .contains_key(table)
        );
    }
    startup.assert_start_offsets("events", &[(0, 26), (1, 8)]);
    startup.assert_start_offsets("mirror", &[(0, 4), (1, 8)]);
    startup.assert_validity("events", "events__p0__o10", &[0]);
    startup.assert_validity("events", "events__p1__o7", &[0]);
    startup.assert_validity("events", "events__p0__o25", &[0, 1]);
    assert_eq!(
        startup.state.pk_index_registry.read().unwrap()["events"]
            .lock()
            .unwrap()
            .len(),
        4
    );
    assert_authoritative_catalog(&startup).await;
    assert_sql_keys(&startup, "events", &[10, 20, 40, 200]).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let rows: u64 = startup.state.active_ingestions["mirror"]
                .source
                .tasks()
                .iter()
                .map(|task| task.stats().rows_ingested())
                .sum();
            if rows == 22 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("mirror independently replays offsets 4 through 25");
    assert!(
        startup.state.active_ingestions["events"]
            .source
            .tasks()
            .iter()
            .all(|task| task.stats().rows_ingested() == 0)
    );
    assert_sql_keys(&startup, "mirror", &[10, 20, 30, 40, 200]).await;
    command_stop_reset_and_restart(&mut startup, brokers).await;
    assert_eq!(
        committed_offset(&startup, "mirror", 0).await,
        Some(25),
        "replayed table advances only after actual shutdown seal"
    );
}

async fn committed_offset(startup: &Startup, table: &str, partition: i32) -> Option<i64> {
    startup
        .sink
        .committed_watermark(table)
        .await
        .unwrap()
        .and_then(|watermark| watermark.offset(partition))
}

async fn assert_authoritative_catalog(startup: &Startup) {
    let captured = startup
        .sink
        .capture_committed_snapshot("events")
        .await
        .unwrap()
        .unwrap();
    let cat = startup.catalog.read().unwrap();
    let table = cat.get_table("events").unwrap();
    assert_eq!(table.segments().len(), 3);
    for file in captured.data_files {
        let segment = table
            .segments()
            .iter()
            .find(|s| s.id == file.segment_id)
            .unwrap();
        assert_eq!(segment.parquet_location, file.url);
        assert_eq!(u64::try_from(segment.row_count).unwrap(), file.record_count);
    }
}

async fn missing_committed_file_prevents_ready_and_consumption(brokers: &str) {
    let mut startup = Startup::new(brokers, &["events"]).await;
    startup.commit("events", 0, 20, vec![20]).await;
    startup.delete_committed_file("events").await;
    startup.recover().await;
    startup.assert_refused_without_consumption();
    startup.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Redpanda through testcontainers (Podman/Docker)"]
async fn iceberg_crash_recovery_installs_winners_before_ready_and_replay() {
    let (broker, brokers) = start_redpanda().await;
    seed_kafka(&brokers).await;
    fresh_config_sources_start_as_one_pool(&brokers).await;
    command_admission_refusals_preserve_state(&brokers).await;
    recover_committed_history(&brokers).await;
    committed_partition_history_preserves_commit_order(&brokers).await;
    missing_committed_file_prevents_ready_and_consumption(&brokers).await;
    broker.stop().await.unwrap();
}

/// The startup step rejects missing physical input before any intake runtime
/// exists. This default test supplements the tracked Ready/Failed and actual
/// broker replay fixture above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_committed_input_cannot_install_catalog_or_resume_offsets() {
    let startup = Startup::new("127.0.0.1:1", &["events"]).await;
    startup.commit("events", 0, 20, vec![20]).await;
    startup.delete_committed_file("events").await;
    startup.recover_committed().await;
    startup.assert_refused_without_consumption();
    startup.assert_queries_name_the_table_and_cause().await;
}

/// Ingestion resumes one past the offset each partition last committed to
/// Iceberg. Nothing else records an offset: no offsets file exists, and a
/// partition with no commit starts at the beginning.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resume_offsets_are_the_committed_watermark_plus_one_with_no_offsets_file() {
    let startup = Startup::new("127.0.0.1:1", &["events"]).await;
    startup.commit("events", 0, 10, vec![20, 10]).await;
    startup.commit("events", 1, 7, vec![200]).await;
    startup.commit("events", 0, 20, vec![20]).await;
    assert!(
        std::fs::read_dir(startup.data.path().join("tables"))
            .into_iter()
            .flatten()
            .flatten()
            .all(|entry| !entry.file_name().to_string_lossy().contains("offsets")),
        "no offsets file is kept"
    );
    let config = startup
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .ingestion_config()
        .unwrap()
        .clone();
    let watermark = committed_watermark(&startup.state, "events", &config).unwrap();
    // Three partitions: the third has never committed.
    let committed: Vec<_> = (0..3)
        .map(|partition| watermark.as_ref().and_then(|mark| mark.offset(partition)))
        .collect();
    assert_eq!(committed, [Some(20), Some(7), None]);
    let mut wrong_topic = config;
    wrong_topic.topic = "another-topic".to_owned();
    assert!(
        committed_watermark(&startup.state, "events", &wrong_topic).is_err(),
        "a watermark of another source cannot set the resume point"
    );
}

/// The REPL entry points keep a table whose committed state could not be rebuilt
/// refused: the blanket "mark everything ready" step leaves it, the recovery of
/// ingestions starts nothing for it, and a command to start its ingestion fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_repl_entry_points_keep_an_unavailable_table_refused() {
    let mut startup = Startup::new("127.0.0.1:1", &["events"]).await;
    startup.commit("events", 0, 20, vec![20]).await;
    // The in-memory catalog still lists a segment; it is not trusted.
    startup
        .catalog
        .write()
        .unwrap()
        .add_segment(
            "events",
            rust_olap::catalog::SegmentMetadata {
                id: "events__p0__o20".to_owned(),
                row_count: 1,
                size_bytes: 1,
                parquet_location: "file:///gone.parquet".to_owned(),
                indexes: Default::default(),
            },
        )
        .unwrap();
    startup.delete_committed_file("events").await;
    startup.recover_committed().await;

    crate::mark_all_ready(&startup.recovery, &startup.catalog);
    assert_eq!(
        rust_olap::health::status_nonblocking(&startup.recovery, "events"),
        Some(RecoveryStatus::Unavailable),
        "marking the REPL's tables ready does not clear it"
    );
    recover_ingestions(
        &startup.context,
        startup.data.path(),
        &startup.catalog,
        &mut startup.state,
    )
    .unwrap();
    assert!(startup.state.active_ingestions.is_empty());
    assert!(startup.state.ingestion_runtime.is_none());

    let config = startup
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .ingestion_config()
        .unwrap()
        .clone();
    let error = start_ingestion_pipeline(
        &startup.context,
        startup.data.path(),
        &startup.catalog,
        &mut startup.state,
        "events",
        &config,
    )
    .unwrap_err();
    assert!(format!("{error:#}").contains("unavailable"), "{error:#}");
    assert!(startup.state.active_ingestions.is_empty());
    startup.assert_refused_without_consumption();
}

/// Dropping an Unavailable table forgets the mark: the name can be created
/// again, queried, and have ingestion started, without a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_unavailable_table_can_be_created_again() {
    let mut startup = Startup::new("127.0.0.1:1", &["events"]).await;
    startup.commit("events", 0, 20, vec![20]).await;
    startup.delete_committed_file("events").await;
    startup.recover_committed().await;
    startup.assert_refused_without_consumption();

    // A drop needs no reader policy or writer gate: dropping the Iceberg table
    // is the durable step and the local directory is deleted directly.
    crate::repl::commands::table::handle_drop(
        &startup.catalog,
        startup.data.path(),
        "events",
        None,
        &startup.sink,
        &startup.state.recovery,
        rust_olap::storage_drop::DropRegistries {
            bitmaps: &startup.state.bitmap_registry,
            pk_index: &startup.state.pk_index_registry,
            table_providers: &startup.state.table_provider_registry,
            mutable_segments: &startup.state.mutable_segments_registry,
            health: &startup.state.health_registry,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        rust_olap::health::status_nonblocking(&startup.recovery, "events"),
        None
    );
    startup
        .catalog
        .write()
        .unwrap()
        .create_table("events", Arc::clone(&startup.schema))
        .unwrap();

    let schema = rust_olap::schema_provider::OlapSchema::new(
        Arc::clone(&startup.catalog),
        Arc::new(InvertedIndexCache::new(0)),
        Arc::new(BloomFilterCache::new(0)),
        None,
        Arc::new(ParquetMetadataCache::new(0)),
    )
    .with_recovery_registry(Arc::clone(&startup.recovery));
    let ctx = SessionContext::new_with_config(
        rust_olap::default_session_config().with_extension(Arc::clone(&startup.sink)),
    );
    ctx.catalog("datafusion")
        .unwrap()
        .register_schema("public", Arc::new(schema))
        .unwrap();
    let rows = ctx
        .sql("SELECT * FROM events")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert!(rows.iter().all(|batch| batch.num_rows() == 0));

    let mut config = IngestionConfig::new(
        "127.0.0.1:1".to_owned(),
        TOPIC.to_owned(),
        "events".to_owned(),
        "recreated".to_owned(),
    );
    config.max_segment_bytes = 4 * 1024 * 1024;
    // The brokers are unreachable, which the table's source reports and retries
    // on the metadata interval; the recreated table is not refused as
    // unavailable.
    start_ingestion_pipeline(
        &startup.context,
        startup.data.path(),
        &startup.catalog,
        &mut startup.state,
        "events",
        &config,
    )
    .unwrap();
    let health = startup.state.health_registry.read().unwrap();
    let reported = &health["events"];
    assert_eq!(reported.status, "error");
    assert!(
        !reported.error.as_deref().unwrap().contains("unavailable"),
        "not refused as unavailable: {reported:?}"
    );
    drop(health);
    startup.shutdown().await;
}

/// FLA-240: a local table directory with no table in Iceberg is left over from a
/// DROP that crashed between the Iceberg drop and the local delete; startup
/// removes it and keeps the local state of catalog tables.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_deletes_local_table_directories_iceberg_does_not_hold() {
    let startup = Startup::new("127.0.0.1:1", &["kept"]).await;
    let tables = startup.data.path().join("tables");
    std::fs::create_dir_all(tables.join("stray/segment")).unwrap();
    std::fs::write(tables.join("stray/segment/indexes.json"), b"{}").unwrap();
    std::fs::create_dir_all(tables.join("kept")).unwrap();
    std::fs::write(tables.join("kept/keep.txt"), b"kept").unwrap();

    startup.recover_committed().await;

    assert!(
        !tables.join("stray").exists(),
        "a local directory whose table Iceberg does not hold must be deleted"
    );
    assert!(
        tables.join("kept/keep.txt").exists(),
        "a catalog table keeps its local state"
    );
}

/// FLA-240: a local directory records the Iceberg UUID its index state belongs
/// to. When a dropped table's name is reused, the leftover directory must not be
/// treated as the new generation's state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_sweeps_a_reused_name_left_by_a_dropped_generation() {
    let startup = Startup::new("127.0.0.1:1", &["events"]).await;
    startup
        .sink
        .update_table_config(&startup.catalog, "events", |settings| {
            settings.inverted_columns = Some(vec!["id".to_owned()]);
        })
        .await
        .unwrap();
    let parquet = startup.data.path().join("rows.parquet");
    let batch = RecordBatch::try_new(
        Arc::clone(&startup.schema),
        vec![Arc::new(Int64Array::from(vec![1, 2]))],
    )
    .unwrap();
    let mut writer = datafusion::parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&parquet).unwrap(),
        Arc::clone(&startup.schema),
        None,
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    assert_eq!(
        rust_olap::file_load::load_file(
            &startup.catalog,
            startup.data.path(),
            &parquet,
            "events",
            &startup.sink,
            &startup.state.load_registries(),
        )
        .await
        .unwrap(),
        2
    );
    let table_dir = startup.data.path().join("tables").join("events");
    let segment = startup
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .segments()[0]
        .clone();
    let record = rust_olap::index_state::IndexRecord::read(&table_dir.join(&segment.id))
        .unwrap()
        .expect("the inverted index wrote a record");
    let current_uuid = startup
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .table_uuid()
        .to_owned();
    assert_eq!(
        record.table_uuid.as_deref(),
        Some(current_uuid.as_str()),
        "the index record names the generation that wrote it"
    );

    // The table is dropped in Iceberg and the name is created again with a
    // different UUID while the old generation's local directory is still there.
    startup
        .backend
        .drop_table(&TableIdent::new(
            NamespaceIdent::new("recovery".to_owned()),
            "events".to_owned(),
        ))
        .await
        .unwrap();
    let created = startup
        .sink
        .create_iceberg_table(
            "events",
            &startup.schema,
            &rust_olap::table_settings::TableSettings::default(),
            "replacement-native-uuid",
        )
        .await
        .unwrap();
    let created_uuid = created.metadata().uuid().to_string();
    assert_ne!(created_uuid, current_uuid);

    // The restart.
    *startup.catalog.write().unwrap() = Catalog::new(startup.data.path());
    startup.recover_committed().await;

    assert_eq!(
        startup
            .catalog
            .read()
            .unwrap()
            .get_table("events")
            .unwrap()
            .table_uuid(),
        created_uuid,
        "startup holds the replacement table"
    );
    assert!(
        !table_dir.exists(),
        "index records naming the dropped generation are deleted, not reused"
    );
}

/// FLA-240: a table that is in the catalog but whose committed state cannot be
/// rebuilt is `Unavailable`; its local directory is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_that_fails_committed_recovery_keeps_its_local_directory() {
    let startup = Startup::new("127.0.0.1:1", &["events"]).await;
    startup.commit("events", 0, 20, vec![20]).await;
    startup.recover_committed().await;
    let table_dir = startup.data.path().join("tables").join("events");
    assert!(table_dir.exists());
    startup.delete_committed_file("events").await;
    std::fs::write(table_dir.join("kept-by-failed-recovery"), b"keep").unwrap();

    startup.recover_committed().await;

    assert_eq!(
        rust_olap::health::status_nonblocking(&startup.recovery, "events"),
        Some(RecoveryStatus::Unavailable)
    );
    assert!(
        table_dir.join("kept-by-failed-recovery").exists(),
        "an Unavailable table's local directory is not swept"
    );
}

/// FLA-240: the crash window between the Iceberg drop (the durable step) and the
/// local delete. Startup finishes the DROP by deleting the directory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_deletes_local_state_left_by_a_drop_that_crashed_before_the_local_delete() {
    let startup = Startup::new("127.0.0.1:1", &["events"]).await;
    startup.commit("events", 0, 20, vec![20]).await;
    startup.recover_committed().await;
    let table_dir = startup.data.path().join("tables").join("events");
    assert!(table_dir.exists());

    // Step 2 of a DROP completed; step 3 did not.
    startup
        .backend
        .drop_table(&TableIdent::new(
            NamespaceIdent::new("recovery".to_owned()),
            "events".to_owned(),
        ))
        .await
        .unwrap();
    assert!(
        table_dir.exists(),
        "the crash left the local directory behind"
    );

    // The restart.
    *startup.catalog.write().unwrap() = Catalog::new(startup.data.path());
    startup.recover_committed().await;

    assert!(
        !table_dir.exists(),
        "startup finishes a DROP that crashed before deleting the local directory"
    );
}

/// FLA-240: a failed or partial Iceberg listing must never authorize a sweep.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_does_not_sweep_when_the_iceberg_listing_fails() {
    let mut startup = Startup::new("127.0.0.1:1", &["events"]).await;
    *startup.catalog.write().unwrap() = Catalog::new(startup.data.path());
    let file_sink = Arc::new(
        IcebergSink::open_writer_warehouse(startup.data.path(), None, "flaredb", None)
            .await
            .unwrap(),
    );
    file_sink
        .create_table(
            &startup.catalog,
            "events",
            &startup.schema,
            rust_olap::table_settings::TableSettings::default(),
        )
        .await
        .unwrap();
    startup.sink = Arc::clone(&file_sink);
    startup.state.iceberg_sink = file_sink;
    let table_dir = startup.data.path().join("tables").join("events");
    std::fs::create_dir_all(table_dir.join("keep")).unwrap();
    std::fs::write(table_dir.join("keep/indexes.json"), b"{}").unwrap();

    // Corrupt every table pointer so the Iceberg listing fails.
    let pointers = startup.data.path().join("iceberg_catalog").join("tables");
    let mut corrupted = 0;
    for pointer in std::fs::read_dir(&pointers).unwrap() {
        std::fs::write(pointer.unwrap().path(), b"not a catalog pointer").unwrap();
        corrupted += 1;
    }
    assert!(corrupted > 0, "the fixture wrote a table pointer");

    let error = crate::recovery::prepare_committed_state(
        None,
        None,
        startup.data.path(),
        &startup.catalog,
        &startup.state,
    )
    .await;
    assert!(error.is_err(), "a failed listing fails startup");
    assert!(
        table_dir.join("keep/indexes.json").exists(),
        "a failed listing must not delete local state"
    );
}

/// FLA-240: a table that exists in Iceberg (the listing sees it) but whose
/// definition cannot be loaded keeps its local directory. The sweep is based on
/// the catalog's table listing, not on the set of successfully loaded tables.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_keeps_local_state_of_a_table_whose_definition_fails() {
    let mut startup = Startup::new("127.0.0.1:1", &["events"]).await;
    *startup.catalog.write().unwrap() = Catalog::new(startup.data.path());
    let file_sink = Arc::new(
        IcebergSink::open_writer_warehouse(startup.data.path(), None, "flaredb", None)
            .await
            .unwrap(),
    );
    file_sink
        .create_table(
            &startup.catalog,
            "events",
            &startup.schema,
            rust_olap::table_settings::TableSettings::default(),
        )
        .await
        .unwrap();
    startup.sink = Arc::clone(&file_sink);
    startup.state.iceberg_sink = file_sink;
    let table_dir = startup.data.path().join("tables").join("events");
    std::fs::create_dir_all(&table_dir).unwrap();
    std::fs::write(table_dir.join("keep.txt"), b"keep").unwrap();

    // Corrupt the metadata JSON the table pointer names. The pointer listing
    // still succeeds; only loading this table's definition fails.
    let pointers = startup.data.path().join("iceberg_catalog").join("tables");
    let pointer = std::fs::read_dir(&pointers)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let record: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&pointer).unwrap()).unwrap();
    let metadata_location = record["metadata_location"].as_str().unwrap();
    std::fs::write(metadata_location, b"not table metadata").unwrap();

    crate::recovery::prepare_committed_state(
        None,
        None,
        startup.data.path(),
        &startup.catalog,
        &startup.state,
    )
    .await
    .unwrap();

    assert!(
        startup
            .catalog
            .read()
            .unwrap()
            .get_table("events")
            .is_none(),
        "a table whose definition fails is not installed"
    );
    assert_eq!(
        rust_olap::health::status_nonblocking(&startup.recovery, "events"),
        Some(RecoveryStatus::Unavailable)
    );
    assert!(
        table_dir.join("keep.txt").exists(),
        "a table Iceberg lists keeps its local state even when its definition fails"
    );
}

/// FLA-240: DROP stops and joins the table's active ingestion before dropping
/// the Iceberg table, and releases the table's registrations.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drop_stops_active_ingestion_and_releases_its_registrations() {
    let mut startup = Startup::new("127.0.0.1:1", &["events"]).await;
    let mut config = IngestionConfig::new(
        "127.0.0.1:1".to_owned(),
        TOPIC.to_owned(),
        "events".to_owned(),
        "drop".to_owned(),
    );
    config.max_segment_bytes = 4 * 1024 * 1024;
    start_ingestion_pipeline(
        &startup.context,
        startup.data.path(),
        &startup.catalog,
        &mut startup.state,
        "events",
        &config,
    )
    .unwrap();
    assert!(startup.state.active_ingestions.contains_key("events"));
    let source = Arc::clone(&startup.state.active_ingestions["events"].source);
    assert!(
        startup
            .state
            .table_provider_registry
            .read()
            .unwrap()
            .contains_key("events")
    );
    assert!(
        startup
            .state
            .mutable_segments_registry
            .read()
            .unwrap()
            .contains_key("events")
    );
    assert!(
        startup
            .state
            .pk_index_registry
            .read()
            .unwrap()
            .contains_key("events")
    );
    std::fs::create_dir_all(startup.data.path().join("tables/events/segment")).unwrap();

    crate::repl::drop_table_command(
        &startup.context,
        &startup.catalog,
        startup.data.path(),
        "events",
        &mut startup.state,
    )
    .await
    .unwrap();

    assert!(
        startup.state.active_ingestions.get("events").is_none(),
        "DROP joins the table's ingestion"
    );
    assert!(
        startup
            .state
            .table_provider_registry
            .read()
            .unwrap()
            .get("events")
            .is_none(),
        "the published provider is released"
    );
    assert!(
        startup
            .state
            .mutable_segments_registry
            .read()
            .unwrap()
            .get("events")
            .is_none(),
        "the mutable segment lists are released"
    );
    assert!(
        startup
            .state
            .pk_index_registry
            .read()
            .unwrap()
            .get("events")
            .is_none(),
        "the upsert manager is released"
    );
    assert!(
        !startup.context.table_exist("public.events").unwrap(),
        "no stale provider stays registered in the session"
    );
    assert!(
        startup
            .catalog
            .read()
            .unwrap()
            .get_table("events")
            .is_none(),
        "the table leaves the in-memory catalog"
    );
    assert!(
        !startup
            .sink
            .catalog()
            .table_exists(&TableIdent::new(
                NamespaceIdent::new("recovery".to_owned()),
                "events".to_owned()
            ))
            .await
            .unwrap(),
        "the Iceberg table is dropped"
    );
    assert!(
        !startup.data.path().join("tables/events").exists(),
        "the local table directory is deleted"
    );
    assert!(
        source.has_stopped_watching(),
        "DROP joined the table's ingestion watcher"
    );
    assert!(
        !startup
            .state
            .health_registry
            .read()
            .unwrap()
            .contains_key("events"),
        "the dropped table's ingestion health entry is removed"
    );
}

/// FLA-240 default-run coverage: ingestion is active, an in-process writer
/// seals through the production seal path, then DROP runs. DROP joins the
/// ingestion source and fences the generation, so no later seal commits into
/// the dropped Iceberg table and no task is left running.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drop_stops_active_ingestion_and_fences_later_seals() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let mut startup = Startup::new("127.0.0.1:1", &["events"]).await;
    let mut config = IngestionConfig::new(
        "127.0.0.1:1".to_owned(),
        TOPIC.to_owned(),
        "events".to_owned(),
        "drop-race".to_owned(),
    );
    config.max_segment_bytes = 4 * 1024 * 1024;
    start_ingestion_pipeline(
        &startup.context,
        startup.data.path(),
        &startup.catalog,
        &mut startup.state,
        "events",
        &config,
    )
    .unwrap();
    let native_uuid = startup
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .table_uuid()
        .to_owned();

    let stop = Arc::new(AtomicBool::new(false));
    let writer = tokio::spawn({
        let sink = Arc::clone(&startup.sink);
        let catalog = Arc::clone(&startup.catalog);
        let schema = Arc::clone(&startup.schema);
        let data_dir = startup.data.path().to_path_buf();
        let stop = Arc::clone(&stop);
        async move {
            let mut seals = 0_i64;
            while !stop.load(Ordering::SeqCst) {
                let Some(uuid) = catalog
                    .read()
                    .unwrap()
                    .get_table("events")
                    .map(|table| table.table_uuid().to_owned())
                else {
                    break;
                };
                let batch = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(vec![seals]))],
                )
                .unwrap();
                let watermark =
                    rust_olap::iceberg_sink::OffsetWatermark::new(TOPIC, vec![(0, seals)]);
                let sealed = rust_olap::ingestion::flush::seal_segment(
                    &sink,
                    rust_olap::ingestion::flush::SealInput {
                        batches: vec![batch],
                        table_name: "events",
                        data_dir: &data_dir,
                        schema: Arc::clone(&schema),
                        indexes: rust_olap::ingestion::flush::SealIndexConfig::default(),
                        segment_id: rust_olap::ingestion::flush::streaming_segment_id(
                            "events", 0, seals,
                        ),
                        watermark: &watermark,
                        native_uuid: Some(&uuid),
                        write_config: SegmentWriteConfig::default(),
                    },
                )
                .await;
                if let Ok(Some(segment)) = sealed {
                    let _ = catalog.write().unwrap().add_segment("events", segment);
                }
                seals += 1;
                tokio::task::yield_now().await;
            }
            seals
        }
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let count = startup
                .catalog
                .read()
                .unwrap()
                .get_table("events")
                .map_or(0, |table| table.segments().len());
            if count > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the in-process writer seals at least one segment");

    // Stop the in-process writer first, as `stop_ingestion_for_drop` joins a
    // real partition task before the local directory is removed.
    stop.store(true, Ordering::SeqCst);
    let seals = writer.await.unwrap();
    assert!(seals > 0, "the writer sealed into the live table");

    crate::repl::drop_table_command(
        &startup.context,
        &startup.catalog,
        startup.data.path(),
        "events",
        &mut startup.state,
    )
    .await
    .unwrap();

    assert!(
        startup.state.active_ingestions.get("events").is_none(),
        "DROP joined the ingestion source"
    );
    assert!(
        startup.state.ingestion_runtime.is_none(),
        "DROP shut down the ingestion runtime"
    );
    assert!(
        startup
            .state
            .table_provider_registry
            .read()
            .unwrap()
            .get("events")
            .is_none()
    );
    assert!(!startup.data.path().join("tables/events").exists());
    assert!(
        !startup
            .sink
            .catalog()
            .table_exists(&TableIdent::new(
                NamespaceIdent::new("recovery".to_owned()),
                "events".to_owned()
            ))
            .await
            .unwrap()
    );

    // A seal of the dropped generation cannot recreate the table.
    let watermark = rust_olap::iceberg_sink::OffsetWatermark::new(TOPIC, vec![(0, 99)]);
    let error = rust_olap::ingestion::flush::seal_segment(
        &startup.sink,
        rust_olap::ingestion::flush::SealInput {
            batches: vec![startup.batch(vec![9])],
            table_name: "events",
            data_dir: startup.data.path(),
            schema: Arc::clone(&startup.schema),
            indexes: rust_olap::ingestion::flush::SealIndexConfig::default(),
            segment_id: "events__p0__o99".to_owned(),
            watermark: &watermark,
            native_uuid: Some(&native_uuid),
            write_config: SegmentWriteConfig::default(),
        },
    )
    .await
    .expect_err("the dropped generation cannot seal");
    assert!(
        format!("{error:#}").contains("generation has been dropped"),
        "no seal recreated the dropped table: {error:#}"
    );
    assert!(!startup.data.path().join("tables/events").exists());
}

/// Replace the fixture's sink with one whose Iceberg catalog can refuse or pause
/// a `drop_table`, and return the fault handle.
fn fault_sink(startup: &mut Startup) -> Arc<crate::test_support::FaultCatalog> {
    let fault = crate::test_support::FaultCatalog::new(Arc::clone(&startup.backend));
    let sink = Arc::new(IcebergSink::with_catalog(fault.clone(), "recovery"));
    startup.state.iceberg_sink = Arc::clone(&sink);
    startup.sink = sink;
    fault
}

async fn event_count(context: &SessionContext) -> i64 {
    let batches = context
        .sql("SELECT COUNT(*) FROM public.events")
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

/// FLA-240 round 7: a panicked watcher counts as ended. The DROP logs the
/// panic and continues; it does not fail before the Iceberg drop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drop_completes_after_a_panicked_watcher() {
    let mut startup = Startup::new("127.0.0.1:1", &["events"]).await;
    let config = startup
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .ingestion_config()
        .unwrap()
        .clone();
    start_ingestion_pipeline(
        &startup.context,
        startup.data.path(),
        &startup.catalog,
        &mut startup.state,
        "events",
        &config,
    )
    .unwrap();
    let panicking = tokio::spawn(async { panic!("deliberate watcher panic") });
    startup
        .state
        .active_ingestions
        .get_mut("events")
        .unwrap()
        .watcher = Some(panicking);

    crate::repl::drop_table_command(
        &startup.context,
        &startup.catalog,
        startup.data.path(),
        "events",
        &mut startup.state,
    )
    .await
    .expect("a panicked watcher is logged and does not block the DROP");

    assert!(startup.state.active_ingestions.get("events").is_none());
    assert!(
        startup
            .catalog
            .read()
            .unwrap()
            .get_table("events")
            .is_none()
    );
    assert!(!startup.data.path().join("tables/events").exists());
    assert!(
        !startup
            .sink
            .catalog()
            .table_exists(&TableIdent::new(
                NamespaceIdent::new("recovery".to_owned()),
                "events".to_owned()
            ))
            .await
            .unwrap()
    );
}

/// FLA-240 round 5: a task with unsaved input at shutdown must not seal it.
/// Three guards exclude the aborted table: the dispatcher marks an aborted
/// context stopped before release/retire, service_partition skips its final
/// drain, and drain_all skips it. The negative control removed all three (plus
/// seal_with_retry's abort check, which otherwise refuses the seal before it
/// reaches the paused commit); only then does the drain block and the DROP time
/// out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drop_skips_an_aborted_tasks_final_drain() {
    use std::sync::atomic::Ordering;

    let mock = rdkafka::mocking::MockCluster::new(1).unwrap();
    mock.create_topic(TOPIC, 1, 1).unwrap();
    let brokers = mock.bootstrap_servers();
    let mut startup = Startup::new_append_only(&brokers, &["events"]).await;
    let fault = fault_sink(&mut startup);
    startup.recover().await;
    produce(&brokers, TOPIC, 0, 7).await;
    wait_for_keys(&startup, "events", &[7]).await;
    // The row is still in the mutable segment: a shutdown drain would seal it.
    fault.pause_update.store(true, Ordering::SeqCst);

    tokio::time::timeout(
        Duration::from_secs(5),
        crate::repl::drop_table_command(
            &startup.context,
            &startup.catalog,
            startup.data.path(),
            "events",
            &mut startup.state,
        ),
    )
    .await
    .expect("DROP must not wait for the aborted task's final drain")
    .expect("DROP completes");

    assert!(startup.state.active_ingestions.get("events").is_none());
    assert!(
        startup
            .catalog
            .read()
            .unwrap()
            .get_table("events")
            .is_none()
    );
    assert!(!startup.data.path().join("tables/events").exists());
}

/// FLA-240 round 5: a refused Iceberg drop rebuilds from Iceberg and restarts
/// append-only ingestion at the committed watermark + 1; a replay would show a
/// duplicate row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_drop_restarts_append_only_ingestion_at_the_committed_offset() {
    use std::sync::atomic::Ordering;

    let mock = rdkafka::mocking::MockCluster::new(1).unwrap();
    mock.create_topic(TOPIC, 1, 1).unwrap();
    let brokers = mock.bootstrap_servers();
    let mut startup = Startup::new_append_only(&brokers, &["events"]).await;
    let fault = fault_sink(&mut startup);
    startup.recover().await;
    let old_source = Arc::clone(&startup.state.active_ingestions["events"].source);
    produce(&brokers, TOPIC, 0, 7).await;
    wait_for_keys(&startup, "events", &[7]).await;

    // Commit the row so the restart's committed watermark is 0.
    let task = Arc::clone(&old_source.tasks()[0]);
    task.flush().await.expect("the row seals");
    assert_eq!(
        startup
            .sink
            .committed_watermark("events")
            .await
            .unwrap()
            .and_then(|watermark| watermark.offset(0)),
        Some(0)
    );

    fault.fail_drop.store(true, Ordering::SeqCst);
    let error = crate::repl::drop_table_command(
        &startup.context,
        &startup.catalog,
        startup.data.path(),
        "events",
        &mut startup.state,
    )
    .await
    .expect_err("the Iceberg drop is refused");
    assert!(
        format!("{error:#}").contains("still in Iceberg"),
        "the error names the refusal: {error:#}"
    );

    assert!(
        old_source.has_stopped_watching(),
        "the refused drop stopped the old ingestion"
    );
    assert!(
        startup.state.active_ingestions.contains_key("events"),
        "the refused drop restarted the table's ingestion"
    );
    let restarted = &startup.state.active_ingestions["events"];
    assert_eq!(
        restarted.source.partition_count(),
        1,
        "the restarted ingestion registers its partition"
    );
    assert_eq!(
        restarted.mutable_segments.read().unwrap()[0].start_offset(),
        1,
        "the restarted partition resumes at the committed watermark + 1"
    );
    assert!(
        startup
            .state
            .table_provider_registry
            .read()
            .unwrap()
            .contains_key("events"),
        "the restarted provider is registered"
    );
    assert!(startup.context.table_exist("public.events").unwrap());
    assert!(
        startup
            .sink
            .catalog()
            .table_exists(&TableIdent::new(
                NamespaceIdent::new("recovery".to_owned()),
                "events".to_owned()
            ))
            .await
            .unwrap(),
        "the refused DROP left the Iceberg table"
    );

    // One more record at offset 1; a replay of offset 0 would duplicate row 7.
    produce(&brokers, TOPIC, 0, 8).await;
    wait_for_keys(&startup, "events", &[7, 8]).await;
    let batches = startup
        .context
        .sql("SELECT COUNT(*) FROM public.events")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2,
        "no row is replayed after the refused drop"
    );
}

/// A local Kafka bootstrap proxy for a restart whose verification must see a
/// different cluster than its own probe. The first connection goes to `single`
/// (one-partition topic); later connections go to `many` (two-partition topic),
/// each with a growing delay so the restarted consumer can ingest a produced
/// record before the DROP's verification probe asks `many` how many partitions
/// the topic has.
async fn split_metadata_proxy(
    single: String,
    many: String,
    first_fanout_delay: Duration,
) -> (String, Arc<std::sync::atomic::AtomicBool>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("127.0.0.1:{}", listener.local_addr().unwrap().port());
    let first_response = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let signal = Arc::clone(&first_response);
    tokio::spawn(async move {
        let mut accepted = 0_u32;
        loop {
            let Ok((mut inbound, _)) = listener.accept().await else {
                return;
            };
            accepted += 1;
            let first = accepted == 1;
            let target = if first { single.clone() } else { many.clone() };
            let delay = if first {
                Duration::ZERO
            } else {
                first_fanout_delay + Duration::from_millis(500) * (accepted.saturating_sub(2))
            };
            let signal = Arc::clone(&signal);
            tokio::spawn(async move {
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                let Ok(mut outbound) = tokio::net::TcpStream::connect(&target).await else {
                    return;
                };
                if first {
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        signal.store(true, std::sync::atomic::Ordering::Release);
                    });
                }
                let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
            });
        }
    });
    (address, first_response)
}

/// FLA-240 round 7: a refused drop whose restart can register only some of the
/// topic's partitions leaves no task running, restores the captured provider and
/// records the failure. Unlike an unreachable broker, the restart here really
/// registers and activates partition 0 against the one-partition probe cluster;
/// its consumer and the DROP's verification probe use a two-partition cluster,
/// so the check fails with `1 of 2` after that task has started and consumed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_drop_whose_restart_cannot_register_records_the_failure() {
    use std::sync::atomic::Ordering;

    // The restart probes `single` and therefore registers exactly partition 0.
    // Its consumer and the DROP's verification probe connect to `many`, which
    // has two partitions, so the check fails with `1 of 2` after that task has
    // started and consumed a record.
    let single = rdkafka::mocking::MockCluster::new(1).unwrap();
    single.create_topic(TOPIC, 1, 1).unwrap();
    let many = rdkafka::mocking::MockCluster::new(1).unwrap();
    many.create_topic(TOPIC, 2, 1).unwrap();
    let many_brokers = many.bootstrap_servers();
    let mut startup = Startup::new(&many_brokers, &["events"]).await;
    startup.state.source_refresh_interval = Duration::from_secs(3600);
    startup.state.source_metadata_timeout = Duration::from_secs(5);
    let fault = fault_sink(&mut startup);
    startup.recover().await;
    let source = Arc::clone(&startup.state.active_ingestions["events"].source);
    assert_eq!(
        source.partition_count(),
        2,
        "the initial source consumes the two-partition topic"
    );

    // The captured provider must keep its upsert validity across the refused
    // DROP: three loaded rows with two distinct keys.
    let parquet = startup.data.path().join("rows.parquet");
    let batch = RecordBatch::try_new(
        Arc::clone(&startup.schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 1]))],
    )
    .unwrap();
    let mut writer = datafusion::parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&parquet).unwrap(),
        Arc::clone(&startup.schema),
        None,
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    assert_eq!(
        rust_olap::file_load::load_file(
            &startup.catalog,
            startup.data.path(),
            &parquet,
            "events",
            &startup.sink,
            &startup.state.load_registries(),
        )
        .await
        .unwrap(),
        3
    );
    assert_eq!(event_count(&startup.context).await, 2);

    let (proxy, first_response) = split_metadata_proxy(
        single.bootstrap_servers(),
        many_brokers.clone(),
        Duration::from_secs(1),
    )
    .await;
    startup
        .sink
        .update_table_config(&startup.catalog, "events", |settings| {
            settings
                .ingestion
                .as_mut()
                .expect("events ingests")
                .kafka_brokers = proxy.clone();
        })
        .await
        .unwrap();

    // Prove the restarted task is actually consuming, not merely registered:
    // one record arrives while the DROP's verification probe is delayed.
    let produced = {
        let brokers = many_brokers.clone();
        let first_response = Arc::clone(&first_response);
        tokio::spawn(async move {
            while !first_response.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            let producer: FutureProducer = ClientConfig::new()
                .set("bootstrap.servers", &brokers)
                .set("message.timeout.ms", "30000")
                .create()
                .unwrap();
            producer
                .send(
                    FutureRecord::to(TOPIC)
                        .partition(0)
                        .key("live")
                        .payload(r#"{"id":42}"#),
                    Duration::from_secs(30),
                )
                .await
                .unwrap();
        })
    };

    fault.fail_drop.store(true, Ordering::SeqCst);
    let error = tokio::time::timeout(
        Duration::from_secs(10),
        crate::repl::drop_table_command(
            &startup.context,
            &startup.catalog,
            startup.data.path(),
            "events",
            &mut startup.state,
        ),
    )
    .await
    .expect("the DROP finishes after stopping the activated restart task")
    .expect_err("the Iceberg drop is refused and the restart cannot register every partition");
    produced.await.unwrap();

    let message = format!("{error:#}");
    assert!(
        message.contains("still in Iceberg"),
        "the refusal is part of the error: {message}"
    );
    assert!(
        message.contains("registered 1 of 2 partitions"),
        "one partition registered and activated before the check failed: {message}"
    );
    assert!(
        message.contains("restarting its ingestion failed"),
        "the registration failure is part of the error: {message}"
    );
    assert_eq!(
        message.matches("restarting its ingestion failed").count(),
        1,
        "the restart cause appears once: {message}"
    );

    assert!(source.has_stopped_watching());
    assert!(
        source.tasks().iter().all(|task| task.is_completed()),
        "the initial source's tasks completed"
    );
    assert!(
        startup.state.active_ingestions.get("events").is_none(),
        "no unowned source is left running"
    );
    {
        let health = startup.state.health_registry.read().unwrap();
        let partition = health
            .get("events:p0")
            .expect("the restarted partition consumed the produced record");
        assert_eq!(partition.status, "consuming");
        assert_eq!(partition.latest_offset, Some(0));
    }
    assert!(
        rust_olap::ingestion::mutable_table_provider::get_table_provider(
            &startup.state.table_provider_registry,
            "events"
        )
        .is_some(),
        "the captured provider is restored in the registry"
    );
    assert!(
        startup.context.table_exist("public.events").unwrap(),
        "the captured provider is restored in the session"
    );
    assert_eq!(
        rust_olap::health::status_nonblocking(&startup.recovery, "events"),
        Some(RecoveryStatus::Failed),
        "the failed restart marks the table Failed"
    );
    {
        let health = startup.state.health_registry.read().unwrap();
        let entry = health
            .get("events")
            .expect("the restart failure is recorded in ingestion health");
        assert_eq!(entry.status, "error");
    }
    assert!(
        startup
            .sink
            .catalog()
            .table_exists(&TableIdent::new(
                NamespaceIdent::new("recovery".to_owned()),
                "events".to_owned()
            ))
            .await
            .unwrap(),
        "the refused DROP left the Iceberg table in place"
    );
    assert_eq!(
        event_count(&startup.context).await,
        2,
        "the restored provider keeps upsert validity"
    );
}

/// FLA-240 review item 2: a seal queued while DROP holds the sink is fenced
/// after the Iceberg table is gone; the table's watcher has finished and DROP
/// does not hang.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drop_joins_the_watcher_and_fences_a_queued_seal() {
    use std::sync::atomic::Ordering;

    let mut startup = Startup::new("127.0.0.1:1", &["events"]).await;
    let fault = fault_sink(&mut startup);
    let config = startup
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .ingestion_config()
        .unwrap()
        .clone();
    start_ingestion_pipeline(
        &startup.context,
        startup.data.path(),
        &startup.catalog,
        &mut startup.state,
        "events",
        &config,
    )
    .unwrap();
    let old_source = Arc::clone(&startup.state.active_ingestions["events"].source);
    let native_uuid = startup
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .table_uuid()
        .to_owned();

    // Drive the ingestion task's write path in-process: admit rows into a
    // partition segment, seal them, and publish through SealedPublication.
    let provider = rust_olap::ingestion::mutable_table_provider::get_table_provider(
        &startup.state.table_provider_registry,
        "events",
    )
    .expect("live provider");
    let segment = Arc::new(
        rust_olap::ingestion::mutable_segment::MutableSegment::new_with_upsert(
            Arc::clone(&startup.schema),
            0,
            0,
        ),
    );
    provider.add_partition("events", &segment).unwrap();
    let manager = startup
        .state
        .pk_index_registry
        .read()
        .unwrap()
        .get("events")
        .cloned();
    let rows = RecordBatch::try_new(
        Arc::clone(&startup.schema),
        vec![Arc::new(Int64Array::from(vec![1, 2]))],
    )
    .unwrap();
    rust_olap::upsert::manager::Admission::new(
        &provider,
        &segment,
        manager.as_deref(),
        &startup.state.bitmap_registry,
        "events",
    )
    .append(&rows, 1)
    .unwrap();
    assert_eq!(event_count(&startup.context).await, 2);
    {
        let _seal = provider.seal_lock().lock_owned().await;
        let (frozen, latest_offset) = segment.freeze_capture().unwrap();
        let watermark =
            rust_olap::iceberg_sink::OffsetWatermark::new(TOPIC, vec![(0, latest_offset)]);
        let meta = rust_olap::ingestion::flush::seal_segment(
            &startup.sink,
            rust_olap::ingestion::flush::SealInput {
                batches: frozen.to_vec(),
                table_name: "events",
                data_dir: startup.data.path(),
                schema: Arc::clone(&startup.schema),
                indexes: rust_olap::ingestion::flush::SealIndexConfig::default(),
                segment_id: rust_olap::ingestion::flush::streaming_segment_id(
                    "events",
                    0,
                    latest_offset,
                ),
                watermark: &watermark,
                native_uuid: Some(&native_uuid),
                write_config: SegmentWriteConfig::default(),
            },
        )
        .await
        .unwrap()
        .expect("the admitted rows seal");
        let publication = rust_olap::ingestion::publish::SealedPublication {
            provider: &provider,
            catalog: &startup.catalog,
            bitmaps: &startup.state.bitmap_registry,
            manager: manager.as_deref(),
            segment: &segment,
            table_name: "events",
            table_uuid: &native_uuid,
        };
        let keys = publication
            .read_sealed_keys(&startup.sink, &meta)
            .await
            .unwrap();
        publication.publish(meta, keys.as_deref()).unwrap();
    }
    assert_eq!(event_count(&startup.context).await, 2);

    fault.pause_drop.store(true, Ordering::SeqCst);
    let (seal_tx, seal_rx) = tokio::sync::oneshot::channel();
    let queued = tokio::spawn({
        let fault = Arc::clone(&fault);
        let sink = Arc::clone(&startup.sink);
        let schema = Arc::clone(&startup.schema);
        let data_dir = startup.data.path().to_path_buf();
        let native_uuid = native_uuid.clone();
        async move {
            fault.entered.notified().await;
            let seal = tokio::spawn(async move {
                let batch = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(vec![9]))],
                )
                .unwrap();
                let watermark = rust_olap::iceberg_sink::OffsetWatermark::new(TOPIC, vec![(0, 9)]);
                rust_olap::ingestion::flush::seal_segment(
                    &sink,
                    rust_olap::ingestion::flush::SealInput {
                        batches: vec![batch],
                        table_name: "events",
                        data_dir: &data_dir,
                        schema: Arc::clone(&schema),
                        indexes: rust_olap::ingestion::flush::SealIndexConfig::default(),
                        segment_id: "events__p0__o9".to_owned(),
                        watermark: &watermark,
                        native_uuid: Some(&native_uuid),
                        write_config: SegmentWriteConfig::default(),
                    },
                )
                .await
            });
            // The seal waits on the sink maintenance the paused DROP holds.
            tokio::time::sleep(Duration::from_millis(50)).await;
            fault.resume.notify_one();
            let _ = seal_tx.send(seal.await.expect("queued seal task joins"));
        }
    });

    tokio::time::timeout(
        Duration::from_secs(10),
        crate::repl::drop_table_command(
            &startup.context,
            &startup.catalog,
            startup.data.path(),
            "events",
            &mut startup.state,
        ),
    )
    .await
    .expect("DROP must not hang")
    .unwrap();
    queued.await.unwrap();
    let seal = seal_rx.await.unwrap();
    let error = seal.expect_err("the queued seal is fenced");
    assert!(
        format!("{error:#}").contains("generation has been dropped"),
        "no seal recreated the dropped table: {error:#}"
    );

    assert!(
        old_source.has_stopped_watching(),
        "DROP joined the table's metadata watcher"
    );
    assert!(old_source.tasks().is_empty());
    assert!(startup.state.active_ingestions.get("events").is_none());
    assert!(startup.state.ingestion_runtime.is_none());
    assert!(!startup.data.path().join("tables/events").exists());
    assert!(
        !startup
            .sink
            .catalog()
            .table_exists(&TableIdent::new(
                NamespaceIdent::new("recovery".to_owned()),
                "events".to_owned()
            ))
            .await
            .unwrap()
    );
    assert!(
        startup
            .sink
            .capture_committed_snapshot("events")
            .await
            .unwrap()
            .is_none(),
        "nothing is committed to the dropped Iceberg table after DROP"
    );
}

/// A table that `--load-tables` registered on an earlier start and whose commits
/// Iceberg holds (the in-memory catalog never heard of it) is rebuilt from Iceberg
/// before anything is served, with the ingestion source its Iceberg table
/// declares, and its ingestion resumes one past the committed offset.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_registered_by_the_config_files_is_rebuilt_from_its_commits() {
    let startup = Startup::new("127.0.0.1:1", &[]).await;
    let configs = tempfile::tempdir().unwrap();
    std::fs::write(
        configs.path().join("events.json"),
        serde_json::to_vec(&serde_json::json!({
            "tableName": "events",
            "schema": [{"name": "id", "type": "Int64", "nullable": false}],
            "ingestionConfig": {"topic": TOPIC, "brokers": "127.0.0.1:1", "groupId": "g"}
        }))
        .unwrap(),
    )
    .unwrap();
    // The earlier start registered the table; its seal committed rows.
    crate::recovery::prepare_committed_state(
        Some(configs.path()),
        None,
        startup.data.path(),
        &startup.catalog,
        &startup.state,
    )
    .await
    .unwrap();
    startup.commit("events", 0, 20, vec![20, 10]).await;

    // The restart: nothing in memory.
    *startup.catalog.write().unwrap() = Catalog::new(startup.data.path());
    assert!(
        startup
            .catalog
            .read()
            .unwrap()
            .get_table("events")
            .is_none()
    );

    crate::recovery::prepare_committed_state(
        Some(configs.path()),
        None,
        startup.data.path(),
        &startup.catalog,
        &startup.state,
    )
    .await
    .unwrap();

    let (segments, config) = {
        let catalog = startup.catalog.read().unwrap();
        let table = catalog.get_table("events").unwrap();
        (
            table.segments().to_vec(),
            table.ingestion_config().unwrap().clone(),
        )
    };
    assert_eq!(segments.len(), 1, "the committed segment is there");
    assert_eq!(segments[0].row_count, 2);
    assert!(!segments[0].parquet_location.is_empty());
    let watermark = committed_watermark(&startup.state, "events", &config).unwrap();
    assert_eq!(watermark.as_ref().and_then(|mark| mark.offset(0)), Some(20));
}

/// A segment whose range index hash was cleared (a crash window, or a segment
/// list rebuilt from Iceberg) gets its range index back, like the other indexes;
/// one that still carries the configured hash and its files does not.
#[test]
fn startup_index_recovery_queues_range_index_rebuilds() {
    let dir = tempfile::tempdir().unwrap();
    let segment = |id: &str, hash: Option<String>| rust_olap::catalog::SegmentMetadata {
        id: id.to_owned(),
        row_count: 1,
        size_bytes: 1,
        parquet_location: format!("/data/events/{id}/data.parquet"),
        indexes: rust_olap::index_state::SegmentIndexes {
            range: hash.map(|hash| {
                let generation = 1;
                rust_olap::index_state::IndexState::built_now(
                    hash,
                    None,
                    generation,
                    vec![
                        rust_olap::index_state::SidecarKind::Range
                            .file_name(Some("id"), generation),
                    ],
                )
            }),
            ..Default::default()
        },
    };
    let columns = vec!["id".to_owned()];
    let hash = rust_olap::catalog::compute_range_index_hash(&columns);
    std::fs::create_dir_all(dir.path().join("current")).unwrap();
    std::fs::write(dir.path().join("current/range_id.1.idx"), b"index").unwrap();
    std::fs::create_dir_all(dir.path().join("lost")).unwrap();
    let info = TableIndexInfo {
        name: "events".to_owned(),
        star_tree_config: None,
        inverted_columns: None,
        range_columns: Some(columns.clone()),
        segments: vec![
            segment("cleared", None),
            segment("current", Some(hash.clone())),
            segment("lost", Some(hash.clone())),
            segment("other", Some("another-config".to_owned())),
        ],
    };
    let jobs = collect_range_index_jobs(&info, dir.path());
    let queued: Vec<_> = jobs.iter().map(|job| job.segment_id.as_str()).collect();
    assert_eq!(queued, ["cleared", "lost", "other"]);
    assert!(jobs.iter().all(|job| matches!(
        &job.action,
        rust_olap::indexer::IndexAction::RangeIndex { columns: c, config_hash }
            if *c == columns && *config_hash == hash
    )));
}

/// Exercise the command, not only its preflight helper. Each refusal compares
/// persisted and in-memory catalog state, provider identity, runtime identity,
/// native queue counts, registries and retained admission credit.
async fn refusal_provider(
    startup: &Startup,
    table: &str,
) -> Arc<dyn datafusion::datasource::TableProvider> {
    use datafusion::catalog::TableProvider;
    use datafusion::catalog::empty::EmptyTable;

    let table_ref = format!("public.{table}");
    match startup.context.table_provider(table_ref.clone()).await {
        Ok(provider) => provider,
        Err(_) => {
            let schema = Arc::clone(
                startup
                    .catalog
                    .read()
                    .unwrap()
                    .get_table(table)
                    .unwrap()
                    .schema(),
            );
            let provider: Arc<dyn TableProvider> = Arc::new(EmptyTable::new(schema));
            startup
                .context
                .register_table(table_ref.clone(), Arc::clone(&provider))
                .unwrap();
            provider
        }
    }
}

/// The configuration properties Iceberg holds for `table`.
async fn published_settings(
    startup: &Startup,
    table: &str,
) -> std::collections::HashMap<String, String> {
    startup
        .sink
        .table_definition(table)
        .await
        .unwrap()
        .1
        .to_properties()
        .unwrap()
}

async fn assert_ingest_refused(startup: &mut Startup, table: &str, brokers: &str) -> String {
    let provider = refusal_provider(startup, table).await;
    let table_ref = format!("public.{table}");
    let before = published_settings(startup, table).await;
    let runtime = startup.state.ingestion_runtime.clone();
    let queues = runtime
        .as_ref()
        .map(|runtime| runtime.native_queue_counts());
    let providers = startup
        .state
        .table_provider_registry
        .read()
        .unwrap()
        .clone();
    let active_count = startup.state.active_ingestions.len();
    let manager_count = startup.state.pk_index_registry.read().unwrap().len();
    let mutable_count = startup
        .state
        .mutable_segments_registry
        .read()
        .unwrap()
        .len();
    let error = crate::repl::commands::ingestion::handle_ingest(
        &startup.context,
        &format!("{TOPIC} {table} --brokers {brokers}"),
        startup.data.path(),
        &startup.catalog,
        &mut startup.state,
    )
    .await
    .expect_err("command must refuse admission");
    assert_eq!(
        published_settings(startup, table).await,
        before,
        "refusal must not change the ingestion config Iceberg holds"
    );
    assert_eq!(
        startup
            .catalog
            .read()
            .unwrap()
            .get_table(table)
            .unwrap()
            .settings()
            .to_properties()
            .unwrap(),
        before,
        "in-memory config must also remain unchanged"
    );
    assert!(Arc::ptr_eq(
        &provider,
        &startup.context.table_provider(table_ref).await.unwrap()
    ));
    match (&runtime, &startup.state.ingestion_runtime) {
        (None, None) => {}
        (Some(before), Some(after)) => assert!(Arc::ptr_eq(before, after)),
        _ => panic!("refused command changed the runtime identity"),
    }
    assert_eq!(
        startup
            .state
            .ingestion_runtime
            .as_ref()
            .map(|runtime| runtime.native_queue_counts()),
        queues
    );
    assert_eq!(startup.state.active_ingestions.len(), active_count);
    assert_eq!(
        startup.state.pk_index_registry.read().unwrap().len(),
        manager_count
    );
    assert_eq!(
        startup
            .state
            .mutable_segments_registry
            .read()
            .unwrap()
            .len(),
        mutable_count
    );
    let after = startup.state.table_provider_registry.read().unwrap();
    assert_eq!(after.len(), providers.len());
    for (name, provider) in providers {
        assert!(Arc::ptr_eq(&provider, &after[&name]));
    }
    format!("{error:#}")
}

async fn command_admission_refusals_preserve_state(brokers: &str) {
    let mut insufficient = Startup::new(brokers, &["events"]).await;
    // A pool smaller than one partition's worst case refuses the table: it does
    // not start, and the command rolls back the config it wrote.
    insufficient.state.ingestion_memory_pool = Some(ingestion_pool_at(256 * 1024));
    let before = published_ingestion(&insufficient, "events")
        .await
        .expect("the fixture table carries an ingestion config");
    let error = assert_ingest_refused(&mut insufficient, "events", brokers).await;
    assert!(error.contains("cannot reserve"), "{error}");
    assert!(error.contains("table 'events'"), "{error}");
    assert!(error.contains("pool limit 262144 bytes"), "{error}");
    assert!(!insufficient.state.active_ingestions.contains_key("events"));
    let after = published_ingestion(&insufficient, "events")
        .await
        .expect("a refused start keeps the fixture ingestion config");
    assert_eq!(after.topic, before.topic);
    assert_eq!(after.max_segment_bytes, before.max_segment_bytes);
    insufficient.shutdown().await;

    let mut unsupported = Startup::new(brokers, &[]).await;
    unsupported
        .sink
        .create_table(
            &unsupported.catalog,
            "unsupported",
            &Schema::new(vec![Field::new("id", DataType::Binary, false)]),
            rust_olap::table_settings::TableSettings::default(),
        )
        .await
        .unwrap();
    assert!(
        assert_ingest_refused(&mut unsupported, "unsupported", brokers)
            .await
            .contains("unsupported")
    );
    assert!(unsupported.state.ingestion_runtime.is_none());
}

/// The dispatcher owns the native consumers and queues and reports them from
/// its own sweep, so a count is awaited rather than read at once.
async fn wait_native_counts(startup: &Startup, expected: (usize, usize)) {
    let runtime = startup.state.ingestion_runtime.as_ref().unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while runtime.native_queue_counts() != expected {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "native consumers/queues never reached {expected:?}, now {:?}",
            runtime.native_queue_counts()
        )
    });
}

async fn stop_command(startup: &mut Startup, table: &str) {
    crate::repl::commands::ingestion::handle_stop(
        &startup.context,
        table,
        &startup.catalog,
        &mut startup.state,
    )
    .await
    .unwrap();
    assert!(
        published_ingestion(startup, table).await.is_none(),
        "`.stop` clears the ingestion property of '{table}' in Iceberg"
    );
}

/// The ingestion source Iceberg holds for `table`.
async fn published_ingestion(
    startup: &Startup,
    table: &str,
) -> Option<rust_olap::ingestion::config::IngestionConfig> {
    startup
        .sink
        .table_definition(table)
        .await
        .unwrap()
        .1
        .ingestion
}

async fn command_stop_reset_and_restart(startup: &mut Startup, brokers: &str) {
    startup
        .sink
        .create_table(
            &startup.catalog,
            "later",
            &startup.schema,
            rust_olap::table_settings::TableSettings::default(),
        )
        .await
        .unwrap();
    wait_native_counts(startup, (2, 4)).await;
    let old_runtime = Arc::downgrade(startup.state.ingestion_runtime.as_ref().unwrap());
    let old_provider = rust_olap::ingestion::mutable_table_provider::get_table_provider(
        &startup.state.table_provider_registry,
        "events",
    )
    .unwrap();
    stop_command(startup, "events").await;
    assert!(
        startup.state.ingestion_runtime.is_some(),
        "another source still owns the pool"
    );
    wait_native_counts(startup, (1, 2)).await;
    assert!(
        Arc::ptr_eq(
            &old_provider,
            &rust_olap::ingestion::mutable_table_provider::get_table_provider(
                &startup.state.table_provider_registry,
                "events",
            )
            .unwrap()
        ),
        "stop preserves the published immutable generation"
    );
    stop_command(startup, "mirror").await;
    assert!(startup.state.active_ingestions.is_empty());
    assert!(startup.state.ingestion_runtime.is_none());
    assert!(
        old_runtime.upgrade().is_none(),
        "stopped pool and native owners are actually destroyed"
    );
    assert_sql_keys(startup, "events", &[10, 20, 40, 200]).await;
    assert_sql_keys(startup, "mirror", &[10, 20, 30, 40, 200]).await;
    command_restart_and_replay(startup, brokers).await;
}

async fn command_restart_and_replay(startup: &mut Startup, brokers: &str) {
    crate::repl::commands::ingestion::handle_ingest(
        &startup.context,
        &format!("{TOPIC} events --brokers {brokers}"),
        startup.data.path(),
        &startup.catalog,
        &mut startup.state,
    )
    .await
    .expect("all-source stop permits a new pool under the same allowance");
    assert_eq!(
        published_ingestion(startup, "events")
            .await
            .expect("`.ingest` writes the ingestion property to Iceberg")
            .topic,
        TOPIC
    );
    startup.assert_start_offsets("events", &[(0, 26), (1, 8)]);
    deliver_after_restart(brokers).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while startup.state.active_ingestions["events"]
            .source
            .tasks()
            .iter()
            .map(|task| task.stats().rows_ingested())
            .sum::<u64>()
            != 1
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("restarted command consumes exactly the next durable record");
    stop_command(startup, "events").await;
    assert_eq!(committed_offset(startup, "events", 0).await, Some(26));
    assert!(startup.state.ingestion_runtime.is_none());
}

async fn deliver_after_restart(brokers: &str) {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("message.timeout.ms", "30000")
        .create()
        .unwrap();
    let delivery = producer
        .send(
            FutureRecord::to(TOPIC)
                .partition(0)
                .payload("{\"id\":50}")
                .key("pk"),
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    assert_eq!(delivery.offset, 26);
}

async fn assert_sql_keys(startup: &Startup, table: &str, expected: &[i64]) {
    let batches = startup
        .context
        .sql(&format!("SELECT id FROM public.{table} ORDER BY id"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let keys: Vec<i64> = batches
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
    assert_eq!(
        keys, expected,
        "provider must expose exactly one physical winner per key"
    );
}

async fn committed_partition_history_preserves_commit_order(brokers: &str) {
    let mut startup = Startup::new(brokers, &["events"]).await;
    // Offsets from different partitions are incomparable; snapshot ancestry
    // defines the latest committed physical winner in this supported history.
    startup.commit("events", 0, 26, vec![20]).await;
    startup.commit("events", 1, 7, vec![20]).await;
    startup.recover().await;
    assert_eq!(
        rust_olap::health::status_nonblocking(&startup.recovery, "events"),
        Some(RecoveryStatus::Ready)
    );
    startup.assert_validity("events", "events__p0__o26", &[]);
    startup.assert_validity("events", "events__p1__o7", &[0]);
    startup.assert_start_offsets("events", &[(0, 27), (1, 8)]);
    assert_sql_keys(&startup, "events", &[20]).await;
    stop_command(&mut startup, "events").await;
}

async fn fresh_config_sources_start_as_one_pool(brokers: &str) {
    let mut startup = Startup::new(brokers, &[]).await;
    let configs = tempfile::tempdir().unwrap();
    for name in ["events", "profiles", "sessions"] {
        std::fs::write(configs.path().join(format!("{name}.json")),serde_json::to_vec(&serde_json::json!({
            "tableName":name,"schema":[{"name":"id","type":"Int64","nullable":false}],
            "ingestionConfig":{"topic":TOPIC,"brokers":brokers,"groupId":format!("fresh-{name}")}
        })).unwrap()).unwrap();
    }
    crate::table_config_loader::load_table_configs(
        configs.path(),
        &startup.catalog,
        None,
        &startup.sink,
        &std::collections::HashSet::new(),
    )
    .await
    .unwrap();
    assert!(
        startup.state.active_ingestions.is_empty(),
        "no source may start while files are being staged"
    );
    assert!(
        startup.state.ingestion_runtime.is_none(),
        "pool is not finalized by the first file"
    );
    startup.recover().await;
    assert_eq!(startup.state.active_ingestions.len(), 3);
    wait_native_counts(&startup, (3, 6)).await;
    for name in ["events", "profiles", "sessions"] {
        assert_eq!(
            rust_olap::health::status_nonblocking(&startup.recovery, name),
            Some(RecoveryStatus::Ready)
        );
        assert_eq!(
            startup
                .catalog
                .read()
                .unwrap()
                .get_table(name)
                .unwrap()
                .ingestion_config()
                .unwrap()
                .group_id,
            format!("fresh-{name}")
        );
    }
    for name in ["events", "profiles", "sessions"] {
        stop_command(&mut startup, name).await;
    }
    crate::shutdown_repl_state(&mut startup.state).await;
}

/// An isolated Redpanda on a free local port; the container stops when dropped.
async fn start_redpanda() -> (testcontainers::ContainerAsync<GenericImage>, String) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let broker = GenericImage::new("docker.io/redpandadata/redpanda", "v24.3.7")
        .with_exposed_port(ContainerPort::Tcp(9092))
        .with_wait_for(WaitFor::message_on_stderr("Successfully started Redpanda!"))
        .with_mapped_port(port, ContainerPort::Tcp(9092))
        .with_cmd(vec![
            "redpanda".to_owned(),
            "start".to_owned(),
            "--overprovisioned".to_owned(),
            "--smp=1".to_owned(),
            "--memory=512M".to_owned(),
            "--reserve-memory=0M".to_owned(),
            "--node-id=0".to_owned(),
            "--check=false".to_owned(),
            "--kafka-addr=0.0.0.0:9092".to_owned(),
            format!("--advertise-kafka-addr=127.0.0.1:{port}"),
        ])
        .start()
        .await
        .expect("isolated broker");
    (broker, format!("127.0.0.1:{port}"))
}

async fn produce(brokers: &str, topic: &str, partition: i32, id: i64) {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("message.timeout.ms", "30000")
        .create()
        .unwrap();
    producer
        .send(
            FutureRecord::to(topic)
                .partition(partition)
                .payload(&format!("{{\"id\":{id}}}"))
                .key("pk"),
            Duration::from_secs(30),
        )
        .await
        .unwrap();
}

async fn wait_for_keys(startup: &Startup, table: &str, expected: &[i64]) {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let batches = startup
                .context
                .sql(&format!("SELECT id FROM public.{table} ORDER BY id"))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let keys: Vec<i64> = batches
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
            if keys == expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("'{table}' never showed keys {expected:?}"));
}

/// FLA-240: a DROP while ingestion is running stops and joins the partition
/// tasks before the Iceberg table is dropped, and no seal from the dropped
/// generation can commit afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Redpanda through testcontainers (Docker)"]
async fn a_drop_while_ingestion_is_running_stops_it_before_the_iceberg_drop() {
    let (_broker, brokers) = start_redpanda().await;
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .unwrap();
    admin
        .create_topics(
            &[NewTopic::new(TOPIC, 1, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .unwrap()[0]
        .as_ref()
        .unwrap();
    let mut startup = Startup::new(&brokers, &["events"]).await;
    startup.recover().await;
    produce(&brokers, TOPIC, 0, 7).await;
    wait_for_keys(&startup, "events", &[7]).await;
    let native_uuid = startup
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .table_uuid()
        .to_owned();
    let source = Arc::clone(&startup.state.active_ingestions["events"].source);
    let tasks = source.tasks();
    assert!(!tasks.is_empty());

    crate::repl::drop_table_command(
        &startup.context,
        &startup.catalog,
        startup.data.path(),
        "events",
        &mut startup.state,
    )
    .await
    .unwrap();

    assert!(startup.state.active_ingestions.get("events").is_none());
    assert!(
        source.has_stopped_watching(),
        "DROP joined the table's metadata watcher"
    );
    assert!(
        tasks.iter().all(|task| task.is_completed()),
        "every partition task of the dropped table has finished"
    );
    assert!(
        !startup
            .state
            .health_registry
            .read()
            .unwrap()
            .contains_key("events"),
        "the dropped table's ingestion health entry is removed"
    );
    assert!(
        startup
            .catalog
            .read()
            .unwrap()
            .get_table("events")
            .is_none()
    );
    assert!(!startup.data.path().join("tables/events").exists());
    assert!(
        !startup
            .sink
            .catalog()
            .table_exists(&TableIdent::new(
                NamespaceIdent::new("recovery".to_owned()),
                "events".to_owned()
            ))
            .await
            .unwrap()
    );
    let error = startup
        .sink
        .commit_segment_with_generation(
            SegmentCommit {
                table: "events",
                arrow_schema: &startup.schema,
                batches: &[startup.batch(vec![9])],
                segment_id: "events__p0__o2",
                watermark: &rust_olap::iceberg_sink::OffsetWatermark::new(TOPIC, vec![(0, 2)]),
                schema_id: 0,
                write_config: SegmentWriteConfig::default(),
            },
            &native_uuid,
        )
        .await
        .expect_err("the dropped generation cannot seal into the dropped Iceberg table");
    assert!(
        error.to_string().contains("generation has been dropped"),
        "no seal recreated the dropped table: {error:#}"
    );
}

/// FLA-240 round 2: DROP succeeds after a partition task reported a
/// persistence failure. The failure's unsaved input belongs to the table being
/// dropped, so it must not block the drop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Redpanda through testcontainers (Docker)"]
async fn a_drop_succeeds_after_a_task_failed_to_persist() {
    let (_broker, brokers) = start_redpanda().await;
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .unwrap();
    admin
        .create_topics(
            &[NewTopic::new(TOPIC, 1, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .unwrap()[0]
        .as_ref()
        .unwrap();
    let mut startup = Startup::new(&brokers, &["events"]).await;
    startup.recover().await;
    produce(&brokers, TOPIC, 0, 7).await;
    wait_for_keys(&startup, "events", &[7]).await;
    let task = Arc::clone(&startup.state.active_ingestions["events"].source.tasks()[0]);

    // Make the task's next flush fail: its Iceberg table disappears behind it.
    startup
        .backend
        .drop_table(&TableIdent::new(
            NamespaceIdent::new("recovery".to_owned()),
            "events".to_owned(),
        ))
        .await
        .unwrap();
    let _ = task.flush().await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while !task.stats().flush_failed() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the task reports its persistence failure");

    crate::repl::drop_table_command(
        &startup.context,
        &startup.catalog,
        startup.data.path(),
        "events",
        &mut startup.state,
    )
    .await
    .expect("a persistence failure does not block the DROP");

    assert!(startup.state.active_ingestions.get("events").is_none());
    assert!(
        startup
            .catalog
            .read()
            .unwrap()
            .get_table("events")
            .is_none()
    );
    assert!(!startup.data.path().join("tables/events").exists());
}

/// FLA-240 round 5: a DROP aborts a real partition task and waits for it with
/// no deadline. The paused seal commit is released only after the abort has
/// been observed through the task's flag.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drop_aborts_a_real_task_and_waits_without_a_deadline() {
    use std::sync::atomic::Ordering;

    let mock = rdkafka::mocking::MockCluster::new(1).unwrap();
    mock.create_topic(TOPIC, 1, 1).unwrap();
    let brokers = mock.bootstrap_servers();
    let mut startup = Startup::new_append_only(&brokers, &["events"]).await;
    let fault = fault_sink(&mut startup);
    startup.recover().await;
    let source = Arc::clone(&startup.state.active_ingestions["events"].source);
    let tasks = source.tasks();
    assert_eq!(tasks.len(), 1, "the mock topic registered one partition");
    let old_task = Arc::clone(&tasks[0]);

    produce(&brokers, TOPIC, 0, 7).await;
    wait_for_keys(&startup, "events", &[7]).await;

    // Hold the seal inside its Iceberg commit while the DROP aborts and waits.
    fault.pause_update.store(true, Ordering::SeqCst);
    let flush = tokio::spawn({
        let task = Arc::clone(&old_task);
        async move {
            let _ = task.flush().await;
        }
    });
    tokio::time::timeout(Duration::from_secs(10), fault.entered_update.notified())
        .await
        .expect("the seal reaches its paused commit");
    let released = tokio::spawn({
        let fault = Arc::clone(&fault);
        let task = Arc::clone(&old_task);
        async move {
            // No wall-clock window: release only once the DROP set the abort.
            while !task.is_aborted() {
                tokio::task::yield_now().await;
            }
            fault.resume_update.notify_one();
        }
    });

    tokio::time::timeout(
        Duration::from_secs(20),
        crate::repl::drop_table_command(
            &startup.context,
            &startup.catalog,
            startup.data.path(),
            "events",
            &mut startup.state,
        ),
    )
    .await
    .expect("DROP returns")
    .expect("DROP completes after the aborted task ends");
    released.await.unwrap();
    let _ = flush.await;

    assert!(old_task.is_completed(), "the aborted task has ended");
    assert!(source.has_stopped_watching());
    assert!(
        startup.state.active_ingestions.get("events").is_none(),
        "no ingestion source remains"
    );
    assert!(
        startup
            .catalog
            .read()
            .unwrap()
            .get_table("events")
            .is_none()
    );
    assert!(!startup.data.path().join("tables/events").exists());
    assert!(
        !startup
            .sink
            .catalog()
            .table_exists(&TableIdent::new(
                NamespaceIdent::new("recovery".to_owned()),
                "events".to_owned()
            ))
            .await
            .unwrap(),
        "the Iceberg table is dropped"
    );
    assert!(
        startup
            .sink
            .capture_committed_snapshot("events")
            .await
            .unwrap()
            .is_none(),
        "nothing is committed to the dropped Iceberg table"
    );
}

/// FLA-236: a table whose topic does not exist at start-up is created, reports
/// that it waits, and starts ingesting when the topic appears; partitions added
/// later join without a restart; another table's missing topic never blocks it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Redpanda through testcontainers (Docker)"]
async fn tables_start_before_their_topics_and_ingest_when_topics_appear() {
    let (broker, brokers) = start_redpanda().await;
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .unwrap();
    // `mirror` reads a topic that exists at start-up; `events` reads one that
    // does not.
    admin
        .create_topics(
            &[NewTopic::new("present", 1, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .unwrap()[0]
        .as_ref()
        .unwrap();
    let mut startup = Startup::new(&brokers, &["events", "mirror"]).await;
    startup
        .sink
        .update_table_config(&startup.catalog, "mirror", |settings| {
            settings.ingestion.as_mut().unwrap().topic = "present".to_owned();
        })
        .await
        .unwrap();
    startup.state.source_refresh_interval = Duration::from_secs(1);
    produce(&brokers, "present", 0, 7).await;

    startup.recover().await;
    assert_eq!(startup.state.active_ingestions.len(), 2);
    assert_eq!(
        startup.state.active_ingestions["events"].partition_count(),
        0
    );
    {
        let health = startup.state.health_registry.read().unwrap();
        let waiting = &health["events"];
        assert_eq!(waiting.status, crate::table_source::WAITING_FOR_TOPIC);
        assert!(waiting.error.as_ref().unwrap().contains(TOPIC));
    }
    // The table exists and answers queries while it waits; the other table
    // was not held back by it.
    wait_for_keys(&startup, "events", &[]).await;
    wait_for_keys(&startup, "mirror", &[7]).await;

    // The topic appears: the table ingests without a restart. FlareDB never
    // created it.
    admin
        .create_topics(
            &[NewTopic::new(TOPIC, 1, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .unwrap()[0]
        .as_ref()
        .unwrap();
    produce(&brokers, TOPIC, 0, 1).await;
    wait_for_keys(&startup, "events", &[1]).await;
    assert_eq!(
        startup.state.active_ingestions["events"].partition_count(),
        1
    );
    assert!(
        !startup
            .state
            .health_registry
            .read()
            .unwrap()
            .contains_key("events"),
        "the waiting status is cleared once the table has partitions"
    );

    // Partitions added to the topic later join; a new partition starts at the
    // configured start offset because Iceberg holds nothing for it.
    admin
        .create_partitions(&[NewPartitions::new(TOPIC, 3)], &AdminOptions::new())
        .await
        .unwrap()[0]
        .as_ref()
        .unwrap();
    produce(&brokers, TOPIC, 2, 2).await;
    wait_for_keys(&startup, "events", &[1, 2]).await;
    assert_eq!(
        startup.state.active_ingestions["events"].partition_count(),
        3
    );
    startup.assert_start_offsets("events", &[(0, 0), (1, 0), (2, 0)]);

    startup.shutdown().await;
    broker.stop().await.unwrap();
}

/// Sources that ask nothing of the (unreachable) brokers but what a test hands
/// them: a short request timeout and a refresh interval no test reaches.
fn quiet_sources(startup: &mut Startup) {
    startup.state.source_metadata_timeout = Duration::from_millis(200);
    startup.state.source_refresh_interval = Duration::from_secs(3600);
}

fn table_ingestion_config(startup: &Startup, table: &str) -> IngestionConfig {
    startup
        .catalog
        .read()
        .unwrap()
        .get_table(table)
        .unwrap()
        .ingestion_config()
        .unwrap()
        .clone()
}

fn start_source(startup: &mut Startup, table: &str) -> Arc<crate::table_source::LiveSource> {
    let config = table_ingestion_config(startup, table);
    start_ingestion_pipeline(
        &startup.context,
        startup.data.path(),
        &startup.catalog,
        &mut startup.state,
        table,
        &config,
    )
    .unwrap();
    Arc::clone(&startup.state.active_ingestions[table].source)
}

fn source_status(startup: &Startup, table: &str) -> Option<(String, Option<String>)> {
    startup
        .state
        .health_registry
        .read()
        .unwrap()
        .get(table)
        .map(|health| (health.status.clone(), health.error.clone()))
}

/// Two tables on one pool: the first reserves its partition's worst case and
/// keeps working, the second is refused with the figure named, and the first
/// is unaffected. The metadata answers are handed to the sources directly: the
/// brokers are unreachable, the request timeout is short, and the watchers never
/// refresh on their own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_that_does_not_fit_the_pool_is_refused_and_does_not_affect_the_first() {
    let mut startup = Startup::new("127.0.0.1:1", &["events", "mirror"]).await;
    // One partition is 2 x 4 MiB of segment + a 256 KiB queue; two do not fit.
    let pool = ingestion_pool_at(9 * 1024 * 1024);
    startup.state.ingestion_memory_pool = Some(Arc::clone(&pool));
    quiet_sources(&mut startup);
    let events = start_source(&mut startup, "events");
    let mirror = start_source(&mut startup, "mirror");

    events.apply_probe(Ok(Some(1))).unwrap();
    assert_eq!(events.partition_count(), 1);
    let reserved = pool.reserved();
    assert_eq!(reserved, 2 * 4 * 1024 * 1024 + 256 * 1024);

    // The second table's partition does not fit: it starts nothing, names the
    // table, its figure and the pool, and leaves the first table's rows alone.
    assert!(mirror.apply_probe(Ok(Some(1))).is_err());
    assert_eq!(mirror.partition_count(), 0);
    let (status, error) = source_status(&startup, "mirror").unwrap();
    assert_eq!(status, "error");
    let error = error.unwrap();
    assert!(error.contains("table 'mirror'"), "{error}");
    assert!(error.contains("cannot reserve"), "{error}");
    assert!(error.contains("pool limit 9437184 bytes"), "{error}");
    assert_eq!(pool.reserved(), reserved, "the first table is unaffected");
    assert_eq!(events.partition_count(), 1);

    // Stopping the first table returns its reservation; the second then fits.
    stop_command(&mut startup, "events").await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let _ = mirror.apply_probe(Ok(Some(1)));
            if mirror.partition_count() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "capacity never came back: {:?}",
            source_status(&startup, "mirror")
        )
    });
    assert!(source_status(&startup, "mirror").is_none());
    startup.shutdown().await;
}

/// A failed stop still finishes the stop: the watcher panic is returned, the
/// table's rows/registration are cleared, the reservation is released, and the
/// table can be ingested again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_stop_clears_the_table_and_releases_its_reservation() {
    let mut startup = Startup::new("127.0.0.1:1", &["events"]).await;
    let pool = startup
        .state
        .ingestion_memory_pool
        .as_ref()
        .unwrap()
        .clone();
    let config = table_ingestion_config(&startup, "events");
    crate::recovery::start_ingestion_pipeline_with_probe(
        &startup.context,
        startup.data.path(),
        &startup.catalog,
        &mut startup.state,
        "events",
        &config,
        Ok(Some(1)),
    )
    .unwrap();
    let figure = pool.reserved();
    assert!(figure > 0);
    // One unsealed row: the failed stop must clear it, not leave it active.
    {
        let registry = startup.state.mutable_segments_registry.read().unwrap();
        let segments = registry.get("events").unwrap().read().unwrap();
        let batch = RecordBatch::try_new(
            Arc::clone(&startup.schema),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap();
        segments[0].append(batch, 0).unwrap();
        assert_eq!(segments[0].num_rows(), 1);
    }
    let provider = rust_olap::ingestion::mutable_table_provider::get_table_provider(
        &startup.state.table_provider_registry,
        "events",
    )
    .unwrap();
    provider.publish_current("events").unwrap();
    assert_eq!(event_count(&startup.context).await, 1);
    // The partition is aborted, so stop does not drain the row; a panicked
    // watcher makes `stop` return an error after the source stopped.
    let source = Arc::clone(&startup.state.active_ingestions["events"].source);
    for task in source.tasks() {
        task.abort();
    }
    startup
        .state
        .active_ingestions
        .get_mut("events")
        .unwrap()
        .watcher = Some(tokio::spawn(async { panic!("forced watcher failure") }));
    let error = crate::repl::commands::ingestion::handle_stop(
        &startup.context,
        "events",
        &startup.catalog,
        &mut startup.state,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(error.contains("watcher"), "{error}");
    assert!(!startup.state.active_ingestions.contains_key("events"));
    assert!(
        !startup
            .state
            .mutable_segments_registry
            .read()
            .unwrap()
            .contains_key("events")
    );
    assert_eq!(
        pool.reserved(),
        0,
        "the failed stop releases the reservation"
    );
    assert_eq!(
        event_count(&startup.context).await,
        0,
        "the failed stop clears the provider's mutable rows"
    );

    // The table can start again, with a fresh reservation.
    crate::recovery::start_ingestion_pipeline_with_probe(
        &startup.context,
        startup.data.path(),
        &startup.catalog,
        &mut startup.state,
        "events",
        &config,
        Ok(Some(1)),
    )
    .unwrap();
    assert!(startup.state.active_ingestions.contains_key("events"));
    assert_eq!(pool.reserved(), figure);
    startup.shutdown().await;
}

/// A schema ingestion cannot buffer is refused before the table reserves
/// memory or probes its topic; it does not panic the start path or the watcher.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_schema_ingestion_cannot_buffer_is_refused_cleanly() {
    let mut startup = Startup::new("127.0.0.1:1", &[]).await;
    let table = "unsupported";
    startup
        .sink
        .create_table(
            &startup.catalog,
            table,
            &Schema::new(vec![Field::new("payload", DataType::Binary, true)]),
            rust_olap::table_settings::TableSettings::default(),
        )
        .await
        .unwrap();
    let config = IngestionConfig::new(
        "127.0.0.1:1".to_owned(),
        TOPIC.to_owned(),
        table.to_owned(),
        "unsupported".to_owned(),
    );
    let error = start_ingestion_pipeline(
        &startup.context,
        startup.data.path(),
        &startup.catalog,
        &mut startup.state,
        table,
        &config,
    )
    .unwrap_err();
    let error = format!("{error:#}");
    assert!(error.contains("table 'unsupported'"), "{error}");
    assert!(error.contains("cannot be ingested"), "{error}");
    assert!(error.contains("Binary"), "{error}");
    assert!(!startup.state.active_ingestions.contains_key(table));
    assert!(
        startup.state.ingestion_runtime.is_none(),
        "a refused schema creates no ingestion runtime"
    );
    startup.shutdown().await;
}

/// A table configured with the default byte limit starts and reserves exactly
/// `partitions × (128 MiB + native queue)`: the default is a real figure, not
/// an absent setting.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_with_the_default_byte_limit_starts_and_reserves_the_default_figure() {
    let mut startup = Startup::new("127.0.0.1:1", &[]).await;
    let table = "defaulted";
    startup
        .sink
        .create_table(
            &startup.catalog,
            table,
            &startup.schema,
            rust_olap::table_settings::TableSettings {
                ingestion: Some(IngestionConfig::new(
                    "127.0.0.1:1".to_owned(),
                    TOPIC.to_owned(),
                    table.to_owned(),
                    "defaulted".to_owned(),
                )),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let figure = 2 * usize::try_from(rust_olap::ingestion::config::DEFAULT_MAX_SEGMENT_BYTES)
        .unwrap()
        + 256 * 1024;
    let pool = ingestion_pool_at(figure);
    startup.state.ingestion_memory_pool = Some(Arc::clone(&pool));
    quiet_sources(&mut startup);
    let source = start_source(&mut startup, table);
    source.apply_probe(Ok(Some(1))).unwrap();
    assert_eq!(source.partition_count(), 1);
    assert_eq!(
        pool.reserved(),
        figure,
        "the default byte limit drives the reservation"
    );
    stop_command(&mut startup, table).await;
    assert_eq!(pool.reserved(), 0);
    startup.shutdown().await;
}

/// FLA-244 M2: a multi-partition table that does not fit is refused through the
/// real start path: no partition registers or activates, and the table is not
/// registered in the session or either registry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_multi_partition_table_that_does_not_fit_is_not_registered_by_start() {
    let mut startup = Startup::new("127.0.0.1:1", &["events"]).await;
    // One partition is 2 x 4 MiB + 256 KiB; two need 17 MiB.
    let pool = ingestion_pool_at(9 * 1024 * 1024);
    startup.state.ingestion_memory_pool = Some(Arc::clone(&pool));
    let config = table_ingestion_config(&startup, "events");
    let error = crate::recovery::start_ingestion_pipeline_with_probe(
        &startup.context,
        startup.data.path(),
        &startup.catalog,
        &mut startup.state,
        "events",
        &config,
        Ok(Some(2)),
    )
    .unwrap_err();
    let error = format!("{error:#}");
    assert!(error.contains("2 partition(s)"), "{error}");
    assert!(error.contains("pool limit 9437184 bytes"), "{error}");
    assert!(!startup.state.active_ingestions.contains_key("events"));
    assert!(!startup.context.table_exist("public.events").unwrap());
    assert!(
        !startup
            .state
            .table_provider_registry
            .read()
            .unwrap()
            .contains_key("events")
    );
    assert!(
        !startup
            .state
            .mutable_segments_registry
            .read()
            .unwrap()
            .contains_key("events")
    );
    assert_eq!(pool.reserved(), 0);
    startup.shutdown().await;
}

/// A multi-partition registration reserves the whole figure once, before any
/// partition exists; when it does not fit, no partition registers or activates.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_multi_partition_registration_that_does_not_fit_registers_nothing() {
    let mut startup = Startup::new("127.0.0.1:1", &["events"]).await;
    // One partition is 2 x 4 MiB + 256 KiB; two need 17 MiB.
    let pool = ingestion_pool_at(9 * 1024 * 1024);
    startup.state.ingestion_memory_pool = Some(Arc::clone(&pool));
    quiet_sources(&mut startup);
    let events = start_source(&mut startup, "events");
    let error = events
        .register_without_activating(2)
        .unwrap_err()
        .to_string();
    assert!(error.contains("table 'events'"), "{error}");
    assert!(error.contains("2 partition(s)"), "{error}");
    assert!(error.contains("pool limit 9437184 bytes"), "{error}");
    assert_eq!(events.partition_count(), 0, "no partition registered");
    let runtime = startup.state.ingestion_runtime.as_ref().unwrap();
    assert_eq!(runtime.native_queue_counts(), (0, 0));
    assert_eq!(
        pool.reserved(),
        0,
        "a refused registration reserves nothing"
    );
    startup.shutdown().await;
}

/// Adding a partition to a running table grows its reservation by one
/// partition's share; a further partition that does not fit is refused with the
/// figure and the pool named, and the table keeps the partitions it had.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adding_a_partition_to_a_running_table_grows_its_reservation() {
    let mut startup = Startup::new("127.0.0.1:1", &["events"]).await;
    let pool = ingestion_pool_at(17 * 1024 * 1024);
    startup.state.ingestion_memory_pool = Some(Arc::clone(&pool));
    quiet_sources(&mut startup);
    let events = start_source(&mut startup, "events");

    events.apply_probe(Ok(Some(1))).unwrap();
    assert_eq!(events.partition_count(), 1);
    assert_eq!(pool.reserved(), 2 * 4 * 1024 * 1024 + 256 * 1024);

    events.apply_probe(Ok(Some(2))).unwrap();
    assert_eq!(events.partition_count(), 2);
    assert_eq!(pool.reserved(), 2 * (2 * 4 * 1024 * 1024 + 256 * 1024));

    assert!(events.apply_probe(Ok(Some(3))).is_err());
    assert_eq!(
        events.partition_count(),
        2,
        "the partitions it had are kept"
    );
    let (status, error) = source_status(&startup, "events").unwrap();
    assert_eq!(status, "error");
    let error = error.unwrap();
    assert!(error.contains("3 partition(s)"), "{error}");
    assert!(error.contains("pool limit 17825792 bytes"), "{error}");

    stop_command(&mut startup, "events").await;
    assert_eq!(pool.reserved(), 0, "stopping releases the reservation");
    startup.shutdown().await;
}

/// Stopping a table whose sources were registered but never activated returns
/// and gives their admission back, instead of waiting for a dispatcher that never
/// saw them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stopping_a_table_with_sources_that_never_activated_does_not_hang() {
    let mut startup = Startup::new("127.0.0.1:1", &["events"]).await;
    quiet_sources(&mut startup);
    let events = start_source(&mut startup, "events");
    events.register_without_activating(2).unwrap();
    assert_eq!(events.partition_count(), 2);
    tokio::time::timeout(
        Duration::from_secs(30),
        startup
            .state
            .active_ingestions
            .get_mut("events")
            .unwrap()
            .stop(),
    )
    .await
    .expect("stop must not wait for sources the dispatcher never saw")
    .unwrap();
}

/// A partition the provider refuses is taken back from the runtime, so the next
/// refresh rebuilds it instead of finding a hidden duplicate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partition_the_provider_refuses_is_unregistered_and_retried() {
    let mut startup = Startup::new("127.0.0.1:1", &["events"]).await;
    quiet_sources(&mut startup);
    let events = start_source(&mut startup, "events");
    let provider = rust_olap::ingestion::mutable_table_provider::get_table_provider(
        &startup.state.table_provider_registry,
        "events",
    )
    .unwrap();
    // The provider already has a source for partition 0, so it refuses another.
    let occupant = Arc::new(MutableSegment::new(Arc::clone(&startup.schema), 0, 0));
    provider.add_partition("events", &occupant).unwrap();

    for _ in 0..2 {
        events.apply_probe(Ok(Some(1)));
        assert_eq!(events.partition_count(), 0);
        let (status, error) = source_status(&startup, "events").unwrap();
        assert_eq!(status, "error");
        // Refused by the provider each time; never a hidden duplicate in the
        // runtime from the attempt before.
        let error = error.unwrap();
        assert!(error.contains("already has a source"), "{error}");
        assert!(!error.contains("duplicate"), "{error}");
    }
    startup.shutdown().await;
}
