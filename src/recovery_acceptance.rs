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
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::{CatalogBuilder, NamespaceIdent, TableIdent};
use parquet::arrow::ArrowWriter;
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rust_olap::catalog::SegmentMetadata;
use rust_olap::health::{RecoveryRegistry, RecoveryStatus};
use rust_olap::iceberg_sink::{IcebergSink, SegmentCommit, SegmentWriteConfig};
use rust_olap::index_cache::{BloomFilterCache, InvertedIndexCache, StarTreeIndexCache};
use rust_olap::memory_budget::{Budget, Group, MemoryBudgets};
use rust_olap::memory_config::{
    DefaultCap, NodeEnvelope, Registration, RegistrationState, ResolveInput, RuntimeRole,
    ValueSources, resolve_profile,
};
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::upsert::{UpsertConfig, UpsertMode};
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{GenericImage, ImageExt};

const TOPIC: &str = "iceberg-recovery-acceptance";

fn ingestion_budget() -> Budget {
    ingestion_budget_at(64 * 1024 * 1024)
}

fn ingestion_budget_at(cap: usize) -> Budget {
    let profile = resolve_profile(&ResolveInput {
        envelope: NodeEnvelope {
            explicit: ValueSources::fixed(cap),
            ..NodeEnvelope::default()
        },
        headroom: ValueSources::fixed(0),
        role: RuntimeRole::Writer,
        registrations: [
            Some(Registration {
                group: Group::Ingestion,
                state: RegistrationState::Managed {
                    default: Some(DefaultCap::Fixed(cap)),
                    minimum: 1,
                },
            }),
            None,
            None,
            None,
            None,
            None,
        ],
        overrides: std::array::from_fn(|_| ValueSources::default()),
    })
    .unwrap();
    MemoryBudgets::new(&profile)
        .budget(Group::Ingestion)
        .unwrap()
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
    catalog: Arc<RwLock<Catalog>>,
    state: ReplState,
    context: SessionContext,
    recovery: RecoveryRegistry,
}

impl Startup {
    async fn new(brokers: &str, tables: &[&str]) -> Self {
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
        let sink = Arc::new(IcebergSink::with_catalog(Arc::new(memory), "recovery"));
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut catalog = Catalog::load(data.path()).unwrap();
        for table in tables {
            catalog.create_table(table, Arc::clone(&schema)).unwrap();
            catalog.set_upsert_config(table, upsert_config()).unwrap();
            catalog
                .set_ingestion_config(
                    table,
                    IngestionConfig::new(
                        brokers.to_owned(),
                        TOPIC.to_owned(),
                        (*table).to_owned(),
                        // The same broker/group/topic must still have separate
                        // table replay assignments in the production pool.
                        "recovery-same-group".to_owned(),
                    ),
                )
                .unwrap();
            sink.prepare_upsert_table(table, &schema, &upsert_config())
                .await
                .unwrap();
        }
        catalog.save().unwrap();
        let catalog = Arc::new(RwLock::new(catalog));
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
        state.ingestion_budget = Some(ingestion_budget());
        let recovery = crate::seed_recovery_registry(&catalog).unwrap();
        Self {
            data,
            _warehouse: warehouse,
            schema,
            sink,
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
                watermark: &OffsetWatermark::new(TOPIC, vec![(partition, offset)]),
                schema_id: 0,
                write_config: SegmentWriteConfig::default(),
            })
            .await
            .unwrap();
    }

    fn segment_dir(&self, table: &str, id: &str) -> PathBuf {
        self.data.path().join("tables").join(table).join(id)
    }

    fn add_local_segment(&self, table: &str, id: &str, keys: Vec<i64>) {
        let dir = self.segment_dir(table, id);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");
        let row_count = keys.len();
        let file = std::fs::File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&self.schema), None).unwrap();
        writer.write(&self.batch(keys)).unwrap();
        writer.close().unwrap();
        let mut bitmap = RoaringBitmap::new();
        bitmap.insert_range(0..u32::try_from(row_count).unwrap());
        self.write_bitmap(table, id, &bitmap);
        let mut cat = self.catalog.write().unwrap();
        cat.add_segment(
            table,
            SegmentMetadata {
                id: id.to_owned(),
                row_count,
                size_bytes: std::fs::metadata(path).unwrap().len(),
                created_at: chrono::Utc::now(),
                index_config_hash: None,
                index_size_bytes: None,
                indexed_at: None,
                invalid_row_count: None,
                inverted_index_hash: None,
                bloom_filter_hash: None,
                range_index_hash: None,
                parquet_location: None,
            },
        )
        .unwrap();
        cat.save().unwrap();
    }

    fn seed_old_index_binding(&self) {
        use rust_olap::inverted_index::{INVERTED_INDEX_FILENAME, InvertedIndex};

        let id = "events__p0__o10";
        let index = InvertedIndex::build(&[self.batch(vec![10, 20])], &["id".to_owned()]).unwrap();
        let path = self.segment_dir("events", id).join(INVERTED_INDEX_FILENAME);
        index
            .write_to(&mut std::fs::File::create(&path).unwrap())
            .unwrap();
        let mut cat = self.catalog.write().unwrap();
        cat.set_inverted_index_columns("events", vec!["id".to_owned()])
            .unwrap();
        cat.update_segment_index("events", id, "old-physical-layout", 100, chrono::Utc::now())
            .unwrap();
        cat.update_segment_inverted_index("events", id, "old-physical-layout")
            .unwrap();
        cat.update_segment_bloom_filter("events", id, "old-physical-layout")
            .unwrap();
        cat.update_segment_range_index("events", id, "old-physical-layout")
            .unwrap();
        cat.save().unwrap();
        drop(cat);
        self.state.inverted_cache.get_or_load(&path).unwrap();
        assert_eq!(self.state.inverted_cache.entry_count(), 1);
    }

    fn write_bitmap(&self, table: &str, id: &str, bitmap: &RoaringBitmap) {
        let dir = self.segment_dir(table, id);
        std::fs::create_dir_all(&dir).unwrap();
        let mut bytes = Vec::new();
        bitmap.serialize_into(&mut bytes).unwrap();
        std::fs::write(dir.join("valid_docs.bitmap"), bytes).unwrap();
    }

    fn save_checkpoint(&self, table: &str, offset: i64) {
        let path = self.checkpoint_path(table);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut checkpoint = OffsetCheckpoint::new(TOPIC.to_owned());
        checkpoint.update(0, offset);
        checkpoint.save(&path).unwrap();
    }

    fn checkpoint_path(&self, table: &str) -> PathBuf {
        self.data
            .path()
            .join("tables")
            .join(table)
            .join("offsets.json")
    }

    fn recover(&mut self) {
        *self.catalog.write().unwrap() = Catalog::load(self.data.path()).unwrap();
        recover_ingestions_tracked(
            &self.context,
            self.data.path(),
            &self.catalog,
            &mut self.state,
            &self.recovery,
        )
        .unwrap();
    }

    fn assert_validity(&self, table: &str, id: &str, expected: &[u32]) {
        let bitmap = rust_olap::bitmap_registry::get_bitmap(&self.state.bitmap_registry, table, id)
            .expect("production recovery installed segment validity");
        assert_eq!(bitmap.read().unwrap().iter().collect::<Vec<_>>(), expected);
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
        for active in self.state.active_ingestions.values() {
            for task in &active.tasks {
                task.request_shutdown();
            }
        }
        for active in self.state.active_ingestions.values_mut() {
            for task in &mut active.tasks {
                task.shutdown().await.unwrap();
            }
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

async fn recover_crash_and_tail_history(brokers: &str) {
    let mut startup = Startup::new(brokers, &["events", "mirror"]).await;
    startup.commit("events", 0, 10, vec![20, 10]).await;
    startup.commit("events", 1, 7, vec![200]).await;
    startup.commit("events", 0, 20, vec![20]).await;
    startup.commit("mirror", 0, 3, vec![30, 20]).await;
    startup.commit("mirror", 1, 7, vec![200]).await;
    // Two tail generations straddle committed history. The older hole retains
    // key 30 but loses key 20; the newer tail supersedes committed key 10.
    startup.add_local_segment("events", "events__p0__o5", vec![30, 20]);
    startup.add_local_segment("events", "events__p0__o25", vec![10, 40]);
    startup.save_checkpoint("events", 25);
    // Simulate an old dual-write cache with a different physical layout. Other
    // committed files have no local catalog entry at all (post-commit crash).
    startup.add_local_segment("events", "events__p0__o10", vec![10, 20]);
    startup.seed_old_index_binding();
    std::fs::write(
        startup
            .segment_dir("events", "events__p0__o10")
            .join("valid_docs.bitmap"),
        b"corrupt bitmap cache",
    )
    .unwrap();
    startup.write_bitmap("events", "events__p0__o20", &RoaringBitmap::new());
    startup.write_bitmap("events", "events__p1__o7", &RoaringBitmap::new());
    startup.recover();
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
    startup.assert_validity("events", "events__p0__o5", &[0]);
    startup.assert_validity("events", "events__p0__o10", &[]);
    startup.assert_validity("events", "events__p0__o20", &[0]);
    startup.assert_validity("events", "events__p0__o25", &[0, 1]);
    startup.assert_validity("events", "events__p1__o7", &[0]);
    assert_eq!(
        startup.state.pk_index_registry.read().unwrap()["events"]
            .lock()
            .unwrap()
            .len(),
        5
    );
    assert_authoritative_catalog(&startup).await;
    assert_sql_keys(&startup, "events", &[10, 20, 30, 40, 200]).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let rows: u64 = startup.state.active_ingestions["mirror"]
                .tasks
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
            .tasks
            .iter()
            .all(|task| task.stats().rows_ingested() == 0)
    );
    assert_sql_keys(&startup, "mirror", &[10, 20, 30, 40, 200]).await;
    command_stop_reset_and_restart(&mut startup, brokers).await;
    let checkpoint = OffsetCheckpoint::load(&startup.checkpoint_path("mirror"), TOPIC).unwrap();
    assert_eq!(
        checkpoint.get(0),
        Some(25),
        "replayed table advances only after actual shutdown seal"
    );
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
    assert_eq!(
        table.segments().len(),
        5,
        "uncommitted holes remain in local catalog"
    );
    let rebound = table
        .segments()
        .iter()
        .find(|s| s.id == "events__p0__o10")
        .unwrap();
    assert!(rebound.index_config_hash.is_none());
    assert!(rebound.index_size_bytes.is_none());
    assert!(rebound.indexed_at.is_none());
    assert!(rebound.inverted_index_hash.is_none());
    assert!(rebound.bloom_filter_hash.is_none());
    assert!(rebound.range_index_hash.is_none());
    assert_eq!(
        startup.state.inverted_cache.entry_count(),
        0,
        "old positional index cache retired before Ready"
    );
    let overlay = rust_olap::index_catalog::ManifestIndexCatalog::from_table("events", table);
    let binding = rust_olap::index_catalog::DataBinding::object(
        Arc::from("events"),
        startup.segment_dir("events", "events__p0__o10"),
        Arc::from(rebound.parquet_location.as_deref().unwrap()),
    );
    for kind in [
        rust_olap::index_catalog::IndexKind::Inverted,
        rust_olap::index_catalog::IndexKind::Bloom,
    ] {
        assert!(
            rust_olap::index_catalog::IndexCatalog::resolve(&overlay, &binding, kind, Some("id"))
                .unwrap()
                .is_none(),
            "old physical sidecars must not resolve on new backing identity"
        );
    }
    for file in captured.data_files {
        let segment = table
            .segments()
            .iter()
            .find(|s| s.id == file.segment_id)
            .unwrap();
        assert_eq!(segment.parquet_location.as_deref(), Some(file.url.as_str()));
        assert_eq!(u64::try_from(segment.row_count).unwrap(), file.record_count);
    }
}

async fn missing_committed_file_prevents_ready_and_consumption(brokers: &str) {
    let mut startup = Startup::new(brokers, &["events"]).await;
    startup.commit("events", 0, 20, vec![20]).await;
    startup.add_local_segment("events", "events__p0__o5", vec![30, 20]);
    startup.save_checkpoint("events", 5);
    let before = std::fs::read(startup.checkpoint_path("events")).unwrap();
    let view = startup
        .sink
        .capture_committed_snapshot("events")
        .await
        .unwrap()
        .unwrap();
    let table = startup
        .sink
        .catalog()
        .load_table(&TableIdent::new(
            NamespaceIdent::new("recovery".to_owned()),
            "events".to_owned(),
        ))
        .await
        .unwrap();
    table
        .file_io()
        .delete(&view.data_files[0].url)
        .await
        .unwrap();
    startup.recover();
    assert_eq!(
        rust_olap::health::status_nonblocking(&startup.recovery, "events"),
        Some(RecoveryStatus::Failed)
    );
    assert!(!startup.state.active_ingestions.contains_key("events"));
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
            .pk_index_registry
            .read()
            .unwrap()
            .contains_key("events")
    );
    assert_eq!(
        std::fs::read(startup.checkpoint_path("events")).unwrap(),
        before
    );
    startup.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Redpanda through testcontainers (Podman/Docker)"]
async fn iceberg_crash_recovery_installs_winners_before_ready_and_replay() {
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
        .expect("isolated recovery broker");
    let brokers = format!("127.0.0.1:{port}");
    seed_kafka(&brokers).await;
    fresh_config_sources_start_as_one_pool(&brokers).await;
    command_admission_refusals_preserve_state(&brokers).await;
    command_partial_install_failure_restores_registrations(&brokers).await;
    recover_crash_and_tail_history(&brokers).await;
    local_crash_recovery_installs_durable_winners(&brokers).await;
    local_partial_publication_repairs_validity_before_ready(&brokers).await;
    mixed_partition_history_refuses_ambiguous_winners(&brokers).await;
    committed_partition_history_preserves_commit_order(&brokers).await;
    missing_committed_file_prevents_ready_and_consumption(&brokers).await;
    broker.stop().await.unwrap();
}

/// The production installation entry point rejects missing physical input before
/// even creating an intake runtime. This default test supplements the tracked
/// Ready/Failed and actual broker replay fixture above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_committed_input_cannot_install_catalog_or_resume_offsets() {
    let mut startup = Startup::new("127.0.0.1:1", &["events"]).await;
    startup.commit("events", 0, 20, vec![20]).await;
    startup.add_local_segment("events", "events__p0__o5", vec![30, 20]);
    startup.save_checkpoint("events", 5);
    let before = std::fs::read(startup.checkpoint_path("events")).unwrap();
    let view = startup
        .sink
        .capture_committed_snapshot("events")
        .await
        .unwrap()
        .unwrap();
    let table = startup
        .sink
        .catalog()
        .load_table(&TableIdent::new(
            NamespaceIdent::new("recovery".to_owned()),
            "events".to_owned(),
        ))
        .await
        .unwrap();
    table
        .file_io()
        .delete(&view.data_files[0].url)
        .await
        .unwrap();
    assert_installation_fails_without_consumption(&mut startup, &before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ambiguous_legacy_tail_cannot_advance_shared_checkpoint() {
    let mut startup = Startup::new("127.0.0.1:1", &["events"]).await;
    startup.commit("events", 0, 20, vec![20]).await;
    startup.add_local_segment("events", "legacy-segment-without-offset", vec![20]);
    startup.save_checkpoint("events", 5);
    let before = std::fs::read(startup.checkpoint_path("events")).unwrap();
    assert_installation_fails_without_consumption(&mut startup, &before);
}

fn assert_installation_fails_without_consumption(startup: &mut Startup, checkpoint: &[u8]) {
    let config = startup
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .ingestion_config()
        .unwrap()
        .clone();
    assert!(
        start_ingestion_pipeline(
            &startup.context,
            startup.data.path(),
            &startup.catalog,
            &mut startup.state,
            "events",
            &config,
        )
        .is_err()
    );
    assert!(
        startup.state.ingestion_runtime.is_none(),
        "failure must precede Kafka admission"
    );
    assert!(startup.state.active_ingestions.is_empty());
    assert!(
        startup
            .state
            .table_provider_registry
            .read()
            .unwrap()
            .is_empty()
    );
    assert!(startup.state.pk_index_registry.read().unwrap().is_empty());
    assert_eq!(
        std::fs::read(startup.checkpoint_path("events")).unwrap(),
        checkpoint
    );
    let cat = startup.catalog.read().unwrap();
    assert_eq!(
        cat.get_table("events").unwrap().segments().len(),
        1,
        "failed reconstruction cannot install the unverified committed segment"
    );
    assert_eq!(
        rust_olap::health::status_nonblocking(&startup.recovery, "events"),
        Some(RecoveryStatus::Recovering)
    );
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

async fn assert_ingest_refused(startup: &mut Startup, table: &str, brokers: &str) -> String {
    let provider = refusal_provider(startup, table).await;
    let table_ref = format!("public.{table}");
    let catalog_path = startup.data.path().join("catalog.json");
    let before = std::fs::read(&catalog_path).unwrap();
    let runtime = startup.state.ingestion_runtime.clone();
    let queues = runtime
        .as_ref()
        .map(|runtime| runtime.native_queue_counts());
    let used = startup
        .state
        .ingestion_budget
        .as_ref()
        .unwrap()
        .try_snapshot()
        .unwrap()
        .used;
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
    .expect_err("command must refuse admission");
    assert_eq!(
        std::fs::read(&catalog_path).unwrap(),
        before,
        "refusal must not rewrite the persisted ingestion config"
    );
    startup.catalog.read().unwrap().save().unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&std::fs::read(catalog_path).unwrap()).unwrap(),
        serde_json::from_slice::<serde_json::Value>(&before).unwrap(),
        "in-memory catalog/config must also remain unchanged"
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
    assert_eq!(
        startup
            .state
            .ingestion_budget
            .as_ref()
            .unwrap()
            .try_snapshot()
            .unwrap()
            .used,
        used,
        "failed preparation refunds unpublished runtime/source backing"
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
    // Deliberately inject an allowance equal to completion workspace, with no
    // room for the required source and directory backing. CLI minimum parsing
    // is tested independently; this exercises command rollback at its ledger seam.
    insufficient.state.ingestion_budget = Some(ingestion_budget_at(256 * 1024));
    assert!(
        assert_ingest_refused(&mut insufficient, "events", brokers)
            .await
            .contains("ingestion startup cannot fit")
    );
    assert!(insufficient.state.ingestion_runtime.is_none());
    assert!(insufficient.state.active_ingestions.is_empty());

    let mut unsupported = Startup::new(brokers, &[]).await;
    {
        let mut cat = unsupported.catalog.write().unwrap();
        cat.create_table(
            "unsupported",
            Arc::new(Schema::new(vec![Field::new("id", DataType::UInt32, false)])),
        )
        .unwrap();
        cat.save().unwrap();
    }
    assert!(
        assert_ingest_refused(&mut unsupported, "unsupported", brokers)
            .await
            .contains("unsupported")
    );
    assert!(unsupported.state.ingestion_runtime.is_none());

    let mut too_many_partitions = Startup::new(brokers, &["events"]).await;
    let budget = too_many_partitions
        .state
        .ingestion_budget
        .as_ref()
        .unwrap()
        .clone();
    let runtime = Arc::new(
        rust_olap::ingestion::task::IngestionRuntime::new(
            budget,
            1,
            MutableSegment::managed_baseline_bytes(&too_many_partitions.schema).unwrap(),
            MutableSegment::minimum_managed_input_capture(&too_many_partitions.schema).unwrap(),
        )
        .unwrap(),
    );
    assert!(runtime.check_registration(1).is_ok());
    assert!(runtime.check_registration(2).is_err());
    assert_eq!(runtime.native_queue_counts(), (0, 0));
    too_many_partitions.state.ingestion_runtime = Some(runtime);
    assert!(
        assert_ingest_refused(&mut too_many_partitions, "events", brokers)
            .await
            .contains("fixed partition registry")
    );
    assert_eq!(
        too_many_partitions
            .state
            .ingestion_runtime
            .as_ref()
            .unwrap()
            .native_queue_counts(),
        (0, 0)
    );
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
}

async fn command_stop_reset_and_restart(startup: &mut Startup, brokers: &str) {
    {
        let mut cat = startup.catalog.write().unwrap();
        cat.create_table("later", Arc::clone(&startup.schema))
            .unwrap();
        cat.save().unwrap();
    }
    assert_eq!(
        startup
            .state
            .ingestion_runtime
            .as_ref()
            .unwrap()
            .native_queue_counts(),
        (2, 4)
    );
    assert!(
        assert_ingest_refused(startup, "later", brokers)
            .await
            .contains("finalized startup registry")
    );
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
    assert_eq!(
        startup
            .state
            .ingestion_runtime
            .as_ref()
            .unwrap()
            .native_queue_counts(),
        (1, 2)
    );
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
    assert!(
        assert_ingest_refused(startup, "events", brokers)
            .await
            .contains("finalized startup registry")
    );
    stop_command(startup, "mirror").await;
    assert!(startup.state.active_ingestions.is_empty());
    assert!(startup.state.ingestion_runtime.is_none());
    assert!(
        old_runtime.upgrade().is_none(),
        "stopped pool and native owners are actually destroyed"
    );
    assert_sql_keys(startup, "events", &[10, 20, 30, 40, 200]).await;
    assert_sql_keys(startup, "mirror", &[10, 20, 30, 40, 200]).await;
    command_restart_and_replay(startup, brokers).await;
}

async fn command_restart_and_replay(startup: &mut Startup, brokers: &str) {
    let budget = startup.state.ingestion_budget.as_ref().unwrap().clone();
    assert_eq!(
        budget.try_snapshot().unwrap().used,
        0,
        "no unpinned source/runtime backing survives stop"
    );
    crate::repl::commands::ingestion::handle_ingest(
        &startup.context,
        &format!("{TOPIC} events --brokers {brokers}"),
        startup.data.path(),
        &startup.catalog,
        &mut startup.state,
    )
    .expect("all-source stop permits a new pool under the same allowance");
    assert_eq!(
        startup
            .state
            .ingestion_runtime
            .as_ref()
            .unwrap()
            .budget()
            .limit(),
        budget.limit()
    );
    startup.assert_start_offsets("events", &[(0, 26), (1, 8)]);
    deliver_after_restart(brokers).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while startup.state.active_ingestions["events"]
            .tasks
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
    assert_eq!(
        OffsetCheckpoint::load(&startup.checkpoint_path("events"), TOPIC)
            .unwrap()
            .get(0),
        Some(26)
    );
    assert!(startup.state.ingestion_runtime.is_none());
    assert!(budget.try_snapshot().unwrap().peak <= budget.limit());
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

async fn local_crash_recovery_installs_durable_winners(brokers: &str) {
    let mut startup = Startup::new(brokers, &["local_events"]).await;
    startup.state.iceberg_sink = empty_sink().await;
    // Crash image after a local replacement and checkpoint became durable:
    // the superseded physical row remains on disk with an explicit empty bitmap.
    startup.add_local_segment("local_events", "local_events__p0__o10", vec![20, 10]);
    startup.write_bitmap(
        "local_events",
        "local_events__p0__o10",
        &RoaringBitmap::new(),
    );
    startup.add_local_segment(
        "local_events",
        "local_events__p0__o25",
        vec![10, 20, 30, 40],
    );
    startup.add_local_segment("local_events", "local_events__p1__o7", vec![200]);
    let mut checkpoint = OffsetCheckpoint::new(TOPIC.to_owned());
    checkpoint.update(0, 25);
    checkpoint.update(1, 7);
    checkpoint
        .save(&startup.checkpoint_path("local_events"))
        .unwrap();
    startup.recover();
    assert_eq!(
        rust_olap::health::status_nonblocking(&startup.recovery, "local_events"),
        Some(RecoveryStatus::Ready)
    );
    startup.assert_start_offsets("local_events", &[(0, 26), (1, 8)]);
    startup.assert_validity("local_events", "local_events__p0__o10", &[]);
    tokio::time::timeout(Duration::from_secs(30), async {
        while startup.state.active_ingestions["local_events"]
            .tasks
            .iter()
            .map(|task| task.stats().rows_ingested())
            .sum::<u64>()
            != 1
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("local startup replays only the record after its durable checkpoint");
    assert_sql_keys(&startup, "local_events", &[10, 20, 30, 40, 50, 200]).await;
    // Seal through the real local task path, then discard every runtime/provider
    // registry and reload only catalog, physical Parquet, validity and offsets.
    startup.shutdown().await;
    assert_eq!(
        OffsetCheckpoint::load(&startup.checkpoint_path("local_events"), TOPIC)
            .unwrap()
            .get(0),
        Some(26)
    );
    assert_local_durable_validity(&startup);
    reset_local_startup(&mut startup).await;
    startup.recover();
    assert_eq!(
        rust_olap::health::status_nonblocking(&startup.recovery, "local_events"),
        Some(RecoveryStatus::Ready)
    );
    startup.assert_start_offsets("local_events", &[(0, 27), (1, 8)]);
    assert_sql_keys(&startup, "local_events", &[10, 20, 30, 40, 50, 200]).await;
    assert!(
        startup.state.active_ingestions["local_events"]
            .tasks
            .iter()
            .all(|task| task.stats().rows_ingested() == 0)
    );
    stop_command(&mut startup, "local_events").await;
}

fn assert_local_durable_validity(startup: &Startup) {
    let cat = Catalog::load(startup.data.path()).unwrap();
    let table = cat.get_table("local_events").unwrap();
    assert!(table.upsert_config().is_some());
    let mut winners = 0;
    for segment in table.segments() {
        assert!(segment.parquet_location.is_none());
        let dir = startup.segment_dir("local_events", &segment.id);
        assert!(dir.join("data.parquet").is_file());
        let bitmap = rust_olap::parquet_segment::ParquetSegment::load_bitmap(&dir)
            .unwrap()
            .expect("local publication durably writes every upsert bitmap");
        startup.assert_validity(
            "local_events",
            &segment.id,
            &bitmap.iter().collect::<Vec<_>>(),
        );
        winners += bitmap.len();
    }
    assert_eq!(winners, 6);
}

/// A sink over a catalog that holds no table: nothing is committed, so recovery
/// sees only the local segments a fixture adds.
async fn empty_sink() -> Arc<IcebergSink> {
    let warehouse = tempfile::tempdir().unwrap().keep();
    let memory = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory))
        .load(
            "owned",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_owned(),
                warehouse.to_str().unwrap().to_owned(),
            )]),
        )
        .await
        .unwrap();
    Arc::new(IcebergSink::with_catalog(Arc::new(memory), "recovery"))
}

async fn reset_local_startup(startup: &mut Startup) {
    let mut state = ReplState::new(
        &startup.catalog,
        startup.data.path(),
        Arc::new(RwLock::new(HashMap::new())),
        Arc::new(RwLock::new(HashMap::new())),
        Arc::new(ParquetMetadataCache::new(16)),
        crate::repl::StorageWiring {
            object_store_config: None,
            iceberg_sink: empty_sink().await,
        },
        crate::repl::IndexCaches {
            star_tree: Arc::new(StarTreeIndexCache::new(0)),
            inverted: Arc::new(InvertedIndexCache::new(0)),
            bloom: Arc::new(BloomFilterCache::new(0)),
            range: None,
        },
    );
    state.ingestion_budget = Some(ingestion_budget());
    startup.state = state;
    startup.context = SessionContext::new();
    startup.recovery = crate::seed_recovery_registry(&startup.catalog).unwrap();
}

async fn command_partial_install_failure_restores_registrations(brokers: &str) {
    use rust_olap::ingestion::mutable_table_provider::MutableTableProvider;
    let mut startup = partial_install_fixture(brokers).await;
    // Bitmap hydration replaces prior registry entries before the absent PK
    // fails the real physical rebuild. Refusal must restore every old identity.
    let sentinel = refusal_provider(&startup, "events").await;
    let mutable = Arc::new(RwLock::new(Vec::new()));
    let published = Arc::new(
        MutableTableProvider::new(
            Arc::clone(&startup.schema),
            sentinel,
            Arc::clone(&mutable),
            Arc::clone(&startup.state.parquet_metadata_cache),
        )
        .unwrap(),
    );
    startup
        .state
        .table_provider_registry
        .write()
        .unwrap()
        .insert("events".to_owned(), published);
    startup
        .state
        .mutable_segments_registry
        .write()
        .unwrap()
        .insert("events".to_owned(), Arc::clone(&mutable));
    let manager = Arc::new(std::sync::Mutex::new(PartitionUpsertManager::new(vec![
        "id".to_owned(),
    ])));
    startup
        .state
        .pk_index_registry
        .write()
        .unwrap()
        .insert("events".to_owned(), Arc::clone(&manager));
    rust_olap::bitmap_registry::register_bitmap(
        &startup.state.bitmap_registry,
        "events",
        "events__p0__o10",
        RoaringBitmap::new(),
    )
    .unwrap();
    let bitmap = rust_olap::bitmap_registry::get_bitmap(
        &startup.state.bitmap_registry,
        "events",
        "events__p0__o10",
    )
    .unwrap();
    let health = rust_olap::health::TableHealth {
        status: "stopped".to_owned(),
        last_flush_at: None,
        flush_count: 3,
        latest_offset: Some(10),
        partition: Some(0),
        error: None,
    };
    startup
        .state
        .health_registry
        .write()
        .unwrap()
        .insert("events:p0".to_owned(), health);
    let before_health =
        serde_json::to_value(&*startup.state.health_registry.read().unwrap()).unwrap();
    let error = assert_ingest_refused(&mut startup, "events", brokers).await;
    assert!(error.contains("failed to rebuild PK index"), "{error}");
    assert!(Arc::ptr_eq(
        &mutable,
        &startup.state.mutable_segments_registry.read().unwrap()["events"]
    ));
    assert!(Arc::ptr_eq(
        &manager,
        &startup.state.pk_index_registry.read().unwrap()["events"]
    ));
    assert!(Arc::ptr_eq(
        &bitmap,
        &rust_olap::bitmap_registry::get_bitmap(
            &startup.state.bitmap_registry,
            "events",
            "events__p0__o10"
        )
        .unwrap()
    ));
    assert!(bitmap.read().unwrap().is_empty());
    assert_eq!(
        serde_json::to_value(&*startup.state.health_registry.read().unwrap()).unwrap(),
        before_health
    );
    assert!(startup.state.ingestion_runtime.is_none());
    assert!(startup.state.active_ingestions.is_empty());
}

async fn partial_install_fixture(brokers: &str) -> Startup {
    let mut startup = Startup::new(brokers, &["events"]).await;
    startup.state.iceberg_sink = empty_sink().await;
    startup.add_local_segment("events", "events__p0__o10", vec![10]);
    let physical_schema = Arc::new(Schema::new(vec![Field::new(
        "other",
        DataType::Int64,
        false,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&physical_schema),
        vec![Arc::new(Int64Array::from(vec![10]))],
    )
    .unwrap();
    let file = std::fs::File::create(
        startup
            .segment_dir("events", "events__p0__o10")
            .join("data.parquet"),
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(file, physical_schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    startup
}

async fn local_partial_publication_repairs_validity_before_ready(brokers: &str) {
    let mut startup = Startup::new(brokers, &["local_events"]).await;
    startup.state.iceberg_sink = empty_sink().await;
    startup.add_local_segment("local_events", "local_events__p0__o10", vec![20, 10]);
    startup.add_local_segment("local_events", "local_events__p0__o20", vec![20]);
    startup.add_local_segment("local_events", "local_events__p1__o7", vec![200]);
    // Crash after new catalog publication, before either its initial bitmap or
    // the old segment invalidations and advanced checkpoint became durable.
    std::fs::remove_file(
        startup
            .segment_dir("local_events", "local_events__p0__o20")
            .join("valid_docs.bitmap"),
    )
    .unwrap();
    let mut checkpoint = OffsetCheckpoint::new(TOPIC.to_owned());
    checkpoint.update(0, 10);
    checkpoint.update(1, 7);
    checkpoint
        .save(&startup.checkpoint_path("local_events"))
        .unwrap();
    startup.recover();
    assert_eq!(
        rust_olap::health::status_nonblocking(&startup.recovery, "local_events"),
        Some(RecoveryStatus::Ready)
    );
    startup.assert_start_offsets("local_events", &[(0, 11), (1, 8)]);
    startup.assert_validity("local_events", "local_events__p0__o10", &[1]);
    assert_sql_has_no_duplicates(&startup, "local_events").await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while startup.state.active_ingestions["local_events"]
            .tasks
            .iter()
            .map(|task| task.stats().rows_ingested())
            .sum::<u64>()
            != 16
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("partial publication replays every record after the previous checkpoint");
    assert_sql_keys(&startup, "local_events", &[10, 20, 40, 50, 200]).await;
    startup.shutdown().await;
    reset_local_startup(&mut startup).await;
    startup.recover();
    startup.assert_start_offsets("local_events", &[(0, 27), (1, 8)]);
    assert_sql_keys(&startup, "local_events", &[10, 20, 40, 50, 200]).await;
    stop_command(&mut startup, "local_events").await;
}

async fn assert_sql_has_no_duplicates(startup: &Startup, table: &str) {
    let duplicates = startup
        .context
        .sql(&format!(
            "SELECT id FROM public.{table} GROUP BY id HAVING COUNT(*) > 1"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert!(
        duplicates.iter().all(|batch| batch.num_rows() == 0),
        "Ready must not expose both the previous row and its durable replacement"
    );
}

async fn mixed_partition_history_refuses_ambiguous_winners(brokers: &str) {
    let mut startup = Startup::new(brokers, &["events"]).await;
    startup.commit("events", 0, 20, vec![20]).await;
    startup.add_local_segment("events", "events__p1__o5", vec![20]);
    startup.save_checkpoint("events", 5);
    let before_checkpoint = std::fs::read(startup.checkpoint_path("events")).unwrap();
    let before_catalog = std::fs::read(startup.data.path().join("catalog.json")).unwrap();
    startup.recover();
    assert_eq!(
        rust_olap::health::status_nonblocking(&startup.recovery, "events"),
        Some(RecoveryStatus::Failed)
    );
    assert!(startup.state.active_ingestions.is_empty());
    assert!(
        !startup
            .state
            .table_provider_registry
            .read()
            .unwrap()
            .contains_key("events")
    );
    assert!(!startup.context.table_exist("public.events").unwrap());
    assert_eq!(
        std::fs::read(startup.checkpoint_path("events")).unwrap(),
        before_checkpoint
    );
    assert_eq!(
        std::fs::read(startup.data.path().join("catalog.json")).unwrap(),
        before_catalog
    );
    assert_eq!(
        startup
            .state
            .ingestion_runtime
            .as_ref()
            .unwrap()
            .native_queue_counts(),
        (0, 0)
    );
    startup.shutdown().await;
}

async fn committed_partition_history_preserves_commit_order(brokers: &str) {
    let mut startup = Startup::new(brokers, &["events"]).await;
    // Offsets from different partitions are incomparable; snapshot ancestry
    // defines the latest committed physical winner in this supported history.
    startup.commit("events", 0, 26, vec![20]).await;
    startup.commit("events", 1, 7, vec![20]).await;
    startup.recover();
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
    crate::table_config_loader::load_table_configs(configs.path(), &startup.catalog, None).unwrap();
    assert!(
        startup.state.active_ingestions.is_empty(),
        "no source may start while files are being staged"
    );
    assert!(
        startup.state.ingestion_runtime.is_none(),
        "pool is not finalized by the first file"
    );
    startup.recover();
    assert_eq!(startup.state.active_ingestions.len(), 3);
    assert_eq!(
        startup
            .state
            .ingestion_runtime
            .as_ref()
            .unwrap()
            .native_queue_counts(),
        (3, 6)
    );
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
