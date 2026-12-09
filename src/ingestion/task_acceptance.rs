//! Broker-backed acceptance drives the production pooled dispatcher and local
//! seal APIs. Native compressed receive/decompression remains outside the ledger.
use super::*;

#[path = "task_polling_acceptance.rs"]
mod polling;
use crate::memory_budget::{CapacityErrorKind, Group, MemoryBudgets};
use crate::memory_config::{
    DefaultCap, NodeEnvelope, Registration, RegistrationState, ResolveInput, RuntimeRole,
    ValueSources, resolve_profile,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::prelude::SessionContext;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::collections::HashMap;
use std::sync::RwLock;
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{GenericImage, ImageExt};

pub(super) fn budgets(cap: usize) -> MemoryBudgets {
    budgets_with_query(cap, false)
}

fn budgets_with_query(cap: usize, query: bool) -> MemoryBudgets {
    let profile = resolve_profile(&ResolveInput {
        envelope: NodeEnvelope {
            explicit: ValueSources::fixed(if query { cap * 2 } else { cap }),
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
            query.then_some(Registration {
                group: Group::Query,
                state: RegistrationState::Managed {
                    default: Some(DefaultCap::Fixed(cap)),
                    minimum: 1,
                },
            }),
            None,
        ],
        overrides: std::array::from_fn(|_| ValueSources::default()),
    })
    .unwrap();
    MemoryBudgets::new(&profile)
}

pub(super) fn fixture_schema(derived: bool) -> Arc<Schema> {
    let mut fields = vec![
        Field::new("city", DataType::Utf8, false),
        Field::new("country", DataType::Utf8, false),
        Field::new("population", DataType::Int64, false),
    ];
    if derived {
        fields.push(Field::new("initial", DataType::Utf8, true));
    }
    let schema = Arc::new(Schema::new(fields));
    schema
}

pub(super) struct Pipeline {
    pub(super) tasks: Vec<IngestionTask>,
    pub(super) segments: Vec<Arc<MutableSegment>>,
    pub(super) provider: Arc<super::super::mutable_table_provider::MutableTableProvider>,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn pipeline(
    runtime: &Arc<IngestionRuntime>,
    catalog: &Arc<RwLock<Catalog>>,
    dir: &std::path::Path,
    brokers: &str,
    topic: &str,
    table: &str,
    partitions: &[i32],
    resume: Option<i64>,
    derived: bool,
    upsert: bool,
) -> Pipeline {
    let schema = fixture_schema(derived);
    if catalog.read().unwrap().get_table(table).is_none() {
        catalog
            .write()
            .unwrap()
            .create_table(table, Arc::clone(&schema))
            .unwrap();
    }
    let manager = upsert.then(|| {
        catalog
            .write()
            .unwrap()
            .set_upsert_config(
                table,
                crate::upsert::UpsertConfig {
                    mode: crate::upsert::UpsertMode::Full,
                    primary_key_columns: vec!["city".to_owned()],
                    comparison_column: None,
                    max_entries: None,
                },
            )
            .unwrap();
        Arc::new(std::sync::Mutex::new(PartitionUpsertManager::new(vec![
            "city".to_owned(),
        ])))
    });
    catalog.write().unwrap().save().unwrap();
    let mut checkpoint = OffsetCheckpoint::new(topic.to_owned());
    if let Some(offset) = resume {
        checkpoint.update(0, offset);
    }
    let segments: Vec<_> = partitions
        .iter()
        .map(|p| {
            Arc::new(
                MutableSegment::new_managed(
                    Arc::clone(&schema),
                    *p,
                    checkpoint.get(*p).map_or(0, |o| o + 1),
                    runtime.budget(),
                    upsert,
                )
                .unwrap(),
            )
        })
        .collect();
    let cache = Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(16));
    let immutable = Arc::new(crate::table_provider::SegmentTable::new(
        Arc::clone(&schema),
        Vec::new(),
        Arc::clone(&cache),
    ));
    let bitmaps = crate::bitmap_registry::new_bitmap_registry();
    let provider = Arc::new(
        super::super::mutable_table_provider::MutableTableProvider::new(
            Arc::clone(&schema),
            immutable,
            Arc::new(RwLock::new(segments.clone())),
            cache,
        )
        .unwrap()
        .with_bitmap_registry(Arc::clone(&bitmaps)),
    );
    provider
        .refresh_immutable_from_catalog(catalog, table)
        .unwrap();
    let health = Arc::new(RwLock::new(HashMap::new()));
    let transforms = derived.then(|| {
        vec![TransformConfig {
            derived_column: "initial".to_owned(),
            expression: super::super::transform::TransformExpression::Substr {
                column: "city".to_owned(),
                start: 0,
                length: 1,
            },
        }]
    });
    // Every task seals through the file-catalog sink under `dir`, as a writer
    // started without `--iceberg-warehouse` does.
    let sink = Arc::new(
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(
                crate::iceberg_sink::IcebergSink::open_writer_warehouse(dir, None, "flaredb", None),
            )
        })
        .expect("open the file-catalog sink"),
    );
    let tasks = partitions
        .iter()
        .zip(&segments)
        .map(|(p, segment)| {
            IngestionTask::start(
                IngestionConfig::new(
                    brokers.to_owned(),
                    topic.to_owned(),
                    table.to_owned(),
                    format!("accept-{table}"),
                ),
                Arc::clone(&schema),
                Arc::clone(segment),
                Arc::clone(catalog),
                dir.to_path_buf(),
                &checkpoint,
                *p,
                Arc::clone(&provider),
                transforms.clone(),
                manager.as_ref().map(Arc::clone),
                Arc::clone(&health),
                Arc::new(AtomicU8::new(0)),
                Arc::clone(&bitmaps),
                Arc::clone(&sink),
                None,
                runtime,
            )
            .unwrap()
        })
        .collect();
    Pipeline {
        tasks,
        segments,
        provider,
    }
}

async fn wait_until(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(90), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("acceptance progress deadline");
}

pub(super) async fn broker_fixture() {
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
            "--set".to_owned(),
            "redpanda.kafka_batch_max_bytes=134217728".to_owned(),
        ])
        .start()
        .await
        .expect("isolated Redpanda acceptance broker");
    let brokers = format!("127.0.0.1:{port}");
    let topic = "retained-input-acceptance";
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .unwrap();
    admin
        .create_topics(
            &[NewTopic::new(topic, 4, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .unwrap()[0]
        .as_ref()
        .unwrap();
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("message.max.bytes", "134217728")
        .set("compression.type", "gzip")
        .set("message.timeout.ms", "30000")
        .create()
        .unwrap();
    for row in 0..2000 {
        let payload = format!("{{\"city\":\"hot-{row}\",\"country\":\"US\",\"population\":{row}}}");
        producer
            .send(
                FutureRecord::to(topic)
                    .partition(0)
                    .key("hot")
                    .payload(&payload),
                Duration::from_secs(30),
            )
            .await
            .unwrap();
    }
    // Malformed input produces legal gaps in admitted offsets; it is distinct
    // from a capacity error and does not create a retained row.
    producer
        .send(
            FutureRecord::to(topic)
                .partition(2)
                .key("gap")
                .payload("invalid-json"),
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    let large = format!(
        "{{\"city\":\"{}\",\"country\":\"US\",\"population\":9000}}",
        "L".repeat(9 * 1024 * 1024)
    );
    producer
        .send(
            FutureRecord::to(topic)
                .partition(1)
                .key("large")
                .payload(&large),
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::load(dir.path()).unwrap()));
    let budgets = budgets_with_query(64 * 1024 * 1024, true);
    let query_saturated = budgets
        .budget(Group::Query)
        .unwrap()
        .try_reserve(64 * 1024 * 1024)
        .unwrap();
    let runtime = Arc::new(
        IngestionRuntime::new(
            budgets.budget(Group::Ingestion).unwrap(),
            6,
            MutableSegment::managed_baseline_bytes(&fixture_schema(false)).unwrap() * 5
                + MutableSegment::managed_baseline_bytes(&fixture_schema(true)).unwrap(),
            MutableSegment::minimum_managed_input_capture(&fixture_schema(false))
                .unwrap()
                .max(MutableSegment::minimum_managed_input_capture(&fixture_schema(true)).unwrap()),
        )
        .unwrap(),
    );
    let mut a = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        &brokers,
        topic,
        "table_a",
        &[0, 1, 2, 3],
        None,
        false,
        false,
    );
    // Same topic/partition, independent checkpoint + transform. It must get its
    // own assignment/seek state even though broker and group semantics overlap.
    let mut b = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        &brokers,
        topic,
        "table_b",
        &[0],
        Some(49),
        true,
        false,
    );
    // Preserve independent connection configuration, without a single-cluster
    // shortcut. Both host names address this owned acceptance broker.
    let mut c = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        &format!("localhost:{port}"),
        topic,
        "table_c",
        &[3],
        None,
        false,
        false,
    );
    let health = runtime
        .pending
        .lock()
        .unwrap()
        .iter()
        .map(|context| {
            (
                context.config.table_name.clone(),
                context.partition,
                Arc::clone(&context.health_registry),
            )
        })
        .collect::<Vec<_>>();
    runtime.start().unwrap();
    wait_until(|| {
        runtime.active_consumers.load(Ordering::Acquire) == 3
            && runtime.active_partition_queues.load(Ordering::Acquire) == 6
    })
    .await;
    wait_until(|| a.tasks[0].stats().rows_ingested() >= 50).await;
    let cold = "{\"city\":\"cold\",\"country\":\"CA\",\"population\":7000}";
    for partition in [2, 3] {
        producer
            .send(
                FutureRecord::to(topic)
                    .partition(partition)
                    .key("cold")
                    .payload(cold),
                Duration::from_secs(30),
            )
            .await
            .unwrap();
    }
    wait_until(|| {
        a.tasks[3].stats().rows_ingested() == 1 && c.tasks[0].stats().rows_ingested() == 1
    })
    .await;
    assert!(
        a.tasks[0].stats().rows_ingested() < 2000,
        "cold partition stranded behind hot backlog"
    );
    let progress_started = std::time::Instant::now();
    let mut reported = false;
    wait_until(|| {
        if !reported && progress_started.elapsed() > Duration::from_secs(80) {
            reported = true;
            for (table, pipeline) in [("a", &a), ("b", &b), ("c", &c)] {
                for (partition, task) in pipeline.tasks.iter().enumerate() {
                    eprintln!(
                        "stalled source {table}/{partition}: {:?}, completed={}, failed={}",
                        task.stats(),
                        task.completed.load(Ordering::Acquire),
                        task.stats.flush_failed.load(Ordering::Acquire)
                    );
                }
            }
            for (table, partition, registry) in &health {
                eprintln!(
                    "stalled health {table}/{partition}: {:?}",
                    registry.read().unwrap()
                );
            }
            eprintln!("stalled runtime: {:?}", runtime.diagnostics());
        }
        a.tasks[0].stats().rows_ingested() == 2000
            && b.tasks[0].stats().rows_ingested() == 1950
            && a.tasks[1].stats().rows_ingested() == 1
            && a.tasks[2].stats().rows_ingested() == 1
    })
    .await;
    let old_child = a.segments[1].snapshot_projected(None).unwrap()[0]
        .column(0)
        .clone();
    let session = SessionContext::new();
    session.register_table("a", a.provider.clone()).unwrap();
    let count = session
        .sql("SELECT COUNT(*) FROM a")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        count[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .unwrap()
            .value(0),
        2003
    );
    // Keep a child view across several cap-driven drains. Each payload is below
    // its empty-source feasibility bound; cumulative retained backing forces
    // pause, drain, retry and resume rather than an arbitrary message ceiling.
    for index in 0..4 {
        let payload = format!(
            "{{\"city\":\"{index}{}\",\"country\":\"US\",\"population\":9000}}",
            "R".repeat(9 * 1024 * 1024)
        );
        producer
            .send(
                FutureRecord::to(topic)
                    .partition(1)
                    .key("saturation")
                    .payload(&payload),
                Duration::from_secs(30),
            )
            .await
            .unwrap();
    }
    wait_until(|| a.tasks[1].stats().rows_ingested() == 5).await;
    assert!(
        a.tasks[1].stats().capacity_pauses() > 0,
        "actual consumer must pause under own-cap saturation"
    );
    assert!(
        a.tasks[1].stats().flushes() > 0,
        "saturation must drain admitted source before retry"
    );
    assert!(a.tasks[1].stats().durable_offset() >= 0);
    assert_eq!(old_child.len(), 1);
    a.tasks[1].flush().await.unwrap();
    assert_eq!(a.tasks[1].stats().durable_offset(), 4);
    for task in a.tasks.iter().chain(&b.tasks).chain(&c.tasks) {
        task.request_shutdown();
    }
    for task in a.tasks.iter_mut().chain(&mut b.tasks).chain(&mut c.tasks) {
        task.shutdown().await.unwrap();
    }
    runtime.shutdown().await.unwrap();
    assert_eq!(runtime.active_consumers.load(Ordering::Acquire), 0);
    assert_eq!(runtime.active_partition_queues.load(Ordering::Acquire), 0);
    let managed_peak = budgets.try_snapshot().unwrap().groups[Group::Ingestion.index()].peak;
    let rss = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let process_memory: Vec<_> = rss
        .lines()
        .filter(|line| line.starts_with("VmHWM:") || line.starts_with("VmRSS:"))
        .collect();
    eprintln!(
        "large/compressed broker fixture: managed_peak={managed_peak} cap={} process_memory={process_memory:?}; process RSS includes unmanaged native/decoder/storage/query workspace",
        runtime.budget.limit()
    );
    assert!(
        budgets.try_snapshot().unwrap().groups[Group::Ingestion.index()].peak <= 64 * 1024 * 1024
    );
    assert!(
        budgets.try_snapshot().unwrap().groups[Group::Ingestion.index()].used > 0,
        "reader-held backing refunded early"
    );
    let checkpoint =
        OffsetCheckpoint::load(&dir.path().join("tables/table_a/offsets.json"), topic).unwrap();
    assert_eq!(checkpoint.get(0), Some(1999));
    assert_eq!(checkpoint.get(2), Some(1));
    assert_eq!(
        OffsetCheckpoint::load(&dir.path().join("tables/table_b/offsets.json"), topic)
            .unwrap()
            .get(0),
        Some(1999)
    );
    assert_eq!(
        partition_rows(&catalog, "table_a", 0),
        (0..2000).collect::<Vec<i64>>()
    );
    assert_eq!(
        partition_rows(&catalog, "table_b", 0),
        (50..2000).collect::<Vec<i64>>()
    );
    assert_eq!(old_child.len(), 1);
    drop(old_child);
    drop(runtime);
    drop((a, b, c));
    drop(query_saturated);
    reader_pin_cancel_restart(&producer, &catalog, dir.path(), &brokers, topic).await;
    emergency_pause_drains_without_new_record(&producer, &catalog, dir.path(), &brokers, topic)
        .await;
    immutable_oversize_broker_record_replays_at_larger_cap(
        &producer,
        &catalog,
        dir.path(),
        &brokers,
        topic,
    )
    .await;
    shutdown_during_frozen_persistence(&producer, &catalog, dir.path(), &brokers, topic).await;
    drop(producer);
    drop(admin);
    drop(broker);
}

pub(super) fn local_runtime(cap: usize) -> Arc<IngestionRuntime> {
    let schema = fixture_schema(false);
    Arc::new(
        IngestionRuntime::new(
            budgets(cap).budget(Group::Ingestion).unwrap(),
            1,
            MutableSegment::managed_baseline_bytes(&schema).unwrap(),
            MutableSegment::minimum_managed_input_capture(&schema).unwrap(),
        )
        .unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn production_seal_checkpoint_failure_retains_source_and_retries() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::load(dir.path()).unwrap()));
    let runtime = local_runtime(2 * 1024 * 1024);
    let pipeline = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "fixture",
        "seal",
        &[0],
        None,
        false,
        true,
    );
    let contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
    let ctx = &contexts[0];
    IngestionTask::process_record(ctx, br#"{"city":"same","country":"US","population":1}"#, 0)
        .unwrap();
    IngestionTask::process_record(ctx, br#"{"city":"same","country":"US","population":2}"#, 2)
        .unwrap();
    assert_eq!(
        crate::segment_query::Segment::row_count(ctx.mutable_segment.as_ref()),
        Some(1)
    );
    let checkpoint = dir.path().join("tables/seal/offsets.json");
    std::fs::create_dir_all(&checkpoint).unwrap();
    assert!(IngestionTask::flush_segment(ctx).await.is_err());
    assert_eq!(ctx.mutable_segment.num_rows(), 2);
    assert_eq!(ctx.stats.durable_offset(), -1);
    pipeline
        .provider
        .refresh_immutable_from_catalog(&catalog, "seal")
        .unwrap();
    assert_eq!(
        pipeline
            .provider
            .published_segment_ids_unfenced()
            .unwrap()
            .len(),
        0
    );
    std::fs::remove_dir(&checkpoint).unwrap();
    IngestionTask::flush_segment(ctx).await.unwrap();
    assert_eq!(ctx.mutable_segment.num_rows(), 0);
    assert_eq!(ctx.stats.durable_offset(), 2);
    assert_eq!(
        OffsetCheckpoint::load(&checkpoint, "fixture")
            .unwrap()
            .get(0),
        Some(2)
    );
    assert_eq!(
        pipeline
            .provider
            .published_segment_ids_unfenced()
            .unwrap()
            .len(),
        1
    );
    let bitmaps = crate::bitmap_registry::flush_dirty_bitmaps(
        &ctx.bitmap_registry,
        &catalog,
        dir.path(),
        "seal",
    )
    .unwrap();
    assert_eq!(bitmaps.len(), 1);
    assert_eq!(bitmaps[0].1.iter().collect::<Vec<_>>(), [0]);
    let segment = catalog
        .read()
        .unwrap()
        .get_table("seal")
        .unwrap()
        .segments()[0]
        .id
        .clone();
    assert_eq!(
        crate::parquet_segment::ParquetSegment::load_bitmap(
            &dir.path().join("tables/seal").join(segment)
        )
        .unwrap()
        .unwrap()
        .len(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn permanent_oversize_preserves_offset_and_backing_then_smaller_record_seals() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::load(dir.path()).unwrap()));
    let runtime = local_runtime(1024 * 1024);
    let _pipeline = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "fixture",
        "oversize",
        &[0],
        None,
        false,
        false,
    );
    let contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
    let ctx = &contexts[0];
    let before = runtime.budget.try_snapshot().unwrap().used;
    let large = format!(
        "{{\"city\":\"{}\",\"country\":\"US\",\"population\":1}}",
        "L".repeat(1024 * 1024)
    );
    let error = IngestionTask::process_record(ctx, large.as_bytes(), 0).unwrap_err();
    assert_eq!(
        capacity_error(&error).unwrap().kind,
        CapacityErrorKind::Oversized
    );
    assert_eq!(ctx.mutable_segment.num_rows(), 0);
    assert_eq!(runtime.budget.try_snapshot().unwrap().used, before);
    assert_eq!(ctx.stats.durable_offset(), -1);
    IngestionTask::process_record(ctx, br#"{"city":"small","country":"US","population":1}"#, 0)
        .unwrap();
    IngestionTask::flush_segment(ctx).await.unwrap();
    assert_eq!(ctx.stats.durable_offset(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unpublished_append_and_pk_failures_restore_prior_winner() {
    for point in 1..=3 {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Arc::new(RwLock::new(Catalog::load(dir.path()).unwrap()));
        let runtime = local_runtime(2 * 1024 * 1024);
        let _pipeline = pipeline(
            &runtime,
            &catalog,
            dir.path(),
            "unused:9092",
            "fixture",
            "atomic",
            &[0],
            None,
            false,
            true,
        );
        let contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
        let ctx = &contexts[0];
        let first = br#"{"city":"same","country":"US","population":1}"#;
        IngestionTask::process_record(ctx, first, 0).unwrap();
        ctx.fail_point.store(point, Ordering::Relaxed);
        assert!(
            IngestionTask::process_record(
                ctx,
                br#"{"city":"same","country":"US","population":2}"#,
                1
            )
            .is_err()
        );
        assert_eq!(
            crate::segment_query::Segment::row_count(ctx.mutable_segment.as_ref()),
            Some(1)
        );
        assert_eq!(ctx.mutable_segment.latest_offset(), 0);
        assert_eq!(ctx.stats.rows_ingested(), 1);
        let batch = deserialize_json_batch(&[first.as_slice()], &ctx.deser_schema)
            .unwrap()
            .0;
        let manager = ctx.upsert_manager.as_ref().unwrap().lock().unwrap();
        let old = manager
            .lookup(manager.hash_primary_key(&batch, 0).unwrap())
            .unwrap();
        assert_eq!(old.doc_id, 0);
        assert!(
            matches!(&old.segment_ref, SegmentRef::Mutable(segment) if Arc::ptr_eq(segment, &ctx.mutable_segment))
        );
        drop(manager);
        ctx.fail_point.store(0, Ordering::Relaxed);
        IngestionTask::process_record(ctx, br#"{"city":"same","country":"US","population":2}"#, 1)
            .unwrap();
        IngestionTask::flush_segment(ctx).await.unwrap();
        assert_eq!(ctx.stats.durable_offset(), 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seal_publication_stage_failures_remain_replayable() {
    for point in 4..=6 {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Arc::new(RwLock::new(Catalog::load(dir.path()).unwrap()));
        let runtime = local_runtime(2 * 1024 * 1024);
        let pipeline = pipeline(
            &runtime,
            &catalog,
            dir.path(),
            "unused:9092",
            "fixture",
            "stages",
            &[0],
            None,
            false,
            true,
        );
        let contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
        let ctx = &contexts[0];
        IngestionTask::process_record(ctx, br#"{"city":"same","country":"US","population":1}"#, 0)
            .unwrap();
        ctx.fail_point.store(point, Ordering::Relaxed);
        assert!(IngestionTask::flush_segment(ctx).await.is_err());
        assert_eq!(ctx.mutable_segment.num_rows(), 1);
        assert_eq!(ctx.stats.durable_offset(), -1);
        assert!(!dir.path().join("tables/stages/offsets.json").exists());
        pipeline
            .provider
            .refresh_immutable_from_catalog(&catalog, "stages")
            .unwrap();
        assert!(
            pipeline
                .provider
                .published_segment_ids_unfenced()
                .unwrap()
                .is_empty()
        );
        ctx.fail_point.store(0, Ordering::Relaxed);
        IngestionTask::flush_segment(ctx).await.unwrap();
        assert_eq!(ctx.stats.durable_offset(), 0);
        assert_eq!(ctx.mutable_segment.num_rows(), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partition_seal_preserves_other_partition_pk_and_restart_winner() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::load(dir.path()).unwrap()));
    let schema = fixture_schema(false);
    let runtime = Arc::new(
        IngestionRuntime::new(
            budgets(4 * 1024 * 1024).budget(Group::Ingestion).unwrap(),
            2,
            MutableSegment::managed_baseline_bytes(&schema).unwrap() * 2,
            MutableSegment::minimum_managed_input_capture(&schema).unwrap(),
        )
        .unwrap(),
    );
    let _pipeline = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "fixture",
        "partitions",
        &[0, 1],
        None,
        false,
        true,
    );
    let contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
    IngestionTask::process_record(
        &contexts[1],
        br#"{"city":"other","country":"US","population":1}"#,
        0,
    )
    .unwrap();
    IngestionTask::process_record(
        &contexts[0],
        br#"{"city":"first","country":"US","population":1}"#,
        0,
    )
    .unwrap();
    IngestionTask::flush_segment(&contexts[0]).await.unwrap();
    IngestionTask::process_record(
        &contexts[1],
        br#"{"city":"other","country":"US","population":2}"#,
        2,
    )
    .unwrap();
    assert_eq!(
        crate::segment_query::Segment::row_count(contexts[1].mutable_segment.as_ref()),
        Some(1)
    );
    IngestionTask::flush_segment(&contexts[1]).await.unwrap();
    let saved = Catalog::load(dir.path()).unwrap();
    let segments = saved
        .get_table("partitions")
        .unwrap()
        .segments()
        .iter()
        .map(|meta| {
            (
                meta.id.clone(),
                dir.path().join("tables/partitions").join(&meta.id),
                meta.parquet_location.clone().expect("sealed data file"),
            )
        })
        .collect::<Vec<_>>();
    let mut restored = PartitionUpsertManager::new(vec!["city".to_owned()]);
    for (id, segment_dir, location) in &segments {
        let batches = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            std::fs::File::open(location).unwrap(),
        )
        .unwrap()
        .build()
        .unwrap()
        .collect::<std::result::Result<Vec<_>, _>>()
        .unwrap();
        let bitmap = crate::parquet_segment::ParquetSegment::load_bitmap(segment_dir).unwrap();
        restored
            .index_segment_batches(id, &batches, bitmap.as_ref())
            .unwrap();
    }
    assert_eq!(restored.len(), 2);
    assert_eq!(
        restored
            .valid_doc_ids_by_segment()
            .values()
            .map(roaring::RoaringBitmap::len)
            .sum::<u64>(),
        2
    );
    let checkpoint = OffsetCheckpoint::load(
        &dir.path().join("tables/partitions/offsets.json"),
        "fixture",
    )
    .unwrap();
    assert_eq!(checkpoint.get(0), Some(0));
    assert_eq!(checkpoint.get(1), Some(2));
}

async fn reader_pin_cancel_restart(
    producer: &FutureProducer,
    catalog: &Arc<RwLock<Catalog>>,
    dir: &std::path::Path,
    brokers: &str,
    topic: &str,
) {
    let runtime = local_runtime(3 * 1024 * 1024);
    let mut pinned = pipeline(
        &runtime,
        catalog,
        dir,
        brokers,
        topic,
        "pinned",
        &[0],
        Some(1999),
        false,
        false,
    );
    let flag = Arc::clone(&runtime.pending.lock().unwrap()[0].memory_pressure);
    let health = Arc::clone(&runtime.pending.lock().unwrap()[0].health_registry);
    runtime.start().unwrap();
    let mut children = Vec::new();
    for index in 0..2 {
        let payload = format!(
            "{{\"city\":\"{index}{}\",\"country\":\"US\",\"population\":1}}",
            "P".repeat(600 * 1024)
        );
        producer
            .send(
                FutureRecord::to(topic)
                    .partition(0)
                    .key("pin")
                    .payload(&payload),
                Duration::from_secs(30),
            )
            .await
            .unwrap();
        wait_until(|| pinned.tasks[0].stats().rows_ingested() == index + 1).await;
        children.push(
            pinned.segments[0].snapshot_projected(None).unwrap()[0]
                .column(0)
                .clone(),
        );
        pinned.tasks[0].flush().await.unwrap();
    }
    let payload = format!(
        "{{\"city\":\"pending{}\",\"country\":\"US\",\"population\":1}}",
        "P".repeat(900 * 1024)
    );
    producer
        .send(
            FutureRecord::to(topic)
                .partition(0)
                .key("pending")
                .payload(&payload),
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    wait_until(|| pinned.tasks[0].stats().capacity_pauses() > 0).await;
    assert_eq!(pinned.tasks[0].stats().rows_ingested(), 2);
    assert_eq!(pinned.tasks[0].stats().source_offset(), 2002);
    assert_eq!(pinned.tasks[0].stats().durable_offset(), 2001);
    flag.store(
        super::super::memory_pressure::PressureLevel::Critical as u8,
        Ordering::Release,
    );
    wait_until(|| {
        health
            .read()
            .unwrap()
            .get("pinned:p0")
            .is_some_and(|entry| entry.status == "node_emergency")
    })
    .await;
    drop(children.pop());
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(pinned.tasks[0].stats().rows_ingested(), 2);
    assert_eq!(pinned.tasks[0].stats().durable_offset(), 2001);
    // Keep actual backing charged so clearing emergency returns to admission wait.
    let held_backing = runtime.budget.try_allocate_mutable(600 * 1024).unwrap();
    flag.store(0, Ordering::Release);
    wait_until(|| {
        health
            .read()
            .unwrap()
            .get("pinned:p0")
            .is_some_and(|entry| entry.status == "reader_pinned")
    })
    .await;
    pinned.tasks[0].shutdown().await.unwrap();
    runtime.shutdown().await.unwrap();
    assert!(pinned.tasks[0].completed.load(Ordering::Acquire));
    assert_eq!(
        OffsetCheckpoint::load(&dir.join("tables/pinned/offsets.json"), topic)
            .unwrap()
            .get(0),
        Some(2001)
    );
    assert!(runtime.budget.try_snapshot().unwrap().used >= 1200 * 1024);
    drop(children);
    drop(held_backing);
    drop(pinned);
    drop(runtime);
    let restart = local_runtime(4 * 1024 * 1024);
    let mut recovered = pipeline(
        &restart,
        catalog,
        dir,
        brokers,
        topic,
        "pinned",
        &[0],
        Some(2001),
        false,
        false,
    );
    restart.start().unwrap();
    wait_until(|| recovered.tasks[0].stats().rows_ingested() == 1).await;
    recovered.tasks[0].shutdown().await.unwrap();
    restart.shutdown().await.unwrap();
    assert_eq!(
        OffsetCheckpoint::load(&dir.join("tables/pinned/offsets.json"), topic)
            .unwrap()
            .get(0),
        Some(2002)
    );
}

async fn emergency_pause_drains_without_new_record(
    producer: &FutureProducer,
    catalog: &Arc<RwLock<Catalog>>,
    dir: &std::path::Path,
    brokers: &str,
    topic: &str,
) {
    let runtime = local_runtime(4 * 1024 * 1024);
    let mut source = pipeline(
        &runtime,
        catalog,
        dir,
        brokers,
        topic,
        "emergency",
        &[0],
        Some(2002),
        false,
        false,
    );
    let (flag, health) = {
        let pending = runtime.pending.lock().unwrap();
        (
            Arc::clone(&pending[0].memory_pressure),
            Arc::clone(&pending[0].health_registry),
        )
    };
    flag.store(
        super::super::memory_pressure::PressureLevel::Critical as u8,
        Ordering::Release,
    );
    runtime.start().unwrap();
    let payload = r#"{"city":"emergency","country":"US","population":1}"#;
    producer
        .send(
            FutureRecord::to(topic)
                .partition(0)
                .key("emergency")
                .payload(payload),
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    wait_until(|| {
        health
            .read()
            .unwrap()
            .get("emergency:p0")
            .is_some_and(|entry| entry.status == "node_emergency")
    })
    .await;
    assert_eq!(source.tasks[0].stats().rows_ingested(), 0);
    flag.store(0, Ordering::Release);
    wait_until(|| source.tasks[0].stats().rows_ingested() == 1).await;
    flag.store(
        super::super::memory_pressure::PressureLevel::Critical as u8,
        Ordering::Release,
    );
    wait_until(|| source.tasks[0].stats().durable_offset() == 2003).await;
    source.tasks[0].shutdown().await.unwrap();
    runtime.shutdown().await.unwrap();
    assert_eq!(source.tasks[0].stats().capacity_pauses(), 0);
}

#[test]
fn startup_feasibility_and_queue_counts_use_checked_exact_terms() {
    let budget = budgets(1024 * 1024).budget(Group::Ingestion).unwrap();
    assert!(IngestionRuntime::new(budget.clone(), usize::MAX, 0, 1).is_err());
    assert!(IngestionRuntime::new(budget.clone(), 1, 0, 1024 * 1024).is_err());
    assert_eq!(budget.try_snapshot().unwrap().used, 0);
    assert_eq!(nominal_queue_kib(64 * 1024 * 1024, 4).unwrap(), 1024);
    assert!(nominal_queue_kib(64 * 1024 * 1024, 32768).is_err());
    assert!(nominal_queue_kib(64 * 1024 * 1024, usize::MAX).is_err());
    let runtime = IngestionRuntime::new(budget.clone(), 1, 0, 1).unwrap();
    assert_eq!(runtime.native_queue_counts(), (0, 0));
    assert_eq!(runtime.minimum_input_capture, 1);
    assert_eq!(runtime.partition_capacity, 1);
    assert!(runtime.diagnostics().is_ok());
    assert_eq!(
        budget
            .try_component_snapshot()
            .unwrap()
            .components
            .iter()
            .map(|component| component.used)
            .sum::<usize>(),
        budget.try_snapshot().unwrap().used
    );
}

fn partition_rows(catalog: &Arc<RwLock<Catalog>>, table: &str, partition: i32) -> Vec<i64> {
    let ids = catalog
        .read()
        .unwrap()
        .get_table(table)
        .unwrap()
        .segments()
        .iter()
        .filter(|meta| meta.id.starts_with(&format!("{table}__p{partition}__o")))
        .map(|meta| meta.parquet_location.clone().expect("sealed data file"))
        .collect::<Vec<_>>();
    let mut values = Vec::new();
    for location in ids {
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            std::fs::File::open(location).unwrap(),
        )
        .unwrap()
        .build()
        .unwrap();
        for batch in reader {
            let batch = batch.unwrap();
            values.extend(
                batch
                    .column_by_name("population")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied(),
            );
            if table == "table_b" {
                let initial = batch
                    .column_by_name("initial")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::StringArray>()
                    .unwrap();
                assert!(initial.iter().all(|value| value == Some("h")));
            }
        }
    }
    values
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failure_after_checkpoint_retains_one_durable_published_winner() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::load(dir.path()).unwrap()));
    let runtime = local_runtime(2 * 1024 * 1024);
    let pipeline = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "fixture",
        "published",
        &[0],
        None,
        false,
        true,
    );
    let contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
    let ctx = &contexts[0];
    IngestionTask::process_record(ctx, br#"{"city":"same","country":"US","population":1}"#, 0)
        .unwrap();
    ctx.fail_point.store(7, Ordering::Relaxed);
    assert!(IngestionTask::flush_segment(ctx).await.is_err());
    assert_eq!(ctx.mutable_segment.num_rows(), 0);
    assert_eq!(ctx.stats.durable_offset(), 0);
    assert_eq!(
        OffsetCheckpoint::load(&dir.path().join("tables/published/offsets.json"), "fixture")
            .unwrap()
            .get(0),
        Some(0)
    );
    assert_eq!(
        pipeline
            .provider
            .published_segment_ids_unfenced()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(partition_rows(&catalog, "published", 0), vec![1]);
}

async fn immutable_oversize_broker_record_replays_at_larger_cap(
    producer: &FutureProducer,
    catalog: &Arc<RwLock<Catalog>>,
    dir: &std::path::Path,
    brokers: &str,
    topic: &str,
) {
    let runtime = local_runtime(5 * 1024 * 1024 / 2);
    let mut source = pipeline(
        &runtime,
        catalog,
        dir,
        brokers,
        topic,
        "large_replay",
        &[0],
        Some(2003),
        false,
        false,
    );
    runtime.start().unwrap();
    producer
        .send(
            FutureRecord::to(topic)
                .partition(0)
                .key("small")
                .payload(r#"{"city":"small","country":"US","population":1}"#),
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    wait_until(|| source.tasks[0].stats().rows_ingested() == 1).await;
    source.tasks[0].flush().await.unwrap();
    let payload = format!(
        "{{\"city\":\"{}\",\"country\":\"US\",\"population\":99}}",
        "X".repeat(2 * 1024 * 1024)
    );
    producer
        .send(
            FutureRecord::to(topic)
                .partition(0)
                .key("immutable-large")
                .payload(&payload),
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    wait_until(|| source.tasks[0].completed.load(Ordering::Acquire)).await;
    assert!(source.tasks[0].stats().flush_failed());
    assert_eq!(source.tasks[0].stats().source_offset(), 2005);
    assert_eq!(source.tasks[0].stats().durable_offset(), 2004);
    assert_eq!(source.tasks[0].stats().rows_ingested(), 1);
    assert!(source.tasks[0].shutdown().await.is_err());
    runtime.shutdown().await.unwrap();
    assert_eq!(runtime.native_queue_counts(), (0, 0));
    let checkpoint = dir.join("tables/large_replay/offsets.json");
    assert_eq!(
        OffsetCheckpoint::load(&checkpoint, topic).unwrap().get(0),
        Some(2004)
    );
    drop(source);
    drop(runtime);
    // The broker payload is immutable: no replacement smaller message is sent.
    // A restarted node with sufficient allowance consumes that exact offset.
    let restart = local_runtime(8 * 1024 * 1024);
    let mut recovered = pipeline(
        &restart,
        catalog,
        dir,
        brokers,
        topic,
        "large_replay",
        &[0],
        Some(2004),
        false,
        false,
    );
    restart.start().unwrap();
    wait_until(|| recovered.tasks[0].stats().rows_ingested() == 1).await;
    producer
        .send(
            FutureRecord::to(topic)
                .partition(0)
                .key("after")
                .payload(r#"{"city":"after","country":"US","population":100}"#),
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    wait_until(|| recovered.tasks[0].stats().rows_ingested() == 2).await;
    recovered.tasks[0].shutdown().await.unwrap();
    restart.shutdown().await.unwrap();
    assert_eq!(
        OffsetCheckpoint::load(&checkpoint, topic).unwrap().get(0),
        Some(2006)
    );
    assert_eq!(partition_rows(catalog, "large_replay", 0), vec![1, 99, 100]);
}

async fn shutdown_during_frozen_persistence(
    producer: &FutureProducer,
    catalog: &Arc<RwLock<Catalog>>,
    dir: &std::path::Path,
    brokers: &str,
    topic: &str,
) {
    let runtime = local_runtime(4 * 1024 * 1024);
    let mut source = pipeline(
        &runtime,
        catalog,
        dir,
        brokers,
        topic,
        "slowseal",
        &[0],
        Some(2006),
        false,
        false,
    );
    let barrier = Arc::new(PersistenceBarrier::new());
    *runtime.pending.lock().unwrap()[0]
        .persistence_barrier
        .lock()
        .unwrap() = Some(Arc::clone(&barrier));
    let entered = barrier.entered.notified();
    runtime.start().unwrap();
    let payload = format!(
        "{{\"city\":\"{}\",\"country\":\"US\",\"population\":101}}",
        "S".repeat(500 * 1024)
    );
    producer
        .send(
            FutureRecord::to(topic)
                .partition(0)
                .key("slowseal")
                .payload(&payload),
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    wait_until(|| source.tasks[0].stats().rows_ingested() == 1).await;
    let mut task = source.tasks.remove(0);
    let completed = Arc::clone(&task.completed);
    let stats = Arc::clone(&task.stats);
    let shutdown = tokio::spawn(async move {
        task.shutdown().await.unwrap();
        task
    });
    tokio::time::timeout(Duration::from_secs(30), entered)
        .await
        .unwrap();
    assert!(!completed.load(Ordering::Acquire));
    assert!(!shutdown.is_finished());
    assert_eq!(runtime.native_queue_counts(), (1, 1));
    assert_eq!(stats.durable_offset(), 2006);
    assert_eq!(source.segments[0].num_rows(), 1);
    let credit = runtime.budget.try_component_snapshot().unwrap();
    assert!(
        credit.components[crate::memory_budget::AllocationClass::FrozenInput as usize].used > 0
    );
    assert!(credit.group.used <= credit.group.limit);
    let child = source.segments[0].snapshot_projected(None).unwrap()[0]
        .column(0)
        .clone();
    let session = SessionContext::new();
    session
        .register_table("slowseal", source.provider.clone())
        .unwrap();
    assert_eq!(query_count(&session, "slowseal").await, 1);
    assert!(!dir.join("tables/slowseal/offsets.json").exists());
    barrier.release.add_permits(1);
    let task = shutdown.await.unwrap();
    runtime.shutdown().await.unwrap();
    assert!(completed.load(Ordering::Acquire));
    assert_eq!(runtime.native_queue_counts(), (0, 0));
    assert_eq!(stats.durable_offset(), 2007);
    assert_eq!(query_count(&session, "slowseal").await, 1);
    assert_eq!(child.len(), 1);
    assert!(
        runtime.budget.try_component_snapshot().unwrap().components
            [crate::memory_budget::AllocationClass::RetiredInput as usize]
            .used
            >= 500 * 1024
    );
    assert_eq!(
        OffsetCheckpoint::load(&dir.join("tables/slowseal/offsets.json"), topic)
            .unwrap()
            .get(0),
        Some(2007)
    );
    let budget = runtime.budget.clone();
    drop(child);
    drop(session);
    drop(task);
    drop(source);
    drop(runtime);
    assert_eq!(budget.try_snapshot().unwrap().used, 0);
}

async fn query_count(session: &SessionContext, table: &str) -> i64 {
    let batches = session
        .sql(&format!("SELECT COUNT(*) FROM {table}"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .unwrap()
        .value(0)
}
