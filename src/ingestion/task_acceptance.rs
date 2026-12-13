//! Broker-backed acceptance drives the production pooled dispatcher and local
//! seal APIs. Native compressed receive/decompression remains unaccounted.
use super::*;

#[path = "task_polling_acceptance.rs"]
mod polling;

use crate::upsert::manager::SegmentRef;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use datafusion::prelude::SessionContext;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::collections::HashMap;
use std::sync::RwLock;
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{GenericImage, ImageExt};

pub(super) fn fixture_schema(derived: bool) -> Arc<Schema> {
    let mut fields = vec![
        Field::new("city", DataType::Utf8, true),
        Field::new("country", DataType::Utf8, true),
        Field::new("population", DataType::Int64, true),
    ];
    if derived {
        fields.push(Field::new("initial", DataType::Utf8, true));
    }
    let schema = Arc::new(Schema::new(fields));
    schema
}

pub(super) struct Pipeline {
    pub(super) sink: Arc<crate::iceberg_sink::IcebergSink>,
    pub(super) tasks: Vec<IngestionTask>,
    pub(super) segments: Vec<Arc<MutableSegment>>,
    pub(super) provider: Arc<super::super::mutable_table_provider::MutableTableProvider>,
    pub(super) bitmaps: crate::bitmap_registry::BitmapRegistry,
    pub(super) health: crate::health::HealthRegistry,
}

/// The offset `partition` of `table` last committed to Iceberg, which is where
/// ingestion resumes (one past it).
pub(super) async fn committed_offset(
    sink: &crate::iceberg_sink::IcebergSink,
    table: &str,
    partition: i32,
) -> Option<i64> {
    sink.committed_watermark(table)
        .await
        .unwrap()
        .and_then(|watermark| watermark.offset(partition))
}

/// The file-catalog sink under `dir`, which every task of that data directory
/// seals through, as a writer started without `--iceberg-warehouse` has one sink
/// for all of its tasks. The warehouse admits one opener at a time, so pipelines
/// over one directory share the sink while any of them is alive; once all are
/// gone the next pipeline opens it again.
fn shared_sink(dir: &std::path::Path) -> Arc<crate::iceberg_sink::IcebergSink> {
    static SINKS: std::sync::Mutex<
        Option<HashMap<std::path::PathBuf, std::sync::Weak<crate::iceberg_sink::IcebergSink>>>,
    > = std::sync::Mutex::new(None);
    let mut sinks = SINKS.lock().unwrap();
    let sinks = sinks.get_or_insert_with(HashMap::new);
    if let Some(sink) = sinks.get(dir).and_then(std::sync::Weak::upgrade) {
        return sink;
    }
    let sink = Arc::new(
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(
                crate::iceberg_sink::IcebergSink::open_writer_warehouse(dir, None, "flaredb", None),
            )
        })
        .expect("open the file-catalog sink"),
    );
    sinks.insert(dir.to_path_buf(), Arc::downgrade(&sink));
    sink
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
    let sink = shared_sink(dir);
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
    let upsert_config = upsert.then(|| crate::upsert::UpsertConfig {
        mode: crate::upsert::UpsertMode::Full,
        primary_key_columns: vec!["city".to_owned()],
        comparison_column: None,
        max_entries: None,
    });
    if catalog.read().unwrap().get_table(table).is_none() {
        let base = fixture_schema(false);
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(sink.create_table(
                catalog,
                table,
                &base,
                crate::table_settings::TableSettings {
                    upsert: upsert_config,
                    transforms: transforms.clone(),
                    ..Default::default()
                },
            ))
        })
        .unwrap();
    }
    let manager = upsert.then(|| {
        Arc::new(std::sync::Mutex::new(PartitionUpsertManager::new(vec![
            "city".to_owned(),
        ])))
    });
    let segments: Vec<_> = partitions
        .iter()
        .map(|p| {
            Arc::new(if upsert {
                MutableSegment::new_with_upsert(
                    Arc::clone(&schema),
                    *p,
                    resume.map_or(0, |offset| offset + 1),
                )
            } else {
                MutableSegment::new(
                    Arc::clone(&schema),
                    *p,
                    resume.map_or(0, |offset| offset + 1),
                )
            })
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
    provider.refresh_from_catalog(catalog, table).unwrap();
    let health = Arc::new(RwLock::new(HashMap::new()));
    let shutdown = Arc::new(AtomicBool::new(false));
    let reservation = Arc::new(std::sync::Mutex::new(None));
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
                resume,
                *p,
                Arc::clone(&provider),
                transforms.clone(),
                manager.as_ref().map(Arc::clone),
                Arc::clone(&health),
                Arc::clone(&bitmaps),
                Arc::clone(&sink),
                &shutdown,
                runtime,
                Arc::clone(&reservation),
            )
            .unwrap()
        })
        .collect();
    Pipeline {
        sink,
        tasks,
        segments,
        provider,
        bitmaps,
        health,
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

/// An isolated Redpanda container that accepts messages up to 128 MiB, and the
/// port its Kafka listener is published on.
async fn start_redpanda() -> (testcontainers::ContainerAsync<GenericImage>, u16) {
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
    (broker, port)
}

pub(super) async fn broker_fixture() {
    let (broker, port) = start_redpanda().await;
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
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = local_runtime(64 * 1024 * 1024);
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
        a.tasks[1].stats().flushes() > 0,
        "sealing must release the admitted source"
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
    assert_eq!(committed_offset(&a.sink, "table_a", 0).await, Some(1999));
    assert_eq!(committed_offset(&a.sink, "table_a", 2).await, Some(1));
    assert_eq!(committed_offset(&b.sink, "table_b", 0).await, Some(1999));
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
    Arc::new(IngestionRuntime::new(Arc::new(GreedyMemoryPool::new(cap))))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn permanent_oversize_preserves_offset_and_backing_then_smaller_record_seals() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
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
    let mut contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
    contexts[0].config.max_segment_bytes = 512 * 1024;
    let ctx = &contexts[0];
    let large = format!(
        "{{\"city\":\"{}\",\"country\":\"US\",\"population\":1}}",
        "L".repeat(1024 * 1024)
    );
    let error = IngestionTask::process_record(ctx, large.as_bytes(), 0).unwrap_err();
    assert!(
        error.downcast_ref::<RecordCannotFit>().is_some(),
        "{error:#}"
    );
    assert!(format!("{error:#}").contains("record cannot fit"));
    assert!(format!("{error:#}").contains("table=oversize"));
    assert_eq!(ctx.mutable_segment().unwrap().num_rows(), 0);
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
        let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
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
            crate::segment_query::Segment::row_count(ctx.mutable_segment().unwrap().as_ref()),
            Some(1)
        );
        assert_eq!(ctx.mutable_segment().unwrap().latest_offset(), 0);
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
            matches!(&old.segment_ref, SegmentRef::Mutable(segment) if Arc::ptr_eq(segment, &ctx.mutable_segment().unwrap()))
        );
        drop(manager);
        ctx.fail_point.store(0, Ordering::Relaxed);
        IngestionTask::process_record(ctx, br#"{"city":"same","country":"US","population":2}"#, 1)
            .unwrap();
        IngestionTask::flush_segment(ctx).await.unwrap();
        assert_eq!(ctx.stats.durable_offset(), 1);
    }
}

/// The batch's sealed-segment invalidation is published only after every row
/// was admitted. A failure at that publication restores the append and the key
/// index, and must leave the sealed segment's validity generation untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn validity_publish_failure_restores_sealed_winner_and_bitmap() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = local_runtime(2 * 1024 * 1024);
    let pipeline = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "fixture",
        "publication",
        &[0],
        None,
        false,
        true,
    );
    let contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
    let ctx = &contexts[0];
    let first = br#"{"city":"same","country":"US","population":1}"#;
    IngestionTask::process_record(ctx, first, 0).unwrap();
    IngestionTask::flush_segment(ctx).await.unwrap();
    assert_eq!(ctx.mutable_segment().unwrap().num_rows(), 0);
    assert_eq!(ctx.stats.durable_offset(), 0);

    let segment_id = catalog
        .read()
        .unwrap()
        .get_table("publication")
        .unwrap()
        .segments()[0]
        .id
        .clone();
    let sealed = crate::bitmap_registry::get_bitmap(&pipeline.bitmaps, "publication", &segment_id)
        .expect("sealed segment registered validity");
    let sealed_len = sealed.len();
    assert_eq!(sealed_len, 1);

    let batch = deserialize_json_batch(&[first.as_slice()], &ctx.deser_schema)
        .unwrap()
        .0;
    let manager = ctx.upsert_manager.as_ref().unwrap();
    let hash = manager.lock().unwrap().hash_primary_key(&batch, 0).unwrap();
    {
        let winner = manager.lock().unwrap().lookup(hash).unwrap().clone();
        assert!(
            matches!(&winner.segment_ref, SegmentRef::Immutable { segment_id: id } if id == &segment_id),
            "flush must re-point the key at the sealed row"
        );
        assert_eq!(winner.doc_id, 0);
    }

    ctx.fail_point.store(8, Ordering::Relaxed);
    assert!(
        IngestionTask::process_record(ctx, br#"{"city":"same","country":"US","population":2}"#, 1)
            .is_err(),
        "the injected validity-publication failure must fail the record"
    );
    ctx.fail_point.store(0, Ordering::Relaxed);

    assert_eq!(
        ctx.mutable_segment().unwrap().num_rows(),
        0,
        "the failed append must be rolled back"
    );
    assert_eq!(
        ctx.mutable_segment().unwrap().latest_offset(),
        1,
        "the failed append must not advance the successor's starting offset"
    );
    assert_eq!(ctx.stats.rows_ingested(), 1);
    {
        let winner = manager.lock().unwrap().lookup(hash).unwrap().clone();
        assert!(
            matches!(&winner.segment_ref, SegmentRef::Immutable { segment_id: id } if id == &segment_id),
            "the key-index winner must stay on the sealed row"
        );
        assert_eq!(winner.doc_id, 0);
    }
    let after = crate::bitmap_registry::get_bitmap(&pipeline.bitmaps, "publication", &segment_id)
        .expect("sealed segment still registered");
    assert!(
        Arc::ptr_eq(&sealed, &after),
        "a failed publication must not replace the sealed generation"
    );
    assert_eq!(after.len(), sealed_len, "the sealed bitmap is unchanged");

    // The record is still admissible once the failure is cleared.
    IngestionTask::process_record(ctx, br#"{"city":"same","country":"US","population":2}"#, 1)
        .unwrap();
    assert_eq!(ctx.mutable_segment().unwrap().num_rows(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seal_successor_takes_its_created_at_at_seal_time() {
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = local_runtime(4 * 1024 * 1024);
    let _pipeline = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "fixture",
        "age",
        &[0],
        None,
        false,
        false,
    );
    let mut contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
    contexts[0].config.max_segment_duration = Some(Duration::from_millis(200));
    let ctx = &contexts[0];

    IngestionTask::process_record(ctx, br#"{"city":"a","country":"US","population":1}"#, 0)
        .unwrap();
    // The live segment is due; sealing it creates the successor now.
    std::thread::sleep(Duration::from_millis(250));
    assert!(IngestionTask::flush_due(ctx).unwrap());
    IngestionTask::flush_segment(ctx).await.unwrap();

    // The successor's clock starts at the seal, so a record appended right
    // after adoption does not make the segment immediately due.
    IngestionTask::process_record(ctx, br#"{"city":"b","country":"US","population":1}"#, 1)
        .unwrap();
    assert!(
        !IngestionTask::flush_due(ctx).unwrap(),
        "a fresh successor must not inherit the sealed segment's age"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seal_publication_stage_failures_remain_replayable() {
    for point in 4..=6 {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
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
        // Publication is one step: the segment is visible and the rows it took
        // are gone before the later bookkeeping failure points run.
        assert_eq!(ctx.mutable_segment().unwrap().num_rows(), 0);
        assert_eq!(ctx.stats.durable_offset(), -1);
        // The Iceberg commit already happened: it is what makes the offset durable,
        // and a restart rebuilds the segment, its validity and the key index from it.
        assert_eq!(
            committed_offset(&ctx.iceberg_sink, "stages", 0).await,
            Some(0)
        );
        pipeline
            .provider
            .refresh_from_catalog(&catalog, "stages")
            .unwrap();
        assert_eq!(
            pipeline
                .provider
                .snapshot()
                .unwrap()
                .sealed_metadata()
                .len(),
            1
        );
        ctx.fail_point.store(0, Ordering::Relaxed);
        IngestionTask::flush_segment(ctx).await.unwrap();
        assert_eq!(ctx.stats.durable_offset(), 0);
        assert_eq!(ctx.mutable_segment().unwrap().num_rows(), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partition_seal_preserves_other_partition_pk_and_restart_winner() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = Arc::new(IngestionRuntime::new(Arc::new(GreedyMemoryPool::new(
        4 * 1024 * 1024,
    ))));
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
        crate::segment_query::Segment::row_count(contexts[1].mutable_segment().unwrap().as_ref()),
        Some(1)
    );
    IngestionTask::flush_segment(&contexts[1]).await.unwrap();
    // The restart rebuild, as `prepare_post_flush_pk` and recovery do it: the
    // committed snapshot names each data file, whose PK columns are read back.
    let view = contexts[0]
        .iceberg_sink
        .capture_committed_snapshot("partitions")
        .await
        .unwrap()
        .expect("committed table");
    let mut restored = PartitionUpsertManager::new(vec!["city".to_owned()]);
    for file in &view.data_files {
        let batches = view
            .read_pk_batches(file, &["city".to_owned()])
            .await
            .unwrap();
        restored
            .rebuild_segment_index_from_batches(&file.segment_id, &batches, None)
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
    assert_eq!(
        committed_offset(&contexts[0].iceberg_sink, "partitions", 0).await,
        Some(0)
    );
    assert_eq!(
        committed_offset(&contexts[0].iceberg_sink, "partitions", 1).await,
        Some(2)
    );
}

/// Rows of `table` as `city,population`, sorted by city.
async fn city_rows(ctx: &SessionContext, sql: &str) -> Vec<String> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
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
    rows
}

/// The one validity store is the in-memory registry: an upsert table whose keys
/// are overwritten across two seals and the mutable tier excludes the replaced
/// rows live, and again after a restart that rebuilds the registry from Iceberg.
/// No validity file exists on disk at any point.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upsert_validity_lives_only_in_the_registry_live_and_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = local_runtime(4 * 1024 * 1024);
    let live = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "fixture",
        "people",
        &[0],
        None,
        false,
        true,
    );
    let ctx = runtime.pending.lock().unwrap().remove(0);
    let record = |city: &str, population: i64, offset: i64| {
        IngestionTask::process_record(
            &ctx,
            format!("{{\"city\":\"{city}\",\"country\":\"US\",\"population\":{population}}}")
                .as_bytes(),
            offset,
        )
        .unwrap();
    };
    // First seal: a, b. Second seal: a again (replaces seal one's row) and c.
    record("a", 1, 0);
    record("b", 1, 1);
    IngestionTask::flush_segment(&ctx).await.unwrap();
    record("a", 2, 2);
    record("c", 1, 3);
    IngestionTask::flush_segment(&ctx).await.unwrap();
    // The mutable tier: b again (replaces seal one's row).
    record("b", 2, 4);

    let query = SessionContext::new();
    query
        .register_table("people", live.provider.clone())
        .unwrap();
    let live_all = ["a,US,2", "b,US,2", "c,US,1"];
    assert_eq!(
        city_rows(&query, "SELECT * FROM people ORDER BY city").await,
        live_all
    );
    assert_eq!(
        city_rows(&query, "SELECT COUNT(*) FROM people").await,
        ["3"]
    );
    assert_eq!(
        city_rows(&query, "SELECT * FROM people WHERE city = 'a'").await,
        ["a,US,2"]
    );

    // Seal the mutable tier so the restart sees every row.
    IngestionTask::flush_segment(&ctx).await.unwrap();
    assert_no_validity_files(dir.path());

    // Restart: fresh registries, rebuilt from Iceberg alone.
    let restarted_catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let bitmaps = crate::bitmap_registry::new_bitmap_registry();
    let pk = crate::upsert::new_pk_index_registry();
    let metadata = crate::parquet_metadata_cache::ParquetMetadataCache::new(16);
    let star_tree = crate::index_cache::StarTreeIndexCache::new(1 << 20);
    let inverted = crate::index_cache::InvertedIndexCache::new(1 << 20);
    let bloom = crate::index_cache::BloomFilterCache::new(1 << 20);
    crate::committed_recovery::load_catalog_from_iceberg(&restarted_catalog, &live.sink)
        .await
        .unwrap();
    let failures = crate::committed_recovery::recover_committed_tables(
        dir.path(),
        &restarted_catalog,
        crate::committed_recovery::RecoveryTargets {
            sink: &live.sink,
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
    let schema = fixture_schema(false);
    let cache = Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(16));
    let provider = Arc::new(
        super::super::mutable_table_provider::MutableTableProvider::new(
            Arc::clone(&schema),
            Arc::new(crate::table_provider::SegmentTable::new(
                schema,
                Vec::new(),
                Arc::clone(&cache),
            )),
            Arc::new(RwLock::new(Vec::new())),
            cache,
        )
        .unwrap()
        .with_bitmap_registry(Arc::clone(&bitmaps)),
    );
    provider
        .refresh_from_catalog(&restarted_catalog, "people")
        .unwrap();
    let restarted = SessionContext::new();
    restarted.register_table("people", provider).unwrap();
    assert_eq!(
        city_rows(&restarted, "SELECT * FROM people ORDER BY city").await,
        live_all
    );
    assert_eq!(
        city_rows(&restarted, "SELECT COUNT(*) FROM people").await,
        ["3"]
    );
    assert_eq!(
        city_rows(&restarted, "SELECT * FROM people WHERE city = 'b'").await,
        ["b,US,2"]
    );
    assert_no_validity_files(dir.path());
}

/// Nothing stores validity: each segment directory of the table holds exactly the
/// files the seal wrote (none: the table has no sidecar index), and no file under
/// the data directory is a validity file.
fn assert_no_validity_files(root: &std::path::Path) {
    fn walk(directory: &std::path::Path, found: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, found);
            } else {
                found.push(path);
            }
        }
    }
    let table = root.join("tables/people");
    if table.exists() {
        for segment in std::fs::read_dir(&table).unwrap() {
            let segment = segment.unwrap().path();
            let mut files = Vec::new();
            walk(&segment, &mut files);
            assert!(
                files.is_empty(),
                "a segment directory holds unexpected files: {files:?}"
            );
        }
    }
    let mut all = Vec::new();
    walk(root, &mut all);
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

/// A CSV file of `city,US,population` rows, as `.load` reads them.
fn write_load_file(path: &std::path::Path, rows: &[(&str, i64)]) {
    let mut text = String::from("city,country,population\n");
    for (city, population) in rows {
        text.push_str(&format!("{city},US,{population}\n"));
    }
    std::fs::write(path, text).unwrap();
}

/// The registries `.load` publishes through for a running upsert table.
fn load_registries(
    source: &Pipeline,
    table: &str,
    manager: &Arc<std::sync::Mutex<PartitionUpsertManager>>,
) -> crate::file_load::LoadRegistries {
    let registries = crate::file_load::LoadRegistries {
        bitmaps: Arc::clone(&source.bitmaps),
        ..Default::default()
    };
    registries
        .pk_index
        .write()
        .unwrap()
        .insert(table.to_owned(), Arc::clone(manager));
    crate::ingestion::mutable_table_provider::register_table_provider(
        &registries.providers,
        table,
        Arc::clone(&source.provider),
    )
    .unwrap();
    registries
}

/// The rows a restarted server serves for `table`, rebuilt from Iceberg alone.
async fn restarted_rows(
    dir: &std::path::Path,
    sink: &crate::iceberg_sink::IcebergSink,
    table: &str,
) -> Vec<String> {
    let catalog = Arc::new(RwLock::new(Catalog::new(dir)));
    let bitmaps = crate::bitmap_registry::new_bitmap_registry();
    let pk = crate::upsert::new_pk_index_registry();
    let metadata = crate::parquet_metadata_cache::ParquetMetadataCache::new(16);
    let star_tree = crate::index_cache::StarTreeIndexCache::new(1 << 20);
    let inverted = crate::index_cache::InvertedIndexCache::new(1 << 20);
    let bloom = crate::index_cache::BloomFilterCache::new(1 << 20);
    crate::committed_recovery::load_catalog_from_iceberg(&catalog, sink)
        .await
        .unwrap();
    let failures = crate::committed_recovery::recover_committed_tables(
        dir,
        &catalog,
        crate::committed_recovery::RecoveryTargets {
            sink,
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
    let schema = fixture_schema(false);
    let cache = Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(16));
    let provider = Arc::new(
        super::super::mutable_table_provider::MutableTableProvider::new(
            Arc::clone(&schema),
            Arc::new(crate::table_provider::SegmentTable::new(
                schema,
                Vec::new(),
                Arc::clone(&cache),
            )),
            Arc::new(RwLock::new(Vec::new())),
            cache,
        )
        .unwrap()
        .with_bitmap_registry(Arc::clone(&bitmaps)),
    );
    provider.refresh_from_catalog(&catalog, table).unwrap();
    let ctx = SessionContext::new();
    ctx.register_table(table, provider).unwrap();
    city_rows(&ctx, &format!("SELECT * FROM {table} ORDER BY city")).await
}

/// A loaded row supersedes a row in the mutable tier and one in a sealed segment,
/// and a later streamed row supersedes a loaded one. Each is visible at once
/// through the running table's provider, with no refresh, and a restart serves the
/// same winners.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn load_and_streaming_supersede_each_other_live_and_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = local_runtime(4 * 1024 * 1024);
    let source = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "fixture",
        "people",
        &[0],
        None,
        false,
        true,
    );
    let ctx = runtime.pending.lock().unwrap().remove(0);
    let manager = ctx.upsert_manager.clone().unwrap();
    let registries = load_registries(&source, "people", &manager);
    let record = |city: &str, population: i64, offset: i64| {
        IngestionTask::process_record(
            &ctx,
            format!("{{\"city\":\"{city}\",\"country\":\"US\",\"population\":{population}}}")
                .as_bytes(),
            offset,
        )
        .unwrap();
    };
    let query = SessionContext::new();
    query
        .register_table("people", source.provider.clone())
        .unwrap();
    let live = || city_rows(&query, "SELECT * FROM people ORDER BY city");

    record("a", 1, 0);
    record("b", 1, 1);
    IngestionTask::flush_segment(&ctx).await.unwrap();
    // `c` stays in the mutable tier; the load supersedes it and the sealed `a`.
    record("c", 1, 2);
    let file = dir.path().join("load.csv");
    write_load_file(&file, &[("c", 9), ("a", 9)]);
    crate::file_load::load_file(
        &catalog,
        dir.path(),
        &file,
        "people",
        &source.sink,
        &registries,
    )
    .await
    .unwrap();
    assert_eq!(live().await, ["a,US,9", "b,US,1", "c,US,9"]);

    // A later streamed row supersedes the loaded `a`.
    record("a", 5, 3);
    assert_eq!(live().await, ["a,US,5", "b,US,1", "c,US,9"]);
    IngestionTask::flush_segment(&ctx).await.unwrap();
    assert_eq!(live().await, ["a,US,5", "b,US,1", "c,US,9"]);
    assert_eq!(
        restarted_rows(dir.path(), &source.sink, "people").await,
        ["a,US,5", "b,US,1", "c,US,9"]
    );
}

/// A load and a flush of the same key serialize on the table's seal lock: the
/// load waits for the flush that holds it, commits after it, and wins both live
/// and after a restart. Never both rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn load_waits_for_a_flush_in_flight_and_wins_in_commit_order() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = local_runtime(4 * 1024 * 1024);
    let source = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "fixture",
        "people",
        &[0],
        None,
        false,
        true,
    );
    let ctx = Arc::new(runtime.pending.lock().unwrap().remove(0));
    let manager = ctx.upsert_manager.clone().unwrap();
    let registries = load_registries(&source, "people", &manager);
    let barrier = Arc::new(PersistenceBarrier::new());
    *ctx.persistence_barrier.lock().unwrap() = Some(Arc::clone(&barrier));
    IngestionTask::process_record(&ctx, br#"{"city":"k","country":"US","population":1}"#, 0)
        .unwrap();
    let entered = barrier.entered.notified();
    let flushing = Arc::clone(&ctx);
    let flush = tokio::spawn(async move { IngestionTask::flush_segment(&flushing).await });
    tokio::time::timeout(Duration::from_secs(30), entered)
        .await
        .unwrap();

    let file = dir.path().join("load.csv");
    write_load_file(&file, &[("k", 2)]);
    let (catalog_for_load, sink, data_dir) = (
        Arc::clone(&catalog),
        Arc::clone(&source.sink),
        dir.path().to_owned(),
    );
    let load = tokio::spawn(async move {
        crate::file_load::load_file(
            &catalog_for_load,
            &data_dir,
            &file,
            "people",
            &sink,
            &registries,
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !load.is_finished(),
        "the load must wait for the flush that holds the seal lock"
    );
    assert!(
        source
            .sink
            .capture_committed_snapshot("people")
            .await
            .unwrap()
            .expect("the table exists from its creation")
            .data_files
            .is_empty(),
        "nothing is committed while the flush is in flight and the load waits"
    );
    barrier.release.add_permits(1);
    flush.await.unwrap().unwrap();
    load.await.unwrap().unwrap();

    let query = SessionContext::new();
    query
        .register_table("people", source.provider.clone())
        .unwrap();
    assert_eq!(
        city_rows(&query, "SELECT * FROM people ORDER BY city").await,
        ["k,US,2"]
    );
    assert_eq!(
        restarted_rows(dir.path(), &source.sink, "people").await,
        ["k,US,2"]
    );
}

/// A time-due flush never waits for the table's seal lock: the processing lane
/// serves every table of the node, so a `.load` holding the lock must not stop
/// another table's admission. That partition holds (FLA-244 D3) and seals once
/// the load releases the lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_does_not_wait_for_a_load_holding_the_seal_lock() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = local_runtime(4 * 1024 * 1024);
    let source = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "fixture",
        "people",
        &[0],
        None,
        false,
        true,
    );
    let ctx = runtime.pending.lock().unwrap().remove(0);
    IngestionTask::process_record(&ctx, br#"{"city":"k","country":"US","population":1}"#, 0)
        .unwrap();
    let load = source.provider.seal_lock().lock_owned().await;
    let deferred = tokio::time::timeout(
        Duration::from_secs(5),
        IngestionTask::try_flush_segment(&ctx),
    )
    .await
    .expect("the flush must not wait for the lock")
    .unwrap();
    assert!(!deferred, "a busy seal lock defers the flush");
    assert_eq!(
        ctx.mutable_segment().unwrap().num_rows(),
        1,
        "the rows stay buffered"
    );
    drop(load);
    assert!(IngestionTask::try_flush_segment(&ctx).await.unwrap());
    assert_eq!(ctx.mutable_segment().unwrap().num_rows(), 0);
    assert_eq!(ctx.stats.durable_offset(), 0);
}

/// An append-only load into a table that is being streamed into is visible
/// through the live provider at once, with no flush and no manual refresh.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_only_load_is_visible_through_the_live_provider() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = local_runtime(4 * 1024 * 1024);
    let source = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "fixture",
        "events",
        &[0],
        None,
        false,
        false,
    );
    let registries = crate::file_load::LoadRegistries {
        bitmaps: Arc::clone(&source.bitmaps),
        ..Default::default()
    };
    crate::ingestion::mutable_table_provider::register_table_provider(
        &registries.providers,
        "events",
        Arc::clone(&source.provider),
    )
    .unwrap();
    let query = SessionContext::new();
    query
        .register_table("events", source.provider.clone())
        .unwrap();
    assert!(city_rows(&query, "SELECT * FROM events").await.is_empty());
    let file = dir.path().join("load.csv");
    write_load_file(&file, &[("a", 1), ("b", 2)]);
    crate::file_load::load_file(
        &catalog,
        dir.path(),
        &file,
        "events",
        &source.sink,
        &registries,
    )
    .await
    .unwrap();
    assert_eq!(
        city_rows(&query, "SELECT * FROM events ORDER BY city").await,
        ["a,US,1", "b,US,2"]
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
        .map(|meta| meta.parquet_location.clone())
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
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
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
    assert_eq!(ctx.mutable_segment().unwrap().num_rows(), 0);
    assert_eq!(ctx.stats.durable_offset(), 0);
    assert_eq!(
        committed_offset(&pipeline.sink, "published", 0).await,
        Some(0)
    );
    assert_eq!(
        pipeline
            .provider
            .snapshot()
            .unwrap()
            .sealed_metadata()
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
    assert_eq!(
        committed_offset(&source.sink, "large_replay", 0).await,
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
        committed_offset(&recovered.sink, "large_replay", 0).await,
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
    let child = source.segments[0].snapshot_projected(None).unwrap()[0]
        .column(0)
        .clone();
    let session = SessionContext::new();
    session
        .register_table("slowseal", source.provider.clone())
        .unwrap();
    assert_eq!(query_count(&session, "slowseal").await, 1);
    assert_eq!(committed_offset(&source.sink, "slowseal", 0).await, None);
    barrier.release.add_permits(1);
    let task = shutdown.await.unwrap();
    runtime.shutdown().await.unwrap();
    assert!(completed.load(Ordering::Acquire));
    assert_eq!(runtime.native_queue_counts(), (0, 0));
    assert_eq!(stats.durable_offset(), 2007);
    assert_eq!(query_count(&session, "slowseal").await, 1);
    assert_eq!(child.len(), 1);
    assert_eq!(
        committed_offset(&source.sink, "slowseal", 0).await,
        Some(2007)
    );
    drop(child);
    drop(session);
    drop(task);
    drop(source);
    drop(runtime);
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

/// FLA-236: the pool is not finalized at start-up. A source registered after the
/// dispatcher is running (a table whose topic appeared later, or partitions
/// added to a topic) is served from the next sweep, and a stopped source gives
/// its admission back. No broker is needed: a consumer connects lazily.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sources_join_a_running_pool_and_release_their_admission() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = local_runtime(8 * 1024 * 1024);
    // An empty pool starts and idles.
    runtime.start().unwrap();
    assert_eq!(runtime.native_queue_counts(), (0, 0));
    assert_eq!(runtime.registered_partitions.load(Ordering::Acquire), 0);

    let first = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "late-topic",
        "late",
        &[0],
        None,
        false,
        false,
    );
    runtime.start().unwrap();
    wait_until(|| runtime.native_queue_counts() == (1, 1)).await;

    // A source joining later gets its own consumer; the first is undisturbed.
    let other_dir = tempfile::tempdir().unwrap();
    let other_catalog = Arc::new(RwLock::new(Catalog::new(other_dir.path())));
    let second = pipeline(
        &runtime,
        &other_catalog,
        other_dir.path(),
        "unused:9092",
        "late-topic",
        "late",
        &[1],
        None,
        false,
        false,
    );
    runtime.start().unwrap();
    wait_until(|| runtime.native_queue_counts() == (2, 2)).await;
    assert_eq!(runtime.registered_partitions.load(Ordering::Acquire), 2);

    // Stopping one source releases its consumer and slot.
    first.tasks[0].shutdown().await.unwrap();
    wait_until(|| runtime.native_queue_counts() == (1, 1)).await;
    wait_until(|| runtime.registered_partitions.load(Ordering::Acquire) == 1).await;

    second.tasks[0].shutdown().await.unwrap();
    runtime.shutdown().await.unwrap();
    assert_eq!(runtime.native_queue_counts(), (0, 0));
    assert_eq!(runtime.registered_partitions.load(Ordering::Acquire), 0);
    assert!(
        runtime.start().is_err(),
        "a shut-down pool takes no further source"
    );
}

/// A partition has at most one source: registering an active partition again is
/// refused, not served by a second consumer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[should_panic(expected = "duplicate source partition assignment")]
async fn an_active_partition_cannot_be_registered_again() {
    let runtime = local_runtime(8 * 1024 * 1024);
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let _first = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "dup-topic",
        "dup",
        &[0],
        None,
        false,
        false,
    );
    runtime.start().unwrap();
    wait_until(|| runtime.native_queue_counts() == (1, 1)).await;
    let other_dir = tempfile::tempdir().unwrap();
    let other_catalog = Arc::new(RwLock::new(Catalog::new(other_dir.path())));
    let _again = pipeline(
        &runtime,
        &other_catalog,
        other_dir.path(),
        "unused:9092",
        "dup-topic",
        "dup",
        &[0],
        None,
        false,
        false,
    );
}

/// A table's own sources are activated and given back on their own: another
/// table's sources that never activated neither delay it nor keep it from
/// stopping.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_activates_and_stops_without_another_tables_pending_sources() {
    let runtime = local_runtime(8 * 1024 * 1024);
    let live_dir = tempfile::tempdir().unwrap();
    let live_catalog = Arc::new(RwLock::new(Catalog::new(live_dir.path())));
    let live = pipeline(
        &runtime,
        &live_catalog,
        live_dir.path(),
        "unused:9092",
        "live-topic",
        "live",
        &[0],
        None,
        false,
        false,
    );
    let stuck_dir = tempfile::tempdir().unwrap();
    let stuck_catalog = Arc::new(RwLock::new(Catalog::new(stuck_dir.path())));
    let stuck = pipeline(
        &runtime,
        &stuck_catalog,
        stuck_dir.path(),
        "unused:9092",
        "stuck-topic",
        "stuck",
        &[0, 1],
        None,
        false,
        false,
    );
    assert_eq!(runtime.registered_partitions.load(Ordering::Acquire), 3);
    let source_config = |topic: &str, table: &str| {
        IngestionConfig::new(
            "unused:9092".to_owned(),
            topic.to_owned(),
            table.to_owned(),
            format!("accept-{table}"),
        )
    };
    let live_config = source_config("live-topic", "live");
    let stuck_config = source_config("stuck-topic", "stuck");

    // Only the live table activates; the other stays registered.
    runtime.start_source(&live_config).unwrap();
    wait_until(|| runtime.native_queue_counts() == (1, 1)).await;
    assert_eq!(runtime.pending.lock().unwrap().len(), 2);

    // Stopping the table that never activated returns its admission and does
    // not wait for a dispatcher that never saw it.
    runtime.unregister_pending_source(&stuck_config);
    tokio::time::timeout(Duration::from_secs(5), stuck.tasks[0].shutdown())
        .await
        .expect("a never-activated source completes when given back")
        .unwrap();
    assert_eq!(runtime.registered_partitions.load(Ordering::Acquire), 1);
    assert!(runtime.pending.lock().unwrap().is_empty());
    // The partition can be registered again: its assignment was released.
    let again = pipeline(
        &runtime,
        &stuck_catalog,
        stuck_dir.path(),
        "unused:9092",
        "stuck-topic",
        "stuck",
        &[0],
        None,
        false,
        false,
    );
    assert_eq!(runtime.registered_partitions.load(Ordering::Acquire), 2);
    runtime.unregister_pending_source(&stuck_config);
    drop(again);
    live.tasks[0].shutdown().await.unwrap();
    runtime.shutdown().await.unwrap();
}

/// FLA-214: the native queue is a quarter-megabyte, so a single record can be
/// many times larger than the 24 KiB fetch limit. Each one must still be delivered
/// whole, in order, with the small records around it.
pub(super) async fn large_record_fixture() {
    const SMALL_BEFORE: usize = 200;
    const SMALL_AFTER: usize = 200;
    const LARGE: [usize; 4] = [200_000, 900_000, 3 * 1024 * 1024, 9 * 1024 * 1024];
    let (broker, port) = start_redpanda().await;
    let brokers = format!("127.0.0.1:{port}");
    let topic = "native-queue-large-records";
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .unwrap();
    admin
        .create_topics(
            &[NewTopic::new(topic, 1, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .unwrap()[0]
        .as_ref()
        .unwrap();
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("message.max.bytes", "134217728")
        .set("message.timeout.ms", "30000")
        .create()
        .unwrap();
    let mut payloads: Vec<String> = (0..SMALL_BEFORE)
        .map(|row| format!("{{\"city\":\"s{row}\",\"country\":\"US\",\"population\":{row}}}"))
        .collect();
    payloads.extend(LARGE.iter().map(|size| {
        format!(
            "{{\"city\":\"{}\",\"country\":\"US\",\"population\":{size}}}",
            "L".repeat(*size)
        )
    }));
    payloads.extend(
        (0..SMALL_AFTER)
            .map(|row| format!("{{\"city\":\"t{row}\",\"country\":\"CA\",\"population\":{row}}}")),
    );
    for payload in &payloads {
        producer
            .send(
                FutureRecord::to(topic)
                    .partition(0)
                    .key("k")
                    .payload(payload),
                Duration::from_secs(30),
            )
            .await
            .unwrap();
    }
    let total = payloads.len();
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = local_runtime(64 * 1024 * 1024);
    let mut run = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        &brokers,
        topic,
        "large",
        &[0],
        None,
        false,
        false,
    );
    runtime.start().unwrap();
    wait_until(|| run.tasks[0].stats().rows_ingested() == total as u64).await;
    assert_eq!(run.tasks[0].stats().errors(), 0);
    assert_eq!(
        run.tasks[0].stats().source_offset(),
        i64::try_from(total).unwrap() - 1,
        "the last record, behind four oversized ones, was consumed"
    );
    assert_eq!(run.segments[0].num_rows(), total);
    run.tasks[0].request_shutdown();
    run.tasks[0].shutdown().await.unwrap();
    runtime.shutdown().await.unwrap();
    drop(producer);
    drop(admin);
    drop(broker);
}

/// FLA-244: stopping one table on the shared dispatcher seals only that
/// table's partitions; another table's mutable segment is untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_of_one_table_leaves_the_other_tables_segment_untouched() {
    use rdkafka::consumer::StreamConsumer;

    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = local_runtime(16 * 1024 * 1024);
    let first = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "first-topic",
        "first-table",
        &[0],
        None,
        false,
        false,
    );
    let second = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "second-topic",
        "second-table",
        &[0],
        None,
        false,
        false,
    );
    let contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
    let first_index = contexts
        .iter()
        .position(|ctx| ctx.config.table_name == "first-table")
        .unwrap();
    let second_index = contexts
        .iter()
        .position(|ctx| ctx.config.table_name == "second-table")
        .unwrap();
    for (index, name) in [(first_index, "first"), (second_index, "second")] {
        let payload = format!(r#"{{"city":"{name}","country":"US","population":1}}"#);
        IngestionTask::process_record(&contexts[index], payload.as_bytes(), 0).unwrap();
        assert_eq!(contexts[index].mutable_segment().unwrap().num_rows(), 1);
    }

    // A stop of the first table, through the production service path.
    contexts[first_index]
        .shutdown
        .store(true, Ordering::Release);
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", "unused:9092")
        .set("group.id", "stop-scope")
        .create()
        .unwrap();
    let mut stopped = vec![false; contexts.len()];
    assert!(
        !IngestionTask::service_partition(&contexts, first_index, &consumer, &mut stopped).await
    );
    assert!(stopped[first_index]);
    assert!(!stopped[second_index]);

    assert_eq!(
        contexts[first_index].mutable_segment().unwrap().num_rows(),
        0,
        "the stopping table's partition is sealed"
    );
    assert_eq!(contexts[first_index].stats.durable_offset(), 0);
    assert_eq!(
        contexts[second_index].mutable_segment().unwrap().num_rows(),
        1,
        "the other table's rows are untouched by the stop"
    );
    assert_eq!(contexts[second_index].stats.durable_offset(), -1);

    // A manual flush of the second table is just as narrow.
    assert!(
        IngestionTask::drain_table(&contexts, "second-table")
            .await
            .is_ok()
    );
    assert_eq!(
        contexts[second_index].mutable_segment().unwrap().num_rows(),
        0
    );
    assert_eq!(contexts[second_index].stats.durable_offset(), 0);
    drop((first, second));
    runtime.shutdown().await.unwrap();
}

/// FLA-244 D3: when the table's seal lock is held (a `.load`, or another
/// partition sealing), the due partition pauses instead of growing past
/// `max_segment_bytes`; other tables keep flowing. It resumes and seals as soon
/// as the lock frees.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_due_partition_holds_while_the_seal_lock_is_busy_and_resumes_after() {
    use rdkafka::consumer::StreamConsumer;

    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = local_runtime(16 * 1024 * 1024);
    let first = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "held-topic",
        "held",
        &[0],
        None,
        false,
        false,
    );
    let second = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "flowing-topic",
        "flowing",
        &[0],
        None,
        false,
        false,
    );
    let mut contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
    let held_index = contexts
        .iter()
        .position(|ctx| ctx.config.table_name == "held")
        .unwrap();
    let flowing_index = contexts
        .iter()
        .position(|ctx| ctx.config.table_name == "flowing")
        .unwrap();
    let max_segment_bytes = 512 * 1024_u64;
    contexts[held_index].config.max_segment_bytes = max_segment_bytes;
    let last_record = || {
        format!(
            r#"{{"city":"{}","country":"US","population":1}}"#,
            "H".repeat(8 * 1024)
        )
    };
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", "unused:9092")
        .set("group.id", "seal-hold")
        .create()
        .unwrap();

    // The seal lock represents a `.load` or a sibling partition's seal.
    let seal = contexts[held_index]
        .table_provider
        .seal_lock()
        .lock_owned()
        .await;
    let mut offset = 0_i64;
    let mut stopped = vec![false; contexts.len()];
    while !contexts[held_index].seal_hold.load(Ordering::Acquire) {
        let payload = last_record();
        IngestionTask::process_record(&contexts[held_index], payload.as_bytes(), offset).unwrap();
        offset += 1;
        if IngestionTask::flush_due(&contexts[held_index]).unwrap() {
            let before = contexts[held_index]
                .mutable_segment()
                .unwrap()
                .estimated_bytes();
            let resumed =
                IngestionTask::service_partition(&contexts, held_index, &consumer, &mut stopped)
                    .await;
            assert!(!resumed, "a due partition must not serve while held");
            assert!(
                contexts[held_index].seal_hold.load(Ordering::Acquire),
                "the due partition holds for the busy seal lock"
            );
            let before_freeze = contexts[held_index]
                .mutable_segment()
                .unwrap()
                .estimated_bytes();
            assert_eq!(
                before, before_freeze,
                "a held partition does not append more rows"
            );
            assert!(
                before_freeze <= max_segment_bytes + 16 * 1024,
                "a held segment stays within its limit plus one record: {before_freeze} > {max_segment_bytes}"
            );
        }
        assert!(offset < 100_000, "the segment never became due");
    }

    // Another table keeps ingesting while the first is held.
    IngestionTask::process_record(
        &contexts[flowing_index],
        br#"{"city":"flowing","country":"US","population":1}"#,
        0,
    )
    .unwrap();
    assert_eq!(
        contexts[flowing_index]
            .mutable_segment()
            .unwrap()
            .num_rows(),
        1
    );

    drop(seal);
    let resumed =
        IngestionTask::service_partition(&contexts, held_index, &consumer, &mut stopped).await;
    assert!(resumed, "the partition resumes once its seal succeeds");
    assert!(!contexts[held_index].seal_hold.load(Ordering::Acquire));
    assert_eq!(
        contexts[held_index].mutable_segment().unwrap().num_rows(),
        0,
        "the held partition sealed on resume"
    );
    assert!(contexts[held_index].stats.durable_offset() >= 0);
    IngestionTask::process_record(&contexts[held_index], last_record().as_bytes(), offset).unwrap();
    assert_eq!(
        contexts[held_index].mutable_segment().unwrap().num_rows(),
        1
    );
    drop((first, second));
    runtime.shutdown().await.unwrap();
}

/// FLA-244: continuous ingest from one size-exact shared pool while reserving
/// queries run. `runtime.reserve_table` + `grow` are the exact calls the
/// production start path makes. The segment's own bytes stay inside its share
/// after every append, it seals on `max_segment_bytes`, and the reader never
/// fails or goes backwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn continuous_ingest_stays_in_its_share_and_reserving_queries_succeed() {
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::{SessionConfig, SessionContext};

    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let max_segment_bytes = 1024 * 1024_u64;
    let figure = 2 * usize::try_from(max_segment_bytes).unwrap() + super::NATIVE_QUEUE_KIB * 1024;
    let limit = figure + 32 * 1024 * 1024;
    let pool = Arc::new(crate::cache_memory_pool::SharedCacheMemoryPool::new(limit));
    let runtime = Arc::new(IngestionRuntime::new(
        Arc::clone(&pool) as Arc<dyn MemoryPool>
    ));
    let source = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "fixture",
        "continuous",
        &[0],
        None,
        false,
        false,
    );
    let mut contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
    contexts[0].config.max_segment_bytes = max_segment_bytes;
    let ctx = &contexts[0];
    let mut reservation = runtime.reserve_table(&ctx.config).unwrap();
    reservation.grow(1).unwrap();
    assert_eq!(pool.reserved(), figure);
    assert_eq!(pool.limit_bytes(), limit);

    let runtime_env = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()
        .unwrap();
    let query = SessionContext::new_with_config_rt(SessionConfig::new(), runtime_env);
    query
        .register_table(
            "continuous",
            Arc::clone(&source.provider) as Arc<dyn datafusion::catalog::TableProvider>,
        )
        .unwrap();

    let total = 200_000_i64;
    let countries = ["US", "GB", "DE", "FR", "IN", "BR", "JP", "CA"];
    let mut last_count = 0_i64;
    let mut seals = 0_usize;
    for offset in 0..total {
        let payload = format!(
            r#"{{"city":"{}","country":"{}","population":{offset}}}"#,
            countries[usize::try_from(offset).unwrap() % countries.len()],
            countries[usize::try_from(offset / 2).unwrap() % countries.len()]
        );
        let previous = ctx.mutable_segment().unwrap().estimated_bytes();
        IngestionTask::process_record(ctx, payload.as_bytes(), offset).unwrap();
        let stored = ctx.mutable_segment().unwrap().estimated_bytes();
        let added = stored.saturating_sub(previous);
        assert!(
            stored <= max_segment_bytes + added,
            "a segment may exceed max_segment_bytes by at most the appending record: {stored} > {max_segment_bytes} + {added}"
        );
        assert!(pool.reserved() <= limit);
        if offset % 10_000 == 0 {
            let batches = query
                .sql(
                    "SELECT country, COUNT(*) FROM continuous GROUP BY country \
                     ORDER BY COUNT(*) DESC",
                )
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let count: i64 = batches
                .iter()
                .map(|batch| {
                    batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::Int64Array>()
                        .unwrap()
                        .values()
                        .iter()
                        .sum::<i64>()
                })
                .sum();
            assert!(count >= last_count, "a reader must never go backwards");
            last_count = count;
        }
        if IngestionTask::flush_due(ctx).unwrap() {
            let sealed = ctx.mutable_segment().unwrap().estimated_bytes();
            assert!(
                sealed >= max_segment_bytes,
                "a segment seals only once it reaches max_segment_bytes: {sealed}"
            );
            IngestionTask::flush_segment(ctx).await.unwrap();
            seals += 1;
            assert_eq!(ctx.mutable_segment().unwrap().num_rows(), 0);
            assert_eq!(ctx.mutable_segment().unwrap().estimated_bytes(), 0);
        }
    }
    if ctx.mutable_segment().unwrap().num_rows() > 0 {
        IngestionTask::flush_segment(ctx).await.unwrap();
        seals += 1;
    }
    assert!(seals >= 2, "the run must seal more than once");
    let batches = query
        .sql("SELECT COUNT(*) FROM continuous")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(count, total, "every ingested row is queryable");
    assert!(pool.reserved() <= limit);
    assert!(
        pool.peak_reserved_bytes() > figure,
        "the queries must actually reserve from the same pool: peak {} vs ingest figure {figure}",
        pool.peak_reserved_bytes()
    );
    drop(reservation);
    assert_eq!(pool.reserved(), 0, "stopping releases the reservation");
    runtime.shutdown().await.unwrap();
}

/// FLA-244 major 2: a main-queue record already taken from the consumer is
/// ingested for a held partition, at most one over the limit, and the hold
/// stays while the seal lock is busy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_main_queue_record_taken_for_a_held_partition_is_ingested_once() {
    use rdkafka::consumer::StreamConsumer;

    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = local_runtime(8 * 1024 * 1024);
    let source = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "held-main",
        "held-main",
        &[0],
        None,
        false,
        false,
    );
    let mut contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
    contexts[0].config.max_segment_bytes = 512 * 1024;
    contexts[0].seal_hold.store(true, Ordering::Release);
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", "unused:9092")
        .set("group.id", "held-main")
        .create()
        .unwrap();
    let mut stopped = vec![false];
    let payload = format!(
        r#"{{"city":"{}","country":"US","population":1}}"#,
        "M".repeat(8 * 1024)
    );
    // One taken record is delivered to the held partition.
    super::IngestionTask::process_main_record(
        &contexts,
        0,
        &consumer,
        &mut stopped,
        payload.as_bytes(),
        0,
    )
    .await;
    assert_eq!(
        contexts[0].mutable_segment().unwrap().num_rows(),
        1,
        "the taken main-queue record is ingested exactly once"
    );
    assert_eq!(contexts[0].stats.rows_ingested(), 1);
    assert!(
        contexts[0].seal_hold.load(Ordering::Acquire),
        "a busy seal lock keeps the partition held after the one record"
    );
    drop(source);
    runtime.shutdown().await.unwrap();
}

/// FLA-244 round-4 minor 3: a main-queue record that makes the segment due while
/// the seal lock is busy takes the `Ok(false)` branch and sets the hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_main_queue_record_that_makes_the_segment_due_while_held_sets_the_hold() {
    use rdkafka::consumer::StreamConsumer;

    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = local_runtime(8 * 1024 * 1024);
    let source = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "held-due",
        "held-due",
        &[0],
        None,
        false,
        false,
    );
    let mut contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
    let max_segment_bytes = 512 * 1024_u64;
    contexts[0].config.max_segment_bytes = max_segment_bytes;
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", "unused:9092")
        .set("group.id", "held-due")
        .create()
        .unwrap();
    // A distinct city per row grows the dictionary, so the measure tracks rows.
    let payload = |offset: i64| {
        format!(
            r#"{{"city":"{}-{offset}","country":"US","population":1}}"#,
            "D".repeat(8 * 1024)
        )
    };

    // Fill to just under the limit, then stop before this segment is due.
    let mut offset = 0_i64;
    while contexts[0].mutable_segment().unwrap().estimated_bytes() < max_segment_bytes - 8 * 1024 {
        IngestionTask::process_record(&contexts[0], payload(offset).as_bytes(), offset).unwrap();
        offset += 1;
    }
    assert!(!IngestionTask::flush_due(&contexts[0]).unwrap());
    let before = contexts[0].mutable_segment().unwrap().estimated_bytes();

    // The seal lock is busy (a `.load` or a sibling partition's seal) and the
    // partition is not held yet. One taken main-queue record makes it due.
    let seal = contexts[0].table_provider.seal_lock().lock_owned().await;
    let mut stopped = vec![false];
    let delivered = payload(offset);
    super::IngestionTask::process_main_record(
        &contexts,
        0,
        &consumer,
        &mut stopped,
        delivered.as_bytes(),
        offset,
    )
    .await;
    offset += 1;

    assert!(
        contexts[0].seal_hold.load(Ordering::Acquire),
        "a busy seal lock sets the hold when the taken record makes the segment due"
    );
    assert_eq!(
        contexts[0].stats.rows_ingested(),
        u64::try_from(offset).unwrap(),
        "the taken record is ingested exactly once"
    );
    assert_eq!(
        contexts[0].mutable_segment().unwrap().num_rows(),
        usize::try_from(offset).unwrap()
    );
    let after = contexts[0].mutable_segment().unwrap().estimated_bytes();
    assert!(after > before, "the taken record was appended");
    assert!(
        after <= max_segment_bytes + 16 * 1024,
        "the held segment stays within its limit plus one record: {after} > {max_segment_bytes}"
    );
    assert!(!stopped[0], "the hold is not a stop");
    drop(seal);
    drop(source);
    runtime.shutdown().await.unwrap();
}

/// FLA-244 major 3: a held partition whose seal fails stops the table like the
/// unheld path, instead of retrying every sweep on the shared dispatcher.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_partition_whose_seal_fails_stops_the_table() {
    use rdkafka::consumer::StreamConsumer;

    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = local_runtime(8 * 1024 * 1024);
    let source = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "held-fail",
        "held-fail",
        &[0],
        None,
        false,
        false,
    );
    let mut contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
    contexts[0].config.max_segment_bytes = 512 * 1024;
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", "unused:9092")
        .set("group.id", "held-fail")
        .create()
        .unwrap();
    let seal = contexts[0].table_provider.seal_lock().lock_owned().await;
    let mut stopped = vec![false];
    let mut offset = 0_i64;
    while !contexts[0].seal_hold.load(Ordering::Acquire) {
        let payload = format!(
            r#"{{"city":"{}","country":"US","population":1}}"#,
            "F".repeat(8 * 1024)
        );
        super::IngestionTask::process_record(&contexts[0], payload.as_bytes(), offset).unwrap();
        offset += 1;
        if super::IngestionTask::flush_due(&contexts[0]).unwrap() {
            assert!(
                !super::IngestionTask::service_partition(&contexts, 0, &consumer, &mut stopped)
                    .await
            );
        }
        assert!(offset < 100_000);
    }
    drop(seal);
    contexts[0].fail_point.store(4, Ordering::Release);
    assert!(!super::IngestionTask::service_partition(&contexts, 0, &consumer, &mut stopped).await);
    assert!(
        contexts[0].stats.flush_failed(),
        "a failed held seal stops the table"
    );
    assert!(stopped[0]);
    contexts[0].fail_point.store(0, Ordering::Release);
    drop(source);
    runtime.shutdown().await.unwrap();
}
