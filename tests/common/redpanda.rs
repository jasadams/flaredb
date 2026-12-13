//! One private Redpanda broker per test binary, for the tests that ingest from
//! real Kafka (`kafka_ingest_e2e`, `kafka_ingest_stop_e2e`).
//!
//! Include it with `#[path = "common/redpanda.rs"] mod redpanda;` from the test
//! that needs it, **not** from `tests/common/mod.rs`, which every non-container
//! test crate compiles and which must not pull `testcontainers` in.
//!
//! The broker starts once, on the first call to [`brokers`], on a thread that owns
//! its own runtime for the life of the process: every `#[tokio::test]` has a
//! runtime of its own, and the container's Docker client must outlive the first.
//! Each test uses its own topics, so tests do not see each other's records. The
//! container is removed by testcontainers' reaper when the test process ends.

use std::sync::OnceLock;
use std::time::Duration;

use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::producer::{FutureProducer, FutureRecord};
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{GenericImage, ImageExt};

static BROKER: OnceLock<String> = OnceLock::new();

/// The bootstrap address of the shared broker, starting it on first use. It
/// accepts messages up to 128 MiB.
pub fn brokers() -> &'static str {
    BROKER.get_or_init(|| {
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::Builder::new()
            .name("redpanda-owner".to_owned())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(1)
                    .enable_all()
                    .build()
                    .expect("redpanda owner runtime");
                runtime.block_on(async move {
                    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("free port");
                    let port = listener.local_addr().expect("local addr").port();
                    drop(listener);
                    let container = GenericImage::new("docker.io/redpandadata/redpanda", "v24.3.7")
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
                        .expect("start the isolated Redpanda broker");
                    sender
                        .send(format!("127.0.0.1:{port}"))
                        .expect("report the broker address");
                    // Keep the container and this runtime alive until the process exits.
                    let _container = container;
                    std::future::pending::<()>().await;
                });
            })
            .expect("spawn the Redpanda owner thread");
        receiver
            .recv_timeout(Duration::from_secs(180))
            .expect("Redpanda did not start")
    })
}

/// Create `topic` with `partitions` partitions.
pub async fn create_topic(topic: &str, partitions: i32) {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("admin client");
    admin
        .create_topics(
            &[NewTopic::new(topic, partitions, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .expect("create topic");
}

/// A producer for the shared broker.
pub fn producer() -> FutureProducer {
    ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("message.max.bytes", "134217728")
        .set("queue.buffering.max.messages", "1000000")
        .create()
        .expect("producer")
}

/// Send one record and return its offset.
pub async fn send(producer: &FutureProducer, topic: &str, partition: i32, payload: &str) -> i64 {
    let delivery = producer
        .send(
            FutureRecord::to(topic)
                .partition(partition)
                .key("k")
                .payload(payload),
            Duration::from_secs(30),
        )
        .await
        .map_err(|(error, _)| error)
        .expect("produce a record");
    delivery.offset
}

/// Send `payloads` to `partition` of `topic` without waiting for each delivery
/// in turn: the records are queued in chunks and every delivery is awaited.
pub async fn send_all(producer: &FutureProducer, topic: &str, partition: i32, payloads: &[String]) {
    for chunk in payloads.chunks(10_000) {
        let deliveries: Vec<_> = chunk
            .iter()
            .map(|payload| {
                producer
                    .send_result(
                        FutureRecord::to(topic)
                            .partition(partition)
                            .key("k")
                            .payload(payload),
                    )
                    .map_err(|(error, _)| error)
                    .expect("queue a record")
            })
            .collect();
        for delivery in deliveries {
            delivery
                .await
                .expect("delivery channel")
                .map_err(|(error, _)| error)
                .expect("deliver a record");
        }
    }
}
