//! A private Redpanda broker for the tests that ingest from real Kafka
//! (`kafka_ingest_e2e`).
//!
//! The server's tests include this file too, by path.
//!
//! Each test starts its own broker and owns it: dropping it removes the container.
//! At most two run at once in a test binary (see [`Broker`]).

#![allow(dead_code, reason = "the server's tests use part of this file")]

use std::time::Duration;

use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewPartitions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::producer::{FutureProducer, FutureRecord};
use testcontainers::core::{CmdWaitFor, ContainerPort, ExecCommand, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

/// How many brokers one test binary runs at once. Each is a 512 MiB container and
/// the container VM's asynchronous-I/O budget is shared by every test process on
/// the machine, so tests wait for a slot instead of starting a broker each.
static SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);

/// A private broker, removed when this value is dropped. It accepts messages up
/// to 128 MiB.
pub struct Broker {
    brokers: String,
    container: ContainerAsync<GenericImage>,
    _slot: tokio::sync::SemaphorePermit<'static>,
}

impl Broker {
    pub async fn start() -> Self {
        let slot = SLOTS.acquire().await.expect("broker slots");
        // The broker advertises the host port it is published on, so the port is
        // picked first; another process may take it before the container binds it,
        // in which case a new one is picked.
        let mut attempts = 0;
        let (container, port) = loop {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("free port");
            let port = listener.local_addr().expect("local addr").port();
            drop(listener);
            let started = GenericImage::new("docker.io/redpandadata/redpanda", "v24.3.7")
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
                    "--kafka-addr=external://0.0.0.0:9092,internal://0.0.0.0:9093"
                        .to_owned(),
                    format!(
                        "--advertise-kafka-addr=external://127.0.0.1:{port},internal://127.0.0.1:9093"
                    ),
                    "--set".to_owned(),
                    "redpanda.kafka_batch_max_bytes=134217728".to_owned(),
                ])
                .start()
                .await;
            match started {
                Ok(container) => break (container, port),
                Err(error)
                    if attempts < 5 && error.to_string().contains("address already in use") =>
                {
                    attempts += 1;
                }
                Err(error) => panic!("start the isolated Redpanda broker: {error}"),
            }
        };
        Self {
            brokers: format!("127.0.0.1:{port}"),
            container,
            _slot: slot,
        }
    }

    /// The bootstrap address.
    pub fn brokers(&self) -> &str {
        &self.brokers
    }

    /// Take the broker down, keeping its topics and records.
    pub async fn stop(&self) {
        self.container.stop().await.expect("stop the broker");
    }

    /// Bring a stopped broker back at the same address.
    pub async fn restart(&self) {
        self.container.start().await.expect("restart the broker");
    }

    /// Delete `topic`.
    pub async fn delete_topic(&self, topic: &str) {
        let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .create()
            .expect("admin client");
        admin
            .delete_topics(&[topic], &AdminOptions::new())
            .await
            .expect("delete topic")[0]
            .as_ref()
            .expect("delete topic");
    }

    /// Create `topic` with `partitions` partitions.
    pub async fn create_topic(&self, topic: &str, partitions: i32) {
        let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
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

    /// Delete `topic` and create it again, empty, as an operator would.
    pub async fn recreate_topic(&self, topic: &str, partitions: i32) {
        let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .create()
            .expect("admin client");
        admin
            .delete_topics(&[topic], &AdminOptions::new())
            .await
            .expect("delete topic")[0]
            .as_ref()
            .expect("delete topic");
        // The deletion is applied after it is acknowledged.
        let started = std::time::Instant::now();
        loop {
            let created = admin
                .create_topics(
                    &[NewTopic::new(topic, partitions, TopicReplication::Fixed(1))],
                    &AdminOptions::new(),
                )
                .await
                .expect("create topic");
            if created[0].is_ok() {
                return;
            }
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "could not create '{topic}' again: {created:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Give `topic` more partitions, `total` in all.
    pub async fn add_partitions(&self, topic: &str, total: usize) {
        let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .create()
            .expect("admin client");
        admin
            .create_partitions(&[NewPartitions::new(topic, total)], &AdminOptions::new())
            .await
            .expect("add partitions")[0]
            .as_ref()
            .expect("add partitions");
    }

    /// A producer for this broker.
    pub fn producer(&self) -> FutureProducer {
        ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .set("message.max.bytes", "134217728")
            .set("queue.buffering.max.messages", "1000000")
            .create()
            .expect("producer")
    }

    /// Run a shell command in the broker container and return its stdout.
    async fn exec(&self, script: &str) -> Vec<u8> {
        let mut result = self
            .container
            .exec(
                ExecCommand::new(["sh", "-c", script])
                    .with_cmd_ready_condition(CmdWaitFor::exit_code(0)),
            )
            .await
            .unwrap_or_else(|error| panic!("broker command `{script}` failed: {error}"));
        result.stdout_to_vec().await.expect("broker command stdout")
    }

    /// Produce `payloads` to `partition` of `topic` in one batch with `rpk`,
    /// using `compression` (`none`, `lz4`, `zstd`, ...). The broker's internal
    /// listener is used so the client runs inside its container, independent
    /// of the FlareDB client's enabled codecs.
    pub async fn produce_with_rpk(
        &self,
        topic: &str,
        partition: i32,
        compression: &str,
        payloads: &[String],
    ) {
        let script = format!(
            "printf '%s\\n' \"$@\" | rpk topic produce {topic} -p {partition} -z {compression} \
             --brokers 127.0.0.1:9093 >/dev/null"
        );
        let mut result = self
            .container
            .exec(
                ExecCommand::new(
                    ["sh", "-c", &script, "sh"]
                        .into_iter()
                        .map(str::to_owned)
                        .chain(payloads.iter().cloned()),
                )
                .with_cmd_ready_condition(CmdWaitFor::exit_code(0)),
            )
            .await
            .unwrap_or_else(|error| panic!("rpk produce with {compression} failed: {error}"));
        result.stdout_to_vec().await.expect("rpk produce stdout");
    }

    /// The start of `topic`'s partition log file from inside the broker.
    pub async fn topic_log(&self, topic: &str) -> Vec<u8> {
        let script = format!(
            "head -c 1048576 $(find /var/lib/redpanda/data/kafka/{topic} -name '*.log' -print -quit)"
        );
        self.exec(&script).await
    }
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
