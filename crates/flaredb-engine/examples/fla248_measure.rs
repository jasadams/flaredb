//! FLA-248 measurement harness: the reproducible source of the numbers in
//! `src/ingestion/read_ahead.rs`.
//!
//! Measures the RSS a bare librdkafka consumer holds for a fixed backlog under
//! the limits `KafkaReadAhead::settings` derives from a read-ahead, and produces
//! the message shapes.
//!
//! Produce a shape:
//!   cargo run --example fla248_measure -- produce <brokers> <topic> <shape> <count>
//! Measure one consumer:
//!   cargo run --example fla248_measure -- measure <brokers> <topic> <read-ahead-bytes>
//!
//! `shape` is one of `tiny`, `large-key`, `compressed`.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, ResourceSpecifier, TopicReplication};
use rdkafka::client::{ClientContext, DefaultClientContext};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext, Rebalance};
use rdkafka::message::{DeliveryResult, Message};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer, ProducerContext};
use rdkafka::statistics::Statistics;
use rdkafka::{Offset, TopicPartitionList};

#[derive(Default)]
struct Counters {
    delivered: std::sync::atomic::AtomicU64,
    errors: std::sync::atomic::AtomicU64,
}

#[derive(Clone, Default)]
struct ProducerStatsContext {
    counters: Arc<Counters>,
}

impl ClientContext for ProducerStatsContext {}
impl ProducerContext for ProducerStatsContext {
    type DeliveryOpaque = ();

    fn delivery(&self, result: &DeliveryResult<'_>, _opaque: Self::DeliveryOpaque) {
        use std::sync::atomic::Ordering;
        match result {
            Ok(_) => {
                self.counters.delivered.fetch_add(1, Ordering::Relaxed);
            }
            Err((error, message)) => {
                self.counters.errors.fetch_add(1, Ordering::Relaxed);
                let payload_len = message.payload().map_or(0, <[u8]>::len);
                eprintln!("delivery failed (payload {payload_len} B): {error}");
            }
        }
    }
}

#[derive(Clone, Default)]
struct StatsContext {
    latest: Arc<Mutex<(i64, u64, u64, u64, u64)>>,
}

impl ClientContext for StatsContext {
    fn stats(&self, statistics: Statistics) {
        let partition = statistics
            .topics
            .values()
            .flat_map(|topic| topic.partitions.values())
            .next();
        let (fetchq_cnt, fetchq_size, rxmsgs) = partition.map_or((0, 0, 0), |partition| {
            (
                partition.fetchq_cnt,
                partition.fetchq_size,
                partition.rxmsgs,
            )
        });
        if let Ok(mut latest) = self.latest.lock() {
            *latest = (
                fetchq_cnt,
                fetchq_size,
                rxmsgs,
                statistics.msg_cnt,
                statistics.msg_size,
            );
        }
    }
}

impl ConsumerContext for StatsContext {
    fn pre_rebalance(&self, _consumer: &BaseConsumer<Self>, _rebalance: &Rebalance<'_>) {}
    fn post_rebalance(&self, _consumer: &BaseConsumer<Self>, _rebalance: &Rebalance<'_>) {}
    fn commit_callback(
        &self,
        _result: rdkafka::error::KafkaResult<()>,
        _offsets: &TopicPartitionList,
    ) {
    }
}

fn rss_kib() -> u64 {
    let pid = std::process::id().to_string();
    let output = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .expect("ps");
    String::from_utf8_lossy(&output.stdout)
        .trim()
        .parse()
        .expect("rss")
}

/// The consumer limits of `read_ahead` from the production mapping, plus the
/// measurement-only extras: statistics, and `FLA248_*` environment overrides
/// that replace one derived limit to try another.
fn offsets(read_ahead: usize) -> Vec<(&'static str, String)> {
    let mut settings: Vec<(&'static str, String)> =
        flaredb_engine::ingestion::read_ahead::KafkaReadAhead::new(read_ahead)
            .expect("read-ahead in the accepted range")
            .settings()
            .into();
    let mut replace = |key: &'static str, variable: &str| {
        if let Ok(value) = std::env::var(variable) {
            settings.retain(|(existing, _)| *existing != key);
            settings.push((key, value));
        }
    };
    replace("queued.min.messages", "FLA248_MIN");
    replace("fetch.max.bytes", "FLA248_FETCH");
    replace("fetch.message.max.bytes", "FLA248_FETCH");
    replace("message.max.bytes", "FLA248_FETCH");
    settings.push(("statistics.interval.ms", "250".to_owned()));
    if let Ok(receive) = std::env::var("FLA248_RECEIVE") {
        settings.push(("receive.message.max.bytes", receive));
    }
    settings
}

fn measure(brokers: &str, topic: &str, read_ahead: usize) -> anyhow::Result<()> {
    let before = rss_kib();
    let context = StatsContext::default();
    let mut config = ClientConfig::new();
    for (key, value) in offsets(read_ahead) {
        config.set(key, value);
    }
    let consumer: BaseConsumer<StatsContext> = config
        .set("bootstrap.servers", brokers)
        .set("group.id", format!("fla248-measure-{read_ahead}"))
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .set("allow.auto.create.topics", "false")
        .set("fetch.wait.max.ms", "100")
        .create_with_context(context.clone())?;
    let consumer = Arc::new(consumer);
    let after_client = rss_kib();
    let mut assignment = TopicPartitionList::new();
    assignment.add_partition_offset(topic, 0, Offset::Beginning)?;
    consumer.assign(&assignment)?;
    // FlareDB's shape: a split partition queue holds the messages and the app
    // never serves it; the main queue is served only for statistics.
    let _partition_queue = consumer
        .split_partition_queue(topic, 0)
        .expect("partition queue");

    // Let the queue fill and stop. The app never serves the partition queue.
    let mut last = (0i64, 0u64, 0u64, 0u64, 0u64);
    let mut stable = 0;
    let started = Instant::now();
    let mut peak = rss_kib();
    while started.elapsed() < Duration::from_secs(20) {
        std::thread::sleep(Duration::from_millis(250));
        // Serve the main queue so librdkafka emits statistics; messages are in
        // the split partition queue and are not returned here.
        let _ = consumer.poll(Duration::from_millis(0));
        let now = *context.latest.lock().expect("stats");
        let rss = rss_kib();
        peak = peak.max(rss);
        if now == last && now.0 > 0 {
            stable += 1;
            if stable >= 6 {
                break;
            }
        } else {
            stable = 0;
        }
        last = now;
    }
    let after = rss_kib();
    println!(
        "read_ahead={read_ahead} before={before}KiB client={after_client}KiB filled={after}KiB peak={peak}KiB fetchq_cnt={} fetchq_size={} rxmsgs={} msg_cnt={} msg_size={} delta_client={}KiB delta_filled={}KiB",
        last.0,
        last.1,
        last.2,
        last.3,
        last.4,
        after_client.saturating_sub(before),
        after.saturating_sub(before)
    );
    Ok(())
}

fn payload(shape: &str, index: usize) -> (Vec<u8>, Vec<u8>) {
    match shape {
        "tiny" | "tiny-compressed" => {
            let body = format!(
                "{{\"city\":\"city{index:060}\",\"country\":\"US\",\"population\":{index}}}"
            );
            (b"k".to_vec(), body.into_bytes())
        }
        "large-key" => {
            let key_bytes: usize = std::env::var("FLA248_KEY_BYTES")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(900 * 1024);
            let filler = (0..key_bytes)
                .map(|i| char::from(b'a' + u8::try_from((i + index) % 26).unwrap()))
                .collect::<String>();
            (
                filler.into_bytes(),
                format!("{{\"city\":\"k{index}\",\"country\":\"US\",\"population\":1}}")
                    .into_bytes(),
            )
        }
        "zeros" => (Vec::new(), vec![b'0'; 1024]),
        "compressed" => {
            let alphabet = b"abcdefghijklmnopqrstuvwxyz0123456789";
            let mut body = String::with_capacity(4096);
            body.push_str("{\"city\":\"");
            let mut state = u64::try_from(index)
                .unwrap()
                .wrapping_mul(6364136223846793005);
            for _ in 0..4000 {
                state = state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                body.push(char::from(
                    alphabet[(state >> 33) as usize % alphabet.len()],
                ));
            }
            body.push_str("\",\"country\":\"US\",\"population\":1}");
            (Vec::new(), body.into_bytes())
        }
        other => panic!("unknown shape {other}"),
    }
}

fn produce(brokers: &str, topic: &str, shape: &str, count: usize) -> anyhow::Result<()> {
    let compression = if matches!(shape, "compressed" | "tiny-compressed" | "zeros") {
        "gzip"
    } else {
        "none"
    };
    let batch_size = std::env::var("FLA248_BATCH_SIZE").unwrap_or_else(|_| match shape {
        "compressed" => "4194304".to_owned(),
        "tiny-compressed" => "1048576".to_owned(),
        "zeros" => "67108864".to_owned(),
        _ => "524288".to_owned(),
    });
    let counters = Arc::new(Counters::default());
    let producer: BaseProducer<ProducerStatsContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("compression.type", compression)
        .set("batch.size", &batch_size)
        .set("linger.ms", "100")
        .set("message.max.bytes", "100000000")
        .set("queue.buffering.max.messages", "1000000")
        .set("message.timeout.ms", "120000")
        .create_with_context(ProducerStatsContext {
            counters: Arc::clone(&counters),
        })?;
    let started = Instant::now();
    for index in 0..count {
        let (key, value) = payload(shape, index);
        let mut record = BaseRecord::<[u8], [u8], ()>::to(topic)
            .partition(0)
            .payload(&value);
        if !key.is_empty() {
            record = record.key(&key);
        }
        producer.send(record).map_err(|(error, _)| error)?;
        if index % 64 == 0 {
            producer.poll(Duration::from_millis(0));
        }
    }
    producer.flush(Duration::from_secs(180))?;
    use std::sync::atomic::Ordering;
    println!(
        "produced shape={shape} count={count} delivered={} errors={} in {:?}",
        counters.delivered.load(Ordering::Relaxed),
        counters.errors.load(Ordering::Relaxed),
        started.elapsed()
    );
    Ok(())
}

fn create_topic(
    brokers: &str,
    topic: &str,
    max_message_bytes: &str,
    extra: &[String],
) -> anyhow::Result<()> {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()?;
    let mut topic = NewTopic::new(topic, 1, TopicReplication::Fixed(1))
        .set("max.message.bytes", max_message_bytes);
    for pair in extra {
        let (key, value) = pair.split_once('=').expect("key=value");
        topic = topic.set(key, value);
    }
    let results = futures::executor::block_on(admin.create_topics(
        [&topic],
        &AdminOptions::new().request_timeout(Some(Duration::from_secs(30))),
    ))?;
    for result in results {
        println!("create: {result:?}");
    }
    Ok(())
}

fn describe(brokers: &str, topic: &str) -> anyhow::Result<()> {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()?;
    let resources = futures::executor::block_on(admin.describe_configs(
        [&ResourceSpecifier::Topic(topic)],
        &AdminOptions::new().request_timeout(Some(Duration::from_secs(10))),
    ))?;
    for resource in resources {
        let resource = resource.map_err(|code| anyhow::anyhow!("describe: {code}"))?;
        let entries = resource.entry_map();
        println!(
            "topic={topic} max.message.bytes={:?}",
            entries
                .get("max.message.bytes")
                .and_then(|entry| entry.value.clone())
        );
    }
    Ok(())
}

fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("create-topic") => create_topic(&args[2], &args[3], &args[4], &args[5..]),
        Some("config") => describe(&args[2], &args[3]),
        Some("mockconfig") => {
            let mock = rdkafka::mocking::MockCluster::new(1)?;
            mock.create_topic("mock-topic", 1, 1)?;
            describe(&mock.bootstrap_servers(), "mock-topic")
        }
        Some("produce") => produce(
            &args[2],
            &args[3],
            &args[4],
            args[5].parse().expect("count"),
        ),
        Some("measure") => measure(&args[2], &args[3], args[4].parse().expect("read ahead")),
        _ => {
            eprintln!(
                "usage: produce <brokers> <topic> <shape> <count> | measure <brokers> <topic> <read-ahead-bytes>"
            );
            Ok(())
        }
    }
}
