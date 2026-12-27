//! A partition's Kafka read-ahead: the setting and the librdkafka limits derived
//! from it.
//!
//! `FlareDB` never reads blindly off a topic. librdkafka may hold only a small,
//! fixed read-ahead per partition ([`KafkaReadAhead`]), and more is fetched only
//! when the ingestion lane takes what it already has. When the lane is slow (for
//! example while a segment seals) the queue and read-ahead fill and fetching
//! stops by itself; the messages wait in Kafka. Nothing checks or throttles at
//! run time.
//!
//! The client's memory is not part of the ingestion reservation (which covers
//! the segment); it lives in the headroom `--memory-limit` leaves outside the
//! pool. The measurements below are what a partition's Kafka client typically
//! holds at a given read-ahead, so an operator can size that headroom.
//!
//! # Measurements
//!
//! Measured 2026-12-14 against a local Redpanda v24.3.7 and Apache Kafka 4.1.0
//! (one partition) with a bare `rdkafka` consumer using these settings, a fixed
//! backlog and a split partition queue nothing drained. Memory is the RSS delta
//! of the consumer process from before the client was created to the queue
//! holding steady (`fetchq_cnt`/`fetchq_size` unchanged for 1.5 s), so it is
//! what librdkafka holds, not value bytes. The harness is
//! `examples/fla248_measure.rs`.
//!
//! | Shape | Setting | Topic `max.message.bytes` | Queue held | Measured |
//! |---|---|---|---|---|
//! | ~100 B JSON values | 4 MiB | 1 MiB | 13,197 messages, 1.4 MB values | 9.1 MiB |
//! | 100 KB keys, 50 B values (1,500 in the topic) | 4 MiB | 1 MiB | all 1,500 (150 MB of keys; `queued.min.messages` is 7,109) | 95 MiB |
//! | 100 KB keys, 50 B values | 256 KiB | 1 MiB | 445 (= `queued.min.messages`), 19.9 KB of values | peak 58 MB |
//! | 300 KB keys, 50 B values | 256 KiB | 1 MiB | 444 (= `queued.min.messages`), 19.9 KB of values | peak 148 MB |
//! | gzip batches, 4 KB values, 2.8 MB wire | 4 MiB | 4 MiB | 1,035 messages, 4.2 MB | 10.7 MiB |
//! | gzip batches, 4 KB values, ~0.7 MB wire | 4 MiB | 1 MiB | 516 messages, 2.1 MB | 7.0 MiB |
//! | adversarial gzip (1 KB zeros, 4 MiB producer batch) | 256 KiB | 1 MiB | 16,224 messages, 16.6 MB values | 25.3 MiB |
//!
//! The consumer held about 1 KiB of native memory per queued message beyond its
//! value (the fetch op, the message's share of its response buffer and framing,
//! and the key). **Keys are not limited by `queued.max.messages.kbytes`**:
//! librdkafka counts value bytes only (`rdkafka_op.c:848`, `rdkafka_queue.h:408`),
//! so with tiny values the byte limit never fills and the queue stops at
//! `queued.min.messages`, which is the only limit on keys. The steady RSS of the
//! large-key rows is not reliable on macOS (the OS compresses the idle pages), so
//! those rows give the peak RSS and the queued message count from librdkafka's own
//! statistics: 445 messages queued at a 256 KiB read-ahead with value bytes of
//! 19.9 KB, and a peak that follows `queued.min.messages × key size`.
//! A partition therefore holds at most about
//! `queued.min.messages × (key + value + ~1 KiB)`, with
//! `queued.min.messages = read-ahead / 590`: 7,109 messages at the 4 MiB default,
//! so a topic whose keys are 900 KB could queue about 6.4 GB per partition. No cap
//! is added; librdkafka's own default (100,000 messages) is larger.
//!
//! # Compressed batches
//!
//! The topic's `max.message.bytes` bounds a batch *on the wire*, but librdkafka
//! decompresses a batch whole before the queue limit is checked, and its memory
//! is whatever the batch decompresses to:
//!
//! - gzip: `rdgz.c` inflates in two passes and `malloc`s the full decompressed
//!   length (`rdkafka_msgset_reader.c` calls `rd_gz_decompress`). No cap.
//! - snappy: `rdkafka_msgset_reader.c` allocates the declared uncompressed
//!   length. No cap.
//! - lz4: `rdkafka_lz4.c` starts from min(inlen * 4, message.max.bytes) and grows
//!   the output buffer with `rd_realloc` without a cap.
//! - zstd: `rdkafka_zstd.c` refuses a frame whose output exceeds
//!   `receive.message.max.bytes` (the batch is dropped with
//!   `__BAD_COMPRESSION`); no other codec is capped.
//!
//! Both brokers accepted a gzip batch that compressed ~184x under a 1 MiB
//! `max.message.bytes` and decompressed to 8-16x that bound; a consumer with a
//! 64 KiB fetch and a 1 MiB receive limit queued the whole decompressed batch.
//! A producer can therefore make one compressed batch much larger than the
//! read-ahead. That memory is outside the pool and is what the headroom is for.

use anyhow::{Context, Result};

/// Default read-ahead per partition: a few MiB, enough to keep one ingest lane
/// fed at the FLA-214 measured rate without holding a topic's backlog.
pub const DEFAULT_KAFKA_READ_AHEAD_BYTES: usize = 4 * 1024 * 1024;

/// Smallest accepted read-ahead. FLA-236 admitted 256 KiB per partition before
/// this setting existed; below it the derived fetch response and message count
/// are too small to keep an ingest lane fed.
pub const MIN_KAFKA_READ_AHEAD_BYTES: usize = 256 * 1024;

/// Largest accepted read-ahead. Larger values multiply the client's buffers and
/// the headroom they need, and nothing measured needs more.
pub const MAX_KAFKA_READ_AHEAD_BYTES: usize = 1024 * 1024 * 1024;

/// The fetch response is a quarter of the read-ahead: FLA-214's 24 KiB response
/// against its 47 KiB queue was about half, and a smaller response keeps the
/// messages one response can add (and the batch it may overshoot by) bounded.
const FETCH_DIVISOR: usize = 4;

/// Record size that turns the read-ahead byte setting into a message count.
/// FLA-214's 47,000 value bytes held 80 messages of the ~590 B FLA-200 events;
/// the same ratio at a few MiB keeps a lane fed at the measured rate.
const READ_AHEAD_RECORD_BYTES: usize = 590;

/// A partition's Kafka read-ahead and the librdkafka limits derived from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KafkaReadAhead {
    bytes: usize,
    queued_min_messages: usize,
}

impl KafkaReadAhead {
    /// Derive one partition's librdkafka limits from `bytes`.
    ///
    /// # Errors
    /// `bytes` is outside [`MIN_KAFKA_READ_AHEAD_BYTES`]..
    /// [`MAX_KAFKA_READ_AHEAD_BYTES`].
    pub fn new(bytes: usize) -> Result<Self> {
        anyhow::ensure!(
            (MIN_KAFKA_READ_AHEAD_BYTES..=MAX_KAFKA_READ_AHEAD_BYTES).contains(&bytes),
            "kafka read-ahead {bytes} bytes is outside {MIN_KAFKA_READ_AHEAD_BYTES}..={MAX_KAFKA_READ_AHEAD_BYTES} bytes"
        );
        Ok(Self {
            bytes,
            queued_min_messages: (bytes / READ_AHEAD_RECORD_BYTES).max(1),
        })
    }

    /// The read-ahead a table uses: its explicit per-table setting, else the
    /// node's.
    ///
    /// # Errors
    /// The resolved value is outside the accepted range.
    pub fn for_table(table_override_bytes: Option<u64>, node_default_bytes: usize) -> Result<Self> {
        let bytes = table_override_bytes.map_or(Ok(node_default_bytes), |override_bytes| {
            usize::try_from(override_bytes).context("table kafka read-ahead exceeds usize")
        })?;
        Self::new(bytes)
    }

    /// The read-ahead setting, in bytes per partition.
    pub const fn bytes(&self) -> usize {
        self.bytes
    }

    /// The librdkafka configuration this read-ahead maps onto.
    ///
    /// `queued.max.messages.kbytes` is per partition because `FlareDB` splits
    /// one partition queue per source, and it counts value bytes only.
    /// `queued.min.messages` is the read-ahead in records of the FLA-200 event
    /// size: it keeps the queue from draining before the next fetch and it caps
    /// the message count, so it is the only limit on keys. The fetch limits are
    /// the response size. `message.max.bytes` only satisfies librdkafka's requirement that
    /// `fetch.max.bytes` is at least it. `fetch.queue.backoff.ms` is 1 so a full
    /// queue does not wait out librdkafka's 1000 ms default (FLA-214).
    pub fn settings(&self) -> [(&'static str, String); 6] {
        let fetch_bytes = (self.bytes / FETCH_DIVISOR).to_string();
        [
            ("queued.min.messages", self.queued_min_messages.to_string()),
            (
                "queued.max.messages.kbytes",
                (self.bytes / 1000).to_string(),
            ),
            ("fetch.queue.backoff.ms", "1".to_owned()),
            ("fetch.message.max.bytes", fetch_bytes.clone()),
            ("fetch.max.bytes", fetch_bytes.clone()),
            ("message.max.bytes", fetch_bytes),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_maps_onto_librdkafka_limits() {
        let read_ahead = KafkaReadAhead::new(DEFAULT_KAFKA_READ_AHEAD_BYTES).unwrap();
        let settings: std::collections::HashMap<_, _> = read_ahead.settings().into_iter().collect();
        let number = |key: &str| -> usize { settings[key].parse().unwrap() };
        assert_eq!(number("queued.max.messages.kbytes"), 4 * 1024 * 1024 / 1000);
        assert_eq!(number("queued.min.messages"), 4 * 1024 * 1024 / 590);
        assert_eq!(number("fetch.max.bytes"), 1024 * 1024);
        assert_eq!(number("fetch.message.max.bytes"), 1024 * 1024);
        assert_eq!(number("message.max.bytes"), 1024 * 1024);
        assert_eq!(number("fetch.queue.backoff.ms"), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_settings_are_accepted_by_librdkafka() {
        let mut client = rdkafka::config::ClientConfig::new();
        for (key, value) in KafkaReadAhead::new(DEFAULT_KAFKA_READ_AHEAD_BYTES)
            .unwrap()
            .settings()
        {
            client.set(key, value);
        }
        let _consumer = client
            .set("bootstrap.servers", "127.0.0.1:1")
            .set("group.id", "fla248-read-ahead-settings")
            .create::<rdkafka::consumer::StreamConsumer>()
            .expect("librdkafka accepts the read-ahead settings");
    }

    #[test]
    fn a_different_setting_changes_every_derived_limit() {
        let default = KafkaReadAhead::new(DEFAULT_KAFKA_READ_AHEAD_BYTES).unwrap();
        let four_times = KafkaReadAhead::new(4 * DEFAULT_KAFKA_READ_AHEAD_BYTES).unwrap();
        let default_settings: std::collections::HashMap<_, _> =
            default.settings().into_iter().collect();
        let large_settings: std::collections::HashMap<_, _> =
            four_times.settings().into_iter().collect();
        for key in [
            "queued.max.messages.kbytes",
            "queued.min.messages",
            "fetch.max.bytes",
            "fetch.message.max.bytes",
            "message.max.bytes",
        ] {
            assert_ne!(
                default_settings[key], large_settings[key],
                "{key} must follow the setting"
            );
        }
        assert_eq!(default.bytes(), DEFAULT_KAFKA_READ_AHEAD_BYTES);
        assert_eq!(four_times.bytes(), 4 * DEFAULT_KAFKA_READ_AHEAD_BYTES);
    }

    #[test]
    fn the_setting_bounds_are_errors() {
        assert!(KafkaReadAhead::new(MIN_KAFKA_READ_AHEAD_BYTES - 1).is_err());
        assert!(KafkaReadAhead::new(MAX_KAFKA_READ_AHEAD_BYTES + 1).is_err());
        assert!(KafkaReadAhead::new(MIN_KAFKA_READ_AHEAD_BYTES).is_ok());
    }

    #[test]
    fn the_table_override_wins_over_the_node_default() {
        let default = KafkaReadAhead::for_table(None, DEFAULT_KAFKA_READ_AHEAD_BYTES).unwrap();
        let overridden =
            KafkaReadAhead::for_table(Some(1024 * 1024), DEFAULT_KAFKA_READ_AHEAD_BYTES).unwrap();
        assert_eq!(overridden.bytes(), 1024 * 1024);
        assert_ne!(overridden.settings(), default.settings());
        assert_eq!(default.bytes(), DEFAULT_KAFKA_READ_AHEAD_BYTES);
    }
}
