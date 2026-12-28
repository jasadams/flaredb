// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! The Kafka consumer loops: one task per partition reads its records in batches
//! and writes them into a table through [`crate::batch`].
//!
//! Each partition has its own consumer and its own task, so nothing one
//! partition waits for, a save among them, holds up another. The task:
//!
//! 1. Saves the partition's segment if it has fallen due
//! 2. Waits for a record, for the segment to fall due, or for a save to fail
//! 3. Takes the records already waiting behind it, up to a fixed count and size
//! 4. Adds them as one batch
//!
//! Stopping is cooperative, through [`SourceSignals`]. Nothing is saved here;
//! whoever holds the table's writer saves it.

use std::collections::HashSet;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use futures::{FutureExt, future};
use rdkafka::Message;
use rdkafka::TopicPartitionList;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::topic_partition_list::Offset;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::batch::{BatchError, PartitionBatches, Record};
use crate::read_ahead::KafkaReadAhead;
use flaredb_engine::health::{
    CONNECTING, CONSUMING, HealthRegistry, STOPPED, TableHealth, is_table_entry,
};
use flaredb_engine::ingestion::config::IngestionConfig;
use flaredb_engine::write::{PartitionStats, PartitionWriter, WriteError};

/// The most records one batch takes.
const MAX_BATCH_RECORDS: usize = 1_000;
/// A batch takes no further record once its payloads reach this size.
const MAX_BATCH_BYTES: usize = 1024 * 1024;

/// Tracks ingestion statistics for monitoring and diagnostics.
#[derive(Debug)]
pub struct IngestionStats {
    /// What the writer has accepted and saved.
    writer: Arc<PartitionStats>,
    source_offset: AtomicI64,
    /// Total rows that failed deserialization.
    errors: AtomicU64,
    /// Whether an error stopped consumption.
    failed: AtomicBool,
}

impl IngestionStats {
    pub fn source_offset(&self) -> i64 {
        self.source_offset.load(Ordering::Acquire)
    }
    pub fn durable_offset(&self) -> i64 {
        self.writer.saved_offset().unwrap_or(-1)
    }

    const fn new(writer: Arc<PartitionStats>, source_offset: i64) -> Self {
        Self {
            writer,
            source_offset: AtomicI64::new(source_offset),
            errors: AtomicU64::new(0),
            failed: AtomicBool::new(false),
        }
    }

    /// Total rows successfully ingested (relaxed read).
    pub fn rows_ingested(&self) -> u64 {
        self.writer.rows_written()
    }

    /// Total rows that failed deserialization (relaxed read).
    pub fn errors(&self) -> u64 {
        self.errors.load(Ordering::Relaxed)
    }

    /// Number of segment flushes completed (relaxed read).
    pub fn flushes(&self) -> u64 {
        self.writer.saves()
    }

    /// Whether an error stopped consumption, a failed flush among them
    /// (relaxed read).
    pub fn flush_failed(&self) -> bool {
        self.failed.load(Ordering::Relaxed) || self.writer.save_failed()
    }
}

/// A long-lived metadata client for one ingestion source's topic.
///
/// It only reads metadata and never asks the broker to create the topic: the
/// topic belongs to whoever produces into it.
pub struct TopicMetadata {
    consumer: rdkafka::consumer::BaseConsumer,
    topic: String,
    timeout: Duration,
}

impl std::fmt::Debug for TopicMetadata {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TopicMetadata")
            .field("topic", &self.topic)
            .finish_non_exhaustive()
    }
}

impl TopicMetadata {
    /// How long one metadata request may take before it is reported as a failure.
    pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

    /// # Errors
    /// The Kafka client could not be created from the configuration.
    pub fn new(config: &IngestionConfig, timeout: Duration) -> Result<Self> {
        let consumer: rdkafka::consumer::BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &config.kafka_brokers)
            .set("group.id", format!("{}-metadata", config.group_id))
            .set("enable.auto.commit", "false")
            .set("allow.auto.create.topics", "false")
            .create()
            .context("failed to create metadata consumer")?;
        Ok(Self {
            consumer,
            topic: config.topic.clone(),
            timeout,
        })
    }

    /// The topic's partition count, or `None` while the topic does not exist.
    /// Blocks for up to the request timeout: call it off the async threads.
    ///
    /// # Errors
    /// The brokers could not be reached or reported a failure other than a
    /// missing topic.
    pub fn partitions(&self) -> Result<Option<i32>> {
        use rdkafka::types::RDKafkaErrorCode;
        let metadata = self
            .consumer
            .fetch_metadata(Some(&self.topic), self.timeout)
            .context("failed to fetch topic metadata")?;
        let Some(topic) = metadata.topics().iter().find(|t| t.name() == self.topic) else {
            return Ok(None);
        };
        if let Some(error) = topic.error() {
            return match RDKafkaErrorCode::from(error) {
                RDKafkaErrorCode::UnknownTopicOrPartition
                | RDKafkaErrorCode::LeaderNotAvailable => Ok(None),
                other => Err(anyhow::anyhow!(
                    "broker reported an error for topic '{}': {other}",
                    self.topic
                )),
            };
        }
        let count = topic.partitions().len();
        if count == 0 {
            return Ok(None);
        }
        i32::try_from(count)
            .map(Some)
            .context("partition count exceeds i32")
    }
}

/// The signals that end the partition tasks of one table source.
#[derive(Debug, Clone, Default)]
pub struct SourceSignals {
    /// The source is stopping: its tasks and its metadata watcher end.
    stop: CancellationToken,
    /// One partition's failure stopped the whole table.
    halt: CancellationToken,
}

impl SourceSignals {
    /// Ask the source's tasks and watcher to stop, without waiting.
    pub fn request_stop(&self) {
        self.stop.cancel();
    }

    /// Wait until the source is asked to stop.
    pub async fn stop_requested(&self) {
        self.stop.cancelled().await;
    }

    /// Whether the source has been asked to stop.
    #[must_use]
    pub fn is_stop_requested(&self) -> bool {
        self.stop.is_cancelled()
    }
}

/// Why a partition's loop ended by itself.
enum End {
    /// The writer is closed: whoever closed it, a DROP or a stop, ends the
    /// stream next.
    Closed,
    /// The writer cannot continue, so the whole table stops.
    TableFailed(anyhow::Error),
    /// This partition cannot continue. What it has not saved is left to be read
    /// again.
    PartitionFailed {
        reason: &'static str,
        error: anyhow::Error,
    },
    /// The topic's offsets went back: stop the table.
    OffsetWentBack { offset: i64, last: i64 },
}

impl From<WriteError> for End {
    fn from(error: WriteError) -> Self {
        match error {
            WriteError::Closed => Self::Closed,
            WriteError::Failed(error) => Self::TableFailed(error),
            WriteError::OffsetNotIncreasing { offset, last } => {
                Self::OffsetWentBack { offset, last }
            }
            other => Self::PartitionFailed {
                reason: "publication_failed",
                error: other.into(),
            },
        }
    }
}

impl From<BatchError> for End {
    fn from(error: BatchError) -> Self {
        match error {
            BatchError::OffsetWentBack { offset, last } => Self::OffsetWentBack { offset, last },
            BatchError::CannotFit(error) => Self::PartitionFailed {
                reason: "record_cannot_fit",
                error: error.into(),
            },
            BatchError::Decode(error) => Self::PartitionFailed {
                reason: "publication_failed",
                error,
            },
            BatchError::Write(error) => error.into(),
        }
    }
}

/// What one partition's task works with.
struct PartitionSource {
    signals: SourceSignals,
    completed: Arc<AtomicBool>,
    /// The health entry holds an error from receiving, to be cleared when the
    /// broker next answers for the partition.
    receive_failed: bool,
    stats: Arc<IngestionStats>,
    config: IngestionConfig,
    /// Where this partition's records go.
    batches: PartitionBatches,
    partition: i32,
    /// Shared health registry for reporting ingestion status to the
    /// `/health` endpoint.
    health_registry: HealthRegistry,
}

impl Drop for PartitionSource {
    fn drop(&mut self) {
        self.completed.store(true, Ordering::Release);
    }
}

impl PartitionSource {
    /// Read the partition until it is stopped or fails, then give its consumer
    /// and its admission back.
    async fn run(mut self, consumer: StreamConsumer, runtime: Arc<IngestionRuntime>) {
        let signals = self.signals.clone();
        // A task that is waiting, for a record or for a save, ends at once: a
        // save that has started still runs to its end.
        let ended = tokio::select! {
            biased;
            () = signals.halt.cancelled() => {
                self.update_health(|health| {
                    report_table_stop(health, None);
                });
                None
            }
            () = signals.stop.cancelled() => None,
            () = runtime.closed.cancelled() => None,
            ended = AssertUnwindSafe(self.consume(&consumer)).catch_unwind() => Some(ended),
        };
        match ended {
            None => {}
            Some(Ok(end)) => self.ended(end).await,
            Some(Err(_)) => {
                self.batches.writer().abandon();
                self.fail(
                    "error",
                    &anyhow::anyhow!("ingestion processing panic; offset remains replayable"),
                );
            }
        }
        // Destroying a native consumer blocks.
        tokio::task::block_in_place(|| drop(consumer));
        runtime.active_consumers.fetch_sub(1, Ordering::AcqRel);
        runtime.release_partition(&self);
    }

    /// Read and add batches until the partition cannot continue.
    async fn consume(&mut self, consumer: &StreamConsumer) -> End {
        // A batch is added whole, so it is no larger than a segment may be.
        let max_records = MAX_BATCH_RECORDS.min(self.config.max_rows_per_segment);
        loop {
            // A segment's age must not depend on another record arriving.
            let due = match self.batches.writer().save_due().await {
                Ok(due) => due,
                Err(error) => return error.into(),
            };
            // A save made without this task, by `.flush` say, can fail while
            // the partition has nothing to read.
            let received = tokio::select! {
                received = consumer.recv() => received,
                () = sleep_until(due) => continue,
                () = self.batches.writer().failed() => continue,
            };
            let first = match received {
                Ok(message) => message,
                Err(error) => {
                    self.receive_error(&error);
                    continue;
                }
            };
            // Only what is already waiting joins the batch.
            let mut bytes = first.payload_len();
            let mut messages = vec![first];
            let mut after = None;
            while messages.len() < max_records && bytes < MAX_BATCH_BYTES {
                match consumer.recv().now_or_never() {
                    Some(Ok(message)) => {
                        bytes += message.payload_len();
                        messages.push(message);
                    }
                    Some(Err(error)) => {
                        after = Some(error);
                        break;
                    }
                    None => break,
                }
            }
            let records: Vec<Record<'_>> = messages
                .iter()
                .map(|message| (message.offset(), message.payload().unwrap_or_default()))
                .collect();
            let last = records.last().map(|&(offset, _)| offset);
            if last.is_some() {
                self.broker_answered(last);
            }
            let added = self.batches.add(&records, &self.stats.errors).await;
            // After the add, and only as far as it got, so that the offset read
            // never runs ahead of the rows: a flush made once it shows a record
            // saves that record.
            if let Some(offset) = self.batches.last_offset() {
                self.stats.source_offset.store(offset, Ordering::Release);
            }
            match added {
                Ok(None) => {}
                Ok(Some(error)) => {
                    self.update_health(|health| health.error = Some(format!("{error:#}")));
                }
                Err(error) => return error.into(),
            }
            if let Some(error) = after {
                self.receive_error(&error);
            }
            // Records that are already waiting never suspend the task.
            tokio::task::yield_now().await;
        }
    }

    async fn ended(&self, end: End) {
        match end {
            End::Closed => {}
            End::TableFailed(error) => self.stop_table(Some(&error)),
            End::PartitionFailed { reason, error } => {
                self.batches.writer().abandon();
                self.fail(reason, &error);
            }
            End::OffsetWentBack { offset, last } => self.stop_for_offset(offset, last).await,
        }
    }

    /// The topic gave an offset that does not follow the last one taken: it was
    /// deleted and created again, or Kafka lost records. Rows taken under a
    /// reused offset would be lost, so the table stops streaming. What it had
    /// accepted is good and is saved first.
    async fn stop_for_offset(&self, offset: i64, last: i64) {
        let (table, topic) = (self.config.table_name.as_str(), self.config.topic.as_str());
        let partition = self.partition;
        // The other partitions stop taking rows, then everything is saved.
        self.signals.halt.cancel();
        match self.batches.writer().table().flush().await {
            Ok(()) | Err(WriteError::Closed) => self.stop_table(None),
            Err(error) => self.stop_table(Some(&error.into())),
        }
        let error = format!(
            "table '{table}' stopped streaming: topic '{topic}' partition {partition} returned \
             offset {offset}, which does not come after {last}, the last offset taken from it. The \
             topic was probably deleted and created again, or Kafka lost recent data. Rows already \
             in the table stay. To stream the topic as it is now, drop the table and create it again."
        );
        tracing::error!(table, partition, "{error}");
        // Ends the source's watcher too, so that partitions the topic gains are
        // not read.
        self.signals.stop.cancel();
        self.update_health(|health| {
            "offset_went_back".clone_into(&mut health.status);
            health.error = Some(error);
        });
    }

    /// Stop every partition of the table, and report on each of them, so that
    /// what they report does not depend on which of them ran first.
    fn stop_table(&self, error: Option<&anyhow::Error>) {
        let table = self.config.table_name.as_str();
        let cause = error.map(|error| format!("{error:#}"));
        let mut save_failed = false;
        if let Ok(mut registry) = self.health_registry.write() {
            for (entry, health) in registry.iter_mut() {
                // Only a partition's entry has a writer.
                if is_table_entry(entry, table) && health.writer.is_some() {
                    save_failed |= report_table_stop(health, cause.as_deref());
                }
            }
        }
        match cause {
            Some(cause) if save_failed => {
                tracing::error!(table, reason = "persistence_failed", "{cause}");
            }
            Some(cause) => tracing::error!(table, "{cause}"),
            None => {}
        }
        self.signals.halt.cancel();
    }

    /// Update the partition's health entry. It is added when the partition
    /// starts and removed when its table is stopped or dropped, and never added
    /// back from here.
    fn update_health(&self, f: impl FnOnce(&mut TableHealth)) {
        if let Ok(mut registry) = self.health_registry.write() {
            let key = format!("{}:p{}", self.config.table_name, self.partition);
            if let Some(entry) = registry.get_mut(&key) {
                f(entry);
            }
        }
    }

    /// The broker answered for the partition, with a record or with its end.
    /// `offset` is the record's.
    fn broker_answered(&mut self, offset: Option<i64>) {
        let recovered = std::mem::take(&mut self.receive_failed);
        self.update_health(|health| {
            if health.status == CONNECTING {
                CONSUMING.clone_into(&mut health.status);
            }
            if recovered {
                health.error = None;
            }
            if offset.is_some() {
                health.latest_offset = offset;
            }
        });
    }

    /// An error of the connection to the brokers says nothing about this
    /// partition: librdkafka reconnects by itself, so it is only logged.
    fn receive_error(&mut self, error: &KafkaError) {
        if matches!(error, KafkaError::PartitionEOF(_)) {
            self.broker_answered(None);
        } else if is_connection_error(error) {
            tracing::warn!(table = %self.config.table_name, partition = self.partition, "Kafka consumer: {error}");
        } else {
            self.receive_failed = true;
            self.update_health(|health| health.error = Some(error.to_string()));
        }
    }

    fn fail(&self, reason: &str, error: &anyhow::Error) {
        self.stats.failed.store(true, Ordering::Relaxed);
        self.update_health(|health| {
            reason.clone_into(&mut health.status);
            health.error = Some(format!("{error:#}"));
        });
        tracing::error!(table=%self.config.table_name, partition=self.partition, reason, "{error:#}");
    }
}

/// What a partition reports when its whole table stops: `persistence_failed`
/// if its own save failed, and otherwise `stopped`, unless it already reports a
/// failure of its own. Returns whether its save failed.
fn report_table_stop(health: &mut TableHealth, cause: Option<&str>) -> bool {
    let save_failed = health
        .writer
        .as_ref()
        .is_some_and(|writer| writer.save_failed());
    if save_failed {
        "persistence_failed".clone_into(&mut health.status);
        if let Some(cause) = cause {
            health.error = Some(cause.to_owned());
        }
    } else if !health.is_failure() {
        STOPPED.clone_into(&mut health.status);
    }
    save_failed
}

const fn is_connection_error(error: &KafkaError) -> bool {
    matches!(
        error,
        KafkaError::MessageConsumption(
            RDKafkaErrorCode::BrokerTransportFailure
                | RDKafkaErrorCode::AllBrokersDown
                | RDKafkaErrorCode::Resolve
                | RDKafkaErrorCode::Authentication
                | RDKafkaErrorCode::SSL
                | RDKafkaErrorCode::BrokerDestroy
        )
    )
}

/// Wait until `due`; for ever when nothing is due.
async fn sleep_until(due: Option<Instant>) {
    match due {
        Some(due) => tokio::time::sleep_until(due.into()).await,
        None => future::pending().await,
    }
}

/// Create the consumer of one partition, assigned from the writer's saved
/// offset. It gets the table's read-ahead limits; its memory is outside the
/// shared pool.
fn build_consumer(
    source: &PartitionSource,
    default_kafka_read_ahead_bytes: usize,
) -> Result<StreamConsumer> {
    let config = &source.config;
    let read_ahead = KafkaReadAhead::for_table(
        config.kafka_read_ahead_bytes,
        default_kafka_read_ahead_bytes,
    )?;
    tracing::info!(
        table = %config.table_name,
        topic = %config.topic,
        partition = source.partition,
        read_ahead_bytes = read_ahead.bytes(),
        table_setting = config.kafka_read_ahead_bytes.is_some(),
        "Kafka consumer read-ahead resolved"
    );
    let mut client = ClientConfig::new();
    for (key, value) in read_ahead.settings() {
        client.set(key, value);
    }
    let consumer: StreamConsumer = client
        .set("bootstrap.servers", &config.kafka_brokers)
        .set("group.id", &config.group_id)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .set("allow.auto.create.topics", "false")
        .set("fetch.wait.max.ms", "100")
        // Reaching the end of a partition is the broker's answer for one
        // that has no records to read.
        .set("enable.partition.eof", "true")
        .create()
        .context("failed to create Kafka consumer")?;
    let start = source
        .batches
        .writer()
        .saved_offset()
        .map_or(0, |offset| offset + 1);
    let mut assignment = TopicPartitionList::new();
    assignment.add_partition_offset(&config.topic, source.partition, Offset::Offset(start))?;
    consumer.assign(&assignment)?;
    Ok(consumer)
}

/// The node's partition tasks.
pub struct IngestionRuntime {
    /// Node default per-partition Kafka read-ahead. A table's explicit setting
    /// overrides it; both are resolved when a consumer is built.
    kafka_read_ahead_bytes: usize,
    pending: Mutex<Vec<PartitionSource>>,
    /// Held while tasks are spawned and while the runtime shuts down, so that
    /// no task starts after it.
    activation: Mutex<()>,
    tasks: TaskTracker,
    closed: CancellationToken,
    /// Serializes one table's whole registration (all its partitions and the
    /// activation), so a concurrent table never activates half of it.
    registration: Mutex<()>,
    /// Every partition registered and not yet retired, active or pending: a
    /// partition has at most one source.
    assigned: Mutex<HashSet<(String, i32)>>,
    registered_partitions: AtomicUsize,
    active_consumers: AtomicUsize,
}

impl std::fmt::Debug for IngestionRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IngestionRuntime").finish_non_exhaustive()
    }
}

impl Default for IngestionRuntime {
    fn default() -> Self {
        Self::new()
    }
}

impl IngestionRuntime {
    /// Create the node-wide runtime. Kafka client buffers are outside the
    /// shared memory pool, covered by the headroom `--memory-limit` leaves.
    #[must_use]
    pub fn new() -> Self {
        Self {
            kafka_read_ahead_bytes: crate::read_ahead::DEFAULT_KAFKA_READ_AHEAD_BYTES,
            pending: Mutex::new(Vec::new()),
            activation: Mutex::new(()),
            tasks: TaskTracker::new(),
            closed: CancellationToken::new(),
            registration: Mutex::new(()),
            assigned: Mutex::new(HashSet::new()),
            registered_partitions: AtomicUsize::new(0),
            active_consumers: AtomicUsize::new(0),
        }
    }

    /// Stop every partition task and await their native teardown.
    pub async fn shutdown(&self) -> Result<()> {
        {
            let _activation = self.activation_guard()?;
            self.closed.cancel();
            self.tasks.close();
        }
        self.tasks.wait().await;
        Ok(())
    }

    fn activation_guard(&self) -> Result<std::sync::MutexGuard<'_, ()>> {
        self.activation
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion activation poisoned: {e}"))
    }

    /// The consumers that exist now, after awaited source destruction.
    pub fn consumer_count(&self) -> usize {
        self.active_consumers.load(Ordering::Acquire)
    }

    /// Set the node default per-partition Kafka read-ahead (`--kafka-read-ahead`)
    /// that tables without their own setting use. The default is
    /// [`crate::read_ahead::DEFAULT_KAFKA_READ_AHEAD_BYTES`].
    #[must_use]
    pub const fn with_kafka_read_ahead(mut self, bytes: usize) -> Self {
        self.kafka_read_ahead_bytes = bytes;
        self
    }

    /// Report the partition and consumer counts.
    pub fn diagnostics(&self) -> String {
        format!(
            "partition_slots={} consumers={} node_default_read_ahead_bytes={}; native decoding, storage/sealing and runtime control metadata are unaccounted",
            self.registered_partitions.load(Ordering::Acquire),
            self.active_consumers.load(Ordering::Acquire),
            self.kafka_read_ahead_bytes,
        )
    }

    /// Serialize one table's registration of partitions and their activation.
    ///
    /// # Errors
    /// The registration lock is poisoned.
    pub fn registration_guard(&self) -> Result<std::sync::MutexGuard<'_, ()>> {
        self.registration
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion registration lock poisoned: {e}"))
    }

    /// Count one partition whose source was removed.
    fn release_partition(&self, source: &PartitionSource) {
        self.registered_partitions.fetch_sub(1, Ordering::AcqRel);
        match self.assigned.lock() {
            Ok(mut assigned) => {
                assigned.remove(&(source.config.table_name.clone(), source.partition));
            }
            Err(error) => tracing::warn!("ingestion assignments poisoned on release: {error}"),
        }
    }

    fn register(&self, source: PartitionSource) -> Result<()> {
        anyhow::ensure!(
            !self.closed.is_cancelled(),
            "ingestion runtime has shut down"
        );
        let mut pending = self
            .pending
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion registry poisoned: {e}"))?;
        let mut assigned = self
            .assigned
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion assignments poisoned: {e}"))?;
        anyhow::ensure!(
            assigned.insert((source.config.table_name.clone(), source.partition)),
            "duplicate source partition assignment"
        );
        drop(assigned);
        self.registered_partitions.fetch_add(1, Ordering::AcqRel);
        pending.push(source);
        drop(pending);
        Ok(())
    }

    fn take_pending(&self, matches: impl Fn(&PartitionSource) -> bool) -> Vec<PartitionSource> {
        // A panic may have poisoned the lock; the list itself is intact and
        // these sources must still be released so their tasks can complete.
        let mut pending = match self.pending.lock() {
            Ok(pending) => pending,
            Err(poison) => poison.into_inner(),
        };
        let (taken, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut *pending)
            .into_iter()
            .partition(|source| matches(source));
        *pending = kept;
        taken
    }

    /// Remove a table's sources that were registered but never activated, so
    /// a stopping table leaves nothing behind.
    pub fn unregister_pending_source(&self, config: &IngestionConfig) {
        for source in self.take_pending(|source| same_replay_source(&source.config, config)) {
            self.release_partition(&source);
        }
    }

    /// Activate only the registered sources of one table, so another table's
    /// stuck sources neither delay nor fail this table's.
    ///
    /// # Errors
    /// The runtime is shut down, or a native consumer could not be created;
    /// the table's sources stay registered and the next call retries them.
    pub fn start_source(self: &Arc<Self>, config: &IngestionConfig) -> Result<()> {
        let _activation = self.activation_guard()?;
        anyhow::ensure!(
            !self.closed.is_cancelled(),
            "ingestion runtime has shut down"
        );
        let sources = self.take_pending(|source| same_replay_source(&source.config, config));
        if sources.is_empty() {
            return Ok(());
        }
        // Every consumer exists before any task starts.
        let consumers = sources
            .iter()
            .map(|source| build_consumer(source, self.kafka_read_ahead_bytes))
            .collect::<Result<Vec<_>>>();
        let consumers = match consumers {
            Ok(consumers) => consumers,
            Err(error) => {
                self.pending
                    .lock()
                    .map_err(|poison| {
                        anyhow::anyhow!(
                            "ingestion registry poisoned during activation rollback: {poison}"
                        )
                    })?
                    .extend(sources);
                return Err(error);
            }
        };
        tracing::info!(
            table = %config.table_name,
            partition_count = sources.len(),
            "ingestion sources activated; native broker/in-flight/decompression and decoder scratch remain unaccounted"
        );
        for (source, consumer) in sources.into_iter().zip(consumers) {
            self.active_consumers.fetch_add(1, Ordering::AcqRel);
            self.tasks.spawn(source.run(consumer, Arc::clone(self)));
        }
        Ok(())
    }
}

fn same_replay_source(a: &IngestionConfig, b: &IngestionConfig) -> bool {
    a.table_name == b.table_name
        && a.topic == b.topic
        && a.kafka_brokers == b.kafka_brokers
        && a.group_id == b.group_id
}

/// The ingestion of one Kafka partition.
///
/// Created via [`IngestionTask::start`], which registers the partition;
/// [`IngestionRuntime::start_source`] runs its task.
#[derive(Debug)]
pub struct IngestionTask {
    signals: SourceSignals,
    stats: Arc<IngestionStats>,
    completed: Arc<AtomicBool>,
}

impl IngestionTask {
    /// Register one Kafka partition with `runtime`, to be read into `writer`
    /// from its saved offset on.
    ///
    /// # Errors
    /// The runtime has shut down, or the partition already has a source.
    pub fn start(
        config: IngestionConfig,
        writer: PartitionWriter,
        health_registry: HealthRegistry,
        signals: &SourceSignals,
        runtime: &Arc<IngestionRuntime>,
    ) -> Result<Self> {
        let signals = signals.clone();
        // A resumed partition has read up to its commit, so `.status` carries
        // both offsets across a stop or restart.
        let stats = Arc::new(IngestionStats::new(
            writer.stats(),
            writer.saved_offset().unwrap_or(-1),
        ));
        let completed = Arc::new(AtomicBool::new(false));
        let registry = Arc::clone(&health_registry);
        let partition = writer.partition();
        let mut health = TableHealth::new(CONNECTING, Some(partition), None);
        health.writer = Some(writer.stats());
        let key = format!("{}:p{partition}", config.table_name);
        let batches =
            PartitionBatches::new(writer, config.table_name.clone(), config.topic.clone());
        runtime.register(PartitionSource {
            signals: signals.clone(),
            completed: Arc::clone(&completed),
            receive_failed: false,
            stats: Arc::clone(&stats),
            config,
            batches,
            partition,
            health_registry,
        })?;
        // Listed from here on. Nothing reads the partition before its source
        // is activated, which the caller does after this.
        registry
            .write()
            .map_err(|e| anyhow::anyhow!("ingestion health poisoned: {e}"))?
            .insert(key, health);

        Ok(Self {
            signals,
            stats,
            completed,
        })
    }

    /// Ask the partition's source to stop reading, without waiting.
    pub fn request_shutdown(&self) {
        self.signals.request_stop();
    }

    /// Stop reading and wait for the task to complete. Nothing is saved here:
    /// whoever owns the writer saves it.
    ///
    /// # Errors
    /// An error had stopped the partition's consumption, a failed save among
    /// them.
    pub async fn shutdown(&self) -> Result<()> {
        self.request_shutdown();
        if self.wait_until_completed().await? {
            anyhow::bail!("ingestion shutdown failed to persist admitted input");
        }
        Ok(())
    }

    /// Wait for the task loop to finish. Returns whether it reported a
    /// persistence failure.
    async fn wait_until_completed(&self) -> Result<bool> {
        while !self.completed.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(self.stats.flush_failed())
    }

    /// Whether the partition task has finished (after a shutdown request).
    #[must_use]
    pub fn is_completed(&self) -> bool {
        self.completed.load(Ordering::Acquire)
    }

    /// Read-only access to ingestion statistics.
    pub fn stats(&self) -> &IngestionStats {
        &self.stats
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn new_stats() -> IngestionStats {
        IngestionStats::new(Arc::new(PartitionStats::default()), -1)
    }

    #[test]
    fn ingestion_stats_start_at_zero() {
        let stats = new_stats();

        assert_eq!(stats.rows_ingested(), 0, "rows_ingested should start at 0");
        assert_eq!(stats.errors(), 0, "errors should start at 0");
        assert_eq!(stats.flushes(), 0, "flushes should start at 0");
        assert!(!stats.flush_failed(), "flush_failed should start as false");
        assert_eq!(stats.durable_offset(), -1, "nothing is saved");
    }

    #[test]
    fn flush_failed_flag_can_be_set() {
        let stats = new_stats();
        stats.failed.store(true, Ordering::Relaxed);
        assert!(stats.flush_failed());
    }
}
