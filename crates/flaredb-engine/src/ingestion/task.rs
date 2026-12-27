// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Streaming ingestion task — Kafka consumer loop that writes into a
//! [`MutableSegment`] and periodically flushes to Parquet.
//!
//! Each `IngestionTask` identifies a single partition inside a finite startup
//! consumer pool. One node-wide dispatcher:
//!
//! 1. Polls one record from the next eligible split partition queue
//! 2. Deserializes JSON payloads into Arrow `RecordBatch`es
//! 3. Appends batches to the shared [`MutableSegment`]
//! 4. Checks flush triggers (row count threshold, time elapsed)
//! 5. On trigger: freezes the segment, flushes to Parquet, updates the
//!    catalog, and writes the offset checkpoint
//!
//! Shutdown is cooperative: an `AtomicBool` flag is set, the loop exits, and
//! any remaining data is flushed before the task completes.

use rdkafka::consumer::DefaultConsumerContext;
use rdkafka::consumer::stream_consumer::StreamPartitionQueue;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::execution::memory_pool::MemoryPool;
use rdkafka::Message;
use rdkafka::TopicPartitionList;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::topic_partition_list::Offset;
use tokio::task::JoinHandle;

#[path = "task_polling.rs"]
mod polling;
use polling::{Probe, ReceiverProbe};

use super::config::IngestionConfig;
use super::deserialize::deserialize_json_batch;
use super::read_ahead::KafkaReadAhead;
use super::reservation::IngestMemoryReservation;
use crate::health::HealthRegistry;
use crate::indexer::IndexQueue;
use crate::write::{PartitionStats, PartitionWriter, Permit, WriteError};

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
    manual_flush_completed: AtomicU64,
}

impl IngestionStats {
    pub fn source_offset(&self) -> i64 {
        self.source_offset.load(Ordering::Relaxed)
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
            manual_flush_completed: AtomicU64::new(0),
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
        self.failed.load(Ordering::Relaxed)
    }
}

/// Shared state for the ingestion loop, bundled to keep function signatures
/// clean (avoids `clippy::too_many_arguments`).
struct LoopContext {
    manual_flush_requested: Arc<AtomicU64>,
    shutdown: Arc<AtomicBool>,
    completed: Arc<AtomicBool>,
    /// Set by a DROP: the dispatcher retires this partition without its final
    /// drain or another seal.
    abort: Arc<AtomicBool>,
    /// A seal is due but the table's seal lock is held (a `.load`, or another
    /// partition sealing). This partition stays paused until its seal succeeds;
    /// other tables and partitions keep flowing.
    seal_hold: AtomicBool,
    /// Index of this partition's consumer in the dispatcher's consumer list.
    consumer_slot: usize,
    stats: Arc<IngestionStats>,
    config: IngestionConfig,
    deser_schema: SchemaRef,
    /// Where this partition's rows go.
    writer: PartitionWriter,
    partition: i32,
    /// Shared health registry for reporting ingestion status to the
    /// `/health` endpoint.
    health_registry: HealthRegistry,
}

impl LoopContext {
    /// The first offset to read: one past what is saved.
    fn start_offset(&self) -> i64 {
        self.writer.saved_offset().map_or(0, |offset| offset + 1)
    }
}

impl Drop for LoopContext {
    fn drop(&mut self) {
        self.completed.store(true, Ordering::Release);
    }
}

#[derive(Debug)]
struct MalformedInput(anyhow::Error);
impl std::fmt::Display for MalformedInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}
impl std::error::Error for MalformedInput {}

/// What to do with the partition after one of its records.
enum Delivery {
    Continue,
    /// It was stopped.
    Stopped,
    /// The topic's offsets went back: stop the table.
    OffsetWentBack {
        offset: i64,
        last: i64,
    },
}

/// A record batch that cannot fit one segment's byte limit.
#[derive(Debug)]
struct RecordCannotFit {
    table: String,
    topic: String,
    partition: i32,
    offset: i64,
    required: u64,
    limit: u64,
}
impl std::fmt::Display for RecordCannotFit {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "record cannot fit: table={} topic={} partition={} offset={} required={} bytes cap=max_segment_bytes {} bytes; a fresh mutable segment cannot hold this record",
            self.table, self.topic, self.partition, self.offset, self.required, self.limit
        )
    }
}
impl std::error::Error for RecordCannotFit {}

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

/// One finite node-wide processing and persistence lane.
pub struct IngestionRuntime {
    /// The session's shared memory pool: every table reserves its worst-case
    /// ingestion segment memory here once, when it starts. Kafka client buffers
    /// are outside the pool, covered by the headroom `--memory-limit` leaves.
    memory_pool: Arc<dyn MemoryPool>,
    /// Where an index a seal could not build is queued, handed to each
    /// table's writer.
    index_queue: IndexQueue,
    /// Node default per-partition Kafka read-ahead. A table's explicit setting
    /// overrides it; both are resolved when a consumer is built.
    kafka_read_ahead_bytes: usize,
    pending: Mutex<Vec<LoopContext>>,
    /// Held while the dispatcher is spawned or fed, so concurrent activations
    /// do not interleave.
    handle: Mutex<Option<JoinHandle<()>>>,
    /// Sources activated after the dispatcher started travel over this channel.
    incoming: tokio::sync::mpsc::UnboundedSender<NativeGroup>,
    incoming_rx: Mutex<Option<tokio::sync::mpsc::UnboundedReceiver<NativeGroup>>>,
    closed: AtomicBool,
    closed_signal: tokio::sync::Notify,
    /// Serializes one table's whole registration (all its partitions and the
    /// activation), so a concurrent table never activates half of it.
    registration: Mutex<()>,
    /// Every partition registered and not yet retired, active or pending: a
    /// partition has at most one source.
    assigned: Mutex<std::collections::HashSet<(String, i32)>>,
    registered_partitions: AtomicUsize,
    active_consumers: AtomicUsize,
    active_partition_queues: AtomicUsize,
}

impl std::fmt::Debug for IngestionRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IngestionRuntime")
            .field("memory_pool", &self.memory_pool.name())
            .finish_non_exhaustive()
    }
}

impl IngestionRuntime {
    /// Create the node-wide runtime over the session's shared memory pool.
    ///
    /// Indexes a seal could not build are queued on `index_queue`, which the
    /// background indexer consumes.
    pub fn new(memory_pool: Arc<dyn MemoryPool>, index_queue: IndexQueue) -> Self {
        let pending = Vec::new();
        let (incoming, incoming_rx) = tokio::sync::mpsc::unbounded_channel();
        Self {
            memory_pool,
            index_queue,
            kafka_read_ahead_bytes: super::read_ahead::DEFAULT_KAFKA_READ_AHEAD_BYTES,
            pending: Mutex::new(pending),
            handle: Mutex::new(None),
            incoming,
            incoming_rx: Mutex::new(Some(incoming_rx)),
            closed: AtomicBool::new(false),
            closed_signal: tokio::sync::Notify::new(),
            registration: Mutex::new(()),
            assigned: Mutex::new(std::collections::HashSet::new()),
            registered_partitions: AtomicUsize::new(0),
            active_consumers: AtomicUsize::new(0),
            active_partition_queues: AtomicUsize::new(0),
        }
    }

    /// Await the dispatcher and native teardown after all task flags are set.
    pub async fn shutdown(&self) -> Result<()> {
        self.closed.store(true, Ordering::Release);
        self.closed_signal.notify_one();
        let handle = self
            .handle
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion handle poisoned: {e}"))?
            .take();
        if let Some(handle) = handle {
            handle.await.context("ingestion dispatcher panicked")?;
        }
        Ok(())
    }

    /// Current native ownership counts, after awaited source destruction.
    pub fn native_queue_counts(&self) -> (usize, usize) {
        (
            self.active_consumers.load(Ordering::Acquire),
            self.active_partition_queues.load(Ordering::Acquire),
        )
    }

    /// Register `config.table_name`'s consumer on the shared pool. The caller
    /// reserves its partitions' figure before they start.
    ///
    /// # Errors
    /// The table's byte limit cannot be expressed in `usize`.
    pub fn reserve_table(&self, config: &IngestionConfig) -> Result<IngestMemoryReservation> {
        IngestMemoryReservation::register(&self.memory_pool, config)
    }

    /// The shared pool and index queue a table's writer saves with.
    #[must_use]
    pub fn writer_resources(&self) -> (Arc<dyn MemoryPool>, IndexQueue) {
        (Arc::clone(&self.memory_pool), self.index_queue.clone())
    }

    /// Set the node default per-partition Kafka read-ahead (`--kafka-read-ahead`)
    /// that tables without their own setting use. The default is
    /// [`super::read_ahead::DEFAULT_KAFKA_READ_AHEAD_BYTES`].
    #[must_use]
    pub const fn with_kafka_read_ahead(mut self, bytes: usize) -> Self {
        self.kafka_read_ahead_bytes = bytes;
        self
    }

    /// Report the partition counts and the pool the tables reserve from.
    pub fn diagnostics(&self) -> String {
        let limit = super::reservation::format_memory_limit(&self.memory_pool.memory_limit());
        format!(
            "Ingestion memory pool limit={} reserved={} partition_slots={} consumers={} partition_queues={} node_default_read_ahead_bytes={} processing_lanes=1; native decoding, storage/sealing and runtime control metadata are unaccounted",
            limit,
            self.memory_pool.reserved(),
            self.registered_partitions.load(Ordering::Acquire),
            self.active_consumers.load(Ordering::Acquire),
            self.active_partition_queues.load(Ordering::Acquire),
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

    /// Count one more registered partition.
    fn admit_partition(&self) {
        self.registered_partitions.fetch_add(1, Ordering::AcqRel);
    }

    /// Count one partition whose source was removed.
    fn release_partition(&self, ctx: &LoopContext) {
        self.registered_partitions.fetch_sub(1, Ordering::AcqRel);
        match self.assigned.lock() {
            Ok(mut assigned) => {
                assigned.remove(&(ctx.config.table_name.clone(), ctx.partition));
            }
            Err(error) => tracing::warn!("ingestion assignments poisoned on release: {error}"),
        }
    }

    fn register(&self, ctx: LoopContext) -> Result<()> {
        anyhow::ensure!(
            !self.closed.load(Ordering::Acquire),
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
        let key = (ctx.config.table_name.clone(), ctx.partition);
        anyhow::ensure!(
            !assigned.contains(&key),
            "duplicate source partition assignment"
        );
        self.admit_partition();
        assigned.insert(key);
        drop(assigned);
        pending.push(ctx);
        drop(pending);
        Ok(())
    }

    /// Remove one registered, not yet activated partition of a table, after
    /// the caller could not finish setting it up.
    ///
    /// # Errors
    /// The registry is poisoned.
    pub fn unregister_pending_partition(&self, config: &IngestionConfig, partition: i32) {
        self.remove_pending(|context| {
            same_replay_source(&context.config, config) && context.partition == partition
        });
    }

    fn remove_pending(&self, matches: impl Fn(&LoopContext) -> bool) {
        // A panic may have poisoned the lock; the list itself is intact and
        // these contexts must still be released so their tasks can complete.
        let mut pending = match self.pending.lock() {
            Ok(pending) => pending,
            Err(poison) => poison.into_inner(),
        };
        let (removed, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut *pending)
            .into_iter()
            .partition(|context| matches(context));
        *pending = kept;
        drop(pending);
        for context in &removed {
            self.release_partition(context);
        }
    }

    /// Remove a table's sources that were registered but never activated, so
    /// a stopping table leaves nothing behind.
    pub fn unregister_pending_source(&self, config: &IngestionConfig) {
        self.remove_pending(|context| same_replay_source(&context.config, config));
    }

    /// Activate only the registered sources of one table, so another table's
    /// stuck sources neither delay nor fail this table's.
    ///
    /// # Errors
    /// The runtime is shut down, or the native consumers could not be created;
    /// the table's sources stay registered and the next call retries them.
    pub fn start_source(self: &Arc<Self>, config: &IngestionConfig) -> Result<()> {
        self.activate(|context| same_replay_source(&context.config, config))
    }

    fn activate(self: &Arc<Self>, wanted: impl Fn(&LoopContext) -> bool) -> Result<()> {
        let mut handle = self
            .handle
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion handle poisoned: {e}"))?;
        anyhow::ensure!(
            !self.closed.load(Ordering::Acquire),
            "ingestion runtime has shut down"
        );
        let mut pending = self
            .pending
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion registry poisoned: {e}"))?;
        let (contexts, others): (Vec<_>, Vec<_>) = std::mem::take(&mut *pending)
            .into_iter()
            .partition(|context| wanted(context));
        *pending = others;
        drop(pending);
        let running = handle.is_some();
        if running && contexts.is_empty() {
            return Ok(());
        }
        let mut contexts = contexts;
        let group = match build_native_group(&mut contexts, self.kafka_read_ahead_bytes) {
            Ok((queues, consumers)) => NativeGroup {
                contexts,
                queues,
                consumers,
            },
            Err(error) => {
                self.pending
                    .lock()
                    .map_err(|poison| {
                        anyhow::anyhow!(
                            "ingestion registry poisoned during activation rollback: {poison}"
                        )
                    })?
                    .extend(contexts);
                return Err(error);
            }
        };
        tracing::info!(
            consumer_count = group.consumers.len(),
            partition_queue_count = group.queues.len(),
            processing_lanes = 1,
            persistence_lanes = 1,
            "ingestion sources activated; native broker/in-flight/decompression and decoder scratch remain unaccounted"
        );
        if running {
            self.incoming
                .send(group)
                .map_err(|_| anyhow::anyhow!("ingestion dispatcher has stopped"))?;
            return Ok(());
        }
        let receiver = self
            .incoming_rx
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion receiver poisoned: {e}"))?
            .take()
            .context("ingestion dispatcher already consumed its channel")?;
        let anchor = Arc::clone(self);
        *handle = Some(tokio::spawn(async move {
            IngestionTask::dispatch(group, receiver, &anchor).await;
            drop(anchor);
        }));
        drop(handle);
        Ok(())
    }
}

/// Native sources handed to the dispatcher together: one consumer per replay
/// source in the group, one split queue per partition.
struct NativeGroup {
    contexts: Vec<LoopContext>,
    queues: NativeQueues,
    consumers: Vec<Arc<StreamConsumer>>,
}

type NativeQueues = Vec<
    Option<(
        Arc<StreamConsumer>,
        StreamPartitionQueue<DefaultConsumerContext>,
    )>,
>;
type NativeConsumers = Vec<Option<Arc<StreamConsumer>>>;

/// Create one consumer per replay source among `contexts` and split one
/// partition queue per context. Every consumer gets the table's read-ahead
/// limits; its memory is outside the shared pool.
fn build_native_group(
    contexts: &mut [LoopContext],
    default_kafka_read_ahead_bytes: usize,
) -> Result<(NativeQueues, Vec<Arc<StreamConsumer>>)> {
    let mut consumers: Vec<Arc<StreamConsumer>> = Vec::new();
    let mut queues = Vec::new();
    consumers.try_reserve_exact(contexts.len())?;
    queues.try_reserve_exact(contexts.len())?;
    queues.resize_with(contexts.len(), || None);
    for index in 0..contexts.len() {
        if contexts[..index]
            .iter()
            .any(|other| same_replay_source(&other.config, &contexts[index].config))
        {
            continue;
        }
        let config = contexts[index].config.clone();
        let read_ahead = KafkaReadAhead::for_table(
            config.kafka_read_ahead_bytes,
            default_kafka_read_ahead_bytes,
        )?;
        tracing::info!(
            table = %config.table_name,
            topic = %config.topic,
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
            .create()
            .context("failed to create pooled Kafka consumer")?;
        let consumer = Arc::new(consumer);
        let mut assignment = TopicPartitionList::new();
        for partition in contexts
            .iter()
            .filter(|other| same_replay_source(&other.config, &config))
        {
            assignment.add_partition_offset(
                &config.topic,
                partition.partition,
                Offset::Offset(partition.start_offset()),
            )?;
        }
        consumer.assign(&assignment)?;
        consumer.pause(&assignment)?;
        for (position, partition) in contexts
            .iter_mut()
            .enumerate()
            .filter(|(_, other)| same_replay_source(&other.config, &config))
        {
            let queue = consumer
                .split_partition_queue(&config.topic, partition.partition)
                .context("failed to split Kafka partition queue")?;
            queues[position] = Some((Arc::clone(&consumer), queue));
            partition.consumer_slot = consumers.len();
        }
        consumers.push(consumer);
    }
    Ok((queues, consumers))
}

/// Drop every split queue of a stopped source and, once all queues of a
/// consumer are stopped, the consumer itself, before announcing the stop.
fn release_stopped_sources(
    contexts: &[LoopContext],
    stopped: &[bool],
    queues: &mut [Option<(
        Arc<StreamConsumer>,
        StreamPartitionQueue<DefaultConsumerContext>,
    )>],
    consumers: &mut [Option<Arc<StreamConsumer>>],
) {
    for (index, stopped) in stopped.iter().enumerate() {
        if *stopped {
            queues[index].take();
        }
    }
    for (slot, consumer) in consumers.iter_mut().enumerate() {
        if consumer.is_none() {
            continue;
        }
        let mut members = contexts
            .iter()
            .zip(stopped)
            .filter(|(ctx, _)| ctx.consumer_slot == slot);
        // The sources are marked completed when they are retired, after their
        // admission is returned.
        if members.all(|(_, stopped)| *stopped)
            && let Some(consumer) = consumer.take()
        {
            tokio::task::block_in_place(|| drop(consumer));
        }
    }
}

/// Remove sources whose consumer was released and that are stopped, returning
/// their admission to the runtime. `contexts`, `queues` and `stopped` always have
/// one entry per source, so one flag list indexes all three; trailing released
/// consumer slots are dropped and the others are reused by later consumers.
fn retire_released_sources(
    runtime: &IngestionRuntime,
    contexts: &mut Vec<LoopContext>,
    queues: &mut NativeQueues,
    stopped: &mut Vec<bool>,
    consumers: &mut NativeConsumers,
) {
    let retired: Vec<bool> = contexts
        .iter()
        .zip(stopped.iter())
        .map(|(ctx, stopped)| *stopped && consumers[ctx.consumer_slot].is_none())
        .collect();
    if retired.iter().any(|retired| *retired) {
        let mut index = 0;
        contexts.retain(|ctx| {
            let keep = !retired[index];
            index += 1;
            if !keep {
                runtime.release_partition(ctx);
            }
            keep
        });
        let mut index = 0;
        queues.retain(|_| {
            index += 1;
            !retired[index - 1]
        });
        let mut index = 0;
        stopped.retain(|_| {
            index += 1;
            !retired[index - 1]
        });
    }
    // Every source of a released consumer was retired above.
    while consumers.last().is_some_and(Option::is_none) {
        consumers.pop();
    }
}

fn stop_table(contexts: &[LoopContext], stopped: &mut [bool], table: &str) {
    for (ctx, stopped) in contexts.iter().zip(stopped) {
        if ctx.config.table_name == table {
            *stopped = true;
        }
    }
}

fn same_replay_source(a: &IngestionConfig, b: &IngestionConfig) -> bool {
    a.table_name == b.table_name
        && a.topic == b.topic
        && a.kafka_brokers == b.kafka_brokers
        && a.group_id == b.group_id
}

/// A streaming ingestion task for a single Kafka partition.
///
/// Created via [`IngestionTask::start`], which registers this partition in the
/// finite node pool. [`IngestionRuntime::start`] runs one round-robin dispatcher
/// and one processing/persistence lane. The source stops cooperatively when
/// [`IngestionTask::shutdown`] is called.
#[derive(Debug)]
pub struct IngestionTask {
    manual_flush_requested: Arc<AtomicU64>,
    shutdown: Arc<AtomicBool>,
    stats: Arc<IngestionStats>,
    completed: Arc<AtomicBool>,
    abort: Arc<AtomicBool>,
}

impl IngestionTask {
    /// Create and start an ingestion task for a single Kafka partition.
    ///
    /// Registers the partition's writer in the preadmitted node pool. The
    /// runtime later creates one consumer per replay source, assigns all its
    /// partition queues from the writer's saved offsets and starts the shared
    /// dispatcher.
    ///
    /// # Errors
    /// The runtime has shut down, or the partition already has a source.
    pub fn start(
        config: IngestionConfig,
        writer: PartitionWriter,
        health_registry: HealthRegistry,
        shutdown: &Arc<AtomicBool>,
        runtime: &Arc<IngestionRuntime>,
    ) -> Result<Self> {
        let shutdown = Arc::clone(shutdown);
        // A resumed partition has read up to its commit, so `.status` carries
        // both offsets across a stop or restart.
        let stats = Arc::new(IngestionStats::new(
            writer.stats(),
            writer.saved_offset().unwrap_or(-1),
        ));
        let completed = Arc::new(AtomicBool::new(false));
        let abort = Arc::new(AtomicBool::new(false));
        let manual_flush_requested = Arc::new(AtomicU64::new(0));

        let ctx = LoopContext {
            manual_flush_requested: Arc::clone(&manual_flush_requested),
            shutdown: Arc::clone(&shutdown),
            completed: Arc::clone(&completed),
            abort: Arc::clone(&abort),
            seal_hold: AtomicBool::new(false),
            consumer_slot: 0,
            stats: Arc::clone(&stats),
            config,
            deser_schema: Arc::clone(writer.table().input_schema()),
            partition: writer.partition(),
            writer,
            health_registry,
        };

        runtime.register(ctx)?;

        Ok(Self {
            manual_flush_requested,
            shutdown,
            stats,
            completed,
            abort,
        })
    }

    /// Signal the ingestion loop to stop, flush remaining data, and wait for
    /// the task to complete.
    pub fn request_shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
    }

    /// Abort this partition for a DROP: the dispatcher retires it without its
    /// final drain or another seal. A seal already in flight may still commit;
    /// the DROP waits for the task and, if it is refused, rebuilds memory from
    /// Iceberg.
    pub fn abort(&self) {
        self.abort.store(true, Ordering::Release);
    }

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

    /// Abort for a DROP and wait, without a deadline, until the dispatcher has
    /// retired the task. Unsaved input belongs to the table being dropped; a
    /// seal already inside an Iceberg commit finishes that commit first.
    pub async fn abort_and_wait(&self) {
        self.request_shutdown();
        self.abort();
        while !self.completed.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Whether a DROP has aborted this task.
    #[must_use]
    pub fn is_aborted(&self) -> bool {
        self.abort.load(Ordering::Acquire)
    }

    /// Request a seal on the same bounded lane as automatic persistence.
    ///
    /// # Errors
    /// The replay source stopped or persistence failed before completion.
    pub async fn flush(&self) -> Result<()> {
        anyhow::ensure!(!self.is_shutdown(), "ingestion source has stopped");
        let request = self.manual_flush_requested.fetch_add(1, Ordering::AcqRel) + 1;
        while self.stats.manual_flush_completed.load(Ordering::Acquire) < request {
            anyhow::ensure!(
                !self.completed.load(Ordering::Acquire) && !self.stats.flush_failed(),
                "ingestion stopped before manual flush completed"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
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

    /// Whether the shutdown flag has been set.
    pub fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::Relaxed)
    }

    /// Update the health registry entry for this table.
    fn update_health(ctx: &LoopContext, f: impl FnOnce(&mut crate::health::TableHealth)) {
        if let Ok(mut registry) = ctx.health_registry.write() {
            let key = format!("{}:p{}", ctx.config.table_name, ctx.partition);
            let entry = registry
                .entry(key)
                .or_insert_with(|| crate::health::TableHealth {
                    status: "consuming".to_owned(),
                    last_flush_at: None,
                    flush_count: 0,
                    latest_offset: None,
                    partition: Some(ctx.partition),
                    error: None,
                });
            f(entry);
        }
    }

    /// Exactly one native record and one decode/append/persistence lane are
    /// outstanding. The cursor advances after one record, including hot queues.
    async fn dispatch(
        first: NativeGroup,
        mut incoming: tokio::sync::mpsc::UnboundedReceiver<NativeGroup>,
        runtime: &IngestionRuntime,
    ) {
        let mut contexts: Vec<LoopContext> = Vec::new();
        let mut queues: NativeQueues = Vec::new();
        let mut consumers: NativeConsumers = Vec::new();
        let mut stopped: Vec<bool> = Vec::new();
        let probe = ReceiverProbe::new();
        Self::admit_group(
            first,
            &mut contexts,
            &mut queues,
            &mut consumers,
            &mut stopped,
            &probe,
        )
        .await;

        loop {
            while let Ok(group) = incoming.try_recv() {
                Self::admit_group(
                    group,
                    &mut contexts,
                    &mut queues,
                    &mut consumers,
                    &mut stopped,
                    &probe,
                )
                .await;
            }
            for (index, ctx) in contexts.iter().enumerate() {
                if ctx.abort.load(Ordering::Acquire) {
                    stopped[index] = true;
                }
            }
            release_stopped_sources(&contexts, &stopped, &mut queues, &mut consumers);
            retire_released_sources(
                runtime,
                &mut contexts,
                &mut queues,
                &mut stopped,
                &mut consumers,
            );
            runtime
                .active_consumers
                .store(consumers.iter().flatten().count(), Ordering::Release);
            runtime
                .active_partition_queues
                .store(queues.iter().flatten().count(), Ordering::Release);
            if stopped.iter().all(|value| *value) {
                if runtime.closed.load(Ordering::Acquire) {
                    break;
                }
                // Nothing to serve: wait for a new source or for shutdown
                // instead of sweeping.
                tokio::select! {
                    group = incoming.recv() => match group {
                        Some(group) => {
                            Self::admit_group(
                                group,
                                &mut contexts,
                                &mut queues,
                                &mut consumers,
                                &mut stopped,
                                &probe,
                            )
                            .await;
                        }
                        None => break,
                    },
                    () = runtime.closed_signal.notified() => {}
                }
                continue;
            }
            let processed_data = Self::sweep(&contexts, &queues, &mut stopped, &probe).await;
            polling::finish_sweep(processed_data).await;
        }
        // Await real native queue/consumer destruction before announcing stop.
        drop(queues);
        drop(consumers);
        for ctx in contexts {
            ctx.completed.store(true, Ordering::Release);
        }
    }

    /// One round-robin pass over every live partition, serving at most one
    /// record from each. Returns whether any data was processed.
    async fn sweep(
        contexts: &[LoopContext],
        queues: &NativeQueues,
        stopped: &mut [bool],
        probe: &ReceiverProbe,
    ) -> bool {
        let mut processed_data = false;
        for index in 0..contexts.len() {
            if stopped[index] {
                continue;
            }
            let ctx = &contexts[index];
            if ctx.abort.load(Ordering::Acquire) {
                stopped[index] = true;
                continue;
            }
            let Some((consumer, queue)) = &queues[index] else {
                continue;
            };
            if !Self::service_partition(contexts, index, consumer, stopped).await {
                continue;
            }
            // Main queues can retain records fetched before partition splitting.
            // Serve one control delivery before this partition without retaining
            // an extra application queue or borrowed message.
            match Self::service_main_queue(contexts, consumer, queues, stopped, probe, false).await
            {
                Probe::Empty => {}
                Probe::Ready(()) => {
                    processed_data = true;
                    continue;
                }
                Probe::Retry => continue,
            }
            if stopped[index] {
                continue;
            }
            let Some(permit) = Self::room(contexts, index, consumer, stopped).await else {
                continue;
            };
            let record = match probe.poll(queue.recv()) {
                Probe::Ready(Ok(record)) => record,
                Probe::Ready(Err(KafkaError::PartitionEOF(_))) | Probe::Empty | Probe::Retry => {
                    continue;
                }
                Probe::Ready(Err(error)) => {
                    Self::update_health(ctx, |h| h.error = Some(error.to_string()));
                    continue;
                }
            };
            processed_data = true;
            let offset = record.offset();
            ctx.stats.source_offset.store(offset, Ordering::Relaxed);
            Self::update_health(ctx, |h| h.latest_offset = Some(offset));
            let delivery = Self::process_delivered_record(
                ctx,
                permit,
                record.payload().unwrap_or_default(),
                offset,
            );
            drop(record);
            Self::after_delivery(contexts, index, consumer, stopped, delivery).await;
        }
        processed_data
    }

    /// Leave to add the partition's next record. A save that is due runs first;
    /// `None` when the partition cannot take one now.
    async fn room<'a>(
        contexts: &'a [LoopContext],
        index: usize,
        consumer: &StreamConsumer,
        stopped: &mut [bool],
    ) -> Option<Permit<'a>> {
        let ctx = &contexts[index];
        match ctx.writer.try_ready().await {
            Ok(Some(permit)) => Some(permit),
            Ok(None) => {
                ctx.seal_hold.store(true, Ordering::Release);
                Self::pause(ctx, consumer, true);
                None
            }
            Err(error) => {
                Self::writer_failed(contexts, index, stopped, error);
                None
            }
        }
    }

    /// The writer itself cannot continue: stop the whole table. A writer closed
    /// by a DROP is retired by its abort flag.
    fn writer_failed(
        contexts: &[LoopContext],
        index: usize,
        stopped: &mut [bool],
        error: WriteError,
    ) {
        let ctx = &contexts[index];
        let (reason, error) = match error {
            WriteError::Closed => return,
            WriteError::Failed(error) => ("persistence_failed", error),
            other => ("internal", other.into()),
        };
        Self::fail(ctx, reason, &error);
        stop_table(contexts, stopped, &ctx.config.table_name);
    }

    /// Save a segment the delivered record filled, or pause the partition while
    /// the table is busy saving.
    async fn after_delivery(
        contexts: &[LoopContext],
        index: usize,
        consumer: &StreamConsumer,
        stopped: &mut [bool],
        delivery: Delivery,
    ) {
        let ctx = &contexts[index];
        match delivery {
            Delivery::Continue => {}
            Delivery::Stopped => stopped[index] = true,
            Delivery::OffsetWentBack { offset, last } => {
                Self::stop_for_offset(contexts, index, stopped, offset, last).await;
            }
        }
        if stopped[index] || ctx.abort.load(Ordering::Acquire) {
            Self::pause(ctx, consumer, true);
            return;
        }
        Self::pause(ctx, consumer, false);
        drop(Self::room(contexts, index, consumer, stopped).await);
    }

    /// Take over a freshly activated group: serve its pre-split main-queue
    /// records first, then add its partitions to the sweep.
    async fn admit_group(
        group: NativeGroup,
        contexts: &mut Vec<LoopContext>,
        queues: &mut NativeQueues,
        consumers: &mut NativeConsumers,
        stopped: &mut Vec<bool>,
        probe: &ReceiverProbe,
    ) {
        let NativeGroup {
            contexts: new_contexts,
            queues: new_queues,
            consumers: new_consumers,
        } = group;
        // Each new consumer takes a free slot, or a new one.
        let slots: Vec<usize> = new_consumers
            .into_iter()
            .map(|consumer| {
                if let Some(slot) = consumers.iter().position(Option::is_none) {
                    consumers[slot] = Some(consumer);
                    slot
                } else {
                    consumers.push(Some(consumer));
                    consumers.len() - 1
                }
            })
            .collect();
        for mut ctx in new_contexts {
            ctx.consumer_slot = slots[ctx.consumer_slot];
            contexts.push(ctx);
            stopped.push(false);
        }
        queues.extend(new_queues);
        let new_group: NativeConsumers =
            slots.iter().map(|slot| consumers[*slot].clone()).collect();
        Self::drain_startup_main(contexts, queues, &new_group, stopped, probe).await;
    }

    async fn drain_startup_main(
        contexts: &[LoopContext],
        queues: &NativeQueues,
        consumers: &NativeConsumers,
        stopped: &mut [bool],
        probe: &ReceiverProbe,
    ) {
        loop {
            let mut quiescent = true;
            let mut processed_data = false;
            for consumer in consumers.iter().flatten() {
                match Self::service_main_queue(contexts, consumer, queues, stopped, probe, true)
                    .await
                {
                    Probe::Empty => {}
                    Probe::Ready(()) => {
                        quiescent = false;
                        processed_data = true;
                    }
                    Probe::Retry => quiescent = false,
                }
            }
            if quiescent {
                break;
            }
            polling::finish_sweep(processed_data).await;
        }
    }

    async fn service_main_queue(
        contexts: &[LoopContext],
        consumer: &Arc<StreamConsumer>,
        queues: &NativeQueues,
        stopped: &mut [bool],
        probe: &ReceiverProbe,
        startup: bool,
    ) -> Probe<()> {
        for (index, queue) in queues.iter().enumerate() {
            if !stopped[index]
                && queue
                    .as_ref()
                    .is_some_and(|(source, _)| Arc::ptr_eq(source, consumer))
                && (startup || contexts[index].shutdown.load(Ordering::Acquire))
            {
                Self::service_partition(contexts, index, consumer, stopped).await;
            }
        }
        if !queues.iter().enumerate().any(|(index, queue)| {
            !stopped[index]
                && queue
                    .as_ref()
                    .is_some_and(|(source, _)| Arc::ptr_eq(source, consumer))
        }) {
            return Probe::Empty;
        }
        let record = match polling::main_probe(|| probe.poll(consumer.recv())) {
            Probe::Ready(Ok(record)) => record,
            Probe::Ready(Err(error)) => {
                tracing::warn!("Kafka control queue: {error}");
                // A consumed error/EOF is progress, not an empty queue. Older
                // data may follow it and must precede split-queue delivery.
                return Probe::Retry;
            }
            Probe::Retry => return Probe::Retry,
            Probe::Empty => return Probe::Empty,
        };
        let index = contexts.iter().enumerate().position(|(index, context)| {
            context.partition == record.partition()
                && context.config.topic == record.topic()
                && queues[index]
                    .as_ref()
                    .is_some_and(|(source, _)| Arc::ptr_eq(source, consumer))
        });
        if let Some(index) = index {
            if !stopped[index] {
                Self::process_main_record(
                    contexts,
                    index,
                    consumer,
                    stopped,
                    record.payload().unwrap_or_default(),
                    record.offset(),
                )
                .await;
            }
        } else {
            for (index, queue) in queues.iter().enumerate() {
                if queue
                    .as_ref()
                    .is_some_and(|(source, _)| Arc::ptr_eq(source, consumer))
                {
                    Self::fail(
                        &contexts[index],
                        "native_source_identity_failed",
                        &anyhow::anyhow!("main queue returned an unassigned partition"),
                    );
                    stopped[index] = true;
                }
            }
        }
        Probe::Ready(())
    }

    /// The topic gave an offset that does not follow the last one taken: it was
    /// deleted and created again, or Kafka lost records. Rows taken under a
    /// reused offset would be lost, so the table stops streaming. What it had
    /// accepted is good and is saved first.
    async fn stop_for_offset(
        contexts: &[LoopContext],
        index: usize,
        stopped: &mut [bool],
        offset: i64,
        last: i64,
    ) {
        let ctx = &contexts[index];
        let (table, topic) = (ctx.config.table_name.as_str(), ctx.config.topic.as_str());
        let partition = ctx.partition;
        if let Err((failed, error)) = Self::drain_table(contexts, table).await {
            Self::fail(&contexts[failed], "persistence_failed", &error);
        }
        let error = format!(
            "table '{table}' stopped streaming: topic '{topic}' partition {partition} returned \
             offset {offset}, which does not come after {last}, the last offset taken from it. The \
             topic was probably deleted and created again, or Kafka lost recent data. Rows already \
             in the table stay. To stream the topic as it is now, drop the table and create it again."
        );
        tracing::error!(table, partition, "{error}");
        Self::update_health(ctx, |health| {
            "offset_went_back".clone_into(&mut health.status);
            health.error = Some(error);
        });
        stop_table(contexts, stopped, table);
    }

    /// Ingest one record already taken from a consumer's main queue. A held
    /// partition still ingests it (at most one over the limit) and then holds
    /// again if its table is busy saving.
    async fn process_main_record(
        contexts: &[LoopContext],
        index: usize,
        consumer: &StreamConsumer,
        stopped: &mut [bool],
        payload: &[u8],
        offset: i64,
    ) {
        let ctx = &contexts[index];
        ctx.stats.source_offset.store(offset, Ordering::Relaxed);
        Self::update_health(ctx, |health| health.latest_offset = Some(offset));
        let delivery = match ctx.writer.claim().await {
            Ok(permit) => Self::process_delivered_record(ctx, permit, payload, offset),
            Err(error) => {
                Self::writer_failed(contexts, index, stopped, error);
                return;
            }
        };
        Self::after_delivery(contexts, index, consumer, stopped, delivery).await;
    }

    async fn service_partition(
        contexts: &[LoopContext],
        index: usize,
        consumer: &StreamConsumer,
        stopped: &mut [bool],
    ) -> bool {
        let ctx = &contexts[index];
        let table = ctx.config.table_name.as_str();
        if ctx.seal_hold.load(Ordering::Acquire)
            && !ctx.shutdown.load(Ordering::Acquire)
            && !ctx.abort.load(Ordering::Acquire)
        {
            return Self::service_held(contexts, index, consumer, stopped).await;
        }
        if ctx.shutdown.load(Ordering::Acquire) {
            if !ctx.abort.load(Ordering::Acquire)
                && let Err((failed, error)) = Self::drain_table(contexts, table).await
            {
                Self::fail(&contexts[failed], "persistence_failed", &error);
                stop_table(contexts, stopped, &contexts[failed].config.table_name);
            }
            stopped[index] = true;
            return false;
        }
        let requested = ctx.manual_flush_requested.load(Ordering::Acquire);
        if requested > ctx.stats.manual_flush_completed.load(Ordering::Acquire) {
            if let Err((failed, error)) = Self::drain_table(contexts, table).await {
                Self::fail(&contexts[failed], "persistence_failed", &error);
                stop_table(contexts, stopped, &contexts[failed].config.table_name);
                return false;
            }
            ctx.stats
                .manual_flush_completed
                .store(requested, Ordering::Release);
        }
        Self::pause(ctx, consumer, false);
        // Time-triggered drain must not depend on another Kafka record.
        Self::room(contexts, index, consumer, stopped)
            .await
            .is_some()
    }

    /// A partition waiting for a busy save. It stays paused until the writer has
    /// room again.
    async fn service_held(
        contexts: &[LoopContext],
        index: usize,
        consumer: &StreamConsumer,
        stopped: &mut [bool],
    ) -> bool {
        let ctx = &contexts[index];
        if Self::room(contexts, index, consumer, stopped)
            .await
            .is_none()
        {
            return false;
        }
        ctx.seal_hold.store(false, Ordering::Release);
        Self::pause(ctx, consumer, false);
        true
    }

    fn process_delivered_record(
        ctx: &LoopContext,
        permit: Permit<'_>,
        payload: &[u8],
        offset: i64,
    ) -> Delivery {
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
            Self::process_record(ctx, permit, payload, offset)
        }));
        let (reason, error) = match result {
            Ok(Ok(())) => return Delivery::Continue,
            Ok(Err(error)) => {
                if error.downcast_ref::<RecordCannotFit>().is_some() {
                    ("record_cannot_fit", error)
                } else if error.downcast_ref::<MalformedInput>().is_some() {
                    // Documented malformed-input skipping is not a task failure.
                    ctx.stats.errors.fetch_add(1, Ordering::Relaxed);
                    Self::update_health(ctx, |h| h.error = Some(format!("{error:#}")));
                    return Delivery::Continue;
                } else {
                    match error.downcast::<WriteError>() {
                        Ok(WriteError::OffsetNotIncreasing { offset, last }) => {
                            return Delivery::OffsetWentBack { offset, last };
                        }
                        Ok(error) => ("publication_failed", error.into()),
                        Err(error) => ("publication_failed", error),
                    }
                }
            }
            Err(_) => (
                "error",
                anyhow::anyhow!("ingestion processing panic; offset remains replayable"),
            ),
        };
        // What the partition has not saved is left to be read again.
        ctx.writer.abandon();
        Self::fail(ctx, reason, &error);
        Delivery::Stopped
    }

    /// Persist the admitted rows of every partition of one table, and only that
    /// table: a stop or manual flush of one table never seals another table's
    /// mutable segment.
    async fn drain_table(
        contexts: &[LoopContext],
        table: &str,
    ) -> std::result::Result<(), (usize, anyhow::Error)> {
        for (index, ctx) in contexts.iter().enumerate() {
            if ctx.config.table_name != table
                || ctx.stats.flush_failed()
                || ctx.abort.load(Ordering::Acquire)
            {
                continue;
            }
            match ctx.writer.flush().await {
                Ok(()) | Err(WriteError::Closed) => {}
                Err(error) => return Err((index, error.into())),
            }
        }
        Ok(())
    }

    fn pause(ctx: &LoopContext, consumer: &StreamConsumer, paused: bool) {
        let mut partitions = TopicPartitionList::new();
        partitions.add_partition(&ctx.config.topic, ctx.partition);
        let result = if paused {
            consumer.pause(&partitions)
        } else {
            consumer.resume(&partitions)
        };
        if let Err(error) = result {
            tracing::warn!("Kafka pause/resume failed: {error}");
        }
    }

    fn fail(ctx: &LoopContext, reason: &str, error: &anyhow::Error) {
        ctx.stats.failed.store(true, Ordering::Relaxed);
        Self::update_health(ctx, |h| {
            reason.clone_into(&mut h.status);
            h.error = Some(format!("{error:#}"));
        });
        tracing::error!(table=%ctx.config.table_name, partition=ctx.partition, reason, "{error:#}");
    }

    fn process_record(
        ctx: &LoopContext,
        permit: Permit<'_>,
        payload: &[u8],
        offset: i64,
    ) -> Result<()> {
        let (batch, errors) =
            deserialize_json_batch(&[payload], &ctx.deser_schema).map_err(MalformedInput)?;
        ctx.stats
            .errors
            .fetch_add(u64::try_from(errors)?, Ordering::Relaxed);
        if batch.num_rows() == 0 {
            return Ok(());
        }
        match permit.append(&batch, offset) {
            Ok(()) => {}
            Err(WriteError::Rejected(error)) => return Err(MalformedInput(error).into()),
            Err(WriteError::TooLarge { required, limit }) => {
                return Err(RecordCannotFit {
                    table: ctx.config.table_name.clone(),
                    topic: ctx.config.topic.clone(),
                    partition: ctx.partition,
                    offset,
                    required,
                    limit,
                }
                .into());
            }
            Err(error) => return Err(error.into()),
        }
        Self::update_health(ctx, |h| "consuming".clone_into(&mut h.status));
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shutdown_flag_default_is_false() {
        let shutdown = Arc::new(AtomicBool::new(false));
        assert!(
            !shutdown.load(Ordering::Relaxed),
            "shutdown flag should default to false"
        );
    }

    #[test]
    fn shutdown_flag_can_be_set_and_read() {
        let shutdown = Arc::new(AtomicBool::new(false));
        assert!(!shutdown.load(Ordering::Relaxed), "should start as false");

        shutdown.store(true, Ordering::Relaxed);
        assert!(
            shutdown.load(Ordering::Relaxed),
            "should be true after setting"
        );
    }

    #[test]
    fn shutdown_flag_visible_across_clones() {
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_clone = Arc::clone(&shutdown);

        shutdown.store(true, Ordering::Relaxed);
        assert!(
            shutdown_clone.load(Ordering::Relaxed),
            "clone should see the updated value"
        );
    }

    fn new_stats() -> IngestionStats {
        IngestionStats::new(Arc::new(PartitionStats::new(None)), -1)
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

    // -- panic recovery tests --

    /// Verify that `catch_unwind` captures panics from the kind of
    /// synchronous processing code used in the ingestion loop (index
    /// access, unwrap, arithmetic). The consumer loop wraps its sync
    /// processing path in `catch_unwind(AssertUnwindSafe(..))` — this
    /// test ensures the pattern actually catches panics and allows the
    /// caller to continue.
    #[test]
    fn catch_unwind_captures_processing_panics() {
        // Simulate a panic inside the processing closure.
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| -> bool {
            // Simulate an index-out-of-bounds panic like those that
            // can occur during deserialization or transform.
            let v: Vec<i32> = vec![1, 2, 3];
            let _x = v[99]; // panics
            true
        }));

        assert!(result.is_err(), "catch_unwind should capture the panic");

        // Verify we can extract a message from the panic payload.
        if let Err(payload) = result {
            let msg = if let Some(s) = payload.downcast_ref::<&str>() {
                (*s).to_owned()
            } else if let Some(s) = payload.downcast_ref::<String>() {
                s.clone()
            } else {
                "unknown panic".to_owned()
            };
            assert!(!msg.is_empty(), "panic message should be extractable",);
        }
    }

    /// Verify that a successful closure execution after catch_unwind
    /// returns Ok with the inner value (the "happy path").
    #[test]
    fn catch_unwind_returns_ok_on_success() {
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| -> bool {
            // Normal processing — no panic.
            true
        }));

        assert!(
            result.is_ok(),
            "catch_unwind should return Ok when no panic occurs"
        );
        assert!(
            result.unwrap(),
            "inner value should be true for successful processing",
        );
    }

    fn task_stub(completed: bool, flush_failed: bool) -> Arc<IngestionTask> {
        let stats = new_stats();
        if flush_failed {
            stats.failed.store(true, Ordering::Relaxed);
        }
        Arc::new(IngestionTask {
            manual_flush_requested: Arc::new(AtomicU64::new(0)),
            shutdown: Arc::new(AtomicBool::new(false)),
            stats: Arc::new(stats),
            completed: Arc::new(AtomicBool::new(completed)),
            abort: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Aborting a task returns once the dispatcher marks it completed, without
    /// a deadline.
    #[tokio::test]
    async fn abort_and_wait_returns_once_the_task_completes() {
        let task = task_stub(false, false);
        let observed = Arc::clone(&task);
        let dispatcher = tokio::spawn(async move {
            while !observed.is_aborted() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            observed.completed.store(true, Ordering::Release);
        });
        tokio::time::timeout(Duration::from_secs(1), task.abort_and_wait())
            .await
            .expect("an aborted task ends");
        dispatcher.await.unwrap();
        assert!(task.is_completed());
    }
}
