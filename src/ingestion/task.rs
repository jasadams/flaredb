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

use crate::memory_budget::{Budget, OwnedMutableBytes, Reservation};
use rdkafka::consumer::DefaultConsumerContext;
use rdkafka::consumer::stream_consumer::StreamPartitionQueue;
use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::Duration;

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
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
use super::mutable_segment::MutableSegment;
use super::transform::{TransformConfig, apply_transforms};
use crate::catalog::Catalog;
use crate::health::HealthRegistry;
use crate::upsert::manager::PartitionUpsertManager;

/// Maximum number of attempts for `seal_segment()` (initial + retries).
/// With exponential backoff (1s, 2s, 4s), this gives 3 retry delays.
const MAX_FLUSH_RETRIES: u32 = 4;

/// Tracks ingestion statistics for monitoring and diagnostics.
#[derive(Debug)]
pub struct IngestionStats {
    /// Total rows successfully ingested.
    rows_ingested: AtomicU64,
    source_offset: AtomicI64,
    durable_offset: AtomicI64,
    /// Total rows that failed deserialization.
    errors: AtomicU64,
    /// Number of flushes completed.
    flushes: AtomicU64,
    /// Whether a flush failed after all retries, causing consumption to stop.
    flush_failed: AtomicBool,
    manual_flush_completed: AtomicU64,
    capacity_pauses: AtomicU64,
}

impl IngestionStats {
    pub fn source_offset(&self) -> i64 {
        self.source_offset.load(Ordering::Relaxed)
    }
    pub fn capacity_pauses(&self) -> u64 {
        self.capacity_pauses.load(Ordering::Relaxed)
    }
    pub fn durable_offset(&self) -> i64 {
        self.durable_offset.load(Ordering::Relaxed)
    }

    const fn new() -> Self {
        Self {
            rows_ingested: AtomicU64::new(0),
            source_offset: AtomicI64::new(-1),
            durable_offset: AtomicI64::new(-1),
            errors: AtomicU64::new(0),
            flushes: AtomicU64::new(0),
            flush_failed: AtomicBool::new(false),
            manual_flush_completed: AtomicU64::new(0),
            capacity_pauses: AtomicU64::new(0),
        }
    }

    /// Total rows successfully ingested (relaxed read).
    pub fn rows_ingested(&self) -> u64 {
        self.rows_ingested.load(Ordering::Relaxed)
    }

    /// Total rows that failed deserialization (relaxed read).
    pub fn errors(&self) -> u64 {
        self.errors.load(Ordering::Relaxed)
    }

    /// Number of segment flushes completed (relaxed read).
    pub fn flushes(&self) -> u64 {
        self.flushes.load(Ordering::Relaxed)
    }

    /// Whether a flush failed after all retries, causing consumption to stop (relaxed read).
    pub fn flush_failed(&self) -> bool {
        self.flush_failed.load(Ordering::Relaxed)
    }
}

/// Shared state for the ingestion loop, bundled to keep function signatures
/// clean (avoids `clippy::too_many_arguments`).
/// The table's index/write config read from the catalog at flush time (star-tree,
/// inverted, bloom, range, sorted, no-dictionary). Bundled so `flush_segment` reads it in
/// one helper call.
struct FlushIndexConfig {
    star_tree_config: Option<crate::star_tree::StarTreeConfig>,
    inverted_index_columns: Option<Vec<String>>,
    bloom_filter_columns: Option<Vec<crate::catalog::BloomFilterColumnConfig>>,
    range_index_columns: Option<Vec<String>>,
    sorted_column: Option<String>,
    no_dictionary_columns: Option<Vec<String>>,
}

#[cfg(test)]
#[derive(Debug)]
struct PersistenceBarrier {
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
}
#[cfg(test)]
impl PersistenceBarrier {
    fn new() -> Self {
        Self {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
        }
    }
}

struct LoopContext {
    #[cfg(test)]
    persistence_barrier: Mutex<Option<Arc<PersistenceBarrier>>>,
    /// Pause the next delivered record before the emergency check, so a test
    /// can enter it with Critical pressure and another table aborted.
    #[cfg(test)]
    emergency_barrier: Mutex<Option<Arc<PersistenceBarrier>>>,
    /// Pause the next delivered record before its admission, so a test can set
    /// another table's abort while this partition is inside the sweep.
    #[cfg(test)]
    admission_barrier: Mutex<Option<Arc<PersistenceBarrier>>>,
    #[cfg(test)]
    fail_point: AtomicU8,
    manual_flush_requested: Arc<AtomicU64>,
    shutdown: Arc<AtomicBool>,
    completed: Arc<AtomicBool>,
    /// Set by a DROP: the dispatcher retires this partition without its final
    /// drain or another seal.
    abort: Arc<AtomicBool>,
    /// Registry and baseline bytes the runtime held when this partition was
    /// admitted: a lower bound used only for the early oversize check; the
    /// ledger admission is the authority.
    fixed_bytes_at_admission: usize,
    /// The source baseline this partition added to the runtime's total.
    admitted_source_baseline: usize,
    /// Index of this partition's consumer in the dispatcher's consumer list.
    consumer_slot: usize,
    stats: Arc<IngestionStats>,
    config: IngestionConfig,
    native_uuid: String,
    schema: SchemaRef,
    deser_schema: SchemaRef,
    /// The live partition source. A seal switches this to a fresh empty
    /// successor and retires the old segment from the published snapshot. The
    /// successor's managed baseline is charged on its first append.
    segment: RwLock<Arc<MutableSegment>>,
    catalog: Arc<std::sync::RwLock<Catalog>>,
    data_dir: PathBuf,
    partition: i32,
    table_provider: Arc<super::mutable_table_provider::MutableTableProvider>,
    /// Optional transform configs for deriving columns during ingestion.
    transforms: Option<Vec<TransformConfig>>,
    /// Optional upsert manager for primary-key deduplication. `None` for
    /// append-only tables. Wrapped in `Arc<Mutex<>>` so the same manager can
    /// be shared with the PK index registry for query-time lookups.
    upsert_manager: Option<Arc<std::sync::Mutex<PartitionUpsertManager>>>,
    /// Shared health registry for reporting ingestion status to the
    /// `/health` endpoint.
    health_registry: HealthRegistry,
    /// Shared pressure level set by [`super::memory_pressure::MemoryPressureMonitor`]
    /// when process RSS approaches the memory limit. When
    /// [`PressureLevel::Critical`], the ingestion loop triggers an emergency
    /// flush and pauses consumption. Ordinary control uses managed admission.
    memory_pressure: Arc<AtomicU8>,
    /// In-memory bitmap registry for upsert invalidation: the one validity store.
    /// Bitmaps are flipped in memory during upsert processing; nothing is
    /// persisted, and startup rebuilds them from Iceberg.
    bitmap_registry: crate::bitmap_registry::BitmapRegistry,
    /// The Iceberg sink every seal commits through: the one durable copy of a
    /// sealed segment.
    iceberg_sink: std::sync::Arc<crate::iceberg_sink::IcebergSink>,
}

impl LoopContext {
    /// The partition's current mutable source.
    fn mutable_segment(&self) -> Result<Arc<MutableSegment>> {
        self.segment
            .read()
            .map(|segment| Arc::clone(&segment))
            .map_err(|error| anyhow::anyhow!("mutable segment slot poisoned: {error}"))
    }

    /// Continue the partition with an empty successor after a seal retired the
    /// previous segment from the published snapshot.
    fn set_mutable_segment(&self, next: Arc<MutableSegment>) -> Result<()> {
        *self
            .segment
            .write()
            .map_err(|error| anyhow::anyhow!("mutable segment slot poisoned: {error}"))? = next;
        Ok(())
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

/// One finite node-wide processing and persistence lane. Native Kafka queues
/// are deliberately outside retained backing accounting.
pub struct IngestionRuntime {
    budget: Budget,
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
    baseline: Mutex<Reservation>,
    /// Every partition registered and not yet retired, active or pending: a
    /// partition has at most one source.
    assigned: Mutex<std::collections::HashSet<(String, i32)>>,
    registered_partitions: AtomicUsize,
    source_baseline_bytes: AtomicUsize,
    minimum_input_capture: AtomicUsize,
    active_consumers: AtomicUsize,
    active_partition_queues: AtomicUsize,
    /// Native queue bytes admitted by the registered partitions.
    native_queue_bytes: AtomicUsize,
    completion: OwnedMutableBytes,
}

/// Native receive queue admitted for every partition, whenever its source
/// joins: the most librdkafka's queue can hold under
/// [`native_queue_settings`], in KiB.
const NATIVE_QUEUE_KIB: usize = 256;

/// Heap bytes librdkafka holds per queued message beyond its value, charged
/// as 1 KiB: the fetch op (320 B as allocated), the message's share of its
/// response's overhead (a 512 B `rd_kafka_buf_t`, two 72 B segments and the
/// protocol and batch headers) and its framing and key up to about 500 B. Keys
/// are not separate allocations. librdkafka's byte limit counts values only,
/// so this is charged per message in [`native_queue_worst_case_bytes`].
const NATIVE_MESSAGE_OVERHEAD_BYTES: usize = 1024;

/// Smallest record, framing included, the admitted figure holds for. Below it
/// a fetch response carries more messages than the overhead charged here, and
/// the remainder is FLA-248's: records under 300 B, large keys, compressed batches
/// (decompressed after the broker's limit) and a producer batch larger than
/// the fetch limit, which the broker returns whole.
const NATIVE_RECORD_FLOOR_BYTES: usize = 300;

/// Most messages queued before librdkafka stops fetching
/// (`queued.min.messages`). The byte limit below is reached first by records
/// of about 590 B or more (47,000 / 80), so this cap binds for smaller ones.
const NATIVE_QUEUE_MAX_MESSAGES: usize = 80;

/// Largest fetch response for one partition, in bytes. A message larger than
/// this is still delivered whole by the broker.
const NATIVE_FETCH_BYTES: usize = 24 * 1024;

/// Messages one response can carry at the record floor.
const NATIVE_RESPONSE_MAX_MESSAGES: usize = NATIVE_FETCH_BYTES.div_ceil(NATIVE_RECORD_FLOOR_BYTES);

/// Value bytes librdkafka queues before it stops fetching
/// (`queued.max.messages.kbytes`, which librdkafka counts in units of 1000
/// bytes): what remains of the admitted [`NATIVE_QUEUE_KIB`] after the
/// overhead of a full queue plus a full response, the response itself and the
/// partly consumed response buffer that stays pinned by its queued messages.
const NATIVE_QUEUE_VALUE_KB: usize = (NATIVE_QUEUE_KIB * 1024
    - 2 * NATIVE_FETCH_BYTES
    - (NATIVE_QUEUE_MAX_MESSAGES + NATIVE_RESPONSE_MAX_MESSAGES) * NATIVE_MESSAGE_OVERHEAD_BYTES)
    / 1000;

/// Pause, in ms, before librdkafka fetches again after a partition's queue hit
/// its limit. The default is 1000 ms, which with a queue this small throttled
/// ingest to a few thousand records per second (FLA-214). A full queue drains
/// in about 2-5 ms at the measured rate, so the pause must stay well under
/// that or the ingest lane runs dry; 1 ms wakes the fetch thread at most 1000
/// times a second per full queue.
const NATIVE_FETCH_BACKOFF_MS: &str = "1";

/// librdkafka settings that size a partition's native queue and its fetches.
///
/// For records of at least [`NATIVE_RECORD_FLOOR_BYTES`] what the queue can
/// hold is [`native_queue_worst_case_bytes`], within the admitted
/// [`NATIVE_QUEUE_KIB`]. Not bounded by any consumer setting (FLA-248): records
/// under 300 B, large keys, compressed batches and a producer batch larger than the
/// fetch limit.
fn native_queue_settings() -> [(&'static str, String); 6] {
    let fetch_bytes = NATIVE_FETCH_BYTES.to_string();
    [
        ("queued.min.messages", NATIVE_QUEUE_MAX_MESSAGES.to_string()),
        (
            "queued.max.messages.kbytes",
            NATIVE_QUEUE_VALUE_KB.to_string(),
        ),
        ("fetch.queue.backoff.ms", NATIVE_FETCH_BACKOFF_MS.to_owned()),
        ("fetch.message.max.bytes", fetch_bytes.clone()),
        ("fetch.max.bytes", fetch_bytes.clone()),
        // librdkafka requires fetch.max.bytes >= message.max.bytes.
        ("message.max.bytes", fetch_bytes),
    ]
}

/// What a partition's queue holds at the record floor: queued value bytes, the
/// 1 KiB overhead of each queued message and of each message of a full response, the response, and
/// one partly consumed response buffer pinned by its queued messages.
#[cfg(test)]
const fn native_queue_worst_case_bytes() -> usize {
    NATIVE_QUEUE_VALUE_KB * 1000
        + (NATIVE_QUEUE_MAX_MESSAGES + NATIVE_RESPONSE_MAX_MESSAGES) * NATIVE_MESSAGE_OVERHEAD_BYTES
        + 2 * NATIVE_FETCH_BYTES
}

/// The node's native queue allowance: `min(64 MiB, cap / 4)`. Each partition
/// admits [`NATIVE_QUEUE_KIB`] against it, so 256 partitions fit an
/// ingestion budget of 256 MiB or more and 64 fit the 64 MiB minimum.
fn native_queue_allowance(cap: usize) -> usize {
    (64 * 1024 * 1024_usize).min(cap / 4)
}

/// Directory bytes one registered partition occupies in the runtime.
const fn partition_entry_bytes() -> usize {
    std::mem::size_of::<LoopContext>()
        + std::mem::size_of::<
            Option<(
                Arc<StreamConsumer>,
                StreamPartitionQueue<DefaultConsumerContext>,
            )>,
        >()
        + std::mem::size_of::<Option<Arc<StreamConsumer>>>()
        + std::mem::size_of::<bool>()
}

impl std::fmt::Debug for IngestionRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IngestionRuntime")
            .field("limit", &self.budget.limit())
            .finish_non_exhaustive()
    }
}

impl IngestionRuntime {
    /// Admit the completion workspace before intake. Registry slots and source
    /// baselines are admitted as sources join.
    ///
    /// # Errors
    /// The completion workspace does not fit the budget.
    pub fn new(budget: Budget) -> Result<Self> {
        let minimum = 256 * 1024_usize;
        anyhow::ensure!(
            minimum <= budget.limit(),
            "ingestion startup cannot fit: completion={minimum} cap={}",
            budget.limit()
        );
        let baseline =
            budget.try_reserve_class(0, crate::memory_budget::AllocationClass::RuntimeOverhead)?;
        let completion = budget.try_allocate_mutable_class(
            minimum,
            crate::memory_budget::AllocationClass::RuntimeOverhead,
        )?;
        let pending = Vec::new();
        let (incoming, incoming_rx) = tokio::sync::mpsc::unbounded_channel();
        Ok(Self {
            budget,
            pending: Mutex::new(pending),
            handle: Mutex::new(None),
            incoming,
            incoming_rx: Mutex::new(Some(incoming_rx)),
            closed: AtomicBool::new(false),
            closed_signal: tokio::sync::Notify::new(),
            registration: Mutex::new(()),
            baseline: Mutex::new(baseline),
            assigned: Mutex::new(std::collections::HashSet::new()),
            registered_partitions: AtomicUsize::new(0),
            source_baseline_bytes: AtomicUsize::new(0),
            minimum_input_capture: AtomicUsize::new(0),
            active_consumers: AtomicUsize::new(0),
            active_partition_queues: AtomicUsize::new(0),
            native_queue_bytes: AtomicUsize::new(0),
            completion,
        })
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

    pub fn budget(&self) -> Budget {
        self.budget.clone()
    }

    /// Report retained backing and the bounded runtime components.
    ///
    /// # Errors
    /// The shared ledger could not be read without blocking.
    pub fn diagnostics(&self) -> Result<String> {
        let sample = self.budget.try_component_snapshot()?;
        let snapshot = sample.group;
        let components = sample.components;
        Ok(format!(
            "Ingestion cap={} used={} peak={} registry={} source_baseline={} completion={} minimum_input_capture={} partition_slots={} consumers={} partition_queues={} native_queue_allowance={} native_queue_admitted={} per_queue_kib={} processing_lanes=1 components={components:?}; native decoding, storage/sealing, PK/validity and runtime control metadata are unmanaged",
            self.budget.limit(),
            snapshot.used,
            snapshot.peak,
            self.baseline_bytes()?,
            self.source_baseline_bytes.load(Ordering::Acquire),
            self.completion.as_slice().len(),
            self.minimum_input_capture.load(Ordering::Acquire),
            self.registered_partitions.load(Ordering::Acquire),
            self.active_consumers.load(Ordering::Acquire),
            self.active_partition_queues.load(Ordering::Acquire),
            native_queue_allowance(self.budget.limit()),
            self.native_queue_bytes.load(Ordering::Acquire),
            NATIVE_QUEUE_KIB,
        ))
    }

    fn baseline_bytes(&self) -> Result<usize> {
        Ok(self
            .baseline
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion baseline poisoned: {e}"))?
            .bytes())
    }

    /// Whether `partitions` more partitions of a table with this schema fit the
    /// ingestion budget, beside everything already registered.
    ///
    /// # Errors
    /// The registered partitions, source baselines and completion workspace no longer
    /// fit the budget.
    pub fn check_registration(
        &self,
        partitions: usize,
        source_baseline_bytes: usize,
        minimum_input_capture: usize,
    ) -> Result<()> {
        let registered = self.registered_partitions.load(Ordering::Acquire);
        let directory = registered
            .checked_add(partitions)
            .and_then(|total| total.checked_mul(partition_entry_bytes()))
            .context("ingestion registry size overflow")?;
        let required = directory
            .checked_add(self.source_baseline_bytes.load(Ordering::Acquire))
            .and_then(|bytes| bytes.checked_add(source_baseline_bytes))
            .and_then(|bytes| bytes.checked_add(self.completion.as_slice().len()))
            .and_then(|bytes| {
                bytes.checked_add(
                    self.minimum_input_capture
                        .load(Ordering::Acquire)
                        .max(minimum_input_capture),
                )
            })
            .context("ingestion registration requirement overflow")?;
        anyhow::ensure!(
            required <= self.budget.limit(),
            "ingestion source cannot fit: registered_partitions={registered} adding={partitions} required={required} cap={}",
            self.budget.limit()
        );
        let queues = partitions
            .checked_mul(NATIVE_QUEUE_KIB * 1024)
            .and_then(|bytes| bytes.checked_add(self.native_queue_bytes.load(Ordering::Acquire)))
            .context("native queue requirement overflow")?;
        anyhow::ensure!(
            queues <= native_queue_allowance(self.budget.limit()),
            "ingestion source cannot fit: native partition queues need {queues} bytes of the {} byte allowance (registered_partitions={registered} adding={partitions})",
            native_queue_allowance(self.budget.limit())
        );
        Ok(())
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

    /// Admit one more partition: its directory slot and the source baseline its
    /// mutable segment holds. Returns the registry bytes held after admission
    /// and the source baseline this partition added.
    fn admit_partition(&self, ctx: &LoopContext) -> Result<(usize, usize)> {
        let source_baseline =
            crate::ingestion::mutable_segment::MutableSegment::managed_baseline_bytes(&ctx.schema)?;
        let minimum_capture =
            crate::ingestion::mutable_segment::MutableSegment::minimum_managed_input_capture(
                &ctx.schema,
            )?;
        let mut baseline = self
            .baseline
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion baseline poisoned: {e}"))?;
        baseline.try_grow(partition_entry_bytes())?;
        self.minimum_input_capture
            .fetch_max(minimum_capture, Ordering::AcqRel);
        self.registered_partitions.fetch_add(1, Ordering::AcqRel);
        self.native_queue_bytes
            .fetch_add(NATIVE_QUEUE_KIB * 1024, Ordering::AcqRel);
        self.source_baseline_bytes
            .fetch_add(source_baseline, Ordering::AcqRel);
        Ok((baseline.bytes(), source_baseline))
    }

    /// Return the admission of one partition whose source was removed, exactly
    /// as it was admitted.
    fn release_partition(&self, ctx: &LoopContext) {
        self.registered_partitions.fetch_sub(1, Ordering::AcqRel);
        self.native_queue_bytes
            .fetch_sub(NATIVE_QUEUE_KIB * 1024, Ordering::AcqRel);
        self.source_baseline_bytes
            .fetch_sub(ctx.admitted_source_baseline, Ordering::AcqRel);
        match self.baseline.lock() {
            Ok(mut baseline) => {
                if let Err(error) = baseline.shrink(partition_entry_bytes()) {
                    tracing::warn!("ingestion registry accounting out of step: {error}");
                }
            }
            Err(error) => tracing::warn!("ingestion baseline poisoned on release: {error}"),
        }
        match self.assigned.lock() {
            Ok(mut assigned) => {
                assigned.remove(&(ctx.config.table_name.clone(), ctx.partition));
            }
            Err(error) => tracing::warn!("ingestion assignments poisoned on release: {error}"),
        }
    }

    fn register(&self, mut ctx: LoopContext) -> Result<()> {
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
        let baseline =
            crate::ingestion::mutable_segment::MutableSegment::managed_baseline_bytes(&ctx.schema)?;
        self.check_registration(
            1,
            baseline,
            crate::ingestion::mutable_segment::MutableSegment::minimum_managed_input_capture(
                &ctx.schema,
            )?,
        )?;
        let (baseline, source_baseline) = self.admit_partition(&ctx)?;
        ctx.admitted_source_baseline = source_baseline;
        ctx.fixed_bytes_at_admission = baseline
            + self.source_baseline_bytes.load(Ordering::Acquire)
            + self.completion.as_slice().len();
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

    /// Activate every registered source (see [`Self::start_source`] for one
    /// table's). The first call spawns the node-wide
    /// dispatcher (possibly with no source yet); later calls hand new sources
    /// to the running dispatcher, which serves them from its next sweep.
    /// Independent table checkpoints never share a consumer even when their
    /// broker/topic/group configuration matches.
    ///
    /// # Errors
    /// The runtime is shut down, or the native consumers could not be created;
    /// the sources stay registered and the next call retries them.
    #[cfg(test)]
    pub fn start(self: &Arc<Self>) -> Result<()> {
        self.activate(|_| true)
    }

    /// Activate only the registered sources of one table, so another table's
    /// stuck sources neither delay nor fail this table's.
    ///
    /// # Errors
    /// As [`Self::start`], for this table's sources.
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
        let group = match build_native_group(&mut contexts) {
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
            per_queue_kib = NATIVE_QUEUE_KIB,
            baseline = self.baseline_bytes()?,
            completion = self.completion.as_slice().len(),
            processing_lanes = 1,
            persistence_lanes = 1,
            "ingestion sources activated; native broker/in-flight/decompression and decoder scratch remain unmanaged"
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
/// partition queue per context. Every queue has the same fixed size, admitted
/// when its partition registered.
fn build_native_group(
    contexts: &mut [LoopContext],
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
        let mut client = ClientConfig::new();
        for (key, value) in native_queue_settings() {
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
                Offset::Offset(partition.mutable_segment()?.start_offset()),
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
/// Returns the number of native queue bytes released.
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

fn capacity_error(error: &anyhow::Error) -> Option<crate::memory_budget::CapacityError> {
    error
        .downcast_ref::<crate::memory_budget::CapacityError>()
        .copied()
        .or_else(
            || match error.downcast_ref::<crate::memory_budget::AllocationError>() {
                Some(crate::memory_budget::AllocationError::Capacity(capacity)) => Some(*capacity),
                _ => None,
            },
        )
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

/// What a failed admission asks the partition to do next.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AdmissionOutcome {
    /// Retry the same in-memory record now.
    Retry,
    /// Return to the dispatcher (the record is rewound) so aborted contexts can
    /// be retired and their reservations released.
    Defer,
    /// This partition or table is stopped; do not retry.
    Stopped,
}

impl IngestionTask {
    /// Create and start an ingestion task for a single Kafka partition.
    ///
    /// Registers the source partition and its durable offset in the preadmitted
    /// node pool. The runtime later creates one consumer per replay source,
    /// assigns all its partition queues and starts the shared dispatcher.
    ///
    /// If `shared_upsert_manager` is `Some`, the task uses the provided
    /// `PartitionUpsertManager` for PK deduplication. The caller is
    /// responsible for creating one shared manager, rebuilding its index
    /// from existing segments, and registering it in the PK index registry.
    /// All partitions for the same table must share the same manager.
    /// Append-only tables pass `None` and incur zero overhead.
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        config: IngestionConfig,
        schema: SchemaRef,
        mutable_segment: Arc<MutableSegment>,
        catalog: Arc<std::sync::RwLock<Catalog>>,
        data_dir: PathBuf,
        committed_offset: Option<i64>,
        partition: i32,
        table_provider: Arc<super::mutable_table_provider::MutableTableProvider>,
        transforms: Option<Vec<TransformConfig>>,
        shared_upsert_manager: Option<Arc<std::sync::Mutex<PartitionUpsertManager>>>,
        health_registry: HealthRegistry,
        memory_pressure: Arc<AtomicU8>,
        bitmap_registry: crate::bitmap_registry::BitmapRegistry,
        iceberg_sink: std::sync::Arc<crate::iceberg_sink::IcebergSink>,
        shutdown: &Arc<AtomicBool>,
        runtime: &Arc<IngestionRuntime>,
    ) -> Result<Self> {
        // Retain the generation selected when this task was created. A queued
        // seal cannot adopt a later DROP/recreate generation at publication.
        let native_uuid = catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
            .get_table(&config.table_name)
            .with_context(|| format!("ingestion table '{}' missing", config.table_name))?
            .table_uuid()
            .to_owned();

        let shutdown = Arc::clone(shutdown);
        let stats = Arc::new(IngestionStats::new());
        stats
            .durable_offset
            .store(committed_offset.unwrap_or(-1), Ordering::Relaxed);
        let completed = Arc::new(AtomicBool::new(false));
        let abort = Arc::new(AtomicBool::new(false));
        let manual_flush_requested = Arc::new(AtomicU64::new(0));

        let deser_schema = transforms.as_ref().map_or_else(
            || Arc::clone(&schema),
            |tcs| {
                let derived: std::collections::HashSet<&str> =
                    tcs.iter().map(|tc| tc.derived_column.as_str()).collect();
                let base: Vec<Arc<datafusion::arrow::datatypes::Field>> = schema
                    .fields()
                    .iter()
                    .filter(|f| !derived.contains(f.name().as_str()))
                    .cloned()
                    .collect();
                Arc::new(datafusion::arrow::datatypes::Schema::new(base))
            },
        );

        let ctx = LoopContext {
            #[cfg(test)]
            persistence_barrier: Mutex::new(None),
            #[cfg(test)]
            emergency_barrier: Mutex::new(None),
            #[cfg(test)]
            admission_barrier: Mutex::new(None),
            #[cfg(test)]
            fail_point: AtomicU8::new(0),
            manual_flush_requested: Arc::clone(&manual_flush_requested),
            shutdown: Arc::clone(&shutdown),
            completed: Arc::clone(&completed),
            abort: Arc::clone(&abort),
            fixed_bytes_at_admission: 0,
            admitted_source_baseline: 0,
            consumer_slot: 0,
            stats: Arc::clone(&stats),
            config,
            native_uuid,
            schema,
            deser_schema,
            segment: RwLock::new(mutable_segment),
            catalog,
            data_dir,
            partition,
            table_provider,
            transforms,
            upsert_manager: shared_upsert_manager,
            health_registry,
            memory_pressure,
            bitmap_registry,
            iceberg_sink,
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
            Self::process_delivered_record(
                contexts,
                index,
                consumer,
                stopped,
                record.payload().unwrap_or_default(),
                offset,
            )
            .await;
            drop(record);
            if contexts
                .iter()
                .any(|other| other.abort.load(Ordering::Acquire))
            {
                // The record was rewound (or the partition stopped); stay
                // paused and let the dispatcher retire the aborted table and
                // release its reservations before serving this one again.
                for (index, other) in contexts.iter().enumerate() {
                    if other.abort.load(Ordering::Acquire) {
                        stopped[index] = true;
                    }
                }
                Self::pause(ctx, consumer, true);
                return processed_data;
            }
            if stopped[index] {
                Self::pause(ctx, consumer, true);
                continue;
            }
            Self::pause(ctx, consumer, false);
            match Self::flush_due(ctx) {
                Ok(true) => {
                    if let Err(error) = Self::try_flush_segment(ctx).await {
                        Self::fail(ctx, "persistence_failed", &error);
                        stop_table(contexts, stopped, &ctx.config.table_name);
                    }
                }
                Ok(false) => {}
                Err(error) => {
                    Self::fail(ctx, "internal", &error);
                    stop_table(contexts, stopped, &ctx.config.table_name);
                }
            }
            if contexts.iter().any(|ctx| ctx.abort.load(Ordering::Acquire)) {
                // Return to the dispatcher so it can retire aborted contexts
                // and release their reservations before serving more input.
                for (index, ctx) in contexts.iter().enumerate() {
                    if ctx.abort.load(Ordering::Acquire) {
                        stopped[index] = true;
                    }
                }
                return processed_data;
            }
        }
        processed_data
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
                let ctx = &contexts[index];
                let offset = record.offset();
                ctx.stats.source_offset.store(offset, Ordering::Relaxed);
                Self::update_health(ctx, |health| health.latest_offset = Some(offset));
                Self::process_delivered_record(
                    contexts,
                    index,
                    consumer,
                    stopped,
                    record.payload().unwrap_or_default(),
                    offset,
                )
                .await;
                match Self::flush_due(ctx) {
                    Ok(true) => {
                        if let Err(error) = Self::try_flush_segment(ctx).await {
                            Self::fail(ctx, "persistence_failed", &error);
                            stop_table(contexts, stopped, &ctx.config.table_name);
                        }
                    }
                    Ok(false) => {}
                    Err(error) => {
                        Self::fail(ctx, "internal", &error);
                        stop_table(contexts, stopped, &ctx.config.table_name);
                    }
                }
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

    async fn service_partition(
        contexts: &[LoopContext],
        index: usize,
        consumer: &StreamConsumer,
        stopped: &mut [bool],
    ) -> bool {
        let ctx = &contexts[index];
        if ctx.shutdown.load(Ordering::Acquire) {
            if !ctx.abort.load(Ordering::Acquire)
                && let Err((failed, error)) = Self::drain_all(contexts).await
            {
                Self::fail(&contexts[failed], "persistence_failed", &error);
                stop_table(contexts, stopped, &contexts[failed].config.table_name);
            }
            stopped[index] = true;
            return false;
        }
        let requested = ctx.manual_flush_requested.load(Ordering::Acquire);
        if requested > ctx.stats.manual_flush_completed.load(Ordering::Acquire) {
            if let Err((failed, error)) = Self::drain_all(contexts).await {
                Self::fail(&contexts[failed], "persistence_failed", &error);
                stop_table(contexts, stopped, &contexts[failed].config.table_name);
                return false;
            }
            ctx.stats
                .manual_flush_completed
                .store(requested, Ordering::Release);
        }
        let emergency = super::memory_pressure::PressureLevel::from_u8(
            ctx.memory_pressure.load(Ordering::Relaxed),
        ) == super::memory_pressure::PressureLevel::Critical;
        if emergency {
            Self::pause(ctx, consumer, true);
            Self::update_health(ctx, |h| "node_emergency".clone_into(&mut h.status));
            match ctx.mutable_segment() {
                Ok(segment) if segment.num_rows() > 0 => {
                    if let Err(error) = Self::try_flush_segment(ctx).await {
                        Self::fail(ctx, "persistence_failed", &error);
                        stop_table(contexts, stopped, &ctx.config.table_name);
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    Self::fail(ctx, "internal", &error);
                    stop_table(contexts, stopped, &ctx.config.table_name);
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            return false;
        }
        Self::pause(ctx, consumer, false);
        // Time-triggered drain must not depend on another Kafka record.
        match Self::flush_due(ctx) {
            Ok(true) => {
                if let Err(error) = Self::try_flush_segment(ctx).await {
                    Self::fail(ctx, "persistence_failed", &error);
                    stop_table(contexts, stopped, &ctx.config.table_name);
                    return false;
                }
            }
            Ok(false) => {}
            Err(error) => {
                Self::fail(ctx, "internal", &error);
                stop_table(contexts, stopped, &ctx.config.table_name);
                return false;
            }
        }
        true
    }

    /// Whether returning now lets the dispatcher retire an aborted context while
    /// this partition's record stays pending (and is rewound by the caller).
    fn defer_to_retirement(contexts: &[LoopContext], index: usize, stopped: &[bool]) -> bool {
        !stopped[index]
            && !contexts[index].shutdown.load(Ordering::Acquire)
            && !contexts[index].abort.load(Ordering::Acquire)
            && contexts.iter().any(|ctx| ctx.abort.load(Ordering::Acquire))
    }

    /// Test-only: pause one delivered record before the emergency check so a
    /// test can set Critical pressure and another table's abort before it.
    #[cfg(test)]
    async fn hold_before_emergency(ctx: &LoopContext) {
        let barrier = ctx
            .emergency_barrier
            .lock()
            .expect("emergency barrier poisoned")
            .take();
        if let Some(barrier) = barrier {
            barrier.entered.notify_one();
            barrier
                .release
                .acquire()
                .await
                .expect("emergency barrier closed")
                .forget();
        }
    }

    /// Test-only: pause one delivered record after the emergency check and
    /// before admission so another table's DROP can abort mid-sweep.
    #[cfg(test)]
    async fn hold_before_admission(ctx: &LoopContext) {
        let barrier = ctx
            .admission_barrier
            .lock()
            .expect("admission barrier poisoned")
            .take();
        if let Some(barrier) = barrier {
            barrier.entered.notify_one();
            barrier
                .release
                .acquire()
                .await
                .expect("admission barrier closed")
                .forget();
        }
    }

    /// Rewind a deferred record so the next sweep re-reads it after aborted
    /// contexts have been retired and their reservations released. A seek
    /// failure fails the partition: its committed offset stays replayable
    /// rather than dropping the delivered record and advancing past it.
    fn rewind_record(
        ctx: &LoopContext,
        consumer: &StreamConsumer,
        offset: i64,
        stopped: &mut [bool],
        index: usize,
    ) {
        // An aborted table is recreated from its committed position; it must
        // not seek its own in-memory record.
        if ctx.abort.load(Ordering::Acquire) {
            stopped[index] = true;
            return;
        }
        #[cfg(test)]
        if let Err(error) = Self::inject_failure(ctx, 9) {
            Self::fail(ctx, "rewind_failed", &error);
            stopped[index] = true;
            return;
        }
        let topic = ctx.config.topic.clone();
        let partition = ctx.partition;
        let seek = tokio::task::block_in_place(|| {
            consumer.seek(
                &topic,
                partition,
                Offset::Offset(offset),
                Duration::from_secs(5),
            )
        });
        if let Err(error) = seek {
            let failure = anyhow::anyhow!(
                "failed to rewind topic={topic} partition={partition} offset={offset}: {error}"
            );
            Self::fail(ctx, "rewind_failed", &failure);
            stopped[index] = true;
            return;
        }
        Self::pause(ctx, consumer, true);
    }

    async fn process_delivered_record(
        contexts: &[LoopContext],
        index: usize,
        consumer: &StreamConsumer,
        stopped: &mut [bool],
        payload: &[u8],
        offset: i64,
    ) {
        let ctx = &contexts[index];
        loop {
            // Test-only: pause here before the emergency check, so a test can
            // enter it with Critical pressure and another table aborted.
            #[cfg(test)]
            Self::hold_before_emergency(ctx).await;
            if !Self::wait_for_emergency_clear(contexts, index, consumer, stopped).await {
                if Self::defer_to_retirement(contexts, index, stopped) {
                    Self::rewind_record(ctx, consumer, offset, stopped, index);
                }
                break;
            }
            // Test-only: pause before admission, so a test can abort another
            // table after this one passed the emergency check.
            #[cfg(test)]
            Self::hold_before_admission(ctx).await;
            let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
                Self::process_record(ctx, payload, offset)
            }));
            match result {
                Ok(Ok(())) => break,
                Ok(Err(error)) => {
                    if let Some(capacity) = capacity_error(&error) {
                        match Self::handle_admission_failure(
                            contexts, index, consumer, stopped, offset, &error, &capacity,
                        )
                        .await
                        {
                            // The record was not admitted; the loop retries it.
                            AdmissionOutcome::Retry => {}
                            AdmissionOutcome::Defer => {
                                Self::rewind_record(ctx, consumer, offset, stopped, index);
                                break;
                            }
                            AdmissionOutcome::Stopped => break,
                        }
                    } else {
                        // Documented malformed-input skipping is separate
                        // from managed-capacity failure.
                        if error.downcast_ref::<MalformedInput>().is_some() {
                            ctx.stats.errors.fetch_add(1, Ordering::Relaxed);
                            Self::update_health(ctx, |h| h.error = Some(format!("{error:#}")));
                        } else {
                            Self::fail(ctx, "publication_failed", &error);
                            stopped[index] = true;
                        }
                        break;
                    }
                }
                Err(_) => {
                    Self::fail(
                        ctx,
                        "error",
                        &anyhow::anyhow!("ingestion processing panic; offset remains replayable"),
                    );
                    stopped[index] = true;
                    break;
                }
            }
        }
    }

    async fn wait_for_emergency_clear(
        contexts: &[LoopContext],
        index: usize,
        consumer: &StreamConsumer,
        stopped: &mut [bool],
    ) -> bool {
        let ctx = &contexts[index];
        loop {
            if ctx.shutdown.load(Ordering::Acquire)
                || ctx.abort.load(Ordering::Acquire)
                || stopped[index]
            {
                return false;
            }
            if contexts
                .iter()
                .any(|other| other.abort.load(Ordering::Acquire))
            {
                // Let the dispatcher retire an aborted table so its memory is
                // released; the caller rewinds this record for the next sweep.
                return false;
            }
            if super::memory_pressure::PressureLevel::from_u8(
                ctx.memory_pressure.load(Ordering::Relaxed),
            ) != super::memory_pressure::PressureLevel::Critical
            {
                return true;
            }
            Self::pause(ctx, consumer, true);
            Self::update_health(ctx, |health| {
                "node_emergency".clone_into(&mut health.status);
            });
            if let Err((failed, error)) = Self::drain_all(contexts).await {
                Self::fail(&contexts[failed], "persistence_failed", &error);
                stop_table(contexts, stopped, &contexts[failed].config.table_name);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn handle_admission_failure(
        contexts: &[LoopContext],
        index: usize,
        consumer: &StreamConsumer,
        stopped: &mut [bool],
        offset: i64,
        error: &anyhow::Error,
        capacity: &crate::memory_budget::CapacityError,
    ) -> AdmissionOutcome {
        use crate::memory_budget::CapacityErrorKind;
        let ctx = &contexts[index];
        if ctx.abort.load(Ordering::Acquire) {
            stopped[index] = true;
            return AdmissionOutcome::Stopped;
        }
        if capacity.kind == CapacityErrorKind::Contended {
            Self::update_health(ctx, |h| "admission_contention".clone_into(&mut h.status));
            tokio::task::yield_now().await;
            return AdmissionOutcome::Retry;
        }
        if !matches!(
            capacity.kind,
            CapacityErrorKind::Saturated | CapacityErrorKind::Oversized
        ) {
            Self::fail(ctx, "error", error);
            stopped[index] = true;
            return AdmissionOutcome::Stopped;
        }
        ctx.stats.capacity_pauses.fetch_add(1, Ordering::Relaxed);
        Self::pause(ctx, consumer, true);
        Self::update_health(ctx, |h| "ingestion_capacity".clone_into(&mut h.status));
        // Source input in another partition can consume this row's capacity;
        // drain every reclaimable, non-aborted source serially before
        // classifying an oversized record or a reader pin. An aborted table is
        // not drainable work.
        let mut any_rows = false;
        for other in contexts {
            if other.abort.load(Ordering::Acquire) || other.stats.flush_failed() {
                continue;
            }
            match other.mutable_segment() {
                Ok(segment) if segment.num_rows() > 0 => {
                    any_rows = true;
                    break;
                }
                Ok(_) => {}
                Err(error) => {
                    Self::fail(other, "internal", &error);
                    stopped[index] = true;
                    return AdmissionOutcome::Stopped;
                }
            }
        }
        if any_rows {
            if let Err((failed, seal_error)) = Self::drain_all(contexts).await {
                Self::fail(&contexts[failed], "persistence_failed", &seal_error);
                stop_table(contexts, stopped, &contexts[failed].config.table_name);
                stopped[index] = true;
                return AdmissionOutcome::Stopped;
            }
            if capacity.kind != CapacityErrorKind::Oversized {
                // Capacity was released; retry the record now. An oversized
                // record still cannot fit and is failed below, after the
                // partition's earlier admitted rows were sealed.
                return AdmissionOutcome::Retry;
            }
        }
        if stopped[index] {
            return AdmissionOutcome::Stopped;
        }
        if capacity.kind == CapacityErrorKind::Oversized {
            let failure = anyhow::anyhow!(
                "record cannot fit topic={} partition={} offset={} required={} cap={}: {error:#}",
                ctx.config.topic,
                ctx.partition,
                offset,
                capacity.requested,
                capacity.limit
            );
            Self::fail(ctx, "record_cannot_fit", &failure);
            stopped[index] = true;
            return AdmissionOutcome::Stopped;
        }
        if contexts
            .iter()
            .any(|other| other.abort.load(Ordering::Acquire))
        {
            // Get back to the dispatcher so it retires the aborted table and
            // releases its reservation. The caller rewinds this record.
            return AdmissionOutcome::Defer;
        }
        // Nothing can be drained: a reader still holds the capacity.
        Self::update_health(ctx, |h| "reader_pinned".clone_into(&mut h.status));
        tokio::time::sleep(Duration::from_millis(50)).await;
        AdmissionOutcome::Retry
    }

    /// Persist live winners before reclaiming an entirely invalidated source.
    /// The node processing lane is stopped throughout this durability boundary.
    async fn drain_all(
        contexts: &[LoopContext],
    ) -> std::result::Result<(), (usize, anyhow::Error)> {
        for (index, ctx) in contexts.iter().enumerate() {
            if ctx.stats.flush_failed() || ctx.abort.load(Ordering::Acquire) {
                continue;
            }
            let segment = ctx.mutable_segment().map_err(|error| (index, error))?;
            if crate::segment_query::Segment::row_count(segment.as_ref()) != Some(0)
                && segment.num_rows() > 0
            {
                Self::flush_segment(ctx)
                    .await
                    .map_err(|error| (index, error))?;
            }
        }
        for (index, ctx) in contexts.iter().enumerate() {
            if ctx.stats.flush_failed() || ctx.abort.load(Ordering::Acquire) {
                continue;
            }
            let segment = ctx.mutable_segment().map_err(|error| (index, error))?;
            if segment.num_rows() > 0
                && crate::segment_query::Segment::row_count(segment.as_ref()) == Some(0)
            {
                Self::complete_flush(ctx, segment.latest_offset());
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
        ctx.stats.flush_failed.store(true, Ordering::Relaxed);
        Self::update_health(ctx, |h| {
            reason.clone_into(&mut h.status);
            h.error = Some(format!("{error:#}"));
        });
        tracing::error!(table=%ctx.config.table_name, partition=ctx.partition, reason, "{error:#}");
    }

    fn flush_due(ctx: &LoopContext) -> Result<bool> {
        let segment = ctx.mutable_segment()?;
        Ok(segment.num_rows() > 0
            && (segment.num_rows() >= ctx.config.max_rows_per_segment
                || ctx
                    .config
                    .max_segment_duration
                    .is_some_and(|d| segment.created_at().elapsed() >= d)
                || ctx
                    .config
                    .max_segment_bytes
                    .is_some_and(|max| segment.estimated_bytes() >= max)))
    }

    #[cfg(test)]
    fn inject_failure(ctx: &LoopContext, point: u8) -> Result<()> {
        anyhow::ensure!(
            ctx.fail_point.load(Ordering::Relaxed) != point,
            "injected ingestion stage failure {point}"
        );
        Ok(())
    }

    fn process_record(ctx: &LoopContext, payload: &[u8], offset: i64) -> Result<()> {
        let (batch, errors) =
            deserialize_json_batch(&[payload], &ctx.deser_schema).map_err(MalformedInput)?;
        ctx.stats
            .errors
            .fetch_add(u64::try_from(errors)?, Ordering::Relaxed);
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let batch = ctx
            .transforms
            .as_ref()
            .map_or_else(
                || Ok(batch.clone()),
                |transforms| apply_transforms(&batch, transforms),
            )
            .map_err(MalformedInput)?;
        let segment = ctx.mutable_segment()?;
        let required = segment
            .required_append_peak(&batch)?
            .checked_add(ctx.fixed_bytes_at_admission)
            .context("record input/capture/startup peak overflow")?;
        if let Some(budget) = segment.ingestion_budget()?
            && required > budget.limit()
        {
            return Err(crate::memory_budget::CapacityError {
                kind: crate::memory_budget::CapacityErrorKind::Oversized,
                group: crate::memory_budget::Group::Ingestion,
                requested: required,
                used: budget.try_snapshot()?.used,
                limit: budget.limit(),
            }
            .into());
        }
        let admission = crate::upsert::manager::Admission::new(
            &ctx.table_provider,
            &segment,
            ctx.upsert_manager.as_deref(),
            &ctx.bitmap_registry,
            &ctx.config.table_name,
        );
        #[cfg(test)]
        let admission = admission.with_fail_point(&ctx.fail_point);
        admission.append(&batch, offset)?;
        ctx.stats
            .rows_ingested
            .fetch_add(u64::try_from(batch.num_rows())?, Ordering::Relaxed);
        Self::update_health(ctx, |h| "consuming".clone_into(&mut h.status));
        Ok(())
    }

    /// Read the table's index/write config (star-tree, inverted, bloom, sorted,
    /// no-dictionary) from the catalog under a brief read lock.
    fn read_flush_index_config(ctx: &LoopContext) -> Result<FlushIndexConfig> {
        let cat = ctx
            .catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table = cat.get_table(&ctx.config.table_name);
        let cfg = FlushIndexConfig {
            star_tree_config: table.and_then(|t| t.star_tree_config().cloned()),
            inverted_index_columns: table
                .and_then(|t| t.inverted_index_columns().map(<[_]>::to_vec)),
            bloom_filter_columns: table.and_then(|t| t.bloom_filter_columns().map(<[_]>::to_vec)),
            range_index_columns: table.and_then(|t| t.range_index_columns().map(<[_]>::to_vec)),
            sorted_column: table.and_then(|t| t.sorted_column().map(String::from)),
            no_dictionary_columns: table.and_then(|t| t.no_dictionary_columns().map(<[_]>::to_vec)),
        };
        drop(cat);
        Ok(cfg)
    }

    /// Freeze the mutable segment, flush to Parquet, update the catalog, and
    /// write the offset checkpoint.
    /// Flush, waiting for the table's seal lock. Used where the flush must
    /// happen now: a manual flush and shutdown.
    async fn flush_segment(ctx: &LoopContext) -> Result<()> {
        // One seal at a time per table, with `.load`: from the capture through
        // publication, so the Iceberg commit order is the publication order.
        let _seal = ctx.table_provider.seal_lock().lock_owned().await;
        Self::flush_segment_locked(ctx).await
    }

    /// Flush if the table's seal lock is free; `Ok(false)` when a `.load` (or
    /// another partition's flush) holds it. The processing lane serves every table
    /// of the node, so it must not wait: the flush stays due and the next service
    /// tick tries again.
    async fn try_flush_segment(ctx: &LoopContext) -> Result<bool> {
        if ctx.abort.load(Ordering::Acquire) {
            return Ok(false);
        }
        let Ok(_seal) = ctx.table_provider.seal_lock().try_lock_owned() else {
            return Ok(false);
        };
        match Self::flush_segment_locked(ctx).await {
            Ok(()) => Ok(true),
            Err(error) if ctx.abort.load(Ordering::Acquire) => {
                tracing::debug!(
                    table = %ctx.config.table_name,
                    partition = ctx.partition,
                    "seal error ignored because the task was aborted for a DROP: {error:#}"
                );
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    /// The caller holds the table's seal lock.
    async fn flush_segment_locked(ctx: &LoopContext) -> Result<()> {
        let segment = ctx.mutable_segment()?;
        // Capture estimated bytes before the seal retires this segment.
        let estimated_bytes = segment.estimated_bytes();

        // Capture the rows for the durable write. The segment is never cleared:
        // after the commit, publication switches the partition to a fresh
        // successor and the captured segment stays queryable for older
        // snapshots. On a flush failure the same rows remain live for the retry.
        let (frozen, latest_offset) = segment
            .freeze_capture()
            .context("failed to capture mutable segment for flush")?;

        if frozen.is_empty() {
            // A previous attempt may have committed and published this offset
            // before a later bookkeeping step failed. The catalog's committed
            // segment is the durable truth: advancing the resume offset from it
            // makes the retry idempotent instead of replaying the records.
            Self::complete_published_empty(ctx)?;
            return Ok(());
        }
        #[cfg(test)]
        {
            let barrier = ctx
                .persistence_barrier
                .lock()
                .map_err(|e| anyhow::anyhow!("test barrier poisoned: {e}"))?
                .take();
            if let Some(barrier) = barrier {
                barrier.entered.notify_one();
                barrier
                    .release
                    .acquire()
                    .await
                    .context("persistence barrier closed")?
                    .forget();
            }
        }

        let flush_rows: usize = frozen.iter().map(RecordBatch::num_rows).sum();
        tracing::info!(
            table = ctx.config.table_name,
            rows = flush_rows,
            estimated_bytes,
            estimated_mb = estimated_bytes / (1024 * 1024),
            "flushing segment",
        );

        // Look up the table's index/write config from the catalog so we can build
        // indexes inline + tune the Parquet during the flush.
        let FlushIndexConfig {
            star_tree_config,
            inverted_index_columns,
            bloom_filter_columns,
            range_index_columns,
            sorted_column,
            no_dictionary_columns,
        } = Self::read_flush_index_config(ctx)?;

        let write_config = crate::iceberg_sink::SegmentWriteConfig {
            bloom_filter_columns: bloom_filter_columns.as_deref(),
            sorted_column: sorted_column.as_deref(),
            no_dictionary_columns: no_dictionary_columns.as_deref(),
        };
        let watermark = crate::iceberg_sink::OffsetWatermark::new(
            ctx.config.topic.clone(),
            vec![(ctx.partition, latest_offset)],
        );

        let flush_start = std::time::Instant::now();
        let segment_meta = Self::seal_with_retry(
            ctx,
            &frozen,
            super::flush::SealIndexConfig {
                star_tree: star_tree_config.as_ref(),
                inverted_index_columns: inverted_index_columns.as_deref(),
                range_index_columns: range_index_columns.as_deref(),
            },
            &watermark,
            write_config,
            latest_offset,
        )
        .await;
        let flush_elapsed = flush_start.elapsed().as_secs_f64();

        metrics::histogram!("flaredb_flush_duration_seconds", "table" => ctx.config.table_name.clone())
            .record(flush_elapsed);

        let segment_meta = Self::record_flush_outcome(ctx, segment_meta)?;

        if let Some(meta) = segment_meta {
            Self::finalize_committed_segment(ctx, meta, latest_offset, &segment).await?;
        }

        Self::record_segment_count_gauge(ctx);
        Ok(())
    }

    fn record_flush_outcome(
        ctx: &LoopContext,
        result: Result<Option<crate::catalog::SegmentMetadata>>,
    ) -> Result<Option<crate::catalog::SegmentMetadata>> {
        match result {
            Ok(meta) => {
                metrics::counter!("flaredb_flush_total", "table" => ctx.config.table_name.clone(), "result" => "success")
                    .increment(1);
                Ok(meta)
            }
            Err(e) => {
                metrics::counter!("flaredb_flush_total", "table" => ctx.config.table_name.clone(), "result" => "failure")
                    .increment(1);
                ctx.stats.flush_failed.store(true, Ordering::Relaxed);
                Err(e)
            }
        }
    }

    /// Update the segment-count gauge after a successful flush.
    fn record_segment_count_gauge(ctx: &LoopContext) {
        // Precision loss is acceptable: segment counts won't exceed 2^52.
        if let Ok(cat) = ctx.catalog.read()
            && let Some(table) = cat.get_table(&ctx.config.table_name)
        {
            #[allow(clippy::cast_precision_loss)]
            let segment_count = table.segments().len() as f64;
            metrics::gauge!("flaredb_segments_total", "table" => ctx.config.table_name.clone())
                .set(segment_count);
        }
    }

    /// Post-seal finalization. The seal's one Iceberg commit already happened
    /// (so `meta.parquet_location` is the Iceberg data-file URL); here we apply
    /// the local catalog bookkeeping. There is no second segment commit.
    async fn finalize_committed_segment(
        ctx: &LoopContext,
        meta: crate::catalog::SegmentMetadata,
        latest_offset: i64,
        segment: &Arc<MutableSegment>,
    ) -> Result<()> {
        let pk_batches = Self::prepare_post_flush_pk(ctx, &meta, segment).await?;
        Self::post_flush_updates(ctx, meta, pk_batches.as_deref(), segment)?;
        #[cfg(test)]
        Self::inject_failure(ctx, 4)?;
        #[cfg(test)]
        Self::inject_failure(ctx, 5)?;
        #[cfg(test)]
        Self::inject_failure(ctx, 6)?;
        Self::complete_flush(ctx, latest_offset);
        #[cfg(test)]
        Self::inject_failure(ctx, 7)?;
        Ok(())
    }

    /// Advance the durable offset for an empty mutable buffer when the catalog
    /// already holds the segment a previous flush committed for this offset.
    fn complete_published_empty(ctx: &LoopContext) -> Result<()> {
        let latest_offset = ctx.mutable_segment()?.latest_offset();
        // A fresh successor starts one past the offset its predecessor sealed,
        // so the committed segment may carry either this offset (retry on the
        // same segment) or the previous one (retry after rotation).
        let mut published = None;
        for candidate in [latest_offset, latest_offset.saturating_sub(1)] {
            let segment_id = super::flush::streaming_segment_id(
                &ctx.config.table_name,
                ctx.partition,
                candidate,
            );
            let exists = ctx
                .catalog
                .read()
                .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
                .get_table(&ctx.config.table_name)
                .is_some_and(|table| {
                    table
                        .segments()
                        .iter()
                        .any(|segment| segment.id == segment_id)
                });
            if exists {
                published = Some(candidate);
                break;
            }
        }
        if let Some(offset) = published {
            Self::complete_flush(ctx, offset);
        }
        Ok(())
    }

    /// Advance the durable offset and flush count after a committed publication.
    fn complete_flush(ctx: &LoopContext, latest_offset: i64) {
        ctx.stats
            .durable_offset
            .store(latest_offset, Ordering::Relaxed);
        ctx.stats.flushes.fetch_add(1, Ordering::Relaxed);
    }

    /// Prepare storage input before entering the bounded publication section.
    async fn prepare_post_flush_pk(
        ctx: &LoopContext,
        meta: &crate::catalog::SegmentMetadata,
        segment: &Arc<MutableSegment>,
    ) -> Result<Option<Vec<RecordBatch>>> {
        // Persist local directory links before the catalog/checkpoint can name
        // the sealed files. This storage barrier runs outside publication.
        let table_dir = ctx.data_dir.join("tables").join(&ctx.config.table_name);
        let segment_dir = table_dir.join(&meta.id);
        std::fs::File::open(&segment_dir)?.sync_all()?;
        std::fs::File::open(&table_dir)?.sync_all()?;
        std::fs::File::open(ctx.data_dir.join("tables"))?.sync_all()?;
        Self::sealed_publication(ctx, segment)
            .read_sealed_keys(&ctx.iceberg_sink, meta)
            .await
    }

    fn sealed_publication<'a>(
        ctx: &'a LoopContext,
        segment: &'a Arc<MutableSegment>,
    ) -> super::publish::SealedPublication<'a> {
        super::publish::SealedPublication {
            provider: &ctx.table_provider,
            catalog: &ctx.catalog,
            bitmaps: &ctx.bitmap_registry,
            manager: ctx.upsert_manager.as_deref(),
            segment,
            table_name: &ctx.config.table_name,
            table_uuid: &ctx.native_uuid,
        }
    }

    /// Publish the sealed segment to the catalog, validity and key index.
    fn post_flush_updates(
        ctx: &LoopContext,
        meta: crate::catalog::SegmentMetadata,
        pk_batches: Option<&[RecordBatch]>,
        segment: &Arc<MutableSegment>,
    ) -> Result<()> {
        let successor = Self::sealed_publication(ctx, segment).publish(meta, pk_batches)?;
        ctx.set_mutable_segment(successor)
    }

    fn aborted_seal_error(last_error: Option<&anyhow::Error>) -> anyhow::Error {
        last_error.map_or_else(
            || anyhow::anyhow!("ingestion task aborted for DROP"),
            |error| anyhow::anyhow!("ingestion task aborted for DROP: {error:#}"),
        )
    }

    /// Sleep for `delay`, waking early when the task is aborted. Returns true
    /// when the abort flag was set.
    async fn sleep_unless_aborted(abort: &AtomicBool, delay: Duration) -> bool {
        let mut waited = Duration::ZERO;
        while waited < delay {
            if abort.load(Ordering::Acquire) {
                return true;
            }
            let step = Duration::from_millis(50).min(delay.saturating_sub(waited));
            tokio::time::sleep(step).await;
            waited += step;
        }
        abort.load(Ordering::Acquire)
    }

    /// Seal the frozen batches with exponential backoff.
    ///
    /// Retries up to [`MAX_FLUSH_RETRIES`] times. On transient failures the
    /// frozen data is retained (it is passed by reference), so each retry
    /// operates on the same batches; a retry after a successful commit finds the
    /// segment already committed and commits nothing again. Returns the last
    /// error wrapped with context if all attempts fail.
    async fn seal_with_retry(
        ctx: &LoopContext,
        frozen: &[RecordBatch],
        indexes: super::flush::SealIndexConfig<'_>,
        watermark: &crate::iceberg_sink::OffsetWatermark,
        write_config: crate::iceberg_sink::SegmentWriteConfig<'_>,
        latest_offset: i64,
    ) -> Result<Option<crate::catalog::SegmentMetadata>> {
        let table_name = ctx.config.table_name.as_str();
        let mut last_error = None;

        for attempt in 0..MAX_FLUSH_RETRIES {
            if ctx.abort.load(Ordering::Acquire) {
                return Err(Self::aborted_seal_error(last_error.as_ref()));
            }
            match super::flush::seal_segment(
                &ctx.iceberg_sink,
                super::flush::SealInput {
                    batches: frozen.to_vec(),
                    table_name,
                    data_dir: &ctx.data_dir,
                    schema: Arc::clone(&ctx.schema),
                    indexes,
                    segment_id: super::flush::streaming_segment_id(
                        table_name,
                        ctx.partition,
                        latest_offset,
                    ),
                    watermark,
                    native_uuid: Some(&ctx.native_uuid),
                    write_config,
                },
            )
            .await
            {
                Ok(meta) => return Ok(meta),
                Err(e) => {
                    last_error = Some(e);
                    if ctx.abort.load(Ordering::Acquire) {
                        return Err(Self::aborted_seal_error(last_error.as_ref()));
                    }
                    if attempt + 1 < MAX_FLUSH_RETRIES {
                        let delay = Duration::from_secs(1 << attempt);
                        tracing::warn!(
                            "flush attempt {}/{MAX_FLUSH_RETRIES} failed for table '{table_name}', \
                             retrying in {delay:?}: {:#}",
                            attempt + 1,
                            last_error.as_ref().expect("just set"),
                        );
                        if Self::sleep_unless_aborted(&ctx.abort, delay).await {
                            return Err(Self::aborted_seal_error(last_error.as_ref()));
                        }
                    } else {
                        tracing::warn!(
                            "flush attempt {}/{MAX_FLUSH_RETRIES} failed for table '{table_name}' \
                             (no more retries): {:#}",
                            attempt + 1,
                            last_error.as_ref().expect("just set"),
                        );
                    }
                }
            }
        }

        Err(last_error
            .expect("loop ran at least once")
            .context("flush failed after all retries"))
    }
}

#[cfg(test)]
#[path = "task_acceptance.rs"]
mod acceptance;

#[cfg(test)]
#[path = "task_overlap.rs"]
mod overlap;

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn native_queue_settings_bound_what_the_queue_holds_and_never_throttle() {
        let settings: std::collections::HashMap<_, _> =
            native_queue_settings().into_iter().collect();
        let number = |key: &str| -> usize { settings[key].parse().unwrap() };
        // At the record floor: queued value bytes (librdkafka counts a kbyte
        // as 1000 bytes), the overhead of the queued messages and of a full
        // response, the response, and one pinned response buffer.
        let response_messages = number("fetch.max.bytes").div_ceil(NATIVE_RECORD_FLOOR_BYTES);
        let worst_case = number("queued.max.messages.kbytes") * 1000
            + (number("queued.min.messages") + response_messages) * NATIVE_MESSAGE_OVERHEAD_BYTES
            + 2 * number("fetch.max.bytes");
        assert_eq!(worst_case, native_queue_worst_case_bytes());
        assert!(
            worst_case <= NATIVE_QUEUE_KIB * 1024,
            "queue worst case {worst_case} B exceeds the admitted {NATIVE_QUEUE_KIB} KiB"
        );
        // The count cap is a real bound, and more than a quarter of the
        // messages one response carries at the floor, so it is not so small
        // that it starves the lane.
        assert!(number("queued.min.messages") > response_messages / 4);
        assert_eq!(number("fetch.max.bytes"), number("fetch.message.max.bytes"));
        assert!(
            number("fetch.max.bytes") >= number("message.max.bytes"),
            "librdkafka rejects fetch.max.bytes below message.max.bytes"
        );
        // Fetching again must not wait out librdkafka's 1000 ms default once the
        // queue has hit its limit, and must wake the fetch thread no more than
        // about 1000 times a second per full queue.
        assert!((1..=2).contains(&number("fetch.queue.backoff.ms")));
        // The settings are accepted by librdkafka.
        let mut client = ClientConfig::new();
        for (key, value) in native_queue_settings() {
            client.set(key, value);
        }
        client
            .set("bootstrap.servers", "127.0.0.1:1")
            .set("group.id", "native-queue-settings")
            .create::<StreamConsumer>()
            .expect("librdkafka accepts the native queue settings");
    }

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

    #[test]
    fn ingestion_stats_start_at_zero() {
        let stats = IngestionStats::new();

        assert_eq!(stats.rows_ingested(), 0, "rows_ingested should start at 0");
        assert_eq!(stats.errors(), 0, "errors should start at 0");
        assert_eq!(stats.flushes(), 0, "flushes should start at 0");
        assert!(!stats.flush_failed(), "flush_failed should start as false");
    }

    #[test]
    fn ingestion_stats_track_increments() {
        let stats = IngestionStats::new();

        stats.rows_ingested.fetch_add(100, Ordering::Relaxed);
        stats.errors.fetch_add(3, Ordering::Relaxed);
        stats.flushes.fetch_add(1, Ordering::Relaxed);

        assert_eq!(stats.rows_ingested(), 100);
        assert_eq!(stats.errors(), 3);
        assert_eq!(stats.flushes(), 1);

        stats.rows_ingested.fetch_add(50, Ordering::Relaxed);
        assert_eq!(stats.rows_ingested(), 150);
    }

    #[test]
    fn ingestion_stats_are_thread_safe() {
        use std::thread;

        let stats = Arc::new(IngestionStats::new());

        let handles: Vec<_> = (0..4)
            .map(|_| {
                let s = Arc::clone(&stats);
                thread::spawn(move || {
                    for _ in 0..100 {
                        s.rows_ingested.fetch_add(1, Ordering::Relaxed);
                    }
                })
            })
            .collect();

        for h in handles {
            h.join().expect("thread should complete");
        }

        assert_eq!(
            stats.rows_ingested(),
            400,
            "4 threads x 100 increments = 400"
        );
    }

    #[test]
    fn flush_failed_flag_default_is_false() {
        let stats = IngestionStats::new();
        assert!(!stats.flush_failed());
    }

    #[test]
    fn flush_failed_flag_can_be_set() {
        let stats = IngestionStats::new();
        stats.flush_failed.store(true, Ordering::Relaxed);
        assert!(stats.flush_failed());
    }

    // -- legacy unmanaged mutable compatibility --

    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Utf8, true),
        ]))
    }

    fn make_test_batch(schema: &SchemaRef, num_rows: usize) -> RecordBatch {
        use datafusion::arrow::array::{Int64Array, StringArray};
        let ids: Vec<i64> = (0..num_rows).map(|i| i as i64).collect();
        let vals: Vec<Option<&str>> = (0..num_rows).map(|_| Some("test")).collect();
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(vals)),
            ],
        )
        .expect("valid batch")
    }

    #[test]
    fn pressure_flush_reduces_memory_to_zero() {
        let schema = test_schema();
        let seg = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));

        let batch = make_test_batch(&schema, 5000);
        seg.append(batch, 4999).expect("append");

        let bytes_before = seg.estimated_bytes();
        assert!(bytes_before > 0, "segment should have data before flush");

        let (frozen, _offset) = seg.freeze().expect("freeze");
        assert!(!frozen.is_empty(), "freeze should return batches");

        let bytes_after = seg.estimated_bytes();
        assert_eq!(
            bytes_after, 0,
            "estimated_bytes must drop to zero after freeze — \
             this is what makes memory pressure flush effective"
        );
        assert_eq!(seg.num_rows(), 0, "row count should reset after freeze");
    }

    /// Verify that aggregating `IngestionStats` across multiple partition tasks
    /// yields correct totals. This mirrors the aggregation logic in
    /// `handle_status` which sums `rows_ingested`, `errors`, and `flushes`
    /// across all per-partition tasks for a single table.
    #[test]
    fn stats_aggregate_across_partitions() {
        let partition_stats: Vec<Arc<IngestionStats>> =
            (0..4).map(|_| Arc::new(IngestionStats::new())).collect();

        // Simulate each partition ingesting different amounts.
        for (i, stats) in partition_stats.iter().enumerate() {
            let rows = (i as u64 + 1) * 100; // 100, 200, 300, 400
            stats.rows_ingested.fetch_add(rows, Ordering::Relaxed);
            stats.errors.fetch_add(i as u64, Ordering::Relaxed); // 0, 1, 2, 3
            stats.flushes.fetch_add(1, Ordering::Relaxed); // 1 each
        }

        // Aggregate — same pattern as handle_status.
        let total_rows: u64 = partition_stats.iter().map(|s| s.rows_ingested()).sum();
        let total_errors: u64 = partition_stats.iter().map(|s| s.errors()).sum();
        let total_flushes: u64 = partition_stats.iter().map(|s| s.flushes()).sum();

        assert_eq!(total_rows, 1000, "100+200+300+400 = 1000");
        assert_eq!(total_errors, 6, "0+1+2+3 = 6");
        assert_eq!(total_flushes, 4, "1 flush per partition = 4");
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
        let stats = IngestionStats::new();
        if flush_failed {
            stats.flush_failed.store(true, Ordering::Relaxed);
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

    /// The seal retry backoff wakes as soon as the task is aborted.
    #[tokio::test]
    async fn seal_retry_backoff_wakes_on_abort() {
        let abort = Arc::new(AtomicBool::new(false));
        let signal = Arc::clone(&abort);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            signal.store(true, Ordering::Release);
        });
        let started = tokio::time::Instant::now();
        assert!(
            IngestionTask::sleep_unless_aborted(&abort, Duration::from_secs(30)).await,
            "the backoff reports the abort"
        );
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "the backoff ended promptly: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "requires isolated Redpanda through testcontainers (Podman/Docker)"]
    async fn multi_partition_ingestion_consumes_all_partitions() {
        acceptance::broker_fixture().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "requires isolated Redpanda through testcontainers (Podman/Docker)"]
    async fn records_larger_than_the_native_fetch_limit_are_delivered_in_order() {
        acceptance::large_record_fixture().await;
    }
}
