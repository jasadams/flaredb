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
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, AtomicUsize, Ordering};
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

use super::checkpoint::OffsetCheckpoint;
use super::config::IngestionConfig;
use super::deserialize::deserialize_json_batch;
use super::mutable_segment::MutableSegment;
use super::transform::{TransformConfig, apply_transforms};
use crate::catalog::Catalog;
use crate::health::HealthRegistry;
use crate::upsert::manager::{PartitionUpsertManager, SegmentRef};

/// Prepare disk validity before publication while the caller holds the upsert manager.
/// Committed IDs retain their existing sidecar on replay.
fn prepare_initial_validity(
    catalog: &Arc<std::sync::RwLock<Catalog>>,
    table_name: &str,
    native_uuid: &str,
    segment_id: &str,
    flushed_row_count: usize,
    segment_dir: &std::path::Path,
) -> Result<Option<roaring::RoaringBitmap>> {
    let catalog = catalog.read().map_err(|error| {
        anyhow::anyhow!("catalog lock poisoned before bitmap preparation: {error}")
    })?;
    let table = catalog
        .get_table(table_name)
        .context("ingestion table closed before bitmap preparation")?;
    anyhow::ensure!(
        table.table_uuid() == native_uuid,
        "ingestion table generation closed before bitmap preparation"
    );
    if table
        .segments()
        .iter()
        .any(|segment| segment.id == segment_id)
    {
        return Ok(None);
    }
    drop(catalog);
    let mut bitmap = roaring::RoaringBitmap::new();
    let flushed_u32 = u32::try_from(flushed_row_count)
        .context("segment row count exceeds u32::MAX for validity bitmap")?;
    bitmap.insert_range(0..flushed_u32);
    let bitmap_path = segment_dir.join("valid_docs.bitmap");
    let tmp_path = segment_dir.join("valid_docs.bitmap.tmp");
    let mut writer = std::io::BufWriter::new(
        std::fs::File::create(&tmp_path)
            .with_context(|| format!("failed to create bitmap: {}", tmp_path.display()))?,
    );
    bitmap
        .serialize_into(&mut writer)
        .context("failed to serialize initial validity bitmap")?;
    std::io::Write::flush(&mut writer).context("failed to flush initial validity bitmap")?;
    writer
        .get_ref()
        .sync_all()
        .context("failed to sync initial validity bitmap")?;
    drop(writer);
    std::fs::rename(&tmp_path, &bitmap_path).context("failed to rename initial validity bitmap")?;
    std::fs::File::open(segment_dir)?
        .sync_all()
        .context("failed to sync initial validity directory")?;
    Ok(Some(bitmap))
}

/// Maximum number of attempts for `flush_batches()` (initial + retries).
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
/// inverted, bloom, sorted, no-dictionary). Bundled so `flush_segment` reads it in
/// one helper call.
struct FlushIndexConfig {
    star_tree_config: Option<crate::star_tree::StarTreeConfig>,
    inverted_index_columns: Option<Vec<String>>,
    bloom_filter_columns: Option<Vec<crate::catalog::BloomFilterColumnConfig>>,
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
    #[cfg(test)]
    fail_point: AtomicU8,
    manual_flush_requested: Arc<AtomicU64>,
    shutdown: Arc<AtomicBool>,
    completed: Arc<AtomicBool>,
    fixed_startup_bytes: usize,
    stats: Arc<IngestionStats>,
    config: IngestionConfig,
    native_uuid: String,
    schema: SchemaRef,
    deser_schema: SchemaRef,
    mutable_segment: Arc<MutableSegment>,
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
    /// Shared registry of all mutable segments across tables. Available for
    /// future use by the memory pressure subsystem (e.g. coordinating which
    /// segment to flush first across tables).
    #[allow(dead_code)]
    segments_registry: crate::query_exec::MutableSegmentsRegistry,
    /// In-memory bitmap registry for upsert invalidation. Bitmaps are flipped
    /// in memory during upsert processing and flushed to disk alongside
    /// offset checkpoints.
    bitmap_registry: crate::bitmap_registry::BitmapRegistry,
    /// S3 object storage configuration. When set, flushed segments are
    /// uploaded to S3 and the local Parquet file is removed. `None` for
    /// local-only deployments.
    object_store_config: Option<std::sync::Arc<crate::object_storage::ObjectStorageConfig>>,
    /// Optional owned-table Iceberg sink (Phase 3). When set, each sealed
    /// segment is committed as an Iceberg snapshot after the local catalog
    /// commit — best-effort, never blocking the seal. `None` preserves the
    /// pre-Phase-3 local-only behavior.
    iceberg_sink: Option<std::sync::Arc<crate::iceberg_sink::IcebergSink>>,
    /// Optional shared index store `(object-store config, prefix)` (Phase 5c.2).
    /// When set (S3 + a configured index store), each flushed segment's validity
    /// bitmap is also published as an immutable shared version. `None` preserves
    /// the local-only-bitmap behavior.
    validity_store: Option<(
        std::sync::Arc<crate::object_storage::ObjectStorageConfig>,
        std::sync::Arc<str>,
    )>,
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

/// Fetch the number of partitions for the configured topic.
///
/// Creates a temporary consumer, queries broker metadata, and returns the
/// partition count. Used at ingestion startup to spawn one task per partition.
pub fn fetch_partition_count(config: &IngestionConfig) -> Result<i32> {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &config.kafka_brokers)
        .set("group.id", format!("{}-metadata", config.group_id))
        .set("enable.auto.commit", "false")
        .create()
        .context("failed to create metadata consumer")?;

    let metadata = consumer
        .fetch_metadata(Some(&config.topic), Duration::from_secs(10))
        .context("failed to fetch topic metadata")?;

    let topic = metadata
        .topics()
        .iter()
        .find(|t| t.name() == config.topic)
        .with_context(|| format!("topic '{}' not found in metadata", config.topic))?;

    let count = topic.partitions().len();
    i32::try_from(count).context("partition count exceeds i32")
}

/// One finite node-wide processing and persistence lane. Native Kafka queues
/// are deliberately outside retained backing accounting.
pub struct IngestionRuntime {
    budget: Budget,
    partition_capacity: usize,
    pending: Mutex<Vec<LoopContext>>,
    handle: Mutex<Option<JoinHandle<()>>>,
    started: AtomicBool,
    baseline: Reservation,
    source_baseline_bytes: usize,
    minimum_input_capture: usize,
    active_consumers: AtomicUsize,
    active_partition_queues: AtomicUsize,
    per_queue_kib: AtomicUsize,
    completion: OwnedMutableBytes,
}

impl std::fmt::Debug for IngestionRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IngestionRuntime")
            .field("partition_capacity", &self.partition_capacity)
            .field("limit", &self.budget.limit())
            .finish_non_exhaustive()
    }
}

impl IngestionRuntime {
    /// Admit fixed registry storage and completion workspace before intake.
    pub fn new(
        budget: Budget,
        partition_capacity: usize,
        source_baseline_bytes: usize,
        minimum_input_capture: usize,
    ) -> Result<Self> {
        let directory_bytes = partition_capacity
            .checked_mul(
                std::mem::size_of::<LoopContext>()
                    + std::mem::size_of::<
                        Option<(
                            Arc<StreamConsumer>,
                            StreamPartitionQueue<DefaultConsumerContext>,
                        )>,
                    >()
                    + std::mem::size_of::<Option<Arc<StreamConsumer>>>()
                    + std::mem::size_of::<bool>(),
            )
            .context("ingestion registry size overflow")?;
        let minimum = 256 * 1024_usize;
        let required = directory_bytes
            .checked_add(source_baseline_bytes)
            .and_then(|bytes| bytes.checked_add(minimum))
            .and_then(|n| n.checked_add(minimum_input_capture))
            .context("ingestion startup requirement overflow")?;
        anyhow::ensure!(
            required <= budget.limit(),
            "ingestion startup cannot fit: baseline={directory_bytes} sources={source_baseline_bytes} completion={minimum} minimum_input_capture={minimum_input_capture} required={required} cap={}",
            budget.limit()
        );
        let baseline = budget.try_reserve_class(
            directory_bytes,
            crate::memory_budget::AllocationClass::RuntimeOverhead,
        )?;
        let completion = budget.try_allocate_mutable_class(
            minimum,
            crate::memory_budget::AllocationClass::RuntimeOverhead,
        )?;
        let mut pending = Vec::new();
        pending.try_reserve_exact(partition_capacity)?;
        Ok(Self {
            budget,
            partition_capacity,
            pending: Mutex::new(pending),
            handle: Mutex::new(None),
            started: AtomicBool::new(false),
            baseline,
            source_baseline_bytes,
            minimum_input_capture,
            active_consumers: AtomicUsize::new(0),
            active_partition_queues: AtomicUsize::new(0),
            per_queue_kib: AtomicUsize::new(0),
            completion,
        })
    }

    /// Await the dispatcher and native teardown after all task flags are set.
    pub async fn shutdown(&self) -> Result<()> {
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
            "Ingestion cap={} used={} peak={} registry={} source_baseline={} completion={} minimum_input_capture={} partition_slots={} consumers={} partition_queues={} native_queue_allowance={} per_queue_kib={} native_queue_nominal_sum={} processing_lanes=1 components={components:?}; native decoding, storage/sealing, PK/validity and runtime control metadata are unmanaged",
            self.budget.limit(),
            snapshot.used,
            snapshot.peak,
            self.baseline.bytes(),
            self.source_baseline_bytes,
            self.completion.as_slice().len(),
            self.minimum_input_capture,
            self.partition_capacity,
            self.active_consumers.load(Ordering::Acquire),
            self.active_partition_queues.load(Ordering::Acquire),
            (64 * 1024 * 1024_usize).min(self.budget.limit() / 4),
            self.per_queue_kib.load(Ordering::Acquire),
            self.per_queue_kib.load(Ordering::Acquire)
                * 1024
                * self.active_partition_queues.load(Ordering::Acquire),
        ))
    }

    pub fn check_registration(&self, partitions: usize) -> Result<()> {
        anyhow::ensure!(
            !self.started.load(Ordering::Acquire),
            "ingestion source cannot fit the finalized startup registry; stop all sources to drain and rebuild the pool, then retry"
        );
        let pending = self
            .pending
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion registry poisoned: {e}"))?;
        anyhow::ensure!(
            pending
                .len()
                .checked_add(partitions)
                .is_some_and(|count| count <= self.partition_capacity),
            "ingestion source cannot fit fixed partition registry"
        );
        drop(pending);
        Ok(())
    }

    fn source_shutdown(&self, config: &IngestionConfig) -> Result<Arc<AtomicBool>> {
        let pending = self
            .pending
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion registry poisoned: {e}"))?;
        Ok(pending
            .iter()
            .find(|ctx| same_replay_source(&ctx.config, config))
            .map_or_else(
                || Arc::new(AtomicBool::new(false)),
                |ctx| Arc::clone(&ctx.shutdown),
            ))
    }

    fn register(&self, ctx: LoopContext) -> Result<()> {
        anyhow::ensure!(
            !self.started.load(Ordering::Acquire),
            "ingestion source cannot fit the finalized startup registry; stop all sources to drain and rebuild the pool, then retry"
        );
        let mut pending = self
            .pending
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion registry poisoned: {e}"))?;
        anyhow::ensure!(
            pending.len() < self.partition_capacity,
            "ingestion partition registry is full"
        );
        anyhow::ensure!(
            !self.started.load(Ordering::Acquire),
            "ingestion registration raced startup finalization"
        );
        anyhow::ensure!(
            !pending
                .iter()
                .any(|other| same_replay_source(&other.config, &ctx.config)
                    && other.partition == ctx.partition),
            "duplicate source partition assignment"
        );
        pending.push(ctx);
        drop(pending);
        Ok(())
    }

    /// Remove a refused source before a dispatcher owns the startup registry.
    pub fn unregister_pending_source(&self, config: &IngestionConfig) -> Result<()> {
        let handle = self
            .handle
            .lock()
            .map_err(|error| anyhow::anyhow!("ingestion handle poisoned: {error}"))?;
        anyhow::ensure!(
            handle.is_none(),
            "cannot unregister a running ingestion source"
        );
        drop(handle);
        let mut pending = self
            .pending
            .lock()
            .map_err(|error| anyhow::anyhow!("ingestion registry poisoned: {error}"))?;
        pending.retain(|context| !same_replay_source(&context.config, config));
        drop(pending);
        self.started.store(false, Ordering::Release);
        Ok(())
    }

    /// Finalize the startup pool. Independent table checkpoints never share a
    /// consumer even when their broker/topic/group configuration matches.
    pub fn start(self: &Arc<Self>) -> Result<()> {
        anyhow::ensure!(
            !self.started.swap(true, Ordering::AcqRel),
            "ingestion runtime already started"
        );
        let mut pending = self
            .pending
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion registry poisoned: {e}"))?;
        let contexts = std::mem::take(&mut *pending);
        drop(pending);
        let pool = create_native_pool(&contexts, self.budget.limit());
        let (queues, consumers, queue_kib) = match pool {
            Ok(pool) => pool,
            Err(error) => {
                *self.pending.lock().map_err(|poison| {
                    anyhow::anyhow!("ingestion registry poisoned during startup rollback: {poison}")
                })? = contexts;
                self.started.store(false, Ordering::Release);
                return Err(error);
            }
        };
        tracing::info!(
            consumer_count = consumers.len(),
            partition_queue_count = queues.len(),
            per_queue_kib = queue_kib,
            nominal_queue_bytes = queue_kib * 1024 * queues.len(),
            baseline = self.baseline.bytes(),
            completion = self.completion.as_slice().len(),
            processing_lanes = 1,
            persistence_lanes = 1,
            "ingestion pool ready; native broker/in-flight/decompression and decoder scratch remain unmanaged"
        );
        self.per_queue_kib.store(queue_kib, Ordering::Release);
        self.active_consumers
            .store(consumers.len(), Ordering::Release);
        self.active_partition_queues
            .store(queues.len(), Ordering::Release);
        let anchor = Arc::clone(self);
        let handle = tokio::spawn(async move {
            IngestionTask::dispatch(contexts, queues, consumers, &anchor).await;
            drop(anchor);
        });
        *self
            .handle
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion handle poisoned: {e}"))? = Some(handle);
        Ok(())
    }
}

type NativeQueues = Vec<
    Option<(
        Arc<StreamConsumer>,
        StreamPartitionQueue<DefaultConsumerContext>,
    )>,
>;
type NativeConsumers = Vec<Option<Arc<StreamConsumer>>>;

fn create_native_pool(
    contexts: &[LoopContext],
    cap: usize,
) -> Result<(NativeQueues, NativeConsumers, usize)> {
    let queue_kib = nominal_queue_kib(cap, contexts.len())?;
    let mut consumers: Vec<Option<Arc<StreamConsumer>>> = Vec::new();
    let mut queues = Vec::new();
    consumers.try_reserve_exact(contexts.len())?;
    queues.try_reserve_exact(contexts.len())?;
    queues.resize_with(contexts.len(), || None);
    for ctx in contexts {
        if contexts
            .iter()
            .take_while(|other| !std::ptr::eq(*other, ctx))
            .any(|other| same_replay_source(&other.config, &ctx.config))
        {
            continue;
        }
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", &ctx.config.kafka_brokers)
            .set("group.id", &ctx.config.group_id)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "earliest")
            .set("queued.min.messages", "1")
            .set("queued.max.messages.kbytes", queue_kib.to_string())
            .set("fetch.message.max.bytes", "1048576")
            .set("fetch.max.bytes", "1048576")
            .set("fetch.wait.max.ms", "100")
            .create()
            .context("failed to create pooled Kafka consumer")?;
        let consumer = Arc::new(consumer);
        let mut assignment = TopicPartitionList::new();
        for partition in contexts
            .iter()
            .filter(|other| same_replay_source(&other.config, &ctx.config))
        {
            assignment.add_partition_offset(
                &ctx.config.topic,
                partition.partition,
                Offset::Offset(partition.mutable_segment.start_offset()),
            )?;
        }
        consumer.assign(&assignment)?;
        consumer.pause(&assignment)?;
        for (index, partition) in contexts
            .iter()
            .enumerate()
            .filter(|(_, other)| same_replay_source(&other.config, &ctx.config))
        {
            let queue = consumer
                .split_partition_queue(&ctx.config.topic, partition.partition)
                .context("failed to split Kafka partition queue")?;
            queues[index] = Some((Arc::clone(&consumer), queue));
        }
        consumers.push(Some(consumer));
    }
    Ok((queues, consumers, queue_kib))
}

/// Drop every split queue and the last `StreamConsumer` owner for a stopped
/// replay source before returning its partition shutdown barriers.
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
    for (source, ctx) in contexts
        .iter()
        .enumerate()
        .filter(|(index, ctx)| {
            !contexts[..*index]
                .iter()
                .any(|previous| same_replay_source(&previous.config, &ctx.config))
        })
        .map(|(_, ctx)| ctx)
        .enumerate()
    {
        if contexts
            .iter()
            .zip(stopped)
            .filter(|(other, _)| same_replay_source(&other.config, &ctx.config))
            .all(|(_, stopped)| *stopped)
        {
            if let Some(consumer) = consumers[source].take() {
                tokio::task::block_in_place(|| drop(consumer));
            }
            for other in contexts
                .iter()
                .filter(|other| same_replay_source(&other.config, &ctx.config))
            {
                other.completed.store(true, Ordering::Release);
            }
        }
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

fn nominal_queue_kib(cap: usize, partitions: usize) -> Result<usize> {
    if partitions == 0 {
        return Ok(1);
    }
    let nominal = (64 * 1024 * 1024_usize).min(cap / 4);
    let denominator = partitions
        .checked_mul(1024)
        .context("partition queue count overflow")?;
    let per_queue = (nominal / denominator).min(1024);
    anyhow::ensure!(
        per_queue > 0,
        "partition queues exceed nominal native queue allowance {nominal}"
    );
    Ok(per_queue)
}

/// A streaming ingestion task for a single Kafka partition.
///
/// Created via [`IngestionTask::start`], which registers this partition in the
/// finite node pool. [`IngestionRuntime::start`] runs one round-robin dispatcher
/// and one processing/persistence lane. The source stops cooperatively when
/// [`IngestionTask::shutdown`] is called.
#[derive(Debug)]
#[allow(dead_code)] // Fields intentionally retained: task owns these Arcs to keep them alive.
pub struct IngestionTask {
    manual_flush_requested: Arc<AtomicU64>,
    config: IngestionConfig,
    schema: SchemaRef,
    mutable_segment: Arc<MutableSegment>,
    catalog: Arc<std::sync::RwLock<Catalog>>,
    data_dir: PathBuf,
    shutdown: Arc<AtomicBool>,
    stats: Arc<IngestionStats>,
    handle: Option<JoinHandle<()>>,
    completed: Arc<AtomicBool>,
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
        checkpoint: &OffsetCheckpoint,
        partition: i32,
        table_provider: Arc<super::mutable_table_provider::MutableTableProvider>,
        transforms: Option<Vec<TransformConfig>>,
        shared_upsert_manager: Option<Arc<std::sync::Mutex<PartitionUpsertManager>>>,
        health_registry: HealthRegistry,
        memory_pressure: Arc<AtomicU8>,
        segments_registry: crate::query_exec::MutableSegmentsRegistry,
        bitmap_registry: crate::bitmap_registry::BitmapRegistry,
        object_store_config: Option<std::sync::Arc<crate::object_storage::ObjectStorageConfig>>,
        iceberg_sink: Option<std::sync::Arc<crate::iceberg_sink::IcebergSink>>,
        validity_store: Option<(
            std::sync::Arc<crate::object_storage::ObjectStorageConfig>,
            std::sync::Arc<str>,
        )>,
        runtime: &Arc<IngestionRuntime>,
    ) -> Result<Self> {
        let start_offset = checkpoint
            .get(partition)
            .map_or(Offset::Beginning, |offset| Offset::Offset(offset + 1));

        // Retain the generation selected when this task was created. A queued
        // seal cannot adopt a later DROP/recreate generation at publication.
        let native_uuid = catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
            .get_table(&config.table_name)
            .with_context(|| format!("ingestion table '{}' missing", config.table_name))?
            .table_uuid()
            .to_owned();

        // Reconcile orphaned segments from prior crashes before starting consumption.
        {
            let cat = catalog
                .read()
                .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
            super::flush::reconcile_orphaned_segments(&data_dir, &config.table_name, &cat)?;
        }

        let _ = start_offset;

        let shutdown = runtime.source_shutdown(&config)?;
        let stats = Arc::new(IngestionStats::new());
        stats
            .durable_offset
            .store(checkpoint.get(partition).unwrap_or(-1), Ordering::Relaxed);
        let completed = Arc::new(AtomicBool::new(false));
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
            fail_point: AtomicU8::new(0),
            manual_flush_requested: Arc::clone(&manual_flush_requested),
            shutdown: Arc::clone(&shutdown),
            completed: Arc::clone(&completed),
            fixed_startup_bytes: runtime.baseline.bytes()
                + runtime.source_baseline_bytes
                + runtime.completion.as_slice().len(),
            stats: Arc::clone(&stats),
            config: config.clone(),
            native_uuid,
            schema: Arc::clone(&schema),
            deser_schema,
            mutable_segment: Arc::clone(&mutable_segment),
            catalog: Arc::clone(&catalog),
            data_dir: data_dir.clone(),
            partition,
            table_provider,
            transforms,
            upsert_manager: shared_upsert_manager,
            health_registry,
            memory_pressure,
            segments_registry,
            bitmap_registry,
            object_store_config,
            iceberg_sink,
            validity_store,
        };

        runtime.register(ctx)?;

        Ok(Self {
            manual_flush_requested,
            config,
            schema,
            mutable_segment,
            catalog,
            data_dir,
            shutdown,
            stats,
            handle: None,
            completed,
        })
    }

    /// Signal the ingestion loop to stop, flush remaining data, and wait for
    /// the task to complete.
    pub fn request_shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
    }

    pub async fn shutdown(&mut self) -> Result<()> {
        self.shutdown.store(true, Ordering::Relaxed);

        if let Some(handle) = self.handle.take() {
            handle.await.context("ingestion task panicked")?;
        }
        while !self.completed.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        anyhow::ensure!(
            !self.stats.flush_failed(),
            "ingestion shutdown failed to persist admitted input"
        );
        Ok(())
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
        contexts: Vec<LoopContext>,
        mut queues: Vec<
            Option<(
                Arc<StreamConsumer>,
                StreamPartitionQueue<DefaultConsumerContext>,
            )>,
        >,
        mut consumers: Vec<Option<Arc<StreamConsumer>>>,
        runtime: &IngestionRuntime,
    ) {
        let mut stopped = vec![false; contexts.len()];
        let probe = ReceiverProbe::new();
        Self::drain_startup_main(&contexts, &queues, &consumers, &mut stopped, &probe).await;

        loop {
            release_stopped_sources(&contexts, &stopped, &mut queues, &mut consumers);
            runtime
                .active_consumers
                .store(consumers.iter().flatten().count(), Ordering::Release);
            runtime
                .active_partition_queues
                .store(queues.iter().flatten().count(), Ordering::Release);
            if stopped.iter().all(|value| *value) {
                break;
            }
            let mut processed_data = false;
            for index in 0..contexts.len() {
                if stopped[index] {
                    continue;
                }
                let ctx = &contexts[index];
                let Some((consumer, queue)) = &queues[index] else {
                    continue;
                };
                if !Self::service_partition(&contexts, index, consumer, &mut stopped).await {
                    continue;
                }
                // Main queues can retain records fetched before partition splitting.
                // Serve one control delivery before this partition without retaining
                // an extra application queue or borrowed message.
                match Self::service_main_queue(
                    &contexts,
                    consumer,
                    &queues,
                    &mut stopped,
                    &probe,
                    false,
                )
                .await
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
                    Probe::Ready(Err(KafkaError::PartitionEOF(_)))
                    | Probe::Empty
                    | Probe::Retry => continue,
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
                    &contexts,
                    index,
                    consumer,
                    &mut stopped,
                    record.payload().unwrap_or_default(),
                    offset,
                )
                .await;
                drop(record);
                if stopped[index] {
                    Self::pause(ctx, consumer, true);
                    continue;
                }
                Self::pause(ctx, consumer, false);
                if Self::flush_due(ctx)
                    && let Err(error) = Self::flush_segment(ctx).await
                {
                    Self::fail(ctx, "persistence_failed", &error);
                    stop_table(&contexts, &mut stopped, &ctx.config.table_name);
                }
            }
            polling::finish_sweep(processed_data).await;
        }
        // Await real native queue/consumer destruction before announcing stop.
        drop(queues);
        drop(consumers);
        for ctx in contexts {
            ctx.completed.store(true, Ordering::Release);
        }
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
                if Self::flush_due(ctx)
                    && let Err(error) = Self::flush_segment(ctx).await
                {
                    Self::fail(ctx, "persistence_failed", &error);
                    stop_table(contexts, stopped, &ctx.config.table_name);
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
            if let Err((failed, error)) = Self::drain_all(contexts).await {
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
            if ctx.mutable_segment.num_rows() > 0
                && let Err(error) = Self::flush_segment(ctx).await
            {
                Self::fail(ctx, "persistence_failed", &error);
                stop_table(contexts, stopped, &ctx.config.table_name);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            return false;
        }
        Self::pause(ctx, consumer, false);
        // Time-triggered drain must not depend on another Kafka record.
        if Self::flush_due(ctx)
            && let Err(error) = Self::flush_segment(ctx).await
        {
            Self::fail(ctx, "persistence_failed", &error);
            stop_table(contexts, stopped, &ctx.config.table_name);
            return false;
        }
        true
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
            if !Self::wait_for_emergency_clear(contexts, index, consumer, stopped).await {
                break;
            }
            let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
                Self::process_record(ctx, payload, offset)
            }));
            match result {
                Ok(Ok(())) => break,
                Ok(Err(error)) => {
                    let capacity = capacity_error(&error);
                    if let Some(capacity) = capacity {
                        if !Self::handle_admission_failure(
                            contexts, index, consumer, stopped, offset, &error, &capacity,
                        )
                        .await
                        {
                            break;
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
            if ctx.shutdown.load(Ordering::Acquire) || stopped[index] {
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
    ) -> bool {
        use crate::memory_budget::CapacityErrorKind;
        let ctx = &contexts[index];
        if capacity.kind == CapacityErrorKind::Contended {
            Self::update_health(ctx, |h| "admission_contention".clone_into(&mut h.status));
            tokio::task::yield_now().await;
        } else if matches!(
            capacity.kind,
            CapacityErrorKind::Saturated | CapacityErrorKind::Oversized
        ) {
            ctx.stats.capacity_pauses.fetch_add(1, Ordering::Relaxed);
            Self::pause(ctx, consumer, true);
            Self::update_health(ctx, |h| "ingestion_capacity".clone_into(&mut h.status));
            let mut drained = false;
            // Source input in another partition can consume
            // this row's capacity; drain all reclaimable input
            // serially before classifying a reader pin.
            if contexts
                .iter()
                .any(|other| other.mutable_segment.num_rows() > 0)
            {
                if let Err((failed, seal_error)) = Self::drain_all(contexts).await {
                    Self::fail(&contexts[failed], "persistence_failed", &seal_error);
                    stop_table(contexts, stopped, &contexts[failed].config.table_name);
                    stopped[index] = true;
                } else {
                    drained = true;
                }
            }
            if stopped[index] {
                return false;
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
                return false;
            }
            if !drained {
                Self::update_health(ctx, |h| "reader_pinned".clone_into(&mut h.status));
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        } else {
            Self::fail(ctx, "error", error);
            stopped[index] = true;
            return false;
        }
        true
    }

    /// Persist live winners before reclaiming an entirely invalidated source.
    /// The node processing lane is stopped throughout this durability boundary.
    async fn drain_all(
        contexts: &[LoopContext],
    ) -> std::result::Result<(), (usize, anyhow::Error)> {
        for (index, ctx) in contexts.iter().enumerate() {
            if ctx.stats.flush_failed() {
                continue;
            }
            if crate::segment_query::Segment::row_count(ctx.mutable_segment.as_ref()) != Some(0)
                && ctx.mutable_segment.num_rows() > 0
            {
                Self::flush_segment(ctx)
                    .await
                    .map_err(|error| (index, error))?;
            }
        }
        for (index, ctx) in contexts.iter().enumerate() {
            if ctx.stats.flush_failed() {
                continue;
            }
            if ctx.mutable_segment.num_rows() > 0
                && crate::segment_query::Segment::row_count(ctx.mutable_segment.as_ref()) == Some(0)
            {
                let result = async {
                    let validity = crate::bitmap_registry::flush_dirty_bitmaps(
                        &ctx.bitmap_registry,
                        &ctx.catalog,
                        &ctx.data_dir,
                        &ctx.config.table_name,
                    )?;
                    Self::maybe_publish_shared_validity(ctx, &validity).await?;
                    Self::complete_flush(ctx, ctx.mutable_segment.latest_offset())
                }
                .await;
                result.map_err(|error| (index, error))?;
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

    fn flush_due(ctx: &LoopContext) -> bool {
        ctx.mutable_segment.num_rows() > 0
            && (ctx.mutable_segment.num_rows() >= ctx.config.max_rows_per_segment
                || ctx
                    .config
                    .max_segment_duration
                    .is_some_and(|d| ctx.mutable_segment.created_at().elapsed() >= d)
                || ctx
                    .config
                    .max_segment_bytes
                    .is_some_and(|max| ctx.mutable_segment.estimated_bytes() >= max))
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
        let required = ctx
            .mutable_segment
            .required_append_peak(&batch)?
            .checked_add(ctx.fixed_startup_bytes)
            .context("record input/capture/startup peak overflow")?;
        if let Some(budget) = ctx.mutable_segment.ingestion_budget()?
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
        let prepared = ctx.mutable_segment.prepare_append(batch.clone(), offset)?;
        #[cfg(test)]
        Self::inject_failure(ctx, 1)?;
        let publication = ctx
            .table_provider
            .publication_fence()
            .lock()
            .map_err(|e| anyhow::anyhow!("publication fence poisoned: {e}"))?;
        let previous_offset = ctx.mutable_segment.latest_offset();
        let mut manager = ctx
            .upsert_manager
            .as_ref()
            .map(|mutex| {
                mutex
                    .lock()
                    .map_err(|e| anyhow::anyhow!("upsert manager poisoned: {e}"))
            })
            .transpose()?;
        // Validate PK extraction and prior validity access before publishing any
        // append. One record is processed per lane; the finite scratch below is
        // transient decoder/storage workspace rather than retained input.
        let hashes = manager
            .as_ref()
            .map(|mgr| {
                (0..batch.num_rows())
                    .map(|row| mgr.hash_primary_key(&batch, row))
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?;
        if let (Some(manager), Some(hashes)) = (manager.as_ref(), hashes.as_ref()) {
            Self::validate_prior_validity(ctx, manager, hashes)?;
        }
        let start_row = ctx.mutable_segment.append_prepared_unfenced(prepared)?;
        #[cfg(test)]
        if let Err(error) = Self::inject_failure(ctx, 2) {
            ctx.mutable_segment
                .rollback_append_unfenced(start_row, previous_offset)?;
            return Err(error);
        }
        if let (Some(manager), Some(hashes)) = (manager.as_mut(), hashes) {
            Self::publish_upsert_rows(ctx, manager, hashes, start_row, previous_offset)?;
        }
        drop(manager);
        drop(publication);
        ctx.stats
            .rows_ingested
            .fetch_add(u64::try_from(batch.num_rows())?, Ordering::Relaxed);
        Self::update_health(ctx, |h| "consuming".clone_into(&mut h.status));
        Ok(())
    }

    fn validate_prior_validity(
        ctx: &LoopContext,
        manager: &crate::upsert::manager::PartitionUpsertManager,
        hashes: &[u64],
    ) -> Result<()> {
        for hash in hashes {
            if let Some(old) = manager.lookup(*hash)
                && let SegmentRef::Immutable { segment_id } = &old.segment_ref
            {
                let bitmap = crate::bitmap_registry::get_bitmap(
                    &ctx.bitmap_registry,
                    &ctx.config.table_name,
                    segment_id,
                )
                .context("prior row bitmap missing")?;
                drop(
                    bitmap
                        .read()
                        .map_err(|error| anyhow::anyhow!("prior bitmap poisoned: {error}"))?,
                );
            }
        }
        Ok(())
    }

    fn publish_upsert_rows(
        ctx: &LoopContext,
        mgr: &mut crate::upsert::manager::PartitionUpsertManager,
        hashes: Vec<u64>,
        start_row: u32,
        previous_offset: i64,
    ) -> Result<()> {
        let mut undo: Vec<(u64, Option<crate::upsert::manager::RecordLocation>)> = Vec::new();
        for (row, hash) in hashes.into_iter().enumerate() {
            let previous = mgr.add_record(
                hash,
                SegmentRef::Mutable(Arc::clone(&ctx.mutable_segment)),
                start_row + u32::try_from(row)?,
            );
            #[cfg(test)]
            let injected = Self::inject_failure(ctx, 3);
            #[cfg(not(test))]
            let injected: Result<()> = Ok(());
            let result = injected.and_then(|()| {
                previous.as_ref().map_or_else(
                    || Ok(()),
                    |previous| match &previous.segment_ref {
                        SegmentRef::Mutable(segment) => {
                            segment.invalidate_row_unfenced(previous.doc_id)
                        }
                        SegmentRef::Immutable { segment_id } => Self::invalidate_immutable_row(
                            &ctx.bitmap_registry,
                            &ctx.config.table_name,
                            segment_id,
                            previous.doc_id,
                        ),
                    },
                )
            });
            if let Err(error) = result {
                mgr.restore_record(hash, previous);
                for (hash, old) in undo.into_iter().rev() {
                    if let Some(old) = &old {
                        match &old.segment_ref {
                            SegmentRef::Mutable(segment) => {
                                segment.restore_row_unfenced(old.doc_id)?;
                            }
                            SegmentRef::Immutable { segment_id } => {
                                let bitmap = crate::bitmap_registry::get_bitmap(
                                    &ctx.bitmap_registry,
                                    &ctx.config.table_name,
                                    segment_id,
                                )
                                .context("rollback bitmap missing")?;
                                bitmap
                                    .write()
                                    .map_err(|e| anyhow::anyhow!("rollback bitmap poisoned: {e}"))?
                                    .insert(old.doc_id);
                            }
                        }
                    }
                    mgr.restore_record(hash, old);
                }
                ctx.mutable_segment
                    .rollback_append_unfenced(start_row, previous_offset)?;
                return Err(error.context("unpublished upsert rolled back"));
            }
            undo.push((hash, previous));
        }
        Ok(())
    }

    /// Invalidate a single row in an immutable (Parquet) segment by flipping
    /// a bit in the in-memory bitmap registry.
    ///
    /// This is a single in-memory operation — no disk I/O. The bitmap is
    /// flushed to disk during segment flush via `flush_dirty_bitmaps`.
    fn invalidate_immutable_row(
        bitmap_registry: &crate::bitmap_registry::BitmapRegistry,
        table_name: &str,
        segment_id: &str,
        doc_id: u32,
    ) -> Result<()> {
        let bitmap_lock =
            crate::bitmap_registry::get_bitmap(bitmap_registry, table_name, segment_id)
                .with_context(|| {
                    format!(
                        "no bitmap in registry for segment '{segment_id}' \
                         in table '{table_name}' — bitmap should have been \
                         registered when the segment was flushed or loaded"
                    )
                })?;

        bitmap_lock
            .write()
            .map_err(|e| anyhow::anyhow!("bitmap lock poisoned for segment '{segment_id}': {e}"))?
            .remove(doc_id);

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
            sorted_column: table.and_then(|t| t.sorted_column().map(String::from)),
            no_dictionary_columns: table.and_then(|t| t.no_dictionary_columns().map(<[_]>::to_vec)),
        };
        drop(cat);
        Ok(cfg)
    }

    /// Freeze the mutable segment, flush to Parquet, update the catalog, and
    /// write the offset checkpoint.
    async fn flush_segment(ctx: &LoopContext) -> Result<()> {
        // Capture estimated bytes before drop_flushed zeroes the counter.
        let estimated_bytes = ctx.mutable_segment.estimated_bytes();

        // FLA-118: capture the rows for the durable write WITHOUT dropping them
        // from the queryable snapshot. They stay countable through the Parquet
        // write + catalog commit + immutable refresh; `drop_flushed` clears them
        // only AFTER the new immutable segment is visible (see
        // `post_flush_updates`). On a flush failure we never drop, so the rows
        // remain in the mutable buffer for the retry.
        let (frozen, latest_offset) = ctx
            .mutable_segment
            .freeze_capture()
            .context("failed to capture mutable segment for flush")?;

        if frozen.is_empty() {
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
            sorted_column,
            no_dictionary_columns,
        } = Self::read_flush_index_config(ctx)?;

        Self::prepare_upsert_publication(ctx, &frozen).await?;
        let is_single_write = ctx.iceberg_sink.is_some();
        let write_config = crate::iceberg_sink::SegmentWriteConfig {
            bloom_filter_columns: bloom_filter_columns.as_deref(),
            sorted_column: sorted_column.as_deref(),
            no_dictionary_columns: no_dictionary_columns.as_deref(),
        };
        let watermark = crate::iceberg_sink::OffsetWatermark::new(
            ctx.config.topic.clone(),
            vec![(ctx.partition, latest_offset)],
        );
        let iceberg_write = if is_single_write {
            ctx.iceberg_sink
                .as_deref()
                .map(|sink| super::flush::IcebergSegmentWrite {
                    sink,
                    native_uuid: Some(&ctx.native_uuid),
                    watermark: &watermark,
                    write_config,
                })
        } else {
            None
        };

        let flush_start = std::time::Instant::now();
        let segment_meta = Self::flush_batches_with_retry(
            &frozen,
            &ctx.config.table_name,
            &ctx.data_dir,
            Arc::clone(&ctx.schema),
            star_tree_config.as_ref(),
            inverted_index_columns.as_deref(),
            bloom_filter_columns.as_deref(),
            sorted_column.as_deref(),
            no_dictionary_columns.as_deref(),
            ctx.partition,
            latest_offset,
            ctx.object_store_config.as_deref(),
            iceberg_write,
        )
        .await;
        let flush_elapsed = flush_start.elapsed().as_secs_f64();

        metrics::histogram!("flaredb_flush_duration_seconds", "table" => ctx.config.table_name.clone())
            .record(flush_elapsed);

        let segment_meta = Self::record_flush_outcome(ctx, segment_meta)?;

        if let Some(meta) = segment_meta {
            Self::finalize_after_flush(
                ctx,
                is_single_write,
                &frozen,
                meta,
                latest_offset,
                star_tree_config.as_ref(),
                write_config,
            )
            .await?;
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

    async fn prepare_upsert_publication(ctx: &LoopContext, frozen: &[RecordBatch]) -> Result<()> {
        let Some(sink) = ctx.iceberg_sink.as_deref() else {
            return Ok(());
        };
        let upsert = ctx
            .catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
            .get_table(&ctx.config.table_name)
            .and_then(|table| table.upsert_config().cloned());
        if let Some(config) = upsert {
            sink.prepare_upsert_table_with_generation(
                &ctx.config.table_name,
                frozen[0].schema().as_ref(),
                &config,
                &ctx.native_uuid,
            )
            .await
            .context("failed to establish durable upsert configuration before data publication")?;
        }
        Ok(())
    }

    /// Dispatch post-flush finalization: single-copy (M3 append-only) committed
    /// the data inside the flush, so just do local bookkeeping; otherwise the
    /// dual-write path does bookkeeping + the best-effort Iceberg commit.
    #[allow(clippy::too_many_arguments)]
    async fn finalize_after_flush(
        ctx: &LoopContext,
        is_single_write: bool,
        frozen: &[RecordBatch],
        meta: crate::catalog::SegmentMetadata,
        latest_offset: i64,
        star_tree_config: Option<&crate::star_tree::config::StarTreeConfig>,
        write_config: crate::iceberg_sink::SegmentWriteConfig<'_>,
    ) -> Result<()> {
        if is_single_write {
            Self::finalize_committed_segment(ctx, meta, latest_offset, star_tree_config).await
        } else {
            Self::finalize_sealed_segment(
                ctx,
                frozen,
                meta,
                latest_offset,
                star_tree_config,
                write_config,
            )
            .await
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

    /// Single-copy (M3 append-only) post-seal finalization. The ONE write to
    /// Iceberg already happened inside the flush (so `meta.parquet_location` is the
    /// Iceberg data-file URL); here we only apply the local catalog/bookkeeping and
    /// publish the star-tree config to Iceberg (5a) so a replica can learn it.
    /// There is NO second Iceberg commit (vs `finalize_sealed_segment`).
    async fn finalize_committed_segment(
        ctx: &LoopContext,
        meta: crate::catalog::SegmentMetadata,
        latest_offset: i64,
        star_tree_config: Option<&crate::star_tree::config::StarTreeConfig>,
    ) -> Result<()> {
        let pk_batches = Self::prepare_post_flush_pk(ctx, &meta).await?;
        let flushed_validity =
            Self::post_flush_updates(ctx, meta, latest_offset, pk_batches.as_deref())?;
        #[cfg(test)]
        Self::inject_failure(ctx, 4)?;
        Self::maybe_publish_shared_validity(ctx, &flushed_validity).await?;
        #[cfg(test)]
        Self::inject_failure(ctx, 5)?;
        // Publish the star-tree config so a stateless replica learns it (5a). The
        // data is already in Iceberg (the single write happened in the flush), so
        // unlike `maybe_commit_to_iceberg` there is no segment commit here.
        if let Some(sink) = ctx.iceberg_sink.as_deref()
            && let Some(config) = star_tree_config
            && let Err(e) = sink
                .set_table_star_tree_config(&ctx.config.table_name, config)
                .await
        {
            tracing::warn!(
                table = %ctx.config.table_name,
                error = %format!("{e:#}"),
                "failed to publish star-tree config to Iceberg (a read replica may not see it)",
            );
        }
        // Publish the upsert config too (so a replica's append-only gate works).
        Self::maybe_publish_upsert_config(ctx).await;
        #[cfg(test)]
        Self::inject_failure(ctx, 6)?;
        Self::complete_flush(ctx, latest_offset)?;
        #[cfg(test)]
        Self::inject_failure(ctx, 7)?;
        Ok(())
    }

    /// Post-seal finalization: apply local catalog updates + shared validity, then
    /// commit the sealed segment to the owned Iceberg sink. Extracted from
    /// `flush_segment` so each stays a cohesive unit.
    async fn finalize_sealed_segment(
        ctx: &LoopContext,
        frozen: &[RecordBatch],
        meta: crate::catalog::SegmentMetadata,
        latest_offset: i64,
        star_tree_config: Option<&crate::star_tree::config::StarTreeConfig>,
        write_config: crate::iceberg_sink::SegmentWriteConfig<'_>,
    ) -> Result<()> {
        let segment_id = meta.id.clone();
        let pk_batches = Self::prepare_post_flush_pk(ctx, &meta).await?;
        let flushed_validity =
            Self::post_flush_updates(ctx, meta, latest_offset, pk_batches.as_deref())?;
        #[cfg(test)]
        Self::inject_failure(ctx, 4)?;
        Self::maybe_publish_shared_validity(ctx, &flushed_validity).await?;
        #[cfg(test)]
        Self::inject_failure(ctx, 5)?;
        // Phase 3: after the local catalog commit, commit the sealed segment to
        // the owned Iceberg sink (best-effort — never fails the seal).
        let watermark = crate::iceberg_sink::OffsetWatermark::new(
            ctx.config.topic.clone(),
            vec![(ctx.partition, latest_offset)],
        );
        if let Some(first) = frozen.first() {
            // Use the post-capture schema after dictionary casts and invalid-row removal.
            let arrow_schema = first.schema();
            Self::maybe_commit_to_iceberg(
                ctx.iceberg_sink.as_deref(),
                crate::iceberg_sink::SegmentCommit {
                    table: &ctx.config.table_name,
                    arrow_schema: arrow_schema.as_ref(),
                    batches: frozen,
                    segment_id: &segment_id,
                    watermark: &watermark,
                    schema_id: 0,
                    write_config,
                },
                Some(&ctx.native_uuid),
                star_tree_config,
            )
            .await;
        }
        Self::maybe_publish_upsert_config(ctx).await;
        #[cfg(test)]
        Self::inject_failure(ctx, 6)?;
        Self::complete_flush(ctx, latest_offset)?;
        #[cfg(test)]
        Self::inject_failure(ctx, 7)?;
        Ok(())
    }

    /// Durable offset publication is last: local catalog, all required validity
    /// stores, and atomic immutable/mutable visibility precede the checkpoint.
    fn complete_flush(ctx: &LoopContext, latest_offset: i64) -> Result<()> {
        ctx.table_provider.finish_flush(
            &ctx.catalog,
            &ctx.config.table_name,
            &ctx.mutable_segment,
            || {
                let path = ctx
                    .data_dir
                    .join("tables")
                    .join(&ctx.config.table_name)
                    .join("offsets.json");
                let mut checkpoint = OffsetCheckpoint::load(&path, &ctx.config.topic)?;
                checkpoint.update(ctx.partition, latest_offset);
                checkpoint
                    .save(&path)
                    .context("failed to publish durable offset checkpoint")
            },
        )?;
        ctx.stats
            .durable_offset
            .store(latest_offset, Ordering::Relaxed);
        ctx.stats.flushes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Publish the table's upsert config to Iceberg table properties so a read
    /// replica can tell upsert from append-only (single-copy step 2: the gate that
    /// decides whether committed sealed data is served on the native scan path).
    /// Best-effort + idempotent (skips when unchanged); mirrors the star-tree
    /// config publish. No-op for append-only tables / when no sink is configured.
    async fn maybe_publish_upsert_config(ctx: &LoopContext) {
        let Some(sink) = ctx.iceberg_sink.as_deref() else {
            return;
        };
        let upsert_cfg = ctx.catalog.read().ok().and_then(|cat| {
            cat.get_table(&ctx.config.table_name)
                .and_then(|t| t.upsert_config().cloned())
        });
        if let Some(cfg) = upsert_cfg
            && let Err(e) = sink
                .set_table_upsert_config(&ctx.config.table_name, &cfg)
                .await
        {
            tracing::warn!(
                table = %ctx.config.table_name,
                error = %format!("{e:#}"),
                "failed to publish upsert config to Iceberg (a read replica may not see it)",
            );
        }
    }

    /// Best-effort (Phase 3): commit the just-sealed segment to the owned
    /// Iceberg sink, if one is configured.
    ///
    /// Runs AFTER the local catalog commit, so a sink failure can never block or
    /// fail the seal — the segment is already durable and queryable locally; a
    /// missing Iceberg commit is reconciled later. Idempotent on the segment id.
    ///
    /// Takes its inputs explicitly (rather than a `LoopContext`) so the seal→sink
    /// path is directly testable without standing up a full ingestion loop.
    async fn maybe_commit_to_iceberg(
        sink: Option<&crate::iceberg_sink::IcebergSink>,
        commit: crate::iceberg_sink::SegmentCommit<'_>,
        native_uuid: Option<&str>,
        star_tree_config: Option<&crate::star_tree::config::StarTreeConfig>,
    ) {
        let Some(sink) = sink else {
            return;
        };
        if commit.batches.is_empty() {
            return;
        }
        let table_name = commit.table;
        let segment_id = commit.segment_id;
        let result = if let Some(uuid) = native_uuid {
            sink.commit_segment_with_generation(commit, uuid).await
        } else {
            sink.commit_segment(commit).await
        };

        match &result {
            Ok(Some(info)) => tracing::info!(
                table = %table_name,
                segment = %segment_id,
                snapshot_id = info.snapshot_id,
                "committed sealed segment to Iceberg sink",
            ),
            Ok(None) => tracing::debug!(
                table = %table_name,
                segment = %segment_id,
                "sealed segment already in Iceberg sink (idempotent skip)",
            ),
            Err(e) => tracing::warn!(
                table = %table_name,
                segment = %segment_id,
                error = %format!("{e:#}"),
                "Iceberg sink commit failed; segment remains locally sealed, will reconcile",
            ),
        }

        // Phase 5a: publish the table's star-tree config to Iceberg table
        // properties so a stateless read replica can learn it. Only on a
        // successful commit (the owned table exists); idempotent (no-op when
        // unchanged), so this is a rare extra commit, not one per seal.
        if result.is_ok()
            && let Some(config) = star_tree_config
            && let Err(e) = sink.set_table_star_tree_config(table_name, config).await
        {
            tracing::warn!(
                table = %table_name,
                error = %format!("{e:#}"),
                "failed to publish star-tree config to Iceberg (a read replica may not see it)",
            );
        }
    }

    /// Phase 5c.2: publish each just-flushed segment's validity bitmap as a new
    /// immutable version in the shared index store, so the one piece of
    /// owned-segment state that is NOT rebuildable from the Parquet is durable
    /// beyond local disk. No-op when no shared index store is configured or
    /// nothing was flushed (append-only tables). Fail-loud (propagates) so a lost
    /// invalidation never silently resurrects deleted rows.
    async fn maybe_publish_shared_validity(
        ctx: &LoopContext,
        flushed_validity: &[(String, roaring::RoaringBitmap)],
    ) -> Result<()> {
        let Some((store_cfg, prefix)) = ctx.validity_store.as_ref() else {
            return Ok(());
        };
        if flushed_validity.is_empty() {
            return Ok(());
        }
        let catalog = Arc::clone(&ctx.catalog);
        let data_dir = ctx.data_dir.clone();
        let table = ctx.config.table_name.clone();
        let native_uuid = ctx.native_uuid.clone();
        let sink = ctx.iceberg_sink.clone();
        let store_cfg = Arc::clone(store_cfg);
        let prefix = Arc::clone(prefix);
        let flushed_validity = flushed_validity.to_vec();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let runtime = tokio::runtime::Handle::current();
            let catalog = catalog.read().map_err(|error| {
                anyhow::anyhow!("validity publication catalog poisoned: {error}")
            })?;
            let current = catalog
                .get_table(&table)
                .context("validity table has been dropped")?;
            anyhow::ensure!(
                current.table_uuid() == native_uuid,
                "validity publication generation has been dropped"
            );
            let gate = sink.as_ref().map(|sink| sink.maintenance_gate());
            let _maintenance = gate.as_ref().map(|gate| runtime.block_on(gate.lock()));
            let shared_uuid = if let Some(sink) = &sink {
                runtime
                    .block_on(sink.load_owned_table(&table))?
                    .metadata()
                    .uuid()
                    .to_string()
            } else {
                native_uuid.clone()
            };
            for (segment, bitmap) in flushed_validity {
                let qualified = crate::owned_recovery::persist_validity_binding(
                    &data_dir,
                    &store_cfg,
                    &prefix,
                    &table,
                    &segment,
                    &native_uuid,
                    &shared_uuid,
                )?;
                runtime.block_on(crate::shared_validity::publish_next(
                    &store_cfg, &prefix, &qualified, &segment, &bitmap,
                ))?;
            }
            drop(catalog);
            Ok(())
        })
        .await
        .context("shared validity publication worker failed")?
        .context("failed to publish UUID-bound shared validity versions")
    }

    /// Prepare storage input before entering the bounded publication section.
    async fn prepare_post_flush_pk(
        ctx: &LoopContext,
        meta: &crate::catalog::SegmentMetadata,
    ) -> Result<Option<Vec<RecordBatch>>> {
        // Persist local directory links before the catalog/checkpoint can name
        // the sealed files. This storage barrier runs outside publication.
        let table_dir = ctx.data_dir.join("tables").join(&ctx.config.table_name);
        let segment_dir = table_dir.join(&meta.id);
        if segment_dir.exists() {
            std::fs::File::open(&segment_dir)?.sync_all()?;
            std::fs::File::open(&table_dir)?.sync_all()?;
            std::fs::File::open(ctx.data_dir.join("tables"))?.sync_all()?;
        }
        if ctx.upsert_manager.is_none() {
            return Ok(None);
        }
        let columns = ctx
            .catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?
            .get_table(&ctx.config.table_name)
            .and_then(|table| table.upsert_config())
            .context("upsert configuration disappeared during seal")?
            .primary_key_columns
            .clone();
        let path = ctx
            .data_dir
            .join("tables")
            .join(&ctx.config.table_name)
            .join(&meta.id)
            .join("data.parquet");
        let batches = if path.exists() {
            tokio::task::spawn_blocking(move || -> Result<Vec<RecordBatch>> {
                let file = std::fs::File::open(path)?;
                let reader =
                    parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)?
                        .build()?;
                reader
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(Into::into)
            })
            .await
            .context("PK storage reader failed")??
        } else if let Some(sink) = ctx.iceberg_sink.as_deref() {
            let view = sink
                .capture_committed_snapshot(&ctx.config.table_name)
                .await?
                .context("committed table missing during PK publication")?;
            let file = view
                .data_files
                .iter()
                .find(|file| file.segment_id == meta.id)
                .context("sealed segment missing from committed generation")?;
            view.read_pk_batches(file, &columns).await?
        } else {
            let url = meta
                .parquet_location
                .as_ref()
                .context("sealed segment has no physical data location")?;
            let config = ctx
                .object_store_config
                .as_ref()
                .context("object storage configuration missing")?;
            crate::object_storage::read_record_batches(config, url, Some(&columns))
                .await?
                .1
        };
        Ok(Some(batches))
    }

    /// Update catalog, upsert index, offset checkpoint, and table provider
    /// after a successful flush.
    #[allow(clippy::too_many_lines)]
    fn post_flush_updates(
        ctx: &LoopContext,
        meta: crate::catalog::SegmentMetadata,
        _latest_offset: i64,
        pk_batches: Option<&[RecordBatch]>,
    ) -> Result<Vec<(String, roaring::RoaringBitmap)>> {
        let _publication = ctx
            .table_provider
            .publication_fence()
            .lock()
            .map_err(|e| anyhow::anyhow!("publication fence poisoned during seal: {e}"))?;
        let new_segment_id = meta.id.clone();
        ctx.table_provider
            .stage_flush_unfenced(ctx.mutable_segment.as_ref(), &new_segment_id)?;
        let flushed_row_count = meta.row_count;
        // Whether this segment's Parquet lives in object storage (M2 `tables/…`
        // or M3 Iceberg). Object-store seals write NO local data.parquet, so the
        // PK rebuild below streams the PK columns from object storage. See
        // `flush_batches_with_cube`.
        let is_s3_backed = meta.parquet_location.is_some();
        // The object-store URL (M2 `tables/…` or M3 Iceberg). Captured before
        // `meta` is moved into the catalog — the PK index is rebuilt by re-reading
        // PK columns from here (no local Parquet exists on either path).

        // Admission sees flush membership, validity and hot removal as one
        // manager-serialized publication, using compaction's lock order.
        let mut publication_manager = ctx
            .upsert_manager
            .as_ref()
            .map(|manager| {
                manager.lock().map_err(|error| {
                    anyhow::anyhow!("upsert manager poisoned during flush publication: {error}")
                })
            })
            .transpose()?;

        // Prepare initial disk validity before exposing catalog membership.
        // Readers and compaction must acquire one coherent membership/live-mask
        // generation; bitmap publication uses the catalog -> registry order.
        let segment_dir = ctx
            .data_dir
            .join("tables")
            .join(&ctx.config.table_name)
            .join(&new_segment_id);
        let initial_bitmap = if publication_manager.is_some() {
            prepare_initial_validity(
                &ctx.catalog,
                &ctx.config.table_name,
                &ctx.native_uuid,
                &new_segment_id,
                flushed_row_count,
                &segment_dir,
            )?
        } else {
            None
        };
        crate::bitmap_registry::publish_segment(
            &ctx.catalog,
            &ctx.bitmap_registry,
            &ctx.config.table_name,
            &ctx.native_uuid,
            meta,
            initial_bitmap,
        )?;

        // Initial membership and live validity are now visible together. Keep
        // the manager guard through PK remapping and mutable-row removal.
        if let Some(ref mut mgr) = publication_manager {
            // Manager precedes catalog, matching admission and compaction.
            let pk_max_entries = {
                let cat = ctx
                    .catalog
                    .read()
                    .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
                let uc = cat
                    .get_table(&ctx.config.table_name)
                    .and_then(|t| t.upsert_config());
                let resolved = uc.and_then(|uc| uc.max_entries);
                drop(cat);
                resolved
            };

            mgr.remap_source_to_immutable(&ctx.mutable_segment, &new_segment_id);

            mgr.rebuild_segment_index_from_batches(
                &new_segment_id,
                pk_batches.context("prepared PK storage input missing")?,
                None,
            )
            .context("failed to publish sealed PK index")?;

            // Evict PK index entries for the oldest segments if the index
            // exceeds the configured cap.
            if let Some(max_entries) = pk_max_entries {
                let evicted = mgr.evict_if_over_cap(max_entries, &ctx.config.table_name);
                if evicted > 0 {
                    tracing::info!(
                        table = ctx.config.table_name,
                        evicted,
                        remaining = mgr.len(),
                        max_entries,
                        "evicted PK index entries for oldest segments",
                    );
                }
            }
        }

        let flushed_validity = if ctx.upsert_manager.is_some() {
            crate::bitmap_registry::flush_dirty_bitmaps(
                &ctx.bitmap_registry,
                &ctx.catalog,
                &ctx.data_dir,
                &ctx.config.table_name,
            )?
        } else {
            Vec::new()
        };

        // Keep the manager through bitmap checkpoint publication; the remaining
        // cleanup only removes a stale local copy and cannot change visibility.
        drop(publication_manager);

        // Object-store seals (M2 `tables/…` and M3 Iceberg) write NO local
        // data.parquet — the data is PUT/committed straight to object storage and
        // every index builds from the in-memory batch. There is therefore nothing
        // to remove here. This guarded cleanup remains as a defensive sweep for a
        // pre-FLA-125 leftover (e.g. a segment dir staged by an older binary);
        // best-effort — a leftover local file only wastes disk and must never halt
        // ingestion.
        if is_s3_backed {
            let parquet_path = ctx
                .data_dir
                .join("tables")
                .join(&ctx.config.table_name)
                .join(&new_segment_id)
                .join("data.parquet");
            if parquet_path.exists()
                && let Err(e) = std::fs::remove_file(&parquet_path)
            {
                tracing::warn!(
                    table = ctx.config.table_name,
                    segment_id = %new_segment_id,
                    "uploaded segment to S3 but failed to remove stale local copy {}: {e}",
                    parquet_path.display(),
                );
            }
        }

        Ok(flushed_validity)
    }

    /// Attempt to flush frozen batches with exponential backoff.
    ///
    /// Retries up to [`MAX_FLUSH_RETRIES`] times. On transient failures the
    /// frozen data is retained (it is passed by reference), so each retry
    /// operates on the same batches. Returns the last error wrapped with
    /// context if all attempts fail.
    #[allow(clippy::too_many_arguments)]
    async fn flush_batches_with_retry(
        frozen: &[RecordBatch],
        table_name: &str,
        data_dir: &std::path::Path,
        schema: SchemaRef,
        star_tree_config: Option<&crate::star_tree::StarTreeConfig>,
        inverted_index_columns: Option<&[String]>,
        bloom_filter_columns: Option<&[crate::catalog::BloomFilterColumnConfig]>,
        sorted_column: Option<&str>,
        no_dictionary_columns: Option<&[String]>,
        partition: i32,
        latest_offset: i64,
        object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
        iceberg_write: Option<super::flush::IcebergSegmentWrite<'_>>,
    ) -> Result<Option<crate::catalog::SegmentMetadata>> {
        let mut last_error = None;

        for attempt in 0..MAX_FLUSH_RETRIES {
            // Call `flush_batches_with_cube` directly (not the `flush_batches`
            // wrapper) so we can thread the single-copy `iceberg_write` through;
            // `cube`/`range` stay `None` exactly as the wrapper passed them.
            match super::flush::flush_batches_with_cube(
                frozen.to_vec(),
                table_name,
                data_dir,
                Arc::clone(&schema),
                star_tree_config,
                None,
                inverted_index_columns,
                bloom_filter_columns,
                None,
                sorted_column,
                no_dictionary_columns,
                partition,
                latest_offset,
                object_store_config,
                iceberg_write,
            )
            .await
            {
                Ok(meta) => return Ok(meta),
                Err(e) => {
                    last_error = Some(e);
                    if attempt + 1 < MAX_FLUSH_RETRIES {
                        let delay = Duration::from_secs(1 << attempt);
                        tracing::warn!(
                            "flush attempt {}/{MAX_FLUSH_RETRIES} failed for table '{table_name}', \
                             retrying in {delay:?}: {:#}",
                            attempt + 1,
                            last_error.as_ref().expect("just set"),
                        );
                        tokio::time::sleep(delay).await;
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

    #[test]
    fn initial_validity_replay_preserves_committed_disk_invalidations() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut catalog = Catalog::load(root.path())?;
        catalog.create_table(
            "events",
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
        )?;
        let uuid = catalog.get_table("events").unwrap().table_uuid().to_owned();
        let catalog = Arc::new(std::sync::RwLock::new(catalog));
        let directory = root.path().join("segment");
        std::fs::create_dir(&directory)?;
        let initial =
            prepare_initial_validity(&catalog, "events", &uuid, "segment", 10, &directory)?
                .expect("fresh segment prepares validity");
        let metadata = crate::catalog::SegmentMetadata {
            id: "segment".into(),
            row_count: 10,
            size_bytes: 1,
            created_at: chrono::Utc::now(),
            index_config_hash: None,
            index_size_bytes: None,
            indexed_at: None,
            invalid_row_count: None,
            inverted_index_hash: None,
            bloom_filter_hash: None,
            range_index_hash: None,
            parquet_location: None,
        };
        let registry = crate::bitmap_registry::new_bitmap_registry();
        crate::bitmap_registry::publish_segment(
            &catalog,
            &registry,
            "events",
            &uuid,
            metadata.clone(),
            Some(initial),
        )?;
        let live = crate::bitmap_registry::get_bitmap(&registry, "events", "segment").unwrap();
        live.write().unwrap().remove(0);
        let bitmap_path = directory.join("valid_docs.bitmap");
        live.read()
            .unwrap()
            .serialize_into(std::fs::File::create(&bitmap_path)?)?;
        let invalidated_bytes = std::fs::read(&bitmap_path)?;
        assert!(
            prepare_initial_validity(&catalog, "events", &uuid, "segment", 10, &directory)?
                .is_none()
        );
        assert_eq!(std::fs::read(&bitmap_path)?, invalidated_bytes);
        assert!(!directory.join("valid_docs.bitmap.tmp").exists());
        crate::bitmap_registry::publish_segment(
            &catalog, &registry, "events", &uuid, metadata, None,
        )?;
        assert_eq!(live.read().unwrap().len(), 9);
        assert!(
            prepare_initial_validity(
                &catalog,
                "events",
                "different-generation",
                "segment",
                10,
                &directory
            )
            .is_err()
        );
        assert_eq!(std::fs::read(bitmap_path)?, invalidated_bytes);
        Ok(())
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "requires isolated Redpanda through testcontainers (Podman/Docker)"]
    async fn multi_partition_ingestion_consumes_all_partitions() {
        acceptance::broker_fixture().await;
    }

    /// Phase 3 (container-free): the exact seal→sink helper `flush_segment`
    /// invokes commits the sealed segment to an Iceberg catalog, stamped with the
    /// offset watermark, and is idempotent.
    ///
    /// Uses an in-process `MemoryCatalog` (in-memory `FileIO`) so it runs in the
    /// normal suite — no podman/MinIO. This closes the seal→sink integration gap
    /// without a live Kafka loop: it drives the real `maybe_commit_to_iceberg`
    /// end-to-end (write data file → `fast_append` → readback).
    #[tokio::test]
    async fn maybe_commit_to_iceberg_commits_sealed_segment_to_memory_catalog() {
        use std::collections::HashMap;

        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
        use futures::TryStreamExt as _;
        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
        use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableIdent};

        use crate::iceberg_sink::{IcebergSink, PROP_KAFKA_OFFSETS, PROP_SEGMENT_ID};

        // In-process Iceberg catalog (default `MemoryStorageFactory` → in-memory
        // `FileIO`); the warehouse path is just a key prefix.
        let tmp = tempfile::tempdir().expect("tmp");
        let warehouse = tmp.path().to_str().expect("utf8 path").to_owned();
        let memcat: Arc<dyn Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "owned",
                    HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_owned(), warehouse)]),
                )
                .await
                .expect("memory catalog"),
        );
        let sink = IcebergSink::with_catalog(Arc::clone(&memcat), "flaredb");

        // A sealed segment's captured batch (post-capture schema).
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new("v", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["US", "DE", "US"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef,
            ],
        )
        .expect("batch");
        let frozen = vec![batch];
        let frozen_schema = frozen[0].schema();
        let segment_id = "events__p0__o7";
        let cfg = crate::star_tree::config::StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![crate::star_tree::config::MetricAggregation {
                column: "v".to_owned(),
                functions: vec![crate::star_tree::config::AggregationFunction::Sum],
            }],
            max_leaf_records: 1,
        };

        // Drive the EXACT helper `flush_segment` calls after the local commit,
        // passing the star-tree config so the Phase-5a auto-publish fires.
        let watermark = crate::iceberg_sink::OffsetWatermark::new("events", vec![(0, 7)]);
        IngestionTask::maybe_commit_to_iceberg(
            Some(&sink),
            crate::iceberg_sink::SegmentCommit {
                table: "events",
                arrow_schema: frozen_schema.as_ref(),
                batches: &frozen,
                segment_id,
                watermark: &watermark,
                schema_id: 0,
                write_config: crate::iceberg_sink::SegmentWriteConfig::default(),
            },
            None,
            Some(&cfg),
        )
        .await;

        // Phase 5a: the config was published to the table property (so a replica
        // can learn it).
        assert_eq!(
            sink.get_table_star_tree_config("events").await,
            Some(cfg),
            "the star-tree config must be published to Iceberg table properties"
        );

        // The segment was committed with the watermark + segment id in the summary.
        let ident = TableIdent::new(
            NamespaceIdent::new("flaredb".to_owned()),
            "events".to_owned(),
        );
        let table = memcat.load_table(&ident).await.expect("committed table");
        let snap = table
            .metadata()
            .snapshots()
            .find(|s| {
                s.summary().additional_properties.get(PROP_SEGMENT_ID)
                    == Some(&segment_id.to_owned())
            })
            .expect("a snapshot for the sealed segment");
        assert_eq!(
            snap.summary().additional_properties.get(PROP_KAFKA_OFFSETS),
            Some(&"events:0=7".to_owned()),
            "the snapshot must carry the offset watermark"
        );

        // Idempotent: re-committing the same segment id adds no new snapshot.
        IngestionTask::maybe_commit_to_iceberg(
            Some(&sink),
            crate::iceberg_sink::SegmentCommit {
                table: "events",
                arrow_schema: frozen_schema.as_ref(),
                batches: &frozen,
                segment_id,
                watermark: &watermark,
                schema_id: 0,
                write_config: crate::iceberg_sink::SegmentWriteConfig::default(),
            },
            None,
            None,
        )
        .await;
        let reloaded = memcat.load_table(&ident).await.expect("reload");
        let count = reloaded
            .metadata()
            .snapshots()
            .filter(|s| {
                s.summary().additional_properties.get(PROP_SEGMENT_ID)
                    == Some(&segment_id.to_owned())
            })
            .count();
        assert_eq!(
            count, 1,
            "re-committing the same segment id must be a no-op"
        );

        // The sealed rows are readable back from the Iceberg commit.
        let scan = reloaded.scan().build().expect("scan");
        let batches: Vec<RecordBatch> = scan
            .to_arrow()
            .await
            .expect("to_arrow")
            .try_collect()
            .await
            .expect("collect");
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 3, "all sealed rows must be readable from Iceberg");
    }
}
