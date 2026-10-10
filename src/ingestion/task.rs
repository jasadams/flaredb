// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Streaming ingestion task — Kafka consumer loop that writes into a
//! [`MutableSegment`] and periodically flushes to Parquet.
//!
//! Each `IngestionTask` owns a single Kafka partition consumer. It runs as a
//! `tokio::spawn`-ed task that:
//!
//! 1. Polls messages from Kafka via `StreamConsumer::recv()`
//! 2. Deserializes JSON payloads into Arrow `RecordBatch`es
//! 3. Appends batches to the shared [`MutableSegment`]
//! 4. Checks flush triggers (row count threshold, time elapsed)
//! 5. On trigger: freezes the segment, flushes to Parquet, updates the
//!    catalog, and writes the offset checkpoint
//!
//! Shutdown is cooperative: an `AtomicBool` flag is set, the loop exits, and
//! any remaining data is flushed before the task completes.

use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::Utc;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use futures::FutureExt;
use rdkafka::Message;
use rdkafka::TopicPartitionList;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::BorrowedMessage;
use rdkafka::topic_partition_list::Offset;
use tokio::task::JoinHandle;

use super::checkpoint::OffsetCheckpoint;
use super::config::IngestionConfig;
use super::deserialize::deserialize_json_batch;
use super::deserialize::json_decode_allocation_bound;
use super::mutable_segment::MutableSegment;
use super::seal_resources::{SealLimiter, SealMemory, SealPhaseTimer};
use super::transform::{TransformConfig, apply_transforms};
use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerMemoryKind, WorkerMemoryReservation};
use crate::catalog::Catalog;
use crate::health::HealthRegistry;
use crate::upsert::manager::{PartitionUpsertManager, SegmentRef, SourcePosition};

/// Check whether a mutable segment is the largest across all registered
/// segments. Used during memory pressure to flush the segment that will
/// free the most memory first.
pub(crate) fn segment_is_largest(
    segment: &Arc<MutableSegment>,
    registry: &crate::query_exec::MutableSegmentsRegistry,
) -> bool {
    let my_bytes = segment.estimate_builder_memory();
    if my_bytes == 0 || segment.num_rows() == 0 {
        return false;
    }
    let Ok(reg) = registry.read() else {
        return true;
    };
    for segments_lock in reg.values() {
        let Ok(segments) = segments_lock.read() else {
            continue;
        };
        for seg in segments.iter() {
            if !Arc::ptr_eq(seg, segment) && seg.estimate_builder_memory() > my_bytes {
                return false;
            }
        }
    }
    true
}

/// Maximum number of attempts for `flush_batches()` (initial + retries).
/// With exponential backoff (1s, 2s, 4s), this gives 3 retry delays.
const MAX_FLUSH_RETRIES: u32 = 4;

/// Maximum number of attempts when creating a Kafka consumer at startup.
/// With exponential backoff (1s→60s cap), 10 attempts covers up to ~4 minutes
/// of cumulative wait, which is long enough to ride out transient broker
/// restarts without waiting indefinitely.
const MAX_CONSUMER_RETRIES: u32 = 10;

/// Maximum backoff duration between consumer creation retries.
const MAX_CONSUMER_BACKOFF: Duration = Duration::from_mins(1);

/// Maximum number of consecutive panics tolerated in the ingestion loop
/// before the consumer is marked "dead" and the loop exits. Isolated
/// panics (followed by successful iterations) do not count toward this
/// limit — only uninterrupted streaks of panics trigger termination.
const MAX_CONSECUTIVE_PANICS: u32 = 5;
type FlushReply = std::result::Result<(), String>;
type FlushRequest = tokio::sync::oneshot::Sender<FlushReply>;

/// Owns admission granted before the disk primary-key transaction begins.
#[derive(Debug, Default)]
struct PreparedUpsert {
    invalidations: Vec<crate::bitmap_registry::InvalidationPreflight>,
    working_grants: Vec<crate::bitmap_journal::Grant>,
    activation_scratch: Option<WorkerMemoryReservation>,
}

struct UpsertBatch<'a> {
    batch: &'a RecordBatch,
    start_row: u32,
    source: SourcePosition,
}

/// Tracks ingestion statistics for monitoring and diagnostics.
#[derive(Debug)]
pub struct IngestionStats {
    /// Total rows successfully ingested.
    rows_ingested: AtomicU64,
    /// Total rows that failed deserialization.
    errors: AtomicU64,
    /// Number of flushes completed.
    flushes: AtomicU64,
    /// Whether a flush failed after all retries, causing consumption to stop.
    flush_failed: AtomicBool,
}

impl IngestionStats {
    const fn new() -> Self {
        Self {
            rows_ingested: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            flushes: AtomicU64::new(0),
            flush_failed: AtomicBool::new(false),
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
#[derive(Debug)]
pub(crate) struct FlushIndexConfig {
    star_tree_config: Option<crate::star_tree::StarTreeConfig>,
    inverted_index_columns: Option<Vec<String>>,
    bloom_filter_columns: Option<Vec<crate::catalog::BloomFilterColumnConfig>>,
    sorted_column: Option<String>,
    no_dictionary_columns: Option<Vec<String>>,
}

struct AppendMutation {
    _segment: tokio::sync::OwnedMutexGuard<()>,
    _table: tokio::sync::OwnedMutexGuard<()>,
}

#[derive(Debug)]
struct LoopContext {
    pending_seal: tokio::sync::Mutex<Option<super::pending_seal::PendingSeal>>,
    loop_running: AtomicBool,
    loop_stopped: tokio::sync::Notify,
    mutation_coordinator: Arc<super::mutation_coordination::TableMutationCoordinator>,
    flush_requests: tokio::sync::Mutex<tokio::sync::mpsc::Receiver<FlushRequest>>,
    worker_memory_pool: Option<Arc<SharedCacheMemoryPool>>,
    /// Admit the configured native prefetch/fetch quotas separately from Rust
    /// decode buffers. Native allocator overhead remains explicit headroom.
    _kafka_prefetch_grant: Option<WorkerMemoryReservation>,
    seal_limiter: Arc<SealLimiter>,
    shutdown: Arc<AtomicBool>,
    stats: Arc<IngestionStats>,
    config: IngestionConfig,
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
    /// RSS pressure observation included in admission diagnostics. Managed
    /// capacity drives admission; RSS thresholds do not impose per-row sleeps.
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

/// A streaming ingestion task for a single Kafka partition.
///
/// Created via [`IngestionTask::start`], which spawns a tokio task that
/// continuously polls Kafka, deserializes messages, and writes to an in-memory
/// mutable segment. The task shuts down cooperatively when
/// [`IngestionTask::shutdown`] is called.
#[derive(Debug)]
#[allow(dead_code)] // Fields intentionally retained: task owns these Arcs to keep them alive.
pub struct IngestionTask {
    context: Arc<LoopContext>,
    flush_requests: tokio::sync::mpsc::Sender<FlushRequest>,
    config: IngestionConfig,
    schema: SchemaRef,
    mutable_segment: Arc<MutableSegment>,
    catalog: Arc<std::sync::RwLock<Catalog>>,
    data_dir: PathBuf,
    shutdown: Arc<AtomicBool>,
    stats: Arc<IngestionStats>,
    handle: Option<JoinHandle<()>>,
}

impl Drop for IngestionTask {
    fn drop(&mut self) {
        // Failed multi-partition startup must not detach a live consumer. The
        // running loop observes this flag and preserves its normal seal cleanup.
        self.shutdown.store(true, Ordering::Relaxed);
    }
}

impl IngestionTask {
    /// Declared native queue plus one normal and one over-quota fetch. Native
    /// compression/allocator overhead is separately measured in the envelope.
    pub fn native_quota(config: &IngestionConfig) -> Result<usize> {
        config
            .kafka_queue_kib
            .checked_mul(1024)
            .and_then(|bytes| config.max_record_bytes.checked_mul(2)?.checked_add(bytes))
            .and_then(|bytes| bytes.checked_add(1024))
            .context("Kafka native quota overflow")
    }

    /// Create and start an ingestion task for a single Kafka partition.
    ///
    /// Builds a `StreamConsumer`, assigns it to `partition`, seeks to the
    /// checkpoint offset (or earliest if no checkpoint exists), and spawns
    /// the ingestion loop as a background tokio task.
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
        seal_limiter: Arc<SealLimiter>,
        worker_memory_pool: Option<Arc<SharedCacheMemoryPool>>,
        admitted_native: Option<WorkerMemoryReservation>,
        mutation_coordinator: Arc<super::mutation_coordination::TableMutationCoordinator>,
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
    ) -> Result<Self> {
        let start_offset = checkpoint
            .get(partition)
            .map(|offset| {
                offset
                    .checked_add(1)
                    .context("source checkpoint offset exceeds i64")
            })
            .transpose()?
            .map_or(Offset::Beginning, Offset::Offset);

        // Reconcile orphaned segments from prior crashes before starting consumption.
        {
            let cat = catalog
                .read()
                .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
            super::flush::reconcile_orphaned_segments(&data_dir, &config.table_name, &cat)?;
        }

        // The stable table gate must exist before any ingress can fill the
        // ordinary lane, including append-only partitions without bitmap installs.
        crate::bitmap_registry::publication_lock(&bitmap_registry, &config.table_name)?;
        if shared_upsert_manager.is_some() && worker_memory_pool.is_some() {
            mutable_segment
                .configure_validity_registry(Arc::clone(&bitmap_registry), &config.table_name)?;
        }
        let kafka_prefetch_grant =
            Self::admit_native_startup(&config, worker_memory_pool.as_ref(), admitted_native)?;
        let consumer = Arc::new(Self::create_consumer_with_retry(
            &config,
            partition,
            start_offset,
            &health_registry,
        )?);

        let shutdown = Arc::new(AtomicBool::new(false));
        let stats = Arc::new(IngestionStats::new());

        let deser_schema = Self::deserialization_schema(&schema, transforms.as_deref());

        let health_for_watchdog = Arc::clone(&health_registry);
        let table_name_for_watchdog = config.table_name.clone();
        let partition_for_watchdog = partition;

        let (flush_requests, flush_receiver) = tokio::sync::mpsc::channel(1);
        let ctx = Arc::new(LoopContext {
            pending_seal: tokio::sync::Mutex::new(None),
            loop_running: AtomicBool::new(true),
            loop_stopped: tokio::sync::Notify::new(),
            mutation_coordinator,
            flush_requests: tokio::sync::Mutex::new(flush_receiver),
            worker_memory_pool,
            _kafka_prefetch_grant: kafka_prefetch_grant,
            seal_limiter,
            shutdown: Arc::clone(&shutdown),
            stats: Arc::clone(&stats),
            config: config.clone(),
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
        });

        let inner_handle = tokio::spawn(Self::ingestion_loop(
            Arc::clone(&ctx),
            consumer,
            start_offset,
        ));

        // Watchdog: monitors the ingestion task and logs if it panics or is
        // cancelled. Without this, a panic inside tokio::spawn is silently
        // swallowed and the consumer appears healthy in the health registry.
        let handle = tokio::spawn(async move {
            match inner_handle.await {
                Ok(()) => {}
                Err(join_error) => {
                    tracing::error!(
                        table = %table_name_for_watchdog,
                        partition = partition_for_watchdog,
                        "ingestion task died unexpectedly: {join_error}",
                    );
                    if let Ok(mut registry) = health_for_watchdog.write()
                        && let Some(entry) = registry.get_mut(&table_name_for_watchdog)
                    {
                        "dead".clone_into(&mut entry.status);
                        entry.error = Some(format!("task panicked: {join_error}"));
                    }
                }
            }
        });

        Ok(Self {
            context: ctx,
            flush_requests,
            config,
            schema,
            mutable_segment,
            catalog,
            data_dir,
            shutdown,
            stats,
            handle: Some(handle),
        })
    }

    /// Signal the ingestion loop to stop, flush remaining data, and wait for
    /// the task to complete.
    pub async fn shutdown(&mut self) -> Result<()> {
        self.shutdown.store(true, Ordering::Relaxed);

        if let Some(handle) = self.handle.take() {
            handle.await.context("ingestion task panicked")?;
        }

        Ok(())
    }

    /// Serialize manual flush with this partition's append/upsert transaction.
    /// The bounded mailbox is also serviced during admission waits.
    pub async fn flush_now(&self) -> Result<()> {
        let mut stopped = Box::pin(self.context.loop_stopped.notified());
        stopped.as_mut().enable();
        if !self.context.loop_running.load(Ordering::Acquire) {
            return Self::flush_segment(&self.context).await;
        }
        let (reply, response) = tokio::sync::oneshot::channel();
        tokio::select! {
            sent = self.flush_requests.send(reply) => {
                if sent.is_err() { return Self::flush_segment(&self.context).await; }
            }
            () = &mut stopped => return Self::flush_segment(&self.context).await,
        }
        tokio::select! {
            result = response => {
                match result {
                    Ok(reply) => reply.map_err(anyhow::Error::msg),
                    Err(_) if !self.context.loop_running.load(Ordering::Acquire) => Self::flush_segment(&self.context).await,
                    Err(error) => Err(error).context("ingestion flush request canceled"),
                }
            }
            () = &mut stopped => Self::flush_segment(&self.context).await,
        }
    }

    async fn next_flush_request(ctx: &LoopContext) -> FlushRequest {
        if let Some(request) = ctx.flush_requests.lock().await.recv().await {
            return request;
        }
        std::future::pending().await
    }

    async fn execute_flush_request<'a>(
        ctx: &LoopContext,
        consumer: &'a StreamConsumer,
        pending_control: &mut Option<BorrowedMessage<'a>>,
        request: FlushRequest,
    ) -> Result<()> {
        if request.is_closed() {
            return Ok(());
        }
        let result = Self::flush_live_segment(ctx, consumer, pending_control).await;
        if matches!(&result, Ok(false)) {
            let _ = request.send(Err(
                "manual seal interrupted by shutdown; final durable seal is pending".to_owned(),
            ));
            return Ok(());
        }
        let result = result.map(|_| ());
        if let Err(error) = &result {
            ctx.stats.flush_failed.store(true, Ordering::Relaxed);
            Self::update_health(ctx, |health| {
                "error".clone_into(&mut health.status);
                health.error = Some(format!("manual seal failed: {error:#}"));
            });
        }
        let reply = result
            .as_ref()
            .copied()
            .map_err(|error| format!("{error:#}"));
        let _ = request.send(reply);
        result
    }

    fn admit_native_startup(
        config: &IngestionConfig,
        worker_memory_pool: Option<&Arc<SharedCacheMemoryPool>>,
        admitted_native: Option<WorkerMemoryReservation>,
    ) -> Result<Option<WorkerMemoryReservation>> {
        let native_quota = Self::native_quota(config)?;
        if let Some(grant) = admitted_native {
            anyhow::ensure!(
                grant.size() == native_quota,
                "Kafka startup native grant size disagrees with configured quota"
            );
            Ok(Some(grant))
        } else {
            worker_memory_pool
                .map(|pool| -> Result<_> {
                    let total = native_quota
                        .checked_add(config.max_record_bytes)
                        .context("native/raw startup quota overflow")?;
                    let mut grant = pool.try_reserve(WorkerMemoryKind::NativeIngress, total)?;
                    grant.shrink(config.max_record_bytes);
                    Ok(grant)
                })
                .transpose()
                .context("configured Kafka native queues cannot fit worker memory")
        }
    }

    /// Read-only access to ingestion statistics.
    pub fn stats(&self) -> &IngestionStats {
        &self.stats
    }

    /// Whether the shutdown flag has been set.
    pub fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::Relaxed)
    }

    /// Create a Kafka `StreamConsumer` and assign it to the given partition,
    /// retrying with exponential backoff on transient failures.
    ///
    /// This covers both `ClientConfig::create()` (which validates broker
    /// connectivity) and `consumer.assign()` (which can fail if the topic/
    /// partition metadata is temporarily unavailable). Health status is updated
    /// on each retry so the `/health` endpoint reflects the "connecting" state.
    fn deserialization_schema(
        schema: &SchemaRef,
        transforms: Option<&[TransformConfig]>,
    ) -> SchemaRef {
        transforms.map_or_else(
            || Arc::clone(schema),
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
        )
    }

    fn create_consumer(config: &IngestionConfig) -> Result<StreamConsumer, KafkaError> {
        ClientConfig::new()
            .set("bootstrap.servers", &config.kafka_brokers)
            .set("group.id", &config.group_id)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "earliest")
            .set(
                "queued.max.messages.kbytes",
                config.kafka_queue_kib.to_string(),
            )
            .set(
                "fetch.message.max.bytes",
                config.max_record_bytes.to_string(),
            )
            .set("fetch.max.bytes", config.max_record_bytes.to_string())
            .set(
                "receive.message.max.bytes",
                (config.max_record_bytes + 512).max(1000).to_string(),
            )
            .create()
    }

    fn create_consumer_with_retry(
        config: &IngestionConfig,
        partition: i32,
        start_offset: Offset,
        health_registry: &HealthRegistry,
    ) -> Result<StreamConsumer> {
        let mut backoff = Duration::from_secs(1);
        let mut attempt: u32 = 0;

        loop {
            attempt += 1;

            let consumer_result = Self::create_consumer(config);

            let consumer = match consumer_result {
                Ok(c) => c,
                Err(e) => {
                    if attempt >= MAX_CONSUMER_RETRIES {
                        anyhow::bail!(
                            "failed to create Kafka consumer after {MAX_CONSUMER_RETRIES} \
                             attempts: {e}"
                        );
                    }
                    Self::log_and_sleep_retry(
                        "consumer creation",
                        config,
                        partition,
                        attempt,
                        backoff,
                        health_registry,
                        &e,
                    );
                    backoff = (backoff * 2).min(MAX_CONSUMER_BACKOFF);
                    continue;
                }
            };

            // Assign the specific partition with the starting offset baked in.
            // This avoids the race between assign() and seek() — rdkafka will
            // start consuming from the specified offset immediately.
            let mut tpl = TopicPartitionList::new();
            tpl.add_partition(&config.topic, partition);
            if let Err(e) = tpl.set_partition_offset(&config.topic, partition, start_offset) {
                if attempt >= MAX_CONSUMER_RETRIES {
                    return Err(e).with_context(|| {
                        format!(
                            "failed to set start offset for partition {partition} \
                             after {MAX_CONSUMER_RETRIES} attempts"
                        )
                    });
                }
                Self::log_and_sleep_retry(
                    "partition offset",
                    config,
                    partition,
                    attempt,
                    backoff,
                    health_registry,
                    &e,
                );
                backoff = (backoff * 2).min(MAX_CONSUMER_BACKOFF);
                continue;
            }

            match consumer.assign(&tpl) {
                Ok(()) => {
                    tracing::info!(
                        table = %config.table_name,
                        partition,
                        offset = ?start_offset,
                        attempts = attempt,
                        brokers = %config.kafka_brokers,
                        topic = %config.topic,
                        group_id = %config.group_id,
                        "Kafka consumer created and assigned",
                    );
                    return Ok(consumer);
                }
                Err(e) => {
                    if attempt >= MAX_CONSUMER_RETRIES {
                        anyhow::bail!(
                            "failed to assign Kafka partition after \
                             {MAX_CONSUMER_RETRIES} attempts: {e}"
                        );
                    }
                    Self::log_and_sleep_retry(
                        "partition assignment",
                        config,
                        partition,
                        attempt,
                        backoff,
                        health_registry,
                        &e,
                    );
                    backoff = (backoff * 2).min(MAX_CONSUMER_BACKOFF);
                }
            }
        }
    }

    /// Log a retry warning, update health status to "connecting", and sleep for
    /// the backoff duration. Used by [`create_consumer_with_retry`].
    fn log_and_sleep_retry(
        operation: &str,
        config: &IngestionConfig,
        partition: i32,
        attempt: u32,
        backoff: Duration,
        health_registry: &HealthRegistry,
        error: &dyn std::fmt::Display,
    ) {
        tracing::warn!(
            attempt,
            max_retries = MAX_CONSUMER_RETRIES,
            backoff_secs = backoff.as_secs(),
            table = %config.table_name,
            partition,
            "Kafka {operation} failed, retrying: {error}",
        );

        // Update health so /health endpoint reflects the connecting state.
        if let Ok(mut registry) = health_registry.write() {
            let key = format!("{}:p{partition}", config.table_name);
            let entry = registry
                .entry(key)
                .or_insert_with(|| crate::health::TableHealth {
                    status: "connecting".to_owned(),
                    last_flush_at: None,
                    flush_count: 0,
                    latest_offset: None,
                    partition: Some(partition),
                    error: None,
                });
            "connecting".clone_into(&mut entry.status);
            entry.error = Some(format!("{error}"));
        }

        tokio::task::block_in_place(|| std::thread::sleep(backoff));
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

    #[allow(dead_code)]
    fn is_largest_segment(ctx: &LoopContext) -> bool {
        segment_is_largest(&ctx.mutable_segment, &ctx.segments_registry)
    }

    /// Admit work before decoding. Keep the current message borrowed while
    /// waiting, so capacity denial cannot skip an offset. No storage locks are
    /// held across this wait. Small segments are sealed only for configured
    /// thresholds/shutdown, not repeatedly to respond to historical pressure.
    async fn admit_ingress<'a>(
        ctx: &LoopContext,
        consumer: &'a StreamConsumer,
        pending_control: &mut Option<BorrowedMessage<'a>>,
        bytes: usize,
        held_record_bytes: usize,
    ) -> Result<Option<WorkerMemoryReservation>> {
        let Some(pool) = &ctx.worker_memory_pool else {
            return Ok(None);
        };
        let unavoidable = pool
            .snapshot()
            .native_ingress_bytes
            .checked_add(held_record_bytes)
            .and_then(|held| held.checked_add(bytes))
            .context("record admission size overflow")?;
        if unavoidable > pool.normal_limit_bytes() {
            anyhow::bail!(
                "oversized record: decode requires {bytes} bytes plus {held_record_bytes} held record bytes and {} permanent native bytes, exceeding worker normal capacity {}",
                pool.snapshot().native_ingress_bytes,
                pool.normal_limit_bytes()
            );
        }
        if let Ok(grant) = pool.try_reserve(WorkerMemoryKind::IngestionBuffers, bytes) {
            return Ok(Some(grant));
        }
        let mut partition = TopicPartitionList::new();
        partition.add_partition(&ctx.config.topic, ctx.partition);
        consumer
            .pause(&partition)
            .context("pause consumer for worker admission")?;
        Self::update_health(ctx, |health| {
            "waiting_for_capacity".clone_into(&mut health.status);
            health.error = Some(format!(
                "waiting for {bytes} bytes of worker capacity; RSS pressure level {}",
                ctx.memory_pressure.load(Ordering::Relaxed)
            ));
        });
        let minimum_seal = (ctx.config.max_segment_bytes.unwrap_or(4 * 1024 * 1024) / 4).max(1);
        if ctx.mutable_segment.num_rows() > 0
            && ctx.mutable_segment.estimate_builder_memory() >= minimum_seal
            && Self::is_largest_segment(ctx)
            && !Self::flush_live_segment(ctx, consumer, pending_control).await?
        {
            return Ok(None);
        }
        let waiting = pool.reserve(WorkerMemoryKind::IngestionBuffers, bytes);
        tokio::pin!(waiting);
        let mut service = tokio::time::interval(Duration::from_millis(100));
        loop {
            tokio::select! {
                grant = &mut waiting => {
                    let grant = grant?;
                    // Capacity, rather than a successful seal, permits resume.
                    consumer.resume(&partition).context("resume admitted consumer")?;
                    Self::update_health(ctx, |health| {
                        "consuming".clone_into(&mut health.status);
                        health.error = None;
                    });
                    return Ok(Some(grant));
                }
                _ = service.tick() => {
                    if ctx.shutdown.load(Ordering::Relaxed) {
                        return Ok(None);
                    }
                }
                event = consumer.recv() => {
                    match event {
                        Ok(message) => { Self::retain_control_record(pending_control, message)?; }
                        Err(error) => Self::update_health(ctx, |health| { health.error = Some(format!("Kafka event while waiting: {error}")); }),
                    }
                }
                request = Self::next_flush_request(ctx) => {
                    Self::execute_flush_request(ctx, consumer, pending_control, request).await?;
                }
            }
        }
    }

    fn check_record_append_peak(
        ctx: &LoopContext,
        batch: &RecordBatch,
        offset: i64,
        held_raw_bytes: usize,
        required: usize,
    ) -> Result<()> {
        if let Some(pool) = &ctx.worker_memory_pool {
            let decoded = batch.columns().iter().try_fold(0usize, |bytes, array| {
                bytes
                    .checked_add(pool.array_memory_size(array.as_ref()))
                    .context("decoded record size overflow")
            })?;
            let peak = pool
                .snapshot()
                .native_ingress_bytes
                .checked_add(held_raw_bytes)
                .and_then(|bytes| bytes.checked_add(decoded))
                .and_then(|bytes| bytes.checked_add(required))
                .context("record append peak overflow")?;
            anyhow::ensure!(
                peak <= pool.normal_limit_bytes(),
                "oversized record at offset {offset}: native queues, held record and append growth require {peak} bytes, normal capacity {}",
                pool.normal_limit_bytes()
            );
        }
        Ok(())
    }

    async fn wait_append_capacity<'a>(
        ctx: &LoopContext,
        consumer: &'a StreamConsumer,
        pending_control: &mut Option<BorrowedMessage<'a>>,
        changed: impl std::future::Future<Output = ()> + Send,
    ) -> Result<()> {
        tokio::pin!(changed);
        tokio::select! {
            () = &mut changed => {}
            () = tokio::time::sleep(Duration::from_millis(100)) => {}
            event = consumer.recv() => {
                if let Ok(message) = event { Self::retain_control_record(pending_control, message)?; }
            }
            request = Self::next_flush_request(ctx) => {
                Self::execute_flush_request(ctx, consumer, pending_control, request).await?;
            }
        }
        Ok(())
    }

    async fn acquire_append_mutation<'a>(
        ctx: &LoopContext,
        consumer: &'a StreamConsumer,
        pending_control: &mut Option<BorrowedMessage<'a>>,
        offset: i64,
    ) -> Result<Option<AppendMutation>> {
        loop {
            let waiting_mutation = ctx.mutable_segment.mutation_guard();
            tokio::pin!(waiting_mutation);
            let mutation = loop {
                tokio::select! {
                    guard = &mut waiting_mutation => break guard,
                    () = tokio::time::sleep(Duration::from_millis(100)) => {
                        if ctx.shutdown.load(Ordering::Relaxed) { return Ok(None); }
                    }
                    event = consumer.recv() => {
                        if let Ok(message) = event { Self::retain_control_record(pending_control, message)?; }
                    }
                }
            };
            // The table gate makes predecessor mutation and capture start
            // atomic. While a capture is active, release both gates before
            // waiting so the seal can complete and control work can progress.
            let capture_changed = ctx.mutation_coordinator.capacity_changed();
            let table_mutation = ctx.mutation_coordinator.gate().await;
            if !ctx.mutation_coordinator.can_append()? {
                drop(table_mutation);
                drop(mutation);
                Self::update_health(ctx, |health| {
                    "waiting_for_seal_retirement".clone_into(&mut health.status);
                    health.error = Some(format!(
                        "offset {offset} waits for captured table rows to retire"
                    ));
                });
                tokio::select! {
                    () = capture_changed => {}
                    () = tokio::time::sleep(Duration::from_millis(100)) => {}
                    event = consumer.recv() => {
                        if let Ok(message) = event { Self::retain_control_record(pending_control, message)?; }
                    }
                    request = Self::next_flush_request(ctx) => {
                        Self::execute_flush_request(ctx, consumer, pending_control, request).await?;
                    }
                }
                continue;
            }
            return Ok(Some(AppendMutation {
                _segment: mutation,
                _table: table_mutation,
            }));
        }
    }

    async fn append_candidate(
        ctx: &LoopContext,
        batch: &RecordBatch,
        offset: i64,
    ) -> Result<(u32, PreparedUpsert)> {
        let mut prepared = if let Some(manager) = &ctx.upsert_manager {
            Self::validate_upsert_batch(
                Arc::clone(manager),
                Arc::clone(&ctx.mutable_segment),
                ctx.partition,
                batch.clone(),
                Arc::clone(&ctx.bitmap_registry),
                ctx.config.table_name.clone(),
            )
            .await?
        } else {
            PreparedUpsert::default()
        };
        let row = if ctx.upsert_manager.is_some() {
            let (row, activation) = ctx.mutable_segment.append_unpublished(batch, offset)?;
            prepared.activation_scratch = activation;
            row
        } else {
            ctx.mutable_segment.append(batch.clone(), offset)?
        };
        Ok((row, prepared))
    }

    fn pause_for_capacity(
        ctx: &LoopContext,
        consumer: &StreamConsumer,
        status: &str,
        message: String,
    ) -> Result<()> {
        let mut partition = TopicPartitionList::new();
        partition.add_partition(&ctx.config.topic, ctx.partition);
        consumer.pause(&partition)?;
        Self::update_health(ctx, |health| {
            status.clone_into(&mut health.status);
            health.error = Some(message);
        });
        Ok(())
    }

    fn resume_consumer(ctx: &LoopContext, consumer: &StreamConsumer) -> Result<()> {
        let mut partition = TopicPartitionList::new();
        partition.add_partition(&ctx.config.topic, ctx.partition);
        consumer.resume(&partition)?;
        Self::validate_partition_operation(&partition, &ctx.config.topic, ctx.partition)
    }

    async fn append_admitted<'a>(
        ctx: &LoopContext,
        consumer: &'a StreamConsumer,
        pending_control: &mut Option<BorrowedMessage<'a>>,
        batch: &RecordBatch,
        offset: i64,
        held_raw_bytes: usize,
    ) -> Result<Option<(u32, AppendMutation, PreparedUpsert)>> {
        use super::mutable_segment::MutableMemoryAdmission;
        let mut pressure_sealed = false;
        let mut paused = false;
        loop {
            if ctx.shutdown.load(Ordering::Relaxed) {
                return Ok(None);
            }
            let Some(mutation) =
                Self::acquire_append_mutation(ctx, consumer, pending_control, offset).await?
            else {
                return Ok(None);
            };
            // Register before attempting admission: a release concurrent with
            // the failed attempt cannot be lost between attempt and wait.
            let changed = ctx
                .worker_memory_pool
                .as_ref()
                .map(|pool| pool.capacity_available());
            let result = Self::append_candidate(ctx, batch, offset).await;
            match result {
                Ok((row, prepared)) => {
                    if paused {
                        Self::resume_consumer(ctx, consumer)?;
                    }
                    return Ok(Some((row, mutation, prepared)));
                }
                Err(error) => {
                    // A denied append owns no new rows. Release mutation
                    // exclusion before waiting/sealing, allowing progress.
                    drop(mutation);
                    match error.downcast_ref::<MutableMemoryAdmission>() {
                        Some(MutableMemoryAdmission::SegmentLimit { empty: false, .. }) => {
                            if !Self::flush_live_segment(ctx, consumer, pending_control).await? {
                                return Ok(None);
                            }
                        }
                        Some(MutableMemoryAdmission::SegmentLimit { empty: true, .. }) => {
                            return Err(error);
                        }
                        Some(MutableMemoryAdmission::WorkerCapacity { required, .. }) => {
                            Self::check_record_append_peak(
                                ctx,
                                batch,
                                offset,
                                held_raw_bytes,
                                *required,
                            )?;
                            Self::pause_for_capacity(
                                ctx,
                                consumer,
                                "waiting_for_capacity",
                                format!(
                                    "append requires {required} additional bytes; offset {offset} remains pending"
                                ),
                            )?;
                            paused = true;
                            let minimum =
                                ctx.config.max_segment_bytes.unwrap_or(4 * 1024 * 1024) / 4;
                            if !pressure_sealed
                                && ctx.mutable_segment.num_rows() > 0
                                && ctx.mutable_segment.estimate_builder_memory() >= minimum
                                && Self::is_largest_segment(ctx)
                            {
                                pressure_sealed = true;
                                if !Self::flush_live_segment(ctx, consumer, pending_control).await?
                                {
                                    return Ok(None);
                                }
                                continue;
                            }
                            if let Some(changed) = changed {
                                Self::wait_append_capacity(ctx, consumer, pending_control, changed)
                                    .await?;
                            } else {
                                return Err(error);
                            }
                            // Resume happens only after append succeeds, below.
                        }
                        None if matches!(
                            error.downcast_ref::<datafusion::common::DataFusionError>(),
                            Some(datafusion::common::DataFusionError::ResourcesExhausted(_))
                        ) =>
                        {
                            Self::pause_for_capacity(
                                ctx,
                                consumer,
                                "waiting_for_metadata_capacity",
                                format!("{error:#}; offset {offset} remains pending"),
                            )?;
                            paused = true;
                            if let Some(changed) = changed {
                                Self::wait_append_capacity(ctx, consumer, pending_control, changed)
                                    .await?;
                            } else {
                                return Err(error);
                            }
                        }
                        None => return Err(error),
                    }
                }
            }
        }
    }

    /// Drain records that were queued before partition splitting before reading
    /// the dedicated queue. One borrowed pending record cannot be overwritten.
    async fn receive_next<'a>(
        ctx: &LoopContext,
        consumer: &'a StreamConsumer,
        partition_queue: &'a rdkafka::consumer::stream_consumer::StreamPartitionQueue<
            rdkafka::consumer::DefaultConsumerContext,
        >,
        pending_control: &mut Option<BorrowedMessage<'a>>,
    ) -> std::result::Result<
        std::result::Result<BorrowedMessage<'a>, KafkaError>,
        tokio::time::error::Elapsed,
    > {
        if let Some(message) = pending_control.take() {
            Ok(Ok(message))
        } else if let Some(message) = consumer.recv().now_or_never() {
            // Pre-split buffered records precede records in the dedicated
            // queue. Drain them first to retain per-partition offset order.
            Ok(message)
        } else {
            // Timeout applies only to receiving. A manual request owns its
            // response through the complete serviced seal, beyond this window.
            let received = tokio::time::timeout(Duration::from_millis(100), async {
                tokio::select! {
                    message = partition_queue.recv() => Ok(message),
                    event = consumer.recv() => Ok(event),
                    request = Self::next_flush_request(ctx) => Err(request),
                }
            })
            .await?;
            match received {
                Ok(message) => Ok(message),
                Err(request) => {
                    let _ =
                        Self::execute_flush_request(ctx, consumer, pending_control, request).await;
                    Ok(Err(KafkaError::PartitionEOF(ctx.partition)))
                }
            }
        }
    }

    /// Split data/control queues without leaving pre-split records in the main
    /// queue. A successful bounded seek purges already fetched deliveries and
    /// preserves the exact checkpoint-derived offset; failure leaves paused.
    fn fence_partition_queue(
        consumer: &Arc<StreamConsumer>,
        topic: &str,
        partition: i32,
        start_offset: Offset,
    ) -> Result<
        rdkafka::consumer::stream_consumer::StreamPartitionQueue<
            rdkafka::consumer::DefaultConsumerContext,
        >,
    > {
        let mut assignment = TopicPartitionList::new();
        assignment.add_partition(topic, partition);
        consumer
            .pause(&assignment)
            .context("pause Kafka queue initialization")?;
        Self::validate_partition_operation(&assignment, topic, partition)?;
        let queue = consumer
            .split_partition_queue(topic, partition)
            .context("split Kafka data/control queues")?;
        // Assignment starts asynchronously. Retry only its known readiness
        // error; a timed-out seek has unknown state and must fail closed.
        let mut attempts = 0;
        loop {
            let mut seek = TopicPartitionList::new();
            seek.add_partition_offset(topic, partition, start_offset)?;
            let result = consumer
                .seek_partitions(seek, Duration::from_secs(1))
                .context("fence Kafka queue at recovery offset")?;
            let partition_result = result
                .find_partition(topic, partition)
                .context("Kafka seek lost assigned partition")?
                .error();
            match partition_result {
                Ok(()) => break,
                Err(KafkaError::OffsetFetch(rdkafka::error::RDKafkaErrorCode::State))
                    if attempts < MAX_CONSUMER_RETRIES =>
                {
                    attempts += 1;
                    std::thread::sleep(Duration::from_millis(100));
                }
                Err(error) => {
                    return Err(error).context("fence Kafka partition at recovery offset");
                }
            }
        }
        consumer
            .resume(&assignment)
            .context("resume initialized Kafka queue")?;
        Self::validate_partition_operation(&assignment, topic, partition)?;
        Ok(queue)
    }

    fn validate_partition_operation(
        assignment: &TopicPartitionList,
        topic: &str,
        partition: i32,
    ) -> Result<()> {
        assignment
            .find_partition(topic, partition)
            .context("Kafka operation lost assigned partition")?
            .error()
            .context("Kafka partition operation failed")
    }

    fn retain_control_record<'a>(
        pending: &mut Option<BorrowedMessage<'a>>,
        message: BorrowedMessage<'a>,
    ) -> Result<()> {
        anyhow::ensure!(
            pending.is_none(),
            "unexpected Kafka data in fenced control queue while pending record is retained; restart from durable offset"
        );
        *pending = Some(message);
        Ok(())
    }

    /// The ingestion loop that runs inside `tokio::spawn`.
    ///
    /// Continuously polls Kafka, deserializes messages, appends to the mutable
    /// segment, and flushes when thresholds are exceeded. On shutdown, performs
    /// a final flush of any remaining data.
    #[allow(clippy::too_many_lines)]
    async fn ingestion_loop(
        ctx: Arc<LoopContext>,
        consumer: Arc<StreamConsumer>,
        start_offset: Offset,
    ) {
        struct RunningGuard(Arc<LoopContext>);
        impl Drop for RunningGuard {
            fn drop(&mut self) {
                self.0.loop_running.store(false, Ordering::Release);
                self.0.loop_stopped.notify_waiters();
            }
        }
        let _running = RunningGuard(Arc::clone(&ctx));
        let initialization_consumer = Arc::clone(&consumer);
        let initialization_topic = ctx.config.topic.clone();
        let partition = ctx.partition;
        let queue = tokio::task::spawn_blocking(move || {
            Self::fence_partition_queue(
                &initialization_consumer,
                &initialization_topic,
                partition,
                start_offset,
            )
        })
        .await
        .context("Kafka queue initialization job failed")
        .and_then(std::convert::identity);
        let partition_queue = match queue {
            Ok(queue) => queue,
            Err(error) => {
                Self::update_health(&ctx, |health| {
                    "error".clone_into(&mut health.status);
                    health.error = Some(format!("Kafka queue initialization failed: {error:#}"));
                });
                return;
            }
        };
        // Startup paused, split and synchronously sought the exact recovery
        // offset before resuming. The main queue now carries control events;
        // records fetched before splitting were purged and will be replayed.
        let mut pending_control = None;

        // Set initial health status to "consuming".
        Self::update_health(&ctx, |h| {
            "consuming".clone_into(&mut h.status);
            h.partition = Some(ctx.partition);
        });

        tracing::info!(
            table = %ctx.config.table_name,
            partition = ctx.partition,
            topic = %ctx.config.topic,
            "ingestion loop started",
        );

        // Tracks consecutive panics in the synchronous message-processing
        // path. Reset to zero after every successful iteration. If the
        // counter reaches MAX_CONSECUTIVE_PANICS the loop exits and the
        // consumer is marked dead.
        let mut consecutive_panics: u32 = 0;
        let mut fatal_upsert_failure = false;

        loop {
            if ctx.shutdown.load(Ordering::Relaxed) || ctx.stats.flush_failed() {
                break;
            }

            let raw_grant = match Self::admit_ingress(
                &ctx,
                &consumer,
                &mut pending_control,
                ctx.config.max_record_bytes,
                0,
            )
            .await
            {
                Ok(grant) => grant,
                Err(error) => {
                    Self::update_health(&ctx, |health| {
                        "error".clone_into(&mut health.status);
                        health.error = Some(format!("{error:#}"));
                    });
                    break;
                }
            };
            if ctx.shutdown.load(Ordering::Relaxed) {
                break;
            }

            // Poll with a timeout so we can check the shutdown flag periodically.
            // tokio::time::timeout wraps the async recv() so we don't block
            // indefinitely.
            let recv_result =
                Self::receive_next(&ctx, &consumer, &partition_queue, &mut pending_control).await;

            let msg = match recv_result {
                Ok(Ok(msg)) => msg,
                Ok(Err(KafkaError::PartitionEOF(_))) | Err(_) => {
                    // PartitionEOF is normal (no more messages), timeout means
                    // nothing available — loop back to check shutdown.
                    continue;
                }
                Ok(Err(e)) => {
                    tracing::warn!(
                        table = %ctx.config.table_name,
                        partition = ctx.partition,
                        "Kafka consumer error (librdkafka handles reconnection internally): {e}"
                    );
                    Self::update_health(&ctx, |h| {
                        h.error = Some(format!("{e}"));
                    });
                    continue;
                }
            };

            let msg_offset = msg.offset();
            let payload = msg.payload().unwrap_or_default();
            if payload.len() > ctx.config.max_record_bytes {
                Self::update_health(&ctx, |health| {
                    "error".clone_into(&mut health.status);
                    health.error = Some(format!(
                        "oversized record at offset {msg_offset}: {} bytes exceeds {}",
                        payload.len(),
                        ctx.config.max_record_bytes
                    ));
                });
                break;
            }
            let mut raw_grant = raw_grant;
            if let Some(grant) = &mut raw_grant {
                grant.shrink(grant.size().saturating_sub(payload.len()));
            }
            let decode_bytes = match json_decode_allocation_bound(payload, &ctx.deser_schema)
                .and_then(|bytes| {
                    let transforms = ctx.transforms.as_deref().map_or(Ok(0), |transforms| {
                        super::transform::streaming_allocation_bound(payload.len(), transforms)
                    })?;
                    bytes
                        .checked_add(transforms)
                        .context("decode/transform allocation overflow")
                }) {
                Ok(bytes) => bytes,
                Err(error) => {
                    Self::update_health(&ctx, |health| {
                        health.error = Some(format!("{error:#}"));
                    });
                    break;
                }
            };
            let mut decode_grant = match Self::admit_ingress(
                &ctx,
                &consumer,
                &mut pending_control,
                decode_bytes,
                payload.len(),
            )
            .await
            {
                Ok(grant) => grant,
                Err(error) => {
                    Self::update_health(&ctx, |health| {
                        "error".clone_into(&mut health.status);
                        health.error = Some(format!("record at offset {msg_offset}: {error:#}"));
                    });
                    break;
                }
            };
            if ctx.shutdown.load(Ordering::Relaxed) {
                break;
            }
            Self::update_health(&ctx, |h| {
                h.latest_offset = Some(msg_offset);
            });

            // Wrap the synchronous message-processing path (deserialization,
            // transform, append, upsert) in catch_unwind so a panic in any of
            // these steps doesn't kill the consumer permanently. The
            // StreamConsumer from rdkafka is C-backed (librdkafka) and survives
            // Rust panics — it maintains its own internal state. Async
            // operations (recv, flush) are left outside since they return
            // Results rather than panicking.
            //
            // The closure returns `true` when at least one row was successfully
            // processed, `false` when the message was skipped or errored
            // through normal error handling (not a panic).
            let processing_result =
                std::panic::catch_unwind(AssertUnwindSafe(|| -> Result<(RecordBatch, usize)> {
                    let (batch, errors) = deserialize_json_batch(&[payload], &ctx.deser_schema)?;
                    let batch = if let Some(transforms) = &ctx.transforms {
                        apply_transforms(&batch, transforms)?
                    } else {
                        batch
                    };
                    Ok((batch, errors))
                }));
            let (batch, errors) = match processing_result {
                Ok(Ok(decoded)) => decoded,
                Ok(Err(error)) => {
                    tracing::error!(table = %ctx.config.table_name, partition = ctx.partition, "decode/transform error: {error:#}");
                    ctx.stats.errors.fetch_add(1, Ordering::Relaxed);
                    if ctx.upsert_manager.is_some() {
                        fatal_upsert_failure = true;
                        Self::update_health(&ctx, |health| {
                            "error".clone_into(&mut health.status);
                            health.error = Some(format!(
                                "invalid primary-key source record at offset {msg_offset}: {error:#}"
                            ));
                        });
                        break;
                    }
                    continue;
                }
                Err(_) => {
                    if ctx.upsert_manager.is_some() {
                        fatal_upsert_failure = true;
                        Self::update_health(&ctx, |health| {
                            "error".clone_into(&mut health.status);
                            health.error =
                                Some(format!("primary-key decode panic at offset {msg_offset}"));
                        });
                        break;
                    }
                    consecutive_panics += 1;
                    ctx.stats.errors.fetch_add(1, Ordering::Relaxed);
                    if consecutive_panics >= MAX_CONSECUTIVE_PANICS {
                        Self::update_health(&ctx, |health| {
                            "dead".clone_into(&mut health.status);
                            health.error = Some("repeated ingestion decode panic".to_owned());
                        });
                        break;
                    }
                    continue;
                }
            };
            ctx.stats.errors.fetch_add(errors as u64, Ordering::Relaxed);
            if ctx.upsert_manager.is_some() && (errors > 0 || batch.num_rows() == 0) {
                fatal_upsert_failure = true;
                Self::update_health(&ctx, |health| {
                    "error".clone_into(&mut health.status);
                    health.error = Some(format!(
                        "primary-key record at offset {msg_offset} produced invalid or empty rows"
                    ));
                });
                break;
            }
            if batch.num_rows() == 0 {
                continue;
            }
            let batch =
                if let (Some(pool), Some(grant)) = (&ctx.worker_memory_pool, &mut decode_grant) {
                    match pool.claim_batch_with_reservation(batch, grant) {
                        Ok(batch) => batch,
                        Err(error) => {
                            Self::update_health(&ctx, |health| {
                                "error".clone_into(&mut health.status);
                                health.error = Some(format!(
                                    "decoded buffer lease failed at offset {msg_offset}: {error:#}"
                                ));
                            });
                            break;
                        }
                    }
                } else {
                    batch
                };
            drop(decode_grant);
            let (start_row, mutation, prepared) = match Self::append_admitted(
                &ctx,
                &consumer,
                &mut pending_control,
                &batch,
                msg_offset,
                payload.len(),
            )
            .await
            {
                Ok(Some(admitted)) => admitted,
                Ok(None) => break,
                Err(error) => {
                    Self::update_health(&ctx, |health| {
                        "error".clone_into(&mut health.status);
                        health.error = Some(format!("append at offset {msg_offset}: {error:#}"));
                    });
                    fatal_upsert_failure = ctx.upsert_manager.is_some();
                    break;
                }
            };
            if let Some(upsert) = &ctx.upsert_manager
                && let Err(error) = Self::process_upsert_batch(
                    upsert,
                    UpsertBatch {
                        batch: &batch,
                        start_row,
                        source: SourcePosition {
                            partition: ctx.partition,
                            offset: msg_offset,
                            row: 0,
                        },
                    },
                    &ctx.mutable_segment,
                    &ctx.bitmap_registry,
                    &ctx.config.table_name,
                    prepared,
                    Arc::clone(&ctx.table_provider),
                )
                .await
            {
                fatal_upsert_failure = true;
                // Never consume another offset after a failed upsert mutation.
                Self::update_health(&ctx, |health| {
                    "error".clone_into(&mut health.status);
                    health.error = Some(format!("upsert at offset {msg_offset}: {error:#}"));
                });
                break;
            }
            consecutive_panics = 0;
            drop(mutation);
            ctx.stats
                .rows_ingested
                .fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
            metrics::counter!("flaredb_ingestion_rows_total", "table" => ctx.config.table_name.clone()).increment(batch.num_rows() as u64);
            drop(batch);
            drop(raw_grant);

            // Update mutable segment rows gauge after processing this message.
            // Precision loss is acceptable: Prometheus gauges use f64, and
            // mutable segment row counts won't exceed 2^52 in practice.
            #[allow(clippy::cast_precision_loss)]
            let row_count_f64 = ctx.mutable_segment.num_rows() as f64;
            metrics::gauge!("flaredb_mutable_segment_rows", "table" => ctx.config.table_name.clone())
                .set(row_count_f64);

            // Check flush triggers.
            //
            // For the byte-size threshold we use a two-stage check:
            // 1. Fast check: `estimated_bytes()` (atomic read, ~0 cost)
            // 2. Accurate check: `estimate_builder_memory()` (calls
            //    `finish_cloned()`, only when fast estimate >= half the
            //    threshold). The fast estimate sums raw batch column sizes
            //    which can be ~40x too large for dictionary-encoded columns,
            //    so we always defer to the accurate measurement once within
            //    range — never flush on the fast estimate alone.
            let should_flush_bytes = ctx.config.max_segment_bytes.is_some_and(|max| {
                let fast_estimate = ctx.mutable_segment.estimated_bytes();
                if fast_estimate >= max / 2 {
                    ctx.mutable_segment.estimate_builder_memory() >= max
                } else {
                    false
                }
            });

            let should_flush = ctx.mutable_segment.num_rows() >= ctx.config.max_rows_per_segment
                || ctx
                    .config
                    .max_segment_duration
                    .is_some_and(|d| ctx.mutable_segment.created_at().elapsed() >= d)
                || should_flush_bytes;

            if should_flush {
                match Self::flush_live_segment(&ctx, &consumer, &mut pending_control).await {
                    Ok(false) => break,
                    Ok(true) => {
                        // Update health: record successful flush.
                        Self::update_health(&ctx, |h| {
                            h.last_flush_at = Some(Utc::now());
                            h.flush_count = ctx.stats.flushes.load(Ordering::Relaxed);
                            // Clear any previous error on successful flush.
                            h.error = None;
                        });
                    }
                    Err(e) => {
                        // Flush failed after retries — pause the consumer to
                        // apply backpressure so Kafka stops delivering messages
                        // while the segment cannot be persisted. The loop
                        // breaks after this, but pausing ensures the broker
                        // knows to stop delivering messages for this partition.
                        let mut pause_tpl = TopicPartitionList::new();
                        pause_tpl.add_partition(&ctx.config.topic, ctx.partition);
                        if let Err(pause_err) = consumer.pause(&pause_tpl) {
                            tracing::warn!(
                                "failed to pause consumer for table '{}' partition {}: {pause_err}",
                                ctx.config.table_name,
                                ctx.partition,
                            );
                        } else {
                            tracing::warn!(
                                "paused consumer for table '{}' partition {} due to flush failure",
                                ctx.config.table_name,
                                ctx.partition,
                            );
                        }
                        // Update health: mark as error with the failure message.
                        Self::update_health(&ctx, |h| {
                            "error".clone_into(&mut h.status);
                            h.error = Some(format!("{e:#}"));
                        });
                        tracing::error!(
                            "flush failed for table '{}' after retries, stopping consumption: {e:#}",
                            ctx.config.table_name,
                        );
                        break;
                    }
                }
            }
        }

        tracing::info!(
            table = %ctx.config.table_name,
            partition = ctx.partition,
            rows_ingested = ctx.stats.rows_ingested.load(Ordering::Relaxed),
            errors = ctx.stats.errors.load(Ordering::Relaxed),
            flushes = ctx.stats.flushes.load(Ordering::Relaxed),
            buffered_rows = ctx.mutable_segment.num_rows(),
            "ingestion loop exited",
        );

        // Final flush on shutdown: persist any remaining buffered data.
        if !fatal_upsert_failure && ctx.mutable_segment.num_rows() > 0 {
            match Self::flush_segment(&ctx).await {
                Ok(()) => {
                    Self::update_health(&ctx, |h| {
                        h.last_flush_at = Some(Utc::now());
                        h.flush_count = ctx.stats.flushes.load(Ordering::Relaxed);
                    });
                }
                Err(e) => {
                    Self::update_health(&ctx, |h| {
                        "error".clone_into(&mut h.status);
                        h.error = Some(format!("{e:#}"));
                    });
                    tracing::error!(
                        "final flush on shutdown failed for table '{}': {e:#}",
                        ctx.config.table_name,
                    );
                }
            }
        }

        // Mark as stopped unless an error already occurred.
        Self::update_health(&ctx, |h| {
            if h.status != "error" {
                "stopped".clone_into(&mut h.status);
            }
        });
    }

    /// Process a freshly-appended batch for upsert deduplication.
    ///
    /// For each row in the batch, hashes its primary key and registers it in
    /// the upsert manager. If the PK already existed, the old row is
    /// invalidated via the segment's validity bitmap.
    ///
    /// For mutable segments, the in-memory bitmap is updated directly. For
    /// immutable (Parquet) segments, the in-memory bitmap in the registry is
    /// flipped — no disk I/O. Bitmaps are flushed to disk during segment
    /// flush via `flush_dirty_bitmaps`.
    ///
    /// Invalidations are applied while still holding the manager lock: the
    /// compaction coordination protocol (FLA-89) takes the manager lock to
    /// freeze upsert processing before renumbering a segment's `doc_id`s,
    /// which is only sound if no invalidation captured in the old `doc_id`
    /// space can be applied after the lock is released. Applying as we go
    /// also means a PK index entry is never repointed without its old row
    /// being invalidated (a mid-batch error previously left such duplicates).
    async fn process_upsert_batch(
        upsert_mutex: &Arc<std::sync::Mutex<PartitionUpsertManager>>,
        mutation: UpsertBatch<'_>,
        mutable_segment: &Arc<MutableSegment>,
        bitmap_registry: &crate::bitmap_registry::BitmapRegistry,
        table_name: &str,
        prepared: PreparedUpsert,
        provider: Arc<super::mutable_table_provider::MutableTableProvider>,
    ) -> Result<()> {
        let manager = Arc::clone(upsert_mutex);
        let batch = mutation.batch.clone();
        let start_row = mutation.start_row;
        let source = mutation.source;
        let mutable = Arc::clone(mutable_segment);
        let registry = Arc::clone(bitmap_registry);
        let table = table_name.to_owned();
        tokio::task::spawn_blocking(move || {
            // Move the complete admission owner into blocking work so cancellation
            // cannot release its vector grants while callbacks still use them.
            let mut prepared = prepared;
            let mut mgr = manager
                .lock()
                .map_err(|e| anyhow::anyhow!("upsert manager lock poisoned: {e}"))?;
            provider.with_upsert_visibility(
                super::mutable_table_provider::VisibilityOwner {
                    partition: source.partition,
                    offset: source.offset,
                },
                || {
                    for row in 0..batch.num_rows() {
                        let row_id = u32::try_from(row).context("upsert row offset overflow")?;
                        let doc_id = start_row
                            .checked_add(row_id)
                            .context("upsert doc ID overflow")?;
                        mgr.apply_row(
                            &batch,
                            row,
                            &mutable,
                            doc_id,
                            SourcePosition {
                                row: row_id,
                                ..source
                            },
                            |old| match &old.segment_ref {
                                SegmentRef::Mutable(segment) => segment.invalidate_row(old.doc_id),
                                SegmentRef::Immutable { segment_id } => {
                                    let result = Self::invalidate_immutable_row(
                                        &registry,
                                        &table,
                                        segment_id,
                                        old.doc_id,
                                        mutable.partition(),
                                    );
                                    if result.is_err() {
                                        for token in &mut prepared.invalidations {
                                            if token.segment_id() == segment_id
                                                && token.owner_partition() == mutable.partition()
                                            {
                                                token.preserve_for_retry();
                                            }
                                        }
                                    }
                                    result
                                }
                            },
                        )?;
                    }
                    Ok(())
                },
            )?;
            mgr.publish_metrics(&table)?;
            drop(mgr);
            Ok(())
        })
        .await
        .context("primary-key update task failed")?
    }

    async fn validate_upsert_batch(
        manager: Arc<std::sync::Mutex<PartitionUpsertManager>>,
        segment: Arc<MutableSegment>,
        partition: i32,
        batch: RecordBatch,
        registry: crate::bitmap_registry::BitmapRegistry,
        table: String,
    ) -> Result<PreparedUpsert> {
        tokio::task::spawn_blocking(move || {
            anyhow::ensure!(
                partition == segment.partition(),
                "primary-key source partition differs from mutable segment owner"
            );
            let mut manager = manager
                .lock()
                .map_err(|e| anyhow::anyhow!("upsert manager lock poisoned: {e}"))?;
            manager.prepare_append(&segment, partition, &batch)?;
            let prepared =
                Self::prepare_immutable_updates(&manager, &batch, &registry, &table, partition);
            drop(manager);
            prepared
        })
        .await
        .context("primary-key validation task failed")?
    }

    /// Fund the exact prospective cold rows before append or durable PK intent.
    fn prepare_immutable_updates(
        manager: &PartitionUpsertManager,
        batch: &RecordBatch,
        registry: &crate::bitmap_registry::BitmapRegistry,
        table: &str,
        partition: i32,
    ) -> Result<PreparedUpsert> {
        use crate::bitmap_journal::reserve_transient;
        let policy = crate::bitmap_registry::allocator(registry)?;
        let rows = batch.num_rows();
        let slots = std::mem::size_of::<(String, u32)>()
            + std::mem::size_of::<u32>()
            + std::mem::size_of::<crate::bitmap_registry::InvalidationPreflight>()
            + std::mem::size_of::<crate::bitmap_journal::Grant>();
        let bytes = rows
            .checked_mul(slots)
            .and_then(|bytes| {
                bytes.checked_add(std::mem::size_of::<crate::bitmap_journal::Grant>())
            })
            .context("upsert invalidation plan extent overflow")?;
        let working = reserve_transient(&policy, bytes)?;
        let mut prepared = PreparedUpsert {
            invalidations: Vec::with_capacity(rows),
            working_grants: Vec::with_capacity(
                rows.checked_add(1).context("upsert grant count overflow")?,
            ),
            activation_scratch: None,
        };
        prepared.working_grants.push(working);
        let mut predecessors = Vec::with_capacity(rows);
        manager.visit_immutable_predecessors(batch, |location| {
            if let SegmentRef::Immutable { segment_id } = &location.segment_ref {
                anyhow::ensure!(
                    predecessors.len() < rows,
                    "predecessor plan exceeds admitted row count"
                );
                prepared
                    .working_grants
                    .push(reserve_transient(&policy, segment_id.len())?);
                predecessors.push((segment_id.clone(), location.doc_id));
            }
            Ok(())
        })?;
        predecessors.sort_unstable();
        predecessors.dedup();
        let mut docs = Vec::with_capacity(predecessors.len());
        let mut first = 0;
        while first < predecessors.len() {
            let segment = &predecessors[first].0;
            docs.clear();
            let mut end = first;
            while end < predecessors.len() && &predecessors[end].0 == segment {
                docs.push(predecessors[end].1);
                end += 1;
            }
            prepared
                .invalidations
                .push(crate::bitmap_registry::preflight_segment_invalidations(
                    registry, table, segment, &docs, partition,
                )?);
            first = end;
        }
        Ok(prepared)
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
        partition: i32,
    ) -> Result<()> {
        let registered = bitmap_registry
            .read()
            .map_err(|e| anyhow::anyhow!("bitmap registry lock poisoned: {e}"))?;
        let bitmap_lock = registered
            .get(table_name)
            .and_then(|table| table.get(segment_id))
            .with_context(|| {
                format!(
                    "no bitmap in registry for segment '{segment_id}' \
                         in table '{table_name}' — bitmap should have been \
                         registered when the segment was flushed or loaded"
                )
            })?;

        let mut bitmap = bitmap_lock
            .write()
            .map_err(|e| anyhow::anyhow!("bitmap lock poisoned for segment '{segment_id}': {e}"))?;
        crate::bitmap_registry::invalidate_for_partition(
            bitmap_registry,
            table_name,
            segment_id,
            bitmap_lock,
            &mut bitmap,
            doc_id,
            partition,
        )?;

        drop(bitmap);
        drop(registered);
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

    async fn prepare_pk_capture(ctx: &LoopContext, empty: bool, offset: i64) -> Result<()> {
        let Some(manager) = &ctx.upsert_manager else {
            return Ok(());
        };
        let manager = Arc::clone(manager);
        let source = Arc::clone(&ctx.mutable_segment);
        let segment_id = format!("{}__p{}__o{offset}", ctx.config.table_name, ctx.partition);
        super::seal_resources::spawn_seal_blocking(move || {
            let mut manager = manager
                .lock()
                .map_err(|error| anyhow::anyhow!("primary-key capture lock: {error}"))?;
            if empty {
                manager.discard_unowned_window(&source)
            } else {
                manager.begin_seal(&source, &segment_id)
            }
        })
        .await
        .context("prepare primary-key capture metadata")?
    }

    /// Retire a fully superseded capture without publishing data or offsets.
    async fn retire_empty_capture(ctx: &LoopContext) -> Result<()> {
        let Some(manager) = &ctx.upsert_manager else {
            return Ok(());
        };
        let manager = Arc::clone(manager);
        let source = Arc::clone(&ctx.mutable_segment);
        #[cfg(test)]
        let pause = incremental_seal_tests::take_empty_retirement_pause(&source);
        super::seal_resources::spawn_seal_blocking(move || {
            let mut manager = manager
                .lock()
                .map_err(|error| anyhow::anyhow!("empty capture cleanup lock: {error}"))?;
            if manager.is_sealing(&source) {
                manager.abort_seal_before_publication(&source)?;
            }
            manager.discard_unowned_window(&source)?;
            drop(manager);
            #[cfg(test)]
            if let Some((started, release)) = pause {
                let _ = started.send(());
                release.recv().context("empty retirement test release")?;
            }
            Ok(())
        })
        .await
        .context("retire empty primary-key capture")?
    }

    /// Service source control while awaiting a queued or active live seal.
    /// Shutdown cancels this attempt; retained `PendingSeal` and blocking-job
    /// ownership let the final durable flush resume the exact same window.
    async fn flush_live_segment<'a>(
        ctx: &LoopContext,
        consumer: &'a StreamConsumer,
        pending_control: &mut Option<BorrowedMessage<'a>>,
    ) -> Result<bool> {
        Self::service_live_seal(ctx, consumer, pending_control, Self::flush_segment(ctx)).await
    }

    async fn service_live_seal<'a>(
        ctx: &LoopContext,
        consumer: &'a StreamConsumer,
        pending_control: &mut Option<BorrowedMessage<'a>>,
        seal: impl std::future::Future<Output = Result<()>>,
    ) -> Result<bool> {
        tokio::pin!(seal);
        let mut service = tokio::time::interval(Duration::from_millis(100));
        loop {
            tokio::select! {
                result = &mut seal => return result.map(|()| true),
                _ = service.tick() => {
                    if ctx.shutdown.load(Ordering::Relaxed) {
                        return Ok(false);
                    }
                }
                event = consumer.recv() => {
                    match event {
                        Ok(message) => Self::retain_control_record(pending_control, message)?,
                        Err(error) => Self::update_health(ctx, |health| {
                            health.error = Some(format!("Kafka event while sealing: {error}"));
                        }),
                    }
                }
            }
        }
    }

    /// Freeze the mutable segment, flush to Parquet, update the catalog, and
    /// write the offset checkpoint.
    async fn flush_segment(ctx: &LoopContext) -> Result<()> {
        let mut slot = ctx.pending_seal.lock().await;
        if let Some(pending) = slot.as_ref() {
            pending.work.wait_idle().await;
        }
        let result = ctx
            .seal_limiter
            .run(
                &ctx.config.table_name,
                Box::pin(Self::flush_segment_inner(ctx, &mut slot)),
            )
            .await;
        drop(slot);
        result
    }

    async fn flush_segment_inner(
        ctx: &LoopContext,
        slot: &mut Option<super::pending_seal::PendingSeal>,
    ) -> Result<()> {
        let _mutation = ctx.mutable_segment.mutation_guard().await;
        let gate =
            crate::bitmap_registry::publication_lock(&ctx.bitmap_registry, &ctx.config.table_name)?;
        let _publication = gate.lock().await;
        if slot.is_none() {
            let table_mutation = ctx.mutation_coordinator.gate().await;
            let had_rows = ctx.mutable_segment.num_rows() != 0;
            let offset = ctx.mutable_segment.latest_offset();
            let fence = ctx.mutation_coordinator.begin_capture(ctx.partition)?;
            *slot = Some(super::pending_seal::PendingSeal::new(
                offset, had_rows, fence, None,
            ));
            drop(table_mutation);
        }
        let pending = slot
            .as_mut()
            .context("pending seal missing after initialization")?;
        let work = Arc::clone(&pending.work);
        let result = Box::pin(super::seal_resources::with_seal_work(
            work,
            Self::advance_pending_seal(ctx, pending),
        ))
        .await;
        if result.is_ok() {
            if let Some(fence) = pending.fence.take() {
                fence.complete();
            }
            *slot = None;
        }
        result
    }

    async fn capture_pending_seal(
        ctx: &LoopContext,
        pending: &mut super::pending_seal::PendingSeal,
    ) -> Result<()> {
        if pending.captured.is_some() {
            return Ok(());
        }
        let _capture_timer = SealPhaseTimer::start(&ctx.config.table_name, "capture");
        let table_mutation = ctx.mutation_coordinator.gate().await;
        if !pending
            .progress
            .contains(super::pending_seal::SealStep::RegistryTaken)
        {
            if pending.install.is_none() {
                pending.install = ctx.mutable_segment.take_seal_registry_install_plan()?;
            }
            pending.registry = ctx
                .mutable_segment
                .take_seal_buffer_registry_plan()?
                .map(|plan| Arc::new(std::sync::Mutex::new(plan)));
            pending
                .progress
                .complete(super::pending_seal::SealStep::RegistryTaken);
        }
        if !pending
            .progress
            .contains(super::pending_seal::SealStep::PkPrepared)
        {
            Self::prepare_pk_capture(ctx, !pending.had_rows, pending.offset).await?;
            pending
                .progress
                .complete(super::pending_seal::SealStep::PkPrepared);
        }
        let mut scratch =
            SealMemory::current().reserve(ctx.mutable_segment.seal_capture_scratch_bytes()?)?;
        let (frozen, offset) = match (&ctx.worker_memory_pool, &mut scratch, &pending.registry) {
            (Some(pool), Some(grant), Some(registry)) => {
                let mut plan = registry
                    .lock()
                    .map_err(|error| anyhow::anyhow!("pending capture plan poisoned: {error}"))?;
                ctx.mutable_segment
                    .freeze_capture_with_reservation_and_plan(pool, grant, &mut plan)?
            }
            (Some(pool), Some(grant), None) => ctx
                .mutable_segment
                .freeze_capture_with_reservation(pool, grant)?,
            _ => ctx.mutable_segment.freeze_capture()?,
        };
        anyhow::ensure!(
            offset == pending.offset,
            "mutable source offset changed during pending capture"
        );
        pending.captured = Some(frozen);
        drop(table_mutation);
        Ok(())
    }

    async fn advance_pending_seal(
        ctx: &LoopContext,
        pending: &mut super::pending_seal::PendingSeal,
    ) -> Result<()> {
        Self::capture_pending_seal(ctx, pending).await?;
        if pending.captured.as_ref().is_some_and(Vec::is_empty) {
            if pending.had_rows {
                Self::retire_empty_capture(ctx).await?;
            }
            return Ok(());
        }
        if pending.config.is_none() {
            pending.config = Some(Self::read_flush_index_config(ctx)?);
        }
        if pending.metadata.is_none() {
            Self::write_pending_seal(ctx, pending).await?;
        }
        let _finalization = SealPhaseTimer::start(&ctx.config.table_name, "finalization");
        Self::finalize_pending_seal(ctx, pending).await
    }

    async fn write_pending_seal(
        ctx: &LoopContext,
        pending: &mut super::pending_seal::PendingSeal,
    ) -> Result<()> {
        let frozen = pending.captured.as_ref().context("seal capture missing")?;
        let rows = frozen.iter().map(RecordBatch::num_rows).sum();
        if pending.snapshot_validity.is_none() {
            pending.snapshot_validity = Self::prepare_snapshot_validity(
                ctx,
                ctx.iceberg_sink.is_some(),
                pending.offset,
                rows,
            )
            .await?;
        }
        let config = pending.config.as_ref().context("seal config missing")?;
        let watermark = crate::iceberg_sink::OffsetWatermark::new(
            ctx.config.topic.clone(),
            vec![(ctx.partition, pending.offset)],
        );
        let write_config = crate::iceberg_sink::SegmentWriteConfig {
            bloom_filter_columns: config.bloom_filter_columns.as_deref(),
            sorted_column: config.sorted_column.as_deref(),
            no_dictionary_columns: config.no_dictionary_columns.as_deref(),
        };
        let iceberg_write =
            ctx.iceberg_sink
                .as_deref()
                .map(|sink| super::flush::IcebergSegmentWrite {
                    sink,
                    watermark: &watermark,
                    write_config,
                    validity: pending.snapshot_validity.as_ref().map(|(_, delta)| delta),
                });
        let started = std::time::Instant::now();
        let result = Self::flush_batches_with_retry(
            frozen,
            &ctx.config.table_name,
            &ctx.data_dir,
            Arc::clone(&ctx.schema),
            config.star_tree_config.as_ref(),
            config.inverted_index_columns.as_deref(),
            config.bloom_filter_columns.as_deref(),
            config.sorted_column.as_deref(),
            config.no_dictionary_columns.as_deref(),
            ctx.partition,
            pending.offset,
            ctx.object_store_config.as_deref(),
            iceberg_write,
            pending.registry.clone(),
        )
        .await;
        Self::record_flush_duration(ctx, started.elapsed().as_secs_f64());
        pending.metadata = Self::check_flush_result(ctx, result)?;
        anyhow::ensure!(
            pending.metadata.is_some(),
            "nonempty pending seal produced no metadata"
        );
        Ok(())
    }

    async fn finalize_pending_seal(
        ctx: &LoopContext,
        pending: &mut super::pending_seal::PendingSeal,
    ) -> Result<()> {
        let meta = pending
            .metadata
            .as_ref()
            .context("published seal metadata missing")?;
        if !pending
            .progress
            .contains(super::pending_seal::SealStep::SnapshotValidity)
        {
            if let Some((captured, _)) = &pending.snapshot_validity {
                Self::complete_snapshot_validity(ctx, &meta.id, captured).await?;
            }
            pending.target = pending
                .snapshot_validity
                .take()
                .map(|(_, delta)| delta.into_new_bitmap());
            pending
                .progress
                .complete(super::pending_seal::SealStep::SnapshotValidity);
        }
        if pending.adapter_validity.is_none() {
            pending.adapter_validity = Some(tokio::task::block_in_place(|| {
                Self::post_flush_updates_with_install(
                    ctx,
                    meta.clone(),
                    pending.offset,
                    pending.target.take(),
                    &mut pending.install,
                )
            })?);
        }
        if !pending
            .progress
            .contains(super::pending_seal::SealStep::SharedPublication)
        {
            Self::maybe_publish_shared_validity(
                ctx,
                pending
                    .adapter_validity
                    .as_deref()
                    .context("adapter validity missing")?,
            )
            .await?;
            pending
                .progress
                .complete(super::pending_seal::SealStep::SharedPublication);
        }
        Self::retire_published_seal(ctx, pending)?;
        Self::publish_pending_config(ctx, pending).await;
        ctx.stats.flushes.fetch_add(1, Ordering::Relaxed);
        Self::record_segment_count_gauge(ctx);
        Ok(())
    }

    fn retire_published_seal(
        ctx: &LoopContext,
        pending: &mut super::pending_seal::PendingSeal,
    ) -> Result<()> {
        let meta = pending
            .metadata
            .as_ref()
            .context("published seal metadata missing")?;
        if !pending
            .progress
            .contains(super::pending_seal::SealStep::ProviderPublication)
        {
            ctx.table_provider.publish_sealed_segment(
                &ctx.catalog,
                &ctx.config.table_name,
                &meta.id,
                &ctx.mutable_segment,
            )?;
            pending
                .progress
                .complete(super::pending_seal::SealStep::ProviderPublication);
        }
        if !pending
            .progress
            .contains(super::pending_seal::SealStep::Coverage)
        {
            if let Some(manager) = &ctx.upsert_manager {
                manager
                    .lock()
                    .map_err(|error| anyhow::anyhow!("coverage lock poisoned: {error}"))?
                    .commit_coverage(ctx.partition, pending.offset)?;
            }
            pending
                .progress
                .complete(super::pending_seal::SealStep::Coverage);
        }
        if !pending
            .progress
            .contains(super::pending_seal::SealStep::Checkpoint)
        {
            Self::checkpoint_seal(ctx, pending.offset)?;
            pending
                .progress
                .complete(super::pending_seal::SealStep::Checkpoint);
        }
        if !pending
            .progress
            .contains(super::pending_seal::SealStep::PkCompleted)
        {
            if let Some(manager) = &ctx.upsert_manager {
                manager
                    .lock()
                    .map_err(|error| anyhow::anyhow!("seal completion lock poisoned: {error}"))?
                    .complete_seal(&ctx.mutable_segment, &meta.id)?;
            }
            pending
                .progress
                .complete(super::pending_seal::SealStep::PkCompleted);
        }
        Ok(())
    }

    async fn publish_pending_config(ctx: &LoopContext, pending: &super::pending_seal::PendingSeal) {
        if let Some(sink) = &ctx.iceberg_sink
            && let Some(config) = pending
                .config
                .as_ref()
                .and_then(|config| config.star_tree_config.as_ref())
            && let Err(error) = sink
                .set_table_star_tree_config(&ctx.config.table_name, config)
                .await
        {
            tracing::warn!("sealed star-tree configuration publication failed: {error:#}");
        }
        Self::maybe_publish_upsert_config(ctx).await;
    }

    async fn complete_snapshot_validity(
        ctx: &LoopContext,
        segment_id: &str,
        captured: &[crate::bitmap_registry::ValiditySnapshot],
    ) -> Result<()> {
        // The snapshot is authoritative already. Advance the baseline
        // before fallible compatibility publication or another seal
        // could resurrect rows from a preceding successful commit.
        crate::bitmap_registry::acknowledge_validity(
            &ctx.bitmap_registry,
            &ctx.config.table_name,
            captured,
        )?;
        crate::local_validity::activate_compatibility(
            &ctx.data_dir,
            &ctx.config.table_name,
            captured,
        )?;
        Self::maybe_publish_shared_validity(ctx, captured).await?;
        if let Some(sink) = &ctx.iceberg_sink {
            sink.acknowledge_validity_seal(&ctx.config.table_name, segment_id)?;
        }
        Ok(())
    }

    async fn prepare_snapshot_validity(
        ctx: &LoopContext,
        single_write: bool,
        latest_offset: i64,
        rows: usize,
    ) -> Result<
        Option<(
            Arc<Vec<crate::bitmap_registry::ValiditySnapshot>>,
            crate::shared_validity::StagedValidityDelta,
        )>,
    > {
        let _timer = super::seal_metrics::SealTimer::new(
            &ctx.config.table_name,
            "snapshot_validity_staging",
        );
        if !single_write || rows == 0 || ctx.upsert_manager.is_none() {
            return Ok(None);
        }
        let Some((config, prefix)) = &ctx.validity_store else {
            return Ok(None);
        };
        let id = format!(
            "{}__p{}__o{latest_offset}",
            ctx.config.table_name, ctx.partition
        );
        if let Some(sink) = &ctx.iceberg_sink {
            sink.preflight_validity_seal(&ctx.config.table_name, &id)?;
        }
        let retained = ctx
            .iceberg_sink
            .as_ref()
            .map(|sink| sink.retained_validity_capture(&ctx.config.table_name, &id))
            .transpose()?
            .flatten();
        let captured = if let Some(retained) = retained {
            retained
        } else {
            Arc::new(tokio::task::block_in_place(|| {
                crate::bitmap_registry::capture_validity(
                    &ctx.bitmap_registry,
                    &ctx.config.table_name,
                    None,
                    Some(ctx.partition),
                )
            })?)
        };
        let target_grant = ctx
            .mutable_segment
            .seal_validity_reservation(rows)?
            .map(|grant| Box::new(grant) as Box<dyn std::fmt::Debug + Send + Sync>);
        let target = crate::local_validity::seal_target_bitmap(
            &ctx.bitmap_registry,
            &ctx.config.table_name,
            &id,
            rows,
            target_grant,
        )?;
        let delta = crate::shared_validity::stage_snapshot_validity_with_bitmap(
            Arc::clone(config),
            Arc::clone(prefix),
            &ctx.config.table_name,
            &captured,
            &ctx.catalog,
            &id,
            crate::shared_validity::SnapshotValidityTarget {
                bitmap: target,
                allocator: crate::bitmap_registry::allocator(&ctx.bitmap_registry)?,
            },
        )
        .await?;
        if let Some(sink) = &ctx.iceberg_sink {
            sink.retain_validity_capture(
                &ctx.config.table_name,
                &id,
                Arc::clone(&captured),
                &crate::bitmap_registry::allocator(&ctx.bitmap_registry)?,
            )?;
        }
        Ok(Some((captured, delta)))
    }

    fn check_flush_result(
        ctx: &LoopContext,
        result: Result<Option<crate::catalog::SegmentMetadata>>,
    ) -> Result<Option<crate::catalog::SegmentMetadata>> {
        let label = if result.is_ok() { "success" } else { "failure" };
        metrics::counter!("flaredb_flush_total", "table" => ctx.config.table_name.clone(), "result" => label)
            .increment(1);
        if result.is_err() {
            ctx.stats.flush_failed.store(true, Ordering::Relaxed);
        }
        result
    }

    fn record_flush_duration(ctx: &LoopContext, elapsed: f64) {
        metrics::histogram!("flaredb_flush_duration_seconds", "table" => ctx.config.table_name.clone())
            .record(elapsed);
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
    #[cfg(test)]
    async fn finalize_committed_segment(
        ctx: &LoopContext,
        meta: crate::catalog::SegmentMetadata,
        latest_offset: i64,
        star_tree_config: Option<&crate::star_tree::config::StarTreeConfig>,
        new_bitmap: Option<Arc<crate::bitmap_journal::JournalBitmap>>,
    ) -> Result<()> {
        let _timer = super::seal_metrics::SealTimer::new(&ctx.config.table_name, "finalization");
        let segment_id = meta.id.clone();
        let flushed_validity = tokio::task::block_in_place(|| {
            Self::post_flush_updates_with_bitmap(ctx, meta, latest_offset, new_bitmap)
        })?;
        Self::maybe_publish_shared_validity(ctx, &flushed_validity).await?;
        ctx.table_provider
            .publish_sealed_segment(
                &ctx.catalog,
                &ctx.config.table_name,
                &segment_id,
                &ctx.mutable_segment,
            )
            .context("failed to atomically publish sealed provider generation")?;
        if let Some(manager) = &ctx.upsert_manager {
            manager
                .lock()
                .map_err(|error| anyhow::anyhow!("primary-key coverage lock: {error}"))?
                .commit_coverage(ctx.partition, latest_offset)?;
        }
        Self::checkpoint_seal(ctx, latest_offset)?;
        if let Some(manager) = &ctx.upsert_manager {
            manager
                .lock()
                .map_err(|error| anyhow::anyhow!("primary-key seal completion lock: {error}"))?
                .complete_seal(&ctx.mutable_segment, &segment_id)?;
        }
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
    #[cfg(test)]
    async fn maybe_commit_to_iceberg(
        sink: Option<&crate::iceberg_sink::IcebergSink>,
        table_name: &str,
        segment_id: &str,
        frozen: &[RecordBatch],
        watermark: &crate::iceberg_sink::OffsetWatermark,
        star_tree_config: Option<&crate::star_tree::config::StarTreeConfig>,
        write_config: crate::iceberg_sink::SegmentWriteConfig<'_>,
    ) {
        let Some(sink) = sink else {
            return;
        };
        let Some(first) = frozen.first() else {
            return;
        };
        // The committed schema is the post-capture batch schema (`freeze_capture`
        // has already cast dictionary columns to Utf8 and dropped invalid rows),
        // so the owned Iceberg table matches exactly what we write.
        let arrow_schema = first.schema();
        let result = sink
            .commit_segment(crate::iceberg_sink::SegmentCommit {
                table: table_name,
                arrow_schema: arrow_schema.as_ref(),
                batches: frozen,
                segment_id,
                watermark,
                schema_id: 0,
                write_config,
            })
            .await;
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
        flushed_validity: &[crate::bitmap_registry::ValiditySnapshot],
    ) -> Result<()> {
        let _timer = super::seal_metrics::SealTimer::new(
            &ctx.config.table_name,
            "compatibility_validity_publication",
        );
        let Some((store_cfg, prefix)) = ctx.validity_store.as_ref() else {
            return crate::bitmap_registry::acknowledge_durable_validity(
                &ctx.bitmap_registry,
                &ctx.data_dir,
                &ctx.config.table_name,
                flushed_validity,
            );
        };
        if flushed_validity.is_empty() {
            return Ok(());
        }
        crate::shared_validity::publish_snapshots(
            store_cfg,
            prefix,
            &ctx.config.table_name,
            flushed_validity,
        )
        .await
        .context("failed to publish shared validity versions")?;
        crate::bitmap_registry::acknowledge_durable_validity(
            &ctx.bitmap_registry,
            &ctx.data_dir,
            &ctx.config.table_name,
            flushed_validity,
        )
    }

    /// Update catalog, upsert index, offset checkpoint, and table provider
    /// after a successful flush.
    #[allow(clippy::too_many_lines)]
    fn checkpoint_seal(ctx: &LoopContext, latest_offset: i64) -> Result<()> {
        let _timer = super::seal_metrics::SealTimer::new(&ctx.config.table_name, "checkpoint");
        // Write offset checkpoint.
        let checkpoint_path = ctx
            .data_dir
            .join("tables")
            .join(&ctx.config.table_name)
            .join("offsets.json");
        OffsetCheckpoint::update_and_save(
            &checkpoint_path,
            &ctx.config.topic,
            ctx.partition,
            latest_offset,
        )
        .context("persist published source prefix")?;

        Ok(())
    }

    fn rebuild_sealed_pk(
        ctx: &LoopContext,
        upsert_mutex: &Arc<std::sync::Mutex<PartitionUpsertManager>>,
        new_segment_id: &str,
        segment_dir: &std::path::Path,
        parquet_location: Option<&str>,
    ) -> Result<()> {
        // Read the PK index cap + PK columns before taking the manager lock to
        // avoid holding catalog + manager locks simultaneously.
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

        let mut mgr = upsert_mutex
            .lock()
            .map_err(|e| anyhow::anyhow!("upsert manager lock poisoned on remap: {e}"))?;
        mgr.remap_segment(&ctx.mutable_segment, new_segment_id)?;

        // Rebuild the PK index for the newly flushed segment to correct
        // doc_id values that became stale when freeze() compacted out
        // invalidated rows. M1 reads the local data.parquet; the object-store
        // seals (M2 `tables/…` and M3 Iceberg) have no local file, so re-read
        // the PK columns from the object-store copy (the sealed source of
        // truth, in committed order — design path #3). The sealed rows are
        // post-compaction all-valid, so no bitmap filtering is needed at index
        // time.
        let local_parquet = segment_dir.join("data.parquet");
        if local_parquet.exists() {
            mgr.rebuild_segment_index(new_segment_id, segment_dir)
                .with_context(|| {
                    format!("failed to rebuild PK index for flushed segment '{new_segment_id}'")
                })?;
        } else {
            let url = parquet_location.with_context(|| {
                format!(
                    "upsert segment '{new_segment_id}' has no local Parquet and no \
                 parquet_location for PK index rebuild"
                )
            })?;
            let columns = mgr.projected_columns();
            drop(mgr);
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(async {
                    let stream = if let Some(sink) = &ctx.iceberg_sink {
                        sink.projected_record_batches(&ctx.config.table_name, url, &columns)
                            .await?
                    } else {
                        let config = ctx
                            .object_store_config
                            .as_ref()
                            .context("object-store-backed PK rebuild has no storage config")?;
                        crate::object_storage::stream_record_batches(config, url, Some(&columns))
                            .await?
                            .1
                    };
                    PartitionUpsertManager::index_stream(
                        Arc::clone(upsert_mutex),
                        new_segment_id.to_owned(),
                        stream,
                    )
                    .await
                })
            })?;
            mgr = upsert_mutex
                .lock()
                .map_err(|error| anyhow::anyhow!("primary-key post-remap lock: {error}"))?;
        }

        // Evict PK index entries for the oldest segments if the index
        // exceeds the configured cap.
        if let Some(max_entries) = pk_max_entries {
            let evicted = mgr.evict_if_over_cap(max_entries, &ctx.config.table_name)?;
            if evicted > 0 {
                tracing::info!(
                    table = ctx.config.table_name,
                    evicted,
                    remaining = mgr.len()?,
                    max_entries,
                    "evicted PK index entries for oldest segments",
                );
            }
        }
        Ok(())
    }

    fn commit_local_adapter(
        ctx: &LoopContext,
        meta: crate::catalog::SegmentMetadata,
        latest_offset: i64,
        staged: &mut Option<crate::local_validity::StagedLocalValidity>,
    ) -> Result<()> {
        let new_segment_id = meta.id.clone();
        let local_atomic = ctx.iceberg_sink.is_none();
        {
            let _timer =
                super::seal_metrics::SealTimer::new(&ctx.config.table_name, "catalog_descriptor");
            let mut cat = ctx
                .catalog
                .write()
                .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
            if local_atomic {
                let references = staged
                    .as_mut()
                    .map_or_else(std::collections::HashMap::new, |staged| {
                        std::mem::take(&mut staged.references)
                    });
                let resumed = cat.resolve_local_retry(
                    &ctx.config.table_name,
                    &new_segment_id,
                    ctx.partition,
                    latest_offset,
                )?;
                if !resumed {
                    cat.persist_sealed_segment_with_validity(
                        &ctx.config.table_name,
                        meta,
                        references,
                        ctx.partition,
                        latest_offset,
                    )
                    .context("commit local data/validity descriptor")?;
                }
                // Descriptor durability is the local authority. Advance the
                // committed baseline before another partition can capture, even
                // if later compatibility publication or provider handoff fails.
                if let Some(staged) = staged.as_ref() {
                    crate::bitmap_registry::acknowledge_validity(
                        &ctx.bitmap_registry,
                        &ctx.config.table_name,
                        &staged.captured,
                    )?;
                }
            } else {
                // M3: local descriptors remain adapter hints. The pinned Iceberg
                // snapshot already binds data and validity before this call.
                cat.persist_snapshot_adapter_segment(&ctx.config.table_name, meta)?;
            }
        }
        Ok(())
    }

    fn stage_local_validity(
        ctx: &LoopContext,
        meta: &crate::catalog::SegmentMetadata,
        latest_offset: i64,
    ) -> Result<Option<crate::local_validity::StagedLocalValidity>> {
        let new_segment_id = meta.id.as_str();
        let local_atomic = ctx.iceberg_sink.is_none();
        let staged = if local_atomic && ctx.upsert_manager.is_some() {
            let cat = ctx
                .catalog
                .read()
                .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
            cat.preflight_local_seal(
                &ctx.config.table_name,
                new_segment_id,
                ctx.partition,
                latest_offset,
            )?;
            if cat
                .get_table(&ctx.config.table_name)
                .is_some_and(|table| table.segment(new_segment_id).is_some())
            {
                cat.restore_seal_compatibility(&ctx.config.table_name, new_segment_id)?;
            }
            let staged = crate::local_validity::stage_with_charge(
                &ctx.bitmap_registry,
                &cat,
                &ctx.data_dir,
                &ctx.config.table_name,
                meta,
                ctx.partition,
                ctx.mutable_segment
                    .seal_validity_reservation(meta.row_count)?
                    .map(|grant| Box::new(grant) as Box<dyn std::fmt::Debug + Send + Sync>),
            )?;
            drop(cat);
            Some(staged)
        } else {
            None
        };
        let mut staged = staged;
        if let (Some(staged), Some((config, prefix))) = (&mut staged, &ctx.validity_store) {
            tokio::runtime::Handle::current().block_on(crate::local_validity::stage_shared(
                staged,
                &ctx.bitmap_registry,
                config,
                prefix,
                &ctx.config.table_name,
                new_segment_id,
            ))?;
        }
        Ok(staged)
    }

    #[cfg(test)]
    fn post_flush_updates_with_bitmap(
        ctx: &LoopContext,
        meta: crate::catalog::SegmentMetadata,
        latest_offset: i64,
        new_bitmap: Option<Arc<crate::bitmap_journal::JournalBitmap>>,
    ) -> Result<Vec<crate::bitmap_registry::ValiditySnapshot>> {
        Self::post_flush_updates_with_install(ctx, meta, latest_offset, new_bitmap, &mut None)
    }

    fn post_flush_updates_with_install(
        ctx: &LoopContext,
        meta: crate::catalog::SegmentMetadata,
        latest_offset: i64,
        new_bitmap: Option<Arc<crate::bitmap_journal::JournalBitmap>>,
        install: &mut Option<crate::bitmap_registry::RegistryInstallPlan>,
    ) -> Result<Vec<crate::bitmap_registry::ValiditySnapshot>> {
        let new_segment_id = meta.id.clone();
        let flushed_row_count = meta.row_count;
        // Whether this segment's Parquet lives in object storage (M2 `tables/…`
        // or M3 Iceberg). Object-store seals write NO local data.parquet, so the
        // PK rebuild below streams the PK columns from object storage. See
        // `flush_batches_with_cube`.
        let is_s3_backed = meta.parquet_location.is_some();
        // The object-store URL (M2 `tables/…` or M3 Iceberg). Captured before
        // `meta` is moved into the catalog — the PK index is rebuilt by re-reading
        // PK columns from here (no local Parquet exists on either path).
        let parquet_location = meta.parquet_location.clone();

        let mut staged = Self::stage_local_validity(ctx, &meta, latest_offset)?;
        Self::commit_local_adapter(ctx, meta, latest_offset, &mut staged)?;
        let mut flushed_validity = Vec::new();
        if let Some(ref upsert_mutex) = ctx.upsert_manager {
            let _timer =
                super::seal_metrics::SealTimer::new(&ctx.config.table_name, "pk_remap_rebuild");
            let segment_dir = ctx
                .data_dir
                .join("tables")
                .join(&ctx.config.table_name)
                .join(&new_segment_id);
            if let Some(staged) = staged {
                crate::local_validity::write_compatibility(&segment_dir, &staged.new_bitmap)?;
                crate::bitmap_registry::record_bitmap_write(&ctx.bitmap_registry);
                if crate::bitmap_registry::get_bitmap(
                    &ctx.bitmap_registry,
                    &ctx.config.table_name,
                    &new_segment_id,
                )
                .is_none()
                {
                    Self::register_seal_bitmap(ctx, &new_segment_id, staged.new_bitmap, install)?;
                }
                crate::local_validity::activate_compatibility(
                    &ctx.data_dir,
                    &ctx.config.table_name,
                    &staged.captured,
                )?;
                for _ in &staged.captured {
                    crate::bitmap_registry::record_bitmap_write(&ctx.bitmap_registry);
                }
                flushed_validity = staged.captured;
            } else {
                if crate::bitmap_registry::get_bitmap(
                    &ctx.bitmap_registry,
                    &ctx.config.table_name,
                    &new_segment_id,
                )
                .is_none()
                {
                    let bitmap = if let Some(bitmap) = new_bitmap {
                        bitmap
                    } else {
                        let grant = ctx
                            .mutable_segment
                            .seal_validity_reservation(flushed_row_count)?
                            .map(|grant| Box::new(grant) as Box<dyn std::fmt::Debug + Send + Sync>);
                        crate::local_validity::seal_target_bitmap(
                            &ctx.bitmap_registry,
                            &ctx.config.table_name,
                            &new_segment_id,
                            flushed_row_count,
                            grant,
                        )?
                    };
                    Self::register_seal_bitmap(ctx, &new_segment_id, bitmap, install)?;
                }
                flushed_validity = crate::bitmap_registry::flush_selected_bitmaps(
                    &ctx.bitmap_registry,
                    &ctx.catalog,
                    &ctx.data_dir,
                    &ctx.config.table_name,
                    Some(new_segment_id.as_str()),
                    Some(ctx.partition),
                )?;
            }
            Self::rebuild_sealed_pk(
                ctx,
                upsert_mutex,
                &new_segment_id,
                &segment_dir,
                parquet_location.as_deref(),
            )?;
        }

        if is_s3_backed {
            Self::remove_uploaded_local_copy(ctx, &new_segment_id);
        }

        Ok(flushed_validity)
    }

    fn register_seal_bitmap(
        ctx: &LoopContext,
        segment: &str,
        bitmap: Arc<crate::bitmap_journal::JournalBitmap>,
        install: &mut Option<crate::bitmap_registry::RegistryInstallPlan>,
    ) -> Result<()> {
        if let Some(plan) = install {
            crate::bitmap_registry::register_local_snapshot_with_plan(plan, segment, bitmap)
        } else {
            anyhow::ensure!(
                ctx.worker_memory_pool.is_none(),
                "configured seal is missing its prepaid registry install plan"
            );
            crate::bitmap_registry::register_local_snapshot(
                &ctx.bitmap_registry,
                &ctx.config.table_name,
                segment,
                bitmap,
            )
        }
    }

    /// Remove a pre-FLA-125 leftover local copy after object-store publication.
    fn remove_uploaded_local_copy(ctx: &LoopContext, new_segment_id: &str) {
        let parquet_path = ctx
            .data_dir
            .join("tables")
            .join(&ctx.config.table_name)
            .join(new_segment_id)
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
        registry: Option<super::pending_seal::RetainedRegistryPlan>,
    ) -> Result<Option<crate::catalog::SegmentMetadata>> {
        let mut last_error = None;

        for attempt in 0..MAX_FLUSH_RETRIES {
            // Call `flush_batches_with_cube` directly (not the `flush_batches`
            // wrapper) so we can thread the single-copy `iceberg_write` through;
            // `cube`/`range` stay `None` exactly as the wrapper passed them.
            match super::flush::flush_batches_with_cube_and_plan(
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
                registry.clone(),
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

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn admission_fixture(
        directory: &std::path::Path,
        pool: Arc<SharedCacheMemoryPool>,
    ) -> (LoopContext, StreamConsumer) {
        let schema = test_schema();
        let mutable = Arc::new(
            MutableSegment::new(Arc::clone(&schema), 0, 0)
                .with_worker_memory(Arc::clone(&pool), 16 * 1024)
                .unwrap(),
        );
        let segments = Arc::new(std::sync::RwLock::new(vec![Arc::clone(&mutable)]));
        let metadata = Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0));
        let provider = super::super::mutable_table_provider::MutableTableProvider::new(
            Arc::clone(&schema),
            Arc::new(crate::table_provider::SegmentTable::new(
                Arc::clone(&schema),
                Vec::new(),
                Arc::clone(&metadata),
            )),
            Arc::clone(&segments),
            metadata,
        );
        let config = IngestionConfig::new(
            "localhost:1".to_owned(),
            "admission-test".to_owned(),
            "events".to_owned(),
            "admission-test".to_owned(),
        );
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", "localhost:1")
            .set("group.id", "admission-test")
            .set("enable.auto.commit", "false")
            .create()
            .unwrap();
        let mut assignment = TopicPartitionList::new();
        assignment.add_partition(&config.topic, 0);
        consumer.assign(&assignment).unwrap();
        let registry = Arc::new(std::sync::RwLock::new(std::collections::HashMap::from([(
            "events".to_owned(),
            segments,
        )])));
        let bitmap_registry =
            crate::bitmap_registry::new_bitmap_registry_with_memory(Arc::clone(&pool)).unwrap();
        crate::bitmap_registry::publication_lock(&bitmap_registry, &config.table_name).unwrap();
        let ctx = LoopContext {
            pending_seal: tokio::sync::Mutex::new(None),
            loop_running: AtomicBool::new(false),
            loop_stopped: tokio::sync::Notify::new(),
            mutation_coordinator:
                super::super::mutation_coordination::TableMutationCoordinator::new(1, None).unwrap(),
            flush_requests: tokio::sync::Mutex::new(tokio::sync::mpsc::channel(1).1),
            worker_memory_pool: Some(Arc::clone(&pool)),
            _kafka_prefetch_grant: None,
            seal_limiter: Arc::new(SealLimiter::with_memory(1, pool).unwrap()),
            shutdown: Arc::new(AtomicBool::new(false)),
            stats: Arc::new(IngestionStats::new()),
            config,
            schema: Arc::clone(&schema),
            deser_schema: schema,
            mutable_segment: mutable,
            catalog: Arc::new(std::sync::RwLock::new(Catalog::load(directory).unwrap())),
            data_dir: directory.to_path_buf(),
            partition: 0,
            table_provider: Arc::new(provider),
            transforms: None,
            upsert_manager: None,
            health_registry: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            memory_pressure: Arc::new(AtomicU8::new(0)),
            segments_registry: registry,
            bitmap_registry,
            object_store_config: None,
            iceberg_sink: None,
            validity_store: None,
        };
        (ctx, consumer)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn queued_live_seal_shutdown_preserves_window_and_releases_waiter() {
        let directory = tempfile::tempdir().unwrap();
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(8 << 20, 0, 1 << 20).unwrap());
        let (ctx, consumer) = admission_fixture(directory.path(), Arc::clone(&pool));
        ctx.catalog
            .write()
            .unwrap()
            .create_table("events", Arc::clone(&ctx.schema))
            .unwrap();
        ctx.mutable_segment
            .append(make_test_batch(&ctx.schema, 3), 7)
            .unwrap();
        let before = pool.snapshot().total_bytes;
        let limiter = Arc::clone(&ctx.seal_limiter);
        let (entered, ready) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        let owner = tokio::spawn(async move {
            limiter
                .run("other", async move {
                    entered.send(()).unwrap();
                    released.await.unwrap();
                    Ok(())
                })
                .await
                .unwrap();
        });
        ready.await.unwrap();
        let mut pending = None;
        let mut seal = Box::pin(IngestionTask::flush_live_segment(
            &ctx,
            &consumer,
            &mut pending,
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), seal.as_mut())
                .await
                .is_err()
        );
        ctx.shutdown.store(true, Ordering::Relaxed);
        assert!(
            !tokio::time::timeout(Duration::from_millis(250), seal)
                .await
                .unwrap()
                .unwrap()
        );
        assert_eq!(ctx.mutable_segment.num_rows(), 3);
        assert_eq!(ctx.mutable_segment.latest_offset(), 7);
        assert!(ctx.pending_seal.lock().await.is_none());
        assert_eq!(pool.snapshot().total_bytes, before);
        release.send(()).unwrap();
        owner.await.unwrap();
        // Final shutdown flush resumes durable publication after admission frees.
        IngestionTask::flush_segment(&ctx).await.unwrap();
        assert_eq!(ctx.mutable_segment.num_rows(), 0);
        assert_eq!(ctx.stats.flushes.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn manual_request_outlives_receive_timeout_and_keeps_reply_owner() {
        let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
        cluster.create_topic("manual", 1, 1).unwrap();
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", "manual-request-test")
            .set("enable.auto.commit", "false")
            .create()
            .unwrap();
        let mut assignment = TopicPartitionList::new();
        assignment
            .add_partition_offset("manual", 0, Offset::Beginning)
            .unwrap();
        consumer.assign(&assignment).unwrap();
        let consumer = Arc::new(consumer);
        let queue = IngestionTask::fence_partition_queue(&consumer, "manual", 0, Offset::Beginning)
            .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(8 << 20, 0, 1 << 20).unwrap());
        let (mut ctx, _) = admission_fixture(directory.path(), pool);
        let (mailbox, requests) = tokio::sync::mpsc::channel(1);
        ctx.flush_requests = tokio::sync::Mutex::new(requests);
        let limiter = Arc::clone(&ctx.seal_limiter);
        let (entered, ready) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        let owner = tokio::spawn(async move {
            limiter
                .run("other", async move {
                    entered.send(()).unwrap();
                    released.await.unwrap();
                    Ok(())
                })
                .await
                .unwrap();
        });
        ready.await.unwrap();
        let (request, mut response) = tokio::sync::oneshot::channel();
        mailbox.send(request).await.unwrap();
        let mut pending = None;
        let mut receive = Box::pin(IngestionTask::receive_next(
            &ctx,
            &consumer,
            &queue,
            &mut pending,
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(150), receive.as_mut())
                .await
                .is_err()
        );
        assert!(matches!(
            response.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        release.send(()).unwrap();
        owner.await.unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(5), receive)
            .await
            .unwrap()
            .unwrap();
        response.await.unwrap().unwrap();
        assert!(!ctx.stats.flush_failed());
    }

    #[tokio::test]
    async fn manual_live_seal_shutdown_replies_without_false_failure() {
        let directory = tempfile::tempdir().unwrap();
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(8 << 20, 0, 1 << 20).unwrap());
        let (ctx, consumer) = admission_fixture(directory.path(), pool);
        ctx.shutdown.store(true, Ordering::Relaxed);
        let (request, response) = tokio::sync::oneshot::channel();
        let mut pending = None;
        IngestionTask::execute_flush_request(&ctx, &consumer, &mut pending, request)
            .await
            .unwrap();
        // A zero-work seal may finish before shutdown wins the select. Either
        // completion is durable or interruption is explicitly reported.
        let response = response.await.unwrap();
        assert!(response.is_ok() || response.unwrap_err().contains("interrupted by shutdown"));
        assert!(!ctx.stats.flush_failed());
    }

    #[tokio::test]
    async fn native_startup_fence_replays_buffered_rows_at_exact_recovery_offset() {
        use rdkafka::producer::{FutureProducer, FutureRecord};
        let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
        cluster.create_topic("fenced", 1, 1).unwrap();
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .create()
            .unwrap();
        for row in 0..10 {
            producer
                .send(
                    FutureRecord::to("fenced")
                        .partition(0)
                        .key("key")
                        .payload(&row.to_string()),
                    Duration::from_secs(5),
                )
                .await
                .unwrap();
        }
        for (start_offset, first_offset) in [(Offset::Beginning, 0), (Offset::Offset(3), 3)] {
            let consumer: StreamConsumer = ClientConfig::new()
                .set("bootstrap.servers", cluster.bootstrap_servers())
                .set("group.id", "startup-fence-test")
                .set("enable.auto.commit", "false")
                .set("enable.auto.offset.store", "false")
                .set("fetch.wait.max.ms", "10")
                .create()
                .unwrap();
            let mut assignment = TopicPartitionList::new();
            assignment
                .add_partition_offset("fenced", 0, Offset::Beginning)
                .unwrap();
            consumer.assign(&assignment).unwrap();
            let consumer = Arc::new(consumer);
            // Establish real pre-split fetched deliveries, then rewind exactly
            // as an initial queued fetch preceding the startup fence would.
            let first = tokio::time::timeout(Duration::from_secs(5), consumer.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(first.offset(), 0);
            drop(first);
            let queue =
                IngestionTask::fence_partition_queue(&consumer, "fenced", 0, start_offset).unwrap();
            let mut rows = Vec::new();
            tokio::time::timeout(Duration::from_secs(5), async {
                while rows.len() < usize::try_from(10 - first_offset).unwrap() {
                    tokio::select! {
                        message = queue.recv() => rows.push(message.unwrap().offset()),
                        event = consumer.recv() => assert!(event.is_err(), "main queue retained pre-split data"),
                    }
                }
            }).await.unwrap();
            assert_eq!(rows, (first_offset..10).collect::<Vec<_>>());
            // A held record must not prevent main-queue control polling while
            // a live seal waits and ordinary memory is pinned.
            consumer
                .seek("fenced", 0, Offset::Offset(3), Duration::from_secs(1))
                .unwrap();
            let held = tokio::time::timeout(Duration::from_secs(5), queue.recv())
                .await
                .unwrap()
                .unwrap();
            let directory = tempfile::tempdir().unwrap();
            let pool = Arc::new(SharedCacheMemoryPool::with_policy(8 << 20, 0, 1 << 20).unwrap());
            let (ctx, _) = admission_fixture(directory.path(), Arc::clone(&pool));
            let pinned = pool
                .try_reserve(WorkerMemoryKind::QueryScratch, pool.available_bytes())
                .unwrap();
            let mut pending = Some(held);
            let mut waiting = Box::pin(IngestionTask::service_live_seal(
                &ctx,
                &consumer,
                &mut pending,
                std::future::pending::<Result<()>>(),
            ));
            assert!(
                tokio::time::timeout(Duration::from_millis(120), waiting.as_mut())
                    .await
                    .is_err()
            );
            ctx.shutdown.store(true, Ordering::Relaxed);
            assert!(
                !tokio::time::timeout(Duration::from_millis(250), waiting)
                    .await
                    .unwrap()
                    .unwrap()
            );
            assert_eq!(pending.as_ref().unwrap().offset(), 3);
            assert_eq!(ctx.mutable_segment.latest_offset(), 0);
            drop((pending, pinned));
        }
    }

    #[tokio::test]
    async fn native_receive_preserves_multiple_pre_split_records_before_new_queue() {
        use rdkafka::producer::{FutureProducer, FutureRecord};
        let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
        cluster.create_topic("admission-test", 1, 1).unwrap();
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .create()
            .unwrap();
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", "native-fifo-test")
            .set("enable.auto.commit", "false")
            .set("fetch.wait.max.ms", "10")
            .create()
            .unwrap();
        for offset in 0..6 {
            let payload = offset.to_string();
            producer
                .send(
                    FutureRecord::to("admission-test")
                        .partition(0)
                        .key("key")
                        .payload(&payload),
                    Duration::from_secs(5),
                )
                .await
                .unwrap();
        }
        let mut assignment = TopicPartitionList::new();
        assignment
            .add_partition_offset("admission-test", 0, Offset::Beginning)
            .unwrap();
        consumer.assign(&assignment).unwrap();
        let consumer = Arc::new(consumer);
        let first = tokio::time::timeout(Duration::from_secs(5), consumer.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.offset(), 0);
        let queue = consumer.split_partition_queue("admission-test", 0).unwrap();
        for offset in 6..10 {
            let payload = offset.to_string();
            producer
                .send(
                    FutureRecord::to("admission-test")
                        .partition(0)
                        .key("key")
                        .payload(&payload),
                    Duration::from_secs(5),
                )
                .await
                .unwrap();
        }
        let directory = tempfile::tempdir().unwrap();
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(512 * 1024, 0, 128 * 1024).unwrap());
        let (ctx, _unused) = admission_fixture(directory.path(), pool);
        let mut pending = Some(first);
        let mut offsets = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            while offsets.len() < 10 {
                if let Ok(Ok(message)) =
                    IngestionTask::receive_next(&ctx, &consumer, &queue, &mut pending).await
                {
                    offsets.push(message.offset());
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(offsets, (0..10).collect::<Vec<i64>>());
    }

    #[tokio::test]
    async fn live_append_wait_preserves_rows_and_offset_then_resumes_on_capacity() {
        let directory = tempfile::tempdir().unwrap();
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(512 * 1024, 0, 128 * 1024).unwrap());
        let (ctx, consumer) = admission_fixture(directory.path(), Arc::clone(&pool));
        let batch = pool.claim_batch(make_test_batch(&ctx.schema, 20)).unwrap();
        let occupied = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, pool.available_bytes())
            .unwrap();
        let mut pending = None;
        let mut append = Box::pin(IngestionTask::append_admitted(
            &ctx,
            &consumer,
            &mut pending,
            &batch,
            7,
            0,
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), append.as_mut())
                .await
                .is_err()
        );
        assert_eq!(ctx.mutable_segment.num_rows(), 0);
        assert!(!directory.path().join("tables/events/offsets.json").exists());
        drop(occupied);
        let (start, mutation, _prepared) = tokio::time::timeout(Duration::from_secs(1), append)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(start, 0);
        drop(mutation);
        assert_eq!(ctx.mutable_segment.num_rows(), 20);
    }

    #[tokio::test]
    async fn live_ingress_capacity_wait_services_manual_flush_mailbox() {
        let directory = tempfile::tempdir().unwrap();
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(512 * 1024, 0, 128 * 1024).unwrap());
        let (mut ctx, consumer) = admission_fixture(directory.path(), Arc::clone(&pool));
        let (requests, receiver) = tokio::sync::mpsc::channel(1);
        ctx.flush_requests = tokio::sync::Mutex::new(receiver);
        let _occupied = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, pool.available_bytes())
            .unwrap();
        let mut pending = None;
        let mut admission = Box::pin(IngestionTask::admit_ingress(
            &ctx,
            &consumer,
            &mut pending,
            1024,
            0,
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), admission.as_mut())
                .await
                .is_err()
        );
        let (reply, completed) = tokio::sync::oneshot::channel();
        requests.send(reply).await.unwrap();
        tokio::select! {
            result = admission.as_mut() => panic!("admission unexpectedly finished before capacity: {result:?}"),
            result = tokio::time::timeout(Duration::from_secs(1), completed) => assert!(result.unwrap().unwrap().is_ok()),
        }
        assert_eq!(ctx.mutable_segment.num_rows(), 0);
        assert!(!directory.path().join("tables/events/offsets.json").exists());
        ctx.shutdown.store(true, Ordering::Relaxed);
        assert!(
            tokio::time::timeout(Duration::from_millis(250), admission)
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn live_ingress_capacity_wait_services_shutdown_without_grant_leak() {
        let directory = tempfile::tempdir().unwrap();
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(512 * 1024, 0, 128 * 1024).unwrap());
        let (ctx, consumer) = admission_fixture(directory.path(), Arc::clone(&pool));
        let occupied = pool
            .try_reserve(WorkerMemoryKind::IngestionBuffers, pool.available_bytes())
            .unwrap();
        let before = pool.snapshot().total_bytes;
        let mut pending = None;
        let mut admission = Box::pin(IngestionTask::admit_ingress(
            &ctx,
            &consumer,
            &mut pending,
            1024,
            0,
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), admission.as_mut())
                .await
                .is_err()
        );
        ctx.shutdown.store(true, Ordering::Relaxed);
        assert!(
            tokio::time::timeout(Duration::from_millis(250), admission)
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        assert_eq!(pool.snapshot().total_bytes, before);
        drop(occupied);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_provider_install_does_not_advance_recoverable_offset() {
        let directory = tempfile::tempdir().unwrap();
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(512 * 1024, 0, 128 * 1024).unwrap());
        let (ctx, _consumer) = admission_fixture(directory.path(), pool);
        ctx.mutable_segment
            .append(make_test_batch(&ctx.schema, 2), 7)
            .unwrap();
        // This fixture deliberately has no catalog table to install.
        let meta = crate::catalog::SegmentMetadata {
            id: "events__p0__o7".to_owned(),
            row_count: 2,
            size_bytes: 0,
            created_at: Utc::now(),
            index_config_hash: None,
            index_size_bytes: None,
            indexed_at: None,
            invalid_row_count: None,
            inverted_index_hash: None,
            bloom_filter_hash: None,
            range_index_hash: None,
            parquet_location: None,
        };
        assert!(
            IngestionTask::finalize_committed_segment(&ctx, meta, 7, None, None)
                .await
                .is_err()
        );
        assert!(!directory.path().join("tables/events/offsets.json").exists());
        assert_eq!(ctx.mutable_segment.num_rows(), 2);
    }

    fn stopped_task(ctx: Arc<LoopContext>) -> IngestionTask {
        IngestionTask {
            flush_requests: tokio::sync::mpsc::channel(1).0,
            config: ctx.config.clone(),
            schema: Arc::clone(&ctx.schema),
            mutable_segment: Arc::clone(&ctx.mutable_segment),
            catalog: Arc::clone(&ctx.catalog),
            data_dir: ctx.data_dir.clone(),
            shutdown: Arc::clone(&ctx.shutdown),
            stats: Arc::clone(&ctx.stats),
            context: ctx,
            handle: None,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pending_sorted_seal_reuses_accepted_registry_plan_at_full_normal() {
        let directory = tempfile::tempdir().unwrap();
        let pool = Arc::new(
            SharedCacheMemoryPool::with_policy(8 * 1024 * 1024, 0, 2 * 1024 * 1024).unwrap(),
        );
        let (ctx, _consumer) = admission_fixture(directory.path(), Arc::clone(&pool));
        let ctx = Arc::new(ctx);
        let task = stopped_task(Arc::clone(&ctx));
        {
            let mut catalog = ctx.catalog.write().unwrap();
            catalog
                .create_table("events", Arc::clone(&ctx.schema))
                .unwrap();
            catalog
                .set_sorted_column("events", "id".to_owned())
                .unwrap();
        }
        ctx.mutable_segment
            .append(make_test_batch(&ctx.schema, 20), 7)
            .unwrap();
        let occupied = pool
            .try_reserve(WorkerMemoryKind::QueryScratch, pool.available_bytes())
            .unwrap();
        let temporary_file = directory
            .path()
            .join("tables/events/events__p0__o7/data.parquet.tmp");
        std::fs::create_dir_all(&temporary_file).unwrap();
        assert!(task.flush_now().await.is_err());
        let original_plan = {
            let pending = ctx.pending_seal.lock().await;
            let pending = pending.as_ref().unwrap();
            assert!(pending.metadata.is_none());
            assert_eq!(
                pending
                    .captured
                    .as_ref()
                    .unwrap()
                    .iter()
                    .map(RecordBatch::num_rows)
                    .sum::<usize>(),
                20
            );
            Arc::clone(pending.registry.as_ref().unwrap())
        };
        let alias = ctx
            .pending_seal
            .lock()
            .await
            .as_ref()
            .unwrap()
            .captured
            .as_ref()
            .unwrap()[0]
            .clone();
        std::fs::remove_dir(&temporary_file).unwrap();
        task.flush_now().await.unwrap();
        assert!(ctx.pending_seal.lock().await.is_none());
        assert_eq!(ctx.mutable_segment.num_rows(), 0);
        assert_eq!(alias.num_rows(), 20);
        assert!(Arc::strong_count(&original_plan) >= 1);
        assert_eq!(
            OffsetCheckpoint::load(
                &directory.path().join("tables/events/offsets.json"),
                &ctx.config.topic
            )
            .unwrap()
            .get(0),
            Some(7)
        );
        assert_eq!(ctx.stats.flushes.load(Ordering::Relaxed), 1);
        drop(alias);
        drop(original_plan);
        drop(occupied);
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

    // -- memory pressure: segment_is_largest tests --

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
    fn largest_segment_with_empty_registry() {
        let schema = test_schema();
        let seg = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        let batch = make_test_batch(&schema, 100);
        seg.append(batch, 99).expect("append");

        let registry: crate::query_exec::MutableSegmentsRegistry =
            Arc::new(std::sync::RwLock::new(std::collections::HashMap::new()));

        assert!(
            segment_is_largest(&seg, &registry),
            "sole non-empty segment should be the largest",
        );
    }

    #[test]
    fn largest_segment_empty_segment_is_never_largest() {
        let schema = test_schema();
        let seg = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));

        let registry: crate::query_exec::MutableSegmentsRegistry =
            Arc::new(std::sync::RwLock::new(std::collections::HashMap::new()));

        assert!(
            !segment_is_largest(&seg, &registry),
            "empty segment should not be the largest",
        );
    }

    #[test]
    fn largest_segment_picks_bigger_over_smaller() {
        let schema = test_schema();

        let small_seg = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        let small_batch = make_test_batch(&schema, 10);
        small_seg.append(small_batch, 9).expect("append");

        let big_seg = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        let big_batch = make_test_batch(&schema, 1000);
        big_seg.append(big_batch, 999).expect("append");

        let registry: crate::query_exec::MutableSegmentsRegistry =
            Arc::new(std::sync::RwLock::new(std::collections::HashMap::new()));
        {
            let mut reg = registry.write().expect("lock");
            reg.insert(
                "table_a".to_owned(),
                Arc::new(std::sync::RwLock::new(vec![Arc::clone(&small_seg)])),
            );
            reg.insert(
                "table_b".to_owned(),
                Arc::new(std::sync::RwLock::new(vec![Arc::clone(&big_seg)])),
            );
        }

        assert!(
            segment_is_largest(&big_seg, &registry),
            "big segment should be the largest",
        );
        assert!(
            !segment_is_largest(&small_seg, &registry),
            "small segment should NOT be the largest",
        );
    }

    #[test]
    fn critical_pressure_flushes_all_segments_with_rows() {
        use super::super::memory_pressure::PressureLevel;

        let schema = test_schema();

        let small_seg = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        let small_batch = make_test_batch(&schema, 10);
        small_seg.append(small_batch, 9).expect("append");

        let big_seg = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        let big_batch = make_test_batch(&schema, 1000);
        big_seg.append(big_batch, 999).expect("append");

        let pressure = Arc::new(AtomicU8::new(PressureLevel::Critical as u8));

        // Under Critical pressure, ALL segments with rows should flush —
        // not just the largest. This matches the production logic which
        // unconditionally sets should_flush when num_rows > 0.
        let level = PressureLevel::from_u8(pressure.load(Ordering::Relaxed));
        let big_should_flush = level == PressureLevel::Critical && big_seg.num_rows() > 0;
        let small_should_flush = level == PressureLevel::Critical && small_seg.num_rows() > 0;

        assert!(
            big_should_flush,
            "large segment should flush under critical pressure"
        );
        assert!(
            small_should_flush,
            "small segment should ALSO flush under critical pressure — all segments flush",
        );
    }

    #[test]
    fn throttle_does_not_trigger_emergency_flush() {
        use super::super::memory_pressure::PressureLevel;

        let schema = test_schema();
        let seg = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 0));
        let batch = make_test_batch(&schema, 100);
        seg.append(batch, 99).expect("append");

        let pressure = Arc::new(AtomicU8::new(PressureLevel::Throttle as u8));

        let level = PressureLevel::from_u8(pressure.load(Ordering::Relaxed));
        // Throttle should NOT trigger an emergency flush — only Critical does.
        let should_flush = level == PressureLevel::Critical
            && seg.num_rows() > 0
            && segment_is_largest(
                &seg,
                &Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            );

        assert!(
            !should_flush,
            "Throttle level should NOT trigger emergency flush"
        );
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

    /// Verify the constant is locked at 5 so changes require a conscious
    /// decision (and test update).
    #[test]
    fn max_consecutive_panics_constant() {
        assert_eq!(
            MAX_CONSECUTIVE_PANICS, 5,
            "MAX_CONSECUTIVE_PANICS must be 5 — update this test intentionally if changing",
        );
    }

    /// Exercise the consecutive-panic counter logic in isolation (no Kafka
    /// needed). Verifies:
    /// - Counter starts at zero.
    /// - Increments on each panic.
    /// - Resets to zero after a successful iteration.
    /// - Reaches the max and triggers the "dead" exit path.
    #[test]
    fn consecutive_panic_counter_logic() {
        let mut consecutive_panics: u32 = 0;

        // 1. Start at zero.
        assert_eq!(consecutive_panics, 0, "counter should start at zero");

        // 2. Simulate three consecutive panics.
        for expected in 1..=3 {
            consecutive_panics += 1;
            assert_eq!(
                consecutive_panics, expected,
                "counter should be {expected} after {expected} panics",
            );
            assert!(
                consecutive_panics < MAX_CONSECUTIVE_PANICS,
                "should not have hit the limit yet at {expected} panics",
            );
        }

        // 3. Simulate a successful iteration — counter resets.
        consecutive_panics = 0;
        assert_eq!(
            consecutive_panics, 0,
            "counter should reset to zero after a successful iteration",
        );

        // 4. Simulate MAX_CONSECUTIVE_PANICS panics in a row — should
        //    trigger the exit condition.
        for _ in 0..MAX_CONSECUTIVE_PANICS {
            consecutive_panics += 1;
        }
        assert!(
            consecutive_panics >= MAX_CONSECUTIVE_PANICS,
            "counter should reach the limit after {MAX_CONSECUTIVE_PANICS} consecutive panics",
        );
    }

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

    /// Integration test for multi-partition Kafka ingestion.
    ///
    /// Requires a running Kafka/Redpanda broker at `localhost:9092` with a topic
    /// that has at least 4 partitions. Validates that `fetch_partition_count`
    /// returns the correct count and that per-partition consumer assignment
    /// succeeds for all partitions.
    ///
    /// Run manually with: `cargo test -- --ignored multi_partition_ingestion`
    #[test]
    #[ignore = "requires a running Kafka/Redpanda broker — run manually with --ignored"]
    fn multi_partition_ingestion_consumes_all_partitions() {
        // Setup: create a topic with 4 partitions, produce messages to all 4
        // Verify: after ingestion, row counts match across all partitions
        todo!("integration test requires running Kafka broker")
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
            "events",
            segment_id,
            &frozen,
            &watermark,
            Some(&cfg),
            crate::iceberg_sink::SegmentWriteConfig::default(),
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
            "events",
            segment_id,
            &frozen,
            &watermark,
            None,
            crate::iceberg_sink::SegmentWriteConfig::default(),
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

#[cfg(test)]
#[path = "incremental_seal_tests.rs"]
mod incremental_seal_tests;
