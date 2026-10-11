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
use rdkafka::Message;
use rdkafka::TopicPartitionList;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::topic_partition_list::Offset;
use tokio::task::JoinHandle;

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
    drop(writer);
    std::fs::rename(&tmp_path, &bitmap_path).context("failed to rename initial validity bitmap")?;
    Ok(Some(bitmap))
}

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
struct FlushIndexConfig {
    star_tree_config: Option<crate::star_tree::StarTreeConfig>,
    inverted_index_columns: Option<Vec<String>>,
    bloom_filter_columns: Option<Vec<crate::catalog::BloomFilterColumnConfig>>,
    sorted_column: Option<String>,
    no_dictionary_columns: Option<Vec<String>>,
}

struct LoopContext {
    shutdown: Arc<AtomicBool>,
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
    /// flush and pauses consumption. When [`PressureLevel::Throttle`], a
    /// delay is inserted to slow consumption.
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
    config: IngestionConfig,
    schema: SchemaRef,
    mutable_segment: Arc<MutableSegment>,
    catalog: Arc<std::sync::RwLock<Catalog>>,
    data_dir: PathBuf,
    shutdown: Arc<AtomicBool>,
    stats: Arc<IngestionStats>,
    handle: Option<JoinHandle<()>>,
}

impl IngestionTask {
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

        let consumer =
            Self::create_consumer_with_retry(&config, partition, start_offset, &health_registry)?;

        let shutdown = Arc::new(AtomicBool::new(false));
        let stats = Arc::new(IngestionStats::new());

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

        let health_for_watchdog = Arc::clone(&health_registry);
        let table_name_for_watchdog = config.table_name.clone();
        let partition_for_watchdog = partition;

        let ctx = LoopContext {
            shutdown: Arc::clone(&shutdown),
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

        let inner_handle = tokio::spawn(Self::ingestion_loop(ctx, consumer));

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

            let consumer_result: Result<StreamConsumer, KafkaError> = ClientConfig::new()
                .set("bootstrap.servers", &config.kafka_brokers)
                .set("group.id", &config.group_id)
                .set("enable.auto.commit", "false")
                .set("auto.offset.reset", "earliest")
                .create();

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

    /// The ingestion loop that runs inside `tokio::spawn`.
    ///
    /// Continuously polls Kafka, deserializes messages, appends to the mutable
    /// segment, and flushes when thresholds are exceeded. On shutdown, performs
    /// a final flush of any remaining data.
    #[allow(clippy::too_many_lines)]
    async fn ingestion_loop(ctx: LoopContext, consumer: StreamConsumer) {
        use super::memory_pressure::PressureLevel;

        // Whether the consumer is currently paused due to a flush failure.
        // Used for backpressure: pause on failure, resume after success.
        let mut consumer_paused = false;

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

        loop {
            if ctx.shutdown.load(Ordering::Relaxed) {
                break;
            }

            // Poll with a timeout so we can check the shutdown flag periodically.
            // tokio::time::timeout wraps the async recv() so we don't block
            // indefinitely.
            let recv_result =
                tokio::time::timeout(Duration::from_millis(100), consumer.recv()).await;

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
            let processing_result = std::panic::catch_unwind(AssertUnwindSafe(|| -> bool {
                let payload = msg.payload().unwrap_or_default();
                let messages = &[payload];

                match deserialize_json_batch(messages, &ctx.deser_schema) {
                    Ok((batch, error_count)) => {
                        if error_count > 0 {
                            // error_count is at most messages.len() which fits in u64.
                            ctx.stats
                                .errors
                                .fetch_add(error_count as u64, Ordering::Relaxed);
                            metrics::counter!("flaredb_ingestion_errors_total", "table" => ctx.config.table_name.clone())
                                    .increment(error_count as u64);
                        }
                        let row_count = batch.num_rows();
                        if row_count == 0 {
                            return false;
                        }
                        // Apply transforms to derive columns before appending.
                        let batch = if let Some(ref transforms) = ctx.transforms {
                            match apply_transforms(&batch, transforms) {
                                Ok(transformed) => transformed,
                                Err(e) => {
                                    tracing::error!(
                                        table = %ctx.config.table_name,
                                        partition = ctx.partition,
                                        "transform error: {e:#}",
                                    );
                                    ctx.stats.errors.fetch_add(1, Ordering::Relaxed);
                                    metrics::counter!("flaredb_ingestion_errors_total", "table" => ctx.config.table_name.clone())
                                            .increment(1);
                                    return false;
                                }
                            }
                        } else {
                            batch
                        };
                        // One manager transaction publishes hot rows and their
                        // cold/hot invalidations atomically to query admission.
                        // Keep manager-before-catalog ordering shared with compaction.
                        let mut upsert = match ctx
                            .upsert_manager
                            .as_ref()
                            .map(|manager| manager.lock())
                            .transpose()
                        {
                            Ok(manager) => manager,
                            Err(error) => {
                                tracing::error!(table = %ctx.config.table_name, "upsert manager lock poisoned: {error}");
                                ctx.stats.errors.fetch_add(1, Ordering::Relaxed);
                                return false;
                            }
                        };
                        let start_row = match ctx.mutable_segment.append(batch.clone(), msg_offset)
                        {
                            Ok(row) => row,
                            Err(e) => {
                                tracing::error!(
                                    table = %ctx.config.table_name,
                                    partition = ctx.partition,
                                    "failed to append batch to mutable segment: {e:#}",
                                );
                                return false;
                            }
                        };
                        // For upsert tables: iterate each row, hash its PK,
                        // and invalidate any old row with the same key.
                        if let Some(ref mut manager) = upsert
                            && let Err(e) = Self::process_upsert_batch(
                                manager,
                                &batch,
                                start_row,
                                &ctx.mutable_segment,
                                &ctx.bitmap_registry,
                                &ctx.config.table_name,
                            )
                        {
                            tracing::error!(
                                table = %ctx.config.table_name,
                                partition = ctx.partition,
                                "upsert processing error: {e:#}",
                            );
                            ctx.stats.errors.fetch_add(1, Ordering::Relaxed);
                        }
                        drop(upsert);
                        ctx.stats
                            .rows_ingested
                            .fetch_add(row_count as u64, Ordering::Relaxed);
                        metrics::counter!("flaredb_ingestion_rows_total", "table" => ctx.config.table_name.clone())
                                .increment(row_count as u64);
                        true
                    }
                    Err(e) => {
                        tracing::error!(
                            table = %ctx.config.table_name,
                            partition = ctx.partition,
                            "deserialization error: {e:#}",
                        );
                        ctx.stats.errors.fetch_add(1, Ordering::Relaxed);
                        metrics::counter!("flaredb_ingestion_errors_total", "table" => ctx.config.table_name.clone())
                                .increment(1);
                        false
                    }
                }
            }));

            match processing_result {
                Ok(had_rows) => {
                    // Normal completion (no panic). Reset the consecutive panic
                    // counter only when rows were actually ingested — skipped/
                    // errored messages don't prove the pipeline is healthy.
                    if had_rows {
                        consecutive_panics = 0;
                    }
                }
                Err(panic_payload) => {
                    consecutive_panics += 1;

                    let panic_msg = panic_payload
                        .downcast_ref::<&str>()
                        .map(|s| (*s).to_owned())
                        .or_else(|| panic_payload.downcast_ref::<String>().cloned())
                        .unwrap_or_else(|| "unknown panic".to_owned());

                    tracing::error!(
                        table = %ctx.config.table_name,
                        partition = ctx.partition,
                        consecutive_panics,
                        "ingestion loop caught panic: {panic_msg}",
                    );

                    metrics::counter!("flaredb_ingestion_panics_total", "table" => ctx.config.table_name.clone())
                        .increment(1);

                    Self::update_health(&ctx, |h| {
                        h.error = Some(format!("panic #{consecutive_panics}: {panic_msg}"));
                    });

                    if consecutive_panics >= MAX_CONSECUTIVE_PANICS {
                        tracing::error!(
                            table = %ctx.config.table_name,
                            partition = ctx.partition,
                            "ingestion loop exceeded max consecutive panics ({MAX_CONSECUTIVE_PANICS}), stopping",
                        );
                        Self::update_health(&ctx, |h| {
                            "dead".clone_into(&mut h.status);
                            h.error = Some(format!(
                                "stopped after {MAX_CONSECUTIVE_PANICS} consecutive panics, last: {panic_msg}"
                            ));
                        });
                        break;
                    }

                    // Exponential backoff before retrying: 2s, 4s, 8s, 16s
                    // (capped at 2^4 = 16s).
                    tokio::time::sleep(Duration::from_secs(1 << consecutive_panics.min(4))).await;
                    continue;
                }
            }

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

            let mut should_flush = ctx.mutable_segment.num_rows()
                >= ctx.config.max_rows_per_segment
                || ctx
                    .config
                    .max_segment_duration
                    .is_some_and(|d| ctx.mutable_segment.created_at().elapsed() >= d)
                || should_flush_bytes;

            // Check memory pressure — graduated response based on pressure
            // level. Critical: pause consumer and emergency-flush all
            // segments with rows. Throttle: resume if paused, insert a
            // delay to slow consumption. None: resume if paused, consume
            // normally.

            let pressure = PressureLevel::from_u8(ctx.memory_pressure.load(Ordering::Relaxed));

            match pressure {
                PressureLevel::Critical => {
                    if !consumer_paused {
                        let mut pause_tpl = TopicPartitionList::new();
                        pause_tpl.add_partition(&ctx.config.topic, ctx.partition);
                        if let Err(e) = consumer.pause(&pause_tpl) {
                            tracing::warn!(
                                table = ctx.config.table_name,
                                partition = ctx.partition,
                                "failed to pause consumer for memory pressure: {e}",
                            );
                        } else {
                            consumer_paused = true;
                            tracing::info!(
                                table = ctx.config.table_name,
                                partition = ctx.partition,
                                "paused Kafka consumer due to critical memory pressure",
                            );
                            Self::update_health(&ctx, |h| {
                                "memory_pressure".clone_into(&mut h.status);
                            });
                        }
                    }

                    if !should_flush && ctx.mutable_segment.num_rows() > 0 {
                        should_flush = true;
                        tracing::warn!(
                            table = ctx.config.table_name,
                            rows = ctx.mutable_segment.num_rows(),
                            "critical memory pressure: emergency flush triggered",
                        );
                    }
                }
                PressureLevel::Throttle => {
                    if consumer_paused {
                        let mut resume_tpl = TopicPartitionList::new();
                        resume_tpl.add_partition(&ctx.config.topic, ctx.partition);
                        if let Err(e) = consumer.resume(&resume_tpl) {
                            tracing::warn!(
                                table = ctx.config.table_name,
                                partition = ctx.partition,
                                "failed to resume consumer after throttle: {e}",
                            );
                        } else {
                            consumer_paused = false;
                            tracing::info!(
                                table = ctx.config.table_name,
                                partition = ctx.partition,
                                "resumed Kafka consumer (throttle mode)",
                            );
                            Self::update_health(&ctx, |h| {
                                "throttled".clone_into(&mut h.status);
                            });
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                PressureLevel::None => {
                    if consumer_paused {
                        let mut resume_tpl = TopicPartitionList::new();
                        resume_tpl.add_partition(&ctx.config.topic, ctx.partition);
                        if let Err(e) = consumer.resume(&resume_tpl) {
                            tracing::warn!(
                                table = ctx.config.table_name,
                                partition = ctx.partition,
                                "failed to resume consumer after pressure cleared: {e}",
                            );
                        } else {
                            consumer_paused = false;
                            tracing::info!(
                                table = ctx.config.table_name,
                                partition = ctx.partition,
                                "resumed Kafka consumer after pressure cleared",
                            );
                            Self::update_health(&ctx, |h| {
                                "consuming".clone_into(&mut h.status);
                            });
                        }
                    }
                }
            }

            if should_flush {
                match Self::flush_segment(&ctx).await {
                    Ok(()) => {
                        // Update health: record successful flush.
                        Self::update_health(&ctx, |h| {
                            h.last_flush_at = Some(Utc::now());
                            h.flush_count = ctx.stats.flushes.load(Ordering::Relaxed);
                            // Clear any previous error on successful flush.
                            h.error = None;
                        });

                        // After a successful flush, resume the consumer if it
                        // was paused. The next loop iteration will re-enter
                        // the appropriate pressure level branch (Critical will
                        // flush again, Throttle will add a 50ms delay, None
                        // will resume normally).
                        if consumer_paused {
                            let mut resume_tpl = TopicPartitionList::new();
                            resume_tpl.add_partition(&ctx.config.topic, ctx.partition);
                            if let Err(e) = consumer.resume(&resume_tpl) {
                                tracing::warn!(
                                    table = ctx.config.table_name,
                                    partition = ctx.partition,
                                    "failed to resume consumer after flush: {e}",
                                );
                            } else {
                                consumer_paused = false;
                                tracing::info!(
                                    table = ctx.config.table_name,
                                    partition = ctx.partition,
                                    "resumed Kafka consumer after flush",
                                );
                                Self::update_health(&ctx, |h| {
                                    "consuming".clone_into(&mut h.status);
                                });
                            }
                        }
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
        if ctx.mutable_segment.num_rows() > 0 {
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
    fn process_upsert_batch(
        mgr: &mut PartitionUpsertManager,
        batch: &datafusion::arrow::array::RecordBatch,
        start_row: u32,
        mutable_segment: &Arc<MutableSegment>,
        bitmap_registry: &crate::bitmap_registry::BitmapRegistry,
        table_name: &str,
    ) -> Result<()> {
        for row_offset in 0..batch.num_rows() {
            let pk_hash = mgr
                .hash_primary_key(batch, row_offset)
                .with_context(|| format!("failed to hash PK for row {row_offset}"))?;

            let doc_id = start_row + u32::try_from(row_offset).context("row offset overflow")?;

            let old = mgr.add_record(
                pk_hash,
                SegmentRef::Mutable(Arc::clone(mutable_segment)),
                doc_id,
            );

            if let Some(old_location) = old {
                match &old_location.segment_ref {
                    SegmentRef::Mutable(old_seg) => {
                        old_seg.invalidate_row(old_location.doc_id)?;
                    }
                    SegmentRef::Immutable { segment_id } => {
                        Self::invalidate_immutable_row(
                            bitmap_registry,
                            table_name,
                            segment_id,
                            old_location.doc_id,
                        )?;
                    }
                }
            }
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

        // Single-copy (M3): when an Iceberg sink is configured, write the sealed
        // data ONCE through the sink inside the flush (no local `data.parquet`, no
        // `tables/…` copy), recording the Iceberg data-file URL as
        // `parquet_location`. Applies to append-only AND upsert tables — the
        // upsert PK-index rebuild re-reads the PK columns from the Iceberg copy
        // (`post_flush_updates`). M1/M2 (no sink) keep the local-write path.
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

        let segment_meta = match segment_meta {
            Ok(meta) => {
                metrics::counter!("flaredb_flush_total", "table" => ctx.config.table_name.clone(), "result" => "success")
                    .increment(1);
                meta
            }
            Err(e) => {
                metrics::counter!("flaredb_flush_total", "table" => ctx.config.table_name.clone(), "result" => "failure")
                    .increment(1);
                ctx.stats.flush_failed.store(true, Ordering::Relaxed);
                return Err(e);
            }
        };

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
        let flushed_validity = Self::post_flush_updates(ctx, meta, latest_offset)?;
        Self::maybe_publish_shared_validity(ctx, &flushed_validity).await?;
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
        let flushed_validity = Self::post_flush_updates(ctx, meta, latest_offset)?;
        Self::maybe_publish_shared_validity(ctx, &flushed_validity).await?;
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

    /// Update catalog, upsert index, offset checkpoint, and table provider
    /// after a successful flush.
    #[allow(clippy::too_many_lines)]
    fn post_flush_updates(
        ctx: &LoopContext,
        meta: crate::catalog::SegmentMetadata,
        latest_offset: i64,
    ) -> Result<Vec<(String, roaring::RoaringBitmap)>> {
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
            let (pk_max_entries, pk_cols) = {
                let cat = ctx
                    .catalog
                    .read()
                    .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
                let uc = cat
                    .get_table(&ctx.config.table_name)
                    .and_then(|t| t.upsert_config());
                let resolved = (
                    uc.and_then(|uc| uc.max_entries),
                    uc.map(|uc| uc.primary_key_columns.clone())
                        .unwrap_or_default(),
                );
                drop(cat);
                resolved
            };

            mgr.remap_mutable_to_immutable(&new_segment_id);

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
                mgr.rebuild_segment_index(&new_segment_id, &segment_dir)
                    .with_context(|| {
                        format!("failed to rebuild PK index for flushed segment '{new_segment_id}'")
                    })?;
            } else {
                let url = parquet_location.as_ref().with_context(|| {
                    format!(
                        "upsert segment '{new_segment_id}' has no local Parquet and no \
                         parquet_location for PK index rebuild"
                    )
                })?;
                let s3 = ctx.object_store_config.as_ref().with_context(|| {
                    format!(
                        "upsert segment '{new_segment_id}' is object-store-backed ({url}) but no \
                         object storage config is available for PK index rebuild"
                    )
                })?;
                let (_, batches) = tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current().block_on(
                        crate::object_storage::read_record_batches(s3, url, Some(&pk_cols)),
                    )
                })
                .with_context(|| {
                    format!("failed to stream Iceberg segment '{new_segment_id}' for PK rebuild")
                })?;
                mgr.rebuild_segment_index_from_batches(&new_segment_id, &batches, None)
                    .with_context(|| {
                        format!("failed to rebuild PK index for flushed segment '{new_segment_id}'")
                    })?;
            }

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

        // Write offset checkpoint.
        let checkpoint_path = ctx
            .data_dir
            .join("tables")
            .join(&ctx.config.table_name)
            .join("offsets.json");
        let mut checkpoint = OffsetCheckpoint::load(&checkpoint_path, &ctx.config.topic)
            .context("failed to load offset checkpoint during flush")?;
        checkpoint.update(ctx.partition, latest_offset);
        checkpoint
            .save(&checkpoint_path)
            .context("failed to save offset checkpoint")?;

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

        // Rebuild the immutable SegmentTable from the updated catalog so
        // queries see the newly flushed segment.
        ctx.table_provider
            .refresh_immutable_from_catalog(&ctx.catalog, &ctx.config.table_name)
            .context("failed to refresh table provider after flush")?;

        // FLA-118 durability invariant: only NOW — after the Parquet is durably
        // written, the catalog committed, and the immutable provider refreshed
        // the new segment in — do we drop the captured rows from the mutable
        // snapshot. Because ingestion is single-threaded per table, no rows were
        // appended between freeze_capture and here, so this clears exactly the
        // captured rows. A reader can never observe committed-only: the new
        // segment is visible before the mutable rows leave the snapshot.
        ctx.mutable_segment
            .drop_flushed()
            .context("failed to drop flushed rows from mutable segment")?;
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

        ctx.stats.flushes.fetch_add(1, Ordering::Relaxed);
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
