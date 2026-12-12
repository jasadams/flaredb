//! The live source of one ingestion table: its partitions, and the metadata
//! watcher that adds partitions as the topic appears or grows.
//!
//! A table's source starts empty. The watcher asks the brokers for the topic's
//! partition count on a fixed interval, the way a Kafka consumer refreshes its
//! metadata, and hands every partition that has no source yet to the node's
//! ingestion runtime. A missing topic is a state of the table (reported through
//! the health registry), not a failure of startup, and never affects another
//! table. The topic itself is never created from here.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use tokio::sync::Notify;

use rust_olap::catalog::Catalog;
use rust_olap::health::{HealthRegistry, TableHealth};
use rust_olap::iceberg_sink::{IcebergSink, OffsetWatermark};
use rust_olap::ingestion::config::IngestionConfig;
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::ingestion::mutable_table_provider::MutableTableProvider;
use rust_olap::ingestion::task::{IngestionRuntime, IngestionTask, TopicMetadata};
use rust_olap::ingestion::transform::TransformConfig;
use rust_olap::upsert::manager::PartitionUpsertManager;

/// Health status of a table whose topic does not exist yet.
pub const WAITING_FOR_TOPIC: &str = "waiting_for_topic";

/// Everything needed to add a partition to a running table.
pub struct TableSource {
    pub config: IngestionConfig,
    pub schema: SchemaRef,
    pub upsert: bool,
    pub transforms: Option<Vec<TransformConfig>>,
    pub catalog: Arc<RwLock<Catalog>>,
    pub data_dir: PathBuf,
    pub provider: Arc<MutableTableProvider>,
    pub upsert_manager: Option<Arc<Mutex<PartitionUpsertManager>>>,
    pub health_registry: HealthRegistry,
    pub memory_pressure: Arc<AtomicU8>,
    pub bitmap_registry: rust_olap::bitmap_registry::BitmapRegistry,
    pub iceberg_sink: Arc<IcebergSink>,
    pub runtime: Arc<IngestionRuntime>,
    /// The offsets Iceberg recorded for partitions this table already had.
    /// A partition without a recorded offset starts at the configured offset.
    pub watermark: Option<OffsetWatermark>,
}

/// A running table source: its partition tasks and its metadata watcher.
pub struct LiveSource {
    spec: TableSource,
    shutdown: Arc<AtomicBool>,
    stop_signal: Notify,
    tasks: Mutex<Vec<Arc<IngestionTask>>>,
    partitions: AtomicI32,
    /// Set by the metadata watcher just before it returns, so a test can prove
    /// the watcher task has finished (not merely been asked to stop).
    #[cfg(test)]
    watcher_stopped: AtomicBool,
}

impl LiveSource {
    #[must_use]
    pub fn new(spec: TableSource) -> Arc<Self> {
        Arc::new(Self {
            spec,
            shutdown: Arc::new(AtomicBool::new(false)),
            stop_signal: Notify::new(),
            tasks: Mutex::new(Vec::new()),
            partitions: AtomicI32::new(0),
            #[cfg(test)]
            watcher_stopped: AtomicBool::new(false),
        })
    }

    #[must_use]
    pub fn partition_count(&self) -> i32 {
        self.partitions.load(Ordering::Acquire)
    }

    /// Whether the metadata watcher task has returned. `ActiveIngestion::stop`
    /// awaits it, so a stopped table reports `true` here.
    #[cfg(test)]
    #[must_use]
    pub fn has_stopped_watching(&self) -> bool {
        self.watcher_stopped.load(Ordering::Acquire)
    }

    /// The partition tasks that exist now.
    ///
    /// # Errors
    /// The task list lock is poisoned.
    pub fn tasks(&self) -> Result<Vec<Arc<IngestionTask>>> {
        Ok(self
            .tasks
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion tasks lock poisoned: {e}"))?
            .clone())
    }

    /// Give back the partitions that were registered with the runtime but never
    /// activated (an activation that kept failing), so stopping the table has
    /// nothing left to wait for.
    ///
    /// # Errors
    /// The runtime registry is poisoned.
    pub fn release_pending(&self) -> Result<()> {
        self.spec
            .runtime
            .unregister_pending_source(&self.spec.config)
    }

    /// Ask the watcher and every partition task to stop, without waiting.
    pub fn request_shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        self.stop_signal.notify_one();
    }

    /// Ask the brokers once and apply the answer. Used at startup so a table
    /// whose topic exists is consuming before startup returns, and a partition
    /// that cannot be registered fails the start.
    ///
    /// # Errors
    /// A partition could not be registered or activated.
    pub fn refresh_now(&self, metadata: &TopicMetadata) -> Result<()> {
        self.apply_probe(tokio::task::block_in_place(|| metadata.partitions()))
    }

    /// Refresh on `interval` until shut down. A failed refresh is recorded in
    /// the table's health and retried on the next interval.
    pub async fn watch(self: Arc<Self>, metadata: Arc<TopicMetadata>, interval: Duration) {
        loop {
            tokio::select! {
                () = tokio::time::sleep(interval) => {}
                () = self.stop_signal.notified() => {
                    #[cfg(test)]
                    self.watcher_stopped.store(true, Ordering::Release);
                    return;
                }
            }
            if self.shutdown.load(Ordering::Acquire) {
                #[cfg(test)]
                self.watcher_stopped.store(true, Ordering::Release);
                return;
            }
            let probe = {
                let metadata = Arc::clone(&metadata);
                tokio::task::spawn_blocking(move || metadata.partitions())
            };
            let result = tokio::select! {
                result = probe => result.map_err(anyhow::Error::from).and_then(|r| r),
                () = self.stop_signal.notified() => {
                    #[cfg(test)]
                    self.watcher_stopped.store(true, Ordering::Release);
                    return;
                }
            };
            if let Err(error) = self.apply_probe(result) {
                tracing::error!(table = %self.spec.config.table_name, "ingestion source refresh failed: {error:#}");
            }
        }
    }

    /// Apply what the brokers said about the topic: add the partitions that
    /// have no source, activate them, and report the table's state.
    ///
    /// A failed probe (brokers unreachable, topic missing) is a retried source
    /// state and returns `Ok`; a partition that cannot be registered or
    /// activated is returned as an error.
    pub(crate) fn apply_probe(&self, probe: Result<Option<i32>>) -> Result<()> {
        let table = &self.spec.config.table_name;
        let outcome = match probe {
            Ok(None) => {
                if self.partition_count() == 0 {
                    self.report(
                        WAITING_FOR_TOPIC,
                        Some(format!(
                            "topic '{}' does not exist on '{}'; waiting for it to appear",
                            self.spec.config.topic, self.spec.config.kafka_brokers
                        )),
                    )?;
                }
                self.activate()
            }
            Ok(Some(count)) => self.add_partitions(count),
            Err(error) => {
                tracing::warn!(table = %table, "ingestion source refresh failed: {error:#}");
                self.report("error", Some(format!("{error:#}")))?;
                return Ok(());
            }
        };
        match &outcome {
            Ok(()) if self.partition_count() > 0 => {
                if let Err(error) = self.clear_report() {
                    tracing::error!(table = %table, "ingestion source status not recorded: {error:#}");
                    return Err(error);
                }
            }
            Ok(()) => {}
            Err(error) => {
                tracing::warn!(table = %table, "ingestion source refresh failed: {error:#}");
                if let Err(report) = self.report("error", Some(format!("{error:#}"))) {
                    tracing::error!(table = %table, "ingestion source status not recorded: {report:#}");
                    return Err(report);
                }
            }
        }
        outcome
    }

    /// Give every partition below `count` that has no source one, then
    /// activate them on the runtime.
    fn add_partitions(&self, count: i32) -> Result<()> {
        let _registration = self.spec.runtime.registration_guard()?;
        let result = self.register_new_partitions(count);
        // Activate what was registered even if a later partition failed, and
        // retry anything left pending from an earlier failed activation.
        let activated = self.spec.runtime.start_source(&self.spec.config);
        result.and(activated)
    }

    /// Register partitions with the runtime without activating them, as when an
    /// activation keeps failing.
    #[cfg(test)]
    pub(crate) fn register_without_activating(&self, count: i32) -> Result<()> {
        let _registration = self.spec.runtime.registration_guard()?;
        self.register_new_partitions(count)
    }

    fn activate(&self) -> Result<()> {
        let _registration = self.spec.runtime.registration_guard()?;
        self.spec.runtime.start_source(&self.spec.config)
    }

    fn register_new_partitions(&self, count: i32) -> Result<()> {
        let spec = &self.spec;
        let have = self.partition_count();
        if count <= have {
            return Ok(());
        }
        let added = usize::try_from(count - have).context("partition count")?;
        spec.runtime.check_registration(
            added,
            MutableSegment::managed_baseline_bytes(&spec.schema)?
                .checked_mul(added)
                .and_then(|bytes| bytes.checked_mul(2))
                .context("source baseline overflow")?,
            MutableSegment::minimum_managed_input_capture(&spec.schema)?,
        )?;
        for partition in have..count {
            let committed = spec
                .watermark
                .as_ref()
                .and_then(|mark| mark.offset(partition));
            let segment = Arc::new(MutableSegment::new_managed(
                Arc::clone(&spec.schema),
                partition,
                committed.map_or(0, |offset| offset + 1),
                spec.runtime.budget(),
                spec.upsert,
            )?);
            let task = IngestionTask::start(
                spec.config.clone(),
                Arc::clone(&spec.schema),
                Arc::clone(&segment),
                Arc::clone(&spec.catalog),
                spec.data_dir.clone(),
                committed,
                partition,
                Arc::clone(&spec.provider),
                spec.transforms.clone(),
                spec.upsert_manager.as_ref().map(Arc::clone),
                Arc::clone(&spec.health_registry),
                Arc::clone(&spec.memory_pressure),
                Arc::clone(&spec.bitmap_registry),
                Arc::clone(&spec.iceberg_sink),
                &self.shutdown,
                &spec.runtime,
            )
            .with_context(|| format!("failed to start ingestion task for partition {partition}"))?;
            if let Err(error) = spec
                .provider
                .add_partition(&spec.config.table_name, &segment)
            {
                // The partition is registered but readers cannot see it: take
                // it back so a retry builds it afresh.
                spec.runtime
                    .unregister_pending_partition(&spec.config, partition)?;
                return Err(error);
            }
            println!(
                "  Ingesting '{}' from {} partition {partition} offset {}",
                spec.config.table_name,
                spec.config.topic,
                segment.start_offset()
            );
            self.tasks
                .lock()
                .map_err(|e| anyhow::anyhow!("ingestion tasks lock poisoned: {e}"))?
                .push(Arc::new(task));
            self.partitions.store(partition + 1, Ordering::Release);
        }
        Ok(())
    }

    fn report(&self, status: &str, error: Option<String>) -> Result<()> {
        self.spec
            .health_registry
            .write()
            .map_err(|e| anyhow::anyhow!("ingestion health poisoned: {e}"))?
            .insert(
                self.spec.config.table_name.clone(),
                TableHealth {
                    status: status.to_owned(),
                    last_flush_at: None,
                    flush_count: 0,
                    latest_offset: None,
                    partition: None,
                    error,
                },
            );
        Ok(())
    }

    /// Drop the table-level status once the table has partitions: each
    /// partition reports its own.
    fn clear_report(&self) -> Result<()> {
        self.spec
            .health_registry
            .write()
            .map_err(|e| anyhow::anyhow!("ingestion health poisoned: {e}"))?
            .remove(&self.spec.config.table_name);
        Ok(())
    }
}
