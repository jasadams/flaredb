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
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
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
use rust_olap::ingestion::reservation::{IngestMemoryReservation, IngestReservationError};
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
    /// The table's worst-case memory, reserved once on the shared pool. Every
    /// partition context shares this slot, so dropping the source releases the
    /// reservation only after the last running task drops its context.
    reservation: Arc<Mutex<Option<IngestMemoryReservation>>>,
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
    pub fn new(spec: TableSource, reservation: IngestMemoryReservation) -> Arc<Self> {
        Arc::new(Self {
            spec,
            reservation: Arc::new(Mutex::new(Some(reservation))),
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

    /// The partition tasks that exist now. A poisoned lock still exposes its
    /// intact list: every task must be abortable and awaitable, so a DROP never
    /// loses track of one because of a panic elsewhere.
    pub fn tasks(&self) -> Vec<Arc<IngestionTask>> {
        match self.tasks.lock() {
            Ok(tasks) => tasks.clone(),
            Err(poison) => poison.into_inner().clone(),
        }
    }

    /// Give back the partitions that were registered with the runtime but never
    /// activated (an activation that kept failing), so stopping the table has
    /// nothing left to wait for.
    pub fn release_pending(&self) {
        self.spec
            .runtime
            .unregister_pending_source(&self.spec.config);
    }

    /// Return the table's worst-case reservation to the pool. Called once every
    /// partition task has ended.
    pub fn release_memory(&self) {
        let reservation = match self.reservation.lock() {
            Ok(mut reservation) => reservation.take(),
            Err(poison) => poison.into_inner().take(),
        };
        drop(reservation);
    }

    /// Ask the watcher and every partition task to stop, without waiting.
    pub fn request_shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        self.stop_signal.notify_one();
    }

    /// Ask the brokers once and apply the answer. Used at startup so a table
    /// whose topic exists is consuming before startup returns.
    ///
    /// # Errors
    /// The table's worst case does not fit the shared pool, or its partitions
    /// could not be registered or activated. A broker or topic-metadata failure
    /// is recorded in the table's health instead, because the topic may appear
    /// later.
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
    /// # Errors
    /// The reservation or the partition registration failed. A broker failure is
    /// recorded in the table's health and is not an error: the topic may appear.
    pub(crate) fn apply_probe(&self, probe: Result<Option<i32>>) -> Result<()> {
        let table = &self.spec.config.table_name;
        let outcome = probe.and_then(|count| {
            count.map_or_else(
                || {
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
                },
                |count| self.add_partitions(count),
            )
        });
        match outcome {
            Ok(()) if self.partition_count() > 0 => self.clear_report(),
            Ok(()) => Ok(()),
            Err(error) => {
                tracing::warn!(table = %table, "ingestion source refresh failed: {error:#}");
                self.report("error", Some(format!("{error:#}")))?;
                // Only a reservation refusal keeps the table from starting; the
                // watcher retries every other failure.
                if error.downcast_ref::<IngestReservationError>().is_some() {
                    return Err(error);
                }
                Ok(())
            }
        }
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
        // One reservation for the whole growth, so a refusal names the full
        // figure for all requested partitions before anything registers.
        self.grow_reservation(added)?;
        for partition in have..count {
            let registered = self.register_partition(spec, partition);
            if let Err(error) = registered {
                // Give back the failed partition and every one not attempted;
                // the ones that did register keep their share.
                self.shrink_reservation(
                    usize::try_from(count - partition).context("partition count")?,
                );
                return Err(error);
            }
        }
        Ok(())
    }

    fn grow_reservation(&self, partitions: usize) -> Result<()> {
        self.reservation
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion reservation poisoned: {e}"))?
            .as_mut()
            .context("ingestion reservation already released")?
            .grow(partitions)
    }

    fn shrink_reservation(&self, partitions: usize) {
        let result = self
            .reservation
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion reservation poisoned: {e}"))
            .and_then(|mut slot| {
                slot.as_mut()
                    .context("ingestion reservation already released")?
                    .shrink(partitions)
            });
        if let Err(error) = result {
            tracing::warn!(
                table = %self.spec.config.table_name,
                "ingestion reservation accounting out of step: {error:#}"
            );
        }
    }

    fn register_partition(&self, spec: &TableSource, partition: i32) -> Result<()> {
        let committed = spec
            .watermark
            .as_ref()
            .and_then(|mark| mark.offset(partition));
        let offset = committed.map_or(0, |offset| offset + 1);
        let segment = Arc::new(
            if spec.upsert {
                MutableSegment::try_new_with_upsert(Arc::clone(&spec.schema), partition, offset)
            } else {
                MutableSegment::try_new(Arc::clone(&spec.schema), partition, offset)
            }
            .with_context(|| {
                format!(
                    "table '{}' cannot buffer partition {partition}",
                    spec.config.table_name
                )
            })?,
        );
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
            Arc::clone(&spec.bitmap_registry),
            Arc::clone(&spec.iceberg_sink),
            &self.shutdown,
            &spec.runtime,
            Arc::clone(&self.reservation),
        )
        .with_context(|| format!("failed to start ingestion task for partition {partition}"))?;
        if let Err(error) = spec
            .provider
            .add_partition(&spec.config.table_name, &segment)
        {
            // The partition is registered but readers cannot see it: take it
            // back so a retry builds it afresh.
            spec.runtime
                .unregister_pending_partition(&spec.config, partition);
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
