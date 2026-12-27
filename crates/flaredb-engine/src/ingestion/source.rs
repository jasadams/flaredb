//! The live source of one ingestion table: its partitions, and the metadata
//! watcher that adds partitions as the topic appears or grows.
//!
//! A table's source starts empty. The watcher asks the brokers for the topic's
//! partition count on a fixed interval, the way a Kafka consumer refreshes its
//! metadata, and hands every partition that has no source yet to the node's
//! ingestion runtime. A missing topic is a state of the table (reported through
//! the health registry), not a failure of startup, and never affects another
//! table. The topic itself is never created from here.

use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::sync::Notify;

use crate::health::{HealthRegistry, TableHealth};
use crate::ingestion::config::IngestionConfig;
use crate::ingestion::reservation::IngestReservationError;
use crate::ingestion::task::{IngestionRuntime, IngestionTask, TopicMetadata};
use crate::write::{PartitionWriter, TableWriter};

/// Health status of a table whose topic does not exist yet.
pub const WAITING_FOR_TOPIC: &str = "waiting_for_topic";

/// Everything needed to add a partition to a running table.
#[derive(Debug)]
pub(crate) struct TableSource {
    pub notices: crate::engine::notice::Notices,
    pub config: IngestionConfig,
    pub health_registry: HealthRegistry,
    pub runtime: Arc<IngestionRuntime>,
}

/// A running table source: its partition tasks and its metadata watcher.
pub struct LiveSource {
    spec: TableSource,
    /// Where the table's rows go. It holds the table's memory reservation, which
    /// every partition context keeps alive until it drops.
    writer: TableWriter,
    shutdown: Arc<AtomicBool>,
    stop_signal: Notify,
    tasks: Mutex<Vec<Arc<IngestionTask>>>,
    partitions: AtomicI32,
}

impl crate::file_load::TableStreams for LiveSource {
    fn tasks(&self) -> Vec<Arc<IngestionTask>> {
        Self::tasks(self)
    }
}

impl std::fmt::Debug for LiveSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LiveSource")
            .field("table", &self.spec.config.table_name)
            .finish_non_exhaustive()
    }
}

impl LiveSource {
    #[must_use]
    pub(crate) fn new(spec: TableSource, writer: TableWriter) -> Arc<Self> {
        Arc::new(Self {
            spec,
            writer,
            shutdown: Arc::new(AtomicBool::new(false)),
            stop_signal: Notify::new(),
            tasks: Mutex::new(Vec::new()),
            partitions: AtomicI32::new(0),
        })
    }

    #[must_use]
    pub fn partition_count(&self) -> i32 {
        self.partitions.load(Ordering::Acquire)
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

    /// Stop the writer taking and saving rows, for a DROP.
    pub(crate) fn abort_writer(&self) {
        self.writer.abort();
    }

    /// Return the table's worst-case reservation to the pool. Called once every
    /// partition task has ended.
    pub fn release_memory(&self) {
        self.writer.release_memory();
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
                    return;
                }
            }
            if self.shutdown.load(Ordering::Acquire) {
                return;
            }
            let probe = {
                let metadata = Arc::clone(&metadata);
                tokio::task::spawn_blocking(move || metadata.partitions())
            };
            let result = tokio::select! {
                result = probe => result.map_err(anyhow::Error::from).and_then(|r| r),
                () = self.stop_signal.notified() => {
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
    fn apply_probe(&self, probe: Result<Option<i32>>) -> Result<()> {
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

    fn activate(&self) -> Result<()> {
        let _registration = self.spec.runtime.registration_guard()?;
        self.spec.runtime.start_source(&self.spec.config)
    }

    fn register_new_partitions(&self, count: i32) -> Result<()> {
        let have = self.partition_count();
        if count <= have {
            return Ok(());
        }
        // One reservation for the whole growth, so a refusal names the full
        // figure for all requested partitions before anything registers.
        for writer in self.writer.open_partitions(have..count)? {
            self.register_partition(writer)?;
        }
        Ok(())
    }

    fn register_partition(&self, writer: PartitionWriter) -> Result<()> {
        let spec = &self.spec;
        let partition = writer.partition();
        let start = writer.saved_offset().map_or(0, |offset| offset + 1);
        let task = IngestionTask::start(
            spec.config.clone(),
            writer,
            Arc::clone(&spec.health_registry),
            &self.shutdown,
            &spec.runtime,
        )
        .with_context(|| format!("failed to start ingestion task for partition {partition}"))?;
        spec.notices.info(format_args!(
            "  Ingesting '{}' from {} partition {partition} offset {start}",
            spec.config.table_name, spec.config.topic,
        ));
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
