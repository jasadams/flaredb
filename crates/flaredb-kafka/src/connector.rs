//! Kafka as a [`StreamConnector`]: one node-wide consumer runtime, and a source
//! with its metadata watcher per table.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;

use crate::read_ahead::DEFAULT_KAFKA_READ_AHEAD_BYTES;
use crate::source::{LiveSource, TableSource};
use crate::task::{IngestionRuntime, TopicMetadata};
use flaredb_engine::ingestion::config::IngestionConfig;
use flaredb_engine::write::{RunningStream, StreamConnector, StreamStart, StreamStats};

/// How often a source asks the brokers about its topic.
pub const DEFAULT_INGESTION_METADATA_REFRESH_SECS: u64 = 10;

/// The Kafka (and Redpanda) stream connector.
#[derive(Debug)]
pub struct KafkaConnector {
    read_ahead_bytes: usize,
    refresh_interval: Duration,
    /// Created by the first table to start, and again by the first after a
    /// shutdown.
    runtime: Mutex<Option<Arc<IngestionRuntime>>>,
}

impl Default for KafkaConnector {
    fn default() -> Self {
        Self::new(
            DEFAULT_KAFKA_READ_AHEAD_BYTES,
            Duration::from_secs(DEFAULT_INGESTION_METADATA_REFRESH_SECS),
        )
    }
}

impl KafkaConnector {
    /// `read_ahead_bytes` is the per-partition read-ahead of tables without
    /// their own setting; `refresh_interval` how often each source asks the
    /// brokers about its topic.
    #[must_use]
    pub const fn new(read_ahead_bytes: usize, refresh_interval: Duration) -> Self {
        Self {
            read_ahead_bytes,
            refresh_interval,
            runtime: Mutex::new(None),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Arc<IngestionRuntime>>> {
        // The slot holds one `Arc`, intact whatever panicked while it was held.
        self.runtime
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn runtime(&self) -> Arc<IngestionRuntime> {
        Arc::clone(self.lock().get_or_insert_with(|| {
            Arc::new(IngestionRuntime::new().with_kafka_read_ahead(self.read_ahead_bytes))
        }))
    }
}

#[async_trait]
impl StreamConnector for KafkaConnector {
    fn start(&self, start: StreamStart) -> Result<Box<dyn RunningStream>> {
        let StreamStart {
            config,
            writer,
            health,
            notices,
        } = start;
        let metadata = Arc::new(TopicMetadata::new(&config, TopicMetadata::DEFAULT_TIMEOUT)?);
        let source = LiveSource::new(
            TableSource {
                notices,
                config,
                health_registry: health,
                runtime: self.runtime(),
            },
            writer,
        );
        // Register before activating: on a registration failure nothing was
        // started.
        if let Err(error) = source.refresh_now(&metadata) {
            source.abandon_start();
            return Err(error);
        }
        let watcher = tokio::spawn(Arc::clone(&source).watch(metadata, self.refresh_interval));
        Ok(Box::new(KafkaStream {
            source,
            watcher: Some(watcher),
        }))
    }

    fn source_partitions(&self, config: &IngestionConfig) -> Result<Option<i32>> {
        let metadata = TopicMetadata::new(config, TopicMetadata::DEFAULT_TIMEOUT)?;
        tokio::task::block_in_place(|| metadata.partitions())
    }

    fn diagnostics(&self) -> String {
        self.runtime().diagnostics()
    }

    async fn shutdown(&self) -> Result<()> {
        let runtime = self.lock().take();
        match runtime {
            Some(runtime) => runtime.shutdown().await,
            None => Ok(()),
        }
    }
}

/// One table's source and the watcher that adds its partitions.
#[derive(Debug)]
struct KafkaStream {
    source: Arc<LiveSource>,
    watcher: Option<tokio::task::JoinHandle<()>>,
}

#[async_trait]
impl RunningStream for KafkaStream {
    fn partition_count(&self) -> i32 {
        self.source.partition_count()
    }

    fn stats(&self) -> Vec<StreamStats> {
        self.source
            .tasks()
            .iter()
            .map(|task| {
                let stats = task.stats();
                StreamStats {
                    read_offset: stats.source_offset(),
                    saved_offset: stats.durable_offset(),
                    rows_written: stats.rows_ingested(),
                    rejected: stats.errors(),
                    saves: stats.flushes(),
                }
            })
            .collect()
    }

    fn request_stop(&self) {
        self.source.request_shutdown();
    }

    async fn stop(&mut self) -> Result<()> {
        self.source.request_shutdown();
        let mut failures = Vec::new();
        if let Some(watcher) = self.watcher.take()
            && let Err(error) = watcher.await.context("ingestion watcher panicked")
        {
            failures.push(format!("{error:#}"));
        }
        // Partitions that never activated have no task to wait for.
        self.source.release_pending();
        for (index, task) in self.source.tasks().iter().enumerate() {
            if let Err(error) = task.shutdown().await {
                failures.push(format!("partition {index}: {error:#}"));
            }
        }
        anyhow::ensure!(failures.is_empty(), "{}", failures.join("; "));
        Ok(())
    }
}
