//! What the engine asks of whatever feeds its writers from a stream.
//!
//! The engine holds no stream client of its own. A [`StreamConnector`], given in
//! [`EngineOptions`](crate::engine::EngineOptions), starts a [`RunningStream`]
//! for a table that has ingestion settings and hands it the table's
//! [`TableWriter`]. The engine saves and closes the writer; the stream only
//! reads its source and writes.

use async_trait::async_trait;

use super::TableWriter;
use crate::engine::notice::Notices;
use crate::health::HealthRegistry;
use crate::ingestion::config::IngestionConfig;

/// What a stream into one table is started with.
#[derive(Debug)]
pub struct StreamStart {
    pub config: IngestionConfig,
    /// Where the table's rows go.
    pub writer: TableWriter,
    /// Where the stream reports its state, per table and partition.
    pub health: HealthRegistry,
    pub notices: Notices,
}

/// A source of streams, for example a Kafka client.
#[async_trait]
pub trait StreamConnector: std::fmt::Debug + Send + Sync {
    /// Start streaming into a table. Whatever the source already has is being
    /// read when this returns; a source that does not exist yet is waited for.
    ///
    /// # Errors
    /// The settings cannot be used, or the table's memory cannot be reserved.
    fn start(&self, start: StreamStart) -> anyhow::Result<Box<dyn RunningStream>>;

    /// How many partitions the source `config` names has now; `None` when it
    /// does not exist.
    ///
    /// # Errors
    /// The source cannot be asked.
    fn source_partitions(&self, config: &IngestionConfig) -> anyhow::Result<Option<i32>>;

    /// One line about the streams that are running, for a status report.
    fn diagnostics(&self) -> String;

    /// Release what the streams shared, once every one has been stopped.
    ///
    /// # Errors
    /// The work did not end cleanly.
    async fn shutdown(&self) -> anyhow::Result<()>;
}

/// The stream into one table.
#[async_trait]
pub trait RunningStream: std::fmt::Debug + Send + Sync {
    /// Partitions being read (zero while the source is missing).
    fn partition_count(&self) -> i32;

    /// Each partition's counters, in partition order.
    fn stats(&self) -> Vec<StreamStats>;

    /// Ask the stream to stop reading, without waiting.
    fn request_stop(&self);

    /// Stop reading and wait until nothing more is written. Nothing is saved
    /// here: the engine saves the writer afterwards.
    ///
    /// # Errors
    /// A partition had stopped on an error, or its work did not end cleanly.
    async fn stop(&mut self) -> anyhow::Result<()>;
}

/// One partition's counters since its stream started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamStats {
    /// The last offset read, or `-1`.
    pub read_offset: i64,
    /// The last offset saved, or `-1`.
    pub saved_offset: i64,
    pub rows_written: u64,
    /// Records that could not be turned into rows.
    pub rejected: u64,
    pub saves: u64,
}
