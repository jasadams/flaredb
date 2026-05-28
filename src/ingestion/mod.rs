// Streaming ingestion layer — Kafka consumer and real-time segment writer.

pub(crate) mod checkpoint;
pub(crate) mod config;
pub(crate) mod deserialize;
pub(crate) mod flush;
pub(crate) mod mutable_segment;
pub(crate) mod mutable_table_provider;
pub(crate) mod task;
