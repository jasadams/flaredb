// Streaming ingestion layer — Kafka consumer and real-time segment writer.

pub mod checkpoint;
pub mod config;
pub mod deserialize;
pub mod flush;
pub mod forward_index;
pub(crate) mod frozen_segment;
mod index_memory;
pub mod memory_pressure;
pub mod mutable_segment;
pub mod mutable_table_provider;
pub mod mutation_coordination;
pub(crate) mod parquet_metadata_budget;
mod parquet_seal;
pub(crate) mod pending_seal;
mod seal_metrics;
pub mod seal_resources;
pub mod task;
pub mod transform;
