// Streaming ingestion layer — Kafka consumer and real-time segment writer.

pub mod checkpoint;
pub mod config;
pub mod deserialize;
pub mod flush;
pub mod forward_index;
pub(crate) mod managed_backing;
pub(crate) mod managed_dictionary;
pub(crate) mod managed_list;
pub(crate) mod managed_primitive;
pub mod memory_pressure;
pub mod mutable_segment;
pub mod mutable_table_provider;
pub mod task;
pub mod transform;
