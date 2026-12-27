// Streaming ingestion layer — Kafka consumer and real-time segment writer.

pub mod config;
pub mod connector;
pub mod deserialize;
pub mod flush;
pub mod forward_index;
pub mod live_table;
pub mod mutable_segment;
pub mod publish;
pub mod read_ahead;
pub mod reservation;
pub mod source;
pub mod task;
pub mod transform;
