//! Kafka (and Redpanda) ingestion for the `FlareDB` engine.
//!
//! Everything that uses librdkafka is here: consumers, topic metadata,
//! partition assignment, read-ahead settings, reconnects and offsets. The engine
//! keeps the rows; this crate writes them through `flaredb_engine::write` and is
//! handed to the engine as its
//! [`StreamConnector`](flaredb_engine::write::StreamConnector).

pub mod batch;
pub mod connector;
pub mod deserialize;
pub mod read_ahead;
pub mod source;
pub mod task;
