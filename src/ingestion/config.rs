// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Configuration for a streaming ingestion task.
//!
//! Each [`IngestionConfig`] describes the Kafka topic, consumer identity, and
//! flush thresholds for a single ingestion pipeline.

use std::time::Duration;

/// Default maximum number of rows before a mutable segment is flushed to
/// Parquet.
const DEFAULT_MAX_ROWS_PER_SEGMENT: usize = 100_000;

/// Default maximum wall-clock duration before a mutable segment is flushed.
const DEFAULT_MAX_SEGMENT_DURATION: Duration = Duration::from_secs(60);

/// The message format used for deserializing Kafka payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MessageFormat {
    /// JSON object per message.
    Json,
}

/// Configuration for a single streaming ingestion pipeline.
///
/// Describes which Kafka topic to consume, how to identify the consumer group,
/// which table to write into, and the flush trigger thresholds.
#[derive(Debug, Clone)]
pub(crate) struct IngestionConfig {
    /// Kafka broker addresses (comma-separated), e.g. `"localhost:9092"`.
    pub(crate) kafka_brokers: String,
    /// Kafka topic to consume from.
    pub(crate) topic: String,
    /// Target table name in the catalog.
    pub(crate) table_name: String,
    /// Consumer group ID for offset tracking.
    pub(crate) group_id: String,
    /// Maximum number of rows per mutable segment before triggering a flush.
    pub(crate) max_rows_per_segment: usize,
    /// Maximum wall-clock time a mutable segment can remain open before flush.
    pub(crate) max_segment_duration: Duration,
    /// Deserialization format for Kafka message payloads.
    pub(crate) format: MessageFormat,
}

impl IngestionConfig {
    /// Create a new `IngestionConfig` with default flush thresholds.
    pub(crate) fn new(
        kafka_brokers: String,
        topic: String,
        table_name: String,
        group_id: String,
    ) -> Self {
        Self {
            kafka_brokers,
            topic,
            table_name,
            group_id,
            max_rows_per_segment: DEFAULT_MAX_ROWS_PER_SEGMENT,
            max_segment_duration: DEFAULT_MAX_SEGMENT_DURATION,
            format: MessageFormat::Json,
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_max_rows_per_segment() {
        let config = IngestionConfig::new(
            "localhost:9092".to_owned(),
            "events".to_owned(),
            "events_table".to_owned(),
            "test-group".to_owned(),
        );

        assert_eq!(
            config.max_rows_per_segment, 100_000,
            "default max_rows_per_segment should be 100,000"
        );
    }

    #[test]
    fn default_max_segment_duration() {
        let config = IngestionConfig::new(
            "localhost:9092".to_owned(),
            "events".to_owned(),
            "events_table".to_owned(),
            "test-group".to_owned(),
        );

        assert_eq!(
            config.max_segment_duration,
            Duration::from_secs(60),
            "default max_segment_duration should be 60 seconds"
        );
    }

    #[test]
    fn custom_thresholds_override_defaults() {
        let mut config = IngestionConfig::new(
            "broker:9092".to_owned(),
            "clicks".to_owned(),
            "clicks_table".to_owned(),
            "my-group".to_owned(),
        );
        config.max_rows_per_segment = 50_000;
        config.max_segment_duration = Duration::from_secs(120);

        assert_eq!(config.max_rows_per_segment, 50_000);
        assert_eq!(config.max_segment_duration, Duration::from_secs(120));
    }

    #[test]
    fn fields_are_set_correctly() {
        let config = IngestionConfig::new(
            "kafka1:9092,kafka2:9092".to_owned(),
            "user-events".to_owned(),
            "users".to_owned(),
            "ingestion-group-1".to_owned(),
        );

        assert_eq!(config.kafka_brokers, "kafka1:9092,kafka2:9092");
        assert_eq!(config.topic, "user-events");
        assert_eq!(config.table_name, "users");
        assert_eq!(config.group_id, "ingestion-group-1");
    }

    #[test]
    fn clone_produces_independent_copy() {
        let original = IngestionConfig::new(
            "localhost:9092".to_owned(),
            "events".to_owned(),
            "events_table".to_owned(),
            "group-1".to_owned(),
        );

        let mut cloned = original.clone();
        cloned.max_rows_per_segment = 999;

        assert_eq!(
            original.max_rows_per_segment, 100_000,
            "modifying clone should not affect original"
        );
        assert_eq!(cloned.max_rows_per_segment, 999);
    }
}
