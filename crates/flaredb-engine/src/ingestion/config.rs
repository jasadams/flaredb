// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Configuration for a streaming ingestion task.
//!
//! Each [`IngestionConfig`] describes the Kafka topic, consumer identity, and
//! flush thresholds for a single ingestion pipeline. The byte threshold is
//! always present ([`DEFAULT_MAX_SEGMENT_BYTES`], 128 MiB) because every table
//! reserves its worst-case memory from the shared pool from it.

use anyhow::{Context, Result};
use std::time::Duration;

/// Default maximum number of rows before a mutable segment is flushed to
/// Parquet.
pub(crate) const DEFAULT_MAX_ROWS_PER_SEGMENT: usize = 500_000;

/// Default: no time-based flush — segments flush on row count only.
pub(crate) const DEFAULT_MAX_SEGMENT_DURATION: Option<Duration> = None;

/// Default maximum byte size of a mutable segment.
///
/// Every ingesting table needs a bounded segment so its worst-case memory can be
/// reserved from the shared pool. Overridable per table and through
/// `FLAREDB_MAX_SEGMENT_BYTES`; never absent.
pub const DEFAULT_MAX_SEGMENT_BYTES: u64 = 128 * 1024 * 1024;

/// The message format used for deserializing Kafka payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageFormat {
    /// JSON object per message.
    Json,
}

/// Configuration for a single streaming ingestion pipeline.
///
/// Describes which Kafka topic to consume, how to identify the consumer group,
/// which table to write into, and the flush trigger thresholds.
#[derive(Debug, Clone)]
pub struct IngestionConfig {
    /// Kafka broker addresses (comma-separated), e.g. `"localhost:9092"`.
    pub kafka_brokers: String,
    /// Kafka topic to consume from.
    pub topic: String,
    /// Target table name in the catalog.
    pub table_name: String,
    /// Consumer group ID for offset tracking.
    pub group_id: String,
    /// Maximum number of rows per mutable segment before triggering a flush.
    pub max_rows_per_segment: usize,
    /// Maximum wall-clock time a mutable segment can remain open before flush.
    /// `None` means segments flush on row count only (no time-based trigger).
    pub max_segment_duration: Option<Duration>,
    /// Maximum estimated byte size of a mutable segment before triggering a
    /// flush. Always present: default [`DEFAULT_MAX_SEGMENT_BYTES`], overridable
    /// per table and through `FLAREDB_MAX_SEGMENT_BYTES`.
    pub max_segment_bytes: u64,
    /// Deserialization format for Kafka message payloads.
    pub format: MessageFormat,
    /// The table's explicit per-partition Kafka read-ahead, in bytes. `None`
    /// follows the node's `--kafka-read-ahead`; a `Some` value is stored in the
    /// table's Iceberg properties and overrides the flag when ingestion starts.
    pub kafka_read_ahead_bytes: Option<u64>,
    /// The table's ingestion was stopped with `.stop`: its settings are kept and
    /// startup recovery does not start it. `.ingest` resumes it from them.
    pub stopped: bool,
}

/// Validate the ingestion environment overrides once, before startup, so an
/// invalid value fails the process instead of a silently different table.
///
/// # Errors
/// `FLAREDB_MAX_ROWS_PER_SEGMENT` or `FLAREDB_MAX_SEGMENT_BYTES` is set but is
/// not a number.
pub fn validate_environment() -> Result<()> {
    validate_environment_values(
        std::env::var("FLAREDB_MAX_ROWS_PER_SEGMENT")
            .ok()
            .as_deref(),
        std::env::var("FLAREDB_MAX_SEGMENT_BYTES").ok().as_deref(),
    )
}

/// Pure form of [`validate_environment`], so tests need not mutate the
/// process-global environment.
fn validate_environment_values(rows: Option<&str>, bytes: Option<&str>) -> Result<()> {
    let config = IngestionConfig::new(
        "localhost:9092".to_owned(),
        "validation".to_owned(),
        "validation".to_owned(),
        "validation".to_owned(),
    )
    .apply_overrides(
        None,
        None,
        None,
        rows.map(str::to_owned),
        bytes.map(str::to_owned),
    )?;
    config.validate().with_context(|| {
        format!(
            "invalid ingestion environment overrides (FLAREDB_MAX_ROWS_PER_SEGMENT={}, FLAREDB_MAX_SEGMENT_BYTES={})",
            rows.unwrap_or("unset"),
            bytes.unwrap_or("unset"),
        )
    })
}

/// Smallest accepted per-partition Kafka read-ahead.
///
/// FLA-236 admitted 256 KiB per partition before the setting existed; below it the derived fetch response
/// and message count are too small to keep a partition's task fed.
pub const MIN_KAFKA_READ_AHEAD_BYTES: usize = 256 * 1024;

/// Largest accepted read-ahead. Larger values multiply the client's buffers and
/// the headroom they need, and nothing measured needs more.
pub const MAX_KAFKA_READ_AHEAD_BYTES: usize = 1024 * 1024 * 1024;

/// The range a Kafka read-ahead must be in, for a table's stored setting and for
/// the node's.
///
/// # Errors
/// `bytes` is outside [`MIN_KAFKA_READ_AHEAD_BYTES`]..=[`MAX_KAFKA_READ_AHEAD_BYTES`].
pub fn check_kafka_read_ahead(bytes: usize) -> Result<()> {
    anyhow::ensure!(
        (MIN_KAFKA_READ_AHEAD_BYTES..=MAX_KAFKA_READ_AHEAD_BYTES).contains(&bytes),
        "kafka read-ahead {bytes} bytes is outside {MIN_KAFKA_READ_AHEAD_BYTES}..={MAX_KAFKA_READ_AHEAD_BYTES} bytes"
    );
    Ok(())
}

/// The bounds a segment's limits must be within, for a table's ingestion
/// settings and for a program's own writer.
///
/// # Errors
/// A limit is outside its bounds.
pub(crate) fn validate_segment_limits(
    max_rows: usize,
    max_duration: Option<Duration>,
    max_bytes: u64,
) -> Result<()> {
    // max_rows_per_segment: 1,000 to 10,000,000
    if max_rows < 1_000 {
        anyhow::bail!("max_rows_per_segment ({max_rows}) is below minimum (1,000)");
    }
    if max_rows > 10_000_000 {
        anyhow::bail!("max_rows_per_segment ({max_rows}) exceeds maximum (10,000,000)");
    }

    // max_segment_duration: 10s to 86,400s (1 day)
    if let Some(duration) = max_duration {
        let secs = duration.as_secs();
        if secs < 10 {
            anyhow::bail!("max_segment_duration ({secs}s) is below minimum (10s)");
        }
        if secs > 86_400 {
            anyhow::bail!("max_segment_duration ({secs}s) exceeds maximum (86,400s / 1 day)");
        }
    }

    // max_segment_bytes: always present, at least 1 MB.
    if max_bytes < 1_024 * 1_024 {
        anyhow::bail!("max_segment_bytes ({max_bytes}) is below minimum (1,048,576 / 1 MB)");
    }
    Ok(())
}

impl IngestionConfig {
    /// Create a new `IngestionConfig` with default flush thresholds.
    pub const fn new(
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
            max_segment_bytes: DEFAULT_MAX_SEGMENT_BYTES,
            format: MessageFormat::Json,
            kafka_read_ahead_bytes: None,
            stopped: false,
        }
    }

    /// Apply per-table overrides with env var fallback.
    ///
    /// Resolution order for each threshold:
    /// 1. Per-table config value (if `Some`)
    /// 2. Environment variable (if set and parseable)
    /// 3. Hardcoded default (already set by [`IngestionConfig::new`])
    ///
    /// Env vars:
    /// - `FLAREDB_MAX_ROWS_PER_SEGMENT` — overrides the default row count
    /// - `FLAREDB_MAX_SEGMENT_BYTES` — overrides the default byte threshold
    ///
    /// # Errors
    /// `FLAREDB_MAX_SEGMENT_BYTES` is set but is not a byte count.
    pub fn with_table_overrides(
        self,
        max_rows: Option<usize>,
        max_bytes: Option<u64>,
        max_duration_secs: Option<u64>,
    ) -> Result<Self> {
        self.apply_overrides(
            max_rows,
            max_bytes,
            max_duration_secs,
            std::env::var("FLAREDB_MAX_ROWS_PER_SEGMENT").ok(),
            std::env::var("FLAREDB_MAX_SEGMENT_BYTES").ok(),
        )
    }

    /// Pure resolution logic: per-table > env var string > default.
    ///
    /// Extracted from [`with_table_overrides`] so it can be tested without
    /// mutating process-global environment variables.
    fn apply_overrides(
        mut self,
        max_rows: Option<usize>,
        max_bytes: Option<u64>,
        max_duration_secs: Option<u64>,
        env_max_rows: Option<String>,
        env_max_bytes: Option<String>,
    ) -> Result<Self> {
        // max_rows_per_segment: per-table > env var > default. An invalid
        // environment value is a startup error, never a silent fallback.
        if let Some(rows) = max_rows {
            self.max_rows_per_segment = rows;
        } else if let Some(val) = env_max_rows {
            self.max_rows_per_segment = val.parse::<usize>().with_context(|| {
                format!("FLAREDB_MAX_ROWS_PER_SEGMENT={val:?} is not a valid row count")
            })?;
        }

        // max_segment_bytes: per-table > env var > default. An invalid
        // environment value is a startup error, never a silent fallback.
        if let Some(bytes) = max_bytes {
            self.max_segment_bytes = bytes;
        } else if let Some(val) = env_max_bytes {
            self.max_segment_bytes = val.parse::<u64>().with_context(|| {
                format!("FLAREDB_MAX_SEGMENT_BYTES={val:?} is not a valid byte count")
            })?;
        }

        // max_segment_duration: per-table > default (None)
        // No env var for duration — it's a less common tunable.
        if let Some(secs) = max_duration_secs {
            self.max_segment_duration = Some(Duration::from_secs(secs));
        }

        Ok(self)
    }

    /// Set the table's explicit read-ahead, if its settings carry one.
    #[must_use]
    pub const fn with_kafka_read_ahead(mut self, bytes: Option<u64>) -> Self {
        self.kafka_read_ahead_bytes = bytes;
        self
    }

    /// Validate that all configuration values are within acceptable bounds.
    ///
    /// Checks:
    /// - `max_rows_per_segment`: must be between 1,000 and 10,000,000
    /// - `max_segment_duration` (if set): must be between 10s and 86,400s (1 day)
    /// - `max_segment_bytes`: must be at least 1 MB (1,048,576 bytes)
    /// - `kafka_brokers`: must not be empty, each broker must contain a port
    /// - `topic`: must not be empty
    /// - `group_id`: must not be empty
    pub fn validate(&self) -> Result<()> {
        validate_segment_limits(
            self.max_rows_per_segment,
            self.max_segment_duration,
            self.max_segment_bytes,
        )?;

        // A table's read-ahead override must be a size the derivation accepts;
        // an invalid setting is a table error, never a silent default.
        if let Some(bytes) = self.kafka_read_ahead_bytes {
            check_kafka_read_ahead(
                usize::try_from(bytes).context("kafka read-ahead exceeds usize")?,
            )
            .context("invalid kafka_read_ahead_bytes")?;
        }

        // Kafka broker format: must contain at least one colon (host:port)
        if self.kafka_brokers.is_empty() {
            anyhow::bail!("kafka_brokers is empty");
        }
        for broker in self.kafka_brokers.split(',') {
            let broker = broker.trim();
            if !broker.contains(':') {
                anyhow::bail!("kafka broker '{broker}' missing port — expected host:port format");
            }
        }

        // Topic must not be empty
        if self.topic.is_empty() {
            anyhow::bail!("topic is empty");
        }

        // Group ID must not be empty
        if self.group_id.is_empty() {
            anyhow::bail!("group_id is empty");
        }

        Ok(())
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
            config.max_rows_per_segment, 500_000,
            "default max_rows_per_segment should be 500,000"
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
            config.max_segment_duration, None,
            "default max_segment_duration should be None (row-count only)"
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
        config.max_segment_duration = Some(Duration::from_secs(120));

        assert_eq!(config.max_rows_per_segment, 50_000);
        assert_eq!(config.max_segment_duration, Some(Duration::from_secs(120)));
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
            original.max_rows_per_segment, 500_000,
            "modifying clone should not affect original"
        );
        assert_eq!(cloned.max_rows_per_segment, 999);
    }

    // -- validate() tests --

    /// Helper: create a valid config for validation tests.
    fn valid_config() -> IngestionConfig {
        IngestionConfig::new(
            "localhost:9092".to_owned(),
            "test-topic".to_owned(),
            "test-table".to_owned(),
            "test-group".to_owned(),
        )
    }

    #[test]
    fn validate_accepts_default_config() {
        let config = valid_config();
        assert!(
            config.validate().is_ok(),
            "default config should pass validation"
        );
    }

    #[test]
    fn validate_accepts_config_at_boundary_values() {
        let mut config = valid_config();
        config.max_rows_per_segment = 1_000;
        assert!(
            config.validate().is_ok(),
            "min boundary for max_rows_per_segment should be accepted"
        );

        config.max_rows_per_segment = 10_000_000;
        assert!(
            config.validate().is_ok(),
            "max boundary for max_rows_per_segment should be accepted"
        );

        config.max_rows_per_segment = 100_000; // reset
        config.max_segment_duration = Some(Duration::from_secs(10));
        assert!(
            config.validate().is_ok(),
            "min boundary for max_segment_duration should be accepted"
        );

        config.max_segment_duration = Some(Duration::from_secs(86_400));
        assert!(
            config.validate().is_ok(),
            "max boundary for max_segment_duration should be accepted"
        );

        config.max_segment_duration = None;
        config.max_segment_bytes = 1_024 * 1_024;
        assert!(
            config.validate().is_ok(),
            "min boundary for max_segment_bytes (1 MB) should be accepted"
        );
    }

    #[test]
    fn validate_rejects_rows_per_segment_below_minimum() {
        let mut config = valid_config();
        config.max_rows_per_segment = 999;
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("max_rows_per_segment (999)") && err.contains("below minimum"),
            "should reject 999 rows: {err}"
        );
    }

    #[test]
    fn validate_rejects_rows_per_segment_zero() {
        let mut config = valid_config();
        config.max_rows_per_segment = 0;
        assert!(
            config.validate().is_err(),
            "zero rows per segment should be rejected"
        );
    }

    #[test]
    fn validate_rejects_rows_per_segment_above_maximum() {
        let mut config = valid_config();
        config.max_rows_per_segment = 10_000_001;
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("max_rows_per_segment (10000001)") && err.contains("exceeds maximum"),
            "should reject over 10M rows: {err}"
        );
    }

    #[test]
    fn validate_rejects_segment_duration_below_minimum() {
        let mut config = valid_config();
        config.max_segment_duration = Some(Duration::from_secs(9));
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("max_segment_duration (9s)") && err.contains("below minimum"),
            "should reject 9s duration: {err}"
        );
    }

    #[test]
    fn validate_rejects_segment_duration_above_maximum() {
        let mut config = valid_config();
        config.max_segment_duration = Some(Duration::from_secs(86_401));
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("max_segment_duration (86401s)") && err.contains("exceeds maximum"),
            "should reject >1 day duration: {err}"
        );
    }

    #[test]
    fn validate_accepts_none_segment_duration() {
        let mut config = valid_config();
        config.max_segment_duration = None;
        assert!(
            config.validate().is_ok(),
            "None duration should be accepted (time-based flush disabled)"
        );
    }

    #[test]
    fn validate_rejects_segment_bytes_below_minimum() {
        let mut config = valid_config();
        config.max_segment_bytes = 1_024 * 1_024 - 1;
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("max_segment_bytes") && err.contains("below minimum"),
            "should reject sub-1MB bytes: {err}"
        );
    }

    #[test]
    fn validate_rejects_a_read_ahead_outside_the_accepted_range() {
        let mut config = valid_config();
        config.kafka_read_ahead_bytes = Some(1024);
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("kafka_read_ahead_bytes"), "{err}");
        config.kafka_read_ahead_bytes =
            Some(u64::try_from(super::MAX_KAFKA_READ_AHEAD_BYTES).unwrap() + 1);
        assert!(config.validate().is_err());
        config.kafka_read_ahead_bytes =
            Some(u64::try_from(super::MIN_KAFKA_READ_AHEAD_BYTES).unwrap());
        assert!(config.validate().is_ok());
    }

    #[test]
    fn the_default_segment_bytes_is_128_mib_and_valid() {
        let config = valid_config();
        assert_eq!(config.max_segment_bytes, 128 * 1024 * 1024);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn validate_rejects_empty_kafka_brokers() {
        let mut config = valid_config();
        config.kafka_brokers = String::new();
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("kafka_brokers is empty"),
            "should reject empty brokers: {err}"
        );
    }

    #[test]
    fn validate_rejects_broker_without_port() {
        let mut config = valid_config();
        config.kafka_brokers = "just-a-hostname".to_owned();
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("just-a-hostname") && err.contains("missing port"),
            "should reject broker without port: {err}"
        );
    }

    #[test]
    fn validate_rejects_one_bad_broker_in_list() {
        let mut config = valid_config();
        config.kafka_brokers = "good:9092,bad-broker,also-good:9092".to_owned();
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("bad-broker") && err.contains("missing port"),
            "should reject the bad broker in a multi-broker list: {err}"
        );
    }

    #[test]
    fn validate_accepts_multiple_valid_brokers() {
        let mut config = valid_config();
        config.kafka_brokers = "broker1:9092, broker2:9093, broker3:9094".to_owned();
        assert!(
            config.validate().is_ok(),
            "multiple valid brokers should be accepted"
        );
    }

    #[test]
    fn validate_rejects_empty_topic() {
        let mut config = valid_config();
        config.topic = String::new();
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("topic is empty"),
            "should reject empty topic: {err}"
        );
    }

    #[test]
    fn validate_rejects_empty_group_id() {
        let mut config = valid_config();
        config.group_id = String::new();
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("group_id is empty"),
            "should reject empty group_id: {err}"
        );
    }

    // -- apply_overrides() / with_table_overrides() tests --
    //
    // Tests use `apply_overrides()` directly to inject env var values without
    // touching process-global state (which would require `unsafe` under
    // Rust 2024 edition where `set_var`/`remove_var` are unsafe).

    #[test]
    fn overrides_per_table_rows_takes_priority_over_default() {
        let config = valid_config()
            .apply_overrides(Some(100_000), None, None, None, None)
            .unwrap();
        assert_eq!(
            config.max_rows_per_segment, 100_000,
            "per-table max_rows should override the default"
        );
    }

    #[test]
    fn overrides_per_table_bytes_takes_priority_over_default() {
        let config = valid_config()
            .apply_overrides(None, Some(50 * 1024 * 1024), None, None, None)
            .unwrap();
        assert_eq!(
            config.max_segment_bytes,
            50 * 1024 * 1024,
            "per-table max_bytes should override the default"
        );
    }

    #[test]
    fn overrides_per_table_duration_takes_priority_over_default() {
        let config = valid_config()
            .apply_overrides(None, None, Some(300), None, None)
            .unwrap();
        assert_eq!(
            config.max_segment_duration,
            Some(Duration::from_secs(300)),
            "per-table max_duration should override the default (None)"
        );
    }

    #[test]
    fn overrides_env_var_rows_used_when_no_per_table_config() {
        let config = valid_config()
            .apply_overrides(None, None, None, Some("200000".to_owned()), None)
            .unwrap();
        assert_eq!(
            config.max_rows_per_segment, 200_000,
            "env var FLAREDB_MAX_ROWS_PER_SEGMENT should override the default"
        );
    }

    #[test]
    fn overrides_env_var_bytes_used_when_no_per_table_config() {
        let config = valid_config()
            .apply_overrides(None, None, None, None, Some("104857600".to_owned()))
            .unwrap();
        assert_eq!(
            config.max_segment_bytes, 104_857_600,
            "env var FLAREDB_MAX_SEGMENT_BYTES should override the default"
        );
    }

    #[test]
    fn overrides_per_table_rows_beats_env_var() {
        let config = valid_config()
            .apply_overrides(Some(50_000), None, None, Some("200000".to_owned()), None)
            .unwrap();
        assert_eq!(
            config.max_rows_per_segment, 50_000,
            "per-table max_rows should override the env var"
        );
    }

    #[test]
    fn overrides_per_table_bytes_beats_env_var() {
        let config = valid_config()
            .apply_overrides(
                None,
                Some(50 * 1024 * 1024),
                None,
                None,
                Some("104857600".to_owned()),
            )
            .unwrap();
        assert_eq!(
            config.max_segment_bytes,
            50 * 1024 * 1024,
            "per-table max_bytes should override the env var"
        );
    }

    #[test]
    fn overrides_no_env_var_uses_default() {
        let config = valid_config()
            .apply_overrides(None, None, None, None, None)
            .unwrap();
        assert_eq!(
            config.max_rows_per_segment, DEFAULT_MAX_ROWS_PER_SEGMENT,
            "should use hardcoded default when no override or env var"
        );
        assert_eq!(
            config.max_segment_bytes, DEFAULT_MAX_SEGMENT_BYTES,
            "should use hardcoded default when no override or env var"
        );
    }

    #[test]
    fn overrides_invalid_env_var_rows_is_an_error() {
        let error = valid_config()
            .apply_overrides(None, None, None, Some("not_a_number".to_owned()), None)
            .unwrap_err()
            .to_string();
        assert!(error.contains("FLAREDB_MAX_ROWS_PER_SEGMENT"), "{error}");
    }

    #[test]
    fn invalid_ingestion_environment_values_fail_validation() {
        assert!(validate_environment_values(None, None).is_ok());
        assert!(validate_environment_values(Some("500000"), None).is_ok());
        assert!(validate_environment_values(None, Some("134217728")).is_ok());
        let rows = validate_environment_values(Some("bad"), None)
            .unwrap_err()
            .to_string();
        assert!(rows.contains("FLAREDB_MAX_ROWS_PER_SEGMENT"), "{rows}");
        let bytes = validate_environment_values(None, Some("bad"))
            .unwrap_err()
            .to_string();
        assert!(bytes.contains("FLAREDB_MAX_SEGMENT_BYTES"), "{bytes}");
        // Both are set and valid, but rows is below its minimum: the error must
        // name both variables and the actual failing bound.
        let rows = validate_environment_values(Some("999"), Some("1048576"))
            .map_err(|error| format!("{error:#}"))
            .unwrap_err();
        assert!(rows.contains("FLAREDB_MAX_ROWS_PER_SEGMENT=999"), "{rows}");
        assert!(rows.contains("FLAREDB_MAX_SEGMENT_BYTES=1048576"), "{rows}");
        assert!(rows.contains("below minimum (1,000)"), "{rows}");
    }

    #[test]
    fn overrides_invalid_env_var_bytes_is_an_error() {
        let error = valid_config()
            .apply_overrides(None, None, None, None, Some("also_bad".to_owned()))
            .unwrap_err()
            .to_string();
        assert!(error.contains("FLAREDB_MAX_SEGMENT_BYTES"), "{error}");
        assert!(error.contains("also_bad"), "{error}");
    }
}
