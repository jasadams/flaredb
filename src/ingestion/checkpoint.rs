// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Offset checkpoint for streaming ingestion.
//!
//! Tracks the last consumed offset per partition for a Kafka topic so that
//! ingestion can resume from where it left off after a restart.
//!
//! Checkpoints are stored at `{data_dir}/tables/{table_name}/offsets.json`.
//! The caller determines the path — this module just reads and writes a
//! `&Path`.

use std::collections::HashMap;
use std::io::Write;
use std::path::Path;
use std::sync::Mutex;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Persisted offset state for a single Kafka topic.
///
/// Maps partition IDs to the last successfully ingested offset. Serialized
/// as JSON on disk so operators can inspect and, if necessary, manually
/// adjust offsets.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OffsetCheckpoint {
    /// The Kafka topic these offsets belong to.
    pub topic: String,
    /// Partition → last committed offset.
    pub partitions: HashMap<i32, i64>,
    /// When the checkpoint was last written (for operator visibility in JSON).
    last_updated: DateTime<Utc>,
}

impl OffsetCheckpoint {
    /// Create a new, empty checkpoint for the given topic.
    pub fn new(topic: String) -> Self {
        Self {
            topic,
            partitions: HashMap::new(),
            last_updated: Utc::now(),
        }
    }

    /// Record (or update) the offset for a partition.
    pub fn update(&mut self, partition: i32, offset: i64) {
        self.partitions
            .entry(partition)
            .and_modify(|previous| *previous = (*previous).max(offset))
            .or_insert(offset);
        self.last_updated = Utc::now();
    }

    /// Look up the stored offset for a partition, if any.
    pub fn get(&self, partition: i32) -> Option<i64> {
        self.partitions.get(&partition).copied()
    }

    /// Persist the checkpoint to disk atomically.
    ///
    /// Writes to a temporary file in the same directory, then renames it into
    /// place. This ensures readers always see a complete file — the same
    /// pattern used by [`crate::catalog::Catalog::save`].
    pub fn save(&self, path: &Path) -> Result<()> {
        let temp_path = path.with_extension("json.tmp");

        let json =
            serde_json::to_string_pretty(self).context("failed to serialize offset checkpoint")?;

        let mut file = std::fs::File::create(&temp_path)
            .with_context(|| format!("create checkpoint temporary file {}", temp_path.display()))?;
        file.write_all(json.as_bytes())?;
        file.sync_all()
            .context("persist checkpoint contents before rename")?;
        drop(file);
        std::fs::rename(&temp_path, path).with_context(|| {
            format!(
                "failed to rename temp checkpoint file {} -> {}",
                temp_path.display(),
                path.display()
            )
        })?;

        let parent = path
            .parent()
            .context("checkpoint path has no parent directory")?;
        std::fs::File::open(parent)?
            .sync_all()
            .context("persist checkpoint directory rename")?;
        Ok(())
    }

    /// Serialize the complete read/update/persist operation so concurrent
    /// source partitions cannot overwrite each other's committed prefix.
    pub fn update_and_save(path: &Path, topic: &str, partition: i32, offset: i64) -> Result<()> {
        static CHECKPOINT_WRITES: Mutex<()> = Mutex::new(());
        let _writer = CHECKPOINT_WRITES
            .lock()
            .map_err(|error| anyhow::anyhow!("checkpoint write gate poisoned: {error}"))?;
        let mut checkpoint = Self::load(path, topic)?;
        checkpoint.update(partition, offset);
        checkpoint.save(path)
    }
    /// Load a checkpoint from disk.
    ///
    /// If the file does not exist, returns an empty checkpoint for the given
    /// topic (with the current timestamp). If the file exists but is
    /// malformed or belongs to a different topic, returns an error.
    pub fn load(path: &Path, topic: &str) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::new(topic.to_owned()));
        }

        let contents = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read checkpoint file: {}", path.display()))?;

        let checkpoint: Self = serde_json::from_str(&contents)
            .with_context(|| format!("failed to parse checkpoint file: {}", path.display()))?;

        if checkpoint.topic != topic {
            bail!(
                "checkpoint topic mismatch: expected '{}', found '{}' in {}",
                topic,
                checkpoint.topic,
                path.display()
            );
        }

        Ok(checkpoint)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn concurrent_partition_updates_preserve_both_prefixes_without_regression() {
        let directory = TempDir::new().expect("directory");
        let path = directory.path().join("offsets.json");
        std::thread::scope(|scope| {
            for partition in 0..4 {
                let path = &path;
                scope.spawn(move || {
                    for offset in [10, 30, 20] {
                        OffsetCheckpoint::update_and_save(path, "events", partition, offset)
                            .expect("atomic update");
                    }
                });
            }
        });
        let checkpoint = OffsetCheckpoint::load(&path, "events").expect("load");
        for partition in 0..4 {
            assert_eq!(checkpoint.get(partition), Some(30));
        }
    }
    #[test]
    fn failed_checkpoint_write_preserves_previously_published_prefix() {
        let directory = TempDir::new().expect("directory");
        let path = directory.path().join("offsets.json");
        OffsetCheckpoint::update_and_save(&path, "events", 0, 10).expect("published checkpoint");
        std::fs::create_dir(path.with_extension("json.tmp")).expect("inject temp-file failure");
        assert!(OffsetCheckpoint::update_and_save(&path, "events", 0, 20).is_err());
        assert_eq!(
            OffsetCheckpoint::load(&path, "events")
                .expect("old file intact")
                .get(0),
            Some(10)
        );
    }
    #[test]
    fn save_load_round_trip_preserves_all_data() {
        let tmp = TempDir::new().expect("should create temp dir");
        let path = tmp.path().join("offsets.json");

        let mut checkpoint = OffsetCheckpoint::new("events-topic".to_owned());
        checkpoint.update(0, 100);
        checkpoint.update(1, 200);
        checkpoint.update(2, 42);
        checkpoint.save(&path).expect("should save checkpoint");

        let loaded = OffsetCheckpoint::load(&path, "events-topic").expect("should load");
        assert_eq!(loaded.topic, "events-topic", "topic should round-trip");
        assert_eq!(loaded.get(0), Some(100));
        assert_eq!(loaded.get(1), Some(200));
        assert_eq!(loaded.get(2), Some(42));
        assert_eq!(loaded.partitions.len(), 3);
    }

    #[test]
    fn atomic_write_no_temp_file_left_behind() {
        let tmp = TempDir::new().expect("should create temp dir");
        let path = tmp.path().join("offsets.json");

        let mut checkpoint = OffsetCheckpoint::new("topic".to_owned());
        checkpoint.update(0, 50);
        checkpoint.save(&path).expect("should save checkpoint");

        let temp_path = path.with_extension("json.tmp");
        assert!(!temp_path.exists(), "temp file should be cleaned up");
        assert!(path.exists(), "offsets.json should exist");
    }

    #[test]
    fn load_missing_file_returns_empty_checkpoint() {
        let tmp = TempDir::new().expect("should create temp dir");
        let path = tmp.path().join("nonexistent.json");

        let checkpoint = OffsetCheckpoint::load(&path, "my-topic").expect("should return Ok");
        assert_eq!(checkpoint.topic, "my-topic");
        assert!(checkpoint.partitions.is_empty());
    }

    #[test]
    fn update_and_get_multiple_partitions() {
        let mut checkpoint = OffsetCheckpoint::new("test-topic".to_owned());

        assert_eq!(checkpoint.get(0), None);
        assert_eq!(checkpoint.get(1), None);

        checkpoint.update(0, 10);
        checkpoint.update(1, 20);
        checkpoint.update(5, 500);

        assert_eq!(checkpoint.get(0), Some(10));
        assert_eq!(checkpoint.get(1), Some(20));
        assert_eq!(checkpoint.get(5), Some(500));
        assert_eq!(checkpoint.get(99), None);

        checkpoint.update(0, 999);
        assert_eq!(checkpoint.get(0), Some(999));
    }

    #[test]
    fn serde_json_round_trip() {
        let mut checkpoint = OffsetCheckpoint::new("serde-topic".to_owned());
        checkpoint.update(3, 77);

        let json = serde_json::to_string(&checkpoint).expect("should serialize");
        let restored: OffsetCheckpoint = serde_json::from_str(&json).expect("should deserialize");

        assert_eq!(restored.topic, "serde-topic");
        assert_eq!(restored.get(3), Some(77));
        assert_eq!(restored.partitions.len(), 1);
    }

    #[test]
    fn load_malformed_json_returns_error() {
        let tmp = TempDir::new().expect("should create temp dir");
        let path = tmp.path().join("offsets.json");
        std::fs::write(&path, b"not valid json").expect("write test file");

        let result = OffsetCheckpoint::load(&path, "topic");
        assert!(result.is_err(), "malformed JSON should return an error");
        assert!(
            result.unwrap_err().to_string().contains("failed to parse"),
            "error should mention parse failure"
        );
    }

    #[test]
    fn load_topic_mismatch_returns_error() {
        let tmp = TempDir::new().expect("should create temp dir");
        let path = tmp.path().join("offsets.json");

        let checkpoint = OffsetCheckpoint::new("topic-v1".to_owned());
        checkpoint.save(&path).expect("should save");

        let result = OffsetCheckpoint::load(&path, "topic-v2");
        assert!(result.is_err(), "topic mismatch should return an error");
        assert!(
            result.unwrap_err().to_string().contains("topic mismatch"),
            "error should mention topic mismatch"
        );
    }

    #[test]
    fn save_load_empty_partitions_round_trip() {
        let tmp = TempDir::new().expect("should create temp dir");
        let path = tmp.path().join("offsets.json");

        let checkpoint = OffsetCheckpoint::new("empty-topic".to_owned());
        checkpoint
            .save(&path)
            .expect("should save empty checkpoint");

        let loaded = OffsetCheckpoint::load(&path, "empty-topic").expect("should load");
        assert!(loaded.partitions.is_empty());
        assert_eq!(loaded.topic, "empty-topic");
    }
}
