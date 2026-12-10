//! What the sidecar indexes of one segment were built from.
//!
//! The index files live in the segment's directory, `tables/{table}/{segment}/`,
//! and so does the one small file that records them: `indexes.json`. It names the
//! Iceberg data file the indexes were built over and, per index kind, the config
//! hash, size and build time. It is a cache of the index files beside it, not a
//! catalog: when it is missing or does not describe the committed file, the
//! segment's indexes are rebuilt from Iceberg data.

use std::path::Path;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// File name of the index record inside a segment directory.
pub const INDEXES_FILENAME: &str = "indexes.json";

/// A kind of sidecar index a segment can carry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexKind {
    StarTree,
    Inverted,
    Range,
}

/// One built index: the config it was built from and when.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexState {
    /// Hash of the table configuration the index was built from; a different
    /// configuration hash means the index must be rebuilt.
    pub config_hash: String,
    /// Size of the index file, where one file holds the index.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    pub built_at: DateTime<Utc>,
}

impl IndexState {
    /// An index built now from the configuration with `config_hash`.
    #[must_use]
    pub fn built_now(config_hash: String, size_bytes: Option<u64>) -> Self {
        Self {
            config_hash,
            size_bytes,
            built_at: Utc::now(),
        }
    }
}

/// The indexes a segment has, one slot per kind.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentIndexes {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub star_tree: Option<IndexState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inverted: Option<IndexState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range: Option<IndexState>,
}

impl SegmentIndexes {
    #[must_use]
    pub const fn get(&self, kind: IndexKind) -> Option<&IndexState> {
        match kind {
            IndexKind::StarTree => self.star_tree.as_ref(),
            IndexKind::Inverted => self.inverted.as_ref(),
            IndexKind::Range => self.range.as_ref(),
        }
    }

    /// The config hash `kind` was built from, if it is built.
    #[must_use]
    pub fn config_hash(&self, kind: IndexKind) -> Option<&str> {
        self.get(kind).map(|state| state.config_hash.as_str())
    }

    pub fn set(&mut self, kind: IndexKind, state: Option<IndexState>) {
        match kind {
            IndexKind::StarTree => self.star_tree = state,
            IndexKind::Inverted => self.inverted = state,
            IndexKind::Range => self.range = state,
        }
    }
}

/// The content of `indexes.json`: the data file the indexes belong to, and them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexRecord {
    /// Location of the committed data file the indexes were built over.
    pub parquet_location: String,
    /// Row count of that file.
    pub row_count: usize,
    #[serde(flatten)]
    pub indexes: SegmentIndexes,
}

impl IndexRecord {
    /// Write the record into `segment_dir` atomically: a reader sees the old file
    /// or the new one, never part of one.
    ///
    /// # Errors
    /// The file cannot be written or synced.
    pub fn write(&self, segment_dir: &Path) -> Result<()> {
        let path = segment_dir.join(INDEXES_FILENAME);
        let temp = segment_dir.join(format!("{INDEXES_FILENAME}.tmp"));
        let bytes = serde_json::to_vec_pretty(self).context("serialize segment index record")?;
        std::fs::write(&temp, bytes)
            .with_context(|| format!("failed to write {}", temp.display()))?;
        std::fs::File::open(&temp)
            .and_then(|file| file.sync_all())
            .with_context(|| format!("failed to sync {}", temp.display()))?;
        std::fs::rename(&temp, &path)
            .with_context(|| format!("failed to publish {}", path.display()))?;
        std::fs::File::open(segment_dir)
            .and_then(|directory| directory.sync_all())
            .with_context(|| format!("failed to sync {}", segment_dir.display()))
    }

    /// Read the record of `segment_dir`; `None` when there is none.
    ///
    /// A record that cannot be parsed is as good as none: it is a cache, so the
    /// segment's indexes are rebuilt.
    ///
    /// # Errors
    /// The file exists but cannot be read.
    pub fn read(segment_dir: &Path) -> Result<Option<Self>> {
        let path = segment_dir.join(INDEXES_FILENAME);
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => {
                return Err(error).with_context(|| format!("failed to read {}", path.display()));
            }
        };
        Ok(serde_json::from_slice(&bytes).ok())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record() -> IndexRecord {
        IndexRecord {
            parquet_location: "file:///w/data.parquet".to_owned(),
            row_count: 7,
            indexes: SegmentIndexes {
                star_tree: Some(IndexState::built_now("abc".to_owned(), Some(42))),
                inverted: Some(IndexState::built_now("def".to_owned(), None)),
                range: None,
            },
        }
    }

    #[test]
    fn a_record_round_trips_through_its_file() {
        let directory = tempfile::tempdir().unwrap();
        let written = record();
        written.write(directory.path()).unwrap();
        assert_eq!(IndexRecord::read(directory.path()).unwrap(), Some(written));
        assert!(
            !directory
                .path()
                .join(format!("{INDEXES_FILENAME}.tmp"))
                .exists(),
            "the temporary file is renamed away"
        );
    }

    #[test]
    fn a_missing_or_unparseable_record_reads_as_none() {
        let directory = tempfile::tempdir().unwrap();
        assert_eq!(IndexRecord::read(directory.path()).unwrap(), None);
        std::fs::write(directory.path().join(INDEXES_FILENAME), b"{not json").unwrap();
        assert_eq!(IndexRecord::read(directory.path()).unwrap(), None);
    }

    #[test]
    fn set_and_get_address_one_kind_each() {
        let mut indexes = SegmentIndexes::default();
        indexes.set(
            IndexKind::Range,
            Some(IndexState::built_now("r".to_owned(), None)),
        );
        assert_eq!(indexes.config_hash(IndexKind::Range), Some("r"));
        assert_eq!(indexes.config_hash(IndexKind::StarTree), None);
        indexes.set(IndexKind::Range, None);
        assert_eq!(indexes, SegmentIndexes::default());
    }
}
