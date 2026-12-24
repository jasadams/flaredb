//! What the sidecar indexes of one segment were built from.
//!
//! The index files live in the segment's directory, `tables/{table}/{segment}/`,
//! and so does the one small file that records them: `indexes.json`. It names the
//! Iceberg data file the indexes were built over and, per index kind, the config
//! hash, size, build time, generation and file names. It is a cache of the index
//! files beside it, not a catalog: when it is missing or does not describe the
//! committed file, the segment's indexes are rebuilt from Iceberg data.
//!
//! A rebuild never overwrites an index file. It writes the next generation under
//! a new name (`startree.{generation}.idx`, `inverted.{generation}.idx`,
//! `range_{column}.{generation}.idx`) and records it here after the new file is
//! durable. A query that resolved the previous generation keeps reading it; the
//! superseded files are deleted at startup, when no query can be running.

use std::collections::HashSet;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// File name of the index record inside a segment directory.
pub const INDEXES_FILENAME: &str = "indexes.json";

/// The current `indexes.json` format.
///
/// A record with an older version has no usable generation/file names; it is
/// rebuilt under new names. A record whose version is unknown is treated like
/// an unreadable one.
pub const INDEX_RECORD_VERSION: u32 = 2;

/// A kind of sidecar index file a segment can carry and whose build state is
/// recorded in `indexes.json`.
///
/// Not [`crate::index_catalog::IndexKind`]: that names every artifact kind the
/// index catalog binds to a data file, bloom filters included, and bloom filters
/// live inside the Parquet file and have no build state of their own to record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SidecarKind {
    StarTree,
    Inverted,
    Range,
}

impl SidecarKind {
    /// The generation-independent part of this kind's file name (including the
    /// column for a range index, which keeps one file per column).
    fn file_prefix(self, column: Option<&str>) -> String {
        match self {
            Self::StarTree => "startree".to_owned(),
            Self::Inverted => "inverted".to_owned(),
            Self::Range => format!("range_{}", column.unwrap_or_default()),
        }
    }

    /// The index-file name of one generation of this kind.
    ///
    /// `generation` starts at one for a segment's first build and increases by
    /// one for every rebuild, so a rebuild never reuses a published name.
    #[must_use]
    pub fn file_name(self, column: Option<&str>, generation: u64) -> String {
        format!("{}.{generation}.idx", self.file_prefix(column))
    }

    /// The index-file names of one generation covering `columns` (one per column
    /// for a range index; `columns` is ignored for the other kinds).
    #[must_use]
    pub fn file_names(self, columns: &[String], generation: u64) -> Vec<String> {
        match self {
            Self::StarTree | Self::Inverted => vec![self.file_name(None, generation)],
            Self::Range => columns
                .iter()
                .map(|column| self.file_name(Some(column), generation))
                .collect(),
        }
    }
}

/// The highest generation ever recorded per index kind.
///
/// [`SegmentIndexes::set`] raises it for every built state (the seal included),
/// and it survives clearing a kind, so a delete followed by a build never
/// reuses a file name. The indexer also advances it before a rebuild promotes
/// its files: a crash after the rename has already consumed the number.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct GenerationHighWater {
    #[serde(default)]
    pub star_tree: u64,
    #[serde(default)]
    pub inverted: u64,
    #[serde(default)]
    pub range: u64,
}

impl GenerationHighWater {
    #[must_use]
    pub const fn get(&self, kind: SidecarKind) -> u64 {
        match kind {
            SidecarKind::StarTree => self.star_tree,
            SidecarKind::Inverted => self.inverted,
            SidecarKind::Range => self.range,
        }
    }

    /// Record `generation` as consumed. Never moves the mark backwards.
    pub fn advance(&mut self, kind: SidecarKind, generation: u64) {
        let slot = match kind {
            SidecarKind::StarTree => &mut self.star_tree,
            SidecarKind::Inverted => &mut self.inverted,
            SidecarKind::Range => &mut self.range,
        };
        *slot = (*slot).max(generation);
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.star_tree == 0 && self.inverted == 0 && self.range == 0
    }
}

/// One built index: the config it was built from, when, and which files it wrote.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct IndexState {
    /// Hash of the table configuration the index was built from; a different
    /// configuration hash means the index must be rebuilt.
    pub config_hash: String,
    /// Size of the index file, where one file holds the index.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    pub built_at: DateTime<Utc>,
    /// The build generation. Every file name carries it, so a rebuild publishes
    /// new names instead of replacing the bytes a reader may have resolved.
    #[serde(default)]
    pub generation: u64,
    /// The index files this generation wrote, relative to the segment directory.
    #[serde(default)]
    pub files: Vec<String>,
}

impl IndexState {
    /// An index built now from the configuration with `config_hash`.
    #[must_use]
    pub fn built_now(
        config_hash: String,
        size_bytes: Option<u64>,
        generation: u64,
        files: Vec<String>,
    ) -> Self {
        Self {
            config_hash,
            size_bytes,
            built_at: Utc::now(),
            generation,
            files,
        }
    }

    /// Whether every file this state names still exists in `segment_dir`.
    #[must_use]
    pub fn files_exist(&self, segment_dir: &Path) -> bool {
        self.files
            .iter()
            .all(|file| segment_dir.join(file).is_file())
    }
}

/// The indexes a segment has, one slot per kind.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SegmentIndexes {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub star_tree: Option<IndexState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inverted: Option<IndexState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range: Option<IndexState>,
    /// Consumed generation numbers, kept after a kind is cleared.
    #[serde(default, skip_serializing_if = "GenerationHighWater::is_empty")]
    pub high_water: GenerationHighWater,
}

impl SegmentIndexes {
    #[must_use]
    pub const fn get(&self, kind: SidecarKind) -> Option<&IndexState> {
        match kind {
            SidecarKind::StarTree => self.star_tree.as_ref(),
            SidecarKind::Inverted => self.inverted.as_ref(),
            SidecarKind::Range => self.range.as_ref(),
        }
    }

    /// The config hash `kind` was built from, if it is built.
    #[must_use]
    pub fn config_hash(&self, kind: SidecarKind) -> Option<&str> {
        self.get(kind).map(|state| state.config_hash.as_str())
    }

    /// Record the current state of `kind`. Recording a built state also raises
    /// the kind's high-water mark, so every writer (the seal included) consumes
    /// the generation it just published.
    pub fn set(&mut self, kind: SidecarKind, state: Option<IndexState>) {
        if let Some(state) = &state {
            self.high_water.advance(kind, state.generation);
        }
        match kind {
            SidecarKind::StarTree => self.star_tree = state,
            SidecarKind::Inverted => self.inverted = state,
            SidecarKind::Range => self.range = state,
        }
    }

    /// Record `generation` as consumed for `kind`, independently of whether the
    /// kind currently records a built index.
    pub fn advance_generation(&mut self, kind: SidecarKind, generation: u64) {
        self.high_water.advance(kind, generation);
    }

    /// Every index file this record references.
    #[must_use]
    pub fn referenced_files(&self) -> HashSet<&str> {
        self.star_tree
            .iter()
            .chain(self.inverted.iter())
            .chain(self.range.iter())
            .flat_map(|state| state.files.iter().map(String::as_str))
            .collect()
    }
}

/// One recorded sidecar file of a segment, or `None` when `indexes` does not
/// record `kind`.
#[must_use]
pub fn recorded_sidecar(
    segment_dir: &Path,
    indexes: &SegmentIndexes,
    kind: SidecarKind,
    column: Option<&str>,
) -> Option<std::path::PathBuf> {
    let state = indexes.get(kind)?;
    let filename = kind.file_name(column, state.generation);
    state
        .files
        .iter()
        .find(|file| *file == &filename)
        .map(|file| segment_dir.join(file))
}

/// An index build that failed because of the values in the data. The data file
/// never changes, so building it again would fail the same way.
#[derive(Debug)]
pub struct UnindexableData(pub String);

impl std::fmt::Display for UnindexableData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for UnindexableData {}

/// A generation higher than any this process has handed out.
///
/// An index file's name carries its generation, so no two files built by one
/// server share a path, even in a table that was dropped and created again
/// with the same segment ids. A query still holding the dropped table's
/// segment can then never open the new table's index. Microseconds since the
/// epoch are a whole number that JSON keeps exactly.
#[must_use]
pub fn fresh_generation() -> u64 {
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|since| u64::try_from(since.as_micros()).ok())
        .unwrap_or_default();
    let following = |last: u64| now.max(last.saturating_add(1));
    following(
        LAST.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |last| {
            Some(following(last))
        })
        // The update never declines, so both arms hold the previous value.
        .unwrap_or_else(|last| last),
    )
}

/// The next generation for `kind` in `segment_dir`.
///
/// It is a [`fresh_generation`] that is also higher than the recorded high-water
/// mark, the kind's current generation and any file left by a crashed build, so a
/// rebuild never chooses a name that was already consumed (even one whose files
/// were removed by a startup sweep).
///
/// # Errors
/// The segment directory exists and cannot be listed, or a generation in it is
/// the highest there can be.
pub fn next_generation(
    segment_dir: &Path,
    kind: SidecarKind,
    indexes: &SegmentIndexes,
) -> Result<u64> {
    let mut highest = indexes.high_water.get(kind);
    if let Some(state) = indexes.get(kind) {
        highest = highest.max(state.generation);
    }
    let entries = match std::fs::read_dir(segment_dir) {
        Ok(entries) => entries,
        // A seal could not create it: no file of any generation is there.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return following(highest),
        Err(error) => {
            return Err(error)
                .with_context(|| format!("list segment sidecars in {}", segment_dir.display()));
        }
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(generation) = generation_of(kind, name) else {
            continue;
        };
        highest = highest.max(generation);
    }
    following(highest)
}

fn following(highest: u64) -> Result<u64> {
    let next = highest
        .checked_add(1)
        .context("the segment's index generations are exhausted")?;
    Ok(next.max(fresh_generation()))
}

/// Parse the generation of a sidecar file name of `kind`, if it names one.
fn generation_of(kind: SidecarKind, name: &str) -> Option<u64> {
    let stem = name.strip_suffix(".idx")?;
    let prefix = match kind {
        SidecarKind::StarTree => "startree.",
        SidecarKind::Inverted => "inverted.",
        // Any `range_{column}.` belongs to the kind; the column is not needed.
        SidecarKind::Range if stem.starts_with("range_") => stem,
        SidecarKind::Range => return None,
    };
    let digits = match kind {
        SidecarKind::Range => stem.rsplit_once('.')?.1,
        SidecarKind::StarTree | SidecarKind::Inverted => stem.strip_prefix(prefix)?,
    };
    digits.parse::<u64>().ok()
}

/// Delete the index files in `segment_dir` that `indexes` does not reference.
///
/// This is the startup sweep: a segment's superseded generations (and partial
/// files left by a crashed seal) are removed once no query can still be reading
/// them. Only files whose names are index sidecars are touched; the committed
/// data file and everything outside the segment directory are never removed.
///
/// # Errors
/// A listed entry cannot be read or an unreferenced index file cannot be removed.
pub fn remove_unreferenced_index_files(segment_dir: &Path, indexes: &SegmentIndexes) -> Result<()> {
    let referenced = indexes.referenced_files();
    let entries = match std::fs::read_dir(segment_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(error)
                .with_context(|| format!("list segment sidecars in {}", segment_dir.display()));
        }
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if !is_index_file_name(name) || referenced.contains(name) {
            continue;
        }
        let path = entry.path();
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("remove superseded index file {}", path.display()));
            }
        }
    }
    Ok(())
}

/// Whether `name` is an index sidecar (a complete file or a staging leftover).
fn is_index_file_name(name: &str) -> bool {
    let complete = name.strip_suffix(".tmp").unwrap_or(name);
    Path::new(complete)
        .extension()
        .is_some_and(|extension| extension == "idx")
}

/// The content of `indexes.json`: the data file the indexes belong to, and them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexRecord {
    /// The record format this file was written with
    /// ([`INDEX_RECORD_VERSION`]). An older value is a cache miss that is
    /// rebuilt under new generation names; it is never read as if current.
    #[serde(default)]
    pub version: u32,
    /// Location of the committed data file the indexes were built over.
    pub parquet_location: String,
    /// Row count of that file.
    pub row_count: usize,
    /// The Iceberg UUID of the table generation that wrote this record. Startup
    /// deletes a table directory whose records name a generation other than the
    /// current table's, so a reused name never inherits dropped sidecars.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table_uuid: Option<String>,
    #[serde(flatten)]
    pub indexes: SegmentIndexes,
}

/// What `segment_dir/indexes.json` holds. Missing and corrupt records keep the
/// caller's historical behaviour; a record written by an older server is a
/// rebuild under new generation names (no migration).
#[derive(Debug)]
pub enum IndexRecordState {
    /// No `indexes.json` at all.
    Missing,
    /// A record of the current format.
    Current(IndexRecord),
    /// Parsable, but written before the current format.
    Legacy(IndexRecord),
    /// The file exists but cannot be parsed, or names an unknown format.
    Unreadable,
}

impl IndexRecord {
    /// Write the record into `segment_dir` atomically: a reader sees the old file
    /// or the new one, never part of one.
    ///
    /// # Errors
    /// The file cannot be written or synced.
    pub fn write(&self, segment_dir: &Path) -> Result<()> {
        let path = segment_dir.join(INDEXES_FILENAME);
        let bytes = serde_json::to_vec_pretty(self).context("serialize segment index record")?;
        crate::durable_file::write_file_atomically(&path, &bytes)
            .with_context(|| format!("failed to write {}", path.display()))
    }

    /// Classify the record of `segment_dir`, distinguishing a pre-current-format
    /// record from an unreadable one. Recovery treats them differently: the old
    /// version is rebuilt under new generation names, while a corrupt record
    /// keeps the pre-FLA-242 behaviour.
    ///
    /// # Errors
    /// The file exists but cannot be read.
    pub fn read_state(segment_dir: &Path) -> Result<IndexRecordState> {
        let path = segment_dir.join(INDEXES_FILENAME);
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(IndexRecordState::Missing);
            }
            Err(error) => {
                return Err(error).with_context(|| format!("failed to read {}", path.display()));
            }
        };
        let Ok(record) = serde_json::from_slice::<Self>(&bytes) else {
            return Ok(IndexRecordState::Unreadable);
        };
        Ok(match record.version.cmp(&INDEX_RECORD_VERSION) {
            std::cmp::Ordering::Equal => IndexRecordState::Current(record),
            std::cmp::Ordering::Less => IndexRecordState::Legacy(record),
            std::cmp::Ordering::Greater => IndexRecordState::Unreadable,
        })
    }

    /// Read a current record of `segment_dir`; `None` when there is none or it
    /// is legacy/unreadable. Use [`Self::read_state`] where the difference
    /// matters.
    ///
    /// # Errors
    /// The file exists but cannot be read.
    pub fn read(segment_dir: &Path) -> Result<Option<Self>> {
        Ok(match Self::read_state(segment_dir)? {
            IndexRecordState::Current(record) => Some(record),
            IndexRecordState::Missing
            | IndexRecordState::Legacy(_)
            | IndexRecordState::Unreadable => None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record() -> IndexRecord {
        IndexRecord {
            version: INDEX_RECORD_VERSION,
            parquet_location: "file:///w/data.parquet".to_owned(),
            row_count: 7,
            table_uuid: Some("table-generation".to_owned()),
            indexes: SegmentIndexes {
                star_tree: Some(IndexState::built_now(
                    "abc".to_owned(),
                    Some(42),
                    1,
                    vec![SidecarKind::StarTree.file_name(None, 1)],
                )),
                inverted: Some(IndexState::built_now(
                    "def".to_owned(),
                    None,
                    1,
                    vec![SidecarKind::Inverted.file_name(None, 1)],
                )),
                range: None,
                high_water: GenerationHighWater::default(),
            },
        }
    }

    #[test]
    fn a_record_round_trips_through_its_file() {
        let directory = tempfile::tempdir().unwrap();
        let written = record();
        written.write(directory.path()).unwrap();
        assert_eq!(IndexRecord::read(directory.path()).unwrap(), Some(written));
        let files: Vec<_> = std::fs::read_dir(directory.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(
            files,
            [INDEXES_FILENAME],
            "no temporary file is left behind"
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
    fn a_record_of_an_older_version_is_legacy_not_current() {
        let directory = tempfile::tempdir().unwrap();
        // The shape an older server wrote: version 1, no generation, no files.
        let old = serde_json::json!({
            "version": 1,
            "parquet_location": "file:///w/data.parquet",
            "row_count": 7,
            "star_tree": {
                "config_hash": "abc",
                "size_bytes": 42,
                "built_at": "2026-12-01T00:00:00Z"
            }
        });
        std::fs::write(
            directory.path().join(INDEXES_FILENAME),
            serde_json::to_vec(&old).unwrap(),
        )
        .unwrap();
        assert!(
            matches!(
                IndexRecord::read_state(directory.path()).unwrap(),
                IndexRecordState::Legacy(_)
            ),
            "an older-version record is a rebuild, not a current record"
        );
        assert_eq!(
            IndexRecord::read(directory.path()).unwrap(),
            None,
            "a pre-generation record is a cache miss, not a migration"
        );
    }

    #[test]
    fn a_corrupt_or_unknown_version_record_is_unreadable() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join(INDEXES_FILENAME), b"{not json").unwrap();
        assert!(matches!(
            IndexRecord::read_state(directory.path()).unwrap(),
            IndexRecordState::Unreadable
        ));
        std::fs::write(
            directory.path().join(INDEXES_FILENAME),
            serde_json::to_vec(&serde_json::json!({
                "version": INDEX_RECORD_VERSION + 1,
                "parquet_location": "file:///w/data.parquet",
                "row_count": 1,
            }))
            .unwrap(),
        )
        .unwrap();
        assert!(matches!(
            IndexRecord::read_state(directory.path()).unwrap(),
            IndexRecordState::Unreadable
        ));
    }

    #[test]
    fn set_and_get_address_one_kind_each() {
        let mut indexes = SegmentIndexes::default();
        indexes.set(
            SidecarKind::Range,
            Some(IndexState::built_now(
                "r".to_owned(),
                None,
                1,
                SidecarKind::Range.file_names(&["a".to_owned(), "b".to_owned()], 1),
            )),
        );
        assert_eq!(indexes.config_hash(SidecarKind::Range), Some("r"));
        assert_eq!(indexes.config_hash(SidecarKind::StarTree), None);
        assert_eq!(indexes.high_water.get(SidecarKind::Range), 1);
        indexes.set(SidecarKind::Range, None);
        assert_eq!(
            indexes,
            SegmentIndexes {
                high_water: crate::index_state::GenerationHighWater {
                    range: 1,
                    ..Default::default()
                },
                ..Default::default()
            }
        );
    }

    #[test]
    fn sidecar_file_names_carry_the_generation() {
        assert_eq!(SidecarKind::StarTree.file_name(None, 1), "startree.1.idx");
        assert_eq!(SidecarKind::Inverted.file_name(None, 7), "inverted.7.idx");
        assert_eq!(
            SidecarKind::Range.file_name(Some("city"), 3),
            "range_city.3.idx"
        );
        assert_eq!(
            SidecarKind::Range.file_names(&["a".to_owned()], 2),
            ["range_a.2.idx"]
        );
    }

    #[test]
    fn next_generation_counts_the_record_and_files_left_by_a_crash() {
        let directory = tempfile::tempdir().unwrap();
        let mut indexes = SegmentIndexes {
            star_tree: Some(IndexState::built_now(
                "h".to_owned(),
                None,
                3,
                vec![SidecarKind::StarTree.file_name(None, 3)],
            )),
            ..Default::default()
        };
        std::fs::write(
            directory
                .path()
                .join(SidecarKind::StarTree.file_name(None, 5)),
            b"partial",
        )
        .unwrap();
        assert!(
            next_generation(directory.path(), SidecarKind::StarTree, &indexes).unwrap() > 5,
            "an unreferenced file still occupies its generation"
        );
        assert!(
            next_generation(directory.path(), SidecarKind::StarTree, &indexes).unwrap() > 5,
            "a stale file is never overwritten"
        );
        let first = next_generation(directory.path(), SidecarKind::Inverted, &indexes).unwrap();
        assert!(
            next_generation(directory.path(), SidecarKind::Inverted, &indexes).unwrap() > first,
            "no two builds share a generation, whatever their segments hold"
        );

        // (a) Clearing a kind keeps its consumed generation.
        indexes.set(SidecarKind::StarTree, None);
        indexes.advance_generation(SidecarKind::StarTree, 5);
        assert!(
            next_generation(directory.path(), SidecarKind::StarTree, &indexes).unwrap() > 5,
            "a delete followed by a build never reuses a generation"
        );
    }

    #[test]
    fn a_crash_after_rename_still_consumes_the_generation_after_the_sweep() {
        // (b) The high-water mark was advanced and the renamed file was then
        // removed by a startup sweep; the record still names generation 2.
        let directory = tempfile::tempdir().unwrap();
        let mut indexes = SegmentIndexes {
            star_tree: Some(IndexState::built_now(
                "h".to_owned(),
                None,
                2,
                vec![SidecarKind::StarTree.file_name(None, 2)],
            )),
            ..Default::default()
        };
        indexes.advance_generation(SidecarKind::StarTree, 3);
        assert!(
            !directory
                .path()
                .join(SidecarKind::StarTree.file_name(None, 3))
                .exists(),
            "the crashed build's file is gone after the sweep"
        );
        assert!(
            next_generation(directory.path(), SidecarKind::StarTree, &indexes).unwrap() > 3,
            "the consumed number is not reused after its file is swept"
        );
    }

    #[test]
    fn startup_sweep_removes_only_unreferenced_index_files() {
        let directory = tempfile::tempdir().unwrap();
        let current = SidecarKind::StarTree.file_name(None, 2);
        let superseded = SidecarKind::StarTree.file_name(None, 1);
        let staged = format!("{}.tmp", SidecarKind::Inverted.file_name(None, 2));
        let indexes = SegmentIndexes {
            star_tree: Some(IndexState::built_now(
                "h".to_owned(),
                None,
                2,
                vec![current.clone()],
            )),
            ..Default::default()
        };
        for name in [&current, &superseded, &staged, "data.parquet"] {
            std::fs::write(directory.path().join(name), b"x").unwrap();
        }
        std::fs::write(directory.path().join("notes.txt"), b"x").unwrap();

        remove_unreferenced_index_files(directory.path(), &indexes).unwrap();

        let remaining: Vec<String> = std::fs::read_dir(directory.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert!(
            remaining.contains(&current),
            "the current index file is kept: {remaining:?}"
        );
        assert!(
            remaining.contains(&"data.parquet".to_owned()),
            "the committed data file is never deleted: {remaining:?}"
        );
        assert!(
            remaining.contains(&"notes.txt".to_owned()),
            "only index files are swept: {remaining:?}"
        );
        assert!(
            !remaining.contains(&superseded),
            "a superseded generation is removed: {remaining:?}"
        );
        assert!(
            !remaining.contains(&staged),
            "a staging leftover is removed: {remaining:?}"
        );
    }
}
