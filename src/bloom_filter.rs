use std::collections::{HashMap, HashSet};
use std::path::Path;

use anyhow::{Context, Result};
use datafusion::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use datafusion::parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use datafusion::parquet::bloom_filter::Sbbf;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
use std::sync::Arc;

use crate::index_cache::CacheableIndex;
use crate::object_storage::{self, ObjectStorageConfig};
use crate::parquet_object_reader::ObjectStoreParquetReader;

// ---------------------------------------------------------------------------
// BloomFilterSet — cached bloom filter data for a single segment
// ---------------------------------------------------------------------------

/// Pre-loaded bloom filters for a single Parquet segment file.
///
/// Holds one `Sbbf` per (column, row-group) pair so that segment pruning can
/// be answered from memory without re-opening the Parquet file on every query.
/// Loaded lazily on first query and cached via [`IndexLruCache`].
///
/// Manual `Debug` implementation because `Sbbf` does not implement `Debug`.
pub struct BloomFilterSet {
    /// `column_name` → Vec of `Sbbf` (one per row group)
    columns: HashMap<String, Vec<Sbbf>>,
    byte_size: usize,
}

impl std::fmt::Debug for BloomFilterSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BloomFilterSet")
            .field("columns", &self.columns.keys().collect::<Vec<_>>())
            .field("byte_size", &self.byte_size)
            .finish()
    }
}

impl BloomFilterSet {
    /// Check if a value is definitely absent from ALL row groups for a column.
    ///
    /// Returns `true` only when every row group's bloom filter reports the
    /// value as absent. If the column has no bloom filters (not configured or
    /// not present in the file), returns `false` — the safe default that
    /// prevents incorrect pruning.
    #[must_use]
    pub fn is_absent(&self, column: &str, value: &[u8]) -> bool {
        let Some(sbbfs) = self.columns.get(column) else {
            return false;
        };

        if sbbfs.is_empty() {
            return false;
        }

        // Every row group must report "definitely not present" for the value.
        sbbfs.iter().all(|sbbf| !sbbf.check(value))
    }

    /// Check multiple conjunctive equality predicates against the cached bloom
    /// filters.
    ///
    /// **Precondition:** all predicates are AND-connected (i.e., a row must
    /// satisfy every predicate to match). This is the case for predicates
    /// extracted from `DataFusion`'s `AND`-connected filter tree.
    ///
    /// Returns `true` if ANY predicate's value is definitely absent from all
    /// row groups — meaning the segment can be pruned because at least one
    /// required equality condition can never be satisfied.
    #[must_use]
    pub fn should_prune(&self, predicates: &[(String, String)]) -> bool {
        predicates
            .iter()
            .any(|(col, val)| self.is_absent(col, val.as_bytes()))
    }

    /// Load bloom filters for an S3-backed segment by range-reading ONLY the
    /// bloom regions from object storage — never the whole Parquet file
    /// (FLA-128).
    ///
    /// Local segments load their bloom filters from the on-disk `data.parquet`
    /// via [`CacheableIndex::load_from_path`]. Split-storage segments have no
    /// local Parquet, so this fetches each `(row-group, column)` chunk's bloom
    /// bytes directly from object storage using the column chunk's
    /// `bloom_filter_offset`/`length` recorded in the footer.
    ///
    /// The already-cached footer `metadata` is reused (via
    /// [`ArrowReaderMetadata::try_new`]) so this never re-reads the footer. The
    /// underlying async reader issues bounded ranged `get`s for exactly the
    /// bloom header + bitset of each requested column chunk — the rest of the
    /// Parquet is never transferred.
    ///
    /// Mirrors the poisoned-column semantics of [`CacheableIndex::load_from_path`]:
    /// a column whose bloom filter is unreadable in ANY row group is dropped
    /// entirely, so `is_absent` can never claim "absent from all row groups"
    /// when some row group's filter was missing.
    pub async fn load_from_object_store(
        config: &ObjectStorageConfig,
        url: &str,
        metadata: Arc<ParquetMetaData>,
    ) -> Result<Self> {
        let store = object_storage::build_object_store(config)?;
        let key = object_storage::key_from_s3_url(url, &config.bucket)
            .with_context(|| format!("malformed S3 parquet_location URL: {url}"))?;
        let obj_path = object_store::path::Path::from(key);

        // Reuse the cached footer so the builder issues NO footer read. The
        // reader only ever services the ranged bloom-region gets below.
        let reader = ObjectStoreParquetReader::new(store, obj_path);
        let arrow_meta = ArrowReaderMetadata::try_new(metadata, ArrowReaderOptions::new())
            .with_context(|| format!("failed to wrap Parquet metadata for {url}"))?;
        let mut builder = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, arrow_meta);

        let num_row_groups = builder.metadata().num_row_groups();

        let mut columns: HashMap<String, Vec<Sbbf>> = HashMap::new();
        let mut byte_size: usize = 0;
        let mut poisoned_columns: HashSet<String> = HashSet::new();

        for rg_idx in 0..num_row_groups {
            // Column count is stable across row groups for an immutable file,
            // but re-read it per row group to stay correct against any future
            // schema-evolved file rather than assuming row group 0's count.
            let num_columns = builder.metadata().row_group(rg_idx).num_columns();
            for col_idx in 0..num_columns {
                let col_name = builder
                    .metadata()
                    .row_group(rg_idx)
                    .column(col_idx)
                    .column_descr()
                    .name()
                    .to_owned();

                match builder
                    .get_row_group_column_bloom_filter(rg_idx, col_idx)
                    .await
                {
                    Ok(Some(sbbf)) => {
                        byte_size += sbbf.num_blocks() * 32;
                        columns.entry(col_name).or_default().push(sbbf);
                    }
                    Ok(None) => {
                        // No bloom filter for this column in this row group.
                    }
                    Err(e) => {
                        tracing::debug!(
                            "bloom filter: error reading remote filter for column '{col_name}' in {url} row group {rg_idx}: {e}"
                        );
                        poisoned_columns.insert(col_name);
                    }
                }
            }
        }

        for col in &poisoned_columns {
            if let Some(removed) = columns.remove(col) {
                for sbbf in &removed {
                    byte_size -= sbbf.num_blocks() * 32;
                }
            }
        }

        Ok(Self { columns, byte_size })
    }
}

impl CacheableIndex for BloomFilterSet {
    fn load_from_path(path: &Path) -> Result<Self> {
        let file = std::fs::File::open(path).with_context(|| {
            format!(
                "failed to open Parquet file for bloom filters: {}",
                path.display()
            )
        })?;

        let reader = SerializedFileReader::new(file).with_context(|| {
            format!(
                "failed to read Parquet metadata for bloom filters: {}",
                path.display()
            )
        })?;

        let metadata = reader.metadata();
        let num_row_groups = metadata.num_row_groups();

        let bloom_file = std::fs::File::open(path).with_context(|| {
            format!(
                "failed to open Parquet file for bloom reads: {}",
                path.display()
            )
        })?;

        let mut columns: HashMap<String, Vec<Sbbf>> = HashMap::new();
        let mut byte_size: usize = 0;
        // Track columns with read errors — these must be excluded entirely
        // to prevent `is_absent` from claiming "absent from all row groups"
        // when some row groups were simply unreadable.
        let mut poisoned_columns: HashSet<String> = HashSet::new();

        for rg_idx in 0..num_row_groups {
            let rg_meta = metadata.row_group(rg_idx);

            for col_idx in 0..rg_meta.num_columns() {
                let col_meta = rg_meta.column(col_idx);
                let col_name = col_meta.column_descr().name().to_owned();

                match Sbbf::read_from_column_chunk(col_meta, &bloom_file) {
                    Ok(Some(sbbf)) => {
                        byte_size += sbbf.num_blocks() * 32;
                        columns.entry(col_name).or_default().push(sbbf);
                    }
                    Ok(None) => {
                        // No bloom filter for this column in this row group — skip.
                    }
                    Err(e) => {
                        tracing::debug!(
                            "bloom filter: error reading filter for column '{}' in {} row group {rg_idx}: {e}",
                            col_name,
                            path.display()
                        );
                        poisoned_columns.insert(col_name);
                    }
                }
            }
        }

        // Remove columns with incomplete coverage. If any row group's
        // bloom filter was unreadable, we cannot safely claim a value is
        // absent for that column — the missing row group might contain it.
        for col in &poisoned_columns {
            if let Some(removed) = columns.remove(col) {
                for sbbf in &removed {
                    byte_size -= sbbf.num_blocks() * 32;
                }
            }
        }

        Ok(Self { columns, byte_size })
    }

    fn estimated_byte_size(&self) -> usize {
        self.byte_size
    }

    fn cache_name() -> &'static str {
        "bloom-filter"
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use tempfile::TempDir;

    use super::*;
    use crate::catalog::BloomFilterColumnConfig;
    use crate::index_cache::{BloomFilterCache, CacheableIndex};
    use crate::segment::write_segment;

    /// Create a CSV with bloom-filter-eligible string columns and write a
    /// segment that has bloom filters enabled. Returns (tmp_dir, parquet_path).
    async fn setup_segment_with_bloom() -> (TempDir, PathBuf) {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = csv_dir.join("events.csv");
        std::fs::write(
            &csv_path,
            "city,country,population\n\
             NYC,US,8000000\n\
             LA,US,4000000\n\
             Berlin,DE,3700000\n\
             Tokyo,JP,14000000\n",
        )
        .expect("write CSV");

        let bloom_configs = vec![
            BloomFilterColumnConfig {
                column: "city".to_owned(),
                fpp: 0.01,
                ndv: None,
            },
            BloomFilterColumnConfig {
                column: "country".to_owned(),
                fpp: 0.01,
                ndv: None,
            },
        ];
        let (_schema, seg_meta) = write_segment(
            &csv_path,
            "events",
            &data_dir,
            None,
            None,
            Some(&bloom_configs),
            None,
            None,
            None,
        )
        .await
        .expect("write_segment with bloom filters should succeed");

        let segment_dir = data_dir.join("tables").join("events").join(&seg_meta.id);
        let parquet_path = segment_dir.join("data.parquet");
        assert!(parquet_path.exists(), "parquet file should exist");

        (tmp, parquet_path)
    }

    #[tokio::test]
    async fn load_bloom_filter_set_from_parquet() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        assert!(
            bfs.estimated_byte_size() > 0,
            "byte size should be non-zero"
        );
        assert!(
            !bfs.columns.is_empty(),
            "should have loaded bloom filters for at least one column"
        );
    }

    #[tokio::test]
    async fn is_absent_detects_missing_value() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        // "Paris" is NOT in the data — bloom filter should report absent.
        assert!(
            bfs.is_absent("city", b"Paris"),
            "Paris should be absent from city column"
        );
    }

    #[tokio::test]
    async fn is_absent_does_not_prune_present_value() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        // "NYC" IS in the data — bloom filter must not report absent.
        assert!(
            !bfs.is_absent("city", b"NYC"),
            "NYC should not be reported absent from city column"
        );
    }

    #[tokio::test]
    async fn is_absent_returns_false_for_unknown_column() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        // A column that doesn't exist or has no bloom filter should return false (safe).
        assert!(
            !bfs.is_absent("nonexistent_column", b"anything"),
            "unknown column should return false (safe, don't prune)"
        );
    }

    #[tokio::test]
    async fn should_prune_with_absent_value() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        let predicates = vec![("city".to_owned(), "Paris".to_owned())];
        assert!(
            bfs.should_prune(&predicates),
            "segment should be prunable when predicate value is absent"
        );
    }

    #[tokio::test]
    async fn should_prune_returns_false_when_value_present() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        let predicates = vec![("city".to_owned(), "NYC".to_owned())];
        assert!(
            !bfs.should_prune(&predicates),
            "segment should NOT be pruned when predicate value is present"
        );
    }

    #[tokio::test]
    async fn should_prune_any_absent_is_enough() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        // NYC is present, but "Paris" is absent — should prune because ANY
        // predicate being absent means the row can never satisfy all conditions.
        let predicates = vec![
            ("city".to_owned(), "NYC".to_owned()),
            ("city".to_owned(), "Paris".to_owned()),
        ];
        assert!(
            bfs.should_prune(&predicates),
            "segment should be pruned if any predicate value is absent"
        );
    }

    #[tokio::test]
    async fn bloom_filter_cache_loads_and_caches() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let cache = BloomFilterCache::new(100 * 1024 * 1024);
        assert_eq!(cache.entry_count(), 0, "cache should start empty");

        let bfs = cache
            .get_or_load(&parquet_path)
            .expect("get_or_load should succeed");

        assert_eq!(cache.entry_count(), 1, "cache should have one entry");
        assert!(
            cache.current_bytes() > 0,
            "cache should track non-zero bytes"
        );

        // Second access should be a cache hit (same Arc).
        let bfs2 = cache
            .get_or_load(&parquet_path)
            .expect("second get_or_load should succeed");
        assert!(
            Arc::ptr_eq(&bfs, &bfs2),
            "second access should return the same Arc (cache hit)"
        );
    }
}
