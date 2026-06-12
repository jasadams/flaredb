// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Per-segment handle for accessing all index types through shared LRU caches.
//!
//! Each `ParquetSegment` owns one `SegmentIndexes` instance. The query path
//! calls accessor methods ([`SegmentIndexes::star_tree`],
//! [`SegmentIndexes::inverted`], [`SegmentIndexes::bloom`]) which delegate to
//! the appropriate shared cache. The segment never opens index files directly
//! — all I/O goes through the caches.

use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};

use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};

use crate::bloom_filter::BloomFilterSet;
use crate::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use crate::inverted_index::InvertedIndex;
use crate::range_bitmap::RangeBitmap;
use crate::star_tree::builder::StarTreeIndex;

// ─── Column statistics types ───────────────────────────────────────────

/// A typed min/max value from Parquet column statistics.
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnStatValue {
    Int64(i64),
    Double(f64),
    Bytes(Vec<u8>),
}

impl PartialOrd for ColumnStatValue {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        match (self, other) {
            (Self::Int64(a), Self::Int64(b)) => a.partial_cmp(b),
            (Self::Double(a), Self::Double(b)) => a.partial_cmp(b),
            (Self::Bytes(a), Self::Bytes(b)) => a.partial_cmp(b),
            _ => None,
        }
    }
}

impl ColumnStatValue {
    pub fn parse_predicate(&self, value: &str) -> Option<Self> {
        match self {
            Self::Int64(_) => value.parse::<i64>().ok().map(Self::Int64),
            Self::Double(_) => value.parse::<f64>().ok().map(Self::Double),
            Self::Bytes(_) => Some(Self::Bytes(value.as_bytes().to_vec())),
        }
    }

    /// Name of the stat's type, for log messages.
    const fn type_name(&self) -> &'static str {
        match self {
            Self::Int64(_) => "Int64",
            Self::Double(_) => "Double",
            Self::Bytes(_) => "Bytes",
        }
    }
}

/// Per-column min/max statistics for a single segment.
#[derive(Debug, Clone)]
pub struct ColumnStats {
    pub min: ColumnStatValue,
    pub max: ColumnStatValue,
}

/// Returns `true` if the column statistics prove that no rows can match the
/// request's predicates (equality and range).
///
/// Shared by [`crate::parquet_segment::ParquetSegment`] (Parquet footer
/// min/max stats) and [`crate::ingestion::mutable_segment::MutableSegment`]
/// (in-memory min/max tracked on append) so both segment types prune with
/// identical semantics.
///
/// Timestamp values on BOTH sides are epoch milliseconds: the optimizer
/// normalizes Timestamp predicate literals to millis
/// (`extract_literal_as_string`) and stats loaders normalize stored
/// Timestamp stats to millis. A predicate value that does not parse as the
/// column's stat type indicates a stats/predicate type mismatch — that is
/// logged loudly (never silently skipped) and the column is not pruned.
pub fn stats_prove_no_match<S: std::hash::BuildHasher>(
    stats: &HashMap<String, ColumnStats, S>,
    request: &crate::segment_query::AggregationRequest,
) -> bool {
    // Equality predicates: value outside [min, max] → prune
    for pred in &request.predicates {
        let Some(col_stats) = stats.get(&pred.column) else {
            continue;
        };
        let Some(pred_val) = col_stats.min.parse_predicate(&pred.value) else {
            tracing::warn!(
                column = %pred.column,
                value = %pred.value,
                stat_type = col_stats.min.type_name(),
                "stats pruning skipped: equality predicate value does not \
                 parse as the column's stat type — stats/predicate mismatch"
            );
            continue;
        };
        if pred_val < col_stats.min || pred_val > col_stats.max {
            return true;
        }
    }

    // Range predicates: no overlap with [min, max] → prune
    for rp in &request.range_predicates {
        let Some(col_stats) = stats.get(&rp.column) else {
            continue;
        };
        // Query's lower bound > segment's max → no overlap
        if let Some(ref lower) = rp.lower {
            if let Some(lower_val) = col_stats.min.parse_predicate(lower) {
                let prune = if rp.lower_inclusive {
                    lower_val > col_stats.max
                } else {
                    lower_val >= col_stats.max
                };
                if prune {
                    return true;
                }
            } else {
                tracing::warn!(
                    column = %rp.column,
                    value = %lower,
                    stat_type = col_stats.min.type_name(),
                    "stats pruning skipped: range lower bound does not parse \
                     as the column's stat type — stats/predicate mismatch"
                );
            }
        }
        // Query's upper bound < segment's min → no overlap
        if let Some(ref upper) = rp.upper {
            if let Some(upper_val) = col_stats.min.parse_predicate(upper) {
                let prune = if rp.upper_inclusive {
                    upper_val < col_stats.min
                } else {
                    upper_val <= col_stats.min
                };
                if prune {
                    return true;
                }
            } else {
                tracing::warn!(
                    column = %rp.column,
                    value = %upper,
                    stat_type = col_stats.min.type_name(),
                    "stats pruning skipped: range upper bound does not parse \
                     as the column's stat type — stats/predicate mismatch"
                );
            }
        }
    }

    false
}

// ─── SegmentIndexes ────────────────────────────────────────────────────

/// Per-segment handle for accessing all index types through shared LRU caches.
///
/// Cache references are `Option` so segments without a particular index type
/// (or running without caches in tests) can express that statically.
pub struct SegmentIndexes {
    segment_dir: PathBuf,
    star_tree_cache: Option<Arc<StarTreeIndexCache>>,
    inverted_cache: Option<Arc<InvertedIndexCache>>,
    bloom_cache: Option<Arc<BloomFilterCache>>,
    range_cache: Option<Arc<RangeIndexCache>>,
    column_stats: Option<HashMap<String, ColumnStats>>,
}

impl SegmentIndexes {
    /// Create a new `SegmentIndexes` for the given segment directory.
    ///
    /// Pass `None` for any cache that the segment does not need (e.g., if the
    /// table has no star-tree config, pass `None` for `star_tree_cache`).
    #[must_use]
    pub const fn new(
        segment_dir: PathBuf,
        star_tree_cache: Option<Arc<StarTreeIndexCache>>,
        inverted_cache: Option<Arc<InvertedIndexCache>>,
        bloom_cache: Option<Arc<BloomFilterCache>>,
        range_cache: Option<Arc<RangeIndexCache>>,
        column_stats: Option<HashMap<String, ColumnStats>>,
    ) -> Self {
        Self {
            segment_dir,
            star_tree_cache,
            inverted_cache,
            bloom_cache,
            range_cache,
            column_stats,
        }
    }

    /// Return the star-tree index for this segment, loading it through the
    /// shared cache on first access.
    ///
    /// Returns `Ok(None)` when:
    /// - No star-tree cache is configured (cache is `None`)
    /// - The star-tree index file does not exist on disk
    ///
    /// The file existence check avoids unnecessary error logging from the cache
    /// when the segment simply does not have a star-tree index.
    pub fn star_tree(&self) -> Result<Option<Arc<StarTreeIndex>>> {
        let Some(cache) = &self.star_tree_cache else {
            return Ok(None);
        };

        let idx_path = self
            .segment_dir
            .join(crate::star_tree::optimizer::STAR_TREE_INDEX_FILENAME);

        if !idx_path.exists() {
            return Ok(None);
        }

        let index = cache
            .get_or_load(&idx_path)
            .context("failed to load star-tree index through cache")?;

        Ok(Some(index))
    }

    /// Return the inverted index for this segment, loading it through the
    /// shared cache on first access.
    ///
    /// Returns `Ok(None)` when no inverted cache is configured or the inverted
    /// index file does not exist on disk.
    pub fn inverted(&self) -> Result<Option<Arc<InvertedIndex>>> {
        let Some(cache) = &self.inverted_cache else {
            return Ok(None);
        };

        let idx_path = self
            .segment_dir
            .join(crate::inverted_index::INVERTED_INDEX_FILENAME);

        if !idx_path.exists() {
            return Ok(None);
        }

        let index = cache
            .get_or_load(&idx_path)
            .context("failed to load inverted index through cache")?;

        Ok(Some(index))
    }

    /// Return the bloom filter set for this segment, loading it through the
    /// shared cache on first access.
    ///
    /// Bloom filters are embedded in the Parquet file metadata, so this checks
    /// for `data.parquet` rather than a separate index file.
    ///
    /// Returns `Ok(None)` when no bloom cache is configured or the Parquet file
    /// does not exist on disk.
    pub fn bloom(&self) -> Result<Option<Arc<BloomFilterSet>>> {
        let Some(cache) = &self.bloom_cache else {
            return Ok(None);
        };

        let parquet_path = self.segment_dir.join("data.parquet");

        if !parquet_path.exists() {
            return Ok(None);
        }

        let filters = cache
            .get_or_load(&parquet_path)
            .context("failed to load bloom filters through cache")?;

        Ok(Some(filters))
    }

    /// Return the range index for a specific column, loading it through the
    /// shared cache on first access.
    ///
    /// Range index files are stored as `range_{column}.idx` in the segment
    /// directory.
    ///
    /// Returns `Ok(None)` when no range cache is configured or the range
    /// index file does not exist on disk.
    pub fn range(&self, column: &str) -> Result<Option<Arc<RangeBitmap>>> {
        let Some(cache) = &self.range_cache else {
            return Ok(None);
        };

        let idx_path = self.segment_dir.join(format!("range_{column}.idx"));

        if !idx_path.exists() {
            return Ok(None);
        }

        let bitmap = cache
            .get_or_load(&idx_path)
            .with_context(|| format!("failed to load range index for column '{column}'"))?;

        Ok(Some(bitmap))
    }

    /// Load per-column min/max statistics from the Parquet file in the given
    /// segment directory.
    ///
    /// Opens `data.parquet`, iterates over all row groups and column chunks,
    /// and merges min/max values across row groups to produce global statistics.
    ///
    /// Returns `None` if the file does not exist or contains no statistics.
    pub fn load_column_stats(segment_dir: &Path) -> Option<HashMap<String, ColumnStats>> {
        let parquet_path = segment_dir.join("data.parquet");
        let file = std::fs::File::open(&parquet_path).ok()?;
        let reader = SerializedFileReader::new(file).ok()?;
        let metadata = reader.metadata();
        let num_row_groups = metadata.num_row_groups();

        if num_row_groups == 0 {
            return None;
        }

        let mut stats_map: HashMap<String, (Option<ColumnStatValue>, Option<ColumnStatValue>)> =
            HashMap::new();

        // The embedded Arrow schema resolves timestamp units that parquet's
        // logical types cannot represent: second-granularity Arrow timestamps
        // are written as plain INT64 with NO logical type, so the divisor
        // lookup below would otherwise leave their stats in seconds while
        // predicate bounds are epoch millis (FLA-93).
        let arrow_types: HashMap<String, datafusion::arrow::datatypes::DataType> =
            datafusion::parquet::arrow::parquet_to_arrow_schema(
                metadata.file_metadata().schema_descr(),
                metadata.file_metadata().key_value_metadata(),
            )
            .ok()
            .map(|schema| {
                schema
                    .fields()
                    .iter()
                    .map(|f| (f.name().clone(), f.data_type().clone()))
                    .collect()
            })
            .unwrap_or_default();

        for rg_idx in 0..num_row_groups {
            let rg_meta = metadata.row_group(rg_idx);

            for col_idx in 0..rg_meta.num_columns() {
                let col_meta = rg_meta.column(col_idx);
                let col_name = col_meta.column_descr().name().to_owned();

                let Some(statistics) = col_meta.statistics() else {
                    continue;
                };

                let logical_type = col_meta.column_descr().logical_type_ref();
                let (rg_min, rg_max) =
                    extract_min_max(statistics, logical_type, arrow_types.get(&col_name));

                let entry = stats_map.entry(col_name).or_insert((None, None));

                // Merge: global min = min(all rg mins)
                if let Some(new_min) = rg_min {
                    entry.0 = Some(match entry.0.take() {
                        Some(existing)
                            if existing.partial_cmp(&new_min) == Some(std::cmp::Ordering::Less) =>
                        {
                            existing
                        }
                        Some(existing) if existing.partial_cmp(&new_min).is_none() => existing,
                        _ => new_min,
                    });
                }

                // Merge: global max = max(all rg maxes)
                if let Some(new_max) = rg_max {
                    entry.1 = Some(match entry.1.take() {
                        Some(existing)
                            if existing.partial_cmp(&new_max)
                                == Some(std::cmp::Ordering::Greater) =>
                        {
                            existing
                        }
                        Some(existing) if existing.partial_cmp(&new_max).is_none() => existing,
                        _ => new_max,
                    });
                }
            }
        }

        // Convert merged (min, max) pairs into ColumnStats, dropping columns
        // that have no valid statistics.
        let result: HashMap<String, ColumnStats> = stats_map
            .into_iter()
            .filter_map(|(name, (min, max))| {
                Some((
                    name,
                    ColumnStats {
                        min: min?,
                        max: max?,
                    },
                ))
            })
            .collect();

        if result.is_empty() {
            None
        } else {
            Some(result)
        }
    }

    /// Access the pre-loaded column statistics for this segment.
    pub const fn column_stats(&self) -> Option<&HashMap<String, ColumnStats>> {
        self.column_stats.as_ref()
    }
}

/// `(multiplier, divisor)` pair that converts a raw Int64 timestamp stat in
/// the column's own unit to epoch milliseconds. `(1, 1)` for non-timestamp
/// columns and millisecond timestamps.
///
/// The Arrow type (from the embedded `ARROW:schema` metadata) takes
/// precedence: parquet has no SECONDS timestamp unit, so second-granularity
/// Arrow timestamps carry no parquet logical type at all. Files without
/// Arrow metadata resolve through the parquet logical type.
const fn timestamp_millis_conversion(
    arrow_type: Option<&datafusion::arrow::datatypes::DataType>,
    logical_type: Option<&datafusion::parquet::basic::LogicalType>,
) -> (i64, i64) {
    use datafusion::arrow::datatypes::{DataType, TimeUnit as ArrowTimeUnit};
    use datafusion::parquet::basic::{LogicalType, TimeUnit as ParquetTimeUnit};

    if let Some(DataType::Timestamp(unit, _)) = arrow_type {
        return match unit {
            ArrowTimeUnit::Second => (1_000, 1),
            ArrowTimeUnit::Millisecond => (1, 1),
            ArrowTimeUnit::Microsecond => (1, 1_000),
            ArrowTimeUnit::Nanosecond => (1, 1_000_000),
        };
    }
    match logical_type {
        Some(LogicalType::Timestamp { unit, .. }) => match unit {
            ParquetTimeUnit::MILLIS => (1, 1),
            ParquetTimeUnit::MICROS => (1, 1_000),
            ParquetTimeUnit::NANOS => (1, 1_000_000),
        },
        _ => (1, 1),
    }
}

/// Ceiling division for the max-stat normalization.
const fn div_ceil_i64(v: i64, d: i64) -> i64 {
    -((-v).div_euclid(d))
}

/// Extract typed min/max values from Parquet column statistics.
///
/// Int64 stats on Timestamp columns are normalized to epoch MILLISECONDS so
/// they compare in the same unit as predicate bounds (the optimizer
/// normalizes all Timestamp literals to millis). The min is floored and the
/// max is ceiled, so sub-millisecond truncation can only WIDEN the stats
/// range — pruning stays sound.
fn extract_min_max(
    stats: &datafusion::parquet::file::statistics::Statistics,
    logical_type: Option<&datafusion::parquet::basic::LogicalType>,
    arrow_type: Option<&datafusion::arrow::datatypes::DataType>,
) -> (Option<ColumnStatValue>, Option<ColumnStatValue>) {
    use datafusion::parquet::file::statistics::Statistics;
    let (ts_mul, ts_divisor) = timestamp_millis_conversion(arrow_type, logical_type);
    match stats {
        Statistics::Int32(s) => (
            s.min_opt().map(|v| ColumnStatValue::Int64(i64::from(*v))),
            s.max_opt().map(|v| ColumnStatValue::Int64(i64::from(*v))),
        ),
        Statistics::Int64(s) => (
            s.min_opt()
                .map(|v| ColumnStatValue::Int64(v.saturating_mul(ts_mul).div_euclid(ts_divisor))),
            s.max_opt().map(|v| {
                ColumnStatValue::Int64(div_ceil_i64(v.saturating_mul(ts_mul), ts_divisor))
            }),
        ),
        Statistics::Float(s) => (
            s.min_opt().map(|v| ColumnStatValue::Double(f64::from(*v))),
            s.max_opt().map(|v| ColumnStatValue::Double(f64::from(*v))),
        ),
        Statistics::Double(s) => (
            s.min_opt().map(|v| ColumnStatValue::Double(*v)),
            s.max_opt().map(|v| ColumnStatValue::Double(*v)),
        ),
        Statistics::ByteArray(s) => (
            s.min_opt()
                .map(|v| ColumnStatValue::Bytes(v.data().to_vec())),
            s.max_opt()
                .map(|v| ColumnStatValue::Bytes(v.data().to_vec())),
        ),
        Statistics::FixedLenByteArray(s) => (
            s.min_opt()
                .map(|v| ColumnStatValue::Bytes(v.data().to_vec())),
            s.max_opt()
                .map(|v| ColumnStatValue::Bytes(v.data().to_vec())),
        ),
        _ => (None, None),
    }
}

impl fmt::Debug for SegmentIndexes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentIndexes")
            .field("segment_dir", &self.segment_dir)
            .field(
                "star_tree_cache",
                &self.star_tree_cache.as_ref().map(|_| "configured"),
            )
            .field(
                "inverted_cache",
                &self.inverted_cache.as_ref().map(|_| "configured"),
            )
            .field(
                "bloom_cache",
                &self.bloom_cache.as_ref().map(|_| "configured"),
            )
            .field(
                "range_cache",
                &self.range_cache.as_ref().map(|_| "configured"),
            )
            .field(
                "column_stats",
                &self
                    .column_stats
                    .as_ref()
                    .map(|s| format!("{} columns", s.len())),
            )
            .finish()
    }
}

// ─── Tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tempfile::TempDir;

    use super::*;
    use crate::index_cache::{BloomFilterCache, InvertedIndexCache, StarTreeIndexCache};
    use crate::inverted_index::INVERTED_INDEX_FILENAME;
    use crate::segment::build_star_tree_for_segment;
    use crate::segment::write_segment;
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
    use crate::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;

    fn test_star_tree_config() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "population".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 1,
        }
    }

    fn write_test_csv(dir: &std::path::Path) -> std::path::PathBuf {
        let csv_path = dir.join("cities.csv");
        std::fs::write(
            &csv_path,
            "city,country,population\n\
             NYC,US,8000000\n\
             LA,US,4000000\n\
             Chicago,US,2700000\n\
             Berlin,DE,3700000\n\
             Munich,DE,1500000\n\
             Tokyo,JP,14000000\n",
        )
        .expect("write CSV");
        csv_path
    }

    /// Set up a segment directory with a Parquet file and a star-tree index.
    /// Returns (tmp_dir_guard, segment_dir).
    async fn setup_indexed_segment() -> (TempDir, PathBuf) {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = write_test_csv(&csv_dir);

        let (_schema, seg_meta) =
            write_segment(&csv_path, "cities", &data_dir, None, None, None, None, None)
                .await
                .expect("write_segment should succeed");

        let segment_dir = data_dir.join("tables").join("cities").join(&seg_meta.id);

        let config = test_star_tree_config();
        build_star_tree_for_segment(&segment_dir, &config, None)
            .await
            .expect("build star-tree should succeed");

        let idx_path = segment_dir.join(STAR_TREE_INDEX_FILENAME);
        assert!(idx_path.exists(), "star-tree index file should exist");

        (tmp, segment_dir)
    }

    /// Set up a segment directory with a Parquet file and an inverted index.
    /// Returns (tmp_dir_guard, segment_dir).
    async fn setup_inverted_indexed_segment() -> (TempDir, PathBuf) {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = write_test_csv(&csv_dir);

        let (_schema, seg_meta) = write_segment(
            &csv_path,
            "cities",
            &data_dir,
            None,
            Some(&["city".to_owned(), "country".to_owned()]),
            None,
            None,
            None,
        )
        .await
        .expect("write_segment with inverted index should succeed");

        let segment_dir = data_dir.join("tables").join("cities").join(&seg_meta.id);
        let idx_path = segment_dir.join(INVERTED_INDEX_FILENAME);
        assert!(idx_path.exists(), "inverted index file should exist");

        (tmp, segment_dir)
    }

    // ─── None-cache tests ─────────────────────────────────────────────

    #[test]
    fn star_tree_returns_none_when_cache_is_none() {
        let indexes = SegmentIndexes::new(
            PathBuf::from("/nonexistent/segment"),
            None,
            None,
            None,
            None,
            None,
        );
        let result = indexes.star_tree().expect("should not error");
        assert!(
            result.is_none(),
            "star_tree() should return None when cache is None"
        );
    }

    #[test]
    fn inverted_returns_none_when_cache_is_none() {
        let indexes = SegmentIndexes::new(
            PathBuf::from("/nonexistent/segment"),
            None,
            None,
            None,
            None,
            None,
        );
        let result = indexes.inverted().expect("should not error");
        assert!(
            result.is_none(),
            "inverted() should return None when cache is None"
        );
    }

    #[test]
    fn bloom_returns_none_when_cache_is_none() {
        let indexes = SegmentIndexes::new(
            PathBuf::from("/nonexistent/segment"),
            None,
            None,
            None,
            None,
            None,
        );
        let result = indexes.bloom().expect("should not error");
        assert!(
            result.is_none(),
            "bloom() should return None when cache is None"
        );
    }

    // ─── Missing-file tests ──────────────────────────────────────────

    #[test]
    fn star_tree_returns_none_when_file_missing() {
        let tmp = TempDir::new().expect("create temp dir");
        let cache = Arc::new(StarTreeIndexCache::new(100 * 1024 * 1024));
        let indexes = SegmentIndexes::new(
            tmp.path().to_path_buf(),
            Some(cache),
            None,
            None,
            None,
            None,
        );
        let result = indexes.star_tree().expect("should not error");
        assert!(
            result.is_none(),
            "star_tree() should return None when index file doesn't exist"
        );
    }

    #[test]
    fn inverted_returns_none_when_file_missing() {
        let tmp = TempDir::new().expect("create temp dir");
        let cache = Arc::new(InvertedIndexCache::new(100 * 1024 * 1024));
        let indexes = SegmentIndexes::new(
            tmp.path().to_path_buf(),
            None,
            Some(cache),
            None,
            None,
            None,
        );
        let result = indexes.inverted().expect("should not error");
        assert!(
            result.is_none(),
            "inverted() should return None when index file doesn't exist"
        );
    }

    #[test]
    fn bloom_returns_none_when_file_missing() {
        let tmp = TempDir::new().expect("create temp dir");
        let cache = Arc::new(BloomFilterCache::new(100 * 1024 * 1024));
        let indexes = SegmentIndexes::new(
            tmp.path().to_path_buf(),
            None,
            None,
            Some(cache),
            None,
            None,
        );
        let result = indexes.bloom().expect("should not error");
        assert!(
            result.is_none(),
            "bloom() should return None when data.parquet doesn't exist"
        );
    }

    // ─── Happy-path tests ────────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_returns_some_when_cache_and_file_exist() {
        let (_tmp, segment_dir) = setup_indexed_segment().await;

        let cache = Arc::new(StarTreeIndexCache::new(100 * 1024 * 1024));
        let indexes = SegmentIndexes::new(
            segment_dir,
            Some(Arc::clone(&cache)),
            None,
            None,
            None,
            None,
        );

        let result = indexes.star_tree().expect("should not error");
        assert!(
            result.is_some(),
            "star_tree() should return Some when cache and file exist"
        );

        let index = result.expect("already checked is_some");
        assert!(
            !index.nodes.is_empty(),
            "loaded star-tree index should have tree nodes"
        );

        assert_eq!(
            cache.entry_count(),
            1,
            "cache should have one entry after loading"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn inverted_returns_some_when_cache_and_file_exist() {
        let (_tmp, segment_dir) = setup_inverted_indexed_segment().await;

        let cache = Arc::new(InvertedIndexCache::new(100 * 1024 * 1024));
        let indexes = SegmentIndexes::new(
            segment_dir,
            None,
            Some(Arc::clone(&cache)),
            None,
            None,
            None,
        );

        let result = indexes.inverted().expect("should not error");
        assert!(
            result.is_some(),
            "inverted() should return Some when cache and file exist"
        );

        let index = result.expect("already checked is_some");
        assert!(
            index.lookup("city", "NYC").is_some(),
            "loaded inverted index should contain city=NYC"
        );

        assert_eq!(
            cache.entry_count(),
            1,
            "cache should have one entry after loading"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bloom_returns_some_when_cache_and_file_exist() {
        let (_tmp, segment_dir) = setup_indexed_segment().await;

        // The segment has a data.parquet file, so bloom filters should load.
        let cache = Arc::new(BloomFilterCache::new(100 * 1024 * 1024));
        let indexes = SegmentIndexes::new(
            segment_dir,
            None,
            None,
            Some(Arc::clone(&cache)),
            None,
            None,
        );

        let result = indexes.bloom().expect("should not error");
        assert!(
            result.is_some(),
            "bloom() should return Some when cache and data.parquet exist"
        );

        assert_eq!(
            cache.entry_count(),
            1,
            "cache should have one entry after loading"
        );
    }

    // ─── Debug impl test ─────────────────────────────────────────────

    #[test]
    fn debug_shows_configured_caches() {
        let indexes = SegmentIndexes::new(
            PathBuf::from("/tmp/test-segment"),
            Some(Arc::new(StarTreeIndexCache::new(1024))),
            None,
            Some(Arc::new(BloomFilterCache::new(1024))),
            None,
            None,
        );
        let debug = format!("{indexes:?}");
        assert!(
            debug.contains("star_tree_cache: Some(\"configured\")"),
            "debug output should show star_tree_cache as configured: {debug}"
        );
        assert!(
            debug.contains("inverted_cache: None"),
            "debug output should show inverted_cache as None: {debug}"
        );
        assert!(
            debug.contains("bloom_cache: Some(\"configured\")"),
            "debug output should show bloom_cache as configured: {debug}"
        );
    }

    // ─── ColumnStatValue tests ──────────────────────────────────────────

    #[test]
    fn column_stat_value_int64_ordering() {
        let a = ColumnStatValue::Int64(10);
        let b = ColumnStatValue::Int64(20);
        assert!(a < b);
        assert!(b > a);
        assert_eq!(a, ColumnStatValue::Int64(10));
    }

    #[test]
    fn column_stat_value_double_ordering() {
        let a = ColumnStatValue::Double(1.5);
        let b = ColumnStatValue::Double(2.5);
        assert!(a < b);
        assert!(b > a);
        assert_eq!(a, ColumnStatValue::Double(1.5));
    }

    #[test]
    fn column_stat_value_bytes_ordering() {
        let a = ColumnStatValue::Bytes(b"abc".to_vec());
        let b = ColumnStatValue::Bytes(b"def".to_vec());
        assert!(a < b);
        assert!(b > a);
        assert_eq!(a, ColumnStatValue::Bytes(b"abc".to_vec()));
    }

    #[test]
    fn column_stat_value_type_mismatch_is_none() {
        let int_val = ColumnStatValue::Int64(42);
        let double_val = ColumnStatValue::Double(42.0);
        assert_eq!(
            int_val.partial_cmp(&double_val),
            None,
            "comparing Int64 and Double should return None"
        );
    }

    #[test]
    fn parse_predicate_int64() {
        let template = ColumnStatValue::Int64(0);
        assert_eq!(
            template.parse_predicate("42"),
            Some(ColumnStatValue::Int64(42))
        );
        assert_eq!(
            template.parse_predicate("abc"),
            None,
            "non-numeric string should fail to parse as Int64"
        );
    }

    #[test]
    fn parse_predicate_double() {
        let template = ColumnStatValue::Double(0.0);
        assert_eq!(
            template.parse_predicate("3.5"),
            Some(ColumnStatValue::Double(3.5))
        );
    }

    #[test]
    fn parse_predicate_bytes() {
        let template = ColumnStatValue::Bytes(Vec::new());
        assert_eq!(
            template.parse_predicate("hello"),
            Some(ColumnStatValue::Bytes(b"hello".to_vec()))
        );
    }

    // ─── Column stats loading test ──────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn load_column_stats_from_parquet() {
        let (_tmp, segment_dir) = setup_indexed_segment().await;

        let stats = SegmentIndexes::load_column_stats(&segment_dir)
            .expect("should load column stats from data.parquet");

        // The CSV has: city (string), country (string), population (int64).
        // population values: 8000000, 4000000, 2700000, 3700000, 1500000, 14000000
        assert!(
            stats.contains_key("population"),
            "column stats should contain 'population'"
        );

        let pop_stats = &stats["population"];
        assert_eq!(
            pop_stats.min,
            ColumnStatValue::Int64(1_500_000),
            "population min should be 1,500,000 (Munich)"
        );
        assert_eq!(
            pop_stats.max,
            ColumnStatValue::Int64(14_000_000),
            "population max should be 14,000,000 (Tokyo)"
        );
    }
}
