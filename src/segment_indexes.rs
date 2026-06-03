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

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};

use crate::bloom_filter::BloomFilterSet;
use crate::index_cache::{BloomFilterCache, InvertedIndexCache, StarTreeIndexCache};
use crate::inverted_index::InvertedIndex;
use crate::star_tree::builder::StarTreeIndex;

/// Per-segment handle for accessing all index types through shared LRU caches.
///
/// Cache references are `Option` so segments without a particular index type
/// (or running without caches in tests) can express that statically.
pub struct SegmentIndexes {
    segment_dir: PathBuf,
    star_tree_cache: Option<Arc<StarTreeIndexCache>>,
    inverted_cache: Option<Arc<InvertedIndexCache>>,
    bloom_cache: Option<Arc<BloomFilterCache>>,
}

impl SegmentIndexes {
    /// Create a new `SegmentIndexes` for the given segment directory.
    ///
    /// Pass `None` for any cache that the segment does not need (e.g., if the
    /// table has no star-tree config, pass `None` for `star_tree_cache`).
    #[must_use]
    pub fn new(
        segment_dir: PathBuf,
        star_tree_cache: Option<Arc<StarTreeIndexCache>>,
        inverted_cache: Option<Arc<InvertedIndexCache>>,
        bloom_cache: Option<Arc<BloomFilterCache>>,
    ) -> Self {
        Self {
            segment_dir,
            star_tree_cache,
            inverted_cache,
            bloom_cache,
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

        let (_schema, seg_meta) = write_segment(&csv_path, "cities", &data_dir, None, None, None)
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
        );
        let result = indexes.star_tree().expect("should not error");
        assert!(result.is_none(), "star_tree() should return None when cache is None");
    }

    #[test]
    fn inverted_returns_none_when_cache_is_none() {
        let indexes = SegmentIndexes::new(
            PathBuf::from("/nonexistent/segment"),
            None,
            None,
            None,
        );
        let result = indexes.inverted().expect("should not error");
        assert!(result.is_none(), "inverted() should return None when cache is None");
    }

    #[test]
    fn bloom_returns_none_when_cache_is_none() {
        let indexes = SegmentIndexes::new(
            PathBuf::from("/nonexistent/segment"),
            None,
            None,
            None,
        );
        let result = indexes.bloom().expect("should not error");
        assert!(result.is_none(), "bloom() should return None when cache is None");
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
        );

        let result = indexes.star_tree().expect("should not error");
        assert!(result.is_some(), "star_tree() should return Some when cache and file exist");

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
        );

        let result = indexes.inverted().expect("should not error");
        assert!(result.is_some(), "inverted() should return Some when cache and file exist");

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
}
