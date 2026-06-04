// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Flush frozen in-memory batches to durable Parquet segments on disk.
//!
//! Called by the ingestion pipeline after a `MutableSegment::freeze()` to
//! persist buffered data. Follows the same segment layout as
//! [`crate::segment::write_segment`]: each segment lives in
//! `{data_dir}/tables/{table_name}/{segment_id}/data.parquet`.

use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use chrono::Utc;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::SchemaRef;

use crate::catalog::{BloomFilterColumnConfig, SegmentMetadata};
use crate::cube_index::CUBE_INDEX_FILENAME;
use crate::cube_index::builder::CubeIndexBuilder;
use crate::inverted_index;
use crate::segment::build_writer_properties;
use crate::star_tree::StarTreeConfig;
use crate::star_tree::builder::StarTreeBuilder;
use crate::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;

/// Concatenate frozen `RecordBatch`es into a single Parquet segment on disk.
///
/// Returns `None` when the input contains zero rows (nothing to flush).
/// Otherwise writes `{data_dir}/tables/{table_name}/{segment_id}/data.parquet`
/// and returns the corresponding `SegmentMetadata` for catalog registration.
#[allow(clippy::too_many_arguments)]
pub async fn flush_batches(
    batches: Vec<RecordBatch>,
    table_name: &str,
    data_dir: &Path,
    schema: SchemaRef,
    star_tree_config: Option<&StarTreeConfig>,
    inverted_index_columns: Option<&[String]>,
    bloom_filter_columns: Option<&[BloomFilterColumnConfig]>,
    sorted_column: Option<&str>,
) -> Result<Option<SegmentMetadata>> {
    flush_batches_with_cube(
        batches,
        table_name,
        data_dir,
        schema,
        star_tree_config,
        None,
        inverted_index_columns,
        bloom_filter_columns,
        sorted_column,
    )
    .await
}

#[expect(
    clippy::too_many_lines,
    reason = "flush orchestration is inherently sequential; splitting would scatter related logic"
)]
#[expect(
    clippy::too_many_arguments,
    reason = "flush needs all these parameters; a config struct would add indirection for no benefit"
)]
pub async fn flush_batches_with_cube(
    batches: Vec<RecordBatch>,
    table_name: &str,
    data_dir: &Path,
    schema: SchemaRef,
    star_tree_config: Option<&StarTreeConfig>,
    cube_index_config: Option<&StarTreeConfig>,
    inverted_index_columns: Option<&[String]>,
    bloom_filter_columns: Option<&[BloomFilterColumnConfig]>,
    sorted_column: Option<&str>,
) -> Result<Option<SegmentMetadata>> {
    // Fast path: nothing to write when all batches are empty.
    let row_count: usize = batches.iter().map(RecordBatch::num_rows).sum();
    if row_count == 0 {
        return Ok(None);
    }

    // Merge all batches into a single RecordBatch, then drop the source
    // batches to free memory before sorting.
    let merged = concat_batches(&schema, &batches)
        .context("failed to concatenate record batches for flush")?;
    drop(batches);

    // Sort by the configured column so Parquet row group stats enable pruning.
    let merged = if let Some(col_name) = sorted_column {
        sort_batch_by_column(&merged, col_name)?
    } else {
        merged
    };

    // Generate a ULID segment ID.
    let segment_id = ulid::Ulid::new().to_string();

    // Create the segment directory.
    let segment_dir = data_dir.join("tables").join(table_name).join(&segment_id);
    std::fs::create_dir_all(&segment_dir).with_context(|| {
        format!(
            "failed to create segment directory: {}",
            segment_dir.display()
        )
    })?;

    // Write data.parquet into the segment directory using ArrowWriter so we
    // can pass bloom filter properties (DataFusion's write_parquet does not
    // expose per-column WriterProperties).
    let parquet_path = segment_dir.join("data.parquet");
    let tmp_parquet_path = segment_dir.join("data.parquet.tmp");
    {
        let file = std::fs::File::create(&tmp_parquet_path).with_context(|| {
            format!(
                "failed to create temp Parquet file: {}",
                tmp_parquet_path.display()
            )
        })?;
        let file_for_sync = file
            .try_clone()
            .context("failed to clone file handle for fsync")?;
        let sorting = crate::segment::resolve_sorting_columns(&schema, sorted_column);
        let props = build_writer_properties(bloom_filter_columns, sorting);
        let mut writer = datafusion::parquet::arrow::ArrowWriter::try_new(
            file,
            Arc::clone(&schema),
            Some(props),
        )
        .context("failed to create ArrowWriter for flush")?;
        writer
            .write(&merged)
            .context("failed to write merged batch to Parquet")?;
        writer
            .close()
            .context("failed to close ArrowWriter for flush")?;
        file_for_sync
            .sync_all()
            .context("failed to fsync temp Parquet file")?;
        std::fs::rename(&tmp_parquet_path, &parquet_path).with_context(|| {
            format!(
                "failed to rename Parquet file: {} -> {}",
                tmp_parquet_path.display(),
                parquet_path.display()
            )
        })?;
    }

    // Read back the file size from the written Parquet file.
    let size_bytes = std::fs::metadata(&parquet_path)
        .with_context(|| {
            format!(
                "failed to read metadata for Parquet file: {}",
                parquet_path.display()
            )
        })?
        .len();

    // Prepare inverted index build input by zipping the two Options together.
    // Clone the batch before the star-tree/cube closures take ownership.
    let inv_build_input = inverted_index_columns
        .filter(|c| !c.is_empty())
        .map(|cols| (cols.to_vec(), merged.clone()));

    let cube_build_input = cube_index_config.map(|config| (config.clone(), merged.clone()));

    // Build star-tree index inline if the table has a star-tree config.
    // The build is CPU-intensive, so run it on a blocking thread to avoid
    // starving the tokio async runtime.
    let (index_config_hash, index_size_bytes, indexed_at) = if let Some(config) = star_tree_config {
        let config_clone = config.clone();
        let seg_dir = segment_dir.clone();
        let (idx_size, config_hash) =
            tokio::task::spawn_blocking(move || -> anyhow::Result<(u64, String)> {
                let index = StarTreeBuilder::build(&[merged], &config_clone)
                    .context("failed to build star-tree index during flush")?;

                let tmp_path = seg_dir.join(format!("{STAR_TREE_INDEX_FILENAME}.tmp"));
                let final_path = seg_dir.join(STAR_TREE_INDEX_FILENAME);
                index
                    .write_to(&tmp_path)
                    .context("failed to write star-tree index temp file")?;
                std::fs::File::open(&tmp_path)
                    .and_then(|f| f.sync_all())
                    .context("failed to fsync star-tree index temp file")?;
                std::fs::rename(&tmp_path, &final_path).with_context(|| {
                    format!(
                        "failed to rename star-tree index: {} -> {}",
                        tmp_path.display(),
                        final_path.display()
                    )
                })?;
                let size = std::fs::metadata(&final_path)
                    .with_context(|| {
                        format!(
                            "failed to read metadata for star-tree index: {}",
                            final_path.display()
                        )
                    })?
                    .len();

                Ok((size, config_clone.config_hash()))
            })
            .await
            .context("star-tree build task panicked")?
            .context("star-tree build failed during flush")?;

        (Some(config_hash), Some(idx_size), Some(Utc::now()))
    } else {
        (None, None, None)
    };

    // Build cube index if configured.
    if let Some((cube_config, cube_batch)) = cube_build_input {
        let seg_dir = segment_dir.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            let cube_batch = CubeIndexBuilder::build(&[cube_batch], &cube_config)
                .context("failed to build cube index during flush")?;

            let cube_final = seg_dir.join(CUBE_INDEX_FILENAME);
            let cube_tmp = seg_dir.join(format!("{CUBE_INDEX_FILENAME}.tmp"));
            let file = std::fs::File::create(&cube_tmp).with_context(|| {
                format!("failed to create temp cube parquet: {}", cube_tmp.display())
            })?;
            let file_for_sync = file
                .try_clone()
                .context("failed to clone file handle for cube fsync")?;
            let mut writer =
                datafusion::parquet::arrow::ArrowWriter::try_new(file, cube_batch.schema(), None)
                    .context("failed to create ArrowWriter for cube index")?;
            writer
                .write(&cube_batch)
                .context("failed to write cube index to parquet")?;
            writer
                .close()
                .context("failed to close ArrowWriter for cube index")?;
            file_for_sync
                .sync_all()
                .context("failed to fsync temp cube parquet")?;
            std::fs::rename(&cube_tmp, &cube_final).with_context(|| {
                format!(
                    "failed to rename cube index: {} -> {}",
                    cube_tmp.display(),
                    cube_final.display()
                )
            })?;
            Ok(())
        })
        .await
        .context("cube index build task panicked")?
        .context("cube index build failed during flush")?;
    }

    // Build inverted index if columns are configured.
    if let Some((inv_cols, batch)) = inv_build_input {
        let seg_dir = segment_dir.clone();
        tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            inverted_index::build_and_write(&seg_dir, &[batch], &inv_cols)
        })
        .await
        .context("inverted index build task panicked")?
        .context("inverted index build failed during flush")?;
    }

    Ok(Some(SegmentMetadata {
        id: segment_id,
        row_count,
        size_bytes,
        created_at: Utc::now(),
        index_config_hash,
        index_size_bytes,
        indexed_at,
        invalid_row_count: None,
        inverted_index_hash: None,
        bloom_filter_hash: None,
    }))
}

fn sort_batch_by_column(batch: &RecordBatch, column_name: &str) -> Result<RecordBatch> {
    let col_idx = batch
        .schema()
        .index_of(column_name)
        .with_context(|| format!("sorted column '{column_name}' not found in batch schema"))?;
    let sort_col = batch.column(col_idx);
    let indices = datafusion::arrow::compute::sort_to_indices(sort_col, None, None)
        .context("failed to compute sort indices")?;
    let sorted_columns: Vec<Arc<dyn datafusion::arrow::array::Array>> = batch
        .columns()
        .iter()
        .map(|col| datafusion::arrow::compute::take(col.as_ref(), &indices, None))
        .collect::<std::result::Result<Vec<_>, _>>()
        .context("failed to reorder columns by sort indices")?;
    RecordBatch::try_new(batch.schema(), sorted_columns)
        .context("failed to construct sorted RecordBatch")
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Float64Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::prelude::*;
    use tempfile::TempDir;

    use super::*;

    /// Build a test schema: (id: Int64, name: Utf8, score: Float64).
    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, false),
        ]))
    }

    /// Build a `RecordBatch` from parallel slices.
    fn make_batch(schema: &SchemaRef, ids: &[i64], names: &[&str], scores: &[f64]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(names.to_vec())),
                Arc::new(Float64Array::from(scores.to_vec())),
            ],
        )
        .expect("failed to create test RecordBatch")
    }

    #[tokio::test]
    async fn flush_writes_parquet_with_correct_row_count() {
        let tmp = TempDir::new().expect("should create temp dir");
        let schema = test_schema();

        let b1 = make_batch(&schema, &[1, 2], &["alice", "bob"], &[9.5, 8.0]);
        let b2 = make_batch(
            &schema,
            &[3, 4, 5],
            &["carol", "dan", "eve"],
            &[7.5, 6.0, 9.0],
        );

        let metadata = flush_batches(
            vec![b1, b2],
            "users",
            tmp.path(),
            Arc::clone(&schema),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("flush_batches should succeed")
        .expect("should return Some for non-empty batches");

        // Verify row count.
        assert_eq!(metadata.row_count, 5, "should have 5 rows total");

        // Verify file size is non-zero.
        assert!(
            metadata.size_bytes > 0,
            "Parquet file size should be greater than zero"
        );

        // Verify segment ID is a valid ULID (26 characters).
        assert_eq!(
            metadata.id.len(),
            26,
            "ULID segment ID should be 26 characters"
        );

        // Verify the Parquet file exists on disk.
        let parquet_path = tmp
            .path()
            .join("tables")
            .join("users")
            .join(&metadata.id)
            .join("data.parquet");
        assert!(
            parquet_path.exists(),
            "data.parquet should exist at {}",
            parquet_path.display()
        );
    }

    #[tokio::test]
    async fn flush_parquet_is_readable_with_correct_data() {
        let tmp = TempDir::new().expect("should create temp dir");
        let schema = test_schema();

        let b1 = make_batch(&schema, &[10, 20], &["x", "y"], &[1.0, 2.0]);
        let b2 = make_batch(&schema, &[30], &["z"], &[3.0]);

        let metadata = flush_batches(
            vec![b1, b2],
            "scores",
            tmp.path(),
            Arc::clone(&schema),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("flush_batches should succeed")
        .expect("should return Some for non-empty batches");

        // Read the Parquet file back and verify contents.
        let parquet_path = tmp
            .path()
            .join("tables")
            .join("scores")
            .join(&metadata.id)
            .join("data.parquet");

        let ctx = SessionContext::new();
        let df = ctx
            .read_parquet(
                parquet_path.to_str().expect("path should be valid UTF-8"),
                ParquetReadOptions::default(),
            )
            .await
            .expect("should read back Parquet file");

        let read_count = df.clone().count().await.expect("should count rows");
        assert_eq!(read_count, 3, "re-read Parquet should contain 3 rows");

        // Verify schema field names match (DataFusion may read Utf8 back as
        // Utf8View, so we compare names rather than exact schema equality).
        let read_names: Vec<&str> = df
            .schema()
            .inner()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        let orig_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            read_names, orig_names,
            "re-read Parquet field names should match original"
        );

        // Verify actual data by collecting batches.
        let results = df.collect().await.expect("should collect batches");
        let total_rows: usize = results.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 3, "collected batches should have 3 rows total");
    }

    #[tokio::test]
    async fn flush_empty_batches_returns_none() {
        let tmp = TempDir::new().expect("should create temp dir");
        let schema = test_schema();

        // Completely empty vec.
        let result = flush_batches(
            Vec::new(),
            "empty_table",
            tmp.path(),
            Arc::clone(&schema),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("flush_batches should succeed for empty input");
        assert!(result.is_none(), "empty batches should return None");

        // Vec with zero-row batches.
        let empty_batch = make_batch(&schema, &[], &[], &[]);
        let result = flush_batches(
            vec![empty_batch],
            "empty_table",
            tmp.path(),
            Arc::clone(&schema),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("flush_batches should succeed for zero-row batch");
        assert!(result.is_none(), "zero-row batches should return None");

        // Verify no directory was created.
        let table_dir = tmp.path().join("tables").join("empty_table");
        assert!(
            !table_dir.exists(),
            "no segment directory should be created for empty batches"
        );
    }

    #[tokio::test]
    async fn flush_metadata_has_valid_timestamp() {
        let tmp = TempDir::new().expect("should create temp dir");
        let schema = test_schema();
        let before = Utc::now();

        let batch = make_batch(&schema, &[1], &["test"], &[1.0]);
        let metadata = flush_batches(
            vec![batch],
            "ts_test",
            tmp.path(),
            Arc::clone(&schema),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("flush_batches should succeed")
        .expect("should return Some for non-empty batch");

        let after = Utc::now();
        assert!(
            metadata.created_at >= before && metadata.created_at <= after,
            "created_at should be between before and after timestamps"
        );
    }

    #[tokio::test]
    async fn flush_single_batch() {
        let tmp = TempDir::new().expect("should create temp dir");
        let schema = test_schema();

        let batch = make_batch(&schema, &[42, 43], &["a", "b"], &[1.1, 2.2]);
        let metadata = flush_batches(
            vec![batch],
            "single",
            tmp.path(),
            Arc::clone(&schema),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("flush_batches should succeed")
        .expect("should return Some for non-empty batch");

        assert_eq!(metadata.row_count, 2, "single batch should have 2 rows");

        // Verify readability.
        let parquet_path = tmp
            .path()
            .join("tables")
            .join("single")
            .join(&metadata.id)
            .join("data.parquet");

        let ctx = SessionContext::new();
        let df = ctx
            .read_parquet(
                parquet_path.to_str().expect("path should be valid UTF-8"),
                ParquetReadOptions::default(),
            )
            .await
            .expect("should read back Parquet file");
        let count = df.count().await.expect("should count rows");
        assert_eq!(count, 2, "re-read should contain 2 rows");
    }

    #[tokio::test]
    async fn flush_with_sorted_column_produces_ordered_parquet() {
        let tmp = TempDir::new().expect("should create temp dir");
        let schema = test_schema();

        // Insert rows out of order by id.
        let batch = make_batch(&schema, &[30, 10, 20], &["c", "a", "b"], &[3.0, 1.0, 2.0]);

        let metadata = flush_batches(
            vec![batch],
            "sorted_test",
            tmp.path(),
            Arc::clone(&schema),
            None,
            None,
            None,
            Some("id"),
        )
        .await
        .expect("flush_batches should succeed")
        .expect("should return Some");

        assert_eq!(metadata.row_count, 3);

        let parquet_path = tmp
            .path()
            .join("tables")
            .join("sorted_test")
            .join(&metadata.id)
            .join("data.parquet");

        let ctx = SessionContext::new();
        let df = ctx
            .read_parquet(
                parquet_path.to_str().expect("valid UTF-8"),
                ParquetReadOptions::default(),
            )
            .await
            .expect("should read Parquet");

        let results = df.collect().await.expect("should collect");
        assert_eq!(results.len(), 1);

        let ids = results[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("should be Int64Array");
        assert_eq!(ids.value(0), 10, "first row should be smallest id");
        assert_eq!(ids.value(1), 20);
        assert_eq!(ids.value(2), 30, "last row should be largest id");

        let names_col = results[0].column(1);
        let names = datafusion::arrow::compute::cast(names_col, &DataType::Utf8)
            .expect("should cast to Utf8");
        let names = names
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("should be StringArray");
        assert_eq!(names.value(0), "a", "names should follow sort order");
        assert_eq!(names.value(1), "b");
        assert_eq!(names.value(2), "c");
    }
}
