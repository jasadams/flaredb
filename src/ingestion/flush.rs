// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Seal frozen in-memory batches into one Iceberg commit.
//!
//! [`seal_segment`] is the only seal: it commits the segment's rows through the
//! [`IcebergSink`] (the one durable copy), then builds the star-tree, inverted
//! and range sidecars from the same in-memory batch into the segment directory
//! `{data_dir}/tables/{table_name}/{segment_id}/`. The directory is created only
//! after the commit succeeded, and no `data.parquet` is ever written there.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use chrono::Utc;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::SchemaRef;

use crate::catalog::SegmentMetadata;
use crate::iceberg_sink::{
    CommittedDataFile, IcebergSink, OffsetWatermark, SegmentCommit, SegmentWriteConfig,
};
use crate::inverted_index;
use crate::range_bitmap::RangeBitmapBuilder;
use crate::star_tree::StarTreeConfig;
use crate::star_tree::builder::StarTreeBuilder;
use crate::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;

/// The sidecar indexes a seal builds from the in-memory batch.
///
/// Bloom filters, the sort column and no-dictionary columns are Parquet write
/// options and travel in [`SealInput::write_config`].
#[derive(Clone, Copy, Debug, Default)]
pub struct SealIndexConfig<'a> {
    /// Star-tree index configuration.
    pub star_tree: Option<&'a StarTreeConfig>,
    /// Columns with an inverted index.
    pub inverted_index_columns: Option<&'a [String]>,
    /// Int64 columns with a range index.
    pub range_index_columns: Option<&'a [String]>,
}

/// Everything [`seal_segment`] needs besides the sink.
#[derive(Debug)]
pub struct SealInput<'a> {
    /// The frozen rows. Empty (zero rows) seals nothing.
    pub batches: Vec<RecordBatch>,
    /// The table the segment belongs to.
    pub table_name: &'a str,
    /// Where the segment directory with the sidecar indexes goes.
    pub data_dir: &'a Path,
    /// The segment schema.
    pub schema: SchemaRef,
    /// Sidecar indexes to build.
    pub indexes: SealIndexConfig<'a>,
    /// Source partition; with `latest_offset` it names the segment.
    pub partition: i32,
    /// Latest source offset in the segment.
    pub latest_offset: i64,
    /// The offset watermark stamped into the commit's snapshot.
    pub watermark: &'a OffsetWatermark,
    /// Original native generation; `None` explicitly denotes a standalone fixture.
    pub native_uuid: Option<&'a str>,
    /// Parquet write tuning (bloom, sorted and no-dictionary columns).
    pub write_config: SegmentWriteConfig<'a>,
}

/// Pick the single data file a sealed segment's commit produced.
///
/// A bounded sealed segment is exactly one Iceberg data file: the catalog
/// registers one `parquet_location` per segment, so a split into several files
/// fails the seal rather than store one URL and lose the other files' rows.
fn single_committed_file(
    files: Vec<CommittedDataFile>,
    segment_id: &str,
) -> Result<CommittedDataFile> {
    match <[_]>::len(&files) {
        1 => Ok(files.into_iter().next().expect("len checked == 1")),
        0 => anyhow::bail!("Iceberg commit for '{segment_id}' produced no data file"),
        n => anyhow::bail!(
            "Iceberg commit for '{segment_id}' produced {n} data files; \
             one segment must be one data file"
        ),
    }
}

/// Seal one segment: one Iceberg commit, then the sidecar indexes.
///
/// Returns `None` when the batches hold no rows. The segment id is
/// `{table}__p{partition}__o{latest_offset}`, so replaying the same source
/// messages names the same segment; the sink recognises it as already committed
/// and the existing data file is returned without a second commit. The sidecars
/// are rebuilt from the batch either way, each written atomically.
///
/// # Errors
/// The commit fails, the commit produced other than one data file, or a sidecar
/// cannot be built or written. Nothing is registered by this function.
pub async fn seal_segment(
    sink: &IcebergSink,
    input: SealInput<'_>,
) -> Result<Option<SegmentMetadata>> {
    let SealInput {
        batches,
        table_name,
        data_dir,
        schema,
        indexes,
        partition,
        latest_offset,
        watermark,
        native_uuid,
        write_config,
    } = input;

    let row_count: usize = batches.iter().map(RecordBatch::num_rows).sum();
    if row_count == 0 {
        return Ok(None);
    }
    let segment_id = format!("{table_name}__p{partition}__o{latest_offset}");

    let merged = concat_batches(&schema, &batches)
        .context("failed to concatenate record batches for seal")?;
    drop(batches);
    // Sorted so Parquet row-group statistics enable pruning.
    let merged = match write_config.sorted_column {
        Some(column) => sort_batch_by_column(&merged, column)?,
        None => merged,
    };

    let commit = SegmentCommit {
        table: table_name,
        arrow_schema: schema.as_ref(),
        batches: std::slice::from_ref(&merged),
        segment_id: &segment_id,
        watermark,
        schema_id: 0,
        write_config,
    };
    let info = match native_uuid {
        Some(uuid) => sink.commit_segment_with_generation(commit, uuid).await,
        None => sink.commit_segment(commit).await,
    }
    .with_context(|| format!("Iceberg commit failed for segment '{segment_id}'"))?;
    // `None`: the id was already committed (a re-seal after a crash before the
    // catalog write); the existing data file is the segment's file.
    let data_file = match info {
        Some(info) => single_committed_file(info.data_files, &segment_id)?,
        None => sink
            .committed_data_files(table_name)
            .await?
            .into_iter()
            .find(|file| file.segment_id == segment_id)
            .with_context(|| {
                format!(
                    "segment '{segment_id}' reported already committed but no matching \
                     Iceberg data file was found"
                )
            })?,
    };

    let segment_dir = data_dir.join("tables").join(table_name).join(&segment_id);
    std::fs::create_dir_all(&segment_dir).with_context(|| {
        format!(
            "failed to create segment directory: {}",
            segment_dir.display()
        )
    })?;
    let sidecars = build_sidecars(merged, indexes, segment_dir).await?;

    Ok(Some(SegmentMetadata {
        id: segment_id,
        row_count,
        size_bytes: data_file.size_bytes,
        created_at: Utc::now(),
        index_config_hash: sidecars.star_tree_hash,
        index_size_bytes: sidecars.star_tree_size,
        indexed_at: sidecars.star_tree_size.map(|_| Utc::now()),
        invalid_row_count: None,
        inverted_index_hash: sidecars.inverted_hash,
        bloom_filter_hash: write_config
            .bloom_filter_columns
            .filter(|columns| !columns.is_empty())
            .map(crate::catalog::compute_bloom_filter_hash),
        range_index_hash: sidecars.range_hash,
        parquet_location: Some(data_file.url),
    }))
}

/// What [`build_sidecars`] built, as the hashes and size the catalog records.
struct Sidecars {
    star_tree_hash: Option<String>,
    star_tree_size: Option<u64>,
    inverted_hash: Option<String>,
    range_hash: Option<String>,
}

/// Build the star-tree, inverted and range sidecars from the in-memory batch on
/// a blocking thread (they are CPU-bound and must not starve the runtime).
async fn build_sidecars(
    merged: RecordBatch,
    indexes: SealIndexConfig<'_>,
    segment_dir: PathBuf,
) -> Result<Sidecars> {
    let star_tree = indexes.star_tree.cloned();
    let inverted = indexes
        .inverted_index_columns
        .filter(|columns| !columns.is_empty())
        .map(<[String]>::to_vec);
    let range = indexes
        .range_index_columns
        .filter(|columns| !columns.is_empty())
        .map(<[String]>::to_vec);

    tokio::task::spawn_blocking(move || -> Result<Sidecars> {
        let (star_tree_hash, star_tree_size) = match &star_tree {
            Some(config) => {
                let index = StarTreeBuilder::build(std::slice::from_ref(&merged), config)
                    .context("failed to build star-tree index during seal")?;
                let tmp_path = segment_dir.join(format!("{STAR_TREE_INDEX_FILENAME}.tmp"));
                let final_path = segment_dir.join(STAR_TREE_INDEX_FILENAME);
                index
                    .write_to(&tmp_path)
                    .context("failed to write star-tree index temp file")?;
                std::fs::File::open(&tmp_path)
                    .and_then(|file| file.sync_all())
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
                (Some(config.config_hash()), Some(size))
            }
            None => (None, None),
        };
        let inverted_hash = match &inverted {
            Some(columns) => {
                inverted_index::build_and_write(
                    &segment_dir,
                    std::slice::from_ref(&merged),
                    columns,
                )
                .context("inverted index build failed during seal")?;
                Some(crate::catalog::compute_inverted_index_hash(columns))
            }
            None => None,
        };
        let range_hash = match &range {
            Some(columns) => {
                build_range_indexes_from_batches(
                    std::slice::from_ref(&merged),
                    &segment_dir,
                    columns,
                )
                .context("range index build failed during seal")?;
                Some(crate::catalog::compute_range_index_hash(columns))
            }
            None => None,
        };
        Ok(Sidecars {
            star_tree_hash,
            star_tree_size,
            inverted_hash,
            range_hash,
        })
    })
    .await
    .context("sidecar index build task panicked")?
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

/// Build range indexes from in-memory record batches (no file read).
///
/// Used by the seal and by the background indexer, whose Parquet is streamed
/// from object storage into memory rather than copied to local disk.
pub fn build_range_indexes_from_batches(
    all_batches: &[RecordBatch],
    segment_dir: &std::path::Path,
    columns: &[String],
) -> Result<()> {
    use datafusion::arrow::array::{Array, Int64Array};
    use std::io::Write as _;

    if all_batches.is_empty() {
        return Ok(());
    }

    for col_name in columns {
        let col_idx = all_batches[0]
            .schema()
            .index_of(col_name)
            .with_context(|| format!("range index column '{col_name}' not in batch schema"))?;

        // Find the max value to determine slice count.
        let mut max_value: u64 = 0;
        for batch in all_batches {
            let array = batch.column(col_idx);
            let i64_array = array
                .as_any()
                .downcast_ref::<Int64Array>()
                .with_context(|| format!("range index column '{col_name}' is not Int64"))?;
            for i in 0..i64_array.len() {
                if !i64_array.is_null(i) {
                    let v = i64_array.value(i).cast_unsigned();
                    if v > max_value {
                        max_value = v;
                    }
                }
            }
        }

        // Build the range bitmap.
        let mut builder = RangeBitmapBuilder::new(max_value);
        for batch in all_batches {
            let array = batch.column(col_idx);
            let i64_array = array
                .as_any()
                .downcast_ref::<Int64Array>()
                .context("range index column is not Int64")?;
            for i in 0..i64_array.len() {
                if i64_array.is_null(i) {
                    builder.add_null();
                } else {
                    builder.add(i64_array.value(i).cast_unsigned());
                }
            }
        }
        let bitmap = builder.build();

        // Write atomically: tmp + fsync + rename.
        let filename = format!("range_{col_name}.idx");
        let tmp_path = segment_dir.join(format!("{filename}.tmp"));
        let final_path = segment_dir.join(&filename);

        {
            let tmp_file = std::fs::File::create(&tmp_path).with_context(|| {
                format!("failed to create temp range index: {}", tmp_path.display())
            })?;
            let mut writer = std::io::BufWriter::new(tmp_file);
            bitmap
                .serialize(&mut writer)
                .context("failed to serialize range index")?;
            writer
                .flush()
                .context("failed to flush range index writer")?;
            let file = writer.into_inner().context("failed to unwrap BufWriter")?;
            file.sync_all()
                .context("failed to fsync range index temp file")?;
        }

        std::fs::rename(&tmp_path, &final_path).with_context(|| {
            format!(
                "failed to rename range index: {} -> {}",
                tmp_path.display(),
                final_path.display()
            )
        })?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Float64Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;
    use crate::catalog::BloomFilterColumnConfig;
    use crate::test_utils::{file_catalog_sink, seal_plain, seal_with};

    /// (id: Int64, name: Utf8, score: Float64).
    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, false),
        ]))
    }

    fn make_batch(ids: &[i64], names: &[&str], scores: &[f64]) -> RecordBatch {
        RecordBatch::try_new(
            test_schema(),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(names.to_vec())),
                Arc::new(Float64Array::from(scores.to_vec())),
            ],
        )
        .expect("test batch")
    }

    fn read_ids(path: &str) -> Vec<i64> {
        let file = std::fs::File::open(path).expect("open sealed data file");
        ParquetRecordBatchReaderBuilder::try_new(file)
            .expect("parquet reader")
            .build()
            .expect("build reader")
            .flat_map(|batch| {
                batch
                    .expect("batch")
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id column")
                    .values()
                    .to_vec()
            })
            .collect()
    }

    fn input<'a>(
        batches: Vec<RecordBatch>,
        data_dir: &'a Path,
        watermark: &'a OffsetWatermark,
        native_uuid: Option<&'a str>,
    ) -> SealInput<'a> {
        SealInput {
            batches,
            table_name: "events",
            data_dir,
            schema: test_schema(),
            indexes: SealIndexConfig::default(),
            partition: 0,
            latest_offset: 10,
            watermark,
            native_uuid,
            write_config: SegmentWriteConfig::default(),
        }
    }

    #[tokio::test]
    async fn seal_of_no_rows_seals_nothing() {
        let (_warehouse, sink) = file_catalog_sink("flaredb").await;
        let data = tempfile::tempdir().unwrap();
        let watermark = OffsetWatermark::new("events", vec![(0, 10)]);
        for batches in [Vec::new(), vec![make_batch(&[], &[], &[])]] {
            let sealed = seal_segment(&sink, input(batches, data.path(), &watermark, None))
                .await
                .unwrap();
            assert!(sealed.is_none());
        }
        assert!(
            sink.committed_data_files("events")
                .await
                .unwrap()
                .is_empty()
        );
        assert!(!data.path().join("tables").exists());
    }

    #[tokio::test]
    async fn seal_commits_the_rows_and_leaves_no_local_parquet() {
        let (_warehouse, sink) = file_catalog_sink("flaredb").await;
        let data = tempfile::tempdir().unwrap();
        let first = make_batch(&[1, 2], &["alice", "bob"], &[9.5, 8.0]);
        let second = make_batch(&[3, 4, 5], &["carol", "dan", "eve"], &[7.5, 6.0, 9.0]);
        let meta = seal_plain(
            &sink,
            data.path(),
            "events",
            test_schema(),
            vec![first, second],
            0,
            10,
        )
        .await;

        assert_eq!(meta.id, "events__p0__o10", "deterministic segment id");
        assert_eq!(meta.row_count, 5);
        assert!(meta.size_bytes > 0);
        let location = meta.parquet_location.as_deref().expect("data file URL");
        assert_eq!(read_ids(location).len(), 5);
        let files = sink.committed_data_files("events").await.unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].url, location);
        assert_eq!(files[0].size_bytes, meta.size_bytes);
        // The segment directory exists for the sidecars but holds no data file.
        let dir = data.path().join("tables/events").join(&meta.id);
        assert!(dir.is_dir());
        assert!(!dir.join("data.parquet").exists());
    }

    #[tokio::test]
    async fn seal_sorts_the_data_file_by_the_sorted_column() {
        let (_warehouse, sink) = file_catalog_sink("flaredb").await;
        let data = tempfile::tempdir().unwrap();
        let meta = seal_with(
            &sink,
            data.path(),
            "events",
            test_schema(),
            vec![make_batch(&[5, 1, 3], &["a", "b", "c"], &[1.0, 2.0, 3.0])],
            0,
            10,
            SealIndexConfig::default(),
            SegmentWriteConfig {
                sorted_column: Some("id"),
                ..SegmentWriteConfig::default()
            },
        )
        .await;
        assert_eq!(
            read_ids(meta.parquet_location.as_deref().unwrap()),
            [1, 3, 5]
        );
    }

    #[tokio::test]
    async fn seal_records_the_hash_of_every_index_it_built() {
        let (_warehouse, sink) = file_catalog_sink("flaredb").await;
        let data = tempfile::tempdir().unwrap();
        let inverted = vec!["name".to_owned()];
        let range = vec!["id".to_owned()];
        let bloom = vec![BloomFilterColumnConfig {
            column: "name".to_owned(),
            fpp: 0.01,
            ndv: None,
        }];
        let meta = seal_with(
            &sink,
            data.path(),
            "events",
            test_schema(),
            // Not sorted: the range index is built from the batch as given.
            vec![make_batch(&[5, 1, 3], &["a", "b", "a"], &[1.0, 2.0, 3.0])],
            0,
            10,
            SealIndexConfig {
                inverted_index_columns: Some(&inverted),
                range_index_columns: Some(&range),
                ..SealIndexConfig::default()
            },
            SegmentWriteConfig {
                bloom_filter_columns: Some(&bloom),
                ..SegmentWriteConfig::default()
            },
        )
        .await;

        assert_eq!(
            meta.inverted_index_hash,
            Some(crate::catalog::compute_inverted_index_hash(&inverted)),
            "recovery rebuilds on every restart without it (FLA-122)"
        );
        assert_eq!(
            meta.bloom_filter_hash,
            Some(crate::catalog::compute_bloom_filter_hash(&bloom))
        );
        assert_eq!(
            meta.range_index_hash,
            Some(crate::catalog::compute_range_index_hash(&range))
        );
        let dir = data.path().join("tables/events").join(&meta.id);
        assert!(dir.join(inverted_index::INVERTED_INDEX_FILENAME).exists());
        let mut file = std::fs::File::open(dir.join("range_id.idx")).expect("range index");
        let bitmap = crate::range_bitmap::RangeBitmap::deserialize(&mut file).unwrap();
        // Built from the in-memory batch order [5, 1, 3].
        assert_eq!(bitmap.gt(3).iter().collect::<Vec<u32>>(), [0]);
        assert_eq!(bitmap.lte(1).iter().collect::<Vec<u32>>(), [1]);
    }

    #[tokio::test]
    async fn seal_builds_the_star_tree_and_records_its_hash_and_size() {
        let (_warehouse, sink) = file_catalog_sink("flaredb").await;
        let data = tempfile::tempdir().unwrap();
        let config = StarTreeConfig {
            dimensions_split_order: vec!["name".to_owned()],
            metric_aggregations: vec![crate::star_tree::config::MetricAggregation {
                column: "score".to_owned(),
                functions: vec![crate::star_tree::config::AggregationFunction::Sum],
            }],
            max_leaf_records: 2,
        };
        let meta = seal_with(
            &sink,
            data.path(),
            "events",
            test_schema(),
            vec![make_batch(&[1, 2, 3], &["a", "b", "a"], &[1.0, 2.0, 3.0])],
            0,
            10,
            SealIndexConfig {
                star_tree: Some(&config),
                ..SealIndexConfig::default()
            },
            SegmentWriteConfig::default(),
        )
        .await;
        let dir = data.path().join("tables/events").join(&meta.id);
        assert!(dir.join(STAR_TREE_INDEX_FILENAME).exists());
        assert!(!dir.join(format!("{STAR_TREE_INDEX_FILENAME}.tmp")).exists());
        assert_eq!(meta.index_config_hash, Some(config.config_hash()));
        assert!(meta.index_size_bytes.is_some_and(|size| size > 0));
        assert!(meta.indexed_at.is_some());
    }

    #[tokio::test]
    async fn resealing_a_committed_segment_returns_its_file_and_commits_nothing() {
        let (_warehouse, sink) = file_catalog_sink("flaredb").await;
        let data = tempfile::tempdir().unwrap();
        let rows = || vec![make_batch(&[1, 2, 3], &["a", "b", "a"], &[1.0, 2.0, 3.0])];
        let first = seal_plain(&sink, data.path(), "events", test_schema(), rows(), 0, 10).await;
        let snapshots = |table: iceberg::table::Table| table.metadata().snapshots().count();
        let before = snapshots(sink.load_owned_table("events").await.unwrap());

        let again = seal_plain(&sink, data.path(), "events", test_schema(), rows(), 0, 10).await;

        assert_eq!(again.id, first.id);
        assert_eq!(again.parquet_location, first.parquet_location);
        assert_eq!(again.size_bytes, first.size_bytes);
        assert_eq!(again.row_count, first.row_count);
        assert_eq!(sink.committed_data_files("events").await.unwrap().len(), 1);
        assert_eq!(
            snapshots(sink.load_owned_table("events").await.unwrap()),
            before,
            "a re-seal must not make a second commit"
        );
    }

    #[tokio::test]
    async fn a_failed_commit_creates_no_segment_directory() {
        let (_warehouse, sink) = file_catalog_sink("flaredb").await;
        let data = tempfile::tempdir().unwrap();
        // The native generation was dropped: the sink refuses its commits.
        sink.fence_table_generation("events", "closed-generation")
            .unwrap();
        let watermark = OffsetWatermark::new("events", vec![(0, 10)]);
        let result = seal_segment(
            &sink,
            input(
                vec![make_batch(&[1], &["a"], &[1.0])],
                data.path(),
                &watermark,
                Some("closed-generation"),
            ),
        )
        .await;
        assert!(result.is_err(), "a fenced generation must not commit");
        assert!(
            !data.path().join("tables").exists(),
            "the segment directory is created only after the commit succeeds"
        );
        assert!(
            sink.committed_data_files("events")
                .await
                .unwrap()
                .is_empty()
        );
    }
}
