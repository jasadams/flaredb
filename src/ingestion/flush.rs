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

use datafusion::parquet::file::properties::WriterProperties;
use datafusion::parquet::file::reader::FileReader;

use super::seal_resources::{SealMemory, SealPhaseTimer, spawn_seal_blocking};
use crate::catalog::{BloomFilterColumnConfig, Catalog, SegmentMetadata};

use crate::cube_index::CUBE_INDEX_FILENAME;
use crate::cube_index::builder::CubeIndexBuilder;
use crate::inverted_index;
use crate::range_bitmap::RangeBitmapBuilder;
use crate::segment::build_writer_properties;
use crate::star_tree::StarTreeConfig;
use crate::star_tree::builder::StarTreeBuilder;
use crate::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;

/// Inputs for the single-copy (M3) seal write: commit the sealed segment's rows
/// to Iceberg as the ONE data copy (no local `data.parquet`, no `tables/…`).
///
/// When `Some`, [`flush_batches_with_cube`] writes the data through the sink
/// instead of locally and records the Iceberg data-file URL as the segment's
/// `parquet_location`. `None` keeps the local-write path (M1/M2).
#[derive(Clone, Copy)]
pub struct IcebergSegmentWrite<'a> {
    /// The owned Iceberg sink that performs the single write.
    pub sink: &'a crate::iceberg_sink::IcebergSink,
    /// The offset watermark stamped into the commit's snapshot.
    pub watermark: &'a crate::iceberg_sink::OffsetWatermark,
    /// Parquet write tuning (bloom + sorted/no-dict encodings) for the copy.
    pub write_config: crate::iceberg_sink::SegmentWriteConfig<'a>,
    /// Dirty validity blobs staged before the atomic data/watermark append.
    pub validity: Option<&'a crate::shared_validity::StagedValidityDelta>,
}

impl std::fmt::Debug for IcebergSegmentWrite<'_> {
    // `IcebergSink` isn't `Debug` (holds an `Arc<dyn Catalog>`); skip it.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergSegmentWrite")
            .field("watermark", &self.watermark)
            .field("write_config", &self.write_config)
            .finish_non_exhaustive()
    }
}

/// Pick the single data file a sealed segment's commit produced.
///
/// A bounded sealed segment is exactly one Iceberg data file. The single-copy
/// native-scan model registers one catalog segment (one `parquet_location`) per
/// segment, so a rolling split into multiple files is unsupported — fail the seal
/// loudly rather than silently store one URL and lose the other files' rows.
fn single_committed_file(
    files: Vec<crate::iceberg_sink::CommittedDataFile>,
    segment_id: &str,
) -> Result<crate::iceberg_sink::CommittedDataFile> {
    match <[_]>::len(&files) {
        1 => Ok(files.into_iter().next().expect("len checked == 1")),
        0 => anyhow::bail!("single-copy: Iceberg commit for '{segment_id}' produced no data file"),
        n => anyhow::bail!(
            "single-copy: Iceberg commit for '{segment_id}' produced {n} data files; \
             one segment must be one data file (rolling split is not yet supported)"
        ),
    }
}

/// Fetch the committed data file for an already-committed segment (idempotent
/// re-seal after a crash between the Iceberg commit and the catalog write).
async fn fetch_committed_file(
    sink: &crate::iceberg_sink::IcebergSink,
    table: &str,
    segment_id: &str,
) -> Result<crate::iceberg_sink::CommittedDataFile> {
    sink.committed_data_files(table)
        .await?
        .into_iter()
        .find(|f| f.segment_id == segment_id)
        .with_context(|| {
            format!(
                "single-copy: segment '{segment_id}' reported already-committed but no \
                 matching Iceberg data file was found"
            )
        })
}

/// Concatenate frozen `RecordBatch`es into a single Parquet segment on disk.
///
/// Returns `None` when the input contains zero rows (nothing to flush).
/// Otherwise writes `{data_dir}/tables/{table_name}/{segment_id}/data.parquet`
/// and returns the corresponding `SegmentMetadata` for catalog registration.
///
/// The segment ID is derived deterministically from `{table_name}__p{partition}__o{latest_offset}`,
/// making the flush idempotent: if a crash occurs mid-flush, replaying the same
/// messages produces the same segment ID and skips already-written files.
#[allow(clippy::too_many_arguments)]
pub async fn flush_batches(
    batches: Vec<RecordBatch>,
    table_name: &str,
    data_dir: &Path,
    schema: SchemaRef,
    star_tree_config: Option<&StarTreeConfig>,
    inverted_index_columns: Option<&[String]>,
    bloom_filter_columns: Option<&[BloomFilterColumnConfig]>,
    range_index_columns: Option<&[String]>,
    sorted_column: Option<&str>,
    no_dictionary_columns: Option<&[String]>,
    partition: i32,
    latest_offset: i64,
    object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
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
        range_index_columns,
        sorted_column,
        no_dictionary_columns,
        partition,
        latest_offset,
        object_store_config,
        None,
    )
    .await
}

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
    range_index_columns: Option<&[String]>,
    sorted_column: Option<&str>,
    no_dictionary_columns: Option<&[String]>,
    partition: i32,
    latest_offset: i64,
    object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
    iceberg_write: Option<IcebergSegmentWrite<'_>>,
) -> Result<Option<SegmentMetadata>> {
    flush_batches_with_cube_and_plan(
        batches,
        table_name,
        data_dir,
        schema,
        star_tree_config,
        cube_index_config,
        inverted_index_columns,
        bloom_filter_columns,
        range_index_columns,
        sorted_column,
        no_dictionary_columns,
        partition,
        latest_offset,
        object_store_config,
        iceberg_write,
        None,
    )
    .await
}

#[expect(
    clippy::too_many_lines,
    reason = "flush orchestration is inherently sequential; splitting would scatter related logic"
)]
#[expect(
    clippy::too_many_arguments,
    reason = "same explicit flush inputs plus retained prepaid plan"
)]
pub(crate) async fn flush_batches_with_cube_and_plan(
    batches: Vec<RecordBatch>,
    table_name: &str,
    data_dir: &Path,
    schema: SchemaRef,
    star_tree_config: Option<&StarTreeConfig>,
    cube_index_config: Option<&StarTreeConfig>,
    inverted_index_columns: Option<&[String]>,
    bloom_filter_columns: Option<&[BloomFilterColumnConfig]>,
    range_index_columns: Option<&[String]>,
    sorted_column: Option<&str>,
    no_dictionary_columns: Option<&[String]>,
    partition: i32,
    latest_offset: i64,
    object_store_config: Option<&crate::object_storage::ObjectStorageConfig>,
    iceberg_write: Option<IcebergSegmentWrite<'_>>,
    registry: Option<super::pending_seal::RetainedRegistryPlan>,
) -> Result<Option<SegmentMetadata>> {
    // Fast path: nothing to write when all batches are empty.
    let row_count: usize = batches.iter().map(RecordBatch::num_rows).sum();
    if row_count == 0 {
        return Ok(None);
    }

    // Derive a deterministic segment ID from the table, partition, and offset.
    // This makes flush idempotent: replaying the same Kafka messages after a
    // crash produces the same ID, and the existing segment is skipped below.
    let segment_id = format!("{table_name}__p{partition}__o{latest_offset}");

    // Create the segment directory.
    let segment_dir = data_dir.join("tables").join(table_name).join(&segment_id);
    std::fs::create_dir_all(&segment_dir).with_context(|| {
        format!(
            "failed to create segment directory: {}",
            segment_dir.display()
        )
    })?;

    // Idempotent write: if a previous flush already wrote a valid data.parquet,
    // skip the write and return metadata from the existing file. This handles
    // the crash-after-parquet-write-but-before-catalog-update case.
    let parquet_path = segment_dir.join("data.parquet");
    if parquet_path.exists() {
        let size_bytes = std::fs::metadata(&parquet_path)
            .with_context(|| {
                format!(
                    "failed to read metadata for existing Parquet file: {}",
                    parquet_path.display()
                )
            })?
            .len();

        // Read the actual row count from the on-disk Parquet file's footer
        // metadata rather than trusting the in-memory batches (which may
        // differ from what was previously written).
        let file = std::fs::File::open(&parquet_path).with_context(|| {
            format!(
                "failed to open existing Parquet file for metadata read: {}",
                parquet_path.display()
            )
        })?;
        let reader = datafusion::parquet::file::reader::SerializedFileReader::new(file)
            .context("failed to read existing Parquet metadata")?;
        let parquet_row_count = reader.metadata().file_metadata().num_rows();
        let on_disk_row_count =
            usize::try_from(parquet_row_count).context("Parquet row count exceeds usize")?;

        tracing::info!(
            table = table_name,
            segment_id,
            size_bytes,
            row_count = on_disk_row_count,
            "segment already exists on disk, skipping write (idempotent flush)"
        );

        // Record the inverted/bloom hashes here too. This branch fires after a
        // crash that wrote data.parquet (with bloom filters inline) and
        // inverted.idx but did not persist the segment to the catalog. Without
        // recording the hashes, recovery would hit the `None` arm and rebuild
        // both indexes on every restart — the exact FLA-122 bug. Recovery's
        // inverted `Some` arm still re-checks file existence, so recording the
        // hash is safe even if inverted.idx was not yet written before the
        // crash (it will rebuild only that segment, not all of them).
        return Ok(Some(SegmentMetadata {
            id: segment_id,
            row_count: on_disk_row_count,
            size_bytes,
            created_at: Utc::now(),
            index_config_hash: None,
            index_size_bytes: None,
            indexed_at: None,
            invalid_row_count: None,
            inverted_index_hash: inverted_index_columns
                .filter(|c| !c.is_empty())
                .map(crate::catalog::compute_inverted_index_hash),
            bloom_filter_hash: bloom_filter_columns
                .filter(|c| !c.is_empty())
                .map(crate::catalog::compute_bloom_filter_hash),
            range_index_hash: None,
            parquet_location: None,
        }));
    }

    // Merge all batches into a single RecordBatch, then drop the source
    // batches to free memory before sorting.
    let concatenate_timer = SealPhaseTimer::start(table_name, "concatenate");
    let memory = SealMemory::current().with_registry(registry);
    let concatenate_bytes = batches.iter().try_fold(0usize, |bytes, batch| {
        bytes
            .checked_add(batch.get_array_memory_size())
            .context("seal concatenation size overflow")
    })?;
    let mut concatenate_reservation = memory.reserve(concatenate_bytes)?;
    let merged = concat_batches(&schema, &batches)
        .context("failed to concatenate record batches for flush")?;
    let merged = memory.claim_batch(merged, &mut concatenate_reservation)?;
    drop(concatenate_reservation);
    drop(batches);
    drop(concatenate_timer);

    // Sort by the configured column so Parquet row group stats enable pruning.
    let merged = if let Some(col_name) = sorted_column {
        let _sort_timer = SealPhaseTimer::start(table_name, "sort");
        sort_batch_by_column(&merged, col_name, &memory)?
    } else {
        merged
    };

    // Write the segment's data, then record its size + (single-copy) location.
    //
    // Three seal modes, distinguished by `iceberg_write` and `object_store_config`:
    //   M3 (Iceberg sink): write the data ONCE through the sink — no local file,
    //     no `tables/…` upload — and record the Iceberg data-file URL.
    //   M2 (object store, no sink): encode to an ephemeral spill, then upload in
    //     admitted parts. No durable local data.parquet is retained. The merged
    //     batch supplies every index; the spill exists only to bound upload RAM.
    //   M1 (local-only): write local data.parquet with admitted row-group encoding.
    //
    // The optional spool owns and removes the temporary M2 file on error or
    // cancellation. It is absent for local-only and Iceberg sink commits.
    let encode_timer = SealPhaseTimer::start(table_name, "encode_and_commit");
    let mut m2_parquet_spool: Option<tempfile::NamedTempFile> = None;
    let (size_bytes, single_write_location) = if let Some(iw) = &iceberg_write {
        let info = iw
            .sink
            .commit_segment_with_validity(
                crate::iceberg_sink::SegmentCommit {
                    table: table_name,
                    arrow_schema: schema.as_ref(),
                    batches: std::slice::from_ref(&merged),
                    segment_id: &segment_id,
                    watermark: iw.watermark,
                    schema_id: 0,
                    write_config: iw.write_config,
                },
                iw.validity,
            )
            .await
            .with_context(|| {
                format!("single-copy: Iceberg commit failed for segment '{segment_id}'")
            })?;
        // `None` = the deterministic segment id was already committed (a re-seal
        // after a crash between the commit and the catalog write) — fetch the
        // existing data file's URL/size so the catalog still records it.
        let data_file = match info {
            Some(info) => single_committed_file(info.data_files, &segment_id)?,
            None => fetch_committed_file(iw.sink, table_name, &segment_id).await?,
        };
        (data_file.size_bytes, Some(data_file.url))
    } else if object_store_config.is_some() {
        // Encode on a blocking worker into an ephemeral spill. Encoding and
        // subsequent multipart uploads have separate admitted memory quotas.
        let schema_for_write = Arc::clone(&schema);
        let merged_for_write = merged.clone();
        let bloom = bloom_filter_columns.map(<[_]>::to_vec);
        let no_dict = no_dictionary_columns.map(<[_]>::to_vec);
        let sorted = sorted_column.map(str::to_owned);
        let write_memory = memory.clone();
        let spool = spawn_seal_blocking(move || -> anyhow::Result<tempfile::NamedTempFile> {
            let mut spool =
                tempfile::NamedTempFile::new().context("create bounded seal encoding spill")?;
            let sorting =
                crate::segment::resolve_sorting_columns(&schema_for_write, sorted.as_deref());
            let props = build_writer_properties(
                bloom.as_deref(),
                sorting,
                &schema_for_write,
                sorted.as_deref(),
                no_dict.as_deref(),
            );
            super::parquet_seal::write_parquet(
                spool.as_file_mut(),
                &merged_for_write,
                props,
                &write_memory,
            )?;
            Ok(spool)
        })
        .await
        .context("M2 spill Parquet serialization task panicked")?
        .context("M2 spill Parquet serialization failed during flush")?;

        let size_bytes = spool
            .as_file()
            .metadata()
            .context("stat seal encoding spill")?
            .len();
        m2_parquet_spool = Some(spool);
        (size_bytes, None)
    } else {
        // M1 (local-only, no object store): write data.parquet into the segment
        // directory using ArrowWriter so we can pass bloom filter properties
        // (DataFusion's write_parquet does not expose per-column WriterProperties).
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
            let props = build_writer_properties(
                bloom_filter_columns,
                sorting,
                &schema,
                sorted_column,
                no_dictionary_columns,
            );
            let write_memory = memory.clone();
            let write_batch = merged.clone();
            spawn_seal_blocking(move || -> Result<()> {
                super::parquet_seal::write_parquet(file, &write_batch, props, &write_memory)?;
                file_for_sync
                    .sync_all()
                    .context("failed to fsync temp Parquet file")
            })
            .await
            .context("local seal encoder task panicked")??;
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
        (size_bytes, None)
    };

    drop(encode_timer);

    // Record the bloom filter config hash whenever bloom filters were written
    // into the Parquet above (via build_writer_properties). Without this,
    // recovery sees a `None` hash and rewrites the whole Parquet on every
    // restart even though the bloom filters are already present (FLA-122).
    let bloom_filter_hash = bloom_filter_columns
        .filter(|c| !c.is_empty())
        .map(crate::catalog::compute_bloom_filter_hash);

    // Prepare inverted index build input by zipping the two Options together.
    // Clone the batch before the star-tree/cube closures take ownership.
    let inv_build_input = inverted_index_columns
        .filter(|c| !c.is_empty())
        .map(|cols| (cols.to_vec(), merged.clone()));

    let cube_build_input = cube_index_config.map(|config| (config.clone(), merged.clone()));

    // Single-copy step 3: build the range index from the in-memory (sorted)
    // `merged` batch — the SAME batch the other sidecars + the validity bitmap are
    // built from — rather than re-reading the local `data.parquet`. Clone now,
    // before the star-tree closure below takes ownership of `merged`. This removes
    // the seal path's last dependency on a local Parquet re-read (the single copy
    // lives in Iceberg from step 4 on).
    let range_build_input = range_index_columns
        .filter(|c| !c.is_empty())
        .map(|cols| (cols.to_vec(), merged.clone()));

    // Build star-tree index inline if the table has a star-tree config.
    // The build is CPU-intensive, so run it on a blocking thread to avoid
    // starving the tokio async runtime.
    let index_timer = SealPhaseTimer::start(table_name, "index_build");
    let (index_config_hash, index_size_bytes, indexed_at) = if let Some(config) = star_tree_config {
        let index_memory = memory.clone();
        let config_clone = config.clone();
        let seg_dir = segment_dir.clone();
        let (idx_size, config_hash) =
            spawn_seal_blocking(move || -> anyhow::Result<(u64, String)> {
                let (index, _index_reservations) = StarTreeBuilder::build_with_memory(
                    &[merged],
                    &config_clone,
                    index_memory.clone(),
                )
                .context("failed to build star-tree index during flush")?;

                let tmp_path = seg_dir.join(format!("{STAR_TREE_INDEX_FILENAME}.tmp"));
                let final_path = seg_dir.join(STAR_TREE_INDEX_FILENAME);
                index
                    .write_to_with_memory(&tmp_path, &index_memory)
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
        let cube_memory = memory.clone();
        let seg_dir = segment_dir.clone();
        spawn_seal_blocking(move || -> anyhow::Result<()> {
            let schema = CubeIndexBuilder::output_schema(&cube_batch, &cube_config);
            let level_count = CubeIndexBuilder::level_count(&cube_config)?;
            let levels = (0..level_count).map(|mask| {
                let mut charge =
                    super::index_memory::cube_charge(&cube_batch, &cube_config, &cube_memory)?;
                let level = CubeIndexBuilder::build_level(&cube_batch, &cube_config, mask)
                    .context("failed to build cube rollup during flush")?;
                cube_memory.claim_batch(level, &mut charge)
            });

            let cube_final = seg_dir.join(CUBE_INDEX_FILENAME);
            let cube_tmp = seg_dir.join(format!("{CUBE_INDEX_FILENAME}.tmp"));
            let file = std::fs::File::create(&cube_tmp).with_context(|| {
                format!("failed to create temp cube parquet: {}", cube_tmp.display())
            })?;
            let file_for_sync = file
                .try_clone()
                .context("failed to clone file handle for cube fsync")?;
            super::parquet_seal::write_parquet_batches(
                file,
                schema,
                WriterProperties::default(),
                levels,
                &cube_memory,
            )
            .context("failed to write admitted cube rollups")?;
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

    // Build inverted index if columns are configured. Record the config hash so
    // recovery recognizes the on-disk inverted.idx as valid and skips a needless
    // rebuild on restart (FLA-122).
    let inverted_index_hash = if let Some((inv_cols, batch)) = inv_build_input {
        let inverted_memory = memory.clone();
        let seg_dir = segment_dir.clone();
        let hash = crate::catalog::compute_inverted_index_hash(&inv_cols);
        spawn_seal_blocking(move || -> anyhow::Result<()> {
            let _index_charge =
                super::index_memory::inverted_charge(&batch, &inv_cols, &inverted_memory)?;
            inverted_index::build_and_write(&seg_dir, &[batch], &inv_cols)
        })
        .await
        .context("inverted index build task panicked")?
        .context("inverted index build failed during flush")?;
        Some(hash)
    } else {
        None
    };

    // Build range index if columns are configured (from the in-memory batch —
    // see `range_build_input` above).
    if let Some((ri_cols, batch)) = range_build_input {
        let range_memory = memory.clone();
        let seg_dir = segment_dir.clone();
        spawn_seal_blocking(move || -> anyhow::Result<()> {
            build_range_indexes_with_memory(&[batch], &seg_dir, &ri_cols, &range_memory)
        })
        .await
        .context("range index build task panicked")?
        .context("range index build failed during flush")?;
    }

    drop(index_timer);
    let mut meta = SegmentMetadata {
        id: segment_id,
        row_count,
        size_bytes,
        created_at: Utc::now(),
        index_config_hash,
        index_size_bytes,
        indexed_at,
        invalid_row_count: None,
        inverted_index_hash,
        bloom_filter_hash,
        range_index_hash: None,
        // M3 single-copy already recorded the Iceberg data-file URL; M2 sets the
        // s3:// URL in the upload block below; M1 leaves it `None` (local file).
        parquet_location: single_write_location,
    };

    // M2 (S3 without an Iceberg sink): upload the ephemeral Parquet spill to
    // `tables/…` and record its remote location. NO local `data.parquet` was ever
    // written on this path, so there is nothing to read from disk and nothing to
    // remove later. Skipped for M3 (`parquet_location` already points at the
    // Iceberg copy) and M1 (no object store — the local file is the durable copy).
    // No fallback: if the PUT fails we return an error and the segment is not
    // registered.
    if let Some(spool) = m2_parquet_spool {
        let _upload_timer = SealPhaseTimer::start(table_name, "upload");
        let config = object_store_config
            .context("M2 produced a Parquet spill but no object_store_config")?;
        let key = config.segment_key(table_name, &meta.id);
        let s3_url = config.segment_url(table_name, &meta.id);
        super::parquet_seal::upload_spool(config, &key, spool, &memory)
            .await
            .with_context(|| {
                format!(
                    "failed to upload flushed segment '{}' to S3 (key: {key})",
                    meta.id
                )
            })?;
        meta.parquet_location = Some(s3_url);
        tracing::info!(
            segment_id = %meta.id,
            key = %key,
            size_bytes = meta.size_bytes,
            "flushed segment Parquet written directly to S3 (no local copy)"
        );
    }

    Ok(Some(meta))
}

/// Pattern matching deterministic segment IDs: `{table}__p{digit+}__o{digit+}`.
///
/// Uses double-underscore separators (`__p`, `__o`) to avoid false positives
/// from table names that contain single underscores.
///
/// Used by reconciliation to distinguish deterministic segments from legacy
/// ULID-named ones.
fn is_deterministic_segment_id(table_name: &str, dir_name: &str) -> bool {
    let prefix = format!("{table_name}__p");
    let Some(rest) = dir_name.strip_prefix(&prefix) else {
        return false;
    };
    // rest should be: {digits}__o{digits}
    let Some(o_pos) = rest.find("__o") else {
        return false;
    };
    let partition_part = &rest[..o_pos];
    let offset_part = &rest[o_pos + 3..];
    !partition_part.is_empty()
        && partition_part.chars().all(|c| c.is_ascii_digit())
        && !offset_part.is_empty()
        && offset_part.chars().all(|c| c.is_ascii_digit())
}

/// Scan a table's segment directory and clean up orphaned segments left by
/// incomplete flushes.
///
/// **Deterministic segments** (`{table}__p\d+__o\d+`) that are NOT in the
/// catalog are removed — they represent a flush that wrote the directory but
/// crashed before the catalog was updated. Since the flush is idempotent,
/// replaying from the Kafka offset will recreate them cleanly.
///
/// **Legacy ULID-named segments** are left untouched.
///
/// Additionally, any `.parquet.tmp` or `*.tmp` files inside segment
/// directories are deleted (leftovers from the atomic tmp+rename write
/// pattern after a crash mid-write).
pub fn reconcile_orphaned_segments(
    data_dir: &Path,
    table_name: &str,
    catalog: &Catalog,
) -> Result<()> {
    let table_dir = data_dir.join("tables").join(table_name);
    if !table_dir.exists() {
        return Ok(());
    }

    // Collect the set of segment IDs currently registered in the catalog.
    let catalog_ids: std::collections::HashSet<&str> = catalog
        .get_table(table_name)
        .map(|t| t.segments().iter().map(|s| s.id.as_str()).collect())
        .unwrap_or_default();

    let entries = std::fs::read_dir(&table_dir).with_context(|| {
        format!(
            "failed to read table directory for reconciliation: {}",
            table_dir.display()
        )
    })?;

    for entry in entries {
        let entry = entry.with_context(|| {
            format!("failed to read directory entry in: {}", table_dir.display())
        })?;
        let file_type = entry
            .file_type()
            .with_context(|| format!("failed to get file type for: {}", entry.path().display()))?;

        if !file_type.is_dir() {
            // Clean up stray tmp files at the table level.
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            if name_str.ends_with(".tmp") {
                tracing::info!(
                    table = table_name,
                    file = %entry.path().display(),
                    "removing stray tmp file during reconciliation"
                );
                std::fs::remove_file(entry.path()).with_context(|| {
                    format!("failed to remove tmp file: {}", entry.path().display())
                })?;
            }
            continue;
        }

        let dir_name = entry.file_name();
        let dir_name_str = dir_name.to_string_lossy();
        let segment_path = entry.path();

        // Clean up any .tmp files inside this segment directory regardless
        // of whether it's deterministic or legacy.
        clean_tmp_files_in_dir(&segment_path)?;

        // Only process deterministic-named segments for orphan deletion.
        if is_deterministic_segment_id(table_name, &dir_name_str)
            && !catalog_ids.contains(dir_name_str.as_ref())
        {
            tracing::info!(
                table = table_name,
                segment_id = %dir_name_str,
                "removing orphaned deterministic segment not in catalog"
            );
            std::fs::remove_dir_all(&segment_path).with_context(|| {
                format!(
                    "failed to remove orphaned segment directory: {}",
                    segment_path.display()
                )
            })?;
        }
    }

    Ok(())
}

/// Delete all `*.tmp` files inside a single directory (non-recursive).
fn clean_tmp_files_in_dir(dir: &Path) -> Result<()> {
    let entries = match std::fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => {
            return Err(e).with_context(|| {
                format!(
                    "failed to read segment directory for tmp cleanup: {}",
                    dir.display()
                )
            });
        }
    };

    for entry in entries {
        let entry = entry
            .with_context(|| format!("failed to read directory entry in: {}", dir.display()))?;
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str.ends_with(".tmp") {
            tracing::info!(
                file = %entry.path().display(),
                "removing tmp file during reconciliation"
            );
            std::fs::remove_file(entry.path()).with_context(|| {
                format!("failed to remove tmp file: {}", entry.path().display())
            })?;
        }
    }
    Ok(())
}

fn sort_batch_by_column(
    batch: &RecordBatch,
    column_name: &str,
    memory: &SealMemory,
) -> Result<RecordBatch> {
    let col_idx = batch
        .schema()
        .index_of(column_name)
        .with_context(|| format!("sorted column '{column_name}' not found in batch schema"))?;
    // Index-only unstable sorting uses constant stack scratch. Break ties by
    // source position to preserve row order without a second merge buffer.
    let index_bytes = batch
        .num_rows()
        .checked_mul(std::mem::size_of::<u32>())
        .context("seal sort index size overflow")?;
    let _indices_reservation = memory.reserve(index_bytes)?;
    let mut output_reservation = memory.reserve(batch.get_array_memory_size())?;
    let row_count =
        u32::try_from(batch.num_rows()).context("seal sort exceeds u32 row address space")?;
    let sort_column = datafusion::arrow::compute::SortColumn {
        values: Arc::clone(batch.column(col_idx)),
        options: None,
    };
    let comparator =
        datafusion::arrow::compute::kernels::sort::LexicographicalComparator::try_new(&[
            sort_column,
        ])
        .context("construct seal sort comparator")?;
    let mut positions: Vec<u32> = (0..row_count).collect();
    positions.sort_unstable_by(|left, right| {
        comparator
            .compare(*left as usize, *right as usize)
            .then_with(|| left.cmp(right))
    });
    let indices = datafusion::arrow::array::UInt32Array::from(positions);
    let sorted_columns: Vec<Arc<dyn datafusion::arrow::array::Array>> = batch
        .columns()
        .iter()
        .map(|col| datafusion::arrow::compute::take(col.as_ref(), &indices, None))
        .collect::<std::result::Result<Vec<_>, _>>()
        .context("failed to reorder columns by sort indices")?;
    let sorted = RecordBatch::try_new(batch.schema(), sorted_columns)
        .context("failed to construct sorted RecordBatch")?;
    memory.claim_batch(sorted, &mut output_reservation)
}

/// Build range indexes for the specified columns from a Parquet file.
///
/// Reads each column's Int64 values from the Parquet file, constructs a
/// `RangeBitmap` for each, and writes `{column}.idx` atomically (tmp + fsync +
/// rename).
pub fn build_range_indexes(
    parquet_path: &std::path::Path,
    segment_dir: &std::path::Path,
    columns: &[String],
) -> Result<()> {
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let file = std::fs::File::open(parquet_path).with_context(|| {
        format!(
            "failed to open Parquet for range index: {}",
            parquet_path.display()
        )
    })?;
    let reader_builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .context("failed to create Parquet reader for range index")?;
    let reader = reader_builder
        .build()
        .context("failed to build Parquet reader for range index")?;

    // Collect all batches and find max values per column.
    let mut all_batches = Vec::new();
    for batch_result in reader {
        let batch = batch_result.context("failed to read batch for range index")?;
        all_batches.push(batch);
    }

    build_range_indexes_from_batches(&all_batches, segment_dir, columns)
}

/// Build range indexes from in-memory record batches (no file read).
///
/// Used by the background indexer for S3-backed segments, whose Parquet is
/// streamed from object storage into memory rather than copied to local disk.
pub fn build_range_indexes_from_batches(
    all_batches: &[RecordBatch],
    segment_dir: &std::path::Path,
    columns: &[String],
) -> Result<()> {
    build_range_indexes_with_memory(all_batches, segment_dir, columns, &SealMemory::current())
}

fn build_range_indexes_with_memory(
    all_batches: &[RecordBatch],
    segment_dir: &std::path::Path,
    columns: &[String],
    memory: &SealMemory,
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

        let rows = all_batches.iter().try_fold(0usize, |rows, batch| {
            rows.checked_add(batch.num_rows())
                .context("range index row count overflow")
        })?;
        let _index_charge =
            super::index_memory::range_charge(rows, 64 - max_value.leading_zeros(), memory)?;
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
            None,
            None,
            0,
            100,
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

        // Verify deterministic segment ID format.
        assert_eq!(
            metadata.id, "users__p0__o100",
            "segment ID should be deterministic from table/partition/offset"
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
            None,
            None,
            0,
            0,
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
            None,
            None,
            0,
            0,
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
            None,
            None,
            0,
            0,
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
            None,
            None,
            0,
            0,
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
            None,
            None,
            0,
            0,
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
            None,
            Some("id"),
            None,
            0,
            0,
            None,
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

    // -----------------------------------------------------------------------
    // New tests for FLA-21: deterministic segment IDs + idempotent flush
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn deterministic_segment_id_from_partition_and_offset() {
        let tmp = TempDir::new().expect("should create temp dir");
        let schema = test_schema();

        let batch = make_batch(&schema, &[1, 2], &["a", "b"], &[1.0, 2.0]);
        let meta = flush_batches(
            vec![batch],
            "events",
            tmp.path(),
            Arc::clone(&schema),
            None,
            None,
            None,
            None,
            None,
            None,
            3,
            42,
            None,
        )
        .await
        .expect("flush should succeed")
        .expect("should return Some");

        assert_eq!(
            meta.id, "events__p3__o42",
            "segment ID should encode table, partition, and offset"
        );

        // Verify the same params produce the same ID (determinism).
        // We can't flush again to the same dir because it already exists,
        // but we can verify the format is deterministic by construction.
        let expected_id = format!("events__p{}__o{}", 3, 42);
        assert_eq!(meta.id, expected_id);
    }

    #[tokio::test]
    async fn idempotent_flush_skips_existing_segment() {
        let tmp = TempDir::new().expect("should create temp dir");
        let schema = test_schema();

        let batch1 = make_batch(&schema, &[1, 2], &["a", "b"], &[1.0, 2.0]);
        let meta1 = flush_batches(
            vec![batch1],
            "events",
            tmp.path(),
            Arc::clone(&schema),
            None,
            None,
            None,
            None,
            None,
            None,
            0,
            100,
            None,
        )
        .await
        .expect("first flush should succeed")
        .expect("should return Some");

        assert_eq!(meta1.id, "events__p0__o100");
        let original_size = meta1.size_bytes;

        // Flush again with same partition/offset — should skip the write.
        let batch2 = make_batch(&schema, &[1, 2], &["a", "b"], &[1.0, 2.0]);
        let meta2 = flush_batches(
            vec![batch2],
            "events",
            tmp.path(),
            Arc::clone(&schema),
            None,
            None,
            None,
            None,
            None,
            None,
            0,
            100,
            None,
        )
        .await
        .expect("second flush should succeed (idempotent)")
        .expect("should return Some");

        assert_eq!(
            meta2.id, "events__p0__o100",
            "idempotent flush should return same segment ID"
        );
        assert_eq!(
            meta2.size_bytes, original_size,
            "idempotent flush should return same file size"
        );
    }

    #[test]
    fn idempotent_catalog_add_skips_duplicate() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load catalog");

        let schema = test_schema();
        catalog
            .create_table("events", Arc::clone(&schema))
            .expect("create_table should succeed");

        let seg = SegmentMetadata {
            id: "events__p0__o100".to_owned(),
            row_count: 10,
            size_bytes: 1024,
            created_at: Utc::now(),
            index_config_hash: None,
            index_size_bytes: None,
            indexed_at: None,
            invalid_row_count: None,
            inverted_index_hash: None,
            bloom_filter_hash: None,
            range_index_hash: None,
            parquet_location: None,
        };

        // Add once.
        catalog
            .add_segment("events", seg.clone())
            .expect("first add should succeed");
        assert_eq!(
            catalog.get_table("events").unwrap().segments().len(),
            1,
            "should have 1 segment"
        );

        // Add again — should be a no-op.
        catalog
            .add_segment("events", seg)
            .expect("duplicate add should succeed (idempotent)");
        assert_eq!(
            catalog.get_table("events").unwrap().segments().len(),
            1,
            "should still have 1 segment after duplicate add"
        );
    }

    #[test]
    fn reconcile_removes_orphaned_deterministic_segments() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load catalog");

        let schema = test_schema();
        catalog
            .create_table("events", Arc::clone(&schema))
            .expect("create_table should succeed");

        // Register one segment in the catalog.
        let registered = SegmentMetadata {
            id: "events__p0__o100".to_owned(),
            row_count: 5,
            size_bytes: 512,
            created_at: Utc::now(),
            index_config_hash: None,
            index_size_bytes: None,
            indexed_at: None,
            invalid_row_count: None,
            inverted_index_hash: None,
            bloom_filter_hash: None,
            range_index_hash: None,
            parquet_location: None,
        };
        catalog
            .add_segment("events", registered)
            .expect("add should succeed");

        let table_dir = tmp.path().join("tables").join("events");
        std::fs::create_dir_all(&table_dir).expect("create table dir");

        // Create the registered segment dir on disk.
        std::fs::create_dir_all(table_dir.join("events__p0__o100")).expect("create registered dir");

        // Create an orphaned deterministic segment (not in catalog).
        std::fs::create_dir_all(table_dir.join("events__p0__o200")).expect("create orphan dir");

        // Create a legacy ULID-named segment (should be left alone).
        let ulid_name = ulid::Ulid::new().to_string();
        std::fs::create_dir_all(table_dir.join(&ulid_name)).expect("create ULID dir");

        reconcile_orphaned_segments(tmp.path(), "events", &catalog)
            .expect("reconcile should succeed");

        // Registered segment should still exist.
        assert!(
            table_dir.join("events__p0__o100").exists(),
            "registered segment should not be deleted"
        );

        // Orphaned deterministic segment should be deleted.
        assert!(
            !table_dir.join("events__p0__o200").exists(),
            "orphaned deterministic segment should be deleted"
        );

        // Legacy ULID segment should still exist.
        assert!(
            table_dir.join(&ulid_name).exists(),
            "legacy ULID segment should not be deleted"
        );
    }

    #[test]
    fn reconcile_cleans_tmp_files_in_segment_dirs() {
        let tmp = TempDir::new().expect("should create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("should load catalog");

        let table_dir = tmp.path().join("tables").join("events");

        // Create a ULID segment dir with tmp files inside.
        let ulid_name = ulid::Ulid::new().to_string();
        let seg_dir = table_dir.join(&ulid_name);
        std::fs::create_dir_all(&seg_dir).expect("create seg dir");
        std::fs::write(seg_dir.join("data.parquet.tmp"), b"incomplete").expect("write tmp");
        std::fs::write(seg_dir.join("startree.idx.tmp"), b"incomplete").expect("write idx tmp");
        std::fs::write(seg_dir.join("data.parquet"), b"valid").expect("write parquet");

        reconcile_orphaned_segments(tmp.path(), "events", &catalog)
            .expect("reconcile should succeed");

        // tmp files should be deleted.
        assert!(
            !seg_dir.join("data.parquet.tmp").exists(),
            "data.parquet.tmp should be cleaned up"
        );
        assert!(
            !seg_dir.join("startree.idx.tmp").exists(),
            "startree.idx.tmp should be cleaned up"
        );
        // Valid files should remain.
        assert!(
            seg_dir.join("data.parquet").exists(),
            "data.parquet should not be deleted"
        );
    }

    #[test]
    fn is_deterministic_segment_id_matches_correctly() {
        // Valid patterns.
        assert!(is_deterministic_segment_id("events", "events__p0__o100"));
        assert!(is_deterministic_segment_id("events", "events__p3__o42"));
        assert!(is_deterministic_segment_id(
            "my_table",
            "my_table__p12__o999"
        ));

        // ULID should not match.
        assert!(!is_deterministic_segment_id(
            "events",
            "01HFZXM8N9Y5D3KGQR3B7W6P4E"
        ));

        // Wrong table prefix.
        assert!(!is_deterministic_segment_id("events", "other__p0__o100"));

        // Single-underscore separator should not match (old format).
        assert!(!is_deterministic_segment_id("events", "events_p0_o100"));

        // Missing offset.
        assert!(!is_deterministic_segment_id("events", "events__p0"));

        // Non-numeric partition.
        assert!(!is_deterministic_segment_id("events", "events__pA__o100"));

        // Empty partition.
        assert!(!is_deterministic_segment_id("events", "events__p__o100"));

        // Empty offset.
        assert!(!is_deterministic_segment_id("events", "events__p0__o"));
    }

    /// FLA-122 root-cause reproduction: the live flush path builds the
    /// inverted index file inline, so the metadata it returns (and that gets
    /// persisted to the catalog) MUST record the matching `inverted_index_hash`.
    /// Otherwise recovery sees `None` and rebuilds the index on every restart
    /// even though `inverted.idx` is already on disk and the config is unchanged.
    #[tokio::test]
    async fn flush_records_inverted_index_hash_when_built_inline() {
        let tmp = TempDir::new().expect("temp dir");
        let schema = test_schema();
        let batch = make_batch(&schema, &[1, 2, 3], &["a", "b", "a"], &[1.0, 2.0, 3.0]);

        let inverted_columns = vec!["name".to_owned()];
        let meta = flush_batches(
            vec![batch],
            "events",
            tmp.path(),
            Arc::clone(&schema),
            None,
            Some(&inverted_columns),
            None,
            None,
            None,
            None,
            0,
            10,
            None,
        )
        .await
        .expect("flush should succeed")
        .expect("non-empty batch returns Some");

        // The index file was built inline on disk.
        let seg_dir = tmp.path().join("tables").join("events").join(&meta.id);
        assert!(
            seg_dir
                .join(inverted_index::INVERTED_INDEX_FILENAME)
                .exists(),
            "flush must build inverted.idx inline"
        );

        // The hash MUST be recorded so recovery can skip the rebuild.
        let expected = crate::catalog::compute_inverted_index_hash(&inverted_columns);
        assert_eq!(
            meta.inverted_index_hash.as_deref(),
            Some(expected.as_str()),
            "flush built inverted.idx but did not record its hash — recovery will \
             rebuild on every restart (FLA-122)"
        );
    }

    /// Single-copy step 3: the seal path builds the range index from the
    /// in-memory (sorted) batch, not by re-reading the local `data.parquet`. With
    /// no `sorted_column`, the batch keeps input order `id = [5, 1, 3]`, so the
    /// range index answers predicates by those exact row positions — proving it
    /// was built from the batch in the correct order (a wrong source/order fails).
    #[tokio::test]
    async fn flush_builds_range_index_from_in_memory_batch() {
        let tmp = TempDir::new().expect("temp dir");
        let schema = test_schema();
        let batch = make_batch(&schema, &[5, 1, 3], &["a", "b", "c"], &[1.0, 2.0, 3.0]);

        let range_cols = vec!["id".to_owned()];
        let meta = flush_batches(
            vec![batch],
            "events",
            tmp.path(),
            Arc::clone(&schema),
            None,
            None,
            None,
            Some(&range_cols),
            None,
            None,
            0,
            10,
            None,
        )
        .await
        .expect("flush should succeed")
        .expect("non-empty batch returns Some");

        let seg_dir = tmp.path().join("tables").join("events").join(&meta.id);
        let idx_path = seg_dir.join("range_id.idx");
        assert!(
            idx_path.exists(),
            "flush must build the range index inline from the in-memory batch"
        );

        // Built from the batch (order [5, 1, 3]): id > 3 → row 0; id <= 1 → row 1.
        let mut f = std::fs::File::open(&idx_path).expect("open range index");
        let rb = crate::range_bitmap::RangeBitmap::deserialize(&mut f).expect("deserialize");
        assert_eq!(
            rb.gt(3).iter().collect::<Vec<u32>>(),
            vec![0],
            "id > 3 must select row 0 (id=5) — batch-order positions"
        );
        assert_eq!(
            rb.lte(1).iter().collect::<Vec<u32>>(),
            vec![1],
            "id <= 1 must select row 1 (id=1) — batch-order positions"
        );
    }

    /// Single-copy step 4.1b: with an `IcebergSegmentWrite` (M3), the seal writes
    /// the data ONCE to Iceberg — no local `data.parquet`, no `tables/…` upload —
    /// and records the Iceberg data-file URL as `parquet_location`. Container-free
    /// over a `MemoryCatalog` + tempdir warehouse.
    #[tokio::test]
    async fn m3_single_write_commits_to_iceberg_without_local_parquet() {
        use std::collections::HashMap;

        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
        use iceberg::{Catalog, CatalogBuilder};

        let warehouse = TempDir::new().expect("warehouse");
        let memcat: Arc<dyn Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "owned",
                    HashMap::from([(
                        MEMORY_CATALOG_WAREHOUSE.to_owned(),
                        warehouse.path().to_str().expect("utf8").to_owned(),
                    )]),
                )
                .await
                .expect("memory catalog"),
        );
        let sink = crate::iceberg_sink::IcebergSink::with_catalog(memcat, "flaredb");

        let data_dir = TempDir::new().expect("data dir");
        let schema = test_schema();
        let batch = make_batch(&schema, &[1, 2, 3], &["a", "b", "c"], &[1.0, 2.0, 3.0]);
        let watermark = crate::iceberg_sink::OffsetWatermark::new("events", vec![(0, 30)]);
        let iceberg_write = IcebergSegmentWrite {
            validity: None,
            sink: &sink,
            watermark: &watermark,
            write_config: crate::iceberg_sink::SegmentWriteConfig::default(),
        };

        let meta = flush_batches_with_cube(
            vec![batch],
            "events",
            data_dir.path(),
            Arc::clone(&schema),
            None, // star_tree_config
            None, // cube_index_config
            None, // inverted_index_columns
            None, // bloom_filter_columns
            None, // range_index_columns
            None, // sorted_column
            None, // no_dictionary_columns
            0,
            30,
            None, // object_store_config
            Some(iceberg_write),
        )
        .await
        .expect("flush should succeed")
        .expect("non-empty batch returns Some");

        // The single copy lives in Iceberg — `parquet_location` points there.
        let loc = meta
            .parquet_location
            .clone()
            .expect("M3 must record the Iceberg data-file URL");
        assert!(
            loc.ends_with(".parquet"),
            "parquet_location must be the Iceberg data file: {loc}"
        );

        // NO local data.parquet was written.
        let local = data_dir
            .path()
            .join("tables")
            .join("events")
            .join(&meta.id)
            .join("data.parquet");
        assert!(
            !local.exists(),
            "M3 single-write must not write a local data.parquet"
        );

        // The rows are committed to Iceberg as exactly one data file for this seg.
        let files = sink.committed_data_files("events").await.expect("files");
        assert_eq!(
            files.len(),
            1,
            "one Iceberg data file for the sealed segment"
        );
        assert_eq!(files[0].segment_id, meta.id);
        assert_eq!(files[0].url, loc);
        assert_eq!(meta.row_count, 3);
    }

    /// FLA-122 root-cause reproduction for bloom: the live flush writes bloom
    /// filters into the Parquet inline, so the returned metadata MUST record the
    /// matching `bloom_filter_hash`.
    #[tokio::test]
    async fn flush_records_bloom_filter_hash_when_written_inline() {
        let tmp = TempDir::new().expect("temp dir");
        let schema = test_schema();
        let batch = make_batch(&schema, &[1, 2, 3], &["a", "b", "a"], &[1.0, 2.0, 3.0]);

        let bloom_configs = vec![BloomFilterColumnConfig {
            column: "name".to_owned(),
            fpp: 0.01,
            ndv: None,
        }];
        let meta = flush_batches(
            vec![batch],
            "events",
            tmp.path(),
            Arc::clone(&schema),
            None,
            None,
            Some(&bloom_configs),
            None,
            None,
            None,
            0,
            10,
            None,
        )
        .await
        .expect("flush should succeed")
        .expect("non-empty batch returns Some");

        let expected = crate::catalog::compute_bloom_filter_hash(&bloom_configs);
        assert_eq!(
            meta.bloom_filter_hash.as_deref(),
            Some(expected.as_str()),
            "flush wrote bloom filters into Parquet but did not record their hash — \
             recovery will rewrite the Parquet on every restart (FLA-122)"
        );
    }

    /// FLA-122 idempotent-replay path: when `data.parquet` already exists from a
    /// crash-after-write-before-catalog-commit, flush takes the early-return
    /// branch. That branch MUST also record the inverted/bloom hashes, otherwise
    /// the replayed segment is committed with `None` hashes and recovery rebuilds
    /// both indexes on every restart — the same bug, via a different code path.
    #[tokio::test]
    async fn idempotent_flush_records_inverted_and_bloom_hashes() {
        let tmp = TempDir::new().expect("temp dir");
        let schema = test_schema();
        let inverted_columns = vec!["name".to_owned()];
        let bloom_configs = vec![BloomFilterColumnConfig {
            column: "name".to_owned(),
            fpp: 0.01,
            ndv: None,
        }];

        // First flush writes data.parquet (+ inverted.idx, + inline bloom).
        let first = flush_batches(
            vec![make_batch(
                &schema,
                &[1, 2, 3],
                &["a", "b", "a"],
                &[1.0, 2.0, 3.0],
            )],
            "events",
            tmp.path(),
            Arc::clone(&schema),
            None,
            Some(&inverted_columns),
            Some(&bloom_configs),
            None,
            None,
            None,
            0,
            10,
            None,
        )
        .await
        .expect("first flush should succeed")
        .expect("non-empty batch returns Some");

        // Second flush at the same offset hits the idempotent early-return
        // branch because data.parquet already exists on disk.
        let second = flush_batches(
            vec![make_batch(
                &schema,
                &[1, 2, 3],
                &["a", "b", "a"],
                &[1.0, 2.0, 3.0],
            )],
            "events",
            tmp.path(),
            Arc::clone(&schema),
            None,
            Some(&inverted_columns),
            Some(&bloom_configs),
            None,
            None,
            None,
            0,
            10,
            None,
        )
        .await
        .expect("idempotent flush should succeed")
        .expect("non-empty batch returns Some");

        assert_eq!(
            second.id, first.id,
            "idempotent flush must return the same segment id"
        );
        let expected_inverted = crate::catalog::compute_inverted_index_hash(&inverted_columns);
        let expected_bloom = crate::catalog::compute_bloom_filter_hash(&bloom_configs);
        assert_eq!(
            second.inverted_index_hash.as_deref(),
            Some(expected_inverted.as_str()),
            "idempotent early-return must record inverted_index_hash (FLA-122)"
        );
        assert_eq!(
            second.bloom_filter_hash.as_deref(),
            Some(expected_bloom.as_str()),
            "idempotent early-return must record bloom_filter_hash (FLA-122)"
        );
    }

    // -----------------------------------------------------------------------
    // FLA-125: M2 seal writes the Parquet directly to object storage with no
    // local data.parquet (or .tmp) ever created.
    // -----------------------------------------------------------------------

    /// Build an in-memory (`memory://`) object storage config with a unique
    /// bucket so the process-global store cache hands each test its own backend.
    /// Reusing the SAME config in the assertions returns the same store.
    fn in_memory_config(tag: &str) -> crate::object_storage::ObjectStorageConfig {
        crate::object_storage::ObjectStorageConfig {
            endpoint: crate::object_storage::IN_MEMORY_ENDPOINT.to_owned(),
            bucket: format!("fla125-{tag}-{}", std::process::id()),
            access_key_id: "test".to_owned(),
            secret_access_key: "test".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        }
    }

    /// M2 seal (object store configured, NO Iceberg sink): the merged Parquet is
    /// encoded through an ephemeral spill and uploaded to object storage. NO durable local
    /// `data.parquet` (or `.tmp`) is ever written, `parquet_location` is the
    /// s3:// URL, and `size_bytes` equals the uploaded object's byte length.
    #[tokio::test]
    async fn m2_seal_writes_parquet_to_object_store_without_local_file() {
        let tmp = TempDir::new().expect("temp dir");
        let schema = test_schema();
        let batch = make_batch(&schema, &[1, 2, 3], &["a", "b", "c"], &[1.0, 2.0, 3.0]);

        let config = in_memory_config("noLocal");
        let meta = flush_batches(
            vec![batch],
            "events",
            tmp.path(),
            Arc::clone(&schema),
            None,
            None,
            None,
            None,
            None,
            None,
            0,
            10,
            Some(&config),
        )
        .await
        .expect("M2 flush should succeed")
        .expect("non-empty batch returns Some");

        let seg_dir = tmp.path().join("tables").join("events").join(&meta.id);
        let local = seg_dir.join("data.parquet");
        let local_tmp = seg_dir.join("data.parquet.tmp");
        assert!(
            !local.exists(),
            "M2 seal must NOT write a local data.parquet ({})",
            local.display()
        );
        assert!(
            !local_tmp.exists(),
            "M2 seal must NOT write a local data.parquet.tmp ({})",
            local_tmp.display()
        );

        // The object IS present in the store and parquet_location points at it.
        let expected_url = config.segment_url("events", &meta.id);
        assert_eq!(
            meta.parquet_location.as_deref(),
            Some(expected_url.as_str()),
            "M2 seal must record the s3:// segment URL as parquet_location"
        );
        let key = config.segment_key("events", &meta.id);
        assert!(
            crate::object_storage::object_exists(&config, &key)
                .await
                .expect("object_exists should not error"),
            "M2 seal must PUT the segment Parquet to object storage at key '{key}'"
        );

        // size_bytes equals the uploaded object's byte length.
        let bytes = crate::object_storage::get_object_bytes(&config, &key)
            .await
            .expect("download uploaded Parquet");
        assert_eq!(
            meta.size_bytes,
            bytes.len() as u64,
            "size_bytes must equal the uploaded object's byte length"
        );
    }

    /// M1 seal (NO object store config) is unchanged: it still writes a local
    /// `data.parquet`, and that Parquet carries the configured bloom filters.
    #[tokio::test]
    async fn m1_seal_still_writes_local_parquet_with_bloom() {
        let tmp = TempDir::new().expect("temp dir");
        let schema = test_schema();
        let batch = make_batch(&schema, &[1, 2, 3], &["a", "b", "a"], &[1.0, 2.0, 3.0]);

        let bloom_configs = vec![BloomFilterColumnConfig {
            column: "name".to_owned(),
            fpp: 0.01,
            ndv: None,
        }];
        let meta = flush_batches(
            vec![batch],
            "events",
            tmp.path(),
            Arc::clone(&schema),
            None,
            None,
            Some(&bloom_configs),
            None,
            None,
            None,
            0,
            10,
            None, // M1: no object store
        )
        .await
        .expect("M1 flush should succeed")
        .expect("non-empty batch returns Some");

        let seg_dir = tmp.path().join("tables").join("events").join(&meta.id);
        let local = seg_dir.join("data.parquet");
        assert!(
            local.exists(),
            "M1 seal must write a local data.parquet ({})",
            local.display()
        );
        assert!(
            meta.parquet_location.is_none(),
            "M1 seal must not record a remote parquet_location"
        );
        assert_bloom_present(&local, "name");
    }

    /// M2 seal still builds all index sidecars (star-tree, inverted, range) and
    /// the uploaded Parquet carries inline bloom filters — proving the index
    /// builds run against the in-memory `merged` batch, not a local file.
    #[tokio::test]
    async fn m2_seal_builds_indexes_and_uploads_bloom_parquet() {
        let tmp = TempDir::new().expect("temp dir");
        let schema = test_schema();
        let batch = make_batch(
            &schema,
            &[1, 2, 3, 4],
            &["a", "b", "a", "c"],
            &[1.0, 2.0, 3.0, 4.0],
        );

        let star_tree_config = StarTreeConfig {
            dimensions_split_order: vec!["name".to_owned()],
            metric_aggregations: vec![crate::star_tree::config::MetricAggregation {
                column: "score".to_owned(),
                functions: vec![crate::star_tree::config::AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };
        let inverted_columns = vec!["name".to_owned()];
        let range_columns = vec!["id".to_owned()];
        let bloom_configs = vec![BloomFilterColumnConfig {
            column: "name".to_owned(),
            fpp: 0.01,
            ndv: None,
        }];

        let config = in_memory_config("indexes");
        let meta = flush_batches(
            vec![batch],
            "events",
            tmp.path(),
            Arc::clone(&schema),
            Some(&star_tree_config),
            Some(&inverted_columns),
            Some(&bloom_configs),
            Some(&range_columns),
            None,
            None,
            0,
            10,
            Some(&config),
        )
        .await
        .expect("M2 flush should succeed")
        .expect("non-empty batch returns Some");

        // No local Parquet, but all sidecar indexes are present locally.
        let seg_dir = tmp.path().join("tables").join("events").join(&meta.id);
        assert!(
            !seg_dir.join("data.parquet").exists(),
            "M2 seal must not write a local data.parquet"
        );
        assert!(
            seg_dir.join(STAR_TREE_INDEX_FILENAME).exists(),
            "star-tree index sidecar must be built on M2"
        );
        assert!(
            seg_dir
                .join(inverted_index::INVERTED_INDEX_FILENAME)
                .exists(),
            "inverted index sidecar must be built on M2"
        );
        assert!(
            seg_dir.join("range_id.idx").exists(),
            "range index sidecar must be built on M2"
        );

        // The uploaded Parquet carries inline bloom filters; read it back from
        // the store and confirm.
        let key = config.segment_key("events", &meta.id);
        let bytes = crate::object_storage::get_object_bytes(&config, &key)
            .await
            .expect("download uploaded Parquet");
        let staged = seg_dir.join("downloaded.parquet");
        std::fs::write(&staged, &bytes).expect("stage downloaded parquet");
        assert_bloom_present(&staged, "name");
    }

    /// Assert the Parquet at `path` carries a bloom filter for `column`.
    fn assert_bloom_present(path: &std::path::Path, column: &str) {
        use datafusion::parquet::file::properties::ReaderProperties;
        use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
        use datafusion::parquet::file::serialized_reader::ReadOptionsBuilder;

        let file = std::fs::File::open(path).expect("open parquet for bloom check");
        // The sync reader only materializes bloom filters when explicitly asked.
        let read_options = ReadOptionsBuilder::new()
            .with_reader_properties(
                ReaderProperties::builder()
                    .set_read_bloom_filter(true)
                    .build(),
            )
            .build();
        let reader =
            SerializedFileReader::new_with_options(file, read_options).expect("read parquet");
        let row_group = reader.get_row_group(0).expect("row group 0");
        let col_idx = row_group
            .metadata()
            .columns()
            .iter()
            .position(|c| c.column_path().string() == column)
            .expect("column present in row group");
        let bloom = row_group
            .get_column_bloom_filter(col_idx)
            .expect("bloom filter should be present for the configured column");
        // A real bloom filter answers membership for written values. Strings are
        // stored as their UTF-8 bytes (`[u8]: AsBytes`).
        assert!(
            bloom.check(b"a".as_slice()),
            "bloom filter should report a written value as present"
        );
    }

    /// Upsert M2 seal: the segment flushes end-to-end with an object store
    /// configured and no Iceberg sink. The PK-index rebuild that runs after the
    /// seal must succeed via the S3-streaming branch (no local Parquet exists),
    /// so the uploaded segment is readable back and contains the PK columns.
    #[tokio::test]
    async fn m2_seal_upsert_segment_streams_for_pk_rebuild() {
        use crate::upsert::manager::PartitionUpsertManager;

        let tmp = TempDir::new().expect("temp dir");
        let schema = test_schema();
        let batch = make_batch(&schema, &[10, 20, 30], &["a", "b", "c"], &[1.0, 2.0, 3.0]);

        let config = in_memory_config("upsert");
        let meta = flush_batches(
            vec![batch],
            "events",
            tmp.path(),
            Arc::clone(&schema),
            None,
            None,
            None,
            None,
            None,
            None,
            0,
            30,
            Some(&config),
        )
        .await
        .expect("M2 upsert flush should succeed")
        .expect("non-empty batch returns Some");

        // No local Parquet, so a PK rebuild must stream from object storage —
        // mirror the production post_flush S3-streaming branch.
        let seg_dir = tmp.path().join("tables").join("events").join(&meta.id);
        assert!(
            !seg_dir.join("data.parquet").exists(),
            "M2 upsert seal must not write a local data.parquet"
        );

        let url = meta
            .parquet_location
            .as_deref()
            .expect("M2 seal records parquet_location");
        let pk_cols = vec!["id".to_owned()];
        let (_, batches) = crate::object_storage::read_record_batches(&config, url, Some(&pk_cols))
            .await
            .expect("stream uploaded segment for PK rebuild");

        let mut mgr =
            PartitionUpsertManager::new(pk_cols.clone()).expect("create primary-key store");
        mgr.rebuild_segment_index_from_batches(&meta.id, &batches, None)
            .expect("PK index rebuild from streamed batches should succeed");
        assert_eq!(
            mgr.len().expect("read primary-key cardinality"),
            3,
            "PK index must contain one entry per row after the S3-streaming rebuild"
        );
    }

    #[test]
    fn reconcile_noop_when_table_dir_does_not_exist() {
        let tmp = TempDir::new().expect("should create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("should load catalog");

        // Should not error when table directory doesn't exist.
        reconcile_orphaned_segments(tmp.path(), "nonexistent", &catalog)
            .expect("reconcile should succeed for missing table dir");
    }
}
