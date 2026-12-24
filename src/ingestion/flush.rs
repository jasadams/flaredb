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
//!
//! Once the commit has succeeded the rows are saved, so nothing after it fails
//! the seal: an index that cannot be built or recorded is reported in
//! [`SealedSegment::index_failures`], the segment is published without it, and
//! the background indexer builds it later.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, DictionaryArray, Int32Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Int32Type, Schema, SchemaRef};
use datafusion::execution::memory_pool::MemoryPool;

use crate::catalog::SegmentMetadata;
use crate::iceberg_sink::{
    IcebergSink, OffsetWatermark, PositionDeletes, SegmentCommit, SegmentWriteConfig,
};
use crate::index_staging::INDEX_BUILD_DIR;
use crate::index_state::{INDEXES_FILENAME, IndexRecord, IndexState, SegmentIndexes, SidecarKind};
use crate::inverted_index;
use crate::range_bitmap::RangeBitmapBuilder;
use crate::star_tree::StarTreeConfig;
use crate::star_tree::builder::StarTreeBuilder;
use crate::star_tree::memory::BuildMemory;

/// Rows gathered and converted per output chunk while sorting a seal.
const SORT_CHUNK_ROWS: usize = 10_000;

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

impl SealIndexConfig<'_> {
    /// The sidecar kinds this configuration asks for, each with the hash of
    /// its part of the configuration.
    fn configured(&self, schema: &SchemaRef) -> Vec<(SidecarKind, String)> {
        let columns = |columns: Option<&'_ [String]>| {
            columns
                .filter(|columns| !columns.is_empty())
                .map(<[_]>::to_vec)
        };
        [
            (
                SidecarKind::StarTree,
                self.star_tree.map(|config| {
                    // A config the schema cannot serve has no hash; its build
                    // fails and records why.
                    config.config_hash(schema).unwrap_or_default()
                }),
            ),
            (
                SidecarKind::Inverted,
                columns(self.inverted_index_columns)
                    .map(|c| crate::catalog::compute_inverted_index_hash(&c)),
            ),
            (
                SidecarKind::Range,
                columns(self.range_index_columns)
                    .map(|c| crate::catalog::compute_range_index_hash(&c)),
            ),
        ]
        .into_iter()
        .filter_map(|(kind, hash)| hash.map(|hash| (kind, hash)))
        .collect()
    }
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
    /// The segment's identity: the Iceberg commit's idempotency key and the
    /// name of its sidecar directory. A streaming seal uses
    /// [`streaming_segment_id`]; `.load` uses a ULID.
    pub segment_id: String,
    /// The offset watermark stamped into the commit's snapshot. A segment with
    /// no source offsets (`.load`) carries an empty one.
    pub watermark: &'a OffsetWatermark,
    /// Original native generation; `None` explicitly denotes a standalone fixture.
    pub native_uuid: Option<&'a str>,
    /// Parquet write tuning (bloom, sorted and no-dictionary columns).
    pub write_config: SegmentWriteConfig<'a>,
    /// Rows of earlier data files that these rows replace, deleted in the same
    /// commit (an upsert table).
    pub deletes: &'a [PositionDeletes],
    /// The shared pool the star-tree build's memory is counted in.
    pub memory_pool: &'a Arc<dyn MemoryPool>,
    /// The primary-key columns whose hashes the caller wants back, in the order
    /// of the committed rows (see [`SealedSegment::key_hashes`]).
    ///
    /// Only a caller whose segment id is never replayed may ask (`.load`, a
    /// ULID). A streaming seal reads the keys back from the committed file
    /// instead: a replayed segment id returns a file committed earlier, whose
    /// rows may not be this capture's.
    pub key_columns: Option<&'a [String]>,
}

/// What one seal made.
#[derive(Debug)]
pub struct SealedSegment {
    /// The committed segment, with the indexes that were built and recorded.
    pub metadata: SegmentMetadata,
    /// The configured indexes it does not have, and why.
    pub index_failures: Vec<IndexFailure>,
    /// One key hash per row of the committed file, in file order, when
    /// [`SealInput::key_columns`] asked for them.
    pub key_hashes: Option<Vec<u64>>,
}

/// An index a seal could not build or record.
#[derive(Debug, Clone)]
pub struct IndexFailure {
    pub kind: SidecarKind,
    pub cause: String,
    /// The hash of the index configuration the seal built with, which may no
    /// longer be the table's.
    pub config_hash: String,
}

/// The id of the segment a streaming seal makes from `table`'s `partition`, up to
/// `latest_offset`: replaying the same source messages names the same segment.
#[must_use]
pub fn streaming_segment_id(table_name: &str, partition: i32, latest_offset: i64) -> String {
    format!("{table_name}__p{partition}__o{latest_offset}")
}

/// Seal one segment: one Iceberg commit, then the sidecar indexes.
///
/// Returns `None` when the batches hold no rows. Sealing a segment id that was
/// already committed (a replay of the same source messages) makes no second
/// commit: the sink recognises it and the existing data file is returned. The
/// sidecars are rebuilt from the batch either way, each written atomically.
///
/// # Errors
/// The keys asked for cannot be hashed, the commit fails, or the commit
/// produced other than one data file. Nothing is registered by this function.
pub async fn seal_segment(
    sink: &IcebergSink,
    input: SealInput<'_>,
) -> Result<Option<SealedSegment>> {
    let SealInput {
        batches,
        table_name,
        data_dir,
        schema,
        indexes,
        segment_id,
        watermark,
        native_uuid,
        write_config,
        deletes,
        memory_pool,
        key_columns,
    } = input;

    let row_count: usize = batches.iter().map(RecordBatch::num_rows).sum();
    if row_count == 0 {
        return Ok(None);
    }

    // The Iceberg writer casts each dictionary-encoded batch to the table schema
    // as it writes it, one batch at a time.
    // An unordered sort column needs a sorted copy. Sort the dictionary-encoded
    // data and take/convert one output chunk at a time; the merged dictionary
    // and converted chunks never triple with an extra merged/sorted copy.
    let mut prepared = None;
    let mut batches = batches;
    if let Some(column) = write_config.sorted_column
        && !batches_are_sorted(&batches, column)?
    {
        prepared = Some(sorted_table_batches(&batches, column)?);
        // The sorted chunks replace the capture for the commit; release it.
        batches.clear();
    }
    // Taken from exactly the rows about to be written, after any sort. Only the
    // hashes are held: no buffer of the batches stays alive for them.
    let key_hashes = key_columns
        .map(|columns| {
            crate::blocking::in_place(|| {
                row_key_hashes(prepared.as_deref().unwrap_or(&batches), &schema, columns)
            })
        })
        .transpose()?;

    let commit = SegmentCommit {
        table: table_name,
        arrow_schema: schema.as_ref(),
        batches: prepared.as_deref().unwrap_or(&batches),
        segment_id: &segment_id,
        watermark,
        schema_id: 0,
        write_config,
    };
    // A segment id that was already committed (a re-seal after a crash before
    // the catalog write) yields the file of that commit, with no second commit.
    let data_file = sink
        .commit_segment_file(commit, deletes, native_uuid)
        .await
        .with_context(|| format!("Iceberg commit failed for segment '{segment_id}'"))?;

    let target = SidecarTarget {
        data_dir,
        table_name,
        segment_id: &segment_id,
        parquet_location: &data_file.url,
        row_count,
        native_uuid,
    };
    let (built, index_failures) = write_sidecars(
        prepared.unwrap_or(batches),
        &schema,
        indexes,
        &target,
        memory_pool,
    )
    .await;
    for failure in &index_failures {
        tracing::error!(
            table = table_name,
            segment = segment_id,
            index = ?failure.kind,
            "index not built; the segment is published without it: {}",
            failure.cause
        );
    }

    Ok(Some(SealedSegment {
        metadata: SegmentMetadata {
            id: segment_id,
            row_count,
            size_bytes: data_file.size_bytes,
            parquet_location: data_file.url,
            indexes: built,
        },
        index_failures,
        key_hashes,
    }))
}

/// The key columns of `batch` in the types `schema` declares, which is how a
/// record is admitted: a segment's captured rows hold strings
/// dictionary-encoded.
pub(crate) fn key_batch(
    batch: &RecordBatch,
    schema: &SchemaRef,
    key_columns: &[String],
) -> Result<RecordBatch> {
    let mut fields = Vec::with_capacity(key_columns.len());
    let mut columns = Vec::with_capacity(key_columns.len());
    for name in key_columns {
        let field = schema.field_with_name(name)?;
        let column = batch
            .column_by_name(name)
            .with_context(|| format!("primary key column '{name}' not in the rows"))?;
        columns.push(datafusion::arrow::compute::cast(column, field.data_type())?);
        fields.push(field.clone());
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).context("primary key columns")
}

/// One primary-key hash per row, over the key columns as reading the committed
/// file back gives them, one batch at a time.
pub(crate) fn row_key_hashes(
    batches: &[RecordBatch],
    schema: &SchemaRef,
    key_columns: &[String],
) -> Result<Vec<u64>> {
    let mut hashes = Vec::with_capacity(batches.iter().map(RecordBatch::num_rows).sum());
    for batch in batches {
        let keys = key_batch(batch, schema, key_columns)?;
        let declared = keys.schema();
        // Through the type the data file stores and back, so a key is hashed as
        // a read of the file returns it (a `Date64` loses its time of day).
        let stored = Arc::new(crate::iceberg_schema::normalize_scalar_types_for_iceberg(
            &declared,
        ));
        let keys = crate::iceberg_schema::cast_batch_to_schema(&keys, &stored)?;
        let keys = crate::iceberg_schema::cast_batch_to_schema(&keys, &declared)?;
        for row in 0..keys.num_rows() {
            hashes.push(crate::upsert::manager::hash_primary_key(
                key_columns,
                &keys,
                row,
            )?);
        }
    }
    Ok(hashes)
}

/// Where a committed segment's sidecars go and what they describe.
struct SidecarTarget<'a> {
    data_dir: &'a Path,
    table_name: &'a str,
    segment_id: &'a str,
    parquet_location: &'a str,
    row_count: usize,
    native_uuid: Option<&'a str>,
}

/// Build the configured sidecars of a committed segment and record them. The
/// rows are saved by now, so this cannot fail: what could not be built or
/// recorded is returned as failures, and the rest is returned as built.
///
/// The index files are each synced and renamed into place, the record that names
/// them is written after them, and the directory links are synced last. A
/// process that dies (or a sync that fails) before all of that is on disk leaves
/// a segment with no record, or with a record naming files that are not there;
/// startup trusts neither and rebuilds the indexes (`committed_recovery`).
async fn write_sidecars(
    batches: Vec<RecordBatch>,
    schema: &SchemaRef,
    indexes: SealIndexConfig<'_>,
    target: &SidecarTarget<'_>,
    memory_pool: &Arc<dyn MemoryPool>,
) -> (SegmentIndexes, Vec<IndexFailure>) {
    let kinds = indexes.configured(schema);
    let failed = |error: anyhow::Error| {
        let cause = format!("{error:#}");
        let failures = kinds
            .iter()
            .map(|(kind, config_hash)| IndexFailure {
                kind: *kind,
                cause: cause.clone(),
                config_hash: config_hash.clone(),
            })
            .collect();
        (SegmentIndexes::default(), failures)
    };
    let table_dir = target.data_dir.join("tables").join(target.table_name);
    let segment_dir = table_dir.join(target.segment_id);
    if let Err(error) = std::fs::create_dir_all(&segment_dir).with_context(|| {
        format!(
            "failed to create segment directory: {}",
            segment_dir.display()
        )
    }) {
        // With no index configured the directory holds nothing yet; the
        // background indexer creates it if an index is added.
        tracing::warn!("{error:#}");
        return failed(error);
    }

    let mut outcome = if kinds.is_empty() {
        (SegmentIndexes::default(), Vec::new())
    } else {
        // Only sidecars need plain strings. Convert one batch at a time and
        // drop each dictionary batch as its copy is built.
        let converted = batches
            .into_iter()
            .map(|batch| crate::ingestion::mutable_segment::cast_to_table_schema(&batch, schema))
            .collect::<Result<Vec<_>>>();
        let built = match converted {
            Ok(converted) => {
                build_sidecars(
                    converted,
                    indexes,
                    segment_dir.clone(),
                    target.data_dir.join(INDEX_BUILD_DIR),
                    BuildMemory::counted(memory_pool),
                    Arc::clone(schema),
                )
                .await
            }
            Err(error) => Err(error),
        };
        match built {
            Ok(outcome) => outcome,
            Err(error) => return failed(error),
        }
    };
    let (built, failures) = &mut outcome;
    // The record names the committed file the indexes were built over, so a
    // restart can tell they still describe it. A segment with no index has
    // nothing to record.
    if *built != SegmentIndexes::default() {
        let record = IndexRecord {
            version: crate::index_state::INDEX_RECORD_VERSION,
            parquet_location: target.parquet_location.to_owned(),
            row_count: target.row_count,
            table_uuid: target.native_uuid.map(str::to_owned),
            indexes: built.clone(),
        };
        if let Err(error) = record.write(&segment_dir) {
            let cause = format!("{error:#}");
            for (kind, _) in &kinds {
                let kind = *kind;
                if let Some(state) = built.get(kind) {
                    remove_sidecar_files(&segment_dir, &state.files);
                    failures.push(IndexFailure {
                        kind,
                        cause: cause.clone(),
                        config_hash: state.config_hash.clone(),
                    });
                }
            }
            remove_sidecar_files(&segment_dir, &[INDEXES_FILENAME.to_owned()]);
            *built = SegmentIndexes::default();
        }
    }
    for directory in [&segment_dir, &table_dir, &target.data_dir.join("tables")] {
        if let Err(error) = crate::durable_file::sync_directory(directory) {
            tracing::warn!(
                "failed to sync {}: {error}; startup rebuilds any index that does not survive",
                directory.display()
            );
        }
    }
    outcome
}

/// Remove files of an index that was not recorded, with their temporaries. What
/// cannot be removed is swept at startup.
fn remove_sidecar_files(segment_dir: &Path, files: &[String]) {
    for file in files {
        for path in [
            segment_dir.join(file),
            segment_dir.join(format!("{file}.tmp")),
        ] {
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => tracing::warn!("failed to remove {}: {error}", path.display()),
            }
        }
    }
}

/// Build the star-tree, inverted and range sidecars from the in-memory batch on
/// a blocking thread (they are CPU-bound and must not starve the runtime). Each
/// kind is built on its own: one that fails leaves the others.
async fn build_sidecars(
    merged: Vec<RecordBatch>,
    indexes: SealIndexConfig<'_>,
    segment_dir: PathBuf,
    scratch: PathBuf,
    memory: BuildMemory,
    schema: SchemaRef,
) -> Result<(SegmentIndexes, Vec<IndexFailure>)> {
    let star_tree = indexes.star_tree.cloned();
    let inverted = indexes
        .inverted_index_columns
        .filter(|columns| !columns.is_empty())
        .map(<[String]>::to_vec);
    let range = indexes
        .range_index_columns
        .filter(|columns| !columns.is_empty())
        .map(<[String]>::to_vec);

    tokio::task::spawn_blocking(move || {
        // Not a constant: a segment id repeats after a drop and re-create, and
        // its index files must not take the old names.
        let generation = crate::index_state::fresh_generation();
        let mut indexes = SegmentIndexes::default();
        let mut failures = Vec::new();
        // `set` raises each kind's high-water mark to the generation the seal
        // published, so a later delete and rebuild never reuses a name.
        let mut keep = |kind: SidecarKind,
                        config_hash: String,
                        files: &[String],
                        built: Result<IndexState>| match built {
            Ok(state) => indexes.set(kind, Some(state)),
            Err(error) => {
                remove_sidecar_files(&segment_dir, files);
                failures.push(IndexFailure {
                    kind,
                    cause: format!("{error:#}"),
                    config_hash,
                });
            }
        };
        if let Some(config) = &star_tree {
            let config_hash = config.config_hash(&schema).unwrap_or_default();
            let filename = SidecarKind::StarTree.file_name(None, generation);
            let built = StarTreeBuilder::build_file(
                &merged,
                config,
                &segment_dir.join(&filename),
                &scratch,
                &memory,
            )
            .context("failed to build star-tree index")
            .map(|size| {
                IndexState::built_now(
                    config_hash.clone(),
                    Some(size),
                    generation,
                    vec![filename.clone()],
                )
            });
            keep(SidecarKind::StarTree, config_hash, &[filename], built);
        }
        if let Some(columns) = &inverted {
            let filename = SidecarKind::Inverted.file_name(None, generation);
            let built = inverted_index::build_and_write(&segment_dir, &merged, columns, &filename)
                .context("failed to build inverted index")
                .map(|()| {
                    IndexState::built_now(
                        crate::catalog::compute_inverted_index_hash(columns),
                        None,
                        generation,
                        vec![filename.clone()],
                    )
                });
            keep(
                SidecarKind::Inverted,
                crate::catalog::compute_inverted_index_hash(columns),
                &[filename],
                built,
            );
        }
        if let Some(columns) = &range {
            let files = SidecarKind::Range.file_names(columns, generation);
            let built =
                build_range_indexes_from_batches(&merged, &segment_dir, columns, generation)
                    .context("failed to build range index")
                    .map(|()| {
                        IndexState::built_now(
                            crate::catalog::compute_range_index_hash(columns),
                            None,
                            generation,
                            files.clone(),
                        )
                    });
            keep(
                SidecarKind::Range,
                crate::catalog::compute_range_index_hash(columns),
                &files,
                built,
            );
        }
        (indexes, failures)
    })
    .await
    .context("sidecar index build task panicked")
}

/// Merge one column across the batches.
///
/// Only the sort key is ever merged whole: a dictionary column merges its i32
/// keys and reuses the shared dictionary values, so a seal never holds a full
/// merged copy of the segment's other columns.
fn merged_sort_key(batches: &[RecordBatch], column_index: usize) -> Result<ArrayRef> {
    let arrays: Vec<&dyn Array> = batches
        .iter()
        .map(|batch| batch.column(column_index).as_ref())
        .collect();
    if let Some(values) = shared_dictionary_values(&arrays) {
        let keys = datafusion::arrow::compute::concat(&dictionary_key_arrays(&arrays))
            .context("failed to merge the dictionary sort keys")?;
        return dictionary_from_keys(&keys, values);
    }
    datafusion::arrow::compute::concat(&arrays).context("failed to merge the sort key")
}

/// The i32 key arrays of Int32-keyed dictionary columns that share their values.
fn dictionary_key_arrays<'a>(arrays: &[&'a dyn Array]) -> Vec<&'a dyn Array> {
    arrays
        .iter()
        .map(|array| {
            array
                .as_any()
                .downcast_ref::<DictionaryArray<Int32Type>>()
                .expect("shared_dictionary_values checked the type")
                .keys() as &dyn Array
        })
        .collect()
}

/// Rebuild a dictionary array from interleaved/merged keys and its values.
fn dictionary_from_keys(keys: &ArrayRef, values: ArrayRef) -> Result<ArrayRef> {
    let keys = keys
        .as_any()
        .downcast_ref::<Int32Array>()
        .context("dictionary keys are not Int32")?
        .clone();
    Ok(Arc::new(DictionaryArray::<Int32Type>::try_new(keys, values)?) as ArrayRef)
}

/// The shared dictionary values of `arrays`, or `None` when the arrays are not
/// Int32-keyed dictionaries that all reference the same values.
fn shared_dictionary_values(arrays: &[&dyn Array]) -> Option<ArrayRef> {
    let first = arrays.first()?;
    let DataType::Dictionary(key_type, _) = first.data_type() else {
        return None;
    };
    if key_type.as_ref() != &DataType::Int32 {
        return None;
    }
    let first = first
        .as_any()
        .downcast_ref::<DictionaryArray<Int32Type>>()?;
    let values = first.values();
    let shared = arrays.iter().all(|array| {
        array
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .is_some_and(|dictionary| Arc::ptr_eq(dictionary.values(), values))
    });
    shared.then(|| Arc::clone(values))
}

/// Take one sorted output chunk from the original batches.
///
/// Dictionary columns interleave their keys only and keep the shared values
/// array, so the chunks stay dictionary-encoded and never copy the dictionary
/// per chunk. Every other column interleaves its rows directly.
fn sorted_chunk(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    pairs: &[(usize, usize)],
) -> Result<RecordBatch> {
    let columns = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, _)| {
            let arrays: Vec<&dyn Array> = batches
                .iter()
                .map(|batch| batch.column(index).as_ref())
                .collect();
            if let Some(values) = shared_dictionary_values(&arrays) {
                let keys =
                    datafusion::arrow::compute::interleave(&dictionary_key_arrays(&arrays), pairs)
                        .context("failed to interleave the dictionary sort keys")?;
                return dictionary_from_keys(&keys, values);
            }
            datafusion::arrow::compute::interleave(&arrays, pairs)
                .context("failed to interleave a sorted seal column")
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(Arc::clone(schema), columns).context("sorted seal chunk")
}

/// Sort dictionary-encoded batches by `column` and return sorted chunks that
/// stay dictionary-encoded. The writer casts each chunk as it writes it; only
/// sidecars need a plain-text copy, which the caller builds one chunk at a
/// time. Only the sort key is merged; the segment's other columns are taken
/// row by row from their original batches.
fn sorted_table_batches(batches: &[RecordBatch], column: &str) -> Result<Vec<RecordBatch>> {
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let schema = batches[0].schema();
    let column_index = schema
        .index_of(column)
        .with_context(|| format!("sorted column '{column}' not found"))?;
    let key = merged_sort_key(batches, column_index)?;
    let indices = datafusion::arrow::compute::sort_to_indices(&key, None, None)
        .context("failed to compute sort indices")?;
    drop(key);
    // One prefix offset per batch, not one location per row: each chunk maps
    // its own sorted global indices to (batch, row) as it is built.
    let mut offsets = Vec::with_capacity(batches.len() + 1);
    offsets.push(0);
    for batch in batches {
        let end = offsets
            .last()
            .copied()
            .context("batch prefix offsets are empty")?
            + batch.num_rows();
        offsets.push(end);
    }
    let mut sorted = Vec::with_capacity(indices.len().div_ceil(SORT_CHUNK_ROWS));
    for start in (0..indices.len()).step_by(SORT_CHUNK_ROWS) {
        let end = (start + SORT_CHUNK_ROWS).min(indices.len());
        let pairs = chunk_pairs(&offsets, &indices.values()[start..end]);
        sorted.push(sorted_chunk(&schema, batches, &pairs)?);
    }
    Ok(sorted)
}

/// Map one chunk's sorted global row indices to (batch, row) using the batch
/// prefix offsets, so the mapping is bounded by the chunk, not the segment.
fn chunk_pairs(offsets: &[usize], indices: &[u32]) -> Vec<(usize, usize)> {
    indices
        .iter()
        .map(|global| {
            let global = *global as usize;
            let batch = offsets
                .partition_point(|end| *end <= global)
                .checked_sub(1)
                .expect("offsets start at zero");
            (batch, global - offsets[batch])
        })
        .collect()
}

/// Whether the column is non-decreasing across and within these batches, with
/// nulls ordered first (the same order the Parquet sorting metadata describes).
fn batches_are_sorted(batches: &[RecordBatch], column_name: &str) -> Result<bool> {
    use datafusion::arrow::array::make_comparator;
    use datafusion::arrow::compute::SortOptions;
    let options = SortOptions {
        descending: false,
        nulls_first: true,
    };
    let mut previous: Option<ArrayRef> = None;
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let index = batch
            .schema()
            .index_of(column_name)
            .with_context(|| format!("sorted column '{column_name}' not found"))?;
        let column = batch.column(index);
        if let Some(previous) = previous.as_ref() {
            let compare = make_comparator(previous.as_ref(), column.as_ref(), options)
                .context("compare the sorted column across batches")?;
            if compare(previous.len() - 1, 0) == std::cmp::Ordering::Greater {
                return Ok(false);
            }
        }
        let compare = make_comparator(column.as_ref(), column.as_ref(), options)
            .context("compare sorted column neighbours")?;
        for row in 1..column.len() {
            if compare(row - 1, row) == std::cmp::Ordering::Greater {
                return Ok(false);
            }
        }
        previous = Some(Arc::clone(column));
    }
    Ok(true)
}

/// Build range indexes from in-memory record batches (no file read).
///
/// Used by the seal and by the background indexer, whose Parquet is streamed
/// from object storage into memory rather than copied to local disk.
pub fn build_range_indexes_from_batches(
    all_batches: &[RecordBatch],
    segment_dir: &std::path::Path,
    columns: &[String],
    generation: u64,
) -> Result<()> {
    use datafusion::arrow::array::Int64Array;
    use std::io::Write as _;

    if all_batches.is_empty() {
        return Ok(());
    }

    for col_name in columns {
        let col_idx = all_batches[0]
            .schema()
            .index_of(col_name)
            .with_context(|| format!("range index column '{col_name}' not in batch schema"))?;

        let arrays = all_batches
            .iter()
            .map(|batch| {
                batch
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .with_context(|| format!("range index column '{col_name}' is not Int64"))
            })
            .collect::<Result<Vec<_>>>()?;

        // The bounds fix the base and the slice count.
        let (min, max) = arrays
            .iter()
            .flat_map(|array| array.iter().flatten())
            .fold(None, |bounds: Option<(i64, i64)>, value| {
                Some(bounds.map_or((value, value), |(min, max)| {
                    (min.min(value), max.max(value))
                }))
            })
            .unwrap_or_default();

        // Build the range bitmap.
        let mut builder = RangeBitmapBuilder::for_values(min, max);
        for value in arrays.iter().flat_map(|array| array.iter()) {
            match value {
                Some(value) => builder.add_value(value),
                None => builder.add_null(),
            }
        }
        let bitmap = builder.build();

        // Write atomically: tmp + fsync + rename.
        let filename = crate::index_state::SidecarKind::Range.file_name(Some(col_name), generation);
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
    use crate::index_state::SidecarKind;
    use crate::test_utils::{SealSpec, file_catalog_sink, seal_plain, seal_with};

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
            segment_id: streaming_segment_id("events", 0, 10),
            watermark,
            native_uuid,
            write_config: SegmentWriteConfig::default(),
            deletes: &[],
            memory_pool: crate::test_utils::unbounded_pool(),
            key_columns: None,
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

    /// The commit comes before the indexes, so a seal cannot be refused: a full
    /// pool is over-committed and the segment still gets its star-tree.
    #[tokio::test]
    async fn seal_with_a_full_pool_still_builds_the_star_tree() {
        let (_warehouse, sink) = file_catalog_sink("flaredb").await;
        let data = tempfile::tempdir().unwrap();
        let watermark = OffsetWatermark::new("events", vec![(0, 10)]);
        crate::test_utils::ensure_iceberg_table(&sink, "events", &test_schema()).await;
        let config: StarTreeConfig = serde_json::from_value(serde_json::json!({
            "dimensions_split_order": ["name"],
            "metric_aggregations": [{"column": "id", "functions": ["SUM"]}],
        }))
        .unwrap();
        let pool: Arc<dyn MemoryPool> =
            Arc::new(datafusion::execution::memory_pool::GreedyMemoryPool::new(1));
        let mut seal = input(
            vec![make_batch(&[1, 2], &["alice", "bob"], &[9.5, 8.0])],
            data.path(),
            &watermark,
            None,
        );
        seal.indexes.star_tree = Some(&config);
        seal.memory_pool = &pool;

        let sealed = seal_segment(&sink, seal).await.unwrap().unwrap().metadata;

        let state = sealed.indexes.star_tree.expect("the star-tree was built");
        let directory = data.path().join("tables/events").join(&sealed.id);
        assert!(state.files_exist(&directory));
        assert_eq!(pool.reserved(), 0);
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
        let location = meta.parquet_location.as_str();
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
            SealSpec::new(
                data.path(),
                "events",
                test_schema(),
                vec![make_batch(&[5, 1, 3], &["a", "b", "c"], &[1.0, 2.0, 3.0])],
                0,
                10,
            )
            .write_config(SegmentWriteConfig {
                sorted_column: Some("id"),
                ..SegmentWriteConfig::default()
            }),
        )
        .await;
        assert_eq!(read_ids(meta.parquet_location.as_str()), [1, 3, 5]);
    }

    #[tokio::test]
    async fn seal_sorts_across_a_chunk_boundary_that_is_out_of_order() {
        let (_warehouse, sink) = file_catalog_sink("flaredb").await;
        let data = tempfile::tempdir().unwrap();
        // Each batch is sorted on its own, but 3 > 2 across the boundary.
        let meta = seal_with(
            &sink,
            SealSpec::new(
                data.path(),
                "events",
                test_schema(),
                vec![
                    make_batch(&[1, 3], &["a", "b"], &[1.0, 2.0]),
                    make_batch(&[2, 4], &["c", "d"], &[3.0, 4.0]),
                ],
                0,
                10,
            )
            .write_config(SegmentWriteConfig {
                sorted_column: Some("id"),
                ..SegmentWriteConfig::default()
            }),
        )
        .await;
        assert_eq!(read_ids(meta.parquet_location.as_str()), [1, 2, 3, 4]);
    }

    /// (id: Int64, payload: Int64), no dictionary columns.
    fn primitive_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Int64, false),
        ]))
    }

    fn primitive_batch(ids: &[i64], payload: &[i64]) -> RecordBatch {
        RecordBatch::try_new(
            primitive_schema(),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(Int64Array::from(payload.to_vec())),
            ],
        )
        .expect("test batch")
    }

    #[test]
    fn a_chunk_maps_global_rows_with_one_prefix_offset_per_batch() {
        // Three batches of 2, 3 and 1 rows: offsets are O(batches), not O(rows).
        let offsets = [0, 2, 5, 6];
        assert_eq!(
            chunk_pairs(&offsets, &[0, 1, 2, 3, 4, 5]),
            vec![(0, 0), (0, 1), (1, 0), (1, 1), (1, 2), (2, 0)]
        );
        assert_eq!(offsets.len(), 4);
    }

    #[test]
    fn merging_the_sort_key_does_not_hold_the_other_columns() {
        let batches = vec![
            primitive_batch(&[1, 3, 5], &[10, 30, 50]),
            primitive_batch(&[2, 4], &[20, 40]),
        ];
        let key = merged_sort_key(&batches, 0).unwrap();
        assert_eq!(key.len(), 5);
        assert_eq!(key.data_type(), &DataType::Int64);
        let key_bytes: usize = batches
            .iter()
            .map(|batch| batch.column(0).get_array_memory_size())
            .sum();
        let payload_bytes: usize = batches
            .iter()
            .map(|batch| batch.column(1).get_array_memory_size())
            .sum();
        assert!(
            key.get_array_memory_size() <= key_bytes + 1024,
            "the merged key must hold the key column only: {} > {key_bytes}",
            key.get_array_memory_size()
        );
        assert!(
            key.get_array_memory_size() < key_bytes + payload_bytes,
            "a merged batch that also held the payload would be larger"
        );
    }

    #[test]
    fn sorted_chunks_stay_dictionary_encoded_and_share_their_values() {
        use datafusion::arrow::array::StringArray;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "name",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
        ]));
        let values: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c", "d"]));
        let batch = |ids: &[i64], keys: &[i32]| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ids.to_vec())),
                    Arc::new(
                        DictionaryArray::<Int32Type>::try_new(
                            Int32Array::from(keys.to_vec()),
                            Arc::clone(&values),
                        )
                        .unwrap(),
                    ),
                ],
            )
            .unwrap()
        };
        // Each batch is sorted on its own, but 3 > 2 across the boundary.
        let chunks =
            sorted_table_batches(&[batch(&[3, 1], &[2, 0]), batch(&[4, 2], &[3, 1])], "id")
                .unwrap();
        let ids: Vec<i64> = chunks
            .iter()
            .flat_map(|chunk| {
                chunk
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(ids, [1, 2, 3, 4]);
        for chunk in &chunks {
            let dictionary = chunk
                .column(1)
                .as_any()
                .downcast_ref::<DictionaryArray<Int32Type>>()
                .expect("sorted chunks stay dictionary-encoded");
            assert!(
                Arc::ptr_eq(dictionary.values(), &values),
                "a chunk must share the capture's dictionary values"
            );
        }
    }

    #[tokio::test]
    async fn seal_sorts_a_primitive_column_across_batches() {
        let (_warehouse, sink) = file_catalog_sink("flaredb").await;
        let data = tempfile::tempdir().unwrap();
        let meta = seal_with(
            &sink,
            SealSpec::new(
                data.path(),
                "events",
                primitive_schema(),
                vec![
                    primitive_batch(&[1, 3], &[10, 30]),
                    primitive_batch(&[2, 4], &[20, 40]),
                ],
                0,
                10,
            )
            .write_config(SegmentWriteConfig {
                sorted_column: Some("id"),
                ..SegmentWriteConfig::default()
            }),
        )
        .await;
        assert_eq!(read_ids(meta.parquet_location.as_str()), [1, 2, 3, 4]);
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
            SealSpec::new(
                data.path(),
                "events",
                test_schema(), // Not sorted: the range index is built from the batch as given.
                vec![make_batch(&[5, 1, 3], &["a", "b", "a"], &[1.0, 2.0, 3.0])],
                0,
                10,
            )
            .indexes(SealIndexConfig {
                inverted_index_columns: Some(&inverted),
                range_index_columns: Some(&range),
                ..SealIndexConfig::default()
            })
            .write_config(SegmentWriteConfig {
                bloom_filter_columns: Some(&bloom),
                ..SegmentWriteConfig::default()
            }),
        )
        .await;

        assert_eq!(
            meta.indexes.config_hash(SidecarKind::Inverted),
            Some(crate::catalog::compute_inverted_index_hash(&inverted).as_str()),
            "recovery rebuilds on every restart without it (FLA-122)"
        );
        assert_eq!(
            meta.indexes.config_hash(SidecarKind::Range),
            Some(crate::catalog::compute_range_index_hash(&range).as_str())
        );
        let dir = data.path().join("tables/events").join(&meta.id);
        // The state is recorded beside the index files, naming the committed file.
        let record = IndexRecord::read(&dir).unwrap().expect("index record");
        assert_eq!(record.indexes, meta.indexes);
        assert_eq!(record.parquet_location, meta.parquet_location);
        assert_eq!(record.row_count, meta.row_count);
        let inverted_state = record.indexes.inverted.as_ref().expect("inverted state");
        let mut file =
            std::fs::File::open(dir.join(&inverted_state.files[0])).expect("inverted index");
        let index = crate::inverted_index::InvertedIndex::read_from(&mut file).unwrap();
        assert!(index.lookup("name", "a").is_some());
        let range_state = record.indexes.range.as_ref().expect("range state");
        let mut file = std::fs::File::open(dir.join(&range_state.files[0])).expect("range index");
        let bitmap = crate::range_bitmap::RangeBitmap::deserialize(&mut file).unwrap();
        // Built from the in-memory batch order [5, 1, 3].
        assert_eq!(
            bitmap.between(4, u64::MAX).iter().collect::<Vec<u32>>(),
            [0]
        );
        assert_eq!(bitmap.between(0, 1).iter().collect::<Vec<u32>>(), [1]);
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
            SealSpec::new(
                data.path(),
                "events",
                test_schema(),
                vec![make_batch(&[1, 2, 3], &["a", "b", "a"], &[1.0, 2.0, 3.0])],
                0,
                10,
            )
            .indexes(SealIndexConfig {
                star_tree: Some(&config),
                ..SealIndexConfig::default()
            }),
        )
        .await;
        let dir = data.path().join("tables/events").join(&meta.id);
        let built = meta.indexes.star_tree.as_ref().expect("star-tree state");
        assert!(!built.files.is_empty(), "the seal records its index file");
        for file in &built.files {
            assert!(dir.join(file).exists(), "recorded index file {file} exists");
            assert!(
                !dir.join(format!("{file}.tmp")).exists(),
                "no temporary file remains after the seal"
            );
        }
        assert_eq!(
            built.config_hash,
            config.config_hash(&test_schema()).expect("hash")
        );
        assert!(built.size_bytes.is_some_and(|size| size > 0));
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
