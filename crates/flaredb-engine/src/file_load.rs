// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Load a CSV or Parquet file, or a folder or glob of them, into a table, one
//! sealed segment per file, or per piece of a file too large for the load's share
//! of memory.
//!
//! The rows are read by [`LoadReader`] (transforms applied) and sealed by
//! [`seal_segment`], the one seal every segment goes through: one Iceberg commit,
//! with the star-tree, inverted and range indexes built at load and the bloom
//! filters written into the data file. Only an index that could not be built is
//! left for the background indexer; the rows are loaded either way.

use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{BooleanArray, RecordBatch};
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::SchemaRef;
use roaring::RoaringBitmap;

use crate::catalog::{BloomFilterColumnConfig, Catalog, SegmentMetadata, TableMetadata};
use crate::iceberg_sink::{IcebergSink, OffsetWatermark, PositionDeletes, SegmentWriteConfig};
use crate::index_parts::PartLimits;
use crate::indexer::IndexQueue;
use crate::ingestion::flush::{
    IndexFailure, SealIndexConfig, SealInput, SealedSegment, row_key_hashes, seal_segment,
};
use crate::ingestion::live_table::LiveTable;
use crate::ingestion::publish::{LOOKUP_CHUNK, ReplacedRows, collect_committed_rows};
use crate::ingestion::transform::TransformConfig;
use crate::load_reader::{LoadReader, Piece};
use crate::load_source::align_to_table;
use crate::star_tree::StarTreeConfig;
use crate::table_settings::TableSettings;
use crate::upsert::PkIndexRegistry;
use crate::upsert::key_store::StoredLocation;
use crate::upsert::manager::{PartitionUpsertManager, SegmentRef};
use crate::write::TableWriter;

/// The in-memory state a load into an upsert table updates: the primary-key
/// index and the validity registry, the same ones the streaming seal updates.
#[derive(Clone, Debug)]
pub struct LoadRegistries {
    /// Primary-key index of every upsert table.
    pub pk_index: PkIndexRegistry,
    /// Validity bitmaps, the one validity store.
    pub bitmaps: crate::bitmap_registry::BitmapRegistry,
    /// The live table providers: a table that is being streamed into has one, and
    /// the load publishes through it.
    pub providers: crate::ingestion::live_table::LiveTableRegistry,
    /// The shared pool a load's star-tree build is counted in.
    pub memory_pool: Arc<dyn MemoryPool>,
    /// Where an index a load could not build is queued.
    pub index_queue: IndexQueue,
    /// The writer of the table loaded into, if something is writing it: after a
    /// load replaces unsaved rows, the writer is saved.
    pub writer: Option<TableWriter>,
}

impl LoadRegistries {
    /// Empty registries over a temporary key store, for tests and tools that have
    /// no data directory.
    ///
    /// # Errors
    /// The temporary store cannot be created.
    pub fn temporary() -> Result<Self> {
        Ok(Self {
            pk_index: crate::upsert::new_temporary_pk_index_registry()?,
            bitmaps: crate::bitmap_registry::new_bitmap_registry(),
            providers: crate::ingestion::live_table::new_live_table_registry(),
            memory_pool: Arc::new(UnboundedMemoryPool::default()),
            index_queue: IndexQueue::default(),
            writer: None,
        })
    }
}

/// Where a load publishes: the table, its registries and its live provider.
struct LoadTarget<'a> {
    catalog: &'a Arc<RwLock<Catalog>>,
    registries: &'a LoadRegistries,
    table_name: &'a str,
    native_uuid: &'a str,
    provider: Option<&'a LiveTable>,
    /// The key index; `None` for an append-only table.
    manager: Option<&'a Mutex<PartitionUpsertManager>>,
}

/// What `.load` reads from the table's configuration, owned so the catalog lock
/// is not held across the read and the seal.
struct TableIndexConfig {
    /// The table's schema, or `None` when the load creates the table.
    schema: Option<SchemaRef>,
    transforms: Option<Vec<TransformConfig>>,
    star_tree: Option<StarTreeConfig>,
    inverted_index_columns: Option<Vec<String>>,
    range_index_columns: Option<Vec<String>>,
    part_limits: PartLimits,
    bloom_filter_columns: Option<Vec<BloomFilterColumnConfig>>,
    sorted_column: Option<String>,
    no_dictionary_columns: Option<Vec<String>>,
    upsert: bool,
}

/// The table's index and write configuration, read under a brief catalog lock.
fn read_index_config(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<TableIndexConfig> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
    let table = cat.get_table(table_name);
    let config = TableIndexConfig {
        schema: table.map(|t| Arc::clone(t.schema())),
        transforms: table.and_then(|t| t.transform_configs().map(<[_]>::to_vec)),
        star_tree: table.and_then(|t| t.star_tree_config().cloned()),
        inverted_index_columns: table.and_then(|t| t.inverted_index_columns().map(<[_]>::to_vec)),
        range_index_columns: table.and_then(|t| t.range_index_columns().map(<[_]>::to_vec)),
        part_limits: table.map_or_else(PartLimits::node_default, |t| {
            PartLimits::for_table(t.settings())
        })?,
        bloom_filter_columns: table.and_then(|t| t.bloom_filter_columns().map(<[_]>::to_vec)),
        sorted_column: table.and_then(|t| t.sorted_column().map(String::from)),
        no_dictionary_columns: table.and_then(|t| t.no_dictionary_columns().map(<[_]>::to_vec)),
        upsert: table.is_some_and(|t| t.upsert_config().is_some()),
    };
    drop(cat);
    Ok(config)
}

/// Load `source_path` (CSV or Parquet) into `table_name`, creating the table from
/// the file's schema when it does not exist. Returns the number of rows loaded.
///
/// The file is one sealed segment when its rows fit in the load's share of
/// memory (see [`LoadReader`]). A larger file is saved in pieces, in file order,
/// each a segment with its own commit, and a later piece replaces an earlier
/// one's rows as a later file would. A failure then leaves the pieces already
/// saved, and the error says which rows those are.
///
/// An index that cannot be built does not fail the load: see
/// [`load_file_reporting`].
///
/// Loading into an upsert table behaves like a streaming seal: the loaded rows
/// enter the primary-key index, a validity bitmap is registered for the segment
/// and the rows they overwrite (in earlier segments or the mutable tier) are
/// invalidated. The committed ones among them are deleted in Iceberg by the
/// load's own commit. Of rows of the file that share a key only the last is
/// stored, and the number returned counts the rows stored.
///
/// A loaded row wins over a streamed row of its key admitted before the load
/// publishes, and loses to one admitted after.
///
/// The segment id is a ULID and its commit records no Kafka offsets.
///
/// # Errors
/// The file is missing, unreadable or empty, its schema does not match the
/// table, a `NOT NULL` column has nulls, one row group or batch does not fit in
/// the load's share of memory, the Iceberg commit fails, or a segment cannot be
/// published. A schema mismatch is found before anything is saved. A null is
/// found before its piece is saved.
pub async fn load_file(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    source_path: &Path,
    table_name: &str,
    sink: &IcebergSink,
    registries: &LoadRegistries,
) -> Result<usize> {
    load_file_reporting(catalog, data_dir, source_path, table_name, sink, registries)
        .await
        .map(|(rows, _)| rows)
}

/// [`load_file`], also returning the indexes that were not built. Each is queued
/// for the background indexer.
///
/// # Errors
/// As [`load_file`].
pub async fn load_file_reporting(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    source_path: &Path,
    table_name: &str,
    sink: &IcebergSink,
    registries: &LoadRegistries,
) -> Result<(usize, Vec<IndexFailure>)> {
    load_one(
        catalog,
        data_dir,
        source_path,
        table_name,
        sink,
        registries,
        |_| {},
    )
    .await
    .map(|outcome| (outcome.rows, outcome.index_failures))
}

/// What loading one file, or one piece of it, did.
#[derive(Default)]
struct FileOutcome {
    rows: usize,
    repeated_keys_left_out: usize,
    index_failures: Vec<IndexFailure>,
    /// Whether it replaced rows of the stream that were not saved yet.
    replaced_unsaved_rows: bool,
}

/// Where a piece lies in its file.
#[derive(Clone, Copy)]
struct PieceSpan {
    /// The rows of the file saved before it.
    before: usize,
    /// The rows of the file saved once it is.
    through: usize,
    /// Whether the piece is the whole file.
    whole: bool,
}

/// Said of an error that happens once the rows of a piece are committed. A file
/// that replaced unsaved rows of the stream gets no advice against loading it
/// again: if the stream cannot be saved either, that is what has to be done.
fn rows_are_saved(
    source_path: &Path,
    table_name: &str,
    span: PieceSpan,
    replaced_unsaved_rows: bool,
) -> String {
    let file = source_path.display();
    if span.whole {
        let advice = if replaced_unsaved_rows {
            ""
        } else {
            "; do not load the file again"
        };
        format!("the rows of {file} are saved in '{table_name}' and appear after a restart{advice}")
    } else {
        format!(
            "rows 1 to {} of {file} are saved in '{table_name}' and appear after a restart; \
             the rest were not loaded",
            span.through
        )
    }
}

/// `error`, saying which rows of the file earlier pieces saved.
fn after_saved_rows(
    error: anyhow::Error,
    source_path: &Path,
    table_name: &str,
    saved: usize,
) -> anyhow::Error {
    if saved == 0 {
        return error;
    }
    error.context(format!(
        "rows 1 to {saved} of {} are saved in '{table_name}'; the rest were not loaded",
        source_path.display()
    ))
}

/// Read the file piece by piece and save each, then save the stream if the file
/// replaced rows of it that were not saved. `saved_through` is called after each
/// piece of a file that is not one piece, with the rows saved so far.
async fn load_one(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    source_path: &Path,
    table_name: &str,
    sink: &IcebergSink,
    registries: &LoadRegistries,
    saved_through: impl FnMut(usize),
) -> Result<FileOutcome> {
    let load = FileLoad {
        catalog,
        data_dir,
        source_path,
        table_name,
        sink,
        registries,
    };
    let mut outcome = FileOutcome::default();
    let loaded = load.pieces(saved_through, &mut outcome).await;
    // Also after a failure: the pieces saved before it stay.
    if !outcome.replaced_unsaved_rows {
        return loaded.map(|()| outcome);
    }
    let Err(save) = save_stream(registries.writer.as_ref()).await else {
        return loaded.map(|()| outcome);
    };
    let file = source_path.display();
    let unsaved = format!(
        "rows loaded from {file} are in '{table_name}', but the stream could not be saved \
         ({save:#}): streamed values they replaced can come back after a restart; load the \
         file again once ingestion runs"
    );
    Err(match loaded {
        Ok(()) => anyhow::anyhow!(unsaved),
        Err(error) => error.context(unsaved),
    })
}

/// Save every partition's unsaved rows and position.
async fn save_stream(writer: Option<&TableWriter>) -> Result<()> {
    if let Some(writer) = writer {
        writer.flush().await?;
    }
    Ok(())
}

/// One file being loaded.
struct FileLoad<'a> {
    catalog: &'a Arc<RwLock<Catalog>>,
    data_dir: &'a Path,
    source_path: &'a Path,
    table_name: &'a str,
    sink: &'a IcebergSink,
    registries: &'a LoadRegistries,
}

/// How a file is read into its table.
#[derive(Clone, Copy)]
struct ReadAs<'a> {
    config: &'a TableIndexConfig,
    /// The schema of the batches as read.
    file_schema: &'a SchemaRef,
}

impl FileLoad<'_> {
    /// Read the file piece by piece and save each, adding to `outcome`.
    async fn pieces(
        &self,
        mut saved_through: impl FnMut(usize),
        outcome: &mut FileOutcome,
    ) -> Result<()> {
        let Self {
            source_path,
            table_name,
            ..
        } = *self;
        if !source_path.exists() {
            bail!("File not found: {}", source_path.display());
        }

        let config = read_index_config(self.catalog, table_name)?;
        // An upsert load holds each row's key hash and the set it deduplicates with.
        let per_row = if config.upsert { 32 } else { 0 };
        let mut reader = LoadReader::open(
            source_path,
            config.schema.as_deref(),
            config.transforms.as_deref(),
            &self.registries.memory_pool,
            per_row,
        )
        .await?;
        let file_schema = Arc::clone(reader.schema());
        let read_as = ReadAs {
            config: &config,
            file_schema: &file_schema,
        };

        let mut saved = 0_usize;
        loop {
            let piece = reader
                .next_piece()
                .await
                .map_err(|error| after_saved_rows(error, source_path, table_name, saved))?;
            let Some(piece) = piece else { break };
            let rows = piece.num_rows();
            if rows == 0 {
                continue;
            }
            let span = PieceSpan {
                before: saved,
                through: saved + rows,
                whole: saved == 0 && piece.is_last(),
            };
            let added = self
                .save_piece(read_as, piece, span, &mut outcome.replaced_unsaved_rows)
                .await?;
            saved = span.through;
            outcome.rows += added.rows;
            outcome.repeated_keys_left_out += added.repeated_keys_left_out;
            outcome.index_failures.extend(added.index_failures);
            if !span.whole {
                saved_through(saved);
            }
        }
        if saved == 0 {
            // A file without rows still reports a schema that does not match.
            self.aligned(read_as, Vec::new())?;
            bail!("{} has no rows to load", source_path.display());
        }
        Ok(())
    }

    /// `batches` in the table's shape, checked against the table's schema.
    fn aligned(
        &self,
        read_as: ReadAs<'_>,
        mut batches: Vec<RecordBatch>,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let mut schema = Arc::clone(read_as.file_schema);
        if let Some(table_schema) = read_as.config.schema.as_deref() {
            (schema, batches) = align_to_table(table_schema, &schema, batches, self.source_path)?;
        }
        // Checked before the seal: the Iceberg commit cannot be taken back.
        self.catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?
            .validate_schema(self.table_name, &schema)?;
        Ok((schema, batches))
    }

    /// Save one piece as a segment: one commit and one publication. The piece's
    /// memory is released when it returns.
    async fn save_piece(
        &self,
        read_as: ReadAs<'_>,
        piece: Piece,
        span: PieceSpan,
        replaced_unsaved_rows: &mut bool,
    ) -> Result<FileOutcome> {
        let Self {
            catalog,
            data_dir,
            source_path,
            table_name,
            sink,
            registries,
        } = *self;
        let config = read_as.config;
        let failed =
            |error: anyhow::Error| after_saved_rows(error, source_path, table_name, span.before);
        let (schema, mut batches) = self.aligned(read_as, piece.batches()).map_err(failed)?;

        // A table being streamed into has one seal at a time: this piece's Iceberg
        // commit and publication are ordered against every flush of the table.
        let provider =
            crate::ingestion::live_table::get_live_table(&registries.providers, table_name);
        let _seal = match &provider {
            Some(provider) => Some(provider.seal_lock().lock_owned().await),
            None => None,
        };

        let (previous, native_uuid) = target_table(catalog, table_name, &schema, sink)
            .await
            .map_err(failed)?;
        // Everything publication needs that can be checked is checked before the
        // commit, which cannot be taken back.
        let manager = previous
            .upsert_config()
            .map(|_| registries.pk_index.shared_manager(table_name))
            .transpose()
            .map_err(failed)?;
        let target = LoadTarget {
            catalog,
            registries,
            table_name,
            native_uuid: &native_uuid,
            provider: provider.as_deref(),
            manager: manager.as_deref(),
        };
        let mut repeated_keys_left_out = 0;
        let mut replaced = ReplacedRows::default();
        if let (Some(upsert), Some(manager)) = (previous.upsert_config(), target.manager) {
            (repeated_keys_left_out, replaced) = crate::blocking::in_place(|| {
                prepare_upsert(
                    &target,
                    manager,
                    &upsert.primary_key_columns,
                    &schema,
                    &mut batches,
                )
            })
            .map_err(failed)?;
        }

        let sealed = seal_loaded(
            sink,
            LoadedSegment {
                batches,
                table_name,
                data_dir,
                schema: Arc::clone(&schema),
                indexes: SealIndexConfig {
                    star_tree: config.star_tree.as_ref(),
                    inverted_index_columns: config.inverted_index_columns.as_deref(),
                    range_index_columns: config.range_index_columns.as_deref(),
                },
                native_uuid: Some(&native_uuid),
                write_config: SegmentWriteConfig {
                    bloom_filter_columns: config.bloom_filter_columns.as_deref(),
                    sorted_column: config.sorted_column.as_deref(),
                    no_dictionary_columns: config.no_dictionary_columns.as_deref(),
                },
                memory_pool: &registries.memory_pool,
                part_limits: config.part_limits,
                deletes: &replaced.deletes,
                key_columns: previous
                    .upsert_config()
                    .map(|upsert| upsert.primary_key_columns.as_slice()),
            },
        )
        .await
        .map_err(failed)?
        .with_context(|| format!("{} has no rows to load", source_path.display()))
        .map_err(failed)?;
        publish_and_queue(
            &target,
            data_dir,
            source_path,
            sealed,
            repeated_keys_left_out,
            span,
            replaced_unsaved_rows,
        )
    }
}

/// Publish the committed segment and queue the indexes it does not have. The
/// rows are saved by now, and an error says so.
fn publish_and_queue(
    target: &LoadTarget<'_>,
    data_dir: &Path,
    source_path: &Path,
    sealed: SealedSegment,
    repeated_keys_left_out: usize,
    span: PieceSpan,
    replaced_unsaved_rows: &mut bool,
) -> Result<FileOutcome> {
    let table_name = target.table_name;
    let SealedSegment {
        metadata: segment,
        index_failures,
        key_hashes,
    } = sealed;
    let row_count = segment.row_count;
    let segment_id = segment.id.clone();

    let published = publish_loaded(target, segment, key_hashes, replaced_unsaved_rows);
    let replaced = *replaced_unsaved_rows;
    published.with_context(|| rows_are_saved(source_path, table_name, span, replaced))?;
    // Queued only now: a job exists only for a segment the catalog holds.
    target
        .registries
        .index_queue
        .submit_unbuilt(
            target.catalog,
            data_dir,
            table_name,
            &segment_id,
            &index_failures,
        )
        .with_context(|| rows_are_saved(source_path, table_name, span, replaced))?;

    Ok(FileOutcome {
        rows: row_count,
        repeated_keys_left_out,
        index_failures,
        ..FileOutcome::default()
    })
}

/// Before an upsert table's commit: drop the rows of the file a later row
/// replaces, and collect the committed rows the rest replace. Returns how many
/// rows were dropped, and those committed rows.
fn prepare_upsert(
    target: &LoadTarget<'_>,
    manager: &Mutex<PartitionUpsertManager>,
    key_columns: &[String],
    schema: &SchemaRef,
    batches: &mut Vec<RecordBatch>,
) -> Result<(usize, ReplacedRows)> {
    let mut hashes = row_key_hashes(batches, schema, key_columns)?;
    let left_out = keep_last_row_per_key(batches, &mut hashes)?;
    let replaced = committed_rows_replaced(target, manager, &hashes)?;
    Ok((left_out, replaced))
}

/// Drop every row whose key a later row of the file has, from `batches` and from
/// `hashes` (one per row, in order). A batch without such a row is left as it
/// is. Returns how many rows were dropped.
fn keep_last_row_per_key(batches: &mut Vec<RecordBatch>, hashes: &mut Vec<u64>) -> Result<usize> {
    let rows = u32::try_from(hashes.len()).context("the file has more than u32::MAX rows")?;
    let mut seen = HashSet::with_capacity(hashes.len());
    let mut earlier = RoaringBitmap::new();
    for row in (0..rows).rev() {
        if !seen.insert(hashes[row as usize]) {
            earlier.insert(row);
        }
    }
    drop(seen);
    if earlier.is_empty() {
        return Ok(0);
    }
    let mut start = 0_u32;
    for batch in batches.iter_mut() {
        let end = start + u32::try_from(batch.num_rows())?;
        if earlier.range_cardinality(start..end) > 0 {
            let keep: BooleanArray = (start..end)
                .map(|row| Some(!earlier.contains(row)))
                .collect();
            *batch = filter_record_batch(batch, &keep).context("leave out repeated keys")?;
        }
        start = end;
    }
    batches.retain(|batch| batch.num_rows() > 0);
    let mut row = 0_u32;
    hashes.retain(|_| {
        let kept = !earlier.contains(row);
        row += 1;
        kept
    });
    Ok(usize::try_from(earlier.len())?)
}

/// The committed rows the loaded keys replace, as the load's commit deletes them.
///
/// The caller holds the table's seal lock, if the table is streamed into: only a
/// seal or a load changes which committed row a key has, and an admission
/// carries it forward, so the answer holds until the load publishes.
fn committed_rows_replaced(
    target: &LoadTarget<'_>,
    manager: &Mutex<PartitionUpsertManager>,
    hashes: &[u64],
) -> Result<ReplacedRows> {
    let mut positions: HashMap<String, RoaringBitmap> = HashMap::new();
    collect_committed_rows(
        manager,
        hashes,
        StoredLocation::committed_row,
        &mut positions,
    )?;
    for segment_id in positions.keys() {
        crate::bitmap_registry::get_bitmap(
            &target.registries.bitmaps,
            target.table_name,
            segment_id,
        )
        .with_context(|| format!("segment '{segment_id}' has no validity bitmap"))?;
    }
    ReplacedRows::locate(
        target.catalog,
        target.table_name,
        positions,
        &target.registries.memory_pool,
    )
}

/// The table a load seals into, and its Iceberg generation.
///
/// A new table is created first, in Iceberg and in memory: the seal needs its
/// native generation, which the sink fences after a drop of an earlier table of
/// the same name. A seal that fails leaves the empty table.
async fn target_table(
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
    schema: &SchemaRef,
    sink: &IcebergSink,
) -> Result<(TableMetadata, String)> {
    let exists = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.get_table(table_name).is_some()
    };
    if !exists {
        sink.create_table(catalog, table_name, schema, TableSettings::default())
            .await?;
    }
    let previous = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?
        .get_table(table_name)
        .cloned()
        .with_context(|| format!("table '{table_name}' vanished during load"))?;
    let uuid = previous.table_uuid().to_owned();
    Ok((previous, uuid))
}

/// The files a `.load` path names, in name order (byte-wise: `hits_10` sorts
/// before `hits_2`).
///
/// That is the file itself, every `.parquet` and `.csv` file directly in a
/// directory (no recursion; Hive-style `key=value/` directories are not read as
/// columns), or every file a glob pattern matches. A leading `~` or `~/` is the
/// home directory. Names starting with `.` (such as macOS `._` files) are skipped
/// in a directory and by a glob wildcard.
///
/// # Errors
/// The path does not exist, the directory holds no `.parquet` or `.csv` file,
/// the glob pattern is invalid or matches no file, `~` is used with no home
/// directory, or a directory entry cannot be read.
pub fn resolve_load_sources(path: &str) -> Result<Vec<PathBuf>> {
    Ok(resolve_sources(path, home_dir().as_deref())?.files)
}

/// The home directory, from `HOME`.
fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME").map(PathBuf::from)
}

/// The files a path resolved to, and whether the path named one file itself.
#[derive(Debug)]
struct ResolvedSources {
    files: Vec<PathBuf>,
    named_file: bool,
}

/// `path` with a leading `~` or `~/` replaced by `home`.
fn expand_home(path: &str, home: Option<&Path>) -> Result<PathBuf> {
    let rest = if path == "~" {
        Some("")
    } else {
        path.strip_prefix("~/")
    };
    match rest {
        Some(rest) => {
            let home = home.context("the path starts with ~ but HOME is not set")?;
            Ok(home.join(rest))
        }
        None => Ok(PathBuf::from(path)),
    }
}

fn resolve_sources(path: &str, home: Option<&Path>) -> Result<ResolvedSources> {
    let expanded = expand_home(path, home)?;
    let literal = expanded.as_path();
    let shown = literal.display();
    let mut files = if literal.is_dir() {
        let mut files = Vec::new();
        for entry in
            std::fs::read_dir(literal).with_context(|| format!("cannot read directory {shown}"))?
        {
            let entry_path = entry
                .with_context(|| format!("cannot read directory {shown}"))?
                .path();
            let hidden = entry_path
                .file_name()
                .is_some_and(|name| name.as_encoded_bytes().starts_with(b"."));
            let supported = entry_path
                .extension()
                .is_some_and(|ext| ext == "parquet" || ext == "csv");
            if supported && !hidden && entry_path.is_file() {
                files.push(entry_path);
            }
        }
        anyhow::ensure!(
            !files.is_empty(),
            "directory {shown} has no .parquet or .csv files"
        );
        files
    } else if literal.exists() {
        return Ok(ResolvedSources {
            files: vec![expanded],
            named_file: true,
        });
    } else if path.contains(['*', '?', '[']) {
        let pattern = literal.to_str().context("the path is not valid UTF-8")?;
        let options = glob::MatchOptions {
            require_literal_leading_dot: true,
            ..glob::MatchOptions::new()
        };
        let mut files = Vec::new();
        for entry in glob::glob_with(pattern, options)
            .with_context(|| format!("invalid glob pattern {pattern}"))?
        {
            let entry_path = entry.with_context(|| format!("cannot read a match of {pattern}"))?;
            if entry_path.is_file() {
                files.push(entry_path);
            }
        }
        anyhow::ensure!(!files.is_empty(), "no files match {pattern}");
        files
    } else {
        bail!("File not found: {shown}");
    };
    files.sort();
    Ok(ResolvedSources {
        files,
        named_file: false,
    })
}

/// What [`load_files`] reports as it goes.
#[derive(Debug)]
pub enum LoadProgress<'a> {
    /// A piece of a file too large for one segment is saved.
    Piece {
        /// The file.
        path: &'a Path,
        /// The rows of the file saved so far, in file order.
        saved_through: usize,
    },
    /// A file is loaded.
    File(LoadedFile<'a>),
}

/// One loaded file.
#[derive(Debug)]
pub struct LoadedFile<'a> {
    /// The file's position in the load, from 1.
    pub number: usize,
    /// The number of files in the load.
    pub total: usize,
    /// The file.
    pub path: &'a Path,
    /// The rows it added.
    pub rows: usize,
    /// The rows of an upsert table's file not stored because a later row of the
    /// file has their key.
    pub repeated_keys_left_out: usize,
    /// The indexes its segment does not have, and why.
    pub index_failures: &'a [IndexFailure],
}

/// Load every file `path` names into `table_name`, in name order. Returns the
/// total rows loaded.
///
/// Files are loaded one at a time (see [`resolve_load_sources`]): each is read,
/// sealed and published before the next is read. `progress` is called after each
/// piece of a file saved in pieces, and after each file.
///
/// Each file is published as [`load_file`] publishes it, so for an upsert table a
/// later file's rows win over an earlier file's for the same key.
///
/// # Errors
/// As [`resolve_load_sources`], and as [`load_file`] for the first file that
/// fails. That error names the file and how many files were already loaded; those
/// stay loaded, and no later file is read.
pub async fn load_files(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    path: &str,
    table_name: &str,
    sink: &IcebergSink,
    registries: &LoadRegistries,
    mut progress: impl FnMut(&LoadProgress<'_>),
) -> Result<usize> {
    let ResolvedSources { files, named_file } = resolve_sources(path, home_dir().as_deref())?;
    let total = files.len();
    let mut rows_total = 0_usize;
    for (index, file) in files.iter().enumerate() {
        let loaded = load_one(
            catalog,
            data_dir,
            file,
            table_name,
            sink,
            registries,
            |saved_through| {
                progress(&LoadProgress::Piece {
                    path: file,
                    saved_through,
                });
            },
        )
        .await;
        // A file the user named keeps `load_file`'s own error; a directory's or a
        // glob's error names the file, even when it matched only one.
        let FileOutcome {
            rows,
            repeated_keys_left_out,
            index_failures,
            replaced_unsaved_rows: _,
        } = if named_file {
            loaded?
        } else {
            loaded.with_context(|| {
                format!(
                    "{} failed ({index} of {total} files were loaded before it)",
                    file.display()
                )
            })?
        };
        rows_total += rows;
        progress(&LoadProgress::File(LoadedFile {
            number: index + 1,
            total,
            path: file,
            rows,
            repeated_keys_left_out,
            index_failures: &index_failures,
        }));
    }
    Ok(rows_total)
}

/// Publish the sealed segment: through the upsert registries for an upsert table,
/// else as plain catalog membership. `key_hashes` are the upsert keys of the
/// committed rows, from the seal: nothing is read back after the commit.
/// Returns whether it replaced unsaved rows.
fn publish_loaded(
    target: &LoadTarget<'_>,
    segment: SegmentMetadata,
    key_hashes: Option<Vec<u64>>,
    replaced_unsaved_rows: &mut bool,
) -> Result<()> {
    let table_name = target.table_name;
    if let Some(manager) = target.manager {
        let key_hashes = key_hashes.context("the seal of an upsert table returned no keys")?;
        anyhow::ensure!(
            key_hashes.len() == segment.row_count,
            "{} keys for a segment of {} rows",
            key_hashes.len(),
            segment.row_count
        );
        crate::blocking::in_place(|| {
            publish_loaded_upsert(target, manager, segment, &key_hashes, replaced_unsaved_rows)
        })
    } else {
        // A table being streamed into publishes through its provider, so the
        // new segment is visible at once instead of at the next flush.
        let add = || -> Result<()> {
            let mut cat = target
                .catalog
                .write()
                .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
            cat.add_segment(table_name, segment)?;
            drop(cat);
            Ok(())
        };
        if let Some(provider) = target.provider {
            provider.with_publication(target.catalog, table_name, add)?;
        } else {
            add()?;
        }
        Ok(())
    }
}

/// Publish a loaded segment of an upsert table: membership, its initial validity
/// bitmap and the invalidation of every sealed row a loaded row overwrites are one
/// catalog+registry critical section, then the primary-key index entries move.
/// Holds the table's manager throughout, as the streaming seal does, so a
/// concurrent upsert cannot interleave.
///
/// The index is read and written [`LOOKUP_CHUNK`] keys at a time, so what is held
/// for a segment's keys is the bitmaps of the rows it replaces. As in the
/// streaming seal, a write that fails after the publication is an error and a
/// restart rebuilds the index.
fn publish_loaded_upsert(
    target: &LoadTarget<'_>,
    manager: &Mutex<PartitionUpsertManager>,
    segment: SegmentMetadata,
    key_hashes: &[u64],
    replaced_unsaved_rows: &mut bool,
) -> Result<()> {
    let LoadTarget {
        catalog,
        registries,
        table_name,
        native_uuid,
        provider,
        manager: _,
    } = *target;
    // The flush's order: the table's writer lock, then the key index manager.
    let change = || -> Result<()> {
        let mut manager = manager
            .lock()
            .map_err(|e| anyhow::anyhow!("upsert manager poisoned during load: {e}"))?;
        let segment_id = segment.id.clone();
        // Every loaded row has its own key, so every row is valid.
        let rows =
            u32::try_from(key_hashes.len()).context("loaded segment row count exceeds u32::MAX")?;
        let mut initial = RoaringBitmap::new();
        initial.insert_range(0..rows);
        // Collect every prior immutable row the loaded rows supersede before
        // anything is published. They are applied in the same catalog+registry
        // critical section as the new segment, so a reader can never observe the
        // new row without the invalidations that hide the old one; the registry
        // validates every touched segment there before membership changes.
        let mut invalidations: HashMap<String, RoaringBitmap> = HashMap::new();
        let mut hot: Vec<crate::upsert::manager::HotRows> = Vec::new();
        // For each chunk of keys, how many the index does not have yet.
        let mut added = Vec::with_capacity(key_hashes.len().div_ceil(LOOKUP_CHUNK));
        for chunk in key_hashes.chunks(LOOKUP_CHUNK) {
            let mut new = 0_u64;
            for &hash in chunk {
                match manager.lookup_stored(hash)? {
                    None => new += 1,
                    Some(StoredLocation::Immutable { segment_id, doc_id }) => {
                        invalidations.entry(segment_id).or_default().insert(doc_id);
                    }
                    Some(previous @ StoredLocation::Mutable { .. }) => {
                        // A retired segment's row is gone: nothing to invalidate.
                        if let Some(location) = manager.resolve(previous)
                            && let SegmentRef::Mutable(mutable) = &location.segment_ref
                        {
                            crate::upsert::manager::push_hot_invalidation(
                                &mut hot,
                                mutable,
                                location.doc_id,
                            );
                        }
                    }
                }
            }
            added.push(new);
        }
        // The hot rows the loaded keys supersede are invalidated, then the
        // segment is published; a failed publication puts them back.
        let found_unsaved = !hot.is_empty();
        let applied = crate::upsert::manager::invalidate_hot_rows(hot)?;
        if let Err(error) = crate::bitmap_registry::publish_segment(
            catalog,
            &registries.bitmaps,
            table_name,
            native_uuid,
            segment,
            Some(initial),
            invalidations,
        ) {
            crate::upsert::manager::restore_hot_rows(&applied)?;
            return Err(error);
        }
        // Recorded at once: the rows are replaced even if what follows fails.
        *replaced_unsaved_rows |= found_unsaved;
        let mut doc_id = 0_u32;
        for (chunk, new) in key_hashes.chunks(LOOKUP_CHUNK).zip(added) {
            let writes = (doc_id..).zip(chunk).map(|(doc_id, &hash)| {
                let location = StoredLocation::Immutable {
                    segment_id: segment_id.clone(),
                    doc_id,
                };
                (hash, location)
            });
            manager.write_stored(writes, new)?;
            doc_id += u32::try_from(chunk.len())?;
        }
        drop(manager);
        Ok(())
    };
    // The new segment and the rows it replaced become visible in one snapshot.
    if let Some(provider) = provider {
        provider.with_publication(catalog, table_name, change)
    } else {
        change()
    }
}

/// Rows read from a file, ready to seal as one segment that has no source
/// offsets.
#[derive(Debug)]
pub struct LoadedSegment<'a> {
    /// The rows, with transforms applied.
    pub batches: Vec<RecordBatch>,
    /// The table the segment belongs to.
    pub table_name: &'a str,
    /// Where the segment directory with the sidecar indexes goes.
    pub data_dir: &'a Path,
    /// The schema of `batches`, derived columns included.
    pub schema: SchemaRef,
    /// Sidecar indexes to build.
    pub indexes: SealIndexConfig<'a>,
    /// The table's native generation, when the table already exists.
    pub native_uuid: Option<&'a str>,
    /// Parquet write tuning (bloom, sorted and no-dictionary columns).
    pub write_config: SegmentWriteConfig<'a>,
    /// The shared pool the star-tree build is counted in.
    pub memory_pool: &'a Arc<dyn MemoryPool>,
    /// As [`SealInput::deletes`].
    pub deletes: &'a [PositionDeletes],
    /// As [`SealInput::key_columns`]; a loaded segment's id is never replayed.
    pub key_columns: Option<&'a [String]>,
    /// As [`SealInput::part_limits`].
    pub part_limits: PartLimits,
}

/// Seal `segment` through [`seal_segment`] as a segment with a ULID id and an
/// empty offset watermark. Returns `None` when there are no rows. Registers
/// nothing in the catalog.
///
/// # Errors
/// As [`seal_segment`].
pub async fn seal_loaded(
    sink: &IcebergSink,
    segment: LoadedSegment<'_>,
) -> Result<Option<SealedSegment>> {
    let LoadedSegment {
        batches,
        table_name,
        data_dir,
        schema,
        indexes,
        native_uuid,
        write_config,
        memory_pool,
        deletes,
        key_columns,
        part_limits,
    } = segment;
    seal_segment(
        sink,
        SealInput {
            batches,
            table_name,
            data_dir,
            schema,
            indexes,
            segment_id: ulid::Ulid::new().to_string(),
            watermark: &OffsetWatermark::new(table_name, Vec::new()),
            native_uuid,
            write_config,
            deletes,
            memory_pool,
            key_columns,
            part_limits,
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn touch(path: &Path) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, "x").unwrap();
    }

    fn names(sources: &ResolvedSources) -> Vec<String> {
        sources
            .files
            .iter()
            .map(|file| file.file_name().unwrap().to_string_lossy().into_owned())
            .collect()
    }

    #[test]
    fn only_the_last_row_of_each_key_is_kept_across_batches() {
        use datafusion::arrow::array::Int64Array;

        let batch = |values: &[i64]| {
            RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(values.to_vec())) as _)])
                .unwrap()
        };
        // Batch 0 loses one row, batch 1 all of its rows, batch 2 none.
        let mut batches = vec![batch(&[0, 1, 2]), batch(&[3, 4]), batch(&[5, 6, 7])];
        let mut hashes = vec![10, 11, 12, 13, 14, 11, 13, 14];
        assert_eq!(keep_last_row_per_key(&mut batches, &mut hashes).unwrap(), 3);
        assert_eq!(batches, [batch(&[0, 2]), batch(&[5, 6, 7])]);
        assert_eq!(hashes, [10, 12, 11, 13, 14]);
    }

    #[test]
    fn a_leading_tilde_is_the_home_directory_for_files_directories_and_globs() {
        let home = tempfile::tempdir().unwrap();
        touch(&home.path().join("data/a.parquet"));
        touch(&home.path().join("data/b.csv"));
        let home = Some(home.path());

        let file = resolve_sources("~/data/a.parquet", home).unwrap();
        assert!(file.named_file);
        assert_eq!(names(&file), ["a.parquet"]);
        let dir = resolve_sources("~/data", home).unwrap();
        assert!(!dir.named_file);
        assert_eq!(names(&dir), ["a.parquet", "b.csv"]);
        let glob = resolve_sources("~/data/*.parquet", home).unwrap();
        assert_eq!(names(&glob), ["a.parquet"]);
        assert!(
            resolve_sources("~/data", None)
                .unwrap_err()
                .to_string()
                .contains("HOME")
        );
    }

    #[test]
    fn hidden_files_are_skipped_by_a_directory_and_a_wildcard_and_names_sort_bytewise() {
        let dir = tempfile::tempdir().unwrap();
        for name in [
            "hits_2.parquet",
            "hits_10.parquet",
            ".hidden.parquet",
            "._hits_0.parquet",
        ] {
            touch(&dir.path().join(name));
        }
        let path = dir.path().to_str().unwrap();
        let listed = resolve_sources(path, None).unwrap();
        assert_eq!(names(&listed), ["hits_10.parquet", "hits_2.parquet"]);
        let globbed = resolve_sources(&format!("{path}/*.parquet"), None).unwrap();
        assert_eq!(names(&globbed), ["hits_10.parquet", "hits_2.parquet"]);
    }
}
