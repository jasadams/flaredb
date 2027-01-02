// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Inverted (bitmap) indexes for fast equality filtering on dimension columns.
//!
//! An inverted index maps each distinct value of a column to a `RoaringBitmap`
//! of row indices where that value appears. One file per segment
//! (`inverted.{generation}.idx`) holds every indexed column, and a lookup reads
//! only the parts of it that it needs:
//!
//! ```text
//! magic "FLIDX\x03"
//! per column, in name order:
//!   one serialized RoaringBitmap per value, in value order
//!   value blocks of up to 512 values in byte order:
//!     count u32, then per value: length u32, bytes, extent of its bitmap
//!   block list: count u32, then per block: length u32, first value, extent of it
//! directory: count u32, then per column: length u32, name, extent of its block list
//! trailer: extent of the directory, magic "FLIDX\x03"
//! ```
//!
//! An extent is an offset (u64), a length (u32) and the xxHash64 of those bytes
//! (u64); all integers are little-endian. Every extent is checked against its
//! checksum before it is decoded, so a damaged file is an error and never a
//! wrong set of rows.
//!
//! The index is built during segment creation for columns specified in the
//! table's `inverted_index_columns` catalog config.

use std::collections::HashMap;
use std::fs::File;
use std::io::{BufWriter, ErrorKind, Write};
use std::os::unix::fs::FileExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, ensure};
use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::arrow::datatypes::DataType;
use roaring::RoaringBitmap;
use xxhash_rust::xxh64::xxh64;

use crate::index_cache::{IndexFileGeneration, InvertedIndexCache};
use crate::index_memory::BuildMemory;
use crate::index_staging::IndexStaging;

/// Magic bytes identifying a `FlareDB` inverted index file, plus a format version byte.
const MAGIC: &[u8; 6] = b"FLIDX\x03";

/// The magic of the formats older builds wrote. Such a file is not read: the
/// startup rebuild replaces it.
const OLDER_MAGIC: [&[u8; 6]; 2] = [b"FLIDX\x01", b"FLIDX\x02"];

/// Values in one value block: what one lookup reads besides its bitmap.
const BLOCK_VALUES: usize = 512;

/// Bytes of a serialized [`Extent`].
const EXTENT_BYTES: usize = 20;

/// Bytes of the trailer: the directory's extent and the magic.
const TRAILER_BYTES: usize = EXTENT_BYTES + MAGIC.len();

/// An inverted index being built over one or more columns of a segment.
///
/// Each indexed column maps its distinct string-encoded values to a
/// `RoaringBitmap` of matching row offsets. The bitmaps use absolute row
/// indices across all `RecordBatch`es used to build the index.
#[derive(Debug)]
pub struct InvertedIndex {
    /// `column_name` -> (value -> bitmap of matching row indices)
    columns: HashMap<String, HashMap<String, RoaringBitmap>>,
}

impl InvertedIndex {
    /// Build an inverted index from a slice of `RecordBatch`es.
    ///
    /// Only columns listed in `index_columns` are indexed. Columns not found
    /// in the batch schema are silently skipped (the caller is responsible for
    /// validating column names against the table schema at config time).
    ///
    /// Supported column types: `Utf8`, `LargeUtf8`, `Int8`..`Int64`,
    /// `UInt8`..`UInt64`, `Float32`, `Float64`. Columns of other types are
    /// left out of the index with a warning, so a predicate on them is not
    /// answered here.
    pub fn build(batches: &[RecordBatch], index_columns: &[String]) -> Result<Self> {
        let mut columns: HashMap<String, HashMap<String, RoaringBitmap>> =
            HashMap::with_capacity(index_columns.len());

        if batches.is_empty() {
            return Ok(Self { columns });
        }

        let schema = batches[0].schema();

        for col_name in index_columns {
            let Ok(col_idx) = schema.index_of(col_name) else {
                // Column not in schema — skip silently (validated at config time).
                continue;
            };
            let data_type = schema.field(col_idx).data_type();
            if !is_indexable_type(data_type) {
                tracing::warn!(
                    "unsupported data type {data_type} for inverted index — skipping column \
                     '{col_name}'"
                );
                continue;
            }

            let mut value_map: HashMap<String, RoaringBitmap> = HashMap::new();
            let mut global_row: u32 = 0;

            for batch in batches {
                let array = batch.column(col_idx);
                let num_rows = batch.num_rows();

                add_array_to_value_map(&mut value_map, array, global_row, num_rows)?;

                global_row = global_row
                    .checked_add(
                        u32::try_from(num_rows)
                            .context("row count exceeds u32 for inverted index")?,
                    )
                    .context("cumulative row count exceeds u32 for inverted index")?;
            }

            columns.insert(col_name.clone(), value_map);
        }

        Ok(Self { columns })
    }

    /// Serialize the inverted index to a writer, in the layout the module
    /// documentation describes.
    ///
    /// # Errors
    /// Writing fails, or a length does not fit its field.
    pub fn write_to<W: Write>(&self, writer: &mut W) -> Result<()> {
        let mut output = Output {
            writer,
            position: 0,
        };
        output.append(MAGIC)?;

        // Sorted for deterministic output, and so lookups can search.
        let mut columns: Vec<_> = self.columns.iter().collect();
        columns.sort_unstable_by_key(|(name, _)| name.as_str());

        let mut directory = Vec::new();
        put_count(&mut directory, columns.len())?;
        for (name, value_map) in columns {
            let mut values: Vec<_> = value_map.iter().collect();
            values.sort_unstable_by_key(|(value, _)| value.as_str());

            let mut column = ColumnWriter::default();
            for (value, bitmap) in values {
                column.value(&mut output, value, bitmap)?;
            }
            column.finish(&mut output, name, &mut directory)?;
        }
        finish_file(&mut output, &directory)
    }

    /// Roughly what this holds in memory.
    fn estimated_byte_size(&self) -> usize {
        self.columns
            .values()
            .flatten()
            .map(|(value, bitmap)| {
                value.len()
                    + std::mem::size_of::<(String, RoaringBitmap)>()
                    + bitmap.serialized_size()
            })
            .sum()
    }
}

/// The values of one column as they are written, in value order. Each value
/// block follows its bitmaps, so only the block list is kept.
#[derive(Default)]
struct ColumnWriter {
    block: Vec<u8>,
    first: Box<str>,
    in_block: usize,
    block_list: Vec<u8>,
    blocks: usize,
}

impl ColumnWriter {
    fn value<W: Write>(
        &mut self,
        output: &mut Output<'_, W>,
        value: &str,
        bitmap: &RoaringBitmap,
    ) -> Result<()> {
        let mut bytes = Vec::with_capacity(bitmap.serialized_size());
        bitmap
            .serialize_into(&mut bytes)
            .context("failed to serialize RoaringBitmap")?;
        let extent = output.append(&bytes)?;
        if self.in_block == 0 {
            self.first = value.into();
        }
        put_str(&mut self.block, value)?;
        extent.put(&mut self.block);
        self.in_block += 1;
        if self.in_block == BLOCK_VALUES {
            self.end_block(output)?;
        }
        Ok(())
    }

    fn end_block<W: Write>(&mut self, output: &mut Output<'_, W>) -> Result<()> {
        let mut block = Vec::with_capacity(4 + self.block.len());
        put_count(&mut block, self.in_block)?;
        block.append(&mut self.block);
        put_str(&mut self.block_list, &self.first)?;
        output.append(&block)?.put(&mut self.block_list);
        self.in_block = 0;
        self.blocks += 1;
        Ok(())
    }

    fn finish<W: Write>(
        mut self,
        output: &mut Output<'_, W>,
        name: &str,
        directory: &mut Vec<u8>,
    ) -> Result<()> {
        if self.in_block > 0 {
            self.end_block(output)?;
        }
        let mut block_list = Vec::with_capacity(4 + self.block_list.len());
        put_count(&mut block_list, self.blocks)?;
        block_list.append(&mut self.block_list);
        put_str(directory, name)?;
        output.append(&block_list)?.put(directory);
        Ok(())
    }
}

/// The directory and the trailer that end a file.
fn finish_file<W: Write>(output: &mut Output<'_, W>, directory: &[u8]) -> Result<()> {
    let mut trailer = Vec::with_capacity(TRAILER_BYTES);
    output.append(directory)?.put(&mut trailer);
    trailer.extend_from_slice(MAGIC);
    output.append(&trailer)?;
    Ok(())
}

/// A writer that knows where the next bytes go.
struct Output<'a, W: Write> {
    writer: &'a mut W,
    position: u64,
}

impl<W: Write> Output<'_, W> {
    fn append(&mut self, bytes: &[u8]) -> Result<Extent> {
        let extent = Extent {
            offset: self.position,
            len: u32::try_from(bytes.len()).context("inverted index part exceeds u32")?,
            checksum: xxh64(bytes, 0),
        };
        self.writer
            .write_all(bytes)
            .context("failed to write inverted index")?;
        self.position += u64::from(extent.len);
        Ok(extent)
    }
}

fn put_count(buffer: &mut Vec<u8>, count: usize) -> Result<()> {
    let count = u32::try_from(count).context("inverted index count exceeds u32")?;
    buffer.extend_from_slice(&count.to_le_bytes());
    Ok(())
}

fn put_str(buffer: &mut Vec<u8>, value: &str) -> Result<()> {
    put_count(buffer, value.len())?;
    buffer.extend_from_slice(value.as_bytes());
    Ok(())
}

/// One checksummed run of bytes of the file.
#[derive(Debug, Clone, Copy)]
struct Extent {
    offset: u64,
    len: u32,
    checksum: u64,
}

impl Extent {
    fn put(self, buffer: &mut Vec<u8>) {
        buffer.extend_from_slice(&self.offset.to_le_bytes());
        buffer.extend_from_slice(&self.len.to_le_bytes());
        buffer.extend_from_slice(&self.checksum.to_le_bytes());
    }

    /// The bytes, once they are shown to be those that were written.
    fn read(self, file: &File, file_len: u64) -> Result<Vec<u8>> {
        ensure!(
            self.offset
                .checked_add(u64::from(self.len))
                .is_some_and(|end| end <= file_len),
            "{} bytes at offset {} are beyond the end of the file",
            self.len,
            self.offset
        );
        let mut bytes = vec![0; self.len as usize];
        file.read_exact_at(&mut bytes, self.offset)
            .with_context(|| format!("failed to read at offset {}", self.offset))?;
        ensure!(
            xxh64(&bytes, 0) == self.checksum,
            "checksum mismatch at offset {}",
            self.offset
        );
        Ok(bytes)
    }
}

/// The unread part of a section already checked against its checksum.
struct Input<'a>(&'a [u8]);

impl<'a> Input<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let (taken, rest) = self
            .0
            .split_at_checked(len)
            .context("section is too short")?;
        self.0 = rest;
        Ok(taken)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        self.take(N)?.try_into().context("section is too short")
    }

    fn count(&mut self) -> Result<usize> {
        Ok(u32::from_le_bytes(self.array()?) as usize)
    }

    fn str(&mut self) -> Result<&'a str> {
        let len = self.count()?;
        std::str::from_utf8(self.take(len)?).context("invalid UTF-8 in inverted index string")
    }

    fn extent(&mut self) -> Result<Extent> {
        Ok(Extent {
            offset: u64::from_le_bytes(self.array()?),
            len: u32::from_le_bytes(self.array()?),
            checksum: u64::from_le_bytes(self.array()?),
        })
    }
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

/// Where the value blocks of each indexed column are: what is kept in memory of
/// an index file. Bitmaps and values are read when they are asked for.
#[derive(Debug)]
pub struct InvertedDirectory {
    columns: Vec<(String, Vec<Block>)>,
    file_len: u64,
}

#[derive(Debug)]
struct Block {
    first: Box<str>,
    extent: Extent,
}

impl InvertedDirectory {
    /// Read the block lists of an open index file. A file of an older format
    /// covers no column.
    ///
    /// # Errors
    /// The file cannot be read, or is not a whole, undamaged index file.
    pub(crate) fn read(file: &File) -> Result<Self> {
        let file_len = file.metadata().context("failed to read file size")?.len();
        let mut magic = [0; MAGIC.len()];
        file.read_exact_at(&mut magic, 0)
            .context("failed to read magic bytes")?;
        // A current file with a damaged version byte still ends as a current
        // one, and is an error rather than an older file.
        let mut end = [0; MAGIC.len()];
        if let Some(end_at) = file_len.checked_sub(MAGIC.len() as u64) {
            file.read_exact_at(&mut end, end_at)
                .context("failed to read the closing magic bytes")?;
        }
        if OLDER_MAGIC.contains(&&magic) && &end != MAGIC {
            tracing::debug!("inverted index of an older format is not read");
            return Ok(Self {
                columns: Vec::new(),
                file_len,
            });
        }
        ensure!(
            &magic == MAGIC,
            "invalid inverted index magic: expected {MAGIC:?}, got {magic:?}"
        );

        let trailer_at = file_len
            .checked_sub(TRAILER_BYTES as u64)
            .context("the file is truncated")?;
        let mut trailer = [0; TRAILER_BYTES];
        file.read_exact_at(&mut trailer, trailer_at)
            .context("failed to read the trailer")?;
        ensure!(
            trailer.ends_with(MAGIC),
            "the file is truncated: it does not end with its trailer"
        );

        let directory = Input(&trailer).extent()?.read(file, file_len)?;
        let mut directory = Input(&directory);
        let mut columns = Vec::new();
        for _ in 0..directory.count()? {
            let name = directory.str()?.to_owned();
            let block_list = directory.extent()?.read(file, file_len)?;
            let mut block_list = Input(&block_list);
            let count = block_list.count()?;
            let mut blocks = Vec::new();
            for _ in 0..count {
                blocks.push(Block {
                    first: block_list.str()?.into(),
                    extent: block_list.extent()?,
                });
            }
            blocks.shrink_to_fit();
            columns.push((name, blocks));
        }
        Ok(Self { columns, file_len })
    }

    /// Whether `column` is indexed.
    #[must_use]
    pub fn covers(&self, column: &str) -> bool {
        self.blocks(column).is_some()
    }

    fn blocks(&self, column: &str) -> Option<&[Block]> {
        self.columns
            .iter()
            .find(|(name, _)| name == column)
            .map(|(_, blocks)| blocks.as_slice())
    }

    /// Bytes this holds in memory, for the cache's accounting.
    #[must_use]
    pub fn estimated_byte_size(&self) -> usize {
        self.columns
            .iter()
            .map(|(name, blocks)| {
                std::mem::size_of::<(String, Vec<Block>)>()
                    + name.len()
                    + blocks
                        .iter()
                        .map(|block| std::mem::size_of::<Block>() + block.first.len())
                        .sum::<usize>()
            })
            .sum::<usize>()
            + std::mem::size_of::<Self>()
    }
}

/// One open index file, for the lookups of one predicate.
///
/// The handle and the block lists are of the same file, whatever happens to the
/// path meanwhile. It is closed when this is dropped.
#[derive(Debug)]
pub struct InvertedIndexReader {
    file: File,
    path: PathBuf,
    directory: Arc<InvertedDirectory>,
}

impl InvertedIndexReader {
    /// Open the index file at `path`, taking its block lists from `cache` when
    /// they were read from this same file. `None` when there is no file: the
    /// segment has no index.
    ///
    /// # Errors
    /// The file is there but cannot be read, or is damaged.
    pub fn open(path: &Path, cache: &InvertedIndexCache) -> Result<Option<Self>> {
        let file = match File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(unreadable(path, &error.into())),
        };
        let directory = file
            .metadata()
            .context("failed to read file metadata")
            .and_then(|metadata| IndexFileGeneration::of(&metadata))
            .and_then(|generation| {
                cache.get_or_load_open(path, generation, || InvertedDirectory::read(&file))
            })
            .map_err(|error| unreadable(path, &error))?;
        Ok(Some(Self {
            file,
            path: path.to_path_buf(),
            directory,
        }))
    }

    /// Whether `column` is indexed.
    #[must_use]
    pub fn covers(&self, column: &str) -> bool {
        self.directory.covers(column)
    }

    /// The rows of each of `values` that `column` holds, one bitmap per value
    /// found. `None` when the column is not indexed. Reads each value block a
    /// value can be in once, and the bitmaps of the values found.
    ///
    /// # Errors
    /// A part of the file it reads cannot be read, or is damaged.
    pub fn lookup(&self, column: &str, values: &[&str]) -> Result<Option<Vec<RoaringBitmap>>> {
        self.directory
            .blocks(column)
            .map(|blocks| self.find(blocks, values))
            .transpose()
            .map_err(|error| unreadable(&self.path, &error))
    }

    fn find(&self, blocks: &[Block], values: &[&str]) -> Result<Vec<RoaringBitmap>> {
        let mut wanted = values.to_vec();
        wanted.sort_unstable();
        wanted.dedup();

        let mut found = Vec::new();
        let mut rest = wanted.as_slice();
        while let Some(&value) = rest.first() {
            // The block that can hold `value`: the last to start at or before it.
            let Some(index) = blocks
                .partition_point(|block| &*block.first <= value)
                .checked_sub(1)
            else {
                rest = &rest[1..];
                continue;
            };
            let in_block = blocks.get(index + 1).map_or(rest.len(), |next| {
                rest.partition_point(|value| *value < &*next.first)
            });
            let (here, later) = rest.split_at(in_block);
            rest = later;

            let bytes = blocks[index]
                .extent
                .read(&self.file, self.directory.file_len)?;
            let mut block = Input(&bytes);
            let mut entries = Vec::with_capacity(BLOCK_VALUES);
            for _ in 0..block.count()? {
                entries.push((block.str()?, block.extent()?));
            }
            for value in here {
                if let Ok(entry) = entries.binary_search_by(|(held, _)| held.cmp(value)) {
                    let bytes = entries[entry].1.read(&self.file, self.directory.file_len)?;
                    found.push(
                        RoaringBitmap::deserialize_from(bytes.as_slice())
                            .context("failed to deserialize RoaringBitmap")?,
                    );
                }
            }
        }
        Ok(found)
    }
}

/// The error for an index file that is there but cannot be used. Queries fail
/// with it, so it says how to recover.
fn unreadable(path: &Path, error: &anyhow::Error) -> anyhow::Error {
    anyhow!(
        "inverted index file {} is damaged or unreadable: {error:#}. Delete that file and \
         restart FlareDB to rebuild it",
        path.display()
    )
}

// ---------------------------------------------------------------------------
// Building in parts
// ---------------------------------------------------------------------------

/// An inverted index being built from a segment's rows a part at a time.
///
/// Each part is indexed on its own and written to a temporary file; the files
/// are then merged, at most [`MERGE_FAN_IN`] at a time. Parts must be added in the data file's row order, since
/// the index names rows by their place in it.
#[derive(Debug)]
pub struct InvertedParts<'a> {
    columns: &'a [String],
    staging: IndexStaging,
    memory: &'a BuildMemory,
    /// Each part's file and the row number of its first row.
    parts: Vec<(PathBuf, u32)>,
    rows: u32,
}

impl<'a> InvertedParts<'a> {
    /// A build of `columns` with no part yet. Temporary files go in a private
    /// directory under `scratch`, removed when this is dropped.
    ///
    /// # Errors
    /// The directory cannot be created.
    pub fn new(columns: &'a [String], scratch: &Path, memory: &'a BuildMemory) -> Result<Self> {
        Ok(Self {
            columns,
            staging: IndexStaging::new_in(scratch)?,
            memory,
            parts: Vec::new(),
            rows: 0,
        })
    }

    /// Index the next rows of the segment.
    ///
    /// # Errors
    /// There are more rows than a bitmap holds, writing fails, or `memory`
    /// refuses.
    pub fn add(&mut self, batches: &[RecordBatch]) -> Result<()> {
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if rows == 0 {
            return Ok(());
        }
        let index = InvertedIndex::build(batches, self.columns)?;
        let held = self.memory.buffer();
        held.set(index.estimated_byte_size())?;
        let path = self
            .staging
            .path()
            .join(format!("part-{}", self.parts.len()));
        write_file(&path, |writer| index.write_to(writer))?;
        self.parts.push((path, self.rows));
        self.rows = u32::try_from(rows)
            .ok()
            .and_then(|rows| self.rows.checked_add(rows))
            .context("row count exceeds u32 for inverted index")?;
        Ok(())
    }

    /// Merge `parts` into a file at `output` whose row numbers count from row
    /// `first` of the segment.
    fn merge(&self, parts: &[(PathBuf, u32)], first: u32, output: &Path) -> Result<()> {
        let shifts: Vec<_> = parts
            .iter()
            .map(|&(_, start)| move |rows: RoaringBitmap| shift(rows, start - first))
            .collect();
        let inputs: Vec<_> = parts
            .iter()
            .zip(&shifts)
            .map(|((path, _), rows)| InvertedInput { path, rows })
            .collect();
        write_file(output, |writer| {
            merge_inverted_indexes(&inputs, writer, self.memory)
        })
    }

    /// Merge the parts into the index file at `path`. With no rows it covers no
    /// column.
    ///
    /// # Errors
    /// A file operation fails, or `memory` refuses.
    pub fn publish(mut self, path: &Path) -> Result<()> {
        // A merge holds its inputs open, so many parts are first merged into
        // fewer, larger ones.
        let mut pass = 0;
        while self.parts.len() > MERGE_FAN_IN {
            let mut fewer = Vec::new();
            for (number, group) in self.parts.chunks(MERGE_FAN_IN).enumerate() {
                let merged = self.staging.path().join(format!("merged-{pass}-{number}"));
                let first = group[0].1;
                self.merge(group, first, &merged)?;
                for (part, _) in group {
                    std::fs::remove_file(part).context("remove a merged inverted index part")?;
                }
                fewer.push((merged, first));
            }
            self.parts = fewer;
            pass += 1;
        }
        let temporary = temporary_path(path);
        if self.parts.is_empty() {
            let empty = InvertedIndex::build(&[], self.columns)?;
            write_file(&temporary, |writer| empty.write_to(writer))?;
        } else if let [(part, _)] = self.parts.as_slice() {
            std::fs::rename(part, &temporary).context("move the inverted index part")?;
            File::open(&temporary)
                .and_then(|file| file.sync_all())
                .context("failed to fsync temp inverted index file")?;
        } else {
            self.merge(&self.parts, 0, &temporary)?;
        }
        std::fs::rename(&temporary, path).with_context(|| {
            format!(
                "failed to rename inverted index: {} -> {}",
                temporary.display(),
                path.display()
            )
        })
    }
}

/// The most index files one merge reads, and so holds open.
const MERGE_FAN_IN: usize = 64;

fn temporary_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".tmp");
    PathBuf::from(name)
}

/// Create the file at `path`, give it to `write` and sync it.
fn write_file(path: &Path, write: impl FnOnce(&mut BufWriter<File>) -> Result<()>) -> Result<()> {
    let file = File::create(path).with_context(|| {
        format!(
            "failed to create temp inverted index file: {}",
            path.display()
        )
    })?;
    let mut writer = BufWriter::new(file);
    write(&mut writer).context("failed to write inverted index")?;
    writer
        .into_inner()
        .context("failed to flush temp inverted index file")?
        .sync_all()
        .context("failed to fsync temp inverted index file")
}

fn shift(rows: RoaringBitmap, by: u32) -> RoaringBitmap {
    if by == 0 {
        return rows;
    }
    // A part's rows plus its first row stay within the segment's u32 count.
    rows.into_iter().map(|row| row + by).collect()
}

/// One index to merge: its file, and what its row numbers become in the
/// merged index.
pub struct InvertedInput<'a> {
    pub path: &'a Path,
    pub rows: &'a dyn Fn(RoaringBitmap) -> RoaringBitmap,
}

impl std::fmt::Debug for InvertedInput<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InvertedInput")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

/// One input's values of one column, read a block at a time.
struct Values<'a> {
    file: &'a File,
    file_len: u64,
    blocks: std::slice::Iter<'a, Block>,
    /// The values of the current block not yet merged, the last first.
    block: Vec<(Box<str>, Extent)>,
    block_bytes: usize,
}

impl Values<'_> {
    /// Read the next block when the current one is used up.
    fn refill(&mut self) -> Result<()> {
        if !self.block.is_empty() {
            return Ok(());
        }
        self.block_bytes = 0;
        let Some(block) = self.blocks.next() else {
            return Ok(());
        };
        let bytes = block.extent.read(self.file, self.file_len)?;
        let mut input = Input(&bytes);
        for _ in 0..input.count()? {
            self.block.push((input.str()?.into(), input.extent()?));
        }
        self.block.reverse();
        self.block_bytes =
            bytes.len() + self.block.capacity() * std::mem::size_of::<(Box<str>, Extent)>();
        Ok(())
    }

    fn head(&self) -> Option<&str> {
        self.block.last().map(|(value, _)| &**value)
    }
}

/// Merge index files, which index the same columns, into one.
///
/// In the file written to `writer` each value holds the rows every input holds
/// for it. One block of
/// values per input and one value's rows are in memory at a time.
///
/// # Errors
/// An input cannot be read or indexes other columns, writing fails, or
/// `memory` refuses.
pub fn merge_inverted_indexes<W: Write>(
    inputs: &[InvertedInput<'_>],
    writer: &mut W,
    memory: &BuildMemory,
) -> Result<()> {
    let open = inputs
        .iter()
        .map(|input| {
            let file = File::open(input.path)
                .with_context(|| format!("failed to open {}", input.path.display()))?;
            let directory = InvertedDirectory::read(&file)?;
            Ok((file, directory))
        })
        .collect::<Result<Vec<_>>>()?;
    let (_, first) = open.first().context("no inverted indexes to merge")?;
    let names: Vec<&str> = first
        .columns
        .iter()
        .map(|(name, _)| name.as_str())
        .collect();
    ensure!(
        open.iter().all(|(_, directory)| directory
            .columns
            .iter()
            .map(|(name, _)| name.as_str())
            .eq(names.iter().copied())),
        "the inverted indexes to merge do not index the same columns"
    );
    let directories = memory.buffer();
    directories.set(
        open.iter()
            .map(|(_, directory)| directory.estimated_byte_size())
            .sum(),
    )?;

    let mut output = Output {
        writer,
        position: 0,
    };
    output.append(MAGIC)?;
    let mut directory = Vec::new();
    put_count(&mut directory, names.len())?;
    let held = memory.buffer();
    for name in names {
        let mut values = open
            .iter()
            .map(|(file, held)| {
                let mut values = Values {
                    file,
                    file_len: held.file_len,
                    blocks: held.blocks(name).context("column is not indexed")?.iter(),
                    block: Vec::new(),
                    block_bytes: 0,
                };
                values.refill()?;
                Ok(values)
            })
            .collect::<Result<Vec<_>>>()?;
        let mut column = ColumnWriter::default();
        while let Some(value) = values
            .iter()
            .filter_map(Values::head)
            .min()
            .map(Box::<str>::from)
        {
            let mut merged = RoaringBitmap::new();
            for (input, values) in inputs.iter().zip(&mut values) {
                if values.head() != Some(&*value) {
                    continue;
                }
                let (_, extent) = values.block.pop().context("a value vanished")?;
                let bytes = extent.read(values.file, values.file_len)?;
                let rows = RoaringBitmap::deserialize_from(bytes.as_slice())
                    .context("failed to deserialize RoaringBitmap")?;
                merged |= (input.rows)(rows);
                values.refill()?;
            }
            held.set(
                values
                    .iter()
                    .map(|values| values.block_bytes)
                    .sum::<usize>()
                    + merged.serialized_size()
                    + column.block_list.capacity()
                    + column.block.capacity(),
            )?;
            column.value(&mut output, &value, &merged)?;
        }
        column.finish(&mut output, name, &mut directory)?;
    }
    finish_file(&mut output, &directory)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// The key a float value is indexed and looked up under. The engine compares
/// `-0.0` equal to `0.0`, and adding positive zero gives both the same text.
pub(crate) fn float_key<T: std::ops::Add<Output = T> + Default + ToString>(value: T) -> String {
    (value + T::default()).to_string()
}

/// Extract string values from an Arrow array and insert into the value map.
fn add_array_to_value_map(
    value_map: &mut HashMap<String, RoaringBitmap>,
    array: &dyn Array,
    global_row_offset: u32,
    num_rows: usize,
) -> Result<()> {
    use datafusion::arrow::array::{
        Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
        LargeStringArray, StringArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    };

    macro_rules! index_typed_array {
        ($array_type:ty) => {
            index_typed_array!($array_type, value => value.to_string())
        };
        ($array_type:ty, $value:ident => $key:expr) => {
            if let Some(typed) = array.as_any().downcast_ref::<$array_type>() {
                for i in 0..num_rows {
                    if !typed.is_null(i) {
                        let $value = typed.value(i);
                        let val = $key;
                        let row_idx = global_row_offset
                            .checked_add(u32::try_from(i).context("row index exceeds u32")?)
                            .context("row index overflow")?;
                        value_map.entry(val).or_default().insert(row_idx);
                    }
                }
                return Ok(());
            }
        };
    }

    // String types
    index_typed_array!(StringArray);
    index_typed_array!(LargeStringArray);

    // Integer types
    index_typed_array!(Int8Array);
    index_typed_array!(Int16Array);
    index_typed_array!(Int32Array);
    index_typed_array!(Int64Array);
    index_typed_array!(UInt8Array);
    index_typed_array!(UInt16Array);
    index_typed_array!(UInt32Array);
    index_typed_array!(UInt64Array);

    // Float types
    index_typed_array!(Float32Array, value => float_key(value));
    index_typed_array!(Float64Array, value => float_key(value));

    // Also handle Utf8View which DataFusion sometimes uses when reading Parquet
    if let Some(typed) = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringViewArray>()
    {
        for i in 0..num_rows {
            if !typed.is_null(i) {
                let val = typed.value(i).to_owned();
                let row_idx = global_row_offset
                    .checked_add(u32::try_from(i).context("row index exceeds u32")?)
                    .context("row index overflow")?;
                value_map.entry(val).or_default().insert(row_idx);
            }
        }
        return Ok(());
    }

    anyhow::bail!(
        "inverted index cannot read an array of type {}",
        array.data_type()
    )
}

/// Check if a data type is supported for inverted indexing.
pub const fn is_indexable_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
    )
}

/// The rows `column` = `value` selects in the index file at `path`; `None` when
/// the column is not indexed.
#[cfg(test)]
pub(crate) fn rows_in_file(path: &Path, column: &str, value: &str) -> Option<Vec<u32>> {
    InvertedIndexReader::open(path, &InvertedIndexCache::new(0))
        .expect("open inverted index")
        .expect("the index file exists")
        .lookup(column, &[value])
        .expect("read inverted index")
        .map(|bitmaps| bitmaps.iter().flatten().collect())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use roaring::MultiOps as _;
    use std::sync::Arc;
    use tempfile::TempDir;

    fn batch(cities: &[&str], countries: &[&str], pops: &[i64], areas: &[f64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("city", DataType::Utf8, true),
            Field::new("country", DataType::Utf8, true),
            Field::new("population", DataType::Int64, false),
            Field::new("area", DataType::Float64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(cities.to_vec())),
                Arc::new(StringArray::from(countries.to_vec())),
                Arc::new(Int64Array::from(pops.to_vec())),
                Arc::new(Float64Array::from(areas.to_vec())),
            ],
        )
        .expect("failed to create test batch")
    }

    fn cities() -> RecordBatch {
        batch(
            &["NYC", "LA", "Berlin", "NYC"],
            &["US", "US", "DE", "US"],
            &[8_000_000, 4_000_000, 3_700_000, 8_000_000],
            &[783.0, 1302.0, 891.0, 783.0],
        )
    }

    fn build_and_write(
        directory: &Path,
        batches: &[RecordBatch],
        columns: &[String],
        file_name: &str,
    ) -> Result<()> {
        let memory = BuildMemory::unbounded();
        let mut parts = InvertedParts::new(columns, directory, &memory)?;
        parts.add(batches)?;
        parts.publish(&directory.join(file_name))
    }

    fn written(batches: &[RecordBatch], columns: &[&str]) -> (TempDir, PathBuf) {
        let dir = TempDir::new().expect("temp dir");
        let columns: Vec<String> = columns.iter().map(|&c| c.to_owned()).collect();
        build_and_write(dir.path(), batches, &columns, "inverted.idx").expect("build and write");
        let path = dir.path().join("inverted.idx");
        (dir, path)
    }

    fn open(path: &Path) -> Result<Option<InvertedIndexReader>> {
        InvertedIndexReader::open(path, &InvertedIndexCache::new(0))
    }

    #[test]
    fn lookup_returns_the_rows_of_each_column_and_type() {
        let (_dir, path) = written(&[cities()], &["city", "country", "population", "area"]);

        assert_eq!(rows_in_file(&path, "city", "NYC"), Some(vec![0, 3]));
        assert_eq!(rows_in_file(&path, "city", "LA"), Some(vec![1]));
        assert_eq!(rows_in_file(&path, "country", "US"), Some(vec![0, 1, 3]));
        assert_eq!(rows_in_file(&path, "population", "3700000"), Some(vec![2]));
        assert_eq!(rows_in_file(&path, "area", "891"), Some(vec![2]));
    }

    #[test]
    fn row_ids_continue_across_batches() {
        let second = batch(
            &["Berlin", "NYC"],
            &["DE", "US"],
            &[3_700_000, 8_000_000],
            &[891.0, 783.0],
        );
        let (_dir, path) = written(&[cities(), second], &["city"]);

        assert_eq!(rows_in_file(&path, "city", "NYC"), Some(vec![0, 3, 5]));
        assert_eq!(rows_in_file(&path, "city", "Berlin"), Some(vec![2, 4]));
    }

    #[test]
    fn a_missing_value_has_no_rows_and_a_missing_column_is_not_covered() {
        let (_dir, path) = written(&[cities()], &["city", "nonexistent"]);

        // Before the first value, between two and after the last.
        for value in ["Aachen", "Kyoto", "Zurich"] {
            assert_eq!(rows_in_file(&path, "city", value), Some(vec![]));
        }
        assert_eq!(rows_in_file(&path, "country", "US"), None);
        assert_eq!(rows_in_file(&path, "nonexistent", "x"), None);
    }

    #[test]
    fn an_index_of_no_rows_covers_no_column() {
        let (_dir, path) = written(&[], &["city"]);
        assert!(!open(&path).unwrap().unwrap().covers("city"));
    }

    #[test]
    fn no_file_is_no_index() {
        let dir = TempDir::new().unwrap();
        assert!(open(&dir.path().join("inverted.idx")).unwrap().is_none());
    }

    /// Three value blocks of `key` and one column of another name.
    fn many_values() -> (TempDir, PathBuf, Vec<String>) {
        let keys: Vec<String> = (0..BLOCK_VALUES * 2 + 100)
            .map(|i| format!("k{i:05}"))
            .collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("other", DataType::Utf8, false),
        ]));
        let column = Arc::new(StringArray::from(keys.clone()));
        let batch = RecordBatch::try_new(schema, vec![column.clone(), column]).unwrap();
        let (dir, path) = written(&[batch], &["key", "other"]);
        (dir, path, keys)
    }

    #[test]
    fn a_list_of_values_is_found_across_blocks() {
        let (_dir, path, keys) = many_values();
        let reader = open(&path).unwrap().unwrap();
        // The ends of each block, a repeat and two absent values, unsorted.
        let wanted = [
            keys[BLOCK_VALUES].as_str(),
            keys[0].as_str(),
            keys[BLOCK_VALUES - 1].as_str(),
            "a-before-everything",
            keys[BLOCK_VALUES * 2 + 99].as_str(),
            keys[0].as_str(),
            "k00000-between",
        ];
        let rows: Vec<u32> = reader
            .lookup("key", &wanted)
            .unwrap()
            .unwrap()
            .iter()
            .union()
            .iter()
            .collect();
        let block = u32::try_from(BLOCK_VALUES).unwrap();
        assert_eq!(rows, [0, block - 1, block, block * 2 + 99]);
    }

    /// The extents of every value block of `column`, each with its values'
    /// bitmap extents.
    fn extents(path: &Path, column: &str) -> Vec<(Extent, Vec<(String, Extent)>)> {
        let file = File::open(path).unwrap();
        let directory = InvertedDirectory::read(&file).unwrap();
        directory
            .blocks(column)
            .unwrap()
            .iter()
            .map(|block| {
                let bytes = block.extent.read(&file, directory.file_len).unwrap();
                let mut input = Input(&bytes);
                let entries = (0..input.count().unwrap())
                    .map(|_| (input.str().unwrap().to_owned(), input.extent().unwrap()))
                    .collect();
                (block.extent, entries)
            })
            .collect()
    }

    fn garble(path: &Path, extent: Extent) {
        let file = File::options().write(true).open(path).unwrap();
        file.write_all_at(&vec![0xff; extent.len as usize], extent.offset)
            .unwrap();
    }

    /// A lookup reads its own value block and bitmap and nothing else of any
    /// column: everything else is overwritten and would fail its checksum.
    #[test]
    fn a_lookup_reads_no_other_block_or_bitmap() {
        let (_dir, path, keys) = many_values();
        let wanted = BLOCK_VALUES + 7;
        for column in ["key", "other"] {
            for (number, (block, entries)) in extents(&path, column).into_iter().enumerate() {
                for (value, bitmap) in entries {
                    if column != "key" || value != keys[wanted] {
                        garble(&path, bitmap);
                    }
                }
                if column != "key" || number != 1 {
                    garble(&path, block);
                }
            }
        }

        let row = u32::try_from(wanted).unwrap();
        assert_eq!(rows_in_file(&path, "key", &keys[wanted]), Some(vec![row]));
        let reader = open(&path).unwrap().unwrap();
        for (column, value) in [
            ("key", &keys[wanted + 1]),
            ("key", &keys[0]),
            ("other", &keys[wanted]),
        ] {
            let error = reader.lookup(column, &[value]).unwrap_err().to_string();
            assert!(error.contains("checksum mismatch"), "{error}");
        }
    }

    /// The error of opening the file and looking up one value.
    fn failure(path: &Path) -> String {
        open(path)
            .and_then(|reader| reader.unwrap().lookup("city", &["NYC"]))
            .unwrap_err()
            .to_string()
    }

    /// Truncation at any length and a changed byte anywhere the lookup reads
    /// are errors, never a different answer.
    #[test]
    fn a_damaged_file_is_an_error_naming_it_and_the_recovery() {
        let (_dir, path) = written(&[cities()], &["city"]);
        let whole = std::fs::read(&path).unwrap();

        for length in 0..whole.len() {
            std::fs::write(&path, &whole[..length]).unwrap();
            let error = failure(&path);
            assert!(error.contains(&path.display().to_string()), "{error}");
            assert!(error.contains("Delete that file and restart"), "{error}");
        }
        for at in 0..whole.len() {
            let mut changed = whole.clone();
            changed[at] ^= 0x10;
            std::fs::write(&path, changed).unwrap();
            let outcome = open(&path).and_then(|reader| reader.unwrap().lookup("city", &["NYC"]));
            // A byte of a bitmap this lookup does not read changes nothing.
            if let Ok(found) = outcome {
                let rows: Vec<u32> = found.unwrap().iter().flatten().collect();
                assert_eq!(rows, [0, 3], "byte {at} changed the answer");
            }
        }
        // A current file whose version byte now names an older format.
        for older in OLDER_MAGIC {
            let mut changed = whole.clone();
            changed[..older.len()].copy_from_slice(older);
            std::fs::write(&path, changed).unwrap();
            let error = failure(&path);
            assert!(error.contains("Delete that file and restart"), "{error}");
        }
    }

    /// A file an older build wrote is not decoded: it covers no column until the
    /// startup rebuild replaces it.
    #[test]
    fn a_file_of_an_older_format_covers_no_column() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("inverted.idx");
        for magic in OLDER_MAGIC {
            std::fs::write(&path, magic).unwrap();
            assert!(!open(&path).unwrap().unwrap().covers("city"));
        }
    }

    #[test]
    fn is_indexable_type_accepts_expected_types() {
        assert!(is_indexable_type(&DataType::Utf8));
        assert!(is_indexable_type(&DataType::LargeUtf8));
        assert!(is_indexable_type(&DataType::Int64));
        assert!(is_indexable_type(&DataType::Float64));
        assert!(is_indexable_type(&DataType::UInt32));

        assert!(!is_indexable_type(&DataType::Boolean));
        assert!(!is_indexable_type(&DataType::Binary));
        assert!(!is_indexable_type(&DataType::Date32));
    }
    /// Values that fill several blocks, some only in some parts, some on both
    /// sides of a boundary, with NULLs: the merged parts answer as one index of
    /// all the rows does.
    #[test]
    fn merged_parts_hold_the_rows_one_build_holds() {
        let part = |number: usize| {
            let rows = 2_000;
            let schema = Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, true),
                Field::new("id", DataType::Int64, true),
            ]));
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from_iter((0..rows).map(|i| {
                        (i % 9 != 0).then(|| format!("v{}", (i * 3 + number * 500) % 1_700))
                    }))),
                    Arc::new(Int64Array::from_iter((0..rows).map(|i| {
                        (i % 7 != 0).then(|| i64::try_from(i % (10 + number)).unwrap())
                    }))),
                ],
            )
            .unwrap()
        };
        let batches = [part(0), part(1), part(2)];
        let columns = ["name".to_owned(), "id".to_owned()];
        let directory = TempDir::new().unwrap();
        let memory = BuildMemory::unbounded();
        let mut parts = InvertedParts::new(&columns, directory.path(), &memory).unwrap();
        for batch in &batches {
            parts.add(std::slice::from_ref(batch)).unwrap();
        }
        let path = directory.path().join("merged.idx");
        parts.publish(&path).unwrap();

        let whole = InvertedIndex::build(&batches, &columns).unwrap();
        let reader = InvertedIndexReader::open(&path, &InvertedIndexCache::new(0))
            .unwrap()
            .unwrap();
        for (column, values) in &whole.columns {
            assert!(values.len() <= 1_700);
            for (value, rows) in values {
                let found = reader.lookup(column, &[value.as_str()]).unwrap().unwrap();
                assert_eq!(found, std::slice::from_ref(rows), "{column} = {value}");
            }
        }
        assert!(whole.columns["name"].len() > 3 * BLOCK_VALUES);
        let shared = &whole.columns["id"]["1"];
        assert!(shared.min() < Some(2_000) && shared.max() >= Some(4_000));
        // The same bytes as one build, since both are written the same way.
        let mut expected = Vec::new();
        whole.write_to(&mut expected).unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            expected.len() as u64
        );
    }

    /// More parts than one merge reads are merged in passes, keeping each
    /// row's number.
    #[test]
    fn more_parts_than_one_merge_reads_keep_every_row() {
        let columns = ["name".to_owned()];
        let batches: Vec<_> = (0..2 * MERGE_FAN_IN + 5)
            .map(|part| {
                let names = StringArray::from(vec![
                    Some("every".to_owned()),
                    Some(format!("v{}", part % 3)),
                    None,
                ]);
                RecordBatch::try_from_iter([("name", Arc::new(names) as ArrayRef)]).unwrap()
            })
            .collect();
        let directory = TempDir::new().unwrap();
        let memory = BuildMemory::unbounded();
        let mut parts = InvertedParts::new(&columns, directory.path(), &memory).unwrap();
        for batch in &batches {
            parts.add(std::slice::from_ref(batch)).unwrap();
        }
        let path = directory.path().join("merged.idx");
        parts.publish(&path).unwrap();

        let whole = InvertedIndex::build(&batches, &columns).unwrap();
        for value in ["every", "v0", "v2"] {
            assert_eq!(
                rows_in_file(&path, "name", value),
                Some(whole.columns["name"][value].iter().collect()),
                "{value}"
            );
        }
    }
}
