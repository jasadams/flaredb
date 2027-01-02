//! The temporary file a star-tree is built in, and the rows in it.
//!
//! Follows Apache Pinot's `OffHeapSingleTreeBuilder`: tree rows are appended to
//! a file, in order, and never changed. A row is
//!
//! ```text
//! [dimension dictionary ID: i32 LE] x dimensions
//! [length: u32 LE][the state columns, in arrow's row format]
//! ```
//!
//! Rows vary in size (`serializeStarTreeRecord`). No position is kept per row:
//! a node's rows are one contiguous byte range, and where each row starts is
//! worked out for the range being sorted and dropped with it.

use std::fs::File;
use std::io::Write as _;
use std::os::unix::fs::FileExt as _;
use std::path::Path;

use anyhow::{Context, Result};
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::row::{Row, RowConverter, Rows, SortField};

/// Bytes buffered before they are written, and read at a time when streaming.
pub(super) const BUFFER_BYTES: usize = 256 * 1024;

/// The shape of every row of one build.
#[derive(Debug)]
pub(super) struct RecordLayout {
    pub dimensions: usize,
    converter: RowConverter,
}

impl RecordLayout {
    pub(super) fn new(dimensions: usize, state: &SchemaRef) -> Result<Self> {
        let fields = state
            .fields()
            .iter()
            .map(|field| SortField::new(field.data_type().clone()))
            .collect();
        Ok(Self {
            dimensions,
            converter: RowConverter::new(fields).context("encode star-tree state columns")?,
        })
    }

    /// Call `append` with one record per row of `states`, whose dimension IDs
    /// are those `dimensions` gives for the row's number.
    pub(super) fn encode<'a>(
        &self,
        states: &[ArrayRef],
        dimensions: impl Fn(usize) -> &'a [i32],
        record: &mut Vec<u8>,
        mut append: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        let rows = self
            .converter
            .convert_columns(states)
            .context("encode star-tree states")?;
        for (index, row) in rows.iter().enumerate() {
            let ids = dimensions(index);
            debug_assert_eq!(ids.len(), self.dimensions);
            record.clear();
            for id in ids {
                record.extend_from_slice(&id.to_le_bytes());
            }
            let state: &[u8] = row.as_ref();
            record.extend_from_slice(
                &u32::try_from(state.len())
                    .context("star-tree state exceeds u32::MAX")?
                    .to_le_bytes(),
            );
            record.extend_from_slice(state);
            append(record)?;
        }
        Ok(())
    }

    /// The length of the row `bytes` starts with, or `None` if `bytes` ends
    /// inside it.
    pub(super) fn row_length(&self, bytes: &[u8]) -> Option<usize> {
        let at = self.dimensions * 4;
        let length = bytes.get(at..)?.first_chunk::<4>()?;
        let end = at + 4 + u32::from_le_bytes(*length) as usize;
        (end <= bytes.len()).then_some(end)
    }

    /// The dictionary ID of dimension `dimension` in a whole row.
    pub(super) const fn dimension(row: &[u8], dimension: usize) -> i32 {
        let at = dimension * 4;
        i32::from_le_bytes([row[at], row[at + 1], row[at + 2], row[at + 3]])
    }

    /// The encoded state columns of a whole row.
    pub(super) fn state_bytes<'a>(&self, row: &'a [u8]) -> &'a [u8] {
        &row[self.dimensions * 4 + 4..]
    }

    /// The state columns `states`, encoded row by row as a record holds them.
    pub(super) fn state_rows(&self, states: &[ArrayRef]) -> Result<Rows> {
        self.converter
            .convert_columns(states)
            .context("encode star-tree states")
    }

    /// The state columns of encoded states, as arrays.
    pub(super) fn decode<'a>(
        &self,
        states: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<Vec<ArrayRef>> {
        let parser = self.converter.parser();
        let rows: Vec<Row<'_>> = states
            .into_iter()
            .map(|bytes| parser.parse(bytes))
            .collect();
        self.converter
            .convert_rows(rows)
            .context("decode star-tree states")
    }
}

/// A byte range of the record file holding whole rows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Extent {
    pub start: u64,
    pub end: u64,
}

impl Extent {
    pub(super) fn len(self) -> Result<usize> {
        usize::try_from(self.end - self.start).context("star-tree row range exceeds usize")
    }
}

/// The append-only temporary file of tree rows.
#[derive(Debug)]
pub(super) struct RecordFile {
    file: File,
    buffer: Vec<u8>,
    written: u64,
}

impl RecordFile {
    pub(super) fn create(path: &Path) -> Result<Self> {
        let file = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)
            .with_context(|| format!("create star-tree record file {}", path.display()))?;
        Ok(Self {
            file,
            buffer: Vec::with_capacity(BUFFER_BYTES),
            written: 0,
        })
    }

    /// Where the next row will start.
    pub(super) const fn end(&self) -> u64 {
        self.written + self.buffer.len() as u64
    }

    pub(super) fn append(&mut self, row: &[u8]) -> Result<Extent> {
        let start = self.end();
        self.buffer.extend_from_slice(row);
        if self.buffer.len() >= BUFFER_BYTES {
            self.flush()?;
        }
        Ok(Extent {
            start,
            end: start + row.len() as u64,
        })
    }

    fn flush(&mut self) -> Result<()> {
        (&self.file)
            .write_all(&self.buffer)
            .context("write star-tree record file")?;
        self.written += self.buffer.len() as u64;
        self.buffer.clear();
        Ok(())
    }

    /// Make sure every byte of `extent` is in the file.
    fn flush_before(&mut self, extent: Extent) -> Result<()> {
        if extent.end > self.written {
            self.flush()?;
        }
        Ok(())
    }

    /// Read a whole range into memory.
    pub(super) fn read(&mut self, extent: Extent) -> Result<Vec<u8>> {
        self.flush_before(extent)?;
        let mut bytes = vec![0; extent.len()?];
        self.file
            .read_exact_at(&mut bytes, extent.start)
            .context("read star-tree record file")?;
        Ok(bytes)
    }

    /// Call `visit` with each row of a range, holding only a window of it.
    /// `visit` may not append.
    pub(super) fn for_each_row(
        &mut self,
        layout: &RecordLayout,
        extent: Extent,
        mut visit: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        self.flush_before(extent)?;
        let mut cursor = RowCursor::new(extent);
        while cursor.advance(layout, |bytes, at| self.file.read_exact_at(bytes, at))? {
            visit(cursor.row())?;
        }
        Ok(())
    }

    /// Write out what is buffered and close the file, returning the rows of
    /// `extent` to be read once nothing more will be appended.
    pub(super) fn close(mut self, extent: Extent) -> Result<RowCursor> {
        self.flush()?;
        Ok(RowCursor::new(extent))
    }

    /// The closed record file at `path`, to append to and read again.
    pub(super) fn reopen(path: &Path) -> Result<Self> {
        let file = File::options()
            .read(true)
            .append(true)
            .open(path)
            .with_context(|| format!("open star-tree record file {}", path.display()))?;
        let written = file
            .metadata()
            .context("size of the star-tree record file")?
            .len();
        Ok(Self {
            file,
            buffer: Vec::with_capacity(BUFFER_BYTES),
            written,
        })
    }
}

/// The rows of one range of a record file, pulled one at a time through a
/// window of [`BUFFER_BYTES`] (more only for a longer row).
#[derive(Debug)]
pub(super) struct RowCursor {
    window: Vec<u8>,
    /// Where the current row starts and ends in the window.
    current: std::ops::Range<usize>,
    /// The next byte of the file to read, and where the range ends.
    next: u64,
    end: u64,
}

impl RowCursor {
    const fn new(extent: Extent) -> Self {
        Self {
            window: Vec::new(),
            current: 0..0,
            next: extent.start,
            end: extent.end,
        }
    }

    /// Move to the next row. `false` at the end of the range.
    /// `read` fills a buffer from an offset of the file.
    pub(super) fn advance(
        &mut self,
        layout: &RecordLayout,
        read: impl FnOnce(&mut [u8], u64) -> std::io::Result<()> + Copy,
    ) -> Result<bool> {
        let mut consumed = self.current.end;
        loop {
            if let Some(length) = layout.row_length(&self.window[consumed..]) {
                self.current = consumed..consumed + length;
                return Ok(true);
            }
            if self.next == self.end {
                anyhow::ensure!(
                    consumed == self.window.len(),
                    "star-tree row range is truncated"
                );
                self.current = consumed..consumed;
                return Ok(false);
            }
            self.window.drain(..consumed);
            consumed = 0;
            self.current = 0..0;
            let held = self.window.len();
            let take = usize::try_from((self.end - self.next).min(BUFFER_BYTES as u64))?;
            self.window.resize(held + take, 0);
            read(&mut self.window[held..], self.next).context("read star-tree record file")?;
            self.next += take as u64;
        }
    }

    /// The row [`Self::advance`] moved to.
    pub(super) fn row(&self) -> &[u8] {
        &self.window[self.current.clone()]
    }
}
