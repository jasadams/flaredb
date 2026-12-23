//! The temporary file a star-tree is built in, and the rows in it.
//!
//! Follows Apache Pinot's `OffHeapSingleTreeBuilder`: tree rows are appended to
//! a file, in order, and never changed. A row is
//!
//! ```text
//! [dimension dictionary ID: i32 LE] x dimensions
//! per metric: [0 = NULL, 1: u8][i64 LE | f64 LE] | [length: u32 LE][bytes]
//! ```
//!
//! A number is NULL when no row it was taken of had a value; its eight bytes
//! are then zero.
//!
//! Rows vary in size (`serializeStarTreeRecord`). No position is kept per row:
//! a node's rows are one contiguous byte range, and where each row starts is
//! worked out for the range being sorted and dropped with it.

use std::fs::File;
use std::io::Write as _;
use std::os::unix::fs::FileExt as _;
use std::path::Path;

use anyhow::{Context, Result, bail};

use super::config::AggregationFunction;
use super::fold::fold;
use crate::hll::{self, HyperLogLog};

/// Bytes buffered before they are written, and read at a time when streaming.
pub(super) const BUFFER_BYTES: usize = 256 * 1024;

/// The stored type of one metric.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MetricKind {
    Int,
    Float,
    Sketch,
}

/// Bytes of a number in a row: its NULL flag and its value.
const NUMBER_BYTES: usize = 9;

/// One metric value, borrowed from a row. A number is `None` when NULL.
#[derive(Debug, Clone, Copy)]
pub(super) enum MetricValue<'a> {
    Int(Option<i64>),
    Float(Option<f64>),
    Sketch(&'a [u8]),
}

/// The shape of every row of one build.
#[derive(Debug, Clone)]
pub(super) struct RecordLayout {
    pub dimensions: usize,
    pub metrics: Vec<MetricKind>,
}

impl RecordLayout {
    pub(super) fn encode_dimensions(&self, row: &mut Vec<u8>, dimensions: &[i32]) {
        debug_assert_eq!(dimensions.len(), self.dimensions);
        for id in dimensions {
            row.extend_from_slice(&id.to_le_bytes());
        }
    }

    pub(super) fn encode_metric(row: &mut Vec<u8>, value: MetricValue<'_>) -> Result<()> {
        match value {
            MetricValue::Int(value) => {
                row.push(u8::from(value.is_some()));
                row.extend_from_slice(&value.unwrap_or(0).to_le_bytes());
            }
            MetricValue::Float(value) => {
                row.push(u8::from(value.is_some()));
                row.extend_from_slice(&value.unwrap_or(0.0).to_le_bytes());
            }
            MetricValue::Sketch(bytes) => {
                let length = u32::try_from(bytes.len()).context("sketch exceeds u32::MAX")?;
                row.extend_from_slice(&length.to_le_bytes());
                row.extend_from_slice(bytes);
            }
        }
        Ok(())
    }

    /// The length of the row `bytes` starts with, or `None` if `bytes` ends
    /// inside it.
    pub(super) fn row_length(&self, bytes: &[u8]) -> Option<usize> {
        let mut at = self.dimensions * 4;
        for kind in &self.metrics {
            at += match kind {
                MetricKind::Int | MetricKind::Float => NUMBER_BYTES,
                MetricKind::Sketch => {
                    let length = bytes.get(at..)?.first_chunk::<4>()?;
                    4 + u32::from_le_bytes(*length) as usize
                }
            };
        }
        (at <= bytes.len()).then_some(at)
    }

    /// The dictionary ID of dimension `dimension` in a whole row.
    pub(super) const fn dimension(row: &[u8], dimension: usize) -> i32 {
        let at = dimension * 4;
        i32::from_le_bytes([row[at], row[at + 1], row[at + 2], row[at + 3]])
    }

    /// Call `visit` with each metric of a whole row, in order.
    pub(super) fn for_each_metric(
        &self,
        row: &[u8],
        mut visit: impl FnMut(usize, MetricValue<'_>) -> Result<()>,
    ) -> Result<()> {
        let mut rest = row
            .get(self.dimensions * 4..)
            .context("star-tree row is truncated")?;
        for (index, kind) in self.metrics.iter().enumerate() {
            let value = match kind {
                MetricKind::Int | MetricKind::Float => {
                    let (number, tail) = rest
                        .split_first_chunk::<NUMBER_BYTES>()
                        .context("star-tree row is truncated")?;
                    rest = tail;
                    let [valid, bytes @ ..] = *number;
                    if *kind == MetricKind::Int {
                        MetricValue::Int((valid != 0).then(|| i64::from_le_bytes(bytes)))
                    } else {
                        MetricValue::Float((valid != 0).then(|| f64::from_le_bytes(bytes)))
                    }
                }
                MetricKind::Sketch => {
                    let (length, tail) = rest
                        .split_first_chunk::<4>()
                        .context("star-tree row is truncated")?;
                    let (bytes, tail) = tail
                        .split_at_checked(u32::from_le_bytes(*length) as usize)
                        .context("star-tree row is truncated")?;
                    rest = tail;
                    MetricValue::Sketch(bytes)
                }
            };
            visit(index, value)?;
        }
        Ok(())
    }
}

/// The running aggregate of one metric.
#[derive(Debug)]
enum Aggregate {
    Int(Option<i64>),
    Float(Option<f64>),
    Sketch(HyperLogLog),
}

impl Aggregate {
    fn new(kind: MetricKind) -> Self {
        match kind {
            MetricKind::Sketch => Self::Sketch(HyperLogLog::new(hll::DEFAULT_LOG2M)),
            MetricKind::Int => Self::Int(None),
            MetricKind::Float => Self::Float(None),
        }
    }
}

/// Merges rows into one, a row at a time.
#[derive(Debug)]
pub(super) struct RowMerger {
    layout: RecordLayout,
    functions: Vec<AggregationFunction>,
    states: Vec<Aggregate>,
}

impl RowMerger {
    pub(super) fn new(layout: RecordLayout, functions: Vec<AggregationFunction>) -> Self {
        let states = layout.metrics.iter().copied().map(Aggregate::new).collect();
        Self {
            layout,
            functions,
            states,
        }
    }

    pub(super) fn reset(&mut self) {
        for state in &mut self.states {
            match state {
                Aggregate::Sketch(sketch) => sketch.clear(),
                Aggregate::Int(total) => *total = None,
                Aggregate::Float(total) => *total = None,
            }
        }
    }

    pub(super) fn add(&mut self, row: &[u8]) -> Result<()> {
        let states = &mut self.states;
        let functions = &self.functions;
        self.layout.for_each_metric(row, |index, value| {
            match (&mut states[index], value) {
                (Aggregate::Int(total), MetricValue::Int(value)) => {
                    fold(total, value, functions[index]);
                }
                (Aggregate::Float(total), MetricValue::Float(value)) => {
                    fold(total, value, functions[index]);
                }
                (Aggregate::Sketch(sketch), MetricValue::Sketch(bytes)) => {
                    sketch.merge_serialized(bytes)?;
                }
                _ => bail!("metric type changed within a star-tree build"),
            }
            Ok(())
        })
    }

    /// Write the merged row, with `dimensions`, into `row`.
    pub(super) fn encode(&self, row: &mut Vec<u8>, dimensions: &[i32]) -> Result<()> {
        row.clear();
        self.layout.encode_dimensions(row, dimensions);
        for state in &self.states {
            match state {
                Aggregate::Int(value) => {
                    RecordLayout::encode_metric(row, MetricValue::Int(*value))?;
                }
                Aggregate::Float(value) => {
                    RecordLayout::encode_metric(row, MetricValue::Float(*value))?;
                }
                Aggregate::Sketch(sketch) => {
                    RecordLayout::encode_metric(row, MetricValue::Sketch(&sketch.serialize()))?;
                }
            }
        }
        Ok(())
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
        let mut window: Vec<u8> = Vec::new();
        let mut consumed = 0;
        let mut next = extent.start;
        loop {
            if let Some(length) = layout.row_length(&window[consumed..]) {
                visit(&window[consumed..consumed + length])?;
                consumed += length;
                continue;
            }
            if next == extent.end {
                break;
            }
            window.drain(..consumed);
            consumed = 0;
            let held = window.len();
            let take = usize::try_from((extent.end - next).min(BUFFER_BYTES as u64))?;
            window.resize(held + take, 0);
            self.file
                .read_exact_at(&mut window[held..], next)
                .context("read star-tree record file")?;
            next += take as u64;
        }
        anyhow::ensure!(consumed == window.len(), "star-tree row range is truncated");
        Ok(())
    }
}
