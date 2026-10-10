// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Bit-sliced range index for efficient range predicate evaluation.
//!
//! Stores one bit-slice per bit position of the column's values. Each slice
//! is a raw `Vec<u64>` buffer where bit `row` is set when that row's value
//! has a 0 at the corresponding bit position. Range queries walk slices from
//! LSB to MSB, progressively AND-ing or OR-ing based on threshold bits.
//!
//! This is a faithful port of the Java Roaring `RangeBitmap` algorithm,
//! adapted for raw `u64` buffers instead of Roaring containers.

use std::io::{Read, Write};

use crate::index_memory::{IndexAllocation, slots};
use anyhow::{Context, Result, bail};
use roaring::RoaringBitmap;

/// Magic bytes identifying a serialized `RangeBitmap`: `"RBM\x02"`.
/// Version 2 adds null bitmap support.
const RANGE_BITMAP_MAGIC: &[u8; 4] = b"RBM\x02";

// ---------------------------------------------------------------------------
// RangeBitmapBuilder
// ---------------------------------------------------------------------------

/// Builder for constructing a [`RangeBitmap`] incrementally, one row at a time.
///
/// # Usage
///
/// ```ignore
/// let mut builder = RangeBitmapBuilder::new(max_value);
/// for value in values {
///     builder.add(value);
/// }
/// let bitmap = builder.build();
/// ```
pub struct RangeBitmapBuilder {
    /// Number of bit slices needed (bits required to represent `max_value`).
    slice_count: u32,
    /// Bitmask with `slice_count` bits set (used for threshold comparisons).
    mask: u64,
    /// One `Vec<u64>` per slice, lazily grown as rows are added.
    slices: Vec<Vec<u64>>,
    /// Number of non-null rows added so far.
    row_count: u32,
    /// Maps non-null row index → original row position. Used to remap query
    /// results from the compact non-null space back to original row positions.
    row_map: Vec<u32>,
    /// Total rows seen (including nulls).
    total_rows: u32,
}

impl std::fmt::Debug for RangeBitmapBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RangeBitmapBuilder")
            .field("slice_count", &self.slice_count)
            .field("mask", &self.mask)
            .field("row_count", &self.row_count)
            .field("total_rows", &self.total_rows)
            .finish_non_exhaustive()
    }
}

impl RangeBitmapBuilder {
    /// Create a new builder that can index values in `[0, max_value]`.
    ///
    /// `max_value` determines the number of bit slices: `64 - max_value.leading_zeros()`.
    #[must_use]
    pub fn new(max_value: u64) -> Self {
        let slice_count = 64 - max_value.leading_zeros();
        let mask = if slice_count >= 64 {
            u64::MAX
        } else {
            (1u64 << slice_count) - 1
        };
        Self {
            slice_count,
            mask,
            slices: vec![Vec::new(); slice_count as usize],
            row_count: 0,
            row_map: Vec::new(),
            total_rows: 0,
        }
    }

    /// Append a non-null value for the next row.
    ///
    /// For each bit position where `value` has a 0, the current row's bit is
    /// set in that slice's buffer. Bits above `slice_count` are ignored (they
    /// are implicitly 0 for all rows, since the `max_value` determined the
    /// slice count).
    pub fn add(&mut self, value: u64) {
        let row = self.row_count;
        let word_idx = (row / 64) as usize;
        let bit_mask = 1u64 << (row % 64);

        // Ensure all slices have enough words for this row.
        for slice in &mut self.slices {
            if slice.len() <= word_idx {
                slice.resize(word_idx + 1, 0);
            }
        }

        // For each bit position where the value has a 0, set the row's bit.
        for bit in 0..self.slice_count {
            if (value >> bit) & 1 == 0 {
                self.slices[bit as usize][word_idx] |= bit_mask;
            }
        }

        self.row_map.push(self.total_rows);
        self.row_count += 1;
        self.total_rows += 1;
    }

    /// Record a null row. The row is skipped from the range index slices
    /// but tracked so the `RangeBitmap` can remap non-null row IDs back to
    /// original positions and exclude null rows from query results.
    pub const fn add_null(&mut self) {
        self.total_rows += 1;
    }

    /// Finalize the builder and return the immutable [`RangeBitmap`].
    ///
    /// All slices are padded to the same word count (`ceil(row_count / 64)`).
    #[must_use]
    pub fn build(self) -> RangeBitmap {
        let words = self.row_count.div_ceil(64) as usize;
        let mut slices = self.slices;
        for slice in &mut slices {
            slice.resize(words, 0);
        }

        // Build the null bitmap: total rows minus non-null rows.
        let has_nulls = self.total_rows != self.row_count;
        let null_bitmap = if has_nulls {
            let non_null_positions: RoaringBitmap =
                RoaringBitmap::from_sorted_iter(self.row_map.iter().copied())
                    .expect("row_map is sorted");
            let all_positions = all_rows_bitmap(self.total_rows);
            all_positions - non_null_positions
        } else {
            RoaringBitmap::new()
        };

        RangeBitmap {
            slice_count: self.slice_count,
            non_null_rows: self.row_count,
            total_rows: self.total_rows,
            mask: self.mask,
            slices,
            row_map: self.row_map,
            null_bitmap,
        }
    }
}

// ---------------------------------------------------------------------------
// RangeBitmap
// ---------------------------------------------------------------------------

/// An immutable, bit-sliced range index over a column of `u64` values.
///
/// Each bit-slice tracks which rows have a 0 at that bit position. Range
/// queries walk slices from LSB to MSB, progressively AND-ing or OR-ing
/// based on threshold bits. All query methods return `RoaringBitmap` for
/// composability with the existing `IndexFilter` trait.
///
/// Null rows are excluded from the slices. The `null_bitmap` tracks which
/// original row positions are null, and `row_map` maps non-null slice row
/// IDs back to original positions. Query methods return bitmaps in original
/// row position space.
pub struct RangeBitmap {
    /// Number of bit slices (= bits needed to represent the max value).
    slice_count: u32,
    /// Number of non-null rows indexed.
    non_null_rows: u32,
    /// Total rows (including nulls).
    total_rows: u32,
    /// Bitmask with `slice_count` bits set.
    mask: u64,
    /// One `Vec<u64>` per slice, each `ceil(non_null_rows / 64)` words.
    slices: Vec<Vec<u64>>,
    /// Maps non-null slice row index → original row position. Empty when
    /// there are no nulls (identity mapping).
    row_map: Vec<u32>,
    /// Bitmap of null row positions in original row space. Empty when there
    /// are no nulls.
    null_bitmap: RoaringBitmap,
}

impl std::fmt::Debug for RangeBitmap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RangeBitmap")
            .field("slice_count", &self.slice_count)
            .field("non_null_rows", &self.non_null_rows)
            .field("total_rows", &self.total_rows)
            .field("mask", &self.mask)
            .field("slices_bytes", &self.serialized_size())
            .field("null_count", &self.null_bitmap.len())
            .finish_non_exhaustive()
    }
}

impl RangeBitmap {
    // ─── Filename constant ───────────────────────────────────────────

    /// Filename for the range index in a segment directory.
    pub const RANGE_BITMAP_FILENAME: &'static str = "range.idx";

    // ─── Accessors ───────────────────────────────────────────────────

    /// Total number of rows in this index (including nulls).
    #[must_use]
    pub const fn row_count(&self) -> u32 {
        self.total_rows
    }

    /// Number of non-null rows indexed.
    #[must_use]
    pub const fn non_null_rows(&self) -> u32 {
        self.non_null_rows
    }

    /// Whether this bitmap has any null rows.
    #[must_use]
    pub fn has_nulls(&self) -> bool {
        !self.null_bitmap.is_empty()
    }

    /// The null bitmap — set of row positions that are null.
    #[must_use]
    pub const fn null_bitmap(&self) -> &RoaringBitmap {
        &self.null_bitmap
    }

    /// Estimated in-memory byte size for cache accounting.
    #[must_use]
    pub fn estimated_byte_size(&self) -> usize {
        let slice_bytes: usize = self.slices.iter().map(Vec::len).sum::<usize>() * 8;
        let map_bytes = self.row_map.len() * std::mem::size_of::<u32>();
        let null_bytes = self.null_bitmap.serialized_size();
        std::mem::size_of::<Self>() + slice_bytes + map_bytes + null_bytes
    }

    // ─── Range queries ───────────────────────────────────────────────

    /// Rows with value `<= threshold`, in original row position space.
    ///
    /// # Algorithm
    ///
    /// Walk slices from LSB (bit 0) to MSB:
    /// - **Bit 0**: if threshold bit is 1, fill result with all 1s (all rows
    ///   are candidates). If 0, copy slice[0] (only rows with 0 at bit 0).
    /// - **Subsequent bits**: if threshold bit is 1, OR the slice into the
    ///   result (rows with 0 at this bit are `< threshold` at this position).
    ///   If 0, AND the slice (rows must also have 0 at this bit).
    #[must_use]
    pub fn lte(&self, threshold: u64) -> RoaringBitmap {
        let raw = self.lte_raw(threshold);
        self.remap_bitmap(&raw)
    }

    /// Rows with value `< threshold`, in original row position space.
    #[must_use]
    pub fn lt(&self, threshold: u64) -> RoaringBitmap {
        if threshold == 0 {
            return RoaringBitmap::new();
        }
        self.lte(threshold - 1)
    }

    /// Rows with value `>= threshold`, in original row position space.
    #[must_use]
    pub fn gte(&self, threshold: u64) -> RoaringBitmap {
        if threshold == 0 {
            return self.all_rows_bitmap();
        }
        let lt = self.lte_raw(threshold - 1);
        let diff = difference_raw_bitmap(self.non_null_rows, &lt);
        self.remap_bitmap(&diff)
    }

    /// Rows with value `> threshold`, in original row position space.
    #[must_use]
    pub fn gt(&self, threshold: u64) -> RoaringBitmap {
        let lte = self.lte_raw(threshold);
        let diff = difference_raw_bitmap(self.non_null_rows, &lte);
        self.remap_bitmap(&diff)
    }

    /// Rows with value exactly equal to `value`, in original row position space.
    #[must_use]
    pub fn eq(&self, value: u64) -> RoaringBitmap {
        let upper = self.lte_raw(value);
        if value == 0 {
            return self.remap_bitmap(&upper);
        }
        let lower = self.lte_raw(value - 1);
        self.remap_bitmap(&(upper - lower))
    }

    /// Rows with value in `[min, max]` (inclusive), in original row position space.
    #[must_use]
    pub fn between(&self, min: u64, max: u64) -> RoaringBitmap {
        let upper = self.lte_raw(max);
        if min == 0 {
            return self.remap_bitmap(&upper);
        }
        let lower = self.lte_raw(min - 1);
        self.remap_bitmap(&(upper - lower))
    }

    /// Cardinality of rows with value `<= threshold` without materializing
    /// the full bitmap.
    #[must_use]
    pub fn lte_cardinality(&self, threshold: u64) -> u64 {
        if threshold >= self.mask {
            return u64::from(self.total_rows);
        }

        let words = self.words_per_slice();
        let mut result = vec![0u64; words];

        if threshold & 1 == 1 {
            fill_bitmap(&mut result, self.non_null_rows);
        } else if !self.slices.is_empty() {
            result.copy_from_slice(&self.slices[0]);
        }

        for bit in 1..self.slice_count {
            let bit_idx = bit as usize;
            if (threshold >> bit) & 1 == 1 {
                for (r, s) in result.iter_mut().zip(&self.slices[bit_idx]) {
                    *r |= *s;
                }
            } else {
                for (r, s) in result.iter_mut().zip(&self.slices[bit_idx]) {
                    *r &= *s;
                }
            }
        }

        count_bits(&result, self.non_null_rows)
    }

    /// Cardinality of rows with value in `[min, max]` without materializing
    /// the full bitmap.
    #[must_use]
    pub fn between_cardinality(&self, min: u64, max: u64) -> u64 {
        if min > max {
            return 0;
        }
        if min == 0 {
            return self.lte_cardinality(max);
        }
        self.lte_cardinality(max) - self.lte_cardinality(min - 1)
    }

    // ─── Serialization ───────────────────────────────────────────────

    /// On-disk serialized size in bytes (header + all slice data + null bitmap).
    #[must_use]
    pub fn serialized_size(&self) -> usize {
        // Header: magic(4) + slice_count(4) + non_null_rows(4) + total_rows(4)
        //       + mask(8) + null_bitmap_len(4) + pad(4) = 32 bytes
        let header_size = 32;
        let data_size = self.slices.len() * self.words_per_slice() * 8;
        let null_size = self.null_bitmap.serialized_size();
        header_size + data_size + null_size
    }

    /// Serialize this bitmap to the given writer.
    ///
    /// Format:
    /// ```text
    /// [magic: 4 bytes] [slice_count: u32 LE] [non_null_rows: u32 LE] [total_rows: u32 LE]
    /// [mask: u64 LE] [null_bitmap_len: u32 LE] [pad: u32 LE]
    /// [slice_0: [u64; words_per_slice] LE]
    /// [slice_1: [u64; words_per_slice] LE]
    /// ...
    /// [null_bitmap: RoaringBitmap serialized]
    /// ```
    pub fn serialize<W: Write>(&self, writer: &mut W) -> Result<()> {
        writer
            .write_all(RANGE_BITMAP_MAGIC)
            .context("failed to write range bitmap magic")?;
        writer
            .write_all(&self.slice_count.to_le_bytes())
            .context("failed to write slice_count")?;
        writer
            .write_all(&self.non_null_rows.to_le_bytes())
            .context("failed to write non_null_rows")?;
        writer
            .write_all(&self.total_rows.to_le_bytes())
            .context("failed to write total_rows")?;
        writer
            .write_all(&self.mask.to_le_bytes())
            .context("failed to write mask")?;

        // Serialize null bitmap into a buffer first so we can write its length.
        let mut null_buf = Vec::new();
        self.null_bitmap
            .serialize_into(&mut null_buf)
            .context("failed to serialize null bitmap")?;
        #[allow(clippy::cast_possible_truncation)]
        let null_bitmap_len = null_buf.len() as u32;
        writer
            .write_all(&null_bitmap_len.to_le_bytes())
            .context("failed to write null_bitmap_len")?;
        writer
            .write_all(&0u32.to_le_bytes())
            .context("failed to write padding")?;

        for slice in &self.slices {
            for &word in slice {
                writer
                    .write_all(&word.to_le_bytes())
                    .context("failed to write slice word")?;
            }
        }

        writer
            .write_all(&null_buf)
            .context("failed to write null bitmap data")?;

        Ok(())
    }

    /// Deserialize a bitmap from the given reader.
    pub fn deserialize<R: Read>(reader: &mut R) -> Result<Self> {
        Self::deserialize_admitted(reader, &mut IndexAllocation::default())
    }

    pub(crate) fn deserialize_admitted<R: Read>(
        reader: &mut R,
        allocation: &mut IndexAllocation,
    ) -> Result<Self> {
        let mut magic = [0u8; 4];
        reader
            .read_exact(&mut magic)
            .context("failed to read range bitmap magic")?;
        if magic == *b"RBM\x01" {
            return Self::deserialize_v1(reader, allocation);
        }
        if magic != *RANGE_BITMAP_MAGIC {
            bail!("invalid range bitmap magic: expected {RANGE_BITMAP_MAGIC:?}, got {magic:?}");
        }

        let slice_count = read_u32_le(reader).context("failed to read slice_count")?;
        let non_null_rows = read_u32_le(reader).context("failed to read non_null_rows")?;
        let total_rows = read_u32_le(reader).context("failed to read total_rows")?;
        let mask = read_u64_le(reader).context("failed to read mask")?;
        let null_bitmap_len = read_u32_le(reader).context("failed to read null_bitmap_len")?;
        let _pad = read_u32_le(reader).context("failed to read padding")?;

        anyhow::ensure!(
            slice_count <= 64 && non_null_rows <= total_rows,
            "invalid range bitmap shape"
        );
        let words_per_slice = non_null_rows.div_ceil(64) as usize;
        allocation.charge(slots(
            slice_count as usize,
            std::mem::size_of::<Vec<u64>>(),
        )?)?;
        allocation.charge(slots(
            slots(slice_count as usize, words_per_slice)?,
            std::mem::size_of::<u64>(),
        )?)?;
        let mut slices = Vec::with_capacity(slice_count as usize);

        for _ in 0..slice_count {
            let mut slice = vec![0u64; words_per_slice];
            for word in &mut slice {
                *word = read_u64_le(reader).context("failed to read slice word")?;
            }
            slices.push(slice);
        }

        let null_bitmap = if null_bitmap_len > 0 {
            let _wire = allocation.temporary(null_bitmap_len as usize)?;
            let mut null_buf = vec![0u8; null_bitmap_len as usize];
            reader
                .read_exact(&mut null_buf)
                .context("failed to read null bitmap data")?;
            let bound = crate::bitmap_registry::validate_bitmap_header(
                &mut std::io::Cursor::new(&null_buf),
                total_rows as usize,
            )?;
            let charge = allocation.temporary(bound)?;
            let bitmap = RoaringBitmap::deserialize_from(&null_buf[..])
                .context("failed to deserialize null bitmap")?;
            allocation.retain(charge, crate::bitmap_registry::bitmap_clone_bytes(&bitmap)?)?;
            anyhow::ensure!(
                bitmap.max().is_none_or(|row| row < total_rows),
                "null bitmap exceeds row extent"
            );
            bitmap
        } else {
            RoaringBitmap::new()
        };

        anyhow::ensure!(
            u64::from(non_null_rows) + null_bitmap.len() == u64::from(total_rows),
            "range null count differs from row extent"
        );
        // Rebuild row_map from null_bitmap (complement).
        let row_map = if null_bitmap.is_empty() {
            Vec::new()
        } else {
            allocation.charge(slots(non_null_rows as usize, std::mem::size_of::<u32>())?)?;
            let mut map = Vec::with_capacity(non_null_rows as usize);
            map.extend((0..total_rows).filter(|i| !null_bitmap.contains(*i)));
            map
        };

        Ok(Self {
            slice_count,
            non_null_rows,
            total_rows,
            mask,
            slices,
            row_map,
            null_bitmap,
        })
    }

    /// Deserialize a v1 format bitmap (no null support).
    fn deserialize_v1<R: Read>(reader: &mut R, allocation: &mut IndexAllocation) -> Result<Self> {
        let slice_count = read_u32_le(reader).context("failed to read slice_count")?;
        let max_row = read_u32_le(reader).context("failed to read max_row")?;
        let _pad = read_u32_le(reader).context("failed to read padding")?;
        let mask = read_u64_le(reader).context("failed to read mask")?;

        anyhow::ensure!(slice_count <= 64, "invalid legacy range slice count");
        let words_per_slice = max_row.div_ceil(64) as usize;
        allocation.charge(slots(
            slice_count as usize,
            std::mem::size_of::<Vec<u64>>(),
        )?)?;
        allocation.charge(slots(
            slots(slice_count as usize, words_per_slice)?,
            std::mem::size_of::<u64>(),
        )?)?;
        let mut slices = Vec::with_capacity(slice_count as usize);

        for _ in 0..slice_count {
            let mut slice = vec![0u64; words_per_slice];
            for word in &mut slice {
                *word = read_u64_le(reader).context("failed to read slice word")?;
            }
            slices.push(slice);
        }

        Ok(Self {
            slice_count,
            non_null_rows: max_row,
            total_rows: max_row,
            mask,
            slices,
            row_map: Vec::new(),
            null_bitmap: RoaringBitmap::new(),
        })
    }

    // ─── Internal helpers ────────────────────────────────────────────

    /// Number of `u64` words per slice.
    const fn words_per_slice(&self) -> usize {
        self.non_null_rows.div_ceil(64) as usize
    }

    /// Rows with value `<= threshold` in non-null row ID space (internal).
    fn lte_raw(&self, threshold: u64) -> RoaringBitmap {
        if threshold >= self.mask {
            return all_rows_bitmap(self.non_null_rows);
        }

        let words = self.words_per_slice();
        let mut result = vec![0u64; words];

        if threshold & 1 == 1 {
            fill_bitmap(&mut result, self.non_null_rows);
        } else if !self.slices.is_empty() {
            result.copy_from_slice(&self.slices[0]);
        }

        for bit in 1..self.slice_count {
            let bit_idx = bit as usize;
            if (threshold >> bit) & 1 == 1 {
                for (r, s) in result.iter_mut().zip(&self.slices[bit_idx]) {
                    *r |= *s;
                }
            } else {
                for (r, s) in result.iter_mut().zip(&self.slices[bit_idx]) {
                    *r &= *s;
                }
            }
        }

        bitmap_to_roaring(&result, self.non_null_rows)
    }

    /// Remap a bitmap from non-null row ID space to original row position
    /// space. When there are no nulls, this is identity.
    fn remap_bitmap(&self, raw: &RoaringBitmap) -> RoaringBitmap {
        if self.row_map.is_empty() {
            return raw.clone();
        }
        let mut result = RoaringBitmap::new();
        for non_null_id in raw {
            if let Some(&original_pos) = self.row_map.get(non_null_id as usize) {
                result.insert(original_pos);
            }
        }
        result
    }

    /// All rows bitmap in original row position space.
    fn all_rows_bitmap(&self) -> RoaringBitmap {
        all_rows_bitmap(self.total_rows)
    }
}

// ---------------------------------------------------------------------------
// Free functions
// ---------------------------------------------------------------------------

/// Fill a bitmap buffer with 1s for the first `max_row` bits.
fn fill_bitmap(result: &mut [u64], max_row: u32) {
    let full_words = (max_row / 64) as usize;
    for item in result.iter_mut().take(full_words) {
        *item = u64::MAX;
    }
    let excess = max_row % 64;
    if excess != 0 && full_words < result.len() {
        result[full_words] = (1u64 << excess) - 1;
    }
}

/// Create a `RoaringBitmap` containing all rows `[0, max_row)`.
fn all_rows_bitmap(max_row: u32) -> RoaringBitmap {
    if max_row == 0 {
        return RoaringBitmap::new();
    }
    RoaringBitmap::from_sorted_iter(0..max_row).expect("0..max_row is sorted")
}

/// Create a `RoaringBitmap` that is the difference of all rows minus `subtract`.
fn difference_raw_bitmap(max_row: u32, subtract: &RoaringBitmap) -> RoaringBitmap {
    let all = all_rows_bitmap(max_row);
    all - subtract
}

/// Convert a raw `u64` bitmap buffer to a `RoaringBitmap`.
fn bitmap_to_roaring(bitmap: &[u64], max_row: u32) -> RoaringBitmap {
    let mut rb = RoaringBitmap::new();
    for (w, &word) in bitmap.iter().enumerate() {
        #[allow(clippy::cast_possible_truncation)]
        let base = (w as u32) * 64;
        let mut remaining = word;
        while remaining != 0 {
            let bit = remaining.trailing_zeros();
            let row = base + bit;
            if row < max_row {
                rb.insert(row);
            }
            remaining &= remaining - 1;
        }
    }
    rb
}

/// Count set bits in a raw `u64` bitmap buffer for the first `max_row` bits.
fn count_bits(bitmap: &[u64], max_row: u32) -> u64 {
    let full_words = (max_row / 64) as usize;
    let mut count: u64 = bitmap[..full_words]
        .iter()
        .map(|w| u64::from(w.count_ones()))
        .sum();
    let excess = max_row % 64;
    if excess != 0 && full_words < bitmap.len() {
        let mask = (1u64 << excess) - 1;
        count += u64::from((bitmap[full_words] & mask).count_ones());
    }
    count
}

/// Read a little-endian `u32` from the reader.
fn read_u32_le<R: Read>(reader: &mut R) -> Result<u32> {
    let mut buf = [0u8; 4];
    reader.read_exact(&mut buf).context("failed to read u32")?;
    Ok(u32::from_le_bytes(buf))
}

/// Read a little-endian `u64` from the reader.
fn read_u64_le<R: Read>(reader: &mut R) -> Result<u64> {
    let mut buf = [0u8; 8];
    reader.read_exact(&mut buf).context("failed to read u64")?;
    Ok(u64::from_le_bytes(buf))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    // ─── Builder tests ───────────────────────────────────────────────

    #[test]
    fn builder_computes_slice_count() {
        let b = RangeBitmapBuilder::new(7); // 3 bits
        assert_eq!(b.slice_count, 3);
        assert_eq!(b.mask, 0b111);
    }

    #[test]
    fn builder_computes_slice_count_for_power_of_two() {
        let b = RangeBitmapBuilder::new(255); // 8 bits
        assert_eq!(b.slice_count, 8);
        assert_eq!(b.mask, 0xFF);
    }

    #[test]
    fn builder_computes_slice_count_for_zero() {
        let b = RangeBitmapBuilder::new(0);
        assert_eq!(b.slice_count, 0);
        assert_eq!(b.mask, 0);
    }

    #[test]
    fn builder_computes_slice_count_for_max() {
        let b = RangeBitmapBuilder::new(u64::MAX);
        assert_eq!(b.slice_count, 64);
        assert_eq!(b.mask, u64::MAX);
    }

    // ─── lte tests ──────────────────────────────────────────────────

    #[test]
    fn lte_basic_values_0_through_7() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        // lte(3) = {0, 1, 2, 3}
        let result = rb.lte(3);
        assert_eq!(result.len(), 4, "lte(3) should have 4 rows");
        for i in 0..=3 {
            assert!(result.contains(i), "lte(3) should contain row {i}");
        }
        for i in 4..=7 {
            assert!(!result.contains(i), "lte(3) should not contain row {i}");
        }
    }

    #[test]
    fn lte_threshold_zero() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        // lte(0) = {0}
        let result = rb.lte(0);
        assert_eq!(result.len(), 1, "lte(0) should have 1 row");
        assert!(result.contains(0));
    }

    #[test]
    fn lte_threshold_at_max() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        // lte(7) = all rows
        let result = rb.lte(7);
        assert_eq!(result.len(), 8, "lte(7) should have all 8 rows");
    }

    #[test]
    fn lte_threshold_above_max() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        // lte(100) = all rows (threshold >= mask)
        let result = rb.lte(100);
        assert_eq!(result.len(), 8, "lte(100) should have all 8 rows");
    }

    #[test]
    fn lte_threshold_six() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        // lte(6) = {0, 1, 2, 3, 4, 5, 6}
        let result = rb.lte(6);
        assert_eq!(result.len(), 7, "lte(6) should have 7 rows");
        for i in 0..=6 {
            assert!(result.contains(i), "lte(6) should contain row {i}");
        }
        assert!(!result.contains(7), "lte(6) should not contain row 7");
    }

    #[test]
    fn lte_threshold_five() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        // lte(5) = {0, 1, 2, 3, 4, 5}
        let result = rb.lte(5);
        assert_eq!(result.len(), 6, "lte(5) should have 6 rows");
        for i in 0..=5 {
            assert!(result.contains(i), "lte(5) should contain row {i}");
        }
        for i in 6..=7 {
            assert!(!result.contains(i), "lte(5) should not contain row {i}");
        }
    }

    // ─── lt tests ───────────────────────────────────────────────────

    #[test]
    fn lt_basic() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        // lt(4) = {0, 1, 2, 3}
        let result = rb.lt(4);
        assert_eq!(result.len(), 4, "lt(4) should have 4 rows");
        for i in 0..=3 {
            assert!(result.contains(i), "lt(4) should contain row {i}");
        }
    }

    #[test]
    fn lt_zero_is_empty() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        let result = rb.lt(0);
        assert!(result.is_empty(), "lt(0) should be empty");
    }

    // ─── gte tests ──────────────────────────────────────────────────

    #[test]
    fn gte_basic() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        // gte(5) = {5, 6, 7}
        let result = rb.gte(5);
        assert_eq!(result.len(), 3, "gte(5) should have 3 rows");
        for i in 5..=7 {
            assert!(result.contains(i), "gte(5) should contain row {i}");
        }
    }

    #[test]
    fn gte_zero_is_all_rows() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        let result = rb.gte(0);
        assert_eq!(result.len(), 8, "gte(0) should have all 8 rows");
    }

    // ─── gt tests ───────────────────────────────────────────────────

    #[test]
    fn gt_basic() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        // gt(5) = {6, 7}
        let result = rb.gt(5);
        assert_eq!(result.len(), 2, "gt(5) should have 2 rows");
        assert!(result.contains(6));
        assert!(result.contains(7));
    }

    #[test]
    fn gt_max_is_empty() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        let result = rb.gt(7);
        assert!(result.is_empty(), "gt(7) should be empty");
    }

    // ─── eq tests ───────────────────────────────────────────────────

    #[test]
    fn eq_basic() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        // eq(3) = {3}
        let result = rb.eq(3);
        assert_eq!(result.len(), 1, "eq(3) should have 1 row");
        assert!(result.contains(3));
    }

    #[test]
    fn eq_zero() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        let result = rb.eq(0);
        assert_eq!(result.len(), 1, "eq(0) should have 1 row");
        assert!(result.contains(0));
    }

    // ─── between tests ──────────────────────────────────────────────

    #[test]
    fn between_basic() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        // between(2, 5) = {2, 3, 4, 5}
        let result = rb.between(2, 5);
        assert_eq!(result.len(), 4, "between(2, 5) should have 4 rows");
        for i in 2..=5 {
            assert!(result.contains(i), "between(2, 5) should contain row {i}");
        }
    }

    #[test]
    fn between_from_zero() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        // between(0, 3) = {0, 1, 2, 3}
        let result = rb.between(0, 3);
        assert_eq!(result.len(), 4, "between(0, 3) should have 4 rows");
    }

    #[test]
    fn between_min_greater_than_max_is_empty() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        let result = rb.between(5, 2);
        assert!(result.is_empty(), "between(5, 2) should be empty");
    }

    // ─── Cardinality tests ──────────────────────────────────────────

    #[test]
    fn lte_cardinality_matches_bitmap_len() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        for t in 0..=7 {
            assert_eq!(
                rb.lte_cardinality(t),
                u64::from(rb.lte(t).len()),
                "lte_cardinality({t}) should match lte({t}).len()"
            );
        }
    }

    #[test]
    fn between_cardinality_matches_bitmap_len() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        assert_eq!(
            rb.between_cardinality(2, 5),
            u64::from(rb.between(2, 5).len()),
            "between_cardinality should match between().len()"
        );
    }

    // ─── Duplicate values test ───────────────────────────────────────

    #[test]
    fn duplicate_values() {
        let mut b = RangeBitmapBuilder::new(3);
        b.add(1);
        b.add(1);
        b.add(2);
        b.add(1);
        b.add(3);
        let rb = b.build();

        assert_eq!(rb.row_count(), 5);

        // eq(1) = {0, 1, 3}
        let result = rb.eq(1);
        assert_eq!(result.len(), 3, "eq(1) should have 3 rows");
        assert!(result.contains(0));
        assert!(result.contains(1));
        assert!(result.contains(3));

        // lte(1) = {0, 1, 3}
        let result = rb.lte(1);
        assert_eq!(result.len(), 3, "lte(1) should have 3 rows");
    }

    // ─── Large values test ──────────────────────────────────────────

    #[test]
    fn large_timestamp_values() {
        // Simulate epoch-millisecond timestamps.
        let values: Vec<u64> = vec![
            1_700_000_000_000,
            1_700_000_001_000,
            1_700_000_002_000,
            1_700_000_003_000,
            1_700_000_004_000,
        ];
        let max = *values.iter().max().unwrap_or(&0);
        let mut b = RangeBitmapBuilder::new(max);
        for &v in &values {
            b.add(v);
        }
        let rb = b.build();

        // lte(threshold_at_index_2) should include rows 0, 1, 2
        let threshold = values[2];
        let result = rb.lte(threshold);
        assert_eq!(result.len(), 3, "lte should include first 3 rows");
        for i in 0..=2 {
            assert!(result.contains(i));
        }
    }

    // ─── Serialization round-trip test ──────────────────────────────

    #[test]
    fn serialize_deserialize_round_trip_no_nulls() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        let mut buf = Vec::new();
        rb.serialize(&mut buf).expect("serialize should succeed");

        let mut cursor = std::io::Cursor::new(&buf);
        let rb2 = RangeBitmap::deserialize(&mut cursor).expect("deserialize should succeed");

        assert_eq!(rb2.row_count(), rb.row_count());
        assert_eq!(rb2.non_null_rows(), rb.non_null_rows());
        assert_eq!(rb2.slice_count, rb.slice_count);
        assert_eq!(rb2.mask, rb.mask);

        // Verify query results match.
        for t in 0..=7 {
            assert_eq!(
                rb.lte(t),
                rb2.lte(t),
                "lte({t}) should match after round-trip"
            );
        }
    }

    #[test]
    fn serialize_deserialize_round_trip_with_nulls() {
        let mut b = RangeBitmapBuilder::new(7);
        b.add(1);
        b.add_null();
        b.add(3);
        b.add_null();
        b.add(5);
        let rb = b.build();

        assert_eq!(rb.row_count(), 5);
        assert_eq!(rb.non_null_rows(), 3);
        assert!(rb.has_nulls());

        let mut buf = Vec::new();
        rb.serialize(&mut buf).expect("serialize should succeed");

        let mut cursor = std::io::Cursor::new(&buf);
        let rb2 = RangeBitmap::deserialize(&mut cursor).expect("deserialize should succeed");

        assert_eq!(rb2.row_count(), 5);
        assert_eq!(rb2.non_null_rows(), 3);
        assert!(rb2.has_nulls());

        // Verify query results match in original row space.
        for t in 0..=7 {
            assert_eq!(
                rb.lte(t),
                rb2.lte(t),
                "lte({t}) should match after round-trip with nulls"
            );
        }
    }

    #[test]
    fn deserialize_rejects_invalid_magic() {
        let mut buf = vec![0xFF, 0xFF, 0xFF, 0xFF];
        buf.extend_from_slice(&[0u8; 20]); // dummy header
        let mut cursor = std::io::Cursor::new(&buf);
        let result = RangeBitmap::deserialize(&mut cursor);
        assert!(result.is_err(), "should reject invalid magic");
    }

    // ─── Empty bitmap test ──────────────────────────────────────────

    #[test]
    fn empty_bitmap() {
        let b = RangeBitmapBuilder::new(7);
        let rb = b.build();

        assert_eq!(rb.row_count(), 0);
        assert!(rb.lte(100).is_empty());
        assert!(rb.gt(0).is_empty());
        assert_eq!(rb.lte_cardinality(100), 0);
    }

    // ─── Single row test ────────────────────────────────────────────

    #[test]
    fn single_row() {
        let mut b = RangeBitmapBuilder::new(100);
        b.add(42);
        let rb = b.build();

        assert_eq!(rb.row_count(), 1);
        assert!(rb.eq(42).contains(0));
        assert!(!rb.eq(43).contains(0));
        assert!(rb.lte(42).contains(0));
        assert!(!rb.lte(41).contains(0));
        assert!(rb.gte(42).contains(0));
        assert!(!rb.gte(43).contains(0));
    }

    // ─── Null handling tests ────────────────────────────────────────

    #[test]
    fn null_rows_excluded_from_results() {
        let mut b = RangeBitmapBuilder::new(7);
        b.add(1); // row 0: value 1
        b.add_null(); // row 1: null
        b.add(3); // row 2: value 3
        b.add_null(); // row 3: null
        b.add(5); // row 4: value 5
        let rb = b.build();

        assert_eq!(rb.row_count(), 5);
        assert_eq!(rb.non_null_rows(), 3);
        assert!(rb.has_nulls());

        // eq(1) should return {0} (original row 0)
        let result = rb.eq(1);
        assert_eq!(result.len(), 1, "eq(1) should have 1 row");
        assert!(result.contains(0), "eq(1) should contain row 0");

        // lte(3) should return {0, 2} (original rows with values 1 and 3)
        let result = rb.lte(3);
        assert_eq!(result.len(), 2, "lte(3) should have 2 rows");
        assert!(result.contains(0), "lte(3) should contain row 0");
        assert!(result.contains(2), "lte(3) should contain row 2");
        assert!(!result.contains(1), "lte(3) should not contain null row 1");
        assert!(!result.contains(3), "lte(3) should not contain null row 3");

        // gte(3) should return {2, 4}
        let result = rb.gte(3);
        assert_eq!(result.len(), 2, "gte(3) should have 2 rows");
        assert!(result.contains(2));
        assert!(result.contains(4));

        // between(1, 5) should return {0, 2, 4}
        let result = rb.between(1, 5);
        assert_eq!(result.len(), 3, "between(1, 5) should have 3 rows");
        assert!(result.contains(0));
        assert!(result.contains(2));
        assert!(result.contains(4));
    }

    #[test]
    fn null_bitmap_accessor() {
        let mut b = RangeBitmapBuilder::new(7);
        b.add(1);
        b.add_null();
        b.add(3);
        let rb = b.build();

        assert!(rb.null_bitmap().contains(1), "row 1 should be null");
        assert!(!rb.null_bitmap().contains(0), "row 0 should not be null");
        assert!(!rb.null_bitmap().contains(2), "row 2 should not be null");
    }

    #[test]
    fn all_nulls_produces_empty_results() {
        let mut b = RangeBitmapBuilder::new(7);
        b.add_null();
        b.add_null();
        b.add_null();
        let rb = b.build();

        assert_eq!(rb.row_count(), 3);
        assert_eq!(rb.non_null_rows(), 0);
        assert!(rb.has_nulls());

        assert!(rb.lte(100).is_empty(), "all nulls → lte should be empty");
        assert!(rb.eq(0).is_empty(), "all nulls → eq should be empty");
    }

    // ─── CacheableIndex impl test ───────────────────────────────────

    #[test]
    fn estimated_byte_size_non_zero() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=100 {
            b.add(v % 8);
        }
        let rb = b.build();

        assert!(rb.estimated_byte_size() > 0);
    }

    #[test]
    fn serialized_size_matches_actual() {
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        let mut buf = Vec::new();
        rb.serialize(&mut buf).expect("serialize");
        assert_eq!(rb.serialized_size(), buf.len());
    }

    // ─── CacheableIndex integration ─────────────────────────────────

    #[test]
    fn cacheable_index_round_trip() {
        use crate::index_cache::CacheableIndex;

        let tmp = tempfile::TempDir::new().expect("temp dir");
        let path = tmp.path().join("test_range.idx");

        // Build and write.
        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let rb = b.build();

        let mut file = std::fs::File::create(&path).expect("create file");
        rb.serialize(&mut file).expect("serialize");
        drop(file);

        // Load via CacheableIndex.
        let loaded = RangeBitmap::load_from_path(&path).expect("load");
        assert_eq!(loaded.row_count(), rb.row_count());

        for t in 0..=7 {
            assert_eq!(
                rb.lte(t),
                loaded.lte(t),
                "lte({t}) should match after CacheableIndex load"
            );
        }
    }

    #[test]
    fn cacheable_index_round_trip_with_nulls() {
        use crate::index_cache::CacheableIndex;

        let tmp = tempfile::TempDir::new().expect("temp dir");
        let path = tmp.path().join("test_range_nulls.idx");

        let mut b = RangeBitmapBuilder::new(7);
        b.add(1);
        b.add_null();
        b.add(3);
        b.add_null();
        b.add(5);
        let rb = b.build();

        let mut file = std::fs::File::create(&path).expect("create file");
        rb.serialize(&mut file).expect("serialize");
        drop(file);

        let loaded = RangeBitmap::load_from_path(&path).expect("load");
        assert_eq!(loaded.row_count(), rb.row_count());
        assert_eq!(loaded.non_null_rows(), rb.non_null_rows());
        assert!(loaded.has_nulls());

        for t in 0..=7 {
            assert_eq!(
                rb.lte(t),
                loaded.lte(t),
                "lte({t}) should match after CacheableIndex load with nulls"
            );
        }
    }
}
