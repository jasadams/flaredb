//! Allocation-free Parquet value expansion inspection.
use anyhow::{Context, Result, ensure};

fn unsigned_varint(raw: &[u8], position: &mut usize) -> Result<u64> {
    let mut value = 0u64;
    for shift in (0..70).step_by(7) {
        let byte = *raw
            .get(*position)
            .context("truncated Parquet delta varint")?;
        *position += 1;
        ensure!(shift != 63 || byte <= 1, "Parquet delta varint overflow");
        value |= u64::from(byte & 127) << shift;
        if byte & 128 == 0 {
            return Ok(value);
        }
    }
    anyhow::bail!("Parquet delta varint overflow")
}

fn signed_varint(raw: &[u8], position: &mut usize) -> Result<i32> {
    let encoded = unsigned_varint(raw, position)?;
    let magnitude = i64::try_from(encoded >> 1)?;
    i32::try_from(magnitude ^ -i64::try_from(encoded & 1)?)
        .context("Parquet delta length exceeds i32")
}

/// Borrowed miniblock headers and scalar state; no decoded length vector.
struct DeltaLengths<'a> {
    raw: &'a [u8],
    position: usize,
    count: usize,
    remaining: usize,
    first: Option<i32>,
    last: i32,
    minimum: i32,
    miniblocks: usize,
    per_mini: usize,
    widths: &'a [u8],
    mini: usize,
    within: usize,
    payload: usize,
    block_end: usize,
}

impl<'a> DeltaLengths<'a> {
    fn new(raw: &'a [u8], maximum_values: usize) -> Result<Self> {
        let mut position = 0;
        let block = usize::try_from(unsigned_varint(raw, &mut position)?)?;
        let miniblocks = usize::try_from(unsigned_varint(raw, &mut position)?)?;
        let count = usize::try_from(unsigned_varint(raw, &mut position)?)?;
        let first = signed_varint(raw, &mut position)?;
        ensure!(
            block != 0 && block % 128 == 0 && miniblocks != 0 && block % miniblocks == 0,
            "invalid Parquet delta block shape"
        );
        let per_mini = block / miniblocks;
        ensure!(
            per_mini % 32 == 0 && count <= maximum_values,
            "invalid Parquet delta miniblock/count"
        );
        Ok(Self {
            raw,
            position,
            count,
            remaining: count,
            first: Some(first),
            last: 0,
            minimum: 0,
            miniblocks,
            per_mini,
            widths: &[],
            mini: 0,
            within: 0,
            payload: 0,
            block_end: position,
        })
    }

    fn next_block(&mut self) -> Result<()> {
        self.position = self.block_end.max(self.position);
        self.minimum = signed_varint(self.raw, &mut self.position)?;
        let end = self
            .position
            .checked_add(self.miniblocks)
            .context("delta header extent overflow")?;
        self.widths = self
            .raw
            .get(self.position..end)
            .context("truncated delta miniblock widths")?;
        self.payload = end;
        let used = self.remaining.div_ceil(self.per_mini).min(self.miniblocks);
        self.block_end = self.widths[..used].iter().try_fold(end, |offset, width| {
            ensure!(*width <= 32, "invalid Parquet delta bit width");
            let bytes = self
                .per_mini
                .checked_mul(usize::from(*width))
                .map(|n| n / 8)
                .context("delta block size overflow")?;
            offset
                .checked_add(bytes)
                .context("delta block extent overflow")
        })?;
        ensure!(
            self.block_end <= self.raw.len(),
            "truncated Parquet delta miniblock"
        );
        self.mini = 0;
        self.within = 0;
        Ok(())
    }

    fn next(&mut self) -> Result<Option<usize>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        if let Some(first) = self.first.take() {
            self.last = first;
        } else {
            if self.widths.is_empty() || self.mini == self.miniblocks {
                self.next_block()?;
            }
            let width = usize::from(self.widths[self.mini]);
            let bit = self
                .within
                .checked_mul(width)
                .context("delta bit extent overflow")?;
            let mut remainder = 0u32;
            for offset in 0..width {
                let position = bit + offset;
                let byte = self.raw[self.payload + position / 8];
                remainder |= u32::from((byte >> (position % 8)) & 1) << offset;
            }
            // Parquet delta arithmetic intentionally wraps the encoded i32.
            self.last = self
                .last
                .wrapping_add(self.minimum)
                .wrapping_add(i32::from_le_bytes(remainder.to_le_bytes()));
            self.within += 1;
            if self.within == self.per_mini {
                self.payload += width * self.per_mini / 8;
                self.within = 0;
                self.mini += 1;
            }
        }
        self.remaining -= 1;
        Ok(Some(
            usize::try_from(self.last).context("negative Parquet string length/prefix")?,
        ))
    }

    fn finish(&mut self) -> Result<usize> {
        while self.next()?.is_some() {}
        Ok(self.block_end.max(self.position))
    }
}

pub fn delta_string_payload(
    raw: &[u8],
    maximum_values: usize,
    prefix_encoded: bool,
    mut visit: impl FnMut(usize) -> Result<()>,
) -> Result<(usize, usize)> {
    let mut first = DeltaLengths::new(raw, maximum_values)?;
    let prefix_count = first.count;
    let prefix_end = if prefix_encoded { first.finish()? } else { 0 };
    let mut lengths = DeltaLengths::new(&raw[prefix_end..], maximum_values)?;
    ensure!(
        lengths.count == maximum_values && (!prefix_encoded || lengths.count == prefix_count),
        "delta value/prefix/suffix count mismatch"
    );
    let mut previous = 0usize;
    let mut total = 0usize;
    let mut suffix_total = 0usize;
    let mut maximum = 0usize;
    if prefix_encoded {
        first = DeltaLengths::new(raw, maximum_values)?;
    }
    while let Some(suffix) = lengths.next()? {
        let prefix = if prefix_encoded {
            first.next()?.context("missing delta prefix")?
        } else {
            0
        };
        ensure!(
            prefix <= previous,
            "Parquet delta prefix exceeds preceding value"
        );
        previous = prefix
            .checked_add(suffix)
            .context("expanded string length overflow")?;
        total = total
            .checked_add(previous)
            .context("expanded string payload overflow")?;
        suffix_total = suffix_total
            .checked_add(suffix)
            .context("delta suffix payload overflow")?;
        maximum = maximum.max(previous);
        visit(previous)?;
    }
    let encoded_end = prefix_end
        .checked_add(lengths.finish()?)
        .context("delta length extent overflow")?;
    ensure!(
        encoded_end.checked_add(suffix_total) == Some(raw.len()),
        "delta suffix extent mismatch"
    );
    Ok((total, maximum))
}

/// Visit exactly the visible values in the Parquet RLE/bit-packed hybrid.
/// Padding in the last bit-packed group is consumed but never materialized.
pub fn hybrid_values(
    raw: &[u8],
    width: usize,
    count: usize,
    mut visit: impl FnMut(u32) -> Result<()>,
) -> Result<usize> {
    ensure!(width <= 32, "Parquet hybrid bit width exceeds u32");
    let mut position = 0usize;
    let mut remaining = count;
    while remaining != 0 {
        let run = unsigned_varint(raw, &mut position)?;
        ensure!(run != 0, "empty Parquet hybrid run");
        if run & 1 == 0 {
            let run_length = usize::try_from(run >> 1)?;
            let bytes = width.div_ceil(8);
            let end = position
                .checked_add(bytes)
                .context("hybrid RLE extent overflow")?;
            let encoded = raw
                .get(position..end)
                .context("truncated hybrid RLE value")?;
            let value = encoded
                .iter()
                .enumerate()
                .fold(0u32, |value, (index, byte)| {
                    value | (u32::from(*byte) << (index * 8))
                });
            ensure!(
                width == 32 || value < (1u32 << width),
                "hybrid value exceeds declared bit width"
            );
            position = end;
            let visible = run_length.min(remaining);
            for _ in 0..visible {
                visit(value)?;
            }
            remaining -= visible;
        } else {
            let groups = usize::try_from(run >> 1)?;
            let run_length = groups
                .checked_mul(8)
                .context("hybrid group count overflow")?;
            let bytes = groups
                .checked_mul(width)
                .context("hybrid bit-packed size overflow")?;
            let end = position
                .checked_add(bytes)
                .context("hybrid bit-packed extent overflow")?;
            let encoded = raw
                .get(position..end)
                .context("truncated hybrid bit-packed values")?;
            for value_index in 0..run_length.min(remaining) {
                let bit = value_index
                    .checked_mul(width)
                    .context("hybrid value offset overflow")?;
                let mut value = 0u32;
                for offset in 0..width {
                    let index = bit + offset;
                    value |= u32::from((encoded[index / 8] >> (index % 8)) & 1) << offset;
                }
                visit(value)?;
            }
            remaining = remaining.saturating_sub(run_length);
            position = end;
        }
    }
    Ok(position)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delta_lengths_do_not_materialize_length_vectors() {
        let mut raw = vec![128, 1, 4, 3, 6, 0, 0, 0, 0, 0];
        raw.extend_from_slice(b"abcdefghi");
        let mut lengths = Vec::new();
        let result = delta_string_payload(&raw, 3, false, |length| {
            lengths.push(length);
            Ok(())
        })
        .unwrap();
        assert_eq!(result, (9, 3));
        assert_eq!(lengths, vec![3, 3, 3]);
        assert!(delta_string_payload(&raw[..raw.len() - 1], 3, false, |_| Ok(())).is_err());
    }

    #[test]
    fn hybrid_padding_does_not_expand_hidden_dictionary_keys() {
        let mut seen = Vec::new();
        assert_eq!(
            hybrid_values(&[3, 0b1110_0100, 0b1110_0100], 2, 3, |key| {
                seen.push(key);
                Ok(())
            })
            .unwrap(),
            3
        );
        assert_eq!(seen, vec![0, 1, 2]);
        assert!(hybrid_values(&[3, 0], 2, 3, |_| Ok(())).is_err());
    }
}
