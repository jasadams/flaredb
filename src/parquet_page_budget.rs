// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
// SPDX-License-Identifier: Apache-2.0

//! Allocation-free preflight of unencrypted compact-Thrift Parquet page headers.
//!
//! This exposes physical extents before the upstream page reader allocates or
//! decompresses. Encoding expansion and worker admission belong to its caller.

use anyhow::{Context, Result};
use parquet::basic::Encoding;

/// The page-specific scalar information needed by a decoder allocation plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageAllocationKind {
    Data {
        num_values: usize,
        encoding: Encoding,
        definition_encoding: Encoding,
        repetition_encoding: Encoding,
    },
    Dictionary {
        num_values: usize,
        encoding: Encoding,
    },
    DataV2 {
        num_values: usize,
        num_nulls: usize,
        num_rows: usize,
        encoding: Encoding,
        definition_bytes: usize,
        repetition_bytes: usize,
        is_compressed: bool,
    },
}

/// Borrowed-parser result. Sizes exclude the header itself, as in Parquet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageAllocationHeader {
    pub header_bytes: usize,
    pub compressed_bytes: usize,
    pub uncompressed_bytes: usize,
    pub kind: PageAllocationKind,
}

impl PageAllocationHeader {
    /// Inspect a header prefix without copying statistics, allocating collections,
    /// or consuming its payload. Encryption must be rejected by the caller before
    /// this parser: encrypted headers have no compact-Thrift interpretation.
    pub(crate) fn parse(raw: &[u8]) -> Result<Self> {
        Self::parse_cursor(Cursor {
            source: Source::Slice(raw),
            position: 0,
        })
    }

    /// Parse from a verified bounded immutable column reader. Statistics are
    /// seek-skipped; no statistics payload is copied or allocated.
    pub(crate) fn parse_from(
        reader: &mut (impl std::io::Read + std::io::Seek),
        remaining: usize,
    ) -> Result<Self> {
        let start = reader.stream_position()?;
        let mut prefix = [0u8; 128];
        let length = remaining.min(prefix.len());
        reader.read_exact(&mut prefix[..length])?;
        if let Ok(header) = Self::parse(&prefix[..length]) {
            reader.seek(std::io::SeekFrom::Start(
                start
                    .checked_add(u64::try_from(header.header_bytes)?)
                    .context("page header seek overflow")?,
            ))?;
            return Ok(header);
        }
        reader.seek(std::io::SeekFrom::Start(start))?;
        Self::parse_cursor(Cursor {
            source: Source::Reader {
                reader,
                extent: remaining,
            },
            position: 0,
        })
    }

    fn parse_cursor(mut cursor: Cursor<'_>) -> Result<Self> {
        let mut fields = Fields::default();
        let mut page_type = None;
        let mut compressed = None;
        let mut uncompressed = None;
        let mut kind = None;
        while let Some((id, wire)) = fields.next(&mut cursor)? {
            match id {
                1 => page_type = Some(cursor.integer(wire)?),
                2 => uncompressed = Some(cursor.extent(wire)?),
                3 => compressed = Some(cursor.extent(wire)?),
                4 => {
                    cursor.integer(wire)?;
                }
                5 | 7 | 8 => {
                    anyhow::ensure!(wire == 12, "Parquet page-specific header must be a struct");
                    anyhow::ensure!(kind.is_none(), "multiple Parquet page-specific headers");
                    kind = Some(parse_kind(&mut cursor, id)?);
                }
                6 => anyhow::bail!("index pages have no admitted decoder"),
                _ => anyhow::bail!("unsupported Parquet page header field {id}"),
            }
        }
        let kind = kind.context("Parquet page-specific header missing")?;
        let expected_type = match kind {
            PageAllocationKind::Data { .. } => 0,
            PageAllocationKind::Dictionary { .. } => 2,
            PageAllocationKind::DataV2 { .. } => 3,
        };
        anyhow::ensure!(
            page_type == Some(expected_type),
            "Parquet page type/header mismatch"
        );
        let compressed_bytes = compressed.context("Parquet compressed page size missing")?;
        let uncompressed_bytes = uncompressed.context("Parquet uncompressed page size missing")?;
        if let PageAllocationKind::DataV2 {
            num_values,
            num_nulls,
            definition_bytes,
            repetition_bytes,
            is_compressed,
            ..
        } = kind
        {
            anyhow::ensure!(
                num_nulls <= num_values,
                "Parquet V2 null count exceeds values"
            );
            let levels = definition_bytes
                .checked_add(repetition_bytes)
                .context("Parquet V2 level extent overflow")?;
            anyhow::ensure!(
                levels <= compressed_bytes && levels <= uncompressed_bytes,
                "Parquet V2 levels exceed page extent"
            );
            anyhow::ensure!(
                is_compressed || compressed_bytes == uncompressed_bytes,
                "uncompressed Parquet V2 page has unequal extents"
            );
        }
        Ok(Self {
            header_bytes: cursor.position,
            compressed_bytes,
            uncompressed_bytes,
            kind,
        })
    }
}

#[allow(deprecated)]
fn parse_kind(cursor: &mut Cursor<'_>, header: i16) -> Result<PageAllocationKind> {
    let mut fields = Fields::default();
    let mut values = [None; 6];
    let mut is_compressed = true;
    while let Some((id, wire)) = fields.next(cursor)? {
        match (header, id) {
            (5, 1..=4) | (7, 1..=2) | (8, 1..=6) => {
                values[usize::try_from(id - 1)?] = Some(cursor.integer(wire)?);
            }
            (7, 3) => {
                Cursor::boolean(wire)?;
            }
            (8, 7) => is_compressed = Cursor::boolean(wire)?,
            (5, 5) | (8, 8) => {
                anyhow::ensure!(wire == 12, "Parquet page statistics must be a struct");
                skip_statistics(cursor)?;
            }
            _ => anyhow::bail!("unsupported Parquet page-specific field {id}"),
        }
    }
    let number = |slot: usize| -> Result<usize> {
        usize::try_from(values[slot].context("required Parquet page scalar missing")?)
            .context("negative Parquet page count or level extent")
    };
    let encoding = |slot: usize| -> Result<Encoding> {
        parse_encoding(values[slot].context("Parquet page encoding missing")?)
    };
    Ok(match header {
        5 => {
            let definition_encoding = encoding(2)?;
            let repetition_encoding = encoding(3)?;
            anyhow::ensure!(
                matches!(definition_encoding, Encoding::RLE | Encoding::BIT_PACKED)
                    && matches!(repetition_encoding, Encoding::RLE | Encoding::BIT_PACKED),
                "unsupported Parquet V1 level encoding"
            );
            PageAllocationKind::Data {
                num_values: number(0)?,
                encoding: encoding(1)?,
                definition_encoding,
                repetition_encoding,
            }
        }
        7 => PageAllocationKind::Dictionary {
            num_values: number(0)?,
            encoding: encoding(1)?,
        },
        8 => PageAllocationKind::DataV2 {
            num_values: number(0)?,
            num_nulls: number(1)?,
            num_rows: number(2)?,
            encoding: encoding(3)?,
            definition_bytes: number(4)?,
            repetition_bytes: number(5)?,
            is_compressed,
        },
        _ => unreachable!("caller passes only supported page header IDs"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // Independent compact-Thrift fixtures: scalar field headers use delta IDs,
    // signed integers use zigzag varints, and structs end with STOP.
    const DATA: &[u8] = &[
        0x15, 0, 0x15, 0xc8, 1, 0x15, 100, 0x2c, 0x15, 20, 0x15, 0, 0x15, 6, 0x15, 6, 0, 0,
    ];
    const V2: &[u8] = &[
        0x15, 6, 0x15, 40, 0x15, 40, 0x5c, 0x15, 6, 0x15, 2, 0x15, 4, 0x15, 0, 0x15, 4, 0x15, 2,
        0x12, 0, 0,
    ];

    #[test]
    fn streaming_parse_matches_slice_and_stops_before_payload() {
        let raw = [
            0x15, 0, 0x15, 2, 0x15, 2, 0x2c, 0x15, 2, 0x15, 0, 0x15, 6, 0x15, 6, 0, 0, 99,
        ];
        let expected = PageAllocationHeader::parse(&raw).unwrap();
        let mut reader = std::io::Cursor::new(raw);
        let actual = PageAllocationHeader::parse_from(&mut reader, raw.len()).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(
            usize::try_from(reader.position()).unwrap(),
            expected.header_bytes
        );
        let mut truncated = std::io::Cursor::new(raw);
        assert!(PageAllocationHeader::parse_from(&mut truncated, 2).is_err());
    }

    #[test]
    fn exposes_scalar_shapes_without_consuming_payload() {
        let mut data = DATA.to_vec();
        data.extend_from_slice(&[0xaa; 50]);
        let header = PageAllocationHeader::parse(&data).expect("data page header");
        assert_eq!(header.header_bytes, DATA.len());
        assert_eq!(header.compressed_bytes, 50);
        assert_eq!(header.uncompressed_bytes, 100);
        assert!(matches!(
            header.kind,
            PageAllocationKind::Data {
                num_values: 10,
                encoding: Encoding::PLAIN,
                ..
            }
        ));
        let header = PageAllocationHeader::parse(V2).expect("V2 header");
        assert!(matches!(
            header.kind,
            PageAllocationKind::DataV2 {
                num_values: 3,
                num_nulls: 1,
                num_rows: 2,
                definition_bytes: 2,
                repetition_bytes: 1,
                is_compressed: false,
                ..
            }
        ));
        let dictionary = [
            0x15, 4, 0x15, 20, 0x15, 20, 0x4c, 0x15, 4, 0x15, 0, 0x11, 0, 0,
        ];
        assert!(matches!(
            PageAllocationHeader::parse(&dictionary)
                .expect("dictionary")
                .kind,
            PageAllocationKind::Dictionary {
                num_values: 2,
                encoding: Encoding::PLAIN
            }
        ));
    }

    #[test]
    fn skips_statistics_binary_values_without_decoding_them() {
        let mut raw = DATA[..DATA.len() - 2].to_vec();
        raw.extend_from_slice(&[0x1c, 0x18, 3, 0xff, 0xfe, 0xfd, 0, 0, 0]);
        assert_eq!(
            PageAllocationHeader::parse(&raw)
                .expect("statistics header")
                .header_bytes,
            raw.len()
        );
        raw.remove(raw.len() - 4);
        assert!(
            PageAllocationHeader::parse(&raw).is_err(),
            "truncated nested stop"
        );
    }

    #[test]
    fn rejects_truncated_negative_duplicate_and_mismatched_shapes() {
        for length in 0..DATA.len() {
            assert!(PageAllocationHeader::parse(&DATA[..length]).is_err());
        }
        let mut negative = DATA.to_vec();
        negative[3] = 1;
        negative.remove(4);
        assert!(PageAllocationHeader::parse(&negative).is_err());
        let mut mismatch = DATA.to_vec();
        mismatch[1] = 4;
        assert!(PageAllocationHeader::parse(&mismatch).is_err());
        let mut duplicate = DATA[..2].to_vec();
        duplicate.extend_from_slice(&[0x05, 2, 0]);
        duplicate.extend_from_slice(&DATA[2..]);
        assert!(PageAllocationHeader::parse(&duplicate).is_err());
        let mut bad_v2 = V2.to_vec();
        bad_v2[3] = 2;
        assert!(
            PageAllocationHeader::parse(&bad_v2).is_err(),
            "level extent exceeds page"
        );
        assert!(PageAllocationHeader::parse(&[0x15, 0xff, 0xff, 0xff, 0xff, 0x7f]).is_err());
    }
}

#[allow(deprecated)]
fn parse_encoding(value: i32) -> Result<Encoding> {
    Ok(match value {
        0 => Encoding::PLAIN,
        2 => Encoding::PLAIN_DICTIONARY,
        3 => Encoding::RLE,
        4 => Encoding::BIT_PACKED,
        5 => Encoding::DELTA_BINARY_PACKED,
        6 => Encoding::DELTA_LENGTH_BYTE_ARRAY,
        7 => Encoding::DELTA_BYTE_ARRAY,
        8 => Encoding::RLE_DICTIONARY,
        9 => Encoding::BYTE_STREAM_SPLIT,
        _ => anyhow::bail!("unsupported Parquet page encoding {value}"),
    })
}

fn skip_statistics(cursor: &mut Cursor<'_>) -> Result<()> {
    let mut fields = Fields::default();
    while let Some((id, wire)) = fields.next(cursor)? {
        match id {
            1 | 2 | 5 | 6 => {
                anyhow::ensure!(wire == 8, "Parquet page statistic must be binary");
                let length = usize::try_from(
                    u32::try_from(cursor.varint(5)?)
                        .context("Parquet statistic binary length overflow")?,
                )?;
                cursor.skip(length)?;
            }
            3 | 4 => {
                anyhow::ensure!(wire == 6, "Parquet page statistic count must be i64");
                let encoded = cursor.varint(10)?;
                anyhow::ensure!(encoded & 1 == 0, "negative Parquet page statistic count");
            }
            7 | 8 => {
                Cursor::boolean(wire)?;
            }
            _ => anyhow::bail!("unsupported Parquet page statistic field {id}"),
        }
    }
    Ok(())
}

#[derive(Default)]
struct Fields {
    previous: i16,
    seen: u16,
}

impl Fields {
    fn next(&mut self, cursor: &mut Cursor<'_>) -> Result<Option<(i16, u8)>> {
        let header = cursor.byte()?;
        if header == 0 {
            return Ok(None);
        }
        let wire = header & 15;
        anyhow::ensure!(wire != 0, "malformed Parquet compact field stop");
        let delta = i16::from(header >> 4);
        let id = if delta == 0 {
            let raw = cursor.varint(3)?;
            anyhow::ensure!(u16::try_from(raw).is_ok(), "Parquet field ID overflow");
            let decoded = (i32::try_from(raw)? >> 1) ^ -(i32::try_from(raw)? & 1);
            i16::try_from(decoded)?
        } else {
            self.previous
                .checked_add(delta)
                .context("Parquet field ID overflow")?
        };
        anyhow::ensure!(
            (1..=8).contains(&id),
            "unsupported Parquet header field ID {id}"
        );
        let bit = 1u16 << u32::try_from(id)?;
        anyhow::ensure!(self.seen & bit == 0, "duplicate Parquet header field {id}");
        self.seen |= bit;
        self.previous = id;
        Ok(Some((id, wire)))
    }
}

trait ReadSeek: std::io::Read + std::io::Seek {}
impl<T: std::io::Read + std::io::Seek> ReadSeek for T {}

enum Source<'a> {
    Slice(&'a [u8]),
    Reader {
        reader: &'a mut dyn ReadSeek,
        extent: usize,
    },
}

struct Cursor<'a> {
    source: Source<'a>,
    position: usize,
}

impl Cursor<'_> {
    const fn extent_limit(&self) -> usize {
        match &self.source {
            Source::Slice(raw) => raw.len(),
            Source::Reader { extent, .. } => *extent,
        }
    }

    fn skip(&mut self, length: usize) -> Result<()> {
        let end = self
            .position
            .checked_add(length)
            .context("page statistic extent overflow")?;
        anyhow::ensure!(
            end <= self.extent_limit(),
            "truncated Parquet page statistic"
        );
        if let Source::Reader { reader, .. } = &mut self.source {
            reader.seek(std::io::SeekFrom::Current(i64::try_from(length)?))?;
        }
        self.position = end;
        Ok(())
    }

    fn byte(&mut self) -> Result<u8> {
        anyhow::ensure!(
            self.position < self.extent_limit(),
            "truncated Parquet page header"
        );
        let byte = match &mut self.source {
            Source::Slice(raw) => raw[self.position],
            Source::Reader { reader, .. } => {
                let mut byte = [0u8; 1];
                reader
                    .read_exact(&mut byte)
                    .context("truncated Parquet page header")?;
                byte[0]
            }
        };
        self.position += 1;
        Ok(byte)
    }
    fn varint(&mut self, width: usize) -> Result<u64> {
        let mut value = 0u64;
        for index in 0..width {
            let byte = self.byte()?;
            let shift = index * 7;
            anyhow::ensure!(shift < 63 || byte & 0x7e == 0, "Parquet varint overflow");
            value |= u64::from(byte & 127) << shift;
            if byte & 128 == 0 {
                return Ok(value);
            }
        }
        anyhow::bail!("oversized Parquet page-header varint")
    }
    fn integer(&mut self, wire: u8) -> Result<i32> {
        anyhow::ensure!(wire == 5, "Parquet page scalar must be i32");
        let encoded = u32::try_from(self.varint(5)?).context("Parquet i32 varint overflow")?;
        Ok((encoded >> 1).cast_signed() ^ -i32::try_from(encoded & 1)?)
    }
    fn extent(&mut self, wire: u8) -> Result<usize> {
        usize::try_from(self.integer(wire)?).context("negative Parquet page extent")
    }
    fn boolean(wire: u8) -> Result<bool> {
        match wire {
            1 => Ok(true),
            2 => Ok(false),
            _ => anyhow::bail!("Parquet header bool has invalid kind"),
        }
    }
}
