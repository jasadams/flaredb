//! Typed Parquet expansion planning before the physical decoder allocates.

use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

use anyhow::{Context, Result};
use bytes::Bytes;
use datafusion::arrow::datatypes::{DataType, Schema};
#[cfg(test)]
use object_store::ObjectStore;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::basic::{Encoding, Type};
use parquet::column::page::{Page, PageReader};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::serialized_reader::SerializedPageReader;

use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerMemoryKind};
use crate::parquet_decode_lengths::{delta_string_payload, hybrid_values};
use crate::parquet_page_budget::PageAllocationHeader;

pub const DECODE_BATCH_ROWS: usize = 1024;

pub type DecodeReadHandle = Arc<DecodeReaderOwner>;

/// The actual reader's header charge follows every blocking-IO clone.
pub struct DecodeReaderOwner {
    pub reader: tokio::sync::Mutex<Box<dyn AsyncFileReader>>,
    _allocation: crate::cache_memory_pool::WorkerMemoryReservation,
}

impl DecodeReaderOwner {
    pub fn new<R: AsyncFileReader + 'static>(
        reader: R,
        pool: &Arc<SharedCacheMemoryPool>,
    ) -> Result<DecodeReadHandle> {
        let bytes = std::mem::size_of::<Self>()
            .checked_add(std::mem::size_of::<R>())
            .and_then(|bytes| bytes.checked_add(2 * std::mem::size_of::<usize>()))
            .context("configured reader owner extent overflow")?;
        let allocation = pool.try_reserve(WorkerMemoryKind::QueryScratch, bytes)?;
        Ok(Arc::new(Self {
            reader: tokio::sync::Mutex::new(Box::new(reader)),
            _allocation: allocation,
        }))
    }
}

#[derive(Clone, Debug)]
pub struct DecodeMemoryPlan {
    pub workspace: usize,
    pub batch_output: usize,
    pub batch_buffer_slots: usize,
    pub batch_header_bytes: usize,
    pub retained_output: usize,
}

#[derive(Default)]
struct ValueShape {
    payload: usize,
    batch_payload: usize,
    values: usize,
    workspace: usize,
}

struct ValueWindow {
    lengths: [usize; DECODE_BATCH_ROWS],
    position: usize,
    sum: usize,
    maximum: usize,
    total: usize,
}

impl ValueWindow {
    const fn new() -> Self {
        Self {
            lengths: [0; DECODE_BATCH_ROWS],
            position: 0,
            sum: 0,
            maximum: 0,
            total: 0,
        }
    }

    fn push(&mut self, length: usize) -> Result<()> {
        let slot = self.position % DECODE_BATCH_ROWS;
        self.sum = self
            .sum
            .checked_sub(self.lengths[slot])
            .and_then(|sum| sum.checked_add(length))
            .context("Parquet output window overflow")?;
        self.total = self
            .total
            .checked_add(length)
            .context("Parquet output payload overflow")?;
        self.lengths[slot] = length;
        self.position = self
            .position
            .checked_add(1)
            .context("Parquet value count overflow")?;
        self.maximum = self.maximum.max(self.sum);
        Ok(())
    }
}

fn add(target: &mut usize, bytes: usize) -> Result<()> {
    *target = target
        .checked_add(bytes)
        .context("Parquet decoder representation overflow")?;
    Ok(())
}

fn hybrid_levels(raw: &[u8], maximum: i16, count: usize) -> Result<usize> {
    if maximum == 0 {
        anyhow::ensure!(raw.is_empty(), "required levels have unexpected payload");
        return Ok(count);
    }
    let width = usize::try_from(16 - maximum.leading_zeros())?;
    let mut present = 0usize;
    let consumed = hybrid_values(raw, width, count, |level| {
        anyhow::ensure!(
            level <= u32::try_from(maximum)?,
            "level exceeds schema maximum"
        );
        present += usize::from(level == u32::try_from(maximum)?);
        Ok(())
    })?;
    anyhow::ensure!(
        consumed == raw.len(),
        "level stream exceeds declared value count"
    );
    Ok(present)
}

fn level_values(
    raw: &[u8],
    position: &mut usize,
    maximum: i16,
    encoding: Encoding,
    values: usize,
) -> Result<usize> {
    if maximum == 0 {
        return Ok(values);
    }
    let width = usize::try_from(16 - maximum.leading_zeros())?;
    let (data, consumed) = match encoding {
        Encoding::RLE => {
            let end = position.checked_add(4).context("level extent overflow")?;
            let length = usize::try_from(u32::from_le_bytes(
                raw.get(*position..end)
                    .context("truncated level length")?
                    .try_into()?,
            ))?;
            let end = end.checked_add(length).context("level payload overflow")?;
            (
                raw.get(*position + 4..end).context("truncated levels")?,
                end - *position,
            )
        }
        // Wire value 4 is the legacy BIT_PACKED level encoding. Existing files
        // remain readable although upstream discourages writing this encoding.
        legacy if legacy as i32 == 4 => {
            let length = values
                .checked_mul(width)
                .map(|bits| bits.div_ceil(8))
                .context("level packed extent overflow")?;
            let end = position
                .checked_add(length)
                .context("level packed extent overflow")?;
            (
                raw.get(*position..end).context("truncated packed levels")?,
                length,
            )
        }
        other => anyhow::bail!("unsupported Parquet level encoding {other:?}"),
    };
    let mut present = 0usize;
    if encoding == Encoding::RLE {
        hybrid_values(data, width, values, |level| {
            anyhow::ensure!(
                level <= u32::try_from(maximum)?,
                "level exceeds schema maximum"
            );
            present += usize::from(level == u32::try_from(maximum)?);
            Ok(())
        })?;
    } else {
        for index in 0..values {
            let mut level = 0u32;
            for bit in 0..width {
                let offset = index * width + bit;
                level |= u32::from((data[offset / 8] >> (offset % 8)) & 1) << bit;
            }
            anyhow::ensure!(
                level <= u32::try_from(maximum)?,
                "level exceeds schema maximum"
            );
            present += usize::from(level == u32::try_from(maximum)?);
        }
    }
    *position += consumed;
    Ok(present)
}

fn plain_lengths(
    raw: &[u8],
    count: usize,
    mut visit: impl FnMut(usize) -> Result<()>,
) -> Result<()> {
    let mut position = 0usize;
    for _ in 0..count {
        let end = position
            .checked_add(4)
            .context("plain length extent overflow")?;
        let length = usize::try_from(u32::from_le_bytes(
            raw.get(position..end)
                .context("truncated plain byte length")?
                .try_into()?,
        ))?;
        position = end
            .checked_add(length)
            .context("plain string extent overflow")?;
        anyhow::ensure!(position <= raw.len(), "truncated plain byte value");
        visit(length)?;
    }
    anyhow::ensure!(
        position == raw.len(),
        "plain byte values leave trailing payload"
    );
    Ok(())
}

fn encoded_payload(
    raw: &[u8],
    encoding: Encoding,
    count: usize,
    dictionary: &[usize],
    window: &mut ValueWindow,
) -> Result<()> {
    if count == 0 {
        return Ok(());
    }
    match encoding {
        Encoding::PLAIN => plain_lengths(raw, count, |length| window.push(length)),
        Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY => {
            let width = usize::from(*raw.first().context("missing dictionary bit width")?);
            hybrid_values(&raw[1..], width, count, |key| {
                window.push(
                    *dictionary
                        .get(usize::try_from(key)?)
                        .context("dictionary key outside dictionary")?,
                )
            })?;
            Ok(())
        }
        Encoding::DELTA_LENGTH_BYTE_ARRAY | Encoding::DELTA_BYTE_ARRAY => {
            delta_string_payload(
                raw,
                count,
                encoding == Encoding::DELTA_BYTE_ARRAY,
                |length| window.push(length),
            )?;
            Ok(())
        }
        other => {
            anyhow::bail!("unsupported Parquet byte-array encoding {other:?} for admitted decode")
        }
    }
}

#[cfg(test)]
fn inspect_headers(raw: &[u8], metadata: &ColumnChunkMetaData) -> Result<(usize, usize, usize)> {
    inspect_headers_from(&mut std::io::Cursor::new(raw), raw.len(), metadata)
}

#[cfg(test)]
fn inspect_headers_from(
    input: &mut (impl Read + Seek),
    length: usize,
    metadata: &ColumnChunkMetaData,
) -> Result<(usize, usize, usize)> {
    inspect_headers_with_crypto(input, length, metadata, None, None)
}

struct CryptoColumnPlan {
    context: parquet::encryption::decrypt::PageDecryptContext,
    allocation: crate::cache_memory_pool::WorkerMemoryReservation,
    allocation_bytes: usize,
    peak: usize,
}

fn encrypted_header(
    input: &mut impl Read,
    remaining: usize,
    crypto: &mut CryptoColumnPlan,
    pool: &Arc<SharedCacheMemoryPool>,
    page: usize,
    dictionary: bool,
) -> Result<PageAllocationHeader> {
    let mut prefix = [0; 4];
    anyhow::ensure!(
        remaining >= prefix.len(),
        "truncated encrypted header prefix"
    );
    input.read_exact(&mut prefix)?;
    let body = usize::try_from(u32::from_le_bytes(prefix))?;
    let wire = body
        .checked_add(4)
        .context("encrypted header extent overflow")?;
    anyhow::ensure!(
        body >= 28 && wire <= remaining,
        "invalid encrypted header extent"
    );
    let peak = wire
        .checked_mul(2)
        .context("encrypted header allocation overflow")?;
    let _header_charge = pool.try_reserve(WorkerMemoryKind::QueryScratch, peak)?;
    let mut ciphertext = vec![0; wire];
    ciphertext[..4].copy_from_slice(&prefix);
    input.read_exact(&mut ciphertext[4..])?;
    let plaintext = crypto
        .context
        .decrypt_header(&ciphertext, page, dictionary)?;
    let mut header = PageAllocationHeader::parse(&plaintext)?;
    anyhow::ensure!(
        header.header_bytes == plaintext.len(),
        "trailing encrypted header bytes"
    );
    header.header_bytes = wire;
    crypto.peak = crypto.peak.max(peak);
    Ok(header)
}

#[derive(Default)]
struct HeaderSummary {
    maximum_page: usize,
    decompressed_total: usize,
    declared_uncompressed: usize,
    dictionary_count: usize,
    seen_dictionary: bool,
    declared_values: usize,
    uncompressed_headers: usize,
    data_page: usize,
}

impl HeaderSummary {
    fn account(&mut self, header: &PageAllocationHeader) -> Result<()> {
        self.maximum_page = self.maximum_page.max(header.uncompressed_bytes);
        add(&mut self.declared_uncompressed, header.uncompressed_bytes)?;
        add(
            &mut self.decompressed_total,
            builder_peak(header.uncompressed_bytes)?,
        )?;
        add(&mut self.uncompressed_headers, header.header_bytes)?;
        match header.kind {
            crate::parquet_page_budget::PageAllocationKind::Data { num_values, .. }
            | crate::parquet_page_budget::PageAllocationKind::DataV2 { num_values, .. } => {
                add(&mut self.declared_values, num_values)?;
                self.data_page = self
                    .data_page
                    .checked_add(1)
                    .context("encrypted page ordinal overflow")?;
            }
            crate::parquet_page_budget::PageAllocationKind::Dictionary { num_values, .. } => {
                anyhow::ensure!(!self.seen_dictionary, "multiple dictionary pages in column");
                self.seen_dictionary = true;
                self.dictionary_count = num_values;
            }
        }
        Ok(())
    }

    fn finish(self, metadata: &ColumnChunkMetaData) -> Result<(usize, usize, usize)> {
        anyhow::ensure!(
            self.declared_values == usize::try_from(metadata.num_values())?,
            "page value counts differ from admitted column extent"
        );
        let physical_uncompressed = usize::try_from(metadata.uncompressed_size())
            .context("negative uncompressed column extent")?;
        anyhow::ensure!(
            self.declared_uncompressed
                .checked_add(self.uncompressed_headers)
                .context("uncompressed page extent overflow")?
                <= physical_uncompressed,
            "page decompression sizes exceed admitted footer extent"
        );
        Ok((
            self.maximum_page,
            self.decompressed_total,
            self.dictionary_count,
        ))
    }
}

fn inspect_headers_with_crypto(
    input: &mut (impl Read + Seek),
    length: usize,
    metadata: &ColumnChunkMetaData,
    mut crypto: Option<&mut CryptoColumnPlan>,
    pool: Option<&Arc<SharedCacheMemoryPool>>,
) -> Result<(usize, usize, usize)> {
    let start = input.stream_position()?;
    let mut position = 0usize;
    let mut summary = HeaderSummary::default();
    while position < length {
        let header = if let Some(crypto) = crypto.as_mut() {
            encrypted_header(
                input,
                length - position,
                crypto,
                pool.context("encrypted header requires an allocation policy")?,
                summary.data_page,
                position == 0 && metadata.dictionary_page_offset().is_some(),
            )?
        } else {
            PageAllocationHeader::parse_from(input, length - position)?
        };
        if let Some(crypto) = crypto.as_mut() {
            crypto.peak = crypto.peak.max(
                header
                    .compressed_bytes
                    .checked_mul(2)
                    .context("encrypted page allocation overflow")?,
            );
        }
        let extent = header
            .header_bytes
            .checked_add(header.compressed_bytes)
            .context("page extent overflow")?;
        position = position
            .checked_add(extent)
            .context("column page extent overflow")?;
        anyhow::ensure!(
            position <= length,
            "page extends beyond immutable column chunk"
        );
        input.seek(SeekFrom::Start(
            start
                .checked_add(u64::try_from(position)?)
                .context("page seek overflow")?,
        ))?;
        summary.account(&header)?;
    }
    summary.finish(metadata)
}

fn data_page_values<'a>(
    page: &'a Page,
    descriptor: &parquet::schema::types::ColumnDescriptor,
) -> Result<Option<(&'a [u8], usize, Encoding)>> {
    Ok(Some(match page {
        Page::DictionaryPage { .. } => return Ok(None),
        Page::DataPage {
            buf,
            num_values,
            encoding,
            def_level_encoding,
            rep_level_encoding,
            ..
        } => {
            let mut offset = 0;
            let values = usize::try_from(*num_values)?;
            level_values(
                buf,
                &mut offset,
                descriptor.max_rep_level(),
                *rep_level_encoding,
                values,
            )?;
            let present = level_values(
                buf,
                &mut offset,
                descriptor.max_def_level(),
                *def_level_encoding,
                values,
            )?;
            (&buf[offset..], present, *encoding)
        }
        Page::DataPageV2 {
            buf,
            num_values,
            num_nulls,
            encoding,
            def_levels_byte_len,
            rep_levels_byte_len,
            ..
        } => {
            let offset = usize::try_from(*def_levels_byte_len)?
                .checked_add(usize::try_from(*rep_levels_byte_len)?)
                .context("V2 level overflow")?;
            let repetitions = usize::try_from(*rep_levels_byte_len)?;
            let values = usize::try_from(*num_values)?;
            hybrid_levels(
                buf.get(..repetitions)
                    .context("V2 repetition levels beyond page")?,
                descriptor.max_rep_level(),
                values,
            )?;
            let present = hybrid_levels(
                buf.get(repetitions..offset)
                    .context("V2 definition levels beyond page")?,
                descriptor.max_def_level(),
                values,
            )?;
            anyhow::ensure!(
                present
                    == usize::try_from(
                        num_values
                            .checked_sub(*num_nulls)
                            .context("V2 null count exceeds values")?
                    )?,
                "V2 null count differs from definition levels"
            );
            (
                buf.get(offset..).context("V2 levels beyond page")?,
                usize::try_from(
                    num_values
                        .checked_sub(*num_nulls)
                        .context("V2 null count exceeds values")?,
                )?,
                *encoding,
            )
        }
    }))
}

fn inspect_column_reader<R: ChunkReader + 'static>(
    column: Arc<R>,
    metadata: &ColumnChunkMetaData,
    rows: usize,
    pool: &Arc<SharedCacheMemoryPool>,
    shape: (usize, usize, usize),
    crypto: Option<CryptoColumnPlan>,
) -> Result<ValueShape> {
    let (maximum_page, decompressed_total, dictionary_count) = shape;
    let dictionary_bytes = dictionary_count
        .checked_mul(std::mem::size_of::<usize>())
        .context("dictionary lengths allocation overflow")?;
    let _dictionary_grant = pool.try_reserve(WorkerMemoryKind::QueryScratch, dictionary_bytes)?;
    let crypto_bytes = crypto.as_ref().map_or(0, |crypto| crypto.peak);
    let crypto_context_bytes = crypto.as_ref().map_or(0, |crypto| crypto.allocation_bytes);
    let _page_grant = pool.try_reserve(
        WorkerMemoryKind::QueryScratch,
        builder_peak(maximum_page)?
            .checked_add(std::mem::size_of::<SerializedPageReader<R>>() + 512)
            .and_then(|bytes| bytes.checked_add(crypto_bytes))
            .context("page reader representation overflow")?,
    )?;
    let mut dictionary = Vec::with_capacity(dictionary_count);
    // Physical decoder dictionaries remain alive beside their decompressed page.
    // Name geometric offsets/payload or typed value slots independently of output.
    let dictionary_slots = dictionary_count
        .checked_mul(match metadata.column_type() {
            Type::BOOLEAN => std::mem::size_of::<bool>(),
            Type::INT32 | Type::FLOAT => 4,
            Type::INT64 | Type::DOUBLE => 8,
            Type::INT96 => std::mem::size_of::<parquet::data_type::Int96>(),
            Type::BYTE_ARRAY => std::mem::size_of::<i64>(),
            Type::FIXED_LEN_BYTE_ARRAY => {
                std::mem::size_of::<parquet::data_type::FixedLenByteArray>()
            }
        })
        .context("physical dictionary slots overflow")?;
    let mut dictionary_workspace = builder_peak(dictionary_slots)?;
    let mut reader = SerializedPageReader::new(column, metadata, rows, None)?;
    let _crypto_allocation = if let Some(crypto) = crypto {
        reader = reader.with_page_decrypt_context(crypto.context);
        Some(crypto.allocation)
    } else {
        None
    };
    let mut window = ValueWindow::new();
    while let Some(page) = reader.get_next_page()? {
        if let Page::DictionaryPage {
            buf,
            num_values,
            encoding,
            ..
        } = &page
        {
            if metadata.column_type() == Type::BYTE_ARRAY {
                anyhow::ensure!(
                    *encoding == Encoding::PLAIN,
                    "unsupported dictionary encoding"
                );
                let mut payload = 0usize;
                plain_lengths(buf, usize::try_from(*num_values)?, |length| {
                    dictionary.push(length);
                    add(&mut payload, length)
                })?;
                add(&mut dictionary_workspace, builder_peak(payload)?)?;
            }
            continue;
        }
        let (raw, count, encoding) =
            data_page_values(&page, metadata.column_descr())?.context("expected data page")?;
        if metadata.column_type() == Type::BYTE_ARRAY {
            encoded_payload(raw, encoding, count, &dictionary, &mut window)?;
        }
    }
    Ok(ValueShape {
        payload: window.total,
        batch_payload: window.maximum,
        values: usize::try_from(metadata.num_values()).context("negative column value count")?,
        workspace: decompressed_total
            .checked_add(dictionary_bytes)
            .and_then(|bytes| bytes.checked_add(dictionary_workspace))
            .and_then(|bytes| bytes.checked_add(crypto_bytes))
            .and_then(|bytes| bytes.checked_add(crypto_context_bytes))
            .context("column workspace overflow")?,
    })
}

fn builder_peak(bytes: usize) -> Result<usize> {
    if bytes == 0 {
        return Ok(0);
    }
    // Fund old capacity, replacement capacity, and a possible output copy.
    // This is a representation bound for geometric Vec growth, not a ratio
    // between compressed Parquet bytes and decoded Arrow payloads.
    bytes
        .max(8)
        .checked_next_power_of_two()
        .and_then(|capacity| capacity.checked_mul(3))
        .context("Arrow builder capacity overflow")
}

fn primitive_layout(data_type: &DataType, rows: usize) -> Result<Option<usize>> {
    let width = match data_type {
        DataType::Null => return Ok(Some(0)),
        DataType::Boolean => return Ok(Some(rows.div_ceil(8))),
        DataType::Int8 | DataType::UInt8 => 1,
        DataType::Int16 | DataType::UInt16 | DataType::Float16 => 2,
        DataType::Int32
        | DataType::UInt32
        | DataType::Float32
        | DataType::Date32
        | DataType::Time32(_)
        | DataType::Decimal32(_, _) => 4,
        DataType::Int64
        | DataType::UInt64
        | DataType::Float64
        | DataType::Date64
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
        | DataType::Duration(_)
        | DataType::Decimal64(_, _) => 8,
        DataType::Decimal128(_, _) => 16,
        DataType::Decimal256(_, _) => 32,
        DataType::Interval(unit) => match unit {
            datafusion::arrow::datatypes::IntervalUnit::YearMonth => 4,
            datafusion::arrow::datatypes::IntervalUnit::DayTime => 8,
            datafusion::arrow::datatypes::IntervalUnit::MonthDayNano => 16,
        },
        DataType::FixedSizeBinary(width) => usize::try_from(*width)?,
        _ => return Ok(None),
    };
    Ok(Some(
        rows.checked_mul(width)
            .context("Arrow primitive width overflow")?,
    ))
}

fn own_buffer_slots(data_type: &DataType, rows: usize) -> Result<usize> {
    let layout = datafusion::arrow::array::layout(data_type);
    layout
        .buffers
        .len()
        .checked_add(usize::from(layout.can_contain_null_mask))
        .and_then(|slots| slots.checked_add(if layout.variadic { rows } else { 0 }))
        .context("Arrow ownership slot extent overflow")
}

fn buffer_slots(data_type: &DataType, rows: usize, nested_rows: usize) -> Result<usize> {
    let children = match data_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _) => buffer_slots(field.data_type(), nested_rows, nested_rows)?,
        DataType::FixedSizeList(field, width) => buffer_slots(
            field.data_type(),
            rows.checked_mul(usize::try_from(*width)?)
                .context("fixed list ownership extent overflow")?,
            nested_rows,
        )?,
        DataType::Struct(fields) => fields.iter().try_fold(0usize, |slots, field| {
            slots
                .checked_add(buffer_slots(field.data_type(), rows, nested_rows)?)
                .context("struct ownership extent overflow")
        })?,
        DataType::Dictionary(_, value) => buffer_slots(value, nested_rows, nested_rows)?,
        _ => 0,
    };
    own_buffer_slots(data_type, rows)?
        .checked_add(children)
        .context("recursive ownership extent overflow")
}

fn array_layout(data_type: &DataType, rows: usize, nested_rows: usize) -> Result<usize> {
    let validity = rows.div_ceil(8);
    let values = if let Some(bytes) = primitive_layout(data_type, rows)? {
        bytes
    } else {
        match data_type {
            DataType::Utf8 | DataType::Binary => rows
                .checked_add(1)
                .and_then(|rows| rows.checked_mul(4))
                .context("Arrow offsets overflow")?,
            DataType::LargeUtf8 | DataType::LargeBinary => rows
                .checked_add(1)
                .and_then(|rows| rows.checked_mul(8))
                .context("Arrow offsets overflow")?,
            DataType::Utf8View | DataType::BinaryView => {
                rows.checked_mul(16).context("Arrow views overflow")?
            }
            DataType::List(field) | DataType::Map(field, _) => rows
                .checked_add(1)
                .and_then(|rows| rows.checked_mul(4))
                .context("Arrow list offsets overflow")?
                .checked_add(array_layout(field.data_type(), nested_rows, nested_rows)?)
                .context("Arrow child layout overflow")?,
            DataType::LargeList(field) => rows
                .checked_add(1)
                .and_then(|rows| rows.checked_mul(8))
                .context("Arrow list offsets overflow")?
                .checked_add(array_layout(field.data_type(), nested_rows, nested_rows)?)
                .context("Arrow child layout overflow")?,
            DataType::ListView(field) => rows
                .checked_mul(8)
                .context("Arrow list view offsets overflow")?
                .checked_add(array_layout(field.data_type(), nested_rows, nested_rows)?)
                .context("Arrow child layout overflow")?,
            DataType::LargeListView(field) => rows
                .checked_mul(16)
                .context("Arrow list view offsets overflow")?
                .checked_add(array_layout(field.data_type(), nested_rows, nested_rows)?)
                .context("Arrow child layout overflow")?,
            DataType::FixedSizeList(field, width) => array_layout(
                field.data_type(),
                rows.checked_mul(usize::try_from(*width)?)
                    .context("fixed list row extent overflow")?,
                nested_rows,
            )?,
            DataType::Struct(fields) => fields.iter().try_fold(0usize, |bytes, field| {
                bytes
                    .checked_add(array_layout(field.data_type(), rows, nested_rows)?)
                    .context("struct layout overflow")
            })?,
            DataType::Dictionary(key, value) => array_layout(key, rows, nested_rows)?
                .checked_add(array_layout(value, nested_rows, nested_rows)?)
                .context("dictionary layout overflow")?,
            DataType::Union(_, _) | DataType::RunEndEncoded(_, _) => {
                anyhow::bail!(
                    "Parquet has no admitted physical decoder for Arrow type {data_type:?}"
                )
            }
            other => anyhow::bail!("unsupported admitted Arrow decoder layout {other:?}"),
        }
    };
    let owner_headers = own_buffer_slots(data_type, rows)?
        .checked_mul(crate::cache_memory_pool::SharedCacheMemoryPool::buffer_claim_header_bytes())
        .context("canonical Arrow owner headers overflow")?;
    let headers = owner_headers
        + std::mem::size_of::<datafusion::arrow::array::ArrayData>()
        + std::mem::size_of::<datafusion::arrow::array::StringArray>()
        + 4 * std::mem::size_of::<datafusion::arrow::buffer::Buffer>()
        + 4 * std::mem::size_of::<usize>();
    builder_peak(values)?
        .checked_add(builder_peak(validity)?)
        .and_then(|bytes| bytes.checked_add(headers))
        .context("Arrow array layout overflow")
}

async fn inspect_remote_column(
    reader: &DecodeReadHandle,
    file: &object_store::ObjectMeta,
    metadata: &Arc<parquet::file::metadata::ParquetMetaData>,
    group_index: usize,
    column_index: usize,
    pool: &Arc<SharedCacheMemoryPool>,
) -> Result<ValueShape> {
    let group = metadata.row_group(group_index);
    let column = group.column(column_index);
    let (start, length) = column.byte_range();
    let end = start
        .checked_add(length)
        .context("column object extent overflow")?;
    anyhow::ensure!(
        end <= file.size,
        "Parquet column beyond verified immutable object extent"
    );
    let length = usize::try_from(length)?;
    let bridge_charge = pool.try_reserve(
        WorkerMemoryKind::QueryScratch,
        std::mem::size_of::<RangeColumn>()
            + std::mem::size_of::<PageRangeRead>()
            + 4 * std::mem::size_of::<usize>()
            + file.location.as_ref().len(),
    )?;
    let column = Arc::new(RangeColumn {
        reader: Arc::clone(reader),
        runtime: tokio::runtime::Handle::current(),
        start,
        end,
    });
    let column_metadata = Arc::clone(metadata);
    let group_rows = usize::try_from(group.num_rows())?;
    let column_pool = Arc::clone(pool);
    let mut shape = tokio::task::spawn_blocking(move || {
        let _bridge_charge = bridge_charge;
        let metadata = column_metadata.row_group(group_index).column(column_index);
        let column = Arc::new(PageRanges(column));
        let context_bytes = parquet::encryption::decrypt::PageDecryptContext::allocation_bytes(
            &column_metadata,
            group_index,
            column_index,
        )?;
        let context_charge =
            column_pool.try_reserve(WorkerMemoryKind::QueryScratch, context_bytes)?;
        let mut crypto = parquet::encryption::decrypt::PageDecryptContext::new(
            &column_metadata,
            group_index,
            column_index,
        )?
        .map(|context| CryptoColumnPlan {
            context,
            allocation: context_charge,
            allocation_bytes: context_bytes,
            peak: 0,
        });
        let mut headers = column.get_read(start)?;
        let shape = inspect_headers_with_crypto(
            &mut headers,
            length,
            metadata,
            crypto.as_mut(),
            Some(&column_pool),
        )?;
        drop(headers);
        inspect_column_reader(column, metadata, group_rows, &column_pool, shape, crypto)
    })
    .await
    .context("Parquet preflight task failed")??;
    add(
        &mut shape.workspace,
        length
            .checked_mul(2)
            .context("decoder range representations overflow")?,
    )?;
    Ok(shape)
}

struct RangeColumn {
    reader: DecodeReadHandle,
    runtime: tokio::runtime::Handle,
    start: u64,
    end: u64,
}

impl RangeColumn {
    fn read_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let end = start
            .checked_add(u64::try_from(length)?)
            .ok_or_else(|| parquet::errors::ParquetError::General("page range overflow".into()))?;
        if start < self.start || end > self.end {
            return Err(parquet::errors::ParquetError::General(
                "page range outside immutable column".into(),
            ));
        }
        self.runtime
            .block_on(async { self.reader.reader.lock().await.get_bytes(start..end).await })
    }
}

struct PageRanges(Arc<RangeColumn>);
impl Length for PageRanges {
    fn len(&self) -> u64 {
        self.0.end
    }
}
impl ChunkReader for PageRanges {
    type T = PageRangeRead;
    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        if start < self.0.start || start > self.0.end {
            return Err(parquet::errors::ParquetError::General(
                "page header outside immutable column".into(),
            ));
        }
        Ok(PageRangeRead {
            column: Arc::clone(&self.0),
            position: start,
            buffer_start: start,
            buffer: Bytes::new(),
        })
    }
    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        self.0.read_bytes(start, length)
    }
}

struct PageRangeRead {
    column: Arc<RangeColumn>,
    position: u64,
    buffer_start: u64,
    buffer: Bytes,
}
impl Read for PageRangeRead {
    fn read(&mut self, target: &mut [u8]) -> std::io::Result<usize> {
        if target.is_empty() || self.position == self.column.end {
            return Ok(0);
        }
        let buffered_end = self.buffer_start + self.buffer.len() as u64;
        if self.position < self.buffer_start || self.position >= buffered_end {
            let length = usize::try_from((self.column.end - self.position).min(64 * 1024))
                .map_err(std::io::Error::other)?;
            // Old and new range ownership coexist only during this admitted fetch.
            self.buffer = self
                .column
                .read_bytes(self.position, length)
                .map_err(std::io::Error::other)?;
            self.buffer_start = self.position;
        }
        let begin =
            usize::try_from(self.position - self.buffer_start).map_err(std::io::Error::other)?;
        let count = target.len().min(self.buffer.len() - begin);
        target[..count].copy_from_slice(&self.buffer[begin..begin + count]);
        self.position += count as u64;
        Ok(count)
    }
}
impl Seek for PageRangeRead {
    fn seek(&mut self, from: SeekFrom) -> std::io::Result<u64> {
        let position = match from {
            SeekFrom::Start(position) => position,
            SeekFrom::Current(delta) => self
                .position
                .checked_add_signed(delta)
                .ok_or_else(|| std::io::Error::other("page seek overflow"))?,
            SeekFrom::End(delta) => self
                .column
                .end
                .checked_add_signed(delta)
                .ok_or_else(|| std::io::Error::other("page seek overflow"))?,
        };
        if position < self.column.start || position > self.column.end {
            return Err(std::io::Error::other(
                "page seek outside verified immutable column",
            ));
        }
        self.position = position;
        Ok(position)
    }
}

#[derive(Default)]
struct DecodeTotals {
    workspace: usize,
    payload: usize,
    batch_payload: usize,
    physical_values: usize,
    maximum_group_values: usize,
    maximum_group_payload: usize,
}

impl DecodeTotals {
    fn account(&mut self, shape: &ValueShape, delta_lengths: bool) -> Result<()> {
        add(&mut self.workspace, shape.workspace)?;
        // Definition/repetition levels are decoded into separate i16
        // vectors while the immutable compressed and page buffers live.
        add(
            &mut self.workspace,
            builder_peak(
                shape
                    .values
                    .checked_mul(4)
                    .context("decoded level vectors overflow")?,
            )?,
        )?;
        if delta_lengths {
            // Prefix and suffix length decoders own separate i32 vectors.
            let lengths = builder_peak(
                shape
                    .values
                    .checked_mul(std::mem::size_of::<i32>())
                    .context("delta length vectors overflow")?,
            )?;
            add(
                &mut self.workspace,
                lengths
                    .checked_mul(2)
                    .context("delta prefix/suffix vectors overflow")?,
            )?;
        }
        add(&mut self.physical_values, shape.values)?;
        add(&mut self.payload, shape.payload)?;
        add(&mut self.batch_payload, shape.batch_payload)?;
        Ok(())
    }
    fn account_group(&mut self, group: &Self) -> Result<()> {
        self.workspace = self.workspace.max(group.workspace);
        self.batch_payload = self.batch_payload.max(group.batch_payload);
        self.maximum_group_values = self.maximum_group_values.max(group.physical_values);
        self.maximum_group_payload = self.maximum_group_payload.max(group.payload);
        add(&mut self.physical_values, group.physical_values)?;
        add(&mut self.payload, group.payload)
    }

    fn plan(self, schema: &Schema, rows: usize) -> Result<DecodeMemoryPlan> {
        let Self {
            workspace,
            payload,
            batch_payload,
            physical_values,
            maximum_group_values,
            maximum_group_payload,
        } = self;
        let nested_rows = rows.max(physical_values);
        let flat = schema
            .fields()
            .iter()
            .all(|field| !field.data_type().is_nested());
        let batch_rows = rows.min(DECODE_BATCH_ROWS);
        let retained_layout = schema.fields().iter().try_fold(0usize, |bytes, field| {
            bytes
                .checked_add(array_layout(field.data_type(), rows, nested_rows)?)
                .context("retained decoded layout overflow")
        })?;
        let batch_layout = schema.fields().iter().try_fold(0usize, |bytes, field| {
            bytes
                .checked_add(array_layout(
                    field.data_type(),
                    batch_rows,
                    if flat {
                        batch_rows
                    } else {
                        batch_rows.max(maximum_group_values)
                    },
                )?)
                .context("batch decoded layout overflow")
        })?;
        let batch_buffer_slots = schema.fields().iter().try_fold(0usize, |slots, field| {
            slots
                .checked_add(buffer_slots(
                    field.data_type(),
                    batch_rows,
                    if flat {
                        batch_rows
                    } else {
                        batch_rows.max(maximum_group_values)
                    },
                )?)
                .context("batch ownership slot extent overflow")
        })?;
        let retained_output = retained_layout
            .checked_add(builder_peak(payload)?)
            .context("retained decode bytes overflow")?;
        let batch_output = batch_layout
            .checked_add(builder_peak(if flat {
                batch_payload
            } else {
                maximum_group_payload
            })?)
            .context("batch decode bytes overflow")?;
        // UTF8-view output can retain decompressed page/dictionary backing. Include
        // that exact declared representation in the per-output owner reservation.
        let batch_output = batch_output
            .checked_add(workspace)
            .context("view backing owner overflow")?;
        let batch_header_bytes = SharedCacheMemoryPool::projected_batch_claim_header_bytes(
            schema,
            batch_rows,
            if flat {
                batch_rows
            } else {
                batch_rows.max(maximum_group_values)
            },
        )?;
        Ok(DecodeMemoryPlan {
            batch_header_bytes,
            workspace: workspace
                .checked_add(batch_output)
                .context("decoder workspace/output transition overflow")?,
            batch_output,
            batch_buffer_slots: batch_buffer_slots
                .checked_mul(2)
                .context("decoded alias slot extent overflow")?,
            retained_output,
        })
    }
}

#[cfg(test)]
pub async fn inspect_file(
    store: &Arc<dyn ObjectStore>,
    file: &object_store::ObjectMeta,
    schema: &Schema,
    authority: &str,
    cache: Option<&Arc<crate::parquet_metadata_cache::ParquetMetadataCache>>,
    pool: &Arc<SharedCacheMemoryPool>,
) -> Result<DecodeMemoryPlan> {
    let metadata = if let Some(cache) = cache {
        cache
            .get_or_load_versioned(store, file, authority, None)
            .await?
    } else {
        let mut reader = crate::parquet_object_reader::ObjectStoreParquetReader::new(
            Arc::clone(store),
            file.location.clone(),
        )
        .with_file_size(file.size)
        .with_memory(Some(Arc::clone(pool)));
        reader.get_metadata(None).await?
    };
    inspect_metadata(store, file, schema, &metadata, pool).await
}

/// Plan physical decoding from metadata obtained with the actual reader options.
///
/// # Errors
/// Returns an error before decoding when page shapes or required capacity are invalid.
#[cfg(test)]
pub async fn inspect_metadata(
    store: &Arc<dyn ObjectStore>,
    file: &object_store::ObjectMeta,
    schema: &Schema,
    metadata: &Arc<parquet::file::metadata::ParquetMetaData>,
    pool: &Arc<SharedCacheMemoryPool>,
) -> Result<DecodeMemoryPlan> {
    let reader = DecodeReaderOwner::new(
        crate::parquet_object_reader::ObjectStoreParquetReader::new(
            Arc::clone(store),
            file.location.clone(),
        )
        .with_file_size(file.size)
        .with_memory(Some(Arc::clone(pool))),
        pool,
    )?;
    inspect_metadata_with_reader(file, schema, schema, metadata, &reader, pool).await
}

/// Inspect pages through the same configured reader that decoded the metadata.
///
/// # Errors
/// Returns malformed-page, configured-IO, or preallocation admission errors.
pub async fn inspect_metadata_with_reader(
    file: &object_store::ObjectMeta,
    schema: &Schema,
    output_schema: &Schema,
    metadata: &Arc<parquet::file::metadata::ParquetMetaData>,
    reader: &DecodeReadHandle,
    pool: &Arc<SharedCacheMemoryPool>,
) -> Result<DecodeMemoryPlan> {
    let rows = usize::try_from(metadata.file_metadata().num_rows())
        .context("negative Parquet row count")?;
    let mut totals = DecodeTotals::default();
    for (group_index, group) in metadata.row_groups().iter().enumerate() {
        let mut group_totals = DecodeTotals::default();
        for (column_index, column) in group.columns().iter().enumerate() {
            let root = column
                .column_descr()
                .path()
                .parts()
                .first()
                .context("physical column has empty path")?;
            if schema.field_with_name(root).is_err() {
                continue;
            }
            let shape =
                inspect_remote_column(reader, file, metadata, group_index, column_index, pool)
                    .await?;
            let delta_lengths = column.encodings().any(|encoding| {
                matches!(
                    encoding,
                    Encoding::DELTA_LENGTH_BYTE_ARRAY | Encoding::DELTA_BYTE_ARRAY
                )
            });
            group_totals.account(&shape, delta_lengths)?;
        }
        totals.account_group(&group_totals)?;
    }
    totals.plan(output_schema, rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, StringArray};
    use datafusion::arrow::datatypes::Field;
    use datafusion::arrow::record_batch::RecordBatch;
    use object_store::ObjectStoreExt as _;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;

    struct EmptyReader;

    impl AsyncFileReader for EmptyReader {
        fn get_bytes(
            &mut self,
            _range: std::ops::Range<u64>,
        ) -> futures::future::BoxFuture<'_, parquet::errors::Result<Bytes>> {
            Box::pin(async { Ok(Bytes::new()) })
        }
        fn get_metadata<'a>(
            &'a mut self,
            _options: Option<&'a parquet::arrow::arrow_reader::ArrowReaderOptions>,
        ) -> futures::future::BoxFuture<
            'a,
            parquet::errors::Result<Arc<parquet::file::metadata::ParquetMetaData>>,
        > {
            Box::pin(async {
                Err(parquet::errors::ParquetError::General(
                    "empty reader".into(),
                ))
            })
        }
    }

    #[tokio::test]
    async fn detached_blocking_reader_keeps_its_header_charge_after_cancellation() {
        let pool = Arc::new(SharedCacheMemoryPool::new(1 << 20));
        let reader = DecodeReaderOwner::new(EmptyReader, &pool).unwrap();
        let bytes = reader._allocation.size();
        let weak = Arc::downgrade(&reader);
        let (started_send, started) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let (done_send, done) = tokio::sync::oneshot::channel();
        let awaiter = tokio::spawn(async move {
            tokio::task::spawn_blocking(move || {
                let _ = started_send.send(());
                wait.recv().unwrap();
                drop(reader);
                let _ = done_send.send(());
            })
            .await
            .unwrap();
        });
        started.await.unwrap();
        awaiter.abort();
        assert!(awaiter.await.unwrap_err().is_cancelled());
        assert!(weak.upgrade().is_some());
        assert_eq!(pool.snapshot().query_bytes, bytes);
        release.send(()).unwrap();
        done.await.unwrap();
        assert!(weak.upgrade().is_none());
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[tokio::test]
    async fn repeated_dictionary_values_are_expanded_before_decode_admission() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Utf8,
            true,
        )]));
        let value = "wide-λ".repeat(200);
        let values = StringArray::from_iter(
            (0..3000).map(|index| (index % 5 != 0).then_some(value.as_str())),
        );
        let batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(values) as ArrayRef]).unwrap();
        let mut raw = Vec::new();
        let properties = WriterProperties::builder()
            .set_dictionary_enabled(true)
            .build();
        let mut writer =
            ArrowWriter::try_new(&mut raw, Arc::clone(&schema), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let physical_bytes = raw.len();
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let path = object_store::path::Path::from("dictionary.parquet");
        store.put(&path, Bytes::from(raw).into()).await.unwrap();
        let metadata = store.head(&path).await.unwrap();
        let pool = Arc::new(SharedCacheMemoryPool::new(64 * 1024 * 1024));
        let plan = inspect_file(&store, &metadata, &schema, "memory://", None, &pool)
            .await
            .unwrap();
        assert!(plan.retained_output >= 2400 * value.len());
        assert!(plan.batch_output >= DECODE_BATCH_ROWS * value.len());
        assert!(plan.retained_output > physical_bytes);
        assert_eq!(pool.snapshot().query_bytes, 0);
    }

    #[tokio::test]
    async fn historical_row_groups_reuse_workspace_instead_of_funding_whole_file() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Utf8,
            false,
        )]));
        let properties = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_compression(parquet::basic::Compression::UNCOMPRESSED)
            .set_max_row_group_row_count(Some(8))
            .build();
        let mut raw = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut raw, Arc::clone(&schema), Some(properties)).unwrap();
        for group in 0..64 {
            let value = format!("group-{group}-{}", "λ".repeat(1024));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(StringArray::from_iter_values(
                    std::iter::repeat_n(value.as_str(), 8),
                ))],
            )
            .unwrap();
            writer.write(&batch).unwrap();
        }
        writer.close().unwrap();
        let file_bytes = raw.len();
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let path = object_store::path::Path::from("history.parquet");
        store.put(&path, Bytes::from(raw).into()).await.unwrap();
        let metadata = store.head(&path).await.unwrap();
        let quota = 1024 * 1024;
        assert!(file_bytes > quota);
        let pool = Arc::new(SharedCacheMemoryPool::with_policy(quota, 0, 0).unwrap());
        let plan = inspect_file(&store, &metadata, &schema, "memory://", None, &pool)
            .await
            .unwrap();
        assert!(plan.workspace + plan.batch_output < quota);
        assert!(
            plan.retained_output > quota,
            "optional whole-file retention remains bounded separately"
        );
        assert_eq!(pool.snapshot().query_bytes, 0);
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::physical_plan::{
            FileScanConfigBuilder, FileSource, ParquetSource,
        };
        use datafusion::datasource::source::DataSourceExec;
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::physical_plan::ExecutionPlan as _;
        use futures::TryStreamExt as _;
        let cache = crate::column_cache::DecodedColumnCache::with_memory_pool(
            0,
            Arc::clone(&pool),
            std::num::NonZeroUsize::MIN,
        );
        let source: Arc<dyn FileSource> =
            Arc::new(crate::cached_parquet_source::CachedParquetSource::new(
                Arc::new(ParquetSource::new(schema)),
                cache,
                "memory://".into(),
            ));
        let store_url = ObjectStoreUrl::parse("memory://").unwrap();
        let config = FileScanConfigBuilder::new(store_url.clone(), source)
            .with_file(PartitionedFile::new(path.to_string(), metadata.size))
            .build();
        let context = datafusion::prelude::SessionContext::new();
        context
            .runtime_env()
            .register_object_store(store_url.as_ref(), store);
        let execution = DataSourceExec::from_data_source(config);
        let mut stream = execution.execute(0, context.task_ctx()).unwrap();
        let mut rows = 0;
        while let Some(batch) = stream.try_next().await.unwrap() {
            rows += batch.num_rows();
            // Streaming consumers release each result rather than pinning the whole file.
            drop(batch);
        }
        assert_eq!(rows, 64 * 8);
        drop(stream);
        assert_eq!(pool.snapshot().query_bytes, 0);
        assert_eq!(pool.snapshot().cache_bytes, 0);
        assert!(pool.snapshot().peak_bytes <= quota);
    }

    #[test]
    fn empty_dictionary_cannot_hide_a_second_dictionary_page() {
        let schema = parquet::schema::parser::parse_message_type(
            "message test { REQUIRED BYTE_ARRAY payload; }",
        )
        .unwrap();
        let descriptor = parquet::schema::types::SchemaDescriptor::new(Arc::new(schema));
        let metadata = ColumnChunkMetaData::builder(descriptor.column(0))
            .build()
            .unwrap();
        let dictionary = [0x15, 4, 0x15, 0, 0x15, 0, 0x4c, 0x15, 0, 0x15, 0, 0, 0];
        let raw = [dictionary, dictionary].concat();
        let error = inspect_headers(&raw, &metadata).unwrap_err();
        assert!(error.to_string().contains("multiple dictionary pages"));
    }

    #[test]
    fn unused_dictionary_payload_still_funds_the_physical_dictionary_copy() {
        fn integer(output: &mut Vec<u8>, value: usize) {
            let mut encoded = u64::try_from(value).unwrap() * 2;
            while encoded >= 128 {
                output.push(u8::try_from(encoded & 127).unwrap() | 128);
                encoded >>= 7;
            }
            output.push(u8::try_from(encoded).unwrap());
        }
        let large = 1024 * 1024;
        let mut dictionary = vec![0, 0, 0, 0];
        dictionary.extend_from_slice(&u32::try_from(large).unwrap().to_le_bytes());
        dictionary.resize(dictionary.len() + large, b'x');
        let mut raw = vec![0x15, 4, 0x15];
        integer(&mut raw, dictionary.len());
        raw.push(0x15);
        integer(&mut raw, dictionary.len());
        raw.extend_from_slice(&[0x4c, 0x15, 4, 0x15, 0, 0, 0]);
        raw.extend_from_slice(&dictionary);
        let data_offset = raw.len();
        // One required RLE dictionary value references only the empty entry.
        raw.extend_from_slice(&[
            0x15, 0, 0x15, 6, 0x15, 6, 0x2c, 0x15, 2, 0x15, 16, 0x15, 6, 0x15, 6, 0, 0, 1, 2, 0,
        ]);
        let schema = parquet::schema::parser::parse_message_type(
            "message test { REQUIRED BYTE_ARRAY payload; }",
        )
        .unwrap();
        let descriptor = parquet::schema::types::SchemaDescriptor::new(Arc::new(schema));
        let metadata = ColumnChunkMetaData::builder(descriptor.column(0))
            .set_num_values(1)
            .set_compression(parquet::basic::Compression::UNCOMPRESSED)
            .set_dictionary_page_offset(Some(0))
            .set_data_page_offset(i64::try_from(data_offset).unwrap())
            .set_total_compressed_size(i64::try_from(raw.len()).unwrap())
            .set_total_uncompressed_size(i64::try_from(raw.len()).unwrap())
            .build()
            .unwrap();
        let header_shape = inspect_headers(&raw, &metadata).unwrap();
        let pool = Arc::new(SharedCacheMemoryPool::new(64 * 1024 * 1024));
        let shape = inspect_column_reader(
            Arc::new(Bytes::from(raw)),
            &metadata,
            1,
            &pool,
            header_shape,
            None,
        )
        .unwrap();
        assert_eq!(shape.payload, 0);
        assert_eq!(shape.batch_payload, 0);
        assert!(
            shape.workspace
                >= builder_peak(dictionary.len()).unwrap() + builder_peak(large).unwrap()
        );
        assert_eq!(pool.snapshot().query_bytes, 0);
    }

    #[test]
    fn dictionary_frequency_plan_does_not_multiply_by_largest_unused_value() {
        let mut window = ValueWindow::new();
        // Three visible keys select only the two short entries. Padding keys
        // selecting the huge entry must not cause a false oversized record.
        encoded_payload(
            &[2, 3, 0b1110_0100, 0b1110_0100],
            Encoding::RLE_DICTIONARY,
            2,
            &[1, 2, 1 << 20, 1 << 20],
            &mut window,
        )
        .unwrap();
        assert_eq!(window.total, 3);
    }
}
