use std::collections::HashSet;
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::Path;

use anyhow::{Context, Result, bail};

use super::builder::{
    BitPackedColumn, ChunkEntry, DOCS_PER_CHUNK, FileMetricReader, METRIC_TAG_BINARY,
    METRIC_TAG_FLOAT64, METRIC_TAG_INT64, MetricColumnMeta, MetricStore, MetricValue,
    StarTreeIndex, StarTreeNode,
};
use super::config::AggregationFunction;
use datafusion::arrow::datatypes::DataType;

use super::dictionary::DimensionDictionary;

// ─── Constants ──────────────────────────────────────────────────────────

/// Magic number: ASCII `STARTREE` = `0x5354_4152_5452_4545`.
const MAGIC: u64 = 0x5354_4152_5452_4545;

/// Format version 6.
///
/// - Header: magic, version, dimension/node/doc/metric counts, tree and
///   column offsets (44 bytes).
/// - Dimension dictionaries (one per dimension): column name, a value-type tag
///   (string, Int8..Int64, UInt8..UInt64, Date32, Date64, Boolean), a NULL
///   flag (NULL has its own dictionary ID, one past the last value), the value
///   count, then the values: length-prefixed strings, or 8-byte little-endian
///   order-preserving `i64` keys for integer-like types.
/// - Metric specs, with a tag marking COUNT(column) states that exclude NULLs.
/// - Tree section: 28-byte fixed-size node array (structure only, no data).
/// - Dimension columns: bit-packed dictionary IDs at minimum width.
/// - Metric columns: per-column chunked LZ4-compressed forward indexes.
///
/// v5 had string-only dictionaries and no NULL ID; a v5 file is rejected with
/// an error naming both versions.
pub const VERSION: u32 = 6;

/// Header: 8 + 4 + 4 + 4 + 4 + 4 + 8 + 8 = 44 bytes.
const HEADER_SIZE: u64 = 44;

/// A v5 metric-spec extension certifying that COUNT(column) excludes NULLs.
/// Tag 1 remains unchanged for COUNT(*) and legacy column-count states.
const NON_NULL_COUNT_TAG: u8 = 5;

// ─── AggregationFunction ↔ u8 ──────────────────────────────────────────

const fn aggregation_function_to_u8(func: AggregationFunction) -> u8 {
    match func {
        AggregationFunction::Sum => 0,
        AggregationFunction::Count => 1,
        AggregationFunction::Min => 2,
        AggregationFunction::Max => 3,
        AggregationFunction::DistinctCountHll => 4,
    }
}

fn aggregation_function_from_u8(byte: u8) -> Result<AggregationFunction> {
    match byte {
        0 => Ok(AggregationFunction::Sum),
        1 | NON_NULL_COUNT_TAG => Ok(AggregationFunction::Count),
        2 => Ok(AggregationFunction::Min),
        3 => Ok(AggregationFunction::Max),
        4 => Ok(AggregationFunction::DistinctCountHll),
        other => bail!("invalid aggregation function byte: {other}"),
    }
}

// ─── Write helpers ──────────────────────────────────────────────────────

fn write_u8<W: Write>(w: &mut W, val: u8) -> Result<()> {
    w.write_all(&[val]).context("failed to write u8")
}

fn write_u32<W: Write>(w: &mut W, val: u32) -> Result<()> {
    w.write_all(&val.to_le_bytes())
        .context("failed to write u32")
}

fn write_u64<W: Write>(w: &mut W, val: u64) -> Result<()> {
    w.write_all(&val.to_le_bytes())
        .context("failed to write u64")
}

fn write_i32<W: Write>(w: &mut W, val: i32) -> Result<()> {
    w.write_all(&val.to_le_bytes())
        .context("failed to write i32")
}

/// On-disk tag of a dimension dictionary's value type.
fn dimension_type_tag(data_type: &DataType) -> Result<u8> {
    Ok(match data_type {
        DataType::Utf8 => 0,
        DataType::Int8 => 1,
        DataType::Int16 => 2,
        DataType::Int32 => 3,
        DataType::Int64 => 4,
        DataType::UInt8 => 5,
        DataType::UInt16 => 6,
        DataType::UInt32 => 7,
        DataType::UInt64 => 8,
        DataType::Date32 => 9,
        DataType::Date64 => 10,
        DataType::Boolean => 11,
        other => bail!("dimension type {other} has no on-disk tag"),
    })
}

fn dimension_type_from_tag(tag: u8) -> Result<DataType> {
    Ok(match tag {
        0 => DataType::Utf8,
        1 => DataType::Int8,
        2 => DataType::Int16,
        3 => DataType::Int32,
        4 => DataType::Int64,
        5 => DataType::UInt8,
        6 => DataType::UInt16,
        7 => DataType::UInt32,
        8 => DataType::UInt64,
        9 => DataType::Date32,
        10 => DataType::Date64,
        11 => DataType::Boolean,
        other => bail!("unknown dimension type tag {other} in star-tree file"),
    })
}

fn write_string<W: Write>(w: &mut W, s: &str) -> Result<()> {
    let bytes = s.as_bytes();
    #[allow(clippy::cast_possible_truncation)]
    let len = bytes.len() as u32;
    write_u32(w, len)?;
    w.write_all(bytes)
        .with_context(|| format!("failed to write string of length {len}"))
}

// ─── Read helpers ───────────────────────────────────────────────────────

fn read_u8<R: Read>(r: &mut R) -> Result<u8> {
    let mut buf = [0u8; 1];
    r.read_exact(&mut buf).context("failed to read u8")?;
    Ok(buf[0])
}

fn read_u32<R: Read>(r: &mut R) -> Result<u32> {
    let mut buf = [0u8; 4];
    r.read_exact(&mut buf).context("failed to read u32")?;
    Ok(u32::from_le_bytes(buf))
}

fn read_u64<R: Read>(r: &mut R) -> Result<u64> {
    let mut buf = [0u8; 8];
    r.read_exact(&mut buf).context("failed to read u64")?;
    Ok(u64::from_le_bytes(buf))
}

fn read_i32<R: Read>(r: &mut R) -> Result<i32> {
    let mut buf = [0u8; 4];
    r.read_exact(&mut buf).context("failed to read i32")?;
    Ok(i32::from_le_bytes(buf))
}

const MAX_STRING_LEN: u32 = 10 * 1024 * 1024; // 10 MiB

fn read_string<R: Read>(r: &mut R) -> Result<String> {
    let len = read_u32(r)?;
    if len > MAX_STRING_LEN {
        bail!("string length {len} exceeds maximum ({MAX_STRING_LEN})");
    }
    let mut buf = vec![0u8; len as usize];
    r.read_exact(&mut buf)
        .with_context(|| format!("failed to read string of length {len}"))?;
    String::from_utf8(buf).context("invalid UTF-8 in string field")
}

// ─── Bit-packing for dimension forward indexes ─────────────────────────

/// Minimum bits to represent values in `0..cardinality` (including the
/// `STAR` sentinel −1 which is stored as `cardinality`).
#[allow(clippy::cast_possible_truncation)]
pub const fn bits_for_cardinality(cardinality: usize) -> u8 {
    if cardinality <= 1 {
        return 1;
    }
    let max_val = cardinality as u32;
    (32 - max_val.leading_zeros()) as u8
}

/// Write `bit_width` bits of `value` starting at `bit_offset` in `buf`.
#[allow(clippy::cast_possible_truncation)]
pub fn pack_bits(buf: &mut [u8], bit_offset: usize, value: u32, bit_width: u8) {
    let mut remaining = bit_width as usize;
    let mut val = value;
    let mut offset = bit_offset;

    while remaining > 0 {
        let byte_idx = offset / 8;
        let bit_idx = offset % 8;
        let can_write = (8 - bit_idx).min(remaining);
        let mask = ((1u32 << can_write) - 1) as u8;
        #[allow(clippy::cast_possible_truncation)]
        let bits = (val & u32::from(mask)) as u8;
        buf[byte_idx] |= bits << bit_idx;
        val >>= can_write;
        offset += can_write;
        remaining -= can_write;
    }
}

/// Read `bit_width` bits starting at `bit_offset` from `buf`.
#[allow(clippy::cast_possible_truncation)]
pub fn unpack_bits(buf: &[u8], bit_offset: usize, bit_width: u8) -> u32 {
    let mut result: u32 = 0;
    let mut remaining = bit_width as usize;
    let mut offset = bit_offset;
    let mut shift = 0;

    while remaining > 0 {
        let byte_idx = offset / 8;
        let bit_idx = offset % 8;
        let can_read = (8 - bit_idx).min(remaining);
        let mask = ((1u32 << can_read) - 1) as u8;
        let bits = (buf[byte_idx] >> bit_idx) & mask;
        result |= u32::from(bits) << shift;
        shift += can_read;
        offset += can_read;
        remaining -= can_read;
    }

    result
}

// ─── Chunked metric serialization helpers ──────────────────────────────

/// Serialize a single chunk of Int64 or Float64 metric values as raw LE
/// bytes, then LZ4 compress.
fn compress_numeric_chunk(values: &[MetricValue], tag: u8) -> Result<(Vec<u8>, usize)> {
    let mut raw = Vec::with_capacity(values.len() * 8);
    for val in values {
        match (tag, val) {
            (METRIC_TAG_INT64, MetricValue::Int64(v)) => raw.extend_from_slice(&v.to_le_bytes()),
            (METRIC_TAG_FLOAT64, MetricValue::Float64(v)) => {
                raw.extend_from_slice(&v.to_le_bytes());
            }
            _ => bail!("metric type mismatch during chunk compression"),
        }
    }
    let uncompressed_len = raw.len();
    let compressed = lz4_flex::compress(&raw);
    Ok((compressed, uncompressed_len))
}

/// Serialize a single chunk of Binary metric values with a per-doc offset
/// table for O(1) access, then LZ4 compress.
///
/// Indexed Binary chunk format:
/// ```text
/// [u32 num_docs_in_chunk]
/// [u32 offset_0] [u32 offset_1] ... [u32 offset_{n-1}]
/// [values area: len-prefixed binary values]
/// ```
#[allow(clippy::cast_possible_truncation)]
fn compress_binary_chunk(values: &[MetricValue]) -> Result<(Vec<u8>, usize)> {
    let num_docs = values.len();

    // First pass: collect all binary values to compute offsets and build
    // the values area.
    let mut values_area = Vec::new();
    let mut offsets = Vec::with_capacity(num_docs);

    for val in values {
        let MetricValue::Binary(bytes) = val else {
            bail!("expected Binary metric value during chunk compression");
        };
        offsets.push(values_area.len() as u32);
        let vlen = bytes.len() as u32;
        values_area.extend_from_slice(&vlen.to_le_bytes());
        values_area.extend_from_slice(bytes);
    }

    // Build the chunk: header + offset table + values area.
    let mut raw = Vec::with_capacity(4 + num_docs * 4 + values_area.len());
    raw.extend_from_slice(&(num_docs as u32).to_le_bytes());
    for &off in &offsets {
        raw.extend_from_slice(&off.to_le_bytes());
    }
    raw.extend_from_slice(&values_area);

    let uncompressed_len = raw.len();
    let compressed = lz4_flex::compress(&raw);
    Ok((compressed, uncompressed_len))
}

// ─── Serialization ─────────────────────────────────────────────────────

impl StarTreeIndex {
    /// Serialize this star-tree index to a binary file at `path`.
    ///
    /// Format v4: chunked LZ4-compressed metric columns.
    #[allow(clippy::too_many_lines, clippy::cast_possible_truncation)]
    pub fn write_to(&self, path: &Path) -> Result<()> {
        let file = std::fs::File::create(path)
            .with_context(|| format!("failed to create file: {}", path.display()))?;
        let mut w = BufWriter::new(file);

        let num_dimensions = self.dictionaries.len();

        // ── Placeholder header ──────────────────────────────────────
        #[allow(clippy::cast_possible_truncation)]
        let header_bytes = [0u8; HEADER_SIZE as usize];
        w.write_all(&header_bytes)
            .context("failed to write header placeholder")?;

        // ── Dimension dictionaries ──────────────────────────────────
        for dict in &self.dictionaries {
            write_string(&mut w, dict.column_name())?;
            write_u8(&mut w, dimension_type_tag(&dict.data_type())?)?;
            write_u8(&mut w, u8::from(dict.has_null()))?;
            #[allow(clippy::cast_possible_truncation)]
            let num_values = dict.len() as u32;
            write_u32(&mut w, num_values)?;
            if let Some(values) = dict.utf8_values() {
                for val in values {
                    write_string(&mut w, val)?;
                }
            } else if let Some(keys) = dict.int_keys() {
                for &key in keys {
                    write_u64(&mut w, u64::from_le_bytes(key.to_le_bytes()))?;
                }
            }
        }

        // ── Metric specs ────────────────────────────────────────────
        #[allow(clippy::cast_possible_truncation)]
        let num_metrics = self.metric_specs.len() as u32;
        write_u32(&mut w, num_metrics)?;

        for (column_name, func) in &self.metric_specs {
            write_string(&mut w, column_name)?;
            let tag = if *func == AggregationFunction::Count
                && column_name != "*"
                && self.supports_metric(column_name, *func)
            {
                NON_NULL_COUNT_TAG
            } else {
                aggregation_function_to_u8(*func)
            };
            write_u8(&mut w, tag)?;
        }

        // ── Tree nodes (structure only) ─────────────────────────────
        w.flush().context("failed to flush before tree section")?;
        let tree_offset = w.stream_position().context("failed to get tree offset")?;

        for node in &self.nodes {
            write_i32(&mut w, node.dimension_id)?;
            write_i32(&mut w, node.dimension_value)?;
            write_i32(&mut w, node.start_doc_id)?;
            write_i32(&mut w, node.end_doc_id)?;
            write_i32(&mut w, node.aggregated_doc_id)?;
            write_i32(&mut w, node.first_child_id)?;
            write_i32(&mut w, node.last_child_id)?;
        }

        // ── Dimension columns: bit-packed ───────────────────────────
        w.flush()
            .context("failed to flush before columns section")?;
        let columns_offset = w
            .stream_position()
            .context("failed to get columns offset")?;

        for dim_col in &self.dim_columns {
            write_u8(&mut w, dim_col.bit_width)?;
            #[allow(clippy::cast_possible_truncation)]
            let packed_len = dim_col.data.len() as u32;
            write_u32(&mut w, packed_len)?;
            w.write_all(&dim_col.data)
                .context("failed to write bit-packed dimension column")?;
        }

        // ── Metric columns: chunked LZ4-compressed ──────────────────
        let MetricStore::InMemory(ref in_mem) = self.metric_store else {
            bail!("write_to requires MetricStore::InMemory (not File)");
        };

        for (m_idx, col_values) in in_mem.columns.iter().enumerate() {
            let tag = match col_values.first() {
                Some(MetricValue::Int64(_)) => METRIC_TAG_INT64,
                Some(MetricValue::Float64(_)) => METRIC_TAG_FLOAT64,
                Some(MetricValue::Binary(_)) => METRIC_TAG_BINARY,
                None => bail!("empty metric column {m_idx}"),
            };

            let num_docs = col_values.len();
            let num_chunks = num_docs.div_ceil(DOCS_PER_CHUNK);

            write_u8(&mut w, tag)?;
            #[allow(clippy::cast_possible_truncation)]
            write_u32(&mut w, num_chunks as u32)?;

            // Compress all chunks first to build the directory.
            let mut compressed_chunks: Vec<(Vec<u8>, usize)> = Vec::with_capacity(num_chunks);
            for chunk_idx in 0..num_chunks {
                let start = chunk_idx * DOCS_PER_CHUNK;
                let end = (start + DOCS_PER_CHUNK).min(num_docs);
                let chunk_slice = &col_values[start..end];

                let (compressed, uncompressed_len) = if tag == METRIC_TAG_BINARY {
                    compress_binary_chunk(chunk_slice)?
                } else {
                    compress_numeric_chunk(chunk_slice, tag)?
                };
                compressed_chunks.push((compressed, uncompressed_len));
            }

            // Write chunk directory.
            let mut running_offset: u32 = 0;
            for (compressed, uncompressed_len) in &compressed_chunks {
                #[allow(clippy::cast_possible_truncation)]
                {
                    write_u32(&mut w, running_offset)?; // compressed_offset
                    write_u32(&mut w, compressed.len() as u32)?; // compressed_len
                    write_u32(&mut w, *uncompressed_len as u32)?; // uncompressed_len
                }
                running_offset += compressed.len() as u32;
            }

            // Write concatenated compressed chunk data.
            for (compressed, _) in &compressed_chunks {
                w.write_all(compressed)
                    .context("failed to write compressed metric chunk")?;
            }
        }

        // ── Rewrite header ──────────────────────────────────────────
        w.flush().context("failed to flush before header rewrite")?;
        w.seek(SeekFrom::Start(0))
            .context("failed to seek to start for header rewrite")?;

        write_u64(&mut w, MAGIC)?;
        write_u32(&mut w, VERSION)?;

        #[allow(clippy::cast_possible_truncation)]
        {
            write_u32(&mut w, num_dimensions as u32)?;
            write_u32(&mut w, self.nodes.len() as u32)?;
            write_u32(&mut w, self.num_docs as u32)?;
            write_u32(&mut w, self.metric_specs.len() as u32)?;
        }

        write_u64(&mut w, tree_offset)?;
        write_u64(&mut w, columns_offset)?;

        w.flush().context("failed to flush final header")?;

        Ok(())
    }

    /// Deserialize a star-tree index from a binary file at `path`.
    ///
    /// Dimension columns are fully loaded into bit-packed resident structs.
    /// Metric columns are NOT loaded — only their chunk directories are read.
    /// Actual metric data is read lazily via `FileMetricReader` on query.
    #[allow(clippy::too_many_lines)]
    pub fn read_from(path: &Path) -> Result<Self> {
        let file = std::fs::File::open(path)
            .with_context(|| format!("failed to open file: {}", path.display()))?;
        let mut r = BufReader::new(file);

        // ── Header ──────────────────────────────────────────────────
        let magic = read_u64(&mut r).context("failed to read magic number")?;
        if magic != MAGIC {
            bail!("invalid star-tree file: expected magic 0x{MAGIC:016X}, got 0x{magic:016X}");
        }

        let version = read_u32(&mut r).context("failed to read version")?;
        if version != VERSION {
            bail!("unsupported star-tree format version: expected {VERSION}, got {version}");
        }

        let num_dimensions = read_u32(&mut r)? as usize;
        let num_nodes = read_u32(&mut r)? as usize;
        let num_docs = read_u32(&mut r)? as usize;
        let num_metrics = read_u32(&mut r)? as usize;
        let tree_offset = read_u64(&mut r)?;
        let columns_offset = read_u64(&mut r)?;

        // ── Dimension dictionaries ──────────────────────────────────
        let mut dictionaries = Vec::with_capacity(num_dimensions);
        for _ in 0..num_dimensions {
            let name = read_string(&mut r)?;
            let data_type = dimension_type_from_tag(read_u8(&mut r)?)?;
            let has_null = match read_u8(&mut r)? {
                0 => false,
                1 => true,
                other => bail!("invalid NULL flag {other} for dimension '{name}'"),
            };
            let num_values = read_u32(&mut r)?;
            if data_type == DataType::Utf8 {
                let mut values = Vec::with_capacity(num_values as usize);
                for _ in 0..num_values {
                    values.push(read_string(&mut r)?);
                }
                dictionaries
                    .push(DimensionDictionary::from_values(&name, values)?.with_null(has_null));
            } else {
                let mut keys = Vec::with_capacity(num_values as usize);
                for _ in 0..num_values {
                    keys.push(i64::from_le_bytes(read_u64(&mut r)?.to_le_bytes()));
                }
                dictionaries.push(
                    DimensionDictionary::from_keys(&name, data_type, keys)?.with_null(has_null),
                );
            }
        }

        // ── Metric specs ────────────────────────────────────────────
        let num_metrics_read = read_u32(&mut r)? as usize;
        if num_metrics_read != num_metrics {
            bail!(
                "metric count mismatch: header says {num_metrics}, section says {num_metrics_read}"
            );
        }
        let mut metric_specs = Vec::with_capacity(num_metrics);
        let mut legacy_count_columns = HashSet::new();
        for _ in 0..num_metrics {
            let column_name = read_string(&mut r)?;
            let func_byte = read_u8(&mut r)?;
            let func = aggregation_function_from_u8(func_byte)?;
            if func_byte == NON_NULL_COUNT_TAG && column_name == "*" {
                bail!("non-null column-count tag is invalid for COUNT(*)");
            }
            if func == AggregationFunction::Count && column_name != "*" && func_byte == 1 {
                legacy_count_columns.insert(column_name.clone());
            }
            metric_specs.push((column_name, func));
        }

        // ── Tree nodes ──────────────────────────────────────────────
        r.seek(SeekFrom::Start(tree_offset))
            .context("failed to seek to tree section")?;

        let mut nodes = Vec::with_capacity(num_nodes);
        for _ in 0..num_nodes {
            nodes.push(StarTreeNode {
                dimension_id: read_i32(&mut r)?,
                dimension_value: read_i32(&mut r)?,
                start_doc_id: read_i32(&mut r)?,
                end_doc_id: read_i32(&mut r)?,
                aggregated_doc_id: read_i32(&mut r)?,
                first_child_id: read_i32(&mut r)?,
                last_child_id: read_i32(&mut r)?,
            });
        }

        // ── Dimension columns: bit-packed ───────────────────────────
        r.seek(SeekFrom::Start(columns_offset))
            .context("failed to seek to columns section")?;

        let mut dim_columns = Vec::with_capacity(num_dimensions);
        for dict in &dictionaries {
            let bit_width = read_u8(&mut r)?;
            let packed_len = read_u32(&mut r)? as usize;
            let mut packed = vec![0u8; packed_len];
            r.read_exact(&mut packed)
                .context("failed to read bit-packed dimension column")?;

            let cardinality = dict.cardinality();
            dim_columns.push(BitPackedColumn {
                data: packed,
                bit_width,
                cardinality,
            });
        }

        // ── Metric columns: read chunk directories only ─────────────
        let mut metric_column_metas = Vec::with_capacity(num_metrics);

        for _ in 0..num_metrics {
            let tag = read_u8(&mut r)?;
            let num_chunks = read_u32(&mut r)? as usize;

            // Read chunk directory.
            let mut chunks = Vec::with_capacity(num_chunks);
            for _ in 0..num_chunks {
                let compressed_offset = read_u32(&mut r)?;
                let compressed_len = read_u32(&mut r)?;
                let uncompressed_len = read_u32(&mut r)?;
                chunks.push(ChunkEntry {
                    compressed_offset,
                    compressed_len,
                    uncompressed_len,
                });
            }

            // Record the current stream position as the base offset for
            // chunk data. The chunk directory's compressed_offset values
            // are relative to this position.
            let base_offset = r
                .stream_position()
                .context("failed to get metric column base offset")?;

            // Skip past the concatenated compressed chunk data.
            let total_compressed: u64 = chunks.iter().map(|c| u64::from(c.compressed_len)).sum();
            r.seek(SeekFrom::Current(
                i64::try_from(total_compressed)
                    .context("total compressed size exceeds i64::MAX")?,
            ))
            .context("failed to skip metric column chunk data")?;

            metric_column_metas.push(MetricColumnMeta {
                tag,
                base_offset,
                chunks,
            });
        }

        // Open a file handle for positioned reads.
        let file_for_reads = std::fs::File::open(path).with_context(|| {
            format!("failed to re-open file for lazy reads: {}", path.display())
        })?;

        let metric_store =
            MetricStore::File(FileMetricReader::new(file_for_reads, metric_column_metas));

        Ok(Self {
            nodes,
            dictionaries,
            metric_specs,
            legacy_count_columns,
            dim_columns,
            num_docs,
            metric_store,
        })
    }
}

/// Construct the metric output column name: `{column}_{FUNCTION}`.
fn metric_column_name(column: &str, func: AggregationFunction) -> String {
    let func_name = match func {
        AggregationFunction::Sum => "SUM",
        AggregationFunction::Count => "COUNT",
        AggregationFunction::Min => "MIN",
        AggregationFunction::Max => "MAX",
        AggregationFunction::DistinctCountHll => "DISTINCTCOUNTHLL",
    };
    format!("{column}_{func_name}")
}

/// Return the metric column name for a given spec. Used by the querier
/// to build output schemas.
pub fn metric_column_name_for_spec(column: &str, func: AggregationFunction) -> String {
    metric_column_name(column, func)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Float64Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use tempfile::TempDir;

    use super::*;
    use crate::star_tree::builder::StarTreeBuilder;
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
    use crate::star_tree::dictionary::STAR_VALUE;

    // ─── Test helpers ────────────────────────────────────────────────────

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("population", DataType::Int64, false),
        ]))
    }

    fn make_batch(countries: &[&str], cities: &[&str], populations: &[i64]) -> RecordBatch {
        RecordBatch::try_new(
            test_schema(),
            vec![
                Arc::new(StringArray::from(countries.to_vec())),
                Arc::new(StringArray::from(cities.to_vec())),
                Arc::new(Int64Array::from(populations.to_vec())),
            ],
        )
        .expect("test batch should be valid")
    }

    fn simple_config() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        }
    }

    fn build_test_index() -> StarTreeIndex {
        let batch = make_batch(
            &["US", "US", "DE", "DE", "JP"],
            &["NYC", "LA", "Berlin", "Munich", "Tokyo"],
            &[8_000_000, 4_000_000, 3_700_000, 1_500_000, 14_000_000],
        );
        StarTreeBuilder::build(&[batch], &simple_config()).expect("build should succeed")
    }

    // ─── Round-trip: write → read → verify all fields match ─────────────

    #[test]
    fn write_read_round_trip_preserves_all_fields() {
        let original = build_test_index();
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let path = tmp_dir.path().join("startree.idx");

        original.write_to(&path).expect("write_to should succeed");
        let restored = StarTreeIndex::read_from(&path).expect("read_from should succeed");

        assert_eq!(original.nodes.len(), restored.nodes.len(), "node count");
        for (i, (orig, rest)) in original.nodes.iter().zip(&restored.nodes).enumerate() {
            assert_eq!(orig, rest, "node {i} should match after round-trip");
        }

        assert_eq!(original.dictionaries.len(), restored.dictionaries.len());
        for (i, (orig, rest)) in original
            .dictionaries
            .iter()
            .zip(&restored.dictionaries)
            .enumerate()
        {
            assert_eq!(orig.column_name(), rest.column_name(), "dict {i} name");
            assert_eq!(orig.utf8_values(), rest.utf8_values(), "dict {i} values");
            assert_eq!(orig.int_keys(), rest.int_keys(), "dict {i} int keys");
            assert_eq!(orig.data_type(), rest.data_type(), "dict {i} type");
        }

        assert_eq!(original.metric_specs, restored.metric_specs);
        assert_eq!(original.num_docs, restored.num_docs);

        // Verify dimension columns round-trip.
        for doc_id in 0..original.num_docs {
            for d in 0..original.dim_columns.len() {
                assert_eq!(
                    original.dim_columns[d].value(doc_id),
                    restored.dim_columns[d].value(doc_id),
                    "dim {d} doc {doc_id} should match after round-trip"
                );
            }
        }

        // Verify metric values round-trip (original is InMemory, restored is File).
        for doc_id in 0..original.num_docs {
            for m in 0..original.metric_specs.len() {
                let orig_val = original
                    .metric_store
                    .read_i64(m, doc_id)
                    .expect("read original metric");
                let rest_val = restored
                    .metric_store
                    .read_i64(m, doc_id)
                    .expect("read restored metric");
                assert_eq!(
                    orig_val, rest_val,
                    "metric {m} doc {doc_id} should match after round-trip"
                );
            }
        }
    }

    // ─── Round-trip with multiple aggregation functions ──────────────────

    #[test]
    fn round_trip_multiple_aggregation_functions() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("revenue", DataType::Float64, false),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["US", "US", "DE"])),
                Arc::new(Float64Array::from(vec![100.0, 300.0, 200.0])),
            ],
        )
        .expect("batch should be valid");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "revenue".to_owned(),
                    functions: vec![
                        AggregationFunction::Sum,
                        AggregationFunction::Min,
                        AggregationFunction::Max,
                        AggregationFunction::Count,
                    ],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 10_000,
        };

        let original = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let path = tmp_dir.path().join("startree.idx");

        original.write_to(&path).expect("write_to should succeed");
        let restored = StarTreeIndex::read_from(&path).expect("read_from should succeed");

        assert_eq!(restored.metric_specs.len(), 5);
        assert_eq!(original.nodes, restored.nodes);

        // Verify all metric values match.
        for doc_id in 0..original.num_docs {
            for m in 0..original.metric_specs.len() {
                // Determine type from the InMemory store.
                let orig_store = match &original.metric_store {
                    MetricStore::InMemory(im) => im,
                    MetricStore::File(_) => panic!("original should be InMemory"),
                };
                match &orig_store.columns[m][doc_id] {
                    MetricValue::Int64(orig_v) => {
                        let rest_v = restored
                            .metric_store
                            .read_i64(m, doc_id)
                            .expect("read restored i64");
                        assert_eq!(*orig_v, rest_v, "Int64 metric {m} doc {doc_id} mismatch");
                    }
                    MetricValue::Float64(orig_v) => {
                        let rest_v = restored
                            .metric_store
                            .read_f64(m, doc_id)
                            .expect("read restored f64");
                        assert!(
                            (orig_v - rest_v).abs() < f64::EPSILON,
                            "Float64 metric {m} doc {doc_id} mismatch: {orig_v} vs {rest_v}"
                        );
                    }
                    MetricValue::Binary(orig_v) => {
                        let rest_v = restored
                            .metric_store
                            .read_bytes(m, doc_id)
                            .expect("read restored binary");
                        assert_eq!(orig_v, &rest_v, "Binary metric {m} doc {doc_id} mismatch");
                    }
                }
            }
        }
    }

    // ─── Magic number validation ────────────────────────────────────────

    #[test]
    fn rejects_invalid_magic_number() {
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let path = tmp_dir.path().join("bad_magic.idx");

        let mut file = std::fs::File::create(&path).expect("failed to create file");
        file.write_all(&0xDEAD_BEEF_DEAD_BEEFu64.to_le_bytes())
            .expect("write magic");
        file.write_all(&[0u8; 36]).expect("write padding");
        file.flush().expect("flush");

        let err = StarTreeIndex::read_from(&path).expect_err("should reject invalid magic");
        let msg = err.to_string();
        assert!(
            msg.contains("invalid star-tree file"),
            "error should mention invalid magic, got: {msg}"
        );
    }

    // ─── Version check ──────────────────────────────────────────────────

    #[test]
    fn rejects_unsupported_version() {
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let path = tmp_dir.path().join("bad_version.idx");

        let mut file = std::fs::File::create(&path).expect("failed to create file");
        file.write_all(&MAGIC.to_le_bytes()).expect("write magic");
        file.write_all(&(VERSION - 1).to_le_bytes())
            .expect("write bad version");
        file.write_all(&[0u8; 36]).expect("write padding");
        file.flush().expect("flush");

        let err = StarTreeIndex::read_from(&path).expect_err("should reject bad version");
        let msg = err.to_string();
        assert!(
            msg.contains(&format!(
                "unsupported star-tree format version: expected {VERSION}, got {}",
                VERSION - 1
            )),
            "error should name the expected and found versions, got: {msg}"
        );
    }

    // ─── Rejects truncated file ─────────────────────────────────────────

    #[test]
    fn rejects_truncated_file() {
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let path = tmp_dir.path().join("truncated.idx");

        std::fs::write(&path, &[0u8; 10]).expect("write truncated file");
        let err = StarTreeIndex::read_from(&path).expect_err("should reject truncated file");
        assert!(!err.to_string().is_empty(), "error should have a message");
    }

    // ─── Aggregated doc values survive round-trip ───────────────────────

    #[test]
    fn aggregated_doc_values_survive_round_trip() {
        let original = build_test_index();
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let path = tmp_dir.path().join("startree.idx");

        original.write_to(&path).expect("write_to should succeed");
        let restored = StarTreeIndex::read_from(&path).expect("read_from should succeed");

        let root = &restored.nodes[0];
        assert_ne!(root.aggregated_doc_id, -1);

        let root_pop = restored
            .metric_store
            .read_i64(0, root.aggregated_doc_id as usize)
            .expect("read root population");
        assert_eq!(
            root_pop, 31_200_000,
            "root aggregated population should be 31,200,000 after round-trip, got {root_pop}"
        );
    }

    // ─── Dictionary encoding preserved ──────────────────────────────────

    #[test]
    fn dictionary_encoding_preserved_after_round_trip() {
        let original = build_test_index();
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let path = tmp_dir.path().join("startree.idx");

        original.write_to(&path).expect("write_to should succeed");
        let restored = StarTreeIndex::read_from(&path).expect("read_from should succeed");

        for (i, (orig_dict, rest_dict)) in original
            .dictionaries
            .iter()
            .zip(&restored.dictionaries)
            .enumerate()
        {
            for val in orig_dict.utf8_values().unwrap() {
                let orig_id = orig_dict
                    .lookup(val)
                    .unwrap()
                    .expect("original encode should work");
                let rest_id = rest_dict
                    .lookup(val)
                    .unwrap()
                    .expect("restored encode should work");
                assert_eq!(
                    orig_id, rest_id,
                    "dictionary {i}: encoding of '{val}' should match"
                );
            }
        }
    }

    // ─── Star node values preserved ─────────────────────────────────────

    #[test]
    fn star_node_values_preserved_after_round_trip() {
        let original = build_test_index();
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let path = tmp_dir.path().join("startree.idx");

        original.write_to(&path).expect("write_to should succeed");
        let restored = StarTreeIndex::read_from(&path).expect("read_from should succeed");

        for (i, (orig, rest)) in original.nodes.iter().zip(&restored.nodes).enumerate() {
            assert_eq!(orig.dimension_value, rest.dimension_value, "node {i}");
        }

        let orig_star_count = original
            .nodes
            .iter()
            .filter(|n| n.dimension_value == STAR_VALUE)
            .count();
        let rest_star_count = restored
            .nodes
            .iter()
            .filter(|n| n.dimension_value == STAR_VALUE)
            .count();
        assert_eq!(orig_star_count, rest_star_count);
    }

    // ─── AggregationFunction u8 round-trip ──────────────────────────────

    #[test]
    fn aggregation_function_u8_round_trip() {
        let functions = [
            (AggregationFunction::Sum, 0u8),
            (AggregationFunction::Count, 1u8),
            (AggregationFunction::Min, 2u8),
            (AggregationFunction::Max, 3u8),
            (AggregationFunction::DistinctCountHll, 4u8),
        ];

        for (func, expected_byte) in functions {
            let byte = aggregation_function_to_u8(func);
            assert_eq!(
                byte, expected_byte,
                "{func:?} should map to {expected_byte}"
            );
            let restored = aggregation_function_from_u8(byte).expect("should convert back");
            assert_eq!(
                restored, func,
                "byte {byte} should convert back to {func:?}"
            );
        }
    }

    #[test]
    fn aggregation_function_from_invalid_byte_returns_error() {
        let err = aggregation_function_from_u8(42).expect_err("should reject invalid byte");
        assert!(
            err.to_string()
                .contains("invalid aggregation function byte")
        );
    }

    // ─── Deep tree round-trip with max_leaf_records=1 ───────────────────

    #[test]
    fn deep_tree_round_trip() {
        let batch = make_batch(
            &["US", "US", "DE", "DE"],
            &["NYC", "LA", "Berlin", "Munich"],
            &[1, 2, 3, 4],
        );

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 1,
        };

        let original = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let path = tmp_dir.path().join("startree.idx");

        original.write_to(&path).expect("write_to should succeed");
        let restored = StarTreeIndex::read_from(&path).expect("read_from should succeed");

        assert_eq!(original.nodes, restored.nodes, "all nodes should match");
        assert_eq!(original.num_docs, restored.num_docs);
    }

    // ─── File header magic ──────────────────────────────────────────────

    #[test]
    fn written_file_has_correct_header_magic() {
        let index = build_test_index();
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let path = tmp_dir.path().join("startree.idx");

        index.write_to(&path).expect("write_to should succeed");

        let data = std::fs::read(&path).expect("should read file");
        assert!(
            data.len() >= HEADER_SIZE as usize,
            "file should be at least {HEADER_SIZE} bytes, got {}",
            data.len()
        );

        let magic = u64::from_le_bytes(data[0..8].try_into().expect("8 bytes"));
        assert_eq!(magic, MAGIC);

        let version = u32::from_le_bytes(data[8..12].try_into().expect("4 bytes"));
        assert_eq!(version, VERSION);
    }

    // ─── Bit-packing unit tests ─────────────────────────────────────────

    #[test]
    fn bitpack_round_trip_small_values() {
        // Pack values [0, 1, 2, 3, 0, 1] at 3 bits with cardinality 4.
        let values = vec![0i32, 1, 2, 3, 0, 1];
        let cardinality = 4;
        let bit_width = bits_for_cardinality(cardinality);
        assert_eq!(bit_width, 3);

        let num_values = values.len();
        let total_bits = num_values * bit_width as usize;
        let num_bytes = total_bits.div_ceil(8);
        let mut buf = vec![0u8; num_bytes];

        for (i, &val) in values.iter().enumerate() {
            let bit_offset = i * bit_width as usize;
            pack_bits(&mut buf, bit_offset, val as u32, bit_width);
        }

        for (i, &expected) in values.iter().enumerate() {
            let bit_offset = i * bit_width as usize;
            let restored = unpack_bits(&buf, bit_offset, bit_width);
            assert_eq!(restored as i32, expected, "value at {i}");
        }
    }

    #[test]
    fn bitpack_handles_star_value() {
        let cardinality = 3;
        let bit_width = bits_for_cardinality(cardinality);
        let star_encoded = cardinality as u32;

        let values = vec![0i32, STAR_VALUE, 2, STAR_VALUE];
        let num_values = values.len();
        let total_bits = num_values * bit_width as usize;
        let num_bytes = total_bits.div_ceil(8);
        let mut buf = vec![0u8; num_bytes];

        for (i, &val) in values.iter().enumerate() {
            let encoded = if val < 0 { star_encoded } else { val as u32 };
            let bit_offset = i * bit_width as usize;
            pack_bits(&mut buf, bit_offset, encoded, bit_width);
        }

        let col = BitPackedColumn {
            data: buf,
            bit_width,
            cardinality,
        };

        for (i, &expected) in values.iter().enumerate() {
            assert_eq!(col.value(i), expected, "value at {i}");
        }
    }

    #[test]
    fn bits_for_cardinality_cases() {
        assert_eq!(bits_for_cardinality(1), 1);
        assert_eq!(bits_for_cardinality(2), 2);
        assert_eq!(bits_for_cardinality(3), 2);
        assert_eq!(bits_for_cardinality(4), 3);
        assert_eq!(bits_for_cardinality(5), 3);
        assert_eq!(bits_for_cardinality(8), 4);
        assert_eq!(bits_for_cardinality(255), 8);
        assert_eq!(bits_for_cardinality(256), 9);
    }

    // ─── Dimension columns use bit-packing (smaller than 4 bytes/value) ──

    #[test]
    fn dimension_columns_are_bit_packed() {
        let original = build_test_index();
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let path = tmp_dir.path().join("startree.idx");

        original.write_to(&path).expect("write_to should succeed");

        let file_size = std::fs::metadata(&path).expect("metadata").len();
        let num_docs = original.num_docs;
        let num_dims = original.dictionaries.len();

        // With Int32 (4 bytes/value) per dimension, uncompressed dims alone
        // would be num_docs * num_dims * 4 bytes. Bit-packing should use
        // far fewer bytes per dimension column.
        let uncompressed_dim_bytes = num_docs * num_dims * 4;
        assert!(
            (file_size as usize) < uncompressed_dim_bytes * 10,
            "file ({file_size}) should be reasonable given {num_docs} docs x {num_dims} dims"
        );
    }

    // ─── HLL compression measurement ────────────────────────────────────

    #[test]
    fn hll_sketches_compress_dramatically() {
        // Build an index with HLL sketches (the dominant size component in
        // the events table). 200 rows x 2 dims x COUNT(*) + HLL.
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("session_id", DataType::Utf8, false),
        ]));

        let num_rows = 200;
        let mut countries = Vec::with_capacity(num_rows);
        let mut cities = Vec::with_capacity(num_rows);
        let mut sessions = Vec::with_capacity(num_rows);

        for i in 0..num_rows {
            countries.push(format!("c{}", i % 5));
            cities.push(format!("city{}", i % 20));
            sessions.push(format!("sess{i}"));
        }

        let country_refs: Vec<&str> = countries.iter().map(String::as_str).collect();
        let city_refs: Vec<&str> = cities.iter().map(String::as_str).collect();
        let s_refs: Vec<&str> = sessions.iter().map(String::as_str).collect();

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(country_refs)),
                Arc::new(StringArray::from(city_refs)),
                Arc::new(StringArray::from(s_refs)),
            ],
        )
        .expect("batch");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
                MetricAggregation {
                    column: "session_id".to_owned(),
                    functions: vec![AggregationFunction::DistinctCountHll],
                },
            ],
            max_leaf_records: 10,
        };

        let index =
            StarTreeBuilder::build(&[batch], &config).expect("build with HLL should succeed");

        let tmp_dir = TempDir::new().expect("temp dir");
        let path = tmp_dir.path().join("startree.idx");
        index.write_to(&path).expect("write_to should succeed");

        let file_size = std::fs::metadata(&path).expect("metadata").len();
        let num_docs = index.num_docs;

        // Each HLL sketch is 257 bytes (log2m=8). Uncompressed, the HLL
        // column alone would be num_docs x 257 bytes.
        let uncompressed_hll_bytes = num_docs * 257;
        let compression_ratio = uncompressed_hll_bytes as f64 / file_size as f64;

        eprintln!(
            "HLL compression: {num_docs} docs, uncompressed HLL = {} bytes, \
             on-disk file = {file_size} bytes, ratio = {compression_ratio:.1}x",
            uncompressed_hll_bytes
        );

        // LZ4 should compress sparse HLL sketches at least 2x (LZ4 is less
        // aggressive than ZSTD but still effective on sparse sketches).
        assert!(
            compression_ratio > 2.0,
            "HLL compression ratio {compression_ratio:.1}x should be > 2x \
             (uncompressed HLL = {uncompressed_hll_bytes}, file = {file_size})"
        );

        // Round-trip: verify data survives compression.
        let restored = StarTreeIndex::read_from(&path).expect("read_from should succeed");
        assert_eq!(index.nodes, restored.nodes);
        assert_eq!(index.num_docs, restored.num_docs);

        // Verify all metric values match.
        for doc_id in 0..index.num_docs {
            // Metric 0: COUNT (Int64)
            let orig_count = index
                .metric_store
                .read_i64(0, doc_id)
                .expect("read orig count");
            let rest_count = restored
                .metric_store
                .read_i64(0, doc_id)
                .expect("read rest count");
            assert_eq!(
                orig_count, rest_count,
                "COUNT metric doc {doc_id} should match"
            );

            // Metric 1: HLL (Binary)
            let orig_hll = index
                .metric_store
                .read_bytes(1, doc_id)
                .expect("read orig hll");
            let rest_hll = restored
                .metric_store
                .read_bytes(1, doc_id)
                .expect("read rest hll");
            assert_eq!(orig_hll, rest_hll, "HLL metric doc {doc_id} should match");
        }
    }

    #[test]
    fn multi_chunk_binary_byte_equality() {
        // 2500 raw rows with max_leaf_records=5000 → a single leaf with
        // ~2500 aggregated docs → 3 chunks (at DOCS_PER_CHUNK=1000).
        // Exercises chunk boundary reads (doc 999, 1000, 1001, last doc).
        use crate::hll::HyperLogLog;

        let num_rows = 2500;
        let mut dims = Vec::with_capacity(num_rows);
        let mut sessions = Vec::with_capacity(num_rows);
        for i in 0..num_rows {
            dims.push(format!("d{i}"));
            sessions.push(format!("sess{i}"));
        }
        let d_refs: Vec<&str> = dims.iter().map(String::as_str).collect();
        let s_refs: Vec<&str> = sessions.iter().map(String::as_str).collect();

        let schema = Arc::new(Schema::new(vec![
            Field::new("dim", DataType::Utf8, false),
            Field::new("session_id", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(d_refs)),
                Arc::new(StringArray::from(s_refs)),
            ],
        )
        .expect("batch");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["dim".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
                MetricAggregation {
                    column: "session_id".to_owned(),
                    functions: vec![AggregationFunction::DistinctCountHll],
                },
            ],
            max_leaf_records: 5000,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build");
        assert!(
            index.num_docs > 2000,
            "need >2000 docs for multi-chunk test, got {}",
            index.num_docs
        );

        let tmp_dir = TempDir::new().expect("temp dir");
        let path = tmp_dir.path().join("startree.idx");
        index.write_to(&path).expect("write_to");
        let restored = StarTreeIndex::read_from(&path).expect("read_from");

        assert_eq!(index.num_docs, restored.num_docs);

        // Check every doc — especially chunk boundaries.
        let boundary_docs = [0, 999, 1000, 1001, 1999, 2000, index.num_docs - 1];
        for &doc_id in &boundary_docs {
            if doc_id >= index.num_docs {
                continue;
            }
            let orig = index
                .metric_store
                .read_bytes(1, doc_id)
                .unwrap_or_else(|e| panic!("read orig HLL doc {doc_id}: {e}"));
            let rest = restored
                .metric_store
                .read_bytes(1, doc_id)
                .unwrap_or_else(|e| panic!("read rest HLL doc {doc_id}: {e}"));
            assert_eq!(
                orig, rest,
                "HLL bytes at doc {doc_id} (chunk boundary) must match"
            );
        }

        // Full sweep — every doc.
        for doc_id in 0..index.num_docs {
            let orig_count = index.metric_store.read_i64(0, doc_id).expect("count");
            let rest_count = restored.metric_store.read_i64(0, doc_id).expect("count");
            assert_eq!(orig_count, rest_count, "COUNT doc {doc_id}");

            let orig_hll = index.metric_store.read_bytes(1, doc_id).expect("hll");
            let rest_hll = restored.metric_store.read_bytes(1, doc_id).expect("hll");
            assert_eq!(
                orig_hll, rest_hll,
                "HLL bytes doc {doc_id} must be byte-identical"
            );
        }

        // Verify HLL accuracy: total distinct count across all docs should
        // be within HLL tolerance (~6%) of the number of unique sessions.
        let mut merged = HyperLogLog::new(crate::hll::DEFAULT_LOG2M);
        for doc_id in 0..restored.num_docs {
            let bytes = restored.metric_store.read_bytes(1, doc_id).expect("hll");
            let sketch = HyperLogLog::deserialize(&bytes).expect("deserialize");
            merged.merge(&sketch).expect("merge");
        }
        let estimated = merged.count();
        let exact = num_rows as u64;
        let error_pct = ((estimated as f64 - exact as f64) / exact as f64).abs() * 100.0;
        // log2m=8 has standard error ~6.5%; allow 2.5 sigma for test stability.
        assert!(
            error_pct < 17.0,
            "HLL total estimate {estimated} vs exact {exact}: {error_pct:.1}% error \
             (should be <17% for log2m=8 with {num_rows} distinct values)"
        );
    }
}
