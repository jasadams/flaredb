use std::io::{BufReader, BufWriter, Cursor, Read, Seek, SeekFrom, Write};
use std::path::Path;

use anyhow::{Context, Result, bail};
use datafusion::arrow::ipc::reader::FileReader as IpcFileReader;
use datafusion::arrow::ipc::writer::FileWriter as IpcFileWriter;

use super::builder::{StarTreeIndex, StarTreeNode};
use super::config::AggregationFunction;
use super::dictionary::DimensionDictionary;

// ─── Constants ──────────────────────────────────────────────────────────

/// Magic number: ASCII `STARTREE` = `0x5354_4152_5452_4545`.
const MAGIC: u64 = 0x5354_4152_5452_4545;

/// Current file format version.
/// Version 2 adds `DistinctCountHll` aggregation function (byte 4).
const VERSION: u32 = 2;

/// Minimum supported file format version for backwards compatibility.
const MIN_SUPPORTED_VERSION: u32 = 1;

/// Fixed header size in bytes:
///   `magic`(8) + `version`(4) + `num_dimensions`(4) + `num_nodes`(4) +
///   `num_aggregated_records`(4) + `dimensions_offset`(8) + `nodes_offset`(8) +
///   `records_offset`(8) = 48
const HEADER_SIZE: u64 = 48;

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
        1 => Ok(AggregationFunction::Count),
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

// ─── Serialization / Deserialization ────────────────────────────────────

impl StarTreeIndex {
    /// Serialize this star-tree index to a binary file at `path`.
    ///
    /// The file format is:
    ///   Header (48 bytes) → Dimension Dictionaries → Metric Specs →
    ///   Tree Nodes (28 bytes each, BFS order) → Aggregated Records (Arrow IPC).
    pub fn write_to(&self, path: &Path) -> Result<()> {
        let file = std::fs::File::create(path)
            .with_context(|| format!("failed to create file: {}", path.display()))?;
        let mut w = BufWriter::new(file);

        // We write a placeholder header first, then fill in offsets after
        // writing each section. We track positions via byte counting.

        // ── Placeholder header ──────────────────────────────────────
        #[allow(clippy::cast_possible_truncation)]
        let header_bytes = [0u8; HEADER_SIZE as usize];
        w.write_all(&header_bytes)
            .context("failed to write header placeholder")?;

        // ── Dimension dictionaries section ──────────────────────────
        // Current position after header = HEADER_SIZE. We need the offset
        // relative to file start, which is simply the current write position.
        let dimensions_offset = HEADER_SIZE;

        for dict in &self.dictionaries {
            write_string(&mut w, dict.column_name())?;
            let values = dict.values();
            #[allow(clippy::cast_possible_truncation)]
            let num_values = values.len() as u32;
            write_u32(&mut w, num_values)?;
            for val in values {
                write_string(&mut w, val)?;
            }
        }

        // ── Metric specs section ────────────────────────────────────
        #[allow(clippy::cast_possible_truncation)]
        let num_metrics = self.metric_specs.len() as u32;
        write_u32(&mut w, num_metrics)?;

        for (column_name, func) in &self.metric_specs {
            write_string(&mut w, column_name)?;
            write_u8(&mut w, aggregation_function_to_u8(*func))?;
        }

        // ── Tree nodes section ──────────────────────────────────────
        w.flush().context("failed to flush before nodes section")?;
        let nodes_offset = w
            .stream_position()
            .context("failed to get stream position for nodes offset")?;

        for node in &self.nodes {
            write_i32(&mut w, node.dimension_id)?;
            write_i32(&mut w, node.dimension_value)?;
            write_i32(&mut w, node.start_doc_id)?;
            write_i32(&mut w, node.end_doc_id)?;
            write_i32(&mut w, node.aggregated_doc_id)?;
            write_i32(&mut w, node.first_child_id)?;
            write_i32(&mut w, node.last_child_id)?;
        }

        // ── Aggregated records section (Arrow IPC) ──────────────────
        w.flush()
            .context("failed to flush before records section")?;
        let records_offset = w
            .stream_position()
            .context("failed to get stream position for records offset")?;

        // Serialize the RecordBatch to an in-memory buffer via Arrow IPC,
        // then write that buffer to the file.
        let mut ipc_buf: Vec<u8> = Vec::new();
        {
            let mut ipc_writer = IpcFileWriter::try_new(&mut ipc_buf, &self.records.schema())
                .context("failed to create Arrow IPC writer")?;
            ipc_writer
                .write(&self.records)
                .context("failed to write RecordBatch to Arrow IPC")?;
            ipc_writer
                .finish()
                .context("failed to finish Arrow IPC writer")?;
        }
        w.write_all(&ipc_buf)
            .context("failed to write Arrow IPC data to file")?;

        // ── Rewrite header with correct offsets ─────────────────────
        w.flush().context("failed to flush before header rewrite")?;
        w.seek(SeekFrom::Start(0))
            .context("failed to seek to start for header rewrite")?;

        write_u64(&mut w, MAGIC)?;
        write_u32(&mut w, VERSION)?;

        #[allow(clippy::cast_possible_truncation)]
        let num_dimensions = self.dictionaries.len() as u32;
        write_u32(&mut w, num_dimensions)?;

        #[allow(clippy::cast_possible_truncation)]
        let num_nodes = self.nodes.len() as u32;
        write_u32(&mut w, num_nodes)?;

        #[allow(clippy::cast_possible_truncation)]
        let num_aggregated_records = self.records.num_rows() as u32;
        write_u32(&mut w, num_aggregated_records)?;

        write_u64(&mut w, dimensions_offset)?;
        write_u64(&mut w, nodes_offset)?;
        write_u64(&mut w, records_offset)?;

        w.flush().context("failed to flush final header")?;

        Ok(())
    }

    /// Deserialize a star-tree index from a binary file at `path`.
    ///
    /// Validates the magic number and format version before reading data.
    pub fn read_from(path: &Path) -> Result<Self> {
        let file = std::fs::File::open(path)
            .with_context(|| format!("failed to open file: {}", path.display()))?;
        let mut r = BufReader::new(file);

        // ── Read and validate header ────────────────────────────────
        let magic = read_u64(&mut r).context("failed to read magic number")?;
        if magic != MAGIC {
            bail!("invalid star-tree file: expected magic 0x{MAGIC:016X}, got 0x{magic:016X}");
        }

        let version = read_u32(&mut r).context("failed to read version")?;
        if !(MIN_SUPPORTED_VERSION..=VERSION).contains(&version) {
            bail!(
                "unsupported star-tree format version: expected {MIN_SUPPORTED_VERSION}..={VERSION}, got {version}"
            );
        }

        let num_dimensions = read_u32(&mut r)?;
        let num_nodes = read_u32(&mut r)?;
        let _num_aggregated_records = read_u32(&mut r)?;
        let _dimensions_offset = read_u64(&mut r)?;
        let nodes_offset = read_u64(&mut r)?;
        let records_offset = read_u64(&mut r)?;

        // ── Read dimension dictionaries ─────────────────────────────
        let mut dictionaries = Vec::with_capacity(num_dimensions as usize);
        for _ in 0..num_dimensions {
            let name = read_string(&mut r)?;
            let num_values = read_u32(&mut r)?;
            let mut values = Vec::with_capacity(num_values as usize);
            for _ in 0..num_values {
                values.push(read_string(&mut r)?);
            }
            // from_values sorts and dedupes, but since the persisted values are
            // already sorted and unique, this is effectively a no-op passthrough.
            dictionaries.push(DimensionDictionary::from_values(&name, values));
        }

        // ── Read metric specs ───────────────────────────────────────
        let num_metrics = read_u32(&mut r)?;
        let mut metric_specs = Vec::with_capacity(num_metrics as usize);
        for _ in 0..num_metrics {
            let column_name = read_string(&mut r)?;
            let func_byte = read_u8(&mut r)?;
            let func = aggregation_function_from_u8(func_byte)?;
            metric_specs.push((column_name, func));
        }

        // ── Read tree nodes ─────────────────────────────────────────
        r.seek(SeekFrom::Start(nodes_offset))
            .context("failed to seek to nodes section")?;

        let mut nodes = Vec::with_capacity(num_nodes as usize);
        for _ in 0..num_nodes {
            let node = StarTreeNode {
                dimension_id: read_i32(&mut r)?,
                dimension_value: read_i32(&mut r)?,
                start_doc_id: read_i32(&mut r)?,
                end_doc_id: read_i32(&mut r)?,
                aggregated_doc_id: read_i32(&mut r)?,
                first_child_id: read_i32(&mut r)?,
                last_child_id: read_i32(&mut r)?,
            };
            nodes.push(node);
        }

        // ── Read aggregated records (Arrow IPC) ─────────────────────
        r.seek(SeekFrom::Start(records_offset))
            .context("failed to seek to records section")?;

        // Read the remaining bytes into a buffer for the IPC reader.
        let mut ipc_buf = Vec::new();
        r.read_to_end(&mut ipc_buf)
            .context("failed to read Arrow IPC data")?;

        let cursor = Cursor::new(ipc_buf);
        let mut ipc_reader =
            IpcFileReader::try_new(cursor, None).context("failed to create Arrow IPC reader")?;

        let records = ipc_reader
            .next()
            .context("star-tree file contains no record batches")?
            .context("failed to read RecordBatch from Arrow IPC")?;

        Ok(Self {
            nodes,
            records,
            dictionaries,
            metric_specs,
        })
    }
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

        // Verify nodes match exactly.
        assert_eq!(
            original.nodes.len(),
            restored.nodes.len(),
            "node count should match"
        );
        for (i, (orig, rest)) in original.nodes.iter().zip(&restored.nodes).enumerate() {
            assert_eq!(orig, rest, "node {i} should match after round-trip");
        }

        // Verify dictionaries match.
        assert_eq!(
            original.dictionaries.len(),
            restored.dictionaries.len(),
            "dictionary count should match"
        );
        for (i, (orig, rest)) in original
            .dictionaries
            .iter()
            .zip(&restored.dictionaries)
            .enumerate()
        {
            assert_eq!(
                orig.column_name(),
                rest.column_name(),
                "dictionary {i} column_name should match"
            );
            assert_eq!(
                orig.values(),
                rest.values(),
                "dictionary {i} values should match"
            );
        }

        // Verify metric specs match.
        assert_eq!(
            original.metric_specs, restored.metric_specs,
            "metric_specs should match"
        );

        // Verify records match.
        assert_eq!(
            original.records.schema(),
            restored.records.schema(),
            "record schema should match"
        );
        assert_eq!(
            original.records.num_rows(),
            restored.records.num_rows(),
            "record row count should match"
        );
        assert_eq!(
            original.records.num_columns(),
            restored.records.num_columns(),
            "record column count should match"
        );
        for col_idx in 0..original.records.num_columns() {
            assert_eq!(
                original.records.column(col_idx).as_ref(),
                restored.records.column(col_idx).as_ref(),
                "column {col_idx} data should match after round-trip"
            );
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

        // Verify all 5 metric specs are preserved.
        assert_eq!(restored.metric_specs.len(), 5);
        assert_eq!(
            restored.metric_specs[0],
            ("revenue".to_owned(), AggregationFunction::Sum)
        );
        assert_eq!(
            restored.metric_specs[1],
            ("revenue".to_owned(), AggregationFunction::Min)
        );
        assert_eq!(
            restored.metric_specs[2],
            ("revenue".to_owned(), AggregationFunction::Max)
        );
        assert_eq!(
            restored.metric_specs[3],
            ("revenue".to_owned(), AggregationFunction::Count)
        );
        assert_eq!(
            restored.metric_specs[4],
            ("*".to_owned(), AggregationFunction::Count)
        );

        // Verify nodes match.
        assert_eq!(original.nodes, restored.nodes);

        // Verify record data matches.
        for col_idx in 0..original.records.num_columns() {
            assert_eq!(
                original.records.column(col_idx).as_ref(),
                restored.records.column(col_idx).as_ref(),
                "column {col_idx} data should match"
            );
        }
    }

    // ─── Magic number validation ────────────────────────────────────────

    #[test]
    fn rejects_invalid_magic_number() {
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let path = tmp_dir.path().join("bad_magic.idx");

        // Write a file with an invalid magic number.
        let mut file = std::fs::File::create(&path).expect("failed to create file");
        file.write_all(&0xDEAD_BEEF_DEAD_BEEFu64.to_le_bytes())
            .expect("write magic");
        file.write_all(&1u32.to_le_bytes()).expect("write version");
        // Pad enough to make it a plausible file.
        file.write_all(&[0u8; 36]).expect("write padding");
        file.flush().expect("flush");

        let err = StarTreeIndex::read_from(&path).expect_err("should reject invalid magic");
        let msg = err.to_string();
        assert!(
            msg.contains("invalid star-tree file"),
            "error should mention invalid magic, got: {msg}"
        );
        assert!(
            msg.contains("DEADBEEFDEADBEEF"),
            "error should show the bad magic value, got: {msg}"
        );
    }

    // ─── Version check ──────────────────────────────────────────────────

    #[test]
    fn rejects_unsupported_version() {
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let path = tmp_dir.path().join("bad_version.idx");

        // Write a file with correct magic but wrong version.
        let mut file = std::fs::File::create(&path).expect("failed to create file");
        file.write_all(&MAGIC.to_le_bytes()).expect("write magic");
        file.write_all(&99u32.to_le_bytes())
            .expect("write bad version");
        // Pad enough so the header can be fully read.
        file.write_all(&[0u8; 36]).expect("write padding");
        file.flush().expect("flush");

        let err = StarTreeIndex::read_from(&path).expect_err("should reject bad version");
        let msg = err.to_string();
        assert!(
            msg.contains("unsupported star-tree format version"),
            "error should mention version mismatch, got: {msg}"
        );
        assert!(
            msg.contains("99"),
            "error should mention the bad version number, got: {msg}"
        );
    }

    // ─── Rejects truncated file ─────────────────────────────────────────

    #[test]
    fn rejects_truncated_file() {
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let path = tmp_dir.path().join("truncated.idx");

        // Write only 10 bytes — not enough for a header.
        std::fs::write(&path, &[0u8; 10]).expect("write truncated file");

        let err = StarTreeIndex::read_from(&path).expect_err("should reject truncated file");
        // The error could be about failing to read the magic number or another field.
        // Just verify it returns an error, which it does if we get here.
        assert!(!err.to_string().is_empty(), "error should have a message");
    }

    // ─── Aggregated record data integrity after round-trip ──────────────

    #[test]
    fn aggregated_doc_values_survive_round_trip() {
        let original = build_test_index();
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let path = tmp_dir.path().join("startree.idx");

        original.write_to(&path).expect("write_to should succeed");
        let restored = StarTreeIndex::read_from(&path).expect("read_from should succeed");

        // Check root node's aggregated doc has the correct population total.
        let root = &restored.nodes[0];
        assert_ne!(
            root.aggregated_doc_id, -1,
            "root should have aggregated doc"
        );

        let pop_col_idx = restored.dictionaries.len(); // first metric column
        let pop_col = restored
            .records
            .column(pop_col_idx)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .expect("population column should be Int64");

        let root_pop = pop_col.value(root.aggregated_doc_id as usize);
        // Total: 8M + 4M + 3.7M + 1.5M + 14M = 31,200,000
        assert_eq!(
            root_pop, 31_200_000,
            "root aggregated population should be 31,200,000 after round-trip, got {root_pop}"
        );
    }

    // ─── Dictionary reconstruction preserves encoding ───────────────────

    #[test]
    fn dictionary_encoding_preserved_after_round_trip() {
        let original = build_test_index();
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let path = tmp_dir.path().join("startree.idx");

        original.write_to(&path).expect("write_to should succeed");
        let restored = StarTreeIndex::read_from(&path).expect("read_from should succeed");

        // Verify dictionary encode/decode round-trips for all dimensions.
        for (i, (orig_dict, rest_dict)) in original
            .dictionaries
            .iter()
            .zip(&restored.dictionaries)
            .enumerate()
        {
            for val in orig_dict.values() {
                let orig_id = orig_dict.encode(val).expect("original encode should work");
                let rest_id = rest_dict.encode(val).expect("restored encode should work");
                assert_eq!(
                    orig_id, rest_id,
                    "dictionary {i}: encoding of '{val}' should match after round-trip"
                );
            }
        }
    }

    // ─── Star node dimension values survive round-trip ───────────────────

    #[test]
    fn star_node_values_preserved_after_round_trip() {
        let original = build_test_index();
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let path = tmp_dir.path().join("startree.idx");

        original.write_to(&path).expect("write_to should succeed");
        let restored = StarTreeIndex::read_from(&path).expect("read_from should succeed");

        // Verify every node matches between original and restored.
        for (i, (orig, rest)) in original.nodes.iter().zip(&restored.nodes).enumerate() {
            assert_eq!(
                orig.dimension_value, rest.dimension_value,
                "node {i} dimension_value should match after round-trip"
            );
        }

        // Verify all star nodes in original also appear in restored.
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
        assert_eq!(
            orig_star_count, rest_star_count,
            "star node count should match after round-trip"
        );
    }

    // ─── AggregationFunction u8 conversion round-trip ───────────────────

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
                .contains("invalid aggregation function byte"),
            "error should mention invalid byte, got: {err}"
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
        assert_eq!(
            original.records.num_rows(),
            restored.records.num_rows(),
            "record count should match"
        );
    }

    // ─── File is a valid binary (not empty / has content) ───────────────

    #[test]
    fn written_file_has_correct_header_magic() {
        let index = build_test_index();
        let tmp_dir = TempDir::new().expect("failed to create temp dir");
        let path = tmp_dir.path().join("startree.idx");

        index.write_to(&path).expect("write_to should succeed");

        // Read the first 8 bytes and verify the magic number.
        let data = std::fs::read(&path).expect("should read file");
        assert!(
            data.len() >= HEADER_SIZE as usize,
            "file should be at least {HEADER_SIZE} bytes, got {}",
            data.len()
        );

        let magic_bytes: [u8; 8] = data[0..8].try_into().expect("8 bytes");
        let magic = u64::from_le_bytes(magic_bytes);
        assert_eq!(
            magic, MAGIC,
            "first 8 bytes should be the STARTREE magic number"
        );

        let version_bytes: [u8; 4] = data[8..12].try_into().expect("4 bytes");
        let version = u32::from_le_bytes(version_bytes);
        assert_eq!(version, VERSION, "version should be {VERSION}");
    }
}
