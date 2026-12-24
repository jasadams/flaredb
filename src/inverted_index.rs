// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Inverted (bitmap) indexes for fast equality filtering on dimension columns.
//!
//! An inverted index maps each distinct value of a column to a `RoaringBitmap`
//! of row indices where that value appears. Multiple column indexes are stored
//! together in a single `InvertedIndex`, which can be serialized to and read
//! from a compact binary file (`inverted.{generation}.idx`) alongside segment
//! Parquet data.
//!
//! The index is built during segment creation for columns specified in the
//! table's `inverted_index_columns` catalog config.

use std::collections::HashMap;
use std::io::{Read, Write};

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::arrow::datatypes::DataType;
use roaring::RoaringBitmap;

/// Magic bytes identifying a `FlareDB` inverted index file, plus a format version byte.
const MAGIC: &[u8; 6] = b"FLIDX\x02";

/// Inverted index covering one or more columns within a segment.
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
            if !is_indexable(data_type) {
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

    /// Serialize the inverted index to a writer.
    ///
    /// Binary format:
    /// ```text
    /// Magic: b"FLIDX\x01"  (6 bytes)
    /// Num columns: u32 LE
    /// For each column:
    ///   Column name length: u32 LE
    ///   Column name: [u8; name_len]
    ///   Num values: u32 LE
    ///   For each value:
    ///     Value length: u32 LE
    ///     Value bytes: [u8; val_len]
    ///     Bitmap serialized length: u32 LE
    ///     Bitmap bytes: [u8; bitmap_len]
    /// ```
    pub fn write_to<W: Write>(&self, writer: &mut W) -> Result<()> {
        writer
            .write_all(MAGIC)
            .context("failed to write inverted index magic")?;

        let num_columns = u32::try_from(self.columns.len()).context("column count exceeds u32")?;
        writer
            .write_all(&num_columns.to_le_bytes())
            .context("failed to write column count")?;

        // Sort columns by name for deterministic output.
        let mut sorted_columns: Vec<(&String, &HashMap<String, RoaringBitmap>)> =
            self.columns.iter().collect();
        sorted_columns.sort_by_key(|(name, _)| name.as_str());

        for (col_name, value_map) in sorted_columns {
            let name_bytes = col_name.as_bytes();
            let name_len =
                u32::try_from(name_bytes.len()).context("column name length exceeds u32")?;
            writer
                .write_all(&name_len.to_le_bytes())
                .context("failed to write column name length")?;
            writer
                .write_all(name_bytes)
                .context("failed to write column name")?;

            let num_values = u32::try_from(value_map.len()).context("value count exceeds u32")?;
            writer
                .write_all(&num_values.to_le_bytes())
                .context("failed to write value count")?;

            // Sort values for deterministic output.
            let mut sorted_values: Vec<(&String, &RoaringBitmap)> = value_map.iter().collect();
            sorted_values.sort_by_key(|(val, _)| val.as_str());

            for (val, bitmap) in sorted_values {
                let val_bytes = val.as_bytes();
                let val_len = u32::try_from(val_bytes.len()).context("value length exceeds u32")?;
                writer
                    .write_all(&val_len.to_le_bytes())
                    .context("failed to write value length")?;
                writer
                    .write_all(val_bytes)
                    .context("failed to write value bytes")?;

                let bitmap_size = u32::try_from(bitmap.serialized_size())
                    .context("bitmap serialized size exceeds u32")?;
                writer
                    .write_all(&bitmap_size.to_le_bytes())
                    .context("failed to write bitmap size")?;

                let mut bitmap_buf = Vec::with_capacity(bitmap.serialized_size());
                bitmap
                    .serialize_into(&mut bitmap_buf)
                    .context("failed to serialize RoaringBitmap")?;
                writer
                    .write_all(&bitmap_buf)
                    .context("failed to write bitmap data")?;
            }
        }

        Ok(())
    }

    /// Deserialize an inverted index from a reader.
    ///
    /// Validates the magic bytes and format version. Returns an error if the
    /// data is corrupt or uses an unsupported format version.
    pub fn read_from<R: Read>(reader: &mut R) -> Result<Self> {
        let mut magic = [0u8; 6];
        reader
            .read_exact(&mut magic)
            .context("failed to read inverted index magic bytes")?;
        if &magic != MAGIC {
            bail!("invalid inverted index magic: expected {MAGIC:?}, got {magic:?}");
        }

        let num_columns = read_u32_le(reader).context("failed to read column count")?;
        let mut columns: HashMap<String, HashMap<String, RoaringBitmap>> =
            HashMap::with_capacity(num_columns as usize);

        for _ in 0..num_columns {
            let col_name =
                read_length_prefixed_string(reader).context("failed to read column name")?;

            let num_values = read_u32_le(reader).context("failed to read value count")?;
            let mut value_map: HashMap<String, RoaringBitmap> =
                HashMap::with_capacity(num_values as usize);

            for _ in 0..num_values {
                let val = read_length_prefixed_string(reader).context("failed to read value")?;

                let bitmap_size = read_u32_le(reader).context("failed to read bitmap size")?;
                let mut bitmap_buf = vec![0u8; bitmap_size as usize];
                reader
                    .read_exact(&mut bitmap_buf)
                    .context("failed to read bitmap data")?;

                let bitmap = RoaringBitmap::deserialize_from(&bitmap_buf[..])
                    .context("failed to deserialize RoaringBitmap")?;

                value_map.insert(val, bitmap);
            }

            columns.insert(col_name, value_map);
        }

        Ok(Self { columns })
    }

    /// Look up the bitmap of row indices matching a single column/value pair.
    ///
    /// Returns `None` if the column is not indexed or the value does not
    /// appear in the index.
    pub fn lookup(&self, column: &str, value: &str) -> Option<&RoaringBitmap> {
        self.columns.get(column)?.get(value)
    }

    /// Compute the intersection of bitmaps for multiple equality predicates.
    ///
    /// Returns `None` if any predicate references a column that is not indexed.
    /// Returns an empty bitmap if any predicate value is not found in the index
    /// (no rows can match).
    pub fn matching_rows(&self, predicates: &[(&str, &str)]) -> Option<RoaringBitmap> {
        let mut result: Option<RoaringBitmap> = None;

        for (col, val) in predicates {
            let value_map = self.columns.get(*col)?;
            let bitmap = value_map.get(*val);

            match (bitmap, &mut result) {
                (Some(bm), None) => {
                    result = Some(bm.clone());
                }
                (Some(bm), Some(acc)) => {
                    *acc &= bm;
                }
                (None, _) => {
                    // Value not in index -> no rows match.
                    return Some(RoaringBitmap::new());
                }
            }
        }

        result
    }

    /// Whether `column` is indexed.
    #[must_use]
    pub fn covers(&self, column: &str) -> bool {
        self.columns.contains_key(column)
    }

    /// The set of column names indexed.
    pub fn indexed_columns(&self) -> Vec<&str> {
        self.columns.keys().map(String::as_str).collect()
    }

    /// Estimate the in-memory byte size of this inverted index.
    ///
    /// Accounts for string heap allocations, `RoaringBitmap` serialized sizes,
    /// and `HashMap` per-entry overhead. The estimate is an approximation
    /// (`serialized_size()` can both over- and under-count depending on
    /// container types) but avoids expensive exact measurement.
    pub fn estimated_byte_size(&self) -> usize {
        /// Rough per-entry overhead for a `HashMap` bucket (pointer + hash +
        /// control byte, rounded up). Exact overhead depends on the allocator
        /// and load factor, but 48 bytes is a reasonable conservative estimate.
        const HASHMAP_ENTRY_OVERHEAD: usize = 48;

        let mut total: usize = 0;

        for (col_name, value_map) in &self.columns {
            total += col_name.len() + std::mem::size_of::<String>();
            for (val, bitmap) in value_map {
                total += val.len() + std::mem::size_of::<String>();
                total += bitmap.serialized_size();
                total += std::mem::size_of::<RoaringBitmap>();
            }
            // Inner HashMap per-entry overhead.
            total += value_map.len() * HASHMAP_ENTRY_OVERHEAD;
        }

        // Outer HashMap per-entry overhead.
        total += self.columns.len() * HASHMAP_ENTRY_OVERHEAD;

        total
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// The key a float value is indexed and looked up under. The engine compares
/// `-0.0` equal to `0.0`, and adding positive zero gives both the same text.
pub(crate) fn float_key<T: std::ops::Add<Output = T> + Default + ToString>(value: T) -> String {
    (value + T::default()).to_string()
}

/// Whether [`add_array_to_value_map`] can index a column of this type.
const fn is_indexable(data_type: &DataType) -> bool {
    matches!(
        data_type,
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

/// Read a u32 in little-endian from a reader.
fn read_u32_le<R: Read>(reader: &mut R) -> Result<u32> {
    let mut buf = [0u8; 4];
    reader.read_exact(&mut buf)?;
    Ok(u32::from_le_bytes(buf))
}

/// Read a length-prefixed UTF-8 string from a reader.
fn read_length_prefixed_string<R: Read>(reader: &mut R) -> Result<String> {
    let len = read_u32_le(reader)? as usize;
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf)?;
    String::from_utf8(buf).context("invalid UTF-8 in inverted index string")
}

/// Build an inverted index from record batches and write it to disk.
///
/// This is the canonical entry point for constructing and persisting an
/// inverted index during segment creation (both the offline segment writer
/// and the streaming ingestion flush path). `file_name` is the generation's
/// recorded sidecar name inside `segment_dir`.
pub fn build_and_write(
    segment_dir: &std::path::Path,
    batches: &[RecordBatch],
    columns: &[String],
    file_name: &str,
) -> Result<()> {
    let index = InvertedIndex::build(batches, columns)?;
    let final_path = segment_dir.join(file_name);
    let tmp_path = segment_dir.join(format!("{file_name}.tmp"));
    let mut file = std::fs::File::create(&tmp_path).with_context(|| {
        format!(
            "failed to create temp inverted index file: {}",
            tmp_path.display()
        )
    })?;
    index
        .write_to(&mut file)
        .context("failed to write inverted index")?;
    file.sync_all()
        .context("failed to fsync temp inverted index file")?;
    std::fs::rename(&tmp_path, &final_path).with_context(|| {
        format!(
            "failed to rename inverted index: {} -> {}",
            tmp_path.display(),
            final_path.display()
        )
    })?;
    Ok(())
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

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Float64Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use std::io::Cursor;
    use std::sync::Arc;

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("city", DataType::Utf8, true),
            Field::new("country", DataType::Utf8, true),
            Field::new("population", DataType::Int64, false),
            Field::new("area", DataType::Float64, false),
        ]))
    }

    fn make_batch(
        schema: &Arc<Schema>,
        cities: &[&str],
        countries: &[&str],
        pops: &[i64],
        areas: &[f64],
    ) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(StringArray::from(cities.to_vec())),
                Arc::new(StringArray::from(countries.to_vec())),
                Arc::new(Int64Array::from(pops.to_vec())),
                Arc::new(Float64Array::from(areas.to_vec())),
            ],
        )
        .expect("failed to create test batch")
    }

    #[test]
    fn build_creates_correct_bitmaps_for_string_columns() {
        let schema = test_schema();
        let batch = make_batch(
            &schema,
            &["NYC", "LA", "Berlin", "NYC"],
            &["US", "US", "DE", "US"],
            &[8_000_000, 4_000_000, 3_700_000, 8_000_000],
            &[783.0, 1302.0, 891.0, 783.0],
        );

        let index = InvertedIndex::build(&[batch], &["city".to_owned(), "country".to_owned()])
            .expect("build should succeed");

        // city = "NYC" -> rows 0, 3
        let nyc = index.lookup("city", "NYC").expect("NYC should be indexed");
        assert!(nyc.contains(0), "NYC should contain row 0");
        assert!(nyc.contains(3), "NYC should contain row 3");
        assert_eq!(nyc.len(), 2, "NYC should have 2 rows");

        // city = "LA" -> row 1
        let la = index.lookup("city", "LA").expect("LA should be indexed");
        assert!(la.contains(1));
        assert_eq!(la.len(), 1);

        // country = "US" -> rows 0, 1, 3
        let us = index.lookup("country", "US").expect("US should be indexed");
        assert_eq!(us.len(), 3);
        assert!(us.contains(0));
        assert!(us.contains(1));
        assert!(us.contains(3));

        // country = "DE" -> row 2
        let de = index.lookup("country", "DE").expect("DE should be indexed");
        assert_eq!(de.len(), 1);
        assert!(de.contains(2));
    }

    #[test]
    fn build_creates_correct_bitmaps_for_numeric_columns() {
        let schema = test_schema();
        let batch = make_batch(
            &schema,
            &["NYC", "LA", "Berlin"],
            &["US", "US", "DE"],
            &[8_000_000, 4_000_000, 8_000_000],
            &[783.0, 1302.0, 891.0],
        );

        let index = InvertedIndex::build(&[batch], &["population".to_owned()])
            .expect("build should succeed");

        // population = 8000000 -> rows 0, 2
        let pop = index
            .lookup("population", "8000000")
            .expect("8000000 should be indexed");
        assert_eq!(pop.len(), 2);
        assert!(pop.contains(0));
        assert!(pop.contains(2));

        // population = 4000000 -> row 1
        let pop4m = index
            .lookup("population", "4000000")
            .expect("4000000 should be indexed");
        assert_eq!(pop4m.len(), 1);
        assert!(pop4m.contains(1));
    }

    #[test]
    fn build_handles_multiple_batches() {
        let schema = test_schema();
        let batch1 = make_batch(
            &schema,
            &["NYC", "LA"],
            &["US", "US"],
            &[8_000_000, 4_000_000],
            &[783.0, 1302.0],
        );
        let batch2 = make_batch(
            &schema,
            &["Berlin", "NYC"],
            &["DE", "US"],
            &[3_700_000, 8_000_000],
            &[891.0, 783.0],
        );

        let index = InvertedIndex::build(
            &[batch1, batch2],
            &["city".to_owned(), "country".to_owned()],
        )
        .expect("build should succeed");

        // NYC appears at row 0 in batch1 and row 1 in batch2 (global row 3).
        let nyc = index.lookup("city", "NYC").expect("NYC should be indexed");
        assert_eq!(nyc.len(), 2);
        assert!(nyc.contains(0), "NYC row 0 from batch1");
        assert!(nyc.contains(3), "NYC row 3 from batch2");

        // Berlin at global row 2.
        let berlin = index
            .lookup("city", "Berlin")
            .expect("Berlin should be indexed");
        assert_eq!(berlin.len(), 1);
        assert!(berlin.contains(2));
    }

    #[test]
    fn build_handles_empty_batches() {
        let _schema = test_schema();
        let index = InvertedIndex::build(&[], &["city".to_owned()])
            .expect("build should succeed for empty batches");

        assert!(
            index.lookup("city", "anything").is_none(),
            "empty index should return None for any lookup"
        );
    }

    #[test]
    fn serialization_round_trip() {
        let schema = test_schema();
        let batch = make_batch(
            &schema,
            &["NYC", "LA", "Berlin", "NYC"],
            &["US", "US", "DE", "US"],
            &[8_000_000, 4_000_000, 3_700_000, 8_000_000],
            &[783.0, 1302.0, 891.0, 783.0],
        );

        let index = InvertedIndex::build(&[batch], &["city".to_owned(), "country".to_owned()])
            .expect("build should succeed");

        // Serialize
        let mut buf = Vec::new();
        index.write_to(&mut buf).expect("write_to should succeed");

        // Deserialize
        let mut cursor = Cursor::new(&buf);
        let restored = InvertedIndex::read_from(&mut cursor).expect("read_from should succeed");

        // Verify round-trip
        let nyc = restored
            .lookup("city", "NYC")
            .expect("NYC should exist after round-trip");
        assert_eq!(nyc.len(), 2);
        assert!(nyc.contains(0));
        assert!(nyc.contains(3));

        let us = restored
            .lookup("country", "US")
            .expect("US should exist after round-trip");
        assert_eq!(us.len(), 3);

        let de = restored
            .lookup("country", "DE")
            .expect("DE should exist after round-trip");
        assert_eq!(de.len(), 1);
        assert!(de.contains(2));
    }

    #[test]
    fn read_from_rejects_invalid_magic() {
        let bad_data = b"BADMG\x01\x00\x00\x00\x00";
        let mut cursor = Cursor::new(bad_data.as_ref());
        let result = InvertedIndex::read_from(&mut cursor);
        assert!(result.is_err(), "should reject invalid magic bytes");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("invalid inverted index magic"),
            "error should mention invalid magic, got: {err}"
        );
    }

    #[test]
    fn read_from_rejects_truncated_data() {
        // Valid magic but truncated after that.
        let mut buf = Vec::new();
        buf.extend_from_slice(MAGIC);
        // No column count follows — read should fail.
        let mut cursor = Cursor::new(&buf);
        let result = InvertedIndex::read_from(&mut cursor);
        assert!(result.is_err(), "should fail on truncated data after magic");
    }

    #[test]
    fn lookup_returns_none_for_missing_column() {
        let schema = test_schema();
        let batch = make_batch(&schema, &["NYC"], &["US"], &[8_000_000], &[783.0]);

        let index =
            InvertedIndex::build(&[batch], &["city".to_owned()]).expect("build should succeed");

        assert!(
            index.lookup("nonexistent", "NYC").is_none(),
            "lookup on non-indexed column should return None"
        );
    }

    #[test]
    fn lookup_returns_none_for_missing_value() {
        let schema = test_schema();
        let batch = make_batch(&schema, &["NYC"], &["US"], &[8_000_000], &[783.0]);

        let index =
            InvertedIndex::build(&[batch], &["city".to_owned()]).expect("build should succeed");

        assert!(
            index.lookup("city", "Tokyo").is_none(),
            "lookup for value not in index should return None"
        );
    }

    #[test]
    fn matching_rows_intersects_predicates() {
        let schema = test_schema();
        let batch = make_batch(
            &schema,
            &["NYC", "LA", "Berlin", "Chicago"],
            &["US", "US", "DE", "US"],
            &[8_000_000, 4_000_000, 3_700_000, 2_700_000],
            &[783.0, 1302.0, 891.0, 606.0],
        );

        let index = InvertedIndex::build(&[batch], &["city".to_owned(), "country".to_owned()])
            .expect("build should succeed");

        // Single predicate: country = "US" -> rows 0, 1, 3
        let result = index
            .matching_rows(&[("country", "US")])
            .expect("should return Some for indexed column");
        assert_eq!(result.len(), 3);

        // Two predicates: country = "US" AND city = "NYC" -> row 0
        let result = index
            .matching_rows(&[("country", "US"), ("city", "NYC")])
            .expect("should return Some for indexed columns");
        assert_eq!(result.len(), 1);
        assert!(result.contains(0));

        // Two predicates: country = "US" AND city = "Berlin" -> empty
        let result = index
            .matching_rows(&[("country", "US"), ("city", "Berlin")])
            .expect("should return Some for indexed columns");
        assert_eq!(result.len(), 0, "Berlin is not in US");
    }

    #[test]
    fn matching_rows_returns_none_for_non_indexed_column() {
        let schema = test_schema();
        let batch = make_batch(&schema, &["NYC"], &["US"], &[8_000_000], &[783.0]);

        let index =
            InvertedIndex::build(&[batch], &["city".to_owned()]).expect("build should succeed");

        let result = index.matching_rows(&[("country", "US")]);
        assert!(
            result.is_none(),
            "matching_rows should return None when a predicate column is not indexed"
        );
    }

    #[test]
    fn matching_rows_returns_empty_for_missing_value() {
        let schema = test_schema();
        let batch = make_batch(&schema, &["NYC"], &["US"], &[8_000_000], &[783.0]);

        let index =
            InvertedIndex::build(&[batch], &["city".to_owned()]).expect("build should succeed");

        let result = index
            .matching_rows(&[("city", "Tokyo")])
            .expect("should return Some (column is indexed)");
        assert_eq!(
            result.len(),
            0,
            "should return empty bitmap for value not in index"
        );
    }

    #[test]
    fn build_skips_non_existing_columns() {
        let schema = test_schema();
        let batch = make_batch(&schema, &["NYC"], &["US"], &[8_000_000], &[783.0]);

        let index = InvertedIndex::build(&[batch], &["city".to_owned(), "nonexistent".to_owned()])
            .expect("build should succeed");

        // "city" was indexed, "nonexistent" was skipped.
        assert!(index.lookup("city", "NYC").is_some());
        assert!(
            index.lookup("nonexistent", "anything").is_none(),
            "non-existing column should not be indexed"
        );
    }

    #[test]
    fn serialization_of_empty_index() {
        let index =
            InvertedIndex::build(&[], &["city".to_owned()]).expect("build empty should succeed");

        let mut buf = Vec::new();
        index
            .write_to(&mut buf)
            .expect("write empty should succeed");

        let mut cursor = Cursor::new(&buf);
        let restored = InvertedIndex::read_from(&mut cursor).expect("read empty should succeed");

        assert!(
            restored.indexed_columns().is_empty(),
            "restored empty index should have no columns"
        );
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
}
