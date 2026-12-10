//! Timestamp-precision bridging between `FlareDB`'s declared Arrow schema and the
//! Iceberg copy.
//!
//! Iceberg's spec has only microsecond and nanosecond timestamps; iceberg-rust
//! `b4c73df` rejects `Timestamp(Millisecond)` / `Timestamp(Second)` outright. But
//! `FlareDB` tables routinely declare millisecond timestamps (the Pinot ms-epoch
//! convention). The single-copy sealed-storage model writes the ONE copy through
//! Iceberg, so the sink must bridge the precision **at the Iceberg boundary**
//! without changing what queries see:
//!
//! - **write** (`ms → µs`): normalize the schema + cast the batches so Iceberg
//!   stores standard µs (lossless ×1000); record each downgraded column's
//!   whole declared schema in the
//!   [`PROP_DECLARED_SCHEMA`](crate::iceberg_sink::PROP_DECLARED_SCHEMA) table
//!   property.
//! - **read** (`µs → ms`): reconstruct the declared schema from that property and
//!   cast cold batches back, so `SELECT *` / aggregation stay ms-visible on the
//!   writer AND a reader with no local config.
//!
//! Design: `docs/archive/plans/2026-06-25-iceberg-timestamp-precision-design.md`.
//!
//! The same boundary bridges the scalar types Iceberg does not store as declared:
//! `Int8`/`Int16`/`UInt8`/`UInt16` are stored as `int`, `UInt32` as `long`,
//! `UInt64` as `decimal(20,0)` and `Date64` as `date`, each the nearest lossless
//! Iceberg type. Types that come back from Iceberg differently (`Utf8View`,
//! `LargeUtf8`, binary views, a timestamp timezone, list item names) are restored
//! the same way: the one property records the declared type of every column.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef, TimeUnit};

/// Precision of the `decimal` that stores a `UInt64` (`u64::MAX` has 20 digits).
const UINT64_DECIMAL_PRECISION: u8 = 20;

/// The single timestamp precision Iceberg uses for FlareDB-downgraded columns.
const ICEBERG_TS_UNIT: TimeUnit = TimeUnit::Microsecond;

/// Normalize an Arrow schema for the Iceberg copy.
///
/// Rewrites every timestamp column whose unit Iceberg cannot store (ms / second)
/// to µs, preserving name, nullability, timezone, and field metadata.
#[must_use]
pub fn normalize_arrow_schema_for_iceberg(schema: &ArrowSchema) -> ArrowSchema {
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| {
            if let DataType::Timestamp(TimeUnit::Millisecond | TimeUnit::Second, tz) = f.data_type()
            {
                return Arc::new(
                    Field::new(
                        f.name(),
                        DataType::Timestamp(ICEBERG_TS_UNIT, tz.clone()),
                        f.is_nullable(),
                    )
                    .with_metadata(f.metadata().clone()),
                );
            }
            f.clone()
        })
        .collect();
    ArrowSchema::new(fields).with_metadata(schema.metadata().clone())
}

/// The Iceberg storage type for a declared type Iceberg does not store as
/// declared, or `None` when the type is stored as itself.
const fn iceberg_storage_type(declared: &DataType) -> Option<DataType> {
    match declared {
        DataType::Int8 | DataType::Int16 | DataType::UInt8 | DataType::UInt16 => {
            Some(DataType::Int32)
        }
        DataType::UInt32 => Some(DataType::Int64),
        DataType::UInt64 => Some(DataType::Decimal128(UINT64_DECIMAL_PRECISION, 0)),
        DataType::Date64 => Some(DataType::Date32),
        _ => None,
    }
}

/// Normalize the scalar types Iceberg stores differently (see the module docs):
/// each such column is rewritten to its Iceberg storage type, name, nullability
/// and metadata kept.
#[must_use]
pub fn normalize_scalar_types_for_iceberg(schema: &ArrowSchema) -> ArrowSchema {
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| {
            if let Some(storage) = iceberg_storage_type(f.data_type()) {
                return Arc::new(
                    Field::new(f.name(), storage, f.is_nullable())
                        .with_metadata(f.metadata().clone()),
                );
            }
            f.clone()
        })
        .collect();
    ArrowSchema::new(fields).with_metadata(schema.metadata().clone())
}

/// Encode a declared schema for the `flaredb.declared_schema` table property: the
/// Arrow IPC schema message, hex encoded, so every type round-trips exactly.
///
/// # Errors
/// The schema cannot be written as IPC.
pub fn encode_declared_schema(schema: &ArrowSchema) -> Result<String> {
    let mut bytes = Vec::new();
    let mut writer = datafusion::arrow::ipc::writer::StreamWriter::try_new(&mut bytes, schema)
        .context("write the declared schema")?;
    writer.finish().context("finish the declared schema")?;
    drop(writer);
    Ok(bytes.iter().fold(String::new(), |mut out, byte| {
        use std::fmt::Write;
        write!(out, "{byte:02x}").expect("writing to a String cannot fail");
        out
    }))
}

fn decode_declared_schema(encoded: &str) -> Result<ArrowSchema> {
    anyhow::ensure!(
        encoded.len().is_multiple_of(2),
        "declared schema has an odd length"
    );
    let bytes = (0..encoded.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&encoded[i..i + 2], 16))
        .collect::<std::result::Result<Vec<u8>, _>>()
        .context("declared schema is not hex")?;
    let reader =
        datafusion::arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
            .context("read the declared schema")?;
    Ok(reader.schema().as_ref().clone())
}

/// Reconstruct `FlareDB`'s declared schema from an Iceberg-derived schema.
///
/// A table `FlareDB` created records its declared schema in the
/// `flaredb.declared_schema` property; every column then has exactly the declared
/// type, nested types included, with the field metadata (Iceberg field ids) of the
/// Iceberg-derived field.
///
/// # Errors
/// The property is missing (a table created before it existed must be recreated:
/// Iceberg alone would hand back other types), does not decode, or describes
/// other columns than the table has.
pub fn declared_schema<S: std::hash::BuildHasher>(
    schema: &ArrowSchema,
    properties: &HashMap<String, String, S>,
) -> Result<ArrowSchema> {
    let Some(encoded) = properties.get(crate::iceberg_sink::PROP_DECLARED_SCHEMA) else {
        anyhow::bail!(
            "the table was created before {}; recreate it",
            crate::iceberg_sink::PROP_DECLARED_SCHEMA
        );
    };
    let declared = decode_declared_schema(encoded)?;
    anyhow::ensure!(
        declared.fields().len() == schema.fields().len(),
        "the declared schema has {} columns, the table {}",
        declared.fields().len(),
        schema.fields().len()
    );
    let fields = declared
        .fields()
        .iter()
        .zip(schema.fields())
        .map(|(declared, stored)| {
            anyhow::ensure!(
                declared.name() == stored.name(),
                "the declared column '{}' is the table's '{}'",
                declared.name(),
                stored.name()
            );
            Ok(Arc::new(
                declared
                    .as_ref()
                    .clone()
                    .with_metadata(stored.metadata().clone()),
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(ArrowSchema::new(fields).with_metadata(schema.metadata().clone()))
}

/// [`declared_schema`] for a table that may not be `FlareDB`'s own: a foreign
/// Iceberg table has no recorded schema and is returned as Iceberg declares it.
///
/// # Errors
/// As [`declared_schema`], when the property is present.
pub fn declared_schema_if_recorded<S: std::hash::BuildHasher>(
    schema: &ArrowSchema,
    properties: &HashMap<String, String, S>,
) -> Result<ArrowSchema> {
    if properties.contains_key(crate::iceberg_sink::PROP_DECLARED_SCHEMA) {
        declared_schema(schema, properties)
    } else {
        Ok(schema.clone())
    }
}

/// Cast a batch column-wise to `target`, preserving `target` exactly.
///
/// Field ids, nullability, and metadata come from `target`. Columns whose type
/// already matches are reused zero-copy; only differing columns (here: timestamp
/// unit changes) are cast. Used for write (ms→µs) and read (µs→ms) at the Iceberg
/// boundary.
///
/// # Errors
/// A column count mismatch, an unsupported cast, or a `RecordBatch` schema
/// violation.
pub fn cast_batch_to_schema(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch> {
    if batch.num_columns() != target.fields().len() {
        anyhow::bail!(
            "cast_batch_to_schema: column count mismatch (batch {}, target {})",
            batch.num_columns(),
            target.fields().len()
        );
    }
    let columns = target
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let col = batch.column(i);
            if col.data_type() == field.data_type() {
                Ok(col.clone())
            } else {
                cast(col, field.data_type()).with_context(|| {
                    format!(
                        "cast column '{}' from {:?} to {:?}",
                        field.name(),
                        col.data_type(),
                        field.data_type()
                    )
                })
            }
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(target.clone(), columns).context("rebuild batch after cast")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tsfield(name: &str, unit: TimeUnit) -> Field {
        Field::new(name, DataType::Timestamp(unit, None), false)
    }

    #[test]
    fn normalize_downgrades_ms_and_second_only() {
        let schema = ArrowSchema::new(vec![
            Field::new("id", DataType::Utf8, false),
            tsfield("ms_col", TimeUnit::Millisecond),
            tsfield("s_col", TimeUnit::Second),
            tsfield("us_col", TimeUnit::Microsecond),
            tsfield("ns_col", TimeUnit::Nanosecond),
        ]);
        let norm = normalize_arrow_schema_for_iceberg(&schema);
        let micro = DataType::Timestamp(TimeUnit::Microsecond, None);
        assert_eq!(norm.field_with_name("ms_col").unwrap().data_type(), &micro);
        assert_eq!(norm.field_with_name("s_col").unwrap().data_type(), &micro);
        assert_eq!(norm.field_with_name("us_col").unwrap().data_type(), &micro);
        assert_eq!(
            norm.field_with_name("ns_col").unwrap().data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, None)
        );
    }

    fn properties(schema: &ArrowSchema) -> HashMap<String, String> {
        HashMap::from([(
            crate::iceberg_sink::PROP_DECLARED_SCHEMA.to_owned(),
            encode_declared_schema(schema).unwrap(),
        )])
    }

    /// What a declared schema becomes when Iceberg stores it and gives it back:
    /// the storage bridge, then the conversion to an Iceberg schema and back.
    fn through_iceberg(declared: &ArrowSchema) -> ArrowSchema {
        let stored =
            normalize_scalar_types_for_iceberg(&normalize_arrow_schema_for_iceberg(declared));
        let iceberg =
            iceberg::arrow::arrow_schema_to_schema_auto_assign_ids(&stored).expect("to Iceberg");
        ArrowSchema::try_from(&iceberg).expect("from Iceberg")
    }

    #[test]
    fn every_declared_type_comes_back_exactly_after_an_iceberg_round_trip() {
        let item = Arc::new(Field::new("item", DataType::Utf8, true));
        let declared = ArrowSchema::new(vec![
            Field::new("view", DataType::Utf8View, true),
            Field::new("large", DataType::LargeUtf8, true),
            Field::new("bin_view", DataType::BinaryView, true),
            Field::new("large_bin", DataType::LargeBinary, true),
            Field::new(
                "ms",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(
                "utc",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
            Field::new("tags", DataType::List(item), true),
            Field::new("small", DataType::Int16, false),
            Field::new("huge", DataType::UInt64, false),
            Field::new("day64", DataType::Date64, false),
        ]);
        let stored = through_iceberg(&declared);
        assert_ne!(
            stored.field_with_name("view").unwrap().data_type(),
            &DataType::Utf8View,
            "the premise: Iceberg alone does not give the declared type back"
        );
        let restored = declared_schema(&stored, &properties(&declared)).unwrap();
        for field in declared.fields() {
            let back = restored.field_with_name(field.name()).unwrap();
            assert_eq!(back.data_type(), field.data_type(), "{}", field.name());
            assert_eq!(back.is_nullable(), field.is_nullable(), "{}", field.name());
        }
    }

    #[test]
    fn a_flaredb_table_without_the_property_is_an_error_a_foreign_one_passes_through() {
        let schema = ArrowSchema::new(vec![tsfield("t", TimeUnit::Microsecond)]);
        let error = declared_schema(&schema, &HashMap::new()).unwrap_err();
        assert!(format!("{error:#}").contains("recreate it"), "{error:#}");
        assert_eq!(
            declared_schema_if_recorded(&schema, &HashMap::new()).unwrap(),
            schema
        );
    }

    #[test]
    fn a_declared_schema_for_other_columns_is_an_error() {
        let declared = ArrowSchema::new(vec![Field::new("a", DataType::Utf8View, true)]);
        let stored = ArrowSchema::new(vec![Field::new("b", DataType::Utf8, true)]);
        assert!(declared_schema(&stored, &properties(&declared)).is_err());
        let mut broken = properties(&declared);
        broken.insert(
            crate::iceberg_sink::PROP_DECLARED_SCHEMA.to_owned(),
            "zz".to_owned(),
        );
        assert!(declared_schema(&stored, &broken).is_err());
    }

    #[test]
    fn cast_batch_scales_ms_to_us_and_back_lossless() {
        use datafusion::arrow::array::{
            ArrayRef, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
        };

        let ms_schema: SchemaRef = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Utf8, false),
            tsfield("t", TimeUnit::Millisecond),
        ]));
        let us_schema: SchemaRef = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Utf8, false),
            tsfield("t", TimeUnit::Microsecond),
        ]));
        let ms_value = 1_700_000_000_123_i64;
        let batch = RecordBatch::try_new(
            Arc::clone(&ms_schema),
            vec![
                Arc::new(StringArray::from(vec!["a"])) as ArrayRef,
                Arc::new(TimestampMillisecondArray::from(vec![ms_value])) as ArrayRef,
            ],
        )
        .unwrap();

        let as_us = cast_batch_to_schema(&batch, &us_schema).unwrap();
        let us_col = as_us
            .column(1)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(us_col.value(0), ms_value * 1000);

        let back = cast_batch_to_schema(&as_us, &ms_schema).unwrap();
        let ms_col = back
            .column(1)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        assert_eq!(ms_col.value(0), ms_value, "round-trip is lossless");
    }
}
