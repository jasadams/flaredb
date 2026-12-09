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
//!   original unit in the [`PROP_TS_UNITS`](crate::iceberg_sink::PROP_TS_UNITS)
//!   table property.
//! - **read** (`µs → ms`): reconstruct the declared schema from that property and
//!   cast cold batches back, so `SELECT *` / aggregation stay ms-visible on the
//!   writer AND a reader with no local config.
//!
//! Design: `docs/archive/plans/2026-06-25-iceberg-timestamp-precision-design.md`.
//!
//! The same boundary bridges the scalar types Iceberg does not store as declared:
//! `Int8`/`Int16`/`UInt8`/`UInt16` are stored as `int`, `UInt32` as `long`,
//! `UInt64` as `decimal(20,0)` and `Date64` as `date`, each the nearest lossless
//! Iceberg type. The declared Arrow type of every such column is recorded in the
//! [`PROP_ARROW_TYPES`](crate::iceberg_sink::PROP_ARROW_TYPES) table property, so
//! reads return the declared type.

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

/// Render a [`TimeUnit`] for the `flaredb.ts_units` property.
const fn unit_str(unit: TimeUnit) -> &'static str {
    match unit {
        TimeUnit::Second => "s",
        TimeUnit::Millisecond => "ms",
        TimeUnit::Microsecond => "us",
        TimeUnit::Nanosecond => "ns",
    }
}

/// Parse a `flaredb.ts_units` unit token back to a [`TimeUnit`].
fn parse_unit(token: &str) -> Option<TimeUnit> {
    match token {
        "s" => Some(TimeUnit::Second),
        "ms" => Some(TimeUnit::Millisecond),
        "us" => Some(TimeUnit::Microsecond),
        "ns" => Some(TimeUnit::Nanosecond),
        _ => None,
    }
}

/// Normalize an Arrow schema for the Iceberg copy.
///
/// Rewrites every timestamp column whose unit Iceberg cannot store (ms / second)
/// to µs, preserving name, nullability, timezone, and field metadata. Returns the
/// normalized schema and the list of `(column, original_unit)` overrides (empty
/// when nothing was downgraded).
#[must_use]
pub fn normalize_arrow_schema_for_iceberg(
    schema: &ArrowSchema,
) -> (ArrowSchema, Vec<(String, TimeUnit)>) {
    let mut overrides = Vec::new();
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| {
            if let DataType::Timestamp(unit, tz) = f.data_type()
                && matches!(unit, TimeUnit::Millisecond | TimeUnit::Second)
            {
                overrides.push((f.name().clone(), *unit));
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
    (
        ArrowSchema::new(fields).with_metadata(schema.metadata().clone()),
        overrides,
    )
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

/// Normalize the scalar types Iceberg stores differently (see the module docs).
///
/// Returns the schema with each such column rewritten to its Iceberg storage
/// type (name, nullability and metadata kept) and the `(column, declared type)`
/// list to record in the `flaredb.arrow_types` property (empty when nothing was
/// rewritten).
#[must_use]
pub fn normalize_scalar_types_for_iceberg(
    schema: &ArrowSchema,
) -> (ArrowSchema, Vec<(String, DataType)>) {
    let mut overrides = Vec::new();
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| {
            if let Some(storage) = iceberg_storage_type(f.data_type()) {
                overrides.push((f.name().clone(), f.data_type().clone()));
                return Arc::new(
                    Field::new(f.name(), storage, f.is_nullable())
                        .with_metadata(f.metadata().clone()),
                );
            }
            f.clone()
        })
        .collect();
    (
        ArrowSchema::new(fields).with_metadata(schema.metadata().clone()),
        overrides,
    )
}

/// The declared types [`encode_arrow_types`] can record: exactly the types
/// [`iceberg_storage_type`] rewrites.
fn parse_declared_type(token: &str) -> Option<DataType> {
    match token {
        "Int8" => Some(DataType::Int8),
        "Int16" => Some(DataType::Int16),
        "UInt8" => Some(DataType::UInt8),
        "UInt16" => Some(DataType::UInt16),
        "UInt32" => Some(DataType::UInt32),
        "UInt64" => Some(DataType::UInt64),
        "Date64" => Some(DataType::Date64),
        _ => None,
    }
}

/// Encode declared-type overrides for the `flaredb.arrow_types` table property
/// (`col=Type` comma list, e.g. `region=Int16,huge=UInt64`).
#[must_use]
pub fn encode_arrow_types(overrides: &[(String, DataType)]) -> String {
    overrides
        .iter()
        .map(|(col, declared)| format!("{col}={declared}"))
        .collect::<Vec<_>>()
        .join(",")
}

/// Decode a `flaredb.arrow_types` property into a `column → declared type` map.
/// Malformed entries are skipped (the property is FlareDB-written).
#[must_use]
pub fn decode_arrow_types(encoded: &str) -> HashMap<String, DataType> {
    encoded
        .split(',')
        .filter(|s| !s.is_empty())
        .filter_map(|entry| {
            let (col, declared) = entry.rsplit_once('=')?;
            Some((col.to_owned(), parse_declared_type(declared)?))
        })
        .collect()
}

/// Reconstruct `FlareDB`'s declared schema from an Iceberg-derived schema.
///
/// Uses the table's properties: restores timestamp units (`flaredb.ts_units`)
/// and the declared scalar types (`flaredb.arrow_types`). Every other column
/// passes through unchanged.
#[must_use]
pub fn declared_schema<S: std::hash::BuildHasher>(
    schema: &ArrowSchema,
    properties: &HashMap<String, String, S>,
) -> ArrowSchema {
    let with_units = properties
        .get(crate::iceberg_sink::PROP_TS_UNITS)
        .map_or_else(
            || schema.clone(),
            |units| denormalize_arrow_schema(schema, units),
        );
    let Some(encoded) = properties.get(crate::iceberg_sink::PROP_ARROW_TYPES) else {
        return with_units;
    };
    let types = decode_arrow_types(encoded);
    let fields: Vec<Arc<Field>> = with_units
        .fields()
        .iter()
        .map(|f| {
            types.get(f.name()).map_or_else(
                || f.clone(),
                |declared| {
                    Arc::new(
                        Field::new(f.name(), declared.clone(), f.is_nullable())
                            .with_metadata(f.metadata().clone()),
                    )
                },
            )
        })
        .collect();
    ArrowSchema::new(fields).with_metadata(with_units.metadata().clone())
}

/// Encode timestamp-unit overrides for the `flaredb.ts_units` table property
/// (`col=unit` comma list, e.g. `event_time=ms,start_time=ms`).
#[must_use]
pub fn encode_ts_units(overrides: &[(String, TimeUnit)]) -> String {
    overrides
        .iter()
        .map(|(col, unit)| format!("{col}={}", unit_str(*unit)))
        .collect::<Vec<_>>()
        .join(",")
}

/// Decode a `flaredb.ts_units` property into a `column → original unit` map.
/// Malformed entries are skipped (defensive; the property is FlareDB-written).
#[must_use]
pub fn decode_ts_units(encoded: &str) -> HashMap<String, TimeUnit> {
    encoded
        .split(',')
        .filter(|s| !s.is_empty())
        .filter_map(|entry| {
            let (col, unit) = entry.rsplit_once('=')?;
            Some((col.to_owned(), parse_unit(unit)?))
        })
        .collect()
}

/// Reconstruct `FlareDB`'s declared schema from an Iceberg-derived (µs) schema.
///
/// Using the `flaredb.ts_units` property, each recorded column's timestamp unit is
/// restored (timezone, nullability, and metadata preserved). Columns absent from
/// the property pass through unchanged (genuinely µs/ns).
#[must_use]
pub fn denormalize_arrow_schema(schema: &ArrowSchema, ts_units: &str) -> ArrowSchema {
    let units = decode_ts_units(ts_units);
    if units.is_empty() {
        return schema.clone();
    }
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| {
            if let DataType::Timestamp(_, tz) = f.data_type()
                && let Some(unit) = units.get(f.name())
            {
                return Arc::new(
                    Field::new(
                        f.name(),
                        DataType::Timestamp(*unit, tz.clone()),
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
        let (norm, overrides) = normalize_arrow_schema_for_iceberg(&schema);
        // ms + second become µs; µs + ns pass through.
        assert_eq!(
            norm.field_with_name("ms_col").unwrap().data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert_eq!(
            norm.field_with_name("s_col").unwrap().data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert_eq!(
            norm.field_with_name("us_col").unwrap().data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert_eq!(
            norm.field_with_name("ns_col").unwrap().data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, None)
        );
        assert_eq!(
            overrides,
            vec![
                ("ms_col".to_owned(), TimeUnit::Millisecond),
                ("s_col".to_owned(), TimeUnit::Second),
            ]
        );
    }

    #[test]
    fn ts_units_round_trip_and_denormalize() {
        let schema = ArrowSchema::new(vec![
            Field::new("id", DataType::Utf8, false),
            tsfield("ms_col", TimeUnit::Millisecond),
            tsfield("us_col", TimeUnit::Microsecond),
        ]);
        let (norm, overrides) = normalize_arrow_schema_for_iceberg(&schema);
        let encoded = encode_ts_units(&overrides);
        assert_eq!(encoded, "ms_col=ms");
        // Round-trip the Iceberg (µs) schema back to the declared schema.
        let restored = denormalize_arrow_schema(&norm, &encoded);
        assert_eq!(
            restored.field_with_name("ms_col").unwrap().data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, None),
            "ms restored"
        );
        assert_eq!(
            restored.field_with_name("us_col").unwrap().data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None),
            "genuine µs untouched"
        );
    }

    #[test]
    fn denormalize_empty_property_is_identity() {
        let schema = ArrowSchema::new(vec![tsfield("us_col", TimeUnit::Microsecond)]);
        assert_eq!(denormalize_arrow_schema(&schema, ""), schema);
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
