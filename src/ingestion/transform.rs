// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Ingestion transform functions — derive new columns from existing columns
//! during batch or streaming ingestion.
//!
//! Derived columns are appended to the record batch schema and become available
//! as regular columns for star-tree dimensions, queries, and filtering.

use std::sync::Arc;

use anyhow::{Context, Result, bail};
use chrono::DateTime;
use datafusion::arrow::array::{Array, ArrayRef, Date32Array, RecordBatch, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use serde::{Deserialize, Serialize};

/// Which transformation to apply when deriving a column from a source timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TransformFunction {
    /// Extract the date portion as a `YYYY-MM-DD` string from a timestamp column.
    DateFromTimestamp,
    /// Extract date and hour as `YYYY-MM-DD HH` from a timestamp column.
    HourFromTimestamp,
    /// Extract the date as `YYYY-MM-DD` from a string column (first 10 characters).
    DateFromString,
    /// Extract date+hour as `YYYY-MM-DD HH` from a string column (first 13 characters).
    HourFromString,
}

impl TransformFunction {
    /// Whether this transform's output format supports range comparison.
    ///
    /// Range-translatable transforms produce monotonically ordered output
    /// with respect to the source timestamp. This means if `ts1 >= ts2`,
    /// then `transform(ts1) >= transform(ts2)` lexicographically.
    pub const fn is_range_translatable(&self) -> bool {
        matches!(
            self,
            Self::DateFromTimestamp
                | Self::DateFromString
                | Self::HourFromString
                | Self::HourFromTimestamp
        )
    }
}

/// Translate a timestamp literal value to the derived dimension value
/// that would be produced by the given transform function.
///
/// Used by the optimizer to translate range predicates on source columns
/// (e.g., `event_time >= '2026-05-25 14:30:00'`) to predicates on derived
/// dimension columns (e.g., `event_date >= '2026-05-25'`).
///
/// Supports:
/// - Millisecond epoch integers (e.g., `"1748617381000"`)
/// - ISO timestamp strings (e.g., `"2026-05-25 14:30:00.000"` or `"2026-05-25T14:30:00"`)
///
/// Returns `None` if the literal cannot be parsed or the function isn't
/// range-translatable.
pub fn translate_literal_to_dimension(
    literal: &str,
    function: TransformFunction,
) -> Option<String> {
    if !function.is_range_translatable() {
        return None;
    }

    match function {
        TransformFunction::DateFromTimestamp => {
            // Try epoch millis first, then ISO timestamp formats.
            let dt = parse_literal_to_datetime(literal)?;
            Some(dt.format("%Y-%m-%d").to_string())
        }
        TransformFunction::DateFromString => {
            // Same as the transform: take first 10 chars.
            if literal.len() >= 10 {
                Some(literal[..10].to_owned())
            } else {
                Some(literal.to_owned())
            }
        }
        TransformFunction::HourFromString => {
            // Same as the transform: take first 13 chars.
            if literal.len() >= 13 {
                Some(literal[..13].to_owned())
            } else {
                Some(literal.to_owned())
            }
        }
        TransformFunction::HourFromTimestamp => {
            let dt = parse_literal_to_datetime(literal)?;
            Some(dt.format("%Y-%m-%d %H").to_string())
        }
    }
}

/// Parse a literal string as a `NaiveDateTime`, trying epoch millis first,
/// then common ISO timestamp formats.
fn parse_literal_to_datetime(literal: &str) -> Option<chrono::NaiveDateTime> {
    use chrono::NaiveDateTime;

    // Try epoch millis (e.g., "1748617381000").
    if let Ok(millis) = literal.parse::<i64>() {
        return millis_to_datetime(millis).ok();
    }

    // Try common ISO timestamp formats.
    // Date-only ("%Y-%m-%d") is intentionally omitted: NaiveDateTime
    // requires a time component. Date-only input is handled by the
    // NaiveDate fallback below.
    let formats = [
        "%Y-%m-%d %H:%M:%S%.f", // "2026-05-25 14:30:00.000"
        "%Y-%m-%d %H:%M:%S",    // "2026-05-25 14:30:00"
        "%Y-%m-%dT%H:%M:%S%.f", // "2026-05-25T14:30:00.000"
        "%Y-%m-%dT%H:%M:%S",    // "2026-05-25T14:30:00"
    ];

    for fmt in &formats {
        if let Ok(dt) = NaiveDateTime::parse_from_str(literal, fmt) {
            return Some(dt);
        }
    }

    // Try date-only format, which NaiveDateTime::parse_from_str won't handle,
    // but NaiveDate will.
    if let Ok(date) = chrono::NaiveDate::parse_from_str(literal, "%Y-%m-%d") {
        return date.and_hms_opt(0, 0, 0);
    }

    None
}

/// Configuration for a single derived column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransformConfig {
    /// Name of the existing source column (must be a timestamp-like type).
    pub source_column: String,
    /// Name of the new derived column to create.
    pub derived_column: String,
    /// The function to apply.
    pub function: TransformFunction,
}

// ---------------------------------------------------------------------------
// Validation
// ---------------------------------------------------------------------------

/// Returns `true` if `dt` is a type we can extract date/hour from.
const fn is_timestamp_compatible(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Timestamp(_, _) | DataType::Date32 | DataType::Date64 | DataType::Int64
    )
}

/// Validate transform configs against a schema.
///
/// Checks:
/// - Source column exists in the schema.
/// - Source column has a timestamp-compatible type.
/// - Derived column name does not collide with existing schema fields.
/// - Derived column names are unique across all transform configs.
pub fn validate_transforms(transforms: &[TransformConfig], schema: &Schema) -> Result<()> {
    let mut seen_derived: Vec<&str> = Vec::with_capacity(transforms.len());

    for tc in transforms {
        // Source column must exist.
        let field = schema.field_with_name(&tc.source_column).with_context(|| {
            format!(
                "transform source column '{}' not found in schema",
                tc.source_column
            )
        })?;

        // Validate source column type is compatible with the function.
        let type_ok = match tc.function {
            TransformFunction::DateFromTimestamp | TransformFunction::HourFromTimestamp => {
                is_timestamp_compatible(field.data_type())
            }
            TransformFunction::DateFromString | TransformFunction::HourFromString => {
                matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8)
            }
        };
        if !type_ok {
            bail!(
                "transform source column '{}' has type {} which is not compatible \
                 with function {:?}",
                tc.source_column,
                field.data_type(),
                tc.function
            );
        }

        // Derived column must not collide with an existing field.
        if schema.field_with_name(&tc.derived_column).is_ok() {
            bail!(
                "transform derived column '{}' conflicts with existing column in schema",
                tc.derived_column
            );
        }

        // Derived column names must be unique across transforms.
        if seen_derived.contains(&tc.derived_column.as_str()) {
            bail!(
                "duplicate derived column name '{}' in transform configs",
                tc.derived_column
            );
        }
        seen_derived.push(&tc.derived_column);
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Schema computation
// ---------------------------------------------------------------------------

/// Compute the full schema including derived columns.
///
/// Appends a `Utf8` field for each transform config to the base schema.
pub fn compute_full_schema(base_schema: &Schema, transforms: &[TransformConfig]) -> Schema {
    let mut fields: Vec<Arc<Field>> = base_schema.fields().iter().map(Arc::clone).collect();
    for tc in transforms {
        fields.push(Arc::new(Field::new(
            &tc.derived_column,
            DataType::Utf8,
            true,
        )));
    }
    Schema::new(fields)
}

// ---------------------------------------------------------------------------
// Transform application
// ---------------------------------------------------------------------------

/// Convert an epoch-milliseconds value to a `NaiveDateTime`.
fn millis_to_datetime(millis: i64) -> Result<chrono::NaiveDateTime> {
    let secs = millis.div_euclid(1000);
    // rem_euclid(1000) is always in 0..=999, so the cast to u32 is safe.
    #[allow(clippy::cast_possible_truncation)]
    let nsecs = millis.rem_euclid(1000) as u32 * 1_000_000;
    DateTime::from_timestamp(secs, nsecs)
        .map(|dt| dt.naive_utc())
        .with_context(|| format!("timestamp value {millis} ms is out of representable range"))
}

/// Downcast an Arrow array and collect nullable values, applying a conversion
/// function to each non-null element.
fn collect_nullable<A, F>(column: &dyn Array, convert: F) -> Result<Vec<Option<i64>>>
where
    A: 'static,
    F: Fn(&A, usize) -> i64,
{
    let arr = column
        .as_any()
        .downcast_ref::<A>()
        .with_context(|| format!("failed to downcast {}", column.data_type()))?;
    let len = column.len();
    let mut result = Vec::with_capacity(len);
    for i in 0..len {
        if column.is_null(i) {
            result.push(None);
        } else {
            result.push(Some(convert(arr, i)));
        }
    }
    Ok(result)
}

/// Extract epoch-milliseconds values from an Arrow column.
///
/// Supports: `Timestamp(Millisecond, _)`, `Timestamp(Microsecond, _)`,
/// `Timestamp(Second, _)`, `Timestamp(Nanosecond, _)`, `Date32`, `Date64`,
/// `Int64`.
fn extract_millis(column: &dyn Array) -> Result<Vec<Option<i64>>> {
    use datafusion::arrow::array::{
        Date64Array, Int64Array, TimestampMicrosecondArray, TimestampMillisecondArray,
        TimestampNanosecondArray, TimestampSecondArray,
    };

    match column.data_type() {
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            collect_nullable::<TimestampMillisecondArray, _>(
                column,
                TimestampMillisecondArray::value,
            )
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            collect_nullable::<TimestampMicrosecondArray, _>(column, |a, i| a.value(i) / 1000)
        }
        DataType::Timestamp(TimeUnit::Second, _) => {
            collect_nullable::<TimestampSecondArray, _>(column, |a, i| a.value(i) * 1000)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            collect_nullable::<TimestampNanosecondArray, _>(column, |a, i| a.value(i) / 1_000_000)
        }
        DataType::Date32 => {
            collect_nullable::<Date32Array, _>(column, |a, i| i64::from(a.value(i)) * 86_400_000)
        }
        DataType::Date64 => collect_nullable::<Date64Array, _>(column, Date64Array::value),
        DataType::Int64 => collect_nullable::<Int64Array, _>(column, Int64Array::value),
        other => {
            bail!("unsupported data type for timestamp extraction: {other}");
        }
    }
}

/// Derive a single column by applying a `TransformFunction` to epoch-millis values.
fn derive_column_from_millis(
    millis: &[Option<i64>],
    function: TransformFunction,
) -> Result<ArrayRef> {
    let mut builder = StringBuilder::with_capacity(millis.len(), millis.len() * 10);

    for &opt_ms in millis {
        match opt_ms {
            None => builder.append_null(),
            Some(ms) => {
                let dt = millis_to_datetime(ms)?;
                match function {
                    TransformFunction::DateFromTimestamp => {
                        builder.append_value(dt.format("%Y-%m-%d").to_string());
                    }
                    TransformFunction::HourFromTimestamp => {
                        builder.append_value(dt.format("%Y-%m-%d %H").to_string());
                    }
                    TransformFunction::DateFromString | TransformFunction::HourFromString => {
                        unreachable!("string functions should not use millis path")
                    }
                }
            }
        }
    }

    Ok(Arc::new(builder.finish()))
}

/// Derive a column by extracting a substring from a Utf8 source column.
fn derive_column_from_string(source: &dyn Array, function: TransformFunction) -> Result<ArrayRef> {
    let str_array = source
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .context("expected StringArray for string-based transform")?;

    let len = match function {
        TransformFunction::DateFromString => 10,
        TransformFunction::HourFromString => 13,
        _ => unreachable!("timestamp functions should not use string path"),
    };

    let mut builder = StringBuilder::with_capacity(str_array.len(), str_array.len() * len);

    for i in 0..str_array.len() {
        if str_array.is_null(i) {
            builder.append_null();
        } else {
            let val = str_array.value(i);
            if val.len() >= len {
                builder.append_value(&val[..len]);
            } else {
                builder.append_value(val);
            }
        }
    }

    Ok(Arc::new(builder.finish()))
}

/// Apply transform configs to a `RecordBatch`, appending derived columns.
///
/// For each transform config, extracts the source column, derives a new `Utf8`
/// column, and appends it. Returns a new `RecordBatch` with the extended schema.
///
/// Returns the original batch unchanged if `transforms` is empty.
pub fn apply_transforms(
    batch: &RecordBatch,
    transforms: &[TransformConfig],
) -> Result<RecordBatch> {
    if transforms.is_empty() {
        return Ok(batch.clone());
    }

    let base_schema = batch.schema();
    let full_schema = Arc::new(compute_full_schema(&base_schema, transforms));

    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();

    for tc in transforms {
        let col_idx = base_schema
            .index_of(&tc.source_column)
            .with_context(|| format!("source column '{}' not found in batch", tc.source_column))?;
        let source_col = batch.column(col_idx);

        let derived = match tc.function {
            TransformFunction::DateFromTimestamp | TransformFunction::HourFromTimestamp => {
                let millis = extract_millis(source_col.as_ref())?;
                derive_column_from_millis(&millis, tc.function)?
            }
            TransformFunction::DateFromString | TransformFunction::HourFromString => {
                derive_column_from_string(source_col.as_ref(), tc.function)?
            }
        };
        columns.push(derived);
    }

    RecordBatch::try_new(full_schema, columns)
        .context("failed to create RecordBatch with derived columns")
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{
        Date64Array, Int64Array, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
        TimestampSecondArray,
    };
    use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};

    /// Helper: create a schema with a `TimestampMillisecond` column.
    fn ts_millis_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "event_time",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
        ]))
    }

    /// Helper: create a batch with an id + timestamp-millis column.
    fn make_ts_millis_batch(schema: &SchemaRef, ids: &[i64], ts_millis: &[i64]) -> RecordBatch {
        let id_arr = Int64Array::from(ids.to_vec());
        let ts_arr = TimestampMillisecondArray::from(ts_millis.to_vec());
        RecordBatch::try_new(Arc::clone(schema), vec![Arc::new(id_arr), Arc::new(ts_arr)])
            .expect("failed to create test batch")
    }

    // -- DateFromTimestamp on TimestampMillisecond --

    #[test]
    fn date_from_timestamp_millis() {
        let schema = ts_millis_schema();
        // 2026-05-29T10:30:00Z = 1780050600000 ms
        // 2026-05-30T10:30:00Z = 1780137000000 ms
        let batch = make_ts_millis_batch(&schema, &[1, 2], &[1_780_050_600_000, 1_780_137_000_000]);

        let transforms = vec![TransformConfig {
            source_column: "event_time".to_owned(),
            derived_column: "event_date".to_owned(),
            function: TransformFunction::DateFromTimestamp,
        }];

        let result = apply_transforms(&batch, &transforms).expect("should succeed");

        assert_eq!(
            result.num_columns(),
            3,
            "should have 3 columns after transform"
        );
        assert_eq!(result.schema().field(2).name(), "event_date");
        assert_eq!(*result.schema().field(2).data_type(), DataType::Utf8);

        let date_col = result
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("derived column should be StringArray");
        assert_eq!(date_col.value(0), "2026-05-29");
        assert_eq!(date_col.value(1), "2026-05-30");
    }

    // -- HourFromTimestamp on TimestampMillisecond --

    #[test]
    fn hour_from_timestamp_millis() {
        let schema = ts_millis_schema();
        // 2026-05-29T10:30:00Z = 1780050600000 ms
        // 2026-05-29T23:15:00Z = 1780096500000 ms
        let batch = make_ts_millis_batch(&schema, &[1, 2], &[1_780_050_600_000, 1_780_096_500_000]);

        let transforms = vec![TransformConfig {
            source_column: "event_time".to_owned(),
            derived_column: "event_hour".to_owned(),
            function: TransformFunction::HourFromTimestamp,
        }];

        let result = apply_transforms(&batch, &transforms).expect("should succeed");

        let hour_col = result
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("derived column should be StringArray");
        assert_eq!(hour_col.value(0), "2026-05-29 10");
        assert_eq!(hour_col.value(1), "2026-05-29 23");
    }

    // -- Both transforms on the same source column --

    #[test]
    fn both_transforms_same_source() {
        let schema = ts_millis_schema();
        // 2026-05-29T14:00:00Z = 1780063200000 ms
        let batch = make_ts_millis_batch(&schema, &[1], &[1_780_063_200_000]);

        let transforms = vec![
            TransformConfig {
                source_column: "event_time".to_owned(),
                derived_column: "event_date".to_owned(),
                function: TransformFunction::DateFromTimestamp,
            },
            TransformConfig {
                source_column: "event_time".to_owned(),
                derived_column: "event_hour".to_owned(),
                function: TransformFunction::HourFromTimestamp,
            },
        ];

        let result = apply_transforms(&batch, &transforms).expect("should succeed");

        assert_eq!(
            result.num_columns(),
            4,
            "id + event_time + event_date + event_hour"
        );

        let date_col = result
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("date column");
        let hour_col = result
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("hour column");

        assert_eq!(date_col.value(0), "2026-05-29");
        assert_eq!(hour_col.value(0), "2026-05-29 14");
    }

    // -- Validation: non-existent source column --

    #[test]
    fn validate_rejects_nonexistent_source() {
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);

        let transforms = vec![TransformConfig {
            source_column: "nonexistent".to_owned(),
            derived_column: "out".to_owned(),
            function: TransformFunction::DateFromTimestamp,
        }];

        let result = validate_transforms(&transforms, &schema);
        assert!(result.is_err(), "should reject non-existent source column");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("not found in schema"),
            "error should mention 'not found in schema', got: {err}"
        );
    }

    // -- Validation: duplicate derived column name --

    #[test]
    fn validate_rejects_duplicate_derived_name() {
        let schema = Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        )]);

        let transforms = vec![
            TransformConfig {
                source_column: "ts".to_owned(),
                derived_column: "dup".to_owned(),
                function: TransformFunction::DateFromTimestamp,
            },
            TransformConfig {
                source_column: "ts".to_owned(),
                derived_column: "dup".to_owned(),
                function: TransformFunction::HourFromTimestamp,
            },
        ];

        let result = validate_transforms(&transforms, &schema);
        assert!(
            result.is_err(),
            "should reject duplicate derived column names"
        );
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("duplicate derived column name"),
            "error should mention duplicate, got: {err}"
        );
    }

    // -- Validation: derived column conflicts with existing column --

    #[test]
    fn validate_rejects_derived_conflicting_with_existing() {
        let schema = Schema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("id", DataType::Int64, false),
        ]);

        let transforms = vec![TransformConfig {
            source_column: "ts".to_owned(),
            derived_column: "id".to_owned(), // conflicts with existing "id"
            function: TransformFunction::DateFromTimestamp,
        }];

        let result = validate_transforms(&transforms, &schema);
        assert!(
            result.is_err(),
            "should reject derived column that conflicts with existing"
        );
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("conflicts with existing column"),
            "error should mention conflict, got: {err}"
        );
    }

    // -- Validation: source column not timestamp-compatible --

    #[test]
    fn validate_rejects_non_timestamp_source() {
        let schema = Schema::new(vec![Field::new("name", DataType::Utf8, false)]);

        let transforms = vec![TransformConfig {
            source_column: "name".to_owned(),
            derived_column: "out".to_owned(),
            function: TransformFunction::DateFromTimestamp,
        }];

        let result = validate_transforms(&transforms, &schema);
        assert!(result.is_err(), "should reject non-timestamp source column");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("not compatible"),
            "error should mention incompatibility, got: {err}"
        );
    }

    // -- TimestampMicrosecond source --

    #[test]
    fn date_from_timestamp_microsecond() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        )]));
        // 2026-05-29T10:30:00Z in microseconds
        let ts_arr = TimestampMicrosecondArray::from(vec![1_780_050_600_000_000i64]);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ts_arr)])
            .expect("create batch");

        let transforms = vec![TransformConfig {
            source_column: "ts".to_owned(),
            derived_column: "d".to_owned(),
            function: TransformFunction::DateFromTimestamp,
        }];

        let result = apply_transforms(&batch, &transforms).expect("should succeed");
        let col = result
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        assert_eq!(col.value(0), "2026-05-29");
    }

    // -- TimestampSecond source --

    #[test]
    fn hour_from_timestamp_second() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Second, None),
            false,
        )]));
        // 2026-05-29T23:15:00Z in seconds
        let ts_arr = TimestampSecondArray::from(vec![1_780_096_500i64]);
        let batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ts_arr)]).expect("batch");

        let transforms = vec![TransformConfig {
            source_column: "ts".to_owned(),
            derived_column: "h".to_owned(),
            function: TransformFunction::HourFromTimestamp,
        }];

        let result = apply_transforms(&batch, &transforms).expect("should succeed");
        let col = result
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        assert_eq!(col.value(0), "2026-05-29 23");
    }

    // -- Date64 source --

    #[test]
    fn date_from_date64() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "d64",
            DataType::Date64,
            false,
        )]));
        // 2026-05-29T00:00:00Z = 1780012800000 ms (midnight UTC)
        let arr = Date64Array::from(vec![1_780_012_800_000i64]);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)]).expect("batch");

        let transforms = vec![TransformConfig {
            source_column: "d64".to_owned(),
            derived_column: "out".to_owned(),
            function: TransformFunction::DateFromTimestamp,
        }];

        let result = apply_transforms(&batch, &transforms).expect("should succeed");
        let col = result
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        assert_eq!(col.value(0), "2026-05-29");
    }

    // -- Date32 source --

    #[test]
    fn date_from_date32() {
        use datafusion::arrow::array::Date32Array;

        let schema = Arc::new(Schema::new(vec![Field::new(
            "d32",
            DataType::Date32,
            false,
        )]));
        // Date32 stores days since epoch. 2026-05-29 = 20602 days since 1970-01-01.
        let arr = Date32Array::from(vec![20_602i32]);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)]).expect("batch");

        let transforms = vec![TransformConfig {
            source_column: "d32".to_owned(),
            derived_column: "out".to_owned(),
            function: TransformFunction::DateFromTimestamp,
        }];

        let result = apply_transforms(&batch, &transforms).expect("should succeed");
        let col = result
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        assert_eq!(col.value(0), "2026-05-29");
    }

    // -- Int64 (epoch millis) source --

    #[test]
    fn date_from_int64_epoch_millis() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "epoch_ms",
            DataType::Int64,
            false,
        )]));
        // 2026-05-29T10:30:00Z = 1780050600000 ms
        let arr = Int64Array::from(vec![1_780_050_600_000i64]);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)]).expect("batch");

        let transforms = vec![TransformConfig {
            source_column: "epoch_ms".to_owned(),
            derived_column: "event_date".to_owned(),
            function: TransformFunction::DateFromTimestamp,
        }];

        let result = apply_transforms(&batch, &transforms).expect("should succeed");
        let col = result
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        assert_eq!(col.value(0), "2026-05-29");
    }

    // -- Empty batch --

    #[test]
    fn apply_transforms_on_empty_batch() {
        let schema = ts_millis_schema();
        let batch = RecordBatch::new_empty(Arc::clone(&schema));

        let transforms = vec![TransformConfig {
            source_column: "event_time".to_owned(),
            derived_column: "event_date".to_owned(),
            function: TransformFunction::DateFromTimestamp,
        }];

        let result = apply_transforms(&batch, &transforms).expect("should succeed");
        assert_eq!(result.num_rows(), 0);
        assert_eq!(result.num_columns(), 3);
        assert_eq!(result.schema().field(2).name(), "event_date");
    }

    // -- No transforms returns batch unchanged --

    #[test]
    fn apply_transforms_empty_config_returns_original() {
        let schema = ts_millis_schema();
        let batch = make_ts_millis_batch(&schema, &[1], &[1_779_855_000_000]);

        let result = apply_transforms(&batch, &[]).expect("should succeed");
        assert_eq!(result.num_columns(), 2, "should be unchanged");
    }

    // -- compute_full_schema --

    #[test]
    fn compute_full_schema_appends_utf8_fields() {
        let base = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
        ]);

        let transforms = vec![
            TransformConfig {
                source_column: "ts".to_owned(),
                derived_column: "date".to_owned(),
                function: TransformFunction::DateFromTimestamp,
            },
            TransformConfig {
                source_column: "ts".to_owned(),
                derived_column: "hour".to_owned(),
                function: TransformFunction::HourFromTimestamp,
            },
        ];

        let full = compute_full_schema(&base, &transforms);

        assert_eq!(full.fields().len(), 4);
        assert_eq!(full.field(2).name(), "date");
        assert_eq!(*full.field(2).data_type(), DataType::Utf8);
        assert_eq!(full.field(3).name(), "hour");
        assert_eq!(*full.field(3).data_type(), DataType::Utf8);
    }

    // -- Serde round-trip --

    #[test]
    fn transform_config_serde_round_trip() {
        let configs = vec![
            TransformConfig {
                source_column: "event_time".to_owned(),
                derived_column: "event_date".to_owned(),
                function: TransformFunction::DateFromTimestamp,
            },
            TransformConfig {
                source_column: "event_time".to_owned(),
                derived_column: "event_hour".to_owned(),
                function: TransformFunction::HourFromTimestamp,
            },
        ];

        let json = serde_json::to_string(&configs).expect("should serialize");
        let restored: Vec<TransformConfig> =
            serde_json::from_str(&json).expect("should deserialize");
        assert_eq!(
            configs, restored,
            "transform configs should round-trip through serde"
        );
    }

    #[test]
    fn transform_function_serde_screaming_snake_case() {
        let json =
            serde_json::to_string(&TransformFunction::DateFromTimestamp).expect("should serialize");
        assert_eq!(json, r#""DATE_FROM_TIMESTAMP""#);

        let json =
            serde_json::to_string(&TransformFunction::HourFromTimestamp).expect("should serialize");
        assert_eq!(json, r#""HOUR_FROM_TIMESTAMP""#);
    }

    // -- is_range_translatable --

    #[test]
    fn is_range_translatable_date_from_timestamp() {
        assert!(TransformFunction::DateFromTimestamp.is_range_translatable());
    }

    #[test]
    fn is_range_translatable_date_from_string() {
        assert!(TransformFunction::DateFromString.is_range_translatable());
    }

    #[test]
    fn is_range_translatable_hour_from_string() {
        assert!(TransformFunction::HourFromString.is_range_translatable());
    }

    #[test]
    fn is_range_translatable_hour_from_timestamp() {
        assert!(
            TransformFunction::HourFromTimestamp.is_range_translatable(),
            "HourFromTimestamp produces YYYY-MM-DD HH — monotonically ordered"
        );
    }

    // -- translate_literal_to_dimension --

    #[test]
    fn translate_epoch_millis_to_date() {
        // 2025-05-30T15:03:01Z = 1748617381000 ms
        let result =
            translate_literal_to_dimension("1748617381000", TransformFunction::DateFromTimestamp);
        assert_eq!(result, Some("2025-05-30".to_owned()));
    }

    #[test]
    fn translate_iso_space_delimited_to_date() {
        let result = translate_literal_to_dimension(
            "2026-05-25 14:30:00",
            TransformFunction::DateFromTimestamp,
        );
        assert_eq!(result, Some("2026-05-25".to_owned()));
    }

    #[test]
    fn translate_iso_t_delimited_to_date() {
        let result = translate_literal_to_dimension(
            "2026-05-25T14:30:00",
            TransformFunction::DateFromTimestamp,
        );
        assert_eq!(result, Some("2026-05-25".to_owned()));
    }

    #[test]
    fn translate_iso_with_millis_to_date() {
        let result = translate_literal_to_dimension(
            "2026-05-25 14:30:00.000",
            TransformFunction::DateFromTimestamp,
        );
        assert_eq!(result, Some("2026-05-25".to_owned()));
    }

    #[test]
    fn translate_date_only_to_date() {
        let result =
            translate_literal_to_dimension("2026-05-25", TransformFunction::DateFromTimestamp);
        assert_eq!(result, Some("2026-05-25".to_owned()));
    }

    #[test]
    fn translate_date_from_string_takes_first_10_chars() {
        let result = translate_literal_to_dimension(
            "2026-05-25 14:30:00.000",
            TransformFunction::DateFromString,
        );
        assert_eq!(result, Some("2026-05-25".to_owned()));
    }

    #[test]
    fn translate_hour_from_string_takes_first_13_chars() {
        let result = translate_literal_to_dimension(
            "2026-05-25 14:30:00",
            TransformFunction::HourFromString,
        );
        assert_eq!(result, Some("2026-05-25 14".to_owned()));
    }

    #[test]
    fn translate_hour_from_timestamp_returns_date_and_hour() {
        let result = translate_literal_to_dimension(
            "2026-05-25 14:30:00",
            TransformFunction::HourFromTimestamp,
        );
        assert_eq!(
            result,
            Some("2026-05-25 14".to_owned()),
            "HourFromTimestamp should translate to YYYY-MM-DD HH"
        );
    }

    #[test]
    fn translate_short_literal_for_date_from_string() {
        let result = translate_literal_to_dimension("2026", TransformFunction::DateFromString);
        assert_eq!(
            result,
            Some("2026".to_owned()),
            "short literal should be returned as-is"
        );
    }

    #[test]
    fn translate_unparseable_literal_returns_none() {
        let result =
            translate_literal_to_dimension("not-a-timestamp", TransformFunction::DateFromTimestamp);
        assert_eq!(result, None);
    }
}
