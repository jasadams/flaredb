// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! JSON message deserialization into Arrow `RecordBatch`.
//!
//! Parses raw Kafka message bytes as JSON objects and builds a columnar
//! `RecordBatch` column-by-column, coercing JSON types to the target Arrow
//! schema.

use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::array::{
    ArrayRef, BooleanBuilder, Date32Builder, Date64Builder, Float32Builder, Float64Builder,
    Int8Builder, Int16Builder, Int32Builder, Int64Builder, LargeStringBuilder, ListBuilder,
    RecordBatch, StringBuilder, StringViewBuilder, TimestampMillisecondBuilder, UInt8Builder,
    UInt16Builder, UInt32Builder, UInt64Builder, new_empty_array,
};
use datafusion::arrow::datatypes::{DataType, Field, SchemaRef, TimeUnit};
use serde_json::Value;

/// Deserialize a batch of raw JSON messages into an Arrow `RecordBatch`.
///
/// Each message in `messages` is parsed as a JSON object. Values are coerced
/// column-by-column to match the target `schema`. Rows that fail to parse as
/// valid JSON, are not JSON objects, have unsupported column types, hold a
/// value that does not fit its column type (70000 into `Int16`, -1 into
/// `UInt8`, a string into `Date32`), or are missing required (non-nullable)
/// fields are skipped entirely; the rest of the batch is still built. The returned
/// `usize` counts how many rows were skipped. A string that is not a timestamp
/// is such a value in a required column.
///
/// For nullable fields, missing or `null` JSON values become Arrow nulls, and so
/// does a string that is not a timestamp.
pub fn deserialize_json_batch(
    messages: &[&[u8]],
    schema: &SchemaRef,
) -> Result<(RecordBatch, usize)> {
    // First pass: parse all messages and determine which rows are valid.
    let mut parsed_rows: Vec<Option<serde_json::Map<String, Value>>> =
        Vec::with_capacity(messages.len());
    let mut error_count: usize = 0;

    for msg in messages {
        if let Ok(Value::Object(map)) = serde_json::from_slice::<Value>(msg) {
            parsed_rows.push(Some(map));
        } else {
            parsed_rows.push(None);
            error_count += 1;
        }
    }

    // Second pass: validate rows against schema requirements and mark invalid
    // rows (missing non-nullable fields or unsupported types).
    // Initialize row_valid directly from the first pass — rows that failed
    // JSON parsing are already marked invalid.
    let mut row_valid: Vec<bool> = parsed_rows.iter().map(Option::is_some).collect();

    for (row_idx, maybe_row) in parsed_rows.iter().enumerate() {
        let Some(row) = maybe_row else {
            continue;
        };

        for field in schema.fields() {
            // Check for unsupported types up front.
            if !is_supported_type(field.data_type()) {
                row_valid[row_idx] = false;
                error_count += 1;
                break;
            }

            let json_val = row.get(field.name());
            let is_missing_or_null = json_val.is_none() || matches!(json_val, Some(Value::Null));

            if !field.is_nullable() && is_missing_or_null {
                row_valid[row_idx] = false;
                error_count += 1;
                break;
            }

            // Check that non-null values can actually coerce to the target type.
            if let Some(val) = json_val.filter(|v| !v.is_null())
                && !can_coerce(val, field)
            {
                row_valid[row_idx] = false;
                error_count += 1;
                break;
            }
        }
    }

    // Third pass: build Arrow arrays column-by-column from valid rows only.
    let valid_row_count = row_valid.iter().filter(|v| **v).count();
    let columns = schema
        .fields()
        .iter()
        .map(|field| {
            build_column(
                field.name(),
                field.data_type(),
                &parsed_rows,
                &row_valid,
                valid_row_count,
            )
        })
        .collect::<Result<Vec<ArrayRef>>>()?;

    let batch = RecordBatch::try_new(Arc::clone(schema), columns)
        .context("failed to construct RecordBatch from deserialized columns")?;

    Ok((batch, error_count))
}

/// Returns `true` if the data type is one we support for JSON coercion.
///
/// Supports scalar types (Boolean, integers, floats, strings) and
/// `List(scalar)` for multi-value columns.
fn is_supported_type(dt: &DataType) -> bool {
    match dt {
        // Exactly the element types `build_list_column` builds.
        DataType::List(field) => matches!(
            field.data_type(),
            DataType::Boolean | DataType::Int64 | DataType::Float64 | DataType::Utf8
        ),
        _ => matches!(
            dt,
            DataType::Boolean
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
                | DataType::Date32
                | DataType::Date64
                | DataType::Utf8
                | DataType::Utf8View
                | DataType::LargeUtf8
                | DataType::Timestamp(TimeUnit::Millisecond, _)
        ),
    }
}

/// Returns `true` if the JSON value can be stored in `field`. Each arm asks the
/// conversion the column is built with, so a value accepted here cannot fail to
/// be built.
fn can_coerce(val: &Value, field: &Field) -> bool {
    match field.data_type() {
        DataType::Boolean => val.is_boolean(),
        DataType::Int8 => coerce_int::<i8>(val),
        DataType::Int16 => coerce_int::<i16>(val),
        DataType::Int32 | DataType::Date32 => coerce_int::<i32>(val),
        DataType::Int64 => coerce_int::<i64>(val),
        DataType::Date64 => json_date64(val).is_some(),
        DataType::UInt8 => coerce_int::<u8>(val),
        DataType::UInt16 => coerce_int::<u16>(val),
        DataType::UInt32 => coerce_int::<u32>(val),
        DataType::UInt64 => coerce_int::<u64>(val),
        DataType::Float32 => json_f32(val).is_some(),
        DataType::Float64 => val.as_f64().is_some(),
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            json_timestamp_millis(val).is_some() || (field.is_nullable() && val.is_string())
        }
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => val.is_string(),
        DataType::List(element) => {
            // A JSON array whose elements the inner type takes.
            val.as_array().is_some_and(|arr| {
                arr.iter().all(|value| {
                    if value.is_null() {
                        element.is_nullable()
                    } else {
                        can_coerce(value, element)
                    }
                })
            })
        }
        _ => false,
    }
}

/// Build a single Arrow column from the valid parsed rows.
///
/// Uses the appropriate typed builder for each `DataType`, appending values
/// from valid rows and skipping invalid ones. Missing or null JSON values are
/// appended as Arrow nulls.
fn build_column(
    field_name: &str,
    data_type: &DataType,
    parsed_rows: &[Option<serde_json::Map<String, Value>>],
    row_valid: &[bool],
    capacity: usize,
) -> Result<ArrayRef> {
    match data_type {
        DataType::Boolean => Ok(build_boolean_column(
            field_name,
            parsed_rows,
            row_valid,
            capacity,
        )),
        DataType::Int8 => build_int8_column(field_name, parsed_rows, row_valid, capacity),
        DataType::Int16 => build_int16_column(field_name, parsed_rows, row_valid, capacity),
        DataType::Int32 => build_int32_column(field_name, parsed_rows, row_valid, capacity),
        DataType::Int64 => build_int64_column(field_name, parsed_rows, row_valid, capacity),
        DataType::Timestamp(TimeUnit::Millisecond, timezone) => Ok(build_timestamp_millis_column(
            field_name,
            timezone.clone(),
            parsed_rows,
            row_valid,
            capacity,
        )),
        DataType::UInt8 => build_uint8_column(field_name, parsed_rows, row_valid, capacity),
        DataType::UInt16 => build_uint16_column(field_name, parsed_rows, row_valid, capacity),
        DataType::UInt32 => build_uint32_column(field_name, parsed_rows, row_valid, capacity),
        DataType::UInt64 => build_uint64_column(field_name, parsed_rows, row_valid, capacity),
        DataType::Date32 => build_date32_column(field_name, parsed_rows, row_valid, capacity),
        DataType::Date64 => build_date64_column(field_name, parsed_rows, row_valid, capacity),
        DataType::Float32 => build_float32_column(field_name, parsed_rows, row_valid, capacity),
        DataType::Float64 => build_float64_column(field_name, parsed_rows, row_valid, capacity),
        DataType::Utf8 => Ok(build_utf8_column(
            field_name,
            parsed_rows,
            row_valid,
            capacity,
        )),
        DataType::Utf8View => Ok(build_utf8_view_column(
            field_name,
            parsed_rows,
            row_valid,
            capacity,
        )),
        DataType::LargeUtf8 => Ok(build_large_utf8_column(
            field_name,
            parsed_rows,
            row_valid,
            capacity,
        )),
        DataType::List(inner_field) => Ok(build_list_column(
            field_name,
            inner_field,
            parsed_rows,
            row_valid,
            capacity,
        )),
        // Unsupported types: the validation pass already skipped all rows that
        // reference unsupported columns, so we only reach here with zero valid rows.
        // Return a zero-length array of the correct type.
        _ => Ok(new_empty_array(data_type)),
    }
}

/// Extract a JSON value from a parsed row, returning `None` for missing or null.
fn extract_json_value<'a>(
    row: Option<&'a serde_json::Map<String, Value>>,
    field_name: &str,
) -> Option<&'a Value> {
    row.and_then(|map| map.get(field_name))
        .filter(|v| !v.is_null())
}

// ---------------------------------------------------------------------------
// Typed column builders
//
// Each builder iterates over valid rows only, appending the coerced value or
// an Arrow null when the JSON field is missing/null.
// ---------------------------------------------------------------------------

/// The integer a JSON number denotes, if it is one and fits `T`.
///
/// An integer must fit `T` exactly. A float is accepted only when it is a
/// whole number (`5.0`) that fits; a fractional number (`3.9`) is a wrongly
/// typed value, not a number to truncate. Nothing is saturated.
fn json_int<T: TryFrom<i128>>(val: &Value) -> Option<T> {
    let Value::Number(n) = val else {
        return None;
    };
    let wide = if let Some(i) = n.as_i64() {
        i128::from(i)
    } else if let Some(u) = n.as_u64() {
        i128::from(u)
    } else {
        let f = n.as_f64().filter(|f| f.is_finite() && f.fract() == 0.0)?;
        // Beyond 2^100 no 64-bit column can hold the value; reject before the
        // saturating float-to-int cast could produce a wrong in-range number.
        if f.abs() >= 2f64.powi(100) {
            return None;
        }
        #[expect(
            clippy::cast_possible_truncation,
            reason = "f is a whole number below 2^100, so the cast is exact"
        )]
        {
            f as i128
        }
    };
    T::try_from(wide).ok()
}

/// A `Date64` value: epoch milliseconds that are a whole number of days.
/// The Arrow specification defines `Date64` as a whole number of days held
/// in milliseconds, so a value with a time-of-day part is not a valid one.
fn json_date64(val: &Value) -> Option<i64> {
    const DAY_MS: i64 = 86_400_000;
    json_int::<i64>(val).filter(|ms| ms % DAY_MS == 0)
}

/// A `Float32` value: a JSON number whose `f32` is finite. A magnitude past
/// `f32::MAX` would otherwise be stored as infinity.
fn json_f32(val: &Value) -> Option<f32> {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "f64 → f32 rounding is expected for Float32 columns"
    )]
    let narrowed = val.as_f64()? as f32;
    narrowed.is_finite().then_some(narrowed)
}

fn coerce_int<T: TryFrom<i128>>(val: &Value) -> bool {
    json_int::<T>(val).is_some()
}

macro_rules! build_int_column {
    ($fn_name:ident, $builder:ident, $int_ty:ty) => {
        fn $fn_name(
            field_name: &str,
            parsed_rows: &[Option<serde_json::Map<String, Value>>],
            row_valid: &[bool],
            capacity: usize,
        ) -> Result<ArrayRef> {
            let mut builder = $builder::with_capacity(capacity);
            for (row, valid) in parsed_rows.iter().zip(row_valid) {
                if !valid {
                    continue;
                }
                match extract_json_value(row.as_ref(), field_name) {
                    Some(value) => builder.append_value(
                        json_int::<$int_ty>(value)
                            .context(concat!("JSON value does not fit ", stringify!($int_ty)))?,
                    ),
                    None => builder.append_null(),
                }
            }
            Ok(Arc::new(builder.finish()))
        }
    };
}

build_int_column!(build_int8_column, Int8Builder, i8);
build_int_column!(build_int16_column, Int16Builder, i16);
build_int_column!(build_int32_column, Int32Builder, i32);
build_int_column!(build_int64_column, Int64Builder, i64);
build_int_column!(build_uint8_column, UInt8Builder, u8);
build_int_column!(build_uint16_column, UInt16Builder, u16);
build_int_column!(build_uint32_column, UInt32Builder, u32);
build_int_column!(build_uint64_column, UInt64Builder, u64);
// Date32 is days since the epoch, as an integer.
build_int_column!(build_date32_column, Date32Builder, i32);

/// Parse a timestamp string to epoch milliseconds.
///
/// Tries formats in the same order as Pinot's `TimestampUtils`:
/// 1. SQL timestamp format: `"2025-05-30 14:23:01.000"`
/// 2. Epoch millis as string: `"1748614981000"`
/// 3. ISO 8601 with timezone: `"2025-05-30T14:23:01.000Z"` or `"2025-05-30T14:23:01+00:00"`
fn parse_timestamp_string(s: &str) -> Option<i64> {
    // SQL timestamp format (NaiveDateTime)
    if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f") {
        return Some(ndt.and_utc().timestamp_millis());
    }
    // Epoch millis as a plain integer string
    if let Ok(millis) = s.parse::<i64>() {
        return Some(millis);
    }
    // ISO 8601 with timezone via chrono's RFC 3339 (covers "Z" and "+HH:MM" suffixes)
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
        return Some(dt.timestamp_millis());
    }
    // ISO 8601 without timezone — treat as UTC
    if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f") {
        return Some(ndt.and_utc().timestamp_millis());
    }
    None
}

/// A timestamp in epoch milliseconds: a JSON number (a fraction is truncated),
/// or a string [`parse_timestamp_string`] reads.
fn json_timestamp_millis(val: &Value) -> Option<i64> {
    match val {
        Value::Number(n) => n
            .as_i64()
            .or_else(|| n.as_u64().and_then(|u| i64::try_from(u).ok()))
            .or_else(|| {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "spec requires truncating float to int for timestamp millis"
                )]
                n.as_f64().map(|f| f as i64)
            }),
        Value::String(s) => parse_timestamp_string(s),
        _ => None,
    }
}

fn build_timestamp_millis_column(
    field_name: &str,
    timezone: Option<Arc<str>>,
    parsed_rows: &[Option<serde_json::Map<String, Value>>],
    row_valid: &[bool],
    capacity: usize,
) -> ArrayRef {
    let mut builder =
        TimestampMillisecondBuilder::with_capacity(capacity).with_timezone_opt(timezone);
    for (row, valid) in parsed_rows.iter().zip(row_valid) {
        if !valid {
            continue;
        }
        builder.append_option(
            extract_json_value(row.as_ref(), field_name).and_then(json_timestamp_millis),
        );
    }
    Arc::new(builder.finish())
}

fn build_date64_column(
    field_name: &str,
    parsed_rows: &[Option<serde_json::Map<String, Value>>],
    row_valid: &[bool],
    capacity: usize,
) -> Result<ArrayRef> {
    let mut builder = Date64Builder::with_capacity(capacity);
    for (row, valid) in parsed_rows.iter().zip(row_valid) {
        if !valid {
            continue;
        }
        match extract_json_value(row.as_ref(), field_name) {
            Some(value) => builder.append_value(
                json_date64(value).context("JSON value is not a whole number of days in ms")?,
            ),
            None => builder.append_null(),
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_float32_column(
    field_name: &str,
    parsed_rows: &[Option<serde_json::Map<String, Value>>],
    row_valid: &[bool],
    capacity: usize,
) -> Result<ArrayRef> {
    let mut builder = Float32Builder::with_capacity(capacity);
    for (row, valid) in parsed_rows.iter().zip(row_valid) {
        if !valid {
            continue;
        }
        match extract_json_value(row.as_ref(), field_name) {
            Some(value) => {
                builder
                    .append_value(json_f32(value).context("JSON value is not a finite Float32")?);
            }
            None => builder.append_null(),
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_float64_column(
    field_name: &str,
    parsed_rows: &[Option<serde_json::Map<String, Value>>],
    row_valid: &[bool],
    capacity: usize,
) -> Result<ArrayRef> {
    let mut builder = Float64Builder::with_capacity(capacity);
    for (row, valid) in parsed_rows.iter().zip(row_valid) {
        if !valid {
            continue;
        }
        match extract_json_value(row.as_ref(), field_name) {
            Some(Value::Number(n)) => {
                let val = n.as_f64().context("JSON number is not a valid f64")?;
                builder.append_value(val);
            }
            _ => builder.append_null(),
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn build_boolean_column(
    field_name: &str,
    parsed_rows: &[Option<serde_json::Map<String, Value>>],
    row_valid: &[bool],
    capacity: usize,
) -> ArrayRef {
    let mut builder = BooleanBuilder::with_capacity(capacity);
    for (row, valid) in parsed_rows.iter().zip(row_valid) {
        if !valid {
            continue;
        }
        match extract_json_value(row.as_ref(), field_name) {
            Some(Value::Bool(b)) => builder.append_value(*b),
            _ => builder.append_null(),
        }
    }
    Arc::new(builder.finish())
}

fn build_utf8_column(
    field_name: &str,
    parsed_rows: &[Option<serde_json::Map<String, Value>>],
    row_valid: &[bool],
    capacity: usize,
) -> ArrayRef {
    let mut builder = StringBuilder::with_capacity(capacity, capacity * 32);
    for (row, valid) in parsed_rows.iter().zip(row_valid) {
        if !valid {
            continue;
        }
        match extract_json_value(row.as_ref(), field_name) {
            Some(Value::String(s)) => builder.append_value(s),
            _ => builder.append_null(),
        }
    }
    Arc::new(builder.finish())
}

fn build_utf8_view_column(
    field_name: &str,
    parsed_rows: &[Option<serde_json::Map<String, Value>>],
    row_valid: &[bool],
    capacity: usize,
) -> ArrayRef {
    let mut builder = StringViewBuilder::with_capacity(capacity);
    for (row, valid) in parsed_rows.iter().zip(row_valid) {
        if !valid {
            continue;
        }
        match extract_json_value(row.as_ref(), field_name) {
            Some(Value::String(s)) => builder.append_value(s),
            _ => builder.append_null(),
        }
    }
    Arc::new(builder.finish())
}

fn build_large_utf8_column(
    field_name: &str,
    parsed_rows: &[Option<serde_json::Map<String, Value>>],
    row_valid: &[bool],
    capacity: usize,
) -> ArrayRef {
    let mut builder = LargeStringBuilder::with_capacity(capacity, capacity * 32);
    for (row, valid) in parsed_rows.iter().zip(row_valid) {
        if !valid {
            continue;
        }
        match extract_json_value(row.as_ref(), field_name) {
            Some(Value::String(s)) => builder.append_value(s),
            _ => builder.append_null(),
        }
    }
    Arc::new(builder.finish())
}

/// Build a List column from JSON arrays.
///
/// Dispatches to the correct inner builder type based on the list's element
/// data type. Each JSON array element is appended to the inner builder, then
/// the list row is finalized. Missing or null JSON values produce null list
/// entries.
fn build_list_column(
    field_name: &str,
    inner_field: &Arc<Field>,
    parsed_rows: &[Option<serde_json::Map<String, Value>>],
    row_valid: &[bool],
    capacity: usize,
) -> ArrayRef {
    match inner_field.data_type() {
        DataType::Boolean => build_list_typed::<BooleanBuilder>(
            field_name,
            inner_field,
            parsed_rows,
            row_valid,
            capacity,
            BooleanBuilder::with_capacity(capacity * 4),
            |builder, val| match val {
                Value::Bool(b) => builder.append_value(*b),
                _ => builder.append_null(),
            },
        ),
        DataType::Int64 => build_list_typed::<Int64Builder>(
            field_name,
            inner_field,
            parsed_rows,
            row_valid,
            capacity,
            Int64Builder::with_capacity(capacity * 4),
            |builder, val| match json_int::<i64>(val) {
                Some(i) => builder.append_value(i),
                None => builder.append_null(),
            },
        ),
        DataType::Float64 => build_list_typed::<Float64Builder>(
            field_name,
            inner_field,
            parsed_rows,
            row_valid,
            capacity,
            Float64Builder::with_capacity(capacity * 4),
            |builder, val| match val {
                Value::Number(n) => {
                    if let Some(f) = n.as_f64() {
                        builder.append_value(f);
                    } else {
                        builder.append_null();
                    }
                }
                _ => builder.append_null(),
            },
        ),
        DataType::Utf8 => build_list_typed::<StringBuilder>(
            field_name,
            inner_field,
            parsed_rows,
            row_valid,
            capacity,
            StringBuilder::with_capacity(capacity * 4, capacity * 64),
            |builder, val| match val {
                Value::String(s) => builder.append_value(s),
                _ => builder.append_null(),
            },
        ),
        // Validation skipped every row (the schema has this column, so every
        // row references it), so no valid row remains: a zero-length array of the right type (as `build_column`
        // does for an unsupported scalar type).
        _ => new_empty_array(&DataType::List(Arc::clone(inner_field))),
    }
}

/// Generic helper to build a `ListArray` with a typed inner builder.
///
/// Iterates valid rows, extracts JSON arrays from each row, and uses the
/// `append_element` closure to push each array element (including nulls)
/// into the inner builder.
fn build_list_typed<B: datafusion::arrow::array::ArrayBuilder>(
    field_name: &str,
    inner_field: &Arc<Field>,
    parsed_rows: &[Option<serde_json::Map<String, Value>>],
    row_valid: &[bool],
    _capacity: usize,
    inner_builder: B,
    append_element: impl Fn(&mut B, &Value),
) -> ArrayRef {
    let mut list_builder = ListBuilder::new(inner_builder).with_field(Arc::clone(inner_field));
    for (row, valid) in parsed_rows.iter().zip(row_valid) {
        if !valid {
            continue;
        }
        match extract_json_value(row.as_ref(), field_name) {
            Some(Value::Array(elements)) => {
                for elem in elements {
                    // The closure handles both null and non-null elements:
                    // null JSON values are caught by the wildcard arm in each
                    // closure, which calls the builder's `append_null`.
                    append_element(list_builder.values(), elem);
                }
                list_builder.append(true);
            }
            _ => list_builder.append(false),
        }
    }
    Arc::new(list_builder.finish())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{
        Array, AsArray, BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array,
        Int32Array, Int64Array, LargeStringArray, StringArray, UInt8Array, UInt16Array,
        UInt32Array, UInt64Array,
    };
    use datafusion::arrow::datatypes::{Field, Schema};

    /// Helper: build a SchemaRef from (name, type, nullable) tuples.
    fn make_schema(fields: &[(&str, DataType, bool)]) -> SchemaRef {
        Arc::new(Schema::new(
            fields
                .iter()
                .map(|(name, dt, nullable)| Field::new(*name, dt.clone(), *nullable))
                .collect::<Vec<_>>(),
        ))
    }

    // -- Test 1: Valid JSON batch produces correct RecordBatch with all rows --

    #[test]
    fn valid_json_batch_all_rows() {
        let schema = make_schema(&[
            ("id", DataType::Int64, false),
            ("name", DataType::Utf8, false),
            ("score", DataType::Float64, true),
        ]);

        let messages: Vec<&[u8]> = vec![
            br#"{"id": 1, "name": "alice", "score": 9.5}"#,
            br#"{"id": 2, "name": "bob", "score": 7.2}"#,
            br#"{"id": 3, "name": "carol", "score": 8.0}"#,
        ];

        let (batch, errors) =
            deserialize_json_batch(&messages, &schema).expect("should deserialize valid batch");

        assert_eq!(errors, 0, "no errors expected for valid input");
        assert_eq!(batch.num_rows(), 3, "all 3 rows should be present");
        assert_eq!(batch.num_columns(), 3);

        let ids = batch
            .column(0)
            .as_primitive::<datafusion::arrow::datatypes::Int64Type>();
        assert_eq!(ids.value(0), 1);
        assert_eq!(ids.value(1), 2);
        assert_eq!(ids.value(2), 3);

        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("should be StringArray");
        assert_eq!(names.value(0), "alice");
        assert_eq!(names.value(1), "bob");
        assert_eq!(names.value(2), "carol");

        let scores = batch
            .column(2)
            .as_primitive::<datafusion::arrow::datatypes::Float64Type>();
        assert!((scores.value(0) - 9.5).abs() < f64::EPSILON);
        assert!((scores.value(1) - 7.2).abs() < f64::EPSILON);
        assert!((scores.value(2) - 8.0).abs() < f64::EPSILON);
    }

    // -- Test 2: Mixed valid/invalid rows produce partial batch with correct error count --

    #[test]
    fn mixed_valid_and_invalid_rows() {
        let schema = make_schema(&[
            ("id", DataType::Int64, false),
            ("value", DataType::Utf8, false),
        ]);

        let messages: Vec<&[u8]> = vec![
            br#"{"id": 1, "value": "ok"}"#,   // valid
            b"not json at all",               // parse failure
            br#"{"id": 3, "value": "good"}"#, // valid
            br"[1, 2, 3]",                    // JSON but not an object
            br#"{"id": 5}"#,                  // missing non-nullable "value"
        ];

        let (batch, errors) =
            deserialize_json_batch(&messages, &schema).expect("should handle mixed input");

        assert_eq!(errors, 3, "3 rows should be counted as errors");
        assert_eq!(batch.num_rows(), 2, "only 2 valid rows");

        let ids = batch
            .column(0)
            .as_primitive::<datafusion::arrow::datatypes::Int64Type>();
        assert_eq!(ids.value(0), 1);
        assert_eq!(ids.value(1), 3);
    }

    // -- Test 3: Type coercion for all supported types --

    #[test]
    fn type_coercion_numbers() {
        let schema = make_schema(&[
            ("i8_col", DataType::Int8, true),
            ("i16_col", DataType::Int16, true),
            ("i32_col", DataType::Int32, true),
            ("i64_col", DataType::Int64, true),
            ("u8_col", DataType::UInt8, true),
            ("u16_col", DataType::UInt16, true),
            ("u32_col", DataType::UInt32, true),
            ("u64_col", DataType::UInt64, true),
            ("f32_col", DataType::Float32, true),
            ("f64_col", DataType::Float64, true),
        ]);

        let messages: Vec<&[u8]> = vec![
            br#"{"i8_col": 42, "i16_col": 1000, "i32_col": 100000, "i64_col": 9999999999, "u8_col": 200, "u16_col": 50000, "u32_col": 3000000000, "u64_col": 18000000000000000000, "f32_col": 3.25, "f64_col": 2.625125125}"#,
        ];

        let (batch, errors) =
            deserialize_json_batch(&messages, &schema).expect("should handle numeric coercion");

        assert_eq!(errors, 0);
        assert_eq!(batch.num_rows(), 1);

        let i8_arr = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .unwrap();
        assert_eq!(i8_arr.value(0), 42);

        let i16_arr = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int16Array>()
            .unwrap();
        assert_eq!(i16_arr.value(0), 1000);

        let i32_arr = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(i32_arr.value(0), 100_000);

        let i64_arr = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(i64_arr.value(0), 9_999_999_999);

        let u8_arr = batch
            .column(4)
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap();
        assert_eq!(u8_arr.value(0), 200);

        let u16_arr = batch
            .column(5)
            .as_any()
            .downcast_ref::<UInt16Array>()
            .unwrap();
        assert_eq!(u16_arr.value(0), 50_000);

        let u32_arr = batch
            .column(6)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        assert_eq!(u32_arr.value(0), 3_000_000_000);

        let u64_arr = batch
            .column(7)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(u64_arr.value(0), 18_000_000_000_000_000_000);

        let f32_arr = batch
            .column(8)
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert!((f32_arr.value(0) - 3.25).abs() < 0.001);

        let f64_arr = batch
            .column(9)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!((f64_arr.value(0) - 2.625_125_125).abs() < f64::EPSILON);
    }

    #[test]
    fn type_coercion_strings_and_booleans() {
        let schema = make_schema(&[
            ("flag", DataType::Boolean, true),
            ("label", DataType::Utf8, true),
            ("description", DataType::LargeUtf8, true),
        ]);

        let messages: Vec<&[u8]> = vec![
            br#"{"flag": true, "label": "hello", "description": "world"}"#,
            br#"{"flag": false, "label": "test", "description": "data"}"#,
        ];

        let (batch, errors) =
            deserialize_json_batch(&messages, &schema).expect("should handle booleans and strings");

        assert_eq!(errors, 0);
        assert_eq!(batch.num_rows(), 2);

        let flags = batch
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(flags.value(0));
        assert!(!flags.value(1));

        let labels = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(labels.value(0), "hello");
        assert_eq!(labels.value(1), "test");

        let descs = batch
            .column(2)
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .unwrap();
        assert_eq!(descs.value(0), "world");
        assert_eq!(descs.value(1), "data");
    }

    #[test]
    fn fractional_number_into_integer_column_is_a_per_row_error() {
        // 7.9 into Int32 used to store 7. A fractional number is a wrongly
        // typed value, so it is a per-row error; an integral float is fine.
        let schema = make_schema(&[
            ("i32_col", DataType::Int32, true),
            ("u8_col", DataType::UInt8, true),
        ]);
        let messages: Vec<&[u8]> = vec![
            br#"{"i32_col": 7.9, "u8_col": 1}"#,
            br#"{"i32_col": -3.5, "u8_col": 1}"#,
            br#"{"i32_col": 1, "u8_col": 0.5}"#,
            br#"{"i32_col": 7.0, "u8_col": 255.0}"#,
            br#"{"i32_col": 1e300, "u8_col": 1}"#,
        ];
        let (batch, errors) = deserialize_json_batch(&messages, &schema).expect("batch survives");
        assert_eq!(errors, 4);
        assert_eq!(batch.num_rows(), 1);
        let i32s = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let u8s = batch
            .column(1)
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap();
        assert_eq!((i32s.value(0), u8s.value(0)), (7, 255));
    }

    #[test]
    fn json_null_becomes_arrow_null() {
        let schema = make_schema(&[
            ("id", DataType::Int64, false),
            ("name", DataType::Utf8, true),
            ("score", DataType::Float64, true),
        ]);

        let messages: Vec<&[u8]> = vec![
            br#"{"id": 1, "name": null, "score": 9.5}"#,
            br#"{"id": 2, "name": "bob", "score": null}"#,
        ];

        let (batch, errors) =
            deserialize_json_batch(&messages, &schema).expect("should handle null values");

        assert_eq!(errors, 0);
        assert_eq!(batch.num_rows(), 2);

        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(names.is_null(0), "first name should be null");
        assert!(!names.is_null(1), "second name should not be null");
        assert_eq!(names.value(1), "bob");

        let scores = batch
            .column(2)
            .as_primitive::<datafusion::arrow::datatypes::Float64Type>();
        assert!(!scores.is_null(0));
        assert!(scores.is_null(1), "second score should be null");
    }

    // -- Test 4: Nullable vs non-nullable field handling --

    #[test]
    fn missing_non_nullable_field_skips_row() {
        let schema = make_schema(&[
            ("id", DataType::Int64, false),
            ("name", DataType::Utf8, false),
        ]);

        let messages: Vec<&[u8]> = vec![
            br#"{"id": 1, "name": "alice"}"#, // valid
            br#"{"id": 2}"#,                  // missing non-nullable "name"
            br#"{"name": "carol"}"#,          // missing non-nullable "id"
            br#"{"id": 4, "name": "dave"}"#,  // valid
        ];

        let (batch, errors) = deserialize_json_batch(&messages, &schema)
            .expect("should handle missing non-nullable fields");

        assert_eq!(errors, 2, "2 rows missing non-nullable fields");
        assert_eq!(batch.num_rows(), 2);

        let ids = batch
            .column(0)
            .as_primitive::<datafusion::arrow::datatypes::Int64Type>();
        assert_eq!(ids.value(0), 1);
        assert_eq!(ids.value(1), 4);
    }

    #[test]
    fn missing_nullable_field_becomes_null() {
        let schema = make_schema(&[
            ("id", DataType::Int64, false),
            ("opt", DataType::Utf8, true),
        ]);

        let messages: Vec<&[u8]> = vec![
            br#"{"id": 1, "opt": "present"}"#, // has optional field
            br#"{"id": 2}"#,                   // missing optional field
        ];

        let (batch, errors) = deserialize_json_batch(&messages, &schema)
            .expect("should handle missing nullable fields");

        assert_eq!(errors, 0, "missing nullable fields are not errors");
        assert_eq!(batch.num_rows(), 2);

        let opt = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(!opt.is_null(0));
        assert_eq!(opt.value(0), "present");
        assert!(opt.is_null(1), "missing nullable field should be null");
    }

    // -- Test 5: Empty input produces empty RecordBatch with 0 errors --

    #[test]
    fn empty_input_produces_empty_batch() {
        let schema = make_schema(&[
            ("id", DataType::Int64, false),
            ("name", DataType::Utf8, true),
        ]);

        let messages: Vec<&[u8]> = vec![];

        let (batch, errors) =
            deserialize_json_batch(&messages, &schema).expect("should handle empty input");

        assert_eq!(errors, 0, "no errors for empty input");
        assert_eq!(batch.num_rows(), 0, "no rows for empty input");
        assert_eq!(
            batch.num_columns(),
            2,
            "schema columns should still be present"
        );
    }

    // -- Additional edge case tests --

    // -- List column tests --

    #[test]
    fn list_of_strings_deserializes() {
        let schema = make_schema(&[
            ("id", DataType::Int64, false),
            (
                "tags",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
        ]);

        let messages: Vec<&[u8]> = vec![
            br#"{"id": 1, "tags": ["rust", "olap"]}"#,
            br#"{"id": 2, "tags": ["arrow"]}"#,
            br#"{"id": 3, "tags": []}"#,
        ];

        let (batch, errors) =
            deserialize_json_batch(&messages, &schema).expect("should deserialize list columns");

        assert_eq!(errors, 0, "no errors expected");
        assert_eq!(batch.num_rows(), 3);

        let list_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::ListArray>()
            .expect("should be ListArray");

        // Row 0: ["rust", "olap"]
        let row0 = list_col.value(0);
        let row0_strings = row0
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("inner should be StringArray");
        assert_eq!(row0_strings.len(), 2);
        assert_eq!(row0_strings.value(0), "rust");
        assert_eq!(row0_strings.value(1), "olap");

        // Row 1: ["arrow"]
        let row1 = list_col.value(1);
        let row1_strings = row1
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("inner should be StringArray");
        assert_eq!(row1_strings.len(), 1);
        assert_eq!(row1_strings.value(0), "arrow");

        // Row 2: [] (empty array)
        let row2 = list_col.value(2);
        assert_eq!(row2.len(), 0, "empty JSON array should produce empty list");
    }

    #[test]
    fn list_of_numbers_deserializes() {
        let schema = make_schema(&[
            ("id", DataType::Int64, false),
            (
                "scores",
                DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
                true,
            ),
        ]);

        let messages: Vec<&[u8]> = vec![
            br#"{"id": 1, "scores": [10, 20, 30]}"#,
            br#"{"id": 2, "scores": [99]}"#,
        ];

        let (batch, errors) =
            deserialize_json_batch(&messages, &schema).expect("should deserialize int list");

        assert_eq!(errors, 0);
        assert_eq!(batch.num_rows(), 2);

        let list_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::ListArray>()
            .expect("should be ListArray");

        let row0 = list_col.value(0);
        let row0_ints = row0
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("inner should be Int64Array");
        assert_eq!(row0_ints.len(), 3);
        assert_eq!(row0_ints.value(0), 10);
        assert_eq!(row0_ints.value(1), 20);
        assert_eq!(row0_ints.value(2), 30);
    }

    #[test]
    fn list_of_floats_deserializes() {
        let schema = make_schema(&[(
            "vals",
            DataType::List(Arc::new(Field::new("item", DataType::Float64, true))),
            true,
        )]);

        let messages: Vec<&[u8]> = vec![br#"{"vals": [1.5, 2.5, 3.5]}"#];

        let (batch, errors) =
            deserialize_json_batch(&messages, &schema).expect("should deserialize float list");

        assert_eq!(errors, 0);
        assert_eq!(batch.num_rows(), 1);

        let list_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::ListArray>()
            .expect("should be ListArray");

        let row0 = list_col.value(0);
        let row0_floats = row0
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("inner should be Float64Array");
        assert_eq!(row0_floats.len(), 3);
        assert!((row0_floats.value(0) - 1.5).abs() < f64::EPSILON);
        assert!((row0_floats.value(1) - 2.5).abs() < f64::EPSILON);
        assert!((row0_floats.value(2) - 3.5).abs() < f64::EPSILON);
    }

    #[test]
    fn null_list_becomes_arrow_null() {
        let schema = make_schema(&[
            ("id", DataType::Int64, false),
            (
                "tags",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
        ]);

        let messages: Vec<&[u8]> = vec![br#"{"id": 1, "tags": null}"#, br#"{"id": 2}"#];

        let (batch, errors) =
            deserialize_json_batch(&messages, &schema).expect("should handle null list");

        assert_eq!(errors, 0);
        assert_eq!(batch.num_rows(), 2);

        let list_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::ListArray>()
            .expect("should be ListArray");

        assert!(list_col.is_null(0), "null JSON list should be Arrow null");
        assert!(
            list_col.is_null(1),
            "missing JSON list should be Arrow null"
        );
    }

    #[test]
    fn non_array_json_for_list_field_skips_row() {
        let schema = make_schema(&[
            ("id", DataType::Int64, false),
            (
                "tags",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                false, // non-nullable
            ),
        ]);

        let messages: Vec<&[u8]> = vec![
            br#"{"id": 1, "tags": "not_an_array"}"#, // string where array expected
            br#"{"id": 2, "tags": ["valid"]}"#,      // valid
        ];

        let (batch, errors) =
            deserialize_json_batch(&messages, &schema).expect("should skip non-array values");

        assert_eq!(errors, 1, "non-array for list field should count as error");
        assert_eq!(batch.num_rows(), 1);
    }

    #[test]
    fn list_with_null_elements_inside() {
        let schema = make_schema(&[(
            "tags",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        )]);

        let messages: Vec<&[u8]> = vec![br#"{"tags": ["hello", null, "world"]}"#];

        let (batch, errors) = deserialize_json_batch(&messages, &schema)
            .expect("should handle null elements in list");

        assert_eq!(errors, 0);
        assert_eq!(batch.num_rows(), 1);

        let list_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::ListArray>()
            .expect("should be ListArray");

        let row0 = list_col.value(0);
        let row0_strings = row0
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("inner should be StringArray");
        assert_eq!(row0_strings.len(), 3);
        assert_eq!(row0_strings.value(0), "hello");
        assert!(row0_strings.is_null(1), "null element should be Arrow null");
        assert_eq!(row0_strings.value(2), "world");
    }

    #[test]
    fn unsupported_data_type_skips_row() {
        let schema = make_schema(&[
            ("ts", DataType::Binary, false), // Not in supported types list
        ]);

        let messages: Vec<&[u8]> = vec![br#"{"ts": 19000}"#];

        let (batch, errors) = deserialize_json_batch(&messages, &schema)
            .expect("should skip rows with unsupported types");

        assert_eq!(errors, 1, "unsupported type should count as error");
        assert_eq!(batch.num_rows(), 0);
    }

    #[test]
    fn out_of_range_integer_skips_row_instead_of_saturating() {
        // 70000 does not fit Int16 and -1 does not fit UInt8: each row is a
        // per-row error (skipped and counted), never a saturated value.
        let schema = make_schema(&[
            ("i16_col", DataType::Int16, true),
            ("u8_col", DataType::UInt8, true),
        ]);
        let messages: Vec<&[u8]> = vec![
            br#"{"i16_col": 1, "u8_col": 1}"#,
            br#"{"i16_col": 70000, "u8_col": 1}"#,
            br#"{"i16_col": 1, "u8_col": -1}"#,
            br#"{"i16_col": -32768, "u8_col": 255}"#,
        ];
        let (batch, errors) = deserialize_json_batch(&messages, &schema).expect("batch survives");
        assert_eq!(errors, 2, "70000 into Int16 and -1 into UInt8 are errors");
        assert_eq!(batch.num_rows(), 2);
        let i16s = batch
            .column(0)
            .as_primitive::<datafusion::arrow::datatypes::Int16Type>();
        assert_eq!((i16s.value(0), i16s.value(1)), (1, i16::MIN));
        let u8s = batch
            .column(1)
            .as_primitive::<datafusion::arrow::datatypes::UInt8Type>();
        assert_eq!((u8s.value(0), u8s.value(1)), (1, u8::MAX));
    }

    #[test]
    fn date_columns_take_integers_and_reject_strings() {
        use datafusion::arrow::datatypes::{Date32Type, Date64Type};
        let schema = make_schema(&[
            ("d32", DataType::Date32, true),
            ("d64", DataType::Date64, true),
        ]);
        let messages: Vec<&[u8]> = vec![
            br#"{"d32": 19000, "d64": 1641600000000}"#,
            br#"{"d32": -25567, "d64": -2208988800000}"#,
            br#"{"d32": null}"#,
            br#"{"d32": "2022-01-01", "d64": 0}"#,
            br#"{"d32": 1, "d64": "2022-01-01"}"#,
            br#"{"d32": 3000000000, "d64": 0}"#,
            br#"{"d32": 1, "d64": 86400001}"#,
        ];
        let (batch, errors) = deserialize_json_batch(&messages, &schema).expect("batch survives");
        assert_eq!(
            errors, 4,
            "string into either date, out-of-range Date32, Date64 with a time part"
        );
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.column(0).data_type(), &DataType::Date32);
        assert_eq!(batch.column(1).data_type(), &DataType::Date64);
        let d32 = batch.column(0).as_primitive::<Date32Type>();
        assert_eq!((d32.value(0), d32.value(1)), (19_000, -25_567));
        assert!(d32.is_null(2));
        let d64 = batch.column(1).as_primitive::<Date64Type>();
        assert_eq!(
            (d64.value(0), d64.value(1)),
            (1_641_600_000_000, -2_208_988_800_000)
        );
    }

    #[test]
    fn utf8_view_column_is_built_as_a_view_array() {
        use datafusion::arrow::array::StringViewArray;
        let schema = make_schema(&[("s", DataType::Utf8View, true)]);
        let messages: Vec<&[u8]> = vec![br#"{"s": "x"}"#, br#"{"s": null}"#, br#"{"s": 5}"#];
        let (batch, errors) = deserialize_json_batch(&messages, &schema).expect("batch survives");
        assert_eq!(errors, 1, "a number is not a string");
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .expect("StringViewArray");
        assert_eq!((column.value(0), column.is_null(1)), ("x", true));
    }

    #[test]
    fn float32_overflow_is_a_per_row_error_not_infinity() {
        let schema = make_schema(&[("ratio", DataType::Float32, true)]);
        let messages: Vec<&[u8]> = vec![
            br#"{"ratio": 0.1}"#,
            br#"{"ratio": 1e39}"#,
            br#"{"ratio": -1e39}"#,
            br#"{"ratio": 3.4e38}"#,
        ];
        let (batch, errors) = deserialize_json_batch(&messages, &schema).expect("batch survives");
        assert_eq!(errors, 2);
        let values = batch
            .column(0)
            .as_primitive::<datafusion::arrow::datatypes::Float32Type>();
        assert_eq!(values.values().to_vec(), vec![0.1_f32, 3.4e38_f32]);
    }

    #[test]
    fn list_int64_elements_must_be_integers_that_fit() {
        let list = |inner| DataType::List(Arc::new(Field::new("item", inner, true)));
        let schema = make_schema(&[("xs", list(DataType::Int64), true)]);
        let messages: Vec<&[u8]> = vec![
            br#"{"xs": [1, null, -2]}"#,
            br#"{"xs": [1, 3.5]}"#,
            br#"{"xs": [18446744073709551615]}"#,
            br#"{"xs": [2.0]}"#,
        ];
        let (batch, errors) = deserialize_json_batch(&messages, &schema).expect("batch survives");
        assert_eq!(errors, 2, "a fractional element and one above i64::MAX");
        assert_eq!(batch.num_rows(), 2);
    }

    #[test]
    fn list_of_a_type_the_builder_lacks_skips_rows_instead_of_failing_the_batch() {
        let list = |inner| DataType::List(Arc::new(Field::new("item", inner, true)));
        for inner in [DataType::Date32, DataType::Date64, DataType::Utf8View] {
            let schema = make_schema(&[("xs", list(inner), true)]);
            let messages: Vec<&[u8]> = vec![br#"{"xs": [1]}"#];
            let (batch, errors) =
                deserialize_json_batch(&messages, &schema).expect("batch must not fail");
            assert_eq!((errors, batch.num_rows()), (1, 0));
        }
    }

    #[test]
    fn wrong_json_type_for_field_skips_row() {
        let schema = make_schema(&[
            ("id", DataType::Int64, false),
            ("name", DataType::Utf8, false),
        ]);

        let messages: Vec<&[u8]> = vec![
            br#"{"id": 1, "name": "ok"}"#,               // valid
            br#"{"id": "not_a_number", "name": "bad"}"#, // string where int expected
            br#"{"id": 3, "name": 42}"#,                 // number where string expected
        ];

        let (batch, errors) =
            deserialize_json_batch(&messages, &schema).expect("should skip type-mismatched rows");

        assert_eq!(errors, 2, "2 rows with wrong types");
        assert_eq!(batch.num_rows(), 1);

        let ids = batch
            .column(0)
            .as_primitive::<datafusion::arrow::datatypes::Int64Type>();
        assert_eq!(ids.value(0), 1);
    }

    #[test]
    fn null_non_nullable_field_skips_row() {
        let schema = make_schema(&[("id", DataType::Int64, false)]);

        let messages: Vec<&[u8]> = vec![br#"{"id": null}"#];

        let (batch, errors) = deserialize_json_batch(&messages, &schema)
            .expect("should skip null non-nullable field");

        assert_eq!(errors, 1);
        assert_eq!(batch.num_rows(), 0);
    }

    #[test]
    fn all_rows_invalid_produces_empty_batch() {
        let schema = make_schema(&[
            ("id", DataType::Int64, false),
            ("name", DataType::Utf8, false),
        ]);

        let messages: Vec<&[u8]> = vec![
            b"not json",
            b"also not json",
            br"[1, 2, 3]",
            br#"{"id": 1}"#, // missing non-nullable "name"
        ];

        let (batch, errors) =
            deserialize_json_batch(&messages, &schema).expect("should handle all-invalid input");

        assert_eq!(errors, 4, "all 4 rows should be errors");
        assert_eq!(batch.num_rows(), 0, "no valid rows");
        assert_eq!(batch.num_columns(), 2, "schema columns still present");
    }

    // -- Timestamp column tests --

    #[test]
    fn timestamp_from_epoch_millis_number() {
        let schema = make_schema(&[(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        )]);

        let messages: Vec<&[u8]> = vec![br#"{"ts": 1748614981000}"#];

        let (batch, errors) =
            deserialize_json_batch(&messages, &schema).expect("should parse epoch millis number");

        assert_eq!(errors, 0);
        assert_eq!(batch.num_rows(), 1);

        let arr = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::TimestampMillisecondArray>()
            .expect("should be TimestampMillisecondArray");
        assert_eq!(arr.value(0), 1_748_614_981_000);
    }

    #[test]
    fn timestamp_from_iso8601_string() {
        let schema = make_schema(&[(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        )]);

        let messages: Vec<&[u8]> = vec![br#"{"ts": "2025-05-30T14:23:01.000Z"}"#];

        let (batch, errors) =
            deserialize_json_batch(&messages, &schema).expect("should parse ISO 8601 string");

        assert_eq!(errors, 0);
        assert_eq!(batch.num_rows(), 1);

        let arr = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::TimestampMillisecondArray>()
            .expect("should be TimestampMillisecondArray");
        let expected = chrono::DateTime::parse_from_rfc3339("2025-05-30T14:23:01.000Z")
            .unwrap()
            .timestamp_millis();
        assert_eq!(arr.value(0), expected);
    }

    #[test]
    fn timestamp_from_sql_format_string() {
        let schema = make_schema(&[(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        )]);

        let messages: Vec<&[u8]> = vec![br#"{"ts": "2025-05-30 14:23:01.000"}"#];

        let (batch, errors) =
            deserialize_json_batch(&messages, &schema).expect("should parse SQL timestamp string");

        assert_eq!(errors, 0);
        assert_eq!(batch.num_rows(), 1);

        let arr = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::TimestampMillisecondArray>()
            .expect("should be TimestampMillisecondArray");
        let expected = chrono::NaiveDateTime::parse_from_str(
            "2025-05-30 14:23:01.000",
            "%Y-%m-%d %H:%M:%S%.f",
        )
        .unwrap()
        .and_utc()
        .timestamp_millis();
        assert_eq!(arr.value(0), expected);
    }

    #[test]
    fn timestamp_from_epoch_millis_string() {
        let schema = make_schema(&[(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        )]);

        let messages: Vec<&[u8]> = vec![br#"{"ts": "1748614981000"}"#];

        let (batch, errors) = deserialize_json_batch(&messages, &schema)
            .expect("should parse epoch millis as string");

        assert_eq!(errors, 0);
        assert_eq!(batch.num_rows(), 1);

        let arr = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::TimestampMillisecondArray>()
            .expect("should be TimestampMillisecondArray");
        assert_eq!(arr.value(0), 1_748_614_981_000);
    }

    #[test]
    fn timestamp_mixed_formats_in_batch() {
        let schema = make_schema(&[("ts", DataType::Timestamp(TimeUnit::Millisecond, None), true)]);

        let messages: Vec<&[u8]> = vec![
            br#"{"ts": 1748614981000}"#,
            br#"{"ts": "2025-05-30T14:23:01.000Z"}"#,
            br#"{"ts": "2025-05-30 14:23:01.000"}"#,
            br#"{"ts": "1748614981000"}"#,
            br#"{"ts": null}"#,
        ];

        let (batch, errors) = deserialize_json_batch(&messages, &schema)
            .expect("should handle mixed timestamp formats");

        assert_eq!(errors, 0);
        assert_eq!(batch.num_rows(), 5);

        let arr = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::TimestampMillisecondArray>()
            .expect("should be TimestampMillisecondArray");

        assert_eq!(arr.value(0), 1_748_614_981_000);
        assert_eq!(
            arr.value(1),
            arr.value(0),
            "ISO 8601 should match epoch millis"
        );
        assert!(!arr.is_null(2), "SQL format should parse");
        assert_eq!(arr.value(3), 1_748_614_981_000, "epoch string should match");
        assert!(arr.is_null(4), "null should be null");
    }

    #[test]
    fn timestamp_unparseable_string_becomes_null() {
        let schema = make_schema(&[("ts", DataType::Timestamp(TimeUnit::Millisecond, None), true)]);

        let messages: Vec<&[u8]> = vec![br#"{"ts": "not-a-timestamp"}"#];

        let (batch, errors) = deserialize_json_batch(&messages, &schema)
            .expect("should handle unparseable timestamp string");

        assert_eq!(errors, 0);
        assert_eq!(batch.num_rows(), 1);

        let arr = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::TimestampMillisecondArray>()
            .expect("should be TimestampMillisecondArray");
        assert!(
            arr.is_null(0),
            "unparseable timestamp string should become null"
        );
    }

    #[test]
    fn timestamp_iso8601_with_offset() {
        let schema = make_schema(&[(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        )]);

        let messages: Vec<&[u8]> = vec![br#"{"ts": "2025-05-30T14:23:01.000+10:00"}"#];

        let (batch, errors) =
            deserialize_json_batch(&messages, &schema).expect("should parse ISO 8601 with offset");

        assert_eq!(errors, 0);
        assert_eq!(batch.num_rows(), 1);

        let arr = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::TimestampMillisecondArray>()
            .expect("should be TimestampMillisecondArray");
        let expected = chrono::DateTime::parse_from_rfc3339("2025-05-30T14:23:01.000+10:00")
            .unwrap()
            .timestamp_millis();
        assert_eq!(arr.value(0), expected);
    }

    #[test]
    fn a_string_that_is_no_timestamp_skips_its_row_only_where_one_is_required() {
        for (nullable, rows, errors) in [(false, 2, 1), (true, 3, 0)] {
            let schema = make_schema(&[(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                nullable,
            )]);
            let messages: &[&[u8]] = &[br#"{"ts":1}"#, br#"{"ts":"garbage"}"#, br#"{"ts":2}"#];

            let (batch, skipped) = deserialize_json_batch(messages, &schema).unwrap();

            assert_eq!(
                (batch.num_rows(), skipped),
                (rows, errors),
                "nullable: {nullable}"
            );
        }
    }

    #[test]
    fn a_timestamp_column_keeps_its_timezone() {
        let zoned = DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()));
        let schema = make_schema(&[("ts", zoned.clone(), false)]);

        let (batch, skipped) =
            deserialize_json_batch(&[br#"{"ts":1}"#.as_slice()], &schema).unwrap();

        assert_eq!((batch.num_rows(), skipped), (1, 0));
        assert_eq!(batch.column(0).data_type(), &zoned);
    }

    #[test]
    fn a_null_element_skips_its_row_where_elements_are_required() {
        let element = Arc::new(Field::new("item", DataType::Int64, false));
        let schema = make_schema(&[("values", DataType::List(element), false)]);
        let messages: &[&[u8]] = &[br#"{"values":[1]}"#, br#"{"values":[null]}"#];

        let (batch, skipped) = deserialize_json_batch(messages, &schema).unwrap();

        assert_eq!((batch.num_rows(), skipped), (1, 1));
    }
}
