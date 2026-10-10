// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Ingestion transform functions — derive new columns from existing columns
//! during batch or streaming ingestion.
//!
//! Derived columns are appended to the record batch schema and become available
//! as regular columns for star-tree dimensions, queries, and filtering.
//!
//! ## Expression system (Phase 2)
//!
//! Supports two config formats:
//!
//! **Legacy format** (backward compatible):
//! ```json
//! {"source_column": "event_time", "derived_column": "event_date", "function": "DATE_FROM_STRING"}
//! ```
//!
//! **Expression format** (Pinot-style):
//! ```json
//! {"columnName": "event_date", "transformFunction": "substr(event_time, 0, 10)"}
//! ```
//!
//! Supported expressions: `substr`, `dateFormat`, `toEpochSeconds`, `toEpochMillis`.

use std::sync::Arc;

use anyhow::{Context, Result, bail};
use chrono::DateTime;
use datafusion::arrow::array::{
    Array, ArrayRef, Date32Array, Int64Array, Int64Builder, RecordBatch, StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Legacy transform function enum (kept for backward compatibility)
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// Expression-based transform system
// ---------------------------------------------------------------------------

/// Expression-based transform, supporting both legacy enum functions and
/// new Pinot-style expressions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransformExpression {
    /// Legacy enum-based function from Phase 1.
    Legacy {
        source_column: String,
        function: TransformFunction,
    },
    /// `substr(column, start, length)` — extract substring (start is 0-based).
    Substr {
        column: String,
        start: usize,
        length: usize,
    },
    /// `dateFormat(column, pattern)` — format a timestamp column with chrono pattern.
    DateFormat { column: String, pattern: String },
    /// `toEpochSeconds(column)` — convert timestamp to epoch seconds.
    ToEpochSeconds { column: String },
    /// `toEpochMillis(column)` — convert timestamp to epoch millis.
    ToEpochMillis { column: String },
}

impl TransformExpression {
    /// The source column name this expression reads from.
    pub fn source_column(&self) -> &str {
        match self {
            Self::Legacy { source_column, .. } => source_column,
            Self::Substr { column, .. }
            | Self::DateFormat { column, .. }
            | Self::ToEpochSeconds { column }
            | Self::ToEpochMillis { column } => column,
        }
    }

    /// Whether this expression's output preserves sort order relative to its
    /// source, making range predicates translatable.
    ///
    /// - Legacy: delegates to `TransformFunction::is_range_translatable`.
    /// - `Substr` with `start == 0`: prefix extraction preserves order.
    /// - `DateFormat` with pattern starting with `%Y`: year-first preserves order.
    /// - `ToEpochSeconds` / `ToEpochMillis`: monotonic conversions.
    pub fn is_range_translatable(&self) -> bool {
        match self {
            Self::Legacy { function, .. } => function.is_range_translatable(),
            Self::Substr { start, .. } => *start == 0,
            Self::DateFormat { pattern, .. } => pattern.starts_with("%Y"),
            Self::ToEpochSeconds { .. } | Self::ToEpochMillis { .. } => true,
        }
    }

    /// The Arrow output data type for this expression.
    ///
    /// `Utf8` for most expressions, `Int64` for epoch conversions.
    pub const fn output_type(&self) -> DataType {
        match self {
            Self::ToEpochSeconds { .. } | Self::ToEpochMillis { .. } => DataType::Int64,
            Self::Legacy { .. } | Self::Substr { .. } | Self::DateFormat { .. } => DataType::Utf8,
        }
    }
}

// ---------------------------------------------------------------------------
// Expression parser
// ---------------------------------------------------------------------------

/// Parse a Pinot-style expression string into a `TransformExpression`.
///
/// Supported function-call syntax:
/// - `substr(column, start, length)`
/// - `dateFormat(column, 'pattern')` — Java date patterns are converted to chrono
/// - `toEpochSeconds(column)`
/// - `toEpochMillis(column)`
pub fn parse_transform_expression(expr: &str) -> Result<TransformExpression> {
    let expr = expr.trim();

    // Find the opening paren.
    let paren_pos = expr
        .find('(')
        .with_context(|| format!("invalid expression: missing '(' in '{expr}'"))?;

    // The expression must end with ')'.
    if !expr.ends_with(')') {
        bail!("invalid expression: missing closing ')' in '{expr}'");
    }

    let func_name = expr[..paren_pos].trim();
    let args_str = &expr[paren_pos + 1..expr.len() - 1];

    match func_name {
        "substr" => parse_substr_args(args_str),
        "dateFormat" => parse_date_format_args(args_str),
        "toEpochSeconds" => {
            parse_single_column_arg(args_str).map(|col| TransformExpression::ToEpochSeconds {
                column: col.to_owned(),
            })
        }
        "toEpochMillis" => {
            parse_single_column_arg(args_str).map(|col| TransformExpression::ToEpochMillis {
                column: col.to_owned(),
            })
        }
        other => bail!("unknown transform function: '{other}'"),
    }
}

/// Parse `column, start, length` for `substr`.
fn parse_substr_args(args: &str) -> Result<TransformExpression> {
    let parts: Vec<&str> = args.splitn(3, ',').map(str::trim).collect();
    if parts.len() != 3 {
        bail!(
            "substr requires 3 arguments (column, start, length), got {}",
            parts.len()
        );
    }

    let column = parts[0].to_owned();
    let start: usize = parts[1]
        .parse()
        .with_context(|| format!("invalid start index '{}' in substr", parts[1]))?;
    let length: usize = parts[2]
        .parse()
        .with_context(|| format!("invalid length '{}' in substr", parts[2]))?;

    Ok(TransformExpression::Substr {
        column,
        start,
        length,
    })
}

/// Parse `column, 'pattern'` for `dateFormat`.
fn parse_date_format_args(args: &str) -> Result<TransformExpression> {
    // Split on the first comma only.
    let comma_pos = args
        .find(',')
        .context("dateFormat requires 2 arguments (column, 'pattern')")?;

    let column = args[..comma_pos].trim().to_owned();
    let pattern_raw = args[comma_pos + 1..].trim();

    // Strip surrounding quotes (single or double).
    let pattern_raw = pattern_raw
        .strip_prefix('\'')
        .and_then(|s| s.strip_suffix('\''))
        .or_else(|| {
            pattern_raw
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
        })
        .unwrap_or(pattern_raw);

    let chrono_pattern = convert_java_pattern_to_chrono(pattern_raw);

    Ok(TransformExpression::DateFormat {
        column,
        pattern: chrono_pattern,
    })
}

/// Parse a single column argument for `toEpochSeconds`/`toEpochMillis`.
fn parse_single_column_arg(args: &str) -> Result<&str> {
    let trimmed = args.trim();
    if trimmed.is_empty() {
        bail!("expected a column name argument");
    }
    // Reject if there's a comma (multiple args).
    if trimmed.contains(',') {
        bail!("expected exactly 1 argument, got multiple");
    }
    Ok(trimmed)
}

/// Convert a Java date format pattern to a chrono format pattern.
///
/// Handles common Java patterns:
/// - `yyyy` -> `%Y`
/// - `MM` -> `%m`
/// - `dd` -> `%d`
/// - `HH` -> `%H`
/// - `mm` -> `%M`
/// - `ss` -> `%S`
fn convert_java_pattern_to_chrono(java_pattern: &str) -> String {
    let mut result = java_pattern.to_owned();
    // Order matters: replace longest patterns first to avoid partial matches.
    // `yyyy` before `yy`, `MM` is case-sensitive vs `mm`.
    result = result.replace("yyyy", "%Y");
    result = result.replace("MM", "%m");
    result = result.replace("dd", "%d");
    result = result.replace("HH", "%H");
    result = result.replace("mm", "%M");
    result = result.replace("ss", "%S");
    result
}

// ---------------------------------------------------------------------------
// TransformConfig — backward-compatible configuration
// ---------------------------------------------------------------------------

/// Configuration for a single derived column.
///
/// Supports two JSON formats:
///
/// **Legacy format**: `{"source_column": "x", "derived_column": "y", "function": "DATE_FROM_STRING"}`
///
/// **Expression format**: `{"columnName": "y", "transformFunction": "substr(x, 0, 10)"}`
///
/// Internally, both formats are normalised to `{derived_column, expression}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransformConfig {
    /// Name of the new derived column to create.
    pub derived_column: String,
    /// The expression to evaluate.
    pub expression: TransformExpression,
}

/// Preflight one streaming row before calling allocation-producing transforms.
///
/// String substrings cannot exceed the input bytes. Legacy dates have fixed
/// 13-byte output; chrono directives have a bounded textual expansion for its
/// supported timestamp range (64 bytes per pattern byte includes modifiers).
pub fn streaming_allocation_bound(
    payload_bytes: usize,
    transforms: &[TransformConfig],
) -> Result<usize> {
    transforms.iter().try_fold(0usize, |total, transform| {
        let text = match &transform.expression {
            TransformExpression::Substr { .. } => payload_bytes,
            TransformExpression::DateFormat { pattern, .. } => pattern
                .len()
                .checked_mul(64)
                .context("date format capacity overflow")?,
            TransformExpression::Legacy { .. } => 13,
            TransformExpression::ToEpochSeconds { .. }
            | TransformExpression::ToEpochMillis { .. } => 0,
        };
        // Builder data can coexist with the temporary formatted String; both
        // grow geometrically. Header/null/offset/default capacities are fixed.
        total
            .checked_add(
                text.checked_mul(6)
                    .context("transform text capacity overflow")?,
            )
            .and_then(|bytes| bytes.checked_add(2048))
            .context("transform allocation bound overflow")
    })
}

impl TransformConfig {
    /// Convenience constructor for legacy-format configs.
    ///
    /// Creates a `TransformConfig` from the old `{source_column, derived_column,
    /// function}` triple. Useful in tests and internal code that still works
    /// with the legacy enum.
    pub fn legacy(
        source_column: impl Into<String>,
        derived_column: impl Into<String>,
        function: TransformFunction,
    ) -> Self {
        Self {
            derived_column: derived_column.into(),
            expression: TransformExpression::Legacy {
                source_column: source_column.into(),
                function,
            },
        }
    }

    /// The source column name this transform reads from.
    pub fn source_column(&self) -> &str {
        self.expression.source_column()
    }
}

// -- Custom serde for backward compatibility --

/// Intermediate struct for deserializing the legacy JSON format.
#[derive(Deserialize)]
struct LegacyFormat {
    source_column: String,
    derived_column: String,
    function: TransformFunction,
}

/// Intermediate struct for deserializing the new expression JSON format.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExpressionFormat {
    column_name: String,
    transform_function: String,
}

impl<'de> Deserialize<'de> for TransformConfig {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        // Deserialize into a generic JSON value first, then try both formats.
        let value = serde_json::Value::deserialize(deserializer)?;

        // Try legacy format first (has "source_column" key).
        if value.get("source_column").is_some() || value.get("function").is_some() {
            let legacy: LegacyFormat =
                serde_json::from_value(value).map_err(serde::de::Error::custom)?;
            return Ok(Self {
                derived_column: legacy.derived_column,
                expression: TransformExpression::Legacy {
                    source_column: legacy.source_column,
                    function: legacy.function,
                },
            });
        }

        // Try expression format (has "columnName" key).
        if value.get("columnName").is_some() || value.get("transformFunction").is_some() {
            let expr_fmt: ExpressionFormat =
                serde_json::from_value(value).map_err(serde::de::Error::custom)?;
            let expression = parse_transform_expression(&expr_fmt.transform_function)
                .map_err(serde::de::Error::custom)?;
            return Ok(Self {
                derived_column: expr_fmt.column_name,
                expression,
            });
        }

        Err(serde::de::Error::custom(
            "unrecognised transform config format: expected 'source_column'+'function' \
             (legacy) or 'columnName'+'transformFunction' (expression)",
        ))
    }
}

impl Serialize for TransformConfig {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeMap;

        if let TransformExpression::Legacy {
            source_column,
            function,
        } = &self.expression
        {
            // Serialize in legacy format for backward compatibility.
            let mut map = serializer.serialize_map(Some(3))?;
            map.serialize_entry("source_column", source_column)?;
            map.serialize_entry("derived_column", &self.derived_column)?;
            map.serialize_entry("function", function)?;
            map.end()
        } else {
            // Serialize in expression format.
            let expr_str = expression_to_string(&self.expression);
            let mut map = serializer.serialize_map(Some(2))?;
            map.serialize_entry("columnName", &self.derived_column)?;
            map.serialize_entry("transformFunction", &expr_str)?;
            map.end()
        }
    }
}

/// Convert a `TransformExpression` to its string representation for
/// serialization in expression format.
fn expression_to_string(expr: &TransformExpression) -> String {
    match expr {
        TransformExpression::Legacy { .. } => {
            // Should not be called for legacy — handled separately in Serialize.
            unreachable!("expression_to_string called on Legacy variant")
        }
        TransformExpression::Substr {
            column,
            start,
            length,
        } => format!("substr({column}, {start}, {length})"),
        TransformExpression::DateFormat { column, pattern } => {
            let java_pattern = convert_chrono_pattern_to_java(pattern);
            format!("dateFormat({column}, '{java_pattern}')")
        }
        TransformExpression::ToEpochSeconds { column } => format!("toEpochSeconds({column})"),
        TransformExpression::ToEpochMillis { column } => format!("toEpochMillis({column})"),
    }
}

/// Convert a chrono format pattern back to Java format pattern for
/// serialization round-tripping.
fn convert_chrono_pattern_to_java(chrono_pattern: &str) -> String {
    let mut result = chrono_pattern.to_owned();
    // Reverse of convert_java_pattern_to_chrono. Order matters: replace
    // longest patterns first.
    result = result.replace("%Y", "yyyy");
    result = result.replace("%m", "MM");
    result = result.replace("%d", "dd");
    result = result.replace("%H", "HH");
    result = result.replace("%M", "mm");
    result = result.replace("%S", "ss");
    result
}

// ---------------------------------------------------------------------------
// Literal translation for the optimizer
// ---------------------------------------------------------------------------

/// Translate a timestamp literal value to the derived dimension value
/// that would be produced by the given transform expression.
///
/// Used by the optimizer to translate range predicates on source columns
/// (e.g., `event_time >= '2026-05-25 14:30:00'`) to predicates on derived
/// dimension columns (e.g., `event_date >= '2026-05-25'`).
///
/// Supports:
/// - Millisecond epoch integers (e.g., `"1748617381000"`)
/// - ISO timestamp strings (e.g., `"2026-05-25 14:30:00.000"` or `"2026-05-25T14:30:00"`)
///
/// Returns `None` if the literal cannot be parsed or the expression isn't
/// range-translatable.
pub fn translate_literal_to_dimension(
    literal: &str,
    expression: &TransformExpression,
) -> Option<String> {
    if !expression.is_range_translatable() {
        return None;
    }

    match expression {
        TransformExpression::Legacy { function, .. } => {
            translate_literal_legacy(literal, *function)
        }
        TransformExpression::Substr { start, length, .. } => {
            if *start != 0 {
                return None;
            }
            let result: String = literal.chars().take(*length).collect();
            Some(result)
        }
        TransformExpression::DateFormat { pattern, .. } => {
            let dt = parse_literal_to_datetime(literal)?;
            Some(dt.format(pattern).to_string())
        }
        TransformExpression::ToEpochSeconds { .. } => {
            let dt = parse_literal_to_datetime(literal)?;
            Some(dt.and_utc().timestamp().to_string())
        }
        TransformExpression::ToEpochMillis { .. } => {
            let dt = parse_literal_to_datetime(literal)?;
            Some(dt.and_utc().timestamp_millis().to_string())
        }
    }
}

/// Whether a range-predicate literal sits exactly on a granule boundary of
/// the expression's output domain (e.g. `2026-06-10 07:00:00` for an
/// hour-granularity transform).
///
/// A translated predicate is an exact substitute for the raw predicate only
/// when the bound literal is granule-aligned (the optimizer additionally
/// checks that the bound's inclusivity matches the truncation direction).
/// For a misaligned literal the truncated value no longer represents the
/// same point on the timeline, so the translated predicate is merely a
/// superset filter and must not replace the raw row filter (FLA-93).
///
/// Literals that cannot be parsed are reported as misaligned — the caller
/// keeps the raw predicate, which is always correct.
pub fn is_literal_granule_aligned(literal: &str, expression: &TransformExpression) -> bool {
    use chrono::Timelike;

    match expression {
        TransformExpression::Legacy { function, .. } => match function {
            TransformFunction::DateFromTimestamp | TransformFunction::DateFromString => {
                parse_literal_to_datetime(literal)
                    .is_some_and(|dt| dt.time() == chrono::NaiveTime::MIN)
            }
            TransformFunction::HourFromTimestamp | TransformFunction::HourFromString => {
                parse_literal_to_datetime(literal)
                    .is_some_and(|dt| dt.minute() == 0 && dt.second() == 0 && dt.nanosecond() == 0)
            }
        },
        // Prefix extraction: a literal no longer than the kept prefix is its
        // own truncation, so lexicographic comparison against the derived
        // column sees the full literal.
        TransformExpression::Substr { start, length, .. } => {
            *start == 0 && literal.chars().count() <= *length
        }
        TransformExpression::DateFormat { pattern, .. } => parse_literal_to_datetime(literal)
            .is_some_and(|dt| datetime_aligned_to_pattern(&dt, pattern)),
        // Epoch seconds keep everything down to the second.
        TransformExpression::ToEpochSeconds { .. } => {
            parse_literal_to_datetime(literal).is_some_and(|dt| dt.nanosecond() == 0)
        }
        // Epoch millis is lossless for millisecond-precision literals (the
        // optimizer normalizes timestamp scalars to epoch millis).
        TransformExpression::ToEpochMillis { .. } => {
            parse_literal_to_datetime(literal).is_some_and(|dt| dt.nanosecond() % 1_000_000 == 0)
        }
    }
}

/// Whether `dt` is aligned to the granularity captured by a `dateFormat`
/// pattern: every component FINER than the finest specifier in the pattern
/// must be at its minimum.
fn datetime_aligned_to_pattern(dt: &chrono::NaiveDateTime, pattern: &str) -> bool {
    use chrono::{Datelike, Timelike};

    if pattern.contains("%S") {
        return dt.nanosecond() == 0;
    }
    if pattern.contains("%M") {
        return dt.second() == 0 && dt.nanosecond() == 0;
    }
    if pattern.contains("%H") {
        return dt.minute() == 0 && dt.second() == 0 && dt.nanosecond() == 0;
    }
    if pattern.contains("%d") {
        return dt.time() == chrono::NaiveTime::MIN;
    }
    if pattern.contains("%m") {
        return dt.day() == 1 && dt.time() == chrono::NaiveTime::MIN;
    }
    if pattern.contains("%Y") {
        return dt.month() == 1 && dt.day() == 1 && dt.time() == chrono::NaiveTime::MIN;
    }
    false
}

/// Legacy translate helper — handles the old `TransformFunction` enum.
fn translate_literal_legacy(literal: &str, function: TransformFunction) -> Option<String> {
    match function {
        TransformFunction::DateFromTimestamp => {
            let dt = parse_literal_to_datetime(literal)?;
            Some(dt.format("%Y-%m-%d").to_string())
        }
        TransformFunction::DateFromString => {
            if literal.len() >= 10 {
                Some(literal[..10].to_owned())
            } else {
                Some(literal.to_owned())
            }
        }
        TransformFunction::HourFromString => {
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

    // Try date-only format.
    if let Ok(date) = chrono::NaiveDate::parse_from_str(literal, "%Y-%m-%d") {
        return date.and_hms_opt(0, 0, 0);
    }

    None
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
/// - Source column has a compatible type for the expression.
/// - Derived column name does not collide with existing schema fields.
/// - Derived column names are unique across all transform configs.
pub fn validate_transforms(transforms: &[TransformConfig], schema: &Schema) -> Result<()> {
    let mut seen_derived: Vec<&str> = Vec::with_capacity(transforms.len());

    for tc in transforms {
        let source_col = tc.source_column();

        // Source column must exist.
        let field = schema.field_with_name(source_col).with_context(|| {
            format!("transform source column '{source_col}' not found in schema")
        })?;

        // Validate source column type is compatible with the expression.
        let type_ok = match &tc.expression {
            TransformExpression::Legacy { function, .. } => match function {
                TransformFunction::DateFromTimestamp | TransformFunction::HourFromTimestamp => {
                    is_timestamp_compatible(field.data_type())
                }
                TransformFunction::DateFromString | TransformFunction::HourFromString => {
                    matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8)
                }
            },
            TransformExpression::Substr { .. } => {
                matches!(field.data_type(), DataType::Utf8 | DataType::LargeUtf8)
            }
            TransformExpression::DateFormat { .. }
            | TransformExpression::ToEpochSeconds { .. }
            | TransformExpression::ToEpochMillis { .. } => {
                is_timestamp_compatible(field.data_type())
            }
        };
        if !type_ok {
            bail!(
                "transform source column '{}' has type {} which is not compatible \
                 with expression {:?}",
                source_col,
                field.data_type(),
                tc.expression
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
/// Appends a field for each transform config to the base schema, using the
/// expression's output type (`Utf8` for most, `Int64` for epoch conversions).
pub fn compute_full_schema(base_schema: &Schema, transforms: &[TransformConfig]) -> Schema {
    let mut fields: Vec<Arc<Field>> = base_schema.fields().iter().map(Arc::clone).collect();
    for tc in transforms {
        fields.push(Arc::new(Field::new(
            &tc.derived_column,
            tc.expression.output_type(),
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
        Date64Array, TimestampMicrosecondArray, TimestampMillisecondArray,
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

/// Derive a column by extracting a substring (expression-based).
fn derive_column_substr(source: &dyn Array, start: usize, length: usize) -> Result<ArrayRef> {
    let len = source.len();
    let mut builder = StringBuilder::with_capacity(len, 0);

    macro_rules! substr_loop {
        ($arr:expr) => {
            for i in 0..$arr.len() {
                if $arr.is_null(i) {
                    builder.append_null();
                } else {
                    let val = $arr.value(i);
                    let result: String = val.chars().skip(start).take(length).collect();
                    builder.append_value(&result);
                }
            }
        };
    }

    if let Some(arr) = source
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
    {
        substr_loop!(arr);
    } else if let Some(arr) = source
        .as_any()
        .downcast_ref::<datafusion::arrow::array::LargeStringArray>()
    {
        substr_loop!(arr);
    } else {
        bail!(
            "expected StringArray or LargeStringArray for substr, got {}",
            source.data_type()
        );
    }

    Ok(Arc::new(builder.finish()))
}

/// Derive a column by formatting a timestamp with a chrono pattern.
fn derive_column_date_format(millis: &[Option<i64>], pattern: &str) -> Result<ArrayRef> {
    let mut builder = StringBuilder::with_capacity(millis.len(), millis.len() * pattern.len());

    for &opt_ms in millis {
        match opt_ms {
            None => builder.append_null(),
            Some(ms) => {
                let dt = millis_to_datetime(ms)?;
                builder.append_value(dt.format(pattern).to_string());
            }
        }
    }

    Ok(Arc::new(builder.finish()))
}

/// Derive a column by converting timestamps to epoch seconds.
fn derive_column_to_epoch_seconds(millis: &[Option<i64>]) -> ArrayRef {
    let mut builder = Int64Builder::with_capacity(millis.len());

    for &opt_ms in millis {
        match opt_ms {
            None => builder.append_null(),
            Some(ms) => builder.append_value(ms / 1000),
        }
    }

    Arc::new(builder.finish())
}

/// Derive a column by converting timestamps to epoch milliseconds.
fn derive_column_to_epoch_millis(millis: &[Option<i64>]) -> ArrayRef {
    let mut builder = Int64Builder::with_capacity(millis.len());

    for &opt_ms in millis {
        match opt_ms {
            None => builder.append_null(),
            Some(ms) => builder.append_value(ms),
        }
    }

    Arc::new(builder.finish())
}

/// Apply transform configs to a `RecordBatch`, appending derived columns.
///
/// For each transform config, extracts the source column, derives a new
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
        let source_col_name = tc.source_column();
        let col_idx = base_schema
            .index_of(source_col_name)
            .with_context(|| format!("source column '{source_col_name}' not found in batch"))?;
        let source_col = batch.column(col_idx);

        let derived = match &tc.expression {
            TransformExpression::Legacy { function, .. } => match function {
                TransformFunction::DateFromTimestamp | TransformFunction::HourFromTimestamp => {
                    let millis = extract_millis(source_col.as_ref())?;
                    derive_column_from_millis(&millis, *function)?
                }
                TransformFunction::DateFromString | TransformFunction::HourFromString => {
                    derive_column_from_string(source_col.as_ref(), *function)?
                }
            },
            TransformExpression::Substr { start, length, .. } => {
                derive_column_substr(source_col.as_ref(), *start, *length)?
            }
            TransformExpression::DateFormat { pattern, .. } => {
                let millis = extract_millis(source_col.as_ref())?;
                derive_column_date_format(&millis, pattern)?
            }
            TransformExpression::ToEpochSeconds { .. } => {
                let millis = extract_millis(source_col.as_ref())?;
                derive_column_to_epoch_seconds(&millis)
            }
            TransformExpression::ToEpochMillis { .. } => {
                let millis = extract_millis(source_col.as_ref())?;
                derive_column_to_epoch_millis(&millis)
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
        let batch = make_ts_millis_batch(&schema, &[1, 2], &[1_780_050_600_000, 1_780_137_000_000]);

        let transforms = vec![TransformConfig::legacy(
            "event_time",
            "event_date",
            TransformFunction::DateFromTimestamp,
        )];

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
        let batch = make_ts_millis_batch(&schema, &[1, 2], &[1_780_050_600_000, 1_780_096_500_000]);

        let transforms = vec![TransformConfig::legacy(
            "event_time",
            "event_hour",
            TransformFunction::HourFromTimestamp,
        )];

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
        let batch = make_ts_millis_batch(&schema, &[1], &[1_780_063_200_000]);

        let transforms = vec![
            TransformConfig::legacy(
                "event_time",
                "event_date",
                TransformFunction::DateFromTimestamp,
            ),
            TransformConfig::legacy(
                "event_time",
                "event_hour",
                TransformFunction::HourFromTimestamp,
            ),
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

        let transforms = vec![TransformConfig::legacy(
            "nonexistent",
            "out",
            TransformFunction::DateFromTimestamp,
        )];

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
            TransformConfig::legacy("ts", "dup", TransformFunction::DateFromTimestamp),
            TransformConfig::legacy("ts", "dup", TransformFunction::HourFromTimestamp),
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

        let transforms = vec![TransformConfig::legacy(
            "ts",
            "id", // conflicts with existing "id"
            TransformFunction::DateFromTimestamp,
        )];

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

        let transforms = vec![TransformConfig::legacy(
            "name",
            "out",
            TransformFunction::DateFromTimestamp,
        )];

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
        let ts_arr = TimestampMicrosecondArray::from(vec![1_780_050_600_000_000i64]);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ts_arr)])
            .expect("create batch");

        let transforms = vec![TransformConfig::legacy(
            "ts",
            "d",
            TransformFunction::DateFromTimestamp,
        )];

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
        let ts_arr = TimestampSecondArray::from(vec![1_780_096_500i64]);
        let batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ts_arr)]).expect("batch");

        let transforms = vec![TransformConfig::legacy(
            "ts",
            "h",
            TransformFunction::HourFromTimestamp,
        )];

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
        let arr = Date64Array::from(vec![1_780_012_800_000i64]);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)]).expect("batch");

        let transforms = vec![TransformConfig::legacy(
            "d64",
            "out",
            TransformFunction::DateFromTimestamp,
        )];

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
        let arr = Date32Array::from(vec![20_602i32]);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)]).expect("batch");

        let transforms = vec![TransformConfig::legacy(
            "d32",
            "out",
            TransformFunction::DateFromTimestamp,
        )];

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
        let arr = Int64Array::from(vec![1_780_050_600_000i64]);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)]).expect("batch");

        let transforms = vec![TransformConfig::legacy(
            "epoch_ms",
            "event_date",
            TransformFunction::DateFromTimestamp,
        )];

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

        let transforms = vec![TransformConfig::legacy(
            "event_time",
            "event_date",
            TransformFunction::DateFromTimestamp,
        )];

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
            TransformConfig::legacy("ts", "date", TransformFunction::DateFromTimestamp),
            TransformConfig::legacy("ts", "hour", TransformFunction::HourFromTimestamp),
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
            TransformConfig::legacy(
                "event_time",
                "event_date",
                TransformFunction::DateFromTimestamp,
            ),
            TransformConfig::legacy(
                "event_time",
                "event_hour",
                TransformFunction::HourFromTimestamp,
            ),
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

    // -- is_literal_granule_aligned (FLA-93) --

    fn date_expr() -> TransformExpression {
        TransformExpression::Legacy {
            source_column: "ts".to_owned(),
            function: TransformFunction::DateFromTimestamp,
        }
    }

    fn hour_expr() -> TransformExpression {
        TransformExpression::Legacy {
            source_column: "ts".to_owned(),
            function: TransformFunction::HourFromTimestamp,
        }
    }

    #[test]
    fn aligned_midnight_is_day_aligned() {
        assert!(is_literal_granule_aligned(
            "2026-06-10 00:00:00",
            &date_expr()
        ));
        assert!(is_literal_granule_aligned("2026-06-10", &date_expr()));
    }

    #[test]
    fn mid_day_is_not_day_aligned() {
        assert!(!is_literal_granule_aligned(
            "2026-06-10 07:10:00",
            &date_expr()
        ));
        assert!(!is_literal_granule_aligned(
            "2026-06-10 23:59:59",
            &date_expr()
        ));
    }

    #[test]
    fn top_of_hour_is_hour_aligned() {
        assert!(is_literal_granule_aligned(
            "2026-06-10 07:00:00",
            &hour_expr()
        ));
    }

    #[test]
    fn mid_hour_is_not_hour_aligned() {
        assert!(!is_literal_granule_aligned(
            "2026-06-10 07:10:00",
            &hour_expr()
        ));
        assert!(!is_literal_granule_aligned(
            "2026-06-10 07:00:01",
            &hour_expr()
        ));
        assert!(!is_literal_granule_aligned(
            "2026-06-10 07:00:00.500",
            &hour_expr()
        ));
    }

    #[test]
    fn epoch_millis_literal_alignment() {
        // 2026-06-10 07:00:00 UTC = 1781074800000 ms; +1s is misaligned.
        assert!(is_literal_granule_aligned("1781074800000", &hour_expr()));
        assert!(!is_literal_granule_aligned("1781074801000", &hour_expr()));
    }

    #[test]
    fn unparseable_literal_is_not_aligned() {
        assert!(!is_literal_granule_aligned("not-a-timestamp", &hour_expr()));
    }

    #[test]
    fn substr_prefix_alignment_depends_on_length() {
        let expr = TransformExpression::Substr {
            column: "ts".to_owned(),
            start: 0,
            length: 10,
        };
        // A literal that IS its own truncation is aligned.
        assert!(is_literal_granule_aligned("2026-06-10", &expr));
        // A longer literal loses information when truncated.
        assert!(!is_literal_granule_aligned("2026-06-10 07:00:00", &expr));
    }

    #[test]
    fn date_format_pattern_alignment() {
        let day = TransformExpression::DateFormat {
            column: "ts".to_owned(),
            pattern: "%Y-%m-%d".to_owned(),
        };
        assert!(is_literal_granule_aligned("2026-06-10 00:00:00", &day));
        assert!(!is_literal_granule_aligned("2026-06-10 07:00:00", &day));

        let hour = TransformExpression::DateFormat {
            column: "ts".to_owned(),
            pattern: "%Y-%m-%d %H".to_owned(),
        };
        assert!(is_literal_granule_aligned("2026-06-10 07:00:00", &hour));
        assert!(!is_literal_granule_aligned("2026-06-10 07:30:00", &hour));
    }

    #[test]
    fn epoch_conversions_alignment() {
        let secs = TransformExpression::ToEpochSeconds {
            column: "ts".to_owned(),
        };
        assert!(is_literal_granule_aligned("2026-06-10 07:10:05", &secs));
        assert!(!is_literal_granule_aligned(
            "2026-06-10 07:10:05.250",
            &secs
        ));

        let millis = TransformExpression::ToEpochMillis {
            column: "ts".to_owned(),
        };
        assert!(is_literal_granule_aligned(
            "2026-06-10 07:10:05.250",
            &millis
        ));
        assert!(is_literal_granule_aligned("1781074801000", &millis));
    }

    // -- translate_literal_to_dimension --

    #[test]
    fn translate_epoch_millis_to_date() {
        let expr = TransformExpression::Legacy {
            source_column: "ts".to_owned(),
            function: TransformFunction::DateFromTimestamp,
        };
        let result = translate_literal_to_dimension("1748617381000", &expr);
        assert_eq!(result, Some("2025-05-30".to_owned()));
    }

    #[test]
    fn translate_iso_space_delimited_to_date() {
        let expr = TransformExpression::Legacy {
            source_column: "ts".to_owned(),
            function: TransformFunction::DateFromTimestamp,
        };
        let result = translate_literal_to_dimension("2026-05-25 14:30:00", &expr);
        assert_eq!(result, Some("2026-05-25".to_owned()));
    }

    #[test]
    fn translate_iso_t_delimited_to_date() {
        let expr = TransformExpression::Legacy {
            source_column: "ts".to_owned(),
            function: TransformFunction::DateFromTimestamp,
        };
        let result = translate_literal_to_dimension("2026-05-25T14:30:00", &expr);
        assert_eq!(result, Some("2026-05-25".to_owned()));
    }

    #[test]
    fn translate_iso_with_millis_to_date() {
        let expr = TransformExpression::Legacy {
            source_column: "ts".to_owned(),
            function: TransformFunction::DateFromTimestamp,
        };
        let result = translate_literal_to_dimension("2026-05-25 14:30:00.000", &expr);
        assert_eq!(result, Some("2026-05-25".to_owned()));
    }

    #[test]
    fn translate_date_only_to_date() {
        let expr = TransformExpression::Legacy {
            source_column: "ts".to_owned(),
            function: TransformFunction::DateFromTimestamp,
        };
        let result = translate_literal_to_dimension("2026-05-25", &expr);
        assert_eq!(result, Some("2026-05-25".to_owned()));
    }

    #[test]
    fn translate_date_from_string_takes_first_10_chars() {
        let expr = TransformExpression::Legacy {
            source_column: "ts".to_owned(),
            function: TransformFunction::DateFromString,
        };
        let result = translate_literal_to_dimension("2026-05-25 14:30:00.000", &expr);
        assert_eq!(result, Some("2026-05-25".to_owned()));
    }

    #[test]
    fn translate_hour_from_string_takes_first_13_chars() {
        let expr = TransformExpression::Legacy {
            source_column: "ts".to_owned(),
            function: TransformFunction::HourFromString,
        };
        let result = translate_literal_to_dimension("2026-05-25 14:30:00", &expr);
        assert_eq!(result, Some("2026-05-25 14".to_owned()));
    }

    #[test]
    fn translate_hour_from_timestamp_returns_date_and_hour() {
        let expr = TransformExpression::Legacy {
            source_column: "ts".to_owned(),
            function: TransformFunction::HourFromTimestamp,
        };
        let result = translate_literal_to_dimension("2026-05-25 14:30:00", &expr);
        assert_eq!(
            result,
            Some("2026-05-25 14".to_owned()),
            "HourFromTimestamp should translate to YYYY-MM-DD HH"
        );
    }

    #[test]
    fn translate_short_literal_for_date_from_string() {
        let expr = TransformExpression::Legacy {
            source_column: "ts".to_owned(),
            function: TransformFunction::DateFromString,
        };
        let result = translate_literal_to_dimension("2026", &expr);
        assert_eq!(
            result,
            Some("2026".to_owned()),
            "short literal should be returned as-is"
        );
    }

    #[test]
    fn translate_unparseable_literal_returns_none() {
        let expr = TransformExpression::Legacy {
            source_column: "ts".to_owned(),
            function: TransformFunction::DateFromTimestamp,
        };
        let result = translate_literal_to_dimension("not-a-timestamp", &expr);
        assert_eq!(result, None);
    }

    // ========================================================================
    // Expression parser tests
    // ========================================================================

    #[test]
    fn parse_substr_expression() {
        let expr = parse_transform_expression("substr(event_time, 0, 10)").expect("should parse");
        assert_eq!(
            expr,
            TransformExpression::Substr {
                column: "event_time".to_owned(),
                start: 0,
                length: 10,
            }
        );
    }

    #[test]
    fn parse_substr_with_nonzero_start() {
        let expr = parse_transform_expression("substr(col, 5, 3)").expect("should parse");
        assert_eq!(
            expr,
            TransformExpression::Substr {
                column: "col".to_owned(),
                start: 5,
                length: 3,
            }
        );
    }

    #[test]
    fn parse_date_format_expression() {
        let expr = parse_transform_expression("dateFormat(event_time, 'yyyy-MM-dd')")
            .expect("should parse");
        assert_eq!(
            expr,
            TransformExpression::DateFormat {
                column: "event_time".to_owned(),
                pattern: "%Y-%m-%d".to_owned(),
            }
        );
    }

    #[test]
    fn parse_date_format_with_time() {
        let expr = parse_transform_expression("dateFormat(ts, 'yyyy-MM-dd HH:mm:ss')")
            .expect("should parse");
        assert_eq!(
            expr,
            TransformExpression::DateFormat {
                column: "ts".to_owned(),
                pattern: "%Y-%m-%d %H:%M:%S".to_owned(),
            }
        );
    }

    #[test]
    fn parse_to_epoch_seconds() {
        let expr = parse_transform_expression("toEpochSeconds(event_time)").expect("should parse");
        assert_eq!(
            expr,
            TransformExpression::ToEpochSeconds {
                column: "event_time".to_owned(),
            }
        );
    }

    #[test]
    fn parse_to_epoch_millis() {
        let expr = parse_transform_expression("toEpochMillis(ts)").expect("should parse");
        assert_eq!(
            expr,
            TransformExpression::ToEpochMillis {
                column: "ts".to_owned(),
            }
        );
    }

    #[test]
    fn parse_unknown_function_errors() {
        let result = parse_transform_expression("unknownFunc(col)");
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("unknown transform function"),
            "should mention unknown function, got: {err}"
        );
    }

    #[test]
    fn parse_missing_parens_errors() {
        let result = parse_transform_expression("substr");
        assert!(result.is_err());
    }

    #[test]
    fn parse_missing_closing_paren_errors() {
        let result = parse_transform_expression("substr(col, 0, 10");
        assert!(result.is_err());
    }

    #[test]
    fn parse_substr_wrong_arg_count_errors() {
        let result = parse_transform_expression("substr(col, 0)");
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("3 arguments"),
            "should mention 3 arguments, got: {err}"
        );
    }

    // ========================================================================
    // Expression-based serde tests
    // ========================================================================

    #[test]
    fn deserialize_legacy_format() {
        let json = r#"{"source_column": "event_time", "derived_column": "event_date", "function": "DATE_FROM_STRING"}"#;
        let config: TransformConfig = serde_json::from_str(json).expect("should deserialize");
        assert_eq!(config.derived_column, "event_date");
        assert_eq!(config.source_column(), "event_time");
        assert_eq!(
            config.expression,
            TransformExpression::Legacy {
                source_column: "event_time".to_owned(),
                function: TransformFunction::DateFromString,
            }
        );
    }

    #[test]
    fn deserialize_expression_format_substr() {
        let json =
            r#"{"columnName": "event_date", "transformFunction": "substr(event_time, 0, 10)"}"#;
        let config: TransformConfig = serde_json::from_str(json).expect("should deserialize");
        assert_eq!(config.derived_column, "event_date");
        assert_eq!(config.source_column(), "event_time");
        assert_eq!(
            config.expression,
            TransformExpression::Substr {
                column: "event_time".to_owned(),
                start: 0,
                length: 10,
            }
        );
    }

    #[test]
    fn deserialize_expression_format_date_format() {
        let json = r#"{"columnName": "event_date", "transformFunction": "dateFormat(event_time, 'yyyy-MM-dd')"}"#;
        let config: TransformConfig = serde_json::from_str(json).expect("should deserialize");
        assert_eq!(config.derived_column, "event_date");
        assert_eq!(config.source_column(), "event_time");
        assert_eq!(
            config.expression,
            TransformExpression::DateFormat {
                column: "event_time".to_owned(),
                pattern: "%Y-%m-%d".to_owned(),
            }
        );
    }

    #[test]
    fn deserialize_expression_format_to_epoch_seconds() {
        let json =
            r#"{"columnName": "epoch_sec", "transformFunction": "toEpochSeconds(event_time)"}"#;
        let config: TransformConfig = serde_json::from_str(json).expect("should deserialize");
        assert_eq!(config.derived_column, "epoch_sec");
        assert_eq!(config.source_column(), "event_time");
        assert_eq!(
            config.expression,
            TransformExpression::ToEpochSeconds {
                column: "event_time".to_owned(),
            }
        );
    }

    #[test]
    fn deserialize_expression_format_to_epoch_millis() {
        let json = r#"{"columnName": "epoch_ms", "transformFunction": "toEpochMillis(ts)"}"#;
        let config: TransformConfig = serde_json::from_str(json).expect("should deserialize");
        assert_eq!(config.derived_column, "epoch_ms");
        assert_eq!(
            config.expression,
            TransformExpression::ToEpochMillis {
                column: "ts".to_owned(),
            }
        );
    }

    #[test]
    fn legacy_format_serde_round_trip() {
        let config = TransformConfig::legacy(
            "event_time",
            "event_date",
            TransformFunction::DateFromString,
        );
        let json = serde_json::to_string(&config).expect("should serialize");
        // Verify JSON contains legacy format keys.
        let v: serde_json::Value = serde_json::from_str(&json).expect("valid json");
        assert!(
            v.get("source_column").is_some(),
            "should have source_column"
        );
        assert!(
            v.get("derived_column").is_some(),
            "should have derived_column"
        );
        assert!(v.get("function").is_some(), "should have function");

        let restored: TransformConfig = serde_json::from_str(&json).expect("should deserialize");
        assert_eq!(config, restored);
    }

    #[test]
    fn expression_format_serde_round_trip() {
        let config = TransformConfig {
            derived_column: "event_date".to_owned(),
            expression: TransformExpression::Substr {
                column: "event_time".to_owned(),
                start: 0,
                length: 10,
            },
        };
        let json = serde_json::to_string(&config).expect("should serialize");
        let v: serde_json::Value = serde_json::from_str(&json).expect("valid json");
        assert!(v.get("columnName").is_some(), "should have columnName");
        assert!(
            v.get("transformFunction").is_some(),
            "should have transformFunction"
        );

        let restored: TransformConfig = serde_json::from_str(&json).expect("should deserialize");
        assert_eq!(config, restored);
    }

    #[test]
    fn backward_compat_k8s_yaml_format() {
        // Exact format from deploy/k8s/flaredb.yaml.
        let json = r#"[
            {"source_column": "event_time", "derived_column": "event_date", "function": "DATE_FROM_STRING"},
            {"source_column": "event_time", "derived_column": "event_hour", "function": "HOUR_FROM_STRING"}
        ]"#;
        let configs: Vec<TransformConfig> =
            serde_json::from_str(json).expect("k8s YAML format should deserialize");
        assert_eq!(configs.len(), 2);
        assert_eq!(configs[0].derived_column, "event_date");
        assert_eq!(configs[0].source_column(), "event_time");
        assert_eq!(configs[1].derived_column, "event_hour");
        assert_eq!(configs[1].source_column(), "event_time");
    }

    // ========================================================================
    // Expression-based is_range_translatable tests
    // ========================================================================

    #[test]
    fn substr_start_0_is_range_translatable() {
        let expr = TransformExpression::Substr {
            column: "x".to_owned(),
            start: 0,
            length: 10,
        };
        assert!(expr.is_range_translatable());
    }

    #[test]
    fn substr_nonzero_start_not_range_translatable() {
        let expr = TransformExpression::Substr {
            column: "x".to_owned(),
            start: 5,
            length: 3,
        };
        assert!(!expr.is_range_translatable());
    }

    #[test]
    fn date_format_year_first_is_range_translatable() {
        let expr = TransformExpression::DateFormat {
            column: "x".to_owned(),
            pattern: "%Y-%m-%d".to_owned(),
        };
        assert!(expr.is_range_translatable());
    }

    #[test]
    fn date_format_non_year_first_not_range_translatable() {
        let expr = TransformExpression::DateFormat {
            column: "x".to_owned(),
            pattern: "%m/%d/%Y".to_owned(),
        };
        assert!(!expr.is_range_translatable());
    }

    #[test]
    fn to_epoch_seconds_is_range_translatable() {
        let expr = TransformExpression::ToEpochSeconds {
            column: "x".to_owned(),
        };
        assert!(expr.is_range_translatable());
    }

    #[test]
    fn to_epoch_millis_is_range_translatable() {
        let expr = TransformExpression::ToEpochMillis {
            column: "x".to_owned(),
        };
        assert!(expr.is_range_translatable());
    }

    // ========================================================================
    // Expression-based output_type tests
    // ========================================================================

    #[test]
    fn output_type_legacy_is_utf8() {
        let expr = TransformExpression::Legacy {
            source_column: "x".to_owned(),
            function: TransformFunction::DateFromTimestamp,
        };
        assert_eq!(expr.output_type(), DataType::Utf8);
    }

    #[test]
    fn output_type_substr_is_utf8() {
        let expr = TransformExpression::Substr {
            column: "x".to_owned(),
            start: 0,
            length: 10,
        };
        assert_eq!(expr.output_type(), DataType::Utf8);
    }

    #[test]
    fn output_type_to_epoch_seconds_is_int64() {
        let expr = TransformExpression::ToEpochSeconds {
            column: "x".to_owned(),
        };
        assert_eq!(expr.output_type(), DataType::Int64);
    }

    #[test]
    fn output_type_to_epoch_millis_is_int64() {
        let expr = TransformExpression::ToEpochMillis {
            column: "x".to_owned(),
        };
        assert_eq!(expr.output_type(), DataType::Int64);
    }

    // ========================================================================
    // Expression-based compute_full_schema with int64 output
    // ========================================================================

    #[test]
    fn compute_full_schema_with_epoch_expression() {
        let base = Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        )]);

        let transforms = vec![TransformConfig {
            derived_column: "epoch_sec".to_owned(),
            expression: TransformExpression::ToEpochSeconds {
                column: "ts".to_owned(),
            },
        }];

        let full = compute_full_schema(&base, &transforms);
        assert_eq!(full.fields().len(), 2);
        assert_eq!(full.field(1).name(), "epoch_sec");
        assert_eq!(*full.field(1).data_type(), DataType::Int64);
    }

    // ========================================================================
    // Expression-based apply_transforms tests
    // ========================================================================

    #[test]
    fn substr_huge_length_grows_only_for_visible_input() {
        let transforms = vec![TransformConfig {
            derived_column: "text_copy".to_owned(),
            expression: TransformExpression::Substr {
                column: "text".to_owned(),
                start: 0,
                length: usize::MAX,
            },
        }];
        let input = StringArray::from(vec!["π tiny", "second"]);
        let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(input)]).unwrap();
        let bound = streaming_allocation_bound(32, &transforms).unwrap();
        assert!(bound < 4096);
        let result = apply_transforms(&batch, &transforms).unwrap();
        let strings = result
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(strings.value(0), "π tiny");
        assert_eq!(strings.value(1), "second");
        assert!(strings.get_array_memory_size() < bound);
    }

    #[test]
    fn apply_substr_transform() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "event_time",
            DataType::Utf8,
            false,
        )]));
        let arr = StringArray::from(vec!["2026-05-29 14:30:00", "2026-05-30 10:00:00"]);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)]).expect("batch");

        let transforms = vec![TransformConfig {
            derived_column: "event_date".to_owned(),
            expression: TransformExpression::Substr {
                column: "event_time".to_owned(),
                start: 0,
                length: 10,
            },
        }];

        let result = apply_transforms(&batch, &transforms).expect("should succeed");
        assert_eq!(result.num_columns(), 2);
        let col = result
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        assert_eq!(col.value(0), "2026-05-29");
        assert_eq!(col.value(1), "2026-05-30");
    }

    #[test]
    fn apply_date_format_transform() {
        let schema = ts_millis_schema();
        // 2026-05-29T14:30:00Z = 1780063800000 ms
        let batch = make_ts_millis_batch(&schema, &[1], &[1_780_063_800_000]);

        let transforms = vec![TransformConfig {
            derived_column: "formatted".to_owned(),
            expression: TransformExpression::DateFormat {
                column: "event_time".to_owned(),
                pattern: "%Y-%m-%d".to_owned(),
            },
        }];

        let result = apply_transforms(&batch, &transforms).expect("should succeed");
        let col = result
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        assert_eq!(col.value(0), "2026-05-29");
    }

    #[test]
    fn apply_to_epoch_seconds_transform() {
        let schema = ts_millis_schema();
        // 2026-05-29T10:30:00Z = 1780050600000 ms -> 1780050600 sec
        let batch = make_ts_millis_batch(&schema, &[1], &[1_780_050_600_000]);

        let transforms = vec![TransformConfig {
            derived_column: "epoch_sec".to_owned(),
            expression: TransformExpression::ToEpochSeconds {
                column: "event_time".to_owned(),
            },
        }];

        let result = apply_transforms(&batch, &transforms).expect("should succeed");
        assert_eq!(result.num_columns(), 3);
        assert_eq!(*result.schema().field(2).data_type(), DataType::Int64);
        let col = result
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64Array");
        assert_eq!(col.value(0), 1_780_050_600);
    }

    #[test]
    fn apply_to_epoch_millis_transform() {
        let schema = ts_millis_schema();
        let batch = make_ts_millis_batch(&schema, &[1], &[1_780_050_600_000]);

        let transforms = vec![TransformConfig {
            derived_column: "epoch_ms".to_owned(),
            expression: TransformExpression::ToEpochMillis {
                column: "event_time".to_owned(),
            },
        }];

        let result = apply_transforms(&batch, &transforms).expect("should succeed");
        let col = result
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64Array");
        assert_eq!(col.value(0), 1_780_050_600_000);
    }

    // ========================================================================
    // Expression-based translate_literal_to_dimension tests
    // ========================================================================

    #[test]
    fn translate_substr_prefix() {
        let expr = TransformExpression::Substr {
            column: "x".to_owned(),
            start: 0,
            length: 10,
        };
        let result = translate_literal_to_dimension("2026-05-25 14:30:00", &expr);
        assert_eq!(result, Some("2026-05-25".to_owned()));
    }

    #[test]
    fn translate_substr_nonzero_start_returns_none() {
        let expr = TransformExpression::Substr {
            column: "x".to_owned(),
            start: 5,
            length: 3,
        };
        let result = translate_literal_to_dimension("2026-05-25", &expr);
        assert_eq!(
            result, None,
            "non-zero start should not be range-translatable"
        );
    }

    #[test]
    fn translate_date_format_expression() {
        let expr = TransformExpression::DateFormat {
            column: "x".to_owned(),
            pattern: "%Y-%m-%d".to_owned(),
        };
        let result = translate_literal_to_dimension("2026-05-25 14:30:00", &expr);
        assert_eq!(result, Some("2026-05-25".to_owned()));
    }

    #[test]
    fn translate_to_epoch_seconds_expression() {
        let expr = TransformExpression::ToEpochSeconds {
            column: "x".to_owned(),
        };
        // 2026-05-25 00:00:00 UTC
        let result = translate_literal_to_dimension("2026-05-25", &expr);
        assert!(result.is_some());
        let epoch = result
            .expect("should parse")
            .parse::<i64>()
            .expect("should be i64");
        // 2026-05-25 00:00:00 UTC = 1779667200 seconds
        assert_eq!(epoch, 1_779_667_200);
    }

    #[test]
    fn translate_to_epoch_millis_expression() {
        let expr = TransformExpression::ToEpochMillis {
            column: "x".to_owned(),
        };
        let result = translate_literal_to_dimension("2026-05-25", &expr);
        assert!(result.is_some());
        let epoch = result
            .expect("should parse")
            .parse::<i64>()
            .expect("should be i64");
        assert_eq!(epoch, 1_779_667_200_000);
    }

    // ========================================================================
    // Java pattern conversion tests
    // ========================================================================

    #[test]
    fn java_to_chrono_date_pattern() {
        assert_eq!(convert_java_pattern_to_chrono("yyyy-MM-dd"), "%Y-%m-%d");
    }

    #[test]
    fn java_to_chrono_datetime_pattern() {
        assert_eq!(
            convert_java_pattern_to_chrono("yyyy-MM-dd HH:mm:ss"),
            "%Y-%m-%d %H:%M:%S"
        );
    }

    #[test]
    fn chrono_to_java_round_trip() {
        let chrono = convert_java_pattern_to_chrono("yyyy-MM-dd HH:mm:ss");
        let java = convert_chrono_pattern_to_java(&chrono);
        assert_eq!(java, "yyyy-MM-dd HH:mm:ss");
    }

    // ========================================================================
    // Validation for new expression types
    // ========================================================================

    #[test]
    fn validate_substr_on_string_column() {
        let schema = Schema::new(vec![Field::new("name", DataType::Utf8, false)]);
        let transforms = vec![TransformConfig {
            derived_column: "prefix".to_owned(),
            expression: TransformExpression::Substr {
                column: "name".to_owned(),
                start: 0,
                length: 3,
            },
        }];
        let result = validate_transforms(&transforms, &schema);
        assert!(result.is_ok(), "substr on Utf8 should validate");
    }

    #[test]
    fn validate_substr_on_non_string_rejects() {
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let transforms = vec![TransformConfig {
            derived_column: "prefix".to_owned(),
            expression: TransformExpression::Substr {
                column: "id".to_owned(),
                start: 0,
                length: 3,
            },
        }];
        let result = validate_transforms(&transforms, &schema);
        assert!(result.is_err(), "substr on Int64 should fail validation");
    }

    #[test]
    fn validate_to_epoch_on_timestamp_column() {
        let schema = Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        )]);
        let transforms = vec![TransformConfig {
            derived_column: "epoch".to_owned(),
            expression: TransformExpression::ToEpochSeconds {
                column: "ts".to_owned(),
            },
        }];
        let result = validate_transforms(&transforms, &schema);
        assert!(
            result.is_ok(),
            "toEpochSeconds on timestamp should validate"
        );
    }

    #[test]
    fn validate_to_epoch_on_string_rejects() {
        let schema = Schema::new(vec![Field::new("name", DataType::Utf8, false)]);
        let transforms = vec![TransformConfig {
            derived_column: "epoch".to_owned(),
            expression: TransformExpression::ToEpochSeconds {
                column: "name".to_owned(),
            },
        }];
        let result = validate_transforms(&transforms, &schema);
        assert!(
            result.is_err(),
            "toEpochSeconds on Utf8 should fail validation"
        );
    }
}
