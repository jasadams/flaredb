use std::collections::HashMap;

use crate::index_filter::IndexFilter;
use std::sync::{Arc, OnceLock};

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{
    Array, ArrayRef, ArrowNativeTypeOp, ArrowPrimitiveType, AsArray, BinaryArray, DictionaryArray,
    Int32Array, Int64Array, PrimitiveArray, StringArray, UInt32Array, UInt64Array,
};
use datafusion::arrow::compute::{CastOptions, cast_with_options, take};
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
use datafusion::arrow::downcast_primitive_array;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::functions_aggregate::expr_fn::{count, max, min, sum};
use datafusion::prelude::*;
use tokio_util::sync::CancellationToken;

use crate::hll::HyperLogLog;
use crate::segment_indexes::{ColumnStatValue, ColumnStats};
use crate::star_tree::config::AggregationFunction;
use crate::star_tree::fold::fold;
use crate::udaf::distinctcounthll_udaf;

/// Requests already contain resolved storage field names, not SQL identifiers.
/// Preserve their case and literal dots through every local expression seam.
pub(crate) fn storage_column(name: impl AsRef<str>) -> Expr {
    Expr::Column(datafusion::common::Column::from_name(name.as_ref()))
}

/// A planned specialized index lost its generation or visibility before acquisition.
#[derive(Debug)]
pub(crate) struct IndexSnapshotUnavailable;

impl std::fmt::Display for IndexSnapshotUnavailable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("planned index snapshot is no longer available")
    }
}

impl std::error::Error for IndexSnapshotUnavailable {}

// ─── Public types ────────────────────────────────────────────────────────

/// Which aggregation function to apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AggFunction {
    Sum,
    Count,
    Min,
    Max,
    DistinctCountHll,
}

/// A single aggregation expression: apply `function` to `column`.
/// For `COUNT(*)`, `column` is `"*"`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AggregateExpr {
    pub column: String,
    pub function: AggFunction,
}

/// An equality predicate: `column = value`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EqualityPredicate {
    pub column: String,
    pub value: String,
}

/// A range predicate on a dimension column with optional lower and upper bounds.
///
/// Either bound may be `None` (unbounded). The `inclusive` flags control
/// whether each bound is inclusive (`>=`/`<=`) or exclusive (`>`/`<`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RangePredicate {
    pub column: String,
    pub lower: Option<String>,
    pub lower_inclusive: bool,
    pub upper: Option<String>,
    pub upper_inclusive: bool,
}

impl RangePredicate {
    /// Build the `DataFusion` filter expressions for this predicate's bounds,
    /// with literals typed to match the column's Arrow type.
    ///
    /// Predicate values arrive as strings — the optimizer normalizes
    /// timestamp scalars to epoch-millisecond strings (`"1748162400000"`).
    /// Comparing such a string literal against a non-Utf8 column would make
    /// `DataFusion` coerce by *parsing* the string in the column's type
    /// (e.g. as an ISO timestamp), which fails for epoch strings. Typing
    /// the literal explicitly keeps raw-column range predicates (FLA-93)
    /// correct on every scan path.
    pub fn filter_exprs(&self, data_type: &DataType) -> Result<Vec<Expr>> {
        let mut exprs = Vec::with_capacity(2);
        if let Some(ref lower) = self.lower {
            let bound = typed_literal(lower, data_type)
                .with_context(|| format!("lower bound on column '{}'", self.column))?;
            exprs.push(if self.lower_inclusive {
                storage_column(&self.column).gt_eq(bound)
            } else {
                storage_column(&self.column).gt(bound)
            });
        }
        if let Some(ref upper) = self.upper {
            let bound = typed_literal(upper, data_type)
                .with_context(|| format!("upper bound on column '{}'", self.column))?;
            exprs.push(if self.upper_inclusive {
                storage_column(&self.column).lt_eq(bound)
            } else {
                storage_column(&self.column).lt(bound)
            });
        }
        Ok(exprs)
    }
}

/// Literal for an equality, IN or exclusion value on a column of
/// `data_type`: typed for integer, date and boolean columns (whose values
/// arrive as canonical text), the plain string otherwise.
pub(crate) fn dimension_literal(value: &str, data_type: &DataType) -> Result<Expr> {
    use crate::star_tree::dictionary::is_typed_dimension_type;
    if is_typed_dimension_type(data_type) {
        typed_literal(value, data_type)
    } else {
        Ok(lit(value))
    }
}

/// Filter expressions for the equality, IN and exclusion predicates of
/// `request`, with literals typed to each column's type in `schema`.
///
/// `column` builds the column reference. `equality_override` lets a caller
/// supply its own expression for an equality predicate (the mutable segment
/// filters dictionary-ID columns on the ID); `Ok(None)` uses the typed form.
///
/// # Errors
///
/// Returns an error if a predicate column is not in `schema` or a literal is
/// not a valid value of the column's type.
pub(crate) fn typed_set_filters(
    schema: &Schema,
    request: &AggregationRequest,
    column: &dyn Fn(&str) -> Expr,
    equality_override: &dyn Fn(&EqualityPredicate) -> Result<Option<Expr>>,
) -> Result<Vec<Expr>> {
    let column_type = |name: &str| -> Result<DataType> {
        Ok(schema
            .field_with_name(name)
            .with_context(|| format!("predicate column '{name}' not in segment schema"))?
            .data_type()
            .clone())
    };
    let mut filters = Vec::new();
    for predicate in &request.predicates {
        let expr = match equality_override(predicate)? {
            Some(expr) => expr,
            None => column(&predicate.column).eq(dimension_literal(
                &predicate.value,
                &column_type(&predicate.column)?,
            )?),
        };
        filters.push(expr);
    }
    for ip in &request.in_predicates {
        let data_type = column_type(&ip.column)?;
        let list = ip
            .values
            .iter()
            .map(|v| dimension_literal(v, &data_type))
            .collect::<Result<Vec<_>>>()?;
        filters.push(column(&ip.column).in_list(list, false));
    }
    for ep in &request.exclusion_predicates {
        let data_type = column_type(&ep.column)?;
        for value in &ep.values {
            filters.push(column(&ep.column).not_eq(dimension_literal(value, &data_type)?));
        }
    }
    Ok(filters)
}

/// Build a literal expression for a predicate value, typed to the column's
/// Arrow type. Timestamp values are epoch-millisecond strings (the
/// optimizer's normalized form) and are converted to the column's timestamp
/// unit. Integer, date and boolean values are parsed from their canonical
/// text. An integer outside the column type's range becomes an `Int64` (or
/// `UInt64`) literal so `DataFusion` compares in the wider type and the
/// comparison keeps its exact meaning.
pub(crate) fn typed_literal(value: &str, data_type: &DataType) -> Result<Expr> {
    use datafusion::arrow::datatypes::TimeUnit;
    use datafusion::common::ScalarValue;

    fn int_literal(value: &str, data_type: &DataType) -> Result<Expr> {
        let wide: i128 = value
            .parse()
            .with_context(|| format!("value '{value}' is not a valid {data_type}"))?;
        let scalar = match data_type {
            DataType::Int8 => i8::try_from(wide).ok().map(|v| ScalarValue::Int8(Some(v))),
            DataType::Int16 => i16::try_from(wide)
                .ok()
                .map(|v| ScalarValue::Int16(Some(v))),
            DataType::Int32 => i32::try_from(wide)
                .ok()
                .map(|v| ScalarValue::Int32(Some(v))),
            DataType::Int64 => i64::try_from(wide)
                .ok()
                .map(|v| ScalarValue::Int64(Some(v))),
            DataType::UInt8 => u8::try_from(wide).ok().map(|v| ScalarValue::UInt8(Some(v))),
            DataType::UInt16 => u16::try_from(wide)
                .ok()
                .map(|v| ScalarValue::UInt16(Some(v))),
            DataType::UInt32 => u32::try_from(wide)
                .ok()
                .map(|v| ScalarValue::UInt32(Some(v))),
            DataType::UInt64 => u64::try_from(wide)
                .ok()
                .map(|v| ScalarValue::UInt64(Some(v))),
            DataType::Date32 => i32::try_from(wide)
                .ok()
                .map(|v| ScalarValue::Date32(Some(v))),
            DataType::Date64 => i64::try_from(wide)
                .ok()
                .map(|v| ScalarValue::Date64(Some(v))),
            _ => None,
        };
        if let Some(scalar) = scalar {
            return Ok(Expr::Literal(scalar, None));
        }
        // Out of range for the column type: compare in a wider type.
        if let Ok(v) = i64::try_from(wide) {
            Ok(lit(v))
        } else {
            let v = u64::try_from(wide)
                .with_context(|| format!("value '{value}' does not fit in 64 bits"))?;
            Ok(Expr::Literal(ScalarValue::UInt64(Some(v)), None))
        }
    }

    let expr =
        match data_type {
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date32
            | DataType::Date64 => int_literal(value, data_type)?,
            DataType::Boolean => lit(match value {
                "true" => true,
                "false" => false,
                other => bail!("value '{other}' is not a valid Boolean"),
            }),
            DataType::Float64 => lit(value
                .parse::<f64>()
                .with_context(|| format!("value '{value}' is not a valid Float64"))?),
            DataType::Timestamp(unit, tz) => {
                let millis = value.parse::<i64>().with_context(|| {
                    format!("value '{value}' is not an epoch-millisecond value")
                })?;
                let scalar =
                    match unit {
                        TimeUnit::Second => {
                            ScalarValue::TimestampSecond(Some(millis.div_euclid(1000)), tz.clone())
                        }
                        TimeUnit::Millisecond => {
                            ScalarValue::TimestampMillisecond(Some(millis), tz.clone())
                        }
                        TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(
                            Some(millis.checked_mul(1000).with_context(|| {
                                format!("value '{value}' overflows microseconds")
                            })?),
                            tz.clone(),
                        ),
                        TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(
                            Some(millis.checked_mul(1_000_000).with_context(|| {
                                format!("value '{value}' overflows nanoseconds")
                            })?),
                            tz.clone(),
                        ),
                    };
                Expr::Literal(scalar, None)
            }
            // Utf8 family and everything else: string comparison (matches the
            // dictionary/dimension column behavior).
            _ => lit(value),
        };
    Ok(expr)
}

/// An inclusion predicate: `column IN (v1, v2, ...)`.
///
/// Values are the text form of literals of the column's type (see
/// [`typed_literal`]). A value that cannot equal any value of the column
/// matches nothing.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct InPredicate {
    pub column: String,
    pub values: ValueList,
}

/// The values of an `IN` list.
///
/// A clone shares the list and the sorted forms built from it, so a long list
/// is sorted once per query however many segments are pruned with it.
#[derive(Debug, Clone, Default)]
pub struct ValueList(Arc<ValueListInner>);

#[derive(Debug, Default)]
struct ValueListInner {
    values: Vec<String>,
    by_text: OnceLock<Vec<u32>>,
    by_int: OnceLock<Option<Vec<(i64, u32)>>>,
    by_uint: OnceLock<Option<Vec<(u64, u32)>>>,
    by_double: OnceLock<Option<Vec<(f64, u32)>>>,
    by_float: OnceLock<Option<Vec<(f32, u32)>>>,
}

impl ValueList {
    fn sorted_numbers<T: std::str::FromStr + PartialOrd + Copy>(&self) -> Option<Vec<(T, u32)>> {
        let mut sorted = Vec::with_capacity(self.0.values.len());
        for (position, value) in (0_u32..).zip(&self.0.values) {
            let number = value.parse::<T>().ok()?;
            // A value that does not order against itself (NaN) has no place
            // in a sorted list.
            number.partial_cmp(&number)?;
            sorted.push((number, position));
        }
        sorted.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
        Some(sorted)
    }

    fn between<T: PartialOrd>(&self, sorted: &[(T, u32)], min: &T, max: &T) -> Vec<&str> {
        let start = sorted.partition_point(|(value, _)| value < min);
        sorted[start..]
            .iter()
            .take_while(|(value, _)| value <= max)
            .filter_map(|(_, position)| self.0.values.get(*position as usize))
            .map(String::as_str)
            .collect()
    }

    /// The values that lie within a column's `[min, max]`. All of them when a
    /// value cannot be compared with the statistics, which then prove nothing.
    #[must_use]
    pub fn within(&self, stats: &ColumnStats) -> Vec<&str> {
        let all = || self.0.values.iter().map(String::as_str).collect();
        if stats.min.is_nan() || stats.max.is_nan() {
            return all();
        }
        match (&stats.min, &stats.max) {
            (ColumnStatValue::Int64(min), ColumnStatValue::Int64(max)) => self
                .0
                .by_int
                .get_or_init(|| self.sorted_numbers())
                .as_ref()
                .map_or_else(all, |sorted| self.between(sorted, min, max)),
            (ColumnStatValue::UInt64(min), ColumnStatValue::UInt64(max)) => self
                .0
                .by_uint
                .get_or_init(|| self.sorted_numbers())
                .as_ref()
                .map_or_else(all, |sorted| self.between(sorted, min, max)),
            (ColumnStatValue::Float32(min), ColumnStatValue::Float32(max)) => self
                .0
                .by_float
                .get_or_init(|| self.sorted_numbers())
                .as_ref()
                .map_or_else(all, |sorted| self.between(sorted, min, max)),
            (ColumnStatValue::Double(min), ColumnStatValue::Double(max)) => self
                .0
                .by_double
                .get_or_init(|| self.sorted_numbers())
                .as_ref()
                .map_or_else(all, |sorted| self.between(sorted, min, max)),
            (min, max) => {
                let (Some(min), Some(max)) = (min.as_bytes(), max.as_bytes()) else {
                    return all();
                };
                let values = &self.0.values;
                let sorted = self.0.by_text.get_or_init(|| {
                    let mut order: Vec<u32> = (0_u32..).take(values.len()).collect();
                    order.sort_by_key(|&position| values[position as usize].as_str());
                    order
                });
                let text = |position: u32| values[position as usize].as_str();
                let start = sorted.partition_point(|&position| text(position).as_bytes() < min);
                sorted[start..]
                    .iter()
                    .map(|&position| text(position))
                    .take_while(|value| value.as_bytes() <= max)
                    .collect()
            }
        }
    }
}

impl From<Vec<String>> for ValueList {
    fn from(values: Vec<String>) -> Self {
        Self(Arc::new(ValueListInner {
            values,
            ..ValueListInner::default()
        }))
    }
}

impl std::ops::Deref for ValueList {
    type Target = [String];

    fn deref(&self) -> &[String] {
        &self.0.values
    }
}

impl PartialEq for ValueList {
    fn eq(&self, other: &Self) -> bool {
        self.0.values == other.0.values
    }
}

impl Eq for ValueList {}

impl std::hash::Hash for ValueList {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.values.hash(state);
    }
}

/// An exclusion predicate: `column != value` or `column NOT IN (v1, v2, ...)`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ExclusionPredicate {
    pub column: String,
    pub values: Vec<String>,
}

/// A pushed-down aggregation request.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AggregationRequest {
    pub group_by: Vec<String>,
    pub aggregates: Vec<AggregateExpr>,
    pub predicates: Vec<EqualityPredicate>,
    pub range_predicates: Vec<RangePredicate>,
    pub in_predicates: Vec<InPredicate>,
    pub exclusion_predicates: Vec<ExclusionPredicate>,
}

// ─── Metadata-only detection ────────────────────────────────────────────

/// Detect an unfiltered, ungrouped `COUNT(*)` request.
///
/// Returns `true` when the request can be answered from segment metadata
/// alone, without touching the star-tree index or scanning Parquet data.
pub fn is_metadata_count_star(request: &AggregationRequest) -> bool {
    request.group_by.is_empty()
        && request.predicates.is_empty()
        && request.range_predicates.is_empty()
        && request.in_predicates.is_empty()
        && request.exclusion_predicates.is_empty()
        && request.aggregates.len() == 1
        && request.aggregates[0].function == AggFunction::Count
        && request.aggregates[0].column == "*"
}

/// Detect a filtered, ungrouped `COUNT(*)` request.
///
/// Returns `true` when the request is `SELECT COUNT(*)` with `=`, `IN` or range
/// predicates, no GROUP BY and no exclusion predicates. Such a count can be read
/// off the segments' indexes without scanning Parquet data.
pub fn is_filtered_count_star(request: &AggregationRequest) -> bool {
    request.group_by.is_empty()
        && (!request.predicates.is_empty()
            || !request.in_predicates.is_empty()
            || !request.range_predicates.is_empty())
        && request.exclusion_predicates.is_empty()
        && request.aggregates.len() == 1
        && request.aggregates[0].function == AggFunction::Count
        && request.aggregates[0].column == "*"
}

// ─── Segment trait ───────────────────────────────────────────────────────

/// A queryable segment — the segment decides how to answer a query.
#[async_trait::async_trait]
pub trait Segment: Send + Sync {
    /// Storage provider for streaming raw-data fallback. Specialized indexes
    /// remain segment-owned; local operators consume this explicit interface.
    fn scan_provider(&self) -> Option<Arc<dyn datafusion::catalog::TableProvider>> {
        None
    }

    /// Resolve snapshot metadata for admission before a local physical plan is exposed.
    async fn prepare_scan_provider(
        self: Arc<Self>,
        _request: &AggregationRequest,
    ) -> anyhow::Result<Option<Arc<dyn datafusion::catalog::TableProvider>>> {
        Ok(self.scan_provider())
    }

    /// Answer an aggregation query using the best available strategy.
    /// Returns a pre-aggregated `RecordBatch` (GROUP BY keys + metric values).
    fn query(&self, request: &AggregationRequest) -> anyhow::Result<RecordBatch>;

    /// Async variant of [`query`] for I/O-bound segments.
    ///
    /// The default delegates to the synchronous [`query`]. `ParquetSegment`
    /// overrides it to `await` its object-storage scan directly, so the runtime
    /// can overlap S3 read latency across many concurrent segment scans instead
    /// of a thread blocking on each one. CPU-bound segments (in-memory
    /// star-tree, mutable) keep the default — there is no I/O to overlap.
    async fn query_async(&self, request: &AggregationRequest) -> anyhow::Result<RecordBatch> {
        self.query(request)
    }

    /// Run raw fallback operators using the caller's worker memory/runtime.
    /// CPU/index implementations keep their existing execution strategy.
    async fn query_async_with_execution(
        &self,
        request: &AggregationRequest,
        _execution: &crate::query_exec::ScanExecutionContext,
    ) -> anyhow::Result<RecordBatch> {
        self.query_async(request).await
    }

    /// Own the storage handle while obtaining a finite snapshot off async workers.
    async fn query_owned_with_execution(
        self: Arc<Self>,
        request: AggregationRequest,
        execution: crate::query_exec::ScanExecutionContext,
    ) -> Result<RecordBatch> {
        self.query_async_with_execution(&request, &execution).await
    }

    /// Whether this segment can fully answer the request from its index.
    fn can_use_index(&self, request: &AggregationRequest) -> bool;

    /// Execute only a specialized index; never reopen mutable raw storage.
    fn query_prepared_index(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        self.query(request)
    }

    /// Whether the selected index still belongs to this storage generation.
    fn index_storage_available(&self, _request: &AggregationRequest) -> bool {
        true
    }

    /// Return the segment's total live row count from metadata, if available.
    ///
    /// Used by the metadata-only `COUNT(*)` path to avoid star-tree or scan
    /// execution entirely. Returns `None` when the count is unavailable
    /// (e.g. the segment doesn't track it), which causes the caller to
    /// fall through to the normal query path.
    fn row_count(&self) -> Option<usize> {
        None
    }

    /// URL or path to the backing Parquet file, if this segment supports
    /// being included in a batched `DataFusion` scan plan.
    ///
    /// Returns `None` for in-memory segments (e.g. `MutableSegment`).
    ///
    /// The returned string is either:
    /// - A local path string (e.g. `/data/tables/foo/seg-1/data.parquet`)
    ///   for local segments, OR
    /// - An S3 URL (e.g. `s3://bucket/tables/foo/seg-1/data.parquet`)
    ///   for segments stored in object storage.
    fn parquet_path(&self) -> Option<String> {
        None
    }

    /// Size of the Parquet file in bytes, if known.
    ///
    /// For local segments this is read from the filesystem at construction.
    /// For S3 segments it is read from the catalog metadata (set at upload
    /// time). Returns `None` when the size is unavailable.
    fn parquet_size_bytes(&self) -> Option<u64> {
        None
    }

    /// Build a composable [`IndexFilter`] for the given request, if possible.
    ///
    /// Returns `Some(filter)` when the segment's indexes can produce a bitmap
    /// of matching row IDs for the request's predicates. The caller can then
    /// use `filter.count()` for `COUNT(*)` or `filter.bitmap()` for row
    /// filtering — without scanning Parquet data.
    ///
    /// The default returns `None`, meaning the segment has no index-based
    /// filter and the caller should fall through to the normal query path.
    fn build_filter(&self, _request: &AggregationRequest) -> Option<Box<dyn IndexFilter>> {
        None
    }

    /// Returns `true` when the segment's cheap indexes (stats, bloom,
    /// inverted) prove zero rows can match — WITHOUT intersecting the
    /// validity bitmap, which is O(dead-row-volume) on upsert tables.
    ///
    /// Used by `SegmentQueryExec` for the prune decision only; the full
    /// `build_filter()` (including validity bitmap) is still used for
    /// query execution.
    fn can_prune(&self, _request: &AggregationRequest) -> bool {
        false
    }
}

// ─── Shared helpers ─────────────────────────────────────────────────────

/// Build a `DataFusion` aggregate expression from our [`AggregateExpr`].
pub(crate) fn build_datafusion_agg_expr(agg: &AggregateExpr) -> Expr {
    match agg.function {
        AggFunction::Sum => sum(storage_column(&agg.column)),
        AggFunction::Count => {
            if agg.column == "*" {
                count(lit(1))
            } else {
                count(storage_column(&agg.column))
            }
        }
        AggFunction::Min => min(storage_column(&agg.column)),
        AggFunction::Max => max(storage_column(&agg.column)),
        AggFunction::DistinctCountHll => {
            Expr::AggregateFunction(datafusion::logical_expr::expr::AggregateFunction {
                func: distinctcounthll_udaf(),
                params: datafusion::logical_expr::expr::AggregateFunctionParams {
                    args: vec![storage_column(&agg.column)],
                    distinct: false,
                    filter: None,
                    order_by: vec![],
                    null_treatment: None,
                },
            })
        }
    }
}

/// Build the expected result schema for an empty aggregation result.
///
/// Used when a segment has no data or `DataFusion` returns zero batches, so
/// callers can return a properly typed empty [`RecordBatch`].
pub(crate) fn build_empty_result_schema(
    request: &AggregationRequest,
    table_schema: &SchemaRef,
) -> Result<SchemaRef> {
    let mut fields: Vec<Field> =
        Vec::with_capacity(request.group_by.len() + request.aggregates.len());

    for gb_col in &request.group_by {
        let source_field = table_schema
            .field_with_name(gb_col)
            .with_context(|| format!("group-by column '{gb_col}' not found in schema"))?;
        fields.push(source_field.clone());
    }

    for agg in &request.aggregates {
        let (name, data_type) = match agg.function {
            AggFunction::Count => {
                let name = if agg.column == "*" {
                    "count(Int64(1))".to_owned()
                } else {
                    format!("count({})", agg.column)
                };
                (name, DataType::Int64)
            }
            AggFunction::Sum => {
                let source_type = if agg.column == "*" {
                    DataType::Int64
                } else {
                    table_schema
                        .field_with_name(&agg.column)
                        .with_context(|| {
                            format!("metric column '{}' not found in schema", agg.column)
                        })?
                        .data_type()
                        .clone()
                };
                (format!("sum({})", agg.column), source_type)
            }
            AggFunction::Min => {
                let source_type = table_schema
                    .field_with_name(&agg.column)
                    .with_context(|| format!("metric column '{}' not found in schema", agg.column))?
                    .data_type()
                    .clone();
                (format!("min({})", agg.column), source_type)
            }
            AggFunction::Max => {
                let source_type = table_schema
                    .field_with_name(&agg.column)
                    .with_context(|| format!("metric column '{}' not found in schema", agg.column))?
                    .data_type()
                    .clone();
                (format!("max({})", agg.column), source_type)
            }
            AggFunction::DistinctCountHll => {
                (format!("distinctcounthll({})", agg.column), DataType::Int64)
            }
        };
        fields.push(Field::new(name, data_type, true));
    }

    Ok(Arc::new(Schema::new(fields)))
}

/// Gather the column names needed for HLL computation: group-by columns
/// plus all `DistinctCountHll` metric columns, deduplicated while
/// preserving insertion order (in case a group-by column is also an HLL
/// metric).
pub(crate) fn hll_column_names(request: &AggregationRequest) -> Vec<&str> {
    let mut seen = std::collections::HashSet::new();
    request
        .group_by
        .iter()
        .map(String::as_str)
        .chain(
            request
                .aggregates
                .iter()
                .filter(|a| a.function == AggFunction::DistinctCountHll)
                .map(|a| a.column.as_str()),
        )
        .filter(|name| seen.insert(*name))
        .collect()
}

// ─── Partial-result schema ─────────────────────────────────────────────

/// The schema partial results are merged in: the output schema, except that a
/// distinct count is still its sketch, and every column is nullable (a part
/// that saw no value has a NULL SUM, MIN or MAX).
pub(crate) fn partial_schema(output: &SchemaRef, request: &AggregationRequest) -> SchemaRef {
    let group_columns = request.group_by.len();
    let fields: Vec<Field> = output
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let is_sketch = index
                .checked_sub(group_columns)
                .and_then(|metric| request.aggregates.get(metric))
                .is_some_and(|agg| agg.function == AggFunction::DistinctCountHll);
            let data_type = if is_sketch {
                DataType::Binary
            } else {
                field.data_type().clone()
            };
            field
                .as_ref()
                .clone()
                .with_data_type(data_type)
                .with_nullable(true)
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, output.metadata().clone()))
}

/// Give one part's result the names and types of `schema`. A column that
/// already has its type is shared, not copied.
///
/// A star-tree stores every integer as `Int64` and every float as `Float64`,
/// so a conversion can only be a narrowing one for a `MIN` or `MAX`, whose
/// value came from the column itself: an integer fits, a `Float32` widened to
/// `Float64` narrows back exactly, and a `UInt64` above `i64::MAX` never enters
/// an index (the build refuses it). A `SUM` is declared `Int64`, `UInt64` or
/// `Float64`, so it is never narrowed. A failed cast is therefore a bug, and is
/// reported rather than read as NULL.
pub(crate) fn conform_partial(
    batch: &RecordBatch,
    schema: &SchemaRef,
    request: &AggregationRequest,
) -> Result<RecordBatch> {
    if batch.num_rows() == 0 {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    anyhow::ensure!(
        batch.num_columns() == schema.fields().len(),
        "partial result has {} columns, expected {}",
        batch.num_columns(),
        schema.fields().len()
    );
    let group_columns = request.group_by.len();
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .enumerate()
        .map(|(index, (column, field))| {
            let target = field.data_type();
            if column.data_type() == target {
                return Ok(Arc::clone(column));
            }
            let is_sum = index
                .checked_sub(group_columns)
                .and_then(|metric| request.aggregates.get(metric))
                .is_some_and(|agg| agg.function == AggFunction::Sum);
            // A sum of unsigned values accumulated in `Int64` wraps exactly as
            // one in `UInt64` does, so its bits are the answer.
            if is_sum
                && target == &DataType::UInt64
                && let Some(signed) = column.as_any().downcast_ref::<Int64Array>()
            {
                let (_, values, nulls) = signed.clone().into_parts();
                let unsigned = UInt64Array::new(values.into_inner().into(), nulls);
                return Ok(Arc::new(unsigned) as ArrayRef);
            }
            cast_with_options(
                column,
                target,
                &CastOptions {
                    safe: false,
                    ..CastOptions::default()
                },
            )
            .with_context(|| {
                format!(
                    "cannot convert column {} from {} to {target}",
                    field.name(),
                    column.data_type()
                )
            })
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(Arc::clone(schema), columns).context("failed to conform a partial result")
}

// ─── Re-aggregation ────────────────────────────────────────────────────

/// Re-aggregate pre-aggregated batches from multiple segments into a single
/// result batch.
///
/// Each input batch is already partially aggregated (e.g., from a per-segment
/// star-tree query or a per-segment `DataFusion` aggregate). This function
/// merges them by applying the correct merge function per aggregate column:
/// - `Sum`/`Count` → sum all values
/// - `Min` → minimum of all values
/// - `Max` → maximum of all values
///
/// For grouped aggregations, rows with matching GROUP BY keys are merged.
///
/// This is CPU work on the caller's thread, where aborting the query's task does
/// not reach it, so its row loops stop with an error once `cancel` is cancelled.
pub fn reaggregate(
    batches: &[RecordBatch],
    request: &AggregationRequest,
    cancel: &CancellationToken,
) -> Result<RecordBatch> {
    // Filter out empty batches.
    let non_empty: Vec<&RecordBatch> = batches.iter().filter(|b| b.num_rows() > 0).collect();

    if non_empty.is_empty() {
        let schema = batches
            .first()
            .map_or_else(|| build_reaggregate_schema(request), RecordBatch::schema);
        if request.group_by.is_empty() && !request.aggregates.is_empty() {
            return empty_ungrouped_row(&schema, request);
        }
        return Ok(RecordBatch::new_empty(schema));
    }

    if non_empty.len() == 1 {
        let batch = non_empty[0];
        if request.group_by.is_empty() {
            if batch.num_rows() <= 1 {
                return Ok(batch.clone());
            }
            return reaggregate_total(batch, request, cancel);
        }
        // A grouped result still runs through reaggregate_grouped: one
        // segment's batch can hold the same key more than once.
        return reaggregate_grouped(batch, request, cancel);
    }

    // Concatenate all non-empty batches.
    let schema = non_empty[0].schema();
    let concatenated =
        datafusion::arrow::compute::concat_batches(&schema, non_empty.iter().copied())
            .context("failed to concatenate batches for re-aggregation")?;

    if request.group_by.is_empty() {
        reaggregate_total(&concatenated, request, cancel)
    } else {
        reaggregate_grouped(&concatenated, request, cancel)
    }
}

/// How many rows a merge loop works through between looks at its token: often
/// enough to stop within milliseconds, rare enough to cost nothing.
const CANCEL_CHECK_ROWS: usize = 8192;

/// Fail if `item` is due a check and `cancel` is cancelled.
fn check_cancelled(item: usize, cancel: &CancellationToken) -> Result<()> {
    if item.is_multiple_of(CANCEL_CHECK_ROWS) && cancel.is_cancelled() {
        bail!("query cancelled");
    }
    Ok(())
}

/// The single row an ungrouped aggregate produces over zero rows, as in SQL:
/// `COUNT` is 0, `SUM`/`MIN`/`MAX` are NULL, and a distinct-count sketch is
/// empty. Segments that found no match return no row at all, so when every
/// segment is empty (or every segment was pruned) the merged result must supply it.
pub(crate) fn empty_ungrouped_row(
    schema: &SchemaRef,
    request: &AggregationRequest,
) -> Result<RecordBatch> {
    anyhow::ensure!(
        schema.fields().len() == request.aggregates.len(),
        "ungrouped aggregate schema has {} columns for {} aggregates",
        schema.fields().len(),
        request.aggregates.len()
    );
    let columns: Vec<ArrayRef> = request
        .aggregates
        .iter()
        .zip(schema.fields())
        .map(|(agg, field)| -> ArrayRef {
            match agg.function {
                AggFunction::DistinctCountHll if field.data_type() == &DataType::Binary => {
                    let sketch = HyperLogLog::new(crate::hll::DEFAULT_LOG2M).serialize();
                    Arc::new(BinaryArray::from(vec![sketch.as_slice()]))
                }
                // COUNT, and a finalized distinct count, over no rows is 0.
                AggFunction::Count | AggFunction::DistinctCountHll => {
                    Arc::new(Int64Array::from(vec![0_i64]))
                }
                _ => datafusion::arrow::array::new_null_array(field.data_type(), 1),
            }
        })
        .collect();
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|field| field.as_ref().clone().with_nullable(true))
        .collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .context("failed to build the empty ungrouped aggregate row")
}

/// Convert intermediate HLL sketch columns (Binary) to final cardinality
/// values (Int64).
///
/// All re-aggregation layers keep HLL metrics as serialized `Binary`
/// sketches so they can be merged across segments. This function is the
/// final evaluation step — called once at the end of the pipeline to
/// produce the `Int64` cardinality that `DataFusion`'s plan expects.
pub fn finalize_hll_columns(
    batch: &RecordBatch,
    request: &AggregationRequest,
    cancel: &CancellationToken,
) -> Result<RecordBatch> {
    let num_gb = request.group_by.len();
    let has_hll = request
        .aggregates
        .iter()
        .any(|a| a.function == AggFunction::DistinctCountHll);
    if !has_hll {
        return Ok(batch.clone());
    }

    let schema = batch.schema();
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    let mut fields: Vec<Field> = Vec::with_capacity(schema.fields().len());

    for i in 0..num_gb {
        columns.push(Arc::clone(batch.column(i)));
        fields.push(schema.field(i).clone());
    }

    for (m_idx, agg) in request.aggregates.iter().enumerate() {
        let col_idx = num_gb + m_idx;
        let col = batch.column(col_idx);

        if agg.function == AggFunction::DistinctCountHll && col.data_type() == &DataType::Binary {
            let bin_arr = col
                .as_any()
                .downcast_ref::<BinaryArray>()
                .context("expected BinaryArray for HLL finalization")?;
            let mut cardinalities = Vec::with_capacity(bin_arr.len());
            for row in 0..bin_arr.len() {
                check_cancelled(row, cancel)?;
                let sketch = HyperLogLog::deserialize(bin_arr.value(row))
                    .context("failed to deserialize HLL sketch during finalization")?;
                #[allow(clippy::cast_possible_wrap)]
                cardinalities.push(sketch.count() as i64);
            }
            columns.push(Arc::new(Int64Array::from(cardinalities)));
            fields.push(Field::new(
                schema.field(col_idx).name(),
                DataType::Int64,
                schema.field(col_idx).is_nullable(),
            ));
        } else {
            columns.push(Arc::clone(col));
            fields.push(schema.field(col_idx).clone());
        }
    }

    let out_schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(out_schema, columns).context("failed to build finalized HLL batch")
}

/// Compute HLL sketches from raw data and splice them into a base batch
/// that already contains non-HLL aggregates from `DataFusion`.
///
/// Used by scan-path segments (both `ParquetSegment` and `MutableSegment`)
/// to produce `Binary` HLL sketch columns instead of `Int64` cardinalities.
/// This ensures all segment query results use the same intermediate
/// representation regardless of whether the star-tree or scan path is used.
pub(crate) fn compute_hll_sketches_for_scan(
    raw_batches: &[RecordBatch],
    base_batch: &RecordBatch,
    request: &AggregationRequest,
) -> Result<RecordBatch> {
    let num_gb = request.group_by.len();

    let hll_aggs: Vec<(usize, &AggregateExpr)> = request
        .aggregates
        .iter()
        .enumerate()
        .filter(|(_, a)| a.function == AggFunction::DistinctCountHll)
        .collect();

    // Detect if all group-by columns are Int32 (mutable segment fast path).
    // When true, we use Vec<i32> HashMap keys instead of Vec<String>,
    // eliminating per-row String allocation for group key extraction.
    let gb_all_int32 = num_gb > 0
        && !raw_batches.is_empty()
        && request.group_by.iter().all(|gb| {
            raw_batches[0]
                .schema()
                .field_with_name(gb)
                .is_ok_and(|f| *f.data_type() == DataType::Int32)
        });

    if gb_all_int32 {
        compute_hll_int32_path(raw_batches, base_batch, request, &hll_aggs)
    } else {
        compute_hll_string_path(raw_batches, base_batch, request, &hll_aggs)
    }
}

/// Build the output `RecordBatch` for HLL scan computation.
///
/// Copies group-by columns from `base_batch`, looks up HLL sketches for
/// each row using the pre-computed `ordered_keys`, and copies non-HLL
/// metric columns from `base_batch`.
///
/// Generic over the key type `K` (`Vec<String>` for `ParquetSegment`,
/// `Vec<i32>` for `MutableSegment` Int32 fast path).
fn emit_hll_result<K: Eq + std::hash::Hash + Clone>(
    base_batch: &RecordBatch,
    request: &AggregationRequest,
    hll_maps: &[HashMap<K, HyperLogLog>],
    ordered_keys: &[K],
) -> Result<RecordBatch> {
    let num_gb = request.group_by.len();
    let base_schema = base_batch.schema();
    let mut out_columns: Vec<ArrayRef> = Vec::with_capacity(num_gb + request.aggregates.len());
    let mut out_fields: Vec<Field> = Vec::with_capacity(num_gb + request.aggregates.len());

    for i in 0..num_gb {
        out_columns.push(Arc::clone(base_batch.column(i)));
        out_fields.push(base_schema.field(i).clone());
    }

    let mut base_metric_idx = 0;
    let mut hll_metric_idx = 0;
    for agg in &request.aggregates {
        if agg.function == AggFunction::DistinctCountHll {
            let map = &hll_maps[hll_metric_idx];
            let sketches: Vec<Vec<u8>> = ordered_keys
                .iter()
                .map(|key| {
                    map.get(key).map_or_else(
                        || HyperLogLog::new(crate::hll::DEFAULT_LOG2M).serialize(),
                        HyperLogLog::serialize,
                    )
                })
                .collect();
            let refs: Vec<&[u8]> = sketches.iter().map(Vec::as_slice).collect();
            out_columns.push(Arc::new(BinaryArray::from(refs)));
            let col_name = format!("distinctcounthll({})", agg.column);
            out_fields.push(Field::new(col_name, DataType::Binary, true));
            hll_metric_idx += 1;
        } else {
            let col_idx = num_gb + base_metric_idx;
            out_columns.push(Arc::clone(base_batch.column(col_idx)));
            out_fields.push(base_schema.field(col_idx).clone());
            base_metric_idx += 1;
        }
    }

    let out_schema = Arc::new(Schema::new(out_fields));
    RecordBatch::try_new(out_schema, out_columns)
        .context("failed to build scan result with HLL sketches")
}

/// String-key path: group-by columns are Utf8 (the common case when a
/// group-by column is also a range predicate, e.g. `event_date`).
///
/// Optimizations over the naive per-row approach:
/// - Dictionary-encoded HLL columns pre-hash values once per batch
///   (O(cardinality) hashes instead of O(rows)), and per-row insertion
///   uses `insert_hash` with a pre-computed hash via dict-ID lookup.
/// - Group-by columns are pre-extracted to avoid repeated column lookups.
/// - Group key strings are interned into a `Vec<HyperLogLog>` indexed by
///   a stable integer ID, avoiding per-row `String` and `Vec<String>`
///   allocation and per-row `HashMap` lookup.
fn compute_hll_string_path(
    raw_batches: &[RecordBatch],
    base_batch: &RecordBatch,
    request: &AggregationRequest,
    hll_aggs: &[(usize, &AggregateExpr)],
) -> Result<RecordBatch> {
    let mut accumulator = ScanHllAccumulator::new(hll_aggs.len());
    for batch in raw_batches {
        accumulator.update(batch, request, hll_aggs)?;
    }
    accumulator.finish(base_batch, request)
}

/// Retain only mergeable HLL sketches and group keys while consuming a raw
/// provider stream. Arrow input buffers are released after each batch.
pub(crate) struct ScanHllAccumulator {
    key_intern: HashMap<Vec<String>, usize>,
    key_order: Vec<Vec<String>>,
    sketch_vecs: Vec<Vec<Option<HyperLogLog>>>,
}

impl ScanHllAccumulator {
    pub(crate) fn new(aggregate_count: usize) -> Self {
        Self {
            key_intern: HashMap::new(),
            key_order: Vec::new(),
            sketch_vecs: vec![Vec::new(); aggregate_count],
        }
    }

    pub(crate) fn update(
        &mut self,
        batch: &RecordBatch,
        request: &AggregationRequest,
        hll_aggs: &[(usize, &AggregateExpr)],
    ) -> Result<()> {
        let num_gb = request.group_by.len();
        // Pre-extract group-by columns to avoid repeated column_by_name lookups.
        let gb_cols: Vec<ArrayRef> = request
            .group_by
            .iter()
            .map(|gb| {
                batch
                    .column_by_name(gb)
                    .with_context(|| format!("GROUP BY column '{gb}' not found"))
                    .map(Arc::clone)
            })
            .collect::<Result<Vec<_>>>()?;

        // Pre-extract HLL columns with dictionary pre-hashing where possible.
        let hll_cols: Vec<HllColVariant> = extract_hll_col_variants(batch, hll_aggs)?;

        // Build a per-batch row → group index mapping to avoid per-row HashMap
        // lookup. For low-cardinality group columns (typical: 7 dates in a
        // week-range query), most rows share a group key that was already
        // interned in a previous batch.
        let n_rows = batch.num_rows();
        let row_group_ids: Vec<usize> = if num_gb == 0 {
            // No GROUP BY: all rows belong to group 0.
            if self.key_intern.is_empty() {
                self.key_intern.insert(vec![], 0);
                self.key_order.push(vec![]);
                for sv in &mut self.sketch_vecs {
                    sv.push(None);
                }
            }
            vec![0; n_rows]
        } else {
            let mut ids = Vec::with_capacity(n_rows);
            for row in 0..n_rows {
                let key: Vec<String> = gb_cols
                    .iter()
                    .map(|col| extract_string_from_scan_column(col.as_ref(), row))
                    .collect::<Result<Vec<_>>>()?;

                let next_id = self.key_intern.len();
                let id = *self.key_intern.entry(key.clone()).or_insert_with(|| {
                    self.key_order.push(key);
                    for sv in &mut self.sketch_vecs {
                        sv.push(None);
                    }
                    next_id
                });
                ids.push(id);
            }
            ids
        };

        // Hot loop: iterate rows, look up group by pre-computed index.
        for (row, &group_idx) in row_group_ids.iter().enumerate() {
            for (h_idx, hll_col) in hll_cols.iter().enumerate() {
                let sketch = self.sketch_vecs[h_idx][group_idx]
                    .get_or_insert_with(|| HyperLogLog::new(crate::hll::DEFAULT_LOG2M));

                match hll_col {
                    HllColVariant::Dict(d) => {
                        if d.null_count == 0 || !d.keys.is_null(row) {
                            #[allow(clippy::cast_sign_loss)]
                            let dict_id = d.keys.value(row) as usize;
                            sketch.insert_hash(d.dict_hashes[dict_id]);
                        }
                    }
                    HllColVariant::Plain(p) => {
                        sketch.insert_array_value(p.array.as_ref(), row);
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn finish(
        self,
        base_batch: &RecordBatch,
        request: &AggregationRequest,
    ) -> Result<RecordBatch> {
        let num_gb = request.group_by.len();
        // Convert to HashMap for the emit function.
        let mut hll_maps: Vec<HashMap<Vec<String>, HyperLogLog>> =
            vec![HashMap::new(); self.sketch_vecs.len()];
        for (h_idx, sketches) in self.sketch_vecs.into_iter().enumerate() {
            for (idx, maybe_sketch) in sketches.into_iter().enumerate() {
                if let Some(sketch) = maybe_sketch {
                    hll_maps[h_idx].insert(self.key_order[idx].clone(), sketch);
                }
            }
        }

        let ordered_keys: Vec<Vec<String>> = if num_gb == 0 {
            vec![vec![]]
        } else {
            (0..base_batch.num_rows())
                .map(|row| {
                    (0..num_gb)
                        .map(|g| {
                            extract_string_from_scan_column(base_batch.column(g).as_ref(), row)
                        })
                        .collect::<Result<Vec<_>>>()
                })
                .collect::<Result<Vec<_>>>()?
        };

        emit_hll_result(base_batch, request, &hll_maps, &ordered_keys)
    }
}

/// Extract `HllColVariant` for each HLL aggregate column in a batch.
///
/// For `DictionaryArray<Int32, Utf8>` columns, pre-hashes all dictionary
/// values once (O(cardinality)). For other column types, stores a plain
/// reference for per-row `insert_array_value` calls.
fn extract_hll_col_variants(
    batch: &RecordBatch,
    hll_aggs: &[(usize, &AggregateExpr)],
) -> Result<Vec<HllColVariant>> {
    hll_aggs
        .iter()
        .map(|(_, agg)| {
            let col = batch
                .column_by_name(&agg.column)
                .with_context(|| format!("HLL column '{}' not found", agg.column))?;

            if let Some(dict_arr) = col.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
                let values = dict_arr
                    .values()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .with_context(|| {
                        format!(
                            "HLL column '{}' dictionary values should be Utf8",
                            agg.column
                        )
                    })?;
                let dict_hashes: Vec<u64> = (0..values.len())
                    .map(|i| {
                        if values.is_null(i) {
                            0u64
                        } else {
                            crate::hll::hash_value(values.value(i))
                        }
                    })
                    .collect();
                Ok(HllColVariant::Dict(HllColDict {
                    dict_hashes,
                    keys: dict_arr.keys().clone(),
                    null_count: dict_arr.null_count(),
                }))
            } else {
                Ok(HllColVariant::Plain(HllColPlain {
                    array: Arc::clone(col),
                }))
            }
        })
        .collect()
}

/// Pre-extracted HLL column with pre-hashed dictionary values.
struct HllColDict {
    /// Pre-computed hash for each dictionary value, indexed by dict ID.
    dict_hashes: Vec<u64>,
    /// The dictionary keys array (dict IDs per row).
    keys: Int32Array,
    /// Null count from the original `DictionaryArray`.
    null_count: usize,
}

/// Pre-extracted HLL column without dictionary encoding.
struct HllColPlain {
    array: ArrayRef,
}

/// Pre-extracted HLL column, either dict-encoded or plain.
enum HllColVariant {
    Dict(HllColDict),
    Plain(HllColPlain),
}

/// Fast path: all group-by columns are Int32 (mutable segment dict-ID keys).
///
/// Uses `Vec<Option<HyperLogLog>>` indexed by composite dict ID instead of
/// `HashMap<Vec<i32>, HyperLogLog>`, replacing per-row `HashMap` lookups and
/// `Vec<i32>` allocations with a single array index. The composite index is
/// computed as `id0 * stride0 + id1 * stride1 + ... + idN` where strides
/// are products of per-column cardinalities.
///
/// When an HLL column is a `DictionaryArray<Int32, Utf8>` (the mutable
/// segment's `DictEncodedUtf8` emit variant), dictionary values are
/// pre-hashed once per batch and per-row insertion uses `insert_hash`
/// with the pre-computed hash, avoiding per-row string hashing entirely.
#[allow(clippy::too_many_lines)]
fn compute_hll_int32_path(
    raw_batches: &[RecordBatch],
    base_batch: &RecordBatch,
    request: &AggregationRequest,
    hll_aggs: &[(usize, &AggregateExpr)],
) -> Result<RecordBatch> {
    let num_gb = request.group_by.len();

    // 1. Compute the max dict ID per group-by column across all batches.
    //    Dict IDs are 0-based, so cardinality = max_id + 1.
    let mut gb_cardinalities: Vec<usize> = vec![0; num_gb];
    for batch in raw_batches {
        for (g, gb_name) in request.group_by.iter().enumerate() {
            let col = batch
                .column_by_name(gb_name)
                .with_context(|| format!("GROUP BY column '{gb_name}' not found"))?
                .as_any()
                .downcast_ref::<Int32Array>()
                .with_context(|| format!("expected Int32 for group column '{gb_name}'"))?;
            for row in 0..col.len() {
                #[allow(clippy::cast_sign_loss)]
                let id = col.value(row) as usize;
                if id >= gb_cardinalities[g] {
                    gb_cardinalities[g] = id + 1;
                }
            }
        }
    }

    // 2. Compute strides for composite index: index = id0 * stride[0] + id1 * stride[1] + ...
    //    stride[i] = product of cardinalities of columns [i+1..].
    let total_groups: usize = if gb_cardinalities.is_empty() {
        1
    } else {
        gb_cardinalities.iter().product()
    };
    let mut strides: Vec<usize> = vec![1; num_gb];
    for i in (0..num_gb.saturating_sub(1)).rev() {
        strides[i] = strides[i + 1] * gb_cardinalities[i + 1];
    }

    // 3. Allocate flat sketch arrays — one per HLL aggregate.
    let mut sketch_vecs: Vec<Vec<Option<HyperLogLog>>> =
        vec![vec![None; total_groups]; hll_aggs.len()];

    // 4. Hot loop: iterate batches, compute composite index, insert hash.
    for batch in raw_batches {
        // Pre-extract Int32 group columns.
        let gb_cols: Vec<&Int32Array> = request
            .group_by
            .iter()
            .map(|gb| {
                batch
                    .column_by_name(gb)
                    .with_context(|| format!("GROUP BY column '{gb}' not found"))?
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .with_context(|| format!("expected Int32 for group column '{gb}'"))
            })
            .collect::<Result<Vec<_>>>()?;

        // Pre-extract HLL columns. For DictionaryArray columns, pre-hash
        // dictionary values once (O(cardinality) instead of O(rows)).
        let hll_cols: Vec<HllColVariant> = extract_hll_col_variants(batch, hll_aggs)?;

        let n_rows = batch.num_rows();
        for row in 0..n_rows {
            // Compute composite group index — no allocation.
            let mut group_idx: usize = 0;
            for (g, col) in gb_cols.iter().enumerate() {
                #[allow(clippy::cast_sign_loss)]
                let id = col.value(row) as usize;
                group_idx += id * strides[g];
            }

            for (h_idx, hll_col) in hll_cols.iter().enumerate() {
                let sketch = sketch_vecs[h_idx][group_idx]
                    .get_or_insert_with(|| HyperLogLog::new(crate::hll::DEFAULT_LOG2M));

                match hll_col {
                    HllColVariant::Dict(d) => {
                        if d.null_count == 0 || !d.keys.is_null(row) {
                            #[allow(clippy::cast_sign_loss)]
                            let dict_id = d.keys.value(row) as usize;
                            sketch.insert_hash(d.dict_hashes[dict_id]);
                        }
                    }
                    HllColVariant::Plain(p) => {
                        sketch.insert_array_value(p.array.as_ref(), row);
                    }
                }
            }
        }
    }

    // 5. Emit: convert Vec-based sketches to HashMap for the emit function.
    //    The output has very few rows (one per distinct group key), so this is
    //    cheap. Build ordered_keys from base_batch in the same composite index
    //    space.
    let mut hll_maps: Vec<HashMap<Vec<i32>, HyperLogLog>> = vec![HashMap::new(); hll_aggs.len()];

    // Populate hll_maps from sketch_vecs by reverse-mapping composite indices
    // to Vec<i32> keys.
    for (h_idx, sketches) in sketch_vecs.into_iter().enumerate() {
        for (flat_idx, maybe_sketch) in sketches.into_iter().enumerate() {
            if let Some(sketch) = maybe_sketch {
                // Reverse the composite index to per-column dict IDs.
                let mut key = vec![0i32; num_gb];
                let mut remainder = flat_idx;
                for g in 0..num_gb {
                    #[allow(clippy::cast_possible_wrap, clippy::cast_possible_truncation)]
                    {
                        key[g] = (remainder / strides[g]) as i32;
                    }
                    remainder %= strides[g];
                }
                hll_maps[h_idx].insert(key, sketch);
            }
        }
    }

    let ordered_keys: Vec<Vec<i32>> = if num_gb == 0 {
        vec![vec![]]
    } else {
        (0..base_batch.num_rows())
            .map(|row| {
                (0..num_gb)
                    .map(|g| {
                        base_batch
                            .column(g)
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .with_context(|| "expected Int32 in base_batch group column")
                            .map(|a| a.value(row))
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?
    };

    emit_hll_result(base_batch, request, &hll_maps, &ordered_keys)
}

fn extract_string_from_scan_column(col: &dyn Array, row: usize) -> Result<String> {
    match col.data_type() {
        DataType::Utf8 => Ok(col.as_string::<i32>().value(row).to_owned()),
        DataType::Utf8View => Ok(col.as_string_view().value(row).to_owned()),
        DataType::LargeUtf8 => Ok(col.as_string::<i64>().value(row).to_owned()),
        // Group-by columns may be emitted as Int32 dict IDs (the dict-ID fast
        // path). The value here is only used as a consistent grouping key, and
        // both sides (raw scan + aggregated keys) use this same encoding.
        DataType::Int32 => Ok(col.as_primitive::<Int32Type>().value(row).to_string()),
        other => bail!("expected string or dict-ID column for group-by, got {other}"),
    }
}

/// Build the expected result schema for re-aggregation when there are no
/// non-empty batches. Uses the request to determine column names and
/// reasonable default types (Int64 for Count, Float64 for Sum/Min/Max).
pub(crate) fn build_reaggregate_schema(request: &AggregationRequest) -> SchemaRef {
    let mut fields: Vec<Field> =
        Vec::with_capacity(request.group_by.len() + request.aggregates.len());

    for gb_col in &request.group_by {
        fields.push(Field::new(gb_col, DataType::Utf8, true));
    }

    for agg in &request.aggregates {
        let (name, data_type) = match agg.function {
            AggFunction::Count => {
                let name = if agg.column == "*" {
                    "count(Int64(1))".to_owned()
                } else {
                    format!("count({})", agg.column)
                };
                (name, DataType::Int64)
            }
            AggFunction::Sum => (format!("sum({})", agg.column), DataType::Float64),
            AggFunction::Min => (format!("min({})", agg.column), DataType::Float64),
            AggFunction::Max => (format!("max({})", agg.column), DataType::Float64),
            AggFunction::DistinctCountHll => {
                (format!("distinctcounthll({})", agg.column), DataType::Int64)
            }
        };
        fields.push(Field::new(name, data_type, true));
    }

    Arc::new(Schema::new(fields))
}

/// Re-aggregate a concatenated batch with no GROUP BY into a single row.
fn reaggregate_total(
    batch: &RecordBatch,
    request: &AggregationRequest,
    cancel: &CancellationToken,
) -> Result<RecordBatch> {
    let all_rows = [(0..batch.num_rows()).collect()];
    let columns = request
        .aggregates
        .iter()
        .zip(batch.columns())
        .map(|(agg, column)| merge_column(column, agg.function, &all_rows, cancel))
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(batch.schema(), columns)
        .context("failed to build reaggregate_total result")
}

/// Re-aggregate a concatenated batch, merging rows with matching GROUP BY keys.
///
/// Group keys are compared in Arrow's row format, so every column keeps its
/// real type (integers, dates, booleans, strings and NULLs included). Output
/// groups are sorted by key.
fn reaggregate_grouped(
    batch: &RecordBatch,
    request: &AggregationRequest,
    cancel: &CancellationToken,
) -> Result<RecordBatch> {
    let num_gb = request.group_by.len();
    let num_rows = batch.num_rows();

    let gb_arrays: Vec<ArrayRef> = (0..num_gb).map(|i| Arc::clone(batch.column(i))).collect();

    let converter = RowConverter::new(
        gb_arrays
            .iter()
            .map(|array| SortField::new(array.data_type().clone()))
            .collect(),
    )
    .context("unsupported GROUP BY column type in re-aggregation")?;
    let rows = converter
        .convert_columns(&gb_arrays)
        .context("failed to convert group keys")?;

    // Group key → list of row indices, ordered by key.
    let mut groups: std::collections::BTreeMap<datafusion::arrow::row::Row<'_>, Vec<usize>> =
        std::collections::BTreeMap::new();
    for row in 0..num_rows {
        check_cancelled(row, cancel)?;
        groups.entry(rows.row(row)).or_default().push(row);
    }

    let groups: Vec<Vec<usize>> = groups.into_values().collect();
    let first_rows: Vec<u32> = groups
        .iter()
        .map(|rows| u32::try_from(rows[0]).context("re-aggregation input exceeds u32 rows"))
        .collect::<Result<_>>()?;

    // Output group-by columns: the first row of each group, in the input type.
    let first_rows = UInt32Array::from(first_rows);
    let mut all_columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for array in &gb_arrays {
        all_columns
            .push(take(array.as_ref(), &first_rows, None).context("failed to take group keys")?);
    }

    for (m_idx, agg) in request.aggregates.iter().enumerate() {
        let column = batch.column(num_gb + m_idx);
        all_columns.push(merge_column(column, agg.function, &groups, cancel)?);
    }

    RecordBatch::try_new(batch.schema(), all_columns)
        .context("failed to build reaggregate_grouped result")
}

/// Merge one metric column, giving one value for each group of row indices.
fn merge_column(
    column: &ArrayRef,
    func: AggFunction,
    groups: &[Vec<usize>],
    cancel: &CancellationToken,
) -> Result<ArrayRef> {
    // Counted in rows, not groups: a group holds a row from every segment that
    // has its key.
    let mut unchecked_rows = 0;
    let groups = groups.iter().map(|rows| {
        unchecked_rows += rows.len();
        if unchecked_rows >= CANCEL_CHECK_ROWS {
            check_cancelled(0, cancel)?;
            unchecked_rows = 0;
        }
        Ok::<_, anyhow::Error>(rows.as_slice())
    });
    if func == AggFunction::DistinctCountHll {
        let sketches = column
            .as_any()
            .downcast_ref::<BinaryArray>()
            .context("expected BinaryArray for DistinctCountHll metric")?;
        let merged = groups
            .map(|rows| merge_hll_sketches(sketches, rows?))
            .collect::<Result<Vec<_>>>()?;
        return Ok(Arc::new(BinaryArray::from_iter_values(merged)));
    }
    let array: &dyn Array = column.as_ref();
    downcast_primitive_array! {
        array => merge_primitive(array, groups, func),
        // MIN and MAX of the other types (strings among them): the row that
        // sorts first or last.
        data_type => {
            anyhow::ensure!(
                matches!(func, AggFunction::Min | AggFunction::Max),
                "unexpected metric type in re-aggregation: {data_type}"
            );
            let converter = RowConverter::new(vec![SortField::new(data_type.clone())])
                .context("unsupported metric type in re-aggregation")?;
            let keys = converter
                .convert_columns(std::slice::from_ref(column))
                .context("failed to order metric values")?;
            let chosen = groups
                .map(|rows| {
                    let values = rows?.iter().copied().filter(|&row| column.is_valid(row));
                    let row = if func == AggFunction::Min {
                        values.min_by_key(|&row| keys.row(row))
                    } else {
                        values.max_by_key(|&row| keys.row(row))
                    };
                    row.map(|row| {
                        u32::try_from(row).context("re-aggregation input exceeds u32 rows")
                    })
                    .transpose()
                })
                .collect::<Result<UInt32Array>>()?;
            take(column.as_ref(), &chosen, None).context("failed to take metric values")
        }
    }
}

/// [`merge_column`] of a column of numbers, dates or times.
fn merge_primitive<'a, T: ArrowPrimitiveType>(
    array: &PrimitiveArray<T>,
    groups: impl Iterator<Item = Result<&'a [usize]>>,
    func: AggFunction,
) -> Result<ArrayRef> {
    let merged = groups
        .map(|rows| Ok(merge_values(array, rows?.iter().copied(), func)))
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(
        merged
            .into_iter()
            .collect::<PrimitiveArray<T>>()
            .with_data_type(array.data_type().clone()),
    ))
}

/// Merge the selected values of a metric column. NULLs are skipped, and a SUM,
/// MIN or MAX is NULL if every selected value is. A COUNT starts at zero.
fn merge_values<T>(
    arr: &PrimitiveArray<T>,
    indices: impl IntoIterator<Item = usize>,
    func: AggFunction,
) -> Option<T::Native>
where
    T: ArrowPrimitiveType,
{
    let mut acc = (func == AggFunction::Count).then_some(<T::Native as ArrowNativeTypeOp>::ZERO);
    for i in indices {
        let value = arr.is_valid(i).then(|| arr.value(i));
        fold(&mut acc, value, func.into());
    }
    acc
}

/// Merge HLL sketches from selected rows into a single serialized sketch.
///
/// Returns serialized bytes so the result can be re-merged with sketches
/// from other segments. Final cardinality evaluation happens in
/// `finalize_hll_columns`.
fn merge_hll_sketches(arr: &BinaryArray, indices: &[usize]) -> Result<Vec<u8>> {
    let first_idx = *indices
        .first()
        .context("cannot merge HLL with empty index list")?;
    let first_bytes = arr.value(first_idx);
    let mut merged =
        HyperLogLog::deserialize(first_bytes).context("failed to deserialize HLL sketch")?;

    for &i in &indices[1..] {
        merged
            .merge_serialized(arr.value(i))
            .context("failed to merge HLL sketches")?;
    }

    Ok(merged.serialize())
}

// ─── Conversions ─────────────────────────────────────────────────────────

impl From<AggFunction> for AggregationFunction {
    fn from(value: AggFunction) -> Self {
        match value {
            AggFunction::Sum => Self::Sum,
            AggFunction::Count => Self::Count,
            AggFunction::Min => Self::Min,
            AggFunction::Max => Self::Max,
            AggFunction::DistinctCountHll => Self::DistinctCountHll,
        }
    }
}

impl From<AggregationFunction> for AggFunction {
    fn from(value: AggregationFunction) -> Self {
        match value {
            AggregationFunction::Sum => Self::Sum,
            AggregationFunction::Count => Self::Count,
            AggregationFunction::Min => Self::Min,
            AggregationFunction::Max => Self::Max,
            AggregationFunction::DistinctCountHll => Self::DistinctCountHll,
        }
    }
}

// ─── Bitmap filtering ────────────────────────────────────────────────────

/// Filter a list of `RecordBatch`es using a validity bitmap.
///
/// Each bit in the bitmap corresponds to a global row index across all
/// batches (batch 0 rows 0..N, batch 1 rows N..N+M, etc.). Only rows
/// whose bit is set are retained. Empty batches are dropped.
///
/// # Positional precondition (FLA-105)
///
/// This filter is POSITIONAL: callers MUST pass `batches` in exactly the
/// row order the bitmap was built against (doc-id order). Batches collected
/// from a multi-partition `DataFusion` scan have NO ordering guarantee and
/// must never be fed to this function — doing so attributes validity bits
/// to the wrong rows and silently corrupts results. `ParquetSegment`
/// instead pushes its validity bitmap into the Parquet reader as a
/// `ParquetAccessPlan`, which selects rows by file position and is immune
/// to batch arrival order.
///
/// Used by `MutableSegment` (batches assembled in strict doc-id order under
/// one buffer read lock).
pub fn filter_batches_by_bitmap(
    batches: &[RecordBatch],
    bitmap: &roaring::RoaringBitmap,
) -> Result<Vec<RecordBatch>> {
    use datafusion::arrow::array::BooleanArray;
    use datafusion::arrow::compute::filter_record_batch;

    // Fast path: count total rows and check if bitmap covers all of them.
    let total_rows: u32 = batches
        .iter()
        .map(|b| u32::try_from(b.num_rows()).unwrap_or(u32::MAX))
        .sum();
    if bitmap.len() >= u64::from(total_rows) {
        return Ok(batches.to_vec());
    }

    // Per-batch filtering with fast-path for fully-valid batches.
    let mut result = Vec::with_capacity(batches.len());
    let mut global_offset: u32 = 0;
    for batch in batches {
        let num_rows =
            u32::try_from(batch.num_rows()).context("batch row count exceeds u32::MAX")?;
        let batch_valid = bitmap.range_cardinality(global_offset..(global_offset + num_rows));
        if batch_valid == u64::from(num_rows) {
            result.push(batch.clone());
        } else if batch_valid > 0 {
            let mut keep = vec![false; batch.num_rows()];
            for i in 0..num_rows {
                if bitmap.contains(global_offset + i) {
                    keep[i as usize] = true;
                }
            }
            let bool_array = BooleanArray::from(keep);
            let filtered = filter_record_batch(batch, &bool_array)
                .context("failed to filter batch by validity bitmap")?;
            if filtered.num_rows() > 0 {
                result.push(filtered);
            }
        }
        // batch_valid == 0: skip the entire batch (all rows invalid)
        global_offset += num_rows;
    }
    Ok(result)
}

// ─── Tests ───────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cancelled_merge_stops_with_an_error() {
        let cancel = CancellationToken::new();
        cancel.cancel();
        let batches = [RecordBatch::try_from_iter([
            (
                "region",
                Arc::new(StringArray::from(vec!["US", "EU"])) as ArrayRef,
            ),
            (
                "revenue_SUM",
                Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            ),
        ])
        .expect("batch")];

        let error = reaggregate(&batches, &grouped_request(), &cancel)
            .expect_err("a cancelled merge must not return a result");

        assert_eq!(error.to_string(), "query cancelled");
    }

    #[test]
    fn aggregation_request_construction() {
        let request = AggregationRequest {
            group_by: vec!["country".to_owned(), "city".to_owned()],
            aggregates: vec![
                AggregateExpr {
                    column: "revenue".to_owned(),
                    function: AggFunction::Sum,
                },
                AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                },
            ],
            predicates: vec![EqualityPredicate {
                column: "device".to_owned(),
                value: "mobile".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert_eq!(
            request.group_by.len(),
            2,
            "should have two group-by columns"
        );
        assert_eq!(
            request.group_by[0], "country",
            "first group-by should be country"
        );
        assert_eq!(
            request.group_by[1], "city",
            "second group-by should be city"
        );

        assert_eq!(
            request.aggregates.len(),
            2,
            "should have two aggregate expressions"
        );
        assert_eq!(
            request.aggregates[0].column, "revenue",
            "first aggregate column should be revenue"
        );
        assert_eq!(
            request.aggregates[0].function,
            AggFunction::Sum,
            "first aggregate function should be Sum"
        );
        assert_eq!(
            request.aggregates[1].column, "*",
            "second aggregate column should be wildcard"
        );
        assert_eq!(
            request.aggregates[1].function,
            AggFunction::Count,
            "second aggregate function should be Count"
        );

        assert_eq!(request.predicates.len(), 1, "should have one predicate");
        assert_eq!(
            request.predicates[0].column, "device",
            "predicate column should be device"
        );
        assert_eq!(
            request.predicates[0].value, "mobile",
            "predicate value should be mobile"
        );
    }

    #[test]
    fn agg_function_round_trip_to_star_tree_config() {
        let variants = [
            AggFunction::Sum,
            AggFunction::Count,
            AggFunction::Min,
            AggFunction::Max,
            AggFunction::DistinctCountHll,
        ];

        for original in variants {
            let config_func: AggregationFunction = original.into();
            let round_tripped: AggFunction = config_func.into();
            assert_eq!(
                original, round_tripped,
                "AggFunction::{original:?} should survive round-trip through AggregationFunction"
            );
        }
    }

    #[test]
    fn aggregation_function_round_trip_to_agg_function() {
        let variants = [
            AggregationFunction::Sum,
            AggregationFunction::Count,
            AggregationFunction::Min,
            AggregationFunction::Max,
            AggregationFunction::DistinctCountHll,
        ];

        for original in variants {
            let agg_func: AggFunction = original.into();
            let round_tripped: AggregationFunction = agg_func.into();
            assert_eq!(
                original, round_tripped,
                "AggregationFunction::{original:?} should survive round-trip through AggFunction"
            );
        }
    }

    #[test]
    fn agg_function_mapping_correctness() {
        // Verify each variant maps to the expected counterpart.
        assert_eq!(
            AggregationFunction::from(AggFunction::Sum),
            AggregationFunction::Sum
        );
        assert_eq!(
            AggregationFunction::from(AggFunction::Count),
            AggregationFunction::Count
        );
        assert_eq!(
            AggregationFunction::from(AggFunction::Min),
            AggregationFunction::Min
        );
        assert_eq!(
            AggregationFunction::from(AggFunction::Max),
            AggregationFunction::Max
        );
    }

    // ─── reaggregate tests ─────────────────────────────────────────────

    /// Helper to build a simple metric-only batch (no GROUP BY columns).
    fn make_metric_batch(sum_vals: &[i64], count_vals: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("sum(revenue)", DataType::Int64, true),
            Field::new("count(Int64(1))", DataType::Int64, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(sum_vals.to_vec())),
                Arc::new(Int64Array::from(count_vals.to_vec())),
            ],
        )
        .unwrap()
    }

    /// Helper to build a grouped batch (GROUP BY country + metric columns).
    fn make_grouped_batch(countries: &[&str], sum_vals: &[i64], count_vals: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new("sum(revenue)", DataType::Int64, true),
            Field::new("count(Int64(1))", DataType::Int64, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(
                    countries.iter().copied().collect::<Vec<&str>>(),
                )),
                Arc::new(Int64Array::from(sum_vals.to_vec())),
                Arc::new(Int64Array::from(count_vals.to_vec())),
            ],
        )
        .unwrap()
    }

    fn total_request() -> AggregationRequest {
        AggregationRequest {
            group_by: vec![],
            aggregates: vec![
                AggregateExpr {
                    column: "revenue".to_owned(),
                    function: AggFunction::Sum,
                },
                AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                },
            ],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        }
    }

    fn grouped_request() -> AggregationRequest {
        AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![
                AggregateExpr {
                    column: "revenue".to_owned(),
                    function: AggFunction::Sum,
                },
                AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                },
            ],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        }
    }

    #[test]
    fn reaggregate_total_sums_across_batches() {
        // Batch 1: sum(revenue)=100, count(*)=5
        // Batch 2: sum(revenue)=250, count(*)=10
        // Expected: sum(revenue)=350, count(*)=15
        let b1 = make_metric_batch(&[100], &[5]);
        let b2 = make_metric_batch(&[250], &[10]);

        let result = reaggregate(&[b1, b2], &total_request(), &CancellationToken::new()).unwrap();

        assert_eq!(
            result.num_rows(),
            1,
            "total aggregation should produce one row"
        );
        assert_eq!(result.num_columns(), 2, "should have two metric columns");

        let sum_col = result
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum column should be Int64");
        assert_eq!(
            sum_col.value(0),
            350,
            "sum(revenue) should be 100 + 250 = 350"
        );

        let count_col = result
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be Int64");
        assert_eq!(count_col.value(0), 15, "count(*) should be 5 + 10 = 15");
    }

    #[test]
    fn reaggregate_grouped_merges_matching_keys() {
        // Batch 1: US→(100, 5), UK→(50, 3)
        // Batch 2: US→(200, 10), DE→(80, 4)
        // Expected after merge: DE→(80, 4), UK→(50, 3), US→(300, 15)  (sorted)
        let b1 = make_grouped_batch(&["US", "UK"], &[100, 50], &[5, 3]);
        let b2 = make_grouped_batch(&["US", "DE"], &[200, 80], &[10, 4]);

        let result = reaggregate(&[b1, b2], &grouped_request(), &CancellationToken::new()).unwrap();

        assert_eq!(result.num_rows(), 3, "should have 3 distinct groups");
        assert_eq!(
            result.num_columns(),
            3,
            "should have 1 group-by + 2 metrics"
        );

        let country_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country column should be StringArray");
        assert_eq!(country_col.value(0), "DE", "first group should be DE");
        assert_eq!(country_col.value(1), "UK", "second group should be UK");
        assert_eq!(country_col.value(2), "US", "third group should be US");

        let sum_col = result
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum column should be Int64");
        assert_eq!(sum_col.value(0), 80, "DE sum(revenue) should be 80");
        assert_eq!(sum_col.value(1), 50, "UK sum(revenue) should be 50");
        assert_eq!(
            sum_col.value(2),
            300,
            "US sum(revenue) should be 100 + 200 = 300"
        );

        let count_col = result
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be Int64");
        assert_eq!(count_col.value(0), 4, "DE count(*) should be 4");
        assert_eq!(count_col.value(1), 3, "UK count(*) should be 3");
        assert_eq!(count_col.value(2), 15, "US count(*) should be 5 + 10 = 15");
    }

    #[test]
    fn reaggregate_single_batch_returns_unchanged() {
        let batch = make_metric_batch(&[42], &[7]);
        let result = reaggregate(&[batch], &total_request(), &CancellationToken::new()).unwrap();

        assert_eq!(result.num_rows(), 1, "single batch should return as-is");
        assert_eq!(result.num_columns(), 2, "column count should match");

        let sum_col = result
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum column should be Int64");
        assert_eq!(sum_col.value(0), 42, "value should be unchanged");

        let count_col = result
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column should be Int64");
        assert_eq!(count_col.value(0), 7, "value should be unchanged");
    }

    #[test]
    fn reaggregate_empty_batches_returns_empty_for_grouped_request() {
        let result = reaggregate(&[], &grouped_request(), &CancellationToken::new()).unwrap();
        assert_eq!(result.num_rows(), 0, "no groups means zero rows");
        assert_eq!(
            result.num_columns(),
            3,
            "empty result should still have the correct number of columns"
        );
    }

    #[test]
    fn reaggregate_of_nothing_is_one_row_for_ungrouped_request() {
        // SQL: an ungrouped aggregate over zero rows is one row, COUNT 0 and
        // SUM NULL.
        for batches in [vec![], vec![make_metric_batch(&[], &[])]] {
            let result =
                reaggregate(&batches, &total_request(), &CancellationToken::new()).unwrap();
            assert_eq!(result.num_rows(), 1);
            assert_eq!(result.num_columns(), 2);
            assert!(result.column(0).is_null(0), "SUM over no rows is NULL");
            let count = result
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("COUNT is Int64");
            assert_eq!(count.value(0), 0);
        }
    }

    #[test]
    fn reaggregate_grouped_keeps_group_types_and_separates_null_from_empty_string() {
        // Before the row-format keys, a NULL string key read as "" and merged
        // with the real empty string, and an integer key was rejected.
        let request = grouped_request();
        let batch = |keys: ArrayRef| {
            let schema = Arc::new(Schema::new(vec![
                Field::new("country", keys.data_type().clone(), true),
                Field::new("sum(revenue)", DataType::Int64, true),
                Field::new("count(Int64(1))", DataType::Int64, true),
            ]));
            let n = keys.len();
            RecordBatch::try_new(
                schema,
                vec![
                    keys,
                    Arc::new(Int64Array::from(vec![1_i64; n])),
                    Arc::new(Int64Array::from(vec![1_i64; n])),
                ],
            )
            .unwrap()
        };
        let strings: ArrayRef = Arc::new(StringArray::from(vec![Some(""), None, Some(""), None]));
        let merged = reaggregate(&[batch(strings)], &request, &CancellationToken::new()).unwrap();
        assert_eq!(merged.num_rows(), 2, "'' and NULL are different groups");
        assert_eq!(merged.column(0).null_count(), 1);

        let ints: ArrayRef = Arc::new(Int64Array::from(vec![Some(7), Some(-3), Some(7), None]));
        let merged = reaggregate(
            &[batch(Arc::clone(&ints)), batch(ints)],
            &request,
            &CancellationToken::new(),
        )
        .unwrap();
        assert_eq!(merged.column(0).data_type(), &DataType::Int64);
        assert_eq!(merged.num_rows(), 3, "-3, 7 and NULL");
        let keys = merged
            .column(0)
            .as_primitive::<datafusion::arrow::datatypes::Int64Type>();
        let sums = merged
            .column(1)
            .as_primitive::<datafusion::arrow::datatypes::Int64Type>();
        let by_key: Vec<(Option<i64>, i64)> = (0..3)
            .map(|i| ((!keys.is_null(i)).then(|| keys.value(i)), sums.value(i)))
            .collect();
        assert!(by_key.contains(&(Some(7), 4)) && by_key.contains(&(Some(-3), 2)));
        assert!(by_key.contains(&(None, 2)));
    }

    // ─── hll_column_names tests ───────────────────────────────────────

    #[test]
    fn hll_column_names_deduplicates_overlap() {
        // When a group-by column is also an HLL metric column, it should
        // appear only once.
        let request = AggregationRequest {
            group_by: vec!["user_id".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "user_id".to_owned(),
                function: AggFunction::DistinctCountHll,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        let names = hll_column_names(&request);
        assert_eq!(
            names,
            vec!["user_id"],
            "duplicated column should appear only once"
        );
    }

    // ─── is_metadata_count_star tests ─────────────────────────────────

    fn count_star_request() -> AggregationRequest {
        AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        }
    }

    #[test]
    fn metadata_count_star_true_for_unfiltered_count_star() {
        assert!(
            is_metadata_count_star(&count_star_request()),
            "unfiltered COUNT(*) with no group-by should match"
        );
    }

    #[test]
    fn metadata_count_star_false_with_where_predicate() {
        let mut req = count_star_request();
        req.predicates.push(EqualityPredicate {
            column: "country".to_owned(),
            value: "US".to_owned(),
        });
        assert!(
            !is_metadata_count_star(&req),
            "COUNT(*) with WHERE predicate should NOT match"
        );
    }

    #[test]
    fn metadata_count_star_false_with_group_by() {
        let mut req = count_star_request();
        req.group_by.push("country".to_owned());
        assert!(
            !is_metadata_count_star(&req),
            "COUNT(*) with GROUP BY should NOT match"
        );
    }

    #[test]
    fn metadata_count_star_false_for_sum() {
        let req = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "revenue".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };
        assert!(!is_metadata_count_star(&req), "SUM(x) should NOT match");
    }

    #[test]
    fn metadata_count_star_false_for_count_column() {
        let req = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "user_id".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };
        assert!(
            !is_metadata_count_star(&req),
            "COUNT(column) should NOT match — only COUNT(*) qualifies"
        );
    }

    #[test]
    fn metadata_count_star_false_for_multiple_aggregates() {
        let req = AggregationRequest {
            group_by: vec![],
            aggregates: vec![
                AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                },
                AggregateExpr {
                    column: "revenue".to_owned(),
                    function: AggFunction::Sum,
                },
            ],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };
        assert!(
            !is_metadata_count_star(&req),
            "multiple aggregates should NOT match"
        );
    }

    #[test]
    fn metadata_count_star_false_with_range_predicate() {
        let mut req = count_star_request();
        req.range_predicates.push(RangePredicate {
            column: "date".to_owned(),
            lower: Some("2026-01-01".to_owned()),
            lower_inclusive: true,
            upper: None,
            upper_inclusive: false,
        });
        assert!(
            !is_metadata_count_star(&req),
            "COUNT(*) with range predicate should NOT match"
        );
    }

    #[test]
    fn metadata_count_star_false_with_exclusion_predicate() {
        let mut req = count_star_request();
        req.exclusion_predicates.push(ExclusionPredicate {
            column: "country".to_owned(),
            values: vec!["US".to_owned()],
        });
        assert!(
            !is_metadata_count_star(&req),
            "COUNT(*) with exclusion predicate should NOT match"
        );
    }

    // ─── filter_batches_by_bitmap tests ───────────────────────────────

    /// Helper: build a single-column Int64 batch with the given values.
    fn make_bitmap_test_batch(values: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("val", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values.to_vec()))])
            .expect("test batch construction should not fail")
    }

    #[test]
    fn filter_batches_by_bitmap_all_valid_is_noop() {
        let batches = vec![
            make_bitmap_test_batch(&[10, 20, 30]),
            make_bitmap_test_batch(&[40, 50, 60]),
        ];
        let mut bitmap = roaring::RoaringBitmap::new();
        for i in 0..6_u32 {
            bitmap.insert(i);
        }

        let result = filter_batches_by_bitmap(&batches, &bitmap).expect("filter should succeed");

        assert_eq!(
            result.len(),
            2,
            "all-valid bitmap should return same number of batches"
        );
        assert_eq!(result[0].num_rows(), 3, "first batch should have 3 rows");
        assert_eq!(result[1].num_rows(), 3, "second batch should have 3 rows");
    }

    #[test]
    fn filter_batches_by_bitmap_per_batch_skip() {
        let batches = vec![
            make_bitmap_test_batch(&[1, 2, 3]), // rows 0,1,2
            make_bitmap_test_batch(&[4, 5, 6]), // rows 3,4,5
            make_bitmap_test_batch(&[7, 8, 9]), // rows 6,7,8
        ];
        let mut bitmap = roaring::RoaringBitmap::new();
        // Batch 0: fully valid (0,1,2)
        bitmap.insert(0);
        bitmap.insert(1);
        bitmap.insert(2);
        // Batch 1: partially valid (3,5 but not 4)
        bitmap.insert(3);
        bitmap.insert(5);
        // Batch 2: fully invalid (none of 6,7,8)

        let result = filter_batches_by_bitmap(&batches, &bitmap).expect("filter should succeed");

        assert_eq!(
            result.len(),
            2,
            "should have 2 batches (batch 2 fully invalid, skipped)"
        );
        assert_eq!(
            result[0].num_rows(),
            3,
            "batch 0 fully valid, should have 3 rows"
        );
        assert_eq!(
            result[1].num_rows(),
            2,
            "batch 1 partially valid, should have 2 rows"
        );

        // Verify the filtered values in batch 1 are [4, 6] (rows 3 and 5).
        let vals = result[1]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("column should be Int64Array");
        assert_eq!(vals.value(0), 4, "first kept row should be 4");
        assert_eq!(vals.value(1), 6, "second kept row should be 6");
    }

    #[test]
    fn filter_batches_by_bitmap_empty_bitmap_returns_empty() {
        let batches = vec![make_bitmap_test_batch(&[1, 2, 3])];
        let bitmap = roaring::RoaringBitmap::new();

        let result = filter_batches_by_bitmap(&batches, &bitmap).expect("filter should succeed");

        assert!(
            result.is_empty(),
            "empty bitmap should produce empty result"
        );
    }
}
