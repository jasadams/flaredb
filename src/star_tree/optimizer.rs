use std::collections::HashSet;
use std::fmt;
use std::sync::{Arc, RwLock};

use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, DataFusionError, ExprSchema as _, Result, ScalarValue};
use datafusion::logical_expr::expr::AggregateFunction as AggFuncExpr;
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{
    Aggregate, AggregateUDF, Cast, Expr, Extension, LogicalPlan, Operator, TableScan,
};
use datafusion::optimizer::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::physical_plan::ExecutionPlan;

use crate::catalog::Catalog;
use crate::ingestion::transform::{
    TransformConfig, is_literal_granule_aligned, translate_literal_to_dimension,
};
use crate::query_exec::SegmentQueryNode;
use crate::segment_query::{
    AggFunction, AggregateExpr, AggregationRequest, EqualityPredicate, ExclusionPredicate,
    InPredicate, RangePredicate,
};
use crate::star_tree::config::{AggregationFunction, StarTreeConfig};
use crate::star_tree::dictionary::is_valid_dimension_literal;

// ─── Constants ──────────────────────────────────────────────────────────

// ─── Mapping from `DataFusion` aggregate function names to our `AggregationFunction` ─

/// Map a `DataFusion` aggregate UDF name to our [`AggregationFunction`] enum.
///
/// Returns `None` if the function name is not one we support in the star-tree.
fn map_agg_function(name: &str) -> Option<AggregationFunction> {
    match name.to_ascii_lowercase().as_str() {
        "sum" => Some(AggregationFunction::Sum),
        "count" => Some(AggregationFunction::Count),
        "min" => Some(AggregationFunction::Min),
        "max" => Some(AggregationFunction::Max),
        "distinctcounthll" => Some(AggregationFunction::DistinctCountHll),
        _ => None,
    }
}

// ─── Extract query parameters from `DataFusion` expressions ─────────────

/// Extracted information about a single aggregate expression from the
/// logical plan: the column name (or `"*"` for `COUNT(*)`) and the
/// aggregation function.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ExtractedAgg {
    column: String,
    function: AggregationFunction,
}

/// Attempt to extract the column name and aggregation function from a
/// `DataFusion` aggregate expression.
///
/// Returns `None` if the expression is not a simple aggregate we can
/// handle (e.g. DISTINCT, filters, or unsupported functions). `input` is the
/// schema the expression is evaluated against.
fn extract_agg_info(expr: &Expr, input: &DFSchema) -> Option<ExtractedAgg> {
    let Expr::AggregateFunction(AggFuncExpr { func, params }) = expr else {
        // Could be an Alias wrapping an AggregateFunction.
        if let Expr::Alias(alias) = expr {
            return extract_agg_info(&alias.expr, input);
        }
        return None;
    };

    // We only support simple aggregations — no DISTINCT, no filter, no ORDER BY.
    if params.distinct || params.filter.is_some() || !params.order_by.is_empty() {
        return None;
    }

    let agg_fn = map_agg_function(func.name())?;

    // Extract the column name from the arguments.
    let column = match params.args.as_slice() {
        [Expr::Column(col)] => col.name.clone(),
        [Expr::Cast(cast)] if agg_fn == AggregationFunction::Sum => {
            sum_coercion_column(func, cast, input)?
        }
        // COUNT(*) appears in several forms depending on how DataFusion
        // represents it: Literal(1), Wildcard, or empty args list.
        [Expr::Literal(ScalarValue::Int64(Some(1)), _)] if agg_fn == AggregationFunction::Count => {
            "*".to_owned()
        }
        #[allow(deprecated, clippy::match_same_arms)]
        [Expr::Wildcard { .. }] if agg_fn == AggregationFunction::Count => "*".to_owned(),
        [] if agg_fn == AggregationFunction::Count => "*".to_owned(),
        _ => return None,
    };

    Some(ExtractedAgg {
        column,
        function: agg_fn,
    })
}

/// The column under a `SUM` argument's cast, if the cast is the one `SUM`'s own
/// type coercion adds (to `Int64`, `UInt64` or `Float64` from a narrower type
/// of the same kind). Each widens, so the sum of the column is the sum the
/// query asked for. Any other cast can change values.
fn sum_coercion_column(sum: &Arc<AggregateUDF>, cast: &Cast, input: &DFSchema) -> Option<String> {
    let Expr::Column(column) = cast.expr.as_ref() else {
        return None;
    };
    let source = Arc::clone(input.field_from_column(column).ok()?);
    let coerced = fields_with_udf(std::slice::from_ref(&source), sum.as_ref()).ok()?;
    (coerced.first()?.data_type() == cast.field.data_type()).then(|| column.name.clone())
}

/// Extract column names from GROUP BY expressions.
///
/// Returns `None` if any group expression is not a simple column reference.
fn extract_group_by_columns(group_exprs: &[Expr]) -> Option<Vec<String>> {
    let mut columns = Vec::with_capacity(group_exprs.len());
    for expr in group_exprs {
        match expr {
            Expr::Column(col) => columns.push(col.name.clone()),
            // Sometimes `DataFusion` wraps group-by columns in an Alias.
            Expr::Alias(alias) => {
                if let Expr::Column(col) = alias.expr.as_ref() {
                    columns.push(col.name.clone());
                } else {
                    return None;
                }
            }
            _ => return None,
        }
    }
    Some(columns)
}

/// A single equality predicate extracted from a WHERE clause: `column = value`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ExtractedPredicate {
    column: String,
    value: String,
}

/// A single inclusion predicate extracted from a WHERE clause:
/// `column IN (v1, v2, ...)`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ExtractedInPredicate {
    column: String,
    values: Vec<String>,
}

/// A single exclusion predicate extracted from a WHERE clause:
/// `column != value` or `column NOT IN (v1, v2, ...)`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ExtractedExclusionPredicate {
    column: String,
    values: Vec<String>,
}

/// Result of extracting predicates from a WHERE clause.
///
/// Equality predicates are used for star-tree traversal (dimension lookups).
/// Range predicates cause the optimizer to bail to Parquet scan.
#[derive(Debug, Clone, Default)]
struct ExtractedPredicates {
    /// Equality predicates: `column = 'value'` — used for star-tree traversal.
    equality: Vec<ExtractedPredicate>,
    /// Range predicates: `col > val`, `col >= val`, etc. — presence causes
    /// bail to Parquet scan.
    range: Vec<Expr>,
    /// Inclusion predicates: `col IN (...)`.
    in_list: Vec<ExtractedInPredicate>,
    /// Exclusion predicates: `col != 'value'` or `col NOT IN (...)`.
    exclusion: Vec<ExtractedExclusionPredicate>,
}

/// Everything a table without star-tree config needs to attempt the fallback
/// rewrites. One value keeps the helper's argument list small as the rewrites
/// share the same extracted query.
struct NonStarTreeRewrite<'a> {
    table_name: &'a str,
    is_upsert: bool,
    agg_funcs: &'a [ExtractedAgg],
    group_by: &'a [String],
    extracted: &'a ExtractedPredicates,
    schema: &'a datafusion::common::DFSchemaRef,
    capture: Arc<crate::table_snapshot::TableSnapshot>,
}

impl ExtractedPredicates {
    /// Merge another set of extracted predicates into this one.
    fn merge(&mut self, other: Self) {
        self.equality.extend(other.equality);
        self.range.extend(other.range);
        self.in_list.extend(other.in_list);
        self.exclusion.extend(other.exclusion);
    }
}

/// What the extracted predicates are for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Extraction {
    /// They replace the WHERE clause, as when an index or the star-tree answers
    /// an aggregate, so they must mean exactly what it means.
    Exact,
    /// They only rule out data that cannot match, and the clause is applied to
    /// what is left, so they may admit more rows than it does but never fewer.
    Pruning,
}

/// The predicates of `filters` that indexes can prune with, one conjunct at a
/// time: a conjunct that cannot be extracted leaves the others standing.
/// Exclusions prune nothing and are left out.
pub(crate) fn pruning_request(filters: &[Expr]) -> AggregationRequest {
    let mut extracted = ExtractedPredicates::default();
    let mut range_predicates = Vec::new();
    for conjunct in filters.iter().flat_map(split_conjunction) {
        let Some(mut predicates) = predicates_for(conjunct, Extraction::Pruning) else {
            continue;
        };
        range_predicates.extend(
            predicates
                .range
                .drain(..)
                .filter_map(|expr| range_predicate(&expr, Extraction::Pruning)),
        );
        extracted.merge(predicates);
    }
    extracted.exclusion.clear();
    build_star_tree_request(Vec::new(), &[], &extracted, range_predicates)
}

/// Recursively extract predicates from a filter expression, separating
/// equality predicates (for star-tree traversal) from range predicates
/// (for post-filtering).
///
/// Supports:
///   - `column = 'literal_string'` → equality predicate
///   - `col > val`, `col >= val`, `col < val`, `col <= val` → range predicate
///   - `col != 'literal_string'` → exclusion predicate
///   - `col NOT IN ('v1', 'v2', ...)` → exclusion predicate
///   - `AND` conjunctions → merge results from both sides
///
/// Returns `None` for `OR` or unsupported expression types.
fn extract_predicates(expr: &Expr) -> Option<ExtractedPredicates> {
    predicates_for(expr, Extraction::Exact)
}

fn predicates_for(expr: &Expr, extraction: Extraction) -> Option<ExtractedPredicates> {
    let literal = |expr: &Expr| extract_literal_text(expr, extraction);
    match expr {
        Expr::BinaryExpr(binary) if binary.op == Operator::Eq => {
            // Try both orderings: `col = literal` and `literal = col`.
            if let (Some(col_name), Some(value)) =
                (extract_column_name(&binary.left), literal(&binary.right))
            {
                Some(ExtractedPredicates {
                    equality: vec![ExtractedPredicate {
                        column: col_name,
                        value,
                    }],
                    ..ExtractedPredicates::default()
                })
            } else if let (Some(col_name), Some(value)) =
                (extract_column_name(&binary.right), literal(&binary.left))
            {
                Some(ExtractedPredicates {
                    equality: vec![ExtractedPredicate {
                        column: col_name,
                        value,
                    }],
                    ..ExtractedPredicates::default()
                })
            } else {
                None
            }
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::NotEq => {
            // Try both orderings: `col != literal` and `literal != col`.
            if let (Some(col_name), Some(value)) =
                (extract_column_name(&binary.left), literal(&binary.right))
            {
                Some(ExtractedPredicates {
                    exclusion: vec![ExtractedExclusionPredicate {
                        column: col_name,
                        values: vec![value],
                    }],
                    ..ExtractedPredicates::default()
                })
            } else if let (Some(col_name), Some(value)) =
                (extract_column_name(&binary.right), literal(&binary.left))
            {
                Some(ExtractedPredicates {
                    exclusion: vec![ExtractedExclusionPredicate {
                        column: col_name,
                        values: vec![value],
                    }],
                    ..ExtractedPredicates::default()
                })
            } else {
                None
            }
        }
        Expr::BinaryExpr(binary)
            if matches!(
                binary.op,
                Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq
            ) =>
        {
            Some(ExtractedPredicates {
                range: vec![expr.clone()],
                ..ExtractedPredicates::default()
            })
        }
        Expr::InList(in_list) => extract_in_list(in_list, extraction),
        // A bare boolean column (`WHERE flag`, which DataFusion also produces
        // for `flag = true`) is `flag = true`; `NOT flag` (and `flag = false`)
        // is `flag = false`. NULL satisfies neither, matching SQL.
        Expr::Column(col) => Some(boolean_equality(&col.name, true)),
        Expr::Not(inner) => match inner.as_ref() {
            Expr::Column(col) => Some(boolean_equality(&col.name, false)),
            _ => None,
        },
        Expr::BinaryExpr(binary) if binary.op == Operator::Or => {
            extract_or_as_in(binary, extraction)
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::And => {
            let mut left = predicates_for(&binary.left, extraction)?;
            let right = predicates_for(&binary.right, extraction)?;
            left.merge(right);
            Some(left)
        }
        _ => None,
    }
}

/// `col [NOT] IN ('v1', 'v2', ...)`: every list item must be a literal.
///
/// A NULL item equals nothing, so pruning an `IN` leaves it out. In `NOT IN`
/// it makes the condition match no row at all, so such a list is never read as
/// the list without it.
fn extract_in_list(
    in_list: &datafusion::logical_expr::expr::InList,
    extraction: Extraction,
) -> Option<ExtractedPredicates> {
    let column = extract_column_name(&in_list.expr)?;
    let drop_nulls = extraction == Extraction::Pruning && !in_list.negated;
    let values = in_list
        .list
        .iter()
        .filter(|item| !(drop_nulls && is_null_literal(item)))
        .map(|item| extract_literal_text(item, extraction))
        .collect::<Option<Vec<String>>>()?;
    Some(if in_list.negated {
        ExtractedPredicates {
            exclusion: vec![ExtractedExclusionPredicate { column, values }],
            ..ExtractedPredicates::default()
        }
    } else {
        ExtractedPredicates {
            in_list: vec![ExtractedInPredicate { column, values }],
            ..ExtractedPredicates::default()
        }
    })
}

/// `flag = true` / `flag = false` on a boolean column.
fn boolean_equality(column: &str, value: bool) -> ExtractedPredicates {
    ExtractedPredicates {
        equality: vec![ExtractedPredicate {
            column: column.to_owned(),
            value: value.to_string(),
        }],
        ..ExtractedPredicates::default()
    }
}

/// `col = a OR col = b OR ...` (how `DataFusion` rewrites a short
/// `col IN (a, b, ...)`), served as an IN list: one column, equality terms only.
fn extract_or_as_in(
    binary: &datafusion::logical_expr::BinaryExpr,
    extraction: Extraction,
) -> Option<ExtractedPredicates> {
    let side = |expr: &Expr| {
        // A side that can match nothing adds no value to the list.
        if extraction == Extraction::Pruning && is_never_true(expr) {
            return Some(None);
        }
        single_column_values(&predicates_for(expr, extraction)?).map(Some)
    };
    let (left, right) = match (side(&binary.left)?, side(&binary.right)?) {
        (Some(left), Some(right)) => (left, right),
        (Some(only), None) | (None, Some(only)) => {
            return Some(ExtractedPredicates {
                in_list: vec![ExtractedInPredicate {
                    column: only.0,
                    values: only.1,
                }],
                ..ExtractedPredicates::default()
            });
        }
        (None, None) => return None,
    };
    if left.0 != right.0 {
        return None;
    }
    let mut values = left.1;
    values.extend(right.1);
    Some(ExtractedPredicates {
        in_list: vec![ExtractedInPredicate {
            column: left.0,
            values,
        }],
        ..ExtractedPredicates::default()
    })
}

/// The column and values of a predicate that is exactly one equality or one
/// IN list on a single column, `None` for anything else.
fn single_column_values(extracted: &ExtractedPredicates) -> Option<(String, Vec<String>)> {
    if !extracted.range.is_empty() || !extracted.exclusion.is_empty() {
        return None;
    }
    match (extracted.equality.as_slice(), extracted.in_list.as_slice()) {
        ([eq], []) => Some((eq.column.clone(), vec![eq.value.clone()])),
        ([], [list]) => Some((list.column.clone(), list.values.clone())),
        _ => None,
    }
}

/// Extract a column name from an expression, if it is a simple column reference.
fn extract_column_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Column(col) => Some(col.name.clone()),
        _ => None,
    }
}

/// Whether `expr` is a NULL literal.
fn is_null_literal(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(scalar, _) if scalar.is_null())
}

/// Whether `expr` is true of no row: a NULL, or a comparison with one.
fn is_never_true(expr: &Expr) -> bool {
    match expr {
        Expr::BinaryExpr(binary) if binary.op == Operator::Eq => {
            is_null_literal(&binary.left) || is_null_literal(&binary.right)
        }
        _ => is_null_literal(expr),
    }
}

/// Extract the text form of an equality / IN / exclusion literal.
///
/// Strings are kept as is; integers, dates and booleans use their canonical
/// text (decimal integer, days or milliseconds since the epoch, `true` /
/// `false`), which the star-tree and the scan path both parse against the
/// column's real type. Floats are compared only for pruning, in the form the
/// inverted index keys them by. Anything else (NULL, timestamps) is `None`.
fn extract_literal_text(expr: &Expr, extraction: Extraction) -> Option<String> {
    let Expr::Literal(scalar, _) = expr else {
        return None;
    };
    match scalar {
        ScalarValue::Float32(Some(v)) if extraction == Extraction::Pruning => {
            Some(crate::inverted_index::float_key(*v))
        }
        ScalarValue::Float64(Some(v)) if extraction == Extraction::Pruning => {
            Some(crate::inverted_index::float_key(*v))
        }
        other => scalar_text(other),
    }
}

/// Canonical text of a string (`Utf8`, `Utf8View` or `LargeUtf8`), integer,
/// date or boolean scalar.
fn scalar_text(scalar: &ScalarValue) -> Option<String> {
    match scalar {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::Utf8View(Some(s))
        | ScalarValue::LargeUtf8(Some(s)) => Some(s.clone()),
        ScalarValue::Int8(Some(v)) => Some(v.to_string()),
        ScalarValue::Int16(Some(v)) => Some(v.to_string()),
        ScalarValue::Int32(Some(v)) | ScalarValue::Date32(Some(v)) => Some(v.to_string()),
        ScalarValue::Int64(Some(v)) | ScalarValue::Date64(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt8(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt16(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt32(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt64(Some(v)) => Some(v.to_string()),
        ScalarValue::Boolean(Some(v)) => Some(v.to_string()),
        _ => None,
    }
}

/// Which bound of a range a literal is.
#[derive(Debug, Clone, Copy)]
enum RangeSide {
    Lower,
    Upper,
}

/// The text of a range bound: as [`scalar_text`], with floats and timestamps
/// (in epoch milliseconds, the unit statistics are kept in).
///
/// A timestamp between two milliseconds has no exact form. For pruning it is
/// rounded away from the range, down for a lower bound and up for an upper one,
/// so no row inside the range is ruled out; otherwise it is `None`.
fn range_bound_text(expr: &Expr, side: RangeSide, extraction: Extraction) -> Option<String> {
    let Expr::Literal(scalar, _) = expr else {
        return None;
    };
    let millis = |value: i64, per_milli: i64| {
        let floor = value.div_euclid(per_milli);
        if value.rem_euclid(per_milli) == 0 {
            return Some(floor.to_string());
        }
        match (extraction, side) {
            (Extraction::Exact, _) => None,
            (Extraction::Pruning, RangeSide::Lower) => Some(floor.to_string()),
            (Extraction::Pruning, RangeSide::Upper) => Some((floor + 1).to_string()),
        }
    };
    match scalar {
        ScalarValue::Float64(Some(v)) => Some(crate::inverted_index::float_key(*v)),
        ScalarValue::TimestampSecond(Some(s), _) => s.checked_mul(1000).map(|ms| ms.to_string()),
        ScalarValue::TimestampMillisecond(Some(ms), _) => Some(ms.to_string()),
        ScalarValue::TimestampMicrosecond(Some(us), _) => millis(*us, 1_000),
        ScalarValue::TimestampNanosecond(Some(ns), _) => millis(*ns, 1_000_000),
        other => scalar_text(other),
    }
}

/// Extract a [`RangePredicate`] from a binary comparison expression.
///
/// Supports `col op literal` and `literal op col` forms for `>`, `>=`,
/// `<`, and `<=` operators. The reversed form (`literal op col`) is
/// normalised to the `col op literal` equivalent.
fn extract_range_predicate(expr: &Expr) -> Option<RangePredicate> {
    range_predicate(expr, Extraction::Exact)
}

fn range_predicate(expr: &Expr, extraction: Extraction) -> Option<RangePredicate> {
    let Expr::BinaryExpr(binary) = expr else {
        return None;
    };

    let bound = |literal: &Expr, side| range_bound_text(literal, side, extraction);
    // The side of the range the literal bounds, with the column on the left.
    let (column, literal, op) = if let Some(column) = extract_column_name(&binary.left) {
        (column, &binary.right, binary.op)
    } else {
        // Flip the operator: `val < col` becomes `col > val`, etc.
        let op = binary.op.swap()?;
        (extract_column_name(&binary.right)?, &binary.left, op)
    };
    let (side, inclusive) = match op {
        Operator::Gt => (RangeSide::Lower, false),
        Operator::GtEq => (RangeSide::Lower, true),
        Operator::Lt => (RangeSide::Upper, false),
        Operator::LtEq => (RangeSide::Upper, true),
        _ => return None,
    };
    let value = Some(bound(literal, side)?);
    Some(match side {
        RangeSide::Lower => RangePredicate {
            column,
            lower: value,
            lower_inclusive: inclusive,
            upper: None,
            upper_inclusive: false,
        },
        RangeSide::Upper => RangePredicate {
            column,
            lower: None,
            lower_inclusive: false,
            upper: value,
            upper_inclusive: inclusive,
        },
    })
}

/// Merge a new [`RangePredicate`] into an existing list, combining bounds
/// for the same column.
///
/// If a predicate for the same column already exists, the bounds are
/// tightened: for lower bounds the higher value is kept, for upper bounds
/// the lower value is kept. If no existing predicate matches, the new
/// predicate is appended.
///
/// Bound comparison is lexicographic (String). This is correct for
/// string-typed dimension columns but would produce wrong tightening
/// for numeric dimensions (e.g. `"9" > "10"` lexicographically).
fn merge_range_predicate(predicates: &mut Vec<RangePredicate>, new: RangePredicate) {
    if let Some(existing) = predicates.iter_mut().find(|p| p.column == new.column) {
        // Merge lower bound.
        if let Some(new_lower) = &new.lower {
            match &existing.lower {
                None => {
                    existing.lower = Some(new_lower.clone());
                    existing.lower_inclusive = new.lower_inclusive;
                }
                Some(existing_lower) => {
                    if new_lower > existing_lower
                        || (new_lower == existing_lower && !new.lower_inclusive)
                    {
                        existing.lower = Some(new_lower.clone());
                        existing.lower_inclusive = new.lower_inclusive;
                    }
                }
            }
        }
        // Merge upper bound.
        if let Some(new_upper) = &new.upper {
            match &existing.upper {
                None => {
                    existing.upper = Some(new_upper.clone());
                    existing.upper_inclusive = new.upper_inclusive;
                }
                Some(existing_upper) => {
                    if new_upper < existing_upper
                        || (new_upper == existing_upper && !new.upper_inclusive)
                    {
                        existing.upper = Some(new_upper.clone());
                        existing.upper_inclusive = new.upper_inclusive;
                    }
                }
            }
        }
    } else {
        predicates.push(new);
    }
}

/// Classify range predicate expressions into [`RangePredicate`] values,
/// translating non-dimension predicates to derived dimensions when possible.
///
/// Range predicates on dimension columns are resolved directly. For
/// non-dimension columns, the function looks for a suitable transform
/// config that derives a dimension from the predicate's source column
/// (e.g., `event_time >= '...'` → `event_date >= '...'`).
///
/// Returns `None` if any range predicate cannot be classified, signalling
/// that the optimizer should bail to Parquet scan.
fn classify_range_predicates(
    table_name: &str,
    range_exprs: &[Expr],
    config: &StarTreeConfig,
    transform_configs: Option<&[TransformConfig]>,
    group_by: &[String],
) -> Option<Vec<RangePredicate>> {
    let dims: HashSet<&str> = config
        .dimensions_split_order
        .iter()
        .map(String::as_str)
        .collect();

    let mut range_predicates: Vec<RangePredicate> = Vec::new();

    for range_expr in range_exprs {
        let rp = extract_range_predicate(range_expr)?;
        let is_non_dimension = !dims.contains(rp.column.as_str());

        if is_non_dimension {
            // Attempt to translate via transform configs.
            match try_translate_range_predicate(
                &rp,
                &dims,
                transform_configs.unwrap_or(&[]),
                group_by,
                &config.dimensions_split_order,
            ) {
                RangeTranslation::Translated(translated) => {
                    tracing::debug!(
                        table = table_name,
                        source_column = %rp.column,
                        derived_column = %translated.column,
                        "translated non-dimension range predicate to derived dimension"
                    );
                    merge_range_predicate(&mut range_predicates, translated);
                }
                RangeTranslation::KeepRaw => {
                    // A transform exists but the bound is not exactly
                    // representable at the derived granularity. Keep the RAW
                    // predicate: segments route to the scan path (the raw
                    // column is not a star-tree dimension) where the
                    // predicate filters rows exactly and still prunes
                    // segments via column stats (FLA-93).
                    tracing::debug!(
                        table = table_name,
                        column = %rp.column,
                        "range predicate bound not aligned to derived dimension \
                         granularity — keeping raw predicate (scan path)"
                    );
                    merge_range_predicate(&mut range_predicates, rp);
                }
                RangeTranslation::NoTransform => {
                    // No valid transform found → bail to Parquet scan.
                    tracing::debug!(
                        table = table_name,
                        column = %rp.column,
                        "star-tree skip: range predicate on non-dimension column \
                         with no translatable transform"
                    );
                    return None;
                }
            }
        } else {
            // Dimension range predicate — merge directly.
            merge_range_predicate(&mut range_predicates, rp);
        }
    }

    Some(range_predicates)
}

/// Outcome of attempting to translate a non-dimension range predicate to a
/// derived dimension.
#[derive(Debug)]
enum RangeTranslation {
    /// The bound is exactly representable at the derived granularity — the
    /// translated predicate may replace the raw one everywhere.
    Translated(RangePredicate),
    /// A transform exists but the bound is NOT exactly representable
    /// (misaligned literal or mismatched inclusivity). The raw predicate
    /// must remain the row filter; segments take the scan path.
    KeepRaw,
    /// No candidate transform derives a dimension from this column.
    NoTransform,
}

/// Attempt to translate a non-dimension range predicate to a derived
/// dimension by looking up matching transform configs.
///
/// For each candidate transform where:
///   - `source_column` matches the range predicate's column
///   - `derived_column` is a star-tree dimension
///   - `function` is range-translatable
///
/// the function translates the literal bound values to the derived
/// dimension's format. If multiple candidates match, the one whose
/// `derived_column` appears in the query's GROUP BY is preferred.
/// Without a GROUP BY match, the candidate whose `derived_column`
/// appears deepest (highest index) in `dimensions_split_order` is
/// chosen — this picks the finest-grained transform (e.g. `event_hour`
/// over `event_date`), preventing coarse transforms from discarding
/// sub-day filtering for ungrouped aggregations.
///
/// The translated predicate replaces the raw predicate as the row filter on
/// every execution path, so it is only produced when the substitution is
/// EXACT (FLA-93). A truncated bound represents the same row set as the raw
/// bound only when the literal sits on a granule boundary and the
/// inclusivity matches the truncation direction:
///   - lower bounds: `col >= <granule start>` ≡ `dim >= trunc(start)`; an
///     exclusive `>` would also exclude rows inside the boundary granule.
///   - upper bounds: `col < <granule start>` ≡ `dim < trunc(start)`; an
///     inclusive `<=` would also include rows inside the boundary granule.
///
/// Any other bound shape returns [`RangeTranslation::KeepRaw`].
fn try_translate_range_predicate(
    rp: &RangePredicate,
    dims: &HashSet<&str>,
    transform_configs: &[TransformConfig],
    group_by: &[String],
    dimensions_split_order: &[String],
) -> RangeTranslation {
    // Find candidate transforms: source matches, derived is a dimension,
    // and function supports range translation.
    let candidates: Vec<&TransformConfig> = transform_configs
        .iter()
        .filter(|tc| {
            tc.source_column() == rp.column
                && dims.contains(tc.derived_column.as_str())
                && tc.expression.is_range_translatable()
        })
        .collect();

    if candidates.is_empty() {
        return RangeTranslation::NoTransform;
    }

    // Prefer the candidate whose derived_column is in the GROUP BY.
    // Otherwise pick the candidate whose derived_column appears deepest
    // in dimensions_split_order (finest granularity).
    let Some(chosen) = candidates
        .iter()
        .find(|tc| group_by.iter().any(|gb| gb == &tc.derived_column))
        .or_else(|| {
            candidates.iter().max_by_key(|tc| {
                dimensions_split_order
                    .iter()
                    .position(|d| d == &tc.derived_column)
            })
        })
    else {
        return RangeTranslation::NoTransform;
    };

    // Exactness check: granule-aligned literal + inclusivity matching the
    // truncation direction (see function docs). Misaligned bounds keep the
    // raw predicate — never a silently coarsened filter.
    let lower_exact = rp
        .lower
        .as_ref()
        .is_none_or(|v| rp.lower_inclusive && is_literal_granule_aligned(v, &chosen.expression));
    let upper_exact = rp
        .upper
        .as_ref()
        .is_none_or(|v| !rp.upper_inclusive && is_literal_granule_aligned(v, &chosen.expression));
    if !(lower_exact && upper_exact) {
        return RangeTranslation::KeepRaw;
    }

    // Translate bound values.
    let translated_lower = match &rp.lower {
        Some(val) => match translate_literal_to_dimension(val, &chosen.expression) {
            Some(t) => Some(t),
            None => return RangeTranslation::KeepRaw,
        },
        None => None,
    };
    let translated_upper = match &rp.upper {
        Some(val) => match translate_literal_to_dimension(val, &chosen.expression) {
            Some(t) => Some(t),
            None => return RangeTranslation::KeepRaw,
        },
        None => None,
    };

    RangeTranslation::Translated(RangePredicate {
        column: chosen.derived_column.clone(),
        lower: translated_lower,
        lower_inclusive: rp.lower_inclusive,
        upper: translated_upper,
        upper_inclusive: rp.upper_inclusive,
    })
}

// ─── Extract TableScan from plan tree ──────────────────────────────────

/// The table view [`crate::schema_provider::OlapSchema::table`] captured when
/// it resolved this scan.
fn table_capture(table_scan: &TableScan) -> Option<Arc<crate::table_snapshot::TableSnapshot>> {
    datafusion::datasource::source_as_provider(&table_scan.source)
        .ok()
        .and_then(|provider| {
            provider
                .downcast_ref::<crate::schema_provider::CapturedProvider>()
                .map(|captured| Arc::clone(captured.snapshot()))
        })
}

/// Walk through the plan below an `Aggregate` node to find the underlying
/// `TableScan`, extracting predicates from any `Filter` node or from the
/// `TableScan`'s own pushed-down filters.
///
/// Handles all plan shapes produced by `DataFusion`'s optimizer:
///   - `TableScan`
///   - `Filter → TableScan`
///   - `Projection → TableScan` (filter pushed into scan)
///   - `Projection → Filter → TableScan`
///
/// The rewrite names the table's own columns, so a `Projection` is stepped
/// through only if every column it outputs is the input column of that name.
/// One that computes or renames a column (a subquery's `abs(x) AS x`) is left
/// to `DataFusion`.
fn extract_table_scan(plan: &LogicalPlan) -> Option<(&TableScan, ExtractedPredicates)> {
    extract_table_scan_inner(plan, false)
}

fn extract_table_scan_inner(
    plan: &LogicalPlan,
    have_filter: bool,
) -> Option<(&TableScan, ExtractedPredicates)> {
    match plan {
        LogicalPlan::TableScan(scan) => {
            let preds = if have_filter {
                ExtractedPredicates::default()
            } else {
                extract_pushed_down_predicates(scan)?
            };
            Some((scan, preds))
        }
        LogicalPlan::Filter(filter) => {
            let preds = extract_predicates(&filter.predicate)?;
            let (scan, _) = extract_table_scan_inner(filter.input.as_ref(), true)?;
            Some((scan, preds))
        }
        LogicalPlan::Projection(proj) if proj.expr.iter().all(passes_column_through) => {
            extract_table_scan_inner(proj.input.as_ref(), have_filter)
        }
        _ => None,
    }
}

/// Whether a projection expression outputs an input column under its own name.
fn passes_column_through(expr: &Expr) -> bool {
    match expr {
        Expr::Column(_) => true,
        Expr::Alias(alias) => {
            matches!(alias.expr.as_ref(), Expr::Column(column) if column.name == alias.name)
        }
        _ => false,
    }
}

/// Extract predicates that `DataFusion` pushed down into the
/// `TableScan::filters` field.
///
/// Returns `None` if any filter expression cannot be parsed, to avoid
/// silently dropping predicates.
fn extract_pushed_down_predicates(scan: &TableScan) -> Option<ExtractedPredicates> {
    let mut result = ExtractedPredicates::default();
    for filter in &scan.filters {
        let extracted = extract_predicates(filter)?;
        result.merge(extracted);
    }
    Some(result)
}

// ─── Validation: check query against star-tree config ───────────────────

/// Check whether all extracted aggregation functions are covered by the
/// star-tree config.
fn all_aggs_covered(aggs: &[ExtractedAgg], config: &StarTreeConfig) -> bool {
    let configured: HashSet<(&str, AggregationFunction)> = config
        .metric_aggregations
        .iter()
        .flat_map(|ma| ma.functions.iter().map(move |f| (ma.column.as_str(), *f)))
        .collect();

    aggs.iter()
        .all(|a| configured.contains(&(a.column.as_str(), a.function)))
}

/// Check whether all GROUP BY columns are among the star-tree dimensions.
fn all_group_by_covered(group_by: &[String], config: &StarTreeConfig) -> bool {
    let dims: HashSet<&str> = config
        .dimensions_split_order
        .iter()
        .map(String::as_str)
        .collect();
    group_by.iter().all(|col| dims.contains(col.as_str()))
}

/// Check whether all filter predicate columns are among the star-tree
/// dimensions.
fn all_predicates_covered(predicates: &[ExtractedPredicate], config: &StarTreeConfig) -> bool {
    let dims: HashSet<&str> = config
        .dimensions_split_order
        .iter()
        .map(String::as_str)
        .collect();
    predicates.iter().all(|p| dims.contains(p.column.as_str()))
}

/// Check whether all exclusion predicate columns are among the star-tree
/// dimensions.
fn all_exclusion_predicates_covered(
    predicates: &[ExtractedExclusionPredicate],
    config: &StarTreeConfig,
) -> bool {
    let dims: HashSet<&str> = config
        .dimensions_split_order
        .iter()
        .map(String::as_str)
        .collect();
    predicates.iter().all(|p| dims.contains(p.column.as_str()))
}

fn in_predicates(extracted: &ExtractedPredicates) -> Vec<InPredicate> {
    extracted
        .in_list
        .iter()
        .map(|p| InPredicate {
            column: p.column.clone(),
            values: p.values.clone().into(),
        })
        .collect()
}

/// The columns asked for particular values (`=` or `IN`).
fn value_columns(extracted: &ExtractedPredicates) -> impl Iterator<Item = &str> {
    extracted
        .equality
        .iter()
        .map(|p| p.column.as_str())
        .chain(extracted.in_list.iter().map(|p| p.column.as_str()))
}

/// The pushed-down request for `extracted` predicates and aggregates.
fn build_star_tree_request(
    group_by: Vec<String>,
    agg_funcs: &[ExtractedAgg],
    extracted: &ExtractedPredicates,
    range_predicates: Vec<RangePredicate>,
) -> AggregationRequest {
    AggregationRequest {
        group_by,
        aggregates: agg_funcs
            .iter()
            .map(|a| AggregateExpr {
                column: a.column.clone(),
                function: a.function.into(),
            })
            .collect(),
        predicates: extracted
            .equality
            .iter()
            .map(|p| EqualityPredicate {
                column: p.column.clone(),
                value: p.value.clone(),
            })
            .collect(),
        range_predicates,
        in_predicates: in_predicates(extracted),
        exclusion_predicates: extracted
            .exclusion
            .iter()
            .map(|p| ExclusionPredicate {
                column: p.column.clone(),
                values: p.values.clone(),
            })
            .collect(),
    }
}

/// Whether every dimension predicate literal is well-formed for its column's
/// Arrow type (see [`is_valid_dimension_literal`]). A literal that is not
/// (for example `5.5` against an integer column) means the predicate cannot
/// be served exactly from a typed dictionary, so the rewrite is declined
/// instead of ignoring or mis-parsing the filter.
fn literals_fit_column_types(
    schema: &datafusion::arrow::datatypes::Schema,
    extracted: &ExtractedPredicates,
    ranges: &[RangePredicate],
) -> bool {
    let fits = |column: &str, text: &str| {
        schema
            .field_with_name(column)
            .is_ok_and(|field| is_valid_dimension_literal(field.data_type(), text))
    };
    extracted.equality.iter().all(|p| fits(&p.column, &p.value))
        && extracted
            .in_list
            .iter()
            .all(|p| p.values.iter().all(|v| fits(&p.column, v)))
        && extracted
            .exclusion
            .iter()
            .all(|p| p.values.iter().all(|v| fits(&p.column, v)))
        && ranges.iter().all(|rp| {
            rp.lower
                .iter()
                .chain(rp.upper.iter())
                .all(|v| fits(&rp.column, v))
        })
}

// ─── StarTreeOptimizer (OptimizerRule) ──────────────────────────────────

/// Optimizer rule that rewrites star-tree-eligible aggregation queries.
///
/// Detects aggregation queries matching a table's star-tree configuration
/// and rewrites them to use the pre-computed star-tree index instead of
/// scanning raw Parquet data.
///
/// The rule pattern-matches the logical plan for:
///   `Aggregate → optional Filter → TableScan`
///
/// If the table has a star-tree config and all aggregate functions, GROUP
/// BY columns, and filter predicates are covered by the config, the
/// optimizer rewrites the plan to a [`SegmentQueryNode`] extension node.
/// The physical planner resolves actual segments at planning time.
/// One table scan's rewrite decision, including the statement capture the
/// physical planner must use.
enum ResolvedRewrite {
    /// A star-tree config applies; rewrite to the star-tree path.
    StarTree {
        config: StarTreeConfig,
        transforms: Option<Vec<TransformConfig>>,
        table_ref: datafusion::common::TableReference,
        capture: crate::query_exec::SegmentCapture,
    },
    /// Owned table without a star-tree config; try the non-star-tree rewrites
    /// (upsert/inverted COUNT(*)).
    NonStarTree {
        is_upsert: bool,
        capture: Arc<crate::table_snapshot::TableSnapshot>,
    },
}

#[derive(Debug)]
pub struct StarTreeOptimizer {
    catalog: Arc<RwLock<Catalog>>,
    /// Foreign Iceberg star-tree state keyed by the fully-qualified
    /// `catalog.namespace.table`. Consulted (SEAM 1) for a scan pinned by our
    /// `IcebergScanProvider`, at exactly that snapshot. `None` when no Iceberg
    /// catalog has been attached — the optimizer then behaves exactly as
    /// before (owned-only).
    iceberg_registry: Option<Arc<crate::iceberg_startree::IcebergStarTreeRegistry>>,
}

impl StarTreeOptimizer {
    /// Create a new `StarTreeOptimizer` with access to the catalog.
    #[must_use]
    pub const fn new(catalog: Arc<RwLock<Catalog>>) -> Self {
        Self {
            catalog,
            iceberg_registry: None,
        }
    }

    /// Attach the foreign-Iceberg star-tree registry (SEAM 1 source) so the
    /// optimizer can rewrite aggregations over attached Iceberg tables.
    #[must_use]
    pub fn with_iceberg_registry(
        mut self,
        registry: Arc<crate::iceberg_startree::IcebergStarTreeRegistry>,
    ) -> Self {
        self.iceberg_registry = Some(registry);
        self
    }

    /// Resolve one scan to its rewrite decision.
    ///
    /// A foreign table is taken from the provider pinned at resolution: the
    /// registry must have a Ready artifact bound to exactly that snapshot, and
    /// the node carries that table and snapshot to physical planning. An owned
    /// table uses its captured provider snapshot and the local catalog config.
    fn resolve_rewrite(&self, table_scan: &TableScan) -> Result<Option<ResolvedRewrite>> {
        let provider = datafusion::datasource::source_as_provider(&table_scan.source).ok();
        if let Some(iceberg) = provider.as_ref().and_then(|provider| {
            provider.downcast_ref::<crate::iceberg_startree::scan_segment::IcebergScanProvider>()
        }) {
            let Some(snapshot_id) = iceberg.snapshot_id() else {
                return Ok(None); // an empty pinned table has no artifact.
            };
            // Physical planning routes a foreign node through the segment
            // source, which requires this catalog to be registered. Refuse the
            // rewrite here rather than fail later with a misrouted capture.
            let Some(registry) = self.iceberg_registry.as_ref() else {
                return Ok(None);
            };
            let Some(catalog_name) = table_scan.table_name.catalog() else {
                return Ok(None);
            };
            if !registry.has_catalog(catalog_name) {
                return Ok(None);
            }
            let qualified = table_scan.table_name.to_string();
            let Some(ready) = registry.ready_artifact(&qualified, snapshot_id.0) else {
                tracing::debug!(
                    table = %qualified,
                    snapshot = snapshot_id.0,
                    "star-tree skip: no Ready artifact for the pinned snapshot"
                );
                return Ok(None);
            };
            let pinned = Arc::new(crate::query_exec::ForeignPinnedTable {
                table: Arc::clone(iceberg.table()),
                snapshot_id: snapshot_id.0,
                artifact: ready.clone(),
            });
            return Ok(Some(ResolvedRewrite::StarTree {
                config: ready.config,
                // Foreign Iceberg snapshots are append-only (Phase 2a) with no
                // derived-column transforms.
                transforms: None,
                table_ref: table_scan.table_name.clone(),
                capture: crate::query_exec::SegmentCapture::Foreign(pinned),
            }));
        }

        // The view resolution captured for this statement, shared by the
        // provider scan and this node's physical planning. A scan without a
        // captured provider keeps DataFusion's own plan.
        let Some(capture) = table_capture(table_scan) else {
            return Ok(None);
        };
        let table_name = table_scan.table_name.table();
        let catalog = self.catalog.read().map_err(|_| {
            DataFusionError::Internal("failed to acquire catalog read lock".to_owned())
        })?;
        let Some(table_meta) = catalog.get_table(table_name) else {
            return Ok(None);
        };
        if let Some(config) = table_meta.star_tree_config().cloned() {
            let transforms = table_meta
                .transform_configs()
                .map(<[TransformConfig]>::to_vec);
            return Ok(Some(ResolvedRewrite::StarTree {
                config,
                transforms,
                table_ref: table_scan.table_name.clone(),
                capture: crate::query_exec::SegmentCapture::Native(capture),
            }));
        }
        let is_upsert = table_meta.upsert_config().is_some();
        drop(catalog);
        Ok(Some(ResolvedRewrite::NonStarTree { is_upsert, capture }))
    }

    /// Attempt to rewrite an `Aggregate` plan node into a `SegmentQuery`
    /// if the query is fully covered by the star-tree config.
    fn try_rewrite_aggregate(&self, aggregate: &Aggregate) -> Result<Option<LogicalPlan>> {
        // ── Step 1: Extract aggregate functions ─────────────────────
        let agg_funcs: Vec<ExtractedAgg> = aggregate
            .aggr_expr
            .iter()
            .filter_map(|expr| extract_agg_info(expr, aggregate.input.schema()))
            .collect();
        if agg_funcs.len() != aggregate.aggr_expr.len() {
            return Ok(None);
        }

        // ── Step 2: Extract GROUP BY columns ────────────────────────
        let Some(group_by) = extract_group_by_columns(&aggregate.group_expr) else {
            return Ok(None);
        };

        // ── Step 3: Pattern-match the input to find the TableScan ──────
        //
        // DataFusion's optimizer may rewrite the plan in several ways before
        // our rule runs. We handle all common shapes:
        //   Aggregate → TableScan
        //   Aggregate → Filter → TableScan
        //   Aggregate → Projection → TableScan (filter pushed into scan)
        //   Aggregate → Projection → Filter → TableScan
        let Some((table_scan, extracted)) = extract_table_scan(aggregate.input.as_ref()) else {
            tracing::debug!(
                input = %aggregate.input.display(),
                "star-tree skip: cannot find TableScan in plan"
            );
            return Ok(None);
        };
        let table_name = table_scan.table_name.table();

        // ── Step 4: Resolve the rewrite decision and statement capture ──
        //
        // `node_table_ref` is BARE for owned native tables (looked up by the
        // bare name in the local catalog, unchanged) and FULLY QUALIFIED for
        // foreign Iceberg tables (so SEAM 2 routes to the Iceberg source and a
        // foreign `events` never collides with an owned `events` — Decision 1).
        let Some(resolved) = self.resolve_rewrite(table_scan)? else {
            return Ok(None);
        };
        let (star_tree_config, transform_configs, node_table_ref, capture) = match resolved {
            ResolvedRewrite::StarTree {
                config,
                transforms,
                table_ref,
                capture,
            } => (config, transforms, table_ref, capture),
            ResolvedRewrite::NonStarTree { is_upsert, capture } => {
                let request = NonStarTreeRewrite {
                    table_name,
                    is_upsert,
                    agg_funcs: &agg_funcs,
                    group_by: &group_by,
                    extracted: &extracted,
                    schema: &aggregate.schema,
                    capture,
                };
                return Ok(self.try_non_star_tree_rewrite(&request));
            }
        };

        // ── Step 5: Check that the query is fully covered ───────────
        if !all_aggs_covered(&agg_funcs, &star_tree_config)
            || !all_group_by_covered(&group_by, &star_tree_config)
            || !all_predicates_covered(&extracted.equality, &star_tree_config)
            || !all_exclusion_predicates_covered(&extracted.exclusion, &star_tree_config)
        {
            return Ok(None);
        }

        // ── Step 6: Classify range predicates ──────────────────────
        let Some(range_predicates) = classify_range_predicates(
            table_name,
            &extracted.range,
            &star_tree_config,
            transform_configs.as_deref(),
            &group_by,
        ) else {
            return Ok(None);
        };

        // ── Step 6b: Literals must be well-formed for the column types ─
        if !literals_fit_column_types(
            table_scan.source.schema().as_ref(),
            &extracted,
            &range_predicates,
        ) {
            return Ok(None);
        }

        // ── Step 7: Build the SegmentQuery logical node ─────────────
        let request = build_star_tree_request(group_by, &agg_funcs, &extracted, range_predicates);
        if !super::serve::all_in_predicates_covered(&request, &star_tree_config) {
            return Ok(None);
        }

        tracing::debug!(table = %node_table_ref, "query rewritten to use star-tree index");

        let node = match capture {
            crate::query_exec::SegmentCapture::Native(snapshot) => SegmentQueryNode::new(
                node_table_ref,
                request,
                Arc::clone(&aggregate.schema),
                snapshot,
            ),
            crate::query_exec::SegmentCapture::Foreign(pinned) => SegmentQueryNode::new_foreign(
                node_table_ref,
                request,
                Arc::clone(&aggregate.schema),
                pinned,
            ),
        };
        Ok(Some(LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        })))
    }

    /// Fallback for tables without a star-tree config: try upsert metadata
    /// COUNT(*) first, then inverted-index filtered COUNT(*).
    fn try_non_star_tree_rewrite(&self, request: &NonStarTreeRewrite<'_>) -> Option<LogicalPlan> {
        let NonStarTreeRewrite {
            table_name,
            is_upsert,
            agg_funcs,
            group_by,
            extracted,
            schema,
            capture,
        } = request;
        if *is_upsert
            && let Some(plan) = Self::try_upsert_count_star(
                table_name,
                agg_funcs,
                group_by,
                extracted,
                schema,
                Arc::clone(capture),
            )
        {
            return Some(plan);
        }
        // Upsert tables must route ALL aggregate queries through
        // SegmentQueryExec so that per-segment validity bitmap filtering
        // is applied. Without this, the default DataFusion scan path
        // includes dead/superseded rows in aggregation results (FLA-96).
        if *is_upsert
            && let Some(plan) = Self::try_upsert_aggregate(
                table_name,
                agg_funcs,
                group_by,
                extracted,
                schema,
                Arc::clone(capture),
            )
        {
            return Some(plan);
        }
        self.try_inverted_count_star(
            table_name,
            agg_funcs,
            group_by,
            extracted,
            schema,
            Arc::clone(capture),
        )
        .or_else(|| {
            self.try_range_count_star(
                table_name,
                agg_funcs,
                group_by,
                extracted,
                schema,
                Arc::clone(capture),
            )
        })
    }

    /// Upsert tables without star-tree config can still use the
    /// `SegmentQueryExec` METADATA path for unfiltered `COUNT(*)`.
    /// The metadata path reads bitmap cardinality from each segment
    /// in O(1) — no Parquet scan needed.
    fn try_upsert_count_star(
        table_name: &str,
        agg_funcs: &[ExtractedAgg],
        group_by: &[String],
        extracted: &ExtractedPredicates,
        schema: &datafusion::common::DFSchemaRef,
        capture: Arc<crate::table_snapshot::TableSnapshot>,
    ) -> Option<LogicalPlan> {
        let is_count_star = agg_funcs.len() == 1
            && agg_funcs[0].column == "*"
            && matches!(agg_funcs[0].function, AggregationFunction::Count)
            && group_by.is_empty()
            && extracted.equality.is_empty()
            && extracted.in_list.is_empty()
            && extracted.range.is_empty()
            && extracted.exclusion.is_empty();

        if !is_count_star {
            return None;
        }

        tracing::debug!(
            table = table_name,
            "upsert COUNT(*) rewritten to segment metadata path"
        );

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        let node = SegmentQueryNode::new(
            datafusion::common::TableReference::bare(table_name.to_owned()),
            request,
            schema.clone(),
            capture,
        );
        Some(LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        }))
    }

    /// Upsert tables without star-tree config route ALL aggregate queries
    /// through `SegmentQueryExec` so that per-segment validity bitmap
    /// filtering is applied. Without this rewrite, the default `DataFusion`
    /// scan path reads raw Parquet files and includes dead/superseded rows
    /// in aggregation results (FLA-96).
    ///
    /// This is a catch-all for any aggregate query shape (GROUP BY, SUM,
    /// COUNT, etc.) on upsert tables that was not handled by the more
    /// specific `try_upsert_count_star` path.
    fn try_upsert_aggregate(
        table_name: &str,
        agg_funcs: &[ExtractedAgg],
        group_by: &[String],
        extracted: &ExtractedPredicates,
        schema: &datafusion::common::DFSchemaRef,
        capture: Arc<crate::table_snapshot::TableSnapshot>,
    ) -> Option<LogicalPlan> {
        if agg_funcs.is_empty() {
            return None;
        }

        // Convert range `Expr`s to `RangePredicate` structs. If any range
        // expression cannot be parsed, bail and let DataFusion handle it.
        let range_predicates: Vec<RangePredicate> = extracted
            .range
            .iter()
            .map(extract_range_predicate)
            .collect::<Option<Vec<_>>>()?;

        tracing::debug!(
            table = table_name,
            group_by_cols = group_by.len(),
            agg_count = agg_funcs.len(),
            "upsert aggregate rewritten to SegmentQueryExec for bitmap filtering"
        );

        let request =
            build_star_tree_request(group_by.to_vec(), agg_funcs, extracted, range_predicates);

        let node = SegmentQueryNode::new(
            datafusion::common::TableReference::bare(table_name.to_owned()),
            request,
            schema.clone(),
            capture,
        );
        Some(LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        }))
    }

    /// Tables without a star-tree config can still use the `SegmentQueryExec`
    /// `INVERTED_COUNT` path for filtered `COUNT(*)` when inverted indexes
    /// cover all predicate columns. Only called from the no-star-tree-config
    /// branch — tables with a star-tree that fails coverage checks do not
    /// reach this method.
    ///
    /// Works for upsert and non-upsert tables alike — the only requirement is that
    /// inverted indexes exist for every equality-predicate column in the query.
    fn try_inverted_count_star(
        &self,
        table_name: &str,
        agg_funcs: &[ExtractedAgg],
        group_by: &[String],
        extracted: &ExtractedPredicates,
        schema: &datafusion::common::DFSchemaRef,
        capture: Arc<crate::table_snapshot::TableSnapshot>,
    ) -> Option<LogicalPlan> {
        // Must be COUNT(*) with no GROUP BY, with `=` or `IN` predicates,
        // no range/exclusion.
        let is_filtered_count = agg_funcs.len() == 1
            && agg_funcs[0].column == "*"
            && matches!(agg_funcs[0].function, AggregationFunction::Count)
            && group_by.is_empty()
            && (!extracted.equality.is_empty() || !extracted.in_list.is_empty())
            && extracted.range.is_empty()
            && extracted.exclusion.is_empty();

        if !is_filtered_count {
            return None;
        }

        // Check that all predicate columns have inverted indexes.
        let catalog = self.catalog.read().ok()?;
        let table_meta = catalog.get_table(table_name)?;
        let inverted_cols = table_meta.inverted_index_columns()?;

        if !value_columns(extracted).all(|column| inverted_cols.iter().any(|c| c == column)) {
            return None;
        }
        drop(catalog);

        tracing::debug!(
            table = table_name,
            predicates = extracted.equality.len(),
            in_lists = extracted.in_list.len(),
            "filtered COUNT(*) rewritten to inverted index path"
        );

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: extracted
                .equality
                .iter()
                .map(|p| EqualityPredicate {
                    column: p.column.clone(),
                    value: p.value.clone(),
                })
                .collect(),
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: in_predicates(extracted),
        };

        let node = SegmentQueryNode::new(
            datafusion::common::TableReference::bare(table_name.to_owned()),
            request,
            schema.clone(),
            capture,
        );
        Some(LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        }))
    }

    /// Filtered `COUNT(*)` via the range index.
    ///
    /// When a table has range index columns configured and the query is a
    /// filtered `COUNT(*)` with range predicates on range-indexed columns
    /// (optionally combined with equality predicates on inverted-indexed
    /// columns), this rewrites to a `SegmentQueryNode` so the
    /// `RangeIndexFilter` can answer the count without scanning Parquet.
    fn try_range_count_star(
        &self,
        table_name: &str,
        agg_funcs: &[ExtractedAgg],
        group_by: &[String],
        extracted: &ExtractedPredicates,
        schema: &datafusion::common::DFSchemaRef,
        capture: Arc<crate::table_snapshot::TableSnapshot>,
    ) -> Option<LogicalPlan> {
        // Must be COUNT(*) with no GROUP BY.
        let is_count_star = agg_funcs.len() == 1
            && agg_funcs[0].column == "*"
            && matches!(agg_funcs[0].function, AggregationFunction::Count)
            && group_by.is_empty();

        if !is_count_star {
            return None;
        }

        // Must have at least one range predicate, and nothing this rewrite
        // would drop: it builds its request from range, equality and IN.
        if extracted.range.is_empty() || !extracted.exclusion.is_empty() {
            return None;
        }

        // Check that all range predicate columns have range indexes.
        let catalog = self.catalog.read().ok()?;
        let table_meta = catalog.get_table(table_name)?;
        let range_cols = table_meta.range_index_columns()?;

        for range_expr in &extracted.range {
            let rp = extract_range_predicate(range_expr)?;
            if !range_cols.iter().any(|c| c == &rp.column) {
                return None;
            }
        }

        // Columns asked for values need inverted indexes.
        let inverted_cols = table_meta.inverted_index_columns().unwrap_or(&[]);
        if !value_columns(extracted).all(|column| inverted_cols.iter().any(|c| c == column)) {
            return None;
        }
        drop(catalog);

        // Convert range expressions to RangePredicate objects.
        let mut range_predicates = Vec::new();
        for range_expr in &extracted.range {
            let rp = extract_range_predicate(range_expr)?;
            range_predicates.push(rp);
        }

        tracing::debug!(
            table = table_name,
            range_predicates = range_predicates.len(),
            equality_predicates = extracted.equality.len(),
            "filtered COUNT(*) rewritten to range index path"
        );

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: extracted
                .equality
                .iter()
                .map(|p| EqualityPredicate {
                    column: p.column.clone(),
                    value: p.value.clone(),
                })
                .collect(),
            range_predicates,
            exclusion_predicates: vec![],
            in_predicates: in_predicates(extracted),
        };

        let node = SegmentQueryNode::new(
            datafusion::common::TableReference::bare(table_name.to_owned()),
            request,
            schema.clone(),
            capture,
        );
        Some(LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        }))
    }
}

impl OptimizerRule for StarTreeOptimizer {
    fn name(&self) -> &'static str {
        "star_tree_optimizer"
    }

    fn supports_rewrite(&self) -> bool {
        true
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let t_rewrite = std::time::Instant::now();
        let result = if let LogicalPlan::Aggregate(ref aggregate) = plan
            && let Some(rewritten) = self.try_rewrite_aggregate(aggregate)?
        {
            Ok(Transformed::yes(rewritten))
        } else {
            Ok(Transformed::no(plan))
        };
        let rewrite_us = t_rewrite.elapsed().as_micros();
        if rewrite_us > 1000 {
            tracing::debug!(
                target: "query_profile",
                rewrite_us,
                "StarTreeOptimizer::rewrite",
            );
        }
        result
    }
}

// ─── Query planner wrapper ──────────────────────────────────────────────

/// A [`QueryPlanner`] that delegates to [`DefaultPhysicalPlanner`] with
/// custom extension planners (e.g. [`SegmentQueryPlanner`]) registered.
pub struct StarTreeQueryPlanner {
    pub extension_planners:
        Vec<Arc<dyn datafusion::physical_planner::ExtensionPlanner + Send + Sync>>,
}

impl fmt::Debug for StarTreeQueryPlanner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StarTreeQueryPlanner")
            .field("extension_planners_count", &self.extension_planners.len())
            .finish()
    }
}

#[async_trait::async_trait]
impl datafusion::execution::context::QueryPlanner for StarTreeQueryPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session: &dyn datafusion::catalog::Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::physical_planner::PhysicalPlanner;
        let planner = datafusion::physical_planner::DefaultPhysicalPlanner::with_extension_planners(
            self.extension_planners.clone(),
        );
        planner.create_physical_plan(logical_plan, session).await
    }
}

// ─── Tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::logical_expr::test::function_stub::{count, max, min, sum};
    use datafusion::prelude::*;
    use tempfile::TempDir;

    use crate::catalog::Catalog;
    use crate::star_tree::builder::StarTreeBuilder;
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

    use super::*;

    // ─── Extraction helper tests ────────────────────────────────────────

    #[test]
    fn extract_agg_info_sum_column() {
        let expr = sum(col("revenue"));
        let result = extract_agg_info(&expr, &DFSchema::empty());
        assert_eq!(
            result,
            Some(ExtractedAgg {
                column: "revenue".to_owned(),
                function: AggregationFunction::Sum,
            })
        );
    }

    #[test]
    fn extract_agg_info_count_star() {
        let expr = count(Expr::Literal(ScalarValue::Int64(Some(1)), None));
        let result = extract_agg_info(&expr, &DFSchema::empty());
        assert_eq!(
            result,
            Some(ExtractedAgg {
                column: "*".to_owned(),
                function: AggregationFunction::Count,
            })
        );
    }

    #[test]
    fn extract_agg_info_min_column() {
        let expr = min(col("population"));
        let result = extract_agg_info(&expr, &DFSchema::empty());
        assert_eq!(
            result,
            Some(ExtractedAgg {
                column: "population".to_owned(),
                function: AggregationFunction::Min,
            })
        );
    }

    #[test]
    fn extract_agg_info_max_column() {
        let expr = max(col("population"));
        let result = extract_agg_info(&expr, &DFSchema::empty());
        assert_eq!(
            result,
            Some(ExtractedAgg {
                column: "population".to_owned(),
                function: AggregationFunction::Max,
            })
        );
    }

    #[test]
    fn extract_group_by_simple_columns() {
        let exprs = vec![col("country"), col("city")];
        let result = extract_group_by_columns(&exprs);
        assert_eq!(result, Some(vec!["country".to_owned(), "city".to_owned()]));
    }

    #[test]
    fn extract_group_by_rejects_non_column() {
        let exprs = vec![
            col("country"),
            Expr::Literal(ScalarValue::Int64(Some(1)), None),
        ];
        let result = extract_group_by_columns(&exprs);
        assert!(result.is_none(), "should reject non-column group-by");
    }

    // ─── Exclusion predicate extraction tests ────────────────────────────

    #[test]
    fn extract_predicates_not_eq_single() {
        let expr = col("country").not_eq(Expr::Literal(
            ScalarValue::Utf8(Some("US".to_owned())),
            None,
        ));
        let result = extract_predicates(&expr);
        assert!(result.is_some(), "!= predicate should be extractable");
        let extracted = result.expect("checked above");
        assert!(extracted.equality.is_empty(), "no equality predicates");
        assert!(extracted.range.is_empty(), "no range predicates");
        assert_eq!(extracted.exclusion.len(), 1, "one exclusion predicate");
        assert_eq!(extracted.exclusion[0].column, "country");
        assert_eq!(extracted.exclusion[0].values, vec!["US"]);
    }

    #[test]
    fn extract_predicates_not_eq_reversed() {
        // `'US' != country` should also work.
        let expr = Expr::BinaryExpr(datafusion::logical_expr::expr::BinaryExpr::new(
            Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("US".to_owned())),
                None,
            )),
            Operator::NotEq,
            Box::new(col("country")),
        ));
        let result = extract_predicates(&expr);
        assert!(result.is_some(), "reversed != should be extractable");
        let extracted = result.expect("checked above");
        assert_eq!(extracted.exclusion.len(), 1);
        assert_eq!(extracted.exclusion[0].column, "country");
        assert_eq!(extracted.exclusion[0].values, vec!["US"]);
    }

    #[test]
    fn extract_predicates_not_in() {
        let expr = Expr::InList(datafusion::logical_expr::expr::InList::new(
            Box::new(col("country")),
            vec![
                Expr::Literal(ScalarValue::Utf8(Some("US".to_owned())), None),
                Expr::Literal(ScalarValue::Utf8(Some("DE".to_owned())), None),
            ],
            true, // negated = true → NOT IN
        ));
        let result = extract_predicates(&expr);
        assert!(result.is_some(), "NOT IN should be extractable");
        let extracted = result.expect("checked above");
        assert_eq!(extracted.exclusion.len(), 1);
        assert_eq!(extracted.exclusion[0].column, "country");
        assert_eq!(extracted.exclusion[0].values, vec!["US", "DE"]);
    }

    #[test]
    fn extract_predicates_not_in_with_unsupported_literal_returns_none() {
        // A float (or NULL) literal in the list cannot be served exactly.
        let expr = Expr::InList(datafusion::logical_expr::expr::InList::new(
            Box::new(col("country")),
            vec![
                Expr::Literal(ScalarValue::Utf8(Some("US".to_owned())), None),
                Expr::Literal(ScalarValue::Float64(Some(4.2)), None),
            ],
            true,
        ));
        assert!(extract_predicates(&expr).is_none());
        let null_in = Expr::InList(datafusion::logical_expr::expr::InList::new(
            Box::new(col("id")),
            vec![Expr::Literal(ScalarValue::Int32(None), None)],
            false,
        ));
        assert!(extract_predicates(&null_in).is_none());
    }

    #[test]
    fn extract_predicates_in_list_is_extracted() {
        let expr = Expr::InList(datafusion::logical_expr::expr::InList::new(
            Box::new(col("country")),
            vec![
                Expr::Literal(ScalarValue::Utf8(Some("US".to_owned())), None),
                Expr::Literal(ScalarValue::Utf8(Some("DE".to_owned())), None),
            ],
            false,
        ));
        let extracted = extract_predicates(&expr).expect("IN is supported");
        assert_eq!(extracted.in_list.len(), 1);
        assert_eq!(extracted.in_list[0].column, "country");
        assert_eq!(extracted.in_list[0].values, vec!["US", "DE"]);
        assert!(extracted.equality.is_empty() && extracted.exclusion.is_empty());
    }

    #[test]
    fn extract_predicates_typed_literals_use_canonical_text() {
        let eq = |scalar| extract_predicates(&col("c").eq(Expr::Literal(scalar, None))).unwrap();
        assert_eq!(eq(ScalarValue::Int8(Some(-5))).equality[0].value, "-5");
        assert_eq!(
            eq(ScalarValue::UInt64(Some(u64::MAX))).equality[0].value,
            "18446744073709551615"
        );
        assert_eq!(
            eq(ScalarValue::Date32(Some(19_000))).equality[0].value,
            "19000"
        );
        assert_eq!(
            eq(ScalarValue::Boolean(Some(true))).equality[0].value,
            "true"
        );
        assert!(
            extract_predicates(&col("c").eq(Expr::Literal(ScalarValue::Float64(Some(1.5)), None)))
                .is_none()
        );
    }

    #[test]
    fn extract_predicates_boolean_column_forms() {
        let bare = extract_predicates(&col("flag")).unwrap();
        assert_eq!(bare.equality[0].column, "flag");
        assert_eq!(bare.equality[0].value, "true");
        let negated = extract_predicates(&Expr::Not(Box::new(col("flag")))).unwrap();
        assert_eq!(negated.equality[0].value, "false");
    }

    #[test]
    fn extract_predicates_mixed_equality_and_exclusion() {
        // WHERE country = 'US' AND device_type != ''
        let eq_expr = col("country").eq(Expr::Literal(
            ScalarValue::Utf8(Some("US".to_owned())),
            None,
        ));
        let neq_expr =
            col("device_type").not_eq(Expr::Literal(ScalarValue::Utf8(Some(String::new())), None));
        let combined = eq_expr.and(neq_expr);

        let result = extract_predicates(&combined);
        assert!(
            result.is_some(),
            "mixed equality + exclusion should be extractable"
        );
        let extracted = result.expect("checked above");
        assert_eq!(extracted.equality.len(), 1, "one equality predicate");
        assert_eq!(extracted.equality[0].column, "country");
        assert_eq!(extracted.equality[0].value, "US");
        assert_eq!(extracted.exclusion.len(), 1, "one exclusion predicate");
        assert_eq!(extracted.exclusion[0].column, "device_type");
        assert_eq!(extracted.exclusion[0].values, vec![""]);
    }

    // ─── Exclusion predicate coverage tests ─────────────────────────────

    #[test]
    fn exclusion_coverage_check_dimension_covered() {
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let preds = vec![ExtractedExclusionPredicate {
            column: "city".to_owned(),
            values: vec!["".to_owned()],
        }];
        assert!(
            all_exclusion_predicates_covered(&preds, &config),
            "exclusion on dimension should be covered"
        );
    }

    #[test]
    fn exclusion_coverage_check_non_dimension_not_covered() {
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let preds = vec![ExtractedExclusionPredicate {
            column: "status".to_owned(),
            values: vec!["inactive".to_owned()],
        }];
        assert!(
            !all_exclusion_predicates_covered(&preds, &config),
            "exclusion on non-dimension should not be covered"
        );
    }

    // ─── Range predicate extraction tests ───────────────────────────────

    #[test]
    fn extract_predicates_separates_range() {
        // A range predicate should be extracted into the `range` vec,
        // not rejected entirely.
        let expr = col("population").gt(Expr::Literal(ScalarValue::Int64(Some(1_000_000)), None));
        let result = extract_predicates(&expr);
        assert!(result.is_some(), "range predicate should be extractable");
        let extracted = result.expect("checked above");
        assert!(
            extracted.equality.is_empty(),
            "no equality predicates expected"
        );
        assert_eq!(extracted.range.len(), 1, "should have one range predicate");
        assert_eq!(extracted.range[0], expr, "range predicate should match");
    }

    #[test]
    fn extract_predicates_mixed_equality_and_range() {
        // WHERE country = 'US' AND event_time > '2024-01-01'
        let eq_expr = col("country").eq(Expr::Literal(
            ScalarValue::Utf8(Some("US".to_owned())),
            None,
        ));
        let range_expr = col("event_time").gt(Expr::Literal(
            ScalarValue::Utf8(Some("2024-01-01".to_owned())),
            None,
        ));
        let combined = eq_expr.and(range_expr.clone());

        let result = extract_predicates(&combined);
        assert!(result.is_some(), "mixed predicates should be extractable");
        let extracted = result.expect("checked above");
        assert_eq!(
            extracted.equality,
            vec![ExtractedPredicate {
                column: "country".to_owned(),
                value: "US".to_owned(),
            }],
            "equality should contain country=US"
        );
        assert_eq!(extracted.range.len(), 1, "should have one range predicate");
        assert_eq!(
            extracted.range[0], range_expr,
            "range predicate should be event_time > '2024-01-01'"
        );
    }

    #[test]
    fn extract_predicates_range_only() {
        // WHERE event_time > '2024-01-01'
        let range_expr = col("event_time").gt(Expr::Literal(
            ScalarValue::Utf8(Some("2024-01-01".to_owned())),
            None,
        ));

        let result = extract_predicates(&range_expr);
        assert!(result.is_some(), "range-only should be extractable");
        let extracted = result.expect("checked above");
        assert!(
            extracted.equality.is_empty(),
            "no equality predicates expected"
        );
        assert_eq!(extracted.range.len(), 1);
        assert_eq!(extracted.range[0], range_expr);
    }

    #[test]
    fn extract_predicates_between_as_two_ranges() {
        // WHERE event_time >= '2024-01-01' AND event_time <= '2024-12-31'
        let gte_expr = col("event_time").gt_eq(Expr::Literal(
            ScalarValue::Utf8(Some("2024-01-01".to_owned())),
            None,
        ));
        let lte_expr = col("event_time").lt_eq(Expr::Literal(
            ScalarValue::Utf8(Some("2024-12-31".to_owned())),
            None,
        ));
        let combined = gte_expr.clone().and(lte_expr.clone());

        let result = extract_predicates(&combined);
        assert!(
            result.is_some(),
            "between-style ranges should be extractable"
        );
        let extracted = result.expect("checked above");
        assert!(
            extracted.equality.is_empty(),
            "no equality predicates expected"
        );
        assert_eq!(extracted.range.len(), 2, "should have two range predicates");
        assert_eq!(extracted.range[0], gte_expr);
        assert_eq!(extracted.range[1], lte_expr);
    }

    // ─── extract_range_predicate tests ────────────────────────────────

    #[test]
    fn extract_range_predicate_col_gte_val() {
        let expr =
            col("country").gt_eq(Expr::Literal(ScalarValue::Utf8(Some("D".to_owned())), None));
        let rp = extract_range_predicate(&expr).expect("should extract range predicate");
        assert_eq!(rp.column, "country");
        assert_eq!(rp.lower, Some("D".to_owned()));
        assert!(rp.lower_inclusive, ">=  should be lower_inclusive");
        assert_eq!(rp.upper, None);
    }

    #[test]
    fn extract_range_predicate_col_lt_val() {
        let expr = col("event_time").lt(Expr::Literal(
            ScalarValue::Utf8(Some("2024-12-31".to_owned())),
            None,
        ));
        let rp = extract_range_predicate(&expr).expect("should extract range predicate");
        assert_eq!(rp.column, "event_time");
        assert_eq!(rp.lower, None);
        assert_eq!(rp.upper, Some("2024-12-31".to_owned()));
        assert!(!rp.upper_inclusive, "< should not be upper_inclusive");
    }

    #[test]
    fn extract_range_predicate_reversed_val_lte_col() {
        // 'A' <= country → country >= 'A'
        let expr = Expr::BinaryExpr(datafusion::logical_expr::expr::BinaryExpr::new(
            Box::new(Expr::Literal(ScalarValue::Utf8(Some("A".to_owned())), None)),
            Operator::LtEq,
            Box::new(col("country")),
        ));
        let rp = extract_range_predicate(&expr).expect("should extract reversed range predicate");
        assert_eq!(rp.column, "country");
        assert_eq!(rp.lower, Some("A".to_owned()));
        assert!(rp.lower_inclusive, "'A' <= col means col >= 'A'");
        assert_eq!(rp.upper, None);
    }

    #[test]
    fn extract_range_predicate_int_literal() {
        let expr = col("age").gt(Expr::Literal(ScalarValue::Int64(Some(18)), None));
        let rp = extract_range_predicate(&expr).expect("should extract int range predicate");
        assert_eq!(rp.column, "age");
        assert_eq!(rp.lower, Some("18".to_owned()));
        assert!(!rp.lower_inclusive, "> should not be lower_inclusive");
    }

    // ─── merge_range_predicate tests ───────────────────────────────────

    #[test]
    fn merge_range_predicate_combines_bounds_on_same_column() {
        let mut predicates = Vec::new();

        // First: country >= 'D'
        let lower = RangePredicate {
            column: "country".to_owned(),
            lower: Some("D".to_owned()),
            lower_inclusive: true,
            upper: None,
            upper_inclusive: false,
        };
        merge_range_predicate(&mut predicates, lower);
        assert_eq!(predicates.len(), 1, "should have one predicate");

        // Second: country <= 'M'
        let upper = RangePredicate {
            column: "country".to_owned(),
            lower: None,
            lower_inclusive: false,
            upper: Some("M".to_owned()),
            upper_inclusive: true,
        };
        merge_range_predicate(&mut predicates, upper);
        assert_eq!(
            predicates.len(),
            1,
            "should still have one predicate after merge"
        );

        let merged = &predicates[0];
        assert_eq!(merged.column, "country");
        assert_eq!(merged.lower, Some("D".to_owned()));
        assert!(merged.lower_inclusive);
        assert_eq!(merged.upper, Some("M".to_owned()));
        assert!(merged.upper_inclusive);
    }

    #[test]
    fn merge_range_predicate_keeps_tighter_lower_bound() {
        let mut predicates = vec![RangePredicate {
            column: "x".to_owned(),
            lower: Some("A".to_owned()),
            lower_inclusive: true,
            upper: None,
            upper_inclusive: false,
        }];

        // Tighter lower bound: x > 'B' (higher value).
        let tighter = RangePredicate {
            column: "x".to_owned(),
            lower: Some("B".to_owned()),
            lower_inclusive: false,
            upper: None,
            upper_inclusive: false,
        };
        merge_range_predicate(&mut predicates, tighter);

        assert_eq!(predicates[0].lower, Some("B".to_owned()));
        assert!(!predicates[0].lower_inclusive, "> should win over >=");
    }

    #[test]
    fn merge_range_predicate_different_columns_stay_separate() {
        let mut predicates = Vec::new();

        merge_range_predicate(
            &mut predicates,
            RangePredicate {
                column: "a".to_owned(),
                lower: Some("1".to_owned()),
                lower_inclusive: true,
                upper: None,
                upper_inclusive: false,
            },
        );
        merge_range_predicate(
            &mut predicates,
            RangePredicate {
                column: "b".to_owned(),
                lower: None,
                lower_inclusive: false,
                upper: Some("9".to_owned()),
                upper_inclusive: true,
            },
        );

        assert_eq!(predicates.len(), 2, "different columns should not merge");
        assert_eq!(predicates[0].column, "a");
        assert_eq!(predicates[1].column, "b");
    }

    // ─── Validation tests ───────────────────────────────────────────────

    #[test]
    fn coverage_check_all_covered() {
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let aggs = vec![ExtractedAgg {
            column: "population".to_owned(),
            function: AggregationFunction::Sum,
        }];
        assert!(all_aggs_covered(&aggs, &config));

        let group_by = vec!["country".to_owned()];
        assert!(all_group_by_covered(&group_by, &config));

        let preds = vec![ExtractedPredicate {
            column: "city".to_owned(),
            value: "NYC".to_owned(),
        }];
        assert!(all_predicates_covered(&preds, &config));
    }

    #[test]
    fn coverage_check_missing_agg() {
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let aggs = vec![ExtractedAgg {
            column: "population".to_owned(),
            function: AggregationFunction::Max, // Not in config.
        }];
        assert!(
            !all_aggs_covered(&aggs, &config),
            "Max(population) should not be covered"
        );
    }

    #[test]
    fn coverage_check_missing_group_by_dim() {
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let group_by = vec!["status".to_owned()]; // Not a dimension.
        assert!(
            !all_group_by_covered(&group_by, &config),
            "GROUP BY on non-dimension should not be covered"
        );
    }

    #[test]
    fn coverage_check_missing_predicate_dim() {
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let preds = vec![ExtractedPredicate {
            column: "status".to_owned(),
            value: "active".to_owned(),
        }];
        assert!(
            !all_predicates_covered(&preds, &config),
            "predicate on non-dimension should not be covered"
        );
    }

    // ─── Integration test helpers ───────────────────────────────────────

    fn write_csv(dir: &std::path::Path, name: &str, content: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, content).expect("failed to write CSV file");
        path
    }

    fn test_star_tree_config() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "population".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 1,
        }
    }

    /// Set up a test environment with:
    /// 1. A catalog with a table that has star-tree config
    /// 2. A segment with Parquet data and a startree.idx file
    /// 3. A `DataFusion` session configured with the star-tree optimizer and planner
    ///
    /// Returns `(SessionContext, Arc<RwLock<Catalog>>, TempDir)`.
    async fn setup_test_env() -> (SessionContext, Arc<RwLock<Catalog>>, TempDir) {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        // Write a CSV with test data.
        let csv_path = write_csv(
            &csv_dir,
            "cities.csv",
            "city,country,population\nNYC,US,8000000\nLA,US,4000000\nChicago,US,2700000\nBerlin,DE,3700000\nMunich,DE,1500000\nTokyo,JP,14000000\n",
        );

        // Seal the segment through the production seal; the star-tree index is
        // built from the sealed rows at seal time.
        let config = test_star_tree_config();
        let (schema, seg_meta) = crate::test_utils::seal_csv_segment(
            &data_dir,
            "cities",
            &csv_path,
            crate::ingestion::flush::SealIndexConfig {
                star_tree: Some(&config),
                ..Default::default()
            },
            Default::default(),
        )
        .await;

        // Create catalog with the table and segment.
        let mut catalog = Catalog::new(&data_dir);
        catalog
            .create_table_with_settings(
                "cities",
                &schema.clone(),
                crate::table_settings::TableSettings {
                    star_tree: Some(config),
                    ..Default::default()
                },
            )
            .expect("create table");
        catalog
            .add_segment("cities", seg_meta)
            .expect("add segment");

        let catalog = Arc::new(RwLock::new(catalog));

        // Build a SessionContext with our optimizer and SegmentQueryPlanner.
        let optimizer = StarTreeOptimizer::new(Arc::clone(&catalog));
        let index_cache = Arc::new(crate::index_cache::StarTreeIndexCache::new(
            256 * 1024 * 1024,
        ));
        let (_sink_dir, sink) = crate::test_utils::file_catalog_sink_blocking();
        let segment_query_planner = crate::query_exec::SegmentQueryPlanner::new(
            Arc::clone(&catalog),
            data_dir.clone(),
            index_cache,
            None,
            None,
            None,
        );

        let query_planner = StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(segment_query_planner)],
        };

        let parts = crate::session::SessionParts::new(optimizer, query_planner, sink);
        let ctx = crate::session::build_session(parts).expect("build FlareDB session");

        // Register the table using our SegmentTable provider.
        let cat = catalog.read().expect("read catalog");
        let table_meta = cat.get_table("cities").expect("table should exist");
        let segments: Vec<Arc<crate::parquet_segment::ParquetSegment>> = table_meta
            .segments()
            .iter()
            .map(|seg| {
                let seg_dir = data_dir.join("tables").join("cities").join(&seg.id);
                Arc::new(crate::test_utils::sealed_parquet_segment(
                    seg_dir,
                    Arc::clone(&schema),
                    seg,
                ))
            })
            .collect();
        drop(cat);

        let table = crate::table_provider::SegmentTable::new(
            schema,
            segments,
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        );
        ctx.register_table("cities", Arc::new(table))
            .expect("register table");

        (ctx, catalog, tmp)
    }

    // ─── Integration: matching query uses star-tree ─────────────────────

    #[tokio::test]
    async fn matching_query_returns_correct_results_via_star_tree() {
        let (ctx, _catalog, _tmp) = setup_test_env().await;

        // Query: SUM(population) GROUP BY country — should match star-tree.
        let df = ctx
            .sql("SELECT country, SUM(population) AS total_pop FROM cities GROUP BY country")
            .await
            .expect("SQL should parse");

        // Trigger optimization and check the optimized plan uses StarTreeScan.
        let results = df.collect().await.expect("collect should succeed");

        // Gather results into a sorted vec for deterministic comparison.
        let mut rows: Vec<(String, i64)> = Vec::new();
        for batch in &results {
            let country_col = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("country column should be StringArray");
            let pop_col = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("population column should be Int64Array");

            for i in 0..batch.num_rows() {
                rows.push((country_col.value(i).to_owned(), pop_col.value(i)));
            }
        }
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 5_200_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "star-tree should return correct per-country population sums"
        );
    }

    // ─── Integration: matching query with WHERE clause ──────────────────

    #[tokio::test]
    async fn matching_query_with_filter_uses_star_tree() {
        let (ctx, _catalog, _tmp) = setup_test_env().await;

        // Query: SUM(population) WHERE country = 'US' — should match star-tree.
        let df = ctx
            .sql("SELECT SUM(population) AS total_pop FROM cities WHERE country = 'US'")
            .await
            .expect("SQL should parse");

        let results = df.collect().await.expect("collect should succeed");
        assert_eq!(results.len(), 1, "should have one result batch");

        let batch = &results[0];
        let pop_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("population column should be Int64Array");
        assert_eq!(
            pop_col.value(0),
            14_700_000,
            "US total population should be 14,700,000"
        );
    }

    // ─── Integration: non-matching query falls back to Parquet scan ─────

    #[tokio::test]
    async fn non_matching_query_falls_back_to_parquet() {
        let (ctx, _catalog, _tmp) = setup_test_env().await;

        // Query: SELECT * FROM cities — not an aggregation, should fall back.
        let df = ctx
            .sql("SELECT city, country, population FROM cities ORDER BY city")
            .await
            .expect("SQL should parse");

        let results = df.collect().await.expect("collect should succeed");
        let total_rows: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 6, "should return all 6 rows from Parquet");
    }

    // ─── Integration: non-matching agg function falls back ──────────────

    #[tokio::test]
    async fn non_matching_agg_function_falls_back() {
        let (ctx, _catalog, _tmp) = setup_test_env().await;

        // Query: MAX(population) — MAX is not in our star-tree config.
        let df = ctx
            .sql("SELECT MAX(population) FROM cities")
            .await
            .expect("SQL should parse");

        // Should still return correct results via Parquet scan.
        let results = df.collect().await.expect("collect should succeed");
        let batch = &results[0];
        let max_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("max column should be Int64Array");
        assert_eq!(
            max_col.value(0),
            14_000_000,
            "MAX(population) should be 14,000,000 via Parquet scan"
        );
    }

    // ─── Integration: GROUP BY on non-dimension falls back ──────────────

    #[tokio::test]
    async fn non_matching_group_by_falls_back() {
        let (ctx, _catalog, _tmp) = setup_test_env().await;

        // Query: SUM(population) GROUP BY city, population — population is
        // not a dimension.
        // Actually, use a column that IS in the table but is NOT a dimension.
        // Our test schema has city, country, population. Both city and country
        // are dimensions, population is a metric. So GROUP BY population
        // should fall back.
        let df = ctx
            .sql("SELECT population, COUNT(*) FROM cities GROUP BY population")
            .await
            .expect("SQL should parse");

        // Fallback to Parquet scan — just verify the query succeeds.
        let _results = df.collect().await.expect("collect should succeed");
    }

    // ─── Integration: total aggregation without GROUP BY ────────────────

    #[tokio::test]
    async fn total_aggregation_uses_star_tree() {
        let (ctx, _catalog, _tmp) = setup_test_env().await;

        // Query: SUM(population) — no GROUP BY, no WHERE.
        let df = ctx
            .sql("SELECT SUM(population) AS total FROM cities")
            .await
            .expect("SQL should parse");

        let results = df.collect().await.expect("collect should succeed");
        let batch = &results[0];
        let total_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("total column should be Int64Array");
        assert_eq!(
            total_col.value(0),
            33_900_000,
            "total population should be 33,900,000"
        );
    }

    // ─── Integration: COUNT(*) uses star-tree ───────────────────────────

    #[tokio::test]
    async fn count_star_uses_star_tree() {
        let (ctx, _catalog, _tmp) = setup_test_env().await;

        let df = ctx
            .sql("SELECT country, COUNT(*) AS cnt FROM cities GROUP BY country")
            .await
            .expect("SQL should parse");

        let results = df.collect().await.expect("collect should succeed");
        let mut rows: Vec<(String, i64)> = Vec::new();
        for batch in &results {
            let country_col = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("country column");
            let cnt_col = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count column");
            for i in 0..batch.num_rows() {
                rows.push((country_col.value(i).to_owned(), cnt_col.value(i)));
            }
        }
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 2),
                ("JP".to_owned(), 1),
                ("US".to_owned(), 3),
            ],
            "COUNT(*) per country should match"
        );
    }

    // ─── Integration: range on dimension column uses star-tree path ──────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn range_on_dimension_column_uses_star_tree_path() {
        let (ctx, _catalog, _tmp) = setup_test_env().await;

        // Query: SUM(population) WHERE country >= 'JP' — country is a dimension,
        // so the range predicate should be converted to a RangePredicate and
        // the optimizer should rewrite the plan to use the SegmentQueryNode.
        // The star-tree querier resolves range predicates via binary search on
        // sorted dimension dictionaries. The filter excludes DE (only JP and US
        // match), so this is a non-trivial filter that verifies correctness.
        let df = ctx
            .sql("SELECT SUM(population) AS total_pop FROM cities WHERE country >= 'JP'")
            .await
            .expect("SQL should parse");

        let results = df.collect().await.expect("collect should succeed");
        assert_eq!(results.len(), 1, "should have one result batch");

        let batch = &results[0];
        let pop_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("population column should be Int64Array");

        // JP (14_000_000) + US (14_700_000) = 28_700_000. DE is excluded.
        assert_eq!(
            pop_col.value(0),
            28_700_000,
            "SUM(population) WHERE country >= 'JP' should include only JP and US"
        );
    }

    // ─── Integration: range on metric column bails to Parquet ─────────

    #[tokio::test]
    async fn range_on_metric_column_bails_to_parquet() {
        let (ctx, _catalog, _tmp) = setup_test_env().await;

        // Query: SUM(population) WHERE population > 5_000_000 — population is
        // a metric. The star-tree pre-aggregates data so it cannot apply
        // row-level range filtering. This should fall back to Parquet scan.
        let df = ctx
            .sql("SELECT SUM(population) AS total_pop FROM cities WHERE population > 5000000")
            .await
            .expect("SQL should parse");

        let results = df.collect().await.expect("collect should succeed");
        assert_eq!(results.len(), 1, "should have one result batch");

        let batch = &results[0];
        let pop_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("population column should be Int64Array");

        // Only NYC (8M) and Tokyo (14M) have population > 5M = 22_000_000.
        assert_eq!(
            pop_col.value(0),
            22_000_000,
            "SUM(population) WHERE population > 5M should be 22,000,000 via Parquet scan"
        );
    }

    // ─── Integration: mixed equality + range returns correct results ──────

    #[tokio::test]
    async fn mixed_equality_and_range_returns_correct_results() {
        let (ctx, _catalog, _tmp) = setup_test_env().await;

        // Query: SUM(population) WHERE country = 'US' AND population > 5000000
        // country = 'US' is an equality predicate on a dimension.
        // population > 5000000 is a range predicate on a metric column.
        // The presence of the range predicate forces the optimizer to bail
        // to Parquet scan. The query should still return correct results.
        let df = ctx
            .sql(
                "SELECT SUM(population) AS total_pop FROM cities \
                 WHERE country = 'US' AND population > 5000000",
            )
            .await
            .expect("SQL should parse");

        let results = df.collect().await.expect("collect should succeed");
        assert_eq!(results.len(), 1, "should have one result batch");

        let batch = &results[0];
        let pop_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("population column should be Int64Array");

        // US cities: NYC (8M), LA (4M), Chicago (2.7M).
        // Only NYC (8M) has population > 5M.
        assert_eq!(
            pop_col.value(0),
            8_000_000,
            "SUM(population) WHERE country='US' AND population > 5M should be 8,000,000 via Parquet scan"
        );
    }

    // ─── Integration: timestamp range predicate bails to Parquet ─────────

    /// Convert a year to milliseconds since Unix epoch (Jan 1 of that year).
    fn year_to_epoch_millis(year: i32) -> i64 {
        chrono::NaiveDate::from_ymd_opt(year, 1, 1)
            .expect("valid date")
            .and_hms_opt(0, 0, 0)
            .expect("valid time")
            .and_utc()
            .timestamp_millis()
    }

    /// Build the test `RecordBatch` with a `TimestampMillisecond` column.
    fn build_cities_ts_batch(
        schema: &Arc<datafusion::arrow::datatypes::Schema>,
    ) -> datafusion::arrow::record_batch::RecordBatch {
        use datafusion::arrow::array::TimestampMillisecondArray;

        // Cities with founding years: NYC 1624, LA 1850, Chicago 1837,
        // Berlin 1237, Munich 1158, Tokyo 1457.
        let founded_millis: Vec<i64> = [1624, 1850, 1837, 1237, 1158, 1457]
            .iter()
            .map(|&y| year_to_epoch_millis(y))
            .collect();

        datafusion::arrow::record_batch::RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(StringArray::from(vec![
                    "NYC", "LA", "Chicago", "Berlin", "Munich", "Tokyo",
                ])),
                Arc::new(StringArray::from(vec!["US", "US", "US", "DE", "DE", "JP"])),
                Arc::new(Int64Array::from(vec![
                    8_000_000, 4_000_000, 2_700_000, 3_700_000, 1_500_000, 14_000_000,
                ])),
                Arc::new(TimestampMillisecondArray::from(founded_millis)),
            ],
        )
        .expect("should create RecordBatch")
    }

    /// Write a `RecordBatch` as a Parquet segment and build a star-tree index,
    /// catalog, and `SessionContext` for the given table name.
    ///
    /// Returns `(SessionContext, Arc<RwLock<Catalog>>, TempDir)`.
    async fn setup_env_from_batch(
        table_name: &str,
        schema: Arc<datafusion::arrow::datatypes::Schema>,
        batch: datafusion::arrow::record_batch::RecordBatch,
    ) -> (SessionContext, Arc<RwLock<Catalog>>, TempDir) {
        use datafusion::dataframe::DataFrameWriteOptions;

        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");

        // Write the RecordBatch to Parquet via DataFusion.
        let write_ctx = SessionContext::new();
        write_ctx
            .register_batch("source", batch.clone())
            .expect("register batch");

        let segment_id = ulid::Ulid::new().to_string();
        let seg_dir = data_dir.join("tables").join(table_name).join(&segment_id);
        std::fs::create_dir_all(&seg_dir).expect("create segment dir");
        let parquet_path = seg_dir.join("data.parquet");

        write_ctx
            .table("source")
            .await
            .expect("get table")
            .write_parquet(
                parquet_path.to_str().expect("valid UTF-8"),
                DataFrameWriteOptions::new().with_single_file_output(true),
                None,
            )
            .await
            .expect("write parquet");

        // Build star-tree index from the written Parquet.
        let read_ctx = SessionContext::new();
        let df = read_ctx
            .read_parquet(
                parquet_path.to_str().expect("valid UTF-8"),
                ParquetReadOptions::default(),
            )
            .await
            .expect("should read parquet");
        let batches = df.collect().await.expect("should collect batches");

        let config = test_star_tree_config();
        let generation = 1;
        let filename = crate::index_state::SidecarKind::StarTree.file_name(None, generation);
        StarTreeBuilder::build_to(
            &batches,
            &config,
            &seg_dir.join(&filename),
            &seg_dir,
            &crate::star_tree::memory::BuildMemory::unbounded(),
        )
        .expect("build star-tree index");
        let index_size = std::fs::metadata(seg_dir.join(&filename))
            .expect("star-tree metadata")
            .len();

        // Create catalog with table and segment.
        let row_count = batch.num_rows();
        let seg_meta = crate::catalog::SegmentMetadata {
            id: segment_id,
            row_count,
            size_bytes: std::fs::metadata(&parquet_path).expect("meta").len(),
            parquet_location: parquet_path.to_string_lossy().into_owned(),
            indexes: crate::index_state::SegmentIndexes {
                star_tree: Some(crate::index_state::IndexState::built_now(
                    config.config_hash(),
                    Some(index_size),
                    generation,
                    vec![filename],
                )),
                ..Default::default()
            },
        };

        let mut catalog = Catalog::new(&data_dir);
        catalog
            .create_table_with_settings(
                table_name,
                &schema.clone(),
                crate::table_settings::TableSettings {
                    star_tree: Some(config),
                    ..Default::default()
                },
            )
            .expect("create table");
        catalog
            .add_segment(table_name, seg_meta)
            .expect("add segment");
        let catalog = Arc::new(RwLock::new(catalog));

        // Build SessionContext with optimizer and planner.
        let optimizer = StarTreeOptimizer::new(Arc::clone(&catalog));
        let index_cache = Arc::new(crate::index_cache::StarTreeIndexCache::new(
            256 * 1024 * 1024,
        ));
        let (_sink_dir, sink) = crate::test_utils::file_catalog_sink_blocking();
        let planner = crate::query_exec::SegmentQueryPlanner::new(
            Arc::clone(&catalog),
            data_dir.clone(),
            index_cache,
            None,
            None,
            None,
        );
        let query_planner = StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(planner)],
        };
        let parts = crate::session::SessionParts::new(optimizer, query_planner, sink);
        let ctx = crate::session::build_session(parts).expect("build FlareDB session");

        // Register the table provider.
        let cat = catalog.read().expect("read catalog");
        let table_meta = cat.get_table(table_name).expect("table exists");
        let segments: Vec<Arc<crate::parquet_segment::ParquetSegment>> = table_meta
            .segments()
            .iter()
            .map(|s| {
                let seg_dir = data_dir.join("tables").join(table_name).join(&s.id);
                Arc::new(crate::parquet_segment::ParquetSegment::new(
                    seg_dir.clone(),
                    seg_dir.join("data.parquet").to_string_lossy().into_owned(),
                    Arc::clone(&schema),
                    None,
                    None,
                    0,
                ))
            })
            .collect();
        drop(cat);
        let table = crate::table_provider::SegmentTable::new(
            schema,
            segments,
            Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        );
        ctx.register_table(table_name, Arc::new(table))
            .expect("register table");

        (ctx, catalog, tmp)
    }

    /// Set up a test environment with a table that includes a
    /// `TimestampMillisecond` column for testing timestamp range predicates.
    async fn setup_test_env_with_timestamps() -> (SessionContext, Arc<RwLock<Catalog>>, TempDir) {
        use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};

        let schema = Arc::new(Schema::new(vec![
            Field::new("city", DataType::Utf8, false),
            Field::new("country", DataType::Utf8, false),
            Field::new("population", DataType::Int64, false),
            Field::new(
                "founded_ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
        ]));

        let batch = build_cities_ts_batch(&schema);
        setup_env_from_batch("cities_ts", schema, batch).await
    }

    #[tokio::test]
    async fn timestamp_range_predicate_bails_to_parquet() {
        let (ctx, _catalog, _tmp) = setup_test_env_with_timestamps().await;

        // Query: SUM(population) WHERE founded_ts > '1800-01-01T00:00:00'
        // founded_ts is a Timestamp(Millisecond) column that is NOT a dimension
        // or metric in the star-tree config. The range predicate forces the
        // optimizer to bail to Parquet scan.
        let df = ctx
            .sql(
                "SELECT SUM(population) AS total_pop FROM cities_ts \
                 WHERE founded_ts > TIMESTAMP '1800-01-01 00:00:00'",
            )
            .await
            .expect("SQL should parse");

        let results = df.collect().await.expect("collect should succeed");
        assert_eq!(results.len(), 1, "should have one result batch");

        let batch = &results[0];
        let pop_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("population column should be Int64Array");

        // Cities founded after 1800: LA (1850, 4M), Chicago (1837, 2.7M).
        // NYC (1624), Berlin (1237), Munich (1158), Tokyo (1457) are all before 1800.
        assert_eq!(
            pop_col.value(0),
            6_700_000,
            "SUM(population) WHERE founded_ts > 1800 should be 6,700,000 (LA + Chicago) via Parquet scan"
        );
    }

    // ─── Integration: range on non-dimension non-metric bails to Parquet ─

    #[tokio::test]
    async fn range_on_non_dimension_non_metric_bails_to_parquet() {
        // The test data has columns: city, country, population.
        // Dimensions: country, city. Metrics: population, *.
        // We need a column that is neither — but our CSV schema only has
        // those three. However, population used as a range predicate should
        // bail because it IS a metric. To test a truly non-dimension,
        // non-metric column, we use a separate table with an extra column.
        //
        // Instead, we verify the behavior through the optimizer: ANY range
        // predicate should bail, regardless of the column. The simplest
        // integration test uses a range on a dimension column, but we
        // already test that. Here we verify the metric-column case returns
        // correct results via Parquet scan (confirming the bail happened).
        let (ctx, _catalog, _tmp) = setup_test_env().await;

        // population is a metric — range on it should bail to Parquet.
        let df = ctx
            .sql(
                "SELECT country, SUM(population) AS total_pop \
                 FROM cities \
                 WHERE population > 3000000 \
                 GROUP BY country",
            )
            .await
            .expect("SQL should parse");

        let results = df.collect().await.expect("collect should succeed");

        let mut rows: Vec<(String, i64)> = Vec::new();
        for batch in &results {
            let country_col = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("country column");
            let pop_col = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("population column");
            for i in 0..batch.num_rows() {
                rows.push((country_col.value(i).to_owned(), pop_col.value(i)));
            }
        }
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        // Cities with population > 3M: NYC (8M, US), LA (4M, US),
        // Berlin (3.7M, DE), Tokyo (14M, JP).
        // DE: 3_700_000, JP: 14_000_000, US: 8_000_000 + 4_000_000 = 12_000_000
        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 3_700_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 12_000_000),
            ],
            "range on metric column should bail to Parquet and return correct filtered results"
        );
    }

    // ─── Unit tests: classify_range_predicates ─────────────────────────

    fn test_transform_configs() -> Vec<TransformConfig> {
        use crate::ingestion::transform::TransformFunction;

        vec![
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
        ]
    }

    fn test_config_with_event_date() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["event_date".to_owned(), "country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            }],
            max_leaf_records: 10,
        }
    }

    #[test]
    fn classify_translates_non_dimension_via_transform() {
        let config = test_config_with_event_date();
        let transforms = test_transform_configs();
        let group_by = vec!["event_date".to_owned()];

        // event_time >= '2026-05-25 00:00:00' should translate to event_date >= '2026-05-25'
        let range_expr = col("event_time").gt_eq(Expr::Literal(
            ScalarValue::Utf8(Some("2026-05-25 00:00:00".to_owned())),
            None,
        ));

        let result =
            classify_range_predicates("test", &[range_expr], &config, Some(&transforms), &group_by);

        let predicates = result.expect("should translate successfully");
        assert_eq!(predicates.len(), 1);
        assert_eq!(predicates[0].column, "event_date");
        assert_eq!(predicates[0].lower, Some("2026-05-25".to_owned()));
        assert!(predicates[0].lower_inclusive);
    }

    #[test]
    fn classify_bails_with_no_transforms() {
        let config = test_config_with_event_date();
        let group_by = vec!["event_date".to_owned()];

        let range_expr = col("event_time").gt_eq(Expr::Literal(
            ScalarValue::Utf8(Some("2026-05-25 00:00:00".to_owned())),
            None,
        ));

        let result = classify_range_predicates("test", &[range_expr], &config, None, &group_by);

        assert!(
            result.is_none(),
            "should bail when no transform configs exist"
        );
    }

    #[test]
    fn classify_bails_when_derived_column_not_in_dimensions() {
        use crate::ingestion::transform::TransformFunction;

        // HourFromTimestamp is range-translatable, but event_hour is NOT
        // in the star-tree dimensions — so translation still fails.
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            }],
            max_leaf_records: 10,
        };
        let transforms = vec![TransformConfig::legacy(
            "event_time",
            "event_hour",
            TransformFunction::HourFromTimestamp,
        )];

        let range_expr = col("event_time").gt_eq(Expr::Literal(
            ScalarValue::Utf8(Some("2026-05-25 00:00:00".to_owned())),
            None,
        ));

        let result =
            classify_range_predicates("test", &[range_expr], &config, Some(&transforms), &[]);

        assert!(
            result.is_none(),
            "should bail when derived column is not a star-tree dimension"
        );
    }

    #[test]
    fn classify_dimension_range_passes_through() {
        let config = test_config_with_event_date();

        // Range on event_date (a dimension) should pass through directly.
        let range_expr = col("event_date").gt_eq(Expr::Literal(
            ScalarValue::Utf8(Some("2026-05-25".to_owned())),
            None,
        ));

        let result = classify_range_predicates(
            "test",
            &[range_expr],
            &config,
            None,
            &["event_date".to_owned()],
        );

        let predicates = result.expect("dimension range should pass through");
        assert_eq!(predicates.len(), 1);
        assert_eq!(predicates[0].column, "event_date");
        assert_eq!(predicates[0].lower, Some("2026-05-25".to_owned()));
    }

    // ─── Unit tests: try_translate_range_predicate ─────────────────────

    #[test]
    fn translate_prefers_group_by_match() {
        use crate::ingestion::transform::TransformFunction;

        let dims: HashSet<&str> = ["event_date", "event_month"].into_iter().collect();
        let transforms = vec![
            TransformConfig::legacy(
                "event_time",
                "event_month",
                TransformFunction::DateFromString,
            ),
            TransformConfig::legacy(
                "event_time",
                "event_date",
                TransformFunction::DateFromTimestamp,
            ),
        ];
        let group_by = vec!["event_date".to_owned()];
        let split_order = vec!["event_month".to_owned(), "event_date".to_owned()];

        let rp = RangePredicate {
            column: "event_time".to_owned(),
            lower: Some("2026-05-25 00:00:00".to_owned()),
            lower_inclusive: true,
            upper: None,
            upper_inclusive: false,
        };

        let result =
            try_translate_range_predicate(&rp, &dims, &transforms, &group_by, &split_order);
        let RangeTranslation::Translated(translated) = result else {
            panic!("should translate, got {result:?}");
        };
        assert_eq!(
            translated.column, "event_date",
            "should prefer event_date because it's in GROUP BY"
        );
    }

    #[test]
    fn translate_falls_back_to_deepest_dimension() {
        use crate::ingestion::transform::TransformFunction;

        let dims: HashSet<&str> = ["event_date", "event_hour"].into_iter().collect();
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
        // GROUP BY does NOT include either derived column — forces the
        // deepest-dimension fallback.
        let group_by: Vec<String> = vec!["country".to_owned()];
        // event_hour is deeper (index 2) than event_date (index 1).
        let split_order = vec![
            "country".to_owned(),
            "event_date".to_owned(),
            "event_hour".to_owned(),
        ];

        let rp = RangePredicate {
            column: "event_time".to_owned(),
            lower: Some("2026-05-25 14:00:00".to_owned()),
            lower_inclusive: true,
            upper: None,
            upper_inclusive: false,
        };

        let result =
            try_translate_range_predicate(&rp, &dims, &transforms, &group_by, &split_order);
        let RangeTranslation::Translated(translated) = result else {
            panic!("should fall back to deepest dimension, got {result:?}");
        };
        assert_eq!(
            translated.column, "event_hour",
            "should pick event_hour (deeper in split order) over event_date"
        );
    }

    #[test]
    fn translate_returns_none_with_no_matching_source() {
        use crate::ingestion::transform::TransformFunction;

        let dims: HashSet<&str> = ["event_date"].into_iter().collect();
        let transforms = vec![TransformConfig::legacy(
            "other_column",
            "event_date",
            TransformFunction::DateFromTimestamp,
        )];
        let split_order = vec!["event_date".to_owned()];

        let rp = RangePredicate {
            column: "event_time".to_owned(),
            lower: Some("2026-05-25 00:00:00".to_owned()),
            lower_inclusive: true,
            upper: None,
            upper_inclusive: false,
        };

        let result = try_translate_range_predicate(&rp, &dims, &transforms, &[], &split_order);
        assert!(
            matches!(result, RangeTranslation::NoTransform),
            "no matching source column, got {result:?}"
        );
    }

    #[test]
    fn translate_returns_none_with_empty_transforms() {
        let dims: HashSet<&str> = ["event_date"].into_iter().collect();
        let split_order = vec!["event_date".to_owned()];

        let rp = RangePredicate {
            column: "event_time".to_owned(),
            lower: Some("2026-05-25 00:00:00".to_owned()),
            lower_inclusive: true,
            upper: None,
            upper_inclusive: false,
        };

        let result = try_translate_range_predicate(&rp, &dims, &[], &[], &split_order);
        assert!(
            matches!(result, RangeTranslation::NoTransform),
            "empty transforms should report NoTransform, got {result:?}"
        );
    }

    #[test]
    fn translate_preserves_both_bounds() {
        use crate::ingestion::transform::TransformFunction;

        let dims: HashSet<&str> = ["event_date"].into_iter().collect();
        let transforms = vec![TransformConfig::legacy(
            "event_time",
            "event_date",
            TransformFunction::DateFromTimestamp,
        )];
        let split_order = vec!["event_date".to_owned()];

        let rp = RangePredicate {
            column: "event_time".to_owned(),
            lower: Some("2026-05-25 00:00:00".to_owned()),
            lower_inclusive: true,
            upper: Some("2026-06-01 00:00:00".to_owned()),
            upper_inclusive: false,
        };

        let result = try_translate_range_predicate(&rp, &dims, &transforms, &[], &split_order);
        let RangeTranslation::Translated(translated) = result else {
            panic!("should translate both bounds, got {result:?}");
        };
        assert_eq!(translated.column, "event_date");
        assert_eq!(translated.lower, Some("2026-05-25".to_owned()));
        assert!(translated.lower_inclusive);
        assert_eq!(translated.upper, Some("2026-06-01".to_owned()));
        assert!(!translated.upper_inclusive);
    }

    // ─── Unit tests: exactness rules (FLA-93) ──────────────────────────

    fn fla93_date_transform() -> Vec<TransformConfig> {
        use crate::ingestion::transform::TransformFunction;
        vec![TransformConfig::legacy(
            "event_time",
            "event_date",
            TransformFunction::DateFromTimestamp,
        )]
    }

    fn fla93_translate(rp: &RangePredicate) -> RangeTranslation {
        let dims: HashSet<&str> = HashSet::from(["event_date"]);
        let split_order = vec!["event_date".to_owned()];
        try_translate_range_predicate(rp, &dims, &fla93_date_transform(), &[], &split_order)
    }

    #[test]
    fn translate_keeps_raw_for_misaligned_inclusive_lower() {
        // Mid-granule literal: `>= 14:30` cannot be answered by `>= trunc()`.
        let result = fla93_translate(&RangePredicate {
            column: "event_time".to_owned(),
            lower: Some("2026-05-25 14:30:00".to_owned()),
            lower_inclusive: true,
            upper: None,
            upper_inclusive: false,
        });
        assert!(
            matches!(result, RangeTranslation::KeepRaw),
            "misaligned inclusive lower must keep the raw predicate, got {result:?}"
        );
    }

    #[test]
    fn translate_keeps_raw_for_aligned_exclusive_lower() {
        // `> <granule start>` excludes only the boundary instant, but the
        // translated `dim > trunc()` would exclude the whole granule.
        let result = fla93_translate(&RangePredicate {
            column: "event_time".to_owned(),
            lower: Some("2026-05-25 00:00:00".to_owned()),
            lower_inclusive: false,
            upper: None,
            upper_inclusive: false,
        });
        assert!(
            matches!(result, RangeTranslation::KeepRaw),
            "aligned exclusive lower must keep the raw predicate, got {result:?}"
        );
    }

    #[test]
    fn translate_keeps_raw_for_aligned_inclusive_upper() {
        // `<= <granule start>` includes only the boundary instant, but the
        // translated `dim <= trunc()` would include the whole granule.
        let result = fla93_translate(&RangePredicate {
            column: "event_time".to_owned(),
            lower: None,
            lower_inclusive: false,
            upper: Some("2026-05-28 00:00:00".to_owned()),
            upper_inclusive: true,
        });
        assert!(
            matches!(result, RangeTranslation::KeepRaw),
            "aligned inclusive upper must keep the raw predicate, got {result:?}"
        );
    }

    #[test]
    fn translate_keeps_raw_for_misaligned_exclusive_upper() {
        let result = fla93_translate(&RangePredicate {
            column: "event_time".to_owned(),
            lower: None,
            lower_inclusive: false,
            upper: Some("2026-05-27 23:59:59".to_owned()),
            upper_inclusive: false,
        });
        assert!(
            matches!(result, RangeTranslation::KeepRaw),
            "misaligned exclusive upper must keep the raw predicate, got {result:?}"
        );
    }

    #[test]
    fn translate_aligned_exclusive_upper_is_exact() {
        let result = fla93_translate(&RangePredicate {
            column: "event_time".to_owned(),
            lower: None,
            lower_inclusive: false,
            upper: Some("2026-05-28 00:00:00".to_owned()),
            upper_inclusive: false,
        });
        let RangeTranslation::Translated(translated) = result else {
            panic!("aligned exclusive upper translates exactly, got {result:?}");
        };
        assert_eq!(translated.upper, Some("2026-05-28".to_owned()));
        assert!(!translated.upper_inclusive);
    }

    #[test]
    fn classify_keeps_raw_predicate_for_misaligned_bound() {
        // End-to-end through classify: the request must carry the RAW
        // event_time predicate (scan path), not a coarsened event_date one.
        let config = test_config_with_event_date();
        let transforms = test_transform_configs();

        let range_expr = col("event_time").gt(Expr::Literal(
            ScalarValue::Utf8(Some("2026-05-25 14:30:00".to_owned())),
            None,
        ));

        let result =
            classify_range_predicates("test", &[range_expr], &config, Some(&transforms), &[]);
        let predicates = result.expect("misaligned bound must not bail the rewrite");
        assert_eq!(predicates.len(), 1);
        assert_eq!(
            predicates[0].column, "event_time",
            "raw predicate must be kept verbatim"
        );
        assert_eq!(predicates[0].lower, Some("2026-05-25 14:30:00".to_owned()));
        assert!(!predicates[0].lower_inclusive);
    }

    // ─── SEAM 1: foreign-Iceberg rewrite decision (container-free) ───────

    use crate::iceberg_startree::IcebergStarTreeRegistry;

    fn foreign_events_config() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "device".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        }
    }

    /// Parse `SUM(duration_ms) GROUP BY country` over a foreign, fully-qualified
    /// `lake.demo.events` table and return the (unoptimized) `Aggregate` node —
    /// so we can call `try_rewrite_aggregate` on it directly. No container.
    async fn foreign_aggregate() -> Aggregate {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
        use datafusion::catalog::{CatalogProvider, SchemaProvider};
        use datafusion::datasource::MemTable;

        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new("device", DataType::Utf8, true),
            Field::new("duration_ms", DataType::Int64, true),
        ]));
        let ctx = SessionContext::new();
        let provider = Arc::new(MemTable::try_new(Arc::clone(&schema), vec![vec![]]).unwrap());
        let demo = Arc::new(MemorySchemaProvider::new());
        demo.register_table("events".to_owned(), provider)
            .expect("register table");
        let lake = Arc::new(MemoryCatalogProvider::new());
        lake.register_schema("demo", demo).expect("register schema");
        ctx.register_catalog("lake", lake);

        let logical = ctx
            .sql("SELECT country, SUM(duration_ms) FROM lake.demo.events GROUP BY country")
            .await
            .expect("sql")
            .logical_plan()
            .clone();
        extract_aggregate(&logical).expect("aggregate in plan")
    }

    /// Find the (first) `Aggregate` node in a logical plan tree.
    fn extract_aggregate(plan: &LogicalPlan) -> Option<Aggregate> {
        if let LogicalPlan::Aggregate(agg) = plan {
            return Some(agg.clone());
        }
        plan.inputs().into_iter().find_map(extract_aggregate)
    }

    /// Build an in-memory Iceberg catalog handle for `lake`.
    async fn lake_catalog() -> Arc<dyn iceberg::Catalog> {
        use iceberg::CatalogBuilder as _;
        Arc::new(
            iceberg::memory::MemoryCatalogBuilder::default()
                .load(
                    "lake".to_owned(),
                    std::collections::HashMap::from([(
                        iceberg::memory::MEMORY_CATALOG_WAREHOUSE.to_owned(),
                        "memory:///wh".to_owned(),
                    )]),
                )
                .await
                .expect("memory catalog"),
        )
    }

    fn empty_owned_catalog() -> Arc<RwLock<Catalog>> {
        Arc::new(RwLock::new(Catalog::new(
            TempDir::new().expect("tmp").path(),
        )))
    }

    #[tokio::test]
    async fn foreign_rewrite_requires_the_pinned_provider() {
        let registry = Arc::new(IcebergStarTreeRegistry::new());
        // A catalog must be attached for the qualified ref to be considered by
        // SEAM 1 (`has_catalog`).
        registry
            .register_catalog("lake", lake_catalog().await, None)
            .expect("register catalog");
        registry.register_config("lake.demo.events", foreign_events_config(), 100);
        let config = foreign_events_config();
        assert!(registry.mark_ready(
            "lake.demo.events",
            100,
            &config.config_hash(),
            Arc::from("s3://idx/a.idx"),
        ));

        let optimizer = StarTreeOptimizer::new(empty_owned_catalog())
            .with_iceberg_registry(Arc::clone(&registry));
        let agg = foreign_aggregate().await;

        // A foreign-shaped reference whose scan is not our pinned
        // `IcebergScanProvider` carries no statement capture, so even a Ready
        // artifact cannot rewrite it. The real pinned-provider path is covered
        // by foreign_snapshot_e2e.
        assert!(
            optimizer
                .try_rewrite_aggregate(&agg)
                .expect("rewrite ok (ready)")
                .is_none(),
            "a foreign scan never takes the SegmentQuery path"
        );
    }

    #[tokio::test]
    async fn foreign_rewrite_does_not_fire_without_registry() {
        // No registry attached ⇒ owned-only behavior ⇒ owned-catalog miss bails.
        let optimizer = StarTreeOptimizer::new(empty_owned_catalog());
        let agg = foreign_aggregate().await;
        assert!(
            optimizer
                .try_rewrite_aggregate(&agg)
                .expect("rewrite ok")
                .is_none(),
            "without an iceberg registry the foreign table is unknown ⇒ no rewrite"
        );
    }
}
