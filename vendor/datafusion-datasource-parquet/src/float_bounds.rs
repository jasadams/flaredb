// SPDX-License-Identifier: Apache-2.0

//! FlareDB patch (FLA-276): when a float column's min and max may be used to
//! skip data.
//!
//! Parquet bounds leave NaN out, and a NaN of either sign may be present unless
//! the container's NaN count is zero (the spec: a reader without the count MUST
//! assume there are NaNs). Such a container gets no bounds, so no predicate
//! skips it by them (apache/datafusion#15812; upstream draft #27290), unless the
//! filter as a whole lets no NaN of the column through: then the bounds cover
//! every row that can pass.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray, UInt64Array};
use arrow::compute::nullif;
use datafusion_common::ScalarValue;
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{BinaryExpr, CastExpr, Column, InListExpr, Literal};

/// The columns of which no NaN, of either sign, passes all of `filters`. NaN
/// sorts above every number and -NaN below, so `c < 1` rejects only the first.
pub(crate) fn nan_free_columns<'a>(
    filters: impl IntoIterator<Item = &'a Arc<dyn PhysicalExpr>>,
) -> HashSet<String> {
    let rejected: HashSet<Rejected> = filters.into_iter().flat_map(rejected_nans).collect();
    rejected
        .iter()
        .filter(|(name, negative)| !negative && rejected.contains(&(*name, true)))
        .map(|(name, _)| (*name).to_owned())
        .collect()
}

/// A column, and the sign of a NaN of it (`true` for -NaN) that passes no row.
type Rejected<'a> = (&'a str, bool);

/// What no row passing `expr` can hold. An AND rejects what either side does,
/// an OR what both do, and an expression not understood here nothing.
fn rejected_nans(expr: &Arc<dyn PhysicalExpr>) -> HashSet<Rejected<'_>> {
    if let Some(list) = expr.downcast_ref::<InListExpr>() {
        return match column_name(list.expr()) {
            Some(name) if !list.negated() && list.list().iter().all(is_number) => {
                HashSet::from([(name, false), (name, true)])
            }
            _ => HashSet::new(),
        };
    }
    let Some(binary) = expr.downcast_ref::<BinaryExpr>() else {
        return HashSet::new();
    };
    let (left, right, op) = (binary.left(), binary.right(), *binary.op());
    match op {
        Operator::And => &rejected_nans(left) | &rejected_nans(right),
        Operator::Or => &rejected_nans(left) & &rejected_nans(right),
        _ => {
            let (column, op) = match (is_number(left), is_number(right)) {
                (false, true) => (left, Some(op)),
                (true, false) => (right, op.swap()),
                _ => return HashSet::new(),
            };
            let (Some(name), Some(op)) = (column_name(column), op) else {
                return HashSet::new();
            };
            let positive = matches!(op, Operator::Eq | Operator::Lt | Operator::LtEq);
            let negative = matches!(op, Operator::Eq | Operator::Gt | Operator::GtEq);
            [positive.then_some((name, false)), negative.then_some((name, true))]
                .into_iter()
                .flatten()
                .collect()
        }
    }
}

/// The column `expr` is, or casts to float types: the planner compares a REAL
/// column with a decimal literal as DOUBLE, and a file that records field ids
/// (as saved files do) has its columns cast to the table's fields.
fn column_name(expr: &Arc<dyn PhysicalExpr>) -> Option<&str> {
    match expr.downcast_ref::<CastExpr>() {
        Some(cast) if cast.cast_type().is_floating() => column_name(cast.expr()),
        _ => expr.downcast_ref::<Column>().map(Column::name),
    }
}

/// A float literal that is neither NULL nor NaN.
fn is_number(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.downcast_ref::<Literal>()
        .is_some_and(|literal| match literal.value() {
            ScalarValue::Float16(Some(v)) => !v.is_nan(),
            ScalarValue::Float32(Some(v)) => !v.is_nan(),
            ScalarValue::Float64(Some(v)) => !v.is_nan(),
            _ => false,
        })
}

/// `values` (one min or max per container) as far as it may be trusted. Arrays
/// of other types, and of a column the filter lets no NaN through (`nan_free`),
/// are returned as they are. `nan_counts` is read only for the rest and holds
/// one entry per container, NULL when the count is not recorded. `None` if the
/// counts cannot be read.
pub(crate) fn usable_bounds(
    values: ArrayRef,
    nan_free: bool,
    nan_counts: impl FnOnce() -> Option<UInt64Array>,
) -> Option<ArrayRef> {
    if nan_free || !values.data_type().is_floating() {
        return Some(values);
    }
    let may_hold_nan: BooleanArray = nan_counts()?
        .iter()
        .map(|count| Some(count != Some(0)))
        .collect();
    nullif(values.as_ref(), &may_hold_nan).ok()
}
