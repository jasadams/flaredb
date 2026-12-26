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
use datafusion_physical_expr::expressions::{BinaryExpr, Column, InListExpr, Literal};
use datafusion_physical_expr::{PhysicalExpr, split_conjunction};

/// The columns of which no NaN, of either sign, passes all of `filters`: their
/// AND terms bound them above and below, or name their values. NaN sorts above
/// every number and -NaN below, so `c < 1` rejects only the first.
pub(crate) fn nan_free_columns<'a>(
    filters: impl IntoIterator<Item = &'a Arc<dyn PhysicalExpr>>,
) -> HashSet<String> {
    let (mut no_positive, mut no_negative) = (HashSet::new(), HashSet::new());
    for term in filters.into_iter().flat_map(split_conjunction) {
        if let Some((name, positive, negative)) = rejected_nans(term) {
            no_positive.extend(positive.then(|| name.to_owned()));
            no_negative.extend(negative.then(|| name.to_owned()));
        }
    }
    &no_positive & &no_negative
}

/// The column `term` compares with numbers, and whether it rejects a NaN and a
/// -NaN. An OR counts when every branch rejects both, as the equalities a short
/// `IN` list is rewritten to do.
fn rejected_nans(term: &Arc<dyn PhysicalExpr>) -> Option<(&str, bool, bool)> {
    if let Some(list) = term.downcast_ref::<InListExpr>() {
        let numbers = !list.negated() && list.list().iter().all(is_number);
        return Some((column_name(list.expr())?, numbers, numbers));
    }
    let binary = term.downcast_ref::<BinaryExpr>()?;
    let (left, right, op) = (binary.left(), binary.right(), *binary.op());
    if op == Operator::Or {
        let (left, right) = (rejected_nans(left)?, rejected_nans(right)?);
        return (left == right && left.1 && left.2).then_some(left);
    }
    let (column, op) = match (is_number(left), is_number(right)) {
        (false, true) => (left, op),
        (true, false) => (right, op.swap()?),
        _ => return None,
    };
    let below = matches!(op, Operator::Eq | Operator::Lt | Operator::LtEq);
    let above = matches!(op, Operator::Eq | Operator::Gt | Operator::GtEq);
    Some((column_name(column)?, below, above))
}

fn column_name(expr: &Arc<dyn PhysicalExpr>) -> Option<&str> {
    expr.downcast_ref::<Column>().map(Column::name)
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
/// are returned as they are. `nan_counts` is read only for the rest and holds one entry per container, NULL when the count is not recorded.
/// `None` if the counts cannot be read.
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
