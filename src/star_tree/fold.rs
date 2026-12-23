//! The one step every SUM, MIN, MAX and COUNT of the star-tree path is made of:
//! the first aggregation, star nodes, aggregated documents, the querier and the
//! merge across segments.
//!
//! An aggregate that has seen no non-NULL value is `None`. Floats are ordered by
//! IEEE 754 total order (as Arrow compares them), so MIN and MAX of NaN and of signed zeros do not
//! depend on the order rows arrive in.

use datafusion::arrow::array::ArrowNativeTypeOp;

use super::config::AggregationFunction;

/// Fold `value` into `state`. A NULL changes nothing. `COUNT` folds counts
/// already taken, so it adds them, as `SUM` does.
pub fn fold<T: ArrowNativeTypeOp>(
    state: &mut Option<T>,
    value: Option<T>,
    function: AggregationFunction,
) {
    let Some(value) = value else {
        return;
    };
    *state = Some(match (function, *state) {
        (AggregationFunction::Min, Some(current)) => {
            if value.is_lt(current) {
                value
            } else {
                current
            }
        }
        (AggregationFunction::Max, Some(current)) => {
            if current.is_lt(value) {
                value
            } else {
                current
            }
        }
        (AggregationFunction::Min | AggregationFunction::Max, None) => value,
        // A SUM starts at zero, so a lone -0.0 sums to 0.0, as a scan's does.
        (_, current) => current.unwrap_or(T::ZERO).add_wrapping(value),
    });
}
