use datafusion::arrow::record_batch::RecordBatch;

use crate::star_tree::config::AggregationFunction;

// ─── Public types ────────────────────────────────────────────────────────

/// Which aggregation function to apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AggFunction {
    Sum,
    Count,
    Min,
    Max,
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

/// A pushed-down aggregation request.
#[derive(Debug, Clone)]
pub struct AggregationRequest {
    pub group_by: Vec<String>,
    pub aggregates: Vec<AggregateExpr>,
    pub predicates: Vec<EqualityPredicate>,
}

// ─── Segment trait ───────────────────────────────────────────────────────

/// A queryable segment — the segment decides how to answer a query.
pub trait Segment: Send + Sync {
    /// Answer an aggregation query using the best available strategy.
    /// Returns a pre-aggregated `RecordBatch` (GROUP BY keys + metric values).
    fn query(&self, request: &AggregationRequest) -> anyhow::Result<RecordBatch>;

    /// Whether this segment can fully answer the request from its index.
    fn can_use_index(&self, request: &AggregationRequest) -> bool;
}

// ─── Conversions ─────────────────────────────────────────────────────────

impl From<AggFunction> for AggregationFunction {
    fn from(value: AggFunction) -> Self {
        match value {
            AggFunction::Sum => Self::Sum,
            AggFunction::Count => Self::Count,
            AggFunction::Min => Self::Min,
            AggFunction::Max => Self::Max,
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
        }
    }
}

// ─── Tests ───────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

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
        };

        assert_eq!(request.group_by.len(), 2, "should have two group-by columns");
        assert_eq!(
            request.group_by[0], "country",
            "first group-by should be country"
        );
        assert_eq!(request.group_by[1], "city", "second group-by should be city");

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
}
