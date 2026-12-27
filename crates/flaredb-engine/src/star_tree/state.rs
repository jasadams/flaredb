//! What a star-tree stores for each configured aggregate: `DataFusion`'s own
//! partial-aggregate state, one column per state field, in the types its input
//! coercion gives them.
//!
//! The build fills these columns with `DataFusion`'s accumulators, a star-tree
//! answer hands them to `DataFusion`'s final aggregate beside the partial
//! aggregate of the scanned segments, and that aggregate finishes both.

use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{FieldRef, Schema, SchemaRef};
use datafusion::functions_aggregate::{average, count, min_max, sum};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::{AggregateUDF, EmitTo, GroupsAccumulator};
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::expressions::{cast, col, lit};
use datafusion::physical_expr::{GroupsAccumulatorAdapter, PhysicalExpr};
use datafusion::scalar::ScalarValue;

use super::config::{AggregationFunction, StarTreeConfig};

/// The `DataFusion` function a configured aggregation stores the state of.
#[must_use]
pub fn udaf(function: AggregationFunction) -> Arc<AggregateUDF> {
    match function {
        AggregationFunction::Sum => sum::sum_udaf(),
        AggregationFunction::Count => count::count_udaf(),
        AggregationFunction::Min => min_max::min_udaf(),
        AggregationFunction::Max => min_max::max_udaf(),
        AggregationFunction::Avg => average::avg_udaf(),
        AggregationFunction::DistinctCountHll => crate::udaf::distinctcounthll_udaf(),
    }
}

/// One configured aggregate, over the columns of the schema it was made for.
#[derive(Debug, Clone)]
pub struct Metric {
    pub column: String,
    pub function: AggregationFunction,
    pub expr: Arc<AggregateFunctionExpr>,
    /// The fields of its partial state.
    pub fields: Vec<FieldRef>,
}

/// The configured aggregates of `config` over rows of `schema`, in
/// configuration order.
///
/// # Errors
///
/// A metric column is not in `schema`, or `DataFusion` cannot aggregate its
/// type.
pub fn metrics(config: &StarTreeConfig, schema: &SchemaRef) -> Result<Vec<Metric>> {
    let mut metrics = Vec::new();
    for metric in &config.metric_aggregations {
        for &function in &metric.functions {
            metrics.push(
                build_metric(&metric.column, function, schema)
                    .with_context(|| format!("star-tree metric {function:?}({})", metric.column))?,
            );
        }
    }
    Ok(metrics)
}

fn build_metric(column: &str, function: AggregationFunction, schema: &SchemaRef) -> Result<Metric> {
    let udaf = udaf(function);
    let argument: Arc<dyn PhysicalExpr> = if column == "*" {
        lit(ScalarValue::Int64(Some(1)))
    } else {
        let source = schema
            .fields()
            .find(column)
            .map(|(_, field)| Arc::clone(field))
            .with_context(|| format!("metric column '{column}' not found"))?;
        let coerced = fields_with_udf(std::slice::from_ref(&source), udaf.as_ref())?;
        let target = coerced
            .first()
            .context("aggregate function accepts no argument")?
            .data_type()
            .clone();
        cast(col(column, schema)?, schema, target)?
    };
    let expr = Arc::new(
        AggregateExprBuilder::new(udaf, vec![argument])
            .schema(Arc::clone(schema))
            .alias(format!("{function:?}({column})"))
            .build()?,
    );
    let fields = expr.state_fields()?;
    Ok(Metric {
        column: column.to_owned(),
        function,
        expr,
        fields,
    })
}

/// The schema of the state columns of `metrics`, side by side.
#[must_use]
pub fn state_schema(metrics: &[Metric]) -> SchemaRef {
    Arc::new(Schema::new(
        metrics
            .iter()
            .flat_map(|metric| metric.fields.iter().cloned())
            .collect::<Vec<_>>(),
    ))
}

/// `DataFusion`'s own accumulator of `expr`: the grouped one where the function
/// has it, else the row one behind the adapter its aggregate uses.
///
/// Float `MIN` and `MAX` take the row one too: the grouped one's result depends
/// on the order of rows holding `NaN`, while the row one orders floats totally,
/// as an ungrouped scan does.
pub(super) fn accumulator(expr: &Arc<AggregateFunctionExpr>) -> Result<Box<dyn GroupsAccumulator>> {
    let float_extreme =
        matches!(expr.fun().name(), "min" | "max") && expr.field().data_type().is_floating();
    if expr.groups_accumulator_supported() && !float_extreme {
        return Ok(expr.create_groups_accumulator()?);
    }
    let expr = Arc::clone(expr);
    Ok(Box::new(GroupsAccumulatorAdapter::new(move || {
        expr.create_accumulator()
    })))
}

/// The accumulators of every metric, fed and emitted together.
pub(super) struct Accumulators {
    metrics: Vec<(Box<dyn GroupsAccumulator>, usize)>,
}

impl std::fmt::Debug for Accumulators {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Accumulators")
            .field("metrics", &self.metrics.len())
            .finish()
    }
}

impl Accumulators {
    pub(super) fn new(metrics: &[Metric]) -> Result<Self> {
        Ok(Self {
            metrics: metrics
                .iter()
                .map(|metric| Ok((accumulator(&metric.expr)?, metric.fields.len())))
                .collect::<Result<_>>()?,
        })
    }

    /// Add raw values: `arguments` are each metric's argument arrays.
    pub(super) fn update(
        &mut self,
        arguments: &[Vec<ArrayRef>],
        groups: &[usize],
        total_groups: usize,
    ) -> Result<()> {
        for ((accumulator, _), values) in self.metrics.iter_mut().zip(arguments) {
            accumulator.update_batch(values, groups, None, total_groups)?;
        }
        Ok(())
    }

    /// Add states: `states` are the state columns of every metric, side by side.
    pub(super) fn merge(
        &mut self,
        states: &[ArrayRef],
        groups: &[usize],
        total_groups: usize,
    ) -> Result<()> {
        let mut at = 0;
        for (accumulator, width) in &mut self.metrics {
            accumulator.merge_batch(&states[at..at + *width], groups, total_groups)?;
            at += *width;
        }
        Ok(())
    }

    /// The state columns of every group so far, side by side, emptying the
    /// accumulators.
    pub(super) fn emit(&mut self) -> Result<Vec<ArrayRef>> {
        let mut states = Vec::new();
        for (accumulator, _) in &mut self.metrics {
            states.extend(accumulator.state(EmitTo::All)?);
        }
        Ok(states)
    }

    pub(super) fn size(&self) -> usize {
        self.metrics
            .iter()
            .map(|(accumulator, _)| accumulator.size())
            .sum()
    }
}
