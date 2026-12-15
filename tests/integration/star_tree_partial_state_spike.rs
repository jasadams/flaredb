// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! FLA-199 spike: can star-tree results feed `DataFusion`'s final aggregate as
//! partial state?
//!
//! Phase 4 of the back-to-basics design replaces `reaggregate` with
//! `AggregateExec(Final)` merging star-tree output with raw-scan output. That
//! works only if, for every star-tree function, the queried result is *exactly*
//! the partial state `DataFusion`'s own accumulator produces.
//!
//! This test proves that by construction rather than by inspection:
//!
//! 1. One in-memory table is split into "covered" rows (built into a real
//!    star-tree with [`StarTreeBuilder`]) and "raw" rows.
//! 2. Star-tree state is produced by the production reader,
//!    [`StarTreeQuerier`], not by a private walk of the index.
//! 3. `Partial` state for the raw rows comes from a real
//!    `AggregateExec(mode=Partial)` over a real in-memory source.
//! 4. Both state batches are unioned and fed to a real `AggregateExec(Final)`.
//! 5. The result is compared with a plain `AggregateExec(Single)` over all
//!    rows, grouped and ungrouped, with NULLs in every metric column.
//!
//! Any mismatch means the star-tree cannot supply that function's state and
//! the per-function table in the design document is wrong.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
use datafusion::arrow::compute::{SortColumn, SortOptions, lexsort_to_indices, take};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::TaskContext;
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::AggregateUDF;
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, collect};

use rust_olap::star_tree::builder::StarTreeBuilder;
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use rust_olap::star_tree::query::StarTreeQuerier;
use rust_olap::udaf::distinctcounthll_udaf;

// ─── Fixture ────────────────────────────────────────────────────────────

/// One row of the spike's logical table.
///
/// `region` is the star-tree dimension. `amount` and `score` are deliberately
/// nullable: `NULL` handling is what FLA-191 fixed for `COUNT(column)` and what
/// `SUM`/`MIN`/`MAX` must preserve. `user_id` feeds the `HLL` metric.
#[derive(Debug, Clone, Copy)]
struct Row {
    region: &'static str,
    amount: Option<i64>,
    score: Option<f64>,
    user_id: Option<&'static str>,
}

/// Rows pre-aggregated into the star-tree ("covered" segments).
fn covered_rows() -> Vec<Row> {
    vec![
        Row {
            region: "us",
            amount: Some(10),
            score: Some(1.5),
            user_id: Some("u1"),
        },
        Row {
            region: "us",
            amount: Some(20),
            score: Some(2.5),
            user_id: Some("u2"),
        },
        Row {
            region: "us",
            amount: None,
            score: None,
            user_id: None,
        },
        Row {
            region: "us",
            amount: Some(30),
            score: Some(3.5),
            user_id: Some("u1"),
        },
        Row {
            region: "eu",
            amount: Some(-5),
            score: Some(-1.0),
            user_id: Some("u3"),
        },
        Row {
            region: "eu",
            amount: Some(0),
            score: Some(0.0),
            user_id: None,
        },
        Row {
            region: "eu",
            amount: None,
            score: Some(-2.5),
            user_id: Some("u4"),
        },
    ]
}

/// Rows left to the raw scan ("uncovered" segments).
fn raw_rows() -> Vec<Row> {
    vec![
        Row {
            region: "us",
            amount: Some(40),
            score: Some(4.0),
            user_id: Some("u5"),
        },
        Row {
            region: "us",
            amount: None,
            score: Some(0.5),
            user_id: Some("u2"),
        },
        Row {
            region: "eu",
            amount: Some(7),
            score: None,
            user_id: Some("u6"),
        },
        Row {
            region: "eu",
            amount: Some(-9),
            score: Some(-3.5),
            user_id: Some("u3"),
        },
        Row {
            region: "ap",
            amount: Some(100),
            score: Some(9.0),
            user_id: Some("u7"),
        },
        Row {
            region: "ap",
            amount: None,
            score: None,
            user_id: None,
        },
    ]
}

fn all_rows() -> Vec<Row> {
    let mut all = covered_rows();
    all.extend(raw_rows());
    all
}

/// Source schema of the logical table. The star-tree config is validated
/// against this schema.
fn table_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("region", DataType::Utf8, true),
        Field::new("amount", DataType::Int64, true),
        Field::new("score", DataType::Float64, true),
        Field::new("user_id", DataType::Utf8, true),
    ]))
}

fn rows_to_batch(rows: &[Row]) -> RecordBatch {
    RecordBatch::try_new(
        table_schema(),
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.region).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.amount).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                rows.iter().map(|r| r.score).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.user_id).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("fixture rows must form a valid batch")
}

/// Star-tree config covering every function under test.
///
/// `score` carries both `MIN` and `MAX` so the float seeding is exercised in
/// both directions, not just `MIN`.
fn star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["region".to_owned()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "amount".to_owned(),
                functions: vec![
                    AggregationFunction::Sum,
                    AggregationFunction::Count,
                    AggregationFunction::Min,
                    AggregationFunction::Max,
                ],
            },
            MetricAggregation {
                column: "score".to_owned(),
                functions: vec![
                    AggregationFunction::Sum,
                    AggregationFunction::Min,
                    AggregationFunction::Max,
                ],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
            MetricAggregation {
                column: "user_id".to_owned(),
                functions: vec![AggregationFunction::DistinctCountHll],
            },
        ],
        max_leaf_records: 10_000,
    }
}

// ─── Functions under test ───────────────────────────────────────────────

/// The star-tree functions this spike maps, in a fixed order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AggFn {
    SumAmount,
    CountAmount,
    CountStar,
    MinAmount,
    MaxAmount,
    SumScore,
    MinScore,
    MaxScore,
    HllUsers,
}

impl AggFn {
    const ALL: [Self; 9] = [
        Self::SumAmount,
        Self::CountAmount,
        Self::CountStar,
        Self::MinAmount,
        Self::MaxAmount,
        Self::SumScore,
        Self::MinScore,
        Self::MaxScore,
        Self::HllUsers,
    ];

    /// The aggregate column alias, which is also the state field's name prefix.
    const fn alias(self) -> &'static str {
        match self {
            Self::SumAmount => "sum_amount",
            Self::CountAmount => "count_amount",
            Self::CountStar => "count_star",
            Self::MinAmount => "min_amount",
            Self::MaxAmount => "max_amount",
            Self::SumScore => "sum_score",
            Self::MinScore => "min_score",
            Self::MaxScore => "max_score",
            Self::HllUsers => "hll_users",
        }
    }

    /// The `DataFusion` `UDAF` implementing this function.
    fn udaf(self) -> Arc<AggregateUDF> {
        match self {
            Self::SumAmount | Self::SumScore => sum_udaf(),
            Self::CountAmount | Self::CountStar => count_udaf(),
            Self::MinAmount | Self::MinScore => min_udaf(),
            Self::MaxAmount | Self::MaxScore => max_udaf(),
            Self::HllUsers => distinctcounthll_udaf(),
        }
    }

    /// Physical argument over the table schema.
    fn argument(self) -> Arc<dyn PhysicalExpr> {
        match self {
            Self::SumAmount | Self::MinAmount | Self::MaxAmount | Self::CountAmount => {
                Arc::new(Column::new("amount", 1))
            }
            Self::SumScore | Self::MinScore | Self::MaxScore => Arc::new(Column::new("score", 2)),
            // `COUNT(*)` plans as `count(1)`: a non-null constant per row.
            Self::CountStar => Arc::new(Literal::new(ScalarValue::Int64(Some(1)))),
            Self::HllUsers => Arc::new(Column::new("user_id", 3)),
        }
    }

    /// The star-tree `(column, function)` pair this function reads.
    ///
    /// `COUNT(*)` maps to the config's wildcard column, which is what the
    /// star-tree stores; the querier resolves it from that same spec.
    const fn star_spec(self) -> (&'static str, AggregationFunction) {
        match self {
            Self::SumAmount => ("amount", AggregationFunction::Sum),
            Self::CountAmount => ("amount", AggregationFunction::Count),
            Self::CountStar => ("*", AggregationFunction::Count),
            Self::MinAmount => ("amount", AggregationFunction::Min),
            Self::MaxAmount => ("amount", AggregationFunction::Max),
            Self::SumScore => ("score", AggregationFunction::Sum),
            Self::MinScore => ("score", AggregationFunction::Min),
            Self::MaxScore => ("score", AggregationFunction::Max),
            Self::HllUsers => ("user_id", AggregationFunction::DistinctCountHll),
        }
    }
}

// ─── DataFusion aggregate expressions and their state ───────────────────

/// Builds the physical aggregate expression for `func` over `schema`.
fn aggregate_expr(func: AggFn, schema: &SchemaRef) -> Arc<AggregateFunctionExpr> {
    Arc::new(
        AggregateExprBuilder::new(func.udaf(), vec![func.argument()])
            .alias(func.alias())
            .schema(Arc::clone(schema))
            .build()
            .unwrap_or_else(|err| panic!("{} must build: {err}", func.alias())),
    )
}

/// `DataFusion`'s declared partial-state fields for `func`.
///
/// This is the same `state_fields` the planner uses to build the final
/// aggregate's merge expressions, so it is the contract the star-tree must
/// satisfy.
fn state_fields(func: AggFn, schema: &SchemaRef) -> Vec<Arc<Field>> {
    aggregate_expr(func, schema)
        .state_fields()
        .unwrap_or_else(|err| panic!("{} state_fields must build: {err}", func.alias()))
}

/// The single `state_fields` entry for `func`.
///
/// Every function in scope declares exactly one state field; the spike fails
/// loudly if that stops being true, because multi-field state (`AVG`) needs a
/// different mapping.
fn single_state_field(func: AggFn, schema: &SchemaRef) -> Arc<Field> {
    let fields = state_fields(func, schema);
    assert_eq!(
        fields.len(),
        1,
        "{} declares {} state fields; this spike models single-field state",
        func.alias(),
        fields.len()
    );
    Arc::clone(&fields[0])
}

// ─── Star-tree state via the production reader ──────────────────────────

/// A real star-tree built from a row set, plus the querier's state output.
struct StarTree {
    index: rust_olap::star_tree::builder::StarTreeIndex,
}

impl StarTree {
    fn from_rows(rows: &[Row]) -> Self {
        let batch = rows_to_batch(rows);
        let index = StarTreeBuilder::build(&[batch], &star_tree_config())
            .expect("star-tree build must succeed for the spike fixture");
        Self { index }
    }

    /// The querier's `(column, function)` list, in `AggFn::ALL` order.
    fn star_specs() -> Vec<(String, AggregationFunction)> {
        AggFn::ALL
            .iter()
            .map(|func| {
                let (column, function) = func.star_spec();
                (column.to_owned(), function)
            })
            .collect()
    }

    /// Runs the production reader for the given grouping and returns its
    /// output as a state batch.
    ///
    /// The querier names its metric columns `{column}_{FUNCTION}` and types
    /// them from the index; the final aggregate wants the accumulator's own
    /// `state_fields` names and types. Renaming is a pure relabel here — the
    /// value is never cast — so a type or nullability difference surfaces as a
    /// finding rather than being silently coerced.
    fn state_batch(&self, schema: &SchemaRef, group_by: &[&str]) -> RecordBatch {
        // Every `AggFn` maps to a distinct `(column, function)` spec; the
        // querier rejects duplicates, so this also proves the mapping is
        // one-to-one.
        let agg_funcs = Self::star_specs();

        let group_by: Vec<String> = group_by.iter().map(|d| (*d).to_owned()).collect();
        let queried = StarTreeQuerier::new(&self.index)
            .query(&[], &[], &[], &[], &group_by, &agg_funcs)
            .expect("the querier must serve every configured metric");

        // The querier emits group columns first, then metrics in `agg_funcs`
        // order — the same order as `AggFn::ALL`.
        let mut fields: Vec<Field> = group_by
            .iter()
            .map(|dim| Field::new(dim, DataType::Utf8, true))
            .collect();
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(queried.num_columns());
        for (idx, field) in group_by.iter().enumerate() {
            let queried_field = queried.schema().field(idx).clone();
            assert_eq!(
                queried_field.data_type(),
                &DataType::Utf8,
                "group column {field} must be Utf8"
            );
            columns.push(Arc::clone(queried.column(idx)));
        }

        for (offset, func) in AggFn::ALL.iter().enumerate() {
            let state = single_state_field(*func, schema);
            let queried_field = queried.schema().field(group_by.len() + offset).clone();
            assert_eq!(
                queried_field.data_type(),
                state.data_type(),
                "{}: the querier emits {:?} but DataFusion's partial state is {:?}",
                func.alias(),
                queried_field.data_type(),
                state.data_type()
            );
            fields.push(state.as_ref().clone());
            columns.push(Arc::clone(queried.column(group_by.len() + offset)));
        }

        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .expect("star-tree state batch must be valid")
    }
}

// ─── Raw-scan partial state and shared plan helpers ─────────────────────

/// Builds an `AggregateExec` for one mode over `input`.
///
/// One helper so the spike's star-tree input, raw scan input and reference
/// answer cannot drift apart in group-by or expression wiring.
fn aggregate(
    mode: AggregateMode,
    group_by: Option<&str>,
    input: Arc<dyn ExecutionPlan>,
) -> AggregateExec {
    let input_schema = input.schema();
    let aggr_expr = AggFn::ALL
        .iter()
        .map(|func| aggregate_expr(*func, &table_schema()))
        .collect::<Vec<_>>();
    AggregateExec::try_new(
        mode,
        group_by_by(group_by, &input_schema),
        aggr_expr,
        vec![None; AggFn::ALL.len()],
        input,
        input_schema,
    )
    .expect("aggregate must build")
}

/// Builds the `PhysicalGroupBy` for an optional single group column.
fn group_by_by(column: Option<&str>, schema: &SchemaRef) -> PhysicalGroupBy {
    let Some(name) = column else {
        return PhysicalGroupBy::new_single(vec![]);
    };
    let index = schema.index_of(name).expect("group column must exist");
    PhysicalGroupBy::new_single(vec![(
        Arc::new(Column::new(name, index)) as Arc<dyn PhysicalExpr>,
        name.to_owned(),
    )])
}

/// Returns `batch` with every field re-declared non-nullable.
///
/// The batch must contain no NULLs; `RecordBatch::try_new` rejects that, which
/// is the behaviour the nullability test pins.
fn non_nullable_declared(batch: &RecordBatch) -> RecordBatch {
    let fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .map(|field| Field::new(field.name(), field.data_type().clone(), false))
        .collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), batch.columns().to_vec())
        .expect("a batch with no nulls is valid under a non-nullable schema")
}

/// Number of distinct regions (star-tree groups) in `rows`.
fn distinct_regions(rows: &[Row]) -> usize {
    rows.iter()
        .map(|row| row.region)
        .collect::<std::collections::BTreeSet<_>>()
        .len()
}

/// The declared nullability of every field in `schema`.
fn field_nullability(schema: &Schema) -> Vec<bool> {
    schema
        .fields()
        .iter()
        .map(|field| field.is_nullable())
        .collect()
}

/// Wraps one state batch as an execution plan input.
fn state_source(batch: RecordBatch) -> Arc<dyn ExecutionPlan> {
    let schema = batch.schema();
    MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None).expect("state source must build")
}

/// Executes `plan` and returns its single output batch.
async fn run_one(plan: Arc<dyn ExecutionPlan>) -> RecordBatch {
    let batches = collect(plan, Arc::new(TaskContext::default()))
        .await
        .expect("plan must execute");
    assert_eq!(batches.len(), 1, "plan must emit exactly one batch");
    batches.into_iter().next().expect("one batch")
}

/// Partial state for `rows` from a real `AggregateExec(mode=Partial)`.
async fn raw_partial_state(
    rows: &[Row],
    schema: &SchemaRef,
    group_by: Option<&str>,
) -> RecordBatch {
    let source: Arc<dyn ExecutionPlan> =
        MemorySourceConfig::try_new_exec(&[vec![rows_to_batch(rows)]], Arc::clone(schema), None)
            .expect("in-memory source must build");
    run_one(Arc::new(aggregate(
        AggregateMode::Partial,
        group_by,
        source,
    )))
    .await
}

/// `AggregateExec(Final)` over the union of star-tree and raw partial state.
///
/// This is the exact plan shape Phase 4 needs: one final aggregate merging a
/// star-tree source and an `AggregateExec(Partial)` over a raw scan.
fn final_over_union(
    star_batch: RecordBatch,
    raw_state: RecordBatch,
    group_by: Option<&str>,
) -> AggregateExec {
    let union = UnionExec::try_new(vec![state_source(star_batch), state_source(raw_state)])
        .expect("union of state inputs must build");
    let input: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(union));
    aggregate(AggregateMode::Final, group_by, input)
}

/// `AggregateExec(Final)` over one already-built state batch.
fn final_over_state(batch: RecordBatch, group_by: Option<&str>) -> AggregateExec {
    aggregate(AggregateMode::Final, group_by, state_source(batch))
}

/// The reference answer: `AggregateExec(Single)` over every row.
fn single_aggregate(rows: &[Row], schema: &SchemaRef, group_by: Option<&str>) -> AggregateExec {
    let source: Arc<dyn ExecutionPlan> =
        MemorySourceConfig::try_new_exec(&[vec![rows_to_batch(rows)]], Arc::clone(schema), None)
            .expect("in-memory source must build");
    aggregate(AggregateMode::Single, group_by, source)
}

/// Sorts a batch by its leading group column so hash-order output can be
/// compared deterministically.
fn sort_by_first_column(batch: &RecordBatch) -> RecordBatch {
    if batch.num_rows() <= 1 {
        return batch.clone();
    }
    let indices = lexsort_to_indices(
        &[SortColumn {
            values: Arc::clone(batch.column(0)),
            options: Some(SortOptions {
                descending: false,
                nulls_first: true,
            }),
        }],
        None,
    )
    .expect("sort indices must build");
    let columns: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .map(|col| take(col.as_ref(), &indices, None).expect("take must succeed"))
        .collect();
    RecordBatch::try_new(batch.schema(), columns).expect("sorted batch must be valid")
}

/// The state field `DataFusion` declares per source type, after its own
/// coercion rules, for `func`'s `UDAF` applied to a column of `source_type`.
///
/// Uses `DataFusion`'s `fields_with_aggregate_udf` rather than a hand-copied type
/// table, so the spike tracks the engine rather than a transcription of it.
fn coerced_state_type(func: AggFn, source_type: &DataType) -> Option<DataType> {
    let field = Arc::new(Field::new("v", source_type.clone(), true));
    let udaf = func.udaf();
    let coerced = fields_with_udf(std::slice::from_ref(&field), udaf.as_ref()).ok()?;
    let return_field = udaf.return_field(&coerced).ok()?;
    let state = udaf
        .state_fields(datafusion::logical_expr::function::StateFieldsArgs {
            name: "a",
            input_fields: &coerced,
            return_field,
            ordering_fields: &[],
            is_distinct: false,
        })
        .ok()?;
    Some(state[0].data_type().clone())
}

// ─── Tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    /// The type half of the mapping, read from a real querier output.
    ///
    /// The querier's emitted type must equal the state type `DataFusion`
    /// declares. For the fixture (all metrics on `Int64`/`Float64`/binary
    /// sources) they agree; the narrower-width mismatches are covered in
    /// `limits`.
    #[test]
    fn querier_types_match_datafusion_state_types() {
        let schema = table_schema();
        let tree = StarTree::from_rows(&covered_rows());
        // Building the batch asserts type equality field by field; it panics
        // with the offending function if they differ.
        let state = tree.state_batch(&schema, &[]);
        assert_eq!(state.num_columns(), AggFn::ALL.len());
    }

    /// The root star-tree aggregate, queried through the production reader and
    /// relabelled as partial state, must equal the partial state `DataFusion`
    /// emits for the same covered rows.
    ///
    /// This is the strongest form of the claim: byte-for-byte state equality,
    /// including the serialized `HLL` sketch.
    #[tokio::test]
    async fn star_tree_state_equals_datafusion_partial_state() {
        let schema = table_schema();
        let tree = StarTree::from_rows(&covered_rows());
        let star_batch = tree.state_batch(&schema, &[]);
        let raw_batch = raw_partial_state(&covered_rows(), &schema, None).await;

        assert_eq!(
            star_batch.schema(),
            raw_batch.schema(),
            "state schemas differ"
        );
        assert_eq!(star_batch.num_rows(), 1, "ungrouped state is one row");
        assert_eq!(raw_batch.num_rows(), 1, "ungrouped partial is one row");

        for (idx, func) in AggFn::ALL.iter().enumerate() {
            assert_eq!(
                star_batch.column(idx),
                raw_batch.column(idx),
                "{}: star-tree state differs from DataFusion partial state",
                func.alias()
            );
        }
    }

    /// The full Phase 4 shape, ungrouped: final over (star state ∪ raw scan
    /// state) must equal the plain aggregate over all rows.
    #[tokio::test]
    async fn ungrouped_final_over_star_and_raw_matches_plain_aggregate() {
        let schema = table_schema();
        let tree = StarTree::from_rows(&covered_rows());
        let star_batch = tree.state_batch(&schema, &[]);
        let raw_state = raw_partial_state(&raw_rows(), &schema, None).await;

        let actual = run_one(Arc::new(final_over_union(star_batch, raw_state, None))).await;
        let expected = run_one(Arc::new(single_aggregate(&all_rows(), &schema, None))).await;

        assert_eq!(
            actual.schema(),
            expected.schema(),
            "final output schema differs from reference"
        );
        assert_eq!(
            actual, expected,
            "ungrouped final over star-tree + raw state differs from plain aggregate"
        );
    }

    /// The same Phase 4 shape with `GROUP BY region`, including a region that
    /// only the raw scan sees.
    #[tokio::test]
    async fn grouped_final_over_star_and_raw_matches_plain_aggregate() {
        let schema = table_schema();
        let tree = StarTree::from_rows(&covered_rows());
        let star_batch = tree.state_batch(&schema, &["region"]);
        let raw_state = raw_partial_state(&raw_rows(), &schema, Some("region")).await;

        let actual = sort_by_first_column(
            &run_one(Arc::new(final_over_union(
                star_batch,
                raw_state,
                Some("region"),
            )))
            .await,
        );
        let expected = sort_by_first_column(
            &run_one(Arc::new(single_aggregate(
                &all_rows(),
                &schema,
                Some("region"),
            )))
            .await,
        );

        assert_eq!(
            actual.schema(),
            expected.schema(),
            "grouped output schema differs from reference"
        );
        assert_eq!(
            actual, expected,
            "grouped final over star-tree + raw state differs from plain aggregate"
        );
    }

    /// Each grouped star-tree row must equal the partial state `DataFusion` emits
    /// for the covered rows of that group.
    #[tokio::test]
    async fn grouped_star_tree_state_equals_datafusion_partial_state() {
        let schema = table_schema();
        let tree = StarTree::from_rows(&covered_rows());
        let star_batch = sort_by_first_column(&tree.state_batch(&schema, &["region"]));
        let raw_batch = sort_by_first_column(
            &raw_partial_state(&covered_rows(), &schema, Some("region")).await,
        );

        assert_eq!(
            star_batch.schema(),
            raw_batch.schema(),
            "state schemas differ"
        );
        assert_eq!(
            star_batch.num_rows(),
            raw_batch.num_rows(),
            "group counts differ"
        );
        for (idx, func) in AggFn::ALL.iter().enumerate() {
            // Column 0 is the group column; state columns start at 1.
            assert_eq!(
                star_batch.column(idx + 1),
                raw_batch.column(idx + 1),
                "{}: grouped star-tree state differs from DataFusion partial state",
                func.alias()
            );
        }
    }

    /// `AVG` is deliberately not a star-tree function, and this pins why: its
    /// state is two fields (count and sum), so one star-tree metric column
    /// cannot supply it.
    #[test]
    fn avg_state_is_two_fields_so_one_metric_cannot_supply_it() {
        use datafusion::functions_aggregate::average::avg_udaf;

        let schema = table_schema();
        // SQL coercion casts the argument to Float64 before the accumulator
        // sees it, so model the coerced input rather than the raw column.
        let expr = AggregateExprBuilder::new(
            avg_udaf(),
            vec![Arc::new(Column::new("score", 2)) as Arc<dyn PhysicalExpr>],
        )
        .alias("avg_score")
        .schema(Arc::clone(&schema))
        .build()
        .expect("avg expression must build");

        let fields = expr.state_fields().expect("avg state fields must build");
        assert_eq!(
            fields.len(),
            2,
            "AVG state is (count, sum); the star-tree stores one value per metric"
        );
        assert_eq!(*fields[0].data_type(), DataType::UInt64, "avg count state");
        assert_eq!(*fields[1].data_type(), DataType::Float64, "avg sum state");
    }

    /// The state type per source width, measured through `DataFusion`'s own
    /// coercion, against the type the star-tree stores.
    ///
    /// The star-tree widens every integer metric to `Int64` and every float to
    /// `Float64`. This asserts exactly which source types therefore cannot
    /// supply their state as stored, and that `Int64`/`Float64` stay exact.
    #[test]
    fn source_type_state_types_vs_star_tree_storage() {
        // (source type, expected mismatch for SUM, MIN, MAX)
        // Mismatch means DataFusion's state type differs from the star-tree's
        // stored Int64/Float64.
        let cases: &[(DataType, [bool; 3])] = &[
            // SUM, MIN, MAX
            (DataType::Int8, [false, true, true]),
            (DataType::Int16, [false, true, true]),
            (DataType::Int32, [false, true, true]),
            (DataType::Int64, [false, false, false]),
            (DataType::UInt8, [true, true, true]),
            (DataType::UInt16, [true, true, true]),
            (DataType::UInt32, [true, true, true]),
            (DataType::UInt64, [true, true, true]),
            (DataType::Float32, [false, true, true]),
            (DataType::Float64, [false, false, false]),
        ];

        for (source_type, expected) in cases {
            for (idx, func) in [AggFn::SumAmount, AggFn::MinAmount, AggFn::MaxAmount]
                .iter()
                .enumerate()
            {
                let stored = match source_type {
                    DataType::Float32 | DataType::Float64 => DataType::Float64,
                    _ => DataType::Int64,
                };
                let state = coerced_state_type(*func, source_type).unwrap_or_else(|| {
                    panic!("{} over {source_type} must have a state", func.alias())
                });
                let mismatch = state != stored;
                assert_eq!(
                    mismatch,
                    expected[idx],
                    "{}: over {source_type} state is {state} and stored is {stored}, \
                     so mismatch should be {}",
                    func.alias(),
                    expected[idx]
                );
            }
        }
    }

    /// Every metric the querier emits is declared non-nullable, while only
    /// `COUNT` state is non-nullable in `DataFusion`.
    ///
    /// `SUM`, `MIN`, `MAX` and HLL state is nullable; `COUNT` state is not.
    #[test]
    fn querier_metric_fields_are_non_nullable_but_sum_min_max_state_is_nullable() {
        let schema = table_schema();
        let tree = StarTree::from_rows(&covered_rows());
        let queried = StarTreeQuerier::new(&tree.index)
            .query(&[], &[], &[], &[], &[], &StarTree::star_specs())
            .expect("the querier must serve the fixture");

        for (idx, func) in AggFn::ALL.iter().enumerate() {
            assert!(
                !queried.schema().field(idx).is_nullable(),
                "{}: the querier marks metrics non-nullable",
                func.alias()
            );
            let is_count = matches!(func, AggFn::CountAmount | AggFn::CountStar);
            assert_eq!(
                single_state_field(*func, &schema).is_nullable(),
                !is_count,
                "{}: only COUNT state is non-nullable in DataFusion",
                func.alias()
            );
        }
    }

    /// What a nullability mismatch actually causes: nothing, until a NULL is
    /// emitted.
    ///
    /// Measured consequences, each asserted here:
    ///
    /// - `AggregateExec(Final)` accepts a non-nullable input declaration; its
    ///   output nullability comes from `state_fields`, not from the input.
    /// - `UnionExec` also accepts it, and makes each output field nullable when
    ///   *either* input declares it nullable, so a non-nullable star-tree input
    ///   cannot make the union non-nullable on its own.
    /// - What *is* rejected is a batch that really contains a NULL in a column
    ///   declared non-nullable, at `RecordBatch` construction.
    ///
    /// So the mismatch stays latent while the star-tree never emits NULL, and
    /// becomes a hard error at the point the all-NULL fix starts emitting one.
    #[tokio::test]
    async fn non_nullable_declarations_are_accepted_until_a_null_is_emitted() {
        let schema = table_schema();
        let tree = StarTree::from_rows(&covered_rows());
        let star = tree.state_batch(&schema, &[]);

        // A Final aggregate accepts a non-nullable input declaration and takes
        // its output nullability from the state fields.
        let plan = final_over_state(non_nullable_declared(&star), None);
        let expected: Vec<bool> = AggFn::ALL
            .iter()
            .map(|func| single_state_field(*func, &schema).is_nullable())
            .collect();
        assert_eq!(
            field_nullability(&plan.schema()),
            expected,
            "Final output nullability must come from state_fields"
        );
        assert_eq!(run_one(Arc::new(plan)).await.num_rows(), 1);

        // A UnionExec accepts it, and is nullable where either input is.
        let grouped = tree.state_batch(&schema, &["region"]);
        let non_nullable = non_nullable_declared(&grouped);
        let raw = raw_partial_state(&raw_rows(), &schema, Some("region")).await;
        let union = UnionExec::try_new(vec![
            state_source(non_nullable.clone()),
            state_source(raw.clone()),
        ])
        .expect("a union of non-nullable-declared state and raw partial state must build");
        assert!(
            field_nullability(&non_nullable.schema())
                .iter()
                .all(|nullable| !nullable),
            "the star batch under test must be declared fully non-nullable"
        );
        let expected: Vec<bool> = field_nullability(&non_nullable.schema())
            .iter()
            .zip(&field_nullability(&raw.schema()))
            .map(|(star, raw)| *star || *raw)
            .collect();
        assert_eq!(
            field_nullability(&union.schema()),
            expected,
            "a union field is nullable when either input declares it nullable"
        );
        let expected_rows = distinct_regions(&covered_rows()) + distinct_regions(&raw_rows());
        assert_eq!(
            collect(union, Arc::new(TaskContext::default()))
                .await
                .expect("the union must execute")
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            expected_rows,
            "union must emit one row per input group"
        );

        // With every input non-nullable the union stays non-nullable.
        let both_non_nullable = UnionExec::try_new(vec![
            state_source(non_nullable),
            state_source(non_nullable_declared(&raw)),
        ])
        .expect("a union of two non-nullable-declared inputs must build");
        assert!(
            field_nullability(&both_non_nullable.schema())
                .iter()
                .all(|nullable| !nullable),
            "a union of non-nullable inputs stays non-nullable"
        );
        assert_eq!(
            collect(both_non_nullable, Arc::new(TaskContext::default()))
                .await
                .expect("the non-nullable union must execute")
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            expected_rows,
            "the non-nullable union must emit the same rows"
        );

        // What is actually rejected: a real NULL under a non-nullable field.
        let non_nullable = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let error =
            RecordBatch::try_new(non_nullable, vec![Arc::new(Int64Array::from(vec![None]))])
                .expect_err("a NULL under a non-nullable declaration must be rejected");
        assert!(
            error.to_string().contains("non-nullable"),
            "unexpected error: {error}"
        );
    }

    /// The exact seed values the mapping table quotes for an all-`NULL` node.
    ///
    /// Read through the querier, so a change in the builder or the reader fails
    /// here and the table gets revisited.
    #[test]
    fn seed_values_are_the_documented_ones() {
        let schema = table_schema();
        let all_null = vec![Row {
            region: "only",
            amount: None,
            score: None,
            user_id: None,
        }];
        let tree = StarTree::from_rows(&all_null);
        let state = tree.state_batch(&schema, &[]);

        // Compare bit patterns: these assert the exact stored seed, and float
        // `==` is the very equality the seeds exploit.
        let expect = |func: AggFn| -> ScalarValue {
            let idx = AggFn::ALL
                .iter()
                .position(|candidate| *candidate == func)
                .expect("function must be in AggFn::ALL");
            ScalarValue::try_from_array(state.column(idx), 0).expect("scalar")
        };

        assert_eq!(expect(AggFn::SumAmount), ScalarValue::Int64(Some(0)));
        assert_eq!(expect(AggFn::MinAmount), ScalarValue::Int64(Some(i64::MAX)));
        assert_eq!(expect(AggFn::MaxAmount), ScalarValue::Int64(Some(i64::MIN)));
        assert_eq!(expect(AggFn::SumScore), ScalarValue::Float64(Some(0.0)));
        assert_eq!(
            expect(AggFn::MinScore),
            ScalarValue::Float64(Some(f64::INFINITY))
        );
        assert_eq!(
            expect(AggFn::MaxScore),
            ScalarValue::Float64(Some(f64::NEG_INFINITY))
        );
        // COUNT and HLL are already the right state: nothing was counted.
        assert_eq!(expect(AggFn::CountAmount), ScalarValue::Int64(Some(0)));
        assert_eq!(expect(AggFn::CountStar), ScalarValue::Int64(Some(1)));
    }

    /// Prints the concrete state layout per function.
    ///
    /// This is a report, not an assertion: `querier_types_match_datafusion_state_types`
    /// and `source_type_state_types_vs_star_tree_storage` are what actually
    /// check the mapping.
    #[test]
    fn state_layout_report() {
        let schema = table_schema();
        println!("DataFusion 55.1 partial state layout:");
        for func in AggFn::ALL {
            let field = single_state_field(func, &schema);
            let (column, function) = func.star_spec();
            println!(
                "  {:<12} state={:<8} nullable={:<5} star_tree={column}_{function:?}",
                func.alias(),
                format!("{:?}", field.data_type()),
                field.is_nullable(),
            );
        }
    }
}

/// Findings that constrain Phase 4: shapes where the star-tree's queried value
/// is *not* `DataFusion` partial state.
///
/// These are asserted, not just documented, so a future change that fixes the
/// star-tree builder fails here and the design table gets revisited.
mod limits {
    use super::*;

    /// A group whose metric values are all `NULL`.
    ///
    /// `DataFusion`'s partial state for `SUM`, `MIN` and `MAX` over an all-`NULL`
    /// group is `SQL` `NULL`: the accumulator has seen no value. The star-tree
    /// stores and returns its accumulator seed instead, so feeding it to a
    /// final aggregate produces a value where `SQL` says `NULL`.
    ///
    /// The test drives this through real `AggregateExec(Final)` and
    /// `AggregateExec(Single)` plans, so it is a behaviour claim, not a
    /// whitespace claim. It also pins the functions that *are* exact over an
    /// all-`NULL` group (`COUNT`, `HLL`), which is why the mapping is per function.
    #[tokio::test]
    async fn all_null_group_star_tree_state_diverges_from_plain_aggregate() {
        let schema = table_schema();
        // `allnull` has two rows whose every metric is NULL; `hasval` is a
        // control so the root has more than one child.
        let rows = vec![
            Row {
                region: "allnull",
                amount: None,
                score: None,
                user_id: None,
            },
            Row {
                region: "allnull",
                amount: None,
                score: None,
                user_id: None,
            },
            Row {
                region: "hasval",
                amount: Some(5),
                score: Some(1.0),
                user_id: Some("u1"),
            },
        ];

        let tree = StarTree::from_rows(&rows);
        let star_state = tree.state_batch(&schema, &["region"]);
        let actual = sort_by_first_column(
            &run_one(Arc::new(final_over_state(star_state, Some("region")))).await,
        );
        let expected = sort_by_first_column(
            &run_one(Arc::new(single_aggregate(&rows, &schema, Some("region")))).await,
        );

        assert_eq!(actual.num_rows(), 2, "two groups expected");

        // Exact over an all-NULL group: COUNT(amount)=0, COUNT(*)=2, HLL=0.
        // Aggregates start after the leading group column.
        for func in [AggFn::CountAmount, AggFn::CountStar, AggFn::HllUsers] {
            let idx = column_index(func) + 1;
            assert_eq!(
                actual.column(idx),
                expected.column(idx),
                "{} must already be exact over an all-NULL group",
                func.alias()
            );
        }

        // Divergent over an all-NULL group: the stored seed leaks out where the
        // plain aggregate is NULL. `MIN`/`MAX` on floats are included: the
        // final aggregate turns the `+inf`/`-inf` seed into a non-NULL
        // sentinel (`f64::MAX`/`f64::MIN`), not `NULL`.
        for func in [
            AggFn::SumAmount,
            AggFn::MinAmount,
            AggFn::MaxAmount,
            AggFn::SumScore,
            AggFn::MinScore,
            AggFn::MaxScore,
        ] {
            let idx = column_index(func) + 1;
            let got = ScalarValue::try_from_array(actual.column(idx), 0).expect("scalar");
            let want = ScalarValue::try_from_array(expected.column(idx), 0).expect("scalar");
            assert!(
                want.is_null(),
                "{}: plain aggregate over an all-NULL group must be NULL, got {want:?}",
                func.alias()
            );
            assert!(
                !got.is_null(),
                "{}: star-tree state currently returns a non-NULL sentinel",
                func.alias()
            );
        }
    }

    /// Column position of `func` in the final aggregate's output.
    fn column_index(func: AggFn) -> usize {
        AggFn::ALL
            .iter()
            .position(|candidate| *candidate == func)
            .expect("function must be in AggFn::ALL")
    }
}
