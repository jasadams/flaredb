// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! FLA-199 spike: can star-tree results feed `DataFusion`'s final aggregate as
//! partial state?
//!
//! Phase 4 of the back-to-basics design replaces `reaggregate` with
//! `AggregateExec(Final)` merging star-tree output with raw-scan output. That
//! works only if, for every star-tree function, the pre-computed value is
//! *exactly* the partial state `DataFusion`'s own accumulator produces.
//!
//! This test proves that by construction rather than by inspection:
//!
//! 1. One in-memory table is split into "covered" rows (built into a real
//!    star-tree with [`StarTreeBuilder`]) and "raw" rows.
//! 2. Star-tree partial state is produced by reading each star-tree node's
//!    pre-aggregated doc through `MetricStore`, mapping each stored metric
//!    value onto the state field `DataFusion` declares for it.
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
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, collect};

use rust_olap::star_tree::builder::{StarTreeBuilder, StarTreeIndex};
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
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
                functions: vec![AggregationFunction::Sum, AggregationFunction::Min],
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
    HllUsers,
}

impl AggFn {
    const ALL: [Self; 8] = [
        Self::SumAmount,
        Self::CountAmount,
        Self::CountStar,
        Self::MinAmount,
        Self::MaxAmount,
        Self::SumScore,
        Self::MinScore,
        Self::HllUsers,
    ];

    const fn alias(self) -> &'static str {
        match self {
            Self::SumAmount => "sum_amount",
            Self::CountAmount => "count_amount",
            Self::CountStar => "count_star",
            Self::MinAmount => "min_amount",
            Self::MaxAmount => "max_amount",
            Self::SumScore => "sum_score",
            Self::MinScore => "min_score",
            Self::HllUsers => "hll_users",
        }
    }

    /// The `DataFusion` `UDAF` implementing this function.
    fn udaf(self) -> Arc<AggregateUDF> {
        match self {
            Self::SumAmount | Self::SumScore => sum_udaf(),
            Self::CountAmount | Self::CountStar => count_udaf(),
            Self::MinAmount | Self::MinScore => min_udaf(),
            Self::MaxAmount => max_udaf(),
            Self::HllUsers => distinctcounthll_udaf(),
        }
    }

    /// Physical argument over the table schema.
    fn argument(self) -> Arc<dyn PhysicalExpr> {
        match self {
            Self::SumAmount | Self::MinAmount | Self::MaxAmount | Self::CountAmount => {
                Arc::new(Column::new("amount", 1))
            }
            Self::SumScore | Self::MinScore => Arc::new(Column::new("score", 2)),
            // `COUNT(*)` plans as `count(1)`: a non-null constant per row.
            Self::CountStar => Arc::new(Literal::new(ScalarValue::Int64(Some(1)))),
            Self::HllUsers => Arc::new(Column::new("user_id", 3)),
        }
    }

    /// The star-tree metric this function reads.
    const fn star_metric(self) -> StarMetric {
        match self {
            Self::SumAmount => StarMetric::AmountSum,
            Self::CountAmount => StarMetric::AmountCount,
            Self::CountStar => StarMetric::StarCount,
            Self::MinAmount => StarMetric::AmountMin,
            Self::MaxAmount => StarMetric::AmountMax,
            Self::SumScore => StarMetric::ScoreSum,
            Self::MinScore => StarMetric::ScoreMin,
            Self::HllUsers => StarMetric::UserHll,
        }
    }
}

/// A star-tree metric column, addressed by its `(column, function)` spec.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StarMetric {
    AmountSum,
    AmountCount,
    AmountMin,
    AmountMax,
    ScoreSum,
    ScoreMin,
    StarCount,
    UserHll,
}

impl StarMetric {
    /// The aggregated batch column name the star-tree writes for this metric.
    const fn column_name(self) -> &'static str {
        match self {
            Self::AmountSum => "amount_SUM",
            Self::AmountCount => "amount_COUNT",
            Self::AmountMin => "amount_MIN",
            Self::AmountMax => "amount_MAX",
            Self::ScoreSum => "score_SUM",
            Self::ScoreMin => "score_MIN",
            Self::StarCount => "*_COUNT",
            Self::UserHll => "user_id_DISTINCTCOUNTHLL",
        }
    }

    /// The `(column, function)` pair this metric was built from.
    const fn spec(self) -> (&'static str, AggregationFunction) {
        match self {
            Self::AmountSum => ("amount", AggregationFunction::Sum),
            Self::AmountCount => ("amount", AggregationFunction::Count),
            Self::AmountMin => ("amount", AggregationFunction::Min),
            Self::AmountMax => ("amount", AggregationFunction::Max),
            Self::ScoreSum => ("score", AggregationFunction::Sum),
            Self::ScoreMin => ("score", AggregationFunction::Min),
            Self::StarCount => ("*", AggregationFunction::Count),
            Self::UserHll => ("user_id", AggregationFunction::DistinctCountHll),
        }
    }

    /// How the star-tree stores the value in `MetricStore`.
    const fn stored_type(self) -> DataType {
        match self {
            Self::ScoreSum | Self::ScoreMin => DataType::Float64,
            Self::UserHll => DataType::Binary,
            Self::AmountSum
            | Self::AmountCount
            | Self::AmountMin
            | Self::AmountMax
            | Self::StarCount => DataType::Int64,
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

/// The state batch schema for the whole function set, as `DataFusion` names it.
fn state_schema(schema: &SchemaRef) -> SchemaRef {
    Arc::new(Schema::new(
        AggFn::ALL
            .iter()
            .map(|func| single_state_field(*func, schema).as_ref().clone())
            .collect::<Vec<_>>(),
    ))
}

// ─── Star-tree state extraction ─────────────────────────────────────────

/// Resolves a metric's column index in a built index.
fn metric_index(index: &StarTreeIndex, metric: StarMetric) -> usize {
    let expected = metric.spec();
    index
        .metric_specs
        .iter()
        .position(|(column, func)| column == expected.0 && *func == expected.1)
        .unwrap_or_else(|| panic!("{metric:?} must exist"))
}

/// A real star-tree built from the covered rows, plus helpers to read node
/// aggregates back as `DataFusion` partial state.
struct StarTreeRoot {
    index: StarTreeIndex,
}

impl StarTreeRoot {
    fn build() -> Self {
        Self::from_rows(&covered_rows())
    }

    /// Builds a star-tree over an arbitrary row set with the spike's config.
    fn from_rows(rows: &[Row]) -> Self {
        let batch = rows_to_batch(rows);
        let index = StarTreeBuilder::build(&[batch], &star_tree_config())
            .expect("star-tree build must succeed for the spike fixture");
        Self { index }
    }

    /// Read one metric's value from the aggregate row at `doc_id`.
    fn value(&self, metric: StarMetric, doc_id: usize) -> ScalarValue {
        let col = metric_index(&self.index, metric);
        match metric.stored_type() {
            DataType::Int64 => ScalarValue::Int64(Some(
                self.index
                    .metric_store
                    .read_i64(col, doc_id)
                    .expect("Int64 metric must read"),
            )),
            DataType::Float64 => ScalarValue::Float64(Some(
                self.index
                    .metric_store
                    .read_f64(col, doc_id)
                    .expect("Float64 metric must read"),
            )),
            DataType::Binary => ScalarValue::Binary(Some(
                self.index
                    .metric_store
                    .read_bytes(col, doc_id)
                    .expect("Binary metric must read"),
            )),
            other => panic!("unexpected star-tree metric type {other}"),
        }
    }

    /// One state column built directly from the star-tree value.
    ///
    /// The stored type must already equal `DataFusion`'s declared state type.
    /// There is deliberately no cast: a cast here could launder a type
    /// mismatch into a plausible-looking value, which is exactly the failure
    /// this spike exists to rule out.
    fn state_column(&self, func: AggFn, doc_id: usize, schema: &SchemaRef) -> ArrayRef {
        let field = single_state_field(func, schema);
        let value = self.value(func.star_metric(), doc_id);
        assert_eq!(
            value.data_type(),
            *field.data_type(),
            "{}: star-tree value type {:?} must equal DataFusion state type {:?}",
            func.alias(),
            value.data_type(),
            field.data_type()
        );
        value
            .to_array_of_size(1)
            .unwrap_or_else(|err| panic!("{}: {err}", func.alias()))
    }

    /// `Partial` state for the whole covered set: one ungrouped row.
    fn ungrouped_state_batch(&self, schema: &SchemaRef) -> RecordBatch {
        let root = &self.index.nodes[0];
        assert!(
            root.aggregated_doc_id >= 0,
            "root node must have a pre-aggregated doc"
        );
        #[allow(clippy::cast_sign_loss)]
        let doc_id = root.aggregated_doc_id as usize;

        // Concatenate the per-function single-row columns into one row.
        let columns: Vec<ArrayRef> = AggFn::ALL
            .iter()
            .map(|func| self.state_column(*func, doc_id, schema))
            .collect();
        RecordBatch::try_new(state_schema(schema), columns)
            .expect("ungrouped star-tree state batch must be valid")
    }

    /// `Partial` state per group: one row per real dimension value of the root's
    /// children, preceded by the decoded group column.
    ///
    /// This mirrors what a star-tree source would emit for `GROUP BY region`:
    /// the dimension value plus that node's pre-aggregated state.
    fn grouped_state_batch(&self, schema: &SchemaRef) -> RecordBatch {
        let root = &self.index.nodes[0];
        let first_child =
            usize::try_from(root.first_child_id).expect("built indexes always have children");
        #[allow(clippy::cast_sign_loss)]
        let last_child = root.last_child_id as usize;

        let dictionary = &self.index.dictionaries[0];
        let mut regions: Vec<&str> = Vec::new();
        let mut docs: Vec<usize> = Vec::new();
        for child in &self.index.nodes[first_child..last_child] {
            // Skip the STAR sentinel: a star node aggregates all values, so it
            // must never be emitted as a group.
            if child.dimension_value < 0 {
                continue;
            }
            #[allow(clippy::cast_sign_loss)]
            let dict_id = child.dimension_value as usize;
            regions.push(dictionary.values()[dict_id].as_str());
            assert!(
                child.aggregated_doc_id >= 0,
                "every real child must have a pre-aggregated doc"
            );
            #[allow(clippy::cast_sign_loss)]
            docs.push(child.aggregated_doc_id as usize);
        }
        assert!(!regions.is_empty(), "fixture must yield group rows");

        let mut fields: Vec<Field> = vec![Field::new("region", DataType::Utf8, true)];
        let mut columns: Vec<ArrayRef> = vec![Arc::new(StringArray::from(regions))];
        for func in AggFn::ALL {
            let field = single_state_field(func, schema);
            fields.push(field.as_ref().clone());
            let per_group: Vec<ScalarValue> = docs
                .iter()
                .map(|&doc_id| {
                    let value = self.value(func.star_metric(), doc_id);
                    assert_eq!(
                        value.data_type(),
                        *field.data_type(),
                        "{}: star-tree value type must equal state type",
                        func.alias()
                    );
                    value
                })
                .collect();
            columns.push(
                ScalarValue::iter_to_array(per_group)
                    .unwrap_or_else(|err| panic!("{}: {err}", func.alias())),
            );
        }

        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .expect("grouped star-tree state batch must be valid")
    }
}

// ─── Raw-scan partial state ─────────────────────────────────────────────

/// `Partial` state for `rows` from a real `AggregateExec(mode=Partial)`.
async fn raw_partial_state(
    rows: &[Row],
    schema: &SchemaRef,
    group_by: Option<&str>,
) -> RecordBatch {
    let batch = rows_to_batch(rows);
    let source = MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(schema), None)
        .expect("in-memory source must build");

    let group_by = group_by_by(group_by, schema);
    let aggr_expr = AggFn::ALL
        .iter()
        .map(|func| aggregate_expr(*func, schema))
        .collect::<Vec<_>>();
    let aggregate = AggregateExec::try_new(
        AggregateMode::Partial,
        group_by,
        aggr_expr,
        vec![None; AggFn::ALL.len()],
        source,
        Arc::clone(schema),
    )
    .expect("partial aggregate must build");

    let batches = collect(Arc::new(aggregate), Arc::new(TaskContext::default()))
        .await
        .expect("partial aggregate must execute");
    assert_eq!(
        batches.len(),
        1,
        "partial aggregate must emit exactly one batch"
    );
    batches.into_iter().next().expect("one batch")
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

// ─── Plan construction ──────────────────────────────────────────────────

/// Wraps one state batch as an execution plan input.
fn state_source(batch: RecordBatch) -> Arc<dyn ExecutionPlan> {
    let schema = batch.schema();
    MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None).expect("state source must build")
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
    let star_plan = state_source(star_batch);
    let raw_plan = state_source(raw_state);
    let union =
        UnionExec::try_new(vec![star_plan, raw_plan]).expect("union of state inputs must build");
    let input: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(union));
    let input_schema = input.schema();

    let aggr_expr = AggFn::ALL
        .iter()
        .map(|func| aggregate_expr(*func, &table_schema()))
        .collect::<Vec<_>>();
    AggregateExec::try_new(
        AggregateMode::Final,
        group_by_by(group_by, &input_schema),
        aggr_expr,
        vec![None; AggFn::ALL.len()],
        input,
        input_schema,
    )
    .expect("final aggregate must build")
}

/// `AggregateExec(Final)` over one already-built state batch.
fn final_over_state(batch: RecordBatch, group_by: Option<&str>) -> AggregateExec {
    let input = state_source(batch);
    let input_schema = input.schema();
    let aggr_expr = AggFn::ALL
        .iter()
        .map(|func| aggregate_expr(*func, &table_schema()))
        .collect::<Vec<_>>();
    AggregateExec::try_new(
        AggregateMode::Final,
        group_by_by(group_by, &input_schema),
        aggr_expr,
        vec![None; AggFn::ALL.len()],
        input,
        input_schema,
    )
    .expect("final aggregate over one state batch must build")
}

/// The reference answer: `AggregateExec(Single)` over every row.
fn single_aggregate(rows: &[Row], schema: &SchemaRef, group_by: Option<&str>) -> AggregateExec {
    let batch = rows_to_batch(rows);
    let source: Arc<dyn ExecutionPlan> =
        MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(schema), None)
            .expect("in-memory source must build");

    let aggr_expr = AggFn::ALL
        .iter()
        .map(|func| aggregate_expr(*func, schema))
        .collect::<Vec<_>>();
    AggregateExec::try_new(
        AggregateMode::Single,
        group_by_by(group_by, schema),
        aggr_expr,
        vec![None; AggFn::ALL.len()],
        source,
        Arc::clone(schema),
    )
    .expect("single aggregate must build")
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

// ─── Tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    /// Executes `plan` and concatenates nothing: ungrouped plans emit one batch.
    async fn run(plan: Arc<dyn ExecutionPlan>) -> RecordBatch {
        let batches = collect(plan, Arc::new(TaskContext::default()))
            .await
            .expect("plan must execute");
        assert_eq!(batches.len(), 1, "plan must emit exactly one batch");
        batches.into_iter().next().expect("one batch")
    }

    /// The type half of the mapping, read from the real index.
    ///
    /// This asks the built `MetricStore` for each metric's actual type tag
    /// rather than trusting the spike's own `stored_type` table, and requires it
    /// to equal the state type `DataFusion` declares. For the fixture (all
    /// metrics on `Int64`/`Float64`/binary sources) they must agree; the
    /// narrower-width mismatches are covered separately in `gaps`.
    #[test]
    fn star_tree_stored_types_match_datafusion_state_types() {
        use rust_olap::star_tree::builder::{
            METRIC_TAG_BINARY, METRIC_TAG_FLOAT64, METRIC_TAG_INT64,
        };

        let schema = table_schema();
        let root = StarTreeRoot::build();
        for func in AggFn::ALL {
            let metric = func.star_metric();
            let col = metric_index(&root.index, metric);
            let actual_type = match root.index.metric_store.metric_tag(col).expect("metric tag") {
                METRIC_TAG_INT64 => DataType::Int64,
                METRIC_TAG_FLOAT64 => DataType::Float64,
                METRIC_TAG_BINARY => DataType::Binary,
                other => panic!("{}: unexpected metric tag {other}", func.alias()),
            };
            let state = single_state_field(func, &schema);
            assert_eq!(
                actual_type,
                *state.data_type(),
                "{}: star-tree stores {actual_type} but DataFusion partial state is {}",
                func.alias(),
                state.data_type()
            );
        }
    }

    /// The root star-tree aggregate, read back as partial state, must equal the
    /// partial state `DataFusion` emits for the same covered rows.
    ///
    /// This is the strongest form of the claim: byte-for-byte state equality,
    /// including the serialized `HLL` sketch.
    #[tokio::test]
    async fn star_tree_root_state_equals_datafusion_partial_state() {
        let schema = table_schema();
        let root = StarTreeRoot::build();
        let star_batch = root.ungrouped_state_batch(&schema);
        let raw_batch = raw_partial_state(&covered_rows(), &schema, None).await;

        assert_eq!(
            star_batch.schema(),
            raw_batch.schema(),
            "state schemas differ"
        );
        assert_eq!(star_batch.num_rows(), 1, "root aggregate is one row");
        assert_eq!(raw_batch.num_rows(), 1, "ungrouped partial is one row");

        for (idx, func) in AggFn::ALL.iter().enumerate() {
            assert_eq!(
                star_batch.column(idx),
                raw_batch.column(idx),
                "{}: star-tree root state differs from DataFusion partial state",
                func.alias()
            );
        }
    }

    /// The full Phase 4 shape, ungrouped: final over (star state ∪ raw scan
    /// state) must equal the plain aggregate over all rows.
    #[tokio::test]
    async fn ungrouped_final_over_star_and_raw_matches_plain_aggregate() {
        let schema = table_schema();
        let root = StarTreeRoot::build();
        let star_batch = root.ungrouped_state_batch(&schema);
        let raw_state = raw_partial_state(&raw_rows(), &schema, None).await;

        let actual = run(Arc::new(final_over_union(star_batch, raw_state, None))).await;
        let expected = run(Arc::new(single_aggregate(&all_rows(), &schema, None))).await;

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
        let root = StarTreeRoot::build();
        let star_batch = root.grouped_state_batch(&schema);
        let raw_state = raw_partial_state(&raw_rows(), &schema, Some("region")).await;

        let actual = sort_by_first_column(
            &run(Arc::new(final_over_union(
                star_batch,
                raw_state,
                Some("region"),
            )))
            .await,
        );
        let expected = sort_by_first_column(
            &run(Arc::new(single_aggregate(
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
    async fn star_tree_grouped_state_equals_datafusion_partial_state() {
        let schema = table_schema();
        let root = StarTreeRoot::build();
        let star_batch = sort_by_first_column(&root.grouped_state_batch(&schema));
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

    /// `AVG` is deliberately not a star-tree function, and this pins why it is
    /// out of scope rather than merely unimplemented: `DataFusion`'s `avg` state
    /// is two fields (count and sum), so one star-tree metric column cannot
    /// supply it. Under `Partial`/`Final` it is its own `UDAF`, not rewritten to
    /// `SUM`/`COUNT` by the planner.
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

    /// Exactly which source types have a state type the star-tree does not
    /// store today.
    ///
    /// The star-tree widens every integer metric to `Int64` and every float to
    /// `Float64`. `min`/`max` keep their input type and `sum` keeps `UInt64`,
    /// so those widths cannot supply `DataFusion`'s state type without either
    /// storing the source type or casting in the source. This measures the real
    /// `state_fields` per width instead of assuming it.
    #[test]
    fn source_type_state_types_vs_star_tree_storage() {
        use datafusion::logical_expr::function::StateFieldsArgs;

        let mut mismatches = Vec::new();
        for (label, ty) in [
            ("Int8", DataType::Int8),
            ("Int32", DataType::Int32),
            ("Int64", DataType::Int64),
            ("UInt32", DataType::UInt32),
            ("UInt64", DataType::UInt64),
            ("Float32", DataType::Float32),
            ("Float64", DataType::Float64),
        ] {
            for (name, udaf) in [
                ("sum", sum_udaf()),
                ("min", min_udaf()),
                ("max", max_udaf()),
            ] {
                let input_field = Arc::new(Field::new("v", ty.clone(), true));
                let Ok(return_field) = udaf.return_field(std::slice::from_ref(&input_field)) else {
                    println!("{label:<7} {name:<4} unsupported by the UDAF (SQL widens it)");
                    continue;
                };
                let fields = udaf
                    .state_fields(StateFieldsArgs {
                        name: "a",
                        input_fields: std::slice::from_ref(&input_field),
                        return_field,
                        ordering_fields: &[],
                        is_distinct: false,
                    })
                    .expect("state fields");
                let state_type = fields[0].data_type().clone();
                // The star-tree's stored type for these functions.
                let stored = match (&ty, name) {
                    (DataType::Float32 | DataType::Float64, _) => DataType::Float64,
                    _ => DataType::Int64,
                };
                let exact = state_type == stored;
                println!(
                    "{label:<7} {name:<4} state={state_type:<8} stored={stored:<8} exact={exact}"
                );
                if !exact {
                    mismatches.push(format!(
                        "{label} {name}: state {state_type} vs stored {stored}"
                    ));
                }
            }
        }
        println!("mismatches: {mismatches:?}");
        // Int64 and Float64 sources are exact; every narrower, unsigned or
        // Float32 source is not. These are the exact rows the design table
        // claims, so a change in either direction fails here.
        let expected_mismatches = [
            "Int32 min",
            "Int32 max",
            "Int8 min",
            "Int8 max",
            "UInt32 min",
            "UInt32 max",
            "UInt64 sum",
            "UInt64 min",
            "UInt64 max",
            "Float32 min",
            "Float32 max",
        ];
        for prefix in expected_mismatches {
            assert!(
                mismatches.iter().any(|m| m.starts_with(prefix)),
                "expected a state-type mismatch for `{prefix}`, got {mismatches:?}"
            );
        }
        // Int64/Float64 must stay exact, otherwise the spike's own premise is broken.
        for exact in [
            "Int64 sum",
            "Int64 min",
            "Int64 max",
            "Float64 sum",
            "Float64 min",
            "Float64 max",
        ] {
            assert!(
                !mismatches.iter().any(|m| m.starts_with(exact)),
                "`{exact}` must be exact, got {mismatches:?}"
            );
        }
    }

    /// `SUM`/`MIN`/`MAX` seeds are not "harmless defaults" at the edges: a `NULL`
    /// in a group with real values is invisible, but an all-`NULL` group leaks the
    /// seed (asserted in `gaps`). This documents the exact seeds the mapping
    /// table quotes, so the table cannot drift from the builder.
    #[test]
    fn seed_values_are_the_documented_ones() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("region", DataType::Utf8, true),
            Field::new("amount", DataType::Int64, true),
            Field::new("score", DataType::Float64, true),
            Field::new("user_id", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["only"])),
                Arc::new(Int64Array::from(vec![None])),
                Arc::new(Float64Array::from(vec![None])),
                Arc::new(StringArray::from(vec![None::<&str>])),
            ],
        )
        .expect("fixture must be valid");
        let index = StarTreeBuilder::build(&[batch], &star_tree_config())
            .expect("single-row star-tree must build");
        let root = &index.nodes[0];
        #[allow(clippy::cast_sign_loss)]
        let doc = root.aggregated_doc_id as usize;

        let sum = metric_index(&index, StarMetric::AmountSum);
        let min = metric_index(&index, StarMetric::AmountMin);
        let max = metric_index(&index, StarMetric::AmountMax);
        let float_sum = metric_index(&index, StarMetric::ScoreSum);
        let float_min = metric_index(&index, StarMetric::ScoreMin);

        assert_eq!(index.metric_store.read_i64(sum, doc).expect("sum"), 0);
        assert_eq!(
            index.metric_store.read_i64(min, doc).expect("min"),
            i64::MAX
        );
        assert_eq!(
            index.metric_store.read_i64(max, doc).expect("max"),
            i64::MIN
        );
        // Compare bit patterns: these assert the exact stored seed, and a
        // float `==` here would be the very equality the seeds exploit.
        assert_eq!(
            index
                .metric_store
                .read_f64(float_sum, doc)
                .expect("sum")
                .to_bits(),
            0.0f64.to_bits()
        );
        assert_eq!(
            index
                .metric_store
                .read_f64(float_min, doc)
                .expect("min")
                .to_bits(),
            f64::INFINITY.to_bits()
        );
    }

    /// Prints the concrete state layout per function.
    ///
    /// This is the machine-checked version of the design document's
    /// per-function table: type, nullability and the star-tree column that
    /// supplies the state.
    #[test]
    fn state_layout_report() {
        let schema = table_schema();
        println!("DataFusion 55.1 partial state layout:");
        for func in AggFn::ALL {
            let field = single_state_field(func, &schema);
            println!(
                "  {:<12} state={:<8} nullable={:<5} star_tree={}",
                func.alias(),
                format!("{:?}", field.data_type()),
                field.is_nullable(),
                func.star_metric().column_name()
            );
        }
    }
}

/// Findings that constrain Phase 4: shapes where the star-tree's stored value
/// is *not* `DataFusion` partial state.
///
/// These are asserted, not just documented, so a future change that fixes the
/// star-tree builder fails here and the design table gets revisited.
mod gaps {
    use super::*;

    /// Fetches the pre-aggregated doc of the child group named `region`.
    fn group_doc(index: &StarTreeIndex, region: &str) -> usize {
        let dict_id = index.dictionaries[0]
            .encode(region)
            .unwrap_or_else(|| panic!("group {region} must be in the dictionary"));
        let root = &index.nodes[0];
        #[allow(clippy::cast_sign_loss)]
        let first = root.first_child_id as usize;
        #[allow(clippy::cast_sign_loss)]
        let last = root.last_child_id as usize;
        for child in &index.nodes[first..last] {
            if child.dimension_value == dict_id {
                assert!(child.aggregated_doc_id >= 0, "group doc must exist");
                #[allow(clippy::cast_sign_loss)]
                return child.aggregated_doc_id as usize;
            }
        }
        panic!("group {region} must have a child node");
    }

    /// GAP 1 — a group whose metric values are all `NULL`.
    ///
    /// `DataFusion`'s partial state for `SUM`, `MIN` and `MAX` over an all-`NULL`
    /// group is `SQL` `NULL`: the accumulator has seen no value. The star-tree
    /// stores its accumulator seed instead, so feeding it to a final aggregate
    /// produces a value where `SQL` says `NULL`.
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

        let root = StarTreeRoot::from_rows(&rows);
        let star_state = root.grouped_state_batch(&schema);
        let actual = sort_by_first_column(
            &collect(
                Arc::new(final_over_state(star_state, Some("region"))),
                Arc::new(TaskContext::default()),
            )
            .await
            .expect("final over star-tree state")
            .into_iter()
            .next()
            .expect("one batch"),
        );
        let expected = sort_by_first_column(
            &collect(
                Arc::new(single_aggregate(&rows, &schema, Some("region"))),
                Arc::new(TaskContext::default()),
            )
            .await
            .expect("plain aggregate")
            .into_iter()
            .next()
            .expect("one batch"),
        );

        assert_eq!(actual.num_rows(), 2, "two groups expected");

        // Row 0 is `allnull` after sorting by region.
        for func in AggFn::ALL {
            let idx = column_index(func) + 1;
            let got = ScalarValue::try_from_array(actual.column(idx), 0).expect("scalar");
            let want = ScalarValue::try_from_array(expected.column(idx), 0).expect("scalar");
            println!("{}: star-tree={got:?} plain={want:?}", func.alias());
        }

        // Exact over an all-NULL group: COUNT(amount)=0, COUNT(*)=2, HLL=0.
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
        // plain aggregate is NULL.
        for func in [
            AggFn::SumAmount,
            AggFn::MinAmount,
            AggFn::MaxAmount,
            AggFn::SumScore,
            AggFn::MinScore,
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
                "{}: star-tree state currently returns a non-NULL seed",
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

    /// GAP 2 — `MIN`/`MAX` keep the source type, the star-tree widens it.
    ///
    /// `DataFusion`'s `MIN(int32)`/`MAX(int32)` state is `Int32` and its
    /// `MIN(uint64)` state is `UInt64`, but the star-tree stores every integer
    /// metric as `Int64`. Feeding the widened value to a final aggregate is a
    /// type mismatch, so a node must carry the source type (or Phase 4 must
    /// restrict index-eligible metric columns to `Int64`/`Float64`).
    #[test]
    fn min_max_state_keeps_source_type_but_star_tree_widens() {
        let narrow = Arc::new(Schema::new(vec![
            Field::new("region", DataType::Utf8, true),
            Field::new("tiny", DataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&narrow),
            vec![
                Arc::new(StringArray::from(vec!["a", "b"])),
                Arc::new(datafusion::arrow::array::Int32Array::from(vec![
                    Some(1),
                    Some(2),
                ])),
            ],
        )
        .expect("narrow fixture must be valid");
        let config = StarTreeConfig {
            dimensions_split_order: vec!["region".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "tiny".to_owned(),
                functions: vec![
                    AggregationFunction::Min,
                    AggregationFunction::Max,
                    AggregationFunction::Sum,
                ],
            }],
            max_leaf_records: 10_000,
        };
        let index = StarTreeBuilder::build(&[batch], &config).expect("build");

        // DataFusion keeps Int32 for MIN/MAX and widens SUM to Int64.
        let min_expr = AggregateExprBuilder::new(
            min_udaf(),
            vec![Arc::new(Column::new("tiny", 1)) as Arc<dyn PhysicalExpr>],
        )
        .alias("min_tiny")
        .schema(Arc::clone(&narrow))
        .build()
        .expect("min expr");
        let fields = min_expr.state_fields().expect("state fields");
        assert_eq!(*fields[0].data_type(), DataType::Int32, "MIN(int32) state");

        // The star-tree stores Int64 for it.
        let doc = group_doc(&index, "a");
        let col = index
            .metric_specs
            .iter()
            .position(|(column, function)| {
                column == "tiny" && *function == AggregationFunction::Min
            })
            .expect("min metric");
        assert_eq!(
            index.metric_store.metric_tag(col).expect("tag"),
            rust_olap::star_tree::builder::METRIC_TAG_INT64,
            "star-tree widens MIN(int32) to Int64"
        );
        assert_eq!(index.metric_store.read_i64(col, doc).expect("min"), 1);
    }
}
