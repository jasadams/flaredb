//! Private contract tests for frozen native cold/hot predicate handoff.
use super::*;
use crate::read_lifetime::{ReadLifetime, ReadLifetimeError, ReaderClock};
use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::DataFusionError;
use datafusion::datasource::MemTable;
use datafusion::logical_expr::{Volatility, create_udf};
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]))
}
fn memory(values: &[i64]) -> MemTable {
    let batch =
        RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(values.to_vec()))]).unwrap();
    MemTable::try_new(schema(), vec![vec![batch]]).unwrap()
}
#[derive(Clone, Debug, PartialEq)]
struct Call {
    filters: Vec<Expr>,
    limit: Option<usize>,
    projection: Option<Vec<usize>>,
}
#[derive(Debug)]
struct RecordingCold {
    memory: MemTable,
    capabilities: Vec<TableProviderFilterPushDown>,
    accepted: Vec<Expr>,
    calls: Mutex<Vec<Call>>,
    capability_error: bool,
}
#[async_trait]
impl TableProvider for RecordingCold {
    fn schema(&self) -> SchemaRef {
        schema()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::common::Result<Vec<TableProviderFilterPushDown>> {
        if self.capability_error {
            return Err(DataFusionError::Internal(
                "fixture capability failure".into(),
            ));
        }
        if self.capabilities.len() == 1 {
            Ok(vec![self.capabilities[0].clone(); filters.len()])
        } else {
            Ok(self.capabilities.clone())
        }
    }
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        self.calls.lock().unwrap().push(Call {
            filters: filters.to_vec(),
            limit,
            projection: projection.cloned(),
        });
        if filters.iter().any(|filter| !self.accepted.contains(filter)) {
            return Err(DataFusionError::Internal(
                "unsupported filter reached cold scan".into(),
            ));
        }
        // Accepted filters are pruning hints: exact residual remains above this source.
        self.memory.scan(state, projection, &[], limit).await
    }
}
fn cold(capabilities: Vec<TableProviderFilterPushDown>, accepted: Vec<Expr>) -> Arc<RecordingCold> {
    Arc::new(RecordingCold {
        memory: memory(&[0, 7]),
        capabilities,
        accepted,
        calls: Mutex::new(vec![]),
        capability_error: false,
    })
}
fn admitted(cold: Arc<RecordingCold>) -> Arc<AdmittedMutableProvider> {
    Arc::new(AdmittedMutableProvider {
        schema: schema(),
        immutable: cold,
        hot: memory(&[0, 9]),
    })
}
fn context() -> SessionContext {
    SessionContext::new_with_config(SessionConfig::new().with_extension(ReadLifetime::unmanaged()))
}
#[tokio::test]
async fn fla193_admitted_nonvolatile_is_inexact_with_exact_child() {
    let filter = col("value").eq(lit(7_i64));
    let provider = admitted(cold(
        vec![TableProviderFilterPushDown::Exact],
        vec![filter.clone()],
    ));
    assert_eq!(
        provider.supports_filters_pushdown(&[&filter]).unwrap(),
        vec![TableProviderFilterPushDown::Inexact]
    );
}
#[tokio::test]
async fn fla193_admitted_unsupported_child_receives_no_filter_or_limit() {
    let source = cold(vec![TableProviderFilterPushDown::Unsupported], vec![]);
    let provider = admitted(Arc::clone(&source));
    let filter = col("value").eq(lit(9_i64));
    provider
        .scan(&context().state(), Some(&vec![0]), &[filter], Some(1))
        .await
        .unwrap();
    assert_eq!(
        *source.calls.lock().unwrap(),
        vec![Call {
            filters: vec![],
            limit: None,
            projection: Some(vec![0])
        }]
    );
}
#[tokio::test]
async fn fla193_admitted_mixed_child_capabilities_keep_order_and_hot_safe() {
    let filters = [
        col("value").gt(lit(0_i64)),
        col("value").lt(lit(100_i64)),
        col("value").not_eq(lit(8_i64)),
    ];
    let source = cold(
        vec![
            TableProviderFilterPushDown::Exact,
            TableProviderFilterPushDown::Unsupported,
            TableProviderFilterPushDown::Inexact,
        ],
        vec![filters[0].clone(), filters[2].clone()],
    );
    admitted(Arc::clone(&source))
        .scan(&context().state(), None, &filters, Some(1))
        .await
        .unwrap();
    assert_eq!(
        *source.calls.lock().unwrap(),
        vec![Call {
            filters: vec![filters[0].clone(), filters[2].clone()],
            limit: None,
            projection: None
        }]
    );
}
#[tokio::test]
async fn fla193_admitted_unfiltered_limit_is_preserved() {
    let source = Arc::new(RecordingCold {
        memory: memory(&[0, 7]),
        capabilities: vec![],
        accepted: vec![],
        calls: Mutex::new(vec![]),
        capability_error: true,
    });
    admitted(Arc::clone(&source))
        .scan(&context().state(), None, &[], Some(1))
        .await
        .unwrap();
    assert_eq!(source.calls.lock().unwrap()[0].limit, Some(1));
}
#[tokio::test]
async fn fla193_admitted_capability_length_mismatch_errors_before_scan() {
    let source = cold(vec![], vec![]);
    let result = admitted(Arc::clone(&source))
        .scan(
            &context().state(),
            None,
            &[col("value").eq(lit(7_i64))],
            None,
        )
        .await;
    assert!(
        result.is_err(),
        "malformed capability response must fail explicitly"
    );
    assert!(
        source.calls.lock().unwrap().is_empty(),
        "no scan after malformed capability response"
    );
}
#[tokio::test]
async fn fla193_admitted_capability_error_propagates_before_scan() {
    let source = Arc::new(RecordingCold {
        memory: memory(&[0, 7]),
        capabilities: vec![],
        accepted: vec![],
        calls: Mutex::new(vec![]),
        capability_error: true,
    });
    let result = admitted(Arc::clone(&source))
        .scan(
            &context().state(),
            None,
            &[col("value").eq(lit(7_i64))],
            None,
        )
        .await;
    assert!(result.is_err());
    assert!(source.calls.lock().unwrap().is_empty());
}
#[tokio::test]
async fn fla193_admitted_late_cold_and_hot_matches_keep_upper_residual() {
    for target in [7_i64, 9] {
        let source = cold(vec![TableProviderFilterPushDown::Unsupported], vec![]);
        let ctx = context();
        ctx.register_table("events", admitted(Arc::clone(&source)))
            .unwrap();
        let batches = ctx
            .sql(&format!(
                "SELECT value FROM events WHERE value={target} LIMIT 1"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let values: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(values, vec![target]);
        let calls = source.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert!(calls[0].filters.is_empty());
        assert_eq!(calls[0].limit, None);
    }
}
fn volatile_counter(counter: Arc<AtomicUsize>) -> datafusion::logical_expr::ScalarUDF {
    create_udf(
        "counted_value",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Volatile,
        Arc::new(move |args| {
            let rows = match &args[0] {
                datafusion::logical_expr::ColumnarValue::Array(array) => array.len(),
                datafusion::logical_expr::ColumnarValue::Scalar(_) => 1,
            };
            counter.fetch_add(rows, Ordering::SeqCst);
            Ok(args[0].clone())
        }),
    )
}
#[tokio::test]
async fn fla193_admitted_volatile_is_residual_only_even_direct_scan() {
    let counter = Arc::new(AtomicUsize::new(0));
    let expr = volatile_counter(Arc::clone(&counter))
        .call(vec![col("value")])
        .gt_eq(lit(0_i64));
    let source = Arc::new(RecordingCold {
        memory: memory(&[0, 7]),
        capabilities: vec![],
        accepted: vec![],
        calls: Mutex::new(vec![]),
        capability_error: true,
    });
    let provider = admitted(Arc::clone(&source));
    assert_eq!(
        provider.supports_filters_pushdown(&[&expr]).unwrap(),
        vec![TableProviderFilterPushDown::Unsupported]
    );
    provider
        .scan(&context().state(), None, &[expr], Some(1))
        .await
        .unwrap();
    assert_eq!(
        *source.calls.lock().unwrap(),
        vec![Call {
            filters: vec![],
            limit: None,
            projection: None
        }]
    );
    assert_eq!(counter.load(Ordering::SeqCst), 0);
}
#[tokio::test]
async fn fla193_admitted_volatile_evaluation_matches_residual_baseline() {
    let mut counts = vec![];
    for use_admitted in [false, true] {
        let counter = Arc::new(AtomicUsize::new(0));
        let ctx = context();
        ctx.register_udf(volatile_counter(Arc::clone(&counter)));
        let provider: Arc<dyn TableProvider> = if use_admitted {
            admitted(cold(vec![TableProviderFilterPushDown::Unsupported], vec![]))
        } else {
            Arc::new(memory(&[0, 7, 0, 9]))
        };
        ctx.register_table("events", provider).unwrap();
        let plan = ctx
            .sql("SELECT value FROM events WHERE counted_value(value)>=0")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        fn has_filter(plan: &Arc<dyn ExecutionPlan>) -> bool {
            plan.downcast_ref::<datafusion::physical_plan::filter::FilterExec>()
                .is_some()
                || plan.children().iter().any(|child| has_filter(child))
        }
        assert!(
            has_filter(&plan),
            "volatile predicate needs an exact local residual"
        );
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
        counts.push(counter.load(Ordering::SeqCst));
    }
    assert_eq!(
        counts,
        vec![4, 4],
        "count rows evaluated, independent of vectorized invocation sizes"
    );
}
#[derive(Debug)]
struct Clock(AtomicU64);
impl ReaderClock for Clock {
    fn now_ns(&self) -> std::result::Result<u64, ReadLifetimeError> {
        Ok(self.0.load(Ordering::SeqCst))
    }
}
#[tokio::test]
async fn fla193_admitted_terminal_lifetime_prevents_child_scan() {
    for cancel in [false, true] {
        let clock = Arc::new(Clock(AtomicU64::new(1)));
        let lifetime = ReadLifetime::with_clock(Duration::from_secs(1), clock.clone()).unwrap();
        let ctx = SessionContext::new_with_config(
            SessionConfig::new().with_extension(Arc::clone(&lifetime)),
        );
        if cancel {
            lifetime.cancel();
        } else {
            clock.0.store(2_000_000_001, Ordering::SeqCst);
        }
        let source = cold(vec![TableProviderFilterPushDown::Unsupported], vec![]);
        let error = admitted(Arc::clone(&source))
            .scan(&ctx.state(), None, &[], None)
            .await
            .unwrap_err();
        let expected = if cancel {
            ReadLifetimeError::Cancelled
        } else {
            ReadLifetimeError::DeadlineExceeded
        };
        assert!(
            matches!(error, DataFusionError::External(inner) if inner.downcast_ref::<ReadLifetimeError>() == Some(&expected))
        );
        assert!(source.calls.lock().unwrap().is_empty());
    }
}
