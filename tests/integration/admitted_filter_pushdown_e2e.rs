//! FLA-193: the frozen view a query reads over sealed segments and rows in
//! memory keeps an exact filter above both, applies no limit under a filter, and
//! evaluates a volatile predicate only in that filter.
//!
//! `managed_point_filter_pushdown` covers the same contract against Bloom
//! filters and point lookups.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::logical_expr::{TableProviderFilterPushDown, Volatility, create_udf};
use datafusion::physical_plan::{ExecutionPlan, displayable};
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use rust_olap::ingestion::live_table::LiveTable;
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::parquet_segment::ParquetSegment;
use rust_olap::table_provider::FlareTable;
use tempfile::TempDir;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]))
}

fn batch(values: &[i64]) -> RecordBatch {
    RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(values.to_vec()))]).unwrap()
}

/// A live table frozen as a statement reads it: the sealed rows `[0, 7]` and the
/// rows `[0, 9]` in memory.
fn frozen() -> (TempDir, Arc<FlareTable>) {
    let directory = TempDir::new().unwrap();
    let file = directory.path().join("data.parquet");
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&file).unwrap(), schema(), None)
            .unwrap();
    writer.write(&batch(&[0, 7])).unwrap();
    writer.close().unwrap();
    let sealed = Arc::new(ParquetSegment::with_index_cache_and_location(
        directory.path().to_path_buf(),
        schema(),
        None,
        None,
        2,
        Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(0)),
        None,
        None,
        None,
        file.to_string_lossy().into_owned(),
        std::fs::metadata(&file).unwrap().len(),
    ));
    let hot = Arc::new(MutableSegment::new(schema(), 0, 0));
    hot.append(batch(&[0, 9]), 1).unwrap();
    let cache = Arc::new(ParquetMetadataCache::new(0));
    let live = LiveTable::new(
        schema(),
        vec![sealed],
        Arc::new(RwLock::new(vec![hot])),
        Arc::clone(&cache),
    )
    .unwrap();
    let snapshot = live.snapshot().unwrap();
    (directory, Arc::new(FlareTable::over(snapshot, cache)))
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
async fn values(ctx: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> Vec<i64> {
    datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .unwrap()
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
        .collect()
}

fn context() -> SessionContext {
    SessionContext::new_with_config(SessionConfig::new())
}

#[tokio::test]
async fn fla193_admitted_nonvolatile_is_inexact() {
    let (_directory, provider) = frozen();
    let filter = col("value").eq(lit(7_i64));
    assert_eq!(
        provider.supports_filters_pushdown(&[&filter]).unwrap(),
        vec![TableProviderFilterPushDown::Inexact]
    );
}

#[tokio::test]
async fn fla193_admitted_filtered_scan_takes_no_limit() {
    let (_directory, provider) = frozen();
    let ctx = context();
    let filter = col("value").eq(lit(9_i64));
    let plan = provider
        .scan(&ctx.state(), None, &[filter], Some(1))
        .await
        .unwrap();
    let shown = displayable(plan.as_ref()).indent(true).to_string();
    assert!(
        !shown.contains("limit="),
        "no source may stop early: {shown}"
    );
}

#[tokio::test]
async fn fla193_admitted_unfiltered_limit_is_preserved() {
    let (_directory, provider) = frozen();
    let ctx = context();
    let plan = provider
        .scan(&ctx.state(), None, &[], Some(1))
        .await
        .unwrap();
    let shown = displayable(plan.as_ref()).indent(true).to_string();
    assert_eq!(
        shown.matches("limit=1").count() + shown.matches("fetch=1").count(),
        2,
        "both sources stop at the limit: {shown}"
    );
}

#[tokio::test]
async fn fla193_admitted_late_cold_and_hot_matches_keep_upper_residual() {
    for target in [7_i64, 9] {
        let (_directory, provider) = frozen();
        let ctx = context();
        ctx.register_table("events", provider).unwrap();
        let plan = ctx
            .sql(&format!(
                "SELECT value FROM events WHERE value={target} LIMIT 1"
            ))
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        assert_eq!(values(&ctx, plan).await, vec![target]);
    }
}

#[tokio::test]
async fn fla193_admitted_volatile_is_residual_only_even_direct_scan() {
    let (_directory, provider) = frozen();
    let counter = Arc::new(AtomicUsize::new(0));
    let expr = volatile_counter(Arc::clone(&counter))
        .call(vec![col("value")])
        .gt_eq(lit(0_i64));
    assert_eq!(
        provider.supports_filters_pushdown(&[&expr]).unwrap(),
        vec![TableProviderFilterPushDown::Unsupported]
    );
    let ctx = context();
    let plan = provider
        .scan(&ctx.state(), None, &[expr], Some(1))
        .await
        .unwrap();
    let mut rows = values(&ctx, plan).await;
    rows.sort_unstable();
    assert_eq!(rows, vec![0, 0, 7, 9]);
    assert_eq!(counter.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn fla193_admitted_volatile_evaluation_matches_residual_baseline() {
    let (_directory, provider) = frozen();
    let counter = Arc::new(AtomicUsize::new(0));
    let ctx = context();
    ctx.register_udf(volatile_counter(Arc::clone(&counter)));
    ctx.register_table("events", provider).unwrap();
    let plan = ctx
        .sql("SELECT value FROM events WHERE counted_value(value)>=0")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    assert_eq!(values(&ctx, plan).await.len(), 4);
    assert_eq!(
        counter.load(Ordering::SeqCst),
        4,
        "count rows evaluated, independent of vectorized invocation sizes"
    );
}
