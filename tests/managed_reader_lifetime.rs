// SPDX-License-Identifier: Apache-2.0
//! Observable library, provider, HTTP, and Flight lifetime boundaries.
#[path = "../src/flight_sql.rs"]
pub mod flight_sql;
#[path = "../src/http_api.rs"]
pub mod http_api;

use anyhow::{Context as _, Result};
use arrow_flight::{
    FlightDescriptor, Ticket,
    sql::{CommandStatementQuery, TicketStatementQuery, server::FlightSqlService},
};
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use datafusion::{
    arrow::{
        array::{Int64Array, RecordBatch},
        datatypes::{DataType, Field, Schema, SchemaRef},
    },
    catalog::{SchemaProvider, Session, TableProvider},
    common::DataFusionError,
    datasource::MemTable,
    logical_expr::{Expr, TableType},
    physical_plan::ExecutionPlan,
    prelude::{SessionConfig, SessionContext},
};
use futures::StreamExt;
use rust_olap::{
    managed_query::{ManagedQuery, QuerySettings},
    read_lifetime::{ReadLifetime, ReadLifetimeError, ReaderClock},
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tower::ServiceExt;

#[derive(Debug, Default)]
struct Clock(AtomicU64);
impl ReaderClock for Clock {
    fn now_ns(&self) -> std::result::Result<u64, ReadLifetimeError> {
        Ok(self.0.load(Ordering::SeqCst))
    }
}
fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]))
}
fn batch(rows: usize) -> RecordBatch {
    RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(vec![7; rows]))]).unwrap()
}
fn memory(rows: usize, batches: usize) -> MemTable {
    MemTable::try_new(schema(), vec![vec![batch(rows); batches]]).unwrap()
}
fn settings(timeout: Duration) -> SessionConfig {
    SessionConfig::new().with_extension(Arc::new(QuerySettings {
        timeout,
        managed_gc: true,
    }))
}
fn is_deadline(error: &anyhow::Error) -> bool {
    error.chain().any(|error| {
        error.downcast_ref::<ReadLifetimeError>() == Some(&ReadLifetimeError::DeadlineExceeded)
    })
}
fn is_missing(error: &DataFusionError) -> bool {
    match error {
        DataFusionError::External(error) => {
            error.downcast_ref::<ReadLifetimeError>() == Some(&ReadLifetimeError::MissingLifetime)
        }
        _ => false,
    }
}
fn injected_query(clock: Arc<Clock>, duration: Duration) -> ManagedQuery {
    let lifetime = ReadLifetime::with_clock(duration, clock).unwrap();
    let ctx =
        SessionContext::new_with_config(settings(duration).with_extension(Arc::clone(&lifetime)));
    ManagedQuery { ctx, lifetime }
}
async fn native_context(
    directory: &std::path::Path,
) -> Result<(SessionContext, Arc<rust_olap::schema_provider::OlapSchema>)> {
    let mut catalog = rust_olap::catalog::Catalog::load(directory)?;
    catalog.create_table("items", schema())?;
    catalog.set_reader_policy(
        &rust_olap::read_lifetime::ReaderPolicy::production_defaults(
            "native-library-policy".into(),
        )?,
    )?;
    let native = Arc::new(rust_olap::schema_provider::OlapSchema::new(
        Arc::new(RwLock::new(catalog)),
        Arc::new(rust_olap::index_cache::InvertedIndexCache::new(0)),
        Arc::new(rust_olap::index_cache::BloomFilterCache::new(0)),
        None,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    ));
    let sink = rust_olap::iceberg_sink::IcebergSink::open_writer_warehouse(
        directory, None, "flaredb", None,
    )
    .await?;
    let ctx = SessionContext::new_with_config(
        settings(Duration::from_secs(30)).with_extension(Arc::new(sink)),
    );
    ctx.catalog("datafusion")
        .context("default catalog missing")?
        .register_schema("public", native.clone())?;
    Ok((ctx, native))
}

#[tokio::test]
async fn native_library_override_cannot_exceed_persisted_q() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let (ctx, _) = native_context(directory.path()).await?;
    let query = ManagedQuery::begin(&ctx, Some(Duration::from_secs(60))).await?;
    let error = query.collect("SELECT * FROM items").await.unwrap_err();
    assert!(format!("{error:#}").contains("timeout"), "{error:#}");
    let bounded = ManagedQuery::begin(&ctx, Some(Duration::from_secs(1))).await?;
    assert_eq!(
        bounded
            .collect("SELECT * FROM items")
            .await?
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        0
    );
    Ok(())
}

#[tokio::test]
async fn managed_native_provider_owns_policy_in_plain_contexts() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let (_, native) = native_context(directory.path()).await?;
    let provider = native
        .table("items")
        .await?
        .context("native provider missing")?;
    // No QuerySettings extension is present in either public caller context.
    let plain = SessionContext::new();
    plain.register_table("items", provider.clone())?;
    let error = plain
        .sql("SELECT * FROM items")
        .await?
        .collect()
        .await
        .unwrap_err();
    assert!(is_missing(&error), "{error}");
    let oversized = ReadLifetime::new(Duration::from_secs(60))?;
    let oversized_ctx =
        SessionContext::new_with_config(SessionConfig::new().with_extension(oversized));
    oversized_ctx.register_table("items", provider.clone())?;
    let error = oversized_ctx
        .sql("SELECT * FROM items")
        .await?
        .collect()
        .await
        .unwrap_err();
    assert!(
        is_missing(&error),
        "original admission is required: {error}"
    );
    let aggregate = plain
        .sql("SELECT COUNT(*) FROM items")
        .await?
        .collect()
        .await
        .unwrap_err();
    assert!(is_missing(&aggregate), "aggregate bypass: {aggregate}");
    Ok(())
}

#[derive(Debug)]
struct CaptureProvider {
    source: MemTable,
    seen: Arc<Mutex<Vec<Arc<ReadLifetime>>>>,
    clock: Arc<Clock>,
    cost_ns: u64,
}
#[async_trait::async_trait]
impl TableProvider for CaptureProvider {
    fn schema(&self) -> SchemaRef {
        self.source.schema()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let lifetime = state
            .config()
            .get_extension::<ReadLifetime>()
            .context("explicit query token missing")
            .map_err(|error| DataFusionError::External(error.into()))?;
        lifetime.check()?;
        self.seen.lock().unwrap().push(lifetime);
        self.clock.0.fetch_add(self.cost_ns, Ordering::SeqCst);
        self.source.scan(state, projection, filters, limit).await
    }
}
#[tokio::test]
async fn aliases_receive_one_explicit_query_token() -> Result<()> {
    let clock = Arc::new(Clock::default());
    let query = injected_query(Arc::clone(&clock), Duration::from_nanos(1000));
    let seen = Arc::new(Mutex::new(Vec::new()));
    query.ctx.register_table(
        "items",
        Arc::new(CaptureProvider {
            source: memory(1, 1),
            seen: Arc::clone(&seen),
            clock,
            cost_ns: 0,
        }),
    )?;
    let rows = query
        .collect("SELECT a.value FROM items a JOIN items b ON a.value = b.value")
        .await?;
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let tokens = seen.lock().unwrap();
    assert!(tokens.len() >= 2, "both self-join scans were observed");
    assert!(
        tokens
            .iter()
            .all(|token| Arc::ptr_eq(token, &query.lifetime))
    );
    Ok(())
}
#[tokio::test]
async fn two_tables_spend_the_same_nonrenewable_deadline() -> Result<()> {
    let clock = Arc::new(Clock::default());
    let query = injected_query(Arc::clone(&clock), Duration::from_nanos(100));
    let seen = Arc::new(Mutex::new(Vec::new()));
    for name in ["left_items", "right_items"] {
        query.ctx.register_table(
            name,
            Arc::new(CaptureProvider {
                source: memory(1, 1),
                seen: Arc::clone(&seen),
                clock: Arc::clone(&clock),
                cost_ns: 60,
            }),
        )?;
    }
    let error = query
        .collect("SELECT a.value FROM left_items a JOIN right_items b ON a.value=b.value")
        .await
        .unwrap_err();
    assert!(is_deadline(&error));
    let tokens = seen.lock().unwrap();
    assert_eq!(tokens.len(), 2);
    assert!(
        tokens
            .iter()
            .all(|token| Arc::ptr_eq(token, &query.lifetime))
    );
    Ok(())
}
#[tokio::test]
async fn library_late_plan_execution_preserves_typed_deadline() -> Result<()> {
    let clock = Arc::new(Clock::default());
    let query = injected_query(Arc::clone(&clock), Duration::from_nanos(100));
    let physical = query.plan(query.sql("SELECT 7 AS value").await?).await?;
    clock.0.store(100, Ordering::SeqCst);
    let error = datafusion::physical_plan::collect(Arc::clone(&physical), query.ctx.task_ctx())
        .await
        .unwrap_err();
    assert!(is_deadline(&error.into()));
    let fresh = SessionContext::new_with_config(settings(Duration::from_secs(1)));
    let fresh_token = ReadLifetime::new(Duration::from_secs(1))?;
    let fresh = fresh.state().config().clone().with_extension(fresh_token);
    let task = Arc::new(datafusion::execution::TaskContext::default().with_session_config(fresh));
    let error = datafusion::physical_plan::collect(physical, task)
        .await
        .unwrap_err();
    assert!(
        is_deadline(&error.into()),
        "fresh TaskContext cannot renew a prepared physical plan"
    );
    Ok(())
}
#[tokio::test]
async fn direct_managed_segment_provider_requires_an_enforced_token() -> Result<()> {
    let table = rust_olap::table_provider::SegmentTable::new(
        schema(),
        Vec::new(),
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(16)),
    );
    let ctx = SessionContext::new_with_config(settings(Duration::from_secs(1)));
    let error = table.scan(&ctx.state(), None, &[], None).await.unwrap_err();
    assert!(is_missing(&error));
    let unmanaged = SessionContext::new_with_config(
        settings(Duration::from_secs(1)).with_extension(ReadLifetime::unmanaged()),
    );
    let error = table
        .scan(&unmanaged.state(), None, &[], None)
        .await
        .unwrap_err();
    assert!(
        is_missing(&error),
        "explicit unmanaged fixtures cannot bypass managed GC admission"
    );
    let bounded = SessionContext::new_with_config(
        settings(Duration::from_secs(1)).with_extension(ReadLifetime::new(Duration::from_secs(1))?),
    );
    table.scan(&bounded.state(), None, &[], None).await?;
    Ok(())
}

#[derive(Debug)]
struct DelayedSchema {
    delay: Duration,
    source: Arc<MemTable>,
}
#[async_trait::async_trait]
impl SchemaProvider for DelayedSchema {
    fn table_names(&self) -> Vec<String> {
        vec!["items".into()]
    }
    fn table_exist(&self, name: &str) -> bool {
        name == "items"
    }
    async fn table(
        &self,
        name: &str,
    ) -> datafusion::common::Result<Option<Arc<dyn TableProvider>>> {
        tokio::time::sleep(self.delay).await;
        Ok((name == "items").then(|| Arc::clone(&self.source) as Arc<dyn TableProvider>))
    }
}
fn delayed_context(timeout: Duration, delay: Duration) -> Result<SessionContext> {
    let ctx = SessionContext::new_with_config(settings(timeout));
    ctx.catalog("datafusion")
        .context("default catalog")?
        .register_schema(
            "public",
            Arc::new(DelayedSchema {
                delay,
                source: Arc::new(memory(1, 1)),
            }),
        )?;
    Ok(ctx)
}
#[tokio::test]
async fn http_catalog_admission_timeout_returns_408() -> Result<()> {
    let timeout = Duration::from_millis(30);
    let ctx = delayed_context(timeout, Duration::from_millis(100))?;
    let directory = tempfile::tempdir()?;
    let state = http_api::AppState {
        ctx,
        catalog: Arc::new(RwLock::new(rust_olap::catalog::Catalog::load(
            directory.path(),
        )?)),
        start_time: Instant::now(),
        ingestion_health: Arc::new(RwLock::new(HashMap::new())),
        task_health: Arc::new(RwLock::new(HashMap::new())),
        recovery: rust_olap::health::new_recovery_registry(),
        query_timeout: timeout,
        metrics_handle: None,
    };
    let response = http_api::create_router(state)
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/query/sql")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"sql":"SELECT value FROM items"}"#))?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
    Ok(())
}
fn statement(sql: &str) -> CommandStatementQuery {
    CommandStatementQuery {
        query: sql.into(),
        transaction_id: None,
    }
}
fn ticket(sql: &str) -> TicketStatementQuery {
    TicketStatementQuery {
        statement_handle: sql.as_bytes().to_vec().into(),
    }
}
#[tokio::test]
async fn flight_info_schema_discovery_has_its_own_deadline() -> Result<()> {
    let service = flight_sql::FlareFlightSqlService::new(
        delayed_context(Duration::from_millis(30), Duration::from_millis(100))?,
        None,
    );
    let error = service
        .get_flight_info_statement(
            statement("SELECT value FROM items"),
            tonic::Request::new(FlightDescriptor::default()),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    Ok(())
}
/// Budget for the Flight lifecycle tests below.
///
/// The service starts its deadline inside `ManagedQuery::begin`, so catalog
/// admission, planning and the first poll all spend it, and the tests cannot
/// move that start (the service builds its own clock). Expiry is forced by
/// sleeping past the budget, which scheduler noise can only lengthen; the
/// fragile side is the work that must finish *inside* a budget. A cold
/// unoptimised first query costs about 20 ms and a descheduled CI thread can
/// stall for more, so a 50 or 100 ms budget failed before the phase under test.
/// One second leaves roughly forty times the measured setup cost.
const FLIGHT_BUDGET: Duration = Duration::from_secs(1);
/// Sleep past the budget so expiry never depends on timer precision.
const EXPIRY_MARGIN: Duration = Duration::from_millis(50);

#[tokio::test]
async fn flight_doget_starts_a_fresh_execution_after_flightinfo_expires() -> Result<()> {
    let timeout = FLIGHT_BUDGET;
    let service = flight_sql::FlareFlightSqlService::new(
        SessionContext::new_with_config(settings(timeout)),
        None,
    );
    let info = service
        .get_flight_info_statement(
            statement("SELECT 7 AS value"),
            tonic::Request::new(FlightDescriptor::default()),
        )
        .await?;
    assert_eq!(info.get_ref().endpoint.len(), 1);
    tokio::time::sleep(timeout + EXPIRY_MARGIN).await;
    let mut stream = service
        .do_get_statement(
            ticket("SELECT 7 AS value"),
            tonic::Request::new(Ticket::default()),
        )
        .await?
        .into_inner();
    let mut messages = 0;
    while let Some(message) = stream.next().await {
        message?;
        messages += 1;
    }
    assert!(
        messages >= 2,
        "fresh DoGet emits schema and data after FlightInfo discovery deadline"
    );
    Ok(())
}
#[tokio::test]
async fn flight_partial_stream_reports_deadline_after_backpressure() -> Result<()> {
    let timeout = FLIGHT_BUDGET;
    let ctx = SessionContext::new_with_config(settings(timeout));
    ctx.register_table("items", Arc::new(memory(8192, 4)))?;
    let service = flight_sql::FlareFlightSqlService::new(ctx, None);
    let mut stream = service
        .do_get_statement(
            ticket("SELECT value FROM items"),
            tonic::Request::new(Ticket::default()),
        )
        .await?
        .into_inner();
    let schema = stream.next().await.context("Flight schema")??;
    assert!(!schema.data_header.is_empty());
    let first = stream.next().await.context("Flight partial batch")??;
    assert!(!first.data_body.is_empty());
    tokio::time::sleep(timeout + EXPIRY_MARGIN).await;
    let error = stream
        .next()
        .await
        .context("expired stream ended successfully")?
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    Ok(())
}

#[tokio::test]
async fn managed_admission_preserves_default_catalog_and_information_schema() -> Result<()> {
    let ctx = SessionContext::new_with_config(
        settings(Duration::from_secs(1)).with_information_schema(true),
    );
    ctx.register_table("items", Arc::new(memory(3, 1)))?;
    let query = ManagedQuery::begin(&ctx, None).await?;
    let rows = query.collect("SELECT value FROM items").await?;
    assert_eq!(
        rows.iter().map(RecordBatch::num_rows).sum::<usize>(),
        3,
        "admission must preserve registered public tables"
    );
    let metadata = query.collect(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'items'",
    ).await?;
    assert_eq!(
        metadata.iter().map(RecordBatch::num_rows).sum::<usize>(),
        1,
        "information_schema must describe the admitted catalog"
    );
    Ok(())
}

#[tokio::test]
async fn managed_admission_preserves_custom_default_catalog_and_schema() -> Result<()> {
    let ctx = SessionContext::new_with_config(
        settings(Duration::from_secs(1))
            .with_default_catalog_and_schema("tenant", "analytics")
            .with_information_schema(true),
    );
    ctx.register_table("items", Arc::new(memory(3, 1)))?;
    let query = ManagedQuery::begin(&ctx, None).await?;
    let config = query.ctx.copied_config();
    assert_eq!(config.options().catalog.default_catalog, "tenant");
    assert_eq!(config.options().catalog.default_schema, "analytics");
    let rows = query.collect("SELECT value FROM items").await?;
    assert_eq!(
        rows.iter().map(RecordBatch::num_rows).sum::<usize>(),
        3,
        "unqualified lookup must retain the configured default namespace"
    );
    let metadata = query.collect(
        "SELECT table_name FROM information_schema.tables WHERE table_catalog = 'tenant' AND table_schema = 'analytics' AND table_name = 'items'",
    ).await?;
    assert_eq!(
        metadata.iter().map(RecordBatch::num_rows).sum::<usize>(),
        1,
        "information_schema must describe the custom admitted namespace"
    );
    Ok(())
}
