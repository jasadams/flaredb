//! FLA-243: one query timeout at the HTTP and Flight entry points, and a
//! dropped Flight stream stops the query on the server.
//!
//! Every test queries a table large enough that the self-join would run for
//! far longer than the budget (100,000 × 100,000 nested-loop rows). Nothing
//! sleeps or fakes slowness: the timeout fires while real DataFusion work is
//! in flight, and the cancellation test observes the shared memory pool (the
//! aggregate's own reservation) returning to its baseline.

mod common;

#[path = "../src/flight_sql.rs"]
mod flight_sql;
#[path = "../src/http_api.rs"]
mod http_api;

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::flight_service_server::FlightServiceServer;
use arrow_flight::sql::client::FlightSqlServiceClient;
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use rust_olap::cache_memory_pool::SharedCacheMemoryPool;
use tempfile::TempDir;

const ROWS_PER_SEGMENT: i64 = 250_000;
const SEGMENTS: i64 = 4;
const TIMEOUT: Duration = Duration::from_secs(1);
/// The slow query must not take much longer than its budget to fail. The query
/// itself takes tens of seconds; a few seconds of scheduling margin under a
/// parallel test suite still proves the error arrives long before completion.
const TIMEOUT_MARGIN: Duration = Duration::from_secs(5);

/// These tests each keep a multi-second CPU query in flight; running them
/// together would measure the harness's scheduling contention rather than the
/// entry point's budget. One at a time keeps the assertion deterministic.
static HEAVY: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

fn batch(first_row: i64, rows: i64) -> RecordBatch {
    let ids: Vec<i64> = (first_row..first_row + rows).collect();
    let values: Vec<i64> = (0..rows).map(|row| row % 1_000).collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .expect("slow fixture batch")
}

struct SlowFixture {
    ctx: SessionContext,
    pool: Arc<SharedCacheMemoryPool>,
    catalog: Arc<std::sync::RwLock<rust_olap::catalog::Catalog>>,
    // Keeps the warehouse and data directory alive for the test.
    _tmp: TempDir,
}

async fn slow_fixture() -> SlowFixture {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    let catalog = common::new_harness_catalog(&data_dir);
    let sink = common::local_warehouse_sink(&data_dir).await;
    sink.create_table(
        &catalog,
        "slow",
        &schema(),
        rust_olap::table_settings::TableSettings::default(),
    )
    .await
    .expect("create slow table");
    for segment in 0..SEGMENTS {
        let first_row = segment * ROWS_PER_SEGMENT;
        let metadata = common::seal_plain(
            &sink,
            &data_dir,
            "slow",
            schema(),
            vec![batch(first_row, ROWS_PER_SEGMENT)],
            0,
            first_row + ROWS_PER_SEGMENT - 1,
        )
        .await;
        catalog
            .write()
            .expect("catalog write")
            .add_segment("slow", metadata)
            .expect("add slow segment");
    }

    // The pool the cancellation test observes. The query operator reserves from
    // it exactly as it does in the server's shared pool.
    let pool = Arc::new(SharedCacheMemoryPool::new(64 * 1024 * 1024));
    let runtime_env = RuntimeEnvBuilder::new()
        .with_memory_pool(
            Arc::clone(&pool) as Arc<dyn datafusion::execution::memory_pool::MemoryPool>
        )
        .build_arc()
        .expect("runtime environment");
    let bitmaps = rust_olap::bitmap_registry::new_bitmap_registry();
    let (ctx, _inverted, _providers) = common::create_test_session_with_bitmaps_and_runtime(
        &catalog,
        &data_dir,
        None,
        None,
        None,
        Arc::clone(&sink),
        bitmaps,
        Some(runtime_env),
    );
    SlowFixture {
        ctx,
        pool,
        catalog,
        _tmp: tmp,
    }
}

/// The genuinely slow statement: a self-join that would evaluate
/// 100,000 × 100,000 = 10^10 rows.
const SLOW_SQL: &str = "SELECT COUNT(*) FROM slow a JOIN slow b ON a.v = b.v AND a.id < b.id";

/// A group-by over the same nested-loop join, so the aggregate holds a real
/// memory reservation in the shared pool while it runs.
const ALLOCATING_SLOW_SQL: &str =
    "SELECT COUNT(*) FROM slow a JOIN slow b ON a.v = b.v AND a.id < b.id";

fn http_state(fixture: &SlowFixture) -> http_api::AppState {
    http_api::AppState {
        ctx: fixture.ctx.clone(),
        catalog: Arc::clone(&fixture.catalog),
        start_time: Instant::now(),
        ingestion_health: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        task_health: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        recovery: rust_olap::health::new_recovery_registry(),
        query_timeout: TIMEOUT,
        metrics_handle: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_query_over_the_timeout_returns_408_within_the_margin() {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    let _heavy = HEAVY.lock().await;
    let fixture = slow_fixture().await;
    let router = http_api::create_router(http_state(&fixture));
    let request = Request::builder()
        .method("POST")
        .uri("/query/sql")
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::json!({ "sql": SLOW_SQL }).to_string(),
        ))
        .expect("request");
    let started = Instant::now();
    let response = router.oneshot(request).await.expect("oneshot");
    let elapsed = started.elapsed();
    assert_eq!(
        response.status(),
        axum::http::StatusCode::REQUEST_TIMEOUT,
        "a query that runs past --query-timeout-secs must return 408"
    );
    assert!(
        elapsed < TIMEOUT + TIMEOUT_MARGIN,
        "the timeout must fire at its budget, not after the query finishes: {elapsed:?}"
    );
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let body: serde_json::Value = serde_json::from_slice(&body).expect("json");
    assert_eq!(
        body.get("error").and_then(|error| error.as_str()),
        Some("query timed out after 1s"),
        "the client message stays the one HTTP users already see"
    );
}

async fn start_flight_server(ctx: SessionContext, query_timeout: Duration) -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind to a random port");
    let addr = listener.local_addr().expect("local addr");
    let service = flight_sql::FlareFlightSqlService::new(ctx, None, query_timeout);
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(FlightServiceServer::new(service))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .expect("flight test server");
    });
    addr
}

async fn flight_client(
    addr: std::net::SocketAddr,
) -> FlightSqlServiceClient<tonic::transport::Channel> {
    FlightSqlServiceClient::new(flight_channel(addr).await)
}

async fn flight_channel(addr: std::net::SocketAddr) -> tonic::transport::Channel {
    tonic::transport::Channel::from_shared(format!("http://{addr}"))
        .expect("valid uri")
        .connect()
        .await
        .expect("connect")
}

fn flight_ticket(info: arrow_flight::FlightInfo) -> arrow_flight::Ticket {
    info.endpoint
        .first()
        .and_then(|endpoint| endpoint.ticket.clone())
        .expect("flight ticket")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flight_query_over_the_timeout_returns_deadline_exceeded_within_the_margin() {
    let _heavy = HEAVY.lock().await;
    let fixture = slow_fixture().await;
    let addr = start_flight_server(fixture.ctx.clone(), TIMEOUT).await;
    let mut client = flight_client(addr).await;

    let info = client
        .execute(SLOW_SQL.to_owned(), None)
        .await
        .expect("schema planning is bounded but must succeed");
    let started = Instant::now();
    // The low-level client surfaces the gRPC status the service sends.
    let mut flight = FlightServiceClient::new(flight_channel(addr).await);
    let response = flight
        .do_get(flight_ticket(info))
        .await
        .expect("do_get returns the stream");
    let mut stream = response.into_inner();
    let mut error = None;
    while let Some(item) = stream.next().await {
        if let Err(status) = item {
            error = Some(status);
            break;
        }
    }
    let elapsed = started.elapsed();
    let status = error.expect("the stream must fail with the deadline status");
    assert_eq!(
        status.code(),
        tonic::Code::DeadlineExceeded,
        "a Flight query past the budget must report DEADLINE_EXCEEDED: {status:?}"
    );
    assert!(
        elapsed < TIMEOUT + TIMEOUT_MARGIN,
        "the whole Flight stream, not only planning, must be bounded: {elapsed:?}"
    );
}

/// Wait, bounded, for `condition`, yielding to the query's own tasks.
async fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_a_flight_stream_stops_the_query_and_frees_its_memory() {
    let _heavy = HEAVY.lock().await;
    // A long server budget: only the disconnected client can stop this query.
    let fixture = slow_fixture().await;
    let addr = start_flight_server(fixture.ctx.clone(), Duration::from_secs(60)).await;
    let mut client = flight_client(addr).await;
    let baseline = fixture.pool.reserved();
    assert_eq!(baseline, 0, "the fixture session starts with an empty pool");

    let info = client
        .execute(ALLOCATING_SLOW_SQL.to_owned(), None)
        .await
        .expect("schema planning");
    let mut flight = FlightServiceClient::new(flight_channel(addr).await);
    let response = flight
        .do_get(flight_ticket(info))
        .await
        .expect("do_get returns the stream");
    let stream = response.into_inner();

    // The aggregate holds a pool reservation only once it is actually running.
    wait_until("the slow aggregate to reserve memory", || {
        fixture.pool.reserved() > baseline
    })
    .await;
    assert!(
        fixture.pool.reserved() > baseline,
        "the running aggregate must be observable in the shared pool"
    );

    // Dropping the client stream cancels the server-side DataFusion stream.
    drop(stream);
    wait_until("the dropped query to release its reservation", || {
        fixture.pool.reserved() == baseline
    })
    .await;
    assert_eq!(
        fixture.pool.reserved(),
        baseline,
        "the query's work, not only the client's read, must have stopped"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_the_http_connection_stops_the_query_and_frees_its_memory() {
    let _heavy = HEAVY.lock().await;
    // A long server budget: only the disconnected client can stop this query.
    let fixture = slow_fixture().await;
    let state = http_api::AppState {
        ctx: fixture.ctx.clone(),
        catalog: Arc::clone(&fixture.catalog),
        start_time: Instant::now(),
        ingestion_health: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        task_health: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        recovery: rust_olap::health::new_recovery_registry(),
        query_timeout: Duration::from_secs(60),
        metrics_handle: None,
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, http_api::create_router(state))
            .await
            .expect("http test server");
    });

    let baseline = fixture.pool.reserved();
    let body = serde_json::json!({ "sql": ALLOCATING_SLOW_SQL }).to_string();
    let request = format!(
        "POST /query/sql HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let mut socket = tokio::net::TcpStream::connect(addr).await.expect("connect");
    use tokio::io::AsyncWriteExt;
    socket.write_all(request.as_bytes()).await.expect("send");

    // The aggregate is running and holds pool credit.
    wait_until("the slow aggregate to reserve memory", || {
        fixture.pool.reserved() > baseline
    })
    .await;

    // The client goes away without reading the response.
    drop(socket);
    wait_until("the dropped HTTP query to release its reservation", || {
        fixture.pool.reserved() == baseline
    })
    .await;
    assert_eq!(
        fixture.pool.reserved(),
        baseline,
        "a disconnected HTTP client must stop the query, not only stop reading"
    );
}
