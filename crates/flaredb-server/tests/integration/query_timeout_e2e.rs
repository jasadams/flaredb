//! FLA-243: one query timeout at the HTTP and Flight entry points, and a
//! dropped Flight stream stops the query on the server.
//!
//! Every test queries a table large enough that the hash join runs for over ten
//! seconds unbounded in fast-test (measured 12.6 s for the count query and
//! 33.4 s for the allocating one). Nothing sleeps or fakes slowness: the
//! timeout fires while real DataFusion work is in flight, and the cancellation
//! test observes the shared memory pool (the aggregate's own reservation)
//! returning to its baseline.

use crate::common;

use crate::flight_sql;
use crate::http_api;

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
use flaredb_engine::cache_memory_pool::SharedCacheMemoryPool;
use futures::{StreamExt, TryStreamExt};
use tempfile::TempDir;

/// Four segments of half a million rows: the hash join below runs for over ten
/// seconds unbounded in fast-test.
const ROWS_PER_SEGMENT: i64 = 500_000;
const SEGMENTS: i64 = 4;
const TIMEOUT: Duration = Duration::from_secs(1);
/// The slow query runs tens of seconds unbounded; the error must arrive at the
/// budget, not after the query finishes.
const TIMEOUT_MARGIN: Duration = Duration::from_secs(2);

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
    catalog: Arc<std::sync::RwLock<flaredb_engine::catalog::Catalog>>,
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
        flaredb_engine::table_settings::TableSettings::default(),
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
    let pool = Arc::new(SharedCacheMemoryPool::new(512 * 1024 * 1024));
    let runtime_env = RuntimeEnvBuilder::new()
        .with_memory_pool(
            Arc::clone(&pool) as Arc<dyn datafusion::execution::memory_pool::MemoryPool>
        )
        .build_arc()
        .expect("runtime environment");
    let bitmaps = flaredb_engine::bitmap_registry::new_bitmap_registry();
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

/// The genuinely slow statement: a hash join over 2,000,000 rows. Measured
/// 12.6 s unbounded in fast-test, well past the 1 s budget.
const SLOW_SQL: &str = "SELECT COUNT(*) FROM slow a JOIN slow b ON a.v = b.v AND a.id < b.id";

/// A group-by over the same hash join (measured 33.4 s unbounded), so the
/// aggregate holds a real memory reservation in the shared pool while it runs.
const ALLOCATING_SLOW_SQL: &str =
    "SELECT a.id, COUNT(*) AS c FROM slow a JOIN slow b ON a.v = b.v AND a.id < b.id GROUP BY a.id";

fn http_state(fixture: &SlowFixture) -> http_api::AppState {
    http_api::AppState {
        ctx: fixture.ctx.clone(),
        catalog: Arc::clone(&fixture.catalog),
        start_time: Instant::now(),
        ingestion_health: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        task_health: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        recovery: flaredb_engine::health::new_recovery_registry(),
        query_timeout: TIMEOUT,
        metrics_handle: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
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

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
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

/// What the pool holds with no query running, once `sql` has been planned: the
/// table's segment handles are kept between statements, and are counted.
async fn idle_reservation(fixture: &SlowFixture, sql: &str) -> usize {
    let plan = fixture
        .ctx
        .sql(sql)
        .await
        .expect("sql")
        .create_physical_plan()
        .await
        .expect("plan");
    drop(plan);
    fixture.pool.reserved()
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
    let baseline = idle_reservation(&fixture, ALLOCATING_SLOW_SQL).await;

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
    // The query runs tens of seconds unbounded, so reaching the baseline inside
    // one second proves the work stopped rather than finished.
    let dropped = Instant::now();
    drop(stream);
    wait_until("the dropped query to release its reservation", || {
        fixture.pool.reserved() == baseline
    })
    .await;
    assert!(
        dropped.elapsed() < Duration::from_secs(1),
        "the query's work, not only the client's read, must have stopped: {:?}",
        dropped.elapsed()
    );
    assert_eq!(fixture.pool.reserved(), baseline);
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
        recovery: flaredb_engine::health::new_recovery_registry(),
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

    let baseline = idle_reservation(&fixture, ALLOCATING_SLOW_SQL).await;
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

    // The client goes away without reading the response. The query runs tens of
    // seconds unbounded, so reaching the baseline inside one second proves the
    // work stopped rather than finished.
    let dropped = Instant::now();
    drop(socket);
    wait_until("the dropped HTTP query to release its reservation", || {
        fixture.pool.reserved() == baseline
    })
    .await;
    assert!(
        dropped.elapsed() < Duration::from_secs(1),
        "a disconnected HTTP client must stop the query, not only stop reading: {:?}",
        dropped.elapsed()
    );
    assert_eq!(fixture.pool.reserved(), baseline);
}

fn harness_state(
    h: &common::OptimizationTestHarness,
    query_timeout: Duration,
) -> http_api::AppState {
    http_api::AppState {
        ctx: h.ctx.clone(),
        catalog: Arc::clone(&h.catalog),
        start_time: Instant::now(),
        ingestion_health: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        task_health: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        recovery: flaredb_engine::health::new_recovery_registry(),
        query_timeout,
        metrics_handle: None,
    }
}

async fn http_rows(
    h: &common::OptimizationTestHarness,
    sql: &str,
) -> (axum::http::StatusCode, String) {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;
    let request = Request::builder()
        .method("POST")
        .uri("/query/sql")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::json!({ "sql": sql }).to_string()))
        .expect("request");
    let response = http_api::create_router(harness_state(h, Duration::from_secs(30)))
        .oneshot(request)
        .await
        .expect("oneshot");
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (status, String::from_utf8_lossy(&body).into_owned())
}

async fn collect_ids(h: &common::OptimizationTestHarness, sql: &str) -> Vec<i64> {
    let batches = h
        .ctx
        .sql(sql)
        .await
        .expect("query")
        .collect()
        .await
        .expect("collect");
    event_ids(&batches)
}

fn event_ids(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id")
                .values()
                .to_vec()
        })
        .collect()
}

/// Base accepted SET / RESET / BEGIN / COMMIT / ROLLBACK as success with no
/// lasting effect, and refused DDL/DML/COPY. Keep exactly that: session
/// statements are planned but never executed on the shared session, and later
/// queries and the live streaming provider are unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_accepts_session_statements_and_rejects_ddl_dml_and_copy() {
    use axum::http::StatusCode;

    let h = common::OptimizationTestHarness::builder()
        .table("events", "id\n1\n")
        .mutable_segment("id\n2\n")
        .build()
        .await;
    let batch_size = h.ctx.copied_config().batch_size();
    let (before, body) = http_rows(&h, "SELECT id FROM events ORDER BY id").await;
    assert_eq!(before, StatusCode::OK, "{body}");
    assert_eq!(
        collect_ids(&h, "SELECT id FROM events ORDER BY id").await,
        vec![1, 2]
    );

    for sql in [
        "CREATE VIEW stolen AS SELECT 1",
        "DROP TABLE events",
        "INSERT INTO events VALUES (3)",
        "COPY events TO '/private/tmp/flaredb-fla243-copy-should-not-exist.parquet'",
    ] {
        let (status, body) = http_rows(&h, sql).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "`{sql}` must be rejected at planning: {body}"
        );
    }
    assert!(
        !std::path::Path::new("/private/tmp/flaredb-fla243-copy-should-not-exist.parquet").exists(),
        "a rejected COPY TO must not write a server-side file"
    );

    for sql in [
        "SET datafusion.execution.batch_size = 12345",
        "RESET datafusion.execution.batch_size",
        "START TRANSACTION",
        "COMMIT",
        "ROLLBACK",
    ] {
        let (status, body) = http_rows(&h, sql).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "`{sql}` must be a no-op success: {body}"
        );
    }
    assert_eq!(
        h.ctx.copied_config().batch_size(),
        batch_size,
        "session statements must not mutate the shared session"
    );
    let (after, body) = http_rows(&h, "SELECT id FROM events ORDER BY id").await;
    assert_eq!(after, StatusCode::OK, "{body}");
    assert_eq!(
        collect_ids(&h, "SELECT id FROM events ORDER BY id").await,
        vec![1, 2],
        "the live streaming provider must still be registered after DROP TABLE"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flight_accepts_session_statements_and_rejects_ddl_dml_and_copy() {
    let h = common::OptimizationTestHarness::builder()
        .table("events", "id\n1\n")
        .mutable_segment("id\n2\n")
        .build()
        .await;
    let batch_size = h.ctx.copied_config().batch_size();
    let addr = start_flight_server(h.ctx.clone(), Duration::from_secs(30)).await;
    let mut client = flight_client(addr).await;
    for sql in [
        "CREATE VIEW stolen AS SELECT 1",
        "DROP TABLE events",
        "INSERT INTO events VALUES (3)",
        "COPY events TO '/private/tmp/flaredb-fla243-flight-copy-should-not-exist.parquet'",
    ] {
        let error = client
            .execute(sql.to_owned(), None)
            .await
            .expect_err("statement must be rejected");
        let arrow_flight::error::FlightError::Tonic(status) = error else {
            panic!("expected a gRPC status for `{sql}`, got: {error:?}");
        };
        assert_eq!(
            status.code(),
            tonic::Code::InvalidArgument,
            "{sql}: {status:?}"
        );
    }

    // SET is a no-op success at both get_flight_info and do_get.
    let info = client
        .execute(
            "SET datafusion.execution.batch_size = 12345".to_owned(),
            None,
        )
        .await
        .expect("SET must succeed");
    let mut flight = FlightServiceClient::new(flight_channel(addr).await);
    let response = flight
        .do_get(flight_ticket(info))
        .await
        .expect("SET do_get must succeed");
    let statement_batches: Vec<RecordBatch> =
        arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
            response
                .into_inner()
                .map_err(|e| arrow_flight::error::FlightError::Tonic(Box::new(e))),
        )
        .try_collect()
        .await
        .expect("decode SET");
    assert!(
        statement_batches.is_empty(),
        "a session statement returns no rows"
    );
    assert_eq!(
        h.ctx.copied_config().batch_size(),
        batch_size,
        "SET must not mutate the shared session"
    );

    // The rows still come from the live table.
    let info = client
        .execute("SELECT id FROM events ORDER BY id".to_owned(), None)
        .await
        .expect("query");
    let response = flight.do_get(flight_ticket(info)).await.expect("do_get");
    let batches: Vec<RecordBatch> =
        arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
            response
                .into_inner()
                .map_err(|e| arrow_flight::error::FlightError::Tonic(Box::new(e))),
        )
        .try_collect()
        .await
        .expect("decode");
    assert_eq!(event_ids(&batches), vec![1, 2]);
}

/// A client that stops reading past the deadline must still see
/// `DEADLINE_EXCEEDED`, not a silently truncated success: the producer has to
/// report that its budget expired once the channel closes, even though the
/// buffered batches are still drained.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_slow_reader_past_the_deadline_gets_an_error_not_a_truncated_success() {
    let _heavy = HEAVY.lock().await;
    let fixture = slow_fixture().await;
    let addr = start_flight_server(fixture.ctx.clone(), TIMEOUT).await;
    let mut client = flight_client(addr).await;
    let sql = "SELECT a.id, a.v, a.id + a.v AS w FROM slow a";
    let info = client.execute(sql.to_owned(), None).await.expect("info");
    let mut flight = FlightServiceClient::new(flight_channel(addr).await);
    let mut stream = flight
        .do_get(flight_ticket(info))
        .await
        .expect("do_get")
        .into_inner();

    // Read one message so the producer starts, then stop reading past the
    // budget while more batches are produced.
    stream
        .next()
        .await
        .expect("first message")
        .expect("first item");
    tokio::time::sleep(Duration::from_millis(2_500)).await;

    let mut error = None;
    while let Some(item) = stream.next().await {
        if let Err(status) = item {
            error = Some(status);
            break;
        }
    }
    let status = error.expect("a slow reader must see the deadline, not a truncated success");
    assert_eq!(
        status.code(),
        tonic::Code::DeadlineExceeded,
        "a slow reader past the budget must report DEADLINE_EXCEEDED: {status:?}"
    );
}

/// A Flight runtime error whose text mentions the timeout keeps its own
/// internal status and message; the producer outcome is typed, so no text
/// matching can turn it into DEADLINE_EXCEEDED.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flight_runtime_error_mentioning_the_timeout_keeps_its_status() {
    let h = common::OptimizationTestHarness::builder()
        // Two ids: a column holding one value is folded into the expression,
        // which renames the field in the error below.
        .table("events", "id\n1\n2\n")
        .build()
        .await;
    let addr = start_flight_server(h.ctx.clone(), Duration::from_secs(30)).await;
    let mut client = flight_client(addr).await;
    let sql = "SELECT CAST(concat('query timed out ', CAST(id AS VARCHAR)) AS INT) FROM events";
    let info = client
        .execute(sql.to_owned(), None)
        .await
        .expect("planning succeeds; the error is at execution");
    let mut flight = FlightServiceClient::new(flight_channel(addr).await);
    let mut stream = flight
        .do_get(flight_ticket(info))
        .await
        .expect("do_get")
        .into_inner();

    let mut error = None;
    while let Some(item) = stream.next().await {
        if let Err(status) = item {
            error = Some(status);
            break;
        }
    }
    let status = error.expect("the runtime error must surface on the stream");
    assert_eq!(status.code(), tonic::Code::Internal, "{status:?}");
    assert_eq!(
        status.message(),
        "flight encoding error: External error: Failed to cast field 'concat' from Utf8View \
         to Int32\ncaused by\nArrow error: Cast error: Cannot cast string 'query timed out 1' \
         to value of Int32 type"
    );
    assert_ne!(
        status.code(),
        tonic::Code::DeadlineExceeded,
        "an execution error that merely mentions the timeout is not a deadline: {status:?}"
    );
    assert!(
        status
            .message()
            .starts_with("flight encoding error: External error: "),
        "keeps the base Flight error format: {status:?}"
    );
    assert!(
        status.message().contains("query timed out"),
        "keeps the user's error text: {status:?}"
    );
}
