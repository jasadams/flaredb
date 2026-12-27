//! Arrow Flight SQL server for `FlareDB`.
//!
//! Exposes the `DataFusion` `SessionContext` over the Flight SQL protocol,
//! allowing any Arrow Flight SQL client (JDBC, ADBC, Python, etc.) to
//! execute SQL queries and stream back columnar Arrow results.
//!
//! Supports optional bearer-token authentication: when `auth_token` is
//! configured, clients must complete the handshake and attach the bearer
//! token to every subsequent request.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::flight_service_server::FlightServiceServer;
use arrow_flight::sql::server::FlightSqlService;
use arrow_flight::sql::{
    CommandGetCatalogs, CommandGetDbSchemas, CommandGetTableTypes, CommandGetTables,
    CommandStatementQuery, ProstMessageExt, SqlInfo, TicketStatementQuery,
};
use arrow_flight::{FlightData, FlightEndpoint, FlightInfo, Ticket};
use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::prelude::SessionContext;
use futures::FutureExt;
use futures::{Stream, StreamExt, TryStreamExt};
use prost::Message;
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status, Streaming};

/// Arrow Flight SQL service backed by a `DataFusion` `SessionContext`.
///
/// Uses a stateless design: SQL text is encoded directly into the Flight
/// ticket bytes, so no server-side statement map is needed. This is the
/// same pattern used by `DataFusion`'s own `flight_sql_server` example.
///
/// When `auth_token` is `Some`, the service requires clients to complete
/// a handshake with the correct token and attach a `Bearer` header to
/// all subsequent requests. When `None`, all requests are accepted
/// without authentication (backward compatible).
#[derive(Clone)]
pub struct FlareFlightSqlService {
    ctx: SessionContext,
    auth_token: Option<String>,
    /// `--query-timeout-secs`: one budget for planning and the whole result stream.
    query_timeout: Duration,
}

impl std::fmt::Debug for FlareFlightSqlService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlareFlightSqlService")
            .field("ctx", &"SessionContext")
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "<redacted>"),
            )
            .field("query_timeout", &self.query_timeout)
            .finish()
    }
}

/// Boxed stream of `FlightData` results used as the `do_get` response type.
type DoGetStream = Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send>>;

/// Schema for the `GetCatalogs` metadata response.
fn catalogs_schema() -> Schema {
    Schema::new(vec![Field::new("catalog_name", DataType::Utf8, false)])
}

/// Schema for the `GetDbSchemas` metadata response.
fn db_schemas_schema() -> Schema {
    Schema::new(vec![
        Field::new("catalog_name", DataType::Utf8, true),
        Field::new("db_schema_name", DataType::Utf8, false),
    ])
}

/// Schema for the `GetTables` metadata response.
fn tables_schema() -> Schema {
    Schema::new(vec![
        Field::new("catalog_name", DataType::Utf8, true),
        Field::new("db_schema_name", DataType::Utf8, true),
        Field::new("table_name", DataType::Utf8, false),
        Field::new("table_type", DataType::Utf8, false),
    ])
}

/// Schema for the `GetTableTypes` metadata response.
fn table_types_schema() -> Schema {
    Schema::new(vec![Field::new("table_type", DataType::Utf8, false)])
}

impl FlareFlightSqlService {
    pub const fn new(
        ctx: SessionContext,
        auth_token: Option<String>,
        query_timeout: Duration,
    ) -> Self {
        Self {
            ctx,
            auth_token,
            query_timeout,
        }
    }

    /// Build a `FlightInfo` response for a metadata query (catalogs, schemas,
    /// tables, table types) by encoding the command directly into the ticket.
    fn metadata_flight_info<C: ProstMessageExt>(
        cmd: &C,
        schema: &Schema,
    ) -> Result<Response<FlightInfo>, Status> {
        let ticket_bytes = cmd.as_any().encode_to_vec();
        let ticket = Ticket::new(ticket_bytes);
        let endpoint = FlightEndpoint::new().with_ticket(ticket);
        let info = FlightInfo::new()
            .try_with_schema(schema)
            .map_err(|e| Status::internal(format!("failed to encode schema: {e}")))?
            .with_endpoint(endpoint);
        Ok(Response::new(info))
    }

    /// Convert a stream of `RecordBatch` into a boxed `FlightData` stream
    /// suitable for returning from `do_get_*` methods.
    fn batches_to_flight_stream(
        schema: Arc<Schema>,
        batches: Vec<RecordBatch>,
    ) -> Response<DoGetStream> {
        let batch_stream = futures::stream::iter(batches.into_iter().map(Ok));
        let flight_data_stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(batch_stream)
            .map_err(|e| Status::internal(format!("flight encoding error: {e}")));
        Response::new(Box::pin(flight_data_stream))
    }

    /// Validate the `authorization` header on an incoming request.
    ///
    /// If no `auth_token` is configured, all requests are accepted.
    /// If `auth_token` is set, the request must include an `authorization`
    /// metadata header with value `Bearer <token>`.
    fn validate_auth(&self, metadata: &tonic::metadata::MetadataMap) -> Result<(), Status> {
        let Some(ref expected_token) = self.auth_token else {
            return Ok(());
        };

        let auth_header = metadata
            .get("authorization")
            .ok_or_else(|| Status::unauthenticated("missing authorization header"))?;

        let auth_str = auth_header
            .to_str()
            .map_err(|_| Status::unauthenticated("invalid authorization header encoding"))?;

        let bearer_token = auth_str.strip_prefix("Bearer ").ok_or_else(|| {
            Status::unauthenticated("authorization header must use Bearer scheme")
        })?;

        if bearer_token
            .as_bytes()
            .ct_eq(expected_token.as_bytes())
            .unwrap_u8()
            != 1
        {
            return Err(Status::unauthenticated("invalid bearer token"));
        }

        Ok(())
    }
}

#[tonic::async_trait]
impl FlightSqlService for FlareFlightSqlService {
    type FlightService = Self;

    /// Perform the handshake. If `auth_token` is configured, validate the
    /// client's token from the first handshake request payload. If no
    /// `auth_token` is configured, accept all handshakes (backward compat).
    async fn do_handshake(
        &self,
        request: Request<Streaming<arrow_flight::HandshakeRequest>>,
    ) -> Result<
        Response<
            Pin<Box<dyn Stream<Item = Result<arrow_flight::HandshakeResponse, Status>> + Send>>,
        >,
        Status,
    > {
        if let Some(ref expected_token) = self.auth_token {
            let mut stream = request.into_inner();
            let handshake_request = stream
                .next()
                .await
                .ok_or_else(|| Status::unauthenticated("no handshake request received"))?
                .map_err(|e| Status::unauthenticated(format!("handshake stream error: {e}")))?;

            let client_token = String::from_utf8(handshake_request.payload.to_vec())
                .map_err(|_| Status::unauthenticated("invalid UTF-8 in handshake payload"))?;

            if client_token
                .as_bytes()
                .ct_eq(expected_token.as_bytes())
                .unwrap_u8()
                != 1
            {
                return Err(Status::unauthenticated("invalid credentials"));
            }

            let response = arrow_flight::HandshakeResponse {
                protocol_version: 0,
                payload: prost::bytes::Bytes::from(expected_token.clone().into_bytes()),
            };
            let stream = futures::stream::once(async { Ok(response) });
            Ok(Response::new(Box::pin(stream)))
        } else {
            let response = arrow_flight::HandshakeResponse {
                protocol_version: 0,
                payload: prost::bytes::Bytes::new(),
            };
            let stream = futures::stream::once(async { Ok(response) });
            Ok(Response::new(Box::pin(stream)))
        }
    }

    /// Called first by Flight SQL clients. Plan the query to extract the
    /// output schema and return `FlightInfo` with a ticket containing
    /// the SQL text.
    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<arrow_flight::FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.validate_auth(request.metadata())?;
        let sql = &query.query;

        // Schema discovery is planned on the one session under the same budget.
        let entry = tokio::time::timeout(
            self.query_timeout,
            flaredb_engine::bounded_query::plan_entry_query(&self.ctx, sql),
        )
        .await
        .map_err(|_| deadline_status())?
        .map_err(|error| query_status(&anyhow::Error::new(error)))?;
        let schema = match entry {
            flaredb_engine::bounded_query::EntryQuery::NoopStatement => Arc::new(Schema::empty()),
            flaredb_engine::bounded_query::EntryQuery::Query(df) => df.schema().inner().clone(),
        };

        // Encode the SQL directly into the ticket so do_get_statement can
        // decode and execute it (stateless — no server-side handle map).
        let ticket_query = TicketStatementQuery {
            statement_handle: sql.as_bytes().to_vec().into(),
        };
        let ticket_bytes = ticket_query.as_any().encode_to_vec();
        let ticket = Ticket::new(ticket_bytes);
        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let info = FlightInfo::new()
            .try_with_schema(&schema)
            .map_err(|e| Status::internal(format!("failed to encode schema: {e}")))?
            .with_endpoint(endpoint);

        Ok(Response::new(info))
    }

    /// Execute the SQL from the ticket and stream back Arrow `RecordBatch`es.
    ///
    /// Uses `execute_stream` to pipe results directly from `DataFusion` into
    /// the Flight encoder without materialising the full result set in memory.
    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        self.validate_auth(request.metadata())?;
        let sql = String::from_utf8(ticket.statement_handle.to_vec())
            .map_err(|e| Status::invalid_argument(format!("invalid UTF-8 in ticket: {e}")))?;

        // One deadline for planning and the whole FlightData stream. The
        // DataFusion stream runs in its own task (a CPU-bound operator can poll
        // for a long time without an await point), and this stream forwards its
        // batches. On expiry or when the client drops the stream, the task is
        // aborted and the DataFusion stream is dropped, cancelling the work.
        let deadline = tokio::time::Instant::now() + self.query_timeout;
        let entry = tokio::time::timeout_at(
            deadline,
            flaredb_engine::bounded_query::plan_entry_query(&self.ctx, &sql),
        )
        .await
        .map_err(|_| deadline_status())?
        .map_err(|error| query_status(&anyhow::Error::new(error)))?;
        let df = match entry {
            flaredb_engine::bounded_query::EntryQuery::NoopStatement => {
                return Ok(Self::batches_to_flight_stream(
                    Arc::new(Schema::empty()),
                    Vec::new(),
                ));
            }
            flaredb_engine::bounded_query::EntryQuery::Query(df) => df,
        };
        let schema = df.schema().inner().clone();
        let plan = tokio::time::timeout_at(deadline, df.create_physical_plan())
            .await
            .map_err(|_| deadline_status())?
            .map_err(|error| query_status(&anyhow::Error::new(error)))?;
        let batch_stream = datafusion::physical_plan::execute_stream(plan, self.ctx.task_ctx())
            .map_err(|error| query_status(&anyhow::Error::new(error)))?;
        let (sender, receiver) = tokio::sync::mpsc::channel::<RecordBatch>(2);
        let producer = flaredb_engine::bounded_query::QueryTask::new(tokio::spawn(
            run_flight_producer(batch_stream, sender, deadline),
        ));
        let batches = tokio_stream::wrappers::ReceiverStream::new(receiver).map(Ok);
        let flight_data_stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(batches)
            .map_err(|error| flight_error_status(&error));
        let flight_data_stream = futures::stream::unfold(
            (Box::pin(flight_data_stream), deadline, producer, false),
            |(mut stream, deadline, mut producer, finished)| async move {
                if finished {
                    return None;
                }
                match tokio::time::timeout_at(deadline, stream.next()).await {
                    Ok(Some(Ok(item))) => Some((Ok(item), (stream, deadline, producer, false))),
                    Ok(Some(Err(status))) => {
                        producer.abort();
                        Some((Err(status), (stream, deadline, producer, true)))
                    }
                    Ok(None) => {
                        // The producer decides the outcome when its channel
                        // closes. A slow reader that drained buffered batches
                        // past the budget must still see the deadline, not a
                        // truncated success.
                        let status = match producer.handle_mut().await {
                            Ok(ProducerOutcome::Completed | ProducerOutcome::Disconnected) => None,
                            Ok(ProducerOutcome::TimedOut) => Some(deadline_status()),
                            Ok(ProducerOutcome::Failed(error)) => {
                                Some(producer_failure_status(error))
                            }
                            Ok(ProducerOutcome::Panicked) => {
                                Some(Status::internal("query task panicked"))
                            }
                            Err(error) => {
                                Some(Status::internal(format!("query task failed: {error}")))
                            }
                        };
                        status.map(|status| (Err(status), (stream, deadline, producer, true)))
                    }
                    Err(_) => {
                        producer.abort();
                        Some((Err(deadline_status()), (stream, deadline, producer, true)))
                    }
                }
            },
        );
        Ok(Response::new(Box::pin(flight_data_stream)))
    }

    /// Return `FlightInfo` for a `GetCatalogs` request.
    async fn get_flight_info_catalogs(
        &self,
        query: CommandGetCatalogs,
        request: Request<arrow_flight::FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.validate_auth(request.metadata())?;
        Self::metadata_flight_info(&query, &catalogs_schema())
    }

    /// Stream catalog names. `FlareDB` uses a single "datafusion" catalog.
    async fn do_get_catalogs(
        &self,
        _query: CommandGetCatalogs,
        request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        self.validate_auth(request.metadata())?;
        let schema = Arc::new(catalogs_schema());
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec!["datafusion"]))],
        )
        .map_err(|e| Status::internal(format!("failed to build catalogs batch: {e}")))?;

        Ok(Self::batches_to_flight_stream(schema, vec![batch]))
    }

    /// Return `FlightInfo` for a `GetDbSchemas` request.
    async fn get_flight_info_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<arrow_flight::FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.validate_auth(request.metadata())?;
        Self::metadata_flight_info(&query, &db_schemas_schema())
    }

    /// Stream schema names. `FlareDB` uses a single "public" schema.
    async fn do_get_schemas(
        &self,
        _query: CommandGetDbSchemas,
        request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        self.validate_auth(request.metadata())?;
        let schema = Arc::new(db_schemas_schema());
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![Some("datafusion")])),
                Arc::new(StringArray::from(vec!["public"])),
            ],
        )
        .map_err(|e| Status::internal(format!("failed to build schemas batch: {e}")))?;

        Ok(Self::batches_to_flight_stream(schema, vec![batch]))
    }

    /// Return `FlightInfo` for a `GetTables` request.
    async fn get_flight_info_tables(
        &self,
        query: CommandGetTables,
        request: Request<arrow_flight::FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.validate_auth(request.metadata())?;
        Self::metadata_flight_info(&query, &tables_schema())
    }

    /// Stream table metadata from the `DataFusion` catalog.
    async fn do_get_tables(
        &self,
        _query: CommandGetTables,
        request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        self.validate_auth(request.metadata())?;
        let schema = Arc::new(tables_schema());

        let catalog = self
            .ctx
            .catalog("datafusion")
            .ok_or_else(|| Status::internal("default catalog not found"))?;

        let schema_provider = catalog
            .schema("public")
            .ok_or_else(|| Status::internal("public schema not found"))?;

        let table_names = schema_provider.table_names();
        let row_count = table_names.len();

        let catalog_col: Vec<Option<&str>> = vec![Some("datafusion"); row_count];
        let schema_col: Vec<Option<&str>> = vec![Some("public"); row_count];
        let type_col: Vec<&str> = vec!["TABLE"; row_count];

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(catalog_col)),
                Arc::new(StringArray::from(schema_col)),
                Arc::new(StringArray::from(table_names)),
                Arc::new(StringArray::from(type_col)),
            ],
        )
        .map_err(|e| Status::internal(format!("failed to build tables batch: {e}")))?;

        Ok(Self::batches_to_flight_stream(schema, vec![batch]))
    }

    /// Return `FlightInfo` for a `GetTableTypes` request.
    async fn get_flight_info_table_types(
        &self,
        query: CommandGetTableTypes,
        request: Request<arrow_flight::FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.validate_auth(request.metadata())?;
        Self::metadata_flight_info(&query, &table_types_schema())
    }

    /// Stream supported table types. `FlareDB` only supports "TABLE".
    async fn do_get_table_types(
        &self,
        _query: CommandGetTableTypes,
        request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        self.validate_auth(request.metadata())?;
        let schema = Arc::new(table_types_schema());
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec!["TABLE"]))],
        )
        .map_err(|e| Status::internal(format!("failed to build table types batch: {e}")))?;

        Ok(Self::batches_to_flight_stream(schema, vec![batch]))
    }

    /// Register SQL metadata info. Required by the trait but we do not
    /// currently populate any `SqlInfo` entries.
    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}

/// Start the Arrow Flight SQL gRPC server.
///
/// When `auth_token` is `Some`, the server requires bearer-token
/// authentication on all requests. When `None`, all requests are
/// accepted without authentication.
///
/// Blocks until the server shuts down (e.g. from a signal or error).
pub async fn start_flight_sql_server(
    listener: TcpListener,
    ctx: SessionContext,
    auth_token: Option<String>,
    query_timeout: Duration,
) -> Result<()> {
    if let Some(ref token) = auth_token
        && token.is_empty()
    {
        bail!("--flight-token must not be empty; omit the flag to disable authentication");
    }

    let addr = listener
        .local_addr()
        .context("Flight SQL listener has no address")?;
    let auth_enabled = auth_token.is_some();
    let service = FlareFlightSqlService::new(ctx, auth_token, query_timeout);
    let svc = FlightServiceServer::new(service);
    if auth_enabled {
        println!("Flight SQL server listening on {addr} (authentication enabled)");
    } else {
        println!("Flight SQL server listening on {addr} (no authentication)");
    }
    Server::builder()
        .add_service(svc)
        .serve_with_incoming(TcpIncoming::from(listener).with_nodelay(Some(true)))
        .await
        .context("Flight SQL server error")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_flight::flight_service_client::FlightServiceClient;
    use arrow_flight::sql::client::FlightSqlServiceClient;
    use datafusion::arrow::array::{Array, Int64Array};
    use std::net::SocketAddr;

    /// Helper: start a Flight SQL server on a random port and return
    /// the address it's listening on.
    async fn start_test_server(ctx: SessionContext, auth_token: Option<String>) -> SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind to random port");
        let addr = listener.local_addr().expect("local addr");

        let service = FlareFlightSqlService::new(ctx, auth_token, Duration::from_secs(30));
        let svc = FlightServiceServer::new(service);

        tokio::spawn(async move {
            Server::builder()
                .add_service(svc)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
                .expect("server should run");
        });

        addr
    }

    /// Helper: create a `FlightSqlServiceClient` connected to the given address.
    async fn connect_client(addr: SocketAddr) -> FlightSqlServiceClient<tonic::transport::Channel> {
        let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
            .expect("valid URI")
            .connect()
            .await
            .expect("connect to server");
        FlightSqlServiceClient::new(channel)
    }

    /// Helper: create a low-level `FlightServiceClient` connected to the given
    /// address (for handshake and bearer-token tests).
    async fn connect_flight_client(
        addr: SocketAddr,
    ) -> FlightServiceClient<tonic::transport::Channel> {
        let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
            .expect("valid URI")
            .connect()
            .await
            .expect("connect to server");
        FlightServiceClient::new(channel)
    }

    #[test]
    fn service_creation() {
        let ctx = SessionContext::new();
        let service = FlareFlightSqlService::new(ctx, None, Duration::from_secs(30));
        // Verify the service is Debug-printable (required by clippy).
        let debug_str = format!("{service:?}");
        assert!(
            debug_str.contains("FlareFlightSqlService"),
            "should be Debug-printable"
        );
    }

    #[test]
    fn service_creation_with_token() {
        let ctx = SessionContext::new();
        let service =
            FlareFlightSqlService::new(ctx, Some("secret".to_owned()), Duration::from_secs(30));
        let debug_str = format!("{service:?}");
        assert!(
            debug_str.contains("<redacted>"),
            "token should be redacted in Debug output"
        );
        assert!(
            !debug_str.contains("secret"),
            "token value must not appear in Debug output"
        );
    }

    #[tokio::test]
    async fn get_flight_info_returns_valid_schema() {
        let ctx = SessionContext::new();
        let addr = start_test_server(ctx, None).await;
        let mut client = connect_client(addr).await;

        let info = client
            .execute("SELECT 1 AS num, 'hello' AS greeting".to_string(), None)
            .await
            .expect("execute should succeed");

        let schema = info.try_decode_schema().expect("should decode schema");
        assert_eq!(schema.fields().len(), 2, "should have 2 columns");
        assert_eq!(schema.field(0).name(), "num");
        assert_eq!(schema.field(1).name(), "greeting");
    }

    #[tokio::test]
    async fn do_get_returns_correct_results() {
        let ctx = SessionContext::new();
        let addr = start_test_server(ctx, None).await;
        let mut client = connect_client(addr).await;

        let info = client
            .execute("SELECT 42 AS answer".to_string(), None)
            .await
            .expect("execute should succeed");

        let endpoint = &info.endpoint[0];
        let ticket = endpoint.ticket.as_ref().expect("ticket should be present");

        let mut flight_client = connect_flight_client(addr).await;

        let response = flight_client
            .do_get(ticket.clone())
            .await
            .expect("do_get should succeed");

        let batches: Vec<RecordBatch> =
            arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
                response
                    .into_inner()
                    .map_err(|e| arrow_flight::error::FlightError::Tonic(Box::new(e))),
            )
            .try_collect()
            .await
            .expect("should decode batches");

        assert!(!batches.is_empty(), "should have at least one batch");
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 1, "should have exactly 1 row");

        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("should be Int64Array");
        assert_eq!(col.value(0), 42, "answer should be 42");
    }

    #[tokio::test]
    async fn get_catalogs_returns_datafusion() {
        let ctx = SessionContext::new();
        let addr = start_test_server(ctx, None).await;
        let mut client = connect_client(addr).await;

        let info = client
            .get_catalogs()
            .await
            .expect("get_catalogs should succeed");

        let endpoint = &info.endpoint[0];
        let ticket = endpoint.ticket.as_ref().expect("ticket should be present");

        let mut flight_client = connect_flight_client(addr).await;

        let response = flight_client
            .do_get(ticket.clone())
            .await
            .expect("do_get catalogs should succeed");

        let batches: Vec<RecordBatch> =
            arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
                response
                    .into_inner()
                    .map_err(|e| arrow_flight::error::FlightError::Tonic(Box::new(e))),
            )
            .try_collect()
            .await
            .expect("should decode catalog batches");

        assert!(!batches.is_empty(), "should have at least one batch");
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("should be StringArray");
        assert_eq!(col.value(0), "datafusion", "catalog should be datafusion");
    }

    #[tokio::test]
    async fn get_table_types_returns_table() {
        let ctx = SessionContext::new();
        let addr = start_test_server(ctx, None).await;
        let mut client = connect_client(addr).await;

        let info = client
            .get_table_types()
            .await
            .expect("get_table_types should succeed");

        let endpoint = &info.endpoint[0];
        let ticket = endpoint.ticket.as_ref().expect("ticket should be present");

        let mut flight_client = connect_flight_client(addr).await;

        let response = flight_client
            .do_get(ticket.clone())
            .await
            .expect("do_get table_types should succeed");

        let batches: Vec<RecordBatch> =
            arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
                response
                    .into_inner()
                    .map_err(|e| arrow_flight::error::FlightError::Tonic(Box::new(e))),
            )
            .try_collect()
            .await
            .expect("should decode table type batches");

        assert!(!batches.is_empty(), "should have at least one batch");
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("should be StringArray");
        assert_eq!(col.value(0), "TABLE", "table type should be TABLE");
    }

    #[tokio::test]
    async fn get_tables_returns_registered_table() {
        let ctx = SessionContext::new();

        // Register a MemTable so there's something in the catalog to find.
        let table_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&table_schema),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap();
        let mem_table =
            datafusion::datasource::MemTable::try_new(table_schema, vec![vec![batch]]).unwrap();
        ctx.register_table("test_table", Arc::new(mem_table))
            .unwrap();

        let addr = start_test_server(ctx, None).await;
        let mut client = connect_client(addr).await;

        let info = client
            .get_tables(CommandGetTables {
                catalog: None,
                db_schema_filter_pattern: None,
                table_name_filter_pattern: None,
                table_types: vec![],
                include_schema: false,
            })
            .await
            .expect("get_tables should succeed");

        let endpoint = &info.endpoint[0];
        let ticket = endpoint.ticket.as_ref().expect("ticket should be present");

        let mut flight_client = connect_flight_client(addr).await;

        let response = flight_client
            .do_get(ticket.clone())
            .await
            .expect("do_get tables should succeed");

        let batches: Vec<RecordBatch> =
            arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
                response
                    .into_inner()
                    .map_err(|e| arrow_flight::error::FlightError::Tonic(Box::new(e))),
            )
            .try_collect()
            .await
            .expect("should decode tables batches");

        assert!(!batches.is_empty(), "should have at least one batch");

        // Find "test_table" in the table_name column (index 2).
        let table_name_col = batches[0]
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("should be StringArray");
        let table_names: Vec<&str> = (0..table_name_col.len())
            .map(|i| table_name_col.value(i))
            .collect();
        assert!(
            table_names.contains(&"test_table"),
            "registered table should appear in get_tables results, got: {table_names:?}"
        );
    }

    #[tokio::test]
    async fn get_schemas_returns_public() {
        let ctx = SessionContext::new();
        let addr = start_test_server(ctx, None).await;
        let mut client = connect_client(addr).await;

        let info = client
            .get_db_schemas(CommandGetDbSchemas {
                catalog: None,
                db_schema_filter_pattern: None,
            })
            .await
            .expect("get_db_schemas should succeed");

        let endpoint = &info.endpoint[0];
        let ticket = endpoint.ticket.as_ref().expect("ticket should be present");

        let mut flight_client = connect_flight_client(addr).await;

        let response = flight_client
            .do_get(ticket.clone())
            .await
            .expect("do_get schemas should succeed");

        let batches: Vec<RecordBatch> =
            arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
                response
                    .into_inner()
                    .map_err(|e| arrow_flight::error::FlightError::Tonic(Box::new(e))),
            )
            .try_collect()
            .await
            .expect("should decode schemas batches");

        assert!(!batches.is_empty(), "should have at least one batch");

        let schema_name_col = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("should be StringArray");
        assert_eq!(
            schema_name_col.value(0),
            "public",
            "should return 'public' schema"
        );
    }

    #[tokio::test]
    async fn invalid_sql_returns_error() {
        let ctx = SessionContext::new();
        let addr = start_test_server(ctx, None).await;
        let mut client = connect_client(addr).await;

        let result = client
            .execute("SELECT FROM WHERE INVALID".to_string(), None)
            .await;

        assert!(result.is_err(), "invalid SQL should return an error");
    }

    // ----- Authentication tests -----

    #[tokio::test]
    async fn unauthenticated_request_rejected_when_token_configured() {
        let ctx = SessionContext::new();
        let addr = start_test_server(ctx, Some("test-secret-token".to_owned())).await;

        // Try to execute a query without any authentication.
        let mut client = connect_client(addr).await;
        let result = client.execute("SELECT 1".to_string(), None).await;

        assert!(
            result.is_err(),
            "unauthenticated request should be rejected when token is configured"
        );
        let err = result.unwrap_err();
        let status = Status::from(err);
        assert_eq!(
            status.code(),
            tonic::Code::Unauthenticated,
            "error code should be UNAUTHENTICATED, got: {:?}",
            status.code()
        );
    }

    #[tokio::test]
    async fn valid_handshake_allows_queries() {
        let token = "test-secret-token";
        let ctx = SessionContext::new();
        let addr = start_test_server(ctx, Some(token.to_owned())).await;

        // Perform handshake with correct token.
        let mut flight_client = connect_flight_client(addr).await;

        let handshake_req = arrow_flight::HandshakeRequest {
            protocol_version: 0,
            payload: prost::bytes::Bytes::from(token.as_bytes().to_vec()),
        };
        let handshake_stream = futures::stream::once(async { handshake_req });

        let response = flight_client
            .handshake(handshake_stream)
            .await
            .expect("handshake should succeed with correct token");

        // Extract the bearer token from the handshake response.
        let handshake_responses: Vec<arrow_flight::HandshakeResponse> = response
            .into_inner()
            .map(|r| r.expect("response item should be ok"))
            .collect()
            .await;
        assert!(
            !handshake_responses.is_empty(),
            "handshake should return at least one response"
        );
        let bearer_token = String::from_utf8(handshake_responses[0].payload.to_vec())
            .expect("bearer token should be valid UTF-8");
        assert_eq!(
            bearer_token, token,
            "handshake response should contain the bearer token"
        );

        // Now execute a query with the bearer token attached.
        let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
            .expect("valid URI")
            .connect()
            .await
            .expect("connect for authenticated request");
        let mut sql_client = FlightSqlServiceClient::new(channel);
        sql_client.set_header("authorization", format!("Bearer {bearer_token}"));

        let info = sql_client
            .execute("SELECT 42 AS answer".to_string(), None)
            .await
            .expect("authenticated query should succeed");

        let schema = info.try_decode_schema().expect("should decode schema");
        assert_eq!(schema.fields().len(), 1, "should have 1 column");
        assert_eq!(schema.field(0).name(), "answer");
    }

    #[tokio::test]
    async fn invalid_handshake_rejected() {
        let ctx = SessionContext::new();
        let addr = start_test_server(ctx, Some("correct-token".to_owned())).await;

        let mut flight_client = connect_flight_client(addr).await;

        let handshake_req = arrow_flight::HandshakeRequest {
            protocol_version: 0,
            payload: prost::bytes::Bytes::from("wrong-token".as_bytes().to_vec()),
        };
        let handshake_stream = futures::stream::once(async { handshake_req });

        let result = flight_client.handshake(handshake_stream).await;

        assert!(
            result.is_err(),
            "handshake with wrong token should be rejected"
        );
        let status = result.unwrap_err();
        assert_eq!(
            status.code(),
            tonic::Code::Unauthenticated,
            "error code should be UNAUTHENTICATED, got: {:?}",
            status.code()
        );
    }

    #[tokio::test]
    async fn no_auth_token_allows_all_requests() {
        let ctx = SessionContext::new();
        let addr = start_test_server(ctx, None).await;

        // Execute without any authentication — should succeed.
        let mut client = connect_client(addr).await;
        let info = client
            .execute("SELECT 1 AS val".to_string(), None)
            .await
            .expect("query without auth should succeed when no token is configured");

        let schema = info.try_decode_schema().expect("should decode schema");
        assert_eq!(schema.field(0).name(), "val");
    }

    #[tokio::test]
    async fn wrong_bearer_token_rejected() {
        let ctx = SessionContext::new();
        let addr = start_test_server(ctx, Some("correct-token".to_owned())).await;

        // Try to execute with a wrong bearer token (without handshake).
        let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
            .expect("valid URI")
            .connect()
            .await
            .expect("connect");
        let mut sql_client = FlightSqlServiceClient::new(channel);
        sql_client.set_header("authorization", "Bearer wrong-token");

        let result = sql_client.execute("SELECT 1".to_string(), None).await;

        assert!(
            result.is_err(),
            "request with wrong bearer token should be rejected"
        );
        let err = result.unwrap_err();
        let status = Status::from(err);
        assert_eq!(
            status.code(),
            tonic::Code::Unauthenticated,
            "error code should be UNAUTHENTICATED, got: {:?}",
            status.code()
        );
    }

    #[tokio::test]
    async fn do_get_without_auth_header_rejected() {
        let ctx = SessionContext::new();
        let addr = start_test_server(ctx, Some("test-secret-token".to_owned())).await;

        // Build a valid ticket (as if we somehow obtained one).
        let ticket_query = TicketStatementQuery {
            statement_handle: "SELECT 1".as_bytes().to_vec().into(),
        };
        let ticket = Ticket::new(ticket_query.as_any().encode_to_vec());

        // Call do_get directly without any authorization header.
        let mut flight_client = connect_flight_client(addr).await;
        let result = flight_client.do_get(ticket).await;

        assert!(
            result.is_err(),
            "do_get without auth header should be rejected on auth-enabled server"
        );
        let status = result.unwrap_err();
        assert_eq!(
            status.code(),
            tonic::Code::Unauthenticated,
            "error code should be UNAUTHENTICATED, got: {:?}",
            status.code()
        );
    }

    #[test]
    fn a_planning_error_is_invalid_argument_and_the_budget_is_deadline_exceeded() {
        let other = query_status(&anyhow::anyhow!("bad sql"));
        assert_eq!(other.code(), tonic::Code::InvalidArgument);
        let timeout = deadline_status();
        assert_eq!(timeout.code(), tonic::Code::DeadlineExceeded);
        assert!(timeout.message().contains("deadline exceeded"));
    }
}

/// Stream batches into the consumer channel until completion, client
/// disconnect, or the deadline. `catch_unwind` turns a panicking operator into
/// a typed outcome instead of a silently truncated success.
async fn run_flight_producer(
    mut batch_stream: datafusion::physical_plan::SendableRecordBatchStream,
    sender: tokio::sync::mpsc::Sender<RecordBatch>,
    deadline: tokio::time::Instant,
) -> ProducerOutcome {
    let outcome = std::panic::AssertUnwindSafe(async {
        loop {
            match tokio::time::timeout_at(deadline, batch_stream.next()).await {
                Ok(Some(Ok(batch))) => {
                    match tokio::time::timeout_at(deadline, sender.send(batch)).await {
                        Ok(Ok(())) => {}
                        // The client disconnected.
                        Ok(Err(_)) => {
                            drop(batch_stream);
                            return ProducerOutcome::Disconnected;
                        }
                        // The client did not read for the whole budget. Drop
                        // the DataFusion stream before returning so its memory
                        // is released before the consumer is told about the
                        // timeout.
                        Err(_) => {
                            drop(batch_stream);
                            return ProducerOutcome::TimedOut;
                        }
                    }
                }
                Ok(Some(Err(error))) => {
                    drop(batch_stream);
                    return ProducerOutcome::Failed(error);
                }
                Ok(None) => {
                    drop(batch_stream);
                    return ProducerOutcome::Completed;
                }
                Err(_) => {
                    drop(batch_stream);
                    return ProducerOutcome::TimedOut;
                }
            }
        }
    })
    .catch_unwind()
    .await;
    outcome.unwrap_or(ProducerOutcome::Panicked)
}

/// How the producer task ended, decided once and reported when the channel
/// closes. The consumer never infers the outcome from a message's text.
#[derive(Debug)]
enum ProducerOutcome {
    Completed,
    Disconnected,
    TimedOut,
    Failed(datafusion::common::DataFusionError),
    Panicked,
}

/// One mapping for every Flight error an `Arrow`/`DataFusion` execution path
/// produces: both the encoder error path and a producer `Failed` outcome use
/// the message base clients already saw (`flight encoding error: ...`).
fn flight_error_status(error: &arrow_flight::error::FlightError) -> Status {
    Status::internal(format!("flight encoding error: {error}"))
}

/// A producer failure keeps the status and message the Flight encoder path
/// produces for the same execution error.
fn producer_failure_status(error: datafusion::common::DataFusionError) -> Status {
    let error = arrow_flight::error::FlightError::ExternalError(Box::new(error));
    flight_error_status(&error)
}

/// The gRPC deadline mapping production clients already see for a query that
/// ran past `--query-timeout-secs`.
fn deadline_status() -> Status {
    Status::deadline_exceeded("reader lifetime: deadline exceeded")
}

fn query_status(error: &anyhow::Error) -> Status {
    Status::invalid_argument(error.to_string())
}
