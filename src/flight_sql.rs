//! Arrow Flight SQL server for `FlareDB`.
//!
//! Exposes the `DataFusion` `SessionContext` over the Flight SQL protocol,
//! allowing any Arrow Flight SQL client (JDBC, ADBC, Python, etc.) to
//! execute SQL queries and stream back columnar Arrow results.

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::{Context, Result};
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
use futures::{Stream, TryStreamExt};
use prost::Message;
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};

/// Arrow Flight SQL service backed by a `DataFusion` `SessionContext`.
///
/// Uses a stateless design: SQL text is encoded directly into the Flight
/// ticket bytes, so no server-side statement map is needed. This is the
/// same pattern used by `DataFusion`'s own `flight_sql_server` example.
#[derive(Clone)]
pub struct FlareFlightSqlService {
    ctx: SessionContext,
}

impl std::fmt::Debug for FlareFlightSqlService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlareFlightSqlService")
            .field("ctx", &"SessionContext")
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
    pub const fn new(ctx: SessionContext) -> Self {
        Self { ctx }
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
}

#[tonic::async_trait]
impl FlightSqlService for FlareFlightSqlService {
    type FlightService = Self;

    /// Accept any handshake (no authentication). Return an empty token.
    async fn do_handshake(
        &self,
        _request: Request<Streaming<arrow_flight::HandshakeRequest>>,
    ) -> Result<
        Response<
            Pin<Box<dyn Stream<Item = Result<arrow_flight::HandshakeResponse, Status>> + Send>>,
        >,
        Status,
    > {
        let response = arrow_flight::HandshakeResponse {
            protocol_version: 0,
            payload: prost::bytes::Bytes::new(),
        };
        let stream = futures::stream::once(async { Ok(response) });
        Ok(Response::new(Box::pin(stream)))
    }

    /// Called first by Flight SQL clients. Plan the query to extract the
    /// output schema and return `FlightInfo` with a ticket containing
    /// the SQL text.
    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        _request: Request<arrow_flight::FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let sql = &query.query;

        // Create a logical plan to extract the output schema without executing.
        let df = self
            .ctx
            .sql(sql)
            .await
            .map_err(|e| Status::invalid_argument(format!("SQL planning failed: {e}")))?;
        let schema = df.schema().inner().clone();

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
        _request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        let sql = String::from_utf8(ticket.statement_handle.to_vec())
            .map_err(|e| Status::invalid_argument(format!("invalid UTF-8 in ticket: {e}")))?;

        let df = self
            .ctx
            .sql(&sql)
            .await
            .map_err(|e| Status::invalid_argument(format!("SQL planning failed: {e}")))?;

        let schema = df.schema().inner().clone();
        let batch_stream = df
            .execute_stream()
            .await
            .map_err(|e| Status::internal(format!("SQL execution failed: {e}")))?;

        let flight_data_stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(
                batch_stream
                    .map_err(|e| arrow_flight::error::FlightError::ExternalError(Box::new(e))),
            )
            .map_err(|e| Status::internal(format!("flight encoding error: {e}")));

        Ok(Response::new(Box::pin(flight_data_stream)))
    }

    /// Return `FlightInfo` for a `GetCatalogs` request.
    async fn get_flight_info_catalogs(
        &self,
        query: CommandGetCatalogs,
        _request: Request<arrow_flight::FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        Self::metadata_flight_info(&query, &catalogs_schema())
    }

    /// Stream catalog names. `FlareDB` uses a single "datafusion" catalog.
    async fn do_get_catalogs(
        &self,
        _query: CommandGetCatalogs,
        _request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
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
        _request: Request<arrow_flight::FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        Self::metadata_flight_info(&query, &db_schemas_schema())
    }

    /// Stream schema names. `FlareDB` uses a single "public" schema.
    async fn do_get_schemas(
        &self,
        _query: CommandGetDbSchemas,
        _request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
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
        _request: Request<arrow_flight::FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        Self::metadata_flight_info(&query, &tables_schema())
    }

    /// Stream table metadata from the `DataFusion` catalog.
    async fn do_get_tables(
        &self,
        _query: CommandGetTables,
        _request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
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
        _request: Request<arrow_flight::FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        Self::metadata_flight_info(&query, &table_types_schema())
    }

    /// Stream supported table types. `FlareDB` only supports "TABLE".
    async fn do_get_table_types(
        &self,
        _query: CommandGetTableTypes,
        _request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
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
/// Blocks until the server shuts down (e.g. from a signal or error).
pub async fn start_flight_sql_server(addr: SocketAddr, ctx: SessionContext) -> Result<()> {
    let service = FlareFlightSqlService::new(ctx);
    let svc = FlightServiceServer::new(service);
    println!("Flight SQL server listening on {addr}");
    Server::builder()
        .add_service(svc)
        .serve(addr)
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

    /// Helper: start a Flight SQL server on a random port and return
    /// the address it's listening on.
    async fn start_test_server(ctx: SessionContext) -> SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind to random port");
        let addr = listener.local_addr().expect("local addr");

        let service = FlareFlightSqlService::new(ctx);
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

    #[test]
    fn service_creation() {
        let ctx = SessionContext::new();
        let service = FlareFlightSqlService::new(ctx);
        // Verify the service is Debug-printable (required by clippy).
        let debug_str = format!("{service:?}");
        assert!(
            debug_str.contains("FlareFlightSqlService"),
            "should be Debug-printable"
        );
    }

    #[tokio::test]
    async fn get_flight_info_returns_valid_schema() {
        let ctx = SessionContext::new();
        let addr = start_test_server(ctx).await;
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
        let addr = start_test_server(ctx).await;
        let mut client = connect_client(addr).await;

        let info = client
            .execute("SELECT 42 AS answer".to_string(), None)
            .await
            .expect("execute should succeed");

        let endpoint = &info.endpoint[0];
        let ticket = endpoint.ticket.as_ref().expect("ticket should be present");

        let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
            .expect("valid URI")
            .connect()
            .await
            .expect("connect for do_get");
        let mut flight_client = FlightServiceClient::new(channel);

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
        let addr = start_test_server(ctx).await;
        let mut client = connect_client(addr).await;

        let info = client
            .get_catalogs()
            .await
            .expect("get_catalogs should succeed");

        let endpoint = &info.endpoint[0];
        let ticket = endpoint.ticket.as_ref().expect("ticket should be present");

        let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
            .expect("valid URI")
            .connect()
            .await
            .expect("connect for do_get");
        let mut flight_client = FlightServiceClient::new(channel);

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
        let addr = start_test_server(ctx).await;
        let mut client = connect_client(addr).await;

        let info = client
            .get_table_types()
            .await
            .expect("get_table_types should succeed");

        let endpoint = &info.endpoint[0];
        let ticket = endpoint.ticket.as_ref().expect("ticket should be present");

        let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
            .expect("valid URI")
            .connect()
            .await
            .expect("connect for do_get");
        let mut flight_client = FlightServiceClient::new(channel);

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

        let addr = start_test_server(ctx).await;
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

        let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
            .expect("valid URI")
            .connect()
            .await
            .expect("connect for do_get");
        let mut flight_client = FlightServiceClient::new(channel);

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
        let addr = start_test_server(ctx).await;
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

        let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
            .expect("valid URI")
            .connect()
            .await
            .expect("connect for do_get");
        let mut flight_client = FlightServiceClient::new(channel);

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
        let addr = start_test_server(ctx).await;
        let mut client = connect_client(addr).await;

        let result = client
            .execute("SELECT FROM WHERE INVALID".to_string(), None)
            .await;

        assert!(result.is_err(), "invalid SQL should return an error");
    }
}
