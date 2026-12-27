//! The server's one integration-test crate. The shared fixtures are the
//! engine's.

#[path = "../../../flaredb-engine/tests/integration/common/mod.rs"]
mod common;
#[path = "../../../flaredb-kafka/tests/integration/redpanda.rs"]
mod redpanda;

#[path = "../../src/flight_sql.rs"]
mod flight_sql;
#[path = "../../src/http_api.rs"]
mod http_api;

mod ingestion_env_e2e;
#[cfg(target_os = "linux")]
mod jemalloc_e2e;
mod query_path_e2e;
mod query_timeout_e2e;
mod s3_upsert_concurrent_e2e;
mod server_process_e2e;
