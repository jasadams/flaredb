//! A private Iceberg REST catalog and MinIO warehouse for the container-backed
//! Iceberg integration tests (`iceberg_interop_e2e`, `iceberg_attach_e2e`,
//! `iceberg_startree_e2e`).
//!
//! Include it with `#[path = "common/iceberg_rest_stack.rs"] mod
//! iceberg_rest_stack;` from the test that needs it — **not** from
//! `tests/integration/common/mod.rs`, which every non-container test crate compiles and
//! which must not pull `testcontainers` in.
//!
//! Every stack is private: its own network, container names and host ports, with
//! a time-based unique suffix, so parallel tests and other agents on the same
//! machine never collide. Containers and the network are removed when the stack
//! is dropped.
//!
//! Images are pinned by tag. Docker Hub no longer serves `minio/minio` or
//! `minio/mc`; `bitnamilegacy/minio:2025.5.24` is the same MinIO release the old
//! `RELEASE.2025-05-24T17-08-30Z` tag carried, and its entrypoint creates the
//! warehouse bucket (`MINIO_DEFAULT_BUCKETS`) before the server starts.

use std::collections::HashMap;

use anyhow::{Context, Result};
use iceberg::io::{
    S3_ACCESS_KEY_ID, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY,
};
use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE};
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

use rust_olap::object_storage::ObjectStorageConfig;

/// `apache/iceberg-rest-fixture` — a real REST catalog server (Java).
pub const REST_IMAGE: &str = "apache/iceberg-rest-fixture";
pub const REST_TAG: &str = "1.10.1";
/// MinIO 2025.5.24 from Bitnami's frozen legacy namespace (see the module docs).
pub const MINIO_IMAGE: &str = "bitnamilegacy/minio";
pub const MINIO_TAG: &str = "2025.5.24";

pub const ACCESS_KEY: &str = "admin";
pub const SECRET_KEY: &str = "password";
pub const REGION: &str = "us-east-1";
pub const BUCKET: &str = "warehouse";
pub const WAREHOUSE_PREFIX: &str = "wh";

/// A running REST catalog and its warehouse, both reachable from this process.
pub struct IcebergRestStack {
    // Kept alive for the duration of the test; dropped (and removed) with it.
    _minio: ContainerAsync<GenericImage>,
    _rest: ContainerAsync<GenericImage>,
    /// The catalog endpoint this process connects to.
    pub rest_uri: String,
    /// The warehouse's S3 configuration, with the host-mapped MinIO endpoint.
    pub object_store: ObjectStorageConfig,
}

impl IcebergRestStack {
    /// Start a private catalog and warehouse for `test` (a short, unique label).
    pub async fn start(test: &str) -> Result<Self> {
        // Docker resolves a container name only while it is a DNS label (at most
        // 63 characters), so the suffix is short and hex.
        let suffix = format!(
            "{:x}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock after the epoch")
                .as_nanos()
                % 0xffff_ffff
        );
        let network = format!("fdb-iceberg-{test}-{suffix}");
        let minio_name = format!("fdb-{test}-minio-{suffix}");
        assert!(
            minio_name.len() < 64,
            "container names must stay resolvable DNS labels: {minio_name}"
        );

        let minio = GenericImage::new(MINIO_IMAGE, MINIO_TAG)
            .with_exposed_port(ContainerPort::Tcp(9000))
            .with_wait_for(WaitFor::message_on_stderr("API:"))
            .with_env_var("MINIO_ROOT_USER", ACCESS_KEY)
            .with_env_var("MINIO_ROOT_PASSWORD", SECRET_KEY)
            // Bitnami's entrypoint creates this bucket before starting the server.
            .with_env_var("MINIO_DEFAULT_BUCKETS", BUCKET)
            .with_network(network.as_str())
            .with_container_name(minio_name.as_str())
            .start()
            .await
            .context("start the MinIO warehouse")?;

        let minio_host = minio.get_host().await.context("MinIO host")?;
        let minio_port = minio
            .get_host_port_ipv4(9000)
            .await
            .context("MinIO host port")?;
        let minio_endpoint = format!("http://{minio_host}:{minio_port}");

        let rest = GenericImage::new(REST_IMAGE, REST_TAG)
            .with_exposed_port(ContainerPort::Tcp(8181))
            // The fixture's JVM logs to stderr; the HTTP listener is up only once
            // Jetty reports this connector.
            .with_wait_for(WaitFor::message_on_stderr("Started ServerConnector"))
            .with_env_var("AWS_ACCESS_KEY_ID", ACCESS_KEY)
            .with_env_var("AWS_SECRET_ACCESS_KEY", SECRET_KEY)
            .with_env_var("AWS_REGION", REGION)
            .with_env_var(
                "CATALOG_CATALOG__IMPL",
                "org.apache.iceberg.jdbc.JdbcCatalog",
            )
            .with_env_var("CATALOG_URI", "jdbc:sqlite:file:/tmp/iceberg_rest_mode=memory")
            .with_env_var("CATALOG_WAREHOUSE", format!("s3://{BUCKET}/{WAREHOUSE_PREFIX}"))
            .with_env_var("CATALOG_IO__IMPL", "org.apache.iceberg.aws.s3.S3FileIO")
            // In-network alias so the catalog can reach the warehouse; clients
            // override it with the host-mapped endpoint below.
            .with_env_var("CATALOG_S3_ENDPOINT", format!("http://{minio_name}:9000"))
            .with_env_var("CATALOG_S3_PATH__STYLE__ACCESS", "true")
            .with_network(network.as_str())
            .start()
            .await
            .context("start the iceberg-rest fixture catalog")?;

        let rest_host = rest.get_host().await.context("REST catalog host")?;
        let rest_port = rest
            .get_host_port_ipv4(8181)
            .await
            .context("REST catalog host port")?;

        Ok(Self {
            _minio: minio,
            _rest: rest,
            rest_uri: format!("http://{rest_host}:{rest_port}"),
            object_store: ObjectStorageConfig {
                endpoint: minio_endpoint,
                bucket: BUCKET.to_owned(),
                access_key_id: ACCESS_KEY.to_owned(),
                secret_access_key: SECRET_KEY.to_owned(),
                region: REGION.to_owned(),
                allow_http: true,
            },
        })
    }

    /// The warehouse location the REST catalog serves tables from.
    pub fn warehouse(&self) -> String {
        format!("s3://{BUCKET}/{WAREHOUSE_PREFIX}")
    }

    /// Catalog properties for an iceberg-rust client: URI, warehouse and the S3
    /// FileIO settings for the host-mapped MinIO endpoint.
    ///
    /// Not every test that includes this module seeds through iceberg-rust, so a
    /// given crate may not use this; that is not dead code across the suite.
    #[allow(
        dead_code,
        reason = "not every test that includes this module seeds through iceberg-rust"
    )]
    pub fn catalog_props(&self) -> HashMap<String, String> {
        HashMap::from([
            (REST_CATALOG_PROP_URI.to_owned(), self.rest_uri.clone()),
            (REST_CATALOG_PROP_WAREHOUSE.to_owned(), self.warehouse()),
            (S3_ENDPOINT.to_owned(), self.object_store.endpoint.clone()),
            (S3_ACCESS_KEY_ID.to_owned(), ACCESS_KEY.to_owned()),
            (S3_SECRET_ACCESS_KEY.to_owned(), SECRET_KEY.to_owned()),
            (S3_REGION.to_owned(), REGION.to_owned()),
            (S3_PATH_STYLE_ACCESS.to_owned(), "true".to_owned()),
        ])
    }
}
