// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Hermetic integration test for `ATTACH ICEBERG CATALOG` (Phase 0, Task 5).
//!
//! Brings up **`MinIO`** + an **Apache iceberg-rest-fixture** via testcontainers,
//! seeds an *unpartitioned* table through iceberg-rust's own writer stack (pure
//! Rust — no pyiceberg/Spark), then proves `FlareDB` can `ATTACH ICEBERG CATALOG`
//! and `SELECT` the seeded rows back through the live `DataFusion`
//! `SessionContext`, alongside a native in-memory table (coexistence).
//!
//! ## Why `#[ignore]`
//!
//! This test needs a container runtime and pulls two images, so it is gated
//! behind `#[ignore]` to keep plain `cargo test` fast and to respect the `-j 2`
//! link-parallelism constraint on this machine. Run it explicitly:
//!
//! ```sh
//! # This project uses podman, not docker. Point testcontainers at the podman
//! # socket (rootless example):
//! systemctl --user start podman.socket
//! export DOCKER_HOST="unix://${XDG_RUNTIME_DIR}/podman/podman.sock"
//! # testcontainers' Ryuk reaper expects a privileged-ish runtime; podman
//! # rootless can't run it — disable it:
//! export TESTCONTAINERS_RYUK_DISABLED=true
//!
//! cargo test --test iceberg_attach_e2e -- --ignored --nocapture
//! ```
//!
//! ## Networking model (the fiddly part)
//!
//! The REST catalog stamps a fixed S3 endpoint into every table's metadata
//! (`CATALOG_S3_ENDPOINT`). Both the REST container *and* our host test process
//! must resolve that same endpoint to the same `MinIO`. We solve this by:
//!   1. Putting `MinIO` and the REST fixture on a shared testcontainers network.
//!   2. Pointing the REST fixture's `CATALOG_S3_ENDPOINT` at `MinIO`'s in-network
//!      alias (`http://minio:9000`).
//!   3. Mapping `MinIO`'s port 9000 to a fixed host port and configuring an
//!      `/etc/hosts`-style alias so the host can reach `minio:9000` too — done
//!      here by reusing the in-network alias hostname on the host via the
//!      container's mapped port. Our `FlareDB` `FileIO` is pointed at the
//!      host-mapped `MinIO` endpoint; the data-file *paths* (bucket/key) are
//!      endpoint-relative, so a host-side endpoint with the same bucket resolves
//!      the same objects.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use datafusion::prelude::SessionContext;
use iceberg::spec::{DataFileFormat, NestedField, PrimitiveType, Schema as IcebergSchema, Type};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalogBuilder,
};
use iceberg_storage_opendal::OpenDalStorageFactory;
use parquet::file::properties::WriterProperties;
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{GenericImage, ImageExt};

use rust_olap::iceberg_attach::{attach_iceberg_catalog, parse_attach_iceberg_catalog};
use rust_olap::object_storage::ObjectStorageConfig;

const MINIO_IMAGE: &str = "minio/minio";
const MINIO_TAG: &str = "RELEASE.2025-05-24T17-08-30Z";
const REST_IMAGE: &str = "apache/iceberg-rest-fixture";
const REST_TAG: &str = "1.10.1";

const ACCESS_KEY: &str = "admin";
const SECRET_KEY: &str = "password";
const REGION: &str = "us-east-1";
const BUCKET: &str = "warehouse";

/// `MinIO` alias used both inside the container network and (via mapped port) from
/// the host. Keeping a single hostname makes the catalog-stamped S3 endpoint
/// resolvable from both sides.
const MINIO_ALIAS: &str = "minio";

/// Full hermetic round-trip: seed via iceberg-rust, read via `FlareDB` ATTACH.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a container runtime (podman/docker); pulls MinIO + iceberg-rest images. \
            See module docs for DOCKER_HOST/Ryuk setup. Run with --ignored."]
async fn attach_iceberg_catalog_reads_seeded_unpartitioned_table() {
    // ── 1. Bring up MinIO ────────────────────────────────────────────────────
    let minio = GenericImage::new(MINIO_IMAGE, MINIO_TAG)
        .with_exposed_port(ContainerPort::Tcp(9000))
        .with_wait_for(WaitFor::message_on_stderr("API:"))
        .with_env_var("MINIO_ROOT_USER", ACCESS_KEY)
        .with_env_var("MINIO_ROOT_PASSWORD", SECRET_KEY)
        .with_env_var("MINIO_DOMAIN", MINIO_ALIAS)
        .with_network("flaredb_iceberg_test")
        .with_container_name("minio")
        .with_cmd(["server", "/data"])
        .start()
        .await
        .expect("MinIO container should start (is DOCKER_HOST pointed at podman?)");

    let minio_host_port = minio
        .get_host_port_ipv4(9000)
        .await
        .expect("MinIO host port");
    let minio_host = minio.get_host().await.expect("MinIO host");
    let minio_host_endpoint = format!("http://{minio_host}:{minio_host_port}");

    // Create the warehouse bucket via a `minio/mc` one-shot on the same network.
    // object_store has no create-bucket API, and MinIO does NOT auto-create a
    // bucket on object PUT (it returns NoSuchBucket) — so we run `mc mb`, print a
    // readiness marker, then idle so testcontainers' wait strategy is satisfied
    // and the container stays up for the rest of the test.
    let _mc_init = GenericImage::new("minio/mc", "latest")
        .with_entrypoint("/bin/sh")
        .with_wait_for(WaitFor::message_on_stdout("MC_BUCKET_READY"))
        .with_network("flaredb_iceberg_test")
        .with_cmd([
            "-c".to_owned(),
            format!(
                "until mc alias set m http://{MINIO_ALIAS}:9000 {ACCESS_KEY} {SECRET_KEY}; \
                 do sleep 1; done; mc mb --ignore-existing m/{BUCKET} && \
                 echo MC_BUCKET_READY && sleep infinity"
            ),
        ])
        .start()
        .await
        .expect("mc bucket-init should create the warehouse bucket");

    // ── 2. Bring up the REST catalog fixture, pointed at MinIO in-network ─────
    let rest = GenericImage::new(REST_IMAGE, REST_TAG)
        .with_exposed_port(ContainerPort::Tcp(8181))
        // The fixture's JVM/logback writes to STDERR, and the HTTP port is only
        // bound once Jetty logs "Started ServerConnector" — wait on that exact
        // marker (waiting on the first generic "INFO" races ahead of the listener).
        .with_wait_for(WaitFor::message_on_stderr("Started ServerConnector"))
        .with_env_var("AWS_ACCESS_KEY_ID", ACCESS_KEY)
        .with_env_var("AWS_SECRET_ACCESS_KEY", SECRET_KEY)
        .with_env_var("AWS_REGION", REGION)
        .with_env_var(
            "CATALOG_CATALOG__IMPL",
            "org.apache.iceberg.jdbc.JdbcCatalog",
        )
        .with_env_var(
            "CATALOG_URI",
            "jdbc:sqlite:file:/tmp/iceberg_rest_mode=memory",
        )
        .with_env_var("CATALOG_WAREHOUSE", format!("s3://{BUCKET}/wh"))
        .with_env_var("CATALOG_IO__IMPL", "org.apache.iceberg.aws.s3.S3FileIO")
        .with_env_var("CATALOG_S3_ENDPOINT", format!("http://{MINIO_ALIAS}:9000"))
        .with_env_var("CATALOG_S3_PATH__STYLE__ACCESS", "true")
        .with_network("flaredb_iceberg_test")
        .start()
        .await
        .expect("iceberg-rest fixture should start");

    let rest_host_port = rest.get_host_port_ipv4(8181).await.expect("REST host port");
    let rest_host = rest.get_host().await.expect("REST host");
    let rest_uri = format!("http://{rest_host}:{rest_host_port}");

    // ── 3. Seed an unpartitioned table via iceberg-rust's own writer ─────────
    // The catalog (both for seeding and for FlareDB) must use the *host-mapped*
    // MinIO endpoint so the writer's data-file PUTs and FlareDB's GETs both land.
    let seed_props = catalog_props(&rest_uri, &minio_host_endpoint);
    let expected = seed_unpartitioned_table(&seed_props).await;

    // ── 4. ATTACH the catalog into a FlareDB SessionContext + a native table ──
    let ctx = SessionContext::new();
    register_native_table(&ctx);

    let object_store_config = ObjectStorageConfig {
        endpoint: minio_host_endpoint.clone(),
        bucket: BUCKET.to_owned(),
        access_key_id: ACCESS_KEY.to_owned(),
        secret_access_key: SECRET_KEY.to_owned(),
        region: REGION.to_owned(),
        allow_http: true,
    };

    let attach_sql = format!(
        "ATTACH ICEBERG CATALOG lake OPTIONS (uri='{rest_uri}', warehouse='s3://{BUCKET}/wh')"
    );
    let request = parse_attach_iceberg_catalog(&attach_sql)
        .expect("attach parse should succeed")
        .expect("should be an attach statement");
    attach_iceberg_catalog(&ctx, &request, Some(&object_store_config))
        .await
        .expect("attach should connect to the REST catalog and register it");

    // ── 5–7. Coexistence + correctness queries ───────────────────────────────
    assert_attached_catalog_queries(&ctx, expected.len()).await;
}

/// Steps 5–7: prove the native table still resolves (coexistence) and the
/// attached Iceberg table answers COUNT and a filtered projection correctly.
async fn assert_attached_catalog_queries(ctx: &SessionContext, expected_rows: usize) {
    // Coexistence: the native in-memory table resolves in the same context.
    let native = ctx
        .sql("SELECT COUNT(*) AS n FROM native_demo")
        .await
        .expect("native query plans")
        .collect()
        .await
        .expect("native query runs");
    assert_eq!(
        scalar_i64(&native),
        3,
        "native in-memory table must coexist"
    );

    // Correctness: COUNT(*) over the Iceberg table.
    let count = ctx
        .sql("SELECT COUNT(*) AS n FROM lake.demo.events")
        .await
        .expect("iceberg count plans")
        .collect()
        .await
        .expect("iceberg count runs");
    assert_eq!(
        scalar_i64(&count),
        i64::try_from(expected_rows).unwrap(),
        "Iceberg COUNT(*) must match seeded row count"
    );

    // Correctness: filtered projection.
    let filtered = ctx
        .sql("SELECT name FROM lake.demo.events WHERE id = 2")
        .await
        .expect("iceberg filter plans")
        .collect()
        .await
        .expect("iceberg filter runs");
    let names: Vec<String> = filtered
        .iter()
        .flat_map(|b| {
            let col = b
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("name column is Utf8");
            (0..col.len())
                .map(|i| col.value(i).to_owned())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        names,
        vec!["beta".to_owned()],
        "filtered projection must return the row with id=2"
    );
}

/// Build the catalog property map: REST uri + warehouse + S3 `FileIO` props.
fn catalog_props(rest_uri: &str, minio_endpoint: &str) -> HashMap<String, String> {
    use iceberg::io::{
        S3_ACCESS_KEY_ID, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY,
    };
    HashMap::from([
        (REST_CATALOG_PROP_URI.to_owned(), rest_uri.to_owned()),
        (
            REST_CATALOG_PROP_WAREHOUSE.to_owned(),
            format!("s3://{BUCKET}/wh"),
        ),
        (S3_ENDPOINT.to_owned(), minio_endpoint.to_owned()),
        (S3_ACCESS_KEY_ID.to_owned(), ACCESS_KEY.to_owned()),
        (S3_SECRET_ACCESS_KEY.to_owned(), SECRET_KEY.to_owned()),
        (S3_REGION.to_owned(), REGION.to_owned()),
        (S3_PATH_STYLE_ACCESS.to_owned(), "true".to_owned()),
    ])
}

/// Seed a 3-row unpartitioned `demo.events(id int, name string)` table and
/// return the seeded rows for assertions.
async fn seed_unpartitioned_table(props: &HashMap<String, String>) -> Vec<(i32, String)> {
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        }))
        .load("seed", props.clone())
        .await
        .expect("seed: load REST catalog");

    let ns = NamespaceIdent::new("demo".to_owned());
    catalog
        .create_namespace(&ns, HashMap::new())
        .await
        .expect("seed: create namespace");

    let schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .expect("seed: build schema");

    let table_creation = TableCreation::builder()
        .name("events".to_owned())
        .schema(schema.clone())
        .build();
    let table = catalog
        .create_table(&ns, table_creation)
        .await
        .expect("seed: create table");

    let arrow_schema: Arc<ArrowSchema> = Arc::new(
        table
            .metadata()
            .current_schema()
            .as_ref()
            .try_into()
            .expect("seed: arrow schema"),
    );

    let location_generator =
        DefaultLocationGenerator::new(table.metadata()).expect("seed: location gen");
    let file_name_generator =
        DefaultFileNameGenerator::new("seed".to_owned(), None, DataFileFormat::Parquet);
    let parquet_writer_builder = ParquetWriterBuilder::new(
        WriterProperties::default(),
        table.metadata().current_schema().clone(),
    );
    let rolling_file_writer_builder = RollingFileWriterBuilder::new_with_default_file_size(
        parquet_writer_builder,
        table.file_io().clone(),
        location_generator,
        file_name_generator,
    );
    let data_file_writer_builder = DataFileWriterBuilder::new(rolling_file_writer_builder);
    let mut writer = data_file_writer_builder
        .build(None)
        .await
        .expect("seed: build writer");

    let rows = vec![
        (1, "alpha".to_owned()),
        (2, "beta".to_owned()),
        (3, "gamma".to_owned()),
    ];
    let ids = Int32Array::from(rows.iter().map(|(i, _)| *i).collect::<Vec<_>>());
    let names = StringArray::from(
        rows.iter()
            .map(|(_, n)| Some(n.as_str()))
            .collect::<Vec<_>>(),
    );
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![Arc::new(ids) as ArrayRef, Arc::new(names) as ArrayRef],
    )
    .expect("seed: record batch");

    writer.write(batch).await.expect("seed: write batch");
    let data_files = writer.close().await.expect("seed: close writer");

    let tx = Transaction::new(&table);
    let append = tx.fast_append().add_data_files(data_files);
    let tx = append.apply(tx).expect("seed: apply append");
    tx.commit(&catalog).await.expect("seed: commit append");

    rows
}

/// Register a small native in-memory table to prove native + Iceberg coexist in
/// one `SessionContext`.
fn register_native_table(ctx: &SessionContext) {
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "v",
        DataType::Int32,
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(Int32Array::from(vec![10, 20, 30])) as ArrayRef],
    )
    .expect("native batch");
    ctx.register_batch("native_demo", batch)
        .expect("register native table");
}

/// Extract a single i64 scalar from a one-cell `COUNT(*)` result.
fn scalar_i64(batches: &[RecordBatch]) -> i64 {
    let col = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count column is Int64");
    col.value(0)
}
