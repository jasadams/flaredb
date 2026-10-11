// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end **contract** test for Phase 3: sealing a segment commits it as an
//! Iceberg snapshot, stamped with the Kafka offset watermark.
//!
//! Drives [`rust_olap::iceberg_sink::IcebergSink::commit_segment`] directly
//! against a live `MinIO` + iceberg-rest catalog (the same harness shape as the
//! star-tree e2e). This proves the core seal→commit machinery — a real,
//! interoperable Iceberg snapshot with the watermark in its summary and the rows
//! readable back — independently of the ingestion-loop wiring.
//!
//! ## Why `#[ignore]`
//!
//! Needs a container runtime (podman/docker), pulling `MinIO` + iceberg-rest:
//!
//! ```sh
//! systemctl --user start podman.socket
//! export DOCKER_HOST="unix://${XDG_RUNTIME_DIR}/podman/podman.sock"
//! export TESTCONTAINERS_RYUK_DISABLED=true
//! cargo test --test iceberg_sink_e2e -- --ignored --nocapture
//! ```

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use futures::TryStreamExt as _;
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableIdent};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalogBuilder,
};
use iceberg_storage_opendal::OpenDalStorageFactory;
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{GenericImage, ImageExt};

use rust_olap::iceberg_sink::{
    IcebergSink, IcebergSinkConfig, OffsetWatermark, PROP_KAFKA_OFFSETS, PROP_SEGMENT_ID,
    SegmentCommit, SegmentWriteConfig,
};
use rust_olap::ingestion::flush::{IcebergSegmentWrite, flush_batches_with_cube};
use rust_olap::object_storage::{ObjectStorageConfig, object_exists};

const MINIO_IMAGE: &str = "minio/minio";
const MINIO_TAG: &str = "RELEASE.2025-05-24T17-08-30Z";
const REST_IMAGE: &str = "apache/iceberg-rest-fixture";
const REST_TAG: &str = "1.10.1";
const ACCESS_KEY: &str = "admin";
const SECRET_KEY: &str = "password";
const REGION: &str = "us-east-1";
const BUCKET: &str = "warehouse";
const NAMESPACE: &str = "flaredb";

fn events_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        Field::new("country", DataType::Utf8, true),
        Field::new("device", DataType::Utf8, true),
        Field::new("duration_ms", DataType::Int64, true),
    ]))
}

fn events_batch() -> RecordBatch {
    RecordBatch::try_new(
        events_schema(),
        vec![
            Arc::new(StringArray::from(vec!["US", "DE", "US"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["ios", "web", "ios"])) as ArrayRef,
            Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef,
        ],
    )
    .expect("batch")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a container runtime (podman/docker); pulls MinIO + iceberg-rest images. \
            Run with --ignored."]
async fn seal_commits_iceberg_snapshot_with_offset_watermark() {
    let env = IcebergTestEnv::start("sink-commit").await;
    let sink = IcebergSink::connect(&env.sink_config())
        .await
        .expect("connect sink");

    let watermark = OffsetWatermark::new("events", vec![(0, 4242)]);
    let segment_id = "events__p0__o4242";
    let batch = events_batch();

    // ── Commit the sealed segment. ───────────────────────────────────────────
    let snapshot_id = sink
        .commit_segment(SegmentCommit {
            table: "events",
            arrow_schema: &events_schema(),
            batches: &[batch],
            segment_id,
            watermark: &watermark,
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        })
        .await
        .expect("commit_segment")
        .expect("a fresh segment must produce a snapshot")
        .snapshot_id;

    // ── Assert the snapshot exists with the watermark + segment id stamped. ───
    let catalog = env.read_catalog().await;
    let table = catalog
        .load_table(&TableIdent::new(
            NamespaceIdent::new(NAMESPACE.to_owned()),
            "events".to_owned(),
        ))
        .await
        .expect("load committed table");

    let snap = table
        .metadata()
        .snapshots()
        .find(|s| s.snapshot_id() == snapshot_id)
        .expect("committed snapshot present");
    let props = &snap.summary().additional_properties;
    assert_eq!(
        props.get(PROP_KAFKA_OFFSETS),
        Some(&"events:0=4242".to_owned()),
        "snapshot summary must carry the offset watermark"
    );
    assert_eq!(
        props.get(PROP_SEGMENT_ID),
        Some(&segment_id.to_owned()),
        "snapshot summary must carry the segment id"
    );

    // ── Assert the rows are readable back through the Iceberg scan. ───────────
    let scan = table.scan().build().expect("scan");
    let batches: Vec<RecordBatch> = scan
        .to_arrow()
        .await
        .expect("to_arrow")
        .try_collect()
        .await
        .expect("collect");
    let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total, 3, "all sealed rows must be readable from Iceberg");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a container runtime (podman/docker). Run with --ignored."]
async fn seal_iceberg_commit_is_idempotent() {
    let env = IcebergTestEnv::start("sink-idempotent").await;
    let sink = IcebergSink::connect(&env.sink_config())
        .await
        .expect("connect sink");

    let watermark = OffsetWatermark::new("events", vec![(0, 100)]);
    let segment_id = "events__p0__o100";

    let first = sink
        .commit_segment(SegmentCommit {
            table: "events",
            arrow_schema: &events_schema(),
            batches: &[events_batch()],
            segment_id,
            watermark: &watermark,
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        })
        .await
        .expect("first commit")
        .expect("first commit produces a snapshot")
        .snapshot_id;

    // Re-committing the same deterministic segment id must be a no-op.
    let second = sink
        .commit_segment(SegmentCommit {
            table: "events",
            arrow_schema: &events_schema(),
            batches: &[events_batch()],
            segment_id,
            watermark: &watermark,
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        })
        .await
        .expect("second commit");
    assert!(
        second.is_none(),
        "re-committing the same segment id must skip"
    );

    // Exactly one snapshot carries this segment id.
    let catalog = env.read_catalog().await;
    let table = catalog
        .load_table(&TableIdent::new(
            NamespaceIdent::new(NAMESPACE.to_owned()),
            "events".to_owned(),
        ))
        .await
        .expect("load table");
    let with_id = table
        .metadata()
        .snapshots()
        .filter(|s| {
            s.summary().additional_properties.get(PROP_SEGMENT_ID) == Some(&segment_id.to_owned())
        })
        .count();
    assert_eq!(with_id, 1, "the segment must be committed exactly once");
    assert_eq!(
        table.metadata().current_snapshot_id(),
        Some(first),
        "no second snapshot was appended"
    );
}

/// Single-copy step 4.1b (the flip), LIVE: with an Iceberg sink configured (M3),
/// the seal writes the data ONCE — to Iceberg — even though S3 is configured. It
/// must NOT write the `tables/…` object (the dual-write copy). Drives the real
/// `flush_batches_with_cube` M3 path against live MinIO + iceberg-rest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a container runtime (podman/docker). Run with --ignored."]
async fn m3_flush_writes_no_tables_object_only_iceberg() {
    let env = IcebergTestEnv::start("m3-single-write").await;
    let sink = IcebergSink::connect(&env.sink_config())
        .await
        .expect("connect sink");
    let s3 = env.object_store_config.clone();
    let data_dir = tempfile::tempdir().expect("tmp");
    let segment_id = "events__p0__o100";
    let watermark = OffsetWatermark::new("events", vec![(0, 100)]);

    let meta = flush_batches_with_cube(
        vec![events_batch()],
        "events",
        data_dir.path(),
        events_schema(),
        None, // star_tree_config
        None, // cube_index_config
        None, // inverted_index_columns
        None, // bloom_filter_columns
        None, // range_index_columns
        None, // sorted_column
        None, // no_dictionary_columns
        0,
        100,
        Some(&s3), // S3 IS configured — yet M3 must not upload tables/…
        Some(IcebergSegmentWrite {
            native_uuid: None,
            sink: &sink,
            watermark: &watermark,
            write_config: SegmentWriteConfig::default(),
        }),
    )
    .await
    .expect("M3 flush")
    .expect("non-empty batch returns Some");

    // The single copy lives in the Iceberg warehouse, NOT in `tables/…`.
    let loc = meta
        .parquet_location
        .expect("M3 records the Iceberg data-file URL");
    assert!(
        loc.contains("/wh/") && !loc.contains("/tables/"),
        "single copy must live in the Iceberg warehouse, not tables/…: {loc}"
    );

    // The `tables/…` dual-write object must NOT exist in S3.
    let tables_key = s3.segment_key("events", segment_id);
    assert!(
        !object_exists(&s3, &tables_key)
            .await
            .expect("check tables/… object"),
        "M3 single-write must not write the tables/… object ({tables_key})"
    );

    // No local data.parquet was written either.
    let local = data_dir
        .path()
        .join("tables")
        .join("events")
        .join(segment_id)
        .join("data.parquet");
    assert!(!local.exists(), "M3 must not write a local data.parquet");

    // The rows are committed to Iceberg and readable.
    let committed = sink.committed_data_files("events").await.expect("files");
    assert_eq!(committed.len(), 1, "one Iceberg data file for the segment");
    assert_eq!(committed[0].url, loc);
    assert_eq!(committed[0].segment_id, segment_id);
}

// ───────────────────────── container harness ────────────────────────────────

/// Running `MinIO` + iceberg-rest, with connection facts. Per-test-unique container
/// names (token + PID) so the suite can run concurrently (Ryuk is disabled).
struct IcebergTestEnv {
    _minio: testcontainers::ContainerAsync<GenericImage>,
    _mc: testcontainers::ContainerAsync<GenericImage>,
    _rest: testcontainers::ContainerAsync<GenericImage>,
    rest_uri: String,
    object_store_config: ObjectStorageConfig,
}

impl IcebergTestEnv {
    async fn start(token: &str) -> Self {
        let uid = format!("{}-{token}", std::process::id());
        let network = format!("flaredb_iceberg_sink_test_{uid}");
        let minio_alias = format!("minio-{uid}");

        let minio = GenericImage::new(MINIO_IMAGE, MINIO_TAG)
            .with_exposed_port(ContainerPort::Tcp(9000))
            .with_wait_for(WaitFor::message_on_stderr("API:"))
            .with_env_var("MINIO_ROOT_USER", ACCESS_KEY)
            .with_env_var("MINIO_ROOT_PASSWORD", SECRET_KEY)
            .with_env_var("MINIO_DOMAIN", &minio_alias)
            .with_network(&network)
            .with_container_name(&minio_alias)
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

        let mc = GenericImage::new("minio/mc", "latest")
            .with_entrypoint("/bin/sh")
            .with_wait_for(WaitFor::message_on_stdout("MC_BUCKET_READY"))
            .with_network(&network)
            .with_cmd([
                "-c".to_owned(),
                format!(
                    "until mc alias set m http://{minio_alias}:9000 {ACCESS_KEY} {SECRET_KEY}; \
                     do sleep 1; done; mc mb --ignore-existing m/{BUCKET} && \
                     echo MC_BUCKET_READY && sleep infinity"
                ),
            ])
            .start()
            .await
            .expect("mc bucket-init should create the warehouse bucket");

        let rest = GenericImage::new(REST_IMAGE, REST_TAG)
            .with_exposed_port(ContainerPort::Tcp(8181))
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
            .with_env_var("CATALOG_S3_ENDPOINT", format!("http://{minio_alias}:9000"))
            .with_env_var("CATALOG_S3_PATH__STYLE__ACCESS", "true")
            .with_network(&network)
            .start()
            .await
            .expect("iceberg-rest fixture should start");

        let rest_host_port = rest.get_host_port_ipv4(8181).await.expect("REST host port");
        let rest_host = rest.get_host().await.expect("REST host");
        let rest_uri = format!("http://{rest_host}:{rest_host_port}");

        let object_store_config = ObjectStorageConfig {
            endpoint: minio_host_endpoint,
            bucket: BUCKET.to_owned(),
            access_key_id: ACCESS_KEY.to_owned(),
            secret_access_key: SECRET_KEY.to_owned(),
            region: REGION.to_owned(),
            allow_http: true,
        };

        Self {
            _minio: minio,
            _mc: mc,
            _rest: rest,
            rest_uri,
            object_store_config,
        }
    }

    fn sink_config(&self) -> IcebergSinkConfig {
        IcebergSinkConfig {
            catalog_name: "owned".to_owned(),
            uri: self.rest_uri.clone(),
            warehouse: format!("s3://{BUCKET}/wh"),
            namespace: NAMESPACE.to_owned(),
            object_store: self.object_store_config.clone(),
        }
    }

    /// A separate read-only catalog handle for asserting the committed state.
    async fn read_catalog(&self) -> impl Catalog {
        use iceberg::io::{
            S3_ACCESS_KEY_ID, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY,
        };
        let props = HashMap::from([
            (REST_CATALOG_PROP_URI.to_owned(), self.rest_uri.clone()),
            (
                REST_CATALOG_PROP_WAREHOUSE.to_owned(),
                format!("s3://{BUCKET}/wh"),
            ),
            (
                S3_ENDPOINT.to_owned(),
                self.object_store_config.endpoint.clone(),
            ),
            (S3_ACCESS_KEY_ID.to_owned(), ACCESS_KEY.to_owned()),
            (S3_SECRET_ACCESS_KEY.to_owned(), SECRET_KEY.to_owned()),
            (S3_REGION.to_owned(), REGION.to_owned()),
            (S3_PATH_STYLE_ACCESS.to_owned(), "true".to_owned()),
        ]);
        RestCatalogBuilder::default()
            .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
                customized_credential_load: None,
            }))
            .load("read", props)
            .await
            .expect("read catalog")
    }
}
