// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end **contract** test for Phase 5a: a stateless READ replica serves an
//! owned table's committed cold data **from the shared Iceberg catalog + index
//! store, with NO local `catalog.json`** — the "spin up a node, query terabytes
//! in S3" story.
//!
//! A writer commits a segment to the owned Iceberg catalog, builds the owned
//! star-tree, and publishes the table's star-tree config to Iceberg table
//! properties. Then a **fresh replica** — a new sink + new registry + an empty
//! temp dir (no `catalog.json`) — hydrates its catalog purely from Iceberg
//! (schema from the table, star-tree config from the property, readiness
//! rediscovered from the shared index store) and answers the same `GROUP BY`
//! with identical results.
//!
//! ## Why `#[ignore]`
//!
//! Needs a container runtime (podman/docker), pulling `MinIO` + iceberg-rest:
//!
//! ```sh
//! systemctl --user start podman.socket
//! export DOCKER_HOST="unix://${XDG_RUNTIME_DIR}/podman/podman.sock"
//! export TESTCONTAINERS_RYUK_DISABLED=true
//! cargo test --test iceberg_read_replica_e2e -- --ignored --nocapture
//! ```

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{GenericImage, ImageExt};

use rust_olap::catalog::Catalog;
use rust_olap::iceberg_sink::{
    IcebergSink, IcebergSinkConfig, OWNED_CATALOG_NAME, OffsetWatermark,
};
use rust_olap::iceberg_startree::ddl::{execute_startree_ddl, parse_startree_ddl};
use rust_olap::iceberg_startree::{IcebergSegmentSource, IcebergStarTreeRegistry};
use rust_olap::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use rust_olap::object_storage::ObjectStorageConfig;
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::schema_provider::OlapSchema;
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};

const MINIO_IMAGE: &str = "minio/minio";
const MINIO_TAG: &str = "RELEASE.2025-05-24T17-08-30Z";
const REST_IMAGE: &str = "apache/iceberg-rest-fixture";
const REST_TAG: &str = "1.10.1";
const ACCESS_KEY: &str = "admin";
const SECRET_KEY: &str = "password";
const REGION: &str = "us-east-1";
const BUCKET: &str = "warehouse";
const NAMESPACE: &str = "bench";
const SEGMENT_ID: &str = "events__p0__o100";

fn rows() -> Vec<(&'static str, i64)> {
    vec![("US", 10), ("DE", 20), ("US", 30), ("JP", 40)]
}

fn expected_sums() -> Vec<(String, i64)> {
    let mut by: HashMap<String, i64> = HashMap::new();
    for (c, v) in rows() {
        *by.entry(c.to_owned()).or_default() += v;
    }
    let mut v: Vec<(String, i64)> = by.into_iter().collect();
    v.sort();
    v
}

fn events_schema() -> SchemaRef {
    Arc::new(ArrowSchema::new(vec![
        Field::new("country", DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
    ]))
}

fn events_batch() -> RecordBatch {
    let r = rows();
    RecordBatch::try_new(
        events_schema(),
        vec![
            Arc::new(StringArray::from(
                r.iter().map(|(c, _)| *c).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                r.iter().map(|(_, v)| *v).collect::<Vec<_>>(),
            )) as ArrayRef,
        ],
    )
    .expect("batch")
}

fn star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["country".to_owned()],
        metric_aggregations: vec![MetricAggregation {
            column: "v".to_owned(),
            functions: vec![AggregationFunction::Sum],
        }],
        max_leaf_records: 1,
    }
}

fn collect_sums(batches: &[RecordBatch]) -> Vec<(String, i64)> {
    let mut out: Vec<(String, i64)> = Vec::new();
    for b in batches {
        let c = b
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country");
        let s = b
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum");
        for i in 0..b.num_rows() {
            out.push((c.value(i).to_owned(), s.value(i)));
        }
    }
    out.sort();
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a container runtime (podman/docker); pulls MinIO + iceberg-rest images. \
            Run with --ignored."]
async fn read_replica_serves_committed_from_iceberg() {
    let env = IcebergTestEnv::start("replica").await;
    let s3 = Arc::new(env.object_store_config.clone());
    let cfg = star_tree_config();

    // ── Writer: commit a segment, build the owned star-tree, publish the config. ──
    let writer_sink = Arc::new(
        IcebergSink::connect(&env.sink_config())
            .await
            .expect("writer sink"),
    );
    writer_sink
        .commit_segment(
            "events",
            &events_schema(),
            &[events_batch()],
            SEGMENT_ID,
            &OffsetWatermark::new("events", vec![(0, 100)]),
            0,
        )
        .await
        .expect("commit")
        .expect("snapshot");

    let writer_registry = Arc::new(IcebergStarTreeRegistry::new());
    writer_registry
        .register_catalog(
            OWNED_CATALOG_NAME,
            writer_sink.catalog(),
            Some(Arc::clone(&s3)),
        )
        .expect("register owned catalog");
    writer_registry
        .set_index_store(Arc::clone(&s3), "flaredb-index")
        .expect("index store");
    let ddl = parse_startree_ddl(&format!(
        "CREATE STARTREE INDEX ON {OWNED_CATALOG_NAME}.{NAMESPACE}.events \
         DIMENSIONS (country) METRICS (SUM(v))"
    ))
    .expect("parse")
    .expect("ddl");
    execute_startree_ddl(&ddl, &writer_registry)
        .await
        .expect("build owned star-tree");
    await_ready(
        &writer_registry,
        &format!("{OWNED_CATALOG_NAME}.{NAMESPACE}.events"),
        Duration::from_secs(90),
    )
    .await;
    // Publish the table's star-tree config so a replica can learn it from Iceberg.
    writer_sink
        .set_table_star_tree_config("events", &cfg)
        .await
        .expect("publish star-tree config");

    // ── Replica: a FRESH sink + registry + empty temp dir — NO catalog.json. ──
    let replica_sink = Arc::new(
        IcebergSink::connect(&env.sink_config())
            .await
            .expect("replica sink"),
    );
    let replica_registry = Arc::new(IcebergStarTreeRegistry::new());
    replica_registry
        .register_catalog(
            OWNED_CATALOG_NAME,
            replica_sink.catalog(),
            Some(Arc::clone(&s3)),
        )
        .expect("register owned catalog (replica)");
    replica_registry
        .set_index_store(Arc::clone(&s3), "flaredb-index")
        .expect("index store (replica)");

    let replica_data_dir = tempfile::tempdir().expect("tmp").keep();
    assert!(
        !replica_data_dir.join("catalog.json").exists(),
        "replica must start with NO local catalog.json"
    );

    // Hydrate the entire catalog from Iceberg (schema + config + readiness).
    let replica_catalog = Arc::new(RwLock::new(
        replica_sink
            .hydrate_replica_catalog(&replica_registry, &replica_data_dir)
            .await
            .expect("hydrate replica catalog from Iceberg"),
    ));

    let replica_ctx = build_query_engine(
        &env,
        &replica_catalog,
        &replica_registry,
        &replica_sink,
        &replica_data_dir,
    );

    // ── The contract: the replica answers the committed cold query from Iceberg,
    //    identical to the writer's data, with no local catalog or segments. ──
    let got = {
        let batches = replica_ctx
            .sql("SELECT country, SUM(v) FROM events GROUP BY country")
            .await
            .expect("sql")
            .collect()
            .await
            .expect("collect");
        collect_sums(&batches)
    };
    assert_eq!(
        got,
        expected_sums(),
        "the stateless replica must serve committed data from Iceberg (no catalog.json)"
    );
}

/// Build a query engine (`OlapSchema` + optimizer + planner wired with the sink,
/// segment source, and owned catalog) over the given catalog.
fn build_query_engine(
    env: &IcebergTestEnv,
    catalog: &Arc<RwLock<Catalog>>,
    registry: &Arc<IcebergStarTreeRegistry>,
    sink: &Arc<IcebergSink>,
    data_dir: &Path,
) -> SessionContext {
    let s3 = Arc::new(env.object_store_config.clone());
    let index_cache = Arc::new(StarTreeIndexCache::new(256 * 1024 * 1024));
    let inverted_cache = Arc::new(InvertedIndexCache::new(64 * 1024 * 1024));
    let bloom_cache = Arc::new(BloomFilterCache::new(64 * 1024 * 1024));
    let range_cache = Arc::new(RangeIndexCache::new(64 * 1024 * 1024));
    let artifact_dir = tempfile::tempdir().expect("tmp").keep();
    let source = Arc::new(IcebergSegmentSource::new(
        Arc::clone(registry),
        Arc::clone(&index_cache),
        artifact_dir,
    ));

    let olap_schema = OlapSchema::new(
        Arc::clone(catalog),
        Arc::clone(&inverted_cache),
        Arc::clone(&bloom_cache),
        Some(Arc::clone(&range_cache)),
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );
    let optimizer =
        StarTreeOptimizer::new(Arc::clone(catalog)).with_iceberg_registry(Arc::clone(registry));
    let planner = SegmentQueryPlanner::new(
        Arc::clone(catalog),
        data_dir.to_path_buf(),
        index_cache,
        Some(Arc::clone(&inverted_cache)),
        Some(bloom_cache),
        Some(range_cache),
    )
    .with_object_store_config(Arc::clone(&s3))
    .with_iceberg_segment_source(Arc::clone(&source))
    .with_iceberg_sink(Arc::clone(sink));

    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(planner)],
    };
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_optimizer_rule(Arc::new(optimizer))
        .with_query_planner(Arc::new(query_planner))
        .build();
    let ctx = SessionContext::new_with_state(state);
    rust_olap::register_s3_object_store(&ctx, &env.object_store_config).expect("register s3");
    ctx.catalog("datafusion")
        .expect("default catalog")
        .register_schema("public", Arc::new(olap_schema))
        .expect("register schema");
    ctx
}

async fn await_ready(registry: &IcebergStarTreeRegistry, qualified: &str, timeout: Duration) {
    let start = Instant::now();
    loop {
        if registry.should_rewrite(qualified) {
            return;
        }
        assert!(
            start.elapsed() < timeout,
            "timed out waiting for owned star-tree '{qualified}'"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

// ───────────────────────── container harness ────────────────────────────────

struct IcebergTestEnv {
    _minio: testcontainers::ContainerAsync<GenericImage>,
    _mc: testcontainers::ContainerAsync<GenericImage>,
    _rest: testcontainers::ContainerAsync<GenericImage>,
    rest_uri: String,
    object_store_config: ObjectStorageConfig,
}

impl IcebergTestEnv {
    fn sink_config(&self) -> IcebergSinkConfig {
        IcebergSinkConfig {
            catalog_name: OWNED_CATALOG_NAME.to_owned(),
            uri: self.rest_uri.clone(),
            warehouse: format!("s3://{BUCKET}/wh"),
            namespace: NAMESPACE.to_owned(),
            object_store: self.object_store_config.clone(),
        }
    }

    async fn start(token: &str) -> Self {
        let uid = format!("{}-{token}", std::process::id());
        let network = format!("flaredb_iceberg_replica_test_{uid}");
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
}
