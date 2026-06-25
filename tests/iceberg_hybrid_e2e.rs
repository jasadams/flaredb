// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end **contract** test for Phase 4a: the hybrid query reads an owned
//! table's COMMITTED sealed data from its Iceberg star-tree (cold tier) and
//! EXCLUDES the local copy — so a segment that lives in **both** the local
//! catalog and Iceberg is counted exactly once (no double-count).
//!
//! The decisive setup: the *same* segment (same deterministic id, same rows) is
//! present in the local catalog (with a local star-tree, so it would be served
//! locally) AND committed to the owned Iceberg catalog (with a built owned
//! star-tree). After the owned star-tree is Ready for the current snapshot, a
//! `GROUP BY` must return the ground truth over N rows — **not 2N**. If the
//! hybrid classifier failed to exclude the committed local copy, the query would
//! double-count and the assertion would fail.
//!
//! ## Why `#[ignore]`
//!
//! Needs a container runtime (podman/docker), pulling `MinIO` + iceberg-rest:
//!
//! ```sh
//! systemctl --user start podman.socket
//! export DOCKER_HOST="unix://${XDG_RUNTIME_DIR}/podman/podman.sock"
//! export TESTCONTAINERS_RYUK_DISABLED=true
//! cargo test --test iceberg_hybrid_e2e -- --ignored --nocapture
//! ```

use std::collections::HashMap;
use std::path::PathBuf;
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
    IcebergSink, IcebergSinkConfig, OWNED_CATALOG_NAME, OffsetWatermark, SegmentCommit,
    SegmentWriteConfig,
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

/// The COMMITTED (Iceberg cold tier) rows: `(country, v)`.
fn iceberg_rows() -> Vec<(&'static str, i64)> {
    vec![("US", 10), ("DE", 20), ("US", 30), ("JP", 40)]
}

/// The LOCAL copy carries the same id + the same rows PLUS a sentinel `("ZZ",
/// 999)` that is NOT in the Iceberg copy, making the three outcomes
/// distinguishable in the result: served-from-Iceberg-with-local-excluded → no
/// `ZZ` (the contract); local-served (hybrid never engaged) → `ZZ` present;
/// double-count (exclusion broken) → doubled US/DE/JP (+ `ZZ`).
fn local_rows() -> Vec<(&'static str, i64)> {
    let mut rows = iceberg_rows();
    rows.push(("ZZ", 999));
    rows
}

fn sums_of(rows: &[(&'static str, i64)]) -> Vec<(String, i64)> {
    let mut by: HashMap<String, i64> = HashMap::new();
    for (c, v) in rows {
        *by.entry((*c).to_owned()).or_default() += *v;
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

fn batch_of(rows: &[(&'static str, i64)]) -> RecordBatch {
    RecordBatch::try_new(
        events_schema(),
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|(c, _)| *c).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                rows.iter().map(|(_, v)| *v).collect::<Vec<_>>(),
            )) as ArrayRef,
        ],
    )
    .expect("batch")
}

/// Star-tree over `country` with a `SUM(v)` metric — used both as the local
/// table's config (to trigger the optimizer rewrite) and the owned Iceberg
/// star-tree (the cold-tier accelerator).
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
    let mut rows: Vec<(String, i64)> = Vec::new();
    for b in batches {
        let countries = b
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country Utf8");
        let sums = b
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum Int64");
        for i in 0..b.num_rows() {
            rows.push((countries.value(i).to_owned(), sums.value(i)));
        }
    }
    rows.sort();
    rows
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a container runtime (podman/docker); pulls MinIO + iceberg-rest images. \
            Run with --ignored."]
async fn hybrid_no_double_count_across_seal() {
    let env = IcebergTestEnv::start("hybrid").await;

    // The owned Iceberg sink (writes/reads owned tables under namespace `bench`).
    let sink = Arc::new(
        IcebergSink::connect(&IcebergSinkConfig {
            catalog_name: OWNED_CATALOG_NAME.to_owned(),
            uri: env.rest_uri.clone(),
            warehouse: format!("s3://{BUCKET}/wh"),
            namespace: NAMESPACE.to_owned(),
            object_store: env.object_store_config.clone(),
        })
        .await
        .expect("connect owned sink"),
    );

    // Commit the segment to the owned Iceberg catalog (the cold-tier copy — the
    // canonical rows, WITHOUT the local sentinel).
    sink.commit_segment(SegmentCommit {
        table: "events",
        arrow_schema: &events_schema(),
        batches: &[batch_of(&iceberg_rows())],
        segment_id: SEGMENT_ID,
        watermark: &OffsetWatermark::new("events", vec![(0, 100)]),
        schema_id: 0,
        write_config: SegmentWriteConfig::default(),
    })
    .await
    .expect("commit_segment")
    .expect("snapshot");

    // Build the engine (local catalog + OlapSchema + optimizer + planner wired
    // with the sink, the segment source, and the owned catalog registered).
    let engine = Engine::build(&env, &sink);

    // Add the SAME segment to the LOCAL catalog with a local star-tree — the
    // double-count hazard. This copy must be EXCLUDED once the owned star-tree
    // is Ready.
    engine.add_local_segment().await;

    // Phase 5d: even BEFORE the owned star-tree is built, committed data is
    // served from the Iceberg cold SCAN (`IcebergScanSegment`) and the local copy
    // (ZZ sentinel) is already excluded — so the result is the Iceberg rows only,
    // no `ZZ`. (Pre-5d this fell back to all-local and showed `ZZ`.)
    let sql = "SELECT country, SUM(v) FROM events GROUP BY country";
    let pre = engine.query_sums(sql).await;
    assert_eq!(
        pre,
        sums_of(&iceberg_rows()),
        "5d: before the star-tree, the committed cold SCAN serves (local ZZ excluded)"
    );

    // Build the owned Iceberg star-tree and await it becoming Ready for the
    // current snapshot.
    engine
        .create_owned_startree(&format!(
            "CREATE STARTREE INDEX ON {OWNED_CATALOG_NAME}.{NAMESPACE}.events \
             DIMENSIONS (country) METRICS (SUM(v))"
        ))
        .await;
    engine
        .await_owned_ready(
            &format!("{OWNED_CATALOG_NAME}.{NAMESPACE}.events"),
            Duration::from_secs(90),
        )
        .await;

    // ── The contract: committed data served from the Iceberg cold tier, local
    //    copy EXCLUDED. The result is the Iceberg rows ONLY — no `ZZ` sentinel
    //    (proves Iceberg served + local excluded) and no doubled US/DE/JP
    //    (proves no double-count). A false "hybrid never engaged" would still
    //    show `ZZ`; a broken exclusion would double the shared countries. ──
    let got = engine.query_sums(sql).await;
    assert_eq!(
        got,
        sums_of(&iceberg_rows()),
        "committed data must be served from the Iceberg cold tier exactly once \
         (no ZZ sentinel = local excluded; no doubling = no double-count)"
    );
}

/// Phase 5d planner-path contract: with the segment committed to Iceberg but
/// **no owned star-tree built**, the committed set is served from the Iceberg
/// cold **scan** (`IcebergScanSegment`), and the local copy (carrying the `ZZ`
/// sentinel) is excluded. Pre-5d this fell back to all-local and would show
/// `ZZ`; post-5d the result is the Iceberg rows only — proving
/// `owned_hybrid_split` routes to the cold scan end-to-end through the planner +
/// DataFusion, without any star-tree.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a container runtime (podman/docker); pulls MinIO + iceberg-rest images. \
            Run with --ignored."]
async fn cold_scan_serves_committed_without_startree() {
    let env = IcebergTestEnv::start("coldscan").await;

    let sink = Arc::new(
        IcebergSink::connect(&IcebergSinkConfig {
            catalog_name: OWNED_CATALOG_NAME.to_owned(),
            uri: env.rest_uri.clone(),
            warehouse: format!("s3://{BUCKET}/wh"),
            namespace: NAMESPACE.to_owned(),
            object_store: env.object_store_config.clone(),
        })
        .await
        .expect("connect owned sink"),
    );

    // Committed cold copy (canonical rows, no sentinel).
    sink.commit_segment(SegmentCommit {
        table: "events",
        arrow_schema: &events_schema(),
        batches: &[batch_of(&iceberg_rows())],
        segment_id: SEGMENT_ID,
        watermark: &OffsetWatermark::new("events", vec![(0, 100)]),
        schema_id: 0,
        write_config: SegmentWriteConfig::default(),
    })
    .await
    .expect("commit_segment")
    .expect("snapshot");

    let engine = Engine::build(&env, &sink);
    // Same segment id locally, carrying the ZZ sentinel — the double-count
    // hazard. With NO owned star-tree, pre-5d this served locally (ZZ visible).
    engine.add_local_segment().await;

    // No `create_owned_startree` call: the cold tier must engage via the SCAN.
    let sql = "SELECT country, SUM(v) FROM events GROUP BY country";
    let got = engine.query_sums(sql).await;
    assert_eq!(
        got,
        sums_of(&iceberg_rows()),
        "5d: committed data served from the Iceberg cold SCAN (no star-tree) \
         exactly once — no ZZ sentinel (local excluded), no doubling"
    );
}

/// The wired engine: a local `OlapSchema` table plus the owned Iceberg sink.
struct Engine {
    ctx: SessionContext,
    catalog: Arc<RwLock<Catalog>>,
    registry: Arc<IcebergStarTreeRegistry>,
    data_dir: PathBuf,
    object_store_config: ObjectStorageConfig,
}

impl Engine {
    fn build(env: &IcebergTestEnv, sink: &Arc<IcebergSink>) -> Self {
        let data_dir = tempfile::tempdir().expect("tmp").keep();
        let catalog = Arc::new(RwLock::new(
            Catalog::load(&data_dir).expect("owned local catalog"),
        ));
        let s3 = Arc::new(env.object_store_config.clone());

        let registry = Arc::new(IcebergStarTreeRegistry::new());
        registry
            .register_catalog(OWNED_CATALOG_NAME, sink.catalog(), Some(Arc::clone(&s3)))
            .expect("register owned catalog");
        registry
            .set_index_store(Arc::clone(&s3), "flaredb-index")
            .expect("index store");

        let index_cache = Arc::new(StarTreeIndexCache::new(256 * 1024 * 1024));
        let inverted_cache = Arc::new(InvertedIndexCache::new(64 * 1024 * 1024));
        let bloom_cache = Arc::new(BloomFilterCache::new(64 * 1024 * 1024));
        let range_cache = Arc::new(RangeIndexCache::new(64 * 1024 * 1024));
        let artifact_dir = tempfile::tempdir().expect("tmp").keep();
        let source = Arc::new(IcebergSegmentSource::new(
            Arc::clone(&registry),
            Arc::clone(&index_cache),
            artifact_dir,
        ));

        let olap_schema = OlapSchema::new(
            Arc::clone(&catalog),
            Arc::clone(&inverted_cache),
            Arc::clone(&bloom_cache),
            Some(Arc::clone(&range_cache)),
            Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        );

        let optimizer = StarTreeOptimizer::new(Arc::clone(&catalog))
            .with_iceberg_registry(Arc::clone(&registry));
        let planner = SegmentQueryPlanner::new(
            Arc::clone(&catalog),
            data_dir.clone(),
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
        rust_olap::register_s3_object_store(&ctx, &env.object_store_config)
            .expect("register s3 store");
        ctx.catalog("datafusion")
            .expect("default catalog")
            .register_schema("public", Arc::new(olap_schema))
            .expect("register schema");

        Self {
            ctx,
            catalog,
            registry,
            data_dir,
            object_store_config: env.object_store_config.clone(),
        }
    }

    /// Write the segment locally (Parquet plus a local star-tree), then register
    /// the table, its star-tree config, and the segment in the local catalog.
    /// Same id as the Iceberg copy → the double-count hazard the hybrid resolves.
    async fn add_local_segment(&self) {
        let cfg = star_tree_config();
        let meta = rust_olap::ingestion::flush::flush_batches(
            vec![batch_of(&local_rows())],
            "events",
            &self.data_dir,
            events_schema(),
            Some(&cfg),
            None,
            None,
            None,
            None,
            None,
            0,
            100,
            Some(&self.object_store_config),
        )
        .await
        .expect("flush local segment")
        .expect("segment metadata");
        assert_eq!(meta.id, SEGMENT_ID, "local id must match the Iceberg copy");

        let mut cat = self.catalog.write().expect("catalog lock");
        cat.create_table("events", events_schema())
            .expect("create local table");
        cat.set_star_tree_config("events", cfg)
            .expect("set local star-tree config");
        cat.add_segment("events", meta).expect("add local segment");
        cat.save().expect("save catalog");
    }

    async fn create_owned_startree(&self, ddl_sql: &str) {
        let ddl = parse_startree_ddl(ddl_sql)
            .expect("parse ddl")
            .expect("is ddl");
        execute_startree_ddl(&ddl, &self.registry)
            .await
            .expect("create owned startree");
    }

    async fn await_owned_ready(&self, qualified: &str, timeout: Duration) {
        let start = Instant::now();
        loop {
            if self.registry.should_rewrite(qualified) {
                return;
            }
            assert!(
                start.elapsed() < timeout,
                "timed out waiting for owned star-tree build of '{qualified}'"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    async fn query_sums(&self, sql: &str) -> Vec<(String, i64)> {
        let batches = self
            .ctx
            .sql(sql)
            .await
            .expect("sql")
            .collect()
            .await
            .expect("collect");
        collect_sums(&batches)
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
    async fn start(token: &str) -> Self {
        let uid = format!("{}-{token}", std::process::id());
        let network = format!("flaredb_iceberg_hybrid_test_{uid}");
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
