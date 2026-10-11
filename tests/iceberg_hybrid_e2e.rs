// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end **query-path** contract for M3 single-copy serving.
//!
//! In single-copy mode the writer seals each segment ONCE into Iceberg (S3) and
//! keeps a per-segment star-tree (`startree.idx`) on local disk, but writes **no**
//! local `data.parquet`. A committed segment is therefore a single catalog entry
//! whose `parquet_location` is the Iceberg data-file URL plus a local star-tree —
//! there is no divergent local copy and no double-count hazard.
//!
//! The contract these tests pin down is the *query path*, not just the result
//! (per CLAUDE.md "Index usage is a first-class test requirement"):
//!
//!   1. **Single-copy serving uses the per-segment star-tree** — a writer that
//!      built a local `startree.idx` serves its committed append-only segments as
//!      `ParquetSegment`s (`SegmentQueryExec` with `scan_segments == 0`,
//!      `indexed_segments > 0`), NOT a monolithic star-tree-less cold scan. A cold
//!      scan would orphan the star-tree and full-scan S3 (the 32s→26ms fix).
//!   2. **The stateless replica falls back to the cold scan** — a committed
//!      segment with NO local star-tree dir (`has_local_star_tree == false`) is
//!      served by the Iceberg cold scan and still returns the ground truth.
//!
//! Both register the committed segment the faithful single-copy way:
//! [`rust_olap::ingestion::flush::flush_batches_with_cube`] with an
//! [`rust_olap::ingestion::flush::IcebergSegmentWrite`] — one seal that commits to
//! Iceberg, builds the local star-tree, and records the S3 `parquet_location`.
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

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{GenericImage, ImageExt};

use rust_olap::catalog::{Catalog, SegmentMetadata};
use rust_olap::iceberg_sink::{
    IcebergSink, IcebergSinkConfig, OWNED_CATALOG_NAME, OffsetWatermark, SegmentWriteConfig,
};
use rust_olap::iceberg_startree::{IcebergSegmentSource, IcebergStarTreeRegistry};
use rust_olap::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use rust_olap::ingestion::flush::{IcebergSegmentWrite, flush_batches_with_cube};
use rust_olap::object_storage::ObjectStorageConfig;
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::query_path::{QueryPath, QueryPathInfo, extract_query_path};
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

/// The single-copy committed rows: `(country, v)`. There is exactly ONE copy of
/// these — sealed into Iceberg — so unlike the obsolete M2→M3 double-count test
/// there is no divergent local sentinel row to distinguish copies. Correctness
/// here is the ground-truth aggregate; the *path* (star-tree vs cold scan) is
/// asserted separately via `extract_query_path`.
fn committed_rows() -> Vec<(&'static str, i64)> {
    vec![("US", 10), ("DE", 20), ("US", 30), ("JP", 40)]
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

/// The single-copy seal: ONE Iceberg commit (the single data copy) that also
/// builds the per-segment local star-tree (when `cfg` is `Some`) and records the
/// Iceberg data-file URL as `parquet_location`. No local `data.parquet`. This is
/// the faithful M3 writer path (`flush_batches_with_cube` + `IcebergSegmentWrite`).
async fn seal_single_copy(
    data_dir: &std::path::Path,
    sink: &IcebergSink,
    cfg: Option<&StarTreeConfig>,
) -> SegmentMetadata {
    let watermark = OffsetWatermark::new("events", vec![(0, 100)]);
    let iceberg_write = IcebergSegmentWrite {
        native_uuid: None,
        sink,
        watermark: &watermark,
        write_config: SegmentWriteConfig::default(),
    };
    flush_batches_with_cube(
        vec![batch_of(&committed_rows())],
        "events",
        data_dir,
        events_schema(),
        cfg,  // star_tree_config — builds the local startree.idx
        None, // cube_index_config
        None, // inverted_index_columns
        None, // bloom_filter_columns
        None, // range_index_columns
        None, // sorted_column
        None, // no_dictionary_columns
        0,    // partition
        100,  // latest_offset → deterministic id events__p0__o100 == SEGMENT_ID
        None, // object_store_config (M3 records the Iceberg URL itself)
        Some(iceberg_write),
    )
    .await
    .expect("single-copy seal should succeed")
    .expect("non-empty batch returns Some")
}

/// Seal the committed segment into a **throwaway** `data_dir` (so its local
/// star-tree never reaches the replica engine), returning the `SegmentMetadata`
/// to register on the replica. The throwaway dir is leaked intentionally — the
/// test process is short-lived and the local star-tree it holds must NOT be the
/// engine's.
async fn seal_committed_segment_to_iceberg(sink: &IcebergSink) -> SegmentMetadata {
    let throwaway = tempfile::tempdir().expect("tmp").keep();
    let cfg = star_tree_config();
    let meta = seal_single_copy(&throwaway, sink, Some(&cfg)).await;
    assert!(
        meta.parquet_location.is_some(),
        "committed meta must record the Iceberg data-file URL"
    );
    meta
}

fn connect_owned_sink(env: &IcebergTestEnv) -> impl std::future::Future<Output = Arc<IcebergSink>> {
    let cfg = IcebergSinkConfig {
        catalog_name: OWNED_CATALOG_NAME.to_owned(),
        uri: env.rest_uri.clone(),
        warehouse: format!("s3://{BUCKET}/wh"),
        namespace: NAMESPACE.to_owned(),
        object_store: env.object_store_config.clone(),
    };
    async move {
        Arc::new(
            IcebergSink::connect(&cfg)
                .await
                .expect("connect owned sink"),
        )
    }
}

/// **The fix (positive query-path contract).** A single-copy committed,
/// append-only segment — sealed ONCE into Iceberg with a per-segment local
/// `startree.idx` and no local `data.parquet` — must be served through the
/// per-segment star-tree path (`ParquetSegment`), NOT a monolithic cold scan.
///
/// `has_local_star_tree` is true (the writer built the local idx), so
/// `owned_iceberg_scan_split` early-returns the all-local `(empty, all_metas)`
/// path and the committed segment is built as a `ParquetSegment` carrying its
/// star-tree + S3 `parquet_location`. The plan must therefore be a
/// `SegmentQueryExec` with `scan_segments == 0` and `indexed_segments > 0` — a
/// cold scan would surface as a non-indexable `IcebergScanSegment`
/// (`indexed_segments == 0`, full-scan S3). This is the 32s→26ms / 40s→89ms fix.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a container runtime (podman/docker); pulls MinIO + iceberg-rest images. \
            Run with --ignored."]
async fn single_copy_committed_segment_uses_local_star_tree() {
    let env = IcebergTestEnv::start("singlecopy").await;
    let sink = connect_owned_sink(&env).await;

    // Build the engine (local catalog + OlapSchema + optimizer + planner wired
    // with the sink, the segment source, and the owned catalog registered).
    let engine = Engine::build(&env, &sink);

    // Seal the segment the single-copy way: one Iceberg commit that also builds
    // the local star-tree and records the S3 `parquet_location` — no divergent
    // local copy, no local data.parquet.
    engine.add_single_copy_segment().await;

    let sql = "SELECT country, SUM(v) FROM events GROUP BY country";

    // (a) PATH: served via the per-segment star-tree, not the cold scan.
    let info = engine.query_path(sql).await;
    assert_eq!(
        info.path,
        QueryPath::SegmentQuery,
        "single-copy committed serving must take the SegmentQuery path, not a cold scan: {info:?}"
    );
    assert_eq!(
        info.scan_segments, 0,
        "no segment may fall back to a star-tree-less scan (cold scan orphans the star-tree): \
         {info:?}"
    );
    assert!(
        info.indexed_segments > 0,
        "the committed segment must answer from its local star-tree: {info:?}"
    );

    // (b) RESULT: still the ground-truth aggregate over the single copy.
    let got = engine.query_sums(sql).await;
    assert_eq!(
        got,
        sums_of(&committed_rows()),
        "single-copy star-tree serving must return the ground-truth aggregate"
    );
}

/// **Cold-scan fallback (stateless replica).** A committed append-only segment
/// with NO local star-tree dir (`has_local_star_tree == false`) is served by the
/// Iceberg cold scan and still returns the ground truth.
///
/// The replica has the catalog entry (S3 `parquet_location`, no local idx), so
/// `owned_iceberg_scan_split` falls through to the `IcebergScanSegment` cold
/// scan: `scan_segments > 0`, `indexed_segments == 0` — the scan never answers
/// from an index. This pins the fix's gate (`only the replica cold-scans`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a container runtime (podman/docker); pulls MinIO + iceberg-rest images. \
            Run with --ignored."]
async fn cold_scan_serves_committed_without_local_star_tree() {
    let env = IcebergTestEnv::start("coldscan").await;
    let sink = connect_owned_sink(&env).await;

    // Seal the committed segment into Iceberg via a throwaway data_dir, then
    // register ONLY its catalog entry (S3 location) on the replica engine — no
    // local star-tree dir is copied over.
    let meta = seal_committed_segment_to_iceberg(&sink).await;

    let engine = Engine::build(&env, &sink);
    engine.add_replica_committed_segment(meta);

    let sql = "SELECT country, SUM(v) FROM events GROUP BY country";

    // PATH: with no local star-tree, the committed set engages the cold scan
    // (`IcebergScanSegment`) — a non-indexable scan segment.
    let info = engine.query_path(sql).await;
    assert_eq!(
        info.path,
        QueryPath::SegmentQuery,
        "the cold scan is wrapped in a SegmentQueryExec: {info:?}"
    );
    assert_eq!(
        info.indexed_segments, 0,
        "the replica has no local star-tree — nothing answers from an index: {info:?}"
    );
    assert!(
        info.scan_segments > 0,
        "the committed set must engage the Iceberg cold scan: {info:?}"
    );

    // RESULT: the cold scan still returns the ground truth.
    let got = engine.query_sums(sql).await;
    assert_eq!(
        got,
        sums_of(&committed_rows()),
        "the Iceberg cold scan must return the ground-truth aggregate"
    );
}

/// The wired engine: a local `OlapSchema` table plus the owned Iceberg sink.
struct Engine {
    ctx: SessionContext,
    catalog: Arc<RwLock<Catalog>>,
    sink: Arc<IcebergSink>,
    data_dir: PathBuf,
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
            sink: Arc::clone(sink),
            data_dir,
        }
    }

    /// Seal the segment the single-copy way **into this engine's own
    /// `data_dir`**: one Iceberg commit (the single data copy, S3
    /// `parquet_location`) that ALSO builds the per-segment `startree.idx` on
    /// local disk — no local `data.parquet`. Then register the table, its
    /// star-tree config, and the resulting `SegmentMetadata` in the local catalog.
    /// This reproduces exactly what the writer produces in single-copy mode (the
    /// state `has_local_star_tree` keys off of).
    async fn add_single_copy_segment(&self) {
        let cfg = star_tree_config();
        let meta = seal_single_copy(&self.data_dir, &self.sink, Some(&cfg)).await;
        assert_eq!(meta.id, SEGMENT_ID, "deterministic single-copy segment id");
        assert!(
            meta.parquet_location.is_some(),
            "single-copy meta must record the Iceberg data-file URL"
        );
        // The writer built the local star-tree even though the data is in Iceberg.
        assert!(
            self.data_dir
                .join("tables")
                .join("events")
                .join(&meta.id)
                .join("startree.idx")
                .exists(),
            "single-copy seal must leave a local startree.idx for the per-segment path"
        );
        assert!(
            !self
                .data_dir
                .join("tables")
                .join("events")
                .join(&meta.id)
                .join("data.parquet")
                .exists(),
            "single-copy seal must NOT write a local data.parquet"
        );

        let mut cat = self.catalog.write().expect("catalog lock");
        cat.create_table("events", events_schema())
            .expect("create local table");
        cat.set_star_tree_config("events", cfg)
            .expect("set local star-tree config");
        cat.add_segment("events", meta)
            .expect("add committed segment");
        cat.save().expect("save catalog");
    }

    /// Register ONLY the committed segment's catalog entry (S3
    /// `parquet_location`) on a stateless-replica engine — no local star-tree dir.
    /// `has_local_star_tree` is therefore false and serving falls through to the
    /// Iceberg cold scan. The `meta` was produced by sealing into a *different*
    /// (throwaway) `data_dir`, so this engine's `data_dir` has no segment files.
    fn add_replica_committed_segment(&self, meta: SegmentMetadata) {
        assert!(
            !self
                .data_dir
                .join("tables")
                .join("events")
                .join(&meta.id)
                .exists(),
            "replica engine must have NO local segment dir (cold-scan fallback)"
        );
        let mut cat = self.catalog.write().expect("catalog lock");
        cat.create_table("events", events_schema())
            .expect("create local table");
        cat.set_star_tree_config("events", star_tree_config())
            .expect("set star-tree config");
        cat.add_segment("events", meta)
            .expect("add committed segment");
        cat.save().expect("save catalog");
    }

    async fn query_path(&self, sql: &str) -> QueryPathInfo {
        let df = self.ctx.sql(sql).await.expect("sql");
        let plan = df.create_physical_plan().await.expect("physical plan");
        extract_query_path(&plan)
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
