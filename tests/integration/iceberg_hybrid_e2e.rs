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
//!   2. **A reader with no local config falls back to the cold scan** — a committed
//!      segment with NO local star-tree dir (`has_local_star_tree == false`) is
//!      served by the Iceberg cold scan and still returns the ground truth.
//!
//! Both register the committed segment the faithful single-copy way:
//! [`rust_olap::ingestion::flush::seal_segment`] with an
//! [`rust_olap::ingestion::flush::IcebergSegmentWrite`] — one seal that commits to
//! Iceberg, builds the local star-tree, and records the S3 `parquet_location`.
//!
//! The writer's own file catalog serves both tests, with an `s3://` warehouse in
//! the in-memory object store, so they run on every `cargo test` with nothing
//! external.

use crate::common;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use rust_olap::catalog::{Catalog, SegmentMetadata};
use rust_olap::iceberg_sink::{
    IcebergSink, OWNED_CATALOG_NAME, OffsetWatermark, SegmentWriteConfig,
};
use rust_olap::iceberg_startree::build::IcebergStarTreeBuildJob;
use rust_olap::iceberg_startree::{IcebergSegmentSource, IcebergStarTreeRegistry};
use rust_olap::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use rust_olap::ingestion::flush::{SealIndexConfig, SealInput, seal_segment, streaming_segment_id};
use rust_olap::object_storage::ObjectStorageConfig;
use rust_olap::object_storage::list_object_keys;
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::query_path::{QueryPath, QueryPathInfo, extract_query_path};
use rust_olap::schema_provider::OlapSchema;
use rust_olap::star_tree::builder::StarTreeBuilder;
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};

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
        Field::new("v", DataType::Int64, false),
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
/// the faithful M3 writer path (`seal_segment`).
async fn seal_single_copy(
    data_dir: &std::path::Path,
    sink: &IcebergSink,
    cfg: Option<&StarTreeConfig>,
) -> SegmentMetadata {
    let watermark = OffsetWatermark::new("events", vec![(0, 100)]);
    common::ensure_iceberg_table(sink, "events", &events_schema()).await;
    seal_segment(
        sink,
        SealInput {
            batches: vec![batch_of(&committed_rows())],
            table_name: "events",
            data_dir,
            schema: events_schema(),
            // builds the local startree.idx
            indexes: SealIndexConfig {
                star_tree: cfg,
                ..Default::default()
            },
            // deterministic id events__p0__o100 == SEGMENT_ID
            segment_id: streaming_segment_id("events", 0, 100),
            watermark: &watermark,
            native_uuid: None,
            write_config: SegmentWriteConfig::default(),
        },
    )
    .await
    .expect("single-copy seal should succeed")
    .expect("non-empty batch returns Some")
}

/// Seal the committed segment into a **throwaway** `data_dir` (so its local
/// star-tree never reaches an engine with no local star-tree), returning the `SegmentMetadata`
/// to register on the reader. The throwaway dir is leaked intentionally — the
/// test process is short-lived and the local star-tree it holds must NOT be the
/// engine's.
async fn seal_committed_segment_to_iceberg(sink: &IcebergSink) -> SegmentMetadata {
    let throwaway = tempfile::tempdir().expect("tmp").keep();
    let cfg = star_tree_config();
    let meta = seal_single_copy(&throwaway, sink, Some(&cfg)).await;
    assert!(
        !meta.parquet_location.is_empty(),
        "committed meta must record the Iceberg data-file URL"
    );
    meta
}

/// The writer's sink: a file catalog under its own directory whose warehouse is in
/// the test's bucket of the in-memory object store.
async fn open_owned_sink(env: &TestEnv) -> Arc<IcebergSink> {
    common::s3_warehouse_sink(env.catalog_dir.path(), &env.object_store_config, "wh").await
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
async fn single_copy_committed_segment_uses_local_star_tree() {
    let env = TestEnv::new("singlecopy");
    let sink = open_owned_sink(&env).await;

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

/// **Cold-scan fallback (reader with no local config).** A committed append-only segment
/// with NO local star-tree dir (`has_local_star_tree == false`) is served by the
/// Iceberg cold scan and still returns the ground truth.
///
/// The reader has the catalog entry (S3 `parquet_location`, no local idx), so
/// `owned_iceberg_scan_split` falls through to the `IcebergScanSegment` cold
/// scan: `scan_segments > 0`, `indexed_segments == 0` — the scan never answers
/// from an index. This pins the fix's gate (`only the reader cold-scans`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_scan_serves_committed_without_local_star_tree() {
    let env = TestEnv::new("coldscan");
    let sink = open_owned_sink(&env).await;

    // Seal the committed segment into Iceberg via a throwaway data_dir, then
    // register ONLY its catalog entry (S3 location) on an engine with no local star-tree — no
    // local star-tree dir is copied over.
    let meta = seal_committed_segment_to_iceberg(&sink).await;

    let engine = Engine::build(&env, &sink);
    engine.add_committed_segment_without_local_dir(meta);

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
        "the reader has no local star-tree — nothing answers from an index: {info:?}"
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

/// A Ready owned star-tree must still have its pinned raw scan as the fallback.
///
/// The artifact is built with `SUM(v)` only, so it cannot answer `COUNT(v)`.
/// `v` is non-nullable, so the pinned scan's schema proof can. The request is
/// planned (the serving config claims `COUNT(v)`) and must succeed through that
/// fallback; without the fallback the segment fails "cannot serve this request".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ready_owned_star_tree_uses_the_pinned_scan_for_count_proofs() {
    let env = TestEnv::new("ownedfallback");
    let sink = open_owned_sink(&env).await;
    let engine = Engine::build(&env, &sink);

    let meta = seal_committed_segment_to_iceberg(&sink).await;
    engine.add_committed_segment_without_local_dir(meta);

    let serving = StarTreeConfig {
        dimensions_split_order: vec!["country".to_owned()],
        metric_aggregations: vec![MetricAggregation {
            column: "v".to_owned(),
            functions: vec![AggregationFunction::Sum, AggregationFunction::Count],
        }],
        max_leaf_records: 1,
    };
    engine
        .catalog
        .write()
        .expect("catalog lock")
        .apply_config("events", |s| s.star_tree = Some(serving.clone()))
        .expect("set serving config");
    // The index carries SUM(v) only; COUNT(v) needs the fallback's proof.
    engine.publish_ready_artifact(&serving).await;

    let sql = "SELECT country, COUNT(v), SUM(v) FROM events GROUP BY country";
    let plan = engine.plan(sql).await;
    let info = extract_query_path(&plan);
    assert_eq!(
        info.path,
        QueryPath::SegmentQuery,
        "the Ready owned star-tree must serve the aggregate: {info:?}"
    );
    assert_eq!(info.indexed_segments, 1, "one indexed segment: {info:?}");

    let batches = datafusion::physical_plan::collect(plan, engine.ctx.task_ctx())
        .await
        .expect("the pinned scan count proof must serve COUNT(v)");
    let mut rows: Vec<(String, i64, i64)> = Vec::new();
    for batch in &batches {
        let countries = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country Utf8");
        let counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count Int64");
        let sums = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum Int64");
        for i in 0..batch.num_rows() {
            rows.push((
                countries.value(i).to_owned(),
                counts.value(i),
                sums.value(i),
            ));
        }
    }
    rows.sort();
    assert_eq!(
        rows,
        vec![
            ("DE".to_owned(), 1, 20),
            ("JP".to_owned(), 1, 40),
            ("US".to_owned(), 2, 40),
        ],
        "the count proof must return the ground-truth aggregate"
    );
}

/// The wired engine: a local `OlapSchema` table plus the owned Iceberg sink.
struct Engine {
    ctx: SessionContext,
    catalog: Arc<RwLock<Catalog>>,
    sink: Arc<IcebergSink>,
    data_dir: PathBuf,
    registry: Arc<IcebergStarTreeRegistry>,
}

impl Engine {
    fn build(env: &TestEnv, sink: &Arc<IcebergSink>) -> Self {
        let data_dir = tempfile::tempdir().expect("tmp").keep();
        // Managed: the table carries the sink's reader policy, as the server's catalog does.
        let catalog = common::new_harness_catalog(&data_dir);
        let s3 = Arc::clone(&env.object_store_config);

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
            Arc::clone(sink),
        )
        .with_object_store_config(Arc::clone(&s3))
        .with_iceberg_segment_source(Arc::clone(&source));

        let query_planner = StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(planner)],
        };
        let mut parts =
            rust_olap::session::SessionParts::new(optimizer, query_planner, Arc::clone(sink));
        parts.object_store = Some(Arc::clone(&env.object_store_config));
        let ctx = rust_olap::session::build_session(parts).expect("build FlareDB session");
        ctx.catalog("datafusion")
            .expect("default catalog")
            .register_schema("public", Arc::new(olap_schema))
            .expect("register schema");

        Self {
            ctx,
            catalog,
            sink: Arc::clone(sink),
            data_dir,
            registry,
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
            !meta.parquet_location.is_empty(),
            "single-copy meta must record the Iceberg data-file URL"
        );
        // The writer built the local star-tree even though the data is in Iceberg.
        let recorded = rust_olap::index_state::recorded_sidecar(
            &self.data_dir.join("tables").join("events").join(&meta.id),
            &meta.indexes,
            rust_olap::index_state::SidecarKind::StarTree,
            None,
        )
        .expect("the seal records its star-tree");
        assert!(
            recorded.exists(),
            "single-copy seal must leave its local star-tree for the per-segment path"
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
        cat.apply_config("events", |s| s.star_tree = Some(cfg))
            .expect("set local star-tree config");
        cat.add_segment("events", meta)
            .expect("add committed segment");
    }

    /// Publish a `Ready` owned star-tree artifact for the committed snapshot.
    ///
    /// The artifact is written with a legacy `COUNT(column)` state (tag 1), as
    /// an older writer produced: the index alone cannot certify the count, the
    /// pinned scan's non-null proof must supplement it.
    async fn publish_ready_artifact(&self, serving_config: &StarTreeConfig) {
        let captured = self
            .sink
            .capture_committed_snapshot("events")
            .await
            .expect("committed snapshot")
            .expect("events is committed");
        let snapshot = captured.snapshot_id.expect("snapshot id");
        let index = StarTreeBuilder::build(&[batch_of(&committed_rows())], serving_config)
            .expect("build artifact index");
        let tmp = tempfile::Builder::new()
            .prefix("owned-ready-")
            .suffix(".idx")
            .tempfile()
            .expect("temp artifact");
        index.write_to(tmp.path()).expect("serialize artifact");
        let mut bytes = std::fs::read(tmp.path()).expect("read artifact");
        // Rewrite the COUNT(v) metric tag from NON_NULL_COUNT_TAG (5) to the
        // legacy count tag (1): an artifact from before the non-null proof.
        let legacy = [1, 0, 0, 0, b'v', 5];
        let position = bytes
            .windows(legacy.len())
            .position(|window| window == legacy)
            .expect("artifact records COUNT(v)");
        bytes[position + legacy.len() - 1] = 1;
        let (store, prefix) = self
            .registry
            .shared_index_store()
            .expect("index store is configured");
        let namespace = self.sink.namespace().to_url_string();
        let key = rust_olap::iceberg_startree::build::artifact_key(
            &prefix,
            OWNED_CATALOG_NAME,
            &namespace,
            "events",
            snapshot,
            &serving_config.config_hash(),
            &uuid::Uuid::new_v4().to_string(),
        );
        rust_olap::object_storage::put_object_bytes(&store, &key, bytes)
            .await
            .expect("upload artifact");
        let qualified = format!("{OWNED_CATALOG_NAME}.{namespace}.events");
        self.registry
            .register_config(&qualified, serving_config.clone(), snapshot);
        assert!(
            self.registry.mark_ready(
                &qualified,
                snapshot,
                &serving_config.config_hash(),
                Arc::from(format!("s3://{}/{}", store.bucket, key).as_str()),
            ),
            "the serving config must publish"
        );
    }

    /// Register ONLY the committed segment's catalog entry (S3
    /// `parquet_location`) on an engine with no local segment dir.
    /// `has_local_star_tree` is therefore false and serving falls through to the
    /// Iceberg cold scan. The `meta` was produced by sealing into a *different*
    /// (throwaway) `data_dir`, so this engine's `data_dir` has no segment files.
    fn add_committed_segment_without_local_dir(&self, meta: SegmentMetadata) {
        assert!(
            !self
                .data_dir
                .join("tables")
                .join("events")
                .join(&meta.id)
                .exists(),
            "engine must have NO local segment dir (cold-scan fallback)"
        );
        let mut cat = self.catalog.write().expect("catalog lock");
        cat.create_table("events", events_schema())
            .expect("create local table");
        cat.apply_config("events", |s| s.star_tree = Some(star_tree_config()))
            .expect("set star-tree config");
        cat.add_segment("events", meta)
            .expect("add committed segment");
    }

    /// Plan `sql` on the one session the server's entry points use.
    async fn plan(&self, sql: &str) -> Arc<dyn ExecutionPlan> {
        self.ctx
            .sql(sql)
            .await
            .expect("sql")
            .create_physical_plan()
            .await
            .expect("physical plan")
    }

    async fn query_path(&self, sql: &str) -> QueryPathInfo {
        extract_query_path(&self.plan(sql).await)
    }

    async fn query_sums(&self, sql: &str) -> Vec<(String, i64)> {
        let plan = self.plan(sql).await;
        let batches = datafusion::physical_plan::collect(plan, self.ctx.task_ctx())
            .await
            .expect("collect");
        collect_sums(&batches)
    }
}

// ───────────────────────── harness ──────────────────────────────────────────

/// A catalog directory and a bucket of the in-memory object store (process-global,
/// so every test uses its own bucket).
struct TestEnv {
    catalog_dir: tempfile::TempDir,
    object_store_config: Arc<ObjectStorageConfig>,
}

impl TestEnv {
    fn new(token: &str) -> Self {
        Self {
            catalog_dir: tempfile::tempdir().expect("tmp"),
            object_store_config: common::in_memory_s3_config(&format!("iceberg-hybrid-{token}")),
        }
    }
}

/// A build that loses the registry's compare-and-set is discarded: its object
/// is deleted and `run` reports success (a superseded build is not a failure).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_superseded_build_is_discarded_without_an_object_or_error() {
    let env = TestEnv::new("discard");
    let sink = open_owned_sink(&env).await;
    let _meta = seal_committed_segment_to_iceberg(&sink).await;
    let snapshot = sink.current_snapshot_id("events").await.expect("snapshot");
    let namespace = sink.namespace().to_url_string();
    let qualified = format!("{OWNED_CATALOG_NAME}.{namespace}.events");
    let s3 = Arc::clone(&env.object_store_config);
    let registry = Arc::new(IcebergStarTreeRegistry::new());
    registry
        .register_catalog(OWNED_CATALOG_NAME, sink.catalog(), Some(Arc::clone(&s3)))
        .expect("register catalog");
    registry
        .set_index_store(Arc::clone(&s3), "flaredb-index")
        .expect("index store");

    // The registered config is C2; the build we run started under C1.
    let c1 = star_tree_config();
    let mut c2 = c1.clone();
    c2.metric_aggregations[0]
        .functions
        .push(AggregationFunction::Count);
    registry.register_config(&qualified, c2, snapshot);
    let prefix =
        format!("flaredb-index/iceberg/{OWNED_CATALOG_NAME}/{namespace}/events/{snapshot}/");
    let before = list_object_keys(&s3, &prefix).await.expect("list before");

    let job = IcebergStarTreeBuildJob {
        catalog_name: OWNED_CATALOG_NAME.to_owned(),
        namespace,
        table: "events".to_owned(),
        config: c1,
    };
    job.run(&registry)
        .await
        .expect("a superseded build is discarded, not a failure");

    let after = list_object_keys(&s3, &prefix).await.expect("list after");
    assert_eq!(
        before, after,
        "the discarded build's unique object must be deleted"
    );
    assert_eq!(
        registry.status(&qualified, snapshot),
        Some(rust_olap::iceberg_startree::registry::IcebergStarTreeStatus::Pending),
        "a stale build must not become Ready"
    );
}
