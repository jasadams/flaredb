// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end **query-path** contract for M3 single-copy serving.
//!
//! In single-copy mode the writer seals each segment ONCE into Iceberg (S3) and
//! keeps a per-segment star-tree on local disk, but writes **no** local
//! `data.parquet`. A committed segment is therefore a single catalog entry whose
//! `parquet_location` is the Iceberg data-file URL plus a local star-tree.
//!
//! `FlareDB`'s own tables are always read through their own segments, so these
//! pin down the *query path*, not just the result:
//!
//!   1. **A committed segment answers from its local star-tree**
//!      (`StarTreeStateExec` with `scan_segments == 0`, `indexed_segments > 0`).
//!   2. **A segment with no local index is scanned from its own data file.**
//!   3. **Planning such an aggregate does not load the table from the Iceberg
//!      catalog.**
//!
//! Each registers the committed segment the faithful single-copy way:
//! [`flaredb_engine::ingestion::flush::seal_segment`] — one seal that commits to
//! Iceberg, builds the local star-tree, and records the S3 `parquet_location`.
//!
//! The writer's own file catalog serves them, with an `s3://` warehouse in the
//! in-memory object store, so they run on every `cargo test` with nothing
//! external.

use crate::common;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use flaredb_engine::catalog::{Catalog, SegmentMetadata};
use flaredb_engine::iceberg_sink::{
    IcebergSink, OWNED_CATALOG_NAME, OffsetWatermark, SegmentWriteConfig,
};
use flaredb_engine::iceberg_startree::IcebergStarTreeRegistry;
use flaredb_engine::iceberg_startree::build::IcebergStarTreeBuildJob;
use flaredb_engine::ingestion::flush::{
    SealIndexConfig, SealInput, seal_segment, streaming_segment_id,
};
use flaredb_engine::object_storage::ObjectStorageConfig;
use flaredb_engine::object_storage::list_object_keys;
use flaredb_engine::query_path::{QueryPath, QueryPathInfo, extract_query_path};
use flaredb_engine::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

const SEGMENT_ID: &str = "events__p0__o100";

/// The single-copy committed rows: `(country, v)`. There is exactly ONE copy of
/// these — sealed into Iceberg — so unlike the obsolete M2→M3 double-count test
/// there is no divergent local sentinel row to distinguish copies. Correctness
/// here is the ground-truth aggregate; the *path* (star-tree vs scan) is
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

/// Star-tree over `country` with a `SUM(v)` metric: the local table's config,
/// which triggers the optimizer rewrite.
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
            deletes: &[],
            memory_pool: crate::common::unbounded_pool(),
            key_columns: None,
            part_limits: flaredb_engine::index_parts::PartLimits::node_default()
                .expect("save limits"),
        },
    )
    .await
    .expect("single-copy seal should succeed")
    .expect("non-empty batch returns Some")
    .metadata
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

/// A single-copy committed segment — sealed ONCE into Iceberg with a
/// per-segment local star-tree and no local `data.parquet` — answers from that
/// star-tree.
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

    // (a) PATH: served via the per-segment star-tree.
    let info = engine.query_path(sql).await;
    assert_eq!(
        info.path,
        QueryPath::SegmentQuery,
        "single-copy committed serving must take the SegmentQuery path: {info:?}"
    );
    assert_eq!(
        info.scan_segments, 0,
        "no segment may fall back to a scan: {info:?}"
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

/// A committed segment with no local index directory is scanned from its own
/// data file and returns the ground truth.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn committed_segment_without_local_index_is_scanned_from_its_data_file() {
    let env = TestEnv::new("noindex");
    let sink = open_owned_sink(&env).await;

    // Seal into a throwaway data_dir, then register ONLY the catalog entry (S3
    // location) on an engine that has no files for the segment.
    let meta = seal_committed_segment_to_iceberg(&sink).await;
    let engine = Engine::build(&env, &sink);
    engine.add_committed_segment_without_local_dir(meta);

    let sql = "SELECT country, SUM(v) FROM events GROUP BY country";
    let info = engine.query_path(sql).await;
    assert_eq!(info.path, QueryPath::SegmentQuery, "{info:?}");
    assert_eq!(info.indexed_segments, 0, "no local star-tree: {info:?}");
    assert_eq!(info.scan_segments, 1, "the segment is scanned: {info:?}");

    assert_eq!(engine.query_sums(sql).await, sums_of(&committed_rows()));
}

/// A rewritten aggregate on `FlareDB`'s own table is planned from the published
/// segments alone: it still answers when the table cannot be loaded from the
/// Iceberg catalog.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn planning_an_aggregate_does_not_load_the_iceberg_table() {
    let env = TestEnv::new("noload");
    let sink = open_owned_sink(&env).await;
    let engine = Engine::build(&env, &sink);
    engine.add_single_copy_segment().await;

    // Make every table pointer unreadable, so any load of the table fails.
    let tables = walk(env.catalog_dir.path())
        .into_iter()
        .filter(|path| path.parent().is_some_and(|dir| dir.ends_with("tables")));
    let mut broken = 0;
    for pointer in tables {
        std::fs::write(pointer, "not a pointer").expect("break pointer");
        broken += 1;
    }
    assert!(broken > 0, "the writer's catalog holds the table pointer");
    assert!(
        sink.capture_committed_snapshot("events").await.is_err(),
        "loading the table must now fail"
    );

    let sql = "SELECT country, SUM(v) FROM events GROUP BY country";
    let info = engine.query_path(sql).await;
    assert_eq!(info.path, QueryPath::SegmentQuery, "{info:?}");
    assert_eq!(engine.query_sums(sql).await, sums_of(&committed_rows()));
}

/// Every file under `dir`.
fn walk(dir: &std::path::Path) -> Vec<PathBuf> {
    std::fs::read_dir(dir)
        .expect("read directory")
        .map(|entry| entry.expect("entry").path())
        .flat_map(|path| {
            if path.is_dir() {
                walk(&path)
            } else {
                vec![path]
            }
        })
        .collect()
}

/// The wired engine: a local `OlapSchema` table plus the owned Iceberg sink.
struct Engine {
    ctx: SessionContext,
    catalog: Arc<RwLock<Catalog>>,
    sink: Arc<IcebergSink>,
    data_dir: PathBuf,
}

impl Engine {
    fn build(env: &TestEnv, sink: &Arc<IcebergSink>) -> Self {
        let data_dir = tempfile::tempdir().expect("tmp").keep();
        // Managed: the table carries the sink's reader policy, as the server's catalog does.
        let catalog = common::new_harness_catalog(&data_dir);
        let (ctx, _, _) = common::create_test_session(
            &catalog,
            &data_dir,
            None,
            None,
            Some(Arc::clone(&env.object_store_config)),
            Arc::clone(sink),
        );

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
    /// This reproduces exactly what the writer produces in single-copy mode.
    async fn add_single_copy_segment(&self) {
        let cfg = star_tree_config();
        let meta = seal_single_copy(&self.data_dir, &self.sink, Some(&cfg)).await;
        assert!(
            self.sink
                .committed_segment_ids("events")
                .await
                .contains(SEGMENT_ID),
            "deterministic single-copy segment id"
        );
        assert!(
            !meta.parquet_location.is_empty(),
            "single-copy meta must record the Iceberg data-file URL"
        );
        // The writer built the local star-tree even though the data is in Iceberg.
        let recorded = flaredb_engine::index_state::recorded_sidecar(
            &self.data_dir.join("tables").join("events").join(&meta.id),
            &meta.indexes,
            flaredb_engine::index_state::SidecarKind::StarTree,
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

    /// Register ONLY the committed segment's catalog entry (S3
    /// `parquet_location`) on an engine with no local segment dir. The `meta`
    /// was produced by sealing into a *different* (throwaway) `data_dir`.
    fn add_committed_segment_without_local_dir(&self, meta: SegmentMetadata) {
        assert!(
            !self
                .data_dir
                .join("tables")
                .join("events")
                .join(&meta.id)
                .exists(),
            "engine must have NO local segment dir"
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
        resources: crate::common::build_resources(),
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
        Some(flaredb_engine::iceberg_startree::registry::IcebergStarTreeStatus::Pending),
        "a stale build must not become Ready"
    );
}
