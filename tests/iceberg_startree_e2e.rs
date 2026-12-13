// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end **contract** test for star-tree pre-aggregation over a foreign,
//! append-only Iceberg table (Phase 2a).
//!
//! This is the load-bearing proof of the headline differentiator: *point at any
//! Iceberg catalog, define a star-tree, get Pinot-class acceleration with no
//! data copy.* Per CLAUDE.md ("index usage is a first-class test requirement"),
//! correct results alone are NOT acceptable — Phase 0 already returns correct
//! results via the Iceberg scan. The test asserts the star-tree actually SERVED
//! the foreign aggregation, via the real instruments:
//!   1. plan-time `extract_query_path` ⇒ `SegmentQuery`, `scan_segments == 0`,
//!      `indexed_segments > 0` (the star-tree REPLACED the Iceberg scan); and
//!   2. runtime `QUERY_STATS.path == "STAR_TREE"` (the star-tree actually RAN).
//!
//! It CANNOT pass without the index: before the build completes, the optimizer's
//! SEAM-1 gate finds no `Ready` artifact bound to the snapshot, does not
//! rewrite, and `DataFusion` plans the Iceberg scan ⇒ `path == DataFusionScan`,
//! `indexed_segments == 0`.
//!
//! ## Why `#[ignore]`
//!
//! Every case here attaches a **foreign** Iceberg REST catalog (`lake.bench.events`), so
//! the real service is the thing under test. It needs a container runtime
//! (podman/docker) and pulls the pinned `MinIO` + iceberg-rest images; the owned-sink
//! cases that need no service live in `iceberg_sink_e2e` and `iceberg_hybrid_e2e`.
//! Run it explicitly:
//!
//! ```sh
//! cargo test --test iceberg_startree_e2e -- --ignored --nocapture
//! ```
//!
//! Podman socket/Ryuk setup and the pinned images are in `docs/ICEBERG.md`.

mod common;

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::Schema as ArrowSchema;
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
use iceberg_catalog_rest::RestCatalogBuilder;
use iceberg_storage_opendal::OpenDalStorageFactory;
use parquet::file::properties::WriterProperties;

use rust_olap::iceberg_attach::{
    attach_iceberg_catalog_with_registry, parse_attach_iceberg_catalog,
};
use rust_olap::iceberg_startree::ddl::{execute_startree_ddl, parse_startree_ddl};
use rust_olap::iceberg_startree::{IcebergSegmentSource, IcebergStarTreeRegistry};
use rust_olap::index_cache::StarTreeIndexCache;
use rust_olap::object_storage::ObjectStorageConfig;
use rust_olap::query_exec::{QUERY_STATS, SegmentQueryPlanner};
use rust_olap::query_path::{QueryPath, extract_query_path};
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};

#[path = "common/iceberg_rest_stack.rs"]
mod iceberg_rest_stack;

use iceberg_rest_stack::IcebergRestStack;

/// How long to wait for the async background star-tree build to complete.
const BUILD_TIMEOUT: Duration = Duration::from_secs(90);

/// Seed rows: `(country, device, duration_ms)`. Distinct per-country sums make the
/// star-tree result distinguishable from a wrong/empty answer.
fn seed_rows() -> Vec<(&'static str, &'static str, i64)> {
    vec![
        ("US", "ios", 10),
        ("US", "web", 20),
        ("DE", "ios", 30),
        ("US", "ios", 40),
        ("DE", "web", 50),
        ("JP", "ios", 60),
    ]
}

/// Ground-truth `SUM(duration_ms)` `GROUP BY country` from [`seed_rows`].
fn expected_country_sums() -> Vec<(String, i64)> {
    let mut by: HashMap<String, i64> = HashMap::new();
    for (c, _d, v) in seed_rows() {
        *by.entry(c.to_owned()).or_default() += v;
    }
    let mut v: Vec<(String, i64)> = by.into_iter().collect();
    v.sort();
    v
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a foreign Iceberg REST catalog + MinIO (container runtime: podman/docker). \
            See module docs for DOCKER_HOST/Ryuk setup. Run with --ignored."]
async fn startree_serves_foreign_iceberg_aggregation() {
    let env = IcebergTestEnv::start("serves").await;

    // Seed the append-only events table.
    env.seed_events().await;

    // Build the wired engine (optimizer + planner + source + registry).
    let engine = Engine::build(&env);

    // ATTACH the catalog (also registers the raw handle into the registry).
    engine.attach(&env).await;

    // BEFORE the star-tree is built, the aggregation must scan (no rewrite).
    let pre = engine
        .query_path("SELECT country, SUM(duration_ms) FROM lake.bench.events GROUP BY country")
        .await;
    assert_eq!(
        pre.path,
        QueryPath::DataFusionScan,
        "without a built star-tree the foreign aggregation MUST scan, got: {pre:?}"
    );

    // Define + build the star-tree, then await the background build.
    engine
        .create_startree(
            "CREATE STARTREE INDEX ON lake.bench.events \
             DIMENSIONS (country, device) METRICS (SUM(duration_ms), COUNT(*))",
        )
        .await;
    let sql = "SELECT country, SUM(duration_ms) FROM lake.bench.events GROUP BY country";
    engine
        .await_ready("lake.bench.events", sql, BUILD_TIMEOUT)
        .await;

    // ── Plan-time assertion: the star-tree REPLACED the Iceberg scan. ─────────
    let info = engine.query_path(sql).await;
    assert_eq!(
        info.path,
        QueryPath::SegmentQuery,
        "expected SegmentQuery path (star-tree), got: {info:?}"
    );
    assert_eq!(
        info.scan_segments, 0,
        "no segment may fall back to scanning: {info:?}"
    );
    assert!(
        info.indexed_segments > 0,
        "at least one Iceberg star-tree segment must serve the query: {info:?}"
    );

    // ── Runtime assertion: the star-tree actually RAN. ───────────────────────
    let (stats, batches) = QUERY_STATS
        .scope(rust_olap::query_exec::QueryStatsSlot::default(), async {
            let df = engine.ctx.sql(sql).await.expect("sql");
            let batches = df.collect().await.expect("collect");
            let stats = QUERY_STATS.with(|slot| slot.snapshot().expect("query statistics lock"));
            (stats, batches)
        })
        .await;
    let qs = stats.expect("QUERY_STATS populated for a star-tree query");
    assert_eq!(
        qs.path, "STAR_TREE",
        "execution path must be STAR_TREE: {qs:?}"
    );
    assert!(
        qs.segments_indexed > 0,
        "indexed segments must be > 0: {qs:?}"
    );

    // ── Result assertion (secondary): values match ground truth. ─────────────
    let got = collect_country_sums(&batches);
    assert_eq!(
        got,
        expected_country_sums(),
        "star-tree aggregate values must match the scanned ground truth"
    );
}

/// Phase 2b safety contract: a star-tree may serve a snapshot whose deletes
/// iceberg-rust *applies* (position-Parquet / scalar-equality), but must REFUSE a
/// snapshot carrying a delete kind it does not apply — a Puffin **deletion
/// vector** — so a deleted row can never reach the index (`classify_delete`'s
/// fail-closed gate). Defining a star-tree on such a table must error at DDL
/// time, and the aggregation must scan (correct, unaccelerated).
///
/// BLOCKED LIVE on the same limitation as [`IcebergTestEnv::apply_delete_on_events`]:
/// authoring a *committed* delete (let alone a deletion vector — there is no
/// position-delete/DV writer at `b4c73df`) is not possible through iceberg-rust's
/// public API at this rev. The fail-closed classifier itself is proven by the
/// `classify_delete` unit tests in `src/iceberg_startree/build.rs`. Un-`#[ignore]`
/// and wire the DV fixture when upstream PR #2203/#2678 lands (Phase 2b design §7-A).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "BLOCKED: iceberg-rust b4c73df cannot commit a deletion vector (no DV/position-delete \
            writer, no delete-commit). Covered by classify_delete unit tests until the dep unblocks."]
async fn startree_refuses_deletion_vector_table() {
    let env = IcebergTestEnv::start("refuses-dv").await;
    env.seed_events().await;
    // Make the current snapshot carry a deletion vector (BLOCKED — see above).
    env.apply_delete_on_events().await;

    let engine = Engine::build(&env);
    engine.attach(&env).await;

    // DDL-time gate: CREATE STARTREE INDEX must error citing the unsupported
    // delete kind (deletion vector), never silently accept it.
    let ddl = parse_startree_ddl(
        "CREATE STARTREE INDEX ON lake.bench.events \
         DIMENSIONS (country, device) METRICS (SUM(duration_ms), COUNT(*))",
    )
    .expect("parse")
    .expect("is ddl");
    let err = execute_startree_ddl(&ddl, &engine.registry)
        .await
        .expect_err("deletion-vector table must be refused at DDL time");
    let msg = format!("{err:#}");
    assert!(
        msg.contains("deletion vector") || msg.contains("not supported"),
        "deletion-vector rejection must be explicit, got: {msg}"
    );

    // Query-time gate: the aggregation still scans (correct, unaccelerated).
    let info = engine
        .query_path("SELECT country, SUM(duration_ms) FROM lake.bench.events GROUP BY country")
        .await;
    assert_eq!(
        info.path,
        QueryPath::DataFusionScan,
        "a refused (deletion-vector) table must never serve a star-tree: {info:?}"
    );
}

/// Queryable-before-indexed: an aggregation issued before the build completes
/// returns correct results via the Iceberg scan (no rewrite).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a foreign Iceberg REST catalog + MinIO (container runtime: podman/docker). \
            Run with --ignored."]
async fn startree_not_yet_built_falls_back() {
    let env = IcebergTestEnv::start("not-built").await;
    env.seed_events().await;
    let engine = Engine::build(&env);
    engine.attach(&env).await;

    // Register the config as Pending WITHOUT awaiting the build.
    engine
        .create_startree(
            "CREATE STARTREE INDEX ON lake.bench.events \
             DIMENSIONS (country, device) METRICS (SUM(duration_ms), COUNT(*))",
        )
        .await;

    // Immediately (before Ready) the aggregation must scan and be correct.
    let sql = "SELECT country, SUM(duration_ms) FROM lake.bench.events GROUP BY country";
    let info = engine.query_path(sql).await;
    assert_eq!(
        info.path,
        QueryPath::DataFusionScan,
        "before the build completes the aggregation must scan: {info:?}"
    );
    let batches = engine
        .ctx
        .sql(sql)
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    assert_eq!(
        collect_country_sums(&batches),
        expected_country_sums(),
        "scan fallback must return correct results"
    );

    // After the build completes, the star-tree serves it.
    engine
        .await_ready("lake.bench.events", sql, BUILD_TIMEOUT)
        .await;
    let after = engine.query_path(sql).await;
    assert_eq!(
        after.path,
        QueryPath::SegmentQuery,
        "after the build the star-tree must serve it: {after:?}"
    );
    assert!(
        after.indexed_segments > 0,
        "indexed segments > 0: {after:?}"
    );
}

// ───────────────────────── helpers ──────────────────────────────────────────

fn collect_country_sums(batches: &[RecordBatch]) -> Vec<(String, i64)> {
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

/// The running container environment + connection facts.
struct IcebergTestEnv {
    // Kept alive for the duration of the test.
    _stack: IcebergRestStack,
    rest_uri: String,
    object_store_config: ObjectStorageConfig,
}

impl IcebergTestEnv {
    /// Start a fully isolated container environment for ONE test.
    ///
    /// Every environment gets its own network, container names and host ports
    /// (`tests/common/iceberg_rest_stack.rs`), so libtest may run these tests in
    /// parallel and a crashed run's leftovers never collide with the next run.
    async fn start(token: &str) -> Self {
        let stack = IcebergRestStack::start(&format!("startree-{token}"))
            .await
            .expect("start the REST catalog and MinIO stack");
        Self {
            rest_uri: stack.rest_uri.clone(),
            object_store_config: stack.object_store.clone(),
            _stack: stack,
        }
    }

    fn catalog_props(&self) -> HashMap<String, String> {
        self._stack.catalog_props()
    }

    async fn seed_catalog(&self) -> impl Catalog {
        RestCatalogBuilder::default()
            .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
                customized_credential_load: None,
            }))
            .load("seed", self.catalog_props())
            .await
            .expect("seed: load REST catalog")
    }

    /// Seed an append-only `bench.events(country, device, duration_ms)` table.
    async fn seed_events(&self) {
        let catalog = self.seed_catalog().await;
        let ns = NamespaceIdent::new("bench".to_owned());
        catalog
            .create_namespace(&ns, HashMap::new())
            .await
            .expect("seed: create namespace");

        let schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::optional(1, "country", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::optional(2, "device", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::optional(3, "duration_ms", Type::Primitive(PrimitiveType::Long))
                    .into(),
            ])
            .build()
            .expect("seed: build schema");

        let table = catalog
            .create_table(
                &ns,
                TableCreation::builder()
                    .name("events".to_owned())
                    .schema(schema)
                    .build(),
            )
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
        let rolling = RollingFileWriterBuilder::new_with_default_file_size(
            parquet_writer_builder,
            table.file_io().clone(),
            location_generator,
            file_name_generator,
        );
        let mut writer = DataFileWriterBuilder::new(rolling)
            .build(None)
            .await
            .expect("seed: build writer");

        let rows = seed_rows();
        let countries =
            StringArray::from(rows.iter().map(|(c, _, _)| Some(*c)).collect::<Vec<_>>());
        let devices = StringArray::from(rows.iter().map(|(_, d, _)| Some(*d)).collect::<Vec<_>>());
        let durations = Int64Array::from(rows.iter().map(|(_, _, v)| *v).collect::<Vec<_>>());
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(countries) as ArrayRef,
                Arc::new(devices) as ArrayRef,
                Arc::new(durations) as ArrayRef,
            ],
        )
        .expect("seed: record batch");

        writer.write(batch).await.expect("seed: write");
        let data_files = writer.close().await.expect("seed: close");

        let tx = Transaction::new(&table);
        let append = tx
            .fast_append()
            .add_data_files(data_files)
            .apply(tx.clone())
            .expect("seed: append action");
        append.commit(&catalog).await.expect("seed: commit append");
    }

    /// Apply a row delete to `bench.events` so the current snapshot is `MoR`.
    ///
    /// BLOCKED at the pinned iceberg-rust rev (`b4c73df`): there is **no public
    /// API to commit a delete file**. `FastAppendAction` is the only snapshot
    /// producer and it hard-rejects non-`Data` content
    /// (`transaction/snapshot.rs:144`); there is no `RowDelta` / `add_delete_files`
    /// / `MergeAppend` / `RewriteFiles`. (The equality-delete *writer* exists, but
    /// the authored delete file cannot be committed into a snapshot.) Delete-commit
    /// support is in-flight upstream — iceberg-rust PR #2203 (`RowDelta`) + #2678
    /// (deletion vectors), both OPEN/unmerged as of 2026-06-21. When that lands on
    /// `main`, bump the `rev` (version-safe — main still pins arrow 58 /
    /// datafusion 53.1.0) and wire this helper to author + commit the delete.
    ///
    /// Left as an explicit failure so a silent no-op can never mask a `MoR` test.
    /// See `docs/archive/plans/2026-06-21-phase2b-startree-mor-deletes-design.md` §7-A.
    async fn apply_delete_on_events(&self) {
        let _catalog = self.seed_catalog().await;
        panic!(
            "apply_delete_on_events: BLOCKED — iceberg-rust {} has no delete-commit API \
             (FastAppendAction rejects non-Data content). Tracked by upstream PR #2203/#2678; \
             bump the rev when merged. See the Phase 2b design §7-A.",
            "b4c73df"
        );
    }
}

/// The wired `FlareDB` engine under test.
struct Engine {
    ctx: SessionContext,
    registry: Arc<IcebergStarTreeRegistry>,
    object_store_config: ObjectStorageConfig,
}

impl Engine {
    fn build(env: &IcebergTestEnv) -> Self {
        let catalog = Arc::new(RwLock::new(rust_olap::catalog::Catalog::new(Path::new(
            tempfile::tempdir().expect("tmp").path(),
        ))));
        let registry = Arc::new(IcebergStarTreeRegistry::new());
        let s3 = Arc::new(env.object_store_config.clone());
        // Index store = FlareDB's own bucket/prefix. For the test we reuse the
        // same `MinIO` bucket under a dedicated prefix (never co-located with the
        // table's data path).
        registry
            .set_index_store(Arc::clone(&s3), "flaredb-index")
            .expect("index store");

        let index_cache = Arc::new(StarTreeIndexCache::new(256 * 1024 * 1024));
        let artifact_dir = tempfile::tempdir().expect("tmp").keep();
        let source = Arc::new(IcebergSegmentSource::new(
            Arc::clone(&registry),
            Arc::clone(&index_cache),
            artifact_dir,
        ));

        let optimizer = StarTreeOptimizer::new(Arc::clone(&catalog))
            .with_iceberg_registry(Arc::clone(&registry));
        let planner_sink = common::planner_sink(&tempfile::tempdir().expect("tmp").keep());
        let planner = SegmentQueryPlanner::new(
            Arc::clone(&catalog),
            tempfile::tempdir().expect("tmp").keep(),
            index_cache,
            None,
            None,
            None,
            Arc::clone(&planner_sink),
        )
        .with_object_store_config(Arc::clone(&s3))
        .with_iceberg_segment_source(Arc::clone(&source));

        let query_planner = StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(planner)],
        };
        let mut parts = rust_olap::session::SessionParts::new(
            optimizer,
            query_planner,
            Arc::clone(&planner_sink),
        );
        parts.object_store = Some(Arc::new(env.object_store_config.clone()));
        let ctx = rust_olap::session::build_session(parts).expect("build FlareDB session");

        Self {
            ctx,
            registry,
            object_store_config: env.object_store_config.clone(),
        }
    }

    async fn attach(&self, env: &IcebergTestEnv) {
        let attach_sql = format!(
            "ATTACH ICEBERG CATALOG lake OPTIONS (uri='{}', warehouse='{}')",
            env.rest_uri,
            env._stack.warehouse()
        );
        let request = parse_attach_iceberg_catalog(&attach_sql)
            .expect("attach parse")
            .expect("attach stmt");
        attach_iceberg_catalog_with_registry(
            &self.ctx,
            &request,
            Some(&self.object_store_config),
            Some((
                &self.registry,
                Some(Arc::new(self.object_store_config.clone())),
            )),
        )
        .await
        .expect("attach");
    }

    async fn create_startree(&self, ddl_sql: &str) {
        let ddl = parse_startree_ddl(ddl_sql).expect("parse").expect("ddl");
        execute_startree_ddl(&ddl, &self.registry)
            .await
            .expect("create startree");
    }

    /// Poll until the aggregation over `qualified` plans through its star-tree,
    /// i.e. the pinned snapshot has a `Ready` artifact.
    async fn await_ready(&self, qualified: &str, sql: &str, timeout: Duration) {
        let start = Instant::now();
        loop {
            if self.query_path(sql).await.path == QueryPath::SegmentQuery {
                return;
            }
            assert!(
                start.elapsed() < timeout,
                "timed out waiting for star-tree build of '{qualified}'"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    async fn query_path(&self, sql: &str) -> rust_olap::query_path::QueryPathInfo {
        let df = self.ctx.sql(sql).await.expect("sql");
        let plan = df.create_physical_plan().await.expect("physical plan");
        extract_query_path(&plan)
    }
}
