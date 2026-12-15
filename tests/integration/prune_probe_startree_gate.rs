// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! FLA-119 Fix C: gate the plan-time prune-probe on star-tree serviceability.
//!
//! The headline regression: `SELECT g, COUNT(*) FROM t WHERE X = 'v' GROUP BY g`
//! where `X` is BOTH a star-tree split dimension AND an inverted-index column.
//! Such a query is served by the star-tree at execution time — the star-tree's
//! descent over the split dimensions serves AND prunes the equality. Loading
//! every segment's multi-MB `inverted.idx` in `can_prune` to prune-probe yields
//! NO additional pruning; it is pure plan-time cost. Fix C skips the bloom and
//! inverted prune-probes when `can_use_star_tree(request)` is true. The in-memory
//! stats prune stays unconditional.
//!
//! These tests drive the real `SegmentQueryPlanner` -> `SegmentQueryExec::new`
//! -> `Segment::can_prune` path by BUILDING the physical plan (where `can_prune`
//! runs), and assert the index-LOAD path via `InvertedIndexCache::miss_count()`
//! per the CLAUDE.md query-path rule. A result-only test would pass with or
//! without the gate and prove nothing.
//!
//! Routing note (why the two harness shapes below differ): the
//! `StarTreeOptimizer` only routes a query through `SegmentQueryExec` (the path
//! that calls `can_prune`) in two situations —
//!   1. the table HAS a star-tree config AND the query is FULLY covered by it
//!      (every agg/group-by/predicate column), in which case every surviving
//!      segment is star-tree-servable; or
//!   2. the table has NO star-tree config and the query is a filtered
//!      `COUNT(*)` (no GROUP BY) whose equality columns are inverted-indexed
//!      (the `try_inverted_count_star` path), in which case NO segment is
//!      star-tree-servable.
//!
//! Case 1 is the only way to reach `can_prune` with `can_use_star_tree == true`
//! (Fix C's skip case); case 2 is the only way to reach it with
//! `can_use_star_tree == false` (the inverted index genuinely needed). The two
//! harness builders below realise exactly these two cases.
//!
//! Test 1 (Fix C): a fully-star-tree-covered query whose equality column is an
//!   inverted-indexed split dimension must leave the inverted cache miss count
//!   at ZERO (gate skipped the load). Fails before the `can_prune` change.
//! Test 2 (Fix B): a NON-servable filtered COUNT(*) on an inverted-indexed
//!   column (no star-tree config) genuinely needs the inverted index. Planning
//!   twice against one budgeted shared cache must add ZERO new misses on plan 2.
//! Test 3 (no-regression): a NON-servable filtered COUNT(*) on an absent
//!   inverted-indexed value must STILL prune the segment via the inverted index.

use std::path::Path;
use std::sync::{Arc, RwLock};

use datafusion::prelude::*;
use tempfile::TempDir;

use crate::common;

use rust_olap::catalog::{BloomFilterColumnConfig, Catalog};
use rust_olap::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use rust_olap::ingestion::flush::SealIndexConfig;
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::schema_provider::OlapSchema;
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};

/// Budget large enough that nothing is evicted: the Fix B retention assertion
/// relies on the second plan finding the index resident.
const CACHE_BUDGET: usize = 64 * 1024 * 1024;

/// Two segments, each containing every (country, device) combination used by
/// the tests so that an equality predicate on either column is NEVER stats-
/// pruned (each segment's per-column min/max brackets the queried value) and
/// therefore actually reaches the inverted-index prune-probe stage.
const SEG1_CSV: &str = "\
country,device,value
US,mobile,100
DE,desktop,200
";

const SEG2_CSV: &str = "\
country,device,value
US,desktop,300
DE,mobile,400
";

/// Star-tree config covering `SUM(value)` and `COUNT(*)`, split on the given
/// dimensions. Used only by the Fix C (servable) harness.
fn star_tree_config(split_dims: &[&str]) -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: split_dims.iter().map(|s| (*s).to_owned()).collect(),
        metric_aggregations: vec![
            MetricAggregation {
                column: "value".to_owned(),
                functions: vec![AggregationFunction::Sum],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 1,
    }
}

/// Shared caches handed to the planner. Held by the harness so tests read
/// `miss_count()` on the exact instances the live path consults.
struct Caches {
    inverted: Arc<InvertedIndexCache>,
    bloom: Arc<BloomFilterCache>,
    range: Arc<RangeIndexCache>,
    star_tree: Arc<StarTreeIndexCache>,
}

struct Harness {
    ctx: SessionContext,
    caches: Caches,
    _tmp: TempDir,
}

impl Harness {
    /// Build a two-segment table `t` with an inverted index on `inverted_cols`
    /// and a bloom filter on `bloom_cols`. When `split_dims` is `Some`, a
    /// star-tree with that split order is built and registered (the Fix C
    /// servable case); when `None`, no star-tree config is registered (the Fix B
    /// / no-regression non-servable case, where a filtered `COUNT(*)` routes via
    /// `try_inverted_count_star`).
    async fn build(
        inverted_cols: &[&str],
        bloom_cols: &[&str],
        split_dims: Option<&[&str]>,
    ) -> Self {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csv");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let inverted_cols: Vec<String> = inverted_cols.iter().map(|s| (*s).to_owned()).collect();
        let bloom_cfgs: Vec<BloomFilterColumnConfig> = bloom_cols
            .iter()
            .map(|c| BloomFilterColumnConfig {
                column: (*c).to_owned(),
                fpp: 0.01,
                ndv: None,
            })
            .collect();
        let config = split_dims.map(star_tree_config);

        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));

        let sink = common::local_warehouse_sink(&data_dir).await;
        for (i, csv) in [SEG1_CSV, SEG2_CSV].iter().enumerate() {
            let csv_path = csv_dir.join(format!("seg{i}.csv"));
            std::fs::write(&csv_path, csv).expect("write csv");
            // The star-tree, when configured, is built by the seal itself.
            let (schema, meta) = common::seal_test_segment(
                &sink,
                &data_dir,
                "t",
                &csv_path,
                None,
                SealIndexConfig {
                    star_tree: config.as_ref(),
                    inverted_index_columns: Some(&inverted_cols),
                    range_index_columns: None,
                },
                rust_olap::iceberg_sink::SegmentWriteConfig {
                    bloom_filter_columns: (!bloom_cfgs.is_empty()).then_some(bloom_cfgs.as_slice()),
                    ..Default::default()
                },
            )
            .await;

            let recorded = rust_olap::index_state::recorded_sidecar(
                &data_dir.join("tables").join("t").join(&meta.id),
                &meta.indexes,
                rust_olap::index_state::SidecarKind::Inverted,
                None,
            )
            .expect("the seal records its inverted index");
            assert!(
                recorded.exists(),
                "the recorded inverted index should exist on disk for segment {i}"
            );

            let mut cat = catalog.write().expect("catalog lock");
            if cat.get_table("t").is_none() {
                cat.create_table("t", schema).expect("create table");
            }
            cat.add_segment("t", meta).expect("add segment");
            drop(cat);
        }

        {
            let mut cat = catalog.write().expect("catalog lock");
            cat.apply_config("t", |s| s.inverted_columns = Some(inverted_cols))
                .expect("set inverted index columns");
            if !bloom_cfgs.is_empty() {
                cat.apply_config("t", |s| s.bloom_columns = Some(bloom_cfgs))
                    .expect("set bloom filter columns");
            }
            if let Some(config) = &config {
                cat.apply_config("t", |s| s.star_tree = Some(config.clone()))
                    .expect("set star-tree config");
            }
        }

        let caches = Caches {
            inverted: Arc::new(InvertedIndexCache::new(CACHE_BUDGET)),
            bloom: Arc::new(BloomFilterCache::new(CACHE_BUDGET)),
            range: Arc::new(RangeIndexCache::new(CACHE_BUDGET)),
            star_tree: Arc::new(StarTreeIndexCache::new(CACHE_BUDGET)),
        };

        let ctx = build_session(&catalog, &data_dir, &caches);

        Self {
            ctx,
            caches,
            _tmp: tmp,
        }
    }

    /// Build the physical plan for `sql`. This is the call that drives
    /// `SegmentQueryExec::new` -> `Segment::can_prune` (via the extension
    /// planner), without executing the query.
    async fn plan(&self, sql: &str) {
        let df = self
            .ctx
            .sql(sql)
            .await
            .unwrap_or_else(|e| panic!("SQL parse failed for: {sql}\nerror: {e}"));
        df.create_physical_plan()
            .await
            .unwrap_or_else(|e| panic!("physical plan failed for: {sql}\nerror: {e}"));
    }

    /// Build the physical plan and report how many segments survived pruning.
    /// Drives the same `can_prune` path as [`Self::plan`] but reads back the
    /// surviving segment count via the query-path inspector.
    async fn plan_to_segment_count(&self, sql: &str) -> usize {
        let df = self
            .ctx
            .sql(sql)
            .await
            .unwrap_or_else(|e| panic!("SQL parse failed for: {sql}\nerror: {e}"));
        let plan = df
            .create_physical_plan()
            .await
            .unwrap_or_else(|e| panic!("physical plan failed for: {sql}\nerror: {e}"));
        rust_olap::query_path::extract_query_path(&plan).total_segments
    }
}

/// Build a `SessionContext` wired with the same budgeted shared caches on BOTH
/// `OlapSchema` and the `SegmentQueryPlanner` — exactly how `main.rs` wires the
/// live server. Caches are passed by `Arc::clone`, so the instances the tests
/// read are the instances the query path consults.
fn build_session(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    caches: &Caches,
) -> SessionContext {
    let olap_schema = OlapSchema::new(
        Arc::clone(catalog),
        Arc::clone(&caches.inverted),
        Arc::clone(&caches.bloom),
        Some(Arc::clone(&caches.range)),
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );
    let optimizer = StarTreeOptimizer::new(Arc::clone(catalog));
    let planner_sink = common::planner_sink(&data_dir);
    let segment_query_planner = SegmentQueryPlanner::new(
        Arc::clone(catalog),
        data_dir.to_path_buf(),
        Arc::clone(&caches.star_tree),
        Some(Arc::clone(&caches.inverted)),
        Some(Arc::clone(&caches.bloom)),
        Some(Arc::clone(&caches.range)),
        Arc::clone(&planner_sink),
    );
    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(segment_query_planner)],
    };
    let parts =
        rust_olap::session::SessionParts::new(optimizer, query_planner, Arc::clone(&planner_sink));
    let ctx = rust_olap::session::build_session(parts).expect("build FlareDB session");
    ctx.catalog("datafusion")
        .expect("default catalog")
        .register_schema("public", Arc::new(olap_schema))
        .expect("register schema");
    ctx
}

/// FIX C: a fully-star-tree-covered query whose equality column is an
/// inverted-indexed SPLIT DIMENSION must NOT load any inverted index file during
/// plan-time pruning. The star-tree serves and prunes the equality at execution
/// time, so the prune-probe load is pure redundant cost (the FLA-119 headline
/// symptom: the equality predicate forced every segment's `inverted.idx` to load
/// during planning).
///
/// `country` is BOTH the leading star-tree split dimension AND inverted-indexed.
/// `SELECT device, COUNT(*) FROM t WHERE country = 'US' GROUP BY device` is fully
/// covered: `device` is a split dimension (group-by covered), `country` is a
/// split dimension (predicate covered), and `COUNT(*)` is a configured metric —
/// so the optimizer routes it to `SegmentQueryExec` and every segment is
/// star-tree-servable. `US` is present in every segment so stats pruning never
/// fires — pre-Fix-C, the inverted prune-probe is the ONLY thing that loads an
/// index here.
///
/// HOW THIS FAILS WITHOUT FIX C: pre-fix, `can_prune` calls
/// `inverted_match_internal` for any equality predicate whose column is
/// inverted-indexed, regardless of star-tree serviceability. Each of the two
/// segments deserializes its inverted index from disk, so
/// `inverted.miss_count()` is 2. Fix C makes it stay 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fix_c_startree_servable_equality_never_loads_inverted() {
    // `country` is split dimension 0 AND both inverted- and bloom-indexed;
    // `device` is split dimension 1 (the group-by column). Indexing `country`
    // with BOTH index types means Fix A's column-membership gate would NOT skip
    // either probe (the predicate column IS covered) — so only Fix C's
    // star-tree-serviceability gate can keep both loads at zero here.
    let h = Harness::build(&["country"], &["country"], Some(&["country", "device"])).await;

    assert_eq!(
        h.caches.inverted.miss_count(),
        0,
        "no inverted load should have happened before any query"
    );
    assert_eq!(
        h.caches.bloom.miss_count(),
        0,
        "no bloom load should have happened before any query"
    );

    h.plan("SELECT device, COUNT(*) FROM t WHERE country = 'US' GROUP BY device")
        .await;

    assert_eq!(
        h.caches.inverted.miss_count(),
        0,
        "FLA-119 Fix C: planning a fully-star-tree-covered equality on an \
         inverted-indexed SPLIT DIMENSION must not load any inverted index file \
         — the star-tree serves and prunes the equality at execution time \
         (got {} loads)",
        h.caches.inverted.miss_count()
    );
    assert_eq!(
        h.caches.bloom.miss_count(),
        0,
        "FLA-119 Fix C: the bloom prune-probe must likewise be skipped for a \
         star-tree-servable equality on a bloom-indexed SPLIT DIMENSION — the \
         star-tree prunes the equality at execution time (got {} loads)",
        h.caches.bloom.miss_count()
    );
}

/// FIX B: re-planning a NON-star-tree-servable filtered `COUNT(*)` whose column
/// IS inverted-indexed must add ZERO new inverted-cache misses on the second
/// plan — the budgeted shared cache retains the index across plans.
///
/// The table has NO star-tree config, so `SELECT COUNT(*) FROM t WHERE
/// device = 'mobile'` routes via the optimizer's `try_inverted_count_star` path
/// to `SegmentQueryExec`. No segment is star-tree-servable, so Fix C does not
/// apply and the inverted prune-probe legitimately loads the index.
///
/// HOW THIS FAILS WITHOUT RETENTION: if the live path passed a zero-budget
/// inverted cache (or a private, non-shared one), the second plan would re-load
/// every segment's index and `miss_count()` would grow on the second plan. With
/// the budgeted shared cache, the second plan produces no new misses.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fix_b_nonservable_indexed_predicate_cache_retains_across_plans() {
    // Inverted index on `device`, NO star-tree config -> not servable.
    let h = Harness::build(&["device"], &[], None).await;
    let observer = Arc::clone(&h.caches.inverted);
    assert!(
        Arc::ptr_eq(&observer, &h.caches.inverted),
        "test setup: observer must be the same Arc as the harness cache"
    );

    // `mobile` is present in BOTH segments, so neither is stats-pruned and the
    // inverted index of each is loaded on the first plan.
    let sql = "SELECT COUNT(*) FROM t WHERE device = 'mobile'";
    h.plan(sql).await;
    let after_first = h.caches.inverted.miss_count();
    assert!(
        after_first > 0,
        "first plan on a NON-servable inverted-indexed column should load the \
         index (got {after_first} misses) — proves the inverted prune-probe \
         genuinely ran (Fix C did not over-gate non-servable queries)"
    );

    h.plan(sql).await;
    let after_second = h.caches.inverted.miss_count();
    assert_eq!(
        after_second,
        after_first,
        "FLA-119 Fix B: the budgeted shared inverted cache must retain across \
         plans — the second plan added {} new miss(es)",
        after_second - after_first
    );
    assert!(
        observer.miss_count() > 0,
        "the cache observed via an independent Arc clone records the load, \
         proving the live SegmentQuery path consults the SAME budgeted instance"
    );
}

/// NO-REGRESSION: a NON-star-tree-servable filtered `COUNT(*)` on an
/// inverted-indexed column whose VALUE is genuinely absent must STILL prune the
/// segment via the inverted index. Confirms Fix C's gate did not disable
/// legitimate inverted pruning — it only skips the probe when the star-tree
/// would serve the query.
///
/// The table has NO star-tree config, so `SELECT COUNT(*) FROM t WHERE
/// device = 'keyboard'` routes via `try_inverted_count_star` to
/// `SegmentQueryExec`; `can_use_star_tree` is false for every segment, so the
/// inverted index is the stage that must prove absence. `keyboard`
/// lexicographically sorts between each segment's device min/max
/// (`desktop` < `keyboard` < `mobile`) so stats pruning does NOT fire, yet it is
/// present in no row -> the equality reaches the inverted index, which has no
/// rows for it -> all segments prune.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_regression_nonservable_absent_value_still_prunes_via_inverted() {
    let h = Harness::build(&["device"], &[], None).await;

    let survivors = h
        .plan_to_segment_count("SELECT COUNT(*) FROM t WHERE device = 'keyboard'")
        .await;

    assert_eq!(
        survivors, 0,
        "FLA-119 no-regression: a NON-servable inverted-indexed equality on a \
         value absent from every segment must STILL prune all segments via the \
         inverted index (got {survivors} kept) — Fix C must not disable \
         legitimate inverted pruning"
    );
    assert!(
        h.caches.inverted.miss_count() > 0,
        "the inverted index MUST be loaded for a non-servable indexed predicate \
         (otherwise the prune above could not have used it)"
    );
}
