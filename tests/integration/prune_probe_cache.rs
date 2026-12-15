// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! FLA-119: the plan-time segment-pruning probe must NOT load a segment's
//! inverted / bloom index file unless an equality predicate column is actually
//! covered by that index, and the live `SegmentQuery` path's inverted / bloom
//! caches must RETAIN across plans.
//!
//! These tests drive the real `SegmentQueryPlanner` → `SegmentQueryExec::new`
//! → `Segment::can_prune` path by building the physical plan (which is where
//! `can_prune` runs, per `plan_extension`). They assert the index-LOAD count
//! via `InvertedIndexCache::miss_count()` / `BloomFilterCache::miss_count()`,
//! per the CLAUDE.md query-path rule — a result-only test would pass with or
//! without the gate and prove nothing.
//!
//! Fix A: a query whose predicate column is NOT inverted/bloom-indexed must
//!        leave both caches' miss counts at zero (no file ever loaded).
//! Fix B: a repeated query whose predicate column IS inverted-indexed must add
//!        zero NEW misses on the second plan (the budgeted cache retained).
//!
//! FLA-119 Fix C interaction: Fix C additionally skips BOTH prune-probes when a
//! segment can serve the request via its star-tree (the star-tree serves and
//! prunes the equality at execution time, so the probe load is redundant). The
//! Fix B / inverted-pruning tests here therefore build the table WITHOUT a
//! star-tree config and use filtered `COUNT(*)` queries, which route via the
//! optimizer's `try_inverted_count_star` path so every segment is
//! NON-star-tree-servable and the inverted prune-probe genuinely runs. The
//! star-tree-servable skip itself is covered by `prune_probe_startree_gate.rs`.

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

/// Budget large enough that nothing is evicted: the retention assertion in
/// the Fix B test relies on the second plan finding the index resident.
const CACHE_BUDGET: usize = 64 * 1024 * 1024;

/// Two segments, each containing BOTH `US` and `DE` rows so an equality
/// predicate on `country` is never stats-pruned (every segment's country
/// min/max bracket the queried value) and therefore actually reaches the
/// inverted-index probe. `device` is the NON-indexed equality column used by
/// the Fix A test; it too appears in every segment so stats never prune it.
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

fn star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["country".to_owned(), "device".to_owned()],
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

/// Shared caches handed to the planner. Kept by the harness so tests can read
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
    /// Build a table `t` with two segments, an inverted index on `country`,
    /// a bloom filter on `country`, and a star-tree. The inverted/bloom column
    /// sets the catalog reports are `["country"]` — so an equality predicate on
    /// any OTHER column must NOT trigger an index-file load (Fix A).
    async fn build() -> Self {
        Self::build_with(true, true).await
    }

    /// Build the table with NO star-tree config registered (and bloom gated
    /// off). Without a star-tree config the optimizer cannot route a query to
    /// the star-tree path, so a filtered `COUNT(*)` instead routes via
    /// `try_inverted_count_star` and every segment is NON-star-tree-servable —
    /// the only shape that exercises the inverted prune-probe under FLA-119
    /// Fix C (which skips the probe for star-tree-servable queries). The bloom
    /// set is gated off so the INVERTED index — not bloom — does the pruning.
    async fn build_without_star_tree() -> Self {
        Self::build_with(false, false).await
    }

    /// Core builder. `register_bloom_columns` controls whether the catalog
    /// reports the on-disk bloom columns; `register_star_tree` controls whether
    /// a star-tree config (and on-disk star-tree files) are built. Toggling the
    /// star-tree off is what makes a query NON-star-tree-servable so the FLA-119
    /// Fix C gate does not skip the inverted prune-probe.
    async fn build_with(register_bloom_columns: bool, register_star_tree: bool) -> Self {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csv");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let inverted_cols = vec!["country".to_owned()];
        let bloom_cfgs = vec![BloomFilterColumnConfig {
            column: "country".to_owned(),
            fpp: 0.01,
            ndv: None,
        }];

        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));

        let sink = common::local_warehouse_sink(&data_dir).await;
        let star_tree = star_tree_config();
        for (i, csv) in [SEG1_CSV, SEG2_CSV].iter().enumerate() {
            let csv_path = csv_dir.join(format!("seg{i}.csv"));
            std::fs::write(&csv_path, csv).expect("write csv");
            // The star-tree, when registered, is built by the seal itself.
            let (schema, meta) = common::seal_test_segment(
                &sink,
                &data_dir,
                "t",
                &csv_path,
                None,
                SealIndexConfig {
                    star_tree: register_star_tree.then_some(&star_tree),
                    inverted_index_columns: Some(&inverted_cols),
                    range_index_columns: None,
                },
                rust_olap::iceberg_sink::SegmentWriteConfig {
                    bloom_filter_columns: Some(&bloom_cfgs),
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
            if register_bloom_columns {
                cat.apply_config("t", |s| s.bloom_columns = Some(bloom_cfgs))
                    .expect("set bloom filter columns");
            }
            if register_star_tree {
                cat.apply_config("t", |s| s.star_tree = Some(star_tree))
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
    /// `SegmentQueryExec::new` → `Segment::can_prune` (via the extension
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
}

/// Build a `SessionContext` wired with the same budgeted shared inverted/bloom
/// caches on BOTH `OlapSchema` and the `SegmentQueryPlanner` — exactly how
/// `main.rs` wires the live server. The caches are passed by `Arc::clone`, so
/// the instances the tests read are the instances the query path consults.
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

/// FLA-119 end-to-end: planning a query that needs neither index must leave
/// both the inverted and bloom cache miss counts at zero — no multi-MB index
/// file is loaded during plan-time pruning.
///
/// `device` has neither an inverted index nor a bloom filter (only `country`
/// does). `SELECT SUM(value) FROM t WHERE device = 'mobile'` is FULLY covered by
/// the star-tree (`SUM(value)` is a configured metric, `device` is a split
/// dimension) so it routes to `SegmentQueryExec` and every segment is
/// star-tree-servable — meaning the FLA-119 Fix C gate skips both prune-probes.
/// `device='mobile'` is present in every segment so stats pruning never fires —
/// the ONLY thing that could load an index here is a prune probe, and none runs.
///
/// HOW THIS FAILS WITHOUT THE GATES: pre-FLA-119, `can_prune` calls
/// `bloom_proves_absent` and `inverted_match_internal` unconditionally for any
/// equality predicate. Each of the two segments would deserialize its inverted
/// index AND its bloom filter from disk, so both miss counts would be 2. Here
/// EITHER gate alone suffices: Fix A skips both probes because `device` is in
/// neither index's column set, and Fix C independently skips them because the
/// query is star-tree-servable. The Fix A column-membership gate is isolated by
/// the `can_prune_does_not_load_*_for_non_indexed_column` unit tests; the Fix C
/// serviceability gate is isolated in `prune_probe_startree_gate.rs`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fix_a_non_indexed_predicate_never_loads_index() {
    let h = Harness::build().await;

    assert_eq!(
        h.caches.inverted.miss_count(),
        0,
        "no inverted load should have happened before any query"
    );
    assert_eq!(h.caches.bloom.miss_count(), 0);

    // Equality on `device` — NOT inverted-indexed, NOT bloom-indexed.
    h.plan("SELECT SUM(value) FROM t WHERE device = 'mobile'")
        .await;

    assert_eq!(
        h.caches.inverted.miss_count(),
        0,
        "FLA-119 Fix A: planning an equality query on a NON-inverted column must \
         not load any inverted index file (got {} loads)",
        h.caches.inverted.miss_count()
    );
    assert_eq!(
        h.caches.bloom.miss_count(),
        0,
        "FLA-119 Fix A: planning an equality query on a NON-bloom column must not \
         load any bloom filter (got {} loads)",
        h.caches.bloom.miss_count()
    );
}

/// FIX A — correctness preserved: when the predicate column IS inverted-indexed
/// and the value is genuinely absent from a segment, `can_prune` must still
/// load the index and PRUNE that segment. The gate must not suppress a real
/// prune.
///
/// Bloom is gated OFF (the catalog reports no bloom columns) so the INVERTED
/// index — not bloom — is the stage that proves absence. `country='EE'` is
/// lexicographically inside every segment's [DE, US] stats range (so stats
/// pruning does NOT fire) yet present in no segment, so it reaches the inverted
/// index, which has no rows for it → all segments prune. This mirrors the
/// `can_prune_still_probes_inverted_for_indexed_column` unit test and proves
/// the inverted load+prune genuinely happened (miss_count > 0).
///
/// FLA-119 Fix C note: this must be a NON-star-tree-servable query, otherwise
/// Fix C correctly skips the inverted prune-probe (the star-tree would serve and
/// prune the equality at execution time) and there is no inverted load to
/// assert. The table is built WITHOUT a star-tree config and the query is a
/// filtered `COUNT(*)`, so it routes via the optimizer's
/// `try_inverted_count_star` path to `SegmentQueryExec` with no segment being
/// star-tree-servable. (The servable case is covered by
/// `prune_probe_startree_gate::fix_c_*`.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fix_a_indexed_predicate_still_prunes_absent_value() {
    let h = Harness::build_without_star_tree().await;

    let info = plan_to_segment_count(&h, "SELECT COUNT(*) FROM t WHERE country = 'EE'").await;
    assert_eq!(
        info, 0,
        "FLA-119 Fix A correctness: an inverted-indexed equality on a value \
         absent from every segment must still prune all segments (got {info} kept)"
    );
    assert_eq!(
        h.caches.bloom.miss_count(),
        0,
        "bloom was gated off (no bloom columns registered), so no bloom filter \
         file may be loaded — the inverted index must do the pruning"
    );
    assert!(
        h.caches.inverted.miss_count() > 0,
        "the inverted index MUST be loaded when the predicate column is indexed \
         (otherwise the prune above could not have used it)"
    );
}

/// FIX B: re-planning the same query whose predicate column IS inverted-indexed
/// must add ZERO new inverted-cache misses — the budgeted shared cache retains
/// the index across plans.
///
/// HOW THIS FAILS WITHOUT FIX B: if the live path passed a zero-budget inverted
/// cache (or a private, non-shared one), the second plan would re-load every
/// segment's index from disk and `miss_count()` would grow on the second plan.
/// With the budgeted shared cache, the second plan produces no new misses.
///
/// FLA-119 Fix C note: the query must be NON-star-tree-servable for the inverted
/// prune-probe to run at all (Fix C skips it for servable queries). The table is
/// built WITHOUT a star-tree config and the query is a filtered `COUNT(*)`, so it
/// routes via `try_inverted_count_star` and genuinely loads the inverted index.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fix_b_indexed_predicate_cache_retains_across_plans() {
    let h = Harness::build_without_star_tree().await;

    // 'US' is present in BOTH segments, so neither is stats-pruned and the
    // inverted index of each is loaded the first time.
    let sql = "SELECT COUNT(*) FROM t WHERE country = 'US'";
    h.plan(sql).await;
    let after_first = h.caches.inverted.miss_count();
    assert!(
        after_first > 0,
        "first plan on an inverted-indexed column should load the index \
         (got {after_first} misses)"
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
        h.caches.inverted.entry_count() > 0,
        "the inverted cache should hold resident entries after retention"
    );
}

/// FIX B — sharing identity: the cache the live query path populates is the
/// SAME `Arc` instance the test holds (mirrors the FLA-113 sharing test). We
/// observe population through an independent clone and confirm `Arc::ptr_eq`.
///
/// FLA-119 Fix C note: the query must be NON-star-tree-servable so the inverted
/// prune-probe actually loads the index for the observer to record (Fix C skips
/// the load for servable queries). Built WITHOUT a star-tree config; the
/// filtered `COUNT(*)` routes via `try_inverted_count_star`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fix_b_inverted_cache_arc_is_shared() {
    let h = Harness::build_without_star_tree().await;
    let observer = Arc::clone(&h.caches.inverted);
    assert!(
        Arc::ptr_eq(&observer, &h.caches.inverted),
        "test setup: observer must be the same Arc as the harness cache"
    );

    h.plan("SELECT COUNT(*) FROM t WHERE country = 'US'").await;

    assert!(
        observer.miss_count() > 0,
        "the cache observed via an independent Arc clone should record the load, \
         proving the live SegmentQuery path consults the SAME budgeted instance \
         the test (and main.rs) holds"
    );
}

/// Build the physical plan and report how many segments survived pruning. Drives
/// the same `can_prune` path as `Harness::plan` but reads back the plan's
/// segment count via the query-path inspector.
async fn plan_to_segment_count(h: &Harness, sql: &str) -> usize {
    let df = h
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
