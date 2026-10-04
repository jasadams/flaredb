// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! FLA-119 (rework): gate the executor's INDEX_COUNT fast-path on star-tree
//! serviceability.
//!
//! PR #97 fixed the GROUP BY half of FLA-119 by gating the *plan-time*
//! prune-probe in `ParquetSegment::can_prune` behind star-tree serviceability
//! (see `tests/prune_probe_startree_gate.rs`). This file covers the remaining
//! hole: a *bare* filtered `COUNT(*)` (no GROUP BY).
//!
//! In `SegmentQueryExec::execute`, the `is_filtered_count_star` INDEX_COUNT
//! fast-path runs `seg.build_filter()` + `.count()` for every segment BEFORE the
//! star-tree fan-out. `build_filter` loads the multi-MB inverted index for any
//! equality predicate whose column is inverted-indexed. When that column is also
//! a star-tree split dimension (and `COUNT(*)` is a configured star-tree metric),
//! the star-tree fan-out answers the filtered count from the in-memory index
//! with ZERO inverted-index loads — but the executor took the inverted path
//! first, loading ~MB × N segments (cache thrash) for nothing.
//!
//! The fix: only engage the INDEX_COUNT fast-path when NO segment can serve the
//! request via the star-tree/cube index. A genuine inverted-only column (or a
//! table with no star-tree config) keeps the fast-path; a split-dimension column
//! falls through to the star-tree fan-out — the exact path a non-inverted split
//! dimension already takes.
//!
//! Per CLAUDE.md ("a test that would pass identically without the index existing
//! is not testing the feature"), these tests assert the executed PATH and the
//! inverted-index LOAD count, not just the COUNT result:
//!
//! Test 1 (fix, RED before / GREEN after): a filtered `COUNT(*)` on an
//!   inverted-indexed SPLIT DIMENSION must take the star-tree fan-out path (NOT
//!   `INDEX_COUNT`) and load ZERO inverted indexes. Pre-fix it takes
//!   `INDEX_COUNT` and loads every segment's inverted index.
//! Test 2 (no-regression): a filtered `COUNT(*)` on an inverted-indexed column
//!   with NO star-tree config (not star-tree-servable) must STILL take the
//!   `INDEX_COUNT` fast-path and return the correct count — proving the gate did
//!   not break the genuine inverted-only fast-path.

use std::path::Path;
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::Int64Array;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::*;
use tempfile::TempDir;

use rust_olap::catalog::Catalog;
use rust_olap::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use rust_olap::query_exec::{QUERY_STATS, QueryStats, SegmentQueryPlanner};
use rust_olap::schema_provider::OlapSchema;
use rust_olap::segment::{build_star_tree_for_segment, write_segment};
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};

/// Budget large enough that nothing is evicted within a single query.
const CACHE_BUDGET: usize = 64 * 1024 * 1024;

/// Two segments. Each contains every (country, device) combination used by the
/// tests so an equality predicate on either column is never stats-pruned (each
/// segment's per-column min/max brackets the queried value) and therefore
/// actually reaches the inverted-index / star-tree stage.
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
/// dimensions. `COUNT(*)` as a configured metric is what makes a filtered
/// `COUNT(*)` star-tree-servable.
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
/// `miss_count()` on the exact instances the live execution path consults.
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

/// Result of executing a query through the live SegmentQuery path: the captured
/// `QueryStats` (for the executed path label) and the single-row COUNT value.
struct ExecOutcome {
    stats: QueryStats,
    count: i64,
}

impl Harness {
    /// Build a two-segment table `t` with an inverted index on `inverted_cols`.
    /// When `split_dims` is `Some`, a star-tree with that split order (covering
    /// `COUNT(*)`) is built and registered; when `None`, no star-tree config is
    /// registered (so a filtered `COUNT(*)` is NOT star-tree-servable).
    async fn build(inverted_cols: &[&str], split_dims: Option<&[&str]>) -> Self {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csv");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let inverted_cols: Vec<String> = inverted_cols.iter().map(|s| (*s).to_owned()).collect();
        let config = split_dims.map(star_tree_config);

        let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

        let mut seg_dirs = Vec::new();
        for (i, csv) in [SEG1_CSV, SEG2_CSV].iter().enumerate() {
            let csv_path = csv_dir.join(format!("seg{i}.csv"));
            std::fs::write(&csv_path, csv).expect("write csv");
            let (schema, meta) = write_segment(
                &csv_path,
                "t",
                &data_dir,
                None,
                Some(&inverted_cols),
                None,
                None,
                None,
                None,
            )
            .await
            .expect("write_segment should succeed");

            let seg_dir = data_dir.join("tables").join("t").join(&meta.id);
            assert!(
                seg_dir
                    .join(rust_olap::inverted_index::INVERTED_INDEX_FILENAME)
                    .exists(),
                "inverted index file should exist on disk for segment {i}"
            );

            let mut cat = catalog.write().expect("catalog lock");
            if cat.get_table("t").is_none() {
                cat.create_table("t", schema).expect("create table");
            }
            cat.add_segment("t", meta).expect("add segment");
            cat.save().expect("save catalog");
            drop(cat);

            seg_dirs.push(seg_dir);
        }

        {
            let mut cat = catalog.write().expect("catalog lock");
            cat.set_inverted_index_columns("t", inverted_cols)
                .expect("set inverted index columns");
            if let Some(config) = &config {
                cat.set_star_tree_config("t", config.clone())
                    .expect("set star-tree config");
            }
            cat.save().expect("save catalog");
        }

        if let Some(config) = &config {
            for seg_dir in &seg_dirs {
                build_star_tree_for_segment(seg_dir, config, None)
                    .await
                    .expect("build star-tree should succeed");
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

    /// EXECUTE `sql` through the live SegmentQuery path (not just planning) so
    /// the `SegmentQueryExec::execute` INDEX_COUNT gate under test actually
    /// runs, and capture the executed-path label from the task-local
    /// `QUERY_STATS` slot plus the single-row COUNT value.
    async fn execute(&self, sql: &str) -> ExecOutcome {
        let (stats, count) = QUERY_STATS
            .scope(rust_olap::query_exec::QueryStatsSlot::default(), async {
                let df = self
                    .ctx
                    .sql(sql)
                    .await
                    .unwrap_or_else(|e| panic!("SQL parse failed for: {sql}\nerror: {e}"));
                let batches = df
                    .collect()
                    .await
                    .unwrap_or_else(|e| panic!("collect failed for: {sql}\nerror: {e}"));
                let count = batches
                    .iter()
                    .find(|b| b.num_rows() > 0)
                    .map(|b| {
                        b.column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .expect("COUNT(*) result column should be Int64")
                            .value(0)
                    })
                    .unwrap_or(0);
                let stats =
                    QUERY_STATS.with(|slot| slot.snapshot().expect("query statistics lock"));
                (stats, count)
            })
            .await;

        let stats = stats.expect("QUERY_STATS should be populated for a SegmentQuery execution");
        ExecOutcome { stats, count }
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
    let segment_query_planner = SegmentQueryPlanner::new(
        Arc::clone(catalog),
        data_dir.to_path_buf(),
        Arc::clone(&caches.star_tree),
        Some(Arc::clone(&caches.inverted)),
        Some(Arc::clone(&caches.bloom)),
        Some(Arc::clone(&caches.range)),
    );
    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(segment_query_planner)],
    };
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_optimizer_rule(Arc::new(optimizer))
        .with_physical_optimizer_rule(Arc::new(rust_olap::topk_pushdown::TopKPushdown))
        .with_query_planner(Arc::new(query_planner))
        .build();
    let ctx = SessionContext::new_with_state(state);
    ctx.catalog("datafusion")
        .expect("default catalog")
        .register_schema("public", Arc::new(olap_schema))
        .expect("register schema");
    ctx
}

/// FIX: a bare filtered `COUNT(*)` whose equality column is an inverted-indexed
/// SPLIT DIMENSION (and `COUNT(*)` is a star-tree metric) must be served by the
/// star-tree fan-out — NOT the inverted INDEX_COUNT fast-path — and must load
/// ZERO inverted indexes.
///
/// `country` is BOTH the leading star-tree split dimension AND inverted-indexed.
/// `SELECT COUNT(*) FROM t WHERE country = 'US'` (no GROUP BY) is fully covered
/// by the star-tree: `country` is a split dimension and `COUNT(*)` is a metric,
/// so every segment is star-tree-servable. `US` is present in every segment, so
/// stats pruning never fires.
///
/// HOW THIS FAILS WITHOUT THE FIX: pre-fix, `SegmentQueryExec::execute` takes
/// the `is_filtered_count_star` INDEX_COUNT fast-path first, calling
/// `build_filter()` on every segment, which deserializes each segment's inverted
/// index from disk. So `path == "INDEX_COUNT"` and `inverted.miss_count() == 2`.
/// The fix gates that fast-path on star-tree serviceability, so the query falls
/// through to the star-tree fan-out. With both segments star-tree-servable the
/// fan-out has zero scan segments, so `execute()` labels the path `"STAR_TREE"`
/// (see the `scan_segments == 0` branch in `query_exec.rs`) and
/// `inverted.miss_count() == 0`. The assertion below checks `path != "INDEX_COUNT"`,
/// which holds for whichever non-inverted fan-out label is produced.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fix_startree_servable_filtered_count_uses_startree_not_inverted() {
    // `country` is split dimension 0 AND inverted-indexed; the table has a
    // star-tree covering COUNT(*). The only thing keeping the inverted load at
    // zero here is the executor's star-tree-serviceability gate.
    let h = Harness::build(&["country"], Some(&["country", "device"])).await;

    assert_eq!(
        h.caches.inverted.miss_count(),
        0,
        "no inverted load should have happened before any query"
    );

    let outcome = h
        .execute("SELECT COUNT(*) FROM t WHERE country = 'US'")
        .await;

    // PATH assertion (the load-bearing check per CLAUDE.md): the executed path
    // must NOT be the inverted INDEX_COUNT fast-path.
    assert_ne!(
        outcome.stats.path, "INDEX_COUNT",
        "FLA-119: a filtered COUNT(*) on a star-tree split dimension must be \
         served by the star-tree fan-out, NOT the inverted INDEX_COUNT \
         fast-path (got path {:?})",
        outcome.stats.path
    );

    // LOAD assertion: zero inverted indexes were deserialized. This is what
    // makes the test about the index path, not just the result — it fails
    // identically whether or not the count is correct, as long as the inverted
    // index was loaded.
    assert_eq!(
        h.caches.inverted.miss_count(),
        0,
        "FLA-119: executing a star-tree-servable filtered COUNT(*) must not \
         load any inverted index file — the star-tree answers the count from \
         the in-memory index (got {} loads, path {:?})",
        h.caches.inverted.miss_count(),
        outcome.stats.path
    );

    // RESULT assertion: country='US' appears once per segment → 2 rows total.
    assert_eq!(
        outcome.count, 2,
        "COUNT(*) WHERE country = 'US' must be 2 (one row per segment)"
    );

    // ABSENT-VALUE assertion: 'FR' sorts between 'DE' and 'US', so per-column
    // min/max stats never prune the segments — the query reaches the star-tree
    // fan-out (the same fall-through path), which correctly reports 0 matches.
    // This proves the gate's fall-through is correct for absent values, not just
    // present ones.
    let absent = h
        .execute("SELECT COUNT(*) FROM t WHERE country = 'FR'")
        .await;
    assert_ne!(
        absent.stats.path, "INDEX_COUNT",
        "FLA-119: an absent star-tree split-dimension value must also fall \
         through to the star-tree fan-out, NOT the inverted INDEX_COUNT \
         fast-path (got path {:?})",
        absent.stats.path
    );
    assert_eq!(
        absent.count, 0,
        "COUNT(*) WHERE country = 'FR' must be 0 (value absent from every segment)"
    );
}

/// NO-REGRESSION: a bare filtered `COUNT(*)` on an inverted-indexed column with
/// NO star-tree config is NOT star-tree-servable, so it must STILL take the
/// `INDEX_COUNT` fast-path and return the correct count. This proves the gate
/// only skips the inverted fast-path when the star-tree would serve the query —
/// genuine inverted-only tables keep their fast path.
///
/// `device` is inverted-indexed; the table has no star-tree config, so no
/// segment is star-tree-servable and the gate's `!star_tree_servable` condition
/// is true → the INDEX_COUNT fast-path engages.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_regression_nonservable_filtered_count_still_uses_index_count() {
    let h = Harness::build(&["device"], None).await;

    let outcome = h
        .execute("SELECT COUNT(*) FROM t WHERE device = 'mobile'")
        .await;

    // PATH assertion: with no star-tree to fall through to, the inverted
    // INDEX_COUNT fast-path must still engage.
    assert_eq!(
        outcome.stats.path, "INDEX_COUNT",
        "FLA-119 no-regression: a filtered COUNT(*) on an inverted-indexed \
         column with NO star-tree config must STILL take the INDEX_COUNT \
         fast-path (got path {:?}) — the gate must not over-broaden",
        outcome.stats.path
    );

    // The fast-path genuinely consulted the inverted index.
    assert!(
        h.caches.inverted.miss_count() > 0,
        "the INDEX_COUNT fast-path must load the inverted index for a \
         non-servable indexed predicate (got 0 loads)"
    );

    // RESULT assertion: device='mobile' appears once per segment → 2 rows total.
    assert_eq!(
        outcome.count, 2,
        "COUNT(*) WHERE device = 'mobile' must be 2 (one row per segment)"
    );
}
