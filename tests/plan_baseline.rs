//! Physical plan baseline snapshots (FLA-194, rescoped by FLA-201).
//!
//! Snapshots the physical plans for the query-path corpus that
//! `query_path_e2e.rs` does **not** exercise. Every statement that file
//! plans or executes through the shared harness records its own snapshot
//! from `tests/common/mod.rs` (FLA-201), named from the running test plus a
//! sequence number, so this file keeps only the cases with no
//! `query_path_e2e.rs` counterpart.
//!
//! The plans are planned through the shared test session builder
//! (`common::create_test_session`, mirroring `src/main.rs`'s inline builder
//! for the plan-shaping parts: `default_session_config` +
//! `information_schema`, `StarTreeOptimizer`, `TopKPushdown`,
//! `SegmentQueryPlanner`, `StarTreeQueryPlanner`, `OlapSchema`, and the
//! `DISTINCTCOUNTHLL` udaf) and rendered with
//! `displayable(plan).indent(true)` ([`common::render_plan`]).
//!
//! Run-specific text is normalised with the same insta filters the harness
//! recorder uses ([`common::plan_snapshot_settings`]): the local scan-lease
//! path of a Parquet file
//! (`{tmp}/data/.flaredb-scan-leases/{pid}_{uuid}/{generation}.parquet`)
//! becomes `<SCAN_FILE>`, because its `generation` basename is a hash over
//! source path + length + mtime + inode (`generation_identity` in
//! `src/file_lifetime.rs`) and changes on every run and machine. Stable text
//! stays visible: the S3-backed segment path
//! (`tables/{table}/{segment_id}/data.parquet`) is deterministic and
//! snapshots verbatim, so a pruning change that scans the wrong segment
//! shows up in the diff. Everything else in a plan — operator names,
//! ordering, partition counts, fetch/segment/aggregate values — is
//! snapshotted verbatim. Phase 1 deletion PRs of the reset must keep these
//! snapshots green: a changed plan fails `cargo test` with a diff naming the
//! affected case.
//!
//! # Scope
//!
//! Unmanaged cases plan through the plain `SessionContext`. Production's
//! HTTP, Flight SQL, and REPL entry points plan through `ManagedQuery::begin`
//! instead, and `src/query_exec.rs` takes a different planning branch there
//! (admitted catalog/bitmaps/segment cache; native views clear
//! `mutable_segments`/`table_providers` and inject `admitted_hot_batches`),
//! so the managed path needs its own cases. `ManagedQuery::begin` requires
//! the Linux-only `BoottimeClock` (`src/read_lifetime.rs`) — the same
//! pre-existing platform constraint behind the FLA-189 managed test failures
//! on macOS — so the managed cases are gated `#[cfg(target_os = "linux")]`
//! and their snapshots are generated and verified in the Linux CI container.

mod common;

use common::*;

use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

// ---------------------------------------------------------------------------
// Plan rendering + normalisation
// ---------------------------------------------------------------------------

/// Render the physical plan for `sql` without recording a harness snapshot:
/// this file owns the named snapshots for its cases.
async fn plan_text(h: &OptimizationTestHarness, sql: &str) -> String {
    let plan = h.plan_unrecorded(sql).await;
    render_plan(plan.as_ref())
}

/// Plan + filter + snapshot one case under `name`.
async fn snap(h: &OptimizationTestHarness, name: &str, sql: &str) {
    let text = plan_text(h, sql).await;
    snapshot_plan(name, &text);
}

/// Assert the named file snapshot from *this* file, so insta keeps the
/// `plan_baseline__` prefix and `tests/snapshots/` location the FLA-194
/// snapshots already have. The filters are the harness recorder's own
/// ([`plan_snapshot_settings`]).
fn snapshot_plan(name: &str, text: &str) {
    plan_snapshot_settings().bind(|| insta::assert_snapshot!(name, text));
}

/// Guard for the baseline's core contract: the snapshot filters must erase
/// ONLY the run-specific lease path, never an operator name, ordering, or
/// fetch/segment/aggregate count — a snapshot that lost one of those could
/// not prove a plan change (FLA-194 done-when: "the snapshots must include
/// the star-tree / `SegmentQuery` / `TopK` operators by name"). Stable paths
/// and magnitudes (`bytes=`) stay visible, so a wrong-segment scan or a
/// hidden `batch_size=-1` cannot slip through.
///
/// The check runs the plan through the exact settings every plan snapshot
/// applies — [`plan_snapshot_settings`], the one `Settings` builder the
/// harness recorder and this file share (FLA-201) — bound
/// around an inline snapshot (FLA-194 round-2 finding 5: no direct
/// `regex` dev-dependency; round-3 finding 4: the guard cannot drift from
/// `snap`) — so the inline value IS the filtered plan: the lease path must
/// be gone, every operator, ordering, and count must survive verbatim, and
/// the stable S3-backed path must keep its segment identity.
#[test]
fn snapshot_filters_preserve_operators_and_fetch_values() {
    let plan = "CooperativeExec\n\
  SegmentQueryExec: segments=2, group_by=[country], aggregates=1\n\
    SortPreservingMergeExec: [value@1 ASC NULLS LAST], fetch=3\n\
      LeaseExec: files=2\n\
        SortExec: TopK(fetch=3), expr=[value@1 ASC NULLS LAST], preserve_partitioning=[true]\n\
          DataSourceExec: file_groups={2 groups: [[/tmp/x/data/.flaredb-scan-leases/97468_5dbf094e-7f0f-4168-8b06-7300f22b6691/8048da2928066647bfc3848617cee5074208ae8afcd0ae66eb4c14798805128d.parquet], [tables/s3_events/s3_events__p0__o0/data.parquet]]}, \
projection=[name, value], file_type=parquet, predicate=DynamicFilter [ empty ], \
sort_order_for_reorder=[value@1 ASC NULLS LAST], dynamic_rg_pruning=eligible, bytes=4096";

    plan_snapshot_settings().bind(|| {
        // The `plan` literal's `\`-continuations leave every operator at
        // column 0, exactly like the inline value insta dedents here.
        insta::assert_snapshot!(plan, @r"
        CooperativeExec
        SegmentQueryExec: segments=2, group_by=[country], aggregates=1
        SortPreservingMergeExec: [value@1 ASC NULLS LAST], fetch=3
        LeaseExec: files=2
        SortExec: TopK(fetch=3), expr=[value@1 ASC NULLS LAST], preserve_partitioning=[true]
        DataSourceExec: file_groups={2 groups: [[<SCAN_FILE>], [tables/s3_events/s3_events__p0__o0/data.parquet]]}, projection=[name, value], file_type=parquet, predicate=DynamicFilter [ empty ], sort_order_for_reorder=[value@1 ASC NULLS LAST], dynamic_rg_pruning=eligible, bytes=4096
        ");
    });
}

// ---------------------------------------------------------------------------
// Corpus: non-aggregate SELECT * on the inverted and range indexes
// ---------------------------------------------------------------------------

/// Design line: "SELECT * with an equality filter on an inverted-indexed
/// column" — the non-aggregate counterpart to the COUNT(*) cases above.
#[tokio::test]
async fn inverted_equality_select_star_plan() {
    let h = build_inverted_index_harness().await;
    snap(
        &h,
        "inverted_equality_select_star",
        "SELECT * FROM inv WHERE tenant_id = 'acme'",
    )
    .await;
}

/// Design line: "a range filter on a range-indexed column" — the
/// non-aggregate counterpart to the COUNT(*) cases above.
#[tokio::test]
async fn range_index_filtered_select_star_plan() {
    let h = build_range_index_harness().await;
    snap(
        &h,
        "range_index_filtered_select_star",
        "SELECT * FROM ri WHERE value >= 300",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Corpus: TopK pushdown (ORDER BY ... LIMIT) — the rule whose removal must
// fail the baseline with a readable diff.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn topk_pushdown_plans() {
    let h = build_topk_harness().await;

    // Design line: ORDER BY ... LIMIT "with and without a filter" — the
    // filtered variants keep the same TopK shape plus a scan predicate.
    snap(
        &h,
        "topk_order_by_asc_limit_with_filter",
        "SELECT name, value FROM topk WHERE value > 50 ORDER BY value ASC LIMIT 3",
    )
    .await;
    snap(
        &h,
        "topk_order_by_desc_limit_with_filter",
        "SELECT name, value FROM topk WHERE value > 50 ORDER BY value DESC LIMIT 3",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Corpus: FLA-106 boundary elision — the one COUNT(*) clause no
// `query_path_e2e.rs` statement reaches
// (`fla106_assert_exact` runs its COUNT/SUM pairs there).
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fla106_count_bound_after_all_maxima_still_pruned_plan() {
    let h = build_fla106_harness().await;
    snap(
        &h,
        "fla106_count_bound_after_all_maxima_still_pruned",
        "SELECT COUNT(*) FROM events WHERE event_time >= '2026-06-04 07:08:09'",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Corpus: FLA-189 hour-bucketed frozen fixture (unmanaged variants; see the
// module doc for why managed admission is out of scope on macOS).
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fla189_count_order_limit_plans() {
    const FLA189_COUNT_SQL: &str = "SELECT event_hour AS time_bucket,event_type,COUNT(*) AS value FROM events WHERE event_hour >= '2026-10-29 13' GROUP BY time_bucket,event_type ORDER BY time_bucket ASC,event_type ASC LIMIT 480";

    let h = fla189_harness(FLA189_HOT, false, false).await;
    // The grouped-publication plan and the subquery-alias plan are admitted
    // by bespoke `query_path_e2e.rs` tests (guarded there under those test
    // names); these are the unmanaged plans of the same statements.
    snap(&h, "fla189_count_star_all", "SELECT COUNT(*) FROM events").await;
    snap(
        &h,
        "fla189_count_star_range",
        "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-29 13'",
    )
    .await;
    snap(
        &h,
        "fla189_count_star_range_next_hour",
        "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-29 14'",
    )
    .await;
    snap(
        &h,
        "fla189_count_star_grouped_publication",
        "SELECT event_type,COUNT(*) FROM events GROUP BY event_type ORDER BY event_type",
    )
    .await;
    snap(
        &h,
        "fla189_count_star_subquery_aliases",
        "SELECT (SELECT COUNT(*) FROM events a WHERE a.event_hour >= '2026-10-29 13') AS a,(SELECT COUNT(*) FROM events b WHERE b.event_hour >= '2026-10-29 13') AS b",
    )
    .await;
    snap(
        &h,
        "fla189_count_star_grouped_range",
        "SELECT event_type,COUNT(*) FROM events WHERE event_hour >= '2026-10-29 13' GROUP BY event_type ORDER BY event_type",
    )
    .await;
}

#[tokio::test]
async fn fla189_mixed_index_aggregates_and_hll_plans() {
    // Unmanaged variant of fla189_managed_mixed_index_aggregates_and_hll:
    // same fixture (partial index on the second segment), same SQL.
    let h = fla189_harness(FLA189_HOT, false, true).await;
    snap(
        &h,
        "fla189_mixed_index_aggregates",
        "SELECT SUM(duration_ms),MIN(duration_ms),MAX(duration_ms),COUNT(*) FROM events WHERE event_hour >= '2026-10-29 13'",
    )
    .await;
    snap(
        &h,
        "fla189_mixed_hll",
        "SELECT DISTINCTCOUNTHLL(session) FROM events WHERE event_hour >= '2026-10-29 13'",
    )
    .await;
}

/// The derived `event_hour` dimension over the FLA-93 fixture WITH a mutable
/// segment, planned unmanaged. `query_path_e2e.rs` plans the same fixture's
/// two statements through its harness, but that harness is *managed*, so the
/// unmanaged plans of these statements have no counterpart there.
#[tokio::test]
async fn fla189_derived_hour_plans() {
    let h = build_fla93_mutable_harness(false).await;
    snap(
        &h,
        "fla189_derived_hour_index_and_hot_full_schema",
        "SELECT event_hour AS time_bucket,event_type,COUNT(*) AS value FROM events WHERE event_hour >= '2026-06-10 07' GROUP BY time_bucket,event_type ORDER BY time_bucket ASC,event_type ASC LIMIT 480",
    )
    .await;
    snap(
        &h,
        "fla189_derived_hour_count",
        "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-06-10 07'",
    )
    .await;
}

/// The upsert table with a NULL-able metric: COUNT(duration_ms) must skip
/// NULLs through the upsert/mutable union. `query_path_e2e.rs` guards the
/// managed admission and the pre-invalidation bound plan of its
/// `country = 'US'` statement; this is the unmanaged plan of the
/// `page_url IN ('/a','/b')` statement it also executes.
#[tokio::test]
async fn upsert_nullable_count_plan() {
    let h = build_upsert_nullable_harness(false).await;
    snap(
        &h,
        "fla189_nullable_count_and_mutable_invalidation",
        "SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM t WHERE page_url IN ('/a','/b')",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Corpus: FLA-191 legacy native COUNT scan fallback (unmanaged variant)
// ---------------------------------------------------------------------------

/// A legacy cube index cannot certify MIN semantics, so the native planner
/// must fall back to the raw reader. `query_path_e2e.rs` guards the managed
/// variant; this is the unmanaged plan of the same statement.
#[tokio::test]
async fn fla191_cube_min_diagnostic_plan() {
    let h = build_fla191_cube_min_harness(false).await;
    install_legacy_cube_index(&h);
    snap(
        &h,
        "fla191_cube_min_diagnostic_uses_raw_path",
        "SELECT MIN(duration_ms) FROM t WHERE country = 'US'",
    )
    .await;
}

/// The in-memory nullable-batch oracle of
/// `fla191_corrected_count_nullable_types_all_null_and_roundtrip`. That test
/// registers its own batch shape, so this statement's plan over the
/// FLA-191 grouped batch has no counterpart in `query_path_e2e.rs`.
#[tokio::test]
async fn fla191_in_memory_null_aware_counts_plan() {
    use datafusion::arrow::array::{Int64Array, StringArray};
    let h = build_indexed_harness().await;
    let source = fla191_raw_batch();
    let schema = source.schema();
    let grouped = datafusion::arrow::record_batch::RecordBatch::try_new(
        schema,
        vec![
            std::sync::Arc::new(StringArray::from(vec!["US", "US", "DE", "DE", "JP"])),
            std::sync::Arc::new(StringArray::from(vec![
                "mobile", "mobile", "mobile", "mobile", "desktop",
            ])),
            std::sync::Arc::new(StringArray::from(vec!["Chrome"; 5])),
            std::sync::Arc::new(StringArray::from(vec!["/a", "/b", "/a", "/b", "/excluded"])),
            std::sync::Arc::new(Int64Array::from(vec![Some(10), None, None, None, Some(99)])),
            std::sync::Arc::new(StringArray::from(vec![
                Some("a"),
                None,
                Some("b"),
                None,
                Some("x"),
            ])),
        ],
    )
    .unwrap();
    h.ctx.register_batch("raw", grouped).unwrap();
    snap(
        &h,
        "fla191_in_memory_null_aware_counts",
        "SELECT country,COUNT(duration_ms),COUNT(session),COUNT(*) FROM raw WHERE device = 'mobile' GROUP BY country ORDER BY country",
    )
    .await;
}

// ---------------------------------------------------------------------------
// S3-backed segments (in-memory object store — FLA-194 design line)
// ---------------------------------------------------------------------------

fn s3_events_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["country".into()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "*".into(),
                functions: vec![AggregationFunction::Count],
            },
            MetricAggregation {
                column: "amount".into(),
                functions: vec![AggregationFunction::Sum],
            },
        ],
        max_leaf_records: 1,
    }
}

/// S3-backed harness: one segment flushed through the production M2 path —
/// Parquet straight to the in-memory object store (no local `data.parquet`),
/// star-tree index built locally — served through a session with the S3 store
/// registered (`main.rs` wiring when S3 is configured).
///
/// Each test passes its OWN bucket: the in-memory object store is
/// process-wide, so two harnesses sharing a bucket would PUT the same object
/// key in parallel (FLA-194 finding 6).
async fn s3_harness(bucket: &str) -> OptimizationTestHarness {
    build_s3_plan_harness(
        bucket,
        "s3_events",
        s3_events_schema(),
        vec![s3_events_batch(0, 2_000)],
        Some(s3_events_star_tree_config()),
    )
    .await
}

/// Star-tree aggregates over S3-backed segments: COUNT(*) and SUM must both
/// plan through the star-tree index (`SegmentQuery` path) with their data read
/// from the in-memory S3 store.
#[tokio::test]
async fn s3_star_tree_aggregates_use_index() {
    let h = s3_harness("fla194-plan-baseline-aggregates").await;
    snap(
        &h,
        "s3_star_tree_count_group_by_country",
        "SELECT country, COUNT(*) AS cnt FROM s3_events GROUP BY country",
    )
    .await;
    snap(
        &h,
        "s3_star_tree_sum_group_by_country",
        "SELECT country, SUM(amount) AS total FROM s3_events GROUP BY country",
    )
    .await;
}

/// Filtered scans over S3-backed segments: a range predicate on the metric
/// column and an equality predicate on the dimension.
#[tokio::test]
async fn s3_filtered_scans() {
    let h = s3_harness("fla194-plan-baseline-filtered-scans").await;
    snap(
        &h,
        "s3_filtered_scan_range_on_metric",
        "SELECT event_id, amount FROM s3_events WHERE amount > 25",
    )
    .await;
    snap(
        &h,
        "s3_filtered_scan_equality_on_dimension",
        "SELECT event_id FROM s3_events WHERE country = 'DE'",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Managed-path corpus — the plan production's HTTP, Flight SQL, and REPL
// entry points produce through `ManagedQuery::begin` (FLA-194 finding 2).
//
// `ManagedQuery::begin` requires the Linux-only `BoottimeClock`, so these
// cases are gated `#[cfg(target_os = "linux")]` — the same pre-existing
// platform constraint behind the FLA-189 managed test failures on macOS.
// Their snapshots are generated and verified in the Linux CI container.
//
// The managed planning branch differs from the unmanaged one (`src/query_exec.rs`
// takes an admitted-catalog/bitmaps/segment-cache path; native views clear
// `mutable_segments`/`table_providers` and inject `admitted_hot_batches`), so
// the unmanaged snapshots above do NOT cover it.
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
mod managed_path_plans {
    use super::*;

    /// The only managed case with no `query_path_e2e.rs` counterpart: an
    /// admitted `COUNT(*)` whose lower bound excludes the last hot hour, so
    /// the admission carries all three segments but the query prunes the
    /// hot tier's row set. Every other managed statement qpe plans is
    /// already guarded there by a harness or `record_plan` snapshot of the
    /// same admission (see the FLA-201 mapping in the PR).
    #[tokio::test]
    async fn managed_count_star_range_next_hour_plan() {
        let h = fla189_harness(FLA189_HOT, true, false).await;
        snap(
            &h,
            "managed_count_star_range_next_hour",
            "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-29 14'",
        )
        .await;
    }
}
