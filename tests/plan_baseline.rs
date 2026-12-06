//! Physical plan baseline snapshots (FLA-194).
//!
//! Snapshots the physical plans for the query-path corpus — every SQL
//! statement `query_path_e2e.rs` asserts on, plus the ORDER BY … LIMIT,
//! inverted-index equality, range-index, and S3-backed-segment cases the
//! back-to-basics reset design calls out — planned through the shared test
//! session builder
//! ([`common::create_test_session`], mirroring `src/main.rs`'s inline
//! builder: `default_session_config` + `information_schema`,
//! `StarTreeOptimizer`, `TopKPushdown`, `SegmentQueryPlanner`,
//! `StarTreeQueryPlanner`, `OlapSchema`, and the `DISTINCTCOUNTHLL` udaf)
//! and rendered with `displayable(plan).indent(true)`.
//!
//! Run-specific text is normalised with insta's own snapshot filters: the
//! local scan-lease path of a Parquet file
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
//!
//! Every SQL statement `query_path_e2e.rs` asserts on is a named case here,
//! including the statements it executes only to check *result values*: a
//! result-only statement still constrains the plan that produces it, and a
//! Phase 1 deletion that changed that plan must fail this suite.

mod common;

use common::*;

use std::fmt::Write as _;

use datafusion::physical_plan::displayable;
use rust_olap::ingestion::transform::{TransformConfig, TransformExpression, TransformFunction};
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

// ---------------------------------------------------------------------------
// Plan rendering + normalisation
// ---------------------------------------------------------------------------

/// Render the physical plan for `sql` on the harness session (through
/// `ManagedQuery` admission when the harness is managed — see
/// [`OptimizationTestHarness::physical_plan`]).
async fn plan_text(h: &OptimizationTestHarness, sql: &str) -> String {
    let plan = h.physical_plan(sql).await;
    displayable(plan.as_ref()).indent(true).to_string()
}

/// The only run-specific text a rendered plan can contain: the local
/// scan-lease path of a Parquet file
/// (`{tmp}/data/.flaredb-scan-leases/{pid}_{uuid}/{generation}.parquet`).
/// The `{generation}` basename is a hash over source path + length + mtime +
/// inode (`generation_identity` in `src/file_lifetime.rs`), so it changes on
/// every run and machine — the whole lease path token becomes a placeholder.
/// Stable basenames stay visible; the S3-backed segment path
/// (`tables/{table}/{segment_id}/data.parquet`) is deterministic and passes
/// through untouched, so a pruning change that scans the wrong segment shows
/// up in the diff.
const SCAN_LEASE_PATH_FILTER: &str = r"[^\s\[\],]*\.flaredb-scan-leases/[^\s\[\],]*\.parquet";
const SCAN_LEASE_PLACEHOLDER: &str = "<SCAN_FILE>";

/// Plan + filter + snapshot one corpus case under `name`.
async fn snap(h: &OptimizationTestHarness, name: &str, sql: &str) {
    let text = plan_text(h, sql).await;
    snap_text(name, &text);
}

/// The insta settings every baseline snapshot runs under — the single
/// scan-lease filter. `snap_text` and the guard test share this one
/// builder, so the guard checks exactly what `snap` applies (FLA-194
/// round-3 finding 4).
fn snapshot_settings() -> insta::Settings {
    let mut settings = insta::Settings::clone_current();
    settings.add_filter(SCAN_LEASE_PATH_FILTER, SCAN_LEASE_PLACEHOLDER);
    settings
}

/// Filter + snapshot raw plan text under `name` with the same filters `snap`
/// installs. Shared with the EXPLAIN-output case, which snapshots executed
/// plan text instead of a `create_physical_plan` result.
fn snap_text(name: &str, text: &str) {
    snapshot_settings().bind(|| insta::assert_snapshot!(name, text));
}

/// Guard for the baseline's core contract: the snapshot filters must erase
/// ONLY the run-specific lease path, never an operator name, ordering, or
/// fetch/segment/aggregate count — a snapshot that lost one of those could
/// not prove a plan change (FLA-194 done-when: "the snapshots must include
/// the star-tree / `SegmentQuery` / `TopK` operators by name"). Stable paths
/// and magnitudes (`bytes=`) stay visible, so a wrong-segment scan or a
/// hidden `batch_size=-1` cannot slip through.
///
/// The check runs the plan through the exact settings `snap` applies —
/// `snapshot_settings()`, the one `Settings` builder both share, bound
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

    snapshot_settings().bind(|| {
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
// Corpus: indexed clickstream (query_path_e2e contract fixture)
// ---------------------------------------------------------------------------

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the clickstream corpus is one coherent case group; splitting would scatter 33 named snapshots across functions"
)]
async fn clickstream_indexed_plans() {
    let h = build_indexed_harness().await;
    snap(
        &h,
        "group_by_first_dimension",
        "SELECT country, SUM(duration_ms) FROM t GROUP BY country",
    )
    .await;
    snap(
        &h,
        "group_by_second_dimension",
        "SELECT device, SUM(duration_ms) FROM t GROUP BY device",
    )
    .await;
    snap(&h, "total_sum", "SELECT SUM(duration_ms) FROM t").await;
    snap(&h, "count_star", "SELECT COUNT(*) FROM t").await;
    snap(
        &h,
        "filtered_total",
        "SELECT SUM(duration_ms) FROM t WHERE country = 'US'",
    )
    .await;
    snap(
        &h,
        "filtered_group_by_deeper_dimension",
        "SELECT device, SUM(duration_ms) FROM t WHERE country = 'US' GROUP BY device",
    )
    .await;
    snap(
        &h,
        "filtered_group_by_third_dimension",
        "SELECT browser, COUNT(*) FROM t WHERE device = 'mobile' GROUP BY browser",
    )
    .await;
    snap(
        &h,
        "multi_level_group_by",
        "SELECT country, device, SUM(duration_ms) FROM t GROUP BY country, device",
    )
    .await;
    snap(
        &h,
        "min_max_functions",
        "SELECT MIN(duration_ms), MAX(duration_ms) FROM t",
    )
    .await;
    snap(&h, "select_star_limit", "SELECT * FROM t LIMIT 5").await;
    snap(&h, "avg_not_configured", "SELECT AVG(duration_ms) FROM t").await;
    snap(
        &h,
        "group_by_non_dimension",
        "SELECT page_url, COUNT(*) FROM t GROUP BY page_url",
    )
    .await;
    snap(
        &h,
        "where_on_non_dimension",
        "SELECT SUM(duration_ms) FROM t WHERE page_url = '/home'",
    )
    .await;
    snap(
        &h,
        "or_predicate",
        "SELECT SUM(duration_ms) FROM t WHERE country = 'US' OR country = 'DE'",
    )
    .await;
    snap(
        &h,
        "range_predicate_on_metric_column",
        "SELECT SUM(duration_ms) FROM t WHERE duration_ms > 100",
    )
    .await;
    snap(
        &h,
        "dimension_range_predicate",
        "SELECT SUM(duration_ms) FROM t WHERE country >= 'JP'",
    )
    .await;
    snap(
        &h,
        "range_predicate_both_bounds",
        "SELECT country, SUM(duration_ms) FROM t WHERE country >= 'DE' AND country <= 'JP' GROUP BY country",
    )
    .await;
    snap(
        &h,
        "range_with_equality_predicate",
        "SELECT SUM(duration_ms) FROM t WHERE country >= 'JP' AND device = 'mobile'",
    )
    .await;
    snap(
        &h,
        "range_on_non_dimension_column",
        "SELECT SUM(duration_ms) FROM t WHERE page_url >= '/home'",
    )
    .await;
    snap(
        &h,
        "mixed_dimension_and_non_dimension_range",
        "SELECT SUM(duration_ms) FROM t WHERE country >= 'JP' AND duration_ms > 100",
    )
    .await;
    snap(
        &h,
        "mixed_agg_one_uncovered",
        "SELECT SUM(duration_ms), AVG(duration_ms) FROM t",
    )
    .await;
    snap(
        &h,
        "non_aggregate_order_by",
        "SELECT country, duration_ms FROM t ORDER BY duration_ms",
    )
    .await;
    snap(
        &h,
        "multiple_predicates",
        "SELECT SUM(duration_ms) FROM t WHERE country = 'US' AND device = 'mobile'",
    )
    .await;
    snap(
        &h,
        "predicate_with_group_by",
        "SELECT browser, SUM(duration_ms) FROM t WHERE country = 'US' AND device = 'mobile' GROUP BY browser",
    )
    .await;
    snap(
        &h,
        "multiple_agg_functions",
        "SELECT SUM(duration_ms), COUNT(*), MIN(duration_ms), MAX(duration_ms) FROM t",
    )
    .await;
    snap(
        &h,
        "grouped_with_multiple_aggs",
        "SELECT country, SUM(duration_ms), COUNT(*) FROM t GROUP BY country",
    )
    .await;
    snap(
        &h,
        "not_eq_on_dimension",
        "SELECT device, SUM(duration_ms) FROM t WHERE device != '' GROUP BY device",
    )
    .await;
    snap(
        &h,
        "not_eq_filter_only",
        "SELECT SUM(duration_ms) FROM t WHERE country != 'BR'",
    )
    .await;
    snap(
        &h,
        "not_eq_with_equality",
        "SELECT SUM(duration_ms) FROM t WHERE country = 'US' AND device != 'tablet'",
    )
    .await;
    snap(
        &h,
        "not_eq_on_non_dimension",
        "SELECT SUM(duration_ms) FROM t WHERE page_url != '/home'",
    )
    .await;
    snap(
        &h,
        "not_in_on_dimension",
        "SELECT SUM(duration_ms) FROM t WHERE country NOT IN ('BR', 'JP')",
    )
    .await;
    snap(
        &h,
        "not_eq_with_range_predicate",
        "SELECT SUM(duration_ms) FROM t WHERE country >= 'DE' AND device != 'tablet'",
    )
    .await;
    // qpe: metadata_count_star_with_group_by_is_not_metadata — a grouped
    // COUNT(*) is NOT the metadata-only path.
    snap(
        &h,
        "metadata_count_star_with_group_by_is_not_metadata",
        "SELECT COUNT(*) FROM t GROUP BY country",
    )
    .await;
    // qpe: metadata_count_star_result_matches_star_tree_path — the grouped
    // count whose per-group sums are compared against the metadata count.
    snap(
        &h,
        "metadata_count_star_result_matches_star_tree_path",
        "SELECT country, COUNT(*) FROM t GROUP BY country",
    )
    .await;
}

#[tokio::test]
async fn clickstream_partial_index_plans() {
    let h = OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .extra_segment(CLICKSTREAM_BATCH2)
        .star_tree_config(clickstream_star_tree_config())
        .skip_index_on_second_segment()
        .build()
        .await;
    snap(
        &h,
        "partial_index_one_of_two_segments",
        "SELECT country, SUM(duration_ms) FROM t GROUP BY country",
    )
    .await;
}

#[tokio::test]
async fn clickstream_no_config_plans() {
    let h = OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .build()
        .await;
    snap(
        &h,
        "no_config_optimizer_does_not_match",
        "SELECT country, SUM(duration_ms) FROM t GROUP BY country",
    )
    .await;
}

#[tokio::test]
async fn clickstream_missing_index_file_plans() {
    let h = OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .star_tree_config(clickstream_star_tree_config())
        .build()
        .await;
    // Mirror config_without_index_file_optimizer_matches_segments_scan:
    // delete the star-tree index files so every segment scans.
    delete_star_tree_indexes(&h, "t");
    snap(
        &h,
        "config_without_index_file_optimizer_matches_segments_scan",
        "SELECT country, SUM(duration_ms) FROM t GROUP BY country",
    )
    .await;
}

#[tokio::test]
async fn clickstream_metadata_multi_segment_plans() {
    let h = OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .extra_segment(CLICKSTREAM_BATCH2)
        .star_tree_config(clickstream_star_tree_config())
        .build()
        .await;
    snap(&h, "count_star_multi_segment", "SELECT COUNT(*) FROM t").await;
}

#[tokio::test]
async fn clickstream_star_servable_inverted_plans() {
    // country is BOTH a star-tree split dimension AND inverted-indexed;
    // COUNT(*) is a configured metric, so the query is star-tree-servable.
    let h = OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .inverted_index_columns(vec!["country".to_owned()])
        .star_tree_config(clickstream_star_tree_config())
        .build()
        .await;
    snap(
        &h,
        "star_servable_filtered_count",
        "SELECT COUNT(*) FROM t WHERE country = 'US'",
    )
    .await;
}

#[tokio::test]
async fn fla119_can_prune_non_inverted_plans() {
    // Predicate on `device` (a dimension with NO inverted index) must still
    // take the SegmentQuery path with zero inverted-index loads.
    let h = OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .star_tree_config(clickstream_star_tree_config())
        .inverted_index_columns(vec!["country".to_owned()])
        .extra_segment(CLICKSTREAM_BATCH2)
        .build()
        .await;
    snap(
        &h,
        "device_predicate_non_inverted",
        "SELECT browser, SUM(duration_ms) FROM t WHERE device = 'mobile' GROUP BY browser",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Corpus: events transform fixtures (DATE_FROM_TIMESTAMP / HourFromTimestamp /
// DateFormat expressions)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn events_transform_plans() {
    let h = build_events_harness().await;
    snap(
        &h,
        "timestamp_range_translated_to_dimension",
        "SELECT event_date, SUM(duration_ms) FROM events WHERE event_time >= '2026-05-26 00:00:00' GROUP BY event_date",
    )
    .await;
    snap(
        &h,
        "timestamp_range_with_equality",
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-05-26 00:00:00' AND event_type = 'click'",
    )
    .await;
    snap(
        &h,
        "timestamp_range_upper_bound_translated",
        "SELECT event_date, COUNT(*) FROM events WHERE event_time < '2026-05-28 00:00:00' GROUP BY event_date",
    )
    .await;
    snap(
        &h,
        "timestamp_range_both_bounds_translated",
        "SELECT event_date, SUM(duration_ms) FROM events WHERE event_time >= '2026-05-25 00:00:00' AND event_time < '2026-05-28 00:00:00' GROUP BY event_date",
    )
    .await;
    snap(
        &h,
        "no_transform_for_column_bails_to_parquet",
        "SELECT SUM(duration_ms) FROM events WHERE user_id >= '2'",
    )
    .await;
    snap(
        &h,
        "translated_range_without_group_by_match_still_uses_index",
        "SELECT event_type, COUNT(*) FROM events WHERE event_time >= '2026-05-26 00:00:00' GROUP BY event_type",
    )
    .await;
}

#[tokio::test]
async fn hour_transform_plans() {
    // Mirrors hour_from_timestamp_range_translated_to_dimension_uses_index:
    // HourFromTimestamp transform over EVENTS_CSV.
    let h = OptimizationTestHarness::builder()
        .table("events", EVENTS_CSV)
        .transform_configs(vec![TransformConfig::legacy(
            "event_time",
            "event_hour",
            TransformFunction::HourFromTimestamp,
        )])
        .star_tree_config(StarTreeConfig {
            dimensions_split_order: vec!["event_hour".to_owned(), "event_type".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "duration_ms".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 2,
        })
        .build()
        .await;
    snap(
        &h,
        "hour_from_timestamp_range_translated_to_dimension",
        "SELECT event_hour, SUM(duration_ms) FROM events WHERE event_time >= '2026-05-26 00:00:00' GROUP BY event_hour",
    )
    .await;
}

#[tokio::test]
async fn expression_date_format_plans() {
    // Mirrors expression_date_format_range_translated_to_dimension_uses_index:
    // DateFormat transform expression over EVENTS_CSV.
    let h = OptimizationTestHarness::builder()
        .table("events", EVENTS_CSV)
        .transform_configs(vec![TransformConfig {
            derived_column: "event_date".to_owned(),
            expression: TransformExpression::DateFormat {
                column: "event_time".to_owned(),
                pattern: "%Y-%m-%d".to_owned(),
            },
        }])
        .star_tree_config(StarTreeConfig {
            dimensions_split_order: vec!["event_date".to_owned(), "event_type".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "duration_ms".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 2,
        })
        .build()
        .await;
    snap(
        &h,
        "expression_date_format_range_translated_to_dimension",
        "SELECT event_date, SUM(duration_ms) FROM events WHERE event_time >= '2026-05-26 00:00:00' GROUP BY event_date",
    )
    .await;
}

#[tokio::test]
async fn hll_grouped_deeper_dim_plans() {
    // Mirrors hll_grouped_deeper_dim_matches_exact_distinct_e2e: generated
    // tenant/date/hour/country fixture, DEEPER dimension grouped while an
    // earlier level is starred.
    let mut csv = String::from("tenant,event_time,country,session_id,duration_ms\n");
    let dates = ["2026-05-26", "2026-05-27"];
    let buckets: [(&str, &str, &[&str]); 4] = [
        ("10", "US", &["s_us_10_a", "s_us_10_b", "s_us_10_c"]),
        ("11", "US", &["s_us_11_a", "s_us_11_b", "s_us_11_c"]),
        ("10", "DE", &["s_de_10_a", "s_de_10_b"]),
        ("11", "DE", &["s_de_11_a", "s_de_11_b"]),
    ];
    for date in dates {
        for (hour, country, sessions) in buckets {
            for _ in 0..5 {
                for s in sessions {
                    writeln!(csv, "A,{date} {hour}:30:00,{country},{s},100")
                        .expect("writing to a String cannot fail");
                }
            }
        }
    }

    let h = OptimizationTestHarness::builder()
        .table("events", &csv)
        .transform_configs(vec![
            TransformConfig::legacy(
                "event_time",
                "event_date",
                TransformFunction::DateFromTimestamp,
            ),
            TransformConfig::legacy(
                "event_time",
                "event_hour",
                TransformFunction::HourFromTimestamp,
            ),
        ])
        .star_tree_config(StarTreeConfig {
            dimensions_split_order: vec![
                "tenant".to_owned(),
                "event_date".to_owned(),
                "event_hour".to_owned(),
                "country".to_owned(),
            ],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
                MetricAggregation {
                    column: "session_id".to_owned(),
                    functions: vec![AggregationFunction::DistinctCountHll],
                },
            ],
            max_leaf_records: 2,
        })
        .build()
        .await;
    h.ctx
        .register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());

    snap(
        &h,
        "hll_grouped_deeper_dim",
        "SELECT event_hour, DISTINCTCOUNTHLL(session_id) AS d FROM events WHERE tenant = 'A' AND country = 'US' GROUP BY event_hour",
    )
    .await;
    // qpe: the COUNT(DISTINCT) ground truth run over the same fixture — the
    // plan that produces the exact values the HLL estimate is compared to.
    snap(
        &h,
        "hll_grouped_deeper_dim_exact_count_distinct",
        "SELECT event_hour, COUNT(DISTINCT session_id) AS d FROM events WHERE tenant = 'A' AND country = 'US' GROUP BY event_hour",
    )
    .await;
}

#[tokio::test]
async fn hll_multi_segment_distinct_plans() {
    // Mirrors hll_multi_segment_distinct_not_rowcount: two segments, tenant=A,
    // high-cardinality `bucket`, repeated `session` — the plan that must
    // merge per-segment sketches instead of summing row counts.
    let mut csv1 = String::from("tenant,bucket,session\n");
    for i in 0..100 {
        writeln!(csv1, "A,b{i},s{}", i % 10).expect("writing to a String cannot fail");
    }
    let mut csv2 = String::from("tenant,bucket,session\n");
    for i in 100..200 {
        writeln!(csv2, "A,b{i},s{}", i % 10).expect("writing to a String cannot fail");
    }

    let h = OptimizationTestHarness::builder()
        .table("t", &csv1)
        .extra_segment(&csv2)
        .star_tree_config(StarTreeConfig {
            dimensions_split_order: vec!["tenant".to_owned(), "bucket".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "session".to_owned(),
                functions: vec![AggregationFunction::DistinctCountHll],
            }],
            max_leaf_records: 10,
        })
        .build()
        .await;
    h.ctx
        .register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());

    snap(
        &h,
        "hll_multi_segment_distinct_not_rowcount",
        "SELECT DISTINCTCOUNTHLL(session) AS d FROM t WHERE tenant = 'A'",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Corpus: inverted-index COUNT(*) fast path
// ---------------------------------------------------------------------------

#[tokio::test]
async fn inverted_count_star_plans() {
    let h = build_inverted_index_harness().await;
    snap(
        &h,
        "inverted_count_star_uses_index_path",
        "SELECT COUNT(*) FROM inv WHERE tenant_id = 'acme'",
    )
    .await;
    snap(
        &h,
        "inverted_count_star_different_value",
        "SELECT COUNT(*) FROM inv WHERE tenant_id = 'globex'",
    )
    .await;
    snap(
        &h,
        "inverted_count_star_uncovered_column_not_inverted_path",
        "SELECT COUNT(*) FROM inv WHERE event_type = 'click'",
    )
    .await;
    // qpe: inverted_count_star_absent_value_returns_zero.
    snap(
        &h,
        "inverted_count_star_absent_value_returns_zero",
        "SELECT COUNT(*) FROM inv WHERE tenant_id = 'beta'",
    )
    .await;
}

#[tokio::test]
async fn inverted_count_star_multi_segment_plans() {
    let h = OptimizationTestHarness::builder()
        .table("inv", INVERTED_CSV)
        .extra_segment(INVERTED_CSV2)
        .inverted_index_columns(vec!["tenant_id".to_owned()])
        .build()
        .await;
    snap(
        &h,
        "inverted_count_star_multi_segment",
        "SELECT COUNT(*) FROM inv WHERE tenant_id = 'acme'",
    )
    .await;
}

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

// ---------------------------------------------------------------------------
// Corpus: range-index COUNT(*) path
// ---------------------------------------------------------------------------

#[tokio::test]
async fn range_index_count_star_plans() {
    let h = build_range_index_harness().await;
    snap(
        &h,
        "range_index_count_star_with_range_filter",
        "SELECT COUNT(*) FROM ri WHERE value >= 300",
    )
    .await;
    snap(
        &h,
        "range_index_count_star_with_upper_bound",
        "SELECT COUNT(*) FROM ri WHERE value <= 200",
    )
    .await;
    snap(
        &h,
        "range_index_count_star_with_between",
        "SELECT COUNT(*) FROM ri WHERE value >= 200 AND value <= 400",
    )
    .await;
}

#[tokio::test]
async fn range_index_with_equality_filter_composes_both_indexes_plan() {
    let h = build_composite_index_harness().await;
    snap(
        &h,
        "range_index_with_equality_filter_composes_both_indexes",
        "SELECT COUNT(*) FROM ri WHERE tenant_id = 'acme' AND value >= 200",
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
    let h = OptimizationTestHarness::builder()
        .table("topk", TOPK_CSV_SEG1)
        .extra_segment(TOPK_CSV_SEG2)
        .build()
        .await;

    snap(
        &h,
        "topk_order_by_asc_limit",
        "SELECT name, value FROM topk ORDER BY value ASC LIMIT 3",
    )
    .await;
    snap(
        &h,
        "topk_order_by_desc_limit",
        "SELECT name, value FROM topk ORDER BY value DESC LIMIT 3",
    )
    .await;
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

/// The EXPLAIN case: `query_path_e2e` asserts on the EXPLAIN *output text*
/// (`SortPreservingMergeExec` present, `CoalescePartitionsExec` absent). The
/// physical plan of the EXPLAIN statement itself is just `ExplainExec`, so
/// snapshot the executed output text instead — filtered the same way.
#[tokio::test]
async fn topk_explain_output_plans() {
    let h = OptimizationTestHarness::builder()
        .table("topk", TOPK_CSV_SEG1)
        .extra_segment(TOPK_CSV_SEG2)
        .build()
        .await;

    let explain_sql = "EXPLAIN SELECT name, value FROM topk ORDER BY value ASC LIMIT 3";
    let batches = h.execute_sql(explain_sql).await;
    let explain_text: String = batches
        .iter()
        .flat_map(|b| {
            use datafusion::arrow::array::{Array, StringArray};
            let col = b
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("EXPLAIN plan column should be Utf8");
            (0..col.len()).map(move |i| col.value(i).to_owned())
        })
        .collect::<Vec<_>>()
        .join("\n");
    snap_text("topk_explain_order_by_asc_limit", &explain_text);
}

// ---------------------------------------------------------------------------
// Corpus: FLA-87 ungrouped range on transform column
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fla87_plans() {
    let h = build_fla87_harness().await;
    snap(
        &h,
        "fla87_ungrouped_range_on_transform_column_uses_star_tree",
        "SELECT SUM(value) FROM events WHERE event_time >= '2026-06-01 13:00:00'",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Corpus: FLA-90 scan fallback (star-tree index files deleted → scans)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fla90_scan_fallback_plans() {
    let h = build_fla90_scan_harness().await;
    snap(
        &h,
        "fla90_hll_scan_range_predicate",
        "SELECT DISTINCTCOUNTHLL(session_id) AS d FROM events WHERE event_time >= '2026-05-27 00:00:00'",
    )
    .await;
    snap(
        &h,
        "fla90_hll_scan_equality_predicate",
        "SELECT DISTINCTCOUNTHLL(session_id) AS d FROM events WHERE tenant = 'acme'",
    )
    .await;
    snap(
        &h,
        "fla90_hll_scan_zero_matching_rows",
        "SELECT DISTINCTCOUNTHLL(session_id) AS d FROM events WHERE event_time >= '2026-05-26 00:00:00' AND event_time < '2026-05-27 00:00:00'",
    )
    .await;
    snap(
        &h,
        "fla90_hll_scan_grouped_range_predicate",
        "SELECT event_type, DISTINCTCOUNTHLL(session_id) AS d, COUNT(*) AS c FROM events WHERE event_time >= '2026-05-27 00:00:00' GROUP BY event_type",
    )
    .await;
    // qpe: fla90_assert_hll_matches_exact runs the COUNT(DISTINCT) ground
    // truth over the same harness — snapshot both plans.
    snap(
        &h,
        "fla90_exact_count_distinct_range_predicate",
        "SELECT COUNT(DISTINCT session_id) AS d FROM events WHERE event_time >= '2026-05-27 00:00:00'",
    )
    .await;
    snap(
        &h,
        "fla90_exact_count_distinct_equality_predicate",
        "SELECT COUNT(DISTINCT session_id) AS d FROM events WHERE tenant = 'acme'",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Corpus: FLA-91 stats pruning paths (pruned vs. mutable-segment-kept)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fla91_pruned_path_plans() {
    // No mutable segment: every Parquet segment's stats fall below the
    // translated lower bound → all pruned, zero segments.
    let h = build_events_harness().await;
    snap(
        &h,
        "fla91_range_outside_all_immutable_segments_takes_pruned_path",
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2027-01-01 00:00:00'",
    )
    .await;

    // Post-flush state: registered mutable segment is empty.
    let h = build_fla91_events_harness("").await;
    snap(
        &h,
        "fla91_pruned_path_with_empty_live_mutable_segment",
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2027-01-01 00:00:00'",
    )
    .await;

    // Mutable segment holds buffered rows ALSO outside the Parquet stats
    // window; it must survive pruning.
    let h = build_fla91_events_harness(MUTABLE_ROWS_JUNE).await;
    snap(
        &h,
        "fla91_pruned_path_with_out_of_range_live_mutable_segment",
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2027-01-01 00:00:00'",
    )
    .await;
}

#[tokio::test]
async fn fla91_in_range_mutable_segment_is_not_pruned_plans() {
    // Over-pruning guard: the window covers the mutable segment's rows
    // (June 15); the mutable segment must survive pruning. Direct
    // query_path assertion in query_path_e2e — plan shape matters here.
    let h = build_fla91_events_harness(MUTABLE_ROWS_JUNE).await;
    snap(
        &h,
        "fla91_in_range_mutable_segment_is_not_pruned",
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-01 00:00:00'",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Corpus: FLA-93 aligned hour-granule windows
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fla93_plans() {
    let h = build_fla93_hour_harness().await;
    snap(
        &h,
        "fla93_aligned_window_remains_exact_and_uses_index",
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-10 07:00:00' AND event_time < '2026-06-10 08:00:00'",
    )
    .await;
    snap(
        &h,
        "fla93_aligned_inclusive_lower_uses_index",
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-10 07:00:00'",
    )
    .await;
    snap(
        &h,
        "fla93_misaligned_bound_routes_to_scan_fallback",
        "SELECT SUM(duration_ms) FROM events WHERE event_time > '2026-06-10 07:10:00'",
    )
    .await;
    snap(
        &h,
        "fla93_misaligned_window_outside_all_segments_still_pruned",
        "SELECT SUM(duration_ms) FROM events WHERE event_time > '2027-01-01 00:23:45'",
    )
    .await;
}

#[tokio::test]
async fn fla93_count_sum_matrix_plans() {
    // qpe: fla93_assert_exact runs COUNT(*) and SUM(duration_ms) over each
    // misaligned/aligned bound. The SUM plans for three bounds are
    // snapshotted in fla93_plans; the remaining five SUMs and all eight
    // COUNTs live here so every ground-truth statement has a plan baseline.
    let h = build_fla93_hour_harness().await;
    snap(
        &h,
        "fla93_count_exclusive_lower_bound_mid_granule",
        "SELECT COUNT(*) FROM events WHERE event_time > '2026-06-10 07:10:00'",
    )
    .await;
    snap(
        &h,
        "fla93_sum_inclusive_lower_bound_mid_granule",
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-10 07:10:00'",
    )
    .await;
    snap(
        &h,
        "fla93_count_inclusive_lower_bound_mid_granule",
        "SELECT COUNT(*) FROM events WHERE event_time >= '2026-06-10 07:10:00'",
    )
    .await;
    snap(
        &h,
        "fla93_sum_inclusive_upper_bound_mid_granule",
        "SELECT SUM(duration_ms) FROM events WHERE event_time <= '2026-06-10 07:30:00'",
    )
    .await;
    snap(
        &h,
        "fla93_count_inclusive_upper_bound_mid_granule",
        "SELECT COUNT(*) FROM events WHERE event_time <= '2026-06-10 07:30:00'",
    )
    .await;
    snap(
        &h,
        "fla93_sum_exclusive_upper_bound_mid_granule",
        "SELECT SUM(duration_ms) FROM events WHERE event_time < '2026-06-10 07:30:00'",
    )
    .await;
    snap(
        &h,
        "fla93_count_exclusive_upper_bound_mid_granule",
        "SELECT COUNT(*) FROM events WHERE event_time < '2026-06-10 07:30:00'",
    )
    .await;
    snap(
        &h,
        "fla93_sum_exclusive_lower_bound_at_granule_start",
        "SELECT SUM(duration_ms) FROM events WHERE event_time > '2026-06-10 07:00:00'",
    )
    .await;
    snap(
        &h,
        "fla93_count_exclusive_lower_bound_at_granule_start",
        "SELECT COUNT(*) FROM events WHERE event_time > '2026-06-10 07:00:00'",
    )
    .await;
    snap(
        &h,
        "fla93_sum_inclusive_upper_bound_at_granule_start",
        "SELECT SUM(duration_ms) FROM events WHERE event_time <= '2026-06-10 08:00:00'",
    )
    .await;
    snap(
        &h,
        "fla93_count_inclusive_upper_bound_at_granule_start",
        "SELECT COUNT(*) FROM events WHERE event_time <= '2026-06-10 08:00:00'",
    )
    .await;
    snap(
        &h,
        "fla93_count_aligned_window_remains_exact_and_uses_index",
        "SELECT COUNT(*) FROM events WHERE event_time >= '2026-06-10 07:00:00' AND event_time < '2026-06-10 08:00:00'",
    )
    .await;
    snap(
        &h,
        "fla93_count_aligned_inclusive_lower_uses_index",
        "SELECT COUNT(*) FROM events WHERE event_time >= '2026-06-10 07:00:00'",
    )
    .await;
}

#[tokio::test]
async fn fla93_mutable_segment_plans() {
    // qpe: fla93_misaligned_bound_filters_mutable_segment_rows_exactly — a
    // misaligned bound over immutable + mutable rows: the union plan must
    // filter the mutable rows exactly.
    let h = build_fla93_mutable_harness(false).await;
    snap(
        &h,
        "fla93_misaligned_bound_filters_mutable_segment_rows_exactly_count",
        "SELECT COUNT(*) FROM events WHERE event_time > '2026-06-10 09:10:00'",
    )
    .await;
    snap(
        &h,
        "fla93_misaligned_bound_filters_mutable_segment_rows_exactly_sum",
        "SELECT SUM(duration_ms) FROM events WHERE event_time > '2026-06-10 09:10:00'",
    )
    .await;
}

#[tokio::test]
async fn fla103_fanout_grouped_count_plan() {
    // qpe: fla103_fanout_agg_snapshot_built_at_most_once_across_repeat_queries
    // — the grouped COUNT over the mutable-segment fan-out path.
    let h = build_fla93_mutable_harness(false).await;
    snap(
        &h,
        "fla103_fanout_agg_grouped_count",
        "SELECT event_type, COUNT(*) AS c FROM events GROUP BY event_type ORDER BY event_type",
    )
    .await;
}

#[tokio::test]
async fn fla93_day_granularity_plans() {
    // qpe: fla93_day_granularity_misaligned_bound_is_exact — the same
    // misalignment failure mode at day granularity.
    let h = build_events_harness().await;
    snap(
        &h,
        "fla93_day_granularity_misaligned_bound_is_exact_count",
        "SELECT COUNT(*) FROM events WHERE event_time > '2026-05-27 10:00:00'",
    )
    .await;
    snap(
        &h,
        "fla93_day_granularity_misaligned_bound_is_exact_sum",
        "SELECT SUM(duration_ms) FROM events WHERE event_time > '2026-05-27 10:00:00'",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Corpus: FLA-106 boundary elision (segment min/max stats edges)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fla106_plans() {
    let h = build_fla106_harness().await;
    snap(
        &h,
        "fla106_inclusive_lower_at_segment_min_elides",
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-02 12:00:00'",
    )
    .await;
    snap(
        &h,
        "fla106_exclusive_lower_one_ms_below_segment_min_elides",
        "SELECT SUM(duration_ms) FROM events WHERE event_time > '2026-06-02 11:59:59.999'",
    )
    .await;
    snap(
        &h,
        "fla106_inclusive_upper_at_segment_max_elides",
        "SELECT SUM(duration_ms) FROM events WHERE event_time <= '2026-06-02 11:59:59.999'",
    )
    .await;
    snap(
        &h,
        "fla106_inclusive_upper_at_interior_segment_max_elides",
        "SELECT SUM(duration_ms) FROM events WHERE event_time <= '2026-06-02 23:00:00'",
    )
    .await;
    snap(
        &h,
        "fla106_exclusive_upper_at_next_segment_min_elides_earlier_segment",
        "SELECT SUM(duration_ms) FROM events WHERE event_time < '2026-06-02 12:00:00'",
    )
    .await;
    snap(
        &h,
        "fla106_aligned_midnight_bound_still_translates_and_uses_index",
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-02 00:00:00'",
    )
    .await;
    snap(
        &h,
        "fla106_bound_after_all_maxima_still_pruned",
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-04 07:08:09'",
    )
    .await;
    snap(
        &h,
        "fla106_bound_before_all_minima_fully_elides",
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-05-31 18:30:00'",
    )
    .await;
}

#[tokio::test]
async fn fla106_count_matrix_plans() {
    // qpe: fla106_assert_exact runs COUNT(*) and SUM(duration_ms) over every
    // boundary clause. The SUM plans for eight clauses are snapshotted in
    // fla106_plans, the remaining four SUMs in
    // fla106_extra_sum_matrix_plans, and all twelve COUNTs here.
    let h = build_fla106_harness().await;
    snap(
        &h,
        "fla106_count_misaligned_lower_bound_elides_interior_segments",
        "SELECT COUNT(*) FROM events WHERE event_time >= '2026-06-01 09:00:00.500'",
    )
    .await;
    snap(
        &h,
        "fla106_count_inclusive_lower_at_segment_min_elides",
        "SELECT COUNT(*) FROM events WHERE event_time >= '2026-06-02 12:00:00'",
    )
    .await;
    snap(
        &h,
        "fla106_count_exclusive_lower_at_segment_min_does_not_elide_boundary",
        "SELECT COUNT(*) FROM events WHERE event_time > '2026-06-02 12:00:00'",
    )
    .await;
    snap(
        &h,
        "fla106_count_exclusive_lower_one_ms_below_segment_min_elides",
        "SELECT COUNT(*) FROM events WHERE event_time > '2026-06-02 11:59:59.999'",
    )
    .await;
    snap(
        &h,
        "fla106_count_inclusive_upper_at_segment_max_elides",
        "SELECT COUNT(*) FROM events WHERE event_time <= '2026-06-02 11:59:59.999'",
    )
    .await;
    snap(
        &h,
        "fla106_count_exclusive_upper_at_segment_max_does_not_elide_boundary",
        "SELECT COUNT(*) FROM events WHERE event_time < '2026-06-02 23:00:00'",
    )
    .await;
    snap(
        &h,
        "fla106_count_inclusive_upper_at_interior_segment_max_elides",
        "SELECT COUNT(*) FROM events WHERE event_time <= '2026-06-02 23:00:00'",
    )
    .await;
    snap(
        &h,
        "fla106_count_exclusive_upper_at_next_segment_min_elides_earlier_segment",
        "SELECT COUNT(*) FROM events WHERE event_time < '2026-06-02 12:00:00'",
    )
    .await;
    snap(
        &h,
        "fla106_count_between_both_bounds_misaligned_indexes_interior_segment",
        "SELECT COUNT(*) FROM events WHERE event_time >= '2026-06-01 09:00:00.500' AND event_time <= '2026-06-03 08:45:10.122'",
    )
    .await;
    snap(
        &h,
        "fla106_count_aligned_midnight_bound_still_translates_and_uses_index",
        "SELECT COUNT(*) FROM events WHERE event_time >= '2026-06-02 00:00:00'",
    )
    .await;
    snap(
        &h,
        "fla106_count_bound_after_all_maxima_still_pruned",
        "SELECT COUNT(*) FROM events WHERE event_time >= '2026-06-04 07:08:09'",
    )
    .await;
    snap(
        &h,
        "fla106_count_bound_before_all_minima_fully_elides",
        "SELECT COUNT(*) FROM events WHERE event_time >= '2026-05-31 18:30:00'",
    )
    .await;
}

#[tokio::test]
async fn fla106_extra_sum_matrix_plans() {
    // The four SUM plans of the same fla106_assert_exact clause set that did
    // not have a baseline yet.
    let h = build_fla106_harness().await;
    snap(
        &h,
        "fla106_sum_misaligned_lower_bound_elides_interior_segments",
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-01 09:00:00.500'",
    )
    .await;
    snap(
        &h,
        "fla106_sum_exclusive_lower_at_segment_min_does_not_elide_boundary",
        "SELECT SUM(duration_ms) FROM events WHERE event_time > '2026-06-02 12:00:00'",
    )
    .await;
    snap(
        &h,
        "fla106_sum_exclusive_upper_at_segment_max_does_not_elide_boundary",
        "SELECT SUM(duration_ms) FROM events WHERE event_time < '2026-06-02 23:00:00'",
    )
    .await;
    snap(
        &h,
        "fla106_sum_between_both_bounds_misaligned_indexes_interior_segment",
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-01 09:00:00.500' AND event_time <= '2026-06-03 08:45:10.122'",
    )
    .await;
}

#[tokio::test]
async fn fla106_mixed_paths_plans() {
    // qpe: fla106_all_aggregates_exact_across_mixed_paths_with_mutable and
    // fla106_grouped_hll_matches_exact_across_mixed_paths — elided
    // star-tree segments, boundary scans, and the mutable segment in one
    // plan; plus the mutable-window bound checks.
    let h = build_fla106_harness_with_mutable().await;
    h.ctx
        .register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());

    snap(
        &h,
        "fla106_all_aggregates_exact_across_mixed_paths",
        "SELECT COUNT(*), SUM(duration_ms), MIN(duration_ms), MAX(duration_ms), DISTINCTCOUNTHLL(user_id) FROM events WHERE event_time >= '2026-06-01 09:00:00.500'",
    )
    .await;
    snap(
        &h,
        "fla106_count_distinct_across_mixed_paths",
        "SELECT COUNT(DISTINCT user_id) FROM events WHERE event_time >= '2026-06-01 09:00:00.500'",
    )
    .await;
    snap(
        &h,
        "fla106_grouped_hll_across_mixed_paths",
        "SELECT event_date, DISTINCTCOUNTHLL(user_id) AS d FROM events WHERE event_time >= '2026-06-01 09:00:00.500' GROUP BY event_date",
    )
    .await;
    snap(
        &h,
        "fla106_grouped_count_distinct_across_mixed_paths",
        "SELECT event_date, COUNT(DISTINCT user_id) AS d FROM events WHERE event_time >= '2026-06-01 09:00:00.500' GROUP BY event_date",
    )
    .await;
    snap(
        &h,
        "fla106_misaligned_bound_inside_mutable_window_count",
        "SELECT COUNT(*) FROM events WHERE event_time > '2026-06-03 22:00:00'",
    )
    .await;
    snap(
        &h,
        "fla106_misaligned_bound_inside_mutable_window_sum",
        "SELECT SUM(duration_ms) FROM events WHERE event_time > '2026-06-03 22:00:00'",
    )
    .await;
    snap(
        &h,
        "fla106_mutable_window_inclusive_bound_count",
        "SELECT COUNT(*) FROM events WHERE event_time >= '2026-06-03 22:30:00.500'",
    )
    .await;
    snap(
        &h,
        "fla106_mutable_window_inclusive_bound_sum",
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-03 22:30:00.500'",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Corpus: stats pruning (time-range and string-equality segment pruning)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn stats_pruning_plans() {
    let h = build_time_pruning_harness().await;
    snap(
        &h,
        "stats_pruning_reduces_segment_count",
        "SELECT tenant_id, COUNT(*) FROM events WHERE event_time >= '2026-05-01 00:00:00' GROUP BY tenant_id",
    )
    .await;
    snap(
        &h,
        "stats_pruning_no_prune_when_ranges_overlap",
        "SELECT tenant_id, COUNT(*) FROM events WHERE event_time >= '2025-01-01 00:00:00' GROUP BY tenant_id",
    )
    .await;
    // qpe: stats_pruning_results_correct_after_pruning — the COUNT+SUM whose
    // pruned result values are asserted.
    snap(
        &h,
        "stats_pruning_results_correct_after_pruning",
        "SELECT COUNT(*), SUM(value) FROM events WHERE event_time >= '2026-05-01 00:00:00'",
    )
    .await;

    let h = build_country_pruning_harness().await;
    snap(
        &h,
        "stats_pruning_equality_prunes_string_column",
        "SELECT COUNT(*) FROM events WHERE country = 'JP'",
    )
    .await;
    snap(
        &h,
        "stats_pruning_equality_keeps_matching_segment",
        "SELECT COUNT(*), SUM(value) FROM events WHERE country = 'US'",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Corpus: FLA-119 inverted-dimension pruning (inverted index must load)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fla119_inverted_dimension_plans() {
    // No star-tree config: COUNT(*) routes via try_inverted_count_star.
    let h = OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .inverted_index_columns(vec!["country".to_owned()])
        .extra_segment(CLICKSTREAM_BATCH2)
        .build()
        .await;
    snap(
        &h,
        "can_prune_still_loads_inverted_for_inverted_dimension",
        "SELECT COUNT(*) FROM t WHERE country = 'MX'",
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
    snap(
        &h,
        "fla189_indexed_sealed_and_hot_count_order_limit",
        FLA189_COUNT_SQL,
    )
    .await;
    // qpe runs these COUNT variants over the same fixture (count_order_limit,
    // snapshot_aliases, captured_hot_survives, all_valid_capture, and the
    // direct-extension planner loop) to check result values; each one also
    // constrains the plan that produces it.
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
        "fla189_count_star_value_alias",
        "SELECT COUNT(*) AS value FROM events WHERE event_hour >= '2026-10-29 13'",
    )
    .await;
    snap(
        &h,
        "fla189_count_star_out_of_range",
        "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-30 00'",
    )
    .await;
    snap(
        &h,
        "fla189_count_star_grouped_top1",
        "SELECT event_type,COUNT(*) FROM events WHERE event_hour >= '2026-10-29 14' GROUP BY event_type ORDER BY COUNT(*) DESC,event_type LIMIT 1",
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

    let h = fla189_harness("", false, false).await;
    snap(
        &h,
        "fla189_indexed_sealed_and_empty_hot_count_order_limit",
        FLA189_COUNT_SQL,
    )
    .await;
    // qpe runs the COUNT-value-alias, out-of-range, and grouped top-1
    // statements over the empty-hot fixture too, and the two LIMIT-480
    // snapshots differ there (segments=3 hot vs 2 empty-hot), so the
    // empty-hot plans really differ (round-3 finding 5).
    snap(
        &h,
        "fla189_indexed_sealed_and_empty_hot_count_star_value_alias",
        "SELECT COUNT(*) AS value FROM events WHERE event_hour >= '2026-10-29 13'",
    )
    .await;
    snap(
        &h,
        "fla189_indexed_sealed_and_empty_hot_count_star_out_of_range",
        "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-30 00'",
    )
    .await;
    snap(
        &h,
        "fla189_indexed_sealed_and_empty_hot_count_star_grouped_top1",
        "SELECT event_type,COUNT(*) FROM events WHERE event_hour >= '2026-10-29 14' GROUP BY event_type ORDER BY COUNT(*) DESC,event_type LIMIT 1",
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

#[tokio::test]
async fn fla189_derived_hour_plans() {
    // qpe: fla189_managed_derived_hour_index_and_hot_full_schema — the
    // derived `event_hour` dimension over the FLA-93 fixture WITH a mutable
    // segment (unmanaged variant; the managed case follows under the same
    // fixture).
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

#[tokio::test]
async fn upsert_nullable_count_plan() {
    // qpe: fla189_managed_nullable_count_and_mutable_invalidation — the
    // upsert table with a NULL-able metric; COUNT(duration_ms) must skip
    // NULLs through the upsert/mutable union. The qpe test plan-checks the
    // country = 'US' statement (round-2 finding 1: it had no baseline).
    let h = build_upsert_nullable_harness(false).await;
    snap(
        &h,
        "fla189_nullable_count_and_mutable_invalidation",
        "SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM t WHERE page_url IN ('/a','/b')",
    )
    .await;
    snap(
        &h,
        "fla189_nullable_count_country_us",
        "SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM t WHERE country = 'US'",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Corpus: FLA-191 legacy native COUNT scan fallback (unmanaged variant)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fla191_genuine_legacy_native_count_scans_plans() {
    let h = build_fla191_legacy_harness(false).await;

    // Install the legacy star-tree index on segment 0, exactly like the
    // e2e test: native COUNT over a legacy index must scan, other metrics
    // stay accelerated.
    install_legacy_star_tree_index(&h);

    snap(
        &h,
        "fla191_genuine_legacy_native_count_scans",
        "SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM t WHERE country = 'US'",
    )
    .await;

    h.ctx
        .register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());
    snap(
        &h,
        "fla191_other_metrics_stay_indexed",
        "SELECT COUNT(*),SUM(duration_ms),DISTINCTCOUNTHLL(session) FROM t WHERE country = 'US'",
    )
    .await;
}

#[tokio::test]
async fn fla191_cube_min_diagnostic_plan() {
    // qpe: fla191_managed_cube_min_diagnostic_uses_raw_path (unmanaged
    // equivalent) — a legacy cube index cannot certify MIN semantics, so the
    // native planner must fall back to the raw reader.
    let h = build_fla191_cube_min_harness(false).await;
    install_legacy_cube_index(&h);
    snap(
        &h,
        "fla191_cube_min_diagnostic_uses_raw_path",
        "SELECT MIN(duration_ms) FROM t WHERE country = 'US'",
    )
    .await;
}

#[tokio::test]
async fn fla191_mixed_legacy_plans() {
    // qpe: fla191_mixed_legacy_files_do_not_share_nonnull_proof (unmanaged
    // variant) — one segment's legacy index proves duration_ms non-NULL and
    // the other's does not; neither may bless the other, so COUNT(duration_ms)
    // and the accelerated metrics split across scan/index paths.
    let h = build_fla191_mixed_harness(false).await;
    install_mixed_legacy_indexes(&h);
    snap(
        &h,
        "fla191_mixed_legacy_files_do_not_share_nonnull_proof",
        "SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM t WHERE country = 'US'",
    )
    .await;
}

#[tokio::test]
async fn fla191_in_memory_null_aware_counts_plan() {
    // qpe: the raw oracle of
    // fla191_corrected_count_nullable_types_all_null_and_roundtrip — the
    // same inline nullable batch registered as an in-memory table, so the
    // plan producing the ground-truth COUNTs is baselined too.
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

#[tokio::test]
async fn fla191_logical_null_count_variants_plans() {
    // qpe: fla191_logical_null_counts_match_datafusion_in_both_indexes runs
    // the same COUNT query over three logical-NULL column shapes; each gets
    // its own session (the "raw" registration is per harness).
    use datafusion::arrow::array::{ArrayRef, DictionaryArray, Int8Array, NullArray, StringArray};
    use datafusion::arrow::datatypes::{Field, Int8Type, Schema};

    let dictionary = DictionaryArray::<Int8Type>::try_new(
        Int8Array::from(vec![0_i8, 1_i8]),
        std::sync::Arc::new(StringArray::from(vec![Some("a"), None])),
    )
    .unwrap();
    let null_key_dictionary = DictionaryArray::<Int8Type>::try_new(
        Int8Array::from(vec![Some(0_i8), None]),
        std::sync::Arc::new(StringArray::from(vec!["a", "b"])),
    )
    .unwrap();

    let variants: [(&str, ArrayRef); 3] = [
        ("null_array", std::sync::Arc::new(NullArray::new(2))),
        ("dictionary_null_value", std::sync::Arc::new(dictionary)),
        (
            "dictionary_null_key",
            std::sync::Arc::new(null_key_dictionary),
        ),
    ];
    for (label, values) in variants {
        let h = build_indexed_harness().await;
        let schema = std::sync::Arc::new(Schema::new(vec![
            Field::new(
                "country",
                datafusion::arrow::datatypes::DataType::Utf8,
                false,
            ),
            Field::new("value", values.data_type().clone(), true),
        ]));
        let batch = datafusion::arrow::record_batch::RecordBatch::try_new(
            schema,
            vec![
                std::sync::Arc::new(StringArray::from(vec!["US", "US"])),
                values,
            ],
        )
        .unwrap();
        h.ctx.register_batch("raw", batch).unwrap();
        snap(
            &h,
            &format!("fla191_logical_null_counts_{label}"),
            "SELECT COUNT(value),COUNT(*) FROM raw",
        )
        .await;
    }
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

    /// Managed variant of `fla189_mixed_index_aggregates_and_hll_plans`:
    /// qpe's fla189_managed_mixed_index_aggregates_and_hll statements,
    /// admitted through `ManagedQuery`.
    #[tokio::test]
    async fn managed_mixed_index_aggregates_and_hll_plans() {
        let h = fla189_harness(FLA189_HOT, true, true).await;
        snap(
            &h,
            "managed_mixed_index_aggregates",
            "SELECT SUM(duration_ms),MIN(duration_ms),MAX(duration_ms),COUNT(*) FROM events WHERE event_hour >= '2026-10-29 13'",
        )
        .await;
        snap(
            &h,
            "managed_mixed_hll",
            "SELECT DISTINCTCOUNTHLL(session) FROM events WHERE event_hour >= '2026-10-29 13'",
        )
        .await;
    }

    /// The admitted plan qpe's fla189_managed_snapshot_aliases_append_and_expiry
    /// binds before appending (the plan whose view the append must not change).
    #[tokio::test]
    async fn managed_snapshot_aliases_grouped_count_plan() {
        let h = fla189_harness(FLA189_HOT, true, false).await;
        snap(
            &h,
            "managed_snapshot_aliases_grouped_count",
            "SELECT event_type,COUNT(*) FROM events GROUP BY event_type ORDER BY event_type",
        )
        .await;
    }

    /// The admitted plan qpe's fla189_managed_captured_hot_survives_indexed_flush_publication
    /// captures before the hot rows are flushed and published (the admission
    /// whose sealed membership must survive the publication).
    #[tokio::test]
    async fn managed_captured_hot_survives_publication_count_plan() {
        let h = fla189_harness(FLA189_HOT, true, false).await;
        snap(
            &h,
            "managed_captured_hot_survives_publication_count",
            "SELECT event_type,COUNT(*) FROM events WHERE event_hour >= '2026-10-29 13' GROUP BY event_type ORDER BY event_type",
        )
        .await;
    }

    /// Managed variant of `fla189_count_order_limit_plans`: qpe's
    /// fla189_count_order_limit plan-checks its LIMIT-480 statement for both
    /// hot variants and runs the result-only COUNT variants over the same
    /// fixture (the pooled COUNT variants the snapshot_aliases,
    /// captured_hot_survives, all_valid_capture, and direct-extension tests
    /// also execute). The grouped-publication and grouped-range statements
    /// already have managed snapshots above, under their own test names
    /// (round-2 finding 2). qpe also runs the COUNT-value-alias,
    /// out-of-range, and grouped top-1 statements over the empty-hot
    /// fixture, and the two LIMIT-480 snapshots differ there
    /// (segments=3 hot vs 2 empty-hot), so the empty-hot plans really
    /// differ (round-3 finding 5).
    #[tokio::test]
    async fn managed_count_order_limit_plans() {
        const FLA189_COUNT_SQL: &str = "SELECT event_hour AS time_bucket,event_type,COUNT(*) AS value FROM events WHERE event_hour >= '2026-10-29 13' GROUP BY time_bucket,event_type ORDER BY time_bucket ASC,event_type ASC LIMIT 480";

        let h = fla189_harness(FLA189_HOT, true, false).await;
        snap(
            &h,
            "managed_indexed_sealed_and_hot_count_order_limit",
            FLA189_COUNT_SQL,
        )
        .await;
        snap(&h, "managed_count_star_all", "SELECT COUNT(*) FROM events").await;
        snap(
            &h,
            "managed_count_star_range",
            "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-29 13'",
        )
        .await;
        snap(
            &h,
            "managed_count_star_range_next_hour",
            "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-29 14'",
        )
        .await;
        snap(
            &h,
            "managed_count_star_value_alias",
            "SELECT COUNT(*) AS value FROM events WHERE event_hour >= '2026-10-29 13'",
        )
        .await;
        snap(
            &h,
            "managed_count_star_out_of_range",
            "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-30 00'",
        )
        .await;
        snap(
            &h,
            "managed_count_star_grouped_top1",
            "SELECT event_type,COUNT(*) FROM events WHERE event_hour >= '2026-10-29 14' GROUP BY event_type ORDER BY COUNT(*) DESC,event_type LIMIT 1",
        )
        .await;
        snap(
            &h,
            "managed_count_star_subquery_aliases",
            "SELECT (SELECT COUNT(*) FROM events a WHERE a.event_hour >= '2026-10-29 13') AS a,(SELECT COUNT(*) FROM events b WHERE b.event_hour >= '2026-10-29 13') AS b",
        )
        .await;

        let h = fla189_harness("", true, false).await;
        snap(
            &h,
            "managed_indexed_sealed_and_empty_hot_count_order_limit",
            FLA189_COUNT_SQL,
        )
        .await;
        snap(
            &h,
            "managed_indexed_sealed_and_empty_hot_count_star_value_alias",
            "SELECT COUNT(*) AS value FROM events WHERE event_hour >= '2026-10-29 13'",
        )
        .await;
        snap(
            &h,
            "managed_indexed_sealed_and_empty_hot_count_star_out_of_range",
            "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-30 00'",
        )
        .await;
        snap(
            &h,
            "managed_indexed_sealed_and_empty_hot_count_star_grouped_top1",
            "SELECT event_type,COUNT(*) FROM events WHERE event_hour >= '2026-10-29 14' GROUP BY event_type ORDER BY COUNT(*) DESC,event_type LIMIT 1",
        )
        .await;
    }

    /// qpe's fla189_managed_all_valid_capture_ignores_later_disk_bitmap
    /// (round-2 finding 2): a `valid_docs.bitmap` written after admission is
    /// ignored by the captured admission — its plan equals the plain
    /// `managed_count_star_range` above, which is the regression this guards.
    /// This case baselines the fresh admission the bitmap does change: the
    /// sealed rows it invalidates drop out of the indexed set.
    #[tokio::test]
    async fn managed_all_valid_capture_ignores_later_disk_bitmap() {
        let h = fla189_harness(FLA189_HOT, true, false).await;
        let id = h
            .catalog
            .read()
            .unwrap()
            .get_table("events")
            .unwrap()
            .segments()[0]
            .id
            .clone();
        let path = h
            .tmp_dir
            .path()
            .join("data/tables/events")
            .join(id)
            .join("valid_docs.bitmap");
        let bitmap = roaring::RoaringBitmap::from_iter([0, 1]);
        bitmap
            .serialize_into(std::fs::File::create(path).unwrap())
            .unwrap();
        snap(
            &h,
            "managed_all_valid_capture_ignores_later_disk_bitmap",
            "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-29 13'",
        )
        .await;
    }

    /// Managed variant of `fla189_derived_hour_plans` (qpe:
    /// fla189_managed_derived_hour_index_and_hot_full_schema).
    #[tokio::test]
    async fn managed_derived_hour_full_schema_plans() {
        let h = build_fla93_mutable_harness(true).await;
        snap(
            &h,
            "managed_derived_hour_index_and_hot_full_schema",
            "SELECT event_hour AS time_bucket,event_type,COUNT(*) AS value FROM events WHERE event_hour >= '2026-06-10 07' GROUP BY time_bucket,event_type ORDER BY time_bucket ASC,event_type ASC LIMIT 480",
        )
        .await;
        snap(
            &h,
            "managed_derived_hour_count",
            "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-06-10 07'",
        )
        .await;
    }

    /// Managed variant of `upsert_nullable_count_plan` (qpe:
    /// fla189_managed_nullable_count_and_mutable_invalidation).
    #[tokio::test]
    async fn managed_nullable_count_plan() {
        let h = build_upsert_nullable_harness(true).await;
        snap(
            &h,
            "managed_nullable_count_and_mutable_invalidation",
            "SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM t WHERE page_url IN ('/a','/b')",
        )
        .await;
        // The statement qpe plan-checks (round-2 finding 1).
        snap(
            &h,
            "managed_nullable_count_country_us",
            "SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM t WHERE country = 'US'",
        )
        .await;
    }

    /// Managed variant of `fla191_genuine_legacy_native_count_scans_plans`
    /// (qpe runs that test under both modes; the managed admission is the
    /// one production uses).
    #[tokio::test]
    async fn managed_genuine_legacy_native_count_scans_plan() {
        let h = build_fla191_legacy_harness(true).await;
        install_legacy_star_tree_index(&h);
        snap(
            &h,
            "managed_genuine_legacy_native_count_scans",
            "SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM t WHERE country = 'US'",
        )
        .await;
        // qpe's second statement (round-2 finding 2): COUNT(*)/SUM/HLL stay
        // accelerated over the legacy index; the HLL UDAF registration is
        // part of the fixture.
        h.ctx
            .register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());
        snap(
            &h,
            "managed_other_metrics_stay_indexed",
            "SELECT COUNT(*),SUM(duration_ms),DISTINCTCOUNTHLL(session) FROM t WHERE country = 'US'",
        )
        .await;
    }

    /// Managed variant of `fla191_mixed_legacy_plans` (qpe:
    /// fla191_mixed_legacy_files_do_not_share_nonnull_proof runs both modes).
    #[tokio::test]
    async fn managed_mixed_legacy_plans() {
        let h = build_fla191_mixed_harness(true).await;
        install_mixed_legacy_indexes(&h);
        snap(
            &h,
            "managed_mixed_legacy_files_do_not_share_nonnull_proof",
            "SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM t WHERE country = 'US'",
        )
        .await;
    }

    /// Managed variant of `fla191_cube_min_diagnostic_plan` (qpe:
    /// fla191_managed_cube_min_diagnostic_uses_raw_path).
    #[tokio::test]
    async fn managed_cube_min_diagnostic_plan() {
        let h = build_fla191_cube_min_harness(true).await;
        install_legacy_cube_index(&h);
        snap(
            &h,
            "managed_cube_min_diagnostic_uses_raw_path",
            "SELECT MIN(duration_ms) FROM t WHERE country = 'US'",
        )
        .await;
    }
}
