//! Query path optimization tests.
//!
//! These tests verify that the optimizer selects the correct execution path
//! for each query pattern — star-tree index, Parquet scan fallback, or
//! optimizer bypass. They test path selection, not result correctness.
//!
//! The harness inspects the physical plan via `extract_query_path()` without
//! executing the query. This is fast and decoupled from result verification.

#[path = "../src/http_api.rs"]
mod http_api;

use std::sync::{Arc, RwLock};

use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::query_path::{QueryPath, extract_query_path};
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
mod common;

use common::*;

// ---------------------------------------------------------------------------
// Tests: queries that MUST use the star-tree index
// ---------------------------------------------------------------------------

#[tokio::test]
async fn index_group_by_first_dimension() {
    let h = build_indexed_harness().await;
    h.assert_uses_index("SELECT country, SUM(duration_ms) FROM t GROUP BY country")
        .await;
}

#[tokio::test]
async fn index_group_by_second_dimension() {
    let h = build_indexed_harness().await;
    h.assert_uses_index("SELECT device, SUM(duration_ms) FROM t GROUP BY device")
        .await;
}

#[tokio::test]
async fn index_total_sum() {
    let h = build_indexed_harness().await;
    h.assert_uses_index("SELECT SUM(duration_ms) FROM t").await;
}

#[tokio::test]
async fn index_count_star() {
    let h = build_indexed_harness().await;
    // Unfiltered COUNT(*) now uses the metadata-only path (FLA-47).
    h.assert_metadata_only("SELECT COUNT(*) FROM t").await;
}

#[tokio::test]
async fn index_filtered_total() {
    let h = build_indexed_harness().await;
    h.assert_uses_index("SELECT SUM(duration_ms) FROM t WHERE country = 'US'")
        .await;
}

#[tokio::test]
async fn index_filtered_group_by_deeper_dimension() {
    let h = build_indexed_harness().await;
    h.assert_uses_index(
        "SELECT device, SUM(duration_ms) FROM t WHERE country = 'US' GROUP BY device",
    )
    .await;
}

#[tokio::test]
async fn index_filtered_group_by_third_dimension() {
    let h = build_indexed_harness().await;
    h.assert_uses_index("SELECT browser, COUNT(*) FROM t WHERE device = 'mobile' GROUP BY browser")
        .await;
}

#[tokio::test]
async fn index_multi_level_group_by() {
    let h = build_indexed_harness().await;
    h.assert_uses_index("SELECT country, device, SUM(duration_ms) FROM t GROUP BY country, device")
        .await;
}

#[tokio::test]
async fn index_min_max_functions() {
    let h = build_indexed_harness().await;
    h.assert_uses_index("SELECT MIN(duration_ms), MAX(duration_ms) FROM t")
        .await;
}

// ---------------------------------------------------------------------------
// Tests: queries that MUST bypass the optimizer
// ---------------------------------------------------------------------------

#[tokio::test]
async fn bypass_select_star() {
    let h = build_indexed_harness().await;
    h.assert_bypasses_optimizer("SELECT * FROM t LIMIT 5").await;
}

#[tokio::test]
async fn bypass_avg_not_configured() {
    let h = build_indexed_harness().await;
    h.assert_bypasses_optimizer("SELECT AVG(duration_ms) FROM t")
        .await;
}

#[tokio::test]
async fn bypass_group_by_non_dimension() {
    let h = build_indexed_harness().await;
    h.assert_bypasses_optimizer("SELECT page_url, COUNT(*) FROM t GROUP BY page_url")
        .await;
}

#[tokio::test]
async fn bypass_where_on_non_dimension() {
    let h = build_indexed_harness().await;
    h.assert_bypasses_optimizer("SELECT SUM(duration_ms) FROM t WHERE page_url = '/home'")
        .await;
}

#[tokio::test]
async fn bypass_or_predicate() {
    // An OR across two different columns is not an IN list: the star-tree
    // cannot serve it. (An OR on ONE column is an IN list, see
    // `or_of_equalities_on_one_text_dimension_uses_index`.)
    let h = build_indexed_harness().await;
    h.assert_bypasses_optimizer(
        "SELECT SUM(duration_ms) FROM t WHERE country = 'US' OR device = 'mobile'",
    )
    .await;
}

/// `col IN ('US', 'DE')` reaches the optimizer as `col = 'US' OR col = 'DE'`
/// (DataFusion rewrites short IN lists); both forms are served from the index
/// and match a plain scan.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn or_of_equalities_on_one_text_dimension_uses_index() {
    let indexed = build_indexed_harness().await;
    let scan = OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .build()
        .await;
    for sql in [
        "SELECT SUM(duration_ms) FROM t WHERE country = 'US' OR country = 'DE'",
        "SELECT country, SUM(duration_ms) FROM t WHERE country IN ('US', 'DE') GROUP BY country",
        "SELECT device, COUNT(*) FROM t WHERE country = 'US' OR country = 'DE' OR country = 'nowhere' GROUP BY device",
        "SELECT SUM(duration_ms) FROM t WHERE (country = 'US' OR country = 'DE') AND device = 'mobile'",
    ] {
        indexed.assert_uses_index(sql).await;
        assert_matches_plain_scan(&indexed, &scan, sql).await;
    }
}

#[tokio::test]
async fn bypass_range_predicate_on_metric_column() {
    let h = build_indexed_harness().await;
    h.assert_bypasses_optimizer("SELECT SUM(duration_ms) FROM t WHERE duration_ms > 100")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dimension_range_predicate_uses_star_tree_index() {
    let h = build_indexed_harness().await;
    h.assert_uses_index("SELECT SUM(duration_ms) FROM t WHERE country >= 'JP'")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_range_predicate_both_bounds() {
    let h = build_indexed_harness().await;
    h.assert_uses_index(
        "SELECT country, SUM(duration_ms) FROM t WHERE country >= 'DE' AND country <= 'JP' GROUP BY country",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_range_with_equality_predicate() {
    let h = build_indexed_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM t WHERE country >= 'JP' AND device = 'mobile'",
    )
    .await;
}

#[tokio::test]
async fn bypass_range_on_non_dimension_column() {
    let h = build_indexed_harness().await;
    // page_url is not a dimension in the star-tree config.
    h.assert_bypasses_optimizer("SELECT SUM(duration_ms) FROM t WHERE page_url >= '/home'")
        .await;
}

#[tokio::test]
async fn bypass_mixed_dimension_and_non_dimension_range() {
    let h = build_indexed_harness().await;
    // country is a dimension but duration_ms is a metric — any non-dimension range bails.
    h.assert_bypasses_optimizer(
        "SELECT SUM(duration_ms) FROM t WHERE country >= 'JP' AND duration_ms > 100",
    )
    .await;
}

#[tokio::test]
async fn bypass_mixed_agg_one_uncovered() {
    let h = build_indexed_harness().await;
    h.assert_bypasses_optimizer("SELECT SUM(duration_ms), AVG(duration_ms) FROM t")
        .await;
}

#[tokio::test]
async fn bypass_non_aggregate_order_by() {
    let h = build_indexed_harness().await;
    h.assert_bypasses_optimizer("SELECT country, duration_ms FROM t ORDER BY duration_ms")
        .await;
}

// ---------------------------------------------------------------------------
// Tests: multiple predicates (AND) — should use index
// ---------------------------------------------------------------------------

#[tokio::test]
async fn index_multiple_predicates() {
    let h = build_indexed_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM t WHERE country = 'US' AND device = 'mobile'",
    )
    .await;
}

#[tokio::test]
async fn index_predicate_with_group_by() {
    let h = build_indexed_harness().await;
    h.assert_uses_index(
        "SELECT browser, SUM(duration_ms) FROM t \
         WHERE country = 'US' AND device = 'mobile' GROUP BY browser",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Tests: multiple aggregation functions — should use index
// ---------------------------------------------------------------------------

#[tokio::test]
async fn index_multiple_agg_functions() {
    let h = build_indexed_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms), COUNT(*), MIN(duration_ms), MAX(duration_ms) FROM t",
    )
    .await;
}

#[tokio::test]
async fn index_grouped_with_multiple_aggs() {
    let h = build_indexed_harness().await;
    h.assert_uses_index("SELECT country, SUM(duration_ms), COUNT(*) FROM t GROUP BY country")
        .await;
}

// ---------------------------------------------------------------------------
// Tests: partial index coverage
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_index_one_of_two_segments() {
    let h = build_clickstream_partial_index_harness().await;

    h.assert_partial_index("SELECT country, SUM(duration_ms) FROM t GROUP BY country")
        .await;
}

// ---------------------------------------------------------------------------
// Tests: no index configured — optimizer should not match
// ---------------------------------------------------------------------------

#[tokio::test]
async fn no_config_optimizer_does_not_match() {
    let h = OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .build()
        .await;

    h.assert_bypasses_optimizer("SELECT country, SUM(duration_ms) FROM t GROUP BY country")
        .await;
}

// ---------------------------------------------------------------------------
// Tests: config exists but index file missing — optimizer matches, scan path
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn config_without_index_file_optimizer_matches_segments_scan() {
    let h = build_indexed_harness().await;

    // The harness built the index — delete it to simulate a missing file.
    delete_star_tree_indexes(&h, "t");

    let info = h
        .query_path("SELECT country, SUM(duration_ms) FROM t GROUP BY country")
        .await;

    assert_eq!(info.path, QueryPath::SegmentQuery);
    assert_eq!(
        info.indexed_segments, 0,
        "no index files → all segments should scan"
    );
    assert!(info.scan_segments > 0);
}

// ---------------------------------------------------------------------------
// Tests: timestamp range predicate translation via transform configs (FLA-43)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timestamp_range_translated_to_dimension_uses_index() {
    let h = build_events_harness().await;
    // event_time is NOT a dimension, but event_date IS, and a
    // DATE_FROM_TIMESTAMP transform maps event_time → event_date.
    // The optimizer should translate the predicate and use the index.
    h.assert_uses_index(
        "SELECT event_date, SUM(duration_ms) FROM events \
         WHERE event_time >= '2026-05-26 00:00:00' GROUP BY event_date",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timestamp_range_with_equality_uses_index() {
    let h = build_events_harness().await;
    // Combine a translated range predicate with an equality predicate
    // on a dimension column.
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM events \
         WHERE event_time >= '2026-05-26 00:00:00' AND event_type = 'click'",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timestamp_range_upper_bound_translated() {
    let h = build_events_harness().await;
    // Upper-bound range: an exclusive, day-aligned bound is exactly
    // translatable (`< 2026-05-28 00:00:00` ≡ `event_date < '2026-05-28'`).
    // The previous `<= 23:59:59` shape is misaligned and now keeps the raw
    // predicate (FLA-93) — covered by the fla93_* tests.
    h.assert_uses_index(
        "SELECT event_date, COUNT(*) FROM events \
         WHERE event_time < '2026-05-28 00:00:00' GROUP BY event_date",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timestamp_range_both_bounds_translated() {
    let h = build_events_harness().await;
    // Both bounds aligned: inclusive lower at a granule start + exclusive
    // upper at a granule start — the only window shape that translates
    // exactly (FLA-93).
    h.assert_uses_index(
        "SELECT event_date, SUM(duration_ms) FROM events \
         WHERE event_time >= '2026-05-25 00:00:00' AND event_time < '2026-05-28 00:00:00' \
         GROUP BY event_date",
    )
    .await;
}

#[tokio::test]
async fn no_transform_for_column_bails_to_parquet() {
    let h = build_events_harness().await;
    // user_id has no transform config → should bail to Parquet.
    h.assert_bypasses_optimizer("SELECT SUM(duration_ms) FROM events WHERE user_id >= '2'")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn translated_range_without_group_by_match_still_uses_index() {
    let h = build_events_harness().await;
    // event_date is not in GROUP BY (only event_type is), but the
    // translation to event_date still enables star-tree pruning.
    h.assert_uses_index(
        "SELECT event_type, COUNT(*) FROM events \
         WHERE event_time >= '2026-05-26 00:00:00' GROUP BY event_type",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hour_from_timestamp_range_translated_to_dimension_uses_index() {
    let h = build_hour_transform_harness().await;

    h.assert_uses_index(
        "SELECT event_hour, SUM(duration_ms) FROM events \
         WHERE event_time >= '2026-05-26 00:00:00' GROUP BY event_hour",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expression_date_format_range_translated_to_dimension_uses_index() {
    let h = build_date_format_harness().await;

    h.assert_uses_index(
        "SELECT event_date, SUM(duration_ms) FROM events \
         WHERE event_time >= '2026-05-26 00:00:00' GROUP BY event_date",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Tests: exclusion predicates (NOT_EQ and NOT_IN) — FLA-44
// ---------------------------------------------------------------------------

#[tokio::test]
async fn index_not_eq_on_dimension() {
    let h = build_indexed_harness().await;
    // device is a star-tree dimension — NOT_EQ should use the index.
    h.assert_uses_index(
        "SELECT device, SUM(duration_ms) FROM t WHERE device != '' GROUP BY device",
    )
    .await;
}

#[tokio::test]
async fn index_not_eq_filter_only() {
    let h = build_indexed_harness().await;
    // country is a star-tree dimension — exclusion filter should use the index.
    h.assert_uses_index("SELECT SUM(duration_ms) FROM t WHERE country != 'BR'")
        .await;
}

#[tokio::test]
async fn index_not_eq_with_equality() {
    let h = build_indexed_harness().await;
    // Mixed equality + exclusion on dimension columns should use the index.
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM t WHERE country = 'US' AND device != 'tablet'",
    )
    .await;
}

#[tokio::test]
async fn bypass_not_eq_on_non_dimension() {
    let h = build_indexed_harness().await;
    // page_url is not a star-tree dimension — optimizer must bail.
    h.assert_bypasses_optimizer("SELECT SUM(duration_ms) FROM t WHERE page_url != '/home'")
        .await;
}

#[tokio::test]
async fn index_not_in_on_dimension() {
    let h = build_indexed_harness().await;
    // NOT IN on a dimension column should use the index.
    h.assert_uses_index("SELECT SUM(duration_ms) FROM t WHERE country NOT IN ('BR', 'JP')")
        .await;
}

#[tokio::test]
async fn index_not_eq_with_range_predicate() {
    let h = build_indexed_harness().await;
    // Combined range predicate + exclusion predicate on dimension columns.
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM t WHERE country >= 'DE' AND device != 'tablet'",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Tests: X-Include-Stats HTTP header (FLA-68)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn segment_query_populates_query_stats_for_http_include_stats() {
    use rust_olap::query_exec::QUERY_STATS;

    let h = build_indexed_harness().await;

    let sql = "SELECT country, SUM(duration_ms) FROM t GROUP BY country";
    let stats = QUERY_STATS
        .scope(rust_olap::query_exec::QueryStatsSlot::default(), async {
            // Through the harness so the executed plan is also plan-guarded
            // (FLA-201); unmanaged, this is the same plain `SessionContext`
            // path the test previously drove by hand.
            let _batches = h.execute_sql(sql).await;
            QUERY_STATS.with(|slot| slot.snapshot().expect("query statistics lock"))
        })
        .await;

    let qs = stats.expect("QUERY_STATS should be populated for segment queries");
    assert!(
        qs.segments_total > 0,
        "segments_total should be > 0 for a real segment query"
    );
    assert!(
        qs.segments_indexed > 0,
        "segments_indexed should be > 0 for an indexed query"
    );
    assert!(
        qs.elapsed_ms > 0 || qs.rows_scanned > 0,
        "stats should contain meaningful data: {qs:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hll_multi_segment_distinct_not_rowcount() {
    // Two segments, tenant=A, high-cardinality `bucket` (many tuples), but
    // `session` repeats → only 10 distinct sessions total. The true
    // DISTINCTCOUNTHLL(session) WHERE tenant='A' is ~10, NOT ~200 (rows) and
    // NOT ~20 (per-segment summed). Reproduces the real multi-segment bug
    // that single-segment tests miss.
    use datafusion::arrow::array::Int64Array;

    let h = build_hll_multi_segment_harness().await;

    let hll_sql = "SELECT DISTINCTCOUNTHLL(session) AS d FROM t WHERE tenant = 'A'";
    let batches = h.execute_sql(hll_sql).await;
    let est = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Int64 result")
        .value(0);
    assert!(
        est < 20,
        "DISTINCTCOUNTHLL(session) for tenant=A should be ~10, got {est} \
         (~200 = row count, ~20 = per-segment summed)"
    );
}

/// End-to-end guard that reproduces the EXACT production failure shape and
/// self-validates: `DISTINCTCOUNTHLL` (star-tree path) must agree with
/// `COUNT(DISTINCT ...)` (DataFusion ground truth, index-independent) for the
/// same grouped+filtered query.
///
/// The bug (fixed in 25da877): the querier followed the star node even when a
/// DEEPER dimension still had a predicate/group-by. Split order
/// `[tenant, event_date, event_hour, country]`, query `WHERE tenant=.. AND
/// country=.. GROUP BY event_hour` — `event_date` (level 1) is starred while
/// `event_hour` (level 2) is grouped and `country` (level 3) is filtered. The
/// old code merged HLL sketches across dates/countries into each hour bucket,
/// inflating the estimate toward the row count.
///
/// This test is self-validating: it compares HLL to `COUNT(DISTINCT)` per
/// bucket, so ANY future optimization that re-introduces scope drift fails
/// here regardless of the specific wrong magnitude. It also asserts the HLL
/// query actually uses the index path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hll_grouped_deeper_dim_matches_exact_distinct_e2e() {
    use datafusion::arrow::array::Int64Array;
    use std::collections::HashMap;

    // tenant A, 2 dates × 2 hours × 2 countries. Sessions REPEAT across dates
    // (so true distinct per hour is small) and DIFFER across countries (so a
    // scoping failure that merges countries would inflate the count). Many
    // rows per bucket so the buggy "≈ row count" result is unmistakable.
    // The fixture itself lives in `common` (FLA-194 final-sweep finding).
    let h = build_hll_grouped_deeper_dim_harness().await;

    // The HLL query must use the star-tree index path (not fall back to scan).
    let hll_sql = "SELECT event_hour, DISTINCTCOUNTHLL(session_id) AS d FROM events \
                   WHERE tenant = 'A' AND country = 'US' GROUP BY event_hour";
    h.assert_uses_index(hll_sql).await;

    // Ground truth via COUNT(DISTINCT) — DataFusion computes this directly from
    // Parquet (not a star-tree metric), independent of the index.
    let exact_sql = "SELECT event_hour, COUNT(DISTINCT session_id) AS d FROM events \
                     WHERE tenant = 'A' AND country = 'US' GROUP BY event_hour";
    let collect_map = |batches: Vec<datafusion::arrow::record_batch::RecordBatch>| {
        let mut m: HashMap<String, i64> = HashMap::new();
        for b in &batches {
            let hours = b
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
                .expect("event_hour Utf8");
            let vals = b
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count Int64");
            for r in 0..b.num_rows() {
                m.insert(hours.value(r).to_owned(), vals.value(r));
            }
        }
        m
    };

    let hll = collect_map(h.execute_sql(hll_sql).await);
    let exact = collect_map(h.execute_sql(exact_sql).await);

    assert_eq!(
        hll.keys().collect::<std::collections::HashSet<_>>(),
        exact.keys().collect::<std::collections::HashSet<_>>(),
        "HLL and exact must produce the same hour buckets"
    );
    assert!(!exact.is_empty(), "expected non-empty result");

    for (hour, &exact_v) in &exact {
        let hll_v = hll[hour];
        // True distinct per US hour is 3. At this cardinality HLL (log2m=8,
        // linear counting) is exact or within 1. A scoping regression would
        // push this toward the per-bucket row count (15) or merge DE in.
        assert_eq!(
            exact_v, 3,
            "ground-truth COUNT(DISTINCT) for hour {hour} should be 3, got {exact_v}"
        );
        assert!(
            (hll_v - exact_v).abs() <= 1,
            "DISTINCTCOUNTHLL({hour})={hll_v} diverged from COUNT(DISTINCT)={exact_v} \
             (15 = row count, 5 = countries merged) — star-node scope drift regressed"
        );
    }
}

// ---------------------------------------------------------------------------
// Tests: metadata-only COUNT(*) (FLA-47)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_count_star_uses_metadata_path() {
    let h = build_indexed_harness().await;
    h.assert_metadata_only("SELECT COUNT(*) FROM t").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_count_star_with_filter_is_not_metadata() {
    let h = build_indexed_harness().await;
    h.assert_not_metadata_only("SELECT COUNT(*) FROM t WHERE country = 'US'")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_count_star_with_group_by_is_not_metadata() {
    let h = build_indexed_harness().await;
    h.assert_not_metadata_only("SELECT COUNT(*) FROM t GROUP BY country")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_count_star_result_matches_star_tree_path() {
    let h = build_indexed_harness().await;

    // Get COUNT(*) via metadata path.
    let metadata_batches = h.execute_sql("SELECT COUNT(*) FROM t").await;
    assert_eq!(metadata_batches.len(), 1, "should produce one batch");
    let metadata_count = metadata_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("count column should be Int64")
        .value(0);

    // Get the same count via a star-tree grouped query and sum.
    let grouped_batches = h
        .execute_sql("SELECT country, COUNT(*) FROM t GROUP BY country")
        .await;
    let total_from_groups: i64 = grouped_batches
        .iter()
        .map(|b| {
            let counts = b
                .column(1)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("count column should be Int64");
            (0..counts.len()).map(|i| counts.value(i)).sum::<i64>()
        })
        .sum();

    assert_eq!(
        metadata_count, total_from_groups,
        "metadata COUNT(*) should match sum of per-group counts"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_count_star_multi_segment_result_correct() {
    // Build harness with two segments.
    let h = build_clickstream_multi_segment_harness().await;

    h.assert_metadata_only("SELECT COUNT(*) FROM t").await;

    let batches = h.execute_sql("SELECT COUNT(*) FROM t").await;
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("count column should be Int64")
        .value(0);

    // CLICKSTREAM_CSV has 10 data rows, CLICKSTREAM_BATCH2 has 3.
    assert_eq!(
        count, 13,
        "COUNT(*) across two segments should be 10 + 3 = 13"
    );
}

// ---------------------------------------------------------------------------
// Tests: column statistics segment pruning (FLA-XX)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stats_pruning_reduces_segment_count() {
    let h = build_time_pruning_harness().await;

    // Segment 1 has event_time max = "2026-01-01 14:00:00".
    // Segment 2 has event_time min = "2026-06-01 10:00:00".
    // The filter event_time >= '2026-05-01 00:00:00' should prune segment 1
    // because its max is before the filter's lower bound.
    let sql = "SELECT tenant_id, COUNT(*) FROM events \
               WHERE event_time >= '2026-05-01 00:00:00' GROUP BY tenant_id";
    let info = h.query_path(sql).await;

    assert_eq!(
        info.total_segments, 1,
        "expected 1 segment after pruning (old segment should be pruned), got: {info:?}"
    );
    assert_eq!(
        info.indexed_segments, 1,
        "the remaining segment should use the star-tree index, got: {info:?}"
    );
    assert_eq!(
        info.path,
        QueryPath::SegmentQuery,
        "expected SegmentQuery path, got: {info:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stats_pruning_results_correct_after_pruning() {
    let h = build_time_pruning_harness().await;

    // Only segment 2 (recent data) should survive pruning.
    // Segment 2 has 3 rows with values 600, 700, 800.
    let sql = "SELECT COUNT(*), SUM(value) FROM events \
               WHERE event_time >= '2026-05-01 00:00:00'";
    let batches = h.execute_sql(sql).await;

    assert_eq!(batches.len(), 1, "should produce one batch");
    let batch = &batches[0];

    let count = batch
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    assert_eq!(
        count, 3,
        "COUNT(*) should be 3 (only segment 2's rows), got {count}"
    );

    let sum = batch
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("SUM(value) should be Int64")
        .value(0);
    assert_eq!(
        sum, 2100,
        "SUM(value) should be 600+700+800=2100 (only segment 2), got {sum}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stats_pruning_no_prune_when_ranges_overlap() {
    let h = build_time_pruning_harness().await;

    // A filter that covers both segments' time ranges: both should survive.
    // Segment 1 min = "2026-01-01 10:00:00", Segment 2 min = "2026-06-01 10:00:00"
    // Filter: event_time >= '2025-01-01 00:00:00' — well before both.
    let sql = "SELECT tenant_id, COUNT(*) FROM events \
               WHERE event_time >= '2025-01-01 00:00:00' GROUP BY tenant_id";
    let info = h.query_path(sql).await;

    assert_eq!(
        info.total_segments, 2,
        "expected 2 segments (neither pruned) when filter covers both ranges, got: {info:?}"
    );

    // Also verify the result includes all rows.
    let batches = h.execute_sql(sql).await;
    let total_rows: i64 = batches
        .iter()
        .map(|b| {
            let counts = b
                .column(1)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("count column should be Int64");
            (0..counts.len()).map(|i| counts.value(i)).sum::<i64>()
        })
        .sum();
    assert_eq!(
        total_rows, 8,
        "total COUNT(*) should be 5 + 3 = 8 (all rows from both segments), got {total_rows}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stats_pruning_equality_prunes_string_column() {
    let h = build_country_pruning_harness().await;

    // Segment 1 has country = 'US' only (min=max='US').
    // Segment 2 has country = 'DE' only (min=max='DE').
    // Querying for country = 'JP' should prune both segments since 'JP'
    // is outside both [US, US] and [DE, DE].
    let sql = "SELECT COUNT(*) FROM events WHERE country = 'JP'";
    let info = h.query_path(sql).await;

    assert_eq!(
        info.total_segments, 0,
        "expected 0 segments after pruning (neither segment contains JP), got: {info:?}"
    );

    // The query should return a count of 0 since no segments survive pruning.
    let batches = h.execute_sql(sql).await;
    let total_count: i64 = batches
        .iter()
        .map(|b| {
            let counts = b
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("count column should be Int64");
            (0..counts.len()).map(|i| counts.value(i)).sum::<i64>()
        })
        .sum();
    assert_eq!(
        total_count, 0,
        "COUNT(*) should be 0 when all segments are pruned, got {total_count}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stats_pruning_equality_keeps_matching_segment() {
    let h = build_country_pruning_harness().await;

    // Segment 1 has country = 'US' only → kept.
    // Segment 2 has country = 'DE' only → pruned (US is outside [DE, DE]).
    let sql = "SELECT COUNT(*), SUM(value) FROM events WHERE country = 'US'";
    let info = h.query_path(sql).await;

    assert_eq!(
        info.total_segments, 1,
        "expected 1 segment after pruning (only US segment kept), got: {info:?}"
    );
    assert_eq!(
        info.indexed_segments, 1,
        "the remaining segment should use the star-tree index, got: {info:?}"
    );

    // Verify results: only segment 1's data (5 rows, values 100..500).
    let batches = h.execute_sql(sql).await;
    assert_eq!(batches.len(), 1, "should produce one batch");
    let batch = &batches[0];

    let count = batch
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    assert_eq!(
        count, 5,
        "COUNT(*) should be 5 (only US segment's rows), got {count}"
    );

    let sum = batch
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("SUM(value) should be Int64")
        .value(0);
    assert_eq!(
        sum, 1500,
        "SUM(value) should be 100+200+300+400+500=1500 (only US segment), got {sum}"
    );
}

// ---------------------------------------------------------------------------
// Tests: FLA-119 — can_prune must not load the inverted index for a predicate
// column that is NOT inverted-indexed (planning-time pruning cost).
// ---------------------------------------------------------------------------

/// A query whose equality predicate is on a star-tree DIMENSION that is NOT
/// inverted-indexed must be rewritten to the `SegmentQuery` path (so segment
/// pruning runs) yet must trigger ZERO inverted-index loads. Before FLA-119,
/// `can_prune` loaded every segment's inverted index unconditionally — a
/// multi-MB read per segment per plan — even though the predicate column had
/// no inverted index. Asserts the path AND the load count (per CLAUDE.md).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn can_prune_does_not_load_inverted_for_non_inverted_dimension() {
    // Star-tree dimensions: country, device, browser. Inverted index: country
    // ONLY. The predicate below is on `device`, a dimension with no inverted
    // index.
    let h = build_clickstream_star_servable_two_segment_harness().await;

    let sql = "SELECT browser, SUM(duration_ms) FROM t WHERE device = 'mobile' GROUP BY browser";
    // Must still be rewritten to the SegmentQuery path (pruning runs here).
    h.assert_uses_index(sql).await;

    assert_eq!(
        h.inverted_cache.miss_count(),
        0,
        "can_prune must NOT load any segment's inverted index when the \
         predicate column ('device') has no inverted index (FLA-119); \
         got {} loads",
        h.inverted_cache.miss_count()
    );

    // Correctness is unaffected: mobile rows are US/Safari(300), DE/Firefox(500),
    // JP/Chrome(600), BR/Safari(800), DE/Chrome(450) → Chrome 1050, Safari 1100,
    // Firefox 500. Just assert the query executes and returns rows.
    let batches = h.execute_sql(sql).await;
    let total_rows: usize = batches
        .iter()
        .map(datafusion::arrow::array::RecordBatch::num_rows)
        .sum();
    assert!(total_rows > 0, "query should return grouped rows");
}

/// No-regression companion: an equality predicate on the genuinely inverted
/// column `country` MUST still load the inverted index when the query is NOT
/// star-tree-servable (the gate only skips non-inverted columns and
/// star-tree-servable queries), proving FLA-119 did not disable inverted
/// pruning.
///
/// FLA-119 Fix C note: this table is built WITHOUT a star-tree config so the
/// filtered `COUNT(*)` routes via the optimizer's `try_inverted_count_star` path
/// to the `SegmentQuery` (inverted) path with no segment being
/// star-tree-servable. Were a star-tree config present and the query fully
/// covered, Fix C would correctly SKIP the inverted prune-probe (the star-tree
/// would serve and prune the equality at execution time), and there would be no
/// inverted load to assert. The star-tree-servable skip is covered by
/// `prune_probe_startree_gate::fix_c_*`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn can_prune_still_loads_inverted_for_inverted_dimension() {
    let h = build_clickstream_inverted_two_segment_harness().await;

    // `country = 'MX'` is absent from every segment but lies WITHIN the column's
    // byte-range stats [BR, US], so stats pruning cannot short the path — the
    // inverted index must be consulted (loaded) to prove absence and prune.
    // `COUNT(*)` with no GROUP BY routes via `try_inverted_count_star` (no
    // star-tree config), so the query is NOT star-tree-servable.
    let sql = "SELECT COUNT(*) FROM t WHERE country = 'MX'";
    let _ = h.query_path(sql).await;

    assert!(
        h.inverted_cache.miss_count() >= 1,
        "the inverted index MUST be loaded for a NON-servable inverted predicate \
         column ('country') — the FLA-119 gate only skips non-inverted columns \
         and star-tree-servable queries"
    );
}

// ---------------------------------------------------------------------------
// Tests: INVERTED_COUNT path for filtered COUNT(*) via inverted indexes (FLA-79)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inverted_count_star_uses_index_path() {
    let h = build_inverted_index_harness().await;

    // Filtered COUNT(*) WHERE tenant_id = 'acme' should use the INVERTED_COUNT
    // path because: no star-tree config, inverted index covers the predicate
    // column, and the query shape is SELECT COUNT(*) WHERE col = val.
    let sql = "SELECT COUNT(*) FROM inv WHERE tenant_id = 'acme'";
    h.assert_inverted_count(sql).await;

    // Also verify the result is correct.
    let batches = h.execute_sql(sql).await;
    assert_eq!(batches.len(), 1, "should produce one batch");
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    assert_eq!(
        count, 3,
        "COUNT(*) WHERE tenant_id='acme' should be 3 (3 acme rows), got {count}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inverted_count_star_different_value() {
    let h = build_inverted_index_harness().await;

    // Different predicate value — still uses INVERTED_COUNT.
    let sql = "SELECT COUNT(*) FROM inv WHERE tenant_id = 'globex'";
    h.assert_inverted_count(sql).await;

    let batches = h.execute_sql(sql).await;
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    assert_eq!(
        count, 2,
        "COUNT(*) WHERE tenant_id='globex' should be 2, got {count}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inverted_count_star_uncovered_column_not_inverted_path() {
    let h = build_inverted_index_harness().await;

    // Predicate on `event_type` which is NOT in inverted_index_columns —
    // should NOT use the INVERTED_COUNT path.
    let sql = "SELECT COUNT(*) FROM inv WHERE event_type = 'click'";
    h.assert_not_inverted_count(sql).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inverted_count_star_absent_value_returns_zero() {
    let h = build_inverted_index_harness().await;

    // 'beta' is alphabetically between 'acme' and 'initech', so column
    // statistics will NOT prune the segment. However, bloom filters inside
    // build_filter() prove 'beta' is absent, pruning the segment at plan
    // construction time. The InvertedCount path still applies (vacuously)
    // with 0 segments, giving COUNT(*) = 0.
    let sql = "SELECT COUNT(*) FROM inv WHERE tenant_id = 'beta'";

    // Verify the query returns the correct result (0).
    let batches = h.execute_sql(sql).await;
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    assert_eq!(
        count, 0,
        "COUNT(*) WHERE tenant_id='beta' should be 0 (no matching rows), got {count}"
    );

    // Bloom filters inside build_filter() prune all segments at plan
    // construction time, so the query never reaches SegmentQueryExec.
    // We verify correct results (count=0) above — the path assertion is
    // omitted because 0-segment InvertedCount is vacuously true and
    // doesn't test the index feature.
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inverted_count_star_multi_segment() {
    // Two segments, both with inverted indexes on tenant_id.
    let h = build_inverted_index_multi_segment_harness().await;

    let sql = "SELECT COUNT(*) FROM inv WHERE tenant_id = 'acme'";
    h.assert_inverted_count(sql).await;

    let batches = h.execute_sql(sql).await;
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    // 3 from INVERTED_CSV + 1 from INVERTED_CSV2 = 4
    assert_eq!(
        count, 4,
        "COUNT(*) WHERE tenant_id='acme' across 2 segments should be 4, got {count}"
    );
}

/// FLA-119 (plan-time mirror): a filtered `COUNT(*)` whose equality column is
/// an inverted-indexed STAR-TREE SPLIT DIMENSION must NOT be classified as
/// `InvertedCount`.
///
/// `country` is BOTH the leading star-tree split dimension AND inverted-indexed,
/// and `COUNT(*)` is a configured star-tree metric, so every segment is
/// star-tree-servable. At runtime `SegmentQueryExec::execute` routes this to the
/// star-tree fan-out (NOT the inverted INDEX_COUNT fast-path) and loads zero
/// inverted indexes; `extract_query_path()` / `is_inverted_count()` must report
/// the matching plan-time classification.
///
/// HOW THIS FAILS WITHOUT THE FIX: pre-fix, `is_inverted_count()` ignored
/// star-tree serviceability and called `build_filter()` for every segment of
/// this shape — both deserialising the inverted index at plan time AND reporting
/// `QueryPath::InvertedCount`, diverging from the runtime path that the staged
/// `execute()` gate now sends to the star-tree. The fix adds the same
/// `!star_tree_servable()` gate FIRST, so the classification matches the runtime
/// path and the expensive `build_filter()` is short-circuited.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startree_servable_filtered_count_not_inverted_count_path() {
    let h = build_clickstream_star_servable_inverted_harness().await;

    // country='US' is a star-tree split dimension AND inverted-indexed; with
    // COUNT(*) a configured metric the query is fully star-tree-servable, so it
    // must NOT classify as InvertedCount.
    h.assert_not_inverted_count("SELECT COUNT(*) FROM t WHERE country = 'US'")
        .await;
}

// ---------------------------------------------------------------------------
// Tests: ORDER BY ... LIMIT (TopK)
// ---------------------------------------------------------------------------

/// End-to-end correctness test for `ORDER BY ... LIMIT` (`DataFusion`'s TopK).
///
/// Creates a two-segment table (ensuring multi-partition execution), runs
/// `ORDER BY value ASC LIMIT 3` and `ORDER BY value DESC LIMIT 3`, and
/// verifies:
/// 1. Result values match the expected order and count.
/// 2. The EXPLAIN plan contains `SortPreservingMergeExec` and no
///    `CoalescePartitionsExec`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn topk_results_match_expected_order() {
    use datafusion::arrow::array::{Array, Int64Array, StringArray};

    // Build a two-segment harness — no star-tree config needed; TopK applies
    // to any multi-partition sort+limit.
    let h = build_topk_harness().await;

    // --- ASC LIMIT 3: expect the 3 lowest values (10, 20, 30) ---
    let asc_sql = "SELECT name, value FROM topk ORDER BY value ASC LIMIT 3";
    let asc_batches = h.execute_sql(asc_sql).await;

    let asc_names: Vec<String> = asc_batches
        .iter()
        .flat_map(|b| {
            let col = b
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("name column should be Utf8");
            (0..col.len()).map(move |i| col.value(i).to_owned())
        })
        .collect();
    let asc_values: Vec<i64> = asc_batches
        .iter()
        .flat_map(|b| {
            let col = b
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("value column should be Int64");
            (0..col.len()).map(move |i| col.value(i))
        })
        .collect();

    assert_eq!(
        asc_values,
        vec![10, 20, 30],
        "ORDER BY value ASC LIMIT 3 should return [10, 20, 30], got {asc_values:?}"
    );
    assert_eq!(
        asc_names,
        vec!["alice", "bob", "carol"],
        "ORDER BY value ASC LIMIT 3 names should be [alice, bob, carol], got {asc_names:?}"
    );

    // --- DESC LIMIT 3: expect the 3 highest values (100, 90, 80) ---
    let desc_sql = "SELECT name, value FROM topk ORDER BY value DESC LIMIT 3";
    let desc_batches = h.execute_sql(desc_sql).await;

    let desc_names: Vec<String> = desc_batches
        .iter()
        .flat_map(|b| {
            let col = b
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("name column should be Utf8");
            (0..col.len()).map(move |i| col.value(i).to_owned())
        })
        .collect();
    let desc_values: Vec<i64> = desc_batches
        .iter()
        .flat_map(|b| {
            let col = b
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("value column should be Int64");
            (0..col.len()).map(move |i| col.value(i))
        })
        .collect();

    assert_eq!(
        desc_values,
        vec![100, 90, 80],
        "ORDER BY value DESC LIMIT 3 should return [100, 90, 80], got {desc_values:?}"
    );
    assert_eq!(
        desc_names,
        vec!["jack", "iris", "henry"],
        "ORDER BY value DESC LIMIT 3 names should be [jack, iris, henry], got {desc_names:?}"
    );

    // --- EXPLAIN should show SortPreservingMergeExec over the per-partition TopK ---
    let explain_sql = "EXPLAIN SELECT name, value FROM topk ORDER BY value ASC LIMIT 3";
    let explain_batches = h.execute_sql(explain_sql).await;

    let explain_text = common::explain_output_text(&explain_batches);

    assert!(
        explain_text.contains("SortPreservingMergeExec"),
        "EXPLAIN plan should contain SortPreservingMergeExec (per-partition TopK merged in order), \
         but got:\n{explain_text}"
    );
    // The ordered merge replaces CoalescePartitionsExec — verify it's gone.
    assert!(
        !explain_text.contains("CoalescePartitionsExec"),
        "EXPLAIN plan should NOT contain CoalescePartitionsExec with TopK, \
         but got:\n{explain_text}"
    );
}

// ---------------------------------------------------------------------------
// FLA-87: ungrouped range predicate via transform uses star-tree
// ---------------------------------------------------------------------------

/// FLA-87: ungrouped aggregation with a range predicate on a non-dimension
/// source column (event_time) must still route through the star-tree index,
/// not silently fall back to Parquet scan.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla87_ungrouped_range_on_transform_column_uses_star_tree() {
    let h = build_fla87_harness().await;
    h.assert_uses_index("SELECT SUM(value) FROM events WHERE event_time >= '2026-06-01 13:00:00'")
        .await;
}

// ---------------------------------------------------------------------------
// Tests: FLA-90 — DISTINCTCOUNTHLL must honor predicates on the scan path
// ---------------------------------------------------------------------------
//
// The bug: `query_via_scan_async` collected the HLL columns with NO filters
// applied, so sketches covered every row in the segment while non-HLL
// aggregates were correctly filtered. These tests force the scan path
// (star-tree config present, index files deleted) and self-validate against
// `COUNT(DISTINCT ...)` ground truth, which DataFusion computes
// index-independently.

fn fla90_scalar_i64(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> i64 {
    use datafusion::arrow::array::Int64Array;
    batches
        .iter()
        .find(|b| b.num_rows() > 0)
        .expect("expected a non-empty result batch")
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Int64 scalar result")
        .value(0)
}

/// Run the HLL query and its `COUNT(DISTINCT)` ground truth, asserting the
/// HLL estimate lands within ±1 of the exact distinct count of MATCHING
/// rows (HLL is near-exact at these cardinalities; the buggy whole-segment
/// sketch is far outside this window).
async fn fla90_assert_hll_matches_exact(h: &OptimizationTestHarness, where_clause: &str) {
    let hll_sql =
        format!("SELECT DISTINCTCOUNTHLL(session_id) AS d FROM events WHERE {where_clause}");
    let exact_sql =
        format!("SELECT COUNT(DISTINCT session_id) AS d FROM events WHERE {where_clause}");

    h.assert_scan_fallback(&hll_sql).await;

    let hll = fla90_scalar_i64(&h.execute_sql(&hll_sql).await);
    let exact = fla90_scalar_i64(&h.execute_sql(&exact_sql).await);

    assert!(
        (exact - 1..=exact + 1).contains(&hll),
        "DISTINCTCOUNTHLL must reflect only rows matching `{where_clause}`: \
         expected ~{exact}, got {hll} (28 = whole-segment distinct count)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla90_hll_scan_range_predicate_filters_sketch() {
    let h = build_fla90_scan_harness().await;
    // Matches the 8 `new_*` sessions on 2026-05-27 — a strict subset.
    fla90_assert_hll_matches_exact(&h, "event_time >= '2026-05-27 00:00:00'").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla90_hll_scan_equality_predicate_filters_sketch() {
    let h = build_fla90_scan_harness().await;
    // tenant=acme owns 14 of the 28 sessions.
    fla90_assert_hll_matches_exact(&h, "tenant = 'acme'").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla90_hll_scan_zero_matching_rows_returns_zero() {
    let h = build_fla90_scan_harness().await;
    // The range targets the empty 2026-05-26 gap INSIDE the segment's
    // min/max span, so stats pruning keeps the segment but zero rows match.
    let hll_sql = "SELECT DISTINCTCOUNTHLL(session_id) AS d FROM events \
                   WHERE event_time >= '2026-05-26 00:00:00' \
                   AND event_time < '2026-05-27 00:00:00'";

    h.assert_scan_fallback(hll_sql).await;

    let hll = fla90_scalar_i64(&h.execute_sql(hll_sql).await);
    assert_eq!(
        hll, 0,
        "no rows match the predicate, so the distinct count must be 0 \
         (28 = whole-segment distinct count)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla90_hll_scan_grouped_range_predicate_filters_per_group() {
    use datafusion::arrow::array::Int64Array;
    use std::collections::HashMap;

    let h = build_fla90_scan_harness().await;
    // Group by event_type with a time-range predicate on a non-dimension
    // column: each group's sketch must cover only the matching rows
    // (4 click + 4 view sessions on 2026-05-27, vs 14/14 whole-segment).
    let hll_sql = "SELECT event_type, DISTINCTCOUNTHLL(session_id) AS d, COUNT(*) AS c \
                   FROM events WHERE event_time >= '2026-05-27 00:00:00' GROUP BY event_type";

    h.assert_scan_fallback(hll_sql).await;

    let mut got: HashMap<String, (i64, i64)> = HashMap::new();
    for batch in &h.execute_sql(hll_sql).await {
        let types = extract_utf8_column(batch.column(0).as_ref());
        let distincts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64 distinct column");
        let counts = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64 count column");
        for row in 0..batch.num_rows() {
            got.insert(
                types[row].clone(),
                (distincts.value(row), counts.value(row)),
            );
        }
    }

    assert_eq!(got.len(), 2, "expected click and view groups, got {got:?}");
    for etype in ["click", "view"] {
        let (distinct, count) = got[etype];
        assert_eq!(
            count, 8,
            "{etype}: COUNT(*) should cover the 8 matching rows"
        );
        assert!(
            (3..=5).contains(&distinct),
            "{etype}: per-group sketch must cover only matching rows: \
             expected ~4 distinct sessions, got {distinct} \
             (14 = whole-segment per-group distinct count)"
        );
    }
}

/// Extract a Utf8 or Utf8View column as strings (scan results may be either).
fn extract_utf8_column(array: &dyn datafusion::arrow::array::Array) -> Vec<String> {
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::datatypes::DataType;
    match array.data_type() {
        DataType::Utf8 => {
            let arr = array.as_string::<i32>();
            (0..arr.len()).map(|i| arr.value(i).to_owned()).collect()
        }
        DataType::Utf8View => {
            let arr = array.as_string_view();
            (0..arr.len()).map(|i| arr.value(i).to_owned()).collect()
        }
        other => panic!("expected Utf8/Utf8View column, got {other}"),
    }
}

// ---------------------------------------------------------------------------
// Tests: FLA-91 — segment stats pruning must reach the PRUNED fast path
// ---------------------------------------------------------------------------
//
// A time-range query strictly outside every segment's [min, max] must be
// answered via the pruned/empty path with ZERO segments queried — including
// on live tables, where a mutable segment is always registered (and stays
// registered, empty, after the final flush). On the benchmark env this was
// the difference between "empty window = µs" and "empty window = full
// segment query": the mutable segment survived pruning unconditionally.

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla91_range_outside_all_immutable_segments_takes_pruned_path() {
    // No mutable segment: every Parquet segment's event_date stats are
    // below the translated lower bound → all pruned, zero segments.
    let h = build_events_harness().await;
    h.assert_pruned(
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2027-01-01 00:00:00'",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla91_pruned_path_with_empty_live_mutable_segment() {
    // The post-flush state of a live table: the registered mutable segment
    // is empty. It must not keep the query off the PRUNED path.
    let h = build_fla91_events_harness("").await;
    h.assert_pruned(
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2027-01-01 00:00:00'",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla91_pruned_path_with_out_of_range_live_mutable_segment() {
    // The mutable segment holds buffered rows that are ALSO outside the
    // query window — its in-memory min/max stats must prune it just like
    // Parquet stats prune immutable segments.
    let h = build_fla91_events_harness(MUTABLE_ROWS_JUNE).await;
    h.assert_pruned(
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2027-01-01 00:00:00'",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla91_in_range_mutable_segment_is_not_pruned() {
    // Over-pruning guard: the window covers ONLY the mutable segment's rows
    // (immutable segments are all May, mutable rows are June 15). The
    // mutable segment must survive pruning and be scanned.
    let h = build_fla91_events_harness(MUTABLE_ROWS_JUNE).await;
    let info = h
        .query_path("SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-01 00:00:00'")
        .await;
    assert_eq!(
        info.path,
        QueryPath::SegmentQuery,
        "expected SegmentQuery path, got: {info:?}"
    );
    assert_eq!(
        info.total_segments, 1,
        "immutable segments pruned, mutable segment kept: {info:?}"
    );
}

// ---------------------------------------------------------------------------
// Tests: FLA-93 — range predicate translation to derived time dimensions must
// be exact, not granule-coarsened
// ---------------------------------------------------------------------------
//
// The bug: `try_translate_range_predicate` replaced a raw `event_time` range
// predicate with the truncated derived-dimension predicate (`event_time > X`
// → `event_hour > trunc(X)`), preserving the original bound inclusivity. The
// translated predicate became the ONLY row filter on every execution path, so
// any bound not aligned to the dimension granularity returned wrong results:
// an exclusive lower bound dropped the entire boundary granule (undercount),
// an inclusive lower bound mid-granule pulled in the whole granule
// (overcount), with the symmetric pair on upper bounds.
//
// Ground truth for every test is hand-computed from FLA93_EVENTS_CSV in
// `tests/common` — NOT derived from the optimizer path under test.

/// Run COUNT(*) and SUM(duration_ms) with the given WHERE clause through the
/// full optimizer session and assert both against hand-computed ground truth.
async fn fla93_assert_exact(
    h: &OptimizationTestHarness,
    where_clause: &str,
    expected_count: i64,
    expected_sum: i64,
) {
    let count_sql = format!("SELECT COUNT(*) FROM events WHERE {where_clause}");
    let count = fla90_scalar_i64(&h.execute_sql(&count_sql).await);
    assert_eq!(
        count, expected_count,
        "COUNT(*) wrong for `{where_clause}`: expected {expected_count}, got {count}"
    );

    let sum_sql = format!("SELECT SUM(duration_ms) FROM events WHERE {where_clause}");
    let sum = fla90_scalar_i64(&h.execute_sql(&sum_sql).await);
    assert_eq!(
        sum, expected_sum,
        "SUM(duration_ms) wrong for `{where_clause}`: expected {expected_sum}, got {sum}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_exclusive_lower_bound_mid_granule_does_not_drop_boundary_hour() {
    // The benchmark Q03/Q08 shape: `event_time > <mid-hour instant>`.
    // Matching rows: 07:30, 07:45, 08:15 → count 3, sum 200+400+800 = 1400.
    // Pre-fix: `event_hour > '2026-06-10 07'` dropped ALL of hour 07 →
    // count 1, sum 800 (undercount).
    let h = build_fla93_hour_harness().await;
    fla93_assert_exact(&h, "event_time > '2026-06-10 07:10:00'", 3, 1400).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_inclusive_lower_bound_mid_granule_does_not_include_earlier_rows() {
    // The overcount twin: `event_time >= <mid-hour instant>` must NOT count
    // the 07:05 row. Matching rows: 07:30, 07:45, 08:15 → count 3, sum 1400.
    // Pre-fix: `event_hour >= '2026-06-10 07'` pulled in 07:05 →
    // count 4, sum 1500 (overcount).
    let h = build_fla93_hour_harness().await;
    fla93_assert_exact(&h, "event_time >= '2026-06-10 07:10:00'", 3, 1400).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_inclusive_upper_bound_mid_granule_does_not_include_later_rows() {
    // `event_time <= '07:30:00'` matches 06:30, 07:05, 07:30 → count 3,
    // sum 10+100+200 = 310.
    // Pre-fix: `event_hour <= '2026-06-10 07'` pulled in 07:45 →
    // count 4, sum 710 (overcount).
    let h = build_fla93_hour_harness().await;
    fla93_assert_exact(&h, "event_time <= '2026-06-10 07:30:00'", 3, 310).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_exclusive_upper_bound_mid_granule_does_not_drop_boundary_hour() {
    // `event_time < '07:30:00'` matches 06:30, 07:05 → count 2, sum 110.
    // Pre-fix: `event_hour < '2026-06-10 07'` dropped ALL of hour 07 →
    // count 1, sum 10 (undercount).
    let h = build_fla93_hour_harness().await;
    fla93_assert_exact(&h, "event_time < '2026-06-10 07:30:00'", 2, 110).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_exclusive_lower_bound_at_granule_start_is_still_exact() {
    // `event_time > '07:00:00'` (aligned but EXCLUSIVE) excludes only the
    // exact instant 07:00:00 — every hour-07 row after it must match:
    // 07:05, 07:30, 07:45, 08:15 → count 4, sum 1500.
    // Pre-fix: `event_hour > '2026-06-10 07'` dropped hour 07 entirely →
    // count 1, sum 800.
    let h = build_fla93_hour_harness().await;
    fla93_assert_exact(&h, "event_time > '2026-06-10 07:00:00'", 4, 1500).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_inclusive_upper_bound_at_granule_start_is_still_exact() {
    // `event_time <= '08:00:00'` (aligned but INCLUSIVE) includes the exact
    // instant 08:00:00 of hour 08 and nothing after: 06:30, 07:05, 07:30,
    // 07:45 → count 4, sum 710.
    // Pre-fix: `event_hour <= '2026-06-10 08'` pulled in 08:15 →
    // count 5, sum 1510.
    let h = build_fla93_hour_harness().await;
    fla93_assert_exact(&h, "event_time <= '2026-06-10 08:00:00'", 4, 710).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_aligned_window_remains_exact_and_uses_index() {
    // The dashboard window shape: inclusive-aligned lower + exclusive-aligned
    // upper is EXACTLY translatable — it must keep the star-tree fast path
    // and exact results. Matches hour 07: 07:05, 07:30, 07:45 → count 3,
    // sum 700.
    let h = build_fla93_hour_harness().await;
    let window = "event_time >= '2026-06-10 07:00:00' AND event_time < '2026-06-10 08:00:00'";

    h.assert_uses_index(&format!(
        "SELECT SUM(duration_ms) FROM events WHERE {window}"
    ))
    .await;
    fla93_assert_exact(&h, window, 3, 700).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_aligned_inclusive_lower_uses_index() {
    // Aligned inclusive lower bound alone must keep the star-tree path.
    let h = build_fla93_hour_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-10 07:00:00'",
    )
    .await;
    fla93_assert_exact(&h, "event_time >= '2026-06-10 07:00:00'", 4, 1500).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_misaligned_bound_routes_to_scan_fallback() {
    // Misaligned bounds cannot be answered exactly from pre-aggregated
    // star-tree nodes — the raw predicate must be kept and segments routed
    // to the scan path (NOT silently approximated via the index, and NOT
    // bailed out of SegmentQuery entirely, which would lose stats pruning).
    let h = build_fla93_hour_harness().await;
    h.assert_scan_fallback(
        "SELECT SUM(duration_ms) FROM events WHERE event_time > '2026-06-10 07:10:00'",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_misaligned_window_outside_all_segments_still_pruned() {
    // A misaligned window strictly outside every segment's [min, max] must
    // still hit the PRUNED fast path with zero segments: the raw
    // `event_time` predicate prunes via FLA-91's normalized column stats.
    let h = build_fla93_hour_harness().await;
    h.assert_pruned("SELECT SUM(duration_ms) FROM events WHERE event_time > '2027-01-01 00:23:45'")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_misaligned_bound_filters_mutable_segment_rows_exactly() {
    // The live-window scenario: buffered (mutable segment) rows mid-hour
    // with a misaligned bound. `event_time > '09:10:00'` matches only the
    // 09:40 mutable row → count 1, sum 64. All immutable rows are earlier.
    // Pre-fix: `event_hour > '2026-06-10 09'` matched nothing → count 0.
    let h = build_fla93_mutable_harness(false).await;

    let count = fla90_scalar_i64(
        &h.execute_sql("SELECT COUNT(*) FROM events WHERE event_time > '2026-06-10 09:10:00'")
            .await,
    );
    assert_eq!(
        count, 1,
        "only the 09:40 mutable row matches `event_time > 09:10:00`"
    );

    let sum = fla90_scalar_i64(
        &h.execute_sql(
            "SELECT SUM(duration_ms) FROM events WHERE event_time > '2026-06-10 09:10:00'",
        )
        .await,
    );
    assert_eq!(sum, 64, "only the 09:40 mutable row (duration 64) matches");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla103_fanout_agg_snapshot_built_at_most_once_across_repeat_queries() {
    // FLA-103: the SegmentQueryExec fan-out path memoizes the mutable
    // segment's aggregation-shaped snapshot, keyed by the same generation
    // counter as the FLA-97 full-schema snapshot cache. Running the same
    // aggregation twice through a production-configured SessionContext must
    // build the fan-out snapshot at most once, with identical results.
    let h = build_fla93_mutable_harness(false).await;
    let seg = h
        .mutable_segment
        .as_ref()
        .expect("harness was built with a mutable segment");

    let sql =
        "SELECT event_type, COUNT(*) AS c FROM events GROUP BY event_type ORDER BY event_type";

    // The query must route through SegmentQuery — the fan-out path under test.
    let info = h.query_path(sql).await;
    assert_eq!(
        info.path,
        QueryPath::SegmentQuery,
        "query must route through the SegmentQuery fan-out: {info:?}"
    );

    let r1 = h.execute_sql(sql).await;
    let builds_after_first = seg.agg_snapshot_build_count();
    assert!(
        builds_after_first >= 1,
        "first execution must reach the mutable-segment fan-out snapshot \
         (0 builds means the query never hit the path under test)"
    );
    assert_eq!(
        builds_after_first, 1,
        "first execution must build the fan-out snapshot exactly once"
    );

    let r2 = h.execute_sql(sql).await;
    assert_eq!(
        seg.agg_snapshot_build_count(),
        builds_after_first,
        "second identical query must reuse the cached fan-out snapshot"
    );

    // Results must be identical content either way (cache hit vs build).
    let fmt = |batches: &[datafusion::arrow::record_batch::RecordBatch]| {
        datafusion::arrow::util::pretty::pretty_format_batches(batches)
            .expect("format batches")
            .to_string()
    };
    let formatted = fmt(&r1);
    assert_eq!(
        formatted,
        fmt(&r2),
        "cached snapshot must not change results"
    );
    // Ground truth: immutable (click ×3, view ×2) + mutable (click ×1, view ×1).
    let collapsed: String = formatted.chars().filter(|c| *c != ' ').collect();
    assert!(
        collapsed.contains("|click|4|") && collapsed.contains("|view|3|"),
        "expected click=4 and view=3 (immutable + mutable rows merged):\n{formatted}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_day_granularity_misaligned_bound_is_exact() {
    // DATE_FROM_TIMESTAMP has the same failure mode at day granularity: any
    // sub-day bound is misaligned. `event_time > '2026-05-26 12:00:00'`
    // matches 2026-05-27 08:00, 16:00 and 2026-05-28 12:00, 20:00 from
    // EVENTS_CSV → count 4, sum 500+600+700+800 = 2600.
    // Pre-fix: `event_date > '2026-05-26'` happens to give the same rows
    // ONLY because no row falls between 12:00 and midnight on the 26th —
    // so use a bound that bites: `> '2026-05-27 10:00:00'` matches
    // 2026-05-27 16:00 and both 05-28 rows → count 3, sum 600+700+800=2100.
    // Pre-fix: `event_date > '2026-05-27'` dropped the 16:00 row →
    // count 2, sum 1500 (undercount).
    let h = build_events_harness().await;
    let count = fla90_scalar_i64(
        &h.execute_sql("SELECT COUNT(*) FROM events WHERE event_time > '2026-05-27 10:00:00'")
            .await,
    );
    assert_eq!(count, 3, "rows at 05-27 16:00, 05-28 12:00, 05-28 20:00");

    let sum = fla90_scalar_i64(
        &h.execute_sql(
            "SELECT SUM(duration_ms) FROM events WHERE event_time > '2026-05-27 10:00:00'",
        )
        .await,
    );
    assert_eq!(sum, 2100, "600 + 700 + 800");
}

// ---------------------------------------------------------------------------
// Tests: FLA-81 — range index query path assertion tests
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_index_count_star_with_range_filter_uses_inverted_count_path() {
    let h = build_range_index_harness().await;

    // Filtered COUNT(*) WHERE value >= 300 should use the INVERTED_COUNT
    // path because: no star-tree config, range index covers the predicate
    // column, and the query shape is SELECT COUNT(*) WHERE col >= val.
    // The range index filter supports can_optimize_count().
    let sql = "SELECT COUNT(*) FROM ri WHERE value >= 300";
    h.assert_inverted_count(sql).await;

    // Also verify the result is correct: values >= 300 are 300, 400, 500, 600 → 4 rows.
    let batches = h.execute_sql(sql).await;
    assert_eq!(batches.len(), 1, "should produce one batch");
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    assert_eq!(
        count, 4,
        "COUNT(*) WHERE value >= 300 should be 4, got {count}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_index_count_star_with_upper_bound_uses_inverted_count_path() {
    let h = build_range_index_harness().await;

    let sql = "SELECT COUNT(*) FROM ri WHERE value <= 200";
    h.assert_inverted_count(sql).await;

    let batches = h.execute_sql(sql).await;
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    assert_eq!(
        count, 2,
        "COUNT(*) WHERE value <= 200 should be 2, got {count}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_index_count_star_with_between_uses_inverted_count_path() {
    let h = build_range_index_harness().await;

    let sql = "SELECT COUNT(*) FROM ri WHERE value >= 200 AND value <= 400";
    h.assert_inverted_count(sql).await;

    let batches = h.execute_sql(sql).await;
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    assert_eq!(
        count, 3,
        "COUNT(*) WHERE value BETWEEN 200 AND 400 should be 3, got {count}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_index_with_equality_filter_composes_both_indexes() {
    // Build a harness with BOTH inverted index on tenant_id AND range index on value.
    let h = OptimizationTestHarness::builder()
        .table("ri", RANGE_INDEX_CSV)
        .inverted_index_columns(vec!["tenant_id".to_owned()])
        .range_index_columns(vec!["value".to_owned()])
        .build()
        .await;

    // Filtered COUNT(*) WHERE tenant_id = 'acme' AND value >= 200 should use
    // the INVERTED_COUNT path because both inverted index (equality) and range
    // index (range) filters are composed via AND.
    let sql = "SELECT COUNT(*) FROM ri WHERE tenant_id = 'acme' AND value >= 200";
    h.assert_inverted_count(sql).await;

    // Verify correct result: acme rows with value >= 200 are 200 and 300 → 2 rows.
    let batches = h.execute_sql(sql).await;
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    assert_eq!(
        count, 2,
        "COUNT(*) WHERE tenant_id='acme' AND value >= 200 should be 2, got {count}"
    );
}

// ---------------------------------------------------------------------------
// Tests: FLA-106 — per-segment vacuous-predicate elision for misaligned
// timestamp ranges
// ---------------------------------------------------------------------------
//
// A raw (misaligned) `event_time` range bound keeps the raw predicate
// (FLA-93) and used to disqualify EVERY segment from the star-tree. With
// elision, a segment whose column stats PROVE every row satisfies the bound
// (e.g. seg.min >= T for `>= T`) drops that bound for itself and serves the
// query from the star-tree; only boundary segments raw-scan.
//
// Ground truth for every test is hand-computed from the three segment CSVs
// below — NOT derived from the path under test. Timestamps carry explicit
// milliseconds so the boundary matrix can probe exact-ms inclusivity:
// SEG1.max == 2026-06-02 11:59:59.999 and SEG2.min == 2026-06-02 12:00:00.000
// are 1 ms apart.

/// `COUNT(*)` and `SUM(duration_ms)` for the WHERE clause, asserted exactly
/// against hand-computed ground truth. COUNT is the sharp tool: it detects
/// any per-segment drop/double-count with zero tolerance.
async fn fla106_assert_exact(
    h: &OptimizationTestHarness,
    where_clause: &str,
    expected_count: i64,
    expected_sum: i64,
) {
    let count = fla90_scalar_i64(
        &h.execute_sql(&format!("SELECT COUNT(*) FROM events WHERE {where_clause}"))
            .await,
    );
    assert_eq!(
        count, expected_count,
        "COUNT(*) wrong for `{where_clause}`: expected {expected_count}, got {count}"
    );
    let sum = fla90_scalar_i64(
        &h.execute_sql(&format!(
            "SELECT SUM(duration_ms) FROM events WHERE {where_clause}"
        ))
        .await,
    );
    assert_eq!(
        sum, expected_sum,
        "SUM(duration_ms) wrong for `{where_clause}`: expected {expected_sum}, got {sum}"
    );
}

/// THE feature's existence proof: a misaligned `event_time >=` bound landing
/// inside segment 1 must route segment 1 to the scan path and segments 2+3
/// (whose stats prove the bound vacuous) to the star-tree — PARTIAL path.
/// Pre-FLA-106 this query was `FULL_SCAN` with 0 segments indexed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_misaligned_lower_bound_elides_interior_segments() {
    let h = build_fla106_harness().await;
    let sql = "SELECT SUM(duration_ms) FROM events \
               WHERE event_time >= '2026-06-01 09:00:00.500'";

    let info = h.query_path(sql).await;
    assert_eq!(
        info.path,
        QueryPath::SegmentQuery,
        "expected SegmentQuery path: {info:?}"
    );
    assert_eq!(
        info.indexed_segments, 2,
        "segments 2 and 3 must elide the vacuous bound and use the star-tree: {info:?}"
    );
    assert_eq!(
        info.scan_segments, 1,
        "only boundary segment 1 may scan: {info:?}"
    );

    // Boundary inclusivity: the row AT the bound (09:00:00.500, inclusive)
    // counts; 00:10:00.000 does not. seg1 contributes 2 rows (20+40),
    // seg2+seg3 contribute all 6 rows (560+4480).
    fla106_assert_exact(&h, "event_time >= '2026-06-01 09:00:00.500'", 8, 5100).await;
}

/// Inclusive lower bound exactly AT a segment minimum: `>= SEG2.min` is
/// vacuous for segment 2 (the row at the bound satisfies `>=`), segment 1
/// (max == T − 1 ms) is stats-pruned → fully indexed path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_inclusive_lower_at_segment_min_elides() {
    let h = build_fla106_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-02 12:00:00'",
    )
    .await;
    // seg2 (3 rows, 560) + seg3 (3 rows, 4480); the 12:00:00.000 row counts.
    fla106_assert_exact(&h, "event_time >= '2026-06-02 12:00:00'", 6, 5040).await;
}

/// Exclusive lower bound exactly AT a segment minimum: `> SEG2.min` is NOT
/// vacuous for segment 2 (its row at exactly T fails `>`), so segment 2 must
/// scan while segment 3 elides → PARTIAL. An elision that confused `>` with
/// `>=` would index segment 2 and overcount by the row at T.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_exclusive_lower_at_segment_min_does_not_elide_boundary() {
    let h = build_fla106_harness().await;
    let sql = "SELECT SUM(duration_ms) FROM events WHERE event_time > '2026-06-02 12:00:00'";

    let info = h.query_path(sql).await;
    assert_eq!(info.path, QueryPath::SegmentQuery, "{info:?}");
    assert_eq!(
        info.indexed_segments, 1,
        "only segment 3 is provably vacuous under `>`: {info:?}"
    );
    assert_eq!(
        info.scan_segments, 1,
        "segment 2 must scan (row at exactly T fails `>`): {info:?}"
    );

    // seg1 pruned; seg2 scan keeps 160+320 (NOT the row at T); seg3 4480.
    fla106_assert_exact(&h, "event_time > '2026-06-02 12:00:00'", 5, 4960).await;
}

/// Exclusive lower bound 1 ms BELOW a segment minimum: `> (SEG2.min − 1ms)`
/// IS vacuous for segment 2 (min > T-1ms strictly) → fully indexed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_exclusive_lower_one_ms_below_segment_min_elides() {
    let h = build_fla106_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM events WHERE event_time > '2026-06-02 11:59:59.999'",
    )
    .await;
    fla106_assert_exact(&h, "event_time > '2026-06-02 11:59:59.999'", 6, 5040).await;
}

/// Inclusive upper bound exactly AT a segment maximum: `<= SEG1.max` is
/// vacuous for segment 1; segments 2+3 are stats-pruned → fully indexed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_inclusive_upper_at_segment_max_elides() {
    let h = build_fla106_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM events WHERE event_time <= '2026-06-02 11:59:59.999'",
    )
    .await;
    fla106_assert_exact(&h, "event_time <= '2026-06-02 11:59:59.999'", 3, 70).await;
}

/// Exclusive upper bound exactly AT a segment maximum: `< SEG2.max` is NOT
/// vacuous for segment 2 (its row at exactly U fails `<`) → segment 2
/// scans, segment 1 elides (max < U), segment 3 pruned → PARTIAL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_exclusive_upper_at_segment_max_does_not_elide_boundary() {
    let h = build_fla106_harness().await;
    let sql = "SELECT SUM(duration_ms) FROM events WHERE event_time < '2026-06-02 23:00:00'";

    let info = h.query_path(sql).await;
    assert_eq!(info.path, QueryPath::SegmentQuery, "{info:?}");
    assert_eq!(
        info.indexed_segments, 1,
        "segment 1 is provably vacuous under `<`: {info:?}"
    );
    assert_eq!(
        info.scan_segments, 1,
        "segment 2 must scan (row at exactly U fails `<`): {info:?}"
    );

    // seg1 all (70) + seg2 rows strictly before 23:00 (80+160).
    fla106_assert_exact(&h, "event_time < '2026-06-02 23:00:00'", 5, 310).await;
}

/// Inclusive upper bound exactly AT a segment maximum: `<= SEG2.max` IS
/// vacuous for segment 2 → segments 1+2 indexed, segment 3 pruned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_inclusive_upper_at_interior_segment_max_elides() {
    let h = build_fla106_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM events WHERE event_time <= '2026-06-02 23:00:00'",
    )
    .await;
    fla106_assert_exact(&h, "event_time <= '2026-06-02 23:00:00'", 6, 630).await;
}

/// Exclusive upper bound exactly at SEG2.min: segment 1 elides (max < U),
/// segment 2 is pruned (no row strictly before its own minimum) → indexed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_exclusive_upper_at_next_segment_min_elides_earlier_segment() {
    let h = build_fla106_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM events WHERE event_time < '2026-06-02 12:00:00'",
    )
    .await;
    fla106_assert_exact(&h, "event_time < '2026-06-02 12:00:00'", 3, 70).await;
}

/// BETWEEN with BOTH bounds misaligned, spanning all three segments: the
/// interior segment (both bounds vacuous) is indexed; both boundary
/// segments scan. The upper boundary probes ms inclusivity: the row at
/// 08:45:10.123 is 1 ms past the bound and must be excluded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_between_both_bounds_misaligned_indexes_interior_segment() {
    let h = build_fla106_harness().await;
    let window = "event_time >= '2026-06-01 09:00:00.500' \
                  AND event_time <= '2026-06-03 08:45:10.122'";
    let sql = format!("SELECT SUM(duration_ms) FROM events WHERE {window}");

    let info = h.query_path(&sql).await;
    assert_eq!(info.path, QueryPath::SegmentQuery, "{info:?}");
    assert_eq!(
        info.indexed_segments, 1,
        "interior segment 2 must elide the whole BETWEEN: {info:?}"
    );
    assert_eq!(
        info.scan_segments, 2,
        "boundary segments 1 and 3 must scan: {info:?}"
    );

    // seg1: rows at 09:00:00.500, 11:59:59.999 (20+40); seg2: all (560);
    // seg3: only 01:00:00.000 (640) — 08:45:10.123 is 1 ms past the bound.
    fla106_assert_exact(&h, window, 6, 1260).await;
}

/// Aligned (midnight) bound regression guard: still translated to the
/// `event_date` dimension by the optimizer — index path, exact results.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_aligned_midnight_bound_still_translates_and_uses_index() {
    let h = build_fla106_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-02 00:00:00'",
    )
    .await;
    // event_date >= '2026-06-02': seg1's 11:59:59.999 row + seg2 + seg3.
    fla106_assert_exact(&h, "event_time >= '2026-06-02 00:00:00'", 7, 5080).await;
}

/// Misaligned bound after every segment maximum: stats pruning (FLA-91)
/// must still answer via the PRUNED fast path — elision must not regress it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_bound_after_all_maxima_still_pruned() {
    let h = build_fla106_harness().await;
    h.assert_pruned(
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-04 07:08:09'",
    )
    .await;
}

/// Misaligned bound before every segment minimum: vacuous everywhere →
/// every immutable segment elides and uses the star-tree.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_bound_before_all_minima_fully_elides() {
    let h = build_fla106_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-05-31 18:30:00'",
    )
    .await;
    fla106_assert_exact(&h, "event_time >= '2026-05-31 18:30:00'", 9, 5110).await;
}

/// All five aggregate functions through MIXED paths (boundary scan + elided
/// star-tree + mutable scan), each asserted exactly against hand-computed
/// ground truth (HLL against the exact distinct count; at cardinality 8
/// with log2m=8 linear counting the estimate must land within ±1).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_all_aggregates_exact_across_mixed_paths_with_mutable() {
    use datafusion::arrow::array::Int64Array;

    let h = build_fla106_harness_with_mutable().await;
    h.ctx
        .register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());

    let window = "event_time >= '2026-06-01 09:00:00.500'";
    let sql = format!(
        "SELECT COUNT(*), SUM(duration_ms), MIN(duration_ms), MAX(duration_ms), \
         DISTINCTCOUNTHLL(user_id) FROM events WHERE {window}"
    );

    // Path: seg1 scans (boundary), seg2+seg3 elide (star-tree), the mutable
    // segment always scans → PARTIAL with exactly 2 indexed / 2 scanning.
    let info = h.query_path(&sql).await;
    assert_eq!(info.path, QueryPath::SegmentQuery, "{info:?}");
    assert_eq!(info.indexed_segments, 2, "{info:?}");
    assert_eq!(
        info.scan_segments, 2,
        "boundary segment 1 + mutable segment must scan: {info:?}"
    );

    let batches = h.execute_sql(&sql).await;
    let batch = batches.iter().find(|b| b.num_rows() > 0).expect("result");
    let col_i64 = |i: usize| -> i64 {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap_or_else(|| panic!("column {i} should be Int64"))
            .value(0)
    };

    // Mutable rows are included EXACTLY once: COUNT 10 (2 seg1 + 3 seg2 +
    // 3 seg3 + 2 mutable); 8 would mean dropped, 12 double-counted.
    assert_eq!(col_i64(0), 10, "COUNT(*) across mixed paths");
    assert_eq!(col_i64(1), 20_460, "SUM = 60 + 560 + 4480 + 15360");
    assert_eq!(col_i64(2), 20, "MIN is the boundary-scan row at the bound");
    assert_eq!(col_i64(3), 10_240, "MAX comes from the mutable segment");

    // Exact distinct users in-window: u1..u8 = 8 (u1 and u3 straddle paths).
    let exact = fla90_scalar_i64(
        &h.execute_sql(&format!(
            "SELECT COUNT(DISTINCT user_id) FROM events WHERE {window}"
        ))
        .await,
    );
    assert_eq!(exact, 8, "ground-truth distinct users");
    let hll = col_i64(4);
    assert!(
        (hll - exact).abs() <= 1,
        "DISTINCTCOUNTHLL={hll} diverged from COUNT(DISTINCT)={exact} — \
         cross-path sketch merge is broken"
    );
}

/// Grouped HLL across mixed paths: the 06-02 group receives partial results
/// from BOTH the boundary scan (seg1's 11:59:59.999 row) and an elided
/// star-tree segment (seg2) — sketches must union per group, not
/// double-count; the 06-03 group merges star-tree + mutable rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_grouped_hll_matches_exact_across_mixed_paths() {
    use datafusion::arrow::array::{Int64Array, StringArray};
    use std::collections::HashMap;

    let h = build_fla106_harness_with_mutable().await;
    h.ctx
        .register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());

    let window = "event_time >= '2026-06-01 09:00:00.500'";
    let hll_sql = format!(
        "SELECT event_date, DISTINCTCOUNTHLL(user_id) AS d FROM events \
         WHERE {window} GROUP BY event_date"
    );
    let exact_sql = format!(
        "SELECT event_date, COUNT(DISTINCT user_id) AS d FROM events \
         WHERE {window} GROUP BY event_date"
    );

    let info = h.query_path(&hll_sql).await;
    assert_eq!(info.path, QueryPath::SegmentQuery, "{info:?}");
    assert!(
        info.indexed_segments == 2 && info.scan_segments == 2,
        "expected 2 elided + 2 scanning segments: {info:?}"
    );

    let collect_map = |batches: Vec<datafusion::arrow::record_batch::RecordBatch>| {
        let mut m: HashMap<String, i64> = HashMap::new();
        for b in &batches {
            let dates = b
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("event_date Utf8");
            let vals = b
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count Int64");
            for r in 0..b.num_rows() {
                m.insert(dates.value(r).to_owned(), vals.value(r));
            }
        }
        m
    };

    let hll = collect_map(h.execute_sql(&hll_sql).await);
    let exact = collect_map(h.execute_sql(&exact_sql).await);

    // Hand-computed: 06-01 {u2}=1; 06-02 {u3,u4,u5}=3 (u3 arrives via BOTH
    // the seg1 scan and the elided seg2 star-tree — union, not 4);
    // 06-03 {u1,u6,u7} ∪ mutable {u1,u8} = 4.
    let expected: HashMap<String, i64> = HashMap::from([
        ("2026-06-01".to_owned(), 1),
        ("2026-06-02".to_owned(), 3),
        ("2026-06-03".to_owned(), 4),
    ]);
    assert_eq!(exact, expected, "COUNT(DISTINCT) ground truth mismatch");
    assert_eq!(
        hll.keys().collect::<std::collections::HashSet<_>>(),
        exact.keys().collect::<std::collections::HashSet<_>>(),
        "HLL and exact must produce the same date groups"
    );
    for (date, &exact_v) in &exact {
        let hll_v = hll[date];
        assert!(
            (hll_v - exact_v).abs() <= 1,
            "DISTINCTCOUNTHLL({date})={hll_v} diverged from exact {exact_v}"
        );
    }
}

/// Mutable-segment union sanity at the elision boundary: a misaligned bound
/// inside the mutable window keeps every immutable segment pruned and
/// filters mutable rows exactly (neither dropped nor double-counted).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_misaligned_bound_inside_mutable_window_exact() {
    let h = build_fla106_harness_with_mutable().await;
    // Only the 22:30:00.500 mutable row is past the bound; the 22:00:00.000
    // row and every immutable row are before it.
    fla106_assert_exact(&h, "event_time > '2026-06-03 22:00:00'", 1, 10_240).await;
    // And at the exact mutable row timestamp, inclusive keeps it.
    fla106_assert_exact(&h, "event_time >= '2026-06-03 22:30:00.500'", 1, 10_240).await;
}

// FLA-189: these fixtures must enter ManagedQuery's admission schema. Direct
// SessionContext queries never encounter the mutable-provider optimizer guard.

fn fla189_rows(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> Vec<Vec<String>> {
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(move |row| {
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        datafusion::arrow::util::display::array_value_to_string(
                            column.as_ref(),
                            row,
                        )
                        .unwrap()
                    })
                    .collect()
            })
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_indexed_sealed_and_hot_count_order_limit() {
    fla189_count_order_limit(FLA189_HOT).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_indexed_sealed_and_empty_hot_count_order_limit() {
    fla189_count_order_limit("").await;
}

async fn fla189_count_order_limit(hot: &str) {
    for managed in [false, true] {
        let h = fla189_harness(hot, managed, false).await;
        let sql = "SELECT event_hour AS time_bucket,event_type,COUNT(*) AS value FROM events WHERE event_hour >= '2026-10-29 13' GROUP BY time_bucket,event_type ORDER BY time_bucket ASC,event_type ASC LIMIT 480";
        let started = std::time::Instant::now();
        let info = h.query_path(sql).await;
        let plan_elapsed = started.elapsed();
        let result = h.execute_sql(sql).await;
        println!(
            "FLA189 frozen fixture managed={managed} hot_rows={} plan_us={} total_us={} path={info:?} result={:?}",
            if hot.is_empty() { 0 } else { 2 },
            plan_elapsed.as_micros(),
            started.elapsed().as_micros(),
            fla189_rows(&result)
        );
        assert_eq!(
            info.path,
            QueryPath::SegmentQuery,
            "managed={managed}, empty_hot={}: {info:?}",
            hot.is_empty()
        );
        assert_eq!(
            info.indexed_segments, 2,
            "both sealed files must contribute through their indexes: {info:?}"
        );
        let first = if hot.is_empty() { "1" } else { "2" };
        assert_eq!(
            fla189_rows(&result),
            vec![
                vec!["2026-10-29 13", "click", first],
                vec!["2026-10-29 13", "view", "1"],
                vec!["2026-10-29 14", "click", "1"],
                vec!["2026-10-29 14", "view", first],
                vec!["2026-10-29 15", "click", "1"],
            ]
        );
        let count = "SELECT COUNT(*) AS value FROM events WHERE event_hour >= '2026-10-29 13'";
        assert!(h.query_path(count).await.indexed_segments >= 2);
        assert_eq!(
            fla90_scalar_i64(&h.execute_sql(count).await),
            if hot.is_empty() { 5 } else { 7 }
        );
        assert_eq!(
            fla90_scalar_i64(
                &h.execute_sql("SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-30 00'")
                    .await
            ),
            0
        );
        assert_eq!(fla189_rows(&h.execute_sql("SELECT event_type,COUNT(*) FROM events WHERE event_hour >= '2026-10-29 14' GROUP BY event_type ORDER BY COUNT(*) DESC,event_type LIMIT 1").await), vec![vec!["click", "2"]]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_mixed_index_aggregates_and_hll() {
    let h = fla189_harness(FLA189_HOT, true, true).await;
    let sql = "SELECT SUM(duration_ms),MIN(duration_ms),MAX(duration_ms),COUNT(*) FROM events WHERE event_hour >= '2026-10-29 13'";
    h.assert_partial_index(sql).await;
    assert_eq!(
        fla189_rows(&h.execute_sql(sql).await),
        vec![vec!["280", "10", "70", "7"]]
    );
    let hll = "SELECT DISTINCTCOUNTHLL(session) FROM events WHERE event_hour >= '2026-10-29 13'";
    h.assert_partial_index(hll).await;
    assert_eq!(
        fla90_scalar_i64(&h.execute_sql(hll).await),
        4,
        "overlapping session a/b across sealed and hot must merge sketches, never sum estimates"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_snapshot_aliases_append_and_expiry() {
    use rust_olap::managed_query::ManagedQuery;
    let h = fla189_harness(FLA189_HOT, true, false).await;
    let query = ManagedQuery::begin(&h.ctx, None).await.unwrap();
    let sql = "SELECT event_type,COUNT(*) FROM events GROUP BY event_type ORDER BY event_type";
    // Binding a table captures the selected view before any later append.
    let df = query.sql(sql).await.unwrap();
    let segment = h.mutable_segment.as_ref().unwrap();
    let appended = batch_from_csv(
        &segment.snapshot().unwrap()[0].schema(),
        "event_hour,event_type,duration_ms,session\n2026-10-29 13,click,999,new\n",
    );
    segment.append(appended, 1).unwrap();
    // The writer publishes the new hot rows; the query bound above keeps the
    // snapshot it planned with.
    h.mutable_provider
        .as_ref()
        .expect("the harness registers its live provider")
        .publish_current("events")
        .unwrap();
    let plan = query.plan(df).await.unwrap();
    // An admission bound before an append: the harness cannot replay it, so
    // guard the bound plan directly (FLA-201).
    common::record_plan(sql, plan.as_ref());
    assert_eq!(extract_query_path(&plan).indexed_segments, 2);
    let batches = datafusion::physical_plan::collect(plan, query.ctx.task_ctx())
        .await
        .unwrap();
    assert_eq!(
        fla189_rows(&batches),
        vec![vec!["click", "4"], vec!["view", "3"]]
    );
    let aliases = "SELECT (SELECT COUNT(*) FROM events a WHERE a.event_hour >= '2026-10-29 13') AS a,(SELECT COUNT(*) FROM events b WHERE b.event_hour >= '2026-10-29 13') AS b";
    // `ManagedQuery::collect` plans and executes internally; guard the plan
    // it runs from the same admitted state (FLA-201).
    common::record_plan(
        aliases,
        query
            .plan(query.sql(aliases).await.unwrap())
            .await
            .unwrap()
            .as_ref(),
    );
    assert_eq!(
        fla189_rows(&query.collect(aliases).await.unwrap()),
        vec![vec!["7", "7"]]
    );
    assert_eq!(
        fla90_scalar_i64(&h.execute_sql("SELECT COUNT(*) FROM events").await),
        8
    );
    query.lifetime.cancel();
    fla189_assert_lifetime_error(
        query.collect(sql).await.unwrap_err(),
        rust_olap::read_lifetime::ReadLifetimeError::Cancelled,
    );
    let expired = ManagedQuery::begin(&h.ctx, Some(std::time::Duration::from_secs(1)))
        .await
        .unwrap();
    let df = expired.sql(sql).await.unwrap();
    let plan = df.create_physical_plan().await.unwrap();
    common::record_plan(sql, plan.as_ref());
    assert_eq!(extract_query_path(&plan).indexed_segments, 2);
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    fla189_assert_lifetime_error(
        datafusion::physical_plan::collect(Arc::clone(&plan), h.ctx.task_ctx())
            .await
            .unwrap_err()
            .into(),
        rust_olap::read_lifetime::ReadLifetimeError::DeadlineExceeded,
    );
    fla189_assert_lifetime_error(
        datafusion::physical_plan::collect(plan, expired.ctx.task_ctx())
            .await
            .unwrap_err()
            .into(),
        rust_olap::read_lifetime::ReadLifetimeError::DeadlineExceeded,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_http_managed_streaming_uses_sealed_indexes() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;
    for hot in ["", FLA189_HOT] {
        let h = fla189_harness(hot, true, false).await;
        let state = http_api::AppState {
            ctx: h.ctx.clone(),
            catalog: Arc::clone(&h.catalog),
            start_time: std::time::Instant::now(),
            ingestion_health: Arc::new(RwLock::new(std::collections::HashMap::new())),
            task_health: Arc::new(RwLock::new(std::collections::HashMap::new())),
            recovery: rust_olap::health::new_recovery_registry(),
            query_timeout: std::time::Duration::from_secs(30),
            metrics_handle: None,
        };
        let sql = "SELECT event_hour AS time_bucket,event_type,COUNT(*) AS value FROM events WHERE event_hour >= '2026-10-29 13' GROUP BY time_bucket,event_type ORDER BY time_bucket ASC,event_type ASC LIMIT 480";
        // The HTTP handler admits through `ManagedQuery::begin`, the same
        // admission `query_path` uses; recording it here guards the plan the
        // endpoint executes (FLA-201).
        let _ = h.query_path(sql).await;
        let response = http_api::create_router(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/query/sql")
                    .header("content-type", "application/json")
                    .header("X-Include-Stats", "true")
                    .body(Body::from(serde_json::json!({"sql": sql}).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let response: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            response["query_stats"]["segments_indexed"], 2,
            "HTTP must report actual sealed index contribution: {response}"
        );
        let first = if hot.is_empty() { 1 } else { 2 };
        assert_eq!(
            response["result_table"]["rows"],
            serde_json::json!([
                ["2026-10-29 13", "click", first],
                ["2026-10-29 13", "view", 1],
                ["2026-10-29 14", "click", 1],
                ["2026-10-29 14", "view", first],
                ["2026-10-29 15", "click", 1]
            ])
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_captured_hot_survives_indexed_flush_publication() {
    let h = fla189_harness(FLA189_HOT, true, false).await;
    let query = rust_olap::managed_query::ManagedQuery::begin(&h.ctx, None)
        .await
        .unwrap();
    let sql = "SELECT event_type,COUNT(*) FROM events WHERE event_hour >= '2026-10-29 13' GROUP BY event_type ORDER BY event_type";
    let df = query.sql(sql).await.unwrap();
    let source = h.mutable_segment.as_ref().unwrap();
    let provider = h.mutable_provider.as_ref().unwrap();
    let (captured, offset) = source.freeze_capture().unwrap();
    let schema = captured.to_vec()[0].schema();
    let config = h
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .star_tree_config()
        .cloned();
    let data_dir = h.tmp_dir.path().join("data");
    let sink = h
        .ctx
        .state()
        .config()
        .get_extension::<rust_olap::iceberg_sink::IcebergSink>()
        .expect("the harness session carries the writer's sink");
    let metadata = common::seal_with(
        &sink,
        common::SealSpec::new(&data_dir, "events", schema, captured.to_vec(), 0, offset).indexes(
            rust_olap::ingestion::flush::SealIndexConfig {
                star_tree: config.as_ref(),
                ..Default::default()
            },
        ),
    )
    .await;
    {
        let mut catalog = h.catalog.write().unwrap();
        catalog.add_segment("events", metadata).unwrap();
    }
    let retired_rows = source.num_rows();
    provider
        .publish_sealed(&h.catalog, "events", source)
        .unwrap();
    assert_eq!(
        source.num_rows(),
        retired_rows,
        "the retired mutable segment keeps its rows for older snapshots"
    );
    let plan = query.plan(df).await.unwrap();
    // Admission captured before the flush published: guard the bound plan
    // directly (FLA-201).
    common::record_plan(sql, plan.as_ref());
    assert_eq!(
        extract_query_path(&plan).indexed_segments,
        2,
        "old admission retains original sealed membership"
    );
    let result = datafusion::physical_plan::collect(plan, query.ctx.task_ctx())
        .await
        .unwrap();
    assert_eq!(
        fla189_rows(&result),
        vec![vec!["click", "4"], vec!["view", "3"]]
    );
    let new_info = h.query_path(sql).await;
    assert_eq!(
        new_info.indexed_segments, 3,
        "fresh admission includes newly sealed index"
    );
    assert_eq!(
        fla189_rows(&h.execute_sql(sql).await),
        vec![vec!["click", "4"], vec!["view", "3"]],
        "publication must transfer hot ownership exactly once"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_nullable_count_and_mutable_invalidation() {
    // The upsert-table fixture lives in `tests/common` (shared with the
    // FLA-194 plan baseline — FLA-194 finding 3).
    let h = build_upsert_nullable_harness(true).await;
    let sql = "SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM t WHERE country = 'US'";
    let raw = h.execute_sql("SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM t WHERE page_url IN ('/a','/b')").await;
    println!(
        "FLA189 nullable raw={:?} hot_nulls={:?}",
        fla189_rows(&raw),
        h.mutable_segment
            .as_ref()
            .unwrap()
            .snapshot()
            .unwrap()
            .iter()
            .map(|b| b.column(4).null_count())
            .collect::<Vec<_>>()
    );
    // The direct (unmanaged) plan of the same statement, guarded like every
    // harness statement: planned once, recorded, then executed. A managed
    // harness's tables carry the reader policy, which refuses an unmanaged read,
    // so the same fixture is built unmanaged.
    let direct = build_upsert_nullable_harness(false).await;
    let direct_plan = direct
        .ctx
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    record_plan(sql, direct_plan.as_ref());
    let direct = datafusion::physical_plan::collect(direct_plan, direct.ctx.task_ctx())
        .await
        .unwrap();
    println!("FLA189 nullable direct_index={:?}", fla189_rows(&direct));
    assert_eq!(fla189_rows(&raw), vec![vec!["2", "4", "30"]]);
    let query = rust_olap::managed_query::ManagedQuery::begin(&h.ctx, None)
        .await
        .unwrap();
    let df = query.sql(sql).await.unwrap();
    h.mutable_segment
        .as_ref()
        .unwrap()
        .invalidate_row(0)
        .unwrap();
    h.mutable_provider
        .as_ref()
        .expect("the harness registers its live provider")
        .publish_current("events")
        .unwrap();
    let plan = query.plan(df).await.unwrap();
    // Admitted before the row invalidation: guard the bound plan directly
    // (FLA-201).
    common::record_plan(sql, plan.as_ref());
    assert_eq!(extract_query_path(&plan).indexed_segments, 1);
    let batches = datafusion::physical_plan::collect(plan, query.ctx.task_ctx())
        .await
        .unwrap();
    assert_eq!(
        fla189_rows(&batches),
        vec![vec!["2", "4", "30"]],
        "admitted validity must survive later invalidation and COUNT(column) must exclude NULL"
    );
    let info = h.query_path(sql).await;
    assert_eq!(
        info.indexed_segments, 1,
        "unmodified sealed index remains eligible"
    );
    assert_eq!(
        fla189_rows(&h.execute_sql(sql).await),
        vec![vec!["1", "3", "10"]],
        "fresh admission must exclude invalidated hot row"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_all_valid_capture_ignores_later_disk_bitmap() {
    let h = fla189_harness(FLA189_HOT, true, false).await;
    let query = rust_olap::managed_query::ManagedQuery::begin(&h.ctx, None)
        .await
        .unwrap();
    let sql = "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-29 13'";
    let df = query.sql(sql).await.unwrap();
    let id = h
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .segments()[0]
        .id
        .clone();
    rust_olap::bitmap_registry::register_bitmap(
        &h.bitmaps,
        "events",
        &id,
        roaring::RoaringBitmap::from_iter([0, 1]),
    )
    .unwrap();
    h.mutable_provider
        .as_ref()
        .expect("the harness registers its live provider")
        .publish_current("events")
        .unwrap();
    let plan = query.plan(df).await.unwrap();
    // Admitted before the later registry bitmap: guard the bound plan directly
    // (FLA-201).
    common::record_plan(sql, plan.as_ref());
    assert_eq!(
        extract_query_path(&plan).indexed_segments,
        2,
        "all-valid admission retains both indexes despite a later registry bitmap"
    );
    let result = datafusion::physical_plan::collect(plan, query.ctx.task_ctx())
        .await
        .unwrap();
    assert_eq!(
        fla90_scalar_i64(&result),
        7,
        "physical planning must not recapture later validity"
    );
    let fresh = h.query_path(sql).await;
    assert_eq!(
        fresh.indexed_segments, 1,
        "fresh admission must not index invalidated sealed rows"
    );
    assert_eq!(fla90_scalar_i64(&h.execute_sql(sql).await), 6);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_derived_hour_index_and_hot_full_schema() {
    let h = build_fla93_mutable_harness(true).await;
    let sql = "SELECT event_hour AS time_bucket,event_type,COUNT(*) AS value FROM events WHERE event_hour >= '2026-06-10 07' GROUP BY time_bucket,event_type ORDER BY time_bucket ASC,event_type ASC LIMIT 480";
    let info = h.query_path(sql).await;
    assert_eq!(info.path, QueryPath::SegmentQuery);
    assert_eq!(info.indexed_segments, 1);
    assert_eq!(
        fla189_rows(&h.execute_sql(sql).await),
        vec![
            vec!["2026-06-10 07", "click", "2"],
            vec!["2026-06-10 07", "view", "1"],
            vec!["2026-06-10 08", "view", "1"],
            vec!["2026-06-10 09", "click", "1"],
            vec!["2026-06-10 09", "view", "1"],
        ]
    );
    let count = "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-06-10 07'";
    assert_eq!(h.query_path(count).await.indexed_segments, 1);
    assert_eq!(fla90_scalar_i64(&h.execute_sql(count).await), 6);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_direct_extension_plan_keeps_original_admitted_deadline() {
    use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
    let h = fla189_harness(FLA189_HOT, true, false).await;
    let query = rust_olap::managed_query::ManagedQuery::begin(
        &h.ctx,
        Some(std::time::Duration::from_secs(1)),
    )
    .await
    .unwrap();
    let planner_sink = common::planner_sink(&h.tmp_dir.path().join("data"));
    let planner =
        DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(SegmentQueryPlanner::new(
            Arc::clone(&h.catalog),
            h.tmp_dir.path().join("data"),
            Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(
                64 * 1024 * 1024,
            )),
            None,
            None,
            None,
            Arc::clone(&planner_sink),
        ))]);
    let state = query.ctx.state();
    let mut plans = Vec::new();
    for sql in [
        "SELECT COUNT(*) FROM events",
        "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-29 13'",
        "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-29 14'",
    ] {
        let logical = query.sql(sql).await.unwrap().into_optimized_plan().unwrap();
        let plan = planner
            .create_physical_plan(&logical, &state)
            .await
            .unwrap();
        assert!(matches!(
            extract_query_path(&plan).path,
            QueryPath::SegmentQuery | QueryPath::MetadataOnly
        ));
        // Built by a bespoke planner over the admitted state, so the harness
        // cannot record it: guard it here with the same naming and filters
        // (FLA-201).
        common::record_plan(sql, plan.as_ref());
        plans.push(plan);
    }
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    for plan in plans {
        fla189_assert_lifetime_error(
            datafusion::physical_plan::collect(plan, h.ctx.task_ctx())
                .await
                .unwrap_err()
                .into(),
            rust_olap::read_lifetime::ReadLifetimeError::DeadlineExceeded,
        );
    }
}

fn fla189_assert_lifetime_error(
    error: anyhow::Error,
    expected: rust_olap::read_lifetime::ReadLifetimeError,
) {
    assert!(
        error.chain().any(|cause| cause
            .downcast_ref::<rust_olap::read_lifetime::ReadLifetimeError>()
            == Some(&expected)),
        "expected typed {expected:?}, got: {error:#}"
    );
}

fn fla191_star_count(
    index: &rust_olap::star_tree::builder::StarTreeIndex,
    column: &str,
) -> anyhow::Result<datafusion::arrow::record_batch::RecordBatch> {
    rust_olap::star_tree::query::StarTreeQuerier::new(index).query(
        &[],
        &[],
        &[],
        &[],
        &[],
        &[(column.to_owned(), AggregationFunction::Count)],
    )
}

fn fla191_request(column: &str) -> rust_olap::segment_query::AggregationRequest {
    rust_olap::segment_query::AggregationRequest {
        group_by: vec![],
        aggregates: vec![rust_olap::segment_query::AggregateExpr {
            column: column.to_owned(),
            function: rust_olap::segment_query::AggFunction::Count,
        }],
        predicates: vec![],
        range_predicates: vec![],
        exclusion_predicates: vec![],
        in_predicates: vec![],
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla191_genuine_legacy_native_count_scans_but_other_metrics_stay_indexed() {
    for managed in [false, true] {
        let h = build_fla191_legacy_harness(managed).await;
        install_legacy_star_tree_index(&h);
        let sql = "SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM t WHERE country = 'US'";
        h.assert_scan_fallback(sql).await;
        assert_eq!(
            fla189_rows(&h.execute_sql(sql).await),
            vec![vec!["2", "4", "30"]]
        );
        let unaffected = "SELECT COUNT(*),SUM(duration_ms),DISTINCTCOUNTHLL(session) FROM t WHERE country = 'US'";
        h.ctx
            .register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());
        h.assert_partial_index(unaffected).await;
        assert_eq!(
            fla189_rows(&h.execute_sql(unaffected).await),
            vec![vec!["4", "30", "2"]],
            "legacy COUNT(*)/SUM/HLL remain accelerated and hot HLL merges"
        );
    }
}

// The public writer accepts in-memory metric stores. Materialize the actual old
// reader's states without replacing its provenance or rebuilding any aggregates.
fn fla191_materialize_legacy(
    mut index: rust_olap::star_tree::builder::StarTreeIndex,
) -> rust_olap::star_tree::builder::StarTreeIndex {
    use rust_olap::star_tree::builder::{
        InMemoryMetrics, METRIC_TAG_BINARY, METRIC_TAG_FLOAT64, METRIC_TAG_INT64, MetricStore,
        MetricValue,
    };
    let columns = (0..index.metric_specs.len())
        .map(|column| {
            let tag = index.metric_store.metric_tag(column).unwrap();
            (0..index.num_docs)
                .map(|row| match tag {
                    METRIC_TAG_INT64 => {
                        MetricValue::Int64(index.metric_store.read_i64(column, row).unwrap())
                    }
                    METRIC_TAG_FLOAT64 => {
                        MetricValue::Float64(index.metric_store.read_f64(column, row).unwrap())
                    }
                    METRIC_TAG_BINARY => {
                        MetricValue::Binary(index.metric_store.read_bytes(column, row).unwrap())
                    }
                    other => panic!("unexpected actual legacy metric type tag: {other}"),
                })
                .collect()
        })
        .collect();
    index.metric_store = MetricStore::InMemory(InMemoryMetrics { columns });
    index
}

#[test]
fn fla191_legacy_round_trip_never_certifies_and_atomic_cache_replacement_reloads() {
    use rust_olap::star_tree::builder::{StarTreeBuilder, StarTreeIndex};
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("star_tree.idx");
    std::fs::copy(fla191_fixture("legacy-star-tree.idx"), &path).unwrap();
    let cache = rust_olap::index_cache::StarTreeIndexCache::new(1024 * 1024);
    let legacy = cache.get_or_load(&path).unwrap();
    assert!(
        fla191_star_count(&legacy, "duration_ms").is_err(),
        "genuine old artifact contains wrong COUNT(column), must reject direct service"
    );
    assert_eq!(
        fla90_scalar_i64(&[fla191_star_count(&legacy, "*").unwrap()]),
        2
    );
    let rewritten = root.path().join("legacy-rewritten.idx");
    fla191_materialize_legacy(StarTreeIndex::read_from(&path).unwrap())
        .write_to(&rewritten)
        .unwrap();
    let reread = StarTreeIndex::read_from(&rewritten).unwrap();
    assert!(
        fla191_star_count(&reread, "duration_ms").is_err(),
        "read-write cannot certify precomputed wrong states"
    );
    assert_eq!(
        fla90_scalar_i64(&[fla191_star_count(&reread, "*").unwrap()]),
        2
    );
    let corrected = StarTreeBuilder::build(&[fla191_raw_batch()], &fla191_config()).unwrap();
    let replacement = root.path().join("replacement.idx");
    corrected.write_to(&replacement).unwrap();
    let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
    std::fs::File::open(&replacement)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(modified))
        .unwrap();
    std::fs::rename(&replacement, &path).unwrap();
    let current = cache.get_or_load(&path).unwrap();
    assert!(
        !Arc::ptr_eq(&legacy, &current),
        "same path and mtime replacement must refresh cached capability and states"
    );
    assert_eq!(cache.miss_count(), 2);
    assert_eq!(
        fla90_scalar_i64(&[fla191_star_count(&current, "duration_ms").unwrap()]),
        1
    );
    assert!(
        fla191_star_count(&legacy, "duration_ms").is_err(),
        "old lazy Arc cannot acquire the replacement's certification"
    );
    assert_eq!(
        fla90_scalar_i64(&[fla191_star_count(&legacy, "*").unwrap()]),
        2
    );
}

#[test]
fn fla191_foreign_iceberg_segment_respects_artifact_count_capability() {
    use rust_olap::iceberg_startree::segment::IcebergStarTreeSegment;
    use rust_olap::segment_query::Segment;
    use rust_olap::star_tree::builder::{StarTreeBuilder, StarTreeIndex};
    let legacy = IcebergStarTreeSegment::new(
        Arc::from("lake.bench.events"),
        rust_olap::index_catalog::SnapshotId(17),
        Arc::new(StarTreeIndex::read_from(&fla191_fixture("legacy-star-tree.idx")).unwrap()),
        fla191_config(),
    );
    assert!(
        !legacy.can_use_index(&fla191_request("duration_ms")),
        "foreign admission cannot trust legacy COUNT(column)"
    );
    assert!(legacy.query(&fla191_request("duration_ms")).is_err());
    assert!(legacy.can_use_index(&fla191_request("*")));
    assert_eq!(
        fla90_scalar_i64(&[legacy.query(&fla191_request("*")).unwrap()]),
        2
    );
    let corrected = IcebergStarTreeSegment::new(
        Arc::from("lake.bench.events"),
        rust_olap::index_catalog::SnapshotId(17),
        Arc::new(StarTreeBuilder::build(&[fla191_raw_batch()], &fla191_config()).unwrap()),
        fla191_config(),
    );
    assert!(corrected.can_use_index(&fla191_request("duration_ms")));
    assert_eq!(
        fla90_scalar_i64(&[corrected.query(&fla191_request("duration_ms")).unwrap()]),
        1
    );
}

#[test]
fn fla191_count_column_hash_change_does_not_invalidate_unaffected_configs() {
    let mut config = fla191_config();
    assert_ne!(
        config.config_hash(),
        "8bfd74eccf648eb0ab9f547db40bf6bd3b766f71752da6560bb86c73864dbcce",
        "COUNT(column) semantics change should schedule a rebuild of this old config"
    );
    for metric in &mut config.metric_aggregations {
        if metric.column != "*" {
            metric
                .functions
                .retain(|function| *function != AggregationFunction::Count);
        }
    }
    assert_eq!(
        config.config_hash(),
        "8b38ec9ded86e6b25cb01be178685fff245bc3ed3f5e7d6834ec222c34a66560",
        "COUNT(*)/SUM/HLL-only config hashes must remain byte-for-byte compatible"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla191_corrected_count_nullable_types_all_null_and_roundtrip() {
    use datafusion::arrow::array::{Int64Array, StringArray};
    use rust_olap::star_tree::builder::{StarTreeBuilder, StarTreeIndex};
    let source = fla191_raw_batch();
    let mut columns = source.columns().to_vec();
    columns[4] = Arc::new(Int64Array::from(vec![None::<i64>, None]));
    columns[5] = Arc::new(StringArray::from(vec![Some("a"), None]));
    let all_null =
        datafusion::arrow::record_batch::RecordBatch::try_new(source.schema(), columns).unwrap();
    let mut config = fla191_config();
    config
        .metric_aggregations
        .last_mut()
        .unwrap()
        .functions
        .push(AggregationFunction::Count);
    let index = StarTreeBuilder::build(&[all_null.clone()], &config).unwrap();
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("corrected.idx");
    index.write_to(&path).unwrap();
    let restored = StarTreeIndex::read_from(&path).unwrap();
    for (column, expected) in [("duration_ms", 0), ("session", 1), ("*", 2)] {
        assert_eq!(
            fla90_scalar_i64(&[fla191_star_count(&restored, column).unwrap()]),
            expected,
            "persisted corrected COUNT({column}) must ignore NULL for numeric and string inputs"
        );
    }
    let grouped = datafusion::arrow::record_batch::RecordBatch::try_new(
        source.schema(),
        vec![
            Arc::new(StringArray::from(vec!["US", "US", "DE", "DE", "JP"])),
            Arc::new(StringArray::from(vec![
                "mobile", "mobile", "mobile", "mobile", "desktop",
            ])),
            Arc::new(StringArray::from(vec!["Chrome"; 5])),
            Arc::new(StringArray::from(vec!["/a", "/b", "/a", "/b", "/excluded"])),
            Arc::new(Int64Array::from(vec![Some(10), None, None, None, Some(99)])),
            Arc::new(StringArray::from(vec![
                Some("a"),
                None,
                Some("b"),
                None,
                Some("x"),
            ])),
        ],
    )
    .unwrap();
    // Pinned partitions: this oracle's plan is snapshotted, and a bare
    // session would embed the host core count in RepartitionExec.
    let raw = common::oracle_session();
    raw.register_batch("raw", grouped.clone()).unwrap();
    let oracle_sql = "SELECT country,COUNT(duration_ms),COUNT(session),COUNT(*) FROM raw WHERE device = 'mobile' GROUP BY country ORDER BY country";
    // The ground-truth plan is guarded too (FLA-201): same rendering, filters
    // and per-test sequence as the harness snapshots, and the plan recorded is
    // the one executed.
    let oracle_plan = raw
        .sql(oracle_sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    record_plan(oracle_sql, oracle_plan.as_ref());
    let oracle = fla189_rows(
        &datafusion::physical_plan::collect(oracle_plan, raw.task_ctx())
            .await
            .unwrap(),
    );
    assert_eq!(
        oracle,
        vec![vec!["DE", "0", "1", "2"], vec!["US", "1", "1", "2"]]
    );
    let index = StarTreeBuilder::build(&[grouped.clone()], &config).unwrap();
    let path = root.path().join("corrected-grouped.idx");
    index.write_to(&path).unwrap();
    let index = StarTreeIndex::read_from(&path).unwrap();
    let result = rust_olap::star_tree::query::StarTreeQuerier::new(&index)
        .query(
            &[rust_olap::star_tree::query::DimensionPredicate {
                dimension: "device".to_owned(),
                value: "mobile".to_owned(),
            }],
            &[],
            &[],
            &[],
            &["country".to_owned()],
            &[
                ("duration_ms".to_owned(), AggregationFunction::Count),
                ("session".to_owned(), AggregationFunction::Count),
                ("*".to_owned(), AggregationFunction::Count),
            ],
        )
        .unwrap();
    let mut indexed = fla189_rows(&[result]);
    indexed.sort();
    assert_eq!(
        indexed, oracle,
        "persisted star-tree must answer grouped numeric/string counts including an all-NULL group"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla191_legacy_nonnull_proof_is_per_file_ephemeral_and_conservative() {
    use rust_olap::segment_query::Segment;
    use rust_olap::star_tree::builder::StarTreeIndex;
    for (raw_file, legacy_file, expected_index, expected_count) in [
        (
            "raw-nonnull-required-schema.parquet",
            "legacy-nonnull",
            true,
            2,
        ),
        (
            "raw-nonnull-nullable-schema.parquet",
            "legacy-nonnull",
            true,
            2,
        ),
        (
            "raw-nonnull-unknown-statistics.parquet",
            "legacy-nonnull",
            false,
            2,
        ),
        ("raw.parquet", "legacy", false, 1),
    ] {
        let root = tempfile::tempdir().unwrap();
        std::fs::copy(fla191_fixture(raw_file), root.path().join("data.parquet")).unwrap();
        // The fixture carries pre-FLA-242 artifact bytes; it lives under a
        // generation name and the segment records that name.
        let filename = "startree.1.idx";
        let legacy = format!("{legacy_file}-star-tree.idx");
        std::fs::copy(fla191_fixture(&legacy), root.path().join(filename)).unwrap();
        let config = fla191_config();
        let indexes = rust_olap::index_state::SegmentIndexes {
            star_tree: Some(rust_olap::index_state::IndexState::built_now(
                config.config_hash(),
                None,
                1,
                vec![filename.to_owned()],
            )),
            ..Default::default()
        };
        let segment = Arc::new(
            rust_olap::parquet_segment::ParquetSegment::new(
                root.path().to_owned(),
                root.path()
                    .join("data.parquet")
                    .to_string_lossy()
                    .into_owned(),
                fla191_read_raw(raw_file).schema(),
                Some(config),
                None,
                2,
            )
            .with_index_catalog(
                Arc::new(rust_olap::index_catalog::ManifestIndexCatalog::empty()),
                "",
                indexes,
            ),
        );
        let request = fla191_request("duration_ms");
        assert!(
            !segment.can_use_index(&request),
            "capability check must be conservative and perform no lazy IO before prepare"
        );
        Arc::clone(&segment)
            .prepare_scan_provider(&request)
            .await
            .unwrap();
        assert_eq!(
            segment.can_use_index(&request),
            expected_index,
            "raw={raw_file}: schema-required or exact zero metadata permits this file only; unknown/positive must scan"
        );
        assert_eq!(
            fla90_scalar_i64(&[segment.query_async(&request).await.unwrap()]),
            expected_count
        );
        if expected_index {
            let index = StarTreeIndex::read_from(&root.path().join(filename)).unwrap();
            assert!(
                fla191_star_count(&index, "duration_ms").is_err(),
                "source proof must not mutate a legacy artifact's persistent certification"
            );
            let rewritten = root.path().join("rewritten.idx");
            fla191_materialize_legacy(index)
                .write_to(&rewritten)
                .unwrap();
            assert!(
                fla191_star_count(
                    &StarTreeIndex::read_from(&rewritten).unwrap(),
                    "duration_ms"
                )
                .is_err()
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla191_mixed_legacy_files_do_not_share_nonnull_proof() {
    for managed in [false, true] {
        let h = build_fla191_mixed_harness(managed).await;
        install_mixed_legacy_indexes(&h);
        let sql = "SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM t WHERE country = 'US'";
        let path = h.query_path(sql).await;
        assert_eq!(path.path, QueryPath::SegmentQuery);
        assert_eq!(
            (path.indexed_segments, path.scan_segments),
            (1, 1),
            "one proven nonnull file cannot bless its nullable sibling: {path:?}"
        );
        assert_eq!(
            fla189_rows(&h.execute_sql(sql).await),
            vec![vec!["3", "4", "40"]]
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla191_logical_null_counts_match_datafusion_in_both_indexes() {
    use datafusion::arrow::array::{ArrayRef, DictionaryArray, Int8Array, NullArray, StringArray};
    use datafusion::arrow::datatypes::{Field, Int8Type, Schema};
    use rust_olap::star_tree::builder::{StarTreeBuilder, StarTreeIndex};
    let dictionary = DictionaryArray::<Int8Type>::try_new(
        Int8Array::from(vec![0_i8, 1_i8]),
        Arc::new(StringArray::from(vec![Some("a"), None])),
    )
    .unwrap();
    let null_key_dictionary = DictionaryArray::<Int8Type>::try_new(
        Int8Array::from(vec![Some(0_i8), None]),
        Arc::new(StringArray::from(vec!["a", "b"])),
    )
    .unwrap();
    let variants: Vec<(&str, ArrayRef, i64)> = vec![
        ("NullArray", Arc::new(NullArray::new(2)), 0),
        ("DictionaryNullValue", Arc::new(dictionary), 1),
        ("DictionaryNullKey", Arc::new(null_key_dictionary), 1),
    ];
    let config = StarTreeConfig {
        dimensions_split_order: vec!["country".to_owned()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "value".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 1,
    };
    let mut evidence = Vec::new();
    let root = tempfile::tempdir().unwrap();
    for (label, values, expected) in variants {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "country",
                datafusion::arrow::datatypes::DataType::Utf8,
                false,
            ),
            Field::new("value", values.data_type().clone(), true),
        ]));
        let batch = datafusion::arrow::record_batch::RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec!["US", "US"])), values],
        )
        .unwrap();
        // Pinned partitions, as above: a bare session would make the recorded
        // plan depend on the host core count.
        let raw = common::oracle_session();
        raw.register_batch("raw", batch.clone()).unwrap();
        let oracle_sql = "SELECT COUNT(value),COUNT(*) FROM raw";
        // Guard the ground-truth plan like every harness statement (FLA-201),
        // and execute the plan that was recorded.
        let oracle_plan = raw
            .sql(oracle_sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        record_plan(oracle_sql, oracle_plan.as_ref());
        let oracle = fla189_rows(
            &datafusion::physical_plan::collect(oracle_plan, raw.task_ctx())
                .await
                .unwrap(),
        );
        let index = StarTreeBuilder::build(&[batch.clone()], &config).unwrap();
        let path = root.path().join(format!("{label}.idx"));
        index.write_to(&path).unwrap();
        let index = StarTreeIndex::read_from(&path).unwrap();
        let star = fla189_rows(&[rust_olap::star_tree::query::StarTreeQuerier::new(&index)
            .query(
                &[],
                &[],
                &[],
                &[],
                &[],
                &[
                    ("value".to_owned(), AggregationFunction::Count),
                    ("*".to_owned(), AggregationFunction::Count),
                ],
            )
            .unwrap()]);
        println!(
            "FLA191 logical NULL literal label={label} expected_count={expected} raw={oracle:?} indexed_star={star:?}"
        );
        evidence.push((label, expected, oracle, star));
    }
    // Collect all three literal variants before any result assertion.
    for (label, expected, oracle, star) in evidence {
        assert_eq!(
            oracle,
            vec![vec![expected.to_string(), "2".to_owned()]],
            "DataFusion logical-null oracle for {label}"
        );
        assert_eq!(
            star, oracle,
            "persisted star-tree must count logical non-NULL values for {label}"
        );
    }
}

fn fla189_fixture_file_hashes(h: &OptimizationTestHarness) -> Vec<(String, Option<String>)> {
    use sha2::{Digest, Sha256};
    let ids: Vec<_> = h
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .segments()
        .iter()
        .map(|segment| segment.id.clone())
        .collect();
    let mut files = Vec::new();
    let segments = h
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .segments()
        .to_vec();
    for segment in segments {
        let dir = h
            .tmp_dir
            .path()
            .join("data/tables/events")
            .join(&segment.id);
        let mut names = vec!["data.parquet".to_owned(), "metadata.json".to_owned()];
        names.extend(
            segment
                .indexes
                .star_tree
                .iter()
                .flat_map(|state| state.files.clone()),
        );
        for name in names {
            let path = dir.join(&name);
            let hash = path
                .exists()
                .then(|| format!("{:x}", Sha256::digest(std::fs::read(path).unwrap())));
            files.push((format!("{}/{}", segment.id, name), hash));
        }
    }
    files.sort();
    files
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_controlled_same_fixture_raw_index_ab() {
    use rust_olap::managed_query::ManagedQuery;
    use rust_olap::query_exec::{QUERY_STATS, QueryStatsSlot};
    let h = fla189_harness(FLA189_HOT, true, false).await;
    let config = h
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .star_tree_config()
        .unwrap()
        .clone();
    let files_before = fla189_fixture_file_hashes(&h);
    let source = h.mutable_segment.as_ref().unwrap();
    let hot_before = fla189_rows(&source.snapshot().unwrap());
    assert_eq!(source.num_rows(), 2);
    println!(
        "FLA189 serial fixture identity {}",
        serde_json::json!({
            "files_sha256_or_absent": files_before,
            "hot_rows": source.num_rows(),
            "hot_snapshot": hot_before,
            "control": "same immutable files and hot rows; only in-memory catalog eligibility changes outside the clock",
        })
    );
    let sql = "SELECT event_hour AS time_bucket,event_type,COUNT(*) AS value FROM events WHERE event_hour >= '2026-10-29 13' GROUP BY time_bucket,event_type ORDER BY time_bucket ASC,event_type ASC LIMIT 480";
    // One warm-up per path, then four pairs with alternating order. All runs
    // retain the same files, hot rows and physical indexes; only eligibility
    // changes in this test's in-memory catalog, outside the timed interval.
    let runs = [
        (true, false),
        (true, true),
        (false, false),
        (false, true),
        (false, true),
        (false, false),
        (false, false),
        (false, true),
        (false, true),
        (false, false),
    ];
    let mut samples = Vec::new();
    for (ordinal, (warmup, indexed)) in runs.into_iter().enumerate() {
        {
            let mut catalog = h.catalog.write().unwrap();
            if indexed {
                catalog
                    .apply_config("events", |s| s.star_tree = Some(config.clone()))
                    .unwrap();
            } else {
                catalog
                    .apply_config("events", |s| s.star_tree = None)
                    .unwrap();
            }
        }
        let sample = QUERY_STATS.scope(QueryStatsSlot::default(), async {
            let started = std::time::Instant::now();
            let query = ManagedQuery::begin(&h.ctx, None).await.unwrap();
            let plan = query.plan(query.sql(sql).await.unwrap()).await.unwrap();
            let plan_us = started.elapsed().as_micros();
            let path = extract_query_path(&plan);
            // Guard the plan every sample executes, warm-up or measured
            // (FLA-201): one snapshot per planning call, in call order.
            common::record_plan(sql, plan.as_ref());
            let execution_started = std::time::Instant::now();
            // Execute exactly the plan whose typed path was inspected. Do not
            // call execute_sql(), which would admit and plan another query.
            let batches = datafusion::physical_plan::collect(plan, query.ctx.task_ctx()).await.unwrap();
            let execute_us = execution_started.elapsed().as_micros();
            let total_us = started.elapsed().as_micros();
            let stats = QUERY_STATS.with(QueryStatsSlot::snapshot).unwrap();
            assert_eq!(fla189_rows(&batches), vec![
                vec!["2026-10-29 13", "click", "2"], vec!["2026-10-29 13", "view", "1"],
                vec!["2026-10-29 14", "click", "1"], vec!["2026-10-29 14", "view", "2"],
                vec!["2026-10-29 15", "click", "1"],
            ]);
            let count: i64 = batches.iter().map(|batch| {
                let counts = batch.column(2).as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().unwrap();
                (0..counts.len()).map(|row| counts.value(row)).sum::<i64>()
            }).sum();
            assert_eq!(count, 7, "sealed and hot contributions must both be present in each path");
            if indexed {
                assert_eq!(path.path, QueryPath::SegmentQuery);
                assert_eq!((path.indexed_segments, path.scan_segments, path.total_segments), (2, 1, 3));
                let actual = stats.as_ref().expect("indexed execution must publish its actual work statistics");
                assert_eq!((actual.segments_indexed, actual.segments_total), (2, 3));
            } else {
                assert_eq!(path.path, QueryPath::DataFusionScan);
                assert!(stats.is_none(), "raw DataFusion has no SegmentQuery statistics; absence is not measured zero work");
            }
            println!("FLA189 serial fixture sample {}", serde_json::json!({
                "ordinal": ordinal, "warmup": warmup, "indexed": indexed,
                "plan_us": plan_us, "execute_us": execute_us, "total_us": total_us,
                "typed_path": if indexed { "SegmentQuery" } else { "DataFusionScan" },
                "planned_indexed_segments": path.indexed_segments, "planned_scan_segments": path.scan_segments,
                "captured_hot_rows": 2, "result_count": count, "runtime_stats": stats,
            }));
            (indexed, plan_us, execute_us, total_us)
        }).await;
        if !warmup {
            samples.push(sample);
        }
    }
    h.catalog
        .write()
        .unwrap()
        .apply_config("events", |s| s.star_tree = Some(config))
        .unwrap();
    assert_eq!(source.num_rows(), 2);
    assert_eq!(fla189_rows(&source.snapshot().unwrap()), hot_before);
    assert_eq!(
        fla189_fixture_file_hashes(&h),
        files_before,
        "eligibility controls must not rebuild indexes or change files, validity, or sealed membership"
    );
    for indexed in [false, true] {
        let selected: Vec<_> = samples
            .iter()
            .filter(|sample| sample.0 == indexed)
            .collect();
        assert_eq!(selected.len(), 4);
        for (label, position) in [("plan_us", 1), ("execute_us", 2), ("total_us", 3)] {
            let mut values: Vec<_> = selected
                .iter()
                .map(|sample| match position {
                    1 => sample.1,
                    2 => sample.2,
                    _ => sample.3,
                })
                .collect();
            values.sort_unstable();
            println!(
                "FLA189 serial fixture summary {}",
                serde_json::json!({
                    "indexed": indexed, "measurement": label, "samples": values,
                    "median": (values[1] + values[2]) / 2, "min": values[0], "max": values[3],
                    "scope": "default-profile local same-fixture diagnostics; no speed threshold or production latency claim",
                })
            );
        }
    }
}

// ---------------------------------------------------------------------------
// FLA-220: integer, date and boolean star-tree dimensions
// ---------------------------------------------------------------------------
//
// Dimensions: `region` (Int64, with negatives and a NULL), `is_mobile`
// (Boolean), `day` (Date32), `label` (Utf8). Every case asserts the index path
// and compares rows AND Arrow types with a plain scan of the same data.

const TYPED_SEG1: &str = "\
region,is_mobile,day,label,amount
10,true,2024-01-01,a,1
-5,false,2024-01-01,b,2
9,true,2024-01-02,a,4
100,false,2024-01-02,c,8
10,false,2024-01-03,b,16
-5,true,2024-01-03,a,32
1000,true,2024-01-04,c,64
,false,2024-01-04,b,128
";

const TYPED_SEG2: &str = "\
region,is_mobile,day,label,amount
10,true,2024-01-02,a,256
9223372036854775807,false,2024-01-05,c,512
-9223372036854775808,true,2024-01-05,b,1024
9,false,2024-01-01,a,2048
20,true,,a,4096
30,,2024-01-05,,8192
";

// The segment-kind tests use this day-less shape (Int64, Boolean and Utf8
// dimensions); mutable segments hold Date32 too (FLA-221).
const TYPED_M_SEG1: &str = "\
region,is_mobile,label,amount
10,true,a,1
-5,false,b,2
9,true,a,4
100,false,c,8
10,false,b,16
";

const TYPED_M_SEG2: &str = "\
region,is_mobile,label,amount
10,true,a,256
9,false,a,2048
";

const TYPED_MUTABLE: &str = "\
region,is_mobile,label,amount
10,false,a,4096
7,true,b,8192
";

fn typed_m_star_tree_config() -> StarTreeConfig {
    let mut config = typed_star_tree_config();
    config.dimensions_split_order = vec![
        "region".to_owned(),
        "is_mobile".to_owned(),
        "label".to_owned(),
    ];
    config
}

fn typed_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec![
            "region".to_owned(),
            "is_mobile".to_owned(),
            "day".to_owned(),
            "label".to_owned(),
        ],
        metric_aggregations: vec![
            MetricAggregation {
                column: "amount".to_owned(),
                functions: vec![
                    AggregationFunction::Sum,
                    AggregationFunction::Min,
                    AggregationFunction::Max,
                ],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 2,
    }
}

/// Indexed harness and a plain-scan harness over the same rows.
async fn typed_harnesses() -> (OptimizationTestHarness, OptimizationTestHarness) {
    let build = |indexed: bool| async move {
        let mut b = OptimizationTestHarness::builder()
            .table("t", TYPED_SEG1)
            .extra_segment(TYPED_SEG2);
        if indexed {
            b = b.star_tree_config(typed_star_tree_config());
        }
        b.build().await
    };
    (build(true).await, build(false).await)
}

fn sorted_rows_and_types(
    batches: &[datafusion::arrow::record_batch::RecordBatch],
) -> (Vec<datafusion::arrow::datatypes::DataType>, Vec<String>) {
    use datafusion::arrow::util::display::array_value_to_string;
    let types = batches
        .first()
        .map(|b| {
            b.schema()
                .fields()
                .iter()
                .map(|f| f.data_type().clone())
                .collect()
        })
        .unwrap_or_default();
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = (0..batch.num_columns())
                .map(|c| array_value_to_string(batch.column(c), row).unwrap())
                .collect();
            rows.push(cells.join("|"));
        }
    }
    rows.sort();
    (types, rows)
}

/// Run `sql` on both harnesses; require identical Arrow types and rows.
/// Returns the row count so a test can pin that the query was not vacuous.
async fn assert_matches_plain_scan(
    indexed: &OptimizationTestHarness,
    scan: &OptimizationTestHarness,
    sql: &str,
) -> usize {
    let (index_types, index_rows) = sorted_rows_and_types(&indexed.execute_sql(sql).await);
    let (scan_types, scan_rows) = sorted_rows_and_types(&scan.execute_sql(sql).await);
    // An empty scan result carries no batch and so no schema.
    if !index_types.is_empty() && !scan_types.is_empty() {
        assert_eq!(index_types, scan_types, "output types differ for: {sql}");
    }
    assert_eq!(index_rows, scan_rows, "rows differ for: {sql}");
    index_rows.len()
}

async fn assert_typed_index_query(sql: &str, min_rows: usize) {
    let (indexed, scan) = typed_harnesses().await;
    indexed.assert_uses_index(sql).await;
    let rows = assert_matches_plain_scan(&indexed, &scan, sql).await;
    assert!(rows >= min_rows, "{sql}: expected >= {min_rows} rows");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_group_by_integer_keeps_int64_type() {
    assert_typed_index_query("SELECT region, SUM(amount) FROM t GROUP BY region", 8).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_group_by_boolean_and_date() {
    assert_typed_index_query("SELECT is_mobile, COUNT(*) FROM t GROUP BY is_mobile", 2).await;
    assert_typed_index_query("SELECT day, MAX(amount) FROM t GROUP BY day", 5).await;
    assert_typed_index_query(
        "SELECT region, is_mobile, day, SUM(amount) FROM t GROUP BY region, is_mobile, day",
        10,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_integer_equality_and_negative_values() {
    assert_typed_index_query("SELECT SUM(amount) FROM t WHERE region = 10", 1).await;
    assert_typed_index_query("SELECT SUM(amount) FROM t WHERE region = -5", 1).await;
    assert_typed_index_query(
        "SELECT label, SUM(amount) FROM t WHERE region = -9223372036854775808 GROUP BY label",
        1,
    )
    .await;
    assert_typed_index_query(
        "SELECT SUM(amount) FROM t WHERE region = 9223372036854775807",
        1,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_integer_in_list() {
    assert_typed_index_query(
        "SELECT SUM(amount) FROM t WHERE region IN (10, -5, 424242)",
        1,
    )
    .await;
    assert_typed_index_query(
        "SELECT region, COUNT(*) FROM t WHERE region IN (9, 100) GROUP BY region",
        2,
    )
    .await;
    // Only absent values: empty result, same as a scan.
    let (indexed, scan) = typed_harnesses().await;
    let sql = "SELECT region, SUM(amount) FROM t WHERE region IN (1, 2, 3) GROUP BY region";
    indexed.assert_uses_index(sql).await;
    assert_eq!(assert_matches_plain_scan(&indexed, &scan, sql).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_integer_range_is_numeric_not_lexicographic() {
    // "9" > "10" as strings; numerically 9 < 10 <= 100 < 1000.
    assert_typed_index_query(
        "SELECT SUM(amount) FROM t WHERE region > 9 AND region <= 100",
        1,
    )
    .await;
    assert_typed_index_query(
        "SELECT region, SUM(amount) FROM t WHERE region >= -5 AND region < 10 GROUP BY region",
        2,
    )
    .await;
    assert_typed_index_query(
        "SELECT SUM(amount) FROM t WHERE region BETWEEN -5 AND 10",
        1,
    )
    .await;
    assert_typed_index_query("SELECT COUNT(*) FROM t WHERE region < 0", 1).await;
    assert_typed_index_query("SELECT COUNT(*) FROM t WHERE region > 1000000", 1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_integer_not_equal_and_not_in() {
    assert_typed_index_query("SELECT SUM(amount) FROM t WHERE region != 10", 1).await;
    assert_typed_index_query("SELECT SUM(amount) FROM t WHERE region NOT IN (10, -5)", 1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_boolean_predicates() {
    for sql in [
        "SELECT SUM(amount) FROM t WHERE is_mobile",
        "SELECT SUM(amount) FROM t WHERE NOT is_mobile",
        "SELECT SUM(amount) FROM t WHERE is_mobile = true",
        "SELECT SUM(amount) FROM t WHERE is_mobile = false",
        "SELECT label, SUM(amount) FROM t WHERE is_mobile IN (true) GROUP BY label",
    ] {
        assert_typed_index_query(sql, 1).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_date_predicates() {
    for sql in [
        "SELECT SUM(amount) FROM t WHERE day = DATE '2024-01-02'",
        "SELECT SUM(amount) FROM t WHERE day >= DATE '2024-01-02' AND day < DATE '2024-01-05'",
        "SELECT SUM(amount) FROM t WHERE day IN (DATE '2024-01-01', DATE '2024-01-04')",
        "SELECT day, COUNT(*) FROM t WHERE day > DATE '2024-01-02' GROUP BY day",
    ] {
        assert_typed_index_query(sql, 1).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_text_in_list_uses_index() {
    // DataFusion rewrites an IN list of up to three items into ORs, which a
    // text dimension has always bypassed; longer lists stay IN and are served.
    assert_typed_index_query(
        "SELECT SUM(amount) FROM t WHERE label IN ('a', 'c', 'q', 'r', 's')",
        1,
    )
    .await;
    assert_typed_index_query(
        "SELECT label, COUNT(*) FROM t WHERE label IN ('a', 'zzz', 'q', 'r', 's') GROUP BY label",
        1,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_mixed_predicates() {
    assert_typed_index_query(
        "SELECT label, SUM(amount) FROM t \
         WHERE region IN (10, 9, -5) AND is_mobile AND day >= DATE '2024-01-01' GROUP BY label",
        1,
    )
    .await;
    assert_typed_index_query(
        "SELECT region, SUM(amount) FROM t WHERE region IN (10, 9, -5) AND region NOT IN (9) GROUP BY region",
        1,
    )
    .await;
}

/// Literals DataFusion coerces to the column type must give the scan's answer
/// whether or not the index serves them. A literal that cannot be served
/// exactly makes the optimizer decline; it is never dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_literal_coercion_matches_plain_scan() {
    let (indexed, scan) = typed_harnesses().await;
    for sql in [
        "SELECT SUM(amount) FROM t WHERE region = 1.5",
        "SELECT SUM(amount) FROM t WHERE region = 10.0",
        "SELECT SUM(amount) FROM t WHERE region = '10'",
        "SELECT SUM(amount) FROM t WHERE region > 9.5",
        "SELECT SUM(amount) FROM t WHERE region IN (10, 1.5)",
        "SELECT SUM(amount) FROM t WHERE region = 99999999999999999999",
        "SELECT SUM(amount) FROM t WHERE region < 99999999999999999999",
        "SELECT SUM(amount) FROM t WHERE region > -99999999999999999999",
        "SELECT SUM(amount) FROM t WHERE day = '2024-01-02'",
    ] {
        assert_matches_plain_scan(&indexed, &scan, sql).await;
    }
}

/// IN must reach every segment kind: indexed, scan-only and mutable segments
/// in one query, plus the no-predicate shortcuts (metadata and inverted COUNT).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_in_list_across_indexed_scan_and_mutable_segments() {
    let build = |indexed: bool| async move {
        let mut b = OptimizationTestHarness::builder()
            .table("t", TYPED_M_SEG1)
            .extra_segment(TYPED_M_SEG2)
            .mutable_segment(TYPED_MUTABLE)
            .inverted_index_columns(vec!["region".to_owned(), "label".to_owned()]);
        if indexed {
            b = b
                .star_tree_config(typed_m_star_tree_config())
                .skip_index_on_second_segment();
        }
        b.build().await
    };
    let (indexed, scan) = (build(true).await, build(false).await);
    let queries = [
        "SELECT SUM(amount) FROM t WHERE region IN (10, 7, 9)",
        "SELECT region, SUM(amount) FROM t WHERE region IN (10, 7, 9) GROUP BY region",
        "SELECT COUNT(*) FROM t WHERE region IN (10, 7)",
        "SELECT COUNT(*) FROM t WHERE label = 'a' AND region IN (10, 9)",
        "SELECT COUNT(*) FROM t WHERE label IN ('a', 'b')",
        "SELECT COUNT(*) FROM t WHERE region IN (10) AND region IN (9)",
        "SELECT SUM(amount) FROM t WHERE label IN ('a') AND region NOT IN (10)",
        "SELECT region, SUM(amount) FROM t GROUP BY region",
        "SELECT SUM(amount) FROM t WHERE region > 8 AND region < 11",
    ];
    for sql in queries {
        assert_matches_plain_scan(&indexed, &scan, sql).await;
    }
    indexed
        .assert_partial_index("SELECT SUM(amount) FROM t WHERE region IN (10, 7, 9)")
        .await;
}

/// A mutable segment on its own (no sealed segments indexed) serves IN.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_in_list_on_mutable_segment_only() {
    let build = |indexed: bool| async move {
        let mut b = OptimizationTestHarness::builder()
            .table("t", TYPED_M_SEG1)
            .mutable_segment(TYPED_MUTABLE);
        if indexed {
            b = b.star_tree_config(typed_m_star_tree_config());
        }
        b.build().await
    };
    let (indexed, scan) = (build(true).await, build(false).await);
    for sql in [
        "SELECT SUM(amount) FROM t WHERE region IN (7)",
        "SELECT SUM(amount) FROM t WHERE is_mobile IN (false) AND region IN (10, 7)",
        "SELECT region, COUNT(*) FROM t WHERE is_mobile IN (true) GROUP BY region",
        "SELECT region, COUNT(*) FROM t WHERE region NOT IN (7) GROUP BY region",
    ] {
        assert_matches_plain_scan(&indexed, &scan, sql).await;
    }
}

/// NULL dimension values are their own group and never match a comparison
/// (FLA-220: they were stored as dictionary ID 0 and merged into the smallest
/// value of the dimension). Rows with NULL in each of the four dimensions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_null_dimension_values_are_their_own_group() {
    let (indexed, scan) = typed_harnesses().await;
    for sql in [
        "SELECT region, SUM(amount) FROM t GROUP BY region",
        "SELECT is_mobile, SUM(amount) FROM t GROUP BY is_mobile",
        "SELECT day, SUM(amount) FROM t GROUP BY day",
        "SELECT label, SUM(amount) FROM t GROUP BY label",
        "SELECT region, label, COUNT(*) FROM t GROUP BY region, label",
        "SELECT SUM(amount) FROM t WHERE region = -9223372036854775808",
        "SELECT SUM(amount) FROM t WHERE region < 0",
        "SELECT SUM(amount) FROM t WHERE region IN (-9223372036854775808, 10)",
        "SELECT SUM(amount) FROM t WHERE region != 10",
        "SELECT SUM(amount) FROM t WHERE region NOT IN (10, 9)",
        "SELECT SUM(amount) FROM t WHERE NOT is_mobile",
        "SELECT SUM(amount) FROM t WHERE is_mobile",
        "SELECT SUM(amount) FROM t WHERE label != 'a'",
        "SELECT SUM(amount) FROM t WHERE label IN ('a', 'b', 'c', 'q')",
        "SELECT SUM(amount) FROM t WHERE day >= DATE '2024-01-01'",
        "SELECT SUM(amount) FROM t WHERE day < DATE '2024-01-05'",
        "SELECT SUM(amount) FROM t WHERE region IS NULL",
        "SELECT SUM(amount) FROM t WHERE label IS NOT NULL",
        "SELECT label, SUM(amount) FROM t WHERE region IS NULL GROUP BY label",
    ] {
        assert_matches_plain_scan(&indexed, &scan, sql).await;
    }
    for sql in [
        "SELECT region, SUM(amount) FROM t GROUP BY region",
        "SELECT label, SUM(amount) FROM t WHERE region != 10 GROUP BY label",
    ] {
        indexed.assert_uses_index(sql).await;
    }
}

/// An ungrouped aggregate over zero matching rows is ONE row (COUNT 0, the
/// other aggregates NULL), as in DataFusion; the star-tree path returned none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ungrouped_aggregate_over_no_rows_returns_one_row() {
    let (indexed, scan) = typed_harnesses().await;
    for sql in [
        "SELECT SUM(amount) FROM t WHERE region = 12345",
        "SELECT COUNT(*) FROM t WHERE region = 12345",
        "SELECT MIN(amount), MAX(amount), SUM(amount), COUNT(*) FROM t WHERE region = 12345",
        "SELECT SUM(amount) FROM t WHERE region IN (1, 2)",
        "SELECT SUM(amount) FROM t WHERE region > 5000 AND region < 6000",
        "SELECT SUM(amount) FROM t WHERE label = 'nowhere'",
        "SELECT MAX(amount) FROM t WHERE label = 'a' AND region = 100",
    ] {
        assert_eq!(
            assert_matches_plain_scan(&indexed, &scan, sql).await,
            1,
            "{sql}"
        );
    }
    // A grouped query over no rows is zero rows.
    let sql = "SELECT region, SUM(amount) FROM t WHERE region = 12345 GROUP BY region";
    assert_eq!(assert_matches_plain_scan(&indexed, &scan, sql).await, 0);
}

/// Several predicates on ONE dimension are all applied (an IN or != next to a
/// range or = used to be ignored: the traversal applied one constraint per
/// dimension). Integer and text dimensions; each served from the index and
/// equal to a plain scan.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_combined_predicates_on_one_dimension() {
    let (indexed, scan) = typed_harnesses().await;
    for sql in [
        "SELECT SUM(amount) FROM t WHERE region IN (10, 9) AND region > 9",
        "SELECT region, SUM(amount) FROM t WHERE region IN (10, 9) AND region >= 10 GROUP BY region",
        "SELECT SUM(amount) FROM t WHERE region != 10 AND region > 9",
        "SELECT SUM(amount) FROM t WHERE region NOT IN (10, 9) AND region > 9",
        "SELECT region, SUM(amount) FROM t WHERE region NOT IN (10, 9) AND region >= -5 AND region < 1000 GROUP BY region",
        "SELECT SUM(amount) FROM t WHERE region > 5 AND region < 50 AND region IN (9, 10, 100)",
        "SELECT SUM(amount) FROM t WHERE region = 10 AND region IN (9, 10)",
        "SELECT SUM(amount) FROM t WHERE region = 10 AND region > 9",
        "SELECT SUM(amount) FROM t WHERE region = 10 AND region >= -5 AND region != 9",
        "SELECT SUM(amount) FROM t WHERE region IN (10, 9, 100) AND region != 100 AND region <= 100",
        "SELECT label, SUM(amount) FROM t WHERE label IN ('a', 'b', 'c', 'q', 'r') AND label > 'a' GROUP BY label",
        "SELECT SUM(amount) FROM t WHERE label != 'a' AND label >= 'b'",
        "SELECT SUM(amount) FROM t WHERE label NOT IN ('a', 'b') AND label < 'zz'",
        "SELECT SUM(amount) FROM t WHERE day IN (DATE '2024-01-01', DATE '2024-01-04') AND day > DATE '2024-01-01'",
    ] {
        indexed.assert_uses_index(sql).await;
        assert_matches_plain_scan(&indexed, &scan, sql).await;
    }
    // Contradictory combinations: no matching row. DataFusion may fold some of
    // them away before the star-tree sees them; the answer must still match.
    for sql in [
        "SELECT SUM(amount) FROM t WHERE region = 10 AND region IN (9)",
        "SELECT SUM(amount) FROM t WHERE region = 9 AND region > 9",
        "SELECT SUM(amount) FROM t WHERE region IN (10, 9) AND region > 10 AND region < 9",
        "SELECT SUM(amount) FROM t WHERE region IN (9) AND region NOT IN (9)",
        "SELECT SUM(amount) FROM t WHERE label = 'b' AND label < 'b'",
    ] {
        assert_matches_plain_scan(&indexed, &scan, sql).await;
    }
}

/// The range-index COUNT(*) rewrite builds its request from the range and
/// equality predicates only, so it must not take a query that also has
/// `!=` / NOT IN / IN (they were silently dropped).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_index_count_star_does_not_drop_exclusions() {
    let indexed = build_range_index_harness().await;
    let scan = OptimizationTestHarness::builder()
        .table("ri", RANGE_INDEX_CSV)
        .build()
        .await;
    for sql in [
        "SELECT COUNT(*) FROM ri WHERE value >= 200 AND value != 300",
        "SELECT COUNT(*) FROM ri WHERE value >= 200 AND value NOT IN (300, 400)",
        "SELECT COUNT(*) FROM ri WHERE value >= 200 AND value IN (200, 300, 400, 500, 600)",
        "SELECT COUNT(*) FROM ri WHERE value >= 200 AND value < 600",
    ] {
        assert_matches_plain_scan(&indexed, &scan, sql).await;
    }
}

/// IN and OR-of-equalities on a table without a star-tree go to the plain
/// scan (the upsert aggregate rewrite has no IN support). That scan must still
/// apply the segment's validity bitmap, or superseded rows would be returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upsert_validity_bitmap_applies_to_in_and_or_scans() {
    let h = OptimizationTestHarness::builder()
        .table("t", UPSERT_NULLABLE_TABLE_CSV)
        .build()
        .await;
    let segment_id = h.catalog.read().unwrap().get_table("t").unwrap().segments()[0]
        .id
        .clone();
    // Row 0 (`/a`, 10) is superseded: only row 1 stays valid.
    rust_olap::bitmap_registry::register_bitmap(
        &h.bitmaps,
        "t",
        &segment_id,
        roaring::RoaringBitmap::from_iter([1]),
    )
    .unwrap();
    for sql in [
        "SELECT COUNT(*) FROM t WHERE page_url IN ('/a', '/b', '/c', '/d')",
        "SELECT COUNT(*) FROM t WHERE page_url = '/a' OR page_url = '/b'",
        "SELECT COUNT(*) FROM t WHERE page_url = '/a'",
        "SELECT COUNT(*) FROM t",
    ] {
        let rows = sorted_rows_and_types(&h.execute_sql(sql).await).1;
        let expected = if sql.ends_with("'/a'") { "0" } else { "1" };
        assert_eq!(rows, vec![expected.to_owned()], "{sql}");
    }
}
