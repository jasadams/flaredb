//! Query path optimization tests.
//!
//! These tests verify that the optimizer selects the correct execution path
//! for each query pattern — star-tree index, Parquet scan fallback, or
//! optimizer bypass. They test path selection, not result correctness.
//!
//! The harness inspects the physical plan via `extract_query_path()` without
//! executing the query. This is fast and decoupled from result verification.

use crate::http_api;

use std::sync::{Arc, RwLock};

use crate::common;
use datafusion::arrow::datatypes::{DataType as ArrowType, Field as ArrowField};
use rust_olap::query_path::{QueryPath, extract_query_path};
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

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

/// An index file of an older format is not used: the segment is scanned, with
/// correct results, until the index has been rebuilt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_old_format_index_is_scanned_until_rebuilt() {
    use rust_olap::index_state::SidecarKind;
    use rust_olap::indexer::{BackgroundIndexer, IndexAction, IndexJob};

    let h = build_indexed_harness().await;
    let sql = "SELECT country, SUM(duration_ms) FROM t GROUP BY country ORDER BY country";
    h.assert_uses_index(sql).await;
    let expected = fla189_rows(&h.execute_sql(sql).await);

    // What an older server left: its format version in the file, and the hash
    // that version gave the configuration in the record.
    let (config, segment) = {
        let catalog = h.catalog.read().unwrap();
        let table = catalog.get_table("t").unwrap();
        let found = (
            table.star_tree_config().unwrap().clone(),
            table.segments()[0].clone(),
        );
        drop(catalog);
        found
    };
    let mut state = segment.indexes.star_tree.clone().unwrap();
    let path = h
        .tmp_dir
        .path()
        .join("data/tables/t")
        .join(&segment.id)
        .join(&state.files[0]);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[8..12].copy_from_slice(&6_u32.to_le_bytes());
    std::fs::write(&path, bytes).unwrap();
    state.config_hash = "built-by-an-older-format".to_owned();
    h.catalog
        .write()
        .unwrap()
        .set_segment_index("t", &segment.id, SidecarKind::StarTree, Some(state))
        .unwrap();

    h.assert_scan_fallback(sql).await;
    assert_eq!(fla189_rows(&h.execute_sql(sql).await), expected);

    let mut indexer = BackgroundIndexer::new(Arc::clone(&h.catalog), h.tmp_dir.path().join("data"));
    indexer.start();
    indexer.submit(vec![IndexJob {
        table_name: "t".to_owned(),
        segment_id: segment.id.clone(),
        action: IndexAction::StarTree {
            config_hash: config.config_hash(),
            config,
        },
    }]);
    indexer.shutdown().await;

    h.assert_uses_index(sql).await;
    assert_eq!(fla189_rows(&h.execute_sql(sql).await), expected);
}

/// An inverted file of the older format listed an unindexable column as having
/// no values, which reads as "no rows"; it must not be used.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_old_format_inverted_index_is_not_read() {
    use rust_olap::index_state::SidecarKind;

    let h = OptimizationTestHarness::builder()
        .table("t", "id,flag\n1,true\n2,false\n3,true\n")
        .inverted_index_columns(vec!["flag".to_owned()])
        .build()
        .await;
    let segment = h.catalog.read().unwrap().get_table("t").unwrap().segments()[0].clone();
    let mut state = segment.indexes.inverted.clone().expect("inverted state");
    let path = h
        .tmp_dir
        .path()
        .join("data/tables/t")
        .join(&segment.id)
        .join(&state.files[0]);
    // What the older server wrote: version 1, one column, no values.
    let mut old = b"FLIDX\x01".to_vec();
    old.extend_from_slice(&1_u32.to_le_bytes());
    old.extend_from_slice(&4_u32.to_le_bytes());
    old.extend_from_slice(b"flag");
    old.extend_from_slice(&0_u32.to_le_bytes());
    std::fs::write(&path, old).unwrap();
    state.config_hash = "built-by-an-older-format".to_owned();
    h.catalog
        .write()
        .unwrap()
        .set_segment_index("t", &segment.id, SidecarKind::Inverted, Some(state))
        .unwrap();

    let rows = h
        .execute_sql("SELECT COUNT(*) FROM t WHERE flag = true")
        .await;
    assert_eq!(fla189_rows(&rows), vec![vec!["2".to_owned()]]);
}

/// `-0.0 = 0.0` to the engine, so the inverted index must not tell them apart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_negative_zero_is_found_through_the_inverted_index() {
    let h = OptimizationTestHarness::builder()
        .table("t", "id,f\n1,-0.0\n2,1.5\n")
        .inverted_index_columns(vec!["f".to_owned()])
        .build()
        .await;
    for literal in ["0", "-0.0"] {
        for (sql, expected) in [
            (format!("SELECT COUNT(*) FROM t WHERE f = {literal}"), "1"),
            (format!("SELECT id FROM t WHERE f = {literal}"), "1"),
        ] {
            let rows = h.execute_sql(&sql).await;
            assert_eq!(fla189_rows(&rows), vec![vec![expected.to_owned()]], "{sql}");
        }
    }
}

/// The star-tree used to aggregate a dimension's dictionary IDs when a metric
/// named that dimension's column.
#[tokio::test]
async fn metrics_on_dimension_columns_aggregate_the_values() {
    let metric = |column: &str, functions: Vec<AggregationFunction>| MetricAggregation {
        column: column.to_owned(),
        functions,
    };
    let h = OptimizationTestHarness::builder()
        .table("t", "level,tag\n-18,a\n-17,a\n-14,b\n-14,\n")
        .star_tree_config(StarTreeConfig {
            dimensions_split_order: vec!["level".to_owned(), "tag".to_owned()],
            metric_aggregations: vec![
                metric(
                    "level",
                    vec![AggregationFunction::Sum, AggregationFunction::Max],
                ),
                metric(
                    "tag",
                    vec![
                        AggregationFunction::Count,
                        AggregationFunction::DistinctCountHll,
                    ],
                ),
            ],
            max_leaf_records: 1,
        })
        .build()
        .await;

    let sums = "SELECT tag, SUM(level), MAX(level) FROM t GROUP BY tag ORDER BY tag";
    h.assert_uses_index(sums).await;
    assert_eq!(
        fla189_rows(&h.execute_sql(sums).await),
        [["a", "-35", "-17"], ["b", "-14", "-14"], ["", "-14", "-14"]]
    );

    let counts = "SELECT level, COUNT(tag), DISTINCTCOUNTHLL(tag) FROM t \
                  GROUP BY level ORDER BY level";
    h.assert_uses_index(counts).await;
    assert_eq!(
        fla189_rows(&h.execute_sql(counts).await),
        [["-18", "1", "1"], ["-17", "1", "1"], ["-14", "1", "1"]]
    );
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
// `tests/integration/common` — NOT derived from the optimizer path under test.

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
    let h = build_fla93_mutable_harness().await;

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
    let h = build_fla93_mutable_harness().await;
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

// FLA-189: these fixtures enter the one session the API handlers use. Direct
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
    let h = fla189_harness(hot, false).await;
    let sql = "SELECT event_hour AS time_bucket,event_type,COUNT(*) AS value FROM events WHERE event_hour >= '2026-10-29 13' GROUP BY time_bucket,event_type ORDER BY time_bucket ASC,event_type ASC LIMIT 480";
    let started = std::time::Instant::now();
    let info = h.query_path(sql).await;
    let plan_elapsed = started.elapsed();
    let result = h.execute_sql(sql).await;
    println!(
        "FLA189 frozen fixture hot_rows={} plan_us={} total_us={} path={info:?} result={:?}",
        if hot.is_empty() { 0 } else { 2 },
        plan_elapsed.as_micros(),
        started.elapsed().as_micros(),
        fla189_rows(&result)
    );
    assert_eq!(
        info.path,
        QueryPath::SegmentQuery,
        "empty_hot={}: {info:?}",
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_mixed_index_aggregates_and_hll() {
    let h = fla189_harness(FLA189_HOT, true).await;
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
    let h = fla189_harness(FLA189_HOT, false).await;
    let sql = "SELECT event_type,COUNT(*) FROM events GROUP BY event_type ORDER BY event_type";
    // Planning captures the table view before any later append.
    let plan = h.plan_unrecorded(sql).await;
    common::record_plan(sql, plan.as_ref());
    let segment = h.mutable_segment.as_ref().unwrap();
    let appended = batch_from_csv(
        &segment.snapshot().unwrap()[0].schema(),
        "event_hour,event_type,duration_ms,session\n2026-10-29 13,click,999,new\n",
    );
    segment.append(appended, 1).unwrap();
    // The writer publishes the new hot rows; the plan built above keeps the
    // snapshot it captured.
    h.mutable_provider
        .as_ref()
        .expect("the harness registers its live provider")
        .publish_current("events")
        .unwrap();
    assert_eq!(extract_query_path(&plan).indexed_segments, 2);
    let batches = datafusion::physical_plan::collect(plan, h.ctx.task_ctx())
        .await
        .unwrap();
    assert_eq!(
        fla189_rows(&batches),
        vec![vec!["click", "4"], vec!["view", "3"]]
    );
    // One statement resolves each table reference once, so both aliases scan
    // the same frozen snapshot (the publication that includes the hot row).
    let aliases = "SELECT (SELECT COUNT(*) FROM events a WHERE a.event_hour >= '2026-10-29 13') AS a,(SELECT COUNT(*) FROM events b WHERE b.event_hour >= '2026-10-29 13') AS b";
    let alias_plan = h.plan_unrecorded(aliases).await;
    common::record_plan(aliases, alias_plan.as_ref());
    let alias_rows = datafusion::physical_plan::collect(alias_plan, h.ctx.task_ctx())
        .await
        .unwrap();
    assert_eq!(fla189_rows(&alias_rows), vec![vec!["8", "8"]]);
    assert_eq!(
        fla90_scalar_i64(&h.execute_sql("SELECT COUNT(*) FROM events").await),
        8
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_http_managed_streaming_uses_sealed_indexes() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;
    for hot in ["", FLA189_HOT] {
        let h = fla189_harness(hot, false).await;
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
        // The HTTP handler plans on the same session `query_path` uses;
        // recording it here guards the plan the endpoint executes (FLA-201).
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
    let h = fla189_harness(FLA189_HOT, false).await;
    let sql = "SELECT event_type,COUNT(*) FROM events WHERE event_hour >= '2026-10-29 13' GROUP BY event_type ORDER BY event_type";
    // Planning captures the sealed membership and hot rows before the flush
    // below publishes.
    let plan = h.plan_unrecorded(sql).await;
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
    // Admission captured before the flush published: guard the bound plan
    // directly (FLA-201).
    common::record_plan(sql, plan.as_ref());
    assert_eq!(
        extract_query_path(&plan).indexed_segments,
        2,
        "old admission retains original sealed membership"
    );
    let result = datafusion::physical_plan::collect(plan, h.ctx.task_ctx())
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
    // The upsert-table fixture lives in `tests/integration/common` (shared with the
    // FLA-194 plan baseline — FLA-194 finding 3).
    let h = build_upsert_nullable_harness().await;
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
    // The same statement through the same session entry, guarded like every
    // harness statement: planned once, recorded, then executed.
    let direct = build_upsert_nullable_harness().await;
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
    // Planning captures the validity generation before the invalidation below.
    let plan = h.plan_unrecorded(sql).await;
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
    // Guard the bound plan directly (FLA-201).
    common::record_plan(sql, plan.as_ref());
    assert_eq!(extract_query_path(&plan).indexed_segments, 1);
    let batches = datafusion::physical_plan::collect(plan, h.ctx.task_ctx())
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
    let h = fla189_harness(FLA189_HOT, false).await;
    let sql = "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-29 13'";
    // Planning captures the all-valid generation before the registry bitmap.
    let plan = h.plan_unrecorded(sql).await;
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
    // Admitted before the later registry bitmap: guard the bound plan directly
    // (FLA-201).
    common::record_plan(sql, plan.as_ref());
    assert_eq!(
        extract_query_path(&plan).indexed_segments,
        2,
        "all-valid admission retains both indexes despite a later registry bitmap"
    );
    let result = datafusion::physical_plan::collect(plan, h.ctx.task_ctx())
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
    let h = build_fla93_mutable_harness().await;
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla191_corrected_count_nullable_types_all_null_and_roundtrip() {
    use datafusion::arrow::array::{Int64Array, StringArray};
    use rust_olap::star_tree::builder::StarTreeBuilder;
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
    let restored = StarTreeBuilder::build(std::slice::from_ref(&all_null), &config).unwrap();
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
    let index = StarTreeBuilder::build(std::slice::from_ref(&grouped), &config).unwrap();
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
async fn fla191_logical_null_counts_match_datafusion_in_both_indexes() {
    use datafusion::arrow::array::{ArrayRef, DictionaryArray, Int8Array, NullArray, StringArray};
    use datafusion::arrow::datatypes::{Field, Int8Type, Schema};
    use rust_olap::star_tree::builder::StarTreeBuilder;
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
        let index = StarTreeBuilder::build(std::slice::from_ref(&batch), &config).unwrap();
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
    use rust_olap::query_exec::{QUERY_STATS, QueryStatsSlot};
    let h = fla189_harness(FLA189_HOT, false).await;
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
            let plan = h.plan_unrecorded(sql).await;
            let plan_us = started.elapsed().as_micros();
            let path = extract_query_path(&plan);
            // Guard the plan every sample executes, warm-up or measured
            // (FLA-201): one snapshot per planning call, in call order.
            common::record_plan(sql, plan.as_ref());
            let execution_started = std::time::Instant::now();
            // Execute exactly the plan whose typed path was inspected. Do not
            // call execute_sql(), which would admit and plan another query.
            let batches = datafusion::physical_plan::collect(plan, h.ctx.task_ctx()).await.unwrap();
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

// ---------------------------------------------------------------------------
// SUM, MIN and MAX of no values, of NaN and of signed zeros
// ---------------------------------------------------------------------------

/// `v` (Int64) and `f` (Float64) with SUM, MIN and MAX, split on `k` then `j`,
/// one record per leaf so grouping on `j` is answered by star nodes.
fn extremes_config() -> StarTreeConfig {
    let metric = |column: &str, functions: Vec<AggregationFunction>| MetricAggregation {
        column: column.to_owned(),
        functions,
    };
    let sum_min_max = vec![
        AggregationFunction::Sum,
        AggregationFunction::Min,
        AggregationFunction::Max,
    ];
    let mut v_functions = sum_min_max.clone();
    v_functions.extend([
        AggregationFunction::Count,
        AggregationFunction::DistinctCountHll,
    ]);
    StarTreeConfig {
        dimensions_split_order: vec!["k".to_owned(), "j".to_owned()],
        metric_aggregations: vec![metric("v", v_functions), metric("f", sum_min_max)],
        max_leaf_records: 1,
    }
}

/// The same table twice, with the star-tree and without it.
async fn with_and_without_index(
    segments: &[&str],
) -> (OptimizationTestHarness, OptimizationTestHarness) {
    let builder = || {
        let mut builder = OptimizationTestHarness::builder().table("t", segments[0]);
        for segment in &segments[1..] {
            builder = builder.extra_segment(segment);
        }
        builder
    };
    (
        builder().star_tree_config(extremes_config()).build().await,
        builder().build().await,
    )
}

/// The rows of `sql`, without recording its plan: these tests ask the same
/// few shapes of many groups.
async fn unrecorded_rows(h: &OptimizationTestHarness, sql: &str) -> Vec<Vec<String>> {
    let plan = h.plan_unrecorded(sql).await;
    let batches = datafusion::physical_plan::collect(plan, h.ctx.task_ctx())
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    fla189_rows(&batches)
}

/// `sql` must be answered from the star-tree with the rows the scan returns.
async fn assert_index_matches_scan(
    indexed: &OptimizationTestHarness,
    scanned: &OptimizationTestHarness,
    sql: &str,
) -> Vec<Vec<String>> {
    let info = extract_query_path(&indexed.plan_unrecorded(sql).await);
    assert_eq!(info.path, QueryPath::SegmentQuery, "{sql}: {info:?}");
    assert_eq!(info.scan_segments, 0, "{sql}: {info:?}");
    assert!(info.indexed_segments > 0, "{sql}: {info:?}");
    let expected = unrecorded_rows(scanned, sql).await;
    assert_eq!(unrecorded_rows(indexed, sql).await, expected, "{sql}");
    expected
}

const NULLABLE_SELECT: &str = "SUM(v), MIN(v), MAX(v), SUM(f), MIN(f), MAX(f), COUNT(v)";

#[tokio::test]
async fn sum_min_max_of_only_nulls_are_null_from_the_star_tree() {
    // k = 'b' and j = 'z' hold only NULLs; j = 'z' spans several k.
    let (indexed, scanned) = with_and_without_index(&[
        "k,j,v,f\na,x,1,1.5\na,y,3,2.5\nb,x,,\nb,y,,\nc,x,-5,4.0\nc,y,7,2.0\na,z,,\nc,z,,\n",
    ])
    .await;
    let nulls_then_count = ["", "", "", "", "", "", "0"];
    indexed
        .assert_uses_index("SELECT j, SUM(v), MIN(f) FROM t GROUP BY j ORDER BY j")
        .await;

    for sql in [
        format!("SELECT k, {NULLABLE_SELECT} FROM t GROUP BY k ORDER BY k"),
        format!("SELECT j, {NULLABLE_SELECT} FROM t GROUP BY j ORDER BY j"),
        format!("SELECT k, j, {NULLABLE_SELECT} FROM t GROUP BY k, j ORDER BY k, j"),
        format!("SELECT {NULLABLE_SELECT} FROM t"),
    ] {
        assert_index_matches_scan(&indexed, &scanned, &sql).await;
    }
    for filter in ["k = 'b'", "j = 'z'"] {
        let sql = format!("SELECT {NULLABLE_SELECT} FROM t WHERE {filter}");
        let rows = assert_index_matches_scan(&indexed, &scanned, &sql).await;
        assert_eq!(rows, [nulls_then_count], "{sql}");
    }
    assert_index_matches_scan(
        &indexed,
        &scanned,
        "SELECT k, DISTINCTCOUNTHLL(v) FROM t GROUP BY k ORDER BY k",
    )
    .await;
}

#[tokio::test]
async fn sum_min_max_merge_null_and_valued_segments() {
    // 'a' has values only in the first segment, 'b' only in the second, 'd' in
    // neither.
    let (indexed, scanned) = with_and_without_index(&[
        "k,j,v,f\na,x,1,1.5\nb,x,,\nd,x,,\ne,x,2,0.5\n",
        "k,j,v,f\na,x,,\nb,x,4,2.5\nd,x,,\n",
    ])
    .await;
    let grouped = format!("SELECT k, {NULLABLE_SELECT} FROM t GROUP BY k ORDER BY k");
    indexed.assert_uses_index(&grouped).await;
    assert_index_matches_scan(&indexed, &scanned, &grouped).await;
    for filter in ["k = 'a'", "k = 'b'", "k = 'd'"] {
        let sql = format!("SELECT {NULLABLE_SELECT} FROM t WHERE {filter}");
        assert_index_matches_scan(&indexed, &scanned, &sql).await;
    }
}

/// A grouped scan of a float column holding NaN or both zeros depends on row
/// order in this `DataFusion` version, so each group is compared with the scan
/// of that group alone, which orders floats by IEEE 754 total order.
async fn assert_floats_in_total_order(segments: &[&str], keys: &[&str]) {
    const SELECT: &str = "SUM(f), MIN(f), MAX(f)";
    let (indexed, scanned) = with_and_without_index(segments).await;
    for (column, values) in [("k", keys), ("j", &["x", "y"][..])] {
        let grouped =
            format!("SELECT {column}, {SELECT} FROM t GROUP BY {column} ORDER BY {column}");
        indexed.assert_uses_index(&grouped).await;
        let grouped_rows = unrecorded_rows(&indexed, &grouped).await;
        assert_eq!(grouped_rows.len(), values.len(), "{grouped}");
        for (row, value) in grouped_rows.iter().zip(values) {
            let sql = format!("SELECT {SELECT} FROM t WHERE {column} = '{value}'");
            let expected = assert_index_matches_scan(&indexed, &scanned, &sql).await;
            assert_eq!(row[1..], expected[0], "{grouped}: {value}");
        }
    }
    assert_index_matches_scan(&indexed, &scanned, &format!("SELECT {SELECT} FROM t")).await;
}

#[tokio::test]
async fn float_min_max_of_nan_and_signed_zeros_use_total_order() {
    assert_floats_in_total_order(
        &["k,j,v,f\n\
           nan_first,x,1,NaN\nnan_first,y,1,1.0\nnan_first,y,1,2.0\n\
           nan_last,x,1,1.0\nnan_last,x,1,2.0\nnan_last,y,1,NaN\n\
           nan_mid,x,1,1.0\nnan_mid,x,1,NaN\nnan_mid,y,1,2.0\n\
           nan_only,x,1,NaN\nnan_only,y,1,NaN\n\
           zero_mp,x,1,-0.0\nzero_mp,y,1,0.0\n\
           zero_pm,x,1,0.0\nzero_pm,y,1,-0.0\n"],
        &[
            "nan_first",
            "nan_last",
            "nan_mid",
            "nan_only",
            "zero_mp",
            "zero_pm",
        ],
    )
    .await;
}

#[tokio::test]
async fn float_min_max_merge_nan_and_signed_zeros_across_segments() {
    assert_floats_in_total_order(
        &[
            "k,j,v,f\na,x,1,NaN\nb,x,1,1.0\nc,y,1,-0.0\nd,y,1,0.0\n",
            "k,j,v,f\na,x,1,1.0\nb,x,1,NaN\nc,y,1,0.0\nd,y,1,-0.0\n",
        ],
        &["a", "b", "c", "d"],
    )
    .await;
}

// ---------------------------------------------------------------------------
// Group keys
// ---------------------------------------------------------------------------

/// The same table twice, split on `dimensions` in that order with `SUM(v)`, and
/// without the star-tree.
async fn split_on(
    dimensions: &[&str],
    csv: &str,
) -> (OptimizationTestHarness, OptimizationTestHarness) {
    let config = StarTreeConfig {
        dimensions_split_order: dimensions.iter().map(|&name| name.to_owned()).collect(),
        metric_aggregations: vec![MetricAggregation {
            column: "v".to_owned(),
            functions: vec![AggregationFunction::Sum],
        }],
        max_leaf_records: 1,
    };
    let indexed = OptimizationTestHarness::builder()
        .table("t", csv)
        .star_tree_config(config)
        .build()
        .await;
    let scanned = OptimizationTestHarness::builder()
        .table("t", csv)
        .build()
        .await;
    (indexed, scanned)
}

#[tokio::test]
async fn group_by_in_another_order_than_the_split_order() {
    // `j` has more values than `k`, so a key read in the wrong order cannot
    // even be decoded.
    let (indexed, scanned) =
        split_on(&["k", "j"], "k,j,v\na,x,1\nb,x,2\nb,y,4\na,z,8\nb,w,16\n").await;
    indexed
        .assert_uses_index("SELECT j, k, SUM(v) FROM t GROUP BY j, k ORDER BY j, k")
        .await;
    for sql in [
        "SELECT j, k, SUM(v) FROM t GROUP BY j, k ORDER BY j, k",
        "SELECT j, k, SUM(v) FROM t WHERE k = 'b' GROUP BY j, k ORDER BY j, k",
        "SELECT j, k, SUM(v) FROM t WHERE j <> 'x' GROUP BY j, k ORDER BY j, k",
    ] {
        assert_index_matches_scan(&indexed, &scanned, sql).await;
    }
}

#[tokio::test]
async fn group_by_five_dimensions_keeps_every_group_apart() {
    let (indexed, scanned) = split_on(
        &["a", "b", "c", "d", "e"],
        "a,b,c,d,e,v\np,p,p,p,x,1\np,p,p,p,y,2\np,p,p,p,y,4\nq,p,p,p,x,8\n",
    )
    .await;
    let sql = "SELECT a, b, c, d, e, SUM(v) FROM t GROUP BY a, b, c, d, e \
               ORDER BY a, b, c, d, e";
    indexed.assert_uses_index(sql).await;
    assert_index_matches_scan(&indexed, &scanned, sql).await;
    // The same groups, gathered from leaf rows under a filter.
    let filtered = "SELECT a, b, c, d, e, SUM(v) FROM t WHERE e <> 'z' \
                    GROUP BY a, b, c, d, e ORDER BY a, b, c, d, e";
    assert_index_matches_scan(&indexed, &scanned, filtered).await;
}

// ---------------------------------------------------------------------------
// FLA-264: every metric type uses the index, and a query has the same column
// names, types and values with and without it
// ---------------------------------------------------------------------------

/// The metric columns: every integer and float type a star-tree accepts.
const FLA264_METRICS: [(&str, ArrowType); 10] = [
    ("c_i8", ArrowType::Int8),
    ("c_i16", ArrowType::Int16),
    ("c_i32", ArrowType::Int32),
    ("c_i64", ArrowType::Int64),
    ("c_u8", ArrowType::UInt8),
    ("c_u16", ArrowType::UInt16),
    ("c_u32", ArrowType::UInt32),
    ("c_u64", ArrowType::UInt64),
    ("c_f32", ArrowType::Float32),
    ("c_f64", ArrowType::Float64),
];

/// `(name, d, signed, unsigned, float)`: every signed column holds `signed`,
/// every unsigned one `unsigned` and every float one `float`.
type Fla264Row = (&'static str, i64, Option<i64>, Option<u64>, Option<f64>);

/// Negatives, NULLs, a group that is all NULL (`c`) and sums that the
/// column's own type cannot hold (`a`: 100 + 100 in `Int8`, 200 + 200 in
/// `UInt8`).
const FLA264_FIRST: &[Fla264Row] = &[
    ("a", 0, Some(100), Some(200), Some(1.5)),
    ("a", 1, Some(100), Some(200), Some(-2.25)),
    ("a", 2, Some(-3), Some(3), Some(3.5)),
    ("a", 0, None, None, None),
    ("b", 1, Some(-100), Some(100), Some(-0.5)),
    ("b", 2, Some(-7), Some(7), Some(8.0)),
    ("c", 0, None, None, None),
    ("c", 1, None, None, None),
];
const FLA264_SECOND: &[Fla264Row] = &[
    ("a", 0, Some(50), Some(50), Some(0.25)),
    ("b", 1, Some(-120), Some(240), Some(-9.0)),
    ("c", 2, None, None, None),
];
const FLA264_HOT: &[Fla264Row] = &[
    ("a", 1, Some(127), Some(255), Some(16.0)),
    ("b", 2, Some(-128), Some(0), None),
    ("c", 0, None, None, None),
    ("d", 0, Some(5), Some(5), Some(5.0)),
];

fn fla264_schema() -> Arc<datafusion::arrow::datatypes::Schema> {
    let mut fields = vec![
        // The type a loaded string column has in the table.
        ArrowField::new("name", ArrowType::Utf8View, true),
        ArrowField::new("d", ArrowType::Int64, true),
    ];
    for (column, data_type) in FLA264_METRICS {
        fields.push(ArrowField::new(column, data_type, true));
    }
    Arc::new(datafusion::arrow::datatypes::Schema::new(fields))
}

fn fla264_batch(rows: &[Fla264Row]) -> datafusion::arrow::record_batch::RecordBatch {
    use datafusion::arrow::array::{
        ArrayRef, Float64Array, Int64Array, StringViewArray, UInt64Array,
    };
    let signed: ArrayRef = Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.2)));
    let unsigned: ArrayRef = Arc::new(UInt64Array::from_iter(rows.iter().map(|r| r.3)));
    let float: ArrayRef = Arc::new(Float64Array::from_iter(rows.iter().map(|r| r.4)));
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(StringViewArray::from_iter_values(rows.iter().map(|r| r.0))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
    ];
    for (_, data_type) in FLA264_METRICS {
        let source = if data_type.is_unsigned_integer() {
            &unsigned
        } else if data_type.is_floating() {
            &float
        } else {
            &signed
        };
        columns.push(datafusion::arrow::compute::cast(source, &data_type).unwrap());
    }
    datafusion::arrow::record_batch::RecordBatch::try_new(fla264_schema(), columns).unwrap()
}

fn fla264_csv(rows: &[Fla264Row]) -> String {
    let batch = fla264_batch(rows);
    let mut out = Vec::new();
    datafusion::arrow::csv::Writer::new(&mut out)
        .write(&batch)
        .unwrap();
    String::from_utf8(out).unwrap()
}

fn fla264_parquet(dir: &std::path::Path, rows: &[Fla264Row]) -> std::path::PathBuf {
    let path = dir.join("fla264.parquet");
    let file = std::fs::File::create(&path).unwrap();
    let mut writer =
        datafusion::parquet::arrow::ArrowWriter::try_new(file, fla264_schema(), None).unwrap();
    writer.write(&fla264_batch(rows)).unwrap();
    writer.close().unwrap();
    path
}

fn fla264_config() -> StarTreeConfig {
    let mut metric_aggregations: Vec<MetricAggregation> = FLA264_METRICS
        .iter()
        .map(|(column, _)| {
            let mut functions = vec![
                AggregationFunction::Sum,
                AggregationFunction::Min,
                AggregationFunction::Max,
                AggregationFunction::Count,
            ];
            if *column == "c_i32" {
                functions.push(AggregationFunction::DistinctCountHll);
            }
            MetricAggregation {
                column: (*column).to_owned(),
                functions,
            }
        })
        .collect();
    metric_aggregations.push(MetricAggregation {
        column: "*".to_owned(),
        functions: vec![AggregationFunction::Count],
    });
    StarTreeConfig {
        dimensions_split_order: vec!["name".to_owned(), "d".to_owned()],
        metric_aggregations,
        max_leaf_records: 1,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fla264Index {
    /// No star-tree: the reference every other table is compared with.
    None,
    /// Both sealed segments have the index.
    All,
    /// Only the first sealed segment has it.
    FirstOnly,
}

/// Two sealed segments, plus in-memory rows when `hot` is not empty. The files
/// the harness loads must outlive the build, so the directory comes back too.
async fn fla264_harness(
    index: Fla264Index,
    hot: &[Fla264Row],
) -> (OptimizationTestHarness, tempfile::TempDir) {
    let source = tempfile::TempDir::new().unwrap();
    let mut builder = OptimizationTestHarness::builder()
        .table("t", "")
        .source_file(fla264_parquet(source.path(), FLA264_FIRST))
        .extra_segment(&fla264_csv(FLA264_SECOND));
    if index != Fla264Index::None {
        builder = builder.star_tree_config(fla264_config());
    }
    if index == Fla264Index::FirstOnly {
        builder = builder.skip_index_on_second_segment();
    }
    if !hot.is_empty() {
        builder = builder.mutable_segment_batch(fla264_batch(hot));
    }
    (builder.build().await, source)
}

/// What a client sees of a result: column names, types, and the rows.
type Fla264Shape = (Vec<(String, ArrowType)>, Vec<String>);

fn fla264_shape(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> Fla264Shape {
    // A result without rows has no batch, so its columns are compared over
    // HTTP, which takes them from the plan.
    let columns = batches.first().map_or_else(Vec::new, |batch| {
        batch
            .schema()
            .fields()
            .iter()
            .map(|field| (field.name().clone(), field.data_type().clone()))
            .collect()
    });
    (columns, sorted_rows_and_types(batches).1)
}

/// Every function of every metric column, unaliased.
fn fla264_all_aggregates() -> String {
    FLA264_METRICS
        .iter()
        .flat_map(|(column, _)| {
            ["SUM", "MIN", "MAX", "COUNT"].map(|function| format!("{function}({column})"))
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn fla264_queries() -> Vec<String> {
    let all = fla264_all_aggregates();
    let mut queries = vec![
        format!("SELECT name, {all} FROM t GROUP BY name"),
        format!("SELECT {all} FROM t"),
        format!("SELECT {all} FROM t WHERE name = 'c'"),
        "SELECT name, DISTINCTCOUNTHLL(c_i32) FROM t GROUP BY name".to_owned(),
        "SELECT DISTINCTCOUNTHLL(c_i32) FROM t".to_owned(),
    ];
    // No matching rows, though each value occurs: only reading the segments
    // can tell.
    queries.extend(fla264_filtered("name = 'b' AND d = 0"));
    queries
}

/// Grouped and ungrouped, every aggregate and the distinct count, over `filter`.
fn fla264_filtered(filter: &str) -> [String; 4] {
    let all = fla264_all_aggregates();
    [
        format!("SELECT name, {all} FROM t WHERE {filter} GROUP BY name"),
        format!("SELECT {all} FROM t WHERE {filter}"),
        format!("SELECT name, DISTINCTCOUNTHLL(c_i32) FROM t WHERE {filter} GROUP BY name"),
        format!("SELECT DISTINCTCOUNTHLL(c_i32) FROM t WHERE {filter}"),
    ]
}

/// A value no row has prunes every segment before one is read, so there is no
/// index or scan to assert, only the answer.
async fn fla264_assert_pruned_answers(h: &OptimizationTestHarness, scan: &OptimizationTestHarness) {
    for sql in fla264_filtered("name = 'missing'") {
        assert_eq!(
            fla264_outcome(h, &sql).await,
            fla264_outcome(scan, &sql).await,
            "{sql}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla264_every_metric_type_uses_the_index_with_the_scan_names_and_types() {
    let (indexed, _a) = fla264_harness(Fla264Index::All, &[]).await;
    let (scan, _b) = fla264_harness(Fla264Index::None, &[]).await;
    fla264_assert_pruned_answers(&indexed, &scan).await;
    for sql in fla264_queries() {
        indexed.assert_uses_index(&sql).await;
        assert_eq!(
            fla264_outcome(&indexed, &sql).await,
            fla264_outcome(&scan, &sql).await,
            "{sql}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla264_a_partly_indexed_table_has_the_scan_names_and_types() {
    for hot in [&[][..], FLA264_HOT] {
        let (partial, _a) = fla264_harness(Fla264Index::FirstOnly, hot).await;
        let (scan, _b) = fla264_harness(Fla264Index::None, hot).await;
        fla264_assert_pruned_answers(&partial, &scan).await;
        for sql in fla264_queries() {
            partial.assert_partial_index(&sql).await;
            assert_eq!(
                fla264_outcome(&partial, &sql).await,
                fla264_outcome(&scan, &sql).await,
                "{sql}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla264_in_memory_rows_merge_with_indexed_segments() {
    let (indexed, _a) = fla264_harness(Fla264Index::All, FLA264_HOT).await;
    let (scan, _b) = fla264_harness(Fla264Index::None, FLA264_HOT).await;
    fla264_assert_pruned_answers(&indexed, &scan).await;
    for sql in fla264_queries() {
        indexed.assert_partial_index(&sql).await;
        assert_eq!(
            fla264_outcome(&indexed, &sql).await,
            fla264_outcome(&scan, &sql).await,
            "{sql}"
        );
    }
}

/// The answer or the error of `sql`, as a client would get it.
async fn fla264_outcome(h: &OptimizationTestHarness, sql: &str) -> Result<Fla264Shape, String> {
    match h.ctx.sql(sql).await.unwrap().collect().await {
        Ok(batches) => Ok(fla264_shape(&batches)),
        // Which bad value a failing cast names depends on the scan order.
        Err(error) if error.to_string().contains("Cast error") => Err("cast error".to_owned()),
        Err(error) => Err(error.to_string()),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla264_a_cast_that_can_change_values_is_not_served_by_the_index() {
    let (indexed, _a) = fla264_harness(Fla264Index::All, &[]).await;
    let (scan, _b) = fla264_harness(Fla264Index::None, &[]).await;
    for sql in [
        // Narrows: `UInt8` cannot hold 200 as a `TINYINT`.
        "SELECT SUM(CAST(c_u8 AS TINYINT)) FROM t",
        // Truncates each value before adding.
        "SELECT name, SUM(CAST(c_f64 AS BIGINT)) FROM t GROUP BY name",
        "SELECT SUM(CAST(c_i32 AS SMALLINT)) FROM t",
        "SELECT SUM(CAST(c_i64 AS DOUBLE)) FROM t",
        "SELECT MIN(CAST(c_i32 AS BIGINT)) FROM t",
        "SELECT COUNT(TRY_CAST(c_u8 AS TINYINT)) FROM t",
    ] {
        indexed.assert_bypasses_optimizer(sql).await;
        assert_eq!(
            fla264_outcome(&indexed, sql).await,
            fla264_outcome(&scan, sql).await,
            "{sql}"
        );
    }
    // The cast DataFusion adds itself, written out, is the same expression.
    indexed
        .assert_uses_index("SELECT SUM(CAST(c_i32 AS BIGINT)) FROM t")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla264_http_returns_the_same_columns_with_and_without_the_index() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    async fn post(h: &OptimizationTestHarness, sql: &str) -> serde_json::Value {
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
        let response = http_api::create_router(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/query/sql")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::json!({ "sql": sql }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK, "{sql}");
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice::<serde_json::Value>(&body).unwrap()["result_table"].take()
    }

    let (indexed, _a) = fla264_harness(Fla264Index::All, &[]).await;
    let (partial, _b) = fla264_harness(Fla264Index::FirstOnly, &[]).await;
    let (scan, _c) = fla264_harness(Fla264Index::None, &[]).await;
    let all = fla264_all_aggregates();
    for sql in [
        format!("SELECT name, {all} FROM t GROUP BY name ORDER BY name"),
        format!("SELECT {all} FROM t"),
    ] {
        indexed.assert_uses_index(&sql).await;
        partial.assert_partial_index(&sql).await;
        let expected = post(&scan, &sql).await;
        assert_eq!(post(&indexed, &sql).await, expected, "{sql}");
        assert_eq!(post(&partial, &sql).await, expected, "{sql}");
    }
    // No matching rows: the columns are still named.
    let sql = format!("SELECT name, {all} FROM t WHERE name = 'b' AND d = 0 GROUP BY name");
    let expected = post(&scan, &sql).await;
    assert_eq!(expected["rows"], serde_json::json!([]), "{sql}");
    assert_eq!(expected["data_schema"]["column_names"][0], "name", "{sql}");
    assert_eq!(post(&indexed, &sql).await, expected, "{sql}");
    assert_eq!(post(&partial, &sql).await, expected, "{sql}");
}

/// A segment holding `UInt64` values past `i64::MAX` cannot be indexed, and
/// sums pass it both inside one segment and only across segments.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla264_uint64_sums_past_i64_max() {
    const HALF: u64 = 6_000_000_000_000_000_000;
    let row = |name: &str, d: i64, value: u64| format!("{name},{d},{value}\n");
    let header = "name,d,v\n";
    // `a` passes i64::MAX inside the first segment, `b` only across the two.
    let first = format!(
        "{header}{}{}{}",
        row("a", 0, HALF),
        row("a", 1, HALF),
        row("b", 0, HALF)
    );
    let second = format!("{header}{}{}", row("b", 1, HALF), row("a", 0, 1));
    let huge = format!("{header}{}", row("b", 0, u64::MAX - 1));
    let config = StarTreeConfig {
        dimensions_split_order: vec!["name".to_owned(), "d".to_owned()],
        metric_aggregations: vec![MetricAggregation {
            column: "v".to_owned(),
            functions: vec![
                AggregationFunction::Sum,
                AggregationFunction::Min,
                AggregationFunction::Max,
            ],
        }],
        max_leaf_records: 1,
    };
    let source = tempfile::TempDir::new().unwrap();
    let parquet = |csv: &str| {
        use datafusion::arrow::datatypes::{Field, Schema};
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", ArrowType::Utf8, true),
            Field::new("d", ArrowType::Int64, true),
            Field::new("v", ArrowType::UInt64, true),
        ]));
        let batches: Vec<_> = datafusion::arrow::csv::ReaderBuilder::new(Arc::clone(&schema))
            .with_header(true)
            .build(std::io::Cursor::new(csv))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let path = source.path().join("u.parquet");
        let file = std::fs::File::create(&path).unwrap();
        let mut writer =
            datafusion::parquet::arrow::ArrowWriter::try_new(file, schema, None).unwrap();
        for batch in &batches {
            writer.write(batch).unwrap();
        }
        writer.close().unwrap();
        path
    };

    let sql = "SELECT name, SUM(v), MIN(v), MAX(v) FROM t GROUP BY name";
    let total = "SELECT SUM(v), MIN(v), MAX(v) FROM t";
    for (hot, indexed_only) in [(None, true), (Some(huge.as_str()), false)] {
        let build = |star_tree: Option<StarTreeConfig>| {
            let mut builder = OptimizationTestHarness::builder()
                .table("t", "")
                .source_file(parquet(&first))
                .extra_segment(&second);
            if let Some(config) = star_tree {
                builder = builder.star_tree_config(config);
            }
            if let Some(csv) = hot {
                builder = builder.mutable_segment(csv);
            }
            builder.build()
        };
        let indexed = build(Some(config.clone())).await;
        let scan = build(None).await;
        for sql in [sql, total] {
            if indexed_only {
                indexed.assert_uses_index(sql).await;
            } else {
                indexed.assert_partial_index(sql).await;
            }
            assert_eq!(
                fla264_outcome(&indexed, sql).await,
                fla264_outcome(&scan, sql).await,
                "{sql}"
            );
        }
    }
}

/// The background build reads the segment back from its data file, where
/// Iceberg keeps `UInt64` as `Decimal128(20, 0)`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla264_a_background_build_indexes_a_uint64_metric() {
    use rust_olap::indexer::{BackgroundIndexer, IndexAction, IndexJob};

    let (h, _a) = fla264_harness(Fla264Index::FirstOnly, &[]).await;
    let config = fla264_config();
    let unindexed = h.catalog.read().unwrap().get_table("t").unwrap().segments()[1]
        .id
        .clone();
    let mut indexer = BackgroundIndexer::new(Arc::clone(&h.catalog), h.tmp_dir.path().join("data"));
    indexer.start();
    indexer.submit(vec![IndexJob {
        table_name: "t".to_owned(),
        segment_id: unindexed,
        action: IndexAction::StarTree {
            config_hash: config.config_hash(),
            config,
        },
    }]);
    indexer.shutdown().await;

    h.assert_uses_index("SELECT name, SUM(c_u64) FROM t GROUP BY name")
        .await;
}

/// Grouped queries on a table whose star-tree is configured but not built yet,
/// as during a background build: every segment is scanned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla264_grouped_aggregates_before_the_index_is_built_succeed() {
    use rust_olap::index_state::SidecarKind;

    let (unbuilt, _a) = fla264_harness(Fla264Index::All, &[]).await;
    let (scan, _b) = fla264_harness(Fla264Index::None, &[]).await;
    let segments: Vec<String> = unbuilt
        .catalog
        .read()
        .unwrap()
        .get_table("t")
        .unwrap()
        .segments()
        .iter()
        .map(|segment| segment.id.clone())
        .collect();
    for segment in segments {
        unbuilt
            .catalog
            .write()
            .unwrap()
            .set_segment_index("t", &segment, SidecarKind::StarTree, None)
            .unwrap();
    }
    unbuilt
        .assert_scan_fallback("SELECT name, MIN(c_i32) FROM t GROUP BY name")
        .await;
    for (column, _) in FLA264_METRICS {
        let sql = format!("SELECT name, MIN({column}), MAX({column}) FROM t GROUP BY name");
        assert_eq!(
            fla264_outcome(&unbuilt, &sql).await,
            fla264_outcome(&scan, &sql).await,
            "{sql}"
        );
    }
}

/// An upsert table without a star-tree answers every aggregate through the
/// segment path, so that superseded rows are not counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla264_grouped_aggregates_on_an_upsert_table_succeed() {
    let source = tempfile::TempDir::new().unwrap();
    let upsert = rust_olap::upsert::UpsertConfig {
        mode: rust_olap::upsert::UpsertMode::Full,
        primary_key_columns: vec!["d".to_owned()],
        comparison_column: None,
    };
    let rows: &[Fla264Row] = &FLA264_FIRST[..3];
    let h = OptimizationTestHarness::builder()
        .table("t", "")
        .source_file(fla264_parquet(source.path(), rows))
        .upsert(upsert)
        .build()
        .await;
    let (scan, _b) = {
        let source = tempfile::TempDir::new().unwrap();
        let h = OptimizationTestHarness::builder()
            .table("t", "")
            .source_file(fla264_parquet(source.path(), rows))
            .build()
            .await;
        (h, source)
    };
    // MIN and MAX on their own first: a SUM in the same query changes which
    // plan DataFusion builds for the whole aggregate.
    let mut queries: Vec<String> = FLA264_METRICS
        .iter()
        .flat_map(|(column, _)| {
            [
                format!("SELECT name, MIN({column}), MAX({column}) FROM t GROUP BY name"),
                format!("SELECT name, SUM({column}) FROM t GROUP BY name"),
            ]
        })
        .collect();
    queries.push("SELECT d, MIN(name), MAX(name) FROM t GROUP BY d".to_owned());
    for sql in queries {
        assert_eq!(
            fla264_outcome(&h, &sql).await,
            fla264_outcome(&scan, &sql).await,
            "{sql}"
        );
    }
}

/// The index is read by column name, so a subquery that puts something else
/// under a metric's or dimension's name must be answered by `DataFusion`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla264_a_subquery_that_computes_or_renames_a_column_is_not_served_by_the_index() {
    let (indexed, _a) = fla264_harness(Fla264Index::All, &[]).await;
    let (scan, _b) = fla264_harness(Fla264Index::None, &[]).await;
    // The second load replaces the row with `d = 1`; the plain table holds only
    // the winners.
    let rows: &[Fla264Row] = &FLA264_FIRST[..3];
    let replacement: &[Fla264Row] = &FLA264_SECOND[1..2];
    let winners = [rows[0], replacement[0], rows[2]];
    let source = tempfile::TempDir::new().unwrap();
    let upsert = OptimizationTestHarness::builder()
        .table("t", "")
        .source_file(fla264_parquet(source.path(), rows))
        .extra_segment(&fla264_csv(replacement))
        .upsert(rust_olap::upsert::UpsertConfig {
            mode: rust_olap::upsert::UpsertMode::Full,
            primary_key_columns: vec!["d".to_owned()],
            comparison_column: None,
        })
        .build()
        .await;
    let plain_source = tempfile::TempDir::new().unwrap();
    let plain = OptimizationTestHarness::builder()
        .table("t", "")
        .source_file(fla264_parquet(plain_source.path(), &winners))
        .build()
        .await;

    for sql in [
        "SELECT name, SUM(c_i32) FROM (SELECT name, abs(c_i32) AS c_i32 FROM t) GROUP BY name",
        "SELECT SUM(c_i32) FROM (SELECT d AS c_i32 FROM t)",
        "SELECT SUM(c_i64), MIN(c_i64), MAX(c_i64) FROM (SELECT c_i64 * 2 AS c_i64 FROM t)",
        "SELECT name, SUM(c_i32) FROM (SELECT CAST(d AS VARCHAR) AS name, c_i32 FROM t) \
         GROUP BY name",
    ] {
        indexed.assert_bypasses_optimizer(sql).await;
        assert_eq!(
            fla264_outcome(&indexed, sql).await,
            fla264_outcome(&scan, sql).await,
            "{sql}"
        );
        assert_eq!(
            fla264_outcome(&upsert, sql).await,
            fla264_outcome(&plain, sql).await,
            "upsert: {sql}"
        );
    }
}

// ---------------------------------------------------------------------------
// FLA-265: filtered counts on FlareDB's own tables are answered by the
// table's own indexes, and an index answer is the scan's answer.
// ---------------------------------------------------------------------------

mod own_table_filtered_count {
    use super::*;
    use datafusion::arrow::array::{BooleanArray, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{Schema, SchemaRef};
    use datafusion::arrow::record_batch::RecordBatch;
    use rust_olap::catalog::BloomFilterColumnConfig;
    use rust_olap::index_state::SidecarKind;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            ArrowField::new("visitor", ArrowType::Utf8, true),
            ArrowField::new("n", ArrowType::Int64, true),
            ArrowField::new("flag", ArrowType::Boolean, true),
        ]))
    }

    type Row = (Option<&'static str>, Option<i64>, Option<bool>);

    fn batch(rows: &[Row]) -> RecordBatch {
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(rows.iter().map(|r| r.0).collect::<StringArray>()),
                Arc::new(rows.iter().map(|r| r.1).collect::<Int64Array>()),
                Arc::new(rows.iter().map(|r| r.2).collect::<BooleanArray>()),
            ],
        )
        .expect("batch")
    }

    const FIRST: &[Row] = &[
        (Some("a"), Some(-7), Some(true)),
        (Some("a"), Some(0), Some(false)),
        (Some("b"), Some(2), Some(true)),
        (None, Some(5), None),
        (Some("a"), None, Some(true)),
        (Some("c"), Some(-1), Some(false)),
    ];
    const SECOND: &[Row] = &[
        (Some("a"), Some(3), Some(true)),
        (Some("b"), Some(0), None),
        (Some("a"), None, None),
        (None, None, Some(false)),
        (Some("a"), Some(9), Some(false)),
    ];
    const HOT: &[Row] = &[
        (Some("a"), Some(-2), Some(true)),
        (Some("a"), Some(4), Some(false)),
        (Some("b"), None, Some(true)),
    ];

    /// `t`: two sealed segments (and optionally in-memory rows) with inverted,
    /// bloom and range indexes; `truth`: the same rows in a plain table.
    async fn fixture(
        inverted: Option<&[&str]>,
        bloom: Option<&str>,
        range: Option<&str>,
        hot: bool,
    ) -> SealedFixture {
        let owned = |columns: &[&str]| columns.iter().map(|c| (*c).to_owned()).collect();
        let fixture = build_sealed_fixture(
            "t",
            None,
            schema(),
            vec![vec![batch(FIRST)], vec![batch(SECOND)]],
            SealedIndexes {
                inverted: inverted.map(owned),
                bloom: bloom.map(|column| {
                    vec![BloomFilterColumnConfig {
                        column: column.to_owned(),
                        fpp: 0.01,
                        ndv: None,
                    }]
                }),
                range: range.map(|column| vec![column.to_owned()]),
                ..SealedIndexes::default()
            },
            hot.then(|| batch(HOT)),
        )
        .await;
        let mut rows = [FIRST, SECOND].concat();
        if hot {
            rows.extend_from_slice(HOT);
        }
        let truth = datafusion::datasource::MemTable::try_new(schema(), vec![vec![batch(&rows)]])
            .expect("truth table");
        fixture
            .harness
            .ctx
            .register_table("public.truth", Arc::new(truth))
            .expect("register truth table");
        fixture
    }

    async fn count(h: &OptimizationTestHarness, table: &str, predicate: &str) -> i64 {
        let sql = format!("SELECT COUNT(*) FROM {table} WHERE {predicate}");
        let plan = h.plan_unrecorded(&sql).await;
        let batches = datafusion::physical_plan::collect(plan, h.ctx.task_ctx())
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64 count")
            .value(0)
    }

    /// The rows a plain scan returns, which uses the same indexes to skip rows.
    async fn rows(h: &OptimizationTestHarness, table: &str, predicate: &str) -> String {
        let sql = format!("SELECT * FROM {table} WHERE {predicate} ORDER BY visitor, n, flag");
        let batches = h
            .ctx
            .sql(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .collect()
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        datafusion::arrow::util::pretty::pretty_format_batches(&batches)
            .expect("format rows")
            .to_string()
    }

    const PREDICATES: &[&str] = &[
        "visitor = 'a'",
        "visitor = 'zzz'",
        "n >= 0",
        "n > 0",
        "n < 0",
        "n <= 0",
        "n > -3",
        "n < 3",
        "n >= -7 AND n <= 0",
        "n > -100",
        "n > 100",
        "n < -100",
        "n > '2'",
        "n > 1.5",
        "visitor = 'a' AND n >= 0",
        "visitor = 'a' AND n < 0",
        "visitor = 'b' AND n > 1",
        "flag = true",
        "visitor = 'a' AND flag",
    ];

    async fn assert_counts_match_the_scan(f: &SealedFixture) {
        let mut wrong = Vec::new();
        for predicate in PREDICATES {
            let got = count(&f.harness, "t", predicate).await;
            let expected = count(&f.harness, "truth", predicate).await;
            if got != expected {
                wrong.push(format!("{predicate}: got {got}, expected {expected}"));
            }
            let got = rows(&f.harness, "t", predicate).await;
            let expected = rows(&f.harness, "truth", predicate).await;
            if got != expected {
                wrong.push(format!("{predicate} rows:\n{got}\nexpected:\n{expected}"));
            }
        }
        assert!(wrong.is_empty(), "wrong counts:\n{}", wrong.join("\n"));
    }

    /// An upsert count must not drop the predicate no index answers: `n` has
    /// no range index here.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_upsert_count_keeps_the_predicate_no_index_answers() {
        let tmp = tempfile::tempdir().expect("tmp");
        let data_dir = tmp.path().join("data");
        let catalog = common::new_harness_catalog(&data_dir);
        let sink = common::local_warehouse_sink(&data_dir).await;
        let inverted = vec!["visitor".to_owned()];
        sink.create_table(
            &catalog,
            "u",
            &schema(),
            rust_olap::table_settings::TableSettings {
                upsert: Some(rust_olap::upsert::UpsertConfig {
                    mode: rust_olap::upsert::UpsertMode::Full,
                    primary_key_columns: vec!["n".to_owned()],
                    comparison_column: None,
                }),
                inverted_columns: Some(inverted.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("create table");
        let rows = [
            (Some("a"), Some(1), None),
            (Some("a"), Some(2), None),
            (Some("a"), Some(20), None),
            (Some("b"), Some(30), None),
        ];
        let meta = common::seal_with(
            &sink,
            common::SealSpec::new(&data_dir, "u", schema(), vec![batch(&rows)], 0, 10).indexes(
                rust_olap::ingestion::flush::SealIndexConfig {
                    inverted_index_columns: Some(&inverted),
                    ..Default::default()
                },
            ),
        )
        .await;
        catalog
            .write()
            .expect("catalog write")
            .add_segment("u", meta.clone())
            .expect("add segment");
        let bitmaps = rust_olap::bitmap_registry::new_bitmap_registry();
        rust_olap::bitmap_registry::register_bitmap(&bitmaps, "u", &meta.id, (0..4).collect())
            .expect("all rows valid");
        let (ctx, _, _) = common::create_test_session_with_bitmaps(
            &catalog, &data_dir, None, None, None, sink, bitmaps,
        );

        let batches = ctx
            .sql("SELECT COUNT(*) FROM u WHERE visitor = 'a' AND n > 15")
            .await
            .expect("sql")
            .collect()
            .await
            .expect("count");
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64 count")
            .value(0);
        assert_eq!(count, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn inverted_index_answers_on_an_append_only_table() {
        let f = fixture(Some(&["visitor"]), None, None, false).await;
        let sql = "SELECT COUNT(*) FROM t WHERE visitor = 'a'";
        f.harness.assert_inverted_count(sql).await;
        assert_eq!(count(&f.harness, "t", "visitor = 'a'").await, 6);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn range_index_answers_on_an_append_only_table() {
        let f = fixture(None, None, Some("n"), false).await;
        let sql = "SELECT COUNT(*) FROM t WHERE n > 1";
        f.harness.assert_inverted_count(sql).await;
        assert_eq!(count(&f.harness, "t", "n > 1").await, 4);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn combined_predicates_are_answered_by_both_indexes() {
        let f = fixture(Some(&["visitor"]), Some("visitor"), Some("n"), false).await;
        for predicate in ["visitor = 'a'", "visitor = 'a' AND n >= 0", "n < 0"] {
            f.harness
                .assert_inverted_count(&format!("SELECT COUNT(*) FROM t WHERE {predicate}"))
                .await;
        }
        assert_counts_match_the_scan(&f).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn counts_match_without_a_bloom_filter() {
        let f = fixture(Some(&["visitor", "flag"]), None, Some("n"), false).await;
        assert_counts_match_the_scan(&f).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn counts_match_when_one_segment_lacks_an_index() {
        for kind in [SidecarKind::Inverted, SidecarKind::Range] {
            let f = fixture(Some(&["visitor"]), None, Some("n"), false).await;
            f.harness
                .catalog
                .write()
                .expect("catalog")
                .set_segment_index("t", &f.segments[1].id, kind, None)
                .expect("drop one segment's index record");
            assert_counts_match_the_scan(&f).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn counts_match_with_rows_in_memory() {
        let f = fixture(Some(&["visitor", "flag"]), Some("visitor"), Some("n"), true).await;
        assert_counts_match_the_scan(&f).await;
    }
}
