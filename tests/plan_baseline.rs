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
//! Run-specific text (temp-dir paths, scan-lease `pid_uuid` namespaces,
//! content-hash file names, ULIDs/UUIDs, byte counts) is normalised away so
//! snapshots are stable across machines, runs, and CI. Phase 1 deletion PRs
//! of the reset must keep these snapshots green: a changed plan fails
//! `cargo test` with a diff naming the affected case.
//!
//! # Scope
//!
//! Cases are planned through the **unmanaged** path. `ManagedQuery::begin`
//! requires the Linux-only `BoottimeClock` (`src/read_lifetime.rs`), so
//! managed admission cannot run on macOS dev machines at all — the same
//! pre-existing platform constraint behind the FLA-189 managed test
//! failures on macOS. The managed path plans the same `DataFrame` plan and
//! only wraps it in the `LifetimeExec` admission token; Phase 1 deletion
//! PRs target query planning (optimizer rules, planners, pushdowns), which
//! the unmanaged snapshots cover.
//!
//! Statements `query_path_e2e.rs` executes only to check *result values*
//! (no path/plan assertion) are out of scope: they do not constrain the
//! plan shape. Result-only ground-truth queries (`COUNT(DISTINCT)`
//! comparisons, FLA-93/FLA-106 exact-value checks) are excluded for the
//! same reason.

mod common;

use common::*;

use std::fmt::Write as _;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::physical_plan::displayable;
use rust_olap::ingestion::transform::{TransformConfig, TransformExpression, TransformFunction};
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

// ---------------------------------------------------------------------------
// Plan rendering + normalisation
// ---------------------------------------------------------------------------

/// Render the physical plan for `sql` on the harness session.
async fn plan_text(h: &OptimizationTestHarness, sql: &str) -> String {
    let df = h
        .ctx
        .sql(sql)
        .await
        .unwrap_or_else(|e| panic!("SQL parse failed for: {sql}\nerror: {e}"));
    let plan = df
        .create_physical_plan()
        .await
        .unwrap_or_else(|e| panic!("physical plan failed for: {sql}\nerror: {e}"));
    displayable(plan.as_ref()).indent(true).to_string()
}

/// Plan + normalise + snapshot one corpus case under `name`.
async fn snap(h: &OptimizationTestHarness, name: &str, sql: &str) {
    let text = plan_text(h, sql).await;
    insta::assert_snapshot!(name, normalize(&text));
}

/// Characters that may appear inside a filesystem path token.
fn is_path_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '/' | '-' | '~')
}

/// Strip run-specific text so snapshots are stable across machines and runs:
///
/// 1. `*.parquet` path tokens inside `file_groups` (temp dir + scan-lease
///    `pid_uuid` dir + content-hash file name are all per-run) →
///    `<SCAN_FILE#n>` (numbered in order of appearance so group structure
///    and per-group file counts stay visible in diffs);
/// 2. scan-lease namespaces `<pid>_<uuid>` → `<LEASE_NS>`;
/// 3. bare UUIDs → `<UUID>`; ULIDs → `<ULID>`;
/// 4. any remaining token carrying a temp-dir marker → `<TMP_PATH>`;
/// 5. `bytes=<n>` / `size=<n>` magnitudes → `bytes=<N>` / `size=<N>`
///    (structural counts like `files=2` are plan semantics and stay).
fn normalize(text: &str) -> String {
    let s = replace_parquet_paths(text);
    let s = replace_identifiers(&s);
    let s = replace_temp_paths(&s);
    replace_byte_counts(&s)
}

fn replace_parquet_paths(s: &str) -> String {
    const SUFFIX: &str = ".parquet";
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    let mut idx = 0usize;
    loop {
        let Some(pos) = rest.find(SUFFIX) else {
            out.push_str(rest);
            break;
        };
        // Walk back over path characters to the token start.
        let prefix = &rest[..pos];
        let token_start = prefix
            .char_indices()
            .rev()
            .find(|(_, c)| !is_path_char(*c))
            .map_or(0, |(i, c)| i + c.len_utf8());
        let token_end = pos + SUFFIX.len();
        out.push_str(&rest[..token_start]);
        write!(out, "<SCAN_FILE#{idx}>").expect("writing to a String cannot fail");
        idx += 1;
        rest = &rest[token_end..];
    }
    out
}

fn is_hex(c: char) -> bool {
    c.is_ascii_hexdigit()
}

/// `<pid>_<uuid>` lease namespace, a bare UUID, or a ULID at `i`.
/// Returns the end offset (exclusive) of the match.
fn match_identifier(s: &str, i: usize) -> Option<(&'static str, usize)> {
    let chars: Vec<char> = s[i..].chars().take(56).collect();

    // Lease namespace: digits (1-7) + '_' + uuid.
    let mut j = 0;
    while j < chars.len() && chars[j].is_ascii_digit() && j < 7 {
        j += 1;
    }
    if (1..=7).contains(&j)
        && chars.get(j) == Some(&'_')
        && let Some(uuid_end) = match_uuid(&chars, j + 1)
    {
        return Some(("<LEASE_NS>", i + uuid_end));
    }

    if let Some(end) = match_uuid(&chars, 0) {
        return Some(("<UUID>", i + end));
    }
    if let Some(end) = match_ulid(&chars, 0) {
        return Some(("<ULID>", i + end));
    }
    None
}

/// UUID `8-4-4-4-12` hex at offset `off`; returns the end offset or None.
fn match_uuid(chars: &[char], off: usize) -> Option<usize> {
    let end = off + 36;
    if chars.len() < end {
        return None;
    }
    let groups = [(8, 0usize), (4, 9), (4, 14), (4, 19), (12, 24)];
    for (len, start) in groups {
        for &c in &chars[start..start + len] {
            if !is_hex(c) {
                return None;
            }
        }
    }
    for (idx, expected) in [(8, b'-'), (13, b'-'), (18, b'-'), (23, b'-')] {
        if chars[idx] != char::from(expected) {
            return None;
        }
    }
    // Boundary after: not alphanumeric.
    match chars.get(end) {
        Some(c) if c.is_alphanumeric() => None,
        _ => Some(end),
    }
}

/// Crockford base32 ULID (26 chars, timestamp-leading char `0`-`7`).
fn match_ulid(chars: &[char], off: usize) -> Option<usize> {
    const CROCKFORD: &str = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let end = off + 26;
    if chars.len() < end {
        return None;
    }
    if !CROCKFORD.contains(chars[off]) || chars[off] > '7' {
        return None;
    }
    for &c in &chars[off + 1..end] {
        if !CROCKFORD.contains(c) {
            return None;
        }
    }
    match chars.get(end) {
        Some(c) if c.is_alphanumeric() => None,
        _ => Some(end),
    }
}

fn replace_identifiers(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    let mut offset = 0usize;
    loop {
        // Only identifiers can start at a non-alphanumeric/underscore
        // boundary; scan forward for candidate start positions.
        let Some(found) = find_identifier(rest, offset) else {
            out.push_str(rest);
            break;
        };
        let (start, end, placeholder) = found;
        out.push_str(&rest[..start]);
        out.push_str(placeholder);
        rest = &rest[end..];
        offset = 0;
    }
    out
}

fn find_identifier(s: &str, from: usize) -> Option<(usize, usize, &'static str)> {
    let bytes = s.as_bytes();
    let mut i = from;
    while i < bytes.len() {
        let boundary_before =
            i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
        if boundary_before && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'-') {
            let candidate = &s[i..];
            if let Some((placeholder, end)) = match_identifier(candidate, 0) {
                return Some((i, i + end, placeholder));
            }
        }
        i += 1;
    }
    None
}

/// Remaining tokens carrying a run-specific temp-dir marker.
fn replace_temp_paths(s: &str) -> String {
    const MARKERS: [&str; 3] = [".tmp", "flaredb-scan-leases", "/tmp/"];
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    loop {
        let Some(marker_pos) = MARKERS.iter().filter_map(|m| rest.find(*m)).min() else {
            out.push_str(rest);
            break;
        };
        // Expand to the enclosing token (whitespace and bracket delimiters).
        let pre = &rest[..marker_pos];
        let token_start = pre
            .char_indices()
            .rev()
            .find(|(_, c)| {
                c.is_whitespace() || matches!(c, '[' | ']' | '{' | '}' | '(' | ')' | ',')
            })
            .map_or(0, |(i, c)| i + c.len_utf8());
        let post = &rest[marker_pos..];
        let token_end_rel = post
            .char_indices()
            .find(|(_, c)| {
                c.is_whitespace() || matches!(c, '[' | ']' | '{' | '}' | '(' | ')' | ',')
            })
            .map_or(post.len(), |(i, _)| i);
        out.push_str(&rest[..token_start]);
        out.push_str("<TMP_PATH>");
        rest = &rest[token_start + token_end_rel..];
    }
    out
}

fn replace_byte_counts(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    loop {
        let found = ["bytes=", "size="]
            .iter()
            .filter_map(|k| rest.find(*k).map(|p| (p, k.len())))
            .min_by_key(|(p, _)| *p);
        let Some((pos, key_len)) = found else {
            out.push_str(rest);
            break;
        };
        let digits_start = pos + key_len;
        let digits: String = rest[digits_start..]
            .chars()
            .take_while(char::is_ascii_digit)
            .collect();
        out.push_str(&rest[..digits_start]);
        if !digits.is_empty() {
            out.push_str("<N>");
        }
        rest = &rest[digits_start + digits.len()..];
    }
    out
}

/// Guard for the baseline's core contract: normalisation must erase ONLY
/// run-specific text, never an operator name, ordering, or fetch/segment/
/// aggregate count — a snapshot that lost one of those could not prove a
/// plan change (FLA-194 done-when: "the snapshots must include the
/// star-tree / `SegmentQuery` / `TopK` operators by name").
#[test]
fn normalise_preserves_operators_and_fetch_values() {
    let plan = "CooperativeExec\n\
  SegmentQueryExec: segments=2, group_by=[country], aggregates=1\n\
    SortPreservingMergeExec: [value@1 ASC NULLS LAST], fetch=3\n\
      LeaseExec: files=2\n\
        SortExec: TopK(fetch=3), expr=[value@1 ASC NULLS LAST], preserve_partitioning=[true]\n\
          DataSourceExec: file_groups={2 groups: [[/tmp/x/97468_5dbf094e-7f0f-4168-8b06-7300f22b6691/8048da2928066647bfc3848617cee5074208ae8afcd0ae66eb4c14798805128d.parquet]]}, \
projection=[name, value], file_type=parquet, predicate=DynamicFilter [ empty ], \
sort_order_for_reorder=[value@1 ASC NULLS LAST], dynamic_rg_pruning=eligible, bytes=4096";
    let normalised = normalize(plan);

    // Operators by name, ordering, and every fetch/segment/aggregate count.
    for kept in [
        "CooperativeExec",
        "SegmentQueryExec: segments=2, group_by=[country], aggregates=1",
        "SortPreservingMergeExec: [value@1 ASC NULLS LAST], fetch=3",
        "LeaseExec: files=2",
        "SortExec: TopK(fetch=3)",
        "preserve_partitioning=[true]",
        "projection=[name, value]",
        "predicate=DynamicFilter [ empty ]",
        "sort_order_for_reorder=[value@1 ASC NULLS LAST]",
        "dynamic_rg_pruning=eligible",
    ] {
        assert!(
            normalised.contains(kept),
            "normalisation must keep {kept:?}, got:\n{normalised}"
        );
    }

    // Run-specific text is gone.
    for gone in [
        ".parquet",
        "8048da2928066647bfc3848617cee5074208ae8afcd0ae66eb4c14798805128d",
        "5dbf094e-7f0f-4168-8b06-7300f22b6691",
        "/tmp/x",
        "bytes=4096",
    ] {
        assert!(
            !normalised.contains(gone),
            "normalisation must erase {gone:?}, got:\n{normalised}"
        );
    }
    // The file-group structure stays visible.
    assert!(normalised.contains("<SCAN_FILE#0>"), "got:\n{normalised}");
    assert!(normalised.contains("bytes=<N>"), "got:\n{normalised}");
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
}

/// Production-session variant of [`build_indexed_harness`].
async fn build_indexed_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .star_tree_config(clickstream_star_tree_config())
        .build()
        .await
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

/// Delete the star-tree index files for `table` so every segment scans.
fn delete_star_tree_indexes(h: &OptimizationTestHarness, table: &str) {
    for entry in std::fs::read_dir(h.tmp_dir.path().join("data").join("tables").join(table))
        .expect("read segment dirs")
    {
        let idx = entry
            .expect("dir entry")
            .path()
            .join(rust_olap::star_tree::optimizer::STAR_TREE_INDEX_FILENAME);
        if idx.exists() {
            std::fs::remove_file(idx).expect("remove star-tree index");
        }
    }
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
/// snapshot the executed output text instead — normalised the same way.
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
    insta::assert_snapshot!("topk_explain_order_by_asc_limit", normalize(&explain_text));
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
    let h = OptimizationTestHarness::builder()
        .table("events", EVENTS_CSV)
        .transform_configs(events_transform_configs())
        .star_tree_config(events_star_tree_config())
        .mutable_segment("")
        .build()
        .await;
    snap(
        &h,
        "fla91_pruned_path_with_empty_live_mutable_segment",
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2027-01-01 00:00:00'",
    )
    .await;

    // Mutable segment holds buffered rows ALSO outside the Parquet stats
    // window; it must survive pruning.
    let h = OptimizationTestHarness::builder()
        .table("events", EVENTS_CSV)
        .transform_configs(events_transform_configs())
        .star_tree_config(events_star_tree_config())
        .mutable_segment(MUTABLE_ROWS_JUNE)
        .build()
        .await;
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
    let h = OptimizationTestHarness::builder()
        .table("events", EVENTS_CSV)
        .transform_configs(events_transform_configs())
        .star_tree_config(events_star_tree_config())
        .mutable_segment(MUTABLE_ROWS_JUNE)
        .build()
        .await;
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

    let h = fla189_harness("", false, false).await;
    snap(
        &h,
        "fla189_indexed_sealed_and_empty_hot_count_order_limit",
        FLA189_COUNT_SQL,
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

// ---------------------------------------------------------------------------
// Corpus: FLA-191 legacy native COUNT scan fallback (unmanaged variant)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fla191_genuine_legacy_native_count_scans_plans() {
    let h = OptimizationTestHarness::builder()
        .table("t", FLA191_SEALED)
        .star_tree_config(fla191_config())
        .mutable_segment(FLA191_HOT)
        .build()
        .await;

    // Install the legacy star-tree index on segment 0, exactly like the
    // e2e test: native COUNT over a legacy index must scan, other metrics
    // stay accelerated.
    let id = h.catalog.read().unwrap().get_table("t").unwrap().segments()[0]
        .id
        .clone();
    let path = h
        .tmp_dir
        .path()
        .join("data/tables/t")
        .join(id)
        .join(rust_olap::star_tree::optimizer::STAR_TREE_INDEX_FILENAME);
    std::fs::copy(fla191_fixture("legacy-star-tree.idx"), path).unwrap();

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

// ---------------------------------------------------------------------------
// S3-backed segments (in-memory object store — FLA-194 design line)
// ---------------------------------------------------------------------------

/// Schema of the S3 fixture table: same shape as the events corpus (a
/// dimension column plus a metric column).
fn s3_events_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("event_id", DataType::Int64, false),
        Field::new("country", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
    ]))
}

/// One deterministic batch — the same generator as `tests/s3_inmemory_e2e.rs`
/// (`event_id` in `[0, rows)`, country cycling four values, `amount = id %
/// 50`), so the S3 plans run over data with known selectivity.
fn s3_events_batch(rows: i64) -> RecordBatch {
    let ids: Vec<i64> = (0..rows).collect();
    let countries: Vec<&str> = ids
        .iter()
        .enumerate()
        .map(|(i, _)| ["US", "DE", "JP", "BR"][i % 4])
        .collect();
    let amounts: Vec<i64> = ids.iter().map(|id| id % 50).collect();
    RecordBatch::try_new(
        s3_events_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(countries)),
            Arc::new(Int64Array::from(amounts)),
        ],
    )
    .expect("build S3 events batch")
}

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
async fn s3_harness() -> OptimizationTestHarness {
    build_s3_plan_harness(
        "fla194-plan-baseline",
        "s3_events",
        s3_events_schema(),
        vec![s3_events_batch(2_000)],
        Some(s3_events_star_tree_config()),
    )
    .await
}

/// Star-tree aggregates over S3-backed segments: COUNT(*) and SUM must both
/// plan through the star-tree index (`SegmentQuery` path) with their data read
/// from the in-memory S3 store.
#[tokio::test]
async fn s3_star_tree_aggregates_use_index() {
    let h = s3_harness().await;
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
    let h = s3_harness().await;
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
