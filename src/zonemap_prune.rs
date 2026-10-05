// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Zone-map top-N segment pruning.
//!
//! For an `ORDER BY <col> LIMIT n` query with no row-reducing predicate, a
//! whole segment can be proven irrelevant *without reading any of its data*:
//! if there are already at least `n` rows that rank strictly above every row
//! the segment could contain, the segment cannot contribute to the top-`n` and
//! is dropped from the scan entirely.
//!
//! This is the general, sound version of segment boundary-skip (Pinot's
//! `MinMaxValueBasedSelectionOrderByCombineOperator`). Unlike the reverted
//! FLA-134 attempt it does **not** serialize execution — it is pure plan-time
//! *file pruning* (the same class as stats/bloom pruning), after which
//! `DataFusion`'s normal parallel merge runs over the small surviving set.
//!
//! # Soundness
//!
//! The count-based guarantee only holds under all of these preconditions
//! (checked by the caller / [`zone_map_topk_survivors`]; any violation ⇒ every
//! segment is kept, i.e. no pruning):
//!
//! * **No row-reducing predicate.** With a `WHERE` clause a segment's stored
//!   row count is only an upper bound on surviving rows, so "all `r_j` rows of
//!   segment `j` exceed `max_i`" no longer implies `r_j` *matching* rows exist.
//! * **Proven no NULLs on the sort column** (`null_count == Some(0)` for every
//!   segment). NULL ordering (`NULLS FIRST`/`LAST`) interacts with min/max
//!   stats — which exclude NULLs — in ways that make the simple count unsound;
//!   we sidestep it by only pruning when the column is provably NULL-free.
//! * **Comparable stats.** Every segment's min/max for the column is the same
//!   [`ColumnStatValue`] variant and totally ordered (no `f64` NaN).
//!
//! Given those, for `ORDER BY col DESC LIMIT n` a segment `S` is dropped iff
//!
//! ```text
//! Σ { valid_count_j : min_j > max_S }  ≥  n
//! ```
//!
//! i.e. the rows contributed by segments whose entire range sits strictly
//! above `max_S` already fill the limit. `ASC` is symmetric with `max_j <
//! min_S`. The comparison is **strict**: a tie at the boundary (`min_j ==
//! max_S`) is not counted, so a segment is only dropped when it is provably
//! displaced. Surviving segments are still sorted over their real data by the
//! unchanged `SortExec`, so boundary ties only cost a little pruning, never
//! correctness.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::RwLock;

use crate::segment_indexes::{ColumnStatValue, ColumnStats};

// ─── Shared zone-map registry ──────────────────────────────────────────────
//
// The pruning algorithm below is pure. To apply it at plan time the physical
// optimizer rule ([`crate::zonemap_topk::ZoneMapTopKPrune`]) needs each
// segment's per-column min/max plus its valid row count, keyed by the segment's
// object-store path (the same string that appears on the plan's
// `PartitionedFile`s). That mapping is the [`ZoneMapRegistry`]: a process-wide,
// path-keyed cache populated lazily by [`crate::table_provider::SegmentTable`]'s
// scan path (footer reads, cached) and read by the rule. It is metadata only —
// nothing here is load-bearing for correctness; a missing entry simply keeps the
// segment (see the "partial coverage is sound" note on [`ZoneMapRegistry::get`]).

/// One segment's plan-time facts for top-N pruning: its valid row count and the
/// per-column min/max/null-count needed to build a [`SegmentRange`].
#[derive(Debug, Clone)]
pub struct SegmentZoneMap {
    /// Valid (live) row count — equals the physical count for append-only
    /// segments; for upsert segments it is the post-dedup count.
    pub valid_count: u64,
    /// Per-column statistics, keyed by column name (a clone of the segment's
    /// resolved footer/local stats).
    pub columns: HashMap<String, ColumnStats>,
}

impl SegmentZoneMap {
    /// Build the [`SegmentRange`] for `column`, or `None` if this segment has no
    /// stats for that column (⇒ the caller keeps the segment).
    #[must_use]
    pub fn range_for(&self, column: &str) -> Option<SegmentRange> {
        let cs = self.columns.get(column)?;
        Some(SegmentRange {
            min: cs.min.clone(),
            max: cs.max.clone(),
            valid_count: self.valid_count,
            null_count: cs.null_count,
        })
    }
}

/// Process-wide, path-keyed cache of [`SegmentZoneMap`]s shared between the scan
/// path (writer) and the [`crate::zonemap_topk::ZoneMapTopKPrune`] rule (reader).
///
/// Keyed by the object-store path string (see
/// [`crate::table_provider::zone_map_registry_key`]) so an entry survives the
/// per-query rebuild of `ParquetSegment` instances.
#[derive(Debug, Default)]
pub struct ZoneMapRegistry {
    inner: RwLock<HashMap<String, SegmentZoneMap>>,
}

impl ZoneMapRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(HashMap::new()),
        }
    }

    /// Whether a zone map is already cached for `key` (used to skip redundant
    /// footer reads on the scan path). A poisoned lock reports `false`, which is
    /// safe: the caller re-derives and re-inserts.
    #[must_use]
    pub fn contains(&self, key: &str) -> bool {
        self.inner.read().is_ok_and(|m| m.contains_key(key))
    }

    /// Cache `zone_map` under `key`. A poisoned lock drops the write — the entry
    /// stays absent, which only forgoes pruning for that segment (still sound).
    pub fn insert(&self, key: String, zone_map: SegmentZoneMap) {
        if let Ok(mut m) = self.inner.write() {
            m.insert(key, zone_map);
        }
    }

    /// Fetch the cached zone map for `key`, if any.
    ///
    /// Partial coverage is sound: the rule treats a missing entry as an
    /// always-kept segment that contributes zero displacing rows, so an
    /// incompletely-warmed registry only prunes *less*, never wrongly.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<SegmentZoneMap> {
        self.inner.read().ok().and_then(|m| m.get(key).cloned())
    }
}

/// The per-segment facts the top-N prune needs for one column: the value range
/// and the number of rows the segment will actually return.
#[derive(Debug, Clone)]
pub struct SegmentRange {
    /// Minimum value of the sort column in this segment (NULLs excluded).
    pub min: ColumnStatValue,
    /// Maximum value of the sort column in this segment (NULLs excluded).
    pub max: ColumnStatValue,
    /// Rows this segment contributes to a bare scan — the *valid* count
    /// (upsert-invalidated rows already removed), which equals the physical
    /// row count for append-only segments.
    pub valid_count: u64,
    /// Proven NULL count of the sort column, if known. Pruning requires
    /// `Some(0)`; anything else disables it (see module docs).
    pub null_count: Option<u64>,
}

/// Total order over two stat values, or `None` if they are not comparable
/// (different variants, or `f64` NaN).
fn total_cmp(a: &ColumnStatValue, b: &ColumnStatValue) -> Option<Ordering> {
    a.partial_cmp(b)
}

/// Extracts the `min` or `max` bound from a segment range; used to pick which
/// bound orders/thresholds segments depending on sort direction.
type BoundFn = fn(&SegmentRange) -> &ColumnStatValue;

/// Returns the indices of the segments to **keep** for an
/// `ORDER BY <col> <dir> LIMIT <fetch>` query.
///
/// Sound by construction: a segment index is omitted from the result only when
/// the count-based guarantee proves it cannot contribute a top-`fetch` row. If
/// any soundness precondition is violated (NULLs, incomparable stats, or
/// `fetch == 0`) every index is returned — the query then runs exactly as it
/// would without this optimization.
#[must_use]
pub fn zone_map_topk_survivors(
    ranges: &[SegmentRange],
    descending: bool,
    fetch: usize,
) -> Vec<usize> {
    let all_kept = || (0..ranges.len()).collect::<Vec<_>>();

    // fetch == 0 is a degenerate LIMIT 0 — leave it to DataFusion.
    if fetch == 0 || ranges.len() <= 1 {
        return all_kept();
    }

    // Soundness gate: the sort column must be proven NULL-free in every
    // segment, and all bounds must be mutually comparable.
    if ranges.iter().any(|r| r.null_count != Some(0)) {
        return all_kept();
    }
    for r in ranges {
        if total_cmp(&r.min, &r.max).is_none() {
            return all_kept();
        }
    }

    let fetch = fetch as u64;

    // For DESC we count rows whose whole range sits ABOVE a candidate's max
    // (`min_j > max_i`); for ASC, BELOW its min (`max_j < min_i`). Both reduce
    // to: sort segments by the relevant bound in the "best-first" direction,
    // prefix-sum their valid_count, then for each candidate binary-search how
    // many segments are strictly beyond its boundary value.
    //
    // `bound(r)` is the value used to order/threshold; `boundary(r)` is the
    // candidate's own value that others must strictly beat.
    let (order_desc, bound, boundary): (bool, BoundFn, BoundFn) = if descending {
        // order segments by min DESC; a candidate is displaced by segments with
        // min_j > max_candidate.
        (true, |r| &r.min, |r| &r.max)
    } else {
        // order segments by max ASC; a candidate is displaced by segments with
        // max_j < min_candidate.
        (false, |r| &r.max, |r| &r.min)
    };

    // Indices sorted best-first by `bound`. Any incomparable pair here would be
    // a NaN we already rejected, so `total_cmp` yields Some for every pair.
    let mut order: Vec<usize> = (0..ranges.len()).collect();
    order.sort_by(|&a, &b| {
        let (x, y) = (bound(&ranges[a]), bound(&ranges[b]));
        // best-first: DESC ⇒ larger bound first; ASC ⇒ smaller bound first.
        let ord = total_cmp(x, y).unwrap_or(Ordering::Equal);
        if order_desc { ord.reverse() } else { ord }
    });

    // bounds_sorted[k] and prefix[k+1] describe the first k+1 best segments.
    let bounds_sorted: Vec<&ColumnStatValue> =
        order.iter().map(|&idx| bound(&ranges[idx])).collect();
    let mut prefix: Vec<u64> = Vec::with_capacity(order.len() + 1);
    prefix.push(0);
    for &idx in &order {
        let last = *prefix.last().expect("prefix seeded with 0");
        prefix.push(last.saturating_add(ranges[idx].valid_count));
    }

    let mut keep = Vec::with_capacity(ranges.len());
    for (i, r) in ranges.iter().enumerate() {
        let threshold = boundary(r);
        // Count segments strictly beyond `threshold`. bounds_sorted is ordered
        // best-first, so "strictly beyond" is a leading run ⇒ partition_point.
        let beyond = bounds_sorted.partition_point(|&b| {
            let ord = total_cmp(b, threshold).unwrap_or(Ordering::Equal);
            if order_desc {
                ord == Ordering::Greater // min_j > max_i
            } else {
                ord == Ordering::Less // max_j < min_i
            }
        });
        let guaranteed_above = prefix[beyond];
        if guaranteed_above < fetch {
            keep.push(i);
        }
    }

    // A safety net: never return an empty scan — if the math somehow pruned
    // everything (it cannot for fetch ≥ 1, since the best segment is never
    // displaced), fall back to keeping all.
    if keep.is_empty() { all_kept() } else { keep }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seg(min: i64, max: i64, count: u64) -> SegmentRange {
        SegmentRange {
            min: ColumnStatValue::Int64(min),
            max: ColumnStatValue::Int64(max),
            valid_count: count,
            null_count: Some(0),
        }
    }

    /// Sort survivor indices for order-insensitive comparison.
    fn sorted(mut v: Vec<usize>) -> Vec<usize> {
        v.sort_unstable();
        v
    }

    #[test]
    fn desc_disjoint_ranges_prune_all_but_newest() {
        // Four time-disjoint segments, each 1000 rows. ORDER BY t DESC LIMIT 100.
        // The newest segment [3000,3999] alone has 1000 ≥ 100 rows above every
        // older segment's max ⇒ only it survives.
        let ranges = vec![
            seg(0, 999, 1000),
            seg(1000, 1999, 1000),
            seg(2000, 2999, 1000),
            seg(3000, 3999, 1000),
        ];
        assert_eq!(sorted(zone_map_topk_survivors(&ranges, true, 100)), vec![3]);
    }

    #[test]
    fn asc_disjoint_ranges_prune_all_but_oldest() {
        let ranges = vec![
            seg(0, 999, 1000),
            seg(1000, 1999, 1000),
            seg(2000, 2999, 1000),
            seg(3000, 3999, 1000),
        ];
        // ORDER BY t ASC LIMIT 100 ⇒ only the oldest segment [0,999] survives.
        assert_eq!(
            sorted(zone_map_topk_survivors(&ranges, false, 100)),
            vec![0]
        );
    }

    #[test]
    fn desc_limit_spans_two_segments() {
        // LIMIT 1500: newest segment has only 1000 rows, so the second-newest is
        // still needed; the two oldest are displaced by the 2000 rows above them.
        let ranges = vec![
            seg(0, 999, 1000),
            seg(1000, 1999, 1000),
            seg(2000, 2999, 1000),
            seg(3000, 3999, 1000),
        ];
        assert_eq!(
            sorted(zone_map_topk_survivors(&ranges, true, 1500)),
            vec![2, 3]
        );
    }

    #[test]
    fn desc_overlapping_ranges_keep_all() {
        // All ranges overlap the newest max, so none is provably displaced.
        let ranges = vec![
            seg(0, 3999, 1000),
            seg(100, 3999, 1000),
            seg(200, 3999, 1000),
        ];
        assert_eq!(
            sorted(zone_map_topk_survivors(&ranges, true, 100)),
            vec![0, 1, 2]
        );
    }

    #[test]
    fn desc_boundary_tie_is_not_pruned() {
        // Segment B's min (1000) equals segment A's max (1000): the comparison
        // is strict, so B does NOT count as "above" A ⇒ A is kept.
        let ranges = vec![
            seg(500, 1000, 50),    // A: max == B.min
            seg(1000, 2000, 1000), // B
        ];
        // fetch=100: B contributes 1000 rows with min 1000, which is NOT > A.max
        // (1000), so A is not displaced ⇒ both kept.
        assert_eq!(
            sorted(zone_map_topk_survivors(&ranges, true, 100)),
            vec![0, 1]
        );
    }

    #[test]
    fn desc_fetch_exceeds_total_keeps_all() {
        let ranges = vec![seg(0, 999, 1000), seg(1000, 1999, 1000)];
        // LIMIT 5000 > 2000 total rows ⇒ every segment needed.
        assert_eq!(
            sorted(zone_map_topk_survivors(&ranges, true, 5000)),
            vec![0, 1]
        );
    }

    #[test]
    fn nulls_present_disables_pruning() {
        let mut ranges = vec![seg(0, 999, 1000), seg(3000, 3999, 1000)];
        ranges[0].null_count = Some(3); // unknown-safe: any NULLs ⇒ no prune
        assert_eq!(
            sorted(zone_map_topk_survivors(&ranges, true, 100)),
            vec![0, 1]
        );
    }

    #[test]
    fn unknown_null_count_disables_pruning() {
        let mut ranges = vec![seg(0, 999, 1000), seg(3000, 3999, 1000)];
        ranges[0].null_count = None;
        assert_eq!(
            sorted(zone_map_topk_survivors(&ranges, true, 100)),
            vec![0, 1]
        );
    }

    #[test]
    fn incomparable_variants_disable_pruning() {
        let ranges = vec![
            SegmentRange {
                min: ColumnStatValue::Int64(0),
                max: ColumnStatValue::Int64(999),
                valid_count: 1000,
                null_count: Some(0),
            },
            SegmentRange {
                min: ColumnStatValue::Double(3000.0),
                max: ColumnStatValue::Double(3999.0),
                valid_count: 1000,
                null_count: Some(0),
            },
        ];
        assert_eq!(
            sorted(zone_map_topk_survivors(&ranges, true, 100)),
            vec![0, 1]
        );
    }

    #[test]
    fn zero_fetch_keeps_all() {
        let ranges = vec![seg(0, 999, 1000), seg(3000, 3999, 1000)];
        assert_eq!(
            sorted(zone_map_topk_survivors(&ranges, true, 0)),
            vec![0, 1]
        );
    }

    #[test]
    fn single_segment_kept() {
        let ranges = vec![seg(0, 999, 1000)];
        assert_eq!(zone_map_topk_survivors(&ranges, true, 100), vec![0]);
    }

    #[test]
    fn small_newest_segment_not_self_displaced() {
        // The newest segment has fewer than `fetch` rows; it must never prune
        // itself, and older segments fill the rest.
        let ranges = vec![
            seg(0, 999, 1000),
            seg(1000, 1999, 1000),
            seg(3000, 3050, 10), // newest, only 10 rows
        ];
        // LIMIT 100: newest (10 rows) + second [1000,1999] (1000 rows above the
        // oldest) survive; only the oldest is displaced (1010 rows above it).
        assert_eq!(
            sorted(zone_map_topk_survivors(&ranges, true, 100)),
            vec![1, 2]
        );
    }

    #[test]
    fn desc_bytes_ranges_prune() {
        // String/Bytes sort columns are supported too.
        let mk = |lo: &str, hi: &str, c: u64| SegmentRange {
            min: ColumnStatValue::Bytes(lo.as_bytes().to_vec()),
            max: ColumnStatValue::Bytes(hi.as_bytes().to_vec()),
            valid_count: c,
            null_count: Some(0),
        };
        let ranges = vec![mk("a", "f", 500), mk("m", "z", 500)];
        // DESC LIMIT 100: [m,z] has 500 rows all above "f" ⇒ [a,f] pruned.
        assert_eq!(zone_map_topk_survivors(&ranges, true, 100), vec![1]);
    }
}
