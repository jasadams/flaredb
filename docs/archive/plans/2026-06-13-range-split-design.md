# FLA-101: Predicate Range Splitting for Misaligned Timestamp Bounds — Design

**Date:** 2026-06-13
**Status:** Design only — no code changes
**Author:** Claude (design agent), for Jason

## Problem statement

Q22 (`SELECT event_date, DISTINCTCOUNTHLL(canonical_id) FROM events WHERE event_time >= '<mid-day T, 7 days ago>' GROUP BY event_date ORDER BY event_date LIMIT 7`, benchmarks/query_benchmark.sh:41,280) runs at 145–233 ms (measured today) vs Pinot's 15–17 ms because the misaligned `event_time` bound keeps the raw predicate (FLA-93, commit 9bc337f), and a raw range predicate on a non-dimension column disqualifies **every** segment from the star-tree:

- `ParquetSegment::can_use_star_tree` requires all range-predicate columns to be star-tree dimensions (src/parquet_segment.rs:966–984, specifically `all_range_predicates_covered` at :988–998). `event_time` is not a dimension (deploy/config/events.json:34), so every segment routes to `query_via_scan` and the path is `FULL_SCAN` (src/query_exec.rs:797–803).
- The optimizer's `RangeTranslation::KeepRaw` branch (src/star_tree/optimizer.rs:504–518, :541–552) is deliberate: a truncated bound is only an exact substitute when the literal is granule-aligned and inclusivity matches the truncation direction (src/star_tree/optimizer.rs:621–634; src/ingestion/transform.rs:507–539). Real dashboards never issue midnight-aligned timestamps, so the whole "last N days" query class pays full scan.

This doc designs the fix, evaluates day-split vs hour-split vs do-nothing, and — based on profiling done for this doc — adds a fourth option that is simpler and is empirically what Pinot itself does for this query.

---

## 0. Key empirical findings (gathered for this design)

System load during measurement: load avg 2.45, 85% CPU idle (acceptable for comparative numbers).

### Misaligned vs aligned, FlareDB (localhost:28099)

```
event_time >= '2026-06-05 13:30:00'  → path=FULL_SCAN, 0/5 indexed, 145 ms / 233 ms
event_date >= '2026-06-05'           → path=PARTIAL,   4/5 indexed,  53–66 ms
```

### Pinot (localhost:18099), exact benchmark Q22 shape (`event_time >= '2026-06-05 14:21:55.000'`)

```
timeUsedMs: 15–17
numDocsScanned: 161,606            (window contains 1,875,174 rows — verified via FlareDB COUNT(*))
numEntriesScannedInFilter: 0       (sorted-column index resolves the range, zero per-row filter work)
numSegmentsQueried: 29, processed: 3, prunedByValue: 25
numConsumingSegmentsQueried: 1, processed: 0  (consuming segment pruned on this frozen dataset)
```

Pinot does **not** brute-force the 1.88 M in-window rows. It value-prunes 25/29 segments, and of the 3 segments it processes it only *scans* 161 K docs — the boundary region — because for segments whose entire time range satisfies `event_time >= T`, the predicate is vacuous and Pinot serves them from pre-aggregation. **Misaligned bounds do not defeat Pinot's index; they only cost it a boundary-segment scan.** That is the capability to replicate.

(Control: a Pinot variant grouping by `ToDateTime(event_time, ...)` instead of the derived `event_date` column scanned 1.55 M docs and took 217–228 ms — Pinot collapses the same way we do when its derived-column path is defeated. The 18 ms number is not magic scan throughput; it is predicate work avoidance.)

---

## 1. Where it lives: optimizer rewrite vs SegmentQueryExec-level

### Recommendation: segment level (inside `SegmentQueryExec` / `ParquetSegment`), not an optimizer plan rewrite

Reasons, in order of force:

1. **HLL partials only exist inside the exec.** `SegmentQueryExec::execute` merges per-segment batches via `reaggregate` while HLL metrics are still serialized `Binary` sketches (src/query_exec.rs:784–788; src/segment_query.rs:899–906, :724–731), and only then converts sketches to `Int64` cardinalities in `finalize_hll_columns` (src/query_exec.rs:790–793; src/segment_query.rs:444–496). An optimizer-level rewrite that emitted *two* `SegmentQueryNode`s (head + body) under a Union would merge **finalized cardinalities, which are not additive** — distinct users active in both the head and body windows would be double-counted. Making that correct would require a new "partial output mode" for the exec plus a new sketch-aware merge operator above it: strictly more machinery and blast radius.
2. **The cross-path merge infrastructure already exists at the exec level.** The exec already mixes star-tree batches and scan batches for the *same* request — schema normalization (src/query_exec.rs:750–782), per-group merge with HLL union (src/segment_query.rs:798–860, :695–742), single finalization. A split just feeds more partial batches into the same funnel.
3. **The decision needs per-segment information the optimizer doesn't have.** Segments are resolved at physical-planning time (`plan_extension`, src/query_exec.rs:1198–1249); per-segment column stats live in segment indexes (src/segment_indexes.rs:71–76), not in the logical plan. The optimizer cannot know which segments are fully inside the window.
4. **FLA-93 semantics stay intact.** The optimizer continues to emit the raw predicate as the single row-filter source of truth (`KeepRaw`, src/star_tree/optimizer.rs:504–518). Verified: with `KeepRaw` the plan still becomes a `SegmentQueryNode` carrying the raw `event_time` range predicate (classify at src/star_tree/optimizer.rs:861–870 returns `Some`; only `NoTransform` bails at :519–528) — observed live as `path=FULL_SCAN, segments_total=5`. So the raw predicate already arrives at every segment; no optimizer change is needed for the recommended design. Segments locally prove they may substitute or drop it.

The one thing the optimizer *would* own is granule arithmetic (`ceil_to_day/hour`), since transforms live there (src/star_tree/optimizer.rs:582–659; src/ingestion/transform.rs:460–539). That is only needed for alternatives (ii)/(iii) below; if one of those is chosen, compute the split bounds in the optimizer (a new `RangeTranslation::Split` carrying head+body `RangePredicate`s in the `AggregationRequest`) but **execute** the split in the exec.

## 2. Correctness analysis

### 2.1 Boundary double-count / gap risk

`event_time` is `Timestamp(Millisecond, None)` (deploy/config/events.json:7). The optimizer normalizes timestamp literals to epoch-millisecond strings, and `typed_bound_lit` converts them back to typed scalars on every scan path (src/segment_query.rs:62–69, :98–144) — all arithmetic is exact integer ms, no float, no timezone (tz = None end to end; ingest derives `event_date`/`event_hour` from the same naive datetime, src/ingestion/transform.rs:805–825, with formats `%Y-%m-%d` / `%Y-%m-%d %H` identical to the query-side translation at :573, :591).

For a granule split of `event_time >= T` with `C = ceil_to_granule(T)`:

- head = `T <= event_time < C` (upper bound **exclusive**)
- body = `dim >= trunc(C)` ≡ `event_time >= C` exactly, because `C` is granule-aligned by construction and `>=`+aligned+inclusive is the proven-exact translation case (src/star_tree/optimizer.rs:624–627; src/ingestion/transform.rs:507–519)

Every row satisfies exactly one of `[T, C)` and `[C, ∞)`: a row at exactly `C` goes to body only; at `C − 1 ms` to head only; at exactly `T` to head only. No gap, no overlap. For exclusive `> T`: head = `(T, C)`. If `T` is already aligned: inclusive `>=` needs no split (existing `Translated` path); exclusive `> T` sets `C = T + granule` with head `(T, C)` (the within-granule rows above `T` cannot be expressed at dim granularity — this also fixes the currently-unserved "aligned exclusive lower" case, src/star_tree/optimizer.rs:3027–3039).

For the recommended segment-level elision (alternative iv, §6) the risk surface is different and smaller: nothing is rewritten; a bound is **dropped for one segment** only when that segment's stats prove every row satisfies it (`>=L` vacuous iff `seg.min >= L`; `>L` iff `seg.min > L`; `<=U` iff `seg.max <= U`; `<U` iff `seg.max < U`). Rows are partitioned by segment membership, so cross-segment double counting is structurally impossible; the only risk is the inclusivity off-by-one in the vacuity comparison, which gets dedicated boundary tests (§5). Stats and predicate bounds are both epoch-ms normalized and compared as typed values today (src/segment_indexes.rs:86–91, :35–59); unparseable mismatches already warn loudly and decline to act (:101–110, :132–140) — elision must inherit exactly that posture: parse failure ⇒ no elision ⇒ raw scan (status quo).

### 2.2 GROUP BY event_date interaction — per-group merge across paths

With a **day** split, the boundary day's group receives rows *only* from the raw-scan head (body starts at the next midnight). With an **hour** split or **segment elision**, the boundary day's group receives partial results from *both* paths. Both situations are already handled by the exec's merge: `reaggregate_grouped` keys rows by stringified GROUP BY values across all batches (src/segment_query.rs:798–860) and merges metrics per key — `Sum`/`Count` add, `Min`/`Max` extremize (src/segment_query.rs:913–936), HLL sketches union (src/segment_query.rs:724–731, :899–906). This is the identical code path that today merges a star-tree batch from segment A with a scan batch from mutable segment B for the same `event_date` key — observed live in the PARTIAL profile (§8: 4 star-tree batches + 1 mutable scan batch → 7 output groups, reagg_us≈40). Group-key stringification is consistent because both paths emit the dimension's string form (star-tree dims are Utf8; scan path groups by the derived `event_date` column; Utf8View differences are normalized at src/query_exec.rs:750–782).

One subtlety: group-by columns must exist on both paths. They do — `event_date`/`event_hour` are materialized columns in the Parquet (ingest-time transforms, src/ingestion/transform.rs:805–825), not query-time expressions, so scan batches can group by them directly (`query_via_scan_async` applies `group_by` against the registered Parquet schema, src/parquet_segment.rs:415–632).

### 2.3 HLL merge across paths

Confirmed mergeable. All three sketch producers use the same precision and the same hashing:

- Star-tree build time: `HyperLogLog::new(hll::DEFAULT_LOG2M)` with `insert_value(value_at_as_string(...))` (src/star_tree/aggregate.rs:102–104, :139–146)
- Scan path (immutable + mutable): `compute_hll_sketches_for_scan` uses `DEFAULT_LOG2M` and `insert_value` (src/segment_query.rs:543–548, :584)
- `DEFAULT_LOG2M = 8` (src/hll.rs:23); `merge` is register-wise max and hard-errors on log2m mismatch (src/hll.rs:90–111)

Where merging happens today: (a) within a star-tree query, sketches from multiple matching nodes merge in the accumulator (src/star_tree/query.rs:1253–1260); (b) across segments/paths, in `reaggregate` via `merge_hll_sketches` on `Binary` columns (src/segment_query.rs:899–906, :724–731); (c) final sketch→count conversion happens once, in `finalize_hll_columns` (src/segment_query.rs:444–496) called at src/query_exec.rs:790–793. A split adds zero new merge code. Note HLL union is idempotent, so even a (bugged) overlapping split would not inflate DISTINCTCOUNTHLL — but it *would* inflate COUNT/SUM, which is why the disjointness argument in §2.1 and the COUNT-exactness tests in §5 carry the correctness burden.

### 2.4 Which aggregations are mergeable

`AggFunction` is exactly `{Sum, Count, Min, Max, DistinctCountHll}` (src/segment_query.rs:23–29). All five merge correctly over disjoint row partitions, and `reaggregate` already implements all five merges (src/segment_query.rs:877–936). **AVG does not exist at this layer**: `map_agg_function` maps only sum/count/min/max/distinctcounthll (src/star_tree/optimizer.rs:33–41), and any unmapped aggregate aborts the rewrite entirely (`extract_agg_info` returns `None` → `agg_funcs.len() != aggr_expr.len()` → `Ok(None)`, src/star_tree/optimizer.rs:60–94, :791–800), so AVG queries bypass to the DataFusion scan path today and are untouched by this design. No sum+count decomposition is needed in v1; if AVG is ever added to the rewrite, it must be added as decomposed sum+count *everywhere* (star-tree metrics included), which is an independent ticket. Therefore: supported under the split = everything `SegmentQueryNode` can carry; fallback-to-scan list = empty (queries that can't be carried never reach the split).

### 2.5 Upsert / validity-bitmap segments

`can_use_star_tree` gates on `has_invalidated_rows()` **first** (src/parquet_segment.rs:966–969; :228) — segments with dead rows never take the star-tree regardless of predicates, and their scan path applies the validity bitmap before aggregation (src/parquet_segment.rs:412–413, :466–473) including HLL inputs (:552–568). Under any of the split designs this per-segment fallback holds unchanged, because the split decision is made per segment *after* (or inside) `can_use_star_tree`: a fully-in-window upsert segment with dead rows simply scans with whatever predicate it is handed — and for scan paths, raw predicate vs (head ∪ body) vs elided-but-bitmap-filtered are row-set-identical. Design rule to enforce in review: **elision/splitting must modify the request, never the gates** — the `has_invalidated_rows` check stays ahead of any simplified-request evaluation. One non-obvious soundness point for elision: upsert stats min/max include dead rows, which can only *widen* [min, max], making vacuity *harder* to prove — conservative in the safe direction.

### 2.6 Mutable segment rows

Mutable segments are injected into the same `SegmentQueryExec` fan-out at physical planning (src/query_exec.rs:1231–1240), `MutableSegment::can_use_index` returns `false` unconditionally (src/ingestion/mutable_segment.rs:1256; test `can_use_index_always_returns_false` :2435–2469), so they always scan with the full raw predicate and merge through `reaggregate` like any other batch — observed live (the `mutable_segment query timing` lines in §8 are exactly this path). The `MutableTableProvider` UnionExec path (src/ingestion/mutable_table_provider.rs:199, :284–291) is only the DataFusion-bypass route and is unaffected. No change needed; covered.

## 3. Predicate shapes

**v1 scope under the recommended design (segment elision): all shapes at once, for free.** Elision evaluates each bound of each raw range predicate independently against segment stats and only acts when *every* bound of *every* non-dimension range predicate is vacuous for that segment. `>=`, `>`, `<=`, `<`, and BETWEEN (= lower+upper, merged into one `RangePredicate` by `merge_range_predicate`, src/star_tree/optimizer.rs:415–455) need no per-shape code: a BETWEEN over a multi-segment window elides to match-all on interior segments and leaves the two boundary segments scanning. This shape-agnosticism is a major advantage over granule splitting.

If a granule split (ii)/(iii) is built instead, v1 should be **lower-bound-only** (`>=`, `>`): head+body as in §2.1. Deferred to v2: upper bounds (`<=`, `<` → body+tail, symmetric: body = `dim < trunc(U)`, tail = `[floor(U), U]` raw), and both-bounds-misaligned (head+body+tail). These are mechanical extensions but triple the boundary-test matrix; the dashboard query class that motivates this ticket is lower-bound-only (benchmarks/query_benchmark.sh:280–288 — every TS/breakdown query is `>= $T7D`).

Out of scope for all variants: equality and exclusion predicates on non-dimension columns (no transform path exists; rewrite already bails — src/star_tree/optimizer.rs:852–859), and `ToEpochSeconds/Millis`-derived dims (range-translatable, src/ingestion/transform.rs:119–126, but not present in any deployed config; elision covers them anyway since it never touches transforms).

## 4. Expected wins

Measured baseline (§8): the aligned path is 53–66 ms and its wall clock is ~100% the **mutable segment** scan (`fanout_wall_us` ≈ mutable `total_us`; the four star-tree segments cost 63–217 µs each, reagg ≈ 40 µs). The misaligned path is 145–233 ms because 4×~470 K-row immutable segments scan concurrently and CPU contention also inflates the mutable HLL build from ~45 ms to 89–100 ms.

Measured scan-path HLL throughput: 213,793 rows → `hll_us` 41,709–50,662 ≈ **4.3–5.1 M rows/s** (per-row String materialization + HashMap group keys, src/segment_query.rs:522–552), plus ~5–8 ms fixed per-segment scan overhead (`exec_us`≈4.6 ms, snapshot/clone ≈6 ms on the mutable path).

Per-day volume in this dataset: 250–400 K rows/day (measured per-day COUNT(*): 06-07 = 395,435 … 06-10 = 300,919); window `>= T7D` = 1,875,174 rows; mutable segment = 213,793 rows; immutable segments ≈ 500 K rows (offset-spaced 500 K, 4 in window).

Estimated head/boundary cost by alternative (head runs in the same rayon fan-out, parallel with the mutable scan — src/query_exec.rs:650–675):

| Alternative | Boundary work | Est. cost | Misaligned Q22 total ≈ max(boundary, mutable 53–65 ms) |
|---|---|---|---|
| (i) do nothing | 4 full segments + mutable, contended | — | 145–233 ms (today) |
| (iii) day split | ≤1 day ≈ 300–400 K rows in 1–2 segments | ~70–90 ms (1 seg) / ~40–50 ms (2 segs parallel) | **~65–90 ms** |
| (ii) hour split | ≤1 hour ≈ 12–17 K rows | ~3–4 ms HLL + ~6 ms overhead ≈ ~10 ms | **~55–70 ms** |
| (iv) segment elision | in-window rows of 1 boundary segment, ≤500 K, here ~160–350 K | ~35–80 ms | **~55–80 ms** |

Honest bottom line: **every variant converges to aligned-path parity (~55–70 ms), a 2.5–3.5× win, and none reaches Pinot's 16 ms**, because the binding constraint after the fix is the mutable segment's 213 K-row HLL build (§8) — and at steady state the mutable segment always holds the most recent rows, which every "last N days" window includes. (On this frozen dataset Pinot's consuming segment was pruned outright — `numConsumingSegmentsProcessed: 0` — so Pinot pays $0 where we pay ~50 ms.) Closing the (b) gap requires a companion ticket on scan-path HLL throughput (Pinot's boundary scan ran ≥10 M docs/s end-to-end vs our ~4.7 M rows/s in the sketch loop alone; eliminating the per-row `String` allocation in `value_at_as_string` (src/hll.rs:201) and the `HashMap<Vec<String>,_>` group keys (src/segment_query.rs:519–544) is the obvious first lever). After that fix, the boundary-work differences between (ii) and (iv) start to matter; before it, they are invisible.

Production-scale note (per CLAUDE.md): boundary work under (iv) scales with *segment size*; under (ii) with *granule size* (~rows/hour). Both are O(1) in dataset size for time-partitioned ingest. (iii) scales with rows/day — 24× worse than (ii) but still bounded.

## 5. Test plan

All index-behavior tests assert the **query path**, not just results (per CLAUDE.md and the FLA-2 post-mortem). The harness already supports this: `extract_query_path` walks the physical plan and counts indexed vs scan segments via `can_use_index` (src/query_path.rs:57–121; src/query_exec.rs:449–456), and `tests/query_path_e2e.rs` provides `assert_uses_index` (:64), `assert_partial_index` (:90), `assert_bypasses_optimizer` (:81), `assert_scan_fallback` (:109). Because the recommended design changes `can_use_index` itself, the existing harness picks up the split with **zero harness changes**.

1. **Query-path assertions** (tests/query_path_e2e.rs, new cases): harness with ≥2 immutable segments having disjoint `event_time` ranges + DATE/HOUR transforms (builder already supports transforms and multi-segment, :36–49).
   - Misaligned `event_time >= T` with `T` inside segment 1's range → `assert_partial_index` (segment 2+ indexed, segment 1 scans). This test FAILS today (path would be 0 indexed) — it is the feature's existence proof.
   - `T` before all segment minima → `assert_uses_index` (fully elided everywhere).
   - `T` after all maxima → `assert_pruned` (existing pruning, regression guard).
   - BETWEEN spanning 3 segments → `assert_partial_index` with interior segment indexed.
   - Upsert segment with invalidated rows fully in-window → still scans (extend `can_use_index_returns_false_when_bitmap_has_invalidated_rows`, src/parquet_segment.rs:1981).
2. **Boundary correctness** (unit, vacuity/ceil logic): rows at exactly `T`, `T − 1 ms`, `T + 1 ms`, exactly midnight, `segment.min == T` with `>=` vs `>`, `segment.max == U` with `<=` vs `<`. Each case asserts both the routing decision and the result row-set vs an unindexed DataFusion baseline.
3. **HLL-merge vs exact**: dataset where a known set of `canonical_id`s straddles the boundary (some only in head, some only in body, some in both). Assert DISTINCTCOUNTHLL within log2m=8 tolerance (~6.5% σ, src/hll.rs:22) of exact `COUNT(DISTINCT)`, and — the sharp tool — assert **COUNT(\*) is exactly equal** to the unsplit baseline, since COUNT is the aggregate that detects double-count/gap with zero tolerance (HLL union would mask it, §2.3).
4. **All-aggregate merge matrix**: one grouped query carrying SUM+COUNT+MIN+MAX+HLL across a split, asserted exactly (except HLL) against the DataFusion baseline. AVG decomposition: a single test asserting AVG queries still take `assert_bypasses_optimizer` (locks in §2.4; if someone later maps AVG, this test forces them here).
5. **Mutable-segment coverage**: harness `mutable_segment_csv` (tests/query_path_e2e.rs:47) with in-window mutable rows; assert results include them and path reports the mutable segment as scan.
6. **Benchmark re-run**: Q22 (and Q25–Q28, same shape) via benchmarks/query_benchmark.sh before/after, recorded in docs/QUERY_OPTIMIZATION_LOG.md (re-benchmark item already tracked there, :215).

## 6. Risks & alternatives

**(i) Do nothing.** The entire dashboard time-series class (every `$T7D` query, benchmarks/query_benchmark.sh:280–288) permanently pays full scan; cost grows linearly with retention. Rejected — this is the flagship query shape for a Pinot replacement.

**(ii) Hour-granularity split using the existing `event_hour` dimension.** `event_hour` already exists as a star-tree dim with values `YYYY-MM-DD HH` — full date+hour, lexicographically ordered, *not* hour-of-day (src/ingestion/transform.rs:48–49, :591; deploy/config/events.json:28, :34) — so `event_hour >= '2026-06-05 14'` is a single well-formed dim range the querier already handles, including grouping by the shallower `event_date` dim with a range on the deeper `event_hour` (range traversal: src/star_tree/query.rs:104–170, :215, :410; HLL-respects-deep-predicate is tested at :1505). **No index/build cost at all — the dims are already deployed.** Head shrinks to ≤1 hour (~10 ms total). Cost: the head/body machinery — ceil arithmetic in transform.rs, a `RangeTranslation::Split` variant, `AggregationRequest` extension, dual-request execution in the exec, and a 3-case boundary matrix per bound shape (~350–450 LOC src). Also fix en route: the candidate-transform chooser prefers the GROUP BY-matching transform (src/star_tree/optimizer.rs:604–616), so today an *hour-aligned* literal grouped by `event_date` still keeps raw because exactness is only checked against the chosen (date) transform (:624–634) — the chooser should try all candidates for exactness before giving up.

**(iii) Day-boundary split.** Same machinery as (ii) with a coarser granule and a 24× bigger head (~300–400 K rows ≈ 40–90 ms) that *exceeds* the mutable-segment bound — strictly dominated by (ii). No reason to prefer it; rejected.

**(iv) Per-segment vacuous-predicate elision** *(added by this design; what Pinot's numbers show it actually doing, §0)*. In `ParquetSegment`, before the `can_use_star_tree`/routing decision (src/parquet_segment.rs:743–745, :758–774), compute a per-segment simplified request: drop each raw range bound that the segment's column stats prove vacuous (mirror image of `stats_prove_no_match`, src/segment_indexes.rs:92–166 — the comparison machinery, epoch-ms normalization, and type-mismatch-refusal posture all exist). If all non-dimension range predicates vanish, the segment qualifies for the star-tree with the simplified request; otherwise it scans with the raw predicate (status quo). Because classification (src/query_exec.rs:622–641), path stats (:449–456), and the test harness (src/query_path.rs:112–121) all flow through `can_use_index`/`query`, the change is contained in `ParquetSegment` + one ~35-LOC stats helper. No optimizer change, no new predicate types, no ceil arithmetic, no transform coupling, shape-agnostic (§3), and per-segment fallback for upsert/mutable holds by construction (§2.5–2.6).

### Recommendation

**Build (iv) now; hold (ii) as a v2 that composes with it.** Elision closes the misaligned-vs-aligned gap (145–233 → ~55–80 ms) for every predicate shape at roughly a third of the code and risk of (ii), and it is the same mechanism our capability reference uses. (ii)'s remaining advantage — shrinking the boundary segment's scan from ≤500 K rows to ≤1 hour — is invisible until the scan-path HLL throughput companion ticket lands (§4), and if built later it slots *inside* the boundary segment without touching what (iv) built. Sequence: **FLA-101 = elision → companion ticket = scan-path HLL throughput (the real (b)-gap) → optional v2 = hour split within boundary segments.**

### Top risks (recommended design)

1. **Inclusivity off-by-one in vacuity checks** (`>` vs `>=` against `seg.min` at exact-boundary ms values) silently includes/excludes one row's worth of data per segment. Mitigation: §5.2 boundary matrix; COUNT-exact assertions.
2. **Stats promotion.** Elision upgrades column stats from "pruning hint" (wrong ⇒ slow) to "row-filter substitute" (wrong ⇒ **wrong results**). A stale/mis-normalized min/max (e.g., seconds-vs-ms) would corrupt results invisibly. Mitigation: elide only when the stat parses as the typed bound (inherit src/segment_indexes.rs:101–110 refusal posture); property test comparing elided vs raw-scan results per segment; consider a debug assertion that the elided star-tree COUNT equals the raw-scan COUNT for one canary segment under `cfg(test)`.
3. **Gate-ordering regression on upsert segments**: simplification must never run ahead of the `has_invalidated_rows` gate (src/parquet_segment.rs:967) or dead rows leak into star-tree results (the exact bug class of FLA-96, src/star_tree/optimizer.rs:929–932). Mitigation: §5.1 upsert path test; review checklist item.

## 7. Estimated diff footprint (recommended design, elision)

| File | Change | Est. LOC |
|---|---|---|
| src/segment_indexes.rs | `range_bound_vacuous(stats, rp) -> bool` helper (mirror of prove-no-match) + unit tests | ~35 + ~60 |
| src/parquet_segment.rs | `simplify_request_for_segment()`; wire into `can_use_index` and `query` routing (no `Segment` trait change) | ~70–100 |
| src/query_exec.rs | none required (classification/stats flow through `can_use_index`); possibly a `query_profile` line for "elided" count | ~10 |
| src/star_tree/optimizer.rs | none | 0 |
| tests/query_path_e2e.rs | new path-assertion cases (§5.1) | ~150–200 |
| tests (correctness, boundary, HLL/COUNT exactness) | §5.2–5.5 | ~200–300 |

**Total: ~120–150 src LOC, ~400–550 test LOC.** Blast radius: `ParquetSegment` routing only; `Segment` trait, optimizer, merge machinery, mutable segments, and HTTP layer untouched. For comparison, alternative (ii) is ~350–450 src LOC across optimizer.rs + transform.rs + segment_query.rs (request type, which is `Hash`/`Eq`-derived and cached by key) + query_exec.rs, with correspondingly wider review surface.

---

## 8. The (b)-gap profile: where the aligned 53–66 ms goes

Raw timer lines from the live instance (`RUST_LOG=rust_olap=info,query_profile=debug`, /home/jason/flaredb-bench/flaredb.log, ANSI-stripped), aligned variant `event_date >= '2026-06-05'`, three representative runs:

```
DEBUG index-based segment pruning table=events pruned=51 remaining=5
DEBUG index cache get_or_load cache="star-tree" event="hit" lock_wait_us=0  path=.../events__p0__o25999999/startree.idx
DEBUG star-tree querier traverse+agg traverse_us=1 agg_us=10 collected=1 items=1 output_rows=1 total_us=15
DEBUG segment star-tree query segment=events__p0__o25999999 load_us=53  query_us=27 index_bytes=1714342
DEBUG segment star-tree query segment=events__p0__o26499999 load_us=44  query_us=19 index_bytes=1798767
DEBUG segment star-tree query segment=events__p0__o26999999 load_us=49  query_us=25 index_bytes=1670210
DEBUG segment star-tree query segment=events__p0__o27499999 load_us=49  query_us=21 index_bytes=1829182
 INFO mutable_segment query timing rows=213793 batches=22 snapshot_us=3484 hll_clone_us=5994 memtable_us=1
      ctx_us=64 table_us=0 filter_us=20 exec_us=4620 hll_us=50662 total_us=64849
DEBUG star-tree fan-out (parallel wall-clock) fanout_wall_us=65122 num_segments=5 rayon_threads=8
 INFO PARTIAL | events | 65ms | segments 4/5 indexed | rows 7
DEBUG execute phases classify_us=7 normalize_us=4 reagg_us=39 hll_us=4 total_us=65189 batches=5 rows_scanned=11

(run 2) mutable: hll_us=41709 total_us=52062 → fanout_wall_us=52353 → 52ms
(run 3) mutable: hll_us=45729 total_us=56343 → fanout_wall_us=56587 → 57ms
```

Misaligned variant for contrast (`event_time >= '2026-06-05 13:30:00'`, FULL_SCAN):

```
 INFO mutable_segment query timing rows=213793 ... exec_us=3130 hll_us=88566 total_us=96021
DEBUG star-tree fan-out (parallel wall-clock) fanout_wall_us=136115 num_segments=5 rayon_threads=8
 INFO FULL_SCAN | events | 136ms | segments 0/5 indexed | rows 7        (second run: 227 ms, mutable hll_us=99756)
```

**Reading:** on the aligned path, all measurable cost is one segment — the mutable segment. The four star-tree segments cost 63–217 µs each (cache hit `load_us` 44–161, traverse 1–2 µs, agg 7–15 µs); planner+parse ≈1.3 ms; cross-segment merge (normalize+reagg+HLL finalize) ≈50 µs. `fanout_wall_us` equals the mutable segment's `total_us` in every run: the fan-out's wall clock is `max(per-segment)` (src/query_exec.rs:659–675) and the mutable scan is the straggler, with 80% of *its* time in `hll_us` — the per-row sketch build over 213,793 rows (~4.7 M rows/s; per-row `String` allocation in `value_at_as_string`, src/hll.rs:201, and `HashMap<Vec<String>,_>` keys, src/segment_query.rs:519–544). So the (b) gap vs Pinot's 16 ms is **not** star-tree traversal, index load, or merge overhead — it is scan-path HLL throughput on the always-in-window mutable segment, a cost Pinot didn't even pay on this frozen dataset (its consuming segment was pruned, §0). This is a separate, well-bounded ticket: faster sketch building (dictionary-aware hashing, no per-row String, vectorized group keys), or maintaining incremental per-(date,hour) sketches inside the mutable segment.

The per-immutable-segment FULL_SCAN timers (`parquet scan` line, src/parquet_segment.rs:614–621) were not visible because that line logs under the default module target at DEBUG, which `rust_olap=info` filters out — only `target: "query_profile"` lines pass. Worth a one-line follow-up to retag it. The FULL_SCAN totals still bracket it: 136–227 ms wall for 4×~470 K-row HLL scans + the contention-inflated (89–100 ms) mutable scan on 8 rayon threads.
