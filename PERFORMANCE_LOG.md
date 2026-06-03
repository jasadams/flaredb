# Performance Log — FlareDB Query Latency

Tracks optimizations to close the latency gap with Apache Pinot on the
events-by-hour dashboard query.

## Benchmark query

```sql
SELECT event_hour, COUNT(*) as events
FROM events
GROUP BY event_hour
ORDER BY event_hour DESC
LIMIT 24
```

- 31 segments: 30 star-tree indexed + 1 mutable (real-time ingestion)
- Star-tree config: 8 dimensions `[tenant_id, event_date, event_hour, country, event_type, device_type, browser, page_url]`, 3 metrics (COUNT, HLL session, HLL canonical), max_leaf_records=10000
- Pod resources: FlareDB 2 CPU / 10Gi, Pinot server 1 CPU / 4Gi
- Measurement: 20 queries post-warmup, median reported

## Baseline — 2026-06-03 (v1.0.39)

| | FlareDB | Pinot |
|---|---|---|
| Median | ~29ms | ~5ms |
| Range | 26-39ms | 4-6ms |
| Gap | 5.8x | — |

Profiling showed: fan-out = 29ms (the entire bottleneck), rayon_threads=2,
per-segment collected items = 13K-50K, mutable segment = 9-11ms.

## Round 1 — v1.0.40 (safe infrastructure optimizations)

**Changes:**
1. **Phase-level profiling in `SegmentQueryExec::execute()`** — added timing
   for classify, normalize, reaggregate, finalize phases to identify where
   time goes. (`src/query_exec.rs`)
2. **Cached filesystem checks in `ParquetSegment`** — `has_cube_index_file`
   and `has_parquet_file` cached at construction time, avoiding per-query
   `stat()` syscalls (previously 30+ stats per query). (`src/parquet_segment.rs`)
3. **OnceLock for per-segment star-tree index** — stores `Arc<StarTreeIndex>`
   locally after first cache load, eliminating 30x Mutex acquisition on the
   shared LRU cache during rayon fan-out. (`src/parquet_segment.rs`)
4. **Chunk-sweep for PreAggregated items** — sorts collected items by row_id,
   fetches metric chunks once per chunk instead of per-item. Reduces Mutex
   acquisitions from N to N/DOCS_PER_CHUNK. (`src/star_tree/query.rs`)

**Result:** No measurable improvement on the benchmark query (bottleneck was
elsewhere), but these are correct infrastructure fixes that prevent
regression under different workloads.

## Round 2 — v1.0.41 (star-node traversal fix)

**Root cause found via profiling:**
Each segment collected 13K-50K items instead of ~24 because the star-node
scoping rule was overly conservative. The `has_remaining_below` check
(commit 25da877) used `> child_dim_level` — "is there ANY group-by below
this dimension?" — which prevented star-node usage at ALL dimensions above
the group-by.

**What Pinot actually does:**
`StarTreeFilterOperator.java` line 276-278 checks
`!remainingGroupByColumns.contains(childDimension)` — only the IMMEDIATE
child dimension, not deeper ones. Star nodes aggregate across their
dimension, but their subtree still has properly split children at deeper
levels. Group-by and predicates on deeper dimensions are handled correctly
by recursive traversal into the star node's subtree.

**The fix:**
Changed `any(|&d| d > child_dim_level)` to `any(|&d| d == child_dim_level)`
(and same for predicates). This matches Pinot's exact algorithm.

For the events-by-hour query, the traversal now follows:
root → star(tenant) → star(date) → 24 hour nodes → use aggregatedDocId.
~24 collected items per segment instead of 13K-50K.

**Verification:** All 31 HLL tests pass (including `hll_respects_deep_predicate`,
`hll_group_by_deep_dim_with_star_node_above`, `doc_set_invariant_count_and_hll_see_same_rows`),
plus a new `group_by_mid_dim_count_and_hll_correctness` test that mirrors
the production query shape.

| | FlareDB | Pinot |
|---|---|---|
| Median | ~15ms | ~6ms |
| Range | 13-19ms | 4-9ms |
| Gap | 2.5x | — |

**Profiling breakdown (v1.0.41):**
- Fan-out wall clock: 12ms (down from 29ms)
- Mutable segment: 9ms (353K rows — snapshot 4.5ms + DataFusion exec 4.5ms)
- 30 star-tree segments: ~3ms total on 2 threads
- reaggregate + normalize + finalize: 0.2ms

## Remaining bottleneck — mutable segment (DataFusion limitation)

The mutable segment (real-time ingestion buffer) accounts for 9ms of the
12ms fan-out. It runs a full DataFusion aggregate over 353K in-memory rows.

Breakdown of the 9ms:
- **4.5ms**: Dictionary<Int32,Utf8> → Utf8 cast (materializes strings)
- **4.5ms**: DataFusion hash aggregate on Utf8 strings

The mutable segment stores strings as DictionaryArray internally. The
obvious fix — skip the cast and let DataFusion GROUP BY on dictionary
keys — is actually SLOWER (13.8ms) because DataFusion has no specialized
GROUP BY path for Dictionary columns. It falls through to the generic
`GroupValuesRows` path that hydrates dictionary values back to strings,
does byte-wise comparisons, then re-encodes. Known open issue:
- https://github.com/apache/datafusion/issues/7647
- https://github.com/apache/datafusion/issues/21466
- PR #20563 (dictionary GROUP BY builder) was auto-closed as stale

**Decision (2026-06-03):** Wait for DataFusion to optimize dictionary
GROUP BY. Not worth bypassing DataFusion for non-indexed queries —
the complexity isn't justified for a 9ms cost that will shrink as
DataFusion improves. Revisit when upgrading DataFusion past v53.

## Key files

| File | What it does |
|---|---|
| `src/star_tree/query.rs` | Star-tree traversal + aggregation (the hot path) |
| `src/query_exec.rs` | Segment fan-out, reaggregation, profiling |
| `src/parquet_segment.rs` | Per-segment index loading, caching |
| `src/index_cache.rs` | Shared LRU cache for star-tree indexes |
| `src/segment_query.rs` | Cross-segment merge (reaggregate) |
| `src/ingestion/mutable_segment.rs` | Real-time segment query path |

## Profiling

Toggle with `RUST_LOG=query_profile=debug` (already set in k8s deployment).
Emits per-phase timings: traverse_us, agg_us, load_us, query_us,
fanout_wall_us, classify_us, normalize_us, reagg_us, hll_us.

## Reference

Pinot's star-tree query: `StarTreeFilterOperator.java` in
`pinot-core/src/main/java/org/apache/pinot/core/startree/operator/`.
BFS traversal, bitmap-based doc collection, immediate-child-dimension
scoping for star nodes (lines 276-278).
