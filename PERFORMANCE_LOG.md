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

## Round 3 — v1.0.44 (unified segment index framework)

**Changes:**
Unified bloom filter, inverted index, and star-tree access behind a
per-segment `SegmentIndexes` handle with shared LRU caches. Previously
bloom filters were re-read from Parquet metadata on every query (31
sequential file opens). Now they're loaded once into a 64MB LRU cache
and checked in-memory (~microseconds).

Key files added/changed:
- `src/bloom_filter.rs` — `BloomFilterSet` with `CacheableIndex` impl
- `src/segment_indexes.rs` — per-segment handle for all index caches
- `src/table_provider.rs` — `SegmentTable` holds `ParquetSegment`s, not paths
- `src/parquet_segment.rs` — uses `SegmentIndexes` instead of scattered fields
- CLI: `--bloom-filter-cache-size 64M` (default)

**Scan-path query results (warm cache, 30 runs, median):**

| Query | Description | Before | After | Pinot | Notes |
|-------|------------|--------|-------|-------|-------|
| Q38 | Event detail (event_id lookup) | 114ms | **4ms** | 4ms | Bloom prunes 30/31 segments |
| Q35 | Event list (tenant_id) | 110ms | **16ms** | 11ms | Inverted index on tenant_id |
| Q36 | Event list (tenant+type) | 118ms | **18ms** | 10ms | Inverted on both columns |
| Q40 | Nearby events (after) | 94ms | **6ms** | 3ms | Bloom + inverted pruning |
| Q37 | Events by canonical_id | 308ms | 158ms | 4ms | Bloom helps but scan still slow |
| Q39 | Nearby events (before) | 289ms | 159ms | 4ms | Same — scan bottleneck |
| Q41 | User recent events | 209ms | 101ms | 4ms | Same — scan bottleneck |

**Q38 is the headline result:** 114ms → 4ms, Pinot parity. Bloom filters
on `event_id` eliminate 30 of 31 segments from memory — no file I/O needed.

**Q37/Q39/Q41 remain slow** despite bloom pruning on `canonical_id`. These
queries filter to ~1 segment but still scan 500K rows with ORDER BY + LIMIT
through DataFusion's Parquet reader. The bottleneck is now the scan itself,
not index loading. Possible next steps: sorted column pushdown, or a
secondary index on canonical_id within segments.

## Round 4 — v1.0.46 (chunked forward index for mutable segment)

**Problem:**
The mutable segment's `DictColumn` stored all dict keys in a flat `Vec<i32>`.
Every query call to `keys_slice(start, len)` allocated a new `Int32Array` by
iterating and copying. At 500K rows (50 frozen chunks × 10K rows), that's 50
allocations per dict column per query — measured at 1.8ms of the 11ms mutable
segment total.

**What Pinot does:**
`FixedByteSVMutableForwardIndex` uses fixed-size chunks in a
`CopyOnWriteArrayList`. Readers index directly into chunks without copying.
Chunks are immutable once full, so readers can reference them safely.

**The fix:**
Restructured `DictColumn` from a flat `Vec<i32>` to:
- `frozen_keys: Vec<Arc<Int32Array>>` — immutable chunks, one per freeze
- `frozen_row_count: usize` — total rows across frozen chunks
- `active_keys: Vec<i32>` — mutable tail (at most 10K rows)

`freeze_active()` is called in lockstep with non-string column freezing in
`maybe_freeze_active()`, maintaining the invariant that
`frozen_keys.len() == frozen_lens.len()`.

`keys_slice()` return type changed from `Int32Array` to `Arc<Int32Array>` with
four paths:
- Exact frozen chunk match: `Arc::clone` (zero-copy, verified via `Arc::ptr_eq`)
- Sub-range within one chunk: Arrow `slice` (zero-copy, shared buffers)
- Active tail: build new array (~10K rows max)
- Cross-boundary: fallback copy (never happens in the `frozen_lens` iteration path)

**Key files changed:**
- `src/ingestion/forward_index.rs` — DictColumn restructure (+6 new tests)
- `src/ingestion/mutable_segment.rs` — wire `freeze_active()` into freeze path

**Microbenchmark (500K rows, 50 frozen chunks):**

| Metric | Before | After |
|--------|--------|-------|
| keys_slice × 50 chunks | ~1,800μs | **3μs** (median) |
| Speedup | — | **600x** |
| Zero-copy verified | — | `Arc::ptr_eq` = true |

**End-to-end A/B benchmark (v1.0.44 vs v1.0.46, back-to-back, ~16.6M events):**

No measurable difference at current mutable segment size (~150K rows). The
1.8ms → 3μs savings is below the noise floor of curl-over-kubectl
measurements. The optimization becomes visible around 500K mutable rows —
which will happen naturally as segment freeze intervals grow, or under
sustained ingestion bursts.

**Verdict:** Correct infrastructure fix. Eliminates a known O(n) copy per
query per dict column on the mutable segment read path. No regressions.
The cost was never the dominant bottleneck at 150K rows, but prevents it
from becoming one as mutable segments scale.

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
