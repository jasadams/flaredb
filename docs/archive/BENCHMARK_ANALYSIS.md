# Benchmark Analysis — 2026-05-31

## Setup

- **Hardware**: Linux 7.0.9, Fedora 44
- **Data**: 5M rows, 10 columns (user_id, session_id, event_type, page_url, device, browser, country, city, duration_ms, timestamp)
- **Dimensions**: 10 countries, 10 cities, 10 event types, 3 devices, 4 browsers
- **Segments**: 10 Parquet segments × 500K rows each, star-tree indexed
- **Star-tree config**: dimensions=[country, city, device, browser, event_type], metrics=[SUM(duration_ms), COUNT(*)], max_leaf_records=10,000
- **Pinot default max_leaf_records**: also 10,000 (confirmed in `StarTreeV2BuilderConfig.java`)
- **Versions**: DataFusion 53.1.0, DuckDB (latest), Rust 1.86 release build

## Raw Results

### Test 1: Raw DataFusion (149K rows, in-memory Arrow MemTable)

| Query | Median |
|---|---|
| COUNT(*) | 1.4ms |
| COUNT(*) WHERE country='US' | 4.0ms |
| GROUP BY country, COUNT(*) | 8.6ms |
| GROUP BY country,city COUNT(*) | 17.3ms |
| WHERE + GROUP BY | 7.5ms |
| COUNT(DISTINCT user_id) | 13.9ms |

### Test 2: MutableSegment — batch loaded (149K rows)

| Query | Median |
|---|---|
| COUNT(*) | 25.3ms |
| GROUP BY country, COUNT(*) | 34.7ms |
| GROUP BY country,city COUNT(*) | 38.1ms |
| SUM(duration_ms) no index | 30.8ms |

**MutableSegment is 4-18x slower than raw DataFusion** on the same data. Overhead: snapshot copy, SessionContext creation per query, MemTable registration, plan compilation.

### Test 4: Full lifecycle (5M rows, Parquet + star-tree)

| Query | Path | Median |
|---|---|---|
| COUNT(*) | 10 indexed, 1 scanned | **0.1ms** |
| COUNT(*) WHERE country='US' | 10 indexed, 1 scanned | **0.1ms** |
| GROUP BY country, COUNT(*) | 10 indexed, 1 scanned | **0.2ms** |
| GROUP BY country,city COUNT(*) | 10 indexed, 1 scanned | **10.9ms** |
| WHERE + GROUP BY | 10 indexed, 1 scanned | **1.5ms** |
| MIN(duration_ms) GROUP BY country (no index) | 0 indexed, 11 scanned | **223ms** |

### DuckDB vs DataFusion CLI vs FlareDB — same Parquet files

Query: `SELECT country, MIN(duration_ms) FROM events GROUP BY country` on the same 10 Parquet files (5M rows total).

| Engine | Median | Range |
|---|---|---|
| DuckDB | ~65ms | 56-97ms |
| DataFusion CLI | ~91ms | 65-113ms |
| FlareDB scan path | ~223ms | 179-300ms |

### DataFusion usage patterns — same data, different approaches

| Approach | Median | What it measures |
|---|---|---|
| A) New SessionContext per Parquet file (FlareDB-style) | 306ms | Per-segment overhead × 10 |
| B) Single SessionContext, all data in one MemTable | 177ms | Plan + execute, no per-segment ceremony |
| C) Single SessionContext, UNION ALL over parquet files | 151ms | DataFusion reading parquet natively |

## Key Findings

### Finding 1: DataFusion ≈ DuckDB on Parquet scans

DataFusion CLI and DuckDB perform within ~30% of each other on the same Parquet scan aggregate query. ClickBench shows a 1.5x gap on complex queries, but for simple scan-aggregate workloads they're roughly equal. DataFusion is not the bottleneck.

### Finding 2: FlareDB's per-segment SessionContext is a 2x tax

Creating a new `SessionContext`, calling `read_parquet()`, and compiling a physical plan **for every segment** doubles our query time. DataFusion with a single context and UNION ALL does the same work in 151ms vs our 306ms. Rayon parallelism across segments recovers some of this (223ms), but we're still 50% slower than necessary.

### Finding 3: Star-tree country,city GROUP BY is 50x slower than country-only

| Star-tree query | Collected rows | Median |
|---|---|---|
| GROUP BY country | 10 (pre-aggregated nodes) | 0.2ms |
| GROUP BY country,city | 12,000 (leaf scan) | 10.9ms |

With max_leaf_records=10,000 and 500K rows per segment: each country has ~50K rows → tree splits at country. Each country×city combo has ~5K rows → below threshold → tree does NOT split at city level. Result: `scan_leaf_records` iterates 12,000 raw records per segment, allocating a `Vec<i32>` group key per row.

### Finding 4: Pinot's leaf handling is fundamentally different from ours

When Pinot hits a leaf node:
1. Adds the doc ID range to a **RoaringBitmap** — one operation per leaf, O(1)
2. After traversal, uses the **forward index** for O(1) random access to resolve group-by dimensions for matching doc IDs
3. Groups using integer dictionary IDs directly (no string allocation)
4. Aggregates in vectorized batches via `BlockValSet`

When FlareDB hits a leaf node:
1. Iterates every row in the leaf range in `scan_leaf_records`
2. Allocates a `Vec<i32>` per row (12,000 heap allocations per segment)
3. Collects all into `Vec<CollectedRow>`, then does a second pass to group and aggregate
4. Decodes dictionary IDs to strings for output

**This is where Pinot's forward index actually matters** — not for full table scans (where Parquet compression wins), but for resolving group-by dimensions at star-tree leaf nodes with O(1) random access.

### Finding 5: We already have RoaringBitmap

The `roaring` crate is already a dependency, used in inverted index, compaction, upsert, and validity bitmaps. The building blocks for a Pinot-style leaf handling strategy exist.

## What Pinot does that we don't (ranked by impact)

1. **Bitmap-based leaf collection** — adds doc ID ranges to RoaringBitmap instead of per-row iteration
2. **Forward index for leaf resolution** — O(1) lookup per doc ID for group-by dimensions, no scanning
3. **Integer-key grouping** — groups by dictionary-encoded integers, decodes strings only at output
4. **Segment-level metadata pruning** — skips entire segments whose min/max can't affect the aggregate
5. **Dictionary min/max shortcut** — for MIN/MAX on dictionary-encoded columns, reads dictionary entry 0 or N-1 without touching data
6. **Single query context** — no per-segment plan compilation overhead

## Optimization: Leaf Range Collection (Phase 1 — implemented 2026-05-31)

Replaced per-row `scan_leaf_records` iteration during tree traversal with range-based collection.
Instead of allocating a `Vec<i32>` group key per row (12,000 allocations per segment), the
traversal now records `(start_doc_id, end_doc_id)` leaf ranges (10 items for the country,city query).
Aggregation uses a HashMap with integer keys in a post-traversal batch phase.

### Before vs After (5M rows, 10 Parquet segments)

| Query | Before | After | Improvement |
|---|---|---|---|
| GROUP BY country,city COUNT(*) | 10.9ms | **5.9ms** | 1.8x |
| WHERE + GROUP BY | 1.5ms | **0.6ms** | 2.5x |
| COUNT(*) | 0.1ms | 0.1ms | — |
| GROUP BY country | 0.2ms | 0.2ms | — |

### Per-segment timing breakdown (500K rows, country,city query)

| Phase | Before | After |
|---|---|---|
| Traversal | 1,631µs | **2µs** |
| Aggregation | 198µs | **1,385µs** |
| Total | 1,848µs | **1,389µs** |
| Items collected | 12,000 rows | **10 ranges** |

Traversal improved 800x by eliminating per-row work. Aggregation is slower because
the HashMap path now does the grouping work that was previously amortized across the
sorted-pass. Net improvement: ~25% faster per segment.

**V2 follow-up**: Replaced `HashMap<Vec<i32>, Vec<i32>>` (collecting row_ids) with
`HashMap<u128, GroupAccumulator>` — packed integer keys (no heap allocation per row)
and inline metric accumulation (no second pass). Per-segment agg_us dropped from
1,385µs to 1,084µs. The remaining bottleneck is the 12,000 row iteration itself —
getting to sub-millisecond requires avoiding per-row iteration entirely (forward
index or bitmap-based grouping at the star-tree records level).
