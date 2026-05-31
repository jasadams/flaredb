# Scan Performance Plan

## Goal
Close the gap between FlareDB and DataFusion-native performance on non-indexed queries, and fix the star-tree leaf scanning bottleneck.

## Priority order (by impact)

### Phase 1: Fix star-tree leaf scanning (10.9ms → <1ms target)
**Problem**: `scan_leaf_records` iterates every row in leaf range, allocating `Vec<i32>` per row. 12,000 allocations per segment for country,city GROUP BY.

**Fix**: Adopt Pinot's bitmap-based approach:
1. In `traverse_node`, when hitting a leaf with remaining group-by dims, collect `(start_doc_id..end_doc_id)` into a `RoaringBitmap` instead of scanning inline
2. After traversal, resolve group-by dimensions by reading from the star-tree records table at the collected doc IDs — batch read, not per-row iteration
3. Group by integer dictionary keys directly, decode strings only at output
4. Aggregate metrics in one pass over the grouped doc IDs

### Phase 2: Eliminate per-segment SessionContext for scan path (223ms → ~100ms target)
**Problem**: `query_via_scan_async` creates a new `SessionContext`, calls `read_parquet()`, and builds a physical plan for every segment.

**Attempted**: Naive row-by-row direct parquet scan (bypassing DataFusion) — SLOWER on large segments because DataFusion's vectorized execution beats per-row string allocation. However, it was 2x faster on small segments (MutableSegment) where SessionContext overhead dominates.

**Better approach** (not yet implemented):
1. Cache a `SessionContext` per `ParquetSegment` with the parquet file pre-registered as an external table — avoids per-query ctx creation + metadata reading
2. Or use DataFusion's Arrow compute kernels directly (filter + hash aggregate) without the SQL planning layer
3. For multi-segment scans at the query_all_segments level, use a single DataFusion plan with UNION ALL

### Phase 3: Segment-level metadata pruning
**Problem**: For MIN/MAX aggregates, we scan segments whose min/max can't affect the result.

**Fix**:
1. Store per-column min/max in segment metadata (Parquet row group stats are already there)
2. Before scanning, check if segment's min > running_min (for MIN queries) → skip entirely
3. This is pure pruning logic, no format changes needed

### Phase 4: Dictionary min/max shortcut
**Problem**: MIN(col)/MAX(col) on dictionary-encoded columns scans all values.

**Fix**: For Parquet files with dictionary encoding, read dictionary page, return entry 0 (MIN) or N-1 (MAX) directly. Zero data pages read.
