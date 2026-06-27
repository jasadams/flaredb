# Query Optimization Log

Per-query research and optimization attempts, tracked across benchmark runs.
Each entry documents what was tried, what worked, what's blocked, and what to revisit.

---

## Q05 — `SELECT tenant_id, COUNT(*) FROM profiles GROUP BY tenant_id`

**Category**: Tenant Overview
**Latest benchmark**: Pinot 9ms / FlareDB 33ms (3.6x) — 2026-06-04
**Path**: df-scan (9 Parquet segments)
**Table config**: upsert, no star-tree, inverted index on `tenant_id`

### Root cause analysis

Pinot achieves 9ms (~4-5ms excluding network) without a star-tree by exploiting its native segment format:

1. **Forward index**: dense `docId → dictionaryId` array, mmap'd. Reading `tenant_id` for every row is a sequential integer array scan — no decompression.
2. **Dictionary-based grouping**: `DictionaryBasedGroupKeyGenerator` groups by integer dict IDs directly. For low-cardinality columns like `tenant_id` (~5 values), it uses `ArrayBasedHolder` — a `long[cardinality]` where aggregation is `array[dictId]++`. No hashing.
3. **Deferred string decode**: dict IDs are converted to strings only for the ~5 output rows, not the 258K input rows.

FlareDB goes through DataFusion's standard Parquet reader → `AggregateExec` path:

1. Parquet files **are** dictionary-encoded on disk (default writer settings).
2. But the table schema declares `tenant_id` as `Utf8`, so DataFusion's Parquet reader **decodes dictionary → plain StringArray** at read time.
3. `AggregateExec` uses `GroupValuesBytes` which hashes all 258K string values to group them.
4. The dictionary encoding saves I/O (compressed on disk) but provides zero benefit at aggregation time.

The core inefficiency: **258K string hash+compare operations instead of 258K integer array lookups, plus materializing 258K strings that never needed to exist.**

### Optimization attempt: MutableSegment dict-ID grouping (landed)

`MutableSegment::aggregation_snapshot()` (`src/ingestion/mutable_segment.rs:1029`) emits group-by columns as raw `Int32` dict keys so DataFusion groups on integers. Dict IDs → strings are mapped back only on the ~5 output rows via `map_group_ids_to_strings()`.

**Status**: landed, but only applies to MutableSegment (in-memory streaming buffer). For Q05, this covers ~44 rows out of 258K. The 9 Parquet segments — where virtually all the data lives — still go through the string-hashing path.

### Blocked on: DataFusion dictionary-aware GROUP BY

DataFusion currently has no specialized `GroupValues` implementation for `Dictionary<Int32, Utf8>`. The `new_group_values()` dispatch in `datafusion-physical-plan/src/aggregates/group_values/mod.rs` has no `DataType::Dictionary` arm — dictionary types fall through to the generic `GroupValuesRows` path.

**Upstream work in progress:**

- **Issue**: [apache/datafusion#7647 — Materialize Dictionaries in Group Keys](https://github.com/apache/datafusion/issues/7647)
  - Original fix (2023, PR #8291) deliberately materialized dictionaries to plain values, citing that "group keys inherently have few repeated values." This is true for high-cardinality columns but exactly wrong for dimension columns like `tenant_id`.
- **PR**: [apache/datafusion#21765 — Optimize Dictionary groupings](https://github.com/apache/datafusion/pull/21765) (OPEN)
  - Introduces `GroupValuesDictionary<K>`, a specialized `GroupValues` implementation that operates on `DictionaryArray` directly.
  - Hashes each unique dictionary value once per array, then resolves rows via `key_to_group[dict_key]` — O(1) integer lookup per row.
  - Handles the cross-file dictionary problem: different Parquet files have independent dictionaries, so dict ID `2` in file A may differ from dict ID `2` in file B. The PR solves this by hashing unique values per dictionary (only cardinality-many hashes), not per row. Uses `Arc::ptr_eq` on the values array to detect same-dictionary batches and skip re-hashing entirely.
  - Single-column GROUP BY only — multi-column dictionary case is a follow-up PR.
  - Related benchmark PRs: [#21860](https://github.com/apache/datafusion/pull/21860), [#22004](https://github.com/apache/datafusion/pull/22004).
  - Also related: [#7000](https://github.com/apache/datafusion/issues/7000), [#21466](https://github.com/apache/datafusion/issues/21466).

**Prerequisite for FlareDB**: even with #21765 merged, FlareDB's Parquet reader must produce `DictionaryArray` instead of plain `StringArray`. This requires either:
- Changing the table schema for low-cardinality columns to `Dictionary<Int32, Utf8>`, or
- Configuring DataFusion's Parquet reader to preserve dictionary encoding for specific columns.

### Action items

- [ ] Monitor [apache/datafusion#21765](https://github.com/apache/datafusion/pull/21765) for merge
- [ ] Once merged, bump DataFusion dependency and test Q05 with dictionary-preserved schema
- [ ] Evaluate whether to change `tenant_id` schema to `Dictionary<Int32, Utf8>` or configure reader-side dictionary preservation
- [ ] Re-benchmark after changes — target: <10ms (parity with Pinot)

---

## Q07 — `SELECT COUNT(*) FROM profiles WHERE tenant_id = 'acme-corp'`

**Category**: Tenant Overview
**Latest benchmark**: Pinot 6ms / FlareDB 39ms (6.5x) — 2026-06-04
**Path**: df-scan (9 Parquet segments)
**Table config**: upsert, no star-tree, inverted index on `tenant_id`

### Root cause analysis

Pinot answers this query **without scanning any data**. The path through `AggregationPlanNode` (Priority 3) selects `FastFilteredCountOperator`, which delegates to the filter operator's `getNumMatchingDocs()`. For an equality predicate on an inverted-indexed column, `InvertedIndexFilterOperator.getNumMatchingDocs()` does:

```java
int[] dictIds = _predicateEvaluator.getMatchingDictIds();  // resolve 'acme-corp' → dict ID
count = _invertedIndexReader.getDocIds(dictIds[0]).getCardinality();  // bitmap cardinality
```

That's it — resolve the predicate value to a dictionary ID, read the posting list bitmap, return `bitmap.getCardinality()`. O(1) per segment, zero data pages read. The 6ms is almost entirely network.

FlareDB has an inverted index on `tenant_id` (configured in `profiles.json`), but the query goes through DataFusion's standard `DataSourceExec` path. The EXPLAIN shows:

```
AggregateExec(Partial) → DataSourceExec(9 parquet files, predicate=tenant_id = acme-corp)
```

All 9 Parquet files are scanned with predicate pushdown (row-group min/max pruning). Since `acme-corp` exists in every segment, no segments or row groups are pruned. DataFusion reads `tenant_id` column chunks, decompresses, applies the filter row-by-row, then counts survivors.

The inverted index IS consulted during `SegmentTable::scan()` (for building `ParquetAccessPlan` bitmaps), but:
- It only helps skip row groups with zero matches — it doesn't short-circuit the count.
- For `tenant_id = 'acme-corp'` where acme-corp appears in every row group, the inverted index provides no pruning benefit.
- The actual count still requires a full Parquet scan + filter.

### The gap

- **Pinot**: inverted index bitmap → `bitmap.cardinality()` → done. Zero data scan.
- **FlareDB**: Parquet column read → decompress → filter → count. Full data scan.

This is a fundamentally different optimization class than Q05. Q05 is about how GROUP BY processes rows it must read. Q07 is about **not reading rows at all** — answering the count from index metadata alone.

### Planned optimization: inverted index COUNT short-circuit

Not blocked on DataFusion upstream — this is a FlareDB-side optimization using existing infrastructure.

**Approach**: Add a second short-circuit in `SegmentQueryExec::execute()`, alongside the existing `is_metadata_count_star()` path. When the request is `COUNT(*)` with only equality predicates on inverted-indexed columns, answer from bitmap cardinality instead of scanning Parquet.

**Implementation — new `Segment` trait method:**

```rust
fn filtered_count(&self, predicates: &[EqualityPredicate]) -> Option<usize> {
    let pred_pairs: Vec<(String, String)> = ...;
    let mut bitmap = self.inverted_match(&pred_pairs)?;
    if let Some(ref valid_lock) = self.valid_doc_ids {
        let valid = valid_lock.read().ok()?;
        bitmap &= &*valid;  // AND with live rows
    }
    Some(bitmap.len() as usize)
}
```

**Existing pieces:**
- `ParquetSegment::inverted_match(&predicates)` → returns `RoaringBitmap` of matching docIds (already loaded lazily via `InvertedIndexCache`)
- `ParquetSegment::valid_doc_ids` → `Option<Arc<RwLock<RoaringBitmap>>>`, shared with the ingestion path via `BitmapRegistry`
- `SegmentQueryExec::execute()` → already has the metadata COUNT(*) short-circuit pattern at line 486 to follow
- Star-tree optimizer → already reads catalog and has access to index configs to detect inverted index availability

**Upsert correctness**: inverted indexes are built at segment write time and are immutable — they contain entries for rows that were later invalidated. The AND with `validDocIds` excludes stale rows. For non-upsert tables, `valid_doc_ids` is `None`, so the AND is skipped and the raw inverted bitmap cardinality is returned directly.

**Optimizer integration**: the star-tree optimizer rule already inspects the catalog. Extend it to check for inverted index configs. When it sees `COUNT(*)` with equality predicates where ALL predicate columns have inverted indexes, rewrite to a `SegmentQueryNode` so `SegmentQueryExec` can take the bitmap cardinality path.

**Scope for extension**: `COUNT(*) WHERE col IN (v1, v2, ...)` can be handled by OR-ing multiple posting list bitmaps before the AND with `validDocIds`.

### Action items

- [ ] Add `filtered_count()` to `Segment` trait, implement on `ParquetSegment` and `MutableSegment`
- [ ] Add inverted-index COUNT detection in `SegmentQueryExec::execute()` (next to metadata COUNT(*) check)
- [ ] Extend star-tree optimizer to rewrite filtered COUNT(*) when inverted indexes cover all predicates
- [ ] Re-benchmark after implementation — target: <8ms (parity with Pinot)


---

## Q08 — `SELECT DISTINCTCOUNTHLL(session_id) FROM events WHERE tenant_id = 'acme-corp' AND event_time > <30min ago>`

**Category**: Tenant Overview
**Latest benchmark**: Pinot 5ms / FlareDB 11ms (2.2x) — 2026-06-04
**Path**: seg-query / FULL_SCAN (1 segment after time-range pruning, star-tree not usable)
**Table config**: star-tree with dimensions `[tenant_id, event_date, event_hour, ...]`, HLL metric on `session_id`

### Why the star-tree can't serve this query

`event_time` is not a star-tree dimension — only `event_date` and `event_hour` are. A 30-minute window is sub-hour granularity, and HLL sketches are only additive (union), not subtractable — you can't refine an hour-level pre-aggregated sketch to a 30-minute window. The query correctly falls through to the Parquet scan path within `SegmentQueryExec`. Time-range pruning works well: only 1 segment out of 35 survives.

### Root cause: per-row HLL hashing vs deferred dedup approach

**Pinot's `DistinctCountHLLAggregationFunction`** (`pinot-core/.../DistinctCountHLLAggregationFunction.java`) uses a two-phase approach for dictionary-encoded columns:

1. **Scan phase** (`aggregateSV`, line 117-121): does NOT build the HLL sketch. Collects dict IDs into a `RoaringBitmap` — `getDictIdBitmap().addN(dictIds, 0, length)`. Just integer bitmap adds, no hashing.
2. **Extract phase** (`convertToHyperLogLog`, line 704-713): iterates only the **unique** dict IDs in the bitmap, resolves each to its string value via `dictionary.get(dictId)`, and offers to the HLL sketch.

For `session_id` with ~7K unique values out of ~50K scanned rows, Pinot does 7K HLL hashes, not 50K.

**FlareDB's `compute_hll_sketches_for_scan`** (`src/segment_query.rs:418`) hashes every row:

```rust
for row in 0..batch.num_rows() {           // every row (~50K)
    let val = value_at_as_string(col, row); // string extraction per row
    sketch.insert_value(&val);              // HLL hash per row
}
```

Every row gets: string extraction → HLL hash (multiple hash rounds). The HLL hash is the expensive operation.

### The gap

| Operation | Pinot | FlareDB |
|-----------|-------|---------|
| Per-row work | `bitmap.add(int)` | string extract + HLL hash |
| HLL hash count | ~7K (uniques only) | ~50K (every row) |

### Planned optimization: deduplicate before HLL hashing

This is a pure algorithm change in `compute_hll_sketches_for_scan` — not an optimizer or query routing change. Works with or without filters, with or without dictionary encoding.

DataFusion's Parquet reader decodes dictionary encoding before the data reaches our HLL function, so dict IDs aren't available. But the same principle applies with plain strings — collect unique values into a `HashSet`, then hash only those into HLL:

```rust
// Before: 50K HLL hashes
for row in 0..batch.num_rows() {
    sketch.insert_value(&value_at_as_string(col, row));
}

// After: ~7K HLL hashes
let mut seen = HashSet::new();
for row in 0..batch.num_rows() {
    seen.insert(value_at_as_string(col, row));
}
for val in &seen {
    sketch.insert_value(val);
}
```

`HashSet` string insertion is cheap (hash + length compare). The HLL hash is expensive (multiple hash rounds per value). For 50K rows with 7K uniques, this reduces HLL hash operations by ~7x.

For the GROUP BY variant, maintain one `HashSet` per group key — same dedup logic, partitioned by group.

### Action items

- [ ] Modify `compute_hll_sketches_for_scan` to collect unique values per group before HLL insertion
- [ ] Apply the same optimization to `MutableSegment`'s HLL path if it has the same per-row pattern
- [ ] Re-benchmark Q08 and all HLL queries (Q03, Q18, Q22) — target: <7ms for Q08

---

## Q09 — `SELECT COUNT(*) FROM profiles WHERE last_seen > <24h ago>`

**Category**: Day range
**Latest benchmark**: Pinot 6ms / FlareDB 30ms (5.0x) — 2026-06-04
**Path**: df-scan (9 Parquet segments)
**Table config**: upsert, no star-tree, no index on `last_seen`

### Root cause analysis

**Pinot has a bit-sliced range index on `last_seen`** (`rangeIndexColumns: ["last_seen"]`, confirmed from live cluster config). The query takes the `FastFilteredCountOperator` path via `RangeIndexBasedFilterOperator`:

1. `canOptimizeCount()` → `true` (range index is exact)
2. `getNumMatchingDocs()` → `BitSlicedRangeIndexReader.getNumMatchingDocs(long min, long max)`
3. Internally: `rangeBitmap.gteCardinality(min)` — single operation on a Roaring `RangeBitmap`

Zero data scan. The `RangeBitmap` is a bit-sliced structure where each bit plane represents one bit position of stored values, enabling range cardinality queries directly from the index.

FlareDB has no range index. Scans all 9 Parquet segments, reads `last_seen` column chunks, applies filter row-by-row. Parquet row-group min/max pruning is ineffective because `sortedColumn` is `first_seen`, not `last_seen`.

### Blocked on FLA-78 Phase 3

Range index support is Phase 3 of FLA-78 (index capability interface). Built on the `IndexFilter` trait, adding `RangeIndexFilter` backed by Roaring `RangeBitmap` requires zero optimizer changes. The `roaring` crate we already depend on supports `RangeBitmap`.

Quick win to evaluate: changing profiles `sortedColumn` from `first_seen` to `last_seen` for better Parquet row-group pruning (config change, no code).

### Action items

- [ ] Blocked on FLA-78 Phase 3 (range index via `IndexFilter`)
- [ ] Evaluate `sortedColumn` change as interim improvement
- [ ] Re-benchmark — target: <8ms with range index

---

## Q12 — `SELECT AVG(duration_sec) FROM sessions WHERE start_time >= <24h ago> AND duration_sec > 0`

**Category**: Day range
**Latest benchmark**: Pinot 4ms / FlareDB 31ms (7.7x) — 2026-06-04
**Path**: df-scan (2 Parquet segments)
**Table config**: star-tree with `SUM(duration_sec)` and `COUNT(*)`, sorted on `start_time`

### Root cause analysis

**AVG handling is identical** — both decompose to SUM + COUNT internally. Pinot uses `AvgPair` (sum + count tracked together). DataFusion does the same natively via `Partial(avg)` → `Final(avg)`. This is not the source of the gap.

**Pinot does NOT use star-tree for this query.** AVG is not in `getStoredType()` — Pinot doesn't decompose AVG → SUM/COUNT for star-tree matching. The star-tree also can't help because `start_time` is not a dimension and `duration_sec > 0` is a range predicate on a metric. Both systems fall to scan.

**Pinot achieves 4ms via sorted index + range index:**
1. `start_time` is the sorted column → `SortedIndexBasedFilterOperator` does binary search, returns a contiguous docId range as bitmap
2. `duration_sec > 0` hits the range index → `RangeIndexBasedFilterOperator` returns bitmap
3. AND the two bitmaps → narrow set of matching docIds
4. Read `duration_sec` from forward index for matching docIds only → SUM + COUNT → AVG

Zero wasted reads. Only matching rows' `duration_sec` values are accessed.

FlareDB reads the full Parquet column chunks for both columns, decompresses, applies filters row-by-row, then aggregates. The sorted column on `start_time` helps with Parquet row-group pruning (down to 2 segments), but all rows within surviving row groups are still read and filtered.

**Same root cause as Q09** — no range index, no sorted index filter operator. Blocked on FLA-78 Phase 3.

### Action items

- [ ] Blocked on FLA-78 Phase 3 (range index + sorted index via `IndexFilter`)
- [ ] No separate ticket needed — falls out automatically with Q09's range index work
- [ ] Re-benchmark — target: <8ms

---

## Q08 — `SELECT DISTINCTCOUNTHLL(session_id) FROM events WHERE tenant_id = 'acme-corp' AND event_time > <30min ago>`

**Category**: Tenant Overview
**Latest benchmark**: Pinot 5ms / FlareDB 11ms (2.2x) — 2026-06-04
**Path**: seg-query / FULL_SCAN (1 segment after time-range pruning, star-tree not usable)
**Table config**: star-tree with dimensions `[tenant_id, event_date, event_hour, ...]`, HLL metric on `session_id`

### Why the star-tree can't serve this query

`event_time` is not a star-tree dimension — only `event_date` and `event_hour` are. A 30-minute window is sub-hour granularity, and HLL sketches are only additive (union), not subtractable — you can't refine an hour-level pre-aggregated sketch to a 30-minute window. The query correctly falls through to the Parquet scan path within `SegmentQueryExec`. Time-range pruning works well: only 1 segment out of 35 survives.

### Root cause: per-row HLL hashing vs deferred dict-ID approach

**Pinot's `DistinctCountHLLAggregationFunction`** uses a two-phase approach for dictionary-encoded columns:

1. **Scan phase** (`aggregateSV`, line 117-121): for dictionary-encoded columns, it does NOT build the HLL sketch. Instead it collects dict IDs into a `RoaringBitmap` — `getDictIdBitmap().addN(dictIds, 0, length)`. Just integer bitmap adds, no hashing.

2. **Extract phase** (`convertToHyperLogLog`, line 704-713): iterates only the **unique** dict IDs in the bitmap, resolves each to its string value via `dictionary.get(dictId)`, and offers it to the HLL sketch. For `session_id` with ~7K unique values out of ~50K scanned rows, HLL processes 7K values, not 50K.

**FlareDB's `compute_hll_sketches_for_scan`** (`src/segment_query.rs:418`) processes every row individually:

```rust
for row in 0..batch.num_rows() {           // every row
    let val = value_at_as_string(col, row); // string extraction per row
    sketch.insert_value(&val);              // HLL hash per row
}
```

Every row gets: string extraction → string hashing → HLL insert.

### The gap, specifically

| Step | Pinot | FlareDB |
|------|-------|---------|
| Per-row work during scan | `bitmap.add(dictId)` — integer add | `value_at_as_string()` + `sketch.insert_value()` — string extract + hash |
| HLL hashing count | ~7K (unique dict IDs only) | ~50K (every row) |
| String operations | 7K lookups at extract time | 50K extractions during scan |

### Potential optimization: dict-ID bitmap collection for HLL

Same approach as Pinot — defer HLL hashing to unique values:

1. During scan, if `session_id` is dictionary-encoded in Parquet, collect dict IDs into a `RoaringBitmap` instead of hashing each row
2. After the scan, iterate the unique dict IDs, resolve to string values, and offer to the HLL sketch
3. For ~50K rows with ~7K unique sessions, this reduces HLL hash operations by ~7x

This requires reading the Parquet dictionary page for the column, which DataFusion already decodes. The challenge is accessing the dictionary encoding at the `compute_hll_sketches_for_scan` level, where data arrives as decoded Arrow arrays.

### Action items

- [ ] Investigate whether DataFusion can be configured to preserve `DictionaryArray` encoding for HLL columns on the scan path
- [ ] If so, modify `compute_hll_sketches_for_scan` to detect `DictionaryArray` and use dict-ID bitmap collection
- [ ] If not, consider a custom Parquet reader for HLL columns that reads the dictionary page and forward index directly
- [ ] Re-benchmark — target: <7ms
