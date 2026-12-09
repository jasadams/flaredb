# Unified Segment Index Framework

**Date:** 2026-06-03
**Status:** Draft
**Ticket:** To be created after approval
**Related:** FLA-55 (inverted index LRU cache), FLA-67 (indexes in Parquet files)

## Problem

Three index types, three completely different loading and access patterns:

| Index | Loaded | Stored | Accessed at query time |
|-------|--------|--------|----------------------|
| Star-tree | Lazy via `IndexLruCache<StarTreeIndex>` | Per-segment `OnceLock` + shared LRU | `ParquetSegment::get_star_tree_index()` |
| Inverted | Lazy via `IndexLruCache<InvertedIndex>` | `HashMap<PathBuf, Arc<InvertedIndex>>` on `SegmentTable` | `SegmentTable::scan()` → `prune_segments_with_inverted_index()` |
| Bloom | On every query, from Parquet files | Not stored — re-read each time | `SegmentTable::scan()` → `prune_segments_with_bloom_filter()` |

This causes real problems:
- **Bloom filters cost 300-900ms per query** (31 sequential file opens + metadata parses)
- **Inverted indexes live on `SegmentTable`**, disconnected from the segment they belong to
- **Adding a new index type** requires changes in 4+ files with different patterns
- **FLA-67** (moving indexes into Parquet) would require rewriting all three paths

## Design

### Core struct: `SegmentIndexes`

A per-segment handle that accesses all indexes through the LRU cache infrastructure from FLA-55.

```rust
// src/segment_indexes.rs

pub struct SegmentIndexes {
    segment_dir: PathBuf,
    star_tree_cache: Option<Arc<StarTreeIndexCache>>,
    inverted_cache: Option<Arc<InvertedIndexCache>>,
    bloom_cache: Option<Arc<BloomFilterCache>>,
}

impl SegmentIndexes {
    pub fn star_tree(&self) -> Result<Option<Arc<StarTreeIndex>>> {
        let Some(ref cache) = self.star_tree_cache else { return Ok(None) };
        let path = self.segment_dir.join("startree.idx");
        if !path.exists() { return Ok(None); }
        Ok(Some(cache.get_or_load(&path)?))
    }

    pub fn inverted(&self) -> Result<Option<Arc<InvertedIndex>>> {
        let Some(ref cache) = self.inverted_cache else { return Ok(None) };
        let path = self.segment_dir.join("inverted.idx");
        if !path.exists() { return Ok(None); }
        Ok(Some(cache.get_or_load(&path)?))
    }

    pub fn bloom(&self) -> Result<Option<Arc<BloomFilterSet>>> {
        let Some(ref cache) = self.bloom_cache else { return Ok(None) };
        let path = self.segment_dir.join("data.parquet");
        if !path.exists() { return Ok(None); }
        Ok(Some(cache.get_or_load(&path)?))
    }
}
```

The query path never opens files, never parses metadata, never cares how indexes are stored. It calls `segment.indexes.bloom()` and gets an `Option<Arc<BloomFilterSet>>`.

### New type: `BloomFilterSet`

Wraps all bloom filters for a single segment — one `Sbbf` per configured column, across all row groups.

```rust
// src/bloom_filter.rs

pub struct BloomFilterSet {
    /// column_name → Vec of Sbbf (one per row group)
    columns: HashMap<String, Vec<Sbbf>>,
    byte_size: usize,
}

impl BloomFilterSet {
    /// Check if a value is definitely absent from ALL row groups for a column.
    pub fn is_absent(&self, column: &str, value: &[u8]) -> bool {
        let Some(sbbfs) = self.columns.get(column) else { return false };
        sbbfs.iter().all(|sbbf| !sbbf.check(value))
    }

    /// Check multiple predicates — returns true if ANY predicate's value
    /// is definitely absent (segment can be pruned).
    pub fn should_prune(&self, predicates: &[(String, String)]) -> bool {
        predicates.iter().any(|(col, val)| self.is_absent(col, val.as_bytes()))
    }
}

impl CacheableIndex for BloomFilterSet {
    fn load_from_path(path: &Path) -> Result<Self> {
        // path points to data.parquet
        let file = std::fs::File::open(path)?;
        let reader = SerializedFileReader::new(file)?;
        let metadata = reader.metadata();

        let bloom_file = std::fs::File::open(path)?;
        let mut columns: HashMap<String, Vec<Sbbf>> = HashMap::new();
        let mut byte_size = 0usize;

        for rg_idx in 0..metadata.num_row_groups() {
            let rg_meta = metadata.row_group(rg_idx);
            for col_idx in 0..rg_meta.num_columns() {
                let col_meta = rg_meta.column(col_idx);
                if let Ok(Some(sbbf)) = Sbbf::read_from_column_chunk(col_meta, &bloom_file) {
                    let col_name = col_meta.column_descr().name().to_string();
                    byte_size += sbbf.num_blocks() * 32; // Block = [u32; 8] = 32 bytes
                    columns.entry(col_name).or_default().push(sbbf);
                }
            }
        }

        Ok(Self { columns, byte_size })
    }

    fn estimated_byte_size(&self) -> usize {
        self.byte_size
    }

    fn cache_name() -> &'static str {
        "bloom-filter"
    }
}
```

This loads once, then `should_prune()` is a pure in-memory check — microseconds instead of 300-900ms.

### Pruning moves to `Segment` trait

Add two methods with default implementations (no-op for `MutableSegment`):

```rust
pub trait Segment: Send + Sync {
    // ... existing methods ...

    /// Returns true if bloom filters prove the predicate values are absent.
    fn bloom_prune(&self, predicates: &[(String, String)]) -> bool { false }

    /// Returns matching row bitmap from inverted index, if available.
    fn inverted_match(&self, predicates: &[(String, String)]) -> Option<RoaringBitmap> { None }
}
```

`ParquetSegment` implements these using `self.indexes`:

```rust
impl Segment for ParquetSegment {
    fn bloom_prune(&self, predicates: &[(String, String)]) -> bool {
        self.indexes.bloom()
            .ok()
            .flatten()
            .is_some_and(|bf| bf.should_prune(predicates))
    }

    fn inverted_match(&self, predicates: &[(String, String)]) -> Option<RoaringBitmap> {
        let idx = self.indexes.inverted().ok()??;
        let pred_refs: Vec<(&str, &str)> = predicates.iter()
            .map(|(c, v)| (c.as_str(), v.as_str()))
            .collect();
        idx.matching_rows(&pred_refs)
    }
}
```

### `SegmentTable` simplified

Currently `SegmentTable` holds paths + inverted indexes + bloom filter column names. After this change:

```rust
pub struct SegmentTable {
    schema: SchemaRef,
    segments: Vec<Arc<ParquetSegment>>,  // replaces segment_paths + inverted_indexes + bloom_filter_columns
}
```

`scan()` becomes:

```rust
async fn scan(&self, state, projection, filters, limit) -> Result<Arc<dyn ExecutionPlan>> {
    let equality_predicates = extract_equality_predicates(filters);

    // Prune via segment-owned indexes — parallel, in-memory
    let survivors: Vec<_> = self.segments.par_iter()
        .filter(|seg| !seg.bloom_prune(&equality_predicates))
        .map(|seg| {
            let bitmap = seg.inverted_match(&equality_predicates);
            (seg, bitmap)
        })
        .collect();

    // Build DataFusion plan from survivor parquet paths + bitmaps
    // ... (same as current code but using seg.parquet_path() instead of stored paths)
}
```

### `ParquetSegment` simplified

Remove scattered index fields. Add `SegmentIndexes`:

```rust
pub struct ParquetSegment {
    segment_dir: PathBuf,
    schema: SchemaRef,
    star_tree_config: Option<StarTreeConfig>,
    indexes: SegmentIndexes,              // NEW: replaces star_tree_index, local_index, index_cache
    has_parquet_file: bool,
    valid_doc_ids: Option<RwLock<RoaringBitmap>>,
}
```

`get_star_tree_index()` becomes a one-liner: `self.indexes.star_tree()`.

### Cache configuration

Add a third CLI arg alongside the existing two:

```
--index-cache-size              256M   (star-tree, existing)
--inverted-index-cache-size     256M   (inverted, from FLA-55)
--bloom-filter-cache-size       64M    (bloom, new — bloom filters are small)
```

The bloom cache default is 64M because bloom filters are ~600KB per column per segment. With 2 columns × 31 segments = ~37MB, so 64M holds everything comfortably.

### FLA-67 migration path

When indexes move into the Parquet file, only `CacheableIndex::load_from_path()` changes for each type. The cache key might become `data.parquet#star-tree` instead of `startree.idx`. Nothing else changes — `SegmentIndexes` still calls `cache.get_or_load()`, query paths still call `segment.indexes.star_tree()`.

## What doesn't change

- `MutableSegment` — no indexes, returns `false`/`None` for pruning methods
- `SegmentQueryExec` — still receives `Vec<Arc<dyn Segment>>`, calls `can_use_index()` and `query()` the same way
- `SegmentQueryPlanner` — still builds segment lists from catalog, still uses the segment cache for non-upsert tables
- Star-tree query path — `ParquetSegment::query_star_tree()` calls `self.indexes.star_tree()` instead of `self.get_star_tree_index()`, same behavior
- Index building (flush, indexer, compaction) — unchanged, they write files as before
- Inverted/bloom filter check logic — same algorithms, just accessed through `SegmentIndexes` instead of standalone functions

## Implementation tasks

### Task 1: Create `BloomFilterSet` and implement `CacheableIndex`

New file `src/bloom_filter.rs`:
- `BloomFilterSet` struct with `columns: HashMap<String, Vec<Sbbf>>` and `byte_size`
- `is_absent(column, value)` and `should_prune(predicates)` methods
- `CacheableIndex` impl: `load_from_path` reads Parquet metadata + bloom filter pages, `estimated_byte_size` returns stored byte_size, `cache_name` returns `"bloom-filter"`
- Add `pub type BloomFilterCache = IndexLruCache<BloomFilterSet>` to `index_cache.rs`
- CLI arg `--bloom-filter-cache-size` with default `64M` and env `FLAREDB_BLOOM_FILTER_CACHE_SIZE`
- Unit tests: load from a Parquet file with bloom filters, verify `is_absent` returns correct results, verify `should_prune` short-circuits on first absent column

**Files:** `src/bloom_filter.rs` (new), `src/index_cache.rs`, `src/main.rs`, `src/lib.rs`

### Task 2: Create `SegmentIndexes`

New file `src/segment_indexes.rs`:
- `SegmentIndexes` struct with `segment_dir`, optional cache `Arc`s for each type
- `star_tree()`, `inverted()`, `bloom()` accessor methods that call through to caches
- Constructor that takes segment_dir + optional cache references
- Unit tests: verify accessors return `None` when cache is `None`, verify they delegate to `get_or_load` when cache is `Some`

**Files:** `src/segment_indexes.rs` (new), `src/lib.rs`

### Task 3: Add `bloom_prune` and `inverted_match` to `Segment` trait

- Add default method impls to `Segment` trait in `segment_query.rs` (both return false/None)
- Implement on `ParquetSegment` using `self.indexes`
- `MutableSegment` inherits defaults (no indexes)
- Unit tests: `ParquetSegment` with indexes returns correct prune/match results

**Files:** `src/segment_query.rs`, `src/parquet_segment.rs`, `src/ingestion/mutable_segment.rs`

### Task 4: Wire `SegmentIndexes` into `ParquetSegment`

- Add `indexes: SegmentIndexes` field to `ParquetSegment`
- Remove: `star_tree_index: Option<Arc<StarTreeIndex>>`, `local_index: OnceLock<Arc<StarTreeIndex>>`, `index_cache: Option<Arc<StarTreeIndexCache>>`
- Keep: `has_parquet_file`, `has_star_tree_file` (used by `can_use_index` without loading)
- Update `get_star_tree_index()` → `self.indexes.star_tree()`
- Update `with_index_cache()` constructor to accept all three caches and build `SegmentIndexes`
- Update `new()` constructor (eager path used in tests) — can pass `None` caches
- Update all call sites: `SegmentQueryPlanner::build_cached_segments`, `build_uncached_segments`

**Files:** `src/parquet_segment.rs`, `src/query_exec.rs`

### Task 5: Rewrite `SegmentTable` to hold segments, not paths

- Change `SegmentTable` fields from `segment_paths + bloom_filter_columns + inverted_indexes` to `segments: Vec<Arc<ParquetSegment>>`
- Rewrite `scan()`:
  - Use `segments.par_iter()` for pruning (bloom + inverted) instead of sequential loops
  - Extract surviving parquet paths from `seg.parquet_path()`
  - Build `ParquetAccessPlan` from inverted match bitmaps as before
- Remove standalone functions: `prune_segments_with_bloom_filter`, `should_prune_segment_via_bloom`, `is_value_absent_from_all_row_groups`, `prune_segments_with_inverted_index` (logic moves to `Segment` trait impls)
- Remove `extract_equality_predicates` from `table_provider.rs` — move to `segment_query.rs` or a shared module since it's now used by the trait impls

**Files:** `src/table_provider.rs`, `src/segment_query.rs`

### Task 6: Update construction sites

- `OlapSchema::table()` in `schema_provider.rs`: build `ParquetSegment`s with `SegmentIndexes`, pass to `SegmentTable`
- `swap_immutable` in `ingestion/task.rs`: same — build segments with indexes, create `SegmentTable`
- `main.rs` startup: pass bloom cache alongside star-tree and inverted caches
- `SegmentQueryPlanner`: pass bloom cache to segment construction

**Files:** `src/schema_provider.rs`, `src/ingestion/task.rs`, `src/main.rs`, `src/query_exec.rs`

### Task 7: Clean up dead code

- Remove `InvertedIndexCache` usage from `OlapSchema` (it's now per-segment via `SegmentIndexes`)
- Remove `bloom_filter_columns` field from `SegmentTable::new()` signature
- Remove `load_inverted_indexes` standalone function from `table_provider.rs`
- Remove `InvertedIndex`-related fields from `OlapSchema` if no longer needed
- Run `cargo clippy` to catch any remaining dead code

**Files:** `src/table_provider.rs`, `src/schema_provider.rs`, `src/index_cache.rs`

### Task 8: Integration test + deploy + benchmark

- Run full test suite (`cargo test`)
- Deploy to k8s
- Run `/query-benchmark` — verify:
  - Q38 (event detail by event_id) drops from 14ms to ~4ms (bloom filters now in-memory)
  - Q37, Q39, Q41 (canonical_id queries) improve if bloom filters prune segments
  - Star-tree queries unchanged (same cache, different accessor)
  - No regressions on any of the 45 queries
- Update `PERFORMANCE_LOG.md` with results

**Files:** benchmarks, PERFORMANCE_LOG.md
