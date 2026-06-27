# Query Optimizer Flowchart

How an aggregation query flows from SQL to execution in FlareDB.

## 1. Logical Optimizer — `StarTreeOptimizer::rewrite()`

```
SQL: SELECT COUNT(*), SUM(amount) FROM events WHERE tenant_id = 'acme' GROUP BY country
                                    │
                                    ▼
                    ┌─────────────────────────────┐
                    │ Is this an Aggregate node?   │
                    └──────────┬──────────────────┘
                               │
                          no ──┤── yes
                          │         │
                     leave plan     ▼
                     unchanged  ┌──────────────────────────────┐
                                │ Step 1: Extract agg functions │
                                │ Supported: COUNT, SUM, MIN,  │
                                │ MAX, DISTINCTCOUNTHLL.        │
                                │ Must be simple column or *.   │
                                │ No DISTINCT/FILTER/ORDER BY.  │
                                └──────────┬───────────────────┘
                                           │
                                  unsupported fn? ── yes ──► leave to DataFusion
                                  (e.g. AVG, STDDEV,          (SegmentTable scan path)
                                   COUNT(DISTINCT x))
                                           │
                                          no
                                           │
                                           ▼
                                ┌──────────────────────────────┐
                                │ Step 2: Extract GROUP BY cols │
                                └──────────┬───────────────────┘
                                           │
                                  non-column exprs? ── yes ──► leave to DataFusion
                                           │
                                          no
                                           │
                                           ▼
                                ┌──────────────────────────────┐
                                │ Step 3: Find TableScan in    │
                                │ plan input (handles Filter,  │
                                │ Projection rewrites)         │
                                └──────────┬───────────────────┘
                                           │
                                  no TableScan found? ── yes ──► leave to DataFusion
                                           │                     (e.g. JOINs, subqueries)
                                          no
                                           │
                                           ▼
                                ┌──────────────────────────────┐
                                │ Step 4: Catalog lookup        │
                                │ - star_tree_config (Option)   │
                                │ - transform_configs           │
                                └──────────┬───────────────────┘
                                           │
                                  table not in catalog? ── yes ──► leave to DataFusion
                                           │
                                          no
                                           │
                                           ▼
                                ┌──────────────────────────────┐
                                │ Step 5: Has star-tree config? │
                                └──────────┬───────────────────┘
                                           │
                            yes ───────────┤──────────── no
                            │                            │
                            ▼                            ▼
                ┌───────────────────────┐    ┌─────────────────────────┐
                │ Check star-tree       │    │ Pass range predicates   │
                │ coverage:             │    │ through directly        │
                │ - all aggs covered?   │    │ (no dimension checks)   │
                │ - all GROUP BY cols?  │    │                         │
                │ - all predicates?     │    │ Any unparseable range   │
                │ - all exclusions?     │    │ expr? ── yes ──► leave  │
                └──────────┬────────────┘    │          to DataFusion  │
                           │                 └────────────┬────────────┘
                  any uncovered? ─ yes ─► leave to                │
                           │              DataFusion               │
                          no                                       │
                           │                                       │
                           ▼                                       │
                ┌───────────────────────┐                          │
                │ Classify range preds  │                          │
                │ against star-tree     │                          │
                │ dimensions + transform│                          │
                │ configs               │                          │
                └──────────┬────────────┘                          │
                           │                                       │
                  unclassifiable? ─ yes ─► leave to                │
                           │               DataFusion              │
                          no                                       │
                           │                                       │
                           ▼                                       │
                           └───────────────┬───────────────────────┘
                                           │
                                           ▼
                                ┌──────────────────────────────┐
                                │ Build AggregationRequest     │
                                │ {group_by, aggregates,       │
                                │  predicates, range_preds,    │
                                │  exclusion_preds}            │
                                └──────────┬───────────────────┘
                                           │
                                           ▼
                                ┌──────────────────────────────┐
                                │ Replace Aggregate node with  │
                                │ SegmentQueryNode (custom     │
                                │ logical plan node)           │
                                └──────────────────────────────┘
```

## 2. Physical Planner — `SegmentQueryPlanner::plan_extension()`

```
                    SegmentQueryNode
                           │
                           ▼
                ┌──────────────────────────────┐
                │ Catalog lookup:              │
                │ - table schema               │
                │ - star_tree_config (Option)   │
                │ - segment metadata list      │
                │ - is_upsert?                 │
                └──────────┬───────────────────┘
                           │
                           ▼
                ┌──────────────────────────────┐
                │ Is upsert table?             │
                └──────────┬───────────────────┘
                           │
                 yes ──────┤────── no
                 │                  │
                 ▼                  ▼
        ┌─────────────────┐  ┌─────────────────┐
        │ build_uncached  │  │ build_cached    │
        │ - load validity │  │ - LRU cache for │
        │   bitmap from   │  │   star-tree     │
        │   disk per seg  │  │   indexes       │
        │ - no caching    │  │                 │
        │   (bitmap may   │  │                 │
        │   change between│  │                 │
        │   queries)      │  │                 │
        └────────┬────────┘  └────────┬────────┘
                 │                     │
                 └──────────┬──────────┘
                            │
                            ▼
                ┌──────────────────────────────┐
                │ Add mutable segments from    │
                │ MutableSegmentsRegistry      │
                │ (if table has active         │
                │ ingestion)                   │
                └──────────┬───────────────────┘
                            │
                            ▼
                ┌──────────────────────────────┐
                │ Create SegmentQueryExec      │
                │ {table, segments, request,   │
                │  schema, scan_ctx, cube_ctx} │
                └──────────────────────────────┘
```

## 3. Execution — `SegmentQueryExec::execute()`

```
                    SegmentQueryExec
                           │
                           ▼
                ┌──────────────────────────────┐
                │ Is metadata COUNT(*)?        │
                │ - no GROUP BY                │
                │ - no predicates              │
                │ - single COUNT(*) aggregate  │
                │ - all segments have          │
                │   row_count() available      │
                └──────────┬───────────────────┘
                           │
                 yes ──────┤────── no
                 │                  │
                 ▼                  ▼
        ┌─────────────────┐  ┌─────────────────────────────────────┐
        │ Sum row_count() │  │ Classify each segment:              │
        │ across all      │  │                                     │
        │ segments        │  │  has star-tree index for this query │
        │                 │  │   ──► star_tree_segments            │
        │ Return single-  │  │                                     │
        │ row batch       │  │  has cube index                     │
        │                 │  │   ──► cube batch (DataFusion plan)  │
        │ Path: METADATA  │  │                                     │
        │ Rows scanned: 0 │  │  has parquet file, no HLL           │
        └─────────────────┘  │   ──► scan batch (DataFusion plan)  │
                             │                                     │
                             │  else (mutable segments, HLL, etc.) │
                             │   ──► individual_segments (rayon)   │
                             └──────────┬──────────────────────────┘
                                        │
                                        ▼
                              ┌────────────────────────────┐
                              │ Parallel fan-out (rayon):   │
                              │                            │
                              │ star-tree segments:        │
                              │   seg.query() → star-tree  │
                              │   traversal, sub-ms each   │
                              │                            │
                              │ individual segments:       │
                              │   seg.query() → mutable    │
                              │   segment dict-ID fast     │
                              │   path or DataFusion scan  │
                              └──────────┬─────────────────┘
                                         │
                                         ▼
                              ┌────────────────────────────┐
                              │ Batched scan (if any):     │
                              │ DataFusion Parquet scan    │
                              │ with column pruning for    │
                              │ non-indexed segments       │
                              └──────────┬─────────────────┘
                                         │
                                         ▼
                              ┌────────────────────────────┐
                              │ Re-aggregate all batches   │
                              │ (merge partial results     │
                              │ from star-tree + scan +    │
                              │ mutable segments)          │
                              └──────────┬─────────────────┘
                                         │
                                         ▼
                              ┌────────────────────────────┐
                              │ Finalize HLL sketches      │
                              │ (if DISTINCTCOUNTHLL)       │
                              └──────────┬─────────────────┘
                                         │
                                         ▼
                              ┌────────────────────────────┐
                              │ Return merged RecordBatch  │
                              │ Path: STAR_TREE / PARTIAL  │
                              │       / SCAN               │
                              └────────────────────────────┘
```

## Non-aggregation queries (SELECT, JOINs, etc.)

The optimizer only intercepts `Aggregate` nodes. All other queries fall through
to DataFusion's standard planning pipeline:

```
SQL: SELECT * FROM profiles WHERE tenant_id = 'acme' ORDER BY last_seen LIMIT 25
                                    │
                                    ▼
                   StarTreeOptimizer: not an Aggregate ──► skip
                                    │
                                    ▼
                   MutableTableProvider::scan()
                     │
                     ├── SegmentTable::scan() (immutable Parquet segments)
                     │     │
                     │     ▼
                     │   ┌──────────────────────────────────────────────┐
                     │   │ Extract equality predicates from WHERE       │
                     │   │ (column = 'literal' pairs)                   │
                     │   └──────────────┬───────────────────────────────┘
                     │                  │
                     │                  ▼
                     │   ┌──────────────────────────────────────────────┐
                     │   │ Bloom filter pruning (per segment)           │
                     │   │ If ANY predicate column has a bloom filter   │
                     │   │ and the filter says "value definitely not    │
                     │   │ present" → skip entire segment.              │
                     │   │                                              │
                     │   │ e.g. WHERE event_id = 'abc' → bloom on      │
                     │   │ event_id prunes 30/31 segments               │
                     │   └──────────────┬───────────────────────────────┘
                     │                  │
                     │                  ▼
                     │   ┌──────────────────────────────────────────────┐
                     │   │ Inverted index matching (per surviving seg)  │
                     │   │ If segment has inverted index on a predicate │
                     │   │ column → returns RoaringBitmap of matching   │
                     │   │ row positions.                               │
                     │   │                                              │
                     │   │ Empty bitmap → prune segment entirely.       │
                     │   │ Non-empty bitmap → converted to              │
                     │   │ ParquetAccessPlan to skip non-matching       │
                     │   │ row groups.                                  │
                     │   └──────────────┬───────────────────────────────┘
                     │                  │
                     │                  ▼
                     │   ┌──────────────────────────────────────────────┐
                     │   │ Build DataSourceExec (Parquet scan)          │
                     │   │ - One partition per surviving segment        │
                     │   │ - Predicate pushdown for row-group/page      │
                     │   │   statistics pruning (DataFusion built-in)   │
                     │   │ - Projection pushdown (only read needed cols)│
                     │   │ - ParquetAccessPlan from inverted index      │
                     │   │   (skip row groups with zero matches)        │
                     │   └──────────────────────────────────────────────┘
                     │
                     ├── MutableSegment snapshots → MemoryExec
                     │
                     └── UnionExec (combine immutable + mutable)
                                    │
                                    ▼
                   DataFusion physical optimizers
                   (filter pushdown, projection, limit, sort,
                    AggregateStatistics for COUNT(*))
                                    │
                                    ▼
                   Execute via DataFusion engine
```

### Index summary by query path

| Index type | SegmentQueryExec path | SegmentTable (DataFusion) path |
|---|---|---|
| **Star-tree** | Per-segment: traversal + pre-aggregated results | Not used |
| **Bloom filter** | Not used (star-tree handles filtering) | Segment pruning before scan |
| **Inverted index** | Not used (star-tree handles filtering) | Row-group skipping via ParquetAccessPlan |
| **Parquet statistics** | Not used | DataFusion built-in row-group/page pruning |
| **Segment metadata** | COUNT(*) shortcut: sum row_count() | Statistics fed to DataFusion optimizer |
