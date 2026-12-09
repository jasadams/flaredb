# Segment Query Abstraction Refactor

## Problem

The star-tree optimizer reaches into the filesystem to check which segments have index files, then builds different plan types depending on what it finds. This creates three failures:

1. **Partial coverage drops data**: when some segments are indexed and some aren't, the optimizer either drops the unindexed segments or falls back to Parquet for everything — both wrong.
2. **Mutable segments are invisible**: the optimizer only knows about Parquet segments, so real-time data in memory is never considered.
3. **Wrong abstraction boundary**: the optimizer is making per-segment storage decisions that belong to the segment itself.

## Solution

**The segment decides how to answer a query, not the optimizer.**

Introduce a `query()` method on each segment that accepts an aggregation request and returns results. The segment knows whether it has a star-tree index, raw Parquet, or in-memory data. The optimizer extracts an `AggregationRequest` from the SQL plan and hands it to the table provider via DataFusion's custom plan node mechanism. The table provider calls `segment.query()` on each segment and re-aggregates the results.

```
Before (broken):
  Optimizer → checks filesystem for .startree files per segment
           → decides per-segment: star-tree or full Parquet fallback
           → builds StarTreeScanNode with raw segment paths
  StarTreeExec → reads star-tree indexes directly
              → does its own re-aggregation
              → knows about file formats, index internals

After (correct):
  Optimizer → detects Aggregate(TableScan) pattern
           → extracts AggregationRequest (GROUP BY, aggs, predicates)
           → wraps it in SegmentQueryNode (custom logical node)
           → knows NOTHING about segments, indexes, or files
  SegmentQueryExec → gets Vec<Arc<dyn Segment>> from table provider
                   → calls segment.query(request) on each
                   → re-aggregates across segments
                   → knows NOTHING about star-tree, Parquet, or memory
  Each Segment → chooses best strategy internally:
    ParquetSegment → star-tree if available, Parquet scan if not
    MutableSegment → aggregates in-memory data
```

## DataFusion Integration: Why Custom Plan Nodes Are Required

**DataFusion 53 does NOT support aggregation pushdown to `TableProvider::scan()`.** The `scan()` signature only accepts `projection`, `filters`, and `limit` — no aggregation parameter. The newer `scan_with_args()` uses `ScanArgs` which also has no aggregation field. There is no `supports_aggregate_pushdown` trait or method.

The `AggregateStatistics` optimization exists but is unrelated — it resolves `COUNT(*)` and `MIN`/`MAX` from partition statistics for queries with no GROUP BY. It does not push arbitrary aggregations to table providers.

This means we **must** use DataFusion's custom plan node extension mechanism:

1. **`OptimizerRule`** — rewrites `Aggregate(TableScan)` → `Extension(SegmentQueryNode)`
2. **`UserDefinedLogicalNodeCore`** — `SegmentQueryNode` carries the `AggregationRequest`
3. **`ExtensionPlanner`** — converts `SegmentQueryNode` → `SegmentQueryExec`
4. **`ExecutionPlan`** — `SegmentQueryExec` calls `segment.query()` and re-aggregates

This is the standard DataFusion extension pattern used by InfluxDB IOx and other projects for custom query execution. The trio (`ScanNode` + `Exec` + `Planner`) is infrastructure plumbing, not a leaky abstraction. The key change is what's *inside* these nodes: they no longer know about star-tree files, Parquet internals, or filesystem layout. They just carry an `AggregationRequest` and call a trait method.

## Key Design Decisions

### 1. `query()` is the public interface

Every segment type implements `Segment::query()`. It accepts the aggregation context (GROUP BY, aggregates, predicates) and returns pre-aggregated results:

- **Indexed Parquet segment**: loads `startree.idx`, queries the tree → pre-aggregated `RecordBatch`
- **Unindexed Parquet segment**: reads Parquet via DataFusion `scan()`, runs the aggregate locally → pre-aggregated `RecordBatch`
- **Mutable segment**: reads in-memory batches, runs the aggregate locally → pre-aggregated `RecordBatch`

All three return the same shape: one `RecordBatch` with GROUP BY columns + metric columns, already aggregated within that segment.

### 2. The table provider handles cross-segment re-aggregation

After calling `query()` on each segment, `SegmentQueryExec` concatenates per-segment results and re-aggregates rows that share the same GROUP BY keys. This is where `(US, SUM=100)` from segment A and `(US, SUM=200)` from segment B become `(US, SUM=300)`.

### 3. The optimizer becomes thin (but keeps the plan node pattern)

The optimizer rule's only job is to detect `Aggregate(Filter?(TableScan))` patterns, extract the `AggregationRequest`, and emit a `SegmentQueryNode`. It no longer checks for index files, reads the catalog for segment paths, or knows whether any segment is indexed. ~200-300 lines, down from ~1500.

### 4. Aggregation context flows through DataFusion's plan tree

```
SQL: SELECT country, SUM(pop) FROM cities WHERE device='mobile' GROUP BY country

Logical plan:
  Aggregate(group_by=[country], aggr=[SUM(pop)])
    Filter(device = 'mobile')
      TableScan(cities)

After optimizer rewrite:
  Extension(SegmentQueryNode {
    request: AggregationRequest {
      group_by: ["country"],
      aggregates: [AggregateExpr { column: "pop", function: Sum }],
      predicates: [EqualityPredicate { column: "device", value: "mobile" }],
    },
    table_name: "cities",
    schema: <output schema>,
  })

Physical plan (via ExtensionPlanner):
  SegmentQueryExec {
    segments: [ParquetSeg1, ParquetSeg2, MutableSeg3],
    request: <same AggregationRequest>,
  }
  → calls segment.query() on each
  → re-aggregates across segments
  → emits final RecordBatch
```

## Architecture

### AggregationRequest (already implemented)

```rust
// src/segment_query.rs

pub struct AggregationRequest {
    pub group_by: Vec<String>,
    pub aggregates: Vec<AggregateExpr>,
    pub predicates: Vec<EqualityPredicate>,
}

pub struct AggregateExpr {
    pub column: String,       // "*" for COUNT(*)
    pub function: AggFunction, // SUM, COUNT, MIN, MAX
}

pub struct EqualityPredicate {
    pub column: String,
    pub value: String,
}
```

### Segment trait (already implemented)

```rust
// src/segment_query.rs

pub trait Segment: Send + Sync {
    fn query(&self, request: &AggregationRequest) -> Result<RecordBatch>;
    fn can_use_index(&self, request: &AggregationRequest) -> bool;
}
```

### SegmentQueryNode (replaces StarTreeScanNode)

```rust
// src/star_tree/optimizer.rs (or new src/query_node.rs)

pub struct SegmentQueryNode {
    table_name: String,
    request: AggregationRequest,
    schema: DFSchemaRef,
}
```

No `segment_dirs`, no `config`, no filesystem paths. Just the request and output schema.

### SegmentQueryExec (replaces StarTreeExec)

```rust
pub struct SegmentQueryExec {
    segments: Vec<Arc<dyn Segment>>,
    request: AggregationRequest,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl ExecutionPlan for SegmentQueryExec {
    fn execute(&self, ...) -> Result<SendableRecordBatchStream> {
        let mut per_segment_results = Vec::new();
        for segment in &self.segments {
            per_segment_results.push(segment.query(&self.request)?);
        }
        let final_batch = reaggregate(per_segment_results, &self.request)?;
        Ok(MemoryStream::try_new(vec![final_batch], ...))
    }
}
```

No star-tree imports, no Parquet reads, no filesystem access. Just trait calls.

### SegmentQueryPlanner (replaces StarTreePlanner)

```rust
impl ExtensionPlanner for SegmentQueryPlanner {
    fn plan_extension(&self, node: &dyn UserDefinedLogicalNode, ...) -> Result<...> {
        let scan_node = node.as_any().downcast_ref::<SegmentQueryNode>()?;
        let segments = self.resolve_segments(&scan_node.table_name)?;
        Ok(Some(Arc::new(SegmentQueryExec::new(
            segments,
            scan_node.request.clone(),
            scan_node.output_schema(),
        ))))
    }
}
```

The planner resolves `table_name` → `Vec<Arc<dyn Segment>>` via the catalog. This is the only place that reads the catalog during query execution.

## Task Order

### Task 1: Define the Segment trait and AggregationRequest ✅ DONE

`src/segment_query.rs` exists with `Segment` trait, `AggregationRequest`, `AggregateExpr`, `EqualityPredicate`, `AggFunction`, and conversion impls.

### Task 2: Implement Segment for Parquet segments ✅ DONE

`src/parquet_segment.rs` exists with `ParquetSegment` implementing `Segment`:
- `can_use_index()`: checks if `startree.idx` exists AND config covers the request
- `query()` with index: loads `startree.idx`, queries via `StarTreeQuerier`
- `query()` without index: reads Parquet via DataFusion, runs local aggregate

### Task 3: Implement Segment for mutable segments ✅ DONE

`src/ingestion/mutable_segment.rs` implements `Segment` for `MutableSegment`:
- `can_use_index()`: always `false`
- `query()`: snapshots in-memory batches, runs local aggregate

### Task 4: Cross-segment re-aggregation utility

Extract the re-aggregation logic from `StarTreeExec::reaggregate_grouped` and `StarTreeExec::reaggregate_total` (currently at `src/star_tree/optimizer.rs` lines 581-670) into a standalone function:

```rust
// src/segment_query.rs

pub fn reaggregate(
    batches: Vec<RecordBatch>,
    request: &AggregationRequest,
) -> Result<RecordBatch>
```

This function:
- If `request.group_by` is empty: sums/merges all per-segment totals into one row
- If `request.group_by` is non-empty: groups by key columns, merges metric columns per-function (SUM→sum, COUNT→sum, MIN→min, MAX→max)

**Files**: `src/segment_query.rs`
**Acceptance**: Unit tests: two batches with overlapping GROUP BY keys → correct merged result. Total aggregation (no GROUP BY) → single row sum.

### Task 5: Build SegmentQueryNode + SegmentQueryExec + SegmentQueryPlanner

Replace the current plan node infrastructure with clean versions:

**SegmentQueryNode** (replaces `StarTreeScanNode`):
- Carries `AggregationRequest` + `table_name` + `schema`
- No `segment_dirs`, no `PathBuf`, no filesystem awareness
- Implements `UserDefinedLogicalNodeCore`

**SegmentQueryExec** (replaces `StarTreeExec`):
- Holds `Vec<Arc<dyn Segment>>` + `AggregationRequest`
- `execute()` calls `segment.query()` on each segment, then `reaggregate()`
- Implements `ExecutionPlan`
- No star-tree imports, no Parquet logic, no filesystem access

**SegmentQueryPlanner** (replaces `StarTreePlanner`):
- Implements `ExtensionPlanner`
- Resolves `table_name` → segments by reading the catalog and constructing `ParquetSegment` / `MutableSegment` instances
- This is the only place that touches the catalog during query execution

These can live in `src/star_tree/optimizer.rs` initially (replacing the old types) or in a new `src/query_exec.rs`. The `StarTreeQueryPlanner` wrapper struct stays — it's just the container that registers extension planners with DataFusion.

**Files**: `src/star_tree/optimizer.rs` (or new `src/query_exec.rs`), `src/lib.rs`
**Acceptance**: Integration test: query a table with 2 Parquet segments (one indexed, one not) + correct results from both.

### Task 6: Simplify the optimizer rule

Rewrite `StarTreeOptimizer::try_rewrite_aggregate` to:

1. Detect `Aggregate(Filter?(TableScan))` patterns (keep existing extraction logic for group_by, agg_funcs, predicates)
2. Build an `AggregationRequest` from the extracted fields
3. Check that the table has a `star_tree_config` that covers the request (keep existing coverage checks: `all_aggs_covered`, `all_group_by_covered`, `all_predicates_covered`)
4. Emit `Extension(SegmentQueryNode { request, table_name, schema })`

Delete from the optimizer:
- All filesystem access (`self.data_dir`, `idx_path.exists()`, segment directory iteration)
- The "all segments must have index" bailout (partial coverage now works)
- `ExtractedPredicate` and `ExtractedAgg` types (replaced by `AggregationRequest` types)
- `StarTreeScanNode`, `StarTreeExec`, `StarTreePlanner` (replaced by Task 5 types)

The optimizer retains:
- Pattern matching on `Aggregate`/`Filter`/`TableScan` plan nodes
- GROUP BY, aggregate, and predicate extraction from DataFusion `Expr` trees
- Coverage checks against `StarTreeConfig`
- `OptimizerRule` impl

**Files**: `src/star_tree/optimizer.rs`, `src/main.rs` (update session setup if planner types changed)
**Acceptance**: All e2e tests pass. The optimizer has zero filesystem imports (`std::path`, `std::fs`).

### Task 7: Wire mutable segments into query path

Update the `SegmentQueryPlanner` (from Task 5) to include mutable segments when resolving a table's segments. When a table has active ingestion, the planner should:

1. Get immutable Parquet segments from the catalog → `ParquetSegment` instances
2. Get mutable segments from the REPL state or a shared registry → `MutableSegment` instances
3. Combine both into the `Vec<Arc<dyn Segment>>` passed to `SegmentQueryExec`

This is the key integration that makes real-time data visible to star-tree-optimized queries.

**Files**: `src/star_tree/optimizer.rs` (or `src/query_exec.rs`), possibly `src/main.rs`
**Acceptance**: Integration test: ingest data (mutable segment), run GROUP BY query, verify mutable data appears in results alongside Parquet segment data.

### Task 8: Clean up dead code

Remove:
- Old `StarTreeScanNode`, `StarTreeExec`, `StarTreePlanner` (replaced by Task 5)
- `ExtractedPredicate`, `ExtractedAgg` types (replaced by `AggregationRequest` types)
- Any remaining filesystem logic in the optimizer
- Duplicate re-aggregation code (now in `segment_query::reaggregate`)

Verify:
- Zero dead-code warnings from refactored modules
- All e2e tests pass
- `cargo clippy` clean

**Files**: `src/star_tree/optimizer.rs`, `src/main.rs`
**Acceptance**: `cargo test` — all tests pass. Optimizer is under 400 lines. No `std::path` or `std::fs` imports in the optimizer module.

## Migration Strategy

Tasks 1-3 are already done — additive types alongside the existing code. Task 4 extracts existing logic. Task 5 builds new plan node infrastructure alongside the old. Task 6 swaps the optimizer to use the new nodes. Task 7 adds mutable segment support. Task 8 deletes the old code. At every step the existing tests must pass — no big-bang rewrite.

## What This Enables

Once this refactor lands:
- **Partial index coverage works**: indexed segments use star-tree, unindexed segments scan Parquet, mutable segments scan memory — all in the same query
- **No more "all or nothing"**: background indexing progressively improves performance as each segment gets indexed
- **Mutable segment queries are aggregated**: real-time data participates in star-tree-optimized queries
- **Adding new index types is trivial**: implement `Segment::query()` with a new index strategy, everything else is unchanged
- **The optimizer is simple**: one rule that extracts an `AggregationRequest` and emits a plan node — no filesystem access, no per-segment decisions, ~300 lines
- **Clean abstraction boundary**: the optimizer knows about SQL patterns, the segment knows about storage — neither crosses into the other's domain
