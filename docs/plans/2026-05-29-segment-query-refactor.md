# Segment Query Abstraction Refactor

## Problem

The star-tree optimizer reaches into the filesystem to check which segments have index files, then builds different plan types depending on what it finds. This creates three failures:

1. **Partial coverage drops data**: when some segments are indexed and some aren't, the optimizer either drops the unindexed segments or falls back to Parquet for everything — both wrong.
2. **Mutable segments are invisible**: the optimizer only knows about Parquet segments, so real-time data in memory is never considered.
3. **Wrong abstraction boundary**: the optimizer is making per-segment storage decisions that belong to the segment itself.

## Solution

**The segment decides how to answer a query, not the optimizer.**

Introduce a `query()` method on each segment that accepts an aggregation request and returns results. The segment knows whether it has a star-tree index, raw Parquet, or in-memory data. The optimizer's only job is to push the aggregation request down to the table provider — it doesn't know or care how each segment fulfills it.

```
Before (broken):
  Optimizer → checks filesystem → builds StarTreeScanNode OR falls back
  SegmentTable.scan() → dumb Parquet read

After (correct):
  Optimizer → pushes aggregation context to TableProvider
  TableProvider → calls segment.query() on each segment
  Each segment → star-tree if available, Parquet scan + aggregate if not
  TableProvider → unions per-segment results, re-aggregates across segments
```

## Key Design Decisions

### 1. `query()` is the public interface, `scan()` is private

`scan()` becomes an internal method — raw Parquet column reads. `query()` is what the table provider calls. It accepts the aggregation context (GROUP BY, aggregates, predicates) and returns pre-aggregated results. Every segment type implements it:

- **Indexed segment**: loads `startree.idx`, queries the tree → pre-aggregated `RecordBatch`
- **Unindexed segment**: reads Parquet via `scan()`, runs the aggregate locally → pre-aggregated `RecordBatch`
- **Mutable segment**: reads in-memory batches, runs the aggregate locally → pre-aggregated `RecordBatch`

All three return the same shape: one `RecordBatch` with GROUP BY columns + metric columns, already aggregated within that segment.

### 2. The table provider handles cross-segment re-aggregation

After calling `query()` on each segment, the table provider concatenates per-segment results and re-aggregates rows that share the same GROUP BY keys. This is where `(US, SUM=100)` from segment A and `(US, SUM=200)` from segment B become `(US, SUM=300)`.

### 3. The optimizer becomes thin

The optimizer rule's only job is to detect `Aggregate(TableScan)` patterns and set a flag or push down aggregation context to the `TableProvider`. It no longer checks for index files, builds custom plan nodes, or manages segment-level routing. All of `StarTreeScanNode`, `StarTreeExec`, `StarTreePlanner`, `StarTreeQueryPlanner` are deleted.

### 4. Aggregation context passed via DataFusion's `TableProvider::scan()`

DataFusion's `scan()` already receives `projection`, `filters`, and `limit`. We extend this by passing aggregation context through DataFusion's existing mechanisms:

Option A: Use the `filters` + `projection` parameters creatively (hacky — don't do this).

Option B: Store aggregation context on the `SessionContext` or as a table option that `scan()` reads.

Option C: Implement aggregation pushdown via DataFusion's `TableProvider::supports_filters_pushdown()` and the newer aggregation pushdown traits (DataFusion 38+ has `TableProvider::scan()` with `aggr` parameter in some configurations).

**Best option**: Check if DataFusion 53 supports aggregation pushdown natively. If yes, implement the trait. If no, use a shared `Arc<RwLock<Option<AggregationRequest>>>` on the table provider that the optimizer sets before the physical plan is built and `scan()` reads.

## Architecture

### AggregationRequest

```rust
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

### Segment trait

```rust
pub trait Segment {
    /// Answer an aggregation query using the best available strategy.
    /// Returns a pre-aggregated RecordBatch (GROUP BY keys + metric values).
    fn query(&self, request: &AggregationRequest) -> Result<RecordBatch>;

    /// Whether this segment can fully answer the request from its index.
    fn can_use_index(&self, request: &AggregationRequest) -> bool;

    /// Raw columnar scan (used internally by query() when no index available).
    fn scan(&self, projection: &[usize], filters: &[Expr]) -> Result<RecordBatch>;
}
```

### Per-segment implementation

```rust
// Immutable Parquet segment
impl Segment for ParquetSegment {
    fn query(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        if self.can_use_index(request) {
            self.query_star_tree(request)
        } else {
            self.query_via_scan(request)
        }
    }

    fn can_use_index(&self, request: &AggregationRequest) -> bool {
        self.star_tree_index.is_some()
            && self.star_tree_config_covers(request)
    }
}

// Mutable in-memory segment
impl Segment for MutableSegment {
    fn query(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        // Always scan — mutable segments have no index
        self.query_via_memory_scan(request)
    }

    fn can_use_index(&self, _request: &AggregationRequest) -> bool {
        false
    }
}
```

### Table provider flow

```rust
impl TableProvider for OlapTable {
    async fn scan(&self, ...) -> Result<Arc<dyn ExecutionPlan>> {
        // If we have an aggregation request pushed down:
        if let Some(agg_request) = self.pending_aggregation() {
            let mut segment_results = Vec::new();
            for segment in &self.segments {
                segment_results.push(segment.query(&agg_request)?);
            }
            return self.reaggregate_and_plan(segment_results, &agg_request);
        }

        // No aggregation pushdown — plain scan (existing behavior)
        self.scan_all_segments(projection, filters, limit)
    }
}
```

## Task Order

### Task 1: Define the Segment trait and AggregationRequest

Create `src/segment_query.rs` with the `Segment` trait, `AggregationRequest`, `AggregateExpr`, and `EqualityPredicate` types.

**Files**: `src/segment_query.rs`, `src/lib.rs`
**Acceptance**: Types compile, unit tests for `AggregationRequest` construction.

### Task 2: Implement Segment for Parquet segments

Create `src/parquet_segment.rs` — a struct that wraps a segment directory path, schema, and optional star-tree config. Implements the `Segment` trait:

- `can_use_index()`: checks if `startree.idx` exists AND the config covers the request
- `query()` with index: loads `startree.idx`, queries via `StarTreeQuerier`, returns pre-aggregated batch
- `query()` without index: reads Parquet via DataFusion, runs a local aggregate (use DataFusion's `DataFrame::aggregate()`), returns pre-aggregated batch
- `scan()`: raw Parquet read (existing `SegmentTable` logic, extracted)

**Files**: `src/parquet_segment.rs`, `src/lib.rs`
**Acceptance**: Integration tests: query with index returns correct results, query without index returns correct results via Parquet fallback, both return the same shape.

### Task 3: Implement Segment for mutable segments

Extend `MutableSegment` to implement the `Segment` trait:

- `can_use_index()`: always `false`
- `query()`: snapshot the in-memory batches, run a local aggregate, return pre-aggregated batch
- `scan()`: snapshot and return batches (existing `snapshot()` method)

**Files**: `src/ingestion/mutable_segment.rs`
**Acceptance**: Unit test: query on mutable segment with GROUP BY returns correct aggregation from in-memory data.

### Task 4: Cross-segment re-aggregation utility

Create a `reaggregate()` function that takes multiple per-segment pre-aggregated batches and merges rows with matching GROUP BY keys:

```rust
pub fn reaggregate(
    batches: Vec<RecordBatch>,
    group_by_count: usize,
    agg_funcs: &[AggregateExpr],
) -> Result<RecordBatch>
```

This is the logic currently in `StarTreeExec::reaggregate_grouped` and `reaggregate_total`, extracted and generalized.

**Files**: `src/segment_query.rs` (or `src/reaggregate.rs`)
**Acceptance**: Unit tests: two batches with overlapping GROUP BY keys → correct merged result. Total aggregation (no GROUP BY) → single row sum.

### Task 5: Update table provider to use Segment::query()

Refactor the table provider (either `SegmentTable` or a new `OlapTableProvider` that replaces both `SegmentTable` and `MutableTableProvider`) to:

1. Hold a list of `Arc<dyn Segment>` — both Parquet and mutable segments
2. On `scan()`, check for a pending aggregation request
3. If present: call `query()` on each segment, `reaggregate()` the results, return as a `MemoryExec` plan
4. If not present: delegate to each segment's `scan()` and union as before

**Files**: `src/table_provider.rs` (or new `src/olap_table.rs`), `src/lib.rs`
**Acceptance**: Integration test: table with 2 Parquet segments (one indexed, one not) + 1 mutable segment → query returns correct re-aggregated results from all three.

### Task 6: Simplify the optimizer rule

Replace the current `StarTreeOptimizer` (which builds `StarTreeScanNode` etc.) with a thin rule that:

1. Detects `Aggregate(Filter?(TableScan))` patterns
2. Extracts the aggregation request (GROUP BY, agg functions, predicates)
3. Sets it on the table provider (via a shared `Arc<Mutex<Option<AggregationRequest>>>` or similar)
4. Returns `Transformed::no(plan)` — the plan stays the same, but `scan()` will now use the pushed-down aggregation

Delete: `StarTreeScanNode`, `StarTreeExec`, `StarTreePlanner`, `StarTreeQueryPlanner`. The optimizer no longer produces custom plan nodes.

**Files**: `src/star_tree/optimizer.rs`, `src/main.rs` (remove custom planner wiring)
**Acceptance**: All 9 e2e tests pass. The optimizer no longer checks the filesystem or knows about index files.

### Task 7: Clean up and delete dead code

Remove:
- `StarTreeScanNode`, `StarTreeExec`, `StarTreePlanner`, `StarTreeQueryPlanner`
- The old `MutableTableProvider` (replaced by the unified table provider)
- Any filesystem checks in the optimizer
- Redundant re-aggregation code (now lives in one place)

Update:
- `src/main.rs` — simplified session setup (no custom query planner needed)
- `CLAUDE.md` — update project structure section

**Files**: `src/star_tree/optimizer.rs`, `src/main.rs`, `src/ingestion/mutable_table_provider.rs`, `CLAUDE.md`
**Acceptance**: `cargo test` — all tests pass. No dead code warnings from the refactored modules. The optimizer is under 100 lines.

## Migration Strategy

Tasks 1-4 are additive — new types alongside the existing code. Task 5 wires the new abstraction into the table provider. Task 6 swaps the optimizer. Task 7 cleans up. At every step the existing tests must pass — no big-bang rewrite.

## What This Enables

Once this refactor lands:
- **Partial index coverage works**: indexed segments use star-tree, unindexed segments scan Parquet, mutable segments scan memory — all in the same query
- **No more "all or nothing"**: background indexing progressively improves performance as each segment gets indexed
- **Mutable segment queries are aggregated**: real-time data participates in star-tree-optimized queries
- **Adding new index types is trivial**: implement `Segment::query()` with a new index strategy, everything else is unchanged
- **The optimizer is simple**: one thin rule that pushes context down, no filesystem access, no custom plan nodes
