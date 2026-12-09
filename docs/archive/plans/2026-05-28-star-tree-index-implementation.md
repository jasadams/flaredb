# Star-Tree Index — Implementation Plan

Reference: [Star-Tree Index Design](2026-05-28-star-tree-index-design.md)

## Task Order

Tasks are ordered by dependency. Each builds on the previous.

### Task 1: Star-tree config types and catalog integration

Create `src/star_tree/mod.rs` and `src/star_tree/config.rs`. Define `StarTreeConfig`, `MetricAggregation`, and `AggregationFunction` types with serde serialization. Add optional `star_tree_config: Option<StarTreeConfig>` to `TableMetadata` in `src/catalog.rs` with backward-compatible deserialization (existing catalogs without the field load as `None`). Add config validation: dimensions must exist in table schema, metric columns must be numeric types.

**Files**: `src/star_tree/mod.rs` (new), `src/star_tree/config.rs` (new), `src/catalog.rs` (modify), `src/main.rs` (add `mod star_tree`)
**Acceptance**: Unit tests for config serde round-trip, validation of valid/invalid configs, catalog round-trip with and without star-tree config.

### Task 2: Dimension dictionary encoding

Create `src/star_tree/dictionary.rs`. Implement `DimensionDictionary` that maps string values to sorted integer IDs and back. Implement `encode_dimensions()` that takes Arrow `RecordBatch`es and dimension column names, returns dictionary-encoded Int32 columns plus the dictionaries. Star value = -1 sentinel.

**Files**: `src/star_tree/dictionary.rs` (new), `src/star_tree/mod.rs` (update)
**Acceptance**: Unit tests for encoding/decoding string values, sorted order, star sentinel, round-trip.

### Task 3: Sort and aggregate raw records

Create `src/star_tree/aggregate.rs`. Implement `sort_and_aggregate()` that takes Arrow `RecordBatch`es, dimension columns (split order), and metric aggregation config. Sorts rows by dimension split order, then merges consecutive rows with identical dimension values by applying the configured aggregation functions (SUM, COUNT, MIN, MAX). Returns aggregated `RecordBatch` with dictionary-encoded dimension columns and aggregated metric columns.

**Files**: `src/star_tree/aggregate.rs` (new), `src/star_tree/mod.rs` (update)
**Acceptance**: Unit tests with known data: 10 rows with 3 unique dimension combos → 3 aggregated rows with correct SUM/COUNT/MIN/MAX values.

### Task 4: Tree construction algorithm

Create `src/star_tree/builder.rs`. Implement `StarTreeBuilder` that takes the aggregated records from Task 3 and builds the tree structure:
1. `build()` → recursive tree construction following Pinot's algorithm
2. Creates star nodes by copying records, setting dimension to STAR, re-sorting, re-aggregating
3. Creates aggregated documents per node (bottom-up)
4. Returns `StarTreeIndex` containing tree nodes (Vec<StarTreeNode>) and final aggregated RecordBatch

The `StarTreeNode` struct: 7 × i32 fields (dimension_id, dimension_value, start_doc_id, end_doc_id, aggregated_doc_id, first_child_id, last_child_id).

**Files**: `src/star_tree/builder.rs` (new), `src/star_tree/mod.rs` (update)
**Acceptance**: Build a star-tree from sample data (cities with country/city dimensions, population metric). Verify tree structure: root has star node + one child per country. Verify aggregated docs contain correct pre-computed values. Verify max_leaf_records threshold controls tree depth.

### Task 5: Star-tree file format (serialize/deserialize)

Create `src/star_tree/format.rs`. Implement `StarTreeIndex::write_to(path)` and `StarTreeIndex::read_from(path)` for the binary file format defined in the design doc. Header with magic/version/offsets, dimension dictionaries, metric specs, BFS-ordered tree nodes (28 bytes each), and Arrow IPC for aggregated records.

**Files**: `src/star_tree/format.rs` (new), `src/star_tree/mod.rs` (update)
**Acceptance**: Build a star-tree, write to file, read back, verify all fields match. Verify magic number validation rejects invalid files. Verify version check.

### Task 6: Star-tree query executor

Create `src/star_tree/query.rs`. Implement `StarTreeQuerier` that takes a deserialized `StarTreeIndex` and answers queries:
- `query(predicates, group_by_dims, agg_funcs)` → `RecordBatch`
- Tree traversal: match predicates against dimension values, follow star nodes for non-filtered non-grouped dimensions, collect aggregated_doc_ids
- Index into aggregated RecordBatch to extract pre-computed values
- Decode dimension dictionaries back to string values in the output

**Files**: `src/star_tree/query.rs` (new), `src/star_tree/mod.rs` (update)
**Acceptance**: Build star-tree from sample data, query with:
- No predicates, no group-by → single row with total aggregates
- GROUP BY country → one row per country with correct aggregates
- WHERE country='Japan' → filtered result
- WHERE country='Japan' GROUP BY city → filtered + grouped

### Task 7: DataFusion optimizer rule

Create `src/star_tree/optimizer.rs`. Implement `StarTreeOptimizer` as a DataFusion `OptimizerRule`:
1. Pattern-match logical plan for Aggregate → optional Filter → TableScan
2. Check if table has star-tree config (via table metadata)
3. Verify all aggregate functions, GROUP BY columns, and filter columns are covered
4. If match: rewrite to a custom `StarTreeScan` logical node
5. Implement corresponding `StarTreeExec` physical execution plan that loads and queries the star-tree

**Files**: `src/star_tree/optimizer.rs` (new), `src/star_tree/mod.rs` (update)
**Acceptance**: Integration test: register a table with star-tree segments in DataFusion, run a matching aggregation query, verify it returns correct results. Run a non-matching query, verify it falls back to Parquet scan.

### Task 8: Wire into segment writer and REPL

Update `write_segment()` to check if the table has a `star_tree_config` and build the star-tree after writing `data.parquet`. Add REPL command `.star_tree <table_name> <json_config>` to set the star-tree config on a table. Update `SegmentTable` to pass star-tree index paths to the query planning layer. Register `StarTreeOptimizer` with the DataFusion session context on startup.

**Files**: `src/segment.rs` (modify), `src/main.rs` (modify), `src/table_provider.rs` (modify), `src/schema_provider.rs` (modify)
**Acceptance**: End-to-end test: load CSV data → configure star-tree → load more data (triggers star-tree build) → run aggregation query → verify results come from star-tree (check timing or plan inspection). Verify `.star_tree` command persists config in catalog.
