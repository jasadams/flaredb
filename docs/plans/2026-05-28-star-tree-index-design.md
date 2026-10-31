# Star-Tree Pre-Aggregation Index Design

## Summary

A star-tree pre-aggregation index built per-segment at write time, stored as `startree.idx` alongside `data.parquet`. Pre-computes user-configured aggregations (SUM, COUNT, MIN, MAX) across configurable dimensions, enabling aggregation queries to return results from pre-computed values instead of scanning raw Parquet data. A DataFusion optimizer rule detects matching queries and rewrites plans to read from the star-tree.

## Background

Star-tree is Apache Pinot's core indexing innovation. It pre-computes aggregations at every combination of dimension values during segment creation, organized as a tree where each level represents a dimension. A special "star" node at each level aggregates across ALL values for that dimension. At query time, the engine walks the tree matching predicates and group-by columns, returning pre-computed results in microseconds.

Reference implementation: `~/repos/pinot/pinot-segment-local/src/main/java/org/apache/pinot/segment/local/startree/v2/builder/BaseSingleTreeBuilder.java`

## Goals

1. Pre-compute configured aggregations at segment write time
2. Answer matching aggregation queries without scanning raw Parquet data
3. Fall back transparently to Parquet scan for non-matching queries
4. Keep the index compact (1-5% of raw data size)

## Non-Goals (This Phase)

- HyperLogLog / COUNT(DISTINCT) support (follow-up)
- Multiple star-trees per segment (design supports it, implement one)
- Off-heap construction for very large segments
- Real-time/mutable segment star-trees (built only on sealed segments)
- AVG support (can be derived from SUM/COUNT at query time)

## Configuration

Per-table star-tree config stored in `catalog.json` as part of `TableMetadata`. Only the aggregations declared in the config are pre-computed and stored.

```json
{
  "star_tree_config": {
    "dimensions_split_order": ["country", "city"],
    "metric_aggregations": [
      {"column": "revenue", "functions": ["SUM", "COUNT"]},
      {"column": "*", "functions": ["COUNT"]}
    ],
    "max_leaf_records": 10000
  }
}
```

- `dimensions_split_order`: Ordered list of dimension columns to split on. High-filter-frequency dimensions first.
- `metric_aggregations`: Column + function pairs to pre-compute. Only these are stored. A query for an unlisted function falls back to Parquet scan.
- `max_leaf_records`: Threshold for leaf size. Nodes with fewer records than this become leaves. Default: 10,000. Controls trade-off between tree depth and index size.

If `star_tree_config` is absent from a table, no star-tree is built for its segments.

## Directory Layout

```
{segment_id}/
  data.parquet        ← raw columnar data (existing)
  startree.idx        ← star-tree index (new, optional)
```

## File Format: startree.idx

```
┌─────────────────────────────────────┐
│ Header                              │
│  magic: u64 (0x5354_4152_5452_4545) │  "STARTREE" in hex
│  version: u32 (1)                   │
│  num_dimensions: u32                │
│  num_nodes: u32                     │
│  num_aggregated_records: u32        │
│  dimensions_offset: u64             │  offset to dimension dictionaries section
│  nodes_offset: u64                  │  offset to tree nodes section
│  records_offset: u64                │  offset to aggregated records section
├─────────────────────────────────────┤
│ Dimension Dictionaries              │
│  For each dimension:                │
│    name_len: u32                    │
│    name: [u8; name_len]             │
│    num_values: u32                  │
│    For each value:                  │
│      value_len: u32                 │
│      value: [u8; value_len]         │
├─────────────────────────────────────┤
│ Metric Specs                        │
│  num_metrics: u32                   │
│  For each metric:                   │
│    column_name_len: u32             │
│    column_name: [u8]                │
│    function: u8 (0=SUM,1=COUNT,     │
│                   2=MIN,3=MAX)      │
├─────────────────────────────────────┤
│ Tree Nodes (BFS order)              │
│  [node_0: 28 bytes]                 │
│  [node_1: 28 bytes]                 │
│  ...                                │
│  [node_N: 28 bytes]                 │
│                                     │
│  Per node (7 × i32):                │
│    dimension_id                     │
│    dimension_value (-1 = star)      │
│    start_doc_id                     │
│    end_doc_id                       │
│    aggregated_doc_id                │
│    first_child_id (-1 = leaf)       │
│    last_child_id                    │
├─────────────────────────────────────┤
│ Aggregated Records                  │
│  Arrow IPC RecordBatch              │
│  Columns:                           │
│    dim_0: Int32 (dict-encoded val)  │
│    dim_1: Int32 (dict-encoded val)  │
│    ...                              │
│    metric_0: Float64/Int64          │
│    metric_1: Float64/Int64          │
│    ...                              │
└─────────────────────────────────────┘
```

Node structure (28 bytes, matching Pinot):
- `dimension_id`: Which dimension level this node represents
- `dimension_value`: Dictionary-encoded value at this node (-1 = star/wildcard = aggregate of all values)
- `start_doc_id` / `end_doc_id`: Range of records in the aggregated RecordBatch belonging to this subtree
- `aggregated_doc_id`: Single record in the aggregated RecordBatch containing the pre-computed aggregate for this node
- `first_child_id` / `last_child_id`: BFS node IDs of children (-1 = leaf)

## Construction Algorithm

Follows Pinot's `BaseSingleTreeBuilder` adapted for Arrow:

### Phase 1: Sort and aggregate raw records

1. Read `data.parquet` into Arrow `RecordBatch`es
2. Sort all rows by the dimension split order (lexicographic sort on dimension columns)
3. Iterate sorted rows, merging consecutive rows with identical dimension values:
   - For each metric: apply the configured aggregation function(s)
   - Output one aggregated row per unique dimension combination
4. Store aggregated rows in a Vec (the "star-tree document table")

### Phase 2: Build tree structure

Recursive algorithm starting from root:

```
build_tree(node, start_doc, end_doc, dimension_level):
  if dimension_level == num_dimensions:
    return  // leaf level reached

  // Group records by the current dimension value
  children = group records [start_doc..end_doc] by dimension[dimension_level]
  create one child node per distinct value

  // Create star node if >1 children
  if children.len() > 1:
    star_records = copy [start_doc..end_doc]
    set dimension[dimension_level] = STAR in all star_records
    sort star_records by remaining dimensions
    aggregate consecutive identical rows
    append to document table
    create star child node pointing to star_records range

  // Recurse into children that exceed max_leaf_records
  for each child:
    if child.record_count > max_leaf_records:
      build_tree(child, child.start_doc, child.end_doc, dimension_level + 1)
```

### Phase 3: Create aggregated documents per node

Bottom-up traversal:

```
create_aggregated_doc(node):
  if node is leaf:
    aggregate all records [start_doc..end_doc]
    append result to document table
    node.aggregated_doc_id = new_doc_id
  else:
    if node has star child:
      node.aggregated_doc_id = star_child.aggregated_doc_id
    else:
      aggregate all children's aggregated docs
      append result to document table
      node.aggregated_doc_id = new_doc_id
```

### Phase 4: Serialize

1. Dictionary-encode all dimension values (string → integer mapping)
2. Build aggregated RecordBatch with dimension (Int32) and metric columns
3. Serialize tree nodes in BFS order (28 bytes each)
4. Write Arrow IPC for the aggregated RecordBatch
5. Write header with offsets
6. Atomic write to `startree.idx`

## Query Integration

### Optimizer rule: `StarTreeOptimizer`

A DataFusion `OptimizerRule` that runs during logical plan optimization:

1. Pattern-match the logical plan for: `Aggregate(Filter?(Scan(table)))`
2. Check if the table has segments with star-tree indexes
3. For each aggregate function in the plan, check if it's in the star-tree config
4. For each GROUP BY column, check if it's in the star-tree dimensions
5. For each WHERE predicate, check if it's on a star-tree dimension
6. If ALL checks pass → rewrite to `StarTreeScan` logical node
7. If ANY check fails → leave the plan unchanged (Parquet scan)

### Star-tree query execution

When a query matches:

1. Load `startree.idx` — deserialize tree nodes and Arrow IPC RecordBatch
2. Walk the tree matching query predicates:
   - For filtered dimensions: follow children matching the filter value
   - For GROUP BY dimensions: follow all non-star children
   - For non-filtered, non-grouped dimensions: follow the star node
3. Collect `aggregated_doc_id` from matching nodes
4. Index into the aggregated RecordBatch to get pre-computed values
5. Return as a DataFusion `RecordBatch`

### What queries match vs fall back

| Query Pattern | Star-Tree? | Why |
|---|---|---|
| `SELECT SUM(revenue) FROM t` | Yes | All aggs in config, no filters |
| `SELECT country, SUM(revenue) FROM t GROUP BY country` | Yes | GROUP BY on dimension, agg in config |
| `SELECT SUM(revenue) FROM t WHERE country='US'` | Yes | Filter on dimension, agg in config |
| `SELECT AVG(revenue) FROM t` | No | AVG not in config (derive from SUM/COUNT later) |
| `SELECT MAX(revenue) FROM t` | Only if MAX(revenue) in config | Must match exact function+column |
| `SELECT SUM(revenue) FROM t WHERE status='active'` | No | `status` not in dimensions |
| `SELECT * FROM t WHERE country='US'` | No | Not an aggregation query |

## Components

### 1. Star-tree config types (`src/star_tree/config.rs`)
- `StarTreeConfig`: dimensions, metric aggregations, max_leaf_records
- Serde serialization for catalog.json integration
- Validation (dimensions must exist in table schema, metric columns must be numeric)

### 2. Star-tree builder (`src/star_tree/builder.rs`)
- `StarTreeBuilder::new(config, record_batches)` → builds tree in memory
- Sort, aggregate, recursive tree construction, aggregated doc creation
- Returns `StarTreeIndex` (tree nodes + aggregated RecordBatch + dictionaries)

### 3. Star-tree serializer/deserializer (`src/star_tree/format.rs`)
- `StarTreeIndex::write_to(path)` → serialize to `startree.idx`
- `StarTreeIndex::read_from(path)` → deserialize from file
- Binary format read/write with validation (magic number, version check)

### 4. Star-tree query executor (`src/star_tree/query.rs`)
- `StarTreeQuerier::new(index)` → holds deserialized star-tree
- `query(predicates, group_by_dims, aggregate_funcs)` → returns RecordBatch
- Tree traversal algorithm matching predicates and collecting aggregated docs

### 5. DataFusion optimizer rule (`src/star_tree/optimizer.rs`)
- `StarTreeOptimizer` implements DataFusion's `OptimizerRule`
- Pattern-matches Aggregate → Filter? → Scan in logical plans
- Checks query compatibility against star-tree config
- Rewrites to custom `StarTreeScan` logical node

### 6. Integration with existing components
- `segment.rs`: `write_segment()` gains optional star-tree build step
- `catalog.rs`: `TableMetadata` gains optional `star_tree_config` field
- `table_provider.rs`: `SegmentTable` passes star-tree availability to optimizer
- `main.rs`: New `.star_tree <table_name> <config_json>` command to configure

## Data Flow

### Building (at segment write time)
```
.load sales.csv orders
    │
    ├─ write_segment() → data.parquet
    ├─ table has star_tree_config?
    │   ├─ Yes: StarTreeBuilder::build(config, parquet_data)
    │   │       → startree.idx written to segment dir
    │   └─ No:  skip
    └─ update catalog
```

### Querying
```
SELECT country, SUM(revenue) FROM orders GROUP BY country
    │
    ├─ DataFusion parses → logical plan
    ├─ StarTreeOptimizer checks plan against config
    │   ├─ Match: rewrite to StarTreeScan
    │   │   ├─ Load startree.idx from each segment
    │   │   ├─ Walk tree, collect pre-computed results
    │   │   └─ Return RecordBatch (microseconds)
    │   └─ No match: leave as ParquetScan (unchanged)
    └─ Results to user
```

## Future Extensions (Not This Phase)

- **HyperLogLog for COUNT(DISTINCT)**: Add HLL sketch as another aggregation function type, stored as BYTES in the aggregated RecordBatch. Sketches merge up the tree.
- **Multiple star-trees per segment**: Different configs for different query patterns. Format already supports via separate `startree_N.idx` files.
- **Off-heap builder**: Memory-map sorted records instead of holding in memory. Needed for 100M+ row segments.
- **AVG derivation**: Recognize `AVG(x)` as `SUM(x)/COUNT(x)` and rewrite at the optimizer level when both SUM and COUNT are in the config.
- **Partial star-tree match**: Use star-tree for the indexed dimensions and raw scan for the remaining predicates, merging results.
- **Incremental rebuild**: When compacting segments, merge star-trees instead of rebuilding from scratch.

## COUNT(column) artifact compatibility (FLA-191)

Column counts exclude NULL; `COUNT(*)` includes every row. Older star-tree and
cube builders counted every row for both forms. Config coverage alone therefore
cannot certify an existing column-count state.

The v5 star-tree metric-spec encoding reserves function tag `5` for corrected
`COUNT(column)` states. Tag `1` retains its historical meaning: `COUNT(*)`, or an
uncertified legacy column count. The reader retains that distinction even though
both tags expose the same logical Count function. Rewriting a loaded artifact
preserves its legacy tags; serialization never certifies unreconstructed values.
Legacy column-count requests use the shared raw provider unless the storage
snapshot proves the original raw column is nonnullable or every raw row group
reports an exact total null count of zero. This transient evidence is bound to
the selected raw and index generations; it never changes the artifact's legacy
state or its serialized tag. Missing, estimated, or positive null counts cannot
establish the proof. Unrelated `COUNT(*)`, SUM, and HLL states remain eligible.
Newly built column-count states use the index. Direct index queries without a
storage proof reject uncertified column-count states.

This is a forward extension of the v5 metric tag space. Older binaries reject a
file containing tag `5`, including queries for another metric in that file.
Rollback requires retaining compatible old artifacts or rebuilding/removing the
affected derived artifacts for the older binary; there is no transparent downgrade.
The raw data format and format version are unchanged. Config hashes add a semantic
salt only when a non-wildcard Count metric is configured, allowing the existing
indexer to schedule affected rebuilds. The hash is not a query-time capability.

Corrected cubes certify each column-count field with Arrow field metadata
`flaredb.count_column_semantics=non_null_v1`, retained in the Parquet Arrow schema.
Missing metadata identifies a legacy field; an unknown value is an error. Cube
registration explicitly retains Arrow schema metadata instead of DataFusion's
metadata-stripping raw-Parquet default. Every original registered cube schema is
checked before projection or union. This marker
certifies Count only, and makes no claim about legacy NULL behavior of other cube
metrics. Older readers can consume corrected cube numeric states while ignoring
this metadata.

Storage preparation captures capabilities off async workers. To avoid relying on
constructor statistics that may belong to a replaced file, proving a legacy
column count can deliberately read the immutable raw lease's Arrow schema and
Parquet footer. This adds blocking-worker metadata I/O for the legacy column-count
case, but reads no raw rows; it is a refinement of the initial resident-proof
plan. Other aggregate shapes do not incur this proof read. Native eligibility
checks themselves consume resident capabilities without filesystem reads; a
column count is conservatively unindexed until preparation. Async and synchronous
query entry points perform the corresponding preparation.

Cube schema caching uses actual file generation, including inode identity, rather
than its parent directory. Each selected immutable cube snapshot owns its schema,
generation, and file lease. Its path, leases, and transient raw proof travel
together through `CubeIndexInfo`, direct execution, and the batched scan context;
replacing a mutable cache entry cannot retire an already selected input. Each
registered cube table keeps its own proof before union, so one file cannot certify
another file's legacy state. Unknown marker values remain errors even when a raw
nonnull proof is available. Execution validates the artifact it actually reads.
These checks preserve the existing admitted raw provider, validity, resource
admission, and read lifetime.

`CubeIndexInfo` now includes selected lease owners and transient count proofs.
Rust callers constructing this 0.1 API with struct literals must migrate to
`CubeIndexInfo::new(path, dimensions)` or initialize the new fields explicitly.
The constructor supplies no owners or proof and does not certify legacy states.
