# Architecture

## Overview

rust-olap is a single-binary columnar OLAP database. The positioning: **Redpanda is to Kafka as rust-olap is to Apache Pinot.** It delivers Pinot's capabilities (low-latency OLAP, star-tree pre-aggregation indexing, real-time + historical segment queries) without the operational complexity (ZooKeeper, Helix, multiple JVM services).

Built on Apache Arrow (columnar memory format), DataFusion (SQL engine), and Parquet (on-disk format). The star-tree index, segment management, ingestion layer, and background indexer are built from scratch.

## System Diagram

```
+---------------------------------------------------------------------+
|                          REPL (main.rs)                              |
|  .load  .ingest  .stop  .flush  .index set/drop/status  .quit       |
|  <SQL queries>                                                       |
+------+----------+----+---------------+---------------+--------------+
       |          |    |               |               |
       v          v    |               v               v
+-----------+ +--------+------+ +----------+ +---------------------+
|  Segment  | |  Ingestion    | | Indexer  | |  DataFusion Query   |
|  Writer   | |  Pipeline     | |          | |     Engine          |
+-----------+ +---------------+ +----------+ +---------------------+
|write_     | |IngestionTask  | |Background| | SessionContext      |
|segment    | | (Kafka ->     | | Indexer  | |       |             |
| (CSV/Parq | |  MutableSeg   | | (Build/  | |       v             |
|  -> Parq) | |  -> flush)    | |  Rebuild/| | +-----------+       |
|           | |               | |  Delete) | | | Optimizer |       |
|build_star | |flush_batches  | |          | | | (thin     |       |
|tree_for_  | | (+ inline     | | submit() | | |  rule)    |       |
|segment    | |  star-tree)   | | drain()  | | +-----------+       |
| (atomic   | |               | | cancel() | |       |             |
|  .tmp ->  | |               | |          | |       v             |
|  rename)  | |               | |          | | +-----------+       |
+-----------+ +---------------+ +----------+ | | Planner   |       |
                                              | | (resolves |       |
                                              | |  segments)|       |
                                              | +-----------+       |
                                              |       |             |
                                              |       v             |
                                              | +-----------+       |
                                              | |  Exec     |       |
                                              | | seg.query()|      |
                                              | | reaggreg() |      |
                                              | +-----------+       |
                                              +----------+----------+
                                                         |
                    +------------------------------------+--------+
                    |                    |                        |
                    v                    v                        v
     +---------------------+ +---------------------+ +----------------+
     |  ParquetSegment     | |  ParquetSegment     | | MutableSegment |
     |  (indexed)          | |  (unindexed)        | | (in-memory)    |
     +---------------------+ +---------------------+ +----------------+
     | can_use_index: true | | can_use_index: false| | can_use_idx:   |
     |                     | |                     | |  always false  |
     | query():            | | query():            | |                |
     |  load startree.idx  | |  read data.parquet  | | query():       |
     |  StarTreeQuerier    | |  DataFusion agg     | |  snapshot()    |
     |  -> pre-agg batch   | |  -> pre-agg batch   | |  aggregate     |
     +---------------------+ +---------------------+ +----------------+
              |                         |                     |
              +------------+------------+                     |
                           |                                  |
  All return same shape:   |                                  |
  RecordBatch with         |                                  |
  [GROUP BY cols] +        |                                  |
  [metric cols]            |                                  |
  pre-aggregated           |                                  |
  within segment           |                                  |
                           v                                  |
+--------------------------------------------------------------+
|                      Segment Trait                             |
|                   (src/segment_query.rs)                      |
|                                                               |
|  trait Segment: Send + Sync {                                 |
|      fn query(&self, req: &AggregationRequest) -> Result<RB>; |
|      fn can_use_index(&self, req: &AggregationRequest) -> bool;|
|  }                                                            |
|                                                               |
|  fn reaggregate(batches, request) -> Result<RecordBatch>      |
|    Groups by key cols, merges metrics per function             |
+--------------------------------------------------------------+
```

## Module Structure

```
src/
  lib.rs                 -- public module declarations
  main.rs                -- REPL, command handlers, startup/recovery

  catalog.rs             -- persistent metadata (catalog.json)
  indexer.rs             -- background index build/rebuild/delete
  segment.rs             -- segment writing (CSV/Parquet -> Parquet)
  segment_query.rs       -- Segment trait, AggregationRequest types
  parquet_segment.rs     -- Segment impl for immutable Parquet segments
  table_provider.rs      -- DataFusion TableProvider for immutable segments
  schema_provider.rs     -- DataFusion SchemaProvider (table registry)

  star_tree/
    mod.rs               -- re-exports StarTreeConfig
    config.rs            -- StarTreeConfig, validation, config_hash()
    builder.rs           -- StarTreeBuilder (RecordBatch -> StarTreeIndex)
    format.rs            -- binary file format (read/write startree.idx)
    query.rs             -- StarTreeQuerier (index -> pre-agg results)
    optimizer.rs         -- DataFusion optimizer rule + plan nodes
    aggregate.rs         -- aggregation computation helpers
    dictionary.rs        -- dimension value encoding

  ingestion/
    mod.rs               -- sub-module declarations
    config.rs            -- IngestionConfig (Kafka connection params)
    task.rs              -- IngestionTask (Kafka consumer loop)
    mutable_segment.rs   -- MutableSegment (in-memory write buffer)
    mutable_table_provider.rs -- unions mutable + immutable for queries
    flush.rs             -- flush to Parquet (+ inline star-tree build)
    checkpoint.rs        -- Kafka offset checkpointing
    deserialize.rs       -- JSON message -> RecordBatch
```

## Data Flow

### Load Path (batch)

```
.load cities.csv cities
  -> segment::write_segment()
     -> creates {data_dir}/tables/cities/{ulid}/data.parquet
     -> returns (SchemaRef, SegmentMetadata)
  -> catalog.add_segment()
  -> if table has star_tree_config:
       submit Build job to BackgroundIndexer
```

### Ingestion Path (streaming)

```
.ingest clicks-topic clickstream
  -> IngestionTask::start()
     -> Kafka StreamConsumer assigned to partition 0
     -> loop:
          recv message -> deserialize JSON -> RecordBatch
          append to MutableSegment
          if row_count >= threshold or time elapsed:
            freeze() -> flush_batches()
              -> write data.parquet
              -> if star_tree_config: build startree.idx inline (spawn_blocking)
              -> catalog.add_segment() with index metadata
              -> save offset checkpoint
```

### Indexing Path (background)

```
.index cities set '{...}'
  -> parse + validate StarTreeConfig
  -> compute config_hash()
  -> save config to catalog
  -> scan segments: compare index_config_hash vs new hash
     -> missing/mismatched -> queue Build/Rebuild job
     -> matching -> skip
  -> submit jobs to BackgroundIndexer

BackgroundIndexer loop:
  -> pop IndexJob from queue
  -> Build/Rebuild:
       build_star_tree_for_segment(segment_dir, config)
         -> read data.parquet -> StarTreeBuilder::build() -> write startree.idx
       catalog.update_segment_index(hash, size, timestamp)
  -> Delete:
       remove startree.idx file
       catalog.clear_segment_index()
```

### Query Path

```
SELECT country, SUM(population) FROM cities
WHERE device = 'mobile' GROUP BY country

1. DataFusion parses SQL -> LogicalPlan:
   Aggregate(group=[country], aggr=[SUM(pop)])
     Filter(device = 'mobile')
       TableScan(cities)

2. Optimizer rewrites -> SegmentQueryNode:
   { group_by: ["country"],
     aggregates: [{col: "pop", fn: Sum}],
     predicates: [{col: "device", val: "mobile"}] }

3. Planner resolves table -> segments:
   [ParquetSeg1(indexed), ParquetSeg2(unindexed), MutableSeg3]

4. Exec calls query() on each:
   Seg1 -> star-tree lookup  -> ("DE", 500)  ("US", 1200)
   Seg2 -> Parquet scan+agg  -> ("DE", 300)  ("JP", 800)
   Seg3 -> memory scan+agg   -> ("US", 100)

5. reaggregate():
   ("DE", 800)  ("JP", 800)  ("US", 1300)
```

### Startup Recovery

```
main()
  -> Catalog::load(data_dir)
  -> BackgroundIndexer::start()
  -> recover_indexes():
       for each table with star_tree_config:
         compute config_hash
         for each segment:
           clean up orphaned .tmp files
           if hash missing/mismatched or .startree file missing:
             queue Build job
  -> recover_ingestions():
       for each table with ingestion_config:
         load offset checkpoint
         resume IngestionTask from checkpoint
  -> REPL loop
```

## Key Abstractions

### Catalog (source of truth)

Persisted as `catalog.json`. All mutations followed by `save()`. Atomic writes via tmp + rename.

```
Catalog
  tables: HashMap<String, TableMetadata>

TableMetadata
  schema: SchemaRef
  segments: Vec<SegmentMetadata>
  star_tree_config: Option<StarTreeConfig>
  ingestion_config: Option<IngestionConfig>

SegmentMetadata
  id: String (ULID)
  row_count, size_bytes, created_at
  index_config_hash: Option<String>     -- SHA-256 of config used to build
  index_size_bytes: Option<u64>
  indexed_at: Option<DateTime<Utc>>
```

### Segment Trait (query abstraction)

The segment decides how to answer a query. The optimizer and execution engine never reach into segment internals.

```rust
trait Segment: Send + Sync {
    fn query(&self, request: &AggregationRequest) -> Result<RecordBatch>;
    fn can_use_index(&self, request: &AggregationRequest) -> bool;
}
```

Implementations:
- `ParquetSegment` -- star-tree if available, Parquet scan if not
- `MutableSegment` -- aggregates in-memory data

### BackgroundIndexer (async job queue)

Runs as a tokio task. Processes Build/Rebuild/Delete jobs sequentially. Updates catalog after each job.

```
submit(jobs) -> queue jobs, update total counter
start()      -> spawn background loop
shutdown()   -> signal stop, drain queue, await
status()     -> snapshot of pending/completed/total
cancel_jobs_for_table(name) -> remove pending jobs for a table
pending_for_table(name)     -> count pending jobs for a table
```

### StarTreeConfig (index configuration)

```rust
StarTreeConfig {
    dimensions_split_order: Vec<String>,  // split order matters
    metric_aggregations: Vec<MetricAggregation>,
    max_leaf_records: usize,              // leaf node threshold
}
```

`config_hash()` produces a deterministic SHA-256 for change detection. When the hash changes, all segments are queued for rebuild.

## Abstraction Boundaries

| Component | Knows about | Does NOT know about |
|-----------|-------------|---------------------|
| Optimizer | SQL patterns (Aggregate, Filter, TableScan), AggregationRequest shape, StarTreeConfig (coverage checks) | Files, indexes, segments, how queries are answered |
| Planner | table_name -> Vec\<dyn Segment\>, Catalog | How segments answer queries |
| Exec | Segment trait (query method), reaggregate() | Star-tree, Parquet, memory internals |
| ParquetSegment | startree.idx format, data.parquet via DataFusion, StarTreeQuerier | Other segments, optimizer, REPL |
| MutableSegment | In-memory RecordBatches, DataFusion local aggregate | Disk, indexes, optimizer |
| BackgroundIndexer | IndexJob queue, build_star_tree_for_segment(), Catalog | Query path, optimizer, REPL commands |

## Disk Layout

```
{data_dir}/
  catalog.json                          -- metadata (atomic writes)
  tables/
    {table_name}/
      offsets.json                      -- Kafka offset checkpoint
      {segment_id}/                     -- one dir per immutable segment
        data.parquet                    -- columnar data (always present)
        startree.idx                    -- pre-aggregation index (if indexed)
        startree.idx.tmp                -- in-flight build (cleaned on startup)
```

## Crash Safety

| Crash point | Recovery |
|-------------|----------|
| After config saved, before indexing starts | Startup recovery detects stale segments, queues Build jobs |
| During index build (writing .tmp) | Orphaned .tmp cleaned on startup; segment queued for rebuild |
| After .startree written, before catalog updated | Hash mismatch on startup triggers rebuild (overwrites file) |
| After catalog updated | Fully consistent, no recovery needed |
| During delete (file removed, catalog not updated) | Catalog still has metadata but file missing; query falls back to Parquet |

Key invariant: **the catalog is always the source of truth.** Sidecar files without catalog entries are ignored. Catalog entries without sidecar files trigger rebuilds.

## DataFusion Integration Points

1. **SchemaProvider** (`OlapSchema`) -- registers tables with DataFusion's catalog system
2. **TableProvider** (`SegmentTable`, `MutableTableProvider`) -- implements `scan()` for raw column reads
3. **OptimizerRule** (`StarTreeOptimizer`) -- rewrites `Aggregate(TableScan)` to custom plan nodes
4. **ExtensionPlanner** (`StarTreePlanner`) -- converts custom logical nodes to physical execution plans
5. **ExecutionPlan** (`StarTreeExec` / future `SegmentQueryExec`) -- executes segment queries and re-aggregation

## Dependencies

All pure Rust except `rdkafka` (approved FFI exception for Kafka client).

| Crate | Purpose |
|-------|---------|
| `datafusion` | SQL engine, query planning, Parquet I/O |
| `arrow` (via datafusion) | Columnar memory format |
| `tokio` | Async runtime |
| `serde` / `serde_json` | Catalog serialization |
| `sha2` | Config hash for change detection |
| `chrono` | Timestamps |
| `ulid` | Segment ID generation |
| `rdkafka` | Kafka consumer (FFI) |
| `clap` | CLI argument parsing |
| `rustyline` | REPL line editing |
| `anyhow` | Error handling |
