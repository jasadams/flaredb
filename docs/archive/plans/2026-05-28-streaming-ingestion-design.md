# Streaming Ingestion Design

## Summary

Real-time streaming ingestion from Kafka/Redpanda into rust-olap. Rows arrive from Kafka, get buffered in mutable in-memory Arrow segments that are immediately queryable, and periodically flush to immutable Parquet segments on disk. Recovery on crash uses Kafka as the WAL — rewind to the last committed offset and replay.

## Goals

1. Consume from one or more Kafka topics into rust-olap tables
2. Mutable in-memory segments are queryable via SQL immediately on arrival
3. Automatic flush to immutable Parquet segments on row count or time threshold
4. Crash recovery by replaying from Kafka (Kafka-as-WAL)
5. Zero data loss — offsets committed only after Parquet is durably written

## Non-Goals (This Phase)

- Consumer groups / multi-instance consumption (single-node first)
- Upsert / dedup / primary key semantics
- Backpressure / rate limiting
- Schema evolution on the stream
- Star-tree index construction during flush (separate future work)
- Exactly-once semantics (we get at-least-once; dedup is a later phase)

## Architecture Overview

```
Kafka Topic
    │
    ▼
┌─────────────────────────────────────────────┐
│  IngestionTask (one per topic-partition)     │
│                                             │
│  KafkaConsumer ──► Deserializer ──► rows     │
│                                     │       │
│                              ┌──────▼─────┐ │
│                              │  Mutable    │ │
│                              │  Segment    │ │
│                              │ (Arrow RBs) │ │
│                              └──────┬─────┘ │
│                                     │       │
│                     threshold hit?  │       │
│                           ┌─────────▼─────┐ │
│                           │   Flush:      │ │
│                           │   sort + write│ │
│                           │   Parquet     │ │
│                           │   + commit    │ │
│                           │   offset      │ │
│                           └───────────────┘ │
└─────────────────────────────────────────────┘
```

## Key Design Decisions

### 1. One IngestionTask per topic-partition

Each Kafka partition maps to one `IngestionTask` running as a tokio task. This mirrors Pinot's `RealtimeSegmentDataManager` — one per partition. No locking between partitions; each task owns its mutable segment exclusively.

### 2. Mutable segment = Vec<RecordBatch>

The mutable segment holds rows as a `Vec<RecordBatch>` in memory. Each batch of rows decoded from Kafka gets appended as a new `RecordBatch`. This is simple, zero-copy friendly, and DataFusion can query `RecordBatch` vectors natively via `MemTable`.

No dictionary-encoded query pipeline for now — we rely on Arrow's native columnar execution. Optimize later if profiling shows it matters.

### 3. Kafka-as-WAL recovery (no local WAL)

**We do not write a WAL.** Kafka's log IS the WAL — it already durably stores every message with ordering guarantees. We only write a single bookmark file (`offsets.json`) that records "I've durably committed everything up to this offset." This file is NOT a WAL:
- A WAL writes every incoming row to local disk before processing (per-row I/O)
- Our checkpoint writes once per flush (~every 60s or 100K rows), just a few bytes of JSON

On crash:
1. Read the offset checkpoint: `{data_dir}/tables/{table}/offsets.json`
2. For each partition, seek the Kafka consumer to the last committed offset
3. Replay from there — rows re-ingested into fresh mutable segments
4. The checkpoint is updated atomically (temp + rename) only after Parquet flush succeeds

Worst-case recovery replays at most one segment's worth of data from Kafka (default ~100K rows or 60 seconds). The tradeoff vs a local WAL: recovery reads from Kafka over the network instead of local disk, but we avoid per-row disk writes during normal operation — a significant throughput win.

### 4. Flush triggers (inspired by Pinot)

A mutable segment flushes when ANY of these conditions are met:
- **Row count**: `num_rows >= max_rows_per_segment` (default: 100,000)
- **Time**: `elapsed >= max_segment_duration` (default: 60 seconds)
- **Manual**: `.flush <table_name>` REPL command

Pinot also supports index-capacity-based triggers and force-commit from the controller. We skip those for now.

### 5. Flush is non-blocking to queries

During flush:
1. The current mutable segment is "frozen" — a new empty mutable segment is swapped in
2. The frozen segment is flushed to Parquet in a background tokio task
3. Queries see both the frozen segment (still in memory) and the new mutable segment
4. Once Parquet is written and catalog updated, the frozen segment is dropped from memory

This mirrors Pinot's pattern: "mutable segment is never modified — a new immutable segment is built from it, allowing queries to continue."

### 6. Deserialization: JSON first

Kafka messages are deserialized as JSON initially (most common format). The deserializer is pluggable — Avro, Protobuf, CSV can be added later. Schema is validated against the table's Arrow schema; mismatched rows are logged and skipped.

## Components

### 1. Ingestion Config (`src/ingestion/config.rs`)

```rust
pub struct IngestionConfig {
    pub kafka_brokers: String,          // "localhost:9092"
    pub topic: String,                  // "events"
    pub table_name: String,             // target table name
    pub group_id: String,               // consumer group ID
    pub max_rows_per_segment: usize,    // default: 100_000
    pub max_segment_duration: Duration, // default: 60s
    pub format: MessageFormat,          // JSON, (future: Avro, Protobuf)
}

pub enum MessageFormat {
    Json,
}
```

Configured via REPL command:
```
.ingest <topic> <table_name> --brokers localhost:9092 --format json
```

Or via a table config file in future phases.

### 2. Mutable Segment (`src/ingestion/mutable_segment.rs`)

```rust
pub struct MutableSegment {
    schema: SchemaRef,
    batches: RwLock<Vec<RecordBatch>>,
    num_rows: AtomicUsize,
    created_at: Instant,
    partition: i32,
    start_offset: i64,
    latest_offset: AtomicI64,
}
```

Responsibilities:
- Accept decoded rows as `RecordBatch` and append to internal buffer
- Track row count and latest Kafka offset
- Provide read access for queries via `RecordBatch` snapshot
- Freeze: return owned batches and reset to empty

#### Concurrency model — why each primitive exists

There are exactly **two concurrent actors** accessing a `MutableSegment`:
1. **The ingestion task** (one per partition) — writes rows
2. **Query execution threads** (via DataFusion) — reads rows for scan

This is a classic single-writer / multiple-reader pattern:

- **`RwLock<Vec<RecordBatch>>`**: Protects the batch list. The ingestion task takes a write lock to append a new `RecordBatch` (fast — just a `Vec::push`). Query threads take a read lock to snapshot the current batches. Write lock is held for microseconds so reader starvation is not a concern.

- **`AtomicUsize` for `num_rows`**: The ingestion task increments this after each append. The flush trigger check reads it without acquiring the `RwLock` — this avoids taking a lock on every flush-trigger check (which happens on every Kafka poll). Relaxed ordering is sufficient because the flush trigger is a threshold, not an exact boundary.

- **`AtomicI64` for `latest_offset`**: Same pattern — updated by the ingestion task, read by the checkpoint writer. Avoids locking just to read an offset value.

- **`freeze()` semantics**: Takes a write lock, swaps the internal `Vec<RecordBatch>` with an empty one, and returns the old vec. This is the only operation that "blocks" readers, and it completes in nanoseconds (pointer swap). After freeze, the ingestion task immediately starts writing to the new empty buffer. The frozen batches are consumed by the flush task.

**No cross-partition locking**: Each partition has its own `MutableSegment`. Partition 0's ingestion task never contends with partition 1's. The only shared state across partitions is the `Catalog` (locked only during flush to add a new segment).

### 3. MutableTableProvider (`src/ingestion/mutable_table_provider.rs`)

```rust
pub struct MutableTableProvider {
    schema: SchemaRef,
    mutable_segments: Arc<RwLock<Vec<Arc<MutableSegment>>>>,
    immutable_table: Arc<dyn TableProvider>,  // the existing SegmentTable
}
```

Implements `TableProvider`:
- `scan()` unions the immutable Parquet segments (via existing `SegmentTable`) with in-memory `RecordBatch` data from all active mutable segments
- Both contribute partitions to the same execution plan
- DataFusion handles the union transparently

This replaces `SegmentTable` as the registered table provider for tables that have active ingestion.

### 4. IngestionTask (`src/ingestion/task.rs`)

```rust
pub struct IngestionTask {
    config: IngestionConfig,
    mutable_segment: Arc<MutableSegment>,
    catalog: Arc<RwLock<Catalog>>,
    data_dir: PathBuf,
}
```

Main loop (runs as a tokio::spawn task):
```
loop {
    1. Poll Kafka for messages (batch of up to 1000)
    2. Deserialize each message → GenericRow
    3. Convert batch of rows → RecordBatch
    4. Append RecordBatch to MutableSegment
    5. Check flush triggers:
       - num_rows >= max_rows_per_segment?
       - elapsed >= max_segment_duration?
    6. If trigger hit:
       a. Freeze current MutableSegment (swap in new empty one)
       b. Sort frozen batches by sort key (if configured)
       c. Write Parquet to {data_dir}/tables/{table}/{segment_id}/data.parquet
       d. Update catalog with new SegmentMetadata
       e. Save catalog.json atomically
       f. Write offset checkpoint atomically
       g. Drop frozen segment from memory
}
```

### 5. Offset Checkpoint (`src/ingestion/checkpoint.rs`)

```rust
pub struct OffsetCheckpoint {
    pub partitions: HashMap<i32, i64>,  // partition → committed offset
}
```

Stored as `{data_dir}/tables/{table_name}/offsets.json`:
```json
{
  "topic": "events",
  "partitions": {
    "0": 1584302,
    "1": 982111
  },
  "last_updated": "2026-05-28T14:30:00Z"
}
```

Written atomically (temp + rename) only after Parquet segment is confirmed on disk.

### 6. Deserializer (`src/ingestion/deserialize.rs`)

Converts raw Kafka message bytes → Arrow `RecordBatch` using the table's schema.

For JSON format:
1. Parse each message as `serde_json::Value`
2. Extract fields matching the table schema
3. Build Arrow arrays column-by-column
4. Construct `RecordBatch`

Rows that fail to parse or don't match the schema are counted and logged (not fatal).

## Data Flow

### Ingestion Startup
```
.ingest events_topic events --brokers localhost:9092
    │
    ├─ 1. Validate table "events" exists in catalog (with schema)
    ├─ 2. Load offset checkpoint from offsets.json (if exists)
    ├─ 3. Create rdkafka consumer, assign partitions
    ├─ 4. Seek each partition to checkpoint offset (or earliest)
    ├─ 5. Create MutableSegment per partition
    ├─ 6. Replace SegmentTable with MutableTableProvider in DataFusion
    ├─ 7. Spawn IngestionTask per partition
    └─ 8. Print "Ingesting from events_topic into events (partitions: [0, 1, 2])"
```

### Query During Ingestion
```
SELECT COUNT(*) FROM events WHERE timestamp > '2026-05-28'
    │
    ├─ DataFusion resolves "events" → MutableTableProvider
    ├─ MutableTableProvider.scan() builds plan:
    │   ├─ ParquetScan(segment_001/data.parquet)  ← immutable segments
    │   ├─ ParquetScan(segment_002/data.parquet)
    │   ├─ MemoryScan(partition_0 batches)         ← mutable segments
    │   ├─ MemoryScan(partition_1 batches)
    │   └─ Union
    ├─ DataFusion applies FilterExec + AggregateExec
    └─ Results include both historical and real-time data
```

### Crash Recovery
```
rust-olap restarts after crash
    │
    ├─ 1. Load catalog.json — all committed Parquet segments are intact
    ├─ 2. Load offsets.json for each table with ingestion config
    ├─ 3. Any data between last checkpoint and crash is lost in memory
    ├─ 4. Resume ingestion from checkpointed offsets
    ├─ 5. Kafka replays messages from checkpoint → present
    └─ 6. Data is fully recovered (at-least-once)
```

## REPL Commands

New commands:
- `.ingest <topic> <table_name> [--brokers host:port] [--format json] [--max-rows N] [--max-duration Ns]` — start ingestion
- `.stop <table_name>` — stop ingestion for a table (flush current segment first)
- `.flush <table_name>` — force-flush mutable segments to Parquet
- `.status` — show ingestion status (active tasks, rows/sec, mutable segment sizes)

## Dependencies

New crate:
- `rdkafka` — Kafka consumer (C FFI via librdkafka, approved exception to pure-Rust policy)

Already present:
- `serde_json` — JSON message deserialization
- `chrono` — timestamps
- `tokio` — async runtime for ingestion tasks

## Risks & Mitigations

| Risk | Mitigation |
|------|-----------|
| rdkafka C dependency complicates builds | Use `rdkafka/cmake-build` feature for vendored librdkafka build |
| Memory pressure from large mutable segments | Configurable row/time thresholds; default 100K rows or 60s keeps segments small |
| Slow flush blocks ingestion | Freeze + swap pattern means ingestion continues into new segment during flush |
| Schema mismatch between Kafka messages and table | Log and skip bad rows; count errors for monitoring |
| Offset checkpoint lost (disk failure) | Kafka replay from earliest — may re-ingest data (at-least-once is acceptable) |
| Query latency spike during flush | Frozen segment remains in memory and queryable until Parquet write completes |

## Future Extensions (Not This Phase)

- **Upsert / dedup**: Primary key tracking in mutable segment, merge-on-read for immutable segments
- **Avro / Protobuf deserialization**: Pluggable deserializer interface with schema registry support
- **Backpressure**: Pause Kafka consumption when memory usage exceeds threshold
- **Multi-node consumption**: Partition assignment via consumer groups across instances
- **Exactly-once ingestion**: Transactional offset commits tied to Parquet writes
- **Sort key configuration**: Per-table sort order applied during flush for better compression and query performance
- **Ingestion config persistence**: Store ingestion configs in catalog so they auto-resume on restart
