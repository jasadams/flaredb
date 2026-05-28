# Streaming Ingestion — Implementation Plan

Reference: [Streaming Ingestion Design](2026-05-28-streaming-ingestion-design.md)

## Task Order

Tasks are ordered by dependency — each builds on the previous.

### Task 1: Add rdkafka dependency and verify build

Add `rdkafka` with the `cmake-build` feature (vendored librdkafka) to `Cargo.toml`. Create `src/ingestion/mod.rs` as a module placeholder. Verify `cargo build` succeeds with the C dependency.

**Files**: `Cargo.toml`, `src/ingestion/mod.rs`, `src/main.rs` (add `mod ingestion`)
**Acceptance**: `cargo build` compiles cleanly with rdkafka linked.

### Task 2: Mutable segment

Create `src/ingestion/mutable_segment.rs`. Implement `MutableSegment` struct that:
- Holds an `Arc<RwLock<Vec<RecordBatch>>>` for in-memory row storage
- Tracks row count via `AtomicUsize` and latest Kafka offset via `AtomicI64`
- Provides `append(batch: RecordBatch)` to add rows
- Provides `snapshot() -> Vec<RecordBatch>` for query-time read access (clone of Arc)
- Provides `freeze() -> Vec<RecordBatch>` that swaps out the internal buffer and returns owned batches
- Records the partition ID, start offset, and creation time

**Files**: `src/ingestion/mutable_segment.rs`
**Acceptance**: Unit tests for append, snapshot (read while writing), freeze (returns data and resets), and row count tracking.

### Task 3: MutableTableProvider

Create `src/ingestion/mutable_table_provider.rs`. Implement `MutableTableProvider` that wraps:
- The existing `SegmentTable` (immutable Parquet segments)
- A list of active `MutableSegment`s

Implements `TableProvider`:
- `scan()` builds a plan that unions Parquet scans from `SegmentTable` with in-memory `MemoryExec` scans from mutable segments
- Projection and filter pushdown pass through to both

**Files**: `src/ingestion/mutable_table_provider.rs`
**Acceptance**: Integration test that creates a `MutableTableProvider` with one Parquet segment and one mutable segment containing different data, runs a SQL query, and gets results from both.

### Task 4: JSON deserializer

Create `src/ingestion/deserialize.rs`. Implement a function that takes:
- A batch of raw Kafka message bytes (`Vec<&[u8]>`)
- The target Arrow schema

And returns a `RecordBatch` by:
1. Parsing each message as `serde_json::Value`
2. Building Arrow arrays column-by-column from the JSON values
3. Handling type coercion (JSON number → Int64/Float64, string → Utf8, etc.)
4. Skipping rows that fail to parse (log + count errors)

**Files**: `src/ingestion/deserialize.rs`
**Acceptance**: Unit tests for: valid JSON batch → correct RecordBatch, mixed valid/invalid rows → partial batch with error count, type coercion (numbers, strings, booleans, nulls).

### Task 5: Offset checkpoint

Create `src/ingestion/checkpoint.rs`. Implement `OffsetCheckpoint` that:
- Stores `HashMap<i32, i64>` (partition → offset) plus topic name
- Serializes to/from JSON
- Saves atomically via temp file + rename to `{data_dir}/tables/{table_name}/offsets.json`
- Loads from disk on startup (returns empty if file missing)

**Files**: `src/ingestion/checkpoint.rs`
**Acceptance**: Unit tests for save/load round-trip, atomic write (no temp file left behind), load missing file returns empty.

### Task 6: Segment flusher

Create `src/ingestion/flush.rs`. Implement a function that takes:
- A frozen `Vec<RecordBatch>` (from `MutableSegment::freeze()`)
- Table name, data dir, schema

And:
1. Concatenates batches into a single RecordBatch (or writes multiple)
2. Optionally sorts by a configured sort key
3. Writes Parquet to `{data_dir}/tables/{table}/{segment_id}/data.parquet` (reuse existing `write_segment` logic or share code)
4. Returns `SegmentMetadata` for catalog registration

**Files**: `src/ingestion/flush.rs`
**Acceptance**: Test that flushes a set of RecordBatches to Parquet and verifies the file is readable with correct row count.

### Task 7: IngestionTask — main consumer loop

Create `src/ingestion/task.rs`. Implement `IngestionTask` that:
1. Creates an rdkafka `StreamConsumer` configured for the given topic/brokers
2. Seeks to checkpoint offsets (or earliest if no checkpoint)
3. Runs a loop:
   - Poll messages from Kafka
   - Deserialize via the JSON deserializer
   - Append to `MutableSegment`
   - Check flush triggers (row count, time elapsed)
   - On trigger: freeze segment, flush to Parquet, update catalog, write checkpoint
4. Exposes a `shutdown()` method that flushes and stops cleanly

**Files**: `src/ingestion/task.rs`
**Acceptance**: Integration test with an embedded Kafka (or mock consumer) that ingests messages, triggers a flush, and verifies both the Parquet file and offset checkpoint exist.

### Task 8: Wire into REPL

Update `main.rs` to add new commands:
- `.ingest <topic> <table_name> [--brokers host:port]` — validates table exists, loads checkpoints, creates MutableTableProvider, spawns IngestionTask
- `.stop <table_name>` — signals IngestionTask to flush and stop
- `.flush <table_name>` — force-flush mutable segments
- `.status` — shows active ingestion tasks with row counts and rates

Update the `OlapSchema` / table registration to support swapping `SegmentTable` → `MutableTableProvider` when ingestion starts, and back when ingestion stops.

**Files**: `src/main.rs`, `src/schema_provider.rs` (if table swap logic needed)
**Acceptance**: Manual test: start rust-olap, create a table, start ingestion from a Kafka topic, query the table and see real-time data, flush, stop ingestion, restart, data persists.

### Task 9: Recovery on startup

Add startup logic that:
1. Checks each table for `offsets.json`
2. If present and ingestion config exists, auto-resumes ingestion from checkpointed offsets
3. Logs recovery progress ("Resuming ingestion for 'events' from partition 0 offset 1584302")

This requires persisting ingestion configs — add an `ingestion` field to the catalog's table metadata.

**Files**: `src/catalog.rs` (add ingestion config to TableMetadata), `src/main.rs` (startup recovery), `src/ingestion/task.rs`
**Acceptance**: Test: start ingestion, flush a segment, kill process, restart, verify ingestion resumes from correct offset and no data is lost.
