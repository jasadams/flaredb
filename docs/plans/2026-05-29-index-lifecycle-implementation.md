# Index Lifecycle — Implementation Plan

Reference: [Index Lifecycle Design](2026-05-29-index-lifecycle-design.md)

## Prerequisites

The star-tree builder, query executor, optimizer, and file format are already implemented. The `.star_tree` REPL command exists but builds indexes synchronously during `.load`. This plan adds background indexing, config versioning, and the full lifecycle (add/change/delete).

## Task Order

Tasks are ordered by dependency — each builds on the previous.

### Task 1: Config hash utility

Add a deterministic hash method to `StarTreeConfig` for change detection.

- Serialize config to canonical JSON (sorted keys via `serde_json::to_string`)
- SHA-256 hash the JSON string (use the `sha2` crate — pure Rust, no FFI)
- Return the hex-encoded hash as a `String`

**Files**: `Cargo.toml` (add `sha2`), `src/star_tree/config.rs`
**Acceptance**: Unit tests verifying: same config produces same hash, different config produces different hash, hash is deterministic across serialization.

### Task 2: Per-segment index metadata in catalog

Add index tracking fields to `SegmentMetadata`:

```rust
pub struct SegmentMetadata {
    // existing fields...
    pub index_config_hash: Option<String>,
    pub index_size_bytes: Option<u64>,
    pub indexed_at: Option<DateTime<Utc>>,
}
```

- All new fields use `#[serde(default, skip_serializing_if = "Option::is_none")]` for backward compatibility
- Add `Catalog::update_segment_index(table_name, segment_id, hash, size, timestamp)` method
- Add `Catalog::clear_segment_index(table_name, segment_id)` method

**Files**: `src/catalog.rs`
**Acceptance**: Unit tests for: round-trip serialization with index fields, backward compat (old catalog without index fields loads cleanly), update and clear methods.

### Task 3: Background indexer — core job runner

Create `src/indexer.rs` with the `BackgroundIndexer` struct:

```rust
pub struct BackgroundIndexer {
    catalog: Arc<RwLock<Catalog>>,
    data_dir: PathBuf,
    pending: Arc<Mutex<VecDeque<IndexJob>>>,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
    completed: Arc<AtomicUsize>,
    total: Arc<AtomicUsize>,
}
```

Implement:
- `new(catalog, data_dir)` — constructor
- `submit(&self, jobs: Vec<IndexJob>)` — add to queue, update total counter
- `start(&mut self)` — spawn the background loop if not running
- `shutdown(&mut self)` — signal and await
- `status() -> IndexerStatus` — pending count, completed count, total count

The background loop:
1. Pop next job from queue
2. For `Build`/`Rebuild`: call existing `build_star_tree_for_segment`, update catalog with hash/size/timestamp, save catalog
3. For `Delete`: remove `.startree` file, clear segment index metadata, save catalog
4. Use `tokio::task::spawn_blocking` for the CPU-heavy star-tree build to avoid blocking the async runtime
5. Increment completed counter after each job

**Files**: `src/indexer.rs`, `src/main.rs` (add `mod indexer`)
**Acceptance**: Unit tests for: submit and drain jobs, shutdown stops cleanly, status reports correct counts. Integration test: submit a Build job for a real segment, verify `.startree` file exists and catalog updated after completion.

### Task 4: Atomic star-tree writes

Update `build_star_tree_for_segment` in `src/segment.rs` to write atomically:

1. Write to `startree.idx.tmp` instead of `startree.idx`
2. Rename `startree.idx.tmp` → `startree.idx` after successful write
3. Return the file size so callers can store it in catalog

Change signature: `build_star_tree_for_segment(segment_dir, config) -> Result<u64>` (returns index file size in bytes).

**Files**: `src/segment.rs`
**Acceptance**: Existing star-tree build tests still pass. New test: verify no `.tmp` file remains after build. Verify returned size matches actual file size.

### Task 5: REPL `.index set` command

Add `.index <table> set '<json>'` command to the REPL:

1. Parse the table name and JSON config from the command
2. Validate the config against the table schema (`StarTreeConfig::validate`)
3. Compute config hash
4. Save config to catalog (`set_star_tree_config`)
5. Save catalog
6. Scan all segments: compare each segment's `index_config_hash` against new hash
   - No hash or different hash → queue `Build` or `Rebuild` job
   - Matching hash → skip
7. Submit jobs to `BackgroundIndexer`
8. Print summary: "Index config saved for '{table}'. Background indexing started for N segments."

Replace the existing `.star_tree` command with the new `.index set` command.

**Files**: `src/main.rs`
**Acceptance**: Manual test: set index config on a table with existing segments, verify background indexing starts and `.startree` files appear. Run `.index status` to see progress.

### Task 6: REPL `.index drop` command

Add `.index <table> drop` command:

1. Clear `star_tree_config` from catalog
2. Save catalog
3. For each segment with `index_config_hash` set, queue a `Delete` job
4. Submit to `BackgroundIndexer`
5. Print summary: "Index dropped for '{table}'. Cleaning up N star-tree files."

**Files**: `src/main.rs`, `src/catalog.rs` (add `clear_star_tree_config` if not exists)
**Acceptance**: Set an index, wait for builds to complete, then drop. Verify all `.startree` files are removed and catalog index fields are cleared.

### Task 7: REPL `.index status` and `.index show` commands

Add status and show commands:

- `.index <table> status` — shows indexing progress from `BackgroundIndexer::status()`:
  ```
  Index status for 'clickstream':
    Config: 3 dimensions, 2 metrics
    Segments: 47 total, 32 indexed, 15 pending
    Progress: 68%
  ```
- `.index <table> show` — displays the current `StarTreeConfig` as formatted JSON
- `.index` (no args) — lists all tables with index configs

**Files**: `src/main.rs`
**Acceptance**: Commands produce correct output for tables with/without indexes, and during/after background indexing.

### Task 8: Inline indexing during ingestion flush

Update the ingestion flush path (`src/ingestion/task.rs` or `src/ingestion/flush.rs`) to build the star-tree index inline when flushing a mutable segment:

1. After writing `data.parquet`, check if the table has a `star_tree_config` in the catalog
2. If yes, build the star-tree from the already-in-memory `RecordBatch`es (skip the Parquet re-read)
3. Write `startree.idx` atomically alongside the Parquet file
4. Update the segment's index metadata in the catalog

This requires a new function that builds the star-tree directly from `Vec<RecordBatch>` instead of reading from Parquet (the builder already accepts `&[RecordBatch]`).

**Files**: `src/ingestion/flush.rs`, `src/ingestion/task.rs`
**Acceptance**: Start ingestion with a star-tree config set. After a flush, verify the new segment directory contains both `data.parquet` and `startree.idx`. Verify the segment's catalog entry has `index_config_hash` set.

### Task 9: Startup recovery for indexes

On startup, after loading the catalog:

1. For each table with a `star_tree_config`:
   a. Compute the current config hash
   b. For each segment:
      - `index_config_hash` missing or mismatched → queue Build job
      - `index_config_hash` matches → verify `.startree` file exists on disk
        - Missing → queue Build job
        - Present → skip
2. Clean up orphaned `.startree.idx.tmp` files in all segment directories
3. If any jobs queued, start the `BackgroundIndexer`
4. Log: "Index recovery: N segments need indexing for M tables"

**Files**: `src/main.rs`
**Acceptance**: Set an index config, build some segments, delete a few `.startree` files manually, restart. Verify the missing indexes are rebuilt automatically.

### Task 10: Config change detection and rebuild

When `.index set` is called on a table that already has a star-tree config:

1. Compute new config hash
2. If hash matches current config → print "Index config unchanged" and return
3. If hash differs:
   a. Cancel any in-progress indexing jobs for this table (drain from queue)
   b. Save new config to catalog
   c. Queue `Rebuild` jobs for ALL segments (regardless of current index state)
   d. Print: "Index config updated for '{table}'. Rebuilding all N segments."

The `Rebuild` action is identical to `Build` — it overwrites the existing `.startree` file. The distinction is for logging/status reporting.

**Files**: `src/main.rs`, `src/indexer.rs` (add `cancel_jobs_for_table` method)
**Acceptance**: Set config A, wait for all builds. Set config B. Verify all `.startree` files are rebuilt with the new config. Verify catalog shows new hash for all segments.
