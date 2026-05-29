# Index Lifecycle Design

## Summary

Make star-tree indexes trivially easy to add, change, and delete — the killer feature. A single command sets the index config on a table, and background indexing handles the rest: building indexes on existing segments, rebuilding when the config changes, cleaning up when the config is removed. No downtime, no manual segment management, no reloads.

## Goals

1. One command to add a star-tree index to any table, including tables with existing data
2. One command to change index config (dimensions, metrics, thresholds) — all segments automatically rebuild
3. One command to drop an index — all sidecar files cleaned up
4. Background indexing with progress visibility (`.index status`)
5. Zero query downtime during indexing — queries use whatever indexes exist, fall back to full scan for unindexed segments
6. Crash-safe — partial indexing is resumable, never leaves corrupt state
7. New segments from ingestion automatically get indexed using the current config

## Non-Goals (This Phase)

- Multiple star-tree indexes per table (Pinot supports this, we can add later)
- Index-specific storage tiers (local vs object storage for index files)
- Incremental index updates (star-tree is always rebuilt per segment, not patched)

## Design Principle: Lazy Detection, Eager Background Work

Pinot detects index staleness lazily at segment reload time. We take a simpler approach for a single-binary system: detect immediately when config changes, then do the work in a background tokio task. The user never waits.

## UX — REPL Commands

```
sql> .index clickstream set '{
  "dimensions_split_order": ["country", "device", "browser"],
  "metric_aggregations": [
    {"column": "duration_ms", "functions": ["SUM", "COUNT", "MIN", "MAX"]},
    {"column": "*", "functions": ["COUNT"]}
  ],
  "max_leaf_records": 10000
}'

Index config saved for 'clickstream'. Background indexing started for 47 segments.

sql> .index clickstream status

Index status for 'clickstream':
  Config: 3 dimensions, 2 metrics (4 aggregations)
  Segments: 47 total, 32 indexed, 15 pending
  Progress: 68% (estimated 12s remaining)
  Last indexed: 01KSQCP6YGWS6ZZE79A37FKZ2T (2.1s ago)

sql> .index clickstream set '{...new config...}'

Index config updated for 'clickstream'. Rebuilding all 47 segments.

sql> .index clickstream drop

Index dropped for 'clickstream'. Cleaned up 47 star-tree files.
```

## Architecture

### Segment Directory Layout

```
{data_dir}/tables/{table_name}/{segment_id}/
  data.parquet          ← immutable columnar data
  data.startree         ← star-tree index (sidecar file)
  data.startree.tmp     ← in-progress build (atomic rename on completion)
```

The `.startree` file is a sidecar — it references rows in `data.parquet` by doc ID. Building or deleting it never touches the Parquet file.

### Config Versioning

Every `StarTreeConfig` gets a deterministic hash (SHA-256 of its canonical JSON serialization). This hash is stored per-segment in the catalog alongside the index file metadata.

```rust
struct SegmentIndexState {
    /// Hash of the StarTreeConfig used to build this segment's index.
    /// None if the segment has no index.
    config_hash: Option<String>,
    /// Size of the .startree file in bytes.
    index_size_bytes: Option<u64>,
    /// When the index was built.
    indexed_at: Option<DateTime<Utc>>,
}
```

When the table's `StarTreeConfig` changes:
- New config hash is computed
- Every segment whose `config_hash` doesn't match is marked stale
- Background indexer picks up stale segments

When the table's `StarTreeConfig` is removed:
- All segments' index state is cleared
- All `.startree` files are deleted

### Catalog Changes

```rust
// In TableMetadata
pub struct TableMetadata {
    schema: SchemaRef,
    segments: Vec<SegmentMetadata>,
    star_tree_config: Option<StarTreeConfig>,
    ingestion_config: Option<IngestionConfig>,
}

// In SegmentMetadata — add index tracking
pub struct SegmentMetadata {
    id: String,
    row_count: usize,
    size_bytes: u64,
    created_at: DateTime<Utc>,
    // New: index state
    index_config_hash: Option<String>,
    index_size_bytes: Option<u64>,
    indexed_at: Option<DateTime<Utc>>,
}
```

All new fields use `#[serde(default, skip_serializing_if = "Option::is_none")]` for backward compatibility.

### Background Indexer

```rust
pub struct BackgroundIndexer {
    catalog: Arc<RwLock<Catalog>>,
    data_dir: PathBuf,
    /// Segments queued for indexing.
    pending: Arc<Mutex<VecDeque<IndexJob>>>,
    /// Handle to the background tokio task.
    handle: Option<JoinHandle<()>>,
    /// Shutdown signal.
    shutdown: Arc<AtomicBool>,
}

struct IndexJob {
    table_name: String,
    segment_id: String,
    config: StarTreeConfig,
    config_hash: String,
    action: IndexAction,
}

enum IndexAction {
    Build,   // no index exists, build from scratch
    Rebuild, // index exists but config changed
    Delete,  // config removed, clean up files
}
```

The indexer runs as a single background tokio task:

```
loop {
    1. Pop next job from pending queue
    2. Match action:
       Build/Rebuild:
         a. Read data.parquet into RecordBatches
         b. Build star-tree index (StarTreeBuilder::build)
         c. Write to data.startree.tmp (atomic)
         d. Rename data.startree.tmp → data.startree
         e. Update SegmentMetadata in catalog (config_hash, size, timestamp)
         f. Save catalog atomically
       Delete:
         a. Delete data.startree if exists
         b. Clear SegmentMetadata index fields in catalog
         c. Save catalog atomically
    3. If shutdown flag set, drain queue and exit
}
```

### Query Integration

The optimizer already checks for `.startree` files. The only change: when a segment has no index (or a stale index), the query falls back to a full Parquet scan for that segment. Indexed and unindexed segments coexist in the same query — the optimizer handles per-segment routing.

```
SELECT country, SUM(duration_ms) FROM clickstream GROUP BY country

Segment 1 (indexed):     → star-tree lookup (microseconds)
Segment 2 (indexed):     → star-tree lookup (microseconds)
Segment 3 (not indexed): → full Parquet scan (milliseconds)
Segment 4 (building...): → full Parquet scan (milliseconds)
  └─ Union all results
```

This means queries are never blocked by indexing. They just get progressively faster as more segments get indexed.

### Ingestion Integration

When a mutable segment flushes to Parquet (via the ingestion pipeline), the flush path checks if the table has a `star_tree_config`. If yes:

1. Build the star-tree index immediately during flush (the data is already in memory as RecordBatches — no need to re-read from Parquet)
2. Write both `data.parquet` and `data.startree` atomically
3. Update catalog with index metadata

This means new segments from streaming ingestion arrive fully indexed — no background catch-up needed. Only existing historical segments require background indexing.

### Config Change Flow

```
User runs: .index clickstream set '{...new config...}'
    │
    ├─ 1. Validate new config against table schema
    ├─ 2. Compute config hash
    ├─ 3. Save config to catalog (table_metadata.star_tree_config)
    ├─ 4. Save catalog atomically
    ├─ 5. Scan all segments:
    │      ├─ Segment has no index → queue Build job
    │      ├─ Segment has index but hash differs → queue Rebuild job
    │      └─ Segment has index and hash matches → skip (already current)
    ├─ 6. Submit jobs to BackgroundIndexer
    └─ 7. Print "Index config saved. Background indexing started for N segments."
```

### Config Delete Flow

```
User runs: .index clickstream drop
    │
    ├─ 1. Clear star_tree_config from catalog
    ├─ 2. Save catalog atomically
    ├─ 3. For each segment with an index:
    │      └─ Queue Delete job
    ├─ 4. Submit jobs to BackgroundIndexer
    └─ 5. Print "Index dropped. Cleaning up N star-tree files."
```

### Crash Safety

The design is crash-safe at every step:

| Crash point | Recovery |
|---|---|
| After config saved, before indexing starts | On restart, scan detects segments with stale/missing indexes and queues jobs |
| During index build (writing .startree.tmp) | Temp file is orphaned. On restart, it's ignored (only .startree is read). Next index job overwrites it. |
| After .startree written, before catalog updated | The .startree file exists but catalog doesn't reference it. On restart, config hash mismatch triggers a rebuild, which overwrites the file. |
| After catalog updated | Fully consistent. No recovery needed. |
| During delete (file deleted, catalog not updated) | On restart, catalog still has index metadata but file is missing. Next query falls back to Parquet scan. Eventual cleanup on next config change. |

The key invariant: **the catalog is always the source of truth**. Sidecar files without catalog entries are ignored. Catalog entries without sidecar files trigger rebuilds.

### Startup Recovery

On startup, after loading the catalog:

1. For each table with a `star_tree_config`:
   a. Compute the current config hash
   b. For each segment:
      - If `index_config_hash` is `None` or doesn't match → queue Build job
      - If `index_config_hash` matches → verify `.startree` file exists on disk
        - If missing → queue Build job (file was lost)
        - If present → skip (fully indexed)
2. If any jobs were queued, start the BackgroundIndexer
3. Clean up any orphaned `.startree.tmp` files

## Components

### 1. Config hash utility (`src/star_tree/config.rs`)

```rust
impl StarTreeConfig {
    /// Deterministic hash of this config for change detection.
    pub fn config_hash(&self) -> String {
        // Canonical JSON serialization → SHA-256 hex
    }
}
```

### 2. BackgroundIndexer (`src/indexer.rs`)

New module. Owns the job queue and background task. Methods:
- `new(catalog, data_dir) -> Self`
- `submit_jobs(jobs: Vec<IndexJob>)` — add to queue
- `start()` — spawn background task if not running
- `shutdown()` — signal and wait
- `status() -> IndexerStatus` — pending count, current job, progress

### 3. Updated SegmentMetadata (`src/catalog.rs`)

Add `index_config_hash`, `index_size_bytes`, `indexed_at` fields.

### 4. REPL commands (`src/main.rs`)

- `.index <table> set '<json>'` — validate, save config, queue jobs
- `.index <table> drop` — clear config, queue delete jobs
- `.index <table> status` — show progress
- `.index <table> show` — display current config

### 5. Flush integration (`src/ingestion/flush.rs`)

After writing `data.parquet`, check for `star_tree_config`. If present, build and write `data.startree` inline.

## Risks & Mitigations

| Risk | Mitigation |
|---|---|
| Background indexing is slow for large segments | Progress reporting via `.index status`. Indexing is CPU-bound, use `spawn_blocking` to avoid starving the async runtime. |
| Config change during active indexing | Cancel current jobs, re-queue with new config hash. Old in-progress .tmp files are harmless. |
| Disk space doubles during rebuild (.startree + .startree.tmp) | Temp file is same size as final. Acceptable — index is 1-5% of data. |
| Query performance inconsistent during indexing | Expected and documented. Indexed segments are fast, unindexed fall back to scan. Users see `.index status` for progress. |

## Future Extensions

- **Multiple star-tree indexes per table** — different dimension orderings for different query patterns. Each gets its own sidecar file (e.g., `data.startree.0`, `data.startree.1`).
- **Index-aware segment compaction** — when merging small segments, rebuild the star-tree on the merged segment.
- **Inverted indexes** — same lifecycle pattern (sidecar file, config in catalog, background build). The indexer framework generalizes beyond star-tree.
- **Index recommendations** — analyze query patterns and suggest optimal star-tree configs.
