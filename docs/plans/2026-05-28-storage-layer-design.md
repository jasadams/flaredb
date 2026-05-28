# Storage Layer Design

## Summary

Persistent catalog and segment-based storage that makes rust-olap an actual database — tables and data survive restarts. Each table is a collection of immutable Parquet segments organized in directories on disk, with a JSON catalog file tracking metadata. A custom DataFusion `TableProvider` wires segments into the query engine with filter and projection pushdown.

## Goals

1. Tables persist across restarts
2. Foundation for future star-tree indexes, inverted indexes, and real-time segments
3. Segment directories extensible for additional index files
4. Zero external dependencies — everything is local files

## Non-Goals (This Phase)

- Real-time mutable segments (comes with ingestion layer)
- Segment compaction / merge
- Star-tree or other indexes (separate future work)
- Distributed catalog

## Directory Layout

```
{data_dir}/
  catalog.json
  tables/
    {table_name}/
      {segment_id}/
        data.parquet
        (future: startree.idx, inverted.idx, bloom.idx, etc.)
      {segment_id}/
        data.parquet
```

- `data_dir` defaults to `./data/`, configurable via `--data-dir` CLI flag
- `segment_id` is a ULID (time-sortable, globally unique, pure Rust)
- Each segment is a directory containing `data.parquet` as the columnar data
- Future index files (star-tree, inverted, bloom) become sibling files in the segment directory

## Catalog Format

`catalog.json` — single JSON file, atomically written via temp file + rename.

```json
{
  "version": 1,
  "tables": {
    "events": {
      "schema": {
        "fields": [
          {"name": "timestamp", "data_type": "Int64", "nullable": false},
          {"name": "user_id", "data_type": "Utf8", "nullable": false},
          {"name": "event", "data_type": "Utf8", "nullable": true}
        ]
      },
      "segments": [
        {
          "id": "01J5K9XYZABC",
          "row_count": 50000,
          "size_bytes": 1024000,
          "created_at": "2026-05-28T10:30:00Z"
        }
      ]
    }
  }
}
```

- First `.load` into a new table name creates the table with the file's inferred schema
- Subsequent `.load`s into the same table validate schema compatibility
- Schema stored as Arrow field definitions (name, data type, nullable)

## Components

### 1. Catalog (`src/catalog.rs`)

```rust
pub struct Catalog {
    tables: HashMap<String, TableMetadata>,
    data_dir: PathBuf,
}

pub struct TableMetadata {
    schema: SchemaRef,
    segments: Vec<SegmentMetadata>,
}

pub struct SegmentMetadata {
    id: String,          // ULID
    row_count: usize,
    size_bytes: u64,
    created_at: DateTime<Utc>,
}
```

Responsibilities:
- Load/save `catalog.json` (atomic write via temp + rename)
- Create tables with schema
- Add segments to tables (validate schema compatibility)
- List tables and their metadata

### 2. Segment Writer (`src/segment.rs`)

Responsibilities:
- Given a source file (CSV/Parquet), write a new segment directory
- Generate ULID for segment ID
- Copy/convert source data to `{segment_dir}/data.parquet`
- Return `SegmentMetadata` for catalog registration

### 3. SegmentTable — Custom TableProvider (`src/table_provider.rs`)

```rust
pub struct SegmentTable {
    schema: SchemaRef,
    segment_paths: Vec<PathBuf>,  // paths to data.parquet files
}
```

Implements `TableProvider`:
- `schema()` → returns the table's Arrow schema
- `table_type()` → `TableType::Base`
- `scan()` → builds execution plan that reads all segment Parquet files
  - Uses DataFusion's `ParquetSource` / `DataSourceExec` for each segment
  - Passes through projection and filter pushdown
  - Unions results from multiple segments

### 4. OlapSchema — Custom SchemaProvider (`src/schema_provider.rs`)

```rust
pub struct OlapSchema {
    catalog: Arc<RwLock<Catalog>>,
}
```

Implements `SchemaProvider`:
- `table_names()` → lists tables from catalog
- `table(name)` → creates a `SegmentTable` from catalog metadata
- `register_table()` / `deregister_table()` → updates catalog and persists

### 5. Updated REPL Commands

- `.load <path> <table_name>` → writes a new segment, updates catalog, registers with DataFusion
- `.tables` → lists tables from catalog (with segment count and total rows)
- `.schema <table_name>` → shows schema from catalog
- `.drop <table_name>` → removes table, deletes segment directories, updates catalog
- SQL queries work transparently through `SegmentTable`

## Data Flow

### Loading Data
```
.load sales.csv orders
    │
    ├─ 1. Infer schema from CSV
    ├─ 2. Check catalog: table "orders" exists?
    │      ├─ No:  create table with inferred schema
    │      └─ Yes: validate schema compatibility
    ├─ 3. Generate ULID segment ID
    ├─ 4. Create directory: data/tables/orders/{segment_id}/
    ├─ 5. Write data.parquet into segment directory
    ├─ 6. Add SegmentMetadata to catalog
    ├─ 7. Save catalog.json (atomic)
    └─ 8. Register/refresh SegmentTable in DataFusion context
```

### Querying
```
SELECT country, SUM(amount) FROM orders GROUP BY country
    │
    ├─ DataFusion resolves "orders" → OlapSchema → SegmentTable
    ├─ SegmentTable.scan() builds plan:
    │   ├─ ParquetScan(segment_001/data.parquet, projection=[country,amount])
    │   ├─ ParquetScan(segment_002/data.parquet, projection=[country,amount])
    │   └─ Union
    ├─ DataFusion applies AggregateExec on top
    └─ Results returned to REPL
```

### Startup
```
rust-olap --data-dir ./data
    │
    ├─ 1. Load catalog.json from data_dir
    ├─ 2. Validate all segment directories exist (warn on missing)
    ├─ 3. Create OlapSchema from catalog
    ├─ 4. Register OlapSchema as "public" schema in DataFusion
    └─ 5. Start REPL — all tables immediately queryable
```

## Dependencies

New crates needed:
- `serde` + `serde_json` — catalog serialization
- `ulid` — segment ID generation
- `chrono` — timestamps in segment metadata
- `clap` — CLI argument parsing (`--data-dir`)

All pure Rust, no FFI.

## Risks & Mitigations

| Risk | Mitigation |
|------|-----------|
| Many small segments degrade query perf | Acceptable for now; compaction is a planned future phase |
| catalog.json not atomic on NFS | Single-node only; distributed phase will use proper storage |
| Schema evolution (adding columns) | Not supported in this phase; error on mismatch. Future work. |
| Large CSV files slow to convert | DataFusion's CSV reader is already streaming; Parquet writer batches |

## Future Extensions (Not This Phase)

- **Star-tree indexes**: `{segment_id}/startree.idx` alongside `data.parquet`
- **Inverted indexes**: `{segment_id}/inverted.idx` for high-cardinality dimension filtering
- **Real-time segments**: Mutable in-memory segments that flush to Parquet on threshold
- **Segment compaction**: Merge small segments into larger ones
- **Schema evolution**: Add nullable columns to existing tables
- **Partitioning**: Time-based or hash-based partitioning within tables
