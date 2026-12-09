# Storage Layer — Implementation Plan

Reference: [Storage Layer Design](2026-05-28-storage-layer-design.md)

## Task Order

Tasks are ordered by dependency — each builds on the previous.

### Task 1: Add dependencies and CLI argument parsing

Add `serde`, `serde_json`, `ulid`, `chrono`, and `clap` to Cargo.toml. Replace the hardcoded startup in `main.rs` with `clap` argument parsing for `--data-dir` (default: `./data`). Ensure `data_dir` is created if it doesn't exist.

**Files**: `Cargo.toml`, `src/main.rs`
**Acceptance**: `cargo run -- --data-dir /tmp/test-olap` starts the REPL with the specified data directory.

### Task 2: Catalog data structures and persistence

Create `src/catalog.rs` with `Catalog`, `TableMetadata`, and `SegmentMetadata` structs. Implement serde serialization. Implement `Catalog::load(path)` to read from `catalog.json` (or create empty if missing) and `Catalog::save(path)` with atomic temp file + rename. Implement `Catalog::create_table()`, `Catalog::add_segment()`, `Catalog::drop_table()`, `Catalog::list_tables()`.

**Files**: `src/catalog.rs`, `src/main.rs` (add `mod catalog`)
**Acceptance**: Unit tests for round-trip serialize/deserialize, create table, add segment, drop table. Atomic save verified by checking temp file is cleaned up.

### Task 3: Segment writer

Create `src/segment.rs`. Implement `write_segment()` that takes a source file path, a table name, and the data directory, then:
1. Generates a ULID segment ID
2. Creates `{data_dir}/tables/{table_name}/{segment_id}/`
3. Reads the source file (CSV or Parquet) via DataFusion
4. Writes `data.parquet` into the segment directory using DataFusion's Parquet writer
5. Returns `SegmentMetadata` (id, row_count, size_bytes, created_at)

**Files**: `src/segment.rs`, `src/main.rs` (add `mod segment`)
**Acceptance**: Unit test that writes a segment from a CSV file and verifies the Parquet file exists with correct row count.

### Task 4: SegmentTable — Custom TableProvider

Create `src/table_provider.rs`. Implement `SegmentTable` struct that holds the schema and list of segment Parquet file paths. Implement `TableProvider` trait:
- `scan()` uses DataFusion's Parquet reading to scan all segment files with projection and filter pushdown
- `schema()` returns the table's Arrow schema
- `table_type()` returns `Base`

**Files**: `src/table_provider.rs`, `src/main.rs` (add `mod table_provider`)
**Acceptance**: Integration test that creates a `SegmentTable` from two Parquet segments and runs a SQL query that returns correct results from both.

### Task 5: OlapSchema — Custom SchemaProvider

Create `src/schema_provider.rs`. Implement `OlapSchema` that wraps the `Catalog` and implements DataFusion's `SchemaProvider` trait:
- `table_names()` → from catalog
- `table()` → constructs `SegmentTable` from catalog metadata
- `table_exist()` → from catalog

**Files**: `src/schema_provider.rs`, `src/main.rs` (add `mod schema_provider`)
**Acceptance**: Integration test that registers `OlapSchema` with a DataFusion `SessionContext` and successfully queries a table by name.

### Task 6: Wire everything into the REPL

Update `main.rs` to:
1. Parse `--data-dir` via clap
2. Load catalog from `{data_dir}/catalog.json` on startup
3. Register `OlapSchema` as the "public" schema in DataFusion's session context
4. Update `.load` command to: write segment, update catalog, save catalog, refresh table provider
5. Update `.tables` to show segment count and total rows per table
6. Add `.drop <table_name>` command that removes table from catalog, deletes segment directories from disk, and saves catalog
7. All existing SQL queries work transparently

**Files**: `src/main.rs`
**Acceptance**: Full round-trip test: start REPL → `.load data/sample.csv cities` → query → `.quit` → restart → query cities again (data persisted). `.drop` removes data from disk and catalog.

### Task 7: Schema validation on load

Add schema compatibility checking in the `.load` flow. When loading into an existing table:
1. Infer schema from the source file
2. Compare against the table's canonical schema
3. Reject with a clear error if schemas are incompatible

**Files**: `src/catalog.rs` (add validation), `src/main.rs` (error display)
**Acceptance**: Test that loading a CSV with different columns into an existing table produces a clear error and does not create a segment.
