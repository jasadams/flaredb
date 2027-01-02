# Testing Guide

## Automated Tests

```bash
cargo test                    # run all tests (use scripts/dev-build, see .claude/build-test.md)
cargo test --lib              # library unit tests only
cargo test -p flaredb-engine --test integration star_tree_e2e::    # star-tree query correctness
cargo test -p flaredb-engine --test integration index_lifecycle_e2e::  # index lifecycle operations
```

Every file under a crate's `tests/integration/` is a module of that crate's one `integration`
test binary (`tests/integration/main.rs`), so pick a file with its module name as the test
filter. Paths below are in `crates/flaredb-engine/` except `server_process_e2e.rs` and
`s3_upsert_concurrent_e2e.rs`, which are in `crates/flaredb-server/`, and `kafka_ingest_e2e.rs`,
which is in `crates/flaredb-kafka/`. A new
test file needs a `mod <name>;` line in `main.rs`.

Test suites:

| Suite | What it covers |
|-------|----------------|
| `src/` unit tests | Catalog, indexer, ingestion, star-tree builder/query/optimizer, segment query, table provider |
| `tests/integration/star_tree_e2e.rs` | Query correctness: indexed vs unindexed segments, partial coverage, config change, drop fallback, multi-segment re-aggregation |
| `tests/integration/index_lifecycle_e2e.rs` | Background indexer (build/delete/rebuild), cancel jobs, config hash, catalog metadata persistence, atomic writes, inline flush indexing, startup recovery |

### Iceberg end-to-end tests

`tests/integration/iceberg_sink_e2e.rs` and `tests/integration/iceberg_hybrid_e2e.rs` seal through the writer's file
catalog with an `s3://` warehouse in the in-memory object store, so they run in plain
`cargo test` with no container runtime. `iceberg_sink_e2e` includes a restart (a sink reopened
over the same directory).

### Iceberg interoperability tests (an independent engine)

`tests/integration/iceberg_interop_e2e.rs` proves both directions against **PyIceberg**, an independent
Iceberg implementation used as test tooling only (FlareDB stays pure Rust):

- FlareDB writes an append-only table over every type it ingests through its REST sink, in
  two sealed segments. The reads must agree: FlareDB's **owned** read path (recovered from
  Iceberg on the production session) returns the declared input rows, and `ATTACH ICEBERG
  CATALOG` restores those same declared rows for a table FlareDB wrote (the scan provider
  applies the recorded declared schema). Mapping either through `src/iceberg_schema.rs`
  returns the stored rows, which PyIceberg reads exactly, including NULLs. A foreign table
  has no recorded schema, so its attached read returns the stored types.
- PyIceberg writes the same mapped column types; FlareDB attaches the catalog and its
  `SELECT *` must match.
- The upsert case: PyIceberg reads exactly one row per key after updates, after a restart and
  more updates, and for a row replaced while its segment was being saved. Its writes go
  through the production upsert ingest and seal calls (`Admission`, `replaced_rows`,
  `seal_segment`, `SealedPublication`).
- Types covered, per FlareDB write path (a second case loads a Parquet file through the real
  `.load` path, `file_load::load_file` -> `seal_segment`, exactly as the REPL runs it):
  - streaming ingest: Boolean, Int8/Int16/Int32/Int64, UInt8/UInt16/UInt32/UInt64,
    Float32/Float64, Utf8, Utf8View, `List<Utf8>`, Date32, Date64, Timestamp(second,
    millisecond, microsecond, and microsecond with UTC), and NULLs (including a NULL list
    element).
  - `.load`: Decimal128(10, 2), BinaryView, Time64(microsecond), Struct, `List<Int64>`,
    FixedSizeBinary(2), and NULLs. PyIceberg 0.12.0 can write all of these, so the reverse
    direction covers them too.
- Types not covered, and why: Timestamp(nanosecond) — Iceberg v2 has no nanosecond
  timestamp, and FlareDB creates v2 tables and rejects a declared `Timestamp(ns)` column at
  creation (`timestamp_ns is not supported until v3`), so that is an explicit error rather
  than a lossy mapping; LargeUtf8 — the file read returns it as Utf8View, which the
  streaming case covers.
- Note: `.load` accepts column types streaming ingest does not (Decimal, Time, Binary,
  Struct...). Whether that difference is intended is a product question; the tests cover
  what FlareDB writes today on both paths.
- Position deletes are not covered yet: PyIceberg 0.12.0 does not implement merge-on-read
  deletes (it warns and rewrites copy-on-write), so it cannot write position delete files.

Both prerequisites are checked by the tests: a missing or wrongly versioned tool fails the
test with the setup command, locally and in CI, so the cases cannot silently drop out of a
local full-suite run or a review. The PyIceberg child is killed after 120 s, naming the
subcommand and its stderr, so a stalled catalog fails instead of hanging CI.

1. `scripts/iceberg-interop/setup-venv.sh` creates the pinned PyIceberg venv at
   `$HOME/.cache/flaredb/iceberg-interop-venv` (override with
   `FLAREDB_ICEBERG_INTEROP_VENV`, or point `FLAREDB_ICEBERG_INTEROP_PYTHON` at an
   interpreter that already has the pinned versions). It needs Python >= 3.10, installs
   PyIceberg 0.12.0 / pyarrow 26.0.1, and applies the frozen `constraints.txt`.
2. A container runtime for `testcontainers`: the tests start their own private
   `apache/iceberg-rest-fixture` REST catalog and MinIO on a unique network and ports.
   Podman socket/Ryuk setup and the pinned images are in `docs/ICEBERG.md`.
3. For `tests/integration/kafka_ingest_e2e.rs` and `tests/integration/server_process_e2e.rs`, the same container
   runtime with the `redpandadata/redpanda:v24.3.7` image: each test starts its own private
   broker, at most two at once per test binary. `server_process_e2e` also runs the real binary
   and drives its REPL on a pseudo-terminal.

CI installs the venv before the test step, so the cases run in the default suite.

### Kafka ingest throughput

`benchmarks/ingest_throughput.sh` (about a minute; needs a container runtime, `docker` by default or
`CONTAINER_RT=podman`, and a release build) measures
rows per minute and CPU for one single-partition topic. Its method and committed numbers are
in `benchmarks/baselines/2026-12-ingest-throughput.md`; re-run it after any change to the
ingestion loop, the consumer settings or the mutable segment.

### Scale check

`tests/integration/scale_check.rs` times each kind of query per file at 100 and 1,000 files. It is
`#[ignore]`d because timings depend on the machine, and it is a measurement to run on its own, in
a release build, not with the tests below; its module docs give the commands.

### Ignored tests (need an external service)

These stay `#[ignore]`d; `cargo test -- --ignored` runs them where the service exists.

| Test | What it needs |
|------|---------------|
| `tests/integration/iceberg_attach_e2e.rs` | Container runtime: MinIO + a foreign Iceberg REST catalog |
| `tests/integration/iceberg_startree_e2e.rs` (`startree_serves_foreign_iceberg_aggregation`, `startree_not_yet_built_falls_back`) | Container runtime: MinIO + a foreign Iceberg REST catalog |
| `tests/integration/iceberg_startree_e2e.rs` (`startree_refuses_deletion_vector_table`) | Blocked upstream: iceberg-rust cannot commit a deletion vector |
| `tests/integration/s3_upsert_concurrent_e2e.rs` (`real_minio_streaming_overlaps_latency_and_is_correct`) | A real MinIO endpoint and credentials |
| `tests/integration/kafka_ingest_e2e.rs` (`records_larger_than_the_native_fetch_limit_are_delivered_in_order`, `multi_partition_ingestion_consumes_all_partitions`) | Container runtime: isolated Redpanda; they move 13 MiB and a 2,000-record backlog |

## Manual REPL Testing

Manual testing uses the debug query log to verify which code path each query takes. This is the only way to confirm the star-tree optimizer is actually rewriting queries (automated tests verify correctness, not path selection).

### Query log (always-on)

Every query that goes through the star-tree optimizer produces an INFO-level log line (no `RUST_LOG` needed):

```
 INFO STAR TREE | clickstream      |  519µs | segments 1/1 indexed | rows 10
 INFO FULL SCAN | clickstream      |   12ms | segments 0/1 indexed | rows 10
 INFO PARTIAL   | clickstream      |    8ms | segments 1/2 indexed | rows 10
```

- **STAR TREE**: all segments answered from the pre-aggregation index (zero row scanning)
- **FULL SCAN**: all segments scanned raw Parquet data
- **PARTIAL**: mixed — some segments indexed, some scanned (e.g., during background indexing)

Queries that bypass the optimizer entirely (non-aggregate, uncovered metrics/dimensions) produce no log line — they go through DataFusion's normal path. If you expect a query to use the star-tree and see no log line, the optimizer didn't match it.

### Enable debug logging

```bash
RUST_LOG=flaredb_engine=debug cargo run --bin rust-olap -- --data-dir /tmp/flaredb-test
```

### What the debug log shows

Each query that goes through the star-tree path produces three log lines:

```
DEBUG query rewritten to use star-tree index table="clickstream" group_by=["country"] aggregates=2 predicates=0
DEBUG star-tree index segment=01JXYZ...
DEBUG query complete segments=1 result_rows=10
```

A query that falls back to Parquet scan:

```
DEBUG parquet scan segment=01JXYZ...
```

A query that hits a mutable segment (streaming ingestion):

```
DEBUG memory scan rows=1500
```

A query the optimizer skips (doesn't match the star-tree pattern):

```
DEBUG star-tree skip: Aggregate input is not Filter or TableScan input=Projection: ...
```

No debug output at all means the query never reached the star-tree optimizer (e.g., a non-aggregate query like `SELECT * FROM t`). This is correct — the optimizer only fires on `Aggregate` plan nodes.

### Background indexer timing

The background indexer runs asynchronously. When testing with piped stdin commands, queries may execute before the index is built. To get deterministic results:

**Use quit/restart as a synchronization barrier.** The `.quit` command triggers `indexer.shutdown()` which drains all pending jobs. Restarting guarantees all indexes are built.

```bash
# Phase 1: Load + set index + quit (shutdown drains the indexer)
cargo run --bin rust-olap -- --data-dir /tmp/test <<'EOF'
.load data/clickstream_seed.csv clickstream
.index clickstream set '{"dimensions_split_order":["country","device"],...}'
.quit
EOF

# Phase 2: Restart + query (indexes are guaranteed built)
RUST_LOG=flaredb_engine=debug cargo run --bin rust-olap -- --data-dir /tmp/test <<'EOF'
.index clickstream status
SELECT country, SUM(duration_ms) FROM clickstream GROUP BY country;
.quit
EOF
```

Phase 2's `.index status` should show every segment indexed (`(100%)`) with `Index builds: 0 pending`, and the query log should show `star-tree index`, not `parquet scan`.

**Do NOT use sleep as a synchronization mechanism.** Do NOT explain away "the index wasn't built yet" as expected behavior. If a test needs the index to exist, use the quit/restart pattern to guarantee it.

### Full lifecycle test script

This script exercises every lifecycle operation with proper synchronization:

```bash
#!/usr/bin/env bash
set -euo pipefail
DATA_DIR=/tmp/flaredb-lifecycle-test
rm -rf "$DATA_DIR"
BIN="cargo run --bin rust-olap --"

echo "=== Phase 1: Load data + set index ==="
$BIN --data-dir "$DATA_DIR" <<'EOF'
.load data/clickstream_seed.csv clickstream
.index clickstream set '{"dimensions_split_order":["country","device","browser"],"metric_aggregations":[{"column":"duration_ms","functions":["SUM","COUNT","MIN","MAX"]},{"column":"*","functions":["COUNT"]}],"max_leaf_records":10}'
.quit
EOF

echo "=== Phase 2: Verify star-tree path ==="
RUST_LOG=flaredb_engine=debug $BIN --data-dir "$DATA_DIR" <<'EOF'
.index clickstream status
SELECT country, SUM(duration_ms) AS total_ms, COUNT(*) AS events FROM clickstream GROUP BY country ORDER BY total_ms DESC;
SELECT SUM(duration_ms) AS total FROM clickstream;
.quit
EOF
# Expected: status=100%, both queries show "star-tree index" in log

echo "=== Phase 3: Change config ==="
$BIN --data-dir "$DATA_DIR" <<'EOF'
.index clickstream set '{"dimensions_split_order":["device","country"],"metric_aggregations":[{"column":"duration_ms","functions":["SUM","COUNT"]}],"max_leaf_records":5}'
.quit
EOF
# Expected: "Index config updated... Rebuilding all 1 segments."

echo "=== Phase 4: Verify rebuild + drop ==="
RUST_LOG=flaredb_engine=debug $BIN --data-dir "$DATA_DIR" <<'EOF'
.index clickstream status
SELECT device, SUM(duration_ms) AS total_ms FROM clickstream GROUP BY device ORDER BY device;
.index clickstream drop
SELECT country, COUNT(*) FROM clickstream GROUP BY country ORDER BY country;
.quit
EOF
# Expected: status=100% (new config), query uses star-tree,
#           drop cleans up, post-drop query still works via Parquet
```

### What to verify at each phase

| Phase | Check | How to verify |
|-------|-------|---------------|
| 1 | Data loaded, index config saved | "Loaded 100 rows", "Background indexing started" |
| 2 | Index built, queries use star-tree | `.index status` = 100%, debug log shows `star-tree index` not `parquet scan` |
| 3 | Config change triggers rebuild | "Rebuilding all N segments" |
| 4 | Rebuild complete, drop cleans up | Status = 100% with new config, `.index drop` prints cleanup count, post-drop query returns correct results |

### Startup recovery test

```bash
# Build index normally
cargo run --bin rust-olap -- --data-dir /tmp/test <<'EOF'
.load data/clickstream_seed.csv t
.index t set '{"dimensions_split_order":["country"],"metric_aggregations":[{"column":"duration_ms","functions":["SUM"]}],"max_leaf_records":10}'
.quit
EOF

# Simulate crash: delete every recorded index file
rm /tmp/test/tables/t/*/startree.*.idx

# Restart — recovery should detect and rebuild
RUST_LOG=flaredb_engine=debug cargo run --bin rust-olap -- --data-dir /tmp/test <<'EOF'
.index t status
.quit
EOF
# Expected: "Index recovery: 1 index builds needed across 1 tables"
#           After quit (which drains), status would show 100% on next restart
```

## Known Issues

None currently. If a query that should use the star-tree index falls back to Parquet scan, that is a bug — file it and fix it. Use `RUST_LOG=flaredb_engine=debug` to see the "star-tree skip" message which shows what plan shape the optimizer received.

## Adding New Tests

### Unit tests
Add to the `#[cfg(test)] mod tests` block in the relevant source file. Follow existing patterns — use `tempfile::TempDir` for disk state, real Parquet/star-tree files, no mocks.

### E2E tests
Add to `tests/integration/star_tree_e2e.rs` (query correctness) or `tests/integration/index_lifecycle_e2e.rs` (lifecycle operations). Use the shared helpers (`write_csv`, `load_csv_segment`, `create_session`, `drain_indexer`).

### Testing a new query pattern
1. Write the SQL query
2. Run with `RUST_LOG=flaredb_engine=debug` to see which path it takes
3. If it should use star-tree but doesn't, check the "star-tree skip" message
4. Add an automated test in `tests/integration/star_tree_e2e.rs` that verifies the results are correct regardless of path
