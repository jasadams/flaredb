# CLAUDE.md - rust-olap

## What is this project?
A single-binary columnar OLAP database written in pure Rust (name TBD — see shortlist below). The positioning: **Redpanda is to Kafka as rust-olap is to Apache Pinot.** Deliver Pinot's capabilities (low-latency OLAP, star-tree pre-aggregation indexing, real-time + historical segment queries, user-facing analytics dashboards) without the operational complexity (ZooKeeper, Helix, multiple JVM services). Single binary, pure Rust, built on Apache Arrow and DataFusion.

## Name shortlist
- **FlareDB** — solar flare = sudden burst of energy/light; fast analytical queries lighting up data. `flaredb` available on crates.io. No conflicts in the database space.

## Product vision
- **Not wire-compatible with Pinot** — we replicate the capability, not the interface
- **Single-node first, distributed later** — DataFusion's `TableProvider` trait enables this progression without ripping things out
- **The ScyllaDB model**: one binary that's trivially easy to run on a single node for indie/small installs, but can scale out to a cluster later by starting the same binary on more nodes. Users get simplicity today and confidence that they won't outgrow it. ScyllaDB proved this works commercially — single binary, no JVM, scales from laptop to fleet.
- **Leverage Rust's concurrency** (tokio + rayon), zero-cost abstractions, no GC pauses
- **Build on proven foundations**: DataFusion (SQL engine), Arrow (columnar memory), Parquet (on-disk format)
- **Build ourselves**: star-tree indexing, segment management (real-time mutable → immutable Parquet), ingestion layer (Kafka/Redpanda consumer), horizontal scaling (later phase)
- **Guiding principle**: Every architecture decision should be evaluated against "does this keep us single-binary and operationally simple?"

## Execution architecture boundary — required for every agent

**Keep storage access, local execution, and coordination cleanly separated.**
Storage providers own data access and visibility; DataFusion operators execute
locally within a worker; coordination owns distributed planning, scheduling, and
exchange between workers. Preserve these boundaries so future MPP joins can build
on the existing engine. Apply this rule during implementation, design, triage,
and review. See `AGENTS.md` for the full architecture rule and review expectations.

## Reference codebases
- **Apache Pinot** (`~/repos/pinot`) — the capability reference. Study for: star-tree construction algorithm, segment format, dual real-time/offline segment model, scatter-gather query fan-out. The Java implementation details don't carry over, but the data structure and algorithm designs do.
- **InfluxDB 3.0** (`~/repos/influxdb`) — the integration reference. Rust TSDB built on the same DataFusion + Arrow + Parquet stack. Study for: custom `TableProvider` implementations, DataFusion optimizer extensions, workspace crate organization. Went single-node first, distributed later — same path we're taking.
- **ScyllaDB** — the deployment model reference. C++ rewrite of Cassandra that runs as a single binary on one node, trivially scales to a cluster by starting more nodes. Study for: the "single binary, scales later" product story, how to make distributed capability invisible until needed, and how to market simplicity without sacrificing enterprise confidence. We're not replicating ScyllaDB's architecture (it's a wide-column store, we're OLAP), but we're replicating its deployment philosophy.

## Storage architecture — split index/data model
The key architectural idea: **store the star-tree index locally, store raw segment data in object storage (S3/GCS/Azure Blob).**

- Star-tree index is small (1-5% of raw data) — keep it on local disk for microsecond reads
- Raw columnar data (Parquet segments) lives in object storage — cheap, infinite, zero ops
- Aggregation queries that hit pre-computed star-tree nodes never touch object storage
- Detail queries or non-pre-aggregated dimensions fetch specific column chunks via range requests
- No cache eviction pressure — the index always fits locally, no competition with cached segments
- Compute scales independently — spin up a node, copy index files (small), immediately query terabytes in S3
- This is a differentiator vs Pinot, which assumes co-located storage and can't do this split
- DataFusion's `ObjectStore` trait already abstracts local/S3/GCS/Azure — pure Rust implementations exist in the `object_store` crate

Design principle: support local-only storage first, add object storage backend later. The `TableProvider` abstraction means this is additive, not a rewrite.

## Target architecture — Pinot-on-Iceberg (directional)
**Read `docs/plans/2026-06-20-pinot-on-iceberg-target-architecture.md` before touching catalog, segment-sealing, index-binding, or multi-node code.** The direction: adopt **Iceberg as the durable catalog for all immutable data** (both our sealed segments and foreign Iceberg tables the user points us at) instead of hand-rolling our own catalog/commit protocol. Real-time streaming stays native (mutable segments out of Iceberg, recoverable from Kafka); **sealing a segment = an Iceberg commit**. Star-tree/inverted/range become a **migration-ready overlay**: bound to Iceberg snapshot-ids behind an `IndexCatalog` trait, stored as versioned Puffin-style blobs in a separate index store — so we can later swap onto Iceberg's own (not-yet-shipped) secondary-index spec without a rewrite. Guiding rule: **migration-readiness is about the binding, not the bytes** (indexes are rebuildable from ground truth). This is a *target* — today the in-memory catalog is built from Iceberg at start (there is no local catalog file; the only local state is each segment's `indexes.json`, a cache of its index files); design toward the target, and flag (don't silently resolve) the "Open decisions" in the doc.

## Pure Rust policy
This project is **pure Rust** — no C/C++ FFI, no JNI, no bindings to non-Rust libraries. All dependencies must be native Rust crates. If a task requires adding a dependency that uses FFI or non-Rust code (e.g., C libraries via `-sys` crates), **stop and ask the user before proceeding**.

**Approved exceptions** (the only approved FFI dependencies):
- `rdkafka` (wraps librdkafka via C FFI) — approved because the pure-Rust Kafka clients (`rskafka`, `samsa`) are too immature for production use.
- `tikv-jemallocator` (builds jemalloc), Linux only — approved 2026-12-23 (FLA-262). glibc's allocator either keeps freed memory until ingest memory climbs, or, capped to two arenas, gave slower concurrent queries. macOS keeps the system allocator.

## Index usage is a first-class test requirement

**This is a database. Correct results are table stakes — DataFusion + Parquet already returns correct results without any of our indexes. Every feature we build (star-tree, HLL, future indexes) exists to make queries faster. A feature that produces correct results but doesn't use the index shipped nothing.**

Rules for every agent (implementation, triage, verification):
- **Every ticket that adds or modifies index behavior MUST include tests that assert the query path**, not just result correctness. Use the query path harness in `crates/flaredb-engine/tests/integration/query_path_e2e.rs` — it has `assert_uses_index()`, `assert_bypasses_optimizer()`, and `assert_partial_index()`.
- **Correct results alone do not prove an index feature works.** If the test would pass identically without the index existing, it is not testing the feature.
- **Verification agents must NEVER revise acceptance criteria.** If the implementation deviates from the spec, flag the deviation — do not rewrite the criterion to match what was built and stamp PASS. Changing the spec is the ticket author's decision, not the verifier's.
- **Triage agents must include index-path assertions in acceptance criteria** for any ticket that touches optimizer, query planning, or index construction. Example criterion: "Query `X` uses `SegmentQuery` path (verified via `assert_uses_index`)".

## Build & quality commands
- **Build**: `scripts/dev-build cargo build --locked`
- **Run**: `cargo run`
- **Test**: `scripts/dev-build cargo test --locked` (or `--profile fast-test` for query-heavy local tests)
- **Lint**: `scripts/dev-build cargo clippy --locked` (pedantic + nursery enabled — zero warnings required)
- **Format**: `cargo fmt`
- **Pre-commit check**: `cargo fmt --check && scripts/dev-build cargo clippy --locked && scripts/dev-build cargo test --locked`
- **Container build**: `podman build -t ghcr.io/jasadams/arcstream/flaredb:<version> -f Dockerfile .` — takes **15–20 minutes** (full release compilation inside the container)

Use `scripts/dev-build` for all local compilation so agents share the machine build
queue. Build before running a server; queueing `cargo run` holds the build lock for
the server lifetime. See `.claude/build-test.md`. Release benchmarks keep `--release`.

## Engineering standards

**This is a database engine, not application code.** Every query path, index structure, and memory allocation must be designed for production scale — millions of rows, hundreds of segments, concurrent queries. The arcstream dashboard is a test harness, not the target. Never dismiss a performance problem because "it's fast enough for the demo." Never hand-wave a full table scan because the table is small today. If a query path is O(n) when it could be O(log n) or O(1), that's a bug regardless of current data size.

## Coding standards
Read `docs/CODING_STANDARDS.md` before writing any code. Key rules:
- `anyhow::Result` for error handling, never `Box<dyn Error>` or `.unwrap()` in production paths
- `unsafe` code is forbidden at the compiler level
- All clippy pedantic + nursery warnings must be resolved (not suppressed) before merge
- Zero-copy and columnar-first patterns — this is an OLAP engine
- No fallback/degraded-mode code — fix root causes

## Project structure
- `crates/flaredb-engine/` — the engine library (`flaredb_engine`): catalog, table providers, star-tree and other indexes, the streaming write path, upsert, Iceberg sink, and `src/engine/` (`Engine`, the interface an embedding program uses); `src/session.rs` builds the one query session; `docs/ARCHITECTURE.md` maps them
- `crates/flaredb-kafka/` — Kafka ingestion (`flaredb_kafka`): everything that uses librdkafka. It depends on the engine; the engine never depends on it
- `crates/flaredb-server/` — the server binary (`rust-olap`): CLI flags, HTTP and Flight SQL listeners, and the interactive REPL (`src/repl/`), each of the three a Cargo feature. It depends on the engine and the Kafka crate
- `crates/*/tests/` — integration tests, one binary per crate; a test goes in the crate whose behaviour it tests. The query path tests and plan snapshots are in the engine's
- `benchmarks/` — ClickBench scripts and the committed baselines; `deploy/` — container and cluster configs; `vendor/iceberg-rust/` — patched Iceberg copy
- `data/` — sample data files for testing
- `docs/ARCHITECTURE.md` — what the code is today, read first
- `docs/plans/` — the current design (`2026-12-05-back-to-basics-design.md`) and the Pinot-on-Iceberg target
- `docs/archive/` — superseded designs, handoffs and investigations; history only
- `docs/CODING_STANDARDS.md` — full coding standards and patterns
- `docs/review-logs/` — daily code review findings (fed back into coding standards via ADD skill Step 0)

## Key dependencies
- `datafusion` — SQL query engine (parsing, planning, execution)
- `arrow` (via datafusion) — columnar memory format
- `anyhow` — application error handling
- `rustyline` — REPL line editing
- `tokio` — async runtime
