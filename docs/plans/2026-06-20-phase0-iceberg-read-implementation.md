# Phase 0 Implementation: Read Foreign Iceberg via REST Catalog

**Date:** 2026-06-20
**Status:** Plan (pre-implementation, awaiting dependency-gate sign-off)
**Parent:** `2026-06-20-pinot-on-iceberg-target-architecture.md` (Phase 0 of the migration phasing)
**Decisions baked in:** REST catalog backend · `ATTACH ICEBERG CATALOG` SQL command · hermetic local MinIO + REST-catalog test harness

## Goal

Point FlareDB at an Iceberg **REST** catalog and `SELECT` from its tables through the existing
DataFusion `SessionContext`, with **zero changes to the native segment/streaming paths**. Proves the
"point at your catalog, query it in place" surface and establishes the hybrid-table substrate (native
+ Iceberg tables coexisting in one `SessionContext`). Read-only — no engine writes to Iceberg, no
indexes, no mutable-segment/seal changes.

This deliberately sidesteps the known `iceberg-rust` write-path gap (partitioned INSERT
`NotImplemented`) by being read-only; writes are confronted in Phase 3.

## Non-goals (explicitly out of scope for Phase 0)

- Writing/committing to Iceberg from the engine.
- Any index (star-tree/inverted/range) over Iceberg data — that is Phase 2.
- Hybrid query-time unification with a time boundary — Phase 4. (Phase 0 only needs the two table
  kinds *resolvable* in one context, not merged under one logical table.)
- Touching mutable segments, seal, Kafka, or the local `catalog.json`.

## Tasks

### Task 1 — Dependency gate (pure-Rust policy, stop-and-confirm) — RESOLVED 2026-06-20

**Pure-Rust gate: PASS.** Adding `iceberg` + `iceberg-catalog-rest` + `iceberg-datafusion` introduces
**zero new FFI** — the only `-sys` crates pulled (`zstd-sys`, `aws-lc-sys`, etc.) are already in
FlareDB's baseline tree via datafusion/object_store/rdkafka. TLS forced to **rustls**
(`reqwest = { default-features = false, features = ["json","rustls-tls"] }`); no `native-tls`/OpenSSL.

**Version-skew blocker + DECISION:** crates.io `iceberg 0.9.1` is built against **datafusion 52 /
arrow 57 / parquet 57**, but FlareDB is on **datafusion 53 / arrow 58 / parquet 58**. Two datafusion
versions cannot share a `SessionContext` (incompatible `TableProvider`/`RecordBatch`/`Schema` types),
and no feature flag fixes a transitive version conflict. Only the **unreleased `main`** of iceberg-rust
is on df-53/arrow-58. **Decision (Jason, 2026-06-20): git-pin to `main` @ rev `b4c73df`** for all three
crates — verified to unify cleanly with zero new FFI. Documented as a temporary pin to swap for a
crates.io release once one ships on datafusion 53. Trade-off accepted: this couples FlareDB's
datafusion-upgrade cadence to iceberg-rust's until then.

```toml
# all three from the same iceberg-rust repo, pinned to one rev
iceberg            = { git = "https://github.com/apache/iceberg-rust", rev = "b4c73df", default-features = false }
iceberg-catalog-rest = { git = "https://github.com/apache/iceberg-rust", rev = "b4c73df" }
iceberg-datafusion = { git = "https://github.com/apache/iceberg-rust", rev = "b4c73df" }
```

### Task 2 — Iceberg REST catalog → DataFusion `CatalogProvider`

Build an `IcebergCatalogProvider` (from `iceberg-datafusion`) backed by a `RestCatalog`:
- Namespaces → DataFusion schemas, Iceberg tables → `TableProvider`s.
- Register into the **same** `SessionContext` that holds native segment tables, under a user-chosen
  catalog name. Native and Iceberg tables become resolvable by multi-part name in one context.

No changes to existing `TableProvider`/segment scan code — this is additive registration.

### Task 3 — `ATTACH ICEBERG CATALOG` REPL command

DataFusion's SQL grammar has no catalog-attach, so intercept in the existing REPL command layer with a
small hand parser (no full sqlparser extension):

```sql
ATTACH ICEBERG CATALOG <name>
  OPTIONS (uri='http://host:8181', warehouse='s3://bucket/', <k='v'>...);
```

→ parse → build `RestCatalog` config → `IcebergCatalogProvider` → `ctx.register_catalog(name, provider)`.
Subsequent `SELECT ... FROM <name>.<namespace>.<table>` resolves through DataFusion natively.

Error handling: surface catalog-connection / auth failures explicitly (no fallback/degraded mode per
coding standards).

### Task 4 — FileIO ↔ object_store auth bridge

The REST catalog returns table metadata pointing at S3 data files; Iceberg FileIO needs creds to read
them. Configure FileIO from the same source FlareDB already uses for `object_store`:
- endpoint, region, access key, secret.
- **MinIO specifics:** custom endpoint + **path-style addressing** + region.

This is the one genuine integration seam; verify the FileIO and our `object_store` config can't drift
(single source of config).

### Task 5 — Hermetic integration test

- `testcontainers` brings up **MinIO + an `iceberg-rest` fixture** container.
- Seed an **unpartitioned** test table via iceberg-rust's own writer (unpartitioned INSERT works at
  0.9.1) to keep the harness pure-Rust — no pyiceberg/Spark. *Fallback:* a preloaded `iceberg-rest`
  fixture image if the 0.9.1 writer proves too rough.
- Test body: `ATTACH ICEBERG CATALOG` → `SELECT` (count + a filtered projection) → assert results.
- **Correctness-only** assertions (no index exists yet; the CLAUDE.md index-path assertion rule
  applies from Phase 2 onward).
- Gate behind a cargo feature / `#[ignore]` so plain `cargo test` stays fast (and respects the
  `-j 2` link-parallelism constraint for this machine).

### Task 6 — Docs

- Short "Querying Iceberg tables" usage note.
- Flip Phase 0 status in the parent design doc; record any resolved Open Decisions.

## Risks / unknowns (resolve during Task 1, do not assume)

- **[RESOLVED] arrow/parquet/datafusion version skew** — crates.io iceberg 0.9.x is one minor behind
  FlareDB's stack (df 52/arrow 57 vs 53/58). Resolved by git-pinning iceberg-rust `main` @ `b4c73df`
  (see Task 1). Ongoing risk: a future FlareDB datafusion bump must be matched by an iceberg-rust rev
  on the same datafusion — revisit at each upgrade.
- `iceberg-datafusion` (`main`) read-path API stability (predicate/limit pushdown expected — confirm).
- **testcontainers-rs over podman** (this project uses podman, not docker): likely needs `DOCKER_HOST`
  pointed at the podman socket. Workable but a harness wrinkle to nail early.
- iceberg-rust 0.9.1 writer maturity for the test-seed path (drives Task 5's seed-vs-fixture choice).

## Acceptance criteria

1. `cargo tree` shows no `-sys`/FFI deps from the Iceberg crates (rustls-only); Jason signed off (Task 1).
2. `ATTACH ICEBERG CATALOG ... OPTIONS(...)` registers a REST catalog into the live `SessionContext`.
3. `SELECT` over an Iceberg table returns correct results, verified by the hermetic MinIO + REST test.
4. Native segment tables and Iceberg tables are both queryable in the same session (coexistence proven).
5. No change to mutable-segment, seal, Kafka, or local-catalog code paths (additive-only diff).
6. `cargo fmt --check && cargo clippy && cargo test` clean.

## Next phase

Phase 1 — introduce the `IndexCatalog` trait + snapshot-bound index overlay (backed by our own
manifest first), moving existing star-tree/inverted/range lookups behind it. See parent design doc.
