# Handoff — merge `pinot-on-iceberg` to main, then real-world test (2026-06-25)

You are picking up FlareDB's **Pinot-on-Iceberg** initiative. The owner (Jason) has decided it's time to
**merge the long-lived `pinot-on-iceberg` worktree branch into `main`** and then **exercise it under
real-world scenarios** (real Iceberg catalog + S3, Redpanda ingestion, query, compare to Pinot). Read this
whole prompt before doing anything. Work in verifiable increments; do not rush the merge.

## 0. Orientation — read in this order
1. `docs/plans/2026-06-21-pinot-on-iceberg-STATUS.md` — THE live entry point (phase-by-phase status, build/run
   /e2e gotchas, worktree map). Authoritative.
2. `docs/plans/2026-06-20-pinot-on-iceberg-target-architecture.md` — the north star.
3. The single-copy design + step docs (the most recent, fully-implemented work):
   `2026-06-25-single-copy-sealed-storage-design.md`, `…-step2/step3/step4/step4.4-…`.
4. Project memory "Pinot-on-Iceberg Target" (it summarizes every committed step + the hard-won facts).

## 1. Where the work lives + current state (CRITICAL)
- ALL work is on the worktree `/home/jason/repos/rust-olap/.claude/worktrees/pinot-on-iceberg`, branch
  `pinot-on-iceberg`, **tip `03f77de`** (based on `main` @ `cb118ad`).
- **`main` is currently PRISTINE at `cb118ad`** — it has NEVER had this initiative. The branch contains a LOT:
  Phases 0,1,2a,2b,3,4a,5a,5b,5c.2,5d **AND** the just-completed single-copy sealed storage (steps 1–4). This
  is a big merge, not a small PR.
- The single-copy initiative is **complete + verified**: sealed data lives ONCE in Iceberg, read from Iceberg
  by every path (aggregation, native `SELECT *`, PK-index rebuild, stateless replica) for append-only AND
  upsert, on writer AND replica. The dual-write, the `tables/…` second copy (in the Iceberg-sink mode), and
  reconciliation are gone. Local-only and S3-without-Iceberg-sink modes are byte-for-byte unchanged.
- Shell `cd` into the worktree persists across Bash calls; prefer absolute paths under the worktree for
  Read/Edit/Write.

## 2. Build / test mechanics (non-negotiable on this machine)
- Every build/test REQUIRES `CARGO_NET_GIT_FETCH_WITH_CLI=true` — the `iceberg-rust` dep is **git-pinned to
  rev `b4c73df`** (crates.io 0.9.x is datafusion-52/arrow-57, incompatible with our datafusion-53/arrow-58).
  **Merging to main bakes this git dependency into main** — make sure that's acceptable (CI, other devs, and
  any release build will all need `CARGO_NET_GIT_FETCH_WITH_CLI=true` and network access to the git rev).
- Build/test with **`-j 2` ONLY** (higher swap-thrashes this box → ~50min hangs).
- **Pure Rust only** (no FFI/`-sys`); `rdkafka` is the sole approved FFI exception.
- **Pre-existing lint debt is real:** there is NO `rust-toolchain` pin and NO CI; clippy/fmt at the local
  toolchain has **~300+ pre-existing tree-wide findings** (esp. in `main.rs` and test modules). The standard
  on this initiative was **zero NEW findings in changed lines** — do NOT try to fix the pre-existing 300 as
  part of the merge. The `dead_code` lint does NOT flag orphaned `pub` items in the lib crate.
- fmt: `rustfmt --edition 2024 <files>` — never `cargo fmt` the whole tree (it churns unrelated files).

## 3. The merge — how to do it safely
1. **Pre-merge verification (do this first, on the branch):**
   - `CARGO_NET_GIT_FETCH_WITH_CLI=true cargo build -j 2` — clean.
   - Full non-container suite: `CARGO_NET_GIT_FETCH_WITH_CLI=true cargo test -j 2` — expect **~1358 passed /
     0 failed / 16 ignored**. (The `s3_upsert_concurrent` "responsive under concurrency" test is a known
     in-memory-store flake — if it fails in the full run, re-run it in isolation; it passes alone and has no
     sink/reconcile deps.)
   - **Run the Iceberg container e2e LIVE yourself** (subagents are sandboxed and can't; their self-reported
     passes can't be trusted). Setup: `systemctl --user start podman.socket`; export
     `DOCKER_HOST=unix://$XDG_RUNTIME_DIR/podman/podman.sock`, `TESTCONTAINERS_RYUK_DISABLED=true`,
     `CARGO_NET_GIT_FETCH_WITH_CLI=true`. Ryuk is OFF — clean leftovers between runs:
     `podman ps -a --format '{{.Names}}' | grep -iE 'minio|iceberg|/mc' | xargs -r podman rm -f` and the
     `flaredb` network equivalent. Run each `#[ignore]` suite `-- --ignored`. The headline ones:
     `iceberg_sink_e2e` (incl. `m3_flush_writes_no_tables_object_only_iceberg`), `iceberg_hybrid_e2e`,
     `iceberg_read_replica_e2e` (incl. `…serves_upsert_committed_with_validity_from_iceberg`),
     `iceberg_attach_e2e`, `iceberg_startree` e2e. All must pass live before merge.
2. **The merge itself:** confirm `main`'s tip is still `cb118ad` (nothing else landed). Then fast-forward /
   merge `pinot-on-iceberg` into `main`. Because main is pristine and the branch is based on it, this should
   be a clean fast-forward. **Confirm with Jason before pushing** (this is the moment the initiative becomes
   real on main). Do NOT force-push. After merge, re-run the full build + non-container suite on `main` to
   confirm nothing depends on worktree-only state.
3. **Backup branches** noted in the STATUS doc (`worktree-agent-…`) are subsumed and safe to delete once
   confident.

## 4. Real-world testing — what's NEW and what to exercise
The new capability is the **M3 "Pinot-on-Iceberg" deployment**: start the binary with the Iceberg sink
configured (`--iceberg-sink-uri/-warehouse/-namespace`, env `FLAREDB_ICEBERG_SINK_*`) + an S3 object store.
In that mode, **a sealed segment is written ONCE, through Iceberg** (no `tables/…` copy), and read from
Iceberg everywhere.

Scenarios to validate against real infra (the engine-mindset rule: reason at production scale, not demo
size):
- **Append-only ingest → seal → query.** Confirm NO `tables/…` object is ever written in S3 (only the Iceberg
  `wh/…` data files); aggregation (star-tree + plain scan) and `SELECT *` both return correct results from
  Iceberg.
- **Upsert ingest** (PK dedup). Confirm dead rows are excluded from aggregation AND bare `SELECT *` (the F2
  fix). On restart, the PK index rebuilds from the Iceberg copy (no local `data.parquet`).
- **Stateless read replica** (`--read-replica`): spin up a second binary pointed only at the Iceberg catalog +
  S3 + shared index store; confirm it serves committed append-only AND upsert data (validity from the shared
  store) with NO local `catalog.json`/data — the "spin up a node, query terabytes in S3" story.
- **SC-1 backpressure (the operational change to watch):** with single-copy, the seal IS the Iceberg commit.
  A seal failure fails the flush → existing Kafka-pause backpressure → consumption stops until Iceberg is
  reachable. **Test an Iceberg/S3 outage:** ingestion should pause + back up the mutable tier (memory), then
  resume on recovery; on crash-before-commit, recovery re-consumes from the Kafka watermark (no loss, no
  partial seal). This is the headline new failure mode — exercise it deliberately.
- **Compare to Pinot** on the same dataset (latency + correctness) — see the `query-benchmark` skill +
  `query_benchmark.sh`. Use a FROZEN dataset (stop producer → drain → stop Flink) per the local-benchmark
  memory.

**Deploy mechanics (from memory — follow exactly):**
- Build + ship the image via **podman build → push to ghcr → update k8s** (`podman build -t
  ghcr.io/jasadams/arcstream/flaredb:<version> -f Dockerfile .`, ~15–20 min). **Never `kubectl cp` a binary
  into a pod** (glibc mismatch) — always rebuild+push+update.
- Real infra: **NAS MinIO** at `192.168.1.100:9000` (creds in the `nas-minio-credentials` secret; buckets
  `pinot-segments`, `redpanda-tiered`). **Redpanda** tiered storage (90-day retention) offloads to NAS MinIO.
- For local runs of the arcstream dashboard on FlareDB, see the arcstream-local memory (podman compose, the
  gitignored override + the 3 compose workarounds).
- **Never restart individual Pinot containers** (ZK IP re-registration breaks) — use podman-compose down/up.

## 5. What is NOT covered yet (be honest about this in any status)
- **Multi-writer ingestion (Phase 5e)** is NOT built — today's ingestion is single-writer-per-partition
  (`assign()`, not consumer-group `subscribe()`). Multi-writer retention/compaction (segment *removal*) is
  also dep-blocked (iceberg-rust `b4c73df` has no delete-commit API; tracked by upstream PR #2203/#2678). So:
  run ONE writer per set of partitions; don't expect horizontal write scale-out.
- **The full Kafka-driven upsert-M3 ingest→seal→recovery LOOP e2e** was never run automatically — it needs a
  Kafka/Redpanda container harness that doesn't exist yet (it rides with 5e). The seal/PK/validity logic is
  covered by unit tests + equivalence to the proven recovery path + live writer-flush and live-replica e2e —
  but the *full loop under a real broker* is exactly what real-world testing now validates. **Watch the
  upsert seal + recovery path closely.**
- **Phase 2b live MoR-delete e2e** is dep-blocked (same no-delete-commit-API blocker); foreign-Iceberg deletes
  are gated fail-closed (`classify_delete`).

## 6. Hard-won facts (don't relearn)
- **iceberg-rust @ b4c73df handles OCC internally** — `Transaction::commit` retries retryable conflicts;
  `commit_segment` needs no manual retry loop.
- **Segment ids are deterministic** `{table}__p{part}__o{offset}` (idempotency key + the watermark/recovery
  offset source). The sink names each Iceberg data file `{segment_id}-{counter}.parquet`.
- **`ParquetSegment::row_count()` returns the VALID count for upsert** (bitmap cardinality), not the physical
  count — use `catalog_row_count()` for the physical count. (This bit the validity-on-scan work.)
- **`MemoryCatalog` + tempdir warehouse** enable container-free tests against real data files; for object-store
  unit tests, give each test a **unique bucket** (`build_object_store` caches one global `InMemory` per
  (endpoint,bucket) — shared buckets cause flaky-pass-then-fail).
- Sealed index sidecars (star-tree/inverted/range) are still written LOCALLY in step 4 (moving them to the
  shared index store is a later step); only the DATA copy moved to Iceberg-only.

## 7. Working with Jason
Fight Club: "no hacks, shortcuts, mocks and fake results"; no fallback/degraded code — fix root causes.
**Lead with what's broken/unverified.** Never claim something works without running the EXACT behavior (YOU
run container e2e + real-infra tests, not subagents). **Design-first for big/core-query-path changes**, and
when a manual test reveals an error, **write a failing test that reproduces it first, then fix**. When you hit
a real engineering problem, surface it with a recommendation and let him decide rather than barreling into a
risky rework. "What do you think?" means give an opinion only — don't act without an explicit go-ahead.
Commit/push only when asked; if on `main`, branch first. Keep the STATUS doc + project memory current.

## 8. First move
Confirm the branch tip is `03f77de` and `main` is `cb118ad`. Run the full non-container suite + the live
Iceberg container e2e on the branch (§3.1). Report the results, then **confirm the merge plan with Jason
before pushing to main.** Only after the merge is clean do you move to §4 real-world testing — start with the
append-only ingest→seal→query happy path on real MinIO, then upsert, then the replica, then the SC-1 outage
test. Bring failures back with the exact output.
