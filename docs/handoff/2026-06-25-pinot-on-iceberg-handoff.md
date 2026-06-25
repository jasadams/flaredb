# Pinot-on-Iceberg — Handoff (2026-06-25)

> **⚠️ DIRECTION CHANGE later the same day — read `docs/plans/2026-06-25-single-copy-sealed-storage-design.md`
> FIRST.** Jason decided (pre-prod, no data to migrate) to stop the dual-write: sealed data should exist
> **once**, written **through Iceberg**, read from Iceberg by every path — no separate FlareDB `tables/…`
> copy. The spike is DONE (iceberg-rust's `ParquetWriterBuilder` takes our `WriterProperties`, so the single
> copy keeps bloom/encodings). This **supersedes Phase 4b** and reframes the remaining work to that design's
> §7 sequencing. The "first move = 5e" guidance in §8 below is **superseded** — the single-copy storage
> unification comes first; 5e (multi-writer) follows it. Everything else in this handoff (phase status,
> build mechanics, hard-won facts, dep blockers, how to work with Jason) still holds.
>
> **Explicit acceptance criterion for the single-copy phase (Jason): NO DEAD CODE.** It removes more code
> than it adds — every obsoleted path must be *deleted, not orphaned* (no `#[allow(dead_code)]`, no
> commented-out blocks; delete the tests of removed paths). The compiler's `dead_code` lint does NOT catch
> orphaned `pub` items in the `rust_olap` lib crate, so each deletion increment must include a manual
> tree-wide `grep` audit + a removal inventory in its commit message. See the design's §10.

You are picking up a multi-session initiative to make FlareDB a **"Pinot-on-Iceberg"** engine: point at an
Iceberg catalog, query it, accelerate with star-tree indexes, seal real-time data *into* Iceberg, query a
hybrid of hot+cold tiers, and scale out statelessly — with **Iceberg as the durable source of truth**
instead of a hand-rolled catalog. Read this whole prompt before doing anything.

## 0. START HERE — orientation (read in order)
1. `docs/plans/2026-06-21-pinot-on-iceberg-STATUS.md` — THE live entry point. Phase-by-phase status,
   build/run/e2e gotchas, worktree map. Read first; keep it current.
2. `docs/plans/2026-06-20-pinot-on-iceberg-target-architecture.md` — north-star + original Open Decisions.
3. Per-phase design docs in `docs/plans/` (phase0…phase5de, phase5c, phase5d). Each was reviewed before impl.
4. Project memory "Pinot-on-Iceberg Target" (in `MEMORY.md`).

## 1. Where the work lives (CRITICAL)
- ALL work is on the worktree `/home/jason/repos/rust-olap/.claude/worktrees/pinot-on-iceberg`, branch
  `pinot-on-iceberg`, **tip `b9d63f3`** (based on `main` @ `cb118ad`).
- **`main` is PRISTINE** — never commit to or merge onto main. Jason's hard call: this initiative stays on
  the worktree, unmerged, until he says otherwise.
- Note: shell `cd`-into-the-worktree persists across Bash calls; absolute paths under the worktree are
  safest for Read/Edit/Write.

## 2. Build/test/run mechanics (non-negotiable on this machine)
- Every build/test REQUIRES `CARGO_NET_GIT_FETCH_WITH_CLI=true` (iceberg-rust git-pinned to `b4c73df`).
- Build/test with **`-j 2` ONLY** (higher swap-thrashes this box).
- Pure Rust only (no FFI/`-sys`; `rdkafka` is the sole approved exception). Non-Rust test tooling needs
  Jason's OK.
- Clippy pedantic+nursery, **zero NEW warnings in changed files**, no `#[allow]` (fix root cause). ~312
  pre-existing tree-wide findings exist — only assert zero new *in your lines* (filter clippy JSON by file +
  line region; the test modules + unchanged functions carry most pre-existing findings).
  - **Watch-out (bit me):** inserting a fn between an existing `#[allow(clippy::too_many_lines)]` and its
    target fn silently steals the allow. Place new items so existing attributes stay attached.
- fmt: `rustfmt --edition 2024 <yourfiles>` — never `cargo fmt` the tree (it churns unrelated files; I had
  to `git checkout` a stray reflow once). rustfmt may reflow your lines; re-run clippy after.
- **Contract-test-first**: assert the QUERY PATH (`assert_uses_index` / `QUERY_STATS.path` / the
  cold-segment set), not just results. Design-first for core query/storage changes (design doc → Jason's
  review → implement).
- **Container e2e (Iceberg)** — YOU run them live; subagents are sandboxed and can't, and their self-reported
  passes can't be trusted. All are `#[ignore]`. Setup: `systemctl --user start podman.socket`; export
  `DOCKER_HOST=unix://$XDG_RUNTIME_DIR/podman/podman.sock`, `TESTCONTAINERS_RYUK_DISABLED=true`,
  `CARGO_NET_GIT_FETCH_WITH_CLI=true`. Ryuk is OFF — clean leftover `minio|iceberg|/mc` containers and
  `flaredb` networks between runs:
  `podman ps -a --format '{{.Names}}' | grep -iE 'minio|iceberg|/mc' | xargs -r podman rm -f` and the
  network equivalent. Run with `-- --ignored --exact <fn> --nocapture`.

## 3. The loop (PROVEN end-to-end)
point at Iceberg → query → accelerate with star-tree → seal mutable segment → interoperable Iceberg commit +
Kafka watermark → crash-reconciled → hybrid query (Iceberg cold ∪ mutable hot, counted once) → committed
data served from Iceberg even **without** a star-tree (plain scan) → stateless cold read replica reads it
all from S3 with no local `catalog.json`. Indexes live in a shared index store, bound to snapshot-ids behind
an `IndexCatalog` seam; the one non-rebuildable owned state (upsert validity bitmaps) is shared too.

## 4. Status

**DONE + VERIFIED** (live where containers apply; container-free contract tests otherwise):
- **Phase 0** — foreign Iceberg read (`ATTACH ICEBERG CATALOG`), `src/iceberg_attach.rs`.
- **Phase 1** — `IndexCatalog` seam, `src/index_catalog.rs`.
- **Phase 2a** — star-tree over append-only foreign Iceberg, `src/iceberg_startree/*`.
- **Phase 2b** — MoR via `classify_delete` fail-closed gate + post-delete `to_arrow`; container-free proof
  (`tests/iceberg_mor_postdelete.rs`). Live MoR e2e is dep-blocked (see §6).
- **Phase 3** — seal→commit + watermark, `src/iceberg_sink.rs` + `maybe_commit_to_iceberg` in
  `src/ingestion/task.rs` + reconciliation + `--iceberg-sink-*` CLI.
- **Phase 4a** — hybrid hot∪cold, `SegmentQueryPlanner::owned_hybrid_split`, `tests/iceberg_hybrid_e2e.rs`.
- **Phase 5a** — stateless cold read replica + `--read-replica` CLI; `src/read_replica.rs`
  (`build_engine` = single source of truth), `run_read_replica` in main.rs;
  `tests/iceberg_read_replica_e2e.rs` drives the production builder.
- **Phase 5b** — catalog-driven recovery: `merge_resume_offsets` in `src/recovery.rs` seeds resume offsets
  from `IcebergSink::current_watermark` (per-partition max merge with the local `offsets.json` cache).
- **Phase 5c.2** — shared immutable versioned validity bitmaps (the one non-rebuildable owned state),
  `src/shared_validity.rs`; wired into flush (publish) + recovery (local-first, shared fallback).
  Under **Decision C2a = PK-co-partitioning** (single-writer-per-segment).
- **Phase 5d** — D1 spike (iceberg-rust handles OCC internally → no retry loop needed) + `IcebergScanSegment`
  (`src/iceberg_startree/scan_segment.rs`): committed data served from Iceberg **without** a star-tree
  (plain `to_arrow` scan + `execute_scan_query_public`). Wired into `owned_hybrid_split`; **append-only
  gated**. 2 live planner-path e2e pass. This demoted `catalog.json` for committed serving on the
  **SegmentQuery** path.

**DESIGNED, not (fully) built:**
- **Phase 4b** — *serving half DONE via 5d*; **delete-our-copy half DEFERRED** (entangled — see §5).
- **Phase 5c.1** — sharing rebuildable index sidecars: reframed as a deferred **failover-latency
  optimization** (sidecars rebuildable from the shared Parquet via the S3-aware indexer), not a blocker.
- **Phase 5e** — multi-WRITER ingestion (Kafka consumer-group `subscribe()` + rebalance). Designed in
  `2026-06-22-phase5de-multiwriter-design.md`. **The big remaining build.**

**REMAINING (priority is Jason's call — see §8):**
1. **Phase 5e — multi-writer ingestion.** Swap the per-partition `assign()` model for `subscribe()` +
   rebalance callbacks (a real ingestion-bootstrap rewrite). Needs a **Kafka/Redpanda container harness**
   for live proof. Includes finishing the `catalog.json` demotion for recovery/partition-handoff (serving is
   done). 5d's D1 finding means **no OCC retry loop is needed** (iceberg-rust does it). Write a focused
   5d/5e partition-handoff design pass before coding.
2. **4b delete-our-copy** (storage optimization, bounded value) — needs the OlapSchema native-scan path to
   also read committed data from Iceberg (§5) + a delete/GC mechanism + the local-as-cache model. Rides with
   the local-as-cache work, naturally alongside/after 5e.
3. **Upsert cold-scan** — `IcebergScanSegment` is append-only gated; serving *upsert* committed data from
   Iceberg means applying the shared validity bitmap (5c.2) to the scanned rows. Completes 5d for upsert.
4. **Phase 6** — migrate the index overlay onto Iceberg's secondary-index spec (far future).

## 5. Hard-won facts (don't relearn)
- **iceberg-rust @ b4c73df handles OCC internally** (D1 spike): `Transaction::commit` refreshes +
  re-applies `fast_append` on the latest snapshot and retries retryable `CatalogCommitConflicts` (REST 409 /
  in-process requirement check) with backoff up to `commit_num_retries`=4. `commit_segment` needs NO retry
  loop; a conflict only surfaces if retries are exhausted. Proven by
  `iceberg_sink::tests::concurrent_appends_from_same_base_both_land`.
- **5c.1 immutable sidecars are rebuildable** from the shared Parquet via the existing S3-aware
  `BackgroundIndexer` — so sharing them is an optimization, not a correctness blocker. The ONLY
  non-rebuildable owned state is the upsert validity bitmap (→ 5c.2, done).
- **5d serving covers only the `SegmentQuery` (aggregation) path.** The `OlapSchema` native-scan
  `TableProvider` (`schema_provider.rs:209`, `SELECT *`/non-aggregation) still reads committed data from the
  local `tables/…` S3 copy. This is why the 4b copy-delete can't ship without also giving the native-scan
  path an Iceberg cold read — else `SELECT *` on committed data regresses.
- **`IcebergScanSegment` scans the CURRENT snapshot**, which references all committed data files
  cumulatively → one scan segment serves the entire committed set; `local_tail_segments` keeps only the
  uncommitted tail local. `to_arrow` applies Iceberg deletes but NOT the upsert validity bitmap (→
  append-only gate).
- **The a1 duplication is CORRECT, not a compromise:** `flush.rs` writes Parquet with no Iceberg field-id
  metadata, so registering our copy would commit unreadable-by-other-engines files. The sink writes a proper
  field-id'd copy; the 2×-S3 cost is bounded/transient (cold data), removed when the delete half ships.
- **Segment ids are deterministic** `{table}__p{part}__o{offset}` (idempotency key + reconciliation offset
  source). The sink names each Iceberg data file with the segment id.
- **`MemoryCatalog` (in-process) + a tempdir warehouse** enable container-free tests that exercise real
  data files through `to_arrow` (the sink writes a real Parquet to the tempdir; `to_arrow` reads it back).
  For object-store unit tests, `ObjectStorageConfig{endpoint:"memory://"}` — but `build_object_store` CACHES
  one global `InMemory` per (endpoint,bucket,…) key, so **give each test a unique bucket** for isolation
  (this bit me as flaky-passing-then-failing).
- **The shared index store** is sourced from `IcebergStarTreeRegistry::shared_index_store()` (config +
  prefix); threaded into the flush path via `LoopContext`, read directly from `repl_state` in recovery.

## 6. Dependency blockers (verified)
- iceberg-rust `b4c73df` (== upstream main; crates.io 0.9.x is datafusion-52/arrow-57, incompatible with our
  53/58). `iceberg-storage-opendal` (opendal-s3, pure Rust) required.
- **No delete-commit API at `b4c73df`** (`FastAppendAction` rejects non-Data; no `RowDelta`). Consequences:
  (a) the **Phase 2b live MoR e2e is BLOCKED** (a committed MoR delete can't be authored — the production
  path is proven container-free; only the live e2e is gated); (b) **multi-writer retention/compaction**
  (segment *removal*) is blocked → maintenance stays single-writer until it lands. Tracked by upstream PRs
  #2203/#2678. When #2203 merges, bump the rev (version-safe — main still pins arrow 58 / datafusion 53.1.0)
  and un-`#[ignore]` the MoR e2e.

## 7. Working with Jason
Fight Club: "no hacks, shortcuts, mocks and fake results"; no fallback/degraded code — fix root causes.
**Lead with what's broken/unverified**; never claim something works without running the exact behavior (YOU
run container e2e, not subagents). **Design-first for big/core-query-path changes.** When you hit a real
engineering problem mid-implementation, **surface it with a recommendation and let him decide** rather than
barreling into a risky rework — several phases here ended in "recommend defer/fold into later phase" and he
accepted (5c.1, the 4b delete, the a2 single-write). "What do you think?" means give an opinion only — don't
act without an explicit go-ahead. Work in verifiable increments; commit each with a thorough message; keep
the STATUS doc + project memory current.

## 8. First move
Read the STATUS doc; confirm the tip is `b9d63f3` on `pinot-on-iceberg`. The single-node + read-replica
product is **complete and clean** at 5d — a good milestone. The headline remaining value is **Phase 5e
(multi-writer ingestion)**, which is genuinely distributed, needs a Kafka/Redpanda container harness, and
deserves its **own focused design pass** (partition-handoff recovery, rebalance-during-flush, the
`subscribe()` rewrite) before coding — confirm scope/appetite with Jason first, since multi-writer is an
explicit "do we want horizontal write scale-out now?" investment. The smaller tracked follow-ups (4b
delete-our-copy, upsert cold-scan) can slot around it. Do NOT start 5e coding without Jason's go-ahead on
the design.
