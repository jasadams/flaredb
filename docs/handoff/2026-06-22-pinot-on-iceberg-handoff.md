# Handoff: Pinot-on-Iceberg initiative (FlareDB)

You are picking up a multi-session initiative to build FlareDB's **"Pinot-on-Iceberg"** capability:
point the engine at an Iceberg catalog, query it, accelerate it with star-tree indexes, seal real-time
data into Iceberg, query a hybrid of hot+cold tiers, and scale out statelessly. Read this whole prompt
before doing anything.

---

## 0. START HERE — orientation (read in this order)

1. `docs/plans/2026-06-21-pinot-on-iceberg-STATUS.md` — **THE live entry point.** Phase-by-phase status,
   what's DONE+VERIFIED, what remains, build/run/e2e gotchas, the worktree map. Always read it first and
   keep it current as you work.
2. `docs/plans/2026-06-20-pinot-on-iceberg-target-architecture.md` — the **north-star** architecture +
   the original "Open Decisions". Read before touching catalog / seal / index-binding / multi-node code.
3. The per-phase design docs (all in `docs/plans/`), each reviewed+approved before implementation:
   `2026-06-20-phase0-iceberg-read-implementation.md`, `2026-06-20-phase1-indexcatalog-design.md`,
   `2026-06-21-phase2-startree-on-iceberg-design.md`, `2026-06-21-phase2b-startree-mor-deletes-design.md`,
   `2026-06-21-phase3-seal-to-iceberg-commit-design.md`, `2026-06-21-phase4-hybrid-query-design.md`,
   `2026-06-22-phase4b-drop-duplication-design.md`, `2026-06-22-phase5-stateless-compute-design.md`.
4. Project memory "Pinot-on-Iceberg Target" (in MEMORY.md) — a condensed pointer to all of the above.

---

## 1. Where the work lives (CRITICAL)

- **ALL work is on the worktree** `/home/jason/repos/rust-olap/.claude/worktrees/pinot-on-iceberg`,
  branch `pinot-on-iceberg`, tip `e26dbb3`, based on `main` @ `cb118ad` (FLA-123 #99).
- **`main` is PRISTINE and stays that way** — never commit to or merge onto main. Jason's hard call:
  this whole initiative lives on the worktree, unmerged, until he decides otherwise.
- There is a separate pre-existing `fla-124-contract-test` worktree — leave it alone.
- **Worktree-base gotcha:** if you delegate to an isolation/worktree subagent, it forks from `main` by
  default, which is the WRONG base. Always branch from `pinot-on-iceberg`, and `git merge-base <branch> main`
  before consolidating anything.

---

## 2. Build / test / run mechanics (this machine — non-negotiable)

- **Every build/test REQUIRES** `CARGO_NET_GIT_FETCH_WITH_CLI=true` (iceberg-rust is git-pinned to rev
  `b4c73df`; cargo needs the CLI git fetcher).
- **Build/test with `-j 2` ONLY.** Higher parallelism swap-thrashes this box (a 50-min hang has happened).
  Run clippy once with `--message-format=json` and filter, rather than repeatedly.
- **Pure Rust policy:** no C/C++ FFI, no `-sys` crates. The ONLY approved FFI exception is `rdkafka`. If a
  task needs a non-Rust dep, STOP and ask Jason. (Even non-Rust *test* tooling needs his OK — see §6.)
- **Clippy:** pedantic + nursery, **zero warnings in changed files**, **no `#[allow]`** — fix root cause.
  Note: there are ~312 PRE-EXISTING tree-wide clippy/fmt findings (no toolchain pin, no CI). Only assert
  **zero NEW** findings in the lines/files you changed; leave pre-existing ones in untouched code alone.
- **fmt:** `cargo fmt --check` clean for your files. **Do NOT fmt-churn unrelated pre-existing files** into
  your diff (e.g. `parquet_metadata_cache.rs`, the fla120 test). Run `rustfmt --edition 2024 <yourfile>`
  on just your files; never `cargo fmt` the whole tree.
- **Contract-test-first** (CLAUDE.md "index usage is a first-class test requirement"): for anything touching
  an index/query path, write a test that asserts the QUERY PATH (`assert_uses_index` / `QUERY_STATS.path` /
  segment-set assertions), not just result correctness — a test that passes without the index existing is
  unacceptable. Write the failing/deterministic test FIRST, then implement.
- **Workflow:** design-first for anything touching core query/storage paths (write a design doc in
  `docs/plans/` → get Jason's review → implement). That's how every phase here was done.

### Container e2e tests (Iceberg) — the orchestrator (YOU) must run these live
Subagents are sandboxed (no podman socket); they CANNOT run container tests and you must not trust an
agent's self-reported container-e2e pass. Run them yourself:
```sh
systemctl --user start podman.socket
export DOCKER_HOST="unix://${XDG_RUNTIME_DIR}/podman/podman.sock"
export TESTCONTAINERS_RYUK_DISABLED=true
export CARGO_NET_GIT_FETCH_WITH_CLI=true
# Ryuk is OFF → clean leftovers BETWEEN runs:
podman ps -a --format '{{.Names}}' | grep -iE 'minio|iceberg|/mc' | xargs -r podman rm -f
podman network ls --format '{{.Name}}' | grep -i flaredb | xargs -r podman network rm -f
cargo test --test <name> -j 2 -- --ignored --exact <test_fn> --nocapture
```
All Iceberg e2e tests are `#[ignore]` (need MinIO + iceberg-rest containers). The per-test harnesses now use
**per-test-unique container names (PID + token)** so a suite can run concurrently — earlier they collided on
a fixed `minio` name (fixed in commit `049456a`). Always clean leftover containers/networks after a run.

---

## 3. The architecture in one paragraph (the loop, all PROVEN)

Real-time data streams from Kafka into native mutable segments (the **hot tier**, recoverable by replay).
**Sealing** a mutable segment writes it as an **Iceberg append-only snapshot** (Phase 3), stamping the Kafka
offset watermark into the snapshot summary; sealing is best-effort and crash-reconciled, so Iceberg never
gates ingestion. **Star-tree indexes** accelerate aggregations over both foreign Iceberg tables and our own
sealed (owned) Iceberg data (Phases 2/4), with artifacts in a **separate shared index store** (never the
user's data bucket), bound to snapshot-ids behind an `IndexCatalog` seam (Phase 1). A **hybrid query**
(Phase 4a) serves committed cold data from the owned Iceberg star-tree ∪ fresh data from the mutable tier,
counted exactly once. And a **stateless read replica** (Phase 5a) serves committed cold data purely from
shared Iceberg + the index store with **no local `catalog.json`** — the "spin up a node, query terabytes in
S3" differentiator. `main` is pristine; everything is on the `pinot-on-iceberg` worktree.

---

## 4. Phase status — what's DONE+VERIFIED vs designed vs remaining

**DONE + VERIFIED (live where containers apply):**
- **Phase 0** — `ATTACH ICEBERG CATALOG <name> OPTIONS(uri=,warehouse=)` reads foreign Iceberg via REST
  catalog. `src/iceberg_attach.rs`. e2e: `tests/iceberg_attach_e2e.rs`.
- **Phase 1** — `IndexCatalog` seam (`src/index_catalog.rs`): `DataBinding{table, data_file, snapshot}` +
  `ManifestIndexCatalog`. Migration-ready binding (snapshot-id + data-file paths), never persisted.
- **Phase 2a** — star-tree over **append-only** foreign Iceberg. `src/iceberg_startree/*` (registry,
  source, segment, build, ddl). `CREATE/DROP STARTREE INDEX ON cat.ns.table`. Two seams: optimizer
  config-lookup (SEAM 1) + segment resolution (SEAM 2). e2e: `tests/iceberg_startree_e2e.rs`.
- **Phase 2b** — star-tree over **merge-on-read** Iceberg. `classify_delete` fail-closed gate in
  `src/iceberg_startree/build.rs` (position-Parquet + scalar-equality deletes are APPLIED by iceberg-rust's
  `to_arrow()`; Puffin deletion vectors + list/map-equality REFUSED). MoR builds read POST-DELETE rows via
  `to_arrow()`. **Container-free proof** `tests/iceberg_mor_postdelete.rs`. The full ATTACH→serve MoR
  container e2e is `#[ignore]`/BLOCKED — see §6.
- **Phase 3** — seal → Iceberg commit. `src/iceberg_sink.rs` (`IcebergSink`): `commit_segment` writes the
  segment's batches as an Iceberg data file (via iceberg-rust's `DataFileWriter` — "a1", a transient 2×-S3
  duplication) + `fast_append` stamping `flaredb.kafka.offsets`/`.segment_id`/`.schema_id`; idempotent on
  the deterministic segment id `{table}__p{part}__o{offset}`. `OffsetWatermark` codec. Lazy
  `create_namespace`/`create_table`. **Reconciliation** (`collect_reconcile_candidates` +
  `reconcile_candidates`) re-commits locally-sealed-but-missing segments at startup. Wired into the seal
  path (`src/ingestion/task.rs` `maybe_commit_to_iceberg`, called from `flush_segment`). CLI:
  `--iceberg-sink-uri/-warehouse/-namespace` (env `FLAREDB_ICEBERG_SINK_*`), built in `main.rs`.
  e2e: `tests/iceberg_sink_e2e.rs` + a `MemoryCatalog` (container-free) seal-hook test in task.rs.
- **Phase 4a** — hybrid query. `SegmentQueryPlanner::owned_hybrid_split` in `src/query_exec.rs` (gated on a
  Ready owned star-tree for the CURRENT snapshot → `committed == covered`): cold from the owned Iceberg
  star-tree (`IcebergSegmentSource`), local = `local_tail_segments` (uncommitted only), mutable unchanged.
  Sink registered for reads under `OWNED_CATALOG_NAME = "flaredb-owned"`. **Airtight live e2e**
  `tests/iceberg_hybrid_e2e.rs` (`hybrid_no_double_count_across_seal` — a sentinel row distinguishes
  served-from-Iceberg-with-local-excluded vs local-served vs double-count).
- **Phase 5a** — stateless cold read replica. `IcebergSink::{set/get_table_star_tree_config (Iceberg table
  property `flaredb.config.star_tree`), table_arrow_schema, list_owned_tables, hydrate_replica_catalog}` +
  `IcebergStarTreeRegistry::discover_ready_artifact` (rebuild Ready state from the shared index store).
  Writer auto-publishes the config on seal. **Live e2e** `tests/iceberg_read_replica_e2e.rs`
  (`read_replica_serves_committed_from_iceberg` — fresh sink/registry/temp-dir, asserts NO `catalog.json`,
  matches the writer).

**DESIGNED (decided/decomposed, not implemented):**
- **Phase 4b** (eliminate the a1 2×-S3 duplication) — **folded into Phase 5's multi-writer track.**
  `docs/plans/2026-06-22-phase4b-drop-duplication-design.md`. Deleting our copy needs an `IcebergScanSegment`
  (cold without a star-tree) and inverts "Iceberg never gates serving" + regresses non-star-tree'd reads to a
  plain scan — only worth it under Phase 5's local-as-cache model.
- **Phase 5** (stateless multi-binary) — `docs/plans/2026-06-22-phase5-stateless-compute-design.md`.
  Decomposed read-replica-FIRST (done as 5a) then multi-writer. **Decisions APPROVED by Jason:** config
  store = Iceberg table properties; authoritative segment list = Iceberg snapshots + OCC; partition
  assignment = Kafka consumer-group `subscribe`; read-replica scope = committed-cold-only; sequencing =
  read-replica-first.

**REMAINING (in priority order — pick up here):**
1. **5a follow-up: the `--read-replica` CLI mode** in `main.rs` — a flag that builds the engine from
   `IcebergSink::hydrate_replica_catalog` (+ registry discovery) instead of `catalog.json`, with no
   ingestion. Small operator plumbing; the capability is fully proven. Mirror the writer-engine wiring in
   `main.rs` + the replica-engine in `tests/iceberg_read_replica_e2e.rs::build_query_engine`.
2. **5b: catalog-driven recovery** — seed per-partition Kafka resume offsets from `IcebergSink::current_watermark`
   (the seam exists at `src/recovery.rs:~367/~382`, currently uses `offsets.json`). Mechanical; low-risk;
   keep `offsets.json` as a fast-path cache initially.
3. **Multi-writer track (the genuinely-distributed phase; absorbs 4b):**
   - **5c** — write owned-segment index sidecars (star-tree/inverted/range/bloom) + validity bitmaps to the
     SHARED index store (today they're local-only — the B3 block), bound via the Phase-1 `IndexCatalog`.
   - **5d** — make **Iceberg the authoritative segment list + OCC** (committed set from snapshots; the
     uncommitted tail per-writer-partition) → `catalog.json` finally stops being source of truth (the B2
     block: today it's last-writer-wins atomic-rename with no OCC; `version` is a format marker, not CAS).
   - **5e** — **partition ownership** via Kafka consumer-group `subscribe()` (replace the manual `assign()`
     in `src/ingestion/task.rs`; today single-node-owns-all-partitions, no rebalance — the B4 block).
   - Then drop our a1 copy + add the `IcebergScanSegment` (the 4b work) once cold reads are always servable.
4. **Phase 6** — migrate the index overlay onto Iceberg's (not-yet-shipped) secondary-index spec; swap
   behind the `IndexCatalog` trait. Our blobs are rebuildable from ground truth, so this is a re-index, not
   a data migration. Far future.

---

## 5. Key invariants & hard-won facts (don't relearn these)

- **a1 duplication is the CORRECT Phase-3 choice, not a compromise.** `flush.rs` writes Parquet with a plain
  `ArrowWriter` (NO Iceberg field-id metadata). So "register our copy as an Iceberg DataFile" (a2-manual)
  would commit field-id-less files Iceberg engines can't reliably read — defeating interoperability. The
  sink writes a proper field-id'd copy via iceberg's `DataFileWriter`; the 2×-S3 cost is bounded/transient
  and removed in the Phase-5 multi-writer track.
- **Hybrid gating (Phase 4a refinement):** the hybrid only engages when the owned star-tree is **Ready for
  the CURRENT snapshot** (reuse `IcebergStarTreeRegistry::should_rewrite`). That makes `committed == covered`
  and sidesteps the star-tree-lag undercount hole. Without a current owned star-tree it falls back to today's
  all-local path (byte-for-byte). The classifier (`local_tail_segments`) keys on per-segment-id membership,
  robust to non-contiguous commits.
- **The owned star-tree's "Ready" state is in-memory** in the registry; a fresh replica / restarted writer
  must rebuild it from the shared index store via `discover_ready_artifact` (the artifact is source of
  truth). `object_storage` has no `head` yet — discovery uses `get_object_bytes` to check existence (a small
  startup cost; add a `head` later to avoid the double-download).
- **Segment ids are deterministic:** `{table}__p{partition}__o{offset}`. This is the idempotency key for
  commits AND the watermark/offset source for reconciliation (`parse_segment_offset`).
- **Multi-seal data-file collision (fixed):** the sink names each Iceberg data file with the unique segment
  id as prefix; a fixed prefix collided on the 2nd seal of a table (caught by a `MemoryCatalog` test).
- **`MemoryCatalog` (in-process, in-memory FileIO) is your friend for container-free Iceberg tests** — it
  supports `create_table`/`fast_append`/`update_table_properties`/`to_arrow`. Used in the task.rs and
  iceberg_sink.rs unit tests. The in-memory object store seam is `ObjectStorageConfig{ endpoint:
  "memory://" }` (`IN_MEMORY_ENDPOINT`) — same in-memory store per bucket within a process.

---

## 6. Dependency blockers (verified — don't waste time re-discovering)

- **iceberg-rust pinned to `b4c73df`** (== upstream `main` as of 2026-06-19; crates.io 0.9.x is
  arrow-57/datafusion-52, incompatible with our arrow-58/datafusion-53). A 4th dep
  `iceberg-storage-opendal` (feature `opendal-s3`, pure Rust) is required (`RestCatalog` needs a
  `StorageFactory`).
- **No delete-commit API at `b4c73df`.** `FastAppendAction` is the only snapshot producer and rejects
  non-`Data` content; there is NO `RowDelta`/`add_delete_files`/`MergeAppend`. So a *committed* merge-on-read
  delete file **cannot be authored** → the full MoR serve/refuse container e2e is BLOCKED (the
  `apply_delete_on_events` stub `panic!`s). It's tracked by upstream PRs **#2203 (RowDelta)** + **#2678
  (deletion vectors)**, both OPEN/unmerged. When one merges to main, bump the `rev` (version-safe — main
  still pins arrow 58 / datafusion 53.1.0) and un-`#[ignore]` the MoR e2e. **PyIceberg can't author MoR
  deletes either** (copy-on-write fallback; issue #1078 open) — "use Python" does NOT unblock it; only Spark
  (a JVM dep Jason declined) could. The MoR production path is proven by `tests/iceberg_mor_postdelete.rs`
  (container-free, drives iceberg-rust's reader over a hand-built `FileScanTask` with a real equality-delete
  file) + `classify_delete` unit tests, so the gap is the live e2e only.

---

## 7. How to work with Jason (from this initiative's history)

- He is the product owner / "Fight Club" partner. First rule: **"no hacks, shortcuts, mocks and fake
  results."** No fallback/degraded-mode code — fix root causes.
- **Lead with what's broken/unverified, not what works.** Report the gaps and the verification status
  honestly; never claim something works without running the exact behavior (esp. container e2e — you run
  those, not subagents).
- He likes **design-first** for big/core changes and will review design docs. When you find a real
  engineering problem mid-implementation (e.g. the star-tree-lag hole, the a2 interoperability issue, the
  delete-commit blocker), **surface it with a recommendation and let him decide** — don't barrel into a
  risky rework. Several phases here resulted in "recommend defer / fold into a later phase" and he accepted.
- He often defers to your recommendation ("go with your recommendation") but wants the analysis first.
- Work in verifiable increments; commit each with a thorough message; keep the STATUS doc current; update
  the project memory when the big picture changes.

---

## 8. Suggested first move

Read the STATUS doc, confirm the tip is `e26dbb3` on `pinot-on-iceberg`, then either (a) finish the small
**5a `--read-replica` CLI** to make the replica operator-launchable, or (b) start **5b (catalog-driven
recovery)** — both are low-risk and well-scoped. The big chapter after that is the **multi-writer track
(5c→5d→5e)**, which is genuinely distributed-systems work and deserves its own design pass (decisions are
already approved; write the detailed 5d/5e design before coding). Confirm direction with Jason if unsure.
