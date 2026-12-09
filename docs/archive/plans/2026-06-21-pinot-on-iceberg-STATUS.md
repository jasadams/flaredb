# Pinot-on-Iceberg — Build Status & Worktree Map

**Date:** 2026-06-21 (DIRECTION CHANGE noted 2026-06-25)

> **⚠️ DIRECTION CHANGE (2026-06-25) — read `2026-06-25-single-copy-sealed-storage-design.md` first.
> APPROVED by Jason 2026-06-25; implementing per §7 (SC-1 accepted with freeze/commit decoupled from
> consumption; Path #2 = thin IcebergScanSegment provider; Path #4 = sidecars from seal-time batches;
> star-tree cadence deferred to step 5). Step 1 (WriterProperties into the sink write) DONE+VERIFIED
> (commit d56f891). Step 2 (replica native `SELECT *` of sealed data from Iceberg, append-only + replica-only)
> DONE+VERIFIED LIVE — design `2026-06-25-single-copy-step2-native-scan-design.md`. Step 3 (rebuild sources;
> design `2026-06-25-single-copy-step3-rebuild-sources-design.md`) DONE+VERIFIED — collapsed to: range index
> builds from the in-memory batch (PK-rebuild/indexer already follow parquet_location → repoint folds into
> step 4). Next = step 4, the single-write flip (the big one): sink writes the only copy from the sorted
> merged batch, parquet_location → Iceberg, delete local copy + reconciliation + local-tail classifier.
> Step 4 DESIGNED + APPROVED (`2026-06-25-single-copy-step4-flip-design.md`): SC-2 keep M2/local (flip M3 =
> Iceberg-sink-configured only); SC-1 via existing Kafka-pause backpressure (fail-the-seal); rolling
> multi-file = fail-seal guard; replica-upsert-native-scan + F2 = separate follow-up; sidecars stay local
> (→ step 5). Decomposed 4.1a/4.1b/4.1c/4.2/4.3. **4.1a (c3251ef)** commit_segment returns CommittedSegmentInfo +
> **4.1b DONE+VERIFIED (commit 23f67f5): the flip for APPEND-ONLY M3** — IcebergSegmentWrite threaded into
> flush_batches_with_cube; M3 commits the sorted merged to the sink (the ONE write) + parquet_location =
> Iceberg URL; no local data.parquet/tables/…; sidecars still from merged; SC-1 fail-seal via Kafka-pause.
> M1/M2 unchanged. LIVE e2e m3_flush_writes_no_tables_object_only_iceberg (no tables/… object) + sink/hybrid/
> replica e2e green; suite 1359/0/14. **4.1c DONE+VERIFIED (commit 3882d47): upsert-M3 flip** —
> is_single_write = iceberg_sink.is_some(); flush-time PK-rebuild re-reads PK cols from the Iceberg copy for
> M3 (read_record_batches, design path #3, = recovery primitive) via new rebuild_segment_index_from_batches;
> M1/M2 keep local-file rebuild. **ALL M3 now single-write** (append-only + upsert). Unit test + suite
> 1360/0/15; M1/M2 upsert unchanged. (Full upsert-M3 loop e2e rides w/ Kafka harness per 5e.) **4.2 DONE+VERIFIED
> (commit 3b2970e): reconciliation deleted** (reconcile_candidates/reconcile_one/collect_reconcile_candidates/
> ReconcileCandidate/committed_snapshot_for + only-by-reconcile helpers + 3 tests + main.rs startup block;
> tree-wide grep 0 refs; suite 1357/0/15). **4.3 GROUNDED FINDING (not a deletion):** the classifier is
> REPURPOSED, not dead — local_tail_segments is always-empty post-4.1c AND there's no double-serve (cold
> non-empty ⟹ tail empty; upsert-no-star-tree returns segment_metas directly → build_cached_segments serves
> them as ParquetSegment over the Iceberg parquet_location WITH validity = the load-bearing upsert committed
> serving until a validity-aware cold scan exists =4.4). owned_hybrid_split/owned_iceberg_scan_split/
> committed_segment_ids/current_snapshot_id all route serving; local_tail_segments is benign+defensive
> (relevant again for 5e). NO dead code to delete, no double-serve to fix. **Step 4 NO-DEAD-CODE satisfied by
> 4.2; the true classifier collapse folds into 4.4** (validity-aware upsert cold scan). STEP 4 SUBSTANTIVELY
> COMPLETE: single-write flip (4.1a/b/c) + reconciliation deleted (4.2). **4.4 IN PROGRESS** (design
> `2026-06-25-single-copy-step4.4-upsert-read-design.md`): **4.4a DONE+VERIFIED (commit c14fa9d) = F2 fix** —
> bare SELECT * applies the upsert validity bitmap on the native scan (OlapSchema carries the BitmapRegistry;
> SegmentTable attaches validity ∩ match unconditionally; new valid_doc_ids_snapshot/catalog_row_count;
> caught row_count()=valid-count so compare to physical catalog_row_count). Contract test; suite 1358/0/15.
> **4.4b DONE+VERIFIED (commit 00e29b4) = replica upsert serving** (build_engine
> BitmapRegistry threaded into planner + OlapSchema; hydrate_replica_catalog registers upsert segments +
> loads validity from the shared store via fetch_current; LIVE replica e2e: invalidated row excluded from
> SELECT * + GROUP BY, from Iceberg + shared validity, no local copy). **SINGLE-COPY INITIATIVE (steps 1–4)
> COMPLETE: sealed data lives ONCE in Iceberg, read from Iceberg by every path (aggregation, native scan,
> PK-rebuild, replica) for append-only AND upsert, on writer AND replica; dual-write + reconciliation gone.**
> NEXT = 5e multi-writer ingestion (the big distributed track; needs a Kafka/Redpanda container harness) —
> Jason's call.**
> Jason's call: pre-prod, stop the dual-write. Sealed data should exist **once**, written **through
> Iceberg**, read from Iceberg by every path — no separate FlareDB `tables/…` copy. Spike DONE:
> iceberg-rust's `ParquetWriterBuilder::new` takes our `WriterProperties` directly, so the single copy keeps
> all bloom/encoding optimizations. This **supersedes Phase 4b** (no second copy to delete — we never write
> one) and subsumes the upsert-cold-scan gap + the OlapSchema-native-scan gap (all sealed reads unify on
> Iceberg). It also **simplifies**: sealed ⟺ in Iceberg, so reconciliation + the committed-vs-local-tail
> classifier collapse. The "5e next" framing below is **deprioritized** behind this storage unification.
> Phases 0–5d below remain accurate; the *remaining-work* framing is now the single-copy design's §7.
**Branch:** `pinot-on-iceberg` (this branch) — based on `cb118ad` (latest `main`, FLA-123 #99)
**`main` is PRISTINE** — this initiative is deliberately kept on a worktree, NOT merged to main (Jason's call).

## Where the work lives

| Worktree | Branch | Purpose |
|---|---|---|
| `/home/jason/repos/rust-olap` | `main` @ `cb118ad` | untouched trunk — do not commit initiative work here |
| `.claude/worktrees/pinot-on-iceberg` | `pinot-on-iceberg` | **the integration branch — all Pinot-on-Iceberg work** |
| `.claude/worktrees/fla-124-contract-test` | `fla-124-contract-test` | unrelated, pre-existing — leave alone |

Backup branches retained (subsumed into `pinot-on-iceberg`, safe to delete once confident):
`worktree-agent-a5a7a83074c6837fa` (Phase 0), `worktree-agent-ab8ff4ebfc2e93c93` (Phase 1),
`worktree-agent-adc83a0ac1172fc5c` (abandoned Phase 0 dep-gate attempt).

## Branch history (linear on `pinot-on-iceberg`)

```
cb118ad  (main) FLA-123 point lookups (#99)
  └─ 526b6ab  Phase 1: IndexCatalog seam
       └─ ce7f360  Phase 0: ATTACH ICEBERG CATALOG (Iceberg REST read)
            └─ 75fd15d  docs: target architecture + Phase 0/1 design notes
                 └─ 454d5ad  docs: this STATUS doc (initial)
                      └─ e09c6a2  docs: Phase 2 (star-tree over Iceberg) design
                           └─ 8b50ed7  Phase 2a: star-tree over foreign Iceberg (TIP)
```

## Phase status

- **Phase 0 — DONE + VERIFIED end-to-end.** `ATTACH ICEBERG CATALOG <name> OPTIONS(uri=, warehouse=)`
  registers an Iceberg REST catalog into the DataFusion `SessionContext`; `SELECT` over foreign Iceberg
  tables works alongside native segment tables. New: `src/iceberg_attach.rs`, REPL hook, `docs/ICEBERG.md`.
  Hermetic e2e (`tests/iceberg_attach_e2e.rs`, `#[ignore]`) passes against live MinIO + iceberg-rest.
- **Phase 1 — DONE + VERIFIED.** `src/index_catalog.rs`: `IndexCatalog` trait (`resolve` + `covered_columns`),
  global table-qualified in-memory `ManifestIndexCatalog`. Seam below `SegmentIndexes`, above the LRU cache;
  FLA-119 gating + Fix C stay above it. `DataBinding{table, data_file: DataFileRef::{Local,Object},
  snapshot: Option<SnapshotId>}` is migration-ready. FLA-119 zero-load `miss_count()` assertions verified
  through the new seam.
- **Phase 2a — DONE + VERIFIED (append-only).** Star-tree acceleration over foreign Iceberg tables.
  `src/iceberg_startree/{registry,source,segment,build,ddl,mod}.rs` + extracted `src/star_tree/serve.rs`
  (shared by `ParquetSegment` + `IcebergStarTreeSegment`). Two seams: SEAM 1 (registry consulted on
  owned-catalog miss, keyed by qualified `TableReference`, rewrite gated on a Ready artifact bound to the
  CURRENT snapshot — TTL-cached); SEAM 2 (`IcebergSegmentSource` → index-only segment serving from the
  in-memory `StarTreeIndex`, Iceberg Parquet never read). DDL `CREATE/DROP STARTREE INDEX ON cat.ns.table`,
  async build, artifact in a separate index store keyed `(table, snapshot)`. New types: `SegmentQueryNode`
  carries a 3-part `TableReference`; `DataFileRef::IcebergSnapshot`. Verified: live contract test
  `startree_serves_foreign_iceberg_aggregation` (plan-time `assert_uses_index` + runtime
  `QUERY_STATS.path==STAR_TREE` + pre-build `DataFusionScan` proof) PASSES; `startree_not_yet_built_falls_back`
  PASSES; 1320 non-container tests; owned star-tree + FLA-119 preserved; clippy/fmt clean.
- **Combined verification:** full `cargo test -j 2` (non-container) on the consolidated branch — 1320 passed,
  0 failed.

## Phase 2a loose ends

1. ~~**E2E harness container-name collision**~~ — **FIXED** (commit `049456a`). `IcebergTestEnv::start`
   now takes a per-test token and derives a per-test, per-process-unique id (token + PID) for the network
   name, the minio container name, and its on-network DNS alias (referenced by mc + rest). Verified live:
   `startree_serves_foreign_iceberg_aggregation` + `startree_not_yet_built_falls_back` pass together with
   `--test-threads=2` (16.7s, genuinely concurrent). The suite is now CI-runnable (modulo loose-end #2).
2. ~~**MoR-refuse live fixture is a `panic!` stub**~~ — **Phase 2b production path LANDED** (commit
   `b602c34`); live MoR e2e **BLOCKED on the dep** (not our code). What shipped: `classify_delete`
   fail-closed gate (position-Parquet + scalar-equality deletes are APPLIED by iceberg-rust's reader;
   Puffin deletion vectors + list/map equality deletes REFUSED; 6 unit tests), `resolve_supported_snapshot`
   (gates + reports MoR), and `read_postdelete_batches` (MoR snapshots build from POST-DELETE rows via
   `TableScan::to_arrow()`, which applies pos+eq deletes unconditionally at `b4c73df`). Binding/invalidation
   needed NO new machinery — a delete addition mints a new snapshot id and the registry already keys on
   `(qualified, snapshot_id)`. Verified: unit suite green; append-only e2e passes LIVE through the changed
   resolver (no 2a regression). **Blocked:** the MoR serve/refuse *container* e2e can't run — iceberg-rust
   `b4c73df` has **no delete-commit API** (`FastAppendAction` rejects non-`Data`; no `RowDelta`/`add_delete_files`).
   Tracked by upstream PR #2203/#2678; e2e MoR tests are `#[ignore]` with honest blocked-notes. A future
   `rev` bump (when #2203 merges) is version-safe — main still pins arrow 58 / datafusion 53.1.0. See
   `2026-06-21-phase2b-startree-mor-deletes-design.md` §7-A. **The MoR-specific gap is otherwise closed by a
   container-free proof** (commit `a5e5035`, `tests/iceberg_mor_postdelete.rs`): authors a data + equality-delete
   Parquet via iceberg-rust's writers to local-FS `FileIO`, drives `ArrowReaderBuilder` (the engine
   `to_arrow()` uses), and asserts the reader DROPS deleted rows AND a star-tree over the post-delete rows
   answers the post-delete aggregate (DE=80, US=70, JP gone). Runs in the normal `cargo test` suite. (PyIceberg
   was ruled out — it also can't write MoR deletes, issue #1078 still open; Spark would work but is a JVM dep.)

## Build / run / verify notes (this branch)

- **Deps are git-pinned to iceberg-rust `main` @ `b4c73df`** (crates.io 0.9.x is datafusion-52/arrow-57,
  incompatible with our datafusion-53/arrow-58). Builds REQUIRE `CARGO_NET_GIT_FETCH_WITH_CLI=true`.
- `iceberg-storage-opendal` (feature `opendal-s3`) is a required dep — `RestCatalog::new` needs an explicit
  `StorageFactory`. Pure Rust, zero new FFI.
- Build/test with `-j 2` (this machine swap-thrashes higher). Run clippy once.
- **Phase 0 e2e** needs a container runtime: `systemctl --user start podman.socket`,
  `DOCKER_HOST=unix://$XDG_RUNTIME_DIR/podman/podman.sock`, `TESTCONTAINERS_RYUK_DISABLED=true`, and
  short-name aliases for `minio/minio`, `minio/mc`, `apache/iceberg-rest-fixture`
  (`~/.config/containers/registries.conf.d/`). Run with `-- --ignored`.

## GOTCHA when consolidating agent worktrees

Agent isolation worktrees can fork from **different bases** (Phase 0 forked `772a3cf`, Phase 1 forked
`cb118ad`). ALWAYS `git merge-base <branch> main` before consolidating; base the integration branch on the
**newest** base and cherry-pick only the additive phase onto it. A naïve cherry-pick onto the older base
3-way-merged Phase 1's edits onto files missing #99 — silent corruption that still passed tests.

## Next (in priority order)

1. ~~**Fix the Phase 2a e2e harness**~~ — DONE (commit `049456a`); see loose-end #1 above.
2. ~~**Phase 2b — MoR deletes** (production path)~~ — DONE (commit `b602c34`); see loose-end #2 above.
   Design: `2026-06-21-phase2b-startree-mor-deletes-design.md`. **Remaining (dep-gated):** when iceberg-rust
   PR #2203/#2678 (delete-commit) merges to main, bump the `rev`, wire `apply_delete_on_events`, and
   un-`#[ignore]` the MoR serve/refuse container e2e. Until then the deterministic `classify_delete` unit
   tests carry the safety proof. (Optional A3: author the MoR fixture out-of-band with PyIceberg to light
   the live e2e sooner — needs Jason's pure-Rust-policy OK for test-fixture generation.)
3. **Phase 3 — seal → Iceberg commit** — IN PROGRESS. Design DONE + reviewed/approved
   (`2026-06-21-phase3-seal-to-iceberg-commit-design.md`; defaults approved: startup config, fail-loud
   schema, 1:1 cadence, a2-with-a1-fallback, local-first). **Core machinery DONE + LIVE-PROVEN** (commit
   `0e135ec`, `src/iceberg_sink.rs`): `IcebergSink::commit_segment` writes a sealed segment's batches as an
   Iceberg data file (via iceberg's `DataFileWriter` — the "a1" path, writes its own copy from the captured
   batches) and `fast_append`s a snapshot stamping `flaredb.kafka.offsets` / `.segment_id` / `.schema_id`;
   lazy `create_namespace`/`create_table`; idempotent on the deterministic segment id. `OffsetWatermark`
   codec (5 unit tests). Container e2e `seal_commits_iceberg_snapshot_with_offset_watermark` +
   `seal_iceberg_commit_is_idempotent` PASS LIVE (snapshot + watermark + readback + idempotency).
   **REMAINING (next increments):**
   (a) ~~**Seal-path wiring**~~ — LANDED (commit `57840cb`). `Option<Arc<IcebergSink>>` threaded
   `ReplState`→`recovery.rs`→`IngestionTask::start`→`LoopContext`; `flush_segment` calls
   `maybe_commit_to_iceberg` after `post_flush_updates` (builds the watermark from
   `(topic, partition, latest_offset)`, commits the captured post-capture-schema batches, best-effort —
   errors logged, never propagated). CLI `--iceberg-sink-uri/-warehouse/-namespace`
   (`FLAREDB_ICEBERG_SINK_*`); main.rs builds the sink (fail-loud if half-configured), `None` by default
   preserves pre-Phase-3 behavior. Verified: builds; clippy+fmt clean; full non-container suite 1332/0/10
   (no ingestion regression). **Integration gap CLOSED container-free** (commit `e7bbcca`):
   `maybe_commit_to_iceberg` refactored to explicit params (a testable seam), and a normal-suite test
   (`task.rs::maybe_commit_to_iceberg_commits_sealed_segment_to_memory_catalog`) drives the EXACT helper
   `flush_segment` calls against an in-process `MemoryCatalog` (in-memory `FileIO`) — asserts the watermark +
   segment id in the snapshot summary, idempotency, and readback (3 rows). Residual sliver: the one-line
   call site in `flush_segment` (compile + review verified). A full Kafka-driven binary run is now only a
   nice-to-have; the seal→commit logic is proven end-to-end over a real Iceberg catalog.
   (b) **a2 single-write** — **DEFERRED to Phase 4 (investigated 2026-06-21).** Eliminating the a1
   duplication two ways, both rejected for now: *a2-manual* (register our existing `data.parquet` as an
   Iceberg `DataFile`) would commit a **field-id-less file** — `flush.rs` writes via a plain `ArrowWriter`
   with no Iceberg field-id metadata — which Iceberg engines can't reliably read, **defeating the
   interoperability that is the entire point of Phase 3**; *a2-flush-surgery* (route `flush.rs` through
   iceberg's `DataFileWriter`) is risky hot-path surgery with read-back-compat risk (bloom/sort/dict +
   the inline range-index read-back). a1's duplication is the correct price for **interoperable**
   (field-id'd) data files without that risk, and **Phase 4 removes the duplication cleanly** by unifying
   the read path (stop writing our own `data.parquet`, read Iceberg's). So a2 is best done as part of
   Phase 4, not a standalone step now.
   (c) ~~**Reconciliation pass**~~ — DONE (commit `080cdb0`). `collect_reconcile_candidates` (sync, brief
   lock) + `IcebergSink::reconcile_candidates` (async, lock-free) re-commit locally-sealed segments missing
   from Iceberg (crash window) by re-reading their Parquet → `commit_segment`. Runs at startup in main.rs.
   Container-free tests: `parse_segment_offset`, bucket routing, and `reconcile_candidates_commits_missing_
   segment` (real Parquet → in-memory store → reconcile over `MemoryCatalog`, idempotent). Full suite 1336/0/10.
4. **Phase 4 — hybrid query (mutable hot ∪ Iceberg cold)** — IN PROGRESS. Design DONE + reviewed/approved
   (`2026-06-21-phase4-hybrid-query-design.md`; 4a scope + recommended defaults approved). **Increment 1
   (foundational primitives) DONE** (commit `59aa772`, container-free): `IcebergSink::committed_segment_ids`
   (per-segment membership set), `current_watermark` (first READER of `flaredb.kafka.offsets`),
   `local_tail_segments` classifier (keeps an uncommitted hole below a committed segment → no gap), and
   `catalog()`/`namespace()` read accessors. **Also fixed a real bug** the single-segment e2e missed: a
   SECOND seal of the same table collided on the data-file path (fixed prefix) — now keyed on the unique
   segment id. **DESIGN REFINEMENT found during impl (added to §3):** gate the hybrid on the owned star-tree
   being **Ready for the CURRENT snapshot** (reuse `should_rewrite`), which makes `committed == covered` and
   sidesteps the star-tree-lag undercount hole; 4a cold tier is therefore star-tree-only (no new scanning
   Iceberg segment), falling back to all-local when the star-tree lags/absent.
   **Increment 2 (hot-path integration) — CODE DONE** (commit `b63469a`): `OWNED_CATALOG_NAME` const;
   `SegmentQueryPlanner.iceberg_sink` + `with_iceberg_sink`; `owned_hybrid_split(table, sealed_metas)
   -> (cold_iceberg, local_tail)` consulted in `plan_extension` (cold from `IcebergSegmentSource.segments_for`
   — non-empty only when a Ready owned star-tree is bound to the CURRENT snapshot, so `committed == covered`;
   local = `local_tail_segments` excluding committed; else today's all-local path); main.rs registers the
   sink catalog under `OWNED_CATALOG_NAME` + threads the sink into the planner. Gated on
   (sink ∧ source ∧ Ready owned star-tree) → no-sink / no-owned-star-tree paths are byte-for-byte today's.
   Verified: full binary builds; clippy+fmt clean in changed regions; full suite 1340/0/10 (no regression).
   **Headline e2e — DONE + PASSES LIVE** (commit `99ffaf7`, `tests/iceberg_hybrid_e2e.rs`):
   `hybrid_no_double_count_across_seal` puts the SAME segment id in both tiers — committed to the owned
   Iceberg catalog (canonical rows) + a built owned star-tree, AND in the local catalog with a local
   star-tree + a sentinel `("ZZ", 999)` row absent from Iceberg. Before the owned star-tree is Ready the
   result carries `ZZ` (local serves); after Ready the result is the Iceberg rows ONLY — no `ZZ` (local
   excluded) and no doubled countries (no double-count). The sentinel makes "hybrid never engaged",
   "double-count", and "correct" all distinguishable. Verified live (MinIO + iceberg-rest, 15.8s).
   **Phase 4a is COMPLETE + VERIFIED.**
5. **Phase 4b — eliminate the a1 duplication** — DESIGNED; **recommend folding into Phase 5**
   (`2026-06-22-phase4b-drop-duplication-design.md`). The duplication is 2× S3 storage for committed
   sealed segments (our `tables/…` copy + the Iceberg `wh/…` copy; the local-disk copy is already removed
   on upload, FLA-108). Deleting our copy requires a new `IcebergScanSegment` (committed data must be
   servable from Iceberg WITHOUT a star-tree, else undercount when it's absent/lagging) — and standalone in
   Phase 4 that (a) inverts Phase 3's "Iceberg never gates serving" into an Iceberg-read-dependency on
   committed data, and (b) replaces an *indexed* local read with a plain Iceberg scan for non-star-tree'd
   tables — a query-path perf regression for a storage win. Both are resolved by Phase 5 (local-as-cache)
   + the index overlay, so 4b rides on Phase 5. The duplication is a bounded, transient cold-storage cost.
6. **Phase 5 — stateless multi-binary** — DESIGNED (decomposition, `2026-06-22-phase5-stateless-compute-design.md`).
   Grounded gap analysis: Phases 3/4 already share sealed data + the Kafka watermark + committed cold reads;
   four blocks remain — B1 table configs have no shared home, B2 `catalog.json` is last-writer-wins (no OCC),
   B3 owned-segment index sidecars + validity bitmaps are local-only, B4 no partition/consumer coordination
   (single-node-owns-all). **Key reframe: stateless READ replicas before multi-WRITER ingestion.** Read
   replicas (query-only, committed cold tier) need only **B1 (shared configs)** — cold data + the cold
   star-tree are already shared — so they're the marquee "spin up a node, query terabytes in S3"
   differentiator at the least new machinery + zero distributed-systems risk. Decomposition: **5a (shared
   configs via Iceberg table properties → cold read replica, RECOMMENDED FIRST)**, 5b (catalog-driven
   recovery via the watermark), then the multi-writer track 5c (shared index artifacts via the Phase-1
   `IndexCatalog`) → 5d (Iceberg-as-authoritative-segment-list + OCC — `catalog.json` dies) → 5e (partition
   ownership via Kafka consumer-group `subscribe`); **4b folds into the multi-writer track**. Decisions
   flagged + APPROVED (Iceberg properties / Iceberg OCC / Kafka subscribe / committed-cold-only /
   read-replica-first).
   **5a — DONE + VERIFIED LIVE** (commits `56a65e2`, `f129eee`): a stateless cold read replica serves an
   owned table's committed data purely from shared Iceberg + the shared index store, **no local `catalog.json`**.
   New `IcebergSink`: `set/get_table_star_tree_config` (config as the Iceberg TABLE property
   `flaredb.config.star_tree`), `table_arrow_schema`, `list_owned_tables`, `hydrate_replica_catalog`
   (builds a catalog from Iceberg alone — schema + config + empty segments, cold served by the star-tree).
   New `IcebergStarTreeRegistry::discover_ready_artifact` rebuilds in-memory readiness from the shared index
   store (the artifact is the source of truth). Writer auto-publishes the config on seal. Container e2e
   `read_replica_serves_committed_from_iceberg` PASSES LIVE (fresh sink/registry/temp-dir, asserts no
   `catalog.json`, matches the writer); the auto-publish round-trip is covered container-free.
   **5a COMPLETE + VERIFIED LIVE** — the `--read-replica` CLI mode landed (commit `0c37482`). New lib module
   `src/read_replica.rs` (`ReadReplicaConfig` + `build_engine`) is the **single source of truth** for the
   replica query engine: registers the owned catalog + shared index store on a fresh registry, hydrates the
   catalog from Iceberg alone (`hydrate_replica_catalog`), and wires the Phase-4a cold-read planner path
   (no ingestion/recovery/mutable tier). `main.rs` gained an early `run_read_replica` branch — fail-loud if
   the Iceberg sink / S3 store / a `--http`/`--flight` listener is missing, and `--load-tables` is rejected
   — plus extracted `build_object_store_config` / `iceberg_sink_config` helpers shared with the writer path.
   The container e2e `read_replica_serves_committed_from_iceberg` was **refactored to drive
   `rust_olap::read_replica::build_engine`** so it exercises the exact code the binary runs (not a test-only
   re-implementation) and PASSES LIVE (19.8s). Verified: full non-container suite green (0 failed); clippy
   clean (0 new findings in authored regions); fmt clean; binary `--help` + fail-loud paths smoke-tested.
   **5b — DONE + VERIFIED (container-free)** — catalog-driven recovery. `start_ingestion_pipeline`
   (`src/recovery.rs`) now seeds resume offsets from the shared Iceberg watermark
   (`IcebergSink::current_watermark`, fetched via the existing `block_in_place`+`block_on` precedent) merged
   into the local `offsets.json` checkpoint via a new pure `merge_resume_offsets` helper that takes the
   **per-partition max**. Rationale (verified against the flush ordering catalog.json → offsets.json →
   best-effort Iceberg watermark): neither store ever records an offset beyond durably-flushed data, so max
   can't skip (no data loss); a fresh/failover node with no `offsets.json` recovers purely from Iceberg
   (the 5b goal); and the reconciliation crash-window (offsets.json briefly ahead of a lagged Iceberg
   commit) never re-consumes locally-persisted data. The single merged `checkpoint` seeds BOTH the
   `MutableSegment` initial offset and `IngestionTask::start`'s Kafka seek, so they can't diverge.
   `offsets.json` is kept as the fast-path cache (not dropped). 5 deterministic contract tests on
   `merge_resume_offsets` (fresh-node, iceberg-ahead, local-ahead crash-window, no-watermark no-op,
   per-partition independence) — they assert the real resume metric (`checkpoint.get(p)+1`), not a proxy;
   all pass. Full non-container suite green; clippy/fmt clean. No container e2e needed — the logic is
   container-free and the watermark read path is already proven by Phase 4a/5a live e2e.
   **Multi-writer track (5c→5d→5e) — DESIGNED** (`2026-06-22-phase5de-multiwriter-design.md`, awaiting
   Jason's review). Key grounded findings: Iceberg ALREADY provides the authoritative committed segment
   list (`committed_segment_ids` from snapshot summaries) + OCC (`Transaction`+`fast_append().commit()`
   detects conflicts) + idempotency (`snapshot_id_for_segment` guard), so 5d is mostly *retry-on-conflict*
   + demoting `catalog.json` to a per-writer cache, NOT building OCC from scratch. 5c (shared owned-segment
   indexes+bitmaps via the Phase-1 `IndexCatalog`) is the prerequisite — **5c sub-design DRAFTED**
   (`2026-06-22-phase5c-shared-index-artifacts-design.md`, awaiting review): splits into **5c.1 immutable
   sidecars** (star-tree/inverted/range — upload-on-flush + bind + Object cache-load, low-risk, do first,
   unblocks append-only) and **5c.2 validity bitmap** (the hard part — immutable versioned blobs resolving
   Open Decision 6; hinges on **Decision C2: require PK-co-partitioning for multi-writer upsert** so bitmap
   mutation stays single-writer-per-segment). The one genuinely-new cross-cutting capability is loading an
   `ArtifactLocation::Object` (download-and-cache, generalize the foreign-star-tree pattern).
   **5c IMPLEMENTATION — reframed + 5c.2 DONE (container-free).** Grounded finding during impl: the
   immutable sidecars (5c.1) are **rebuildable from the shared Parquet via the existing S3-aware
   `BackgroundIndexer`**, so sharing them is a failover-latency *optimization*, not a correctness blocker —
   and append-only multi-writer needs no index-sharing prereq at all. The only **non-rebuildable** owned
   state is the upsert **validity bitmap**, so 5c.2 is the real required piece (Jason chose "build 5c.2 now";
   5c.1 deferred as an optimization → fold into 5e). **5c.2 LANDED** (commits `e5f3606`+`3b92084`): new
   `src/shared_validity.rs` stores validity as **immutable versioned blobs** in the shared index store
   (`owned/validity/{table}/{seg}/v{N}.bitmap` + a `current` pointer; blob-first/pointer-second for crash
   safety) under the single-writer-per-segment invariant (**Decision C2a — PK-co-partitioning**, documented
   in-module). `object_storage::object_exists` distinguishes absent-vs-unreachable (a false "absent" would
   resurrect deleted rows). WRITE: `flush_dirty_bitmaps` returns the flushed `(seg,bitmap)` pairs and the
   ingestion flush path publishes each new version (gated on a shared store; fail-loud). READ (recovery):
   `load_validity_with_shared_fallback` — local `valid_docs.bitmap` first (never staler; no round-trip on
   normal restart), shared store fallback for a fresh/failover node. Plumbing minimal via a new
   `IcebergStarTreeRegistry::shared_index_store()` accessor. 7 container-free contract tests (memory:// +
   temp dir); full suite green; clippy/fmt clean. The full Kafka-driven flush→shared→failover-recovery live
   e2e rides on the 5e broker harness.
   **5d — D1 spike DONE (`894f5e1`); 5d DESIGNED** (`2026-06-23-phase5d-iceberg-authoritative-design.md`,
   awaiting review). D1 result: iceberg-rust @ b4c73df handles OCC **internally** — `Transaction::commit`
   refreshes + re-applies `fast_append` on the latest snapshot and retries retryable
   `CatalogCommitConflicts` (REST 409 / in-process requirement check) with backoff up to
   `commit_num_retries`=4; container-free `concurrent_appends_from_same_base_both_land` proves two writers'
   concurrent appends both land with NO manual retry. **So 5d.1 (retry loop) is unnecessary** — rely on the
   library. 5d collapses to **5d.2**: the one remaining gap is **serving** — `owned_hybrid_split`
   (`query_exec.rs:1215`) serves the cold tier from Iceberg ONLY with a Ready owned star-tree, else falls
   back to serving ALL sealed from local `catalog.json` (`:1245`) → in multi-writer a writer under-serves
   another's committed segments. Fix = **`IcebergScanSegment`** (serve committed Iceberg data files directly,
   no star-tree) so the committed set is ALWAYS Iceberg-served (star-tree ∪ plain scan) and only the
   uncommitted tail is local — *that* is the catalog.json demotion. Folds in Phase 4b (drop a1 copy after
   serving is proven). **Decision E5 APPROVED** by Jason. **IcebergScanSegment DONE + VERIFIED LIVE**
   (commits `fd3d69a` + `89041d4`): `src/iceberg_startree/scan_segment.rs` scans a committed snapshot's data
   files (`TableScan::to_arrow`, no local copy) and aggregates via the SAME path the local scan uses
   (`execute_scan_query_public` over a `MemTable` view — predicates/range/aggs/HLL identical). Wired into
   `owned_hybrid_split`: when no Ready owned star-tree, serve committed from `IcebergScanSegment`
   (current snapshot covers all committed data) + keep only the uncommitted tail local. APPEND-ONLY gate
   (`to_arrow` doesn't apply the upsert validity bitmap — upsert cold scan is a follow-up).
   `IcebergSink::current_snapshot_id` added. Verified: container-free contract test
   (`scans_committed_append_only_data_from_iceberg`); **2 live planner-path e2e** PASS
   (`cold_scan_serves_committed_without_startree` proves the cold scan serves committed without a star-tree
   and excludes the local copy; `hybrid_no_double_count_across_seal` updated — its pre-star-tree phase now
   serves via the scan, post phase still via the star-tree). Full non-container suite green; clippy/fmt
   clean. **Phase 4b status (grounded 2026-06-25): serving half DONE via 5d; delete half DEFERRED.**
   4b = (a) serve committed from Iceberg without a star-tree [DONE — `IcebergScanSegment`] + (b) delete our
   redundant `tables/…` S3 copy. (b) is confirmed entangled, NOT a small increment: a SECOND consumer of a
   committed segment's `parquet_location` — the `OlapSchema` native-scan `TableProvider`
   (`schema_provider.rs:209`, used for `SELECT *`/non-aggregation) — still reads the local copy; 5d only
   rerouted the `SegmentQuery` aggregation path. Deleting the copy would regress `SELECT *` on committed
   data unless the OlapSchema native-scan path ALSO gets an Iceberg cold read (+ a delete/GC mechanism +
   the local-as-cache model). So (b) rides with the local-as-cache work (alongside/after 5e); the 2×-cold-S3
   duplication is a bounded, transient cost until then. See the UPDATE block in
   `2026-06-22-phase4b-drop-duplication-design.md`. 5e swaps the
   per-partition `assign()` model for Kafka consumer-group `subscribe()` + rebalance callbacks (a real
   ingestion-bootstrap rewrite; 5b's watermark-seeding becomes load-bearing for per-partition-on-assign
   resume). Flagged for Jason: D1 spike iceberg-rust commit-conflict semantics; **D2 defer multi-writer
   retention/compaction** (segment *removal* is dep-blocked — same no-delete-commit-API blocker as Phase 2b
   MoR); 4b (drop a1 copy + `IcebergScanSegment`) folds in after 5c+5d. Then Phase 6 (migrate the index
   overlay onto Iceberg's secondary-index spec).

## Running the Iceberg e2e tests (gotchas)

- Bring up podman socket: `systemctl --user start podman.socket`; export
  `DOCKER_HOST=unix://$XDG_RUNTIME_DIR/podman/podman.sock` and `TESTCONTAINERS_RYUK_DISABLED=true`.
- Ryuk is disabled, so testcontainers leaves containers on a crash/collision — **clean leftovers between
  runs**: `podman ps -a --format '{{.Names}}' | grep -iE 'minio|iceberg|/mc' | xargs -r podman rm -f`
  and `podman network ls --format '{{.Name}}' | grep -i flaredb | xargs -r podman network rm -f`.
- Run the star-tree e2e tests ONE AT A TIME (`--exact <name>`) until loose-end #1 is fixed.
- Builds need `CARGO_NET_GIT_FETCH_WITH_CLI=true` (git-pinned iceberg-rust dep).
