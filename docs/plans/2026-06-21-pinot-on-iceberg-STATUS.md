# Pinot-on-Iceberg — Build Status & Worktree Map

**Date:** 2026-06-21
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
2. **MoR-refuse live fixture is a `panic!` stub** — `apply_delete_on_events` in the e2e can't author an
   Iceberg delete file (iceberg-rest delete-writer API at rev `b4c73df` is version-sensitive). The MoR
   **rejection logic** is implemented, unit-tested, and rejects at DDL + build time (no silent wrong
   aggregate ships) — only the live e2e delete-authoring fixture is unwired. This is Phase 2b work.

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
2. **Phase 2b — MoR deletes** (loose end #2 + parent Open Decision 3): wire the iceberg-rest delete-writer
   fixture, then build star-trees post-delete-application bound to the snapshot's delete-file set, with
   delete-change invalidation. Design lives in `2026-06-21-phase2-startree-on-iceberg-design.md`.
3. **Phase 3 — seal → Iceberg commit**: sealed mutable segments become Iceberg snapshots via
   `Transaction::fast_append().add_data_files(...)` (verified to exist on rev `b4c73df`); stamp the Kafka
   offset watermark into the snapshot summary. The real fork (parent Open Decision 2): write sealed
   segments THROUGH iceberg-rust's writer stack vs construct `DataFile` manually. Then Phase 4 (hybrid
   query time boundary), Phase 5 (stateless multi-binary), Phase 6 (migrate overlay onto Iceberg index spec).

## Running the Iceberg e2e tests (gotchas)

- Bring up podman socket: `systemctl --user start podman.socket`; export
  `DOCKER_HOST=unix://$XDG_RUNTIME_DIR/podman/podman.sock` and `TESTCONTAINERS_RYUK_DISABLED=true`.
- Ryuk is disabled, so testcontainers leaves containers on a crash/collision — **clean leftovers between
  runs**: `podman ps -a --format '{{.Names}}' | grep -iE 'minio|iceberg|/mc' | xargs -r podman rm -f`
  and `podman network ls --format '{{.Name}}' | grep -i flaredb | xargs -r podman network rm -f`.
- Run the star-tree e2e tests ONE AT A TIME (`--exact <name>`) until loose-end #1 is fixed.
- Builds need `CARGO_NET_GIT_FETCH_WITH_CLI=true` (git-pinned iceberg-rust dep).
