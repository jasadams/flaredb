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

## Branch history

```
cb118ad  (main) FLA-123 point lookups (#99)
  └─ 526b6ab  Phase 1: IndexCatalog seam
       └─ ce7f360  Phase 0: ATTACH ICEBERG CATALOG (Iceberg REST read)
            └─ 75fd15d  docs: target architecture + Phase 0/1 design notes
                 └─ (this STATUS doc)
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
- **Combined verification (both phases together on `cb118ad`):** `cargo test -j 2 --lib` + index-path
  suites all green — lib 1030 passed; query_path_e2e 106; prune_probe_startree_gate (Fix C) 3;
  index_count_startree_gate 2; prune_probe_cache 4; mutable_provider_index_cache 4.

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

## Next

**Phase 2 — star-tree over foreign Iceberg data** (the headline differentiator). Builds on this branch.
Sharp edge to design around: MoR (merge-on-read) deletes — pre-aggregation must be computed
post-delete-application and bound to the snapshot including its delete files (parent doc Open Decision 3).
Implementation should follow the **contract-test-first** loop: write the failing, deterministic
star-tree-usage contract test first, then implement until PASS.
