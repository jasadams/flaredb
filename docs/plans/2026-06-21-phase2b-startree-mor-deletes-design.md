# Phase 2b: Star-Tree Over Merge-on-Read Iceberg Tables (deletes applied)

**Date:** 2026-06-21
**Status:** Design (pre-implementation, awaiting Jason's review)
**Parent:** `2026-06-21-phase2-startree-on-iceberg-design.md` (Phase 2a — append-only; this is the deferred "loose end #2" + parent Open Decision 3)
**Branch:** `pinot-on-iceberg` worktree (main stays pristine)
**Builds on:** Phase 2a's `IcebergStarTreeBuildJob` / `IcebergSegmentSource` / `IcebergStarTreeRegistry` and the three-layer MoR **rejection** gate (DDL / build / query) that 2a already ships + unit-tests.

> **TL;DR — the investigation flipped two assumptions in the parent doc, one easier and one harder than expected.**
>
> 1. **Easier:** iceberg-rust at our pinned rev `b4c73df` already applies **both position and equality deletes** during `TableScan::to_arrow()` — unconditionally, no feature flag. We do **not** re-implement delete application; we read post-delete rows from iceberg-rust and feed them to the existing `StarTreeBuilder`. And because **adding a delete file creates a new Iceberg snapshot id**, the registry's existing `(qualified_table, snapshot_id)` keying *already* gives us delete-change invalidation for free — no new binding-key machinery, contrary to the parent doc's "binding key must include the delete-file set identity."
> 2. **Harder (BLOCKER):** at `b4c73df` iceberg-rust **cannot commit a delete file through any public API** — `FastAppendAction` is the only snapshot producer and it hard-rejects non-`Data` content (`transaction/snapshot.rs:144`). There is no `RowDelta` / `add_delete_files` / `MergeAppend` / `RewriteFiles`. **The live MoR e2e fixture (`apply_delete_on_events`, currently a `panic!` stub) cannot be authored against this rev.** This is an Open Decision for Jason (§7), not something I will silently resolve.

---

## 1. What changes vs Phase 2a

Phase 2a's contract: a star-tree may serve a foreign Iceberg snapshot **only if that snapshot is delete-free**; any delete file → refuse at DDL, refuse at build, scan-fallback at query. Correct, but it leaves MoR tables permanently unaccelerated.

Phase 2b's contract: a star-tree may serve a foreign Iceberg snapshot **if every delete in that snapshot is a kind iceberg-rust provably applies during scan** (position deletes in Parquet, equality deletes on scalar columns). The index is built from **post-delete** rows and bound to the **snapshot id** (which already encodes the delete set). Any delete kind we cannot prove was applied (Puffin **deletion vectors**, equality deletes on List/Map columns) → still refused, exactly as 2a refuses everything.

The shape of the change is **narrow**: swap the build's raw data-file read for iceberg-rust's delete-applying read, and **relax** the append-only gate into a **supported-delete** gate. The registry, the binding, SEAM 1, SEAM 2, and the query path are **unchanged**.

---

## 2. The crux: reading post-delete rows (grounded in `b4c73df` source)

All citations are under `~/.cargo/git/checkouts/iceberg-rust-1cfaaa0dd97c960f/b4c73df/crates/iceberg/src/`.

### 2.1 `to_arrow()` applies deletes, unconditionally

- `TableScan::to_arrow(&self) -> Result<ArrowRecordBatchStream>` — `scan/mod.rs:484`. `ArrowRecordBatchStream = BoxStream<'static, Result<RecordBatch>>` (`scan/mod.rs:48`).
- Internally `ArrowReaderBuilder::build()` always constructs a `CachingDeleteFileLoader` (`arrow/reader/mod.rs:132`) and the per-task pipeline always calls `load_deletes(&task.deletes, …)` (`arrow/reader/pipeline.rs:112`). **There is no `with_delete_file_processing_enabled` anywhere in the crate** — delete application is not optional.
- Position deletes → a `RowSelection` (`pipeline.rs:359`); equality deletes → an AND-combined Parquet row-filter predicate (`pipeline.rs:265`, `:271-323`; predicate built in `arrow/delete_filter.rs:185`).

**Consequence:** the build job reads rows that are *already* post-delete. We feed those straight to `StarTreeBuilder::build(&batches, &config)` (`src/star_tree/builder.rs`) with **zero delete logic of our own**.

### 2.2 The deletion-vector (Puffin) gap — the new correctness backbone

`DataContentType` at this rev has only `Data=0 / PositionDeletes=1 / EqualityDeletes=2` (`spec/manifest/data_file.rs:349`). **Deletion vectors (Iceberg V3, Puffin blobs) are NOT loaded:** `// TODO: Delete Vector loader from Puffin files` (`arrow/caching_delete_file_loader.rs:55`), `// TODO: Deletion Vector support` (`delete_file_index.rs:50`). A DV surfaces as a `PositionDeletes` entry pointing at a `.puffin` file and is **silently not applied** → `to_arrow()` would return rows that should have been deleted → **wrong aggregate**. This is the exact "silently wrong" outcome the whole MoR gate exists to prevent.

Two more hard limits, both raising `FeatureUnsupported` inside iceberg-rust (`arrow/caching_delete_file_loader.rs:583,590,597`): equality deletes keyed on **List** or **Map** columns. These at least *error* rather than silently miscount, but we should refuse them at our gate so the failure is a clean DDL message, not a mid-build iceberg-rust error.

**The Phase 2b safety gate (`classify_deletes`)** runs over the planned `FileScanTask.deletes` (`scan/task.rs:87`, `Vec<FileScanTaskDeleteFile>`) and **refuses the build** unless every delete is provably applied:

| `FileScanTaskDeleteFile.file_type` (`:179`) | data-file path | verdict |
|---|---|---|
| `PositionDeletes`, path ends `.parquet` | — | **applied** ✓ |
| `PositionDeletes`, path ends `.puffin` (deletion vector) | — | **REFUSE** (silently unhandled) |
| `EqualityDeletes`, all `equality_ids` are scalar columns | — | **applied** ✓ |
| `EqualityDeletes`, any `equality_id` is List/Map | — | **REFUSE** (iceberg-rust `FeatureUnsupported`) |
| any future/unknown variant | — | **REFUSE** (fail closed) |

`equality_ids: Option<Vec<i32>>` is on the delete-file struct (`scan/task.rs:186`); the column types come from the table's current schema (already loaded). **Fail-closed is the rule**: anything `classify_deletes` doesn't recognize is refused, so a future iceberg-rust delete kind can never silently ship a wrong star-tree.

> **Detection caveat (flag, not blocker):** distinguishing a Puffin DV from a Parquet position-delete by path extension (`.puffin`) is the only signal `DataContentType` gives us at this rev. If iceberg-rust later adds a first-class DV content type we switch to it. The `.puffin` check is conservative (anything not provably `.parquet` position-delete is refused), so it fails safe.

---

## 3. Build path changes (`src/iceberg_startree/build.rs`)

Phase 2a's `resolve_append_only_snapshot` (`build.rs:61`) enumerates data-file paths via `scan.plan_files()` and **rejects on any `task.deletes`** (`build.rs:90-102`); `stream_snapshot_batches` (`build.rs:141`) then reads each raw data file with our own `read_record_batches` — which **bypasses delete application**. Both must change for MoR.

### 3.1 Replace raw streaming with the delete-applying reader

Introduce `resolve_supported_snapshot` (generalizes `resolve_append_only_snapshot`):
1. `loaded.scan().snapshot_id(id).build()?` then `plan_files()` (as today) — but instead of bailing on `task.deletes`, run **`classify_deletes`** (§2.2). Refuse only unsupported kinds; record whether the snapshot is MoR (has ≥1 supported delete) for the binding metadata.
2. Read post-delete batches via **`scan.to_arrow().await?`** (`scan/mod.rs:484`) and collect the `BoxStream` into `Vec<RecordBatch>`. This **replaces** `stream_snapshot_batches` + `read_config_for_url`. iceberg-rust streams the data files from object storage through its own FileIO (the OpenDAL S3 store Phase 0 wired at attach) — **no local copy**, consistent with the split index/data model.
3. Everything downstream is unchanged: `spawn_blocking(StarTreeBuilder::build)` (`build.rs:260`), `serialize_index` (`build.rs:183`), `put_object_bytes` to the index store (`build.rs:276`), `registry.mark_ready(qualified, snapshot_id, url)` (`build.rs:282`).

> **Recommended consolidation (flag the tradeoff):** route the **append-only** path through `to_arrow()` too, so there is a single batch source for owned-foreign reads. For a delete-free snapshot `to_arrow()` == a raw scan, so this is behavior-preserving and lets us delete `stream_snapshot_batches` / `read_config_for_url` / their unit tests (`build.rs:124-154,305-321`). The only cost: append-only reads now go through iceberg-rust's reader instead of our ranged `read_record_batches`. **Decision for Jason (§7-B).** Default if unanswered: keep 2a's raw path for append-only, add `to_arrow()` only for the MoR path, to minimize blast radius on the verified 2a path.

### 3.2 The artifact key already disambiguates

`artifact_key(prefix, catalog, ns, table, snapshot_id)` (`build.rs:159`) is keyed on `snapshot_id`. Since a delete addition makes a new snapshot id, the MoR artifact lands at a distinct key automatically — no key change. One artifact per snapshot, covering its post-delete row set.

---

## 4. The binding & invalidation story is *already correct* (no new machinery)

The parent doc anticipated a new binding key that "must include the delete-file set identity." The investigation shows that's **unnecessary**: in Iceberg, **a delete file is added by committing a new snapshot**, which mints a **new `snapshot_id`**. The registry already keys every artifact on `(qualified, snapshot_id)` (`registry.rs:99,294`), and the existing test `ready_artifact_bound_to_old_snapshot_does_not_serve_new` (`registry.rs:398`) already proves an artifact for snapshot N is never served for snapshot N+1 — **whether N+1 is an append or a delete**. So:

- **Delete-change invalidation = free.** Add a delete → new snapshot → no `Ready` artifact for it → SEAM 1 declines → scan fallback → background build of the post-delete index. Same flow as an append.
- **The `DataBinding::iceberg_snapshot` shape needs only one additive field** for *observability/debuggability*, not correctness: record the snapshot's delete-file URLs alongside `data_files` so an operator can see what the index was bound against. `DataFileRef::IcebergSnapshot { catalog, namespace, table, data_files }` (`index_catalog.rs:155`) gains an optional `delete_files: Arc<[String]>` (sorted, like `data_files`). The binding identity is still the snapshot id; this is metadata. **Low priority — can ship 2b without it.**

**Net: the registry and `index_catalog` need essentially no behavioral change.** That is the payoff of 2a having keyed on snapshot id from the start.

---

## 5. DDL & query path changes (small)

- **DDL (`src/iceberg_startree/ddl.rs:348`)**: `resolve_append_only_snapshot` → `resolve_supported_snapshot`. CREATE STARTREE INDEX now **succeeds** on a position/scalar-equality MoR table and **fails with the existing-style message** on a deletion-vector / List-Map-equality table ("star-tree over Iceberg tables with deletion vectors / list/map equality deletes is not yet supported; table has N such delete file(s) at snapshot S"). The DROP path is unchanged.
- **Build job (`build.rs:244`)**: same swap; the build-time re-check now refuses only *unsupported* deletes.
- **SEAM 1 / SEAM 2 / query exec**: **unchanged.** They already gate purely on "is there a `Ready` artifact for the current snapshot id?" — provenance-agnostic. A MoR snapshot that's been indexed looks identical to an append snapshot that's been indexed.

---

## 6. Tests (contract-test-first, per CLAUDE.md "index usage is a first-class test requirement")

The proof obligation is unchanged from 2a: a test must increment the index instruments **only when the star-tree served the foreign aggregation**, and must compute its ground truth from **post-delete** rows (so a star-tree that ignored deletes fails the value assertion).

### 6.1 What we *can* test deterministically today (no snapshot-commit needed)

The equality-delete **writer** exists at `b4c73df` (`writer/base_writer/equality_delete_writer.rs:38`) — we can author a real equality-delete Parquet file to MinIO. We just can't *commit* it to a snapshot (§7). So:

- **`mor_postdelete_rows_feed_builder` (integration, container or local MinIO):** author a data file + an equality-delete file via the writers; hand-construct a `FileScanTask` with `deletes: vec![FileScanTaskDeleteFile{…EqualityDeletes…}]`; run it through `ArrowReaderBuilder::build().read(stream)` (`arrow/reader/pipeline.rs:48`); assert the post-delete batch fed to `StarTreeBuilder::build` excludes the deleted rows and the resulting star-tree aggregate matches the post-delete ground truth. **This is the real proof that our build consumes post-delete rows** — it exercises the exact `to_arrow()`-equivalent reader path, just without a committed snapshot.
- **`classify_deletes_*` (pure unit tests):** position-parquet → applied; position-puffin → refuse; equality-scalar → applied; equality-on-list/map → refuse; unknown → refuse. Fail-closed coverage. No containers.
- **Registry/binding unit tests:** already cover snapshot-id invalidation (`registry.rs:398`); add one asserting a MoR snapshot's artifact is keyed distinctly from the pre-delete snapshot's.

### 6.2 The full live e2e (`tests/iceberg_startree_e2e.rs`) — gated on §7

`startree_serves_mor_iceberg_aggregation` (the headline): seed → **commit a delete** (`apply_delete_on_events`) → ATTACH → CREATE STARTREE INDEX → await build → assert `assert_uses_index` (plan-time `SegmentQuery`, `scan_segments==0`, `indexed_segments>0`) + runtime `QUERY_STATS.path=="STAR_TREE"` + values == **post-delete** ground truth. This is blocked **only** at the `apply_delete_on_events` step by §7; the rest of the harness (now collision-free after the 2a fix) is ready.

`startree_refuses_deletion_vector_table` (the 2b safety contract, replaces 2a's blanket `startree_refuses_mor_iceberg_table`): a table whose snapshot carries a **deletion vector** → CREATE STARTREE INDEX errors; the GROUP BY scans (`assert_bypasses_optimizer`). Also blocked by §7 (needs a committed DV).

> Per CLAUDE.md, I will **not** weaken these acceptance criteria to "pass" around the blocker. If §7 lands a fixture path, they run live; if not, they stay `#[ignore]` with an honest "blocked on iceberg-rust delete-commit API" note and 6.1 carries the deterministic proof.

---

## 7. Open Decisions (Jason's call — flagged, not resolved)

### A. **BLOCKER — how do we author a committed MoR snapshot for the live e2e?**

`b4c73df` has **no public API to commit a delete file** (`FastAppendAction` rejects non-`Data` content, `transaction/snapshot.rs:144`; no `RowDelta`/`add_delete_files`/`MergeAppend`/`RewriteFiles` exist). The `apply_delete_on_events` `panic!` stub is therefore not a "wire it up" task — the capability is absent. Options, with my read:

- **A1 — Defer the live MoR e2e; ship the deterministic 6.1 proof now (RECOMMENDED).** The production read/build/gate logic is fully implementable and provable today via `mor_postdelete_rows_feed_builder` (real equality-delete file through the real reader) + `classify_deletes` unit tests + the existing snapshot-id invalidation tests. The ATTACH→DDL→serve-over-committed-MoR-snapshot e2e waits for a fixture path. Lowest risk, keeps the verified 2a path untouched, no dep churn. Cost: the headline live e2e is `#[ignore]`/blocked until A2/A3.
- **A2 — Bump iceberg-rust to a rev with row-delta/delete-commit. SPIKED 2026-06-21 → not viable today; clean later.** Findings:
  - **No rev to bump to.** Upstream `main` HEAD *is* our pin `b4c73df` (dated 2026-06-19); the latest release tag is `v0.9.1` (older than main, also no delete-commit, and crates.io 0.9.x is arrow-57/datafusion-52 — incompatible regardless). No commit, branch, or tag in iceberg-rust currently has a delete-commit action.
  - **The API is in-flight, unmerged.** Delete-commit lands via **PR #2203** (`feat(transaction): add RowDelta transaction action`) — **OPEN, `mergeable: CONFLICTING`, `REVIEW_REQUIRED`, 9 review comments, +588/-19, on third-party fork branch `wirybeaver:xuanyili/rowdeltaCoW`**. **PR #2678** (`RowDelta merge-on-read deletion vectors, carries forward #2203`) layers DV support on top, also OPEN (updated 2026-06-20). Predecessor PR #1987 (`add delete file support to SnapshotProducer`) was CLOSED unmerged. So the feature is actively developed but conflicted and pre-review-approval — **not close to merge**.
  - **Good news for the *eventual* bump: version-safe.** Neither `main` nor PR #2203 changes the workspace pins — still `arrow = "58"`, `datafusion = "53.1.0"`, `parquet = "58"`, identical to ours. So when #2203 (±#2678) merges to `main`, bumping the `rev` is a **one-line, no-cascade** change. The version-cascade risk that forced the original git-pin does **not** apply to a future main bump.
  - **Pinning to the PR fork branch now (A2′) is a bad trade:** it's CONFLICTING with main, under active review, and will rebase/force-push and change shape before merge — fragile churn to enable a *test fixture*, and #2203's CoW shape may not even match the position/equality-delete path we need without #2678. Not recommended.
  - **Net:** A2 is a *future* unblock (watch #2203/#2678 → merge → bump the rev, version-safe), not an option for landing 2b now.
- **A3 — Generate the MoR fixture out-of-band (PyIceberg/Spark) as committed static table data, load read-only.** A small committed Iceberg table directory (metadata.json + data + delete manifest + delete parquet) registered into the REST fixture. **Cost:** introduces a non-Rust tool *to produce a test fixture* (not a runtime dep) — needs your explicit OK given the pure-Rust policy, even for test data. Most faithful to a real-world Spark-written MoR table.
- **A4 — Hand-roll the delete manifest via low-level `ManifestWriterBuilder`/`ManifestListWriter` + a manual metadata update.** iceberg-rust's own `append.rs` test helper `make_table_with_delete_only_manifest` proves it's possible in-crate — but those builders may be `pub(crate)` (unverified; needs a visibility check). Brittle, bypasses the public commit API. Not recommended.

**My recommendation (A2 now spiked): A1 now; A2 is the future unblock, not a current option.** Ship the real production capability with deterministic proof (6.1); leave the live container e2e (6.2) `#[ignore]`-with-honest-note. Watch iceberg-rust PR #2203 (+ #2678); when it merges to `main`, bump the `rev` (version-safe) and light up the live e2e. A3 (out-of-band PyIceberg fixture) is the only way to get the live e2e *before* #2203 merges, and needs your explicit pure-Rust-policy OK for test-fixture generation.

**RESOLUTION (2026-06-21): A1 + the 6.1 proof landed (commit `a5e5035`); A3-via-PyIceberg ruled out.**
PyIceberg *also* cannot author a committed merge-on-read delete (it falls back to copy-on-write — no delete
file; iceberg-python issue #1078 still OPEN), so "use Python" does not unblock the live e2e. The only engine
that can author a committed MoR delete at these versions is Spark (JVM) — declined as too heavy for one test.
Instead the container-free `tests/iceberg_mor_postdelete.rs` (the 6.1 `mor_postdelete_rows_feed_builder`,
implemented as `star_tree_over_post_delete_rows_excludes_deleted`) proves the reader applies the delete and a
star-tree over the post-delete rows answers the post-delete aggregate — the strongest deterministic proof
achievable without a JVM. The full ATTACH→serve container e2e (6.2) stays `#[ignore]` until iceberg-rust #2203 lands.

### B. **Consolidate the append-only read onto `to_arrow()`?** (§3.1) — RECOMMEND **no** for 2b (keep 2a's verified raw path; add `to_arrow()` only for MoR), revisit as a cleanup once MoR is proven. Cheap to flip later.

### C. **Add `delete_files` to `DataFileRef::IcebergSnapshot`?** (§4) — RECOMMEND **yes but low-priority** (observability only; correctness doesn't need it). Can land in a follow-up.

---

## 8. Implementation steps (contract-test-first)

0. **`classify_deletes` + unit tests first** (`src/iceberg_startree/build.rs`): the fail-closed delete-kind gate (§2.2). Pure, no containers — this is the correctness spec.
1. **`resolve_supported_snapshot`** generalizing `resolve_append_only_snapshot`: classify (refuse unsupported), return snapshot id + MoR-ness. Keep `resolve_append_only_snapshot` as a thin caller or delete it (only `ddl.rs:348` + `build.rs:244` use it).
2. **Build via `to_arrow()`** for MoR snapshots (§3.1); collect the `BoxStream` → `Vec<RecordBatch>` → existing builder. `mor_postdelete_rows_feed_builder` integration test (6.1) goes green here.
3. **DDL message** update (§5): supported-MoR succeeds, DV/list-map-equality refused with a clear message. Parse/gate unit tests.
4. **Registry/binding**: no behavioral change; add the snapshot-id-distinctness test (6.1) and (optional, C) the `delete_files` observability field.
5. **Resolve §7-A with Jason**, then either wire `apply_delete_on_events` (A2/A3/A4) and un-`#[ignore]` the live MoR e2e (6.2), or leave it blocked-with-note and rely on 6.1.
6. `cargo clippy` (pedantic+nursery) clean, no `#[allow]`; `cargo fmt --check`; full suite green `-j 2`; run the container e2e suite one-at-a-time per the STATUS doc until/unless §7 lands.

---

## 9. What stays out of scope (explicit)

- **Deletion vectors (Puffin/V3 DV)** — refused, not applied (iceberg-rust can't read them yet). Revisit when iceberg-rust ships a DV loader.
- **Equality deletes on List/Map columns** — refused (iceberg-rust `FeatureUnsupported`).
- **Position-delete *authoring*** — not available at `b4c73df` (no writer); only consumption. Irrelevant to the production read path, relevant only to fixture option A.
- **Incremental / per-data-file MoR indexing** — one artifact per snapshot, as 2a. A new snapshot rebuilds; incremental is a later scale follow-on.
