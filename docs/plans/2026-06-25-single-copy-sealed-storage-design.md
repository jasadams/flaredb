# Single-Copy Sealed Storage — Iceberg as the *only* store for sealed data

**Date:** 2026-06-25
**Status:** **APPROVED by Jason 2026-06-25** — implementing per §7. (Spike DONE — §2.)

> **Decisions settled at review (Jason, 2026-06-25):**
> - **SC-1 — ACCEPTED.** Seal blocks on the Iceberg commit. **Refinement:** freezing a mutable segment and
>   committing it are decoupled from ongoing consumption — ingestion rolls to a new mutable segment and keeps
>   consuming while frozen segments drain to Iceberg; the block is on **memory pressure** (frozen-uncommitted
>   pile-up), not a per-seal stall. A prolonged Iceberg outage backs up the mutable tier; accepted pre-prod.
> - **Path #2 — thin `IcebergScanSegment`-backed `TableProvider`** for `SELECT *` on sealed data (NOT
>   iceberg-rust's `IcebergTableProvider`), because this path must apply the 5c.2 shared validity bitmap for
>   upsert tables — reusing the foreign-read provider would silently resurrect deleted upsert rows.
> - **Path #4 — build index sidecars at seal time from the in-memory batches** (already pinned by SC-1) ;
>   `BackgroundIndexer` reads from Iceberg only for async rebuild/repair.
> - **Star-tree binding cadence** (per-seal additive vs full rebuild) — **deferred to step 5** (the index
>   work), not a blocker for steps 1–4.
**Supersedes / subsumes:** Phase 4b (`2026-06-22-phase4b-drop-duplication-design.md`, the a1 copy-delete),
the upsert-cold-scan follow-up, and the "OlapSchema native-scan has no Iceberg route" gap. Reframes the
remaining roadmap (was "dual-write now, collapse later"; now "single copy from here").
**Builds on (DONE):** Phase 3 (seal→commit), 4a/5d (`IcebergScanSegment` + hybrid split), 5b (watermark
recovery), 5c.2 (shared validity), 5d D1 (iceberg-rust handles OCC internally).
**Branch:** `pinot-on-iceberg` worktree (main PRISTINE).

> **The decision (Jason, 2026-06-25):** we are pre-prod with no users/data to migrate. Stop the dual-write.
> A sealed segment's bytes should exist **once**, written **through Iceberg**, and every read path should
> read them from Iceberg. No separate FlareDB `tables/…` copy. This is the north star ("Iceberg is the
> durable catalog") taken literally for sealed data, instead of staging toward it.

---

## 1. What changes, in one paragraph

The **hot/mutable tier is unchanged** — in-memory `MutableSegment`s, served from memory, recovered from
Kafka. **Sealing changes**: instead of (write local `data.parquet` → upload to `s3://…/tables/…` → build
indexes from it → *also* commit a field-id'd copy to Iceberg `s3://…/wh/…`), a seal becomes **one write,
through iceberg-rust's writer, into Iceberg**, carrying our full `WriterProperties` (bloom + encodings). The
index sidecars (star-tree/inverted/range) are built from the **in-memory batches** at seal time and stored
in the **shared index store** bound to the Iceberg snapshot (the Phase-1 `IndexCatalog` overlay; validity
bitmaps already shared, 5c.2). Every read of sealed data — on the writer *and* on stateless replicas — comes
from Iceberg. The `tables/…` copy, the dual-write, and the reconcile-the-copy machinery are deleted.

---

## 2. Spike result (the objection collapses)

`iceberg::writer::file_writer::ParquetWriterBuilder::new(props: WriterProperties, schema)` takes
`parquet::file::properties::WriterProperties` **directly** (parquet_writer.rs:60). Our
`build_writer_properties(...)` (segment.rs:47) **returns that exact type**. So the single Iceberg-written
copy can carry **all** our Parquet optimizations (per-column bloom filters + FPP/NDV, sorted-column delta
encodings, no-dictionary columns, row-group sizing). Today the sink discards them — it passes
`WriterProperties::builder().build()` (iceberg_sink.rs:746); the fix is to thread `build_writer_properties`
through `write_batches_as_data_files`.

- **Star-tree / inverted / range** are *separate sidecars built from the rows* — writer-agnostic; zero risk.
- **Bloom + encodings** are the only in-Parquet artifacts, and they carry over via `WriterProperties`.
- **Build-time check:** datafusion's re-exported `parquet` and iceberg-rust's `parquet` must be the same
  version so the `WriterProperties` type unifies — they are (parquet 58, the reason `b4c73df` is pinned). If
  a skew ever appears it's a compile error, not a silent bug.

**Conclusion: single-write through Iceberg with full optimizations is feasible and simple.** The "does our
index/read path survive Iceberg-written Parquet" worry was a non-issue (indexes are row-derived sidecars;
bloom/encodings are just writer properties we pass).

---

## 3. The model

| Tier | Storage | Reads | Change |
|---|---|---|---|
| **Hot** (mutable) | in-memory `MutableSegment`, recoverable from Kafka | from memory | **none** |
| **Sealed** (cold) | **Iceberg data files only** (`wh/…`, field-id'd, our `WriterProperties`) | from Iceberg | **single write** (was dual) |
| **Indexes** (star-tree/inverted/range) | shared index store, bound to Iceberg snapshot via `IndexCatalog` | from shared store (cache locally) | built from seal-time batches; bound to snapshot |
| **Validity bitmaps** (upsert) | shared index store (5c.2) | from shared store | **done** |

**Key simplification — sealed ⟺ in Iceberg.** Today there's a window where a segment is sealed locally but
not yet committed to Iceberg (the "uncommitted local tail" the 4a/5d classifier handles, plus the
reconciliation pass for the crash window). In the single-copy model, **the seal *is* the Iceberg commit** —
there is no sealed-but-not-in-Iceberg state. So:
- The committed-vs-local-tail classifier (`local_tail_segments`, `committed_segment_ids`) **collapses**: hot
  = mutable, cold = all of Iceberg. The hybrid split becomes trivial.
- **Reconciliation is deleted** (no dual-write crash window to reconcile).
- `4b` is subsumed (there's no second copy to delete — we never write one).
- The upsert-cold-scan gap is subsumed (the unified sealed read path applies the shared validity bitmap, see
  §4 path #2).

---

## 4. The four read paths, repointed to Iceberg

All sealed-data reads must come from Iceberg (only copy). Status + work per path:

1. **`SegmentQuery` aggregation path** — **DONE (5d).** `IcebergScanSegment` (plain scan via `to_arrow`) +
   the owned star-tree serve committed/sealed data; `owned_hybrid_split` routes here. Generalize from
   "owned table" to "all sealed data" once the classifier collapses (§3).
2. **`OlapSchema` native-scan (`SELECT *` / non-aggregation)** — **NEW.** Today builds a `SegmentTable` from
   local catalog segments via `parquet_location` (schema_provider.rs:209). Repoint to an **Iceberg-backed
   `TableProvider`** for sealed data: either reuse iceberg-rust's DataFusion `IcebergTableProvider` (Phase-0
   foreign-read machinery) for the owned table, or a thin provider over `IcebergScanSegment`. **This is the
   path that also resolves the validity bitmap** for upsert tables (apply the 5c.2 shared bitmap to scanned
   rows) — closing the upsert-cold-scan gap in one place.
3. **Upsert PK-index rebuild** (recovery) — **REPOINT.** Today streams the segment's Parquet from
   `tables/…` to rebuild the key index (recovery.rs); change to stream from the Iceberg copy (the data-file
   URLs of the current snapshot — the same `to_arrow`/`stream_snapshot_batches` primitive 5c/star-tree use).
4. **Index builds** (`BackgroundIndexer`) — **CHANGE SOURCE.** Today reads the segment Parquet to build
   sidecars. Two options: (a) build sidecars at **seal time from the in-memory batches** (no re-read — the
   cleanest, and required anyway since there's no local file), with the indexer only for rebuild/repair; (b)
   indexer reads from the Iceberg copy. Recommend (a) for the seal path + (b) for rebuild.

---

## 5. Semantic change to flag (Decision SC-1)

**Sealing now depends on Iceberg being reachable.** With one copy, a seal can't "succeed locally and commit
to Iceberg best-effort later" — there's nowhere local to land. So a seal **blocks on the Iceberg commit**:
the mutable segment's frozen rows stay in memory until the commit succeeds (retry on failure; iceberg-rust
already retries OCC internally, D1). On crash before commit, the rows weren't committed → re-consumed from
the Kafka watermark (5b). This **inverts Phase 3's "Iceberg never gates the seal/serving" invariant** — now
Iceberg *is* the seal. Consequence: if Iceberg is unreachable, mutable segments can't drain → memory
backpressure on ingestion. Under the "Iceberg is the durable store" north star this is the intended
coupling, and it **removes** the dual-write crash window + reconciliation. *Confirm SC-1.*

---

## 6. What gets deleted / simplified
- `flush.rs`: stop writing local `data.parquet` + the `tables/…` upload (the a1 copy). Flush freezes batches
  → commits to Iceberg (our `WriterProperties`) → builds sidecars from the batches → uploads sidecars +
  validity to the shared store bound to the snapshot.
- The sink's "best-effort, never-blocking" framing → seal-blocking commit (SC-1).
- **Reconciliation** (`collect_reconcile_candidates` / `reconcile_candidates`) — gone (no crash window).
- The 4a/5d **committed-vs-local-tail classifier** — collapses to hot(mutable)∪cold(Iceberg).
- `parquet_location` pointing at `tables/…` — gone; sealed segments are identified by Iceberg snapshot +
  segment id, not a local catalog `parquet_location`.
- `catalog.json` for sealed segments — the local catalog stops tracking sealed segments as the source of
  truth (Iceberg snapshots are); it keeps table configs (or those move fully to Iceberg table properties,
  5a) + mutable-tier bookkeeping. (Aligns with 5d's `catalog.json` demotion, now completed.)

---

## 7. Sequencing (keep the tree green; pre-prod so no data migration)
1. **Carry our `WriterProperties` into the sink write** — **DONE + VERIFIED (container-free).**
   `write_batches_as_data_files` now takes a `WriterProperties`; `commit_segment` builds it from a new
   `SegmentWriteConfig` (bloom + sorted/no-dict) via `build_segment_writer_properties` (reuses
   `segment::build_writer_properties` — the SAME tuning the local flush write applies). The seal path
   (`flush_segment` → `finalize_sealed_segment` → `maybe_commit_to_iceberg` → `commit_segment`) threads the
   table's write config; reconcile + tests pass `SegmentWriteConfig::default()`. `commit_segment`'s arg list
   was bundled into a `SegmentCommit` request struct (avoids `too_many_arguments` without `#[allow]`).
   Contract test `iceberg_sink::tests::sealed_iceberg_copy_carries_bloom_filter_from_write_config`: a bloom
   config makes the committed Iceberg data file's column chunk carry a `bloom_filter_offset`; the default
   config does NOT (two-way assertion proves the props are threaded, not writer-default). Reads the footer
   via the table `FileIO` (scheme-agnostic). Full non-container suite 1355/0 (13 container `#[ignore]`);
   clippy zero-new in changed files; fmt clean.
2. **OlapSchema native-scan → Iceberg** for sealed data (path #2). **DONE + VERIFIED LIVE** —
   scoped to **append-only + replica-only** (see `2026-06-25-single-copy-step2-native-scan-design.md`):
   the replica registers one native-scan catalog segment per committed Iceberg data file
   (`parquet_location` = the data-file URL, id = the authoritative committed segment id), so the existing
   `SegmentTable` stack serves `SELECT *`/filtered/projected reads from Iceberg with no local copy.
   New sink API `committed_data_files` + `set/get_table_upsert_config` (+ `PROP_UPSERT_CONFIG`, published on
   seal so the replica's append-only gate works); `hydrate_replica_catalog` enriched. Container e2e
   `read_replica_serves_select_star_from_iceberg` passes live; existing replica aggregation e2e still passes
   (no double-count). **Upsert validity-bitmap application + writer-node native-scan repoint deferred to step
   4** (positional bitmap aligns to one copy only after the single-write flip).
3. **PK-rebuild + index-build sources → Iceberg / seal-time batches** (paths #3/#4). **DONE + VERIFIED** —
   grounded finding (see `2026-06-25-single-copy-step3-rebuild-sources-design.md`): the PK-rebuild
   (`recovery.rs`) and indexer-rebuild (`indexer.rs`) reads already go through a segment's `parquet_location`
   via `read_record_batches` (the same primitive step 2 proved against Iceberg), so paths #3/#4b need NO new
   code — they repoint at step 4 when `parquet_location` is set to the Iceberg data-file URL (single-write
   guarantees the upsert `doc_id` alignment). The only real change: the seal path's range index now builds
   from the in-memory sorted `merged` batch (`build_range_indexes_from_batches`, already existed) instead of
   re-reading the local `data.parquet` — completing path #4a (every sidecar built from seal-time batches).
   Contract test `flush_builds_range_index_from_in_memory_batch`. **Flag for step 4: route the sorted
   `merged` batch to the sink** so the single copy's row order matches the bitmap/PK `doc_id`s.
4. **Flip flush to single-write**: stop writing/uploading `tables/…`; seal blocks on the Iceberg commit
   (SC-1); delete reconciliation; collapse the classifier. This is the load-bearing flip — lands only after
   1–3 prove every read path serves from Iceberg.
5. **Index sidecars bound to Iceberg snapshots** via `IndexCatalog` (generalize 5c to all sealed indexes).
6. Delete now-dead code (a1 path, reconcile, local-tail classifier, `tables/…` plumbing).

Each step is independently testable; step 4 is the point of no return (the local copy stops existing).

---

## 8. Risks & decisions for Jason
- **SC-1 (the real one):** seal blocks on Iceberg; ingestion liveness now depends on Iceberg reachability.
  Recommend **accept** (it's the north star; removes dual-write + reconciliation). Confirm.
- **Mutable-tier memory under Iceberg outage:** with SC-1, a prolonged Iceberg outage backs up the mutable
  tier. Acceptable pre-prod; a later backpressure/spill policy is its own concern.
- **Read latency:** sealed reads now always hit Iceberg (`wh/…`) instead of `tables/…` — both are S3 streams,
  so ~equivalent; the star-tree fast path is unchanged. The only loss is for a *non-star-tree'd* table's
  `SELECT *`-style detail read, which becomes a plain Iceberg scan (already accepted as E5).
- **Parquet type alignment** (datafusion-reexport vs iceberg-rust parquet) — compile-time, low risk.
- **MoR/deletes** for owned tables: owned data is append-only + upsert-via-validity-bitmap (not Iceberg
  deletes), so the no-delete-commit-API blocker (§dep) doesn't gate this; retention/compaction stay
  single-writer until that API lands (unchanged).

## 9. Testability (contract-test-first)
- **Step 1:** assert the Iceberg data file carries bloom filters / expected encodings (read footer metadata).
- **Step 2:** container e2e — `SELECT *` and a filtered scan over committed data from a node with **no local
  copy**, upsert variant asserts dead rows excluded (validity applied). Run live (me, not a subagent).
- **Step 4:** container e2e — full loop with **no `tables/…` object ever written**; assert (a) the object is
  absent in S3, (b) all read paths (aggregation, `SELECT *`, PK rebuild on restart) serve from Iceberg, (c)
  crash-before-commit re-consumes from the watermark (no loss, no partial seal).

## 10. Acceptance criteria — NO DEAD CODE (explicit; Jason's requirement)

This phase removes more code than it adds, so "done" **requires** that every path the single-copy model
obsoletes is **deleted, not orphaned**. This is part of the definition of done, not a nice-to-have.

- **Delete, don't disable.** No `#[allow(dead_code)]` / `#[allow(unused)]`, no `#[cfg(...)]`-gating to hide a
  removed path, no commented-out blocks "for later." If a path is obsolete, the code is gone.
- **Specific code expected to end up fully deleted** (verify each is unreferenced first):
  - the a1 local-Parquet write + `tables/…` upload in `flush.rs` (incl. the "local copy retained until
    indexes built" dance and the local-file removal step);
  - reconciliation: `collect_reconcile_candidates`, `IcebergSink::reconcile_candidates` / `reconcile_one`,
    `ReconcileCandidate`, and the startup reconcile call in `main.rs`;
  - the committed-vs-local-tail classifier if it collapses: `local_tail_segments`,
    `SegmentQueryPlanner::owned_hybrid_split` / `owned_iceberg_scan_split` complexity → reduced to
    hot(mutable) ∪ cold(all Iceberg). (`committed_segment_ids` / `current_snapshot_id` may still have
    callers — e.g. 5a `hydrate_replica_catalog`; **verify before deleting**, don't assume.)
  - `parquet_location`-for-sealed-segment plumbing in the catalog + `OlapSchema`/scan paths once sealed reads
    go through Iceberg;
  - the sink's "best-effort, never blocking the seal" branches/wording, replaced by the seal-blocking commit
    (SC-1).
- **Compiler/clippy dead-code clean.** `cargo build` + `cargo clippy` (with `-j 2`,
  `CARGO_NET_GIT_FETCH_WITH_CLI=true`) emit **zero** `dead_code` / `unused_variables` / `unused_imports` /
  `unused_must_use` / unused-field warnings **in changed files** — and each is fixed by **deletion**, never
  suppressed.
- **Manual audit for `pub` lib items (CRITICAL).** The compiler does **NOT** flag unused `pub` items in the
  `rust_olap` lib crate (they're assumed externally usable), so the `dead_code` lint will miss orphaned
  `pub fn`/`pub struct`/`pub` fields this phase strands. For every symbol the change orphans, `grep` the
  whole tree (`src/`, `tests/`, `examples/`) for remaining references; if there are none, **delete it**. Do
  not leave a now-unreferenced `pub` item behind.
- **Delete the tests of deleted paths too** — reconciliation tests, dual-write/duplication tests, local-tail
  classifier tests, etc. No test may remain asserting behavior that no longer exists or referencing a removed
  symbol.
- **No dead state/config/CLI.** Struct fields, `ReplState`/`LoopContext` members, CLI flags, or catalog
  bookkeeping that lose all readers are removed (e.g. any reconcile-related state; `parquet_location`-on-
  sealed bookkeeping). (`LoopContext.validity_store` and the 5c.2 paths stay — they're still used.)
- **Auditable removal inventory.** Each deletion increment's commit message (or the PR body) lists the
  **removed symbols/files** plus a `grep` result showing **zero remaining references** — so the deletion is
  verifiable, not assumed. A reviewer should be able to confirm "nothing dead was left" from that inventory.

**The win:** one copy of sealed data, in Iceberg, read by everyone — the architecture the project was
always aiming at, taken directly instead of staged. Net *less* code (no dual-write, no reconciliation, no
local-tail classifier) — **and the codebase must actually shrink, with no orphaned remnants left behind.**
