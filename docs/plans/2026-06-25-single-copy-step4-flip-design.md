# Single-Copy Step 4 — the flip: write sealed data once, through Iceberg

**Date:** 2026-06-25
**Status:** **APPROVED by Jason 2026-06-25.** Decisions: SC-2 = keep M2 (flip M3 only); SC-1 via existing
Kafka-pause backpressure (fail-the-seal); rolling multi-file = fail-the-seal guard; replica-upsert-native-scan
+ F2 = separate follow-up (not step 4). Index sidecars stay local in step 4 (shared-store move = step 5).
Implementing 4.1 (the core flip) first.
**Parent:** `2026-06-25-single-copy-sealed-storage-design.md` §7 step 4 + §10 (NO DEAD CODE).
**Builds on:** steps 1–3 (Iceberg copy carries our `WriterProperties`; replica native scan reads Iceberg;
all sidecars built from the seal-time batch), 5d (`IcebergScanSegment`), 5c.2 (validity).
**Branch:** `pinot-on-iceberg` worktree (main PRISTINE).

---

## 1. Goal & what's already in place

Stop the dual write. When the Iceberg sink is configured, a sealed segment's bytes are written **once**,
through the sink, and the catalog records its **Iceberg data-file URL** as `parquet_location` — so every
existing read path (native scan, aggregation cold, PK-rebuild, indexer) reads from Iceberg with no per-call
repoint (steps 2–3 proved they all follow `parquet_location` / `read_record_batches`). Then delete the
now-dead dual-write tail, reconciliation, and the committed-vs-local-tail classifier.

Already in place: `finalize_sealed_segment` orchestrates the seal; `post_flush_updates` returns the flushed
validity; the sink writes a (second) Iceberg copy; `committed_data_files` + the replica's
`hydrate_replica_catalog` already implement the exact "sealed data = Iceberg URL" model this step generalizes
to the writer.

---

## 2. Scope decision SC-2 (the one that bounds everything) — which deployments flip?

There are three deployment modes today:
- **(M1) local-only** — no object store, no sink. Sealed = local `data.parquet` (`parquet_location = None`).
- **(M2) S3, no Iceberg sink** — flush writes local then uploads to `s3://…/tables/…`, sets
  `parquet_location` to that URL, removes the local copy (FLA-108).
- **(M3) S3 + Iceberg sink** — M2 **plus** the sink writes a second copy to `s3://…/wh/…` (the dual write).

**The flip applies to M3 only.** M1 and M2 keep their behavior (the `parquet_location = None` local-canonical
branches + the `tables/…` upload path **survive** — they are NOT dead code; this narrows §10's deletion set:
we delete the *dual write* and *reconciliation/classifier*, not local/S3 storage support).

**Decision SC-2 for Jason:** is M2 (S3 without an Iceberg sink) a mode we keep, or is "S3 storage" now
synonymous with "Iceberg sink" (M2 folds into M3, `tables/…` retired entirely)? **Recommend keep M2** for now
(smaller blast radius; M2's `tables/…` path is also what M3's flush uses today). If Jason wants M2 retired,
the deletion set grows (the whole `tables/…` upload path goes) — bigger, separate call. *This design assumes
M2 stays.*

---

## 3. The restructure (M3 seal path: Iceberg-write-first)

Today (M3) the order is: flush writes local `data.parquet` → uploads `tables/…` → `post_flush_updates`
(catalog commit → PK/validity → `drop_flushed` → remove local copy) → `maybe_commit_to_iceberg` (best-effort
second copy from **unsorted** `frozen`). The flip reorders to **Iceberg-write-first**, single copy:

1. `freeze_capture` → `frozen` (rows stay queryable in the hot tier).
2. Build the **sorted merged** batch (`concat_batches` + `sort_batch_by_column`) — moved so it feeds both the
   indexes **and** the sink (today the sort lives only in `flush_batches_with_cube`).
3. Build index sidecars from the sorted merged batch (already the case after step 3).
4. **Commit the sorted merged batch to Iceberg (the ONLY write).** Capture the **data-file URL** from the
   returned `DataFile::file_path()` + `record_count` + `file_size_in_bytes` (today discarded — `commit_segment`
   returns only the snapshot id; it must surface the URL/size/rows). **SC-1: on failure the seal fails**
   (see §4) — no local copy is written.
5. Catalog records the segment with `parquet_location = Some(<Iceberg URL>)`, `row_count`/`size_bytes` from
   the Iceberg write. (Catalog commit happens **after** the Iceberg commit, so a failed commit never leaves a
   catalog row pointing at a non-existent data file.)
6. PK-index update + validity publish (shared store), offset checkpoint.
7. `refresh_immutable_from_catalog` (cold now serves the segment) → **then** `drop_flushed` (hot stops). This
   preserves the FLA-118 no-gap/no-double handoff; `drop_flushed` moves **after** the Iceberg commit so a
   failed commit keeps the rows in the hot tier, queryable and re-flushable.

This merges today's split across `flush_batches_with_cube` / `post_flush_updates` / `finalize_sealed_segment`
into one Iceberg-first order. The M1/M2 path keeps today's local/`tables/…` ordering.

**Sink API change:** `commit_segment` returns the committed data file(s) (URL + record_count + size), not just
the snapshot id. `write_batches_as_data_files` already has the `Vec<DataFile>` with `file_path()` before
`add_data_files` consumes it — surface it. (One data file per bounded sealed segment; see §6 for the rolling
edge.)

---

## 4. SC-1 — already mostly realized; the flip is one semantic change

Grounded finding: **the seal already blocks consumption.** The per-partition ingestion loop is strictly
serial — `flush_segment(&ctx).await` runs inline before the next `recv()` (task.rs:917), and that already
awaits the Iceberg commit (`finalize_sealed_segment`). And flush failure already applies backpressure:
`consumer.pause(...)` + `MAX_FLUSH_RETRIES` exponential backoff (task.rs:961, 1386). So SC-1 needs **no new
bounded-queue / memory-backpressure machinery**; the freeze/commit-decoupling I floated earlier is an
*optional future optimization*, not required here.

The one real SC-1 change: **flip `maybe_commit_to_iceberg` from best-effort (log + continue) to
fail-the-seal (propagate the error)** in M3 — because the Iceberg copy is now the only copy. A failed commit
→ flush fails → existing retry + Kafka pause → consumption stops until Iceberg is reachable → on crash before
commit, the watermark wasn't advanced (it's stamped in the snapshot), so recovery re-consumes from Kafka (5b).
No data loss, no partial seal. (This inverts Phase 3's "Iceberg never gates the seal" — the intended SC-1
coupling.)

---

## 5. Deletions (NO DEAD CODE, design §10) — with the M1/M2-survives caveat

**Delete (dead once M3 is single-write + reconciliation-free):**
- **Dual-write tail (M3 only):** in the seal path, the second/duplicate write. Concretely: M3 no longer
  writes local `data.parquet` + `tables/…`; instead the sink write is the only one. The `tables/…` upload
  helper itself **stays** (M2 uses it) — only M3's use of it goes.
- **Reconciliation (entirely):** `collect_reconcile_candidates`, `IcebergSink::reconcile_candidates`,
  `reconcile_one`, `ReconcileCandidate`, the `main.rs` startup call, and helpers used **only** by it —
  `object_store_for_url`, `read_offsets_topic`, `parse_segment_offset` (verify no other callers) — plus the
  `reconcile_candidates_commits_missing_segment` test. (No crash window exists once the seal *is* the commit.)
- **Committed-vs-local-tail classifier:** `owned_hybrid_split` collapses to "cold = all Iceberg committed"
  (its one caller is query_exec.rs:1631); `owned_iceberg_scan_split`, `local_tail_segments`,
  `current_snapshot_id` (sink), and `committed_snapshot_for` (loses its only non-test caller with reconcile)
  go if unreferenced; `committed_segment_ids` — **verify** (used by the classifier + tests; may have no
  survivor). Delete their tests.

**Do NOT delete (survive for M1/M2 + the mutable/cache layer):**
- The `parquet_location = None` ⇒ local-`data.parquet` branches in `ParquetSegment`, `schema_provider`,
  `query_exec::build_cached_segments`, `mutable_table_provider`, `recovery`, `indexer` — M1 uses them.
- The `tables/…` upload path (`object_storage::upload_to_object_store`, `segment_key`/`segment_url`) — M2 uses
  it.
- `hydrate_replica_catalog`, `committed_data_files`, `IcebergScanSegment` — live (replica + cold serving).

**Audit plan (§10):** each deletion increment's commit message carries the removed-symbol inventory + a
tree-wide `grep` (`src/ tests/ examples/`) showing zero remaining references — the compiler's `dead_code`
lint misses orphaned `pub` lib items, so this is manual and mandatory. Delete the dual-write/reconciliation
tests (`tests/s3_inmemory_e2e.rs` assertions on local-copy retention, the reconcile unit test, the
`local_tail_segments`/`owned_hybrid_split` tests) rather than leave them asserting removed behavior.

---

## 6. Upsert validity + edges

- **Aggregation on committed upsert data is correct by construction post-flip:** the single Iceberg copy *is*
  the sorted batch the validity bitmap's `doc_id`s index, and the aggregation path already applies the bitmap
  via a `ParquetAccessPlan` over `parquet_location` (now Iceberg). No new wiring.
- **Replica upsert native `SELECT *` + the F2 gap stay deferred.** Step 2 left replica upsert segments empty;
  the native `SegmentTable` path applies the bitmap only with an equality predicate even today (F2,
  pre-existing). Enabling replica upsert native scan = removing step 2's gate + wiring the bitmap into the
  native scan + the F2 fix — **orthogonal to the storage flip**; recommend a **separate follow-up**, not
  step 4. Step 4 does not regress it (writer bare `SELECT *` already returns dead rows today).
- **Rolling multi-file segments (edge):** a bounded sealed segment is one data file, but `RollingFileWriter`
  could split a large one. `parquet_location` holds one URL. **Guard:** if a commit yields >1 data file,
  fail the seal with a clear error (don't silently store one URL and lose rows). Bounded segments never hit
  this; documenting + guarding avoids a silent correctness hole. *Confirm the guard vs. supporting multi-file
  (would need a catalog segment per file).*

---

## 7. Decomposition (each its own verifiable commit)
- **4.1a — DONE+VERIFIED (commit c3251ef):** `commit_segment` returns the data-file URL/size/rows
  (`CommittedSegmentInfo`); additive foundation.
- **4.1b — DONE+VERIFIED (commit 23f67f5): the flip for APPEND-ONLY M3.** `IcebergSegmentWrite` threaded into
  `flush_batches_with_cube`; M3 commits the sorted `merged` to the sink (the ONE write) and records the
  Iceberg URL as `parquet_location` — no local `data.parquet`/`tables/…`; sidecars still build from `merged`
  (steps 1+3); `single_committed_file` rolling guard; `finalize_committed_segment` (no 2nd commit); SC-1
  (commit failure → flush fails → existing Kafka-pause backpressure). M1/M2 byte-for-byte unchanged. LIVE e2e
  `m3_flush_writes_no_tables_object_only_iceberg` (no `tables/…` object, no local copy); sink/hybrid/replica
  e2e green; suite 1359/0/14. **Grounded scoping finding:** the flip is APPEND-ONLY because upsert's
  flush-time PK-rebuild + validity bitmap are positionally coupled to the local sorted copy.
- **4.1c — DONE+VERIFIED (commit 3882d47): upsert-M3 flip.** `is_single_write = iceberg_sink.is_some()` (no
  longer append-only-gated). The flush-time PK-index rebuild (`post_flush_updates`) re-reads PK columns from
  the Iceberg copy for M3 (`read_record_batches(parquet_location, pk_cols)` — design path #3, same primitive
  as recovery, exact committed order) via new `rebuild_segment_index_from_batches`; M1/M2 keep the local-file
  rebuild (branch on local-file existence). M3 finalize publishes the upsert config. **ALL M3 is now
  single-write.** Unit test + suite 1360/0/15; M1/M2 upsert unchanged. (Full upsert-M3 loop e2e rides with
  the Kafka harness, per 5e.)
- **4.2 — DONE+VERIFIED (commit 3b2970e): reconciliation deleted.** Removed `reconcile_candidates`,
  `reconcile_one`, `collect_reconcile_candidates`, `ReconcileCandidate`, `committed_snapshot_for`, the
  only-by-reconcile helpers (`object_store_for_url`/`read_offsets_topic`/`parse_segment_offset`), 3 tests, and
  the main.rs startup block. Tree-wide grep: 0 remaining refs. Suite 1357/0/15 (1360→1357 = 3 deleted tests).
- **4.3 — collapse the classifier — GROUNDED FINDING: NOT a deletion; folds into 4.4.** Tracing the code
  post-4.1c: `local_tail_segments(metas, committed)` is *always empty* (every sealed segment is committed),
  and there is **no double-serve** — when `cold` is non-empty (append-only star-tree / `IcebergScanSegment`)
  the tail is empty; when `cold` is empty (upsert, no star-tree) `owned_iceberg_scan_split`'s upsert gate
  returns `segment_metas` directly, and `build_cached_segments` serves them as `ParquetSegment`s **over the
  Iceberg `parquet_location` with the validity bitmap applied**. That upsert path is **load-bearing** — it is
  the only validity-filtered serving for committed upsert data until a validity-aware cold scan exists
  (=4.4). So the classifier is **repurposed, not dead**: `owned_hybrid_split`/`owned_iceberg_scan_split`/
  `committed_segment_ids`/`current_snapshot_id` all still route serving; `local_tail_segments` is benign
  (returns empty today, defensively correct if committed lists ever lag — e.g. 5e multi-writer) and is
  *called*, so clippy can't flag it — there is **no dead code to delete** and no double-serve to fix.
  **Recommendation: step 4's NO-DEAD-CODE goal is satisfied by 4.2 (reconciliation, which was genuinely
  dead); the true "cold = all Iceberg, no tail" collapse folds into 4.4**, where a validity-aware upsert cold
  scan replaces the upsert-serving-via-`build_cached_segments`-over-Iceberg-URL path. Do **not** do a
  query-path deletion now for a logically-redundant-but-defensive helper.
- (**4.4 — replica upsert native scan + F2 + validity-aware upsert cold scan: the follow-up where the
  classifier truly collapses.**)

## 8. Testability (contract-test-first; I run container e2e live)
- 4.1 container e2e (the headline): a writer with an Iceberg sink ingests, seals, and **never writes a
  `tables/…` object** (assert absent in the object store); a query (agg + `SELECT *`) returns the committed
  rows from Iceberg; restart → PK-index rebuilds from Iceberg; kill before the commit → the watermark is
  unadvanced and the rows re-consume (no loss, no partial seal). Container-free where possible
  (`MemoryCatalog` for the ordering + URL-capture; the "no `tables/…`" + crash assertions need the live env).
- 4.2/4.3: full non-container suite green after each deletion; grep audit in the commit.

## 9. Decisions for Jason
1. **SC-2:** keep M2 (S3 without Iceberg sink) as-is — flip M3 only? (Recommend **yes**; retiring M2 is a
   bigger separate call.)
2. **SC-1 realization:** fail-the-seal via the existing serial-loop + Kafka-pause backpressure (no new
   bounded queue)? (Recommend **yes**.)
3. **Rolling multi-file segment:** fail-the-seal guard (vs. support multi-file now)? (Recommend **guard**.)
4. **Replica upsert native scan + F2:** confirm **deferred to a separate follow-up** (not step 4)?
5. Proceed to implement **4.1** after this review, or want to walk the design first?
