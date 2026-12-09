# Phase 5d: Iceberg as the authoritative committed segment list

**Date:** 2026-06-23
**Status:** Design — pre-implementation, **awaiting Jason's review**. (The D1 spike that gated this is DONE.)
**Parent:** `2026-06-22-phase5de-multiwriter-design.md`. **Absorbs** Phase 4b
(`2026-06-22-phase4b-drop-duplication-design.md` — drop the a1 2×-S3 copy + `IcebergScanSegment`).
**Builds on (DONE):** Phase 3 (seal→commit + watermark), 4a (hybrid hot∪cold), 5a (hydrate-from-Iceberg),
5b (watermark recovery), 5c.2 (shared validity), **5d D1 spike** (commit `894f5e1`).
**Branch:** `pinot-on-iceberg` worktree (main PRISTINE).

> **Goal.** Iceberg is the source of truth for the **committed** segment set; `catalog.json` becomes a
> per-writer local **cache** of the uncommitted tail (+ a convenience). A writer can serve *any* committed
> segment — including ones authored by another writer / for which it has no local star-tree — from Iceberg.

---

## 1. D1 RESOLVED — the OCC half of 5d is free

**Spike result (commit `894f5e1`, source + empirical):** iceberg-rust @ `b4c73df` handles optimistic
concurrency **internally**. `Transaction::commit` reloads the table and re-applies the `fast_append` on the
latest snapshot, and retries a retryable `CatalogCommitConflicts` (HTTP 409 on REST; requirement-check
in-process) with exponential backoff up to `commit_num_retries`=4. The container-free test
`concurrent_appends_from_same_base_both_land` proves two writers appending concurrently from the same base
both land with **no manual retry**.

**Consequence:** the planned **5d.1 "retry-on-conflict" loop is unnecessary** — `commit_segment` already
composes under concurrency. The only residual is the *exhausted-retries* terminal case (persistent heavy
contention beyond 4 retries), which surfaces as a `CatalogCommitConflicts` error; the seal is best-effort +
startup-reconciled, so that rare case is already handled (logged, retried next flush/reconcile). **No code
needed for 5d.1.** Under partition ownership (5e), same-table contention is low anyway (different partitions
of one table, commutative appends).

So **5d collapses to one real piece: 5d.2 — make Iceberg authoritative for *serving* the committed set.**

---

## 2. What is already done vs the one remaining gap (grounded)

| Write-side dependency on `catalog.json` | Status |
|---|---|
| Concurrency control on commits | ✅ free (D1 — iceberg-rust OCC) |
| Resume offsets / watermark | ✅ 5b (`merge_resume_offsets` from `current_watermark`) |
| Non-rebuildable validity bitmaps | ✅ 5c.2 (shared store) |
| Rebuildable indexes (star-tree/inverted/range) | ✅ rebuildable from shared Parquet via the S3-aware indexer (5c.1 finding) |
| **Serving the committed cold tier** | ⚠️ **GAP — only via a Ready owned star-tree** |
| Retention / compaction (segment *removal*) | ⛔ dep-blocked (D2: no delete-commit API at `b4c73df`) — single-writer maintenance until it lands |

**The gap (G1), precisely.** `SegmentQueryPlanner::owned_hybrid_split` (`query_exec.rs:1215`) returns the
cold tier from Iceberg **only when a Ready owned star-tree is bound to the current snapshot**; otherwise it
falls back to `(empty, all_metas)` — *"serving all sealed locally"* (`query_exec.rs:1245`). So a writer
serves committed segments from its **local `catalog.json`** whenever there's no star-tree. In multi-writer,
writer A's `catalog.json` does **not** contain writer B's committed segments → **A under-serves B's data**
unless a star-tree happens to cover it. This is the one thing that makes `catalog.json` still
load-bearing-for-serving, and it is exactly the **`IcebergScanSegment`** that Phase 4b deferred into Phase 5.

---

## 3. 5d.2 — `IcebergScanSegment`: serve committed Iceberg data without a star-tree

Add a `Segment` implementation that scans a committed table's Iceberg **data files** directly (projection +
predicate pushdown via the existing `iceberg`/DataFusion read path the foreign-table reader already uses),
with **no star-tree dependency**. Wire it into `owned_hybrid_split` as the cold tier's **fallback** when no
Ready star-tree exists:

- **Today:** `(Ready star-tree) ? (cold=star-tree, tail=local_tail) : (cold=∅, tail=ALL local)`.
- **5d.2:** `(Ready star-tree) ? (cold=star-tree, tail=local_tail) : (cold=IcebergScan(committed), tail=local_tail)`.
  i.e. the committed set is **always** served from Iceberg (star-tree when available, plain scan otherwise);
  only the **uncommitted local tail** is ever served from `catalog.json`. `committed_segment_ids` (already
  exists) defines the split; `local_tail_segments` (already exists) is the tail.

**This is the demotion:** after 5d.2, `catalog.json` is consulted for serving *only* the uncommitted tail —
it is no longer the source of truth for committed data. A fresh/failover writer (5e) serving another
writer's committed segments needs no local `catalog.json` entry for them (it reads Iceberg), exactly like
the 5a read replica.

### The tradeoff to flag (Decision E5)
This **replaces an indexed local read with a plain Iceberg scan** for committed, non-star-tree'd data — a
**query-path perf regression for a storage/correctness win** (and it inverts Phase 3's "Iceberg never gates
serving" into an Iceberg-read dependency for committed data). Mitigations: (a) the star-tree path is
unchanged and still preferred; (b) committed data is the cold tier (latency-tolerant by design); (c) local
disk remains a read-through cache for the Parquet. **Recommend accepting it** — it is the price of
"committed data is servable from Iceberg by any node," which is the whole multi-writer/stateless point. But
it is a real behavior change on the query path, so confirm.

### Folds in Phase 4b (drop the a1 2×-S3 copy)
Once committed data is fully servable from Iceberg (star-tree ∪ `IcebergScanSegment`) + the shared validity
(5c.2), the writer no longer needs its own `tables/…` Parquet copy: drop the a1 duplication and read the
Iceberg `wh/…` copy. **Sequence:** land `IcebergScanSegment` + the always-Iceberg-cold split FIRST (prove
serving), *then* stop writing the a1 copy (4b) as a follow-up increment — never both at once.

---

## 4. Scope, non-goals, decisions

**In scope (5d):** `IcebergScanSegment` + always-serve-committed-from-Iceberg split; then the 4b a1-drop as
a separate increment. **Out of scope / deferred:** multi-writer retention/compaction (D2, dep-blocked);
partition ownership + rebalance recovery (5e); the index-spec migration (Phase 6).

**Decisions for Jason:**
- **E5 (the one real call):** accept the committed-non-star-tree serving path becoming a plain Iceberg scan
  (indexed-local → Iceberg-scan; perf-for-correctness). *Recommend yes.*
- **Seq:** `IcebergScanSegment` + split change first (verifiable single-writer: a committed segment with no
  star-tree served from Iceberg, not local), then 4b a1-drop. *Recommend yes.*
- **5d.1:** confirm we add NO retry loop (D1 shows it's redundant). *Recommend yes — rely on iceberg-rust.*

---

## 5. Testability (contract-test-first)

- **`IcebergScanSegment` (container-free, `MemoryCatalog` + `memory://`):** commit a segment, **no**
  star-tree, query `SELECT … GROUP BY` → assert it is served via the Iceberg cold path
  (`QUERY_STATS.path` / the cold-segment set), not the local `catalog.json` scan, and matches the data.
  A "fresh writer with empty `catalog.json`" variant (à la 5a replica) serves it from Iceberg alone.
- **Split correctness:** sentinel test (reuse the 4a `hybrid_no_double_count_across_seal` shape) — committed
  rows come from Iceberg, an uncommitted-tail sentinel from local, counted once, no double-count, with **no
  star-tree present** (the new path).
- **4b a1-drop (later increment):** assert no `tables/…` Parquet copy is written for a sealed segment and
  the committed read still succeeds from the Iceberg `wh/…` copy.
- **Live e2e:** rides on the 5e broker harness (writer A seals without a star-tree, writer B serves it from
  Iceberg). Run live by me, not a subagent.

**The win at the end of 5d:** committed data is servable from Iceberg by *any* node regardless of local
star-tree state; `catalog.json` is a per-writer cache of the uncommitted tail only — the last structural
blocker before 5e (partition ownership) is gone.
