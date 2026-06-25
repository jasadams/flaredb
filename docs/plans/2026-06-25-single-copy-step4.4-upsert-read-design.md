# Single-Copy Step 4.4 — full upsert read serving from Iceberg (writer + replica)

**Date:** 2026-06-25
**Status:** **DONE + VERIFIED 2026-06-25.** 4.4a (F2 native validity, commit c14fa9d) + 4.4b (replica upsert,
commit 00e29b4) both landed. A1/B1 as approved. Upsert committed data is now served-from-Iceberg with the
validity bitmap on BOTH paths (aggregation + native `SELECT *`) and BOTH nodes (writer + replica); the
"validity-aware cold scan" is the per-segment `ParquetSegment`-over-Iceberg-URL path; the classifier stays
(repurposed, per the 4.3 finding). LIVE replica-upsert e2e passes (dead row excluded from `SELECT *` +
`GROUP BY`, from Iceberg + shared validity store, no local copy).
**Parent:** `2026-06-25-single-copy-step4-flip-design.md` (4.4 = the read-side completion where the classifier
truly "collapses"). Builds on 4.1a–c (all M3 single-write), 4.2 (reconciliation gone), 5c.2 (shared validity),
step 2 (replica native scan, append-only).
**Branch:** `pinot-on-iceberg` worktree (main PRISTINE).

---

## 1. What's already done vs. the actual gaps

Grounding the code (see the 4.4 surface map) shows the three named pieces collapse to **two real gaps**:

- **"Validity-aware upsert cold scan" — already exists.** On the WRITER **aggregation** path, an upsert
  table's committed data is served by `build_cached_segments` building per-segment `ParquetSegment`s over the
  (now-Iceberg) `parquet_location`, with the validity bitmap wired from the `BitmapRegistry` and pushed into
  the reader as a `ParquetAccessPlan` (`query_exec.rs:1483-1497`, `parquet_segment.rs:801-852`). This is the
  validity-aware cold scan; it works over S3/Iceberg URLs. `IcebergScanSegment` **cannot** do this (per-segment
  positional bitmap vs. a whole-snapshot `to_arrow` stream — surface map §3), so the per-segment path *is* the
  design. ⇒ The 4.3 "classifier collapse" is therefore **cosmetic** (the upsert "local-tail" is this cold
  path); no query-path deletion. Confirmed, not new work.

- **Gap A — F2: the native (`SELECT *`) path applies no validity, on BOTH nodes.** `OlapSchema::table`
  builds every `ParquetSegment` with `valid_doc_ids = None` (`schema_provider.rs:193-206`), and
  `SegmentTable::scan` only attaches an access plan from the *inverted-index* bitmap, gated on a non-empty
  equality predicate (`table_provider.rs:151-178`). So a bare `SELECT *` on an upsert table reads dead rows —
  pre-existing on the writer too, and the reason step 2 left replica upsert segments empty.

- **Gap B — the replica has no validity at all.** `build_engine` wires **no** `BitmapRegistry` and never loads
  validity from the shared store; `hydrate_replica_catalog` leaves upsert tables with **empty** segments
  (step-2 gate, `iceberg_sink.rs:726-734`). So a replica serves nothing for upsert committed data on the
  native path and has no per-segment bitmap for the aggregation path either.

---

## 2. Gap A — apply validity on the native scan (F2)

Two coupled changes:

1. **`OlapSchema` carries a `BitmapRegistry`** (new optional field, set on both writer + replica) and wires
   each `ParquetSegment` it builds with that segment's validity bitmap — exactly as `build_cached_segments`
   does (`bitmap_from_registry_or_disk`). So the native-scan `ParquetSegment`s become bitmap-aware. (Writer:
   reuse the existing registry recovery populates; replica: §3.)
2. **`SegmentTable::scan` attaches the validity access plan unconditionally** (not predicate-gated). Today it
   attaches a `ParquetAccessPlan` only from the inverted-index match bitmap when predicates are non-empty.
   Change: for each surviving segment, build the row selection from **validity ∩ inverted-match**:
   - no predicate + has validity → access plan = validity bitmap (the F2 fix);
   - predicate + validity → **intersect** the inverted-match bitmap with the validity bitmap before
     `build_access_plan_from_bitmap` (dead rows excluded from the matched set);
   - predicate + no validity (append-only) → today's behavior (inverted-match only);
   - neither → full scan (append-only, no predicate) — unchanged.
   Reuse `build_validity_access_plan_from_metadata` / `build_access_plan_from_bitmap` (already row-group-
   aligned for local + S3, `table_provider.rs:310-316`).

**Positional correctness:** the validity bitmap is positional within the segment's Parquet; post-single-write
the Iceberg copy *is* the bitmap's reference (4.1c built the PK index + bitmap against it), so applying it to
the Iceberg-`parquet_location` read is aligned. ✓

**Decision A1:** does `OlapSchema` get the registry (in-memory, live invalidations visible) or load bitmaps
from disk/shared store lazily per `table()` call? Recommend the **registry** (consistent with the aggregation
path; live upsert invalidations visible; the writer already has one). The replica populates it at hydration
(§3).

## 3. Gap B — replica upsert serving (validity from the shared store)

1. **`build_engine` creates a `BitmapRegistry`** and threads it into both the `SegmentQueryPlanner`
   (`.with_bitmap_registry`) and the new `OlapSchema` registry field (§2).
2. **`hydrate_replica_catalog` registers upsert segments too** (drop the step-2 gate): one catalog segment
   per committed Iceberg data file (`parquet_location = data-file URL`), for upsert *and* append-only.
3. **Load each committed upsert segment's validity from the shared store** into the registry during
   hydration: `shared_validity::fetch_current(store, prefix, table, segment_id)` → `register_bitmap`. `None`
   (never published) ⇒ all-valid (no bitmap registered, reader sees all rows). This is the replica analog of
   recovery's `load_validity_with_shared_fallback` (but shared-store-only — a replica has no local
   `valid_docs.bitmap`).

After §2 + §3, both replica paths serve upsert committed data correctly: aggregation via
`build_cached_segments` + registry (already wired once the planner has the registry), native `SELECT *` via
the F2-fixed `SegmentTable` + registry.

**Decision B1:** the replica loads validity **at hydration** (snapshot-in-time). A replica is a read replica
of *committed* data; new invalidations arrive only via new commits (new snapshots) → a re-hydrate/refresh.
Accept hydration-time load (document that a replica reflects validity as of its last hydrate). Confirm.

## 4. The classifier (4.3) — no change
Per the 4.3 finding, the classifier is load-bearing/repurposed and `local_tail_segments` is benign+defensive.
4.4 does not delete it. (Optional later cosmetic: rename "local tail" → "owned cold metas" once it's clear
they're Iceberg-served — not in scope here.)

## 5. Testability (contract-test-first; I run container e2e live)
- **F2 (container-free + live):** an upsert table, seal a segment, invalidate a row (bitmap clears a
  doc-id); assert a bare `SELECT *` EXCLUDES the dead row (writer). Today it would include it — proves the
  fix. Also `SELECT * WHERE k=v` excludes dead rows AND still prunes (predicate ∩ validity).
- **Replica upsert (live container e2e):** writer seals + invalidates an upsert segment, publishes validity
  to the shared store; a fresh replica (no local copy) answers `SELECT *` and `GROUP BY` over committed
  upsert data with the dead row excluded — purely from Iceberg + the shared validity store. Extends
  `tests/iceberg_read_replica_e2e.rs`.
- Full non-container suite green; clippy zero-new; M1/M2 + append-only paths unchanged.

## 6. Decisions for Jason
1. **A1:** `OlapSchema` carries the `BitmapRegistry` (vs. lazy disk/shared load). Recommend **registry**.
2. **B1:** replica loads validity at **hydration** (snapshot-in-time; refresh on re-hydrate). Recommend
   **accept**.
3. **Scope:** 4.4 = Gap A (F2 native validity, both nodes) + Gap B (replica registry + shared-validity load +
   drop the step-2 upsert gate). The "validity-aware cold scan" + classifier collapse are already satisfied
   by the per-segment path (no new work / no deletion). Confirm.
4. **Decompose:** 4.4a = F2 native-scan validity (writer, container-free + live); 4.4b = replica upsert
   (registry + shared-validity load + gate removal, live e2e). Each its own commit. OK?
