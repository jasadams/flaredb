# Phase 4: Hybrid Query — Mutable Hot Tier ∪ Iceberg Cold Tier

**Date:** 2026-06-21
**Status:** Design (pre-implementation, awaiting Jason's review)
**Parent:** `2026-06-20-pinot-on-iceberg-target-architecture.md` (Phase 4; parent Open Decision 4 — the hybrid time boundary)
**Branch:** `pinot-on-iceberg` worktree (main stays pristine)
**Builds on:** Phase 2 (`IcebergSegmentSource` — star-tree over Iceberg snapshots), Phase 3 (seal → Iceberg commit + the `flaredb.kafka.offsets` watermark in each snapshot summary), and the Phase-3 reconciliation/idempotency machinery.

> **Goal:** a query over an owned table reads its **committed sealed data from Iceberg** (star-tree-accelerated, interoperable) and its **fresh data from the native mutable tier**, under one optimizer, with **no double-counting and no gap** across the seal handoff — the Pinot real-time/offline boundary, with the Kafka offset watermark as the boundary. This is what lets Phase 5 (stateless compute) read all cold data from shared Iceberg, and lets us finally drop the local `data.parquet` duplication (the deferred Phase-3 "a2").

---

## 1. The crux insight: the boundary is **segment-aligned**, so no per-row offsets are needed

The investigation found the mutable tier tracks **only segment-level offsets** (`MutableSegment.start_offset` / `latest_offset`, `mutable_segment.rs:876/881`) — there is **no per-row offset column**, and `AggregationRequest` has no offset/row-range predicate. A naïve "mutable serves rows where offset > T" is therefore impossible without adding a per-row offset column.

**It isn't needed.** Seals happen at segment boundaries: a sealed segment covers a contiguous offset range `[start..O]`, and the very next mutable segment starts at `O+1`. So the hot/cold split is **already segment-aligned** — every mutable segment is *entirely* above the last sealed offset; every sealed segment is *entirely* below it. The boundary is between segments, never inside one. Phase 4 splits **whole segments** by the watermark, never rows. This is the key simplification that makes Phase 4 tractable on the current mutable tier.

---

## 2. Current state (grounded — see the hybrid-read map)

- **One flat union, no watermark.** `SegmentQueryPlanner::plan_extension` (`query_exec.rs:1440`) builds `Vec<Arc<dyn Segment>>` = sealed (local catalog via `build_cached_segments`, `:1506`) **+** mutable (`MutableSegmentsRegistry`, `:1518-1527`), all fed to one `SegmentQueryExec` (`:1529`). `reaggregate` (`segment_query.rs:429`) sums partials additively — **a row in two segments is double-counted.**
- **Double-counting is held off only by flush ordering**, not query-time filtering: `post_flush_updates` (`task.rs:1297`) adds the sealed segment + saves the catalog + refreshes the provider, and only **then** `drop_flushed` (`:1432`) removes the mutable rows (FLA-118). There is a transient both-visible window; the trade is "never undercount, accept a momentary overcount." **No offset/watermark is consulted at query time.**
- **No owned→Iceberg read path exists.** The Phase-3 `IcebergSink` is **write-only** (`commit_segment`/`reconcile`/`committed_snapshot_for`); its catalog handle is never registered for reads. Owned tables resolve *exclusively* through the local catalog. The read-side `IcebergSegmentSource` (`source.rs:128`) is keyed on **attached foreign** catalogs only (`IcebergStarTreeRegistry`, registered only from `iceberg_attach.rs:348`).
- **The watermark is written but never read.** Phase 3 stamps `PROP_KAFKA_OFFSETS` via `set_snapshot_properties`; nothing reads `snapshot.summary().additional_properties[PROP_KAFKA_OFFSETS]` back. `OffsetWatermark::decode` exists and is tested.
- **The `Segment` trait** (`segment_query.rs:198`) has no offset/time/row-range concept — only column predicates.

---

## 3. The correctness model — partition sealed segments by Iceberg membership

For an owned table with a sink, classify every sealed segment, then assemble three disjoint groups:

```
   ┌─────────────────────── owned table query ───────────────────────┐
   │  COLD-Iceberg          │  COLD-local-tail      │  HOT-mutable     │
   │  segments committed    │  sealed segments NOT   │  mutable segs    │
   │  to Iceberg (≤ T)      │  yet in Iceberg (> T)  │  (offsets > last │
   │  → IcebergSegment-     │  → local ParquetSeg-   │   sealed offset) │
   │    Source (star-tree)  │    ment (as today)     │  → as today      │
   └────────────────────────┴────────────────────────┴──────────────────┘
        served from Iceberg      served from local        served native
```

**Disjointness (no double-count, no gap):**
- A sealed segment is read **either** from Iceberg (if committed) **or** from local (if not) — never both. The classifier is the single source of truth for which.
- Mutable segments are disjoint from all sealed (post-seal offsets), exactly as today.
- The local-tail is the **safety net** for Phase-3's best-effort commit: if an Iceberg commit failed/lagged, that segment stays correct (served locally) until reconciliation moves it to Iceberg. **This preserves Phase-3's "Iceberg never gates ingestion"** — a lagging sink degrades to today's local read, never to a wrong answer.

**Classifier — Iceberg membership, robust to holes.** The authoritative test is "does Iceberg have a snapshot whose `flaredb.segment_id` == this segment's id?" (Phase 3 stamps it; `committed_snapshot_for` already answers it). A naïve watermark cut ("≤ T → in Iceberg") is **unsafe under non-contiguous commits** — a failed seal at `O1` followed by a successful `O2` leaves a hole below `T=O2`, and a watermark cut would drop `O1` locally too → gap. So the classifier uses the **committed segment-id set**, cached per table with a short TTL (mirroring the Phase-2 snapshot-id TTL cache), refreshed from the Iceberg table metadata. The watermark `T` is still read (for observability + the Phase-5 stateless cut) but membership is the per-segment set, not a single offset.

> **Why not just trust reconciliation to keep Iceberg caught up?** Reconciliation runs at startup; a transient commit failure mid-run leaves a segment local-only until the next restart. Query-time correctness cannot assume Iceberg is current — hence the per-segment classifier + local-tail.

### Refinement (found during 4a implementation): gate the hybrid on the **owned star-tree being Ready for the current snapshot**, which makes `committed == covered`

The naïve "exclude *all* committed segments from local, serve them from the Iceberg star-tree" has a **lag hole**: the Phase-2 `IcebergStarTreeSegment` is bound to a *specific* snapshot `S_indexed`. If commits advanced the table past `S_indexed` (the star-tree hasn't rebuilt yet), the segments in `(S_indexed, current]` are *committed* (so the classifier would drop them from local) but *not covered* by the star-tree → **undercount**.

The clean fix reuses the Phase-2 SEAM-1 rewrite gate (`IcebergStarTreeRegistry::should_rewrite`, which only fires when a `Ready` artifact is bound to the table's **current** snapshot):

```
  if owned table T has a sink AND an owned Iceberg star-tree is Ready for T's CURRENT snapshot:
     # star-tree covers EXACTLY the current snapshot = ALL committed segments, so committed == covered
     cold_iceberg = IcebergSegmentSource.segments_for(owned_ref(T))   # the Ready star-tree segment
     local_tail   = local_tail_segments(local sealed, committed_segment_ids(T))   # uncommitted only
     hot_mutable  = MutableSegmentsRegistry[T]
     segments = cold_iceberg ++ local_tail ++ hot_mutable             # disjoint, no lag hole
  else:
     # no current owned star-tree → today's path, byte-for-byte (all local sealed ++ mutable)
     segments = build_cached_segments(all local sealed) ++ hot_mutable
```

Because the hybrid only engages when the star-tree is Ready **for the current snapshot**, `committed_segment_ids` (all stamped ids) equals the star-tree's covered set — so `local_tail_segments` is exactly right and the lag hole cannot occur. When the star-tree lags or is absent, the engine cleanly falls back to today's all-local path (correct, just unaccelerated). **This also means 4a's cold tier is star-tree-only** (no new scanning Iceberg segment needed) — the un-accelerated cold case stays on the local `data.parquet` until a later phase adds an Iceberg *scan* segment (and drops local). The `committed_segment_ids` primitive + `local_tail_segments` classifier (both landed in Increment 1) are the building blocks; the gate is the existing `should_rewrite`.

---

## 4. The new seam: reading an owned table from Iceberg

Three pieces, all reusing Phase-2 machinery:

1. **Register the sink's catalog for reads.** Today `IcebergSink` holds its writable `Arc<dyn Catalog>` privately. Phase 4 also registers it (and the owned namespace) into a read-side registry so the planner can resolve an owned table → its Iceberg table. **Recommendation:** reuse `IcebergStarTreeRegistry::register_catalog` with a reserved owned-catalog name (e.g. `"flaredb-owned"`), so the **existing** `IcebergSegmentSource` resolves owned snapshots with zero new source code — provenance collapse in action (owned = a catalog that happens to be ours).
2. **Map owned table-name → Iceberg `TableIdent`.** An owned bare name `events` maps to `flaredb-owned.<namespace>.events`. The planner gains a branch: for a bare owned table that has a sink, build the cold-Iceberg `IcebergTableRef` and ask `IcebergSegmentSource::segments_for` for the star-tree-accelerated cold segments — the same call foreign tables use.
3. **Star-tree over owned Iceberg.** Defining a star-tree on an owned table commits its config to the same `IcebergStarTreeRegistry` (the Phase-2 DDL already does this for foreign tables; owned tables reuse it). The build runs over the owned Iceberg snapshots (Phase-2 build path, unchanged). So owned cold queries get Pinot-class acceleration via the identical path foreign tables use.

**Reading the watermark `T`:** load the owned table, `metadata().current_snapshot().summary().additional_properties[PROP_KAFKA_OFFSETS]` → `OffsetWatermark::decode`. TTL-cached per table (the `IcebergSegmentSource` already loads the table per query and can surface T + the committed segment-id set in one metadata read).

---

## 5. The hybrid assembly (where it hooks in)

`SegmentQueryPlanner::plan_extension` (`query_exec.rs:1440`) gains an **owned-hybrid branch** when the table has a sink:

```
  if owned table T has an Iceberg sink:
     committed = sink_registry.committed_segment_ids(T)        // cached, per-segment membership
     cold_iceberg = IcebergSegmentSource.segments_for(owned_ref(T))   // ≤ T, star-tree (Phase 2)
     cold_local   = build_cached_segments(local sealed segments WHERE id ∉ committed)  // the tail
     hot_mutable  = MutableSegmentsRegistry[T]                  // as today
     segments = cold_iceberg ++ cold_local ++ hot_mutable       // disjoint by construction
  else:   // no sink → today's behavior, byte-for-byte
     segments = build_cached_segments(all sealed) ++ mutable
```

`SegmentQueryExec` + `reaggregate` are **unchanged** — they just receive a different (disjoint) segment set. The only new logic is the classifier filtering the local sealed set and adding the Iceberg cold set. **No-sink path is byte-for-byte today's behavior** (additive, safe).

---

## 6. What this unlocks (and the duplication finally dies)

Once committed sealed data is read from Iceberg, the **local `data.parquet` for committed segments is redundant** — its only remaining consumers (the local `ParquetSegment` cold read) are superseded by the Iceberg cold read. So Phase 4 (or a 4b follow-on) can **drop the local `data.parquet` after Iceberg confirms the commit**, eliminating the Phase-3 a1/a2 duplication *correctly* (the file is gone only once Iceberg provably has an interoperable, field-id'd copy). The local catalog still tracks the segment (for the tail-classifier + indexes), but the bytes live once, in Iceberg. This is the clean a2 the Phase-3 design deferred here.

And it's the foundation for **Phase 5 (stateless compute):** a fresh node with no local catalog reads *all* cold data from shared Iceberg and recovers the hot tier from Kafka — the hybrid assembly degenerates to `cold_iceberg ++ hot_mutable` (empty local-tail).

---

## 7. Open decisions (Jason's call — flag, don't silently resolve)

- **A. Membership classifier vs watermark cut.** Recommendation: **per-segment committed-id set** (robust to non-contiguous commits), TTL-cached. The single-offset watermark cut is simpler but unsafe under holes (§3). Accept the cached-set approach?
- **B. Per-partition watermark / multi-partition tables.** Seals + mutable segments are per-partition; each Iceberg snapshot's watermark covers one partition's offset. The classifier is per-segment (partition-agnostic — segment ids encode the partition), so multi-partition falls out **if** membership is per-segment (another reason to prefer A's set over a per-partition offset cut). Confirm we key on segment-id membership, not per-partition offsets.
- **C. When to drop the local `data.parquet`** (§6). Options: (i) in Phase 4, drop-after-Iceberg-confirm (eager dedup, smaller disk, but the local read path must already be off it); (ii) defer to a 4b/Phase-5 step (keep the local copy as a cache during Phase 4, drop when the read path fully cuts over). Recommendation: **(ii) — land the hybrid read first (4a), drop local in 4b** once the Iceberg cold read is proven, to de-risk. OK?
- **D. Owned-catalog registration shape.** Recommendation: reuse `IcebergStarTreeRegistry::register_catalog("flaredb-owned", sink.catalog())` so the existing `IcebergSegmentSource` serves owned cold reads unchanged. The alternative (a parallel owned read source) duplicates Phase-2 logic — rejected (DRY). Confirm reuse.
- **E. Scope of 4a.** Recommendation: 4a = the hybrid assembly + owned→Iceberg cold read (star-tree-accelerated) + per-segment classifier + watermark read, single-node, **keeping** the local `data.parquet` (no drop yet). That's a self-contained, container-testable increment (seal → commit → query reads cold from Iceberg, asserts the star-tree path + correct results + no double-count with a still-ingesting hot tier). 4b drops local. Agree?

---

## 8. Tests (contract-test-first; container e2e — the full path works at `b4c73df`)

The headline proves the hybrid actually splits and accelerates — correct results are necessary but **not sufficient** (today's flat union already returns correct results). The instruments are the Phase-2 ones (`assert_uses_index`, `QUERY_STATS.path`), plus a no-double-count assertion.

1. **`hybrid_reads_cold_from_iceberg_hot_from_mutable` (container e2e):** ingest rows → seal a segment (Phase-3 commits it + builds an owned star-tree) → ingest MORE rows (now in the mutable tier) → run a `GROUP BY`. Assert: (a) the cold portion is served by the **Iceberg star-tree** (`assert_uses_index` on the owned cold segments / `QUERY_STATS.path == STAR_TREE`), (b) the hot portion is served by the mutable scan, (c) the aggregate equals the ground truth over **all** rows (cold + hot), and (d) **no double-count** — the sealed rows are counted exactly once even though they may still be in a both-visible window.
2. **`hybrid_no_double_count_across_seal` (the correctness backbone):** force the both-visible window (sealed segment committed to Iceberg AND still in the mutable buffer pre-`drop_flushed`); assert `COUNT(*)` equals the true row count (the classifier excluded the local copy of the committed segment, so Iceberg's copy counts once). This is the test that fails if the classifier is wrong.
3. **`hybrid_local_tail_when_iceberg_lags`:** seal a segment but skip/fail its Iceberg commit (local-only); query; assert the segment is served from **local** (not dropped, not missing) and the result is correct — proving the safety net. After reconciliation commits it, assert it flips to the Iceberg cold path.
4. **`no_sink_is_unchanged` (regression):** a table with no sink takes today's exact path (flat local ∪ mutable union) — byte-for-byte.
5. **Classifier unit tests:** membership set partitions a sealed-segment list into cold-Iceberg vs local-tail correctly, incl. the non-contiguous-hole case (§3).

---

## 9. Implementation steps (contract-test-first), once §7 is decided

0. **Write `hybrid_no_double_count_across_seal` first** — it fails today (flat union double-counts in the both-visible window). The spec.
1. **Watermark + committed-set reader:** read `PROP_KAFKA_OFFSETS` + the committed `flaredb.segment_id` set from the owned Iceberg table metadata; TTL-cache per table (extend the Phase-2 snapshot cache). Unit tests.
2. **Register the sink catalog for reads** (`IcebergStarTreeRegistry::register_catalog("flaredb-owned", …)` at sink setup in `main.rs`); owned table-name → `IcebergTableRef` mapping. Unit tests.
3. **The classifier:** partition a table's local sealed segments into cold-Iceberg (committed) vs local-tail (not). Unit tests incl. the hole case.
4. **The owned-hybrid branch in `plan_extension`:** assemble `cold_iceberg ++ cold_local_tail ++ hot_mutable`; gate on "table has a sink" (else today's path). Container e2e (tests 1–4).
5. **(4b, separate)** drop the local `data.parquet` after Iceberg confirms (eliminate the duplication) — its own regression gate.
6. `cargo clippy` (pedantic+nursery) clean, no `#[allow]`; `cargo fmt --check`; full suite green `-j 2`; container e2e run live by the orchestrator.

---

## 10. Risks & non-goals

- **Risk: classifier staleness.** A TTL-cached committed-set could be momentarily stale → a just-committed segment briefly read from local (harmless: still correct, just not yet accelerated) or a just-failed one briefly assumed committed (the membership set only ever *gains* committed ids from real Iceberg metadata, so this direction can't produce a gap — a segment is "committed" only if Iceberg actually has it). Correctness is preserved; only acceleration timing wobbles.
- **Risk: owned star-tree build cost** over Iceberg snapshots — same as Phase 2 foreign; reuse its async build + queryable-before-indexed fallback (the cold-local-tail IS that fallback before the owned star-tree is built).
- **Non-goal (Phase 5):** multi-binary / stateless compute, dropping the local catalog as source of truth. Phase 4 keeps the local catalog (for the tail-classifier + indexes); it just stops reading committed *data bytes* from it.
- **Non-goal:** MoR/deletes on owned tables — owned sealed data is append-only by construction (`fast_append`).
