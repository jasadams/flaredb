# Phase 4b: Eliminate the a1 Data Duplication

> **UPDATE 2026-06-25 (post-5d, grounded).** 5d landed `IcebergScanSegment` +
> the always-Iceberg cold split — so **4b's *serving* half is DONE**: committed
> data is servable from Iceberg without a star-tree (the §6 sketch steps 1–2).
> The remaining **delete-our-copy half is confirmed entangled and is NOT a small
> increment.** Grounded re-check found a SECOND consumer of a committed segment's
> `parquet_location`: the **`OlapSchema` native-scan `TableProvider`**
> (`schema_provider.rs:209`) builds its `SegmentTable` from ALL local-catalog
> segments via `parquet_location`, with **no Iceberg cold path**. 5d only
> rerouted the `SegmentQuery` aggregation path; the native-scan path (`SELECT *`,
> non-aggregation) still reads committed data from the `tables/…` copy. So
> deleting the copy / removing committed segments from the local catalog would
> **regress `SELECT *` on committed data** unless the OlapSchema native-scan path
> ALSO gets an Iceberg cold read (a second integration parallel to 5d) — plus a
> delete/GC mechanism and the local-as-cache model this doc already called for.
> **Revised plan:** the delete-our-copy half rides with the local-as-cache work
> (a cache/eviction phase, naturally alongside or after 5e), and must include
> wiring the OlapSchema native-scan path to Iceberg cold reads. Append-only only
> (upsert committed serving is still local until the validity-aware cold scan).
> The duplication remains a bounded, transient 2×-cold-S3 cost until then.

**Date:** 2026-06-22 (updated 2026-06-25)
**Status:** Serving half DONE (via 5d); delete half DEFERRED to the local-as-cache work (rationale above + §3, §5)
**Parent:** `2026-06-21-phase4-hybrid-query-design.md` (4b — the deferred a2/duplication removal); `2026-06-20-pinot-on-iceberg-target-architecture.md`
**Branch:** `pinot-on-iceberg` worktree (main stays pristine)
**Builds on:** Phase 3 (seal → Iceberg commit, a1: the sink writes its own data file), Phase 4a (hybrid read: committed sealed data served from the owned Iceberg star-tree, local copy excluded).

> **TL;DR — recommendation up front.** 4b's substance (read committed data from Iceberg *without* a star-tree, then delete our own copy) is genuinely **Phase-5 work**: it only pays off under the stateless/local-as-cache model, and standalone in single-node Phase 4 it **trades bounded S3 storage for an Iceberg-read-dependency on committed data + a scan-vs-indexed-local perf risk**. I recommend **folding 4b into Phase 5** and keeping the a1 duplication as a bounded, transient cost until then. This doc lays out *why*, with the alternatives, so the call is yours.

---

## 1. What the a1 duplication actually is (grounded)

For an S3 deployment (the only one where the sink runs — it requires object storage), a sealed segment's bytes already exist in **two S3 objects**:

- **Our copy:** `s3://<bucket>/tables/{table}/{segment}/data.parquet` — written by `flush.rs`, uploaded, and the **local file removed** (`task.rs:1448`). `ParquetSegment` streams from this `parquet_location` (FLA-108: "S3 segments stream, never cached locally"). This is what the local catalog + the hybrid's local-tail read.
- **The Iceberg copy:** `s3://<bucket>/wh/{ns}/{table}/data/<segment_id>-…parquet` — written by the Phase-3 sink via iceberg-rust's `DataFileWriter` (proper field-id metadata → interoperable). This is what the owned Iceberg star-tree was built from, and what other engines read.

So the duplication is **2× S3 storage** for every committed sealed segment. There is no longer a *local-disk* duplication (the local file is already gone). 4b is about deleting **our** S3 copy and serving committed data from the **Iceberg** copy.

---

## 2. Why deleting our copy needs a new component — and why that's the catch

Phase 4a's cold read is **star-tree-only** (`IcebergSegmentSource.segments_for` returns the star-tree segment or empty). The hybrid engages **only when a Ready owned star-tree is bound to the current snapshot**; otherwise it falls back to the **all-local** path (correct, uses our copy + local indexes).

If we delete our S3 copy, that all-local fallback **breaks** — there is nothing local to fall back to. Committed data must then be servable from Iceberg in **every** state:

- **No owned star-tree** (the common case — a star-tree is opt-in): today these tables are all-local. Delete our copy → committed data has **no reader** unless we add an Iceberg **scan** path.
- **Star-tree lags the current snapshot** (just sealed a new segment, not yet rebuilt): today → all-local fallback. Delete our copy → the older committed segments the stale star-tree doesn't cover have no reader → **undercount**.

So 4b requires a **new `IcebergScanSegment`** (cold read of the committed data files via `to_arrow`, no star-tree) so committed data is *always* servable from Iceberg. That is the real new work — and it brings two problems:

1. **Iceberg-read-dependency on committed data.** Once our copy is gone, reading committed data *requires* the Iceberg catalog + its data files to be reachable. This **inverts Phase 3's invariant** ("Iceberg never gates ingestion/serving") into "Iceberg gates reads of committed data." Acceptable under Phase 5's explicit stateless model; a real new coupling for a single-node box reading its own data.
2. **Scan-vs-indexed-local perf.** For a **non-star-tree'd** table, our copy is read by `ParquetSegment` *with its local indexes* (bloom, range, sorting). An `IcebergScanSegment` is a **plain scan** of the Iceberg data files (the indexes are FlareDB sidecars, not in the Iceberg copy). So for non-star-tree'd owned tables, 4b would make committed reads **slower** (lose the indexes) to save storage. That is the wrong trade for a query engine (database-engine mindset: never regress a query path for a non-query win).

---

## 3. Why this is Phase-5 work, not standalone Phase-4b

The two problems above are exactly what **Phase 5 (stateless multi-binary, local-as-cache)** is designed to resolve:

- Phase 5's model is **explicitly** "cold data lives in shared Iceberg; local disk is a pure cache." There, the Iceberg-read-dependency is the *intended* architecture, not a regression — a stateless node has no local copy by design.
- Phase 5 brings the **index overlay binding** (Phase 6 / the `IndexCatalog`) so cold reads can be index-accelerated from the shared store, not just star-tree or plain scan — removing the "lose the local indexes" perf cliff.
- Phase 5 needs a cache-management story (what to keep local, eviction) — the right home for "delete our copy" decisions, rather than an unconditional delete-on-commit.

Doing 4b standalone now means building the `IcebergScanSegment` + the delete-our-copy logic **without** Phase 5's cache model or the index overlay — i.e., paying the perf/coupling cost without the infrastructure that makes it clean. The only thing gained is ~2× → 1× S3 storage for committed segments, which is **bounded** (it's cold data; the hot tier and indexes are unaffected) and **transient** (Phase 5 removes it properly).

---

## 4. Options

- **A — Full 4b now:** build `IcebergScanSegment` + delete our S3 copy on commit-confirm. Eliminates the duplication; accepts the Iceberg-read-dependency and the non-star-tree'd scan perf regression. Most invasive; the perf regression is the dealbreaker for a query engine.
- **B — Scan segment now, defer delete:** add `IcebergScanSegment` so owned cold data is readable from Iceberg without a star-tree, but **keep** our copy (don't delete). This *adds* a read path without removing the duplication — so it buys nothing now (the local path is still used + faster) and is dead code until Phase 5. Not worth it.
- **C — Defer 4b into Phase 5 (RECOMMENDED):** accept the a1 duplication (bounded, transient 2× S3 for committed cold) until Phase 5, where `IcebergScanSegment` + local-as-cache + the index overlay make the elimination clean and *valuable* (it's how a stateless node reads at all). Track it as a Phase-5 deliverable. Zero risk now; no perf regression; the duplication is just cold-storage cost.
- **D — Reduce duplication at the source (write-through a2):** make `flush.rs` write the sealed Parquet *through* iceberg-rust's writer to a single location (the Phase-3 "a2-flush-surgery"). One write, one copy, field-ids intact. But this is the **risky hot-path surgery** Phase 3 already weighed and deferred (read-back compat for our bloom/sort/dict + the inline range-index read-back), and it makes *our* read path depend on iceberg-written Parquet. High risk for the same bounded win. Not recommended now.

---

## 5. Recommendation

**C — fold 4b into Phase 5.** The duplication is a bounded, transient cold-storage cost. Eliminating it correctly requires the `IcebergScanSegment` + local-as-cache + index-overlay machinery that *is* Phase 5; doing it standalone now regresses the non-star-tree'd query path and couples committed reads to Iceberg for only a storage win. Phase 4a already delivered the headline value (committed data served from Iceberg, accelerated, counted once); the duplication removal rides naturally on Phase 5.

If you want the duplication gone sooner regardless, **A** is the honest path (not B/D) — but it should then be scoped with the `IcebergScanSegment` *and* a plan for the non-star-tree'd perf (e.g., require a star-tree on sink-backed tables, or accept the scan). Flagged for your call.

---

## 6. If we do A anyway — the sketch (for completeness)

1. **`IcebergScanSegment`** (`src/iceberg_startree/`): an `Arc<dyn Segment>` over a committed snapshot's data-file URLs; `query` streams them via `to_arrow` (delete-free, append-only — Phase 2b's `classify_delete` already guarantees this for owned) and aggregates per the `AggregationRequest` (reuse the `ParquetSegment` scan/aggregate path, just a different byte source). Container-tested like the Phase-2 segment.
2. **Cold resolution = star-tree ∪ scan:** extend the owned cold path so `segments_for` (or a sibling) returns the star-tree segment when Ready, else an `IcebergScanSegment` over the committed snapshot — so committed data is *always* served from Iceberg. The classifier then excludes **all** committed local segments unconditionally (not gated on star-tree readiness).
3. **Delete our copy on commit-confirm:** after the sink commit + a verification read (or reconciliation), delete `s3://…/tables/{t}/{seg}/data.parquet` and null `parquet_location`. The local catalog keeps the segment metadata (for the classifier + index bookkeeping); only the bytes go.
4. **Tests:** `owned_table_without_startree_reads_committed_from_iceberg`; `deleted_local_copy_still_served_from_iceberg`; no-double-count regression; a perf note documenting the scan-vs-indexed gap.
