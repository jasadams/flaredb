# Phase 3: Seal a Mutable Segment → Commit it as an Iceberg Snapshot

**Date:** 2026-06-21
**Status:** Design (pre-implementation, awaiting Jason's review)
**Parent:** `2026-06-20-pinot-on-iceberg-target-architecture.md` (Phase 3; parent Open Decision 2 — the write-path fork)
**Branch:** `pinot-on-iceberg` worktree (main stays pristine)
**Builds on:** Phase 0 (foreign Iceberg read + a writable `Arc<dyn iceberg::Catalog>` handle proven by `seed_events`), Phase 1 (`IndexCatalog`/`DataBinding` snapshot binding), Phase 2 (star-tree over Iceberg snapshots).

> **One-line goal:** when FlareDB seals a mutable segment, **also** append it as an Iceberg data file in a snapshot, stamping the Kafka offset watermark into the snapshot summary — so sealed data becomes interoperable (any Iceberg engine can read it) and the hot/cold boundary becomes catalog-driven. **Read path is unchanged in Phase 3** (hybrid query is Phase 4).

---

## 1. Scope & non-goals

**In scope (Phase 3):**
- On seal, commit an Iceberg snapshot that registers the sealed Parquet as a `DataFile` (append-only `fast_append` — proven to work at `b4c73df`).
- Stamp `flaredb.kafka.offsets` (and a schema/segment-id marker) into the snapshot summary via `FastAppendAction::set_snapshot_properties` (verified: `transaction/append.rs:78`).
- Establish the **owned-table → writable Iceberg catalog/table mapping** that does not exist today (namespace + `create_table` + a `TableIdent` for each owned table).
- Make the dual-write (local `catalog.json` + Iceberg) **crash-consistent and idempotent** (re-seal/retry never double-commits).

**Explicitly NOT in scope (later phases):**
- **Hybrid read** (mutable > watermark ∪ Iceberg ≤ watermark via one optimizer) — Phase 4. Phase 3 keeps the **current read path** (local catalog + `ParquetSegment` + `MutableSegmentsRegistry` union) exactly as-is.
- **Dropping `catalog.json`** as source of truth — Phase 5/6. Phase 3 is additive: Iceberg becomes a *parallel, interoperable* record + the watermark home; local catalog still drives reads.
- **MoR/updates/deletes** — `fast_append` is append-only (and the only snapshot producer at `b4c73df`); sealed segments are append-only by nature, so this is a fit.
- **Index commit to Iceberg/Puffin** — indexes stay local sidecars, bound via the Phase-1 `IndexCatalog`. (Phase 6.)

---

## 2. Current state (grounded — see the seal-path map)

The native seal path has **zero Iceberg involvement** today. Summary of what Phase 3 hooks into:

- **Seal trigger → write:** consume loop (`src/ingestion/task.rs:790`) → `flush_segment` (`task.rs:1106`) → `freeze_capture` (`mutable_segment.rs:1250`, captures rows **without** dropping them) → `flush_batches_with_cube` (`src/ingestion/flush.rs:86`) writes `{data_dir}/tables/{table}/{segment_id}/data.parquet` (atomic tmp+rename, `flush.rs:203`) and, if configured, uploads to S3 and sets `meta.parquet_location` (`flush.rs:415`). Segment id is **deterministic**: `"{table}__p{partition}__o{latest_offset}"` (`flush.rs:111`) — *the Kafka offset is already encoded in the id.*
- **Commit (local):** `post_flush_updates` (`task.rs:1214`) → `catalog.add_segment` + `catalog.save` (atomic `catalog.json`, `catalog.rs:861`) → update `offsets.json` (`OffsetCheckpoint`, `checkpoint.rs:27`) → `refresh_immutable_from_catalog` → **`drop_flushed`** (`mutable_segment.rs:1311`) releases the mutable rows. **Double-counting is prevented purely by this ordering** (drop-last), not by any watermark — `grep watermark` finds nothing.
- **`SegmentMetadata`** (`catalog.rs:339`) carries `id, row_count, size_bytes, created_at, parquet_location, index hashes` — **no time range, no column stats, no schema, no offset field** (offset lives in the id + `offsets.json`).
- **Read path:** one `SegmentQueryPlanner` (`query_exec.rs:1440`) unions sealed segments (from catalog, `build_cached_segments`) with mutable segments (from `MutableSegmentsRegistry`) into one `SegmentQueryExec`. No watermark filter.
- **Iceberg commit reference (works):** `seed_events` (`tests/iceberg_startree_e2e.rs:460`) — `DataFileWriter` → `writer.close() → Vec<DataFile>` → `Transaction::new(&table).fast_append().add_data_files(files).apply(tx).commit(&catalog)`.
- **THE GAP:** the writable `Arc<dyn iceberg::Catalog>` handle exists but is only ever populated for **attached foreign** catalogs (`IcebergStarTreeRegistry`), and is only used **read-only** (`load_table`+scan). **No owned table has an Iceberg `TableIdent`, namespace, or catalog handle.** Phase 3 must build that.

---

## 3. The CRUX — Open Decision 2: how the sealed Parquet becomes an Iceberg `DataFile`

The parent doc framed this as **(a) write through iceberg-rust's writer stack** vs **(b) write Parquet ourselves and construct the `DataFile` manually.** The investigation makes the tradeoff concrete:

**The stats helper is private.** `ParquetWriter::parquet_to_data_file_builder` (`writer/file_writer/parquet_writer.rs:350`) — which turns a written Parquet file's footer into a `DataFile` with record_count + file_size + per-column lower/upper bounds + null/value counts keyed by field id — is **`pub(crate)`**. So:

- **Option (b) — manual `DataFile`** pointing at our existing `data.parquet`: zero data duplication, **read path 100% untouched**, but to populate Iceberg manifest stats we'd **reimplement `parquet_to_data_file_builder`** (footer stats → Iceberg `Datum` bounds per field id). That is exactly the kind of reinvention Fight Club forbids, and it's fiddly/correctness-sensitive. The only non-reinventing variant ships a `DataFile` with **record_count + file_size but no column bounds** → correct, but Iceberg-side manifest min/max pruning is absent for our files (other engines and our own Phase-4 read scan harder).

- **Option (a) — write through `DataFileWriter`**: iceberg-rust does the stats extraction for us (it calls the private helper in `close()`), returning a ready `DataFile` with full bounds. Clean and end-state-correct. The question is **where the file lands** and **whether we write it twice**. Two sub-variants:
  - **(a1) iceberg-managed location** (`DefaultLocationGenerator::new(table.metadata())` → under the table warehouse): the canonical Iceberg layout, but it is a **second copy** unless we also stop writing our own `data.parquet` — which would change the read path *now* (Phase 4 scope creep).
  - **(a2) write through iceberg's writer to OUR location** (`DefaultLocationGenerator::with_data_location(<our segment dir / S3 prefix>)`, passing **our** `build_writer_properties` so bloom filters/encodings are preserved): **one write**, full Iceberg stats, **no duplication**, and our `ParquetSegment` read path reads the same file. The file *name* becomes iceberg's (`{prefix}-{uuid}.parquet`, not `data.parquet`), so we record the real name in `SegmentMetadata.parquet_location` (already an arbitrary URL field) and teach the local read path to resolve it.

### Recommendation: **(a2) — write the sealed Parquet through iceberg-rust's `DataFileWriter` into our own segment location.**

Rationale: it's the only option that gets **correct Iceberg stats without reimplementing `pub(crate)` internals** (rules out b-with-stats), **without duplicating data** (rules out a1), and **without changing the read path** beyond resolving a non-`data.parquet` filename (keeps Phase 3 additive). It replaces our `flush.rs` Parquet *writer* with iceberg's (same Arrow in, Parquet out), preserving our `WriterProperties` (bloom/sort/dict). 

**Risks to validate in implementation (flagged, not hand-waved):**
1. **Our read path / inline index builders must tolerate iceberg-written Parquet.** `flush.rs` builds the range index by *reading back* the just-written Parquet (`flush.rs:377`), and `ParquetSegment` reads it at query time. iceberg's `ParquetWriter` stamps field-id metadata (harmless/good) but we must confirm no encoding/schema difference breaks read-back. Contract: a seal→read round-trip test over an iceberg-written segment returns identical results to today.
2. **Bloom filters / sorted column / no-dictionary columns** must survive being passed as `WriterProperties` into iceberg's `ParquetWriterBuilder`. Confirm `build_writer_properties` output is honored (it should be — same underlying `parquet` crate).
3. If (1)/(2) reveal a blocker, **fall back to (a1) + accept duplication for Phase 3** (documented, removed in Phase 4) rather than reinventing stats. Decision point surfaced to Jason below.

---

## 4. Establishing the owned-table → Iceberg mapping (the new plumbing)

Owned tables have no Iceberg identity today. Phase 3 adds:

- **A configured owned Iceberg catalog + warehouse.** Like `ATTACH ICEBERG CATALOG` but for *writing our own* sealed data. Config surface (Open Question A): a startup config block (`[iceberg_sink]` — catalog uri/warehouse/namespace + object-store creds) and/or a DDL verb. The handle is a writable `Arc<dyn iceberg::Catalog>` obtained exactly as Phase 0 does (`RestCatalogBuilder…load`), stored in a new **`IcebergSink`** holder (sibling to `IcebergStarTreeRegistry`).
- **Lazy table creation on first seal.** On the first seal of table `T`: `namespace_exists`/`create_namespace` then `table_exists`/`create_table` (`catalog/mod.rs:61/91`) with the **base schema** (`Catalog::base_schema_for`, `catalog.rs:870`) converted to an `iceberg::spec::Schema`. Map `T` → `TableIdent{namespace, T}`. Idempotent (exists-checks).
- **Schema mapping.** Arrow base schema → iceberg schema with stable field ids. Reuse the Phase-0/2 arrow↔iceberg conversion. Schema evolution across seals is an Open Question (B) — first cut assumes a stable schema per table (fail loudly on mismatch, don't silently diverge).

---

## 5. The commit + watermark + crash-consistency

### 5.1 Where it hooks in
A new step in `post_flush_updates` (`task.rs:1214`), **after** the local `catalog.save` and `offsets.json` update, **before** `drop_flushed`. Sequence:

```
write Parquet (via iceberg DataFileWriter → our location) → DataFile        [§3 a2]
catalog.add_segment + catalog.save        (local, atomic — UNCHANGED)
offsets.json update + save                (UNCHANGED)
── NEW: iceberg_sink.commit(table, data_file, watermark) ──
    Transaction::new(&iceberg_table)
      .fast_append()
      .add_data_files([data_file])
      .set_snapshot_properties({ "flaredb.kafka.offsets": "<topic>:<part>=<offset>,…",
                                 "flaredb.segment_id": "<id>",
                                 "flaredb.schema_id": "<n>" })
      .apply(tx).commit(&iceberg_catalog)
refresh_immutable_from_catalog            (UNCHANGED)
drop_flushed                              (UNCHANGED — still drop-last)
```

The Parquet is written **once** by the iceberg writer (§3 a2); the local catalog records the same file via `parquet_location`. The DataFile committed to Iceberg points at that same object.

### 5.2 The Kafka offset watermark
Stamp `flaredb.kafka.offsets = "<topic>:<partition>=<latest_offset>"` (multi-partition: comma-joined) into the snapshot summary. This makes the hot/cold boundary **catalog-driven**: Phase 4's hybrid read will read the latest snapshot's watermark to decide "mutable serves offsets > W, Iceberg serves ≤ W." Phase 3 only *writes* it (read side is Phase 4). The offset is also still in `offsets.json` (unchanged) and the segment id — no regression if Iceberg lags.

### 5.3 Dual-write crash-consistency (the sharp edge)
Two stores now record a seal: local `catalog.json` and the Iceberg snapshot. They can diverge on crash:
- **Local saved, Iceberg commit not yet done** (crash/in-flight, or Iceberg transiently unavailable): the segment is queryable locally (current behavior preserved) but missing from Iceberg. **Resolution: make the Iceberg commit idempotent + reconcilable, NOT a hard prerequisite for seal.** The seal succeeds on local commit (today's contract); the Iceberg commit is a **best-effort step with bounded retry**, and a **reconciliation pass** (startup + periodic) re-commits any local segment whose id is absent from the Iceberg table's snapshots. Idempotency key: `flaredb.segment_id` in the snapshot summary (skip if already present) — because the segment id is deterministic (`__pP__oO`), re-committing the same seal is detectable and skipped.
- **Iceberg committed, local save failed:** local save happens first and is the seal's success gate (unchanged), so this ordering can't strand an Iceberg-only segment. (If we later flip Iceberg-first, revisit.)
- **Concurrency / OCC:** `fast_append` does optimistic concurrency on the table; coarse commit cadence + single-writer-per-table (our ingestion task) keeps conflicts rare. Retry-on-conflict (reload table, re-apply) handles the occasional race. (Multi-writer is Phase 5.)

> **Decision (flagged):** Phase 3 keeps **local-catalog-first, Iceberg-as-reconcilable-follower** — it never weakens today's seal durability/latency, and avoids coupling ingestion liveness to Iceberg availability (no-fallback rule cuts both ways: we don't *degrade*, but we also don't make Iceberg a new hard dependency for real-time ingest). Coarse cadence (§Open Q C) can batch several sealed segments per Iceberg commit to avoid snapshot explosion.

---

## 6. Tests (contract-test-first; Phase 3 IS live-testable — append works at `b4c73df`)

Unlike 2b, the commit primitive works at our pinned rev, so the headline e2e runs live (container: MinIO + iceberg-rest, the existing harness).

1. **`seal_commits_iceberg_snapshot_with_offset_watermark` (headline, container e2e):** run ingestion that seals one segment; assert (a) the owned Iceberg table has a new snapshot, (b) its manifest lists the sealed Parquet `DataFile` with the right `record_count`, (c) the snapshot summary carries `flaredb.kafka.offsets` = the sealed offset, and (d) reading the Iceberg table back (via the Phase-0 read path) returns the sealed rows. The load-bearing proof that seal → a real, interoperable Iceberg commit.
2. **`seal_iceberg_commit_is_idempotent`:** re-run the same seal (same deterministic segment id); assert no duplicate snapshot/data file (idempotency key honored).
3. **`reconciliation_recommits_locally_sealed_but_missing` :** simulate local-saved-but-Iceberg-missing (skip the commit step), run the reconciliation pass, assert the segment appears in Iceberg exactly once.
4. **`seal_read_path_unchanged` (regression, no container):** a seal→query round-trip over an iceberg-written segment returns identical results to the pre-Phase-3 path — proving §3-a2 risk (1)/(2) are clear (read path + inline indexes tolerate iceberg-written Parquet).
5. **Watermark unit test:** the `flaredb.kafka.offsets` string round-trips (format + multi-partition).

Per CLAUDE.md, the e2e asserts the *Iceberg snapshot/summary*, not just that rows are correct — committing nothing but correct local rows would fail tests 1–3.

---

## 7. Open questions (Jason's call — flag, don't silently resolve)

- **A. Config surface for the owned Iceberg sink.** Startup config block (`[iceberg_sink]`) vs a DDL verb (`SET ICEBERG SINK …`) vs reusing an `ATTACH`-style statement marked writable. Recommendation: **startup config** (sinks are operator-level, not interactive), additive to the existing config. Needs your nod on shape.
- **B. Schema evolution across seals.** First cut: stable schema per table, **fail loudly** on mismatch (no silent divergence). Full Iceberg schema-evolution (`update_schema`) is a follow-on. OK to defer?
- **C. Commit cadence / batching.** One Iceberg snapshot per sealed segment is simplest but risks snapshot explosion (the parent doc's named failure mode). Batch N sealed segments per commit (coarser, fewer snapshots) is better but adds a batching buffer. Recommendation: **start 1:1, add batching as a tuning follow-on** with a config knob — acceptable?
- **D. §3 decision confirmation: (a2) write-through-to-our-location.** If implementation reveals our read path / inline index build can't consume iceberg-written Parquet cleanly (§3 risks 1–2), fall back to **(a1) iceberg-managed location + accept transition-period duplication** (removed in Phase 4) rather than reinventing the `pub(crate)` stats extractor. Do you accept that fallback ordering?
- **E. Local-first vs Iceberg-first.** Recommendation keeps local-catalog-first (Iceberg as reconcilable follower) so ingest liveness never depends on Iceberg. Confirm you don't want Iceberg as the hard commit gate yet (that's Phase 5's stateless model).

---

## 8. Implementation steps (contract-test-first), once §7 is decided

0. **Write the headline e2e first** (`seal_commits_iceberg_snapshot_with_offset_watermark`) — fails because nothing commits to Iceberg on seal. The spec.
1. **`IcebergSink`** holder: config parse + writable catalog handle (mirror Phase 0 `attach`), lazy namespace/table creation, arrow→iceberg schema mapping, `T → TableIdent` map. Unit tests.
2. **Watermark encode/decode** (`flaredb.kafka.offsets`) + summary-property constants. Unit tests.
3. **§3-a2 write-through:** route `flush.rs`'s Parquet write through iceberg's `DataFileWriter` to our segment location with our `WriterProperties`; record the real filename in `parquet_location`. Run the **`seal_read_path_unchanged`** regression (no container) — gate on it; fall back to a1 per §7-D if it fails.
4. **Commit step in `post_flush_updates`:** `fast_append().add_data_files([df]).set_snapshot_properties(...)`, best-effort + bounded retry, idempotency-keyed on `flaredb.segment_id`. e2e tests 1–2 pass.
5. **Reconciliation pass** (startup + periodic): re-commit locally-sealed segments missing from Iceberg. e2e test 3.
6. `cargo clippy` (pedantic+nursery) clean, no `#[allow]`; `cargo fmt --check`; full suite green `-j 2`; container e2e run live by the orchestrator (one at a time per the harness rules).

---

## 9. What this unlocks (and what stays for Phase 4+)

After Phase 3: sealed data is **interoperable Iceberg** (any engine reads it) and the **offset watermark is in the catalog**. The read path is still local. **Phase 4** flips reads to hybrid (mutable > W ∪ Iceberg ≤ W via the watermark written here), at which point we can stop writing/reading our own `data.parquet` and **drop the duplication / local-catalog source-of-truth** (Phase 5/6). Phase 3 deliberately writes the watermark it does not yet read — that's the seam Phase 4 plugs into.
