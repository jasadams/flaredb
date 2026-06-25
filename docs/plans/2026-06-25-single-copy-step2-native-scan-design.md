# Single-Copy Step 2 — `SELECT *` (native scan) of sealed data from Iceberg

**Date:** 2026-06-25
**Status:** **DONE + VERIFIED LIVE 2026-06-25** (append-only + replica-only + data-file-URL mechanism;
upsert validity + writer-node repoint fold into step 4).

> **Implementation note — double-count caught + fixed.** First cut set the replica catalog segment id to the
> data-file basename. That regressed the *aggregation* path: `local_tail_segments` excludes by
> `committed.contains(&seg.id)`, so a non-committed-looking id made the aggregation path serve the segment as
> a "local tail" **in addition to** the star-tree → doubled `GROUP BY` sums (caught by the existing
> `read_replica_serves_committed_from_iceberg` e2e). Fix: `committed_data_files` derives the **authoritative**
> segment id from the snapshot summaries (the data file is named `{segment_id}-{count}.parquet`; ids contain
> no `-`, so the prefix match is unambiguous) and the replica registers each native-scan segment under that
> id — so the aggregation path's `local_tail` correctly excludes it (committed) while the native path scans
> it. Both replica e2e pass live.
**Parent:** `2026-06-25-single-copy-sealed-storage-design.md` §7 step 2 (APPROVED). This refines *how* and
*how far* step 2 goes, based on two grounded findings in the read path.
**Builds on:** step 1 (committed Iceberg copy now carries bloom + encodings), 5a (read replica), 5d
(`IcebergScanSegment` aggregation cold scan), 5c.2 (shared validity).
**Branch:** `pinot-on-iceberg` worktree (main PRISTINE).

---

## 1. Goal

A node with **no local copy of sealed data** (the stateless read replica) must answer non-aggregation
queries (`SELECT *`, detail/projection/filter without aggregation) over committed data by reading from
Iceberg. Today the replica answers *aggregation* from Iceberg (5a star-tree / 5d cold scan) but a
`SELECT *` on a replica returns **zero rows** — `hydrate_replica_catalog` creates the table with **empty
segments** (`iceberg_sink.rs:534`), and the native-scan `TableProvider` (`OlapSchema::table` →
`SegmentTable`) has nothing to scan.

---

## 2. Two grounded findings that shape the design

**F1 — the native-scan path bypasses the `Segment` trait; it reads Parquet *files* directly.**
`OlapSchema::table()` (`schema_provider.rs:189`) builds one `ParquetSegment` per catalog segment from its
`parquet_location`, wraps them in a `SegmentTable`, and `SegmentTable::scan()` (`table_provider.rs`) emits a
DataFusion `ParquetSource`/`DataSourceExec` over the file URLs (local path or `s3://`). It never calls
`Segment::query`. So the 5d `IcebergScanSegment` (a `Segment` that materializes `to_arrow` into a `MemTable`)
**cannot** plug into the native path, and we should *not* want it to — materializing the whole committed set
into memory for a `SELECT *` is a scale anti-pattern (the aggregation path gets away with it because the
aggregate collapses the rows).

**F2 — the native path does not apply the upsert validity bitmap to a bare `SELECT *` today.**
Validity is applied on the *aggregation* path (a `ParquetAccessPlan` pushed into the reader,
`parquet_segment.rs:582-672`). On the native path, the validity bitmap is only AND-ed in when there is an
**equality predicate** (`build_filter` is called only if predicates are non-empty,
`table_provider.rs:166`; validity appended only past the no-filter early-return,
`parquet_segment.rs:1262-1277`). So **a bare `SELECT *` on an upsert table already returns dead rows on the
local path** — pre-existing behavior, independent of Iceberg. A `SELECT * WHERE k=…` *does* exclude dead
rows on the local path.

---

## 3. The mechanism (recommended): point sealed segments at Iceberg data-file URLs

**An Iceberg committed data file is just a Parquet file at an `s3://` URL — the exact thing the native-scan
stack already reads.** The sink writes one data file per sealed segment (the file name is prefixed with the
deterministic segment id), with full field-ids + (as of step 1) our bloom filters + encodings.

So step 2 needs **no new `TableProvider` and no change to `schema_provider.rs` / `table_provider.rs`**.
It only needs the replica's catalog segments to carry `parquet_location = <Iceberg data-file URL>` instead
of being empty:

1. **New sink read API** — `committed_data_files(table) -> Vec<CommittedDataFile>` where
   `CommittedDataFile { url: String, record_count: u64, size_bytes: u64 }`. Implementation: load the table,
   `scan().snapshot_id(current).build()?.plan_files()`, map each `FileScanTask` →
   `(data_file_path(), record_count, length)` (the same `plan_files` API the step-1 contract test uses).
2. **`hydrate_replica_catalog`** — after `create_table`, for each committed data file add a catalog segment
   with `parquet_location = Some(url)`, `row_count`, `size_bytes`. (Segment id can be the data-file stem or
   a synthetic `{table}__iceberg__{n}`; step 2 is append-only so the id is **not** used for a validity
   lookup — see §4.)
3. **Nothing else.** `OlapSchema::table()` already (a) builds `ParquetSegment`s from
   `seg.parquet_location`, (b) attaches the replica's `object_store_config` when `parquet_location.is_some()`
   (`schema_provider.rs:209-211`), and (c) `build_engine` already wires that config + registers the S3 store
   (`read_replica.rs:143,201`). The step-1 bloom filters in the Iceberg copy are used by the existing
   predicate-pushdown path for free.

**Catalog API check (flag):** need a way to insert a sealed segment with a given `parquet_location` into a
`Catalog` (an `add_segment`/`register_sealed_segment`). If none exists, add a minimal one used only by
hydration. *Verify before coding.*

**Why this over the two options we discussed at approval:**
- vs **`IcebergScanSegment`-backed provider** (the approved phrasing): that path materializes the whole
  committed set into a `MemTable` — fine for aggregation, wrong for `SELECT *` at scale (F1). The data-file-URL
  approach **streams** with projection/predicate/limit pushdown.
- vs **iceberg-rust's `IcebergTableProvider`** (the foreign-read provider): a parallel scan stack that would
  ignore our bloom filters (step 1) and could not apply our validity bitmap. The data-file-URL approach reuses
  our `ParquetSegment` stack, so when upsert validity lands (§4) it uses the **same** positional
  `ParquetAccessPlan` mechanism the aggregation path already uses — per data file = per segment.
This is a *refinement* of the approved "thin provider" decision — same intent (reuse our stack, keep validity
applicable), better mechanism. **Confirm.**

---

## 4. Scope deviation to flag (the important one): append-only now, upsert validity at step 4

The parent design listed step 2 as "incl. validity-bitmap application … resolves the upsert-cold-scan gap in
one place." Grounding it surfaced a sequencing constraint:

**The validity bitmap is positional within the segment's Parquet, and before the single-write flip (step 4)
the local copy and the Iceberg copy are two separate writes** (the a1 duplication). flush.rs sorts the merged
batch before writing the local copy; the sink writes from the frozen batches. So the bitmap's row positions
are **not guaranteed to align with the Iceberg copy's row order** until there is exactly one copy, written
from the same batches the bitmap is built against. Applying the local bitmap to the Iceberg copy now would
risk filtering the **wrong rows** for upsert.

**Recommendation:** step 2 serves **append-only** sealed data from Iceberg on the native scan path (mirroring
the aggregation path's existing append-only gate, `query_exec.rs:1274-1276` — upsert tables fall back to
all-local there too). **Upsert native-scan validity lands with the step-4 single-write flip**, where one copy
+ a bitmap built from the same batches makes positional application correct by construction (and the same
`ParquetAccessPlan` mechanism drops in, because §3 keeps us on the `ParquetSegment` stack). This also matches
F2: we are not regressing upsert `SELECT *` (it already returns dead rows locally), and the predicated
upsert `SELECT *` case (which *does* filter locally) only exists on the **writer** node, whose native scan
still reads the **local** copy until step 4 — so step 2 (replica-only) cannot regress it. **Confirm the
append-only scope for step 2.**

**Writer-node native scan stays local in step 2.** The writer still has the local `tables/…` copy, so its
`SELECT *` already works; repointing it to Iceberg is coupled to deleting that copy (step 4 / local-as-cache).
Step 2 is therefore **replica-only** — which is exactly the parent design's step-2 e2e target ("a node with
no local copy").

---

## 5. Testability (contract-test-first; I run container e2e live, not subagents)

- **Container e2e (primary):** writer seals N append-only segments → commits to Iceberg; a fresh replica
  (`read_replica::build_engine`, no local `tables/…`, no `catalog.json` sealed entries) answers:
  (a) `SELECT count(*)`-free `SELECT *` returns exactly the committed rows (matches the writer);
  (b) `SELECT … WHERE k = v` returns the right subset **and** uses the step-1 bloom (assert via the existing
  query-path harness / pruning stats so the test fails if it degrades to a full scan);
  (c) a projection (`SELECT a, b`) returns only those columns (projection pushdown intact).
  Built on the existing `tests/iceberg_read_replica_e2e.rs` harness. Run live by me.
- **Container-free:** unit-test `committed_data_files` over a `MemoryCatalog` + tempdir (commit 2 segments,
  assert 2 URLs + record counts), reusing the step-1 harness; and a hydration test asserting the replica
  catalog gains one `parquet_location`-bearing segment per committed data file.

## 6. No-dead-code

Step 2 is **purely additive** (a new sink read method + hydration enrichment). It deletes nothing, so the
parent design's §10 no-dead-code sweep does not apply here; the deletions happen at step 4 (the flip).

## 7. Decisions for Jason
1. **Append-only scope for step 2** (upsert native-scan validity → step 4). Recommend **yes**.
2. **Mechanism = sealed segments point at Iceberg data-file URLs** through the existing native-scan stack
   (not a new provider, not `MemTable` materialization). Recommend **yes**.
3. **Replica-only for step 2** (writer native-scan repoint rides step 4). Recommend **yes**.
