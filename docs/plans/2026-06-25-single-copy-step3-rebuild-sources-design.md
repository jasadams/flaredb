# Single-Copy Step 3 — PK-rebuild & index-build sources off the local copy

**Date:** 2026-06-25
**Status:** **DONE + VERIFIED 2026-06-25** (range-index-from-batch landed; PK-rebuild/indexer repoint folds
into step 4 by construction — they follow `parquet_location`). Approved by Jason.
**Parent:** `2026-06-25-single-copy-sealed-storage-design.md` §7 step 3 (paths #3/#4). This grounds *how far*
step 3 goes — and the grounded finding is that step 3 is **much smaller than the parent framed**, because the
rebuild reads already follow `parquet_location`.
**Builds on:** step 1 (Iceberg copy carries our `WriterProperties`), step 2 (replica native scan = catalog
segments point `parquet_location` at Iceberg data-file URLs), 5d (`IcebergScanSegment`), 5c.2 (validity).
**Branch:** `pinot-on-iceberg` worktree (main PRISTINE).

---

## 1. The grounded finding (why step 3 nearly collapses)

The parent design framed step 3 as "repoint PK-rebuild + index-build **sources** → Iceberg." Reading the
code, those sources **already go through `parquet_location`**:

- **PK-index rebuild** (`recovery.rs`, upsert-only): for an S3-backed segment it streams the PK columns from
  the segment's `parquet_location` via `object_storage::read_record_batches(s3, url, Some(&pk_cols))`
  (`recovery.rs:595-606`). Local segments read `data.parquet` only when `parquet_location` is `None`.
- **Index (re)build** (`indexer.rs`): `load_segment_batches` reads the segment's `parquet_location` via
  `read_record_batches(config, url, None)` (`indexer.rs:398-405`); local `data.parquet` only when `None`.

This is the **same `read_record_batches` primitive** step 2's replica native scan relies on, and step 2
already proved it reads committed data from an Iceberg data-file URL. So **"repoint paths #3/#4b to Iceberg"
needs NO new code in `recovery.rs`/`indexer.rs`** — it is achieved at **step 4** by setting a sealed
segment's `parquet_location` to its Iceberg data-file URL (generalizing step 2's replica-catalog mechanism to
the writer). Their Iceberg reads are then exercised by step 4's recovery e2e (parent §9).

**The upsert positional contract** (the reason this can't simply happen now): the PK index's `doc_id` is the
row position in the **sorted seal-time Parquet**, and the validity bitmap is indexed by that same `doc_id`
(`upsert/manager.rs:324-356`). So PK-rebuild-from-Iceberg is correct only once the Iceberg copy *is* that
same sorted copy — i.e. after the **single-write flip (step 4)**, when the sink writes the one copy from the
**sorted `merged` batch** the indexes/bitmap are built against. (Flag for step 4: route the sorted `merged`
batch to the sink, not the raw frozen batches, or doc_ids won't align.)

---

## 2. The one real step-3 change: range index off the local file

The **only** seal-path read that does **not** go through `parquet_location` is the range index. flush.rs
re-reads the just-written **local** `data.parquet`:

```rust
// flush.rs:382-384
let parquet_path = segment_dir.join("data.parquet");
build_range_indexes(&parquet_path, &seg_dir, &ri_cols)  // re-reads the local file
```

This is the last thing pinning a local `data.parquet` into the seal path (alongside the FLA-108 "keep local
copy until indexes built" dance). After step 4 there is no local file to re-read.

**Fix (trivial, alignment-safe, the function already exists):** build from the in-memory `merged` batch —
`build_range_indexes_from_batches(&[merged], &seg_dir, &ri_cols)` (flush.rs:643, already used by the indexer
for S3 segments). `merged` is the **sorted** batch the other sidecars + the bitmap are built from
(flush.rs:194-198), so the range index's positions stay aligned. No new code beyond the call swap + giving
the range build a clone of `merged` (as the star-tree/inverted builds already do).

This completes path #4a: **every** sealed index sidecar is now built from the in-memory seal-time batch; the
seal path no longer re-reads its own output.

---

## 3. Scope

- **In step 3:** range index builds from the in-memory `merged` batch (path #4a complete). Plus this design
  doc recording the finding that #3/#4b need no code (they follow `parquet_location`).
- **Not in step 3 (→ step 4, by construction, no new rebuild code):** PK-rebuild + indexer-rebuild "repoint"
  = set `parquet_location` to the Iceberg URL during the single-write flip; upsert alignment via single-write;
  proven by the step-4 recovery e2e.
- **Out of scope (pre-existing, flag only):** the indexer applies **no** validity bitmap when rebuilding an
  upsert table's star-tree/inverted index (`indexer.rs`, zero bitmap refs) — a pre-existing correctness gap
  independent of the storage source. Not introduced or worsened here; noted for a separate fix.

---

## 4. Testability (contract-test-first)
- **Container-free:** a flush test with a `range_index_columns` table that asserts the produced `{col}.idx`
  range index is correct (a range predicate returns the right rows / the index file exists with expected
  contents) — proving the from-batch seal build yields a valid, correctly-ordered index. (No equivalent
  flush-level range test exists today; this adds one.)
- No container e2e needed for step 3 (the change is local to the seal path; the Iceberg-read proof for
  #3/#4b lands with step 4's recovery e2e).

## 5. No-dead-code
Additive call-swap; `build_range_indexes(parquet_path, …)` (the file-reading variant) may lose its
last non-test caller once flush switches to the from-batches variant — **verify** (the indexer uses
`build_range_indexes_from_batches`, not the file variant). If `build_range_indexes` becomes unreferenced
outside tests, **delete it** (and its tests) per the parent §10, or keep only if a real caller remains.

## 6. Decisions for Jason
1. **Step 3 = just the range-index-from-batch change** (the rest of paths #3/#4 is a consequence of step 4's
   `parquet_location` → Iceberg, no new rebuild code). Recommend **yes**.
2. Given how thin step 3 is, **do it now as a quick increment, then design step 4** (the real flip + proof)?
   Or **fold the range-index change into the step-4 design** and go straight there? Recommend **do 3 now**
   (it's isolated + alignment-safe + shrinks the seal path before the flip), then design step 4.
