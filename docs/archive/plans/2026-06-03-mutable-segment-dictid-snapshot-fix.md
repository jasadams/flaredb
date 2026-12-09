# Design: Fix high-cardinality snapshot regression in the mutable-segment dict-ID path

**Status:** Ready to implement. Author handoff — this is self-contained; you do
not need prior conversation context.

**Owner branch:** `star-tree-v4-lazy-chunked` (all the work below is **uncommitted**
in the working tree, intermixed with a *second* agent's unrelated "unified
segment indexes / bloom filter" work — see "Repo state" at the bottom before you
commit or build anything).

---

## 1. Background — what already exists (and is correct)

The mutable segment (`src/ingestion/mutable_segment.rs`) was reworked to a
**forward-index model** (Pinot's consuming-segment design):

- Each string column is stored as **one segment-level dictionary** plus a flat
  `Vec<i32>` of dict IDs — `DictColumn` / `MutableDictionary` in
  `src/ingestion/forward_index.rs`. Dict IDs are **stable across the whole
  segment** (not per-batch), which is the precondition for grouping on IDs.
- Non-string columns are unchanged (Arrow builders + frozen sub-batches).
- `SegmentBuffer::raw_batches()` reassembles internal-schema `RecordBatch`es
  (dict columns as `Dictionary<Int32,Utf8>`) by weaving the two sources via
  `assemble()`. `snapshot_projected()` / `freeze()` / `read_row()` are built on
  this and preserve their original contracts.

On top of that, **general dict-ID group-by** was implemented in
`query_async`/`aggregation_snapshot`:

- Group-by dictionary columns are emitted as **`Int32` dict keys** instead of
  cast to Utf8 → DataFusion groups on integers (its fast primitive path), and
  the group columns are mapped back to strings on output
  (`map_group_ids_to_strings`).
- Works for **all aggregates** (COUNT/SUM/MIN/MAX), **HLL**, and **equality
  predicates** on dict columns (the literal is translated to a dict ID via
  `dict_id_of`; an absent value → `-1`, matching no row).
- Range/exclusion predicate columns stay Utf8 (dict IDs aren't value-ordered).

This is correct and tested: 729 lib tests + integration (`query_path_e2e`,
`star_tree_e2e`, `upsert_e2e`) pass, plus targeted tests
`query_with_predicate_value_absent_from_dictionary_is_empty` and
`query_hll_group_by_through_dict_id_path`. **Do not redo this work — it is the
foundation. The bug is purely a performance regression in how the snapshot is
materialized.**

> NOTE: the shared lib *test* binary currently does **not compile** because the
> other agent's untracked `src/bloom_filter.rs` has a broken test. `cargo build
> --lib` (production) is clean. Verify via examples (which link the prod lib) or
> after that file is fixed/removed.

---

## 2. The problem (observed in production)

Deployed as `flaredb:1.0.42`, first prod query (the `sessions` dashboard query,
an HLL distinct-count) logged:

```
INFO mutable_segment query timing rows=152713 batches=16 \
     snapshot_us=242607  exec_us=1511  total_us=244249
```

The DataFusion exec is fast (1.5 ms on `Int32` — the dict-ID win works), but the
**snapshot is 242 ms** and dominates. Rolled back to `1.0.41-profile3`.

The regression is invisible in `examples/bench_mutable_fastpath` because that
benchmark groups on `event_hour` (24 distinct values). It only bites on
**high-cardinality** columns (`session`, `page_url`, `user_id`).

---

## 3. Root cause

`SegmentBuffer::assemble()` calls `DictColumn::dictionary_slice()` once per batch
per dict column, and `dictionary_slice` **rebuilds the full values array every
call** (`src/ingestion/forward_index.rs`):

```rust
pub(crate) fn dictionary_slice(&self, start, len) -> Result<DictionaryArray<Int32Type>> {
    let keys   = self.keys_slice(start, len);            // O(len)        — fine
    let values = Arc::new(self.dict.values_array());     // O(cardinality) — REBUILT EVERY CALL
    DictionaryArray::try_new(keys, values)
}
```

For **B** batches and a column of cardinality **C**, the values `StringArray` is
rebuilt **B × C** times. For `session` (~150K distinct × 16 batches ≈ 2.4M string
allocations) that is the 242 ms.

Two compounding wastes specific to the aggregation path
(`aggregation_snapshot` → `raw_batches()` → transform):

1. For **Int32-emitted group-by columns**, `raw_batches` builds the full
   `DictionaryArray` (values included) and the caller immediately discards the
   values, keeping only `.keys()`. The expensive values build is pure waste.
2. For **Utf8-emitted columns** (HLL metric, predicate columns), the per-batch
   values rebuild is unnecessary; a single shared values array suffices.

The **general scan path** (`snapshot_projected`, used by
`mutable_table_provider`) goes through the same `raw_batches()` and regressed
identically — so this is not aggregation-only.

---

## 4. The fix

### Level 1 — share the dictionary values across batches (fixes the regression broadly)

Build each dict column's values array **once per `raw_batches()` call** and reuse
the `Arc` for every slice. Turns `O(B × C)` into `O(C + total_rows)`.

- Add `DictColumn::dictionary_slice_with_values(start, len, values: &ArrayRef)`
  that takes a pre-built values array (keep `values_array()` public so callers
  build it once).
- In `SegmentBuffer::assemble()` / `raw_batches()`: hoist a
  `Vec<ArrayRef>` of per-dict-column values out of the batch loop; pass the
  shared `Arc` into each slice. This fixes both `aggregation_snapshot` and
  `snapshot_projected`.

### Level 2 — aggregation path doesn't build values it never uses (optimal)

`aggregation_snapshot` should **not** route through `raw_batches()`. Build the
aggregation batches directly:

- **Int32 group-by columns** → read `DictColumn::keys_slice(start, len)` directly
  as `Int32`. **No values array built during the scan.** Capture each such
  column's values **once** into the returned `values_map` for the final
  ID→string mapping on the (small) result — that one build is unavoidable and
  cheap.
- **Utf8 columns** (HLL metric, equality/range predicate cols) → build values
  once (shared `Arc`); materialize the column in a single `O(total_rows)` pass.
- **Non-dict columns** → straight from `ns_frozen` / active builders (unchanged).

Keep the bitmap-filter and projection semantics identical (filter happens on the
internal batches before emission, exactly as today).

### Hard constraint — HLL must hash string values, not dict IDs

`compute_hll_sketches_for_scan` (`src/segment_query.rs`) keys its sketches by the
group-by columns (fine to keep as `Int32` dict IDs — already supported via the
`Int32` arm in `extract_string_from_scan_column`), but it inserts the **metric**
value into the sketch via `value_at_as_string`. The metric column (e.g.
`session`) **must remain its real string value** — sketches merge across segments
by value, and per-segment dict IDs differ, so hashing dict IDs would corrupt
distinct counts across the fan-out. Therefore the HLL metric column genuinely
materializes to Utf8; the fix only ensures it does so **once** (`O(total_rows)`),
not `O(B × C)`.

---

## 5. Files to change

- `src/ingestion/forward_index.rs`
  - Add `dictionary_slice_with_values(&self, start, len, values: &ArrayRef)`.
  - Ensure `values_array()` / `keys_slice()` are reusable; no per-call dict build.
- `src/ingestion/mutable_segment.rs`
  - `assemble()` / `raw_batches()`: pre-build shared per-column values (Level 1).
  - `aggregation_snapshot()`: read `Int32` keys directly for group-by dict
    columns, build Utf8 columns once with shared values, skip full
    `DictionaryArray` construction (Level 2).
  - No change to `map_group_ids_to_strings`, predicate translation, or the HLL
    control flow in `query_async`.

No public API changes. Same data produced — correctness is unchanged.

---

## 6. Verification — and closing the gap that let this through

The miss was a benchmark/test with no high-cardinality column. The fix is **not
done** until that is a permanent guard:

1. **High-cardinality benchmark.** Extend `examples/bench_mutable_fastpath` (or a
   new example) with a ~150K-distinct `session`-like column across many batches.
   Assert `snapshot_us` scales with `total_rows`, **not** `batches × cardinality`.
   Expected: prod `sessions` snapshot drops from ~242 ms to single-digit ms.
2. **Regression unit test** in `mutable_segment.rs`: a segment with a
   high-cardinality dict column over multiple frozen batches; assert
   `aggregation_snapshot` builds each column's values **at most once** (instrument
   a build counter behind `#[cfg(test)]`, or assert timing scales with rows).
3. Full suite green (once `bloom_filter.rs` compiles): `cargo test`.
4. Re-deploy `flaredb:1.0.43`, re-run the production `sessions` query, confirm
   `snapshot_us` is single-digit ms.

---

## 7. Repo / prod state (read before committing or building)

- **Branch:** `star-tree-v4-lazy-chunked`. Everything is **uncommitted**.
- **My files** (the dict-ID work): `src/ingestion/forward_index.rs` (new),
  `src/ingestion/mutable_segment.rs`, `src/segment_query.rs`,
  `src/ingestion/mod.rs` (one `pub mod forward_index;` line), `PERFORMANCE_LOG.md`,
  `examples/bench_mutable_fastpath.rs`.
- **A second agent's files** (unrelated, mid-flight, do NOT touch/destroy):
  untracked `src/bloom_filter.rs` (+ its broken test) and changes to `src/lib.rs`,
  `src/table_provider.rs`, `src/index_cache.rs`, `src/main.rs`,
  `src/ingestion/mutable_table_provider.rs`, plus
  `docs/plans/2026-06-03-unified-segment-indexes-design.md`.
- **Build/deploy:** `Dockerfile` builds `--bin rust-olap` from the repo dir
  (`COPY . .`). To build only the dict-ID work without the other agent's WIP, use
  an isolated worktree: `git worktree add --detach /tmp/wt HEAD`, `git apply` a
  diff of the dict-ID files into it, copy `forward_index.rs`, `podman build` from
  there. Image registry: `ghcr.io/jasadams/arcstream/flaredb` (logged in as
  `jasadams`). Deployment: namespace `data-pipeline`, deployment `flaredb`,
  currently `1.0.41-profile3`. Roll with `kubectl -n data-pipeline set image
  deployment/flaredb flaredb=<tag>`.
- The `1.0.42` image (with the regression) exists in the registry; do not deploy
  it. Next good build should be `1.0.43`.
