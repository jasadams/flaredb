# Phase 5c sub-design: Shared owned-segment index artifacts + validity bitmaps

**Date:** 2026-06-22
**Status:** Design — pre-implementation, **awaiting Jason's review**. No code yet.
**Parent:** `2026-06-22-phase5de-multiwriter-design.md` (the multi-writer track; 5c is its strict
prerequisite). Resolves **Open Decision 6** of `2026-06-20-pinot-on-iceberg-target-architecture.md`
(in-place `valid_docs.bitmap` mutation → immutable deletion-vector blobs).
**Builds on (DONE):** Phase 1 (`IndexCatalog` seam, `src/index_catalog.rs`), Phase 2 (the shared index
store for foreign-Iceberg star-trees, `src/iceberg_startree/{registry,build}.rs`), Phase 5a
(`discover_ready_artifact` — rebuild readiness from the shared store).
**Branch:** `pinot-on-iceberg` worktree (main PRISTINE).

> **Goal.** Every artifact a writer produces for an **owned** sealed segment — the star-tree / inverted /
> range index sidecars **and** the upsert validity bitmap — is written to the **shared index store** and
> bound via the Phase-1 `IndexCatalog`, so any other node (a failover writer, a future read replica of the
> uncommitted tail) can fetch it. Local disk becomes a pure read-through cache. This is what lets the
> segment list become shared-authoritative (5d) and partitions move between writers (5e) without losing
> the indexes/bitmaps that correctness depends on.

---

## 1. Current state — grounded

**Immutable index sidecars are local-only.** `flush.rs` builds and writes, into the segment dir:
`startree.idx` (`flush.rs:283`), `inverted.idx`, and `range_{col}.idx` (`build_range_indexes`,
`flush.rs:610`). When S3 is configured, **only the Parquet is uploaded** (`flush.rs:420`,
`upload_to_object_store`); the index sidecars are **never uploaded** and the local copy is the only copy.
These artifacts are **immutable once built** — a sealed segment's star-tree/inverted/range never changes.

**The shared index store already exists — but only for foreign-Iceberg star-trees.** `IndexStore { config,
prefix }` (`registry.rs:131`), `artifact_key(prefix, catalog, namespace, table, snapshot_id)`
(`build.rs:306`) keyed per `(table, snapshot)` with a fixed `startree-v1.idx` leaf, written via
`put_object_bytes` (`build.rs:432`) and rediscovered by `discover_ready_artifact` (`registry.rs:364`) via
`get_object_bytes`. The foreign `IcebergSegmentSource` already downloads-and-caches the remote artifact to
a local dir (`iceberg_startree_cache`). **So the put/get/key/discover machinery is built; 5c generalizes
its scope from foreign-table star-trees to owned-segment artifacts of all kinds.**

**The `IndexCatalog` seam is ready for this.** `ArtifactLocation::Object(Arc<str>)` is already the
"artifact lives in the separate index store" handle — but the doc says *"Not loaded in Phase 1"*
(`index_catalog.rs:225`). `ManifestIndexCatalog::resolve` today only checks local `sidecar_path` +
`Path::exists` and always returns `ArtifactLocation::LocalFile`. `IndexVersion(u64)` is stubbed at `0` with
the explicit note *"real version issuance is revisited at Phase 5"* — **5c is that revisit** (for the
bitmap).

**The validity bitmap is the one MUTABLE artifact.** `valid_docs.bitmap` is a roaring bitmap per segment,
mutated **in place**: `register_bitmap` seeds an all-valid bitmap at flush (`task.rs:1343`); an upsert
clears the bit for a superseded row in an *older* segment; `flush_dirty_bitmaps` (`bitmap_registry.rs:87`)
re-serializes the whole bitmap atomically (tmp+rename) to the **same path**. It is last-writer-wins on local
disk and has no version.

---

## 2. The split: 5c.1 (immutable sidecars — straightforward) vs 5c.2 (validity bitmap — the hard part)

These two have **fundamentally different sharing problems** and should be designed and shipped separately:

- **5c.1 — immutable sidecars** (star-tree/inverted/range). Content-fixed once built. Sharing = "upload on
  flush, bind, fetch-on-demand." No versioning, no concurrency subtlety. **Most of the value, low risk.**
- **5c.2 — validity bitmap.** Mutable; mutated by upserts; the subject of Open Decision 6. Needs an
  immutable-versioned-blob model and forces a hard question about **cross-writer invalidation** under
  partition ownership. **This is where the design effort is.**

**Recommendation: ship 5c.1 first.** It unblocks 5d/5e for **append-only** tables (the common analytics
case) and read-of-uncommitted-tail, and validates the shared-artifact plumbing. 5c.2 then lands as a
focused follow-up gated on the co-partitioning decision (§4).

---

## 3. Phase 5c.1 — shared immutable index sidecars

### 3.1 Key scheme
Extend the artifact key to be **per-segment, per-kind** (the foreign scheme is per-`(table, snapshot)` with
a fixed leaf). The owned segment id `{table}__p{part}__o{offset}` is the natural stable identity (it is
already the Iceberg data-file name). Proposed:

```
{prefix}/owned/{catalog}/{namespace}/{table}/{segment_id}/{kind}-v1.idx
  kind ∈ { startree, inverted, range_{column} }
```

Per-segment (not per-snapshot) because owned-segment sidecars are immutable and bound to the segment, not
to a table-wide snapshot — and a segment appears in exactly one seal commit. (Contrast the foreign
star-tree, which is one artifact per table snapshot.)

### 3.2 Write path (on flush, after the local sidecar is built)
In `flush.rs`, when the shared index store is configured (the same `IndexStore` the registry already
holds), upload each freshly-built sidecar via `put_object_bytes` right after it is written locally and
**before** the local copy could be evicted. Keep the local write (it is the read-through cache). Failure
policy: **fail the flush** if the upload fails in multi-writer mode (no silent local-only degradation — a
local-only index is invisible to other writers, which is exactly the bug 5c exists to prevent). In
single-writer mode, uploading is optional (config-gated), preserving today's behavior.

### 3.3 Bind via `IndexCatalog`
Record the binding so `resolve` can return `ArtifactLocation::Object(url)` for the segment+kind. Two
realistic options (Decision C1):
- **(a) Persist bindings in the manifest** (give `ManifestIndexCatalog` a real, rebuildable record of
  "segment X kind K → object URL", reconstructable by listing the store / from the catalog), or
- **(b) Derive the URL** from `(segment_id, kind)` + the store prefix and confirm existence with a `head`
  (the foreign path already does a `get_object_bytes`-to-probe). *(b)* needs no new persisted state (stays
  true to "manifest is rebuildable, never a source of truth") — **recommend (b)**, with a `head`/exists
  probe instead of a full GET (add `object_exists` to `object_storage`).

### 3.4 Read path — the one genuinely missing piece
Today the index caches load **only** `ArtifactLocation::LocalFile` (`as_local_file`). 5c.1 must teach the
read path to load an `ArtifactLocation::Object`: **download to a local read-through cache, then load from
there** — exactly the pattern `IcebergSegmentSource` already uses for the foreign star-tree
(`iceberg_startree_cache`). Generalize that download-and-cache helper so star-tree/inverted/range owned
sidecars reuse it. The cache key is the object URL; eviction is the existing LRU. *No change to the index
binary formats — only to where the bytes are fetched from.*

### 3.5 Net effect
A failover writer that takes over a partition (5e) or a restarted writer (5b) can serve any owned
**append-only** segment's accelerated queries by fetching its indexes from the shared store — the segment is
no longer tied to the disk of the writer that sealed it.

---

## 4. Phase 5c.2 — validity bitmap as an immutable versioned blob (Open Decision 6)

### 4.1 The hard question first: who invalidates a row?
A validity bitmap changes only via **upsert**: a new row for primary key `X` supersedes the prior live row
for `X`, which is invalidated (its bit cleared) in whatever segment holds it. **Under partition ownership
(5e), this is only safe if all versions of a PK are owned by the same writer** — i.e. the Kafka topic is
**partitioned by the upsert primary key**. Then every invalidation of a segment is performed by the single
writer that owns that segment's partition; no two writers ever mutate the same segment's bitmap.

This is a standard Kafka keyed-ingestion requirement (the same property log-compaction needs), and FlareDB's
PK index (`PartitionUpsertManager`) is already per-table and rebuilt from segments — single-writer today
sees all partitions, so co-partitioning is invisible. **Multi-writer makes it load-bearing.**

> **Decision C2 (the crux of 5c.2):**
> - **(a) Require PK-co-partitioning for multi-writer upsert** (document + ideally *validate* at startup
>   that an upsert table's topic is keyed by its PK). Then bitmap mutation stays single-writer-per-segment,
>   and immutable-versioning (§4.2) is needed only for **shared visibility + crash-consistency**, not
>   concurrent-writer correctness. **RECOMMENDED** — it matches how upsert/Kafka are meant to be used and
>   keeps 5c.2 tractable.
> - **(b) Support arbitrary partitioning** → a PK can be invalidated by a different writer than the one
>   that owns the target segment → true concurrent **deletion-vector merge** across writers, arbitrated by
>   OCC on the bitmap binding. Materially harder (conflict resolution on every invalidation). **Defer
>   unless we must.**
>
> Recommend (a). Flag clearly: it constrains how a multi-writer upsert deployment must produce to Kafka.

### 4.2 The immutable-versioned-blob model (assuming C2(a))
Replace in-place mutation with copy-on-write, Iceberg-deletion-vector-style:

- A segment's validity is a **versioned, immutable blob** in the shared store, keyed
  `…/owned/{…}/{segment_id}/validity-v{N}.bitmap`, with `IndexVersion(N)` finally non-stub.
- An invalidation produces **version N+1** = (version N) AND-NOT (newly-dead doc-ids), written to a new
  key. The old version is never mutated.
- The **binding** (which version is current for a segment) is the authoritative pointer. It must update
  **atomically with the data it reflects.** Since the owning writer also commits to Iceberg (5d), bind the
  current validity version into the **Iceberg snapshot summary** (a `flaredb.validity.{segment_id}=vN`
  property) or the segment's index manifest — so the validity version moves with the same OCC commit that
  advances the table, and a reader/replica resolves the correct version for the snapshot it reads. (This is
  precisely the Iceberg DV-bound-to-sequence-number model the target architecture points at.)
- **Garbage collection:** superseded bitmap versions are removed by the same maintenance owner that handles
  retention/compaction (single-writer until the delete-commit API lands — track with D2 of the parent
  design). Safe to defer; stale versions are just unreferenced blobs.

### 4.3 Cadence / write-amplification concern
Per-row-invalidation → per-version-blob would be pathological (a new full-bitmap blob per upserted row).
Mitigation (Decision C3): **batch validity versioning at the same cadence as flush / a debounce window**
(the current `flush_dirty_bitmaps` already batches dirty bitmaps), emitting one new version per segment per
flush interval rather than per invalidation. The in-memory registry stays the hot path; the shared
versioned blob is the durable, shared checkpoint. Confirm the cadence with Jason.

### 4.4 Read path
A reader resolves a segment's current validity version from the binding (snapshot property), downloads that
versioned blob (read-through cache, same as 5c.1), and applies it exactly as `valid_docs.bitmap` is applied
today. Append-only tables have no bitmap → unaffected.

---

## 5. The shared cache-load change (needed by both 5c.1 and 5c.2)
Both halves require the index/bitmap read path to load from `ArtifactLocation::Object`. This is the single
new cross-cutting capability: a **download-and-cache** step (reuse/generalize the foreign-star-tree
`iceberg_startree_cache` pattern) sitting between `IndexCatalog::resolve` returning an `Object` location and
the existing `CacheableIndex::load_from_path`. Implement once; both halves consume it. No index byte-format
changes.

---

## 6. Decisions requested from Jason

| # | Decision | Recommendation |
|---|---|---|
| C1 | Bind owned sidecars via a persisted manifest record vs derive-URL-from-`(segment_id,kind)`+`head` probe | **Derive + head probe** (no new persisted source of truth; add `object_exists`) |
| **C2** | **Multi-writer upsert: require PK-co-partitioning (a) vs support arbitrary partitioning with concurrent DV merge (b)** | **(a) require + validate co-partitioning** — defer (b) |
| C3 | Validity-version cadence: per-flush/debounced batch vs per-invalidation | **Per-flush/debounced batch** |
| Seq | Ship **5c.1 (immutable sidecars) first**, then 5c.2 (bitmap) | Yes — 5c.1 unblocks 5d/5e for append-only |
| Fail | Upload failure in multi-writer mode = fail the flush (no local-only silent degradation) | Yes (fail loud) |

---

## 7. Testability plan (contract-test-first)

- **5c.1 (container-free, `memory://` store).** Build an owned-segment star-tree/inverted/range, upload to
  an in-memory shared store; then a **fresh** engine (no local sidecars, empty temp dir) resolves the
  binding to `ArtifactLocation::Object`, downloads, and **serves via the index path** — assert
  `QUERY_STATS.path`/`assert_uses_index`, not just correct results (the project's first-class rule). A
  parallel negative: with the sidecar absent from the store, the query falls back to scan (no false Ready).
- **5c.2 (container-free).** Seed an all-valid bitmap (v1) in the shared store; invalidate a doc-id →
  assert v2 is a new immutable blob = v1 AND-NOT the dead row, v1 untouched, and the binding advances to v2;
  a fresh reader resolving v2 drops the dead row while one pinned to v1 still sees it (version isolation).
- **Live e2e (rides on the 5d/5e harness).** Writer A seals + indexes + invalidates; writer B (fresh temp
  dir, no local sidecars/bitmaps) serves A's segment — accelerated and with the correct validity — purely
  from the shared store. **I (not a subagent) run the container e2e.**

---

## 8. Sequencing & what this unblocks
```
5c.1 immutable sidecars → shared store (+ Object cache-load)   ← do first
   └─ unblocks 5d/5e for APPEND-ONLY tables
5c.2 validity bitmap → immutable versioned blobs (needs C2)    ← focused follow-up
   └─ unblocks 5d/5e for UPSERT tables; resolves Open Decision 6
        └─ then 5d (Iceberg-authoritative + OCC), 5e (subscribe), 4b
```

**Non-goals (5c):** the index-spec migration (Phase 6 — 5c uses our blob formats in the shared store, bound
via `IndexCatalog`); concurrent cross-writer DV merge (C2(b), deferred); bitmap-version GC as an Iceberg
delete-commit (dep-blocked, folds into the maintenance-owner story). **The win at the end of 5c:** a sealed
owned segment's *indexes and validity* live in the shared store, bound to the snapshot — so any node can
serve it, and the segment is no longer welded to the disk of the writer that produced it.
