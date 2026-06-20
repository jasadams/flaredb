# Phase 1: `IndexCatalog` Trait + Snapshot-Bound Index Overlay

**Date:** 2026-06-20
**Status:** Design (pre-implementation, awaiting review)
**Parent:** `2026-06-20-pinot-on-iceberg-target-architecture.md` (Phase 1 of the migration phasing)
**Builds on:** `2026-06-03-unified-segment-indexes-design.md` (the `SegmentIndexes` handle this refactor moves behind a trait)
**Related:** FLA-119 (prune-probe column-membership gating — the load-bearing behavior we must not regress); FLA-55 (LRU cache); FLA-67 (indexes-in-Parquet, the other consumer of this abstraction)

> **Scope guard.** This is the **binding** phase, not the **bytes** phase. We are NOT changing any
> index file format, NOT adding an Iceberg dependency, NOT moving artifacts to a separate store. We
> introduce one trait and one binding-key type, route the existing star-tree/inverted/range/bloom
> lookups through them, and back them with a manifest we own. The artifact format
> (`startree.idx`, `inverted.idx`, `range_{col}.idx`, bloom-in-Parquet) stays byte-identical.
> Per the parent doc: *migration-readiness is about the binding, not the bytes — indexes are
> rebuildable.* Phase 6 swaps the backing store behind the trait; if we get the trait and the
> binding key right now, Phase 6 is a new `impl`, not a rewrite.

## Problem

Today the optimizer/prune path resolves an index by **joining a local `PathBuf` with a hardcoded
filename and calling a per-type LRU cache**:

- `src/segment_indexes.rs:404` `star_tree()` → `segment_dir.join("startree.idx")` →
  `star_tree_cache.get_or_load(&idx_path)`
- `:429` `inverted()` → `segment_dir.join("inverted.idx")` → `inverted_cache.get_or_load(...)`
- `:457` `bloom()` → `segment_dir.join("data.parquet")` → `bloom_cache.get_or_load(...)`
- `:483` `range(col)` → `segment_dir.join(format!("range_{column}.idx"))` → `range_cache.get_or_load(...)`

The cache key (`src/index_cache.rs:101`, `entries: HashMap<PathBuf, …>`) **is the local file path**.
Index identity, index discovery, and index storage location are all the same thing: "a file next to
`data.parquet` in a ULID/offset-named local dir." There is no concept of *"which immutable data does
this index cover"* — it is implicit in the directory.

The target architecture (parent doc, "Index overlay — migration-ready, two layers") requires the
optimizer to ask a different question:

> *"Is there a valid index of type T for this data, covering columns C, and where is its artifact?"*

…where "this data" is eventually an **Iceberg snapshot-id + immutable data-file path**, the artifact
lives in a **separate FlareDB-controlled index store**, and the answer may come from **our manifest
(now) or Iceberg's secondary-index catalog (Phase 6)** — without the optimizer knowing which.

The gap is structural, not cosmetic:
1. **No binding key.** Identity is a local path, not "(snapshot, data-file, type, columns)".
2. **No catalog seam.** Discovery is a `Path::exists()` + filename convention, not a trait call.
3. **Storage == identity == discovery.** All three collapse into "the segment dir," so none can move
   independently. Phase 6 (Iceberg index catalog), Phase 5 (separate index store), and Phase 2
   (indexing foreign data we can't write next to) each independently break this collapse.

If we let Phase 0 (read foreign Iceberg) ship and then bolt indexes onto it with the current
path-keyed model, we re-derive the hand-rolled hole the parent doc warns against.

## What must NOT change (load-bearing behavior — verified against current code)

This is a hot query path. The refactor is a **pure indirection insertion**; every one of these
behaviors must be byte-for-byte preserved and is covered by an existing test that must keep passing:

1. **FLA-119 column-membership gating.** `should_probe_inverted` / `should_probe_bloom`
   (`segment_indexes.rs:366-393`) gate the multi-MB index load on whether any predicate column is
   covered. `can_prune` (`parquet_segment.rs:1339`) and `build_filter` (`:1249`) both depend on this.
   The `None` ⇒ always-probe (pre-FLA-119) fallback semantics must survive intact. (Tests:
   `should_probe_*` suite in `segment_indexes.rs:1110-1158`; the `inverted_cache` miss-count
   assertions in `tests/query_path_e2e.rs`.)
2. **LRU caching + lazy load.** Indexes load on first access through `IndexLruCache::get_or_load`
   (`index_cache.rs:152`), are shared across segments, evict under a byte budget, and dedup
   concurrent loads. Construction must NOT eagerly load (test:
   `index_cache.rs::startup_does_not_load_indexes`). `miss_count` (`:281`) is the test instrument for
   "did this query touch this index" — it must keep counting the same events.
3. **FLA-119 Fix C — star-tree-servable suppression.** `can_prune` skips the bloom/inverted
   prune-probe entirely when `can_use_star_tree(request)` is true (`parquet_segment.rs:1373-1414`).
   This is a correctness-neutral cost optimization and must be preserved exactly (it is NOT moved
   into the catalog — see "Layering" below).
4. **Stats pruning ordering.** `stats_prove_no_match` runs first and unconditionally in both
   `can_prune` and `build_filter` (`:1253`, `:1344`). Column min/max stats are NOT an "index" in the
   overlay sense — they live in the Parquet footer and stay on `SegmentIndexes`. The trait covers
   star-tree/inverted/range/bloom only.
5. **Missing-file ⇒ `Ok(None)`.** Every accessor returns `Ok(None)` when the cache is absent OR the
   artifact does not exist (`segment_indexes.rs:404-499`). No error logging for "segment simply has
   no index of this type." Scan fallback is the correct, non-degraded behavior here.
6. **S3/local transparency.** `parquet_location: Option<String>` (`parquet_segment.rs:89`,
   `catalog.rs:383`) already distinguishes remote vs local data files. The binding key must carry this
   distinction so the overlay works for both today's local sidecars and tomorrow's remote artifacts.

## Design

### Layering (where the seam goes)

```
  optimizer / prune path  (parquet_segment.rs: can_prune, build_filter)
        │   "give me the star-tree / inverted / range artifact for THIS segment+columns"
        ▼
  SegmentIndexes  (unchanged public accessors: star_tree(), inverted(), bloom(), range(col),
        │          should_probe_inverted(), should_probe_bloom())   ← FLA-119 gating stays HERE
        ▼
  IndexCatalog trait   ← NEW SEAM. resolve(binding_key, type, columns) -> Option<IndexArtifact>
        │
        ├─ ManifestIndexCatalog   (Phase 1 — backed by our own manifest + the local sidecar files)
        └─ IcebergIndexCatalog    (Phase 6 — backed by Iceberg's secondary-index catalog)  [future]
        ▼
  IndexLruCache<T>   (unchanged — still serves Arc<T>, still byte-budgeted, still keyed by a
                      stable artifact handle; see "Cache key" below)
```

The seam is deliberately placed **below `SegmentIndexes` and above `IndexLruCache`**:

- **FLA-119 gating (`should_probe_*`) and Fix C (star-tree-servable suppression) stay above the
  trait**, on `SegmentIndexes` / `ParquetSegment`. They are *query-planning policy* ("is it worth
  asking?"), not *index discovery* ("does it exist and where?"). Putting them below the trait would
  force every `IndexCatalog` impl to re-implement the gate — exactly the duplication we are removing.
- **The LRU cache stays below the trait.** The catalog answers *"here is the artifact handle"*; the
  cache turns a handle into a resident `Arc<T>`. Keeping the cache below the seam means the existing
  lazy-load / eviction / dedup / `miss_count` machinery is reused verbatim by every backing store.

### 1. The binding key

This is the **critical migration-readiness decision**. Today's identity is `(segment_dir, filename)`.
Tomorrow's is `(snapshot_id, data_file_path)`. We need ONE type that expresses both so Phase 6 is a
backing-store swap, not a redesign. We mirror Iceberg's vocabulary (`snapshot-id`, `data-file`) so the
eventual adapter is mechanical.

```rust
// src/index_catalog.rs  (new)

/// Identifies the immutable data a set of indexes is bound to.
///
/// An index is *structurally* never stale because it is bound to immutable data:
/// today a sealed local segment, tomorrow an Iceberg snapshot's data file. A new
/// snapshot with a new data-file path is simply unindexed work to do lazily — never
/// a "rebuild because the bytes under me changed" event.
///
/// Mirrors Iceberg field names (`snapshot_id`, `data_file_path`) so the Phase-6
/// `IcebergIndexCatalog` adapter is near-mechanical.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DataBinding {
    /// The table this data belongs to (FlareDB table name now; Iceberg
    /// `namespace.table` later — opaque to the catalog seam).
    pub table: Arc<str>,

    /// The immutable data file the indexes cover.
    ///
    /// - **Phase 1 (local/owned):** the canonical `data.parquet` path —
    ///   `DataFileRef::Local { segment_dir }` (carries the ULID/offset segment id
    ///   implicitly, exactly as today).
    /// - **Phase 1 (owned-but-remote, already exists):** `DataFileRef::Object { url }`
    ///   from `SegmentMetadata.parquet_location` (`catalog.rs:383`).
    /// - **Phase 6 (foreign Iceberg):** `DataFileRef::Object { url }` = the snapshot's
    ///   data-file path, with `snapshot` set.
    pub data_file: DataFileRef,

    /// Iceberg snapshot id, when the data came from an Iceberg snapshot.
    ///
    /// `None` for today's native sealed segments (they are not yet Iceberg
    /// snapshots — that is Phase 3). The catalog treats `None` as "owned native
    /// segment, identity is the data_file path." When Phase 3 lands, sealed
    /// segments carry a snapshot id and this becomes `Some`.
    pub snapshot: Option<SnapshotId>,
}

/// Locates the immutable data file. Unifies today's local-dir model and the
/// remote/object-store model that already exists for S3 segments.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DataFileRef {
    /// Local segment directory containing `data.parquet` (+ today's sidecars).
    Local { segment_dir: PathBuf },
    /// Object-store URL (`s3://…`) — already used by `parquet_location`.
    Object { url: Arc<str> },
}

/// Iceberg snapshot id (i64 to match Iceberg). Newtype so it can't be confused
/// with a row count or offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SnapshotId(pub i64);
```

**Why this shape (decisions baked in, flagged for review in Open Questions):**

- `DataFileRef` reuses the *exact* local-vs-remote split that `ParquetSegment.parquet_location`
  (`parquet_segment.rs:89`) already encodes — so wiring it is mechanical, and the S3 path that exists
  today (FLA-108) is covered from day one, not bolted on later.
- `snapshot: Option<SnapshotId>` makes the Phase-3/Phase-6 transition **additive**: native segments
  pass `None` now; when seal-to-Iceberg lands they pass `Some`, and no signature changes.
- The key is `Hash + Eq` so it can be the catalog's lookup key AND feed a stable cache key (below).

### 2. The `IndexCatalog` trait

```rust
// src/index_catalog.rs  (new)

/// The kinds of index the overlay tracks. Stats (Parquet footer min/max) are
/// deliberately NOT here — they are not an overlay artifact (see "What must NOT
/// change", point 4). Bloom is included for uniformity even though its bytes live
/// inside the Parquet file today (the artifact handle just points at data.parquet).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IndexKind {
    StarTree,
    Inverted,
    Range,
    Bloom,
}

/// Build/validity lifecycle of a bound index. Mirrors the Iceberg secondary-index
/// POC's notion of an index version having a state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexStatus {
    /// Built and bound to the data — usable now.
    Ready,
    /// Known to be wanted (config says so) but not yet built for this binding.
    /// The query path treats this exactly like "absent": scan fallback. Surfaced
    /// so the background indexer can find work without re-deriving it.
    Pending,
}

/// A resolved, usable index artifact. Carries everything the cache needs to load
/// the bytes, with NO knowledge of how the catalog found it. The artifact format
/// is unchanged from today (custom binary sidecars / bloom-in-Parquet).
#[derive(Debug, Clone)]
pub struct IndexArtifact {
    pub kind: IndexKind,
    /// The columns this artifact covers. For star-tree this is the split-dimension
    /// + metric set; for inverted/range/bloom it is the indexed column(s). Lets the
    /// optimizer answer "covering columns C" without loading the bytes — this is the
    /// catalog-side source of the FLA-119 covered-column sets (today sourced from
    /// `TableMetadata.inverted_index_columns()` etc.).
    pub columns: Arc<[String]>,
    /// Where the bytes live. A *stable handle*, not necessarily a local path — for
    /// Phase 6 this is an object-store URL into the separate index store.
    pub location: ArtifactLocation,
    pub status: IndexStatus,
    /// Mirrors Iceberg `IndexVersion`. Today: a monotonically-issued version per
    /// (binding, kind) so a rebuilt index supersedes the old one and the cache can
    /// be invalidated by version, not by guessing the path changed.
    pub version: IndexVersion,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ArtifactLocation {
    /// Local sidecar file (today's model). The cache loads it via the existing
    /// `CacheableIndex::load_from_path`.
    LocalFile(PathBuf),
    /// Object-store artifact (Phase 5+ separate index store). Not loaded in Phase 1
    /// beyond the already-existing S3 data-file path; included so the type is
    /// migration-stable.
    Object(Arc<str>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct IndexVersion(pub u64);

/// The one question the optimizer asks. Implementations: `ManifestIndexCatalog`
/// (Phase 1), `IcebergIndexCatalog` (Phase 6). The optimizer NEVER downcasts or
/// branches on which impl it has — swapping the impl IS the migration.
pub trait IndexCatalog: Send + Sync + std::fmt::Debug {
    /// Resolve the artifact for an index of `kind` bound to `binding`.
    ///
    /// Returns `Ok(None)` when no such index is tracked OR it is `Pending`
    /// (not yet built) — both mean "scan fallback," matching today's
    /// missing-file ⇒ `Ok(None)` semantics (point 5).
    fn resolve(&self, binding: &DataBinding, kind: IndexKind) -> Result<Option<IndexArtifact>>;

    /// The covered-column set for `kind` at `binding`, WITHOUT resolving/loading
    /// the artifact. This is the catalog-backed source for the FLA-119 gate
    /// (`should_probe_*`). `None` ⇒ unknown ⇒ caller preserves pre-FLA-119
    /// always-probe behavior. Cheap: answered from the manifest, never the bytes.
    fn covered_columns(&self, binding: &DataBinding, kind: IndexKind)
        -> Option<Arc<[String]>>;
}
```

Note `covered_columns` is the trait-level home for FLA-119's column sets. Today those sets are passed
down from `TableMetadata` via `with_index_columns` (`query_exec.rs:1341`, `schema_provider.rs:214`);
Phase 1 keeps that wiring working (the manifest is *derived from* the same `TableMetadata`), but the
seam now exists so Phase 6 can answer it from Iceberg's index metadata instead. **The `should_probe_*`
methods on `SegmentIndexes` stay as-is** — they keep consuming an `Option<Arc<[String]>>`; we just
change *where that slice comes from* (catalog `covered_columns` instead of a constructor arg) in a
later, optional step. Phase 1 can ship with the existing `with_index_columns` wiring untouched and
only the artifact-resolution path moved behind the trait, to keep the diff minimal and the FLA-119
tests obviously unchanged. (See Refactor Step 4.)

### 3. The overlay / manifest (`ManifestIndexCatalog`, Phase 1)

Backs `IndexCatalog` with FlareDB's own state. **Rebuildable from ground truth — never a source of
truth**, mirroring the PK-index philosophy (memory: "PK index intentionally rebuilt from ground truth
on restart, never snapshotted"). The "ground truth" is exactly what the code reads today:

- the **catalog** (`SegmentMetadata` + `TableMetadata`) for which segments/columns *should* have
  which indexes (`index_config_hash`, `inverted_index_hash`, `bloom_filter_hash`, `range_index_hash`
  at `catalog.rs:350-376` already record per-segment index build state), and
- the **filesystem** for which sidecar files actually exist (`Path::exists()` — exactly the check the
  accessors do now at `segment_indexes.rs:413/438/464/490`).

So in Phase 1 the manifest is a **thin index over data we already have**, not a new persisted file we
must keep consistent through crashes:

```rust
// src/index_catalog.rs

#[derive(Debug)]
pub struct ManifestIndexCatalog {
    /// (binding, kind) -> artifact. Rebuilt at startup / on catalog change from
    /// SegmentMetadata + on-disk sidecar existence. NOT persisted in Phase 1.
    entries: RwLock<HashMap<(DataBinding, IndexKind), IndexArtifact>>,
}

impl ManifestIndexCatalog {
    /// Build the overlay from catalog metadata + on-disk reality for one table.
    /// Pure function of (TableMetadata, data_dir) — re-runnable any time, which is
    /// what makes "rebuildable, never a source of truth" hold.
    pub fn from_table(table: &TableMetadata, data_dir: &Path) -> Self { /* … */ }
}
```

**Phase 1 deliberately does NOT serialize the manifest.** Serialization is an Open Question (#3):
adding a persisted `index_manifest.json` invites the exact consistency-vs-ground-truth hazard the PK
index post-mortem warned about. Since the manifest is a cheap pure function of catalog + filesystem,
Phase 1 rebuilds it in memory. (Phase 5/6, where artifacts live in a remote store and `Path::exists`
no longer works, is where a persisted manifest earns its keep — flagged, not resolved here.)

### Cache key — the one real subtlety

Today `IndexLruCache` keys on the **absolute index file path** (`index_cache.rs:101`). That works only
because path == identity. Once the catalog owns identity, the cache key must come from the
**artifact handle**, not a raw path the accessor reconstructs:

- **Phase 1:** `ArtifactLocation::LocalFile(path)` ⇒ cache key is that path. **Byte-identical to
  today** — the existing `get_or_load(&path)` calls and `miss_count` semantics are unchanged. This is
  what keeps the refactor a pure indirection.
- **Phase 5/6:** `ArtifactLocation::Object(url)` ⇒ cache key is `(url, version)`. The `IndexVersion`
  in the key is what lets a rebuilt index supersede a cached one without the "did the path change?"
  guessing the current `invalidate(path)` (`index_cache.rs:253`) relies on.

We do **not** need to change `IndexLruCache`'s key *type* in Phase 1 (it stays `PathBuf`-keyed,
because every Phase-1 artifact is `LocalFile`). We only change *who computes the key* — the catalog,
via the artifact handle, instead of `SegmentIndexes` joining a hardcoded filename. Generalizing the
cache key to a `CacheKey` enum is a Phase-5 change, called out so we don't accidentally lock
`PathBuf` into the trait surface. **The trait returns `ArtifactLocation` (not `PathBuf`) precisely to
avoid that lock-in.**

## Refactor plan (preserve ALL behavior; pure indirection)

Each step is independently testable and leaves the suite green. No behavior changes until the very
end, and even then results/plans are byte-identical.

### Step 1 — Introduce the types, no wiring (`src/index_catalog.rs`, new)

Add `DataBinding`, `DataFileRef`, `SnapshotId`, `IndexKind`, `IndexStatus`, `IndexArtifact`,
`ArtifactLocation`, `IndexVersion`, the `IndexCatalog` trait, and `ManifestIndexCatalog`. Register the
module in `src/lib.rs`. Unit tests only. **No call site touched.** Zero risk.

### Step 2 — `ManifestIndexCatalog::from_table` mirrors the current discovery logic

Implement `resolve` and `covered_columns` to reproduce **exactly** what the accessors do today:
- `resolve(binding, StarTree)` ⇒ `LocalFile(segment_dir/"startree.idx")` iff
  `star_tree_config.is_some()` and the file exists — i.e. the `has_star_tree_file` /
  `segment_indexes.rs:404-413` logic, relocated.
- same for `Inverted` (`inverted.idx`), `Range` (`range_{col}.idx`), `Bloom` (`data.parquet`).
- `covered_columns` returns `TableMetadata.inverted_index_columns()` /
  `bloom_filter_column_names()` / `range_index_columns()` — the same slices fed to
  `with_index_columns` today.

Property test: for a populated segment dir, `ManifestIndexCatalog` resolves the **same paths** the
current `SegmentIndexes` accessors compute. This is the "pure indirection" proof.

### Step 3 — Route `SegmentIndexes` accessors through the catalog (behavior-preserving)

Give `SegmentIndexes` an `Option<Arc<dyn IndexCatalog>>` + its `DataBinding`. Each accessor changes
from *"join filename, check exists, get_or_load"* to *"`catalog.resolve(binding, kind)` → take the
`LocalFile` path → `get_or_load`"*. When the catalog is `None` (test/eager path), fall back to a
`ManifestIndexCatalog` built from the segment dir so existing unit tests are unaffected. The accessors'
public signatures (`star_tree() -> Result<Option<Arc<StarTreeIndex>>>` etc.) **do not change** — only
their bodies. The `should_probe_*` methods are untouched in this step.

Verify: every existing `segment_indexes.rs` test (none-cache, missing-file, happy-path, FLA-119
`should_probe_*` matrix) passes unmodified.

### Step 4 — Source the FLA-119 covered-column sets from the catalog (optional, can defer)

Replace `with_index_columns(...)` wiring at `query_exec.rs:1341` / `schema_provider.rs:214` /
`ingestion/task.rs:1150` with `covered_columns` calls on the catalog. **This step is optional for
Phase 1** — the existing wiring already produces the correct sets, and keeping it minimizes the diff
and keeps the FLA-119 tests obviously unchanged. Recommend deferring to keep Phase 1 tight; document
that the seam exists. If done, it must produce *identical* `Option<Arc<[String]>>` values (same
`None`-means-always-probe semantics).

### Step 5 — Construct one `ManifestIndexCatalog` per table at the planner, thread it down

In `SegmentQueryPlanner::build_cached_segments` (`query_exec.rs:1296-1342`) and
`OlapSchema::table` (`schema_provider.rs:176-214`) and `ingestion/task.rs` swap-immutable, build the
`ManifestIndexCatalog` once per table from `TableMetadata` and pass an `Arc<dyn IndexCatalog>` into
`ParquetSegment::with_index_cache_and_location`. The LRU caches are still passed exactly as now and
still live below the seam. The `DataBinding` per segment is
`{ table, data_file: Local{segment_dir} | Object{parquet_location}, snapshot: None }`.

### Step 6 — Clean up

Remove the now-dead filename-joining from `SegmentIndexes` accessors (the catalog owns it). Keep
`load_column_stats` and the stats helpers on `SegmentIndexes` — stats are not overlay artifacts.
`cargo clippy` (pedantic + nursery) clean; no `#[allow]` added.

**Behaviors explicitly preserved (re-stated against the steps):** FLA-119 gate (Steps 3-4 keep the
`Option<Arc<[String]>>` semantics), Fix C star-tree suppression (untouched — it lives in `can_prune`
above the seam), LRU lazy-load/eviction/dedup/`miss_count` (cache untouched below the seam),
missing ⇒ `Ok(None)` (catalog returns `None`), stats-first ordering (stats not behind the trait),
S3/local transparency (`DataFileRef` carries it).

## Test strategy

Per CLAUDE.md, **a test that would pass without the index is not acceptable.** Phase 1's job is to
prove the *new abstraction* still drives the index path — so the assertions are about path + index
load, not result values.

### A. Unit (in `src/index_catalog.rs`)
- `from_table` builds the expected `(binding, kind) -> artifact` map for a segment with each index
  type present / absent.
- `resolve` returns `None` for absent index (scan-fallback parity) and `Some(LocalFile(expected))`
  for present.
- `covered_columns` matches `TableMetadata` slices, including the `None` (unknown) case that must
  preserve pre-FLA-119 always-probe.
- `DataBinding` `Local` vs `Object` both resolve; `snapshot: Some/None` both round-trip.

### B. Indirection-equivalence (the "pure refactor" proof)
- A golden test asserting `ManifestIndexCatalog::resolve` yields the **same local paths** that the
  pre-refactor `SegmentIndexes` accessors computed (`startree.idx`, `inverted.idx`,
  `range_{col}.idx`, `data.parquet`). If these diverge, the refactor changed behavior.

### C. Query-path E2E (the load-bearing requirement — `tests/query_path_e2e.rs`)
Reuse the existing harness verbatim; these must pass **through** the new catalog seam:
- `assert_uses_index(sql)` for a star-tree-servable aggregation: still `SegmentQuery`,
  `scan_segments == 0`, `indexed_segments > 0` — proving the catalog resolved the star-tree and the
  optimizer took the index path (NOT a correct-result-via-scan).
- `assert_partial_index(sql)` for a mix of indexed + unindexed segments — proving per-segment
  `resolve` independence.
- `assert_scan_fallback(sql)` for a predicate on an unindexed column — proving `resolve → None ⇒
  scan`, not a spurious index hit.
- **FLA-119 regression (the sharp one):** the existing `inverted_cache` miss-count assertion —
  an equality predicate on a **non-inverted** column must trigger **zero** inverted-index loads
  (`inverted_cache.miss_count()` unchanged). This proves `covered_columns`/`should_probe_inverted`
  still gate the load *through the catalog*. A correct-result test would pass even if we regressed
  the gate and loaded every `inverted.idx`; the miss-count assertion is what makes it real.
- **Fix C regression:** an equality on an inverted-indexed *split dimension* of a star-tree-servable
  query must load **zero** inverted indexes during planning (the FLA-119 symptom). Assert
  `inverted_cache.miss_count()` flat across planning.

### D. S3 binding
- A segment with `parquet_location = Some(s3://…)` produces `DataFileRef::Object` and resolves its
  (local sidecar, in Phase 1) star-tree — proving the binding key handles the remote-data case that
  already exists, ahead of Phase 6.

No new "result correctness" test is added for Phase 1 — correctness is already covered and is
explicitly *not* what proves an index feature (CLAUDE.md).

## Open questions — RESOLVED 2026-06-20 (Jason + accepted recommendations)

1. **Binding key for in-flight mutable segments → RESOLVED (a):** mutable segments are **never in the
   overlay**; `resolve` is only ever called for `ParquetSegment`. Matches "Iceberg only sees sealed
   data" (parent Open Decision 1). `DataBinding` needs no "mutable" variant.

2. **Per-table vs global catalog → RESOLVED: GLOBAL, table-qualified (Jason).** One shared
   `Arc<dyn IndexCatalog>` for the engine; methods take a table-qualified `DataBinding` (which already
   carries `table`). Matches Iceberg's "one catalog, many tables" shape so the Phase-6
   `IcebergIndexCatalog` swap is clean. The catalog derives/holds per-table manifests internally; it
   must be `Send + Sync` (delegates to the already-thread-safe LRU caches).

3. **Manifest serialization → RESOLVED: DEFER to Phase 5 (Jason).** Manifest stays a pure in-memory
   function of catalog + filesystem, rebuilt on load, never persisted (PK-index philosophy). Field
   names (`IndexVersion`, `IndexStatus`) chosen now so a later serialized form is additive.

4. **`IndexVersion` issuance → RESOLVED: stub constant `IndexVersion(0)` in Phase 1.** Path-keyed
   caching + existing `invalidate(path)` stays the rebuild path. Real version issuance is revisited at
   Phase 5; the place it becomes real is the rebuild-invalidation path (`index_cache.rs:253`, called by
   the background indexer).

5. **`covered_columns` on trait (Step 4) → RESOLVED: DEFER (Jason).** Phase 1 leaves the existing
   `with_index_columns` wiring in place and only routes index *resolution* through the trait. Keeps the
   load-bearing-path diff minimal and the safety-critical tests untouched. Step 4 is a later follow-up
   once the seam is proven.

## References
- Parent: `2026-06-20-pinot-on-iceberg-target-architecture.md` — "Index overlay — migration-ready,
  two layers"; "Open decisions" 1, 3, 5; phasing items 1, 5, 6.
- Predecessor: `2026-06-03-unified-segment-indexes-design.md` — the `SegmentIndexes` handle.
- Sibling: `2026-06-20-phase0-iceberg-read-implementation.md` — the read substrate this builds on.
- Code: `src/segment_indexes.rs` (accessors + FLA-119 gate), `src/index_cache.rs` (LRU + `miss_count`),
  `src/parquet_segment.rs:1249/1339/1474` (`build_filter` / `can_prune` / `can_use_star_tree`),
  `src/catalog.rs:338-401` (`SegmentMetadata` / `TableMetadata`), `src/query_exec.rs:1296-1398` and
  `src/schema_provider.rs:176-214` (construction sites), `tests/query_path_e2e.rs` (the harness).
