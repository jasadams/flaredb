# Phase 2: Star-Tree Pre-Aggregation Over Foreign Iceberg Tables

**Date:** 2026-06-21
**Status:** Design (pre-implementation, awaiting review)
**Parent:** `2026-06-20-pinot-on-iceberg-target-architecture.md` (Phase 2 of the migration phasing; Open Decision 3 — star-tree × merge-on-read deletes)
**Builds on:** `2026-06-20-phase0-iceberg-read-implementation.md` (foreign Iceberg read via `IcebergCatalogProvider`); `2026-06-20-phase1-indexcatalog-design.md` (the `IndexCatalog` / `DataBinding` seam this phase makes `snapshot = Some` + `Object`-backed)
**Related:** FLA-119 (covered-column gating — must not regress); the headline differentiator: *point at any Iceberg catalog, define a star-tree, get Pinot-class acceleration with no data copy.*

> **Scope guard.** Phase 2a (this design's primary target) is **append-only foreign Iceberg tables**. MoR (merge-on-read: position/equality deletes, deletion vectors) is **Phase 2b** and is explicitly scoped *out* of the first cut — but Phase 2a MUST **detect MoR tables and refuse to serve a star-tree over them** (scan fallback), never silently emit wrong aggregates. The detection-and-reject gate is in-scope for 2a; the post-delete-applied build is 2b.

---

## Problem

FlareDB's star-tree acceleration lives entirely in **our** `SegmentQuery` path:

- `StarTreeOptimizer` (`src/star_tree/optimizer.rs:779`, an `OptimizerRule`) rewrites a qualifying `LogicalPlan::Aggregate` into a `SegmentQueryNode` extension node (`src/query_exec.rs:137`).
- `SegmentQueryPlanner` (`src/query_exec.rs:1099`, an `ExtensionPlanner`) turns that node into a `SegmentQueryExec` (`src/query_exec.rs:223`) by resolving `Vec<Arc<dyn Segment>>` via `build_cached_segments` (`src/query_exec.rs:1255`).
- `SegmentQueryExec` calls `segment.query(&request)` / `segment.can_use_index(&request)` on each `Arc<dyn Segment>`. The only production `Segment` impl is `ParquetSegment` (`src/parquet_segment.rs:1184`), whose `query_star_tree` (dispatched at `:1220`/`:1194`) serves the aggregation **purely from the in-memory `StarTreeIndex`** — the Parquet data file is never read when `star_tree_request(request).is_some()`.

Foreign Iceberg tables (Phase 0) are served by an entirely separate scan path: `iceberg-datafusion`'s `IcebergCatalogProvider` → `IcebergTableProvider` → a vanilla DataFusion Parquet scan (`src/iceberg_attach.rs:321`). A `GROUP BY` over `lake.demo.events` today produces correct results by scanning raw Parquet — **with zero star-tree involvement**, because:

1. The `StarTreeOptimizer` looks up the star-tree config via `self.catalog.read().get_table(table_name)` (`src/star_tree/optimizer.rs:830`). A foreign Iceberg table has **no row in FlareDB's local `Catalog`**, so `get_table` returns `None` and the rewrite bails at `:831`.
2. Even if the rewrite fired, `SegmentQueryPlanner::plan_extension` resolves segments from `self.catalog` + `self.data_dir` (`src/query_exec.rs:1406`/`:1430`). It has no notion of "the data files of an Iceberg snapshot."
3. There is no star-tree artifact bound to the Iceberg snapshot, and no place to put one (the user's data bucket is read-only / not ours to pollute — parent doc "Index storage location").

**The product gap:** the differentiator is "point at any Iceberg catalog, define a star-tree, get acceleration with no data copy." Today the indexes only work for data we ingested ourselves. Phase 2 closes this for **immutable, append-only** Iceberg tables.

---

## The CRUX: how a GROUP BY over a foreign Iceberg table gets served by our star-tree

### Decision: **Strategy A-variant — reuse the existing `StarTreeOptimizer` rewrite, extend the catalog lookup and the segment-resolution seam. Do NOT add a new optimizer rule, and do NOT wrap the Iceberg `TableProvider`.**

The brief framed this as (A) wrap the Iceberg `TableProvider` vs (B) a new optimizer rule. **Neither is the right shape**, because the investigation revealed the interception is *already provider-agnostic and already lives in an optimizer rule we own*:

- `StarTreeOptimizer::try_rewrite_aggregate` (`src/star_tree/optimizer.rs:791`) pattern-matches the **logical plan** (`Aggregate → [Projection] → [Filter] → TableScan`), keys off `table_scan.table_name.table()` (`:824`), and emits `SegmentQueryNode` **regardless of which `TableProvider` backs that name**. It runs *before* any `TableProvider::scan` is consulted. The rewrite machinery needs exactly two facts: (a) the scanned table's name, and (b) a `StarTreeConfig` for it. It does not care that the data is foreign.
- The serviceability gate (`all_aggs_covered` / `all_group_by_covered` / `all_predicates_covered` / `all_exclusion_predicates_covered`, `src/star_tree/optimizer.rs:853-859`, `:717`/`:729`/`:740`/`:751`) compares group-by/aggregate/predicate columns against the `StarTreeConfig`'s `dimensions_split_order` + `metric_aggregations`. **This is identical for owned and foreign data** — provenance collapse (parent doc): a star-tree is a star-tree.
- The carrier type is `AggregationRequest` (`src/segment_query.rs`), and the execution node `SegmentQueryExec` (`src/query_exec.rs:223`/`:565`) is **implementation-agnostic** — it speaks only `Arc<dyn Segment>`. A foreign-Iceberg star-tree segment that implements the `Segment` trait (`src/segment_query.rs:198`) plugs in with **zero changes** to the optimizer or the exec node.

**Why not (A) wrap the Iceberg `TableProvider`.** A `TableProvider` only sees `scan(projection, filters, limit)` — it never sees the `GROUP BY` or the aggregate expressions (those live in the `Aggregate` node *above* the scan in the logical plan). To decide star-tree serviceability inside `scan()` you would have to re-derive the aggregation from filters alone, which is impossible (the aggregate is gone by the time `scan` is called), or do aggregate-pushdown plumbing DataFusion's `TableProvider` does not natively expose. We would be **rebuilding the logical-plan pattern match we already have**, in a strictly weaker position. Rejected.

**Why not (B) a brand-new optimizer rule.** We already have the rule. A second rule would duplicate `extract_table_scan` / `extract_agg_info` / the four `*_covered` gates / the `SegmentQueryNode` construction (`src/star_tree/optimizer.rs:672`/`:793`/`:717-751`/`:903`). That is exactly the DRY violation Fight Club forbids. The *only* thing foreign tables change is **where the `StarTreeConfig` comes from** and **how segments are resolved** — two narrow seams inside the existing rule and planner, not a parallel rule.

### The two seams Phase 2 extends

```
  LogicalPlan::Aggregate over `lake.demo.events`
        │
        ▼  StarTreeOptimizer::try_rewrite_aggregate   (src/star_tree/optimizer.rs:791)  [UNCHANGED logic]
        │      SEAM 1: star-tree config lookup  (src/star_tree/optimizer.rs:826-850)
        │        today: self.catalog.read().get_table(name)              → None for foreign
        │        Phase 2: StarTreeConfigSource::lookup(qualified_name)    → owned OR foreign config
        │      serviceability gates (:853-859)  [UNCHANGED]
        ▼
  LogicalPlan::Extension(SegmentQueryNode{ table_name=qualified, request })   [UNCHANGED]
        │
        ▼  SegmentQueryPlanner::plan_extension   (src/query_exec.rs:1386)
        │      SEAM 2: segment resolution  (src/query_exec.rs:1398-1440)
        │        today: build_cached_segments from self.catalog + self.data_dir  (ParquetSegment only)
        │        Phase 2: if name is a foreign Iceberg table →
        │                 IcebergSegmentSource::segments_for(name, snapshot)
        │                   → Vec<Arc<dyn Segment>> of IcebergStarTreeSegment
        ▼
  SegmentQueryExec   (src/query_exec.rs:223 / :565)   [UNCHANGED]
        │      segment.can_use_index(&request) / segment.query(&request)
        ▼
  IcebergStarTreeSegment   (NEW: src/iceberg_startree/segment.rs)  impl Segment
        │      holds Arc<StarTreeIndex> (loaded from the Object-backed artifact via IndexCatalog)
        │      can_use_index → star_tree_request(request).is_some()
        │      query → query_star_tree(&st_request)   (reuse the exact owned path)
        ▼   serves the aggregation from the in-memory star-tree — Iceberg Parquet NEVER read
```

### SEAM 1 — star-tree config lookup (`src/star_tree/optimizer.rs:826-850`)

Today the config is read from FlareDB's local `Catalog`. Foreign Iceberg tables are not there. Introduce a tiny indirection the optimizer already half-implements:

```rust
// src/star_tree/optimizer.rs — new field on StarTreeOptimizer
pub struct StarTreeOptimizer {
    catalog: Arc<RwLock<Catalog>>,
    /// Star-tree configs defined on FOREIGN Iceberg tables (keyed by the
    /// fully-qualified `catalog.namespace.table`). Separate from `catalog`
    /// because foreign tables have no FlareDB `TableMetadata` row. Populated
    /// by `CREATE STARTREE INDEX ON <cat.ns.table>` (DDL below).
    iceberg_index_registry: Arc<IcebergStarTreeRegistry>,  // NEW
}
```

The lookup at `:824-850` becomes: try `catalog.get_table(table_name)` (owned, unchanged); on `None`, **before bailing**, try `iceberg_index_registry.config_for(&table_scan.table_name)` using the *fully-qualified* reference (`catalog.namespace.table`), not just `.table()`. Owned tables are unqualified single names today; foreign tables are 3-part. The registry key must be the qualified `TableReference` so `events` in `lake.demo.events` does not collide with an owned `events`.

**Critical correctness point — qualified-name routing.** `table_scan.table_name.table()` (`:824`) strips the catalog/schema qualifier. For owned tables that is correct (they live in `datafusion.public`). For foreign tables we MUST use the full `TableReference` (catalog + schema + table) for the registry key, and the `SegmentQueryNode` must carry the **qualified** name so SEAM 2 can route to the right Iceberg catalog. This is a real change to what `table_name` means in the node — flagged in Open Questions.

The serviceability gates (`:853-859`) and range-predicate classification (`:862`) are **byte-for-byte unchanged**: they operate on the `StarTreeConfig`, which is the same struct regardless of source.

### SEAM 2 — segment resolution (`src/query_exec.rs:1398-1440`)

Today `plan_extension` reads the owned catalog and calls `build_cached_segments`. Add a branch keyed on whether the (now-qualified) `table_name` names a foreign Iceberg table:

```rust
// src/query_exec.rs — SegmentQueryPlanner::plan_extension, after downcast (:1394)
let segments: Vec<Arc<dyn Segment>> =
    if let Some(src) = self.iceberg_segment_source.as_ref()
        && let Some(qualified) = parse_iceberg_qualified(query_node.table_name())
    {
        // Foreign Iceberg star-tree path (Phase 2).
        src.segments_for(&qualified, query_node.request()).await?
    } else {
        // Owned native path (unchanged: build_cached_segments).
        self.build_cached_segments(/* …as today… */)?
    };
```

`IcebergSegmentSource::segments_for` (NEW, `src/iceberg_startree/source.rs`):

1. Resolve the table's **current snapshot id** from the attached Iceberg catalog (the same `Catalog` handle Phase 0 built in `iceberg_attach.rs`). This pins the binding.
2. Build the `DataBinding`: `{ table: qualified_name, data_file: Object{url}, snapshot: Some(SnapshotId) }` — the Phase-1 type, now with `snapshot = Some` and an `Object` data file (parent doc: this is exactly what Phase 2 makes `snapshot` `Some` + uses `Object` bindings for).
3. Ask the `IndexCatalog`: `resolve(&binding, IndexKind::StarTree, None)`. On `Some(IndexArtifact{ status: Ready, location: Object(url) | LocalFile(path) })`, load the `StarTreeIndex` through the LRU cache and wrap it in an `IcebergStarTreeSegment`. On `None` / `Pending` → return **no star-tree segment** (queryable-before-indexed: the query falls back to the Iceberg scan path — see "Fallback" below).
4. MoR gate (Phase 2a): if the snapshot has delete files, the binding's resolve MUST return `None` (the catalog only ever binds an index to a delete-free snapshot in 2a). Belt-and-suspenders: `segments_for` re-checks and refuses. See "MoR" below.

`IcebergStarTreeSegment` (NEW, `src/iceberg_startree/segment.rs`):

```rust
pub struct IcebergStarTreeSegment {
    table: Arc<str>,
    snapshot: SnapshotId,
    /// Loaded once via the shared StarTreeIndexCache (same cache type owned
    /// segments use — src/query_exec.rs:1114). Cache key = artifact handle.
    star_tree: Arc<StarTreeIndex>,
    config: StarTreeConfig,
}

impl Segment for IcebergStarTreeSegment {
    fn can_use_index(&self, request: &AggregationRequest) -> bool {
        // Reuse the EXACT serviceability check ParquetSegment uses, factored
        // out of star_tree_request (src/parquet_segment.rs). A query the
        // optimizer already gated is re-confirmed here per-segment.
        star_tree_request_for(&self.config, &self.star_tree, request).is_some()
    }
    fn query(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        let st = star_tree_request_for(&self.config, &self.star_tree, request)
            .context("optimizer marked servable but segment cannot")?;
        // Reuse the owned star-tree execution verbatim.
        query_star_tree(&self.star_tree, &st)
    }
    // parquet_path()/row_count() default to None: this segment is index-only.
    // No Iceberg Parquet is ever read on the star-tree path.
}
```

**Refactor required (DRY):** `star_tree_request` and `query_star_tree` are today private methods on `ParquetSegment` (`src/parquet_segment.rs:1194`/`:1231`). Phase 2 must **extract** the pure "given a `StarTreeConfig` + `StarTreeIndex` + `AggregationRequest`, produce a `StarTreeRequest` / answer it" logic into free functions (e.g. `src/star_tree/serve.rs`) that **both** `ParquetSegment` and `IcebergStarTreeSegment` call. This is consolidation, not new logic — the foreign path must not fork the star-tree query semantics. Confirm the extraction is behavior-preserving via the existing owned star-tree tests.

### Fallback (queryable-before-indexed)

When no star-tree artifact is bound (not yet built, `Pending`, or a MoR snapshot in 2a), the `GROUP BY` must still return **correct results via the Iceberg scan** (Phase 0). The clean way: `IcebergSegmentSource::segments_for` returns `Ok(vec![])` (no servable segment). But `SegmentQueryExec` over **zero** segments would return empty — wrong. So the rewrite must be **conditional**: the optimizer only emits `SegmentQueryNode` for a foreign table when SEAM 1 found a `Ready` star-tree config *and* (cheaply) the registry believes an artifact is bound for the current snapshot. If not, `try_rewrite_aggregate` returns `Ok(None)` and DataFusion plans the ordinary Iceberg scan — exactly the Phase-0 behavior. **This means the "is there a built star-tree for the current snapshot?" check moves partly into SEAM 1** (a cheap registry/catalog metadata lookup, never loading bytes), mirroring how owned tables gate on `star_tree_config.is_some()`. The expensive artifact load stays in SEAM 2.

> Owned tables don't have this hazard because `ParquetSegment` can always *also* scan its own Parquet, so emitting `SegmentQueryNode` with a not-yet-indexed segment still produces correct results (scan fallback inside the segment). A foreign Iceberg star-tree segment is index-only; if it can't serve, we must not have replaced the scan. Hence the rewrite-time gate.

---

## Index build over Iceberg data files

The build path is **almost entirely reuse** — the investigation confirmed the star-tree builder already consumes arbitrary Arrow batches, not a hardcoded `data.parquet`.

- Lowest level: `StarTreeBuilder::build(batches: &[RecordBatch], config: &StarTreeConfig) -> Result<StarTreeIndex>` (`src/star_tree/builder.rs:761`) — pure Arrow in, index out.
- Persistence wrapper: `build_star_tree_from_batches(segment_dir, raw_batches, config, transforms) -> Result<u64>` (`src/segment.rs:492`) — the function whose doc comment (`src/segment.rs:486-491`) already says it exists "for S3-backed segments, whose Parquet is streamed from object storage into memory rather than copied to local disk." This is exactly the seam for Iceberg.
- The owned S3 indexer already streams: `load_segment_batches` (`src/indexer.rs:379`) → `crate::object_storage::read_record_batches(config, url, None)` (`src/object_storage.rs:422`, async ranged reads via `ParquetObjectReader` + `ParquetRecordBatchStreamBuilder`). **No download to disk** — streams into memory.

### What Phase 2 adds: an Iceberg-aware batch source + an Object-backed artifact write

A new `IcebergStarTreeBuildJob` (parallel to `IndexAction::StarTree`, `src/indexer.rs:36`) whose `process` does:

1. **Resolve the snapshot's data files.** Via the attached Iceberg catalog (`iceberg-rust`): load the table, take the current snapshot, scan its manifests for the list of data-file URLs. **Reject if the snapshot has delete files** (Phase 2a — see MoR).
2. **Stream each data file → Arrow batches.** Reuse `read_record_batches` per data-file URL (the same FileIO/S3 creds Phase 0 derived, `src/iceberg_attach.rs:67`). Concatenate into `Vec<RecordBatch>` (today's builder takes a slice; large-table streaming-into-builder is a noted follow-on, see Open Questions).
3. **Build:** `StarTreeBuilder::build(&batches, &config)` on `spawn_blocking` (mirroring `process_star_tree`, `src/indexer.rs:418`).
4. **Serialize + write to the SEPARATE FlareDB index store** — NOT next to the foreign data, NOT to a local segment dir. Use the existing star-tree serialization, then `object_storage::put_object_bytes` to a FlareDB-controlled bucket/prefix keyed by `(table, snapshot_id, data-file identity)`. The artifact key:

```
{flaredb_index_store}/iceberg/{catalog}/{namespace}/{table}/{snapshot_id}/startree-v1.idx
```

(One artifact per snapshot covering all of its data files, matching how owned segments have one `startree.idx` per segment. If we later index per-data-file for incremental snapshots, the key gains the data-file identity — the `DataBinding` already carries `data_file`, so this is additive.)

5. **Register the binding** in the `IndexCatalog` so `resolve` returns `Object(artifact_url)` with `status: Ready`.

**Reuse, not rewrite:** steps 2–4 are the owned indexer's exact shape (`read_record_batches` → `build` → write). The only genuinely new code is (1) Iceberg snapshot → data-file-URL enumeration, and the **write target is `put_object_bytes` to our index store** instead of a local sidecar.

---

## Binding + staleness

Phase 1 shipped `DataBinding{ table, data_file: DataFileRef::{Local,Object}, snapshot: Option<SnapshotId> }` (`src/index_catalog.rs:43`) and `ArtifactLocation::{LocalFile, Object}` (`src/index_catalog.rs:162`) precisely for this. Phase 2 is the first consumer of `snapshot = Some` + `Object` on both the data side and the artifact side.

**Binding for a foreign Iceberg star-tree:**

```rust
DataBinding {
    table: Arc::from("lake.demo.events"),       // fully-qualified
    data_file: DataFileRef::Object { segment_dir: <none-applicable>, url: <snapshot data-file set> },
    snapshot: Some(SnapshotId(<current snapshot id>)),
}
```

**Wrinkle — `DataFileRef::Object` carries a `segment_dir` today** (`src/index_catalog.rs:109`) because Phase-1 owned-but-remote segments still keep *local* sidecars. Foreign Iceberg has **no local segment dir** and the artifact is **remote** (in our index store). Two options, flagged in Open Questions:
- (a) Add a third variant `DataFileRef::IcebergSnapshot { catalog, namespace, table, data_files: Arc<[String]> }` — cleanest, makes "no local dir, remote artifact" a first-class shape. Recommended.
- (b) Keep `Object` and make `segment_dir` an `Option`. Smaller diff but muddies the Phase-1 invariant. Not recommended.

**Staleness = never, for a bound snapshot (the whole point of binding to immutable data).** Iceberg data-file paths are immutable; an index bound to `snapshot=S` covering S's data files is *structurally* never stale (parent doc, "migration-ready overlay"). A **new snapshot S′** (append) creates **new data-file paths** ⇒ the binding for S′ is simply **absent** ⇒ `resolve` returns `None` ⇒ scan fallback ⇒ background build for S′. **No invalidation event, no rebuild-because-bytes-changed.** This is the cache-key resolution the brief asks for: Phase-1's key was a local path; the Phase-2 key is `(qualified_table, snapshot_id)` → artifact URL. The `IndexCatalog::resolve` for a foreign binding answers from a registry keyed on exactly that.

**Snapshot advancement detection.** On each query, SEAM 1 reads the table's *current* snapshot id from the Iceberg catalog and asks the registry whether an artifact is bound for *that* snapshot. If the table advanced (new snapshot, no artifact yet) → no rewrite → scan → enqueue build. The current-snapshot read is a catalog-metadata call (cheap; no data files touched), comparable to the owned `star_tree_config.is_some()` gate.

---

## How the index gets defined / triggered (DDL)

Mirror the owned `.index <table> set '<json>'` REPL path (`src/repl/commands/index.rs:53`) but for a qualified Iceberg table. Proposed surface — a real SQL-ish DDL, parsed by a small hand parser like `ATTACH ICEBERG CATALOG` (`src/iceberg_attach.rs:91`), since DataFusion's grammar has no such verb:

```
CREATE STARTREE INDEX ON <catalog>.<namespace>.<table>
  DIMENSIONS (country, device, browser)
  METRICS (SUM(duration_ms), COUNT(*), MAX(duration_ms))
  [ MAX_LEAF_RECORDS 10000 ];

DROP STARTREE INDEX ON <catalog>.<namespace>.<table>;
```

Trigger semantics (async, queryable-before-indexed — like the owned indexer):
1. Parse → validate the qualified table exists in the attached Iceberg catalog and the named dimensions/metrics exist in its schema.
2. **Reject MoR tables here, loudly** (Phase 2a): if the table's current snapshot has delete files, fail the DDL with a clear message ("star-tree over merge-on-read Iceberg tables is not yet supported; table has N delete files at snapshot S"). No silent acceptance.
3. Record the config in the `IcebergStarTreeRegistry` (SEAM 1's source), keyed by qualified name, with `status = Pending` for the current snapshot.
4. Enqueue an `IcebergStarTreeBuildJob` on the `BackgroundIndexer` (or a sibling). Until it completes, queries scan (Phase 0). After it completes, the registry flips to `Ready` and the rewrite fires.

Config-file alternative (for headless/operator use): a `[[iceberg_startree]]` block in FlareDB's config naming `catalog.namespace.table` + dimensions + metrics, applied at startup after `ATTACH`. DDL is the primary surface; config is additive and reuses the same registry. (Flagged: config vs DDL precedence — Open Questions.)

---

## MoR deletes (parent Open Decision 3) — scoping

**Recommendation: Phase 2a = append-only ONLY; Phase 2b = MoR.** They are *not* cheap to do together, so splitting is the right call:

- **Append-only (2a)** needs only: snapshot data-file enumeration → stream → build. No delete application. The data files ARE the truth.
- **MoR (2b)** requires reading position/equality delete files (and/or deletion vectors), applying them to each data file's rows *before* feeding the post-delete rows to `StarTreeBuilder::build`, and binding the artifact to the snapshot **including its delete files** — invalidating (re-building) whenever delete files change even if data files don't. `iceberg-rust`'s read path applies deletes during table scan (it materializes post-delete rows), so the *batch source* for 2b can lean on iceberg-rust's scan rather than us re-implementing delete application — but the **binding key must include the delete-file set identity**, and the staleness model changes (a new delete file on the same data files = a new logical snapshot = rebuild). That is a materially different binding + invalidation story than 2a's "immutable data files, never stale."

**What append-only (2a) assumes — stated explicitly:**
- The target snapshot has **no delete files of any kind** (no position deletes, no equality deletes, no deletion vectors).
- All rows in the snapshot's data files are live; aggregating them directly is correct.

**How a MoR table is detected (2a's safety gate):**
- At **DDL time**: inspect the table's current snapshot manifests for delete files (`iceberg-rust` exposes manifest entries with content type DATA vs DELETES). If any delete file is present → **reject the DDL** (above).
- At **build time**: re-check before building; refuse to write an artifact for a snapshot with deletes.
- At **query/bind time**: SEAM 1 only emits the rewrite when the registry has a `Ready` artifact bound to the *current* snapshot. A table that *becomes* MoR after indexing (a later snapshot adds deletes) advances the snapshot id ⇒ the old artifact is bound to the old (delete-free) snapshot ⇒ for the new snapshot there is no artifact ⇒ **scan fallback** (correct, just unaccelerated). No silently-wrong aggregate is possible: the artifact is never bound to a snapshot whose deletes it didn't apply.

This gate is the **correctness backbone of 2a** and is a first-class contract-test target (below): a star-tree must NEVER serve a MoR snapshot in 2a.

---

## Contract test (written FIRST, per CLAUDE.md "index usage is a first-class test requirement")

A test that passes without the star-tree existing is unacceptable. The instrument must increment **only when the star-tree served the foreign Iceberg aggregation** — correct results alone are not acceptable (Phase 0 already returns correct results via scan).

### The two instruments (both already exist — investigation confirmed)

1. **Plan-time (deterministic, no execution):** `extract_query_path(&physical_plan) -> QueryPathInfo` (`src/query_path.rs:57`), whose `indexed_segments` counts segments where `SegmentQueryExec::segment_index_counts()` (`src/query_exec.rs:543`) reported `can_use_index == true`. `assert_uses_index` (`tests/query_path_e2e.rs:71`) asserts `path == SegmentQuery && scan_segments == 0 && indexed_segments > 0`. For a foreign Iceberg table, `indexed_segments > 0` can ONLY be > 0 if an `IcebergStarTreeSegment` was planned and reported it can serve — impossible without the built artifact + the rewrite + SEAM 2.
2. **Runtime (after `collect()`):** the `QUERY_STATS` task-local (`src/query_exec.rs:96`/`:110`), whose `segments_indexed` / `path == "STAR_TREE"` is written only on the executed star-tree fan-out (`src/query_exec.rs:945-951`). Read inside `QUERY_STATS.scope(RefCell::new(None), async { … collect … })` (pattern at `src/query_exec.rs:1208`). This proves the star-tree actually *ran*, not just that it was planned.

### The contract test (`tests/iceberg_startree_e2e.rs`, `#[ignore]` — needs containers)

Bridge the two disjoint harnesses (parent investigation gap): the `iceberg_attach_e2e.rs` testcontainers setup (MinIO + iceberg-rest, `tests/iceberg_attach_e2e.rs:92`) **plus** the `StarTreeOptimizer` + `StarTreeQueryPlanner` + `IcebergSegmentSource` wiring (modeled on `tests/query_path_e2e.rs:567-602`).

**`startree_serves_foreign_iceberg_aggregation` (the headline PASS):**
1. Seed a foreign **append-only** Iceberg table `lake.bench.events(country, device, duration_ms)` with enough rows to make distinct aggregate values (reuse `seed_unpartitioned_table`, `tests/iceberg_attach_e2e.rs:282`).
2. `ATTACH ICEBERG CATALOG lake …` into a `SessionContext` that ALSO has the star-tree optimizer + planner + `IcebergSegmentSource` registered.
3. `CREATE STARTREE INDEX ON lake.bench.events DIMENSIONS (country, device) METRICS (SUM(duration_ms), COUNT(*))` and **await the background build** (poll `IndexerStatus` to `completed`, like `tests/query_path_e2e.rs` waits).
4. Run `SELECT country, SUM(duration_ms) FROM lake.bench.events GROUP BY country`.
5. **Plan-time assert:** `assert_uses_index(sql)` — `path == SegmentQuery`, `scan_segments == 0`, `indexed_segments > 0`. *This is the load-bearing assertion: the star-tree replaced the Iceberg scan.*
6. **Runtime assert:** wrap `collect()` in `QUERY_STATS.scope(...)`; assert `qs.path == "STAR_TREE"` and `qs.segments_indexed > 0`.
7. **Result assert (secondary):** the aggregate values equal a ground-truth `SELECT … GROUP BY` computed by scanning the same data (correctness, but NOT the proof of acceleration).

**Why this can't pass without the index:** before the artifact is built (step 3 skipped), step 5 fails — the optimizer's SEAM-1 gate finds no `Ready` artifact for the snapshot, does not rewrite, and DataFusion plans the Iceberg scan ⇒ `extract_query_path` returns `path == DataFusionScan`, `indexed_segments == 0`. The test would fail exactly as it must when the feature is absent. This satisfies "a test that passes without the index existing is unacceptable."

**`startree_refuses_mor_iceberg_table` (the 2a safety contract):**
1. Seed a foreign Iceberg table and apply a position/equality delete (so the current snapshot has a delete file).
2. `CREATE STARTREE INDEX ON …` ⇒ assert the DDL **errors** with the MoR-rejection message (DDL-time gate).
3. Separately (table that was indexed delete-free, then got a delete in a new snapshot): run the `GROUP BY` and assert `path == DataFusionScan` (scan fallback) — i.e. `assert_bypasses_optimizer` (`tests/query_path_e2e.rs:88`) — proving the stale-snapshot artifact is never used. **No silently-wrong aggregate.**

**`startree_not_yet_built_falls_back` (queryable-before-indexed):** attach + `CREATE STARTREE INDEX` but query *before* the build completes ⇒ `assert_bypasses_optimizer` (scan path, correct results), then after build completes ⇒ `assert_uses_index`.

A deterministic plan-time variant without containers (if an in-memory `iceberg-rust` catalog fixture is feasible) is preferred for CI speed; the container test is the end-to-end proof. Investigate an in-memory Iceberg catalog seam during implementation (Open Questions).

---

## Refactor / implementation steps (contract-test-first)

0. **Write the failing contract test first** (`tests/iceberg_startree_e2e.rs`, `startree_serves_foreign_iceberg_aggregation`). It fails because nothing routes a foreign aggregation to a star-tree. This is the spec.
1. **Extract `star_tree_request` + `query_star_tree` from `ParquetSegment` into shared free functions** (`src/star_tree/serve.rs`): pure `(StarTreeConfig, StarTreeIndex, AggregationRequest) → Option<StarTreeRequest>` and `→ RecordBatch`. Behavior-preserving; the owned star-tree tests must stay green. (DRY — both segment types call these.)
2. **`IcebergStarTreeSegment`** (`src/iceberg_startree/segment.rs`) `impl Segment` over an `Arc<StarTreeIndex>`, delegating to the extracted functions. Unit test: `can_use_index`/`query` on a hand-built index match the owned `ParquetSegment` star-tree results for the same config + data.
3. **`IcebergStarTreeRegistry`** (qualified-name → `StarTreeConfig` + per-snapshot `IndexStatus`) and **extend `DataBinding`** with the foreign shape (Open Question: new `DataFileRef::IcebergSnapshot` variant vs `Object` with optional dir). Unit tests for binding resolution keyed on `(qualified_table, snapshot_id)`.
4. **SEAM 1 — `StarTreeOptimizer` lookup + rewrite gate** (`src/star_tree/optimizer.rs:826-850`): consult the registry on owned-`None`; gate the rewrite on a `Ready` artifact for the current snapshot; carry the **qualified** name into `SegmentQueryNode`. Tests: rewrite fires for a registered+built foreign table, does NOT fire when unbuilt/MoR/owned-None-and-not-foreign. Assert via `extract_query_path` on the logical→physical plan.
5. **`IcebergStarTreeBuildJob` + `IcebergSegmentSource`** (`src/iceberg_startree/{build,source}.rs`): snapshot data-file enumeration, MoR rejection, `read_record_batches` stream, `StarTreeBuilder::build`, `put_object_bytes` to the FlareDB index store, register binding. `segments_for` loads the artifact via the LRU cache → `IcebergStarTreeSegment`.
6. **SEAM 2 — `SegmentQueryPlanner::plan_extension` branch** (`src/query_exec.rs:1398-1440`) routing foreign tables to `IcebergSegmentSource`. The contract test from step 0 now PASSES.
7. **DDL** (`CREATE/DROP STARTREE INDEX`, hand parser + REPL hook, mirroring `iceberg_attach.rs`), wired to the registry + build queue, with the DDL-time MoR rejection. Tests: parse cases, MoR-reject, build-then-serve e2e.
8. **MoR safety contract tests** (`startree_refuses_mor_iceberg_table`, `startree_not_yet_built_falls_back`).
9. `cargo clippy` (pedantic + nursery) clean, no `#[allow]`; `cargo fmt --check`; full suite green with `-j 2`.

**Phase 2b (separate plan):** post-delete-applied build via iceberg-rust's delete-applying scan; binding key includes the delete-file set; delete-change invalidation. Out of scope here beyond the 2a rejection gate.

---

## Open questions — RESOLVED (Phase 2a implementation)

1. **Qualified-name routing through `SegmentQueryNode` — RESOLVED: yes, carry a `TableReference`.** `SegmentQueryNode` now stores a `datafusion::common::TableReference` instead of a bare `String` (`src/query_exec.rs`). The owned path constructs a **bare** ref (`TableReference::bare(table_name)`) — behavior-identical to before — and the foreign path carries the **fully-qualified** 3-part ref (`lake.demo.events`). SEAM 1 keys the `IcebergStarTreeRegistry` on `table_ref.to_string()`, so a foreign `events` never collides with an owned `events`. SEAM 2 (`foreign_iceberg_ref`) detects a foreign table when the ref has a catalog component that names an attached Iceberg catalog. `table_name()` still returns the bare last component for the owned catalog lookup.

2. **`DataFileRef` shape — RESOLVED: new `DataFileRef::IcebergSnapshot` variant.** Added `DataFileRef::IcebergSnapshot { catalog, namespace, table, data_files }` to the Phase-1 `DataBinding` type (`src/index_catalog.rs`), plus a `DataBinding::iceberg_snapshot(...)` constructor that sorts `data_files` for a deterministic binding identity. `segment_dir()` now returns `Option<&Path>` (`None` for the Iceberg variant — no local sidecar dir), and `ManifestIndexCatalog` treats `None` as "not my binding" (scan fallback). The owned Local/Object variants are unchanged, so the Phase-1 invariant that `Object` carries a local sidecar dir is preserved.

3. **Rewrite-time gate cost — RESOLVED: TTL'd cached current-snapshot, correctness over freshness.** SEAM 1's `should_rewrite(qualified)` is a synchronous, I/O-free gate that consults the registry's **TTL'd current-snapshot cache** (`FLAREDB_ICEBERG_SNAPSHOT_TTL_MS`, default 5s) and only returns `true` when a `Ready` artifact is bound to *that* snapshot. The async `IcebergSegmentSource` refreshes the cache (`observe_current_snapshot`) on every query (it already loads the table). When the cache is empty/expired, the optimizer declines to rewrite (scan fallback) — never serving an artifact not bound to the resolved snapshot. A freshly-advanced snapshot keeps scanning until the source re-observes it; the artifact for the old snapshot is never served for the new one (`ready_artifact` is keyed on `(qualified, snapshot_id)`).

Secondary decisions taken in-flight:
- **Index store**: a separate object-store bucket + prefix configured via `IcebergStarTreeRegistry::set_index_store`; default prefix `flaredb-iceberg-startree` (overridable with `FLAREDB_ICEBERG_INDEX_PREFIX`). Artifacts are keyed `{prefix}/iceberg/{catalog}/{namespace}/{table}/{snapshot}/startree-v1.idx` — never the user's data bucket.
- **Granularity**: one artifact per snapshot (covering all its data files), matching owned segments' one-`startree.idx`-per-segment. Per-data-file is additive later (the binding already carries `data_files`).
- **Container-free contract test**: yes — `iceberg::memory::MemoryCatalog` makes the SEAM-1 rewrite-decision unit tests container-free (`src/star_tree/optimizer.rs` tests); the full plan-time + runtime e2e (`tests/iceberg_startree_e2e.rs`) is `#[ignore]`-gated on a container runtime.
- **Bucket-correct streaming**: the build job derives a per-data-file `ObjectStorageConfig` whose bucket is parsed from the data-file URL (the warehouse bucket), reusing the shared S3 creds/endpoint — so `read_record_batches` (keyed on `config.bucket`) reads the user's warehouse bucket without a second credential source.
- **Large-table streaming-into-builder**: still materializes a whole snapshot in memory (the builder takes a `&[RecordBatch]` slice). Fine for the first cut; a known scale follow-on.
- **Index artifact is cached locally** by the segment source (downloaded once to a local cache dir, loaded through the shared `StarTreeIndexCache`). This is consistent with the split index/data model — the *index* is meant to live locally; only the *raw Parquet* is never cached.
