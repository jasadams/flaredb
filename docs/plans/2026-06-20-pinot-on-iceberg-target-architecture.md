# Target Architecture: Pinot-on-Iceberg

**Date:** 2026-06-20
**Status:** North-star / directional (NOT yet implemented — current code is the hand-rolled predecessor)
**Supersedes the catalog model in:** `../archive/plans/2026-05-28-storage-layer-design.md`
**Related:** the split index/data model in `CLAUDE.md`; FLA-117 (versioned S3 keys), FLA-119 (prune-probe gating), FLA-120 (live footer size)

> **For future agents:** This is the direction FlareDB is moving toward. It is a *target*, not the
> current state. Today the serving catalog is in memory and rebuilt from Iceberg at start (the only
> local state is each segment's `indexes.json`, a cache of its index files), and all
> indexes are local-only sidecars. Do not assume any of the Iceberg integration below
> exists yet. When working on catalog, segment-sealing, index-binding, or multi-node code, design
> *toward* this target so we don't dig the hand-rolled hole deeper. Decisions explicitly deferred
> are listed in "Open decisions" — do not silently resolve them; flag and ask.

## One-liner

**A lightweight, single-binary OLAP engine you point at an Iceberg catalog: query the tables, define
Pinot-style indexes (star-tree, inverted, range) on them, and get the acceleration — while real-time
streaming feeds a native hot tier whose sealed segments graduate into the same Iceberg catalog.**

Redpanda : Kafka :: FlareDB : (Pinot + the open lakehouse). We replicate Pinot's index/query
capability and Iceberg's open-catalog interoperability, in one binary, with no ZooKeeper/Helix/Spark.

## Why this shape

We independently re-derived Iceberg's commit model (immutable data files + atomically-swapped
metadata pointer + optimistic concurrency) while designing shared-S3 / stateless-compute. Rather than
hand-roll and maintain that plumbing — and a bespoke catalog, snapshots, schema evolution, time
travel — we adopt **Iceberg as the durable catalog for everything immutable**. The parts that are
actually *the product* (real-time ingestion + star-tree pre-aggregation + the optimizer rewrite) stay
native. The bespoke surface shrinks to the hot tier and a thin, migration-ready index overlay.

Verified context behind this decision (mid-2026):
- Iceberg has **no Pinot-style indexes** today (partition pruning, manifest min/max, Puffin
  NDV/Theta + deletion vectors only). Pre-aggregation is something you build *on* Iceberg — proven
  by Bilibili's **AggIndex** (Spark-built, Trino-consumed, ~10PB; star-tree only on their roadmap).
- Iceberg's **secondary-index effort is a catalog/metadata standard, not query execution** (PR
  #15101 "Secondary Index metadata handling POC", open; bloom POC #15311, closed draft). Even when it
  lands, no index "just works" cross-engine — each engine must implement read+apply per index type.
- Iceberg is a **poor real-time tier** (snapshot/metadata explosion under high-frequency commits;
  Flink commits per checkpoint at minute-scale; sub-second serving directly from Iceberg is
  impractical — the documented fix is "a Pinot-class layer on top"). That layer is us.
- `object_store` already ships the conditional-write primitives (`PutMode::Create` / `Update`) for
  lock-free OCC commits. `iceberg-rust` (0.9.x / main, pre-1.0): **reads solid; writes more complete
  than first believed.** VERIFIED 2026-06-20 against the cloned `main`: the partitioning writer stack
  (`fanout_writer`/`clustered_writer`/`unpartitioned_writer`) exists, the DataFusion `insert_into`
  partitioned-table path is merged (#1735 + #1827, no `NotImplemented` guard remains), and — most
  relevant to us — **`Transaction::fast_append().add_data_files(vec![DataFile])` exists** for
  directly committing already-written data files (the seal→commit path). **Puffin write also exists**
  (`puffin::PuffinWriter` + `Blob`, public) along with `Transaction::update_statistics()
  .set_statistics(StatisticsFile)` to bind a Puffin file to a snapshot — i.e. the container + the
  snapshot-binding mechanism for our index blobs are both upstream already. Only DV writes remain
  clearly out of scope. The earlier "partitioned INSERT is NotImplemented" note was based on a stale
  0.8.0 snapshot — corrected. **Net: no upstream PR is needed; the remaining work is integration on
  our side, not contribution to theirs.**

## The model

### Two tiers, one query surface (Pinot's hybrid table)

```
            ┌─────────────────────────── QUERY (one optimizer) ───────────────────────────┐
            │   hybrid: mutable (> watermark T)  ∪  Iceberg immutable (<= T, star-tree)     │
            └──────────────────────────────────────────────────────────────────────────────┘
                         ▲                                              ▲
         HOT / real-time │  (native, NOT in Iceberg)      COLD / immutable │  (Iceberg catalog)
   Kafka ─► MutableSegment ─► seal ─► Parquet data file ─► Iceberg snapshot append
                                                  └─► build star-tree/inverted/range ─► index overlay
   recover from Kafka offset                      foreign Iceberg tables also land here directly
```

- **Hot tier (ours, out of Iceberg):** in-memory/local mutable segments consuming from Kafka,
  recoverable by replay. This is where sub-second freshness lives. Never committed to Iceberg while
  mutable.
- **Seal = an Iceberg commit:** a sealed segment is written as an Iceberg data file and appended as a
  snapshot. From that instant it is interoperable — any Iceberg engine can read the raw data. The
  **Kafka offset watermark is stamped into the snapshot summary** (`flaredb.kafka.offsets = …`) so
  recovery and the hot/cold time boundary are *catalog-driven*, not a separate local file.
- **Commit cadence is coarse** (minute-scale or batched across several sealed segments) to avoid
  Iceberg's snapshot-explosion failure mode. The mutable tier absorbs real-time freshness; Iceberg
  sees periodic commits — the Flink→Iceberg pattern.
- **Cold tier = Iceberg, period.** Both our sealed segments and *foreign* Iceberg tables the user
  points us at are the same thing here.

### Provenance collapse (the unifying principle)

> The only thing that ever mutates is an atomically-swapped metadata pointer. Data and index files
> never mutate.

A reader cannot tell whether a Parquet object was written by us ("owned") or observed in someone's
existing lake ("foreign") — both are just *"an immutable Iceberg data file with zero-or-more index
artifacts bound to it."* **No `provenance` flag, no branch.** "Owned" is simply the subset where the
writer happened to be us. This makes the multi-binary, stateless-compute world fall out for free, and
local disk drops to a **pure cache** (never a source of truth, safe to evict/kill/duplicate, because
nothing it caches can change underneath it).

### Index overlay — migration-ready, two layers

Iceberg's index spec is not shipped, so our indexes are **not usable by other engines yet** — accepted.
We build a thin overlay now, structured so migrating onto the Iceberg index spec later is a swap
behind a trait, not a rewrite. The enabling insight: **migration-readiness is about the *binding*, not
the *bytes* — indexes are derived artifacts, rebuildable from the immutable Iceberg data at any time**
(same philosophy as the PK index being rebuilt from ground truth, never persisted). So the byte format
is not a migration risk; the binding/discovery model is.

**Layer 1 — binding/metadata (get right now, it's load-bearing):**
- Bind every index to an **Iceberg snapshot-id and the immutable data-file paths it covers** — never
  to a bespoke segment-id or ETag scheme. Immutable paths make a bound index *structurally* never
  stale; a new snapshot with new file paths is simply unindexed work to do lazily.
- Put index lookup behind an **`IndexCatalog` trait**. The optimizer only ever asks *"is there a
  valid star-tree for table T at snapshot N covering columns C, and where is its artifact?"* It must
  not know whether the answer came from our JSON manifest or, later, Iceberg's index catalog.
  Swapping that implementation *is* the migration.
- Mirror Iceberg POC field names where visible (`Index` / `IndexVersion` / snapshot binding,
  `buildIndex`) so the eventual adapter is near-mechanical.

**Layer 2 — artifact format (specify it; it can stay ours):**
- Store each index as a **typed, versioned blob** (`flaredb-star-tree-v1`, etc.), ideally in a Puffin
  container since that is where Iceberg indexes already live. Custom bytes are fine for now; convert
  to Puffin at migration time if needed — it is a *re-index*, not a data migration.
- **Write the blob-type spec down.** The versioned spec doc is the contract surface: it is what makes
  it possible for *any engine that decides to implement our index* to discover it (standard metadata),
  fetch the blob, parse it (our spec), and — if it has star-tree-aware planning — use it. Discovery
  becomes standard; execution stays each engine's own opt-in choice. Nothing automatic is implied.

### Index storage location

Indexes live in a **separate, FlareDB-controlled index store** (its own bucket/prefix), keyed by the
immutable data-file identity — never written next to foreign data (their bucket may be read-only, and
we don't pollute it). The catalog/overlay ties data-file → index artifacts. This is the same scheme
for owned and foreign (provenance collapse), and mirrors Iceberg's split: cheap per-file min/max stays
in manifests; heavy derived blobs go to Puffin-style sidecars.

## Current state → target (gap analysis)

| Concern | Today (hand-rolled) | Target |
|---|---|---|
| Catalog | in-memory serving catalog rebuilt from the owned Iceberg tables at start (single writer, file or REST Iceberg catalog) | Iceberg catalog (REST/Glue/SQL/…) via `iceberg-rust`; OCC commits |
| Sealed segment | ULID dir, Parquet→S3, recorded in local catalog | Iceberg data file + snapshot append; offset watermark in snapshot summary |
| Segment data in S3 | `tables/{t}/{ulid}/data.parquet`, versioned on compaction (FLA-117) | Iceberg-managed data files + manifests |
| Indexes | local-only sidecars (`startree.idx`/`inverted.idx`/`range_*.idx`/`valid_docs.bitmap`); bloom embedded in Parquet | typed Puffin-style blobs in a separate index store, snapshot-bound via `IndexCatalog` |
| Index→data binding | implicit (same local dir) | explicit, snapshot-id + data-file-path |
| Mutable tier | native, Kafka offsets in the Iceberg snapshot summary (resume = watermark + 1) | unchanged |
| Multi-binary | unsupported (local catalog clobbers) | stateless compute over shared Iceberg + index store; local disk = cache |
| Foreign Parquet/Iceberg | not supported | first-class: point at a catalog, query, index in place |
| Provenance | implicit owned-only | collapsed; owned = subset of foreign |

## Open decisions (explicitly deferred — do not silently resolve)

1. **Hot-tier catalog coupling:** does the mutable tier use its own bespoke (Iceberg-shaped) metadata,
   or stay entirely separate and only "graduate" into Iceberg on seal? (Leaning: separate; Iceberg
   only sees sealed data.)
2. **iceberg-rust write path — RESOLVED (2026-06-20):** partitioned write is *already merged* upstream
   (#1735 + #1827). For seal→commit we don't need DataFusion SQL INSERT at all — we use
   `Transaction::fast_append().add_data_files(...)` to register a Parquet file we wrote ourselves. The
   real Phase-3 fork is now: **(a) write sealed segments *through* iceberg-rust's writer stack** (it
   builds the `DataFile` descriptor + partition routing + stats for us), **vs (b) keep writing Parquet
   ourselves and construct the `DataFile` manually** (we'd extract record_count/file_size/column
   stats/partition tuple ourselves). No upstream PR needed here. *Remaining* upstream-contribution
   candidate that would actually benefit us: **Puffin write support** for Phase-2 index blobs — verify
   maturity before relying on it.
3. **Star-tree × merge-on-read deletes:** pre-aggregation over a foreign Iceberg table with
   position/equality deletes (or DVs) must be computed *post-delete-application* and bound to the
   snapshot including its delete files; invalidate when delete files change. Append-only tables are
   trivial; MoR tables are the sharp edge.
4. **Hybrid-table time boundary:** exact watermark semantics to avoid double-counting across the seal
   handoff (Iceberg ≤ T via star-tree ∪ mutable > T via scan). Pinot's real-time/offline boundary.
5. **Puffin adoption timing:** custom bytes now + convert later, vs Puffin from the start (Rust
   Puffin completeness unverified).
6. **Upsert in the cold tier:** owned-only; foreign tables have no FlareDB PK semantics. In-place
   `valid_docs.bitmap` mutation must become immutable deletion-vector blobs + catalog swap if it ever
   crosses into the cold tier.

## High-level migration phasing (detail in a follow-on plan)

0. **Read foreign Iceberg** — `iceberg-rust` + DataFusion `IcebergTableProvider`; query in place, no
   indexes. Proves the "point at a catalog and query" surface with zero risk to existing paths.
1. **`IndexCatalog` trait + snapshot-bound overlay** — introduce the binding abstraction; back it
   with our own manifest first. Move existing star-tree/inverted/range lookups behind it. No Iceberg
   index dependency.
2. **Build star-tree on foreign Iceberg data** — index a foreign immutable table in place; artifacts
   to the separate index store; the headline differentiator. Handle append-only first; MoR deletes
   per Open Decision 3.
3. **Seal → Iceberg commit** — sealed mutable segments become Iceberg snapshots; offset watermark in
   summary; resolve the write-path gap (Open Decision 2).
4. **Hybrid query + time boundary** — unify hot mutable ∪ cold Iceberg under one optimizer (Open
   Decision 4).
5. **Stateless multi-binary** — local disk demoted to cache; shared index store; multiple binaries on
   one catalog.
6. **Migrate overlay onto Iceberg's index spec** — when mature; swap the `IndexCatalog` implementation
   + register `flaredb-star-tree-v1` so opting-in engines can discover it.

## References

- DataFusion: *Embedding User-Defined Indexes in Parquet* (2025-07-14), *External Indexes* (2025-08-15)
- Iceberg Puffin spec; Iceberg PR #15101 (secondary-index metadata POC), #15311 (bloom POC, closed)
- Bilibili AggIndex (Magnus) — pre-aggregation on Iceberg, the proof-of-concept for this thesis
- `object_store` `PutMode` (conditional writes); `iceberg-rust` / `iceberg-datafusion` (v0.9.1)
- S3 conditional writes: `If-None-Match` (Aug 2024), `If-Match` CAS (Nov 2024)
