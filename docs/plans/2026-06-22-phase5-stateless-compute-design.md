# Phase 5: Stateless Multi-Binary Compute (the ScyllaDB model)

**Date:** 2026-06-22
**Status:** Design (decomposition + decisions, pre-implementation, awaiting Jason's review)
**Parent:** `2026-06-20-pinot-on-iceberg-target-architecture.md`; absorbs Phase 4b (`2026-06-22-phase4b-drop-duplication-design.md`).
**Branch:** `pinot-on-iceberg` worktree (main stays pristine)
**Builds on:** Phase 3 (sealed data + Kafka watermark in Iceberg), Phase 4a (committed cold data served from the owned Iceberg star-tree, hot/cold split by per-segment membership).

> **The product goal.** Run the *same single binary* on more nodes; they share one Iceberg catalog + index store; **local disk is a pure cache** (safe to evict/kill/duplicate). The headline differentiator (CLAUDE.md): *"spin up a node, copy the small index files, immediately query terabytes in S3."* Phase 5 is large — this doc **decomposes** it into tractable, independently-shippable sub-phases, surfaces the big decisions, and recommends the first increment. It is a roadmap, not a single change.

---

## 1. Current state — what Phases 3/4 already made shared, and the four remaining blocks

**Already shared & durable in Iceberg (no longer local-only):**
- **Sealed segment *data*** — Iceberg append-only snapshots (Phase 3); best-effort commit + startup reconciliation.
- **Kafka offset watermark** — `PROP_KAFKA_OFFSETS` in each snapshot summary; readable via `IcebergSink::current_watermark`.
- **Committed cold *reads*** — served from the owned Iceberg star-tree (Phase 4a), whose artifact lives in the **shared index store** (`IcebergStarTreeRegistry::index_store`). The hot/cold split is per-segment-id membership.

**The four blocks to statelessness (grounded in the gap map):**

| # | Block | Where it lives today | Why it blocks statelessness |
|---|---|---|---|
| **B1** | **Table configs** — base schema, `star_tree_config`, `ingestion_config`, `transform_configs`, `retention`, inverted/bloom/range columns, `upsert_config`, sorted/no-dict columns (`catalog.rs:289-330`) | `catalog.json` only — the per-table DDL | A second node has **no way to learn a table's configs**. Iceberg holds data + watermark but none of this DDL. |
| **B2** | **Authoritative segment list + no concurrency control** | `catalog.json`, last-writer-wins atomic rename, `version` is a format marker not OCC (`catalog.rs:907`) | Two writers **clobber the whole file**. The committed subset is in Iceberg; the uncommitted local-tail is only in `catalog.json`. |
| **B3** | **Owned-segment index sidecars + validity bitmaps** — `startree.idx`, `inverted.idx`, `range_*.idx`, `valid_docs.bitmap` (`flush.rs`, `parquet_segment.rs`) | **local disk only** — never uploaded, even for S3 segments | A fresh node has the Parquet (S3) but is **missing every owned-segment index + bitmap**; upsert correctness depends on the bitmap. (The Phase-2 shared index store covers only *Iceberg-table* star-trees, not owned local segments.) |
| **B4** | **Partition / consumer coordination** — single-node-owns-all-partitions via manual `assign()`, no group rebalance; recovery seeds from `offsets.json`, not the Iceberg watermark (`recovery.rs`) | local + uncoordinated | Every node would consume **all** partitions and write conflicting segments. Nothing assigns partitions across nodes. |

---

## 2. The reframe that makes Phase 5 tractable: **stateless READ before multi-WRITER**

"Stateless multi-binary" is really two goals with very different difficulty:

- **(I) Stateless READ replicas** — query-only nodes that read **committed cold data** from shared Iceberg + the shared index store. **No ingestion**, so **no partition coordination (B4) and no write-concurrency (B2-writes)**. This is the CLAUDE.md headline differentiator ("spin up a node, query terabytes in S3") and is *nearly* reachable today: cold data + the cold star-tree are already shared. The only real block is **B1 (shared configs)** so the replica can learn the tables. A read replica serves the **committed** tier; it has no hot/local-tail tier (that's the writer's).
- **(II) Multi-WRITER ingestion** — multiple nodes *ingesting*, splitting Kafka partitions. Needs **B4 (partition ownership)** + **B2 (OCC on the authoritative segment list)** + **B3 (shared index artifacts, so a writer's indexes are visible to others / on failover)**. Materially harder.

**Do (I) first.** It delivers the marquee "scales later" story with the least new machinery, validates the shared-config + shared-read path, and de-risks (II). (II) is the genuine distributed-systems work and can follow.

---

## 3. Decomposition into sub-phases (dependency order)

### 5a — Shared table configs → the **cold read replica** (RECOMMENDED FIRST)
Give table configs (B1) a shared home so a query-only node can learn tables + register the owned Iceberg star-tree, and serve committed cold queries with **no local `catalog.json`**.

- **Where configs live (Decision A):** store the durable DDL as **Iceberg table properties** on the owned table (`flaredb.config.schema`, `flaredb.config.star_tree`, `flaredb.config.ingestion`, … as JSON), written via iceberg-rust's `UpdatePropertiesAction` when a config changes. Iceberg becomes the config store too — no new service. Alternative: a separate FlareDB config object in the index store. *Recommend Iceberg properties* (one shared catalog, atomic with the table).
- **Read-replica mode:** a startup flag (`--read-replica` / no `--kafka-*`) that builds the catalog **from Iceberg** (list owned tables, hydrate `TableMetadata` from the properties + `committed_segment_ids`) instead of `catalog.json`. The planner serves the owned Iceberg star-tree (already wired in 4a); there is no mutable tier and no local-tail. Local disk holds only the cached star-tree artifact (already a cache in 4a).
- **Scope:** read-only; committed cold tier only; single ingest-writer still owns writes. No B2/B4 needed.
- **Test:** a second `SessionContext` built purely from the shared Iceberg (no `catalog.json`) answers a `GROUP BY` over committed data via the star-tree, matching the writer node. Container e2e (extends the 4a harness with a "replica" engine that loads configs from Iceberg).

### 5b — Catalog-driven recovery (watermark replaces `offsets.json`)
Make the **writer's** resume point shared-store-driven: seed per-partition Kafka offsets from `IcebergSink::current_watermark` (the seam exists, `recovery.rs:367`/`:382`) instead of local `offsets.json`. A writer can then recover its hot tier from Kafka + Iceberg alone — a prerequisite for failover and for dropping `offsets.json` as local state. Mechanical; low-risk. (Keep `offsets.json` as a fast-path cache initially.)

### 5c — Shared owned-segment index artifacts (B3)
Write owned-segment index sidecars (star-tree/inverted/range/bloom) **and** validity bitmaps to the shared index store (generalize the Phase-2 index store to owned local segments), bound via the **Phase-1 `IndexCatalog`** (which was built for exactly this — snapshot/data-file → artifact binding). Then any node can fetch a segment's indexes from the shared store; the local copy becomes a cache. Required for (II) and for read replicas to serve the *uncommitted local-tail* with indexes (if we ever want replicas to see fresh-but-unindexed data — likely not; replicas stay committed-only).

### 5d — Authoritative segment list + OCC (B2)
Replace last-writer-wins `catalog.json` with a concurrency-controlled authoritative segment list. **Decision B:** (i) make **Iceberg the authoritative segment list** (committed set from snapshots + a small shared store for the uncommitted tail) with Iceberg's snapshot OCC, or (ii) add CAS/lease versioning to a shared catalog object. *Lean (i)* — Iceberg already does OCC on commits; the uncommitted tail is per-writer-partition and need not be globally shared if partitions are owned (5e). This is where `catalog.json` stops being source of truth.

### 5e — Partition ownership / multi-writer (B4)
Assign Kafka partitions across nodes. **Decision C:** (i) real Kafka **consumer-group `subscribe()`** (let librdkafka rebalance — replaces the manual `assign()`), or (ii) an external ownership table (lease per `(table, partition)` in the shared store). *Lean (i)* for the common case (Kafka-native, no new coordinator); (ii) if we need ownership independent of Kafka. With partition ownership, each writer owns a disjoint partition set → its uncommitted tail + segment writes never conflict with another's, and 5d's OCC only arbitrates the rare overlap (rebalance handoff).

**Dependency graph:** 5a (read replica) is independent and first. 5b is independent/mechanical. (II) = 5c → 5d → 5e, in that order, is the multi-writer track.

---

## 4. The big decisions for Jason (flag, don't silently resolve)

- **A. Config store = Iceberg table properties** (recommended) vs a separate FlareDB config object. Properties keep one shared catalog and are atomic with the table; the cost is JSON-in-properties (fine for KB-scale config). Confirm?
- **B. Authoritative segment list = Iceberg snapshots + OCC** (recommended) vs a CAS-versioned shared catalog object. The former reuses Iceberg's commit OCC and aligns with "Iceberg is the catalog"; it makes the uncommitted-tail story per-writer-partition. Confirm direction (detailed in 5d when we get there)?
- **C. Partition assignment = Kafka consumer-group `subscribe`** (recommended) vs an external lease table. `subscribe` is Kafka-native rebalancing; the lease table is engine-controlled but a new coordinator. Confirm direction (5e)?
- **D. Read-replica scope** — committed cold tier **only** (recommended: replicas never ingest, never see the uncommitted tail/hot data). A "real-time read replica" (sees hot data) would need the mutable tier shared/streamed — out of scope; replicas trade freshness for statelessness. OK?
- **E. Sequencing** — ship **5a (cold read replica) first** as the headline "scales later" proof, then 5b, then the (II) track (5c→5d→5e) as a separate, larger effort. Or prioritize multi-writer? Recommend read-replica-first.

---

## 5. Recommendation & first increment

**Recommendation: 5a — the cold read replica — first.** It is the marquee differentiator, the lowest-new-machinery path (only B1/shared-configs is genuinely new; cold data + cold star-tree are already shared from Phases 3/4), read-only (no B2/B4 distributed-systems risk), and container-testable by building a second engine purely from the shared Iceberg. It proves "spin up a node, query terabytes in S3" — the ScyllaDB story — without the multi-writer hard parts.

Concretely, 5a is:
1. **Persist table configs to Iceberg table properties** (write on config change via `UpdatePropertiesAction`; backfill on first sink commit). New: a `flaredb.config.*` property schema + a serializer (the `TableMetadataDef` JSON already exists — reuse it).
2. **Hydrate a `TableMetadata` from Iceberg** (read properties + `committed_segment_ids` → an in-memory catalog) — a `Catalog::from_iceberg(sink)` constructor that needs no local `catalog.json`.
3. **Read-replica startup** (`--read-replica`): build the engine from the hydrated catalog + the registry pointed at the shared index store + the owned catalog registered; serve committed cold queries via the existing 4a planner path; **no ingestion, no mutable tier**.
4. **Container e2e:** writer commits + builds an owned star-tree; a *separate* replica engine (own temp dir, no `catalog.json`) loads everything from Iceberg and answers the same `GROUP BY` with identical results.

The multi-writer track (5c→5d→5e) is the genuinely distributed phase and should be its own design pass once 5a lands — it's where `catalog.json` finally dies and OCC/partition-ownership enter.

---

## 6. Non-goals / risks

- **Non-goal (this phase): real-time read replicas.** Replicas serve committed cold data; they do not see the hot/uncommitted tier (Decision D). Sub-second freshness stays on the writer.
- **Non-goal: the index-spec migration (Phase 6).** 5c uses our blob format in the shared store, bound via `IndexCatalog`; converting to Iceberg's secondary-index spec is Phase 6.
- **Risk: config drift.** Two writers editing configs (multi-writer) need OCC on properties too — deferred to the (II) track; in 5a there is still a single writer.
- **Risk: Iceberg-as-config-store coupling.** Configs now depend on the Iceberg catalog being reachable — consistent with the Phase-5 model (Iceberg *is* the catalog), but a real shift from `catalog.json`. Acceptable under the stated goal.
