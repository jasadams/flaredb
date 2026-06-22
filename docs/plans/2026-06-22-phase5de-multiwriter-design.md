# Phase 5c/5d/5e: Multi-Writer Ingestion (the distributed track)

**Date:** 2026-06-22
**Status:** Design — pre-implementation, **awaiting Jason's review**. No code yet.
**Parent:** `2026-06-22-phase5-stateless-compute-design.md` (decomposition + approved decisions A–E);
`2026-06-20-pinot-on-iceberg-target-architecture.md` (north star + Open decisions).
**Builds on (all DONE+VERIFIED):** Phase 3 (seal→Iceberg commit + watermark), Phase 4a (hybrid hot∪cold),
Phase 5a (stateless cold **read** replica; shared configs as Iceberg table properties), Phase 5b
(catalog-driven recovery — resume offsets merged from `IcebergSink::current_watermark`).
**Branch:** `pinot-on-iceberg` worktree (main stays PRISTINE).
**Absorbs:** Phase 4b (drop the a1 2×-S3 duplication — `2026-06-22-phase4b-drop-duplication-design.md`).

> **The goal.** Run the *same binary* as **multiple ingest-writers** against one Iceberg catalog, each
> owning a disjoint slice of Kafka partitions, with **no central coordinator** and **no clobbering**. The
> read-replica half of "stateless multi-binary" already shipped (5a); this is the genuinely-distributed
> half. It is decomposed into **5c → 5d → 5e** (strict dependency order) and is the phase where
> `catalog.json` finally stops being a source of truth.

---

## 1. What is already shared (and what is NOT) — the precise gap

By the end of 5a/5b, three of the four blocks from the Phase-5 gap map are addressed for the *committed
cold* path:

| Block | State after 5a/5b | Still blocking multi-WRITER? |
|---|---|---|
| **B1 — table configs** | ✅ shared as Iceberg table properties (5a) | No |
| **B2 — authoritative segment list + concurrency** | ⚠️ **partial.** The *committed* set is already in Iceberg snapshots with OCC (see §2); the *uncommitted local-tail* is only in `catalog.json`, and `catalog.json` writes are whole-file last-writer-wins | **YES → 5d** |
| **B3 — owned-segment index sidecars + validity bitmaps** | ❌ local-disk only (`flush.rs`); the Phase-2 shared index store covers only *foreign-Iceberg-table* star-trees, not owned local segments | **YES → 5c** |
| **B4 — partition / consumer coordination** | ❌ single node owns all partitions via manual `assign()`; no group rebalance | **YES → 5e** |

The reframe from the Phase-5 doc holds: **stateless reads needed only B1; multi-writer needs B3 + B2 + B4,
in that order** (you cannot make a writer's segments authoritative-and-shared (5d) until that writer's
*indexes* are also shared (5c), and you cannot safely split partitions across writers (5e) until the
segment list they both append to is concurrency-controlled (5d)).

---

## 2. The load-bearing discovery: **Iceberg already gives us the committed list + OCC**

This reframes 5d from "build a concurrency-controlled segment store" to "**retry on conflict + demote
`catalog.json`**." Grounded in the current code:

- **Committed segment list is in Iceberg.** `IcebergSink::committed_segment_ids(table)`
  (`iceberg_sink.rs:363`) reconstructs the full committed set by scanning every snapshot summary's
  `flaredb.segment_id` property. Membership is per-segment-id, robust to non-contiguous commits. The
  hybrid planner (4a) and the read replica (5a) already treat this as truth for the cold tier.
- **OCC is already in the commit.** `commit_segment` (`iceberg_sink.rs:284`) does
  `Transaction::new(&tbl)` (captures the table's *base* snapshot) → `fast_append().add_data_files(...)`
  → `.commit(catalog)`. Iceberg's commit protocol rejects the append if the table's current snapshot
  moved since `tbl` was loaded (a concurrent writer committed first). The doc comment already says *"incl.
  OCC conflicts — the caller may retry."*
- **Idempotency is already in place.** `commit_segment` early-returns `Ok(None)` if
  `snapshot_id_for_segment(&tbl, segment_id)` is already present — so a retry after a conflict (or a crash)
  never double-appends. Segment ids are deterministic `{table}__p{part}__o{offset}`.

**What's missing for 5d:** (a) `commit_segment` surfaces the conflict instead of refreshing-and-retrying;
(b) `catalog.json` is still consulted as truth for the committed set on the *write* side (reconciliation,
retention, compaction, recovery all read `table.segments()`); (c) retention/compaction *mutate* the
segment list and have no OCC story.

**What's missing for 5e:** the ingestion task model bakes a single partition + start-offset into each
consumer via `assign()` (`task.rs:430-457`), so partitions are statically owned by one process. There is
no group rebalance.

---

## 3. Target ownership model (after 5c+5d+5e)

| Concern | Source of truth | Notes |
|---|---|---|
| Table schema + configs | **Iceberg table properties** (5a) | already shared |
| **Committed** segment set | **Iceberg snapshots** (OCC) | `committed_segment_ids`; 5d makes the write side trust this, not `catalog.json` |
| Owned-segment **indexes + validity bitmaps** | **shared index store**, bound via Phase-1 `IndexCatalog` (5c) | local disk = cache |
| Kafka resume watermark | **Iceberg snapshot summary** (5b) | per-partition `(part, offset)` |
| Partition ownership | **Kafka consumer group** (5e) | exclusive per partition within the group |
| **Uncommitted** hot tail (mutable segments) | **per-writer, in-memory + local** | NOT globally shared; lost on crash, re-consumed from the watermark (correct, no loss) |
| `catalog.json` | **per-writer local cache** | of the uncommitted tail + a query convenience; no longer authoritative; rebuildable from Iceberg + Kafka |

**The key invariant that makes this safe:** a Kafka consumer group gives **exclusive partition ownership**
— each partition is consumed by exactly one writer at a time. Therefore two writers never produce a segment
for the same `(table, partition)` simultaneously, so deterministic segment ids
`{table}__p{part}__o{offset}` **never collide across writers**, and OCC only ever has to arbitrate the rare
*rebalance-handoff* overlap, not steady-state contention.

---

## 4. Phase 5c — shared owned-segment index artifacts (the prerequisite)

**Goal:** owned-segment index sidecars (`startree.idx`, `inverted.idx`, `range_*.idx`) **and** validity
bitmaps (`valid_docs.bitmap`) are written to the **shared index store** (generalizing the Phase-2 store
from foreign-Iceberg-table star-trees to owned local segments), bound via the **Phase-1 `IndexCatalog`**
(built for exactly this: snapshot/data-file → artifact binding). The local copy becomes a cache.

**Why it must come first:** in multi-writer, writer B may take over a partition that writer A sealed
(rebalance/failover). B has the Parquet (S3, via Iceberg) but is **missing A's owned-segment indexes +
bitmaps** — today those never leave A's local disk. Upsert correctness in particular depends on the
validity bitmap. So the indexes a writer produces must be visible to every other writer **before** we let
the segment list be shared-authoritative (5d) or partitions move (5e).

**Shape (detail deferred to a 5c sub-design):**
- On flush, after building each owned-segment index, upload the artifact to the shared index store keyed by
  `(table, segment_id)` (the segment id already encodes partition+offset and is the Iceberg data-file
  name), and record the binding via `IndexCatalog` (snapshot-id from the seal commit).
- Validity bitmaps become **immutable, versioned blobs** in the shared store (an upsert that invalidates a
  row writes a *new* bitmap version bound to the snapshot that introduced the change) — this aligns with
  Open Decision 6 (in-place `valid_docs.bitmap` mutation → immutable deletion-vector blobs + catalog swap).
  *This is the subtle part of 5c and deserves its own design pass; flag for Jason.*
- A fresh/failover writer fetches a segment's indexes from the shared store on demand (same
  `discover_ready_artifact` pattern 5a uses for the owned star-tree), local disk as a read-through cache.

**5c is also what unblocks Phase 4b** (drop the a1 2×-S3 duplication): once owned indexes are shared and a
segment's committed data is fully servable from Iceberg + the shared index store, the writer can stop
keeping its own `tables/…` Parquet copy and add an `IcebergScanSegment` for committed-but-not-star-tree'd
reads. 4b rides on 5c+5d (see §7).

---

## 5. Phase 5d — Iceberg as the authoritative segment list + OCC

**Goal:** `catalog.json` stops being the source of truth for the **committed** segment set. The committed
set is read from Iceberg snapshots; concurrent commits are arbitrated by Iceberg OCC with refresh-and-retry.
`catalog.json` is demoted to a per-writer local cache of the **uncommitted tail** (and a query convenience).

### 5d.1 Retry-on-conflict in the seal→commit path

Today `commit_segment` surfaces an OCC conflict to the (best-effort) caller, which logs and relies on
startup reconciliation. Under multi-writer, conflicts become a **normal steady-state event** (two writers
appending to the same table concurrently), so the commit must **refresh + retry**:

```
loop (bounded, e.g. ≤ N attempts with small jitter backoff):
    tbl = catalog.load_table(ident)            // refresh: re-capture the current snapshot
    if snapshot_id_for_segment(tbl, segment_id).is_some():
        return AlreadyCommitted               // idempotent — another attempt/writer won; we're done
    data_files = (write once, reuse across retries — the Parquet is content-addressed by segment_id)
    tx = Transaction::new(&tbl)
    match tx.fast_append().add_data_files(...).commit(catalog):
        Ok  -> return Committed(snapshot_id)
        Err(conflict) -> continue             // someone else committed; reload + retry
        Err(other)    -> return Err
```

- **Idempotency makes retry free of double-writes** (the `snapshot_id_for_segment` guard + the
  content-addressed data-file name keyed on `segment_id`).
- **MUST-VERIFY before coding:** how `iceberg-rust @ b4c73df` `Transaction::commit` reports a conflict —
  does it (a) auto-refresh-and-retry internally, or (b) surface a typed `CommitFailed`/conflict error we
  match on? This determines whether 5d.1 is "write a retry loop" or "iceberg-rust already does it; just
  stop treating the error as fatal." **Spike this against the cloned `main` first.** (Decision D1.)

### 5d.2 Demote `catalog.json` to a cache; Iceberg is authoritative for committed

Concretely, change the *write-side* consumers that currently read `table.segments()` as truth:

- **Reconciliation (Phase 3):** already exists to push locally-sealed-but-uncommitted segments into
  Iceberg. Under 5d its role sharpens: it reconciles **this writer's own uncommitted tail**, not "the
  catalog." No change to the core; it just stops being the only safety net once commits retry inline.
- **Recovery (5b):** already seeds resume offsets from the Iceberg watermark. Under 5d, a writer rebuilds
  its served committed set from **Iceberg** (`committed_segment_ids` + the cold star-tree, exactly as the
  5a read replica does) and only keeps its own uncommitted tail locally. `catalog.json` becomes a
  fast-path cache, not the authority. (This is the natural convergence of 5a's `hydrate_replica_catalog`
  with the writer path.)
- **Retention & compaction — the sharp edge.** These *mutate* the segment list (delete expired segments;
  merge small segments). Today they edit `catalog.json` + local files. Under "Iceberg is authoritative"
  they must become **Iceberg operations with OCC**:
  - Retention = an Iceberg snapshot that *removes* data files (a delete/overwrite commit) — but
    `iceberg-rust @ b4c73df` has **no delete-commit API** (the same blocker as Phase 2b MoR — `fast_append`
    rejects non-`Data`; no `RowDelta`). **So retention/compaction-as-Iceberg-commits are dep-blocked.**
  - **Recommendation (Decision D2):** scope 5d to the **append + read-authoritative** path and **defer
    segment *removal* (retention/compaction) to when the delete-commit API lands** (tracked by upstream
    #2203/#2678 — the same bump that unblocks the Phase 2b live MoR e2e). Until then, retention/compaction
    remain **single-writer-only operations** (a designated "maintenance owner," or simply disabled in
    multi-writer mode with a loud config error — no silent degradation). Flag this hard for Jason: it means
    5d ships multi-writer *ingest* but not multi-writer *compaction/retention*.

### 5d.3 What does NOT need to change

- **Reads.** The committed cold tier is already Iceberg-driven (4a hybrid split, 5a replica). The hot tail
  is per-writer and served locally as today. No reader change.
- **Segment id determinism.** Unchanged; the Kafka-exclusive-ownership invariant (§3) guarantees no
  cross-writer id collision.

### 5d Decisions for Jason
- **D1.** Verify iceberg-rust commit-conflict semantics (auto-retry vs surfaced error) — drives the retry
  loop. *(spike first)*
- **D2.** Defer multi-writer retention/compaction (segment removal) until the Iceberg delete-commit API
  lands; ship 5d as append-authoritative + single-writer maintenance. Confirm?
- **D3.** Keep `catalog.json` as a local cache (recommended — fast restart, zero-dep local mode still
  works) vs delete it entirely once Iceberg is authoritative. Recommend **keep as cache**.

---

## 6. Phase 5e — partition ownership / multi-writer ingest

**Goal:** assign Kafka partitions across writer nodes with no central coordinator, so each partition is
ingested by exactly one writer and writers scale horizontally.

### 6.1 The model shift: `assign()` → `subscribe()`

Today (`task.rs:400-457`): per partition, create a `StreamConsumer`, build a `TopicPartitionList` with the
single partition + start-offset baked in, and `assign()`. One `IngestionTask` (and one `MutableSegment`)
per partition; `start_ingestion_pipeline` (`recovery.rs`) fetches `partition_count` and spawns the full
0..N set on the one node. `assign()` **bypasses the group coordinator** — every node with `assign()` would
consume *all* partitions and write conflicting segments.

Target (Decision C, approved): **`subscribe(&[topic])`** with the same `group.id` across nodes. librdkafka's
group coordinator then distributes partitions across the subscribed consumers and **rebalances** on
join/leave. This is Kafka-native, needs no new coordinator, and gives exclusive partition ownership for
free.

**The restructuring this forces** (the real work of 5e):

1. **Dynamic partition set.** A subscribed consumer owns a *changing* subset of partitions, learned via
   **rebalance callbacks** (`rebalance` / `pre_rebalance` / `post_rebalance` on a `ConsumerContext`), not a
   static `0..N`. The per-partition `MutableSegment` map must be built/torn-down on assign/revoke, not
   up-front.
2. **Offset seeding moves into the assign callback.** Today the start-offset is baked into `assign()`. With
   `subscribe()`, on each **partition-assigned** callback the writer must `seek()` that partition to its
   resume offset. **This is where 5b becomes load-bearing:** the resume offset for a *freshly-assigned*
   partition must come from the **shared Iceberg watermark** (the previous owner's last commit) merged with
   any local cache — `merge_resume_offsets` (5b) generalizes from "startup" to "per-partition-on-assign."
   A node that never owned partition *p* has no local `offsets.json` for it; the Iceberg watermark is the
   only correct source. *(This validates the 5b design choice to seed from the watermark.)*
3. **Revoke = drop the uncommitted tail for that partition.** On **partition-revoked**, the writer's
   in-flight (un-sealed) mutable segment for that partition is discarded (NOT committed — a half-segment is
   not a unit of durability). The new owner re-consumes from the last committed watermark. **No data loss**
   (committed data is in Iceberg; un-sealed data is re-read from Kafka), at the cost of re-processing the
   un-sealed slice — acceptable and consistent with crash-recovery semantics. *Optionally* (future) flush
   on revoke to reduce re-work; not for the first cut (flushing on a revoke deadline races the rebalance
   timeout — risky; defer).

### 6.2 Why OCC (5d) and exclusive ownership (5e) compose cleanly

Within a stable group generation, partition ownership is exclusive → no two writers seal the same
`(table, partition)` → no segment-id collision and no commit conflict *for that partition*. Commit
conflicts (5d.1) arise only because **multiple partitions of the same table** commit to the same Iceberg
table concurrently (different writers, different partitions, same table) — these are genuine concurrent
appends that OCC + retry handles. The **rebalance handoff window** (brief dual-ownership during a
generation change) is the only moment two writers might attempt the same segment id; the
`snapshot_id_for_segment` idempotency guard (5d) makes that a safe no-op (second writer sees it committed
and skips).

### 6.3 Open questions / risks (flag for Jason — do NOT silently resolve)

- **E1. Rebalance during flush.** A partition can be revoked mid-flush. Need a clean "finish-or-abandon the
  current seal before releasing the partition" story. Leaning: abandon (drop in-memory; re-consume) — the
  simplest correct option — but it interacts with the rebalance timeout. Spike with a real broker.
- **E2. `partition_count` assumptions.** `start_ingestion_pipeline` currently fetches a fixed
  `partition_count` and pre-creates segments. With `subscribe`, that whole pre-creation loop is replaced by
  callback-driven creation. This is a non-trivial rewrite of the ingestion bootstrap, not a tweak — call it
  out in the 5e sub-design.
- **E3. Cooperative vs eager rebalancing.** librdkafka supports cooperative-sticky (incremental, fewer
  stop-the-world pauses) vs eager (revoke-all-then-reassign). Cooperative is better for steady ingest but
  changes the callback contract. Recommend cooperative-sticky; verify rdkafka support at our pinned
  version.
- **E4. Maintenance ownership (ties to D2).** Retention/compaction (single-writer until the delete-commit
  API lands) needs a designated owner. Options: a fixed "maintenance node" flag, or a lightweight lease.
  Smallest-thing-that-works: a `--maintenance` flag (one node), loudly mutually-exclusive with the rest.

### 6.4 Alternative considered (and why not, yet)
**External ownership/lease table** (lease per `(table, partition)` in the shared store) — engine-controlled,
independent of Kafka, but it's a **new coordinator** to build, test, and operate (lease renewal, fencing,
expiry). Kafka's group coordinator already solves exactly this and is battle-tested. **Recommend `subscribe`
(Decision C);** revisit a lease table only if we need ownership decoupled from Kafka (e.g. non-Kafka
sources), which is out of scope.

---

## 7. Dependency order, sequencing, and what folds in

```
5c (shared owned indexes + bitmaps via IndexCatalog)
   └─ 5d (Iceberg-authoritative committed list + OCC retry; catalog.json → cache)
        └─ 5e (Kafka subscribe + rebalance-driven partition ownership)
             └─ 4b (drop a1 2×-S3 copy + add IcebergScanSegment)   ← folds in here
```

- **Strict order.** 5c before 5d (shared indexes before shared segment authority); 5d before 5e (OCC before
  partitions move). 4b last (it needs committed data fully servable from Iceberg+shared-indexes, which is
  exactly 5c+5d).
- **Each sub-phase ships independently** behind the existing gates: 5c is invisible to single-writer
  behavior (just also-uploads); 5d's retry loop is a no-op when there's one writer; 5e is gated on a
  multi-writer mode flag and falls back to today's `assign()` path when off.
- **Suggested implementation order with its own sub-design per step.** This doc is the *track* design; each
  of 5c, 5d, 5e warrants a focused sub-design before coding (especially 5c's immutable-bitmap model and
  5e's rebalance rewrite). Recommend writing the **5c sub-design next**, since it's the prerequisite and the
  immutable-bitmap question (Open Decision 6) is the gnarliest unresolved piece.

---

## 8. Testability plan (contract-test-first, per the project rule)

- **5c.** Container-free: build an owned-segment star-tree/inverted/bitmap, upload to an in-memory shared
  store (`object_storage` `memory://`), then a *fresh* registry/`IndexCatalog` (no local sidecars)
  `discover`s and serves from the shared store — assert the query uses the index path
  (`QUERY_STATS.path`), not just correct results. Live container e2e: writer A seals+indexes, writer B
  (fresh temp dir) serves A's segment from the shared store.
- **5d.** Container-free unit test of the retry loop against a `MemoryCatalog`: two `commit_segment` calls
  racing the same table (different segment ids) both succeed after retry; same segment id is idempotent.
  Live e2e: two concurrent writers committing to one Iceberg table interleave without loss or duplication
  (assert `committed_segment_ids` == union, snapshot count == #segments).
- **5e.** **Needs a real broker** (Redpanda/Kafka testcontainer) — `assign()`/`subscribe()` rebalance
  semantics can't be faked. Contract: two writers `subscribe` to a 4-partition topic in one group → each
  ends up owning a disjoint subset (assert via partition→writer map); kill one → the other takes over all 4
  and resumes each from the **Iceberg watermark** (assert no gap, no dup). This is the headline
  multi-writer proof and **I (not a subagent) must run it live.**

---

## 9. Summary of decisions requested from Jason

| # | Decision | Recommendation |
|---|---|---|
| D1 | iceberg-rust commit-conflict semantics — spike before coding 5d | Spike against cloned `main` first |
| D2 | Defer multi-writer retention/compaction (segment removal) until the Iceberg delete-commit API lands; ship 5d append-authoritative + single-writer maintenance | **Defer** — flag the limitation |
| D3 | Keep `catalog.json` as a local cache vs delete it | **Keep as cache** |
| C / E-track | Partition ownership via Kafka `subscribe` (vs external lease table) | **`subscribe`** (already approved as Decision C) |
| E1/E3 | Rebalance-during-flush = abandon-and-re-consume; cooperative-sticky rebalancing | Abandon; cooperative-sticky (verify rdkafka support) |
| E4 | Single maintenance owner via a `--maintenance` flag | Smallest-thing-that-works flag |
| Seq | Write the **5c sub-design next** (prerequisite; immutable-bitmap model is the gnarliest open piece) | Yes |

**Non-goals (this track):** multi-writer retention/compaction (D2, dep-blocked); the Phase-6 index-spec
migration; non-Kafka sources; cross-region. **The product win at the end of 5e:** *start the same binary on
more nodes, point them at one Iceberg catalog and one Kafka group, and ingest scales out with no
coordinator* — the ScyllaDB story, completed.
