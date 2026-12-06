# Back to Basics: Paring FlareDB to a Clean Core

**Date:** 2026-12-05
**Status:** Approved direction; phases not started
**Base commit:** `b64066f` (`origin/main`)
**Builds on:** `2026-06-20-pinot-on-iceberg-target-architecture.md` (still the north star)

## Why

FlareDB's thesis is simple: DataFusion and Parquet give raw processing speed, and we add
indexes and caches on top only where they pay, the way Apache Pinot does. Pinot is the
model engine.

The code no longer reflects that. Jason, the only maintainer, cannot hold the engine in
his head or change it safely, because most of the code is generic machinery that
DataFusion, Arrow or Iceberg already provide, or a second and third way of doing the same
thing. He would know this work succeeded when:

- a query has one route through the engine that he can explain in a paragraph;
- every module is either a Pinot-style feature or thin glue to a standard library;
- adding a new index type means implementing one small interface, with no edits to the
  planner, catalog or compaction.

## What the audit found

Measured at `b64066f`. Line splits between production and inline tests are approximate.

| Area | Finding |
|---|---|
| Size | `src/` is 127k lines: about 70k production, 57k inline tests. `tests/` is a further 33k. |
| Seal modes | Three coexist, selected implicitly by which flags are set: local Parquet, S3 without Iceberg, and single-write Iceberg. |
| Catalogs | Local `catalog.json` is the serving catalog in every mode, alongside the Iceberg REST catalog, `ManifestIndexCatalog`, `IcebergStarTreeRegistry`, `offsets.json` and shared-validity pointer blobs. |
| Maintenance | Compaction (4.9k lines) and retention are switched off in the Iceberg mode. |
| Pre-aggregation | Three paths: local star-tree, Iceberg star-tree, and `cube_index`, which no production path enables. |
| Aggregation | Aggregates leave DataFusion: a string-typed `AggregationRequest`, nested `SessionContext`s, and a hand-written `reaggregate` redo the final aggregate. |
| Special cases | Count-star rewrites for upsert, inverted and range; a fallback ladder for hybrid splits; 79 "fallback" branches in production code. |
| October additions | About 19k production lines: a byte-credit memory ledger (only ingestion wired), "managed" column buffers replacing Arrow builders, a reader-lifetime clock threaded through 31 files, a file-retirement journal that is off by default, and a try-lock-and-retry snapshot fence. |
| Vendored code | A patched copy of `iceberg-rust` (296 files, 132k lines) carried for reader hooks. |
| Hygiene | 7 bench binaries in `src/bin`, acceptance-test files and numbered fail-points inside `src/`, 196 ticket references in code, 135 lint suppressions. |
| Sound core | Star-tree builder, format and traversal; inverted, range and bloom indexes; HLL; the upsert manager; Kafka deserialisation and transforms. |

## Principles

1. **DataFusion does the generic work.** Scans, filters, joins, final aggregation, sort,
   TopK, limit, memory accounting and cancellation belong to DataFusion. We do not
   reimplement them and we do not route around them.
2. **Our code is Pinot's code.** Mutable segments, sealing, star-tree, inverted, range and
   bloom indexes, upsert validity, and the caches that make those fast.
3. **One way to do each thing.** One seal path, one catalog, one table provider per table,
   one pre-aggregation index.
4. **General, never query-shaped.** No rule that matches a dashboard query. A pruning or
   rewrite rule must be stated in terms of plan properties.
5. **Delete before adding.** A phase is judged first by what it removes.
6. **The index must be used.** `tests/query_path_e2e.rs` stays the contract; a change that
   keeps results correct but drops an index path has failed.
7. **Storage, local execution and coordination stay separate** (`AGENTS.md`).
8. **No backward compatibility.** Nothing runs in production (confirmed by Jason
   2026-12-05). On-disk formats, `catalog.json`, table configuration and CLI flags change
   freely; no migration code, legacy readers or compatibility switches. Existing legacy
   handling (for example the old transform enum format and legacy star-tree artifact
   semantics) is deleted, not preserved.

## Target architecture

```
              SQL  (HTTP · Flight SQL · REPL)
                         |
                 one SessionContext            built by one function
                         |
        DataFusion logical + physical planning
           |                              |
   StarTreeRule (logical)          FlareTable::scan (TableProvider)
   Aggregate -> StarTreeSource        |
   emitting partial state             +-- prune: stats, bloom, inverted, range, validity
           |                          +-- DataSourceExec over Parquet (row selection)
           |                          +-- MutableExec over the hot tier
           +-----------+--------------+
                       |
            DataFusion Final AggregateExec, Sort, TopK, Limit
                       |
   ------------------------------------------------------------------
   storage:  TableSnapshot = Arc<[sealed segments]> + mutable view
             SegmentStore (Iceberg)  ·  IndexStore (sidecar blobs)
             UpsertManager + one validity store
   ingest:   Kafka connector -> RecordBatch write interface -> seal
```

### Interfaces

Four small interfaces carry the design. Names are provisional.

- **`TableSnapshot`**: an immutable, cheaply cloned view of one table: the sealed segment
  list, the mutable segment view and the validity version. Writers publish a new snapshot
  with an atomic pointer swap. A query takes one snapshot at planning time and holds it
  for its lifetime. This replaces the publication fence, generation rechecks and retry.
- **`SegmentStore`**: list, read and append sealed segments, and stamp the Kafka offset
  watermark. One implementation, backed by Iceberg.
- **`SegmentIndex`**: one interface per index family, with two capabilities:
  `prune(predicates) -> RowSelection | SkipSegment | NoOpinion` for filter indexes, and
  `partial_aggregate(request) -> RecordBatch of partial state` for the star-tree. Bound to
  a segment through the existing `IndexCatalog` idea, reduced to what one implementation
  needs.
- **Write interface**: `write(RecordBatch) -> ack` with explicit backpressure, flush and
  shutdown. The Kafka connector is one caller; tests are another.

### Query path

- **Non-aggregate queries** go through `FlareTable::scan`, which prunes per segment and
  returns standard Parquet scans plus a hot-tier scan. This already exists as
  `SegmentTable` and `MutableTableProvider`; they merge into one provider.
- **Aggregate queries** are rewritten by one logical rule only when a star-tree covers
  the request. The rule swaps the scan for a source that emits partial-aggregate state
  for covered segments and a normal scan for the rest. DataFusion's own final aggregate
  merges both. HLL travels as the state of the existing `DistinctCountHllUdaf`.
- **Removed as a consequence:** `reaggregate` and its accumulators, the nested sessions,
  the string request format and its round trip back to `Expr`, `SnapshotScanTable`, the
  upsert-aggregate reroute, and the separate count-star rewrites. Upsert validity becomes
  a row selection on the scan, which is where it already works for `SELECT *`.

### Storage

- **Sealed data lives once, in Iceberg.** Sealing a segment is an Iceberg append. The
  local-Parquet and S3-without-Iceberg seal modes are deleted.
- **`catalog.json` stops being a catalog.** Table configuration moves to Iceberg table
  properties, where the sink already writes it. Anything left is a local cache that can be
  rebuilt.
- **Indexes stay sidecar blobs**, local or in the index store, keyed by Iceberg snapshot
  and data file. They are rebuildable from ground truth.
- **File lifetime** is Iceberg's snapshot model: a query pins a snapshot, and files are
  removed only by snapshot expiry. The hardlink generations, lease operator and retirement
  journal go.

### Ingestion

- `MutableSegment` holds Arrow builders, the forward index needed for upsert, and
  validity. Its private aggregation planner and the managed buffers go; the hot tier is
  scanned by DataFusion like any other source.
- Memory is bounded by reserving against the session's DataFusion `MemoryPool` using
  Arrow's own size reporting, with flush or backpressure on refusal.

### Caches

| Cache | Decision |
|---|---|
| Parquet footers | DataFusion's `FileMetadataCache`, subject to the check below |
| Index blobs (star-tree, inverted, range, bloom) | Keep the byte-bounded LRU |
| Decoded columns | Keep, charged to the shared memory pool |
| Object-store clients, Iceberg snapshot TTL | Keep; small |

### Crates

Split last, once the code is small:

- `flaredb-engine`: storage, indexes, table provider, optimizer rule, write interface.
- `flaredb-kafka`: the `rdkafka` connector. The engine builds without it.
- `flaredb-server`: CLI, HTTP, Flight SQL, REPL, wiring. Still one binary.

## Phases

Each phase is one or more PRs from a worktree on fresh `origin/main`. Every phase ends
with the full suite passing and the index-path assertions intact.

### Phase 0: Freeze and baseline

Trakkt project "FlareDB Back to Basics".

- Housekeeping (Jason, not ticketed): fast-forward local `main`; stop scheduled agent
  loops; list the 46 extra worktrees and remove those with no unmerged work.
- FLA-194: committed physical-plan snapshots for the query-path corpus, so Phase 1 PRs
  prove "no plan changed" in `cargo test`.
- FLA-200: release-mode benchmark and `EXPLAIN` baseline on the frozen local dataset,
  with the Iceberg sink enabled.
- FLA-195 to 199: one ticket per "To verify" question below, each recording its answer in
  this document.

Done when: one checkout, one baseline, and every open question below has an answer.

### Phase 1: Remove dead weight (no behaviour change)

- Delete `cube_index` and its wiring in `query_exec.rs`, `parquet_segment.rs`, the
  `Segment` trait and tests.
- Move or delete `src/bin/*` benchmarks and `examples/`; delete stranded-ticket and
  reclamation scripts and workflow, `benchmark-native-polling.py`, stale `deploy/local-*`.
- Delete unused code: `OrFilter`, `extract_eq_predicates`, `load_parquet_metadata`,
  `delete_prefix`, dual-write remnants, `local_tail_segments`.
- Remove numbered fail-points and thread-local test hooks from production code; move
  `*_acceptance.rs` out of `src/`.
- One session-builder function shared by `main.rs`, `read_replica.rs` and tests.
- Rewrite `docs/ARCHITECTURE.md` to describe what exists; archive superseded plans.

Done when: about 8-10k lines are gone and no query plan in the baseline has changed.

### Phase 2: One storage path

- Delete the local and S3-only seal branches in `flush.rs`, `task.rs` and `recovery.rs`,
  and the `LOAD` writer's separate path.
- Reduce `catalog.rs` to table configuration and a rebuildable cache; drop the per-index
  mutator families and startup disk repair.
- Collapse the two validity stores into one.
- Provide a catalog for laptop and test use (see open decisions) so Iceberg end-to-end
  tests run by default instead of `#[ignore]`.

Done when: there is one seal function, and the Iceberg path has default-run end-to-end
coverage including restart.

### Phase 3: Replace the October machinery

- Memory: DataFusion `MemoryPool` reservations for ingestion; delete `memory_budget.rs`,
  `memory_config*`, the detector and `ingestion/managed_*`.
- Deadlines: one timeout and cancellation at the HTTP and Flight entry points; delete
  `read_lifetime.rs`, `deadline_storage.rs` and `LifetimeExec`.
- Snapshots: introduce `TableSnapshot` with atomic swap; delete the publication fence,
  `managed_query.rs` and the `*_unfenced` API family.
- File lifetime: pin Iceberg snapshots; delete `reader_retirement.rs`, `owned_recovery.rs`,
  `owned_retirement.rs` and most of `file_lifetime.rs`.
- Re-evaluate the vendored `iceberg-rust` patch once its hooks have fewer callers.

Done when: a concurrent ingest-and-query test shows no double count, no dip and no retry
error, and ingestion memory stays within the configured pool under load.

### Phase 4: One query path

- Merge `SegmentTable` and `MutableTableProvider` into one provider over `TableSnapshot`.
- Introduce `SegmentIndex`; move stats, bloom, inverted and range pruning behind it.
- Replace `SegmentQueryExec` with the partial-state star-tree source and DataFusion's
  final aggregate. Delete the listed consequences.
- Delete `TopKPushdown` if the verification shows DataFusion produces equivalent plans.

Done when: every `assert_uses_index` case passes, the benchmark is within noise of the
Phase 0 baseline or better, and `query_exec.rs` no longer exists in its current form.

### Phase 5: Maintenance and crates

- Compaction and retention as Iceberg rewrite and snapshot expiry, with index coverage
  restored after a rewrite.
- Split into the three crates.

Done when: `cargo tree -p flaredb-engine` shows no `rdkafka`, and a table under continuous
ingest holds a bounded number of data files.

## To verify in Phase 0

| Question | Why it matters | What is known |
|---|---|---|
| Does DataFusion's `FileMetadataCache` key correctly for versioned S3 objects and files whose footer size changes? | Decides whether `parquet_metadata_cache.rs` (2.6k lines) can go | Not checked. FLA-120 was a footer-size drift bug. |
| Does `TopKPushdown` change any plan today? | Decides whether it is deleted in Phase 1 or 4 | DataFusion 55's Parquet source applies TopK dynamic filters at file-open time. |
| Can the vendored `iceberg-rust` patch be dropped or shrunk? | 132k lines of fork | Patch adds reader hooks for footer and decoded-column caches plus `expire_snapshots`. |
| Is native Parquet bloom-on-read acceptable on S3 once footers are cached? | Decides whether custom plan-time bloom pruning stays | FLA-132 turned it off because it was uncached. Assume custom pruning stays. |
| Is `cube_index` enabled by any deployed configuration? | Safe to delete in Phase 1 | **Answered 2026-12-05: no.** No production code path passes a cube config, and the table configuration format has no cube field, so no deployment can enable it. |
| Is star-tree partial state expressible as DataFusion partial-aggregate output for every supported function, including HLL? | Core of Phase 4 | **Answered 2026-12-06: yes for every function, with two small storage changes.** DataFusion 55.1's state layouts match the star-tree's stored types for `COUNT`, HLL and `Int64`/`Float64` metric columns, and a spike (`tests/star_tree_partial_state_spike.rs`) proves it through `StarTreeQuerier`: `AggregateExec(Final)` over the union of star-tree state and `AggregateExec(Partial)` over a raw scan returns the same answer as a plain aggregate, grouped and ungrouped, with NULLs. Two gaps need storage work: `SUM`/`MIN`/`MAX` return their accumulator seed instead of NULL so an all-NULL group diverges, and `SUM` on unsigned / `MIN`/`MAX` on narrower or unsigned or `Float32` columns cannot supply DataFusion's state type as stored. Per-function mapping: [Partial-state mapping](#partial-state-mapping-fla-199). |

### Partial-state mapping (FLA-199)

DataFusion 55.1's partial state per function is read from the accumulator's own
`state_fields` (the same call `AggregateExec(Final)` uses to build its merge
expressions), not from documentation. "Star-tree stores today" is what
`star_tree/aggregate.rs` writes and `format.rs` serializes; a node holds one
value per metric.

| Function | DataFusion 55.1 partial state | Star-tree stores today | Exact? |
|---|---|---|---|
| `SUM(int)` | Coerced: `Int8`/`Int16`/`Int32` ⇒ `Int64`, `UInt8`/`UInt16`/`UInt32` ⇒ **`UInt64`**, `Int64` ⇒ `Int64`; nullable; empty accumulator state is NULL | `Int64` widened sum, seeded `0` | `Int64` sources only; **unsigned sources cannot supply `UInt64` state**; all-NULL groups diverge |
| `SUM(float)` | `Float64` (`Float32` is coerced up to it); nullable; empty state is NULL | `Float64` widened sum, seeded `0.0` | Yes for `Float64`/`Float32`; all-NULL groups diverge |
| `COUNT(*)` | `Int64`, **non-nullable**, counts rows | `Int64` `*_COUNT`, counts rows | Yes |
| `COUNT(column)` | `Int64`, **non-nullable**, counts non-NULL values | `Int64` non-NULL count (`NON_NULL_COUNT_TAG` = 5, FLA-191) | Yes |
| `MIN`/`MAX(int)` | `Int64` for an `Int64` source; **keeps the source type** otherwise (`MIN(int32)` ⇒ `Int32`, `MIN(uint64)` ⇒ `UInt64`); nullable; empty state is NULL | `Int64` widened (every integer width), seeded `i64::MAX` / `i64::MIN` | Only for `Int64` sources; all-NULL groups diverge |
| `MIN`/`MAX(float)` | `Float64` for a `Float64` source; **`Float32` for a `Float32` source**; nullable; empty state is NULL | `Float64` widened, seeded `+inf` / `-inf` | Only for `Float64` sources; all-NULL groups diverge |
| `DISTINCT_COUNT_HLL` | `Binary` field `hll_sketch`, nullable, holding `HyperLogLog::serialize()` (`[log2m] ++ registers`) | `Binary`, the same `HyperLogLog::serialize()`, merged with `HyperLogLog::merge` | Yes, byte-identical; `log2m` must agree (`DEFAULT_LOG2M` = 8) |

**Two storage changes, both small.** The state-type column above is measured, per
source type, through DataFusion's own coercion and `state_fields` (see
`source_type_state_types_vs_star_tree_storage` in the spike):

1. `SUM`/`MIN`/`MAX` must be able to emit NULL for a node that saw no non-NULL
   value. Their accumulators seed with `0`, `i64::MAX`/`i64::MIN` or `±inf`, and
   the star-tree stores that seed, so a `Final` aggregate emits a non-NULL
   sentinel where SQL says NULL: the seed as stored for integers, and
   `f64::MAX`/`f64::MIN` for float `MIN`/`MAX`, because the groups accumulator
   starts there. One "saw a non-NULL value" bit per metric per node fixes this.
2. A metric whose DataFusion state type differs from `Int64`/`Float64` cannot be
   supplied as stored. That covers **`SUM` on `UInt8`/`UInt16`/`UInt32`** (state
   `UInt64`, star-tree `Int64`), `SUM` on `UInt64`, and `MIN`/`MAX` on
   `Int8`/`Int16`/`Int32`/`UInt8`/`UInt16`/`UInt32`/`UInt64`/`Float32`. The node
   records the source type (or stores the value in it), or Phase 4 restricts
   eligibility as below.

`COUNT` and HLL need neither change: `COUNT` is already non-nullable and matches,
and HLL already stores exactly the accumulator's state bytes. A practical Phase 4
option is to require `Int64`/`Float64` metric columns for index eligibility and
reject narrower or unsigned ones when they are `MIN`/`MAX`/`SUM`, which keeps the
storage change to item 1 only; either choice is recorded as open decision 6.

One further difference the spike records rather than fixes: `StarTreeQuerier` declares
every metric field non-nullable (`src/star_tree/query.rs`), while `SUM`, `MIN`, `MAX`
and HLL state is nullable and only `COUNT` state is not. Measured, the consequence is
milder than it looks: `AggregateExec(Final)` accepts a non-nullable input declaration
and takes its output nullability from `state_fields`, and `UnionExec` accepts it too —
it makes each union field nullable when *either* input declares it nullable, so a
non-nullable star-tree input cannot make the union non-nullable on its own. What is
rejected — by `RecordBatch` construction — is a real NULL under a non-nullable
declaration. So the mismatch stays latent while the star-tree never emits NULL, and
becomes a hard error exactly when the all-NULL fix above starts emitting one; that fix
must therefore also make the field nullable.

`AVG` is not a gap in this mapping, because it is not star-tree-expressible as one
metric at all: DataFusion's `avg` state is two fields (`UInt64` count and `Float64`
sum), while a star-tree node stores one value per metric. `AVG` was never in the
star-tree's function set (`star_tree/config.rs`) and is out of scope here;
supporting it would mean storing both count and sum. That is a different decision
from whether the functions that *are* supported can feed a `Final` aggregate.

**The spike.** `tests/star_tree_partial_state_spike.rs` reads state from the
production `StarTreeQuerier` and runs `AggregateExec(Final)` over
`UnionExec(star-tree state, AggregateExec(Partial) over a raw scan)`, comparing it
with a plain `AggregateExec(Single)`, grouped and ungrouped, with NULLs present.

Narrower tests pin the limits above so the table cannot drift from the code: an
all-NULL group driven through both plans, the state type measured for every source
width `Int8`–`UInt64` and `Float32`/`Float64` against the stored type, the exact
seed values, and `avg`'s two-field state.

## Open decisions

These are flagged, not resolved here.

1. **Local-mode catalog.** The pinned `iceberg-rust` has a memory catalog and a REST
   catalog, and nothing durable that runs in-process. A single binary on a laptop needs
   one. Options: a small file-backed catalog of our own (one metadata pointer per table),
   or an upstream SQL catalog if it is pure Rust at a compatible revision.
2. **Compaction mechanism.** The pinned revision has `fast_append` and `expire_snapshots`
   (the action is upstream, not part of our patch), and no rewrite or overwrite action.
   Phase 5 needs either an upstream release that has one or a narrow addition to the fork.
   The unmerged branch `feature/fla-150-iceberg-maintenance` holds a metadata-only rewrite
   action worth reviewing as input. Upstream `main` also now has `cow_rewrite` (PR #2752,
   2026-10-01), which rewrites files but commits nothing; `RewriteFilesAction` is still
   unmerged (PR #3046, issue #1607).
3. **Read replica.** Built, and proven only by container tests that do not run by
   default. Keep it through the reset, or remove it and restore it on the new snapshot
   model.
4. **Upsert primary-key and validity memory.** Phase 3 bounds ingestion buffers, but the
   upsert PK index and validity bitmaps still grow with history (the requirement behind
   cancelled FLA-170). In scope for the reset or not.
5. **Server crate granularity.** FLA-154 asks for one crate per transport; this design
   puts HTTP, Flight SQL and the REPL in one `flaredb-server` crate.
6. **Partial state when DataFusion's state type is narrower or unsigned.** FLA-199
   found that `MIN`/`MAX` keep the source type in DataFusion's state (`Int8`/`Int16`/
   `Int32`/`UInt8`/`UInt16`/`UInt32`/`UInt64`/`Float32`), while the star-tree widens
   every integer to `Int64` and every float to `Float64`; and that `SUM` over
   `UInt8`/`UInt16`/`UInt32` is coerced to `UInt64`, which the star-tree's `Int64`
   also cannot supply. Phase 4 either records the source type per metric (or stores
   the value in it), which costs one small field in the index format, or restricts
   index eligibility to `Int64`/`Float64` metric columns, which costs coverage on
   narrower and unsigned columns but keeps the format unchanged. The second storage
   gap FLA-199 found — `SUM`/`MIN`/`MAX` nodes that saw only NULLs — is not a choice:
   it needs a per-metric "saw a non-NULL value" bit either way.

## Backlog disposition

Applied 2026-12-05 after reading all 37 open tickets in full. Each changed ticket carries
a comment with its reason.

| Group | Tickets | Action taken |
|---|---|---|
| Merged but still open | FLA-183, 184, 189, 190, 191, 193 | Done |
| Memory-budget family | FLA-169 to 174, 182 | Cancelled; Phase 3 replaces them (FLA-170's requirement is open decision 4) |
| Moot under the reset | FLA-67, 114, 115, 116, 130, 140, 142, 144, 145, 150, 151, 155, 185, 192 | Cancelled |
| Packaging | FLA-135, 137, 138, 139 | Parked: `deferred`, `agent-ready` removed |
| CI flake in code Phase 3 deletes | FLA-186 | Open until Phase 3 lands |
| Still valid | FLA-176, 181, 188 | Unchanged |
| Crate split | FLA-153, 154 | Unchanged; fold into Phase 5 |

PRs jasadams/flaredb#117 (memory-limits design) and #90 (FLA-114 draft) were closed as
superseded. FLA-130's requirement (declared ordering matches the data files, including
NULLS FIRST/LAST) carries into Phase 4. FLA-185's requirement (upsert and multi-source
tables under concurrent ingestion) is part of Phase 3's done test.

## Not in scope

- New index types, new SQL features, distributed execution, multi-writer.
- Wire compatibility with Pinot.
- Changing the pure-Rust policy or the `rdkafka` exception.
