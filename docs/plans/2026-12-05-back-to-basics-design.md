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
- FLA-200: release-mode benchmark and `EXPLAIN` baseline on the frozen local dataset, in
  the storage mode production runs (blocked on open decision 0).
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
| Is star-tree partial state expressible as DataFusion partial-aggregate output for every supported function, including HLL? | Core of Phase 4 | Not checked. SUM, COUNT, MIN, MAX are direct; AVG and HLL need their state layouts matched. |

## Open decisions

These are flagged, not resolved here.

0. **Which storage mode production runs.** Found during the backlog review. The current
   `arcstream-cloud` FlareDB update procedure describes a native single-writer deployment
   with a local state volume, and October fixes (FLA-184, FLA-190) targeted native tables;
   `k8s/13-flaredb.yaml` still names the June Iceberg image. If production is native,
   "Iceberg is the only sealed-storage path" strands its data unless Phase 2 includes a
   migration or production stays on a pinned image. This decides Phase 2's shape and
   FLA-200's benchmark mode.
1. **Local-mode catalog.** The pinned `iceberg-rust` has a memory catalog and a REST
   catalog, and nothing durable that runs in-process. A single binary on a laptop needs
   one. Options: a small file-backed catalog of our own (one metadata pointer per table),
   or an upstream SQL catalog if it is pure Rust at a compatible revision.
2. **Compaction mechanism.** The pinned revision has `fast_append` and (in our patch)
   `expire_snapshots`, and no rewrite or overwrite action. Phase 5 needs either an
   upstream release that has one or a narrow addition to the fork. The unmerged branch
   `feature/fla-150-iceberg-maintenance` holds a metadata-only rewrite action worth
   reviewing as input.
3. **Read replica.** Built, and proven only by container tests that do not run by
   default. Keep it through the reset, or remove it and restore it on the new snapshot
   model.
4. **Production continuity.** Whether the arcstream dashboard must keep running on each
   phase's output, or may stay on a pinned image until Phase 4 lands.
5. **Upsert primary-key and validity memory.** Phase 3 bounds ingestion buffers, but the
   upsert PK index and validity bitmaps still grow with history (the requirement behind
   cancelled FLA-170). In scope for the reset or not.
6. **Server crate granularity.** FLA-154 asks for one crate per transport; this design
   puts HTTP, Flight SQL and the REPL in one `flaredb-server` crate.

## Backlog disposition

Applied 2026-12-05 after reading all 37 open tickets in full. Each changed ticket carries
a comment with its reason.

| Group | Tickets | Action taken |
|---|---|---|
| Merged but still open | FLA-183, 184, 189, 190, 191, 193 | Done |
| Memory-budget family | FLA-169 to 174, 182 | Cancelled; Phase 3 replaces them (FLA-170's requirement is open decision 5) |
| Moot under the reset | FLA-67, 115, 140, 142, 144, 145, 151, 155, 192 | Cancelled |
| Packaging | FLA-135, 137, 138, 139 | Parked: `deferred`, `agent-ready` removed |
| Depends on open decision 0 | FLA-114, 116, 130, 150 | Unchanged until production's storage mode is confirmed |
| Live problems replaced by Phase 3 | FLA-185, 186 | Open until Phase 3 lands; its done test covers upsert and multi-source tables |
| Still valid | FLA-176, 181, 188 | Unchanged; FLA-188 is a production incident and comes first |
| Crate split | FLA-153, 154 | Unchanged; fold into Phase 5 |

PR jasadams/flaredb#117 (memory-limits design) was closed as superseded.

## Not in scope

- New index types, new SQL features, distributed execution, multi-writer.
- Wire compatibility with Pinot.
- Changing the pure-Rust policy or the `rdkafka` exception.
