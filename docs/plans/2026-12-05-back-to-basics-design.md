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
- **File lifetime** is Iceberg's snapshot model: a query pins a snapshot, and files become
  unreachable when a snapshot expires. The pinned `iceberg-rust` expiry only rewrites
  metadata and removes no files (`ExpireSnapshotsAction`, vendor
  `crates/iceberg/src/transaction/expire_snapshots.rs:32-35`), so reclaiming space needs a
  separate physical cleanup that honours snapshot reachability. The hardlink generations,
  lease operator and retirement journal go.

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
  `owned_retirement.rs` and most of `file_lifetime.rs`. `storage_drop.rs` is not in any
  deletion list and still depends on them: it imports
  `reader_retirement::{RetirementRoot, RetirementState, prepare_writer_root}`
  (`storage_drop.rs:5`) and calls `file_lifetime::with_local_mutation` and
  `owned_retirement::journal_owned_drop`. `DROP TABLE` reaches it from
  `repl/commands/table.rs:63`, and `main.rs:306` calls its startup recovery
  (`recover_pending_drops`), so DROP must be re-based in this same phase. The replacement
  mechanism is not chosen here.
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
  restored after a rewrite. Because expiry only rewrites metadata (see "Storage" above),
  retention also needs a physical cleanup that removes files no live snapshot reaches.
- Split into the three crates.

Done when: `cargo tree -p flaredb-engine` shows no `rdkafka`, and a table under continuous
ingest holds a bounded number of data files.

## To verify in Phase 0

| Question | Why it matters | What is known |
|---|---|---|
| Does DataFusion's `FileMetadataCache` key correctly for versioned S3 objects and files whose footer size changes? | Decides whether `parquet_metadata_cache.rs` (2.6k lines) can go | **Answered 2026-12-06: replace with listed gaps.** DataFusion caches the footer on a repeated query and reloads it when size or last-modified changes, so the plain local and fixed-object cases work. It does **not** hold the FLA-120 guarantee without a caller-supplied live `HEAD`, it discards the page indexes it fetches, its key is the bare object path (no store authority), and its validation ignores `e_tag`/`version`. Table, prototype numbers and recommendation: [Footer cache](#footer-cache-fla-196). |
| Does `TopKPushdown` change any plan today? | Decides whether it is deleted in Phase 1 or 4 | DataFusion 55's Parquet source applies TopK dynamic filters at file-open time. |
| Can the vendored `iceberg-rust` patch be dropped or shrunk? | 132k lines of fork | **Answered 2026-12-06: shrunk, not dropped — see [the vendored patch after the reset](#the-vendored-patch-after-the-reset).** Lease admission, prepared admission, the retirement reference constructor and exact-id expiry lose their last caller in Phase 3; the footer and decoded-column cache seams, the upsert row selection and a one-line panic fix stay. The fork itself cannot go while FlareDB is on DataFusion 55: no released `iceberg-rust`/`iceberg-datafusion` accepts it. |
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

### The vendored patch after the reset

Measured against upstream `665c64e48e8d33797ecb1a421f327edd9b024879` (the pin) by diffing
every file in `vendor/iceberg-rust`. The patch adds one new file,
`crates/iceberg/src/arrow/reader/hooks.rs` (148 lines), and in the production part of the
14 other changed files adds 401 lines and removes 51 — 549 added production lines in
total. The fork is 296 files and 132,028 Rust lines, so the patch is those 549 lines, not
the tree.

Another 391 added lines sit inside Iceberg's own `mod tests` blocks, where the patch
extends upstream tests, so a whole-file diff of the 14 modified Rust files reports 792
additions (940 counting the new `hooks.rs`).
Read 549 as an upper bound on the functional change: some of those 401 lines are rustfmt
reflow of existing upstream code (`where` clauses and call arguments), which the fork
introduced across otherwise untouched code.

"Post-reset verdict" means after Phase 3 as written: `reader_retirement.rs`,
`owned_retirement.rs`, `owned_recovery.rs`, most of `file_lifetime.rs`,
`read_lifetime.rs`, `deadline_storage.rs` and `LifetimeExec` are gone, and a query
pins an Iceberg snapshot instead of taking a lease.

| Hook / entry point | Callers in `src/` | Purpose it serves | Verdict after the reset | Upstream equivalent at `665c64e` |
|---|---|---|---|---|
| `ParquetReadHooks` (trait), `ParquetReadContext`, `ScanLease` (`arrow/reader/hooks.rs`) | `cache_hooks.rs:186`, `scan_segment.rs:468` (`VisibilityHooks`), `tests/iceberg_mor_postdelete.rs:1608` | Umbrella trait the four methods below hang off; `ScanLease` is the opaque guard `admit_tasks` returns | **Keep the trait, delete `ScanLease`.** `admit_tasks` is the only producer of leases and it goes with retirement; `wrap_reader`, `read_raw` and `row_selection` are still needed | **None.** No hook, factory or reader-replacement seam exists at the pin or on `main` |
| `wrap_reader` | `cache_hooks.rs:233` → `metadata_hooks.rs:257` `wrap_reader_with_lifetime` → `metadata_hooks.rs:285` `wrap_metadata_reader` | Footer cache for every Iceberg data and delete file; the same wrapper also acquires the per-reader S3 lease (`LeasedIcebergReader`) | **Keep the cache half, delete the lease half (`LeasedIcebergReader`, `ensure_lease`; keep `CachedIcebergReader`).** Caveat: the design's "Caches" table hands Parquet footers to DataFusion's `FileMetadataCache` *subject to* the open check in the row above. If that check says DataFusion's cache covers versioned S3 objects and drifting footer sizes, this hook loses its purpose too and the patch shrinks further. That decision belongs to whoever answers the footer row, not to this ticket | **None.** `ArrowFileReader` is constructed inside `pipeline.rs` with no injection point; `record_batch_transformer` is `pub(crate)` |
| `RawParquetScan` + `read_raw` | `cache_hooks.rs:261` `read_raw` → `cache_hooks.rs:78` `raw_stream`; `scan_segment.rs:511` forwards it | Decoded-column cache: hands Iceberg's already-planned physical scan to a DataFusion `CachedParquetSource` so decoded columns come from the worker cache | **Keep, but its only implementation must be rewritten.** Decoded columns are an explicit Phase 0 keeper, and `read_raw` is the only seam that lets a DataFusion source replace Iceberg's stream for an eligible whole file. Today `raw_stream` is built around leases: it calls `acquire_scan_lease` (line 82), folds `lease.generation()` into the cache identity (line 105), and wraps the plan in `file_lifetime::LeaseExec` (line 174). Phase 3 deletes all three, so this is real work in the 549→400 estimate | **None.** `TableScan::to_arrow` builds its own `ArrowReaderBuilder` and the per-file task reader is private |
| `row_selection` | `scan_segment.rs:524` (`VisibilityHooks`) | Upsert validity as a Parquet `RowSelection` intersected with Iceberg deletes and predicates | **Keep, but narrow the claim.** It is the only way to apply validity on an **Iceberg** read, where deletes are already resolved inside Iceberg's pipeline and there is no DataFusion `ParquetAccessPlan` to extend. The owned-table path after Phase 4 does not need it: `table_provider.rs:839`'s `build_access_plan_from_bitmap` already turns validity into a Parquet access plan over `DataSourceExec` (design target: "DataSourceExec over Parquet (row selection)"). So the hook survives for foreign and owned-Iceberg snapshots, not as the general validity mechanism | **None.** Upstream builds a `RowSelection` internally for predicate pruning and for positional deletes (`positional_deletes.rs:35`), but offers no external contribution point |
| `admit_tasks` | `cache_hooks.rs:187`, `scan_segment.rs:469` (validates the frozen visibility map, then forwards) | File leases acquired at planning time and held for the stream's life; also the check that a frozen upsert visibility map covers every admitted file | **Delete the lease part; fold the visibility check into plan construction.** With snapshots pinned by Iceberg, `admit_tasks` has no work left except a map lookup that `scan_segment` can do itself. `ScanLease` disappears with it | **None** |
| `PreparedTableScan` / `prepare_with_hooks` (`scan/mod.rs`) | `scan_segment.rs:335` builds it, `scan_segment.rs:365` stores it, `scan_segment.rs:428` streams it | Metadata-only admission: plan tasks once, hold the leases, then open fresh readers per execution without re-planning | **Delete.** Its whole reason is that leases must outlive planning. Pinning the snapshot replaces it: `scan_segment` can call `table.scan()...build()?.to_arrow_with_hooks(hooks)` per execution | **Partly.** `TableScan::plan_files`, `TableScan::to_arrow` and `ArrowReader::read` are already public, so re-planning per execution works upstream today; only the hook injection is missing |
| `to_arrow_with_hooks` (`scan/mod.rs`) | `scan_segment.rs:428`; `PreparedTableScan::to_arrow` calls it with its stored hooks | Threads hooks into the per-scan `ArrowReaderBuilder` | **Keep, narrowed to the two-line builder call it already is.** This replaces `PreparedTableScan::to_arrow` | **None.** `to_arrow` takes no options at the pin; `ArrowReaderOptions` as a `to_arrow` parameter arrives upstream in #3514, after this commit |
| `IcebergParquetReadHooks` + `IcebergParquetReadHooksFactory` (`datafusion/.../physical_plan/scan.rs`) and `IcebergTableScan::new(state, ...)` | `cache_hooks.rs:57` `WorkerIcebergReadHooks::extension` installs the factory; `scan_segment.rs:623` `storage_hooks` reads it back; `main.rs:390` and `read_replica.rs:272` register it on the `SessionConfig` | Routes foreign-Iceberg SQL (through `iceberg-datafusion`'s `IcebergTableProvider`) into the same worker caches, and makes `IcebergTableScan` admit tasks during async physical planning | **Keep.** This is the only path by which foreign Iceberg tables reach the caches, and Phase 3 does not remove foreign tables. The `Session` parameter on `new` exists for that admission; if `PreparedTableScan` goes, `new` can go back to being synchronous and the factory alone survives | **None.** Upstream's `IcebergTableScan::new` takes no `Session`; nothing pulls worker state out of the `TaskContext` |
| FileIO `cache_identity` (`io/file_io.rs`) | `metadata_hooks.rs:53` (cache key) and `metadata_hooks.rs:114` (retirement key) | Process-local identity so two identically configured `FileIO`s (especially memory/custom stores) cannot alias each other's cache entries | **Keep, and it stays necessary.** The cache-key half is independent of retirement: without it, two separately constructed `FileIO`s with the same configuration produce the same footer cache key. Delete only the retirement-key call site | **None.** `FileIO` has no identity; `serialize_all` exists but identical configs serialise identically |
| `expire_snapshots`: `expire_exact_snapshot_ids` + `exact_ids_only` (`transaction/expire_snapshots.rs`) | `iceberg_sink.rs:453` inside `expire_owned_snapshot_ids`, reached only from `owned_retirement.rs:91` | Expire exactly the snapshots a retirement root proved unreachable, ignoring age-based selection, and assert every non-`main` ref in the same commit | **Delete.** The action itself is upstream, and its caller (`owned_retirement.rs`) is deleted in Phase 3. Phase 5 snapshot expiry wants the upstream age/`retain_last` behaviour, not exact-id selection. Note that the "What is known" cell was wrong on this point: upstream at the pin already has `expire_snapshots` (`Transaction::expire_snapshots`, `expire_snapshot_ids`, `expire_older_than_ms`, `retain_last`, PR #2591 in the v0.10.0 changelog) | **The action, yes.** `expire_snapshots()` with `expire_snapshot_ids`, `expire_older_than_ms`, `retain_last`, `history.expire.*` defaults and per-branch retention. **Missing:** the exact-id-only mode and the all-refs requirement. Same code on `main` |
| `TableCommit::set_snapshot_reference` (`catalog/mod.rs`) | `iceberg_sink.rs:475` `set_owned_snapshot_reference`; production callers: none (only `tests/reader_lifetime_e2e.rs`) | Publish a branch/tag reference with a UUID and per-ref requirement in one commit, under the owner gate | **Delete.** Its only caller is the retirement gate's reference-race test, and that gate goes in Phase 3. Upstream's `TableCommit` builder is `pub(crate)`, which is why this constructor had to live in the fork; if Phase 5 needs branch publication, `TableUpdate::SetSnapshotRef` is public and the requirement list can be rebuilt through a small upstream addition | **Partly.** `TableUpdate::SetSnapshotRef` is public; `TableCommit`'s builder is `pub(crate)`, so it cannot be constructed outside the crate |
| `admit_current_table` (`datafusion/.../table/mod.rs`) | `managed_query.rs:258` — its **only** caller | Load one authoritative table view for the query, through the catalog rather than the provider's cached copy | **Keep the capability, but the caller must be re-homed.** A query still needs one pinned snapshot, and foreign tables still reach Iceberg through `iceberg-datafusion`. As written, Phase 3 deletes `managed_query.rs` (design "Snapshots"), which removes this call site and leaves the provider's own `scan()` reloading the table per scan, so one query spanning two scans could see two snapshots. Whatever replaces `managed_query.rs` must call this; if nothing does, the verdict becomes delete | **None.** Upstream's `IcebergTableProvider` exposes no way to reload its table |
| `strict_metrics_evaluator` `#[cfg(test)]` (`expr/visitors/mod.rs`) | none in production | Silences a dead-code warning once the crate is built as a path dependency | **Keep, or drop with the lint.** Upstream `main` now calls it from a `#[cfg(test)]` path in `parquet_writer.rs`, so the marking may become unnecessary | **Fixed upstream in effect** (the module has a test-only caller on `main`); not at the pin |
| `object_cache.rs`: `snapshot.schema(table_metadata)?` replacing `snapshot.schema_id().unwrap()` | none directly; reached through every Iceberg manifest-list load | Replaces a panic on a snapshot with no `schema-id` (legal in v1 metadata) with an error | **Keep.** A one-line panic fix in Iceberg's own metadata cache, unrelated to retirement. It is the smallest independent hunk in the patch | **Fixed differently upstream.** `main` removed `schema-id` (and format version) from the manifest-list cache key entirely (PR #3235, 2026-09-21; PR #3259, 2026-09-22), which deletes the `unwrap`. Still present in the latest release, `v0.11.0` |

**The smallest patch that would remain.** After Phase 3, four capabilities still have
no upstream equivalent: (1) injecting a footer-cache wrapper before metadata load,
(2) replacing a planned whole-file flat Parquet stream with a DataFusion source,
(3) contributing a `RowSelection` for upsert validity, and (4) making the
`iceberg-datafusion` provider use worker caches and a query-scoped table view.

Today the patch adds 549 production lines: 401 in the 14 changed files plus the 148-line
`hooks.rs`. Removing the machinery Phase 3 deletes takes out 148 of them:

- `admit_tasks` and `ScanLease` in `hooks.rs`, 12 lines;
- `PreparedTableScan` (35 lines) and `prepare_with_hooks` (16 lines) in `scan/mod.rs`,
  51 of that file's 79; `to_arrow_with_hooks` and `read_tasks` stay;
- all 33 lines of `transaction/expire_snapshots.rs` and all 12 of `catalog/mod.rs`;
- the prepared-admission half of the DataFusion integration, about 40 of
  `physical_plan/scan.rs`'s 86: the `prepared` field, the `prepare_with_hooks` call in
  `IcebergTableScan::new`, and the prepared arm of `get_batch_stream` with its threaded
  parameter. The `SessionConfig` factory and its lookup in `execute` stay. Whether
  `admit_current_table` stays depends on Phase 3 re-homing its one caller (see its row).

That leaves about **400 production lines, roughly three-quarters of today's patch**.
Nothing in `pipeline.rs` (99 lines), `delete_file_loader.rs` (16),
`caching_delete_file_loader.rs` (12), `file_io.rs` (15) or `object_cache.rs` (1) is
removed, because each serves a kept capability; `reader/mod.rs` keeps its 14 lines bar the
one-word `ScanLease` re-export. The 391 added lines inside Iceberg's own test modules stay
where they are, where they exercise both the hook plumbing and the upstream reader.

**Can the fork itself go?** Not while FlareDB is on DataFusion 55. Released
`iceberg-datafusion` 0.10.1 wants DataFusion 53.1 and 0.11.0 wants "54" (both checked on
crates.io); the DataFusion 55 integration only ever existed on `iceberg-rust` `main`,
which deleted it in `a1de3a10f` (2026-09-17, "chore: remove migrated DataFusion
integration crates") and moved it to `apache/datafusion-iceberg`. That repository still
calls the crate `iceberg-datafusion` (at 0.12.0) but has published nothing to crates.io
under that version, takes `iceberg` by git rev, needs DataFusion **56** today (55.0.0
before `344c0d7ca` "prepare for DataFusion 56"), and exposes no reader hook, no
snapshot-expiry surface of its own (expiry lives in `iceberg` core and is unchanged), and
a `DataSource`-based read path that replaces `IcebergTableScan` entirely. So an upstream
move means a DataFusion 55→56 upgrade first, and even then the four capabilities above
still have to be added somewhere.

**Upstream status checked 2026-12-06** (`main` = `ea17ba2d`, 2026-12-05):

- `expire_snapshots`: released in `iceberg` 0.10.0 (PR #2591, merged 2026-06-17) and
  present on `main`; no exact-id mode.
- Rewrite/overwrite: `cow_rewrite` landed on `main` (PR #2752, 2026-10-01, commit
  `19603861d`) — it plans and rewrites files and returns removed/added file lists, but
  commits nothing. The commit action is still open: PR #3046 adds
  `RewriteFilesAction` and `MergingSnapshotProducer` and is **unmerged**, issue #1607
  is open, and epic #2269 closed 2026-10-03 with the action unimplemented. `main` also
  gained producer-level support for reporting removed files (PR #3253, merged
  2026-10-15). A rewrite action reachable from a release is therefore still missing.
- Reader extension points: none. `main` has `ArrowReaderBuilder`/`ArrowReaderOptions`
  and public `plan_files`, but the per-file reader is still constructed internally; the
  DataFusion-side hooks were removed with the integration crate.
- DataFusion 55: `main` builds against Arrow/Parquet 60.2 and has no integration crate;
  `iceberg-datafusion` 0.11.0 is the last published one and wants DataFusion 54.

This answers the question: the patch shrinks by about a quarter (549 to about 400
production lines) and loses all its lease/retirement machinery, but it cannot be dropped
until FlareDB is on a `datafusion-iceberg` release, and a rewrite/overwrite action is
still an open upstream gap for Phase 5.

### Footer cache (FLA-196)

Read from `src/parquet_metadata_cache.rs` (2,651 lines) and its callers at `c109d80`;
verified against `datafusion-execution` 55.1.0 and `datafusion-datasource-parquet`
55.1.0 source in the cargo registry, and by a prototype on
`feature/fla-196-datafusion-cache-prototype` (`5cde1b2`, never merged) that routes the
native `SegmentTable` scan through the `RuntimeEnv` cache manager.

DataFusion's pieces are: `CacheManager::get_file_metadata_cache`
(`cache_manager.rs:402`) returning `FileMetadataCache = dyn Cache<Path,
CachedFileMetadataEntry>` (`:90`); `CachedFileMetadataEntry::is_valid_for`, which
compares size and last-modified only (`:284-287`); a byte-bounded LRU
`DefaultCache` (`default_cache.rs:97-150`) with a 50 MiB default
(`cache_manager.rs:38`); `DFParquetMetadata::fetch_metadata` (`metadata.rs:188-242`),
which checks that cache, loads page indexes separately on a hit when the caller wants
them (`:228-234`), and caches the result (`:274-285`); and
`datafusion-datasource-parquet::CachedParquetFileReaderFactory` (`reader.rs:122-163`),
which feeds `ParquetFileReader` and its cache (`:273-295`).

| Requirement our cache meets | Where it is today | DataFusion 55.1 covers it? |
|---|---|---|
| **Local key**: absolute path, validated on every lookup by size + mtime, so a compaction/retention replacement invalidates | `CacheKey::Local`, `parquet_metadata_cache.rs:61-62,110-166,362-427` | **Yes.** Key is the object path (`cache_manager.rs:90`); validation is size + last_modified (`:284-287`); `DefaultCache` is LRU with byte accounting (`default_cache.rs:97-150`). The prototype's local path stats the file to build `ObjectMeta`, which is what the validation needs. |
| **Native/versioned key**: authority + path + size + last_modified + `e_tag` + `version`, plus the reader's decode options and requested index coverage, so two generations or two buckets never share a footer | `CacheKey::Configured`, `parquet_metadata_cache.rs:274-324` | **No.** The key is the bare object path (`cache_manager.rs:90`); validation ignores `e_tag` and `version` (`:284-287`). Measured: an entry whose e_tag and version changed but size and mtime did not is reported valid. A single-bucket deployment does not collide, but the cache cannot tell a replaced versioned object from the original. |
| **Store authority in the key**, so two buckets holding different objects at the same relative path never serve each other's footer | `store_authority` composed into the key, `parquet_metadata_cache.rs:543-554,685-688`; test `immutable_footer_cache_key_is_bucket_qualified` (`src/table_provider.rs:2207`) | **No.** Measured on the prototype: two buckets, one relative path, one `RuntimeEnv` → `entries=1`, key `tables/cities/shared/data.parquet`, 2 footer reads per bucket alternating. DataFusion keeps one slot and thrashes. |
| **Page indexes cached with the footer** and upgraded without re-reading the footer | `get_or_load_versioned`, `parquet_metadata_cache.rs:300-324`; policy-qualified key `:300-302`; tests `required_page_indexes_upgrade_cached_footer_without_rereading_it`, `actual_segment_table_selective_sql_reuses_page_indexes_with_zero_or_enabled_decoded_budget` | **No.** The scan asks `get_metadata` for `PageIndexPolicy::Skip` (`opener/mod.rs:909-910`), so the footer is cached but the index never is; when pruning needs the index, DataFusion's opener loads it through `load_page_index` (`opener/mod.rs:1198,1715-1741`) using `ParquetMetaDataReader` directly, which never writes the upgraded metadata back. `DFParquetMetadata`'s own hit path does the same (`metadata.rs:228-234` → `:348-360`). Measured: warm filtered query, page index off → 169 warm bytes; on → 294, the extra `236..361` being index coverage refetched every query. |
| **FLA-120 footer-size drift**: cold footer offset comes from a live `HEAD`, never the catalog `size_bytes`, so an object replaced at the same key with a different size still reads correctly | `get_or_load_native` / `get_or_load_immutable`, `parquet_metadata_cache.rs:258-268,446-489`; `tests/fla120_s3_footer_size_drift_e2e.rs` | **Only if the caller supplies it.** `fetch_metadata_from_store` derives the footer offset from `self.object_meta.size` (`metadata.rs:293`), i.e. whatever the caller put in `PartitionedFile`. The stock `ParquetFileReader::get_metadata` uses `partitioned_file.object_meta` verbatim (`reader.rs:273`). Measured: wiring DataFusion's factory with the catalog size **fails** `tests/fla120_s3_footer_size_drift_e2e.rs` at its `post-restart SUM(score)` assertion; adding one `HEAD` per file per planned scan makes it pass. |
| **Bounded memory and eviction** | entry-count LRU, `parquet_metadata_cache.rs:43-47,183-227` | **Better.** Byte-bounded LRU under `CacheManagerConfig::metadata_cache_limit` (`cache_manager.rs:38,357-363`), with real `ParquetMetaData::memory_size()` accounting (`metadata.rs:943-945`). Our cache bounds by entry count, not bytes. |
| **Miss counting for tests** (`miss_count`, `entry_count`) | `parquet_metadata_cache.rs:40,511-518` | **Partly.** `Cache::list_entries` gives hits and sizes (`default_cache.rs:278-292`) but there is no miss counter; a counting store is the replacement probe (used in the prototype). |
| **Invalidation after compaction/retention/recovery swaps a file** | `ParquetMetadataCache::invalidate` called from `compaction.rs:333,1288,1674`, `retention.rs:218`, `recovery.rs:771` | **Different mechanism.** DataFusion invalidates implicitly by size/mtime validation, so the five explicit calls go away — but only where the caller can supply reliable live identity. For a same-size rewrite within the same second, validation cannot see the change and the explicit call is the only safety. |
| **`enable_page_index` prefetch only for filtered scans** | `with_page_index_prefetch`, `parquet_metadata_cache.rs:636-639,840-849`, `table_provider.rs:614-615` | **No policy of its own.** Where the caller passes no policy, DataFusion fetches the index whenever a cache is configured (`metadata.rs:245-258`) — the file-metadata inference paths. Where the caller asks for `Skip`, the opener fetches it later on its own, uncached path. Neither matches "prefetch only when the filter needs it, and keep what you fetched". |
| **Encryption bypass** (encrypted readers never enter the metadata cache) | `:284-288,841-846`; Iceberg: `metadata_hooks.rs:404-406` | **Yes.** `cache_metadata` is false when `parquet_encryption` is on and decryption properties are present (`metadata.rs:207-208`). The feature is off in this build, so today it caches unconditionally. |
| **Iceberg configured-reader hook** (cache keyed by authority + path + size + data sequence + schema + lease + full reader options) | `get_or_load_reader`, `parquet_metadata_cache.rs:229-255`; `CachedIcebergReader`, `metadata_hooks.rs:382-422` | **No.** Iceberg hands us its own `AsyncFileReader`; DataFusion's cache lives inside `ParquetFileReader`, which wraps an `ObjectStore` + `PartitionedFile`, so it cannot wrap or replace Iceberg's reader. The hook would need Iceberg to go through DataFusion's reader path. |
| **Access-plan footer load that is guaranteed to warm the same entry the scan reads** | `table_provider.rs:669-682` calls `load_scan_footer` on the shared key | **Partly.** Calling `DFParquetMetadata::fetch_metadata` with `PageIndexPolicy::Skip` writes the same entry the scan later hits, which the prototype does. It costs one extra lookup but no extra I/O. |

**Prototype results.** `tests/fla196_datafusion_cache_prototype.rs` on
`feature/fla-196-datafusion-cache-prototype` (`5cde1b2`, from `c109d80`), counting
`ObjectStore` wrapper around `InMemory`, S3-shaped segments:

| Probe | Result |
|---|---|
| Repeated identical query, footer range reads | query 1: ≥1; queries 2 and 3: **0**. The footer cache works for the plain case. |
| Same-key object replaced, size+mtime change | stale entry rejected, replacement's 3 rows read, ≥1 footer read. FLA-120 *shape* works **when identity is live**. |
| Same-key replacement with catalog size only (no HEAD) | `tests/fla120_s3_footer_size_drift_e2e.rs` **fails** at `post-restart SUM(score)` — DataFusion trusts the caller's `ObjectMeta.size`. The HEAD must be added. |
| Warm filtered query, page index off vs on | 169 vs 294 warm bytes; the extra `236..361` is index coverage refetched every query. |
| Two buckets, one relative path, one `RuntimeEnv` | `entries=1`, 2 footer reads per bucket alternating. |
| `is_valid_for` with changed `e_tag` and `version`, same size+mtime | **true** — validation is size + last_modified only. |
| Existing suites on the prototype | `fla120_s3_footer_size_drift_e2e`: pass (with the added HEAD). `parquet_metadata_cache` unit tests: 20 pass, 5 fail. `table_provider` unit tests: 41 pass, 2 fail. `selective_scan_cache_e2e`, `native_cached_lifetime`, `segment_pruning_e2e`: pass. `decoded_column_cache_e2e`: same 4 pre-existing failures as the base branch. |

The 7 failing unit tests are the old cache's own assertions: 5 check
`ParquetMetadataCache::miss_count`/`entry_count`, which no longer exist on the
prototype path, and 2 (`native_selective_datafusion_scan_reuses_prefetched_page_indexes`,
`actual_segment_table_selective_sql_reuses_page_indexes_...`) assert warm runs retain
page indexes — the gap measured above, not a test defect.

**Recommendation: replace with listed gaps, in two steps.**

1. **Replace the footer load, keep an identity layer.** Delete the four key modes, the
   reader factories and the LRU from `parquet_metadata_cache.rs` and load footers
   through `DFParquetMetadata` + the `RuntimeEnv` `FileMetadataCache`. Keep a small
   piece that gives each `PartitionedFile` live identity — one `HEAD` (remote) or
   `stat` (local) per file per planned scan, which is what FLA-120 needs and what the
   prototype proves. That also removes the five explicit `invalidate` calls, because
   validation replaces them. Budgeted work: a per-scan HEAD fan-out bounded by
   `max_concurrent_segment_scans()` (it does not exist today, `get_or_load_native`
   does one `HEAD` per cold load only), plus either accepting loss of the e_tag/version
   distinction or recording it as an accepted risk for single-bucket deployments.
2. **Do not move the Iceberg hook or page indexes onto it yet.** `get_or_load_reader`
   wraps an Iceberg-provided `AsyncFileReader` and cannot route through
   `ParquetFileReader`; the page-index retention gap is a DataFusion limitation
   (`metadata.rs:348-360` never writes back). Either keep those two behaviours in a
   much smaller module, or upstream the write-back and re-evaluate. Net line saving
   from step 1 is most of the file; the Iceberg hook and a page-index cache are what
   remain. This answers the deferral in [the vendored patch after the
   reset](#the-vendored-patch-after-the-reset): the footer-cache half of `wrap_reader`
   and `CachedIcebergReader` does **not** lose its purpose to DataFusion's cache, so the
   vendored patch's cache seam stays on current evidence.

If step 1 is deferred, keep the existing cache: the only requirement it fails that
DataFusion meets better is byte-bounded memory.

## Open decisions

These are flagged, not resolved here.

1. **Local-mode catalog.** The pinned `iceberg-rust` has a memory catalog and a REST
   catalog, and nothing durable that runs in-process. A single binary on a laptop needs
   one. Options: a small file-backed catalog of our own (one metadata pointer per table),
   or an upstream SQL catalog if it is pure Rust at a compatible revision.
2. **Compaction mechanism.** The pinned revision has `fast_append` and `expire_snapshots`
   (the action is upstream, not part of our patch), and no rewrite or overwrite action.
   Phase 5 needs either an upstream release that has one or a narrow addition to the fork.
   It also needs physical file cleanup: `ExpireSnapshotsAction` removes no files, so
   reclaiming space is a second mechanism that must honour snapshot reachability (for
   example orphan-file removal). The unmerged branch `feature/fla-150-iceberg-maintenance`
   holds a metadata-only rewrite action worth reviewing as input. See the vendored-patch
   answer above for what upstream has since shipped.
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
