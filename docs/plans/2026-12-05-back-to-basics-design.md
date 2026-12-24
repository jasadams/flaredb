# Back to Basics: Paring FlareDB to a Clean Core

**Date:** 2026-12-05
**Status:** Phases 0-2 done (main at `0131386`, 2026-12-11); Phase 3 ticketed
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
6. **The index must be used.** `tests/integration/query_path_e2e.rs` stays the contract; a change that
   keeps results correct but drops an index path has failed.
7. **Storage, local execution and coordination stay separate** (`AGENTS.md`).
8. **No backward compatibility.** Nothing runs in production (confirmed by Jason
   2026-12-05). On-disk formats, `catalog.json`, table configuration and CLI flags change
   freely; no migration code, legacy readers or compatibility switches. Existing legacy
   handling (for example the old transform enum format and legacy star-tree artifact
   semantics) is deleted, not preserved.
9. **Iceberg interoperability is the overarching requirement** (Jason, 2026-12-12). Any
   Iceberg engine must read the tables FlareDB writes correctly, and FlareDB must read the
   Iceberg tables other engines write. FlareDB's extras (star-tree and other index
   sidecars, `flaredb.*` table properties) may be invisible to other engines, but they must
   never be needed to read the data correctly. Laptop mode's file catalog is for testing and
   simple setups and need not be discoverable by other engines; sharing goes through a REST
   catalog. Checked by FLA-253. Upsert seals write replaced rows as
   position deletes in the same commit (FLA-270). Known gap: `.load` writes none (FLA-271) and
   rows replaced before FLA-270 are not backfilled, so other engines see those versions.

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
- **`catalog.json` is deleted (Phase 2).** Table configuration lives in Iceberg table
  properties.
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
| Parquet footers | DataFusion's `FileMetadataCache` plus a thin factory that requests page indexes when the scan filters; storage identity comes from the provider, not a per-query HEAD ([Footer cache](#footer-cache-fla-196)) |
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

Tickets run one at a time, in this order, because several touch the same files:

1. FLA-203: delete `src/bin/*` benchmarks, `examples/`, stale `deploy/local-*`, the
   stranded-ticket and reclamation scripts and workflow, and `benchmark-native-polling.py`
   with its CI step.
2. FLA-204: delete `TopKPushdown` and its registrations. FLA-195 showed it changes no
   plan on DataFusion 55.1 (see the "To verify" row), because the engine's own
   `EnsureRequirements`/`LimitPushdown` already produce its output shape.
3. FLA-205: delete `cube_index` and its wiring in `flush.rs`, `query_exec.rs`,
   `parquet_segment.rs`, the `Segment` trait and tests. No production path builds or
   reads a cube: every production flush passes `None` for its config.
4. FLA-206: delete unused code: `OrFilter`, `extract_eq_predicates`,
   `load_parquet_metadata`, `delete_prefix`, and the dead fields behind
   `#[allow(dead_code)]` in `ingestion/task.rs`. `local_tail_segments` was not deleted: it
   is still used by `query_exec.rs` and goes with the hybrid planner in Phase 4.
5. FLA-207: one session-builder function shared by `main.rs`, `read_replica.rs`,
   `http_api.rs` and tests.
6. FLA-208: rewrite `docs/ARCHITECTURE.md` to describe what exists; archive superseded
   plans and handoff docs under `docs/archive/`.

Moved out of this phase after checking main at 9111a5a:

- Dual-write: see Phase 2; it was already dead code.
- The fail-points, barriers and test hooks in `ingestion/task.rs` and its neighbours are
  all `#[cfg(test)]`, so they are not in production builds. The `*_acceptance.rs` files
  are `#[path]` test modules (about 5.3k lines) that reach private items and guard
  durability; moving them to `tests/` would mean widening the public API of code Phase 3
  rewrites. They move or go in Phase 3, with the code they test.

Done when: FLA-203 to FLA-208 are merged and no query plan in the baseline has changed.
The line count removed is recorded in each PR rather than set as a target.

### Phase 2: One storage path

Every sealed segment becomes exactly one Iceberg commit, and Iceberg is the only record of
tables, their data and their configuration. Decisions taken 2026-12-09 (Jason): FlareDB
gets its own file-backed Iceberg catalog (open decision 1); the read replica is removed and
will be restored after Phase 3 on the snapshot model (open decision 3); table configuration
moves to Iceberg table properties and `catalog.json` is deleted; `offsets.json` is deleted
and ingestion resumes from the offsets in each commit; compaction, retention and the bloom
rewrite are deleted until Phase 5; upsert validity is held only in memory and rebuilt from
Iceberg at startup. Also decided 2026-12-09 (coordinator, on Jason's standing instruction):
DROP TABLE becomes durable by dropping the Iceberg table (the catalog's `drop_table` is the
permanent step), and deleting local files stays with the existing machinery until Phase 3;
the file catalog may keep its data in S3, with metadata pointers and the lock on local disk
and table data and metadata files in S3 through FlareDB's object-store adapter.

Correction to the earlier text: the "dual-write" was already dead. `maybe_commit_to_iceberg`
(`ingestion/task.rs`) is reached only through `finalize_sealed_segment`, which runs only
when no sink is configured, and it returns at once without a sink. Deleting it changes no
behaviour. The live seal modes were local Parquet, S3 without Iceberg, and the single
Iceberg write, plus a `.load` writer that never used the sink.

Tickets:

1. FLA-223: a scan leases only the files it reads; `LeaseExec files=N` stops
   counting, and holding, segments that pruning dropped.
2. FLA-224: a file-backed Iceberg catalog: pure Rust, in-process, one metadata
   pointer per table swapped atomically, survives restart, and a lock file so a second
   process on the same warehouse refuses to start.
3. FLA-225: remove the read replica (code, CLI mode, tests, docs).
4. FLA-226: Iceberg storage through FlareDB's own object store, so the file catalog
   can keep table data and metadata files in S3 and the in-memory S3 tests keep running by
   default with `s3://` coverage.
5. FLA-227: one seal function. Every streaming seal is one Iceberg commit through
   the file or REST catalog; `--iceberg-warehouse` takes a local directory or an `s3://`
   URL. Delete the local and S3-only branches in `flush.rs`, the dead
   finalization path in `task.rs`, and orphan reconciliation. Range indexes configured on a
   table are built at seal (they were silently skipped).
6. FLA-228: `.load` seals through the same function and records its index hashes,
   so a restart queues no rebuild; the end-to-end tests build segments through the real
   seal.
7. FLA-229: the unit tests in `src/` build segments through the real seal;
   the old local segment writer is deleted.
8. FLA-230: delete in-place Parquet rewrites (compaction, retention, the bloom
   rewrite). Phase 5 rebuilds maintenance on Iceberg.
9. FLA-231: segments and resume offsets come from Iceberg at startup for every
   table; recovery has one path; `offsets.json` and startup disk repair go.
10. FLA-232: one validity store, the in-memory registry rebuilt from Iceberg.
11. FLA-233: table configuration lives in Iceberg table properties, written through
    one validated update; tables are created in Iceberg when they are created.
12. FLA-234: delete `catalog.json`. Per-segment index state lives in a small file
    next to the index files; DROP TABLE's durable step is dropping the Iceberg table.
13. FLA-235: the Iceberg end-to-end tests that need no external service run by
    default.

Order: FLA-223, FLA-224 and FLA-225 start together; FLA-226 after FLA-224; FLA-227 after FLA-224, FLA-225 and
FLA-226; FLA-228 and FLA-230 together; then FLA-229 and FLA-231; then FLA-232, FLA-233 and FLA-235; FLA-234 last.

Done when: there is one seal function, the Iceberg path has default-run end-to-end
coverage including restart, and there is no `catalog.json`.

### Phase 3: Replace the October machinery

A query takes one `TableSnapshot` and holds it; ingestion reserves memory from DataFusion's
pool; a query has one timeout at its entry point; nothing keeps files alive except
Iceberg's own immutability. Reviewed against main at `0131386` (2026-12-11).

What the review found, which shapes the tickets:

- **Nothing deletes data files in production.** Compaction and retention went in Phase 2,
  `collect_writer_roots` and `try_retire_remote` are called only from tests, and DROP
  renames the table directory into `reader-retirement/data/` where nothing ever empties
  it. Leases, hardlink generations and the retirement journal now protect only two
  things: an index rebuild overwriting a sidecar at the same path, and DROP's rename.
- **One retirement effect is live.** `main.rs` installs a writer gate whose owned
  authority can expire Iceberg snapshots by exact id (the owned retirement authority →
  the sink's exact-id expiry), although `docs/ARCHITECTURE.md` says
  expiry is Phase 5. FLA-241 deletes it.
- **The fence exists because validity is edited in place.** `BitmapRegistry` bitmaps are
  mutated by the upsert writer, so a reader copies them under the fence. Validity becomes
  copy-on-write first (FLA-238), then the snapshot replaces the fence (FLA-239).
- **Work merged outside the plan builds on code Phase 3 deletes.** FLA-236 added
  per-partition queue admission on `memory_budget` (`task.rs` `native_queue_allowance`,
  `try_reserve_class`) and `table_source.rs` uses the managed buffers; Phase 2's
  `file_load.rs` takes the publication fence and calls `*_unfenced` functions. FLA-239 and
  FLA-244 rebuild those call sites. FLA-218 to FLA-222 and FLA-236 merged alongside
  Phase 2 without being in this document.
- **There are two memory detectors**: `memory_config/detector.rs` (cgroup/host) and
  `ingestion/memory_pressure.rs` (an RSS poller with an emergency stop), plus a third
  cgroup probe in `cli.rs` that sizes `--memory-limit`. One survives.
- **No table reads from more than one source**, so FLA-185's multi-source case has no
  counterpart in the code; the done test covers append-only and upsert tables.

Tickets, run one at a time in this order (most touch `task.rs`, `query_exec.rs`,
`schema_provider.rs` or `main.rs`):

1. FLA-237: contract test first. Concurrent ingest and query on append-only and upsert
   tables: no double count, no dip, no query error, run by default.
2. FLA-238: upsert validity is copy-on-write; a reader keeps the version it started with.
3. FLA-239: `TableSnapshot` with an atomic swap; delete the publication fence,
   `staged_flushes`, the retry loop and the `*_unfenced` API.
4. FLA-240: DROP TABLE drops the Iceberg table and deletes the local directory; startup
   deletes local directories of tables Iceberg does not have. No retirement journal.
5. FLA-241: delete the three retirement modules (the native gate, the owned authority and
   owned recovery), FlareDB's exact-id snapshot expiry, and the fork's exact-id expiry and
   snapshot-reference constructor.
6. FLA-242: delete `file_lifetime.rs`, `LeaseExec`, hardlink generations and the fork's
   `admit_tasks`, `ScanLease`, `PreparedTableScan` and `prepare_with_hooks`. An index
   rebuild writes a new file name instead of overwriting, so no reader needs a lease.
7. FLA-243: one `--query-timeout-secs` timeout at the HTTP, Flight and REPL entry points,
   with cancellation on drop; delete `managed_query.rs`, `read_lifetime.rs`,
   `deadline_storage.rs` and `LifetimeExec`; re-home `admit_current_table` so a query sees
   one snapshot of a foreign table.
8. FLA-244: ingestion buffers in Arrow builders and reserves its worst case,
   `partitions × (max_segment_bytes + per-partition queue)`, from the shared DataFusion
   pool once when a table starts; a table that does not fit refuses to start with a clear
   error. No per-batch accounting, pause or retry (decided 2026-12-12: the segment size
   limit already bounds ingestion, so a fixed reservation keeps the container limit honest
   without new machinery).
9. FLA-245: delete `memory_budget.rs`, `memory_config*`, the extra memory detectors,
   `managed_*.rs` and their flags.
10. FLA-246: remove the numbered fail-points and move the `*_acceptance.rs` test modules
    out of `src/`, keeping every durability case as a default-run test under `tests/`.
11. FLA-247: count Parquet decode memory in the pool so FlareDB stays inside its container by
    default (after FLA-244).
12. FLA-248 (after FLA-244): FlareDB never reads blindly off a topic. librdkafka reads
    ahead only a small fixed amount per partition, set by `--kafka-read-ahead` with a
    per-table override. As ClickHouse, StarRocks and Pinot do, FlareDB gives the Kafka client
    its fetch and queue limits and does not prove a maximum for its memory: that memory is
    outside the pool, in the headroom `--memory-limit` leaves, and the measured typical
    figures are documented for sizing it. When FlareDB is slow, the queue and read-ahead
    fill and fetching stops; messages wait in Kafka.
13. FLA-249 (after FLA-239): publishing an upsert batch copies only the validity of the
    segments it touched, and a reader capture is O(1), so cost stays flat as sealed
    segments grow.
14. FLA-250: spike measuring fjall for the upsert primary-key map (open decision 4).
15. FLA-251 (after FLA-250 and FLA-246): the upsert primary-key map moves into fjall within
    `--upsert-key-memory`.

The vendored-patch re-evaluation is folded into FLA-241 and FLA-242, which delete the hooks
that lose their callers and record the patch size. Upsert primary-key and validity memory
is resolved by open decision 4 (FLA-250, FLA-251).

Considered and dropped on 2026-12-12: letting ingestion continue into a new segment while
the previous one seals. Rows are queryable as soon as they are appended, so it does not make
data visible sooner; it only removes a freshness delay and idle time equal to the seal
duration. Revisit only if measured seal time is large compared with segment fill time.

Done when: FLA-237's tests pass with no `#[ignore]`, FLA-244's test shows ingestion memory
stays within the configured pool under load, and none of the deleted modules remain.

**Signed off (Jason, 2026-12-24).**

FLA-200 baseline ([`benchmarks/baselines/2026-12-back-to-basics.md`](../../benchmarks/baselines/2026-12-back-to-basics.md)):
Done when also checks ingest throughput (about 120k rows per minute per table at about 4% CPU) and that macOS needs no explicit memory flags. FLA-202 found that Q46 repeated under a 6 GiB container limit crashed FlareDB because the decoded-column LRU cache thrashed (about 6.3 GB decoded per run against a 3 GiB pool) and process memory grew 2867, 4635, 4979, 5190 and 5429 MB over five runs; FLA-202 fixed the churn (its PR records the post-fix run), and the remaining out-of-pool decode memory of about 1.5 GB is FLA-247.

### Phase 4: One query path

Four tickets, in this order (Jason, 2026-12-24):

1. **Remove the mixed Iceberg/local query path (FLA-265).** `FlareDB`'s own tables are read
   through their own segments and indexes, so filtered counts use them; `CREATE STARTREE INDEX`
   is for foreign Iceberg tables only, which keep their star-trees and scan.
2. **One table provider with all pruning in one place.** Merge `SegmentTable` and
   `MutableTableProvider` into one provider over `TableSnapshot`; introduce `SegmentIndex` and
   move stats, bloom, inverted and range pruning behind it.
3. **The star-tree stores DataFusion's partial state.** Nodes store partial-aggregate state
   built by DataFusion's own accumulators (open decision 6); delete the star-tree's own
   aggregate code, `SegmentQueryExec` and the listed consequences. The cut-over uses a logical
   rule that emits an extension node, whose planner adds the star-tree's state beside
   `Partial(scan)` under DataFusion's `Final` aggregate. Replacing only the scan cannot work,
   because DataFusion's logical aggregate has no partial mode.
4. **DataFusion's footer cache.**

Upsert deletes are written to Iceberg alongside this phase (open decision 8(a)).

Delivery is at-least-once: duplicates after a failure or a re-read are accepted, and nothing is
built to imitate exactly-once.

Done when: every `assert_uses_index` case passes, the benchmark is within noise of the
Phase 0 baseline or better, and `query_exec.rs` no longer exists in its current form.

FLA-200 baseline: Done when also checks Q35 and Q36 (tenant event list, about 9.1 s) and the other DataFusion-scan queries (Q12, Q16, Q20, Q24, Q30, Q31, Q33, Q37 to Q41, Q46, Q47 and Q48) against it.

### Phase 5: Crates

- Split into the three crates.
- Compaction, retention and snapshot expiry are **not** in this phase (open decision 2,
  decided 2026-12-12: wait for upstream iceberg-rust). Until then a table's data files,
  snapshots and, once FLA-254 lands, delete files grow without bound. A user who needs
  maintenance sooner can run it from another Iceberg engine (for example Spark's
  `rewrite_data_files` and `expire_snapshots`) through a REST catalog, which principle 9
  already requires FlareDB to tolerate.

Done when: `cargo tree -p flaredb-engine` shows no `rdkafka`.

## To verify in Phase 0

| Question | Why it matters | What is known |
|---|---|---|
| Does DataFusion's `FileMetadataCache` key correctly for versioned S3 objects and files whose footer size changes? | Decides whether `parquet_metadata_cache.rs` (2.6k lines) can go | **Answered 2026-12-06: replace with listed gaps.** It keys by the bare object path and validates on size + last-modified only, so it cannot see two buckets apart (a wrong-footer risk when their objects share size and second), and a versioned replacement with unchanged size/mtime validates as fresh. It does cache footers, does keep page indexes when the caller asks for them, and its byte-bounded LRU is better than our entry count. The FLA-120 guarantee becomes the storage provider's job: supply `PartitionedFile` identity that matches the live object (Iceberg gives the size from its manifest, and a fixed time is sound because data files are immutable and uniquely named). Table, prototype numbers and the four-step recommendation: [Footer cache](#footer-cache-fla-196). See open decision 7. |
| Does `TopKPushdown` change any plan today? | Decides whether it is deleted in Phase 1 or 4 | **Answered 2026-12-06: no — plans are identical, so delete it; no timing run is needed to decide.** A comparison suite (`tests/topk_pushdown_comparison.rs`) plans every `ORDER BY … LIMIT` / `LIMIT … OFFSET` shape through two sessions that differ only in whether the rule is registered: single- and multi-segment, ASC and DESC, filtered and unfiltered, a small offset and the back-half offset the rule's flip branch targets, plus a star-tree `GROUP BY … ORDER BY count DESC LIMIT`. Every plan is identical (only the scan-lease namespace and the `DataSourceExec` file-group order, both decided outside the rule, are normalised), and `TopKPushdown::optimize` applied directly to the DataFusion-only plan returns it unchanged. The rule's trigger pattern (`GlobalLimitExec → SortExec` with `fetch=None` → `CoalescePartitionsExec`) appears zero times in those plans and zero times across the 275 committed `tests/integration/snapshots/*.snap` plans. It is not dead code by accident: a hand-built instance of its documented pattern still rewrites to a per-partition `SortExec(TopK)` under a `SortPreservingMergeExec`, which is equivalent to the plan DataFusion already produces — the only structural difference is that the rule keeps a redundant `GlobalLimitExec(skip=0)` on top (`topk_pushdown.rs:172-174`), which DataFusion's plan does not have. **Why it never fires:** `EnsureRequirements` (`datafusion-physical-optimizer-55.1.0/src/optimizer.rs:136`) runs before `LimitPushdown` (`:162`), and its `parallelize_sorts` (`ensure_requirements/enforce_sorting/mod.rs:319-360`) replaces coalesce-then-sort with a per-partition `SortExec(fetch, preserve_partitioning=true)` under a `SortPreservingMergeExec(fetch)`. The sort's fetch comes from `add_sort_above` via `add_sort_above_with_check` (`utils.rs:38-58`, `:114-124`); the merge's fetch is set by `parallelize_sorts` itself (`mod.rs:352-355`, `spm.with_fetch(fetch)`). `LimitPushdown` then folds `OFFSET` into the sort fetch as `skip + fetch` (`limit_pushdown.rs:232-250`, `with_fetch(skip_and_fetch)`), keeping the `GlobalLimitExec` only to apply the skip. The only thing in the rule with no DataFusion equivalent is the back-half **flip**: no DataFusion 55.1 rule reverses the sort to avoid a large `OFFSET`. It is dead for the same reason as phase 1 — it is phase 2 of the same rewrite, entered only after phase 1 matched, and phase 1 never matches. It is also not a TopK pushdown, and it is gated on `Precision::Exact` row counts (`topk_pushdown.rs:198-213`), so it can never fire on a filtered scan. With both phases unreachable there is nothing left in the rule, so **delete it in Phase 1** (which also removes its production-session registrations in `main.rs:400`, `http_api.rs:1006` and `read_replica.rs:250`, plus the tests' own busywork). If a large-offset reverse scan turns out to be worth having, it belongs in its own ticket as a general rule over statistics, not hidden in this one. Timing evidence: measured anyway, because the ticket asks for plans *and* timings. `tests/topk_pushdown_benchmark.rs` (6,000,000 rows over 6 sealed segments, median of 20 release-mode runs after one warm-up, on a quiet 10-core Apple M1 Max / 32 GB / macOS 27.2.1; the with-rule session always runs first) gives with-rule vs without-rule: `ORDER BY … ASC LIMIT 3` 11.50 vs 11.54 ms, `DESC LIMIT 3` 11.66 vs 11.75 ms, filtered `ASC LIMIT 3` 64.02 vs 65.15 ms, `LIMIT 3 OFFSET 1` 11.41 vs 11.61 ms, and back-half `LIMIT 3 OFFSET 5999990` 3046.42 vs 3042.99 ms. Every pair is within 2%, and an earlier full run of the same benchmark put the same shapes at 11.43/11.22, 11.50/11.65, 63.78/63.24, 11.81/11.71 and 3199.76/3075.82 ms — the sign of the delta is not stable, which is what identical plans predict. The back-half row is the most expensive shape by three orders of magnitude and is still identical in both sessions: DataFusion answers a 6M-row offset by fetching all 6M rows through the Top-K and dropping the first 5,999,990, so neither session reverses the scan — the flip branch is unreachable. |
| Can the vendored `iceberg-rust` patch be dropped or shrunk? | 132k lines of fork | **Answered 2026-12-06: shrunk, not dropped — see [the vendored patch after the reset](#the-vendored-patch-after-the-reset).** Lease admission, prepared admission, the retirement reference constructor and exact-id expiry lose their last caller in Phase 3; the footer and decoded-column cache seams, the upsert row selection and a one-line panic fix stay. The fork itself cannot go while FlareDB is on DataFusion 55: no released `iceberg-rust`/`iceberg-datafusion` accepts it. |
| Is native Parquet bloom-on-read acceptable on S3 once footers are cached? | Decides whether custom plan-time bloom pruning stays | **Answered 2026-12-07: replace — native wins cold and on `IN`, and plan-time pruning's one advantage is a warm cache hit that costs 3× the bytes to build.** Measured by `tests/integration/fla198_bloom_measurement.rs` on 50 `memory://` segments (10,000 rows, 2,000-row groups, embedded bloom on a high-cardinality `event_id`, identical min/max sentinels in every segment so statistics can never prune and only a bloom filter can). Both arms run the real `SegmentTable` provider and differ in exactly two session fields (`ScanBloomPolicy`): plan-time pruning on with on-read off (today) versus plan-time off with on-read on (native). One counting `ObjectStore` on the session sees **every** read on both arms — plan-time footers, plan-time bloom loads and execution — because plan-time now resolves the store from the `RuntimeEnv` like execution does. Requests / bytes / segments opened for a present value, an absent value, and an `IN` of three: **cold** today 357 / 1,164,607 / 50, 350 / 1,111,420 / 50, 203 / 758,459 / 50; native 204 / 359,957 / 50, 200 / 320,840 / 50, 201 / 333,656 / 50. **Warm** today 4 / 51,285 / **3**, 0 / 0 / **0**, 50 / 640,907 / 50; native 53 / 244,077 / 50, 50 / 205,600 / 50, 51 / 218,416 / 50. Planning plus execution, cold: today 44.5 / 22.9 / 30.0 ms, native 16.4 / 15.7 / 17.1 ms; warm: today 6.5 / 3.0 / 28.4 ms, native 11.9 / 11.1 / 15.2 ms. Three facts decide it. (1) **The cold pass decides, and native wins it outright**: today's arm spends 250 bloom reads and 1,028,000 bytes per cold query because our loader issues one bounded read per (row group, column) — 5 per segment here — where DataFusion's opener coalesces a file's column bitsets into **one** read (50 reads, 205,600 bytes total). So the same bitsets cost today 5× the requests and 5× the bytes, and today is 1.5–2.7× slower cold (44.5 vs 16.4 ms, 22.9 vs 15.7 ms, 30.0 vs 17.1 ms). **Plan-time bloom pruning is therefore never free on first contact**: it must itself read each candidate object's footer and bitset before it can exclude the segment. That is also why its warm absent result is 0 requests — the bitsets are cached on the segment handle after the first query, so the cost is paid once rather than per query. `tests/integration/managed_point_filter_pushdown.rs` now asserts this directly: a bloom-negative candidate has zero row-data reads but does issue footer and Bloom probe reads. (2) **Our pruning cannot see `IN` at all**: `collect_equality_predicates` (`src/table_provider.rs:830`) matches only `Expr::BinaryExpr(Eq)`, so an `IN` of three never loads bloom and scans every segment — 640,907 bytes warm and 28.4 ms, against native's 218,416 bytes and 15.2 ms. That is the single largest gap in the table and it is a missing feature, not an inherent cost. (3) **Plan-time pruning's only win is a repeated equality**, where it is genuinely excellent: 3 of 50 segments, 4 requests, 51,285 bytes, and an absent equality prunes to zero reads because the whole decision happened at planning. Native cannot match that, because it must open every file to reach its bitsets — but it pays for that reach once at 205,600 bytes, whereas today's arm pays 1,028,000 for the same information. **Recommendation: replace, in the order Phase 1 already plans.** Native is cheaper cold on all three shapes, cheaper warm on `IN`, and never re-reads a footer (0 footer requests warm in both arms). **Deviation from this ticket's design line, stated plainly:** both arms read through FlareDB's own `CachedParquetFileReaderFactory` and `ParquetMetadataCache` (`src/parquet_metadata_cache.rs`, wired at `src/table_provider.rs:465-497`), not DataFusion's `RuntimeEnv` `FileMetadataCache`, because both arms now run the real `SegmentTable` provider. The bloom answer does not depend on which footer cache serves the footer: a bloom bitset lives outside `ParquetMetaData` and is fetched by a plain ranged read, so neither cache can hold it, and FLA-196 measured DataFusion's cache giving the same 0 warm footer reads. No fourth seam was added for that reason. The two blockers FLA-132 cited are no longer load-bearing: footers are cached, and the bloom bitsets that are not cached are still cheaper per query than our own loader's version of the same bytes. The one regression to design around is decoding the same cached segment repeatedly at 3 segments instead of 50: keep a cheap warm path for repeated point lookups (a decoded-column or bitset cache), or accept the regression, which is larger than a rounding difference and should be quoted as it measures: a warm repeated present-value lookup costs 53 requests / 244,077 bytes against today's 4 / 51,285 — **13× the requests and 4.8× the bytes** — and a warm absent lookup costs 50 requests / 205,600 bytes against today's **0 / 0**. Today's figures are only reachable after paying the 1 MB cold build, which is the trade: native pays per query, plan-time pruning pays once. Do the `IN` gap either way: it is worth 66% of warm bytes on that shape and is a few lines in `collect_equality_predicates`, independent of which bloom path survives. Caveats: `memory://` has no network latency, so these are request and byte counts plus in-process timings, not cold-S3 latency; warm request counts are byte-identical across runs, while cold moves about 2% because concurrent segments initialise their lazy bloom cells in a different order. |
| Is `cube_index` enabled by any deployed configuration? | Safe to delete in Phase 1 | **Answered 2026-12-05: no.** No production code path passes a cube config, and the table configuration format has no cube field, so no deployment can enable it. |
| Is star-tree partial state expressible as DataFusion partial-aggregate output for every supported function, including HLL? | Core of Phase 4 | **Answered 2026-12-06: yes for every function, with two small storage changes.** DataFusion 55.1's state layouts match the star-tree's stored types for `COUNT`, HLL and `Int64`/`Float64` metric columns, and a spike (`tests/integration/star_tree_partial_state_spike.rs`) proves it through `StarTreeQuerier`: `AggregateExec(Final)` over the union of star-tree state and `AggregateExec(Partial)` over a raw scan returns the same answer as a plain aggregate, grouped and ungrouped, with NULLs. Two gaps need storage work: `SUM`/`MIN`/`MAX` return their accumulator seed instead of NULL so an all-NULL group diverges (closed by FLA-261), and `SUM` on unsigned / `MIN`/`MAX` on narrower or unsigned or `Float32` columns cannot supply DataFusion's state type as stored. Per-function mapping: [Partial-state mapping](#partial-state-mapping-fla-199). |

### Partial-state mapping (FLA-199)

DataFusion 55.1's partial state per function is read from the accumulator's own
`state_fields` (the same call `AggregateExec(Final)` uses to build its merge
expressions), not from documentation. "Star-tree stores today" is what
`star_tree/aggregate.rs` writes and `format.rs` serializes; a node holds one
value per metric.

| Function | DataFusion 55.1 partial state | Star-tree stores today | Exact? |
|---|---|---|---|
| `SUM(int)` | Coerced: `Int8`/`Int16`/`Int32` ⇒ `Int64`, `UInt8`/`UInt16`/`UInt32` ⇒ **`UInt64`**, `Int64` ⇒ `Int64`; nullable; empty accumulator state is NULL | `Int64` widened sum, NULL until a value is seen | `Int64` sources only; **unsigned sources cannot supply `UInt64` state** |
| `SUM(float)` | `Float64` (`Float32` is coerced up to it); nullable; empty state is NULL | `Float64` widened sum, NULL until a value is seen | Yes for `Float64`/`Float32` |
| `COUNT(*)` | `Int64`, **non-nullable**, counts rows | `Int64` `*_COUNT`, counts rows | Yes |
| `COUNT(column)` | `Int64`, **non-nullable**, counts non-NULL values | `Int64` non-NULL count (`NON_NULL_COUNT_TAG` = 5, FLA-191) | Yes |
| `MIN`/`MAX(int)` | `Int64` for an `Int64` source; **keeps the source type** otherwise (`MIN(int32)` ⇒ `Int32`, `MIN(uint64)` ⇒ `UInt64`); nullable; empty state is NULL | `Int64` widened (every integer width), NULL until a value is seen | Only for `Int64` sources |
| `MIN`/`MAX(float)` | `Float64` for a `Float64` source; **`Float32` for a `Float32` source**; nullable; empty state is NULL | `Float64` widened, NULL until a value is seen, ordered by IEEE 754 total order | Only for `Float64` sources |
| `DISTINCT_COUNT_HLL` | `Binary` field `hll_sketch`, nullable, holding `HyperLogLog::serialize()` (`[log2m] ++ registers`) | `Binary`, the same `HyperLogLog::serialize()`, merged with `HyperLogLog::merge` | Yes, byte-identical; `log2m` must agree (`DEFAULT_LOG2M` = 8) |

**Two storage changes, both small; the first is done (FLA-261).** The state-type
column above is measured, per source type, through DataFusion's own coercion and
`state_fields` (see `source_type_state_types_vs_star_tree_storage` in the spike):

1. Done: `SUM`/`MIN`/`MAX` of a node that saw no non-NULL value is stored and
   returned as NULL. Before, the accumulator seed was stored, so an all-NULL group
   gave a non-NULL sentinel where SQL says NULL.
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

`StarTreeQuerier` declares `SUM`, `MIN` and `MAX` fields nullable and `COUNT` and
HLL fields not: a NULL under a non-nullable declaration is rejected at
`RecordBatch` construction.

`AVG` is not a gap in this mapping, because it is not star-tree-expressible as one
metric at all: DataFusion's `avg` state is two fields (`UInt64` count and `Float64`
sum), while a star-tree node stores one value per metric. `AVG` was never in the
star-tree's function set (`star_tree/config.rs`) and is out of scope here;
supporting it would mean storing both count and sum. That is a different decision
from whether the functions that *are* supported can feed a `Final` aggregate.

**The spike.** `tests/integration/star_tree_partial_state_spike.rs` reads state from the
production `StarTreeQuerier` and runs `AggregateExec(Final)` over
`UnionExec(star-tree state, AggregateExec(Partial) over a raw scan)`, comparing it
with a plain `AggregateExec(Single)`, grouped and ungrouped, with NULLs present.

Narrower tests pin the limits above so the table cannot drift from the code: an
all-NULL group driven through both plans, the state type measured for every source
width `Int8`–`UInt64` and `Float32`/`Float64` against the stored type, the NULL
state of an all-NULL node, and `avg`'s two-field state.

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

"Post-reset verdict" means after Phase 3 as written: the three retirement modules, most of
`file_lifetime.rs`, `read_lifetime.rs`, `deadline_storage.rs` and `LifetimeExec` are gone,
and a query pins an Iceberg snapshot instead of taking a lease.

| Hook / entry point | Callers in `src/` | Purpose it serves | Verdict after the reset | Upstream equivalent at `665c64e` |
|---|---|---|---|---|
| `ParquetReadHooks` (trait), `ParquetReadContext`, `ScanLease` (`arrow/reader/hooks.rs`) | `cache_hooks.rs:186`, `scan_segment.rs:468` (`VisibilityHooks`), `tests/integration/iceberg_mor_postdelete.rs:1608` | Umbrella trait the four methods below hang off; `ScanLease` is the opaque guard `admit_tasks` returns | **Keep the trait, delete `ScanLease`.** `admit_tasks` is the only producer of leases and it goes with retirement; `wrap_reader`, `read_raw` and `row_selection` are still needed | **None.** No hook, factory or reader-replacement seam exists at the pin or on `main` |
| `wrap_reader` | `cache_hooks.rs:233` → `metadata_hooks.rs:257` `wrap_reader_with_lifetime` → `metadata_hooks.rs:285` `wrap_metadata_reader` | Footer cache for every Iceberg data and delete file; the same wrapper also acquires the per-reader S3 lease (`LeasedIcebergReader`) | **Keep the cache half, delete the lease half (`LeasedIcebergReader`, `ensure_lease`; keep `CachedIcebergReader`).** Caveat: the design's "Caches" table hands Parquet footers to DataFusion's `FileMetadataCache` *subject to* the open check in the row above. If that check says DataFusion's cache covers versioned S3 objects and drifting footer sizes, this hook loses its purpose too and the patch shrinks further. That decision belongs to whoever answers the footer row, not to this ticket | **None.** `ArrowFileReader` is constructed inside `pipeline.rs` with no injection point; `record_batch_transformer` is `pub(crate)` |
| `RawParquetScan` + `read_raw` | `cache_hooks.rs:261` `read_raw` → `cache_hooks.rs:78` `raw_stream`; `scan_segment.rs:511` forwards it | Decoded-column cache: hands Iceberg's already-planned physical scan to a DataFusion `CachedParquetSource` so decoded columns come from the worker cache | **Keep, but its only implementation must be rewritten.** Decoded columns are an explicit Phase 0 keeper, and `read_raw` is the only seam that lets a DataFusion source replace Iceberg's stream for an eligible whole file. Today `raw_stream` is built around leases: it calls `acquire_scan_lease` (line 82), folds `lease.generation()` into the cache identity (line 105), and wraps the plan in `file_lifetime::LeaseExec` (line 174). Phase 3 deletes all three, so this is real work in the 549→400 estimate | **None.** `TableScan::to_arrow` builds its own `ArrowReaderBuilder` and the per-file task reader is private |
| `row_selection` | `scan_segment.rs:524` (`VisibilityHooks`) | Upsert validity as a Parquet `RowSelection` intersected with Iceberg deletes and predicates | **Keep, but narrow the claim.** It is the only way to apply validity on an **Iceberg** read, where deletes are already resolved inside Iceberg's pipeline and there is no DataFusion `ParquetAccessPlan` to extend. The owned-table path after Phase 4 does not need it: `table_provider.rs:839`'s `build_access_plan_from_bitmap` already turns validity into a Parquet access plan over `DataSourceExec` (design target: "DataSourceExec over Parquet (row selection)"). So the hook survives for foreign and owned-Iceberg snapshots, not as the general validity mechanism | **None.** Upstream builds a `RowSelection` internally for predicate pruning and for positional deletes (`positional_deletes.rs:35`), but offers no external contribution point |
| `admit_tasks` | `cache_hooks.rs:187`, `scan_segment.rs:469` (validates the frozen visibility map, then forwards) | File leases acquired at planning time and held for the stream's life; also the check that a frozen upsert visibility map covers every admitted file | **Delete the lease part; fold the visibility check into plan construction.** With snapshots pinned by Iceberg, `admit_tasks` has no work left except a map lookup that `scan_segment` can do itself. `ScanLease` disappears with it | **None** |
| `PreparedTableScan` / `prepare_with_hooks` (`scan/mod.rs`) | `scan_segment.rs:335` builds it, `scan_segment.rs:365` stores it, `scan_segment.rs:428` streams it | Metadata-only admission: plan tasks once, hold the leases, then open fresh readers per execution without re-planning | **Delete.** Its whole reason is that leases must outlive planning. Pinning the snapshot replaces it: `scan_segment` can call `table.scan()...build()?.to_arrow_with_hooks(hooks)` per execution | **Partly.** `TableScan::plan_files`, `TableScan::to_arrow` and `ArrowReader::read` are already public, so re-planning per execution works upstream today; only the hook injection is missing |
| `to_arrow_with_hooks` (`scan/mod.rs`) | `scan_segment.rs:428`; `PreparedTableScan::to_arrow` calls it with its stored hooks | Threads hooks into the per-scan `ArrowReaderBuilder` | **Keep, narrowed to the two-line builder call it already is.** This replaces `PreparedTableScan::to_arrow` | **None.** `to_arrow` takes no options at the pin; `ArrowReaderOptions` as a `to_arrow` parameter arrives upstream in #3514, after this commit |
| `IcebergParquetReadHooks` + `IcebergParquetReadHooksFactory` (`datafusion/.../physical_plan/scan.rs`) and `IcebergTableScan::new(state, ...)` | `cache_hooks.rs:57` `WorkerIcebergReadHooks::extension` installs the factory; `scan_segment.rs:623` `storage_hooks` reads it back; `main.rs:390` and `read_replica.rs:272` register it on the `SessionConfig` | Routes foreign-Iceberg SQL (through `iceberg-datafusion`'s `IcebergTableProvider`) into the same worker caches, and makes `IcebergTableScan` admit tasks during async physical planning | **Keep.** This is the only path by which foreign Iceberg tables reach the caches, and Phase 3 does not remove foreign tables. The `Session` parameter on `new` exists for that admission; if `PreparedTableScan` goes, `new` can go back to being synchronous and the factory alone survives | **None.** Upstream's `IcebergTableScan::new` takes no `Session`; nothing pulls worker state out of the `TaskContext` |
| FileIO `cache_identity` (`io/file_io.rs`) | `metadata_hooks.rs:53` (cache key) and `metadata_hooks.rs:114` (retirement key) | Process-local identity so two identically configured `FileIO`s (especially memory/custom stores) cannot alias each other's cache entries | **Keep, and it stays necessary.** The cache-key half is independent of retirement: without it, two separately constructed `FileIO`s with the same configuration produce the same footer cache key. Delete only the retirement-key call site | **None.** `FileIO` has no identity; `serialize_all` exists but identical configs serialise identically |
| `expire_snapshots`: exact-id-only mode (`transaction/expire_snapshots.rs`) | `iceberg_sink.rs`'s owned exact-id expiry, reached only from the owned retirement authority | Expire exactly the snapshots a retirement root proved unreachable, ignoring age-based selection, and assert every non-`main` ref in the same commit | **Delete.** The action itself is upstream, and its caller is deleted in Phase 3. Phase 5 snapshot expiry wants the upstream age/`retain_last` behaviour, not exact-id selection. Note that the "What is known" cell was wrong on this point: upstream at the pin already has `expire_snapshots` (`Transaction::expire_snapshots`, `expire_snapshot_ids`, `expire_older_than_ms`, `retain_last`, PR #2591 in the v0.10.0 changelog) | **The action, yes.** `expire_snapshots()` with `expire_snapshot_ids`, `expire_older_than_ms`, `retain_last`, `history.expire.*` defaults and per-branch retention. **Missing:** the exact-id-only mode and the all-refs requirement. Same code on `main` |
| `TableCommit` snapshot-reference constructor (`catalog/mod.rs`) | `iceberg_sink.rs`'s owned reference publication; production callers: none (only the reference-race test) | Publish a branch/tag reference with a UUID and per-ref requirement in one commit, under the owner gate | **Delete.** Its only caller is the retirement gate's reference-race test, and that gate goes in Phase 3. Upstream's `TableCommit` builder is `pub(crate)`, which is why this constructor had to live in the fork; if Phase 5 needs branch publication, `TableUpdate::SetSnapshotRef` is public and the requirement list can be rebuilt through a small upstream addition | **Partly.** `TableUpdate::SetSnapshotRef` is public; `TableCommit`'s builder is `pub(crate)`, so it cannot be constructed outside the crate |
| `admit_current_table` (`datafusion/.../table/mod.rs`) | `managed_query.rs:258` — its **only** caller | Load one authoritative table view for the query, through the catalog rather than the provider's cached copy | **Keep the capability, but the caller must be re-homed.** A query still needs one pinned snapshot, and foreign tables still reach Iceberg through `iceberg-datafusion`. As written, Phase 3 deletes `managed_query.rs` (design "Snapshots"), which removes this call site and leaves the provider's own `scan()` reloading the table per scan, so one query spanning two scans could see two snapshots. Whatever replaces `managed_query.rs` must call this; if nothing does, the verdict becomes delete | **None.** Upstream's `IcebergTableProvider` exposes no way to reload its table |
| `strict_metrics_evaluator` `#[cfg(test)]` (`expr/visitors/mod.rs`) | none in production | Silences a dead-code warning once the crate is built as a path dependency | **Keep, or drop with the lint.** Upstream `main` now calls it from a `#[cfg(test)]` path in `parquet_writer.rs`, so the marking may become unnecessary | **Fixed upstream in effect** (the module has a test-only caller on `main`); not at the pin |
| `object_cache.rs`: `snapshot.schema(table_metadata)?` replacing `snapshot.schema_id().unwrap()` | none directly; reached through every Iceberg manifest-list load | Replaces a panic on a snapshot with no `schema-id` (legal in v1 metadata) with an error | **Keep.** A one-line panic fix in Iceberg's own metadata cache, unrelated to retirement. It is the smallest independent hunk in the patch | **Fixed differently upstream.** `main` removed `schema-id` (and format version) from the manifest-list cache key entirely (PR #3235, 2026-09-21; PR #3259, 2026-09-22), which deletes the `unwrap`. Still present in the latest release, `v0.11.0` |

Removed by FLA-265: the `row_selection` hook and `VisibilityHooks`, its only
user, are gone with the owned Iceberg read path, so the table above records the
state before that change.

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
`feature/fla-196-datafusion-cache-prototype` that routes the native `SegmentTable`
scan through the `RuntimeEnv` cache manager.

DataFusion's pieces are: `CacheManager::get_file_metadata_cache`
(`cache_manager.rs:402`) returning `FileMetadataCache = dyn Cache<Path,
CachedFileMetadataEntry>` (`:90`); `CachedFileMetadataEntry::is_valid_for`, which
compares size and last-modified only (`:284-287`); a byte-bounded LRU
`DefaultCache` (`default_cache.rs:97-150`) with a 50 MiB default
(`cache_manager.rs:38`); `DFParquetMetadata::fetch_metadata` (`metadata.rs:188-242`),
which checks that cache and **writes an upgraded page-index copy back** on a
footer-only hit (`:228-234`); and
`datafusion-datasource-parquet::CachedParquetFileReaderFactory` (`reader.rs:122-163`),
which feeds `ParquetFileReader` and its cache (`:273-295`).

| Requirement our cache meets | Where it is today | DataFusion 55.1 covers it? |
|---|---|---|
| **Local key**: absolute path, validated on every lookup by size + mtime, so a compaction/retention replacement invalidates | `CacheKey::Local`, `parquet_metadata_cache.rs:61-62,110-166,362-427` | **Yes.** Key is the object path (`cache_manager.rs:90`); validation is size + last_modified (`:284-287`); `DefaultCache` is LRU with byte accounting (`default_cache.rs:97-150`). The prototype's local arm stats the file to build `ObjectMeta`, which is what the validation needs. |
| **`Immutable` key mode**: object-store URL keyed per URL with no per-lookup validation, footer offset from a live `HEAD` at cold load | `get_or_load_immutable`, `parquet_metadata_cache.rs:446-489`; `ReaderMode::Immutable`, `:571-576,607-621,685-688` (no remaining production caller — `new_immutable` is only reached via `new_versioned`) | **Replaced, with a behaviour change.** DataFusion always goes through `is_valid_for`, so it never has a "no validation" mode. That is a net gain for correctness, but it moves the FLA-120 guarantee from the cache to the caller: `fetch_metadata_from_store` uses `self.object_meta.size` (`metadata.rs:293`) and `ParquetFileReader::get_metadata` passes `partitioned_file.object_meta` verbatim (`reader.rs:273`), so whoever builds the `PartitionedFile` must supply live identity. Measured: the catalog-size arm fails FLA-120 (`catalog_size_wiring_misreads_after_a_same_key_growth`), the HEAD arm passes it. |
| **Native/versioned key**: authority + path + size + last_modified + `e_tag` + `version`, plus the reader's decode options and requested index coverage | `CacheKey::Configured`, `parquet_metadata_cache.rs:274-324` | **No.** The key is the bare object path (`cache_manager.rs:90`); validation ignores `e_tag` and `version` (`:284-287`). Measured: an entry whose e_tag and version changed but size and mtime did not is reported valid (`datafusion_metadata_cache_ignores_etag_and_version_in_validation`). The reader-option part has no analogue either: one entry per path, so a caller that wants footer-only and a caller that wants index coverage share the slot. |
| **Store authority in the key** (our fix for cross-bucket collisions) | `store_authority` composed into the key, `parquet_metadata_cache.rs:543-554,685-688`; test `immutable_footer_cache_key_is_bucket_qualified` (`src/table_provider.rs:2207`) | **No — and it is a correctness risk, not just a miss.** The key cannot tell two buckets apart. Measured: with two buckets holding different objects at one relative path and one `RuntimeEnv`, the cache holds `entries=1` and both buckets evict each other (`datafusion_metadata_cache_thrashes_on_cross_bucket_same_path`, reads asserted). Worse, when the two objects have the same size and the same `last_modified` — S3 timestamps are second-granular — `is_valid_for` accepts bucket A's entry for bucket B's file, so B is served A's footer (`same_path_same_identity_crosses_buckets_with_a_wrong_footer`). Mitigation: one `FileMetadataCache` per store authority, or authority-qualified paths. Both are choices about how we own and share the cache rather than DataFusion internals, but they change what a shared cache means across buckets, so the choice is recorded as open decision 7. |
| **Page indexes cached with the footer** and upgraded without re-reading the footer | `get_or_load_versioned`, `parquet_metadata_cache.rs:300-324`; policy-qualified key `:300-302`; tests `required_page_indexes_upgrade_cached_footer_without_rereading_it`, `actual_segment_table_selective_sql_reuses_page_indexes_with_zero_or_enabled_decoded_budget` | **Yes, if the caller asks for it.** `fetch_metadata` reuses a cached entry and, on a footer-only hit with an index wanted, loads the index and stores the upgraded metadata (`metadata.rs:228-234`). The stock factory never exercises that: the opener always requests `PageIndexPolicy::Skip` (`opener/mod.rs:909-910`, forwarded at `reader.rs:285-291`), so a bare drop-in re-fetches index bytes on every filtered scan (294 vs 169 warm bytes here). A factory that requests `Optional` closes the gap: the prototype's `PrefetchingParquetFileReaderFactory` makes the warm filtered scan cost exactly the no-index figure (169 bytes, identical ranges), and `actual_segment_table_selective_sql_reuses_page_indexes_...` goes from failing to passing. The opener's own comment confirms the intent (`opener/mod.rs:1722-1727`: a reader may return cached indexes even when not asked). |
| **FLA-120 footer-size drift**: cold footer offset comes from a live `HEAD`, never the catalog `size_bytes` | `get_or_load_native` / `get_or_load_immutable`, `parquet_metadata_cache.rs:258-268,446-489`; `tests/integration/fla120_s3_footer_size_drift_e2e.rs` | **Only if the caller supplies it.** Same cause as the `Immutable` row. Measured both ways on the prototype: with the catalog size the read fails (`Invalid Parquet file. Corrupt footer`), with one `HEAD` per file per planned scan `tests/integration/fla120_s3_footer_size_drift_e2e.rs` passes. Whether that HEAD is still needed after Phase 2 is a separate question — see open decision 7. |
| **Leased local aliases**: a hardlink generation tagged with the original segment path, so invalidating the source also drops the alias entry | `get_or_load_for_source`, `parquet_metadata_cache.rs:352-360,595`, `CacheEntry::original_source` `:68-75`; callers `table_provider.rs:462,503` | **No.** DataFusion's entry has no side tag: `CachedFileMetadataEntry` holds only `meta` and `file_metadata` (`cache_manager.rs:261-267`). The prototype drops `_original_source`, so invalidation follows the leased path only. With validation by size+mtime that is usually equivalent, but a same-size same-second replacement of the *source* would no longer invalidate the alias entry. |
| **Bounded memory and eviction** | entry-count LRU, `parquet_metadata_cache.rs:43-47,183-227` | **Better.** Byte-bounded LRU under `CacheManagerConfig::metadata_cache_limit` (`cache_manager.rs:38,357-363`), with real `ParquetMetaData::memory_size()` accounting (`metadata.rs:943-945`). Our cache bounds by entry count, not bytes. |
| **Miss counting for tests** (`miss_count`, `entry_count`) | `parquet_metadata_cache.rs:40,511-518` | **Partly.** `Cache::list_entries` gives hits and sizes (`default_cache.rs:278-292`) but there is no miss counter; a counting store is the replacement probe (used in the prototype). |
| **Invalidation after compaction/retention/recovery swaps a file** | `ParquetMetadataCache::invalidate` called from `compaction.rs:333,1288,1674`, `retention.rs:218`, `recovery.rs:771` | **Different mechanism.** DataFusion invalidates implicitly by size/mtime validation, so the five explicit calls go away — but only where the caller can supply reliable live identity. For a same-size rewrite within the same second, validation cannot see the change and the explicit call is the only safety. |
| **`enable_page_index` prefetch only for filtered scans** | `with_page_index_prefetch`, `parquet_metadata_cache.rs:636-639,840-849`, `table_provider.rs:614-615` | **Yes, by the same mechanism.** Pass `PageIndexPolicy::Optional` only from the factory used for filtered scans, exactly as our `page_index_prefetch` flag does. The stock factory passes whatever the opener chose (`reader.rs:285-291`), which is always `Skip`. |
| **Encryption bypass** (encrypted readers never enter the metadata cache) | `:284-288,841-846`; Iceberg: `metadata_hooks.rs:404-406` | **Yes.** `cache_metadata` is false when `parquet_encryption` is on and decryption properties are present (`metadata.rs:207-208`). The feature is off in this build, so today it caches unconditionally. |
| **Iceberg configured-reader hook**: cache keyed by authority + path + size + data sequence + schema + lease + full reader options, over an Iceberg-supplied reader | `get_or_load_reader`, `parquet_metadata_cache.rs:229-255`; `CachedIcebergReader`, `metadata_hooks.rs:382-422` | **Partly.** `CachedIcebergReader::get_metadata` is a plain get-or-load on a hashed key (`metadata_hooks.rs:401-421`), and could store into a `FileMetadataCache` under a synthetic key. What cannot move is the *factory*: `FileMetadataCache` is consumed by `ParquetFileReader` over an `ObjectStore` + `PartitionedFile` (`reader.rs:122-163`), so it cannot wrap or replace an Iceberg-provided `AsyncFileReader`. The hook would keep its wrapper and swap its backing store. |
| **Access-plan footer load that is guaranteed to warm the same entry the scan reads** | `table_provider.rs:669-682` calls `load_scan_footer` on the shared key | **Yes.** Calling `DFParquetMetadata::fetch_metadata` writes the entry the scan later hits, which the prototype does. It costs one extra cache lookup but no extra I/O. |

**Prototype results.** `tests/fla196_datafusion_cache_prototype.rs` (8 probes) on
`feature/fla-196-datafusion-cache-prototype`, counting `ObjectStore` wrapper around
`InMemory`, S3-shaped segments. Every row is an assertion:

| Probe | Result |
|---|---|
| Repeated query, footer range reads | 1st ≥1, 2nd and 3rd **0** — the footer cache works for the plain case. |
| Same-key replacement, size+mtime change | stale entry rejected, replacement's rows read. |
| Same-key replacement through the catalog-size arm | **fails**: `Invalid Parquet file. Corrupt footer`, because the footer offset came from the stale catalog size (`catalog_size_wiring_misreads_after_a_same_key_growth`). |
| Warm filtered query, stock factory, index off vs on | 169 vs **294** bytes; the extra `236..361` is index coverage re-fetched every query. |
| Warm filtered query, prefetching factory, index off vs on | 169 vs **169** bytes, identical ranges — the write-back retains coverage. |
| Two buckets, one relative path, one `RuntimeEnv` | `entries=1`, both buckets' footer reads ≥2 over three queries. |
| Two buckets, equal size and `last_modified`, different footers | `is_valid_for` accepts the other bucket's entry; the served footer has 2 rows where the file has a different one. |
| `is_valid_for` with changed `e_tag`+`version`, same size+mtime | **true**. |
| `fla120_s3_footer_size_drift_e2e` | pass on the live-identity arm (the catalog-size arm fails, as above). |
| `parquet_metadata_cache` unit tests | 21 pass, 4 fail. |
| `table_provider` unit tests | 41 pass, 2 fail. |
| `selective_scan_cache_e2e`, `native_cached_lifetime`, `segment_pruning_e2e` | pass. |
| `decoded_column_cache_e2e` | same 4 pre-existing failures as the base. |

The 6 failing unit tests are the hand-written cache's own assertions: 3 check
`ParquetMetadataCache::miss_count`/`entry_count`, which no longer exist on the
prototype path; 2 check `table_provider`'s `miss_count`/bucket-qualified key; and 1
(`native_selective_datafusion_scan_reuses_prefetched_page_indexes`) drives the *old*
factory directly and is not on the prototype path. The two old-cache page-index tests
that matter for the finding both pass once the prefetching factory is wired.

**Recommendation: replace, with these gaps named.** The page-index gap closes in the
same change with the factory below. The rest are real and are listed here rather than
left implicit: page-index retention is step 2; storage identity is step 3; Iceberg's
seam is step 4; and **cross-bucket keying, `e_tag`/`version` blindness and leased-alias
invalidation are not closed by this replacement** — each is recorded in open
decision 7, and a bare replacement would ship them. Steps:

1. **Delete the four key modes, the two reader factories and the entry-count LRU.**
   Load footers through `DFParquetMetadata` and the `RuntimeEnv` `FileMetadataCache`,
   with DataFusion's byte limit replacing our entry count. This is the bulk of the
   file.
2. **Keep a thin factory that asks for `Optional` when the scan has a predicate.**
   That is a few lines, it is what retains page indexes, and it removes the one real
   performance regression of a bare drop-in. The prototype proves it.
3. **Get storage identity from the storage provider, not a per-query HEAD.** The
   `PartitionedFile` must carry a size and `last_modified` that match the live object,
   because DataFusion validates on exactly those (`metadata.rs:293`, `reader.rs:273`).
   Under the target design the storage provider can supply both without touching
   storage: the Iceberg manifest gives the file size, and the modified time can be a
   fixed value because Iceberg data files are immutable and uniquely named — a file is
   never rewritten in place, so "same size" already implies "same object". (Manifests
   carry the size but not a modification time; the fixed time is what substitutes for
   it.) The prototype's live-identity arm shows the mechanism works; only the source of
   the two fields changes. If that is not enough, the alternative belongs to the
   storage provider, bounded by the scan fan-out: one extra round trip per file per
   planned scan against today's zero — about 19 serial rounds for 300 segments at the
   default 16-way cap (`query_exec.rs:124`, which Phase 4 removes). This is open
   decision 7.
4. **Do not move the Iceberg hook's seam yet.** Its wrapper can stay and store into a
   `FileMetadataCache` under a synthetic key; only its hand-rolled LRU goes. That
   keeps the vendored patch's cache seam alive, which answers the deferral in [the
   vendored patch after the reset](#the-vendored-patch-after-the-reset).

## FLA-254 spike: position deletes for replaced upsert rows

Spike branch `chore/fla-254-delete-files-spike` at base `b339cf8` (2026-12-13).
It changes no production behaviour. The evidence is the ignored test
`tests/integration/iceberg_position_delete_spike.rs` plus a prototype fork change in its own
commit (`FLA-254 spike: prototype row delta commit for data and delete files`).
Run the prototype with:

```bash
scripts/dev-build cargo test --locked --test integration iceberg_position_delete_spike:: -- --ignored --nocapture
```

The question: an upsert table's replaced rows are invalidated only in FlareDB's
in-memory validity registry, so every other Iceberg engine reads every version of
every key. The fix is to write Iceberg position deletes for the exact data file
and row position FlareDB already knows. This section answers what the pinned
iceberg-rust can do, how FlareDB reads a table that has deletes, when deletes
should be written, and whether validity could then be rebuilt from them.

### 1. Writing and committing: what the pin has, and the smallest addition

The vendored rev is `665c64e` (iceberg-rust 0.10.1, `Cargo.toml`), not the
`b4c73df` named by the stale panic comment in `tests/integration/iceberg_startree_e2e.rs`.
It has no position-delete writer and cannot commit a delete file:

- **File writer.** There is no position-delete writer in
  `vendor/iceberg-rust/crates/iceberg/src/writer/base_writer/` (only
  `data_file_writer.rs` and `equality_delete_writer.rs`). The generic
  `ParquetWriter` (`writer/file_writer/parquet_writer.rs:508-533`) can write any
  schema and derive its statistics, and the metadata-column helpers and reserved
  field ids for `file_path`/`pos` already exist (`vendor/iceberg-rust/crates/iceberg/src/metadata_columns.rs:48`),
  so the prototype writes the canonical two-column Parquet file through it and
  re-tags the resulting `DataFile` as `PositionDeletes`. That is evidence the
  file format is not the blocker; a first-class writer is convenience.
- **Commit.** At the pin, `Transaction` has only `fast_append` and metadata
  actions (`transaction/mod.rs:152-194`). `FastAppendAction` is the only snapshot
  producer, and its validation admits only `DataContentType::Data`; a delete file
  is rejected with "Only data content type is allowed". `SnapshotProducer` also
  hard-coded `ManifestContentType::Data` when it wrote added files; the prototype
  generalizes that path (`transaction/snapshot.rs:385-460`). The pieces below it are not missing:
  `ManifestWriterBuilder::build_v2_deletes`/`build_v3_deletes`
  (`spec/manifest/writer.rs:138,178`), manifest-list sequence-number assignment
  (`spec/manifest_list/writer.rs:208-235`), and summary counters for position
  deletes (`spec/snapshot_summary.rs:193-210`) all exist. The gap is the action
  that writes a separate `deletes` manifest and commits it with the data files.
- **v3 deletion vectors: read yes, write no.** The pin reads them:
  `DeleteVector::deserialize` (`delete_vector.rs:99`), Puffin blob loading in
  `arrow/caching_delete_file_loader.rs`, and a v3 DV end-to-end test in
  `arrow/reader/positional_deletes.rs:934`. It cannot write them: the Puffin
  container writer exists (`puffin/writer.rs`), but nothing serializes a roaring
  bitmap into a `deletion-vector-v1` blob or builds the delete-file descriptor
  (`referenced_data_file`, `content_offset`, `content_size_in_bytes`). v3 also
  forbids adding position delete files, so a v3 path would need the DV writer and
  its commit, not this action. FlareDB's own `classify_delete`
  (`iceberg_startree/build.rs:116-139`) still refuses `.puffin` and cites the old
  `b4c73df` comment, so it refuses a DV table even though the pinned reader
  supports it; that is a separate follow-up, not this spike.

The smallest addition is therefore a **row-delta action**, not a new file format.
The prototype adds `Transaction::row_delta()` and `RowDeltaAction`; it generalizes
`SnapshotProducer` to carry `added_delete_files`, writes the delete files as one
`deletes` manifest, and shares the append-like snapshot operation between
`fast_append` and the row delta. Measured with PATCHES.md's method (added lines
outside the first top-level `#[cfg(test)] mod tests`): **313 added lines, 23
removed (290 net)**, of which 119 are the new `row_delta.rs`; PATCHES.md's
production patch is 381 added lines, so the carried fork is 694. No new
dependency and no change to the reader.

Upstream status on 2026-12-13 (`main` head `07e77ea`):

| Piece | Pinned `665c64e` | Upstream `main` |
|---|---|---|
| Position delete Parquet writer | absent | `PositionDeleteFileWriter` (#2986, 2026-09-14), 277 production lines (954 with tests); `PositionDeleteInput` (#3230), 220 production lines (673 with tests) |
| Delete-file commit action | absent | still absent: `fast_append` still rejects delete files (`test_fast_append_rejects_delete_files`), `main` has no `RowDelta`; issue #1104, PR #2203 open, #2678 and #2785 closed unmerged (#2785 was 766 added lines) |
| v3 deletion vector writer | read only | read only; issue #2580 open ("Deletion-vector writer + RowDelta action") |

So a fork bump to upstream `main` buys the writer but not the commit. The
prototype is **carried** until upstream #2203 (or its successor) lands or the
implementation ticket replaces it; it has no fork tests (the ignored prototype
test is its evidence), re-checks each delete's `referenced_data_file` against
the live data files on every commit attempt, and refuses v3 tables. Its delete
writer emits one position delete file per data file; a multi-file position delete
has no manifest-level reference and cannot be race-checked. Prefer upstreaming it over carrying it long-term.

### 2. Reading: iceberg-rust applies position deletes; FlareDB's owned path breaks first

This is not only a reader question. **After the first delete commit the real
FlareDB owned-aggregate path errors before any reader runs.** The prototype's
hand-built `SegmentTable` in an earlier revision bypassed the planner and was
therefore not evidence; the current test drives the production owned path
(`SELECT COUNT(*)` routes an upsert aggregate through `SegmentQueryExec`, whose
hybrid split calls `capture_committed_snapshot`) and prints the refusal:

```text
before any deletes, owned query path COUNT(*)=4
after deletes, owned query path error: execute owned query: External error: owned recovery requires append-only snapshot history
```

- **iceberg-rust's reader itself applies them.** Delete files are planned into
  `FileScanTask`s (`scan/mod.rs`), routed by exact path and sequence number
  (`delete_file_index.rs:372-398`), loaded by `arrow/delete_file_loader.rs`, and
  applied as a Parquet row selection
  (`arrow/reader/positional_deletes.rs`; the end-to-end test at
  `positional_deletes.rs:934` covers a v3 deletion vector, and the
  equality-delete path is already exercised by
  `tests/integration/iceberg_mor_postdelete.rs`). The position-delete rule is
  `delete.sequence_number >= data.sequence_number`. The prototype reads the
  table through iceberg-rust's `TableScan` and through FlareDB's
  `IcebergScanProvider` and gets only the latest rows.
- **The owned query path fails because it assumes append-only history.**
  `hybrid_split` (`query_exec.rs:1814-1840`) calls
  `capture_committed_snapshot` for every owned aggregate; `committed_ancestry`
  (`iceberg_sink.rs:1207-1240`) accepts only `Operation::Append`, so a row-delta
  snapshot (operation `Overwrite`, as iceberg-java's `RowDelta` records) makes
  the query fail. Relaxing that one check is **not** enough:
  `live_data_files` (`iceberg_sink.rs:1302-1361`) rejects any delete manifest
  outright, and `live_data_files_in_manifest` (`:1364-1403`) treats a live entry
  with no adding snapshot or no `flaredb.segment_id` as an error. Those affect
  `capture_committed_snapshot`, `committed_data_files_from`
  (`:1153-1173`), startup recovery (`committed_recovery.rs`), `file_load`'s
  post-seal capture (`file_load.rs:386-397`) and
  `SealedPublication::read_sealed_keys` (`ingestion/publish.rs:109-118`).
- **The extra recovery/idempotency surface is larger than one check.**
  - `committed_ancestry` must accept a seal-shaped row-delta snapshot (segment
    id + watermark) and decide what to do with a delete-only reconciliation
    snapshot (skip it or give it a marker).
  - `live_data_files` must skip delete manifests and `live_data_files_in_manifest`
    must skip delete entries, while still requiring the adding snapshot/segment id
    for data entries. An externally rewritten/foreign data manifest must not make
    startup fail; it is either adopted under a segment id or explicitly rejected.
  - `files_added_by_snapshot` (`iceberg_sink.rs:1547-1584`) currently collects
    every added entry in every manifest of the snapshot. A row-delta seal that
    adds both a data manifest and a delete manifest would return two "data files";
    the reseal idempotency check (`commit_segment_internal`, `:970-980`) then fails
    "committed as 2 data files" and the partition stops. It must filter
    `ManifestContentType::Data`, so "idempotency unchanged" is false.
  - `SealedPublication::read_sealed_keys` and `publish_loaded_upsert` both capture
    the committed generation after a seal; they need the same accept-row-delta
    change before the next seal/load can proceed.
- **What the owned read paths do once the planner can capture the generation.**
  - *Native all-local read* (`SegmentTable`) turns the validity registry into a
    Parquet access plan and never reads delete manifests. It is correct while
    validity exists; it would serve replaced rows only if validity were dropped
    without a delete-aware native plan.
  - *Owned star-tree and inverted/range indexes*: `ParquetSegment` refuses the
    star-tree while its validity has invalidated rows (`can_use_star_tree` and
    `star_tree_request`, `parquet_segment.rs:1269-1318`), because a pre-aggregated
    value would include dead rows (the FLA-96 bug class). Inverted and range
    filters are composed with validity in `index_filter.rs`; every aggregate on an
    upsert table is routed through `SegmentQueryExec`
    (`star_tree/optimizer.rs:1235-1250`).
  - *Owned cold star-tree (incomplete).* `owned_hybrid_split` asks
    `segments_for_snapshot` for a Ready owned star-tree before the
    upsert gate (`query_exec.rs:1952-1966`), and that branch is not gated on
    upsert; a Ready artifact would serve cold `IcebergScanSegment`s whose
    `IcebergScanProvider` fallback does not apply validity. This is reachable:
    `main.rs` registers the owned catalog and `CREATE STARTREE INDEX` on it
    (`iceberg_startree/ddl.rs`) has no upsert check, so user DDL can build an
    owned upsert star-tree. The underlying bug is with the coordinator/Jason; not
    fixed in this spike.
    Removed by FLA-265: `owned_hybrid_split` and the owned cold star-tree no
    longer exist, and `CREATE STARTREE INDEX` on FlareDB's own tables is refused.
  - *Iceberg scan and foreign tables* (`IcebergScanProvider`):
    `to_arrow_with_hooks` applies deletes first; FlareDB's
    `VisibilityHooks::row_selection` intersects validity after the delete row
    selection (`iceberg_startree/scan_segment.rs:388-470`). The prototype reads
    through this provider with and without the decoded-column hooks.
  - *Decoded-column cache and row-count proofs*: the vendored pipeline makes the
    raw/cache replacement eligible only when `task.deletes().is_empty()` and no
    other row selection is needed (`arrow/reader/pipeline.rs:711-731`), and
    `VisibilityHooks::read_raw` returns `None` for a file with a validity bitmap
    (`scan_segment.rs:396-407`). Metadata-only `COUNT(*)` cannot undercount a
    deleted table either: `IcebergScanSegment` inherits the default
    `row_count() == None` (`segment_query.rs:439-444`), so the metadata path
    falls through to a real read. The prototype shares one decoded cache across a
    pre-delete and a post-delete read; safety comes from the pipeline gate, and
    the test only confirms latest-only through the hooked path (it does not
    assert cache hits).
  - *Star-tree over foreign Iceberg*: `classify_delete` accepts Parquet position
    deletes as an applied kind, `resolve_supported_snapshot` returns
    `is_merge_on_read=true`, and the build reads post-delete rows
    (`iceberg_startree/build.rs:116-149,158-205`); the prototype exercises the
    gate and `tests/integration/iceberg_mor_postdelete.rs` proves build/serve for deletes.
    Puffin deletion vectors are still refused there (the v3 note above).
  - **Key finding:** no audited read path serves a deleted row while validity is
    authoritative, and PyIceberg + iceberg-rust readers apply the deletes
    correctly. The blocking gap is the owned planner/recovery path above, which
    errors until it learns row-delta snapshots and delete manifests. The reverse
    risk remains: a future path that drops validity (section 4) must first learn
    to apply position deletes.
- **Validity rebuild is already delete-insensitive.** `rebuild_upsert`
  (`iceberg_sink.rs:203-223`) reads primary-key columns directly through
  `FileIO` (`read_pk_columns_via_file_io`, `iceberg_sink.rs:1449`) rather than
  through an Iceberg scan, so it still sees every physical row after deletes
  exist and derives the same winner bitmaps. That is what lets the owned
  validity remain correct once the planner is repaired.

### 3. Shape of the design: deletes at each seal, in the seal's own commit

**Recommendation: produce position deletes during the seal that succeeds the
invalidations, and commit them in the same row-delta snapshot as the new data
file.** The alternatives are a timer or a separate delete-only commit; both are
worse for the reasons below.

- **What is available when.** `Admission::append` already finds the previous
  location of every key. When that location is an immutable segment, it has the
  exact `segment_id` and `doc_id` (`upsert/manager.rs:701-778`; `doc_id` is the
  Parquet row position, assigned from file order in
  `stage_segment_index`, `upsert/manager.rs:344-396`). Today it only inserts those
  positions into the validity bitmap. The design adds a per-partition pending
  list of `(segment_id, doc_id)` under the same writer lock; the seal drains it.
- **Rows still in memory need no delete.** `MutableSegment::freeze_capture`
  returns only valid rows (`ingestion/mutable_segment.rs:3176-3200`), so a row
  invalidated before its segment seals is simply absent from the sealed data
  file. A seal writes deletes only for rows already committed to older data
  files. This is exactly the ticket's "a seal should simply not write them".
- **Where in the production path.** `Admission` (storage/validity) records the
  pending positions in the shared `PartitionUpsertManager`; `SealInput`/`seal_segment`
  (the one seal) carry them to a new gated `IcebergSink` commit method that writes
  one position delete file per referenced data file and commits them with the
  segment's data file in one row delta; `SealedPublication` then publishes the result. **The existing segment-id
  idempotency is not unchanged**: `snapshot_id_for_segment` still finds the
  snapshot by `flaredb.segment_id`, but `files_added_by_snapshot` must filter
  `ManifestContentType::Data` before the "exactly one data file" check, or a
  reseal of a row-delta seal fails and the partition stops. The sink is the right owner: delete-file writing and the commit are
  storage access, while the seal's ordering and retry stay in ingestion. The raw
  catalog cannot be used for this today: `IcebergSink::catalog()` returns
  `ReadOnlyOwnedCatalog` (`owned_catalog_read.rs`), which rejects direct
  `update_table` by design, so the commit must be a sink maintenance API under the
  same lock.
  - **FLA-253 wiring.** Its ignored upsert case calls
    `common::seal_with` directly, and `SealInput` has no manager handle today, so
    the helper needs one wiring change: drain the manager's pending positions into
    `SealSpec`/`SealInput` (the test body and its asserted rows stay unchanged).
    If that edit is not acceptable, the fallback is to commit the delete row delta
    from `SealedPublication`, which already has the manager and receives the sink
    in `read_sealed_keys(&sink, ...)`; that turns the FLA-253 case green with no
    test change but adds a second snapshot per seal and a crash window between the
    data append and the delete commit. The atomic `SealInput` route is recommended.
- **Pending-buffer lifecycle.** (1) Add a batch's positions to the pending buffer
  only in the same successful path that publishes the batch's sealed-row
  invalidations; `Admission::rollback_admission` must discard them on any failed
  row. (2) Drain a partition's positions only after `seal_segment` returns a
  commit outcome (`New` or `Existing`); `seal_with_retry` keeps them across
  retries. An `Existing` snapshot that predates the delete feature (a fast append
  with no delete files) cannot satisfy the deletes without a delete-only catch-up
  commit; the implementation must either commit that catch-up or fail the seal
  rather than silently drop the positions. (3) Buffer per table AND per replacing
  row's Kafka partition: the manager is table-wide, while seals and offset
  idempotency are per partition, so one partition's seal must not drain another's
  pending set. (4) Discard the buffer with the table generation on DROP, before
  a re-created table can reuse the name. (5) Crash argument: the buffer is
  memory-only; after a crash the startup PK rebuild plus Kafka replay from the
  committed watermark recompute the same invalidations (last-writer-wins), so
  the same positions are regenerated. The delete commit must therefore be
  idempotent per replacing row/segment, and startup reconciliation is the safety
  net.
- **Same-partition assumption (pre-existing).** This design assumes a primary key
  always arrives on one Kafka partition, as upsert already does:
  `apply_staged_segment_index` overwrites the shared table-wide index, and the
  topic must be partitioned by primary key (`docs/ARCHITECTURE.md` §9). If that
  assumption is ever relaxed, the pending buffer and the PK index both need
  cross-partition ownership; this spike does not change it.
- **Why not a timer or a separate delete-only commit.** A separate snapshot has
  no segment id/watermark, grows the snapshot history at a different cadence from
  seals, and makes recovery handle two snapshot shapes. A timer also widens the
  window in which another engine sees replaced rows after they are sealed and
  before the delete lands. Sealing already defines the durable visibility of
  FlareDB data to other engines (unsealed rows are not in Iceberg at all), so
  binding deletes to seals keeps the external view consistent: after each seal,
  other engines see exactly the rows FlareDB's validity considered live at that
  seal.
- **Commit size, file count and reader cost.** One extra data-free manifest, one
  small Parquet delete file per referenced data file, and one extra manifest list
  entry per seal that replaces rows. A seal replacing rows in K older data files
  writes K delete files in that one delete manifest; each is small, and a reader
  of a given data file still opens only the delete files that name it. A position
  delete row is a data-file path plus an 8-byte position; the path is
  repeated per row in the file but dictionary/compression keeps it small (the
  prototype's two-row file is 1553 bytes on disk; the PyIceberg variant's is
  1496), so the cost is far below an equality delete (which needs the key columns
  and gives readers a key-set join). Readers prune delete files by partition and
  by the `file_path` lower/upper bounds (`delete_file_index.rs:259-266`), so a
  delete file only affects the data files it names. **Without compaction the
  delete files accumulate**: each old data file acquires the deletes from every
  later seal that replaced one of its rows, so a long-lived hot key's original
  file is read with a growing set of delete files. That is a reader-cost linear
  in the number of seals that touched the file, not in table size; it is the same
  accumulation that makes open decision 2 (compaction/expiry) more urgent once
  deletes exist. **Metadata growth is separate:** every existing delete manifest
  is carried forward, so a manifest list grows by up to two entries per seal that
  replaces rows (one data + one delete manifest); `live_data_files` walk and
  scan planning read every delete manifest, roughly doubling that metadata cost.
  A seal with no replacements adds no delete file. Position deletes
  are still preferred over equality deletes: FlareDB knows the exact position, so
  the writer never reads or sorts keys and the reader never materializes a
  key-set; equality deletes would also apply to every data file in the partition
  by key, which is strictly more reader work for exactly the information
  FlareDB already has.
- **External maintenance is not compatible with recovery today.** The
  recommendation elsewhere in this document lets another engine run
  `rewrite_position_delete_files`, `rewrite_data_files` and `expire_snapshots`
  under principle 9, but the current recovery rejects the resulting history:
  `committed_ancestry` requires every ancestor to carry `flaredb.segment_id` and
  the Kafka watermark, and `live_data_files_in_manifest` bails when a data
  entry's adding snapshot is absent (expired) or foreign (a rewrite not authored
  by a seal). An external rewrite can also race a seal: a delete authored from a
  position in a file the rewrite replaced would fail the new
  `validate_delete_references` check (or, without it, silently target a dead
  file). External maintenance therefore needs (a) a recovery rule for
  rewritten/expired data files, (b) a commit-race check against the current
  live-file set, and (c) a decision on whether an external writer may create the
  snapshot/segment identity the owned reader needs. This is part of open
  decision 8.
- **FLA-253.** Its ignored upsert case drives `Admission -> seal_segment ->
  SealedPublication`; producing the delete file inside the same seal is what
  turns it green, because the test then seals and reads through another engine.
  This spike does not change that path (no production behaviour), so the FLA-253
  test stays ignored until the implementation tickets land.

### 4. Relationship to FlareDB's in-memory validity

Validity can be rebuilt from Iceberg delete files, but **not in place of the
primary-key index**, and it is not simpler today:

- A delete file contains `(data file path, row position)`, not keys. The upsert
  manager still needs `hash(key) -> (segment, row)` to answer "what does this new
  row replace", and startup rebuilds it by reading every committed row; the
  winner bitmaps fall out of that same rebuild for free
  (`valid_doc_ids_by_segment`, `upsert/manager.rs:287-307`). Rebuilding validity
  from delete files instead would duplicate the mapping (URL -> segment id ->
  position bitmap) while the full PK scan still runs.
- Only after FLA-251 (fjall) makes the PK map a persisted/disk structure could
  delete files plausibly replace the winning-row scan. Even then, FlareDB's
  native read path ignores deletes, so validity would cease to be the read-side
  truth only if every owned upsert read moved onto the Iceberg scan/was taught to
  apply deletes. That is a bigger change and a performance question.

**The failure model is not "validity is correct, deletes may lag".** Because
validity is rebuilt at startup from all committed rows while deletes are written
only on the admission path, two populations can diverge permanently — FlareDB
continues to hide a row that other engines still see:

- **Existing upsert tables.** Their committed history has no delete files and
  nothing backfills them. Enabling delete writing only fixes new admissions;
  a one-time backfill (rebuilt validity vs committed rows) is required before
  claiming principle 9 for a table written by an older server.
- **`.load` into an upsert table.** It does not go through `Admission`:
  `publish_loaded_upsert` (`file_load.rs:426-514`) reads the committed rows back
  after the seal commit and only then computes the invalidation set and the
  invalid-at-birth duplicates inside the loaded file. The current order therefore
  produces a follow-up window, not an impossibility: a same-commit delete is
  possible if `seal_loaded` computes winners and positions from the **sorted
  batch before** `commit_segment_file` (older-row positions come from the PK
  index by key; the order of duplicate keys inside the file is already known to
  `seal_segment` before it commits). Either order can work; the design decision
  is whether to move winner computation before the commit or commit the
  post-read-back deletes immediately. Duplicate keys within the same loaded file
  are invalid at birth in that same file and need a position delete either way.

The design therefore needs a **reconciliation path** rather than a promise that
admission-order deletes are complete:

1. At **startup, before ingestion resumes**, rebuild validity from the committed
   rows as today, read every committed delete file into a per-data-file position
   set, and diff. Every invalid position without a delete is a candidate. Never
   run this while any partition holds pending positions: after a `.load` the
   streaming partitions still have pending sets, and reconciling a position early
   would make the key vanish for other engines and later commit a duplicate
   delete when the replacing seal drains its buffer. Either wait for those seals
   or exclude every position held by any pending buffer.
2. Commit the missing positions as a delete-only row delta (or fold them into the
   next seal and accept a bounded staleness). Delete-only snapshots conflict with
   the "deletes only at seal" argument, so recovery must either skip a snapshot
   marked `flaredb.delete_only` (no segment id) or reconciliation must be limited
   to positions that can be attached to a forthcoming seal. This is a decision
   for Jason (open decision 8), not something this spike can resolve.
3. Backfill existing tables with the same diff once, as an explicit operation, or
   refuse to claim interop for tables that predate delete writing.
4. For `.load`, either compute winners before the seal (so the data file and its
   intra-file deletes commit together) or commit the post-read-back deletes
   immediately; both are viable, and the choice is part of the follow-up ticket
   (see the `.load` bullet above).

Without reconciliation, keeping validity authoritative is correct for FlareDB
only. It cannot be described as a best-effort external projection under principle
9, because the divergence is silent and permanent: backfill is missing, and
`.load` is structurally outside the admission path. This is the
central correctness trade-off of the recommendation.

**Cost at scale.** Each physical row can be replaced at most once, so the
position-delete rows that target one data file are bounded by that file's row
count; the decoded delete payload per read is therefore bounded, not growing with
the table. The number of delete *files* that overlap the file still grows with
every seal that replaced one of its rows (one delete file per seal *and* data
file), and each one costs a footer/manifest open plus decode. Without compaction
or expiry that file count grows monotonically, even though the rows behind it do
not. A seal that replaces many keys across K files writes K delete files whose
combined rows are bounded by the seal's row count; the path
is dictionary-encoded and the position is 8 bytes before compression, so the cost
is roughly tens of bytes per superseded row (the prototype's two-row file is
1553 bytes on disk) — far below rewriting the data file. For startup,
rebuilding validity from delete files costs O(total delete rows plus delete-file
footers). Today's PK rebuild reads every data row anyway, so a delete pass would
be extra work; only if FLA-251 lets the PK map skip the full data scan does
delete-based validity save the O(all rows) scan, and it still reads every delete
file. Reconciliation adds one more pass over the delete files at startup, but it
is what makes the external projection complete.

### Recommended design and tickets

1. **Fork/upstream: carried row-delta prototype.** Carry the prototype until
   upstream #2203 (or its successor) lands or the implementation ticket replaces
   it. It is 313 added / 23 removed lines (290 net; 119 in `row_delta.rs`), so the
   fork's 381-line production patch becomes 694 added lines. It refuses v3
   tables and has no fork tests; the prototype test is its evidence. Prefer
   upstreaming, or bump to upstream `main` for the writer once the action is
   accepted.
2. **Sink: position delete writer and gated row-delta seal commit.** A
   `commit_segment_row_delta` (or an added `positions` argument to the existing
   seal commit) under the maintenance and seal locks, writing canonical
   position-delete Parquet files and committing data + deletes in one snapshot,
   with the segment id/watermark properties. **Write one delete file per data
   file and set `referenced_data_file`** (recommended), or pass the explicit
   referenced-path set into the action. The action must re-check those files
   against the current live set inside every commit attempt (including retries
   after a conflict), like iceberg-java's `validateDataFilesExist`; a writer-side
   check before commit is not race-safe because `do_commit` refreshes and
   re-applies on conflict. A multi-file position delete carries no manifest-level
   reference, so it cannot be checked at commit; avoid it. The production check
   should validate incrementally from the base snapshot the positions were
   computed against (O(changes), not O(every seal so far)) rather than walking
   every data manifest per attempt.
3. **Ingestion: pending invalidation positions.** `Admission` records
   `(segment_id, doc_id)` for immutable prior rows in the shared
   `PartitionUpsertManager`; the buffer follows the lifecycle rules in section 3
   (publish only with the batch's invalidations, roll back on failure, drain only
   after a seal commit outcome, key by replacing row's partition, discard with
   the table generation, keep across seal retries). FLA-253's
   `common::seal_with` needs one helper-level wiring change to drain the manager
   into `SealInput` (its test body and expected rows are unchanged); the fallback
   if that must not change is a second row-delta committed from
   `SealedPublication`, with the crash-window caveat above.
4. **Recovery and idempotency for row-delta snapshots.** One ticket must update
   every caller, not just one check:
   - `committed_ancestry`: accept seal-shaped `Operation::Overwrite` snapshots and
     decide the marker/rule for delete-only reconciliation snapshots.
   - `live_data_files` and `live_data_files_in_manifest`: skip delete manifests
     and delete entries; require segment identity for data entries; define what
     an externally rewritten or foreign data manifest means instead of bailing.
   - `files_added_by_snapshot`: filter `ManifestContentType::Data` so a reseal of
     a data+delete snapshot still finds exactly one data file.
   - Callers to cover: `capture_committed_snapshot`,
     `committed_data_files_from`, startup recovery (including its startup index
     rebuild), `SealedPublication::read_sealed_keys` (`publish.rs`), and
     `file_load`'s post-seal capture (`file_load.rs`).
   - Keep `rebuild_upsert`'s raw-`FileIO` read; add restart tests with deletes.
5. **Divergence closure: reconciliation, backfill and `.load`.** Implement the
   startup diff between rebuilt validity and committed deletes and commit the
   missing positions (or fold them into the next seal with a named staleness
   bound); add the one-time backfill for tables written before delete support;
   and make `.load` write deletes for the older rows it replaces and for
   duplicate keys inside its own file, either in the same snapshot (compute
   winners before the seal) or immediately after read-back. The reconciliation
   snapshot shape is part of open decision 8.
6. **External maintenance compatibility (if adopted).** If another engine runs
   `rewrite_data_files` / `rewrite_position_delete_files` / `expire_snapshots`,
   recovery must accept rewritten/expired data files, the delete writer must
   validate against the current live set at commit (the prototype's check), and
   the ownership question (may an external writer create the segment identity
   the owned reader needs?) must be answered. Otherwise keep maintenance inside
   FlareDB or wait for Phase 5.
7. **Verify the interop contract.** This spike already proves the commit shape
   with PyIceberg on FLA-253's stack (below). Once 1-6 land, FLA-253's ignored
   `upsert_table_pyiceberg_sees_only_the_latest_version_per_key`
   (`tests/integration/iceberg_interop_e2e.rs`) is the production-path acceptance and should
   turn green; the fork prototype test here can then be deleted or converted.

Open decision for Jason (also added as open decision 8): whether to schedule
this now, and whether the accumulation of position delete files makes it
necessary to revisit open decision 2 (no compaction) earlier than Phase 5. The
recommendation is to schedule 1-4 after FLA-251 so the seal/validity change is
made once, and to treat 5 (reconciliation/backfill) as part of the same
acceptance rather than an optional cleanup. External maintenance (6) is only a
safe Phase-5 path after its recovery and race rules exist; until then the honest
trade-off is FlareDB-owned compaction or accepting metadata/delete-file growth.

### Prototype output

The ignored test seals two segments through the real `seal_segment` path. It
derives the replaced positions from the committed rows as the **complement of the
rebuilt validity** (`CommittedSnapshot::rebuild_upsert`), not from hand-picked
keys, writes the delete file, and commits both shapes: a delete-only row delta
after the two production seals, and a data-file-plus-delete row delta in one
snapshot. It reads with iceberg-rust's `TableScan`, FlareDB's
`IcebergScanProvider`, the same provider with the worker decoded-column hooks, and
the real owned-query path. A second ignored test repeats the two-seal scenario
against FLA-253's REST+MinIO stack
(`tests/integration/common/iceberg_rest_stack.rs`) with the pinned
`scripts/iceberg-interop` PyIceberg venv, so an independent engine reads the
deleted table too. Quoted output (2026-12-13):

```text
segment one accounts__p0__o10: 3 rows, replaced positions [1, 2]
before any deletes, iceberg reader sees 6 versions: ["1,a1", "2,a2", "2,b2", "3,a3", "3,b3", "4,a4"]
before any deletes, FlareDB with decoded-column hooks sees 6 versions
before any deletes, owned query path COUNT(*)=4
row delta with a stale data-file reference refused: commit row delta: DataInvalid => Delete file references data file 's3://warehouse/missing.parquet', which is not live in the current snapshot
row delta without a referenced data file refused: commit row delta: DataInvalid => Delete file 's3://warehouse/no-reference-deletes.parquet' does not set referenced_data_file; write one position delete file per data file so the reference can be checked at commit
position delete file: path=/var/folders/.../data/warehouse/flaredb/accounts/data/01a26df9-bb06-71f3-a490-7f8762290451-00000-deletes.parquet rows=2 bytes=1553
row delta snapshot 9163920084435563445: operation=Overwrite added-data-files=None added-delete-files=Some("1") added-position-deletes=Some("2") total-data-files=Some("2") total-records=Some("6") total-delete-files=Some("1") total-position-deletes=Some("2")
same-commit position delete file: path=/var/folders/.../data/warehouse/flaredb/accounts/data/01a26df9-bc1d-7bf0-b2c0-1590e045bf1e-00000-deletes.parquet rows=1 bytes=1544
row delta snapshot 8823642376549377418: operation=Overwrite added-data-files=Some("1") added-delete-files=Some("1") added-position-deletes=Some("1") total-data-files=Some("3") total-records=Some("7") total-delete-files=Some("2") total-position-deletes=Some("3")
row delta snapshot 2479114441315566438: operation=Overwrite added-data-files=Some("1") added-delete-files=Some("1") added-position-deletes=Some("1") total-data-files=Some("4") total-records=Some("9") total-delete-files=Some("3") total-position-deletes=Some("4")
after deletes, iceberg reader sees: ["1,a1", "2,c2", "3,b3", "4,a4", "6,f6"]
after deletes, FlareDB IcebergScanProvider sees: ["1,a1", "2,c2", "3,b3", "4,a4", "6,f6"]
after deletes, FlareDB with decoded-column hooks sees: ["1,a1", "2,c2", "3,b3", "4,a4", "6,f6"]
star-tree build gate after deletes: merge_on_read=true data_files=4
after deletes, owned query path error: execute owned query: External error: owned recovery requires append-only snapshot history: owned recovery requires append-only snapshot history
```

The first reader result is the point: six physical versions before deletes, four
logical rows after the first two commits, then five after a data file and a delete
against that same new file commit together (the row at position 0 is removed). The
row-delta summaries now carry correct running totals (the delete-only snapshot
keeps `total-data-files=2` / `total-delete-files=1`; the data+delete snapshots
reach `total-data-files=3` / `total-records=7` and then `4` / `9`, with
`total-delete-files=2` / `3` and `total-position-deletes=3` / `4`); the fix is the
`is_truncate_full_table()` default in the carried action. A delete for a file that
is not live and a delete without `referenced_data_file` are both refused. The
decoded-column-hook read saw six versions before the deletes and the same latest
rows after with the same cache instance; safety is the pipeline's
`cache_eligible` gate, not an assertion in this test that the cache was hit. The
star-tree gate accepted the Parquet position deletes as an applied kind
(`merge_on_read=true`), so a build would read post-delete rows. The owned-query
error is the real planner path and the recovery gap named in section 2, not a
test failure.

The PyIceberg variant prints:

```text
PyIceberg scenario segment one accounts__p0__o10: replaced positions [1, 2]
PyIceberg scenario position delete file: path=s3://warehouse/wh/interop/accounts/data/01a26dcb-4a33-7d41-a39e-673447c3aa0e-00000-deletes.parquet rows=2 bytes=1496
row delta snapshot 1405497384558904885: operation=Overwrite added-data-files=None added-delete-files=Some("1") added-position-deletes=Some("2") total-data-files=Some("2") total-records=Some("6") total-delete-files=Some("1") total-position-deletes=Some("2")
PyIceberg rows after position deletes: [["int:1", "string:a1"], ["int:2", "string:b2"], ["int:3", "string:b3"], ["int:4", "string:a4"]]
```

That is the same contract as FLA-253's ignored
`upsert_table_pyiceberg_sees_only_the_latest_version_per_key`
(`tests/integration/iceberg_interop_e2e.rs`), which drives the production
`Admission -> seal_segment -> SealedPublication` path: the independent engine sees
only the latest version per key. The spike authors the delete row delta itself, so
the remaining work is the wiring tickets above, not a reader gap.

## Open decisions

These are flagged, not resolved here.

1. **Local-mode catalog. Decided 2026-12-09 (Jason):** FlareDB gets its own small
   file-backed Iceberg catalog: pure Rust, in-process, one metadata pointer per table
   swapped atomically, surviving restart, with a lock file so only one process uses a
   warehouse. It implements the vendored `iceberg::Catalog` trait, modelled on the memory
   catalog. Data and metadata go through Iceberg's `FileIO`: local disk by default, or
   FlareDB's own object store through a small storage adapter. Decided 2026-12-09
   (coordinator, on Jason's standing instruction): a user may point the file catalog at S3;
   the metadata pointers and the lock stay on local disk, and table data and metadata files
   go to S3 through that adapter. Production can still use
   the REST catalog. Rejected: the `iceberg-rust` SQL catalog, because it uses SQLite through
   `sqlx` (C code, against the pure-Rust policy); and REST only, because it breaks a single
   binary on a laptop. Built in Phase 2 (FLA-224 and FLA-226).
2. **Compaction mechanism. Decided 2026-12-12 (Jason): wait for upstream.** The pinned
   iceberg-rust has `fast_append` and `expire_snapshots` (metadata only; it removes no
   files) but no released rewrite, overwrite or delete commit action; upstream's rewrite
   commit (PR #3046) is unmerged. FlareDB will not add one to its vendored fork for now,
   and will add it later only if table growth becomes a real problem. Options considered:
   a narrow rewrite/replace commit in the fork, run in-process (rejected for now as early
   machinery); maintenance by an external Iceberg engine (always possible under principle
   9). When this is revisited, three points from the 2026-12-12 discussion still apply:
   snapshot expiry can be bounded by the query timeout (FLA-243), so files older than the
   timeout plus a margin are safe to remove without reader-retirement machinery; index
   sidecars for rewritten files are rebuilt, not migrated, as Pinot's merge tasks do; and a
   rewrite only replaces old files while streaming only adds new ones, so Iceberg's
   optimistic commit lets both proceed. The unmerged branch
   `feature/fla-150-iceberg-maintenance` holds a metadata-only rewrite action worth
   reviewing then.
3. **Read replica. Decided 2026-12-09 (Jason):** removed in Phase 2 (FLA-225), with
   its CLI mode, code and tests. It is restored after Phase 3, on the snapshot model.
4. **Upsert primary-key and validity memory. Decided 2026-12-12 (Jason): in scope, end of
   Phase 3.** The primary-key map (hashed key to segment and row of the latest version)
   grows with every distinct key ever written and cannot be freed by sealing, so it is a
   scaling limit, and `--memory-limit` exists so FlareDB runs in a container without being
   OOM-killed. The map therefore moves into **fjall**, a pure-Rust LSM store: hot keys stay
   in its memtable and block cache, the rest on local disk, and its per-file bloom filters
   make lookups of new keys cheap. fjall manages memory against disk itself; FlareDB adds no
   cache or bloom filter of its own in front of it.
   - One store per process under the data directory, one keyspace per upsert table.
   - Memory: `--upsert-key-memory`, default 10% of `--memory-limit` with a 64 MiB minimum,
     reserved once from the shared pool at startup and split between memtable and block
     cache. Startup refuses with a clear error if it does not fit.
     *Superseded by FLA-260:* the limit is shared by all upsert tables and charged as used,
     with nothing reserved at startup; see `docs/ARCHITECTURE.md`, "Upsert key store".
   - The store is a disposable cache: no fsync, rebuilt from Iceberg at every startup with
     a bulk load. Reusing it across restarts was considered and set aside, because entries
     for mutable rows that Kafka replays would need extra bookkeeping; revisit only if
     rebuild time is a problem.
   - Validity bitmaps stay in memory and are counted against the pool (grown, never
     refused).
   - RocksDB was rejected because it is C++ (pure-Rust policy). The sister project Koral
     (`~/repos/koral`) plans RocksDB state; whether fjall suits it depends on fjall's
     checkpoint/restore support, a question for Koral's own backlog.
   - Tickets: FLA-250 (spike: per-row cost cached and spilled, rebuild time, disk per key,
     no `-sys` crates) and FLA-251 (the switch). Phase 3 is not done until FLA-251 lands.

   **FLA-250 measurement (2026-12-16).** `tests/integration/upsert_key_store_spike.rs` is an
   ignored, release-only measurement (`!cfg!(debug_assertions)` is asserted), one process per
   arm and size. Machine: Apple M1 Max, 10 cores, 32 GiB, macOS 27.2.1, rustc 1.98.0, profile
   `release`. fjall 3.1.13 / lsm-tree 3.1.10 with default features (`lz4`); the write-ahead
   log uses fjall's default per-write `PersistMode::Buffer` (no `fsync`) unless the arm says
   otherwise; default worker pool. fjall's dependency tree is pure Rust: no `-sys` crate and
   no build script in the `fjall` subtree (its only system-binding crate is `libc`, already
   a transitive dependency of FlareDB through tokio/parking_lot, and it compiles no C). The
   key is the manager's xxh64 PK hash (8 bytes). The value is the real `RecordLocation`: in
   memory a `SegmentRef::Immutable` with an owned segment id (29-byte fixture ids;
   `size_of::<RecordLocation>()` = 32) plus `doc_id`; in fjall a 40-byte encoding of the
   same fields, decoded and asserted equal before measuring. The in-memory baseline is the
   rebuilt-from-Iceberg state (one owned `segment_id` string per entry); live ingestion
   stores `SegmentRef::Mutable(Arc)` and is cheaper per entry, so "spilled fjall uses less
   memory than today's map" is a statement about the rebuilt state. Three workloads, every
   row a lookup plus a write, medians over batches (100k-row batches at 1M keys, 1M-row
   batches at 10M). The whole-map budget is 3× the measured whole-map memtable footprint
   (112 B/key) at **70% memtable / 30% block cache**; the spilled case is **one tenth of the
   whole-map budget total at 50/50**; `FLA250_BUDGET_TOTAL_BYTES` fixes the total.

   All 1M and 10M figures below are one sweep on 2026-12-15/16 with load average 4–6 (rebuild
   arms 17–21; the manual-journal 10M arm 8–28; see the notes). No arm swapped.

   | keys | arm | budget (memtable + cache) | insert | update-uniform | update-recent |
   |---|---|---|---|---|---|
   | 1M | today's `HashMap` | — | 105 ns / 7.4M rows/s | 358 ns / 2.8M rows/s | 285 ns / 3.5M rows/s |
   | 1M | fjall, whole map | 337 MB (236 + 101) | 3.23 us / 292k rows/s | 4.86 us / 206k rows/s | 5.14 us / 195k rows/s |
   | 1M | fjall, 10% budget | 34.6 MB (17.8 + 16.8) | 3.46 us / 85k rows/s | 48.6 us / 19.9k rows/s | 18.1 us / 38.4k rows/s |
   | 10M | today's `HashMap` | — | 140 ns / 5.9M rows/s | 425 ns / 2.3M rows/s | 387 ns / 2.6M rows/s |
   | 10M | fjall, whole map | 3.36 GB (2.35 + 1.01) | 5.19 us / 200k rows/s | 5.83 us / 170k rows/s | 6.03 us / 162k rows/s |
   | 10M | fjall, 10% budget | 337 MB (169 + 168) | 4.55 us / 220k rows/s | 19.0 us / 51k rows/s | 7.20 us / 119k rows/s |
   | 10M | fjall, **fixed 34.6 MB** (the 1M-derived tenth) | 34.6 MB (17.8 + 16.8) | **100 us** / 7.7k rows/s | **223 us** / 4.4k rows/s | **116 us** / 7.6k rows/s |
   | 100M | fjall, 10% budget | 3.36 GB (1.68 + 1.68) | 6.38 us / 153k rows/s | 10.9 us / 68k rows/s | 10.9 us / 91k rows/s |
   | 100M | today's `HashMap`, fjall whole map | not run (about 17 GB and 29 GB of RAM on a shared 32 GiB machine) | — | — | — |

   The 100M insert median is over 100 batches of 1M rows; its two update workloads are 5M
   rows each (5 batches). Load average 3.8–5.4 throughout, no swapping.

   Run-to-run variance is large for the spilled arm: the same 10M tenth configuration
   measured 9.07 us update-uniform in an earlier sweep and 19.0 us in this one (the split
   sweep's 50/50 arm, which is the same configuration, measured 11.5 us). Treat differences
   under 2× between spilled-arm runs as noise; the whole-map arm repeated within 15%.

   **Finding 1: the budget has to scale with the map.** The fixed 34.6 MB budget on 10M keys
   (3.5 B per key) is 12–22× slower than the same fjall on a 337 MB budget (34 B per key):
   insert 22×, update-uniform 12×, update-recent 16×. The same 34.6 MB budget on 1M keys
   (35 B per key) was fast on inserts (3.46 us, so 100 us at 10M is 29× worse) and 4.6×
   slower on update-uniform. The slowdown is measured; its mechanism is discussed
   under "Cause of each slowdown measured" below. The point between 3.5 and 34 B/key where
   it starts was not measured, so no threshold is claimed.

   Process CPU per row (`ps -o time` over the workload; includes fjall's background flush and
   compaction threads): memory 0.145/0.43/0.39 us at 10M; fjall whole 5.2/5.8/6.0 us;
   fjall 10% 4.8/20.6/7.6 us; fixed 34.6 MB 102/226/119 us. CPU tracks wall time closely
   (background threads are not hidden), so wall per-row figures are fair for the ingest
   comparison below.

   **Ingest impact.** FLA-214's single-partition ingest path costs about 41–44 us of CPU
   per row. Adding fjall's CPU per row: whole map at 10M adds 12–14% (5.2–6.0 us); the 10%
   budget adds 11% for inserts (4.8 us), 49% for update-uniform (20.6 us; this arm varied 2×
   between sweeps) and 18% for update-recent (7.6 us); the fixed 34.6 MB budget at 10M would
   add 240–540% and is not viable. Manual journal persist at 10M took 3.05 us of CPU per insert (7%) and
   7.4 us per update-uniform (17%).

   **Rebuild from scratch** (one fresh keyspace per row, 10% budget — 34.6 MB at 1M, 337 MB at
   10M — at load 17–21):

   | keys | path | time | throughput | RSS growth | table disk |
   |---|---|---|---|---|---|
   | 1M | row-by-row `insert` | 2.58 s | 387k rows/s | +62 MB | 22.27 B/key |
   | 1M | sorted bulk ingest of real `(key, value)` pairs | 0.19 s (0.009 prepare + 0.035 sort + 0.147 ingest) | 6.8M rows/s ingest | +60 MB | 17.31 B/key |
   | 10M | row-by-row `insert` | 35.6 s | 281k rows/s | +582 MB | 25.33 B/key |
   | 10M | sorted bulk ingest of real pairs | 1.74 s (0.088 prepare + 0.458 sort + 1.194 ingest) | 8.4M rows/s ingest | +566 MB | 19.37 B/key |
   | 100M | row-by-row `insert` (67 tables, 14 in L0 after insert) | 492 s | 203k rows/s | +4.27 GB | 26.33 B/key |
   | 100M | sorted bulk ingest of real pairs | 17.8 s (0.91 prepare + 5.02 sort + 11.86 ingest) | 8.4M rows/s ingest | +5.49 GB | 20.22 B/key |

   At 100M, bulk is 28× faster than row by row; the budget used is the 3.36 GB tenth for both,
   and the bulk RSS (+5.49 GB, of which 4.80 GB is the pair vector at 48 B/pair) is *more*
   than the 3.36 GB budget, so a bulk rebuild is not bounded by `--upsert-key-memory`.

   Bulk ingest is about 14–20× faster than row by row. It needs the **real pairs in memory**,
   because the value belongs to the key: 48 B/pair (`(u64, [u8; 40])`), so 48 MB at 1M,
   480 MB at 10M and ~4.8 GB at 100M, measured inside the sampled window (sort time and
   memory included; RSS growth equals the pair vector). A 100M bulk rebuild therefore needs
   either ~5 GB of scratch memory or a source that yields the pairs already sorted by hash,
   which is an FLA-251 design point. Row-by-row rebuild keeps memory bounded by the budget.

   **The store right after a bulk rebuild.** Decision 4 rebuilds the map from Iceberg at every
   startup, so the state production runs on is the one a rebuild leaves, not the settled one.
   lsm-tree opens bulk-ingested tables as L0 runs with `pin_filter = false` and
   `pin_index = false` (`lsm-tree/src/tree/ingest.rs:288-303`), and the `rebuild-bulk` arm
   above compacts straight after ingest without running the workloads. The
   `bulk-then-workloads` arm ingests the first 90% of 10M keys the same way (10% budget, load
   ~4) and then runs the three workloads, with and without a `major_compact` in between:

   | store state | insert (1M new keys) | update-uniform | update-recent | tables after |
   |---|---|---|---|---|
   | bulk ingest, no compaction (7 L0 tables, 1.10 s) | **18.1 us** | 18.9 us | 7.1 us | 14 (3 in L0) |
   | bulk ingest, then `major_compact` (2.09 s, 7 → 3 tables, +13 MB RSS) | 3.82 us | 8.16 us | 5.97 us | 14 (3 in L0) |
   | row-by-row rebuild (the default store, for reference) | 4.55 us | 19.0 us | 7.20 us | — |

   Leaving the freshly bulk-ingested runs unpinned makes inserts of new keys 4.7× slower
   (every absent-key lookup reads a filter through the block cache, the same mechanism that
   made the pinning-disabled variant 15–23× slower); the update workloads stay within the
   2× run-to-run spread seen elsewhere. A compaction right after ingest restores the pinned
   state for 2.1 s at 10M and no extra memory. **Compaction time at 100M was not measured**
   (compaction rewrites the data, so it grows with it), so FLA-251 must either time it there
   or accept row-by-row rebuild (203k rows/s at 100M, bounded memory).

   **Disk.** After the memtable is rotated and `major_compact` settles, keyspace tables are
   22.3 B/key at 1M and 25.5 B/key at 10M for row-by-row stores, and 17.3/19.4 B/key for
   bulk-ingested ones. fjall preallocates 64 MiB per **journal file**, and a database has one
   journal shared by all keyspaces, so FLA-251's one store per process pays it once, not per
   upsert table. A budget that never flushes (the whole-map case) never rotates that
   journal, so the WAL grows with the writes until the first flush.

   **Memory: what `--upsert-key-memory` can and cannot bound.** Peak RSS is sampled every
   250 ms. fjall's own accounting is `write_buffer_size` (memtables) plus `cache_size` (block
   cache). Process RSS growth over the starting process, by budget (10M keys unless noted):

   **One definition** is used for the "outside" columns: *outside the budget* = peak RSS
   growth minus the configured budget total. (Checkpoint lines in the raw output give
   *outside fjall's accounting* = RSS growth now minus cache plus memtable bytes now, both read
   at the same moment; the 2026-12-21 reruns report that, and the earlier runs' mixed
   peak-versus-checkpoint figure is no longer used.)

   | budget | total budget | peak RSS growth | multiple of budget | outside the budget |
   |---|---|---|---|---|
   | fixed 34.6 MB, 10M keys | 34.6 MB | 164 MB | 4.7× | 129 MB |
   | 64 MiB, 10M keys (earlier run) | 67 MB | 182 MB | 2.7× | 115 MB |
   | 10% of whole map, 10M keys | 337 MB | 786 MB | 2.3× | 449 MB |
   | 10% of whole map, 100M keys | 3.36 GB | 6.42 GB | 1.9× | 3.06 GB |
   | whole map, 10M keys | 3.36 GB | 2.92 GB | 0.87× | inside |

   At 1M keys the 34.6 MB budget grew 99 MB (2.9×). The memory arm costs 205 B/key at 1M, the
   whole-map fjall store 292–298 B/key, the 10% store 79–99 B/key.

   **Where the memory outside `cache_size` and `write_buffer_size` can come from (read from
   fjall 3.1.13 / lsm-tree 3.1.10 source; paths below are inside those crates).** Only fjall's
   block cache (`Database::builder().cache_size`) and the write-buffer counter are budgeted;
   the following live outside them:
   - **Pinned index and filter blocks, per table, resident for the table's life.** Default
     pinning: index blocks pinned in L0 and L1, filter blocks pinned in L0 only
     (`lsm-tree/src/config/mod.rs:263-264`; read in `table/mod.rs:506-545`, sizes at
     `table/mod.rs:169-184`). Filters are bloom at 10 bits per key
     (`config/mod.rs:288`) = 1.25 B/key; index entries are one per 4 KiB data block
     (`config/mod.rs:261`, data blocks compress to ~25 B/key of disk), well under 1 B/key. So
     pinned structures are ~1.5 B/key **only for L0 and L1**: L1's target is 4 × 64 MiB = 256 MiB (`compaction/leveled/mod.rs:138-139,184`). L0 is
     triggered at 4 tables but is not capped there: **14 L0 tables were measured at 100M**, and
     writes only stall at 20 L0 runs and halt at 30 (`fjall/src/keyspace/mod.rs:800-810`,
     `check_write_halt` at 793). So the pinned estimate is ~15–30 MB for a settled store, and
     more while compaction lags. Heaptrack at 10M (below) shows 5.8 MB of filter and index
     block loads and 1.7 MB of top-level index at the peak.
     They do not explain a 570–620 MB gap at 10M keys.
   - **Memtable heap above its accounted size.** fjall's counter rises on each insert
     (`fjall/src/keyspace/mod.rs:954`, by `key.len() + value.len() + size_of::<InternalValue>()`
     from `lsm-tree/src/memtable/mod.rs:151-153`, the 112 B/entry calibration) and falls only
     after a flush has finished (`fjall/src/flush/worker.rs:32`, by the sum of the flushed
     memtables' sizes, `lsm-tree/src/abstract_tree.rs:96`), so it already includes sealed
     memtables that are waiting to flush. *Per entry:* heaptrack's per-call sizes for the
     update inserts are 88 B for the skiplist node (4.40 MB over 50,000 calls) and 48 B for
     the value slice (2.40 MB over 50,000), 136 B against the counter's 112 B, so 1.21×
     (the node is `value` 16 B + `InternalKey` 32 B + `refs_and_height` 8 B + a tower of 8 B
     pointers per level, `crossbeam-skiplist/src/base.rs:77-92`, plus glibc rounding). *At the
     10M peak that does not account for the observed heap:* heaptrack saw 265.3 MB of nodes
     and 144.7 MB of value slices, which is 3.01M entries at 88 B and at 48 B; fjall's counter
     peaked at 167,178,816 B (`memtable_peak_bytes` in the run log), 1.49M entries at 112 B.
     So about **1.5M entries, one full `max_memtable_size` of them, were alive that the
     counter did not count**, 2.0× the counted entries and 2.4× the counted bytes. The sealed
     queue cannot explain it (it is counted). *Confirmed (gdb, 1M keys, 34.6 MB budget,
     `target/fla250-runs/memdrop_1m.txt` and `memdrop_1m_bt.txt`):* a flushed memtable stays
     alive until the **next rotation**, not until its own flush finishes. `register_tables`
     appends a new `SuperVersion` without the flushed sealed memtables
     (`lsm-tree/src/tree/mod.rs:469-477`, `version/super_version.rs:148-150`) and the counter
     drops at once (`fjall/src/flush/worker.rs:32`), but the `maintenance` that
     `register_tables` runs uses the old GC watermark, and `maintenance` keeps the newest
     version below the watermark (`version/super_version.rs:70-100`), which is the one whose
     sealed list holds the flushed memtable. The watermark is only pulled up by
     `Keyspace::inner_rotate_memtable` (`fjall/src/keyspace/mod.rs:756-777`: `pullup()`, then
     `maintenance` with the new watermark), so the memtable's `Arc<SealedMemtables>` is
     dropped there. Breakpoints on `Arc<Memtable>::drop_slow`, `Tree::register_tables`
     and `Tree::rotate_memtable` during the 1M preload logged 7 rotations, 6 flush
     registrations and 5 memtable frees; **every free was within 1 ms of a rotation**, and a
     free came 0.311, 0.335, 0.322, 0.352 and 0.388 s after the registration of its flush
     (the stack of each free is `drop_slow<Memtable>` ← `SealedMemtables` ← `SuperVersion`
     ← `maintenance` ← `inner_rotate_memtable` ← `worker_tick`). So between a flush's
     completion and the next rotation (about 0.33 s of each ~0.45 s memtable cycle in this
     run) one more full memtable is alive than the counter charges, which is the
     ~1.5M-entry excess at the 10M peak. (`lsm-tree` even has
     `SuperVersions::memtable_size_sum`, `version/super_version.rs:44`, `abstract_tree.rs:30`,
     which sums memtable bytes across retained versions; fjall never calls it.) This
     explains the size of the excess by arithmetic and by the measured timing; the live
     memtable bytes were not re-measured at the same instant with both counts. *Bound:* fjall halts
     writes when 4 sealed memtables are queued (`keyspace/mod.rs:811-818`), so the count is at
     most 5 per keyspace, but the bytes are not bounded by 5 × `max_memtable_size`: rotation is
     requested with `try_send` and carried out by a worker (`keyspace/mod.rs:825-832`), so the
     active memtable keeps growing past `max_memtable_size` while the workers are busy, by an
     amount that was not measured. In these runs the counter's peak stayed at or below one
     `max_memtable_size` (1.11 GB against 1.68 GB at 100M row-by-row). Nothing caps the
     total across keyspaces: fjall's `Builder::max_write_buffer_size` is `#[deprecated]` and
     its value is never read (`fjall/src/builder.rs:127-146`; the field
     `max_write_buffer_size_in_bytes` has no reader in `fjall/src`), so only each keyspace's
     `max_memtable_size` bounds memtables. The `max_journaling_size` (default 512 MiB,
     `builder.rs:118`) only decides when to rotate keyspaces to shrink the journal
     (`worker_pool.rs:212`).
   - **Flush and compaction workspace.** A table being written buffers one `u64` hash per key
     for its bloom filter until it is finished (`table/writer/filter/full.rs:16`,
     `partitioned.rs:26`), 8 B × keys in the output table (a 64 MiB table is ~2.5M keys, so
     ~20 MB), once per concurrent flush or compaction; the worker pool runs up to
     `min(cores, 4)` threads (`fjall/src/db_config.rs:53,70`). Input and output blocks in
     flight are also outside the block cache. That is on the order of 100 MB for four
     concurrent jobs, and it exists only while they run (a `major_compact` checkpoint at the end
     of each arm sets it at its peak).
   - **File descriptors.** The descriptor table holds 150 entries on macOS and 900 elsewhere
     (`db_config.rs:52-60,75`; set with `max_cached_files`, `builder.rs:103`); entries are
     `Arc<File>`, a few hundred bytes each, negligible.
   - **Allocator retention.** Freed workspace is not returned to the OS promptly; this is
     probably a large part of the remainder, but nothing in the source or our runs measures it.

   **What was measured to attribute the rest (2026-12-21, 10M keys, 337 MB tenth budget,
   default settings).** The harness ran the arm with `FLA250_PROBE=1`, which at the
   `after_preload` and `after_updates` checkpoints runs `footprint`, `vmmap -summary` and
   `heap -s` against its own pid on macOS, and on Linux (Docker linux/arm64 on
   `rust:1.98.0-trixie`, 10 CPUs, load 2–5) reads `/proc/self/smaps_rollup` and calls glibc
   `malloc_info` through `gdb`. At each checkpoint the RSS and fjall's accounting were read at
   the same moment. Results at `after_updates`:

   | | Linux glibc, default arenas | Linux glibc, `MALLOC_ARENA_MAX=2` | macOS system allocator |
   |---|---|---|---|
   | RSS (anonymous) | 935 MB (920) | 897 MB (883) | footprint 668 MB |
   | RSS growth over the arm's baseline, now / peak | 778 / 796 MB | 740 / 760 MB | 762 / 808 MB |
   | fjall accounted (cache + memtables) | 213 MB | 212 MB | 213 MB |
   | allocator arenas / zones | 7 arenas, 785 MB | 2 arenas, 746 MB | 1 zone, 804 MB virtual, 777 MB resident |
   | live bytes in the allocator | ~500 MB (arenas minus free) | ~499 MB | 592 MB (includes the harness's own ~160 MB) |
   | **free but resident in the allocator** | **285 MB (36% of arenas)** | **247 MB (33%)** | **148 MB fragmented (20%) + 107 MB freed large blocks; footprint calls 225 MB "reclaimable"** |
   | memory outside fjall's accounting, now | 565 MB | 528 MB | 549 MB |

   The harness's own vectors (the 10M hashes and the update targets, ~160 MB) are
   `mmap`ed chunks that glibc reports separately (11 chunks, 160 MB) and are in the arm's
   baseline, not in its growth. Arena memory 785 MB = 213 MB fjall accounts + ~287 MB live
   that fjall does not account + 285 MB free-but-resident. So on Linux the 565 MB outside
   fjall's accounting is **about half live structures and half retained free memory**; the
   macOS split is the same order (live 592 − 160 harness − 213 accounted = ~220 MB, free 185–290 MB).
   The retention grows with churn: at `after_preload` glibc held 135 MB free of 717 MB (19%),
   at `after_updates` 285 MB of 785 MB (36%) while flushes, compactions and cache turnover ran.
   The free memory is not a few idle arenas: 285 MB is spread over 32,419 free chunks (mean
   8.8 KB), against the ~5 KB cache blocks (the macOS heap histogram shows 32,782 live
   5 KB allocations, the block cache) that churn through the same arenas; that is
   fragmentation between allocations of different lifetimes.

   **Does it match the known RocksDB/glibc pattern?** Partly. RSS above cache plus memtables
   from allocator retention under block-cache churn is the pattern Cloudflare, Confluent and
   Mark Callaghan describe, and the size here is of that kind (retained free memory is
   285 MB, 36% of the heap, growing with churn). The *per-thread-arena* mechanism is not what
   we see: only 7 arenas existed with default settings, and capping at 2 (diagnostic only)
   reduced free-but-resident memory by 13% (285 → 247 MB) and peak RSS growth by 4.5%
   (796 → 760 MB); fragmentation inside the arenas dominates. **The shipped image already
   sets `MALLOC_ARENA_MAX=2` (`Dockerfile`, the `ENV` after the `FROM scratch` stage), so the
   `MALLOC_ARENA_MAX=2` column is the production-equivalent one.** (True when measured;
   FLA-262 has since removed the setting and the Linux binary uses jemalloc.) In two runs of that
   setting update-uniform took 113 and 183 us/row against 11.0 us with default arenas
   (CPU 114 and 186 us/row, so it is CPU time, not waiting), update-recent 18.0 and 19.2 against
   8.8 us, and insert was unchanged (4.4 and 4.6 against 4.5 us). The second run's memory:
   RSS growth now 717 MB, 719 MB in the two arenas of which 219 MB free (30%). The cause of
   the arena-cap slowdown was not examined (lock contention between the foreground thread
   and the flush and compaction threads for two arenas is a hypothesis, untested); it
   is a measured difference between the default and the shipped setting on this workload and
   is raised to the coordinator.

   **Attributed memory breakdown (10M keys, 10% budget, Linux, default arenas, `after_updates`).**
   fjall's cache 168 MB and memtables 45 MB (accounted); live structures fjall does not
   account ~287 MB; free-but-resident allocator memory 285 MB; plus the harness's own 160 MB
   outside the arm. The heaptrack stack breakdown (below) names the live part: at its peak
   memtable skiplist nodes and value slices (410 MB, against a counter that peaked at 167 MB)
   and block buffers (161 MB), with pinned filter and index loads at 5.8 + 1.7 MB. The ~287 MB
   was measured at `after_updates` and the heaptrack peak at a different instant under a
   slowed run, so the two are not the same quantity; **unexplained:** the share of the
   ~287 MB at `after_updates` that is memtable heap, which entries the counter missed (the
   retained-`SuperVersion` cause above is confirmed by gdb at 1M, not measured at 10M), and why glibc retention is 36%
   at `after_updates` against 19% at preload (attributed to churn, not traced to a code path).

   **Measured settings experiments (observations only).** Against the default settings
   (10M, 337 MB tenth budget, load 4–6; macOS: 786 MB RSS growth, insert / update-uniform /
   update-recent 4.55 / 19.0 / 7.20 us):

   | setting | RSS growth | insert / update-uniform / update-recent |
   |---|---|---|
   | index and filter pinning disabled | 682 MB | 107 / 79.2 / 105 us |
   | `worker_threads(1)` | 785 MB | 4.75 / 8.35 / 6.54 us |
   | `manual_journal_persist(true)` (load 8–28, the less reliable run) | 88 B/key vs 79 | 2.55 / 6.67 / — us (1M, 34.6 MB: insert 1.98 vs 3.46 us, updates unchanged) |

   Pinning disabled lowered RSS growth by 104 MB in a run that was 4–23× slower, so that
   figure is not a measurement of pinned blocks (heaptrack shows 5.8 + 1.7 MB at 10M); one worker changes
   neither memory nor speed; manual journal persist lowers insert and update-uniform time.
   These are recorded as measurements. None of them is proposed for FLA-251.
   `max_write_buffer_size` is a no-op in this fjall version and was not run. fjall options
   worth knowing: keyspace options are stored when the keyspace is created and ignored on
   every later open (`fjall/src/db.rs:468-480` creates only when absent;
   `fjall/src/recovery.rs:76` reloads the stored options), so changing pinning, block size or
   filter settings in code has no effect on an existing store; the cache size is fixed when
   the database is opened (`builder.rs:48`, no runtime resize); the cache is split into
   shards, `cores × 4` rounded up to a power of two (`quick_cache/src/options.rs:128`,
   `sync.rs:143`) — 64 shards on a 10-core machine, so a 168 MB cache is 64 shards of
   ~2.6 MB — and an item is admitted only if its weight is at most the shard's hot
   allocation, which lsm-tree sets to 80% (`lsm-tree/src/cache.rs:85`, `.hot_allocation(0.8)`,
   overriding quick_cache's 97% default at `quick_cache/src/options.rs:1`; the check is at
   `quick_cache/src/shard.rs:341,1019,1083`). So a block heavier than 80% of one shard
   (168 MB cache: 2.1 MB of a 2.6 MB shard; 16.8 MB cache: 210 KB of a 262 KB shard) is never
   cached.

   **Cause of each slowdown measured (perf, strace and heaptrack on Linux, 2026-12-21).**
   Profiled at 1M keys on Linux in Docker (linux/arm64, `rust:1.98.0-trixie`, 10 CPUs, load
   1–4) with a build that keeps symbols (`strip = true` in `[profile.release]` otherwise
   leaves perf with bare addresses), update phase shortened to 50k rows with
   `FLA250_UPDATE_BATCH_ROWS`:
   - **Small budget (34.6 MB at 1M keys, 215–260 us per update-uniform row, CPU = wall).**
     `perf record` of the update phase: **84.7% of samples in
     `xxhash_rust::xxh3::hash_long_internal_loop`** (NEON loop), 9.8% in the kernel's
     `__arch_copy_to_user` under `pread64`, under 1% in everything else (skiplist, quick_cache,
     malloc). The call graph (dwarf unwinding) is `FjallArm::update` → `Tree::get` →
     `Table::get` → `util::load_block` → `Block::from_file` → `xxh3_128_long_impl` (the
     block checksum), i.e. each lookup reads a block from the table file and checksums all of
     it. `strace -e pread64` over the whole 50,000-row update-uniform phase
     (`target/fla250-runs/phase_strace_1m_default.txt`) counted 73,142 reads, of which
     **39,035 were 994,853 bytes** (a ~1 MB block, the full-table filter block read in
     `Table::get`, `lsm-tree/src/table/mod.rs:245-273`) and the rest ~4.7 KB data blocks: 0.78
     large reads per lookup. The profile share (85% in the block checksum plus 10% in the copy
     from the file) shows where the time goes; per-row time (419–530 us under the tracers, 215–260 us
     untraced) was not divided between the read, the checksum and the rest beyond that.
   - **Unpinned blocks (4–23× slower):** same code path: a block that is not pinned is
     read through `load_block` (`table/mod.rs:259-273`); with the cache unable to retain it
     the read and checksum repeat on every lookup, as above.
   - **At 10M keys on the 337 MB budget the same thing happens in the slow runs, which
     were the `MALLOC_ARENA_MAX=2` ones:** `strace` over the whole 100,000-row update-uniform
     phase of a capped run (`phase_strace_10m_arena2.txt`; 182 us/row under strace) counted 84,850
     reads, **11,716 of them 1,532,790 bytes** (the 10M-key filter block): 0.12 per lookup, one
     lookup in 8.5. A default-arena run read 45 blocks in a 6 s window
     (`strace10m_default.txt`, 10.7 us/row). Perf of the update phase (above) put 77% of the
     capped run's samples in the checksum and the file copy. The gdb count on the capped run
     (`phase_gdb_10m_arena2.txt`) shows **no overweight rejection** at 10M (the 1.5 MB block
     is under the 2.1 MB hot target) but 8,356 `advance_hot` and 58,553 `advance_cold` sweeps
     in the phase, so at 10M the block is admitted and then evicted, unlike at 1M where it is
     rejected.
   - **Why the block is retained in some runs and not others (quick_cache 0.6.24 as
     lsm-tree configures it, plus counts).** The cache is 64 shards (cores × 4 rounded up to
     a power of two, `quick_cache/src/sync.rs:143`), each a CLOCK-Pro-style queue with a
     shard capacity of `cache bytes ÷ 64` and a **hot target of 80% of that**
     (`lsm-tree/src/cache.rs:85`; `quick_cache/src/shard.rs:341`). An item weighs
     `header + uncompressed length` (`lsm-tree/src/cache.rs:32-37`), so a ~1 MB filter block
     weighs ~1 MB. (1) *Rejection:* `insert` drops any item heavier than the hot target and
     removes a resident copy (`shard.rs:1019-1027`, `handle_insert_overweight` at 1128-1151).
     With the 34.6 MB budget a shard is 262 KB and the hot target 210 KB, so the 995 KB filter
     block is always refused: a gdb breakpoint on `handle_insert_overweight` (block-cache
     instantiation) counted **37,379 hits over the 50,000-row update phase** (0.75 per lookup;
     `phase_gdb_1m_default.txt`), with 13,070 `advance_hot` and 27,775 `advance_cold` sweeps,
     which matches the 39,035 large reads (0.78 per lookup) in the strace of the same phase. (2) *Competition:* an item that passes is admitted hot only while
     `weight_hot + weight ≤ hot target`, otherwise cold; sweeps (`advance_cold` at
     `shard.rs:738`, `advance_hot` at 799) give a block at most two reference credits
     (`MAX_F = 2`, `shard.rs:20`), consumed one per hand pass, and evict it at zero. On the
     337 MB budget a shard is 2.6 MB with a 2.1 MB hot target, so a 1.5 MB filter block fits,
     but **two such blocks in the same shard cannot both stay hot**, and the one evicted is
     read and checksummed again on its next lookup. Which shard a block lands in is the
     `FxHash` of `(tag, tree_id, table_id, offset)` (the key is built at
     `lsm-tree/src/cache.rs:118` and `:129`, the shard chosen by `hash.rotate_right(32) &
     shards_mask` at `quick_cache/src/sync.rs:229-235`), and
     table ids come from the order of flushes and compactions; with a handful of 1.5 MB
     filters spread over 64 shards, a collision is likely in some layouts and not others
     (about 15–45% for 5–9 blocks by the birthday arithmetic). That is a source-derived
     explanation of runs that are bimodal on identical settings; it was **not measured**
     (the shard of each block was not captured). It also settles the apparent contradiction
     about the 1M runs at 120–337 MB: the filter block's size follows the key count of the
     table it belongs to, which follows the memtable size (larger budget, larger flushes),
     so those runs' blocks were not necessarily ~1 MB; their sizes were not measured because
     nothing was read from disk. Update-uniform per row at 10M (337 MB), every run:

     | setting | tracer attached during the update phase | us/row |
     |---|---|---|
     | default arenas | none | 11.0 |
     | default arenas | perf | 11.4 |
     | default arenas | strace | 10.7 |
     | default arenas | gdb (cache breakpoints) | 35.0, 10.0 |
     | `MALLOC_ARENA_MAX=2` | none | 112.9, 183.1 |
     | `MALLOC_ARENA_MAX=2` | perf | 93.0 |
     | `MALLOC_ARENA_MAX=2` | strace | 107.3, 182.2 (full-phase run) |
     | `MALLOC_ARENA_MAX=2` | gdb (cache breakpoints) | 10.3, 10.3, 147.6 (full-phase run) |

     With no tracer in the update phase the cap was slow in 2 of 2 runs and default arenas
     fast in 1 of 1; with a tracer the cap was slow in 4 of 6 and default arenas slow in 1 of
     4 (the gdb 35 us run). The association between the cap and the slow state is
     suggestive and **not established**, and **how an allocator setting would change which
     shard the blocks hash to (or the order of table ids) was not shown**; the only route I
     can see in the source is timing of flush and compaction threads, which was not tested.
   - **RocksDB's remedy for the same failure mode, and what lsm-tree 3.1.10 has (finding
     only).** RocksDB users reduce a large monolithic filter or index block churning through
     the block cache with partitioned filters and indexes and by caching index and filter
     blocks at high priority (and pinning the top-level partition index). lsm-tree has a
     partitioned filter and index writer (`table/writer/mod.rs:162-169`) enabled by a
     default policy only for level 3 and deeper (`config/mod.rs:269-270`), so levels 0–2
     keep a single filter block per table; the partition size policy and the top-level
     pinning policy are marked `TODO: implement` (`config/mod.rs:266-267,272-273`); an
     unpinned filter whose top-level index is partitioned hits
     `unimplemented!("unpinned filter TLI not supported")` (`table/mod.rs:265-266`); and the
     cache has one priority class with the 80% hot allocation, no high-priority class for
     index and filter blocks.
   - **Linux versus macOS at 1M (215 us versus 48.6 us on the same small-budget arm).** Both
     machines have 10 CPUs and so 64 cache shards. macOS was not profiled (the macOS binary
     is stripped and was not rebuilt); the Linux profile shows the time is in the xxh3
     checksum of a ~1 MB block (about 5 GB/s), so the likely difference is the speed of that
     read and checksum in the Docker VM versus on the host; that was not measured.
   - **Row-by-row rebuild versus bulk ingest (492 s vs 17.8 s at 100M):** bulk ingest writes
     table files directly (`lsm-tree/src/tree/ingest.rs`) and skips the per-row lookup, the
     journal, the memtable and the flush and compaction of memtable data that the row path
     does. How the 28× divides among those was not profiled.
   **10M keys, 337 MB budget, perf of the update phase (100k rows) under each arena
   setting.** With `MALLOC_ARENA_MAX=2`: 57.3% in `xxh3::hash_long_internal_loop`, 20.1% in
   the kernel's `__arch_copy_to_user` (the `pread64` of the block), 5.0% in the memtable
   skiplist range scan, 2.2% `memcmp`; 107 us/row. With default arenas: 4.4% xxh3, 6.1%
   `__arch_copy_to_user`, 22.0% skiplist range scan, 8.3% `memcmp`, 3.8% `free`; 10.7 us/row.
   Allocator functions are 3.8% (`free`) or less in the default run and do not appear in the
   arena-cap run's top entries (`_int_malloc`, `malloc` and `_int_free` were 0.2% together at
   1M), so malloc consolidation and bin walking are not the cause of the arena-cap
   slowdown: 77% of its samples are the block read and its checksum, matching the strace
   count above.

   **Live memory fjall does not account for: heaptrack by allocation stack (Linux glibc,
   default arenas, frame-pointer build so every stack unwinds; update phase 100k rows).** The
   first 1M-key run had 28% of its peak in stacks heaptrack could not unwind (leaf `0x0`);
   rebuilding with `-C force-frame-pointers=yes` cut that to 13% at 1M and 0.2% at 10M.
   *10M keys, 337 MB budget (the arm where ~287 MB was measured):* peak live heap
   **659.6 MB** (RSS 852 MB including heaptrack's own overhead; the run was slowed by
   heaptrack, insert 51.8 us/row, so flushes lagged and more memtables were live than in an
   uninstrumented run):

   | what, by stack | peak bytes | calls |
   |---|---|---|
   | memtable skiplist nodes (`crossbeam_skiplist insert_internal` ← memtable `insert` ← `append_entry`) | 265.3 MB | 10.0M |
   | memtable value slices (`ByteView::new` ← `Slice::from` ← `Keyspace::insert`) | 144.7 MB | 10.0M |
   | blocks read from table files (`Block::from_file` → `read_exact`): data blocks 136.3 MB (38,491), small blocks 15.1 MB (354,720), filter/index loads 5.8 MB (7), top-level index 1.7 MB, other 1.4 MB | 161.5 MB | 0.49M |
   | harness key hashes (`pk_hashes`) | 80.0 MB | 1 |
   | `Vec` growth in the keyspace insert path | 4.9 MB | 0.29M |
   | harness update targets | 1.6 MB | 10 |
   | unwound-to-`0x0` and hash-table resizes | 1.6 MB | |

   So fjall's own live heap at the peak is ~577 MB (the 659.6 MB minus the harness's 81.6 MB),
   of which **memtables are 410 MB (62% of the peak heap)**, against a memtable budget of
   169 MB (fjall's counter read 129 MB at `after_updates` and peaked at 167 MB); the block buffers are 161 MB
   against the 168 MB cache; and nothing else is larger than 5 MB. The memtable figure is
   the live memory fjall does not account for. It is not explained by sealed memtables
   (the counter includes those) and the per-entry cost beyond the counter's 112 B is 136 B
   (1.21×); the entries that were alive but not counted are discussed under "Memtable heap
   above its accounted size" above (confirmed at 1M: a flushed memtable is held by an older
   `SuperVersion` until the next rotation; note the counter peaked at 167,178,816 B, one
   `max_memtable_size`, while 3.01M entries were live). *1M keys, 34.6 MB
   budget:* peak 69.8 MB: skiplist nodes 18.0 MB, memtable value slices 14.6 MB (9.8 preload
   + 2.4 + 2.4 updates), block reads 17.6 MB (data blocks 12.4 MB, 3.95 MB small blocks,
   0.99 MB the filter block read in flight, 0.21 MB top-level index), harness 8.8 MB, `0x0`
   9.3 MB (13%, 199,007 calls, not resolved), and 1.3 MB `Vec` growth. Not captured: the
   accounted memtable bytes at the exact instant of the peak, so the ratio of live memtable
   heap to its accounting at that instant is not computed; and this run was under heaptrack,
   so it does not show the uninstrumented peak (macOS and glibc `malloc_info` runs above
   show the uninstrumented totals).

   **Memtable versus block-cache split (observation).** At the 337 MB total, 10M keys: 25%
   memtable 4.16 us insert / 7.88 us update-uniform; 50% (the 10% arm) 4.55 / 19.0 us; 75%
   5.23 us / 133 us (the 75% run was at load 35 with 28k swapouts, so only a direction). At 1M
   (34.6 MB): 25% 27.0 / 72.3 us, 50% 3.46 / 48.6 us, 75% 2.99 / 59.6 us. The sizes disagree and
   the same configuration varies 2× run to run, so the data does not separate the shares.

   **The store right after a bulk rebuild** (above): left uncompacted it runs unpinned, with
   the slowdown above on inserts of new keys.

   **Sizing rule for FLA-251 (arithmetic from the named causes; no tuning).**
   *Memory outside fjall's counter:* budget for fjall's cache, plus the memtables of each
   keyspace as **(`max_memtable_size` for the active memtable + one more `max_memtable_size`
   for the flushed memtable held until the next rotation, confirmed above) × 136 B per live
   entry ÷ 112 B per counted entry** (the counter charges 112 B, the heap holds 88 B node +
   48 B value slice = 136 B), that is 2 × 1.21 = 2.4 × `max_memtable_size` per keyspace in
   steady state, plus the sealed memtables that are queued while flushes lag and any
   overshoot of the active memtable (neither bounded nor measured). At the 10M heaptrack
   peak the live memtable heap was 410 MB against a counter peak of 167 MB (2.4×), plus the table-block buffers in flight (161 MB at the 10M peak
   against a 168 MB cache), plus the allocator's free-but-resident memory measured at 10M on
   Linux/glibc (247–285 MB, 33–36% of the arena heap; macOS 148 MB fragmented plus 107 MB
   of freed large blocks). Measured totals: process growth 740–780 MB against a 337 MB budget at
   10M (2.2–2.3×), 6.42 GB against 3.36 GB at 100M (1.9×; macOS), 4.7× at 3.5 B/key. These
   come from the shared pool, not from spare container headroom. Only the 10M Linux
   breakdown was measured; the 100M run was macOS only. *Cache size, from the cause of the
   slowdown:* the cache has to be able to keep the largest filter block, which is a function
   of the table's key count, not of the total key count. A table of K keys has a filter
   block of about 10 bits × K (995 KB and 1.53 MB were observed; a 64 MiB table of about
   2.5M keys would be ~3.1 MB). A shard admits a block only up to 80% of
   `cache bytes ÷ shards` (`lsm-tree/src/cache.rs:85`; `quick_cache/src/shard.rs:341,1019`),
   with `shards = next_power_of_two(CPUs × 4)` (`quick_cache/src/options.rs:128`,
   `sync.rs:143`) and `CPUs` from `std::thread::available_parallelism`, which follows a
   container CPU limit, so a CPU-limited container has fewer, larger shards. With 10 CPUs
   (64 shards) a 1.5 MB filter needs a cache of at least 1.5 ÷ 0.8 × 64 = 120 MB and a
   3.1 MB filter 248 MB; with 2 CPUs (8 shards) the same blocks need 15 MB and 31 MB. A cache
   below that rejects the block on every lookup (measured: 0.75 rejections per lookup at
   34.6 MB, 1M keys). Meeting that size is necessary, not sufficient: at 10M keys on a 337 MB
   cache the 1.5 MB block was admitted and then evicted in the slow runs, and why is
   unexplained (the shard-collision explanation above is not measured), so no bytes-per-key
   budget is claimed as working; the 34 B/key at which the 10M arm ran fast under default
   arenas was slow in every capped-arena run without a tracer.

   **100M keys.** The 10% budget (3.36 GB) and both rebuilds ran at 100M (tables above). RSS
   grew 6.42 GB (64 B/key, 1.9× the budget; 4.74 GB outside fjall's own accounting); the
   multiple falls from 2.3× at 10M to 1.9× at 100M (macOS). Per-row CPU is 6.3 / 10.7 / 8.8 us (insert / update-uniform / update-recent), 15–25%
   of FLA-214's 42 us. The whole-map and in-memory arms are **not run at 100M**: scaling the
   measured per-key RSS puts them at about 29 GB and 17 GB on a shared 32 GiB machine, which
   would swap other teams' work out. Those are estimates, not measurements; measuring them
   needs a larger machine.

   **Recommendation: proceed with FLA-251; no tuning is proposed.** The numbers support
   moving the primary-key map to fjall: per-row cost 5–7 us at a whole-map budget and
   6–11 us at a 10% budget at 100M (15–25% of FLA-214's 42 us of ingest CPU per row), 20–26
   B/key of tables on disk, one 64 MiB journal per process, a rebuild of 100M keys in 492 s
   row by row or 17.8 s by sorted bulk ingest. The plain sizing rule is the one above: the
   cache must be large enough to keep the largest filter block (80% of a shard, shards from
   the CPU count), the memtables are budgeted at their measured per-entry heap cost
   (136 B/entry, one keyspace per upsert table so the share is divided among tables, with
   the extra flushed memtable held until the next rotation), and the allocator's retained free memory and
   in-flight block buffers are added from the measured totals; all of it from the shared
   pool. FLA-251 should not change journal, pinning, worker or allocator settings on the
   strength of this spike. Recorded measurements, not proposals: manual journal persist,
   disabling pinning, one worker, a 2-arena cap (the image set it then; FLA-262 removed it) and a
   post-ingest compaction after bulk rebuild (2.1 s at 10M) each changed the numbers as
   tabled above. **Unexplained or not measured:** the retained-memtable cause measured at 1M but not re-measured at 10M; how the arena cap changes which cache
   shard the filter blocks land in (or the order of table ids), since the slowdown it
   showed is the cache-retention cost of a 1.5 MB filter block re-read and checksummed per
   lookup, not allocator work; the shard of each block (not captured); the 4.4× Linux versus
   macOS difference in the small-budget slowdown (macOS not profiled); the accounted
   memtable bytes at the instant of the 10M heap peak and an uninstrumented heaptrack peak;
   how far the active memtable overshoots `max_memtable_size` while workers are busy; why
   glibc keeps 36% of the heap free after the updates against 19% after the preload;
   the compaction time after bulk ingest at 100M; Linux behaviour at 100M; and the whole-map
   and in-memory arms at 100M (they need a larger machine).

5. **Server crate granularity. Decided 2026-12-12 (Jason): keep the crate count low until
   there is a reason.** Three crates as above: `flaredb-engine`, `flaredb-kafka` and one
   `flaredb-server` holding HTTP, Flight SQL and the REPL as modules, each behind a Cargo
   feature (`http`, `flight`, `repl`) so a build can leave out a transport's dependencies.
   The engine/server boundary is the one that matters, because it lets another project
   (for example Koral) embed `flaredb-engine` as a library. Per-transport crates (FLA-154's
   request) wait until compile times or a real embedding need call for them.
6. **Partial state when DataFusion's state type is narrower or unsigned. Decided
   2026-12-12 (Jason): the star-tree stores DataFusion's own partial-aggregate state.**
   FLA-199 found the star-tree's private value system (every integer widened to `Int64`,
   every float to `Float64`, sums seeded with `0`, its own adding code in
   `star_tree/aggregate.rs`) disagrees with DataFusion's partial state for `MIN`/`MAX` on
   narrow, unsigned and `Float32` columns, for `SUM` on unsigned columns, and for all-NULL
   groups. Rather than map or cast between the two, the star-tree drops its own system:
   each node's metrics are computed at build time by DataFusion's own accumulators (the
   ones the query engine uses), and the node stores their partial state as-is, in the
   types DataFusion chose. Consequences:
   - Types, NULL handling and overflow behaviour match the query engine by construction;
     no per-metric "saw a value" bit, no casting, no excluded column types (`UInt64`
     included).
   - Any function DataFusion can aggregate in partial form can be served, for example
     `AVG` (count and sum); HLL already works this way.
   - `star_tree/aggregate.rs` and the star-tree's separate value types are deleted.
   - The index format changes; all star-trees are rebuilt (no backward compatibility).
   - Build time may be slower than the hand-written loop. Jason accepts a performance
     cost for the simplicity, and upstream DataFusion improvements then speed up star-tree
     builds too. Phase 4 records build time against today's, but it does not gate the
     change.
7. **Where the live object identity for DataFusion's file metadata cache comes from.
   Decided 2026-12-12 (Jason): Iceberg-native.** DataFusion's cache keys a footer by path
   and trusts it while size and `last_modified` match (`cache_manager.rs:284-287`). After
   Phase 2 every sealed file is an immutable Iceberg data file, so:
   - The scan's `PartitionedFile` takes its size from the Iceberg manifest
     (`file_size_in_bytes`) and a fixed `last_modified`; no per-query `HEAD`.
   - **Data files are named by Iceberg's own convention, unique per write**, so a path is
     never reused. FlareDB used to pass its segment id as the file name prefix, which made
     paths deterministic: dropping and recreating a table under the same name reproduced
     the same paths with different contents, so a running server could serve a stale
     footer. FLA-252 fixes this now; the segment id lives only in the commit metadata
     (`flaredb.segment_id`). Unique names also remove the cross-bucket collision concern
     in practice, since standard Iceberg writers use unique names too.
   - `parquet_metadata_cache.rs` is deleted in Phase 4 in favour of DataFusion's cache,
     keeping the thin factory that requests page indexes for filtered scans (FLA-196 step
     2) and the Iceberg reader hook storing into the same cache (step 4).
8. **When upsert deletes become production, reconciliation, and maintenance.
   (a) decided 2026-12-24 (Jason), see below; the spike result it answers is above.**
   **Decided:** deletes for replaced upsert rows are written to Iceberg alongside Phase 4, as
   v2 position deletes in the seal's own commit. There is no startup reconciliation and no
   backfill (so item 5 of the recommended tickets is not built), and `max_entries` is removed.
   The text below is the question as it was put. FLA-254 proves the pinned iceberg-rust can
   commit position deletes with a 313-added-line (290-net) carried fork prototype, and
   recommends writing them at each seal in the seal's own row-delta snapshot, keeping
   in-memory validity as FlareDB's read-side truth. Decisions needed:
   (a) scheduling: implement now, before FLA-251, or after it (recommended: after, so
   the seal/validity change is made once);
   (b) whether to accept delete-only **reconciliation snapshots** (and a one-time
   backfill for existing tables) to close the backfill and `.load`
   divergences in section 4, or to accept a named staleness bound by folding them into
   the next seal. Without one of these, FlareDB hides rows that other engines see
   forever for a pre-existing table;
   (c) external maintenance: the document elsewhere suggests another engine's
   `rewrite_position_delete_files`/`expire_snapshots`/`rewrite_data_files` under
   principle 9, but today's recovery rejects rewritten/expired/foreign snapshots
   (`committed_ancestry`, `live_data_files_in_manifest`) and an external rewrite can
   race a seal. The honest options are to make recovery accept external rewrites and
   add the live-file commit check, to keep maintenance FlareDB-owned, or to accept
   delete-file and manifest growth until Phase 5. Recommendation: implement 1-4,
   decide (b) with the implementation ticket, and do not claim external maintenance is
   a safe path until (c) is implemented and tested.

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
tables under concurrent ingestion) is part of Phase 3's done test (FLA-237); no table reads from more than one source.

## Not in scope

- New index types, new SQL features, distributed execution, multi-writer.
- Wire compatibility with Pinot.
- Changing the pure-Rust policy or the `rdkafka` exception.
