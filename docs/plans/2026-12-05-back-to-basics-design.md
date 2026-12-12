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
6. **The index must be used.** `tests/query_path_e2e.rs` stays the contract; a change that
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
   catalog. Checked by FLA-253. Known gap: upsert tables, whose replaced rows are marked
   invalid only in FlareDB's memory, so other engines see every version (FLA-254 spikes
   writing Iceberg position deletes).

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
  authority can expire Iceberg snapshots by exact id (`owned_retirement.rs` →
  `iceberg_sink.rs` `expire_owned_snapshot_ids`), although `docs/ARCHITECTURE.md` says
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
5. FLA-241: delete `reader_retirement.rs`, `owned_retirement.rs`, `owned_recovery.rs`,
   FlareDB's exact-id snapshot expiry, and the fork's `expire_exact_snapshot_ids` and
   `set_snapshot_reference`.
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
    per-table override; its worst-case native size (measured for tiny records, large keys
    and large compressed batches) goes into FLA-244's fixed reservation. When FlareDB is
    slow, the queue and read-ahead fill and fetching stops; messages wait in Kafka.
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

FLA-200 baseline ([`benchmarks/baselines/2026-12-back-to-basics.md`](../../benchmarks/baselines/2026-12-back-to-basics.md)):
Done when also checks ingest throughput (about 120k rows per minute per table at about 4% CPU) and that macOS needs no explicit memory flags. FLA-202 found that Q46 repeated under a 6 GiB container limit crashed FlareDB because the decoded-column LRU cache thrashed (about 6.3 GB decoded per run against a 3 GiB pool) and process memory grew 2867, 4635, 4979, 5190 and 5429 MB over five runs; FLA-202 fixed the churn (its PR records the post-fix run), and the remaining out-of-pool decode memory of about 1.5 GB is FLA-247.

### Phase 4: One query path

- Merge `SegmentTable` and `MutableTableProvider` into one provider over `TableSnapshot`.
- Introduce `SegmentIndex`; move stats, bloom, inverted and range pruning behind it.
- Replace `SegmentQueryExec` with the partial-state star-tree source and DataFusion's
  final aggregate. Delete the listed consequences.
- Star-tree nodes store DataFusion partial-aggregate state built by DataFusion's own
  accumulators (open decision 6); delete the star-tree's own aggregate code.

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
| Does `TopKPushdown` change any plan today? | Decides whether it is deleted in Phase 1 or 4 | **Answered 2026-12-06: no — plans are identical, so delete it; no timing run is needed to decide.** A comparison suite (`tests/topk_pushdown_comparison.rs`) plans every `ORDER BY … LIMIT` / `LIMIT … OFFSET` shape through two sessions that differ only in whether the rule is registered: single- and multi-segment, ASC and DESC, filtered and unfiltered, a small offset and the back-half offset the rule's flip branch targets, plus a star-tree `GROUP BY … ORDER BY count DESC LIMIT`. Every plan is identical (only the scan-lease namespace and the `DataSourceExec` file-group order, both decided outside the rule, are normalised), and `TopKPushdown::optimize` applied directly to the DataFusion-only plan returns it unchanged. The rule's trigger pattern (`GlobalLimitExec → SortExec` with `fetch=None` → `CoalescePartitionsExec`) appears zero times in those plans and zero times across the 275 committed `tests/snapshots/*.snap` plans. It is not dead code by accident: a hand-built instance of its documented pattern still rewrites to a per-partition `SortExec(TopK)` under a `SortPreservingMergeExec`, which is equivalent to the plan DataFusion already produces — the only structural difference is that the rule keeps a redundant `GlobalLimitExec(skip=0)` on top (`topk_pushdown.rs:172-174`), which DataFusion's plan does not have. **Why it never fires:** `EnsureRequirements` (`datafusion-physical-optimizer-55.1.0/src/optimizer.rs:136`) runs before `LimitPushdown` (`:162`), and its `parallelize_sorts` (`ensure_requirements/enforce_sorting/mod.rs:319-360`) replaces coalesce-then-sort with a per-partition `SortExec(fetch, preserve_partitioning=true)` under a `SortPreservingMergeExec(fetch)`. The sort's fetch comes from `add_sort_above` via `add_sort_above_with_check` (`utils.rs:38-58`, `:114-124`); the merge's fetch is set by `parallelize_sorts` itself (`mod.rs:352-355`, `spm.with_fetch(fetch)`). `LimitPushdown` then folds `OFFSET` into the sort fetch as `skip + fetch` (`limit_pushdown.rs:232-250`, `with_fetch(skip_and_fetch)`), keeping the `GlobalLimitExec` only to apply the skip. The only thing in the rule with no DataFusion equivalent is the back-half **flip**: no DataFusion 55.1 rule reverses the sort to avoid a large `OFFSET`. It is dead for the same reason as phase 1 — it is phase 2 of the same rewrite, entered only after phase 1 matched, and phase 1 never matches. It is also not a TopK pushdown, and it is gated on `Precision::Exact` row counts (`topk_pushdown.rs:198-213`), so it can never fire on a filtered scan. With both phases unreachable there is nothing left in the rule, so **delete it in Phase 1** (which also removes its production-session registrations in `main.rs:400`, `http_api.rs:1006` and `read_replica.rs:250`, plus the tests' own busywork). If a large-offset reverse scan turns out to be worth having, it belongs in its own ticket as a general rule over statistics, not hidden in this one. Timing evidence: measured anyway, because the ticket asks for plans *and* timings. `tests/topk_pushdown_benchmark.rs` (6,000,000 rows over 6 sealed segments, median of 20 release-mode runs after one warm-up, on a quiet 10-core Apple M1 Max / 32 GB / macOS 27.2.1; the with-rule session always runs first) gives with-rule vs without-rule: `ORDER BY … ASC LIMIT 3` 11.50 vs 11.54 ms, `DESC LIMIT 3` 11.66 vs 11.75 ms, filtered `ASC LIMIT 3` 64.02 vs 65.15 ms, `LIMIT 3 OFFSET 1` 11.41 vs 11.61 ms, and back-half `LIMIT 3 OFFSET 5999990` 3046.42 vs 3042.99 ms. Every pair is within 2%, and an earlier full run of the same benchmark put the same shapes at 11.43/11.22, 11.50/11.65, 63.78/63.24, 11.81/11.71 and 3199.76/3075.82 ms — the sign of the delta is not stable, which is what identical plans predict. The back-half row is the most expensive shape by three orders of magnitude and is still identical in both sessions: DataFusion answers a 6M-row offset by fetching all 6M rows through the Top-K and dropping the first 5,999,990, so neither session reverses the scan — the flip branch is unreachable. |
| Can the vendored `iceberg-rust` patch be dropped or shrunk? | 132k lines of fork | **Answered 2026-12-06: shrunk, not dropped — see [the vendored patch after the reset](#the-vendored-patch-after-the-reset).** Lease admission, prepared admission, the retirement reference constructor and exact-id expiry lose their last caller in Phase 3; the footer and decoded-column cache seams, the upsert row selection and a one-line panic fix stay. The fork itself cannot go while FlareDB is on DataFusion 55: no released `iceberg-rust`/`iceberg-datafusion` accepts it. |
| Is native Parquet bloom-on-read acceptable on S3 once footers are cached? | Decides whether custom plan-time bloom pruning stays | **Answered 2026-12-07: replace — native wins cold and on `IN`, and plan-time pruning's one advantage is a warm cache hit that costs 3× the bytes to build.** Measured by `tests/fla198_bloom_measurement.rs` on 50 `memory://` segments (10,000 rows, 2,000-row groups, embedded bloom on a high-cardinality `event_id`, identical min/max sentinels in every segment so statistics can never prune and only a bloom filter can). Both arms run the real `SegmentTable` provider and differ in exactly two session fields (`ScanBloomPolicy`): plan-time pruning on with on-read off (today) versus plan-time off with on-read on (native). One counting `ObjectStore` on the session sees **every** read on both arms — plan-time footers, plan-time bloom loads and execution — because plan-time now resolves the store from the `RuntimeEnv` like execution does. Requests / bytes / segments opened for a present value, an absent value, and an `IN` of three: **cold** today 357 / 1,164,607 / 50, 350 / 1,111,420 / 50, 203 / 758,459 / 50; native 204 / 359,957 / 50, 200 / 320,840 / 50, 201 / 333,656 / 50. **Warm** today 4 / 51,285 / **3**, 0 / 0 / **0**, 50 / 640,907 / 50; native 53 / 244,077 / 50, 50 / 205,600 / 50, 51 / 218,416 / 50. Planning plus execution, cold: today 44.5 / 22.9 / 30.0 ms, native 16.4 / 15.7 / 17.1 ms; warm: today 6.5 / 3.0 / 28.4 ms, native 11.9 / 11.1 / 15.2 ms. Three facts decide it. (1) **The cold pass decides, and native wins it outright**: today's arm spends 250 bloom reads and 1,028,000 bytes per cold query because our loader issues one bounded read per (row group, column) — 5 per segment here — where DataFusion's opener coalesces a file's column bitsets into **one** read (50 reads, 205,600 bytes total). So the same bitsets cost today 5× the requests and 5× the bytes, and today is 1.5–2.7× slower cold (44.5 vs 16.4 ms, 22.9 vs 15.7 ms, 30.0 vs 17.1 ms). **Plan-time bloom pruning is therefore never free on first contact**: it must itself read each candidate object's footer and bitset before it can exclude the segment. That is also why its warm absent result is 0 requests — the bitsets are cached on the segment handle after the first query, so the cost is paid once rather than per query. `tests/managed_point_filter_pushdown.rs` now asserts this directly: a bloom-negative candidate has zero row-data reads but does issue footer and Bloom probe reads. (2) **Our pruning cannot see `IN` at all**: `collect_equality_predicates` (`src/table_provider.rs:830`) matches only `Expr::BinaryExpr(Eq)`, so an `IN` of three never loads bloom and scans every segment — 640,907 bytes warm and 28.4 ms, against native's 218,416 bytes and 15.2 ms. That is the single largest gap in the table and it is a missing feature, not an inherent cost. (3) **Plan-time pruning's only win is a repeated equality**, where it is genuinely excellent: 3 of 50 segments, 4 requests, 51,285 bytes, and an absent equality prunes to zero reads because the whole decision happened at planning. Native cannot match that, because it must open every file to reach its bitsets — but it pays for that reach once at 205,600 bytes, whereas today's arm pays 1,028,000 for the same information. **Recommendation: replace, in the order Phase 1 already plans.** Native is cheaper cold on all three shapes, cheaper warm on `IN`, and never re-reads a footer (0 footer requests warm in both arms). **Deviation from this ticket's design line, stated plainly:** both arms read through FlareDB's own `CachedParquetFileReaderFactory` and `ParquetMetadataCache` (`src/parquet_metadata_cache.rs`, wired at `src/table_provider.rs:465-497`), not DataFusion's `RuntimeEnv` `FileMetadataCache`, because both arms now run the real `SegmentTable` provider. The bloom answer does not depend on which footer cache serves the footer: a bloom bitset lives outside `ParquetMetaData` and is fetched by a plain ranged read, so neither cache can hold it, and FLA-196 measured DataFusion's cache giving the same 0 warm footer reads. No fourth seam was added for that reason. The two blockers FLA-132 cited are no longer load-bearing: footers are cached, and the bloom bitsets that are not cached are still cheaper per query than our own loader's version of the same bytes. The one regression to design around is decoding the same cached segment repeatedly at 3 segments instead of 50: keep a cheap warm path for repeated point lookups (a decoded-column or bitset cache), or accept the regression, which is larger than a rounding difference and should be quoted as it measures: a warm repeated present-value lookup costs 53 requests / 244,077 bytes against today's 4 / 51,285 — **13× the requests and 4.8× the bytes** — and a warm absent lookup costs 50 requests / 205,600 bytes against today's **0 / 0**. Today's figures are only reachable after paying the 1 MB cold build, which is the trade: native pays per query, plan-time pruning pays once. Do the `IN` gap either way: it is worth 66% of warm bytes on that shape and is a few lines in `collect_equality_predicates`, independent of which bloom path survives. Caveats: `memory://` has no network latency, so these are request and byte counts plus in-process timings, not cold-S3 latency; warm request counts are byte-identical across runs, while cold moves about 2% because concurrent segments initialise their lazy bloom cells in a different order. |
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
| **FLA-120 footer-size drift**: cold footer offset comes from a live `HEAD`, never the catalog `size_bytes` | `get_or_load_native` / `get_or_load_immutable`, `parquet_metadata_cache.rs:258-268,446-489`; `tests/fla120_s3_footer_size_drift_e2e.rs` | **Only if the caller supplies it.** Same cause as the `Immutable` row. Measured both ways on the prototype: with the catalog size the read fails (`Invalid Parquet file. Corrupt footer`), with one `HEAD` per file per planned scan `tests/fla120_s3_footer_size_drift_e2e.rs` passes. Whether that HEAD is still needed after Phase 2 is a separate question — see open decision 7. |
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
