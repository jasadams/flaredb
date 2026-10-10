# Worker memory policy: FLA-147 implementation status

The implementation now admits named ingestion, decoder, index, metadata and
seal allocations through shared byte reservations, and replaces the per-message
sleep with capacity waiting. Recovery-source correctness, retry ownership,
coherent query generations and integrated FLA-148/149 regressions now pass fresh
local and external-storage gates. **FLA-147 remains incomplete:** the frozen
fixed-resource scaling comparison and declared process/container envelope still
need verification. Managed reservations are not a hard process RSS or cgroup cap.

## Configuration and compatibility

`SharedCacheMemoryPool::new(limit)` preserves the existing query-operator and
decoded-cache quota. It does not automatically configure physical Parquet
workspace, index-filter workspace or reader headers. `with_policy(limit,
unmanaged, seal)` and `with_seal_headroom` explicitly enable worker admission,
even with zero headroom. Production writers and replicas use `with_policy`.
An admission denial never changes modes. Explicit metadata/index configuration
and explicit buffer reservations remain checked in either mode; DataFusion
operator and decoded-cache accounting also remain active in legacy mode.

| Writer flag | Environment | Default | Behavior |
| --- | --- | --- | --- |
| `--memory-limit` | `FLAREDB_MEMORY_LIMIT` | 75% of detected available memory | Shared managed budget. An explicit zero is rejected; failed automatic detection retains the existing unbounded fallback. |
| `--memory-headroom` | `FLAREDB_MEMORY_HEADROOM` | `min(limit / 8, 256 MiB)` | Excluded from checked admissions for unmanaged/native workspace. |
| `--seal-headroom` | `FLAREDB_SEAL_HEADROOM` | `min(limit / 4, 256 MiB)` | Excluded from ordinary admissions and available to checked `SealScratch` work. |
| `--max-concurrent-seals` | `FLAREDB_MAX_CONCURRENT_SEALS` | `1` | Limits complete ingestion seals across tables and partitions, including finalization and production manual `FLUSH`. |

Explicit zero headroom differs from an unspecified automatic value. Combined
headroom exceeding the budget and invalid concurrency fail explicitly. Managed
streaming ingestion requires nonzero seal headroom. Replicas use the same
unmanaged-headroom default and an observed-pressure monitor, with no seal lane;
metadata and index caches receive their pool before loading.

Without a table byte override, the mutable-segment target is the smaller of
half the ordinary budget divided among topic partitions and one eighth of the
seal lane. `FLAREDB_MAX_SEGMENT_BYTES` and table overrides configure the byte
target; row and duration limits remain additional triggers. Materialized
capture bounds count every visible string value, including repeated dictionary
values. These quota splits are declared policies, not allocator measurements or
an Arrow-to-index peak multiplier.

Ingress defaults to a 1 MiB maximum record and a 1024 KiB Kafka queue per
partition, configurable with `FLAREDB_MAX_RECORD_BYTES` and
`FLAREDB_KAFKA_QUEUE_KIB`. Startup admits the configured native queue/fetch
quota for every partition and a raw-record slot before consuming. Native
compression, allocator overhead and external codec workspace can exceed that
accounting; the declared unmanaged margin and measured process envelope remain
necessary.

## Implemented admission and ownership

Mutable builders use capacity introspection and prospective growth checks,
including dictionaries, validity and retained capacities after reset. Raw
records and transformation output are admitted before growth. Oversized records
or indivisible work report explicit errors. Byte limits apply to active
partitions rather than relying only on row counts.

Physical Parquet admission preserves configured readers, supplied schemas,
virtual columns and existing encryption options. It plans projected physical
columns and row-group workspace, inspects page headers through bounded range
reads, and admits dictionary expansion and Arrow output before decoding. The
vendored pure Rust codec changes bound declared decompression output, including
malformed size declarations. Typed footer, page-index and encrypted metadata
preflights admit their representations before upstream decoding. This preserves
the existing Parquet/Iceberg/custom-reader contract; it does not enable a new
DataFusion encryption feature.

Index cache payloads and lazy metric chunks own their reservations beyond cache
eviction while readers pin them. Arrow backing allocations retain leases across
slices. Wrapper headers and buffer-registry storage are separately accounted.
Metadata leases retain shared schema and statistics allocations until their
last tracked aliases disappear. Cache-fill admission is optional, while an
explicit worker's underlying physical scan still requires admission; denial
must not become an uncharged worker fallback.

Live seal paths claim `SealScratch` for capture/concatenation/sort and index
representations. Star-tree growth is checked incrementally, including recursive
nodes and HLL state; cube/range/inverted paths also admit their work. Parquet
encoding uses an explicit writer quota and bounded row groups. With a declared
seal lane, the writer quota is that lane minus one quarter (rounded down),
capped at 64 MiB, leaving capacity for simultaneous capture, sort and index work.
A zero seal lane retains the one-eighth-of-managed-capacity quota. These are
reservation policies, not encoder peak estimates; a writer whose observed
workspace exceeds its quota fails before finalization. Ephemeral spool
files and sequential multipart uploads avoid retaining a whole encoded file in
memory. Blocking work retains its grants and concurrency permit through actual
thread completion after async cancellation.

The integrated primary-key store keeps authoritative keys and locations on disk,
with bounded key-cache and page-arena ownership and a bounded rebuild path.
Memory observations include the retained page arena even when the key cache is
empty. Validity payloads, registry keys, bucket capacity and publication gates
retain their grants through their respective owners. Per-segment validity and
catalog metadata still grow with history. DataFusion's infallible `grow`, native
libraries and opaque upstream workspace require separate observations and
diagnostics; the pool cannot refuse an infallible allocation after the fact.

A configured upsert source window admits its future registry installation before
accepting rows.
The ingestion coordinator retains that token, captured batches, buffer-registry
plan and completed publication steps in `PendingSeal`. Cancellation and retry
resume the same window and offset after blocking work has actually finished;
a stopped task can finish that same state through `flush_now`. Completed target
registration reuses the existing bitmap owner. Dropping an unused plan releases
its future credits without releasing bucket capacity still owned by the registry.

Storage providers capture hot batches and detached cold validity masks under one
publication barrier for both native scans and local aggregation operators. The
barrier is released before asynchronous IO and execution. STOP preserves the
configured provider's masks, remote locations and caches. Recovery closes the old
provider before rebuilding and installs a replacement after masks and primary-key
state are ready. Captured plans keep their owned generation; a delayed capture
from a closed provider fails. Physical file deletion still needs its separate
reader-lifetime contract.

Append-only index selection pins one exact Iceberg snapshot. A charged per-table
cache retains one positive or negative selection, serializes misses and permits
pinned plans to outlive cache reclamation. The cache requires a stable worker-pool
identity. Upsert tables do not select an unmasked append-only artifact. Catalog
checkpoint IO streams borrowed metadata instead of allocating a second complete
catalog and JSON string; resident catalog maps and upstream Iceberg metadata
workspace remain separate memory costs.

## Capacity waiting and observations

Ingress pauses on denied capacity, retains the pending record, and resumes only
when its next grant fits. Recoverable offsets do not advance past an unadmitted
record. Capacity waits service shutdown checks, manual flush requests and Kafka
control/error traffic while preserving the retained pending record. Persistent pressure waits
and reports diagnostics; it does not repeatedly seal an unchanged tiny segment.

Live and manual seals service Kafka control traffic and check shutdown every
100 ms while queued or active. Shutdown cancels the async attempt; the final
flush waits for retained blocking work and resumes the same PendingSeal window.
Manual requests receive an explicit interruption response rather than a false
durability acknowledgement. One slow seal with the default single permit still
delays other partitions' ingestion.

Startup pauses the assigned partition, splits its data queue, synchronously
seeks the exact checkpoint-derived offset (or Beginning), and only then resumes.
The successful bounded seek purges pre-split deliveries so the main queue stays
available for control polling even when one borrowed record is retained. Pause,
seek and resume validate per-partition results; only the native assignment
readiness error is retried, and timeout/other failures leave startup closed.
An unexpected second control-queue record fails explicitly without replacing the
pending record or advancing durable offsets. Consumers use manual assignment;
future subscription/group changes must reassess callback and rebalance deadlines.

Process RSS and cgroup-v2 usage refresh every 250 ms; subsystem estimates
refresh every five seconds. Cgroup observations include current usage, finite
limit, anon/file/inactive-file bytes, availability and freshness. Unlimited
limits clear the numeric limit and finite flag; failed reads mark observations
unavailable. Working-set observation subtracts only the reported reclaimable
inactive-file portion bounded by reported file bytes. It is not managed-byte
attribution or a guarantee of kernel reclamation.

Observed admission compares that working-set observation plus outstanding
managed reservations and the candidate against the actual finite cgroup limit
with declared headroom. The shared admission lock prevents concurrent requests
from spending the same observed room. This deliberately double-counts already
materialized managed owners. Releasing a grant removes prospective liability,
not measured physical memory; stale known-finite observations fail closed.
Idle cache owners are reclaimed before waiting, and refresh/release notifications
wake waiters. Neither RSS subtraction nor this check proves allocator retention.

Metrics distinguish managed reservations from estimates and kernel readings:

- Shared total and query/cache/ingestion/metadata/native-ingress/seal-scratch
  bytes, configured budget/headroom, peak, current overcommit, non-seal
  overcommit and infallible growth events.
- Process RSS and cgroup current/limit/working-set values with availability,
  freshness and finite-limit status.
- Mutable input estimates, disk PK cache and page-arena bytes, and validity
  container statistics. These estimates exclude named control/allocator
  overheads and are not substitutes for reservation gauges.
- Subsystem sample completeness and observation duration. Contended locks leave
  previous complete estimates visible with a false completeness flag.

`flaredb_seal_phase_duration_seconds{table,phase}` covers queue wait through
capture, concatenate, sort, encoding/commit, index build, upload, catalog/PK/
validity finalization and provider handoff. Scope exit records success, error
and cancellation. A canceled async timer measures that scope's lifetime; a
blocking job can continue under its retained permit after that scope ends.

## Remaining integration and acceptance checks

Coordination owns admission, waiting, concurrency and publication scheduling.
Storage owns typed allocation plans, buffers, indexes and validity lifetimes;
local DataFusion operators use the shared pool. These interfaces add no cluster
membership or network exchange to storage or local execution.

The preserved bac6c7c checkpoint's combined integration regression gate passed
`cargo test --locked --no-fail-fast` (historical evidence, not verification of
this recovery source):
1,798 tests passed, none failed, and 19 were ignored. Production library/binary
Clippy passes with `-D warnings`. The regression coverage includes:

1. Persistent `PendingSeal` ownership through capture, retries, cancellation and
   post-commit finalization, including initial sealing and checkpoint retry when
   the normal lane is full. Original buffer credits, captured batches and
   publication fences survive failures.
2. Coherent hot/cold generations for native and custom queries. Masked SQL scans
   reject raw Ready substitution; indexed plans retain exact snapshot identity.
   All 106 query-path assertions pass.
3. FLA-148 atomic publication with FLA-149 disk PK state, incremental validity,
   fully superseded captures, retry/cancellation, and manual STOP/INGEST recovery.
   STOP retains its exact registered provider and rejects ownership mismatches;
   paused recovery excludes concurrent compaction publication.

That checkpoint's external storage gate also passed ten regressions: real MinIO streaming
with bitmap validity, four Iceberg read-replica cases, three Iceberg sink cases,
and two Iceberg star-tree cases. The deletion-vector fixture requiring unsupported
upstream commit functionality remains excluded.

The original FLA-147 acceptance criteria remain authoritative. The frozen
increasing-history benchmark still requires separate evidence.
Codec/native/opaque workspace and infallible DataFusion growth remain explicit
limits on any envelope claim. Passing reservation and durability tests alone
does not establish a process memory cap.

## Frozen benchmark protocol (eligible comparison still outstanding)

Preserve clean-baseline and final executables with source hashes and identical
Cargo features. Run each alone with four CPU cores, a 6 GiB cgroup-v2 limit and
4 GiB managed budget. Record explicit headroom settings. Use deterministic wide
string event/profile/session fixtures, concurrent producers and queries, and
real storage plus documented latency-injected storage.

Compare 156 and 624 immutable segments (1x/4x, exceeding 621 at 4x), keeping
CPU, RAM, live ingestion, segment thresholds and storage latency fixed. Record
RSS/cgroup/managed/subsystem maxima, phase times, throughput, pressure duration,
tiny-seal counts, failures and recoverable offsets. Report historical PK,
validity and catalog growth separately. Envelope violations are failures.
Baseline smoke tests are not scaling measurements; no before/after improvement
or completed FLA-147 process-envelope claim is asserted here.

## October 10 recovery repairs

The recovery replays the combined checkpoint onto fetched main d91ba4b while
retaining current repository tooling. Managed ingestion now accumulates small
messages into bounded 128-row primitive/key chunks instead of retaining one
Arrow chunk per message. Incoming batches are admitted atomically; larger batches
use a checked power-of-two chunk. Cached frozen ownership/header counts avoid
repeated scans of previous chunks. Prospective capture admission includes active
copy alignment, possible upsert filtering, replacement builders and temporary
primitive wrappers before allocation. Timezone-bearing timestamps retain their
schema types. Pinned snapshots preserve independent backing lifetimes.

Local index directories retain a fixed-size persistent generation UUID plus
device/inode identity. Directory handles remain transient during acquisition,
which prevents inode recycling while enrolling; no handle remains in historical
segment owners. Enrollment publishes complete marker bytes without overwrite
and syncs the marker and directory. Corruption fails explicitly. A writable legacy
directory enrolls once; read-only serving requires prior enrollment. Whole
directory replacements must never copy a retired generation marker.

The original fixed-resource runs were ineligible for a completed comparison:
baseline 1x timed out draining, candidate history layouts failed, and baseline 4x
exhausted directory descriptors. The repairs preserve all frozen memory budgets,
segment thresholds and fixtures. Fresh source validation and separately named
optimized reruns are required; these changes make no process-RSS cap claim.

### Fresh recovery-source validation

On recovery commit `5918c3d`, based on fetched main d91ba4b, formatting,
`cargo check --locked --tests` and production
`cargo clippy --locked --lib --bins -- -D warnings` completed with exit 0.
Every compilation ran through this worktree's `scripts/dev-build`, with its own
target directory and unchanged default test profile.

Focused gates passed: 88 mutable-segment tests (including 4,000 wide single-row
appends within the unchanged capture limit and pinned backing lifetimes), seven
directory-generation tests, 78 Parquet-segment tests (including 1,100 retained
descriptors without retained directory file handles), 30 task-admission tests
(one existing broker test ignored), 20 incremental-seal tests (one benchmark
ignored), and seven seal-lifetime tests. The incremental module's corrected
selector is `ingestion::task::incremental_seal_tests`; an earlier zero-match
selector is explicitly not coverage evidence. All 106 typed query-path tests pass.

The fresh full `cargo test --locked --no-fail-fast` completed with exit 0:
1,816 passed, zero failed, 19 ignored across 38 suite summaries. Ten external
regressions also passed against real local storage: one MinIO streaming/bitmap/
latency case, three Iceberg sink cases, four read-replica cases and two star-tree
cases. The previously documented unsupported upstream deletion-vector commit
fixture remains explicitly excluded. The local MinIO case used a fresh recovery
bucket; testcontainers provided separate Iceberg fixtures.

Two new-test setup failures were retained before correction: the queued-seal
fixture initially used a current-thread Tokio runtime for existing blocking
publication, then lacked the catalog table required by its final durable flush.
The fixture now uses the production-compatible multi-thread runtime and creates
its table; all shutdown, original-row, offset, reservation and final-flush
assertions remain intact. Production Clippy findings were fixed without lint
suppression. Independent source reviews approved these repairs.

These passes establish exercised admission/lifetime/durability/index behavior.
They do not establish a process RSS/cgroup cap, an eligible before/after scaling
comparison, CI success, release readiness, or production deployment.

### October 10 frozen M3 matrix on `5918c3d`

All four runs exited 1. The exact protocol, budgets, 30-second query timeout
and 1,800-second catch-up timeout were unchanged. The baseline was clean
`8cbc66a`; candidate source was `5918c3d`. Both default-feature release builds
completed through `scripts/dev-build` and were captured before measurement.
Baseline executable SHA-256 was
`9d35bea905e535d13dc5ce09d3f2ce2e199577c3364349d602db9073c9337ea2`;
candidate executable SHA-256 was
`b52bd4af67165034b5b7eab6428e85ed53f6bf805b59e7c21a4a8786932cedf3`.

| Run | Verified coverage | Failure | Cgroup lifetime peak, bytes | Engine HWM, bytes |
| --- | --- | --- | ---: | ---: |
| Baseline 1x | Exact 156-segment seed and restart | Durable catch-up timed out; approximately 19.5 rows/s per partition | 3,307,610,112 | 3,365,961,728 |
| Candidate 1x | Exact 156-segment seed/restart; durable catch-up to 368,000 records per table | Six query errors, including admission rejection, timeouts and final verification failure | 4,741,414,912 | 4,650,512,384 |
| Baseline 4x | Exact 624-segment seed and restart | File-descriptor exhaustion on manifest reads, ten query errors and durable catch-up timeout | 5,265,182,720 | 5,328,494,592 |
| Candidate 4x | Exact 624-segment seed and committed watermarks | Seed payload verification for events timed out; no restart or live workload | 3,276,718,080 | 2,287,562,752 |

The kernel peaks include the terminal Python hook; engine HWM is recorded
separately before shutdown. All seven engine generations have matching
PID/cgroup/invocation terminal evidence, with zero kernel `max`, `oom` and
`oom_kill` events. These observations do not establish acceptance: the failed
queries and missing final verification remain failures.

The producer delivered 480,000 live records in each run reaching that phase.
Actual submission rates were 3,999.69/s for baseline 1x, 4,000.91/s for candidate
1x and 4,000.77/s for baseline 4x. Submission is separate from successful engine
ingestion. Baseline 1x overlapped an unrelated build and is timing-ineligible;
durable build-queue history confirms no overlapping build for the other runs.
Host quietness alone does not make any failed run an accepted comparison.

Raw evidence, terminal records, immutable binaries and provenance remain under
`/home/jason/.cache/flaredb-task-tmp-20261010`. Run directories are
`fla147-m3-{baseline,candidate}-{1x,4x}-20261010-5918c3d`; extraction results are
in `fla147-recovery-analysis-5918c3d`. Failed artifacts are preserved unchanged.

The measurements exposed an admission path that evicted cache owners but
returned its original observed-headroom denial without rechecking actual
released liability. The follow-up repair retries the unchanged guard after
incremental reclamation; pinned buffers remain charged and reclamation does
not imply physical memory release. Cold Parquet preparation also moves inside
the existing per-file single-flight lock and shared fill limit, reusing its
typed reader and plan while preserving full-projection eligibility. These
changes preserve storage-reader ownership and local cache-fill coordination.
Their source review does not establish the cause of all measured timeouts or
a repaired benchmark result. Fresh executable validation and separately named
optimized measurements remain required.

### Validation after the measured failures

The admission/preparation repair adds six regressions: unchanged-sample
reclamation, pinned and insufficient-room rejection, real-reader preparation
deduplication, full-projection eligibility, typed bypass/error handling and
bounded cancellation cleanup. Focused pool, Parquet-source and column-cache
modules passed 27, nine and 12 tests; the pressure module passed 14 in an
unchanged single-thread retry. An earlier concurrent RSS-monitor fixture
failure is preserved; its later monitor sample was not captured. The same
fixture passed in the final default-thread full suite.

The first full suite after those repairs exposed a separate planning conflict:
compaction changed catalog identity between metadata capture and guarded
provider construction. Planner coordination now retries only a typed snapshot
conflict, recapturing schema, index inputs, metadata and hybrid selection with
a 16-attempt bound and cancellable yields. The existing query deadline is not
reset. Mutable attachment and local execution construction follow successful
capture; execution, storage and closed-provider errors are not retried. The
identity check remains mandatory. A deterministic real-compaction regression
verifies fresh capture and one execution build; a second verifies terminal
errors, the conflict bound and cancellation.

After independent review, formatting, `cargo check --locked --tests` and
strict production library/binary Clippy exited 0. Both new capture tests, the
original strict concurrent-compaction regression and all 106 query-path tests
passed. The final default-thread `cargo test --locked --no-fail-fast` exited 0:
1,824 passed, zero failed and 19 ignored across 38 suite summaries. The ten real
MinIO/Iceberg cases also passed again using a fresh fixture bucket; the same
unsupported upstream deletion-vector case remains excluded. All compilation
used `scripts/dev-build`, with no source changes during the final chain.

These correctness passes do not replace a fresh optimized benchmark or the
current-head CI gate. The measured `5918c3d` failures remain failures.

### October 10 repaired measurements on `f219703`

The repaired default-feature release build completed through `scripts/dev-build`
with tracked source clean before and after compilation. Its immutable executable
SHA-256 is `738cf0fb62d0c5d9519b7f98ad1309bc4161316ca90f0195226b42885086c63d`.
The source commit is `f21970374da3d70782b7af04ed17c89d1c9336db`; the baseline
binary remains the unchanged, provenance-captured `8cbc66a` binary above.
Budgets, CPU, rates, layouts and deadlines were unchanged. Three fresh runs
completed; the earlier quiet baseline 4x failure remains the baseline evidence
at that history size, rather than claiming a new paired comparison.

| Run | Outcome | Cgroup lifetime peak, bytes | Engine HWM, bytes |
| --- | --- | ---: | ---: |
| Baseline 1x repeat | Exact seed/restart; zero query failures, but durable catch-up timed out at roughly 20 records/s per partition | 3,163,308,032 | 3,225,292,800 |
| Repaired candidate 1x | Rate met; 129 successful queries, zero failures; exact durable catch-up and final restart verified | 4,738,371,584 | 4,664,909,824 |
| Repaired candidate 4x | Rate met; exact seed, durable catch-up and both restarts verified; 23 successful queries and 14 HTTP 408 query timeouts, so acceptance failed | 5,550,927,872 | 5,435,043,840 |

The producers collectively delivered 480,000 live records in each run without
producer failures. Actual
submission rates were 4,000.81/s, 4,000.75/s and 4,000.70/s respectively; these
are producer rates, not sustained engine throughput. Candidate 1x reached
368,000 durable records per table and offset 367,999; candidate 4x reached
992,000 and offset 991,999. Upsert-visible profile counts remained 208,000 and
832,000 respectively. Exact seed file counts, final payload/count SQL and
snapshot identities across both candidate restarts were independently audited.

The baseline repeat overlapped three build jobs, with 534 contended host samples,
and is timing-ineligible. Candidate 1x had no sampled or durable build overlap.
Candidate 4x overlapped a brief build during final restart verification only
(five samples, 11:59:00.461–11:59:05.962 UTC), making the overall run
timing-ineligible. Its 14 timeouts occurred earlier, from 11:50:49.232 to
11:52:29.301 UTC; the overlap cannot explain them. Eleven requests completed
during live load and three crossed into catch-up. All failed at the unchanged
30-second query deadline; none were admission or storage HTTP 500 errors.

All eight engine generations across these fresh runs have matching terminal
PID/cgroup/invocation evidence and zero kernel `max`, `oom` and `oom_kill`
events. Transition HTTP metrics polling errors did not remove physical samples
or terminal hooks. Raw candidate 1x `measurement_eligible=false` is preserved:
manual review supports only the qualified observation that this frozen 1x
workload stayed within 6 GiB. Managed reservations, engine HWM, cgroup peak and
allocator retention remain distinct. These results establish neither a universal
RSS cap nor a clean latency/scaling improvement; candidate 1x live-query p95 was
approximately 19.85 seconds, and candidate 4x query acceptance failed.

Fresh raw evidence lives under `/home/jason/.cache/flaredb-task-tmp-20261010` in
`fla147-m3-{baseline-1x,candidate-1x,candidate-4x}-20261010-f219703` and adjacent
host logs. The matrix summary is `fla147-recovery-matrix-f219703-summary.json`;
the optimized binary and build provenance are in
`fla147-recovery-candidate-f219703-artifact`. All earlier failed artifacts remain
unchanged. FLA-147 remains incomplete: the 4x query latency failure is unresolved,
and current-head executable PR CI is absent, tracked by FLA-152. An empty CI check
list is not a passing gate. PR #113 remains draft and unmerged.
