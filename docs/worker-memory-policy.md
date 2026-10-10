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

On the recovered source based on fetched main d91ba4b, formatting,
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
