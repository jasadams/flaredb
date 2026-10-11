# FLA-168: practical ingestion-buffer budget

Status: independently reviewed and implementation-ready under Jason's revised scope.
Written verdict: `docs/review-logs/fla168-practical-design-review-20261011-private.md`;
zero unresolved major or critical specification findings. No implementation or runtime pass claimed.
This revision supersedes the earlier native-allocation design in this file.
Jason explicitly authorized dropping strict native receive/decompression allocation
proof on 2026-10-11: the priority is stopping ingestion buffers growing without
bound. Use stock rdkafka; no native patches, client replacement, Patricia PK map,
or authoritative validity representation rewrite is required.

## Base, instructions and ownership

Base: fetched default branch `107cc5858115eb2207d99c9ce683ad44b103dc33`.
Worktree: `/home/jason/repos/rust-olap-worktrees/design/fla-168-ingestion-budget-20261011`.
Instructions read: `AGENTS.md`, `CLAUDE.md`, `.claude/build-test.md`,
`docs/CODING_STANDARDS.md`; common contract: `docs/MEMORY_BUDGET.md` and
`src/memory_config.rs`/`src/memory_budget.rs`. Complete Trakkt FLA-168 and Jason's
current explicit scope revision control this design. FLA-167 is available; no
sibling implementation or FLA-174 qualification blocks this delivery.

Ingestion owns retained source/input and its internal cached representations.
Storage owns authoritative PK/validity state. Sealing owns persistence workspace.
Coordination selects the profile and schedules finite intake/drain. Storage and
local DataFusion operators remain independent of distributed scheduling/exchanges.
The cap is an admitted ingestion-backing limit, not a process-RSS ceiling.

## Managed coverage and the native caveat

Manage mutable primitive/key/string backing, dictionaries and their directories,
retained decoded/derived batches, ingestion queues, frozen/pending input, and
cached mutable snapshot input copies. All owner-bearing aliases retain the full
backing charge until their final reference drops. Reader pins remain charged after
mutable removal or successful seal. Distinct copied backing is charged separately.

Stock rdkafka native fetch/receive/decompression, codec scratch and message
metadata remain **Unmanaged**. Its queue/fetch settings reduce ordinary prefetch
but are not strict memory guarantees: a first oversized batch, expanded compressed
batch or in-flight response can exceed nominal limits. This caveat is accepted
scope, not an unresolved readiness gate. Query-only computation, authoritative
storage state, and current sealing workspace also remain unmanaged. Report these
paths plainly; do not claim process-wide cap/protection.

## Concrete runtime interfaces

```rust
struct IngestionRuntime {
    budget: Budget,
    // One admitted processing lane and one pending persistence input node-wide.
    // Fixed startup registry/partition counts; no growing task-per-record queue.
}
struct PreparedAppend {
    // Preadmitted destination capacities and frozen-capture capacity increment.
    // Source offset and validated row, unpublished until commit.
}
struct CapturedInput {
    // Existing owner-bearing Arrow views, offset watermark and finite directory.
}
```

Use existing `Budget::try_reserve`, `Reservation`, `OwnedBytes`, immutable Bytes
and Arrow Buffer views. Add only the common safe fixed-size mutable-backing adapter
needed to fill admitted buffers and freeze them into existing immutable owners:

```rust
impl Reservation {
    fn into_mutable_backing(self) -> Result<OwnedMutableBytes, AllocationError>;
}
impl OwnedMutableBytes {
    fn as_mut_slice(&mut self) -> &mut [u8]; // fixed length; exclusive; no resize
    fn freeze(self) -> OwnedBytes;           // same backing and reservation
}
```

No private ledger, pointer registry, retrospective ownership constructor or
release-notification framework. A single bounded retry timer with cancellation is
sufficient; common Drop stays nonblocking/allocation-free. Preserve FLA-167 alias,
old-plus-new replacement, allocation-error and contention tests.

## Retained allocation adapters

The existing mutable implementation copies decoded batches into growing Arrow
builders and a segment-wide dictionary. `estimate_memory_bytes` and
`get_array_memory_size` are useful diagnostics, not admission. Do not simply add
one reservation beside `MutableSegment` and refund it on `drop_flushed`.

1. Primitive values/nulls and dictionary keys use admitted fixed chunks; construct
   Arrow arrays from common owner-bearing buffers. Freeze reuses backing. Replace
   active-tail `finish_cloned` copies with separately admitted immutable output.
2. Preserve segment-wide stable dictionary IDs and existing integer-grouping query
   paths. Store dictionary value bytes/offsets and key-directory backing in admitted
   chunks. The dictionary's lookup/directory growth needs an explicit finite
   destination capacity, admitted before replacement while the old table remains
   live. Use fixed-capacity dictionary lookup arrays if current HashMap capacity
   cannot provide that bound; this is input dictionary adaptation, not the
   authoritative storage PK map. Array size and load-factor checks are centralized
   in the mutable adapter. Existing dictionary query semantics remain unchanged.
3. Retained decoded/transform output uses admitted buffers. Parse/transform one
   record at a time in the single finite processing lane. JSON DOM and temporary
   Arrow/transform scratch remain bounded outstanding work, explicitly unmanaged
   transient workspace; no strict decoder-internal allocation proof is required
   in Jason's revised scope. Determine exact retained field sizes before copying
   into managed backing. A temporary decoded batch may coexist with retained input;
   do not call temporary bytes managed or pretend RSS equals ledger usage.
4. Snapshot/cache output retained by ingestion receives its own admitted owner-
   bearing backing. Sources and outputs coexist in accounting. Query-only filtering,
   casts and aggregates that are not cached/retained input remain current unmanaged
   query workspace. Buffer/null/child/dictionary views carry owners individually;
   a batch wrapper cannot refund backing while a child view lives.
5. Frozen/pending capture directories have fixed admitted capacities and finite
   count. Keep frozen input charged to Ingestion throughout current sealing APIs;
   no transfer or second charge to unmanaged Sealing. Persistence-internal encoding,
   sorting, index builds and uploads remain existing sealing workspace.

All simultaneous chunk/table/directory/owner counts must be finite. Allocate
fixed directories or preadmit their exact replacement capacity. Allocator rounding,
control blocks and runtime metadata are headroom as in FLA-167. A cap of retained
backing does not claim allocator/OS RSS equality.

## Progress and oversized input

Startup reserves fixed baseline backing B (registry, finite chunk/batch/partition
directories and their owners) and fixed completion allowance W before accepting
input. W is at least 256 KiB: separate 64 KiB processing and capture-fill slabs,
plus 128 KiB minimum completion/directory workspace. Checked schema-dependent
minimum append/capture representation sizes may increase W; use exact node/buffer
layouts and include all fixed metadata capacities. Reserve W inside Ingestion and
keep it unavailable to accumulated source input. Reject startup if B + W + the
minimum nonempty supported input/capture backing exceeds the cap. A 64 MiB cap
does not bypass this calculation. Diagnostics list B, W and the schema minimum.
Completion slabs are fixed temporary managed backing, distinct from the cumulative
retained capture output credits below.

Before accepting a row, obtain its append capacity **and** its incremental worst
retained capture capacity. Maintain checked per-segment expanded capture sizes:
logical Utf8 bytes per row including repeated dictionary values, offsets/nulls,
primitive buffers, validity selection and fixed batch directories. Dictionary
residency alone does not bound a whole-segment Utf8 capture. Reserve capture credit
as rows enter; sealing consumes that reservation to create retained capture
backing. Advance reservation incrementally, never reserve an arbitrary multiplier.

When the next row cannot obtain input plus capture capacity, stop that partition's
append and drain the current segment. Unpublished preparation is all-or-nothing:
on any append/dictionary-replacement/capture admission failure, drop every newly
obtained unpublished reservation and temporary managed output before scheduling
drain or waiting. Existing source/cumulative capture owners remain intact. Do not
wait with a partial PreparedAppend or replacement destination holding credit that
drain requires. Obtain a fresh complete preparation after drain.
`freeze_capture` keeps mutable visibility
until immutable publication; capacity waits cannot hold publication/storage locks.
Only one capture/persistence job runs node-wide. The current loop processes one
record; one decoded pending record per processing lane is sufficient. A failed
seal retains managed mutable/frozen input and retries without an expanding backlog.
A reader may hold retired input at cap; wait for its release/cancellation and
report that condition. Do not forcibly refund live backing.

Do not introduce an arbitrary 8 MiB message ceiling. If a record fits after ordinary
mutable drain, retry and admit it. If exact required managed input plus capture
coexistence plus unavoidable B/W terms exceeds the Ingestion allowance even after
all reclaimable source data drains, fail that partition with topic/partition/offset, required bytes and
configured cap and complete old-plus-new retained replacement/capture peak; do not skip, truncate or advance the durable checkpoint. Raising
`--memory-ingestion` and restarting permits ordinary replay. Malformed-input skip
behavior, where currently documented, remains distinct from capacity failure.

## Scheduling, native tuning and defaults

Writer registers Ingestion Managed; Replica Disabled. Proposed cap default:
25% of the effective envelope rounded down; supported minimum 64 MiB. Explicit
`--memory-ingestion` / `FLAREDB_MEMORY_INGESTION` uses the common checked parser.
Headroom default: max(64 MiB, 10% of envelope). Reject cap plus headroom above the
node envelope. Other groups remain Unmanaged with current settings/behavior.
These defaults allocate a useful intake allowance without claiming uncovered
neighbors fit in the remaining memory.

Use a finite startup pool of stock StreamConsumers keyed by existing source
table/source replay identity plus existing connection/broker/authentication/group
identity. Different tables reading the same topic/partition have independent
checkpoints and transforms and therefore require independent consumer assignment/
seek state, even if broker/group settings match. Deduplicate only fully equivalent
delivery/checkpoint semantics. Each consumer assigns all its table/source partitions
instead of one consumer per partition. Preserve
multiple source configurations and their current connection semantics; no forced
single-cluster restriction. Set `enable.auto.commit=false`,
`enable.auto.offset.store=false`, `queued.min.messages=1`,
`fetch.message.max.bytes=1048576`, `fetch.max.bytes=1048576`, and
`fetch.wait.max.ms=100`. These low-prefetch defaults are scheduling knobs, not
record rejection limits or native allocation guarantees.

Give the pool a fixed nominal queue allowance `min(64 MiB, ingestion_cap / 4)`;
this is an explicit intake policy, not Ingestion backing credit for native memory.
With separate partition queues, `queued.max.messages.kbytes` applies per partition
queue, not once per consumer. Let N be the total assigned table/source partition queue instances across
the pool, counting shared topic/partition assignments separately when replay
identities differ. Set every consumer
`queued.max.messages.kbytes = min(1024, floor(nominal_allowance / (N * 1024)))`,
using checked arithmetic; require at least 1 KiB per partition queue. Reject
impossible source/partition counts at startup rather than increasing the total
nominal queue allowance. Show consumer count, partition queue count, per-queue
settings and aggregate nominal queue sum in diagnostics. Fixed startup admission
also applies to later source/partition registration: rebuild/reconfigure the pool
through a controlled stop/drain boundary under the same allowance, or reject a
registration that cannot fit; never silently add queues to an unchanged allowance. Also report broker/in-flight/decompression overshoot as
unmanaged; the sum of queue knobs cannot establish a strict native bound.

Explicit assignment/seek uses each partition's existing durable start offset;
no consumer group rebalance changes durability semantics. Use stock safe
partition queues (`split_partition_queue`) with one global round-robin dispatcher
over eligible table/topic/partition queues. Poll at most one record from the next
eligible partition; do not drain a shared hot queue and claim fairness. Maintain
at most one delivered pending native record and one processing lane node-wide.
Partition queues sharing a consumer do not create independent consumer instances.
Keep necessary control/error polling bounded and ensure queue readiness cannot
spawn unbounded tasks. Pause affected intake when managed append admission fails;
drain then resume on retry. Already queued native input remains unmanaged. Fairness
fixtures must prove a hot partition cannot permanently strand another configured
partition or source. Cross-partition total ordering is not promised.

Startup has a checked finite input-registry/partition-directory capacity based on
configured tables/partitions. Admit that fixed metadata backing plus processing,
queue and capture directory backing. Reject configurations whose required fixed
managed baseline plus reserved completion allowance and minimum nonempty input/
capture terms exceed the cap; testing only baseline equal to cap is insufficient. Segment row/time/byte settings continue to
control segment formation; they never override shared admission. Minimum 64 MiB
is a supported runtime overhead policy, not a promise every schema/record fits:
individual exact requirements plus unavoidable fixed B/W terms are validated
through the admission path.

Retry temporary saturation after real drain/release, on one cancellable 50 ms timer
when no notification exists. Contention gets bounded yield/retry and a separate
reason. Successful records never receive the old fixed RSS throttle delay.

## Existing storage APIs, visibility and durability

Retain existing `PartitionUpsertManager`, PK HashMap, bitmap registry and their
persistence APIs. They are storage-owned/unmanaged. Do not insert a fake bounded
`DirtyPermit` or pretend a full HashMap rehash/bitmap clone is covered by input
credit. Their current costs are accepted neighboring coverage in this revision;
no dirty-admission representation overhaul is needed to enforce managed input.
Use one processing lane, and serialize drain through current APIs on a finite
blocking lane where required. This bounds concurrent calls, not storage residency.

The current append-before-PK path can expose partial upsert state. Add a table-
local publication fence shared by mutable/immutable snapshot capture, immutable
validity version capture, snapshot cache generations, upsert append and compaction
swap. Prepare decode/managed capacity and expected PK/validity operations before
publication. Under the fence and established manager/storage lock order, recheck
generation and perform the row update as one reader-visible operation. On failure
restore PK, old/new validity and append visibility before releasing the fence;
failed row offsets remain eligible for replay. This narrow correctness adapter is
necessary; a manager mutex alone does not fence provider readers. Document audited
lock order for compaction, sealing and upsert before implementation.

Provider snapshot capture must obtain mutable rows, immutable segment list and
validity versions from the same publication generation. Execute after releasing
the fence. Old snapshots retain their source/validity generation and backing. Under the
publication fence, clone each required authoritative immutable validity bitmap
into an immutable `Arc<RoaringBitmap>` snapshot (or retain an already immutable
version). Never retain only the shared mutable registry RwLock: later invalidation
would change an old snapshot. These storage/query validity copies remain explicitly
unmanaged. Mutable source validity copies retained in input snapshots remain
managed; their owner-bearing backing is captured consistently under the fence.
Prepare managed capacity outside the fence; fill bounded snapshot/capture input
under it, then run query work outside it. Current neighboring storage allocation
can still occur inside its existing update path; do not label it no-allocation.

`post_flush_updates` currently saves checkpoint before `flush_dirty_bitmaps`
(`task.rs:1657–1671`). Move/fence upsert durable checkpoint publication after
required local/shared validity persistence, catalog durability and immutable
publication. Do not acknowledge an admitted row merely because it is in RAM.
Retain current local and supported Iceberg identity/watermark recovery behavior.
Persistence failure stops intake and retains managed input; retries/restart use
last durable offsets. Test crash barriers between each stage rather than assuming
current ordering already satisfies this contract.

Shutdown cancels admission waits and native intake, drains admitted input through
current persistence, and reports failure without checkpoint advance. Await actual
task/native destruction before refund assertions; held query views retain credit.

## Pressure response and telemetry

Remove ingestion's ordinary RSS throttle/70% and 80% pressure branches, per-message
sleep and RSS largest-segment selection. Keep a distinctly named true node-emergency
signal: proposed stop at 95% effective envelope RSS, recover below 90%, sampled
each second. It pauses intake/requests drain while still obeying managed admission.
This best-effort emergency detector is not the ordinary ingestion controller.
Existing query `--memory-limit` remains an untouched query setting, not an alias.

Report common Ingestion limit/used/peak and startup terms/provenance; managed
mutable, decoded/derived retained input, capture reservations, frozen input,
retired reader-held backing and cached snapshots; finite lane/consumer counts and aggregate nominal native queue settings.
Credit includes unused preallocation. Components reconcile without double-counting
shared aliases. Pressure reasons: `ingestion_capacity`, `reader_pinned`,
`persistence_failed`, `node_emergency`, `admission_contention`, `record_cannot_fit`,
`cancelled`. Expose source and durable offsets separately; no metric labels per
record key/offset. STATUS/startup clearly lists native/decoder transient workspace
and the other unmanaged subsystems. Another group's saturation alone does not
cause an ordinary ingestion delay; actual emergency pressure is separate.

## Executable acceptance fixtures

These are implementation specifications, not tests run by this documentation.

1. Common mutable-backing extension: admission precedes allocation; freeze retains
   one owner; aliases and child views pin full backing; old/new replacements coexist;
   failed allocation, contention and awaited cancellation retain utility guarantees.
2. Managed mutable dictionaries/primitives and real snapshot/cache paths: repeated
   and unique strings, exact-cap replacement failure, cached old generations, child/
   null/dictionary views held after `drop_flushed`; usage never exceeds cap and
   refunds only at final backing destruction. Preserve dictionary integer-grouping
   and applicable `query_path_e2e` index-path assertions.
3. Capture progress: repeated large string values whose logical Utf8 expansion far
   exceeds dictionary residency, invalidated rows, capture-capacity reservation
   exhaustion, failed partial append/replacement preparation, slow seal and held
   reader pins. Assert all unpublished preparation credit is released before drain
   and fixed B/W feasibility rejects insufficient startup caps. Drain must begin without a new Kafka
   record and must not deadlock waiting for its own unreserved capture workspace.
4. Broker-backed production dispatcher: at least four partitions/two tables, hot
   partition and intermittent cold partition, monotonically ordered per-partition
   rows and legal offset gaps. Include two tables sharing one topic/partition with
   different durable checkpoints/transforms, and multiple connection configurations;
   each must replay independently. Finite startup consumer pool and one processing lane; no expanding
   retained queue; pause at own cap, release/drain/resume. Include broker-valid large
   and compressed records: document native peak outside managed credit rather than
   requiring strict native admission. Records fitting after drain succeed; a record
   truly exceeding the managed allowance fails without checkpoint advance.
5. Real partially converted application: actual local seal and current PK/bitmap
   APIs, existing query/cache/storage/sealing/background behavior, latency-injected
   persistence and held queries. Saturating another group's work below emergency
   does not add an ordinary fixed per-message delay. Managed cap remains enforced.
6. Upsert publication/recovery: overwrite mutable and immutable old rows; snapshot
   during publication and compaction race; inject failure before/after append, PK
   mutation, validity persistence, immutable publication and checkpoint. No partial
   visible winner or lost replayable offset. Restart local and supported Iceberg
   modes and check admitted rows and durable watermark/validity consistency. Hold an old immutable validity snapshot while a later
   update flips registry bits; the old snapshot must retain its captured bitmap.
7. Shutdown while awaiting admission, holding a pending native record and persisting
   frozen input; await actual completion. Reader pins remain charged after stop.
8. Configuration/diagnostics: writer default, replica Disabled, explicit minimum,
   invalid overrides, excessive configured registry counts and checked arithmetic;
   all unmanaged coverage visible. True emergency pause is independently exercised.

Implementation follows `.claude/build-test.md`: format, locked narrow check with
tests, clippy, focused behavioral tests, then required broader checks. Replace
existing `todo!` multi-partition fixture with executable automation. No production
deployment, native patch, new client, dynamic borrowing or sibling blocker.

## Readiness

This is the practical retained-input budget Jason requested. Native/decoder-
internal allocation proof is deliberately outside revised scope. Fresh independent
review must check the concrete mutable/snapshot ownership adapters, consumer
multiplicity, capture progress and publication/checkpoint corrections before
implementation. The implementation must audit exact managed allocation sizes and
run the fixtures; this document claims neither runtime enforcement nor a pass.
