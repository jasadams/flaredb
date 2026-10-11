# Read and query allocation prerequisite investigation

Date: 2026-10-11. Source baseline: fetched `origin/main`
`d91ba4b50afac65dd21767afcbf3c25e80db4963`, plus the existing reviewed design
package. Applicable instructions read: `AGENTS.md`, `CLAUDE.md`,
`.claude/build-test.md`, `docs/CODING_STANDARDS.md`, shared `CONTRACT.md`, and
FLA-161/162 designs. Current full Trakkt FLA-161 and FLA-162 records were read;
both remain Backlog without `agent-ready`. This report supplements their designs.
It is source evidence and implementable investigation scope, not runtime proof.

## Decision

Split the remaining gates into three prerequisite deliveries below. The cache
ownership/single-flight foundation and query admission/context foundation are
already concrete implementation work, dependency-blocked on FLA-156. They need
normal implementation tests, not another architecture investigation. Strict
preallocation coverage of decode, operators, parsing and protocol copies does
require executable adapter experiments. Do not mark either complete parent
agent-ready merely because its foundation can start.

Keep storage readers/cache identity and backing leases in storage access; keep
DataFusion operator resource contracts in local execution; let the query facade
admit/cancel local work without embedding future remote scheduling in either.
None of these findings adds a user-facing memory knob, dynamic borrowing, or an
emergency overshoot allowance.

## Exact pinned source findings

Registry sources inspected locally under the Cargo registry, matching Cargo.lock:
DataFusion 55.1.0, Arrow/Parquet/Flight 59.3.0, sqlparser 0.62.0. Links below refer
to the corresponding upstream tag. They are source references, not claims that
an upstream version newer than the lockfile is usable.

| Area | Source evidence | Consequence |
| --- | --- | --- |
| Existing decoded accounting | `src/cache_memory_pool.rs:129–224`: recursive array rebuild wraps `Buffer` in `Bytes::from_owner`, preserving backing and lease; `reserve_buffer` calls `try_grow` on an already-created buffer. `src/cached_parquet_source.rs:773` claims a produced batch. | Preserve the clone/slice lease mechanism, but move physical admission to the loader's allocation boundary. Post-decode claiming establishes lifetime accounting, not preallocation enforcement. Charge wrapper/alias-map metadata separately and bound it. |
| Arrow tracking | [arrow-buffer mutable.rs](https://github.com/apache/arrow-rs/blob/59.3.0/arrow-buffer/src/buffer/mutable.rs), `reserve:281`, `reallocate:375–398`, `claim:847`: capacity rounds to 64 bytes and at least doubles; reallocation occurs before reservation resize. [DF arrow.rs](https://github.com/apache/datafusion/blob/55.1.0/datafusion/execution/src/memory_pool/arrow.rs), `reserve:60–65`, invokes infallible `grow`. | Enabling Arrow pool tracking does not create fallible admission. A pregrant must cover full new capacity plus still-live old capacity and allocator alignment, or the allocation API must be adapted. The pool feature alone is insufficient. |
| Parquet page decode | [serialized_reader.rs](https://github.com/apache/arrow-rs/blob/59.3.0/parquet/src/file/serialized_reader.rs), `442–460`: page header uncompressed size drives `Vec::with_capacity`, followed by decompression. [ReaderProperties](https://github.com/apache/arrow-rs/blob/59.3.0/parquet/src/file/properties.rs), `1790–1884`, exposes LZ4 compatibility, bloom and statistics switches, no memory quota. | A one-row batch can still decode a huge page/dictionary. Batch size, compressed-byte size and writer page-size targets cannot be used as hard read bounds. Validate/lease page output before invoking decompression. Footer/Thrift and codec workspace also require independent bounds. |
| Cache retention outside LRUs | `src/parquet_segment.rs:109–125` retains footer/statistics in per-segment strong `OnceLock`s; index/footer loaders have independent ownership. | Replace payload references with common cache handles/weak lookup identities; don't let catalog/segment objects become history-sized strong payload roots. Identity and selected generation remain independent of current URL generation. |
| Join restore | [materializing_stream.rs](https://github.com/apache/datafusion/blob/55.1.0/datafusion/physical-plan/src/joins/sort_merge_join/materializing_stream.rs), `987–1000`: spill reader yields allocated batch, then `grow` accounts it; `1108` accounts join arrays. [nested_loop_join.rs](https://github.com/apache/datafusion/blob/55.1.0/datafusion/physical-plan/src/joins/nested_loop_join.rs), `1110/1754/1809`, has infallible growth. | Checking the pool after a batch arrives cannot prevent restoration overshoot. Admit restore/decode and simultaneous join-output capacity before polling that reader. Infallible grow must consume a proven pregrant. |
| Aggregates | [aggregate_stream.rs](https://github.com/apache/datafusion/blob/55.1.0/datafusion/physical-plan/src/aggregates/aggregate_stream.rs), `356–365/434`, updates accumulator state then attempts reservation. [grouped_hash_stream.rs](https://github.com/apache/datafusion/blob/55.1.0/datafusion/physical-plan/src/aggregates/grouped_hash_stream.rs), `983–991`, resizes reservation from existing state/group-index capacity. | `try_grow` appearing in an operator does not prove before-allocation admission. Need per-morsel maximum growth or a fallible state/builder adapter, including UDAFs. |
| Custom execution | `src/query_exec.rs:1137` implements `SegmentQueryExec`; `src/segment_query.rs:548–680/711–812` builds output/HLL vectors and group maps; `IcebergScanExec` is in `src/iceberg_startree/scan_segment.rs`. | Registry coverage must include custom indexed paths and HLL grouping, not only native DF operators. Denial must preserve explicit index failure, never silently change to scans. |
| SQL parser | [parser/mod.rs](https://github.com/apache/datafusion-sqlparser-rs/blob/v0.62.0/src/parser/mod.rs), `with_recursion_limit:413`, `try_with_sql:471–475`; [tokenizer.rs](https://github.com/apache/datafusion-sqlparser-rs/blob/v0.62.0/src/tokenizer.rs), `944–986`: full token Vec produced before parsing, including allocating token strings. | Use the existing recursion guard, but it doesn't cap token count/AST width. A bounded SQL byte input helps establish a finite envelope; post-token AST counting does not enforce allocation admission. Patch token/AST growth or derive an audited conservative bound, without an unproved bytes multiplier. |
| Context seam | DF `datafusion/execution/src/task.rs:119/160` exposes `session_config` and `with_session_config`; current app `src/parquet_metadata_cache.rs:2507` already uses `SessionConfig::with_extension`. | A typed `Arc<QueryResources>` SessionConfig extension is a concrete propagation seam. Verify spawned tasks and all constructed child contexts preserve it; require it at production provider entry. |
| Flight encoder | [encode.rs](https://github.com/apache/arrow-rs/blob/59.3.0/arrow-flight/src/encode.rs), `364–389`: optionally hydrates dictionaries, splits batch, encodes every slice and queues all dictionary/batch messages before returning. `split_batch_for_grpc_response:671` uses approximate batch bytes. | Message-size target is not a memory ceiling or one-message-in-flight guarantee. Whole-input-morsel grant must cover hydration, all queued messages, IPC scratch and transport copies, or use a bounded encoder adapter that processes one slice at a time. |

The inspected sites are decisive counterexamples to a pool-only solution. This is
not an exhaustive allocation inventory and does not qualify any current operator
or decoder for a hard cap.

## Prerequisite R1: bounded read/decode and backing-owner adapter

**Agent-ready investigation scope:** implement a minimal test adapter on pinned
Parquet plus current decoded-cache loading; do not rewrite every reader yet.
Deliver the following interface contract and source patch proposal:

- `ReadAllocationContext` holds a finite cache-fill or query-read grant, separate
  from the logical query pin grant. `reserve_growth(old_capacity, new_capacity)`
  checks arithmetic and obtains the overlap lease before allocation.
- `ReadLimits` validates finite footer bytes, schema/depth/field counts, row-group
  and column counts, page compressed/uncompressed bytes, dictionary bytes,
  projected batch rows and variable-width/nested child bytes. These are internal
  qualified limits derived from the admitted profile, not extra ordinary CLI knobs.
- Before a decoded page is requested, validate the selected immutable source
  identity and page header bounds, reserve compressed input + decompressed output
  + codec workspace + decoder/builder growth. Patch the pinned page/decode seam
  when a public reader callback cannot enforce it. A small object-store range
  size does not bound a `get_byte_ranges` coalesced response or retained page.
- Footer/Thrift lists and index/Roaring deserializers must cap counts before
  allocation. A bounded byte slice alone does not prove that corrupt count
  fields cannot request larger allocations. Reject malformed/oversized metadata
  before bulk reader construction; cap validation scratch too.
- Preserve all existing format types and index routes within the supported
  envelope. Oversized files/pages/cells return a typed resource error. This is a
  documented resource rejection, not silent type support removal. Foreign files
  with unknown layout require validation; trusted own-writer limits still need
  malformed-input defense.
- Filled retained backing belongs physically to cache; an uncached transient
  decode is query charged from its own read envelope. Only exclusive completed
  allocations transfer ownership atomically. Query pins do not add physical
  charges for cache-owned buffers. Reserve index/footer/vector metadata too.

**Experiments/acceptance:** one-row batch from a huge compressed page, huge
single dictionary value, nested child expansion, tiny compressed highly
expanding page, malformed footer/page/list counts, codec error and cancelled
blocking decode. Inject allocation events and deny the next growth: no tested
bulk allocation may precede its lease. Verify capacities including old+new,
not only length/RSS. Clone/slice nested and dictionary arrays, evict cache, drop
query wrapper: physical lease persists to final backing owner; logical pin
persists to final derived query reference. Concurrent same-key cold requests
perform one admitted fill; failed/cancelled fills release permits only when
workers actually stop. Selected immutable A remains reloadable after URL/current
B changes. Re-run decoded/cache/page-index and query-path tests with their IO,
identity and index-use assertions.

**Done artifact:** per-codec/type allocation matrix with exact patch locations,
version pins, formulas/finite limits, positive and rejection fixtures, commands
and actual outcomes. Measuring a high-water mark alone is not proof. Foundation
cache handles/single-flight/eviction are implementation-ready after FLA-156;
complete FLA-161 is gated on this decoder/deserializer evidence and adapter review.

## Prerequisite R2: parser and execution resource contracts

**Agent-ready investigation scope:** construct two local bounded contexts and a
closed operator registry, then exercise representative existing indexed, sort,
aggregate and join paths. This scope is larger than simply replacing MemoryPool.

Split R2 into three independently claimable slices; do not require one worker to
implement the complete production registry:

1. **Typed-context foundation:** two admitted contexts plus provider and spawned
   TaskContext propagation tests. Artifact: concrete facade/context/grant API and
   identity/missing-context tests. No parser/operator qualification claim.
2. **Parser/optimizer proof:** freeze finite fixtures of SQL byte boundary, deep
   parentheses, wide flat SELECT, repeated token strings, AST node boundary and
   optimizer-created expression/plan-node expansion. Artifact: fallible token/AST
   growth adapter or reviewed source-derived bound, growth-denial trace and
   minimal reproducer at any unadaptable boundary. Its grant constants are
   test inputs, not qualified production defaults. No full SQL support claim.
3. **Representative execution proof:** freeze the five operator cases listed in
   the Done artifact below. Artifact: exact allocation contracts and targeted
   patches/adapters with spill/restore/failure tests, or the selected boundary's
   minimal no-go reproducer. All remaining registry forms stay unqualified and
   rejected by this harness. No production-wide enablement claim.

Use `SessionConfig::with_extension(Arc<QueryResources>)`; validate exact extension
identity at provider scan, physical-plan execution and spawned TaskContext paths.
Construct the RuntimeEnv with the query-local `GrantedQueryPool`; distinguish
pregranted infallible/nonspillable work from fallible spillable consumer grants.
No runtime `grow` denial/panic substitutes for proof.

Start registry rows with scans, projections/filters/expressions, limits/coalesce,
repartition/channels, sort/top-K, scalar/grouped aggregates/UDAFs, hash/nested-loop/
sort-merge joins, SegmentQuery/HLL and IcebergScan. Each row records maximum
parallel streams, incoming/outgoing live batches, variable cell/child limits,
state/cardinality limits, allocation order, spill/restore buffers and supported
expression forms. Partition count and queue depth are hard admitted integers.
Statistics and SQL LIMIT are not cardinality guarantees for earlier operators.
Unknown plans fail before dispatch. This is explicitly constrained query support
under finite grants, not a fallback to uncapped execution.

For bounded input rows/cells, derive exact fixed-width and variable-width builder
capacity formulas. For state whose cardinality cannot be bounded cheaply,
implement fallible growth/partitioned spill hooks or reject before starting that
operator. Keep restores and spill codecs inside Q. Audit Arrow kernels and UDF
calls: limiting output rows doesn't bound a string-expansion expression. Keep
custom indexed operator output/grouping reservations within the same registry.

Parser subtask: cap input bytes before copying/decoding, configure
`Parser::with_recursion_limit`, then add fallible/count-limited token and AST
construction against 0.62.0, or supply a reviewed source-derived envelope over
all builders used. Node counting after parse is diagnostics only. Planning then
reserves catalog pages/plan entries before collecting, composed with FLA-164.
Use checked arithmetic for schema width, repeated expression cloning and
optimizer rule expansion; bound optimizer iterations/new-plan nodes as well as
the original AST.

**Experiments/acceptance:** concurrent contexts share Q but retain distinct grant
identities through async children; denied admission creates no physical plan;
all provider accesses without resources fail before decoding. Tiny grant sort/
aggregate must produce correct spill output or resource error, including full/
disabled spill disk. Exercise infallible join restore under insufficient grant,
wide nested projection, many grouping keys, HLL group map, large cross-join result,
repartition fanout and expansion UDF. Verify rejection precedes the tested growth.
Deep SQL and wide flat SELECT/token lists reject deterministically before their
next unadmitted allocation; cancellation does not detach live charged tasks.
Preserve existing index-path assertions including partial indexes and HLL/top-K.

**Done artifact:** freeze these representative prerequisite cases before execution:
indexed SegmentQuery aggregation and HLL grouping, external sort, grouped hash
aggregate, nested-loop join bitmap/output growth, and sort-merge spill restore.
Deliver their targeted pinned patches/adapters, allocation contracts and tests.
Other registry forms remain explicitly unqualified and are rejected by the
isolated harness; enumerate them rather than silently enabling them. Exhaustive
coverage and production-wide enablement of all reachable operator/expression
forms remain parent implementation work. Runtime estimates alone do not establish
readiness. Query facade, admission, typed context and logical-pin foundation can
be implemented after FLA-156; full FLA-162 remains gated on R1, R2 and R3.

## Prerequisite R3: bounded IPC and protocol-copy delivery

**Agent-ready investigation scope:** bounded HTTP serializer/body and a minimal
Flight encode/tonic send harness on the pinned transport versions. Preserve
existing complete JSON semantics and columnar Flight semantics.

HTTP consumes one admitted batch at a time into a fallible bounded writer, without
building an intermediate `serde_json::Value` tree. Reserve growth including
old+new, handle escaping and giant cells before formatting, retain output through
`Bytes::from_owner`; exact-limit success and one-byte-over error occur before 200.
Include stats/trailing JSON in the same ceiling. Delivery/idle deadlines retain
charges while Hyper or a caller still owns bytes. Bound error-body control space
inside Q. This serializer/body portion is design-ready implementation work.

Flight selects one admitted input morsel and explicit dictionary policy. Preserve
dictionaries where required or account bounded hydration; splitting alone
cannot constrain one giant cell. Adapt encoder polling to encode one bounded
slice/message group or pregrant the entire input-morsel queue. Audit
`IpcDataGenerator`, `IpcWriteContext` scratch, compression, dictionary tracker,
FlatBuffer builders and Prost/Tonic encode copies, including output Bytes whose
owner changes during encoding. Do not claim a single Arrow backing lease follows
an independent transport copy. Reserve that copy before codec invocation; use a
bounded codec adapter if public APIs cannot establish this. Compression must be
included or explicitly excluded from the qualified profile before dispatch.

**Experiments/acceptance:** dictionary-heavy/wide schemas, a giant variable cell,
nested arrays, zero-row and many-batch results; pause client after first message
and assert bounded encoder queue + transport buffers and upstream polling stops.
Disconnect during IPC/codec work, resume/idle expiry, output cloning after stream
drop and simultaneous HTTP/Flight requests must retain/release exact leases.
Instrument all harness allocation sites; sample RSS only as supplemental evidence.
Exercise metadata Flight responses and capped SQL tickets, not just do_get data.
Prove total/idle deadline includes delivery, and partial Flight failure is terminal
status rather than successful truncation. REPL formatter and bounded library
collection use the same granted batch/output ownership rules.

**Done artifact:** source-level workspace/copy ledger and executable lifetime/
backpressure fixtures. Flight/codec hard-cap qualification remains a genuine
adapter feasibility gate until these run; HTTP facade work need not wait for it.

## Investigation completion and legitimate stop outcomes

Each R1/R2/R3 package is a finite executable proof/adaptation ticket, not delivery
of the complete parent. It may finish with a reviewed **feasibility blocked**
result: exact pinned source boundary lacking preallocation control, a minimal
reproducer demonstrating allocation before denial, the attempted adapter and why
it cannot establish the required envelope, and concrete options with cost/scope
(a targeted vendor patch, restricted supported contract, or alternative reader/
encoder). Record which existing query/format fixture would be affected. Do not
mark the parent ready, silently remove support, accept overshoot, or turn an RSS
measurement into a cap proof. Parent coordination selects the follow-up scope;
a task is not indefinitely open-ended merely because upstream must change.

Conversely, a successful package requires executable evidence for its specified
representative boundary and a reviewed source-derived contract/patch. Full
operator/type coverage, all-entrypoint integration and FLA-166 concurrent runtime
acceptance remain parent delivery work. A small successful decoder/IPC example
does not qualify every codec or protocol path.

## Validation performed and remaining gates

Performed source inspection and current ticket reads; no product source changes,
Cargo build, allocator experiment, engine test or runtime measurement was run.
The report makes the next experiments independently actionable without claiming
their outcomes. Parent coordination must obtain independent review before
publishing new prerequisite readiness or changing parent labels.

Remaining hard-cap gates: malformed metadata/count admission; page/dictionary/
codec/nested-builder bounds; operator and expression preallocation coverage;
parser/optimizer allocation bounds; IPC scratch/dictionaries and transport-copy
ownership; propagation through all production contexts; final concurrent-load
qualification under FLA-166. Dependencies on FLA-156 grants, FLA-164 paged catalog
planning and the approved FLA-143 reader lifetime seam remain explicit.
