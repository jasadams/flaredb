# Pipeline allocation gate investigation

2026-10-11. Source audit, not a memory qualification result. Base
`d91ba4b50afac65dd21767afcbf3c25e80db4963`, design package `c97d5c4`.
Read AGENTS.md, CLAUDE.md, build/test guidance, coding standards, target
architecture, CONTRACT.md and FLA-116/158/159/163. Read current Trakkt records
for all four; their published handoffs retain allocation prerequisites.
No product changes, builds, measurements or tracker mutations were performed.

## Findings that settle specification questions

Dependency paths below are relative to the local Cargo registry source root;
versions are locked. Repository references are relative to this checkout.

| Evidence | Consequence and selected implementation seam |
| --- | --- |
| `object_store-0.13.2/src/upload.rs:141,167,184,215`: WriteMultipart chunks payloads but spawns tasks when full; concurrency is controlled by explicit caller waits | Use direct sequential `MultipartUpload::put_part` futures for the initial adapter. Chunking alone is not admission. |
| `object_store-0.13.2/src/client/retry.rs:345`: retries clone PutPayload into each request | Keep the payload lease through the final retry/backing owner. The clone is shared backing, not an additional full-part charge; HTTP/TLS copying still needs separate workspace. |
| `object_store-0.13.2/src/client/parts.rs:23,31,46`: parts accumulate in a Vec and completion collects another Vec | Reserve bounded part metadata and completion overlap before initiation; an 8MiB part does not bound total upload memory. |
| `object_store-0.13.2/src/aws/client.rs:674,720,815`: initiation, copy response and completion read body bytes before XML parse | Enforce bounded control/error bodies before these collectors; payload range sizes do not cover control responses. |
| `object_store-0.13.2/src/client/http/connection.rs:143,283`, AWS builder `with_http_connector` | A custom connector/service provides a response-body cap seam without upgrading object_store. Its upstream transport still requires allocation evidence. |
| `parquet-59.3.0/src/arrow/arrow_writer/mod.rs:584-669`: public PageStoreFactory spills completed pages; example indexes pages in an unbounded Vec and allocates a page on take | Implement charged fixed-record disk page directory and reserve take's page before reading. Do not copy the example verbatim. |
| Same writer `write:363-428`, `memory_size:310` | Byte row-group thresholds use estimates and can flush after write. Neither row limits nor post-write memory_size provide pre-growth admission. |
| `src/star_tree/format.rs:184,210,334`: per-chunk raw/compressed Vecs and a Vec holding all compressed metric chunks | Format-compatible bounded assembler can stage chunks and descriptors on disk; retaining all compressed chunks is unnecessary. |
| `src/cube_index/builder.rs:33,147,171`: concat, all-group HashMap and row-index Vecs | External projection sort/group aggregation must replace the builder core, not merely feed it smaller batches. |
| `src/range_bitmap.rs:387-427`: header, slice words, then buffered serialized null bitmap | Stream the identical RBM layout using staged null section length and fixed-copy buffer; preserve non-null position and original doc-ID mapping. |
| `rdkafka-sys-4.10.0+2.12.1/librdkafka/src/rdkafka_conf.c:1408-1460` | Queue cap can overshoot; partition fetch size grows automatically; fetch response target allows an oversized first batch. These settings are not hard allocation barriers. |
| Same native source `rdkafka_msgset_reader.c:352-368`, `rdgz.c:96-103`, `rdkafka_lz4.c:231,280`, `rdkafka_zstd.c:70,135` | Snappy advertised output, gzip counted output, LZ4 reallocations and Zstd output allocations happen before Rust recv. Post-recv record limits cannot protect this allocation. |
| `src/ingestion/deserialize.rs:38`, `src/ingestion/mutable_segment.rs:1353`, `src/object_storage.rs:234,282,407` | JSON DOM retention, whole capture and generic whole-object helpers remain concrete replacement sites. |

The approved rdkafka exception does not approve another FFI dependency. Native
Kafka patches stay inside that existing dependency. Repository code remains safe
Rust; adding Rust callbacks through unsafe FFI is not an assumed acceptable seam.

## Prerequisite P1: bounded object transport adapter

**Ready for a scoped implementation ticket**, dependency FLA-156 for leases.
Unblocks FLA-116's transport work; encoder integration remains FLA-159.

Implement `AdmittedObjectIo` around existing object identity/configuration.
Storage owns range/upload mechanics, caller owns its budget and backing leases;
coordination owns cancellation/retry policy. Use one 8MiB part at a time, no
prefetched next part while the current backing is retained. Download one 1MiB
conditional range at a time using immutable version/ETag identity; explicitly
reject short/overlong/wrong-range responses and changed identities.

Select these **supported-limit candidates for the spike**, not qualified defaults:
1,024 parts (8GiB object), 1KiB ETag, 4KiB upload ID, 8KiB object key, 64KiB
total response headers, 2MiB control/error body. Check object size/part count and
bounded input identifiers before starting; reserve part Vec growth/completion
overlap and XML parse workspace. CompleteMultipart may temporarily retain both
part structures and serialized XML; itemize both. Limits that HTTP has already
allocated before checking cannot be counted as pre-growth protection.

Wrap `HttpConnector`/`HttpService` to apply byte-counted bodies before dependency
`bytes()` calls, disable transparent response decompression unless its workspace
is admitted, and map bounded request metadata/headers. Audit the locked reqwest,
hyper, rustls header/frame/record pools used by the actual connector. If any
pre-growth path lacks a provable bound, patch that path or report it as outside
the hard-cap supported backend; do not silently claim the wrapper solves it.
Never change an 8MiB part merely to evade an existing segment identity contract.

Acceptance: a fake connector sends chunked bodies exceeding every selected
limit, absent Content-Length, giant headers, retries and wrong ETags; failures
occur before collector growth/publication. Sequential delayed multipart asserts
one payload backing and lease held through retry. Cancellation joins workers,
awaits bounded abort and releases only unused buffers; aborted upload is never
durable. Test completion at 1,024 parts and rejection at 1,025 without initiating
the upload. Byte-for-byte roundtrip tests use InMemory for correctness only:
InMemory intentionally retains object content and proves no S3 transport bound.
Deliver a capacity table per allocation site and focused transport tests. A
full-cap claim waits for production connector allocation hooks and qualification.

## Prerequisite P2: admitted Parquet writer and Arrow input frames

**Ready for a scoped adapter implementation/spike ticket** after FLA-156;
unblocks writer portion of FLA-159 and shared optional use in FLA-163. It does
not include durability-root integration or silently rewrite existing codecs.

Use `ArrowWriterOptions::with_page_store_factory` with disk-backed fixed-record
page directory, then File/charged fixed-buffer sink rather than ArrowWriter<Vec>.
Count page keys, byte offsets and object/footer sections with checked arithmetic.
Bound row groups and file row-group/column counts before accepting mandatory
input; `SerializedFileWriter` metadata remains resident until close unless a
separate audited metadata spill patch is supplied. An oversized segment requires
existing-contract compatible preacceptance sizing, not late rejection of accepted
rows that cannot drain.

Initial fixture envelope: primitive numeric/bool/timestamp and Utf8/Binary,
64 columns, scalar <=64KiB, frame <=1MiB and <=1,024 rows, page target 256KiB,
<=1,024 row groups/file. These are concrete test limits, not a claim the writer
currently honors them. Preserve current no-dictionary/sorted properties and
existing supported compression. Audit each codec's maximum output/workspace;
reserve it before write or return a codec-specific capability blocker. Do not
make a production default compression change without an explicit design update.

Patch/adapt `ArrowRowGroupWriter::write`, column encoder capacity growth and
dictionary/bloom allocation sites so pre-reserved bounded grants cover growth,
including old+new overlap. PageStore admission happens after encoding, therefore
cannot alone protect encoder allocation. Frame conversion must check exact
string/offset capacities before constructing Arrow builders; rows are an
additional limit, never the only bound. Native buffers retained across row-group
flush and cumulative footer structures stay charged until writer destruction.

Acceptance: 64 wide columns, exact-limit/one-byte-over scalar, alternating nulls,
all-unique strings and many tiny row groups; every capacity growth is preceded
by grant, close peak includes footer and source overlap. Oversized fixtures fail
before input acceptance or before foreign-file decode. Read resulting M1/M2/M3
files with existing readers unchanged, verify sort/statistics/bloom semantics,
and delay sink/cancel/fail close to prove cleanup and no durable partial object.
Run pinned codec cases separately and report unsupported cases explicitly.
Deliver actual observed allocation trace alongside mathematical capacity table;
RSS alone is not a proof. File/codec/schema limits become qualified only after
the spike and independent review, then amend parent specs coherently.

## Prerequisite P3: native Kafka pre-growth feasibility harness

**Ready as an investigation ticket now**, no FLA-156 dependency to establish
native feasibility. Implementation integration depends on FLA-156. This scope
has a pass/fail deliverable; it is not a ticket to make ingestion hard-bounded by
setting fetch knobs. It unblocks a concrete choice for FLA-158.

Build a pinned native-source test harness using the approved rdkafka dependency.
Prototype native per-consumer receive/decompression byte grants at the protocol
receive allocation and `rd_kafka_msgset_reader_decompress` dispatch, plus gzip
count-before-output allocation, Snappy output-length check, LZ4 every growth and
Zstd content-size/streaming-output allocations. Include retained backing of queued
records, response bytes, per-record queue nodes and native codec scratch. Native
fixed grants can be configured before polling without unsafe Rust callbacks;
return native errors instead of allocating after exhausted grant. Verify eventual
lease release when the final native message/buffer reference drops, not at recv.
The harness must identify exact codec-internal allocation sites before claiming
complete coverage. Patch inside approved native dependency, no new FFI crate.

Fixture grant: 8MiB response, 32MiB decoded batch, 1MiB individual record,
64MiB total retained native data, 4 broker connections, 16 assigned partitions.
Separate bounded control-plane/queue-node overhead and broker metadata limits;
do not call 64MiB a total native-process bound. Settings retain their documented
roles; explicitly configure receive.max rather than rely on automatic adjustment.
Reject compressed batch exceeding decoded cap even when wire batch fits. Broker
topic max.message.bytes cannot constrain decoded expansion and is insufficient.

Acceptance: mocked fragmented responses, oversized first batch, partition-fetch
growth, four simultaneous brokers and decompression bombs for every enabled
codec; each oversized/growth case is rejected before native output allocation.
Pause with requests already in flight and assert grants still cap retained data.
Consume/drop/hold borrowed and detached messages to verify ownership accounting.
Preserve heartbeat/rebalance/shutdown and accepted-offset replay semantics.
Return a safe wrapper/API patch design and source diff feasibility results. If
patching cannot safely cover all sites, return a concrete blocker and alternative
supported client/codec constraints for owner decision; do not substitute an
estimated multiplier, child-process isolation or post-recv validation. Switching
Kafka clients or dropping currently supported codecs needs explicit scope review.

## Prerequisite P4: bounded format assemblers and parser admission

Split into two independently actionable implementation tickets after FLA-156:

1. **Legacy index assembler parity spike** (FLA-159/163): produce staged
   dictionary/node/dimension/metric sections with fixed-copy assembly in the
   existing star-tree layout. Replace `compressed_chunks` retention in
   `star_tree/format.rs` with disk descriptors and bounded per-chunk codec grants.
   Stream RBM v2 header/slices/null section with staged length, original doc IDs
   and raw-value zero-bit semantics. Four-way merge frames and output descriptors
   have charged limits; no in-memory directory proportional to run/node count.
   Acceptance compares legacy reader structural fields and query results on
   duplicate/null/high-cardinality fixtures, range `[2,null,1000,1000000000,-1,0,null]`,
   index route assertions and corruption/cancel/disk-full tests. Pass proves the
   chosen layout supports streaming assembly, not that existing in-memory readers
   or builder algorithms are bounded. Full external builders remain parent work.
2. **JSON/transform admitted frame adapter** (FLA-158): replace retained JSON
   Maps in `deserialize_json_batch` with bounded streaming schema projection.
   Pre-admit source/output capacities; bound recursion, token/scalar length,
   nested item count, keys and output rows/bytes. For each supported transform,
   derive output byte growth before allocation or reject that transform's
   oversize input under existing malformed-row semantics. Candidate test limits:
   depth32, scalar64KiB, 64 columns, 1MiB frame and 1,024 rows. Acceptance includes
   escaped Unicode expansion, nested lists, duplicate-key last-value-wins parity,
   schema rejection only where existing semantics reject,
   large string-transform expansion and exact legacy result/error behavior.
   Mutable append/dictionary growth and hot snapshot expansion require their
   own admitted capacity hooks; parser success does not resolve native Kafka.

## Readiness decisions and verification limits

P1/P2/P4 are concrete adapter/spike prerequisites ready for independent review
and creation as agent-ready scoped tickets; P3 is a concrete agent-ready feasibility
investigation. FLA-116 can become ready for full delivery when P1 supplies exact
backend bounds; FLA-159 requires P2/P4 plus FLA-148/149/165 completion contracts;
FLA-158 needs P3/parser/mutable admission integration; FLA-163 reuses mandatory
builders and durable recovery adapters. FLA-163 lazy queue/status work can proceed
as its own bounded slice now, independent of the builder gates.

A reviewed capability blocker/NO-GO is valid completion of any scoped
investigation, not acceptance of its parent subsystem. Such a result must include
the exact allocation reproducer, attempted patch and API limitation, and concrete
follow-up options. The affected parent remains unready until its contract has an
approved achievable implementation; a bounded adapter acceptance must never be
claimed from a blocker-only investigation result.

The pending runtime tests are execution evidence for these specified slices,
not an excuse for another generic design task. Full parent readiness remains
withheld where feasible native/library hooks have not yet been established.
Each implementation runs through scripts/dev-build, focused tests and independent
written review. Preserve index path assertions, caller ownership, six fixed groups
and the mandatory finalization lane. No emergency-margin option, speculative MPP
runtime, physical retention GC, new storage layout or production rollout is added.
