# Storage gates: executable handoffs

Investigation date: 2026-10-11. Repository base `d91ba4b50afac65dd21767afcbf3c25e80db4963`,
existing design package cherry-picked as `c97d5c4`. Read `AGENTS.md`, `CLAUDE.md`,
`.claude/build-test.md`, `docs/CODING_STANDARDS.md`, the Pinot-on-Iceberg target
architecture, [CONTRACT](../CONTRACT.md), and FLA-149/148/160/164 specifications.
Read current full Trakkt records for those four tickets, including their historical
implementation/review records. This investigation does not claim those preserved
implementation trees or change tracker status. Source audit only: no executable
spike, compilation, runtime measurement, durability test or qualification pass.

The source decisions below are settled: a redb `StorageBackend` wrapper cannot
supply the missing internal reservation boundary; unmodified Iceberg readers do
not stream their upstream materialization; Avro's global allocation switch cannot
supply per-operation admission. The work now has specific patch and test targets.
Complete delivery tickets remain gated by executable evidence; the narrow
prerequisite tasks below can be handed to agents immediately after review.

## Reproducible dependency evidence

* Proposed backend is **redb 3.1.0**, not the unrelated installed 4.2.0 crate.
  It is not a dependency in the fetched main lockfile. Download the official
  [crate archive](https://static.crates.io/crates/redb/redb-3.1.0.crate) and extract
  without changing the repository dependencies. SHA-256:
  `ae323eb086579a3769daa2c753bb96deb95993c534711e0dbe881b5192906a06`.
  Reviewed local tree: `/tmp/flaredb-storage-gate/redb-3.1.0`.
  `Cargo.toml:13–16` specifies edition 2024 and Rust 1.89; optional logging is
  not needed. The [public Builder API](https://docs.rs/redb/3.1.0/redb/struct.Builder.html)
  exposes cache sizing, repair callback and backend selection, but no allocation
  hook. No new dependency or FFI exception is authorized by this report.
* Iceberg core/integration is the repository's vendored 0.10.1, upstream
  `665c64e48e8d33797ecb1a421f327edd9b024879`, plus documented `PATCHES.md` changes.
  REST is separately pinned to that upstream Git revision in `Cargo.toml:62`;
  **REST is not in the current vendor subtree**. Reviewed REST source is
  `/home/jason/.cargo/git/checkouts/iceberg-rust-1cfaaa0dd97c960f/665c64e/crates/catalog/rest/src`.
  A REST patch therefore requires vendoring/patching that separately resolved
  crate as well, with source inventory and locked dependency checks.
* Apache Avro **0.21.0** is locked with checksum
  `36fa98bc79671c7981272d91a8753a928ff6a1cd8e4f20a44c45bd5d313840bf`.
  Reviewed registry source prefix is
  `/home/jason/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/apache-avro-0.21.0/src`.

Reproduction commands (source inspection only):

```sh
curl -L --fail https://static.crates.io/crates/redb/redb-3.1.0.crate -o redb-3.1.0.crate
sha256sum redb-3.1.0.crate
tar -xf redb-3.1.0.crate
```

## Allocation findings and chosen patch boundaries

| Path | Audited behavior | Required boundary |
| --- | --- | --- |
| redb `cached_file.rs:320–365` | `read_direct` allocates `Vec(len)`; conversion to `Arc<[u8]>` precedes cache insertion/eviction; concurrent duplicate reads allocate separately | Reserve both conversion peak and backing before read; lifetime lease follows backing after eviction; single-flight or separately admitted duplicate reads |
| redb `cached_file.rs:419–479` | write buffering has an eviction threshold, then creates/copies pages; cache counters describe membership rather than final pinned allocation lifetime | Reserve writable backing before growth; preserve lease across read/write ownership changes and failed writes |
| redb `page_manager.rs:117`, `region.rs:102–161` | resident page-refcount HashMap and every region's BuddyAllocator; region count follows disk layout | Charged bounded pin table; bound/charge region state before open/resize or page it |
| redb `buddy_allocator.rs:31–54`, `bitmap.rs:195–208` | each region has per-order BtreeBitmap trees backed by Vec-u64 arrays | Derive capacity from page/region geometry; cannot put historical allocator state in headroom |
| redb `bitmap.rs:71–91,211–241`, `page_manager.rs:423–488` | serialization/hash creates temporary byte Vecs, including simultaneous per-level vectors and serialized result | Stream/hash into pre-admitted scratch; include remaining old/new copies in the peak |
| redb `transactions.rs:565–567,774–775,1392–1468` | open-table bookkeeping, freed/allocated pages and savepoint state use dynamic collections | Fixed maxima and pre-growth charged storage; prohibit persistent/query-lifetime savepoints in adapter |
| redb `db.rs:767–821`, `page_manager.rs:386–388` | repair checksum scans precede some callbacks; begin_repair constructs allocator state again | Pre-admit open/repair before first checksum read and duplicate allocator construction; callback alone is insufficient |
| REST `response.rs:58–71` | response.bytes().await then to_vec(): whole response plus copy; response is Clone | Patch receive path itself, including error/auth responses and clones; post-return body check is too late |
| Iceberg `table_metadata.rs:474–511,927–935` | whole-file read, gzip input copy/output, serde object creation; serialization clones metadata into representation | Leased input/codec/parser/serialization stages; retained old metadata and commit clones explicitly overlap |
| Iceberg `manifest_list/reader.rs:57–82`, `manifest_list/mod.rs:61–75` | whole list bytes then collect all Avro Values before typed list | Streaming admitted record cursor and bounded block decoder; no full Value array |
| Iceberg `manifest/reader.rs:43–72`, `manifest/mod.rs:50–92` | whole manifest bytes, then all typed entries; row lineage assignment currently takes a slice | Incremental cursor preserving inheritance and running first-row-id state |
| Avro `reader.rs:131,141–164`, `codec.rs:140–165`, `decode.rs:171–229` | encoded block safe_len; codec output is newly allocated; Snappy trusts advertised decoded size for Vec; arrays/maps reserve by element count | Per-operation encoded/decoded block and element bounds, checked arithmetic, reserve-before-growth; audit codec workspace |
| Avro `util.rs:148–160` | max_allocation_bytes is process-global OnceLock; applies selected individual length checks | Do not use it as a group budget or aggregate decode proof |
| Iceberg `transaction/mod.rs:103–108,217–225`, `transaction/append.rs:84,150` | metadata clone/update builder; retries refresh table; append collects manifests | Admitted old+new metadata and bounded retry lifetime; stream manifest-list construction |

`redb::StorageBackend` (`db.rs:32–61`) only reads into already allocated slices,
changes file length, writes and syncs. It cannot prevent the cache/allocator/map
allocations above. A file-size guard is useful but not a complete allocation hook.
Do not adopt unmodified redb and promise that a wrapper or cache setting fixes it.

One allocator payload formula can already be derived. For an order with maximum
page capacity `p`, the BtreeBitmap builds levels by repeated `ceil(p/64)` until
`p <= 64`; its u64 payload is `8 * sum(ceil(p_level/64))`. BuddyAllocator sums
that across orders with capacities repeatedly halved. Add exact container/header
capacities, RegionTracker levels, serialization scratch and replacement overlap.
This is a formula for **these arrays**, not a complete backend-memory formula.
The existing `push`/`extend` capacities and HashMap internals cannot be inferred
from serialized length; the patch must use pre-sized charged representations or
a reviewed upper bound for the frozen implementation and supported target.

## Immediately actionable prerequisite tasks

### S1 — bounded redb page/pin/transaction patch and rejection harness

Inputs: archive/checksum above, FLA-156 lease interface, proposed storage-owned
PrimaryKeyStore tables, fixed key/value/mutation/page-operation maxima. Deliver a
scoped vendored 3.1.0 fork and patch manifest, isolated integration fixture, and
allocation ledger covering **all harness-reachable open/read/write/commit/abort paths**.
No product integration or PK semantics change in this slice. Freeze an isolated
harness: one writer, at most four simultaneous short read transactions, the five
FLA-149 table namespaces, keys <=256 bytes, values <=128 bytes and <=32 row
mutations/transaction. Use test-only fork geometry forcing a boundary after two
regions so R/R+1 tests stay small; record geometry and all grant formulas. These
are proof-fixture maxima, not production defaults. The ledger covers paths
reachable in that harness; complete application entrypoint/record coverage remains
FLA-149 integration work.

Add an optional upstream-local `MemoryAdmission` interface returning an owned
lease or typed resource refusal. Introduce leased page backing rather than a
side table whose lease ends at cache eviction. Convert read Vec-to-Arc overlap
explicitly or remove the copy using a reviewed safe-Rust backing representation.
Use preallocated bounded slot tables for cache/pin metadata and transaction
freed/allocated page lists; reject a transaction exceeding its admitted operation
capacity before the relevant mutation. Error propagation must reach redb's Result
paths rather than panic in Drop or silently lose dirty pages. The completion/rollback workspace is pregranted before the first mutation and
retained through commit, explicit abort and Drop cleanup. In pinned
`transactions.rs:1376–1392` and `1517–1520`, completed is set before commit/abort
work; commit then flushes tables and collects page lists. Those paths must consume
the existing completion grant, never introduce a fresh resource-denial point after
completed is set. Unexpected late IO errors have explicit authority/reopen
reconciliation; do not assume Drop automatically rolls them back. A patch that
changes this state machine requires separate recovery review. No wait while a
backend lock or mandatory-flush prerequisite is held. Cache eviction is optional
acceleration removal; pinned pages stay physically charged.

Initially calculate and pre-admit allocator-region state at open and growth for
a **derived supported file ceiling** inside the storage allowance. The ceiling
must be computed from audited layout and lane capacity, not a new operator knob,
key-count eviction rule or guessed multiplier. A region-growth ticket is part of
mutation preflight; preserve enough capacity for every already accepted mutation
and its mandatory seal. Reject further admission before that ceiling is exceeded.
This is a supported-size restriction pending S2, not unlimited history support.

Acceptance: cache-zero pinned read, racing cache misses, read/write overlap,
read-buffer allocation denial, dirty flush IO failure, max transaction/limit+1,
abort and open under denial, all have traceable reserve-before-allocation events;
no exposed state changes on preflight denial; final pin releases final lease.
Assert owned requested capacities <= grant, report allocator/RSS separately.
For the fixed-ceiling fixture, freeze page/region geometry and admitted region
count R from the audited grant formula: open at R succeeds, open at R+1 refuses
before allocator construction; mutation requiring R+1 is rejected before any
state change, and the last admitted R mutation still commits with ordinary pins
full. Exercise allocator-checkpoint-invalid repair at R under the same grant.
Inject denial at every commit/abort allocation request: post-mutation work must
use its completion pregrant, while IO faults reconcile after reopen.
Clean/crash reopen validates full-key fixture data. Run queued narrow compilation,
Clippy and focused fork tests, with independent review of failure paths. S1
covers all reachable paths only inside this frozen supported-size ceiling; S2
separately proves the growing-region ledger. Full
backend acceptance requires every reachable allocation accounted, including S2;
passing page tests alone does not unlock FLA-149.

### S2 — allocator persistence and bounded repair feasibility spike

Inputs: S1 patch, allocator geometry, region-state persistence methods in
`page_manager.rs:423–550`, growing on-disk fixture. Expected result is an executable
chosen implementation or a reviewed no-go with the exact obstruction; not another
request to “audit redb”. Prototype one allocator-region load/update/evict/reload path with two resident
region slots and a third durable region, plus its crash/recovery fixture. Choose
a concrete durable summary/root strategy and document its invariants. General
production paging rollout remains parent work; a prototype passes only its frozen
allocation and recovery boundary. Build a bounded-region working set whose durable allocator
pages/summary tree load on demand. Persist updates atomically with the existing
transaction protocol; avoid allocating free-space bookkeeping using the free-space
allocator recursively without a pre-reserved path. Stream allocator hashes and
serialization, bound repair traversal stacks, and page or pre-bound refcount and
transaction tracker state. Repair must run with the same storage budget as normal
open, without retaining every historical region or allocated-page set.

Test increasing region counts with fixed live cache/repair scratch, forced region
misses, allocation/free across region boundary, kill at allocator-root/write/sync
boundaries, corrupt allocator checkpoint, and repeated replay. Compare exact live
records with clean baseline. Trace every temporary allocator replacement peak.
If paging cannot preserve redb's recovery invariant within this slice, document
why and retain the explicit supported-size ceiling; backend replacement is a
separate reviewed decision, never an agent's quiet substitution. This is the real
feasibility uncertainty. Do not relabel full growing-history FLA-149 ready until
that disposition is accepted and its fixed-cap acceptance remains meaningful.

### S3 — fixed validity codec and publication seam

Inputs: FLA-160 raw 8,192-byte payload/chunk identity specification, FLA-148 dirty
generation protocol and FLA-165 hot/cold publication contract. Implement the codec,
checked bounded legacy container reader, and storage-owned `ValidityAccess` /
`DirtyValidityCursor` seam against a tiny deterministic on-disk test adapter.
Do not couple DataFusion execution to redb, remote dispatch or transaction locks.
No production backend integration or full-ticket claim in this slice.

Acceptance: exact-size/size+1/truncated headers and payloads, identity/checksum
failure, constant tags, final partial chunk, alternating bits and physical doc
window boundaries; root A remains readable after B and eviction; stage failure
retains dirty generation; acknowledgement cannot clear newer generation; newer
unsealed hot winner cannot suppress sole committed replica row. Reuse FLA-165
barriers. Raw/index/partial-index consumers assert their intended execution paths.
This slice is specification-ready now; FLA-148/160 remain dependency-blocked for
production bounded backend/metadata integration after it lands.

### S4 — bounded REST/metadata materialization fixture and vendor patch

Inputs: pinned REST Git source, vendored core, FLA-156 leases. Patch REST receiving
and core metadata reading to expose a storage-owned admitted operation context.
Freeze the first fixture to one v2 table with scalar schema, one partition spec,
two snapshots and one reference, gzip and plain metadata, plus one auth/error
response. Exercise exact/oversized strings, nesting and record counts using those
fixtures. Deliver the receiving/materialization patch and source-derived ledger
for those boundaries; the complete supported-field matrix/production integration
remains FLA-164 work. All success/error/auth bodies must enter an admitted chunk collector/spool;
disable or explicitly account transparent content decoding and transport buffer
overshoot. Bound headers and codec workspace too. Replace to_vec/Clone copies
with lease-sharing immutable backing where semantically valid. Derive JSON token,
string, depth, schema/spec/snapshot/ref/key/map maxima from a reviewed internal
supported-operation profile; no extra public knob.

Choose a bounded tokenizer plus owned charged container representation, or a
source-proven pregrant for the exact supported upstream object model. An ordinary
serde visitor observing a String **after** deserializer allocation is insufficient.
Do not promise that encoded JSON length times a factor covers allocation. Include
TableMetadata serde serialization's clone/conversion and output workspace in the
same patch or explicitly refuse that path before use.

Acceptance: chunked size+1/misleading Content-Length, large/deep strings, many tiny
entries, gzip expansion, cancellation, auth/error responses, retained old metadata
plus serialization/new object, and injected allocation denial before each growth.
Exact supported field/schema/spec/snapshot/encryption semantics roundtrip; oversized
input leaves authority unchanged and returns typed resource failure. Transport and
codec source bounds are audited prerequisites to a claimed end-to-end limit.
This fixture/patch task is actionable now; numeric maxima and full metadata bound
are outputs requiring review, not claims established by this source report.

### S5 — streaming Avro manifests and admitted append/OCC

Inputs: S4 operation context, locked Avro 0.21.0, selected Iceberg snapshot and
fixtures containing delete/spec/partition/row-lineage information. Freeze the executable prototype to null/Snappy v2 manifest-list and manifest
blocks with data/delete entries, multiple partition specs and multiple blocks;
add one v3 first-row-id inheritance fixture and one explicit unsupported-codec
rejection. Preserve v1/v3 semantics in patch design; complete codec/version rollout
remains FLA-164 work. Use one append and one conflicting/retried append operation
for the OCC harness, rather than implementing every transaction action. Patch a
per-operation bounded Avro reader (codec output and nested Value collection hooks)
and add core manifest-list/manifest cursors. Limit encoded and decoded blocks
separately before allocation, validate negative/overflowing counts, account
record map/vector capacities and preserve first-row-id inheritance incrementally.
Replace whole-list append preparation with bounded cursor/writer workspace; no
catalog fork or replacement commit protocol.

Acceptance: many tiny records beyond one block, oversized/decompression-bomb
block, huge array/map count with tiny encoding, unsupported codec refusal before
output allocation, v1/v2/v3 inherited metadata and row lineage, selected snapshot
with delete manifests, retry conflict and success-with-lost-response. Retry releases
superseded state before another admitted attempt; operation identity prevents
repeated append. Test admitted final generation at metadata ceiling while ordinary
storage is pinned, then reject next generation **before** hot/PK/dirty mutation.
Include concurrently outstanding partition growth tickets. Every accepted
generation must still drain when remote IO recovers. No metadata expiration or
physical object GC is used to pass the bound.

## Readiness disposition and order

| Ticket | Work possible now | Remaining full-delivery gate |
| --- | --- | --- |
| FLA-149 | Exact key/order codec and decision fixtures; S1 explicit patch task | Complete backend ledger/denial proof, S2 allocator/repair disposition, FLA-165 publication integration |
| FLA-148 | S3 dirty/publication seam and deterministic race fixtures | Production S1/S2 authority and S4/S5 commit/workspace maxima; finalization lane sizing |
| FLA-160 | S3 fixed codec/window/migration reader | Production page index, root cache and bounded consumers; S1/S2 plus metadata integration |
| FLA-164 | Cursor interface and native migration bridge fixtures | S1/S2 native bound and S4/S5 Iceberg receive/parse/clone/append bounds |

Run S1 and S3 independently; run S4 independently of backend integration. S2 uses
S1's accounting; S5 uses S4's operation context. Then update the four parent specs
with reviewed concrete maxima/API patches, derive the mandatory lane once, and
promote the complete delivery ticket only when its remaining design choices are
settled. Runtime qualification stays in FLA-166 after integration; a prerequisite
implementation passing its tests is not whole-worker qualification.

All authority/provider/parser behavior remains in **storage access**. Local
execution consumes bounded windows; coordination selects roots and schedules
work without owning redb internals. A future MPP worker can use these same
interfaces without changing durable placement or local operator algorithms.
