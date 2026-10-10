# Independent budget and pipeline design review — 2026-10-11

Reviewer: delegated `read_design` agent; author of FLA-157/161/162, which are
excluded from this review. Baseline fetched default branch
`d91ba4b50afac65dd21767afcbf3c25e80db4963`. Scope: `CONTRACT.md`, FLA-156,
FLA-166, FLA-152, FLA-116, FLA-158, FLA-159 and FLA-163 under
`docs/plans/memory-limits-mvp`. Applicable `AGENTS.md`, `CLAUDE.md`, build/test
instructions, coding standards and Iceberg target architecture read. Source-only
documentation review; no build, runtime test, CI, benchmark or deployment claimed.
No cryptographic review signing is required.

## Findings

1. **Blocking: FLA-163 range construction changes the existing representation.**
   The proposed ordinal dictionary/external value sorting does not match the
   fetched raw-value range format. `src/ingestion/flush.rs:804-851` builds raw
   `Int64::cast_unsigned()` values in physical row order. `RangeBitmapBuilder`
   stores zero-bit slices in compact non-null position space and null-row state;
   `src/range_bitmap.rs:373-425` serializes RBM v2 with no ordinal dictionary.
   Queries compare raw thresholds. Merely producing correct ordinals would break
   legacy readers/thresholds and does not satisfy the unchanged format contract.
   Repair: disk-stage the existing raw bit slices and null/remap semantics in
   original order, stream the existing v2 representation, and preserve v1 read
   compatibility. Add sparse raw values (2, 1000, 1e9), null and signed fixtures,
   legacy-reader comparisons and explicit range query-path evidence.

2. **Nonblocking dependency correction: FLA-158 assigns lease primitives to
   FLA-157.** Common backing/reservation interfaces are FLA-156; FLA-157 supplies
   telemetry. Correct the two implementation references to prevent duplicated
   owners or inaccurate dependency ordering.

3. **Clarification: FLA-159/163 shared builder order.** FLA-159 refers to the
   FLA-163 builder specification while FLA-163 explicitly assigns mandatory
   builder implementation to FLA-159 first. This is coherent as specification
   reuse, not a runtime dependency cycle. Keep that distinction explicit in
   implementation tickets and ledger relationships.

## Findings-free scope and evidence

FLA-156 defines fixed independent admission, preallocation capacity including
old+new, producer-retained shared leases and exclusive atomic transfer snapshots.
Its all-or-none cross-group job transaction and protected storage commit lane
resolve the ordinary-storage-full seal deadlock at interface level. Cgroup
hierarchy/minimum and emergency observations are independent of reservation sums.
Explicit profiles precede numerical default qualification; no forced overcommit.

FLA-166 caps plus headroom total exactly 6144MiB. It freezes normal and deliberate
resource-error workloads separately, preserves historical failed/incomplete runs,
and requires both per-owner preallocation evidence and terminal kernel cgroup
observations. Throughput, latency, recovery and drain criteria have numerical
thresholds, provenance and contention invalidation. Qualifying a finite profile
rather than deriving replica defaults from freed writer groups avoids borrowing.

FLA-152 faithfully preserves standalone exact-head executable CI integration and
its existing agent-ready status. Fetched main has no PR executable workflow;
`git show 396cfad:.github/workflows/pr-validation.yml` confirms exact-head checkout,
read-only token, format/check/strict-production-clippy/tests in the preserved
lineage. The design requires recovery of supporting toolchain and runner fixes,
current-head success/failure evidence, and reconciliation with active FLA-143.
No CI delivery is inferred from old PR #113 green checks.

FLA-116 source matches its whole-read/whole-encoded-Vec audit. One admitted 8MiB
multipart part and one 1MiB range, stable object identity, retry-copy accounting,
joined blocking producers and supervised abort are coherent. Its locked backend
allocation proof remains explicit prerequisite evidence; neither object_store
API availability nor sampled gauges is presented as a hard bound. No published
object deletion or object-layout change is introduced.

FLA-158 source matches the 100ms receive branch, post-receive duration checks,
per-message sleep and builder snapshot estimates. Native buffers are explicitly
ingestion charged and admitted at consumer creation; encoded, protocol, record
and decompressed limits are separate. The documented native compression/queue
barrier is a genuine API feasibility gap, not hidden in Rust post-recv checks.
The source arbiter, idle timer, retained mutable query pins and shutdown durability
contracts preserve forward progress and distinguish permanent oversize from
saturation.

FLA-159 preadmitted single seal worker and bounded four-way sort preserve the
storage/execution/coordination boundary. Input remains ingestion-owned, expansion
sealing-owned, mandatory finalization uses protected storage credit and original
input is not refunded at logical handoff. Writer/builder/native decoder bounds,
root reconciliation, doc-position ledger and index assertions are explicit.
It does not treat a local temp file as a cure for an unbounded codec.

FLA-163 distinguishes mandatory recovery/readiness from optional build queue,
uses lazy charged descriptors, bounds merge frames/disk state and preserves
prior valid artifacts on cancellation. Source `indexer.rs:125,182,412` confirms
unbounded submission, failed-work completed counter and collected remote input
that motivate the change. Cache adoption is a destination-admitted exclusive
transfer only, compatible with producer ownership. Format assembly and native
preallocation evidence gates are clearly separate from initial queue work.

## Verdict at first review

**Changes requested for FLA-163** because the range algorithm violates existing
format/query semantics. **Approve design scope for CONTRACT/FLA-156/166/152 and
FLA-116/158/159**, subject to the identified dependency correction and their
explicit implementation/adaptation prerequisites. Approval is of design, not
implemented resource enforcement, runtime qualification or tracker readiness
for unresolved native/codec API adaptations. FLA-163 otherwise has adequate
scope/ownership/failure/test coverage, but requires fresh review of the material
range repair before approval. No historical acceptance criterion was relaxed.

## Fresh review after repairs and user steering

Re-read the material FLA-163 range repair against
`RangeBitmapBuilder::add/build`, `RangeBitmap::serialize/deserialize` and
`flush.rs::build_range_indexes_from_batches`. The revised algorithm preserves
raw cast_unsigned maximum, zero-bit slices, original compact non-null order and
existing header/slices/null bytes. It explicitly keeps row-map staging internal
and reconstructs the runtime map through the existing null complement. The new
sparse/null/signed fixture and byte/legacy-reader/path comparisons address the
blocking finding. **Finding 1 resolved; approve repaired FLA-163 design scope.**

FLA-158 now attributes backing primitives to FLA-156 and ownership diagnostics
to FLA-157. **Finding 2 resolved.** FLA-163 retains explicit FLA-159-first
implementation order, so finding 3 remains a handoff clarification, not a blocker.

Fresh FLA-156/166 review includes the user's removal of the emergency-margin
knob. Emergency now compares observed free envelope space to the deterministic
next bounded mandatory-drain allocation increment, excluding already-live
backing and full reserved job grants. Idle selection, temporary old+new overlap,
new max/OOM event deltas, and two-sample drain-plus-ingress recovery are explicit.
Headroom is sizing, not routine RSS throttling, and no group allowance increases.
FLA-166 records the derived quantum in frozen provenance. **Approve material
emergency-rule revision.** This observational safety signal does not claim a
universal allocator/RSS cap.

Final verdict: **Approve reviewed design scopes**, with no unresolved substantive
review finding. Existing native/codec/writer/root-finalization implementation
prerequisites remain in force; this verdict neither closes those evidence gaps
nor qualifies runtime enforcement. Foundation infrastructure and CI delivery can
proceed independently as specified. Component resource qualification requires the
source/API adaptation evidence and tests already named in each specification.

Final reviewed content hashes (SHA256):

- `docs/plans/memory-limits-mvp/CONTRACT.md`: `3006492b080e57b993b9e43468764c690cc5cd937adaccb2500200c0455183ca`
- `docs/plans/memory-limits-mvp/FLA-156.md`: `804da9c946726c7419e902afcc73f042ce3dd2bd40d040e25a00fc2b0fa168a7`
- `docs/plans/memory-limits-mvp/FLA-166.md`: `b157af4893e6b85005dbb340e77105342efe157d2bbfc335ff7ff353de0cd681`
- `docs/plans/memory-limits-mvp/FLA-152.md`: `e477479505bb756fc3938418bd11de223d474ffa72143e6be77182c0dd4540e3`
- `docs/plans/memory-limits-mvp/FLA-116.md`: `0b7969b5d89819bfba0f809bdad170945a91c88c41ffac53753805d7f80ac073`
- `docs/plans/memory-limits-mvp/FLA-158.md`: `78c732a23f616568f4b7fc0bbb0f71dbc759f88404a5ad1b718c3a2f8789dfec`
- `docs/plans/memory-limits-mvp/FLA-159.md`: `cb4b36642800d663fa2049a33a17c3755bb4b24f2202141ab8676ae0a15d8e36`
- `docs/plans/memory-limits-mvp/FLA-163.md`: `15a82629b7f4a834c9f9976599505b6bc5a302dddcf6f6a17bae66b48804c29b`

Additional fresh integration review: FLA-158/159 now consume FLA-164's
preacceptance metadata commit-growth ticket in all-or-none row admission and
retain it through mandatory seal finalization. Re-read against FLA-164
preacceptance section: the change closes late metadata-cap refusal after hot
rows are accepted and does not borrow another group. Immutable hot chunk IDs/
row ranges plus validity-overlay roots replace a live MutableSegment snapshot;
pre-admitted move/COW outside the publication lock and query-owned conversions
match FLA-165. Writer-hot suppression remains separate from committed cold
tombstones, so a merely accepted replacement is not exported to replicas.
FLA-159 owns mandatory builder implementation while FLA-163 supplies its shared
spec and later background integration. Approve these material cross-ticket
repairs; no new review blocker.

Coordinator provenance reconciliation: after these reviews, temporary local ledger
paths were replaced with canonical Trakkt ticket links, and the three read-document
headers now point to final README readiness instead of saying review is pending.
These are nonmaterial reference/status corrections; algorithms and reviewed
acceptance remain unchanged. Earlier content hashes identify reviewed pre-normalization
artifacts; they are evidence, not review signatures or approval gates.
