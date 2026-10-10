# Independent read, diagnostics and budget design review — 2026-10-11

Reviewer: storage-design delegate, reviewing other authors' FLA-157/161/162 and
coordinator FLA-156/166. Baseline fetched default branch
`d91ba4b50afac65dd21767afcbf3c25e80db4963`. Read applicable instruction files in
CONTRACT and current ticket ledger descriptions; cross-checked fetched
`Cargo.toml`/`Cargo.lock`, cache/bitmap/provider interfaces and ingestion publication
ordering. No product edits, builds, runtime verification, commits, signatures or
tracker changes are part of this review.

## Findings, repair and fresh verification

1. **P1 — cache fill revalidation could invalidate a selected immutable view.**
   Original FLA-161 step 6 rejected late-generation work without distinguishing
   current-retention policy from selected-view validity. A query admitted at A
   must still reload A after B becomes current and A's decoded entry evicts.
   Author repaired step 6 to validate exact selected immutable bytes and lifetime,
   allow a charged A handle even when latest-retention policy declines A residency,
   never substitute B, and keep A fills out of B keys. Fresh review of the changed
   algorithm and new A/B cold-fill/evict/reread fixture confirms the repair.
   **Resolved in specification.**

2. **P2 — dirty byte diagnostics obscured local staging versus committed root.**
   Local persistence can make a dirty payload reloadable without acknowledging
   shared/root publication. Author added separate logical pending-publication
   bytes/counts, closed WriterHot/CommittedRoot namespaces, explicit overlap with
   physical ownership and a local-stage-success/shared-root-failure fixture.
   Fresh review of FLA-157 metric definitions, durability paragraph and test 5
   confirms local-stage success never advances acknowledgement/progress.
   **Resolved in specification.**

3. **P2 — Flight dependency source label disagreed with pinned version.**
   FLA-162 label said 58.3 while the linked encoder was 59.3. Cargo.lock confirms
   Arrow Flight/Parquet 59.3.0. Fresh review confirms the source label now matches.
   **Resolved.**

## Cross-contract assessment

FLA-156's reservation-before-growth, old+new capacity, common-epoch transfer,
producer ownership and six independent caps are consistent with read lifetimes.
Storage finalization subcapacity and all-or-none mandatory-job admission prevent
ordinary read/cache pins borrowing drain credits. Cgroup effective-cap resolution
includes accessible ancestors; physical RSS/cgroup observations are not added to
managed bytes. Headroom is explicit and not a hidden pool. Configuration lacks
unproven automatic ratios, and staged legacy pressure remains until cutover.
No blocking contradiction found in this infrastructure specification.

FLA-157 preserves physical versus logical distinction: resident/active cache sets
overlap, evicted-active backings keep charges, diagnostics carry coverage flags,
owner detail is not falsely called an atomic composite snapshot, and labels are
closed enums. Full-seal timers begin before capture and include publication and
checkpoint obligations; failure after Parquet write cannot be classified success.
Its instrumentation algorithm does not depend on new opaque allocation APIs.
It can implement interfaces/fake-owner tests before owner tickets are finished,
then owner hooks integrate with them. **No remaining API/design blocker for this
scope. FLA-157 is implementation-ready, with FLA-156 ledger dependency and normal
implementation review/tests still required.**

FLA-161 physically charges Arrow/index/footer/bloom/metadata backing until the
last reference, rather than subtracting eviction estimates. It removes strong
per-segment retention, bounds coalesced fill metadata and exposes only pinned
handles. Zero retention and zero physical budget are distinguished. Cache-policy
streaming retains index selection; index capacity denial cannot silently invoke a
raw scan. Exact selected identity repair aligns FLA-143 old-view reads with
FLA-160 immutable validity roots. Opaque Thrift/Parquet/Roaring/transport decode
hooks remain explicit preallocation feasibility gates; there is no guessed
encoded-to-decoded multiplier or claim that post-load gauges prove enforcement.

FLA-162 admits parsing/planning before AST/plan creation, uses shared aggregate Q
across distinct per-query pools/TaskContexts, requires a supported-operator resource
registry, and explicitly treats infallible DataFusion `grow` as requiring proven
pre-admitted envelope rather than a denial point. Unknown contracts reject before
dispatch. Custom index/HLL/SegmentQuery paths are included. Shared-read pins are
logical; extracted Arrow aliases retain both pin and producer backing lifetime.
Cancellation cannot release leases of running blocking tasks or escaped results.
HTTP final body capacity, Flight dictionary/codec queues and library/REPL output
stay charged after computation finishes. Direct production-provider paths require
context rather than allowing a raw SessionContext bypass. Physical plan/parser/
IPC/decoder hooks are genuine outstanding feasibility gates, correctly withheld
from a blanket hard-cap readiness claim.

FLA-166's candidate caps/headroom sum to 6144MiB. Candidate profile is frozen test
configuration, not validated production defaults. Normal versus deliberate resource
failure cases are distinct; whole-run terminal cgroup peak/events, exact SQL/index
oracles, complete executable/config provenance and uncontended timing prevent old
failed/partial evidence being relabeled a pass. Multi-partition cross-key fixtures
need FLA-165's writer-hot versus committed-candidate rules and stable row-order
ledger. Growing-history metadata/body/parser work must remain admitted, and its
full-cap seal test depends on preacceptance commit-growth tickets in FLA-164.
Component/native/parser/backend gates and actual CI are required before cutover;
no root-level qualification claim bypasses them.

## Verdict

**Approved: FLA-156 infrastructure and FLA-157 diagnostics specifications.**
FLA-156 can start its explicit-profile/accounting/admission implementation;
FLA-157 is implementation-ready with that ledger dependency. Neither approval
asserts empirical subsystem coverage or calibrated defaults already exist.

**Approved design direction, full-ticket readiness withheld: FLA-161/162/166.**
All review findings above are repaired and materially changed sections were
freshly reviewed. No remaining cross-contract contradiction identified. The
specified dependency allocation/codec/operator/transport feasibility matrices
and component qualification gates must resolve before complete tickets receive
agent-ready/cutover approval. Foundation/interface/spike work may start in the
stated sequence. No runtime tests or measurements were executed by this review.

Coordinator provenance reconciliation: after these reviews, temporary local ledger
paths were replaced with canonical Trakkt ticket links, and the three read-document
headers now point to final README readiness instead of saying review is pending.
These are nonmaterial reference/status corrections; algorithms and reviewed
acceptance remain unchanged. Earlier content hashes identify reviewed pre-normalization
artifacts; they are evidence, not review signatures or approval gates.
