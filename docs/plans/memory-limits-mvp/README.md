# FlareDB memory limits MVP — ticket designs

Design baseline: fetched `origin/main` at
`d91ba4b50afac65dd21767afcbf3c25e80db4963`, 2026-10-11.
See [baseline reconciliation](BASELINE.md) and the [common contract](CONTRACT.md).
This is a specification package, not a delivered memory-cap implementation.

The six groups have independent fixed caps and local saturation responses. Shared
backing has one physical owner through final reference; query pins are a separate
logical constraint. Mandatory drain includes PK/validity/catalog/checkpoint
finalization, with a protected lane **inside** the storage cap. Iceberg immutable
snapshots and native local storage keep their existing authority boundaries.

## Coverage and handoff

| Ticket | Design | Implementation entry / qualification gate |
|---|---|---|
| FLA-156 | [Fixed budgets/configuration](FLA-156.md) | Budget primitives and explicit-profile startup; subsystem declared minima feed integration |
| FLA-157 | [Attribution/pressure/timers](FLA-157.md) | FLA-156 events; owner instrumentation lands incrementally |
| FLA-165 | [Partition/publication correctness](FLA-165.md) | Invariant foundation first; durable adapter integration follows without reversing ticket prerequisites |
| FLA-149 | [Disk PK authority](FLA-149.md) | Pinned redb allocator/pin/repair bound audit, required ordering ledger and migration |
| FLA-148 | [Incremental finalization](FLA-148.md) | Dirty-generation protocol; bounded backend and descriptor/validity adapters |
| FLA-116 | [Bounded object I/O](FLA-116.md) | Locked part/range/retry workspace audit and adapter spike |
| FLA-159 | [Mandatory sealing](FLA-159.md) | Complete writer/builder workspace bounds and protected finalization contract |
| FLA-158 | [Ingestion/backpressure](FLA-158.md) | Native fetch/decompression barrier, parser/transform bounds and drain integration |
| FLA-160 | [Validity residency](FLA-160.md) | Fixed chunk codec/window consumers, paged backend and selected-view authority |
| FLA-161 | [Read caches](FLA-161.md) | Preallocation loader matrix and bounded opaque decoder adapters |
| FLA-162 | [Queries/results/pins](FLA-162.md) | Audited operator/parser/IPC contracts and all-entrypoint resource context |
| FLA-163 | [Background/recovery](FLA-163.md) | Shared mandatory builders from FLA-159; optional queue/recovery integration |
| FLA-164 | [Catalog/manifest memory](FLA-164.md) | Bounded native paging and Iceberg metadata/transaction parsing |
| FLA-166 | [Cutover/qualification/runbook](FLA-166.md) | All component deliveries and actual CI; frozen 6GiB/4CPU 1x/4x matrix |
| FLA-152 | [Standalone CI integration](FLA-152.md) | Recover reviewed workflow independently, reconcile active FLA-143 CI reuse |
| FLA-146 | [Problem/evidence umbrella](FLA-146.md) | Completion demonstrated through components and FLA-166 |
| FLA-147 | [Cancelled historical work](FLA-147.md) | Remains cancelled; PR #113 closed/reference-only |

## Coordinated implementation order

1. Deliver FLA-156 explicit-profile primitives and FLA-157 diagnostics. Freeze
   FLA-165 typed identities, publication invariants and deterministic test seam.
2. Resolve narrowly specified third-party allocation coverage and adapters;
   publish their bounded-workspace tables. This is source/API work with named
   adversarial tests, not invented RSS multipliers or a repeat of PR #113.
3. Build durable state adapters (149/148/160/164) against the invariant interfaces;
   complete 165 integration without making its foundation wait on successors.
   Bound I/O (116), then mandatory seal stages (159), then intake cutover (158).
4. Cache/query owners (161/162) proceed against the common leases/selected view.
   Mandatory bounded builder specification in 163 is implemented by 159 under
   sealing ownership; 163 later integrates the same algorithms for optional jobs.
   Recovery consumes 149's projected bounded rebuild, not another store.
5. Integrate CI independently (152). Qualify coexistence and freeze defaults through
   166, then remove routine RSS sleep once all ordinary admission is protected.

Dependency links in Trakkt remain delivery prerequisites; a shared interface may
be designed and tested with a small bounded fixture before the successor adapter
exists. Do not convert every cross-reference into a blocking link: that creates
cycles. No physical GC, foreign upsert or distributed runtime is introduced.

## Review and readiness

Independent written reviews cover budget/pipeline, storage/publication and reads,
followed by the worked lifecycle in CONTRACT and cross-ticket reconciliation:

- [Budget/pipeline review](../../review-logs/2026-10-11-memory-mvp-budget-pipeline-review.md): approved after range-format, lease dependency and admission repairs.
- [Storage/publication review](../../review-logs/2026-10-11-memory-mvp-storage-review.md): pass after five freshly reviewed repairs, including committed/hot validity domains, backend snapshot lifetime, dependency sequencing, preacceptance metadata tickets and fail-closed migration activation.
- [Read/diagnostics review](../../review-logs/2026-10-11-memory-mvp-read-review.md): approved after selected-generation cache revalidation and publication-diagnostic repairs; FLA-156/157 explicitly implementation-ready.

Final readiness disposition: **FLA-156 and FLA-157 are agent-ready for their
specified infrastructure/diagnostic scope**; FLA-157 retains its FLA-156 dependency.
**FLA-152 retains its existing reviewed agent-ready integration scope.** The other
12 active deliveries have reviewed detailed design direction, algorithms, tests
and staged implementation handoffs, but full-ticket agent-ready is withheld at
their explicit allocation/API/adaptation or component integration gates. FLA-165
foundation and fixed codec/cursor/queue work can start without implying its whole
ticket is delivered or bypassing those gates. No unresolved review contradiction
remains; unproven resource bounds are recorded as work, never invented constants.

Specification approval does not establish allocator enforcement, runtime pass,
hosted CI, production defaults or delivery. Backend/decoder/operator feasibility
gates must remain explicit before a complete subsystem is labelled agent-ready.
Regular implementation tests are future obligations, not a prerequisite claim
that they already exist. Historical ticket acceptance and failed evidence remain.

## Allocation prerequisite handoffs

The [allocation gate work queue](investigations/README.md) supplements these
parent designs with three independently cross-reviewed source investigations.
It defines fifteen scoped adapter/foundation/proof deliveries, including three
separate query context/parser/operator slices. Source findings now identify exact
patch boundaries and executable acceptance fixtures rather than generic audit
requests. Parent readiness remains distinct from those narrower scopes and their
dependency completion; full hard-cap claims await implementation evidence.
