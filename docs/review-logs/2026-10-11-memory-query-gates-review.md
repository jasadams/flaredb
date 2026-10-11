# Independent review: query allocation prerequisite designs

Date: 2026-10-11. Reviewer: storage gate investigator, independent of query report
author. Artifact: `docs/plans/memory-limits-mvp/investigations/queries.md`.
Fresh repaired artifact SHA-256:
`97af022567f1c3798e6987797cb800cc8dfe9b83ec49f8b232cef395e3605f98`.
Base `d91ba4b50afac65dd21767afcbf3c25e80db4963` plus existing design package.
This hash identifies review input; it is not a signature or approval requirement.

## Findings

**Resolved material finding — R2 prerequisite scope contradicted its completion
criteria.** The original report called R2 a finite representative experiment but
required exhaustive reachable-operator coverage in its Done artifact, while its
closing paragraph assigned full coverage to the parent. That could hand an agent
an unbounded implementation task without a clear completion boundary. Requested
separate context, parser/optimizer and execution slices, frozen representative
fixtures, and explicit unqualified registry entries in the isolated harness.

Fresh review confirms the repaired R2 has three independently claimable slices,
bounded parser fixtures and five selected execution cases: indexed/HLL aggregation,
external sort, grouped hash aggregation, nested-loop growth and sort-merge spill
restore. Uncovered forms are enumerated and rejected in the harness; production
coverage/enablement remains FLA-162 work. Existing acceptance examples beyond those
cases can serve as rejection fixtures and do not imply their full implementation.

No remaining material findings in the reviewed prerequisite direction.

## Evidence and contract checks

Spot-checked actual pinned local sources rather than treating public MemoryPool
APIs as allocation proof:

* `src/cache_memory_pool.rs:129–190` wraps already existing Buffer backing through
  `Bytes::from_owner`; the report correctly distinguishes final-owner accounting
  from reserve-before-decode enforcement.
* Arrow 59.3.0 `buffer/mutable.rs:375–398` allocates/reallocates before pool resize.
  Admission overlap/pregrant adaptation is therefore needed, as stated.
* Parquet 59.3.0 `file/serialized_reader.rs:442–460` allocates decompressed output
  based on page header size. Batch row limits do not constrain that allocation.
* Flight 59.3.0 `encode.rs:364–389` hydrates/splits and queues messages for all
  slices. Approximate message sizing cannot establish a one-message live bound.
* DataFusion execution 55.1.0 `task.rs:119,160` exposes SessionConfig propagation;
  the proposed typed extension is concrete, but all child-context preservation
  remains an executable acceptance requirement.

Physical backing remains producer owned: cache fills stay cache charged after
pin/eviction; uncached query decode and independent transport copies are query
charged; logical pins are separate and final backing references retain leases.
Old/new growth overlap, cancellation of still-running blocking work, selected
immutable source identity and malformed-input bounds are explicit. No duplicate
physical accounting, seventh budget or new user-facing knob is introduced.

The report honestly identifies source counterexamples without claiming an
exhaustive current allocation inventory or runtime proof. Its feasible/no-go
outcomes require a minimal reproducer, attempted adapter and reviewed follow-up;
they do not mark FLA-161/162 ready, weaken caps or silently remove existing support.
Storage/local-execution/coordination boundaries are preserved.

## Verdict

**PASS for the repaired investigation handoff direction.** These are scoped
prerequisite tasks ready for coordination/creation after ordinary dependency
checks. Complete FLA-161/162 readiness and runtime hard-cap acceptance remain
withheld pending patches, full integration and FLA-166 qualification. No build,
engine test or executable experiment was run by this review; source checks and
`git diff --check` passed.
