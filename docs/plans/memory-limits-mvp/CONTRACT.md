# Fixed-memory MVP shared contract

Design baseline: fetched `origin/main` at
`d91ba4b50afac65dd21767afcbf3c25e80db4963`, 2026-10-11.
This document is the coordinating contract; ticket specifications refine it.

Instructions read: `AGENTS.md`, `CLAUDE.md`, `.claude/team.md`,
`.claude/build-test.md`, `docs/CODING_STANDARDS.md`, and
`docs/plans/2026-06-20-pinot-on-iceberg-target-architecture.md`.
Trakkt is the current ticket ledger. Explicit user instructions retire review
signatures and authorize scoped independent design/review delegation.

## Constraints and ownership

Six independent fixed byte budgets: ingestion, sealing, storage, cache, query,
background. Sum plus explicit runtime/headroom fits node/container envelope.
No borrowing, implicit overcommit, additional uncoordinated PK/validity budgets,
physical deletion, distributed runtime, or production deployment.

Storage owns authority, visibility and durable access. Local execution owns
operators and spill. Coordination owns admission, scheduling and cancellation.
FLA-143 reader identity/deadline/cancellation interfaces are integration seams;
its implementation is active elsewhere and must not be assumed merged or changed.
FLA-150 physical maintenance remains outside this project.

## Reservation lifecycle

Use `Budget::try_reserve(bytes, purpose) -> Reservation` with checked arithmetic,
typed saturation/oversize errors and RAII release. Owners reserve before growth,
including temporary old-plus-new capacity on reallocation. Permit splitting and
merging reservations within a group. A backing allocation has one lifetime lease;
clones/slices share it and keep the full backing capacity charged. Never reclaim
budget merely by evicting an entry or completing a producer while a reader lives.

Shared cache references remain cache charged while pinned; query pin admission is
a separate logical per-query constraint, not a second physical byte charge.
Mutable input remains ingestion charged while sealing or queried. Seal scratch
belongs to sealing. A producer-to-other-group ownership transfer must be atomic,
destination admitted before source release, or refused without changing ownership;
the same backing bytes never appear twice in summed physical owned bytes.
Transfer cannot be a hidden way to borrow another group's allowance.

Budget waits must be cancellable and never hold a lock or lease needed by the
work that releases their capacity. Mandatory seal completion must have a bounded
path through PK/validity/catalog finalization even when other groups are full;
designs must explicitly resolve storage dirty-state capacity and reservation
ordering, rather than assuming protected Parquet scratch alone guarantees drain.

Uninstrumented third-party allocations require an explicit bounded input/workspace
contract or a documented design blocker; after-allocation gauges are insufficient.
RSS/cgroup observations remain distinct from managed reservations and estimates.

Headroom is explicit startup sizing, not a spare admission pool or normal RSS
throttle. No separate emergency-margin option is introduced. Genuine physical
emergency is derived from the effective envelope, observed usage/events and the
validated next mandatory-drain allocation increment (FLA-156).

## Worked lifecycle and concurrent winner

1. Consumer startup reserves its validated native ingress envelope inside ingestion.
   Before one record is decoded/appended, ingestion obtains its capacity and
   storage admits its dirty mutation. PK decision, hot visibility and invalidation
   install one writer generation. No accepted offset is yet durable progress.
2. A query captures that generation, logically pins the needed backing, and reserves
   query-owned processing/output workspace. Hot backing remains ingestion charged;
   validity stays storage charged. A clone can outlive execution without refund.
3. Seal admission obtains its full bounded scratch plus protected storage commit
   lane together. Preparation streams the frozen generation outside publication
   locks, retaining original ingestion backing. A concurrent newer hot winner
   cannot be erased by capture remap; use exact-location CAS.
4. Staged artifacts and required ordering ledger become durable before the native
   or Iceberg authoritative commit. Cold snapshot validity considers committed
   rows; the writer additionally applies its selected hot overlay. A still-hot
   replacement cannot make the only committed row disappear from a fresh replica.
5. Local reconciliation and one hot/cold view swap install committed progress.
   Dirty acknowledgement follows required durability. Old queries keep their
   captured generations; they never consult mutable latest pointers mid-read.
6. Cache fills use cache-owned backing and query logical pins; query copies/output
   use query-owned leases. Completing seal or evicting cache retention releases
   only producer ownership. Real capacity returns when the final backing reference
   drops. Mandatory drain never waits on these old query references.

## Deliverables

Each ticket file records source evidence, chosen algorithm/interfaces, capacity
and lifetime model, pressure and oversized behavior, durability/recovery ordering,
concrete tests, implementation steps/dependencies and unresolved decisions.
Independent written review and a cross-ticket lifecycle review precede readiness.
Historical acceptance criteria/evidence are preserved. No runtime verification is
claimed by this documentation pass.
