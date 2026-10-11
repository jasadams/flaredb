# Independent storage gate review

Reviewer: pipeline gate agent. 2026-10-11. Reviewed
`docs/plans/memory-limits-mvp/investigations/storage.md` against CONTRACT and
locked/proposed dependency source. Base `d91ba4b50afac65dd21767afcbf3c25e80db4963`.
No implementation/runtime pass is claimed.

## Findings

1. **Material, repair required:** S1 reservation refusal needs a completion and
   abort pregrant before the first mutation. Proposed redb source
   `transactions.rs:1376-1392` sets `completed=true` before `commit_inner`, then
   flushes tables and collects allocated pages. `abort_inner:1523-1544` mutates
   state and rolls back; Drop at 2005 cannot expose resource refusal to caller.
   Merely propagating a new error from allocation sites does not establish safe
   resource-denial semantics. Require no new resource refusal after mutation
   enters completion/rollback, explicit uncertain-IO reconciliation, and injected
   denial at each completion/abort site with clean/crash reopen checks.
2. **Scope clarification required:** S1 says all reachable open/read/write/commit/
   abort paths while S2 owns allocator/repair paging. Restrict S1 ledger to an
   explicit finite, supported-file fixture including its bounded repair state;
   S2 proves growing-history independence. Fixed ceiling is an honest interim
   restriction and cannot count as satisfying full growing-history FLA-149.
3. **Scope clarification required:** S4/S5 numeric maxima are correctly marked
   outputs rather than guessed proof. Add finite representative fixture limits
   and reviewed patch/NO-GO outcomes so prerequisite execution is bounded; full
   schema/codec semantic integration remains parent work.

## Positive checks

Spot-checked `cached_file.rs:320-365`: read Vec-to-Arc precedes cache insertion,
and duplicate reads can coexist. Spot-checked `page_manager.rs:386-388`:
begin_repair replaces allocator state under lock. The report correctly rejects
cache sizing and StorageBackend as complete hooks. S3 keeps validity ownership
in storage, allows immutable old root A after B, preserves dirty generation
acknowledgement and hot/cold publication semantics. Existing consumer route
assertions are required. S4/S5 retain authority/OCC and distinguish metadata
ceiling admission from already accepted generation completion. No retention GC
or speculative distributed behavior is introduced.

Initial verdict: **changes required** for findings 1-3 before prerequisite
tracker publication. Findings sent to author and coordinator for repairs.

## Fresh review after repairs

Re-read revised S1-S5. Finding 1 resolved: completion/rollback grant precedes
first mutation, completed-flag paths cannot introduce fresh denial, late IO
requires authority/reopen reconciliation, and denial injection exercises commit/
abort. Finding 2 resolved: frozen one-writer/four-reader/key/value/mutation and
two-region test geometry limits S1; R/R+1 refusal and invalid-checkpoint repair
are explicit, while S2 owns the two-slot/third-region paging/crash prototype.
Finding 3 resolved: S4 fixes v2 scalar metadata/plain+gzip/auth-error fixtures;
S5 fixes null/Snappy multi-block manifests, v3 lineage and one append/conflict
scenario. Broader production field/version/codec rollout remains parent work.
Numeric maxima and backend ledgers remain measured/source-derived outputs,
with no full-memory claim from this report. S2 permits reviewed NO-GO rather
than forcing an unsafe paging design; full FLA-149 remains gated.

Final verdict: **PASS for scoped prerequisite design readiness**. S1-S5 can be
published as finite implementation/investigation handoffs with their explicit
dependencies and output review gates. This does not approve full parent readiness,
unmodified redb adoption, runtime qualification, commit/merge or deployment.
