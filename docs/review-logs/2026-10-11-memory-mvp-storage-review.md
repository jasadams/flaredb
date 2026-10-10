# Independent storage and admission design review — 2026-10-11

Reviewer: pipeline design delegate, independently reviewing storage author and
coordinator work. Baseline fetched `d91ba4b50afac65dd21767afcbf3c25e80db4963`.
Scope: FLA-148,149,160,164,165 and shared FLA-156/166 admission/qualification.
Read applicable instruction files in CONTRACT and cross-checked fetched
`task.rs` append/finalization, `upsert/manager.rs`, `iceberg_sink.rs:770` replica
winner reconstruction and object-storage collectors. No source edits/builds,
runtime tests, tracker updates, commits or signatures are part of this review.

## Findings and fresh repair review

1. **P1 — unsealed hot replacement could erase committed replica winner.**
   Original FLA-148 wording exported a tombstone for a staged cold capture
   superseded by a newer still-hot row. That contradicts FLA-165's recoverable
   replacement invariant: a replica cannot recover the hot replacement. Author
   repaired FLA-148/149/160/164/165 to distinguish writer overlay and committed
   candidate roots in the same mutation journal, sharing only committed-domain
   changes. Fresh read confirms FLA-148's exact p0 A / p1 unsealed B fixture:
   writer B, replica A after p0 commit; replica B after p1 commit, with domain
   acknowledgements kept independent. **Resolved in specification.**

2. **P1 — historical backend transactions could defeat mandatory drain lane.**
   Selected-view lookups originally left open whether readers held redb snapshots
   for query lifetime. Historical freed-page/savepoint metadata can grow despite
   a nominal cache cap, preventing a full-cap finalizer. Author repaired durable
   versioned application roots and short backend transactions per page/window,
   explicitly prohibiting query-lifetime backend snapshots/savepoints. Fresh read
   confirms FLA-164 root records remain reloadable without historical transaction
   state; FLA-149 maintains a backend allocation-before-growth prerequisite.
   **Resolved design ownership ambiguity; native allocation proof remains an
   explicit first implementation gate, not a tested guarantee.**

3. **P2 — whole-ticket dependency cycle.** FLA-165 required complete PK/validity/
   metadata adapters while those siblings depended on FLA-165 publication.
   Author now splits invariant foundation on existing storage/tiny bounded fake
   store (typed capture identity, CAS, table gate, coherent provider generation,
   checkpoint interleavings) from subsequent bounded adapter integration.
   Fresh read of FLA-165 sequence and FLA-148 foundation confirms a viable order.
   **Resolved; whole-ticket fixed-memory readiness still follows all adapters.**

4. **P1 — metadata size refusal must precede accepted-row commitment promise.**
   FLA-164 currently allows refusal when complete retained TableMetadata plus
   clone exceeds cap. After ingest accepts rows, that refusal can strand a full
   generation indefinitely even though sealing has protected scratch. Required
   repair: a pre-acceptance metadata-growth/commit ticket covering the maximum
   admitted pending seal operations (including root conflicts/retries), or a
   history-independent bounded commit adapter. Boundary fixture: largest fitting
   root accepts one generation and commits with all ordinary storage pinned;
   the next append is refused *before* row acceptance. Author added FLA-164
   commit-growth tickets covering all pending captures/partitions and maximum
   supported old+new metadata peak, plus the exact boundary fixture. Fresh read
   confirms new-row mutation cannot begin without completion capacity. Unsupported
   concurrent external metadata writers are an explicit operating-envelope limit,
   not a promised capacity guarantee. **Resolved in specification.**

5. **P2 — migration cannot depend on an old binary knowing a new marker.**
   Coordinator raised this compatibility issue; fresh review confirms the repair:
   offline exclusive migration syncs original catalog backup and staged store,
   then atomically replaces catalog.json with valid `{format_version,store_id}`
   JSON lacking required `tables`. Fetched `CatalogFile` at catalog.rs:502 has no
   default for tables and load:546–560 propagates deserialize error; absent file
   would instead create an empty catalog. FLA-164 therefore never removes the
   authority path and preserves backup, syncing file/parent during activation.
   **Resolved bridge supported by actual legacy-loader source; runtime fault
   coverage remains proposed.**

## Remaining explicit implementation gates

FLA-149's redb 3.1.0 allocation inventory must include pinned pages, old+new cache
backing, allocator-region metadata, transaction/free-page/repair state and commit
lane workspace. FLA-164 must identify bounded REST/JSON/gzip/Avro/manifest/OCC
patch points with formulas and supported maxima. FLA-160 fixed 8KiB dense payload
is a genuine bound, but does not bound backend pages or alternate index selection
containers; its consumer admission/window requirements are necessary. Migration
must fail closed on unrecoverable legacy ordering and invalid validity, preserving
original source roots until atomic versioned activation. None is silently stamped
runtime-ready by this review.

FLA-156 correctly supplies six independent byte caps, lifetime ownership,
old+new allocation admission, storage commit subcapacity and all-or-none job
admission. Its physical emergency remains separate from normal capacity pressure.
FLA-166's six caps plus headroom sum to exactly 6144MiB; 6GiB profile is a frozen
qualification candidate, not a calibrated product default. Its full-cap drain,
allocation-order, terminal cgroup peaks, real restart, index paths and history
fixtures are appropriate. No timing or runtime result is claimed.

## Verdict

**Pass for the revised design direction: findings 1–5 are repaired and freshly
reviewed. No remaining contradiction found in this scope.**
The corrected ownership/publication design and qualification criteria are useful,
concrete implementation direction. Full storage subsystem agent-ready status is
withheld until the documented backend/metadata allocation gates are resolved.
Foundation/interface and fixed codec work may proceed in their stated order.

Reviewed artifact SHA256 (fresh final content):

- `FLA-148.md`: `f4b720d9d05289b2bc34d20cc033c26f31aecc72a772aa8af3ef4247a5f77289`
- `FLA-149.md`: `2ccee3f8646cdf54fba34f540e465e4019f64dea994c4af4828b73a6dc17347b`
- `FLA-160.md`: `1fa914d99aeaeb9d7f7cfc4930501f82a712379ef8f925541969d83c206b9e07`
- `FLA-164.md`: `0a4bfcd2ccd03bf1286adfcb6170be7318eccc6e435c47a5817385fec61512f6`
- `FLA-165.md`: `7d646bf45e998971dddbbc2070e667c1b1063cfca1baf31e29dff70f5d84c36a`
- `FLA-156.md`: `804da9c946726c7419e902afcc73f042ce3dd2bd40d040e25a00fc2b0fa168a7`
- `FLA-166.md`: `b157af4893e6b85005dbb340e77105342efe157d2bbfc335ff7ff353de0cd681`

Coordinator provenance reconciliation: after these reviews, temporary local ledger
paths were replaced with canonical Trakkt ticket links, and the three read-document
headers now point to final README readiness instead of saying review is pending.
These are nonmaterial reference/status corrections; algorithms and reviewed
acceptance remain unchanged. Earlier content hashes identify reviewed pre-normalization
artifacts; they are evidence, not review signatures or approval gates.
