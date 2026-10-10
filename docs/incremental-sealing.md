# Incremental seal finalization

Storage owns validity generations, descriptor persistence, and segment-owned PK
entries. The ingestion coordinator serializes publication for one table and
advances Kafka checkpoints only after local validity and required shared
validity publication succeed. DataFusion local execution snapshots the hot and
cold provider generation under a brief read barrier; it holds no storage locks
across asynchronous scans.

Normal seals append one local descriptor and update one provider descriptor.
They capture only dirty validity entries. A captured generation is acknowledged
against its committed baseline. A per-document pending journal records owner
and generation: acknowledgement removes only matching entries, so transfers
and invalidations during publication remain pending. Compaction shares the publication gate so an old
doc-ID-space publisher cannot overwrite compacted validity.

The local catalog adapter keeps `catalog.json` as the table/configuration and
maintenance checkpoint. Normal seals append `catalog-segment.json` beside the
segment rather than serializing historical descriptors. Each descriptor binds the exact data identity, immutable changed-validity
references, partition offset, sequence and checkpoint generation. Referenced
blobs and data are durable before descriptor rename. Recovery restores those
references before providers and PK hydration; missing required versions fail
closed. Compatibility sidecars cannot override committed descriptor authority.
An ambiguous descriptor rename fences other seals until the original prefix
retries its directory barrier and acknowledges its baseline. A maintenance checkpoint includes every retained
descriptor and atomically renames the checkpoint. The in-memory epoch switches
immediately after rename, with a pending durability fence. If directory fsync
fails, subsequent descriptor appends must first retry that barrier before writing
against the new epoch or advancing offsets. Successful fsync permits cleanup of
redundant descriptors. Recovery accepts only
descriptors matching that checkpoint generation. Legacy checkpoints use an
empty generation. Thus a descriptor left behind by a crash cannot resurrect a
segment removed by a later checkpoint. Checkpoint cleanup is an optimization;
the generation fence is the correctness mechanism.

This remains a single-process, single-writer local adapter. Iceberg snapshots
and data files remain authoritative in Iceberg mode; local descriptors are
adapter hints. A future cross-process catalog cannot reuse this directory
journal as a coordination or deletion contract.

Durability review must cover crashes before/after descriptor rename, validity
rename, shared blob upload, shared pointer update, pending-publication cleanup,
offset checkpoint rename, and maintenance checkpoint rename. A failed shared
publication must preserve dirty generations and must not advance offsets.

Counters distinguish bitmap captures and writes, shared publications, provider
descriptor updates, metadata visits, and PK visits. Query planning still visits
the selected immutable descriptors; startup and explicit maintenance can inspect
history. These operations must not be charged to a normal seal's finalization.

## Shared snapshot visibility

An independent active bitmap pointer cannot atomically hide an old row and commit
its replacement. M3 therefore stages immutable content-addressed bitmaps and a
small dirty delta manifest before the append. The Iceberg snapshot summary
contains both `flaredb.validity.protocol=1` and `flaredb.validity.manifest`, beside
the data and Kafka watermark. A reader resolves the manifest belonging to its
exact pinned data snapshot. Each entry names the logical segment, immutable data
object URL, and bitmap generation; it cannot reuse a compacted object's doc IDs.
Compatibility `current` pointers advance only after that commit. Atomic
visibility is supported by snapshot-aware readers; legacy independent-pointer
readers cannot obtain an atomic data/validity boundary. Readers of the
new protocol use snapshot references as authority, rather than those pointers.

Each dirty document records the Kafka partition owning its replacement. A
mutable successor inherits its immutable ancestor through FLA-149; transferring
one document never retags unrelated keys in the same cold segment. Captures
apply only the selected owner's journal entries to the committed baseline.
A partition seal captures only its own pending replacements and already
committed maintenance generations. Sealing partition A must preserve B's old
committed row while B's replacement is mutable. The owning task must also pause
same-partition appends through capture and retirement. FLA-147 provides the
bounded owner-task FLUSH mailbox and mutation guard; this boundary requires
verification in the integrated FLA-147/148 snapshot.

Delta manifests link to the prior immutable manifest. Normal seals serialize
only changed entries. Reader startup/refresh streams the manifest chain and
caches its resulting view. A legacy snapshot without a protocol marker uses an
explicit startup migration: projected PK batches are streamed from that exact
pinned snapshot and visibility is derived there. This startup work is outside
normal seal finalization. Retained snapshots keep their immutable references;
this change introduces no physical deletion or snapshot-expiration contract.

A failed append response can be ambiguous: the remote append might have
succeeded. The writer invalidates its direct committed-ID cache after an append
error or a cancellation detected by the still-active validity fence. Other
seals on that table fail closed until the original seal resolves its append
and acknowledges the committed baseline. Charged captures stay owned through
compatibility completion; the unresolved fence blocks later seals until that
retry finishes. A local compatibility retry restores the original descriptor's
changed IDs from their latest committed references, so it cannot roll back a
later completed seal; checkpoint-only recovery is exceptional history work. Baselines advance immediately after
authoritative commit, before fallible compatibility publication. The next
attempt rebuilds the cache from fresh durable metadata, including
an earlier successful segment even after another append advances the head.
History lookup is confined to startup/error recovery, rather than normal seals.

## Current validation status

The 5 October 2026 isolated checkpoint passed production library/binary Clippy
with warnings denied, `cargo check --tests`, and 1,219 library tests (two
intentional ignores). These results include the current per-document journal,
local/M2 atomic descriptor and immutable shared-version changes, uncertain
fsync fencing, compatibility retries, and RAII cleanup of unused preflight
reservations. Query/cache integration checks also passed: 106 query-path, 27 decoded-column
cache, four selective-cache and ten shared-provider cases. External sequential
MinIO/Iceberg fixtures and the current fixed-RAM benchmark remain pending.

This is an integration checkpoint, not full ticket acceptance. Legacy native
startup reconstruction and prospective resident baseline generations require
the combined FLA-148/149 authoritative PK implementation. Cross-ticket fixtures
must also validate FLA-147 capture/mailbox admission and the durable pending
intent fence, including a failure after ancestor ownership transfers but before
the old mutable predecessor is withdrawn. Both owners must remain unable to
seal until that same event completes. Capacity-only preflight currently reserves
the initial committed baseline and journal slots; it does not guarantee every
future capture generation and is not wired into isolated ingestion admission.

Earlier check counts and timing results are archived in
[incremental-sealing-historical-validation.md](incremental-sealing-historical-validation.md).
They are not acceptance evidence for this source. The repaired native benchmark
asserts one old-bitmap clone, four writes (two immutable versions and two
compatibility sidecars), 128 affected-key visits and one provider update per
seal, with unchanged catalog checkpoint bytes. It still requires execution.
Historical descriptors/data are synthetic; this measures finalization and does
not establish a whole-process memory cap. Exact cold deduplication belongs to
the integrated FLA-149 implementation; the legacy blind `max_entries` eviction
remains a known risk on this isolated branch.

Local/M2 descriptors include required immutable shared references when shared
validity is configured. The remote versions stage before descriptor commit;
each ref binds store identity, immutable object key, data identity and generation.
Recovery verifies one required object at a time by bounded streamed hashing
against the exact local version, with preadmitted body extent. Missing storage
configuration, incompatible identity, missing/corrupt content or extent changes
fail recovery before committed offsets are accepted. Compatibility pointers
remain follow-up work; they cannot establish atomic visibility for legacy
independent-pointer readers.

Validated library failure fixtures cover local M1/M2 seals that
capture only their owning partition's pending documents against committed
baselines; owner transfers preserve unrelated unsealed keys. Allocation or
generation failure leaves bitmap visibility unchanged; and a checkpoint rename whose
directory fsync fails fences subsequent descriptor writes until durability is
restored. New fixtures exercise real local seals/restart, the production
invalidation handler, and injected rename-success/fsync-failure followed by a
new descriptor append/restart.

Compaction skips dirty generations that belong to unsealed replacements, then
rechecks under the publication/manager barrier before rewriting or deleting.
Production invalidation retains its registry read guard through the bitmap and
dirty-generation mutation, so replacement cannot install a new identity midway.
A renamed checkpoint whose directory sync fails retains the compacted live
generation, completes its PK/cache/provider handoff, returns the durability
error, and retains recovery backup/data objects. It does not roll files back
behind the already visible checkpoint or retire either remote object before the
pending durability fence is resolved.

M3 startup reconciles local adapter hints and watermarks against one pinned
snapshot before hydration. Legacy PK reconstruction uses that same pin; staged
local validity and locally newer offsets are not authoritative in M3 mode.
