# Ingestion publication ownership

Storage owns the table publication fence and authoritative PK/validity state.
Coordination resolves the retained ingestion cap and schedules intake/drain.
Local operators execute captured Arrow input after releasing publication locks.

The lock order is table publication fence, then table upsert manager, then
catalog, then registry/bitmap state, then mutable buffer/validity/cache and
immutable provider state. Registry lookup guards are released before taking the
publication fence. Compaction stages its rewritten data outside the fence;
its manager/catalog/bitmap commit and live-provider refresh share the fence.
No asynchronous I/O or admission retry may hold the fence.

`MutableTableProvider` attaches one shared fence to its initial mutable segments.
Native reader capture uses the same fence for mutable input and immutable
validity copies. Optimized readers use the registered provider's published
immutable segment list, rather than catalog entries that may have been staged
before shared validity durability. Immutable reader validity is copied into a
private version, so later registry invalidation cannot alter an old query.
Storage/query bitmap copies remain unmanaged.

`finish_flush` refreshes immutable visibility, invokes the durable checkpoint
callback, and retires mutable visibility under the fence. If checkpoint
publication fails, it restores the previous immutable provider and retains the
mutable input. The caller must complete local/shared validity persistence before
this operation. The common memory owner remains attached to retained child
buffers throughout publication and retirement.

Reader preparation materializes its complete owner-bearing projected or
aggregation snapshot before acquiring the table fence. Preparation records each
source's generation. Inside the fence the reader rechecks the source list by Arc
identity and every source generation before accepting the prepared output.
Changed preparation returns a retryable query error and drops unpublished output;
there is no managed admission, managed output allocation or capacity wait under
the fence. Aggregation capture retains dictionary IDs and immutable value maps.

Hybrid planning additionally retains the complete catalog segment generation
before asynchronous cold selection, checks the Iceberg snapshot/committed-set
stamp before and after that selection, and verifies the full catalog again under
the publication fence. This includes cold segments excluded from the local tail.
Cold committed identities must belong to the provider's published immutable
list; a catalog segment staged for durability cannot enter both cold and mutable
visibility. A changed source/provider/catalog generation rejects the prepared
query instead of combining generations.

Catalog durability precedes final visibility during sealing. Before inserting a
sealed catalog entry, the writer marks its identity in the provider's fixed
per-partition staging directory under the publication fence. Every ordinary
catalog-to-provider refresh, including compaction/deletion refresh, excludes all
staged identities. `finish_flush` alone includes its partition's identity while
publishing; checkpoint failure restores the old provider and retains the staging
marker. A successful checkpoint and mutable retirement clear that marker. Thus a
shared-validity persistence delay cannot let another writer's provider refresh
expose both staged immutable and retained mutable rows. Staging directory entries
are finite startup storage metadata; their identity strings remain unmanaged.

Read planning transparently recaptures a publication conflict before execution.
Both the optimized/hybrid planner and standard DataFusion provider scan use the
same typed conflict handling: stale generations and a busy publication fence
permit a fresh complete capture; poisoned locks, admission failures, storage
errors and query errors remain failures. Each unsuccessful attempt releases its
prepared owners before async backoff, with no fence held. At most 128 attempts
run, with 1–10 ms backoff; cancellation stops further attempts. A synchronous
capture already running in `spawn_blocking` finishes and releases its owners even
if its planning future is cancelled. Every successful attempt still performs all
source, catalog, cold stamp and immutable identity checks before execution.

An immutable reader snapshot freezes row validity for filtering, but separately
retains the original bitmap authority for aggregate-index revalidation. Later
source invalidation rejects the prepared aggregate index and executes the
already admitted raw fallback with the reader's frozen validity. Nested snapshots
preserve that original authority. Directory/file generation checks continue to
reject replaced sidecars; this authority never changes the reader's row set.

Catalog publication writes and syncs `catalog.publication-intent` before replacing
`catalog.json`. The intent contains the prior durable catalog bytes (or `null`
for first publication). If replacement fails, an ordinary error means the prior
catalog was durably restored and callers may roll back their physical generation.
A `CatalogPublicationUncertain` error preserves data generations, bitmaps, and
pending DROP descriptors; native admission, further publication, and GC fail
closed in the current process. Startup also fails closed if the durable intent
remains. A cleanup-only sync failure occurs after the new catalog is durable:
if the intent unlink survives restart, the new matching generation can load;
if it does not, the retained intent conservatively requires reconciliation.

Do not delete the intent to bypass quarantine. Stop the writer and reconcile the
persisted catalog with the retained original/promoted data directories, remote
URLs, validity sidecars, and pending DROP descriptors. Restore one complete
matching metadata/data generation, sync its files and directories, then remove
and directory-sync the intent before restarting. There is no automatic choice of
an uncertain generation: retaining both physical generations permits explicit
storage reconciliation without guessing which publication became durable.
