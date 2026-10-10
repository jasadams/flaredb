# Disk primary keys

FULL upsert stores complete typed primary-key identities and latest row locations
in `tables/<table>/primary_keys.redb`. The resident cache contains disposable
copies. A miss reads the authoritative database, so evicting an old key cannot
turn an update into an insert. Composite identities include each value's type,
null marker, and byte length; separators and hash collisions do not identify keys.

Storage owns identity encoding, database transactions, bounded cache and rebuild
workspace, ordering records, and segment-local reverse lookup. Ingestion
coordination owns source consumption, capture scheduling, validity publication,
and committed-prefix acknowledgement. Query operators consume selected data and
validity snapshots. The store contains no worker scheduler or network dispatch.

## Configuration

All settings are nonnegative integer counts read when the manager opens.
Invalid settings fail recovery before ingestion starts.

| Environment variable | Default | Meaning |
| --- | ---: | --- |
| `FLAREDB_PK_CACHE_BYTES` | 8 MiB | Fixed hot-cache slot storage plus cached key payloads; zero bypasses caching. |
| `FLAREDB_PK_PAGE_CACHE_BYTES` | 8 MiB | redb read/write page-payload cache target; minimum 4096 bytes. |
| `FLAREDB_PK_REBUILD_BATCH_BYTES` | 1 MiB | Bounded key/location work per rebuild or reverse-index chunk. |
| `FLAREDB_PK_MAX_KEY_BYTES` | 256 KiB | Maximum indivisible encoded identity; rejected before appending its row. |
| `FLAREDB_PK_MAX_MUTABLE_SEGMENTS` | 1024 | Maximum simultaneously registered producer windows and capture markers. |

The table's existing `max_entries` setting limits hot-cache copies only. It never
deletes authoritative keys. Cache lookup probes at most four slots; churn cannot
leave a tombstone chain that makes cold misses scan the entire cache.

Worker admission covers the fixed cache quota, configured page-payload target,
and representation-derived coordination, key, serialization, and rebuild
workspace. **The redb page target is not a total PK allocator or RSS limit.**
redb 4.2 treats its page counter as a soft limit with momentary one-page excess.
Cache headers and striped maps, pinned read pages, allocator overhead, and
transaction scratch are outside that counter. Monitor process RSS separately
from cache bytes and reserve unmanaged worker headroom for such allocations;
do not interpret a constant cache gauge as proof of constant total RSS.

## Publication and recovery

Ordinary key updates commit atomically without an fsync per Kafka message. Kafka
retains their replay source. A pending record preserves the old location until
old-row invalidation and new-row activation complete. Another update cannot
overwrite an unfinished intent.
An unresolved intent fences every producer's append and seal start, including
the case where cold validity ownership transferred before a later mutable-row
callback failed. The exact event must finish before publication can continue.
Before preparing an intent, coordination visits the complete typed key's direct
or inherited immutable predecessor, groups doc IDs by bitmap and incoming
owner, and pre-admits the whole batch's validity-journal capacity. This dry run
does not change validity or generations, so denied admission can still seal
existing rows instead of leaving a pending update that blocks progress.

Before writing a sealed segment, ingestion durably records its captured source
handle. Comparison values and arrival sequence survive sorting and remapping.
The source remains captured until publication and mutable-row retirement finish.
Coordination must prevent updates from replacing a captured mutable predecessor
while its immutable successor is being published. An error after publication
requires retrying completion, rather than clearing the capture marker.

Recovery rebuilds latest locations from the selected committed physical files,
streaming only PK and comparison columns. It discards persisted mutable locations:
their row buffers do not survive restart. Per-event arrival records preserve
cross-partition tie ordering when uncheckpointed events replay in another order.
Records before the most recent fsync can be lost in a hard crash; their replay
receives a new uncommitted arrival order. The previsibility seal fsync preserves
the ordering used by committed physical rows.
Recovery durably fences the manager until every selected file has been rebuilt
and its regenerated validity handles installed. A failed or interrupted rebuild
cannot admit rows or checkpoint a partial index. Reusing an existing manager
preserves that fence and requires matching key, comparison, and quota settings.
Reset removes records in bounded durable transactions instead of collecting
every historical database page into a temporary vector.
The independent committed coverage table records a consumed contiguous prefix
only after data and validity publication. Retention cannot erase that proof, and
recovery must not infer coverage from the maximum offset among retained files.

Compaction and retention visit the affected segment's reverse ownership records,
not the entire key history. A durable rewrite or retirement intent precedes file
or catalog changes. A segment with an uncommitted mutable successor cannot be
reclaimed. Retention records deletion ordering so rebuilding an older surviving
physical version cannot resurrect an expired latest key.
Its pre-catalog journal records only keys currently owned by the retiring
segment. Deletion proofs compare the configured comparison value first, then
arrival sequence; historical nonwinners cannot create a deletion proof.

## Operations and migration

Back up `primary_keys.redb` with the selected data, catalog, and source checkpoint.
Its arrival ledger is durable ordering state, not merely an expendable index.
Deleting the database loses original cross-partition arrival ties that Parquet
does not encode. A first upgrade from a legacy table bootstraps locations by
streaming the selected files; legacy rows have deterministic source-offset
ordering, rather than an invented claim to recover their original arrival order.
Migration assigns and persists positive arrival sequences in that declared
stream order, so subsequent retention and rebuilds preserve the chosen ordering.
Keep the original files and checkpoints available during that migration.

Rebuild cost is proportional to selected physical rows and encoded PK bytes,
with disk-index lookup/write cost per row. Local and object-storage readers use
projected batch streams instead of collecting complete historical files.
The Arrow row batch size alone does not bound decoded bytes for wide or
dictionary-expanded values; decoder allocation admission is a separate worker
storage-reader policy. `flaredb_pk_rebuild_seconds` measures recovery duration.
The `flaredb_pk_cache_*` gauges report hot-copy bytes, quota, entries, and cache
events. `flaredb_pk_redb_page_payload_bytes` reports redb's observed page-payload
counter, while `flaredb_pk_redb_page_payload_target_bytes` reports its target.
Neither redb gauge reports pinned pages or complete transaction allocation.
Ordering, event, descriptor, and retention records occupy disk as history grows;
their future vacuum policy must retain replay and deletion proofs.

redb is pinned to 4.2.0. Its Linux storage path uses Rust standard-library file
locking and introduces no native FFI dependency. Opening a corrupt or unsupported
database fails recovery; it never switches to a blind-eviction in-memory index.

## Cardinality observation

The Linux debug fixture `fixed_cache_cardinality_growth_observations` ran in a
fresh process with a 512-byte hot-copy quota and a 4096-byte redb page target.
It used complete typed identities and durable disk lookups; observed page-cache
payload was zero at each sampled checkpoint.

| Distinct keys | Hot bytes | Disk bytes | Process RSS, KiB | Cumulative seconds |
| ---: | ---: | ---: | ---: | ---: |
| 1,000 | 270 | 1,056,768 | 47,004 | 10.50 |
| 10,000 | 270 | 8,425,472 | 48,476 | 77.22 |
| 100,000 | 270 | 134,746,112 | 23,868 | 800.25 |

A live process sample reported an RSS high-water mark of 49,420 KiB. This
experiment demonstrates fixed hot-copy storage while authoritative history
grows on disk. RSS includes executable pages, allocator state, and redb
workspace; this observation does not establish a total worker memory cap.
The debug build and deliberately tiny page target are not production throughput
measurements. The whole-worker ingestion/query/seal budget needs separate
validation with its admitted decoder, bitmap, and Arrow allocations.
