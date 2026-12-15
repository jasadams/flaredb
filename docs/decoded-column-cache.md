# Decoded column cache and query memory

The decoded Arrow column cache shares a worker-local memory pool with DataFusion
query operators. Its retention ceiling is a maximum, not a reserved slice of
memory. When a query reservation needs space, the pool evicts least-recently-used
cached columns before returning an allocation error that can trigger operator
spilling. Operators keep their existing fair spill allocation policy.

A fill that fits in free retention budget and free pool memory is admitted. A fill that
does not fit is admitted only if its columns have been accessed more often than the least
recently used entries it would displace; those entries are then evicted before decoding.
Entries a running query still holds are never displaced, because that frees no pool memory.
Otherwise the fill is refused before any decoding and the scan streams the file uncached.
The size of a fill is taken from the file's own Parquet footer, which the scan already
holds (the metadata cache or a preloaded footer; for a remote object the identity the scan
verified, so no extra request), plus one validity bit per row. Booleans take one bit per row
and fixed-width columns their exact width. A variable-width column takes its uncompressed
column-chunk bytes (the value plus a 4-byte length per row, close to the Arrow data plus
offsets) and at least 4 bytes per row; a dictionary-encoded chunk, whose pages hold only the
dictionary and indices, takes at least its row count times (4 plus the mean length of the
chunk's minimum and maximum). Chunks without statistics, mixed encodings, view types and
nested types stay approximate. Whenever a decode finishes, including one the pool refused
part way, the cache records each column's real decoded size and uses it instead of the
estimate. A refused decode runs on to its end, retaining nothing, only when some size of the
fill was still an estimate; if every size was already measured it stops at the first
refusal. Measured sizes are kept in their own table, which does not decay with the access
counts and is bounded (the least recently measured is forgotten), so a wrong estimate costs
at most one decode per column while its measured size is held. An admitted fill holds its
room until its columns are stored, and the room shrinks as each column is stored; a fill
that fails or is cancelled returns all of it. The part of a grant a fill has already charged
to the pool is counted once. Concurrent fills never share free space, and a column that
turns out larger than estimated can only take room that was not granted to another fill. Access counts include misses, are kept for columns that are not cached, and are
halved periodically so old popularity decays. A scan larger than the cache therefore keeps
a stable subset instead of decoding and discarding the whole table on every run, and a
newly hot table displaces entries nobody reads any more.

Caching is enabled by default. `--column-cache-size auto` (also
`FLAREDB_COLUMN_CACHE_SIZE=auto`) sets the retention ceiling to the shared
memory limit. Cached data borrows otherwise unused managed memory; query
reservations can reclaim it. `--column-cache-size 0` disables retention. An
explicit ceiling such as `2G` must fit within `--memory-limit`. The existing
memory limit defaults to 75% of detected system/container memory. If detection
is unavailable, specify the memory limit explicitly to use caching.

Cached arrays are immutable, zero-copy Arrow buffers. Memory charges follow the
backing buffers, including slices, nested arrays and null buffers. Removing a
cache entry releases its ownership; buffers held by a running query remain
charged until their last tracked reference is dropped. Eviction cannot reclaim
those pinned buffers immediately. Native cached scans pin only the emitted batch;
future batches remain cache-owned and reclaimable. If eviction removes future
columns, the scan resumes its ordered reader after the rows already emitted,
checking file identity before continuation.

Cold fills reserve memory incrementally before retaining each decoded batch.
Fill concurrency is bounded. Admission checks that the decoded columns fit the
retention budget and that, beside them, the pool keeps what the Parquet decoders
need: the largest row group the fill reads, or, once scans have run, the most
the decoders have held at once, measured without what they hold at this instant
so the decision does not depend on how busy they are. Without that room a full
cache makes every later fetch evict the columns it holds, and the next scan
decodes them again. That room is not part of the grant and is never retained. If
complete-file caching cannot be admitted, the native scan uses its streaming
reader without retaining the partial fill. Actual storage or decoding errors
remain errors. Cancellation and failed fills release their reservations.
Predicates, row selections and other selective scan paths continue to use their
selective readers.

Every Parquet scan path reserves what its decoder holds from storage from the
query runtime's pool, whether or not anything is cached (so also with
`--column-cache-size 0`): native segments, filtered scans, cache fills, sort
pushdown and foreign Iceberg scans. Each scan stream (partition) has one
reservation. It only grows, to the most the stream has held at once, and is
released once when the stream ends, as a sort keeps its merge reservation: a scan
that gave room back between row groups would hand it to a spilling operator in
another partition and could not get it back. Every reader of the stream shares it
(consecutive files; for an Iceberg scan the data file, its delete files and the
raw cached read). What a reader holds is the row group it is working on: a
filtered scan fetches the predicate columns of a row group first and the rest
later and keeps both, so a fetch for the same row group adds to it and a fetch
for another row group replaces it. The size is reserved before the bytes are
read, so a partial read never holds memory. The reservation does not follow the
buffers handed downstream: a batch of view-type columns may keep page buffers
alive, and whoever keeps such a batch (a sort, an aggregate, the cache)
accounts for it, so the same bytes are not reserved twice. A fetch larger than
the whole pool limit fails at once and evicts nothing. One that does not fit
reclaims idle cached columns first and, if it still does not fit, fails the
query with DataFusion's resources-exhausted error naming the bytes wanted, the
pool size and `--memory-limit`. A decoder refusal fails the query; it never
falls back to streaming the file uncached.

The writer engine installs the memory policy. Legacy local
aggregation contexts inherit the worker runtime or the shared pool; they do not
create an independent query-memory budget.

Storage owns immutable data identity, buffer accounting and the admission and eviction policy above. The
worker-local memory policy arbitrates reservations; DataFusion operators own
local execution and spilling. Cluster scheduling and network exchanges do not
belong to either layer.

This is a shared budget for managed query reservations, decoded columns and the
Parquet decoder's buffered row groups, not a process RSS cap. Allocations
outside DataFusion's reservation APIs, ingestion and other index caches also
consume memory; the default 75% limit leaves the rest of the container for the
process, batches held downstream and allocator overhead. The DataFusion trait
includes infallible reservations; those can exceed the limit when pinned or
other non-reclaimable memory prevents eviction. Checked operator reservations,
cache fills and streaming decoder ranges enforce admission against the shared
limit.

The current validation and observed timings on the frozen 20-million-row
Arcstream dataset are in [the shared-memory benchmark report](archive/benchmarks/fla18-shared-memory-cache.md).
All 24 decoded-cache and pressure integration tests passed, including a real
near-full warm aggregation. The 512 MiB NAS trial completed correctly, stayed
within tracked reservations and evicted all retained entries under query pressure.
RSS exceeded that managed limit, as expected from allocations outside this pool.
Timing comparisons include recorded background activity and control drift.
