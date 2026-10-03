# Decoded column cache and query memory

The decoded Arrow column cache shares a worker-local memory pool with DataFusion
query operators. Its retention ceiling is a maximum, not a reserved slice of
memory. When a query reservation needs space, the pool evicts least-recently-used
cached columns before returning an allocation error that can trigger operator
spilling. Operators keep their existing fair spill allocation policy.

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
Fill concurrency is bounded. If complete-file caching cannot be admitted, the
native scan uses its streaming reader without retaining the partial fill. Actual
storage or decoding errors remain errors. Cancellation and failed fills release
their reservations. Predicates, row selections and other selective scan paths
continue to use their selective readers.

The writer and read-replica engines install the same memory policy. Legacy local
aggregation contexts inherit the worker runtime or the shared pool; they do not
create an independent query-memory budget.

Storage owns immutable data identity, buffer accounting and LRU retirement. The
worker-local memory policy arbitrates reservations; DataFusion operators own
local execution and spilling. Cluster scheduling and network exchanges do not
belong to either layer.

This is a shared budget for managed query reservations and decoded columns, not
a process RSS cap. Parquet decoder/I/O buffers, allocations outside DataFusion's
reservation APIs, ingestion and other index caches also consume memory. The
DataFusion trait includes infallible reservations; those can exceed the limit
when pinned or other non-reclaimable memory prevents eviction. Checked operator
reservations and cache fills enforce admission against the shared limit.

The current validation and observed timings on the frozen 20-million-row
Arcstream dataset are in [the shared-memory benchmark report](benchmarks/fla18-shared-memory-cache.md).
All 24 decoded-cache and pressure integration tests passed, including a real
near-full warm aggregation. The 512 MiB NAS trial completed correctly, stayed
within tracked reservations and evicted all retained entries under query pressure.
RSS exceeded that managed limit, as expected from allocations outside this pool.
Timing comparisons include recorded background activity and control drift.

The previous fixed-budget results in `benchmarks/results/fla18-column-cache.md`
remain historical; their frozen executable predates this shared-memory extension.
