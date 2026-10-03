# FLA-18: default-on decoded cache with shared query memory

The cache now defaults to `auto`: it can borrow the existing worker memory limit,
and query reservations reclaim idle LRU columns. The writer, read replica and
legacy aggregation contexts share the policy. Charges follow Arrow backing
buffers, including slices held after eviction. Scans pin only the current batch;
future cached batches remain reclaimable. `--column-cache-size 0` opts out.
The existing automatic worker limit is 75% of detected host/container memory.

On the frozen 20-million-row Arcstream dataset, the three reused-column queries
showed **1.67–2.06x NAS warm speedups** and **1.10–1.46x local speedups**.
Their warm scans read zero Parquet bytes. The 512MiB trial completed correctly,
stayed below its managed reservation limit, and relinquished all retained cache
entries under query pressure. This validates memory reclamation as well as reuse.

**Timing qualification:** compilation was excluded and monitored, but background
Arroyo activity remained throughout; the machine was not fully idle. The ratios
below compare surrounding controls under the recorded load. They are observed,
workload-specific measurements, not noise-free estimates or confidence intervals.

## Verification and artifacts

- Full library: 1,131 passed, one existing ignored test. Main binary: 69 passed.
- Decoded-cache SQL/IO/lifecycle tests: 16 passed. Shared-memory pressure,
  concurrency, cancellation/error and pinned-buffer tests: 8 passed.
- Tests assert actual cache hits/IO, query-memory reclamation, typed Arrow
  preservation, ordered continuation, upsert visibility and replacement identity.
- Formatting, tests/binaries release frontend checking and final targeted release
  Clippy passed with zero warnings. Repository-wide integration/CI and the complete
  test/example lint backlog are not claimed; that backlog is FLA-140.
- First library run exposed three earlier CSV numeric-string cleanup errors.
  Restoring only those three string values made the full library rerun pass;
  assertions and lint policies were preserved.
- Final normal production build: 4m 19s, optimized release, non-test feature graph.
  Current clang/mold linker configuration, Rust 1.98, DataFusion 55.1, Arrow/Parquet 59.3.
  Release optimization is unchanged from the frozen original baseline.
- Frozen final artifacts/source/build/validation evidence:
  `/home/jason/flaredb-bench/fla18-nas-snapshot/shared-memory-final/`.
  Benchmark SHA-256: `181f2ed9679319205cd7615c69502d20f218f1d371f7f4067c2fbf45fb9862a3`.
  Database SHA-256: `735d4e6215076ba8e882dfb28ef57601ad081723297b85e3dad453b5f9ed473c`.
  Sanitized database help confirms `[default: auto]`.
- Seven sequential runs; full result schemas/rows match both the original baseline
  and DuckDB. All 20 immutable files, provenance/workload/reference and binary
  hashes were checked. Dataset: 20M rows, 20 files, 1,127,540,564 Parquet bytes.
- Four DataFusion partitions, four Tokio workers, scan concurrency 4, affinity 0–7;
  one process-first execution then ten warm executions per query. Controls bracket
  default caching with the same 8 GiB query budget. First executions are not cold
  OS/NAS reads; input hashing and previous accesses warm storage caches.
- Raw results, sampler/commands, analysis and independent audit:
  `/home/jason/flaredb-bench/fla18-shared-memory-measurements-20261003T105923Z/`.
  Historical baseline and previous fixed-budget measurements remain unchanged.

## Observed timings and memory

| Storage | Query | Disabled before ms | Default ms | Disabled after ms | Speedup bracket | Warm hits/misses |
|---|---|---:|---:|---:|---:|---:|
| local | browser_counts | 149.17 | 123.69 | 151.78 | 1.21–1.23× | 200/0 |
| local | os_browser_counts | 401.33 | 274.24 | 397.15 | 1.45–1.46× | 400/0 |
| local | tenant_device_filtered | 573.67 | 440.57 | 507.33 | 1.15–1.30× | 0/0 |
| local | event_time_bounds | 63.53 | 24.87 | 81.43 | 2.55–3.27× | 0/0 |
| local | distinct_sessions | 516.29 | 468.10 | 526.06 | 1.10–1.12× | 400/0 |
| local | row_count_control | 1.17 | 0.57 | 0.57 | 1.00–2.05× | 0/0 |

local: sum of cache-hit query medians improves 1.24×; workload-specific.

| Storage | Query | Disabled before ms | Default ms | Disabled after ms | Speedup bracket | Warm hits/misses |
|---|---|---:|---:|---:|---:|---:|
| nas | browser_counts | 234.61 | 140.42 | 253.81 | 1.67–1.81× | 200/0 |
| nas | os_browser_counts | 612.00 | 314.84 | 574.74 | 1.83–1.94× | 400/0 |
| nas | tenant_device_filtered | 733.16 | 784.79 | 784.77 | 0.93–1.00× | 0/0 |
| nas | event_time_bounds | 282.62 | 129.83 | 255.76 | 1.97–2.18× | 0/0 |
| nas | distinct_sessions | 1052.00 | 551.83 | 1135.17 | 1.91–2.06× | 400/0 |
| nas | row_count_control | 0.64 | 0.63 | 0.59 | 0.93–1.01× | 0/0 |

nas: sum of cache-hit query medians improves 1.92×; workload-specific.


| Run | Shared limit MiB | Cache cap MiB | Final reserved MiB | Peak reserved MiB | Peak RSS MiB | Cache hits/misses/evictions |
|---|---:|---:|---:|---:|---:|---:|
| local-disabled-before | 8192.0 | 0.0 | 0.0 | 202.4 | 433.8 | 0/0/0 |
| local-default | 8192.0 | 8192.0 | 1503.9 | 1705.8 | 1814.4 | 1020/80/0 |
| local-disabled-after | 8192.0 | 0.0 | 0.0 | 202.7 | 445.0 | 0/0/0 |
| nas-disabled-before | 8192.0 | 0.0 | 0.0 | 178.8 | 384.3 | 0/0/0 |
| nas-default | 8192.0 | 8192.0 | 1503.9 | 1697.1 | 1783.4 | 1020/80/0 |
| nas-disabled-after | 8192.0 | 0.0 | 0.0 | 202.3 | 383.9 | 0/0/0 |
| nas-pressure-512m-default | 512.0 | 512.0 | 0.0 | 512.0 | 707.2 | 620/480/480 |

All loaded successful runs independently matched full original schemas/results and DuckDB rows.

MIN/MAX or filter gains without cache hits are not decoded-reuse gains. Control brackets are descriptive; total RSS includes allocations outside tracked reservations.

The 512 MiB pressure trial has no matching cache-disabled 512 MiB controls. It measures correctness, shared memory accounting and cache churn. Its latency versus the 8 GiB controls cannot isolate the cache effect because the query budget changes too.

## Interpretation and limits

The three queries with hits are browser counts, OS/browser counts and grouped
distinct-session counts. Their summed warm medians improve 1.24x locally and 1.92x
on NAS. This sum describes these three query families, not every query or an
end-to-end application speedup. Each normal default run retained about 1.47 GiB
across 80 columns, with 1020 hits/80 misses and no evictions.

MIN/MAX acceleration recorded zero cache hits/misses and still read Parquet.
It reflects changed file grouping/pruning behavior, not decoded reuse. COUNT is
metadata-only. The selective NAS filter also bypassed retention and was 0–7%
slower than its controls (784.79ms vs 733.16/784.77 ms); background activity/control
drift prevent a noise-free regression claim. Local no-hit timing improvements
are likewise not evidence of caching. Filling newly requested columns can be
slower than streaming, so these are warm reuse gains, not universal first-query
speedups.

In the 512 MiB pressure trial, the peak managed reservation was 536,870,728 bytes,
184 bytes below the configured limit. Every result remained correct; 480 evictions
left zero entries, zero retained bytes and zero final reservations. Queries thus
reclaimed cache memory instead of leaving an independent cache budget occupied.
Distinct-session scans reread/redecoded under pressure and warmed much slower;
this working set does not fit. The trial has no matched disabled 512 MiB controls,
so comparing its latency with 8 GiB controls cannot isolate a cache effect.

This is a limit on tracked query reservations and decoded backing buffers, not
on process RSS. The pressure trial's peak RSS was 707 MiB. Decoder/I/O buffers,
other index/ingestion allocations and allocator retention are outside this
accounting. DataFusion's infallible grow API can overcommit if non-reclaimable
buffers prevent eviction; all measured runs stayed within their tracked limits.
Evicting pinned buffers removes cache ownership but cannot free their live query
references; those remain charged until released.

Storage owns immutable identity, buffer lifetime and eviction; worker-local
execution owns operator reservations and spilling. No cluster coordination or
network exchange logic was added. Native/legacy provider consolidation and
query-scoped file leases/deferred deletion remain FLA-134; continuation rejects
changed or missing files instead of mixing versions.

See `docs/decoded-column-cache.md` for configuration and memory semantics. These
results replace the previous fixed-budget report as evidence for the revised
shared-memory/default-on implementation; previous numbers remain historical.

## Merge preparation

These timings describe the immutable measurement build identified above. The
merge branch additionally fixes complete local legacy aggregations to stream
through the cache-aware scan when the input exceeds the shared budget. It also
excludes the unrelated zone-map top-N optimizer present in the dirty measurement
checkout; none of this report's queries uses ORDER BY/LIMIT. The measured native
cache implementation is preserved. The frozen binaries and raw timings have not
been replaced or presented as measurements of the final merge artifact.

The merge branch includes the required DataFusion 55 / Arrow 59 / Iceberg API
migration and the requested build-queue/validation procedures. Repository-wide
test/example lint cleanup remains FLA-140. The repository has no pull-request CI
workflow; merge validation is local and independently reviewed.
