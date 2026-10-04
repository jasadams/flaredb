# Shared scan provider comparison (FLA-134)

## Scope and reproducibility

This comparison uses the frozen `fla18-nas-snapshot`: 20 immutable Parquet
objects, 20 million rows, and 1,127,540,564 data bytes. Local SHA-256 hashes and
the original NAS object sizes/ETags are verified before measurement; each
remote case repeats the object identity check. The runner preserves its exact
source, workload files, manifests, commands, binary hashes, raw results,
request ledger, process activity, and sampled memory in the measurement
directory.

The baseline is commit `246df3ab7689ded30ce8777146b842af31d8f519` with only the
identical benchmark harness backported. The harness SHA-256 is
`1df4173c7dd0e1622fee4473ca5c88945e386a29b59c21ce8e63c8a0820ebe31`.
The frozen baseline executable SHA-256 is
`696505dc305c67a35faf03fe7c0159deef02a76c1c5006a542f6d1522d2aadd9`.
The final candidate-v3 executable SHA-256 is
`a0e5a618bb18dfa1a64e6c66ab2d35116c02797fee52c02cb8dc7e28c0f7949a` and its staged source-diff SHA-256 is
`e995102820e2f01b0cbfac8d529de1db1329f6301109ff4f064e3b8d278e2d87`. All 331 source inventory paths match the
frozen build; this benchmark report is a later documentation-only addition.
The build/freeze receipt records actual Cargo exit 0 and a retained queue slot.

Both optimized executables use this Cargo recipe through the shared build queue:

```sh
scripts/dev-build cargo build --release --locked --bin column_cache_bench \
  --target-dir /home/jason/repos/rust-olap/target -j2
```

The candidate wrapper retains the build slot across Cargo completion, an actual
exit/source/artifact receipt, and freezing the executable. The freezer rejects
a missing slot, failed build, changed source, or mismatched executable. The
wrapper, receipt, log, diff, source inventory and toolchain are preserved with
the candidate. This prevents another queued build replacing the shared artifact
between compilation and freezing.

Cases run sequentially: baseline, candidate, then baseline repeat for SQL,
native fallback, and native indexed modes. Affinity is CPUs 0–7, with four
Tokio workers, scan concurrency four, an 8 GiB configured DataFusion/decoded-cache memory pool,
and six executions per query. The first execution and median of the five
warm executions are reported separately. Later queries can reuse columns
and indexes from earlier queries in the same process. OS and NAS caches are
not flushed; these are first-query measurements, not a cold-storage claim.

SQL mode exercises the native SegmentTable scan provider directly, including
grouping, distinct count, a selective aggregate, selective ordered rows, and
ordered row projection. It does not measure the complete server or its outer
SegmentQueryExec planner. Segment modes measure actual `ParquetSegment::query_async` calls followed by
shared reaggregation; they do not measure outer batched admission/planning latency.
The fallback produces typed Arrow batches through the shared native provider.
For the Segment query entry point: indexed mode requires genuine specialized index evidence, and
fallback mode requires raw scan evidence. Both include grouped count,
grouped HLL, and a selective grouped count. Complete canonical result schemas
and row multisets must match the baseline, including both baseline repeats.
The harness sorts canonical rows; it does not compare ORDER BY sequence.
Ordering correctness is covered separately by behavioral integration tests.
The star-tree index cache is unbounded in this harness; index preparation and
CPU aggregation allocations are outside the configured pool. Whole-process
RSS includes those allocations.

NAS IO is measured through the same local HTTP proxy for every remote case.
It preserves the signed Host header and records response payload bytes,
request ranges, response statuses, and timing without recording credentials.
Per-query IO attributes a request to the sample in which it started; the
request may finish later. Preparation and protocol overhead are excluded.
Index artifacts are prepared from the frozen local files and read locally:
zero NAS bytes for indexed execution does not mean zero storage IO.

Peak memory is whole-process RSS sampled every 100 ms, including input and
index preparation, rather than a per-query allocator peak. Other processes'
CPU counters and process start times are observed every 100 ms and accumulated
over five-second intervals, with a final partial interval. New-process CPU
since birth is included; exited processes retain their latest observed counters.
Uncertain prior counters fail the quiet gate. Work starting and exiting entirely
between observations remains unobserved. Samples include total competing CPU, any process using at least
10% of one core, and the runner/proxy's CPU cost separately; compilers are
checked every 100 ms. Compiler overlap invalidates a
timing run, even if its result comparison succeeds. A quiet host claim also
requires checking the recorded service activity.

Before the final comparison, the runner declares a sampled quiet-host gate:
no compiler overlap, at most 50% of one core of aggregate competing work on
this four-core host, and no individual competing process using 10% of one
core. Runner/proxy CPU is reported separately. All samples in a case must
meet that gate; each case records its verdict, and timing ratios require a
complete quiet baseline/candidate/baseline-repeat bracket. This establishes
sampled host activity, rather than exclusive ownership of the machine.

## Final diagnostic evidence and acceptance status

The final artifact directory is
`/home/jason/flaredb-bench/fla134-nas-comparison-v7`. Its `ledger.json` preserves
all nine exact commands, binary hashes, input validation and host activity;
`summary.json` preserves all first/warm observations; each case has raw result
JSON and a `*-nas-requests.json` ledger. `source-*` copies preserve the runner,
summarizer, quiet gate, cases, workloads and dataset provenance. Candidate build
receipts and all frozen source hashes are copied into the same directory.

The strict v6 runner exited 1 at compiler preflight and ran no cases
(`fla134-nas-comparison-v6/attempt-status.json`). The reviewed diagnostic-only
v7 runner exited 0, all nine harness cases exited 0, and the summarizer exited 0.
Full canonical schemas and row multisets match candidate and baseline repeat
against the baseline for all five SQL and three fallback/indexed queries.
This was independently checked from complete raw `result` values, beyond hashes.
The quiet-contract validator exited 1: diagnostic mode permanently disqualifies
performance acceptance, and concurrent compilers/services also failed the host
gate. All accepted timing ratios are suppressed. The quiet NAS acceptance
criterion is **unsatisfied**, tracked by **FLA-145**; successful correctness and
metered IO do not turn these diagnostic timings into an accepted speedup.

To reproduce the actual collection and validation recipes (new output directory
required; preserve the copied source and workload fingerprints):

```sh
python3 /tmp/fla134-measure.py --diagnostics-only \
  --cases /tmp/fla134-cases-v3-sql-first.json \
  --output-dir /home/jason/flaredb-bench/fla134-nas-comparison-v7
python3 /tmp/fla134-summarize.py /home/jason/flaredb-bench/fla134-nas-comparison-v7
python3 /tmp/fla134-quiet-contract.py /home/jason/flaredb-bench/fla134-nas-comparison-v7
```

FLA-145 requires a fresh strict run **without** `--diagnostics-only`, on the same
verified input and identical baseline/candidate/baseline-repeat recipe after
unrelated compilers and service work have ceased. It requires the declared
sampled quiet gates, complete correctness comparison, retained provenance and
regression investigation. No unrelated service was stopped, and no attempt is
reclassified as quiet after observing its results. Earlier partial/contended
runs remain in their original directories rather than being overwritten.

## Metered NAS payload

Values below are response payload MiB (2^20 bytes), first execution / median of
five warm executions. They remain diagnostic measurements under the recorded
nonquiet host; payload equality or an identified byte-range difference does not
establish a latency improvement. Requests are attributed by initiation time.

| Mode / query | Baseline first / warm MiB | Candidate first / warm MiB | Baseline repeat first / warm MiB |
| --- | ---: | ---: | ---: |
| sql / `fallback_group_count` | 5.16 / 0.00 | 5.16 / 0.00 | 5.16 / 0.00 |
| sql / `fallback_distinct` | 57.09 / 0.00 | 57.01 / 0.00 | 57.09 / 0.00 |
| sql / `selective_aggregate` | 62.57 / 12.47 | 21.77 / 12.47 | 63.00 / 12.47 |
| sql / `selective_rows` | 734.49 / 734.24 | 732.72 / 733.22 | 733.73 / 734.24 |
| sql / `row_returning_sql` | 321.57 / 321.57 | 321.57 / 321.57 | 321.57 / 321.57 |
| fallback / `browser_counts` | 5.25 / 0.00 | 5.16 / 0.00 | 5.25 / 0.00 |
| fallback / `browser_hll_sessions` | 49.82 / 0.00 | 49.74 / 0.00 | 49.82 / 0.00 |
| fallback / `tenant_browser_counts` | 7.48 / 0.00 | 7.40 / 0.00 | 7.48 / 0.00 |
| indexed / `browser_counts` | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 |
| indexed / `browser_hll_sessions` | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 |
| indexed / `tenant_browser_counts` | 0.00 / 0.00 | 0.00 / 0.00 | 0.00 / 0.00 |

The table reports medians, not identical per-sample IO. For example, candidate
`row_returning_sql` has 337,192,730 response bytes in every window, while some
baseline and repeat windows have 295,044,915 bytes; all three displayed warm
medians are 337,192,730 bytes. `selective_rows` windows also vary. The raw request
ledgers retain those differences, including attribution by request initiation:
a request can finish outside the window in which its bytes are counted. These
nonquiet observations do not establish a causal IO or latency interpretation.

All indexed query windows transfer zero NAS payload bytes. Actual path receipts
show 20 star-tree cache entries, 20 loads total and 20,988,340 resident index bytes;
subsequent queries reuse those entries. Decoded entries/hits/misses stay zero.
Artifacts are local: these receipts prove genuine star-tree use, not zero local
IO. Fallback artifacts have no indexes, no star-tree loads/entries, and execute
actual async raw scans. Candidate fallback cache finishes with 60 whole physical
column entries, 60 misses, 660 hits, zero evictions and 60 million decoded
column-rows; the selective query's warm reads reuse those unfiltered columns.

The earlier selective-fallback regressions have concrete range explanations.
The v1 candidate loaded unrelated Bloom columns and disabled complete-column reuse
with pushed predicates (61.63 MiB first / 12.47 MiB warm). Predicate-requested,
conservative Bloom coverage and complete-column aggregation policy repaired that
behavior. The remaining v4 overhead was exactly **8,948,686 bytes**: 8,859,829 bytes
of all-column page-index blocks across 20 files plus 88,857 bytes of repeated
8-byte tails/footers. The frozen `tenant_id` column has no Bloom; those reads were
page indexes, not requested Bloom payload. Footer-only pruning/decoded fills,
generation/options-qualified metadata reuse and explicit selected-reader index
coverage remove that overhead. Final fallback tenant payload is 7,755,017 bytes
versus baseline 7,843,874; both warm payloads are zero. Extra zero-payload HEAD
requests remain as actual-generation validation overhead, not transferred data.

The SQL selective aggregate's first payload is 21.77 MiB versus baseline
62.57 MiB and repeat 63.00 MiB; all warm payloads remain 12.47 MiB. This SQL path
keeps selective Parquet pushdown; it does not use the aggregation complete-column
policy. Candidate planning avoids unrelated Bloom loads and reuses qualified
footer/index metadata, while warm selective data pages still require reads.
Ordinary selective row SQL and ordered row projection return equal schemas and
row multisets; the artifact comparison does not prove ORDER BY output sequence.

## Nonquiet latency and whole-process RSS observations

Every latency and sampled RSS value in this section is **diagnostic/nonquiet**.
They are absolute observations, with no accepted ratios or speedup claims. Each
latency cell is first milliseconds / median of five warm milliseconds.

| Mode / query | Baseline first / warm ms | Candidate first / warm ms | Baseline repeat first / warm ms |
| --- | ---: | ---: | ---: |
| sql / `fallback_group_count` | 681.962 / 301.158 | 496.537 / 193.195 | 504.268 / 290.422 |
| sql / `fallback_distinct` | 2562.616 / 1017.051 | 1864.824 / 667.341 | 2354.519 / 999.696 |
| sql / `selective_aggregate` | 1942.046 / 1091.422 | 932.060 / 711.906 | 1552.879 / 833.726 |
| sql / `selective_rows` | 7972.128 / 7048.593 | 6871.596 / 6913.821 | 6847.828 / 6886.860 |
| sql / `row_returning_sql` | 2954.495 / 2930.363 | 3893.871 / 2993.619 | 2928.593 / 2922.277 |
| fallback / `browser_counts` | 1140.833 / 291.158 | 825.562 / 282.992 | 1533.829 / 394.143 |
| fallback / `browser_hll_sessions` | 6255.679 / 6654.462 | 7697.816 / 6377.681 | 7847.536 / 3966.576 |
| fallback / `tenant_browser_counts` | 1680.466 / 571.453 | 488.655 / 233.220 | 1071.989 / 328.175 |
| indexed / `browser_counts` | 0.734 / 0.119 | 2.336 / 0.659 | 0.702 / 0.104 |
| indexed / `browser_hll_sessions` | 0.496 / 0.166 | 1.423 / 1.380 | 0.535 / 0.150 |
| indexed / `tenant_browser_counts` | 0.278 / 0.158 | 0.713 / 0.781 | 0.334 / 0.156 |

Sampled whole-process RSS below includes preparation and index allocations. The
8 GiB limit applies to the configured DataFusion/decoded-cache pool, not every
preparation allocation or the unbounded star-tree cache. These nonquiet samples
are not per-query peaks or evidence of lower query memory requirements.

| Mode | Baseline peak RSS MiB | Candidate peak RSS MiB | Baseline repeat peak RSS MiB |
| --- | ---: | ---: | ---: |
| sql | 1801.19 | 1755.80 | 1822.93 |
| fallback | 1313.00 | 1327.93 | 1313.41 |
| indexed | 1007.28 | 1010.94 | 1012.10 |

### Bounded indexed-path explanation

Candidate indexed warm observations (0.659, 1.380 and 0.781 ms) exceed the baseline
and repeat observations in this nonquiet run. Source inspection identifies added
correctness work, but does not attribute an exact fraction of those timings to it.
The identical harness invokes `ParquetSegment::query_async` for each of 20 segments.
Baseline runs star-tree work inline; candidate clones each request/segment and
submits finite work with `spawn_blocking`, keeping synchronous filesystem/index
operations off the async runtime. Each call validates retained sidecar-directory
identity and visibility under the storage replacement barrier, then obtains an
index whose cache hit validates its actual file generation. This prevents an old
snapshot from silently consuming replacement sidecars. Traversal and aggregation
run after the barrier is released. Warm cache receipts show no repeated index
loads, decoded fills or NAS reads.

This indexed harness does **not** include outer `SegmentQueryExec` raw fallback
admission, scan-context construction or DataFusion runtime creation on its genuine
star-tree path. Those costs must not be used to explain this measured interval.
The added dispatch, validity/generation checks and lock acquisition are visible
in source; scheduling and competing host work also affect sub-millisecond samples.
A bounded follow-up optimization candidate is the repeated `fstat` of the retained
sidecar directory handle: on Unix its captured device/inode remain stable while
that handle pins the inode. Reusing that captured identity could avoid one syscall,
but must preserve current-path validation, cross-platform semantics, replacement
barriers and late-fill tests. No duplicate physical scan/context was found, and no
such optimization or removal of correctness checks was applied based on noisy data.
FLA-145 requires a quiet rerun and profiling before deciding whether this remains
a material indexed regression and before accepting any optimization claim.

## Remaining acceptance boundaries

Production-entry-point regressions cover process-local retention, DROP,
replacement, compaction, cache eviction, resumed scans and completion/cancellation.
Cross-process readers/read replicas and external Iceberg catalog garbage
collection still need the shared lifetime policy in **FLA-143**. This benchmark
proves neither that unfulfilled lifetime criterion nor delete/snapshot correctness;
those adapter semantics are covered by the separate behavioral fixtures.

**FLA-145** retains the unfulfilled quiet NAS performance acceptance and the precise
frozen rerun recipe. **FLA-140** retains independently reproduced native test/example
strict-lint debt; **FLA-144** retains independently reproduced pinned upstream
production/test strict-lint debt. Native production and changed-target strict checks pass,
and broad candidate-versus-clean-baseline lint comparison has zero introduced
diagnostics. This report does not recast either baseline lint failure as a clean
full test-lint gate or claim a PR CI workflow that this repository does not have.
