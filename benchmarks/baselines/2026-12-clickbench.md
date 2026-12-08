# FlareDB ClickBench baseline: back-to-basics reset (FLA-218)

Per-query medians, p95s, run-to-run spread and `EXPLAIN` plans for the 43 ClickBench queries on
the 100 M-row `hits` table, recorded **before** the reset rebuilds the aggregate path (see
`docs/plans/2026-12-05-back-to-basics-design.md`). It supersedes the arcstream baseline
`2026-12-back-to-basics.md` (FLA-200), which stays as history. Every later phase repeats this
procedure on the same data and compares against the tables below.

## Read this first: what is broken or limited at this commit

- **9 of the 43 queries fail, and one returns a wrong answer.** Nothing was fixed or worked around.
  - **Q28, Q29 fail:** `octet_length("URL")` / `octet_length("Referer")`: *Function 'octet_length'
    requires String, but received Binary (BinaryView)*.
  - **Q37 to Q43 fail:** every one compares `"EventDate"` (a `UInt16` in the Parquet files) with a
    date string: *Cannot cast string '2013-07-01' to value of UInt16 type*. DataFusion's own
    ClickBench setup hides this behind a view that casts `EventDate` to a date; FlareDB has no
    views and the queries were run unchanged.
  - **Q20 returns a WRONG RESULT: 0 rows, plain DataFusion returns 4.** See "Q20: bloom filter
    false negative". Its 63 ms timing is the time of a wrong, pruned plan.
- **No star-tree index can be built on ClickBench at this commit.** Star-tree dimensions must be
  `Utf8`/`Utf8View` (`src/star_tree/dictionary.rs`, `collect_unique_values`). Every low-cardinality
  ClickBench column is an integer and every string column loads as `BinaryView`, so no dimension
  is usable. `.index hits set '<config>'` accepts the config, but the build job fails per segment
  with `dimension column 'AdvEngineID' in batch 0 has unsupported type Int16 (expected Utf8 or
  Utf8View)` (tested on `hits_0.parquet` with the config
  `benchmarks/clickbench/hits-star-tree.json`). So **this baseline has no star-tree, and no query is
  served by an index.** If integer dimensions are added later, load again with that config (the
  JSON is committed) and re-run; the load script takes `--index-file`.
- **Text columns are binary.** ClickBench's Parquet stores `Title`, `URL`, `SearchPhrase` and the
  other text columns as BINARY without a UTF8 annotation. FlareDB loads them as `BinaryView` and has
  no `binary_as_string` setting (DataFusion's ClickBench runs set
  `datafusion.execution.parquet.binary_as_string = true`). `LIKE`, `<> ''`, `GROUP BY` and
  `ORDER BY` work on them and the JSON output shows them as text; string functions such as
  `octet_length` do not (Q28, Q29).
- **Only the bloom filter is visible in any plan, and it is wrong.** Bloom filters on `UserID`,
  `URLHash`, `RefererHash` and an inverted index on `CounterID` are set (below). The only query that
  uses one is Q20 (`EmptyExec`: all files pruned). The queries that filter on `CounterID`,
  `URLHash` or `RefererHash` (Q37 to Q43) fail before planning finishes.
- **Everything is a full scan.** Every successful query is a `DataSourceExec` over all 100 files
  (`LeaseExec: files=100`) except Q20. There is no `SegmentQueryExec`.
- **The server timeout was raised.** `--query-timeout-secs 300` and `--reader-lifetime-max-secs 300`
  (default 30 s each; the reader policy is stored in the catalog when the table is first created,
  so it has to be given at load time too). No query came near 30 s: the slowest, Q24, is about 9 to
  10.6 s.
- **Run 2 is steadily slower than run 1, and the cause is unexplained.** In the N = 20 pair, 33 of
  the 34 successful queries are slower in run 2: geometric mean +9.2%, 23 queries more than 5%,
  15 more than 10%, worst Q21 +22% (Q24 9.0 s then 10.6 s; Q33 6.8 s then 8.2 s). Within a run, later
  repetitions are no slower than earlier ones, so the shift happened between the two runs (same
  server process, no restart). The N = 3 pair shows no such pattern. The spread column therefore
  understates the real run-to-run difference. **How to compare:** compare a later phase's run 1
  with this run 1 (and run 2 with run 2), never across; treat a difference of less than about 10%
  as inconclusive, not as noise and not as a win or a loss.
- **Binary strings are decoded for the correctness check:** DataFusion prints binary as hex; the
  checker decodes the hex before comparing, so text compares equal.

## Environment

| | |
|---|---|
| FlareDB commit | `9111a5abaa6c443dc7eb242313a0d38bf98faa82` (FLA-200 baseline PR #143). Same `src/` as `088a46e`; predates every Phase 1 change. |
| Build | built in a detached checkout: `git worktree add --detach <dir> 9111a5a`, then `scripts/dev-build cargo build --release --locked` (rustc 1.100.0, aarch64-apple-darwin; 23 min). The binary is `target/release/rust-olap`. |
| CPU | Apple M1 Max, 10 cores (10 physical) |
| RAM | 32 GiB |
| OS | macOS 27.2.1 (build 26B131), Darwin 27.2.0 |
| FlareDB process | native on macOS, not niced, localhost HTTP, one start for both runs, no restart in between |
| Memory flags | `--memory-envelope 24G --memory-ingestion 12G --memory-limit 18G` (mandatory on macOS) |
| Load time and memory | 100 `.load`s took 244 s (about 2.4 s each); FlareDB peak RSS 4.1 GB while loading; about 5 GB resident when serving |
| Data on disk | 37 GB `flaredb-fla218` (Parquet 14 GB as downloaded; FlareDB rewrites each file and adds the bloom and inverted indexes) |
| Datafusion-cli | 55.1.0 (the repo's DataFusion version), `cargo install datafusion-cli --version 55.1.0 --locked` |
| Run dates (UTC) | 2026-12-08: N=3 pair 11:00 to 11:06; N=20 run 1 11:06 to 11:24; N=20 run 2 11:24 to 11:43 |
| Quiet machine | **Yes.** The coordinator held every other worker's cargo builds for the whole timed window; no cargo, rustc, datafusion-cli or other benchmark process of mine ran; before starting I waited until the server showed 0% CPU for 70 s (an earlier 98% was a stray scratch REPL process of mine, which I killed). A browser and the usual desktop processes were running. |

## Dataset

| | |
|---|---|
| Source | ClickBench `hits`, the 100 partitioned files `https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{0..99}.parquet` (Snappy, about 1 M rows each, 14 GB). Each file's size was checked against the server's `Content-Length` before loading. |
| Rows and segments | **99,997,497 rows in 100 segments** (one `.load` per file, one segment each) |
| Queries | DataFusion's ClickBench `queries.sql` (43 queries, one per line), unchanged. ClickBench's own results page: https://benchmark.clickhouse.com/ (comparison with other engines is out of scope here). |

```bash
# Fetch the 100 files, then check each size against the server's Content-Length
mkdir -p ~/datasets/clickbench/partitioned && cd ~/datasets/clickbench/partitioned
seq 0 99 | xargs -P 8 -I{} curl -sSfL -C - -o hits_{}.parquet https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{}.parquet
for i in $(seq 0 99); do
  cl=$(curl -sI https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_$i.parquet | tr -d '\r' | awk 'tolower($1)=="content-length:"{print $2}')
  [ "$cl" = "$(stat -f %z hits_$i.parquet)" ] || echo "SIZE MISMATCH hits_$i"   # macOS stat; Linux: stat -c %s
done
# The queries, from a pinned ClickBench commit (DataFusion's 43 queries, one per line)
curl -sSfL -o ~/datasets/clickbench/queries.sql https://raw.githubusercontent.com/ClickHouse/ClickBench/cb6cabfacee7b6b389b8c7d82964e253c84964a6/datafusion/queries.sql
shasum -a 256 ~/datasets/clickbench/queries.sql   # 7dfe5506deaf23e885492745a1533c1337f00d6cf07e3e5793bef20195299673
```

## Frozen index configuration

Set at table creation, so every segment gets it (`benchmarks/clickbench/hits-table.json`, which
also holds the table schema as FlareDB 9111a5a reads `hits_0.parquet`):

| Index | Columns | Why | Queries that could use it |
|---|---|---|---|
| Bloom (fpp 0.01) | `UserID`, `URLHash`, `RefererHash` | equality filters: Q20 (`UserID = ...`), Q40, Q41 (`URLHash =`, `RefererHash =`) | Q20 uses it (and is wrong); Q40 and Q41 fail before planning ends |
| Inverted | `CounterID` | `CounterID = 62` in Q37 to Q43 | none run (Q37 to Q43 fail) |
| Star-tree | **none possible** (see above); attempted `benchmarks/clickbench/hits-star-tree.json`: dims `AdvEngineID, SearchEngineID, IsRefresh, DontCountHits, CounterID, RegionID`; metrics COUNT(*), SUM(AdvEngineID, ResolutionWidth, IsRefresh, UserID), HLL(UserID), MIN/MAX(EventDate). Chosen from the GROUP BY and aggregate columns of Q1 to Q10 and Q37 to Q43. | | expected to serve Q1 to Q10 had it built; it does not build |

## Exact commands

```bash
# 1. Binary (detached checkout, so main moving does not matter)
git worktree add --detach ~/datasets/clickbench/build-9111a5a 9111a5a
(cd ~/datasets/clickbench/build-9111a5a && scripts/dev-build cargo build --release --locked)
mkdir -p ~/datasets/clickbench/bin
cp ~/datasets/clickbench/build-9111a5a/target/release/rust-olap ~/datasets/clickbench/bin/rust-olap-9111a5a

# 2. Load: 100 REPL `.load`s through a pseudo-terminal (the REPL only starts on a terminal)
python3 benchmarks/clickbench_load.py \
  --binary ~/datasets/clickbench/bin/rust-olap-9111a5a \
  --data-dir ~/datasets/clickbench/flaredb-fla218 \
  --parquet-dir ~/datasets/clickbench/partitioned \
  --table-config benchmarks/clickbench/hits-table.json --files 100 \
  -- --query-timeout-secs 300 --reader-lifetime-max-secs 300 \
     --memory-envelope 24G --memory-ingestion 12G --memory-limit 18G
# (a star-tree run would add: --index-file benchmarks/clickbench/hits-star-tree.json)

# 3. Serve (server mode, stdin not a terminal)
cd ~/datasets/clickbench && ./bin/rust-olap-9111a5a --data-dir flaredb-fla218 --http 127.0.0.1:28099 \
  --query-timeout-secs 300 --reader-lifetime-max-secs 300 \
  --memory-envelope 24G --memory-ingestion 12G --memory-limit 18G </dev/null

# 4. EXPLAIN only (plans, no timing), then the timed runs, back to back with no restart.
#    The N = 3 pair first (ClickBench convention), then the N = 20 pair.
Q=~/datasets/clickbench/queries.sql; O=benchmarks/baselines/2026-12-clickbench-data   # any output dir
benchmarks/clickbench_benchmark.sh --queries $Q --explain-only --out $O/explain
benchmarks/clickbench_benchmark.sh --queries $Q --runs 3  --out $O/run1
benchmarks/clickbench_benchmark.sh --queries $Q --runs 3  --out $O/run2
benchmarks/clickbench_benchmark.sh --queries $Q --runs 20 --out $O/n20-run1
benchmarks/clickbench_benchmark.sh --queries $Q --runs 20 --out $O/n20-run2
benchmarks/baseline_report.sh $O/n20-run1-flaredb.tsv $O/n20-run2-flaredb.tsv

# 5. Correctness check against plain DataFusion over the same Parquet files
cargo install datafusion-cli --version 55.1.0 --locked --root ~/datasets/clickbench/dfcli
python3 benchmarks/clickbench_check.py --queries $Q \
  --parquet-dir ~/datasets/clickbench/partitioned \
  --datafusion-cli ~/datasets/clickbench/dfcli/bin/datafusion-cli \
  1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 19 20 21 22 25 26 30 28 37
```

The timings are wall-clock `curl` time over HTTP including JSON encoding. N = 20 timed requests
per query per run (the first of the 20 is the cold one; the full run takes about 18 minutes, the
whole benchmark about 40). The median is element 11 of the 20 sorted times; the p95 is the 19th.
The spread is the larger run median minus the smaller, in ms and as a percentage of the smaller.

## Per-query results (N = 20 per run, two runs)

Times in ms. "Rows" is the row count of the result. FAIL = HTTP 400 on every request.

| # | Run 1 median | Run 2 median | Run 1 p95 | Run 2 p95 | Spread (ms) | Spread (%) | Status | Rows |
|---|---:|---:|---:|---:|---:|---:|---|---:|
| Q01 | 78.4 | 79.2 | 85.2 | 82.4 | 0.8 | 1.0% | OK | 1 |
| Q02 | 76.5 | 78.5 | 85.1 | 83.1 | 2.1 | 2.7% | OK | 1 |
| Q03 | 138.2 | 139.7 | 161.1 | 147.5 | 1.5 | 1.1% | OK | 1 |
| Q04 | 121.0 | 116.7 | 123.1 | 168.6 | 4.4 | 3.8% | OK | 1 |
| Q05 | 447.7 | 483.8 | 520.8 | 587.8 | 36.1 | 8.1% | OK | 1 |
| Q06 | 392.7 | 431.6 | 459.0 | 494.7 | 38.9 | 9.9% | OK | 1 |
| Q07 | 108.7 | 112.4 | 120.2 | 121.9 | 3.7 | 3.4% | OK | 1 |
| Q08 | 77.4 | 78.8 | 79.2 | 82.2 | 1.4 | 1.9% | OK | 18 |
| Q09 | 576.4 | 627.0 | 636.1 | 696.1 | 50.6 | 8.8% | OK | 10 |
| Q10 | 631.6 | 684.8 | 682.9 | 777.5 | 53.1 | 8.4% | OK | 10 |
| Q11 | 183.2 | 195.8 | 201.6 | 226.4 | 12.6 | 6.9% | OK | 10 |
| Q12 | 212.2 | 230.7 | 222.7 | 299.4 | 18.5 | 8.7% | OK | 10 |
| Q13 | 402.2 | 446.2 | 427.0 | 508.6 | 44.0 | 10.9% | OK | 10 |
| Q14 | 605.4 | 679.7 | 645.9 | 734.6 | 74.4 | 12.3% | OK | 10 |
| Q15 | 419.3 | 468.2 | 436.2 | 494.1 | 48.9 | 11.7% | OK | 10 |
| Q16 | 508.0 | 581.8 | 577.6 | 647.7 | 73.9 | 14.5% | OK | 10 |
| Q17 | 981.5 | 1,075.8 | 1,451.1 | 1,374.9 | 94.3 | 9.6% | OK | 10 |
| Q18 | 919.7 | 1,078.6 | 1,024.0 | 1,287.6 | 158.9 | 17.3% | OK | 10 |
| Q19 | 3,456.7 | 3,990.2 | 4,096.1 | 4,274.1 | 533.5 | 15.4% | OK | 10 |
| Q20 | 62.8 | 66.2 | 64.8 | 70.4 | 3.4 | 5.4% | WRONG RESULT (0 rows, DataFusion: 4) | 0 |
| Q21 | 1,238.3 | 1,510.8 | 1,879.0 | 1,807.0 | 272.5 | 22.0% | OK | 1 |
| Q22 | 1,640.4 | 1,645.0 | 1,768.0 | 1,719.0 | 4.6 | 0.3% | OK | 10 |
| Q23 | 3,326.8 | 3,478.4 | 3,673.2 | 3,957.5 | 151.5 | 4.6% | OK | 10 |
| Q24 | 9,002.6 | 10,577.2 | 10,403.5 | 11,580.9 | 1,574.6 | 17.5% | OK | 10 |
| Q25 | 199.9 | 230.1 | 227.2 | 307.1 | 30.2 | 15.1% | OK | 10 |
| Q26 | 158.6 | 179.6 | 167.5 | 196.1 | 21.0 | 13.2% | OK | 10 |
| Q27 | 198.2 | 230.4 | 212.8 | 249.6 | 32.3 | 16.3% | OK | 10 |
| Q28 | FAIL | FAIL | | | | | ERROR | - |
| Q29 | FAIL | FAIL | | | | | ERROR | - |
| Q30 | 127.8 | 131.9 | 132.3 | 138.3 | 4.1 | 3.2% | OK | 1 |
| Q31 | 452.3 | 542.1 | 491.9 | 616.4 | 89.9 | 19.9% | OK | 10 |
| Q32 | 445.9 | 514.8 | 474.2 | 576.4 | 68.9 | 15.5% | OK | 10 |
| Q33 | 6,849.8 | 8,231.6 | 7,512.9 | 8,736.1 | 1,381.8 | 20.2% | OK | 10 |
| Q34 | 7,945.7 | 8,099.0 | 9,714.0 | 10,724.3 | 153.3 | 1.9% | OK | 10 |
| Q35 | 8,504.9 | 8,702.0 | 9,435.2 | 10,561.4 | 197.0 | 2.3% | OK | 10 |
| Q36 | 521.0 | 585.1 | 573.2 | 668.4 | 64.0 | 12.3% | OK | 10 |
| Q37 | FAIL | FAIL | | | | | ERROR | - |
| Q38 | FAIL | FAIL | | | | | ERROR | - |
| Q39 | FAIL | FAIL | | | | | ERROR | - |
| Q40 | FAIL | FAIL | | | | | ERROR | - |
| Q41 | FAIL | FAIL | | | | | ERROR | - |
| Q42 | FAIL | FAIL | | | | | ERROR | - |
| Q43 | FAIL | FAIL | | | | | ERROR | - |

Raw data: `benchmarks/baselines/2026-12-clickbench-data/` (`n20-run{1,2}-flaredb.tsv` and
`-times.tsv` hold every individual timing; `n20-report.md` is the `baseline_report.sh` output).

### The ClickBench-convention pair (N = 3)

The same two runs at N = 3 (one cold, two hot; medians only, 11:00 to 11:06 UTC, same server
process, taken just before the N = 20 pair) are in `run{1,2}-flaredb*.tsv` and `n3-report.md`:

| # | Run 1 median | Run 2 median |
|---|---:|---:|
| Q01 | 78.6 | 76.0 |
| Q02 | 76.8 | 81.6 |
| Q03 | 139.1 | 141.2 |
| Q04 | 121.8 | 118.6 |
| Q05 | 422.6 | 420.7 |
| Q06 | 452.1 | 497.1 |
| Q07 | 109.7 | 116.2 |
| Q08 | 75.8 | 76.9 |
| Q09 | 592.4 | 750.2 |
| Q10 | 642.4 | 679.2 |
| Q11 | 185.9 | 183.9 |
| Q12 | 213.0 | 214.2 |
| Q13 | 391.2 | 419.3 |
| Q14 | 590.5 | 649.5 |
| Q15 | 421.8 | 440.9 |
| Q16 | 573.2 | 626.6 |
| Q17 | 942.9 | 1,349.2 |
| Q18 | 940.6 | 1,372.9 |
| Q19 | 4,039.0 | 3,302.0 |
| Q20 | 64.3 | 62.8 |
| Q21 | 2,176.5 | 2,518.1 |
| Q22 | 1,628.6 | 1,716.2 |
| Q23 | 3,603.3 | 3,323.6 |
| Q24 | 9,298.9 | 8,966.4 |
| Q25 | 224.1 | 202.6 |
| Q26 | 163.4 | 156.3 |
| Q27 | 218.9 | 201.6 |
| Q28 | FAIL | FAIL |
| Q29 | FAIL | FAIL |
| Q30 | 130.8 | 131.0 |
| Q31 | 472.1 | 441.7 |
| Q32 | 448.9 | 430.6 |
| Q33 | 7,136.4 | 6,847.5 |
| Q34 | 8,716.2 | 7,788.6 |
| Q35 | 7,978.7 | 7,894.5 |
| Q36 | 524.2 | 521.2 |
| Q37 | FAIL | FAIL |
| Q38 | FAIL | FAIL |
| Q39 | FAIL | FAIL |
| Q40 | FAIL | FAIL |
| Q41 | FAIL | FAIL |
| Q42 | FAIL | FAIL |
| Q43 | FAIL | FAIL |

### The cold first request of each N = 20 run (ms)

| # | Run 1 first | Run 2 first |
|---|---:|---:|
| Q01 | 82.8 | 77.1 |
| Q02 | 85.0 | 83.1 |
| Q03 | 183.7 | 208.1 |
| Q04 | 185.8 | 175.1 |
| Q05 | 710.5 | 587.8 |
| Q06 | 764.0 | 827.6 |
| Q07 | 126.9 | 127.4 |
| Q08 | 78.4 | 82.2 |
| Q09 | 799.1 | 893.1 |
| Q10 | 643.6 | 1,017.1 |
| Q11 | 208.3 | 226.4 |
| Q12 | 219.0 | 237.5 |
| Q13 | 460.9 | 508.6 |
| Q14 | 605.4 | 681.1 |
| Q15 | 425.5 | 475.1 |
| Q16 | 597.0 | 765.4 |
| Q17 | 1,620.3 | 1,393.5 |
| Q18 | 892.7 | 1,078.6 |
| Q19 | 7,030.0 | 7,889.4 |
| Q20 | 73.8 | 70.0 |
| Q21 | 3,889.5 | 3,560.3 |
| Q22 | 1,771.0 | 1,880.5 |
| Q23 | 3,402.3 | 3,542.6 |
| Q24 | 11,027.4 | 13,018.9 |
| Q25 | 307.5 | 324.0 |
| Q26 | 157.6 | 196.1 |
| Q27 | 196.9 | 237.8 |
| Q30 | 158.2 | 182.6 |
| Q31 | 528.0 | 681.9 |
| Q32 | 473.2 | 576.4 |
| Q33 | 9,433.6 | 12,244.9 |
| Q34 | 7,663.0 | 7,891.4 |
| Q35 | 8,117.8 | 9,565.6 |
| Q36 | 587.8 | 712.2 |

## Correctness spot-check against plain DataFusion

FlareDB's HTTP result for each query against `datafusion-cli` 55.1.0 over the same unmodified
Parquet files, with no FlareDB code and no indexes
(`benchmarks/clickbench_check.py`; `datafusion.execution.parquet.binary_as_string = false`, the same
as FlareDB reads them; binary shown as hex by DataFusion is decoded before comparing). Output:

```text
Q01 MATCH rows=1
Q02 MATCH rows=1
Q03 MATCH rows=1
Q04 MATCH rows=1
Q05 MATCH rows=1
Q06 MATCH rows=1
Q07 MATCH rows=1
Q08 MATCH rows=18
Q09 MATCH rows=10
Q10 MATCH rows=10
Q11 MATCH rows=10
Q12 MATCH rows=10
Q13 MATCH rows=10
Q14 MATCH rows=10
Q15 MATCH rows=10
Q16 MATCH rows=10
Q19 MATCH rows=10
Q20 MISMATCH flaredb_rows=0 datafusion_rows=4 first_diff_row=0 flaredb=[] datafusion=[['435090932899640449']]
Q21 MATCH rows=1
Q22 MATCH rows=10
Q25 MISMATCH flaredb_rows=10 datafusion_rows=10 first_diff_row=0 flaredb=[['galaxy s4 zoom фильм']] datafusion=[['d184d0b8d0bbd18cd0bc20d0bdd0b5d0b1d0bed0bbd18cd188d0bed0b920d0b1d0b8d0b7d0bdd0b5d181d0b020d181d0b5d0b2d0b5d180d0bed18fd182d0bdd0be']]
Q26 MATCH rows=10
Q30 MATCH rows=1
Q28 NOT-COMPARED flaredb='HTTP 400: {"error":"SQL planning failed: Error during planning: Function \'octet_length\' requires String, but received Binary (DataType: BinaryView).\\n\\nHint: Binary types are not automatically coerced to String. Use CAST(column AS VARCHAR) to convert Binary data to String.. No function matches the given name ' datafusion="Error: Error during planning: Function 'octet_length' requires String, but received Binary (DataType: BinaryView).\n\nHint: Binary types are not automatically coerced to String. Use CAST(column AS VARCHAR) to convert Binary data to String.. No function matches the given name and argument types 'octet_"
Q37 NOT-COMPARED flaredb='HTTP 400: {"error":"SQL planning failed: Optimizer rule \'simplify_expressions\' failed\\ncaused by\\nArrow error: Cast error: Cannot cast string \'2013-07-01\' to value of UInt16 type"}' datafusion="Error: Optimizer rule 'simplify_expressions' failed\ncaused by\nArrow error: Cast error: Cannot cast string '2013-07-01' to value of UInt16 type\n"
```

- **Star-tree-served queries:** none exist (no star-tree can be built), so there are none to
  compare. Q1 to Q10 are the queries a star-tree was expected to serve and they all match through
  the plain scan.
- **Q25** (`ORDER BY "EventTime" LIMIT 10`) is not a comparison, because of ties on `EventTime`: the
  12 smallest `EventTime` values among rows with a non-empty `SearchPhrase` are, on both FlareDB and
  DataFusion, `1372708800` x 4 then `1372708801` x 8, so the 10th and the 11th value are both
  `1372708801` and which of the eight tied rows fill places 5 to 10 is not determined by the query.
- **Q28 and Q37** (included to confirm the failures): plain DataFusion over the same files fails
  the same way (`octet_length` on binary; `UInt16` cast of a date string), so these two are not
  FlareDB-specific.

### Q20: bloom filter false negative (finding, not fixed)

`SELECT "UserID" FROM hits WHERE "UserID" = 435090932899640449;` returns **0 rows** on FlareDB and
**4 rows** on DataFusion (all four are in `hits_68.parquet`, counter 244045, date 15914).

- Loading only `hits_68.parquet` into a fresh FlareDB: **4 rows** with no index and with only the
  inverted index (`CounterID`); **0 rows** as soon as bloom filters (`UserID`, `URLHash`,
  `RefererHash`) are set.
- `UserID IN (435090932899640449)` also returns 0; `"UserID" = 435090932899640449 OR "UserID" = 1`
  returns 4 (it bypasses the pruning); `"UserID" + 0 = 435090932899640449` returns 4.
- `EXPLAIN` shows `FilterExec ... RepartitionExec ... LifetimeExec EmptyExec`: plan-time bloom
  pruning removed the file that holds the value.
- Reproduce on the full table: run Q20 against the server of this file; or per segment as above with
  `clickbench_load.py --files 1` pointed at a directory holding only `hits_0.parquet -> hits_68.parquet`
  (table config with and without `bloomFilterColumns`).

## EXPLAIN plans

`EXPLAIN` (logical and physical plan, no `ANALYZE`) from the server of the first N = 20 run.
Lines over 260 characters are cut, and the per-query scan lease directory is replaced by
`<lease>`. Plans that end in an error show the planning error: those queries fail.

#### Q01

```sql
SELECT COUNT(*) FROM hits;
```

```text
logical_plan:
Projection: count(Int64(1)) AS count(*)
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
    TableScan: hits projection=[]
physical_plan:
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        LifetimeExec
          LifetimeExec
            LeaseExec: files=100
              DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/6cde544d5ff4bdbaf45becd4c83208fd9c2c947218a46663bf35c3cb70794221.parquet, <data-dir>/.flaredb-scan-leases/<lease>/d10ca87176a009ee22351c912b46402d588586f8c1e123be23 ...[line truncated]
```

#### Q02

```sql
SELECT COUNT(*) FROM hits WHERE "AdvEngineID" <> 0;
```

```text
logical_plan:
Projection: count(Int64(1)) AS count(*)
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
    Projection:
      Filter: hits.AdvEngineID != Int16(0)
        TableScan: hits projection=[AdvEngineID], partial_filters=[hits.AdvEngineID != Int16(0)]
physical_plan:
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        FilterExec: AdvEngineID@0 != 0, projection=[]
          LifetimeExec
            LifetimeExec
              LeaseExec: files=100
                DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/cefb8f2b6191cc9a65c14c4b36c96fb8ec5ffafc040e0fb93f1552b3f1ac9546.parquet:0..394947676, <data-dir>/.flaredb-scan-leases/<lease>/efb767987c4ae882f8d67b60f5e6ea5be37 ...[line truncated]
```

#### Q03

```sql
SELECT SUM("AdvEngineID"), COUNT(*), AVG("ResolutionWidth") FROM hits;
```

```text
logical_plan:
Projection: sum(hits.AdvEngineID), count(Int64(1)) AS count(*), avg(hits.ResolutionWidth)
  Aggregate: groupBy=[[]], aggr=[[sum(CAST(hits.AdvEngineID AS Int64)), count(Int64(1)), avg(CAST(hits.ResolutionWidth AS Float64))]]
    TableScan: hits projection=[ResolutionWidth, AdvEngineID]
physical_plan:
ProjectionExec: expr=[sum(hits.AdvEngineID)@0 as sum(hits.AdvEngineID), count(Int64(1))@1 as count(*), avg(hits.ResolutionWidth)@2 as avg(hits.ResolutionWidth)]
  AggregateExec: mode=Final, gby=[], aggr=[sum(hits.AdvEngineID), count(Int64(1)), avg(hits.ResolutionWidth)]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[sum(hits.AdvEngineID), count(Int64(1)), avg(hits.ResolutionWidth)]
        LifetimeExec
          LifetimeExec
            LeaseExec: files=100
              DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/6cde544d5ff4bdbaf45becd4c83208fd9c2c947218a46663bf35c3cb70794221.parquet, <data-dir>/.flaredb-scan-leases/<lease>/d10ca87176a009ee22351c912b46402d588586f8c1e123be23 ...[line truncated]
```

#### Q04

```sql
SELECT AVG("UserID") FROM hits;
```

```text
logical_plan:
Aggregate: groupBy=[[]], aggr=[[avg(CAST(hits.UserID AS Float64))]]
  TableScan: hits projection=[UserID]
physical_plan:
AggregateExec: mode=Final, gby=[], aggr=[avg(hits.UserID)]
  CoalescePartitionsExec
    AggregateExec: mode=Partial, gby=[], aggr=[avg(hits.UserID)]
      LifetimeExec
        LifetimeExec
          LeaseExec: files=100
            DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/6cde544d5ff4bdbaf45becd4c83208fd9c2c947218a46663bf35c3cb70794221.parquet, <data-dir>/.flaredb-scan-leases/<lease>/d10ca87176a009ee22351c912b46402d588586f8c1e123be2324 ...[line truncated]
```

#### Q05

```sql
SELECT COUNT(DISTINCT "UserID") FROM hits;
```

```text
logical_plan:
Projection: count(alias1) AS count(DISTINCT hits.UserID)
  Aggregate: groupBy=[[]], aggr=[[count(alias1)]]
    Aggregate: groupBy=[[hits.UserID AS alias1]], aggr=[[]]
      TableScan: hits projection=[UserID]
physical_plan:
ProjectionExec: expr=[count(alias1)@0 as count(DISTINCT hits.UserID)]
  AggregateExec: mode=Final, gby=[], aggr=[count(alias1)]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(alias1)]
        AggregateExec: mode=FinalPartitioned, gby=[alias1@0 as alias1], aggr=[]
          RepartitionExec: partitioning=Hash([alias1@0], 10), input_partitions=10
            AggregateExec: mode=Partial, gby=[UserID@0 as alias1], aggr=[]
              LifetimeExec
                LifetimeExec
                  LeaseExec: files=100
                    DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/6cde544d5ff4bdbaf45becd4c83208fd9c2c947218a46663bf35c3cb70794221.parquet, <data-dir>/.flaredb-scan-leases/<lease>/d10ca87176a009ee22351c912b46402d588586f8c1e1 ...[line truncated]
```

#### Q06

```sql
SELECT COUNT(DISTINCT "SearchPhrase") FROM hits;
```

```text
logical_plan:
Projection: count(alias1) AS count(DISTINCT hits.SearchPhrase)
  Aggregate: groupBy=[[]], aggr=[[count(alias1)]]
    Aggregate: groupBy=[[hits.SearchPhrase AS alias1]], aggr=[[]]
      TableScan: hits projection=[SearchPhrase]
physical_plan:
ProjectionExec: expr=[count(alias1)@0 as count(DISTINCT hits.SearchPhrase)]
  AggregateExec: mode=Final, gby=[], aggr=[count(alias1)]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(alias1)]
        AggregateExec: mode=FinalPartitioned, gby=[alias1@0 as alias1], aggr=[]
          RepartitionExec: partitioning=Hash([alias1@0], 10), input_partitions=10
            AggregateExec: mode=Partial, gby=[SearchPhrase@0 as alias1], aggr=[]
              LifetimeExec
                LifetimeExec
                  LeaseExec: files=100
                    DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/6cde544d5ff4bdbaf45becd4c83208fd9c2c947218a46663bf35c3cb70794221.parquet, <data-dir>/.flaredb-scan-leases/<lease>/d10ca87176a009ee22351c912b46402d588586f8c1e1 ...[line truncated]
```

#### Q07

```sql
SELECT MIN("EventDate"), MAX("EventDate") FROM hits;
```

```text
logical_plan:
Aggregate: groupBy=[[]], aggr=[[min(hits.EventDate), max(hits.EventDate)]]
  TableScan: hits projection=[EventDate]
physical_plan:
AggregateExec: mode=Final, gby=[], aggr=[min(hits.EventDate), max(hits.EventDate)]
  CoalescePartitionsExec
    AggregateExec: mode=Partial, gby=[], aggr=[min(hits.EventDate), max(hits.EventDate)]
      LifetimeExec
        LifetimeExec
          LeaseExec: files=100
            DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/6cde544d5ff4bdbaf45becd4c83208fd9c2c947218a46663bf35c3cb70794221.parquet, <data-dir>/.flaredb-scan-leases/<lease>/d10ca87176a009ee22351c912b46402d588586f8c1e123be2324 ...[line truncated]
```

#### Q08

```sql
SELECT "AdvEngineID", COUNT(*) FROM hits WHERE "AdvEngineID" <> 0 GROUP BY "AdvEngineID" ORDER BY COUNT(*) DESC;
```

```text
logical_plan:
Sort: count(*) DESC NULLS FIRST
  Projection: hits.AdvEngineID, count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[hits.AdvEngineID]], aggr=[[count(Int64(1))]]
      Filter: hits.AdvEngineID != Int16(0)
        TableScan: hits projection=[AdvEngineID], partial_filters=[hits.AdvEngineID != Int16(0)]
physical_plan:
SortPreservingMergeExec: [count(*)@1 DESC]
  ProjectionExec: expr=[AdvEngineID@0 as AdvEngineID, count(Int64(1))@1 as count(*)]
    SortExec: expr=[count(Int64(1))@1 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[AdvEngineID@0 as AdvEngineID], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([AdvEngineID@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[AdvEngineID@0 as AdvEngineID], aggr=[count(Int64(1))]
            FilterExec: AdvEngineID@0 != 0
              LifetimeExec
                LifetimeExec
                  LeaseExec: files=100
                    DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/cefb8f2b6191cc9a65c14c4b36c96fb8ec5ffafc040e0fb93f1552b3f1ac9546.parquet:0..394947676, <data-dir>/.flaredb-scan-leases/<lease>/2b8f26ee1f90d2ba3af627f983711ae ...[line truncated]
```

#### Q09

```sql
SELECT "RegionID", COUNT(DISTINCT "UserID") AS u FROM hits GROUP BY "RegionID" ORDER BY u DESC LIMIT 10;
```

```text
logical_plan:
Sort: u DESC NULLS FIRST, fetch=10
  Projection: hits.RegionID, count(alias1) AS u
    Aggregate: groupBy=[[hits.RegionID]], aggr=[[count(alias1)]]
      Aggregate: groupBy=[[hits.RegionID, hits.UserID AS alias1]], aggr=[[]]
        TableScan: hits projection=[RegionID, UserID]
physical_plan:
SortPreservingMergeExec: [u@1 DESC], fetch=10
  ProjectionExec: expr=[RegionID@0 as RegionID, count(alias1)@1 as u]
    SortExec: TopK(fetch=10), expr=[count(alias1)@1 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[RegionID@0 as RegionID], aggr=[count(alias1)]
        RepartitionExec: partitioning=Hash([RegionID@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[RegionID@0 as RegionID], aggr=[count(alias1)]
            AggregateExec: mode=FinalPartitioned, gby=[RegionID@0 as RegionID, alias1@1 as alias1], aggr=[]
              RepartitionExec: partitioning=Hash([RegionID@0, alias1@1], 10), input_partitions=10
                AggregateExec: mode=Partial, gby=[RegionID@0 as RegionID, UserID@1 as alias1], aggr=[]
                  LifetimeExec
                    LifetimeExec
                      LeaseExec: files=100
                        DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/6cde544d5ff4bdbaf45becd4c83208fd9c2c947218a46663bf35c3cb70794221.parquet, <data-dir>/.flaredb-scan-leases/<lease>/d10ca87176a009ee22351c912b46402d588586f8 ...[line truncated]
```

#### Q10

```sql
SELECT "RegionID", SUM("AdvEngineID"), COUNT(*) AS c, AVG("ResolutionWidth"), COUNT(DISTINCT "UserID") FROM hits GROUP BY "RegionID" ORDER BY c DESC LIMIT 10;
```

```text
logical_plan:
Sort: c DESC NULLS FIRST, fetch=10
  Projection: hits.RegionID, sum(hits.AdvEngineID), count(Int64(1)) AS count(*) AS c, avg(hits.ResolutionWidth), count(DISTINCT hits.UserID)
    Aggregate: groupBy=[[hits.RegionID]], aggr=[[sum(CAST(hits.AdvEngineID AS Int64)), count(Int64(1)), avg(CAST(hits.ResolutionWidth AS Float64)), count(DISTINCT hits.UserID)]]
      TableScan: hits projection=[RegionID, UserID, ResolutionWidth, AdvEngineID]
physical_plan:
SortPreservingMergeExec: [c@2 DESC], fetch=10
  ProjectionExec: expr=[RegionID@0 as RegionID, sum(hits.AdvEngineID)@1 as sum(hits.AdvEngineID), count(Int64(1))@2 as c, avg(hits.ResolutionWidth)@3 as avg(hits.ResolutionWidth), count(DISTINCT hits.UserID)@4 as count(DISTINCT hits.UserID)]
    SortExec: TopK(fetch=10), expr=[count(Int64(1))@2 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[RegionID@0 as RegionID], aggr=[sum(hits.AdvEngineID), count(Int64(1)), avg(hits.ResolutionWidth), count(DISTINCT hits.UserID)]
        RepartitionExec: partitioning=Hash([RegionID@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[RegionID@0 as RegionID], aggr=[sum(hits.AdvEngineID), count(Int64(1)), avg(hits.ResolutionWidth), count(DISTINCT hits.UserID)]
            LifetimeExec
              LifetimeExec
                LeaseExec: files=100
                  DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/6cde544d5ff4bdbaf45becd4c83208fd9c2c947218a46663bf35c3cb70794221.parquet, <data-dir>/.flaredb-scan-leases/<lease>/d10ca87176a009ee22351c912b46402d588586f8c1e123 ...[line truncated]
```

#### Q11

```sql
SELECT "MobilePhoneModel", COUNT(DISTINCT "UserID") AS u FROM hits WHERE "MobilePhoneModel" <> '' GROUP BY "MobilePhoneModel" ORDER BY u DESC LIMIT 10;
```

```text
logical_plan:
Sort: u DESC NULLS FIRST, fetch=10
  Projection: hits.MobilePhoneModel, count(alias1) AS u
    Aggregate: groupBy=[[hits.MobilePhoneModel]], aggr=[[count(alias1)]]
      Aggregate: groupBy=[[hits.MobilePhoneModel, hits.UserID AS alias1]], aggr=[[]]
        Filter: hits.MobilePhoneModel != BinaryView("")
          TableScan: hits projection=[UserID, MobilePhoneModel], partial_filters=[hits.MobilePhoneModel != BinaryView("")]
physical_plan:
SortPreservingMergeExec: [u@1 DESC], fetch=10
  ProjectionExec: expr=[MobilePhoneModel@0 as MobilePhoneModel, count(alias1)@1 as u]
    SortExec: TopK(fetch=10), expr=[count(alias1)@1 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[MobilePhoneModel@0 as MobilePhoneModel], aggr=[count(alias1)]
        RepartitionExec: partitioning=Hash([MobilePhoneModel@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[MobilePhoneModel@0 as MobilePhoneModel], aggr=[count(alias1)]
            AggregateExec: mode=FinalPartitioned, gby=[MobilePhoneModel@0 as MobilePhoneModel, alias1@1 as alias1], aggr=[]
              RepartitionExec: partitioning=Hash([MobilePhoneModel@0, alias1@1], 10), input_partitions=10
                AggregateExec: mode=Partial, gby=[MobilePhoneModel@1 as MobilePhoneModel, UserID@0 as alias1], aggr=[]
                  FilterExec: MobilePhoneModel@1 != 
                    LifetimeExec
                      LifetimeExec
                        LeaseExec: files=100
                          DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/2b8f26ee1f90d2ba3af627f983711aeb690d729f8e02218835410e9bc0bc1925.parquet:0..461959701, <data-dir>/.flaredb-scan-leases/<lease>/cefb8f2b6191cc9a65c14c4b3 ...[line truncated]
```

#### Q12

```sql
SELECT "MobilePhone", "MobilePhoneModel", COUNT(DISTINCT "UserID") AS u FROM hits WHERE "MobilePhoneModel" <> '' GROUP BY "MobilePhone", "MobilePhoneModel" ORDER BY u DESC LIMIT 10;
```

```text
logical_plan:
Sort: u DESC NULLS FIRST, fetch=10
  Projection: hits.MobilePhone, hits.MobilePhoneModel, count(alias1) AS u
    Aggregate: groupBy=[[hits.MobilePhone, hits.MobilePhoneModel]], aggr=[[count(alias1)]]
      Aggregate: groupBy=[[hits.MobilePhone, hits.MobilePhoneModel, hits.UserID AS alias1]], aggr=[[]]
        Filter: hits.MobilePhoneModel != BinaryView("")
          TableScan: hits projection=[UserID, MobilePhone, MobilePhoneModel], partial_filters=[hits.MobilePhoneModel != BinaryView("")]
physical_plan:
SortPreservingMergeExec: [u@2 DESC], fetch=10
  ProjectionExec: expr=[MobilePhone@0 as MobilePhone, MobilePhoneModel@1 as MobilePhoneModel, count(alias1)@2 as u]
    SortExec: TopK(fetch=10), expr=[count(alias1)@2 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[MobilePhone@0 as MobilePhone, MobilePhoneModel@1 as MobilePhoneModel], aggr=[count(alias1)]
        RepartitionExec: partitioning=Hash([MobilePhone@0, MobilePhoneModel@1], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[MobilePhone@0 as MobilePhone, MobilePhoneModel@1 as MobilePhoneModel], aggr=[count(alias1)]
            AggregateExec: mode=FinalPartitioned, gby=[MobilePhone@0 as MobilePhone, MobilePhoneModel@1 as MobilePhoneModel, alias1@2 as alias1], aggr=[]
              RepartitionExec: partitioning=Hash([MobilePhone@0, MobilePhoneModel@1, alias1@2], 10), input_partitions=10
                AggregateExec: mode=Partial, gby=[MobilePhone@1 as MobilePhone, MobilePhoneModel@2 as MobilePhoneModel, UserID@0 as alias1], aggr=[]
                  FilterExec: MobilePhoneModel@2 != 
                    LifetimeExec
                      LifetimeExec
                        LeaseExec: files=100
                          DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/cefb8f2b6191cc9a65c14c4b36c96fb8ec5ffafc040e0fb93f1552b3f1ac9546.parquet:0..394947676, <data-dir>/.flaredb-scan-leases/<lease>/efb767987c4ae882f8d67b60f ...[line truncated]
```

#### Q13

```sql
SELECT "SearchPhrase", COUNT(*) AS c FROM hits WHERE "SearchPhrase" <> '' GROUP BY "SearchPhrase" ORDER BY c DESC LIMIT 10;
```

```text
logical_plan:
Sort: c DESC NULLS FIRST, fetch=10
  Projection: hits.SearchPhrase, count(Int64(1)) AS count(*) AS c
    Aggregate: groupBy=[[hits.SearchPhrase]], aggr=[[count(Int64(1))]]
      Filter: hits.SearchPhrase != BinaryView("")
        TableScan: hits projection=[SearchPhrase], partial_filters=[hits.SearchPhrase != BinaryView("")]
physical_plan:
SortPreservingMergeExec: [c@1 DESC], fetch=10
  ProjectionExec: expr=[SearchPhrase@0 as SearchPhrase, count(Int64(1))@1 as c]
    SortExec: TopK(fetch=10), expr=[count(Int64(1))@1 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[SearchPhrase@0 as SearchPhrase], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([SearchPhrase@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[SearchPhrase@0 as SearchPhrase], aggr=[count(Int64(1))]
            FilterExec: SearchPhrase@0 != 
              LifetimeExec
                LifetimeExec
                  LeaseExec: files=100
                    DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/cefb8f2b6191cc9a65c14c4b36c96fb8ec5ffafc040e0fb93f1552b3f1ac9546.parquet:0..394947676, <data-dir>/.flaredb-scan-leases/<lease>/efb767987c4ae882f8d67b60f5e6ea5 ...[line truncated]
```

#### Q14

```sql
SELECT "SearchPhrase", COUNT(DISTINCT "UserID") AS u FROM hits WHERE "SearchPhrase" <> '' GROUP BY "SearchPhrase" ORDER BY u DESC LIMIT 10;
```

```text
logical_plan:
Sort: u DESC NULLS FIRST, fetch=10
  Projection: hits.SearchPhrase, count(alias1) AS u
    Aggregate: groupBy=[[hits.SearchPhrase]], aggr=[[count(alias1)]]
      Aggregate: groupBy=[[hits.SearchPhrase, hits.UserID AS alias1]], aggr=[[]]
        Filter: hits.SearchPhrase != BinaryView("")
          TableScan: hits projection=[UserID, SearchPhrase], partial_filters=[hits.SearchPhrase != BinaryView("")]
physical_plan:
SortPreservingMergeExec: [u@1 DESC], fetch=10
  ProjectionExec: expr=[SearchPhrase@0 as SearchPhrase, count(alias1)@1 as u]
    SortExec: TopK(fetch=10), expr=[count(alias1)@1 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[SearchPhrase@0 as SearchPhrase], aggr=[count(alias1)]
        RepartitionExec: partitioning=Hash([SearchPhrase@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[SearchPhrase@0 as SearchPhrase], aggr=[count(alias1)]
            AggregateExec: mode=FinalPartitioned, gby=[SearchPhrase@0 as SearchPhrase, alias1@1 as alias1], aggr=[]
              RepartitionExec: partitioning=Hash([SearchPhrase@0, alias1@1], 10), input_partitions=10
                AggregateExec: mode=Partial, gby=[SearchPhrase@1 as SearchPhrase, UserID@0 as alias1], aggr=[]
                  FilterExec: SearchPhrase@1 != 
                    LifetimeExec
                      LifetimeExec
                        LeaseExec: files=100
                          DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/cefb8f2b6191cc9a65c14c4b36c96fb8ec5ffafc040e0fb93f1552b3f1ac9546.parquet:0..394947676, <data-dir>/.flaredb-scan-leases/<lease>/2af8bcb31830625c25e2c21d8 ...[line truncated]
```

#### Q15

```sql
SELECT "SearchEngineID", "SearchPhrase", COUNT(*) AS c FROM hits WHERE "SearchPhrase" <> '' GROUP BY "SearchEngineID", "SearchPhrase" ORDER BY c DESC LIMIT 10;
```

```text
logical_plan:
Sort: c DESC NULLS FIRST, fetch=10
  Projection: hits.SearchEngineID, hits.SearchPhrase, count(Int64(1)) AS count(*) AS c
    Aggregate: groupBy=[[hits.SearchEngineID, hits.SearchPhrase]], aggr=[[count(Int64(1))]]
      Filter: hits.SearchPhrase != BinaryView("")
        TableScan: hits projection=[SearchEngineID, SearchPhrase], partial_filters=[hits.SearchPhrase != BinaryView("")]
physical_plan:
SortPreservingMergeExec: [c@2 DESC], fetch=10
  ProjectionExec: expr=[SearchEngineID@0 as SearchEngineID, SearchPhrase@1 as SearchPhrase, count(Int64(1))@2 as c]
    SortExec: TopK(fetch=10), expr=[count(Int64(1))@2 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[SearchEngineID@0 as SearchEngineID, SearchPhrase@1 as SearchPhrase], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([SearchEngineID@0, SearchPhrase@1], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[SearchEngineID@0 as SearchEngineID, SearchPhrase@1 as SearchPhrase], aggr=[count(Int64(1))]
            FilterExec: SearchPhrase@1 != 
              LifetimeExec
                LifetimeExec
                  LeaseExec: files=100
                    DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/cefb8f2b6191cc9a65c14c4b36c96fb8ec5ffafc040e0fb93f1552b3f1ac9546.parquet:0..394947676, <data-dir>/.flaredb-scan-leases/<lease>/efb767987c4ae882f8d67b60f5e6ea5 ...[line truncated]
```

#### Q16

```sql
SELECT "UserID", COUNT(*) FROM hits GROUP BY "UserID" ORDER BY COUNT(*) DESC LIMIT 10;
```

```text
logical_plan:
Sort: count(*) DESC NULLS FIRST, fetch=10
  Projection: hits.UserID, count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[hits.UserID]], aggr=[[count(Int64(1))]]
      TableScan: hits projection=[UserID]
physical_plan:
SortPreservingMergeExec: [count(*)@1 DESC], fetch=10
  ProjectionExec: expr=[UserID@0 as UserID, count(Int64(1))@1 as count(*)]
    SortExec: TopK(fetch=10), expr=[count(Int64(1))@1 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[UserID@0 as UserID], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([UserID@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[UserID@0 as UserID], aggr=[count(Int64(1))]
            LifetimeExec
              LifetimeExec
                LeaseExec: files=100
                  DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/6cde544d5ff4bdbaf45becd4c83208fd9c2c947218a46663bf35c3cb70794221.parquet, <data-dir>/.flaredb-scan-leases/<lease>/d10ca87176a009ee22351c912b46402d588586f8c1e123 ...[line truncated]
```

#### Q17

```sql
SELECT "UserID", "SearchPhrase", COUNT(*) FROM hits GROUP BY "UserID", "SearchPhrase" ORDER BY COUNT(*) DESC LIMIT 10;
```

```text
logical_plan:
Sort: count(*) DESC NULLS FIRST, fetch=10
  Projection: hits.UserID, hits.SearchPhrase, count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[hits.UserID, hits.SearchPhrase]], aggr=[[count(Int64(1))]]
      TableScan: hits projection=[UserID, SearchPhrase]
physical_plan:
SortPreservingMergeExec: [count(*)@2 DESC], fetch=10
  ProjectionExec: expr=[UserID@0 as UserID, SearchPhrase@1 as SearchPhrase, count(Int64(1))@2 as count(*)]
    SortExec: TopK(fetch=10), expr=[count(Int64(1))@2 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[UserID@0 as UserID, SearchPhrase@1 as SearchPhrase], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([UserID@0, SearchPhrase@1], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[UserID@0 as UserID, SearchPhrase@1 as SearchPhrase], aggr=[count(Int64(1))]
            LifetimeExec
              LifetimeExec
                LeaseExec: files=100
                  DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/6cde544d5ff4bdbaf45becd4c83208fd9c2c947218a46663bf35c3cb70794221.parquet, <data-dir>/.flaredb-scan-leases/<lease>/d10ca87176a009ee22351c912b46402d588586f8c1e123 ...[line truncated]
```

#### Q18

```sql
SELECT "UserID", "SearchPhrase", COUNT(*) FROM hits GROUP BY "UserID", "SearchPhrase" LIMIT 10;
```

```text
logical_plan:
Projection: hits.UserID, hits.SearchPhrase, count(Int64(1)) AS count(*)
  Limit: skip=0, fetch=10
    Aggregate: groupBy=[[hits.UserID, hits.SearchPhrase]], aggr=[[count(Int64(1))]]
      TableScan: hits projection=[UserID, SearchPhrase]
physical_plan:
ProjectionExec: expr=[UserID@0 as UserID, SearchPhrase@1 as SearchPhrase, count(Int64(1))@2 as count(*)]
  CoalescePartitionsExec: fetch=10
    LocalLimitExec: fetch=10
      AggregateExec: mode=FinalPartitioned, gby=[UserID@0 as UserID, SearchPhrase@1 as SearchPhrase], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([UserID@0, SearchPhrase@1], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[UserID@0 as UserID, SearchPhrase@1 as SearchPhrase], aggr=[count(Int64(1))]
            LifetimeExec
              LifetimeExec
                LeaseExec: files=100
                  DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/6cde544d5ff4bdbaf45becd4c83208fd9c2c947218a46663bf35c3cb70794221.parquet, <data-dir>/.flaredb-scan-leases/<lease>/d10ca87176a009ee22351c912b46402d588586f8c1e123 ...[line truncated]
```

#### Q19

```sql
SELECT "UserID", extract(minute FROM to_timestamp_seconds("EventTime")) AS m, "SearchPhrase", COUNT(*) FROM hits GROUP BY "UserID", m, "SearchPhrase" ORDER BY COUNT(*) DESC LIMIT 10;
```

```text
logical_plan:
Sort: count(*) DESC NULLS FIRST, fetch=10
  Projection: hits.UserID, date_part(Utf8("MINUTE"),to_timestamp_seconds(hits.EventTime)) AS m, hits.SearchPhrase, count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[hits.UserID, date_part(Utf8("MINUTE"), to_timestamp_seconds(hits.EventTime)), hits.SearchPhrase]], aggr=[[count(Int64(1))]]
      TableScan: hits projection=[EventTime, UserID, SearchPhrase]
physical_plan:
SortPreservingMergeExec: [count(*)@3 DESC], fetch=10
  ProjectionExec: expr=[UserID@0 as UserID, date_part(Utf8("MINUTE"),to_timestamp_seconds(hits.EventTime))@1 as m, SearchPhrase@2 as SearchPhrase, count(Int64(1))@3 as count(*)]
    SortExec: TopK(fetch=10), expr=[count(Int64(1))@3 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[UserID@0 as UserID, date_part(Utf8("MINUTE"),to_timestamp_seconds(hits.EventTime))@1 as date_part(Utf8("MINUTE"),to_timestamp_seconds(hits.EventTime)), SearchPhrase@2 as SearchPhrase], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([UserID@0, date_part(Utf8("MINUTE"),to_timestamp_seconds(hits.EventTime))@1, SearchPhrase@2], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[UserID@1 as UserID, date_part(MINUTE, to_timestamp_seconds(EventTime@0)) as date_part(Utf8("MINUTE"),to_timestamp_seconds(hits.EventTime)), SearchPhrase@2 as SearchPhrase], aggr=[count(Int64(1))]
            LifetimeExec
              LifetimeExec
                LeaseExec: files=100
                  DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/6cde544d5ff4bdbaf45becd4c83208fd9c2c947218a46663bf35c3cb70794221.parquet, <data-dir>/.flaredb-scan-leases/<lease>/d10ca87176a009ee22351c912b46402d588586f8c1e123 ...[line truncated]
```

#### Q20

```sql
SELECT "UserID" FROM hits WHERE "UserID" = 435090932899640449;
```

```text
logical_plan:
Filter: hits.UserID = Int64(435090932899640449)
  TableScan: hits projection=[UserID], partial_filters=[hits.UserID = Int64(435090932899640449)]
physical_plan:
FilterExec: UserID@0 = 435090932899640449
  RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
    LifetimeExec
      EmptyExec
```

#### Q21

```sql
SELECT COUNT(*) FROM hits WHERE "URL" LIKE '%google%';
```

```text
logical_plan:
Projection: count(Int64(1)) AS count(*)
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
    Projection:
      Filter: CAST(hits.URL AS Utf8View) LIKE Utf8View("%google%")
        TableScan: hits projection=[URL], partial_filters=[CAST(hits.URL AS Utf8View) LIKE Utf8View("%google%")]
physical_plan:
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        FilterExec: CAST(URL@0 AS Utf8View) LIKE %google%, projection=[]
          LifetimeExec
            LifetimeExec
              LeaseExec: files=100
                DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/cefb8f2b6191cc9a65c14c4b36c96fb8ec5ffafc040e0fb93f1552b3f1ac9546.parquet:0..394947676, <data-dir>/.flaredb-scan-leases/<lease>/efb767987c4ae882f8d67b60f5e6ea5be37 ...[line truncated]
```

#### Q22

```sql
SELECT "SearchPhrase", MIN("URL"), COUNT(*) AS c FROM hits WHERE "URL" LIKE '%google%' AND "SearchPhrase" <> '' GROUP BY "SearchPhrase" ORDER BY c DESC LIMIT 10;
```

```text
logical_plan:
Sort: c DESC NULLS FIRST, fetch=10
  Projection: hits.SearchPhrase, min(hits.URL), count(Int64(1)) AS count(*) AS c
    Aggregate: groupBy=[[hits.SearchPhrase]], aggr=[[min(hits.URL), count(Int64(1))]]
      Filter: hits.SearchPhrase != BinaryView("") AND CAST(hits.URL AS Utf8View) LIKE Utf8View("%google%")
        TableScan: hits projection=[URL, SearchPhrase], partial_filters=[hits.SearchPhrase != BinaryView(""), CAST(hits.URL AS Utf8View) LIKE Utf8View("%google%")]
physical_plan:
SortPreservingMergeExec: [c@2 DESC], fetch=10
  ProjectionExec: expr=[SearchPhrase@0 as SearchPhrase, min(hits.URL)@1 as min(hits.URL), count(Int64(1))@2 as c]
    SortExec: TopK(fetch=10), expr=[count(Int64(1))@2 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[SearchPhrase@0 as SearchPhrase], aggr=[min(hits.URL), count(Int64(1))]
        RepartitionExec: partitioning=Hash([SearchPhrase@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[SearchPhrase@1 as SearchPhrase], aggr=[min(hits.URL), count(Int64(1))]
            FilterExec: SearchPhrase@1 !=  AND CAST(URL@0 AS Utf8View) LIKE %google%
              LifetimeExec
                LifetimeExec
                  LeaseExec: files=100
                    DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/2b8f26ee1f90d2ba3af627f983711aeb690d729f8e02218835410e9bc0bc1925.parquet:0..461959701, <data-dir>/.flaredb-scan-leases/<lease>/da36b8fc44e4426fd3f77c477311e43 ...[line truncated]
```

#### Q23

```sql
SELECT "SearchPhrase", MIN("URL"), MIN("Title"), COUNT(*) AS c, COUNT(DISTINCT "UserID") FROM hits WHERE "Title" LIKE '%Google%' AND "URL" NOT LIKE '%.google.%' AND "SearchPhrase" <> '' GROUP BY "SearchPhrase" ORDER BY c DESC LIMIT 10;
```

```text
logical_plan:
Sort: c DESC NULLS FIRST, fetch=10
  Projection: hits.SearchPhrase, min(hits.URL), min(hits.Title), count(Int64(1)) AS count(*) AS c, count(DISTINCT hits.UserID)
    Aggregate: groupBy=[[hits.SearchPhrase]], aggr=[[min(hits.URL), min(hits.Title), count(Int64(1)), count(DISTINCT hits.UserID)]]
      Filter: hits.SearchPhrase != BinaryView("") AND CAST(hits.Title AS Utf8View) LIKE Utf8View("%Google%") AND CAST(hits.URL AS Utf8View) NOT LIKE Utf8View("%.google.%")
        TableScan: hits projection=[Title, UserID, URL, SearchPhrase], partial_filters=[hits.SearchPhrase != BinaryView(""), CAST(hits.Title AS Utf8View) LIKE Utf8View("%Google%"), CAST(hits.URL AS Utf8View) NOT LIKE Utf8View("%.google.%")]
physical_plan:
SortPreservingMergeExec: [c@3 DESC], fetch=10
  ProjectionExec: expr=[SearchPhrase@0 as SearchPhrase, min(hits.URL)@1 as min(hits.URL), min(hits.Title)@2 as min(hits.Title), count(Int64(1))@3 as c, count(DISTINCT hits.UserID)@4 as count(DISTINCT hits.UserID)]
    SortExec: TopK(fetch=10), expr=[count(Int64(1))@3 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[SearchPhrase@0 as SearchPhrase], aggr=[min(hits.URL), min(hits.Title), count(Int64(1)), count(DISTINCT hits.UserID)]
        RepartitionExec: partitioning=Hash([SearchPhrase@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[SearchPhrase@3 as SearchPhrase], aggr=[min(hits.URL), min(hits.Title), count(Int64(1)), count(DISTINCT hits.UserID)]
            FilterExec: SearchPhrase@3 !=  AND CAST(Title@0 AS Utf8View) LIKE %Google% AND CAST(URL@2 AS Utf8View) NOT LIKE %.google.%
              LifetimeExec
                LifetimeExec
                  LeaseExec: files=100
                    DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/cefb8f2b6191cc9a65c14c4b36c96fb8ec5ffafc040e0fb93f1552b3f1ac9546.parquet:0..394947676, <data-dir>/.flaredb-scan-leases/<lease>/efb767987c4ae882f8d67b60f5e6ea5 ...[line truncated]
```

#### Q24

```sql
SELECT * FROM hits WHERE "URL" LIKE '%google%' ORDER BY "EventTime" LIMIT 10;
```

```text
logical_plan:
Sort: hits.EventTime ASC NULLS LAST, fetch=10
  Filter: CAST(hits.URL AS Utf8View) LIKE Utf8View("%google%")
    TableScan: hits projection=[WatchID, JavaEnable, Title, GoodEvent, EventTime, EventDate, CounterID, ClientIP, RegionID, UserID, CounterClass, OS, UserAgent, URL, Referer, IsRefresh, RefererCategoryID, RefererRegionID, URLCategoryID, URLRegionID, Resolution ...[line truncated]
physical_plan:
SortPreservingMergeExec: [EventTime@4 ASC NULLS LAST], fetch=10
  SortExec: TopK(fetch=10), expr=[EventTime@4 ASC NULLS LAST], preserve_partitioning=[true]
    FilterExec: CAST(URL@13 AS Utf8View) LIKE %google%
      LifetimeExec
        LifetimeExec
          LeaseExec: files=100
            DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/cefb8f2b6191cc9a65c14c4b36c96fb8ec5ffafc040e0fb93f1552b3f1ac9546.parquet:0..394947676, <data-dir>/.flaredb-scan-leases/<lease>/efb767987c4ae882f8d67b60f5e6ea5be37cbbe ...[line truncated]
```

#### Q25

```sql
SELECT "SearchPhrase" FROM hits WHERE "SearchPhrase" <> '' ORDER BY "EventTime" LIMIT 10;
```

```text
logical_plan:
Projection: hits.SearchPhrase
  Sort: hits.EventTime ASC NULLS LAST, fetch=10
    Projection: hits.SearchPhrase, hits.EventTime
      Filter: hits.SearchPhrase != BinaryView("")
        TableScan: hits projection=[EventTime, SearchPhrase], partial_filters=[hits.SearchPhrase != BinaryView("")]
physical_plan:
ProjectionExec: expr=[SearchPhrase@0 as SearchPhrase]
  SortPreservingMergeExec: [EventTime@1 ASC NULLS LAST], fetch=10
    ProjectionExec: expr=[SearchPhrase@1 as SearchPhrase, EventTime@0 as EventTime]
      SortExec: TopK(fetch=10), expr=[EventTime@0 ASC NULLS LAST], preserve_partitioning=[true]
        FilterExec: SearchPhrase@1 != 
          LifetimeExec
            LifetimeExec
              LeaseExec: files=100
                DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/cefb8f2b6191cc9a65c14c4b36c96fb8ec5ffafc040e0fb93f1552b3f1ac9546.parquet:0..394947676, <data-dir>/.flaredb-scan-leases/<lease>/05b6ace15f8442ea50557375e3fbe90d316 ...[line truncated]
```

#### Q26

```sql
SELECT "SearchPhrase" FROM hits WHERE "SearchPhrase" <> '' ORDER BY "SearchPhrase" LIMIT 10;
```

```text
logical_plan:
Sort: hits.SearchPhrase ASC NULLS LAST, fetch=10
  Filter: hits.SearchPhrase != BinaryView("")
    TableScan: hits projection=[SearchPhrase], partial_filters=[hits.SearchPhrase != BinaryView("")]
physical_plan:
SortPreservingMergeExec: [SearchPhrase@0 ASC NULLS LAST], fetch=10
  SortExec: TopK(fetch=10), expr=[SearchPhrase@0 ASC NULLS LAST], preserve_partitioning=[true]
    FilterExec: SearchPhrase@0 != 
      LifetimeExec
        LifetimeExec
          LeaseExec: files=100
            DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/cefb8f2b6191cc9a65c14c4b36c96fb8ec5ffafc040e0fb93f1552b3f1ac9546.parquet:0..394947676, <data-dir>/.flaredb-scan-leases/<lease>/2b8f26ee1f90d2ba3af627f983711aeb690d729 ...[line truncated]
```

#### Q27

```sql
SELECT "SearchPhrase" FROM hits WHERE "SearchPhrase" <> '' ORDER BY "EventTime", "SearchPhrase" LIMIT 10;
```

```text
logical_plan:
Projection: hits.SearchPhrase
  Sort: hits.EventTime ASC NULLS LAST, hits.SearchPhrase ASC NULLS LAST, fetch=10
    Projection: hits.SearchPhrase, hits.EventTime
      Filter: hits.SearchPhrase != BinaryView("")
        TableScan: hits projection=[EventTime, SearchPhrase], partial_filters=[hits.SearchPhrase != BinaryView("")]
physical_plan:
ProjectionExec: expr=[SearchPhrase@0 as SearchPhrase]
  SortPreservingMergeExec: [EventTime@1 ASC NULLS LAST, SearchPhrase@0 ASC NULLS LAST], fetch=10
    ProjectionExec: expr=[SearchPhrase@1 as SearchPhrase, EventTime@0 as EventTime]
      SortExec: TopK(fetch=10), expr=[EventTime@0 ASC NULLS LAST, SearchPhrase@1 ASC NULLS LAST], preserve_partitioning=[true]
        FilterExec: SearchPhrase@1 != 
          LifetimeExec
            LifetimeExec
              LeaseExec: files=100
                DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/cefb8f2b6191cc9a65c14c4b36c96fb8ec5ffafc040e0fb93f1552b3f1ac9546.parquet:0..394947676, <data-dir>/.flaredb-scan-leases/<lease>/efb767987c4ae882f8d67b60f5e6ea5be37 ...[line truncated]
```

#### Q28

```sql
SELECT "CounterID", AVG(octet_length("URL")) AS l, COUNT(*) AS c FROM hits WHERE "URL" <> '' GROUP BY "CounterID" HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25;
```

```text
(EXPLAIN failed, HTTP 400: {"error":"SQL planning failed: Error during planning: Function 'octet_length' requires String, but received Binary (DataType: BinaryView).\n\nHint: Binary types are not automatically coerced to String. Use CAST(column AS VARCHAR) to  ...[line truncated]
```

#### Q29

```sql
SELECT REGEXP_REPLACE("Referer", '^https?://(?:www\.)?([^/]+)/.*$', '\1') AS k, AVG(octet_length("Referer")) AS l, COUNT(*) AS c, MIN("Referer") FROM hits WHERE "Referer" <> '' GROUP BY k HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25;
```

```text
(EXPLAIN failed, HTTP 400: {"error":"SQL planning failed: Error during planning: Function 'octet_length' requires String, but received Binary (DataType: BinaryView).\n\nHint: Binary types are not automatically coerced to String. Use CAST(column AS VARCHAR) to  ...[line truncated]
```

#### Q30

```sql
SELECT SUM("ResolutionWidth"), SUM("ResolutionWidth" + 1), SUM("ResolutionWidth" + 2), SUM("ResolutionWidth" + 3), SUM("ResolutionWidth" + 4), SUM("ResolutionWidth" + 5), SUM("ResolutionWidth" + 6), SUM("ResolutionWidth" + 7), SUM("ResolutionWidth" + 8), SUM(" ...[line truncated]
```

```text
logical_plan:
Projection: sum(hits.ResolutionWidth), sum(hits.ResolutionWidth) + __common_expr_1 AS sum(hits.ResolutionWidth + Int64(1)), sum(hits.ResolutionWidth) + Int64(2) * __common_expr_1 AS sum(hits.ResolutionWidth + Int64(2)), sum(hits.ResolutionWidth) + Int64(3) * _ ...[line truncated]
  Projection: CAST(count(hits.ResolutionWidth) AS Int64) AS __common_expr_1, sum(hits.ResolutionWidth)
    Aggregate: groupBy=[[]], aggr=[[sum(__common_expr_2 AS hits.ResolutionWidth), count(__common_expr_2 AS hits.ResolutionWidth)]]
      Projection: CAST(hits.ResolutionWidth AS Int64) AS __common_expr_2
        TableScan: hits projection=[ResolutionWidth]
physical_plan:
ProjectionExec: expr=[sum(hits.ResolutionWidth)@0 as sum(hits.ResolutionWidth), sum(hits.ResolutionWidth)@0 + count(hits.ResolutionWidth)@1 as sum(hits.ResolutionWidth + Int64(1)), sum(hits.ResolutionWidth)@0 + 2 * count(hits.ResolutionWidth)@1 as sum(hits.Res ...[line truncated]
  AggregateExec: mode=Final, gby=[], aggr=[sum(hits.ResolutionWidth), count(hits.ResolutionWidth)]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[sum(hits.ResolutionWidth), count(hits.ResolutionWidth)]
        ProjectionExec: expr=[CAST(ResolutionWidth@0 AS Int64) as __common_expr_2]
          LifetimeExec
            LifetimeExec
              LeaseExec: files=100
                DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/6cde544d5ff4bdbaf45becd4c83208fd9c2c947218a46663bf35c3cb70794221.parquet, <data-dir>/.flaredb-scan-leases/<lease>/d10ca87176a009ee22351c912b46402d588586f8c1e123be ...[line truncated]
```

#### Q31

```sql
SELECT "SearchEngineID", "ClientIP", COUNT(*) AS c, SUM("IsRefresh"), AVG("ResolutionWidth") FROM hits WHERE "SearchPhrase" <> '' GROUP BY "SearchEngineID", "ClientIP" ORDER BY c DESC LIMIT 10;
```

```text
logical_plan:
Sort: c DESC NULLS FIRST, fetch=10
  Projection: hits.SearchEngineID, hits.ClientIP, count(Int64(1)) AS count(*) AS c, sum(hits.IsRefresh), avg(hits.ResolutionWidth)
    Aggregate: groupBy=[[hits.SearchEngineID, hits.ClientIP]], aggr=[[count(Int64(1)), sum(CAST(hits.IsRefresh AS Int64)), avg(CAST(hits.ResolutionWidth AS Float64))]]
      Projection: hits.ClientIP, hits.IsRefresh, hits.ResolutionWidth, hits.SearchEngineID
        Filter: hits.SearchPhrase != BinaryView("")
          TableScan: hits projection=[ClientIP, IsRefresh, ResolutionWidth, SearchEngineID, SearchPhrase], partial_filters=[hits.SearchPhrase != BinaryView("")]
physical_plan:
SortPreservingMergeExec: [c@2 DESC], fetch=10
  ProjectionExec: expr=[SearchEngineID@0 as SearchEngineID, ClientIP@1 as ClientIP, count(Int64(1))@2 as c, sum(hits.IsRefresh)@3 as sum(hits.IsRefresh), avg(hits.ResolutionWidth)@4 as avg(hits.ResolutionWidth)]
    SortExec: TopK(fetch=10), expr=[count(Int64(1))@2 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[SearchEngineID@0 as SearchEngineID, ClientIP@1 as ClientIP], aggr=[count(Int64(1)), sum(hits.IsRefresh), avg(hits.ResolutionWidth)]
        RepartitionExec: partitioning=Hash([SearchEngineID@0, ClientIP@1], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[SearchEngineID@3 as SearchEngineID, ClientIP@0 as ClientIP], aggr=[count(Int64(1)), sum(hits.IsRefresh), avg(hits.ResolutionWidth)]
            FilterExec: SearchPhrase@4 != , projection=[ClientIP@0, IsRefresh@1, ResolutionWidth@2, SearchEngineID@3]
              LifetimeExec
                LifetimeExec
                  LeaseExec: files=100
                    DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/cefb8f2b6191cc9a65c14c4b36c96fb8ec5ffafc040e0fb93f1552b3f1ac9546.parquet:0..394947676, <data-dir>/.flaredb-scan-leases/<lease>/efb767987c4ae882f8d67b60f5e6ea5 ...[line truncated]
```

#### Q32

```sql
SELECT "WatchID", "ClientIP", COUNT(*) AS c, SUM("IsRefresh"), AVG("ResolutionWidth") FROM hits WHERE "SearchPhrase" <> '' GROUP BY "WatchID", "ClientIP" ORDER BY c DESC LIMIT 10;
```

```text
logical_plan:
Sort: c DESC NULLS FIRST, fetch=10
  Projection: hits.WatchID, hits.ClientIP, count(Int64(1)) AS count(*) AS c, sum(hits.IsRefresh), avg(hits.ResolutionWidth)
    Aggregate: groupBy=[[hits.WatchID, hits.ClientIP]], aggr=[[count(Int64(1)), sum(CAST(hits.IsRefresh AS Int64)), avg(CAST(hits.ResolutionWidth AS Float64))]]
      Projection: hits.WatchID, hits.ClientIP, hits.IsRefresh, hits.ResolutionWidth
        Filter: hits.SearchPhrase != BinaryView("")
          TableScan: hits projection=[WatchID, ClientIP, IsRefresh, ResolutionWidth, SearchPhrase], partial_filters=[hits.SearchPhrase != BinaryView("")]
physical_plan:
SortPreservingMergeExec: [c@2 DESC], fetch=10
  ProjectionExec: expr=[WatchID@0 as WatchID, ClientIP@1 as ClientIP, count(Int64(1))@2 as c, sum(hits.IsRefresh)@3 as sum(hits.IsRefresh), avg(hits.ResolutionWidth)@4 as avg(hits.ResolutionWidth)]
    SortExec: TopK(fetch=10), expr=[count(Int64(1))@2 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[WatchID@0 as WatchID, ClientIP@1 as ClientIP], aggr=[count(Int64(1)), sum(hits.IsRefresh), avg(hits.ResolutionWidth)]
        RepartitionExec: partitioning=Hash([WatchID@0, ClientIP@1], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[WatchID@0 as WatchID, ClientIP@1 as ClientIP], aggr=[count(Int64(1)), sum(hits.IsRefresh), avg(hits.ResolutionWidth)]
            FilterExec: SearchPhrase@4 != , projection=[WatchID@0, ClientIP@1, IsRefresh@2, ResolutionWidth@3]
              LifetimeExec
                LifetimeExec
                  LeaseExec: files=100
                    DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/efb767987c4ae882f8d67b60f5e6ea5be37cbbeb5afff148b56eceffd9d01a94.parquet:0..430727544, <data-dir>/.flaredb-scan-leases/<lease>/cefb8f2b6191cc9a65c14c4b36c96fb ...[line truncated]
```

#### Q33

```sql
SELECT "WatchID", "ClientIP", COUNT(*) AS c, SUM("IsRefresh"), AVG("ResolutionWidth") FROM hits GROUP BY "WatchID", "ClientIP" ORDER BY c DESC LIMIT 10;
```

```text
logical_plan:
Sort: c DESC NULLS FIRST, fetch=10
  Projection: hits.WatchID, hits.ClientIP, count(Int64(1)) AS count(*) AS c, sum(hits.IsRefresh), avg(hits.ResolutionWidth)
    Aggregate: groupBy=[[hits.WatchID, hits.ClientIP]], aggr=[[count(Int64(1)), sum(CAST(hits.IsRefresh AS Int64)), avg(CAST(hits.ResolutionWidth AS Float64))]]
      TableScan: hits projection=[WatchID, ClientIP, IsRefresh, ResolutionWidth]
physical_plan:
SortPreservingMergeExec: [c@2 DESC], fetch=10
  ProjectionExec: expr=[WatchID@0 as WatchID, ClientIP@1 as ClientIP, count(Int64(1))@2 as c, sum(hits.IsRefresh)@3 as sum(hits.IsRefresh), avg(hits.ResolutionWidth)@4 as avg(hits.ResolutionWidth)]
    SortExec: TopK(fetch=10), expr=[count(Int64(1))@2 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[WatchID@0 as WatchID, ClientIP@1 as ClientIP], aggr=[count(Int64(1)), sum(hits.IsRefresh), avg(hits.ResolutionWidth)]
        RepartitionExec: partitioning=Hash([WatchID@0, ClientIP@1], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[WatchID@0 as WatchID, ClientIP@1 as ClientIP], aggr=[count(Int64(1)), sum(hits.IsRefresh), avg(hits.ResolutionWidth)]
            LifetimeExec
              LifetimeExec
                LeaseExec: files=100
                  DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/6cde544d5ff4bdbaf45becd4c83208fd9c2c947218a46663bf35c3cb70794221.parquet, <data-dir>/.flaredb-scan-leases/<lease>/d10ca87176a009ee22351c912b46402d588586f8c1e123 ...[line truncated]
```

#### Q34

```sql
SELECT "URL", COUNT(*) AS c FROM hits GROUP BY "URL" ORDER BY c DESC LIMIT 10;
```

```text
logical_plan:
Sort: c DESC NULLS FIRST, fetch=10
  Projection: hits.URL, count(Int64(1)) AS count(*) AS c
    Aggregate: groupBy=[[hits.URL]], aggr=[[count(Int64(1))]]
      TableScan: hits projection=[URL]
physical_plan:
SortPreservingMergeExec: [c@1 DESC], fetch=10
  ProjectionExec: expr=[URL@0 as URL, count(Int64(1))@1 as c]
    SortExec: TopK(fetch=10), expr=[count(Int64(1))@1 DESC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[URL@0 as URL], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([URL@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[URL@0 as URL], aggr=[count(Int64(1))]
            LifetimeExec
              LifetimeExec
                LeaseExec: files=100
                  DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/6cde544d5ff4bdbaf45becd4c83208fd9c2c947218a46663bf35c3cb70794221.parquet, <data-dir>/.flaredb-scan-leases/<lease>/d10ca87176a009ee22351c912b46402d588586f8c1e123 ...[line truncated]
```

#### Q35

```sql
SELECT 1, "URL", COUNT(*) AS c FROM hits GROUP BY 1, "URL" ORDER BY c DESC LIMIT 10;
```

```text
logical_plan:
Sort: c DESC NULLS FIRST, fetch=10
  Projection: Int64(1), hits.URL, count(Int64(1)) AS c
    Aggregate: groupBy=[[hits.URL]], aggr=[[count(Int64(1))]]
      TableScan: hits projection=[URL]
physical_plan:
SortPreservingMergeExec: [c@2 DESC], fetch=10
  SortExec: TopK(fetch=10), expr=[c@2 DESC], preserve_partitioning=[true]
    ProjectionExec: expr=[1 as Int64(1), URL@0 as URL, count(Int64(1))@1 as c]
      AggregateExec: mode=FinalPartitioned, gby=[URL@0 as URL], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([URL@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[URL@0 as URL], aggr=[count(Int64(1))]
            LifetimeExec
              LifetimeExec
                LeaseExec: files=100
                  DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/6cde544d5ff4bdbaf45becd4c83208fd9c2c947218a46663bf35c3cb70794221.parquet, <data-dir>/.flaredb-scan-leases/<lease>/d10ca87176a009ee22351c912b46402d588586f8c1e123 ...[line truncated]
```

#### Q36

```sql
SELECT "ClientIP", "ClientIP" - 1, "ClientIP" - 2, "ClientIP" - 3, COUNT(*) AS c FROM hits GROUP BY "ClientIP", "ClientIP" - 1, "ClientIP" - 2, "ClientIP" - 3 ORDER BY c DESC LIMIT 10;
```

```text
logical_plan:
Sort: c DESC NULLS FIRST, fetch=10
  Projection: hits.ClientIP, __common_expr_1 - Int64(1) AS hits.ClientIP - Int64(1), __common_expr_1 - Int64(2) AS hits.ClientIP - Int64(2), __common_expr_1 - Int64(3) AS hits.ClientIP - Int64(3), count(Int64(1)) AS c
    Projection: CAST(hits.ClientIP AS Int64) AS __common_expr_1, hits.ClientIP, count(Int64(1))
      Aggregate: groupBy=[[hits.ClientIP]], aggr=[[count(Int64(1))]]
        TableScan: hits projection=[ClientIP]
physical_plan:
SortPreservingMergeExec: [c@4 DESC], fetch=10
  SortExec: TopK(fetch=10), expr=[c@4 DESC], preserve_partitioning=[true]
    ProjectionExec: expr=[ClientIP@1 as ClientIP, __common_expr_1@0 - 1 as hits.ClientIP - Int64(1), __common_expr_1@0 - 2 as hits.ClientIP - Int64(2), __common_expr_1@0 - 3 as hits.ClientIP - Int64(3), count(Int64(1))@2 as c]
      ProjectionExec: expr=[CAST(ClientIP@0 AS Int64) as __common_expr_1, ClientIP@0 as ClientIP, count(Int64(1))@1 as count(Int64(1))]
        AggregateExec: mode=FinalPartitioned, gby=[ClientIP@0 as ClientIP], aggr=[count(Int64(1))]
          RepartitionExec: partitioning=Hash([ClientIP@0], 10), input_partitions=10
            AggregateExec: mode=Partial, gby=[ClientIP@0 as ClientIP], aggr=[count(Int64(1))]
              LifetimeExec
                LifetimeExec
                  LeaseExec: files=100
                    DataSourceExec: file_groups={10 groups: [[<data-dir>/.flaredb-scan-leases/<lease>/6cde544d5ff4bdbaf45becd4c83208fd9c2c947218a46663bf35c3cb70794221.parquet, <data-dir>/.flaredb-scan-leases/<lease>/d10ca87176a009ee22351c912b46402d588586f8c1e1 ...[line truncated]
```

#### Q37

```sql
SELECT "URL", COUNT(*) AS PageViews FROM hits WHERE "CounterID" = 62 AND "EventDate" >= '2013-07-01' AND "EventDate" <= '2013-07-31' AND "DontCountHits" = 0 AND "IsRefresh" = 0 AND "URL" <> '' GROUP BY "URL" ORDER BY PageViews DESC LIMIT 10;
```

```text
initial_logical_plan:
Limit: skip=0, fetch=10
  Sort: pageviews DESC NULLS FIRST
    Projection: hits.URL, count(Int64(1)) AS count(*) AS pageviews
      Aggregate: groupBy=[[hits.URL]], aggr=[[count(Int64(1))]]
        Filter: hits.CounterID = Int64(62) AND hits.EventDate >= Utf8("2013-07-01") AND hits.EventDate <= Utf8("2013-07-31") AND hits.DontCountHits = Int64(0) AND hits.IsRefresh = Int64(0) AND hits.URL != Utf8("")
          TableScan: hits
logical_plan after resolve_grouping_function:
SAME TEXT AS ABOVE
logical_plan after type_coercion:
Limit: skip=0, fetch=10
  Sort: pageviews DESC NULLS FIRST
    Projection: hits.URL, count(Int64(1)) AS count(*) AS pageviews
      Aggregate: groupBy=[[hits.URL]], aggr=[[count(Int64(1))]]
        Filter: CAST(hits.CounterID AS Int64) = Int64(62) AND hits.EventDate >= CAST(Utf8("2013-07-01") AS UInt16) AND hits.EventDate <= CAST(Utf8("2013-07-31") AS UInt16) AND CAST(hits.DontCountHits AS Int64) = Int64(0) AND CAST(hits.IsRefresh AS Int64) = Int ...[line truncated]
          TableScan: hits
analyzed_logical_plan:
SAME TEXT AS ABOVE
logical_plan after rewrite_set_comparison:
SAME TEXT AS ABOVE
logical_plan after optimize_unions:
SAME TEXT AS ABOVE
logical_plan after unions_to_filter:
SAME TEXT AS ABOVE
logical_plan after Optimizer rule 'simplify_expressions' failed:
Arrow error: Cast error: Cannot cast string '2013-07-01' to value of UInt16 type
```

#### Q38

```sql
SELECT "Title", COUNT(*) AS PageViews FROM hits WHERE "CounterID" = 62 AND "EventDate" >= '2013-07-01' AND "EventDate" <= '2013-07-31' AND "DontCountHits" = 0 AND "IsRefresh" = 0 AND "Title" <> '' GROUP BY "Title" ORDER BY PageViews DESC LIMIT 10;
```

```text
initial_logical_plan:
Limit: skip=0, fetch=10
  Sort: pageviews DESC NULLS FIRST
    Projection: hits.Title, count(Int64(1)) AS count(*) AS pageviews
      Aggregate: groupBy=[[hits.Title]], aggr=[[count(Int64(1))]]
        Filter: hits.CounterID = Int64(62) AND hits.EventDate >= Utf8("2013-07-01") AND hits.EventDate <= Utf8("2013-07-31") AND hits.DontCountHits = Int64(0) AND hits.IsRefresh = Int64(0) AND hits.Title != Utf8("")
          TableScan: hits
logical_plan after resolve_grouping_function:
SAME TEXT AS ABOVE
logical_plan after type_coercion:
Limit: skip=0, fetch=10
  Sort: pageviews DESC NULLS FIRST
    Projection: hits.Title, count(Int64(1)) AS count(*) AS pageviews
      Aggregate: groupBy=[[hits.Title]], aggr=[[count(Int64(1))]]
        Filter: CAST(hits.CounterID AS Int64) = Int64(62) AND hits.EventDate >= CAST(Utf8("2013-07-01") AS UInt16) AND hits.EventDate <= CAST(Utf8("2013-07-31") AS UInt16) AND CAST(hits.DontCountHits AS Int64) = Int64(0) AND CAST(hits.IsRefresh AS Int64) = Int ...[line truncated]
          TableScan: hits
analyzed_logical_plan:
SAME TEXT AS ABOVE
logical_plan after rewrite_set_comparison:
SAME TEXT AS ABOVE
logical_plan after optimize_unions:
SAME TEXT AS ABOVE
logical_plan after unions_to_filter:
SAME TEXT AS ABOVE
logical_plan after Optimizer rule 'simplify_expressions' failed:
Arrow error: Cast error: Cannot cast string '2013-07-01' to value of UInt16 type
```

#### Q39

```sql
SELECT "URL", COUNT(*) AS PageViews FROM hits WHERE "CounterID" = 62 AND "EventDate" >= '2013-07-01' AND "EventDate" <= '2013-07-31' AND "IsRefresh" = 0 AND "IsLink" <> 0 AND "IsDownload" = 0 GROUP BY "URL" ORDER BY PageViews DESC LIMIT 10 OFFSET 1000;
```

```text
initial_logical_plan:
Limit: skip=1000, fetch=10
  Sort: pageviews DESC NULLS FIRST
    Projection: hits.URL, count(Int64(1)) AS count(*) AS pageviews
      Aggregate: groupBy=[[hits.URL]], aggr=[[count(Int64(1))]]
        Filter: hits.CounterID = Int64(62) AND hits.EventDate >= Utf8("2013-07-01") AND hits.EventDate <= Utf8("2013-07-31") AND hits.IsRefresh = Int64(0) AND hits.IsLink != Int64(0) AND hits.IsDownload = Int64(0)
          TableScan: hits
logical_plan after resolve_grouping_function:
SAME TEXT AS ABOVE
logical_plan after type_coercion:
Limit: skip=1000, fetch=10
  Sort: pageviews DESC NULLS FIRST
    Projection: hits.URL, count(Int64(1)) AS count(*) AS pageviews
      Aggregate: groupBy=[[hits.URL]], aggr=[[count(Int64(1))]]
        Filter: CAST(hits.CounterID AS Int64) = Int64(62) AND hits.EventDate >= CAST(Utf8("2013-07-01") AS UInt16) AND hits.EventDate <= CAST(Utf8("2013-07-31") AS UInt16) AND CAST(hits.IsRefresh AS Int64) = Int64(0) AND CAST(hits.IsLink AS Int64) != Int64(0)  ...[line truncated]
          TableScan: hits
analyzed_logical_plan:
SAME TEXT AS ABOVE
logical_plan after rewrite_set_comparison:
SAME TEXT AS ABOVE
logical_plan after optimize_unions:
SAME TEXT AS ABOVE
logical_plan after unions_to_filter:
SAME TEXT AS ABOVE
logical_plan after Optimizer rule 'simplify_expressions' failed:
Arrow error: Cast error: Cannot cast string '2013-07-01' to value of UInt16 type
```

#### Q40

```sql
SELECT "TraficSourceID", "SearchEngineID", "AdvEngineID", CASE WHEN ("SearchEngineID" = 0 AND "AdvEngineID" = 0) THEN "Referer" ELSE '' END AS Src, "URL" AS Dst, COUNT(*) AS PageViews FROM hits WHERE "CounterID" = 62 AND "EventDate" >= '2013-07-01' AND "EventD ...[line truncated]
```

```text
initial_logical_plan:
Limit: skip=1000, fetch=10
  Sort: pageviews DESC NULLS FIRST
    Projection: hits.TraficSourceID, hits.SearchEngineID, hits.AdvEngineID, CASE WHEN hits.SearchEngineID = Int64(0) AND hits.AdvEngineID = Int64(0) THEN hits.Referer ELSE Utf8("") END AS src, hits.URL AS dst, count(Int64(1)) AS count(*) AS pageviews
      Aggregate: groupBy=[[hits.TraficSourceID, hits.SearchEngineID, hits.AdvEngineID, CASE WHEN hits.SearchEngineID = Int64(0) AND hits.AdvEngineID = Int64(0) THEN hits.Referer ELSE Utf8("") END, hits.URL]], aggr=[[count(Int64(1))]]
        Filter: hits.CounterID = Int64(62) AND hits.EventDate >= Utf8("2013-07-01") AND hits.EventDate <= Utf8("2013-07-31") AND hits.IsRefresh = Int64(0)
          TableScan: hits
logical_plan after resolve_grouping_function:
SAME TEXT AS ABOVE
logical_plan after type_coercion:
Limit: skip=1000, fetch=10
  Sort: pageviews DESC NULLS FIRST
    Projection: hits.TraficSourceID, hits.SearchEngineID, hits.AdvEngineID, CASE WHEN hits.SearchEngineID = Int64(0) AND hits.AdvEngineID = Int64(0) THEN hits.Referer ELSE Utf8("") END AS src, hits.URL AS dst, count(Int64(1)) AS count(*) AS pageviews
      Aggregate: groupBy=[[hits.TraficSourceID, hits.SearchEngineID, hits.AdvEngineID, CASE WHEN CAST(hits.SearchEngineID AS Int64) = Int64(0) AND CAST(hits.AdvEngineID AS Int64) = Int64(0) THEN hits.Referer ELSE CAST(Utf8("") AS BinaryView) END, hits.URL]], a ...[line truncated]
        Filter: CAST(hits.CounterID AS Int64) = Int64(62) AND hits.EventDate >= CAST(Utf8("2013-07-01") AS UInt16) AND hits.EventDate <= CAST(Utf8("2013-07-31") AS UInt16) AND CAST(hits.IsRefresh AS Int64) = Int64(0)
          TableScan: hits
analyzed_logical_plan:
SAME TEXT AS ABOVE
logical_plan after rewrite_set_comparison:
SAME TEXT AS ABOVE
logical_plan after optimize_unions:
SAME TEXT AS ABOVE
logical_plan after unions_to_filter:
SAME TEXT AS ABOVE
logical_plan after Optimizer rule 'simplify_expressions' failed:
Arrow error: Cast error: Cannot cast string '2013-07-01' to value of UInt16 type
```

#### Q41

```sql
SELECT "URLHash", "EventDate", COUNT(*) AS PageViews FROM hits WHERE "CounterID" = 62 AND "EventDate" >= '2013-07-01' AND "EventDate" <= '2013-07-31' AND "IsRefresh" = 0 AND "TraficSourceID" IN (-1, 6) AND "RefererHash" = 3594120000172545465 GROUP BY "URLHash" ...[line truncated]
```

```text
initial_logical_plan:
Limit: skip=100, fetch=10
  Sort: pageviews DESC NULLS FIRST
    Projection: hits.URLHash, hits.EventDate, count(Int64(1)) AS count(*) AS pageviews
      Aggregate: groupBy=[[hits.URLHash, hits.EventDate]], aggr=[[count(Int64(1))]]
        Filter: hits.CounterID = Int64(62) AND hits.EventDate >= Utf8("2013-07-01") AND hits.EventDate <= Utf8("2013-07-31") AND hits.IsRefresh = Int64(0) AND hits.TraficSourceID IN ([Int64(-1), Int64(6)]) AND hits.RefererHash = Int64(3594120000172545465)
          TableScan: hits
logical_plan after resolve_grouping_function:
SAME TEXT AS ABOVE
logical_plan after type_coercion:
Limit: skip=100, fetch=10
  Sort: pageviews DESC NULLS FIRST
    Projection: hits.URLHash, hits.EventDate, count(Int64(1)) AS count(*) AS pageviews
      Aggregate: groupBy=[[hits.URLHash, hits.EventDate]], aggr=[[count(Int64(1))]]
        Filter: CAST(hits.CounterID AS Int64) = Int64(62) AND hits.EventDate >= CAST(Utf8("2013-07-01") AS UInt16) AND hits.EventDate <= CAST(Utf8("2013-07-31") AS UInt16) AND CAST(hits.IsRefresh AS Int64) = Int64(0) AND CAST(hits.TraficSourceID AS Int64) IN ( ...[line truncated]
          TableScan: hits
analyzed_logical_plan:
SAME TEXT AS ABOVE
logical_plan after rewrite_set_comparison:
SAME TEXT AS ABOVE
logical_plan after optimize_unions:
SAME TEXT AS ABOVE
logical_plan after unions_to_filter:
SAME TEXT AS ABOVE
logical_plan after Optimizer rule 'simplify_expressions' failed:
Arrow error: Cast error: Cannot cast string '2013-07-01' to value of UInt16 type
```

#### Q42

```sql
SELECT "WindowClientWidth", "WindowClientHeight", COUNT(*) AS PageViews FROM hits WHERE "CounterID" = 62 AND "EventDate" >= '2013-07-01' AND "EventDate" <= '2013-07-31' AND "IsRefresh" = 0 AND "DontCountHits" = 0 AND "URLHash" = 2868770270353813622 GROUP BY "W ...[line truncated]
```

```text
initial_logical_plan:
Limit: skip=10000, fetch=10
  Sort: pageviews DESC NULLS FIRST
    Projection: hits.WindowClientWidth, hits.WindowClientHeight, count(Int64(1)) AS count(*) AS pageviews
      Aggregate: groupBy=[[hits.WindowClientWidth, hits.WindowClientHeight]], aggr=[[count(Int64(1))]]
        Filter: hits.CounterID = Int64(62) AND hits.EventDate >= Utf8("2013-07-01") AND hits.EventDate <= Utf8("2013-07-31") AND hits.IsRefresh = Int64(0) AND hits.DontCountHits = Int64(0) AND hits.URLHash = Int64(2868770270353813622)
          TableScan: hits
logical_plan after resolve_grouping_function:
SAME TEXT AS ABOVE
logical_plan after type_coercion:
Limit: skip=10000, fetch=10
  Sort: pageviews DESC NULLS FIRST
    Projection: hits.WindowClientWidth, hits.WindowClientHeight, count(Int64(1)) AS count(*) AS pageviews
      Aggregate: groupBy=[[hits.WindowClientWidth, hits.WindowClientHeight]], aggr=[[count(Int64(1))]]
        Filter: CAST(hits.CounterID AS Int64) = Int64(62) AND hits.EventDate >= CAST(Utf8("2013-07-01") AS UInt16) AND hits.EventDate <= CAST(Utf8("2013-07-31") AS UInt16) AND CAST(hits.IsRefresh AS Int64) = Int64(0) AND CAST(hits.DontCountHits AS Int64) = Int ...[line truncated]
          TableScan: hits
analyzed_logical_plan:
SAME TEXT AS ABOVE
logical_plan after rewrite_set_comparison:
SAME TEXT AS ABOVE
logical_plan after optimize_unions:
SAME TEXT AS ABOVE
logical_plan after unions_to_filter:
SAME TEXT AS ABOVE
logical_plan after Optimizer rule 'simplify_expressions' failed:
Arrow error: Cast error: Cannot cast string '2013-07-01' to value of UInt16 type
```

#### Q43

```sql
SELECT DATE_TRUNC('minute', to_timestamp_seconds("EventTime")) AS M, COUNT(*) AS PageViews FROM hits WHERE "CounterID" = 62 AND "EventDate" >= '2013-07-14' AND "EventDate" <= '2013-07-15' AND "IsRefresh" = 0 AND "DontCountHits" = 0 GROUP BY DATE_TRUNC('minute' ...[line truncated]
```

```text
initial_logical_plan:
Limit: skip=1000, fetch=10
  Sort: date_trunc(Utf8("minute"), m) ASC NULLS LAST
    Projection: date_trunc(Utf8("minute"),to_timestamp_seconds(hits.EventTime)) AS m, count(Int64(1)) AS count(*) AS pageviews
      Aggregate: groupBy=[[date_trunc(Utf8("minute"), to_timestamp_seconds(hits.EventTime))]], aggr=[[count(Int64(1))]]
        Filter: hits.CounterID = Int64(62) AND hits.EventDate >= Utf8("2013-07-14") AND hits.EventDate <= Utf8("2013-07-15") AND hits.IsRefresh = Int64(0) AND hits.DontCountHits = Int64(0)
          TableScan: hits
logical_plan after resolve_grouping_function:
SAME TEXT AS ABOVE
logical_plan after type_coercion:
Limit: skip=1000, fetch=10
  Sort: date_trunc(Utf8("minute"), m) ASC NULLS LAST
    Projection: date_trunc(Utf8("minute"),to_timestamp_seconds(hits.EventTime)) AS m, count(Int64(1)) AS count(*) AS pageviews
      Aggregate: groupBy=[[date_trunc(Utf8("minute"), to_timestamp_seconds(hits.EventTime))]], aggr=[[count(Int64(1))]]
        Filter: CAST(hits.CounterID AS Int64) = Int64(62) AND hits.EventDate >= CAST(Utf8("2013-07-14") AS UInt16) AND hits.EventDate <= CAST(Utf8("2013-07-15") AS UInt16) AND CAST(hits.IsRefresh AS Int64) = Int64(0) AND CAST(hits.DontCountHits AS Int64) = Int ...[line truncated]
          TableScan: hits
analyzed_logical_plan:
SAME TEXT AS ABOVE
logical_plan after rewrite_set_comparison:
SAME TEXT AS ABOVE
logical_plan after optimize_unions:
SAME TEXT AS ABOVE
logical_plan after unions_to_filter:
SAME TEXT AS ABOVE
logical_plan after Optimizer rule 'simplify_expressions' failed:
Arrow error: Cast error: Cannot cast string '2013-07-14' to value of UInt16 type
```

