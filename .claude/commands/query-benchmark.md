# Query Benchmark: Pinot vs FlareDB

Compare every dashboard query against both Pinot and FlareDB in production.

Use when asked to "benchmark queries", "compare pinot vs flare", "query benchmark",
"run the benchmark", or "compare query performance".

## Instructions

**MANDATORY: Use the existing benchmark script at `benchmarks/query_benchmark.sh`. Do NOT write ad-hoc bash loops.**

### Step 1: Ensure port-forwards are active

```bash
# Check if port-forwards are already running
ss -tlnp | grep -E '18099|28099'

# If not, start them:
kubectl port-forward svc/pinot-broker 18099:8099 -n data-pipeline &
kubectl port-forward svc/flaredb 28099:8099 -n data-pipeline &
```

Verify both respond before proceeding:
```bash
curl -s http://localhost:18099/query/sql -X POST -H 'Content-Type: application/json' -d '{"sql":"SELECT 1"}' | jq '.timeUsedMs'
curl -s http://localhost:28099/query/sql -X POST -H 'Content-Type: application/json' -d '{"sql":"SELECT 1"}' | jq '.result_table'
```

### Step 2: Run the benchmark script

```bash
bash benchmarks/query_benchmark.sh
```

The script handles everything: dynamic value lookup, warm-up, 30 runs per query, median calculation, EXPLAIN-based query path detection, value comparison between systems, and writes results to `benchmarks/results/<timestamp>.md`.

Optional: pass `--runs N` to change iteration count (default 30).

### Step 3: Read and present the results

Read the output file the script reports (e.g. `benchmarks/results/20260605-012345.md`) and present it to the user.

Add a summary section comparing against the most recent previous benchmark if one exists in `benchmarks/results/`. Highlight:
- Queries that improved (lower ratio vs previous run)
- Queries that regressed (higher ratio vs previous run)
- Any queries that changed query path (e.g. df-scan → seg-query)
- Any new failures or fixes

### Notes

- The script uses curl wall-clock time (includes network to k8s pod) — consistent across both backends.
- EXPLAIN output captures the FlareDB query path: `seg-query` (star-tree), `metadata` (pre-computed), or `df-scan` (DataFusion fallback).
- The results table now includes a **Verdict** column: `OK` (values match), `MISMATCH(...)` (divergence with detail), `PARSE-ERROR` (comparison failed), or `N/A` (one side errored, timing only).  `DISTINCTCOUNTHLL` queries use a 5%-or-floor-5 tolerance; all other aggregates require exact equality.
- The script exits non-zero if any query produces a VALUE-MISMATCH.  A mismatch summary is appended to the results file and printed to stderr.
- If the script fails, debug the script — do not rewrite it inline.
