#!/bin/bash
# Per-query medians, p95s and run-to-run spread from two or more --flaredb-only runs.
#
# Usage:
#   ./benchmarks/baseline_report.sh results/<run1>-flaredb.tsv results/<run2>-flaredb.tsv [...]
#
# Prints a markdown table. Spread = (largest median - smallest median) across the
# runs, in ms and as a percentage of the smallest median: a later run that lands
# inside that band is "within noise".

set -e

if [ $# -lt 2 ]; then
  echo "usage: $0 run1-flaredb.tsv run2-flaredb.tsv [run3-flaredb.tsv ...]" >&2
  exit 2
fi

out=$(mktemp)
trap 'rm -f "$out"' EXIT

awk -F'\t' -v nruns="$#" '
  FNR == 1 { run++ }
  {
    q = $1
    if (run == 1) { order[++n] = q; cat[q] = $2; path[q] = $7; segs[q] = $8; rows[q] = $6 }
    med[q, run] = $3; p95[q, run] = $4; st[q, run] = $5
  }
  END {
    h1 = "| # | Category |"; h2 = "|---|----------|"
    for (r = 1; r <= nruns; r++) { h1 = h1 " Run " r " median (ms) |"; h2 = h2 "------:|" }
    for (r = 1; r <= nruns; r++) { h1 = h1 " Run " r " p95 (ms) |"; h2 = h2 "------:|" }
    print h1 " Spread (ms) | Spread (%) | Status | Rows | Path | Segs |"
    print h2 "------:|------:|--------|-----:|------|-----:|"
    for (i = 1; i <= n; i++) {
      q = order[i]; line = "| " q " | " cat[q] " |"; failed = 0; status = st[q, 1]
      lo = med[q, 1] + 0; hi = lo
      for (r = 1; r <= nruns; r++) {
        line = line " " med[q, r] " |"
        if (med[q, r] == "FAIL") failed = 1
        else { v = med[q, r] + 0; if (v < lo) lo = v; if (v > hi) hi = v }
        if (st[q, r] != status) status = status "/" st[q, r]
      }
      for (r = 1; r <= nruns; r++) line = line " " p95[q, r] " |"
      if (failed) line = line " - | - |"
      else printf "%s %.2f | %.1f |", line, hi - lo, (lo > 0) ? (hi - lo) / lo * 100 : 0
      if (failed) printf "%s", line
      print " " status " | " rows[q] " | " path[q] " | " segs[q] " |"
    }
  }' "$@" > "$out"

# Header (2 lines) first, then the rows in query order (Q46 is measured last).
head -n 2 "$out"
tail -n +3 "$out" | sort
