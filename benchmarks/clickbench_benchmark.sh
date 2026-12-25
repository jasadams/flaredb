#!/bin/bash
# ClickBench benchmark against a running FlareDB (FLA-218).
#
# Runs every query of a ClickBench queries file (one SQL statement per line, for
# example DataFusion's `queries.sql`, unchanged) N times each over HTTP, records
# each query's EXPLAIN, and writes per-query medians in the same TSV layout as
# `query_benchmark.sh --flaredb-only`, so `baseline_report.sh` can compute the
# run-to-run spread of two runs.
#
# Usage:
#   ./benchmarks/clickbench_benchmark.sh --queries ~/datasets/clickbench/queries.sql \
#       --runs 3 --out benchmarks/results/clickbench-run1 [--url http://localhost:28099]
#   ./benchmarks/clickbench_benchmark.sh --queries Q.sql --explain-only --out PREFIX
#
# Outputs (PREFIX is --out):
#   PREFIX-flaredb.tsv        num, category, median ms, p95 ms, status, rows, path, segments
#   PREFIX-flaredb-times.tsv  num, then every timed run in order, in ms
#   PREFIX-flaredb-plans.md   each query and its EXPLAIN
#   PREFIX-flaredb-errors.txt queries that failed or returned an error, with the message
#
# The median is element int(N/2) of the ascending sort (the middle one for odd N).
# The p95 is only reported when N >= 20; for a smaller N it is "-".
# A run that does not return HTTP 200 makes the query FAIL; it is never timed as a win.
# Timings are wall-clock `curl` times over HTTP, including JSON encoding.
#
# Needs: curl, jq, awk.

set -u

QUERIES=""
RUNS=3
OUT=""
FLARE_URL=${FLARE_URL:-http://localhost:28099}
MAX_TIME=${CLICKBENCH_CURL_MAX_TIME:-900}
EXPLAIN_ONLY=0

while [ $# -gt 0 ]; do
  case "$1" in
    --queries) shift; QUERIES="$1" ;;
    --runs) shift; RUNS="$1" ;;
    --out) shift; OUT="$1" ;;
    --url) shift; FLARE_URL="$1" ;;
    --explain-only) EXPLAIN_ONLY=1 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
  shift
done
[ -r "$QUERIES" ] && [ -n "$OUT" ] || { echo "usage: $0 --queries FILE --out PREFIX [--runs N] [--url URL] [--explain-only]" >&2; exit 2; }
case "$RUNS" in ''|*[!0-9]*|0) echo "--runs must be a positive integer" >&2; exit 2 ;; esac

mkdir -p "$(dirname "$OUT")"
TSV="${OUT}-flaredb.tsv"; TIMES="${OUT}-flaredb-times.tsv"
PLANS="${OUT}-flaredb-plans.md"; ERRORS="${OUT}-flaredb-errors.txt"
: > "$TSV"; : > "$TIMES"; : > "$PLANS"; : > "$ERRORS"
BODY=$(mktemp); trap 'rm -f "$BODY"' EXIT

echo "ClickBench: $(date -u +%FT%TZ) url=$FLARE_URL runs=$RUNS queries=$QUERIES" >&2
# Wait until the server answers /health (it validates every segment first).
for _ in $(seq 1 120); do
  curl -sf -m 5 "$FLARE_URL/health" >&2 && break
  sleep 2
done
echo >&2

post() { # $1 = sql; writes the body to $BODY, prints "<http_code> <seconds>"
  jq -n --arg sql "$1" '{sql: $sql}' | curl -s -o "$BODY" --max-time "$MAX_TIME" \
    -w '%{http_code} %{time_total}' -X POST "$FLARE_URL/query/sql" \
    -H 'Content-Type: application/json' -d @- || printf '000 0'
}

num=0
while IFS= read -r sql || [ -n "$sql" ]; do
  [ -z "$sql" ] && continue
  num=$((num + 1))
  q=$(printf 'Q%02d' "$num")

  # EXPLAIN first: a query that kills the server still leaves its plan behind.
  read -r ecode _ < <(post "EXPLAIN $sql")
  if [ "$ecode" = 200 ]; then
    plan=$(jq -r '(.result_table.rows // [])[] | "\(.[0]):\n\(.[1])"' "$BODY" 2>/dev/null)
    [ -z "$plan" ] && plan="(no EXPLAIN rows: $(jq -r '.error // "empty"' "$BODY" 2>/dev/null))"
  else
    plan="(EXPLAIN failed, HTTP $ecode: $(head -c 300 "$BODY"))"
  fi
  path="?"; segs="-"
  if echo "$plan" | grep -q "StarTreeStateExec"; then
    path="seg-query"; segs=$(echo "$plan" | grep -o 'segments=[0-9]*' | head -1 | cut -d= -f2)
  elif echo "$plan" | grep -q "PlaceholderRowExec"; then
    path="metadata"; segs="0"
  elif echo "$plan" | grep -q "DataSourceExec"; then
    path="df-scan"; segs=$(echo "$plan" | grep -o 'LeaseExec: files=[0-9]*' | head -1 | cut -d= -f2)
    [ -z "$segs" ] && segs="-"
  fi
  { echo "### $q"; echo; echo '```sql'; echo "$sql"; echo '```'; echo; echo '```text'; echo "$plan"; echo '```'; echo; } >> "$PLANS"

  if [ "$EXPLAIN_ONLY" = 1 ]; then
    printf '%s\tclickbench\t-\t-\tEXPLAIN\t-\t%s\t%s\n' "$q" "$path" "$segs" >> "$TSV"
    echo "$q explain $path $segs" >&2
    continue
  fi

  times=(); bad=0; rows="-"; err=""
  for i in $(seq 1 "$RUNS"); do
    read -r code secs < <(post "$sql")
    if [ "$code" != 200 ]; then
      bad=$((bad + 1))
      [ -z "$err" ] && err="HTTP $code: $(jq -r '.error // empty' "$BODY" 2>/dev/null | head -c 300)"
      [ -z "$err" ] || [ "$err" = "HTTP $code: " ] && err="HTTP $code: $(head -c 300 "$BODY")"
      continue
    fi
    if [ "$i" = 1 ]; then
      jq -e '.result_table' "$BODY" >/dev/null 2>&1 || { bad=$((bad + 1)); err="malformed response: $(head -c 200 "$BODY")"; continue; }
      rows=$(jq -r '(.result_table.rows // []) | length' "$BODY")
    fi
    times+=("$(awk -v s="$secs" 'BEGIN { printf "%.2f", s * 1000 }')")
  done

  if [ "$bad" -gt 0 ]; then
    median="FAIL"; p95="FAIL"; status="ERROR"
    echo "$q ERROR ($bad of $RUNS runs): $err" | tee -a "$ERRORS" >&2
  else
    status="OK"
    [ "$rows" = 0 ] && status="EMPTY"
    read -r median p95 < <(printf '%s\n' "${times[@]}" | sort -n | awk -v n="$RUNS" '
      { t[NR] = $1 }
      END { m = t[int(n / 2) + 1]; k = int((n * 95 + 99) / 100)
            printf "%.2f %s\n", m, (n >= 20 ? sprintf("%.2f", t[k]) : "-") }')
  fi
  printf '%s\tclickbench\t%s\t%s\t%s\t%s\t%s\t%s\n' "$q" "$median" "$p95" "$status" "$rows" "$path" "$segs" >> "$TSV"
  { printf '%s' "$q"; [ ${#times[@]} -gt 0 ] && printf '\t%s' "${times[@]}"; echo; } >> "$TIMES"
  echo "$q $status median=${median}ms runs=[${times[*]:-}] rows=$rows $path" >&2
done < "$QUERIES"

echo "done: $num queries -> $TSV" >&2
