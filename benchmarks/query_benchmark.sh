#!/bin/bash
# Query Benchmark: Pinot vs FlareDB
# Runs all 48 dashboard queries 30 times each against both backends.
# Results logged to benchmarks/results/<timestamp>.md
#
# Usage:
#   ./benchmarks/query_benchmark.sh [--runs N]
#
# Prerequisites:
#   kubectl port-forward svc/pinot-broker 18099:8099 -n data-pipeline &
#   kubectl port-forward svc/flaredb 28099:8099 -n data-pipeline &

set -e

RUNS=${1:-30}
RESULTS_DIR="$(dirname "$0")/results"
mkdir -p "$RESULTS_DIR"

TIMESTAMP=$(date -u +"%Y%m%d-%H%M%S")
FLARE_VERSION=$(curl -s http://localhost:28099/health 2>/dev/null | jq -r '"\(.version // "unknown") (\(.image_tag // "unknown"))"' 2>/dev/null || echo "unknown")
OUTFILE="$RESULTS_DIR/${TIMESTAMP}.md"

# Value-comparison state: temp files survive subshell boundaries; MISMATCHES
# accumulates query numbers that diverge; LAST_VERDICT is set by compare_result.
_PBODY=$(mktemp)
_FBODY=$(mktemp)
trap 'rm -f "$_PBODY" "$_FBODY"' EXIT
MISMATCHES=()
LAST_VERDICT="OK"

# Fetch dynamic values from Pinot
CANONICAL=$(curl -s -X POST http://localhost:18099/query/sql -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT canonical_id FROM events WHERE tenant_id = '\''acme-corp'\'' LIMIT 1"}' | jq -r '.resultTable.rows[0][0]' 2>/dev/null)
EVENT_ROW=$(curl -s -X POST http://localhost:18099/query/sql -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT event_id, event_time FROM events WHERE tenant_id = '\''acme-corp'\'' ORDER BY event_time DESC LIMIT 1"}')
EVENT_ID=$(echo "$EVENT_ROW" | jq -r '.resultTable.rows[0][0]' 2>/dev/null)
EVENT_TIME=$(echo "$EVENT_ROW" | jq -r '.resultTable.rows[0][1]' 2>/dev/null)
# event_date = the day portion of event_time; the real event-detail page filters
# on the coarse event_date derived from the ?t= URL param, NOT the exact event_time.
EVENT_DATE=$(echo "$EVENT_TIME" | cut -d' ' -f1)

T30M=$(date -u -d "30 minutes ago" +"%Y-%m-%d %H:%M:%S.000")
T24H=$(date -u -d "24 hours ago" +"%Y-%m-%d %H:%M:%S.000")
T7D=$(date -u -d "7 days ago" +"%Y-%m-%d %H:%M:%S.000")
T30D=$(date -u -d "30 days ago" +"%Y-%m-%d %H:%M:%S.000")
T90D=$(date -u -d "90 days ago" +"%Y-%m-%d %H:%M:%S.000")

echo "Benchmark: $TIMESTAMP | FlareDB: $FLARE_VERSION | Runs: $RUNS" >&2
echo "canonical_id=$CANONICAL event_id=$EVENT_ID" >&2

run_median() {
  local endpoint="$1"
  local sql="$2"
  local header="$3"
  local times=()
  for i in $(seq 1 $RUNS); do
    local t
    if [ -n "$header" ]; then
      t=$(curl -s -o /dev/null -w '%{time_total}' -X POST "$endpoint" \
        -H 'Content-Type: application/json' -H "$header" \
        -d "{\"sql\":\"$sql\"}")
    else
      t=$(curl -s -o /dev/null -w '%{time_total}' -X POST "$endpoint" \
        -H 'Content-Type: application/json' \
        -d "{\"sql\":\"$sql\"}")
    fi
    local ms=$(echo "$t * 1000" | bc | cut -d. -f1)
    times+=("$ms")
  done
  IFS=$'\n' sorted=($(sort -n <<<"${times[*]}")); unset IFS
  echo "${sorted[$((RUNS/2))]}"
}

# Run the query once and verify the response is a real result, not an error.
# A timed benchmark of an error response is meaningless — error responses
# return in 1-2ms and masquerade as wins (this masked the FLA-88 incident).
# Prints nothing on success; prints the error message on failure.
check_query() {
  local endpoint="$1"
  local sql="$2"
  local backend="$3"
  local body
  body=$(curl -s -X POST "$endpoint" -H 'Content-Type: application/json' \
    -d "{\"sql\":\"$sql\"}")

  if [ "$backend" = "pinot" ]; then
    # Capture body for value comparison (file write survives the subshell).
    printf '%s' "$body" > "$_PBODY"
    # Pinot reports errors via a non-empty exceptions array.
    echo "$body" | jq -r '(.exceptions // [])[0].message // empty' 2>/dev/null | head -1
  else
    printf '%s' "$body" > "$_FBODY"
    # FlareDB reports errors as {"error": "..."}; a valid response has
    # result_table.
    local err
    err=$(echo "$body" | jq -r '.error // empty' 2>/dev/null | head -1)
    if [ -n "$err" ]; then
      echo "$err"
    elif ! echo "$body" | jq -e '.result_table' > /dev/null 2>&1; then
      echo "malformed response (no result_table): ${body:0:120}"
    fi
  fi
}

# Compare the result VALUES from the pre-timing check_query run.
# Reads $_PBODY (Pinot) and $_FBODY (FlareDB) written by check_query.
# Sets LAST_VERDICT and appends to MISMATCHES on divergence.
# Must be called directly (not in a subshell) to update globals.
#
# HLL tolerance rationale: DISTINCTCOUNTHLL is approximate by design on both
# sides (Pinot and FlareDB both use HyperLogLog++).  For log2m=8 (256
# registers) the true standard error is σ = 1.04/√256 ≈ 6.5% — two
# independent estimates can diverge by up to ~9.2% (6.5%×√2) in the normal
# case, and a 2σ tail reach ~13%.  A 15% relative tolerance (2σ + margin)
# floored at 5 absolute catches gross divergences like the FLA-90 bug class
# (0 vs 17188: diff 17188 >> tol 2578) while passing legitimate approximation.
compare_result() {
  local num="$1"
  local sql="$2"
  LAST_VERDICT="OK"

  local is_hll=0
  echo "$sql" | grep -qi "DISTINCTCOUNTHLL" && is_hll=1

  local result
  result=$(jq -rn \
    --arg pb "$(cat "$_PBODY")" \
    --arg fb "$(cat "$_FBODY")" \
    --argjson hll "$is_hll" \
    'def safe_num(v): if (v|type)=="number" then v elif (v|type)=="string" then (v|tonumber? // 0) else 0 end;
     def hll_ok(p;f): (safe_num(p)) as $p|(safe_num(f)) as $f|
       (if $p>$f then $p-$f else $f-$p end) as $diff|
       ([$p,$f]|max) as $bigger|
       (if $bigger*0.15<5 then 5 else $bigger*0.15 end) as $tol|
       $diff<=$tol;
     ($pb|try fromjson catch {}) as $pj|
     ($fb|try fromjson catch {}) as $fj|
     ($pj.resultTable.rows//[]) as $pr|
     ($fj.result_table.rows//[]) as $fr|
     ($pr|length) as $pc|($fr|length) as $fc|
     if $pc!=$fc then "MISMATCH(rows:p=\($pc),f=\($fc))"
     elif $pc==0 then "OK"
     else
       ($pr|sort_by(.[0]|tostring)) as $ps|
       ($fr|sort_by(.[0]|tostring)) as $fs|
       [range($pc)|. as $i|
         ($ps[$i]) as $prow|($fs[$i]) as $frow|
         ($prow|length) as $nc|
         range($nc)|. as $j|
         ($prow[$j]) as $pv|($frow[$j]) as $fv|
         if ($hll==1) and ($pc==1 or $j>0)
         then if hll_ok($pv;$fv) then empty
              else {i:$i,j:$j,key:($prow[0]|tostring),pv:($pv|tostring),fv:($fv|tostring)} end
         else if ($pv|tostring)==($fv|tostring) then empty
              else {i:$i,j:$j,key:($prow[0]|tostring),pv:($pv|tostring),fv:($fv|tostring)} end
         end
       ] as $diffs|
       if ($diffs|length)==0 then "OK"
       else "MISMATCH(\($diffs|length):key=\($diffs[0].key)(p=\($diffs[0].pv),f=\($diffs[0].fv)))"
       end
     end' 2>/dev/null) || result="PARSE-ERROR"

  LAST_VERDICT="$result"
  if [[ "$result" != "OK" && "$result" != "PARSE-ERROR" ]]; then
    MISMATCHES+=("$num")
    printf '%s VALUE-MISMATCH: %s\n' "$num" "$result" >&2
  fi
}

run_query() {
  local num="$1"
  local cat="$2"
  local sql="$3"

  local p_err f_err p f
  p_err=$(check_query "http://localhost:18099/query/sql" "$sql" "pinot")
  f_err=$(check_query "http://localhost:28099/query/sql" "$sql" "flare")

  if [ -n "$p_err" ]; then
    p="FAIL"
    echo "$num PINOT ERROR: $p_err" >&2
  else
    p=$(run_median "http://localhost:18099/query/sql" "$sql" "")
  fi
  if [ -n "$f_err" ]; then
    f="FAIL"
    echo "$num FLARE ERROR: $f_err" >&2
  else
    f=$(run_median "http://localhost:28099/query/sql" "$sql" "X-Include-Stats: true")
  fi

  local ratio="N/A"
  if [ "$p" != "FAIL" ] && [ "$f" != "FAIL" ] && [ "$p" -gt 0 ] 2>/dev/null; then
    ratio=$(echo "scale=1; $f / $p" | bc 2>/dev/null || echo "N/A")
  fi

  # Run EXPLAIN once to extract query path and segment count.
  local plan
  plan=$(curl -s -X POST http://localhost:28099/query/sql -H 'Content-Type: application/json' \
    -d "{\"sql\":\"EXPLAIN $sql\"}" 2>/dev/null | jq -r '.result_table.rows[1][1] // ""' 2>/dev/null)

  local path="?"
  local segs="-"
  if echo "$plan" | grep -q "SegmentQueryExec"; then
    path="seg-query"
    segs=$(echo "$plan" | grep -o 'segments=[0-9]*' | head -1 | cut -d= -f2)
  elif echo "$plan" | grep -q "PlaceholderRowExec"; then
    path="metadata"
    segs="0"
  elif echo "$plan" | grep -q "DataSourceExec"; then
    path="df-scan"
    # Count parquet files in file_groups
    segs=$(echo "$plan" | grep -o 'data\.parquet' | wc -l)
    [ "$segs" -eq 0 ] && segs=$(echo "$plan" | grep -o 'partition_sizes=\[[0-9, ]*\]' | head -1 | grep -o '[0-9]*' | paste -sd+ | bc 2>/dev/null || echo "-")
  fi

  # Compare result values from the pre-timing check_query fetch.
  # Called directly (not in a subshell) so it can update MISMATCHES.
  local verdict="N/A"
  if [ "$p" != "FAIL" ] && [ "$f" != "FAIL" ]; then
    compare_result "$num" "$sql"
    verdict="$LAST_VERDICT"
  fi

  local ratio_disp="${ratio}x"
  [ "$ratio" = "N/A" ] && ratio_disp="N/A"

  echo "| $num | $cat | $p | $f | $ratio_disp | $path | $segs | $verdict |"
  echo "| $num | $cat | $p | $f | $ratio_disp | $path | $segs | $verdict |" >> "$OUTFILE"
}

# Write header
cat > "$OUTFILE" <<HEADER
# Query Benchmark — $TIMESTAMP

- FlareDB version: $FLARE_VERSION
- Runs per query: $RUNS
- canonical_id: $CANONICAL
- event_id: $EVENT_ID

| # | Category | Pinot (ms) | Flare (ms) | Ratio | Path | Segs | Verdict |
|---|----------|-----------|-----------|-------|------|------|---------|
HEADER

# Warm up
for i in 1 2 3; do
  curl -s http://localhost:18099/query/sql -X POST -H 'Content-Type: application/json' -d '{"sql":"SELECT COUNT(*) FROM events"}' > /dev/null
  curl -s http://localhost:28099/query/sql -X POST -H 'Content-Type: application/json' -d '{"sql":"SELECT COUNT(*) FROM events"}' > /dev/null
done

# Cat 1: Global Stats
run_query "Q01" "Global" "SELECT COUNT(*) AS total_users FROM profiles"
run_query "Q02" "Global" "SELECT COUNT(*) AS total_events FROM events"
run_query "Q03" "Global" "SELECT DISTINCTCOUNTHLL(session_id) AS active_sessions FROM events WHERE event_time > '$T30M'"

# Cat 2: Tenant Overview
run_query "Q04" "Tenant" "SELECT tenant_id, COUNT(*) as total_events FROM events GROUP BY tenant_id ORDER BY total_events DESC"
run_query "Q05" "Tenant" "SELECT tenant_id, COUNT(*) as unique_users FROM profiles GROUP BY tenant_id"
run_query "Q06" "Tenant" "SELECT tenant_id, COUNT(*) as total_events FROM events WHERE tenant_id = 'acme-corp' GROUP BY tenant_id"
run_query "Q07" "Tenant" "SELECT COUNT(*) as unique_users FROM profiles WHERE tenant_id = 'acme-corp'"
run_query "Q08" "Tenant" "SELECT DISTINCTCOUNTHLL(session_id) AS active_sessions FROM events WHERE tenant_id = 'acme-corp' AND event_time > '$T30M'"

# Cat 3: Day range
run_query "Q09" "Day" "SELECT COUNT(*) AS users FROM profiles WHERE last_seen > '$T24H'"
run_query "Q10" "Day" "SELECT COUNT(*) AS sessions FROM sessions WHERE start_time >= '$T24H'"
run_query "Q11" "Day" "SELECT COUNT(*) AS events FROM events WHERE event_time >= '$T24H'"
run_query "Q12" "Day" "SELECT AVG(duration_sec) AS avg_duration_sec FROM sessions WHERE start_time >= '$T24H' AND duration_sec > 0"

# Cat 4: Week range
run_query "Q13" "Week" "SELECT COUNT(*) AS users FROM profiles WHERE last_seen > '$T7D'"
run_query "Q14" "Week" "SELECT COUNT(*) AS sessions FROM sessions WHERE start_time >= '$T7D'"
run_query "Q15" "Week" "SELECT COUNT(*) AS events FROM events WHERE event_time >= '$T7D'"
run_query "Q16" "Week" "SELECT AVG(duration_sec) AS avg_duration_sec FROM sessions WHERE start_time >= '$T7D' AND duration_sec > 0"

# Cat 5: Time Series Day
run_query "Q17" "TS-Day" "SELECT event_hour AS time_bucket, event_type, COUNT(*) AS value FROM events WHERE event_time >= '$T24H' GROUP BY time_bucket, event_type ORDER BY time_bucket ASC, event_type ASC LIMIT 480"
run_query "Q18" "TS-Day" "SELECT event_hour AS time_bucket, DISTINCTCOUNTHLL(canonical_id) AS value FROM events WHERE event_time >= '$T24H' GROUP BY time_bucket ORDER BY time_bucket ASC LIMIT 24"
run_query "Q19" "TS-Day" "SELECT session_hour AS time_bucket, COUNT(*) AS value FROM sessions WHERE start_time >= '$T24H' GROUP BY time_bucket ORDER BY time_bucket ASC LIMIT 24"
run_query "Q20" "TS-Day" "SELECT session_hour AS time_bucket, AVG(duration_sec) AS value FROM sessions WHERE start_time >= '$T24H' AND duration_sec > 0 GROUP BY time_bucket ORDER BY time_bucket ASC LIMIT 24"

# Cat 6: Time Series Week
run_query "Q21" "TS-Week" "SELECT event_date AS time_bucket, event_type, COUNT(*) AS value FROM events WHERE event_time >= '$T7D' GROUP BY time_bucket, event_type ORDER BY time_bucket ASC, event_type ASC LIMIT 140"
run_query "Q22" "TS-Week" "SELECT event_date AS time_bucket, DISTINCTCOUNTHLL(canonical_id) AS value FROM events WHERE event_time >= '$T7D' GROUP BY time_bucket ORDER BY time_bucket ASC LIMIT 7"
run_query "Q23" "TS-Week" "SELECT session_date AS time_bucket, COUNT(*) AS value FROM sessions WHERE start_time >= '$T7D' GROUP BY time_bucket ORDER BY time_bucket ASC LIMIT 7"
run_query "Q24" "TS-Week" "SELECT session_date AS time_bucket, AVG(duration_sec) AS value FROM sessions WHERE start_time >= '$T7D' AND duration_sec > 0 GROUP BY time_bucket ORDER BY time_bucket ASC LIMIT 7"

# Cat 7: Breakdowns
run_query "Q25" "Breakdown" "SELECT page_url AS label, COUNT(*) AS value FROM events WHERE event_time >= '$T7D' AND page_url != '' GROUP BY label ORDER BY value DESC LIMIT 10"
run_query "Q26" "Breakdown" "SELECT device_type AS label, COUNT(*) AS value FROM events WHERE event_time >= '$T7D' AND device_type != '' GROUP BY label ORDER BY value DESC"
run_query "Q27" "Breakdown" "SELECT browser AS label, COUNT(*) AS value FROM events WHERE event_time >= '$T7D' AND browser != '' GROUP BY label ORDER BY value DESC LIMIT 10"
run_query "Q28" "Breakdown" "SELECT country AS label, COUNT(*) AS value FROM events WHERE event_time >= '$T7D' AND country != '' GROUP BY label ORDER BY value DESC LIMIT 10"

# Cat 8: Tenant Event Summary
run_query "Q29" "Summary" "SELECT event_type, COUNT(*) as total_events FROM events WHERE tenant_id = 'acme-corp' GROUP BY event_type ORDER BY total_events DESC"

# Cat 9: User List
run_query "Q30" "UserList" "SELECT tenant_id, canonical_id, first_seen, last_seen, total_events, total_sessions, page_views, clicks, logins, feature_uses, last_country, last_device, last_browser, events_1d, events_7d, events_30d, events_90d, sessions_1d, sessions_7d, sessions_30d, sessions_90d, avg_session_duration_sec FROM profiles WHERE tenant_id = 'acme-corp' ORDER BY last_seen DESC LIMIT 25"
run_query "Q31" "UserList" "SELECT tenant_id, canonical_id, first_seen, last_seen, total_events, total_sessions, page_views, clicks, logins, feature_uses, last_country, last_device, last_browser, events_1d, events_7d, events_30d, events_90d, sessions_1d, sessions_7d, sessions_30d, sessions_90d, avg_session_duration_sec FROM profiles WHERE tenant_id = 'acme-corp' ORDER BY last_seen DESC LIMIT 25 OFFSET 100"
run_query "Q32" "UserList" "SELECT COUNT(*) AS total FROM profiles WHERE tenant_id = 'acme-corp'"
run_query "Q33" "UserList" "SELECT tenant_id, canonical_id, first_seen, last_seen, total_events, total_sessions, page_views, clicks, logins, feature_uses, last_country, last_device, last_browser, events_1d, events_7d, events_30d, events_90d, sessions_1d, sessions_7d, sessions_30d, sessions_90d, avg_session_duration_sec FROM profiles ORDER BY first_seen DESC LIMIT 25"
run_query "Q34" "UserList" "SELECT COUNT(*) AS total FROM profiles"

# Cat 10: Event List
run_query "Q35" "EventList" "SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' ORDER BY event_time DESC LIMIT 50"
run_query "Q36" "EventList" "SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND event_type = 'page_view' ORDER BY event_time DESC LIMIT 50"
run_query "Q37" "EventList" "SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND canonical_id = '$CANONICAL' ORDER BY event_time DESC LIMIT 50"

# Cat 11: Event Detail
run_query "Q38" "Detail" "SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND event_id = '$EVENT_ID' AND event_time = '$EVENT_TIME' LIMIT 1"

# Cat 12: Nearby Events
run_query "Q39" "Nearby" "SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND canonical_id = '$CANONICAL' AND event_time <= '$EVENT_TIME' ORDER BY event_time DESC LIMIT 25"
run_query "Q40" "Nearby" "SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND canonical_id = '$CANONICAL' AND event_time > '$EVENT_TIME' ORDER BY event_time ASC LIMIT 25"

# Cat 13: User Detail Recent
run_query "Q41" "UserEvt" "SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND canonical_id = '$CANONICAL' AND event_time >= '$T7D' ORDER BY event_time DESC LIMIT 50"

# Cat 14: Tenant Aggregate
run_query "Q42" "TenantAgg" "SELECT country as key, COUNT(*) as count FROM events WHERE tenant_id = 'acme-corp' AND country != '' GROUP BY key ORDER BY count DESC LIMIT 100"
run_query "Q43" "TenantAgg" "SELECT device_type as key, COUNT(*) as count FROM events WHERE tenant_id = 'acme-corp' AND device_type != '' GROUP BY key ORDER BY count DESC LIMIT 100"
run_query "Q44" "TenantAgg" "SELECT browser as key, COUNT(*) as count FROM events WHERE tenant_id = 'acme-corp' AND browser != '' GROUP BY key ORDER BY count DESC LIMIT 100"
run_query "Q45" "TenantAgg" "SELECT page_url as key, COUNT(*) as count FROM events WHERE tenant_id = 'acme-corp' AND page_url != '' GROUP BY key ORDER BY count DESC LIMIT 100"

# Cat 15: Real dashboard page shapes (previously MISSING from the benchmark —
# their absence let the FLA-126/131 events-list regression ship undetected).
# These are the exact SQL the query-api resolvers send, not tenant-scoped proxies.
#   Q46 = /events list page (mod.rs:208): global, NO WHERE, newest-first.
#   Q47 = /events/:t/:c/:id detail page (mod.rs:240): event_id + coarse event_date,
#         NO exact event_time (that is what Q38 has, which is why Q38 misleads).
#   Q48 = same detail page when the ?t= date hint is absent (event_id only).
run_query "Q46" "PageEvents" "SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events ORDER BY event_time DESC LIMIT 100"
run_query "Q47" "PageDetail" "SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND event_id = '$EVENT_ID' AND event_date = '$EVENT_DATE' LIMIT 1"
run_query "Q48" "PageDetail" "SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND event_id = '$EVENT_ID' LIMIT 1"

# Summary
echo "" >> "$OUTFILE"
echo "Measured with curl wall-clock time (includes network round-trip to k8s pod)." >> "$OUTFILE"

if [ ${#MISMATCHES[@]} -gt 0 ]; then
  {
    echo ""
    echo "## Value Mismatches"
    printf 'VALUE-MISMATCH on: %s\n' "${MISMATCHES[*]}"
  } | tee -a "$OUTFILE" >&2
fi

echo "" >&2
echo "Results saved to: $OUTFILE" >&2

[ ${#MISMATCHES[@]} -eq 0 ] || exit 1
