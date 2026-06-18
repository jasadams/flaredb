#!/usr/bin/env bash
# Drive the wedge scenario: continuous ingestion + concurrent analytics +
# a /health latency probe. Prints a results summary.
set -uo pipefail
DUR=${1:-90}
HTTP=127.0.0.1:8099
OUT=/tmp/fla108-out; mkdir -p "$OUT"; rm -f "$OUT"/*
deadline=$(( $(date +%s) + DUR ))

Q=(
 "SELECT last_country, COUNT(*) AS c FROM profiles GROUP BY last_country ORDER BY c DESC"
 "SELECT COUNT(*) AS c FROM profiles WHERE tenant_id='acme'"
 "SELECT country, COUNT(*) AS c FROM events GROUP BY country ORDER BY country"
 "SELECT event_type, COUNT(*) AS c FROM events WHERE tenant_id='globex' GROUP BY event_type"
 "SELECT COUNT(*) AS c FROM events"
 "SELECT COUNT(DISTINCT canonical_id) AS d FROM events"
 "SELECT browser, COUNT(*) AS c FROM events GROUP BY browser ORDER BY browser"
)

echo "starting producer (${DUR}s)..."
target/release/examples/fla108_load --brokers localhost:19092 --duration-secs "$DUR" --rate 4000 \
  > "$OUT/producer.log" 2>&1 &
PROD=$!

for w in 1 2 3 4 5 6; do
  ( errs=0; runs=0
    while [ "$(date +%s)" -lt "$deadline" ]; do
      sql="${Q[$((RANDOM % ${#Q[@]}))]}"
      body=$(jq -Rn --arg s "$sql" '{sql:$s}')
      code=$(curl -s -o /dev/null -w '%{http_code}' -m 15 -H 'content-type: application/json' \
        --data "$body" "http://$HTTP/query/sql")
      [ "$code" = "200" ] || { errs=$((errs+1)); echo "[$code] $sql" >> "$OUT/query-errs.log"; }
      runs=$((runs+1))
    done
    echo "$runs $errs" >> "$OUT/qworkers.log" ) &
done

( maxms=0; wedged=0; polls=0
  while [ "$(date +%s)" -lt "$deadline" ]; do
    t0=$(date +%s%N)
    code=$(curl -s -o /dev/null -w '%{http_code}' -m 5 "http://$HTTP/health")
    t1=$(date +%s%N); ms=$(( (t1 - t0) / 1000000 ))
    [ "$ms" -gt "$maxms" ] && maxms=$ms
    [ "$code" = "200" ] || wedged=$((wedged+1))
    polls=$((polls+1)); sleep 0.1
  done
  echo "polls=$polls max_latency_ms=$maxms non_200=$wedged" > "$OUT/health.log" ) &

wait
echo "================ RESULTS ================"
echo "HEALTH: $(cat "$OUT/health.log" 2>/dev/null)"
runs_total=0; errs_total=0
while read -r r e; do runs_total=$((runs_total+r)); errs_total=$((errs_total+e)); done < "$OUT/qworkers.log"
echo "QUERIES: total=$runs_total errors=$errs_total"
echo "PRODUCER: $(tail -1 "$OUT/producer.log")"
[ -f "$OUT/query-errs.log" ] && { echo "--- query errors (sample) ---"; head -5 "$OUT/query-errs.log"; }
