#!/usr/bin/env bash
# FLA-114 compaction harness.
#
# Drives the FLA-108 local stack hard enough that bitmap-carrying S3 segments
# get COMPACTED (not just dead-deleted) end-to-end, then asserts the compaction
# actually happened on the query/storage path — not just that results are
# correct. Assumes `bash deploy/local-fla108/up.sh` already brought up the
# Redpanda + MinIO containers; it does NOT manage container lifecycle.
#
# Unlike drive.sh, this script owns the flaredb process: it starts it with a
# lowered min_segment_age (so segments age into compaction within the run) and a
# small maxRowsPerSegment (so S3 flushes happen frequently), drives upsert load
# with a WIDE id pool (biasing toward PARTIAL invalidation -> compaction rather
# than full dead-delete), snapshots S3 + catalog before/after, then hard-asserts.
#
# All knobs are env vars with defaults so the orchestrator can tune without
# editing this file.
#
# set -e is intentionally omitted (matching drive.sh): we manage exit codes
# explicitly via fail()/assertions and a final PASS/FAIL summary.
set -uo pipefail

# ─── Tunables (env-overridable) ──────────────────────────────────────────────
DUR=${DUR:-240}                       # producer + worker run duration (seconds)
RATE=${RATE:-4000}                    # producer messages/sec across both topics
IDS_PER_TENANT=${IDS_PER_TENANT:-8000} # wider than drive.sh (2000) => PARTIAL invalidation => compaction
MIN_SEG_AGE=${MIN_SEG_AGE:-20}        # compaction min_segment_age (seconds)
MAX_ROWS=${MAX_ROWS:-5000}            # informational; the real value lives in config-compaction/profiles.json
SETTLE_SECS=${SETTLE_SECS:-30}        # post-load settle: polls for compaction log lines with early exit; scan_interval=60s so raise SETTLE_SECS if compaction hasn't fired yet
SNAPSHOT_AT=${SNAPSHOT_AT:-30}        # seconds into the run to take the BEFORE snapshot

HTTP=127.0.0.1:8099
NET=fla108net
MC_IMAGE=quay.io/minio/mc
BUCKET=flaredb-fla108
DATA=/tmp/fla108-data
OUT=/tmp/fla108-out
LOG="$OUT/flaredb.log"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TABLES_DIR_REL=deploy/local-fla108/config-compaction

mkdir -p "$OUT"
rm -f "$OUT"/* 2>/dev/null || true

FLAREDB_PID=""

# ─── Helpers ─────────────────────────────────────────────────────────────────
fail() {
  echo "FAIL: $*" >&2
  cleanup
  echo "================ RESULT: FAIL ================"
  exit 1
}

cleanup() {
  # Only kill the flaredb process WE started; never touch containers or
  # unrelated processes.
  if [ -n "$FLAREDB_PID" ] && kill -0 "$FLAREDB_PID" 2>/dev/null; then
    echo "stopping flaredb (pid=$FLAREDB_PID)..."
    kill "$FLAREDB_PID" 2>/dev/null || true
    for _ in $(seq 1 20); do
      kill -0 "$FLAREDB_PID" 2>/dev/null || break
      sleep 0.5
    done
    kill -9 "$FLAREDB_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

# List the S3 bucket recursively as JSON (one object per line, with .key + .size).
s3_listing() {
  podman run --rm --network "$NET" --entrypoint /bin/sh "$MC_IMAGE" -c \
    "mc alias set m http://fla108-minio:9000 minioadmin minioadmin >/dev/null 2>&1 && \
     mc ls --recursive --json m/$BUCKET" 2>/dev/null
}

# Run one SQL query against the HTTP API; print body, return curl http code via global.
QCODE=""
run_query() {
  local sql="$1" outfile="$2"
  local body
  body=$(jq -Rn --arg s "$sql" '{sql:$s}')
  QCODE=$(curl -s -m 30 -H 'content-type: application/json' \
    --data "$body" -o "$outfile" -w '%{http_code}' "http://$HTTP/query/sql")
}

# ─── Preconditions ───────────────────────────────────────────────────────────
command -v jq >/dev/null 2>&1 || fail "jq is required"
command -v curl >/dev/null 2>&1 || fail "curl is required"
command -v podman >/dev/null 2>&1 || fail "podman is required"
[ -x target/release/rust-olap ] || fail "target/release/rust-olap not built (cargo build --release)"
[ -x target/release/examples/fla108_load ] || fail "target/release/examples/fla108_load not built"
[ -d "$HERE/config-compaction" ] || fail "missing $HERE/config-compaction"
podman network exists "$NET" || fail "podman network $NET not up (run up.sh first)"

echo "================ FLA-114 COMPACTION HARNESS ================"
echo "DUR=$DUR RATE=$RATE IDS_PER_TENANT=$IDS_PER_TENANT MIN_SEG_AGE=$MIN_SEG_AGE MAX_ROWS(config)=$MAX_ROWS"
echo "tables_dir=$TABLES_DIR_REL data=$DATA log=$LOG"

# ─── Start flaredb (background, our PID) ─────────────────────────────────────
rm -rf "$DATA"
echo "starting flaredb..."
FLAREDB_MIN_SEGMENT_AGE_SECS="$MIN_SEG_AGE" \
TABLES_DIR="$TABLES_DIR_REL" \
RUST_LOG=rust_olap=info \
  bash "$HERE/run-flaredb.sh" > "$LOG" 2>&1 &
FLAREDB_PID=$!

echo "waiting for http://$HTTP/health (pid=$FLAREDB_PID)..."
healthy=0
for _ in $(seq 1 60); do
  if ! kill -0 "$FLAREDB_PID" 2>/dev/null; then
    fail "flaredb exited during startup; see $LOG"
  fi
  code=$(curl -s -o /dev/null -m 5 -w '%{http_code}' "http://$HTTP/health" || true)
  if [ "$code" = "200" ]; then healthy=1; break; fi
  sleep 1
done
[ "$healthy" = "1" ] || fail "flaredb /health never returned 200; see $LOG"
echo "flaredb healthy"

# ─── Query set (identical to drive.sh) ───────────────────────────────────────
Q=(
 "SELECT last_country, COUNT(*) AS c FROM profiles GROUP BY last_country ORDER BY c DESC"
 "SELECT COUNT(*) AS c FROM profiles WHERE tenant_id='acme'"
 "SELECT country, COUNT(*) AS c FROM events GROUP BY country ORDER BY country"
 "SELECT event_type, COUNT(*) AS c FROM events WHERE tenant_id='globex' GROUP BY event_type"
 "SELECT COUNT(*) AS c FROM events"
 "SELECT COUNT(DISTINCT canonical_id) AS d FROM events"
 "SELECT browser, COUNT(*) AS c FROM events GROUP BY browser ORDER BY browser"
)

# Verification queries (run before + after to prove the data path stayed sane).
VQ_COUNT="SELECT COUNT(*) AS c FROM profiles"
VQ_GROUP="SELECT last_country, COUNT(*) AS c FROM profiles GROUP BY last_country ORDER BY last_country"

# ─── Drive load + workers (reuses drive.sh structure) ────────────────────────
# We track every load/worker/probe PID explicitly because flaredb is ALSO a
# background job in this script — a bare `wait` would block on it forever. We
# only wait on these LOAD_PIDS.
deadline=$(( $(date +%s) + DUR ))
LOAD_PIDS=()

echo "starting producer (${DUR}s, pool=${IDS_PER_TENANT}/tenant)..."
target/release/examples/fla108_load \
  --brokers localhost:19092 --duration-secs "$DUR" --rate "$RATE" \
  --ids-per-tenant "$IDS_PER_TENANT" > "$OUT/producer.log" 2>&1 &
LOAD_PIDS+=($!)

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
  LOAD_PIDS+=($!)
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
LOAD_PIDS+=($!)

# ─── BEFORE snapshot: ~SNAPSHOT_AT secs in (segments flushed, pre-compaction) ─
sleep "$SNAPSHOT_AT"
echo "capturing BEFORE snapshot (${SNAPSHOT_AT}s in)..."
s3_listing > "$OUT/s3-before.txt"
cp -f "$DATA/catalog.json" "$OUT/catalog-before.json" 2>/dev/null || true
run_query "$VQ_COUNT" "$OUT/vq-count-before.json"; VQ_COUNT_BEFORE_CODE="$QCODE"
run_query "$VQ_GROUP" "$OUT/vq-group-before.json"; VQ_GROUP_BEFORE_CODE="$QCODE"
echo "BEFORE s3 objects: $(wc -l < "$OUT/s3-before.txt" 2>/dev/null || echo 0)"

# ─── Wait for load + workers to finish (NOT flaredb) ─────────────────────────
wait "${LOAD_PIDS[@]}"
echo "load complete; settling ${SETTLE_SECS}s for a post-load compaction scan..."

# Poll for the compaction log lines while settling so we don't wait longer than
# necessary, but always allow at least one full settle window.
settle_deadline=$(( $(date +%s) + SETTLE_SECS ))
while [ "$(date +%s)" -lt "$settle_deadline" ]; do
  if grep -q "compaction: compacted segment" "$LOG" 2>/dev/null \
     && grep -q "compaction: uploaded compacted segment" "$LOG" 2>/dev/null; then
    break
  fi
  sleep 2
done

# ─── AFTER snapshot ──────────────────────────────────────────────────────────
echo "capturing AFTER snapshot..."
s3_listing > "$OUT/s3-after.txt"
cp -f "$DATA/catalog.json" "$OUT/catalog-after.json" 2>/dev/null || true
run_query "$VQ_COUNT" "$OUT/vq-count-after.json"; VQ_COUNT_AFTER_CODE="$QCODE"
run_query "$VQ_GROUP" "$OUT/vq-group-after.json"; VQ_GROUP_AFTER_CODE="$QCODE"

# ─── Stop flaredb (do this before assertions so it always stops) ─────────────
cleanup
FLAREDB_PID=""  # already stopped; prevent the EXIT trap from re-killing

# ═══════════════════════ ASSERTIONS (hard) ══════════════════════════════════
echo "================ ASSERTIONS ================"

# 1. Compaction actually ran (log proof). Use grep | wc -l rather than `grep -c`
# so a no-match (grep exit 1) yields a clean single "0" instead of "0\n0".
compacted_lines=$(grep -F "compaction: compacted segment" "$LOG" 2>/dev/null | wc -l)
uploaded_lines=$(grep -F "compaction: uploaded compacted segment" "$LOG" 2>/dev/null | wc -l)
echo "compaction log: compacted=$compacted_lines uploaded=$uploaded_lines"
[ "$compacted_lines" -ge 1 ] || fail "no 'compaction: compacted segment' lines in $LOG (compaction never ran)"
[ "$uploaded_lines" -ge 1 ] || fail "no 'compaction: uploaded compacted segment' lines in $LOG (no S3 re-upload)"

# 2. Verify the storage effect using the FULL SET of compacted segments, not a
#    single one. Under sustained upsert load an early segment can be compacted
#    and then LATER fully invalidated and dropped via delete_dead_segment, so it
#    legitimately will NOT be in the AFTER listing. The compact+upload path is
#    proven by asserting that at least one compacted segment SURVIVES in AFTER as
#    an uploaded object, and — for the strongest proof — that a compacted segment
#    present in BOTH snapshots SHRANK (invalid rows physically dropped).
#    Log line: "compaction: compacted segment <id> in table <table>: ..."
mapfile -t COMPACTED_IDS < <(grep "compaction: compacted segment" "$LOG" 2>/dev/null \
  | sed -n 's/.*compacted segment \([^ ]*\) in table.*/\1/p' | sort -u)
[ "${#COMPACTED_IDS[@]}" -ge 1 ] || fail "could not parse any compacted segment_id from $LOG"
echo "distinct compacted segments: ${#COMPACTED_IDS[@]}"

# `mc ls --recursive --json` emits one JSON object per line with a `.key` path
# and an integer `.size` (raw bytes). Match the object whose key ends with the
# segment path fragment and print its byte size directly — no human-unit parsing.
size_for_seg() {
  # $1 = JSON listing file, $2 = path fragment to match (e.g. /<seg_id>/data.parquet)
  jq -r --arg frag "$2" 'select(.key | endswith($frag)) | .size' "$1" | head -1
}

# 2a. BEFORE and AFTER listings must differ at all.
if diff -q "$OUT/s3-before.txt" "$OUT/s3-after.txt" >/dev/null 2>&1; then
  fail "S3 listing identical BEFORE vs AFTER — nothing changed in object storage"
fi
echo "S3 listing changed BEFORE -> AFTER (ok)"

# 2b. At least one compacted segment must SURVIVE as an uploaded object in AFTER.
#     Scan all compacted ids; record the first survivor, and prefer a survivor
#     that is also in BEFORE so the shrink (2c) is size-comparable.
survivor=""        # any compacted segment present in AFTER
shrink_id=""       # compacted segment present in BOTH snapshots
shrink_before=""; shrink_after=""
for sid in "${COMPACTED_IDS[@]}"; do
  frag="/$sid/data.parquet"
  ab=$(size_for_seg "$OUT/s3-after.txt" "$frag")
  [ -n "$ab" ] || continue          # not present in AFTER (compacted then dropped)
  [ -n "$survivor" ] || survivor="$sid"
  bb=$(size_for_seg "$OUT/s3-before.txt" "$frag")
  if [ -n "$bb" ]; then
    shrink_id="$sid"; shrink_before="$bb"; shrink_after="$ab"
    break
  fi
done
[ -n "$survivor" ] \
  || fail "no compacted segment survived as an S3 object in AFTER (compact+upload path not observable)"
echo "surviving compacted S3 object: $survivor"

# 2c. The strongest proof: a compacted segment present in BOTH snapshots must
#     have SHRUNK (compaction physically drops invalid rows; same key overwritten
#     in place). If every survivor was flushed after the BEFORE snapshot, the log
#     proof (compacted + uploaded) plus the AFTER survivor already establish the
#     effect, so WARN-and-skip the size comparison rather than fail.
if [ -n "$shrink_id" ]; then
  echo "segment $shrink_id bytes: before=$shrink_before after=$shrink_after"
  [ "$shrink_after" -lt "$shrink_before" ] \
    || fail "compacted segment $shrink_id did not shrink (before=$shrink_before after=$shrink_after); invalid rows not dropped"
  echo "compacted object shrank (ok)"
else
  echo "WARN: no compacted segment present in BOTH snapshots; shrink not size-comparable, log+survivor proof stands"
fi

# 3. Health + query worker errors must be zero (drive.sh's soft summary -> hard).
health_line=$(cat "$OUT/health.log" 2>/dev/null || echo "")
echo "HEALTH: $health_line"
non200=$(printf '%s\n' "$health_line" | sed -n 's/.*non_200=\([0-9]*\).*/\1/p')
[ -n "$non200" ] || fail "could not read non_200 from $OUT/health.log"
[ "$non200" -eq 0 ] || fail "health probe saw $non200 non-200 responses (server wedged)"

runs_total=0; errs_total=0
if [ -f "$OUT/qworkers.log" ]; then
  while read -r r e; do runs_total=$((runs_total+r)); errs_total=$((errs_total+e)); done < "$OUT/qworkers.log"
fi
echo "QUERIES: total=$runs_total errors=$errs_total"
[ "$runs_total" -gt 0 ] || fail "query workers ran zero queries"
[ "$errs_total" -eq 0 ] || fail "$errs_total query worker errors (see $OUT/query-errs.log)"

# 4. Verification queries: present (HTTP 200, non-empty) before and after, and
#    internally consistent (GROUP BY total == COUNT(*)). COUNT after <= before
#    is expected as physically-dropped invalid rows leave fewer live rows.
for tag in BEFORE AFTER; do
  if [ "$tag" = "BEFORE" ]; then
    cc="$VQ_COUNT_BEFORE_CODE"; gc="$VQ_GROUP_BEFORE_CODE"
    cf="$OUT/vq-count-before.json"; gf="$OUT/vq-group-before.json"
  else
    cc="$VQ_COUNT_AFTER_CODE"; gc="$VQ_GROUP_AFTER_CODE"
    cf="$OUT/vq-count-after.json"; gf="$OUT/vq-group-after.json"
  fi
  [ "$cc" = "200" ] || fail "$tag COUNT(*) query returned HTTP $cc"
  [ "$gc" = "200" ] || fail "$tag GROUP BY query returned HTTP $gc"
  [ -s "$cf" ] || fail "$tag COUNT(*) result empty"
  [ -s "$gf" ] || fail "$tag GROUP BY result empty"
done

# Extract COUNT(*) and the GROUP BY total for each snapshot. The HTTP API returns
# JSON rows; pull the numeric 'c' values with jq (best-effort across shapes:
# array-of-objects or {rows:[...]}).
extract_count() {
  # $1 = count result file -> single integer c
  jq -r '(.rows // .)[0].c // (.rows // .)[0].C // (.rows // .)[0][0]' "$1" 2>/dev/null
}
extract_group_total() {
  # $1 = group-by result file -> sum of all c values
  jq -r '[(.rows // .)[] | (.c // .C // .[1])] | add' "$1" 2>/dev/null
}

CNT_BEFORE=$(extract_count "$OUT/vq-count-before.json")
CNT_AFTER=$(extract_count "$OUT/vq-count-after.json")
GRP_BEFORE=$(extract_group_total "$OUT/vq-group-before.json")
GRP_AFTER=$(extract_group_total "$OUT/vq-group-after.json")
echo "verify COUNT(*): before=$CNT_BEFORE after=$CNT_AFTER"
echo "verify GROUP total: before=$GRP_BEFORE after=$GRP_AFTER"

case "$CNT_BEFORE$CNT_AFTER$GRP_BEFORE$GRP_AFTER" in
  *null*|"") fail "could not parse verification query numbers (before/after)" ;;
esac
[ -n "$CNT_BEFORE" ] && [ -n "$CNT_AFTER" ] && [ -n "$GRP_BEFORE" ] && [ -n "$GRP_AFTER" ] \
  || fail "missing verification query numbers"

# GROUP BY total must equal COUNT(*) within each snapshot (note: last_country is
# nullable; NULL rows are excluded from a GROUP BY bucket only if NULL becomes
# its own bucket — DataFusion groups NULL, so totals should match exactly).
[ "$GRP_BEFORE" = "$CNT_BEFORE" ] \
  || fail "BEFORE GROUP BY total ($GRP_BEFORE) != COUNT(*) ($CNT_BEFORE)"
[ "$GRP_AFTER" = "$CNT_AFTER" ] \
  || fail "AFTER GROUP BY total ($GRP_AFTER) != COUNT(*) ($CNT_AFTER)"

# COUNT after must not EXCEED before (invalid rows are physically dropped).
[ "$CNT_AFTER" -le "$CNT_BEFORE" ] \
  || fail "COUNT(*) grew after compaction (before=$CNT_BEFORE after=$CNT_AFTER) — unexpected"

echo "verification queries consistent (ok)"

echo "================ RESULT: PASS ================"
exit 0
