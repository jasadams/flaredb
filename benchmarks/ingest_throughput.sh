#!/usr/bin/env bash
# Kafka ingest throughput benchmark (FLA-214). Runs in minutes.
#
# Starts its own small Redpanda container, fills one single-partition topic with
# N generated FLA-200-shaped events (benchmarks/gen_events.py), starts FlareDB
# natively against it with the `events` table of deploy/config/events.json, and
# reports rows/min and CPU from first record to the last offset.
#
#   benchmarks/ingest_throughput.sh [--rows N] [--bin PATH] [--segment-rows N]
#                                   [--copy-from NETWORK:BROKERS]
#
# --copy-from reads the first N records of topic `unified-events` from another
# Redpanda (read-only, no consumer group, through a throwaway container on that
# container network, e.g. fla202_default:redpanda:9092) instead of generating
# events, so the same run can use real data.
#
# Needs: a container runtime (CONTAINER_RT, default docker; podman on Linux),
# python3, a release build (scripts/dev-build cargo build --release).
# macOS needs the memory flags below; they are harmless on Linux.
set -euo pipefail

ROWS=300000
BIN=
SEGMENT_ROWS=100000
COPY_FROM=
RT=${CONTAINER_RT:-docker}
PORT_KAFKA=29192
PORT_HTTP=28214
NAME=fla214bench-redpanda
while [ $# -gt 0 ]; do
  case "$1" in
    --rows) ROWS=$2; shift 2 ;;
    --bin) BIN=$2; shift 2 ;;
    --segment-rows) SEGMENT_ROWS=$2; shift 2 ;;
    --copy-from) COPY_FROM=$2; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(dirname "$HERE")
BIN=${BIN:-$ROOT/target/release/rust-olap}
case "$BIN" in /*) ;; *) BIN="$PWD/$BIN" ;; esac
WORK=$(mktemp -d "${TMPDIR:-/tmp}/fla214bench.XXXXXX")
SERVER_PID=""
cleanup() {
  if [ -n "$SERVER_PID" ]; then kill "$SERVER_PID" 2>/dev/null || true; fi
  $RT rm -f "$NAME" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

$RT rm -f "$NAME" >/dev/null 2>&1 || true
$RT run -d --name "$NAME" --memory 1g -p "$PORT_KAFKA:$PORT_KAFKA" \
  redpandadata/redpanda:v24.3.7 redpanda start --smp 1 --memory 512M --overprovisioned \
  --node-id 0 --check=false --kafka-addr "0.0.0.0:$PORT_KAFKA" \
  --advertise-kafka-addr "localhost:$PORT_KAFKA" >/dev/null
for _ in $(seq 60); do
  $RT exec "$NAME" rpk cluster info >/dev/null 2>&1 && break
  sleep 1
done
$RT exec "$NAME" rpk topic create unified-events -p 1 >/dev/null
if [ -n "$COPY_FROM" ]; then
  SRC_NET=${COPY_FROM%%:*}
  SRC_BROKERS=${COPY_FROM#*:}
  $RT run --rm --memory 256m --network "$SRC_NET" redpandadata/redpanda:v24.3.7 \
    -X "brokers=$SRC_BROKERS" topic consume unified-events -o start -n "$ROWS" -f '%v\n' \
    | $RT exec -i "$NAME" rpk topic produce unified-events >/dev/null
else
  python3 "$HERE/gen_events.py" "$ROWS" | $RT exec -i "$NAME" rpk topic produce unified-events >/dev/null
fi
END=$($RT exec "$NAME" rpk topic describe unified-events -p | awk 'NR>1 {print $6}')
[ "$END" = "$ROWS" ] || { echo "topic holds $END records, expected $ROWS" >&2; exit 1; }

mkdir -p "$WORK/tables" "$WORK/data"
python3 - "$ROOT/deploy/config/events.json" "$WORK/tables/events.json" "$PORT_KAFKA" "$SEGMENT_ROWS" <<'PY'
import json, sys
src, dst, port, seg = sys.argv[1:]
cfg = json.load(open(src))
cfg["ingestionConfig"]["brokers"] = f"localhost:{port}"
cfg["ingestionConfig"]["maxRowsPerSegment"] = int(seg)
json.dump(cfg, open(dst, "w"))
PY

NO_COLOR=1 "$BIN" --data-dir "$WORK/data" --http "127.0.0.1:$PORT_HTTP" --brokers "localhost:$PORT_KAFKA" \
  --memory-limit 3G --load-tables "$WORK/tables" \
  >"$WORK/server.log" 2>&1 &
SERVER_PID=$!

cpu_seconds() { # cumulative user+system CPU seconds of the server
  if [ -r "/proc/$SERVER_PID/stat" ]; then # Linux: utime + stime in clock ticks
    awk -v hz="$(getconf CLK_TCK)" '{ print ($14 + $15) / hz }' "/proc/$SERVER_PID/stat"
  else # macOS: [[H:]M:]SS.hh
    ps -o time= -p "$SERVER_PID" | awk '{ n = split($1, p, ":"); s = 0; for (i = 1; i <= n; i++) s = s * 60 + p[i]; print s }'
  fi
}
rows_now() {
  curl -s "http://127.0.0.1:$PORT_HTTP/health" | python3 -c '
import json,sys
try: h=json.load(sys.stdin)
except Exception: print(-1); raise SystemExit
best=-1
def walk(x):
    global best
    if isinstance(x,dict):
        if x.get("latest_offset") is not None: best=max(best,x["latest_offset"])
        for v in x.values(): walk(v)
    elif isinstance(x,list):
        for v in x: walk(v)
walk(h); print(best)'
}

rss_kib() { ps -o rss= -p "$SERVER_PID" 2>/dev/null | awk '{print $1 + 0}'; }
T0=""
until [ "$(rows_now)" -ge 0 ] 2>/dev/null; do sleep 0.2; kill -0 "$SERVER_PID" || { cat "$WORK/server.log"; exit 1; }; done
T0=$(python3 -c 'import time;print(time.time())'); C0=$(cpu_seconds); R0=$(rss_kib)
RSS_PEAK=${R0:-0}
DEADLINE=$(( $(date +%s) + 1800 ))
while [ "$(rows_now)" -lt $((ROWS - 1)) ]; do
  [ "$(date +%s)" -lt "$DEADLINE" ] || { echo "timed out" >&2; exit 1; }
  R=$(rss_kib)
  if [ -n "$R" ] && [ "$R" -gt "$RSS_PEAK" ]; then RSS_PEAK=$R; fi
  sleep 0.05
done
T1=$(python3 -c 'import time;print(time.time())'); C1=$(cpu_seconds)
python3 - "$ROWS" "$T0" "$T1" "$C0" "$C1" "${R0:-0}" "$RSS_PEAK" <<'PY'
import sys
rows, t0, t1, c0, c1 = map(float, sys.argv[1:6])
wall = t1 - t0
base_rss = int(sys.argv[6])
peak_rss = int(sys.argv[7])
print(f"rows={int(rows)} wall_s={wall:.1f} rows_per_min={rows / wall * 60:,.0f} "
      f"cpu_s={c1 - c0:.1f} cpu_pct_of_one_core={(c1 - c0) / wall * 100:.0f} "
      f"rss_base_mib={base_rss / 1024:.0f} rss_peak_mib={peak_rss / 1024:.0f} "
      f"rss_growth_mib={(peak_rss - base_rss) / 1024:.0f}")
PY
python3 - "$WORK/server.log" <<'PY'
import re, sys
seals = []
capture = []
after = []
commit = []
sidecars = []
for line in open(sys.argv[1], errors="replace"):
    if "flushing segment" in line:
        rows = re.search(r"rows=(\d+)", line)
        mib = re.search(r"estimated_mb=(\d+)", line)
        if rows and mib:
            seals.append((int(rows.group(1)), int(mib.group(1))))
    if "seal memory before writing" in line:
        value = re.search(r"rss_after_capture_kib=(\d+)", line)
        if value:
            capture.append(int(value.group(1)))
    if "seal memory after writing" in line:
        value = re.search(r"rss_after_seal_kib=(\d+)", line)
        if value:
            after.append(int(value.group(1)))
    if "seal memory after the Iceberg commit" in line:
        value = re.search(r"rss_after_commit_kib=(\d+)", line)
        if value:
            commit.append(int(value.group(1)))
    if "seal memory after the sidecars" in line:
        value = re.search(r"rss_after_sidecars_kib=(\d+)", line)
        if value:
            sidecars.append(int(value.group(1)))
print(f"segments={len(seals)} "
      f"segment_rows={[rows for rows, _ in seals]} "
      f"segment_mib={[mib for _, mib in seals]}")
print(f"seal_rss_after_capture_mib={[kib // 1024 for kib in capture]} "
      f"seal_rss_after_commit_mib={[kib // 1024 for kib in commit]} "
      f"seal_rss_after_sidecars_mib={[kib // 1024 for kib in sidecars]} "
      f"seal_rss_after_write_mib={[kib // 1024 for kib in after]}")
PY
