#!/usr/bin/env bash
# Kafka ingest throughput benchmark (FLA-214). Runs in minutes.
#
# Starts its own small Redpanda container, fills one single-partition topic with
# N generated FLA-200-shaped events (benchmarks/gen_events.py), starts FlareDB
# natively against it with the `events` table of deploy/config/events.json, and
# reports rows/min and CPU from first record to the last offset.
#
#   benchmarks/ingest_throughput.sh [--rows N] [--bin PATH] [--keep-topic]
#
# Needs: docker, python3, a release build (scripts/dev-build cargo build --release).
# macOS needs the memory flags below; they are harmless on Linux.
set -euo pipefail

ROWS=300000
BIN=target/release/rust-olap
SEGMENT_ROWS=100000
PORT_KAFKA=29192
PORT_HTTP=28214
NAME=fla214bench-redpanda
while [ $# -gt 0 ]; do
  case "$1" in
    --rows) ROWS=$2; shift 2 ;;
    --bin) BIN=$2; shift 2 ;;
    --segment-rows) SEGMENT_ROWS=$2; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

case "$BIN" in /*) ;; *) BIN="$PWD/$BIN" ;; esac
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(dirname "$HERE")
WORK=$(mktemp -d "${TMPDIR:-/tmp}/fla214bench.XXXXXX")
SERVER_PID=""
cleanup() {
  if [ -n "$SERVER_PID" ]; then kill "$SERVER_PID" 2>/dev/null || true; fi
  docker rm -f "$NAME" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

docker rm -f "$NAME" >/dev/null 2>&1 || true
docker run -d --name "$NAME" --memory 1g -p "$PORT_KAFKA:$PORT_KAFKA" \
  redpandadata/redpanda:v24.3.7 redpanda start --smp 1 --memory 512M --overprovisioned \
  --node-id 0 --check=false --kafka-addr "0.0.0.0:$PORT_KAFKA" \
  --advertise-kafka-addr "localhost:$PORT_KAFKA" >/dev/null
for _ in $(seq 60); do
  docker exec "$NAME" rpk cluster info >/dev/null 2>&1 && break
  sleep 1
done
docker exec "$NAME" rpk topic create unified-events -p 1 >/dev/null
python3 "$HERE/gen_events.py" "$ROWS" | docker exec -i "$NAME" rpk topic produce unified-events >/dev/null
END=$(docker exec "$NAME" rpk topic describe unified-events -p | awk 'NR>1 {print $6}')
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

"$BIN" --data-dir "$WORK/data" --http "127.0.0.1:$PORT_HTTP" --brokers "localhost:$PORT_KAFKA" \
  --memory-envelope 4G --memory-ingestion 1G --memory-limit 3G --load-tables "$WORK/tables" \
  >"$WORK/server.log" 2>&1 &
SERVER_PID=$!

cpu_seconds() { # cumulative user+system CPU seconds of the server
  ps -o time= -p "$SERVER_PID" | awk -F'[:.]' '{ n=NF; s=$(n-1)+$(n-2)*60; if (n>=4) s+=$(n-3)*3600; print s+$n/100 }'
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

T0=""
until [ "$(rows_now)" -ge 0 ] 2>/dev/null; do sleep 0.2; kill -0 "$SERVER_PID" || { cat "$WORK/server.log"; exit 1; }; done
T0=$(python3 -c 'import time;print(time.time())'); C0=$(cpu_seconds)
DEADLINE=$(( $(date +%s) + 1800 ))
while [ "$(rows_now)" -lt $((ROWS - 1)) ]; do
  [ "$(date +%s)" -lt "$DEADLINE" ] || { echo "timed out" >&2; exit 1; }
  sleep 0.5
done
T1=$(python3 -c 'import time;print(time.time())'); C1=$(cpu_seconds)
python3 - "$ROWS" "$T0" "$T1" "$C0" "$C1" <<'PY'
import sys
rows, t0, t1, c0, c1 = map(float, sys.argv[1:])
wall = t1 - t0
print(f"rows={int(rows)} wall_s={wall:.1f} rows_per_min={rows / wall * 60:,.0f} "
      f"cpu_s={c1 - c0:.1f} cpu_pct_of_one_core={(c1 - c0) / wall * 100:.0f}")
PY
