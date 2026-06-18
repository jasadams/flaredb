#!/usr/bin/env bash
# Run the locally-built flaredb against local Redpanda + MinIO (S3-backed).
set -euo pipefail
DATA=/tmp/fla108-data
rm -rf "$DATA"; mkdir -p "$DATA"
export FLAREDB_S3_ENDPOINT=http://localhost:9000
export FLAREDB_S3_BUCKET=flaredb-fla108
export FLAREDB_S3_ACCESS_KEY_ID=minioadmin
export FLAREDB_S3_SECRET_ACCESS_KEY=minioadmin
export FLAREDB_S3_ALLOW_HTTP=true
export RUST_LOG=${RUST_LOG:-rust_olap=info}
# Compaction min_segment_age override (test/operator knob). It is an env-backed
# clap arg, so the binary reads it directly when set; re-exporting makes the
# pass-through explicit. Unset => binary uses its 120s default (wedge behavior).
if [ -n "${FLAREDB_MIN_SEGMENT_AGE_SECS:-}" ]; then
  export FLAREDB_MIN_SEGMENT_AGE_SECS
fi
# Table config directory. Defaults to the wedge config; the compaction harness
# points this at config-compaction (small maxRowsPerSegment) without touching
# the wedge config. Unset => byte-for-byte identical to the original wedge run.
TABLES_DIR=${TABLES_DIR:-deploy/config}
exec target/release/rust-olap \
  --data-dir "$DATA" \
  --http 127.0.0.1:8099 \
  --brokers localhost:19092 \
  --load-tables "$TABLES_DIR"
