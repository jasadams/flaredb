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
exec target/release/rust-olap \
  --data-dir "$DATA" \
  --http 127.0.0.1:8099 \
  --brokers localhost:19092 \
  --load-tables deploy/config
