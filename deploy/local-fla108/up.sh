#!/usr/bin/env bash
# Bring up local Redpanda + MinIO for the FLA-108 wedge-reproduction test.
set -euo pipefail
NET=fla108net
podman network exists $NET || podman network create $NET >/dev/null
echo "== MinIO =="
podman rm -f fla108-minio >/dev/null 2>&1 || true
podman run -d --name fla108-minio --network $NET \
  -p 9000:9000 -p 9001:9001 \
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin \
  quay.io/minio/minio server /data --console-address ":9001" >/dev/null
echo "== Redpanda =="
podman rm -f fla108-redpanda >/dev/null 2>&1 || true
podman run -d --name fla108-redpanda --network $NET \
  -p 19092:19092 -p 9644:9644 \
  docker.io/redpandadata/redpanda:v24.3.7 \
  redpanda start --mode dev-container --smp 1 --memory 1G --overprovisioned \
  --kafka-addr internal://0.0.0.0:9092,external://0.0.0.0:19092 \
  --advertise-kafka-addr internal://fla108-redpanda:9092,external://localhost:19092 >/dev/null
echo "waiting for redpanda..."
for i in $(seq 1 40); do
  if podman exec fla108-redpanda rpk cluster health 2>/dev/null | grep -q "Healthy:.*true"; then echo "redpanda healthy"; break; fi
  sleep 2
done
podman exec fla108-redpanda rpk topic create profile-updates unified-events -p 1 2>/dev/null || true
echo "== MinIO bucket =="
for i in $(seq 1 20); do curl -sf -o /dev/null http://localhost:9000/minio/health/live && break; sleep 1; done
podman run --rm --network $NET --entrypoint /bin/sh quay.io/minio/mc -c \
  "mc alias set m http://fla108-minio:9000 minioadmin minioadmin && mc mb -p m/flaredb-fla108 && mc ls m" || true
echo "INFRA UP: kafka=localhost:19092 s3=http://localhost:9000 bucket=flaredb-fla108"
