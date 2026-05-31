#!/bin/bash
set -euo pipefail

TAG="${1:-1.0.17}"
NS="data-pipeline"

echo "=== Deploying FlareDB stack with tag $TAG ==="

# 1. Push images
echo "Pushing images..."
podman push "ghcr.io/jasadams/arcstream/flaredb:$TAG"
podman push "ghcr.io/jasadams/arcstream/query-api:$TAG"
podman push "ghcr.io/jasadams/arcstream/dashboard:$TAG"

# 2. Apply FlareDB manifests (PVC + ConfigMap + Deployment + Service)
echo "Applying FlareDB manifests..."
kubectl apply -f "$(dirname "$0")/flaredb.yaml"

# 3. Update query-api: add FLAREDB_URL, set DEFAULT_BACKEND=flaredb, bump image
echo "Updating query-api..."
kubectl set image "deploy/query-api" "query-api=ghcr.io/jasadams/arcstream/query-api:$TAG" -n "$NS"
kubectl set env "deploy/query-api" -n "$NS" \
  "FLAREDB_URL=http://flaredb.data-pipeline.svc.cluster.local:8099/query/sql" \
  "DEFAULT_BACKEND=flaredb"

# 4. Update dashboard: DEFAULT_BACKEND=flaredb, no DEV_PANEL, bump image
echo "Updating dashboard..."
kubectl set image "deploy/dashboard" "dashboard=ghcr.io/jasadams/arcstream/dashboard:$TAG" -n "$NS"
kubectl set env "deploy/dashboard" -n "$NS" \
  "DEFAULT_BACKEND=flaredb" \
  "DEV_PANEL-"

# 5. Wait for rollouts
echo "Waiting for rollouts..."
kubectl rollout status "deploy/flaredb" -n "$NS" --timeout=120s
kubectl rollout status "deploy/query-api" -n "$NS" --timeout=120s
kubectl rollout status "deploy/dashboard" -n "$NS" --timeout=120s

echo "=== Done. FlareDB serving the dashboard. ==="
kubectl get pods -n "$NS" -l "app in (flaredb,query-api,dashboard)"
