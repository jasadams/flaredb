# FlareDB Production Deployment Notes

Record of issues found, diagnosed, and resolved while deploying FlareDB as the production OLAP backend for the Arcstream CDP dashboard, replacing Apache Pinot.

## Deployment Architecture

- **Cluster**: k3s single-node
- **Namespace**: `data-pipeline`
- **Components**: FlareDB pod (PVC-backed), query-api (with `DEFAULT_BACKEND=flaredb`), dashboard (Leptos SSR + WASM)
- **Data source**: Redpanda (Kafka-compatible) at `redpanda.data-pipeline.svc.cluster.local:9092`
- **Tiered storage**: Redpanda offloads old segments to NAS MinIO at `192.168.1.100:9000`, bucket `redpanda-tiered`
- **Tables**: `events` (append-only, star-tree indexed), `profiles` (upsert, PK-deduplicated), `sessions` (append-only)

---

## Timestamp Type Support

### Problem

Profiles table columns `first_seen`, `last_seen`, `updated_at` were typed as `Int64` (epoch milliseconds). The Flink enrichment job writes these as JSON numbers. The dashboard's `UserProfileRow` parser expected formatted timestamp strings. The query-api `parse_jsonl` helper silently dropped every row because it couldn't parse an integer as a string, resulting in an empty user profiles list.

Additionally, SQL filters like `WHERE last_seen > {epoch_millis}` failed with:
```
Cannot infer common argument type for comparison operation Timestamp(ms) > Int64
```

### Root Cause

FlareDB had no `Timestamp` data type. Everything was either `Int64` or `Utf8`. Pinot stores timestamps as millis internally but returns them as formatted strings in query results. FlareDB returned raw epoch integers.

### Fix — Four layers touched

**1. Table config** (`deploy/config/profiles.json`):
Changed `first_seen`, `last_seen`, `updated_at` from `"Int64"` to `"Timestamp(Millisecond, None)"`.

**2. Deserializer** (`src/ingestion/deserialize.rs`):
- Added `TimestampMillisecondBuilder` and `TimeUnit` imports
- Added `DataType::Timestamp(TimeUnit::Millisecond, _)` to `is_supported_type()`, `can_coerce()`, `build_column()` match arms
- Reused the `build_int_column!` macro: `build_int_column!(build_timestamp_millis_column, TimestampMillisecondBuilder, i64)` — timestamps are i64 epoch millis from JSON, same coercion logic

**3. Mutable segment** (`src/ingestion/mutable_segment.rs`):
- Added `TimestampMillisecondBuilder` in `make_builder()` for `DataType::Timestamp(Millisecond, _)`
- Added `TimestampMillisecondArray` handling in `append_array_to_builder()`

**4. HTTP serializer** (`src/http_api.rs`):
- Added `Timestamp(Millisecond, _)` match arm in `column_to_json_values()`
- Formats epoch millis as `"%Y-%m-%d %H:%M:%S%.3f"` string using `chrono::DateTime::from_timestamp()`
- Output matches Pinot's format so the dashboard renders identically regardless of backend

### What's still missing

`event_time` on the events table is still `Utf8` because the Flink job emits it as a formatted timestamp string (e.g., `"2025-05-30T14:23:01.000Z"`). Converting this to `Timestamp(Millisecond, None)` requires the deserializer to parse ISO 8601 strings into epoch millis — a separate piece of work (not just adding a match arm).

---

## Derived Column Transforms (event_date / event_hour NULL)

### Problem

Time-series charts on the dashboard showed no data. Queries grouping by `event_date` or `event_hour` returned zero rows because those columns were entirely NULL in the mutable segment.

### Root Cause

`event_date` and `event_hour` are derived columns — computed by `DATE_FROM_STRING` and `HOUR_FROM_STRING` transforms applied to `event_time`. The deserializer was called with the full 19-column schema (including derived columns), so it created NULL placeholder columns for `event_date` and `event_hour`. Then `apply_transforms` appended real values as columns 20 and 21. But `append_batch` on the mutable segment only took columns 0-18, getting the NULLs.

### Fix

Added `deser_schema` to `LoopContext` in `src/ingestion/task.rs`:
- On startup, computes a base schema by stripping derived column names from the full schema
- Passes `deser_schema` (17 columns) to `deserialize_json_batch` instead of the full schema (19 columns)
- Deserializer produces a 17-column batch, `apply_transforms` extends it to 19 columns with real values, `append_batch` gets real data

---

## Dockerfile and Container Build Issues

### glibc version mismatch

**Symptom**: `CrashLoopBackOff` with `/usr/local/bin/flaredb: /lib/x86_64-linux-gnu/libc.so.6: version 'GLIBC_2.38' not found`

**Cause**: Builder stage used `rust:latest` (Debian trixie, glibc 2.41), runtime used `debian:bookworm-slim` (glibc 2.36). Binary compiled against newer glibc can't run on older.

**Fix**: Changed runtime to `debian:trixie-slim` to match the builder's glibc.

### Rust version too old

**Symptom**: Build failure — `roaring@0.11.4` requires rustc 1.90, but `rust:1.87-bookworm` was pinned.

**Fix**: Changed to `rust:latest` (unpinned).

### Linter reverts Dockerfile

The project linter/formatter reverts `Dockerfile` to its committed state (`rust:1.87-bookworm` / `debian:bookworm-slim`). The correct Dockerfile must use `rust:latest` builder and `debian:trixie-slim` runtime. These changes need to be committed to stop the reversion.

### PVC permission denied

**Symptom**: `CrashLoopBackOff` with permission errors writing to `/data`.

**Cause**: Dockerfile has `USER flaredb` but the PVC mount is owned by root.

**Fix**: Added `securityContext: {runAsUser: 0, runAsGroup: 0}` to the container spec. Longer-term fix: init container to `chown` the mount.

### Container build cache

**NEVER use `--no-cache`** on FlareDB container builds. A full uncached build downloads all crates and compiles from scratch — takes approximately 1 hour. With cache, only the `cargo build` step reruns for source changes (~2-5 minutes). Only bypass cache if debugging a specific layer cache corruption.

### Container build host dependencies

All Arcstream Rust services (FlareDB, query-api, dashboard) must build inside containers. Host builds fail due to missing system libraries:
- `cargo-leptos` needs OpenSSL headers (`openssl-devel`)
- `query-api` needs libcurl (`libcurl-devel`)
- The Dockerfiles have the correct `apt-get install` for these

Dashboard builds use `docker/dashboard.Dockerfile` with trunk (NOT cargo-leptos on host).

---

## Health Endpoint

FlareDB had no health check endpoint. Kubernetes liveness/readiness probes returned 404, causing unnecessary restarts.

**Fix**: Added `/health` GET endpoint in `src/http_api.rs`:
```rust
.route("/health", axum::routing::get(|| async { "ok" }))
```

---

## Star-Tree Dimension Mismatch

### Problem

Dashboard queries doing hourly GROUP BY (`GROUP BY event_date, event_hour`) hit `DATASOURCE_SCAN` instead of the star-tree, because the star-tree dimensions didn't include `event_hour`, `browser`, or `page_url`.

### Root Cause

FlareDB's star-tree was configured with 5 dimensions:
```json
["tenant_id", "event_date", "country", "event_type", "device_type"]
```

Pinot's actual configuration has 8:
```json
["tenant_id", "event_date", "event_hour", "country", "event_type", "device_type", "browser", "page_url"]
```

### Fix

Updated `deploy/config/events.json` to match Pinot's dimension list. Requires ConfigMap update + FlareDB restart + PVC wipe (star-tree must be rebuilt from re-ingested data).

---

## Pinot-Specific SQL (`ago()`)

### Problem

Query-api used Pinot's `ago('PT24H')` function for time-range filtering. FlareDB doesn't implement `ago()`.

### Fix

Removed all `ago()` usage from `query-api/src/schema/stats.rs` and `query-api/src/schema/tenant.rs`. Time cutoffs are now computed in Rust:
- `cutoff_millis()` — epoch milliseconds for string-typed timestamp columns
- `cutoff_timestamp()` — formatted string for `Timestamp(Millisecond)` columns (e.g., `'2025-05-30 14:00:00.000'`)

Also removed the `translate_sql()` / `ago_regex()` / `iso_duration_to_sql()` translation layer from `query-api/src/db/flaredb.rs` — FlareDB SQL is now passed through directly.

---

## Dashboard Hydration Mismatch

### Problem

The analytics page crashed with `panicked at tachys hydration.rs:195:9 internal error: entered unreachable code`. This is a Leptos SSR/WASM hydration mismatch — the server-rendered HTML doesn't match what WASM expects.

### Root Cause

The `DEV_PANEL` environment variable gate caused SSR to render `dev_panel_available = true` (env var set on server) while WASM initialized it as `false` (no env var in browser). The HTML tree diverged.

### Fix

`DevPanelAvailable` uses an `RwSignal<bool>` that starts as `false` on both SSR and WASM sides. The SSR shell injects a `<meta name="dev-panel" content="1"/>` tag when the env var is set. A WASM `Effect` reads the meta tag post-hydration and sets the signal. Since both sides start `false`, hydration matches. The signal update happens after hydration completes, so the DOM update is a normal reactive update, not a hydration mismatch.

---

## Stale Segments from Crashed Pods

Previous FlareDB pods that crashed left corrupt or partial segments on the PVC. New pods couldn't start cleanly.

**Fix**: One-time cleanup via busybox pod:
```bash
kubectl run cleanup --rm -i --image=busybox --restart=Never -n data-pipeline \
  --overrides='...' -- sh -c "rm -rf /data/*"
```

After cleanup, FlareDB starts fresh and re-ingests from Kafka (offset checkpoint is also cleared, so it replays from earliest).

---

## ImagePullBackOff

New `flaredb` package on `ghcr.io` defaulted to private visibility. Kubernetes couldn't pull the image without an `imagePullSecret`.

**Fix**: Made the package public on GitHub (Settings > Packages > flaredb > Danger Zone > Change visibility > Public). No pull secret needed.

---

## Upsert Read-Path Performance

### Problem

Profiles table (upsert, ~120K rows) was 3x slower than events table (~1M rows) for simple COUNT queries. This is backwards — fewer rows should be faster.

### Root Cause

`MutableSegment::snapshot()` materialized all rows (including dead/overwritten ones from upserts) into Arrow arrays, then filtered with the validity bitmap afterward. For profiles with a high update rate, most rows are dead — materializing them is wasted work.

### Fix

Added `snapshot_projected()` to `MutableSegment`:
1. Read the validity bitmap first
2. Only materialize rows where the bitmap bit is set
3. Only project requested columns (not all 28)
4. Skip cast operations for columns already in the target type

This matches Pinot's `validDocIds` pattern — bitmap-first filtering, then selective materialization.
