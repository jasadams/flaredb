# FlareDB Test Environment — Arcstream Pipeline

A test environment that replicates arcstream's real-time analytics pipeline with
FlareDB replacing Apache Pinot. Uses the same Flink streaming jobs and event
producer from arcstream.

## Architecture

```
event-producer ──► raw-events ──► Flink Identity Resolution ──► unified-events
                                                              ├─► Flink Profile Updater ──► profile-updates
                                                              └─► Flink Sessionization  ──► session-events

FlareDB ingests from Kafka:
  unified-events   ──► events table    (append, star-tree indexed)
  profile-updates  ──► profiles table  (UPSERT on tenant_id + canonical_id)
  session-events   ──► sessions table  (append, star-tree indexed)
```

**What's different from arcstream:**
- FlareDB replaces Pinot (controller + broker + server + ZooKeeper)
- ScyllaDB removed (FlareDB's upsert profiles table replaces the live profile store)
- MinIO/S3 removed (Flink checkpoints use local filesystem)
- No query-api or dashboard (query FlareDB directly via SQL REPL)

## Prerequisites

- Docker and Docker Compose
- Rust toolchain (`cargo build` must work in the repo root)

## Quick Start

### 1. Start the infrastructure

```bash
cd deploy
docker compose up -d
```

Wait for Flink to be ready (~2 minutes for Maven build on first run):

```bash
# Watch Flink job submission
docker compose logs -f init-flink-jobs

# Or check the Flink UI
open http://localhost:8081
```

You should see 3 running jobs: Identity Resolution, Profile Updater, Sessionization.

### 2. Start FlareDB

```bash
cd ..  # back to repo root
cargo run -- --data-dir /tmp/flaredb-arcstream --load-tables deploy/config
```

Table configs are loaded automatically from `deploy/config/*.json`. These are the
single source of truth for schemas, indexes, transforms, and ingestion settings.

### 4. Verify data is flowing

```sql
-- Should increase over time
SELECT COUNT(*) FROM events;

-- Events by tenant (2 tenants configured)
SELECT tenant_id, COUNT(*) as cnt FROM events GROUP BY tenant_id;

-- Profiles — unique users (upsert dedup working)
SELECT COUNT(*) FROM profiles;

-- Sessions
SELECT COUNT(*) FROM sessions;

-- Star-tree aggregation
SELECT tenant_id, event_date, COUNT(*) as events
FROM events
GROUP BY tenant_id, event_date
ORDER BY event_date DESC
LIMIT 20;

-- Profile lookup
SELECT canonical_id, total_events, total_sessions, last_country
FROM profiles
WHERE tenant_id = 'acme-corp'
ORDER BY total_events DESC
LIMIT 10;
```

### 5. Monitor ingestion

```
.status
```

Per table: records ingested, records rejected and segments saved since this start
(`.ingest` or a restart begins at zero), the rows in memory not yet saved, and per
partition the last Kafka offset read and the last one saved. The offsets carry over
a stop or restart.

```
.describe events
```

One table's size, rows, columns, indexes, data file location, and ingestion state
(including a stopped one) with its last error. The saved data size leaves out the
delete files of an upsert table. `.tables` shows each table's saved data size.

## Teardown

```
.stop events
.stop profiles
.stop sessions
.quit
```

```bash
cd deploy
docker compose down -v
rm -rf /tmp/flaredb-arcstream
```

## Event rate

The event producer is configured for a dev laptop:
- 2 tenants (acme-corp, globex-inc)
- ~100K events/day (~1.2 events/sec)
- Diurnal curve with random traffic spikes

To increase throughput:

```yaml
# In docker-compose.yml, edit event-producer command:
command: >
  --broker=redpanda:9092
  --topic=raw-events
  --tenants=5
  --target-daily-events=3200000
  --daily-variance=3.0
```

## Kafka topics

| Topic | Source | Consumer |
|-------|--------|----------|
| `raw-events` | event-producer | Flink Identity Resolution |
| `unified-events` | Identity Resolution | FlareDB events table, Profile Updater, Sessionization |
| `identity-merges` | Identity Resolution | (logged, not consumed) |
| `profile-updates` | Profile Updater | FlareDB profiles table |
| `session-events` | Sessionization | FlareDB sessions table |

## Flink jobs

Forked from `arcstream/flink/identity-resolution/` with ScyllaDB dependencies
removed. The Profile Updater job produces profile updates to Kafka only (no
ScyllaDB writes). All other job logic is unchanged.

Flink UI: http://localhost:8081
