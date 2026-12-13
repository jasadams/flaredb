> **SUPERSEDED (2026-12-08, FLA-218):** the reset's baseline is now the ClickBench run in
> [`2026-12-clickbench.md`](2026-12-clickbench.md), taken on public data anyone can download. This
> arcstream baseline stays as history; its dataset cannot be regenerated (see below).

# FlareDB release baseline: back-to-basics reset (FLA-200)

Per-query medians, p95s and `EXPLAIN` plans for the 48 dashboard queries, recorded **before**
the reset rebuilds the aggregate path on DataFusion's own final aggregate (see
`docs/plans/2026-12-05-back-to-basics-design.md`). The reset's "after" run repeats this
procedure on the same data and compares against the tables below.

## Read this first: problems and limits of this baseline

- **The dataset cannot be regenerated.** `event-producer` is not deterministic: two runs with
  identical flags (`--backfill --backfill-start=2026-09-01 --backfill-end=2026-11-30 --seed=42
  --tenants=5 --target-daily-events=228000`) produced **25,288,420** and **28,210,568** events;
  the run used here produced **28,497,763**. (`event_id` and `session_id` are `Uuid::new_v4`;
  the count also varies, so some other part is unseeded.) Another machine reproduces the
  *procedure*, not the data, and its numbers are only comparable if it re-ingests the same
  Redpanda topics. The topics of this run are kept in the Docker volume
  `fla200bench_redpanda-data` (Docker reports 21.07 GB) on the machine that recorded this
  baseline; see "Re-ingesting this dataset for the after-run".
- **Q40 returns 0 rows by construction** (events strictly after the newest event of the
  user in the query). It times an empty result.
- **Slow queries:** Q35 and Q36 (tenant event list) take about 9.1 s; Q30, Q31 and Q33 (user
  list) 0.48 to 0.54 s; Q38, Q47, Q48 (event detail) about 0.335 s. All are `df-scan`.
- **No query errored in either run, and no index job failed** (the earlier trial runs of this
  ticket had two failed index jobs after a stop and restart; the single uninterrupted start
  used here has none). `events`, `sessions` and `profiles` each have 19 sealed segments and
  one mutable tail segment (the tail has no index by definition).
- **Single-machine noise.** The Mac was not idle (Docker VM, `kernel_task`, a browser) and
  FlareDB ran at `nice` 5, inherited from the agent shell. Timings are wall-clock `curl` times
  over localhost HTTP, including JSON encoding.
- **Run-to-run spread (two runs, no restart between them):** spread = (larger median minus
  smaller median) as a share of the smaller. At most 5% for 30 of the 48 queries, at
  most 10% for 39; median spread 3.2%. The widest are on queries that take 10 to 25 ms,
  where 2 ms is 10 to 20%: Q28 21.3% (4.12 ms), Q10 20.7% (2.35 ms), Q14 20.4% (2.36 ms), Q02 20.1% (2.21 ms), Q29 18.0% (3.14 ms), Q15 14.7% (2.51 ms).
  A later run whose median lies within a query's spread band is within noise for that query;
  for queries under 25 ms treat anything under about 4 ms as noise.
- **Ingest is slow and not CPU-bound.** About 120k rows per minute per table at about 4% CPU
  (events took about 4 hours). Not investigated here.
- **macOS needs memory flags.** Without `--memory-envelope` and `--memory-limit` FlareDB exits
  at start-up (it cannot detect system memory); the commands below include them (plus
  `--memory-ingestion`).

## Environment

| | |
|---|---|
| FlareDB commit | `088a46e871917706bb5e6d202de2450e642cbf09` on `main` (`fd9f520` plus the macOS reader-clock fix, PR #142). Without that fix a macOS FlareDB answers no query. The Linux code path is unchanged by the fix. |
| Build | `scripts/dev-build cargo build --release --locked`, rustc 1.100.0 stable, aarch64-apple-darwin, from a checkout of exactly that commit |
| CPU | Apple M1 Max, 10 cores |
| RAM | 32 GiB |
| OS | macOS 27.2.1 (build 26B131), Darwin 27.2.0 |
| FlareDB process | native on macOS, `nice` 5, localhost HTTP, one uninterrupted start, no restart between ingest and either run |
| Docker Desktop | 29.9.2; VM 10 CPUs, 7.75 GiB; runs only redpanda, Flink, MinIO and iceberg-rest |
| arcstream | `jasadams/arcstream` at `fdb2484`; `deploy/docker-compose.yml` is used unmodified |
| Run date | 2026-12-07 (UTC); timing runs started 23:23 and 23:36 UTC |

Image digests used (pinned in `pins.yml` and the override below):

```text
redpandadata/redpanda:v24.3.7 -> redpandadata/redpanda@sha256:f3049dcb004ce1ccc0a8b3dc3c7d6ca1f32cb4d6d1da98a47874457dd8cb9907
ghcr.io/jasadams/arcstream/flink:latest -> ghcr.io/jasadams/arcstream/flink@sha256:eff67450f35a297f0db3876c309ddb77d56787d453a1c68cde41de6e59d6890c
ghcr.io/jasadams/arcstream/event-producer:latest -> ghcr.io/jasadams/arcstream/event-producer@sha256:5b6abeea721a8510baa199d4f1dae9287177f68dd6676ff176b12db70c3d2358
apache/iceberg-rest-fixture:1.10.1 -> apache/iceberg-rest-fixture@sha256:f7d679d30ac9c640bdeb2c015dff533cd3c8f1c7d491ebcb5d436f9a42db1d6f
docker.io/bitnamilegacy/minio:latest -> bitnamilegacy/minio@sha256:451fe6858cb770cc9d0e77ba811ce287420f781c7c1b806a386f6896471a349c
```

## Dataset

| | |
|---|---|
| Producer | `event-producer --broker=redpanda:9092 --topic=raw-events --backfill --backfill-start=2026-09-01 --backfill-end=2026-11-30 --seed=42 --tenants=5 --target-daily-events=228000` (published amd64 image, which has `--backfill`) |
| Determinism test | same flags into two scratch topics: 25,288,420 and 28,210,568 events. **Not deterministic.** |
| Events produced (this run) | 28,497,763 over the 90 days 2026-09-01 to 2026-11-30 |
| Flink output | `unified-events` 28,497,763; `session-events` 631,884; `profile-updates` 2,536,956 |
| `events` | 28,497,763 rows; `maxRowsPerSegment` 1,425,000; 19 sealed segments of 1,425,000 rows + 1 mutable of 1,422,763 |
| `sessions` | 631,884 rows; `maxRowsPerSegment` 31,600; 19 sealed segments of 31,600 + 1 mutable of 31,484 |
| `profiles` | 2,536,956 upsert updates = 400,725 current rows; `maxRowsPerSegment` 126,900; 19 sealed segments of 126,900 + 1 mutable of 125,856 |
| Ingest | single uninterrupted start of FlareDB with a fresh data directory, fresh MinIO bucket and fresh Iceberg catalog, consuming from offset 0 |
| Time anchor | the relative windows ("last 30 minutes / 24 hours / 7 days") are anchored with `--as-of "2026-11-30 00:00:00"` (the end of the backfill), so they are the same on any day |

Row counts were checked against the topics before timing: `SELECT COUNT(*)` returned
28,497,763 / 631,884 / 400,725 (`profiles` counts distinct primary keys; 2,536,956 updates).
`EXPLAIN` reports 20 segments for each table.

## Reproducing the procedure

Works with `docker compose` or `podman compose` (replace `docker` in the `c` function).
The credentials are placeholders; use any throwaway values. The commands are for bash or zsh.
Stop any other stack that holds ports 19092 or 8099 (for example `arcstream-kascada`) before starting.

```bash
export BENCH_S3_KEY=<minio-user>  BENCH_S3_SECRET=<minio-password>   # throwaway, never committed
ARC=~/repos/jasadams/arcstream          # git clone https://github.com/jasadams/arcstream; git -C $ARC checkout fdb2484
WORK=$(mktemp -d)                       # holds the override, pins, table configs and FlareDB data
c() { docker compose -p fla200bench -f "$ARC/deploy/docker-compose.yml" -f "$WORK/bench-override.yml" -f "$WORK/pins.yml" "$@"; }
```

**1. Compose override** (`$WORK/bench-override.yml`; never committed to arcstream). It adds
MinIO and the Iceberg REST catalog. The ticket asked for `quay.io/minio/minio`, which no longer
pulls (HTTP 401), so MinIO is the Bitnami build.

```yaml
# Override for the FlareDB release baseline (FLA-200). Never commit it to arcstream.
# Adds MinIO + an Iceberg REST catalog to arcstream's deploy/docker-compose.yml.
services:
  # quay.io/minio/minio is no longer pullable (401), so this uses the Bitnami
  # build of MinIO, which creates the bucket itself via MINIO_DEFAULT_BUCKETS.
  minio:
    image: docker.io/bitnamilegacy/minio:latest@sha256:451fe6858cb770cc9d0e77ba811ce287420f781c7c1b806a386f6896471a349c
    environment:
      MINIO_ROOT_USER: ${BENCH_S3_KEY}
      MINIO_ROOT_PASSWORD: ${BENCH_S3_SECRET}
      MINIO_DEFAULT_BUCKETS: flaredb-bench
    ports:
      - "9000:9000"
    volumes:
      - minio-data:/bitnami/minio/data
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:9000/minio/health/live"]
      interval: 5s
      timeout: 3s
      retries: 20

  iceberg-rest:
    image: apache/iceberg-rest-fixture:1.10.1@sha256:f7d679d30ac9c640bdeb2c015dff533cd3c8f1c7d491ebcb5d436f9a42db1d6f
    user: "0"  # a fresh named volume is root-owned; the image's default user cannot create the sqlite file
    ports:
      - "8181:8181"
    environment:
      AWS_ACCESS_KEY_ID: ${BENCH_S3_KEY}
      AWS_SECRET_ACCESS_KEY: ${BENCH_S3_SECRET}
      AWS_REGION: us-east-1
      CATALOG_CATALOG__IMPL: org.apache.iceberg.jdbc.JdbcCatalog
      CATALOG_URI: jdbc:sqlite:file:/catalog/iceberg_rest.db?journal_mode=WAL&busy_timeout=30000
      CATALOG_WAREHOUSE: s3://flaredb-bench/wh
      CATALOG_IO__IMPL: org.apache.iceberg.aws.s3.S3FileIO
      CATALOG_S3_ENDPOINT: http://minio:9000
      CATALOG_S3_PATH__STYLE__ACCESS: "true"
    volumes:
      - iceberg-catalog:/catalog
    depends_on:
      minio:
        condition: service_healthy

volumes:
  minio-data:
  iceberg-catalog:
```

```yaml
# $WORK/pins.yml
# Image pins (same images the baseline pulled, by digest)
services:
  redpanda:
    image: redpandadata/redpanda:v24.3.7@sha256:f3049dcb004ce1ccc0a8b3dc3c7d6ca1f32cb4d6d1da98a47874457dd8cb9907
  flink-jobmanager:
    image: ghcr.io/jasadams/arcstream/flink:latest@sha256:eff67450f35a297f0db3876c309ddb77d56787d453a1c68cde41de6e59d6890c
  flink-taskmanager:
    image: ghcr.io/jasadams/arcstream/flink:latest@sha256:eff67450f35a297f0db3876c309ddb77d56787d453a1c68cde41de6e59d6890c
  init-flink-jobs:
    image: ghcr.io/jasadams/arcstream/flink:latest@sha256:eff67450f35a297f0db3876c309ddb77d56787d453a1c68cde41de6e59d6890c
  event-producer:
    image: ghcr.io/jasadams/arcstream/event-producer:latest@sha256:5b6abeea721a8510baa199d4f1dae9287177f68dd6676ff176b12db70c3d2358
```

**2. Infrastructure and Flink.** Setup facts: the Flink jobs fail unless the four topics exist
first; the `flink-checkpoints` volume must be writable by the Flink user; the Iceberg catalog
needs `user: "0"` (already in the override).

```bash
c up -d redpanda minio iceberg-rest flink-jobmanager flink-taskmanager
docker run --rm -v fla200bench_flink-checkpoints:/c alpine chmod 777 /c
c restart flink-jobmanager flink-taskmanager
c exec redpanda rpk topic create raw-events unified-events session-events profile-updates -p 1
until curl -sf localhost:8081/overview | grep -q '"slots-available":[1-9]'; do sleep 3; done
c up -d --force-recreate init-flink-jobs      # submits the 3 Flink jobs
curl -s localhost:8081/jobs/overview | jq -c '.jobs[]|{name,state}'      # all RUNNING
```

**3. Backfill** (do not start the compose `flaredb`, `query-api` or `dashboard` services):

```bash
c run -d --no-deps --name fla200bench-producer event-producer --broker=redpanda:9092 --topic=raw-events \
  --backfill --backfill-start=2026-09-01 --backfill-end=2026-11-30 --seed=42 --tenants=5 --target-daily-events=228000
```

**4. Let Flink drain, then stop it.** The producer takes a few minutes. Wait until the lag of
the consumer groups `flink-identity-resolution`, `flink-profile-updater` and
`flink-sessionization` is 0 (`c exec redpanda rpk group describe <group>`, field `TOTAL-LAG`)
and `session-events` has stopped growing (sessions are emitted 30 minutes after their last
event; allow about 30 more minutes). Record the end offsets of `raw-events`, `unified-events`,
`session-events` and `profile-updates`. Then:

```bash
docker rm -f fla200bench-producer; c stop flink-taskmanager flink-jobmanager init-flink-jobs
```

**5. Table configs.** A copy of `deploy/config/flaredb-tables-m3/` with `maxRowsPerSegment` set
so each table has about 20 segments. Use `ceil(rows / 20)` rounded up (the values below are for
this run's counts; recompute for yours):

```bash
cp -R $ARC/deploy/config/flaredb-tables-m3 $WORK/tables
jq '.ingestionConfig.maxRowsPerSegment=1425000' $WORK/tables/events.json   > $WORK/t && mv $WORK/t $WORK/tables/events.json
jq '.ingestionConfig.maxRowsPerSegment=126900'  $WORK/tables/profiles.json > $WORK/t && mv $WORK/t $WORK/tables/profiles.json
jq '.ingestionConfig.maxRowsPerSegment=31600'   $WORK/tables/sessions.json > $WORK/t && mv $WORK/t $WORK/tables/sessions.json
```

These row settings are shared by the baseline and the candidate. The baseline
binary (`088a46e`) still measures segments by the old inflated input-batch sum,
so do **not** give it a `maxSegmentBytes` – it would seal at ~42k rows. Only the
candidate run (FLA-244+, after step 6) applies a byte limit, and with headroom
above the row target so rows still govern:

```bash
# Candidate only: the real segment measure is ~512 B/row, so 1,425,000 rows is
# ~730 MB. 1.1 GB gives 1.5x headroom, keeping the row limit in charge while
# bounding a segment.
jq '.ingestionConfig.maxSegmentBytes=1100000000' $WORK/tables/events.json > $WORK/t && mv $WORK/t $WORK/tables/events.json
```

Each topic has one partition. The candidate's fixed reservation is then
`events` 2 x 1.1 GB = 2.2 GB, `profiles` and `sessions` 2 x 128 MiB each
(0.5 GB) and three 256 KiB queues: about 2.7 GB of the recipe's
`--memory-limit 18G`, leaving query and cache headroom.

**6. Build FlareDB at the baseline commit and start it once.** Do not stop it between ingest and
the two timing runs: stopping flushes the tail segments into extra sealed segments.

```bash
cd <flaredb checkout>
git fetch origin && git checkout 088a46e871917706bb5e6d202de2450e642cbf09
scripts/dev-build cargo build --release --locked
cp target/release/rust-olap $WORK/flaredb-baseline
git checkout main                       # the benchmark scripts and this file
mkdir $WORK/data
FLAREDB_S3_ENDPOINT=http://localhost:9000 FLAREDB_S3_BUCKET=flaredb-bench \
FLAREDB_S3_ACCESS_KEY_ID=$BENCH_S3_KEY FLAREDB_S3_SECRET_ACCESS_KEY=$BENCH_S3_SECRET FLAREDB_S3_ALLOW_HTTP=true \
FLAREDB_ICEBERG_SINK_URI=http://localhost:8181 FLAREDB_ICEBERG_SINK_WAREHOUSE=s3://flaredb-bench/wh \
FLAREDB_ICEBERG_SINK_NAMESPACE=flaredb \
$WORK/flaredb-baseline --data-dir $WORK/data --http 0.0.0.0:28099 --brokers localhost:19092 \
  --memory-envelope 24G --memory-ingestion 12G --memory-limit 18G --load-tables $WORK/tables
```

`--memory-envelope` and `--memory-limit` are mandatory on macOS (`--memory-ingestion` sizes the
retained ingestion memory); on Linux leave all three out. Wait until
`curl localhost:28099/health` shows the `events` partition at the last offset (end offset minus 1)
and `SELECT COUNT(*)` on `events`, `sessions` and `profiles` matches the topics (see Dataset).
Check the FlareDB log for `index job failed` lines; there should be none.

**7. Benchmark twice, with no restart in between,** from the FlareDB checkout:

```bash
benchmarks/query_benchmark.sh --flaredb-only --runs 30 --as-of "2026-11-30 00:00:00"   # run 1
benchmarks/query_benchmark.sh --flaredb-only --runs 30 --as-of "2026-11-30 00:00:00"   # run 2
benchmarks/baseline_report.sh benchmarks/results/<run1>-flaredb.tsv benchmarks/results/<run2>-flaredb.tsv
```

Each run writes `<timestamp>.md`, `<timestamp>-flaredb.tsv` and `<timestamp>-flaredb-plans.md`
under `benchmarks/results/` (untracked). The dynamic values (the newest `acme-corp` event, its
event time and canonical id) come from FlareDB. `--flaredb-only` needs only FlareDB at
`http://localhost:28099` (override with `FLARE_URL`).

**8. Tear down.**

```bash
kill <flaredb pid>; c down --remove-orphans
docker volume rm fla200bench_flink-checkpoints fla200bench_iceberg-catalog fla200bench_minio-data
# keep fla200bench_redpanda-data if the after-run must re-ingest this exact dataset
```

## Re-ingesting this dataset for the after-run

The topics of this run are in the volume `fla200bench_redpanda-data` (project name
`fla200bench`, 21.07 GB as reported by Docker). In a new shell, first run the setup block
at the top of "Reproducing the procedure" (the exports and the `c` function) and step 1 (write
`$WORK/bench-override.yml` and `$WORK/pins.yml` into a fresh `$WORK`). Stop any other stack that
holds ports 19092 or 8099 (for example `arcstream-kascada`) first. With no container
running:

```bash
docker volume ls --format '{{.Name}}' | grep -E 'fla200bench_(minio-data|iceberg-catalog)' \
  && echo "stale MinIO/catalog volumes exist: remove them first" || echo "fresh"
c up -d redpanda minio iceberg-rest          # same project name, so the redpanda volume is reused
c exec redpanda rpk topic describe unified-events -p      # expect end offset 28497763
mkdir $WORK/data                             # fresh FlareDB data dir
```

The `minio-data` and `iceberg-catalog` volumes must be absent (the check above), so the bucket and
the catalog are fresh. FlareDB starts at offset 0 because its start offset comes from its own
data directory and the Iceberg watermark (`src/recovery.rs:1300`), with auto-commit off and
explicit partition assignment (`src/ingestion/task.rs:609-632`); the Kafka group offsets kept
in the Redpanda volume do not matter.

Then follow steps 5 to 8 (table configs, build the *after* commit, one uninterrupted start,
two runs with the same `--as-of`). Do not start Flink or the producer.

## Changes to `query_benchmark.sh`

`--flaredb-only` is new. In the Pinot comparison mode these things changed, nothing else:
the run count is also accepted as `--runs N` (a bare number still works); an unrecognised
argument now exits with status 2 instead of being used as the run count; relative timestamps
come from a portable helper (GNU `date` or BSD `date`, same output); every FlareDB request uses
`$FLARE_URL` (default `http://localhost:28099`, the old literal); and `--as-of` is accepted.
Query order and the Pinot logic are as before.

## Results

30 timed runs per query; the median is the 16th and p95 the 29th of the sorted wall-clock
times, in ms. Any timed run that does not return HTTP 200 turns the query into `FAIL`.
Q46 runs last in `--flaredb-only` mode (it can take a memory-limited server down). Rows is
the result row count; Path and Segs come from `EXPLAIN` (`seg-query` = `SegmentQueryExec`,
Segs = segments it scans; `df-scan` = DataFusion scan, for which Segs is not measured, so its
0 does not mean zero segments were scanned).

| # | Category | Run 1 median (ms) | Run 2 median (ms) | Run 1 p95 (ms) | Run 2 p95 (ms) | Spread (ms) | Spread (%) | Status | Rows | Path | Segs |
|---|----------|------:|------:|------:|------:|------:|------:|--------|-----:|------|-----:|
| Q01 | Global | 37.41 | 36.31 | 61.23 | 40.61 | 1.10 | 3.0 | OK | 1 | seg-query | 20 |
| Q02 | Global | 13.23 | 11.02 | 15.09 | 13.68 | 2.21 | 20.1 | OK | 1 | seg-query | 20 |
| Q03 | Global | 30.90 | 29.23 | 34.82 | 35.73 | 1.67 | 5.7 | OK | 1 | seg-query | 20 |
| Q04 | Tenant | 18.88 | 17.47 | 20.66 | 22.25 | 1.41 | 8.1 | OK | 5 | seg-query | 20 |
| Q05 | Tenant | 45.30 | 43.24 | 57.39 | 50.18 | 2.06 | 4.8 | OK | 5 | seg-query | 20 |
| Q06 | Tenant | 18.69 | 17.99 | 20.66 | 22.60 | 0.70 | 3.9 | OK | 1 | seg-query | 20 |
| Q07 | Tenant | 59.58 | 56.94 | 64.15 | 61.42 | 2.64 | 4.6 | OK | 1 | seg-query | 20 |
| Q08 | Tenant | 34.23 | 31.73 | 37.54 | 36.37 | 2.50 | 7.9 | OK | 1 | seg-query | 20 |
| Q09 | Day | 74.74 | 70.36 | 83.84 | 72.67 | 4.38 | 6.2 | OK | 1 | seg-query | 20 |
| Q10 | Day | 13.73 | 11.38 | 15.58 | 12.94 | 2.35 | 20.7 | OK | 1 | seg-query | 20 |
| Q11 | Day | 17.57 | 15.60 | 20.55 | 17.96 | 1.97 | 12.6 | OK | 1 | seg-query | 20 |
| Q12 | Day | 10.11 | 10.13 | 11.30 | 12.95 | 0.02 | 0.2 | OK | 1 | df-scan | 0 |
| Q13 | Week | 79.16 | 75.19 | 85.02 | 78.14 | 3.97 | 5.3 | OK | 1 | seg-query | 20 |
| Q14 | Week | 13.93 | 11.57 | 15.05 | 14.98 | 2.36 | 20.4 | OK | 1 | seg-query | 20 |
| Q15 | Week | 19.53 | 17.02 | 21.30 | 19.12 | 2.51 | 14.7 | OK | 1 | seg-query | 20 |
| Q16 | Week | 16.04 | 13.99 | 18.07 | 15.50 | 2.05 | 14.7 | OK | 1 | df-scan | 0 |
| Q17 | TS-Day | 21.84 | 22.07 | 26.52 | 25.12 | 0.23 | 1.1 | OK | 120 | seg-query | 20 |
| Q18 | TS-Day | 64.54 | 64.55 | 68.25 | 66.51 | 0.01 | 0.0 | OK | 24 | seg-query | 20 |
| Q19 | TS-Day | 14.46 | 13.02 | 16.67 | 17.00 | 1.44 | 11.1 | OK | 24 | seg-query | 20 |
| Q20 | TS-Day | 10.86 | 10.18 | 11.98 | 11.76 | 0.68 | 6.7 | OK | 24 | df-scan | 0 |
| Q21 | TS-Week | 24.60 | 25.68 | 30.61 | 30.11 | 1.08 | 4.4 | OK | 35 | seg-query | 20 |
| Q22 | TS-Week | 209.72 | 209.48 | 218.30 | 213.55 | 0.24 | 0.1 | OK | 7 | seg-query | 20 |
| Q23 | TS-Week | 13.27 | 12.47 | 15.28 | 16.70 | 0.80 | 6.4 | OK | 7 | seg-query | 20 |
| Q24 | TS-Week | 16.79 | 16.23 | 20.21 | 17.53 | 0.56 | 3.5 | OK | 7 | df-scan | 0 |
| Q25 | Breakdown | 22.55 | 21.02 | 26.90 | 25.38 | 1.53 | 7.3 | OK | 6 | seg-query | 20 |
| Q26 | Breakdown | 22.37 | 23.02 | 25.82 | 26.82 | 0.65 | 2.9 | OK | 3 | seg-query | 20 |
| Q27 | Breakdown | 21.45 | 21.23 | 27.52 | 25.75 | 0.22 | 1.0 | OK | 4 | seg-query | 20 |
| Q28 | Breakdown | 23.48 | 19.36 | 25.82 | 22.05 | 4.12 | 21.3 | OK | 8 | seg-query | 20 |
| Q29 | Summary | 20.55 | 17.41 | 22.73 | 22.51 | 3.14 | 18.0 | OK | 5 | seg-query | 20 |
| Q30 | UserList | 482.93 | 481.75 | 496.49 | 491.01 | 1.18 | 0.2 | OK | 25 | df-scan | 0 |
| Q31 | UserList | 483.64 | 484.28 | 494.86 | 493.08 | 0.64 | 0.1 | OK | 25 | df-scan | 0 |
| Q32 | UserList | 56.94 | 56.08 | 66.17 | 59.58 | 0.86 | 1.5 | OK | 1 | seg-query | 20 |
| Q33 | UserList | 542.25 | 536.60 | 553.37 | 547.82 | 5.65 | 1.1 | OK | 25 | df-scan | 0 |
| Q34 | UserList | 33.87 | 32.92 | 37.15 | 35.82 | 0.95 | 2.9 | OK | 1 | seg-query | 20 |
| Q35 | EventList | 9074.65 | 9092.48 | 9243.30 | 9219.45 | 17.83 | 0.2 | OK | 50 | df-scan | 0 |
| Q36 | EventList | 9161.84 | 9145.89 | 9285.43 | 9266.09 | 15.95 | 0.2 | OK | 50 | df-scan | 0 |
| Q37 | EventList | 22.16 | 21.87 | 25.91 | 26.52 | 0.29 | 1.3 | OK | 50 | df-scan | 0 |
| Q38 | Detail | 336.59 | 335.71 | 344.19 | 342.69 | 0.88 | 0.3 | OK | 1 | df-scan | 0 |
| Q39 | Nearby | 22.26 | 22.32 | 26.18 | 25.88 | 0.06 | 0.3 | OK | 25 | df-scan | 0 |
| Q40 | Nearby | 22.14 | 22.16 | 27.65 | 25.32 | 0.02 | 0.1 | EMPTY | 0 | df-scan | 0 |
| Q41 | UserEvt | 22.01 | 22.16 | 25.32 | 24.26 | 0.15 | 0.7 | OK | 50 | df-scan | 0 |
| Q42 | TenantAgg | 21.37 | 21.43 | 25.15 | 25.05 | 0.06 | 0.3 | OK | 8 | seg-query | 20 |
| Q43 | TenantAgg | 22.78 | 23.58 | 25.60 | 26.27 | 0.80 | 3.5 | OK | 3 | seg-query | 20 |
| Q44 | TenantAgg | 23.73 | 23.14 | 27.82 | 25.35 | 0.59 | 2.5 | OK | 4 | seg-query | 20 |
| Q45 | TenantAgg | 23.51 | 21.77 | 25.95 | 25.97 | 1.74 | 8.0 | OK | 6 | seg-query | 20 |
| Q46 | PageEvents | 67.42 | 65.58 | 73.62 | 68.86 | 1.84 | 2.8 | OK | 100 | df-scan | 0 |
| Q47 | PageDetail | 334.94 | 336.24 | 353.10 | 343.91 | 1.30 | 0.4 | OK | 1 | df-scan | 0 |
| Q48 | PageDetail | 333.23 | 334.24 | 345.36 | 338.81 | 1.01 | 0.3 | OK | 1 | df-scan | 0 |

## Plans (`EXPLAIN`, run 1)

The SQL contains timestamps computed from `--as-of "2026-11-30 00:00:00"`.

### Q01 (Global)

```sql
SELECT COUNT(*) AS total_users FROM profiles
```

```text
logical_plan:
Projection: count(Int64(1)) AS count(*) AS total_users
  SegmentQuery: table=profiles, group_by=[], aggregates=1, predicates=0
physical_plan:
ProjectionExec: expr=[count(Int64(1))@0 as total_users]
  LifetimeExec
    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
      SegmentQueryExec: segments=20, group_by=[], aggregates=1
```

### Q02 (Global)

```sql
SELECT COUNT(*) AS total_events FROM events
```

```text
logical_plan:
Projection: count(Int64(1)) AS count(*) AS total_events
  SegmentQuery: table=events, group_by=[], aggregates=1, predicates=0
physical_plan:
ProjectionExec: expr=[count(Int64(1))@0 as total_events]
  LifetimeExec
    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
      SegmentQueryExec: segments=20, group_by=[], aggregates=1
```

### Q03 (Global)

```sql
SELECT DISTINCTCOUNTHLL(session_id) AS active_sessions FROM events WHERE event_time > '2026-11-29 23:30:00.000'
```

```text
logical_plan:
Projection: distinctcounthll(events.session_id) AS active_sessions
  SegmentQuery: table=events, group_by=[], aggregates=1, predicates=0
physical_plan:
ProjectionExec: expr=[distinctcounthll(events.session_id)@0 as active_sessions]
  LifetimeExec
    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
      SegmentQueryExec: segments=20, group_by=[], aggregates=1
```

### Q04 (Tenant)

```sql
SELECT tenant_id, COUNT(*) as total_events FROM events GROUP BY tenant_id ORDER BY total_events DESC
```

```text
logical_plan:
Sort: total_events DESC NULLS FIRST
  Projection: events.tenant_id, count(Int64(1)) AS count(*) AS total_events
    SegmentQuery: table=events, group_by=[tenant_id], aggregates=1, predicates=0
physical_plan:
SortPreservingMergeExec: [total_events@1 DESC]
  ProjectionExec: expr=[tenant_id@0 as tenant_id, count(Int64(1))@1 as total_events]
    SortExec: expr=[count(Int64(1))@1 DESC], preserve_partitioning=[true]
      LifetimeExec
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          SegmentQueryExec: segments=20, group_by=[tenant_id], aggregates=1
```

### Q05 (Tenant)

```sql
SELECT tenant_id, COUNT(*) as unique_users FROM profiles GROUP BY tenant_id
```

```text
logical_plan:
Projection: profiles.tenant_id, count(Int64(1)) AS count(*) AS unique_users
  SegmentQuery: table=profiles, group_by=[tenant_id], aggregates=1, predicates=0
physical_plan:
ProjectionExec: expr=[tenant_id@0 as tenant_id, count(Int64(1))@1 as unique_users]
  LifetimeExec
    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
      SegmentQueryExec: segments=20, group_by=[tenant_id], aggregates=1
```

### Q06 (Tenant)

```sql
SELECT tenant_id, COUNT(*) as total_events FROM events WHERE tenant_id = 'acme-corp' GROUP BY tenant_id
```

```text
logical_plan:
Projection: events.tenant_id, count(Int64(1)) AS count(*) AS total_events
  SegmentQuery: table=events, group_by=[tenant_id], aggregates=1, predicates=1
physical_plan:
ProjectionExec: expr=[tenant_id@0 as tenant_id, count(Int64(1))@1 as total_events]
  LifetimeExec
    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
      SegmentQueryExec: segments=20, group_by=[tenant_id], aggregates=1
```

### Q07 (Tenant)

```sql
SELECT COUNT(*) as unique_users FROM profiles WHERE tenant_id = 'acme-corp'
```

```text
logical_plan:
Projection: count(Int64(1)) AS count(*) AS unique_users
  SegmentQuery: table=profiles, group_by=[], aggregates=1, predicates=1
physical_plan:
ProjectionExec: expr=[count(Int64(1))@0 as unique_users]
  LifetimeExec
    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
      SegmentQueryExec: segments=20, group_by=[], aggregates=1
```

### Q08 (Tenant)

```sql
SELECT DISTINCTCOUNTHLL(session_id) AS active_sessions FROM events WHERE tenant_id = 'acme-corp' AND event_time > '2026-11-29 23:30:00.000'
```

```text
logical_plan:
Projection: distinctcounthll(events.session_id) AS active_sessions
  SegmentQuery: table=events, group_by=[], aggregates=1, predicates=1
physical_plan:
ProjectionExec: expr=[distinctcounthll(events.session_id)@0 as active_sessions]
  LifetimeExec
    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
      SegmentQueryExec: segments=20, group_by=[], aggregates=1
```

### Q09 (Day)

```sql
SELECT COUNT(*) AS users FROM profiles WHERE last_seen > '2026-11-29 00:00:00.000'
```

```text
logical_plan:
Projection: count(Int64(1)) AS count(*) AS users
  SegmentQuery: table=profiles, group_by=[], aggregates=1, predicates=0
physical_plan:
ProjectionExec: expr=[count(Int64(1))@0 as users]
  LifetimeExec
    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
      SegmentQueryExec: segments=20, group_by=[], aggregates=1
```

### Q10 (Day)

```sql
SELECT COUNT(*) AS sessions FROM sessions WHERE start_time >= '2026-11-29 00:00:00.000'
```

```text
logical_plan:
Projection: count(Int64(1)) AS count(*) AS sessions
  SegmentQuery: table=sessions, group_by=[], aggregates=1, predicates=0
physical_plan:
ProjectionExec: expr=[count(Int64(1))@0 as sessions]
  LifetimeExec
    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
      SegmentQueryExec: segments=20, group_by=[], aggregates=1
```

### Q11 (Day)

```sql
SELECT COUNT(*) AS events FROM events WHERE event_time >= '2026-11-29 00:00:00.000'
```

```text
logical_plan:
Projection: count(Int64(1)) AS count(*) AS events
  SegmentQuery: table=events, group_by=[], aggregates=1, predicates=0
physical_plan:
ProjectionExec: expr=[count(Int64(1))@0 as events]
  LifetimeExec
    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
      SegmentQueryExec: segments=20, group_by=[], aggregates=1
```

### Q12 (Day)

```sql
SELECT AVG(duration_sec) AS avg_duration_sec FROM sessions WHERE start_time >= '2026-11-29 00:00:00.000' AND duration_sec > 0
```

```text
logical_plan:
Projection: avg(sessions.duration_sec) AS avg_duration_sec
  Aggregate: groupBy=[[]], aggr=[[avg(CAST(sessions.duration_sec AS Float64))]]
    Projection: sessions.duration_sec
      Filter: sessions.start_time >= TimestampMillisecond(1795910400000, None) AND sessions.duration_sec > Int64(0)
        TableScan: sessions projection=[start_time, duration_sec], partial_filters=[sessions.start_time >= TimestampMillisecond(1795910400000, None), sessions.duration_sec > Int64(0)]
physical_plan:
ProjectionExec: expr=[avg(sessions.duration_sec)@0 as avg_duration_sec]
  AggregateExec: mode=Final, gby=[], aggr=[avg(sessions.duration_sec)]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[avg(sessions.duration_sec)]
        FilterExec: start_time@0 >= 1795910400000 AND duration_sec@1 > 0, projection=[duration_sec@1]
          LifetimeExec
            RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=2
              UnionExec
                EmptyExec
                DataSourceExec: partitions=1, partition_sizes=[8]
```

### Q13 (Week)

```sql
SELECT COUNT(*) AS users FROM profiles WHERE last_seen > '2026-11-23 00:00:00.000'
```

```text
logical_plan:
Projection: count(Int64(1)) AS count(*) AS users
  SegmentQuery: table=profiles, group_by=[], aggregates=1, predicates=0
physical_plan:
ProjectionExec: expr=[count(Int64(1))@0 as users]
  LifetimeExec
    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
      SegmentQueryExec: segments=20, group_by=[], aggregates=1
```

### Q14 (Week)

```sql
SELECT COUNT(*) AS sessions FROM sessions WHERE start_time >= '2026-11-23 00:00:00.000'
```

```text
logical_plan:
Projection: count(Int64(1)) AS count(*) AS sessions
  SegmentQuery: table=sessions, group_by=[], aggregates=1, predicates=0
physical_plan:
ProjectionExec: expr=[count(Int64(1))@0 as sessions]
  LifetimeExec
    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
      SegmentQueryExec: segments=20, group_by=[], aggregates=1
```

### Q15 (Week)

```sql
SELECT COUNT(*) AS events FROM events WHERE event_time >= '2026-11-23 00:00:00.000'
```

```text
logical_plan:
Projection: count(Int64(1)) AS count(*) AS events
  SegmentQuery: table=events, group_by=[], aggregates=1, predicates=0
physical_plan:
ProjectionExec: expr=[count(Int64(1))@0 as events]
  LifetimeExec
    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
      SegmentQueryExec: segments=20, group_by=[], aggregates=1
```

### Q16 (Week)

```sql
SELECT AVG(duration_sec) AS avg_duration_sec FROM sessions WHERE start_time >= '2026-11-23 00:00:00.000' AND duration_sec > 0
```

```text
logical_plan:
Projection: avg(sessions.duration_sec) AS avg_duration_sec
  Aggregate: groupBy=[[]], aggr=[[avg(CAST(sessions.duration_sec AS Float64))]]
    Projection: sessions.duration_sec
      Filter: sessions.start_time >= TimestampMillisecond(1795392000000, None) AND sessions.duration_sec > Int64(0)
        TableScan: sessions projection=[start_time, duration_sec], partial_filters=[sessions.start_time >= TimestampMillisecond(1795392000000, None), sessions.duration_sec > Int64(0)]
physical_plan:
ProjectionExec: expr=[avg(sessions.duration_sec)@0 as avg_duration_sec]
  AggregateExec: mode=Final, gby=[], aggr=[avg(sessions.duration_sec)]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[avg(sessions.duration_sec)]
        FilterExec: start_time@0 >= 1795392000000 AND duration_sec@1 > 0, projection=[duration_sec@1]
          LifetimeExec
            UnionExec
              LifetimeExec
                LeaseExec: files=19
                  DataSourceExec: file_groups={10 groups: [[wh/flaredb/sessions/data/sessions__p0__o600399-00000.parquet:0..284515], [wh/flaredb/sessions/data/sessions__p0__o600399-00000.parquet:284515..569030], [wh/flaredb/sessions/data/sessions__p0__o600399-00000.parquet:569030..853545], [wh/flaredb/sessions/data/sessions__p0__o600399-00000.parquet:853545..1138060], [wh/flaredb/sessions/data/sessions__p0__o600399-00000.parquet:1138060..1422575], ...]}, projection=[start_time, duration_sec], file_type=parquet, predicate=start_time@3 >= 1795392000000 AND duration_sec@5 > 0, pruning_predicate=start_time_null_count@1 != row_count@2 AND start_time_max@0 >= 1795392000000 AND duration_sec_null_count@4 != row_count@2 AND duration_sec_max@3 > 0, required_guarantees=[]
              DataSourceExec: partitions=1, partition_sizes=[8]
```

### Q17 (TS-Day)

```sql
SELECT event_hour AS time_bucket, event_type, COUNT(*) AS value FROM events WHERE event_time >= '2026-11-29 00:00:00.000' GROUP BY time_bucket, event_type ORDER BY time_bucket ASC, event_type ASC LIMIT 480
```

```text
logical_plan:
Sort: time_bucket ASC NULLS LAST, events.event_type ASC NULLS LAST, fetch=480
  Projection: events.event_hour AS time_bucket, events.event_type, count(Int64(1)) AS count(*) AS value
    SegmentQuery: table=events, group_by=[event_hour, event_type], aggregates=1, predicates=0
physical_plan:
SortPreservingMergeExec: [time_bucket@0 ASC NULLS LAST, event_type@1 ASC NULLS LAST], fetch=480
  ProjectionExec: expr=[event_hour@0 as time_bucket, event_type@1 as event_type, count(Int64(1))@2 as value]
    SortExec: TopK(fetch=480), expr=[event_hour@0 ASC NULLS LAST, event_type@1 ASC NULLS LAST], preserve_partitioning=[true]
      LifetimeExec
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          SegmentQueryExec: segments=20, group_by=[event_hour, event_type], aggregates=1
```

### Q18 (TS-Day)

```sql
SELECT event_hour AS time_bucket, DISTINCTCOUNTHLL(canonical_id) AS value FROM events WHERE event_time >= '2026-11-29 00:00:00.000' GROUP BY time_bucket ORDER BY time_bucket ASC LIMIT 24
```

```text
logical_plan:
Sort: time_bucket ASC NULLS LAST, fetch=24
  Projection: events.event_hour AS time_bucket, distinctcounthll(events.canonical_id) AS value
    SegmentQuery: table=events, group_by=[event_hour], aggregates=1, predicates=0
physical_plan:
SortPreservingMergeExec: [time_bucket@0 ASC NULLS LAST], fetch=24
  ProjectionExec: expr=[event_hour@0 as time_bucket, distinctcounthll(events.canonical_id)@1 as value]
    SortExec: TopK(fetch=24), expr=[event_hour@0 ASC NULLS LAST], preserve_partitioning=[true]
      LifetimeExec
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          SegmentQueryExec: segments=20, group_by=[event_hour], aggregates=1
```

### Q19 (TS-Day)

```sql
SELECT session_hour AS time_bucket, COUNT(*) AS value FROM sessions WHERE start_time >= '2026-11-29 00:00:00.000' GROUP BY time_bucket ORDER BY time_bucket ASC LIMIT 24
```

```text
logical_plan:
Sort: time_bucket ASC NULLS LAST, fetch=24
  Projection: sessions.session_hour AS time_bucket, count(Int64(1)) AS count(*) AS value
    SegmentQuery: table=sessions, group_by=[session_hour], aggregates=1, predicates=0
physical_plan:
SortPreservingMergeExec: [time_bucket@0 ASC NULLS LAST], fetch=24
  ProjectionExec: expr=[session_hour@0 as time_bucket, count(Int64(1))@1 as value]
    SortExec: TopK(fetch=24), expr=[session_hour@0 ASC NULLS LAST], preserve_partitioning=[true]
      LifetimeExec
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          SegmentQueryExec: segments=20, group_by=[session_hour], aggregates=1
```

### Q20 (TS-Day)

```sql
SELECT session_hour AS time_bucket, AVG(duration_sec) AS value FROM sessions WHERE start_time >= '2026-11-29 00:00:00.000' AND duration_sec > 0 GROUP BY time_bucket ORDER BY time_bucket ASC LIMIT 24
```

```text
logical_plan:
Sort: time_bucket ASC NULLS LAST, fetch=24
  Projection: sessions.session_hour AS time_bucket, avg(sessions.duration_sec) AS value
    Aggregate: groupBy=[[sessions.session_hour]], aggr=[[avg(CAST(sessions.duration_sec AS Float64))]]
      Projection: sessions.duration_sec, sessions.session_hour
        Filter: sessions.start_time >= TimestampMillisecond(1795910400000, None) AND sessions.duration_sec > Int64(0)
          TableScan: sessions projection=[start_time, duration_sec, session_hour], partial_filters=[sessions.start_time >= TimestampMillisecond(1795910400000, None), sessions.duration_sec > Int64(0)]
physical_plan:
SortPreservingMergeExec: [time_bucket@0 ASC NULLS LAST], fetch=24
  ProjectionExec: expr=[session_hour@0 as time_bucket, avg(sessions.duration_sec)@1 as value]
    SortExec: TopK(fetch=24), expr=[session_hour@0 ASC NULLS LAST], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[session_hour@0 as session_hour], aggr=[avg(sessions.duration_sec)]
        RepartitionExec: partitioning=Hash([session_hour@0], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[session_hour@1 as session_hour], aggr=[avg(sessions.duration_sec)]
            FilterExec: start_time@0 >= 1795910400000 AND duration_sec@1 > 0, projection=[duration_sec@1, session_hour@2]
              LifetimeExec
                RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=2
                  UnionExec
                    EmptyExec
                    DataSourceExec: partitions=1, partition_sizes=[8]
```

### Q21 (TS-Week)

```sql
SELECT event_date AS time_bucket, event_type, COUNT(*) AS value FROM events WHERE event_time >= '2026-11-23 00:00:00.000' GROUP BY time_bucket, event_type ORDER BY time_bucket ASC, event_type ASC LIMIT 140
```

```text
logical_plan:
Sort: time_bucket ASC NULLS LAST, events.event_type ASC NULLS LAST, fetch=140
  Projection: events.event_date AS time_bucket, events.event_type, count(Int64(1)) AS count(*) AS value
    SegmentQuery: table=events, group_by=[event_date, event_type], aggregates=1, predicates=0
physical_plan:
SortPreservingMergeExec: [time_bucket@0 ASC NULLS LAST, event_type@1 ASC NULLS LAST], fetch=140
  ProjectionExec: expr=[event_date@0 as time_bucket, event_type@1 as event_type, count(Int64(1))@2 as value]
    SortExec: TopK(fetch=140), expr=[event_date@0 ASC NULLS LAST, event_type@1 ASC NULLS LAST], preserve_partitioning=[true]
      LifetimeExec
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          SegmentQueryExec: segments=20, group_by=[event_date, event_type], aggregates=1
```

### Q22 (TS-Week)

```sql
SELECT event_date AS time_bucket, DISTINCTCOUNTHLL(canonical_id) AS value FROM events WHERE event_time >= '2026-11-23 00:00:00.000' GROUP BY time_bucket ORDER BY time_bucket ASC LIMIT 7
```

```text
logical_plan:
Sort: time_bucket ASC NULLS LAST, fetch=7
  Projection: events.event_date AS time_bucket, distinctcounthll(events.canonical_id) AS value
    SegmentQuery: table=events, group_by=[event_date], aggregates=1, predicates=0
physical_plan:
SortPreservingMergeExec: [time_bucket@0 ASC NULLS LAST], fetch=7
  ProjectionExec: expr=[event_date@0 as time_bucket, distinctcounthll(events.canonical_id)@1 as value]
    SortExec: TopK(fetch=7), expr=[event_date@0 ASC NULLS LAST], preserve_partitioning=[true]
      LifetimeExec
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          SegmentQueryExec: segments=20, group_by=[event_date], aggregates=1
```

### Q23 (TS-Week)

```sql
SELECT session_date AS time_bucket, COUNT(*) AS value FROM sessions WHERE start_time >= '2026-11-23 00:00:00.000' GROUP BY time_bucket ORDER BY time_bucket ASC LIMIT 7
```

```text
logical_plan:
Sort: time_bucket ASC NULLS LAST, fetch=7
  Projection: sessions.session_date AS time_bucket, count(Int64(1)) AS count(*) AS value
    SegmentQuery: table=sessions, group_by=[session_date], aggregates=1, predicates=0
physical_plan:
SortPreservingMergeExec: [time_bucket@0 ASC NULLS LAST], fetch=7
  ProjectionExec: expr=[session_date@0 as time_bucket, count(Int64(1))@1 as value]
    SortExec: TopK(fetch=7), expr=[session_date@0 ASC NULLS LAST], preserve_partitioning=[true]
      LifetimeExec
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          SegmentQueryExec: segments=20, group_by=[session_date], aggregates=1
```

### Q24 (TS-Week)

```sql
SELECT session_date AS time_bucket, AVG(duration_sec) AS value FROM sessions WHERE start_time >= '2026-11-23 00:00:00.000' AND duration_sec > 0 GROUP BY time_bucket ORDER BY time_bucket ASC LIMIT 7
```

```text
logical_plan:
Sort: time_bucket ASC NULLS LAST, fetch=7
  Projection: sessions.session_date AS time_bucket, avg(sessions.duration_sec) AS value
    Aggregate: groupBy=[[sessions.session_date]], aggr=[[avg(CAST(sessions.duration_sec AS Float64))]]
      Projection: sessions.duration_sec, sessions.session_date
        Filter: sessions.start_time >= TimestampMillisecond(1795392000000, None) AND sessions.duration_sec > Int64(0)
          TableScan: sessions projection=[start_time, duration_sec, session_date], partial_filters=[sessions.start_time >= TimestampMillisecond(1795392000000, None), sessions.duration_sec > Int64(0)]
physical_plan:
SortPreservingMergeExec: [time_bucket@0 ASC NULLS LAST], fetch=7
  ProjectionExec: expr=[session_date@0 as time_bucket, avg(sessions.duration_sec)@1 as value]
    SortExec: TopK(fetch=7), expr=[session_date@0 ASC NULLS LAST], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[session_date@0 as session_date], aggr=[avg(sessions.duration_sec)]
        RepartitionExec: partitioning=Hash([session_date@0], 10), input_partitions=11
          AggregateExec: mode=Partial, gby=[session_date@1 as session_date], aggr=[avg(sessions.duration_sec)]
            FilterExec: start_time@0 >= 1795392000000 AND duration_sec@1 > 0, projection=[duration_sec@1, session_date@2]
              LifetimeExec
                UnionExec
                  LifetimeExec
                    LeaseExec: files=19
                      DataSourceExec: file_groups={10 groups: [[wh/flaredb/sessions/data/sessions__p0__o600399-00000.parquet:0..284515], [wh/flaredb/sessions/data/sessions__p0__o600399-00000.parquet:284515..569030], [wh/flaredb/sessions/data/sessions__p0__o600399-00000.parquet:569030..853545], [wh/flaredb/sessions/data/sessions__p0__o600399-00000.parquet:853545..1138060], [wh/flaredb/sessions/data/sessions__p0__o600399-00000.parquet:1138060..1422575], ...]}, projection=[start_time, duration_sec, session_date], file_type=parquet, predicate=start_time@3 >= 1795392000000 AND duration_sec@5 > 0, pruning_predicate=start_time_null_count@1 != row_count@2 AND start_time_max@0 >= 1795392000000 AND duration_sec_null_count@4 != row_count@2 AND duration_sec_max@3 > 0, required_guarantees=[]
                  DataSourceExec: partitions=1, partition_sizes=[8]
```

### Q25 (Breakdown)

```sql
SELECT page_url AS label, COUNT(*) AS value FROM events WHERE event_time >= '2026-11-23 00:00:00.000' AND page_url != '' GROUP BY label ORDER BY value DESC LIMIT 10
```

```text
logical_plan:
Sort: value DESC NULLS FIRST, fetch=10
  Projection: events.page_url AS label, count(Int64(1)) AS count(*) AS value
    SegmentQuery: table=events, group_by=[page_url], aggregates=1, predicates=0
physical_plan:
SortPreservingMergeExec: [value@1 DESC], fetch=10
  ProjectionExec: expr=[page_url@0 as label, count(Int64(1))@1 as value]
    SortExec: TopK(fetch=10), expr=[count(Int64(1))@1 DESC], preserve_partitioning=[true]
      LifetimeExec
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          SegmentQueryExec: segments=20, group_by=[page_url], aggregates=1
```

### Q26 (Breakdown)

```sql
SELECT device_type AS label, COUNT(*) AS value FROM events WHERE event_time >= '2026-11-23 00:00:00.000' AND device_type != '' GROUP BY label ORDER BY value DESC
```

```text
logical_plan:
Sort: value DESC NULLS FIRST
  Projection: events.device_type AS label, count(Int64(1)) AS count(*) AS value
    SegmentQuery: table=events, group_by=[device_type], aggregates=1, predicates=0
physical_plan:
SortPreservingMergeExec: [value@1 DESC]
  ProjectionExec: expr=[device_type@0 as label, count(Int64(1))@1 as value]
    SortExec: expr=[count(Int64(1))@1 DESC], preserve_partitioning=[true]
      LifetimeExec
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          SegmentQueryExec: segments=20, group_by=[device_type], aggregates=1
```

### Q27 (Breakdown)

```sql
SELECT browser AS label, COUNT(*) AS value FROM events WHERE event_time >= '2026-11-23 00:00:00.000' AND browser != '' GROUP BY label ORDER BY value DESC LIMIT 10
```

```text
logical_plan:
Sort: value DESC NULLS FIRST, fetch=10
  Projection: events.browser AS label, count(Int64(1)) AS count(*) AS value
    SegmentQuery: table=events, group_by=[browser], aggregates=1, predicates=0
physical_plan:
SortPreservingMergeExec: [value@1 DESC], fetch=10
  ProjectionExec: expr=[browser@0 as label, count(Int64(1))@1 as value]
    SortExec: TopK(fetch=10), expr=[count(Int64(1))@1 DESC], preserve_partitioning=[true]
      LifetimeExec
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          SegmentQueryExec: segments=20, group_by=[browser], aggregates=1
```

### Q28 (Breakdown)

```sql
SELECT country AS label, COUNT(*) AS value FROM events WHERE event_time >= '2026-11-23 00:00:00.000' AND country != '' GROUP BY label ORDER BY value DESC LIMIT 10
```

```text
logical_plan:
Sort: value DESC NULLS FIRST, fetch=10
  Projection: events.country AS label, count(Int64(1)) AS count(*) AS value
    SegmentQuery: table=events, group_by=[country], aggregates=1, predicates=0
physical_plan:
SortPreservingMergeExec: [value@1 DESC], fetch=10
  ProjectionExec: expr=[country@0 as label, count(Int64(1))@1 as value]
    SortExec: TopK(fetch=10), expr=[count(Int64(1))@1 DESC], preserve_partitioning=[true]
      LifetimeExec
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          SegmentQueryExec: segments=20, group_by=[country], aggregates=1
```

### Q29 (Summary)

```sql
SELECT event_type, COUNT(*) as total_events FROM events WHERE tenant_id = 'acme-corp' GROUP BY event_type ORDER BY total_events DESC
```

```text
logical_plan:
Sort: total_events DESC NULLS FIRST
  Projection: events.event_type, count(Int64(1)) AS count(*) AS total_events
    SegmentQuery: table=events, group_by=[event_type], aggregates=1, predicates=1
physical_plan:
SortPreservingMergeExec: [total_events@1 DESC]
  ProjectionExec: expr=[event_type@0 as event_type, count(Int64(1))@1 as total_events]
    SortExec: expr=[count(Int64(1))@1 DESC], preserve_partitioning=[true]
      LifetimeExec
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          SegmentQueryExec: segments=20, group_by=[event_type], aggregates=1
```

### Q30 (UserList)

```sql
SELECT tenant_id, canonical_id, first_seen, last_seen, total_events, total_sessions, page_views, clicks, logins, feature_uses, last_country, last_device, last_browser, events_1d, events_7d, events_30d, events_90d, sessions_1d, sessions_7d, sessions_30d, sessions_90d, avg_session_duration_sec FROM profiles WHERE tenant_id = 'acme-corp' ORDER BY last_seen DESC LIMIT 25
```

```text
logical_plan:
Sort: profiles.last_seen DESC NULLS FIRST, fetch=25
  Projection: profiles.tenant_id, profiles.canonical_id, profiles.first_seen, profiles.last_seen, profiles.total_events, profiles.total_sessions, profiles.page_views, profiles.clicks, profiles.logins, profiles.feature_uses, profiles.last_country, profiles.last_device, profiles.last_browser, profiles.events_1d, profiles.events_7d, profiles.events_30d, profiles.events_90d, profiles.sessions_1d, profiles.sessions_7d, profiles.sessions_30d, profiles.sessions_90d, profiles.avg_session_duration_sec
    Filter: profiles.tenant_id = Utf8("acme-corp")
      TableScan: profiles projection=[canonical_id, tenant_id, first_seen, last_seen, total_events, total_sessions, events_1d, events_7d, events_30d, events_90d, sessions_1d, sessions_7d, sessions_30d, sessions_90d, avg_session_duration_sec, page_views, clicks, logins, feature_uses, last_country, last_device, last_browser], partial_filters=[profiles.tenant_id = Utf8("acme-corp")]
physical_plan:
SortPreservingMergeExec: [last_seen@3 DESC], fetch=25
  ProjectionExec: expr=[tenant_id@1 as tenant_id, canonical_id@0 as canonical_id, first_seen@2 as first_seen, last_seen@3 as last_seen, total_events@4 as total_events, total_sessions@5 as total_sessions, page_views@15 as page_views, clicks@16 as clicks, logins@17 as logins, feature_uses@18 as feature_uses, last_country@19 as last_country, last_device@20 as last_device, last_browser@21 as last_browser, events_1d@6 as events_1d, events_7d@7 as events_7d, events_30d@8 as events_30d, events_90d@9 as events_90d, sessions_1d@10 as sessions_1d, sessions_7d@11 as sessions_7d, sessions_30d@12 as sessions_30d, sessions_90d@13 as sessions_90d, avg_session_duration_sec@14 as avg_session_duration_sec]
    SortExec: TopK(fetch=25), expr=[last_seen@3 DESC], preserve_partitioning=[true]
      FilterExec: tenant_id@1 = acme-corp
        LifetimeExec
          UnionExec
            LifetimeExec
              LeaseExec: files=19
                DataSourceExec: file_groups={10 groups: [[wh/flaredb/profiles/data/profiles__p0__o1395899-00000.parquet:0..5204897, wh/flaredb/profiles/data/profiles__p0__o2030399-00000.parquet:0..3714477], [wh/flaredb/profiles/data/profiles__p0__o2030399-00000.parquet:3714477..5011870, wh/flaredb/profiles/data/profiles__p0__o888299-00000.parquet:0..4711265, wh/flaredb/profiles/data/profiles__p0__o1649699-00000.parquet:0..2910716], [wh/flaredb/profiles/data/profiles__p0__o1649699-00000.parquet:2910716..5156741, wh/flaredb/profiles/data/profiles__p0__o761399-00000.parquet:0..4239926, wh/flaredb/profiles/data/profiles__p0__o1015199-00000.parquet:0..2433423], [wh/flaredb/profiles/data/profiles__p0__o1015199-00000.parquet:2433423..4928628, wh/flaredb/profiles/data/profiles__p0__o507599-00000.parquet:0..3899492, wh/flaredb/profiles/data/profiles__p0__o126899-00000.parquet:0..2524677], [wh/flaredb/profiles/data/profiles__p0__o126899-00000.parquet:2524677..3667974, wh/flaredb/profiles/data/profiles__p0__o634499-00000.parquet:0..4049153, wh/flaredb/profiles/data/profiles__p0__o1142099-00000.parquet:0..3726924], ...]}, projection=[canonical_id, tenant_id, first_seen, last_seen, total_events, total_sessions, events_1d, events_7d, events_30d, events_90d, sessions_1d, sessions_7d, sessions_30d, sessions_90d, avg_session_duration_sec, page_views, clicks, logins, feature_uses, last_country, last_device, last_browser], file_type=parquet, predicate=tenant_id@1 = acme-corp, pruning_predicate=tenant_id_null_count@2 != row_count@3 AND tenant_id_min@0 <= acme-corp AND acme-corp <= tenant_id_max@1, required_guarantees=[tenant_id in (acme-corp)]
            DataSourceExec: partitions=10, partition_sizes=[3, 3, 3, 3, 3, 3, 4, 3, 3, 3]
```

### Q31 (UserList)

```sql
SELECT tenant_id, canonical_id, first_seen, last_seen, total_events, total_sessions, page_views, clicks, logins, feature_uses, last_country, last_device, last_browser, events_1d, events_7d, events_30d, events_90d, sessions_1d, sessions_7d, sessions_30d, sessions_90d, avg_session_duration_sec FROM profiles WHERE tenant_id = 'acme-corp' ORDER BY last_seen DESC LIMIT 25 OFFSET 100
```

```text
logical_plan:
Limit: skip=100, fetch=25
  Sort: profiles.last_seen DESC NULLS FIRST, fetch=125
    Projection: profiles.tenant_id, profiles.canonical_id, profiles.first_seen, profiles.last_seen, profiles.total_events, profiles.total_sessions, profiles.page_views, profiles.clicks, profiles.logins, profiles.feature_uses, profiles.last_country, profiles.last_device, profiles.last_browser, profiles.events_1d, profiles.events_7d, profiles.events_30d, profiles.events_90d, profiles.sessions_1d, profiles.sessions_7d, profiles.sessions_30d, profiles.sessions_90d, profiles.avg_session_duration_sec
      Filter: profiles.tenant_id = Utf8("acme-corp")
        TableScan: profiles projection=[canonical_id, tenant_id, first_seen, last_seen, total_events, total_sessions, events_1d, events_7d, events_30d, events_90d, sessions_1d, sessions_7d, sessions_30d, sessions_90d, avg_session_duration_sec, page_views, clicks, logins, feature_uses, last_country, last_device, last_browser], partial_filters=[profiles.tenant_id = Utf8("acme-corp")]
physical_plan:
GlobalLimitExec: skip=100, fetch=25
  SortPreservingMergeExec: [last_seen@3 DESC], fetch=125
    ProjectionExec: expr=[tenant_id@1 as tenant_id, canonical_id@0 as canonical_id, first_seen@2 as first_seen, last_seen@3 as last_seen, total_events@4 as total_events, total_sessions@5 as total_sessions, page_views@15 as page_views, clicks@16 as clicks, logins@17 as logins, feature_uses@18 as feature_uses, last_country@19 as last_country, last_device@20 as last_device, last_browser@21 as last_browser, events_1d@6 as events_1d, events_7d@7 as events_7d, events_30d@8 as events_30d, events_90d@9 as events_90d, sessions_1d@10 as sessions_1d, sessions_7d@11 as sessions_7d, sessions_30d@12 as sessions_30d, sessions_90d@13 as sessions_90d, avg_session_duration_sec@14 as avg_session_duration_sec]
      SortExec: TopK(fetch=125), expr=[last_seen@3 DESC], preserve_partitioning=[true]
        FilterExec: tenant_id@1 = acme-corp
          LifetimeExec
            UnionExec
              LifetimeExec
                LeaseExec: files=19
                  DataSourceExec: file_groups={10 groups: [[wh/flaredb/profiles/data/profiles__p0__o126899-00000.parquet:0..3667974, wh/flaredb/profiles/data/profiles__p0__o507599-00000.parquet:0..3899492, wh/flaredb/profiles/data/profiles__p0__o1776599-00000.parquet:0..1351908], [wh/flaredb/profiles/data/profiles__p0__o1776599-00000.parquet:1351908..5194001, wh/flaredb/profiles/data/profiles__p0__o253799-00000.parquet:0..3359943, wh/flaredb/profiles/data/profiles__p0__o1395899-00000.parquet:0..1717338], [wh/flaredb/profiles/data/profiles__p0__o1395899-00000.parquet:1717338..5204897, wh/flaredb/profiles/data/profiles__p0__o1522799-00000.parquet:0..4955463, wh/flaredb/profiles/data/profiles__p0__o1268999-00000.parquet:0..476352], [wh/flaredb/profiles/data/profiles__p0__o1268999-00000.parquet:476352..4988458, wh/flaredb/profiles/data/profiles__p0__o380699-00000.parquet:0..4054991, wh/flaredb/profiles/data/profiles__p0__o634499-00000.parquet:0..352277], [wh/flaredb/profiles/data/profiles__p0__o634499-00000.parquet:352277..4049153, wh/flaredb/profiles/data/profiles__p0__o761399-00000.parquet:0..4239926, wh/flaredb/profiles/data/profiles__p0__o1015199-00000.parquet:0..982572], ...]}, projection=[canonical_id, tenant_id, first_seen, last_seen, total_events, total_sessions, events_1d, events_7d, events_30d, events_90d, sessions_1d, sessions_7d, sessions_30d, sessions_90d, avg_session_duration_sec, page_views, clicks, logins, feature_uses, last_country, last_device, last_browser], file_type=parquet, predicate=tenant_id@1 = acme-corp, pruning_predicate=tenant_id_null_count@2 != row_count@3 AND tenant_id_min@0 <= acme-corp AND acme-corp <= tenant_id_max@1, required_guarantees=[tenant_id in (acme-corp)]
              DataSourceExec: partitions=10, partition_sizes=[3, 3, 3, 3, 3, 3, 4, 3, 3, 3]
```

### Q32 (UserList)

```sql
SELECT COUNT(*) AS total FROM profiles WHERE tenant_id = 'acme-corp'
```

```text
logical_plan:
Projection: count(Int64(1)) AS count(*) AS total
  SegmentQuery: table=profiles, group_by=[], aggregates=1, predicates=1
physical_plan:
ProjectionExec: expr=[count(Int64(1))@0 as total]
  LifetimeExec
    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
      SegmentQueryExec: segments=20, group_by=[], aggregates=1
```

### Q33 (UserList)

```sql
SELECT tenant_id, canonical_id, first_seen, last_seen, total_events, total_sessions, page_views, clicks, logins, feature_uses, last_country, last_device, last_browser, events_1d, events_7d, events_30d, events_90d, sessions_1d, sessions_7d, sessions_30d, sessions_90d, avg_session_duration_sec FROM profiles ORDER BY first_seen DESC LIMIT 25
```

```text
logical_plan:
Sort: profiles.first_seen DESC NULLS FIRST, fetch=25
  Projection: profiles.tenant_id, profiles.canonical_id, profiles.first_seen, profiles.last_seen, profiles.total_events, profiles.total_sessions, profiles.page_views, profiles.clicks, profiles.logins, profiles.feature_uses, profiles.last_country, profiles.last_device, profiles.last_browser, profiles.events_1d, profiles.events_7d, profiles.events_30d, profiles.events_90d, profiles.sessions_1d, profiles.sessions_7d, profiles.sessions_30d, profiles.sessions_90d, profiles.avg_session_duration_sec
    TableScan: profiles projection=[canonical_id, tenant_id, first_seen, last_seen, total_events, total_sessions, events_1d, events_7d, events_30d, events_90d, sessions_1d, sessions_7d, sessions_30d, sessions_90d, avg_session_duration_sec, page_views, clicks, logins, feature_uses, last_country, last_device, last_browser]
physical_plan:
SortPreservingMergeExec: [first_seen@2 DESC], fetch=25
  ProjectionExec: expr=[tenant_id@1 as tenant_id, canonical_id@0 as canonical_id, first_seen@2 as first_seen, last_seen@3 as last_seen, total_events@4 as total_events, total_sessions@5 as total_sessions, page_views@15 as page_views, clicks@16 as clicks, logins@17 as logins, feature_uses@18 as feature_uses, last_country@19 as last_country, last_device@20 as last_device, last_browser@21 as last_browser, events_1d@6 as events_1d, events_7d@7 as events_7d, events_30d@8 as events_30d, events_90d@9 as events_90d, sessions_1d@10 as sessions_1d, sessions_7d@11 as sessions_7d, sessions_30d@12 as sessions_30d, sessions_90d@13 as sessions_90d, avg_session_duration_sec@14 as avg_session_duration_sec]
    SortExec: TopK(fetch=25), expr=[first_seen@2 DESC], preserve_partitioning=[true]
      LifetimeExec
        UnionExec
          LifetimeExec
            LeaseExec: files=19
              DataSourceExec: file_groups={10 groups: [[wh/flaredb/profiles/data/profiles__p0__o126899-00000.parquet:0..3667974, wh/flaredb/profiles/data/profiles__p0__o253799-00000.parquet:0..3359943, wh/flaredb/profiles/data/profiles__p0__o634499-00000.parquet:0..1891457], [wh/flaredb/profiles/data/profiles__p0__o634499-00000.parquet:1891457..4049153, wh/flaredb/profiles/data/profiles__p0__o761399-00000.parquet:0..4239926, wh/flaredb/profiles/data/profiles__p0__o380699-00000.parquet:0..2521752], [wh/flaredb/profiles/data/profiles__p0__o380699-00000.parquet:2521752..4054991, wh/flaredb/profiles/data/profiles__p0__o1142099-00000.parquet:0..4949806, wh/flaredb/profiles/data/profiles__p0__o888299-00000.parquet:0..2436329], [wh/flaredb/profiles/data/profiles__p0__o888299-00000.parquet:2436329..4711265, wh/flaredb/profiles/data/profiles__p0__o2157299-00000.parquet:0..5207140, wh/flaredb/profiles/data/profiles__p0__o2030399-00000.parquet:0..1437298], [wh/flaredb/profiles/data/profiles__p0__o2030399-00000.parquet:1437298..5011870, wh/flaredb/profiles/data/profiles__p0__o1395899-00000.parquet:0..5204897, wh/flaredb/profiles/data/profiles__p0__o1649699-00000.parquet:0..139905], ...]}, projection=[canonical_id, tenant_id, first_seen, last_seen, total_events, total_sessions, events_1d, events_7d, events_30d, events_90d, sessions_1d, sessions_7d, sessions_30d, sessions_90d, avg_session_duration_sec, page_views, clicks, logins, feature_uses, last_country, last_device, last_browser], file_type=parquet
          DataSourceExec: partitions=10, partition_sizes=[3, 3, 3, 3, 3, 3, 4, 3, 3, 3]
```

### Q34 (UserList)

```sql
SELECT COUNT(*) AS total FROM profiles
```

```text
logical_plan:
Projection: count(Int64(1)) AS count(*) AS total
  SegmentQuery: table=profiles, group_by=[], aggregates=1, predicates=0
physical_plan:
ProjectionExec: expr=[count(Int64(1))@0 as total]
  LifetimeExec
    RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
      SegmentQueryExec: segments=20, group_by=[], aggregates=1
```

### Q35 (EventList)

```sql
SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' ORDER BY event_time DESC LIMIT 50
```

```text
logical_plan:
Sort: events.event_time DESC NULLS FIRST, fetch=50
  Filter: events.tenant_id = Utf8("acme-corp")
    TableScan: events projection=[event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country], partial_filters=[events.tenant_id = Utf8("acme-corp")]
physical_plan:
SortPreservingMergeExec: [event_time@3 DESC], fetch=50
  SortExec: TopK(fetch=50), expr=[event_time@3 DESC], preserve_partitioning=[true]
    FilterExec: tenant_id@2 = acme-corp
      LifetimeExec
        UnionExec
          LifetimeExec
            LeaseExec: files=19
              DataSourceExec: file_groups={10 groups: [[wh/flaredb/events/data/events__p0__o12824999-00000.parquet:0..81661803, wh/flaredb/events/data/events__p0__o14249999-00000.parquet:0..73465465], [wh/flaredb/events/data/events__p0__o14249999-00000.parquet:73465465..81730362, wh/flaredb/events/data/events__p0__o4274999-00000.parquet:0..81571982, wh/flaredb/events/data/events__p0__o15674999-00000.parquet:0..65290389], [wh/flaredb/events/data/events__p0__o15674999-00000.parquet:65290389..81682318, wh/flaredb/events/data/events__p0__o11399999-00000.parquet:0..81705856, wh/flaredb/events/data/events__p0__o1424999-00000.parquet:0..57029483], [wh/flaredb/events/data/events__p0__o1424999-00000.parquet:57029483..81377873, wh/flaredb/events/data/events__p0__o17099999-00000.parquet:0..81744960, wh/flaredb/events/data/events__p0__o2849999-00000.parquet:0..49033918], [wh/flaredb/events/data/events__p0__o2849999-00000.parquet:49033918..81674660, wh/flaredb/events/data/events__p0__o7124999-00000.parquet:0..81688614, wh/flaredb/events/data/events__p0__o21374999-00000.parquet:0..40797912], ...]}, projection=[event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country], file_type=parquet, predicate=tenant_id@2 = acme-corp, pruning_predicate=tenant_id_null_count@2 != row_count@3 AND tenant_id_min@0 <= acme-corp AND acme-corp <= tenant_id_max@1, required_guarantees=[tenant_id in (acme-corp)]
          DataSourceExec: partitions=10, partition_sizes=[35, 35, 35, 35, 35, 35, 35, 35, 34, 34]
```

### Q36 (EventList)

```sql
SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND event_type = 'page_view' ORDER BY event_time DESC LIMIT 50
```

```text
logical_plan:
Sort: events.event_time DESC NULLS FIRST, fetch=50
  Filter: events.tenant_id = Utf8("acme-corp") AND events.event_type = Utf8("page_view")
    TableScan: events projection=[event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country], partial_filters=[events.tenant_id = Utf8("acme-corp"), events.event_type = Utf8("page_view")]
physical_plan:
SortPreservingMergeExec: [event_time@3 DESC], fetch=50
  SortExec: TopK(fetch=50), expr=[event_time@3 DESC], preserve_partitioning=[true]
    FilterExec: tenant_id@2 = acme-corp AND event_type@1 = page_view
      LifetimeExec
        UnionExec
          LifetimeExec
            LeaseExec: files=19
              DataSourceExec: file_groups={10 groups: [[wh/flaredb/events/data/events__p0__o2849999-00000.parquet:0..81674660, wh/flaredb/events/data/events__p0__o17099999-00000.parquet:0..73452608], [wh/flaredb/events/data/events__p0__o17099999-00000.parquet:73452608..81744960, wh/flaredb/events/data/events__p0__o12824999-00000.parquet:0..81661803, wh/flaredb/events/data/events__p0__o19949999-00000.parquet:0..65173113], [wh/flaredb/events/data/events__p0__o19949999-00000.parquet:65173113..81713081, wh/flaredb/events/data/events__p0__o4274999-00000.parquet:0..81571982, wh/flaredb/events/data/events__p0__o1424999-00000.parquet:0..57015318], [wh/flaredb/events/data/events__p0__o1424999-00000.parquet:57015318..81377873, wh/flaredb/events/data/events__p0__o15674999-00000.parquet:0..81682318, wh/flaredb/events/data/events__p0__o18524999-00000.parquet:0..49082395], [wh/flaredb/events/data/events__p0__o18524999-00000.parquet:49082395..81680821, wh/flaredb/events/data/events__p0__o22799999-00000.parquet:0..81714254, wh/flaredb/events/data/events__p0__o5699999-00000.parquet:0..40814588], ...]}, projection=[event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country], file_type=parquet, predicate=tenant_id@2 = acme-corp AND event_type@1 = page_view, pruning_predicate=tenant_id_null_count@2 != row_count@3 AND tenant_id_min@0 <= acme-corp AND acme-corp <= tenant_id_max@1 AND event_type_null_count@6 != row_count@3 AND event_type_min@4 <= page_view AND page_view <= event_type_max@5, required_guarantees=[event_type in (page_view), tenant_id in (acme-corp)]
          DataSourceExec: partitions=10, partition_sizes=[35, 35, 35, 35, 35, 35, 35, 35, 34, 34]
```

### Q37 (EventList)

```sql
SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND canonical_id = '040b58d5-a8e9-43e2-a0cd-3788fc810eb0' ORDER BY event_time DESC LIMIT 50
```

```text
logical_plan:
Sort: events.event_time DESC NULLS FIRST, fetch=50
  Filter: events.tenant_id = Utf8("acme-corp") AND events.canonical_id = Utf8("040b58d5-a8e9-43e2-a0cd-3788fc810eb0")
    TableScan: events projection=[event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country], partial_filters=[events.tenant_id = Utf8("acme-corp"), events.canonical_id = Utf8("040b58d5-a8e9-43e2-a0cd-3788fc810eb0")]
physical_plan:
SortPreservingMergeExec: [event_time@3 DESC], fetch=50
  SortExec: TopK(fetch=50), expr=[event_time@3 DESC], preserve_partitioning=[true]
    FilterExec: tenant_id@2 = acme-corp AND canonical_id@4 = 040b58d5-a8e9-43e2-a0cd-3788fc810eb0
      LifetimeExec
        UnionExec
          EmptyExec
          DataSourceExec: partitions=10, partition_sizes=[35, 35, 35, 35, 35, 35, 35, 35, 34, 34]
```

### Q38 (Detail)

```sql
SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND event_id = '6fa76e51-04cb-4f0b-8132-25179026d07c' AND event_time = '2026-11-29 23:59:57.000' LIMIT 1
```

```text
logical_plan:
Limit: skip=0, fetch=1
  Filter: events.tenant_id = Utf8("acme-corp") AND events.event_id = Utf8("6fa76e51-04cb-4f0b-8132-25179026d07c") AND events.event_time = TimestampMillisecond(1795996797000, None)
    TableScan: events projection=[event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country], partial_filters=[events.tenant_id = Utf8("acme-corp"), events.event_id = Utf8("6fa76e51-04cb-4f0b-8132-25179026d07c"), events.event_time = TimestampMillisecond(1795996797000, None)]
physical_plan:
CoalescePartitionsExec: fetch=1
  FilterExec: tenant_id@2 = acme-corp AND event_id@0 = 6fa76e51-04cb-4f0b-8132-25179026d07c AND event_time@3 = 1795996797000, fetch=1
    LifetimeExec
      UnionExec
        EmptyExec
        DataSourceExec: partitions=10, partition_sizes=[35, 35, 35, 35, 35, 35, 35, 35, 34, 34]
```

### Q39 (Nearby)

```sql
SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND canonical_id = '040b58d5-a8e9-43e2-a0cd-3788fc810eb0' AND event_time <= '2026-11-29 23:59:57.000' ORDER BY event_time DESC LIMIT 25
```

```text
logical_plan:
Sort: events.event_time DESC NULLS FIRST, fetch=25
  Filter: events.tenant_id = Utf8("acme-corp") AND events.canonical_id = Utf8("040b58d5-a8e9-43e2-a0cd-3788fc810eb0") AND events.event_time <= TimestampMillisecond(1795996797000, None)
    TableScan: events projection=[event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country], partial_filters=[events.tenant_id = Utf8("acme-corp"), events.canonical_id = Utf8("040b58d5-a8e9-43e2-a0cd-3788fc810eb0"), events.event_time <= TimestampMillisecond(1795996797000, None)]
physical_plan:
SortPreservingMergeExec: [event_time@3 DESC], fetch=25
  SortExec: TopK(fetch=25), expr=[event_time@3 DESC], preserve_partitioning=[true]
    FilterExec: tenant_id@2 = acme-corp AND canonical_id@4 = 040b58d5-a8e9-43e2-a0cd-3788fc810eb0 AND event_time@3 <= 1795996797000
      LifetimeExec
        UnionExec
          EmptyExec
          DataSourceExec: partitions=10, partition_sizes=[35, 35, 35, 35, 35, 35, 35, 35, 34, 34]
```

### Q40 (Nearby)

```sql
SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND canonical_id = '040b58d5-a8e9-43e2-a0cd-3788fc810eb0' AND event_time > '2026-11-29 23:59:57.000' ORDER BY event_time ASC LIMIT 25
```

```text
logical_plan:
Sort: events.event_time ASC NULLS LAST, fetch=25
  Filter: events.tenant_id = Utf8("acme-corp") AND events.canonical_id = Utf8("040b58d5-a8e9-43e2-a0cd-3788fc810eb0") AND events.event_time > TimestampMillisecond(1795996797000, None)
    TableScan: events projection=[event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country], partial_filters=[events.tenant_id = Utf8("acme-corp"), events.canonical_id = Utf8("040b58d5-a8e9-43e2-a0cd-3788fc810eb0"), events.event_time > TimestampMillisecond(1795996797000, None)]
physical_plan:
SortPreservingMergeExec: [event_time@3 ASC NULLS LAST], fetch=25
  SortExec: TopK(fetch=25), expr=[event_time@3 ASC NULLS LAST], preserve_partitioning=[true]
    FilterExec: tenant_id@2 = acme-corp AND canonical_id@4 = 040b58d5-a8e9-43e2-a0cd-3788fc810eb0 AND event_time@3 > 1795996797000
      LifetimeExec
        UnionExec
          EmptyExec
          DataSourceExec: partitions=10, partition_sizes=[35, 35, 35, 35, 35, 35, 35, 35, 34, 34]
```

### Q41 (UserEvt)

```sql
SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND canonical_id = '040b58d5-a8e9-43e2-a0cd-3788fc810eb0' AND event_time >= '2026-11-23 00:00:00.000' ORDER BY event_time DESC LIMIT 50
```

```text
logical_plan:
Sort: events.event_time DESC NULLS FIRST, fetch=50
  Filter: events.tenant_id = Utf8("acme-corp") AND events.canonical_id = Utf8("040b58d5-a8e9-43e2-a0cd-3788fc810eb0") AND events.event_time >= TimestampMillisecond(1795392000000, None)
    TableScan: events projection=[event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country], partial_filters=[events.tenant_id = Utf8("acme-corp"), events.canonical_id = Utf8("040b58d5-a8e9-43e2-a0cd-3788fc810eb0"), events.event_time >= TimestampMillisecond(1795392000000, None)]
physical_plan:
SortPreservingMergeExec: [event_time@3 DESC], fetch=50
  SortExec: TopK(fetch=50), expr=[event_time@3 DESC], preserve_partitioning=[true]
    FilterExec: tenant_id@2 = acme-corp AND canonical_id@4 = 040b58d5-a8e9-43e2-a0cd-3788fc810eb0 AND event_time@3 >= 1795392000000
      LifetimeExec
        UnionExec
          EmptyExec
          DataSourceExec: partitions=10, partition_sizes=[35, 35, 35, 35, 35, 35, 35, 35, 34, 34]
```

### Q42 (TenantAgg)

```sql
SELECT country as key, COUNT(*) as count FROM events WHERE tenant_id = 'acme-corp' AND country != '' GROUP BY key ORDER BY count DESC LIMIT 100
```

```text
logical_plan:
Sort: count DESC NULLS FIRST, fetch=100
  Projection: events.country AS key, count(Int64(1)) AS count(*) AS count
    SegmentQuery: table=events, group_by=[country], aggregates=1, predicates=1
physical_plan:
SortPreservingMergeExec: [count@1 DESC], fetch=100
  ProjectionExec: expr=[country@0 as key, count(Int64(1))@1 as count]
    SortExec: TopK(fetch=100), expr=[count(Int64(1))@1 DESC], preserve_partitioning=[true]
      LifetimeExec
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          SegmentQueryExec: segments=20, group_by=[country], aggregates=1
```

### Q43 (TenantAgg)

```sql
SELECT device_type as key, COUNT(*) as count FROM events WHERE tenant_id = 'acme-corp' AND device_type != '' GROUP BY key ORDER BY count DESC LIMIT 100
```

```text
logical_plan:
Sort: count DESC NULLS FIRST, fetch=100
  Projection: events.device_type AS key, count(Int64(1)) AS count(*) AS count
    SegmentQuery: table=events, group_by=[device_type], aggregates=1, predicates=1
physical_plan:
SortPreservingMergeExec: [count@1 DESC], fetch=100
  ProjectionExec: expr=[device_type@0 as key, count(Int64(1))@1 as count]
    SortExec: TopK(fetch=100), expr=[count(Int64(1))@1 DESC], preserve_partitioning=[true]
      LifetimeExec
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          SegmentQueryExec: segments=20, group_by=[device_type], aggregates=1
```

### Q44 (TenantAgg)

```sql
SELECT browser as key, COUNT(*) as count FROM events WHERE tenant_id = 'acme-corp' AND browser != '' GROUP BY key ORDER BY count DESC LIMIT 100
```

```text
logical_plan:
Sort: count DESC NULLS FIRST, fetch=100
  Projection: events.browser AS key, count(Int64(1)) AS count(*) AS count
    SegmentQuery: table=events, group_by=[browser], aggregates=1, predicates=1
physical_plan:
SortPreservingMergeExec: [count@1 DESC], fetch=100
  ProjectionExec: expr=[browser@0 as key, count(Int64(1))@1 as count]
    SortExec: TopK(fetch=100), expr=[count(Int64(1))@1 DESC], preserve_partitioning=[true]
      LifetimeExec
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          SegmentQueryExec: segments=20, group_by=[browser], aggregates=1
```

### Q45 (TenantAgg)

```sql
SELECT page_url as key, COUNT(*) as count FROM events WHERE tenant_id = 'acme-corp' AND page_url != '' GROUP BY key ORDER BY count DESC LIMIT 100
```

```text
logical_plan:
Sort: count DESC NULLS FIRST, fetch=100
  Projection: events.page_url AS key, count(Int64(1)) AS count(*) AS count
    SegmentQuery: table=events, group_by=[page_url], aggregates=1, predicates=1
physical_plan:
SortPreservingMergeExec: [count@1 DESC], fetch=100
  ProjectionExec: expr=[page_url@0 as key, count(Int64(1))@1 as count]
    SortExec: TopK(fetch=100), expr=[count(Int64(1))@1 DESC], preserve_partitioning=[true]
      LifetimeExec
        RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
          SegmentQueryExec: segments=20, group_by=[page_url], aggregates=1
```

### Q47 (PageDetail)

```sql
SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND event_id = '6fa76e51-04cb-4f0b-8132-25179026d07c' AND event_date = '2026-11-29' LIMIT 1
```

```text
logical_plan:
Projection: events.event_id, events.event_type, events.tenant_id, events.event_time, events.canonical_id, events.anonymous_id, events.user_id, events.page_url, events.device_type, events.browser, events.country
  Limit: skip=0, fetch=1
    Filter: events.tenant_id = Utf8("acme-corp") AND events.event_id = Utf8("6fa76e51-04cb-4f0b-8132-25179026d07c") AND events.event_date = Utf8("2026-11-29")
      TableScan: events projection=[event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country, event_date], partial_filters=[events.tenant_id = Utf8("acme-corp"), events.event_id = Utf8("6fa76e51-04cb-4f0b-8132-25179026d07c"), events.event_date = Utf8("2026-11-29")]
physical_plan:
CoalescePartitionsExec: fetch=1
  FilterExec: tenant_id@2 = acme-corp AND event_id@0 = 6fa76e51-04cb-4f0b-8132-25179026d07c AND event_date@11 = 2026-11-29, projection=[event_id@0, event_type@1, tenant_id@2, event_time@3, canonical_id@4, anonymous_id@5, user_id@6, page_url@7, device_type@8, browser@9, country@10], fetch=1
    LifetimeExec
      UnionExec
        EmptyExec
        DataSourceExec: partitions=10, partition_sizes=[35, 35, 35, 35, 35, 35, 35, 35, 34, 34]
```

### Q48 (PageDetail)

```sql
SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND event_id = '6fa76e51-04cb-4f0b-8132-25179026d07c' LIMIT 1
```

```text
logical_plan:
Limit: skip=0, fetch=1
  Filter: events.tenant_id = Utf8("acme-corp") AND events.event_id = Utf8("6fa76e51-04cb-4f0b-8132-25179026d07c")
    TableScan: events projection=[event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country], partial_filters=[events.tenant_id = Utf8("acme-corp"), events.event_id = Utf8("6fa76e51-04cb-4f0b-8132-25179026d07c")]
physical_plan:
CoalescePartitionsExec: fetch=1
  FilterExec: tenant_id@2 = acme-corp AND event_id@0 = 6fa76e51-04cb-4f0b-8132-25179026d07c, fetch=1
    LifetimeExec
      UnionExec
        EmptyExec
        DataSourceExec: partitions=10, partition_sizes=[35, 35, 35, 35, 35, 35, 35, 35, 34, 34]
```

### Q46 (PageEvents)

```sql
SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events ORDER BY event_time DESC LIMIT 100
```

```text
logical_plan:
Sort: events.event_time DESC NULLS FIRST, fetch=100
  TableScan: events projection=[event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country]
physical_plan:
SortPreservingMergeExec: [event_time@3 DESC], fetch=100
  SortExec: TopK(fetch=100), expr=[event_time@3 DESC], preserve_partitioning=[true]
    LifetimeExec
      UnionExec
        LifetimeExec
          LeaseExec: files=19
            DataSourceExec: file_groups={10 groups: [[wh/flaredb/events/data/events__p0__o17099999-00000.parquet], [wh/flaredb/events/data/events__p0__o14249999-00000.parquet, wh/flaredb/events/data/events__p0__o1424999-00000.parquet], [wh/flaredb/events/data/events__p0__o9974999-00000.parquet, wh/flaredb/events/data/events__p0__o8549999-00000.parquet], [wh/flaredb/events/data/events__p0__o22799999-00000.parquet, wh/flaredb/events/data/events__p0__o27074999-00000.parquet], [wh/flaredb/events/data/events__p0__o19949999-00000.parquet, wh/flaredb/events/data/events__p0__o4274999-00000.parquet], ...]}, projection=[event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country], file_type=parquet
        DataSourceExec: partitions=10, partition_sizes=[35, 35, 35, 35, 35, 35, 35, 35, 34, 34]
```

