# FLA-108 Compaction Harness (FLA-114)

Drives the local FLA-108 podman stack hard enough that bitmap-carrying S3
segments get **compacted** (FLA-108 bug #4) end-to-end — not just dead-deleted —
and hard-asserts that compaction actually ran on the storage/query path.

## Why it exists

The default compaction `min_segment_age` is 120s, so under a short local run
nothing ever ages into compaction. This harness lowers that knob (via a new
env-backed CLI flag), forces frequent S3 flushes (via a separate table-config
dir with a small `maxRowsPerSegment`), and widens the upsert id pool (so
invalidations are PARTIAL across many segments, which produces *compactions*
rather than full dead-segment deletes).

## Invocation

```bash
# 1. Bring up Redpanda + MinIO (orchestrator usually does this once)
bash deploy/local-fla108/up.sh

# 2. Build the release artifacts the harness needs
cargo build --release -j 2 --bin rust-olap --example fla108_load

# 3. Run the compaction harness (starts/stops its own flaredb process)
bash deploy/local-fla108/compaction.sh
```

The harness assumes `up.sh` already ran. It does **not** create or tear down
containers and never `podman rm`s anything. It starts flaredb itself in the
background and stops only that process (tracked by PID) on exit.

## Tunable env vars (defaults)

| Var              | Default | Effect |
|------------------|---------|--------|
| `DUR`            | 240     | Producer + query-worker run duration (seconds). |
| `RATE`           | 4000    | Producer messages/sec across both topics. |
| `IDS_PER_TENANT` | 8000    | Upsert collision pool per tenant. WIDER than drive.sh's 2000 to bias toward PARTIAL invalidation (-> compaction, not dead-delete). |
| `MIN_SEG_AGE`    | 20      | Compaction `min_segment_age` (seconds). Passed to flaredb via `FLAREDB_MIN_SEGMENT_AGE_SECS`. |
| `MAX_ROWS`       | 5000    | Informational echo only. The real `maxRowsPerSegment` lives in `deploy/local-fla108/config-compaction/profiles.json`. |
| `SETTLE_SECS`    | 30      | Post-load wait so a compaction scan can run (scan_interval is 60s). |
| `SNAPSHOT_AT`    | 30      | Seconds into the run to take the BEFORE S3 + catalog snapshot. |

Example: `DUR=300 IDS_PER_TENANT=12000 MIN_SEG_AGE=15 bash deploy/local-fla108/compaction.sh`

## What it does

1. `rm -rf /tmp/fla108-data`, then starts flaredb in the background via
   `run-flaredb.sh` with `FLAREDB_MIN_SEGMENT_AGE_SECS=$MIN_SEG_AGE`,
   `TABLES_DIR=deploy/local-fla108/config-compaction`, `RUST_LOG=rust_olap=info`,
   logging to `/tmp/fla108-out/flaredb.log`. Waits for `/health` 200.
2. Drives concurrent upsert ingestion + 6 query workers + a `/health` latency
   probe (same query set as `drive.sh`).
3. Takes a BEFORE snapshot ~`SNAPSHOT_AT`s in (S3 listing via `mc ls --recursive`
   + a copy of `catalog.json`) and runs the two verification queries.
4. Waits for load to finish, then settles `SETTLE_SECS` (polling the log for the
   compaction lines) so a post-load compaction scan runs.
5. Takes the AFTER snapshot and verification queries.
6. Stops the flaredb process it started.

## Assertions (any failure => `exit 1`, loud `FAIL:` message)

- `>=1` `compaction: compacted segment` line AND `>=1`
  `compaction: uploaded compacted segment` line in `flaredb.log`.
- The BEFORE and AFTER S3 listings differ, the compacted `segment_id` (parsed
  from the log) appears as an object in AFTER, and — when the same key existed
  in BEFORE — the object **shrank** (compaction physically drops invalid rows;
  the segment_id and S3 key are unchanged, the object is overwritten in place).
- `/health` probe saw zero non-200 responses AND query workers logged zero
  errors (drive.sh's soft summary turned into HARD failures).
- Verification queries returned HTTP 200 / non-empty before and after, the
  GROUP BY total equals `COUNT(*)` in each snapshot, and `COUNT(*)` after is
  `<=` before (invalid rows are physically dropped during compaction).

Prints `RESULT: PASS` and exits 0 only when all assertions pass.

## Production change (the only one)

A single operator/test knob was added; the 120s default is unchanged:

- `--min-segment-age-secs` / `FLAREDB_MIN_SEGMENT_AGE_SECS` (`src/cli.rs`) →
  threaded through `ReplState::new` (`src/repl/mod.rs`) →
  `BackgroundCompactionTask::with_min_segment_age` (`src/compaction.rs`).
- Leave unset in production; it defaults to 120s.
