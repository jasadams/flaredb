# FLA-147 fixed-resource benchmark protocol

This protocol is frozen before measurement. No benchmark result is claimed by
this document. A changed parameter requires a separately named run, preserving
the failed or original run's artifacts.

| Parameter | Fixed value |
| --- | --- |
| Baseline | Clean main commit `8cbc66a`; freshly compiled release binary |
| Candidate | Record commit and diff SHA-256 before launch; same release features |
| Engine resources | Four allowed CPU cores; 6 GiB cgroup-v2 memory; swap disabled |
| Shared managed budget | 4 GiB; automatic decoded-column cache |
| Candidate declared reserves | 256 MiB unmanaged; 256 MiB seal lane; one complete seal |
| History | 156 or 624 total immutable segments, evenly across three tables |
| Rows per segment | 4,000; one Kafka partition per table |
| History rows per table | 208,000 or 832,000 |
| Segment thresholds | 4,000 rows; 64 MiB; 86,400 seconds |
| Live producer | 4,000 total records/second for 120 seconds, round-robin tables |
| Profiles during live load | Repeated updates to the first 8,000 existing keys |
| String payload | 2,048 bytes per row, deterministic and unique per identity |
| Storage | Dedicated local MinIO; Redpanda and MinIO outside engine cgroup |
| Query load | Four concurrent clients; fixed round-robin table scan/aggregate mix |
| Envelope | Engine RSS and cgroup memory remain below 6 GiB; no OOM/crash |

The fixture generator preserves the repository's event/profile/session schemas,
transforms and configured indexes, adding a non-null `payload` UTF-8 column to
each. Generation starts at the same fixed timestamp. Profiles have growing,
distinct historical composite primary keys; live updates reuse existing keys.
This is an explicit scaling fixture, not a replay of private Arcstream records.

`scripts/benchmarks/fla147_fixture.py` generates configurations and finite
JSON-line history. `scripts/benchmarks/fla147_live.py` drives isolated Redpanda
producers and records requested rate, elapsed time, submitted counts and producer
delivery failures. A producer failure invalidates the run. Measure successful
engine ingestion separately; submitted records alone do not establish throughput.

Use distinct topics, local data directories and object-store prefixes for every
version/history pair. Seed exactly the specified history, await durable seals,
restart the engine, then warm/query and run live ingestion. Report any partial
history, rejected query, missed rate, small capacity-triggered seal or timeout as
such. Do not adjust thresholds between versions to obtain a favorable result.

The query mix is `SELECT SUM(LENGTH(payload)) FROM <table>` and the configured
table's tenant aggregate (`COUNT(*)` for events/profiles; `SUM(duration_sec)` for
sessions). Cycle events, profiles, sessions in that order. Query-path regression
tests independently prove index use; whole-payload scans deliberately exercise
decoded-cache pressure. Record errors and latency, rather than omitting rejected
queries. A baseline run that never activates the old RSS throttle cannot prove
that the replacement improves pressure behavior.

Sample engine `/proc/<pid>/status`, cgroup `memory.current`/`memory.peak`, and
Prometheus metrics once per second. Keep managed reservations, actual RSS and
cgroup memory separate. Save phase histograms, subsystem bytes, pressure duration,
seal counts/rows, Kafka offsets, restarts and expected SQL counts. After graceful
shutdown and restart, verify committed offsets and rows; concurrent handoff and
all configured index paths must also pass their integration fixtures.

Record executable hashes, fixture hashes, compiler/features, exact cgroup path,
CPU set, commands, timestamps and backend image digests alongside raw samples.
Publish baseline/candidate results at both history levels, including failures.
Upstream encoder memory observations and managed quotas do not establish a
universal process-memory cap; the envelope claim is limited to the measured
frozen workload.
