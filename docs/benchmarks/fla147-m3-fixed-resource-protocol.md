# FLA-147 M3 fixed-resource benchmark variant

This is a separately named M3 variant of the frozen fixed-resource protocol.
No measurement or result is claimed here. Preserve every failed run unchanged.

Use the same baseline commit, release features, 156/624 total historical
segments, 4,000 rows per segment, three table schemas, deterministic 2,048-byte
payload, 4,000 total live records/second for 120 seconds, and four concurrent
query clients as the original protocol. Each engine has four allowed CPUs,
6 GiB cgroup-v2 memory, zero swap, and a 4 GiB shared managed budget. The
candidate additionally declares 256 MiB unmanaged headroom and 256 MiB seal
headroom with one complete seal. These are allocation policies; measured
process/cgroup memory is reported separately.

The storage path is native ingestion -> Iceberg-owned durable snapshots ->
configured FileIO reads. Dedicated lab services are Redpanda on 39192,
MinIO on 39010, and a dedicated Iceberg REST fixture per run (ports 39082 onward). Use a distinct bucket, namespace, topic
prefix and local directory for every version/history pair. The REST fixture warehouse is configured to that run's bucket. Merely setting namespace location is insufficient with this fixture
and was verified to leave tables in the server's original warehouse. The existing M2
MinIO service on 39000 is a separate fixture and cannot establish M3 results.

Seed all history. Verify the exact number of immutable segments, SQL row
counts, and the current Iceberg snapshot watermark for every partition.
Restart before starting query/live load and reverify these invariants. Record
any extra small seals as a failure to achieve the specified history layout;
do not quietly continue with a different segment count.

During live load, each of four clients independently cycles events, profiles,
sessions, alternating full-payload SUM(LENGTH(payload)) and GROUP BY tenant_id
aggregates (COUNT for events/profiles, SUM(duration_sec) for sessions). Log
every request's latency, status, error and query stats. Capture raw Prometheus
metrics, RSS, cgroup memory.current/memory.peak/events, offsets and phase once
per second. Submitted producer records are separate from engine ingestion.

After delivery and ingestion catch up, confirm exact snapshot watermarks,
stop gracefully, restart, and verify committed counts and payload sums.
Profiles retain their original number of distinct keys after the repeated
updates; events and sessions increase by the delivered records. Query-path
regressions remain a separate required check.

Preserve binary/fixture hashes, build provenance, CPU affinity, actual cgroup
limits, backend image digests, all commands, timestamps and logs. Record host
build contention and invalidate timing comparisons affected by it. A baseline
that never activates its old pressure throttle does not demonstrate replacement
of that throttle. Report failures, partial history and OOM outcomes alongside
successful measurements; do not alter the protocol to improve a result.
