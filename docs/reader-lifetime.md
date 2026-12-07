# Bounded readers and immutable retirement

FLA-143 keeps execution deadlines in query coordination, batch processing in
DataFusion, and object reachability/deletion in storage. ReaderPolicy version 1
advertises one immutable policy with a policy ID, Q and H. Linux readers use
rustix CLOCK_BOOTTIME with the linux_raw backend; macOS readers use rustix
CLOCK_MONOTONIC, which keeps counting while the system sleeps; other operating
systems are unsupported and every query fails with `UnsupportedClock`.
Suspension consumes the same nonrenewable deadline as catalog resolution,
planning and execution.

`--query-timeout-secs` / `FLARE_QUERY_TIMEOUT_SECS` defaults to 30 for HTTP,
Flight, REPL and ManagedQuery library executions. `--reader-lifetime-max-secs`
/ `FLARE_READER_LIFETIME_MAX_SECS` defaults to 30. Query timeout must be positive
and no larger than advertised Q. `--reader-retirement-hold-secs` /
`FLARE_READER_RETIREMENT_HOLD_SECS` defaults to 3600, with checked H >= 3Q + 1
second. H covers Q execution and B=Q ordinary I/O drain with at most 10% clock
rate error on each host. B never permits expired queries to succeed. Arbitrary
stops may leave packets/work in flight; late outcomes become lifetime errors.
UTC timestamps do not establish safety, and clocks need no UTC synchronization.

`--reader-safe-gc` / `FLARE_READER_SAFE_GC` defaults to false. Activation asserts:

- One active metadata/maintenance owner for each table and immutable remote keys.
  Every ref, schema, property, expiration and manual maintenance mutation uses
  that owner's gate. External writable catalog clients must be drained or denied;
  replicas/readers receive read-only catalog handles.
- Uncached linearizable current-pointer reads against commits and DROP.
- Every reader uses finite deadlines; legacy readers have been drained.
- No independent S3 lifecycle rules or other collectors delete owned objects.

A native catalog lock meets the current-pointer requirement. A REST catalog is
supported only if its backing current pointer meets the same consistency
contract. A successful HTTP probe establishes availability, not linearizability.
Eventually consistent endpoints must not activate managed reclamation.

All aliases use the policy in the selected table metadata. Owned Iceberg keys
are `flaredb.reader-lifetime.version`, `.policy-id`, `.max-query-ms` and
`.retirement-hold-ms`. Native catalog persists UUID and policy with table state.
A missing, unsupported or different policy fails closed for collection.
Replica query admission retains one loaded table and immutable prepared view;
unchanged metadata and immutable projected PK columns reuse worker caches.
Every alias and fallback shares that view and its original deadline.

The writer records durable retirement descriptor pages before root removal.
Current snapshots and branch/tag/time-travel roots veto deletion. The collector
begins H only after authoritative noncurrent observation, retains journals on
failed deletes and rechecks references under the same maintenance serialization
as commits. Startup discards elapsed hold evidence and waits a full H again.
Unknown reconstructable native generations are quarantined; unknown ownership
and active ingestion staging stay protected with actionable diagnostics. DROP
archives native data beneath its UUID, so recreate cannot reuse the old deletion
prefix. Logical native DROP remains available before reader-policy rollout;
its unknown-policy archive is retained indefinitely and cannot authorize physical
collection. Retention removes logical visibility while retaining source files
until the production retirement gate permits collection. The collector publishes only explicitly H-eligible historical snapshot removals,
with current and retained references protected, before deleting their physical
graph. FLA-150 must consume this gate for its general owned rewrite engine.

Changing Q/H is a coordinated maintenance-disabled rollout: stop reclamation,
deploy upgraded bounded readers, drain previous readers, deploy a new policy ID
consistently to every writer/alias/collector, and wait a full H before activation.
Existing version 1 policy cannot be hot edited through ordinary configuration.
Preserve/rebuild the writer retirement journal before reenabling GC after loss;
objects without reconstructed ownership stay protected.

Foreign Iceberg attachments use the same bounded execution checks. FlareDB never
collects foreign source files or writes leases/tags into their catalogs. External
retention must preserve selected snapshots/files for the reader lifetime,
including historical admission. Read-only attachment cannot protect readers
against independent external GC, and table age retention alone is insufficient.

Use ManagedQuery for library execution of GC-managed storage. Direct provider
execution without its bounded token is rejected; a token remains attached to a
physical plan and cannot be renewed by reusing that plan with another context.
Non-GC standalone fixtures may explicitly use unmanaged mode. HTTP reports 408;
Flight reports DeadlineExceeded, including partial streams. FlightInfo schema
discovery and subsequent DoGet have separate bounded executions and fresh views.

See [the independent-process harness](reader-lifetime-e2e.md) for real MinIO
replacement, eviction, range-read and SIGSTOP/SIGCONT evidence setup.

The dedicated remote harness starts fresh writer subprocesses against the same
durable journal while a replica remains stopped. It checks current-root and
branch/tag protection, then reconstructs a lost journal through bounded owned
metadata inventory and an explicitly configured owned index store. Reconstructed
metadata, manifest and data roots plus snapshot-bound indexes require a fresh H
before deletion. Recovery never scans arbitrary warehouse prefixes or adopts
foreign objects; preserve unknown ownership and active ingestion staging.
