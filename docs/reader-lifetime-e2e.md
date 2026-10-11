# Independent reader lifetime acceptance harness

`tests/reader_lifetime_e2e.rs` creates an isolated container network, MinIO bucket,
and Iceberg REST fixture using random host ports. Its resources do not overlap
other running acceptance fixtures. MinIO and REST images are pinned to the
versions already used by the Iceberg integration suites. The REST fixture uses a
single JDBC SQLite catalog, which supplies the linearizable current-pointer
contract for this test; a successful probe does not establish this contract for
arbitrary deployment catalogs.

Start a Podman API socket (or provide a Docker API endpoint), then run:

```sh
systemctl --user start podman.socket
export DOCKER_HOST="unix://${XDG_RUNTIME_DIR}/podman/podman.sock"
export TESTCONTAINERS_RYUK_DISABLED=true
scripts/dev-build cargo test --locked --test reader_lifetime_e2e \
  independent_reader_replacement_and_sigstop_expiry -- --ignored --nocapture
```

Run each remaining parent fixture with the same command, substituting its exact
name and adding `--exact` after `--`:

- `load_table_completion_barrier_retains_selected_snapshot`
- `remote_delete_snapshot_lifetime_and_retained_graph`
- `owned_upsert_visibility_and_remote_equality_delete_share_frozen_admission`
- `internal_reference_and_remote_collection_serialize_both_orderings`
- `remote_validity_drop_recreate_recovers_lost_journal_without_cross_generation_veto`

These explicit commands are required evidence. The ordinary suite marks these tests
ignored because it cannot assume a container runtime. Missing fixture setup
fails the explicit command; it does not count as a passing acceptance test.
Do not invoke ignored child entry points manually or run all ignored tests: the parent starts
the same test executable with a private protocol directory and connection file.

The writer seals three immutable files through the production Iceberg sink. A
separate reader process builds a production replica engine and begins a
`ManagedQuery` before the publication barrier. It retains that admission while
the writer replaces the current snapshot through the actual REST commit
protocol. Commit payloads contain typed `TableUpdate` values; the vendored
`TableCommit` constructor is private. The replacement uses the immutable manifest
list produced by the sink for a separate fixture table, then removes that staging
table's catalog reference. It neither edits the replica's catalog nor directly
removes files to simulate supersession.

The test runs both append-only and upsert scenarios. Duplicate country primary
keys make the upsert validity requirement observable in row and aggregate SQL.
A production shared star-tree artifact is built before admission. Append-only
aggregation must use its snapshot-bound index; upsert must avoid the unbound
pre-deduplication index. A predicate on the non-indexed metric forces raw fallback.

The first reader must return the original snapshot's aggregation after
publication. A separate physical warm provider uses that admission's frozen
schema, immutable file metadata and original token to fill the decoded cache
with all three physical rows. Repeating this full physical scan must hit the
cache. The logical upsert provider retains its frozen partial validity mask;
its selective raw SQL does not need to populate the physical cache. The test
explicitly evicts entries by the original frozen file location.

A forwarding HTTP proxy records real MinIO Range GETs. After resume, logical raw
SQL must issue a new Range GET against the original immutable key and return the
original logical rows. Only after that GET assertion does another same-token
physical warm scan verify renewed decoding of the original physical rows. No
separate header probe contributes requests to the logical SQL assertion.
The second reader is SIGSTOPed after admission. The writer prepares a durable
root before publication, reopens the durable writer gate and catalog connection
while the replica remains stopped, and waits a fresh production monotonic retirement hold,
expires only that eligible historical snapshot, rechecks the current pointer,
and invokes the production retirement collector to delete the original data
object. After SIGCONT the reader must expose `ReadLifetimeError::DeadlineExceeded`
and cannot finish the admitted query successfully. This independent-process
scenario uses Q = thirty seconds and H = ninety-one seconds, satisfying
H >= 3Q + one second. Its finite protocol wait is 151 seconds so a suspended
reader can outlast the full hold. Parent marker waits detect early child exit;
child phase diagnostics report elapsed time and the original token's remaining
budget. The other five parent scenarios use Q = five seconds and H = sixteen
seconds. No query token is renewed during warm-up or resume.

This harness targets independent processes, append-only and upsert snapshot
replacement, indexed aggregation and raw fallback, decoded eviction, counted
remote reread, production reader clock, durable gate ordering, and suspension
past deletion. Real branch and tag references veto the retired data root, and
current snapshot reachability vetoes collection before replacement. A missing
journal rejects unrecorded deletion while remote HEAD verifies object preservation.
Writer A exits before replacement; a fresh writer B reads the same durable gate
after replacement while the replica stays stopped. Both writer roles run in
separate instances of the test executable. Lost owned journals are reconstructed
with budget-one metadata inventory; assertions cover old data, manifest-list,
metadata, snapshot-bound index and immutable shared-validity v0/v1 objects.
Overlapping ownership roots remain in every reachability and hold veto check;
the distinct UUID-qualified version URLs must be exactly v0 and v1. Successful
production collection is checked by those object identities and remote absence,
rather than counting duplicate deletion requests from overlapping roots.
The validity assertions verify remote HEAD and bitmap contents, real CURRENT and
branch/tag vetoes, a fresh hold after reconstruction, and production collection.

`remote_validity_drop_recreate_recovers_lost_journal_without_cross_generation_veto`
adds actual owned DROP through the storage transaction, loss of the retirement
journal while durable ownership remains, and same-name recreation with distinct
native and shared UUIDs. Budget-one production recovery must rediscover both
old immutable versions. After a fresh hold, the production collector must delete
old v0/v1 while preserving both versions in the recreated current generation.

`internal_reference_and_remote_collection_serialize_both_orderings` pauses the
production owner gate around collection. A reference published first protects
its snapshot and data; a reference queued behind expiration must fresh-load and
reject the removed snapshot. Both assertions inspect the actual remote objects.

This fixture does not establish HTTP and Flight transport semantics or machine
suspend. Those require separate focused evidence. Execution results belong in the ticket validation log;
this setup document is not an execution record.
