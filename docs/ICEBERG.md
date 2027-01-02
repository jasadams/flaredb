# Querying Iceberg tables (attach, read-only)

FlareDB can point at an external **Iceberg REST catalog** and `SELECT` from its
tables through the same DataFusion session that serves native segment tables.
Attaching a catalog is read-only: `ATTACH ICEBERG CATALOG` never writes to the
attached catalog. (Separately, the Iceberg sink in `crates/flaredb-engine/src/iceberg_sink.rs` writes
FlareDB's *own* sealed segments to an owned Iceberg table; see
`docs/ARCHITECTURE.md`.) Star-tree indexes over attached tables are created with
`CREATE STARTREE INDEX` (see `crates/flaredb-engine/src/iceberg_startree/ddl.rs`). That statement is for attached
tables only: FlareDB's own tables are read through their own segments and take
`.index <table> set`.

FlareDB removes the snapshots of its own tables a day after they are replaced, and the
files only they used: another tool cannot read such a table at a snapshot older than a day.
Attached tables are never changed (`docs/ARCHITECTURE.md`, section 10).

## Attach a catalog

In the SQL REPL:

```sql
ATTACH ICEBERG CATALOG lake
  OPTIONS (uri='http://localhost:8181', warehouse='s3://warehouse/wh');
```

- `lake` — the name you reference the catalog by.
- `uri` — **required** — the Iceberg REST catalog endpoint.
- `warehouse` — optional — the warehouse location the catalog manages.
- Any other `key='value'` pair is passed through to the catalog as a property
  (e.g. `s3.endpoint`, `s3.region`, `token`, `prefix`). Passthrough options
  **override** the FlareDB-derived S3 defaults for that catalog. Table
  configuration that the REST server returns for a table overrides both, as the
  Iceberg specification requires.

Values must be single-quoted; embed a literal quote by doubling it (`'a''b'`).
Connection and authentication failures are surfaced immediately — there is no
silent fallback.

## Query

Once attached, tables resolve by their three-part name
`<catalog>.<namespace>.<table>`:

```sql
SELECT COUNT(*) FROM lake.demo.events;
SELECT name FROM lake.demo.events WHERE id = 2;
```

A table's metadata tables are queried by name, such as
`lake.demo."events$snapshots"`. `SHOW TABLES` and `information_schema` do not
list them.

Native segment tables (`public.<table>`) and Iceberg tables coexist in the same
session, so a single query session can reference both.

## S3 / MinIO credentials (single source of config)

The REST catalog hands back table metadata pointing at S3 data files; Iceberg's
FileIO needs credentials to read them. FlareDB derives those FileIO properties
**directly from the same S3 configuration it already uses for `object_store`**
(the `--s3-*` flags), so the two cannot drift:

| FlareDB flag | Iceberg FileIO property |
|---|---|
| `--s3-endpoint` | `s3.endpoint` |
| `--s3-region` | `s3.region` |
| `--s3-access-key-id` | `s3.access-key-id` |
| `--s3-secret-access-key` | `s3.secret-access-key` |
| (always) | `s3.path-style-access = true` |

`s3.path-style-access` is forced on because MinIO (and most S3-compatible
stores) do not serve virtual-host-style (`bucket.endpoint`) URLs. Override any of
these per-catalog via `OPTIONS (...)` if a foreign catalog lives on different
storage than FlareDB's own. A setting the REST server returns for a table (an
endpoint or vended credentials, for example) wins over `OPTIONS` and over these
flags, for attached catalogs and for FlareDB's own Iceberg sink. To change such a
setting, change the server's configuration.

## Running the hermetic integration test

The end-to-end test (`crates/flaredb-engine/tests/integration/iceberg_attach_e2e.rs`) brings up MinIO + an
`apache/iceberg-rest-fixture` container via `testcontainers`, seeds an
unpartitioned table with iceberg-rust's own writer, then attaches and queries it.
It is `#[ignore]`d so plain `cargo test` stays fast. `iceberg_attach_e2e`,
`iceberg_startree_e2e` and the default-suite `iceberg_interop_e2e` share
`crates/flaredb-engine/tests/integration/common/iceberg_rest_stack.rs`, which starts a private stack (its own
network, container names and host ports) per test. They pull
`apache/iceberg-rest-fixture:1.10.1` and `bitnamilegacy/minio:2025.5.24`: Docker
Hub no longer serves the `minio/minio` and `minio/mc` repositories, and that tag
is the same MinIO release the old `minio/minio:RELEASE.2025-05-24T17-08-30Z`
carried. The warehouse bucket is created by MinIO's `MINIO_DEFAULT_BUCKETS` at
start-up instead of a separate `mc` container.

The interoperability tests (`crates/flaredb-engine/tests/integration/iceberg_interop_e2e.rs`) prove the other
direction with an independent Iceberg implementation, PyIceberg, and run in the
default suite; see `docs/TESTING.md` for their prerequisites.

This project uses **podman**, not docker. Point testcontainers at the podman
socket and disable the Ryuk reaper (rootless podman can't run it):

```sh
systemctl --user start podman.socket
export DOCKER_HOST="unix://${XDG_RUNTIME_DIR}/podman/podman.sock"
export TESTCONTAINERS_RYUK_DISABLED=true

cargo test --test integration iceberg_attach_e2e:: -- --ignored --nocapture
```

## Iceberg files in S3 (file catalog)

A file catalog can use an `s3://bucket/prefix` warehouse; table data and Iceberg
metadata then go through FlareDB's own object store. A large file is uploaded as a
multipart upload, and an upload that is never finished (a seal that fails or is
cancelled mid-file and drops its writer, or a crash) stays on S3 as an invisible
but billed incomplete multipart upload. Set
the bucket's standard lifecycle rule that aborts incomplete multipart uploads after
a few days (`AbortIncompleteMultipartUpload`).

## Dependency note

The query stack uses DataFusion **56.0**, Arrow/Parquet **60.3**, and
`object_store` **0.14**, as resolved in `Cargo.lock`. Rust **1.95 or newer** is
required.

The Iceberg core and REST catalog crates use the upstream revision
`0c6e6b64a8963ca21d4646352a242771aa2dfa52`, with the core crate patched to the
vendored copy in `vendor/iceberg-rust`. See `vendor/iceberg-rust/PATCHES.md` for
the local changes. The DataFusion integration crate, `iceberg-datafusion`, comes
unpatched from [apache/datafusion-iceberg](https://github.com/apache/datafusion-iceberg),
pinned by revision in `Cargo.toml`. Keep the Iceberg crates on one revision and
the DataFusion/Arrow versions unified; matching crate names across different major
versions do not make their Rust types compatible.
The upgrade adds no new `-sys` crates to the existing dependency graph; TLS
remains configured for rustls.

The custom planner uses DataFusion's session and physical planning context
interfaces. Storage readers implement Parquet's `AsyncFileReader` directly,
and the decoded-column scan adapter uses DataFusion's morsel API, forwarding
filter, exact filter, projection, expression traversal, and sort negotiation to the underlying
Parquet source. Sort negotiation uses the underlying source directly to keep
reordered rows out of the cache of columns in physical row order. These remain
worker-local storage and execution integrations; they do not introduce remote
scheduling or exchange behavior. The segment operator returns a lazy stream
before doing scan or index work, because DataFusion may initialize it while
holding a repartition lock. Query statistics follow the query across spawned
execution tasks.
