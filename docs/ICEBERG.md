# Querying Iceberg tables (Phase 0 — read-only)

FlareDB can point at an external **Iceberg REST catalog** and `SELECT` from its
tables through the same DataFusion session that serves native segment tables.
This is read-only: the engine never writes to Iceberg in Phase 0. There are no
indexes over Iceberg data yet (that is Phase 2).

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
  **override** the FlareDB-derived S3 defaults for that catalog.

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
storage than FlareDB's own.

## Running the hermetic integration test

The end-to-end test (`tests/iceberg_attach_e2e.rs`) brings up MinIO + an
`apache/iceberg-rest-fixture` container via `testcontainers`, seeds an
unpartitioned table with iceberg-rust's own writer, then attaches and queries it.
It is `#[ignore]`d so plain `cargo test` stays fast.

This project uses **podman**, not docker. Point testcontainers at the podman
socket and disable the Ryuk reaper (rootless podman can't run it):

```sh
systemctl --user start podman.socket
export DOCKER_HOST="unix://${XDG_RUNTIME_DIR}/podman/podman.sock"
export TESTCONTAINERS_RYUK_DISABLED=true

cargo test --test iceberg_attach_e2e -- --ignored --nocapture
```

## Dependency note

The Iceberg crates are git-pinned to `iceberg-rust` `main` @ `b4c73df` because
the crates.io 0.9.x release is built against datafusion-52/arrow-57 and cannot
share a `SessionContext` with FlareDB's datafusion-53/arrow-58 stack. This pin is
temporary — swap it for a crates.io release once one ships on datafusion 53. The
pin adds zero new FFI; TLS is forced to rustls.
