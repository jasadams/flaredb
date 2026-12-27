# flaredb-engine

FlareDB's storage and queries as a library, without its HTTP server, Flight SQL
server or prompt. `engine::Engine` is the supported interface; see the crate
documentation, and `tests/integration/embedding_e2e.rs` for a program that loads,
indexes and queries a table.

To stream rows in, open a writer with `Engine::open_writer` and write Arrow
batches to its partitions (`flaredb_engine::write`;
`tests/integration/write_interface_e2e.rs`). The engine depends on no Kafka
client; `flaredb-kafka` adds Kafka ingestion.

## What an embedding workspace must copy

Cargo applies `[patch]` only from the top workspace, so a workspace that depends
on this crate must carry FlareDB's patched dependencies itself. Add these to the
embedding workspace's `Cargo.toml`, with `flaredb` replaced by the path of this
repository:

```toml
[patch."https://github.com/apache/iceberg-rust"]
iceberg = { path = "flaredb/vendor/iceberg-rust/crates/iceberg" }
iceberg-property-macro = { path = "flaredb/vendor/iceberg-rust/crates/property-macro" }

[patch.crates-io]
datafusion-datasource-parquet = { path = "flaredb/vendor/datafusion-datasource-parquet" }
datafusion-physical-plan = { path = "flaredb/vendor/datafusion-physical-plan" }
```

Without them the build fails: the engine uses items only the patched crates have.
The entries must match the `[patch]` entries of this repository's root
`Cargo.toml`; each vendored directory has a `PATCHES.md` saying what it changes.

## Runtime

Open and use an `Engine` inside a multi-thread tokio runtime. It reports progress
and warnings through `EngineOptions::notices`, which logs them with `tracing`
unless replaced. Reports of internal bugs go straight to stderr.
