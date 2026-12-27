# flaredb-engine

FlareDB's storage and queries as a library, without its HTTP server, Flight SQL
server or prompt. `engine::Engine` is the supported interface; see the crate
documentation, and `tests/integration/embedding_e2e.rs` for a program that loads,
indexes and queries a table.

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

### librdkafka on systems without libcurl headers

`rdkafka-sys` 4.10.0 includes `curl/curl.h` even with curl support off. Where
those headers are missing (a Linux build image without `libcurl` development
files), copy `.cargo/stub-includes` and this setting from `.cargo/config.toml`
into the embedding workspace:

```toml
[env]
C_INCLUDE_PATH = { value = ".cargo/stub-includes", relative = true }
```

## Runtime

Open and use an `Engine` inside a multi-thread tokio runtime. It reports progress
and warnings through `EngineOptions::notices`, which logs them with `tracing`
unless replaced. Reports of internal bugs go straight to stderr.
