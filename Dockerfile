# Build stage
FROM docker.io/library/rust:latest AS builder

WORKDIR /usr/src/flaredb

# Install build dependencies for rdkafka (cmake + libssl)
RUN apt-get update && apt-get install -y cmake libssl-dev pkg-config && rm -rf /var/lib/apt/lists/*

ARG IMAGE_TAG=unknown
ENV FLAREDB_IMAGE_TAG=${IMAGE_TAG}

COPY . .
# iceberg-rust is git-pinned (Cargo.toml rev b4c73df); force the git-CLI fetcher
# so the dependency resolves reliably inside the build (matches the host build).
RUN CARGO_NET_GIT_FETCH_WITH_CLI=true FLAREDB_IMAGE_TAG=${IMAGE_TAG} cargo build --release --bin rust-olap

# Runtime stage — must match builder's glibc (rust:latest → Debian trixie)
FROM debian:trixie-slim

RUN apt-get update && apt-get install -y ca-certificates libssl3t64 && rm -rf /var/lib/apt/lists/* \
    && groupadd --system flaredb && useradd --system --gid flaredb flaredb \
    && mkdir -p /data /config && chown flaredb:flaredb /data

COPY --from=builder /usr/src/flaredb/target/release/rust-olap /usr/local/bin/flaredb

# Cap glibc malloc arenas. The default (8 × CPU cores) lets the seal path's
# Iceberg-write allocation churn (Parquet encode + opendal S3 multipart upload,
# spread across many tokio/rayon threads) scatter freed buffers across dozens of
# per-thread arenas that glibc never returns to the OS — process RSS then grows
# ~linearly with rows ingested (~1.4 GB/M on wide tables) until OOM. Capping to a
# small arena count forces reuse and holds RSS flat (~2 GB regardless of row
# count). Pure-Rust constraint rules out jemalloc/mimalloc (C FFI), which would
# otherwise be the standard database fix.
ENV MALLOC_ARENA_MAX=2

EXPOSE 8099 8815

USER flaredb
ENTRYPOINT ["flaredb"]
