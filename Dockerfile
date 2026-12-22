# Shared build toolchain: keep the planner, dependencies and application identical.
FROM docker.io/library/rust:1.98.0-trixie@sha256:620dbcd124499c59e2406d3741574b5c5838cf9eb9656f0c3a03948f79b02959 AS chef

WORKDIR /usr/src/flaredb

# Install build dependencies for rdkafka (cmake + libssl)
RUN apt-get update && apt-get install -y --no-install-recommends cmake libssl-dev pkg-config ca-certificates python3 binutils && rm -rf /var/lib/apt/lists/*

RUN cargo install cargo-chef --version 0.1.73 --locked

FROM chef AS planner
COPY . .
RUN CARGO_NET_GIT_FETCH_WITH_CLI=true cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
COPY --from=planner /usr/src/flaredb/recipe.json recipe.json
# These patched path dependencies are outside the application workspace, so chef
# does not include their source in its recipe. Compile the real vendor sources;
# changes to them (or the native-header workaround) must invalidate this layer.
COPY vendor/ vendor/
COPY .cargo/ .cargo/
RUN CARGO_NET_GIT_FETCH_WITH_CLI=true cargo chef cook --locked --release --bin rust-olap --recipe-path recipe.json \
    && cargo clean --release --package rust-olap

COPY . .
# Restore exact manifests, lockfile and sources after cooking the dummy package.
# The application artifacts were removed above, so only real source can ship.
# Keep image metadata after dependency compilation: changing a tag reuses it.
ARG IMAGE_TAG=unknown
ENV FLAREDB_IMAGE_TAG=${IMAGE_TAG}
# iceberg-rust is git-pinned; force the git-CLI fetcher
# so the dependency resolves reliably inside the build (matches the host build).
RUN CARGO_NET_GIT_FETCH_WITH_CLI=true FLAREDB_IMAGE_TAG=${IMAGE_TAG} cargo build --locked --release --bin rust-olap

# Collect the native GNU/glibc closure in the exact environment that built it.
# TARGETARCH is supplied by BuildKit/Podman for native amd64 and arm64 builds.
ARG TARGETARCH
RUN python3 scripts/package-runtime.py target/release/rust-olap /runtime-rootfs \
    --target-arch "${TARGETARCH}" \
    && chown 10001:10001 /runtime-rootfs/data /runtime-rootfs/config \
    && mkdir /runtime-writable \
    && mv /runtime-rootfs/data /runtime-rootfs/config /runtime-writable/

FROM scratch

COPY --from=builder /runtime-rootfs/ /
# Copy data/config as child directories so their 0750 metadata is retained.
# Empty-directory COPY to /data itself does not reliably retain mode/ownership.
COPY --from=builder --chown=10001:10001 /runtime-writable/ /

ENV SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt \
    HOME=/tmp \
    TMPDIR=/tmp

# Cap glibc malloc arenas. The default (8 × CPU cores) lets the seal path's
# Iceberg-write allocation churn (Parquet encode + opendal S3 multipart upload,
# spread across many tokio/rayon threads) scatter freed buffers across dozens of
# per-thread arenas that glibc never returns to the OS — process RSS then grows
# ~linearly with rows ingested (~1.4 GB/M on wide tables) until OOM. Capping to a
# small arena count forces reuse and holds RSS flat (~2 GB regardless of row
# count). Pure-Rust constraint rules out jemalloc/mimalloc (C FFI), which would
# otherwise be the standard database fix.
ENV MALLOC_ARENA_MAX=2

# The HTTP address used when neither `--http` nor `--flight` is given, so
# `docker run` with no arguments serves HTTP.
ENV FLAREDB_DEFAULT_HTTP=0.0.0.0:8099

EXPOSE 8099 8815

USER 10001:10001
ENTRYPOINT ["/usr/local/bin/flaredb"]
