# Build stage
FROM docker.io/library/rust:1.98.0-trixie@sha256:620dbcd124499c59e2406d3741574b5c5838cf9eb9656f0c3a03948f79b02959 AS builder

WORKDIR /usr/src/flaredb

# Install build dependencies for rdkafka (cmake + libssl)
RUN apt-get update && apt-get install -y --no-install-recommends cmake libssl-dev pkg-config ca-certificates python3 binutils && rm -rf /var/lib/apt/lists/*

ARG IMAGE_TAG=unknown
ENV FLAREDB_IMAGE_TAG=${IMAGE_TAG}

COPY . .
# iceberg-rust is git-pinned (Cargo.toml rev b4c73df); force the git-CLI fetcher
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

EXPOSE 8099 8815

USER 10001:10001
ENTRYPOINT ["/usr/local/bin/flaredb"]
