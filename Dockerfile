# Build stage
FROM docker.io/library/rust:latest AS builder

WORKDIR /usr/src/flaredb

# Install build dependencies for rdkafka (cmake + libssl)
RUN apt-get update && apt-get install -y cmake libssl-dev pkg-config && rm -rf /var/lib/apt/lists/*

ARG IMAGE_TAG=unknown
ENV FLAREDB_IMAGE_TAG=${IMAGE_TAG}

COPY . .
RUN FLAREDB_IMAGE_TAG=${IMAGE_TAG} cargo build --release --bin rust-olap

# Runtime stage — must match builder's glibc (rust:latest → Debian trixie)
FROM debian:trixie-slim

RUN apt-get update && apt-get install -y ca-certificates libssl3t64 && rm -rf /var/lib/apt/lists/* \
    && groupadd --system flaredb && useradd --system --gid flaredb flaredb \
    && mkdir -p /data /config && chown flaredb:flaredb /data

COPY --from=builder /usr/src/flaredb/target/release/rust-olap /usr/local/bin/flaredb

EXPOSE 8099 8815

USER flaredb
ENTRYPOINT ["flaredb"]
