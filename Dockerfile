# Build stage
FROM rust:1.87-bookworm AS builder

WORKDIR /usr/src/flaredb

# Install build dependencies for rdkafka (cmake + libssl)
RUN apt-get update && apt-get install -y cmake libssl-dev pkg-config && rm -rf /var/lib/apt/lists/*

# Copy manifests first for better caching
COPY Cargo.toml Cargo.lock ./

# Create a dummy main to cache dependencies
RUN mkdir src && echo "fn main() {}" > src/main.rs && mkdir -p src/bin && echo "fn main() {}" > src/bin/clickgen.rs
RUN cargo build --release || true
RUN rm -rf src

# Copy actual source and build
COPY src/ src/
RUN touch src/main.rs && cargo build --release

# Runtime stage
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y ca-certificates libssl3 && rm -rf /var/lib/apt/lists/* \
    && groupadd --system flaredb && useradd --system --gid flaredb flaredb \
    && mkdir -p /data /config && chown flaredb:flaredb /data

COPY --from=builder /usr/src/flaredb/target/release/rust-olap /usr/local/bin/flaredb

EXPOSE 8099 8815

USER flaredb
ENTRYPOINT ["flaredb"]
