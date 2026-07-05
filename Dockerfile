# syntax=docker/dockerfile:1

# ---- Builder ----
FROM rust:1.95-slim AS builder
WORKDIR /app

# System deps for building (rustls uses ring; no OpenSSL needed).
RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Cache dependencies first.
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
RUN cargo build --release -p arrowlog-node

# ---- Runtime ----
FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -u 10001 -r -s /usr/sbin/nologin arrowlog

WORKDIR /app
COPY --from=builder /app/target/release/arrowlog-node /usr/local/bin/arrowlog-node

USER 10001
EXPOSE 8080
ENV ARROWLOG_HOST=0.0.0.0 ARROWLOG_PORT=8080 ARROWLOG_LOG_JSON=1
ENTRYPOINT ["arrowlog-node"]
CMD ["serve"]
