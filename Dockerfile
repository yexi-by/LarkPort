# syntax=docker/dockerfile:1

# ---- Stage 1: Pure-Rust build (uses protox, no system protoc required) ----
FROM rust:1-bookworm AS builder

WORKDIR /app

COPY Cargo.toml Cargo.lock* ./
COPY crates ./crates
COPY proto ./proto

RUN cargo build --release --bin larkport \
    && strip /app/target/release/larkport

# ---- Stage 2: Minimal non-root runtime ----
FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 larkport \
    && useradd --system --uid 10001 --gid larkport --home-dir /data --shell /usr/sbin/nologin larkport \
    && mkdir -p /data \
    && chown -R larkport:larkport /data

COPY --from=builder --chmod=0755 /app/target/release/larkport /usr/local/bin/larkport

USER larkport
WORKDIR /data

ENV RUST_LOG=info

VOLUME ["/data"]
EXPOSE 8787

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["/usr/local/bin/larkport", "health", "--url", "http://127.0.0.1:8787"]

ENTRYPOINT ["/usr/local/bin/larkport"]
CMD ["serve", "--config", "/data/server.toml"]
