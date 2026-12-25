# syntax=docker/dockerfile:1

# ---- 阶段 1：构建 Web 中后台静态产物 ----
FROM node:26-slim AS web-builder

WORKDIR /app/web

RUN npm install -g pnpm@12

COPY web/package.json web/pnpm-lock.yaml web/pnpm-workspace.yaml ./
RUN --mount=type=cache,target=/root/.local/share/pnpm/store \
    pnpm install --frozen-lockfile

COPY web ./
RUN pnpm build

# ---- 阶段 2：纯 Rust 单二进制构建（自动内嵌 web/dist，基于 protox 无需系统 protoc） ----
FROM rust:1-bookworm AS builder

WORKDIR /app

COPY Cargo.toml Cargo.lock* ./
COPY crates ./crates
COPY proto ./proto
COPY --from=web-builder /app/web/dist ./web/dist

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/app/target \
    cargo build --release --bin larkport \
    && strip /app/target/release/larkport \
    && cp /app/target/release/larkport /usr/local/bin/larkport

# ---- 阶段 3：最小化非 root 运行时 ----
FROM debian:bookworm-slim AS runtime

LABEL org.opencontainers.image.title="LarkPort" \
      org.opencontainers.image.description="面向通用 AI Agent 的个人飞书 / Lark 双向通信端口（含内嵌多账号 Web 控制台）" \
      org.opencontainers.image.source="https://github.com/yexi-by/LarkPort" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0"

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 larkport \
    && useradd --system --uid 10001 --gid larkport --home-dir /data --shell /usr/sbin/nologin larkport \
    && mkdir -p /data \
    && chown -R larkport:larkport /data

COPY --from=builder --chmod=0755 /usr/local/bin/larkport /usr/local/bin/larkport

USER larkport
WORKDIR /data

ENV RUST_LOG=info

VOLUME ["/data"]
EXPOSE 8787

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["/usr/local/bin/larkport", "health", "--url", "http://127.0.0.1:8787"]

ENTRYPOINT ["/usr/local/bin/larkport"]
CMD ["serve", "--config", "/data/server.toml"]
