# Stage 1: Build embedded React/TypeScript Web UI
FROM node:24-slim AS web-builder
WORKDIR /src/web
COPY web/package.json ./
RUN npm install
COPY web/ ./
RUN npm run typecheck && npm run build

# Stage 2: Build homedrive-server Rust release binary
FROM rust:1-slim-bookworm AS rust-builder
WORKDIR /src
RUN apt-get update && apt-get install -y --no-install-recommends pkg-config && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY --from=web-builder /src/web/dist ./web/dist
RUN cargo build --release -p homedrive-server

# Stage 3: Minimal runtime image
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/*
COPY --from=rust-builder /src/target/release/homedrive-server /usr/local/bin/homedrive-server

ENV HOMEDRIVE_DATA_DIR=/data \
    HOMEDRIVE_CLUSTER=home-drive \
    HOMEDRIVE_NODE_NAME=homedrive-server \
    HOMEDRIVE_UI_PORT=8385 \
    HOMEDRIVE_QUIC_PORT=22000

VOLUME ["/data"]
EXPOSE 8385/tcp 22000/udp

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD curl -sf "http://127.0.0.1:${HOMEDRIVE_UI_PORT:-8385}/api/info" >/dev/null || exit 1

ENTRYPOINT ["/usr/local/bin/homedrive-server"]
