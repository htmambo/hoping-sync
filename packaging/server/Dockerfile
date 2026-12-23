# Multi-arch build (buildx --platform linux/amd64,linux/arm64):
# Each platform compiles natively inside its own rust:alpine image; binary is static musl.
FROM rust:1-alpine AS builder
ENV CARGO_PROFILE_RELEASE_STRIP=symbols
RUN apk add --no-cache build-base musl-dev perl make
WORKDIR /src

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY agent ./agent
COPY src ./src
COPY ui ./ui
COPY icons ./icons
COPY build.rs tauri.conf.json ./

RUN cargo build --release --locked -p hoping-sync-server --bin hoping-sync-server

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /src/target/release/hoping-sync-server /usr/local/bin/hoping-sync-server
COPY --chmod=755 packaging/server/docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh

ENV HOPING_SYNC_DATA_DIR=/data \
    HOPING_SYNC_LISTEN=0.0.0.0:8443
VOLUME ["/data"]
EXPOSE 8443/tcp

ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
CMD ["serve"]
