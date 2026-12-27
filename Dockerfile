# syntax=docker/dockerfile:1

# =============================================================================
# Stage 0: BuildKit cross-compilation helpers
# =============================================================================
FROM --platform=$BUILDPLATFORM tonistiigi/xx:1.10.0 AS xx

# =============================================================================
# Stage 1: Cross-compile static pure-Rust musl binary natively on $BUILDPLATFORM
# =============================================================================
FROM --platform=$BUILDPLATFORM rust:1.100-alpine AS builder

COPY --from=xx / /
RUN apk add --no-cache clang lld musl-dev gcc file

WORKDIR /app

# Install target-arch musl sysroot/CRT for $TARGETPLATFORM (linux/amd64, linux/arm64)
ARG TARGETPLATFORM
RUN xx-apk add --no-cache musl-dev gcc

# Pre-build and cache crate dependencies in a dedicated BuildKit/GHA-cached layer,
# then clean ONLY the dummy `cwa-telegram-ingest` crate fingerprint so `COPY src` always compiles.
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src \
    && echo 'fn main() {}' > src/main.rs \
    && xx-cargo build --release --locked \
    && xx-cargo clean --release --package cwa-telegram-ingest \
    && rm -rf src

# Build actual application binary for $TARGETPLATFORM and verify target ELF architecture
COPY src ./src
RUN xx-cargo build --release --locked \
    && cp "/app/target/$(xx-cargo --print-target-triple)/release/cwa-telegram-ingest" /usr/local/bin/cwa-telegram-ingest \
    && xx-verify /usr/local/bin/cwa-telegram-ingest \
    && ls -lh /usr/local/bin/cwa-telegram-ingest

# =============================================================================
# Stage 2: Minimal target-arch runtime image (~22 MB, <10 MB idle RAM)
# =============================================================================
FROM alpine:3.25

RUN apk add --no-cache ca-certificates tzdata \
    && addgroup -g 1000 appgroup \
    && adduser -D -u 1000 -G appgroup appuser \
    && mkdir -p /data/staging /data/ingest /data/cwa-book-ingest \
    && chown -R 1000:1000 /data

COPY --from=builder /usr/local/bin/cwa-telegram-ingest /usr/local/bin/cwa-telegram-ingest

ENV STAGING_DIR=/data/staging \
    INGEST_DIR=/data/ingest \
    UMASK=002 \
    RUST_LOG=cwa_telegram_ingest=info,teloxide=warn

# Overridden cleanly by `user: "${PUID}:${PGID}"` in docker-compose.yml on Synology NAS
USER 1000:1000

HEALTHCHECK --interval=60s --timeout=5s --start-period=15s --retries=3 \
    CMD ["/usr/local/bin/cwa-telegram-ingest", "--healthcheck"]

ENTRYPOINT ["/usr/local/bin/cwa-telegram-ingest"]
