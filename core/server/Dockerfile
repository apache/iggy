# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

ARG RUST_VERSION=1.101
ARG ALPINE_VERSION=3.23
# Source stage of LICENSE-binary in `runtime-prebuilt`. CI test images set
# `license-skip`: they are never distributed, and cargo-about costs over a
# minute per build. The pre-merge third-party license job builds `license-gen`
# on its own, so it stays under test. Release images build `runtime`, which
# ignores this.
ARG LICENSE_STAGE=license-gen

# ── web UI bundle ────────────────────────────────────────────────────────────
# The server embeds the web UI. The bundle is WebAssembly, the same on every
# platform, and dx only ships glibc Linux builds, so it is built once on a
# Debian stage and copied into the Alpine builder. The tools are installed
# before the source is copied, so a source change does not download them
# again. The paths and cache ids match core/web_ui/Dockerfile, so both
# images share one warm cache. build-web-ui.sh clears the dx staging
# directory in that cache, so the target mount is locked.
FROM --platform=$BUILDPLATFORM rust:${RUST_VERSION}-slim-trixie AS web-ui
WORKDIR /build
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*
COPY Cargo.lock ./
COPY scripts/ci/install-dx.sh scripts/ci/
RUN ./scripts/ci/install-dx.sh /usr/local/bin
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry,id=web-ui-cargo-registry \
    --mount=type=cache,target=/usr/local/cargo/git,id=web-ui-cargo-git \
    --mount=type=cache,target=/build/target,id=web-ui-cargo-target,sharing=locked \
    NO_DOWNLOADS=1 ./scripts/build-web-ui.sh

# ── from-source path ─────────────────────────────────────────────────────────
FROM --platform=$BUILDPLATFORM rust:${RUST_VERSION}-alpine${ALPINE_VERSION} AS rust-alpine
WORKDIR /app

FROM --platform=$BUILDPLATFORM rust-alpine AS chef
RUN apk add --no-cache musl-dev pkgconfig && \
    cargo install cargo-chef --version '=0.1.79' --locked

FROM --platform=$BUILDPLATFORM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

FROM --platform=$BUILDPLATFORM chef AS builder
ARG PROFILE=release
ARG TARGETPLATFORM
ARG LIBC=musl
ARG IGGY_CI_BUILD
ENV IGGY_CI_BUILD=${IGGY_CI_BUILD}

RUN apk add --no-cache bash curl tar zig make autoconf automake libtool pkgconfig hwloc-dev xz-dev xz-static && \
    cargo install cargo-zigbuild --version '=0.23.2' --locked

COPY rust-toolchain.toml rust-toolchain.toml

RUN rustup target add \
    x86_64-unknown-linux-musl \
    aarch64-unknown-linux-musl \
    x86_64-unknown-linux-gnu \
    aarch64-unknown-linux-gnu

# Allow pkg-config to work in cross-compilation mode (needed for hwlocality-sys)
ENV PKG_CONFIG_ALLOW_CROSS=1

COPY --from=planner /app/recipe.json recipe.json

RUN --mount=type=cache,target=/usr/local/cargo/registry,id=cargo-registry-${TARGETPLATFORM}-${LIBC} \
    --mount=type=cache,target=/usr/local/cargo/git,id=cargo-git-${TARGETPLATFORM}-${LIBC} \
    --mount=type=cache,target=/app/target,id=cargo-target-${TARGETPLATFORM}-${LIBC} \
    case "$TARGETPLATFORM:$LIBC" in \
    "linux/amd64:musl")  RUST_TARGET="x86_64-unknown-linux-musl" ;; \
    "linux/arm64:musl")  RUST_TARGET="aarch64-unknown-linux-musl" ;; \
    "linux/amd64:glibc") RUST_TARGET="x86_64-unknown-linux-gnu"  ;; \
    "linux/arm64:glibc") RUST_TARGET="aarch64-unknown-linux-gnu" ;; \
    *) echo "Unsupported $TARGETPLATFORM/$LIBC" && exit 1 ;; \
    esac && \
    if [ "$PROFILE" = "debug" ]; then \
    cargo chef cook --recipe-path recipe.json --target ${RUST_TARGET} --zigbuild \
      -p server -p iggy-cli; \
    else \
    cargo chef cook --recipe-path recipe.json --target ${RUST_TARGET} --zigbuild --release \
      -p server -p iggy-cli; \
    fi

COPY . .

COPY --from=web-ui /build/core/web_ui/dist core/web_ui/dist

RUN --mount=type=cache,target=/usr/local/cargo/registry,id=cargo-registry-${TARGETPLATFORM}-${LIBC} \
    --mount=type=cache,target=/usr/local/cargo/git,id=cargo-git-${TARGETPLATFORM}-${LIBC} \
    --mount=type=cache,target=/app/target,id=cargo-target-${TARGETPLATFORM}-${LIBC} \
    case "$TARGETPLATFORM:$LIBC" in \
    "linux/amd64:musl")  RUST_TARGET="x86_64-unknown-linux-musl" ;; \
    "linux/arm64:musl")  RUST_TARGET="aarch64-unknown-linux-musl" ;; \
    "linux/amd64:glibc") RUST_TARGET="x86_64-unknown-linux-gnu"  ;; \
    "linux/arm64:glibc") RUST_TARGET="aarch64-unknown-linux-gnu" ;; \
    *) echo "Unsupported $TARGETPLATFORM/$LIBC" && exit 1 ;; \
    esac && \
    if [ "$PROFILE" = "debug" ]; then \
    cargo zigbuild --locked --target ${RUST_TARGET} --bin iggy-server --bin iggy && \
    cp /app/target/${RUST_TARGET}/debug/iggy-server /app/iggy-server && \
    cp /app/target/${RUST_TARGET}/debug/iggy /app/iggy; \
    else \
    cargo zigbuild --locked --target ${RUST_TARGET} --bin iggy-server --bin iggy --release && \
    cp /app/target/${RUST_TARGET}/release/iggy-server /app/iggy-server && \
    cp /app/target/${RUST_TARGET}/release/iggy /app/iggy; \
    fi

# Generate third-party license manifest. Required by ASF release policy:
# convenience binaries that statically link third-party code MUST include
# the full license text of every bundled crate inside the artifact.
RUN TARGET="$(uname -m)-unknown-linux-musl" && \
    curl -sSfL "https://github.com/EmbarkStudios/cargo-about/releases/download/0.9.0/cargo-about-0.9.0-${TARGET}.tar.gz" \
      | tar -xz -C /usr/local/bin --strip-components=1 "cargo-about-0.9.0-${TARGET}/cargo-about" && \
    ./scripts/ci/third-party-licenses.sh --generate \
      --manifest core/server/Cargo.toml \
      --manifest core/cli/Cargo.toml \
      --manifest core/web_ui/Cargo.toml \
      --output /app/LICENSE-binary

# ── prebuilt path (FAST) ──────────────────────────────────────────────────────
FROM debian:trixie-slim AS prebuilt
WORKDIR /out
ARG PREBUILT_IGGY_SERVER
ARG PREBUILT_IGGY_CLI
COPY ${PREBUILT_IGGY_SERVER} /out/iggy-server
COPY ${PREBUILT_IGGY_CLI}    /out/iggy
RUN chmod +x /out/iggy-server /out/iggy

# Generate LICENSE-binary for the prebuilt path. The prebuilt binaries are
# built externally from this same Cargo.lock, so the manifest accurately
# reflects what is statically linked into the image. iggy-server embeds
# the compiled web UI (see core/server/build.rs), so the manifest must
# also enumerate the web UI crates.
FROM --platform=$BUILDPLATFORM rust-alpine AS license-gen
RUN apk add --no-cache bash curl tar
COPY . .
RUN TARGET="$(uname -m)-unknown-linux-musl" && \
    curl -sSfL "https://github.com/EmbarkStudios/cargo-about/releases/download/0.9.0/cargo-about-0.9.0-${TARGET}.tar.gz" \
      | tar -xz -C /usr/local/bin --strip-components=1 "cargo-about-0.9.0-${TARGET}/cargo-about" && \
    ./scripts/ci/third-party-licenses.sh --generate \
      --manifest core/server/Cargo.toml \
      --manifest core/cli/Cargo.toml \
      --manifest core/web_ui/Cargo.toml \
      --output /app/LICENSE-binary

FROM debian:trixie-slim AS license-skip
RUN mkdir -p /app && \
    echo "Not generated: test image built with LICENSE_STAGE=license-skip." > /app/LICENSE-binary

FROM ${LICENSE_STAGE} AS license

# ── final images ──────────────────────────────────────────────────────────────
FROM debian:trixie-slim AS runtime-prebuilt
ARG TARGETPLATFORM
ARG PREBUILT_IGGY_SERVER
ARG PREBUILT_IGGY_CLI
WORKDIR /app
RUN apt-get update && apt-get install -y \
    ca-certificates \
    libhwloc-dev \
    libudev-dev \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*
COPY --from=prebuilt /out/iggy-server /usr/local/bin/iggy-server
COPY --from=prebuilt /out/iggy        /usr/local/bin/iggy
COPY --from=license /app/LICENSE-binary /usr/share/doc/iggy/LICENSE-binary
COPY LICENSE NOTICE /usr/share/doc/iggy/
RUN echo "═══════════════════════════════════════════════════════════════" && \
    echo "                   IGGY SERVER BUILD SUMMARY                   " && \
    echo "═══════════════════════════════════════════════════════════════" && \
    echo "Build Type:     PREBUILT BINARIES" && \
    echo "Platform:       ${TARGETPLATFORM:-linux/amd64}" && \
    echo "Source Path:    ${PREBUILT_IGGY_SERVER:-not specified}" && \
    echo "Binary Info:" && \
    (command -v file >/dev/null 2>&1 && file /usr/local/bin/iggy-server | sed 's/^/  /' || \
    echo "  $(ldd /usr/local/bin/iggy-server 2>&1 | head -1)") && \
    echo "Binary Size:" && \
    ls -lh /usr/local/bin/iggy-server /usr/local/bin/iggy | awk '{print "  " $9 ": " $5}' && \
    echo "Build Date:     $(date -u '+%Y-%m-%d %H:%M:%S UTC')" && \
    echo "Container Base: debian:trixie-slim" && \
    echo "═══════════════════════════════════════════════════════════════"
ENTRYPOINT ["iggy-server"]

FROM debian:trixie-slim AS runtime
ARG TARGETPLATFORM
ARG PROFILE=release
ARG LIBC=musl
WORKDIR /app
RUN apt-get update && apt-get install -y \
    ca-certificates \
    libhwloc15 \
    libudev1 \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/iggy-server /usr/local/bin/iggy-server
COPY --from=builder /app/iggy        /usr/local/bin/iggy
COPY --from=builder /app/LICENSE-binary /usr/share/doc/iggy/LICENSE-binary
COPY LICENSE NOTICE /usr/share/doc/iggy/
RUN echo "═══════════════════════════════════════════════════════════════" && \
    echo "                   IGGY SERVER BUILD SUMMARY                   " && \
    echo "═══════════════════════════════════════════════════════════════" && \
    echo "Build Type:     FROM SOURCE" && \
    echo "Platform:       ${TARGETPLATFORM:-linux/amd64}" && \
    echo "Profile:        ${PROFILE}" && \
    echo "Libc:           ${LIBC}" && \
    case "${TARGETPLATFORM:-linux/amd64}:${LIBC}" in \
    "linux/amd64:musl")  echo "Target:         x86_64-unknown-linux-musl" ;; \
    "linux/arm64:musl")  echo "Target:         aarch64-unknown-linux-musl" ;; \
    "linux/amd64:glibc") echo "Target:         x86_64-unknown-linux-gnu" ;; \
    "linux/arm64:glibc") echo "Target:         aarch64-unknown-linux-gnu" ;; \
    *) echo "Target:         unknown" ;; \
    esac && \
    echo "Binary Info:" && \
    (command -v file >/dev/null 2>&1 && file /usr/local/bin/iggy-server | sed 's/^/  /' || \
    echo "  $(ldd /usr/local/bin/iggy-server 2>&1 | head -1)") && \
    echo "Binary Size:" && \
    ls -lh /usr/local/bin/iggy-server /usr/local/bin/iggy | awk '{print "  " $9 ": " $5}' && \
    echo "Build Date:     $(date -u '+%Y-%m-%d %H:%M:%S UTC')" && \
    echo "═══════════════════════════════════════════════════════════════"
ENTRYPOINT ["iggy-server"]
