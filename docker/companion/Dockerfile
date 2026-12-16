# Build from the root of the public checkout. Extra trust roots, if needed at
# build time, are passed as a BuildKit secret and never copied into the image.
FROM rust:1-slim-bookworm@sha256:e7e97f5b70b6b2ddad4aa07a235d2cf56863618ea254483aebf9e93fbac6f3bc AS shim
WORKDIR /src/a2a-shim
COPY a2a-shim/Cargo.toml a2a-shim/Cargo.lock ./
COPY a2a-shim/src ./src
RUN --mount=type=secret,id=build_ca \
    if test -s /run/secrets/build_ca; then export CARGO_HTTP_CAINFO=/run/secrets/build_ca; fi && \
    cargo build --release --locked

FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016 AS upstream
WORKDIR /build
COPY config/companion-upstream-pin.json docker/companion/upstream.py ./
RUN --mount=type=secret,id=build_ca python3 upstream.py

FROM oven/bun:1.3.14-debian@sha256:9dba1a1b43ce28c9d7931bfc4eb00feb63b0114720a0277a8f939ae4dfc9db6f AS base
USER root
WORKDIR /app
COPY --from=upstream /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY package.json bun.lock ./
RUN --mount=type=secret,id=build_ca \
    if test -s /run/secrets/build_ca; then export NODE_EXTRA_CA_CERTS=/run/secrets/build_ca; fi && \
    bun install --frozen-lockfile --ignore-scripts && test -x /usr/bin/flock

# Only public source and build inputs. Do not bake any credentials or operator state.
FROM base AS source
COPY . .
RUN find . -path ./node_modules -prune -o -type d -exec chmod 755 {} + && \
    find . -path ./node_modules -prune -o -type f -exec chmod 644 {} +

FROM source AS package
ARG COMPANION_SOURCE_SHA
ENV COMPANION_PACKAGE_DIR=/opt/alloyium/companion/${COMPANION_SOURCE_SHA}
# The transport launches tunnel-stdio with a restricted PATH. Bind both scripts
# directly to the image's pinned Bun interpreter.
RUN --mount=from=upstream,source=/payload,target=/payload \
    --mount=from=shim,source=/src/a2a-shim/target/release/a2a-shim,target=/shim \
    --mount=from=shim,source=/usr/local/cargo/registry/src,target=/crates \
    set -eu; \
    mkdir -p "$COMPANION_PACKAGE_DIR"; \
    cp -r /payload/. "$COMPANION_PACKAGE_DIR"; \
    cp /shim "$COMPANION_PACKAGE_DIR/bin/a2a-shim"; \
    cp LICENSE LICENSE-DOCS NOTICE "$COMPANION_PACKAGE_DIR/licenses/"; \
    cp codex-protocol/LICENSE "$COMPANION_PACKAGE_DIR/licenses/LICENSE-codex-protocol"; \
    (cd /crates && find . -type f \( -iname 'license*' -o -iname 'notice*' -o -iname 'copying*' -o -iname 'copyright*' \) -print0 | \
        LC_ALL=C sort -z | tar --null --mtime=@0 --owner=0 --group=0 --numeric-owner \
        -czf "$COMPANION_PACKAGE_DIR/licenses/rust-notices.tar.gz" -T -); \
    tar --sort=name --mtime=@0 --owner=0 --group=0 --numeric-owner --exclude=node_modules \
        -czf "$COMPANION_PACKAGE_DIR/alloyium-source.tar.gz" .; \
    for entry in companion tunnel-stdio; do \
        target="$COMPANION_PACKAGE_DIR/bin/$entry"; \
        bun build "scripts/$entry.ts" --target=bun --outfile="$target"; \
        sed -i '1c#!/usr/local/bin/bun' "$target"; \
    done; \
    bun docker/companion/manifest.ts; \
    find /opt/alloyium -type d -exec chmod 555 {} +

FROM source
ARG COMPANION_SOURCE_SHA
ENV COMPANION_SOURCE_SHA=${COMPANION_SOURCE_SHA} \
    COMPANION_PACKAGE_DIR=/opt/alloyium/companion/${COMPANION_SOURCE_SHA}
LABEL org.opencontainers.image.revision=${COMPANION_SOURCE_SHA} \
      org.opencontainers.image.source="https://github.com/Alloyium-ai/alloyium"
COPY --from=package /opt/alloyium/ /opt/alloyium/
USER 1000:1000
RUN "$COMPANION_PACKAGE_DIR/bin/companion" verify-payload "$COMPANION_PACKAGE_DIR" "$(cat /opt/alloyium/manifest.sha256)" && \
    "$COMPANION_PACKAGE_DIR/bin/tunnel-stdio" --help
CMD ["bun", "scripts/companion.ts"]
