# Base images are digest-pinned (rust:1-slim-bookworm and oven/bun:1.3.14-debian, resolved
# 2026-10-12). The bun digest is the BUN_IMAGE that the CI workflows use.
FROM rust@sha256:2c3a22f0a5533ea2dd5a16627bc841228151faa2d4de2644ac9987e4a2f1f2fa AS a2a-shim-builder

WORKDIR /src/a2a-shim
COPY a2a-shim/Cargo.toml a2a-shim/Cargo.lock ./
COPY a2a-shim/src ./src
RUN cargo build --release --locked

FROM oven/bun@sha256:9dba1a1b43ce28c9d7931bfc4eb00feb63b0114720a0277a8f939ae4dfc9db6f

USER root
ENV DEBIAN_FRONTEND=noninteractive
ENV HOME=/home/bun
ENV PLAYWRIGHT_BROWSERS_PATH=/ms-playwright
# CODEX_CLI_VERSION is the exact Codex CLI release to install (ticket 12624) and the only Codex CLI
# build argument. It must be a literal version. CI resolves the newest stable release once and
# passes it here, so the ENV and the LABEL name the installed CLI. A build without the argument (a
# local `docker compose build`) makes scripts/install-codex-cli.sh resolve the newest stable release
# with the same selector and install that exact version; it never installs a dist-tag. A failed
# lookup stops the build. There is no version gate (operator decision 2026-10-12).
# The npm package and registry come only from config/codex-cli.json (ticket 12692).
# The Debian npm is only a bootstrap: scripts/install-npm-parser.sh installs the npm that config
# `npm_parser` pins and checks it and its bundled parser before the CLI install (SA review 6469).
# No npm version is written in this file.
# WARNING: a build argument must never carry a credential. Docker records build arguments in the
# image history.
ARG CODEX_CLI_VERSION
ARG CODEX_THINKING_LEVELS=xhigh,max,ultra
COPY config/codex-cli.json /opt/alloyium/codex-cli/config/codex-cli.json
COPY src/codex/codex_cli_version.ts /opt/alloyium/codex-cli/src/codex/codex_cli_version.ts
COPY scripts/codex-cli-version.ts scripts/install-npm-parser.sh scripts/install-codex-cli.sh /opt/alloyium/codex-cli/scripts/
RUN apt-get update \
  && apt-get install -y --no-install-recommends \
    bash \
    ca-certificates \
    curl \
    git \
    nodejs \
    npm \
    openssh-client \
    procps \
    redis-tools \
  && sh /opt/alloyium/codex-cli/scripts/install-npm-parser.sh \
  && sh /opt/alloyium/codex-cli/scripts/install-codex-cli.sh \
  && rm -rf /opt/alloyium/codex-cli \
  && npm cache clean --force \
  && rm -rf /var/lib/apt/lists/*
# The ENV and the LABEL follow the install, so the install reads the build argument and not this
# ENV. Docker takes ENV and LABEL values from the Dockerfile and the build arguments only, never from
# RUN output, so a version that the install resolves cannot reach them. With no build argument they
# read `unknown`, never an empty value, and the build log line
# `codex-cli install: ... version=<exact>` names the installed release (ticket 12685).
ENV CODEX_CLI_VERSION=${CODEX_CLI_VERSION:-unknown}
LABEL ai.alloyium.codex.cli_version="${CODEX_CLI_VERSION:-unknown}" \
      ai.alloyium.codex.thinking_levels="${CODEX_THINKING_LEVELS}"

# There is deliberately NO build-time catalog/model gate here (#11659 / comment 7188). The removed
# check ran `codex debug models --bundled` and failed the build unless the default model appeared
# with the declared efforts. That is a model-name gate in the deploy path: it made the image
# unbuildable for any model the bundled catalog did not list yet, which is
# exactly the coupling this ticket removes. The CLI or the provider rejects an unknown model at
# runtime, and its error is passed through.

# Remap the baked `bun` user to the host uid/gid (build args; default 1000 = no-op).
ARG CC_UID=1000
ARG CC_GID=1000
COPY docker/lib/uidremap.sh /usr/local/sbin/uidremap
RUN sh /usr/local/sbin/uidremap

WORKDIR /app
RUN mkdir -p /ms-playwright \
  && chown -R bun:bun /app /ms-playwright
COPY --from=a2a-shim-builder /src/a2a-shim/target/release/a2a-shim /usr/local/bin/a2a-shim

COPY --chown=bun:bun package.json bun.lock ./
USER bun
RUN bun install --frozen-lockfile
USER root
RUN bunx playwright install-deps chromium \
  && rm -rf /var/lib/apt/lists/*
USER bun
# Retry the ~175MB Chromium download (cdn.playwright.dev) — a large external fetch that can
# fail transiently on a constrained CI runner; retry with backoff so it self-heals.
RUN n=1; until bunx playwright install chromium; do \
      if [ "$n" -ge 4 ]; then echo "playwright chromium download failed after $n attempts" >&2; exit 1; fi; \
      echo "playwright download attempt $n failed; retrying in $((n*10))s" >&2; sleep "$((n*10))"; n=$((n+1)); \
    done

COPY --chown=bun:bun . .
# No baked credentials: the gateway uses the user's own codex/model auth + SSH keys mounted at
# runtime (see compose CODEX_HOST_HOME / CODEX_SSH_DIR). Mark mounted repos as git-safe so codex
# can run git in them without ownership warnings.
RUN git config --global --add safe.directory '*'
COPY --chown=bun:bun docker/gateway-codex/entrypoint.sh /usr/local/bin/codex-gw-entrypoint
COPY --chown=bun:bun docker/gateway-codex/a2a-shim-tool-only.sh /usr/local/bin/a2a-shim-tool-only
RUN chmod 755 /usr/local/bin/codex-gw-entrypoint /usr/local/bin/a2a-shim-tool-only

ENTRYPOINT ["codex-gw-entrypoint"]
CMD ["bun", "codex_gateway_boot.ts"]
