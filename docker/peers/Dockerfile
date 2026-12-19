# An inference-only peer needs no browser, Docker socket or host tooling.
FROM oven/bun:1.3.14-debian@sha256:9dba1a1b43ce28c9d7931bfc4eb00feb63b0114720a0277a8f939ae4dfc9db6f AS base
USER root
ENV HOME=/home/bun DISABLE_AUTOUPDATER=1
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates nodejs npm \
 && rm -rf /var/lib/apt/lists/* \
 && install -d -m 0700 -o bun -g bun /var/lib/alloyium /home/bun \
 && chown bun:bun /app
COPY --chown=bun:bun package.json bun.lock ./
USER bun
RUN bun install --frozen-lockfile --ignore-scripts
COPY --chown=bun:bun . .

FROM base AS codex
USER root
ARG CODEX_CLI_VERSION=0.179.0
RUN sh scripts/install-npm-parser.sh && sh scripts/install-codex-cli.sh
USER bun
RUN codex --version

FROM base AS claude
USER root
RUN npm install -g @anthropic-ai/claude-code@2.1.353
USER bun
RUN claude --version
