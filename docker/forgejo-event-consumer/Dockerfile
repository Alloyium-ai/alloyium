# Forgejo event consumer image (scripts/forgejo-event-consumer.ts). Build context: the repository root.
# Stage 1 bundles the consumer and signed A2A sender into one file; stage 2 holds only
# that file. Both stages use the digest-pinned Bun image of the CI workflows (oven/bun:1.3.14-debian).
FROM oven/bun@sha256:9dba1a1b43ce28c9d7931bfc4eb00feb63b0114720a0277a8f939ae4dfc9db6f AS build
WORKDIR /src
COPY package.json bun.lock ./
RUN bun install --frozen-lockfile --production --ignore-scripts
COPY src src
COPY deployment_contract.ts runtime_paths.ts ./
COPY portable/settings.ts portable/
COPY config/forgejo_event_consumer_settings.schema.json config/
COPY config/pm-access-parity.dev.json config/
COPY scripts/forgejo-event-consumer.ts scripts/
RUN bun build scripts/forgejo-event-consumer.ts --target=bun --outfile=/out/forgejo-event-consumer.js

FROM oven/bun@sha256:9dba1a1b43ce28c9d7931bfc4eb00feb63b0114720a0277a8f939ae4dfc9db6f
# The root filesystem is read-only at run time: no transpiler cache, and HOME is the tmp volume.
# The base image's working directory belongs to uid 1000; /app is root-owned and readable by all.
ENV BUN_RUNTIME_TRANSPILER_CACHE_PATH=0 HOME=/tmp
WORKDIR /app
COPY --from=build --chown=0:0 --chmod=0444 /out/forgejo-event-consumer.js /app/forgejo-event-consumer.js
USER 65532:65532
ENTRYPOINT ["bun", "/app/forgejo-event-consumer.js"]
