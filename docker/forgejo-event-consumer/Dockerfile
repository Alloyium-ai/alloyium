# Forgejo event consumer image (scripts/forgejo-event-consumer.ts). Build context: the repository root.
# Stage 1 bundles the consumer and signed A2A sender into one file; stage 2 holds only
# that file. Both stages use the digest-pinned Bun image of the CI workflows (oven/bun:1.3.14-debian).
FROM oven/bun@sha256:9dba1a1b43ce28c9d7931bfc4eb00feb63b0114720a0277a8f939ae4dfc9db6f AS build
WORKDIR /src
COPY package.json bun.lock ./
RUN bun install --frozen-lockfile --production --ignore-scripts
COPY forgejo_event_consumer_config.ts forgejo_event_consumer_handler.ts forgejo_event_consumer_jetstream.ts forgejo_event_consumer_reload.ts forgejo_event_consumer_settings.schema.json ./
COPY forgejo_event_trust.ts forgejo_review_state.ts forgejo_review_trigger.ts forgejo_verdict_delivery.ts forgejo_verdict_handler.ts oneshot_review_intake.ts taskboard_event_core.ts ./
COPY a2a-channel.ts a2a_inbox_store.ts agent_profile_refs.ts bus_self_heal.ts nats-channel.ts output_transport.ts peer_protocol.ts peer_roster.ts ./
COPY companion_evidence_config.ts codex_model_policy.ts codex_thinking_levels.ts deployment_contract.ts event_loop_hold.ts git_commit.ts ./
COPY operator_voice_config.ts operator_voice_plane.ts pm_identity.ts process_incarnation.ts redis_client.ts secret_patterns.ts tunnel_abort.ts ./
COPY live_config_bootstrap.ts public_local_paths.ts public_local_stack.ts public_peer_runtime.ts public_verification_history.ts ./
COPY runtime_config_consumer.ts runtime_config_import_credentials.ts runtime_config_import_error.ts runtime_config_import_walk.ts runtime_config_plane.ts ./
COPY runtime_config_projection.ts runtime_config_source_observation.ts runtime_config_transport.ts runtime_config_trust.ts ./
COPY worker_lifecycle.ts worker_recovery_policy.ts worker_reply_routes.ts worker_runtime_config.ts ./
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
