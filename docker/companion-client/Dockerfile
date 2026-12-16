FROM oven/bun@sha256:9dba1a1b43ce28c9d7931bfc4eb00feb63b0114720a0277a8f939ae4dfc9db6f
USER root
RUN apt-get update -qq && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
ARG COMPANION_SOURCE_SHA
ARG COMPANION_MANIFEST_SHA256
ARG COMPANION_CORE_IMAGE
LABEL org.opencontainers.image.revision=$COMPANION_SOURCE_SHA \
      ai.alloyium.companion.install-manifest-sha256=$COMPANION_MANIFEST_SHA256 \
      ai.alloyium.companion.core-image=$COMPANION_CORE_IMAGE
ENV COMPANION_PACKAGE_DIR=/opt/alloyium/companion/$COMPANION_SOURCE_SHA
COPY --chown=0:0 payload/ /opt/alloyium/companion/$COMPANION_SOURCE_SHA/
RUN find /opt/alloyium/companion -type d -exec chmod 555 {} + \
    && find "$COMPANION_PACKAGE_DIR" -type f -exec chmod 444 {} + \
    && chmod 555 "$COMPANION_PACKAGE_DIR"/bin/* \
    && "$COMPANION_PACKAGE_DIR/bin/companion" verify-payload "$COMPANION_PACKAGE_DIR" "$COMPANION_MANIFEST_SHA256"
COPY --chown=0:0 entrypoint.sh /usr/local/bin/companion-entrypoint
RUN chmod 555 /usr/local/bin/companion-entrypoint
USER 1000:1000
ENTRYPOINT ["/usr/local/bin/companion-entrypoint"]
