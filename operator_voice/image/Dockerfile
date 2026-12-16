FROM oven/bun@sha256:9dba1a1b43ce28c9d7931bfc4eb00feb63b0114720a0277a8f939ae4dfc9db6f
WORKDIR /app
COPY --chown=10001:10001 main.js /app/main.js
COPY --chown=10001:10001 deployment /app/deployment
COPY --chown=10001:10001 config /app/config
USER 10001:10001
# Role ABI: the renderer supplies private, disposable scratch for this path and UID.
ENV TMPDIR=/tmp
ENTRYPOINT []
CMD ["bun", "/app/main.js"]
