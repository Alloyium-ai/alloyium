#!/bin/sh
set -eu

# Thin entrypoint. The gateway authenticates with the user's OWN codex/model credentials
# provided at runtime (mount ~/.codex via CODEX_HOST_HOME, ~/.ssh via CODEX_SSH_DIR).
# Nothing is baked into the image and no internal git remote is configured.

# The canonical boot wrapper hydrates signed settings before provider selection.
# Defer directly for every deployment flag spelling, including unmanaged startup.
case "${2:-}" in
  codex_gateway_boot.ts|*/codex_gateway_boot.ts) exec "$@" ;;
esac

# Local-model routing: resolve the committed endpoint preference order to one live endpoint and
# export it before the gateway starts. The selector exits 3 when every configured endpoint is
# unreachable; `set -eu` then aborts the container rather than letting the gateway start on the
# hosted OpenAI provider whose credits are gone.
#
# Run unconditionally. "Is routing requested?" is decided in ONE place, src/codex/local_model_routing.ts,
# and the selector applies it: with routing off it prints nothing and exits 0, so this is a no-op.
# A shell copy of that predicate drifted from the TypeScript one and matched only the literal 1,
# so an enabled spelling the TypeScript accepts skipped selection and left the gateway to throw
# its fail-closed error at import.
#
# Launcher-spawned workers arrive with CODEX_LOCAL_MODEL_* already set (the launcher probes at
# launch time), so selection is skipped when one is already present.
if [ -z "${CODEX_LOCAL_MODEL_ID:-}" ]; then
  _sel="$(bun run /app/scripts/select-local-model.ts)"
  eval "$_sel"
  unset _sel
fi

exec "$@"
