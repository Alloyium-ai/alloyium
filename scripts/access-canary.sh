#!/usr/bin/env bash
# ============================================================================
# access-canary.sh — thin wrapper around scripts/access-canary.ts (#10718).
#
# fleet-preflight.sh CHECK 7 calls this with `--gate` so a deploy is not "green"
# until the LIVE access canary passes. Also runnable by a human / on-host agent:
#
#   scripts/access-canary.sh --gate                 # fleet gate (all identities+roles)
#   scripts/access-canary.sh --self-test            # this identity, LIVE issuer round-trip
#   scripts/access-canary.sh --role code-reviewer   # launched-worker role canary
#
# Read-only + non-destructive. Passes the LIVE policy to the canary when the caller
# provides one (POLICY_FILE env), so the gate judges what the fleet actually enforces.
# Degrades LIVE issuer/git probes to NA (never a false FAIL) when a signing key / Redis
# / Forgejo creds are absent — the decision layer still gates.
# ============================================================================
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BUN_BIN="${BUN_BIN:-bun}"
CANARY_TS="$SCRIPT_DIR/access-canary.ts"

MODE="self-test"
EXTRA=()
for a in "$@"; do
  case "$a" in
    --gate)      MODE="gate" ;;
    --self-test) MODE="self-test" ;;
    --role)      MODE="role-canary" ;;   # followed by the role name (passed through)
    *)           EXTRA+=("$a") ;;
  esac
done

ARGS=("$MODE")
[ -n "${POLICY_FILE:-}" ]      && ARGS+=(--policy-file "$POLICY_FILE")
[ -n "${FORGEJO_REPO_URL:-}" ] && ARGS+=(--repo-url "$FORGEJO_REPO_URL")
# The gate exercises a real Forgejo read when the caller opts in (creds available).
[ "${CANARY_EXERCISE_GIT:-0}" = "1" ] && ARGS+=(--exercise-git)
ARGS+=("${EXTRA[@]}")

exec "$BUN_BIN" "$CANARY_TS" "${ARGS[@]}"
