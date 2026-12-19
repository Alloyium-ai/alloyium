#!/usr/bin/env bash
# Run an interactive host Claude Code session as a first-class Alloyium A2A peer.
#
# This is the Claude twin of scripts/run-codex-a2a.sh. Both put an operator-owned
# CLI session on the managed dev bus through the manifest-pinned a2a-shim and the
# deployment-scoped local a2a-core; neither creates a managed fleet worker.
#
# Two deliberate differences from the Codex script:
#
#   1. Channel (push) mode, never tool-only. Codex polls, so it runs the shim with
#      A2A_TOOL_ONLY=1. Claude consumes notifications/claude/channel, so the shim
#      must own the durable session and push inbound A2A traffic into the live
#      session (a2a-shim/src/config.rs, a2a_core.ts hasOwningSession). Tool-only is
#      pinned OFF below so an ambient A2A_TOOL_ONLY in the operator shell cannot
#      silently downgrade the peer to a mute poller.
#   2. The shim is addressed through a generated --mcp-config file rather than
#      Codex's inline -c flags. The MCP server name is `alloyium` and the launch
#      line keeps --dangerously-load-development-channels server:alloyium, both
#      binding per docs/specs/2026-06-19-claude-a2a-shim-cutover-parity-contract.md.
#
# `claude -p` and claude_gateway.ts are banned from this path by that same spec.
set -euo pipefail

CHANNELS="${CHANNELS:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)}"
CLAUDE_BIN="${CLAUDE_BIN:-claude}"
CLAUDE_CWD="${CLAUDE_CWD:-$CHANNELS}"
CLAUDE_EFFORT="${CLAUDE_EFFORT:-xhigh}"
# Self-learning block appended to the Claude system prompt. A missing default
# file launches without it and warns; an explicit unreadable file refuses; an
# empty value (CLAUDE_APPEND_SYSTEM_PROMPT_FILE=) launches without it.
CLAUDE_APPEND_SYSTEM_PROMPT_DEFAULT="${HOME:-/home/dev}/.claude/agent-blocks/self-learning-claude-subagent-i1.md"
CLAUDE_APPEND_SYSTEM_PROMPT_FILE="${CLAUDE_APPEND_SYSTEM_PROMPT_FILE-$CLAUDE_APPEND_SYSTEM_PROMPT_DEFAULT}"
A2A_PROFILE="${A2A_PROFILE:-${ALLOYIUM_DEPLOYMENT_ID:-dev}}"
AGENT_ID="${A2A_AGENT_ID:-}"
STRICT_MCP=1
PROJECT_AGENT=""
ACTION="run"
args=()

refuse() {
  printf 'REFUSE: %s\n' "$1" >&2
  exit 2
}

usage() {
  cat <<'EOF'
Usage: scripts/run-claude-a2a.sh [--dev|--prod] [--agent-id <id>]
                                 [--project-agent /path/to/agent.json]
                                 [--no-strict-mcp-config] [--check|--print]
                                 [claude args...]

Starts an interactive Claude Code session that is a full A2A peer: the shared
a2a-core tool surface (A2A send/recv, brain, Kai, vault, taskboard, Forgejo,
launcher) plus normal host filesystem access, on the managed dev bus.

Identity:
  Defaults to claude-host-shim-<host>-1 for the physical host resolved by the
  deployment contract. --agent-id may select another ordinal on this host
  or a named peer provisioned in its seed store. The core verifies host identity.

Signing seed:
  Read from the managed seed store, $HOME/.config/alloyium/seeds/<id>.seed. A
  seed inside a repo checkout or branch worktree is never used. Verify an
  identity against the dev bus with:
    bun onboard.ts <id> --dev --transport none --dir "$HOME/.config/alloyium/seeds"
  Use only an identity provisioned for this host and deployment.

Options:
  --dev / --prod           Select the deployment profile (default: dev).
  --agent-id <id>          Peer identity for this host.
  --project-agent <file>   Add project tools under a separate workspace
                           delegation. See docs/project-agents.md.
  --no-strict-mcp-config   Also load ambient user/project MCP configs. The
                           default is --strict-mcp-config so `server:alloyium`
                           can only resolve to the shim configured here.
  --check                  Validate the full launch contract and write the MCP
                           config, then print the resolved wiring. Unlike the
                           Codex --check this does not start the shim beyond the
                           readiness ping, because a channel-mode session claims
                           durable presence for the identity.
  --print                  Print the Claude launch command instead of running it.

Environment:
  CLAUDE_APPEND_SYSTEM_PROMPT_FILE
                           File appended to the Claude system prompt (default:
                           ~/.claude/agent-blocks/self-learning-claude-subagent-i1.md).
                           Missing default = no append, with a warning.
                           Explicit unreadable file = refuse. Empty = no append.
EOF
}

# Read one KEY=value from a release-style manifest. Same reader as
# scripts/run-codex-a2a.sh: no sourcing, no symlinks, no shell expansion.
manifest_value() {
  local file="$1" wanted="$2" line key value
  [[ -r "$file" && -f "$file" && ! -L "$file" ]] || return 1
  while IFS= read -r line || [[ -n "$line" ]]; do
    case "$line" in ''|'#'*) continue ;; esac
    [[ "$line" =~ ^[A-Z][A-Z0-9_]*= ]] || continue
    key="${line%%=*}"
    value="${line#*=}"
    if [[ "$key" == "$wanted" ]]; then
      printf '%s\n' "$value"
      return 0
    fi
  done <"$file"
  return 1
}

# Resolve the shim from the pinned release only. run-codex-a2a.sh may fall back to
# the unpinned user-local shim copy when no managed release is configured; a Claude
# channel peer may not, because that copy is routinely stale relative to the bus
# protocol version.
resolve_shim() {
  local manifest release_dir release_commit candidate expected_hash actual_hash physical
  manifest="${ALLOYIUM_DEV_CONFIG_DIR:-${HOME:-/home/dev}/.config/alloyium/dev}/release.env"
  release_dir="$(manifest_value "$manifest" ALLOYIUM_RELEASE_DIR || true)"
  [[ -n "$release_dir" ]] || refuse "no ALLOYIUM_RELEASE_DIR in release manifest: $manifest"
  [[ "$release_dir" == /* ]] || refuse "ALLOYIUM_RELEASE_DIR must be absolute: $release_dir"
  case "/${release_dir,,}/" in
    */current/*|*/latest/*|*/stable/*)
      refuse "release directory contains a mutable current/latest/stable component: $release_dir"
      ;;
  esac
  physical="$(cd "$release_dir" 2>/dev/null && pwd -P)" || refuse "release directory is unavailable: $release_dir"
  [[ "$physical" == "$release_dir" ]] || refuse "release manifest may not select a symlinked directory: $release_dir"
  release_commit="$(manifest_value "$manifest" ALLOYIUM_RELEASE_COMMIT || true)"
  [[ "$release_commit" =~ ^[a-f0-9]{40}([a-f0-9]{24})?$ ]] || refuse "manifest commit is not a full Git SHA"
  [[ "$(basename -- "$release_dir")" == "$release_commit" ]] || refuse "release directory name does not match manifest commit"

  candidate="$release_dir/a2a-shim/target/release/a2a-shim"
  [[ -f "$candidate" && -x "$candidate" && ! -L "$candidate" ]] || refuse "release shim is not a regular executable: $candidate"
  expected_hash="$(manifest_value "$manifest" ALLOYIUM_RELEASE_SHIM_SHA256 || true)"
  [[ "$expected_hash" =~ ^[a-f0-9]{64}$ ]] || refuse "manifest shim hash is invalid"
  command -v sha256sum >/dev/null 2>&1 || refuse "sha256sum is required to verify the release shim"
  actual_hash="$(sha256sum -- "$candidate" | awk '{print $1}')"
  [[ "$actual_hash" == "$expected_hash" ]] || refuse "release shim hash does not match manifest: $candidate"

  if [[ -n "${A2A_SHIM_BIN:-}" && "$A2A_SHIM_BIN" != "$candidate" ]]; then
    echo "warning: ignoring A2A_SHIM_BIN=$A2A_SHIM_BIN; using manifest-verified dev release shim $candidate" >&2
  fi
  printf '%s\n' "$candidate"
}

# Every value interpolated into the generated MCP config must match this
# allowlist. Refusing beats escaping: no path, identity, or namespace token in
# this contract legitimately contains a JSON metacharacter. Assertions run in the
# parent shell, never inside the heredoc, so a refusal cannot be swallowed by a
# command substitution and leave a silently truncated config behind.
assert_json_safe() {
  local label="$1" value="$2"
  case "$value" in
    ''|*[!A-Za-z0-9._:/@+=-]*) refuse "unsafe or empty value for $label" ;;
  esac
}

write_mcp_config() {
  local tmp project_entry=""
  assert_json_safe A2A_SHIM_BIN "$SHIM"
  assert_json_safe A2A_AGENT_ID "$AGENT_ID"
  assert_json_safe A2A_SIGNING_KEY "$SIGNING_KEY"
  assert_json_safe A2A_CORE_SOCK "$SOCK"
  assert_json_safe SUBS_KEY "$SUBS_KEY_VALUE"
  assert_json_safe A2A_SHIM_DEBUG "$SHIM_DEBUG"
  assert_json_safe ALLOYIUM_DEPLOYMENT_ID "$ALLOYIUM_DEPLOYMENT_ID"
  assert_json_safe ALLOYIUM_BUS_ID "$ALLOYIUM_BUS_ID"
  assert_json_safe ALLOYIUM_HOST_ID "$ALLOYIUM_HOST_ID"

  if [[ -n "$PROJECT_AGENT" ]]; then
    project_entry="$(node "$CHANNELS/enterprise/src/mcp.ts" --configure-claude "$PROJECT_AGENT")" ||
      refuse "project agent preflight failed. See docs/project-agents.md"
    [[ -n "$project_entry" ]] || refuse "missing project MCP configuration"
    project_entry=', "alloyium_project": '"$project_entry"
  fi

  install -d -m 700 -- "$STATE_DIR"
  tmp="$(mktemp -- "$MCP_CONFIG.XXXXXX")"
  # Shim-mode MCP env is deliberately narrow (parity contract section 5): identity,
  # seed, socket, advisory subs key, and the deployment contract the shim itself
  # enforces. NATS/Redis/brain/Kai/launcher endpoints belong to the per-host core
  # and are never handed to the shim. The namespace block is exported into the
  # session process env instead (see the deployment_contract eval below), so the
  # peer and anything it spawns share one namespace authority.
  cat >"$tmp" <<JSON
{
  "mcpServers": {
    "alloyium": {
      "command": "$SHIM",
      "args": [],
      "env": {
        "A2A_AGENT_ID": "$AGENT_ID",
        "A2A_SIG_ALG": "ed25519",
        "A2A_SIGNING_KEY": "$SIGNING_KEY",
        "A2A_CORE_SOCK": "$SOCK",
        "SUBS_KEY": "$SUBS_KEY_VALUE",
        "A2A_TOOL_ONLY": "0",
        "A2A_SHIM_TOOL_ONLY": "0",
        "A2A_SHIM_DEBUG": "$SHIM_DEBUG",
        "ALLOYIUM_CONTRACT_REQUIRED": "1",
        "ALLOYIUM_DEPLOYMENT_ID": "$ALLOYIUM_DEPLOYMENT_ID",
        "ALLOYIUM_BUS_ID": "$ALLOYIUM_BUS_ID",
        "ALLOYIUM_HOST_ID": "$ALLOYIUM_HOST_ID"
      }
    }$project_entry
  }
}
JSON
  chmod 600 -- "$tmp"
  mv -f -- "$tmp" "$MCP_CONFIG"
}

# Cheapest and most local checks first, so the common operator errors (an
# unmigrated seed, a missing CLI) surface before any bus round trip.
preflight() {
  test -d "$CHANNELS" || refuse "missing CHANNELS dir: $CHANNELS"
  test -d "$CLAUDE_CWD" || refuse "missing Claude working directory: $CLAUDE_CWD"
  command -v "$CLAUDE_BIN" >/dev/null 2>&1 || refuse "Claude CLI not found on PATH: $CLAUDE_BIN"

  # The managed seed store is the only accepted source of signing material. A seed
  # left in a branch worktree or repo checkout is mutable, is visible to every
  # agent working in that tree, and is never used here.
  [[ -f "$SIGNING_KEY" && ! -L "$SIGNING_KEY" ]] || refuse "$(printf '%s\n%s\n%s\n%s' \
    "managed signing seed missing for $AGENT_ID: $SIGNING_KEY" \
    "  Install the existing identity seed and pubkey into the managed store (mode" \
    "  600), then verify the identity against the dev bus:" \
    "    bun \"$CHANNELS/onboard.ts\" $AGENT_ID --dev --transport none --dir \"$SEED_DIR\"")"
  [[ "$(stat -c '%a' -- "$SIGNING_KEY")" == 600 ]] || refuse "signing seed mode must be 600: $SIGNING_KEY"
  [[ "$(stat -c '%u' -- "$SIGNING_KEY")" == "$(id -u)" ]] || refuse "signing seed must be owned by the session user: $SIGNING_KEY"
  test -s "$SIGNING_KEY" || refuse "signing seed is empty: $SIGNING_KEY"

  test -x "$SHIM" || refuse "missing executable a2a-shim: $SHIM"
  test -S "$SOCK" || refuse "missing a2a-core socket: $SOCK"
  "$SHIM" --ping "$SOCK" >/dev/null || refuse "a2a-core is not answering a framed CTRL ping at $SOCK"
}

while (($#)); do
  case "$1" in
    --dev)
      A2A_PROFILE="dev"
      shift
      ;;
    --prod)
      A2A_PROFILE="prod"
      shift
      ;;
    --agent-id)
      AGENT_ID="${2:?--agent-id requires a value}"
      shift 2
      ;;
    --project-agent)
      [[ -z "$PROJECT_AGENT" && "${2:-}" == /* ]] || refuse "--project-agent needs one absolute path"
      PROJECT_AGENT="$2"
      shift 2
      ;;
    --no-strict-mcp-config)
      STRICT_MCP=0
      shift
      ;;
    --check)
      ACTION="check"
      shift
      ;;
    --print)
      ACTION="print"
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    --)
      shift
      args+=("$@")
      break
      ;;
    *)
      args+=("$1")
      shift
      ;;
  esac
done

case "$CLAUDE_EFFORT" in
  low|medium|high|xhigh|max) ;;
  *) refuse "invalid CLAUDE_EFFORT: $CLAUDE_EFFORT (expected low, medium, high, xhigh, or max)" ;;
esac

if [[ -n "$CLAUDE_APPEND_SYSTEM_PROMPT_FILE" && ( ! -f "$CLAUDE_APPEND_SYSTEM_PROMPT_FILE" || ! -r "$CLAUDE_APPEND_SYSTEM_PROMPT_FILE" ) ]]; then
  if [[ "$CLAUDE_APPEND_SYSTEM_PROMPT_FILE" == "$CLAUDE_APPEND_SYSTEM_PROMPT_DEFAULT" ]]; then
    echo "warning: no self-learning block at $CLAUDE_APPEND_SYSTEM_PROMPT_FILE; launching without an appended system prompt" >&2
    CLAUDE_APPEND_SYSTEM_PROMPT_FILE=""
  else
    refuse "$(printf '%s\n%s' \
      "append system prompt file is not readable: $CLAUDE_APPEND_SYSTEM_PROMPT_FILE" \
      "  Set CLAUDE_APPEND_SYSTEM_PROMPT_FILE= to launch without it.")"
  fi
fi

SHIM_DEBUG="${A2A_SHIM_DEBUG:-0}"
case "$SHIM_DEBUG" in
  0|1) ;;
  *) refuse "invalid A2A_SHIM_DEBUG: $SHIM_DEBUG (expected 0 or 1)" ;;
esac

# A truthy A2A_TOOL_ONLY inherited from the operator shell would reach the shim
# through the normal process environment and mute channel delivery. Clear it here
# and pin it off in the generated MCP env; both layers are deliberate.
for tool_only_var in A2A_TOOL_ONLY A2A_SHIM_TOOL_ONLY; do
  if [[ -n "${!tool_only_var:-}" ]]; then
    echo "warning: clearing ambient $tool_only_var=${!tool_only_var}; a Claude A2A peer runs in channel mode" >&2
    unset "$tool_only_var"
  fi
done

if [[ -n "${ALLOYIUM_DEPLOYMENT_ID:-}" && "$ALLOYIUM_DEPLOYMENT_ID" != "$A2A_PROFILE" ]]; then
  refuse "--$A2A_PROFILE conflicts with ALLOYIUM_DEPLOYMENT_ID=$ALLOYIUM_DEPLOYMENT_ID"
fi
export ALLOYIUM_DEPLOYMENT_ID="$A2A_PROFILE"
# Export the complete namespace/endpoint block from the single contract authority.
# A hand-copied subset silently leaves the peer, its hooks, and anything it spawns
# on the default alloyium:* namespace while it looks healthy.
contract_exports="$(bun "$CHANNELS/deployment_contract.ts" shell)" || {
  refuse "invalid Alloyium deployment contract"
}
eval "$contract_exports"

SUBS_KEY_VALUE="${SUBS_KEY:-$A2A_SILENT_SUBS_KEY}"
AGENT_ID="${AGENT_ID:-claude-host-shim-$ALLOYIUM_HOST_ID-1}"
[[ "$AGENT_ID" =~ ^[a-z0-9-]{1,64}$ ]] || refuse "invalid agent id: $AGENT_ID"
AGENT_ID_PREFIX="claude-host-shim-$ALLOYIUM_HOST_ID-"
if [[ "$AGENT_ID" == claude-host-shim-* ]]; then
  [[ "$AGENT_ID" == "$AGENT_ID_PREFIX"* ]] || refuse "$(printf '%s\n%s' \
    "agent id $AGENT_ID is not an identity of this host ($ALLOYIUM_HOST_ID)" \
    "  Expected ${AGENT_ID_PREFIX}<n>; run the peer on the host that owns the seed.")"
  [[ "${AGENT_ID#"$AGENT_ID_PREFIX"}" =~ ^[1-9][0-9]{0,2}$ ]] || refuse "agent id ordinal must be a positive integer: $AGENT_ID"
fi

SHIM="$(resolve_shim)"
# No socket probing/fallback: a client may only use the deployment-scoped local
# core. Ignore ambient legacy A2A_CORE_SOCK values so an old shell cannot silently
# place a full peer on the wrong bus. The authenticated shim hello additionally
# checks deployment, bus, and physical host identity.
SOCK="${HOME:-/home/dev}/.run/alloyium/$ALLOYIUM_DEPLOYMENT_ID/a2a-core/core.sock"
if [[ -n "${A2A_CORE_SOCK:-}" && "$A2A_CORE_SOCK" != "$SOCK" ]]; then
  echo "warning: ignoring A2A_CORE_SOCK=$A2A_CORE_SOCK; using deployment-scoped socket $SOCK" >&2
fi

SEED_DIR="${ALLOYIUM_SEED_DIR:-${HOME:-/home/dev}/.config/alloyium/seeds}"
SIGNING_KEY="$SEED_DIR/$AGENT_ID.seed"
if [[ -n "${A2A_SIGNING_KEY:-}" && "$A2A_SIGNING_KEY" != "$SIGNING_KEY" ]]; then
  echo "warning: ignoring A2A_SIGNING_KEY=$A2A_SIGNING_KEY; using managed seed store $SIGNING_KEY" >&2
fi

STATE_DIR="${ALLOYIUM_STATE_DIR:-${XDG_STATE_HOME:-${HOME:-/home/dev}/.local/state}/alloyium}/$AGENT_ID"
MCP_CONFIG="$STATE_DIR/claude-a2a-mcp.json"
if [[ -n "$PROJECT_AGENT" ]]; then
  # A later --check, --print, or launch for another assignment must not
  # reconfigure a Claude session that still references its own MCP file.
  project_hash="$(printf '%s' "$PROJECT_AGENT" | sha256sum | awk '{print $1}')"
  MCP_CONFIG="$STATE_DIR/claude-a2a-project-$project_hash.json"
fi

preflight
bun "$CHANNELS/deployment_contract.ts" verify >/dev/null || {
  refuse "Redis/NATS bus sentinel verification failed for $ALLOYIUM_DEPLOYMENT_ID/$ALLOYIUM_BUS_ID"
}
write_mcp_config

claude_args=(
  --name "$AGENT_ID"
  --effort "$CLAUDE_EFFORT"
  --mcp-config "$MCP_CONFIG"
)
# server:alloyium must resolve to the shim configured above and nothing else. A
# stale ambient `alloyium` entry, or the repository .mcp.json webhook bridge,
# would otherwise be able to claim this identity's presence a second time.
if ((STRICT_MCP)); then
  claude_args+=(--strict-mcp-config)
fi
claude_args+=(
  --dangerously-load-development-channels server:alloyium
)
if [[ -n "$CLAUDE_APPEND_SYSTEM_PROMPT_FILE" ]]; then
  claude_args+=(--append-system-prompt "$(<"$CLAUDE_APPEND_SYSTEM_PROMPT_FILE")")
fi

case "$ACTION" in
  check)
    printf 'agent_id=%s deployment=%s bus=%s host=%s\n' \
      "$AGENT_ID" "$ALLOYIUM_DEPLOYMENT_ID" "$ALLOYIUM_BUS_ID" "$ALLOYIUM_HOST_ID"
    printf 'shim=%s\ncore_sock=%s\nsigning_key=%s\nmcp_config=%s\nmode=channel\n' \
      "$SHIM" "$SOCK" "$SIGNING_KEY" "$MCP_CONFIG"
    exit 0
    ;;
  print)
    printf 'cd %q && exec ' "$CLAUDE_CWD"
    printf '%q ' "$CLAUDE_BIN" "${claude_args[@]}" "${args[@]}"
    printf '\n'
    exit 0
    ;;
  run)
    cd "$CLAUDE_CWD"
    exec "$CLAUDE_BIN" "${claude_args[@]}" "${args[@]}"
    ;;
esac
