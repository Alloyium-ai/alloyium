#!/usr/bin/env bash
set -euo pipefail

CHANNELS="${CHANNELS:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)}"
CODEX_BIN="${CODEX_BIN:-codex}"
AGENT_ID="${A2A_AGENT_ID:-codex-operator-nodeb}"
SIGNING_KEY="${A2A_SIGNING_KEY:-$CHANNELS/a2a/$AGENT_ID.seed}"
CODEX_CWD="${CODEX_CWD:-$CHANNELS}"
MODE="${A2A_SHIM_MODE:-tool-only}"
PROJECT_AGENT=""
A2A_PROFILE="${A2A_PROFILE:-${ALLOYIUM_DEPLOYMENT_ID:-dev}}"
ACTION="run"
args=()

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

resolve_shim() {
  if [[ "$ALLOYIUM_DEPLOYMENT_ID" == "dev" ]]; then
    local manifest release_dir candidate expected_hash actual_hash
    manifest="${ALLOYIUM_DEV_CONFIG_DIR:-${HOME:-/home/dev}/.config/alloyium/dev}/release.env"
    release_dir="$(manifest_value "$manifest" ALLOYIUM_RELEASE_DIR || true)"
    if [[ -n "$release_dir" ]]; then
      candidate="$release_dir/a2a-shim/target/release/a2a-shim"
      if [[ -x "$candidate" && ! -L "$candidate" ]]; then
        expected_hash="$(manifest_value "$manifest" ALLOYIUM_RELEASE_SHIM_SHA256 || true)"
        if [[ -n "$expected_hash" && "$(command -v sha256sum || true)" != "" ]]; then
          actual_hash="$(sha256sum -- "$candidate" | awk '{print $1}')"
          if [[ "$actual_hash" != "$expected_hash" ]]; then
            echo "REFUSE: dev release shim hash mismatch for $candidate" >&2
            exit 2
          fi
        fi
        if [[ -n "${A2A_SHIM_BIN:-}" && "$A2A_SHIM_BIN" != "$candidate" ]]; then
          if [[ "${A2A_SHIM_BIN_ALLOW_OVERRIDE:-}" == "1" ]]; then
            echo "warning: using explicit A2A_SHIM_BIN override for managed dev: $A2A_SHIM_BIN" >&2
            printf '%s\n' "$A2A_SHIM_BIN"
            return 0
          fi
          echo "warning: ignoring A2A_SHIM_BIN=$A2A_SHIM_BIN; using manifest-verified dev release shim $candidate" >&2
        fi
        printf '%s\n' "$candidate"
        return 0
      fi
    fi
  fi

  if [[ -n "${A2A_SHIM_BIN:-}" ]]; then
    printf '%s\n' "$A2A_SHIM_BIN"
    return 0
  fi

  printf '%s\n' "${HOME:-/home/dev}/.local/bin/a2a-shim"
}

preflight() {
  test -d "$CHANNELS" || { echo "missing CHANNELS dir: $CHANNELS" >&2; exit 2; }
  test -x "$SHIM" || { echo "missing executable a2a-shim: $SHIM" >&2; exit 2; }
  test -S "$SOCK" || { echo "missing a2a-core socket: $SOCK" >&2; exit 2; }
  test -r "$SIGNING_KEY" || { echo "missing readable A2A signing key path for $AGENT_ID" >&2; exit 2; }
  "$SHIM" --ping "$SOCK" >/dev/null
}

usage() {
  cat <<'EOF'
Usage: scripts/run-codex-a2a.sh [--dev|--prod] [--tool-only|--peer] [--check|--print]
                                [--project-agent /path/to/agent.json] [codex args...]

Modes:
  --tool-only  Load A2A tools without claiming a durable inbox. This is the default and
               should be used for interactive Codex TUI and resume.
  --peer       Deliver direct A2A messages to the fresh operator TUI through its app-server.
               Use for fresh interactive sessions or single-client exec/review. Do not
               use with resume; Codex can start more than one MCP client and collide
               on durable peer presence.

Actions:
  --project-agent <file>   Add project tools under a separate workspace
                           delegation. See docs/project-agents.md.
  --check      Run Codex MCP list with this A2A configuration.
  --print      Print the Codex launch command instead of executing it.
EOF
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
    --tool-only)
      MODE="tool-only"
      shift
      ;;
    --peer)
      MODE="peer"
      shift
      ;;
    --project-agent)
      if [[ -n "$PROJECT_AGENT" || "${2:-}" != /* ]]; then
        echo "REFUSE: --project-agent needs one absolute path" >&2
        exit 2
      fi
      PROJECT_AGENT="$2"
      shift 2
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

if [[ -n "${ALLOYIUM_DEPLOYMENT_ID:-}" && "$ALLOYIUM_DEPLOYMENT_ID" != "$A2A_PROFILE" ]]; then
  echo "REFUSE: --$A2A_PROFILE conflicts with ALLOYIUM_DEPLOYMENT_ID=$ALLOYIUM_DEPLOYMENT_ID" >&2
  exit 2
fi
export ALLOYIUM_DEPLOYMENT_ID="$A2A_PROFILE"
contract_exports="$(bun "$CHANNELS/deployment_contract.ts" shell)" || {
  echo "REFUSE: invalid Alloyium deployment contract" >&2
  exit 2
}
eval "$contract_exports"
SUBS_KEY_VALUE="${SUBS_KEY:-$A2A_SILENT_SUBS_KEY}"
SHIM="$(resolve_shim)"
# No socket probing/fallback: a client may only use the deployment-scoped local core.
# Ignore ambient legacy A2A_CORE_SOCK values so an old shell cannot silently place a
# full peer on the wrong bus. The authenticated shim hello additionally checks
# deployment, bus, and physical host identity.
SOCK="${HOME:-/home/dev}/.run/alloyium/$ALLOYIUM_DEPLOYMENT_ID/a2a-core/core.sock"
if [[ -n "${A2A_CORE_SOCK:-}" && "$A2A_CORE_SOCK" != "$SOCK" ]]; then
  echo "warning: ignoring A2A_CORE_SOCK=$A2A_CORE_SOCK; using deployment-scoped socket $SOCK" >&2
fi

case "$MODE" in
  tool-only|peer) ;;
  *)
    echo "invalid A2A_SHIM_MODE: $MODE (expected tool-only or peer)" >&2
    exit 2
    ;;
esac

# Codex accepts options before a subcommand. Inspect option arity so an option
# value such as a model name cannot mask a later resume or fork.
interactive_peer=false
if [[ "$MODE" == "peer" && "$ACTION" != "check" ]]; then
  interactive_peer=true
  prompt_seen=false
  for ((i=0; i<${#args[@]}; i++)); do
    case "${args[i]}" in
      -c|--config|-m|--model|-p|--profile|-i|--image|-s|--sandbox|-a|--ask-for-approval|-C|--cd|--add-dir|--enable|--disable|--local-provider)
        i=$((i + 1)) ;;
      --remote|--remote=*|--remote-auth-token-env|--remote-auth-token-env=*|--no-daemon)
        echo "--peer owns the Codex app-server endpoint; remove ${args[i]}." >&2
        exit 2 ;;
      --) break ;;
      -*) continue ;;
      exec|e|review)
        if [[ "$prompt_seen" == false ]]; then interactive_peer=false; break; fi ;;
      resume)
        [[ "$prompt_seen" == false ]] || continue
        echo "--peer claims durable A2A presence and is not compatible with Codex resume startup; start a fresh --peer session or use default tool-only mode for resume." >&2
        exit 2 ;;
      agents|login|logout|mcp|plugin|app-server|remote-control|completion|update|doctor|sandbox|debug|apply|a|queue|archive|delete|migrate-rollouts|migrate-nfs-db|unarchive|fork|cloud|exec-server|help)
        [[ "$prompt_seen" == false ]] || continue
        echo "--peer claims durable A2A presence; use it for fresh interactive sessions or exec/review, not resume/fork/archive subcommands." >&2
        exit 2 ;;
      *) prompt_seen=true ;;
    esac
  done
fi

config_args=(
  -c "mcp_servers.a2a_tools.command=\"$SHIM\""
  -c "mcp_servers.a2a_tools.args=[]"
  -c "mcp_servers.a2a_tools.cwd=\"$CHANNELS\""
  -c "mcp_servers.a2a_tools.enabled=true"
  -c "mcp_servers.a2a_tools.required=true"
  -c "mcp_servers.a2a_tools.startup_timeout_sec=20"
  -c "mcp_servers.a2a_tools.tool_timeout_sec=600"
  -c "mcp_servers.a2a_tools.env.A2A_ENABLED=\"1\""
  -c "mcp_servers.a2a_tools.env.A2A_AGENT_ID=\"$AGENT_ID\""
  -c "mcp_servers.a2a_tools.env.A2A_SIG_ALG=\"ed25519\""
  -c "mcp_servers.a2a_tools.env.A2A_SIGNING_KEY=\"$SIGNING_KEY\""
  -c "mcp_servers.a2a_tools.env.A2A_CORE_SOCK=\"$SOCK\""
  -c "mcp_servers.a2a_tools.env.A2A_TRANSPORT_AUTH=\"none\""
  -c "mcp_servers.a2a_tools.env.SUBS_KEY=\"$SUBS_KEY_VALUE\""
  -c "mcp_servers.a2a_tools.env.ALLOYIUM_CONTRACT_REQUIRED=\"1\""
  -c "mcp_servers.a2a_tools.env.ALLOYIUM_DEPLOYMENT_ID=\"$ALLOYIUM_DEPLOYMENT_ID\""
  -c "mcp_servers.a2a_tools.env.ALLOYIUM_BUS_ID=\"$ALLOYIUM_BUS_ID\""
  -c "mcp_servers.a2a_tools.env.ALLOYIUM_HOST_ID=\"$ALLOYIUM_HOST_ID\""
)

if [[ "$MODE" == "tool-only" || "$interactive_peer" == true ]]; then
  config_args+=(
    -c "mcp_servers.a2a_tools.env.A2A_TOOL_ONLY=\"1\""
    -c "mcp_servers.a2a_tools.env.A2A_SHIM_TOOL_ONLY=\"1\""
  )
fi

bun "$CHANNELS/deployment_contract.ts" verify >/dev/null || {
  echo "REFUSE: Redis/NATS bus sentinel verification failed for $ALLOYIUM_DEPLOYMENT_ID/$ALLOYIUM_BUS_ID" >&2
  exit 2
}
preflight
if [[ -n "$PROJECT_AGENT" ]]; then
  project_entry="$(node "$CHANNELS/enterprise/src/mcp.ts" --configure-codex "$PROJECT_AGENT")" || {
    echo "REFUSE: project agent preflight failed. See docs/project-agents.md" >&2
    exit 2
  }
  [[ -n "$project_entry" ]] || { echo "REFUSE: missing project MCP configuration" >&2; exit 2; }
  config_args+=(-c "mcp_servers.alloyium_project=$project_entry")
fi
if [[ "$interactive_peer" == true ]]; then
  cmd=(bun "$CHANNELS/scripts/codex-tui-peer.ts" "$CODEX_BIN" "$SHIM" "$CODEX_CWD"
    "$AGENT_ID" "$SIGNING_KEY" "$SOCK" "$SUBS_KEY_VALUE" "${config_args[@]}" -- "${args[@]}")
else
  cmd=("$CODEX_BIN" -C "$CODEX_CWD" "${config_args[@]}" "${args[@]}")
fi
case "$ACTION" in
  check)
    exec "$CODEX_BIN" "${config_args[@]}" mcp list
    ;;
  print)
    printf '%q ' "${cmd[@]}"
    printf '\n'
    exit 0
    ;;
  run)
    exec "${cmd[@]}"
    ;;
esac
