#!/usr/bin/env bash
# Mint (only when needed) and run one interactive Codex A2A identity.
#
# This is intentionally a thin operator convenience wrapper around a2a-mint.sh
# and run-codex-a2a.sh. Run it inside tmux when the session should survive a
# terminal disconnect. Each simultaneous --peer process must have a unique id.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
CHANNELS="${CHANNELS:-$(cd "$SCRIPT_DIR/.." && pwd -P)}"
IDENTITY_DIR="${A2A_IDENTITY_DIR:-${HOME:-/home/dev}/.config/alloyium/seeds}"
MINT_SCRIPT="${A2A_MINT_SCRIPT:-$CHANNELS/scripts/a2a-mint.sh}"
CODEX_RUNNER="${CODEX_A2A_RUNNER:-$CHANNELS/scripts/run-codex-a2a.sh}"
A2A_PROFILE="${A2A_PROFILE:-${ALLOYIUM_DEPLOYMENT_ID:-dev}}"
ROLE="${CODEX_AGENT_ROLE:-developer}"
BOOTSTRAP_FILE="${A2A_AGENT_BOOTSTRAP_PROMPT_FILE:-$CHANNELS/templates/codex-a2a-peer-bootstrap.md}"
BOOTSTRAP_ENABLED="${A2A_AGENT_BOOTSTRAP_ENABLED:-1}"
INITIAL_TASK=""
ROLE_EXPLICIT=0
MODE_ARG="--peer"
ACTION_ARG=""
CODEX_ARGS=()

refuse() {
  printf 'REFUSE: %s\n' "$1" >&2
  exit 2
}

usage() {
  cat <<'EOF'
Usage: scripts/run-codex-a2a-agent.sh <agent-id> [options] [-- codex args...]

Ensures <agent-id> has a local ed25519 identity in the managed seed store,
registers a new or locally recoverable identity on the selected bus, and then
execs Codex with the A2A tools. The default is --peer, so every simultaneous
session must use a different agent id.

Options:
  --dev / --prod       Deployment profile (default: dev; prod remains held).
  --role <role>        Role metadata used only when minting/repairing identity
                       metadata (default: developer).
  --peer               Own durable presence/inbox (default; fresh sessions).
  --tool-only          Tools only; required for Codex resume.
  --prompt <text>      Add an operator startup task after the A2A inbox
                       bootstrap prompt.
  --bootstrap-file <path>
                       Override the A2A operating-contract prompt template.
  --no-a2a-bootstrap   Do not inject/start the A2A inbox handling loop.
  --check              Check the resulting Codex MCP configuration, then exit.
  --print              Print the resulting Codex command, then exit.
  -h, --help           Show this help.

Examples:
  scripts/run-codex-a2a-agent.sh codex-user-02
  scripts/run-codex-a2a-agent.sh codex-review-03 --role code-reviewer
  scripts/run-codex-a2a-agent.sh codex-user-02 --prompt "Check the release status"
  scripts/run-codex-a2a-agent.sh codex-user-02 --tool-only -- resume --last

Run inside tmux:
  tmux new -s codex-user-02
  scripts/run-codex-a2a-agent.sh codex-user-02

The wrapper never rotates keys. A partial identity, a remotely claimed id with
no local key, or a local/registered public-key mismatch is refused.
EOF
}

[[ $# -gt 0 ]] || { usage >&2; exit 2; }
case "$1" in
  -h|--help) usage; exit 0 ;;
  -*) refuse "first argument must be <agent-id>" ;;
esac
AGENT_ID="$1"
shift

while (($#)); do
  case "$1" in
    --dev) A2A_PROFILE="dev"; shift ;;
    --prod) A2A_PROFILE="prod"; shift ;;
    --role)
      [[ $# -ge 2 ]] || refuse "--role requires a value"
      ROLE="$2"
      ROLE_EXPLICIT=1
      shift 2
      ;;
    --peer) MODE_ARG="--peer"; shift ;;
    --tool-only) MODE_ARG="--tool-only"; shift ;;
    --prompt)
      [[ $# -ge 2 ]] || refuse "--prompt requires a value"
      INITIAL_TASK="$2"
      shift 2
      ;;
    --bootstrap-file)
      [[ $# -ge 2 ]] || refuse "--bootstrap-file requires a value"
      BOOTSTRAP_FILE="$2"
      shift 2
      ;;
    --no-a2a-bootstrap) BOOTSTRAP_ENABLED=0; shift ;;
    --check) ACTION_ARG="--check"; shift ;;
    --print) ACTION_ARG="--print"; shift ;;
    -h|--help) usage; exit 0 ;;
    --)
      shift
      CODEX_ARGS+=("$@")
      break
      ;;
    *)
      # The first non-wrapper token begins the Codex CLI payload (for example,
      # `exec ...` or `resume --last`). Use `--` when the first Codex token is
      # also one of this wrapper's option names.
      CODEX_ARGS+=("$@")
      break
      ;;
  esac
done

[[ "$AGENT_ID" =~ ^[a-z0-9-]{1,64}$ ]] || refuse "invalid agent id '$AGENT_ID' (expected ^[a-z0-9-]{1,64}$)"
[[ "$ROLE" =~ ^[a-z0-9-]{1,64}$ ]] || refuse "invalid role '$ROLE' (expected ^[a-z0-9-]{1,64}$)"
case "$A2A_PROFILE" in
  dev|prod) ;;
  *) refuse "invalid deployment profile '$A2A_PROFILE' (expected dev or prod)" ;;
esac
case "$BOOTSTRAP_ENABLED" in
  0|1) ;;
  *) refuse "A2A_AGENT_BOOTSTRAP_ENABLED must be 0 or 1" ;;
esac

[[ -x "$MINT_SCRIPT" ]] || refuse "missing executable identity minter: $MINT_SCRIPT"
[[ -x "$CODEX_RUNNER" ]] || refuse "missing executable Codex A2A runner: $CODEX_RUNNER"
[[ -r "$CHANNELS/deployment_contract.ts" ]] || refuse "missing deployment contract: $CHANNELS/deployment_contract.ts"
command -v bun >/dev/null 2>&1 || refuse "bun is required"
command -v redis-cli >/dev/null 2>&1 || refuse "redis-cli is required"

bootstrap_active=0
if [[ "$MODE_ARG" == "--peer" && "$BOOTSTRAP_ENABLED" == 1 ]]; then
  bootstrap_active=1
  if [[ "$BOOTSTRAP_FILE" != /* ]]; then BOOTSTRAP_FILE="$CHANNELS/$BOOTSTRAP_FILE"; fi
  [[ -f "$BOOTSTRAP_FILE" && ! -L "$BOOTSTRAP_FILE" && -r "$BOOTSTRAP_FILE" ]] \
    || refuse "missing or unsafe A2A bootstrap prompt: $BOOTSTRAP_FILE"
  bootstrap_bytes="$(wc -c < "$BOOTSTRAP_FILE")"
  ((bootstrap_bytes > 0 && bootstrap_bytes <= 32768)) \
    || refuse "A2A bootstrap prompt must contain 1..32768 bytes: $BOOTSTRAP_FILE"
fi
if [[ -n "$INITIAL_TASK" ]]; then
  initial_task_bytes="$(printf '%s' "$INITIAL_TASK" | wc -c)"
  ((initial_task_bytes <= 16384)) || refuse "--prompt is limited to 16384 bytes"
  ((${#CODEX_ARGS[@]} == 0)) || refuse "--prompt cannot be combined with raw Codex arguments after --"
fi

if [[ -n "${ALLOYIUM_DEPLOYMENT_ID:-}" && "$ALLOYIUM_DEPLOYMENT_ID" != "$A2A_PROFILE" ]]; then
  refuse "--$A2A_PROFILE conflicts with ALLOYIUM_DEPLOYMENT_ID=$ALLOYIUM_DEPLOYMENT_ID"
fi
export ALLOYIUM_DEPLOYMENT_ID="$A2A_PROFILE"
contract_exports="$(bun "$CHANNELS/deployment_contract.ts" shell)" || refuse "invalid Alloyium deployment contract"
eval "$contract_exports"
[[ -n "${REDIS_URL:-}" ]] || refuse "deployment contract did not provide REDIS_URL"
[[ -n "${A2A_PUBKEY_KEY_PREFIX:-}" ]] || refuse "deployment contract did not provide A2A_PUBKEY_KEY_PREFIX"
bun "$CHANNELS/deployment_contract.ts" verify >/dev/null \
  || refuse "Redis/NATS bus sentinel verification failed for $ALLOYIUM_DEPLOYMENT_ID/$ALLOYIUM_BUS_ID"

if [[ -L "$IDENTITY_DIR" || ( -e "$IDENTITY_DIR" && ! -d "$IDENTITY_DIR" ) ]]; then
  refuse "identity store must be a real directory, not a file or symlink: $IDENTITY_DIR"
fi

SEED_FILE="$IDENTITY_DIR/$AGENT_ID.seed"
PUB_FILE="$IDENTITY_DIR/$AGENT_ID.pub"
ENV_FILE="$IDENTITY_DIR/$AGENT_ID.a2a.env"

redis_pubkey() {
  local value
  if ! value="$(redis-cli -u "$REDIS_URL" --raw GET "${A2A_PUBKEY_KEY_PREFIX}${AGENT_ID}" 2>/dev/null)"; then
    refuse "cannot read the $A2A_PROFILE pubkey registry"
  fi
  printf '%s' "$value"
}

identity_role() {
  [[ -r "$ENV_FILE" && -f "$ENV_FILE" && ! -L "$ENV_FILE" ]] || return 0
  awk -F= '$1 == "CODEX_AGENT_ROLE" { print $2; exit }' "$ENV_FILE"
}

validate_local_identity() {
  [[ -f "$SEED_FILE" && ! -L "$SEED_FILE" && -r "$SEED_FILE" && -s "$SEED_FILE" ]] \
    || refuse "missing or unsafe signing seed: $SEED_FILE"
  [[ -f "$PUB_FILE" && ! -L "$PUB_FILE" && -r "$PUB_FILE" && -s "$PUB_FILE" ]] \
    || refuse "missing or unsafe public key: $PUB_FILE"
  [[ "$(stat -c '%a' -- "$SEED_FILE")" == 600 ]] || refuse "signing seed mode must be 600: $SEED_FILE"
  [[ "$(stat -c '%u' -- "$SEED_FILE")" == "$(id -u)" ]] || refuse "signing seed must be owned by the session user: $SEED_FILE"
  if [[ -e "$ENV_FILE" ]]; then
    [[ -f "$ENV_FILE" && ! -L "$ENV_FILE" && -r "$ENV_FILE" ]] || refuse "unsafe identity environment file: $ENV_FILE"
    [[ "$(stat -c '%a' -- "$ENV_FILE")" == 600 ]] || refuse "identity environment mode must be 600: $ENV_FILE"
  fi
}

seed_exists=0
pub_exists=0
env_exists=0
[[ -e "$SEED_FILE" || -L "$SEED_FILE" ]] && seed_exists=1
[[ -e "$PUB_FILE" || -L "$PUB_FILE" ]] && pub_exists=1
[[ -e "$ENV_FILE" || -L "$ENV_FILE" ]] && env_exists=1

if ((seed_exists != pub_exists)); then
  refuse "partial identity for '$AGENT_ID': seed and public key must either both exist or both be absent"
fi
if ((!seed_exists && env_exists)); then
  refuse "partial identity for '$AGENT_ID': environment exists without seed/public key"
fi

registered_pub="$(redis_pubkey)"
needs_mint=0
mint_reason=""

if ((!seed_exists)); then
  [[ -z "$registered_pub" ]] || refuse "agent id '$AGENT_ID' is already registered but its private identity is not present locally; migrate the existing seed/pub or choose another id"
  needs_mint=1
  mint_reason="new identity"
else
  validate_local_identity
  local_pub="$(tr -d '\r\n' < "$PUB_FILE")"
  [[ -n "$local_pub" ]] || refuse "empty local public key: $PUB_FILE"
  if [[ -n "$registered_pub" && "$registered_pub" != "$local_pub" ]]; then
    refuse "agent id '$AGENT_ID' has a different public key in the $A2A_PROFILE registry; refusing rotation"
  fi
  existing_role="$(identity_role)"
  if ((ROLE_EXPLICIT)) && [[ -n "$existing_role" && "$existing_role" != "$ROLE" ]]; then
    refuse "agent id '$AGENT_ID' is already bound to role '$existing_role', not requested role '$ROLE'; choose another id"
  fi
  if [[ -z "$registered_pub" || ! -e "$ENV_FILE" ]]; then
    needs_mint=1
    mint_reason="repairing registration/metadata with the existing keypair"
    if [[ -n "$existing_role" ]]; then ROLE="$existing_role"; fi
  fi
fi

if ((needs_mint)); then
  printf '==> %s for %s\n' "$mint_reason" "$AGENT_ID"
  "$MINT_SCRIPT" "$AGENT_ID" "--$A2A_PROFILE" --role "$ROLE" --dir "$IDENTITY_DIR"
else
  printf '==> reusing identity %s (%s)\n' "$AGENT_ID" "$SEED_FILE"
fi

validate_local_identity
local_pub="$(tr -d '\r\n' < "$PUB_FILE")"
registered_pub="$(redis_pubkey)"
[[ -n "$registered_pub" ]] || refuse "identity '$AGENT_ID' was not registered on $A2A_PROFILE"
[[ "$registered_pub" == "$local_pub" ]] || refuse "local and registered public keys differ after identity setup"

if [[ -n "${A2A_AGENT_ID:-}" && "$A2A_AGENT_ID" != "$AGENT_ID" ]]; then
  printf 'warning: overriding ambient A2A_AGENT_ID=%s with %s\n' "$A2A_AGENT_ID" "$AGENT_ID" >&2
fi
if [[ -n "${A2A_SIGNING_KEY:-}" && "$A2A_SIGNING_KEY" != "$SEED_FILE" ]]; then
  printf 'warning: overriding ambient A2A_SIGNING_KEY=%s with managed seed %s\n' "$A2A_SIGNING_KEY" "$SEED_FILE" >&2
fi

export CHANNELS
export A2A_PROFILE
export A2A_AGENT_ID="$AGENT_ID"
export A2A_SIGNING_KEY="$SEED_FILE"

bootstrap_state="disabled"
if ((bootstrap_active)); then
  bootstrap_prompt="$(<"$BOOTSTRAP_FILE")"
  bootstrap_prompt="${bootstrap_prompt//\{\{AGENT_ID\}\}/$AGENT_ID}"
  bootstrap_toml="$(A2A_BOOTSTRAP_VALUE="$bootstrap_prompt" bun -e 'process.stdout.write(JSON.stringify(process.env.A2A_BOOTSTRAP_VALUE ?? ""))')" \
    || refuse "could not encode the A2A bootstrap prompt"
  CODEX_ARGS=(-c "developer_instructions=$bootstrap_toml" "${CODEX_ARGS[@]}")
  bootstrap_state="enabled"

  # With no caller-supplied Codex payload, start a turn immediately so this is
  # an operating inbox peer rather than a TUI waiting for its first keystroke.
  if ((${#CODEX_ARGS[@]} == 2)) && [[ "$ACTION_ARG" != "--check" ]]; then
    start_prompt="Start the A2A inbox service now. Process all unhandled backlog, then enter the bounded wait loop from your A2A operating contract. Keep checking, acknowledging, replying, and locally marking completed messages handled until the operator tells you to stop."
    if [[ -n "$INITIAL_TASK" ]]; then
      start_prompt+=$'\n\nAdditional operator startup task:\n'
      start_prompt+="$INITIAL_TASK"
    fi
    CODEX_ARGS+=("$start_prompt")
  fi
elif [[ -n "$INITIAL_TASK" && "$ACTION_ARG" != "--check" ]]; then
  CODEX_ARGS+=("$INITIAL_TASK")
fi

printf '==> launching Codex A2A agent %s mode=%s deployment=%s bootstrap=%s\n' \
  "$AGENT_ID" "${MODE_ARG#--}" "$A2A_PROFILE" "$bootstrap_state"
runner_args=("$MODE_ARG")
[[ -n "$ACTION_ARG" ]] && runner_args+=("$ACTION_ARG")
exec "$CODEX_RUNNER" "${runner_args[@]}" "${CODEX_ARGS[@]}"
