#!/usr/bin/env bash
# Mint a one-off agent's A2A identity. ONE-AND-DONE per agent-id — running a
# session is a separate step (scripts/run-claude-a2a.sh / scripts/run-codex-a2a.sh),
# so a session can be resumed without ever re-minting.
#
# What this produces under the identity dir (default ~/.config/alloyium/seeds):
#   <id>.seed     0600  ed25519 signing seed  (the agent's identity — never commit)
#   <id>.pub      0644  ed25519 public key    (also self-registered in Redis, NX-guarded)
#   <id>.a2a.env  0600  full deployment contract env + the role/profile block
#
# Idempotent: re-running reuses existing keys and re-verifies. --force rotates the
# keypair (and overwrites the Redis pubkey), which orphans anything holding the old key.
set -euo pipefail

CHANNELS="${CHANNELS:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)}"
IDENTITY_DIR="${A2A_IDENTITY_DIR:-${HOME:-/home/dev}/.config/alloyium/seeds}"
A2A_PROFILE="${A2A_PROFILE:-${ALLOYIUM_DEPLOYMENT_ID:-dev}}"
ROLE="${CODEX_AGENT_ROLE:-developer}"
FORCE=0
AGENT_ID=""

usage() {
  cat <<'EOF'
Usage: scripts/a2a-mint.sh <agent-id> [--dev|--prod] [--role <role>] [--dir <path>] [--force]

Mints the ed25519 identity a one-off agent needs to join the fleet, registers its
public key on the bus, and records the role/profile wiring. Run this ONCE per agent-id;
then start (and later resume) sessions with run-claude-a2a.sh / run-codex-a2a.sh.

  <agent-id>   ^[a-z0-9-]{1,64}$ — the id peers will address.
  --dev        Dev fleet: nodea bus + alloyium namespace. DEFAULT.
  --prod       nodeb bus + alloyium namespace. Held until go-live.
  --role       Role profile to bind (default: developer). Must exist under the
               release profile root; the SOUL is injected at session boot.
  --dir        Identity directory (default ~/.config/alloyium/seeds).
  --force      Rotate the keypair and overwrite the registered pubkey.

Examples:
  scripts/a2a-mint.sh scout-1
  scripts/a2a-mint.sh audit-bot-3 --role security-auditor
EOF
}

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

# The digest-pinned release's profile root — the same root the managed launcher and
# host units use, so a one-off resolves the identical SOUL bytes as a fleet agent.
resolve_profile_root() {
  local manifest release_dir
  manifest="${ALLOYIUM_DEV_CONFIG_DIR:-${HOME:-/home/dev}/.config/alloyium/$ALLOYIUM_DEPLOYMENT_ID}/release.env"
  release_dir="$(manifest_value "$manifest" ALLOYIUM_RELEASE_DIR || true)"
  [[ -n "$release_dir" && -d "$release_dir/agents" ]] && { printf '%s\n' "$release_dir/agents"; return 0; }
  [[ -d "$CHANNELS/agents" ]] && { printf '%s\n' "$CHANNELS/agents"; return 0; }
  return 1
}

while (($#)); do
  case "$1" in
    --dev) A2A_PROFILE="dev"; shift ;;
    --prod) A2A_PROFILE="prod"; shift ;;
    --role) ROLE="${2:?--role needs a value}"; shift 2 ;;
    --dir) IDENTITY_DIR="${2:?--dir needs a value}"; shift 2 ;;
    --force) FORCE=1; shift ;;
    -h|--help) usage; exit 0 ;;
    --) shift; break ;;
    -*) echo "unknown option $1" >&2; usage >&2; exit 2 ;;
    *)
      [[ -n "$AGENT_ID" ]] && { echo "expected exactly one <agent-id> (got '$AGENT_ID' and '$1')" >&2; exit 2; }
      AGENT_ID="$1"; shift ;;
  esac
done

[[ -n "$AGENT_ID" ]] || { usage >&2; exit 2; }
# Same charset the resolver and onboard.ts enforce. Validated HERE too because this id
# is interpolated into generated config below.
[[ "$AGENT_ID" =~ ^[a-z0-9-]{1,64}$ ]] || { echo "invalid agent-id '$AGENT_ID' (must match ^[a-z0-9-]{1,64}\$)" >&2; exit 2; }
[[ "$ROLE" =~ ^[a-z0-9-]{1,64}$ ]] || { echo "invalid role '$ROLE' (must match ^[a-z0-9-]{1,64}\$)" >&2; exit 2; }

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

PROFILE_ROOT="$(resolve_profile_root)" || {
  echo "REFUSE: no profile root found (release.env ALLOYIUM_RELEASE_DIR/agents, nor $CHANNELS/agents)" >&2
  exit 2
}
[[ -r "$PROFILE_ROOT/roles/$ROLE/profile.json" ]] || {
  echo "REFUSE: role '$ROLE' has no profile at $PROFILE_ROOT/roles/$ROLE/profile.json" >&2
  echo "        available: $(ls "$PROFILE_ROOT/roles" 2>/dev/null | tr '\n' ' ')" >&2
  exit 2
}
# An agents/<id>/profile.json outdoes CODEX_AGENT_ROLE in the resolver, so --role would
# be silently ignored. Refuse rather than mint an identity whose role is a lie.
if [[ -e "$PROFILE_ROOT/agents/$AGENT_ID/profile.json" ]]; then
  echo "REFUSE: $PROFILE_ROOT/agents/$AGENT_ID/profile.json exists and takes precedence over --role" >&2
  echo "        that agent-specific profile would win; pick another id or bind the role there." >&2
  exit 2
fi

mkdir -p "$IDENTITY_DIR"
chmod 700 "$IDENTITY_DIR" 2>/dev/null || true
ENV_FILE="$IDENTITY_DIR/$AGENT_ID.a2a.env"

onboard_args=("$AGENT_ID" "--dir" "$IDENTITY_DIR" "--transport" "none")
[[ "$ALLOYIUM_DEPLOYMENT_ID" == "prod" ]] && onboard_args+=("--prod") || onboard_args+=("--dev")
((FORCE)) && onboard_args+=("--force")

echo "==> minting '$AGENT_ID' on $ALLOYIUM_DEPLOYMENT_ID ($ALLOYIUM_BUS_ID), role=$ROLE"
bun "$CHANNELS/onboard.ts" "${onboard_args[@]}"

# Record the role/profile wiring next to the identity so the runners don't have to guess.
# Mirrors exactly what the managed alloyium-dev@ units export.
if grep -q '^CODEX_AGENT_ROLE=' "$ENV_FILE" 2>/dev/null; then
  # Re-mint with a different --role: drop the previous block rather than append a
  # second one (last-wins parsing is not something callers should have to know).
  tmp="$(mktemp "$IDENTITY_DIR/.$AGENT_ID.env.XXXXXX")"
  chmod 600 "$tmp"
  grep -v -E '^(CODEX_AGENT_(ROLE|PROFILE_ID|SOUL_REF|PROFILE_SOURCE|PROFILE_REQUIRED|PROFILE_ROOT|PROFILE_ALLOWED_ROOTS)|A2A_ROLE)=' "$ENV_FILE" > "$tmp"
  mv "$tmp" "$ENV_FILE"
fi
cat >> "$ENV_FILE" <<EOF
CODEX_AGENT_ROLE=$ROLE
CODEX_AGENT_PROFILE_ID=$ROLE
CODEX_AGENT_SOUL_REF=roles/$ROLE
CODEX_AGENT_PROFILE_SOURCE=roles/$ROLE
CODEX_AGENT_PROFILE_REQUIRED=1
CODEX_AGENT_PROFILE_ROOT=$PROFILE_ROOT
CODEX_AGENT_PROFILE_ALLOWED_ROOTS=$PROFILE_ROOT
EOF
chmod 600 "$ENV_FILE"

soul_bytes="$(wc -c < "$PROFILE_ROOT/roles/$ROLE/SOUL.md" 2>/dev/null || echo '?')"
cat <<EOF

✓ '$AGENT_ID' is minted and registered on $ALLOYIUM_DEPLOYMENT_ID/$ALLOYIUM_BUS_ID.
  identity : $IDENTITY_DIR/$AGENT_ID.seed  (0600)
  env      : $ENV_FILE
  role     : $ROLE  (SOUL ${soul_bytes}B from $PROFILE_ROOT/roles/$ROLE/SOUL.md)

  Start a session (mint is done — never needed again for this id):
    scripts/run-claude-a2a.sh $AGENT_ID
    scripts/run-codex-a2a.sh  --agent-id $AGENT_ID
  Resume it later:
    scripts/run-claude-a2a.sh $AGENT_ID --resume <session-id>
EOF
