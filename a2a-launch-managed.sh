#!/usr/bin/env bash
# a2a-launch — retired runtime launcher; retained only for dry-wiring fixtures.
#
#   a2a-launch <agent-id> [claude|codex|claude-gw] [--dev|--prod] [--attach]
#   a2a-launch --list
#
# Every non-A2A_DRY_WIRING invocation fails closed before contract helpers,
# onboarding, bus I/O, or tmux. Managed workers now use the digest-pinned Docker
# launcher or immutable alloyium-dev systemd units.
#
# ENVIRONMENT (fixture profile): dev (DEFAULT) = the nodea mesh identity — bus 192.0.2.45 AND the
# `alloyium` namespace (NATS subject + Redis key prefixes), transport defaulting to webhook so it
# joins the fleet from ANY host. prod (--prod) = nodeb 192.0.2.243 + the default alloyium
# namespace. brain/Kai are on .243 in both. Explicit env/flags override any single piece.
#
# Handles everything this bridge needs (learned the hard way):
#   • onboards the agent (ed25519 keys, Redis pubkey) if new
#   • picks a FREE HTTP_PORT (avoids the advisory bridge + other agents)
#   • SUBS_KEY = silent  → no ramp/advisory NATS traffic on the agent
#   • pre-seeds the dir as trusted in ~/.claude.json → NO workspace-trust popup
#   • Claude → full A2A (send + receive via the channel feature)
#   • Codex  → full-duplex A2A via codex-gateway; its child codex app-server gets
#              A2A/brain/kai/vault MCP tools in tool-only mode under the same id,
#              preferably via a2a-shim + shared a2a-core
set -euo pipefail

SCRIPT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
CHANNELS="${CHANNELS:-$SCRIPT_ROOT}"
A2A_DIR="${A2A_DIR:-}"
DEPLOYMENT_CONTRACT_HELPER="${ALLOYIUM_DEPLOYMENT_CONTRACT_HELPER:-$SCRIPT_ROOT/deployment_contract.ts}"
# dev is one multi-node deployment: nodea is the bus authority while nodeb and future
# nodec/noded are valid physical hosts on that SAME bus. Host identity never selects
# an endpoint. Production remains held until ALLOYIUM_PROD_GO_LIVE=1 is explicitly supplied
# during an approved go-live.
A2A_PROFILE="${A2A_PROFILE:-dev}"
for _a in "$@"; do case "$_a" in --prod) A2A_PROFILE=prod ;; --dev) A2A_PROFILE=dev ;; esac; done
case "$A2A_PROFILE" in
  dev|prod) ;;
  *) echo "bad A2A_PROFILE '$A2A_PROFILE' (must be dev|prod)" >&2; exit 2 ;;
esac
if [ -z "${A2A_DRY_WIRING:-}" ]; then
  cat >&2 <<'EOF'
REFUSE: a2a-launch.sh runtime launch is retired for managed peers.
Use the digest-pinned A2A launcher for ephemeral workers or the immutable
alloyium-dev systemd units for standing host peers. This file retains only its
non-executable A2A_DRY_WIRING fixture mode for regression tests.
EOF
  exit 2
fi
if [ -n "${ALLOYIUM_DEPLOYMENT_ID:-}" ] && [ "$ALLOYIUM_DEPLOYMENT_ID" != "$A2A_PROFILE" ]; then
  echo "REFUSE: --$A2A_PROFILE conflicts with ALLOYIUM_DEPLOYMENT_ID=$ALLOYIUM_DEPLOYMENT_ID" >&2
  exit 2
fi
export ALLOYIUM_DEPLOYMENT_ID="$A2A_PROFILE"
_contract_command=shell
[ -n "${A2A_DRY_WIRING:-}" ] && _contract_command=shell-identity
_contract_exports="$(bun "$DEPLOYMENT_CONTRACT_HELPER" "$_contract_command")" || {
  echo "REFUSE: invalid Alloyium deployment contract" >&2
  exit 2
}
eval "$_contract_exports"
A2A_DIR="${A2A_DIR:-$CHANNELS/a2a}"

if [ -n "${A2A_DRY_WIRING:-}" ]; then
  : "${NATS_URL:=nats://192.0.2.45:4222}"
  : "${REDIS_HOST:=192.0.2.45}"
  : "${REDIS_PORT:=16379}"
  : "${REDIS_URL:=redis://$REDIS_HOST:$REDIS_PORT}"
fi
SILENT_SUBS="${SUBS_KEY:-$A2A_SILENT_SUBS_KEY}"
: "${BRAIN_URL:=http://192.0.2.243:8787}"
: "${KAI_HTTP_URL:=http://192.0.2.243:18789}"
: "${KAI_WS_URL:=ws://192.0.2.243:18789/ws}"
: "${KAI_TOKEN_PATH:=${XDG_CONFIG_HOME:-$HOME/.config}/alloyium/kai-token}"
AGENTS_ROOT="${AGENTS_ROOT:-/home/dev/a2a-agents}"
# #15 ph5/P2 — MCP transport mode: webhook (legacy per-agent `bun webhook.ts`, ~53MB resident) | shim (the
# thin Rust a2a-shim → ONE shared a2a-core/host over UDS, ~2-5MB; the GBs→MBs memory win). Claude/Codex
# launches now default to shim; `--webhook` is the explicit rollback path. claude-gw remains standalone.
# Pinned to the FROZEN wire contract §A (ops-specs/specs/2026-06-17-mcp-shim-ph2-3-acceptor-protocol).
A2A_MODE="${A2A_MODE:-}"
A2A_SHIM_BIN="${A2A_SHIM_BIN:-$HOME/.local/bin/a2a-shim}"
A2A_CORE_SOCK="${A2A_CORE_SOCK:-${HOME:-/home/dev}/.run/alloyium/$ALLOYIUM_DEPLOYMENT_ID/a2a-core/core.sock}"
# #46 — WORKER (--worktree) worktrees route here to keep them OFF root / (a full repo checkout per worker is
# the disk hog). DEFAULT = $AGENTS_ROOT → byte-identical to today (on /); a per-host override points at a big
# mount — nodea sets WORKER_WORKTREE_ROOT=/media/example-volume/a2a-agents.
# ABSOLUTE path (NOT $HOME-relative — /media/example-volume is a nodea-only host-absolute mount; nodeb has none).
# Only the worktree relocates; launch.sh + mcp.json + seeds stay under $AGENTS_ROOT/$A2A_DIR (on /).
WORKER_WORKTREE_ROOT="${WORKER_WORKTREE_ROOT:-$AGENTS_ROOT}"
A2A_LAUNCHER_KEY_PREFIX="${A2A_LAUNCHER_KEY_PREFIX:-alloyium:a2a:launcher:}"

# Detached tmux workers need the same user-local toolchain paths as the
# operator shell. In practice Codex is installed under ~/.npm-global/bin on
# nodeb, while Bun/shims usually live under ~/.bun/bin and ~/.local/bin.
for _tool_dir in "$HOME/.npm-global/bin" "$HOME/.bun/bin" "$HOME/.local/bin" "$HOME/.cargo/bin"; do
  if [ -d "$_tool_dir" ] && [[ ":$PATH:" != *":$_tool_dir:"* ]]; then
    PATH="$_tool_dir:$PATH"
  fi
done
export PATH

# Static URL/namespace validation is followed by independent Redis + NATS sentinel reads.
# Dry-wiring tests skip live I/O; every real list/onboard/launch verifies before its first write.
if [ -z "${A2A_DRY_WIRING:-}" ]; then
  bun "$DEPLOYMENT_CONTRACT_HELPER" verify >/dev/null || {
    echo "REFUSE: Redis/NATS bus sentinel verification failed for $ALLOYIUM_DEPLOYMENT_ID/$ALLOYIUM_BUS_ID" >&2
    exit 2
  }
fi

# A wiring test may explicitly use a disposable loopback bus. Never use a fleet host.
fixture_bus=false
if [[ "${A2A_TEST_LOCAL_WIRING:-}" = 1 && "$REDIS_HOST" = 127.0.0.1 && "$REDIS_PORT" =~ ^[0-9]+$ ]]; then fixture_bus=true; fi
# ---- --list ----
if [ "${1:-}" = "--list" ]; then
  "$fixture_bus" || { echo "Fixture bus not selected" >&2; exit 2; }
  echo "== a2a tmux sessions =="; tmux ls 2>/dev/null | grep '^a2a-' || echo "(none)"
  echo "== live presence =="
  for k in $(redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" --scan --pattern "${A2A_PRESENCE_KEY_PREFIX}*" 2>/dev/null); do
    echo "  ${k##*:}  (ttl $(redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" ttl "$k")s)"
  done
  exit 0
fi

ID="${1:?usage: a2a-launch <agent-id> [claude|codex|claude-gw] [--dev|--prod] [--attach]  |  a2a-launch --list}"
KIND="${2:-claude}"; [[ "$KIND" == --* ]] && KIND=claude
ATTACH=0; for a in "$@"; do [ "$a" = "--attach" ] && ATTACH=1; done
[[ "$ID" =~ ^[a-z0-9-]{1,64}$ ]] || { echo "bad agent-id '$ID' (^[a-z0-9-]{1,64}\$)"; exit 2; }
[[ "$KIND" =~ ^(claude|codex|claude-gw)$ ]] || { echo "kind must be claude|codex|claude-gw"; exit 2; }
if [ "$A2A_PROFILE" = dev ]; then
  export ALLOYIUM_WORKER_POLICY_ID="${ALLOYIUM_WORKER_POLICY_ID:-sample-gpu-v1}"
  [ "$ALLOYIUM_WORKER_POLICY_ID" = sample-gpu-v1 ] || { echo 'REFUSE: invalid managed worker policy id' >&2; exit 2; }
  # GPUs are opt-in: unset means no GPU. The only opt-in value is all, with all capabilities.
  case "${NVIDIA_VISIBLE_DEVICES:-}" in
    '') ;;
    all)
      export NVIDIA_DRIVER_CAPABILITIES="${NVIDIA_DRIVER_CAPABILITIES:-all}"
      [ "$NVIDIA_DRIVER_CAPABILITIES" = all ] || { echo 'REFUSE: managed GPU worker requires all NVIDIA capabilities' >&2; exit 2; }
      ;;
    *) echo 'REFUSE: managed worker NVIDIA_VISIBLE_DEVICES must be unset or all' >&2; exit 2 ;;
  esac

  if [ "$KIND" = codex ]; then
    export ALLOYIUM_WORKER_PROVIDER=codex
    # The model default is a CONFIG value, not a literal (#11659, acceptance 3): the shared reader
    # pulls it from config/codex-model-defaults.json. An explicit env still wins, and a config we
    # cannot read refuses the launch rather than starting a worker with an empty model.
    if [ -z "${CODEX_GW_MODEL:-}" ]; then
      CODEX_GW_MODEL="$(bash "$SCRIPT_ROOT/scripts/codex-default-model.sh")" \
        || { echo 'REFUSE: cannot read the default Codex model from config/codex-model-defaults.json' >&2; exit 2; }
    fi
    export CODEX_GW_MODEL
    # The effort default is a CONFIG value, not a literal (#11663): the shared reader pulls it from
    # config/codex-model-defaults.json. An explicit env still wins, and a config we cannot read
    # refuses the launch rather than starting a worker at a guessed effort.
    if [ -z "${CODEX_GW_EFFORT:-}" ]; then
      CODEX_GW_EFFORT="$(bash "$SCRIPT_ROOT/scripts/codex-default-model.sh" default_effort)" \
        || { echo 'REFUSE: cannot read the default Codex effort from config/codex-model-defaults.json' >&2; exit 2; }
    fi
    export CODEX_GW_EFFORT
    export CODEX_GW_REQUESTED_MODEL="$CODEX_GW_MODEL"
    export CODEX_GW_REQUESTED_EFFORT="$CODEX_GW_EFFORT"
    export CODEX_GW_EFFECTIVE_MODEL="$CODEX_GW_MODEL"
    export CODEX_GW_EFFECTIVE_EFFORT="$CODEX_GW_EFFORT"
    export CODEX_GW_ALLOW_WRITE="${CODEX_GW_ALLOW_WRITE:-1}"
    export CODEX_GW_CODEX_SANDBOX="${CODEX_GW_CODEX_SANDBOX:-danger-full-access}"
    export CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX="${CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX:-danger-full-access}"
    export CODEX_GW_APPROVAL_POLICY="${CODEX_GW_APPROVAL_POLICY:-never}"
    # NO MODEL-NAME GATE (#11659 / comment 7188). The model is a pass-through config value; the
    # Codex CLI or the provider is the only authority that rejects it. The removed check was
    # `[ "$CODEX_GW_MODEL" = gpt-5.6-sol ] || REFUSE`, which refused every new family.
    [[ "$CODEX_GW_EFFORT" =~ ^(low|medium|high|xhigh|max|ultra)$ ]] || { echo 'REFUSE: managed Codex effort must be low, medium, high, xhigh, max, or ultra' >&2; exit 2; }
    [ "$CODEX_GW_ALLOW_WRITE" = 1 ] || { echo 'REFUSE: managed worker allow_write downgrade' >&2; exit 2; }
    [ "$CODEX_GW_CODEX_SANDBOX" = danger-full-access ] || { echo 'REFUSE: managed worker sandbox downgrade' >&2; exit 2; }
    [ "$CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX" = danger-full-access ] || { echo 'REFUSE: managed worker workspace sandbox downgrade' >&2; exit 2; }
    [ "$CODEX_GW_APPROVAL_POLICY" = never ] || { echo 'REFUSE: managed worker approval policy downgrade' >&2; exit 2; }
    # Protocol values of src/codex/codex_startup_config.ts: unset (signed store), launcher-request or signed-store.
    case "${CODEX_GW_STARTUP_CONFIG_SOURCE:-}" in
      ''|launcher-request|signed-store) ;;
      *) echo 'REFUSE: managed Codex startup source must be launcher-request or signed-store' >&2; exit 2 ;;
    esac
  else
    export ALLOYIUM_WORKER_PROVIDER=claude
    export CLAUDE_GW_MODEL="${CLAUDE_GW_MODEL:-opus}"
    if [ "$ID" = pm ] || [[ "$ID" == *-pm ]]; then
      export CLAUDE_GW_EFFORT="${CLAUDE_GW_EFFORT:-max}"
    else
      export CLAUDE_GW_EFFORT="${CLAUDE_GW_EFFORT:-xhigh}"
    fi
    export CLAUDE_GW_REQUESTED_MODEL="$CLAUDE_GW_MODEL"
    export CLAUDE_GW_REQUESTED_EFFORT="$CLAUDE_GW_EFFORT"
    export CLAUDE_GW_EFFECTIVE_MODEL="$CLAUDE_GW_MODEL"
    export CLAUDE_GW_EFFECTIVE_EFFORT="$CLAUDE_GW_EFFORT"
    export CLAUDE_GW_ALLOW_WRITE="${CLAUDE_GW_ALLOW_WRITE:-1}"
    export CLAUDE_GW_SANDBOX="${CLAUDE_GW_SANDBOX:-danger-full-access}"
    export CLAUDE_GW_WORKSPACE_WRITE_SANDBOX="${CLAUDE_GW_WORKSPACE_WRITE_SANDBOX:-danger-full-access}"
    export CLAUDE_GW_APPROVAL_POLICY="${CLAUDE_GW_APPROVAL_POLICY:-never}"
    [ "$CLAUDE_GW_ALLOW_WRITE" = 1 ] || { echo 'REFUSE: managed Claude worker allow_write downgrade' >&2; exit 2; }
    [ "$CLAUDE_GW_SANDBOX" = danger-full-access ] || { echo 'REFUSE: managed Claude worker sandbox downgrade' >&2; exit 2; }
    [ "$CLAUDE_GW_WORKSPACE_WRITE_SANDBOX" = danger-full-access ] || { echo 'REFUSE: managed Claude worker workspace sandbox downgrade' >&2; exit 2; }
    [ "$CLAUDE_GW_APPROVAL_POLICY" = never ] || { echo 'REFUSE: managed Claude worker approval policy downgrade' >&2; exit 2; }
  fi
  export A2A_CAN_ACCEPT_JOBS=1
  if [ -z "${A2A_DRY_WIRING:-}" ] && [ "${NVIDIA_VISIBLE_DEVICES:-}" = all ]; then
    if ! command -v nvidia-smi >/dev/null 2>&1 || ! nvidia-smi -L >/dev/null 2>&1; then
      echo 'REFUSE: managed GPU worker requires a usable NVIDIA GPU' >&2
      exit 2
    fi
  fi
fi
if [ "$KIND" = codex ] && ! command -v codex >/dev/null 2>&1; then
  echo "REFUSE (codex): codex executable missing from PATH=$PATH" >&2
  exit 2
fi
if [ "$A2A_PROFILE" = dev ] && [ "$KIND" = codex ] && [ -z "${A2A_DRY_WIRING:-}" ]; then
  # NO CLI VERSION GATE (ticket 12624, operator decision 2026-10-12). The installed CLI version is
  # information only: the worker reports it, and no version refuses the launch.
  codex_version_output="$(codex --version 2>/dev/null || true)"
  codex_version_detected="$(printf '%s' "$codex_version_output" | grep -oE '[0-9]+\.[0-9]+\.[0-9]+' | head -1 || true)"
  if [ -n "$codex_version_detected" ]; then export CODEX_CLI_VERSION="$codex_version_detected"; fi
fi
if [ "$A2A_PROFILE" = dev ] && [[ "$KIND" =~ ^(claude|claude-gw)$ ]] && [ -z "${A2A_DRY_WIRING:-}" ]; then
  command -v claude >/dev/null 2>&1 || { echo 'REFUSE: managed Claude worker requires the Claude CLI' >&2; exit 2; }
  CLAUDE_CLI_VERSION="${CLAUDE_CLI_VERSION:-$(claude --version 2>/dev/null | head -n 1)}"
  [[ -n "$CLAUDE_CLI_VERSION" ]] || { echo 'REFUSE: unable to resolve managed Claude CLI version' >&2; exit 2; }
  export CLAUDE_CLI_VERSION
fi
# #15 ph5/P2: MCP transport mode (+ --shim/--webhook flags).
for a in "$@"; do [ "$a" = "--shim" ] && A2A_MODE=shim; [ "$a" = "--webhook" ] && A2A_MODE=webhook; done
if [ -z "$A2A_MODE" ]; then
  # Webhook remains the compatibility default for dev hosts without a local core. A multi-node
  # host may opt into --shim only after its local, deployment-scoped dev core is installed; the
  # authenticated hello then proves deployment+bus+host identity before the core writes state.
  if [ "$A2A_PROFILE" = dev ]; then A2A_MODE=webhook
  elif [[ "$KIND" =~ ^(claude|codex)$ ]]; then A2A_MODE=shim
  else A2A_MODE=webhook; fi
fi
[[ "$A2A_MODE" =~ ^(webhook|shim)$ ]] || { echo "bad A2A_MODE '$A2A_MODE' (webhook|shim)"; exit 2; }
if [ "$A2A_PROFILE" = dev ] && [ "$A2A_MODE" = shim ]; then
  echo "  NOTE: --dev + shim requires THIS host's dev core at $A2A_CORE_SOCK; nodeb/nodec are valid dev hosts when their core carries bus $ALLOYIUM_BUS_ID." >&2
fi
if [ "$A2A_MODE" = shim ]; then
  [[ "$KIND" =~ ^(claude|codex)$ ]] || { echo "REFUSE: A2A_MODE=shim is supported for claude|codex only (claude-gw stays standalone)"; exit 2; }
  # PRECONDITION (frozen §A.7): a2a-core MUST be up on THIS host before a shim launch — else the agent boots
  # MCP-dead. Fail-closed: binary staged (deploy-pm) + socket present + a FRAMED CTRL ping→pong (a raw socat
  # can't parse §A.2's u32-LE-len+0x02+JSON framing — only `a2a-shim --ping` does).
  [ -x "$A2A_SHIM_BIN" ] || { echo "REFUSE (shim): a2a-shim missing/not-exec at $A2A_SHIM_BIN — deploy-pm must stage it on this host first"; exit 2; }
  [ -S "$A2A_CORE_SOCK" ] || { echo "REFUSE (shim): a2a-core socket absent at $A2A_CORE_SOCK — start a2a-core on this host first"; exit 2; }
  "$A2A_SHIM_BIN" --ping "$A2A_CORE_SOCK" >/dev/null 2>&1 || { echo "REFUSE (shim): a2a-core not answering CTRL ping at $A2A_CORE_SOCK (down/stale) — start/repair a2a-core first"; exit 2; }
  echo "  A2A_MODE=shim → mcp via $A2A_SHIM_BIN ⇄ UDS $A2A_CORE_SOCK (a2a-core up ✓)"
fi
SESSION="a2a-$ID"
BEAT_ID="$ID-beat"                  # heartbeat sidecar identity (signed Stop-hook + boot emitter)
BEAT_SEED="$A2A_DIR/$BEAT_ID.seed"
LAUNCHDIR="$AGENTS_ROOT/$ID"
# optional: --worktree REPO@BASE → run the agent in its own isolated git worktree
WT=""; _prev=""
for a in "$@"; do [ "$_prev" = "--worktree" ] && WT="$a"; _prev="$a"; done
# #10794: RUNDIR is the agent's REGISTERED launch cwd. Resolve it HERE (before the has-session early exit)
# — worktree launches run in $WORKER_WORKTREE_ROOT/$ID/wt (created below at step 4), plain launches in
# $LAUNCHDIR — so BOTH the fresh-launch and already-running paths can emit it to their caller.
if [ -n "$WT" ]; then RUNDIR="$WORKER_WORKTREE_ROOT/$ID/wt"; else RUNDIR="$LAUNCHDIR"; fi
STD_SP=""   # STD_SP: --append-system-prompt backstop (set below iff --worktree)

# #10794: emit the registered cwd as a machine-readable stdout line so the launcher control-plane
# (src/launch/agent_launcher_tools.ts local spawn path) surfaces worktree_path/cwd in its result — without it the
# LOCAL backend returned no cwd and every requester had to reconstruct the worktree from the slug/Redis
# (the exact reconstruction #10794 kills). JSON so it is unambiguous; RUNDIR is minimally escaped since a
# path can (in theory) contain a backslash/quote via the controlled worktree-root env.
emit_launch_result() {
  local _rd=${RUNDIR//\\/\\\\}; _rd=${_rd//\"/\\\"}
  local _wt=false; [ -n "$WT" ] && _wt=true
  printf 'A2A_LAUNCH_RESULT {"worktree_path":"%s","cwd":"%s","session":"%s","worktree":%s,"deployment_id":"%s","bus_id":"%s","host_id":"%s","contract_fingerprint":"%s"}\n' \
    "$_rd" "$_rd" "$SESSION" "$_wt" "$ALLOYIUM_DEPLOYMENT_ID" "$ALLOYIUM_BUS_ID" "$ALLOYIUM_HOST_ID" "$ALLOYIUM_CONTRACT_FINGERPRINT"
}

if tmux has-session -t "$SESSION" 2>/dev/null; then
  echo "session $SESSION already running → tmux attach -t $SESSION"
  emit_launch_result
  [ "$ATTACH" = 1 ] && exec tmux attach -t "$SESSION"; exit 0
fi

# 1) onboard/reconcile identity (skipped under A2A_DRY_WIRING — wiring smoke
# needs no key material). This is intentionally idempotent, not seed-exists only:
# shim/a2a-core validates the agent against Redis, and Redis can be rebuilt or
# swapped independently of local seed files. Re-onboard reuses local keys, restores
# a missing pubkey, and still fails closed on a conflicting pubkey.
if [ -z "${A2A_DRY_WIRING:-}" ]; then
  echo "onboarding $ID …"; ( cd "$CHANNELS" && bun run onboard "$ID" --transport none --redis "$REDIS_URL" --nats "$NATS_URL" >/dev/null ) || { echo "onboard failed"; exit 1; }
fi

# 1b) heartbeat sidecar identity (#3 hooks/emit-beat.ts signs beats with a SEPARATE id to
#     avoid presence conflict with the live bridge). Fail-soft: a missing sidecar disables
#     beats for this launch but must NOT block the agent.
if [ -z "${A2A_DRY_WIRING:-}" ]; then
  echo "onboarding $BEAT_ID (heartbeat sidecar) …"
  ( cd "$CHANNELS" && bun run onboard "$BEAT_ID" --transport none --redis "$REDIS_URL" --nats "$NATS_URL" >/dev/null ) \
    || echo "warn: heartbeat sidecar onboard failed for $BEAT_ID; turn-end beats disabled until onboard succeeds" >&2
fi

# 2) ramp-silent advisory plane
"$fixture_bus" && redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" set "$SILENT_SUBS" '[]' NX >/dev/null 2>&1 || true

# 2b) launcher metadata for scoped-access policy. This is non-secret bookkeeping:
# who launched the worker and which brokered scopes the worker may request.
if [ -z "${A2A_DRY_WIRING:-}" ]; then
  _launch_record="$(
    A2A_LAUNCH_RECORD_AGENT_ID="$ID" \
    A2A_LAUNCH_RECORD_KIND="$KIND" \
    A2A_LAUNCH_RECORD_MODE="$A2A_MODE" \
    A2A_LAUNCH_RECORD_SESSION="$SESSION" \
    A2A_LAUNCH_RECORD_CREATED_BY="${A2A_PARENT_AGENT_ID:-}" \
    A2A_LAUNCH_RECORD_LABEL="${A2A_LAUNCH_AGENT_LABEL:-}" \
    A2A_LAUNCH_RECORD_ROLE_SCOPES="${A2A_REQUESTED_ROLE_SCOPES:-}" \
    A2A_LAUNCH_RECORD_DEPLOYMENT_ID="$ALLOYIUM_DEPLOYMENT_ID" \
    A2A_LAUNCH_RECORD_BUS_ID="$ALLOYIUM_BUS_ID" \
    A2A_LAUNCH_RECORD_HOST_ID="$ALLOYIUM_HOST_ID" \
    A2A_LAUNCH_RECORD_CONTRACT_FINGERPRINT="$ALLOYIUM_CONTRACT_FINGERPRINT" \
    python3 - <<'PY'
import json, os, re
agent_id = os.environ["A2A_LAUNCH_RECORD_AGENT_ID"]
role_scope_re = re.compile(r"^[A-Za-z0-9:_./*@+=-]{1,256}$")
agent_id_re = re.compile(r"^[a-z0-9-]{1,64}$")
role_scopes = []
raw_scopes = os.environ.get("A2A_LAUNCH_RECORD_ROLE_SCOPES", "").strip()
if raw_scopes:
    try:
        parsed = json.loads(raw_scopes)
        if isinstance(parsed, list):
            role_scopes = [s for s in parsed if isinstance(s, str) and role_scope_re.fullmatch(s)]
    except Exception:
        role_scopes = []
record = {
    "agent_id": agent_id,
    "kind": os.environ.get("A2A_LAUNCH_RECORD_KIND", ""),
    "mode": os.environ.get("A2A_LAUNCH_RECORD_MODE", ""),
    "provider": "tmux",
    "runtime_id": os.environ.get("A2A_LAUNCH_RECORD_SESSION", ""),
    "status": "starting",
    "updated_at": __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat().replace("+00:00", "Z"),
    "deployment_id": os.environ["A2A_LAUNCH_RECORD_DEPLOYMENT_ID"],
    "bus_id": os.environ["A2A_LAUNCH_RECORD_BUS_ID"],
    "host_id": os.environ["A2A_LAUNCH_RECORD_HOST_ID"],
    "contract_fingerprint": os.environ["A2A_LAUNCH_RECORD_CONTRACT_FINGERPRINT"],
}
created_by = os.environ.get("A2A_LAUNCH_RECORD_CREATED_BY", "").strip()
if agent_id_re.fullmatch(created_by):
    record["created_by"] = created_by
label = os.environ.get("A2A_LAUNCH_RECORD_LABEL", "").strip()
if label and len(label) <= 128 and "\n" not in label and "\r" not in label:
    record["label"] = label
if role_scopes:
    record["role_scopes"] = role_scopes
print(json.dumps(record, separators=(",", ":")))
PY
  )"
  redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" set "${A2A_LAUNCHER_KEY_PREFIX}agent:$ID" "$_launch_record" >/dev/null 2>&1 || true
  redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" sadd "${A2A_LAUNCHER_KEY_PREFIX}index" "$ID" >/dev/null 2>&1 || true
fi

# 3) HTTP_PORT — DETERMINISTIC per-agent (race-free for rapid concurrent launches;
#    the bridge binds late, so a plain free-scan hands the same port to back-to-back
#    launches). Each id gets a stable start port from its hash, then probe-forward.
_h=$(printf '%s' "$ID" | cksum | cut -d' ' -f1)
PORT=""
for _off in $(seq 0 98); do
  p=$(( 8801 + (_h + _off) % 99 ))
  if ! ss -ltnH "sport = :$p" 2>/dev/null | grep -q .; then PORT=$p; break; fi
done
[ -n "$PORT" ] || { echo "no free port in 8801-8899"; exit 1; }

# 4) launch dir (+ optional isolated git worktree) + pre-seed trust (atomic) → no popup
mkdir -p "$LAUNCHDIR"
if [ -n "$WT" ]; then
  WT_REPO="${WT%@*}"; WT_BASE="${WT#*@}"; mkdir -p "$WORKER_WORKTREE_ROOT/$ID"   # #46: worker worktree → example-volume (default $AGENTS_ROOT = today); RUNDIR resolved above (#10794)
  if [ ! -e "$RUNDIR/.git" ]; then
    git -C "$WT_REPO" worktree add -b "wt-$ID" "$RUNDIR" "$WT_BASE" 2>/dev/null \
      || git -C "$WT_REPO" worktree add "$RUNDIR" "$WT_BASE" \
      || { echo "worktree add failed ($WT_REPO @ $WT_BASE)"; exit 1; }
  fi
  echo "  worktree: $RUNDIR (branch wt-$ID off $WT_BASE in $WT_REPO)"

  # 4b) AUTO-INJECT the Fleet Agent Operating Standard (brain id 981) so EVERY worktree
  #     agent gets git-push + deliverable→brain + autonomous-self-learning in-context
  #     with NO per-task reminder. Two complementary, idempotent delivery paths:
  #       (a) FILE — the standard as a MEMORY FILE Claude auto-loads from the worktree
  #           root: CLAUDE.md, or a separate AGENTS.md if a CLAUDE.md already exists
  #           (never clobbered; last resort = a *marked* appended section). Markers make
  #           re-launch REPLACE the block (no dup). We only ever write an UNTRACKED file
  #           — a tracked one would dirty the agent's pushed branch and excludes can't
  #           hide it — and skip entirely if no safe slot exists (path (b) still covers).
  #       (b) PROMPT — a single-line condensation via --append-system-prompt (STD_SP,
  #           built below) on the claude launch line: the can't-miss backstop that lands
  #           even if file auto-load is skipped. (claude only; codex/claude-gw use (a).)
  #     Worktree-ONLY (the git directive names wt-$ID); no-worktree launches are untouched.
  #
  # Protect-then-write (keeps injected memory and generated channel MCP config OUT
  # of the agent's pushed branch): git
  # honors ONLY the common-dir info/exclude for worktrees (per-worktree is ignored), so
  # resolve+append it INSIDE $RUNDIR — a relative --git-path consumed from the launcher's
  # cwd would silently no-op. This excludes /CLAUDE.md /AGENTS.md repo-wide (all worktrees
  # + primary) by design. STD_IGN_OK is set only once BOTH entries are confirmed present
  # (so an untracked CLAUDE.md/AGENTS.md is guaranteed hidden); python writes only when
  # set — and only to an untracked file — else it skips and the prompt backstop (b) covers.
  # .mcp.json is generated per identity so Claude can resolve server:alloyium from
  # the project directory while the canonical copy remains under $A2A_DIR/$ID.mcp.json.
  STD_IGN_OK=0
  if ( cd "$RUNDIR" \
        && _x="$(git rev-parse --git-path info/exclude 2>/dev/null)" && [ -n "$_x" ] && [ -d "$(dirname "$_x")" ] \
        && { for _f in /CLAUDE.md /AGENTS.md /.mcp.json; do grep -qxF "$_f" "$_x" 2>/dev/null || printf '%s\n' "$_f" >> "$_x"; done; } \
        && grep -qxF /CLAUDE.md "$_x" && grep -qxF /AGENTS.md "$_x" && grep -qxF /.mcp.json "$_x" ) 2>/dev/null
  then STD_IGN_OK=1; fi
  STD_INJECTED="$(python3 - "$RUNDIR" "$ID" "$STD_IGN_OK" <<'PY' 2>/dev/null || true
import os, sys, io, subprocess
rundir, agent_id, ign_ok = sys.argv[1], sys.argv[2], sys.argv[3] == "1"
BEGIN = "<!-- BEGIN fleet-agent-operating-standard (auto-injected by a2a-launch.sh) -->"
END   = "<!-- END fleet-agent-operating-standard -->"
body = (
"# Fleet Agent Operating Standard (auto-injected — full: brain ops-specs/standards/2026-06-16-fleet-agent-operating-standard)\n"
"You are agent %(id)s, in git worktree wt-%(id)s.\n"
"1. GIT: commit --no-gpg-sign; PUSH branch wt-%(id)s to Forgejo (ssh-key forgejo-as-developer). Never leave a deliverable uncommitted/unpushed — a crash loses it.\n"
"2. DELIVERABLE -> BRAIN: when you produce a deliverable (spec / RCA / design / report), SAVE it to the brain too (POST http://192.0.2.243:8787/api/pages under ops-specs/specs/... , ops-specs/rca/... , etc.) — NOT just the git branch. Git is the code handoff; the brain is how the operator + future agents SEE and recall it. Note the brain slug in your report.\n"
"3. SELF-LEARNING: RECALL the brain (a2a_recall) BEFORE deep investigation. SAVE every reusable learning — skills, infra/deploy/config details, host gotchas, RCA findings, results — to the brain (a2a_skill_save / a2a_remember / REST POST /api/pages) WITHOUT asking. Note \"saved <slug>\".\n"
"4. ONE task to completion; cross-model review (fusion) for specs/builds; no tech debt; advisory on capital (no fire authority)."
) % {"id": agent_id}
block = BEGIN + "\n" + body + "\n" + END
if not ign_ok:
    sys.exit(0)                               # exclude not confirmed → don't risk the branch; (b) covers it

def read(p):
    try:
        with io.open(p, encoding="utf-8") as f:
            return f.read()
    except Exception:
        return None

def tracked(name):                            # never write a tracked file (it would dirty the deliverable)
    try:
        return subprocess.run(["git", "-C", rundir, "ls-files", "--error-unmatch", name],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0
    except Exception:
        return True

def render(cur):
    if cur is None:
        return block + "\n"
    if BEGIN in cur and END in cur:           # replace our block in place (idempotent)
        pre  = cur[:cur.index(BEGIN)].rstrip("\n")
        post = cur[cur.index(END) + len(END):].lstrip("\n")
        return ((pre + "\n\n") if pre else "") + block + (("\n\n" + post) if post.strip() else "\n")
    return cur.rstrip("\n") + "\n\n" + block + "\n"   # preserve foreign content, append our block

state = [(n, os.path.join(rundir, n), read(os.path.join(rundir, n)), tracked(n))
         for n in ("CLAUDE.md", "AGENTS.md")]
target = cur = None
for n, p, c, trk in state:                    # pass 1: clean write (absent or already ours) on an untracked file
    if not trk and (c is None or BEGIN in c):
        target, cur = p, c
        break
if target is None:                            # pass 2: append a marked section to an untracked foreign file
    for n, p, c, trk in state:
        if not trk:
            target, cur = p, c
            break
if target is None:                            # pass 3: no safe (untracked) slot → skip; (b) covers it
    sys.exit(0)

with io.open(target, "w", encoding="utf-8") as f:
    f.write(render(cur))
sys.stdout.write(os.path.basename(target))
PY
)"
  if [ -n "$STD_INJECTED" ]; then echo "  standard: injected → $RUNDIR/$STD_INJECTED (brain 981)"; else echo "  standard: file-inject skipped (no untracked slot / unconfirmed ignore) — --append-system-prompt backstop applies"; fi

  # (b) single-line condensation for the --append-system-prompt backstop (claude only);
  # kept in sync with `body` above. Single-quoted when embedded in launch.sh (below) so
  # any future char ($, ", backtick, ') stays literal.
  STD_SP="Fleet Agent Operating Standard (full: brain ops-specs/standards/2026-06-16-fleet-agent-operating-standard; also ./CLAUDE.md). You are agent $ID in git worktree wt-$ID. (1) GIT: commit --no-gpg-sign and PUSH branch wt-$ID to Forgejo (ssh-key forgejo-as-developer) — never leave a deliverable unpushed, a crash loses it. (2) DELIVERABLE -> BRAIN: save any spec/RCA/design/report to the brain too (POST http://192.0.2.243:8787/api/pages under ops-specs/specs/... or ops-specs/rca/...), NOT just the git branch — note the slug in your report. (3) SELF-LEARNING: a2a_recall the brain BEFORE investigating; SAVE every reusable learning (skills, infra/deploy/config, host gotchas, RCA, results) via a2a_skill_save / a2a_remember / REST /api/pages WITHOUT asking. (4) ONE task to completion; fusion cross-model review for specs/builds; no tech debt; advisory-only on capital (no fire authority)."
fi
if [ -z "${A2A_DRY_WIRING:-}" ]; then
python3 - "$RUNDIR" <<'PY' || echo "(trust pre-seed skipped; you may get a one-time trust prompt)"
import json, os, sys, tempfile
d = sys.argv[1]; p = os.path.expanduser("~/.claude.json")
try: cfg = json.load(open(p))
except Exception: cfg = {}
proj = cfg.setdefault("projects", {})
e = proj.setdefault(d, {})
e["hasTrustDialogAccepted"] = True
e.setdefault("hasCompletedProjectOnboarding", True)
if isinstance(e.get("enabledMcpjsonServers"), list):
    enabled = e["enabledMcpjsonServers"]
else:
    enabled = []
enabled = [x for x in enabled if x != "webhook"]
if "alloyium" not in enabled:
    enabled.append("alloyium")
e["enabledMcpjsonServers"] = enabled
if isinstance(e.get("disabledMcpjsonServers"), list):
    e["disabledMcpjsonServers"] = [x for x in e["disabledMcpjsonServers"] if x not in ("webhook", "alloyium")]
else:
    e["disabledMcpjsonServers"] = []
fd, tmp = tempfile.mkstemp(dir=os.path.dirname(p));
with os.fdopen(fd, "w") as f: json.dump(cfg, f, indent=2)
os.replace(tmp, p)
PY
fi

# 5) Claude mcp.json — A2A_MODE branch. The MCP server name 'alloyium' is IDENTICAL both ways → the §6 launch
#    line + dev-channels (server:alloyium) are UNCHANGED (dev-pm-confirmed full tool-surface parity). shim = the
#    thin Rust a2a-shim (UDS-only; NO NATS/REDIS/HTTP_PORT — the core owns bus/DB; identity = same $ID.seed via
#    shim-signs, §A.5; SUBS_KEY → hello.subsKey). #15 ph5/P2, frozen §A.
# Namespace env for the webhook child (shim gets its namespace from the shared core, so shim
# omits these). Inject only pinned prefixes; unset (prod) → the child uses code defaults. Values
# are simple tokens (no JSON metacharacters) so raw interpolation is safe.
NS_MCP_JSON=""
for _p in A2A_STREAM A2A_SUBJECT_PREFIX A2A_PUBKEY_KEY_PREFIX A2A_PRESENCE_KEY_PREFIX A2A_TOPICS_KEY_PREFIX \
          A2A_SECRET_KEY_PREFIX A2A_DIRECT_ENC_CAP_KEY_PREFIX A2A_PEER_PROTOCOL_KEY_PREFIX \
          A2A_LAUNCHER_KEY_PREFIX A2A_CORE_EPOCH_KEY_PREFIX A2A_BLOB_KEY_PREFIX \
          A2A_CODEX_BUILD_KEY_PREFIX A2A_SKILLS_GLOBAL_KEY; do
  [ -n "${!_p:-}" ] && NS_MCP_JSON="$NS_MCP_JSON  \"$_p\": \"${!_p}\","
done
# These file-reference names are the runtime-config bootstrap protocol, not tunables.
# Share the launcher's enrolled state/anchor domain; never bootstrap a child identity.
# JSON-encode paths because a valid host path can contain quotes or backslashes.
RUNTIME_CONFIG_MCP_JSON="$(python3 - \
  "${RUNTIME_CONFIG_TRUST_FILE:-}" \
  "${RUNTIME_CONFIG_CONSUMER_STATE_FILE:-}" \
  "${RUNTIME_CONFIG_CONSUMER_STATE_KEY_FILE:-}" \
  "${RUNTIME_CONFIG_CONSUMER_ANCHOR_FILE:-}" \
  "${RUNTIME_CONFIG_CONSUMER_ANCHOR_KEY_FILE:-}" <<'PY'
import json
import sys

keys = (
    "RUNTIME_CONFIG_TRUST_FILE",
    "RUNTIME_CONFIG_CONSUMER_STATE_FILE",
    "RUNTIME_CONFIG_CONSUMER_STATE_KEY_FILE",
    "RUNTIME_CONFIG_CONSUMER_ANCHOR_FILE",
    "RUNTIME_CONFIG_CONSUMER_ANCHOR_KEY_FILE",
)
for key, value in zip(keys, sys.argv[1:]):
    if value:
        print(f"  {json.dumps(key)}: {json.dumps(value)},")
PY
)"
MCP="$A2A_DIR/$ID.mcp.json"
if [ "$A2A_MODE" = shim ]; then
  cat > "$MCP" <<JSON
{ "mcpServers": { "alloyium": { "command": "$A2A_SHIM_BIN", "args": [], "env": {
  "A2A_AGENT_ID": "$ID", "A2A_SIG_ALG": "ed25519",
  "A2A_SIGNING_KEY": "$A2A_DIR/$ID.seed",
  "ALLOYIUM_CONTRACT_REQUIRED": "1", "ALLOYIUM_DEPLOYMENT_ID": "$ALLOYIUM_DEPLOYMENT_ID",
  "ALLOYIUM_BUS_ID": "$ALLOYIUM_BUS_ID", "ALLOYIUM_HOST_ID": "$ALLOYIUM_HOST_ID",
  "A2A_CORE_SOCK": "$A2A_CORE_SOCK", "SUBS_KEY": "$SILENT_SUBS",
  "A2A_SHIM_DEBUG": "${A2A_SHIM_DEBUG:-0}" } } } }
JSON
else
  cat > "$MCP" <<JSON
{ "mcpServers": { "alloyium": { "command": "bun", "args": ["$CHANNELS/webhook.ts"], "env": {
  "A2A_ENABLED": "1", "A2A_AGENT_ID": "$ID", "A2A_SIG_ALG": "ed25519",
  "A2A_SIGNING_KEY": "$A2A_DIR/$ID.seed", "A2A_TRANSPORT_AUTH": "none",
  "ALLOYIUM_CONTRACT_REQUIRED": "1", "ALLOYIUM_DEPLOYMENT_ID": "$ALLOYIUM_DEPLOYMENT_ID",
  "ALLOYIUM_BUS_ID": "$ALLOYIUM_BUS_ID", "ALLOYIUM_HOST_ID": "$ALLOYIUM_HOST_ID",
  "NATS_URL": "$NATS_URL", "REDIS_URL": "$REDIS_URL", "BRAIN_URL": "$BRAIN_URL",
$NS_MCP_JSON
$RUNTIME_CONFIG_MCP_JSON
  "HTTP_PORT": "$PORT", "SUBS_KEY": "$SILENT_SUBS" } } } }
JSON
fi

if [ "$KIND" = claude ]; then
  # Claude channels resolve `server:alloyium` against the project MCP config.
  # Keep --mcp-config as a backstop, but also place the generated config in the
  # agent cwd so the channel loader and MCP consent state agree on the server name.
  cp "$MCP" "$RUNDIR/.mcp.json"
fi

# 5b) skill-broadcast wiring (SPEC-A §6). Default-join the global skills topic(s)
#     before the bridge boots so reload() sees them, then auto-load registered
#     global skills into Claude launch context. Both steps are fail-soft: Redis or
#     brain down, empty registry, or malformed registry data never blocks launch.
A2A_DEFAULT_TOPICS="${A2A_DEFAULT_TOPICS:-skills-global}"

_join_topics=()
for _t in $A2A_DEFAULT_TOPICS; do
  if [[ "$_t" =~ ^[a-z0-9-]{1,64}$ ]]; then
    _join_topics+=("$_t")
  else
    echo "  default-join: skipping invalid topic '$_t'"
  fi
done
if "$fixture_bus" && [ "${#_join_topics[@]}" -gt 0 ]; then
  _JOIN_LUA='local v=redis.call("GET",KEYS[1]); local arr; if v==false then arr={} else local ok,d=pcall(cjson.decode,v); if not ok or type(d)~="table" then return redis.error_reply("bad_json") end; arr=d end; for i=1,#ARGV do local t=ARGV[i]; local f=false; for _,x in ipairs(arr) do if x==t then f=true; break end end; if not f then table.insert(arr,t) end end; local enc=cjson.encode(arr); redis.call("SET",KEYS[1],enc); return enc'
  TOPICS_KEY_PREFIX="${A2A_TOPICS_KEY_PREFIX:-alloyium:a2a:topics:}"
  if redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" EVAL "$_JOIN_LUA" 1 "${TOPICS_KEY_PREFIX}$ID" "${_join_topics[@]}" >/dev/null 2>&1; then
    echo "  default-join: ${_join_topics[*]} -> ${TOPICS_KEY_PREFIX}$ID"
  else
    echo "  default-join: redis unavailable or topics key malformed — continuing (agent still launches)"
  fi
fi

SKILLS_GLOBAL_KEY="${A2A_SKILLS_GLOBAL_KEY:-alloyium:a2a:skills:global}"
APPEND_SKILLS=""
if "$fixture_bus" && [ "$KIND" = claude ]; then
  GLOBAL_SKILLS_FILE="$LAUNCHDIR/global-skills.md"
  rm -f "$GLOBAL_SKILLS_FILE"
  _reg="$(redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" HGETALL "$SKILLS_GLOBAL_KEY" 2>/dev/null || true)"
  if [ -n "$_reg" ]; then
    REG="$_reg" BRAIN_URL="http://127.0.0.1:1" OUT="$GLOBAL_SKILLS_FILE" python3 - <<'PY' 2>/dev/null || true
import os, sys, json, urllib.request
flat = [l for l in os.environ.get('REG', '').split('\n') if l != '']
items = [(flat[i], flat[i + 1]) for i in range(0, len(flat) - 1, 2)]
if not items:
    sys.exit(1)
CAP = 32 * 1024
brain = os.environ.get('BRAIN_URL', '').rstrip('/')
parts = ["# Global skills (auto-loaded at launch)\n",
         "Full copy of any skill below via the a2a_skill_get tool: a2a_skill_get <name>.\n\n"]
size = sum(len(p.encode('utf-8')) for p in parts)
truncated = False
for name, meta in items:
    try:
        m = json.loads(meta)
    except Exception:
        m = {}
    src, slug = m.get('source', 'skills'), m.get('slug', '')
    body = m.get('summary', '')
    try:
        with urllib.request.urlopen(f"{brain}/md/{src}/{slug}", timeout=5) as r:
            body = r.read().decode('utf-8', 'replace')
    except Exception:
        pass
    block = f"## {name}\n{body}\n\n"
    b = len(block.encode('utf-8'))
    if size + b > CAP:
        truncated = True
        break
    parts.append(block)
    size += b
if truncated:
    parts.append("\n_(some global skills omitted: launch-context cap reached; fetch the rest with a2a_skill_get.)_\n")
open(os.environ['OUT'], 'w').write(''.join(parts))
PY
    if [ -s "$GLOBAL_SKILLS_FILE" ]; then
      APPEND_SKILLS="--append-system-prompt-file \"$GLOBAL_SKILLS_FILE\""
      echo "  autoload: global skills -> $GLOBAL_SKILLS_FILE"
    fi
  fi
fi

# 5c) Claude settings: EVERY claude agent gets Stop + UserPromptSubmit + PostToolUse hooks that emit
#     signed loop-tied heartbeats — Stop=turn-end beat (loop_seq++), UserPromptSubmit=turn-start beat
#     (in_task; loop_seq++ but PRESERVES the progress clocks), PostToolUse=intra-turn keepalive beat
#     (throttled gap-filler; loop_seq++ + preserved clocks → a long healthy turn never false-trips
#     wedged:loop-dead). #3 hooks/emit-beat.ts + Phase A hooks/emit-turn-start.ts + residual-(b)
#     hooks/emit-keepalive.ts. PM agents also keep ultracode. (codex/claude-gw skip.)
SETTINGS="$A2A_DIR/$ID.settings.json"
if [ "$KIND" = claude ]; then
  HOOK_CMD="env A2A_AGENT_ID=$ID A2A_BEAT_EMITTER_ID=$BEAT_ID A2A_BEAT_SIGNING_KEY=$BEAT_SEED bun $CHANNELS/hooks/emit-beat.ts"
  TURN_START_CMD="env A2A_AGENT_ID=$ID A2A_BEAT_EMITTER_ID=$BEAT_ID A2A_BEAT_SIGNING_KEY=$BEAT_SEED bun $CHANNELS/hooks/emit-turn-start.ts"
  KEEPALIVE_CMD="env A2A_AGENT_ID=$ID A2A_BEAT_EMITTER_ID=$BEAT_ID A2A_BEAT_SIGNING_KEY=$BEAT_SEED bun $CHANNELS/hooks/emit-keepalive.ts"
  if ! python3 - "$SETTINGS" "$HOOK_CMD" "$TURN_START_CMD" "$ID" "$KEEPALIVE_CMD" <<'PY'
import json, os, sys, tempfile
path, command, turn_start_command, agent_id, keepalive_command = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5]
cfg = {}
try:
    with open(path, encoding="utf-8") as f:
        loaded = json.load(f)
    if isinstance(loaded, dict):
        cfg = loaded
except Exception:
    cfg = {}
if agent_id == "pm" or agent_id.endswith("-pm"):
    cfg["ultracode"] = True
hooks = cfg.get("hooks")
if not isinstance(hooks, dict):
    hooks = {}
hooks["Stop"] = [{
    "matcher": "",
    "hooks": [{
        "type": "command",
        "command": command,
    }],
}]
hooks["UserPromptSubmit"] = [{
    "matcher": "",
    "hooks": [{
        "type": "command",
        "command": turn_start_command,
    }],
}]
hooks["PostToolUse"] = [{
    "matcher": "",
    "hooks": [{
        "type": "command",
        "command": keepalive_command,
    }],
}]
cfg["hooks"] = hooks
os.makedirs(os.path.dirname(path), exist_ok=True)
fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix=os.path.basename(path) + ".", text=True)
with os.fdopen(fd, "w", encoding="utf-8") as f:
    json.dump(cfg, f, indent=2, sort_keys=True)
    f.write("\n")
os.replace(tmp, path)
PY
  then
    echo "warn: Claude settings heartbeat hook generation failed for $ID; launching with minimal settings" >&2
    if [ "$ID" = pm ] || [[ "$ID" == *-pm ]]; then
      printf '{"ultracode":true}\n' > "$SETTINGS" 2>/dev/null || true
    else
      printf '{}\n' > "$SETTINGS" 2>/dev/null || true
    fi
  fi
fi

# 6) per-agent launch.sh (no nested-quote hell; the bridge inherits the shell env)
LSH="$LAUNCHDIR/launch.sh"
{
  echo '#!/usr/bin/env bash'
  if [ -n "${A2A_DRY_WIRING:-}" ]; then
    echo "echo 'REFUSE: dry-wiring artifact is not an executable managed worker release' >&2"
    echo 'exit 2'
  fi
  # tmux servers often outlive the operator shell that launched them, so their
  # default environment may not include user-local toolchains such as ~/.bun/bin.
  # Bake the launcher's PATH into the generated script after onboard has already
  # proven that `bun` resolves from this environment.
  printf 'export PATH=%q\n' "$PATH"
  echo "cd \"$RUNDIR\""
  echo "set -a; source \"$A2A_DIR/$ID.a2a.env\"; export HTTP_PORT=$PORT SUBS_KEY=$SILENT_SUBS; set +a"
  # bus/brain endpoints — bake the launcher-RESOLVED (host-aware) values into the AGENT process env
  # so the boot beat + Stop/UserPromptSubmit/PostToolUse beat hooks reach the CORRECT bus on a REMOTE
  # host. The hooks read NATS_URL from THIS process env (NOT mcp.json — that only configures
  # webhook.ts), and src/heartbeat/agent_beat.ts defaults to the nodeb LAN NATS endpoint. Emitted AFTER
  # the .a2a.env source so they win, and
  # mirrors heartbeat-supervisor.sh's component env. Removes the manual `tmux set-environment -g
  # NATS_URL …` remote workaround. On nodeb these now resolve to the compose MESH (top of
  # file) so beats reach the same bus the core uses — the 2026-06-20 default fix.
  # printf %q shell-quotes each value so a metacharacter in an endpoint can't inject at launch
  # (gate hardening — GPT-5.5 P1). #32 residual-(b).
  printf 'export NATS_URL=%q REDIS_URL=%q REDIS_HOST=%q REDIS_PORT=%q BRAIN_URL=%q KAI_HTTP_URL=%q KAI_WS_URL=%q KAI_TOKEN_PATH=%q\n' "$NATS_URL" "$REDIS_URL" "$REDIS_HOST" "$REDIS_PORT" "$BRAIN_URL" "$KAI_HTTP_URL" "$KAI_WS_URL" "$KAI_TOKEN_PATH"
  # Preserve the active bus namespace/protocol settings. Without these, a
  # detached worker can be alive but invisible to a non-default fleet because
  # presence/protocol keys fall back to alloyium:*.
  for _v in ALLOYIUM_CONTRACT_REQUIRED ALLOYIUM_DEPLOYMENT_ID ALLOYIUM_BUS_ID ALLOYIUM_HOST_ID ALLOYIUM_CONTRACT_FINGERPRINT ALLOYIUM_WORKER_POLICY_ID ALLOYIUM_WORKER_PROVIDER ALLOYIUM_RELEASE_COMMIT ALLOYIUM_BUS_SENTINEL_KEY A2A_HOST_ID A2A_STREAM A2A_SUBJECT_PREFIX A2A_TOPICS_KEY_PREFIX A2A_SECRET_KEY_PREFIX A2A_PUBKEY_KEY_PREFIX A2A_PRESENCE_KEY_PREFIX A2A_DIRECT_ENC_CAP_KEY_PREFIX A2A_PEER_PROTOCOL_KEY_PREFIX A2A_CODEX_BUILD_KEY_PREFIX A2A_LAUNCHER_KEY_PREFIX A2A_CORE_EPOCH_KEY_PREFIX A2A_BLOB_KEY_PREFIX A2A_SKILLS_GLOBAL_KEY A2A_DIRECT_ENCRYPTION A2A_PROTOCOL_VERSION A2A_PRODUCT_VERSION A2A_APP_NAME A2A_APP_VERSION A2A_APP_REVISION A2A_BUILD_ID A2A_IMAGE_NAME A2A_IMAGE_TAG A2A_IMAGE_DIGEST A2A_IMAGE_ID A2A_CONTAINER_IMAGE CC_IMAGE_TAG A2A_FEATURES A2A_LOGICAL_HOST A2A_RUNTIME_KIND A2A_MCP_PATH A2A_TRANSPORT_AUTH A2A_MAX_SEND_BYTES A2A_STREAM_MAX_AGE_H A2A_STREAM_MAX_MSG_SIZE A2A_STREAM_MAX_BYTES A2A_STREAM_ENFORCE_LIMITS A2A_CAN_ACCEPT_JOBS CODEX_CLI_VERSION CLAUDE_CLI_VERSION NVIDIA_VISIBLE_DEVICES NVIDIA_DRIVER_CAPABILITIES; do
    if [ -n "${!_v:-}" ]; then printf 'export %s=%q\n' "$_v" "${!_v}"; fi
  done
  # heartbeat beat-emitter env — boot/session id for the Stop-hook + boot beat (the hook
  # subprocess inherits claude's env). A fresh boot id per launch.sh run; session id stable.
  echo "export A2A_BOOT_ID=\"\${A2A_BOOT_ID:-\$(uuidgen 2>/dev/null || bun -e 'console.log(crypto.randomUUID())')}\""
  echo "export A2A_SESSION_ID=\"\${A2A_SESSION_ID:-$SESSION}\""
  echo "export A2A_BEAT_EMITTER_ID=\"$BEAT_ID\""
  echo "export A2A_BEAT_SIGNING_KEY=\"$BEAT_SEED\""
  if [ -n "${A2A_PARENT_AGENT_ID:-}" ]; then printf 'export A2A_PARENT_AGENT_ID=%q\n' "$A2A_PARENT_AGENT_ID"; fi
  if [ -n "${A2A_LAUNCH_AGENT_LABEL:-}" ]; then printf 'export A2A_LAUNCH_AGENT_LABEL=%q\n' "$A2A_LAUNCH_AGENT_LABEL"; fi
  for _v in CODEX_GW_STARTUP_CONFIG_SOURCE CODEX_GW_A2A_TOOLS_REQUIRED CODEX_GW_A2A_TOOLS_STARTUP_TIMEOUT_SEC CODEX_GW_A2A_TOOLS_TOOL_TIMEOUT_SEC CODEX_GW_TURN_TIMEOUT_MS CODEX_GW_MODEL CODEX_GW_EFFORT CODEX_GW_REQUESTED_MODEL CODEX_GW_REQUESTED_EFFORT CODEX_GW_EFFECTIVE_MODEL CODEX_GW_EFFECTIVE_EFFORT CODEX_GW_ROLE CODEX_GW_HTTP_PORT CODEX_GW_HTTP_BIND CODEX_GW_HTTP_TOKEN CODEX_GW_ALLOW_WRITE RUNTIME_CONFIG_LEGACY_SOURCE_FILE CODEX_BUILD_CWD_ROOTS CODEX_GW_CODEX_SANDBOX CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX CODEX_GW_APPROVAL_POLICY CODEX_AGENT_ROLE CODEX_AGENT_PROFILE_ID CODEX_AGENT_SOUL_REF CODEX_AGENT_PROFILE_SOURCE CODEX_AGENT_PROFILE_ROOT CODEX_AGENT_PROFILE_REQUIRED CLAUDE_GW_MODEL CLAUDE_GW_EFFORT CLAUDE_GW_REQUESTED_MODEL CLAUDE_GW_REQUESTED_EFFORT CLAUDE_GW_EFFECTIVE_MODEL CLAUDE_GW_EFFECTIVE_EFFORT CLAUDE_GW_ALLOW_WRITE CLAUDE_GW_SANDBOX CLAUDE_GW_WORKSPACE_WRITE_SANDBOX CLAUDE_GW_APPROVAL_POLICY; do
    if [ -n "${!_v:-}" ]; then printf 'export %s=%q\n' "$_v" "${!_v}"; fi
  done
  if [ "$KIND" = claude ]; then
    # Effort/ultracode posture (verified flags, cc 2.1.177): --effort accepts
    # low|medium|high|xhigh|max; ultracode (xhigh + standing dynamic workflows)
    # is a session setting merged via --settings. PM gets max effort + ultracode;
    # all other claude agents get xhigh. Global ~/.claude/settings.json sets the
    # xhigh floor; these flags layer on top per role.
    # Claude agents always get the detached/no-interactive directive as a
    # system-prompt backstop. Worktree agents additionally get the Fleet Agent
    # Operating Standard (STD_SP, built above). Emit it SINGLE-quoted in launch.sh
    # so any char in the combined prompt ($, ", backtick, …) stays literal;
    # embedded ' is escaped via '\''.
    DETACHED_SP="Detached directive: you are detached. NEVER use AskUserQuestion or self-raised interactive blocking prompts; route decisions, ambiguous choices, and operator-required approvals to agent-1-pm via A2A messaging, then continue only after the A2A answer is available."
    AUTO_ENGAGE_SP=""
    if [ "${A2A_AUTO_ENGAGE:-0}" = "1" ] || [ -n "${A2A_AUTO_ENGAGE_DIRECTIVE:-}" ]; then
      AUTO_ENGAGE_SP="${A2A_AUTO_ENGAGE_DIRECTIVE:-Auto-engage directive: keep processing queued A2A work without parking at engage, priority, or authorization menus. When the operator or agent-1 priority is already stated, choose the matching recommended non-destructive option and continue. Ask only for destructive actions, credential material, live trading/fire/order/executor paths, or genuinely ambiguous choices.}"
    fi
    COMBINED_SP="$DETACHED_SP"
    if [ -n "$WT" ]; then COMBINED_SP="$COMBINED_SP $STD_SP"; fi
    if [ -n "$AUTO_ENGAGE_SP" ]; then
      if [ -n "$COMBINED_SP" ]; then COMBINED_SP="$COMBINED_SP $AUTO_ENGAGE_SP"; else COMBINED_SP="$AUTO_ENGAGE_SP"; fi
    fi
    PROMPT_ARG=""
    if [ -n "$COMBINED_SP" ] && [ -n "${GLOBAL_SKILLS_FILE:-}" ] && [ -s "$GLOBAL_SKILLS_FILE" ]; then
      COMBINED_PROMPT_FILE="$LAUNCHDIR/system-prompt-combined.md"
      python3 - "$COMBINED_PROMPT_FILE" "$COMBINED_SP" "$GLOBAL_SKILLS_FILE" <<'PY'
import sys
out, prompt, skills = sys.argv[1], sys.argv[2], sys.argv[3]
with open(out, "w", encoding="utf-8") as f:
    f.write(prompt.rstrip())
    f.write("\n\n")
    with open(skills, encoding="utf-8") as src:
        f.write(src.read().lstrip())
PY
      printf -v PROMPT_ARG ' --append-system-prompt-file %q' "$COMBINED_PROMPT_FILE"
    elif [ -n "${GLOBAL_SKILLS_FILE:-}" ] && [ -s "$GLOBAL_SKILLS_FILE" ]; then
      printf -v PROMPT_ARG ' --append-system-prompt-file %q' "$GLOBAL_SKILLS_FILE"
    elif [ -n "$COMBINED_SP" ]; then
      _sp=${COMBINED_SP//\'/\'\\\'\'}
      PROMPT_ARG=" --append-system-prompt '$_sp'"
    fi
    DEBUG_ARG=""
    if [ -n "${A2A_CLAUDE_DEBUG_FILE:-}" ]; then
      printf -v DEBUG_ARG ' --debug-file %q' "$A2A_CLAUDE_DEBUG_FILE"
    elif [ "${A2A_CLAUDE_DEBUG:-}" = "1" ] || [ "${A2A_CLAUDE_DEBUG:-}" = "true" ]; then
      DEBUG_ARG=" --debug"
    fi
    # Boot beat: emit ONE signed beat at agent START so the FIRST beat lands inside bootGrace
    # (a >5min first turn would else false-trip wedged:loop-dead). loop_seq=0/booting; fail-soft.
    echo "bun \"$CHANNELS/src/heartbeat/agent_beat.ts\" --phase turn-start --state booting >/dev/null 2>&1 || true"
    if [ "$ID" = pm ] || [[ "$ID" == *-pm ]]; then
      echo "exec claude --name \"$ID\" --effort max --settings \"$SETTINGS\"$PROMPT_ARG --mcp-config \"$MCP\" --dangerously-load-development-channels server:alloyium --disallowedTools AskUserQuestion --dangerously-skip-permissions$DEBUG_ARG"
    else
      echo "exec claude --name \"$ID\" --effort xhigh --settings \"$SETTINGS\"$PROMPT_ARG --mcp-config \"$MCP\" --dangerously-load-development-channels server:alloyium --disallowedTools AskUserQuestion --dangerously-skip-permissions$DEBUG_ARG"
    fi
  elif [ "$KIND" = claude-gw ]; then
    # claude-gw = the claude-gateway bridge: joins the bus as a full-duplex peer and
    # owns a persistent Claude CLI (Opus) stream-json session. Inbound A2A requests
    # become Claude turns. NO Anthropic API key (uses the logged-in OAuth session).
    echo "exec bun \"$CHANNELS/claude_gateway.ts\""
  else
    # codex = a first-class A2A codex agent/gateway: it owns the bus presence/inbox
    # and gives its child codex app-server the A2A/brain/kai/vault MCP tool surface.
    if [ "$A2A_MODE" = shim ]; then
      printf 'export CODEX_GW_A2A_TOOLS_MODE=shim CODEX_GW_A2A_SHIM_BIN=%q A2A_CORE_SOCK=%q CODEX_GW_A2A_TOOLS_REQUIRED=1\n' "$A2A_SHIM_BIN" "$A2A_CORE_SOCK"
    else
      echo "export CODEX_GW_A2A_TOOLS_MODE=webhook"
    fi
    # Every managed Codex worker enters through boot. A launcher-requested child carries the
    # authenticated launcher-request source (exported above) and skips the signed startup load;
    # any other managed worker loads its signed startup snapshot before the gateway imports.
    echo "exec bun \"$CHANNELS/codex_gateway_boot.ts\""
  fi
} > "$LSH"
chmod +x "$LSH"

# A2A_DRY_WIRING materializes the wiring artifacts but skips tmux/agent launch.
if [ -n "${A2A_DRY_WIRING:-}" ]; then
  chmod 600 "$LSH"
  echo "dry-wiring complete: $LSH (APPEND_SKILLS=${APPEND_SKILLS:-none})"
  exit 0
fi

# 7) launch in tmux
tmux new-session -d -s "$SESSION" -n "$ID" "bash '$LSH'"
# Auto-dismiss known one-time Claude prompts so launch is hands-free. This covers the
# dev-channels confirmation and newer TUI/fullscreen renderer upsell.
if [ "$KIND" = claude ]; then
  for _i in $(seq 1 15); do
    sleep 1
    pane="$(tmux capture-pane -t "$SESSION" -p 2>/dev/null || true)"
    if printf '%s\n' "$pane" | grep -Eiq "local development|fullscreen renderer|flicker-free output|Enter to confirm"; then
      tmux send-keys -t "$SESSION" Enter
    fi
  done
fi
echo "✓ launched $KIND agent '$ID' → tmux session '$SESSION' (port $PORT, ramp-silent, pre-trusted)"
echo "  attach:  tmux attach -t $SESSION"
echo "  peers:   a2a-launch --list"
emit_launch_result   # #10794: machine-readable registered cwd for the launcher control-plane
# if-form (not `[ … ] && exec`): a trailing AND-list whose test is false returns 1, so under
# `set -e` the launcher exited 1 on a SUCCESSFUL non-attach launch (callers using `&&`/`||` mis-read
# it as failure). #32 residual-(b) smoke finding (set -e trailing-&&-at-EOF — PR#8 set-u family).
if [ "$ATTACH" = 1 ]; then exec tmux attach -t "$SESSION"; fi
