#!/usr/bin/env bash
# heartbeat-supervisor — standing dual-mode heartbeat safety supervisor runner.
#
# Phase A only SHIPS this runner; do NOT start it in Phase A.
#   Phase B: start with SUPERVISOR_MODE=observe (detector only; classify + out-of-band alert; ZERO actuation).
#   Phase C: flip SUPERVISOR_MODE=active (also starts the Layer-2 actuator; opt-in/safety-gated recovery).
#
# Authored by codex/GPT-5.5 (Model-B) for Operator Directive #32 Phase A; integrated + cadence-policy
# (task-32 decision X) + reviewed by launcher-pm. src/heartbeat/wedge_detector.ts + src/heartbeat/layer2_supervisor.ts are #3 (merged).
set -euo pipefail

CHANNELS="${CHANNELS:-/workspaces}"
A2A_DIR="$CHANNELS/a2a"

# Same dev-bus authority as a2a-launch.sh. Never infer the A2A deployment from
# the physical host: nodeb and nodec workers still target nodea (.45).
: "${NATS_URL:=nats://127.0.0.1:4222}"
: "${REDIS_URL:=redis://127.0.0.1:16379}"
: "${REDIS_HOST:=127.0.0.1}"; : "${REDIS_PORT:=16379}"
: "${BRAIN_URL:=http://127.0.0.1:8787}"
: "${ALLOYIUM_DEPLOYMENT_ID:=dev}"
if [[ -z "${ALLOYIUM_HOST_ID:-}" ]]; then
  case "$(hostname -s 2>/dev/null || true)" in
    nodea|nodeb|nodec) ALLOYIUM_HOST_ID="$(hostname -s)" ;;
    *) echo 'ALLOYIUM_HOST_ID must be set to nodea, nodeb, or nodec' >&2; exit 2 ;;
  esac
fi
export ALLOYIUM_DEPLOYMENT_ID ALLOYIUM_HOST_ID NATS_URL REDIS_URL
contract_exports="$(bun "$CHANNELS/deployment_contract.ts" shell)" || {
  echo 'heartbeat supervisor refused an invalid dev deployment contract' >&2
  exit 2
}
eval "$contract_exports"

# Cadence policy (task-32 decision X — tune the detector window so slow idle /loop
# agents don't false-trip wedged:loop-dead). 15min cadence × 4 missed = 60min loop-dead
# window; tolerates ~45min idle ticks comfortably. Env-overridable (ops/dev-pm tunable).
: "${WEDGE_BEAT_CADENCE_MS:=900000}"   # 15 min
: "${WEDGE_MISSED_BEATS:=4}"           # ×4 = 60 min loop-dead window
# planeFreshMs MUST be decoupled from cadence (dev-pm landmine): its cadence-derived
# default (cadence×2 = 30min) ≈ the soft 30min idle-tick max, so an idle fleet would drop
# the global fresh-beat ratio → the plane-health gate reads "plane unhealthy" → MASS alarm
# suppression (it stops flagging real wedges). 45min comfortably exceeds the soft idle max.
: "${WEDGE_PLANE_FRESH_MS:=2700000}"   # 45 min — explicit, NOT cadence-derived
# bootGrace belt: a new agent's first turn-END beat can land >5min after presence (a >5min
# first turn) → false loop-dead. Primary fix is the boot beat the launcher emits at START;
# this 15min grace is the belt-and-suspenders.
: "${WEDGE_BOOT_GRACE_MS:=900000}"     # 15 min

SUPERVISOR_MODE="${SUPERVISOR_MODE:-observe}"
case "$SUPERVISOR_MODE" in
  observe|active) ;;
  *) echo "bad SUPERVISOR_MODE '$SUPERVISOR_MODE' (observe|active)"; exit 2 ;;
esac

# --check (or SUPERVISOR_CHECK=1): side-effect-free DRY-RUN — print the start PLAN for this mode
# (which components WOULD start) and exit 0, WITHOUT onboarding, writing run-scripts, or starting any
# tmux session. Smokes the safety-critical mode-gating (observe = hard zero-actuation; active = Layer-2
# actuator started) in the gate without touching shared Redis/NATS/tmux. #32 residual-(b) / PR#8 P2(2).
CHECK="${SUPERVISOR_CHECK:-0}"
for a in "$@"; do [ "$a" = "--check" ] && CHECK=1; done

# Out-of-band (NON-NATS) alert sink: a bus-down condition can't be reported over the bus,
# so detector classifications + recovery actions are appended to this file (+ tmux pane).
WEDGE_ALERT_LOG="${WEDGE_ALERT_LOG:-/var/tmp/alloyium/heartbeat-supervisor.log}"
WEDGE_RUN_DIR="$(dirname "$WEDGE_ALERT_LOG")"
# --check stays side-effect-free: don't create the run dir / touch the alert log.
if [ "$CHECK" != 1 ]; then mkdir -p "$WEDGE_RUN_DIR"; : >> "$WEDGE_ALERT_LOG"; fi

[ -d "$CHANNELS" ] || { echo "CHANNELS not found: $CHANNELS"; exit 2; }

started=()
skipped=()

onboard_if_missing() {
  local id="$1"
  if [ "$CHECK" = 1 ]; then
    { [ -f "$A2A_DIR/$id.seed" ] && [ -f "$A2A_DIR/$id.a2a.env" ]; } \
      || echo "  ($id: identity/env not present on this host — would onboard at real start)"
    return 0
  fi
  if [ ! -f "$A2A_DIR/$id.seed" ]; then
    echo "onboarding $id …"
    ( cd "$CHANNELS" && bun run onboard "$id" --transport none >/dev/null ) \
      || { echo "warn: onboard failed for $id; not starting it" >&2; return 1; }
  fi
  [ -f "$A2A_DIR/$id.a2a.env" ] || { echo "warn: missing $A2A_DIR/$id.a2a.env; not starting $id" >&2; return 1; }
}

start_component() {
  local id="$1" session="$2" ts="$3"
  if [ "$CHECK" = 1 ]; then
    echo "  would-start: $id  (mode=$SUPERVISOR_MODE, session=$session, entry=$ts)"
    started+=("$id")
    return 0
  fi
  local run="$WEDGE_RUN_DIR/$id.sh"

  if tmux has-session -t "$session" 2>/dev/null; then
    echo "  $id: session $session already running → skip"
    skipped+=("$id:already-running")
    return 0
  fi

  cat > "$run" <<SH
#!/usr/bin/env bash
cd "$CHANNELS"
exec >> "$WEDGE_ALERT_LOG" 2>&1
set -a
source "$A2A_DIR/$id.a2a.env"
set +a
unset A2A_DEV_NO_AUTH
export CHANNELS="$CHANNELS"
export NATS_URL="$NATS_URL"
export REDIS_URL="$REDIS_URL"
export REDIS_HOST="$REDIS_HOST"
export REDIS_PORT="$REDIS_PORT"
export BRAIN_URL="$BRAIN_URL"
export ALLOYIUM_DEPLOYMENT_ID=dev
export ALLOYIUM_HOST_ID="$ALLOYIUM_HOST_ID"
eval "\$(bun \"$CHANNELS/deployment_contract.ts\" shell)"
export SUBS_KEY="alloyium:a2a:silent-subs:$id"
export WEDGE_BEAT_CADENCE_MS="$WEDGE_BEAT_CADENCE_MS"
export WEDGE_MISSED_BEATS="$WEDGE_MISSED_BEATS"
export WEDGE_PLANE_FRESH_MS="$WEDGE_PLANE_FRESH_MS"
export WEDGE_BOOT_GRACE_MS="$WEDGE_BOOT_GRACE_MS"
exec bun "$ts"
SH
  chmod +x "$run"

  tmux new-session -d -s "$session" -n "$id" "bash '$run'"
  echo "  $id: started → tmux session $session"
  started+=("$id")
}

echo "== heartbeat-supervisor =="
echo "mode:       $SUPERVISOR_MODE"
echo "alert-log:  $WEDGE_ALERT_LOG  (out-of-band, non-NATS)"
echo "cadence:    WEDGE_BEAT_CADENCE_MS=$WEDGE_BEAT_CADENCE_MS WEDGE_MISSED_BEATS=$WEDGE_MISSED_BEATS (loop-dead window ≈ $(( WEDGE_BEAT_CADENCE_MS * WEDGE_MISSED_BEATS / 60000 ))min)"
echo "bus:        NATS_URL=$NATS_URL REDIS_URL=$REDIS_URL REDIS_HOST=$REDIS_HOST REDIS_PORT=$REDIS_PORT BRAIN_URL=$BRAIN_URL"
[ "$CHECK" = 1 ] && echo "CHECK:      --check DRY-RUN — printing start plan only (no onboard / no tmux / no actuation)"
echo

# Detector ALWAYS runs (pure-advisory: classify + alert; safe in both modes).
if onboard_if_missing "wedge-detector"; then
  start_component "wedge-detector" "a2a-wedge-detector" "$CHANNELS/src/heartbeat/wedge_detector.ts"
else
  skipped+=("wedge-detector:onboard-or-env-failed")
fi

# Layer-2 actuator runs ONLY in active mode. Observe mode = the actuator process is NOT
# started → hard zero-actuation (no recovery can fire even if a per-agent opt-in exists).
if [ "$SUPERVISOR_MODE" = active ]; then
  if onboard_if_missing "layer2-supervisor"; then
    start_component "layer2-supervisor" "a2a-layer2-supervisor" "$CHANNELS/src/heartbeat/layer2_supervisor.ts"
  else
    skipped+=("layer2-supervisor:onboard-or-env-failed")
  fi
else
  # Observe mode does not START the actuator. For a HARD zero-actuation guarantee also detect an
  # actuator left running from a prior active start (it would keep actuating) — warn LOUDLY.
  if tmux has-session -t a2a-layer2-supervisor 2>/dev/null; then
    echo "  ⚠⚠ WARNING: observe mode, but tmux session 'a2a-layer2-supervisor' is ALREADY RUNNING —"
    echo "     observe does NOT stop it; recovery can still fire. For true zero-actuation, kill it:"
    echo "       tmux kill-session -t a2a-layer2-supervisor"
    skipped+=("layer2-supervisor:OBSERVE-BUT-ACTUATOR-ALREADY-RUNNING")
  else
    echo "  layer2-supervisor: not started (observe mode; hard zero-actuation)"
    skipped+=("layer2-supervisor:observe-mode")
  fi
fi

echo
echo "started: ${started[*]:-(none)}"
echo "skipped: ${skipped[*]:-(none)}"
echo "alert sink: $WEDGE_ALERT_LOG"
