#!/usr/bin/env bun
// Claude PostToolUse hook — emits a signed intra-turn 'keepalive' beat so a LONG, healthy turn
// (many tool calls, or a slow one) keeps loop_seq advancing and never false-trips
// wedged:loop-dead at the detector's loop-dead window (cadence × missed, ~60min in prod).
//
// The 'keepalive' phase (agent_beat.ts) ADVANCES loop_seq — refreshing the detector's monotonic
// receive clock so loop-dead does not fire — but PRESERVES turn_start_ts / last_turn_ts /
// last_progress_ts, so it can NEVER mask wedged:long-turn or wedged:stale-goal-spin on a genuinely
// stuck agent. PostToolUse is the SOUND trigger: it fires only while the agent is actively running
// a turn, so (unlike a free-running wall-clock emitter) it cannot keep a dead-but-process-alive
// loop looking live. THROTTLED to a gap-filler via A2A_KEEPALIVE_MIN_INTERVAL_MS (default 5min) so
// per-tool-call firing can't spam the bus or add NATS latency to every tool call.
//
// Pairs with hooks/emit-turn-start.ts (UserPromptSubmit, turn-start) + hooks/emit-beat.ts (Stop,
// turn-end). Operator Directive #32 residual-(b) (Phase A spec residual debt #1). Fail-soft: any
// error is swallowed and the hook exits 0 so it never blocks a tool result.
import { emitBeat, type AgentBeatState, type EmitBeatResult } from '../src/heartbeat/agent_beat.ts'

/** Optional JSON payload accepted on stdin from a Claude hook wrapper. */
type HookInput = {
  goal_id?: string
  goal_epoch?: number
  inbox_depth?: number
  task_ids?: string[]
  stop_hook_active?: boolean
}

async function readHookInput(): Promise<HookInput> {
  if (process.stdin.isTTY) return {}
  try {
    const text = await Bun.stdin.text()
    return text.trim() ? JSON.parse(text) : {}
  } catch {
    return {}
  }
}

const hook = await readHookInput()
// state:'in_task' — a keepalive only ever fires mid-turn (PostToolUse), so the agent is actively
// working. NOT 'idle': an idle keepalive would read as idle-ok / reset the spin counter and mask a
// real wedge. The detector excludes keepalives from stale_progress_cadences by their preserved-clock
// signature (wedge_detector.ts), so reporting in_task here cannot false-trip stale-goal-spin.
const state = 'in_task' as AgentBeatState
const stopHookActive =
  process.env.A2A_STOP_HOOK_ACTIVE === '1' ||
  process.env.A2A_STOP_HOOK_ACTIVE === 'true' ||
  hook.stop_hook_active === true

// Throttle interval: finite, non-negative, and CLAMPED below the loop-dead window (≤10min ≪ the
// ~60min window) so a fat-fingered/huge value (e.g. Infinity) can't suppress keepalives long enough
// to reintroduce false loop-dead. 0 = throttle disabled (emit every call). Invalid → 5min default.
// #32 residual-(b) gate (GPT-5.5 P2).
const rawKa = Number(process.env.A2A_KEEPALIVE_MIN_INTERVAL_MS)
const minIntervalMs = Number.isFinite(rawKa) && rawKa >= 0 ? Math.min(rawKa, 600_000) : 300_000

// Hard per-tool-call timeout (belt over agent_beat's connect/flush timeouts): PostToolUse runs after
// EVERY tool call, so a degraded bus must never stall a tool result for long. On timeout: log + exit 0
// (fail-soft — a dropped keepalive is harmless, the next fires). #32 gate (GPT-5.5 + Opus P1).
const rawHt = Number(process.env.A2A_KEEPALIVE_HOOK_TIMEOUT_MS)
const hookTimeoutMs = Number.isFinite(rawHt) && rawHt > 0 ? rawHt : 5000
const result: EmitBeatResult = await Promise.race([
  emitBeat({
    phase: 'keepalive',
    state,
    min_interval_ms: minIntervalMs,
    stop_hook_active: stopHookActive,
    driver_mode: process.env.A2A_DRIVER_MODE === 'goal' ? 'goal' : 'loop',
    goal_id: process.env.A2A_GOAL_ID || hook.goal_id,
    goal_epoch: process.env.A2A_GOAL_EPOCH ? Number(process.env.A2A_GOAL_EPOCH) : hook.goal_epoch,
    inbox_depth: process.env.A2A_INBOX_DEPTH ? Number(process.env.A2A_INBOX_DEPTH) : hook.inbox_depth,
    task_ids: process.env.A2A_TASK_IDS ? process.env.A2A_TASK_IDS.split(',').filter(Boolean) : hook.task_ids,
    emitter_id: process.env.A2A_BEAT_EMITTER_ID,
    signing_key_path: process.env.A2A_BEAT_SIGNING_KEY,
  }),
  new Promise<EmitBeatResult>((resolve) => setTimeout(() => resolve({ ok: false, error: `keepalive_hook_timeout_${hookTimeoutMs}ms` }), hookTimeoutMs)),
])

console.error(`[emit-keepalive] ${JSON.stringify(
  result.ok
    ? (result.beat
        ? { ok: true, loop_seq: result.beat.loop_seq, agent_id: result.beat.agent_id }
        : { ok: true, skipped: result.skipped, reason: result.reason })
    : result,
)}`)
process.exit(0)
