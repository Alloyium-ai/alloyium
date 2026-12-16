#!/usr/bin/env bun
// Claude UserPromptSubmit hook — emits a signed turn-START "keepalive" beat: it ADVANCES
// loop_seq (so the detector ingests it and sees the agent went active) and carries
// state:'in_task', but the 'keepalive' phase PRESERVES last_turn_ts + last_progress_ts so a
// mid-turn beat can never mask wedged:long-turn / wedged:stale-goal-spin. Pairs with the
// Stop hook (hooks/emit-beat.ts, turn-end) for loop-tied liveness. Authored by codex/GPT-5.5
// (Model-B, Operator Directive #32 Phase A); integrated + reviewed by launcher-pm.
import { emitBeat, type AgentBeatState } from '../src/heartbeat/agent_beat.ts'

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
const state = 'in_task' as AgentBeatState
const stopHookActive =
  process.env.A2A_STOP_HOOK_ACTIVE === '1' ||
  process.env.A2A_STOP_HOOK_ACTIVE === 'true' ||
  hook.stop_hook_active === true

const result = await emitBeat({
  // 'turn-start' (not 'keepalive'): advances loop_seq (detector ingests it → marks active) AND
  // resets turn_start_ts=now so a fresh turn after a long idle does NOT false-trip wedged:long-turn,
  // while preserving last_turn_ts/last_progress_ts (no masking). Panel P1a/P2 fix.
  phase: 'turn-start',
  state,
  stop_hook_active: stopHookActive,
  driver_mode: process.env.A2A_DRIVER_MODE === 'goal' ? 'goal' : 'loop',
  goal_id: process.env.A2A_GOAL_ID || hook.goal_id,
  goal_epoch: process.env.A2A_GOAL_EPOCH ? Number(process.env.A2A_GOAL_EPOCH) : hook.goal_epoch,
  inbox_depth: process.env.A2A_INBOX_DEPTH ? Number(process.env.A2A_INBOX_DEPTH) : hook.inbox_depth,
  task_ids: process.env.A2A_TASK_IDS ? process.env.A2A_TASK_IDS.split(',').filter(Boolean) : hook.task_ids,
  emitter_id: process.env.A2A_BEAT_EMITTER_ID,
  signing_key_path: process.env.A2A_BEAT_SIGNING_KEY,
})

console.error(`[emit-turn-start] ${JSON.stringify(result.ok && result.beat ? { ok: true, loop_seq: result.beat.loop_seq, agent_id: result.beat.agent_id } : result)}`)
process.exit(0)
