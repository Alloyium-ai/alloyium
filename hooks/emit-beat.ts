#!/usr/bin/env bun
import { emitBeat, type AgentBeatState } from '../src/heartbeat/agent_beat.ts'

/** Optional JSON payload accepted on stdin from a Claude hook wrapper. */
type HookInput = {
  state?: string
  goal_id?: string
  goal_epoch?: number
  inbox_depth?: number
  task_ids?: string[]
  progress?: boolean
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
const state = (process.env.A2A_BEAT_STATE || hook.state || 'idle') as AgentBeatState
const stopHookActive =
  process.env.A2A_STOP_HOOK_ACTIVE === '1' ||
  process.env.A2A_STOP_HOOK_ACTIVE === 'true' ||
  hook.stop_hook_active === true

const result = await emitBeat({
  phase: 'turn-end',
  state,
  stop_hook_active: stopHookActive,
  driver_mode: process.env.A2A_DRIVER_MODE === 'goal' ? 'goal' : 'loop',
  goal_id: process.env.A2A_GOAL_ID || hook.goal_id,
  goal_epoch: process.env.A2A_GOAL_EPOCH ? Number(process.env.A2A_GOAL_EPOCH) : hook.goal_epoch,
  inbox_depth: process.env.A2A_INBOX_DEPTH ? Number(process.env.A2A_INBOX_DEPTH) : hook.inbox_depth,
  task_ids: process.env.A2A_TASK_IDS ? process.env.A2A_TASK_IDS.split(',').filter(Boolean) : hook.task_ids,
  progress: process.env.A2A_BEAT_PROGRESS === '1' || process.env.A2A_BEAT_PROGRESS === 'true' || hook.progress === true,
  emitter_id: process.env.A2A_BEAT_EMITTER_ID,
  signing_key_path: process.env.A2A_BEAT_SIGNING_KEY,
})

console.error(`[emit-beat] ${JSON.stringify(result.ok && result.beat ? { ok: true, loop_seq: result.beat.loop_seq, agent_id: result.beat.agent_id } : result)}`)
process.exit(0)
