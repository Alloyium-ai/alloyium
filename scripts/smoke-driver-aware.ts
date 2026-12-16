#!/usr/bin/env bun
// Smoke: dry-run classifyAgent for a SERVICE-mode and a LOOP-mode agent and prove the driver-aware
// fix (#32 residual-a) — a service is service-alive (never false loop-dead) while a /loop agent keeps
// loop-tied liveness. PURE: no Redis/NATS/bus. Run: `bun scripts/smoke-driver-aware.ts`.
// Self-checking per ops-specs/standards/2026-06-17-smoke-run-runnable-artifacts-gate.
import {
  classifyAgent,
  loadDetectorConfig,
  type DetectorAgentState,
  type PresenceRecord,
} from '../src/heartbeat/wedge_detector.ts'

const now = Date.parse('2026-06-17T12:00:00.000Z')
const iso = (ms: number) => new Date(ms).toISOString()
const config = loadDetectorConfig({ WEDGE_MIN_CADENCE_MS: '0' })
// A receive time old enough that a LOOP agent would be wedged:loop-dead — proves the SERVICE agent
// is spared by driver-awareness, not merely by being fresh.
const staleRecvMs = now - config.beatCadenceMs * config.missedBeats - 1_000

type LastBeat = NonNullable<DetectorAgentState['last_beat']>

function presence(): PresenceRecord {
  return { token: 't', host: 'nodeb', started_at: iso(now - config.bootGraceMs - 1_000), last_seen: iso(now) }
}

function beat(agent_id: string, driver_mode: LastBeat['driver_mode'], state: LastBeat['state'], task_ids: string[]): LastBeat {
  return {
    schema: 'agent.beat.v1', agent_id, host: 'nodeb', boot_id: 'b', session_id: 's',
    loop_seq: 5, turn_start_ts: iso(now - 1_000), last_turn_ts: iso(now - 500), last_progress_ts: iso(now - 500),
    driver_mode, stop_hook_active: false, state, inbox_depth: 0, task_ids,
  }
}

function stateFor(b: LastBeat, recvMs: number): DetectorAgentState {
  return {
    agent_id: b.agent_id, boot_id: b.boot_id, session_id: b.session_id,
    presence_started_at: iso(now - config.bootGraceMs - 1_000),
    first_presence_seen_ms: now - config.bootGraceMs - 1_000,
    last_recv_ms: recvMs, last_loop_seq: b.loop_seq, last_loop_seq_advance_ms: recvMs,
    stale_progress_cadences: 0, missed_count: 0, last_beat: b, updated_ms: recvMs,
  }
}

const rows = [
  {
    id: 'codex-gw (service, stale beat)',
    res: classifyAgent({
      now, state: stateFor(beat('codex-gw', 'service', 'idle', []), staleRecvMs),
      presence: presence(), expectedSilent: false, planeHealthy: true, config, livenessClass: 'service',
    }),
  },
  {
    id: 'dev-pm (loop, fresh beat)',
    res: classifyAgent({
      now, state: stateFor(beat('dev-pm', 'loop', 'idle', []), now - 1_000),
      presence: presence(), expectedSilent: false, planeHealthy: true, config, livenessClass: 'loop',
    }),
  },
]

console.log('id'.padEnd(34), 'class'.padEnd(18), 'reason')
console.log('-'.repeat(34), '-'.repeat(18), '-'.repeat(40))
for (const r of rows) console.log(r.id.padEnd(34), r.res.class.padEnd(18), r.res.reason)
console.log()

const service = rows[0].res
const loop = rows[1].res
const serviceOk = service.class === 'service-alive' && !service.alert
const loopOk = loop.class === 'healthy' || loop.class === 'idle-ok'
const serviceFalseWedge = service.class.startsWith('wedged:')

if (serviceFalseWedge || !serviceOk || !loopOk) {
  console.log(`SMOKE FAIL — service=${service.class} (expected service-alive), loop=${loop.class} (expected healthy|idle-ok)`)
  process.exit(1)
}
console.log(`SMOKE PASS — service=${service.class} (no false loop-dead), loop=${loop.class} (loop-tied liveness intact)`)
