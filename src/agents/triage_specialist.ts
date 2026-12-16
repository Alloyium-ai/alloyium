#!/usr/bin/env bun
// triage_specialist — launches ONE triage specialist (spec §2 rows 3,5,6),
// selected by A2A_AGENT_ID (or TRIAGE_ROLE):
//
//   pitcher-analysis  → PitcherAnalysis: dispatches a codex.job.request.v1 to the
//                       LIVE codex-gateway over A2A, streams curated partials, and
//                       converts the durable terminal reply into a bounded slice.
//                       It never shells out to `codex exec`.
//   gate-board /      → DataSpecialist: reads its read-only source-of-truth and
//   position-exposure   returns a bounded slice reply. The production reader (DB/
//                       API/Redis) is injected here; absent one it returns a
//                       conservative degraded slice.
//
// Env: TRIAGE_ROLE (override id→role), TRIAGE_CODEX_GATEWAY (default 'codex-gw'),
//      TRIAGE_OPERATOR_RELAY (default 'operator-relay'), TRIAGE_DEADLINE_MS.
import { A2AChannel } from '../transport/a2a-channel.ts'
import { A2ABus } from '../../triage/bus.ts'
import { DataSpecialist, PitcherAnalysis } from '../../triage/specialists.ts'
import type { Slice } from '../../triage/schemas.ts'

const AGENT_ID = process.env.A2A_AGENT_ID ?? 'gate-board'
const ROLE = process.env.TRIAGE_ROLE ?? AGENT_ID
const CODEX_GATEWAY = process.env.TRIAGE_CODEX_GATEWAY ?? 'codex-gw'
const OPERATOR_RELAY = process.env.TRIAGE_OPERATOR_RELAY ?? 'operator-relay'
const DEADLINE_MS = Number(process.env.TRIAGE_DEADLINE_MS ?? 8000)
const log = (...a: any[]) => console.error(`[triage-specialist ${AGENT_ID}]`, ...a)

const ROLE_TO_SLICE: Record<string, Slice> = {
  'pitcher-analysis': 'pitcher_analysis',
  'gate-board': 'gate_board',
  'position-exposure': 'position_exposure',
}

let handler: { handle: (c: string, a: any) => Promise<void> }
const a2a = new A2AChannel(async (content, attrs) => { await handler.handle(content, attrs as any) }, { enabled: true, agentId: AGENT_ID })
const bus = new A2ABus(AGENT_ID, a2a)

if (ROLE === 'pitcher-analysis') {
  handler = new PitcherAnalysis(bus, { codexGateway: CODEX_GATEWAY, operatorRelay: OPERATOR_RELAY, deadlineMs: DEADLINE_MS })
} else {
  const slice = ROLE_TO_SLICE[ROLE]
  if (!slice) { log(`FATAL: unknown role '${ROLE}' (want pitcher-analysis|gate-board|position-exposure). Exiting.`); process.exit(2) }
  // Production wires a read-only reader here; default is the conservative degraded reply.
  handler = new DataSpecialist(slice, bus)
}

await a2a.start()
if (!a2a.isStarted()) { log(`FATAL: could not join the bus as '${AGENT_ID}'. Exiting.`); process.exit(1) }
log(`bus joined as '${AGENT_ID}' (role '${ROLE}')${ROLE === 'pitcher-analysis' ? ` → codex-gateway '${CODEX_GATEWAY}'` : ''}`)

for (const sig of ['SIGTERM', 'SIGINT'] as const) process.on(sig, async () => { await a2a.stop().catch(() => {}); process.exit(0) })
