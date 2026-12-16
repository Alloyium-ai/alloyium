#!/usr/bin/env bun
// triage_coordinator — the `triage-coordinator` A2A agent (spec §2 row 2).
//
// Receives durable `triage.alert.v1` handoffs, fans out one `triage.slice.request.v1`
// per specialist, correlates replies by `corr`, and emits ONE `triage.readout.v1`
// to `operator-relay` when every expected slice is in or the deadline elapses.
// Advisory-only: any slice/readout candidate that fails the advisory guard is
// dropped. It never fires.
//
// Env: TRIAGE_OPERATOR_RELAY (default 'operator-relay'),
//      TRIAGE_DEADLINE_MS (default 8000).
import { A2AChannel } from '../transport/a2a-channel.ts'
import { A2ABus } from '../../triage/bus.ts'
import { TriageCoordinator } from '../../triage/coordinator.ts'

const AGENT_ID = process.env.A2A_AGENT_ID ?? 'triage-coordinator'
const OPERATOR_RELAY = process.env.TRIAGE_OPERATOR_RELAY ?? 'operator-relay'
const DEADLINE_MS = Number(process.env.TRIAGE_DEADLINE_MS ?? 8000)
const log = (...a: any[]) => console.error(`[triage-coordinator ${AGENT_ID}]`, ...a)

let coordinator: TriageCoordinator
const a2a = new A2AChannel(async (content, attrs) => { await coordinator.handle(content, attrs as any) }, { enabled: true, agentId: AGENT_ID })
const bus = new A2ABus(AGENT_ID, a2a)
coordinator = new TriageCoordinator(bus, {
  operatorRelay: OPERATOR_RELAY, deadlineMs: DEADLINE_MS,
  onReadout: (r) => log(`readout ${r.triage_id} status=${r.status} stance=${r.operator_decision_frame.stance} missing=[${r.missing_slices.join(',')}]`),
})

await a2a.start()
if (!a2a.isStarted()) { log(`FATAL: could not join the bus as '${AGENT_ID}'. Exiting.`); process.exit(1) }
log(`bus joined as '${AGENT_ID}' → operator-relay '${OPERATOR_RELAY}', deadline ${DEADLINE_MS}ms`)

for (const sig of ['SIGTERM', 'SIGINT'] as const) process.on(sig, async () => { await a2a.stop().catch(() => {}); process.exit(0) })
