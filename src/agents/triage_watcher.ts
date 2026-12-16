#!/usr/bin/env bun
// triage_watcher — the `triage-watcher` A2A agent (spec §2 row 1).
//
// Consumes `polymarket.ramp.alert` from JetStream stream `RAMP_ALERTS` via a
// durable pull consumer (read-only ops plane), dedupes on the durable sequence,
// and relays each alert onto the A2A bus: a best-effort `topic:triage` broadcast
// plus a durable direct copy to `triage-coordinator`. It publishes ONLY on
// `alloyium.a2a.>` (via A2AChannel) and never touches an execution subject.
//
// Env (alongside the standard A2A_* / NATS_URL / REDIS_URL from a2a/*.a2a.env):
//   TRIAGE_COORDINATOR  default 'triage-coordinator'
//   RAMP_STREAM         default 'RAMP_ALERTS'
//   RAMP_SUBJECT        default 'polymarket.ramp.alert'
//   RAMP_CONSUMER       default 'a2a-triage-watcher'
import { connect, AckPolicy, DeliverPolicy } from 'nats'
import { A2AChannel } from '../transport/a2a-channel.ts'
import { A2ABus } from '../../triage/bus.ts'
import { TriageWatcher, type RawRampAlert } from '../../triage/watcher.ts'

const AGENT_ID = process.env.A2A_AGENT_ID ?? 'triage-watcher'
const COORDINATOR = process.env.TRIAGE_COORDINATOR ?? 'triage-coordinator'
const RAMP_STREAM = process.env.RAMP_STREAM ?? 'RAMP_ALERTS'
const RAMP_SUBJECT = process.env.RAMP_SUBJECT ?? 'polymarket.ramp.alert'
const RAMP_CONSUMER = process.env.RAMP_CONSUMER ?? 'a2a-triage-watcher'
const NATS_URL = process.env.NATS_URL ?? 'nats://127.0.0.1:4222'
const log = (...a: any[]) => console.error(`[triage-watcher ${AGENT_ID}]`, ...a)

const a2a = new A2AChannel(async () => {}, { enabled: true, agentId: AGENT_ID }) // producer-only
await a2a.start()
if (!a2a.isStarted()) { log(`FATAL: could not join the bus as '${AGENT_ID}'. Exiting.`); process.exit(1) }
const bus = new A2ABus(AGENT_ID, a2a)
const watcher = new TriageWatcher(bus, { coordinatorId: COORDINATOR })
log(`bus joined as '${AGENT_ID}' → coordinator '${COORDINATOR}'`)

// Read-only ops-plane consumer for the durable ramp stream.
let ops: Awaited<ReturnType<typeof connect>> | null = null
async function consumeRamp(): Promise<void> {
  ops = await connect({ servers: NATS_URL, name: `${AGENT_ID}-ramp` })
  const jsm = await ops.jetstreamManager()
  try {
    await jsm.consumers.info(RAMP_STREAM, RAMP_CONSUMER)
  } catch {
    await jsm.consumers.add(RAMP_STREAM, {
      durable_name: RAMP_CONSUMER, filter_subject: RAMP_SUBJECT,
      deliver_policy: DeliverPolicy.New, ack_policy: AckPolicy.Explicit,
    }).catch((e) => log('ramp consumer add failed', e))
  }
  const js = ops.jetstream()
  const consumer = await js.consumers.get(RAMP_STREAM, RAMP_CONSUMER)
  const messages = await consumer.consume()
  log(`consuming ${RAMP_STREAM}/${RAMP_SUBJECT} via durable '${RAMP_CONSUMER}'`)
  for await (const m of messages) {
    try {
      const raw = JSON.parse(new TextDecoder().decode(m.data)) as Record<string, any>
      const alert: RawRampAlert = { source_sequence: m.seq, ...raw, game_pk: raw.game_pk ?? raw.game?.game_pk }
      const r = await watcher.onRampAlert(alert)
      log(`seq ${m.seq} → ${r.triage_id}${r.deduped ? ' (dup)' : ` broadcast=${r.broadcast} direct=${r.direct}`}`)
      m.ack()
    } catch (e) { log('ramp msg error', e); m.ack() } // advisory only — never block the consumer
  }
}
consumeRamp().catch((e) => log('FATAL ramp consumer:', e))

for (const sig of ['SIGTERM', 'SIGINT'] as const) process.on(sig, async () => {
  try { await ops?.drain() } catch {}
  await a2a.stop().catch(() => {}); process.exit(0)
})
