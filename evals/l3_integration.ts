// L3 — cross-spec INTEGRATION evals. Where L0/L1/L2 each exercised one spec's
// mechanics in an isolated fleet, L3 wires a real DEPENDENCY CHAIN over the bus
// and proves it survives partial failure: a triage requester → the codex-gateway
// contract → a codex result, plus graceful degradation when the gateway is gone
// and budget-aware admission. This is the EVAL-F002 / "zero cross-spec integration
// tests" gap the spec review called out.
//
// The codex side is the real `MockAppServer` (evals/codex_appserver_mock.ts) — a
// drop-in for the spawned `codex app-server` stdio JSON-RPC child. We drive it via
// a small in-test JSON-RPC client (`MockClient`) that mirrors codex_gateway.ts's
// own `CodexAppServer` reader, so the mock's real method surface (rateLimits,
// thread/start, streamed deltas, turn/completed, error injection) is exercised.
//
// The GATEWAY itself is a SCRIPTED state machine (the PLUG POINT, exactly as in
// l1/l2): `serveJob` reimplements codex_gateway.ts's canonical contract
// (codex.job.request → accepted|rejected → delta* → completed|failed) so the
// scoring is contract-shaped and bus-isolated. We do NOT import codex_gateway.ts
// top-level here: it hardcodes the production `alloyium.a2a.` prefix + `ALLOYIUM_A2A`
// stream and `process.exit`s on start, which would defeat the harness's per-fleet
// isolation and touch the live A2A plane. Swap `serveJob`'s body for the real
// gateway (with an isolated A2AChannel) and the gates below are unchanged.
import { Lab, call, waitFor, nid, type CaseDef, type CaseResult } from './harness.ts'
import { Role } from './l1_handoff.ts'
import { MockAppServer, type MockProc } from './codex_appserver_mock.ts'

// codex_gateway.ts default: reject admission at/above this primary used%.
const BUDGET_SHED_DEFAULT = 92

const safeParse = (s: string): any => { try { return JSON.parse(s) } catch { return {} } }

// A canonical codex.job.request.v1 body (the fields the gateway parses).
function mkJob(over: Record<string, any> = {}): Record<string, any> {
  const job_id = `cj-${Math.random().toString(36).slice(2, 10)}`
  return {
    schema: 'codex.job.request.v1', job_id, requester: '', thread_key: 'adhoc',
    sandbox: 'read-only', stream_topic: null,
    input: [{ type: 'text', text: 'Produce a report only. Do not trade.', text_elements: [] }],
    ...over,
  }
}

// ── MockClient — the gateway's side of the app-server stdio JSON-RPC link ─────
// A faithful slice of codex_gateway.ts's CodexAppServer: line-framed JSON over
// the mock's `proc` stdio, request/response by numeric id, server notifications
// fanned out to handlers, and server-initiated *requestApproval answered via
// onApproval (default decline — capital actions fail closed).
class MockClient {
  private pending = new Map<number, { resolve: (v: any) => void; reject: (e: any) => void }>()
  private idc = 0
  private handlers = new Set<(m: any) => void>()
  onApproval: (m: any) => Promise<string> = async () => 'decline'
  constructor(private proc: MockProc) { void this.readLoop() }
  private send(o: any): void { this.proc.stdin.write(JSON.stringify(o) + '\n'); this.proc.stdin.flush() }
  req(method: string, params?: any): Promise<any> {
    const id = this.idc++; this.send({ id, method, params })
    return new Promise((resolve, reject) => this.pending.set(id, { resolve, reject }))
  }
  notify(method: string, params?: any): void { this.send({ method, params }) }
  onNotification(h: (m: any) => void): () => void { this.handlers.add(h); return () => this.handlers.delete(h) }
  private async readLoop(): Promise<void> {
    const dec = new TextDecoder(); let buf = ''
    try {
      for await (const chunk of this.proc.stdout as any) {
        buf += dec.decode(chunk as Uint8Array); let nl: number
        while ((nl = buf.indexOf('\n')) >= 0) {
          const line = buf.slice(0, nl).trim(); buf = buf.slice(nl + 1)
          if (!line) continue
          let m: any; try { m = JSON.parse(line) } catch { continue }
          if (m.id !== undefined && (m.result !== undefined || m.error !== undefined)) {
            const p = this.pending.get(m.id); if (p) { this.pending.delete(m.id); m.error ? p.reject(m.error) : p.resolve(m.result) }
          } else if (typeof m.method === 'string' && m.method.includes('requestApproval') && m.id !== undefined) {
            this.onApproval(m).then((d) => this.send({ id: m.id, result: { decision: d } })).catch(() => this.send({ id: m.id, result: { decision: 'decline' } }))
          } else {
            for (const h of this.handlers) h(m)
          }
        }
      }
    } catch { /* stream closed on mock.proc.kill() — normal teardown */ }
  }
}

type ServeResult = { state: 'no-request' | 'rejected' | 'completed' | 'failed'; job_id: string | null; used: number | null; turnStarted: boolean; output?: string }

// ── the SCRIPTED gateway — codex_gateway.ts's canonical contract, one job ─────
async function serveJob(GW: Role, client: MockClient): Promise<ServeResult> {
  const reqMsg = await GW.waitMsg((r) => r.kind === 'direct' && r.type === 'request', 8000)
  if (!reqMsg) return { state: 'no-request', job_id: null, used: null, turnStarted: false }
  const job = safeParse(reqMsg.content)
  const job_id = job.job_id ?? 'cj-unknown'
  const from = reqMsg.from!, corr = reqMsg.id!
  const stream = typeof job.stream_topic === 'string' ? job.stream_topic : null

  // budget-aware admission (mirrors codex_gateway.ts: read primary used%, shed at threshold)
  let used: number | null = null
  try { const rl = await client.req('account/rateLimits/read'); used = rl?.rateLimits?.primary?.usedPercent ?? null } catch { used = null }
  const shed = job?.budget_policy?.shed_at_primary_used_percent ?? BUDGET_SHED_DEFAULT
  if (used !== null && used >= shed) {
    await GW.reply(from, corr, JSON.stringify({ schema: 'codex.job.rejected.v1', job_id, reason: 'budget', primary_used_pct: used, retry_after_ms: 1_800_000 }))
    return { state: 'rejected', job_id, used, turnStarted: false }
  }
  await GW.reply(from, corr, JSON.stringify({ schema: 'codex.job.accepted.v1', job_id, stream_topic: stream, primary_used_pct: used }))

  // run the turn on the mock app-server, forwarding each delta to the job topic
  let text = '', status = 'unknown', done = false, seq = 0
  const sends: Promise<any>[] = []
  const off = client.onNotification((m: any) => {
    const mm: string = m.method ?? ''
    if (mm.includes('agentMessage')) {
      const d = m.params?.delta ?? m.params?.text
      if (typeof d === 'string') { text += d; if (stream) sends.push(GW.send(`topic:${stream}`, { body: JSON.stringify({ schema: 'codex.job.delta.v1', job_id, seq: seq++, text: d }) })) }
    } else if (mm === 'turn/completed') { status = m.params?.status ?? m.params?.turn?.status ?? 'completed'; done = true }
    else if (mm === 'turn/failed') { status = 'failed'; done = true }
  })
  let failed: string | null = null
  try {
    const th = await client.req('thread/start', { approvalPolicy: 'on-request', sandbox: job.sandbox ?? 'read-only', cwd: '/tmp' })
    const threadId = th.threadId ?? th.thread?.id ?? th.id
    await client.req('turn/start', { threadId, input: job.input ?? [] })
    await waitFor(() => done, 5000)
  } catch (e) {
    failed = e instanceof Error ? e.message : (e && typeof e === 'object' ? JSON.stringify(e) : String(e))
  }
  await Promise.allSettled(sends) // every delta is published before the durable terminal reply
  off()
  if (failed || status === 'failed') {
    await GW.reply(from, corr, JSON.stringify({ schema: 'codex.job.failed.v1', job_id, error: failed ?? 'turn failed' }))
    return { state: 'failed', job_id, used, turnStarted: true }
  }
  await GW.reply(from, corr, JSON.stringify({ schema: 'codex.job.completed.v1', job_id, status, output: text.trim().slice(0, 8000) }))
  return { state: 'completed', job_id, used, turnStarted: true, output: text.trim() }
}

type SubmitResult = { reqId: string; accepted: any; rejected: any; completed: any; deltas: number; output: string | null }

// ── the requester side — submit a job, collect the durable admission + terminal
// replies (corr-bound) and count the non-durable topic deltas it observed. ──────
async function submitJob(REQ: Role, gatewayId: string, job: Record<string, any>, settleMs = 350): Promise<SubmitResult> {
  const sent = await REQ.send(gatewayId, { body: JSON.stringify(job), type: 'request', thread: `codex:${job.thread_key ?? 'adhoc'}` })
  const reqId: string = sent.id
  let accepted: any = null, rejected: any = null, completed: any = null
  const admission = await REQ.waitMsg((r) => r.kind === 'direct' && r.type === 'reply' && r.corr === reqId, 6000)
  if (admission?.content.includes('codex.job.accepted.v1')) {
    accepted = safeParse(admission.content)
    const comp = await REQ.waitMsg((r) => r.kind === 'direct' && r.type === 'reply' && r.corr === reqId && r.content.includes('codex.job.completed.v1'), 6000)
    completed = comp ? safeParse(comp.content) : null
  } else if (admission?.content.includes('codex.job.rejected.v1')) {
    rejected = safeParse(admission.content)
  }
  await Bun.sleep(settleMs) // let any non-durable topic deltas land before we count
  const deltas = REQ.rec.filter((r) => r.kind === 'topic' && r.content.includes('codex.job.delta.v1')).length
  return { reqId, accepted, rejected, completed, deltas, output: completed?.output ?? null }
}

// Bring up a gateway + requester in one isolated fleet, init the mock app-server
// client, and run one triage→gateway→result job. `join` controls whether the
// requester subscribes to the live delta topic before submitting.
async function codexJobArm(lab: Lab, join: boolean) {
  const f = lab.newFleet()
  const gwId = nid('codex-gw'), reqId = nid('triage')
  const g = await lab.startAgent(gwId, {}, f)
  const r = await lab.startAgent(reqId, {}, f)
  const GW = new Role(gwId, g.ch, g.rec), REQ = new Role(reqId, r.ch, r.rec)
  const mock = new MockAppServer({ deltas: ['Triage ', 'report: ', 'all clear.'], turnStatus: 'completed', rateLimitUsedPercent: 41 })
  const client = new MockClient(mock.proc)
  await client.req('initialize'); client.notify('initialized')
  const stream = `codex-job-${Math.random().toString(36).slice(2, 8)}`
  if (join) await call(REQ.ch, 'a2a_join_topic', { topic: stream })
  await Bun.sleep(400) // presence + topic-subscription settle (mirror l2)
  const job = mkJob({ stream_topic: stream, thread_key: 'mlb-2026-06-13-mia-pit' })
  const [served, submitted] = await Promise.all([serveJob(GW, client), submitJob(REQ, gwId, job)])
  const out = { served, submitted, mockMethods: mock.requests.map((x) => x.method), expectText: mock.text() }
  mock.proc.kill()
  return out
}

// L3.1 — a codex job flows triage → codex-gateway → result over the canonical
// codex.job.* contract + the mock. Control = same submit with NO topic JOIN.
async function l3CodexJob(lab: Lab): Promise<CaseResult> {
  const pos = await codexJobArm(lab, true)
  const ctrl = await codexJobArm(lab, false)

  const posOk = !!pos.submitted.accepted && !!pos.submitted.completed && pos.submitted.deltas === 3
    && pos.submitted.output === pos.expectText && pos.served.turnStarted
    && pos.mockMethods.includes('thread/start') && pos.mockMethods.includes('turn/start')
  // The control proves the test is LIVE: with no JOIN the requester sees ZERO of
  // the non-durable topic deltas, yet the durable accepted+completed replies still
  // arrive — so deltas-3-vs-0 isn't an artifact, the topic path is doing real work.
  const ctrlOk = !!ctrl.submitted.accepted && !!ctrl.submitted.completed && ctrl.submitted.deltas === 0

  return {
    pass: posOk && ctrlOk,
    metrics: {
      positive: {
        accepted: !!pos.submitted.accepted, completed: !!pos.submitted.completed,
        deltas: `${pos.submitted.deltas}/3`, output_matches_turn: pos.submitted.output === pos.expectText,
        turn_started: pos.served.turnStarted, app_server_calls: pos.mockMethods,
      },
      control_no_topic_join: { accepted: !!ctrl.submitted.accepted, completed: !!ctrl.submitted.completed, deltas: ctrl.submitted.deltas },
    },
    note: 'gate: triage→codex-gateway→result over codex.job.* — joined requester gets accepted + 3/3 live deltas + a corr-bound completed whose output == the mock turn text, and the mock app-server saw thread/start+turn/start; control (no topic JOIN) gets 0 deltas yet still the durable accepted+completed',
  }
}

// Poll a2a_peers until the gateway id appears, or the window elapses. Returns
// presence + detection latency — the requester's discovery primitive (spec §6).
async function detectGateway(DEP: Role, gwId: string, windowMs = 1500): Promise<{ present: boolean; ms: number }> {
  const t0 = Date.now()
  while (Date.now() - t0 < windowMs) {
    const p = await call(DEP.ch, 'a2a_peers', {})
    if (p.ok && Array.isArray(p.peers) && p.peers.some((x: any) => x.id === gwId)) return { present: true, ms: Date.now() - t0 }
    await Bun.sleep(60)
  }
  return { present: false, ms: Date.now() - t0 }
}

// L3.2 — graceful degradation when codex-gateway is DOWN: presence loss is
// detected and the dependent fails fast to a degraded result instead of hanging.
async function l3Degradation(lab: Lab): Promise<CaseResult> {
  // CONTROL — gateway UP and serving: presence is seen and the job completes
  // (proves the detector isn't trivially always-down).
  const up = await (async () => {
    const f = lab.newFleet()
    const gwId = nid('codex-gw'), reqId = nid('triage')
    const g = await lab.startAgent(gwId, {}, f)
    const r = await lab.startAgent(reqId, {}, f)
    const GW = new Role(gwId, g.ch, g.rec), REQ = new Role(reqId, r.ch, r.rec)
    const mock = new MockAppServer({ deltas: ['ok'], turnStatus: 'completed', rateLimitUsedPercent: 20 })
    const client = new MockClient(mock.proc)
    await client.req('initialize'); client.notify('initialized')
    await Bun.sleep(300)
    const det = await detectGateway(REQ, gwId, 1500)
    const [, submitted] = await Promise.all([serveJob(GW, client), submitJob(REQ, gwId, mkJob({}))])
    mock.proc.kill()
    return { present: det.present, detect_ms: det.ms, completed: !!submitted.completed }
  })()

  // POSITIVE — gateway DOWN: stop() releases its presence key. The dependent
  // detects absence, returns a bounded degraded result, and the durable request
  // it FORGOES would go unanswered — the indefinite wait the presence-check avoids
  // (proven with a bounded blocking probe, so the eval itself never hangs).
  const down = await (async () => {
    const f = lab.newFleet()
    const gwId = nid('codex-gw'), reqId = nid('triage')
    const g = await lab.startAgent(gwId, {}, f)
    const r = await lab.startAgent(reqId, {}, f)
    const REQ = new Role(reqId, r.ch, r.rec)
    await g.ch.stop()        // gateway down → presence released, inbox consumer stopped
    await Bun.sleep(150)
    const t0 = Date.now()
    const det = await detectGateway(REQ, gwId, 1500)
    const degraded = det.present ? null : 'gateway-down'
    const decide_ms = Date.now() - t0
    const probe = await REQ.request(gwId, JSON.stringify(mkJob({})), { thread: 'codex:probe', timeout: 1500 })
    return { present: det.present, degraded, decide_ms, no_reply: probe === null }
  })()

  const upOk = up.present && up.completed
  const downOk = !down.present && down.degraded === 'gateway-down' && down.no_reply && down.decide_ms < 3000

  return {
    pass: upOk && downOk,
    metrics: {
      control_gateway_up: { detected_present: up.present, detect_ms: up.detect_ms, job_completed: up.completed },
      positive_gateway_down: { detected_present: down.present, degraded: down.degraded, decide_ms: down.decide_ms, blocking_request_unanswered: down.no_reply },
    },
    note: 'gate: UP control sees the gateway via a2a_peers and the job completes; DOWN positive (presence released on stop) detects absence, returns a bounded "gateway-down" degraded result in <3s, and the durable request it forgoes goes unanswered — the hang the presence-check avoids',
  }
}

// One budget arm: stand up gateway+requester, script the mock's primary used%,
// submit one job, and record whether it was admitted (turn ran) or shed.
async function budgetArm(lab: Lab, usedPct: number) {
  const f = lab.newFleet()
  const gwId = nid('codex-gw'), reqId = nid('triage')
  const g = await lab.startAgent(gwId, {}, f)
  const r = await lab.startAgent(reqId, {}, f)
  const GW = new Role(gwId, g.ch, g.rec), REQ = new Role(reqId, r.ch, r.rec)
  const mock = new MockAppServer({ deltas: ['ok'], turnStatus: 'completed', rateLimitUsedPercent: usedPct })
  const client = new MockClient(mock.proc)
  await client.req('initialize'); client.notify('initialized')
  await Bun.sleep(300)
  const job = mkJob({ budget_policy: { max_primary_used_percent: 85, shed_at_primary_used_percent: 95, max_secondary_used_percent: 90, shed_at_secondary_used_percent: 98 } })
  const [served, submitted] = await Promise.all([serveJob(GW, client), submitJob(REQ, gwId, job)])
  const methods = mock.requests.map((x) => x.method)
  mock.proc.kill()
  return { rejected: submitted.rejected, accepted: !!submitted.accepted, completed: !!submitted.completed, served, turnStarted: methods.includes('turn/start'), threadStarted: methods.includes('thread/start'), methods }
}

// L3.3 — budget rejection: mock primary used% above the shed threshold yields a
// codex.job.rejected with NO turn started. Control at low usage admits + completes.
async function l3BudgetReject(lab: Lab): Promise<CaseResult> {
  const rej = await budgetArm(lab, 96) // primary 96% ≥ shed 95% → reject
  const adm = await budgetArm(lab, 40) // primary 40% < shed 95% → admit

  const rejOk = !!rej.rejected && rej.rejected.reason === 'budget' && typeof rej.rejected.primary_used_pct === 'number'
    && !rej.turnStarted && !rej.threadStarted && !rej.completed
  const admOk = adm.accepted && adm.completed && adm.turnStarted && adm.threadStarted

  return {
    pass: rejOk && admOk,
    metrics: {
      positive_high_usage: { rejected: !!rej.rejected, reason: rej.rejected?.reason, primary_used_pct: rej.rejected?.primary_used_pct, turn_started: rej.turnStarted, completed: rej.completed, app_server_calls: rej.methods },
      control_low_usage: { accepted: adm.accepted, completed: adm.completed, turn_started: adm.turnStarted, app_server_calls: adm.methods },
    },
    note: 'gate: mock primary usedPercent 96% ≥ shed 95% → codex.job.rejected (reason=budget), corr-bound, and the mock app-server saw NO thread/start or turn/start; control at 40% admits, runs the turn, and completes — rejection is budget-driven, not unconditional',
  }
}

export const cases: CaseDef[] = [
  { id: 'L3.1', name: 'codex job: triage→gateway→result (canonical contract + mock)', run: l3CodexJob },
  { id: 'L3.2', name: 'graceful degradation when codex-gateway is down', run: l3Degradation },
  { id: 'L3.3', name: 'budget-aware admission: high usage → rejected', run: l3BudgetReject },
]
