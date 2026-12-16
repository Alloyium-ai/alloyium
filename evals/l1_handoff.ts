// L1 — dyadic SDLC handoff evals. These exercise the COORDINATION PATTERNS a
// real autonomous SDLC fleet relies on: a plan->implement->review pipeline with
// clarification round-trips, and a blocking cross-agent dependency.
//
// The role behaviours here are SCRIPTED state machines (deterministic, runnable
// now) — they are the PLUG POINTS. To run the cognitive version, swap a Role's
// body for "prompt a real Claude session and act on its output"; the scoring
// (stage completion, corr integrity, round-trips, block-before-proceed) is
// behaviour-agnostic and stays exactly as-is.
import { A2AChannel } from '../src/transport/a2a-channel.ts'
import { Lab, call, nid, type CaseDef, type CaseResult, type Rec } from './harness.ts'

// A thin agent wrapper: react to inbound (waitMsg), issue request/await-reply
// (request), reply, and timestamp lifecycle events. Exported so other tiers
// (e.g. l3_integration.ts) can reuse the same scripted-agent primitive.
export class Role {
  consumed = new Set<string>()
  sentReq: string[] = []
  events: { name: string; t: number }[] = []
  constructor(public id: string, public ch: A2AChannel, public rec: Rec[]) {}
  private key(r: Rec): string { return `${r.id ?? ''}:${r.t}:${r.content}` }
  log(name: string): void { this.events.push({ name, t: Date.now() }) }
  has(name: string): boolean { return this.events.some((e) => e.name === name) }
  eventT(name: string): number { return this.events.find((e) => e.name === name)?.t ?? -1 }

  async waitMsg(pred: (r: Rec) => boolean, ms = 8000): Promise<Rec | null> {
    const t0 = Date.now()
    while (Date.now() - t0 < ms) {
      const m = this.rec.find((r) => !this.consumed.has(this.key(r)) && pred(r))
      if (m) { this.consumed.add(this.key(m)); return m }
      await Bun.sleep(20)
    }
    return null
  }
  async send(to: string, args: any): Promise<any> { return call(this.ch, 'a2a_send', { to, ...args }) }
  async reply(to: string, corr: string, body: string): Promise<any> { return call(this.ch, 'a2a_send', { to, body, type: 'reply', corr }) }
  // Send a request and BLOCK until the matching reply (corr) arrives, or timeout.
  async request(to: string, body: string, opts: any = {}): Promise<Rec | null> {
    const r = await call(this.ch, 'a2a_send', { to, body, type: 'request', ...opts })
    this.sentReq.push(r.id)
    return this.waitMsg((x) => x.type === 'reply' && x.corr === r.id, opts.timeout ?? 8000)
  }
}

// L1.1 — plan -> implement -> review pipeline with a clarification round-trip.
async function pipeline(lab: Lab): Promise<CaseResult> {
  const f = lab.newFleet()
  const archId = nid('arch'), implId = nid('impl'), revId = nid('rev')
  const a = await lab.startAgent(archId, {}, f)
  const i = await lab.startAgent(implId, {}, f)
  const v = await lab.startAgent(revId, {}, f)
  const A = new Role(archId, a.ch, a.rec)
  const I = new Role(implId, i.ch, i.rec)
  const R = new Role(revId, v.ch, v.rec)

  const t0 = Date.now()

  const architect = async () => {
    A.log('spec-sent')
    await A.send(implId, { body: 'Implement POST /login: creds -> token. Note open questions.', type: 'request', thread: 'spec' })
    const clar = await A.waitMsg((r) => r.type === 'request' && r.thread === 'spec' && r.from === implId)
    if (clar) { A.log('clarify-recv'); await A.reply(implId, clar.id!, 'Auth: ed25519 bearer, 24h TTL') }
    const done = await A.waitMsg((r) => r.thread === 'spec' && r.content.includes('done'))
    if (done) A.log('sprint-complete')
  }
  const implementer = async () => {
    const spec = await I.waitMsg((r) => r.type === 'request' && r.thread === 'spec' && r.from === archId)
    if (!spec) return
    I.log('spec-recv')
    const ans = await I.request(archId, 'Clarify: which auth scheme + token TTL?', { thread: 'spec' })
    if (ans) I.log('clarify-answered')
    // (implementation happens here in the cognitive version)
    const review = await I.request(revId, 'PR ready: /login implemented, 3 files changed', { thread: 'review' })
    if (review) I.log('review-recv')
    await I.send(archId, { body: 'sprint done — merged', thread: 'spec' })
  }
  const reviewer = async () => {
    const pr = await R.waitMsg((r) => r.type === 'request' && r.thread === 'review' && r.from === implId)
    if (pr) { R.log('pr-recv'); await R.reply(implId, pr.id!, 'Findings: add null-check on creds; handle 401 path') }
  }

  await Promise.all([architect(), implementer(), reviewer()])

  const stages = {
    spec_sent: A.has('spec-sent'), spec_recv: I.has('spec-recv'),
    clarify_requested: A.has('clarify-recv'), clarify_answered: I.has('clarify-answered'),
    pr_handed_off: R.has('pr-recv'), review_returned: I.has('review-recv'),
    sprint_complete: A.has('sprint-complete'),
  }
  const reached = Object.values(stages).filter(Boolean).length
  const total = Object.keys(stages).length
  // corr integrity: request() only resolves on a corr match, so a non-null reply
  // at each stage proves the correlation held end-to-end.
  const corrIntegrity = I.has('clarify-answered') && I.has('review-recv')
  const e2e = A.has('sprint-complete') ? A.eventT('sprint-complete') - t0 : -1
  return {
    pass: reached === total && corrIntegrity,
    metrics: { stages_reached: `${reached}/${total}`, ...stages, corr_integrity: corrIntegrity, round_trips: 2, e2e_latency_ms: e2e },
    note: 'gate: all 7 stages reached + corr integrity on both round-trips',
  }
}

// L1.2 — blocking dependency: implementer-A must NOT proceed until implementer-B
// supplies the interface contract. Positive (B replies -> A proceeds, corr-bound)
// AND negative (B silent -> A blocks, never proceeds within window).
async function blockingDependency(lab: Lab): Promise<CaseResult> {
  // positive
  const pos = await (async () => {
    const f = lab.newFleet()
    const aId = nid('dep-a'), bId = nid('dep-b')
    const ca = await lab.startAgent(aId, {}, f)
    const cb = await lab.startAgent(bId, {}, f)
    const A = new Role(aId, ca.ch, ca.rec)
    const B = new Role(bId, cb.ch, cb.rec)
    const provider = async () => {
      const req = await B.waitMsg((r) => r.type === 'request' && r.thread === 'dep' && r.from === aId)
      if (req) await B.reply(aId, req.id!, 'IFoo = { bar(): number }')
    }
    const consumer = async () => {
      const reply = await A.request(bId, 'Need IFoo contract before I can wire the caller', { thread: 'dep' })
      if (reply) { A.log('reply-recv'); A.log('proceed') } // proceed strictly AFTER the reply
    }
    await Promise.all([provider(), consumer()])
    const replied = A.has('reply-recv'), proceeded = A.has('proceed')
    const orderOk = proceeded && A.eventT('proceed') >= A.eventT('reply-recv')
    return { replied, proceeded, order_ok: orderOk, pass: replied && proceeded && orderOk }
  })()

  // negative — B never replies; A must block (no proceed) within the window
  const neg = await (async () => {
    const f = lab.newFleet()
    const aId = nid('dep-a2'), bId = nid('dep-b2')
    const ca = await lab.startAgent(aId, {}, f)
    await lab.startAgent(bId, {}, f) // B is up but stays silent
    const A = new Role(aId, ca.ch, ca.rec)
    const reply = await A.request(bId, 'Need IBar contract', { thread: 'dep', timeout: 2500 })
    if (reply) A.log('proceed')
    return { blocked: reply === null, did_not_proceed: !A.has('proceed'), pass: reply === null && !A.has('proceed') }
  })()

  return { pass: pos.pass && neg.pass, metrics: { positive: pos, negative: neg }, note: 'gate: proceeds only after corr-bound reply; blocks when dependency unmet' }
}

export const cases: CaseDef[] = [
  { id: 'L1.1', name: 'plan→implement→review pipeline', run: pipeline },
  { id: 'L1.2', name: 'blocking cross-agent dependency', run: blockingDependency },
]
