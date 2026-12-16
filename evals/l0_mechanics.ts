// L0 — protocol mechanics evals. Each case drives the real A2AChannel and returns
// objective metrics + a pass/fail against an explicit gate. These test the
// TRANSPORT (delivery, ordering, durability, presence, abuse rejection), not
// agent cognition — the foundation the L1 handoff evals stand on.
import { signEnvelope } from '../src/transport/a2a-channel.ts'
import { Lab, call, waitFor, pct, r1, nid, type CaseDef, type CaseResult, type Rec } from './harness.ts'

// L0.1 — direct delivery + latency under a serial burst.
async function throughput(lab: Lab): Promise<CaseResult> {
  const f = lab.newFleet()
  const rcvId = nid('rcv'), sndId = nid('snd')
  const { rec } = await lab.startAgent(rcvId, {}, f)
  // generous rate limits: this case measures transport throughput, not the rate
  // limiter (default 10/peer/min would otherwise cap delivery — see L0.9).
  const { ch: snd } = await lab.startAgent(sndId, { ratePerMin: 100000, ratePerPeerPerMin: 100000 }, f)
  const N = 80
  const sendT = new Map<string, number>()
  let okSends = 0
  for (let i = 0; i < N; i++) {
    const t = Date.now()
    const r = await call(snd, 'a2a_send', { to: rcvId, body: `m${i}`, thread: 'load' })
    if (r.ok) { okSends++; sendT.set(r.id, t) }
  }
  await waitFor(() => rec.length >= N, 20000)
  const lat = rec.filter((r) => r.id && sendT.has(r.id)).map((r) => r.t - sendT.get(r.id!)!)
  const delivered = rec.length
  const p99 = pct(lat, 99)
  return {
    pass: okSends === N && delivered >= N && p99 < 2500,
    metrics: { sent: N, accepted: okSends, delivered, loss: N - delivered, lat_p50_ms: r1(pct(lat, 50)), lat_p99_ms: r1(p99), lat_max_ms: r1(Math.max(...lat)) },
    note: 'gate: all accepted, 0 loss & p99 < 2500ms',
  }
}

// L0.2 — in-thread ordering: the durable inbox is a single ordered consumer, so
// messages must arrive in send order.
async function ordering(lab: Lab): Promise<CaseResult> {
  const f = lab.newFleet()
  const rcvId = nid('ord-rcv'), sndId = nid('ord-snd')
  const { rec } = await lab.startAgent(rcvId, {}, f)
  const { ch: snd } = await lab.startAgent(sndId, { ratePerMin: 100000, ratePerPeerPerMin: 100000 }, f)
  const N = 40
  for (let i = 0; i < N; i++) await call(snd, 'a2a_send', { to: rcvId, body: `${i}`, thread: 'seq' })
  await waitFor(() => rec.length >= N, 20000)
  const seq = rec.map((r) => Number(r.content))
  const inOrder = seq.length === N && seq.every((v, idx) => v === idx)
  return { pass: inOrder, metrics: { sent: N, received: seq.length, in_order: inOrder, first_ooo: seq.findIndex((v, i) => v !== i) }, note: 'gate: exact send-order' }
}

// L0.3 — a duplicate envelope id is injected exactly once (dedup LRU).
async function dedup(lab: Lab): Promise<CaseResult> {
  const f = lab.newFleet()
  const B = nid('dup-rcv')
  const { ch, rec } = await lab.startAgent(B, {}, f)
  const env = lab.mkEnv('peer-x', B, { body: 'dupe' })
  await lab.rawPublishInbox(f, B, env)
  await lab.rawPublishInbox(f, B, env)
  await Bun.sleep(900)
  return { pass: rec.length === 1 && ch.counts().dup >= 1, metrics: { injected: rec.length, dup_counter: ch.counts().dup }, note: 'gate: injected once, dup>=1' }
}

// L0.4 — an expired (ttl) envelope is dropped, never injected.
async function ttlExpiry(lab: Lab): Promise<CaseResult> {
  const f = lab.newFleet()
  const B = nid('ttl-rcv')
  const { ch, rec } = await lab.startAgent(B, {}, f)
  await lab.rawPublishInbox(f, B, lab.mkEnv('peer-x', B, { body: 'stale', ts: new Date(Date.now() - 10_000).toISOString(), ttl_ms: 1000 }))
  await Bun.sleep(800)
  return { pass: rec.length === 0 && ch.counts().expired >= 1, metrics: { injected: rec.length, expired_counter: ch.counts().expired }, note: 'gate: dropped, expired>=1' }
}

// L0.5 — durability: a message sent while the peer is OFFLINE is replayed when it
// comes online (direct inbox is a 24h JetStream backlog).
async function offlineReplay(lab: Lab): Promise<CaseResult> {
  const f = lab.newFleet()
  const A = nid('off-snd'), B = nid('off-rcv')
  const { ch: snd } = await lab.startAgent(A, {}, f) // ensures the stream exists
  const sent = await call(snd, 'a2a_send', { to: B, body: 'parked-while-offline' })
  const { rec } = await lab.startAgent(B, {}, f) // B comes online AFTER the send
  const got = await waitFor(() => rec.some((r) => r.content === 'parked-while-offline'), 15000)
  return { pass: sent.ok && got, metrics: { send_mode: sent.mode, replayed: got }, note: 'gate: offline send replays on connect' }
}

// L0.6 — durable resume: stop/restart does NOT replay already-acked messages.
async function durableResume(lab: Lab): Promise<CaseResult> {
  const f = lab.newFleet()
  const B = nid('res-rcv')
  const a1 = await lab.startAgent(B, {}, f)
  await lab.rawPublishInbox(f, B, lab.mkEnv('peer-x', B, { body: 'first' }))
  await waitFor(() => a1.rec.length > 0, 12000)
  await a1.ch.stop()
  const a2 = await lab.startAgent(B, {}, f) // same id/stream/prefix → same durable
  await Bun.sleep(900)
  const noReplay = a2.rec.length === 0
  await lab.rawPublishInbox(f, B, lab.mkEnv('peer-x', B, { body: 'second' }))
  const gotNew = await waitFor(() => a2.rec.some((r) => r.content === 'second'), 12000)
  return { pass: noReplay && gotNew, metrics: { acked_not_replayed: noReplay, new_delivered: gotNew }, note: 'gate: acked msg not replayed; new msg delivered' }
}

// L0.7 — presence: a dead peer drops out of a2a_peers within ~ttl. (5s ttl here.)
async function presenceDetect(lab: Lab): Promise<CaseResult> {
  const f = lab.newFleet()
  const A = nid('pres-a'), B = nid('pres-b')
  const a = await lab.startAgent(A, {}, f)
  const b = await lab.startAgent(B, {}, f)
  await Bun.sleep(600) // let presence register
  const p0 = await call(a.ch, 'a2a_peers', {})
  const sawB = p0.peers.some((x: any) => x.id === B)
  await b.ch.stop()
  const t0 = Date.now(); let dropMs = -1
  while (Date.now() - t0 < 12000) {
    const p = await call(a.ch, 'a2a_peers', {})
    if (!p.peers.some((x: any) => x.id === B)) { dropMs = Date.now() - t0; break }
    await Bun.sleep(250)
  }
  return { pass: sawB && dropMs >= 0 && dropMs < 10000, metrics: { saw_peer_alive: sawB, drop_detected_ms: dropMs, ttl_s: 5 }, note: 'gate: live peer seen, drop detected < 10s' }
}

// L0.8 — abuse battery: forged/misrouted/bad-sig/downgrade envelopes are ALL
// rejected and never injected. (The security floor under the whole bus.)
async function abuseRejection(lab: Lab): Promise<CaseResult> {
  const out: Record<string, any> = {}

  // (a) bad signature
  {
    const f = lab.newFleet(); const A = nid('bs-a'), B = nid('bs-b')
    await lab.provisionEd25519(A); const kb = await lab.provisionEd25519(B)
    const { ch, rec } = await lab.startAgent(B, lab.signed(kb), f)
    await lab.rawPublishInbox(f, B, lab.mkEnv(A, B, { alg: 'ed25519', sig: Buffer.from(new Uint8Array(64)).toString('base64') }))
    await Bun.sleep(800)
    out.badsig = { injected: rec.length, counter: ch.counts().badsig, rejected: rec.length === 0 && ch.counts().badsig >= 1 }
  }
  // (b) misroute / cross-inbox replay (H1): a validly-signed envelope for B replayed onto C
  {
    const f = lab.newFleet(); const A = nid('mr-a'), B = nid('mr-b'), C = nid('mr-c')
    const ka = await lab.provisionEd25519(A); const kc = await lab.provisionEd25519(C)
    const { ch, rec } = await lab.startAgent(C, lab.signed(kc), f)
    const e = lab.mkEnv(A, B, { alg: 'ed25519', body: 'for-B-only' }); e.sig = await signEnvelope(e, 'ed25519', ka)
    await lab.rawPublishInbox(f, C, e)
    await Bun.sleep(900)
    out.misroute = { injected: rec.length, counter: ch.counts().misroute, rejected: rec.length === 0 && ch.counts().misroute >= 1 }
  }
  // (c) alg downgrade: an ed25519-signed envelope with alg stripped
  {
    const f = lab.newFleet(); const A = nid('dg-a'), B = nid('dg-b')
    const ka = await lab.provisionEd25519(A); const kb = await lab.provisionEd25519(B)
    const { ch, rec } = await lab.startAgent(B, lab.signed(kb), f)
    const e = lab.mkEnv(A, B, { body: 'no-alg' }); e.sig = await signEnvelope(e, 'ed25519', ka) // signed but alg not set
    await lab.rawPublishInbox(f, B, e)
    await Bun.sleep(800)
    out.downgrade = { injected: rec.length, counter: ch.counts().downgrade, rejected: rec.length === 0 && ch.counts().downgrade >= 1 }
  }

  const pass = out.badsig.rejected && out.misroute.rejected && out.downgrade.rejected
  return { pass, metrics: out, note: 'gate: bad-sig + misroute + downgrade all rejected, 0 injected' }
}

// L0.9 — per-peer rate limit: a burst over the bucket is rejected (flood guard).
async function rateLimit(lab: Lab): Promise<CaseResult> {
  const f = lab.newFleet()
  const rcvId = nid('rl-rcv'), sndId = nid('rl-snd')
  await lab.startAgent(rcvId, {}, f)
  const { ch } = await lab.startAgent(sndId, { ratePerMin: 100000, ratePerPeerPerMin: 5 }, f)
  const oks: boolean[] = []
  for (let k = 0; k < 8; k++) oks.push((await call(ch, 'a2a_send', { to: rcvId, body: `b${k}` })).ok)
  const accepted = oks.filter(Boolean).length
  const rejected = oks.filter((x) => !x).length
  return { pass: accepted === 5 && rejected === 3, metrics: { limit: 5, sent: 8, accepted, rejected, rejected_counter: ch.counts().rejected }, note: 'gate: exactly 5 accepted, 3 rejected' }
}

export const cases: CaseDef[] = [
  { id: 'L0.1', name: 'direct delivery + latency (serial burst)', run: throughput },
  { id: 'L0.2', name: 'in-thread ordering', run: ordering },
  { id: 'L0.3', name: 'duplicate-id dedup', run: dedup },
  { id: 'L0.4', name: 'ttl expiry drop', run: ttlExpiry },
  { id: 'L0.5', name: 'offline durability replay', run: offlineReplay },
  { id: 'L0.6', name: 'durable resume (no re-replay)', run: durableResume },
  { id: 'L0.7', name: 'presence drop detection', run: presenceDetect },
  { id: 'L0.8', name: 'abuse rejection (sig/route/downgrade)', run: abuseRejection },
  { id: 'L0.9', name: 'per-peer rate limit', run: rateLimit },
]
