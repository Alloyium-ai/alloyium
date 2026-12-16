// A2A eval harness — shared lab utilities.
//
// Drives the REAL A2AChannel over live NATS+Redis, fully isolated: every fleet
// gets a unique subject prefix (alloyium.a2a.ev<uid>.) and a throwaway JetStream
// stream, so a run never collides with production agents or with another run.
// Only the alloyium.a2a.> plane is touched — never the advisory NATS subjects — so
// the harness cannot perturb the live ramp feed or the operator's agents.
// teardown() deletes every stream + Redis key it created.
import { connect, type NatsConnection } from 'nats'
import { RedisClient } from 'bun'
import { A2AChannel, type A2AChannelOpts, inboxSubject, type Envelope } from '../src/transport/a2a-channel.ts'

export const NATS_URL = process.env.NATS_URL ?? 'nats://127.0.0.1:4222'
export const REDIS_URL = process.env.REDIS_URL ?? 'redis://127.0.0.1:6379'

export type Rec = {
  t: number; feed?: string; kind?: string; from?: string; to?: string
  type?: string; corr?: string; id?: string; subject?: string; thread?: string; content: string
}
export type Fleet = { prefix: string; stream: string }
export type CaseResult = { pass: boolean; metrics: Record<string, any>; note?: string }
export type CaseDef = { id: string; name: string; run: (lab: Lab) => Promise<CaseResult> }

// unique-ish id suffix so eval agents never clash with live agent-1/2/3
export const nid = (p: string): string => `${p}-${Math.random().toString(36).slice(2, 8)}`

export async function call(ch: A2AChannel, tool: string, args: any): Promise<any> {
  return JSON.parse((await ch.callTool(tool, args)).content[0].text)
}
export async function waitFor(fn: () => boolean, ms = 12000, step = 25): Promise<boolean> {
  const t0 = Date.now()
  while (Date.now() - t0 < ms) { if (fn()) return true; await Bun.sleep(step) }
  return fn()
}
export const pct = (xs: number[], p: number): number => {
  if (!xs.length) return NaN
  const s = [...xs].sort((a, b) => a - b)
  return s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))]
}
export const mean = (xs: number[]): number => (xs.length ? xs.reduce((a, b) => a + b, 0) / xs.length : NaN)
export const r1 = (x: number): number => Math.round(x * 10) / 10

export class Lab {
  probe!: NatsConnection
  redis!: RedisClient
  channels: A2AChannel[] = []
  streams: string[] = []
  redisKeys: string[] = []
  private uid = Math.floor(Math.random() * 1e6)

  async init(): Promise<void> {
    this.probe = await connect({ servers: NATS_URL, name: 'eval-probe' })
    this.redis = new RedisClient(REDIS_URL)
  }
  newFleet(): Fleet {
    this.uid++
    const f = { prefix: `alloyium.a2a.ev${this.uid}.`, stream: `ALLOYIUM_A2A_EV_${this.uid}` }
    this.streams.push(f.stream)
    return f
  }
  async startAgent(agentId: string, opts: Partial<A2AChannelOpts> = {}, fleet: Fleet = this.newFleet()) {
    const rec: Rec[] = []
    const ch = new A2AChannel(
      async (content, attrs) => { rec.push({ t: Date.now(), ...(attrs as any), content }) },
      {
        enabled: true, agentId, devNoAuth: true, natsUrl: NATS_URL, redisUrl: REDIS_URL,
        prefix: fleet.prefix, stream: fleet.stream, presenceTtlS: 5, heartbeatMs: 1000, ...opts,
      },
    )
    this.channels.push(ch)
    this.redisKeys.push(`alloyium:a2a:presence:${agentId}`, `alloyium:a2a:topics:${agentId}`)
    await ch.start()
    return { ch, rec, fleet }
  }
  // Provision a sender's ed25519 pubkey in Redis; return its private key to sign with.
  async provisionEd25519(agentId: string): Promise<CryptoKey> {
    const kp = await crypto.subtle.generateKey({ name: 'Ed25519' }, true, ['sign', 'verify']) as CryptoKeyPair
    const rawPub = new Uint8Array(await crypto.subtle.exportKey('raw', kp.publicKey))
    const key = `alloyium:a2a:pubkey:${agentId}`
    await this.redis.set(key, Buffer.from(rawPub).toString('base64')); this.redisKeys.push(key)
    return kp.privateKey
  }
  // Signed-mode opts over an unauthenticated NATS (keeps signing on, skips L2 creds).
  signed(signingKey: CryptoKey | string, sigAlg: 'ed25519' | 'hmac' = 'ed25519'): Partial<A2AChannelOpts> {
    return { devNoAuth: false, skipCreds: true, sigAlg, signingKey: signingKey as any }
  }
  // Publish straight onto a peer's inbox via the probe — lets a case forge/replay.
  async rawPublishInbox(fleet: Fleet, toId: string, env: Partial<Envelope> & { _raw?: string }): Promise<void> {
    const js = this.probe.jetstream()
    const data = env._raw != null ? env._raw : JSON.stringify(env)
    await js.publish(inboxSubject(fleet.prefix, toId), new TextEncoder().encode(data), {})
  }
  mkEnv(from: string, to: string, over: Partial<Envelope> = {}): Envelope {
    return { v: 1, id: crypto.randomUUID(), from, to, type: 'msg', ts: new Date().toISOString(), body: 'x', ...over } as Envelope
  }
  async teardown(): Promise<void> {
    for (const ch of this.channels) { try { await ch.stop() } catch {} }
    try {
      const jsm = await this.probe.jetstreamManager()
      for (const s of this.streams) { try { await jsm.streams.delete(s) } catch {} }
    } catch {}
    for (const k of this.redisKeys) { try { await this.redis.del(k) } catch {} }
    try { await this.probe.drain() } catch {}
    try { (this.redis as any).close?.() } catch {}
  }
}
