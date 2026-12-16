// triage/bus.ts — the thin transport seam the triage agent cores sit on.
//
// Every core (watcher, coordinator, specialists) talks to the A2A bus ONLY
// through this `Bus` interface, and reacts to inbound traffic through a single
// `handle(content, attrs)` method. In production the bus is `A2ABus`, a wrapper
// over a live `A2AChannel` (a2a-channel.ts). In the integration eval the SAME
// cores run against a real A2AChannel too — so the eval exercises production
// code, not a reimplementation.
import type { A2AChannel } from '../src/transport/a2a-channel.ts'

export type SendType = 'msg' | 'request' | 'reply'
export type SendOpts = { type?: SendType; corr?: string; thread?: string; ttl_ms?: number; attrs?: Record<string, string> }
export type SendResult = { ok: boolean; id?: string; error?: string }

// The inbound envelope as the A2AChannel hands it to a message handler
// (buildA2AAttrs in a2a-channel.ts) plus the decoded JSON body.
export type Inbound = {
  feed?: string
  kind?: 'direct' | 'topic'
  subject?: string
  from?: string
  to?: string
  type?: SendType
  id?: string
  ts?: string
  thread?: string
  corr?: string
}

export interface Bus {
  readonly id: string
  /** Send a JSON body to a peer inbox or `topic:<name>`. Returns the minted envelope id. */
  send(to: string, body: unknown, opts?: SendOpts): Promise<SendResult>
  /** Subscribe to a broadcast topic (must complete before relying on its deltas). */
  joinTopic(topic: string): Promise<void>
  /** Live peers by presence (excluding self). */
  peers(): Promise<string[]>
}

const unwrap = (r: any): any => {
  // A2AChannel.callTool returns an MCP result { content:[{text:<json>}] }.
  try { return JSON.parse(r?.content?.[0]?.text ?? 'null') } catch { return null }
}

/** A `Bus` backed by a live A2AChannel — the production transport. */
export class A2ABus implements Bus {
  constructor(public readonly id: string, private ch: A2AChannel) {}
  async send(to: string, body: unknown, opts: SendOpts = {}): Promise<SendResult> {
    const args: Record<string, any> = { to, body: typeof body === 'string' ? body : JSON.stringify(body) }
    if (opts.type) args.type = opts.type
    if (opts.corr) args.corr = opts.corr
    if (opts.thread) args.thread = opts.thread
    if (opts.ttl_ms != null) args.ttl_ms = opts.ttl_ms
    if (opts.attrs) args.attrs = opts.attrs
    const r = unwrap(await this.ch.callTool('a2a_send', args))
    return r && r.ok ? { ok: true, id: r.id } : { ok: false, error: r?.error ?? 'send_failed' }
  }
  async joinTopic(topic: string): Promise<void> { await this.ch.callTool('a2a_join_topic', { topic }) }
  async peers(): Promise<string[]> {
    const r = unwrap(await this.ch.callTool('a2a_peers', {}))
    return r?.ok && Array.isArray(r.peers) ? r.peers.map((p: any) => p.id) : []
  }
}
