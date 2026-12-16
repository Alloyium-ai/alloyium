import { randomBytes, randomUUID } from 'node:crypto'
import { z } from 'zod'
import { canonicalJson } from '../runtime/runtime_config_plane.ts'
import { sha256, type TunnelPolicy } from './tunnel_policy.ts'
import { CompanionEventStore, type EventSubscription } from './companion_events_store.ts'
import { COMPANION_INBOUND_EVENT, eventFiltersSchema, eventPayloadSchema, eventSubscribeSchema,
  eventUnsubscribeSchema, MCP_EVENT_MAX_BYTES, type CompanionEventsPolicy, type EventMutationControl } from './companion_events_policy.ts'
import { callbackUrl, equalChallenge, postWebhook, webhookKey, webhookSignature, type WebhookPost } from './companion_webhook.ts'
import type { InboxMessageRow } from '../transport/a2a_inbox_store.ts'
import { throwIfTunnelAborted } from './tunnel_abort.ts'

export class EventProtocolError extends Error {
  constructor(readonly code: number, message: string, readonly data: { reason: string }) { super(message) }
}

function identity(owner: string, params: { name: string; arguments: unknown; delivery: { url: string } }): string {
  return `sub_${sha256(canonicalJson({ owner, name: params.name, arguments: params.arguments, url: params.delivery.url }))}`
}

function matches(row: InboxMessageRow, filters: Record<string, string>): boolean {
  const fields: Record<string, unknown> = { from: row.from_agent, type: row.msg_type, corr: row.corr,
    thread: row.thread, schema: row.body_schema, job_id: row.body_job_id }
  return Object.entries(filters).every(([key, value]) => fields[key] === value)
}

export class CompanionEvents {
  private timer?: ReturnType<typeof setTimeout>
  private stopped = true
  private running?: Promise<void>
  private pollMs?: number
  constructor(readonly owner: string, readonly store: CompanionEventStore,
    private readonly readPolicy: () => Promise<TunnelPolicy>, private readonly post: WebhookPost = postWebhook,
    private readonly now: () => number = Date.now, initialPollMs?: number) { this.pollMs = initialPollMs }

  private async policy(): Promise<TunnelPolicy & { events: CompanionEventsPolicy }> {
    const policy = await this.readPolicy()
    if (policy.peer_id !== this.owner || !policy.enabled || !policy.events
      || !policy.tools.some(tool => tool.name === 'a2a-inbox-messages')) throw new Error('tunnel_events_denied')
    return policy as TunnelPolicy & { events: CompanionEventsPolicy }
  }

  async list(): Promise<{ events: unknown[] }> {
    const policy = await this.readPolicy()
    if (policy.peer_id !== this.owner) throw new Error('tunnel_events_denied')
    if (!policy.enabled || !policy.events) return { events: [] }
    return { events: policy.events.names.map(name => ({ name, delivery: ['webhook'],
      description: 'A verified fleet message, request, correlated reply, or job status arrived in your durable inbox. The body contains the sender content.',
      inputSchema: z.toJSONSchema(eventFiltersSchema), payloadSchema: eventPayloadSchema })) }
  }

  private headers(subscription: EventSubscription, id: string, body: string): Record<string, string> {
    const timestamp = Math.floor(this.now() / 1000)
    const signatures = [webhookSignature(subscription.secret, id, timestamp, body)]
    if (subscription.previous_secret && this.now() < subscription.rotation_until)
      signatures.push(webhookSignature(subscription.previous_secret, id, timestamp, body))
    return { 'Content-Type': 'application/json', 'webhook-id': id, 'webhook-timestamp': String(timestamp),
      'webhook-signature': signatures.join(' '), 'X-MCP-Subscription-Id': subscription.id }
  }

  private async verify(subscription: EventSubscription, config: CompanionEventsPolicy, control?: EventMutationControl): Promise<void> {
    const challenge = randomBytes(32).toString('base64url'), id = `msg_verification_${randomUUID()}`
    const expires = this.now() + config.timeout_ms
    const body = JSON.stringify({ type: 'verification', challenge })
    try {
      const response = await this.post(subscription.url, this.headers(subscription, id, body), body, config.timeout_ms, config.resolver_url,
        undefined, { signal: control?.signal, maxResponseBytes: config.callback_response_max_bytes })
      throwIfTunnelAborted(control?.signal)
      if (this.now() >= expires) throw new Error('timeout')
      let returned: unknown
      try { returned = JSON.parse(response.body).challenge } catch {}
      if (response.status < 200 || response.status >= 300 || !equalChallenge(returned, challenge)) throw new Error('challenge_failed')
    } catch (error) {
      throwIfTunnelAborted(control?.signal)
      const message = error instanceof Error ? error.message : ''
      const reason = ['invalid_callback_url', 'callback_address_blocked', 'callback_dns_failed', 'timeout', 'challenge_failed'].includes(message)
        ? message : 'challenge_failed'
      throw new EventProtocolError(-32015, 'CallbackEndpointError', { reason })
    }
  }

  async subscribe(input: unknown, control?: EventMutationControl): Promise<{ id: string; refreshBefore: string | null; cursor: string; truncated: boolean }> {
    throwIfTunnelAborted(control?.signal)
    const params = eventSubscribeSchema.parse(input), id = identity(this.owner, params)
    const expected = this.store.generation(id, this.owner), initial = await this.policy(), config = structuredClone(initial.events)
    throwIfTunnelAborted(control?.signal)
    try { webhookKey(params.delivery.secret); callbackUrl(params.delivery.url) }
    catch { throw new EventProtocolError(-32602, 'Invalid subscription', { reason: 'invalid_delivery' }) }
    const existing = this.store.get(id), bounds = this.store.bounds(this.owner)
    const requested = params.cursor ? this.store.sequence(this.owner, params.cursor) : bounds.last
    if (requested > bounds.last) throw new EventProtocolError(-32602, 'Invalid cursor', { reason: 'cursor_ahead' })
    const cursor = existing?.cursor ?? Math.max(requested, bounds.first > 0 ? bounds.first - 1 : 0)
    const now = this.now(), ttl = params.ttlMs === null && config.allow_no_expiry ? null
      : Math.max(config.min_ttl_ms, Math.min(params.ttlMs ?? config.default_ttl_ms, config.max_ttl_ms))
    const changed = existing?.secret !== params.delivery.secret
    const subscription: EventSubscription = { id, owner: this.owner, name: params.name, arguments: params.arguments,
      url: params.delivery.url, secret: params.delivery.secret,
      previous_secret: changed ? existing?.secret ?? null : existing?.previous_secret ?? null,
      rotation_until: changed ? now + config.rotation_ms : existing?.rotation_until ?? 0,
      verified_until: existing?.verified_until ?? 0, expires_at: ttl === null ? null : now + ttl,
      cursor, attempts: 0, next_attempt: 0, state: 'active', stop_reason: null, generation: randomUUID() }
    if (changed || !existing || existing.verified_until <= now) {
      await this.verify(subscription, config, control)
      subscription.verified_until = this.now() + config.verification_cache_ms
    }
    // Verification awaits a callback. Revocation and policy changes still gate the commit.
    const current = await this.policy()
    throwIfTunnelAborted(control?.signal)
    if (canonicalJson(current.events) !== canonicalJson(config)) throw new Error('tunnel_policy_changed')
    if (!this.store.commit(subscription, expected, () => throwIfTunnelAborted(control?.signal)))
      throw new EventProtocolError(-32001, 'Subscription changed', { reason: 'subscription_changed' })
    control?.onCommit?.()
    return { id, refreshBefore: subscription.expires_at === null ? null : new Date(subscription.expires_at).toISOString(),
      cursor: this.store.cursor(this.owner, subscription.cursor), truncated: !existing && requested < bounds.first - 1 }
  }

  async unsubscribe(input: unknown, control?: EventMutationControl): Promise<Record<string, never>> {
    throwIfTunnelAborted(control?.signal)
    const params = eventUnsubscribeSchema.parse(input)
    // Ownership remains checked when a grant is revoked, so the client can stop its subscription.
    const policy = await this.readPolicy()
    if (policy.peer_id !== this.owner) throw new Error('tunnel_events_denied')
    this.store.stop(identity(this.owner, params), this.owner, randomUUID(), () => throwIfTunnelAborted(control?.signal))
    control?.onCommit?.()
    return {}
  }

  private event(subscription: EventSubscription, row: InboxMessageRow & { sequence: number }, config: CompanionEventsPolicy): Record<string, unknown> {
    const data = { id: row.env_id, from: row.from_agent, to: row.to_agent, type: row.msg_type, ts: row.ts,
      body: row.body, corr: row.corr, thread: row.thread } as Record<string, unknown>
    const event = { eventId: `evt_${sha256(`${this.owner}:${row.env_id}`)}`, name: subscription.name,
      timestamp: row.ts, data, cursor: this.store.cursor(this.owner, row.sequence) }
    if (Buffer.byteLength(JSON.stringify(event)) > MCP_EVENT_MAX_BYTES) {
      data.body_truncated = true; data.read_tool = 'a2a-inbox-messages'
      const bytes = Buffer.from(row.body), preview = (limit: number) => new TextDecoder().decode(bytes.subarray(0, limit), { stream: true })
      let low = 0, high = Math.min(bytes.length, config.preview_max_bytes)
      while (low < high) {
        const middle = Math.ceil((low + high) / 2)
        data.body = preview(middle)
        if (Buffer.byteLength(JSON.stringify(event)) <= MCP_EVENT_MAX_BYTES) low = middle
        else high = middle - 1
      }
      data.body = preview(low)
    }
    return event
  }

  private async deliver(subscription: EventSubscription, config: CompanionEventsPolicy): Promise<void> {
    const now = this.now()
    if (subscription.expires_at !== null && subscription.expires_at <= now) {
      this.store.update(subscription.id, subscription.generation, { state: 'stopped', stop_reason: 'expired' }); return
    }
    if (subscription.next_attempt > now) return
    if (subscription.previous_secret && now >= subscription.rotation_until) {
      this.store.update(subscription.id, subscription.generation, { previous_secret: null })
      subscription.previous_secret = null
    }
    const row = this.store.next(this.owner, subscription.cursor)
    if (!row) return
    if (!matches(row, subscription.arguments)) {
      this.store.update(subscription.id, subscription.generation, { cursor: row.sequence, attempts: 0, next_attempt: 0 }); return
    }
    await this.policy()
    const fresh = this.store.get(subscription.id)
    if (!fresh || fresh.state !== 'active' || fresh.generation !== subscription.generation) return
    const event = this.event(subscription, row, config), body = JSON.stringify(event), id = String(event.eventId)
    let status = 0
    try { status = (await this.post(subscription.url, this.headers(subscription, id, body), body, config.timeout_ms, config.resolver_url, async () => {
      const live = await this.policy(), active = this.store.get(subscription.id)
      if (!active || active.state !== 'active' || active.generation !== subscription.generation
        || active.expires_at !== null && active.expires_at <= this.now()
        || canonicalJson(live.events) !== canonicalJson(config)) throw new Error('tunnel_events_denied')
    }, { maxResponseBytes: config.callback_response_max_bytes })).status } catch {}
    process.stderr.write(JSON.stringify({ event: 'companion_webhook_result', subscription_id: subscription.id,
      event_id: id, status, attempt: subscription.attempts + 1, sequence: row.sequence }) + '\n')
    if (status >= 200 && status < 300) {
      this.store.update(subscription.id, subscription.generation, { cursor: row.sequence, attempts: 0, next_attempt: 0 }); return
    }
    const attempts = subscription.attempts + 1
    if (status === 410 || status === 413 || attempts >= config.max_attempts) {
      this.store.update(subscription.id, subscription.generation, { state: 'stopped', attempts,
        stop_reason: status === 410 ? 'receiver_gone' : status === 413 ? 'payload_refused' : 'attempts_exhausted' }); return
    }
    const delay = Math.min(config.retry_max_ms, config.retry_min_ms * 2 ** Math.min(attempts - 1, 30))
    this.store.update(subscription.id, subscription.generation, { attempts, next_attempt: now + delay })
  }

  async runOnce(): Promise<void> {
    if (this.running) return this.running
    const run = async () => {
      const policy = await this.policy()
      for (const subscription of this.store.active(this.owner)) {
        if (policy.events.names.includes(subscription.name as typeof COMPANION_INBOUND_EVENT)) await this.deliver(subscription, policy.events)
      }
    }
    this.running = run()
    try { await this.running } finally { this.running = undefined }
  }

  start(): void {
    if (!this.stopped) return
    if (!Number.isSafeInteger(this.pollMs) || this.pollMs! <= 0 || this.pollMs! > 2147483647)
      throw new Error('tunnel_events_poll_required')
    this.stopped = false
    const tick = async () => {
      try { const policy = await this.readPolicy(); this.pollMs = policy.events?.poll_ms ?? policy.limits.catalog_poll_ms; await this.runOnce() }
      catch {} // Retry at the last verified cadence. Unavailable authority never permits delivery.
      if (!this.stopped) { this.timer = setTimeout(() => { void tick() }, this.pollMs); this.timer.unref?.() }
    }
    void tick()
  }

  async stop(): Promise<void> {
    this.stopped = true; if (this.timer) clearTimeout(this.timer)
    await this.running?.catch(() => {}); this.store.close()
  }
}
