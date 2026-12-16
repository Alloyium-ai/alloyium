import { randomUUID } from 'node:crypto'
import { z } from 'zod'
import { buildHeartbeatSendArgs, type HeartbeatTarget } from './heartbeat_config.ts'
import type { HeartbeatSender } from './heartbeat_scheduler.ts'
import { bindDirectRequester, resolveConfigEntry, type RuntimeConfigProvider } from '../runtime/runtime_config_plane.ts'
import type { RuntimeConfigRedis } from '../runtime/runtime_config_projection.ts'

// These strings identify wire/config contracts, not deployment policy.
export const LIVE_HEARTBEAT_KEY = 'heartbeat.scheduler'
export const PM_TICK_ALERT_SCHEMA = 'operator.pm_tick.alert.v1'
// JS timers use a signed 32-bit delay. This is a runtime representation invariant.
const TIMER_MAX_MS = 2 ** 31 - 1
const duration = z.number().int().positive().max(TIMER_MAX_MS)
// These are A2A wire invariants enforced by validateSendArgs, not policy defaults.
const wireThread = z.string().min(1).max(128)
const wireTtl = duration.min(1000).max(7 * 24 * 3600 * 1000)
// A2A direct identities and topic tokens have this protocol grammar.
const identity = z.string().regex(/^[a-z0-9-]{1,64}$/).refine(id => !['all', 'wildcard'].includes(id))
const endpoint = z.string().url().refine(value => {
  const url = new URL(value)
  return ['http:', 'https:'].includes(url.protocol) && !url.username && !url.password && !url.search && !url.hash
})
const fileReference = z.string().regex(/^\/(?!.*(?:^|\/)\.{1,2}(?:\/|$))[^\s\x00-\x1f]+$/)
const monitorSchema = z.object({
  missed_after_ms: duration,
  alert_within_ms: duration,
  alert_to: z.string().regex(/^(?:topic:)?[a-z0-9-]{1,64}$/),
  alert_thread: wireThread,
  alert_ttl_ms: wireTtl,
  activity_url: endpoint,
  activity_page_size: z.number().int().positive(),
  activity_max_pages: z.number().int().positive(),
  intake_redis_url: z.string().url().refine(value => {
    const url = new URL(value)
    return ['redis:', 'rediss:'].includes(url.protocol) && !url.username && !url.password
  }),
  intake_stream: z.string().min(1),
  repositories: z.array(z.object({
    pulls_origin: endpoint,
    pulls_path: z.array(z.string().regex(/^[a-zA-Z0-9._-]+$/).refine(part => !['.', '..'].includes(part))).min(1),
    access_file: fileReference,
  }).strict()).min(1),
}).strict()

const policySchema = z.object({
  version: z.literal(1),
  enabled: z.boolean(),
  check_ms: duration,
  cycle_ms: duration,
  io_timeout_ms: duration,
  response_max_bytes: z.number().int().positive(),
  lease_ms: duration,
  transport_auth: z.enum(['none', 'nkey', 'creds']),
  bounds: z.object({
    interval_min_ms: duration,
    interval_max_ms: duration,
    ttl_min_ms: duration,
    ttl_max_ms: duration,
    text_max_bytes: z.number().int().positive(),
    targets_max: z.number().int().positive(),
    sources_max: z.number().int().positive(),
    activity_page_size_max: z.number().int().positive(),
    activity_max_pages: z.number().int().positive(),
  }).strict(),
  targets: z.array(z.object({
    agent_id: identity,
    enabled: z.boolean(),
    state_key: z.string().min(1),
    interval_ms: duration,
    ttl_ms: wireTtl,
    jitter_ms: z.number().int().nonnegative().max(TIMER_MAX_MS),
    prompt: z.string().min(1),
    // Thread length is the A2A wire grammar, not an operational budget.
    thread: wireThread,
    pm_monitor: monitorSchema.optional(),
  }).strict()),
}).strict()

export type LiveHeartbeatPolicy = z.infer<typeof policySchema>
export type LiveHeartbeatTarget = LiveHeartbeatPolicy['targets'][number]
export type PmMonitorPolicy = z.infer<typeof monitorSchema>
export type PmObservation = { last_activity_ms: number | null; last_intake_ms: number | null; prs_waiting: boolean }
export type LiveHeartbeatRevision = {
  policy: LiveHeartbeatPolicy
  revision: number
  actor: string
  reason: string
  rollback_of_revision: number | null
}

/** Validate all tunables against the bounds in the same audited policy. */
export function validateLiveHeartbeatPolicy(input: unknown): LiveHeartbeatPolicy {
  const policy = policySchema.parse(input)
  const bounds = policy.bounds
  if (bounds.interval_min_ms > bounds.interval_max_ms || bounds.ttl_min_ms > bounds.ttl_max_ms) throw new Error('heartbeat_bounds_invalid')
  // A cycle must fit observation I/O and a separate recovery I/O window.
  // Both windows use the audited live timeout; there is no fixed reserve.
  if (policy.io_timeout_ms + policy.io_timeout_ms > policy.cycle_ms
    || policy.lease_ms <= policy.cycle_ms) throw new Error('heartbeat_deadline_invalid')
  if (policy.check_ms > bounds.interval_min_ms) throw new Error('heartbeat_check_exceeds_min_interval')
  if (policy.targets.length > bounds.targets_max) throw new Error('heartbeat_target_bound_exceeded')
  const ids = new Set<string>()
  const keys = new Set<string>()
  for (const target of policy.targets) {
    if (ids.has(target.agent_id) || keys.has(target.state_key) || keys.has(`${target.state_key}:lease`)) throw new Error('heartbeat_duplicate_target_or_state')
    ids.add(target.agent_id)
    keys.add(target.state_key)
    keys.add(`${target.state_key}:lease`)
    if (target.interval_ms < bounds.interval_min_ms || target.interval_ms > bounds.interval_max_ms
      || target.ttl_ms < bounds.ttl_min_ms || target.ttl_ms > bounds.ttl_max_ms
      || target.ttl_ms >= target.interval_ms || target.jitter_ms >= target.interval_ms
      || target.interval_ms + target.jitter_ms > TIMER_MAX_MS) throw new Error('heartbeat_target_duration_invalid')
    for (const text of [target.prompt, target.thread, target.state_key, target.pm_monitor?.alert_thread]) {
      if (text !== undefined && (!text.trim() || Buffer.byteLength(text) > bounds.text_max_bytes)) throw new Error('heartbeat_text_bound_exceeded')
    }
    const prompt = target.prompt.toLowerCase()
    if (!prompt.includes('heartbeat') || !prompt.includes('do not reply') || !prompt.includes('fire authority')
      || !prompt.includes('operator') || !(prompt.includes('do not inform') || prompt.includes('do not notify'))
      || !prompt.includes('pending') || !(prompt.includes('inbox') || prompt.includes('task'))) throw new Error('heartbeat_prompt_unsafe')
    const monitor = target.pm_monitor
    // A crashed owner can retain its fenced lease for the full lifetime.
    // Recovery then waits for a poll, a projection read and a work cycle.
    if (monitor && (monitor.missed_after_ms < target.interval_ms + target.jitter_ms
      || policy.lease_ms + policy.check_ms + policy.cycle_ms + policy.cycle_ms > monitor.alert_within_ms
      || monitor.alert_ttl_ms < bounds.ttl_min_ms || monitor.alert_ttl_ms > bounds.ttl_max_ms
      || monitor.activity_page_size > bounds.activity_page_size_max
      || monitor.activity_max_pages > bounds.activity_max_pages
      || monitor.repositories.length > bounds.sources_max)) throw new Error('heartbeat_monitor_bound_invalid')
  }
  if (policy.enabled && !policy.targets.some(target => target.enabled)) throw new Error('heartbeat_enabled_without_targets')
  return policy
}

/** Read only a verified DB-authored projection; never fall back to YAML/env. */
export async function readLiveHeartbeatRevision(provider: RuntimeConfigProvider, subject: string, now = Date.now()): Promise<LiveHeartbeatRevision> {
  const result = await provider.read({ purpose: 'configuration' })
  if (!result.ok) throw new Error('heartbeat_projection_unavailable')
  const entry = resolveConfigEntry(result.snapshot, bindDirectRequester(subject), LIVE_HEARTBEAT_KEY, subject, now)
  if (!entry.found) throw new Error('heartbeat_live_policy_missing')
  const policy = validateLiveHeartbeatPolicy(entry.value)
  if (policy.targets.some(target => target.agent_id === subject)) throw new Error('heartbeat_self_target')
  if (policy.targets.some(target => target.pm_monitor?.alert_to === subject)) throw new Error('heartbeat_self_alert_target')
  return {
    policy, revision: result.snapshot.revision,
    actor: result.snapshot.publication.actor_id, reason: result.snapshot.publication.reason,
    rollback_of_revision: result.snapshot.rollback_of_revision ?? null,
  }
}

/** Refuse revisions whose ticks or generated incident events cannot fit the channel. */
export function validateLiveHeartbeatSenderCapacity(policy: LiveHeartbeatPolicy, maxBytes: number): void {
  if (!Number.isSafeInteger(maxBytes) || maxBytes <= 0 || policy.bounds.text_max_bytes > maxBytes) {
    throw new Error('heartbeat_sender_capacity_exceeded')
  }
  for (const target of policy.targets) {
    if (!target.enabled || !target.pm_monitor) continue
    // UUIDs have a fixed wire width. Revision integers use JS's safe integer
    // range; ISO dates use the ECMAScript TimeClip limit, including extended years.
    // All reason tokens together also bound retried durable incident facts.
    for (const event of ['raised', 'updated', 'cleared'] as const) {
      const body = serializePmAlert(target, {
        alert: { id: randomUUID(), reasons: Object.values(PM_ALERT_REASONS) }, event_id: randomUUID(), event,
        observed_at_ms: 8640000000000000, config_revision: Number.MAX_SAFE_INTEGER,
      })
      if (Buffer.byteLength(body) > maxBytes) throw new Error('heartbeat_sender_capacity_exceeded')
    }
  }
}

// These reason tokens are the incident wire contract, not operational policy.
const PM_ALERT_REASONS = {
  delivery: 'tick_delivery_overdue', stalled: 'pm_activity_and_intake_stalled', unavailable: 'observation_unavailable',
} as const

const alertSchema = z.object({ id: z.string(), reasons: z.array(z.string()) }).strict()
const pendingAlertSchema = z.object({
  event_id: z.string().uuid(),
  alert: alertSchema,
  event: z.enum(['raised', 'updated', 'cleared']),
  observed_at_ms: z.number().int().nonnegative(),
  config_revision: z.number().int().nonnegative(),
}).strict()
const stateSchema = z.object({
  version: z.literal(1), agent_id: identity,
  started_at_ms: z.number().int().nonnegative(), next_due_ms: z.number().int().nonnegative(),
  last_sent_ms: z.number().int().nonnegative().nullable(),
  interval_ms: duration, jitter_ms: z.number().int().nonnegative(),
  alert: alertSchema.nullable(),
  // One transition is in flight at a time. Its durable slot is never overwritten
  // by newer telemetry; retries finish it before recording the next transition.
  // The default reads version-1 state written before the outbox was introduced.
  pending_alert: pendingAlertSchema.nullable().default(null),
}).strict()
export type LiveHeartbeatState = z.infer<typeof stateSchema>

export interface HeartbeatStateStore {
  claim(key: string, owner: string, leaseMs: number): Promise<boolean>
  load(key: string): Promise<LiveHeartbeatState | null>
  save(key: string, owner: string, state: LiveHeartbeatState): Promise<void>
  release(key: string, owner: string): Promise<void>
}

// Lease suffix, Lua key counts and compare-and-set results are storage protocol invariants.
const SAVE_STATE = `if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[2], ARGV[2]); return 1`
const RELEASE_LEASE = `if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end; return 0`

/** Durable deadlines and fenced updates prevent duplicate active schedulers. */
export class RedisHeartbeatStateStore implements HeartbeatStateStore {
  constructor(private redis: RuntimeConfigRedis) {}
  async claim(key: string, owner: string, leaseMs: number): Promise<boolean> {
    return await this.redis.send('SET', [`${key}:lease`, owner, 'NX', 'PX', String(leaseMs)]) === 'OK'
  }
  async load(key: string): Promise<LiveHeartbeatState | null> {
    const value = await this.redis.get(key)
    return value === null ? null : stateSchema.parse(JSON.parse(value))
  }
  async save(key: string, owner: string, state: LiveHeartbeatState): Promise<void> {
    if (Number(await this.redis.send('EVAL', [SAVE_STATE, '2', `${key}:lease`, key, owner, JSON.stringify(state)])) !== 1) throw new Error('heartbeat_lease_lost')
  }
  async release(key: string, owner: string): Promise<void> {
    await this.redis.send('EVAL', [RELEASE_LEASE, '1', `${key}:lease`, owner])
  }
}

/** Run due targets independently of the recipient's Claude session. */
export class LiveHeartbeatScheduler {
  constructor(private options: {
    store: HeartbeatStateStore
    sender: HeartbeatSender
    observe: (target: LiveHeartbeatTarget, policy: LiveHeartbeatPolicy, now: number) => Promise<PmObservation>
    now?: () => number
    random?: () => number
    log?: (event: string, fields: Record<string, unknown>) => void
  }) {}

  async poll(revision: LiveHeartbeatRevision): Promise<void> {
    const { policy } = revision
    if (!policy.enabled) return
    // Targets share a cycle deadline, so a slow observer must not starve the
    // remaining targets. Each still owns its independent fenced Redis lease.
    await Promise.all(policy.targets.filter(target => target.enabled).map(async target => {
      const owner = randomUUID()
      if (!await this.options.store.claim(target.state_key, owner, policy.lease_ms)) return
      try { await this.runTarget(target, revision, owner) }
      finally { await this.options.store.release(target.state_key, owner) }
    }))
  }

  private async runTarget(target: LiveHeartbeatTarget, revision: LiveHeartbeatRevision, owner: string): Promise<void> {
    const now = (this.options.now ?? Date.now)()
    const store = this.options.store
    let state = await store.load(target.state_key)
    if (state && state.agent_id !== target.agent_id) throw new Error('heartbeat_state_identity_mismatch')
    if (!state) {
      state = { version: 1, agent_id: target.agent_id, started_at_ms: now, next_due_ms: now + this.delay(target),
        last_sent_ms: null, interval_ms: target.interval_ms, jitter_ms: target.jitter_ms, alert: null, pending_alert: null }
      await store.save(target.state_key, owner, state)
    } else if (state.interval_ms !== target.interval_ms || state.jitter_ms !== target.jitter_ms) {
      state.next_due_ms = (state.last_sent_ms ?? state.started_at_ms) + this.delay(target)
      state.interval_ms = target.interval_ms
      state.jitter_ms = target.jitter_ms
      await store.save(target.state_key, owner, state)
    }
    if (now >= state.next_due_ms) {
      const heartbeatTarget: HeartbeatTarget = { agentId: target.agent_id, intervalMs: target.interval_ms,
        ttlMs: target.ttl_ms, jitterMs: target.jitter_ms, prompt: target.prompt, thread: target.thread }
      const args = buildHeartbeatSendArgs(heartbeatTarget)
      // A stable tick id makes an at-least-once retry after a crash recognizable.
      args.attrs.tick_id = `${target.agent_id}:${state.next_due_ms}`
      args.attrs.config_revision = String(revision.revision)
      if (await this.send(args)) {
        state.last_sent_ms = now
        state.next_due_ms = now + this.delay(target)
        await store.save(target.state_key, owner, state)
        this.options.log?.('heartbeat_sent', { target: target.agent_id, tick_id: args.attrs.tick_id, revision: revision.revision })
      } else {
        this.options.log?.('heartbeat_send_failed', { target: target.agent_id, tick_id: args.attrs.tick_id, revision: revision.revision })
      }
    }
    if (!target.pm_monitor) return
    const reasons: string[] = []
    if (now - (state.last_sent_ms ?? state.started_at_ms) >= target.pm_monitor.missed_after_ms) reasons.push(PM_ALERT_REASONS.delivery)
    try {
      const observation = await this.options.observe(target, revision.policy, now)
      const lastProgress = Math.max(state.started_at_ms, observation.last_activity_ms ?? 0, observation.last_intake_ms ?? 0)
      if (observation.prs_waiting && now - lastProgress >= target.pm_monitor.missed_after_ms) reasons.push(PM_ALERT_REASONS.stalled)
    } catch {
      // Missing telemetry must never look like healthy PM progress or a clear.
      reasons.push(PM_ALERT_REASONS.unavailable)
    }
    // Flush old debt even when PM has recovered. An acknowledged send followed
    // by a failed save retries the exact same event, including its event id.
    if (!await this.flushAlert(target, state, owner)) return
    const previous = state.alert
    let event: z.infer<typeof pendingAlertSchema>['event'] | null = null
    let alert = previous
    if (reasons.length && !previous) {
      alert = { id: randomUUID(), reasons }
      event = 'raised'
    } else if (!reasons.length && previous) {
      event = 'cleared'
    } else if (previous && JSON.stringify(previous.reasons) !== JSON.stringify(reasons)) {
      alert = { ...previous, reasons }
      event = 'updated'
    }
    if (event && alert) {
      state.alert = event === 'cleared' ? null : alert
      state.pending_alert = { event_id: randomUUID(), alert, event, observed_at_ms: now, config_revision: revision.revision }
      // Persist both the logical incident transition and its event before I/O.
      await store.save(target.state_key, owner, state)
      await this.flushAlert(target, state, owner)
    }
  }

  private async flushAlert(target: LiveHeartbeatTarget, state: LiveHeartbeatState, owner: string): Promise<boolean> {
    const pending = state.pending_alert
    if (!pending) return true
    if (!await this.alert(target, pending)) return false
    state.pending_alert = null
    await this.options.store.save(target.state_key, owner, state)
    return true
  }

  private delay(target: LiveHeartbeatTarget): number {
    return target.interval_ms + Math.floor((this.options.random ?? Math.random)() * target.jitter_ms)
  }

  private async alert(target: LiveHeartbeatTarget, pending: z.infer<typeof pendingAlertSchema>): Promise<boolean> {
    const monitor = target.pm_monitor!
    const { alert, event, event_id, config_revision } = pending
    // Routing and TTL remain live policy; the event identity and facts are durable.
    const sent = await this.send({ to: monitor.alert_to, type: 'msg', thread: monitor.alert_thread, ttl_ms: monitor.alert_ttl_ms,
      body: serializePmAlert(target, pending), attrs: { schema: PM_TICK_ALERT_SCHEMA, event, event_id, agent_id: target.agent_id, reply_expected: 'false' } })
    this.options.log?.(sent ? 'pm_tick_alert_sent' : 'pm_tick_alert_send_failed', { event, event_id, alert_id: alert.id, reasons: alert.reasons, revision: config_revision })
    return sent
  }

  private async send(args: Record<string, unknown>): Promise<boolean> {
    try {
      const result = await this.options.sender.callTool('a2a_send', args)
      const sent = JSON.parse(result?.content?.[0]?.text ?? '')
      return sent?.ok === true
    } catch { return false }
  }
}

/** Share the exact body encoder between activation checks and outbox delivery. */
function serializePmAlert(target: LiveHeartbeatTarget, pending: z.infer<typeof pendingAlertSchema>): string {
  return JSON.stringify({ schema: PM_TICK_ALERT_SCHEMA, alert_id: pending.alert.id, event_id: pending.event_id,
    event: pending.event, agent_id: target.agent_id, reasons: pending.alert.reasons,
    observed_at: new Date(pending.observed_at_ms).toISOString(), config_revision: pending.config_revision, advisory_only: true })
}
