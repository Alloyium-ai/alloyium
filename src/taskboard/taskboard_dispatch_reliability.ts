import { createHash } from 'node:crypto'
import { bindDirectRequester, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'

export const DISPATCH_RELIABILITY_CONFIG_KEY = 'taskboard.dispatcher.reliability'

export type DispatchReliabilityPolicy = {
  retry_enabled: boolean
  max_retries: number
  max_retry_elapsed_ms: number
  retry_delays_ms: number[]
  audit_sweep_ms: number
  audit_batch_size: number
  ops_topic: string
  /** Per-request deadline for the dispatcher's Forgejo lookups (review checkout, source pin). */
  http_deadline_ms: number
}

/** A JavaScript timer holds at most a signed 32-bit millisecond delay (timer invariant). */
export const DISPATCH_TIMER_MAX_MS = 2 ** 31 - 1

/** Whether `value` is a usable HTTP deadline: a positive whole millisecond count a timer can hold. */
export function validDispatchHttpDeadlineMs(value: unknown): value is number {
  return positiveInteger(value) && value <= DISPATCH_TIMER_MAX_MS
}

/** Read the signed policy for every retry. Stale or legacy values cannot authorize retries. */
export async function readDispatchReliabilityPolicy(config: Pick<RuntimeConfigResolver, 'config'> | null,
  requesterId: string): Promise<DispatchReliabilityPolicy> {
  if (!config) throw new Error('dispatcher_reliability_config_required')
  const result = await config.config({ requester: bindDirectRequester(requesterId),
    key: DISPATCH_RELIABILITY_CONFIG_KEY, target: DISPATCH_RELIABILITY_CONFIG_KEY })
  const value = result.value as DispatchReliabilityPolicy | undefined
  if (!result.found || result.stale || result.fallback || result.wildcard_match !== false || result.migration_mode !== 'store' || !value
    || typeof value.retry_enabled !== 'boolean' || !positiveInteger(value.max_retries)
    || !positiveInteger(value.max_retry_elapsed_ms)
    || !Array.isArray(value.retry_delays_ms) || value.retry_delays_ms.length !== value.max_retries
    || value.retry_delays_ms.some(delay => !positiveInteger(delay) || delay > DISPATCH_TIMER_MAX_MS)
    || !positiveInteger(value.audit_sweep_ms) || !positiveInteger(value.audit_batch_size)
    || value.audit_sweep_ms > DISPATCH_TIMER_MAX_MS
    || typeof value.ops_topic !== 'string' || !/^[a-z0-9-]{1,64}$/.test(value.ops_topic)
    || !validDispatchHttpDeadlineMs(value.http_deadline_ms)) {
    throw new Error('dispatcher_reliability_config_invalid')
  }
  return value
}

/**
 * The HTTP deadline as a live provider: each call reads the signed row again, so a new row
 * revision applies without a restart.
 */
export function dispatchHttpDeadline(policy: () => Promise<DispatchReliabilityPolicy>): () => Promise<number> {
  return async () => (await policy()).http_deadline_ms
}

function positiveInteger(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) > 0
}

export type DispatchAuditEvent = {
  schema: 'taskboard.dispatch.audit.v1'
  event_id: string
  occurred_at: string
  kind: 'unmatched_reply' | 'malformed_reply' | 'confirmed_reply' | 'dispatch_retry' | 'dispatch_retry_exhausted'
  job_id: string
  envelope_id?: string
  state?: 'unattributed-pending-confirmation' | 'confirmed'
  gating: false
  reply_kind?: string
  reviewer_agent_id?: string
  review_request_id?: number
  role_key?: string
  commit_sha?: string
  verdict?: string
  reason?: string
  event?: string
  attempt?: number
  max_deliver?: number
  retry_delay_ms?: number
  retry_started_at_ms?: number
  confirms?: string[]
}

export type DispatchAuditStorage = {
  save(event: DispatchAuditEvent): Promise<void>
  pending(jobId: string, batchSize: number): Promise<DispatchAuditEvent[]>
  outbox(batchSize: number): Promise<DispatchAuditEvent[]>
  delivered(eventId: string): Promise<void>
  retryStarted(eventId: string, nowMs: number): Promise<number>
}

type AuditRedis = { send(command: string, args: Array<string | number>): Promise<any> }

/** Ledger records have no expiry. The outbox retains records until the signed topic send succeeds. */
export class RedisDispatchAuditStorage implements DispatchAuditStorage {
  private outboxCursor = '0'
  constructor(private redis: AuditRedis, private prefix: string) {}
  private jobKey(jobId: string): string { return `${this.prefix}:job:${auditId(jobId)}` }

  async save(event: DispatchAuditEvent): Promise<void> {
    await this.redis.send('EVAL', [SAVE_AUDIT, 2, this.jobKey(event.job_id), `${this.prefix}:outbox`,
      event.event_id, JSON.stringify(event)])
  }

  async pending(jobId: string, batchSize: number): Promise<DispatchAuditEvent[]> {
    const records: DispatchAuditEvent[] = []
    let cursor = '0'
    do {
      const page = await this.redis.send('HSCAN', [this.jobKey(jobId), cursor, 'COUNT', batchSize])
      cursor = String(page[0])
      for (let i = 1; i < page[1].length; i += 2) {
        const event = JSON.parse(page[1][i]) as DispatchAuditEvent
        if (event.state === 'unattributed-pending-confirmation') records.push(event)
      }
    } while (cursor !== '0')
    return records
  }

  async outbox(batchSize: number): Promise<DispatchAuditEvent[]> {
    // Redis COUNT is a hint. Cap the returned page before delivery.
    const page = await this.redis.send('HSCAN', [`${this.prefix}:outbox`, this.outboxCursor, 'COUNT', batchSize])
    this.outboxCursor = String(page[0])
    const records: DispatchAuditEvent[] = []
    for (let i = 1; i < page[1].length && records.length < batchSize; i += 2) records.push(JSON.parse(page[1][i]))
    return records
  }

  async delivered(eventId: string): Promise<void> {
    await this.redis.send('HDEL', [`${this.prefix}:outbox`, eventId])
  }

  async retryStarted(eventId: string, nowMs: number): Promise<number> {
    const key = `${this.prefix}:retry-started`
    await this.redis.send('HSETNX', [key, eventId, nowMs])
    const started = Number(await this.redis.send('HGET', [key, eventId]))
    if (!positiveInteger(started)) throw new Error('dispatcher_retry_window_invalid')
    return started
  }
}

// Deduplicate receipt delivery and update confirmed pending records in one transaction.
const SAVE_AUDIT = `
if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 1 then return 0 end
local event = cjson.decode(ARGV[2])
for _, id in ipairs(event.confirms or {}) do
  local raw = redis.call('HGET', KEYS[1], id)
  if raw then
    local pending = cjson.decode(raw)
    pending.state = 'confirmed'
    pending.confirmed_by = event.reviewer_agent_id
    pending.confirmation_event_id = event.event_id
    redis.call('HSET', KEYS[1], id, cjson.encode(pending))
  end
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
return 1`

export function auditId(value: string): string { return createHash('sha256').update(value).digest('hex') }

export function dispatchAuditEvent(input: Omit<DispatchAuditEvent, 'schema' | 'event_id' | 'occurred_at' | 'gating'>): DispatchAuditEvent {
  return { ...input, schema: 'taskboard.dispatch.audit.v1', event_id: auditId(JSON.stringify(input)),
    occurred_at: new Date().toISOString(), gating: false }
}

/** A2A topic envelopes are visible in the portal observer and on the configured ops topic. */
export class TaskboardDispatchAudit {
  constructor(private opts: {
    storage: DispatchAuditStorage
    policy: () => Promise<DispatchReliabilityPolicy>
    publish: (topic: string, event: DispatchAuditEvent) => Promise<void>
  }) {}

  async record(input: Parameters<typeof dispatchAuditEvent>[0]): Promise<void> {
    await this.opts.storage.save(dispatchAuditEvent(input))
    // Publication failure leaves the durable outbox for the next sweep.
    await this.flush().catch(() => {})
  }

  retryStarted(eventId: string, nowMs: number): Promise<number> {
    return this.opts.storage.retryStarted(eventId, nowMs)
  }

  async confirm(input: Parameters<typeof dispatchAuditEvent>[0]): Promise<void> {
    const policy = await this.opts.policy()
    const pending = await this.opts.storage.pending(input.job_id, policy.audit_batch_size)
    const confirms = pending.filter(event => event.verdict === input.verdict
      && (!event.commit_sha || event.commit_sha === input.commit_sha)).map(event => event.event_id)
    await this.record({ ...input, kind: 'confirmed_reply', state: 'confirmed', confirms })
  }

  async flush(): Promise<void> {
    const policy = await this.opts.policy()
    for (const event of await this.opts.storage.outbox(policy.audit_batch_size)) {
      await this.opts.publish(policy.ops_topic, event)
      await this.opts.storage.delivered(event.event_id)
    }
  }
}

export type AuditedTaskboardMessage = {
  ack(): void
  nak(millis: number): void
  term(): void
  info: { deliveryCount: number }
}

/** Persist retry evidence before asking JetStream to redeliver or terminate the event. */
export async function settleAuditedTaskboardMessage(msg: AuditedTaskboardMessage,
  result: { action: string; job_id?: string; event_id?: string; error?: string } | null,
  policy: () => Promise<DispatchReliabilityPolicy>, audit: Pick<TaskboardDispatchAudit, 'record' | 'retryStarted'>,
  fallback: { job_id: string; event_id?: string }, nowMs = Date.now()): Promise<'ack' | 'nak' | 'term'> {
  if (result && result.action !== 'dispatch_failed') { msg.ack(); return 'ack' }
  const limits = await policy()
  const attempt = msg.info.deliveryCount
  if (!positiveInteger(attempt)) throw new Error('dispatcher_delivery_count_invalid')
  const started = await audit.retryStarted(fallback.event_id ?? fallback.job_id, nowMs)
  const exhausted = !limits.retry_enabled || attempt > limits.max_retries
    || nowMs - started >= limits.max_retry_elapsed_ms
  const delay = limits.retry_delays_ms[Math.min(attempt - 1, limits.max_retries - 1)]!
  await audit.record({ kind: exhausted ? 'dispatch_retry_exhausted' : 'dispatch_retry',
    job_id: result?.job_id ?? fallback.job_id, event: result?.event_id ?? fallback.event_id,
    reason: !limits.retry_enabled ? 'retry_disabled' : result?.error ?? 'dispatch_exception',
    attempt, max_deliver: limits.max_retries + 1, retry_started_at_ms: started, retry_delay_ms: delay })
  if (exhausted) { msg.term(); return 'term' }
  // Do not request a delivery beyond the elapsed-time bound.
  msg.nak(Math.min(delay, Math.max(1, limits.max_retry_elapsed_ms - (nowMs - started))))
  return 'nak'
}

/** Check bounds before a redelivery can launch another job. Initial deliveries remain enabled. */
export async function admitTaskboardRedelivery(msg: AuditedTaskboardMessage,
  policy: () => Promise<DispatchReliabilityPolicy>, audit: Pick<TaskboardDispatchAudit, 'record' | 'retryStarted'>,
  identity: { job_id: string; event_id?: string }, nowMs = Date.now()): Promise<boolean> {
  if (msg.info.deliveryCount === 1) return true
  const limits = await policy()
  const started = await audit.retryStarted(identity.event_id ?? identity.job_id, nowMs)
  if (limits.retry_enabled && msg.info.deliveryCount <= limits.max_retries + 1
    && nowMs - started < limits.max_retry_elapsed_ms) return true
  await audit.record({ kind: 'dispatch_retry_exhausted', ...identity,
    reason: !limits.retry_enabled ? 'retry_disabled' : 'retry_bound_reached',
    attempt: msg.info.deliveryCount, max_deliver: limits.max_retries + 1, retry_started_at_ms: started })
  msg.term()
  return false
}
