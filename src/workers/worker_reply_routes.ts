// Reply obligations of a worker.
//
// The fleet-visible lifecycle record deliberately carries no requester, corr or raw job id. To tell
// a requester that its job was interrupted (by a restart, a frozen run or a failed delivery), the
// worker keeps one PRIVATE route per admitted job in a separate Redis hash, written under the same
// presence-ownership guard as the lifecycle record. A route is removed once the outcome reached its
// requester. Delivery is retried in the background with a capped, doubling delay; it never blocks
// admission.
import { publicWorkerJobRef, type WorkerTerminalOutcome } from './worker_lifecycle.ts'
import { workerRecoveryBackoffMs, type WorkerRecoveryPolicy } from './worker_recovery_policy.ts'

export const WORKER_REPLY_ROUTE_SCHEMA = 'alloyium.worker.reply-route.v1'

export type WorkerReplyRoutePhase = 'active' | 'undelivered'

export type WorkerReplyRoute = {
  schema: typeof WORKER_REPLY_ROUTE_SCHEMA
  job_ref: string
  job_id: string
  to: string
  corr: string
  /** Provider failure envelope to send as the notice, e.g. `{ schema: 'codex.job.failed.v1', job_id }`. Absent: plain text. */
  failure_body?: Record<string, unknown>
  phase: WorkerReplyRoutePhase
  outcome?: WorkerTerminalOutcome
  admitted_at: string
}

/** What a gateway supplies when it admits a job that has a requester to answer. */
export type WorkerReplyRouteInput = { to: string; corr: string; failureBody?: Record<string, unknown> }

/** A reply ready for sendTerminalReply. */
export type WorkerReplyNotice = { to: string; corr: string; body: string }

// Protocol grammar, not tunables: the A2A transport token for an agent id (a2a-channel.ts TOKEN_RE)
// and the reply correlation id that validateSendArgs accepts (1..256 characters).
const AGENT_ID_RE = /^[a-z0-9-]{1,64}$/
const CORR_RE = /^[^\u0000-\u001f\u007f]{1,256}$/
const JOB_REF_RE = /^job:[a-f0-9]{16}$/
const CONTROL_RE = /[\u0000-\u001f\u007f]/

const isObject = (value: unknown): value is Record<string, unknown> =>
  typeof value === 'object' && value !== null && !Array.isArray(value)

function cleanText(value: unknown, re?: RegExp): string | undefined {
  if (typeof value !== 'string' || !value || CONTROL_RE.test(value)) return undefined
  return re && !re.test(value) ? undefined : value
}

/**
 * Build a route for an admitted job. Returns undefined when the input cannot be routed or when the
 * serialized route would exceed `maxBytes` (the channel's configured send cap: a route that large
 * could not be answered as one reply anyway).
 */
export function buildWorkerReplyRoute(jobId: string, input: WorkerReplyRouteInput, admittedAtMs: number, maxBytes: number): WorkerReplyRoute | undefined {
  const jobRef = publicWorkerJobRef(jobId)
  const to = cleanText(input.to, AGENT_ID_RE)
  const corr = cleanText(input.corr, CORR_RE)
  if (!jobRef || !to || !corr) return undefined
  const route: WorkerReplyRoute = {
    schema: WORKER_REPLY_ROUTE_SCHEMA,
    job_ref: jobRef,
    job_id: jobId,
    to,
    corr,
    ...(isObject(input.failureBody) ? { failure_body: input.failureBody } : {}),
    phase: 'active',
    admitted_at: new Date(admittedAtMs).toISOString(),
  }
  return Buffer.byteLength(JSON.stringify(route)) <= maxBytes ? route : undefined
}

/** Strict parser for a route read back from Redis. Anything malformed is dropped, never repaired. */
export function parseWorkerReplyRoute(raw: unknown): WorkerReplyRoute | undefined {
  let value: unknown = raw
  if (typeof raw === 'string') { try { value = JSON.parse(raw) } catch { return undefined } }
  if (!isObject(value) || value.schema !== WORKER_REPLY_ROUTE_SCHEMA) return undefined
  const jobId = cleanText(value.job_id)
  const jobRef = cleanText(value.job_ref, JOB_REF_RE)
  const to = cleanText(value.to, AGENT_ID_RE)
  const corr = cleanText(value.corr, CORR_RE)
  const admittedAt = cleanText(value.admitted_at)
  if (!jobId || !jobRef || publicWorkerJobRef(jobId) !== jobRef || !to || !corr || !admittedAt || !Number.isFinite(Date.parse(admittedAt))) return undefined
  if (value.phase !== 'active' && value.phase !== 'undelivered') return undefined
  if (value.failure_body !== undefined && !isObject(value.failure_body)) return undefined
  const outcome = typeof value.outcome === 'string' ? value.outcome as WorkerTerminalOutcome : undefined
  return {
    schema: WORKER_REPLY_ROUTE_SCHEMA,
    job_ref: jobRef,
    job_id: jobId,
    to,
    corr,
    ...(value.failure_body ? { failure_body: value.failure_body as Record<string, unknown> } : {}),
    phase: value.phase,
    ...(outcome ? { outcome } : {}),
    admitted_at: new Date(Date.parse(admittedAt)).toISOString(),
  }
}

/**
 * The reply that tells a requester its job ended without a normal result. A provider envelope keeps
 * its schema so existing requesters match it like any other failure; `error` names the cause.
 */
export function buildWorkerReplyNotice(route: WorkerReplyRoute, error: string, status: string): WorkerReplyNotice {
  const body = route.failure_body
    ? JSON.stringify({ ...route.failure_body, error, status, ...(route.outcome ? { original_outcome: route.outcome } : {}) })
    : `(error: ${error}; job ${route.job_id} ${status})`
  return { to: route.to, corr: route.corr, body }
}

// ── Redis persistence ─────────────────────────────────────────────────────────

export type RouteRedis = { send(command: string, args: string[]): Promise<unknown> }

// Write only while this process still owns the agent's presence token, so a stale instance can never
// add routes after a successor claimed the id. Same token check as WORKER_LIFECYCLE_PUBLISH_SCRIPT.
export const WORKER_ROUTE_PUT_SCRIPT =
  "local v=redis.call('GET',KEYS[1]); if v==false then return 0 end; " +
  "local ok,d=pcall(cjson.decode,v); if not ok or type(d)~='table' or d.token~=ARGV[1] then return 0 end; " +
  "redis.call('HSET',KEYS[2],ARGV[2],ARGV[3]); redis.call('EXPIRE',KEYS[2],tonumber(ARGV[4])); return 1"
// Compare-and-delete: remove a route only if it is still the exact value this process settled, so a
// re-admitted job with the same id keeps its new route.
export const WORKER_ROUTE_DEL_SCRIPT =
  "local v=redis.call('HGET',KEYS[1],ARGV[1]); if v==false then return 0 end; " +
  "if v~=ARGV[2] then return 0 end; redis.call('HDEL',KEYS[1],ARGV[1]); return 1"
// HGETALL encoded as JSON, so the result shape does not depend on the RESP protocol version.
export const WORKER_ROUTE_READ_SCRIPT =
  "return cjson.encode(redis.call('HGETALL',KEYS[1]))"

export async function putWorkerReplyRoute(redis: RouteRedis, presenceKey: string, routesKey: string, token: string, route: WorkerReplyRoute, ttlS: number): Promise<{ ok: boolean; value: string }> {
  const value = JSON.stringify(route)
  const result = await redis.send('EVAL', [WORKER_ROUTE_PUT_SCRIPT, '2', presenceKey, routesKey, token, route.job_ref, value, String(ttlS)])
  return { ok: Number(result) === 1, value }
}

export async function deleteWorkerReplyRoute(redis: RouteRedis, routesKey: string, route: WorkerReplyRoute): Promise<boolean> {
  return Number(await redis.send('EVAL', [WORKER_ROUTE_DEL_SCRIPT, '1', routesKey, route.job_ref, JSON.stringify(route)])) === 1
}

/** Every valid route in the hash. Malformed entries are skipped (and stay until the key TTL ends). */
export async function readWorkerReplyRoutes(redis: RouteRedis, routesKey: string): Promise<WorkerReplyRoute[]> {
  const raw = await redis.send('EVAL', [WORKER_ROUTE_READ_SCRIPT, '1', routesKey])
  let flat: unknown
  try { flat = typeof raw === 'string' ? JSON.parse(raw) : raw } catch { return [] }
  if (!Array.isArray(flat)) return []
  const routes: WorkerReplyRoute[] = []
  for (let i = 0; i + 1 < flat.length; i += 2) {
    const route = parseWorkerReplyRoute(flat[i + 1])
    if (route && route.job_ref === flat[i]) routes.push(route)
  }
  return routes
}

// ── Background redelivery ─────────────────────────────────────────────────────

export type DeliveryTimers = {
  setTimeout(fn: () => void, ms: number): unknown
  clearTimeout(handle: unknown): void
}

export const defaultDeliveryTimers: DeliveryTimers = {
  setTimeout: (fn, ms) => {
    const handle = setTimeout(fn, ms)
    ;(handle as { unref?: () => void }).unref?.()
    return handle
  },
  clearTimeout: (handle) => clearTimeout(handle as ReturnType<typeof setTimeout>),
}

export type DeliveryRetryEvents = {
  /** A retry is scheduled for `atMs`, or nothing is scheduled any more (`undefined`). */
  onScheduleChange?: (nextAtMs: number | undefined) => void
  onSettled?: (key: string, attempts: number) => void
  onGaveUp?: (key: string, attempts: number) => void
}

type DeliveryItem = { attempt: () => Promise<boolean>; attempts: number; timer?: unknown; dueAt?: number; running: boolean }

/**
 * Runs one delivery per key: the first attempt at once, then retries after a doubling delay that
 * the live policy caps, until it succeeds or the attempt budget is spent. The policy is read at
 * every scheduling decision, so a configuration change applies to the next retry.
 */
export class DeliveryRetryScheduler {
  private readonly items = new Map<string, DeliveryItem>()
  private stopped = false

  constructor(
    private readonly policy: () => WorkerRecoveryPolicy,
    private readonly events: DeliveryRetryEvents = {},
    private readonly timers: DeliveryTimers = defaultDeliveryTimers,
    private readonly now: () => number = Date.now,
  ) {}

  /**
   * Start (or restart) delivery for `key`. With `firstDelayMs` > 0 the first attempt waits that long
   * (the caller just failed a send itself); otherwise it runs now. Resolves after the first attempt
   * when it runs now, else at once with false.
   */
  async schedule(key: string, attempt: () => Promise<boolean>, firstDelayMs = 0): Promise<boolean> {
    if (this.stopped) return false
    this.cancel(key)
    const item: DeliveryItem = { attempt, attempts: 0, running: false }
    this.items.set(key, item)
    if (firstDelayMs > 0) {
      item.dueAt = this.now() + firstDelayMs
      item.timer = this.timers.setTimeout(() => { void this.run(key, item) }, firstDelayMs)
      this.events.onScheduleChange?.(this.nextAt())
      return false
    }
    return await this.run(key, item)
  }

  has(key: string): boolean { return this.items.has(key) }

  pending(): number { return this.items.size }

  /** Earliest scheduled retry, or undefined when none is waiting. */
  nextAt(): number | undefined {
    let next: number | undefined
    for (const item of this.items.values()) if (item.dueAt !== undefined && (next === undefined || item.dueAt < next)) next = item.dueAt
    return next
  }

  cancel(key: string): void {
    const item = this.items.get(key)
    if (!item) return
    if (item.timer !== undefined) this.timers.clearTimeout(item.timer)
    this.items.delete(key)
    this.events.onScheduleChange?.(this.nextAt())
  }

  stop(): void {
    this.stopped = true
    for (const item of this.items.values()) if (item.timer !== undefined) this.timers.clearTimeout(item.timer)
    this.items.clear()
    this.events.onScheduleChange?.(undefined)
  }

  private async run(key: string, item: DeliveryItem): Promise<boolean> {
    if (this.stopped || this.items.get(key) !== item || item.running) return false
    item.running = true
    item.timer = undefined
    item.dueAt = undefined
    item.attempts++
    let ok = false
    try { ok = await item.attempt() } catch { ok = false }
    item.running = false
    if (this.items.get(key) !== item) return ok
    if (ok) {
      this.items.delete(key)
      this.events.onSettled?.(key, item.attempts)
      this.events.onScheduleChange?.(this.nextAt())
      return true
    }
    const policy = this.policy()
    if (item.attempts >= policy.deliveryRetryMaxAttempts || this.stopped) {
      this.items.delete(key)
      this.events.onGaveUp?.(key, item.attempts)
      this.events.onScheduleChange?.(this.nextAt())
      return false
    }
    const delay = workerRecoveryBackoffMs(item.attempts, policy.deliveryRetryBaseMs, policy.deliveryRetryMaxMs)
    item.dueAt = this.now() + delay
    item.timer = this.timers.setTimeout(() => { void this.run(key, item) }, delay)
    this.events.onScheduleChange?.(this.nextAt())
    return false
  }
}
