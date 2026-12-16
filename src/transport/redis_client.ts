// redis_client.ts — one resilient Redis client for every long-lived Alloyium process.
//
// WHY: a plain Bun `RedisClient` (bun 1.3.14) has a TERMINAL state. After `maxRetries` failed
// reconnects ("Max reconnection attempts reached"), or after a connect timeout, it sets a sticky
// `failed` flag and every later command rejects with ERR_REDIS_CONNECTION_CLOSED "Connection has
// failed" until somebody calls connect() again. Nothing in this repo did, so one Redis outage on
// 2026-10-29 left the nodeb core broken for about 6 hours after Redis itself had recovered.
//
// WHAT: `createResilientRedis()` returns an object with the RedisClient surface. It owns ONE Bun client
// at a time and replaces it when the connection is lost:
//   - Bun's own reconnect is OFF (autoReconnect:false, offline queue off). This module owns reconnect:
//     unlimited attempts, capped exponential backoff with jitter.
//   - A lost connection (terminal close, connection-class command error, or a liveness PING with no
//     reply inside the probe timeout) closes the old client and builds a new one after the backoff.
//   - Callers never hold a stale handle: every property read goes through a Proxy to the CURRENT client,
//     so a captured `redis` or even a captured `redis.send` follows the replacement.
//   - Like the plain client, the first command opens the connection and waits for it (bounded by
//     startupWaitMs). After that, a command issued while disconnected fails at once with ERR_REDIS_CONNECTION_CLOSED
//     (the same code Bun uses), so caller error contracts do not change and nothing hangs.
//   - Redis SUBSCRIBE registrations are recorded and replayed on every new connection.
//   - `redisHealth(client)` reports state, degraded flag and counters; `onHealthChange` fires on the
//     degraded / recovered transitions so a service can publish them.
//
// CONFIG: tunables are read from the environment at start-up (REDIS_RECONNECT_* and friends below) with
// validated bounds, like every other a2a-core tunable. They are connection-bootstrap settings: the live
// runtime-config plane is itself served from this Redis, so it cannot carry the settings that reach it.
import { RedisClient, type RedisOptions } from 'bun'

/** Reconnect, liveness and logging policy for one resilient client. All values are milliseconds except jitterRatio. */
export type RedisReconnectPolicy = {
  backoffBaseMs: number
  backoffMaxMs: number
  jitterRatio: number
  connectTimeoutMs: number
  startupWaitMs: number
  probeIntervalMs: number
  probeTimeoutMs: number
  degradedAfterMs: number
  logIntervalMs: number
}

type PolicyField = { env: string; def: number; min: number; max: number }

/**
 * Environment name, safe default and accepted bounds for each tunable. An unset, non-numeric or
 * out-of-bounds value falls back to the default (and is reported by readRedisReconnectPolicy).
 * probeIntervalMs accepts 0, which switches the liveness PING off.
 */
export const REDIS_RECONNECT_FIELDS: Readonly<Record<keyof RedisReconnectPolicy, PolicyField>> = Object.freeze({
  backoffBaseMs: { env: 'REDIS_RECONNECT_BASE_MS', def: 200, min: 10, max: 60_000 },
  backoffMaxMs: { env: 'REDIS_RECONNECT_MAX_MS', def: 10_000, min: 100, max: 600_000 },
  jitterRatio: { env: 'REDIS_RECONNECT_JITTER_RATIO', def: 0.2, min: 0, max: 1 },
  connectTimeoutMs: { env: 'REDIS_CONNECT_TIMEOUT_MS', def: 10_000, min: 100, max: 120_000 },
  startupWaitMs: { env: 'REDIS_STARTUP_WAIT_MS', def: 30_000, min: 0, max: 600_000 },
  probeIntervalMs: { env: 'REDIS_PROBE_INTERVAL_MS', def: 15_000, min: 0, max: 600_000 },
  probeTimeoutMs: { env: 'REDIS_PROBE_TIMEOUT_MS', def: 5_000, min: 100, max: 120_000 },
  degradedAfterMs: { env: 'REDIS_DEGRADED_AFTER_MS', def: 30_000, min: 1_000, max: 3_600_000 },
  logIntervalMs: { env: 'REDIS_LOG_INTERVAL_MS', def: 60_000, min: 1_000, max: 3_600_000 },
})

/** Error code for every "not connected" rejection. Invariant: the code Bun itself uses for a closed connection. */
export const REDIS_UNAVAILABLE_CODE = 'ERR_REDIS_CONNECTION_CLOSED'

/** Bun error codes that mean the connection (not the command) failed. Invariant: Bun protocol error names. */
const CONNECTION_LOSS_CODES: ReadonlySet<string> = new Set([
  'ERR_REDIS_CONNECTION_CLOSED',
  'ERR_REDIS_CONNECTION_TIMEOUT',
  'ERR_REDIS_IDLE_TIMEOUT',
  'ERR_SOCKET_CLOSED_BEFORE_CONNECTION',
])

/** The rejection a caller sees while the client is not connected. */
export class RedisUnavailableError extends Error {
  readonly code = REDIS_UNAVAILABLE_CODE
  constructor(message: string, readonly cause?: unknown) {
    super(message)
    this.name = 'RedisUnavailableError'
  }
}

/** Minimal surface of a Bun RedisClient that this module drives. Tests inject a fake. */
export type RedisClientLike = {
  readonly connected: boolean
  onclose: ((error: Error) => void) | null
  onconnect: (() => void) | null
  connect(): Promise<unknown>
  close(): void
  send(command: string, args: string[]): Promise<unknown>
}

export type RedisClientFactory = (url: string, options: RedisOptions) => RedisClientLike

export type RedisTimers = {
  setTimeout(fn: () => void, ms: number): unknown
  clearTimeout(handle: unknown): void
  setInterval(fn: () => void, ms: number): unknown
  clearInterval(handle: unknown): void
}

export type RedisLogLevel = 'debug' | 'info' | 'warn' | 'error'
export type RedisLogSink = (level: RedisLogLevel, event: string, fields: Record<string, unknown>) => void

/** idle = not used yet (the first command opens the connection, as with a plain Bun client). */
export type RedisConnectionState = 'idle' | 'connecting' | 'connected' | 'backoff' | 'closed'

export type RedisHealth = {
  label: string
  state: RedisConnectionState
  degraded: boolean
  unavailable_since: string | null
  unavailable_ms: number
  consecutive_failures: number
  connects: number
  disconnects: number
  last_error: string | null
}

export type ResilientRedisOptions = {
  /** Short component name for logs and health, e.g. 'a2a-core'. */
  label: string
  /** Policy; defaults to readRedisReconnectPolicy(process.env). */
  policy?: RedisReconnectPolicy
  /** Liveness PING on this connection. Set false for a connection that issues blocking reads (XREADGROUP BLOCK). */
  probe?: boolean
  /** Extra Bun options (for example tls). Reconnect and queue options are owned by this module. */
  redisOptions?: Omit<RedisOptions, 'autoReconnect' | 'maxRetries' | 'enableOfflineQueue' | 'connectionTimeout'>
  /** Called on the degraded and recovered transitions. */
  onHealthChange?: (health: RedisHealth) => void
  factory?: RedisClientFactory
  timers?: RedisTimers
  now?: () => number
  random?: () => number
  log?: RedisLogSink
}

/**
 * Read one bounded number from the environment.
 *
 * @returns The value and whether the default replaced an unusable input.
 */
export function boundedEnvNumber(raw: string | undefined, field: PolicyField): { value: number; rejected: boolean } {
  if (raw === undefined || raw.trim() === '') return { value: field.def, rejected: false }
  const n = Number(raw)
  if (!Number.isFinite(n) || n < field.min || n > field.max) return { value: field.def, rejected: true }
  return { value: n, rejected: false }
}

/**
 * Build the policy from the environment. Unusable values fall back to the default and are reported.
 *
 * @param env Environment to read, usually process.env.
 * @param onRejected Called once per rejected variable with its name.
 */
export function readRedisReconnectPolicy(
  env: Record<string, string | undefined> = process.env,
  onRejected: (name: string) => void = () => {},
): RedisReconnectPolicy {
  const out = {} as RedisReconnectPolicy
  for (const [key, field] of Object.entries(REDIS_RECONNECT_FIELDS) as [keyof RedisReconnectPolicy, PolicyField][]) {
    const { value, rejected } = boundedEnvNumber(env[field.env], field)
    if (rejected) onRejected(field.env)
    out[key] = value
  }
  if (out.backoffMaxMs < out.backoffBaseMs) {
    onRejected(REDIS_RECONNECT_FIELDS.backoffMaxMs.env)
    out.backoffMaxMs = out.backoffBaseMs
  }
  return out
}

/**
 * Delay before reconnect attempt number `failures` (1 = first retry). Exponential from the base,
 * capped at the maximum, then reduced by up to jitterRatio so many clients do not retry in step.
 * The result never exceeds backoffMaxMs.
 */
export function computeBackoffMs(failures: number, policy: RedisReconnectPolicy, random: () => number = Math.random): number {
  const exponent = Math.max(0, Math.min(failures - 1, 30))
  const capped = Math.min(policy.backoffMaxMs, policy.backoffBaseMs * 2 ** exponent)
  return Math.max(0, Math.round(capped - capped * policy.jitterRatio * random()))
}

/** True when an error means the connection is gone (as opposed to a Redis reply error such as WRONGTYPE). */
export function isConnectionLossError(err: unknown): boolean {
  const code = (err as { code?: unknown } | null)?.code
  return typeof code === 'string' && CONNECTION_LOSS_CODES.has(code)
}

/**
 * Wrap a log sink so that a repeated event logs at most once per interval. Transition events that
 * cannot repeat faster than the degraded threshold bypass the limit through `always`.
 */
export function createRateLimitedLog(sink: RedisLogSink, intervalMs: number, now: () => number) {
  const lastAt = new Map<string, number>()
  const suppressed = new Map<string, number>()
  return (level: RedisLogLevel, event: string, fields: Record<string, unknown>, always = false): void => {
    const t = now()
    const prev = lastAt.get(event)
    if (!always && prev !== undefined && t - prev < intervalMs) {
      suppressed.set(event, (suppressed.get(event) ?? 0) + 1)
      return
    }
    const skipped = suppressed.get(event) ?? 0
    lastAt.set(event, t)
    suppressed.delete(event)
    sink(level, event, skipped > 0 ? { ...fields, suppressed: skipped } : fields)
  }
}

const LOG_LEVELS: Record<RedisLogLevel, number> = { debug: 10, info: 20, warn: 30, error: 40 }

/** Default stderr sink in the repo's `<ts> <level> [component] event k=v` format, gated on LOG_LEVEL before formatting. */
export function stderrRedisLog(component = 'redis-client'): RedisLogSink {
  const threshold = LOG_LEVELS[(process.env.LOG_LEVEL as RedisLogLevel) ?? 'info'] ?? LOG_LEVELS.info
  return (level, event, fields) => {
    if (LOG_LEVELS[level] < threshold) return
    const kv = Object.entries(fields).filter(([, v]) => v !== undefined)
      .map(([k, v]) => `${k}=${typeof v === 'string' ? v : JSON.stringify(v)}`).join(' ')
    console.error(`${new Date().toISOString()} ${level} [${component}] ${event}${kv ? ' ' + kv : ''}`)
  }
}

const errMessage = (err: unknown): string => (err instanceof Error ? err.message : String(err))
const errCode = (err: unknown): string | undefined => {
  const code = (err as { code?: unknown } | null)?.code
  return typeof code === 'string' ? code : undefined
}

const defaultTimers: RedisTimers = {
  setTimeout: (fn, ms) => { const t = setTimeout(fn, ms); (t as { unref?: () => void }).unref?.(); return t },
  clearTimeout: (h) => clearTimeout(h as ReturnType<typeof setTimeout>),
  setInterval: (fn, ms) => { const t = setInterval(fn, ms); (t as { unref?: () => void }).unref?.(); return t },
  clearInterval: (h) => clearInterval(h as ReturnType<typeof setInterval>),
}

const bunFactory: RedisClientFactory = (url, options) => new RedisClient(url, options) as unknown as RedisClientLike

type Subscription = { channel: string; listener: unknown }
type Waiter = { resolve: () => void; reject: (err: Error) => void; timer: unknown }

/** Owns one Bun client at a time and replaces it after a connection loss. Use createResilientRedis(). */
export class ResilientRedis {
  private client: RedisClientLike | null = null
  private state: RedisConnectionState = 'idle'
  private everConnected = false
  private failures = 0
  private connects = 0
  private disconnects = 0
  private unavailableSince: number | null = null
  private degraded = false
  private lastError: unknown = null
  private retryTimer: unknown = null
  private degradeTimer: unknown = null
  private probeTimer: unknown = null
  private probeInFlight = false
  private readonly waiters = new Set<Waiter>()
  private readonly subscriptions: Subscription[] = []
  private readonly policy: RedisReconnectPolicy
  private readonly factory: RedisClientFactory
  private readonly timers: RedisTimers
  private readonly now: () => number
  private readonly random: () => number
  private readonly log: ReturnType<typeof createRateLimitedLog>
  private readonly probeEnabled: boolean

  constructor(private readonly url: string, private readonly opts: ResilientRedisOptions) {
    this.now = opts.now ?? Date.now
    this.random = opts.random ?? Math.random
    this.timers = opts.timers ?? defaultTimers
    this.factory = opts.factory ?? bunFactory
    const sink = opts.log ?? stderrRedisLog()
    this.policy = opts.policy ?? readRedisReconnectPolicy(process.env, (name) => sink('warn', 'redis_config_rejected', { label: opts.label, env: name }))
    this.log = createRateLimitedLog(sink, this.policy.logIntervalMs, this.now)
    this.probeEnabled = opts.probe !== false && this.policy.probeIntervalMs > 0
  }

  /** Current connection state and counters. */
  health(): RedisHealth {
    const since = this.unavailableSince
    return {
      label: this.opts.label,
      state: this.state,
      degraded: this.degraded,
      unavailable_since: since === null ? null : new Date(since).toISOString(),
      unavailable_ms: since === null ? 0 : Math.max(0, this.now() - since),
      consecutive_failures: this.failures,
      connects: this.connects,
      disconnects: this.disconnects,
      last_error: this.lastError === null ? null : errMessage(this.lastError),
    }
  }

  /** True only while a live connection is open. */
  isConnected(): boolean {
    return this.state === 'connected' && !!this.client?.connected
  }

  /** The current Bun client, or null while reconnecting. For property reads only; never cache it. */
  current(): RedisClientLike | null {
    return this.client
  }

  /**
   * Run one RedisClient method on the current connection.
   * Waits for the first connection; after that, rejects at once with RedisUnavailableError while disconnected.
   */
  async invoke(method: string, args: unknown[]): Promise<unknown> {
    if (this.state === 'closed') throw new RedisUnavailableError(`redis_closed: ${this.opts.label}`)
    if (this.state !== 'connected') {
      if (this.everConnected) throw this.unavailableError()
      await this.waitForConnected(this.policy.startupWaitMs)
    }
    const client = this.client
    if (this.state !== 'connected' || !client) throw this.unavailableError()
    const fn = (client as unknown as Record<string, unknown>)[method]
    if (typeof fn !== 'function') throw new TypeError(`redis_client_method_missing: ${method}`)
    try {
      const value = await (fn as (...a: unknown[]) => unknown).apply(client, args)
      this.observeSuccess(client)
      return value
    } catch (err) {
      this.observeFailure(client, err)
      throw err
    }
  }

  /** Run a SUBSCRIBE; once it succeeds, it is replayed on every new connection until unsubscribed. */
  async subscribe(channel: string, listener: unknown): Promise<unknown> {
    const result = await this.invoke('subscribe', [channel, listener])
    this.subscriptions.push({ channel, listener })
    return result
  }

  /** Forget a SUBSCRIBE (all listeners of the channel when listener is omitted), then run it now. */
  async unsubscribe(channel?: string, listener?: unknown): Promise<unknown> {
    for (let i = this.subscriptions.length - 1; i >= 0; i--) {
      const s = this.subscriptions[i]!
      if (channel === undefined || (s.channel === channel && (listener === undefined || s.listener === listener))) this.subscriptions.splice(i, 1)
    }
    const args = channel === undefined ? [] : listener === undefined ? [channel] : [channel, listener]
    return this.invoke('unsubscribe', args)
  }

  /** RedisClient.connect(): resolve once connected, waiting at most startupWaitMs. */
  connect(): Promise<void> {
    return this.waitForConnected(this.policy.startupWaitMs)
  }

  /** Resolve when connected; reject with RedisUnavailableError after timeoutMs or on close(). Opens an idle client. */
  waitForConnected(timeoutMs: number): Promise<void> {
    if (this.state === 'connected') return Promise.resolve()
    if (this.state === 'closed') return Promise.reject(new RedisUnavailableError(`redis_closed: ${this.opts.label}`))
    if (this.state === 'idle') this.open()
    return new Promise<void>((resolve, reject) => {
      const waiter: Waiter = { resolve, reject, timer: null }
      waiter.timer = this.timers.setTimeout(() => {
        this.waiters.delete(waiter)
        reject(this.unavailableError())
      }, timeoutMs)
      this.waiters.add(waiter)
    })
  }

  /** Stop reconnecting and close the current connection. Later commands reject. Idempotent. */
  close(): void {
    if (this.state === 'closed') return
    this.state = 'closed'
    this.clearTimer('retryTimer')
    this.clearTimer('degradeTimer')
    if (this.probeTimer !== null) { this.timers.clearInterval(this.probeTimer); this.probeTimer = null }
    this.dropClient()
    for (const w of this.waiters) { this.timers.clearTimeout(w.timer); w.reject(new RedisUnavailableError(`redis_closed: ${this.opts.label}`)) }
    this.waiters.clear()
  }

  private unavailableError(): RedisUnavailableError {
    const last = this.lastError === null ? 'not connected' : errMessage(this.lastError)
    return new RedisUnavailableError(`redis_unavailable: ${this.opts.label} is reconnecting (${last})`, this.lastError ?? undefined)
  }

  private bunOptions(): RedisOptions {
    return {
      ...(this.opts.redisOptions ?? {}),
      connectionTimeout: this.policy.connectTimeoutMs,
      autoReconnect: false,
      maxRetries: 0,
      enableOfflineQueue: false,
    }
  }

  private open(): void {
    if (this.state === 'closed') return
    this.retryTimer = null
    let client: RedisClientLike
    try {
      client = this.factory(this.url, this.bunOptions())
    } catch (err) {
      this.onConnectFailed(null, err)
      return
    }
    this.client = client
    this.state = 'connecting'
    client.onclose = (err) => this.onLost(client, err, 'closed')
    void this.connectWithDeadline(client).then(
      () => this.onConnected(client),
      (err) => this.onConnectFailed(client, err),
    )
  }

  private connectWithDeadline(client: RedisClientLike): Promise<unknown> {
    return new Promise((resolve, reject) => {
      const timer = this.timers.setTimeout(() => reject(new RedisUnavailableError(`redis_connect_timeout: ${this.opts.label} after ${this.policy.connectTimeoutMs}ms`)), this.policy.connectTimeoutMs)
      let attempt: Promise<unknown>
      try { attempt = Promise.resolve(client.connect()) } catch (err) { attempt = Promise.reject(err) }
      attempt.then(
        (v) => { this.timers.clearTimeout(timer); resolve(v) },
        (err) => { this.timers.clearTimeout(timer); reject(err) },
      )
    })
  }

  private onConnected(client: RedisClientLike): void {
    if (client !== this.client || this.state !== 'connecting') return
    const recovering = this.everConnected
    const attempts = this.failures
    this.state = 'connected'
    this.everConnected = true
    this.failures = 0
    this.connects++
    this.log('info', recovering ? 'redis_reconnected' : 'redis_connected', { label: this.opts.label, failed_attempts: attempts })
    this.markHealthy()
    this.replaySubscriptions(client)
    this.armProbe()
    for (const w of this.waiters) { this.timers.clearTimeout(w.timer); w.resolve() }
    this.waiters.clear()
  }

  private onConnectFailed(client: RedisClientLike | null, err: unknown): void {
    if (client !== this.client || this.state === 'closed') return
    this.dropClient()
    this.markUnavailable(err)
    const delay = this.scheduleReconnect()
    this.log('warn', 'redis_connect_failed', { label: this.opts.label, attempt: this.failures, err: errMessage(err), code: errCode(err), next_in_ms: delay })
  }

  /** The connection is gone: drop the client and reconnect after the backoff. */
  private onLost(client: RedisClientLike, err: unknown, cause: string): void {
    if (client !== this.client || this.state === 'closed') return
    const wasConnected = this.state === 'connected'
    if (!wasConnected) { this.onConnectFailed(client, err); return }
    this.disconnects++
    this.dropClient()
    this.markUnavailable(err)
    const delay = this.scheduleReconnect()
    this.log('warn', 'redis_disconnected', { label: this.opts.label, cause, err: errMessage(err), code: errCode(err), next_in_ms: delay })
  }

  private observeSuccess(client: RedisClientLike): void {
    if (client === this.client) this.markHealthy()
  }

  private observeFailure(client: RedisClientLike, err: unknown): void {
    if (client !== this.client) return
    if (isConnectionLossError(err) || !client.connected) this.onLost(client, err, 'command_failed')
  }

  // Forget the current client first, then close it. Bun fires onclose synchronously inside close(); the
  // identity guard in onLost() ignores it because this.client no longer points at that client.
  // Never set onclose to null here: on bun 1.3.14, nulling onclose and then calling close() on a connected
  // client panics the process ("A JavaScript exception was thrown, but it was cleared"; reproduced on nodea).
  private dropClient(): void {
    const client = this.client
    this.client = null
    if (this.state !== 'closed') this.state = 'backoff'
    if (!client) return
    try { client.close() } catch { /* already closed */ }
  }

  private scheduleReconnect(): number {
    this.failures++
    const delay = computeBackoffMs(this.failures, this.policy, this.random)
    this.clearTimer('retryTimer')
    this.retryTimer = this.timers.setTimeout(() => this.open(), delay)
    return delay
  }

  private markUnavailable(err: unknown): void {
    this.lastError = err
    if (this.unavailableSince !== null) return
    this.unavailableSince = this.now()
    this.clearTimer('degradeTimer')
    this.degradeTimer = this.timers.setTimeout(() => this.enterDegraded(), this.policy.degradedAfterMs)
  }

  private markHealthy(): void {
    if (this.unavailableSince === null) return
    const downMs = this.now() - this.unavailableSince
    this.unavailableSince = null
    this.clearTimer('degradeTimer')
    if (!this.degraded) return
    this.degraded = false
    this.log('info', 'redis_recovered', { label: this.opts.label, down_ms: downMs }, true)
    this.notifyHealth()
  }

  private enterDegraded(): void {
    this.degradeTimer = null
    if (this.degraded || this.unavailableSince === null || this.state === 'closed') return
    this.degraded = true
    this.log('warn', 'redis_degraded', { label: this.opts.label, unavailable_ms: this.now() - this.unavailableSince, err: this.lastError === null ? undefined : errMessage(this.lastError) }, true)
    this.notifyHealth()
  }

  private notifyHealth(): void {
    try { this.opts.onHealthChange?.(this.health()) } catch (err) { this.log('warn', 'redis_health_listener_failed', { label: this.opts.label, err: errMessage(err) }) }
  }

  private replaySubscriptions(client: RedisClientLike): void {
    for (const s of this.subscriptions) {
      const sub = (client as unknown as { subscribe?: (c: string, l: unknown) => Promise<unknown> }).subscribe
      if (typeof sub !== 'function') return
      Promise.resolve(sub.call(client, s.channel, s.listener)).catch((err) => this.observeFailure(client, err))
    }
  }

  private armProbe(): void {
    if (!this.probeEnabled || this.probeTimer !== null) return
    this.probeTimer = this.timers.setInterval(() => { void this.probe() }, this.policy.probeIntervalMs)
  }

  /** One liveness PING. No reply inside probeTimeoutMs means a dead socket: replace the connection. */
  async probe(): Promise<void> {
    const client = this.client
    if (this.state !== 'connected' || !client || this.probeInFlight || this.subscriptions.length > 0) return
    this.probeInFlight = true
    let timer: unknown = null
    const deadline = new Promise<'timeout'>((resolve) => { timer = this.timers.setTimeout(() => resolve('timeout'), this.policy.probeTimeoutMs) })
    try {
      const outcome = await Promise.race([client.send('PING', []).then(() => 'ok' as const), deadline])
      if (outcome === 'ok') this.observeSuccess(client)
      else this.onLost(client, new RedisUnavailableError(`redis_probe_timeout: no PING reply in ${this.policy.probeTimeoutMs}ms`), 'probe_timeout')
    } catch (err) {
      this.observeFailure(client, err)
    } finally {
      this.timers.clearTimeout(timer)
      this.probeInFlight = false
    }
  }

  private clearTimer(name: 'retryTimer' | 'degradeTimer'): void {
    if (this[name] === null) return
    this.timers.clearTimeout(this[name])
    this[name] = null
  }
}

const managers = new WeakMap<object, ResilientRedis>()

/** Names of the Bun RedisClient methods (value members of its prototype); accessors are excluded. */
const REDIS_METHOD_NAMES: ReadonlySet<string> = new Set(
  Object.getOwnPropertyNames(RedisClient.prototype).filter((name) =>
    name !== 'constructor' && typeof Object.getOwnPropertyDescriptor(RedisClient.prototype, name)?.value === 'function'),
)

/** Members with their own semantics on the resilient client; every other method is forwarded. */
function specialMember(manager: ResilientRedis, prop: string): unknown {
  switch (prop) {
    case 'close': return () => manager.close()
    case 'connect': return () => manager.connect()
    case 'subscribe': return (channel: string, listener: unknown) => manager.subscribe(channel, listener)
    case 'unsubscribe': return (channel?: string, listener?: unknown) => manager.unsubscribe(channel, listener)
    default: return undefined
  }
}

/**
 * Create a resilient client with the RedisClient surface. The returned object is stable for the life
 * of the process; it always routes to the current underlying connection.
 *
 * @param url Redis URL.
 * @param opts Label (required), policy and test seams.
 */
export function createResilientRedis(url: string, opts: ResilientRedisOptions): RedisClient {
  const manager = new ResilientRedis(url, opts)
  const methodCache = new Map<string, (...args: unknown[]) => unknown>()
  const target = Object.create(null) as object
  const proxy = new Proxy(target, {
    get(_t, prop) {
      // Never thenable (an async function may return this object), never a symbol-keyed member.
      if (typeof prop !== 'string' || prop === 'then') return undefined
      if (prop === 'connected') return manager.isConnected()
      const special = specialMember(manager, prop)
      if (special !== undefined) return special
      if (!REDIS_METHOD_NAMES.has(prop)) return (manager.current() as unknown as Record<string, unknown> | null)?.[prop]
      let method = methodCache.get(prop)
      if (!method) {
        method = (...args: unknown[]) => manager.invoke(prop, args)
        methodCache.set(prop, method)
      }
      return method
    },
    set() { return false },
    has(_t, prop) { return typeof prop === 'string' && (REDIS_METHOD_NAMES.has(prop) || prop === 'connected') },
  }) as unknown as RedisClient
  managers.set(proxy as unknown as object, manager)
  return proxy
}

/** Health of a client made by createResilientRedis, or undefined for any other client. */
export function redisHealth(client: unknown): RedisHealth | undefined {
  if (!client || typeof client !== 'object') return undefined
  return managers.get(client)?.health()
}

/**
 * One-shot liveness check on a NEW connection to `url`. Opens a plain client with
 * reconnect off, sends PING, and closes it. Returns false on any error or after `timeoutMs`.
 *
 * A long-lived peer uses it to tell a wedged client of its own (fresh connection works: restart the
 * process) from a bus outage (fresh connection fails too: a restart cannot help).
 */
export async function probeFreshRedis(url: string, timeoutMs: number, factory: RedisClientFactory = bunFactory): Promise<boolean> {
  let client: RedisClientLike | null = null
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    const fresh = factory(url, { autoReconnect: false, maxRetries: 0, enableOfflineQueue: false, connectionTimeout: timeoutMs })
    client = fresh
    // The offline queue is off, so connect explicitly before the PING.
    const reply = await Promise.race([
      fresh.connect().then(() => fresh.send('PING', [])),
      new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error('fresh_probe_timeout')), timeoutMs) }),
    ])
    return reply === 'PONG'
  } catch {
    return false
  } finally {
    if (timer) clearTimeout(timer)
    try { client?.close() } catch {}
  }
}
