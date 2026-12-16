import { trackRedisClients } from './helpers/redis_clients.ts'
// Unit tests for redis_client.ts: backoff, recreate after a terminal close, fail-fast
// while disconnected, re-subscribe, liveness probe and the degraded flag. No Redis server: a fake
// client and a manual clock drive every transition deterministically.
import { describe, expect, test } from 'bun:test'
import {
  REDIS_RECONNECT_FIELDS,
  REDIS_UNAVAILABLE_CODE,
  RedisUnavailableError,
  boundedEnvNumber,
  computeBackoffMs,
  createRateLimitedLog,
  createResilientRedis,
  isConnectionLossError,
  probeFreshRedis,
  readRedisReconnectPolicy,
  redisHealth,
  type RedisClientLike,
  type RedisHealth,
  type RedisReconnectPolicy,
  type RedisTimers,
} from '../src/transport/redis_client.ts'

const redisClientsForFile = trackRedisClients()

const POLICY: RedisReconnectPolicy = {
  backoffBaseMs: 100,
  backoffMaxMs: 1_600,
  jitterRatio: 0,
  connectTimeoutMs: 1_000,
  startupWaitMs: 5_000,
  probeIntervalMs: 2_000,
  probeTimeoutMs: 500,
  degradedAfterMs: 10_000,
  logIntervalMs: 60_000,
}

const tick = () => new Promise<void>((resolve) => setImmediate(resolve))
async function settle(): Promise<void> { for (let i = 0; i < 5; i++) await tick() }

/** Manual clock: timers fire only inside advance(). */
class ManualClock {
  t = 0
  private seq = 0
  private tasks = new Map<number, { at: number; fn: () => void; every?: number }>()
  readonly now = () => this.t
  readonly timers: RedisTimers = {
    setTimeout: (fn, ms) => { const id = ++this.seq; this.tasks.set(id, { at: this.t + ms, fn }); return id },
    clearTimeout: (h) => { this.tasks.delete(h as number) },
    setInterval: (fn, ms) => { const id = ++this.seq; this.tasks.set(id, { at: this.t + ms, fn, every: ms }); return id },
    clearInterval: (h) => { this.tasks.delete(h as number) },
  }
  async advance(ms: number): Promise<void> {
    const end = this.t + ms
    await settle()
    for (;;) {
      const due = [...this.tasks.entries()].filter(([, x]) => x.at <= end).sort((a, b) => a[1].at - b[1].at || a[0] - b[0])[0]
      if (!due) break
      const [id, task] = due
      this.t = task.at
      if (task.every) task.at += task.every
      else this.tasks.delete(id)
      task.fn()
      await settle()
    }
    this.t = end
    await settle()
  }
}

const connErr = (message: string, code = 'ERR_REDIS_CONNECTION_CLOSED') => Object.assign(new Error(message), { code })

/** The Redis server the fake clients talk to. */
class FakeWorld {
  up = true
  paused = false
  store = new Map<string, string>()
  clients: FakeClient[] = []
  readonly factory = (_url: string, options: Record<string, unknown>) => {
    const c = new FakeClient(this, options)
    this.clients.push(c)
    return c as unknown as RedisClientLike
  }
  get last(): FakeClient { return this.clients[this.clients.length - 1]! }
}

class FakeClient {
  connected = false
  onconnect: (() => void) | null = null
  closed = false
  /** Every value assigned to onclose, to pin the bun 1.3.14 rule: never assign null. */
  oncloseAssignments: unknown[] = []
  private closeHandler: ((e: Error) => void) | null = null
  get onclose(): ((e: Error) => void) | null { return this.closeHandler }
  set onclose(fn: ((e: Error) => void) | null) { this.oncloseAssignments.push(fn); this.closeHandler = fn }
  sticky = false
  subs: string[] = []
  private hung: Array<(e: Error) => void> = []
  constructor(private world: FakeWorld, readonly options: Record<string, unknown>) {}
  connect(): Promise<void> {
    if (this.world.paused) return new Promise(() => {})
    if (!this.world.up) return Promise.reject(connErr('Connection closed'))
    this.connected = true
    return Promise.resolve()
  }
  /** Like Bun: a manual close fires onclose synchronously when the handler is set. */
  close(): void {
    if (this.closed) return
    this.closed = true
    this.connected = false
    for (const reject of this.hung.splice(0)) reject(connErr('Connection closed'))
    this.closeHandler?.(connErr('Connection closed'))
  }
  send(command: string, args: string[]): Promise<unknown> {
    if (this.sticky || !this.connected) return Promise.reject(connErr('Connection has failed'))
    if (this.world.paused) return new Promise((_, reject) => { this.hung.push(reject) })
    if (command === 'PING') return Promise.resolve('PONG')
    if (command === 'WRONGTYPE') return Promise.reject(connErr('WRONGTYPE Operation against a key', 'ERR_REDIS_INVALID_RESPONSE'))
    if (command === 'SET') { this.world.store.set(args[0]!, args[1]!); return Promise.resolve('OK') }
    if (command === 'GET') return Promise.resolve(this.world.store.get(args[0]!) ?? null)
    return Promise.resolve(null)
  }
  get(key: string) { return this.send('GET', [key]) }
  set(key: string, value: string) { return this.send('SET', [key, value]) }
  subscribe(channel: string, _listener: unknown) { this.subs.push(channel); return this.send('PING', []) }
  unsubscribe(channel: string) { this.subs = this.subs.filter((c) => c !== channel); return Promise.resolve(null) }
  /** The server went away: Bun fires onclose once (terminal, because autoReconnect is off). */
  drop(): void {
    this.connected = false
    this.onclose?.(connErr('Connection closed'))
  }
}

function makeClient(
  over: Partial<RedisReconnectPolicy> = {},
  extra: { probe?: boolean; onHealthChange?: (h: RedisHealth) => void } = {},
  serverUp = true,
) {
  const world = new FakeWorld()
  world.up = serverUp
  const clock = new ManualClock()
  const logs: Array<{ level: string; event: string; fields: Record<string, unknown> }> = []
  const redis = createResilientRedis('redis://fake:6379', {
    label: 'unit',
    policy: { ...POLICY, ...over },
    factory: world.factory as never,
    timers: clock.timers,
    now: clock.now,
    random: () => 0,
    log: (level, event, fields) => { logs.push({ level, event, fields }) },
    ...extra,
  })
  return { world, clock, redis, logs }
}

async function caught(p: Promise<unknown>): Promise<any> {
  try { await p } catch (e) { return e }
  throw new Error('expected a rejection')
}

describe('policy from the environment', () => {
  test('unset variables give the named defaults', () => {
    const p = readRedisReconnectPolicy({})
    for (const [key, field] of Object.entries(REDIS_RECONNECT_FIELDS)) expect(p[key as keyof RedisReconnectPolicy]).toBe(field.def)
  })

  test('valid values are used and unusable values fall back and are reported', () => {
    const rejected: string[] = []
    const p = readRedisReconnectPolicy({ REDIS_RECONNECT_BASE_MS: '50', REDIS_RECONNECT_MAX_MS: 'abc', REDIS_DEGRADED_AFTER_MS: '1', REDIS_PROBE_INTERVAL_MS: '0' }, (n) => rejected.push(n))
    expect(p.backoffBaseMs).toBe(50)
    expect(p.backoffMaxMs).toBe(REDIS_RECONNECT_FIELDS.backoffMaxMs.def)
    expect(p.degradedAfterMs).toBe(REDIS_RECONNECT_FIELDS.degradedAfterMs.def)
    expect(p.probeIntervalMs).toBe(0)
    expect(rejected.sort()).toEqual(['REDIS_DEGRADED_AFTER_MS', 'REDIS_RECONNECT_MAX_MS'])
  })

  test('a maximum below the base is raised to the base', () => {
    const rejected: string[] = []
    const p = readRedisReconnectPolicy({ REDIS_RECONNECT_BASE_MS: '5000', REDIS_RECONNECT_MAX_MS: '1000' }, (n) => rejected.push(n))
    expect(p.backoffMaxMs).toBe(5000)
    expect(rejected).toEqual(['REDIS_RECONNECT_MAX_MS'])
  })

  test('bounds are inclusive', () => {
    const f = { env: 'X', def: 7, min: 1, max: 3 }
    expect(boundedEnvNumber('1', f)).toEqual({ value: 1, rejected: false })
    expect(boundedEnvNumber('3', f)).toEqual({ value: 3, rejected: false })
    expect(boundedEnvNumber('4', f)).toEqual({ value: 7, rejected: true })
    expect(boundedEnvNumber(' ', f)).toEqual({ value: 7, rejected: false })
  })
})

describe('backoff', () => {
  test('doubles from the base and stops at the cap', () => {
    expect([1, 2, 3, 4, 5, 6, 50].map((n) => computeBackoffMs(n, POLICY, () => 0))).toEqual([100, 200, 400, 800, 1600, 1600, 1600])
  })

  test('jitter only shortens the delay and never exceeds the cap', () => {
    const p = { ...POLICY, jitterRatio: 0.25 }
    expect(computeBackoffMs(10, p, () => 1)).toBe(1200)
    expect(computeBackoffMs(10, p, () => 0.5)).toBe(1400)
    for (let i = 0; i < 200; i++) {
      const d = computeBackoffMs(1 + (i % 12), p)
      expect(d).toBeLessThanOrEqual(p.backoffMaxMs)
      expect(d).toBeGreaterThanOrEqual(0)
    }
  })
})

describe('error classification and log rate limit', () => {
  test('connection codes are losses; reply errors and plain errors are not', () => {
    for (const code of ['ERR_REDIS_CONNECTION_CLOSED', 'ERR_REDIS_CONNECTION_TIMEOUT', 'ERR_REDIS_IDLE_TIMEOUT', 'ERR_SOCKET_CLOSED_BEFORE_CONNECTION']) {
      expect(isConnectionLossError(connErr('x', code))).toBe(true)
    }
    expect(isConnectionLossError(connErr('WRONGTYPE', 'ERR_REDIS_INVALID_RESPONSE'))).toBe(false)
    expect(isConnectionLossError(new Error('boom'))).toBe(false)
    expect(isConnectionLossError(null)).toBe(false)
  })

  test('a repeated event logs once per interval with the suppressed count; always bypasses', () => {
    let t = 0
    const out: Array<[string, Record<string, unknown>]> = []
    const log = createRateLimitedLog((_l, e, f) => { out.push([e, f]) }, 1000, () => t)
    log('warn', 'e', { n: 1 }); t = 10; log('warn', 'e', { n: 2 }); t = 20; log('warn', 'e', { n: 3 })
    t = 1000; log('warn', 'e', { n: 4 })
    log('warn', 'e', { n: 5 }, true)
    expect(out).toEqual([['e', { n: 1 }], ['e', { n: 4, suppressed: 2 }], ['e', { n: 5 }]])
  })
})

describe('resilient client', () => {
  test('no connection is opened before the first command, as with a plain Bun client', async () => {
    const { world, redis } = makeClient()
    await settle()
    expect(world.clients.length).toBe(0)
    expect(redisHealth(redis)!.state).toBe('idle')
    expect(await redis.send('PING', [])).toBe('PONG')
    expect(world.clients.length).toBe(1)
  })

  test('owns reconnect: Bun reconnect and offline queue are off and the connect timeout is the policy value', async () => {
    const { world, redis } = makeClient()
    await redis.send('PING', [])
    expect(world.last.options).toMatchObject({ autoReconnect: false, maxRetries: 0, enableOfflineQueue: false, connectionTimeout: POLICY.connectTimeoutMs })
  })

  test('a command before the first connection waits for that connection', async () => {
    const { world, clock, redis } = makeClient({}, {}, false)
    const pending = redis.send('PING', [])
    let settled = false
    void pending.then(() => { settled = true }, () => { settled = true })
    await settle()
    expect(settled).toBe(false)
    world.up = true
    await clock.advance(POLICY.backoffBaseMs)
    expect(await pending).toBe('PONG')
  })

  test('the wait for the first connection is bounded by startupWaitMs', async () => {
    const { clock, redis } = makeClient({}, {}, false)
    const late = caught(redis.send('PING', []))
    let done = false
    void late.then(() => { done = true })
    await clock.advance(POLICY.startupWaitMs - 1)
    expect(done).toBe(false)
    await clock.advance(1)
    const err = await late
    expect(err).toBeInstanceOf(RedisUnavailableError)
    expect(err.code).toBe(REDIS_UNAVAILABLE_CODE)
  })

  test('a terminal close is replaced by a new client; commands fail fast in between', async () => {
    const { world, clock, redis } = makeClient()
    const capturedSend = redis.send
    expect(await redis.set('k', 'v')).toBe('OK')
    const first = world.last
    first.drop()
    expect(first.closed).toBe(true)
    const err = await caught(redis.get('k'))
    expect(err.code).toBe(REDIS_UNAVAILABLE_CODE)
    expect(String(err.message)).toContain('redis_unavailable: unit')
    expect(world.clients.length).toBe(1)
    await clock.advance(POLICY.backoffBaseMs)
    expect(world.clients.length).toBe(2)
    expect(await redis.get('k')).toBe('v')
    expect(await capturedSend('PING', [])).toBe('PONG')
    expect(redis.connected).toBe(true)
  })

  test('a late onclose from a replaced client does not drop the new connection', async () => {
    const { world, clock, redis } = makeClient({ probeIntervalMs: 0 })
    await redis.send('PING', [])
    const old = world.last
    old.drop()
    await clock.advance(POLICY.backoffBaseMs)
    expect(world.clients.length).toBe(2)
    old.onclose?.(connErr('Connection closed'))
    await clock.advance(POLICY.backoffMaxMs * 3)
    expect(world.clients.length).toBe(2)
    expect(world.last.closed).toBe(false)
    expect(redisHealth(redis)!.state).toBe('connected')
  })

  test('a sticky "Connection has failed" without onclose also recreates the client', async () => {
    const { world, clock, redis } = makeClient()
    await redis.send('PING', [])
    world.last.sticky = true
    const err = await caught(redis.send('PING', []))
    expect(err.message).toBe('Connection has failed')
    await clock.advance(POLICY.backoffBaseMs)
    expect(world.clients.length).toBe(2)
    expect(await redis.send('PING', [])).toBe('PONG')
  })

  test('a Redis reply error keeps the connection', async () => {
    const { world, clock, redis } = makeClient()
    const err = await caught(redis.send('WRONGTYPE', []))
    expect(err.code).toBe('ERR_REDIS_INVALID_RESPONSE')
    await clock.advance(POLICY.backoffMaxMs * 2)
    expect(world.clients.length).toBe(1)
    expect(world.last.closed).toBe(false)
  })

  test('reconnect never gives up and follows the capped backoff', async () => {
    const { world, clock, redis, logs } = makeClient({ probeIntervalMs: 0 })
    await redis.send('PING', [])
    world.up = false
    world.last.drop()
    const expected = [100, 200, 400, 800, 1600, 1600, 1600]
    for (const [i, delay] of expected.entries()) {
      await clock.advance(delay - 1)
      expect(world.clients.length).toBe(1 + i)
      await clock.advance(1)
      expect(world.clients.length).toBe(2 + i)
    }
    for (let i = 0; i < 60; i++) await clock.advance(POLICY.backoffMaxMs)
    expect(world.clients.length).toBe(1 + expected.length + 60)
    expect(redisHealth(redis)!.consecutive_failures).toBe(1 + expected.length + 60)
    world.up = true
    await clock.advance(POLICY.backoffMaxMs)
    expect(await redis.send('PING', [])).toBe('PONG')
    expect(redisHealth(redis)!.consecutive_failures).toBe(0)
    const failedLogs = logs.filter((l) => l.event === 'redis_connect_failed')
    expect(failedLogs.length).toBeLessThan(5)
    expect(logs.some((l) => l.event === 'redis_reconnected')).toBe(true)
  })

  test('a liveness PING with no reply replaces the connection', async () => {
    const { world, clock, redis } = makeClient()
    await redis.send('PING', [])
    world.paused = true
    await clock.advance(POLICY.probeIntervalMs + POLICY.probeTimeoutMs - 1)
    expect(world.clients[0]!.closed).toBe(false)
    await clock.advance(1)
    expect(world.clients[0]!.closed).toBe(true)
    world.paused = false
    await clock.advance(POLICY.backoffBaseMs)
    expect(world.clients.length).toBe(2)
    expect(await redis.send('PING', [])).toBe('PONG')
  })

  test('probe:false never pings that connection', async () => {
    const { world, clock, redis } = makeClient({}, { probe: false })
    await redis.send('PING', [])
    world.paused = true
    await clock.advance(POLICY.probeIntervalMs * 5)
    expect(world.clients.length).toBe(1)
    expect(world.last.closed).toBe(false)
  })

  test('subscriptions are replayed on the new connection until unsubscribed', async () => {
    const { world, clock, redis } = makeClient()
    const listener = () => {}
    await redis.subscribe('chan-a', listener)
    await redis.subscribe('chan-b', listener)
    expect(world.last.subs).toEqual(['chan-a', 'chan-b'])
    world.last.drop()
    await clock.advance(POLICY.backoffBaseMs)
    expect(world.clients.length).toBe(2)
    expect(world.last.subs).toEqual(['chan-a', 'chan-b'])
    await redis.unsubscribe('chan-a')
    world.last.drop()
    await clock.advance(POLICY.backoffBaseMs)
    expect(world.last.subs).toEqual(['chan-b'])
  })

  test('degraded after the threshold, cleared on recovery, listener told both times', async () => {
    const seen: boolean[] = []
    const { world, clock, redis } = makeClient({ probeIntervalMs: 0 }, { onHealthChange: (h) => seen.push(h.degraded) })
    await redis.send('PING', [])
    world.up = false
    world.last.drop()
    await clock.advance(POLICY.degradedAfterMs - 1)
    expect(redisHealth(redis)!.degraded).toBe(false)
    expect(redisHealth(redis)!.unavailable_since).toBe(new Date(0).toISOString())
    await clock.advance(1)
    expect(redisHealth(redis)!.degraded).toBe(true)
    expect(redisHealth(redis)!.unavailable_ms).toBe(POLICY.degradedAfterMs)
    expect(seen).toEqual([true])
    world.up = true
    await clock.advance(POLICY.backoffMaxMs)
    const h = redisHealth(redis)!
    expect(h.degraded).toBe(false)
    expect(h.unavailable_since).toBeNull()
    expect(h.state).toBe('connected')
    expect(seen).toEqual([true, false])
  })

  test('a short outage never reports degraded', async () => {
    const seen: boolean[] = []
    const { world, clock, redis } = makeClient({ probeIntervalMs: 0 }, { onHealthChange: (h) => seen.push(h.degraded) })
    await redis.send('PING', [])
    world.last.drop()
    await clock.advance(POLICY.backoffBaseMs)
    await clock.advance(POLICY.degradedAfterMs * 2)
    expect(redisHealth(redis)!.degraded).toBe(false)
    expect(seen).toEqual([])
  })

  test('close() stops reconnecting and rejects later commands', async () => {
    const { world, clock, redis } = makeClient()
    await redis.send('PING', [])
    redis.close()
    expect(world.last.closed).toBe(true)
    await clock.advance(POLICY.backoffMaxMs * 10)
    expect(world.clients.length).toBe(1)
    const err = await caught(redis.send('PING', []))
    expect(err.message).toContain('redis_closed')
    expect(redisHealth(redis)!.state).toBe('closed')
  })

  test('close() during the backoff stops further attempts', async () => {
    const { world, clock, redis } = makeClient({ probeIntervalMs: 0 })
    await redis.send('PING', [])
    world.up = false
    world.last.drop()
    await clock.advance(POLICY.backoffBaseMs)
    expect(world.clients.length).toBe(2)
    redis.close()
    await clock.advance(POLICY.backoffMaxMs * 10)
    expect(world.clients.length).toBe(2)
  })

  test('onclose is never set to null (bun 1.3.14 panics on close() after that)', async () => {
    const { world, clock, redis } = makeClient()
    await redis.send('PING', [])
    world.last.drop()
    await clock.advance(POLICY.backoffBaseMs)
    redis.close()
    expect(world.clients.length).toBe(2)
    for (const c of world.clients) {
      expect(c.closed).toBe(true)
      expect(c.oncloseAssignments.length).toBe(1)
      expect(c.oncloseAssignments.every((fn) => typeof fn === 'function')).toBe(true)
    }
    // The synchronous onclose from our own close() did not schedule another reconnect.
    await clock.advance(POLICY.backoffMaxMs * 3)
    expect(world.clients.length).toBe(2)
  })

  test('the facade is not thenable, refuses assignment, and only resilient clients report health', async () => {
    const { redis } = makeClient()
    expect((redis as any).then).toBeUndefined()
    const same = await Promise.resolve(redis)
    expect(same).toBe(redis)
    expect(() => { (redis as any).onclose = () => {} }).toThrow(TypeError)
    expect(redisHealth({})).toBeUndefined()
    expect(redisHealth(redis)!.label).toBe('unit')
  })
})

// Ticket 13184 / PR 711 review R20: the fresh-connection probe decides between "my client is wedged:
// restart" and "the bus is down: stay up". A probe that always says yes restarts during real outages.
describe('probeFreshRedis', () => {
  const fake = (send: () => Promise<unknown>) => {
    const made: { options?: unknown; closed: boolean; connected: boolean } = { closed: false, connected: false }
    const factory = (_url: string, options: unknown): RedisClientLike => {
      made.options = options
      return { connected: false, onclose: null, onconnect: null, connect: async () => { made.connected = true }, close: () => { made.closed = true }, send: async () => { if (!made.connected) throw new Error('not connected'); return await send() } }
    }
    return { factory, made }
  }

  test('only a PONG on a new connection counts as working, and the client is always closed', async () => {
    const pong = fake(async () => 'PONG')
    expect(await probeFreshRedis('redis://bus', 500, pong.factory)).toBe(true)
    expect(pong.made.closed).toBe(true)
    expect(pong.made.options).toMatchObject({ autoReconnect: false, maxRetries: 0, enableOfflineQueue: false, connectionTimeout: 500 })
    const other = fake(async () => 'LOADING')
    expect(await probeFreshRedis('redis://bus', 500, other.factory)).toBe(false)
    expect(other.made.closed).toBe(true)
  })

  test('an error or no answer within the timeout is a failed probe', async () => {
    const refused = fake(async () => { throw new Error('ECONNREFUSED') })
    expect(await probeFreshRedis('redis://bus', 500, refused.factory)).toBe(false)
    expect(refused.made.closed).toBe(true)
    const hang = fake(() => new Promise(() => {}))
    const started = performance.now()
    expect(await probeFreshRedis('redis://bus', 50, hang.factory)).toBe(false)
    expect(performance.now() - started).toBeLessThan(1_000)
    expect(hang.made.closed).toBe(true)
  })

  test('a factory that throws is a failed probe', async () => {
    expect(await probeFreshRedis('redis://bus', 50, () => { throw new Error('bad url') })).toBe(false)
  })
})

redisClientsForFile.closeAfterAll()
