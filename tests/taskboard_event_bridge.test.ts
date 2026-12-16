import { describe, expect, test } from 'bun:test'
import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import {
  TASKBOARD_EVENT_SCHEMA,
  computeTaskboardWebhookSignature,
  normalizeTaskboardPayload,
  resolveTaskboardEventBridgeSecret,
} from '../src/taskboard/taskboard_event_core.ts'
import {
  LazyNatsTaskboardEventPublisher,
  TASKBOARD_EVENT_BRIDGE_COMPONENT,
  TaskboardEventBridge,
  bridgeBusRetryDeps,
  bridgePlaneResolver,
  bridgePolicyReader,
  startTaskboardEventBridge,
  warmTaskboardEventStream,
  type TaskboardEventPublisher,
  type TaskboardPublishAck,
} from '../src/taskboard/taskboard_event_bridge.ts'
import { DEFAULT_BUS_RETRY_POLICY, type BusRetryDeps } from '../src/transport/bus_startup_retry.ts'
import { RuntimeConfigResolver, emptyRuntimeConfigSnapshot, type RuntimeConfigEntry, type RuntimeConfigSnapshot } from '../src/runtime/runtime_config_plane.ts'

const NOW_MS = Date.parse('2026-06-19T15:00:00.000Z')
const SECRET = 'bridge-secret'

class FakePublisher implements TaskboardEventPublisher {
  ensures = 0
  calls: { subject: string; payload: Uint8Array; msgID: string }[] = []
  effects = new Map<string, { subject: string; envelope: any }>()
  failPublish = false

  async ensureStream(): Promise<void> {
    this.ensures++
  }

  async publish(subject: string, payload: Uint8Array, opts: { msgID: string }): Promise<TaskboardPublishAck> {
    this.calls.push({ subject, payload, msgID: opts.msgID })
    if (this.failPublish) throw new Error('jetstream down')
    const duplicate = this.effects.has(opts.msgID)
    if (!duplicate) this.effects.set(opts.msgID, { subject, envelope: JSON.parse(new TextDecoder().decode(payload)) })
    return { stream: 'TASKBOARD_EVENTS', seq: duplicate ? 1 : this.effects.size, duplicate }
  }
}

function statusPayload(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    event_id: 'tb-evt-1',
    event_type: 'task.status_changed',
    occurred_at: '2026-06-19T14:59:58Z',
    task_id: 10481,
    fire_generation: 12,
    from_status: 'Backlog',
    to_status: 'In Progress',
    actor: { type: 'operator', agent: 'User', principal_id: null },
    task: {
      id: 10481,
      title: 'Improve MLB top1 model selection',
      description: 'Do the work',
      status: 'In Progress',
      agent: 'Developer',
      agent_id: 'codex-gw-pm',
      task_type: 'Feature',
      priority: 'High',
      org_id: 7,
      project_id: 11,
      epic_id: 10021,
      source_ref: 'forgejo:example-team/example-network#branch',
    },
    ...overrides,
  }
}

function signedRequest(payload: unknown, opts: { secret?: string; timestamp?: string; deliveryId?: string; eventType?: string; signature?: string } = {}): Request {
  const body = JSON.stringify(payload)
  const timestamp = opts.timestamp ?? String(Math.floor(NOW_MS / 1000))
  const deliveryId = opts.deliveryId ?? 'delivery-1'
  const eventType = opts.eventType ?? (payload as any).event_type ?? 'task.status_changed'
  const signature = opts.signature ?? computeTaskboardWebhookSignature(opts.secret ?? SECRET, timestamp, deliveryId, body)
  return new Request('http://bridge.test/api/webhooks/taskboard', {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'X-Taskboard-Timestamp': timestamp,
      'X-Taskboard-Delivery': deliveryId,
      'X-Taskboard-Event': eventType,
      'X-Taskboard-Signature': signature,
    },
    body,
  })
}

async function responseJson(res: Response): Promise<any> {
  return JSON.parse(await res.text())
}

describe('taskboard event core', () => {
  test('normalizes existing status webhook payload into taskboard.event.v1 envelope and subject shape', () => {
    const envelope = normalizeTaskboardPayload(statusPayload(), { taskboardUrl: 'http://taskboard.local' })
    expect(envelope).toMatchObject({
      schema: TASKBOARD_EVENT_SCHEMA,
      event_id: 'tb-evt-1',
      event_type: 'task.status_changed',
      occurred_at: '2026-06-19T14:59:58Z',
      source: { system: 'openclawdev-taskboard', taskboard_url: 'http://taskboard.local', db_event_id: null },
      scope: { org_id: 7, project_id: 11, epic_id: 10021, task_id: 10481 },
      idempotency: { task_id: 10481, fire_generation: 12, event_id: 'tb-evt-1' },
      actor: { type: 'operator', agent: 'User', principal_id: null },
      payload: { from_status: 'Backlog', to_status: 'In Progress' },
    })
    expect((envelope.payload as any).task.agent_id).toBe('codex-gw-pm')
  })

  test('loads HMAC secret from file env when direct env is absent', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'tb-bridge-'))
    try {
      const path = join(dir, 'secret')
      await Bun.write(path, 'file-secret\n')
      await expect(resolveTaskboardEventBridgeSecret({ TASKBOARD_EVENT_BRIDGE_HMAC_SECRET_FILE: path })).resolves.toBe('file-secret')
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  })
})

describe('taskboard event bridge', () => {
  test('valid signed webhook publishes one JetStream event after stream ensure', async () => {
    const publisher = new FakePublisher()
    const bridge = new TaskboardEventBridge({ secret: SECRET, publisher, nowMs: () => NOW_MS, taskboardUrl: 'http://taskboard.local' })
    const res = await bridge.handleRequest(signedRequest(statusPayload()))
    const body = await responseJson(res)

    expect(res.status).toBe(202)
    expect(body).toMatchObject({
      ok: true,
      event_id: 'tb-evt-1',
      subject: 'taskboard.v1.org.7.project.11.task.status_changed',
      stream: 'TASKBOARD_EVENTS',
      seq: 1,
      duplicate: false,
    })
    expect(publisher.ensures).toBe(1)
    expect(publisher.calls).toHaveLength(1)
    expect(publisher.calls[0].msgID).toBe('tb-evt-1')
    const published = publisher.effects.get('tb-evt-1')?.envelope
    expect(published).toMatchObject({
      schema: TASKBOARD_EVENT_SCHEMA,
      event_id: 'tb-evt-1',
      scope: { org_id: 7, project_id: 11, task_id: 10481 },
      payload: { task: { id: 10481 }, to_status: 'In Progress' },
    })
  })

  test('invalid HMAC is rejected before publish', async () => {
    const publisher = new FakePublisher()
    const bridge = new TaskboardEventBridge({ secret: SECRET, publisher, nowMs: () => NOW_MS })
    const res = await bridge.handleRequest(signedRequest(statusPayload(), { signature: `sha256=${'0'.repeat(64)}` }))

    expect(res.status).toBe(401)
    expect(await responseJson(res)).toMatchObject({ ok: false, error: 'signature_mismatch' })
    expect(publisher.calls).toHaveLength(0)
    expect(publisher.ensures).toBe(0)
  })

  test('stale timestamp is rejected before publish', async () => {
    const publisher = new FakePublisher()
    const bridge = new TaskboardEventBridge({ secret: SECRET, publisher, nowMs: () => NOW_MS, maxSkewMs: 300_000 })
    const stale = String(Math.floor((NOW_MS - 301_000) / 1000))
    const res = await bridge.handleRequest(signedRequest(statusPayload(), { timestamp: stale, deliveryId: 'delivery-stale' }))

    expect(res.status).toBe(401)
    expect(await responseJson(res)).toMatchObject({ ok: false, error: 'stale_timestamp' })
    expect(publisher.calls).toHaveLength(0)
  })

  test('default max skew honors TASKBOARD_WEBHOOK_MAX_SKEW_MS', async () => {
    const prior = process.env.TASKBOARD_WEBHOOK_MAX_SKEW_MS
    process.env.TASKBOARD_WEBHOOK_MAX_SKEW_MS = '1000'
    try {
      const publisher = new FakePublisher()
      const bridge = new TaskboardEventBridge({ secret: SECRET, publisher, nowMs: () => NOW_MS })
      const staleByEnv = String(Math.floor((NOW_MS - 2_000) / 1000))
      const res = await bridge.handleRequest(signedRequest(statusPayload(), { timestamp: staleByEnv, deliveryId: 'delivery-env-skew' }))

      expect(res.status).toBe(401)
      expect(await responseJson(res)).toMatchObject({ ok: false, error: 'stale_timestamp' })
      expect(publisher.calls).toHaveLength(0)
    } finally {
      if (prior === undefined) delete process.env.TASKBOARD_WEBHOOK_MAX_SKEW_MS
      else process.env.TASKBOARD_WEBHOOK_MAX_SKEW_MS = prior
    }
  })

  test('JetStream publish failure returns non-2xx so taskboard retries', async () => {
    const publisher = new FakePublisher()
    publisher.failPublish = true
    const bridge = new TaskboardEventBridge({ secret: SECRET, publisher, nowMs: () => NOW_MS })
    const res = await bridge.handleRequest(signedRequest(statusPayload()))

    expect(res.status).toBe(503)
    expect(await responseJson(res)).toMatchObject({ ok: false, error: 'publish_failed' })
    expect(publisher.calls).toHaveLength(1)
  })

  test('replayed webhook uses the same event_id msgID and creates no duplicate side effect', async () => {
    const publisher = new FakePublisher()
    const bridge = new TaskboardEventBridge({ secret: SECRET, publisher, nowMs: () => NOW_MS })
    const payload = statusPayload()
    const first = await bridge.handleRequest(signedRequest(payload, { deliveryId: 'delivery-a' }))
    const second = await bridge.handleRequest(signedRequest(payload, { deliveryId: 'delivery-b' }))

    expect(first.status).toBe(202)
    expect(second.status).toBe(202)
    expect((await responseJson(second)).duplicate).toBe(true)
    expect(publisher.calls.map((call) => call.msgID)).toEqual(['tb-evt-1', 'tb-evt-1'])
    expect(publisher.effects.size).toBe(1)
  })
})

// the bridge listens before the stream exists and never exits on a bus fault.
const storageRefusal = () => Object.assign(new Error('insufficient storage resources available'), {
  code: '500', api_error: { code: 500, err_code: 10047, description: 'insufficient storage resources available' },
})

class FlakyPublisher extends FakePublisher {
  healthy = false
  override async ensureStream(): Promise<void> {
    this.ensures++
    if (!this.healthy) throw storageRefusal()
  }
}

function quickRetry(lines: string[] = []): BusRetryDeps {
  return { policy: async () => ({ baseMs: 1, maxMs: 2 }), log: (l) => lines.push(l), sleep: (ms) => Bun.sleep(ms), causeMaxChars: 200 }
}

async function withBridgeSecret<T>(fn: () => Promise<T>): Promise<T> {
  const prior = { direct: process.env.TASKBOARD_EVENT_BRIDGE_HMAC_SECRET, file: process.env.TASKBOARD_EVENT_BRIDGE_HMAC_SECRET_FILE }
  process.env.TASKBOARD_EVENT_BRIDGE_HMAC_SECRET = SECRET
  delete process.env.TASKBOARD_EVENT_BRIDGE_HMAC_SECRET_FILE
  try {
    return await fn()
  } finally {
    if (prior.direct === undefined) delete process.env.TASKBOARD_EVENT_BRIDGE_HMAC_SECRET
    else process.env.TASKBOARD_EVENT_BRIDGE_HMAC_SECRET = prior.direct
    if (prior.file !== undefined) process.env.TASKBOARD_EVENT_BRIDGE_HMAC_SECRET_FILE = prior.file
  }
}

function liveSignedRequest(base: string, payload: Record<string, unknown>): Request {
  const req = signedRequest(payload, { timestamp: String(Math.floor(Date.now() / 1000)) })
  return new Request(`${base}/api/webhooks/taskboard`, { method: 'POST', headers: req.headers, body: JSON.stringify(payload) })
}

describe('taskboard event bridge startup (13656)', () => {
  test('listens while the stream is missing, answers 503, then recovers without a restart', async () => {
    await withBridgeSecret(async () => {
      const publisher = new FlakyPublisher()
      const lines: string[] = []
      const runtime = await startTaskboardEventBridge({ publisher, retry: quickRetry(lines), port: 0 })
      const base = `http://127.0.0.1:${runtime.server.port}`
      try {
        expect((await fetch(`${base}/healthz`)).status).toBe(200)
        expect((await fetch(`${base}/readyz`)).status).toBe(503)
        const refused = await fetch(liveSignedRequest(base, statusPayload({ event_id: 'tb-evt-503' })))
        expect(refused.status).toBe(503)
        expect(await responseJson(refused)).toMatchObject({ ok: false, error: 'publish_failed' })
        expect(publisher.calls).toHaveLength(0)

        publisher.healthy = true
        expect(await runtime.warm).toBe('ready')
        expect((await fetch(`${base}/readyz`)).status).toBe(200)
        const accepted = await fetch(liveSignedRequest(base, statusPayload({ event_id: 'tb-evt-202' })))
        expect(accepted.status).toBe(202)
        expect(lines.some((l) => l.startsWith('bus_step_retry step=ensure_stream') && l.includes('insufficient storage'))).toBe(true)
        expect(lines).toContain('stream_ready')
      } finally {
        runtime.server.stop(true)
      }
    })
  })

  test('a fatal stream error is logged once and the server keeps answering 503', async () => {
    const lines: string[] = []
    const bridge = { ensureReady: async () => { throw new Error('permissions violation for subscription') } }
    expect(await warmTaskboardEventStream(bridge, quickRetry(lines))).toBe('failed')
    expect(lines).toHaveLength(1)
    expect(lines[0]).toStartWith('stream_unavailable kind=fatal cause=')
  })

  test('a publish failure clears readiness, so the next request ensures the stream again', async () => {
    const publisher = new FakePublisher()
    const bridge = new TaskboardEventBridge({ secret: SECRET, publisher, nowMs: () => NOW_MS })
    publisher.failPublish = true
    expect((await bridge.handleRequest(signedRequest(statusPayload()))).status).toBe(503)
    publisher.failPublish = false
    expect((await bridge.handleRequest(signedRequest(statusPayload(), { deliveryId: 'delivery-2' }))).status).toBe(202)
    expect(publisher.ensures).toBe(2)
  })
})

type StreamCall = { op: string; name: string; cfg?: any }

/** The NATS surface NatsTaskboardEventPublisher uses, with a scriptable JetStream manager. */
function fakeNats(opts: { info?: any; updateError?: Error; closed?: () => boolean } = {}) {
  const calls: StreamCall[] = []
  const jsm = {
    streams: {
      info: async (name: string) => {
        calls.push({ op: 'info', name })
        if (!opts.info) throw Object.assign(new Error('stream not found'), { code: '404' })
        return opts.info
      },
      add: async (cfg: any) => { calls.push({ op: 'add', name: cfg.name, cfg }) },
      update: async (name: string, cfg: any) => {
        calls.push({ op: 'update', name, cfg })
        if (opts.updateError) throw opts.updateError
      },
    },
  }
  const nc = {
    jetstream: () => ({ publish: async () => ({ stream: 'TASKBOARD_EVENTS', seq: 1 }) }),
    jetstreamManager: async () => jsm,
    isClosed: opts.closed ?? (() => false),
    drain: async () => {},
  }
  return { nc: nc as any, calls }
}

describe('LazyNatsTaskboardEventPublisher (13656)', () => {
  test('NATS down: the call fails as a bus fault; a later call connects', async () => {
    const { nc } = fakeNats({ info: { config: { subjects: ['taskboard.v1.>'] } } })
    let attempts = 0
    const lazy = new LazyNatsTaskboardEventPublisher(async () => {
      if (++attempts === 1) throw Object.assign(new Error('CONNECTION_REFUSED'), { code: 'CONNECTION_REFUSED' })
      return nc
    })
    await expect(lazy.ensureStream()).rejects.toMatchObject({ code: 'CONNECTION_REFUSED' })
    await lazy.ensureStream()
    await lazy.ensureStream()
    expect(attempts).toBe(2)
  })

  test('concurrent callers share one connect; a closed connection is replaced', async () => {
    let closed = false
    let connects = 0
    const lazy = new LazyNatsTaskboardEventPublisher(async () => {
      connects++
      await Bun.sleep(5)
      return fakeNats({ info: { config: { subjects: ['taskboard.v1.>'] } }, closed: () => closed }).nc
    })
    await Promise.all([lazy.ensureStream(), lazy.ensureStream(), lazy.ensureStream()])
    expect(connects).toBe(1)
    closed = true
    await lazy.ensureStream()
    expect(connects).toBe(2)
  })
})

const planeProvenance = { actor_id: 'test', reason: 'test', recorded_at: '2026-11-11T00:00:00.000Z' }

function planeSnapshot(config: Array<Partial<RuntimeConfigEntry> & Pick<RuntimeConfigEntry, 'key' | 'value'>>): RuntimeConfigSnapshot {
  const base = emptyRuntimeConfigSnapshot('dev-test', planeProvenance, {
    freshness: { authorization_stale_after_ms: 60_000, configuration_stale_after_ms: 60_000 },
    project_registry_mode: 'legacy',
  })
  return { ...base, revision: 9, config: config.map((entry, i) => ({ entry_id: `e${i}`, provenance: planeProvenance, ...entry }) as RuntimeConfigEntry) }
}

/** A plane the test changes between retries: new bus bounds, a failed read, or a hung read. */
function livePlane(baseMs: number) {
  const state = { baseMs, fail: false, hang: false }
  const resolver = new RuntimeConfigResolver({
    read: () => state.hang ? new Promise(() => {}) : Promise.resolve({ ok: true, snapshot: planeSnapshot([
      { key: 'worker.recovery.bus_retry_base_ms', value: state.baseMs },
      { key: 'worker.recovery.bus_retry_max_ms', value: 60_000 },
      { key: 'worker.recovery.probe_timeout_ms', value: 100 },
    ]), telemetry: {} as never }),
  })
  const get = (): RuntimeConfigResolver => {
    if (state.fail) throw new Error('redis down')
    return resolver
  }
  return { state, get }
}

describe('bridge retry bounds come from the plane (review 8864 K1)', () => {
  test('a plane change applies to the next retry delay without a restart; failed and hung reads keep the last good bounds', async () => {
    const plane = livePlane(1_500)
    const lines: string[] = []
    const slept: number[] = []
    const afterSleep = [
      () => { plane.state.baseMs = 2_500 },
      () => { plane.state.fail = true },
      () => { plane.state.fail = false; plane.state.hang = true },
      () => {},
    ]
    const deps: BusRetryDeps = {
      ...bridgeBusRetryDeps((l) => lines.push(l), bridgePolicyReader(plane.get)),
      random: () => 0, // the delay is the base: the bound under test
      sleep: async (ms) => { slept.push(ms); afterSleep.shift()!() },
    }
    let attempts = 0
    const bridge = { ensureReady: async () => { if (++attempts <= 4) throw new Error('insufficient storage resources available') } }
    expect(await warmTaskboardEventStream(bridge, deps)).toBe('ready')
    expect(slept).toEqual([1_500, 2_500, 2_500, 2_500])
    expect(lines).toContain('recovery_policy_unavailable read_failed cause=redis down kept=last_good')
    expect(lines).toContain('recovery_policy_unavailable read_timeout timeout_ms=100 kept=last_good')
  })

  test('the bridge reads the plane as its own subject', async () => {
    const resolver = new RuntimeConfigResolver({ read: async () => ({ ok: true, snapshot: planeSnapshot([
      { key: 'worker.recovery.bus_retry_base_ms', value: 3_000, subject_pattern: TASKBOARD_EVENT_BRIDGE_COMPONENT },
      { key: 'worker.recovery.bus_retry_base_ms', value: 7_000, subject_pattern: 'taskboard-dispatcher' },
    ]), telemetry: {} as never }) })
    const read = await bridgePolicyReader(() => resolver)()
    expect(read?.source).toBe('plane')
    expect(read?.policy.busRetryBaseMs).toBe(3_000)
  })

  test('no REDIS_URL: no Redis client, source=defaults is logged, the defaults apply', async () => {
    let made = 0
    const resolver = bridgePlaneResolver({}, () => { made++; return { get: async () => null } })
    expect(resolver()).toBeNull()
    expect(made).toBe(0)
    const lines: string[] = []
    const deps = bridgeBusRetryDeps((l) => lines.push(l), bridgePolicyReader(resolver))
    expect(await deps.policy()).toEqual(DEFAULT_BUS_RETRY_POLICY)
    expect(lines).toEqual(['recovery_policy source=defaults revision=none bus_retry_base_ms=250 bus_retry_max_ms=30000 probe_timeout_ms=5000'])
  })

  test('one Redis client, opened on first use, from REDIS_URL', () => {
    const urls: string[] = []
    const resolver = bridgePlaneResolver({ REDIS_URL: ' redis://redis:6379 ' }, (url) => { urls.push(url); return { get: async () => null } })
    resolver(); resolver()
    expect(urls).toEqual(['redis://redis:6379'])
  })

  test('a managed bridge without enrolled state keeps the last good bounds and logs the cause', async () => {
    const env = { REDIS_URL: 'redis://redis:6379', ALLOYIUM_CONTRACT_REQUIRED: '1', ALLOYIUM_DEPLOYMENT_ID: 'dev-test' }
    const lines: string[] = []
    const deps = bridgeBusRetryDeps((l) => lines.push(l), bridgePolicyReader(bridgePlaneResolver(env, () => ({ get: async () => null }))))
    expect(await deps.policy()).toEqual(DEFAULT_BUS_RETRY_POLICY)
    expect(lines).toEqual(['recovery_policy_unavailable plane_unavailable kept=last_good'])
  })
})
