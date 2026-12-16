// a2a-core UDS session tests — live NATS + Redis, isolated by prefix/stream.
import { test, expect, describe, beforeAll, afterAll } from 'bun:test'
import { connect, type NatsConnection } from 'nats'
import { RedisClient } from 'bun'
import { A2ACore, type UdsSessionWiring } from '../a2a_core.ts'
import { A2AInboxStore } from '../src/transport/a2a_inbox_store.ts'
import { UdsServerTransport, makeUdsInject, makeUdsSign, type SignReply } from '../src/transport/uds_transport.ts'
import { PendingMap } from '../src/transport/uds_frame.ts'
import { requireBus } from './_require_bus.ts'
import { workerExecutionPolicyFromEnv } from '../src/transport/a2a-channel.ts'

const NATS_URL = process.env.NATS_URL ?? 'nats://127.0.0.1:4222'
const REDIS_URL = process.env.REDIS_URL ?? 'redis://127.0.0.1:6379'
const TEST_STREAM_LIMITS = {
  streamMaxMsgSize: 64 * 1024,
  streamMaxBytes: 2 * 1024 * 1024,
}

let available = true
let probeNats: NatsConnection | undefined
let probeRedis: RedisClient | undefined
try {
  probeNats = await connect({ servers: NATS_URL, name: 'a2a-core-uds-test-probe' })
  probeRedis = new RedisClient(REDIS_URL)
  await probeRedis.set('alloyium:a2a:coreudstest:probe', '1')
  await probeRedis.del('alloyium:a2a:coreudstest:probe')
} catch { available = false }

requireBus(available, 'a2a-core-uds', { NATS_URL, REDIS_URL })

let uid = Math.floor(Math.random() * 1e6)
const cores: A2ACore[] = []
const streams: string[] = []
const redisKeys: string[] = []

type Fleet = { prefix: string; stream: string }

class FakeWriter {
  ctrlFrames: unknown[] = []
  mcpFrames: unknown[] = []
  rawFrames: unknown[] = []
  closed = false

  async writeCtrl(frame: unknown): Promise<void> { this.ctrlFrames.push(frame) }
  async enqueueCtrl(frame: unknown): Promise<void> { await this.writeCtrl(frame) }
  async sendCtrl(frame: unknown): Promise<void> { await this.writeCtrl(frame) }

  async writeMcp(frame: unknown): Promise<void> { this.mcpFrames.push(frame) }
  async enqueueMcp(frame: unknown): Promise<void> { await this.writeMcp(frame) }
  async sendMcp(frame: unknown): Promise<void> { await this.writeMcp(frame) }

  async writeFrame(frame: unknown): Promise<void> { this.record(frame) }
  async enqueue(frame: unknown): Promise<void> { this.record(frame) }
  async send(frame: unknown): Promise<void> { this.record(frame) }
  write(frame: unknown): true { this.record(frame); return true }

  async flush(): Promise<void> {}
  async drain(): Promise<void> {}
  async close(): Promise<void> { this.closed = true }

  private record(frame: any): void {
    const tag = String(frame?.kind ?? frame?.type ?? frame?.channel ?? '')
    if (tag === 'mcp') this.mcpFrames.push(frame)
    else if (tag === 'ctrl' || tag === 'control') this.ctrlFrames.push(frame)
    else this.rawFrames.push(frame)
  }
}

function newFleet(): Fleet {
  uid++
  const f = { prefix: `alloyium.a2a.cu${uid}.`, stream: `ALLOYIUM_A2A_CU_${uid}` }
  streams.push(f.stream)
  return f
}

function newCore(fleet: Fleet): A2ACore {
  const core = new A2ACore({
    devNoAuth: true,
    natsUrl: NATS_URL,
    redisUrl: REDIS_URL,
    prefix: fleet.prefix,
    stream: fleet.stream,
    sessionDefaults: { devNoAuth: true, ...TEST_STREAM_LIMITS },
  })
  cores.push(core)
  return core
}

function trackAgent(agentId: string): string {
  redisKeys.push(`alloyium:a2a:presence:${agentId}`)
  return agentId
}

function makeWiring(epoch: number): { fakeWriter: FakeWriter; wiring: UdsSessionWiring } {
  const fakeWriter = new FakeWriter()
  const transport = new UdsServerTransport(fakeWriter as any)
  return {
    fakeWriter,
    wiring: {
      epoch,
      transport: transport as UdsSessionWiring['transport'],
      ctxInject: makeUdsInject(fakeWriter as any),
      externalSign: makeUdsSign({ writer: fakeWriter as any, pending: new PendingMap<number, SignReply>(), timeoutMs: 1000 }),
    },
  }
}

afterAll(async () => {
  for (const core of cores) { try { await core.stop() } catch {} }
  if (available) {
    try {
      const jsm = await probeNats!.jetstreamManager()
      for (const stream of streams) { try { await jsm.streams.delete(stream) } catch {} }
    } catch {}
    for (const key of redisKeys) { try { await probeRedis!.del(key) } catch {} }
    try { await probeNats?.drain() } catch {}
    try { (probeRedis as any)?.close?.() } catch {}
  }
})

describe.skipIf(!available)('A2ACore UDS sessions', () => {
  test('interactive sessions recover a failed publish without opening job admission', async () => {
    const core = newCore(newFleet())
    await core.start()
    for (const interactive of [true, false]) {
      const agentId = trackAgent(`uds-recovery-${interactive}-${uid}`)
      const policy = workerExecutionPolicyFromEnv({
        ALLOYIUM_WORKER_POLICY_ID: 'sample-gpu-v1',
        CODEX_GW_ROLE: interactive ? 'session' : 'worker',
        CODEX_GW_MODEL: 'gpt-5.6-sol', CODEX_GW_EFFORT: 'max',
        CODEX_CLI_VERSION: '0.144.0', CODEX_GW_ALLOW_WRITE: '1',
        CODEX_GW_CODEX_SANDBOX: 'danger-full-access',
        CODEX_GW_APPROVAL_POLICY: 'never',
      })
      expect(policy?.eligible_for_jobs).toBe(!interactive)
      expect(await core.addUdsSession(agentId, makeWiring(1).wiring, {
        workerExecutionPolicy: policy, workerReusable: true,
      })).toMatchObject({ ok: true })
      const channel = (core as any).sessions.get(agentId).a2a
      const write = channel.writeOwnedWorkerLifecycle
      try {
        channel.writeOwnedWorkerLifecycle = async () => { throw new Error('simulated disconnect') }
        await channel.heartbeat()
        expect(channel.getWorkerLifecycle()).toMatchObject({
          state: 'error', reason: 'lifecycle-publish-failed', can_accept_jobs: false,
        })
      } finally {
        channel.writeOwnedWorkerLifecycle = write
      }
      await channel.heartbeat()
      expect(channel.getWorkerLifecycle()).toMatchObject({
        state: interactive ? 'idle' : 'error', runtime_ready: interactive, can_accept_jobs: false,
      })
    }
  }, 35_000)

  test('addUdsSession stands up a session', async () => {
    const fleet = newFleet()
    const core = newCore(fleet)
    await core.start()

    const agentId = trackAgent(`uds-add-${uid}`)
    const { wiring } = makeWiring(1)
    expect(await core.addUdsSession(agentId, wiring)).toMatchObject({ ok: true, agentId, epoch: 1 })
    expect(core.sessionCount()).toBe(1)
    expect(core.hasSession(agentId)).toBe(true)
  }, 35_000)

  test('direct addUdsSession does not force inbox injection paused', async () => {
    const fleet = newFleet()
    const core = newCore(fleet)
    await core.start()

    const agentId = trackAgent(`uds-unpaused-${uid}`)
    const { wiring } = makeWiring(1)
    expect(await core.addUdsSession(agentId, wiring)).toMatchObject({ ok: true, agentId, epoch: 1 })

    const session = (core as any).sessions.get(agentId)
    expect(session).toBeTruthy()
    expect((session.a2a as any).inboxInjectPaused).toBe(false)
  }, 35_000)

  test('UDS session exposes the a2a + brain + kai + vault tool surface', async () => {
    const fleet = newFleet()
    const core = newCore(fleet)
    await core.start()

    const agentId = trackAgent(`uds-tools-${uid}`)
    const { wiring } = makeWiring(1)
    expect(await core.addUdsSession(agentId, wiring)).toMatchObject({ ok: true, agentId, epoch: 1 })

    const names = (await core.listTools(agentId)).map((t: any) => t.name)
    expect(names).toEqual(expect.arrayContaining(['a2a_send', 'a2a_peers', 'a2a_remember', 'a2a_recall', 'kai_send', 'vault_howto', 'a2a_issue_scoped_token', 'a2a_taskboard_recent_epics']))
  }, 35_000)

  test('removeSession CAS refuses a stale older epoch', async () => {
    const fleet = newFleet()
    const core = newCore(fleet)
    await core.start()

    const agentId = trackAgent(`uds-cas-${uid}`)
    const { wiring } = makeWiring(2)
    expect(await core.addUdsSession(agentId, wiring)).toMatchObject({ ok: true, agentId, epoch: 2 })

    expect(await core.removeSession(agentId, 1)).toBe(false)
    expect(core.hasSession(agentId)).toBe(true)
    expect(await core.removeSession(agentId, 2)).toBe(true)
    expect(core.hasSession(agentId)).toBe(false)
  }, 35_000)

  test('removeSession without epoch still removes a plain addSession session', async () => {
    const fleet = newFleet()
    const core = newCore(fleet)
    await core.start()

    const agentId = trackAgent(`uds-plain-${uid}`)
    expect(await core.addSession(agentId, async () => {})).toMatchObject({ ok: true, agentId })
    expect(core.hasSession(agentId)).toBe(true)

    expect(await core.removeSession(agentId)).toBe(true)
    expect(core.hasSession(agentId)).toBe(false)
  }, 35_000)

  test('duplicate addUdsSession for the same agentId is refused', async () => {
    const fleet = newFleet()
    const core = newCore(fleet)
    await core.start()

    const agentId = trackAgent(`uds-dup-${uid}`)
    expect(await core.addUdsSession(agentId, makeWiring(1).wiring)).toMatchObject({ ok: true, agentId, epoch: 1 })
    expect(await core.addUdsSession(agentId, makeWiring(2).wiring)).toMatchObject({ ok: false, agentId, error: 'session_exists' })
    expect(core.sessionCount()).toBe(1)
  }, 35_000)

  test('multiple toolOnly UDS sessions may share one agent identity', async () => {
    const fleet = newFleet()
    const core = newCore(fleet)
    await core.start()

    const agentId = trackAgent(`uds-toolonly-many-${uid}`)
    await probeRedis!.set(`alloyium:a2a:presence:${agentId}`, JSON.stringify({ last_seen: Date.now() }))
    expect(await core.addUdsSession(agentId, makeWiring(1).wiring, { toolOnly: true })).toMatchObject({ ok: true, agentId, epoch: 1 })
    expect(await core.addUdsSession(agentId, makeWiring(2).wiring, { toolOnly: true })).toMatchObject({ ok: true, agentId, epoch: 2 })
    expect(core.sessionCount()).toBe(2)
    expect(core.hasSession(agentId)).toBe(true)

    const names = (await core.listTools(agentId)).map((t: any) => t.name)
    expect(names).toEqual(expect.arrayContaining(['a2a_send', 'a2a_peers', 'a2a_remember', 'vault_howto', 'a2a_issue_scoped_token', 'a2a_taskboard_recent_epics']))

    expect(await core.removeSession(agentId, 1)).toBe(true)
    expect(core.sessionCount()).toBe(1)
    expect(core.hasSession(agentId)).toBe(true)
    expect(await core.removeSession(agentId, 2)).toBe(true)
    expect(core.sessionCount()).toBe(0)
    expect(core.hasSession(agentId)).toBe(false)
  }, 35_000)

  test('toolOnly UDS session skips presence ownership and still exposes tools', async () => {
    const fleet = newFleet()
    const core = newCore(fleet)
    await core.start()

    const agentId = trackAgent(`uds-toolonly-${uid}`)
    await probeRedis!.set(`alloyium:a2a:presence:${agentId}`, JSON.stringify({ last_seen: Date.now() }))
    const { wiring } = makeWiring(1)
    expect(await core.addUdsSession(agentId, wiring, { toolOnly: true })).toMatchObject({ ok: true, agentId, epoch: 1 })

    const names = (await core.listTools(agentId)).map((t: any) => t.name)
    expect(names).toEqual(expect.arrayContaining(['a2a_send', 'a2a_peers', 'a2a_remember', 'vault_howto', 'a2a_issue_scoped_token', 'a2a_taskboard_recent_epics']))
  }, 35_000)

  test('toolOnly UDS session cannot drain pending owner inbox rows', async () => {
    const fleet = newFleet()
    const core = newCore(fleet)
    await core.start()
    const store = new A2AInboxStore(':memory:')

    const agentId = trackAgent(`uds-toolonly-inbox-${uid}`)
    store.store({
      recipient: agentId,
      envelope: {
        v: 1,
        id: 'env-toolonly-pending',
        from: 'worker-a',
        to: agentId,
        type: 'reply',
        ts: new Date().toISOString(),
        body: JSON.stringify({ schema: 'codex.job.completed.v1', job_id: 'job-toolonly-pending' }),
      },
    } as any)

    try {
      expect(await core.addUdsSession(agentId, makeWiring(1).wiring, { toolOnly: true, inboxStore: store })).toMatchObject({ ok: true, agentId, epoch: 1 })
      expect(core.resumeUdsSessionInboxInject(agentId, 1)).toBe(false)

      await Bun.sleep(100)
      expect(store.read(agentId, 'env-toolonly-pending')).toMatchObject({ injected: 0, injected_at: null })
      expect(store.pendingInjection(agentId).map((row) => row.env_id)).toEqual(['env-toolonly-pending'])
    } finally {
      store.close()
    }
  }, 35_000)
})
