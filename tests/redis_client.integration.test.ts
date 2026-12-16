import { trackRedisClients } from './helpers/redis_clients.ts'
// Integration test for redis_client.ts against a real redis-server process.
//
// Scenario 1 replays the 2026-10-29 incident: the server goes away long enough for a plain Bun client
// to exhaust its retries, then comes back on the same port. The plain client stays "Connection has
// failed"; the resilient client recovers by itself, with no restart.
// Scenario 2 freezes the server with SIGSTOP (what `docker pause` does). The connection stays open but
// nothing answers; the liveness probe replaces it, and the client recovers after SIGCONT.
//
// CI sets REDIS_RECONNECT_IT_REQUIRED=1 so a missing redis-server FAILS the run instead of skipping.
import { afterAll, describe, expect, test } from 'bun:test'
import { RedisClient } from 'bun'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createResilientRedis, readRedisReconnectPolicy, redisHealth, REDIS_UNAVAILABLE_CODE, type RedisReconnectPolicy } from '../src/transport/redis_client.ts'

const redisClientsForFile = trackRedisClients()

const required = process.env.REDIS_RECONNECT_IT_REQUIRED === '1'
const serverBin = Bun.which('redis-server')
if (required && !serverBin) throw new Error('redis_client.integration: redis-server is required (REDIS_RECONNECT_IT_REQUIRED=1) but not on PATH')
const suite = serverBin ? describe : describe.skip

const dirs: string[] = []
const servers = new Set<ReturnType<typeof Bun.spawn>>()
afterAll(async () => {
  for (const s of servers) { try { s.kill('SIGCONT'); s.kill('SIGKILL'); await s.exited } catch {} }
  for (const d of dirs) rmSync(d, { recursive: true, force: true })
})

function freePort(): number {
  const listener = Bun.listen({ hostname: '127.0.0.1', port: 0, socket: { data() {} } })
  const port = listener.port
  listener.stop(true)
  return port
}

async function startServer(port: number): Promise<ReturnType<typeof Bun.spawn>> {
  const dir = mkdtempSync(join(tmpdir(), 'redis-it-'))
  dirs.push(dir)
  const proc = Bun.spawn([serverBin!, '--bind', '127.0.0.1', '--port', String(port), '--save', '', '--appendonly', 'no', '--dir', dir], { stdout: 'ignore', stderr: 'ignore' })
  servers.add(proc)
  for (let i = 0; i < 200; i++) {
    const probe = new RedisClient(`redis://127.0.0.1:${port}`, { autoReconnect: false, maxRetries: 0, connectionTimeout: 500 })
    try { if ((await probe.send('PING', [])) === 'PONG') return proc } catch {} finally { probe.close() }
    await Bun.sleep(25)
  }
  throw new Error(`redis-server did not start on port ${port}`)
}

async function stopServer(proc: ReturnType<typeof Bun.spawn>): Promise<void> {
  proc.kill('SIGKILL')
  await proc.exited
  servers.delete(proc)
}

/** Poll fn every 25 ms until it returns a non-undefined value; fail after timeoutMs. */
async function waitFor<T>(what: string, timeoutMs: number, fn: () => Promise<T | undefined>): Promise<T> {
  const end = performance.now() + timeoutMs
  while (performance.now() < end) {
    const v = await fn()
    if (v !== undefined) return v
    await Bun.sleep(25)
  }
  throw new Error(`timed out after ${timeoutMs}ms waiting for ${what}`)
}

const errorOf = async (p: Promise<unknown>): Promise<any> => { try { await p; return undefined } catch (e) { return e } }
const pingOk = (client: RedisClient) => async () => ((await errorOf(client.send('PING', []))) === undefined ? true : undefined)

function fastPolicy(over: Partial<RedisReconnectPolicy>): RedisReconnectPolicy {
  return { ...readRedisReconnectPolicy({}), backoffBaseMs: 20, backoffMaxMs: 200, connectTimeoutMs: 500, startupWaitMs: 5_000, ...over }
}

suite('resilient Redis client against a real redis-server', () => {
  test('recovers by itself after an outage that leaves a plain client failed for good', async () => {
    const port = freePort()
    const url = `redis://127.0.0.1:${port}`
    let server = await startServer(port)
    const plain = new RedisClient(url, { maxRetries: 3 }) // the Bun default behaviour, with a small budget so the test is fast
    const resilient = createResilientRedis(url, { label: 'it-outage', policy: fastPolicy({ probeIntervalMs: 0, degradedAfterMs: 1_000 }), log: () => {} })
    try {
      expect(await plain.send('PING', [])).toBe('PONG')
      expect(await resilient.send('PING', [])).toBe('PONG')

      await stopServer(server)
      // The outage outlasts the plain client's retries: it reaches Bun's terminal state.
      const exhausted = await waitFor('plain client terminal state', 10_000, async () => {
        const e = await errorOf(plain.send('PING', []))
        return e && /Max reconnection attempts reached|Connection has failed/.test(e.message) ? e : undefined
      })
      expect(exhausted.code).toBe('ERR_REDIS_CONNECTION_CLOSED')

      // While disconnected the resilient client fails fast with the Bun error code (no hang).
      await waitFor('resilient client to notice the loss', 2_000, async () => (redisHealth(resilient)!.state !== 'connected' ? true : undefined))
      const started = performance.now()
      const fast = await errorOf(resilient.send('PING', []))
      expect(performance.now() - started).toBeLessThan(250)
      expect(fast.code).toBe(REDIS_UNAVAILABLE_CODE)

      // A long outage reports degraded.
      await waitFor('degraded flag', 3_000, async () => (redisHealth(resilient)!.degraded ? true : undefined))

      server = await startServer(port) // same address, as on 2026-10-29
      await waitFor('resilient client recovery', 5_000, pingOk(resilient))
      expect(await resilient.send('SET', ['redis-it:k', 'after'])).toBe('OK')
      expect(await resilient.get('redis-it:k')).toBe('after')
      const health = redisHealth(resilient)!
      expect(health.state).toBe('connected')
      expect(health.degraded).toBe(false)
      expect(health.disconnects).toBe(1)

      // The plain client is still broken although the server is back: this is the defect.
      const stillBroken = await errorOf(plain.send('PING', []))
      expect(stillBroken?.message).toBe('Connection has failed')
    } finally {
      plain.close()
      resilient.close()
      await stopServer(server).catch(() => {})
    }
  })

  test('a frozen server (SIGSTOP, as docker pause) is detected by the probe; the client recovers after SIGCONT', async () => {
    const port = freePort()
    const url = `redis://127.0.0.1:${port}`
    const server = await startServer(port)
    const resilient = createResilientRedis(url, { label: 'it-pause', policy: fastPolicy({ probeIntervalMs: 200, probeTimeoutMs: 300, degradedAfterMs: 60_000 }), log: () => {} })
    try {
      expect(await resilient.send('PING', [])).toBe('PONG')
      server.kill('SIGSTOP')
      await waitFor('probe to drop the frozen connection', 5_000, async () => (redisHealth(resilient)!.disconnects >= 1 ? true : undefined))
      const fast = await errorOf(resilient.send('PING', []))
      expect(fast?.code).toBe(REDIS_UNAVAILABLE_CODE)
      server.kill('SIGCONT')
      await waitFor('recovery after SIGCONT', 5_000, pingOk(resilient))
      expect(redisHealth(resilient)!.state).toBe('connected')
    } finally {
      resilient.close()
      server.kill('SIGCONT')
      await stopServer(server).catch(() => {})
    }
  })
})

redisClientsForFile.closeAfterAll()
