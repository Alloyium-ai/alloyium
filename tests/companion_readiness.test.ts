import { expect, test } from 'bun:test'
import { randomBytes, randomUUID } from 'node:crypto'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { buildCompanionProfile, PEER_ID } from '../portable/companion-profile.ts'
import { readCoreStartupProjection } from '../src/companion/companion_core_runtime_config.ts'
import { readTunnelPolicy } from '../src/companion/tunnel_policy.ts'
import { RuntimeConfigResolver } from '../src/runtime/runtime_config_plane.ts'
import {
  Ed25519ProjectionSigner, Ed25519ProjectionVerifier, MemoryProjectionConsumerStateStore,
  RedisRuntimeConfigProjection, RedisRuntimeConfigProvider,
} from '../src/runtime/runtime_config_projection.ts'
import { signSourceObservation, sourceObservationKey } from '../src/runtime/runtime_config_source_observation.ts'

test('a concurrent signed renewal during boot requires a new live read, never a cached grant', async () => {
  const { snapshot } = buildCompanionProfile({
    revision: 1, recordedAt: new Date().toISOString(), requestId: randomUUID(),
    peerPublicKeyB64: randomBytes(32).toString('base64'), source: 'a'.repeat(40),
    peers: ['a2a-portal'], tunnelId: 'tunnel_' + '0'.repeat(32), digest: 'b'.repeat(64),
  })
  const key = await crypto.subtle.generateKey('Ed25519', false, ['sign', 'verify']) as CryptoKeyPair
  const signer = new Ed25519ProjectionSigner('fixture', key.privateKey)
  const verifier = new Ed25519ProjectionVerifier(new Map([['fixture', key.publicKey]]))
  const values = new Map<string, string>()
  const redis = {
    async get(key: string) { return values.get(key) ?? null },
    async send(command: string, args: string[]) {
      expect(command).toEqual('EVAL')
      values.set(args[2]!, args[6]!)
      values.set(args[3]!, args[5]!)
      return 'activated'
    },
  }
  let now = Date.now()
  const clock = () => now
  await new RedisRuntimeConfigProjection(redis, 'dev', signer, verifier, clock).publish(snapshot, null)
  const observation = sourceObservationKey('dev')
  const first = await signSourceObservation(snapshot, now, signer)
  values.set(observation, first)

  // A second reader wins the race between this reader's capture and its final floor check.
  const shared = new MemoryProjectionConsumerStateStore()
  const other = new RedisRuntimeConfigProvider(redis, 'dev', verifier, shared, clock)
  let renew = true
  const provider = new RedisRuntimeConfigProvider(redis, 'dev', verifier, {
    load: id => shared.load(id),
    async advance(id, state) {
      await shared.advance(id, state)
      if (!renew) return
      renew = false
      values.set(observation, await signSourceObservation(snapshot, ++now, signer))
      const observed = await other.read({ requireLiveSource: true })
      expect(observed.ok).toBe(true)
    },
  }, clock)
  const resolver = new RuntimeConfigResolver(provider, { nowMs: clock, requireLiveSourceObservation: true })
  const read = () => readTunnelPolicy(resolver, PEER_ID)
  const waits: number[] = []
  const start = () => readCoreStartupProjection(read, () => false, async ms => { waits.push(ms) })
  expect((await start()).value.peer_ids).toEqual(['a2a-portal'])
  expect(waits).toEqual([250])

  // Even a correctly signed observation cannot move the floor backwards.
  values.set(observation, first)
  await expect(start()).rejects.toThrow('tunnel_projection_unavailable')
  expect(waits.length).toEqual(4)
  values.set(observation, await signSourceObservation(snapshot, now, signer))
  now += snapshot.freshness.authorization_stale_after_ms
  await expect(start()).rejects.toThrow('tunnel_projection_unavailable')
})

test('startup stops on a binding failure or shutdown instead of retrying admission', async () => {
  let attempts = 0
  const fail = async (code: string) => { attempts++; throw new Error(code) }
  await expect(readCoreStartupProjection(() => fail('companion_core_policy_binding'), () => false))
    .rejects.toThrow('companion_core_policy_binding')
  expect(attempts).toBe(1)
  let stopped = false
  await expect(readCoreStartupProjection(() => fail('companion_core_projection_unavailable'), () => stopped,
    async () => { stopped = true })).rejects.toThrow('companion_core_start_cancelled')
  expect(attempts).toBe(2)
})

test('the real probe waits for running before touching the bootstrap, then requires signed evidence', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'companion-probe-'))
  try {
    const file = join(dir, 'lifecycle.json')
    const secret = 'private-' + randomUUID()
    const bootstrap = join(dir, 'bootstrap.json')
    await writeFile(bootstrap, secret, { mode: 0o600 })
    const check = () => Bun.spawnSync([process.execPath, '--no-env-file', 'scripts/companion-core.ts', '--health', file, '--bootstrap', bootstrap], {
      env: { HOME: dir, PATH: '/usr/bin:/bin' }, stdin: 'ignore', timeout: 10000,
    })
    for (const state of ['absent', 'starting', 'running', 'draining', 'drained']) {
      const updated_at = new Date().toISOString()
      if (state !== 'absent') await writeFile(file, JSON.stringify({ schema: 'alloyium.companion.lifecycle.v1', state, updated_at }), { mode: 0o600 })
      const probe = check()
      expect(probe.exitCode).toBe(1)
      expect(JSON.parse(probe.stdout.toString())).toEqual({ event: 'companion_core_probe', state, updated_at: state === 'absent' ? null : updated_at })
      const refusal = JSON.parse(probe.stderr.toString())
      expect(refusal.error).toBe('companion_core_preflight_failed')
      expect(refusal.cause === 'companion_core_not_running').toBe(state !== 'running')
      expect(probe.stderr.toString()).not.toContain(secret)
      expect(probe.stderr.toString()).not.toContain(dir)
    }
  } finally { await rm(dir, { recursive: true, force: true }) }
})

test('the owner probe accepts only a serving process with both lifecycle locks', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'companion-owner-'))
  const file = join(dir, 'lifecycle.json')
  try {
    // Only the separate process holds the lock descriptors. Its exit leaves
    // a stale running marker, exercising the exact same probe a second time.
    const child = Bun.spawnSync([process.execPath, '--no-env-file', '-e', `
      import { claimLifecycleOwner, serveLifecycle, writeLifecycle } from './src/companion/companion_lifecycle.ts'
      const file = process.env.TEST_MARKER
      const owner = await claimLifecycleOwner(file)
      await serveLifecycle(file, owner)
      await writeLifecycle(file, 'running')
      const probe = Bun.spawnSync([process.execPath, '--no-env-file', 'scripts/companion-core.ts', '--health', file, String(process.pid)])
      if (probe.exitCode !== 0) throw new Error('owner not recognized')
      console.log(process.pid)
    `], { env: { TEST_MARKER: file, PATH: '/usr/bin:/bin', HOME: dir }, timeout: 10000 })
    expect(child.exitCode, child.stderr.toString()).toBe(0)
    const stale = Bun.spawnSync([process.execPath, '--no-env-file', 'scripts/companion-core.ts', '--health', file, child.stdout.toString().trim()],
      { env: { PATH: '/usr/bin:/bin', HOME: dir }, timeout: 10000 })
    expect(stale.exitCode).toBe(1)
    expect(JSON.parse(stale.stderr.toString()).cause).toBe('companion_core_unhealthy')
  } finally { await rm(dir, { recursive: true, force: true }) }
})
