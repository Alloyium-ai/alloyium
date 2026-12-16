#!/usr/bin/env bun
// Fault injection is confined to the explicit, network-none startup fixture.
import { A2ACore, runA2ACore } from '../a2a_core.ts'
import { coreContainerMain } from './companion-core.ts'
import { openCompanionCoreReader } from '../src/companion/companion_core_runtime_config.ts'
import { containerCoreEnv, openContainerCore } from '../src/companion/companion_container.ts'
import { RedisClient } from 'bun'
import { readdir, readFile, lstat } from 'node:fs/promises'
import { hostname } from 'node:os'
import { sourceObservationKey } from '../src/runtime/runtime_config_source_observation.ts'
import { readLifecycle } from '../src/companion/companion_lifecycle.ts'

const assert = (value: unknown, code: string) => { if (!value) throw new Error(code) }
async function main(): Promise<void> {
  assert(process.env.COMPANION_TEST_STARTUP_FIXTURE === '1', 'fixture_opt_in_required')
  assert(JSON.stringify((await readdir('/sys/class/net')).sort()) === '["lo"]', 'fixture_network_none_required')
  assert((await readFile('/proc/net/route', 'utf8')).trim().split('\n').length === 1, 'fixture_route_refused')
  assert(hostname() === 'nodeb' && process.getuid?.() === 1000 && process.getgid?.() === 1000, 'fixture_identity_required')
  const status = await readFile('/proc/self/status', 'utf8')
  assert(/^NoNewPrivs:\s+1$/m.test(status), 'fixture_privilege_refused')
  for (const kind of ['CapEff', 'CapPrm', 'CapInh', 'CapBnd', 'CapAmb']) assert(new RegExp(`^${kind}:\\s+0+$`, 'm').test(status), 'fixture_capability_refused')
  const [bootstrap, mode, expiredProof] = process.argv.slice(2)
  const config = await openContainerCore(bootstrap!)
  Object.assign(process.env, containerCoreEnv(config))
  const closedRedis = new Set<RedisClient>(), usedRedis = new Set<RedisClient>(), nats: any[] = []
  let captured: A2ACore | undefined, stops = 0
  const realClose = RedisClient.prototype.close
  RedisClient.prototype.close = function () { closedRedis.add(this); return realClose.call(this) }
  // Every connection that ran a command must be closed. A resilient client (ticket 13093) opens its
  // connection on first use, so a client that never ran a command owns nothing to close.
  for (const name of Object.getOwnPropertyNames(RedisClient.prototype)) {
    const member = Object.getOwnPropertyDescriptor(RedisClient.prototype, name)?.value
    if (name === 'constructor' || name === 'close' || typeof member !== 'function') continue
    ;(RedisClient.prototype as any)[name] = function (this: RedisClient, ...args: unknown[]) { usedRedis.add(this); return member.apply(this, args) }
  }
  const realStart = A2ACore.prototype.start, realStop = A2ACore.prototype.stop
  A2ACore.prototype.start = async function () {
    captured = this
    await realStart.call(this)
    nats.push((this as any).nc, (this as any).ncPublish, (this as any).ncControl)
  }
  A2ACore.prototype.stop = function () { stops++; return realStop.call(this) }
  const original = new Error('fixture_attach_denied')
  if (['attach-before', 'attach-after', 'close-error'].includes(mode!)) {
    const attach = A2ACore.prototype.attachUdsAcceptor
    A2ACore.prototype.attachUdsAcceptor = async function (acceptor) {
      if (mode === 'attach-before') throw original
      if (mode === 'close-error') {
        const close = acceptor.close.bind(acceptor)
        acceptor.close = async () => { await close(); throw new Error('fixture_listener_cleanup_denied') }
      }
      await attach.call(this, acceptor)
      throw original
    }
  }
  if (mode === 'uid') process.env.A2A_UDS_EXPECTED_UID = 'invalid'
  if (mode === 'expired-socket' || mode === 'expired-mount' || mode === 'entry-expired') {
    const key = mode === 'expired-mount' ? 'udsSocketMountPath' : 'udsSocketPath'
    const read = A2ACore.prototype[key]
    A2ACore.prototype[key] = async function () {
      const writer = new RedisClient(process.env.REDIS_URL!)
      try { await writer.set(sourceObservationKey('dev'), await readFile(expiredProof!, 'utf8')) } finally { writer.close() }
      return read.call(this)
    }
  }
  let failure: unknown
  try {
    if (mode === 'entry-expired') await coreContainerMain([bootstrap!])
    else {
      const reader = await openCompanionCoreReader(config)
      try { await runA2ACore(mode === 'binding' ? `${config.socket_dir}/wrong.sock` : `${config.socket_dir}/core.sock`, { companionCoreReader: reader }) }
      finally { reader.close() }
    }
  } catch (error) { failure = error }
  assert(failure instanceof Error, 'fixture_expected_startup_failure')
  if (mode!.startsWith('attach') || mode === 'close-error') assert(failure === original, 'fixture_original_error_replaced')
  if (mode!.includes('expired')) assert((failure as Error).message === 'companion_core_projection_unavailable', 'fixture_wrong_source_error')
  assert(captured && !captured.isStarted() && stops > 0, 'fixture_core_cleanup_missing')
  assert(nats.length === 3 && nats.every(connection => connection.isClosed()), 'fixture_nats_cleanup_missing')
  assert(!(captured as any).operationsTimer && !(captured as any).publicTransportTimer && !(captured as any).peerProtocolTimer, 'fixture_timer_cleanup_missing')
  assert(!(captured as any).redis && usedRedis.size > 0 && [...usedRedis].every(client => closedRedis.has(client)), 'fixture_redis_cleanup_missing')
  if (mode !== 'occupied') {
    let exists = false
    try { await lstat(`${config.socket_dir}/core.sock`); exists = true } catch (error: any) { if (error.code !== 'ENOENT') throw error }
    assert(!exists, 'fixture_listener_cleanup_missing')
  }
  if (mode === 'entry-expired') assert(await readLifecycle(config.core_lifecycle) === 'starting', 'fixture_failure_marker_changed')
  process.stdout.write(JSON.stringify({ cleanup_mode: mode, original_error: (failure as Error).message, core_stopped: true,
    nats_closed: true, timers_cleared: true, owned_redis_closed: true, listener_closed: true, marker_preserved: mode === 'entry-expired' }) + '\n')
  throw failure
}
main().catch(error => { console.error(error instanceof Error ? error.message : 'fixture_failure'); process.exitCode = 1 })
