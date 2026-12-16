import { A2ACore } from '../a2a_core.ts'
import { A2AChannel } from '../src/transport/a2a-channel.ts'
import type { CompanionCoreReader } from '../src/companion/companion_core_runtime_config.ts'
import { DEPLOYMENT_DEFINITIONS } from '../deployment_contract.ts'
import type { RedisClient } from 'bun'

const assert = (value: unknown, code: string) => { if (!value) throw new Error(code) }

/** A view of `client` that reports each `get` and forwards every other member to the client itself. */
export function countingRedisView(client: RedisClient, onGet: () => void): RedisClient {
  return new Proxy(client, {
    get(target, prop) {
      if (prop === 'get') return (...args: Parameters<RedisClient['get']>) => { onGet(); return target.get(...args) }
      const value = Reflect.get(target, prop)
      return typeof value === 'function' ? value.bind(target) : value
    },
  })
}

/** The caller verifies the network-none topology before creating any fixture connection. */
export async function checkDedicatedDirectAdmission(reader: CompanionCoreReader, redis: RedisClient,
  signingKeyPath: string, renew: () => Promise<void>, expire: () => Promise<void>, remove: () => Promise<void>): Promise<void> {
  const core = new A2ACore({ companionCoreReader: reader })
  let starts = 0, optionBuilds = 0, redisReads = 0, injections = 0, denials = 0
  const realStart = A2AChannel.prototype.start
  const realBuild = core.buildSessionOpts.bind(core)
  A2AChannel.prototype.start = async function () { starts++; return realStart.call(this) }
  core.buildSessionOpts = (...args) => { optionBuilds++; return realBuild(...args) }
  const inject = async () => { injections++ }
  let restoreRedis = () => {}
  try {
    await core.start()
    // The core's resilient Redis client refuses property assignment (ticket 13093), so count its
    // reads through a forwarding view for this check only; the finally block restores the client.
    const ownRedis = (core as any).redis as RedisClient
    ;(core as any).redis = countingRedisView(ownRedis, () => { redisReads++ })
    restoreRedis = () => { (core as any).redis = ownRedis }
    const manager = await (core as any).nc.jetstreamManager()
    const consumersBefore = (await manager.streams.info(DEPLOYMENT_DEFINITIONS.dev.namespace.A2A_STREAM)).state.consumer_count
    assert(Number.isInteger(consumersBefore), 'fixture_stream_consumer_state_required')
    for (const [state, change] of [['valid', renew], ['expired', expire], ['missing', remove]] as const) {
      await change()
      let sourceDenied = false
      try { await reader.read() } catch { sourceDenied = true }
      assert(sourceDenied === (state !== 'valid'), 'fixture_direct_source_state')
      for (const identity of [reader.peerId, 'fixture-direct-foreign']) {
        for (const toolOnly of [false, true]) {
          const opts = { toolOnly, signingKeyPath, allowedAgentIds: [identity], inboxDbPath: '/fixture-output/forbidden-inbox.sqlite3' }
          for (const route of ['public', 'internal']) {
            const result = route === 'public' ? await core.addSession(identity, inject, opts)
              : await (core as any)._doAddSession(identity, inject, opts)
            assert(result.ok === false && result.error === 'session_start_failed', 'fixture_direct_admission_allowed')
            denials++
            assert(core.sessionCount() === 0 && (core as any).inflightAdds.size === 0, 'fixture_direct_session_side_effect')
            assert(starts === 0 && optionBuilds === 0 && redisReads === 0 && injections === 0, 'fixture_direct_channel_side_effect')
          }
        }
      }
      assert(!await redis.get(`${DEPLOYMENT_DEFINITIONS.dev.namespace.A2A_PRESENCE_KEY_PREFIX}${reader.peerId}`), 'fixture_direct_peer_presence')
      assert(!await redis.get(`${DEPLOYMENT_DEFINITIONS.dev.namespace.A2A_PRESENCE_KEY_PREFIX}fixture-direct-foreign`), 'fixture_direct_foreign_presence')
      assert(!await Bun.file('/fixture-output/forbidden-inbox.sqlite3').exists(), 'fixture_direct_inbox_created')
      assert((await manager.streams.info(DEPLOYMENT_DEFINITIONS.dev.namespace.A2A_STREAM)).state.consumer_count === consumersBefore,
        'fixture_direct_subscription_created')
    }
    assert(denials === 24 && core.isStarted(), 'fixture_direct_matrix_incomplete')
    process.stdout.write(JSON.stringify({ dedicated_direct_denials: denials, valid_expired_missing_source: true, bound_foreign: true,
      tool_only_and_ordinary: true, no_channel_publisher_subscription_presence_inbox_session: true }) + '\n')
  } finally {
    A2AChannel.prototype.start = realStart
    restoreRedis()
    await core.stop()
    reader.close()
    await renew()
  }
}
