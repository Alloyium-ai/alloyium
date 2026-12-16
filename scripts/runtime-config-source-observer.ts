#!/usr/bin/env bun
import { exitServiceFailure } from '../src/companion/companion_failure.ts'
import { readTunnelSecretFile } from '../src/companion/tunnel_secret_file.ts'

function pause(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise(resolve => {
    const done = () => { clearTimeout(timer); signal.removeEventListener('abort', done); resolve() }
    const timer = setTimeout(done, ms)
    if (signal.aborted) done(); else signal.addEventListener('abort', done, { once: true })
  })
}

export async function sourceObserverMain(args: string[]): Promise<void> {
  if (args.length === 2 && args[0] === '--health') {
    const status = JSON.parse(await readTunnelSecretFile(args[1]!, 4096))
    if (status.schema !== 'alloyium.runtime-config.source-observer-health.v1' || status.healthy !== true
      || !Number.isSafeInteger(status.observed_at_ms) || status.observed_at_ms > Date.now()
      || !Number.isSafeInteger(status.deadline_ms) || status.deadline_ms <= Date.now()) throw new Error('runtime_config_source_unhealthy')
    return
  }
  if (args.length !== 1) throw new Error('runtime_config_source_argument_invalid')
  const { RedisClient, SQL } = await import('bun')
  const { openSourceObserver } = await import('../src/runtime/runtime_config_source_bootstrap.ts')
  const { observeActiveSource, revokeSourceObservation } = await import('../src/runtime/runtime_config_source_observer.ts')
  const { readOnlyActiveSource } = await import('../src/runtime/runtime_config_source_postgres.ts')
  const { loadRuntimeConfigTrust, loadRuntimeConfigProjectionSigner } = await import('../src/runtime/runtime_config_trust.ts')
  const { writeTunnelPrivateFile } = await import('../src/companion/tunnel_shim_config.ts')
  const config = await openSourceObserver(args[0]!)
  const trust = await loadRuntimeConfigTrust(config.trust_file), signer = await loadRuntimeConfigProjectionSigner(config.signing_key_id, config.signing_key_file)
  const redisUrl = await readTunnelSecretFile(config.redis_url_file), database = await readTunnelSecretFile(config.database_url_file)
  const controller = new AbortController(), stop = () => controller.abort()
  process.once('SIGTERM', stop); process.once('SIGINT', stop)
  let lastObservation: number | undefined
  try { while (!controller.signal.aborted) {
    const redis = new RedisClient(redisUrl), cycle = new AbortController()
    const sql = new SQL(database, { tls: { ca: Bun.file(config.database_ca_file), rejectUnauthorized: true }, max: 1,
      connectionTimeout: Math.ceil(config.read_timeout_ms / 1000) })
    const abort = () => cycle.abort(), timer = setTimeout(abort, config.read_timeout_ms)
    controller.signal.addEventListener('abort', abort, { once: true })
    let rejectAbort = () => {}
    try {
      const expired = new Promise<never>((_, reject) => {
        rejectAbort = () => { redis.close(); reject(new Error('runtime_config_source_read_stale')) }
        cycle.signal.addEventListener('abort', rejectAbort, { once: true })
      })
      const result = await Promise.race([observeActiveSource({ deployment: config.deployment_id, redis, signer,
        verifier: trust.projectionVerifier, readTimeoutMs: config.read_timeout_ms, signal: cycle.signal,
        readSource: () => readOnlyActiveSource(sql, config.deployment_id, config.database_role, config.read_timeout_ms) }), expired])
      cycle.signal.throwIfAborted()
      lastObservation = result.observed_at_ms
      if (config.interval_ms >= result.deadline_ms - result.observed_at_ms) throw new Error('runtime_config_source_interval_invalid')
      await writeTunnelPrivateFile(config.health_file, JSON.stringify({ schema: 'alloyium.runtime-config.source-observer-health.v1', healthy: true, ...result }))
    } catch {
      // A failed source read removes only this producer's prior lease. A newer winner survives.
      if (lastObservation !== undefined && !cycle.signal.aborted) await revokeSourceObservation(redis, config.deployment_id, lastObservation).catch(() => {})
      await writeTunnelPrivateFile(config.health_file, JSON.stringify({ schema: 'alloyium.runtime-config.source-observer-health.v1', healthy: false }))
      process.stderr.write('{"event":"runtime_config_source_observation_denied"}\n')
    } finally {
      clearTimeout(timer); controller.signal.removeEventListener('abort', abort); cycle.signal.removeEventListener('abort', rejectAbort)
      cycle.abort(); redis.close(); await sql.close({ timeout: 1 }).catch(() => {})
    }
    await pause(config.interval_ms, controller.signal)
  } } finally { process.off('SIGTERM', stop); process.off('SIGINT', stop) }
}
if (import.meta.main) sourceObserverMain(process.argv.slice(2)).catch(error => exitServiceFailure(error, 'runtime_config_source_observer_failed'))
