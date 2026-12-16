#!/usr/bin/env bun
// Managed gateway entrypoint: authenticate the DB-origin startup snapshot before
// importing any gateway/model/profile module that binds settings at evaluation time.
import { RedisClient } from 'bun'
import { recoverEndedIncarnationLocks, runtimeConfigConsumerLockPaths, runtimeConfigResolverFromRedis } from './src/runtime/runtime_config_consumer.ts'
import { loadCodexStartupConfig, requiresCodexStartupConfig } from './src/codex/codex_startup_config.ts'
import { readRuntimeConfigUrlFile } from './src/runtime/runtime_config_connection_urls.ts'

/** Default bootstrap Redis deadline (milliseconds) for the signed startup read. */
export const CODEX_STARTUP_REDIS_TIMEOUT_DEFAULT_MS = 5000
/** Validated range for the bootstrap Redis deadlines (milliseconds). */
export const CODEX_STARTUP_REDIS_TIMEOUT_BOUNDS = Object.freeze({ min: 100, max: 300000 })

function startupRedisTimeout(raw: string | undefined): number {
  if (raw === undefined || raw === '') return CODEX_STARTUP_REDIS_TIMEOUT_DEFAULT_MS
  const value = /^[1-9][0-9]*$/.test(raw) ? Number(raw) : Number.NaN
  if (!Number.isSafeInteger(value) || value < CODEX_STARTUP_REDIS_TIMEOUT_BOUNDS.min || value > CODEX_STARTUP_REDIS_TIMEOUT_BOUNDS.max) {
    throw new Error('codex_startup_redis_timeout_invalid')
  }
  return value
}

/**
 * Redis client options for the one-shot signed startup read. The deadlines are bootstrap
 * settings: boot needs them before any signed snapshot exists, so the live plane cannot
 * supply them. `CODEX_STARTUP_REDIS_CONNECT_TIMEOUT_MS` and `CODEX_STARTUP_REDIS_IDLE_TIMEOUT_MS`
 * accept whole milliseconds in CODEX_STARTUP_REDIS_TIMEOUT_BOUNDS; unset uses the default.
 */
export function codexStartupRedisOptions(env: Record<string, string | undefined> = process.env) {
  return { connectionTimeout: startupRedisTimeout(env.CODEX_STARTUP_REDIS_CONNECT_TIMEOUT_MS),
    idleTimeout: startupRedisTimeout(env.CODEX_STARTUP_REDIS_IDLE_TIMEOUT_MS),
    autoReconnect: false, maxRetries: 0, enableOfflineQueue: false }
}

// Operator repairs reuse the gateway's enrolled durable consumer context. They
// do not create a second consumer or import gateway/model/profile bindings.
export async function loadCodexStartupFromRedis(
  redis: Parameters<typeof runtimeConfigResolverFromRedis>[0],
  env: Record<string, string | undefined> = process.env,
) {
  return loadCodexStartupConfig(runtimeConfigResolverFromRedis(redis,
    { ...env, ALLOYIUM_CONTRACT_REQUIRED: '1' }), env)
}

type StartupRedis = Parameters<typeof runtimeConfigResolverFromRedis>[0] & { connect(): Promise<unknown>; close(): void }

/**
 * Remove runtime-config locks that the previous incarnation of this container left when it
 * exited mid-read. This runs first, before any config read or child process.
 */
export async function recoverStartupLocks(
  env: Record<string, string | undefined> = process.env,
  recover: typeof recoverEndedIncarnationLocks = recoverEndedIncarnationLocks,
  report: (line: string) => void = (line) => console.error(line),
): Promise<number> {
  const recovered = await recover(runtimeConfigConsumerLockPaths(env))
  for (const entry of recovered) report(JSON.stringify({ event: 'runtime_config_lock_recovered', ...entry }))
  return recovered.length
}

export async function bootCodexGateway(importGateway = () => import('./codex_gateway.ts'),
  argv: readonly string[] = process.argv.slice(2),
  createRedis: (url: string, options: ReturnType<typeof codexStartupRedisOptions>) => StartupRedis = (url, options) => new RedisClient(url, options),
  recoverLocks: () => Promise<unknown> = () => recoverStartupLocks()) {
  await recoverLocks()
  if (requiresCodexStartupConfig(process.env)) {
    const options = codexStartupRedisOptions(process.env)
    const redisUrl = process.env.REDIS_URL_FILE
      ? readRuntimeConfigUrlFile(process.env.REDIS_URL_FILE, 'redis') : process.env.REDIS_URL
    if (!redisUrl) throw new Error('codex_startup_redis_bootstrap_required')
    const redis = createRedis(redisUrl, options)
    try {
      // Attempt a bounded connection first. Provider.get sees a failure immediately
      // when offline and restores the verified durable last-good projection.
      await redis.connect().catch(() => {})
      const receipt = await loadCodexStartupFromRedis(redis)
      console.error(JSON.stringify(receipt))
    } finally { redis.close() }
    // A URL file is a bootstrap credential input; the gateway's existing Redis
    // clients need the securely-read endpoint too. Never print it or place it in argv.
    process.env.REDIS_URL = redisUrl
  }
  if (!process.env.CODEX_LOCAL_MODEL_ID) {
    const selection = Bun.spawn(['bun', `${import.meta.dir}/scripts/select-local-model.ts`, '--json'], {
      env: process.env, stdout: 'pipe', stderr: 'inherit',
    })
    const output = await new Response(selection.stdout).text()
    if (await selection.exited !== 0) throw new Error('codex_startup_local_model_selection_failed')
    const values = JSON.parse(output)
    if (!values || typeof values !== 'object' || Array.isArray(values)
      || Object.entries(values).some(([key, value]) => !/^(?:CODEX_LOCAL_MODEL_[A-Z_]+|CODEX_GW_(?:MODEL|REQUESTED_MODEL|EFFECTIVE_MODEL)|A2A_LOCAL_MODEL_ROUTING_ENABLED)$/.test(key) || typeof value !== 'string')) {
      throw new Error('codex_startup_local_model_selection_invalid')
    }
    Object.assign(process.env, values)
  }
  const gateway = await importGateway()
  await gateway.runCodexGatewayMain(() => gateway.codexGatewayEntrypoint(argv))
}

if (import.meta.main) {
  try { await bootCodexGateway() } catch (error) {
    const detail = error instanceof Error && /^codex_startup_[a-z_]+(?::[A-Z0-9_]+)?$/.test(error.message)
      ? error.message : 'codex_startup_failed'
    console.error(`${detail}: signed store-mode startup configuration and bootstrap contract are required`)
    process.exit(1)
  }
}
