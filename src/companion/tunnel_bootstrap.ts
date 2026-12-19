import type { RedisClient } from 'bun'
import { createResilientRedis } from '../transport/redis_client.ts'
import { z } from 'zod'
import { RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { withCompanionAnchorLock } from './companion_anchor_lock.ts'
import { FileProjectionConsumerStateStore } from '../runtime/runtime_config_consumer.ts'
import { RedisRuntimeConfigProvider } from '../runtime/runtime_config_projection.ts'
import { FileRuntimeConfigProjectionVerifier } from '../runtime/runtime_config_trust.ts'
import { readTunnelSecretFile } from './tunnel_secret_file.ts'
import { DEPLOYMENT_DEFINITIONS, LOCAL_COMPANION } from '../../deployment_contract.ts'

// Bootstrap contains only the config-store connection/namespace, enrolled
// subject and secret-file references. It is not an operational policy document.
const file = z.string().refine(value => value.startsWith('/') && !/[\0\r\n]/.test(value)
  && !value.includes('//') && !value.split('/').some(part => part === '.' || part === '..'))
export const tunnelBootstrapSchema = z.strictObject({
  schema: z.literal('alloyium.mcp.tunnel.bootstrap.v1'),
  redis_url: z.string().refine(value => { try { return ['redis:', 'rediss:'].includes(new URL(value).protocol) } catch { return false } }),
  deployment_id: z.string().regex(/^[a-z0-9][a-z0-9._-]{0,127}$/),
  subject: z.string().regex(/^[a-z0-9-]{1,64}$/),
  capsule_file: file.optional(),
  source_observation_required: z.literal(true).optional(),
  trust_file: file, state_file: file, state_key_file: file, anchor_file: file, anchor_key_file: file,
})

/** Load an already enrolled consumer from a protected package bootstrap secret. */
export async function openTunnelBootstrap(path: string, injected?: { redis: RedisClient; expectedUrl: string }, options: { requireLiveSourceObservation?: true } = {}): Promise<{
  subject: string; capsuleFile?: string; redis: RedisClient; resolver: RuntimeConfigResolver; adminVerifier: FileRuntimeConfigProjectionVerifier;
}> {
  let bootstrap: z.infer<typeof tunnelBootstrapSchema>
  try { bootstrap = tunnelBootstrapSchema.parse(JSON.parse(await readTunnelSecretFile(path))) } catch { throw new Error('tunnel_bootstrap_invalid') }
  return openTunnelBootstrapValue(bootstrap, injected, options)
}

/** Open a validated bootstrap value without a generated intermediate file. */
export async function openTunnelBootstrapValue(value: unknown, injected?: { redis: RedisClient; expectedUrl: string }, options: { requireLiveSourceObservation?: true } = {}) {
  let bootstrap: z.infer<typeof tunnelBootstrapSchema>
  try { bootstrap = tunnelBootstrapSchema.parse(value) } catch { throw new Error('tunnel_bootstrap_invalid') }
  // Reject a misplaced bootstrap before opening a connection, including in the
  // stdio process, which opens its own projection consumer without a core.
  if (LOCAL_COMPANION && (bootstrap.deployment_id !== 'dev' || bootstrap.redis_url !== DEPLOYMENT_DEFINITIONS.dev.redisUrl)) {
    throw new Error('tunnel_bootstrap_bus_mismatch')
  }
  if (injected && new URL(bootstrap.redis_url).href !== new URL(injected.expectedUrl).href) throw new Error('tunnel_bootstrap_bus_mismatch')
  const redis = injected?.redis ?? createResilientRedis(bootstrap.redis_url, { label: 'tunnel-policy' })
  const state = new FileProjectionConsumerStateStore(bootstrap.state_file, bootstrap.state_key_file, {
    anchorPath: bootstrap.anchor_file, anchorKeyPath: bootstrap.anchor_key_file, allowBootstrap: false,
    ...(LOCAL_COMPANION ? { withAnchorLock: withCompanionAnchorLock } : {}),
  })
  const resolver = new RuntimeConfigResolver(new RedisRuntimeConfigProvider(redis, bootstrap.deployment_id,
    new FileRuntimeConfigProjectionVerifier(bootstrap.trust_file, 'projection_writers'), state), { requireLiveSourceObservation: options.requireLiveSourceObservation === true || bootstrap.source_observation_required === true })
  return { subject: bootstrap.subject, capsuleFile: bootstrap.capsule_file, redis, resolver, adminVerifier: new FileRuntimeConfigProjectionVerifier(bootstrap.trust_file, 'admin_issuers') }
}
