import { z } from 'zod'
import { sourceObserverMountPaths, verifySourceObserverRuntimeMounts, readSourceObserverCa } from './runtime_config_source_paths.ts'
import { hostname } from 'node:os'
import { absolutePath, safePath, sourceSha } from '../companion/companion_package.ts'
import { readTunnelSecretFile } from '../companion/tunnel_secret_file.ts'
import { canonicalAlloyiumHostId, DEPLOYMENT_DEFINITIONS } from '../../deployment_contract.ts'

const file = absolutePath.refine(value => !value.startsWith('/opt/') && !value.startsWith('/tmp/'))
const positive = z.number().int().positive().max(2_147_483_647)
export const sourceObserverBootstrapSchema = z.strictObject({ schema: z.literal('alloyium.runtime-config.source-observer-bootstrap.v1'),
  source_sha: sourceSha, deployment_id: z.literal('dev'), host_id: z.literal('nodeb'),
  database_role: z.literal('alloyium_runtime_config_dev_reader_login'), database_url_file: file, database_ca_file: file,
  redis_url_file: file, trust_file: file, signing_key_file: file, signing_key_id: z.string().regex(/^[a-z0-9][a-z0-9._-]{0,127}$/),
  health_file: file, temp_dir: file, interval_ms: positive.max(60_000), read_timeout_ms: positive.max(10_000),
  user_id: positive, group_id: positive, cpus: z.number().positive().max(2), memory_bytes: z.number().int().positive().max(1_073_741_824), pids_limit: positive.max(128),
}).refine(value => value.read_timeout_ms < value.interval_ms).superRefine((value, context) => {
  try { sourceObserverMountPaths(value) } catch { context.addIssue({ code: 'custom', message: 'runtime_config_source_role_mount' }) }
})
export type SourceObserverBootstrap = z.infer<typeof sourceObserverBootstrapSchema>

/** Private read-only custody and a verified source image select the standing observer. */
export async function openSourceObserver(file: string, env = process.env): Promise<SourceObserverBootstrap> {
  await safePath(file)
  const config = sourceObserverBootstrapSchema.parse(JSON.parse(await readTunnelSecretFile(file)))
  sourceObserverMountPaths(config, file)
  if (config.source_sha !== env.COMPANION_SOURCE_SHA || config.host_id !== canonicalAlloyiumHostId(hostname())
    || config.user_id !== process.getuid?.() || config.group_id !== process.getgid?.()) throw new Error('runtime_config_source_bootstrap_binding')
  await verifySourceObserverRuntimeMounts(config, file)
  await readSourceObserverCa(config.database_ca_file, config.user_id)
  const database = new URL(await readTunnelSecretFile(config.database_url_file))
  if (!['postgres:', 'postgresql:'].includes(database.protocol) || database.username !== config.database_role
    || database.searchParams.get('sslmode') !== 'verify-full') throw new Error('runtime_config_source_database_binding')
  const redis = new URL(await readTunnelSecretFile(config.redis_url_file))
  if (`${redis.protocol}//${redis.hostname}:${redis.port}` !== DEPLOYMENT_DEFINITIONS.dev.redisUrl
    || redis.username || redis.password) throw new Error('runtime_config_source_bus_binding')
  return config
}
