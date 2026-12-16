import { RedisClient } from 'bun'
import { lstatSync, readFileSync } from 'node:fs'
import { z } from 'zod'
import { runtimeConfigConsumerLockPaths, runtimeConfigResolverFromRedis as createResolver } from './runtime_config_consumer.ts'

// Bootstrap holds only connection identity and Vault-provisioned file references.
const filePath = z.string().startsWith('/')
const token = z.string().regex(/^[a-z0-9][a-z0-9._-]*$/)
const bootstrapSchema = z.object({
  redis_url: z.url().refine((value) => ['redis:', 'rediss:'].includes(new URL(value).protocol)),
  deployment_id: token,
  requester_id: token,
  trust_file: filePath,
  state_file: filePath,
  state_key_file: filePath,
  anchor_file: filePath,
  anchor_key_file: filePath,
}).strict()

type LiveConfigBootstrap = z.infer<typeof bootstrapSchema>

function readBootstrap(path: string): LiveConfigBootstrap {
  const stat = lstatSync(path)
  if (!stat.isFile() || (stat.mode & 0o077) !== 0 || stat.uid !== process.getuid?.()) {
    throw new Error('runtime_config_bootstrap_file_not_private')
  }
  return bootstrapSchema.parse(JSON.parse(readFileSync(path, 'utf8')))
}

/** The consumer environment that the bootstrap file defines. The resolver and boot recovery share it. */
function consumerEnv(bootstrap: LiveConfigBootstrap): Record<string, string> {
  return {
    REDIS_URL: bootstrap.redis_url,
    ALLOYIUM_CONTRACT_REQUIRED: '1',
    ALLOYIUM_DEPLOYMENT_ID: bootstrap.deployment_id,
    RUNTIME_CONFIG_TRUST_FILE: bootstrap.trust_file,
    RUNTIME_CONFIG_CONSUMER_STATE_FILE: bootstrap.state_file,
    RUNTIME_CONFIG_CONSUMER_STATE_KEY_FILE: bootstrap.state_key_file,
    RUNTIME_CONFIG_CONSUMER_ANCHOR_FILE: bootstrap.anchor_file,
    RUNTIME_CONFIG_CONSUMER_ANCHOR_KEY_FILE: bootstrap.anchor_key_file,
  }
}

/**
 * The lock base paths of the consumer that `openLiveConfig(path)` opens. A bootstrap consumer
 * takes its state and anchor paths from the bootstrap file, not from the process environment.
 */
export function liveConfigLockPaths(path: string): string[] {
  return runtimeConfigConsumerLockPaths(consumerEnv(readBootstrap(path)))
}

/** Open an enrolled consumer using its private Vault-issued bootstrap file. */
export function openLiveConfig(path: string, options: { requireLiveSourceObservation?: true } = {}) {
  const bootstrap = readBootstrap(path)
  const redis = new RedisClient(bootstrap.redis_url)
  const resolver = createResolver(redis, consumerEnv(bootstrap), undefined, options)!
  return { resolver, requesterId: bootstrap.requester_id, deploymentId: bootstrap.deployment_id, close: () => redis.close() }
}
