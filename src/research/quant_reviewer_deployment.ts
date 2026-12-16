import { materializeDeploymentEnv } from '../../deployment_contract.ts'
import { createHash } from 'node:crypto'
import { normalize } from 'node:path'
import { bindDirectRequester, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'

export const REVIEWER_DEPLOYMENT_KEY = 'quant-reviewer.deployment.v1'
/**
 * The core's state volume is mounted at this container path (the quant-reviewer compose contract,
 * like `/run/secrets/core-signing-key`). The core inbox root lives on it, so the per-agent inboxes
 * survive a container replacement.
 */
export const REVIEWER_CORE_STATE_DIR = '/state'

/**
 * The core inbox root (A2A_CORE_INBOX_ROOT, ticket 12336). Without it the merged core falls back to
 * `$XDG_STATE_HOME`/home inside the container, and a session with legacy rows in A2A_INBOX_DB is
 * refused with agent_inbox_migration_required. A signed row may name a root, but only below the
 * state volume. The legacy rows move with the offline tool (scripts/migrate-agent-inbox.ts --offline).
 */
export function reviewerCoreInboxRoot(input: Record<string, string>): string {
  const root = input.A2A_CORE_INBOX_ROOT?.trim() || `${REVIEWER_CORE_STATE_DIR}/inboxes`
  if (!root.startsWith(`${REVIEWER_CORE_STATE_DIR}/`) || normalize(root) !== root || root.split('/').includes('..')) {
    throw new Error('reviewer_core_inbox_root_invalid')
  }
  return root
}

/** Expand reviewed namespace constants without adding secret-shaped names to the shared snapshot. */
export function reviewerCoreBootstrap(input: Record<string, string>) {
  for (const key of ['ALLOYIUM_DEPLOYMENT_ID', 'ALLOYIUM_BUS_ID', 'ALLOYIUM_HOST_ID', 'NATS_URL', 'REDIS_URL',
    'A2A_CORE_AGENT_ID', 'A2A_RESEARCH_CORE_BOOTSTRAP_FILE']) {
    if (typeof input?.[key] !== 'string' || !input[key]!.trim()) throw new Error('reviewer_core_identity_required')
  }
  if (input.ALLOYIUM_CONTRACT_REQUIRED !== '1') throw new Error('reviewer_managed_contract_required')
  const expanded = { ...input, ...materializeDeploymentEnv(input, { deploymentId: 'dev', hostId: input.ALLOYIUM_HOST_ID }) }
  delete expanded.REDIS_HOST; delete expanded.REDIS_PORT
  return { ...expanded, A2A_CORE_SIGNING_KEY: '/run/secrets/core-signing-key', A2A_CORE_INBOX_ROOT: reviewerCoreInboxRoot(input) }
}
/** Export an audited deployment from exact signed DB inputs and the existing publication artifact map. */
export async function readReviewerDeployment(resolver: RuntimeConfigResolver, subject: string) {
  if (subject !== 'quant-reviewer-publisher') throw new Error('reviewer_deployment_identity')
  const result = await resolver.verifiedConfig({ requester: bindDirectRequester(subject), key: REVIEWER_DEPLOYMENT_KEY,
    target: 'quant-research-agent', signal: AbortSignal.timeout(5000), deadlineRequired: true })
  const c = result.value as any
  const source = /^forgejo:\/\/example-team\/example-agent@([a-f0-9]{40})#profile=([a-f0-9]{40})$/.exec(result.entry_provenance?.source_ref ?? '')
  if (!result.found || result.stale || result.fallback || result.wildcard_match || result.source !== 'redis' || !result.publication
    || !source || c?.schema !== 'alloyium.quant-reviewer.deployment.v1' || c.environment !== 'dev' || c.peerId !== 'quant-research-agent') throw new Error('reviewer_deployment_authority')
  const { runtimeRepository, coreRepository, bridgeStore, directoryParts, publisherSources, ...inputs } = c
  const path = (parts: unknown) => {
    if (!Array.isArray(parts) || parts.length < 1 || parts.length > 16 || parts.some(part => typeof part !== 'string'
      || !/^[A-Za-z0-9._-]{1,64}$/.test(part) || part === '.' || part === '..')) throw new Error('reviewer_deployment_path')
    return '/' + parts.join('/')
  }
  const directory = path(directoryParts)
  for (const repository of [runtimeRepository, coreRepository]) {
    if (typeof repository !== 'string' || !/^[a-z0-9.-]+(?::[0-9]+)?\/[a-z0-9_./-]+$/.test(repository)
      || repository.split('/')[0] !== c.registryHost || repository.split('/').some(part => part === '.' || part === '..')) throw new Error('reviewer_deployment_repository')
  }
  const image = (name: string) => {
    const digest = result.artifact_digests?.[name]
    if (!digest || !/^[a-f0-9]{64}$/.test(digest)) throw new Error('reviewer_deployment_image')
    return digest
  }
  const redis = new URL(bridgeStore?.address)
  if (!['redis:', 'rediss:'].includes(redis.protocol) || redis.username || redis.password || redis.search || redis.hash
    || bridgeStore.key !== 'alloyium:pi-a2a:config:quant-research-agent') throw new Error('reviewer_deployment_bridge')
  for (const [parameter, field] of [['timeout_ms', 'timeoutMs'], ['max_bytes', 'maxBytes'], ['reconnect_ms', 'reconnectMs']]) {
    const value = bridgeStore[field!]
    if (!Number.isSafeInteger(value) || value < 1 || value > 2 ** 31 - 1) throw new Error('reviewer_deployment_bridge_bounds')
    redis.searchParams.set(parameter!, String(value))
  }
  redis.searchParams.set('key', bridgeStore.key)
  const config = { ...inputs, coreConfig: directory + '/core/config', coreSecrets: directory + '/core/secrets',
    publisherConfig: directory + '/publisher/config', publisherSecrets: directory + '/publisher/secrets',
    runtimeConfig: directory + '/runtime/config', runtimeSecrets: directory + '/runtime/secrets',
    publisherSources: (publisherSources ?? []).map((item: any) => ({ source: path(item.parts), target: item.target })), runtimeImage: runtimeRepository + '@sha256:' + image('quant-reviewer-runtime-image'),
    coreImage: coreRepository + '@sha256:' + image('quant-reviewer-core-image'), runtimeRevision: source[1], coreRevision: source[2],
    bridgeRedisUrl: redis.href, coreBootstrap: reviewerCoreBootstrap(c.coreBootstrap) }
  return { source: 'database', revision: result.effective_revision, actor: result.publication.actor_id, reason: result.publication.reason,
    sha256: createHash('sha256').update(JSON.stringify(config)).digest('hex'), config }
}
