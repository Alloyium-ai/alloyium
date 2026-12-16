import { createHash } from 'node:crypto'
import { z } from 'zod'
import { RESEARCH_CODEX_PEER_ID } from './research_reviewer_peers.ts'
import { bindDirectRequester, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'
import { materializeDeploymentEnv } from '../../deployment_contract.ts'

export const RESEARCH_CODEX_DEPLOYMENT_KEY = 'quant-research.codex.deployment.v1'
const id = z.string().regex(/^[a-z][a-z0-9-]{1,63}$/)
const part = z.string().regex(/^[A-Za-z0-9._-]{1,64}$/).refine(value => value !== '.' && value !== '..')
const repository = z.string().regex(/^[a-z0-9.-]+(?::[0-9]+)?\/[a-z0-9_./-]+$/).refine(value => !value.split('/').some(part => part === '.' || part === '..'))
const imagePattern = /^[a-z0-9.-]+(?::[0-9]+)?\/[a-z0-9_./-]+@sha256:[a-f0-9]{64}$/
const schema = z.object({ enabled: z.literal(true), peerId: z.literal(RESEARCH_CODEX_PEER_ID), environment: z.literal('dev'),
  project: id, registryHost: z.string().min(1), runtimeRepository: repository, coreRepository: repository,
  directoryParts: z.array(part).min(1).max(16), hostId: id, network: z.string().regex(/^[a-zA-Z0-9][a-zA-Z0-9_.-]{1,63}$/),
  uid: z.number().int().min(1).max(65535), gid: z.number().int().min(1).max(65535),
  coreEnvironment: z.record(z.string(), z.string()), runtimeEnvironment: z.record(z.string(), z.string()),
  volumes: z.object({ runtime: id, core: id, socket: id, requests: id, receipts: id }).strict(),
  resources: z.object({ cpus: z.number().min(0.25).max(4), memoryBytes: z.number().int().min(268435456).max(8589934592),
    pids: z.number().int().min(32).max(512), stopSeconds: z.number().int().min(1).max(300) }).strict(),
}).strict().refine(value => new Set(Object.values(value.volumes)).size === 5
  && Object.values(value.volumes).every(name => name.startsWith(value.peerId + '-')), 'research_codex_private_volumes_required')

function deploymentPaths(parts: string[]) {
  const directory = '/' + parts.join('/')
  return { coreConfig: directory + '/core/config', coreFiles: directory + '/core/files',
    runtimeConfig: directory + '/runtime/config', runtimeFiles: directory + '/runtime/files' }
}
/** Export exact signed deployment inputs. Audit provenance supplies the source revision. */
export async function researchCodexDeployment(resolver: RuntimeConfigResolver, requester: string) {
  const result = await resolver.verifiedConfig({ requester: bindDirectRequester(requester), key: RESEARCH_CODEX_DEPLOYMENT_KEY,
    target: RESEARCH_CODEX_PEER_ID, signal: AbortSignal.timeout(5000), deadlineRequired: true })
  const source = new RegExp(`^forgejo://sample-owner/alloyium@([a-f0-9]{40})#peer=${RESEARCH_CODEX_PEER_ID}$`)
    .exec(result.entry_provenance?.source_ref ?? '')
  if (!result.found || result.stale || result.fallback || result.wildcard_match || result.source !== 'redis' || !result.publication || !source) throw new Error('research_codex_deployment_authority')
  const c = schema.parse(result.value)
  const image = (repo: string, key: string) => {
    const hash = result.artifact_digests?.[key]
    if (repo.split('/')[0] !== c.registryHost || !hash || !/^[a-f0-9]{64}$/.test(hash)) throw new Error('research_codex_deployment_image')
    return repo + '@sha256:' + hash
  }
  const config = { ...c, ...deploymentPaths(c.directoryParts), revision: source[1]!,
    runtimeImage: image(c.runtimeRepository, 'quant-codex-runtime-image'), coreImage: image(c.coreRepository, 'quant-codex-core-image') }
  return { source: 'database', revision: result.effective_revision, actor: result.publication.actor_id, reason: result.publication.reason,
    sha256: createHash('sha256').update(JSON.stringify(config)).digest('hex'), config }
}

function validateExpanded(c: Awaited<ReturnType<typeof researchCodexDeployment>>['config']) {
  const { coreConfig, coreFiles, runtimeConfig, runtimeFiles, runtimeImage, coreImage, revision, ...input } = c
  schema.parse(input)
  const paths = deploymentPaths(c.directoryParts)
  if (Object.keys(paths).some(key => c[key as keyof typeof paths] !== paths[key as keyof typeof paths])
    || !/^[a-f0-9]{40}$/.test(revision) || !imagePattern.test(runtimeImage) || !imagePattern.test(coreImage)
    || runtimeImage.split('@')[0] !== c.runtimeRepository || coreImage.split('@')[0] !== c.coreRepository
    || c.runtimeRepository.split('/')[0] !== c.registryHost || c.coreRepository.split('/')[0] !== c.registryHost) throw new Error('research_codex_deployment_binding')
}
function validateEnvironments(c: Awaited<ReturnType<typeof researchCodexDeployment>>['config']) {
  for (const environment of [c.coreEnvironment, c.runtimeEnvironment]) {
    for (const [key, value] of Object.entries(environment)) {
      if (!/^(?:A2A_[A-Z0-9_]+|ALLOYIUM_[A-Z0-9_]+|RUNTIME_CONFIG_[A-Z0-9_]+|CODEX_[A-Z0-9_]+|REDIS_URL|NATS_URL|HOME|CHANNELS)$/.test(key)
        || /(?:TOKEN|PASSWORD|SECRET)$/.test(key) || /[\r\n\0]/.test(value)) throw new Error('research_codex_bootstrap_invalid')
      if (key.endsWith('_URL')) { const url = new URL(value); if (url.username || url.password) throw new Error('research_codex_bootstrap_secret') }
    }
    if (environment.ALLOYIUM_CONTRACT_REQUIRED !== '1' || environment.ALLOYIUM_DEPLOYMENT_ID !== 'dev'
      || environment.ALLOYIUM_HOST_ID !== c.hostId || environment.ALLOYIUM_BUS_ID !== 'sample-bus-v1'
      || environment.A2A_DEV_NO_AUTH) throw new Error('research_codex_dev_contract_required')
  }
  if (c.coreEnvironment.A2A_RESEARCH_PEER_ID !== c.peerId || !c.coreEnvironment.A2A_RESEARCH_CORE_BOOTSTRAP_FILE
    || c.coreEnvironment.RUNTIME_CONFIG_BOOTSTRAP_FILE || c.runtimeEnvironment.A2A_AGENT_ID !== c.peerId
    || !c.runtimeEnvironment.A2A_RESEARCH_CODEX_BOOTSTRAP_FILE || c.runtimeEnvironment.CODEX_HOME !== '/state/codex'
    || c.runtimeEnvironment.CODEX_LOCAL_MODEL_ID || c.runtimeEnvironment.A2A_LOCAL_MODEL_ROUTING_ENABLED) throw new Error('research_codex_bootstrap_identity')
}
/** Docker supervises the separate peer. All one-shot and application containers have bounded resources. */
export function researchCodexCompose(projection: Awaited<ReturnType<typeof researchCodexDeployment>>) {
  const c = projection.config
  if (projection.source !== 'database' || projection.sha256 !== createHash('sha256').update(JSON.stringify(c)).digest('hex')) throw new Error('research_codex_deployment_audit')
  validateExpanded(c); validateEnvironments(c)
  const environment = (value: Record<string, string>) => ({ ...value, ...materializeDeploymentEnv(value, { deploymentId: 'dev', hostId: c.hostId }), TMPDIR: '/run/scratch' })
  const resources = { cpus: c.resources.cpus, mem_limit: c.resources.memoryBytes, memswap_limit: c.resources.memoryBytes,
    pids_limit: c.resources.pids, stop_grace_period: c.resources.stopSeconds + 's' }
  const common = { user: `${c.uid}:${c.gid}`, init: true, restart: 'unless-stopped', read_only: true, cap_drop: ['ALL'],
    security_opt: ['no-new-privileges:true'], ...resources,
    tmpfs: ['/run/scratch:rw,noexec,nosuid,size=64m,mode=1777'], networks: ['dev'],
    logging: { driver: 'json-file', options: { 'max-size': '10m', 'max-file': '2' } } }
  return { name: c.project, services: {
    initialize: { image: c.runtimeImage, user: '0:0', read_only: true, cap_drop: ['ALL'], cap_add: ['CHOWN', 'FOWNER'], ...resources,
      security_opt: ['no-new-privileges:true'], network_mode: 'none', restart: 'no', entrypoint: ['bun'],
      command: ['scripts/initialize-research-codex.ts', String(c.uid), String(c.gid)],
      volumes: ['runtime:/runtime', 'core:/core', 'socket:/socket', 'requests:/requests', 'receipts:/receipts'] },
    login: { ...common, image: c.runtimeImage, restart: 'no', profiles: ['login'], entrypoint: ['codex'], command: ['login', '--device-auth'],
      environment: { HOME: '/state', CODEX_HOME: c.runtimeEnvironment.CODEX_HOME!, TMPDIR: '/run/scratch' }, volumes: ['runtime:/state'],
      depends_on: { initialize: { condition: 'service_completed_successfully' } } },
    core: { ...common, image: c.coreImage, entrypoint: ['bun'], command: ['a2a_core.ts'],
      environment: { ...environment(c.coreEnvironment), A2A_CORE_SIGNING_KEY: '/run/secrets/core-signing-key', A2A_INBOX_DB: '/state/a2a-inbox.sqlite3' },
      depends_on: { initialize: { condition: 'service_completed_successfully' } },
      volumes: ['socket:/run/a2a-core', 'core:/state', 'requests:/reviewer/requests', 'receipts:/reviewer/receipts:ro', c.coreConfig + ':/run/config:ro', c.coreFiles + ':/run/secrets:ro'] },
    reviewer: { ...common, image: c.runtimeImage, entrypoint: ['bun'], command: ['src/research/quant_research_codex.ts'],
      environment: { ...environment(c.runtimeEnvironment), A2A_SIGNING_KEY: '/run/secrets/peer-signing-key', A2A_CORE_SOCK: '/run/a2a-core/core.sock' },
      healthcheck: { test: ['CMD', 'bun', 'scripts/research-codex-health.ts'], interval: '10s', timeout: '2s', retries: 3, start_period: '120s' },
      depends_on: { core: { condition: 'service_started' }, initialize: { condition: 'service_completed_successfully' } },
      volumes: ['socket:/run/a2a-core:ro', 'runtime:/state', c.runtimeConfig + ':/run/config:ro', c.runtimeFiles + ':/run/secrets:ro'],
      labels: { 'ai.alloyium.peer': c.peerId, 'ai.alloyium.revision': c.revision, 'ai.alloyium.environment': 'dev' } },
  }, volumes: Object.fromEntries(Object.entries(c.volumes).map(([key, name]) => [key, { name, external: true }])),
    networks: { dev: { external: true, name: c.network } } }
}
