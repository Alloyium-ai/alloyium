import { integrationRecord } from '../../portable/settings.ts'
import { z } from 'zod'
import { epicReadLimitsSchema } from '../taskboard/taskboard_epic_runtime_config.ts'
import { bindDirectRequester, type RuntimeConfigResolver } from './runtime_config_plane.ts'
import { realpathSync } from 'node:fs'
import { assertPublicSigningMount, readPublicSecretFile } from './public_peer_runtime.ts'
import type { PublicLocalStack } from './public_local_stack.ts'
import type { BrainToolsOpts } from '../knowledge/brain_tools.ts'
import type { KaiToolsOpts } from '../knowledge/kai_tools.ts'
import type { ForgejoToolsOpts } from '../forgejo/forgejo_tools.ts'
import type { TaskboardToolsOpts } from '../taskboard/taskboard_tools.ts'

// These names identify the versioned configuration protocol, not deployment defaults.
export const INTEGRATION_CONFIG_KEY = integrationRecord

const httpUrl = z.url().refine((value) => {
  const url = new URL(value)
  return ['http:', 'https:'].includes(url.protocol) && !url.username && !url.password
})
const wsUrl = z.url().refine((value) => {
  const url = new URL(value)
  return ['ws:', 'wss:'].includes(url.protocol) && !url.username && !url.password
})
const scope = z.string().regex(/^[a-zA-Z0-9_.-]+$/)
// JavaScript timer arguments are signed 32-bit milliseconds; this is an API invariant.
const timeoutMs = z.number().int().positive().max(2 ** 31 - 1)
const namespaces = z.array(scope).nonempty()

export const integrationConfigSchema = z.object({
  brain: z.object({
    brainUrl: httpUrl,
    source: scope,
    skillSource: scope,
    environment: scope,
    environments: namespaces,
    readSources: namespaces,
    writeSources: namespaces,
    authority: z.enum(['authoritative', 'verified', 'advisory', 'unverified']),
    timeoutMs,
  }).strict().refine((value) => value.environments.includes(value.environment)
    && value.readSources.includes(value.source) && value.writeSources.includes(value.source)
    && value.readSources.includes(value.skillSource) && value.writeSources.includes(value.skillSource)).nullable(),
  kai: z.object({
    httpUrl: httpUrl.optional(),
    wsUrl: wsUrl.optional(),
    defaultSession: scope,
    httpTimeoutMs: timeoutMs,
    attachTimeoutMs: timeoutMs,
  }).strict().refine((value) => !!value.httpUrl || !!value.wsUrl).nullable(),
  forgejo: z.object({ forgejoUrl: httpUrl, timeoutMs }).strict().nullable(),
  taskboard: z.object({
    taskboardUrl: httpUrl,
    defaultProjectId: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
    timeoutMs,
    gitAllowedOrigins: z.array(httpUrl),
    epicReadLimits: epicReadLimitsSchema.optional(),
  }).strict().nullable(),
}).strict()

export type IntegrationConfiguration = z.infer<typeof integrationConfigSchema>

type IntegrationCredentials = {
  brain: Pick<BrainToolsOpts, 'apiToken' | 'apiTokenFile'>
  kai: Pick<KaiToolsOpts, 'token' | 'tokenPath'>
  forgejo: Pick<ForgejoToolsOpts, 'apiToken' | 'tokenPath'>
  taskboard: Pick<TaskboardToolsOpts, 'apiToken' | 'v2ApiToken'>
}

/** Resolve Vault material only through mounts present when the shared core started. */
export function readPublicIntegrationCredentials<K extends keyof IntegrationConfiguration>(
  service: K,
  environment: Record<string, string>,
  originalVolumes: PublicLocalStack['targets']['full-codex']['services'][string]['volumes'],
): IntegrationCredentials[K] {
  const read = (variable: string): string => {
    const path = environment[variable]
    if (!path) return '' // An absent live reference revokes any legacy startup credential.
    assertPublicSigningMount(path, originalVolumes)
    if (realpathSync(path) !== path) throw new Error('public_local_integration_file_not_physical')
    return readPublicSecretFile(path).toString('utf8').trim()
  }
  // These fields are the integration adapters' credential ABI, not tunable values.
  const readers = {
    brain: () => ({ apiToken: read('BRAIN_API_TOKEN_FILE'), apiTokenFile: '' }),
    kai: () => ({ token: read('KAI_TOKEN_PATH'), tokenPath: '' }),
    forgejo: () => ({ apiToken: read('FORGEJO_TOKEN_PATH'), tokenPath: '' }),
    taskboard: () => ({ apiToken: read('TASKBOARD_API_TOKEN_FILE'), v2ApiToken: read('TASKBOARD_V2_API_TOKEN_FILE') }),
  }
  return readers[service]() as IntegrationCredentials[K]
}

/** Read one authenticated, audited revision. Missing or invalid configuration disables tools. */
export function integrationConfigurationReader(
  resolver: RuntimeConfigResolver | null,
  requesterId: string,
  readCredentials?: <K extends keyof IntegrationConfiguration>(service: K, revision: number | null) => Promise<IntegrationCredentials[K]>,
): <K extends keyof IntegrationConfiguration>(service: K) => Promise<(IntegrationConfiguration[K] & IntegrationCredentials[K]) | null> {
  return async (service) => {
    if (!resolver) return null
    const result = await resolver.config({ requester: bindDirectRequester(requesterId), key: INTEGRATION_CONFIG_KEY })
    if (!result.found || result.stale || result.fallback) return null
    const parsed = integrationConfigSchema.safeParse(result.value)
    if (!parsed.success || !parsed.data[service]) return null
    return { ...parsed.data[service], ...(await readCredentials?.(service, result.effective_revision) ?? {}) } as IntegrationConfiguration[typeof service] & IntegrationCredentials[typeof service]
  }
}
