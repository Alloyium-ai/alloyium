#!/usr/bin/env bun
import { busNamespace, mounts } from './portable/settings.ts'
import { portalLaunchWorkspace } from './src/portal/portal_agent_launch.ts'
import { runtimePmContracts, exactPmIdentity, type PmContract } from './src/agents/pm_runtime_config.ts'
import { PolicyFileSource, runtimeRolePolicy, runtimeStandingPatterns, standingPatternMatches } from './src/access/access_policy_config.ts'
import { assertPublicWorkerBindSource, assertPublicWorkerCredentials, PUBLIC_IMAGE_WORKING_DIRECTORY, publicReaperPolicySchema, publicWorkerDataMounts, publicWorkerCredentialEnvironment, publicLauncherGrantOperation, readPublicLauncherGrantConfiguration, readPublicLocalStack, type PublicLocalStack } from './src/runtime/public_local_stack.ts'
import { launcherSecretToken } from './src/launch/launcher_secret.ts'
// a2a-launcher — internal launch control-plane for first-class A2A peers.
//
// This is intentionally outside a2a-core. The core serves MCP tools and owns the
// shared A2A bus connections; this service owns runtime provisioning for dev
// Compose now and Kubernetes later.
import { readRuntimeStandingAgentIds, resolveStandingAgentIds as importedResolveStandingAgentIds } from './src/launch/launcher_standing_ids.ts'
// Importing launch helpers from another CLI must not install the bridge's
// catch-all exception handler there. It would turn failed preflights into exit 0.
if (import.meta.main) await import('./src/agents/preamble.ts')
import http from 'node:http'
import { createHash, timingSafeEqual } from 'node:crypto'
import { chownSync, closeSync, fchmodSync, fchownSync, fstatSync, constants as fsConstants, openSync, existsSync, readFileSync, realpathSync, rmSync, statSync } from 'node:fs'
import pmAccessContract from './config/pm-access-parity.dev.json'
import { chmod, lstat, mkdir, readFile, realpath, writeFile } from 'node:fs/promises'
import { hostname, tmpdir } from 'node:os'
import { basename, dirname, isAbsolute, join, relative, resolve as resolvePath } from 'node:path'
import type { RedisClient } from 'bun'
import { createResilientRedis } from './src/transport/redis_client.ts'
import { connect } from 'nats'
import { buildProfileEnv, parseProfileIdentifier, parseProfileLaunchRefs } from './src/agents/agent_profile_refs.ts'
import { onboard } from './onboard.ts'
import { defaultCwdRefForAgent, isCwdRegistered, registerCwd } from './src/codex/codex_build_authz.ts'
import { localBudgetScope } from './src/codex/local_codex_budget.ts'
import { deploymentContractRequired, ensureNatsDeploymentSentinel, ensureRedisDeploymentSentinel, managedGpuPolicyIssue, resolveDeploymentContract } from './deployment_contract.ts'
import {
  legacyCodexWriteRequesterDenied,
  loadRuntimeConfigLegacySource,
  runtimeConfigLegacySourceRef,
} from './src/runtime/runtime_config_legacy_source.ts'
import {
  CODEX_DEFAULT_MODEL,
  CODEX_DEFAULT_THINKING_LEVEL,
  codexCatalogFromEnvironment,
  codexPolicyMetadata,
  codexUltraLimitsFromEnvironment,
  resolveCodexPolicy,
  validateUltraTurnTimeout,
  type CodexModelCatalog,
  type CodexPolicySelection,
} from './src/codex/codex_model_policy.ts'
import {
  createHttpLocalModelProbe,
  loadLocalModelRoutingConfig,
  localModelCatalog,
  localModelEndpointsForRequestedModel,
  localModelSelectionEnv,
  mergeLocalModelCatalog,
  resolveLocalModelRequest,
  selectLocalModelEndpoint,
  type LocalModelEndpoint,
} from './src/codex/local_model_routing.ts'
import {
  buildWorkerDrainIntent,
  launcherLifecycleEvent,
  sanitizeWorkerDrainIntent,
  sanitizeWorkerLifecycle,
  type LauncherLifecycleState,
  type WorkerLifecycleSnapshot,
} from './src/workers/worker_lifecycle.ts'
import { openLiveConfig } from './src/runtime/live_config_bootstrap.ts'
import { WORKTREE_METADATA_FILE, buildWorktreeSlug, slugPart } from './src/launch/launcher_worktree_slug.ts'
import { FileProjectionConsumerStateStore, RUNTIME_CONFIG_COMPOSE_CONSUMERS, authorizeRuntimeCapability, runtimeConfigResolverFromRedis } from './src/runtime/runtime_config_consumer.ts'
import { readCodexFleetDefaults } from './src/codex/codex_fleet_defaults.ts'
import { assertA2ASubject, importEd25519Pub, lifecycleSubject } from './src/transport/a2a-channel.ts'
import { bindDirectRequester, canonicalJson, resolveConfigEntry, subjectPatternMatches, type RuntimeConfigResolver } from './src/runtime/runtime_config_plane.ts'
import type { RuntimeConfigRedis } from './src/runtime/runtime_config_projection.ts'
import {
  FileLaunchCreatorVerifier,
  LAUNCH_CREATOR_ASSERTION_SCHEMA,
  canonicalLaunchCreatorAssertion,
  decodeBase64Url,
  launchRequestPayloadSha256,
  parseLaunchCreatorAssertion,
  type LaunchCreatorVerifier,
  type LaunchCreatorAssertion,
} from './src/launch/launcher_creator_assertion.ts'

export {
  LAUNCH_CREATOR_ASSERTION_SCHEMA,
  canonicalLaunchCreatorAssertion,
  launchRequestPayloadSha256,
  type LaunchCreatorAssertion,
} from './src/launch/launcher_creator_assertion.ts'

type LaunchMode = 'shim' | 'webhook'

type CodexLaunchRequest = {
  agent_id?: unknown
  label?: unknown
  mode?: unknown
  created_by?: unknown
  creator_assertion?: unknown
  role?: unknown
  profile_id?: unknown
  soul_ref?: unknown
  profile_required?: unknown
  worktree?: unknown
  job_id?: unknown
  base_ref?: unknown
  target_branch?: unknown
  cleanup_policy?: unknown
  dry_run?: unknown
  policy?: {
    allow_write?: unknown
    sandbox?: unknown
    effort?: unknown
    model?: unknown
    turn_timeout_ms?: unknown
    role_scopes?: unknown
    write_requesters?: unknown
  }
}

const CODEX_LAUNCH_POLICY_FIELDS = new Set([
  'allow_write',
  'sandbox',
  'effort',
  'model',
  'turn_timeout_ms',
  'role_scopes',
  'write_requesters',
])

export function codexLaunchPolicyPayloadValid(value: unknown): boolean {
  if (value === undefined) return true
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false
  const policy = value as Record<string, unknown>
  return Object.entries(policy).every(([key, field]) => {
    if (!CODEX_LAUNCH_POLICY_FIELDS.has(key) || field == null) return false
    if (key === 'allow_write') return typeof field === 'boolean'
    if (key === 'sandbox' || key === 'effort' || key === 'model') return typeof field === 'string'
    if (key === 'turn_timeout_ms') return Number.isInteger(field) && Number(field) > 0
    return Array.isArray(field)
  })
}

const CLAUDE_LAUNCH_POLICY_FIELDS = new Set(['effort', 'model', 'turn_timeout_ms'])

export function claudeLaunchPolicyPayloadValid(value: unknown): boolean {
  if (value === undefined) return true
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false
  return Object.entries(value as Record<string, unknown>).every(([key, field]) => {
    if (!CLAUDE_LAUNCH_POLICY_FIELDS.has(key) || field == null) return false
    if (key === 'turn_timeout_ms') return Number.isInteger(field) && Number(field) > 0
    return typeof field === 'string'
  })
}

// Claude Code worker launch (kind=claude). The codex path's analog: spawns
// claude_gateway.ts driving the logged-in `claude` CLI (NO API key — the host
// `~/.claude` dir + `~/.claude.json` file login is bound in). Advisory-only pure
// inference, so the policy carries only model/effort/turn_timeout (no sandbox/allow_write).
type ClaudeLaunchRequest = {
  agent_id?: unknown
  label?: unknown
  created_by?: unknown
  role?: unknown
  creator_assertion?: unknown
  cleanup_policy?: unknown
  dry_run?: unknown
  policy?: { effort?: unknown; model?: unknown; turn_timeout_ms?: unknown }
}

export type DockerContainerSpec = {
  name: string
  image: string
  specHash: string
  body: Record<string, unknown>
  /** Ticket 13446: the push credential decision for this worker; never a path. */
  pushCredential?: WorkerPushCredentialSummary
}

type DockerJsonResult = { status: number; body: any }
type DockerRequestResult = { status: number; text: string }

export type DockerRuntimeDeps = {
  dockerJson?: (method: string, path: string, body?: unknown) => Promise<DockerJsonResult>
  dockerRequest?: (method: string, path: string, body?: unknown) => Promise<DockerRequestResult>
}

export type LaunchWorktreePlan = {
  workerUser?: string
  requested?: string
  isolated: boolean
  sourceKind?: 'local' | 'remote'
  cloneUrl?: string
  sourceRepoHostPath?: string
  sourceRepoLauncherPath?: string
  sourceRepoContainerPath?: string
  baseRef?: string
  targetBranch?: string
  jobId?: string
  cleanupPolicy: string
  hostWorktreePath?: string
  launcherWorktreePath?: string
  containerCwd?: string
  cwdRoots?: string
}

export type LaunchWorktreePlanResult =
  | { ok: true; plan?: LaunchWorktreePlan }
  | { ok: false; error: string; detail?: unknown }

const env = process.env
const PORT = Number(env.A2A_LAUNCHER_PORT ?? 8910)
const HOSTNAME = env.A2A_LAUNCHER_HOST ?? '127.0.0.1'
const LAUNCHER_TOKEN = launcherSecretToken(env)
const LAUNCH_CREATOR_ASSERTION_MAX_AGE_MS = configuredPositiveInteger(env.A2A_LAUNCH_CREATOR_ASSERTION_MAX_AGE_MS, 30_000)
const LAUNCH_CREATOR_ASSERTION_MAX_CLOCK_SKEW_MS = configuredNonNegativeInteger(env.A2A_LAUNCH_CREATOR_ASSERTION_MAX_CLOCK_SKEW_MS, 0)
const LAUNCH_CREATOR_PUBLIC_KEY_DIR = env.A2A_LAUNCH_CREATOR_PUBLIC_KEY_DIR?.trim()
  || env.A2A_LAUNCH_SECRETS_DIR?.trim()
  || mounts
const LAUNCH_CREATOR_VERIFIER = new FileLaunchCreatorVerifier(LAUNCH_CREATOR_PUBLIC_KEY_DIR)
const PROVIDER = env.A2A_LAUNCH_PROVIDER ?? 'docker'
const REDIS_URL = env.REDIS_URL ?? 'redis://redis:6379'
const NATS_URL = env.NATS_URL ?? 'nats://nats:4222'
let codexModelCatalog: CodexModelCatalog | null = null
function launcherCodexModelCatalog(): CodexModelCatalog {
  return codexModelCatalog ??= codexCatalogFromEnvironment(env)
}

/**
 * Probe the committed local-endpoint preference order and return the endpoint that serves
 * `requestedModel`, or null when the resolved model is not a local model.
 *
 * ONE RESOLUTION RULE FOR EVERY PATH (#11659 review 3735 / comment 14998): a request that names NO
 * model is resolved to the ONE Codex default in config/codex-model-defaults.json BEFORE routing,
 * exactly as scripts/select-local-model.ts does it. When the operator sets
 * default_model = qwen3.8-27b this launch path therefore routes qwen to the local endpoint and
 * never to OpenAI; when the default matches no endpoint (gpt-6-sol) the request is passed through
 * UNCHANGED to the Codex CLI's openai provider with the host Codex login, as before #200. Every
 * other model is passed through unchanged too. The taskboard dispatcher keeps its local qwen model
 * by naming it EXPLICITLY (TASKBOARD_DISPATCH_MODEL, sent as policy.model) rather than relying on a
 * routing default.
 *
 * `codexDefault` is injectable so a test can drive another config value; production callers use
 * the module constant read from config/codex-model-defaults.json.
 *
 * Throws (LocalModelRoutingUnavailableError) when a resolved local model has no reachable
 * endpoint, so the launch fails loudly instead of silently running on another provider.
 *
 * Deliberately probed per launch rather than cached: a launch is infrequent and slow anyway, and a
 * cached selection is how a fallback silently stops being one.
 */
export async function launcherLocalModelEndpoint(
  requestedModel?: string,
  codexDefault: string = CODEX_DEFAULT_MODEL,
): Promise<LocalModelEndpoint | null> {
  const config = loadLocalModelRoutingConfig(env, (path) => readFileSync(path, 'utf8'))
  if (!config) return null
  const resolvedModel = resolveLocalModelRequest(requestedModel, codexDefault)
  const endpoints = localModelEndpointsForRequestedModel(config, resolvedModel)
  if (!endpoints) {
    log('local_model_routing_not_applicable', { requested: requestedModel ?? null, resolved: resolvedModel })
    return null
  }
  const selection = await selectLocalModelEndpoint(
    { ...config, endpoints, source: `${config.source}:model=${endpoints[0]!.model}` },
    createHttpLocalModelProbe(),
  )
  for (const attempt of selection.attempts) {
    if (!attempt.ok) log('local_model_endpoint_down', { id: attempt.id, base_url: attempt.baseUrl, detail: attempt.detail })
  }
  log('local_model_endpoint_selected', { id: selection.endpoint.id, model: selection.endpoint.model, base_url: selection.endpoint.baseUrl })
  return selection.endpoint
}
const CODEX_ULTRA_LIMITS = codexUltraLimitsFromEnvironment(env)
// Managed fleet launchers fail at module startup on an internally mixed deployment contract.
// Unmanaged local/test launchers remain backwards-compatible until an ALLOYIUM identity or
// ALLOYIUM_CONTRACT_REQUIRED=1 opts them into the managed contract.
const DEPLOYMENT_CONTRACT = resolveDeploymentContract(env)
// Module names are bootstrap schema invariants; reuse the enrolled consumer identity.
const LAUNCHER_CONSUMER_ID = DEPLOYMENT_CONTRACT?.hostId
  ?? RUNTIME_CONFIG_COMPOSE_CONSUMERS.find(consumer => consumer.module === 'a2a_launcher.ts')!.consumer
const { A2A_PRESENCE_KEY_PREFIX: presenceOverride, A2A_TOPICS_KEY_PREFIX: topicsOverride,
        A2A_LAUNCH_SECRETS_DIR: mountOverride, A2A_LAUNCH_SECRETS_VOLUME: volumeOverride } = env
const PRESENCE_KEY_PREFIX = presenceOverride ?? busNamespace + 'presence:'
const LAUNCHER_KEY_PREFIX = env.A2A_LAUNCHER_KEY_PREFIX ?? 'alloyium:a2a:launcher:'
const SECRETS_DIR = mountOverride ?? mounts
const DOCKER_SOCKET = env.A2A_LAUNCH_DOCKER_SOCKET ?? '/var/run/docker.sock'
const PROJECT = env.COMPOSE_PROJECT_NAME ?? env.A2A_LAUNCH_COMPOSE_PROJECT ?? 'alloyium'
const CODEX_IMAGE = env.A2A_LAUNCH_CODEX_IMAGE ?? `${PROJECT}-codex-gw:latest`
const CLAUDE_IMAGE = env.A2A_LAUNCH_CLAUDE_IMAGE ?? `${PROJECT}-claude-gw:latest`
const NETWORK = env.A2A_LAUNCH_NETWORK ?? `${PROJECT}_a2a-net`
const SECRETS_VOLUME = volumeOverride ?? PROJECT + '_a2a_secrets'
const WORKER_RUNTIME_TRUST_HOST_FILE = env.A2A_LAUNCH_RUNTIME_CONFIG_TRUST_HOST_FILE?.trim() || env.RUNTIME_CONFIG_TRUST_FILE?.trim()
const WORKER_RUNTIME_STATE_HOST_ROOT = safeMountPath(env.A2A_LAUNCH_RUNTIME_CONFIG_STATE_HOST_ROOT)
const WORKER_RUNTIME_ANCHOR_HOST_ROOT = safeMountPath(env.A2A_LAUNCH_RUNTIME_CONFIG_ANCHOR_HOST_ROOT)
const WORKER_RUNTIME_STATE_LOCAL_ROOT = safeMountPath(env.A2A_LAUNCH_RUNTIME_CONFIG_STATE_LOCAL_ROOT) ?? WORKER_RUNTIME_STATE_HOST_ROOT
const WORKER_RUNTIME_ANCHOR_LOCAL_ROOT = safeMountPath(env.A2A_LAUNCH_RUNTIME_CONFIG_ANCHOR_LOCAL_ROOT) ?? WORKER_RUNTIME_ANCHOR_HOST_ROOT
const KAI_TOKEN_VOLUME = env.A2A_LAUNCH_KAI_TOKEN_VOLUME ?? `${PROJECT}_kai_token_secret`
const KAI_TOKEN_MOUNT = env.A2A_LAUNCH_KAI_TOKEN_MOUNT ?? '/run/secrets/kai'
const CORE_SOURCE = env.A2A_LAUNCH_CORE_SOURCE ?? env.A2A_LAUNCH_CORE_VOLUME ?? '/run/a2a-core'
const WORKSPACES_VOLUME = env.A2A_LAUNCH_WORKSPACES_VOLUME ?? `${PROJECT}_codex_workspaces`
const WORKSPACE_ROOT = env.CODEX_WORKSPACE_ROOT ?? '/opt/services/git'
const PROJECTS_CONTAINER_PATH = resolveContainerWorkspacePath(env.A2A_PROJECTS_CONTAINER_PATH ?? '/project')
const PROJECT_DIR_HOST_PATH = resolveLaunchWorkspaceHostPath(env.A2A_LAUNCH_PROJECT_DIR, undefined)
const PROJECTS_HOST_PATH = resolveLaunchWorkspaceHostPath(env.A2A_PROJECTS_HOST_PATH ?? PROJECTS_CONTAINER_PATH, env.A2A_LAUNCH_PROJECT_DIR)
const SHARED_WORKSPACE_HOST_PATH = resolveLaunchWorkspaceHostPath(env.A2A_LAUNCH_WORKSPACE_HOST_PATH ?? env.A2A_WORKSPACE_HOST_PATH, env.A2A_LAUNCH_PROJECT_DIR)
const SHARED_WORKSPACE_CONTAINER_PATH = resolveContainerWorkspacePath(env.A2A_LAUNCH_WORKSPACE_CONTAINER_PATH)
const WORKTREE_ROOT_HOST_PATH = resolveLaunchWorkspaceHostPath(env.A2A_LAUNCH_WORKTREE_ROOT, env.A2A_LAUNCH_PROJECT_DIR)
const DEFAULT_CODEX_CWD_ROOTS = buildDefaultCodexCwdRoots(SHARED_WORKSPACE_HOST_PATH ? SHARED_WORKSPACE_CONTAINER_PATH : null, WORKSPACE_ROOT, PROJECTS_CONTAINER_PATH)
const PROFILE_ROOT_HOST = env.A2A_LAUNCH_PROFILE_ROOT?.trim()
const PROFILE_ROOT_CONTAINER = env.A2A_LAUNCH_PROFILE_CONTAINER_ROOT ?? env.CODEX_AGENT_PROFILE_ROOT ?? '/app/agents'
const CODEX_HOST_HOME = resolveCodexHostHome(env.CODEX_HOST_HOME, env.HOME, WORKSPACE_ROOT)
// Claude's login is split across a dir (~/.claude) and a file (~/.claude.json); resolve
// each host path the same way codex resolves CODEX_HOST_HOME (explicit env wins).
const CLAUDE_HOST_HOME = resolveClaudeHostHome(env.CLAUDE_HOST_HOME, env.HOME, WORKSPACE_ROOT)
const CLAUDE_HOST_CONFIG = resolveClaudeHostConfig(env.CLAUDE_HOST_CONFIG, env.HOME, WORKSPACE_ROOT)
const CONTAINER_USER = env.A2A_LAUNCH_CONTAINER_USER ?? `${env.CC_UID ?? 1000}:${env.CC_GID ?? 1000}`
const PRESENCE_WAIT_MS = Math.max(0, Number(env.A2A_LAUNCH_PRESENCE_WAIT_MS ?? 15_000) || 0)
const CWD_ALLOW_TTL_S = Math.max(1, Number(env.A2A_LAUNCH_CWD_ALLOW_TTL_S ?? env.CODEX_BUILD_CWD_TTL_S ?? 12 * 3600) || 12 * 3600)
const DEFAULT_A2A_NAMESPACE_ENV: Record<string, string> = {
  A2A_STREAM: 'ALLOYIUM_A2A',
  A2A_SUBJECT_PREFIX: 'alloyium.a2a.',
  A2A_TOPICS_KEY_PREFIX: busNamespace + 'topics:',
  A2A_SECRET_KEY_PREFIX: 'alloyium:a2a:secret:',
  A2A_PUBKEY_KEY_PREFIX: 'alloyium:a2a:pubkey:',
  A2A_PRESENCE_KEY_PREFIX: busNamespace + 'presence:',
  A2A_DIRECT_ENC_CAP_KEY_PREFIX: 'alloyium:a2a:direct-enc:',
  A2A_PEER_PROTOCOL_KEY_PREFIX: 'alloyium:a2a:peer-protocol:',
  // #48-review HIGH fix (fail-open gap): every _KEY_PREFIX the launcher forwards to a worker
  // must be under this fail-closed validator, or a fleet on the ALLOYIUM stream could OMIT one,
  // pass validation, and silently keep it on the legacy `alloyium:` namespace (re-opening
  // the exact collision #48 closed for codex-build). Bringing launcher/core-epoch/blob/codex-build
  // under REQUIRED_A2A_NAMESPACE_KEYS subjects them to the missing / cross-prefix-consistency /
  // ALLOYIUM-stream-mismatch checks, so an alloyium fleet that omits any of them now FAILS closed.
  A2A_LAUNCHER_KEY_PREFIX: 'alloyium:a2a:launcher:',
  A2A_CORE_EPOCH_KEY_PREFIX: 'alloyium:a2a:org:core-epoch:',
  A2A_BLOB_KEY_PREFIX: 'alloyium:a2a:blob:',
  A2A_CODEX_BUILD_KEY_PREFIX: 'alloyium:a2a:codex-build:',
}
const REQUIRED_A2A_NAMESPACE_KEYS = Object.keys(DEFAULT_A2A_NAMESPACE_ENV)

// --- Ephemeral-worker reaper (Issue 4) ---------------------------------------
// cleanup_policy was previously written only as a docker label / env / metadata and
// never consumed, so `remove-after-*` workers ran forever (RestartPolicy unless-stopped).
// These policies opt a worker into teardown once it exits, loses presence, or overstays.
const REMOVE_CLEANUP_POLICIES = new Set(['remove-after-report', 'remove-after-job', 'ephemeral', 'remove'])
// `standing` is the ONLY policy that exempts a container from reaping, and the launch
// endpoints refuse it for an id outside the live standing identity list. Before this,
// `preserve` meant "never reap", so every one-off launch that omitted cleanup_policy took
// the `preserve` default and held a container forever: 222 sub-agent containers, 1018 dead
// pubkeys and 2110 identity files accumulated with no signal.
const STANDING_CLEANUP_POLICY = 'standing'
const KNOWN_BOUNDED_CLEANUP_POLICIES = new Set(['preserve', 'keep', 'keep-for-review', 'reusable', 'preserve-through-review'])
function isEphemeralCleanupPolicy(policy: string | undefined): boolean {
  return !!policy && REMOVE_CLEANUP_POLICIES.has(policy)
}
export function isStandingCleanupPolicy(policy: string | undefined): boolean {
  return policy === STANDING_CLEANUP_POLICY
}
// Every policy that is neither standing nor ephemeral is BOUNDED: reaped after it has been
// idle for BOUNDED_IDLE_MAX_MS. An unknown policy is bounded too, and it alerts.
// The standing-id helpers live in launcher_standing_ids.ts (see that file); re-exported here so
// callers and tests keep one import path.
export { parseStandingAgentIds, parseStandingAgentIdsChecked, resolveStandingAgentIds } from './src/launch/launcher_standing_ids.ts'

// The fleet launcher's boot standing list. The signed standing patterns replace it at runtime;
// it stays the migration fallback (legacy/shadow surfaces, no resolver) and the startup report.
// A public stack ignores it and uses the ids of its signed reaper policy.
const STANDING_IDS_RAW = env.A2A_LAUNCH_STANDING_AGENT_IDS
const STANDING_AGENT_IDS_PARSED = importedResolveStandingAgentIds(STANDING_IDS_RAW)
const STANDING_AGENT_IDS = STANDING_AGENT_IDS_PARSED.ids
const STANDING_IDS_SOURCE = STANDING_AGENT_IDS_PARSED.source
// These run during module initialization, before the module logger exists (logAt is a `const`
// arrow defined further down, so calling it here is a temporal dead zone error). console is
// deliberate, not a slip. Review finding N5.
for (const subId of STANDING_AGENT_IDS_PARSED.subAgentRejected) {
  // eslint-disable-next-line no-console
  console.warn(JSON.stringify({ event: 'launcher_standing_id_sub_agent_rejected', value: subId, detail: 'a sub-agent id can never be standing; it is the one-off worker class this release bounds' }))
}
for (const rejected of STANDING_AGENT_IDS_PARSED.rejected) {
  // eslint-disable-next-line no-console
  console.warn(JSON.stringify({ event: 'launcher_standing_id_rejected', value: rejected, detail: 'a standing id must match ^[a-z0-9][a-z0-9-]{0,63}$ and lowercase' }))
}
if (STANDING_IDS_RAW !== undefined && STANDING_IDS_RAW.trim() === '') {
  // An empty value is NOT `none`. An accidental empty comes from an unset variable interpolated into
  // the config, and honouring it as `none` would bound and reap every standing peer. So the safe
  // fallback stays, and this line names the ambiguity at ERROR level so it cannot pass unnoticed.
  // Security review, delta LOW note, 2026-09-13.
  // eslint-disable-next-line no-console
  console.error(JSON.stringify({ event: 'launcher_standing_ids_empty_string', detail: 'A2A_LAUNCH_STANDING_AGENT_IDS is set to an empty value: falling back to the standing contract default, because an empty value is more likely an accident than a decision. Write `none` to state that no peer is exempt.', ids: [...STANDING_AGENT_IDS] }))
}
if (STANDING_IDS_SOURCE === 'default') {
  // The fleet env must say which ids are standing. Falling back to the contract default keeps a
  // standing peer safe, and this line says the host did not declare it.
  // eslint-disable-next-line no-console
  console.warn(JSON.stringify({ event: 'launcher_standing_ids_default', detail: 'A2A_LAUNCH_STANDING_AGENT_IDS is not set: using the contract default. Set it in the host env, or set it to none', ids: [...STANDING_AGENT_IDS] }))
} else if (STANDING_IDS_SOURCE === 'none') {
  // eslint-disable-next-line no-console
  console.warn(JSON.stringify({ event: 'launcher_standing_ids_disabled', detail: 'A2A_LAUNCH_STANDING_AGENT_IDS=none: no worker is exempt from reaping on this host' }))
}
// An empty standing list is legal on a host that launches no standing peer (for example
// nodec). It is a warning, not a failure, because the launch endpoint then refuses every
// `standing` request and a standing peer could not be reconciled on this host.
if (STANDING_AGENT_IDS.size === 0 && STANDING_IDS_SOURCE !== 'none') {
  // eslint-disable-next-line no-console
  console.warn(JSON.stringify({ event: 'launcher_standing_ids_empty', detail: 'no standing id resolved: every worker is bounded and no standing peer can launch' }))
}

type RuntimeStandingConfiguration = {
  ids: Set<string> | null
  source: 'default' | 'env' | 'none'
}

/** Unmanaged launchers without a config plane have no standing exemptions.
 * Managed or enrolled consumers must resolve the audited list on every action.
 * An unconfigured list differs from an audited empty list: it cannot revoke an
 * existing standing worker's exemption.
 */
async function runtimeStandingConfiguration(): Promise<RuntimeStandingConfiguration> {
  const resolver = runtimeConfigResolverFromRedis(getRedis(), env)
  if (!resolver && !DEPLOYMENT_CONTRACT) return { ids: new Set(), source: 'default' }
  const ids = await readRuntimeStandingAgentIds(resolver, LAUNCHER_CONSUMER_ID)
  return { ids, source: ids?.size === 0 ? 'none' : 'env' }
}

/** Resolve live standing identities for admission; failures reject asynchronously. */
export async function runtimeStandingAgentIds(): Promise<Set<string> | null> {
  return (await runtimeStandingConfiguration()).ids
}

const REAPER_ENABLED = (env.A2A_LAUNCH_REAPER_ENABLED ?? '1') !== '0'
const REAPER_INTERVAL_MS = Math.max(10_000, Number(env.A2A_LAUNCH_REAPER_INTERVAL_MS ?? 60_000) || 60_000)
const EPHEMERAL_MAX_LIFETIME_MS = Math.max(60_000, Number(env.A2A_LAUNCH_EPHEMERAL_MAX_LIFETIME_MS ?? 30 * 60_000) || 30 * 60_000)
const REAPER_PRESENCE_GRACE_MS = Math.max(30_000, Number(env.A2A_LAUNCH_REAPER_GRACE_MS ?? 120_000) || 120_000)
// Bounded (non-ephemeral, non-standing) containers are reaped after this long idle.
const workerIdleGraceValue = Number(env.A2A_LAUNCH_WORKER_IDLE_GRACE_MS ?? 7_200_000)
const WORKER_IDLE_GRACE_MS = Number.isSafeInteger(workerIdleGraceValue) && workerIdleGraceValue >= 0 && workerIdleGraceValue <= 2_147_483_647 ? workerIdleGraceValue : 7_200_000
const BOUNDED_IDLE_MAX_MS = Math.max(60_000, Number(env.A2A_LAUNCH_BOUNDED_IDLE_MAX_MS ?? 3_600_000) || 3_600_000)
// A container that lost presence, or whose lifecycle record is gone, is reaped after this
// long. Those branches used to defer with no time bound, so a crashed container
// survived every reaper pass forever.
const REAPER_ORPHAN_GRACE_MS = Math.max(30_000, Number(env.A2A_LAUNCH_REAPER_ORPHAN_GRACE_MS ?? 600_000) || 600_000)
// A worker that keeps presence, reports no work, and still ignores a drain past this long is reaped.
// The bound exists so an unacknowledged drain cannot defer forever in silence (CR-10).
const DRAIN_ACK_MAX_MS = Math.max(60_000, Number(env.A2A_LAUNCH_DRAIN_ACK_MAX_MS ?? 30 * 60_000) || 30 * 60_000)
// Host-side garbage collection queue. The launcher deletes the Redis artifacts and the
// identity files itself. The host sweeper (scripts/a2a-gc-sweeper.ts) removes the per-agent
// inbox state directory and reports the orphan worktree from this queue.
const GC_QUEUE_KEY = `${LAUNCHER_KEY_PREFIX}gc:queue`
// A backlog means the host sweeper is not running. The queue has no TTL, so it must be visible.
const GC_QUEUE_WARN_DEPTH = Math.max(1, Number(env.A2A_GC_QUEUE_WARN_DEPTH ?? 50) || 50)
const HYGIENE_KEY = `${LAUNCHER_KEY_PREFIX}hygiene`
// MUST match the verifier default in the launch-assertion path below (alloyium:a2a:pubkey:). A
// divergent default makes the reaper delete a key the verifier never reads, so a reaped id keeps
// the pubkey and can still authenticate. Review finding [2], 2026-09-13.
const DEFAULT_PUBKEY_KEY_PREFIX = 'alloyium:a2a:pubkey:'
const PUBKEY_KEY_PREFIX = env.A2A_PUBKEY_KEY_PREFIX ?? DEFAULT_PUBKEY_KEY_PREFIX
// Same default as a2a-channel.ts:1151, so the reap targets the key the worker actually writes.
const TOPICS_KEY_PREFIX = topicsOverride ?? busNamespace + 'topics:'
const REAPER_DRAIN_INTENT_TTL_S = Math.max(3600, Number(env.A2A_LAUNCH_DRAIN_INTENT_TTL_S ?? 7 * 24 * 3600) || 7 * 24 * 3600)
// Finding 3: a provisional launch grant is written BEFORE the container starts; it carries a
// short TTL so a crash/leak between the provisional write and the post-presence refresh cannot
// leave a dangling grant. The success path refreshes the grant WITHOUT a TTL (reaper-managed).
const PROVISIONAL_GRANT_TTL_SEC = Math.max(60, Number(env.A2A_LAUNCH_PROVISIONAL_GRANT_TTL_SEC ?? 300) || 300)
const AGENT_ID_RE = /^[a-z0-9-]{1,64}$/
const ROLE_SCOPE_RE = /^[A-Za-z0-9:_./*@+=-]{1,256}$/

const allowed = new Set((env.A2A_LAUNCH_ALLOWED_IDS ?? '').split(',').map((s) => s.trim()).filter(Boolean))
let redis: RedisClient | null = null
const getRedis = (): RedisClient => (redis ??= createResilientRedis(REDIS_URL, { label: 'a2a-launcher' }))

const logAt = (level: 'info' | 'warn' | 'error', event: string, fields: Record<string, unknown> = {}) => {
  const kv = Object.entries(fields).map(([k, v]) => `${k}=${typeof v === 'string' ? v : JSON.stringify(v)}`).join(' ')
  console.error(`${new Date().toISOString()} ${level} [a2a-launcher] ${event}${kv ? ' ' + kv : ''}`)
}
const log = (event: string, fields: Record<string, unknown> = {}) => logAt('info', event, fields)
const warn = (event: string, fields: Record<string, unknown> = {}) => logAt('warn', event, fields)

function json(obj: unknown, init: ResponseInit = {}): Response {
  return new Response(JSON.stringify(obj), { ...init, headers: { 'content-type': 'application/json', ...(init.headers ?? {}) } })
}

function err(error: string, status = 400, detail?: unknown): Response {
  return json({ ok: false, error, detail }, { status })
}

function asAgentId(value: unknown): string | null {
  if (typeof value !== 'string') return null
  const s = value.trim()
  return AGENT_ID_RE.test(s) ? s : null
}

function asCreatedBy(value: unknown): string | null {
  return asAgentId(value)
}

function asMode(value: unknown): LaunchMode {
  return value === 'webhook' ? 'webhook' : 'shim'
}

function asLabel(value: unknown): string | undefined {
  if (value == null || value === '') return undefined
  if (typeof value !== 'string' || value.length > 128 || /[\r\n]/.test(value)) return undefined
  return value
}

function asSafeEnvValue(value: unknown, maxLen = 128): string | undefined {
  if (value == null || value === '') return undefined
  if (typeof value !== 'string' || value.length > maxLen || /[\r\n]/.test(value)) return undefined
  return value
}

/**
 * The model named by a launch request's `policy.model`.
 *
 * An ABSENT, empty or whitespace-only value means "no request": the caller gets no model override,
 * and the request resolves to the ONE Codex default in config/codex-model-defaults.json. Treating
 * empty/whitespace as a model id used to reject the launch with `bad_model`, and the routing config
 * used to turn the same empty value into the local qwen model — both are the ticket 11659 defect.
 * Any other non-string or over-long value is still a hard `bad_model` error.
 */
export function requestedLaunchModel(value: unknown): { ok: true; model?: string } | { ok: false } {
  if (value == null) return { ok: true }
  if (typeof value !== 'string') return { ok: false }
  const model = asSafeEnvValue(value, 128)?.trim()
  if (model) return { ok: true, model }
  // Only empty/whitespace is "no request". A string that failed the length/newline guard is bad.
  return value.trim() === '' ? { ok: true } : { ok: false }
}

function asSafeStringList(value: unknown, re: RegExp, maxItems: number): string[] | null {
  if (value == null) return []
  if (!Array.isArray(value) || value.length > maxItems) return null
  const out: string[] = []
  for (const item of value) {
    if (typeof item !== 'string') return null
    const s = item.trim()
    if (!re.test(s) || /[\r\n]/.test(s)) return null
    if (!out.includes(s)) out.push(s)
  }
  return out
}

function asPositiveInteger(value: unknown): number | undefined {
  if (!Number.isInteger(value) || value <= 0) return undefined
  return value
}

function envPair(k: string, v: string | number | boolean | undefined): string | null {
  if (v === undefined || v === '') return null
  return `${k}=${String(v)}`
}

const BRAIN_SCOPE_ENV_KEYS = [
  'BRAIN_SOURCE',
  'BRAIN_READ_SOURCES',
  'BRAIN_WRITE_SOURCES',
  'BRAIN_ENVIRONMENT',
  'BRAIN_ENVIRONMENTS',
] as const
const MAX_BRAIN_API_TOKEN_LENGTH = 16 * 1024

function normalizedBrainApiToken(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined
  const token = value.trim()
  if (!token || token.length > MAX_BRAIN_API_TOKEN_LENGTH || /[\r\n\0]/.test(token)) return undefined
  return token
}

export async function resolveLauncherBrainApiToken(
  envValues: Record<string, string | undefined> = env,
  readSecretFile: (path: string) => Promise<string> = (path) => readFile(path, 'utf8'),
): Promise<string | undefined> {
  const fail = (reason: string): undefined => {
    // Brain is optional for unmanaged/local launchers, but a managed deployment must not
    // silently spawn workers without the credential its contract configured. Keep the
    // diagnostic path-free so neither secret material nor a sensitive host path is exposed.
    if (envValues.ALLOYIUM_CONTRACT_REQUIRED?.trim() === '1') throw new Error(reason)
    return undefined
  }
  const direct = envValues.BRAIN_API_TOKEN
  if (direct != null && direct.trim() !== '') {
    return normalizedBrainApiToken(direct) ?? fail('brain_api_token_invalid')
  }
  const tokenFile = envValues.BRAIN_API_TOKEN_FILE?.trim()
  if (!tokenFile) return undefined
  if (!isAbsolute(tokenFile)) return fail('brain_api_token_file_path_invalid')
  let tokenValue: string
  try {
    tokenValue = await readSecretFile(tokenFile)
  } catch {
    return fail('brain_api_token_file_unreadable')
  }
  return normalizedBrainApiToken(tokenValue) ?? fail('brain_api_token_file_invalid')
}

function brainWorkerEnvPairs(brainApiToken?: string): Array<string | null> {
  return [
    envPair('BRAIN_URL', env.BRAIN_URL),
    envPair('BRAIN_API_TOKEN', normalizedBrainApiToken(brainApiToken ?? env.BRAIN_API_TOKEN)),
    ...BRAIN_SCOPE_ENV_KEYS.map((key) => envPair(key, env[key])),
  ]
}

/** Dry-run plans expose environment variable names and mask every value. */
export function redactDockerContainerSpecSecrets(spec: DockerContainerSpec): DockerContainerSpec {
  const workerEnv = Array.isArray(spec.body.Env) ? spec.body.Env : []
  return {
    ...spec,
    body: {
      ...spec.body,
      Env: workerEnv.map((entry) => typeof entry === 'string'
        ? `${entry.split('=', 1)[0]}=[redacted]`
        : '[redacted]'),
    },
  }
}

function deploymentEnvPairs(provider?: 'codex' | 'claude'): string[] {
  if (!DEPLOYMENT_CONTRACT) return []
  return [
    envPair('ALLOYIUM_CONTRACT_REQUIRED', '1'),
    envPair('ALLOYIUM_DEPLOYMENT_ID', DEPLOYMENT_CONTRACT.deploymentId),
    envPair('ALLOYIUM_BUS_ID', DEPLOYMENT_CONTRACT.busId),
    envPair('ALLOYIUM_HOST_ID', DEPLOYMENT_CONTRACT.hostId),
    envPair('ALLOYIUM_CONTRACT_FINGERPRINT', DEPLOYMENT_CONTRACT.fingerprint),
    envPair('ALLOYIUM_WORKER_POLICY_ID', 'sample-gpu-v1'),
    envPair('ALLOYIUM_WORKER_PROVIDER', provider),
    envPair('A2A_HOST_ID', DEPLOYMENT_CONTRACT.hostId),
  ].filter((value): value is string => !!value)
}

function deploymentRecordFields(): Record<string, string> {
  if (!DEPLOYMENT_CONTRACT) return {}
  return {
    deployment_id: DEPLOYMENT_CONTRACT.deploymentId,
    bus_id: DEPLOYMENT_CONTRACT.busId,
    host_id: DEPLOYMENT_CONTRACT.hostId,
    contract_fingerprint: DEPLOYMENT_CONTRACT.fingerprint,
  }
}

function imageTagFromRef(image: string): string | undefined {
  const withoutDigest = image.split('@', 1)[0] ?? image
  const slash = withoutDigest.lastIndexOf('/')
  const colon = withoutDigest.lastIndexOf(':')
  if (colon > slash && colon + 1 < withoutDigest.length) return withoutDigest.slice(colon + 1)
  return undefined
}

function imageDigestFromRef(image: string): string | undefined {
  const at = image.indexOf('@')
  return at >= 0 && at + 1 < image.length ? image.slice(at + 1) : undefined
}

function appVersionEnvForImage(image: string): Array<string | null> {
  return [
    envPair('A2A_APP_NAME', env.A2A_APP_NAME ?? 'alloyium'),
    envPair('A2A_APP_VERSION', env.A2A_APP_VERSION ?? env.A2A_PRODUCT_VERSION),
    envPair('A2A_APP_REVISION', env.A2A_APP_REVISION ?? env.A2A_GIT_SHA ?? env.SOURCE_REVISION ?? env.GIT_SHA),
    envPair('A2A_BUILD_ID', env.A2A_BUILD_ID ?? env.BUILD_ID),
    envPair('A2A_IMAGE_NAME', image),
    envPair('A2A_IMAGE_TAG', imageTagFromRef(image)),
    envPair('A2A_IMAGE_DIGEST', imageDigestFromRef(image)),
    envPair('A2A_IMAGE_ID', env.A2A_IMAGE_ID ?? env.IMAGE_ID),
  ]
}

function stableJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(stableJson).join(',')}]`
  if (value && typeof value === 'object') {
    const rec = value as Record<string, unknown>
    return `{${Object.keys(rec).sort().map((key) => `${JSON.stringify(key)}:${stableJson(rec[key])}`).join(',')}}`
  }
  return JSON.stringify(value)
}

function dockerSpecHash(body: Record<string, unknown>): string {
  return createHash('sha256').update(stableJson(body)).digest('hex')
}

export function resolveLaunchWorkspaceHostPath(value: string | undefined, projectDir: string | undefined, cwd = process.cwd()): string | null {
  const raw = value?.trim()
  if (!raw) return null
  if (isAbsolute(raw)) return raw
  const baseRaw = projectDir?.trim() || cwd
  const base = isAbsolute(baseRaw) ? baseRaw : resolvePath(cwd, baseRaw)
  return resolvePath(base, raw)
}

function resolveContainerWorkspacePath(value: string | undefined): string {
  const raw = value?.trim()
  if (!raw || !raw.startsWith('/')) return '/workspace'
  return raw.replace(/\/+$/, '') || '/'
}

export function buildDefaultCodexCwdRoots(sharedWorkspacePath: string | null, legacyWorkspaceRoot: string, projectsPath?: string | null): string {
  return [projectsPath, sharedWorkspacePath, legacyWorkspaceRoot]
    .map((s) => s?.trim())
    .filter((s): s is string => !!s)
    .filter((s, i, all) => all.indexOf(s) === i)
    .join(',')
}

function stripTrailingSlashes(value: string): string {
  return value.replace(/\/+$/, '') || '/'
}

function isSafeGitRef(value: string): boolean {
  const s = value.trim()
  if (!s || s.length > 256) return false
  if (s.startsWith('-') || s.startsWith('/') || s.endsWith('/') || s.endsWith('.')) return false
  if (s.includes('..') || s.includes('@{') || s.includes('//')) return false
  return !/[\\\s~^:?*\[\]\0]/.test(s)
}

function asSafeGitRef(value: unknown): string | undefined {
  const s = asSafeEnvValue(value, 256)?.trim()
  return s && isSafeGitRef(s) ? s : undefined
}

function asSafeJobId(value: unknown): string | undefined {
  const s = asSafeEnvValue(value, 128)?.trim()
  return s && /^[A-Za-z0-9_.:-]{1,128}$/.test(s) ? s : undefined
}

function asCleanupPolicy(value: unknown): string | undefined {
  const s = asSafeEnvValue(value, 64)?.trim()
  return s && /^[A-Za-z0-9_.:-]{1,64}$/.test(s) ? s.toLowerCase() : undefined
}

function parseLaunchWorktreeSpec(value: string | undefined): { repo: string; baseRef?: string } | null {
  const raw = value?.trim()
  if (!raw || /[\r\n]/.test(raw)) return null
  const at = raw.lastIndexOf('@')
  if (at > 0 && at < raw.length - 1) {
    const repo = raw.slice(0, at).trim()
    const baseRef = raw.slice(at + 1).trim()
    if (!repo || !isSafeGitRef(baseRef)) return null
    return { repo, baseRef }
  }
  return { repo: raw }
}

function isRemoteGitRepoSpec(value: string): boolean {
  const s = value.trim()
  return /^[a-z][a-z0-9+.-]*:\/\//i.test(s) || /^[A-Za-z0-9._-]+@[^:\s]+:.+/.test(s)
}

function remoteGitRepoSpecHasCredentialMaterial(value: string): boolean {
  const s = value.trim()
  if (!/^[a-z][a-z0-9+.-]*:\/\//i.test(s)) return /[?#]/.test(s)
  try {
    const url = new URL(s)
    if (url.username || url.password) return true
    if (url.search || url.hash) return true
  } catch {
    return true
  }
  return false
}

function redactRemoteGitRepoSpec(value: string): string {
  const s = value.trim()
  if (!/^[a-z][a-z0-9+.-]*:\/\//i.test(s)) return s.replace(/[?#].*$/, '<redacted>')
  try {
    const url = new URL(s)
    if (url.username) url.username = '<redacted>'
    if (url.password) url.password = '<redacted>'
    if (url.search) url.search = '?<redacted>'
    return url.toString()
  } catch {
    return '<redacted-remote-url>'
  }
}

function repoPartsFromRemoteGitSpec(value: string): { owner?: string; name: string } | null {
  let raw = value.trim()
  if (!raw || /[\r\n]/.test(raw)) return null
  if (/^[a-z][a-z0-9+.-]*:\/\//i.test(raw)) {
    try {
      const url = new URL(raw)
      raw = url.pathname
    } catch {
      return null
    }
  } else if (/^[A-Za-z0-9._-]+@[^:\s]+:.+/.test(raw)) {
    raw = raw.slice(raw.indexOf(':') + 1)
  }
  raw = raw.replace(/[?#].*$/, '').replace(/\.git$/i, '').replace(/^\/+|\/+$/g, '')
  const parts = raw.split('/').filter(Boolean)
  const name = parts.at(-1)
  if (!name || !/^[A-Za-z0-9._-]{1,128}$/.test(name)) return null
  const owner = parts.length > 1 && /^[A-Za-z0-9._-]{1,128}$/.test(parts.at(-2)!) ? parts.at(-2) : undefined
  return { owner, name }
}

function directoryExists(path: string): boolean {
  try { return statSync(path).isDirectory() } catch { return false }
}

function localMountedRepoForRemote(
  remote: string,
  workspaceRoot: string,
  sharedHostPath: string | null,
  projectsPath: string | null = PROJECTS_CONTAINER_PATH,
  projectsHostPath: string | null = PROJECTS_HOST_PATH,
): string | null {
  const parts = repoPartsFromRemoteGitSpec(remote)
  if (!parts) return null
  const roots = [projectsPath, projectsHostPath, workspaceRoot, sharedHostPath]
    .map((root) => root?.trim())
    .filter((root): root is string => !!root)
    .map(stripTrailingSlashes)
    .filter((root, i, all) => all.indexOf(root) === i)
  for (const root of roots) {
    const candidates = [
      parts.owner ? join(root, parts.owner, parts.name) : null,
      join(root, parts.name),
    ].filter((path): path is string => !!path)
    for (const candidate of candidates) {
      if (directoryExists(candidate)) return candidate
    }
  }
  return null
}

function sanitizedWorktreeSpec(value: string | undefined): string | undefined {
  const parsed = parseLaunchWorktreeSpec(value)
  if (!parsed) return value
  const repo = isRemoteGitRepoSpec(parsed.repo) ? redactRemoteGitRepoSpec(parsed.repo) : parsed.repo
  return parsed.baseRef ? `${repo}@${parsed.baseRef}` : repo
}

function resolveLaunchRepoHostPath(repo: string, workspaceRoot = WORKSPACE_ROOT): string | null {
  const raw = repo.trim().replace(/\/+$/, '')
  if (!raw || /[\r\n]/.test(raw)) return null
  if (isAbsolute(raw)) return raw
  const root = workspaceRoot.trim()
  return root ? resolvePath(root, raw) : null
}

export function mapLaunchHostPathToContainerPath(
  value: string,
  sharedHostPath: string | null = SHARED_WORKSPACE_HOST_PATH,
  sharedContainerPath = SHARED_WORKSPACE_CONTAINER_PATH,
  workspaceRoot = WORKSPACE_ROOT,
  projectsHostPath: string | null = PROJECTS_HOST_PATH,
  projectsContainerPath = PROJECTS_CONTAINER_PATH,
): string | undefined {
  const p = stripTrailingSlashes(value)
  const projectContainer = projectsContainerPath ? stripTrailingSlashes(projectsContainerPath) : ''
  const projectHost = projectsHostPath ? stripTrailingSlashes(projectsHostPath) : null
  if (projectHost && (p === projectHost || p.startsWith(`${projectHost}/`))) {
    const suffix = p.slice(projectHost.length)
    return `${projectContainer}${suffix}` || projectsContainerPath
  }
  if (projectContainer && (p === projectContainer || p.startsWith(`${projectContainer}/`))) return p

  const sharedHost = sharedHostPath ? stripTrailingSlashes(sharedHostPath) : null
  if (sharedHost && (p === sharedHost || p.startsWith(`${sharedHost}/`))) {
    const suffix = p.slice(sharedHost.length)
    return `${stripTrailingSlashes(sharedContainerPath)}${suffix}` || sharedContainerPath
  }

  const root = workspaceRoot.trim() ? stripTrailingSlashes(workspaceRoot) : ''
  if (root && (p === root || p.startsWith(`${root}/`))) return p
  return undefined
}

function mapLaunchHostPathToLauncherPath(
  value: string,
  sharedHostPath: string | null = SHARED_WORKSPACE_HOST_PATH,
  sharedContainerPath = SHARED_WORKSPACE_CONTAINER_PATH,
  workspaceRoot = WORKSPACE_ROOT,
  projectDirHostPath: string | null = PROJECT_DIR_HOST_PATH,
): string | undefined {
  return mapLaunchHostPathToContainerPath(value, sharedHostPath, sharedContainerPath, workspaceRoot)
    ?? mapProjectHostPathToLauncherPath(value, projectDirHostPath)
}

function mapProjectHostPathToLauncherPath(value: string, projectDirHostPath: string | null): string | undefined {
  if (!projectDirHostPath) return undefined
  const p = stripTrailingSlashes(value)
  const project = stripTrailingSlashes(projectDirHostPath)
  if (p === project || p.startsWith(`${project}/`)) return p
  return undefined
}

function defaultWorktreeRootHostPath(sharedHostPath: string | null, workspaceRoot: string): string {
  return join(stripTrailingSlashes(sharedHostPath ?? workspaceRoot), '.a2a-worktrees')
}

function defaultTargetBranch(agentId: string, jobId: string): string {
  return `codex/${slugPart(agentId, 28)}-${slugPart(jobId, 28)}`
}

export function buildLaunchWorktreePlan(opts: {
  agentId: string
  worktree?: string
  allowWrite?: boolean
  jobId?: string
  baseRef?: string
  targetBranch?: string
  cleanupPolicy?: string
  sharedHostPath?: string | null
  sharedContainerPath?: string
  workspaceRoot?: string
  worktreeRootHostPath?: string | null
  projectDirHostPath?: string | null
  publicDeployment?: PublicLocalStack
  localRepoLookup?: boolean
}): LaunchWorktreePlanResult {
  if (opts.publicDeployment) {
    const deployment = opts.publicDeployment
    const runtime = deployment.targets['full-codex'].services['a2a-launcher'].workerRuntime!
    const workspace = deployment.targets['full-codex'].services['a2a-launcher'].volumes!.find(mount => mount.target === '/workspace')!
    const planned = buildLaunchWorktreePlan({ ...opts, publicDeployment: undefined,
      sharedHostPath: workspace.source!, sharedContainerPath: workspace.target, workspaceRoot: workspace.source!,
      worktreeRootHostPath: runtime.worktreeRoot, projectDirHostPath: null, localRepoLookup: false,
    })
    if (planned.ok && planned.plan) planned.plan.workerUser = runtime.user
    return planned
  }
  const allowWrite = opts.allowWrite === true
  const sharedHostPath = opts.sharedHostPath === undefined ? SHARED_WORKSPACE_HOST_PATH : opts.sharedHostPath
  const sharedContainerPath = opts.sharedContainerPath ?? SHARED_WORKSPACE_CONTAINER_PATH
  const workspaceRoot = opts.workspaceRoot ?? WORKSPACE_ROOT
  const cleanupPolicy = opts.cleanupPolicy ?? 'preserve'
  const parsed = parseLaunchWorktreeSpec(opts.worktree)

  if (!parsed) {
    if (allowWrite) return { ok: false, error: 'write_worktree_required' }
    return { ok: true }
  }

  const baseRef = opts.baseRef ?? parsed.baseRef ?? 'HEAD'
  if (!isSafeGitRef(baseRef)) return { ok: false, error: 'bad_base_ref' }
  const remoteSource = isRemoteGitRepoSpec(parsed.repo)
  if (remoteSource && remoteGitRepoSpecHasCredentialMaterial(parsed.repo)) {
    return { ok: false, error: 'credentialed_worktree_url_rejected' }
  }
  const localRepoForRemote = remoteSource && opts.localRepoLookup !== false ? localMountedRepoForRemote(parsed.repo, workspaceRoot, sharedHostPath) : null
  const sourceKind = remoteSource && !localRepoForRemote ? 'remote' : 'local'
  const effectiveRepo = localRepoForRemote ?? parsed.repo
  let sourceRepoHostPath: string | undefined
  let sourceRepoLauncherPath: string | undefined
  let sourceRepoContainerPath: string | undefined

  if (sourceKind === 'local') {
    sourceRepoHostPath = resolveLaunchRepoHostPath(effectiveRepo, workspaceRoot) ?? undefined
    if (!sourceRepoHostPath) return { ok: false, error: 'bad_worktree_repo' }
    sourceRepoLauncherPath = mapLaunchHostPathToLauncherPath(sourceRepoHostPath, sharedHostPath, sharedContainerPath, workspaceRoot, opts.projectDirHostPath === undefined ? PROJECT_DIR_HOST_PATH : opts.projectDirHostPath)
    sourceRepoContainerPath = mapLaunchHostPathToContainerPath(sourceRepoHostPath, sharedHostPath, sharedContainerPath, workspaceRoot)
    if (!sourceRepoLauncherPath || (!allowWrite && !sourceRepoContainerPath)) return { ok: false, error: 'worktree_not_mounted', detail: sourceRepoHostPath }
  } else if (!allowWrite) {
    return { ok: false, error: 'remote_worktree_requires_write' }
  }

  if (!allowWrite) {
    return {
      ok: true,
      plan: {
        requested: opts.worktree,
        isolated: false,
        sourceKind,
        sourceRepoHostPath,
        sourceRepoLauncherPath,
        sourceRepoContainerPath,
        baseRef,
        cleanupPolicy,
        containerCwd: sourceRepoContainerPath!,
      },
    }
  }

  const jobId = opts.jobId ?? opts.agentId
  const targetBranch = opts.targetBranch ?? defaultTargetBranch(opts.agentId, jobId)
  if (!isSafeGitRef(targetBranch)) return { ok: false, error: 'bad_target_branch' }
  const rootHost = opts.worktreeRootHostPath ?? WORKTREE_ROOT_HOST_PATH ?? defaultWorktreeRootHostPath(sharedHostPath, workspaceRoot)
  const rootLauncher = mapLaunchHostPathToLauncherPath(rootHost, sharedHostPath, sharedContainerPath, workspaceRoot)
  const rootContainer = mapLaunchHostPathToContainerPath(rootHost, sharedHostPath, sharedContainerPath, workspaceRoot)
  if (!rootLauncher || !rootContainer) return { ok: false, error: 'worktree_root_not_mounted', detail: rootHost }

  const slug = buildWorktreeSlug(sourceKind === 'remote' ? parsed.repo : sourceRepoHostPath!, baseRef, targetBranch, jobId)
  const hostWorktreePath = join(rootHost, slug)
  const launcherWorktreePath = join(rootLauncher, slug)
  const containerCwd = join(rootContainer, slug)
  return {
    ok: true,
    plan: {
      requested: opts.worktree,
      isolated: true,
      sourceKind,
      cloneUrl: sourceKind === 'remote' ? parsed.repo : undefined,
      sourceRepoHostPath,
      sourceRepoLauncherPath,
      sourceRepoContainerPath,
      baseRef,
      targetBranch,
      jobId,
      cleanupPolicy,
      hostWorktreePath,
      launcherWorktreePath,
      containerCwd,
      cwdRoots: containerCwd,
    },
  }
}

export function resolveLaunchWorktreeCwd(
  value: string | undefined,
  sharedHostPath: string | null = SHARED_WORKSPACE_HOST_PATH,
  sharedContainerPath = SHARED_WORKSPACE_CONTAINER_PATH,
  workspaceRoot = WORKSPACE_ROOT,
): string | undefined {
  const parsed = parseLaunchWorktreeSpec(value)
  if (!parsed) return undefined
  if (!isAbsolute(parsed.repo)) return undefined
  const repo = resolveLaunchRepoHostPath(parsed.repo, workspaceRoot)
  return repo ? mapLaunchHostPathToContainerPath(repo, sharedHostPath, sharedContainerPath, workspaceRoot) : undefined
}

export function buildA2ANamespaceEnv(envValues: Record<string, string | undefined> = env): Record<string, string> {
  const out: Record<string, string> = {}
  for (const key of REQUIRED_A2A_NAMESPACE_KEYS) {
    out[key] = (envValues[key] ?? DEFAULT_A2A_NAMESPACE_ENV[key]).trim()
  }
  return out
}

export function validateA2ANamespaceEnv(namespace: Record<string, string>): { ok: true } | { ok: false; error: string; detail?: unknown } {
  const missing = REQUIRED_A2A_NAMESPACE_KEYS.filter((key) => !namespace[key]?.trim())
  if (missing.length) return { ok: false, error: 'a2a_namespace_missing', detail: missing }

  const subject = namespace.A2A_SUBJECT_PREFIX
  if (!subject.endsWith('.')) return { ok: false, error: 'a2a_namespace_invalid_subject_prefix', detail: subject }
  const keyPrefixes = REQUIRED_A2A_NAMESPACE_KEYS.filter((key) => key.endsWith('_KEY_PREFIX')).map((key) => namespace[key])
  const keyNamespace = keyPrefixes
    .map((value) => {
      const marker = value.indexOf(':a2a:')
      return marker > 0 ? value.slice(0, marker) : null
    })
    .filter((value): value is string => !!value)
  const uniqueKeyNamespaces = keyNamespace.filter((value, i, all) => all.indexOf(value) === i)
  if (uniqueKeyNamespaces.length > 1) return { ok: false, error: 'a2a_namespace_inconsistent_key_prefixes', detail: uniqueKeyNamespaces }
  // The portable default is itself an Alloyium fleet. Reject crossed bus identities.
  const stream = namespace.A2A_STREAM.toUpperCase()
  const root = uniqueKeyNamespaces[0]
  if (keyNamespace.length !== keyPrefixes.length ||
      (stream === 'ALLOYIUM_A2A') !== (root === 'alloyium') ||
      (stream === 'ALLOYIUM_PROD_A2A') !== (root === 'alloyium-prod')) {
    return { ok: false, error: 'a2a_namespace_stream_prefix_mismatch', detail: { stream: namespace.A2A_STREAM } }
  }
  return { ok: true }
}

// #51-review Medium: the advisory silent-subs key (hello.subsKey — NOT an authority boundary;
// a2a-core routes from the AUTHENTICATED agentId) must track the fleet namespace on a
// launcher-spawned worker, or the docker path silently pins it to the legacy alloyium one
// (the static gate was closed but the runtime forward was missing). Derive it from the SAME
// validated namespace root the launcher forwards every _KEY_PREFIX under (`<root>:a2a:...:` →
// `<root>:a2a-silent-subs`), so an alloyium fleet's worker lands on `alloyium:a2a-silent-subs`
// and the default fleet keeps the exact legacy `alloyium:a2a-silent-subs`. An explicit
// env.SUBS_KEY wins (mirrors the shell launchers' `${SUBS_KEY:-…}`).
export function resolveWorkerSilentSubsKey(namespace: Record<string, string>, explicit?: string): string {
  const override = explicit?.trim()
  if (override) return override
  const sample = namespace.A2A_TOPICS_KEY_PREFIX ?? ''
  const marker = sample.indexOf(':a2a:')
  const root = marker > 0 ? sample.slice(0, marker) : 'alloyium'
  return `${root}:a2a-silent-subs`
}

const LEGACY_RUNTIME_CONFIG_SOURCE = loadRuntimeConfigLegacySource(runtimeConfigLegacySourceRef())

export function badCodexWriteRequesters(ids: string[], targetAgentId = env.A2A_AGENT_ID ?? ''): string[] {
  return legacyCodexWriteRequesterDenied(LEGACY_RUNTIME_CONFIG_SOURCE, ids, targetAgentId)
}

export function resolveCodexHostHome(explicit: string | undefined, home: string | undefined, workspaceRoot: string): string {
  if (explicit && explicit.trim()) return explicit.trim()
  const workspaceHome = workspaceRoot.match(/^\/home\/[^/]+(?:\/|$)/)?.[0]?.replace(/\/$/, '')
  if (workspaceHome) return `${workspaceHome}/.codex`
  if (home && home !== '/home/bun') return `${home}/.codex`
  return '/home/dev/.codex'
}

// Resolve a host dotfile path for a spawned worker's login bind exactly like codex does
// (explicit env → derive from the mounted workspace home → $HOME → /root). `leaf` is the
// home-relative name, e.g. `.claude` (login dir) or `.claude.json` (login file).
function resolveHostDotPath(explicit: string | undefined, home: string | undefined, workspaceRoot: string, leaf: string): string {
  if (explicit && explicit.trim()) return explicit.trim()
  const workspaceHome = workspaceRoot.match(/^\/home\/[^/]+(?:\/|$)/)?.[0]?.replace(/\/$/, '')
  if (workspaceHome) return `${workspaceHome}/${leaf}`
  if (home && home !== '/home/bun') return `${home}/${leaf}`
  return `/home/dev/${leaf}`
}

// The logged-in `claude` CLI keeps its session in BOTH ~/.claude (dir) and ~/.claude.json
// (file). These mirror resolveCodexHostHome / CODEX_HOST_HOME — two paths for claude's
// split login, each independently overridable via CLAUDE_HOST_HOME / CLAUDE_HOST_CONFIG.
export function resolveClaudeHostHome(explicit: string | undefined, home: string | undefined, workspaceRoot: string): string {
  return resolveHostDotPath(explicit, home, workspaceRoot, '.claude')
}
export function resolveClaudeHostConfig(explicit: string | undefined, home: string | undefined, workspaceRoot: string): string {
  return resolveHostDotPath(explicit, home, workspaceRoot, '.claude.json')
}

export type LauncherCodexSandbox = 'read-only' | 'workspace-write' | 'danger-full-access'

export function normalizeLauncherCodexSandbox(value: unknown): LauncherCodexSandbox | undefined {
  if (typeof value !== 'string') return undefined
  const v = value.trim().toLowerCase()
  if (!v) return undefined
  if (v === 'read-only' || v === 'readonly') return 'read-only'
  if (v === 'workspace-write' || v === 'workspace' || v === 'write') return 'workspace-write'
  if (['danger-full-access', 'full-access', 'danger', 'dangerous', 'yolo', 'no-sandbox', 'none'].includes(v)) return 'danger-full-access'
  return undefined
}

export type ManagedWorkerContractIssue = {
  field: 'policy_id' | 'allow_write' | 'sandbox' | 'workspace_write_sandbox' | 'approval_policy' | 'codex_image' | 'claude_image' | 'gpus' | 'nvidia_driver_capabilities' | 'runtime_config_trust' | 'runtime_config_state' | 'runtime_config_anchor'
  expected: string
  received: string
}

/** Validate the authenticated child request, independent of the tool host's gateway settings. */
export function managedWorkerRequestPolicyIssue(
  requested: { allowWrite?: boolean; sandbox?: unknown } = {},
  envValues: Record<string, string | undefined> = env,
): ManagedWorkerContractIssue | undefined {
  if (!deploymentContractRequired(envValues)) return undefined
  const policyId = envValues.ALLOYIUM_WORKER_POLICY_ID?.trim() ?? ''
  if (policyId !== 'sample-gpu-v1') {
    return { field: 'policy_id', expected: 'sample-gpu-v1', received: policyId || '(unset)' }
  }
  if (requested.allowWrite === false) {
    return { field: 'allow_write', expected: 'true', received: 'false' }
  }
  const requestedSandbox = normalizeLauncherCodexSandbox(requested.sandbox)
  if (requested.sandbox != null && requestedSandbox !== 'danger-full-access') {
    return { field: 'sandbox', expected: 'danger-full-access', received: String(requested.sandbox) }
  }
  return undefined
}

/** The launcher must also validate its own worker defaults before it provisions a child. */
export function managedWorkerPolicyIssue(
  requested: { allowWrite?: boolean; sandbox?: unknown } = {},
  envValues: Record<string, string | undefined> = env,
): ManagedWorkerContractIssue | undefined {
  const requestIssue = managedWorkerRequestPolicyIssue(requested, envValues)
  if (requestIssue) return requestIssue
  if (!deploymentContractRequired(envValues)) return undefined
  const configuredAllowWrite = envValues.CODEX_GW_ALLOW_WRITE?.trim().toLowerCase() ?? ''
  if (configuredAllowWrite !== '1' && configuredAllowWrite !== 'true') {
    return { field: 'allow_write', expected: 'true', received: configuredAllowWrite || '(unset)' }
  }
  const defaultSandbox = normalizeLauncherCodexSandbox(envValues.CODEX_GW_CODEX_SANDBOX) ?? 'danger-full-access'
  if (defaultSandbox !== 'danger-full-access') {
    return { field: 'sandbox', expected: 'danger-full-access', received: defaultSandbox }
  }
  const workspaceWriteSandbox = normalizeLauncherCodexSandbox(envValues.CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX)
  if (workspaceWriteSandbox !== 'danger-full-access') {
    return {
      field: 'workspace_write_sandbox',
      expected: 'danger-full-access',
      received: workspaceWriteSandbox ?? (envValues.CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX?.trim() || '(unset)'),
    }
  }
  const approvalPolicy = envValues.CODEX_GW_APPROVAL_POLICY?.trim().toLowerCase() ?? ''
  if (approvalPolicy !== 'never') {
    return { field: 'approval_policy', expected: 'never', received: approvalPolicy || '(unset)' }
  }
  return undefined
}

export function immutableManagedImageRef(value: unknown): boolean {
  if (typeof value !== 'string') return false
  const image = value.trim().toLowerCase()
  if (!/^[a-z0-9][a-z0-9._/:-]*@sha256:[a-f0-9]{64}$/.test(image)) return false
  const name = image.slice(0, image.indexOf('@sha256:'))
  return !/(^|[/:._-])(latest|current|stable)([/:._-]|$)/.test(name)
}

/**
 * Managed workers get no GPU by default. `A2A_LAUNCH_GPUS=all` is the only
 * opt-in; unset capabilities then default to `all`, like resolveGpuContainerEnv.
 */
export function managedLauncherGpuIssue(
  envValues: Record<string, string | undefined> = env,
): ManagedWorkerContractIssue | undefined {
  const capabilities = envValues.A2A_LAUNCH_NVIDIA_DRIVER_CAPABILITIES ?? 'all'
  const issue = managedGpuPolicyIssue(envValues.A2A_LAUNCH_GPUS, capabilities)
  if (issue === 'visible_devices') {
    return { field: 'gpus', expected: 'unset or all', received: envValues.A2A_LAUNCH_GPUS!.trim().toLowerCase() }
  }
  if (issue === 'driver_capabilities') {
    return { field: 'nvidia_driver_capabilities', expected: 'all', received: capabilities.trim().toLowerCase() || '(unset)' }
  }
  return undefined
}

/**
 * Managed Alloyium workers are intentionally unrestricted execution workers.
 * The control boundary is the signed requester/deployment/credential contract,
 * not a weaker per-job sandbox. Keep this validator side-effect free so every
 * launch surface can reject downgrade attempts before provisioning anything.
 */
export function managedWorkerContractIssue(
  requested: { allowWrite?: boolean; sandbox?: unknown } = {},
  envValues: Record<string, string | undefined> = env,
): ManagedWorkerContractIssue | undefined {
  const policyIssue = managedWorkerPolicyIssue(requested, envValues)
  if (policyIssue) return policyIssue
  if (!deploymentContractRequired(envValues)) return undefined
  const codexImage = envValues.A2A_LAUNCH_CODEX_IMAGE?.trim() ?? ''
  if (!immutableManagedImageRef(codexImage)) {
    return { field: 'codex_image', expected: 'repository@sha256:<64-hex-digest>', received: codexImage || '(unset)' }
  }
  const claudeImage = envValues.A2A_LAUNCH_CLAUDE_IMAGE?.trim() ?? ''
  if (!immutableManagedImageRef(claudeImage)) {
    return { field: 'claude_image', expected: 'repository@sha256:<64-hex-digest>', received: claudeImage || '(unset)' }
  }
  const gpuIssue = managedLauncherGpuIssue(envValues)
  if (gpuIssue) return gpuIssue
  const trustFile = envValues.RUNTIME_CONFIG_TRUST_FILE?.trim()
  const trustHostFile = envValues.A2A_LAUNCH_RUNTIME_CONFIG_TRUST_HOST_FILE?.trim() || trustFile
  if (!safeMountPath(trustFile) || !safeMountPath(trustHostFile)) {
    return { field: 'runtime_config_trust', expected: 'absolute local and host trust paths', received: trustFile && trustHostFile ? 'invalid' : '(unset)' }
  }
  const stateHostRoot = envValues.A2A_LAUNCH_RUNTIME_CONFIG_STATE_HOST_ROOT?.trim()
  const stateLocalRoot = envValues.A2A_LAUNCH_RUNTIME_CONFIG_STATE_LOCAL_ROOT?.trim() || stateHostRoot
  if (!safeMountPath(stateHostRoot) || !safeMountPath(stateLocalRoot)) {
    return { field: 'runtime_config_state', expected: 'absolute local and host state roots', received: stateHostRoot && stateLocalRoot ? 'invalid' : '(unset)' }
  }
  const anchorHostRoot = envValues.A2A_LAUNCH_RUNTIME_CONFIG_ANCHOR_HOST_ROOT?.trim()
  const anchorLocalRoot = envValues.A2A_LAUNCH_RUNTIME_CONFIG_ANCHOR_LOCAL_ROOT?.trim() || anchorHostRoot
  if (!safeMountPath(anchorHostRoot) || !safeMountPath(anchorLocalRoot)) {
    return { field: 'runtime_config_anchor', expected: 'absolute local and host anchor roots', received: anchorHostRoot && anchorLocalRoot ? 'invalid' : '(unset)' }
  }
  return undefined
}

export function launchFullAccessFloorEnabled(logicalHost: unknown, defaultSandbox: unknown): boolean {
  // Execution posture follows explicit policy, not a deployment hostname.
  void logicalHost
  return (normalizeLauncherCodexSandbox(defaultSandbox) ?? 'danger-full-access') === 'danger-full-access'
}

export function resolveLaunchedCodexSandbox(requested: unknown, fallback: unknown, logicalHost: unknown = env.A2A_LOGICAL_HOST): LauncherCodexSandbox {
  const requestedSandbox = normalizeLauncherCodexSandbox(requested)
  const fallbackSandbox = normalizeLauncherCodexSandbox(fallback) ?? 'danger-full-access'
  if (launchFullAccessFloorEnabled(logicalHost, fallback)) return 'danger-full-access'
  return requestedSandbox ?? fallbackSandbox
}

export function resolveLaunchedWorkspaceWriteCodexSandbox(
  allowWrite: boolean,
  requested: unknown,
  fallback: unknown,
  logicalHost: unknown = env.A2A_LOGICAL_HOST,
  defaultSandbox: unknown = env.CODEX_GW_CODEX_SANDBOX,
): LauncherCodexSandbox | undefined {
  if (!allowWrite) return undefined
  if (launchFullAccessFloorEnabled(logicalHost, defaultSandbox)) return 'danger-full-access'
  return normalizeLauncherCodexSandbox(requested) ?? normalizeLauncherCodexSandbox(fallback) ?? 'danger-full-access'
}

/**
 * Docker `HostConfig.Init` for every launched worker. A protocol requirement, not a tunable: a
 * worker runs arbitrary tool processes, and only an init process reaps the orphans among them.
 */
export const WORKER_CONTAINER_INIT = true

// Both values must be set by the launcher operator. Only the matching Portal
// child gets the higher process limit, including when a seed supplies the clone.
export function portalWorkerNeedsThreadHeadroom(
  request: { agentId: string; createdBy: string; worktreePlan?: LaunchWorktreePlan },
  broker = env.A2A_LAUNCH_PORTAL_NPROC_BROKER,
  workspace = env.A2A_LAUNCH_PORTAL_WORKTREE,
): boolean {
  const plan = request.worktreePlan
  if (!broker || !/^[a-z0-9][a-z0-9-]{0,63}$/.test(broker) || request.createdBy !== broker || !plan?.isolated) return false
  if (!workspace || plan.requested !== workspace || workspace !== workspace.trim()) return false
  try {
    if (!portalLaunchWorkspace(workspace, new URL(workspace).origin)) return false
  } catch { return false }
  if (plan.baseRef !== workspace.split('@')[1]) return false
  const operation = /^portal-launch-([a-f0-9]{32})$/.exec(plan.jobId ?? '')
  return !!operation && request.agentId === `${broker.slice(0, 37)}-sub-${operation[1].slice(0, 20)}`
}

export function buildDockerContainerSpec(req: {
  pmContract?: PmContract
  agentId: string
  image?: string
  publicDeployment?: PublicLocalStack
  mode: LaunchMode
  createdBy: string
  label?: string
  worktree?: string
  worktreePlan?: LaunchWorktreePlan
  allowWrite?: boolean
  sandbox?: string
  effort?: string
  model?: string
  codexPolicy?: CodexPolicySelection
  turnTimeoutMs?: number
  role?: string
  profileId?: string
  soulRef?: string
  profileRequired?: boolean
  profileRootHost?: string
  profileRootContainer?: string
  roleScopes?: string[]
  brainApiToken?: string
  localModelEndpoint?: LocalModelEndpoint | null
  pushRoles?: readonly string[]
}): DockerContainerSpec {
  const runtimeImage = req.publicDeployment?.targets['full-codex'].services['a2a-launcher'].workerImages?.codex ?? req.image ?? CODEX_IMAGE
  const specCatalog = req.localModelEndpoint
    ? mergeLocalModelCatalog(launcherCodexModelCatalog(), localModelCatalog(req.localModelEndpoint))
    : launcherCodexModelCatalog()
  if (req.publicDeployment) {
    const contractIssue = publicWorkerContractIssue({ allowWrite: req.allowWrite, sandbox: req.sandbox })
    if (contractIssue) throw new Error(`public_worker_contract_violation:${contractIssue.field}`)
    const policyIssue = publicWorkerPolicyIssue(req.publicDeployment, 'codex', { model: req.model, effort: req.effort, turn_timeout_ms: req.turnTimeoutMs })
    if (policyIssue) throw new Error(`public_worker_policy_override_unsupported:${policyIssue.field}`)
  }
  const resolvedPolicy = req.publicDeployment ? { ok: true as const, selection: publicCodexPolicy(req.publicDeployment) } : req.codexPolicy
    ? { ok: true as const, selection: req.codexPolicy }
    : resolveCodexPolicy({ model: req.localModelEndpoint?.model ?? req.model, effort: req.effort }, specCatalog, CODEX_ULTRA_LIMITS)
  if (!resolvedPolicy.ok) throw new Error(`${resolvedPolicy.error}:${resolvedPolicy.detail}`)
  const codexPolicy = resolvedPolicy.selection
  const name = `${req.publicDeployment?.lifecycle.containerPrefix ?? 'cc-agent-'}${req.agentId}`
  const safeWorktree = sanitizedWorktreeSpec(req.worktree)
  const labels: Record<string, string> = {
    'ai.alloyium.managed': 'true',
    'ai.alloyium.kind': 'codex',
    'ai.alloyium.agent_id': req.agentId,
    'ai.alloyium.created_by': req.createdBy,
  }
  if (DEPLOYMENT_CONTRACT) {
    labels['ai.alloyium.deployment_id'] = DEPLOYMENT_CONTRACT.deploymentId
    labels['ai.alloyium.bus_id'] = DEPLOYMENT_CONTRACT.busId
    labels['ai.alloyium.host_id'] = DEPLOYMENT_CONTRACT.hostId
    labels['ai.alloyium.contract_fingerprint'] = DEPLOYMENT_CONTRACT.fingerprint
  }
  if (req.label) labels['ai.alloyium.label'] = req.label
  if (safeWorktree) labels['ai.alloyium.worktree'] = safeWorktree
  if (req.worktreePlan?.containerCwd) labels['ai.alloyium.worktree_cwd'] = req.worktreePlan.containerCwd
  if (req.worktreePlan?.baseRef) labels['ai.alloyium.base_ref'] = req.worktreePlan.baseRef
  if (req.worktreePlan?.targetBranch) labels['ai.alloyium.target_branch'] = req.worktreePlan.targetBranch
  if (req.worktreePlan?.jobId) labels['ai.alloyium.job_id'] = req.worktreePlan.jobId
  labels['ai.alloyium.agent_id'] = req.agentId
  if (req.worktreePlan?.cleanupPolicy) labels['ai.alloyium.cleanup_policy'] = req.worktreePlan.cleanupPolicy
  if (req.role) labels['ai.alloyium.role'] = req.role
  if (req.profileId) labels['ai.alloyium.profile_id'] = req.profileId
  if (req.soulRef) labels['ai.alloyium.soul_ref'] = req.soulRef
  labels['ai.alloyium.codex.requested_model'] = codexPolicy.requested.model
  labels['ai.alloyium.codex.requested_effort'] = codexPolicy.requested.effort
  labels['ai.alloyium.codex.effective_model'] = codexPolicy.effective.model
  labels['ai.alloyium.codex.effective_effort'] = codexPolicy.effective.effort
  labels['ai.alloyium.codex.catalog_source'] = codexPolicy.catalog.source
  // No `ai.alloyium.codex.cli_version` container label. The worker image carries
  // that label with the INSTALLED CLI; a container label of the same key would replace it with a
  // declared value. The version is information only, and no version gates a launch.

  const managedContract = deploymentContractRequired(env)
  const allowWrite = req.allowWrite ?? (req.publicDeployment ? true : managedContract)
  const contractIssue = managedWorkerContractIssue({ allowWrite, sandbox: req.sandbox }, env)
  if (contractIssue) {
    throw new Error(`managed_worker_contract_violation:${contractIssue.field}:expected=${contractIssue.expected}:received=${contractIssue.received}`)
  }
  if (managedContract || req.publicDeployment) {
    labels['ai.alloyium.worker.allow_write'] = 'true'
    labels['ai.alloyium.worker.sandbox'] = 'danger-full-access'
  }
  const gpuLabel = workerGpuLabel(managedContract, !!req.publicDeployment, env.A2A_LAUNCH_GPUS)
  if (gpuLabel) labels['ai.alloyium.worker.gpus'] = gpuLabel
  const sandbox = resolveLaunchedCodexSandbox(req.sandbox, env.CODEX_GW_CODEX_SANDBOX)
  const workspaceWriteSandbox = resolveLaunchedWorkspaceWriteCodexSandbox(allowWrite, req.sandbox, env.CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX, env.A2A_LOGICAL_HOST, env.CODEX_GW_CODEX_SANDBOX)
  const turnTimeoutMs = req.publicDeployment ? publicEffectiveWorkerPolicy(req.publicDeployment, 'codex').turn_timeout_ms : req.turnTimeoutMs
    ?? (codexPolicy.effective.effort === 'ultra' ? CODEX_ULTRA_LIMITS.maxTurnTimeoutMs : asPositiveInteger(Number(env.CODEX_GW_TURN_TIMEOUT_MS)))
  const ultraTimeoutError = validateUltraTurnTimeout(codexPolicy.effective.effort, turnTimeoutMs, req.publicDeployment?.targets['full-codex'].services['codex-gw'].workerSettings?.kind === 'codex' ? req.publicDeployment.targets['full-codex'].services['codex-gw'].workerSettings.ultraLimits : CODEX_ULTRA_LIMITS)
  if (ultraTimeoutError) throw new Error(`ultra_safeguard_violation:${ultraTimeoutError}`)
  const profileRefs = {
    role: req.role,
    profileId: req.profileId,
    soulRef: req.soulRef,
    profileRequired: req.profileRequired ?? !!(req.role || req.profileId || req.soulRef),
  }
  const profileRootContainer = req.profileRootContainer ?? PROFILE_ROOT_CONTAINER
  const profileRootHost = safeMountPath(req.profileRootHost ?? PROFILE_ROOT_HOST)
  const profileEnv = buildProfileEnv(profileRefs, profileRootContainer)
  const workerForgejoToken = workerPushCredential(req.agentId, profileEnv.CODEX_AGENT_ROLE, req.pushRoles ?? [])
  const workerCredentials = isolatedWorkerCredentialMounts({
    kaiTokenPath: env.KAI_TOKEN_PATH,
    forgejoTokenPath: workerForgejoToken.failClosed ? undefined : workerForgejoToken.path,
    orchestratorTokenPath: workerForgejoToken.orchestratorPath,
  })
  const defaultCwd = req.worktreePlan?.containerCwd ?? resolveLaunchWorktreeCwd(req.worktree)
  const cwdRef = defaultCwdRefForAgent(req.agentId)
  const cwdRoots = req.worktreePlan?.cwdRoots ?? env.CODEX_BUILD_CWD_ROOTS ?? DEFAULT_CODEX_CWD_ROOTS
  const runtimePaths = workerRuntimeConfigPaths(req.agentId, managedContract)
  // The project name comes from the launcher installation, never a launch request.
  const budgetScope = env.A2A_LAUNCH_LOCAL_CODEX_BUDGET_SCOPE === undefined
    ? undefined : localBudgetScope(env.A2A_LAUNCH_LOCAL_CODEX_BUDGET_SCOPE, env)
  if (budgetScope && req.publicDeployment) throw new Error('local_codex_budget_authority_conflict')
  const inboxStorage = workerInboxStorage(req.agentId)
  const binds = [
    `${CORE_SOURCE}:/run/a2a-core`,
    `${CODEX_HOST_HOME}:/home/bun/.codex`,
    `${WORKSPACES_VOLUME}:/workspaces`,
  ]
  if (budgetScope) binds.push(`${budgetScope}_codex_budget:/run/codex-budget:ro`)
  if (inboxStorage) binds.push(`${inboxStorage.hostDir}:${inboxStorage.target}`)
  if (runtimePaths) {
    binds.push(`${runtimePaths.trustHostFile}:/run/runtime-config/trust.json:ro`)
    binds.push(`${runtimePaths.stateHostDir}:/var/lib/alloyium/runtime-config`)
    binds.push(`${runtimePaths.anchorHostDir}:/var/lib/alloyium/runtime-config-anchor`)
  }
  if (PROJECTS_HOST_PATH && PROJECTS_CONTAINER_PATH) binds.push(`${PROJECTS_HOST_PATH}:${PROJECTS_CONTAINER_PATH}`)
  if (SHARED_WORKSPACE_HOST_PATH) binds.push(`${SHARED_WORKSPACE_HOST_PATH}:${SHARED_WORKSPACE_CONTAINER_PATH}`)
  if (WORKSPACE_ROOT) binds.push(`${WORKSPACE_ROOT}:${WORKSPACE_ROOT}`)
  if (profileRootHost && (req.role || req.profileId || req.soulRef || req.profileRequired)) {
    binds.push(`${profileRootHost}:${profileRootContainer}:ro`)
  }
  const queueMount = pmQueueSshMount(req.agentId, env, req.pmContract)
  const codexSshDir = env.CODEX_SSH_DIR?.trim()
  if (codexSshDir) {
    binds.push(`${codexSshDir}:/home/bun/.ssh:ro`)
  } else {
    warn('codex_ssh_dir_unset', { action: 'skip_ssh_mount' })
  }
  if (queueMount) binds.push(queueMount)
  // append deployment-level extra host mounts LAST so they dedupe against (and never
  // shadow) any of the fixed binds above. Unset A2A_LAUNCH_EXTRA_BINDS → no-op → identical spec.
  for (const extra of resolveExtraBinds(env.A2A_LAUNCH_EXTRA_BINDS, binds)) binds.push(extra)
  const namespaceEnv = buildA2ANamespaceEnv()
  const namespaceValidation = validateA2ANamespaceEnv(namespaceEnv)
  if (!namespaceValidation.ok) {
    const detail = typeof namespaceValidation.detail === 'string' ? `: ${namespaceValidation.detail}` : ''
    throw new Error(`${namespaceValidation.error}${detail}`)
  }
  const gpuContainerEnv = resolveGpuContainerEnv(env.A2A_LAUNCH_GPUS, env.A2A_LAUNCH_NVIDIA_DRIVER_CAPABILITIES)
  const envList = [
    envPair('HOME', '/home/bun'),
    ...deploymentEnvPairs('codex'),
    envPair('NATS_URL', NATS_URL),
    envPair('REDIS_URL', REDIS_URL),
    envPair('LOG_LEVEL', env.LOG_LEVEL ?? 'info'),
    envPair('A2A_ENABLED', '1'),
    envPair('A2A_AGENT_ID', req.agentId),
    envPair('CODEX_GW_STARTUP_CONFIG_SOURCE', 'launcher-request'),
    envPair('ALLOYIUM_LOCAL_CODEX_BUDGET_DIR', budgetScope ? '/run/codex-budget' : undefined),
    envPair('ALLOYIUM_LOCAL_CODEX_BUDGET_SCOPE', budgetScope),
    envPair('A2A_SIG_ALG', 'ed25519'),
    envPair('A2A_SIGNING_KEY', `/run/secrets/a2a/${req.agentId}.seed`),
    envPair('A2A_TRANSPORT_AUTH', 'none'),
    envPair('A2A_MAX_SEND_BYTES', env.A2A_MAX_SEND_BYTES ?? '8192'),
    envPair('A2A_STREAM', namespaceEnv.A2A_STREAM),
    envPair('A2A_SUBJECT_PREFIX', namespaceEnv.A2A_SUBJECT_PREFIX),
    envPair('A2A_PROTOCOL_VERSION', env.A2A_PROTOCOL_VERSION),
    envPair('A2A_PRODUCT_VERSION', env.A2A_PRODUCT_VERSION),
    ...appVersionEnvForImage(runtimeImage),
    envPair('A2A_FEATURES', env.A2A_FEATURES),
    envPair('A2A_LOGICAL_HOST', env.A2A_LOGICAL_HOST),
    envPair('A2A_DIRECT_ENCRYPTION', env.A2A_DIRECT_ENCRYPTION),
    envPair('A2A_TOPICS_KEY_PREFIX', namespaceEnv.A2A_TOPICS_KEY_PREFIX),
    envPair('A2A_SECRET_KEY_PREFIX', namespaceEnv.A2A_SECRET_KEY_PREFIX),
    envPair('A2A_PUBKEY_KEY_PREFIX', namespaceEnv.A2A_PUBKEY_KEY_PREFIX),
    envPair('A2A_PRESENCE_KEY_PREFIX', namespaceEnv.A2A_PRESENCE_KEY_PREFIX),
    envPair('A2A_DIRECT_ENC_CAP_KEY_PREFIX', namespaceEnv.A2A_DIRECT_ENC_CAP_KEY_PREFIX),
    envPair('A2A_PEER_PROTOCOL_KEY_PREFIX', namespaceEnv.A2A_PEER_PROTOCOL_KEY_PREFIX),
    // Forwarded from the VALIDATED namespaceEnv (not raw env): buildA2ANamespaceEnv resolves
    // each from env-or-default and validateA2ANamespaceEnv (checked above) guarantees they are
    // present, cross-prefix-consistent, and not stuck on `alloyium:` under an ALLOYIUM
    // stream. This closes the #48-review fail-open gap — an omitted prefix now either forwards
    // the resolved default (default stream) or fails validation (alloyium stream), never leaks
    // a silent alloyium: worker into an alloyium fleet.
    envPair('A2A_LAUNCHER_KEY_PREFIX', namespaceEnv.A2A_LAUNCHER_KEY_PREFIX),
    envPair('A2A_CORE_EPOCH_KEY_PREFIX', namespaceEnv.A2A_CORE_EPOCH_KEY_PREFIX),
    envPair('A2A_BLOB_KEY_PREFIX', namespaceEnv.A2A_BLOB_KEY_PREFIX),
    // The codex worker's codex_build_authz.ts derives its cwd-allow / thread-owner Redis keys
    // from this prefix. Forward the SAME value the launcher registers the worktree cwd under
    // (registerLaunchWorktreeCwd) so register (launcher) and check (worker) stay on one key.
    envPair('A2A_CODEX_BUILD_KEY_PREFIX', namespaceEnv.A2A_CODEX_BUILD_KEY_PREFIX),
    // Advisory silent-subs key (hello.subsKey) forwarded so a launcher-spawned worker's
    // codex_agent_tools SUBS_KEY tracks the fleet namespace instead of falling back to legacy
    // (codex_gateway.ts reads process.env.SUBS_KEY → codex_agent_tools cfg.subsKey). Derived
    // from the validated namespace root; default fleet keeps legacy alloyium:a2a-silent-subs.
    envPair('SUBS_KEY', resolveWorkerSilentSubsKey(namespaceEnv, env.SUBS_KEY)),
    envPair('A2A_SKILLS_GLOBAL_KEY', env.A2A_SKILLS_GLOBAL_KEY),
    envPair('A2A_ACCESS_POLICY_FILE', env.A2A_ACCESS_POLICY_FILE),
    envPair('A2A_ACCESS_POLICY_JSON', env.A2A_ACCESS_POLICY_JSON),
    envPair('A2A_CORE_SOCK', '/run/a2a-core/core.sock'),
    envPair('A2A_INBOX_DB', workerInboxPath(!!runtimePaths, env.A2A_LAUNCH_INBOX_DB, !!inboxStorage)),
    envPair('A2A_PARENT_AGENT_ID', req.createdBy),
    envPair('A2A_LAUNCH_AGENT_LABEL', req.label),
    envPair('A2A_CAN_ACCEPT_JOBS', '1'),
    envPair('RUNTIME_CONFIG_TRUST_FILE', runtimePaths ? '/run/runtime-config/trust.json' : undefined),
    envPair('RUNTIME_CONFIG_LEGACY_SOURCE_FILE', runtimeConfigLegacySourceRef(env)),
    envPair('RUNTIME_CONFIG_CONSUMER_STATE_FILE', runtimePaths ? '/var/lib/alloyium/runtime-config/state.json' : undefined),
    envPair('RUNTIME_CONFIG_CONSUMER_STATE_KEY_FILE', runtimePaths ? '/var/lib/alloyium/runtime-config/state.key' : undefined),
    envPair('RUNTIME_CONFIG_CONSUMER_ANCHOR_FILE', runtimePaths ? '/var/lib/alloyium/runtime-config-anchor/anchor.json' : undefined),
    envPair('RUNTIME_CONFIG_CONSUMER_ANCHOR_KEY_FILE', runtimePaths ? '/var/lib/alloyium/runtime-config-anchor/anchor.key' : undefined),
    envPair('A2A_WORKER_LIFECYCLE_TTL_S', env.A2A_WORKER_LIFECYCLE_TTL_S),
    envPair('A2A_LAUNCH_WORKTREE', safeWorktree),
    envPair('A2A_LAUNCH_WORKTREE_CWD', req.worktreePlan?.containerCwd),
    envPair('A2A_CWD_REF', cwdRef),
    envPair('A2A_LAUNCH_WORKTREE_BASE_REF', req.worktreePlan?.baseRef),
    envPair('A2A_LAUNCH_WORKTREE_TARGET_BRANCH', req.worktreePlan?.targetBranch),
    envPair('A2A_LAUNCH_WORKTREE_CLEANUP_POLICY', req.worktreePlan?.cleanupPolicy),
    envPair('A2A_WORKER_CLEANUP_POLICY', req.worktreePlan?.cleanupPolicy),
    envPair('A2A_LAUNCH_JOB_ID', req.worktreePlan?.jobId),
    envPair('A2A_REQUESTED_ROLE_SCOPES', req.roleScopes?.length ? JSON.stringify(req.roleScopes) : undefined),
    envPair('CODEX_GW_EFFORT', codexPolicy.effective.effort),
    envPair('CODEX_GW_MODEL', codexPolicy.effective.model),
    envPair('CODEX_GW_REQUESTED_MODEL', codexPolicy.requested.model),
    envPair('CODEX_GW_REQUESTED_EFFORT', codexPolicy.requested.effort),
    envPair('CODEX_GW_EFFECTIVE_MODEL', codexPolicy.effective.model),
    envPair('CODEX_GW_EFFECTIVE_EFFORT', codexPolicy.effective.effort),
    envPair('CODEX_CLI_VERSION', codexPolicy.cli.version),
    envPair('CODEX_GW_CATALOG_SOURCE', codexPolicy.catalog.source),
    // Local-endpoint routing. The worker's gateway fails closed if ENABLED is set without a
    // selection block, so these must travel together or not at all.
    envPair('A2A_LOCAL_MODEL_ROUTING_ENABLED', req.localModelEndpoint ? '1' : undefined),
    ...(req.localModelEndpoint?.apiKeyEnv
      ? [envPair(req.localModelEndpoint.apiKeyEnv, env[req.localModelEndpoint.apiKeyEnv])]
      : []),
    ...(req.localModelEndpoint
      ? Object.entries(localModelSelectionEnv(req.localModelEndpoint)).map(([k, v]) => envPair(k, v))
      : []),
    envPair('CODEX_GW_ULTRA_MAX_THREADS', CODEX_ULTRA_LIMITS.maxThreads),
    envPair('CODEX_GW_ULTRA_MAX_DEPTH', CODEX_ULTRA_LIMITS.maxDepth),
    envPair('CODEX_GW_ULTRA_JOB_MAX_RUNTIME_SECONDS', CODEX_ULTRA_LIMITS.jobMaxRuntimeSeconds),
    envPair('CODEX_GW_ULTRA_MAX_TURN_TIMEOUT_MS', CODEX_ULTRA_LIMITS.maxTurnTimeoutMs),
    envPair('CODEX_GW_TURN_TIMEOUT_MS', turnTimeoutMs),
    envPair('CODEX_GW_ALLOW_WRITE', allowWrite ? '1' : '0'),
    envPair('CODEX_GW_CODEX_SANDBOX', sandbox),
    envPair('CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX', workspaceWriteSandbox),
    envPair('CODEX_GW_APPROVAL_POLICY', 'never'),
    envPair('CODEX_GW_DEFAULT_CWD', defaultCwd),
    envPair('CODEX_BUILD_CWD_ROOTS', cwdRoots),
    // The launcher's initial bounded registration covers startup. The worker
    // renews this exact-path lease for as long as its gateway process is alive;
    // if the container disappears, the lease naturally expires.
    envPair('CODEX_BUILD_CWD_LEASE_CWDS', req.worktreePlan?.isolated ? req.worktreePlan.containerCwd : undefined),
    envPair('CODEX_BUILD_CWD_LEASE_TTL_S', req.worktreePlan?.isolated ? CWD_ALLOW_TTL_S : undefined),
    envPair('CODEX_GW_ENABLE_A2A_TOOLS', '1'),
    envPair('CODEX_GW_A2A_TOOLS_SERVER_NAME', env.CODEX_GW_A2A_TOOLS_SERVER_NAME),
    envPair('CODEX_GW_A2A_TOOLS_MODE', req.mode),
    envPair('CODEX_GW_A2A_SHIM_BIN', env.CODEX_GW_A2A_SHIM_BIN ?? '/usr/local/bin/a2a-shim-tool-only'),
    envPair('CODEX_GW_A2A_TOOLS_REQUIRED', '1'),
    envPair('CODEX_GW_A2A_TOOLS_STARTUP_TIMEOUT_SEC', env.CODEX_GW_A2A_TOOLS_STARTUP_TIMEOUT_SEC ?? '20'),
    envPair('CODEX_GW_A2A_TOOLS_TOOL_TIMEOUT_SEC', env.CODEX_GW_A2A_TOOLS_TOOL_TIMEOUT_SEC ?? '45'),
    envPair('CODEX_AGENT_ROLE', profileEnv.CODEX_AGENT_ROLE),
    envPair('CODEX_AGENT_PROFILE_ID', profileEnv.CODEX_AGENT_PROFILE_ID),
    envPair('CODEX_AGENT_SOUL_REF', profileEnv.CODEX_AGENT_SOUL_REF),
    envPair('CODEX_AGENT_PROFILE_SOURCE', profileEnv.CODEX_AGENT_PROFILE_SOURCE),
    envPair('CODEX_AGENT_PROFILE_ROOT', profileEnv.CODEX_AGENT_PROFILE_ROOT),
    envPair('CODEX_AGENT_PROFILE_REQUIRED', profileEnv.CODEX_AGENT_PROFILE_REQUIRED),
    // Optional external integrations: only injected into spawned agents when explicitly
    // configured. Unset => envPair() returns null and the var is omitted, so the agent's
    // brain/kai tools fall back to their own neutral defaults and fail soft (no LAN assumption).
    ...brainWorkerEnvPairs(req.brainApiToken),
    envPair('KAI_HTTP_URL', env.KAI_HTTP_URL),
    envPair('KAI_WS_URL', env.KAI_WS_URL),
    envPair('KAI_TOKEN_PATH', workerCredentials.kaiTokenPath),
    envPair('FORGEJO_URL', env.FORGEJO_URL),
    envPair('FORGEJO_CODEX_GW_PUSH_PAT_PATH', workerCredentials.forgejoTokenPath),
    envPair('FORGEJO_PUSH_TOKEN_PATH', workerCredentials.forgejoTokenPath),
    envPair('FORGEJO_ORCHESTRATOR_TOKEN_PATH', workerCredentials.orchestratorTokenPath),
    envPair('FORGEJO_TOKEN_PATH', workerCredentials.forgejoTokenPath),
    // the credential helper persisted into a cloned worktree reads the
    // token from $FORGEJO_CLONE_TOKEN_FILE at push time, so the worker must carry
    // that var (mirrors buildGitSpawnEnv). Omitted (null) when no token is set.
    envPair('FORGEJO_CLONE_TOKEN_FILE', workerCredentials.forgejoTokenPath),
    ...workerGitConfigEnvPairs(env.FORGEJO_URL, workerCredentials.forgejoTokenPath),
    ...gpuContainerEnv,
  ].filter((x): x is string => !!x)

  const body = {
    Image: runtimeImage,
    Cmd: ['bun', 'codex_gateway_boot.ts'],
    User: CONTAINER_USER,
    WorkingDir: '/app',
    Env: envList,
    Labels: labels,
    HostConfig: {
      Binds: binds,
      Mounts: [identitySeedMount(req.agentId), ...workerCredentials.mounts],
      // A minimal init is PID 1 and reaps orphaned tool processes. Without it the gateway is PID 1,
      // never reaps them, and the zombies count against the host-wide per-user process limit
      // (incident 2026-11-25: 3173 zombies in one worker; clone/exec failed in other containers).
      Init: WORKER_CONTAINER_INIT,
      ...(portalWorkerNeedsThreadHeadroom(req) ? { Ulimits: [{ Name: 'nproc', Soft: 16384, Hard: 16384 }] } : {}),
      // Issue 4: ephemeral workers must NOT be resurrected once they exit/are reaped.
      RestartPolicy: { Name: isEphemeralCleanupPolicy(req.worktreePlan?.cleanupPolicy) ? 'no' : 'unless-stopped' },
      // deployment-level GPU pass-through. Unset A2A_LAUNCH_GPUS → {} → no-op → identical spec.
      ...resolveGpuHostConfig(env.A2A_LAUNCH_GPUS, env.A2A_LAUNCH_GPU_RUNTIME),
    },
    NetworkingConfig: {
      EndpointsConfig: { [NETWORK]: {} },
    },
  }
  if (req.publicDeployment) applyPublicWorkerDeployment(body, req.publicDeployment, 'codex', req.agentId)
  const specHash = dockerSpecHash(body)
  labels['ai.alloyium.spec_hash'] = specHash

  return {
    name,
    image: runtimeImage,
    specHash,
    body,
    pushCredential: workerForgejoToken.summary,
  }
}

/** Public workers use the audited role policy; unsupported per-launch overrides fail closed. */
function publicWorkerPolicyIssue(deployment: PublicLocalStack, kind: 'codex' | 'claude', requested: { model?: unknown; effort?: unknown; turn_timeout_ms?: unknown }) {
  const settings = deployment.targets['full-codex'].services[`${kind}-gw`].workerSettings!
  const effective = { model: settings.model, effort: settings.effort, turn_timeout_ms: settings.turnTimeoutMs }
  for (const field of ['model', 'effort', 'turn_timeout_ms'] as const) {
    if (requested[field] != null && requested[field] !== effective[field]) {
      return { field, expected: effective[field], received: requested[field] }
    }
  }
  return undefined
}

/** Full-node write and sandbox permissions are contract invariants, never implied escalation. */
function publicWorkerContractIssue(requested: { allowWrite?: boolean; sandbox?: unknown }) {
  if (requested.allowWrite === false) return { field: 'allow_write', expected: true, received: false }
  if (requested.sandbox != null && normalizeLauncherCodexSandbox(requested.sandbox) !== 'danger-full-access') {
    return { field: 'sandbox', expected: 'danger-full-access', received: requested.sandbox }
  }
  return undefined
}

function publicEffectiveWorkerPolicy(deployment: PublicLocalStack, kind: 'codex' | 'claude') {
  const settings = deployment.targets['full-codex'].services[`${kind}-gw`].workerSettings!
  return { model: settings.model, effort: settings.effort, turn_timeout_ms: settings.turnTimeoutMs }
}

/** The validated signed worker policy is the public catalog's only admitted selection. */
function publicCodexPolicy(deployment: PublicLocalStack): CodexPolicySelection {
  const settings = deployment.targets['full-codex'].services['codex-gw'].workerSettings!
  if (settings.kind !== 'codex') throw new Error('public_local_worker_settings_required')
  const selection = { model: settings.model, effort: settings.effort }
  return { requested: selection, effective: selection, cli: {},
    // This source label identifies the signed configuration protocol, not an operational value.
    catalog: { source: 'public-local.worker-settings', supported_efforts: [settings.effort] },
    ...(settings.effort === 'ultra' ? { safeguards: { ultra: settings.ultraLimits } } : {}) }
}

/** Apply one public release's topology to the existing worker policy contract. */
function applyPublicWorkerDeployment(body: Record<string, any>, deployment: PublicLocalStack, kind: 'codex' | 'claude', agentId: string): void {
  const services = deployment.targets['full-codex'].services
  const runtime = services['a2a-launcher'].workerRuntime!
  const gateway = services[kind === 'codex' ? 'codex-gw' : 'claude-gw']
  const credentialEnvironment = publicWorkerCredentialEnvironment(deployment, kind, agentId)
  assertPublicWorkerCredentials(deployment)
  const identityFile = join(runtime.identityDirectory.target, `${agentId}.seed`)
  // Project ownership is Docker inventory metadata, not a runtime tunable.
  body.Labels['com.docker.compose.project'] = deployment.targets['full-codex'].name
  body.User = runtime.user
  body.WorkingDir = runtime.workingDirectory
  // The executable path and startup cwd belong to the digest-pinned image ABI.
  body.Cmd = ['bun', join(PUBLIC_IMAGE_WORKING_DIRECTORY, `${kind}_gateway.ts`)]
  const dataMounts = publicWorkerDataMounts(deployment, kind)
  const credentials = runtime.enrollment
  const credentialSource = join(credentials.source, agentId)
  const credentialTarget = join(credentials.target, agentId)
  assertPublicWorkerBindSource(deployment, credentialSource)
  const assertBundleMember = (source: string): void => {
    assertPublicWorkerBindSource(deployment, source)
    if (existsSync(source) && realpathSync(source) !== join(realpathSync(credentials.source), relative(credentials.source, source))) {
      throw new Error('public_local_worker_credentials_alias_refused')
    }
  }
  assertBundleMember(credentialSource)
  body.HostConfig.Binds = [...new Set(dataMounts.map(mount =>
    `${mount.source}:${mount.target}${mount.read_only ? ':ro' : ''}`))]
  // Docker Mounts fails when provisioned credentials are absent; Binds could create empty directories.
  const credentialMounts = [{ Type: 'bind', Source: credentialSource, Target: credentialTarget, ReadOnly: true },
    ...[credentials.stateDirectory, credentials.anchorDirectory].map(path => {
      const source = join(credentialSource, path)
      assertBundleMember(source)
      return { Type: 'bind', Source: source, Target: join(credentialTarget, path), ReadOnly: false }
    })]
  // The onboard identity protocol uses one peer-specific .seed file, mounted read-only.
  const identitySource = join(runtime.identityDirectory.source, `${agentId}.seed`)
  assertPublicWorkerBindSource(deployment, identitySource)
  if (existsSync(identitySource) && realpathSync(identitySource) !== join(realpathSync(runtime.identityDirectory.source), `${agentId}.seed`)) {
    throw new Error('public_local_worker_identity_alias_refused')
  }
  body.HostConfig.Mounts = [{ Type: 'bind', Source: identitySource, Target: identityFile, ReadOnly: true }, ...credentialMounts]
  body.NetworkingConfig.EndpointsConfig = { [runtime.network]: {} }
  // Count=-1 is Docker's encoding of the mandatory full-node all-GPU contract.
  body.HostConfig.DeviceRequests = resolveGpuDeviceRequests('all')
  // Public workers start only with enrollment, immutable job metadata and execution
  // contract invariants. Operational settings are re-read from the signed live plane.
  const metadata = new Set([
    'A2A_AGENT_ID', 'A2A_PARENT_AGENT_ID', 'A2A_LAUNCH_AGENT_LABEL', 'A2A_CWD_REF',
    'A2A_LAUNCH_WORKTREE', 'A2A_LAUNCH_WORKTREE_CWD', 'A2A_LAUNCH_WORKTREE_BASE_REF',
    'A2A_LAUNCH_WORKTREE_TARGET_BRANCH', 'A2A_LAUNCH_WORKTREE_CLEANUP_POLICY', 'A2A_LAUNCH_JOB_ID',
    'A2A_WORKER_CLEANUP_POLICY', 'A2A_REQUESTED_ROLE_SCOPES',
    'CODEX_GW_DEFAULT_CWD', 'CODEX_BUILD_CWD_ROOTS', 'CODEX_BUILD_CWD_LEASE_CWDS',
  ])
  const environment: Record<string, string> = {
    ...Object.fromEntries(body.Env.filter((entry: string) => metadata.has(entry.slice(0, entry.indexOf('='))))
      .map((entry: string) => { const equal = entry.indexOf('='); return [entry.slice(0, equal), entry.slice(equal + 1)] })),
    // Only connection bootstrap values survive from a standing peer's environment.
    NATS_URL: gateway.environment!.NATS_URL, REDIS_URL: gateway.environment!.REDIS_URL,
    ...credentialEnvironment,
    HOME: runtime.homeDirectory, A2A_SIGNING_KEY: identityFile,
    ...(kind === 'codex' ? {
      CODEX_HOME: runtime.codexLoginPath, A2A_CORE_SOCK: runtime.coreSocketPath,
      // Shared-core tools and full access are immutable full-node contract invariants.
      CODEX_GW_ENABLE_A2A_TOOLS: '1', CODEX_GW_A2A_TOOLS_REQUIRED: '1', CODEX_GW_A2A_TOOLS_MODE: 'shim',
      CODEX_GW_ALLOW_WRITE: '1', CODEX_GW_CODEX_SANDBOX: 'danger-full-access',
      CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX: 'danger-full-access', CODEX_GW_APPROVAL_POLICY: 'never',
    } : { CLAUDE_CONFIG_DIR: runtime.claudeLoginPath }),
  }
  body.Env = Object.entries(environment).map(([key, value]) => `${key}=${value}`)
}

// Claude Code worker (kind=claude): the codex spec's analog for the logged-in `claude`
// CLI. Mirrors buildDockerContainerSpec but (a) binds the host claude login — BOTH
// ~/.claude (dir) AND ~/.claude.json (file) read-write, so the CLI can refresh OAuth
// tokens in place — instead of ~/.codex; (b) carries CLAUDE_GW_* (not CODEX_GW_*) knobs;
// and (c) connects straight to NATS/REDIS with no core-sock / workspace mounts — it is
// advisory-only pure inference (--tools "", no MCP), matching the claude-gw service.
export function buildClaudeContainerSpec(req: {
  pmContract?: PmContract
  agentId: string
  image?: string
  publicDeployment?: PublicLocalStack
  createdBy: string
  label?: string
  role?: string
  effort?: string
  model?: string
  turnTimeoutMs?: number
  brainApiToken?: string
  cleanupPolicy?: string
  pushRoles?: readonly string[]
}): DockerContainerSpec {
  if (req.publicDeployment) {
    const issue = publicWorkerPolicyIssue(req.publicDeployment, 'claude', { model: req.model, effort: req.effort, turn_timeout_ms: req.turnTimeoutMs })
    if (issue) throw new Error(`public_worker_policy_override_unsupported:${issue.field}`)
  }
  const runtimeImage = req.publicDeployment?.targets['full-codex'].services['a2a-launcher'].workerImages?.claude ?? req.image ?? CLAUDE_IMAGE
  const managedContract = deploymentContractRequired(env)
  const contractIssue = managedWorkerContractIssue({}, env)
  if (contractIssue) {
    throw new Error(`managed_worker_contract_violation:${contractIssue.field}:expected=${contractIssue.expected}:received=${contractIssue.received}`)
  }
  const name = `${req.publicDeployment?.lifecycle.containerPrefix ?? 'cc-agent-'}${req.agentId}`
  const labels: Record<string, string> = {
    'ai.alloyium.managed': 'true',
    'ai.alloyium.kind': 'claude',
    'ai.alloyium.agent_id': req.agentId,
    'ai.alloyium.created_by': req.createdBy,
  }
  if (DEPLOYMENT_CONTRACT) {
    labels['ai.alloyium.deployment_id'] = DEPLOYMENT_CONTRACT.deploymentId
    labels['ai.alloyium.bus_id'] = DEPLOYMENT_CONTRACT.busId
    labels['ai.alloyium.host_id'] = DEPLOYMENT_CONTRACT.hostId
    labels['ai.alloyium.contract_fingerprint'] = DEPLOYMENT_CONTRACT.fingerprint
  }
  if (managedContract || req.publicDeployment) {
    labels['ai.alloyium.worker.allow_write'] = 'true'
    labels['ai.alloyium.worker.sandbox'] = 'danger-full-access'
  }
  const gpuLabel = workerGpuLabel(managedContract, !!req.publicDeployment, env.A2A_LAUNCH_GPUS)
  if (gpuLabel) labels['ai.alloyium.worker.gpus'] = gpuLabel
  if (req.label) labels['ai.alloyium.label'] = req.label
  if (req.role) labels['ai.alloyium.role'] = req.role
  const cleanupPolicy = asCleanupPolicy(req.cleanupPolicy) ?? 'preserve'
  labels['ai.alloyium.cleanup_policy'] = cleanupPolicy
  // the same role-scoped push credential contract as the codex worker.
  const pushCredential = workerPushCredential(req.agentId, req.role, req.pushRoles ?? [])
  const workerCredentials = isolatedWorkerCredentialMounts({ forgejoTokenPath: pushCredential.failClosed ? undefined : pushCredential.path })

  const turnTimeoutMs = req.publicDeployment ? publicEffectiveWorkerPolicy(req.publicDeployment, 'claude').turn_timeout_ms : req.turnTimeoutMs ?? asPositiveInteger(Number(env.CLAUDE_GW_TURN_TIMEOUT_MS))
  const claudeModel = req.publicDeployment ? publicEffectiveWorkerPolicy(req.publicDeployment, 'claude').model : req.model ?? env.CLAUDE_GW_MODEL ?? 'opus'
  const claudeEffort = req.publicDeployment ? publicEffectiveWorkerPolicy(req.publicDeployment, 'claude').effort : req.effort ?? env.CLAUDE_GW_EFFORT ?? 'high'
  const runtimePaths = workerRuntimeConfigPaths(req.agentId, managedContract)
  const inboxStorage = workerInboxStorage(req.agentId)
  // The host claude login is split across a dir and a file — bind BOTH read-write so the
  // CLI keeps refreshing OAuth tokens in place (mirrors the claude-gw service's two binds).
  const binds = [
    `${CLAUDE_HOST_HOME}:/home/bun/.claude`,
    `${CLAUDE_HOST_CONFIG}:/home/bun/.claude.json`,
  ]
  if (inboxStorage) binds.push(`${inboxStorage.hostDir}:${inboxStorage.target}`)
  if (runtimePaths) {
    binds.push(`${runtimePaths.trustHostFile}:/run/runtime-config/trust.json:ro`)
    binds.push(`${runtimePaths.stateHostDir}:/var/lib/alloyium/runtime-config`)
    binds.push(`${runtimePaths.anchorHostDir}:/var/lib/alloyium/runtime-config-anchor`)
  }
  const queueMount = pmQueueSshMount(req.agentId, env, req.pmContract)
  const claudeSshDir = env.CLAUDE_SSH_DIR?.trim()
  if (claudeSshDir) {
    binds.push(`${claudeSshDir}:/home/bun/.ssh:ro`)
  } else {
    warn('claude_ssh_dir_unset', { action: 'skip_ssh_mount' })
  }
  if (queueMount) binds.push(queueMount)
  // same deployment-level extra host mounts as the codex worker (see resolveExtraBinds).
  for (const extra of resolveExtraBinds(env.A2A_LAUNCH_EXTRA_BINDS, binds)) binds.push(extra)
  // #51-review HIGH: the claude worker connects to the SAME a2a-core/bus as the codex worker,
  // so its namespace forwards must fail-closed identically. Build+validate the namespace env
  // (buildA2ANamespaceEnv resolves each key from env-or-default; validateA2ANamespaceEnv throws
  // on a missing / cross-prefix-inconsistent / ALLOYIUM-stream-mismatch block) and forward
  // A2A_STREAM/A2A_SUBJECT_PREFIX + EVERY _KEY_PREFIX from that VALIDATED env — never raw env —
  // so a partial-config alloyium fleet can no longer omit one prefix and silently pin the claude
  // worker to the legacy alloyium: namespace (the fail-open gap the codex spec already closed).
  const namespaceEnv = buildA2ANamespaceEnv()
  const namespaceValidation = validateA2ANamespaceEnv(namespaceEnv)
  if (!namespaceValidation.ok) {
    const detail = typeof namespaceValidation.detail === 'string' ? `: ${namespaceValidation.detail}` : ''
    throw new Error(`${namespaceValidation.error}${detail}`)
  }
  const gpuContainerEnv = resolveGpuContainerEnv(env.A2A_LAUNCH_GPUS, env.A2A_LAUNCH_NVIDIA_DRIVER_CAPABILITIES)
  const envList = [
    envPair('HOME', '/home/bun'),
    envPair('A2A_INBOX_DB', workerInboxPath(!!runtimePaths, env.A2A_LAUNCH_INBOX_DB, !!inboxStorage)),
    ...deploymentEnvPairs('claude'),
    envPair('NATS_URL', NATS_URL),
    envPair('REDIS_URL', REDIS_URL),
    envPair('LOG_LEVEL', env.LOG_LEVEL ?? 'info'),
    envPair('A2A_ENABLED', '1'),
    envPair('A2A_AGENT_ID', req.agentId),
    envPair('A2A_SIG_ALG', 'ed25519'),
    envPair('A2A_SIGNING_KEY', `/run/secrets/a2a/${req.agentId}.seed`),
    envPair('A2A_TRANSPORT_AUTH', 'none'),
    envPair('A2A_MAX_SEND_BYTES', env.A2A_MAX_SEND_BYTES ?? '8192'),
    envPair('A2A_STREAM', namespaceEnv.A2A_STREAM),
    envPair('A2A_SUBJECT_PREFIX', namespaceEnv.A2A_SUBJECT_PREFIX),
    envPair('A2A_PROTOCOL_VERSION', env.A2A_PROTOCOL_VERSION),
    envPair('A2A_PRODUCT_VERSION', env.A2A_PRODUCT_VERSION),
    ...appVersionEnvForImage(runtimeImage),
    envPair('A2A_FEATURES', env.A2A_FEATURES),
    envPair('A2A_LOGICAL_HOST', env.A2A_LOGICAL_HOST),
    envPair('A2A_DIRECT_ENCRYPTION', env.A2A_DIRECT_ENCRYPTION),
    envPair('A2A_TOPICS_KEY_PREFIX', namespaceEnv.A2A_TOPICS_KEY_PREFIX),
    envPair('A2A_SECRET_KEY_PREFIX', namespaceEnv.A2A_SECRET_KEY_PREFIX),
    envPair('A2A_PUBKEY_KEY_PREFIX', namespaceEnv.A2A_PUBKEY_KEY_PREFIX),
    envPair('A2A_PRESENCE_KEY_PREFIX', namespaceEnv.A2A_PRESENCE_KEY_PREFIX),
    envPair('A2A_DIRECT_ENC_CAP_KEY_PREFIX', namespaceEnv.A2A_DIRECT_ENC_CAP_KEY_PREFIX),
    envPair('A2A_PEER_PROTOCOL_KEY_PREFIX', namespaceEnv.A2A_PEER_PROTOCOL_KEY_PREFIX),
    envPair('A2A_LAUNCHER_KEY_PREFIX', namespaceEnv.A2A_LAUNCHER_KEY_PREFIX),
    envPair('A2A_CORE_EPOCH_KEY_PREFIX', namespaceEnv.A2A_CORE_EPOCH_KEY_PREFIX),
    envPair('A2A_BLOB_KEY_PREFIX', namespaceEnv.A2A_BLOB_KEY_PREFIX),
    // Forwarded from the same validated namespaceEnv so the claude and codex specs forward the
    // IDENTICAL key set — the claude worker does not itself run codex builds, but carrying the
    // prefix keeps the two specs symmetric and under one fail-closed validator.
    envPair('A2A_CODEX_BUILD_KEY_PREFIX', namespaceEnv.A2A_CODEX_BUILD_KEY_PREFIX),
    envPair('A2A_SKILLS_GLOBAL_KEY', env.A2A_SKILLS_GLOBAL_KEY),
    envPair('A2A_PARENT_AGENT_ID', req.createdBy),
    envPair('A2A_LAUNCH_AGENT_LABEL', req.label),
    envPair('A2A_CAN_ACCEPT_JOBS', '1'),
    envPair('RUNTIME_CONFIG_TRUST_FILE', runtimePaths ? '/run/runtime-config/trust.json' : undefined),
    envPair('RUNTIME_CONFIG_CONSUMER_STATE_FILE', runtimePaths ? '/var/lib/alloyium/runtime-config/state.json' : undefined),
    envPair('RUNTIME_CONFIG_CONSUMER_STATE_KEY_FILE', runtimePaths ? '/var/lib/alloyium/runtime-config/state.key' : undefined),
    envPair('RUNTIME_CONFIG_CONSUMER_ANCHOR_FILE', runtimePaths ? '/var/lib/alloyium/runtime-config-anchor/anchor.json' : undefined),
    envPair('RUNTIME_CONFIG_CONSUMER_ANCHOR_KEY_FILE', runtimePaths ? '/var/lib/alloyium/runtime-config-anchor/anchor.key' : undefined),
    envPair('A2A_WORKER_CLEANUP_POLICY', cleanupPolicy),
    envPair('A2A_WORKER_LIFECYCLE_TTL_S', env.A2A_WORKER_LIFECYCLE_TTL_S),
    ...brainWorkerEnvPairs(req.brainApiToken),
    ...workerForgejoPushEnvPairs(env.FORGEJO_URL, workerCredentials.forgejoTokenPath),
    // CLAUDE_GW_* knobs for claude_gateway.ts: model/effort take the request override
    // first, then the launcher's env, then the gateway's own canonical defaults. The
    // pool/turn knobs are pass-through (omitted when unset → the gateway default applies).
    envPair('CLAUDE_CLI_VERSION', env.CLAUDE_CLI_VERSION ?? '2.1.191'),
    envPair('CLAUDE_GW_MODEL', claudeModel),
    envPair('CLAUDE_GW_EFFORT', claudeEffort),
    envPair('CLAUDE_GW_REQUESTED_MODEL', claudeModel),
    envPair('CLAUDE_GW_REQUESTED_EFFORT', claudeEffort),
    envPair('CLAUDE_GW_EFFECTIVE_MODEL', claudeModel),
    envPair('CLAUDE_GW_EFFECTIVE_EFFORT', claudeEffort),
    envPair('CLAUDE_GW_ALLOW_WRITE', '1'),
    envPair('CLAUDE_GW_SANDBOX', 'danger-full-access'),
    envPair('CLAUDE_GW_WORKSPACE_WRITE_SANDBOX', 'danger-full-access'),
    envPair('CLAUDE_GW_APPROVAL_POLICY', 'never'),
    envPair('CLAUDE_GW_CWD', env.CLAUDE_GW_CWD ?? '/tmp'),
    envPair('CLAUDE_GW_POOL', env.CLAUDE_GW_POOL),
    envPair('CLAUDE_GW_SESSION_MAX_TURNS', env.CLAUDE_GW_SESSION_MAX_TURNS),
    envPair('CLAUDE_GW_THREAD_MAX_TURNS', env.CLAUDE_GW_THREAD_MAX_TURNS),
    envPair('CLAUDE_GW_TURN_TIMEOUT_MS', turnTimeoutMs),
    ...gpuContainerEnv,
  ].filter((x): x is string => !!x)

  const body = {
    Image: runtimeImage,
    Cmd: ['bun', 'claude_gateway.ts'],
    User: CONTAINER_USER,
    WorkingDir: '/app',
    Env: envList,
    Labels: labels,
    HostConfig: {
      Binds: binds,
      Mounts: [identitySeedMount(req.agentId), ...workerCredentials.mounts],
      // Same orphan reaping as the Codex worker (WORKER_CONTAINER_INIT).
      Init: WORKER_CONTAINER_INIT,
      RestartPolicy: { Name: isEphemeralCleanupPolicy(cleanupPolicy) ? 'no' : 'unless-stopped' },
      // same deployment-level GPU pass-through as the codex worker (see resolveGpuHostConfig).
      ...resolveGpuHostConfig(env.A2A_LAUNCH_GPUS, env.A2A_LAUNCH_GPU_RUNTIME),
    },
    NetworkingConfig: {
      EndpointsConfig: { [NETWORK]: {} },
    },
  }
  if (req.publicDeployment) applyPublicWorkerDeployment(body, req.publicDeployment, 'claude', req.agentId)
  const specHash = dockerSpecHash(body)
  labels['ai.alloyium.spec_hash'] = specHash

  return {
    name,
    image: runtimeImage,
    specHash,
    body,
    pushCredential: pushCredential.summary,
  }
}

/** Only exact PM identities can receive their own queue-only SSH directory. */
export function pmQueueSshMount(agentId: string, values: Record<string, string | undefined> = env, contract: PmContract = pmAccessContract): string | null {
  if (!exactPmIdentity(agentId, contract)) return null
  const root = values.A2A_LAUNCH_QUEUE_SSH_HOST_ROOT?.trim()
  if (!root) return null
  if (!safeMountPath(root) || root.split('/').includes('..') || !AGENT_ID_RE.test(agentId)) throw new Error('pm_queue_ssh_root_invalid')
  return `${join(root, agentId)}:${contract.queue_ssh.container_directory}:ro`
}

/** Host and launcher roots refer to the same storage through their own mounts. */
export function workerInboxStorage(agentId: string, values: Record<string, string | undefined> = env) {
  const host = values.A2A_LAUNCH_INBOX_HOST_ROOT?.trim()
  const local = values.A2A_LAUNCH_INBOX_LOCAL_ROOT?.trim()
  if (!host && !local) return null
  if (!host || !local || !safeMountPath(host) || !safeMountPath(local) ||
      [host, local].some(path => path.split('/').includes('..')) || !AGENT_ID_RE.test(agentId)) {
    throw new Error('worker_inbox_storage_invalid')
  }
  return { hostDir: join(host, agentId), localDir: join(local, agentId), target: '/var/lib/alloyium/inbox' }
}

export function applyWorkerInboxOwnership(path: string, actual: { uid: number; gid: number },
  expected: { uid: number; gid: number } | null, changeOwner: typeof chownSync = chownSync): boolean {
  if (!expected || (actual.uid === expected.uid && actual.gid === expected.gid)) return false
  changeOwner(path, expected.uid, expected.gid)
  return true
}

export async function prepareWorkerInbox(agentId: string): Promise<void> {
  const storage = workerInboxStorage(agentId)
  if (!storage) return
  await mkdir(storage.localDir, { recursive: true, mode: 0o700 })
  const info = await lstat(storage.localDir)
  if (!info.isDirectory() || info.isSymbolicLink() || await realpath(storage.localDir) !== storage.localDir) throw new Error('worker_inbox_directory_invalid')
  await chmod(storage.localDir, 0o700)
  const containerPath = workerInboxPath(false, env.A2A_LAUNCH_INBOX_DB, true)
  const database = join(storage.localDir, relative(storage.target, containerPath))
  await mkdir(dirname(database), { recursive: true, mode: 0o700 })
  if (await realpath(dirname(database)) !== dirname(database)) throw new Error('worker_inbox_directory_invalid')
  const fd = openSync(database, fsConstants.O_CREAT | fsConstants.O_APPEND | fsConstants.O_WRONLY | fsConstants.O_NOFOLLOW | fsConstants.O_NONBLOCK, 0o600)
  try {
    const databaseInfo = fstatSync(fd)
    if (!databaseInfo.isFile()) throw new Error('worker_inbox_database_invalid')
    fchmodSync(fd, 0o600)
    applyWorkerInboxOwnership(database, databaseInfo, containerUidGid(), (_path, uid, gid) => fchownSync(fd, uid, gid))
  } finally { closeSync(fd) }
  for (let parent = dirname(database); parent !== storage.localDir; parent = dirname(parent)) {
    applyWorkerInboxOwnership(parent, await lstat(parent), containerUidGid())
  }
  applyWorkerInboxOwnership(storage.localDir, info, containerUidGid())
}

/** Select storage owned by this worker. A parent gateway path belongs to another filesystem. */
export function workerInboxPath(managed: boolean, configured = env.A2A_LAUNCH_INBOX_DB, shared = false): string {
  const root = shared ? '/var/lib/alloyium/inbox' : managed ? '/var/lib/alloyium/runtime-config' : '/home/bun/.local/state/alloyium'
  const path = configured?.trim() || `${root}/a2a-inbox.sqlite3`
  if (!path.startsWith(`${root}/`) || path.split('/').includes('..') || /[\0\r\n]/.test(path)) {
    throw new Error('worker_inbox_path_outside_writable_storage')
  }
  return path
}

function safeMountPath(value: string | undefined): string | undefined {
  if (!value) return undefined
  const s = value.trim()
  if (!s || !s.startsWith('/') || /[\r\n:]/.test(s)) return undefined
  return s
}

export type WorkerRuntimeConfigPaths = {
  trustHostFile: string
  trustLocalFile: string
  stateHostDir: string
  stateLocalDir: string
  anchorHostDir: string
  anchorLocalDir: string
}

/**
 * Resolve the two path namespaces used by a Docker launch. The local paths are
 * read by the launcher. The host paths are read by the Docker daemon.
 */
export function workerRuntimeConfigPaths(agentId: string, managed: boolean): WorkerRuntimeConfigPaths | undefined {
  if (!AGENT_ID_RE.test(agentId)) throw new Error('invalid_agent_id')
  const trustHostFile = safeMountPath(WORKER_RUNTIME_TRUST_HOST_FILE)
  const trustLocalFile = safeMountPath(env.RUNTIME_CONFIG_TRUST_FILE)
  if (!trustHostFile || !trustLocalFile || !WORKER_RUNTIME_STATE_HOST_ROOT || !WORKER_RUNTIME_STATE_LOCAL_ROOT || !WORKER_RUNTIME_ANCHOR_HOST_ROOT || !WORKER_RUNTIME_ANCHOR_LOCAL_ROOT) {
    if (managed) throw new Error('managed_worker_runtime_config_paths_missing')
    return undefined
  }
  return {
    trustHostFile,
    trustLocalFile,
    stateHostDir: join(WORKER_RUNTIME_STATE_HOST_ROOT, 'workers', agentId),
    stateLocalDir: join(WORKER_RUNTIME_STATE_LOCAL_ROOT, 'workers', agentId),
    anchorHostDir: join(WORKER_RUNTIME_ANCHOR_HOST_ROOT, 'workers', agentId),
    anchorLocalDir: join(WORKER_RUNTIME_ANCHOR_LOCAL_ROOT, 'workers', agentId),
  }
}

/** Mount only the launched peer's seed from the shared provisioning volume. */
export function identitySeedMount(agentId: string): Record<string, unknown> {
  if (!AGENT_ID_RE.test(agentId)) throw new Error('invalid_agent_id')
  if (SECRETS_VOLUME.startsWith('/')) {
    return {
      Type: 'bind',
      Source: join(SECRETS_VOLUME, `${agentId}.seed`),
      Target: `/run/secrets/a2a/${agentId}.seed`,
      ReadOnly: true,
    }
  }
  return {
    Type: 'volume',
    Source: SECRETS_VOLUME,
    Target: `/run/secrets/a2a/${agentId}.seed`,
    ReadOnly: true,
    VolumeOptions: { Subpath: `${agentId}.seed` },
  }
}

type IsolatedWorkerCredentials = {
  mounts: Record<string, unknown>[]
  kaiTokenPath?: string
  forgejoTokenPath?: string
  orchestratorTokenPath?: string
}

/** Mount only the credential files selected for this worker. */
export function isolatedWorkerCredentialMounts(
  selected: { kaiTokenPath?: string; forgejoTokenPath?: string; orchestratorTokenPath?: string },
  sourceRoot = KAI_TOKEN_VOLUME,
  sourceMount = KAI_TOKEN_MOUNT,
): IsolatedWorkerCredentials {
  const result: IsolatedWorkerCredentials = { mounts: [] }
  const add = (sourcePath: string | undefined, targetName: string): string | undefined => {
    const mounted = isolatedWorkerCredentialMount(sourcePath, sourceRoot, sourceMount, `/run/secrets/worker/${targetName}`)
    if (!mounted) return undefined
    result.mounts.push(mounted.mount)
    return mounted.target
  }
  result.kaiTokenPath = add(selected.kaiTokenPath, 'kai-token')
  result.forgejoTokenPath = add(selected.forgejoTokenPath, 'forgejo-token')
  result.orchestratorTokenPath = add(selected.orchestratorTokenPath, 'forgejo-orchestrator-token')
  return result
}

function isolatedWorkerCredentialMount(
  configuredPath: string | undefined,
  sourceRoot: string,
  sourceMount: string,
  target: string,
): { mount: Record<string, unknown>; target: string } | undefined {
  const selectedPath = safeMountPath(configuredPath)
  const selectedRoot = safeMountPath(sourceMount)
  if (!selectedPath || !selectedRoot) return undefined
  const subpath = relative(selectedRoot, selectedPath)
  const fromCredentialRoot = subpath !== '' && subpath !== '..' && !subpath.startsWith('../') && !isAbsolute(subpath)
  if (!fromCredentialRoot) {
    return { target, mount: { Type: 'bind', Source: selectedPath, Target: target, ReadOnly: true } }
  }
  if (isAbsolute(sourceRoot)) {
    return { target, mount: { Type: 'bind', Source: join(sourceRoot, subpath), Target: target, ReadOnly: true } }
  }
  return {
    target,
    mount: {
      Type: 'volume', Source: sourceRoot, Target: target, ReadOnly: true,
      VolumeOptions: { Subpath: subpath },
    },
  }
}

// --- #10782: deployment-level extra host binds -----------------------------
// A2A_LAUNCH_EXTRA_BINDS lets the HOST OPERATOR expose extra host data (e.g. the MLB dataset
// at /media/example-volume/local-storage/mlb) into every launched worker, which the FIXED bind list
// does not cover. It is a DEPLOYMENT env — read from the launcher's own environment, never from
// a per-launch A2A request — so an arbitrary caller can never inject a mount. Format is a
// comma-separated list of `hostPath:containerPath[:ro|:rw]`. Unset/empty → zero extra binds →
// the bind list is byte-identical to before. Each entry is validated (absolute host + container
// paths, no `..` / empty parts, host path not a sensitive system path) and deduped by container
// target against the caller's existing fixed binds (existing binds always win); every rejected
// or duplicate entry is logged and skipped so one bad entry never crashes a launch.

// Host paths that must never be mounted into a worker. Exact matches plus structural rules below.
const EXTRA_BIND_SENSITIVE_EXACT = new Set([
  '/', '/etc', '/root', '/boot', '/proc', '/sys', '/dev',
  '/var/run/docker.sock', '/run/docker.sock',
])

function extraBindHostPathIsSensitive(hostPath: string): boolean {
  if (EXTRA_BIND_SENSITIVE_EXACT.has(hostPath)) return true
  // the docker socket wherever it lives
  if (/\/docker\.sock$/.test(hostPath)) return true
  // anything under an obviously-system root
  if (/^\/(etc|root|boot|proc|sys|dev)(\/|$)/.test(hostPath)) return true
  // any user's ssh dir: /home/<user>/.ssh[/...]
  if (/^\/home\/[^/]+\/\.ssh(\/|$)/.test(hostPath)) return true
  return false
}

function extraBindPathValid(path: string): boolean {
  if (!path || !path.startsWith('/') || /[\r\n]/.test(path)) return false
  // reject path traversal (`..` as a full segment) and any empty segment (e.g. `/foo//bar`).
  const segments = path.split('/').slice(1) // drop the leading '' from the root slash
  for (const seg of segments) {
    if (seg === '' || seg === '..') return false
  }
  return true
}

function parseExtraBindEntry(entry: string): { hostPath: string; containerPath: string; mode: 'ro' | 'rw' } | undefined {
  const parts = entry.split(':')
  if (parts.length < 2 || parts.length > 3) {
    warn('extra_bind_malformed', { entry, reason: 'expected hostPath:containerPath[:ro|:rw]', action: 'skip' })
    return undefined
  }
  const hostPath = (parts[0] ?? '').trim()
  const containerPath = (parts[1] ?? '').trim()
  const modeRaw = parts.length === 3 ? (parts[2] ?? '').trim() : ''
  const mode = modeRaw === '' ? 'rw' : modeRaw
  if (mode !== 'ro' && mode !== 'rw') {
    warn('extra_bind_bad_mode', { entry, mode: modeRaw, action: 'skip' })
    return undefined
  }
  if (!extraBindPathValid(hostPath)) {
    warn('extra_bind_invalid_path', { entry, which: 'host', path: hostPath, action: 'skip' })
    return undefined
  }
  if (!extraBindPathValid(containerPath)) {
    warn('extra_bind_invalid_path', { entry, which: 'container', path: containerPath, action: 'skip' })
    return undefined
  }
  if (extraBindHostPathIsSensitive(hostPath)) {
    warn('extra_bind_sensitive_host_path', { entry, host_path: hostPath, action: 'skip' })
    return undefined
  }
  return { hostPath, containerPath, mode }
}

// The container mount target of an existing bind string (`host:container[:mode]`). The launcher's
// fixed binds never put a colon in the host part (named volumes and colon-free absolute paths), so
// the second colon-field is the target — used to keep an operator entry from shadowing a fixed mount.
function extraBindContainerTarget(bind: string): string | undefined {
  const parts = bind.split(':')
  return parts.length >= 2 ? parts[1] : undefined
}

// Parse A2A_LAUNCH_EXTRA_BINDS into a list of docker `Binds` strings to APPEND to `existingBinds`,
// skipping malformed/unsafe entries and any whose container target already exists (existing wins).
export function resolveExtraBinds(raw: string | undefined, existingBinds: string[]): string[] {
  if (!raw || !raw.trim()) return []
  const taken = new Set<string>()
  for (const b of existingBinds) {
    const t = extraBindContainerTarget(b)
    if (t) taken.add(t)
  }
  const out: string[] = []
  for (const rawEntry of raw.split(',')) {
    const entry = rawEntry.trim()
    if (!entry) continue
    const parsed = parseExtraBindEntry(entry)
    if (!parsed) continue
    if (taken.has(parsed.containerPath)) {
      warn('extra_bind_duplicate_target', { entry, container_path: parsed.containerPath, action: 'skip' })
      continue
    }
    taken.add(parsed.containerPath)
    out.push(`${parsed.hostPath}:${parsed.containerPath}:${parsed.mode}`)
  }
  return out
}
// ---------------------------------------------------------------------------

// --- #10793: deployment-level worker GPU pass-through ----------------------
// A2A_LAUNCH_GPUS lets the HOST OPERATOR expose the host GPUs to every launched worker
// (codex + claude). It is a DEPLOYMENT env — read from the launcher's own environment,
// never from a per-launch A2A request — mirroring A2A_LAUNCH_EXTRA_BINDS, so an arbitrary
// caller can never demand GPUs. The value maps to HostConfig.DeviceRequests, the Docker
// Engine-API equivalent of `docker run --gpus ...`:
//   unset / empty  → undefined → NO DeviceRequests → HostConfig byte-identical to the
//                    generic CPU-worker default. This is the default: workers do not
//                    use a GPU, and a failed host GPU must not stop a worker launch.
//   "all"          → request ALL GPUs: Count -1 (the Engine-API form of `--gpus all`).
//   "0" / "0,1"    → request specific GPU indices by DeviceIDs (`--gpus '"device=0,1"'`).
//   anything else  → warn + undefined (fail SAFE: no GPU, never crash the launch).
// The nvidia driver + [['gpu']] capability is the modern nvidia-container-toolkit path,
// which works with the DEFAULT runc runtime once the toolkit is installed on the host —
// a deployment may use this with A2A_LAUNCH_GPUS=all, so Runtime is left untouched by default. A secondary
// A2A_LAUNCH_GPU_RUNTIME (default unset) sets HostConfig.Runtime for the rare host that
// still needs the legacy `nvidia` runtime; it only applies when GPUs are actually requested.
// When GPUs are requested, workers also receive NVIDIA_VISIBLE_DEVICES and
// NVIDIA_DRIVER_CAPABILITIES so CUDA/NVML-aware images see the same policy in-container.

type GpuDeviceRequest = {
  Driver: string
  Count?: number
  DeviceIDs?: string[]
  Capabilities: string[][]
}

export function resolveGpuVisibleDevices(raw: string | undefined): string | undefined {
  if (!raw || !raw.trim()) return undefined
  const value = raw.trim()
  if (value.toLowerCase() === 'all') return 'all'
  const ids = value.split(',').map((s) => s.trim())
  if (ids.every((id) => /^\d+$/.test(id))) {
    const seen = new Set<string>()
    const deviceIds: string[] = []
    for (const id of ids) {
      if (!seen.has(id)) {
        seen.add(id)
        deviceIds.push(id)
      }
    }
    return deviceIds.join(',')
  }
  return undefined
}

export function resolveGpuContainerEnv(gpusRaw: string | undefined, capabilitiesRaw: string | undefined): string[] {
  const visibleDevices = resolveGpuVisibleDevices(gpusRaw)
  if (!visibleDevices) return []
  const rawCapabilities = capabilitiesRaw?.trim() || 'all'
  const driverCapabilities = /^[A-Za-z0-9_,.-]{1,128}$/.test(rawCapabilities) ? rawCapabilities : 'all'
  return [
    `NVIDIA_VISIBLE_DEVICES=${visibleDevices}`,
    `NVIDIA_DRIVER_CAPABILITIES=${driverCapabilities}`,
  ]
}

/**
 * The worker GPU label value. Public workers always request all GPUs. Managed
 * workers get the label only when the deployment opts in with A2A_LAUNCH_GPUS.
 */
export function workerGpuLabel(managedContract: boolean, publicDeployment: boolean, gpusRaw: string | undefined): string | undefined {
  if (publicDeployment) return 'all'
  return managedContract ? resolveGpuVisibleDevices(gpusRaw) : undefined
}

// Parse A2A_LAUNCH_GPUS into a HostConfig.DeviceRequests array, or undefined for no GPUs.
export function resolveGpuDeviceRequests(raw: string | undefined): GpuDeviceRequest[] | undefined {
  if (!raw || !raw.trim()) return undefined
  const value = raw.trim()
  if (value.toLowerCase() === 'all') {
    return [{ Driver: 'nvidia', Count: -1, Capabilities: [['gpu']] }]
  }
  // A comma-separated list of non-negative integer GPU indices (e.g. "0" or "0,1").
  const ids = value.split(',').map((s) => s.trim())
  if (ids.every((id) => /^\d+$/.test(id))) {
    const seen = new Set<string>()
    const deviceIds: string[] = []
    for (const id of ids) {
      if (!seen.has(id)) {
        seen.add(id)
        deviceIds.push(id)
      }
    }
    return [{ Driver: 'nvidia', DeviceIDs: deviceIds, Capabilities: [['gpu']] }]
  }
  warn('gpu_request_malformed', {
    value: raw,
    reason: 'expected "all" or a comma list of GPU indices (e.g. "0" or "0,1")',
    action: 'no_gpu',
  })
  return undefined
}

// Build the GPU-related HostConfig fragment to spread into a worker's HostConfig. Returns {}
// when no GPUs are requested → the HostConfig stays byte-identical to the GPU-less default.
export function resolveGpuHostConfig(
  gpusRaw: string | undefined,
  runtimeRaw: string | undefined,
): { DeviceRequests?: GpuDeviceRequest[]; Runtime?: string } {
  const deviceRequests = resolveGpuDeviceRequests(gpusRaw)
  if (!deviceRequests) return {}
  const runtime = (runtimeRaw ?? '').trim()
  return runtime ? { DeviceRequests: deviceRequests, Runtime: runtime } : { DeviceRequests: deviceRequests }
}
// ---------------------------------------------------------------------------

export function launcherRequestAuthorized(req: Request, token = launcherSecretToken(env)): boolean {
  if (!token) return false
  const auth = req.headers.get('authorization') ?? ''
  return timingSafeStringEqual(auth, `Bearer ${token}`)
}

type LaunchCreatorRedis = Pick<RuntimeConfigRedis, 'get' | 'send'>

/** Public startup and rotation enroll in the channel registry, never the worker file store. */
function launchCreatorVerificationOptions(deployment?: PublicLocalStack) {
  if (!deployment) return { verifier: LAUNCH_CREATOR_VERIFIER, allowRedisIdentityRegistry: !DEPLOYMENT_CONTRACT }
  return {
    // The public service image ABI retains the channel's existing namespace.
    // Managed launchers keep their separate provisioning-owned verifier above.
    publicKeyPrefix: DEFAULT_A2A_NAMESPACE_ENV.A2A_PUBKEY_KEY_PREFIX,
    // Preserve the verifier's replay namespace when live lifecycle locations move.
    maxAgeMs: deployment.launch.assertionAgeMs,
    // Public assertions must not be future-dated: this is an authentication invariant.
    maxClockSkewMs: 0,
    allowRedisIdentityRegistry: true,
  }
}

export async function verifyLaunchCreatorAssertion(
  input: Record<string, unknown>,
  redis: LaunchCreatorRedis,
  options: {
    nowMs?: number
    maxAgeMs?: number
    maxClockSkewMs?: number
    publicKeyPrefix?: string
    noncePrefix?: string
    verifier?: LaunchCreatorVerifier | null
    allowRedisIdentityRegistry?: boolean
  } = {},
): Promise<{ ok: true; principalId: string } | { ok: false; error: string }> {
  const assertion = parseLaunchCreatorAssertion(input.creator_assertion)
  if (!assertion) return { ok: false, error: 'creator_assertion_invalid' }
  if (input.created_by !== assertion.principal_id) return { ok: false, error: 'creator_assertion_mismatch' }
  if (launchRequestPayloadSha256(input) !== assertion.request_sha256) return { ok: false, error: 'creator_assertion_request_mismatch' }

  const nowMs = options.nowMs ?? Date.now()
  const maxAgeMs = options.maxAgeMs ?? LAUNCH_CREATOR_ASSERTION_MAX_AGE_MS
  const maxClockSkewMs = options.maxClockSkewMs ?? LAUNCH_CREATOR_ASSERTION_MAX_CLOCK_SKEW_MS
  const issuedAt = Date.parse(assertion.issued_at)
  const expiresAt = Date.parse(assertion.expires_at)
  if (!Number.isFinite(issuedAt) || !Number.isFinite(expiresAt) || issuedAt > nowMs + maxClockSkewMs || expiresAt <= nowMs || expiresAt <= issuedAt || expiresAt - issuedAt > maxAgeMs) {
    return { ok: false, error: 'creator_assertion_expired' }
  }

  const signature = decodeBase64Url(assertion.signature)
  if (!signature || signature.length !== 64) return { ok: false, error: 'creator_assertion_invalid_signature' }
  const { signature: _signature, ...unsigned } = assertion
  const canonical = canonicalLaunchCreatorAssertion(unsigned)
  if (options.verifier) {
    if (!await options.verifier.verify(assertion.principal_id, canonical, Buffer.from(signature).toString('base64'))) {
      return { ok: false, error: 'creator_assertion_invalid_signature' }
    }
  } else {
    if (options.allowRedisIdentityRegistry === false) return { ok: false, error: 'creator_assertion_registry_unavailable' }
    let publicKeyRaw: string | null
    try {
      publicKeyRaw = await redis.get(`${options.publicKeyPrefix ?? env.A2A_PUBKEY_KEY_PREFIX ?? DEFAULT_PUBKEY_KEY_PREFIX}${assertion.principal_id}`)
    } catch {
      return { ok: false, error: 'creator_assertion_registry_unavailable' }
    }
    if (!publicKeyRaw) return { ok: false, error: 'creator_assertion_unknown_principal' }
    const publicKeyBytes = Buffer.from(publicKeyRaw.trim(), 'base64')
    if (publicKeyBytes.length !== 32) return { ok: false, error: 'creator_assertion_invalid_signature' }
    try {
      const publicKey = await importEd25519Pub(publicKeyBytes)
      if (!await crypto.subtle.verify('Ed25519', publicKey, signature, new TextEncoder().encode(canonical))) {
        return { ok: false, error: 'creator_assertion_invalid_signature' }
      }
    } catch {
      return { ok: false, error: 'creator_assertion_invalid_signature' }
    }
  }

  const nonceHash = createHash('sha256').update(`${assertion.principal_id}\0${assertion.nonce}`).digest('hex')
  const ttlMs = Math.max(1, expiresAt - nowMs + maxClockSkewMs)
  try {
    const stored = await redis.send('SET', [`${options.noncePrefix ?? env.A2A_LAUNCH_CREATOR_NONCE_PREFIX ?? 'alloyium:a2a:launcher:creator-nonce:'}${assertion.principal_id}:${nonceHash}`, '1', 'NX', 'PX', String(ttlMs)])
    if (!stored) return { ok: false, error: 'creator_assertion_replay' }
  } catch {
    return { ok: false, error: 'creator_assertion_registry_unavailable' }
  }
  return { ok: true, principalId: assertion.principal_id }
}

function configuredPositiveInteger(value: string | undefined, fallback: number): number {
  const selected = Number(value ?? fallback)
  return Number.isInteger(selected) && selected > 0 && selected <= 2_147_483_647 ? selected : fallback
}

function configuredNonNegativeInteger(value: string | undefined, fallback: number): number {
  const selected = Number(value ?? fallback)
  return Number.isInteger(selected) && selected >= 0 && selected <= 2_147_483_647 ? selected : fallback
}

function timingSafeStringEqual(actual: string, expected: string): boolean {
  const actualBuffer = Buffer.from(actual)
  const expectedBuffer = Buffer.from(expected)
  if (actualBuffer.length !== expectedBuffer.length) {
    const sameLengthActual = Buffer.alloc(expectedBuffer.length)
    actualBuffer.copy(sameLengthActual, 0, 0, Math.min(actualBuffer.length, expectedBuffer.length))
    timingSafeEqual(sameLengthActual, expectedBuffer)
    return false
  }
  return timingSafeEqual(actualBuffer, expectedBuffer)
}

type DockerConnection = { socketPath: string; timeoutMs?: number }

async function launcherDockerConnection(): Promise<DockerConnection> {
  const deployment = await launcherPublicDeployment()
  if (!deployment) return { socketPath: DOCKER_SOCKET }
  const socketPath = deployment.targets['full-codex'].services['a2a-launcher'].dockerSocket!
  if (!enrolledLauncherMounts?.some(mount => mount.type === 'bind' && mount.target === socketPath && !mount.read_only)) {
    throw new Error('public_local_launcher_socket_not_mounted')
  }
  return { socketPath, timeoutMs: deployment.requestTimeoutMs }
}

/** Re-read the enrolled socket location without creating a startup environment setting. */
export async function launcherDockerSocket(): Promise<string> {
  return (await launcherDockerConnection()).socketPath
}

async function dockerRequest(method: string, path: string, body?: unknown, connection?: DockerConnection): Promise<{ status: number; text: string }> {
  const payload = body === undefined ? undefined : JSON.stringify(body)
  const { socketPath, timeoutMs } = connection ?? await launcherDockerConnection()
  return new Promise((resolve, reject) => {
    const req = http.request({
      socketPath,
      ...(timeoutMs === undefined ? {} : { signal: AbortSignal.timeout(timeoutMs) }),
      method,
      path,
      headers: payload ? { 'content-type': 'application/json', 'content-length': Buffer.byteLength(payload) } : undefined,
    }, (res) => {
      const chunks: Buffer[] = []
      res.on('data', (c) => chunks.push(Buffer.from(c)))
      res.on('end', () => resolve({ status: res.statusCode ?? 0, text: Buffer.concat(chunks).toString('utf8') }))
    })
    req.on('error', reject)
    if (payload) req.write(payload)
    req.end()
  })
}

async function dockerJson(method: string, path: string, body?: unknown, connection?: DockerConnection): Promise<{ status: number; body: any }> {
  const res = await dockerRequest(method, path, body, connection)
  let parsed: any = null
  try { parsed = res.text ? JSON.parse(res.text) : null } catch { parsed = { raw: res.text } }
  return { status: res.status, body: parsed }
}

export async function ensureDockerRuntime(
  spec: DockerContainerSpec,
  deps: DockerRuntimeDeps = {},
): Promise<{ ok: true; runtimeId: string; status: 'running' | 'starting' } | { ok: false; error: string; detail?: unknown }> {
  // One launch uses one backend revision even if the operator reroutes the next launch.
  const connection = !deps.dockerJson || !deps.dockerRequest ? await launcherDockerConnection() : undefined
  const requestJson = deps.dockerJson ?? ((method, path, body) => dockerJson(method, path, body, connection))
  const requestRaw = deps.dockerRequest ?? ((method, path, body) => dockerRequest(method, path, body, connection))
  const existing = await requestJson('GET', `/containers/${encodeURIComponent(spec.name)}/json`)
  if (existing.status === 200) {
    const id = String(existing.body?.Id ?? spec.name)
    const labels = existing.body?.Config?.Labels ?? {}
    if (labels['ai.alloyium.spec_hash'] !== spec.specHash) {
      return { ok: false, error: 'docker_container_spec_mismatch', detail: { name: spec.name, action: 'remove-or-recreate-required' } }
    }
    const currentImage = await requestJson('GET', `/images/${encodeURIComponent(spec.image)}/json`)
    const desiredImageId = typeof currentImage.body?.Id === 'string' ? currentImage.body.Id : ''
    if (currentImage.status !== 200 || !desiredImageId) {
      return { ok: false, error: 'docker_image_inspect_failed', detail: { image: spec.image, status: currentImage.status } }
    }
    const existingImageId = typeof existing.body?.Image === 'string' ? existing.body.Image : ''
    if (!existingImageId || existingImageId !== desiredImageId) {
      return {
        ok: false,
        error: 'docker_container_image_mismatch',
        detail: {
          name: spec.name,
          existing_image_id: existingImageId || null,
          desired_image_id: desiredImageId,
          action: 'remove-or-recreate-required',
        },
      }
    }
    const running = existing.body?.State?.Running === true
    if (!running) {
      const start = await requestRaw('POST', `/containers/${encodeURIComponent(id)}/start`)
      if (start.status >= 300 && start.status !== 304) return { ok: false, error: 'docker_start_failed', detail: start.text }
    }
    return { ok: true, runtimeId: id.slice(0, 12), status: running ? 'running' : 'starting' }
  }
  if (existing.status !== 404) return { ok: false, error: 'docker_inspect_failed', detail: existing.body }

  const created = await requestJson('POST', `/containers/create?name=${encodeURIComponent(spec.name)}`, spec.body)
  if (created.status >= 300) return { ok: false, error: 'docker_create_failed', detail: created.body }
  const id = String(created.body?.Id ?? spec.name)
  const start = await requestRaw('POST', `/containers/${encodeURIComponent(id)}/start`)
  if (start.status >= 300 && start.status !== 304) return { ok: false, error: 'docker_start_failed', detail: start.text }
  return { ok: true, runtimeId: id.slice(0, 12), status: 'starting' }
}

export function launchedWorkerPresenceReady(value: unknown, agentId: string, requireCwdSelector = false): boolean {
  if (typeof value !== 'string' || !value) return false
  if (!requireCwdSelector) return true
  try {
    const presence = JSON.parse(value)
    const admission = presence?.execution_policy?.admission
    return presence?.can_accept_jobs === true
      && admission?.ready === true
      && admission?.default_state === 'one'
      && admission?.cwd_ref === defaultCwdRefForAgent(agentId)
      && !['cwd', 'path', 'realpath'].some((field) => field in admission)
  } catch {
    return false
  }
}

async function waitPresence(agentId: string, timeoutMs: number, requireCwdSelector = false): Promise<boolean> {
  if (timeoutMs <= 0) return false
  const key = `${PRESENCE_KEY_PREFIX}${agentId}`
  const until = Date.now() + timeoutMs
  while (Date.now() < until) {
    if (launchedWorkerPresenceReady(await getRedis().get(key), agentId, requireCwdSelector)) return true
    await Bun.sleep(250)
  }
  return launchedWorkerPresenceReady(await getRedis().get(key), agentId, requireCwdSelector)
}

/** Keep grants, lifecycle, drain and garbage collection in the enrolled namespace. */
export function launcherControlKeys(deployment?: PublicLocalStack) {
  const root = deployment ? deployment.lifecycle.keyPrefix.slice(0, -'lifecycle:'.length) : LAUNCHER_KEY_PREFIX
  return { root, lifecycle: deployment?.lifecycle.keyPrefix ?? `${root}lifecycle:`,
    drain: deployment?.lifecycle.drainKeyPrefix ?? `${root}drain:` }
}

async function currentLauncherControlKeys() {
  return launcherControlKeys(await launcherPublicDeployment())
}

async function recordLaunch(agentId: string, record: Record<string, unknown>, ttlSec?: number): Promise<void> {
  if (env.RUNTIME_CONFIG_BOOTSTRAP_FILE) {
    launcherRuntimeConfigResolver()
    const consumer = liveConfigConsumer!
    const config = await readPublicLauncherGrantConfiguration(getRedis(), consumer.resolver, consumer.requesterId, consumer.deploymentId)
    await publicLauncherGrantOperation(getRedis(), config, { kind: 'set', agentId, value: JSON.stringify(record),
      ...(ttlSec && ttlSec > 0 ? { ttlSeconds: Math.ceil(ttlSec) } : {}) })
    return
  }
  const { root } = await currentLauncherControlKeys()
  const key = `${root}agent:${agentId}`
  const value = JSON.stringify(record)
  // Finding 3: a positive TTL bounds a provisional grant so a leak/crash cannot leave it dangling;
  // the success-path refresh omits the TTL so a live worker's grant is not expired mid-run.
  if (ttlSec && ttlSec > 0) await getRedis().send('SET', [key, value, 'EX', String(Math.ceil(ttlSec))])
  else await getRedis().set(key, value)
  await getRedis().send('SADD', [`${root}index`, agentId])
}

// Finding 3: roll back a provisional launch grant when the runtime never started, so a
// never-launched worker leaves no lingering grant/index entry.
async function removeLaunchGrant(agentId: string): Promise<void> {
  if (env.RUNTIME_CONFIG_BOOTSTRAP_FILE) {
    launcherRuntimeConfigResolver()
    const consumer = liveConfigConsumer!
    const config = await readPublicLauncherGrantConfiguration(getRedis(), consumer.resolver, consumer.requesterId, consumer.deploymentId)
    await publicLauncherGrantOperation(getRedis(), config, { kind: 'delete', agentId })
    return
  }
  const { root } = await currentLauncherControlKeys()
  await getRedis().send('DEL', [`${root}agent:${agentId}`])
  await getRedis().send('SREM', [`${root}index`, agentId])
}

// --- Access policy: single source for role scopes AND launch authority (Gaps 2 & 6) ------
// The token issuer authorizes a launcher grant against policy.launcher.allowed_creators and
// grants scopes from policy.roles[<role>].scopes. The launcher reads the SAME injected policy
// (A2A_ACCESS_POLICY_JSON, or A2A_ACCESS_POLICY_FILE) so the endpoint and the issuer never drift.
export type LauncherAccessPolicy = {
  roles?: Record<string, { scopes?: unknown; launchable?: unknown } | unknown[]>
  launcher?: { enabled?: boolean; allowed_creators?: unknown; allowed_scopes?: unknown }
}

// inline JSON stays fixed; a policy file is read again when it changes, so a grant
// applies at the next launch without a launcher restart.
let accessPolicySource: { key: string; read: () => LauncherAccessPolicy } | undefined
function launcherPolicySource(): () => LauncherAccessPolicy {
  const jsonRaw = env.A2A_ACCESS_POLICY_JSON?.trim() ?? ''
  const file = env.A2A_ACCESS_POLICY_FILE?.trim() ?? ''
  const key = `${jsonRaw}\0${file}`
  if (accessPolicySource?.key === key) return accessPolicySource.read
  let fixed: LauncherAccessPolicy | null = null
  if (jsonRaw) { try { fixed = JSON.parse(jsonRaw) } catch { fixed = null } }
  let read: () => LauncherAccessPolicy
  if (fixed) { const policy = fixed; read = () => policy }
  else if (file) { const source = new PolicyFileSource<LauncherAccessPolicy>(file, { empty: {} }); read = () => source.read() }
  else read = () => ({})
  accessPolicySource = { key, read }
  return read
}

async function loadAccessPolicy(): Promise<LauncherAccessPolicy | null> {
  return runtimeRolePolicy(runtimeConfigResolverFromRedis(getRedis(), env), env.A2A_AGENT_ID ?? 'a2a-launcher', launcherPolicySource()())
}

// Gap #2: expand a role into the scopes declared for it in the policy, unioned with any
// explicit scopes and de-duplicated. A role=developer launch with no explicit scopes now
// carries the developer role's scopes instead of nothing (was: role_scopes_require_issuer_policy).
export function roleScopesFromPolicy(policy: LauncherAccessPolicy | null, role: string | undefined): string[] {
  if (!policy || !role) return []
  const entry = policy.roles?.[role]
  const scopes = Array.isArray(entry) ? entry : entry && typeof entry === 'object' ? (entry as { scopes?: unknown }).scopes : undefined
  return Array.isArray(scopes) ? scopes.filter((s): s is string => typeof s === 'string') : []
}

// #12419 r3 (CR finding 1-421 HIGH; fleet rules R5 'never weaken an existing gate' and K4 least
// privilege). A policy role may declare `launchable: false`: the role is one a SESSION may hold
// through `agent_roles` (the nodeb-4 host shim evaluates sharpen-evaluator through the issuer),
// but the launcher must never ASSIGN it to a worker it starts. The alternative — pasting the role's
// narrow project-26/task/epic scopes into launcher.allowed_scopes — would widen what the launcher
// may grant to EVERY launched worker under the `taskboard:*` mega-pattern, which is the opposite of
// least privilege. Absent (or an array-form role entry) means launchable, so every role written
// before this field is unchanged; anything that is not the literal `true` is refused (fail closed).
export function roleLaunchable(policy: LauncherAccessPolicy | null, role: string | undefined): boolean {
  if (!policy || !role) return true
  const entry = policy.roles?.[role]
  if (entry === undefined || Array.isArray(entry)) return true
  const declared = (entry as { launchable?: unknown }).launchable
  return declared === undefined || declared === true
}

export function resolveEffectiveRoleScopes(explicitScopes: string[], role: string | undefined, policy: LauncherAccessPolicy | null): string[] {
  const out: string[] = []
  const seen = new Set<string>()
  for (const s of [...explicitScopes, ...roleScopesFromPolicy(policy, role)]) {
    if (typeof s === 'string' && ROLE_SCOPE_RE.test(s) && !seen.has(s)) { seen.add(s); out.push(s) }
  }
  return out
}

// Gap #6: SINGLE source of launch authority. When the policy defines launcher.allowed_creators
// the launch ENDPOINT authorizes against that SAME list the issuer uses to authorize the scope
// grant — so a creator allowed to launch is, by construction, allowed to grant. The env list
// (A2A_LAUNCH_ALLOWED_IDS) is only a fallback when no policy is present. Both paths run the one
// matcher (spec 6.4) so a trailing-`*` grant covers every future console.
export function launchCreatorAuthorized(createdBy: string, policy: LauncherAccessPolicy | null, envAllowed: Set<string>): boolean {
  const raw = policy?.launcher?.allowed_creators
  const policyCreators = Array.isArray(raw) ? raw.filter((c): c is string => typeof c === 'string') : []
  if (policyCreators.length) return policyCreators.some((pattern) => subjectPatternMatches(createdBy, pattern))
  return [...envAllowed].some((pattern) => subjectPatternMatches(createdBy, pattern))
}

let liveConfigConsumer: ReturnType<typeof openLiveConfig> | undefined
let enrolledLauncherMounts: PublicLocalStack['targets']['full-codex']['services'][string]['volumes']

/** Use the public enrolled consumer independently of the local A2A bus connection. */
export function launcherRuntimeConfigResolver(): RuntimeConfigResolver | null {
  if (env.RUNTIME_CONFIG_BOOTSTRAP_FILE) {
    liveConfigConsumer ??= openLiveConfig(env.RUNTIME_CONFIG_BOOTSTRAP_FILE)
    return liveConfigConsumer.resolver
  }
  return runtimeConfigResolverFromRedis(getRedis(), env)
}

/** Read the complete public deployment once for each launch endpoint invocation. */
export async function launcherPublicDeployment(): Promise<PublicLocalStack | undefined> {
  if (!env.RUNTIME_CONFIG_BOOTSTRAP_FILE) return undefined
  launcherRuntimeConfigResolver()
  const consumer = liveConfigConsumer!
  const deployment = await readPublicLocalStack(consumer.resolver, consumer.requesterId)
  await readPublicLauncherGrantConfiguration(getRedis(), consumer.resolver, consumer.requesterId, consumer.deploymentId)
  enrolledLauncherMounts ??= deployment.targets['full-codex'].services['a2a-launcher'].volumes
  return deployment
}

/** Resolve immutable worker artifacts per launch from the same signed public definition. */
export async function launcherWorkerImage(kind: 'codex' | 'claude'): Promise<string> {
  if (!env.RUNTIME_CONFIG_BOOTSTRAP_FILE) return kind === 'codex' ? CODEX_IMAGE : CLAUDE_IMAGE
  launcherRuntimeConfigResolver()
  const consumer = liveConfigConsumer!
  const config = await readPublicLocalStack(consumer.resolver, consumer.requesterId)
  return config.targets['full-codex'].services['a2a-launcher'].workerImages![kind]
}

export async function launchCreatorAuthorizedRuntime(
  createdBy: string,
  targetAgentId: string,
  policy: LauncherAccessPolicy | null,
  envAllowed: Set<string>,
  resolver: RuntimeConfigResolver | null,
): Promise<boolean> {
  // Runtime launch authority comes only from the audited ACL plane.
  void policy
  void envAllowed
  if (!resolver) return false
  const legacyAllowed = false
  const decision = await authorizeRuntimeCapability({
    resolver,
    requesterId: createdBy,
    capability: 'agent.launch.create',
    target: `agent:${targetAgentId}`,
    surface: 'launcher.create',
    legacyAllowed,
  })
  return decision.allowed
}

// Gap #2b: the launch grant records the creators authorized to grant for this launch, with the
// launching creator auto-added (it already passed launchCreatorAuthorized above).
export function grantAllowedCreators(createdBy: string, policy: LauncherAccessPolicy | null, envAllowed: Set<string>): string[] {
  const raw = policy?.launcher?.allowed_creators
  const base = Array.isArray(raw) ? raw.filter((c): c is string => typeof c === 'string') : Array.from(envAllowed)
  return Array.from(new Set([...base, createdBy])).sort()
}

// Managed workers are always write-capable. Unmanaged/local launchers retain
// the older role/write-intent default for compatibility.
export function resolveLaunchAllowWrite(explicit: boolean | undefined, role: string | undefined, writeIntent: boolean, managed = false): boolean {
  if (managed) {
    if (explicit === false) throw new Error('managed_worker_contract_violation:allow_write')
    return true
  }
  if (typeof explicit === 'boolean') return explicit
  return role === 'developer' || writeIntent
}

// Gap #4: a profile_required worker with no profile root mounted would run with no /app/agents
// mount — an unmet hard requirement. Fail-closed rather than silently degrade.
export function checkLaunchProfileRequirement(profileRequired: boolean, profileRootHost: string | undefined): { ok: true } | { ok: false; error: string } {
  if (profileRequired && !profileRootHost) return { ok: false, error: 'profile_root_required' }
  return { ok: true }
}

// Gap #3: the scope grant the issuer reads MUST be written BEFORE the container starts, so a
// worker requesting a token during startup does not race the grant write and get scope_denied.
// This orchestrates: write grant (provisional) -> start runtime -> wait presence -> update grant.
// Deps are injected so the ordering is deterministically testable without live Redis/Docker.
export type LaunchSequenceResult =
  | { ok: true; runtimeId: string; status: string }
  | { ok: false; error: string; status: number; detail?: unknown }

// --- Lifecycle events on NATS (13455) ---------------------------------------
// The worker owns its transitions. The launcher announces only what it alone sees: a container
// start, a drain intent it wrote, and a confirmed reap. Core NATS, best effort: Redis is the truth.
type LifecyclePublish = (subject: string, payload: Uint8Array) => void
let lifecyclePublish: LifecyclePublish | null = null
let lifecycleAnnounceFailing = false
// The deployment contract names the host; an unmanaged launcher falls back to the OS host name.
const LIFECYCLE_HOST = DEPLOYMENT_CONTRACT?.hostId ?? hostname()

/**
 * Publish one launcher lifecycle event. It never throws and never blocks a launch or a reap.
 * A failure is logged once per failure episode.
 *
 * @returns true when the NATS client accepted the event.
 */
export function announceLauncherLifecycle(
  agentId: string,
  state: LauncherLifecycleState,
  reason: string,
  counts?: { active_count?: number; queue_count?: number },
  publish: LifecyclePublish | null = lifecyclePublish,
): boolean {
  try {
    const event = launcherLifecycleEvent({ agentId, host: LIFECYCLE_HOST, state, reason, counts })
    if (!event) throw new Error('lifecycle_event_invalid')
    if (!publish) throw new Error('lifecycle_bus_unavailable')
    const prefix = buildA2ANamespaceEnv().A2A_SUBJECT_PREFIX
    const subject = lifecycleSubject(prefix, agentId)
    assertA2ASubject(subject, prefix)
    publish(subject, new TextEncoder().encode(JSON.stringify(event)))
    lifecycleAnnounceFailing = false
    log('a2a_lifecycle_event_published', { agent_id: agentId, state, source: 'launcher' })
    return true
  } catch (e) {
    if (!lifecycleAnnounceFailing) warn('a2a_lifecycle_event_publish_failed', { agent_id: agentId, state, error: e instanceof Error ? e.message : String(e) })
    lifecycleAnnounceFailing = true
    return false
  }
}

/** Open the lifecycle bus connection in the background. A launch never waits for it. */
export async function connectLifecycleBus(
  open: () => Promise<{ publish: LifecyclePublish }> = () => connect({
    servers: NATS_URL, name: `a2a-launcher-lifecycle@${LIFECYCLE_HOST}`, reconnect: true, maxReconnectAttempts: -1, waitOnFirstConnect: true,
  }),
): Promise<void> {
  try {
    const nc = await open()
    lifecyclePublish = (subject, payload) => nc.publish(subject, payload)
    log('a2a_lifecycle_bus_connected', { host: LIFECYCLE_HOST })
  } catch (e) {
    warn('a2a_lifecycle_bus_connect_failed', { error: e instanceof Error ? e.message : String(e) })
  }
}

export async function runLaunchSequence(deps: {
  recordGrant: (status: string, runtimeId?: string) => Promise<void>
  startRuntime: () => Promise<{ ok: true; runtimeId: string; status: string } | { ok: false; error: string; detail?: unknown }>
  waitPresence: () => Promise<boolean>
  rollbackGrant?: () => Promise<void>
  /** Called once after the container starts (13455 `launched` event). */
  announceLaunched?: () => void
}): Promise<LaunchSequenceResult> {
  await deps.recordGrant('starting')
  const runtime = await deps.startRuntime()
  if (!runtime.ok) {
    // Finding 3: the provisional grant was written before the runtime; a failed start must not
    // leave it dangling for a worker that will never exist. Roll it back (best-effort; the
    // provisional TTL is the backstop if this itself fails).
    if (deps.rollbackGrant) { try { await deps.rollbackGrant() } catch {} }
    return { ok: false, error: runtime.error, status: 500, detail: runtime.detail }
  }
  deps.announceLaunched?.()
  const ready = await deps.waitPresence()
  const status = ready ? 'ready' : runtime.status
  await deps.recordGrant(status, runtime.runtimeId)
  return { ok: true, runtimeId: runtime.runtimeId, status }
}

// --- Ephemeral-worker reaper (Issue 4) ---------------------------------------
export type ReapableContainer = {
  cleanupPolicy: string | undefined
  running: boolean
  startedAtMs: number | null // container start (epoch ms); null when unknown
  present: boolean // worker presence lease still held in Redis
  lifecycle?: unknown // sanitized below; missing/invalid state fails safe
  drainIntent?: unknown
  /** True when the container's agent id is in the declared standing set. */
  standingId?: boolean
  /**
   * How long the absence of presence has lasted, in ms. `null` means the absence is not proven:
   * either presence was just lost, or the read failed. Review finding [1]: the orphan grace must
   * measure the ABSENCE, not the container age, or one transient Redis error reaps every idle
   * container older than the grace in a single pass.
   */
  orphanAgeMs?: number | null
}

export type ReapDecision = {
  reap: boolean
  action: 'keep' | 'renew' | 'drain' | 'defer' | 'reap'
  reason: string
  alert?: 'lifecycle-missing' | 'lifecycle-invalid' | 'drain-intent-invalid' | 'presence-lost-active' | 'presence-lost-unconfirmed' | 'terminal-undelivered' | 'start-time-invalid' | 'exited-unconfirmed' | 'cleanup-policy-unknown' | 'drain-not-acknowledged' | 'delivery-retry-active' | 'delivery-debt-outstanding' | 'exited-reaped-undelivered' | 'exited-reaped-unconfirmed'
  age_ms: number | null
  expires_at?: string
  lifecycle_state?: string
  active_count?: number
  queue_count?: number
  drain_requested_at?: string
}

const elapsedAtLeast = (now: number, timestamp: string | undefined, graceMs: number): boolean =>
  !!timestamp && Number.isFinite(Date.parse(timestamp)) && now - Date.parse(timestamp) >= graceMs

// Pure drain/teardown decision. Max lifetime first requests drain; it never
// authorizes destructive teardown while queued/active work exists. A running
// container with missing or invalid lifecycle data is always deferred and alerted.
export function shouldReapContainer(c: ReapableContainer, now: number, opts: { maxLifetimeMs: number; graceMs: number; boundedIdleMaxMs?: number; idleGraceMs?: number; orphanGraceMs?: number; drainAckMaxMs?: number; drainBusyOnExpiry?: boolean }): ReapDecision {
  const boundedIdleMaxMs = opts.boundedIdleMaxMs ?? BOUNDED_IDLE_MAX_MS
  const orphanGraceMs = opts.orphanGraceMs ?? REAPER_ORPHAN_GRACE_MS
  // The bound that applies to THIS container. An ephemeral worker is bounded by max lifetime;
  // every other policy is bounded by the idle age. `expires_at` must report the bound that
  // actually applies, or an operator reads a 30 minute worker as a 60 minute worker.
  const effectiveBoundMs = isEphemeralCleanupPolicy(c.cleanupPolicy) ? opts.maxLifetimeMs : boundedIdleMaxMs
  const validStartedAt = c.startedAtMs != null && Number.isFinite(c.startedAtMs) && Math.abs(c.startedAtMs + effectiveBoundMs) <= 8.64e15
  const ageMs = validStartedAt ? Math.max(0, now - c.startedAtMs!) : null
  let expiresAt: string | undefined
  if (validStartedAt) {
    try { expiresAt = new Date(c.startedAtMs + effectiveBoundMs).toISOString() } catch {}
  }
  const base = { age_ms: ageMs, ...(expiresAt ? { expires_at: expiresAt } : {}) }
  const policyAlert = isEphemeralCleanupPolicy(c.cleanupPolicy) || isStandingCleanupPolicy(c.cleanupPolicy)
    ? undefined
    : KNOWN_BOUNDED_CLEANUP_POLICIES.has(c.cleanupPolicy ?? '') ? undefined : 'cleanup-policy-unknown' as const
  // The allowlist is authoritative: the policy value selects the BOUND, never the exemption.
  // A container that merely says `standing` but whose id is not in the declared list is bounded.
  // Review finding CR-5. An explicit ephemeral policy still wins, so a standing id that asks to
  // be removed is removed. The empty-allowlist contradiction is refused in the reaper loop.
  const standing = !isEphemeralCleanupPolicy(c.cleanupPolicy) && c.standingId === true
  if (standing) {
    return { reap: false, action: 'renew', reason: 'cleanup-standing', ...base }
  }
  if (ageMs === null) {
    return { reap: false, action: 'defer', reason: 'start-time-unknown', alert: 'start-time-invalid', ...base }
  }

  const lifecycle = sanitizeWorkerLifecycle(c.lifecycle)
  // Absence is only proven when the caller observed it for the whole grace. A fresh loss, or a
  // presence read that failed, passes `null` and cannot authorize an orphan reap.
  const orphanProven = c.orphanAgeMs != null && c.orphanAgeMs >= orphanGraceMs
  // Second condition (review finding CR-2): the durable snapshot must ALSO be old. A worker that
  // took a job inside the partition window keeps a fresh `updated_at` while its presence is lost,
  // and the idle/active counts in that snapshot are stale exactly because publish failed. Without
  // this, a 2h-old worker whose presence blipped 10 minutes ago dies with its live job.
  const snapshotAgeMs = lifecycle && Number.isFinite(Date.parse(lifecycle.updated_at)) ? now - Date.parse(lifecycle.updated_at) : null
  const orphanEvidenceProven = orphanProven && (snapshotAgeMs == null || snapshotAgeMs >= orphanGraceMs)
  if (!lifecycle) {
    if (c.lifecycle == null && !c.running && !c.present && orphanProven) {
      return { reap: true, action: 'reap', reason: 'lifecycle-missing-idle', ...base, ...(policyAlert ? { alert: policyAlert } : {}) }
    }
    return {
      reap: false,
      action: 'defer',
      reason: c.lifecycle == null ? 'lifecycle-missing' : 'lifecycle-invalid',
      alert: c.lifecycle == null ? 'lifecycle-missing' : 'lifecycle-invalid',
      ...base,
    }
  }
  const state = {
    lifecycle_state: lifecycle.state,
    active_count: lifecycle.active_count,
    queue_count: lifecycle.queue_count,
    ...(lifecycle.drain_requested_at ? { drain_requested_at: lifecycle.drain_requested_at } : {}),
  }
  const active = lifecycle.active_count > 0 || lifecycle.queue_count > 0
  const drainIntent = c.drainIntent == null ? null : sanitizeWorkerDrainIntent(c.drainIntent)
  if (c.drainIntent != null && !drainIntent) {
    return { reap: false, action: 'defer', reason: 'drain-intent-invalid', alert: 'drain-intent-invalid', ...base, ...state }
  }
  // Ticket 13184 (PR 711 review finding 3): a running worker that still owes a reply is never reaped,
  // in ANY branch below. It publishes `delivery_retry_at` while a redelivery is scheduled and moves
  // it at every attempt; a value older than the orphan grace belongs to a process that no longer
  // runs the redelivery, so it stops protecting the container.
  if (c.running && redeliveryScheduled(lifecycle.delivery_retry_at, now, orphanGraceMs)) {
    return { reap: false, action: 'defer', reason: 'delivery-retry-active', alert: 'delivery-retry-active', ...base, ...state }
  }

  // A queued job or an owed reply protects every teardown path, including exited workers.
  if (active) {
    // A public stack's signed policy asks an expired busy worker to drain; the drain lets the jobs
    // finish (06a). A fleet launcher defers the automatic drain until the jobs finish (30a 13331).
    const ephemeralBound = isEphemeralCleanupPolicy(c.cleanupPolicy)
    if (opts.drainBusyOnExpiry && c.running && c.present && !drainIntent && lifecycle.state !== 'draining'
      && ageMs >= (ephemeralBound ? opts.maxLifetimeMs : boundedIdleMaxMs)) {
      return { reap: false, action: 'drain', reason: ephemeralBound ? 'max-lifetime' : 'bounded-idle', ...base, ...state, ...(policyAlert ? { alert: policyAlert } : {}) }
    }
    return { reap: false, action: 'defer', reason: c.present ? 'active-work-draining' : 'presence-lost-with-active-work',
      ...(c.present ? {} : { alert: 'presence-lost-active' as const }), ...base, ...state }
  }
  if (lifecycle.delivery_debt && lifecycle.last_terminal?.delivered !== false) {
    return { reap: false, action: 'defer', reason: 'delivery-debt-outstanding', alert: 'delivery-debt-outstanding', ...base, ...state }
  }
  if (lifecycle.last_terminal?.delivered === false) {
    return { reap: false, action: 'defer', reason: 'terminal-not-delivered', alert: 'terminal-undelivered', ...base, ...state }
  }
  const idleGraceMs = opts.idleGraceMs ?? WORKER_IDLE_GRACE_MS
  const jobTimes = [lifecycle.terminal_at, lifecycle.last_terminal?.at].filter((at): at is string => !!at && Number.isFinite(Date.parse(at)))
  const idleSince = jobTimes.sort((a, b) => Date.parse(b) - Date.parse(a))[0] ?? lifecycle.ready_at ?? lifecycle.updated_at
  const explicitlyReleased = ['operator', 'shutdown'].includes(drainIntent?.reason ?? lifecycle.reason ?? '')
  // An explicit drain is the requester's release. Automatic lifetime limits cannot shorten idle grace.
  if (c.running && !active && !explicitlyReleased &&
      !elapsedAtLeast(now, idleSince, idleGraceMs)) {
    return { reap: false, action: 'keep', reason: 'worker-idle-grace', ...base, ...state }
  }

  if (lifecycle.state === 'terminal' || lifecycle.state === 'error') {
    const delivered = lifecycle.last_terminal?.delivered === true
    if (!delivered) {
      return { reap: false, action: 'defer', reason: 'terminal-not-delivered', alert: 'terminal-undelivered', ...base, ...state }
    }
    const terminalAt = lifecycle.terminal_at ?? lifecycle.last_terminal?.at
    if (!elapsedAtLeast(now, terminalAt, opts.graceMs)) {
      return { reap: false, action: 'defer', reason: 'terminal-grace', ...base, ...state }
    }
    return { reap: true, action: 'reap', reason: lifecycle.state === 'terminal' ? 'terminal-delivered' : 'error-delivered', ...base, ...state }
  }

  if (!c.running) {
    if (lifecycle.state === 'idle' && elapsedAtLeast(now, lifecycle.updated_at, opts.graceMs)) {
      return { reap: true, action: 'reap', reason: 'container-exited-idle-safe', ...base, ...state }
    }
    // The record of an exited container is frozen: a `running` or `draining` state there describes a
    // process that is gone. Bounded: past the orphan grace the container is retired with an alert.
    if (elapsedAtLeast(now, lifecycle.updated_at, orphanGraceMs)) {
      return { reap: true, action: 'reap', reason: 'container-exited-stale-record', alert: 'exited-reaped-unconfirmed', ...base, ...state }
    }
    return { reap: false, action: 'defer', reason: 'container-exited-state-unconfirmed', alert: 'exited-unconfirmed', ...base, ...state }
  }

  if (!c.present) {
    if (active) {
      return { reap: false, action: 'defer', reason: 'presence-lost-with-active-work', alert: 'presence-lost-active', ...base, ...state }
    }
    // A durable idle snapshot can be stale precisely because presence/publish was lost, so a
    // fresh loss still defers. Only an absence the caller has observed for the whole orphan
    // grace, with an equally old snapshot, makes the container an orphan.
    if (orphanEvidenceProven) {
      return { reap: true, action: 'reap', reason: 'presence-gone-idle', ...base, ...state, ...(policyAlert ? { alert: policyAlert } : {}) }
    }
    return { reap: false, action: 'defer', reason: 'presence-gone-unconfirmed', alert: 'presence-lost-unconfirmed', ...base, ...state }
  }

  const ephemeral = isEphemeralCleanupPolicy(c.cleanupPolicy)
  const expired = ageMs >= (ephemeral ? opts.maxLifetimeMs : boundedIdleMaxMs)
  if (expired && !drainIntent && lifecycle.state !== 'draining') {
    return { reap: false, action: 'drain', reason: ephemeral ? 'max-lifetime' : 'bounded-idle', ...base, ...state, ...(policyAlert ? { alert: policyAlert } : {}) }
  }
  if (lifecycle.state === 'draining') {
    const drainAt = drainIntent?.requested_at ?? lifecycle.drain_requested_at
    if (!elapsedAtLeast(now, drainAt, opts.graceMs)) {
      return { reap: false, action: 'defer', reason: 'drain-grace', ...base, ...state }
    }
    return { reap: true, action: 'reap', reason: 'drained-idle-safe', ...base, ...state }
  }
  if (expired && drainIntent) {
    // The worker holds presence and reports idle, yet never enters `draining`. Without an alert and
    // a bound this defers forever and invisibly, and the 7 day intent TTL just repeats the cycle.
    // Review finding CR-10.
    const drainAt = drainIntent?.requested_at
    if (elapsedAtLeast(now, drainAt, opts.drainAckMaxMs ?? DRAIN_ACK_MAX_MS)) {
      return { reap: true, action: 'reap', reason: 'drain-unacknowledged-idle', ...base, ...state, ...(policyAlert ? { alert: policyAlert } : {}) }
    }
    return { reap: false, action: 'defer', reason: 'drain-not-acknowledged', alert: 'drain-not-acknowledged', ...base, ...state }
  }
  return { reap: false, action: 'keep', reason: 'within-lifetime', ...base, ...state, ...(policyAlert ? { alert: policyAlert } : {}) }
}

/** A redelivery is scheduled now, or was due less than `graceMs` ago (its process may still run it). */
export function redeliveryScheduled(deliveryRetryAt: string | undefined, now: number, graceMs: number): boolean {
  const at = deliveryRetryAt ? Date.parse(deliveryRetryAt) : NaN
  return Number.isFinite(at) && now < at + graceMs
}

export function newestValidWorkerLifecycle(...values: unknown[]): unknown {
  const valid = values
    .map((raw) => ({ raw, parsed: sanitizeWorkerLifecycle(raw) }))
    .filter((entry): entry is { raw: unknown; parsed: WorkerLifecycleSnapshot } => !!entry.parsed)
    .sort((a, b) => Date.parse(b.parsed.updated_at) - Date.parse(a.parsed.updated_at))
  if (valid.length) return valid[0]!.parsed
  return values.find((value) => value != null)
}

/**
 * Live presence is the current owner acknowledgement. If it exists but omits or
 * corrupts lifecycle, an older durable snapshot must not mask that failure and
 * authorize teardown. With no live owner, durable terminal evidence can still
 * prove that a delivered ephemeral job is safe to retire.
 */
export function selectReaperWorkerLifecycle(presencePresent: boolean, liveLifecycle: unknown, durableLifecycle: unknown): unknown {
  if (presencePresent && !sanitizeWorkerLifecycle(liveLifecycle)) return liveLifecycle
  return newestValidWorkerLifecycle(liveLifecycle, durableLifecycle)
}

export function dockerRemovalConfirmed(status: unknown): boolean {
  return typeof status === 'number' && ((status >= 200 && status < 300) || status === 404)
}

function containerAgentId(c: { Names?: string[]; Labels?: Record<string, string> }): string | undefined {
  const labelled = c.Labels?.['ai.alloyium.agent_id']
  if (labelled) return labelled
  const name = (c.Names ?? []).map((n) => n.replace(/^\//, '')).find((n) => n.startsWith('cc-agent-'))
  return name ? name.slice('cc-agent-'.length) : undefined
}

/**
 * Remove the identity files the launcher wrote for a reaped worker. A containerised launcher
 * mounts its secret store read-write (read-write), so this runs on both the
 * containerised and the host-native launcher. Every path is built from a validated id, never
 * from raw input, and the host sweeper retries anything this misses.
 */
export function removeWorkerIdentityFiles(agentId: string, dir: string = SECRETS_DIR): string[] {
  if (!AGENT_ID_RE.test(agentId)) return []
  const removed: string[] = []
  // `.nk` is the real nkey seed (onboard.ts:74,131). `.nkey` was dead code: nothing writes it.
  for (const name of [`${agentId}.seed`, `${agentId}.pub`, `${agentId}.a2a.env`, `${agentId}.nk`, `${agentId}.shim.env`]) {
    const path = join(dir, name)
    if (!existsSync(path)) continue
    try {
      rmSync(path, { force: true })
      removed.push(name)
    } catch (e) {
      warn('worker_identity_gc_failed', { agent_id: agentId, file: name, error: e instanceof Error ? e.message : String(e) })
    }
  }
  return removed
}

/**
 * Delete every Redis artifact of a reaped worker, remove its identity files, and queue the id
 * for host-side garbage collection. The host sweeper (scripts/a2a-gc-sweeper.ts) removes the
 * per-agent inbox state directory and reports the orphan worktree. Without this, a reaped
 * container left presence, a grant, an index entry, a lifecycle record and a pubkey behind:
 * 1018 dead pubkeys outlived 222 dead containers.
 */
// The client is injectable so the delete-reporting path is testable without a live bus.
export async function reapWorkerRedisArtifacts(agentId: string, now: number, redis: RedisClient = getRedis(), deployment?: PublicLocalStack): Promise<string[]> {
  const effectiveDeployment = deployment ?? await launcherPublicDeployment()
  const keys = launcherControlKeys(effectiveDeployment)
  const publicKeyPrefix = effectiveDeployment ? DEFAULT_A2A_NAMESPACE_ENV.A2A_PUBKEY_KEY_PREFIX : PUBKEY_KEY_PREFIX
  const removed: string[] = []
  const deletions: Array<[string, string[]]> = [
    ['presence', [`${effectiveDeployment ? DEFAULT_A2A_NAMESPACE_ENV.A2A_PRESENCE_KEY_PREFIX : PRESENCE_KEY_PREFIX}${agentId}`]],
    // Per-agent topic subscription key (a2a-channel.ts:2045). No TTL, so it outlives the worker
    // until this delete. Review finding CR-7.
    ['topics', [`${effectiveDeployment ? DEFAULT_A2A_NAMESPACE_ENV.A2A_TOPICS_KEY_PREFIX : TOPICS_KEY_PREFIX}${agentId}`]],
    ['grant', [`${keys.root}agent:${agentId}`]],
    // The private reply routes go with the lifecycle record: a reaped id that is launched
    // again must not answer the requesters of the reaped worker.
    ['lifecycle', [`${keys.lifecycle}${agentId}`, `${keys.drain}${agentId}`, `${keys.root}reply-routes:${agentId}`]],
    // The pubkey key prefix MUST resolve the same way the launch-assertion verifier resolves it.
    // A zero count here is reported, not assumed away: a key that was never written and a key
    // written under another prefix look identical otherwise, and the second case leaves a
    // reaped id able to authenticate. Review finding [2], 2026-09-13.
    // Residual window (review finding [4]): a2a_core and a2a-channel cache verified keys for
    // A2A_KEY_CACHE_TTL_S (default 300 s) with no signal on DELETE, so a signature from a reaped
    // id still verifies for up to that long. The cache is pre-existing; the window is documented
    // rather than closed here.
    ['pubkey', [`${publicKeyPrefix}${agentId}`, ...(effectiveDeployment ? [`${publicKeyPrefix}${agentId}:signing-reference`] : [])]],
  ]
  for (const [label, keys] of deletions) {
    try {
      if (label === 'grant' && effectiveDeployment && env.RUNTIME_CONFIG_BOOTSTRAP_FILE && liveConfigConsumer) {
        const config = await readPublicLauncherGrantConfiguration(redis, liveConfigConsumer.resolver, liveConfigConsumer.requesterId, liveConfigConsumer.deploymentId)
        await publicLauncherGrantOperation(redis, config, { kind: 'delete', agentId })
        removed.push(label)
        continue
      }
      const deleted = await redis.send('DEL', keys)
      const count = typeof deleted === 'number' ? deleted : 0
      if (count > 0) removed.push(label)
      else if (label === 'pubkey') warn('worker_reap_pubkey_not_deleted', { agent_id: agentId, key_prefix: publicKeyPrefix, detail: 'no pubkey removed: verify the reaper and the verifier share A2A_PUBKEY_KEY_PREFIX' })
    } catch (e) {
      warn('worker_reap_gc_failed', { agent_id: agentId, artifact: label, error: e instanceof Error ? e.message : String(e) })
    }
  }
  try {
    await redis.send('SREM', [`${keys.root}index`, agentId])
    removed.push('index')
  } catch (e) {
    warn('worker_reap_gc_failed', { agent_id: agentId, artifact: 'index', error: e instanceof Error ? e.message : String(e) })
  }
  try {
    const files = removeWorkerIdentityFiles(agentId, effectiveDeployment?.targets['full-codex'].services['a2a-launcher'].workerRuntime?.identityDirectory.launcherPath ?? SECRETS_DIR)
    if (files.length) removed.push('identity_files')
  } catch (e) {
    warn('worker_reap_gc_failed', { agent_id: agentId, artifact: 'identity_files', error: e instanceof Error ? e.message : String(e) })
  }
  try {
    await redis.send('ZADD', [`${keys.root}gc:queue`, String(now), agentId])
    removed.push('gc_queued')
  } catch (e) {
    warn('worker_reap_gc_failed', { agent_id: agentId, artifact: 'gc_queue', error: e instanceof Error ? e.message : String(e) })
  }
  return removed
}

/**
 * Count managed containers by role. `job_scoped` is the leak gauge: it is 0 when every
 * container belongs to a declared standing id. Before this, nothing measured that.
 */
export function summarizeContainerHygiene(
  containers: Array<{ Names?: string[]; Labels?: Record<string, string> }>,
  standingIds: Set<string> = STANDING_AGENT_IDS,
): { managed: number; standing: number; job_scoped: number } {
  let standing = 0
  for (const c of containers) {
    const id = containerAgentId(c)
    if (id && standingIds.has(id)) standing += 1
  }
  return { managed: containers.length, standing, job_scoped: containers.length - standing }
}

/**
 * Publish the cheap hygiene counters so drift is visible without a manual audit. The
 * expensive counters (stale pubkeys, identity files, worktree bytes) belong to the host
 * sweeper, which already walks those stores.
 */
async function publishReaperHygiene(containers: unknown[], deployment?: PublicLocalStack): Promise<void> {
  const { root } = deployment ? launcherControlKeys(deployment) : await currentLauncherControlKeys()
  const policy = deployment?.lifecycle.reaper
  const warnDepth = policy?.gcQueueWarnDepth ?? GC_QUEUE_WARN_DEPTH
  const standingIds = policy ? new Set(policy.standingAgentIds) : await runtimeStandingAgentIds()
  if (!standingIds) return
  const counts = summarizeContainerHygiene(containers as Array<{ Names?: string[]; Labels?: Record<string, string> }>, standingIds)
  const indexSize = await getRedis().send('SCARD', [`${root}index`]).catch(() => null)
  // Review finding CR-3: the GC queue has no TTL, so a host without a scheduled sweeper grows it
  // one member per reap. The depth is published and alarmed here, where the producer lives.
  const gcDepth = await getRedis().send('ZCARD', [`${root}gc:queue`]).catch(() => null)
  const fields: Record<string, number> = {
    managed_containers: counts.managed,
    standing_containers: counts.standing,
    job_scoped_containers: counts.job_scoped,
    ...(typeof indexSize === 'number' ? { launcher_index_size: indexSize } : {}),
    // Distinct from the sweeper's `gc_queue_depth_after_sweep`. Review finding N4.
    ...(typeof gcDepth === 'number' ? { gc_queue_depth_producer: gcDepth } : {}),
    updated_at_ms: Date.now(),
  }
  await getRedis().send('HSET', [`${root}hygiene`, ...Object.entries(fields).flatMap(([k, v]) => [k, String(v)])]).catch(() => {})
  log('a2a_fleet_hygiene', fields)
  if (typeof gcDepth === 'number' && gcDepth > warnDepth) {
    logAt('warn', 'a2a_gc_queue_backlog', { gc_queue_depth: gcDepth, warn_depth: warnDepth, detail: 'host sweeper not collecting reaped ids; check the gc-sweeper timer on this host' })
  }
}

/**
 * How long presence has been absent per agent id. The orphan grace must measure the absence, not
 * the container age: the reaper is stateless between ticks, so without this a container older
 * than the grace is reaped by the FIRST tick that cannot read its presence, including a tick
 * where Redis merely failed. Bounded and pruned to the containers seen this tick, so it cannot
 * grow without limit. Review finding [1], 2026-09-13.
 */
const presenceAbsentSinceMs = new Map<string, number>()
const PRESENCE_ABSENCE_TRACKER_MAX = 2000

function trackPresenceAbsence(agentId: string, present: boolean, now: number, seen: Set<string>): number | null {
  if (present) return null
  const since = presenceAbsentSinceMs.get(agentId) ?? now
  presenceAbsentSinceMs.set(agentId, since)
  seen.add(agentId)
  return now - since
}

/**
 * Eviction above the cap is insertion-ordered, so a long-absent id can lose its clock and restart
 * the grace. That is the fail-safe direction: it delays a reap, never advances one. Review finding
 * N3, 2026-09-13.
 */
function prunePresenceAbsenceTracker(seen: Set<string>, max = PRESENCE_ABSENCE_TRACKER_MAX): void {
  for (const id of presenceAbsentSinceMs.keys()) {
    if (!seen.has(id)) presenceAbsentSinceMs.delete(id)
    else if (presenceAbsentSinceMs.size > max) presenceAbsentSinceMs.delete(id)
  }
}

/**
 * A container labelled `standing` while the allowlist is empty is a configuration contradiction.
 * The allowlist gates the exemption, so an empty list would bound every standing peer. Refuse the
 * whole tick and report it instead of reaping on a configuration error. Review finding CR-5.
 */
export function standingAllowlistContradiction(
  containers: Array<{ Labels?: Record<string, string> }>,
  standingIds: Set<string> = STANDING_AGENT_IDS,
  source: 'default' | 'env' | 'none' = STANDING_IDS_SOURCE,
): boolean {
  // `none` is not a contradiction: the operator stated that no id is exempt on this host. A
  // standing-labelled container is then correctly bounded and reaped. Without this, one leftover
  // container would refuse every tick forever and re-open the whole leak on that host.
  // Review finding from the round-2 re-verification, 2026-09-13.
  if (source === 'none') return false
  if (standingIds.size > 0) return false
  return containers.some((c) => c?.Labels?.['ai.alloyium.cleanup_policy'] === STANDING_CLEANUP_POLICY)
}

/** Refuse startup before binding the API if standing workers cannot be verified. */
async function verifyStandingReaperStartup(): Promise<void> {
  const configuration = await runtimeStandingConfiguration()
  if (configuration.source !== 'default') return
  const filters = encodeURIComponent(JSON.stringify({ label: ['ai.alloyium.cleanup_policy=standing'] }))
  const result = await dockerJson('GET', `/containers/json?all=1&filters=${filters}`)
  if (result.status !== 200 || !Array.isArray(result.body)) {
    throw new Error('reaper_standing_verification_failed')
  }
  if (standingAllowlistContradiction(result.body, configuration.ids!, configuration.source)) {
    logAt('error', 'reaper_disabled_no_config_plane', { detail: 'standing workers require a verified live standing list; startup refused' })
    throw new Error('reaper_disabled_no_config_plane')
  }
}

/**
 * One reaper for both deployment kinds. A public stack (`deployment`) follows its signed reaper
 * policy: its own standing list, timings, key namespace and Compose ownership checks. A fleet
 * launcher follows the signed standing patterns (boot list as the migration fallback), keeps idle
 * workers for their idle grace, closes admission before an idle teardown, and refreshes the signed
 * rules and the lifecycle evidence before every destructive step.
 */
export async function reapEphemeralWorkers(deps: Partial<{
  redis: Pick<RedisClient, 'get' | 'send'>
  dockerJson: typeof dockerJson
  dockerRequest: typeof dockerRequest
  deployment: PublicLocalStack
  readDeployment: () => Promise<PublicLocalStack>
  now: () => number
  idleGrace: (creator: string | undefined, agentId: string) => Promise<number>
  collect: (agentId: string, now: number) => Promise<string[]>
  hygiene: typeof publishReaperHygiene
  announce: typeof announceLauncherLifecycle
  runtimeConfigResolver: RuntimeConfigResolver | null
  legacyStandingIds: ReadonlySet<string>
}> = {}): Promise<void> {
  const redis = deps.redis ?? getRedis()
  const request = deps.dockerRequest ?? dockerRequest
  const json = deps.dockerJson ?? dockerJson
  const clock = deps.now ?? Date.now
  const announce = deps.announce ?? announceLauncherLifecycle
  // The filter requires the label to EXIST, so a container started outside the launcher (a manual
  // `docker run` with no label) is never bounded. Review finding [6]: pre-existing, and the safe
  // direction, but it means the reaper covers launcher-managed containers only.
  const deployment = deps.readDeployment ? await deps.readDeployment()
    : deps.deployment ?? await launcherPublicDeployment()
  const policy = deployment ? publicReaperPolicySchema.parse(deployment.lifecycle.reaper) : undefined
  if (policy && !policy.enabled) return
  const drainIntentTtlSeconds = policy?.drainIntentTtlSeconds ?? REAPER_DRAIN_INTENT_TTL_S
  const presencePrefix = deployment ? DEFAULT_A2A_NAMESPACE_ENV.A2A_PRESENCE_KEY_PREFIX : PRESENCE_KEY_PREFIX
  const keys = launcherControlKeys(deployment)
  // Compose's project label is the deployment ownership protocol. Agent ids alone
  // are not globally unique across isolated public stacks on one Docker daemon.
  const project = deployment?.targets['full-codex'].name
  const ownsProject = (labels?: Record<string, string>): boolean => !deployment || labels?.['com.docker.compose.project'] === project
  const resolver = deployment ? null : deps.runtimeConfigResolver === undefined
    ? runtimeConfigResolverFromRedis(getRedis(), env) : deps.runtimeConfigResolver
  // A public stack exempts the ids of its signed reaper policy. A fleet launcher reads the signed
  // standing patterns, with the boot list as the migration fallback.
  const readStandingPatterns = async (): Promise<Set<string> | null> => deployment
    ? new Set(policy!.standingAgentIds)
    : runtimeStandingPatterns(resolver, env.A2A_AGENT_ID ?? 'a2a-launcher', deps.legacyStandingIds ?? STANDING_AGENT_IDS)
  const isStanding = (agentId: string, standing: ReadonlySet<string>): boolean =>
    deployment ? standing.has(agentId) : standingPatternMatches(agentId, standing)
  const filters = encodeURIComponent(JSON.stringify({ label: ['ai.alloyium.cleanup_policy',
    ...(deployment ? [`com.docker.compose.project=${project}`] : [])] }))
  const res = await json('GET', `/containers/json?all=1&filters=${filters}`)
  if (res.status !== 200 || !Array.isArray(res.body)) {
    logAt('warn', 'reaper_list_failed', { status: res.status })
    return
  }
  const containers = res.body.filter(c => ownsProject(c?.Labels))
  const standingPatterns = await readStandingPatterns()
  if (!standingPatterns) { logAt('warn', 'reaper_standing_projection_unavailable', {}); return }
  if (standingAllowlistContradiction(containers, standingPatterns, standingPatterns.size ? 'env' : 'none')) {
    logAt('error', 'reaper_standing_allowlist_empty', {
      detail: 'a container carries cleanup_policy=standing but the standing allowlist is empty; no container is reaped this tick, because the allowlist gates the exemption',
      managed: containers.length,
    })
    return
  }
  const now = clock()
  const absenceSeen = new Set<string>()
  let presenceReadFailures = 0
  for (const c of containers) {
    // Re-read immediately before this worker's maintenance decision. A public sweep owns one signed
    // policy snapshot; a fleet launcher refreshes its signed rules before each destructive step below.
    const standingIds = deployment ? new Set(policy!.standingAgentIds) : standingPatterns
    if (standingAllowlistContradiction([c], standingIds, standingIds.size ? 'env' : 'none')) return
    const cleanupPolicy = c?.Labels?.['ai.alloyium.cleanup_policy']
    const agentId = containerAgentId(c)
    const id = String(c?.Id ?? '')
    let ownedLabels: Record<string, string> | undefined
    const currentContainerOwned = async (): Promise<boolean> => {
      if (!deployment) return true
      ownedLabels = undefined
      if (!id || !agentId) return false
      try {
        const inspected = await json('GET', `/containers/${encodeURIComponent(id)}/json`)
        const labels = inspected.body?.Config?.Labels
        if (inspected.status !== 200 || inspected.body?.Id !== id || !ownsProject(labels)
          || containerAgentId({ Labels: labels }) !== agentId) return false
        ownedLabels = labels
        return true
      } catch { return false }
    }
    // Do not consult this bus's lifecycle or credentials for a foreign container,
    // even if an inventory provider ignored Docker's project filter.
    if (!await currentContainerOwned()) continue
    // Only a declared standing id is exempt. Every other policy is bounded, so a one-off
    // launch that omitted cleanup_policy no longer holds a container forever.
    if (!isEphemeralCleanupPolicy(cleanupPolicy) && agentId && isStanding(agentId, standingIds)) continue
    const running = String(c?.State ?? '').toLowerCase() === 'running'
    const startedAtMs = typeof c?.Created === 'number' ? c.Created * 1000 : null
    // A read error is NOT an absence. It must never advance the absence tracker, or a Redis
    // hiccup would authorize an orphan reap.
    let presenceKnown = true
    let presenceRaw: string | null = null
    if (agentId) {
      try {
        presenceRaw = await redis.get(`${presencePrefix}${agentId}`)
      } catch {
        presenceKnown = false
        presenceReadFailures += 1
      }
    }
    const orphanAgeMs = agentId && presenceKnown ? trackPresenceAbsence(agentId, !!presenceRaw, now, absenceSeen) : null
    let presence: Record<string, unknown> | null = null
    if (presenceRaw) { try { presence = JSON.parse(presenceRaw) } catch {} }
    const lifecycleRaw = agentId ? await redis.get(`${keys.lifecycle}${agentId}`).catch(() => '{}') : null
    let durableLifecycle: unknown = null
    if (lifecycleRaw) { try { durableLifecycle = JSON.parse(lifecycleRaw) } catch { durableLifecycle = {} } }
    const drainRaw = agentId ? await redis.get(`${keys.drain}${agentId}`).catch(() => '{}') : null
    let drainIntent: unknown = null
    if (drainRaw) { try { drainIntent = JSON.parse(drainRaw) } catch { drainIntent = {} } }
    const lifecycle = selectReaperWorkerLifecycle(!!presenceRaw, presence?.lifecycle, durableLifecycle)
    // Missing or corrupt public evidence never proves idle, regardless of absence age.
    if (deployment && !sanitizeWorkerLifecycle(lifecycle)) continue
    // The signed public reaper policy has no idle grace field; a fleet worker keeps its signed idle grace.
    const idleGraceMs = deployment ? 0 : agentId ? await (deps.idleGrace ?? ((creator, id) =>
      resolveWorkerIdleGraceMs(runtimeConfigResolverFromRedis(getRedis(), env), creator, id)))(
        c?.Labels?.['ai.alloyium.created_by'], agentId) : WORKER_IDLE_GRACE_MS
    const reapOptions = { maxLifetimeMs: policy?.maxLifetimeMs ?? EPHEMERAL_MAX_LIFETIME_MS, graceMs: policy?.graceMs ?? REAPER_PRESENCE_GRACE_MS,
      boundedIdleMaxMs: policy?.boundedIdleMaxMs ?? BOUNDED_IDLE_MAX_MS, idleGraceMs, orphanGraceMs: policy?.orphanGraceMs ?? REAPER_ORPHAN_GRACE_MS,
      drainAckMaxMs: policy?.drainAckMaxMs ?? DRAIN_ACK_MAX_MS, drainBusyOnExpiry: !!deployment }
    const decision = shouldReapContainer({ cleanupPolicy, running, startedAtMs, present: !!presenceRaw, orphanAgeMs, lifecycle, drainIntent, standingId: !!agentId && isStanding(agentId, standingIds) }, now, reapOptions)
    logAt(decision.alert ? 'warn' : 'info', 'worker_reaper_decision', {
      agent_id: agentId,
      cleanup_policy: cleanupPolicy,
      action: decision.action,
      reason: decision.reason,
      age_ms: decision.age_ms,
      expires_at: decision.expires_at,
      lifecycle_state: decision.lifecycle_state,
      active_count: decision.active_count,
      queue_count: decision.queue_count,
      present: !!presenceRaw,
      orphan_age_ms: orphanAgeMs,
      alert: decision.alert,
    })
    const state = sanitizeWorkerLifecycle(lifecycle)?.state
    // A fleet worker closes admission before an idle teardown. A public stack drains on its signed policy only.
    const needsAdmissionClosure = !deployment && decision.reap && running && state === 'idle' &&
      !elapsedAtLeast(now, sanitizeWorkerDrainIntent(drainIntent)?.requested_at, DRAIN_ACK_MAX_MS)
    if ((decision.action === 'drain' || needsAdmissionClosure) && agentId) {
      if (!await currentContainerOwned()) continue
      // Pass the decision's own reason so a bounded-idle drain is not recorded as a max-lifetime
      // drain. Review finding CR-9.
      const drainReason = decision.reason === 'bounded-idle' ? 'bounded-idle' : 'max-lifetime'
      const intent = buildWorkerDrainIntent(drainReason, now, now + drainIntentTtlSeconds * 1000)
      const written = await redis.send('SET', [
        `${keys.drain}${agentId}`,
        JSON.stringify(intent),
        'NX',
        'EX',
        String(drainIntentTtlSeconds),
      ]).catch((e) => { warn('worker_drain_signal_failed', { agent_id: agentId, error: e instanceof Error ? e.message : String(e) }); return null })
      if (written === 'OK') announce(agentId, 'draining', drainReason, decision)
      continue
    }
    if (!decision.reap) continue
    if (!id) continue
    if (!agentId) continue
    // Public stack: re-read the ownership and the current work before each destructive action,
    // including after a failed stop attempt.
    const currentWorkAllowsRemoval = async (): Promise<boolean> => {
      if (!deployment) return true
      if (!agentId) return false
      if (!await currentContainerOwned()) return false
      let fresh: WorkerLifecycleSnapshot | null = null
      try { fresh = sanitizeWorkerLifecycle(JSON.parse(await redis.get(`${keys.lifecycle}${agentId}`) ?? 'null')) } catch {}
      return !!fresh && ['idle', 'draining', 'terminal', 'error'].includes(fresh.state)
        && fresh.active_count === 0 && fresh.queue_count === 0
        && fresh.last_terminal?.delivered !== false && fresh.delivery_debt?.delivered !== false
    }
    // Fleet launcher: refresh effective signed rules FIRST, then re-read lifecycle evidence before each operation.
    // Keep migration and last-good authority in the resolver. These reads and Docker are not atomic.
    const safeNow = async (): Promise<boolean> => {
      if (deployment) return currentWorkAllowsRemoval()
      try {
        const effectiveStanding = await readStandingPatterns()
        if (!effectiveStanding) return false
        const liveRaw = await redis.get(`${PRESENCE_KEY_PREFIX}${agentId}`)
        const latestRaw = await redis.get(`${LAUNCHER_KEY_PREFIX}lifecycle:${agentId}`)
        const latestDrainRaw = await redis.get(`${LAUNCHER_KEY_PREFIX}drain:${agentId}`)
        const live = liveRaw ? JSON.parse(liveRaw) : null
        const durable = latestRaw ? JSON.parse(latestRaw) : null
        const latest = selectReaperWorkerLifecycle(!!liveRaw, live?.lifecycle, durable)
        if (canonicalJson(latest ?? null) !== canonicalJson(lifecycle ?? null)) return false
        if (canonicalJson(latestDrainRaw ? JSON.parse(latestDrainRaw) : null) !== canonicalJson(drainIntent)) return false
        if (lifecycle == null) {
          if (liveRaw || latestRaw || running) return false
          // An exited orphan can restart between the list and the final check.
          const inspected = await json('GET', `/containers/${encodeURIComponent(id)}/json`)
          if (inspected.status !== 200 || inspected.body?.State?.Running !== false) return false
        } else {
          const checked = sanitizeWorkerLifecycle(latest)
          const durableChecked = sanitizeWorkerLifecycle(durable)
          if (!checked || !durableChecked || canonicalJson(checked) !== canonicalJson(durableChecked) ||
              checked.active_count || checked.queue_count || checked.delivery_debt ||
              checked.last_terminal?.delivered === false ||
              !['idle', 'terminal', 'error', 'draining'].includes(checked.state)) return false
        }
        return shouldReapContainer({ cleanupPolicy, running, startedAtMs, present: !!liveRaw,
          orphanAgeMs: liveRaw ? null : orphanAgeMs, lifecycle: latest,
          drainIntent, standingId: standingPatternMatches(agentId, effectiveStanding) }, clock(), {
          maxLifetimeMs: EPHEMERAL_MAX_LIFETIME_MS, graceMs: REAPER_PRESENCE_GRACE_MS,
          boundedIdleMaxMs: BOUNDED_IDLE_MAX_MS, idleGraceMs, orphanGraceMs: REAPER_ORPHAN_GRACE_MS,
        }).reap
      } catch { return false }
    }
    if (!await safeNow()) continue
    if (running) {
      // Docker encodes grace in seconds; public settings supply the live command
      // deadline in milliseconds. The fleet adapter retains its existing grace.
      const stopGraceSeconds = deployment ? Math.ceil(deployment.commandTimeoutMs / 1000) : 5
      const stopped = await request('POST', `/containers/${encodeURIComponent(id)}/stop?t=${stopGraceSeconds}`).catch(() => ({ status: 0 }))
      // A fleet stop must be confirmed; a public stack re-checks the current work after any stop attempt.
      if ((!deployment && ![204, 304].includes(stopped.status)) || !await safeNow()) continue
    }
    // Never force-delete a fleet container that restarted after the check. A public stack keeps its
    // forced removal behind the ownership and work re-checks above.
    const removed = await request('DELETE', `/containers/${encodeURIComponent(id)}?force=${deployment ? 'true' : 'false'}`).catch((e) => ({ status: 0, text: String(e) }))
    const removalConfirmed = dockerRemovalConfirmed(removed.status)
    // Keep durable lifecycle/drain evidence and launch grants when Docker did NOT confirm
    // removal; reapWorkerRedisArtifacts runs only on confirmed removal. A later tick can retry
    // safely. Deleting the evidence first would turn an extant container into unknown state.
    // Docker ids and their labels are immutable. After confirmed deletion the
    // last inspection before DELETE is the ownership evidence for credential GC;
    // inspecting a now-absent container cannot establish new authority.
    const gcRemoved = agentId && removalConfirmed && (!deployment || ownsProject(ownedLabels))
      ? await (deps.collect ?? ((workerId: string, at: number) => reapWorkerRedisArtifacts(workerId, at, redis as RedisClient, deployment)))(agentId, now) : []
    if (removalConfirmed) {
      announce(agentId, 'reaped', decision.reason)
      logAt('info', 'a2a_worker_reaped', {
        agent_id: agentId,
        cleanup_policy: cleanupPolicy,
        reason: decision.reason,
        age_ms: decision.age_ms,
        runtime_id: id.slice(0, 12),
        lifecycle_state: decision.lifecycle_state,
        active_count: decision.active_count,
        removed: gcRemoved,
      })
    } else {
      logAt('warn', 'worker_reap_unconfirmed', { agent_id: agentId, cleanup_policy: cleanupPolicy, reason: decision.reason, runtime_id: id.slice(0, 12), remove_status: removed.status, lifecycle_state: decision.lifecycle_state, active_count: decision.active_count })
    }
  }
  // Injected test I/O skips hygiene unless the test injects the hygiene publisher too.
  if (deps.hygiene || !deps.redis) await (deps.hygiene ?? publishReaperHygiene)(containers, deployment).catch((e) => logAt('warn', 'reaper_hygiene_failed', { error: e instanceof Error ? e.message : String(e) }))
  prunePresenceAbsenceTracker(absenceSeen, policy?.presenceAbsenceTrackerMax)
  if (presenceReadFailures > 0) {
    // One line per tick, not one per container. A failing Redis read means the orphan path is
    // closed for that container this tick, which is the safe direction.
    logAt('warn', 'reaper_presence_read_failed', { count: presenceReadFailures, detail: 'absence not proven for these containers; no orphan reap' })
  }
}

/** Poll signed policy independently of cleanup cadence, including while disabled.
 * Each sweep owns a snapshot; revisions only schedule future sweeps. No timers
 * overlap, and a failed read cannot authorize cleanup using stale policy.
 */
export async function startPublicEphemeralReaper(deps: {
  readDeployment: () => Promise<PublicLocalStack>
  run?: (deployment: PublicLocalStack) => Promise<void>
  now?: () => number
  setTimer?: (fn: () => void, ms: number) => any
  clearTimer?: (timer: any) => void
  onError?: (error: unknown) => void
}) {
  const now = deps.now ?? Date.now
  const arm = deps.setTimer ?? setTimeout
  const clear = deps.clearTimer ?? clearTimeout
  const run = deps.run ?? (deployment => reapEphemeralWorkers({ deployment }))
  let deployment = await deps.readDeployment()
  let lastSweep = now()
  let timer: any
  let closed = false
  let readFailed = false
  const schedule = () => {
    if (closed) return
    const policy = deployment.lifecycle.reaper
    // One millisecond is the runtime timer minimum once the deadline has elapsed.
    const untilSweep = Math.max(1, lastSweep + policy.intervalMs - now())
    timer = arm(() => refresh(), policy.enabled && !readFailed
      ? Math.min(deployment.transportRefreshMs, untilSweep) : deployment.transportRefreshMs)
    timer.unref?.()
  }
  const refresh = async () => {
    try {
      const next = await deps.readDeployment()
      if (closed) return
      deployment = next
      readFailed = false
      if (next.lifecycle.reaper.enabled && now() >= lastSweep + next.lifecycle.reaper.intervalMs) {
        lastSweep = now()
        await run(next)
      }
    } catch (error) { readFailed = true; deps.onError?.(error) }
    finally { schedule() }
  }
  schedule()
  return { close: () => { closed = true; if (timer) clear(timer) } }
}

let publicReaper: Awaited<ReturnType<typeof startPublicEphemeralReaper>> | undefined
let reaperTimer: ReturnType<typeof setInterval> | null = null
let reaperRunning = false
export async function startEphemeralReaper(): Promise<void> {
  if (env.RUNTIME_CONFIG_BOOTSTRAP_FILE) {
    publicReaper ??= await startPublicEphemeralReaper({
      readDeployment: async () => (await launcherPublicDeployment())!,
      onError: error => warn('reaper_tick_failed', { error: String(error) }),
    })
    return
  }
  if (!REAPER_ENABLED || reaperTimer) return
  const tick = async () => {
    if (reaperRunning) return
    reaperRunning = true
    try { await reapEphemeralWorkers() } catch (e) { logAt('warn', 'reaper_tick_failed', { error: e instanceof Error ? e.message : String(e) }) } finally { reaperRunning = false }
  }
  reaperTimer = setInterval(tick, REAPER_INTERVAL_MS)
  reaperTimer.unref?.()
  const kick = setTimeout(() => { void tick() }, 5_000)
  kick.unref?.()
  log('ephemeral_reaper_started', { interval_ms: REAPER_INTERVAL_MS, max_lifetime_ms: EPHEMERAL_MAX_LIFETIME_MS, grace_ms: REAPER_PRESENCE_GRACE_MS, bounded_idle_max_ms: BOUNDED_IDLE_MAX_MS, orphan_grace_ms: REAPER_ORPHAN_GRACE_MS, standing_ids: STANDING_AGENT_IDS.size })
}

function chownIdentityFiles(files: { seedPath: string; pubPath: string; envPath: string; nkeyPath: string | null }, user = CONTAINER_USER): void {
  const [uidRaw, gidRaw] = user.split(':')
  const uid = Number(uidRaw)
  const gid = Number(gidRaw ?? uidRaw)
  if (!Number.isInteger(uid) || !Number.isInteger(gid)) return
  for (const p of [files.seedPath, files.pubPath, files.envPath, files.nkeyPath].filter((x): x is string => !!x)) {
    try { chownSync(p, uid, gid) } catch {}
  }
}

function containerUidGid(): { uid: number; gid: number } | null {
  const [uidRaw, gidRaw] = CONTAINER_USER.split(':')
  const uid = Number(uidRaw)
  const gid = Number(gidRaw ?? uidRaw)
  return Number.isInteger(uid) && uid >= 0 && Number.isInteger(gid) && gid >= 0 ? { uid, gid } : null
}

/**
 * Enroll a managed worker before Docker starts it. Enrollment creates an
 * independent anchor which ordinary consumer startup cannot recreate.
 */
export async function prepareWorkerRuntimeConfig(agentId: string, createEnrollment = false): Promise<void> {
  const managed = deploymentContractRequired(env)
  const paths = workerRuntimeConfigPaths(agentId, managed)
  if (!paths) return

  const trustInfo = await lstat(paths.trustLocalFile)
  if (!trustInfo.isFile() || trustInfo.isSymbolicLink()) throw new Error('runtime_config_worker_trust_invalid')
  const stateFile = join(paths.stateLocalDir, 'state.json')
  const stateKeyFile = join(paths.stateLocalDir, 'state.key')
  const anchorFile = join(paths.anchorLocalDir, 'anchor.json')
  const anchorKeyFile = join(paths.anchorLocalDir, 'anchor.key')
  const store = new FileProjectionConsumerStateStore(stateFile, stateKeyFile, {
    anchorPath: anchorFile,
    anchorKeyPath: anchorKeyFile,
    allowBootstrap: false,
  })
  await store.enroll({ create: createEnrollment })
  await chmod(paths.stateLocalDir, 0o700)
  await chmod(paths.anchorLocalDir, 0o700)

  const ownership = containerUidGid()
  if (!ownership) return
  for (const path of [paths.stateLocalDir, paths.anchorLocalDir, stateFile, stateKeyFile, anchorFile, anchorKeyFile]) {
    chownSync(path, ownership.uid, ownership.gid)
  }
}

// #10757 host-pinning (hotfix): the Forgejo clone credential decision is made by
// PARSING the actual URL host with new URL() — userinfo/path CANNOT spoof it.
// (The prior askpass substring-matched the raw git prompt and was bypassable:
// http://<forgejo-host>@evil.example/ put the configured host in the userinfo and
// leaked the token to evil.example. Fusion review REQUEST_CHANGES.)
export function forgejoHostMatch(cloneUrl: string, forgejoUrl?: string): boolean {
  if (!forgejoUrl) return false
  let cloneHost: string
  let forgejoHost: string
  try { cloneHost = new URL(cloneUrl).host } catch { return false }
  try { forgejoHost = new URL(forgejoUrl).host } catch { return false }
  return cloneHost !== '' && cloneHost === forgejoHost
}

/** True when two credential paths name one file: the same absolute path, or the same file after links. */
export function sameCredentialFile(a: string, b: string): boolean {
  if (resolvePath(a) === resolvePath(b)) return true
  try {
    return realpathSync(a) === realpathSync(b)
  } catch {
    return false
  }
}

// Image layout invariant: docker/gateway-codex and docker/gateway-claude copy this repository to
// WORKDIR /app, the WorkingDir both worker specs set, so this hook directory ships in every worker image.
const WORKER_GIT_HOOKS_DIR = '/app/worker-git-hooks'

/**
 * Git configuration for a launched worker as GIT_CONFIG_COUNT env pairs. Every worker
 * gets the pre-push branch guard (worker_push_guard.ts). A worker that holds a push credential also
 * gets the token-file helper for the Forgejo origin; the helper reads $FORGEJO_CLONE_TOKEN_FILE at push
 * time, so no token enters the environment, argv or a config file.
 */
export function workerGitConfigEnvPairs(forgejoUrl: string | undefined, pushTokenPath: string | undefined): string[] {
  const entries: Array<[string, string]> = [['core.hooksPath', WORKER_GIT_HOOKS_DIR]]
  const origin = forgejoUrl?.trim().replace(/\/+$/, '')
  if (origin && pushTokenPath) entries.push([`credential.${origin}.helper`, FORGEJO_TOKEN_FILE_HELPER])
  return [
    `GIT_CONFIG_COUNT=${entries.length}`,
    ...entries.flatMap(([key, value], index) => [`GIT_CONFIG_KEY_${index}=${key}`, `GIT_CONFIG_VALUE_${index}=${value}`]),
  ]
}

/** Forgejo push selectors for a launched worker: the codex worker's env names, never the orchestrator selector. */
export function workerForgejoPushEnvPairs(forgejoUrl: string | undefined, pushTokenPath: string | undefined): string[] {
  return [
    envPair('FORGEJO_URL', forgejoUrl),
    envPair('FORGEJO_CODEX_GW_PUSH_PAT_PATH', pushTokenPath),
    envPair('FORGEJO_PUSH_TOKEN_PATH', pushTokenPath),
    envPair('FORGEJO_TOKEN_PATH', pushTokenPath),
    envPair('FORGEJO_CLONE_TOKEN_FILE', pushTokenPath),
    ...workerGitConfigEnvPairs(forgejoUrl, pushTokenPath),
  ].filter((x): x is string => !!x)
}

/** Plane key that lists the roles whose workers may hold a push credential. A protocol identifier, not a tunable. */
export const WORKER_PUSH_ROLES_KEY = 'worker.push.roles'

/** The role list of a plane value. Every value must be a role identifier, else the list is empty. */
export function checkedPushRoles(value: unknown): string[] {
  return Array.isArray(value) && value.every((role) => typeof role === 'string' && parseProfileIdentifier(role) === role) ? [...value] : []
}

/**
 * The push role allowlist for this launcher host: a direct snapshot read with target
 * `host:<id>`, no legacy fallback and no surface. No plane, an unreadable projection, a missing host
 * id, a missing row or an invalid row is an empty list, so no role receives a push credential.
 */
export async function readWorkerPushRoles(resolver: RuntimeConfigResolver | null, launcherId: string, hostId: string | undefined, nowMs = Date.now()): Promise<string[]> {
  if (!resolver || !hostId?.trim()) return []
  try {
    const projection = await resolver.readConfiguration()
    if (!projection.ok) return []
    const resolved = resolveConfigEntry(projection.snapshot, bindDirectRequester(launcherId), WORKER_PUSH_ROLES_KEY, `host:${hostId.trim()}`, nowMs)
    return resolved.found ? checkedPushRoles(resolved.value) : []
  } catch {
    return []
  }
}

export type WorkerPushCredentialReason = 'allowed' | 'role_missing' | 'push_roles_missing' | 'role_not_allowed'
  | 'push_selector_missing' | 'merge_identity' | 'role_file_missing'
export type WorkerPushCredentialSummary = { role: string | null; credential: 'role' | 'none'; reason: WorkerPushCredentialReason }

/** Select a launched worker's push credential and log the decision. The log never names the path. */
function workerPushCredential(agentId: string, role: string | undefined, allowedRoles: readonly string[]): ReturnType<typeof roleScopedForgejoTokenPath> & { summary: WorkerPushCredentialSummary } {
  const selected = roleScopedForgejoTokenPath(env, role, allowedRoles)
  const summary: WorkerPushCredentialSummary = { role: role ?? null, credential: selected.path && !selected.failClosed ? 'role' : 'none', reason: selected.reason }
  logAt('info', 'worker_push_credential', { agent_id: agentId, ...summary })
  return { ...selected, summary }
}

// Shared, host-pinned Forgejo credential material. Returns null (NO credential)
// unless the clone URL's real host equals the configured Forgejo host and a token
// path is configured. The helper reads the token from the mounted token file
// ($FORGEJO_CLONE_TOKEN_FILE) at run time — the token is never placed in argv or
// git config; only the URL-scoped helper indirection is. git only invokes it for
// URLs matching that origin, so a redirect/submodule to another host never gets
// the token. Fail-closed on missing url/token. Reused by BOTH the per-command
// clone args and the persisted worktree config so the two stay identical.
// Role-separated Forgejo credentials for LAUNCHER-SPAWNED workers. The host materializer writes the
// shared developer selector into launcher.env, and the launcher forwards it to every worker it spawns
// regardless of role. A design-only role must not receive a developer push token: it would let the
// worker push and attribute that push to the developer identity, defeating role attribution.
//
// Resolution order: a role-scoped token file beside the configured one wins. EVERY other role fails
// CLOSED and receives no Forgejo credential — `architect` was once the only one, which meant every
// other role silently inherited the developer identity. A role-less worker ALWAYS fails closed;
// there is no utility exemption and no agent-id input to key one on. The utility list lives only in
// scripts/materialize-dev-host-config.sh, which decides from server-side topology; host utilities are
// never launcher-spawned, so nothing legitimate needs an exemption here.
// Isolating the shared secret MOUNT for every role remains a separate, fleet-wide change: this
// controls which selector a worker is given, not what it could reach by other means.
//
// no launched worker receives the merge-capable orchestrator credential, under any
// selector. `orchestratorPath` is therefore always undefined; it stays in the result so the
// credential-mount call sites keep one shape. The role must be in `allowedRoles`, the signed
// `worker.push.roles` plane row (developer too; there is no implicit exemption). An empty list
// gives no role a credential. A selected file that IS the configured orchestrator file fails
// closed as a second check.
export function roleScopedForgejoTokenPath(
  envValues: Record<string, string | undefined>,
  role: string | undefined,
  allowedRoles: readonly string[],
  sameFile: (a: string, b: string) => boolean = sameCredentialFile,
): { path: string | undefined; failClosed: boolean; orchestratorPath: undefined; reason: WorkerPushCredentialReason } {
  const configured = forgejoPushTokenPath(envValues)
  const orchestrator = envValues.FORGEJO_ORCHESTRATOR_TOKEN_PATH?.trim()
  const mergeIdentity = (path: string | undefined): boolean => !!path && !!orchestrator && sameFile(path, orchestrator)
  const normalized = (role ?? '').trim()
  const refuse = (reason: WorkerPushCredentialReason) => ({ path: undefined, failClosed: true, orchestratorPath: undefined, reason })
  if (normalized && !allowedRoles?.length) return refuse('push_roles_missing')
  if (normalized && !allowedRoles.includes(normalized)) return refuse('role_not_allowed')
  // `developer` keeps the shared credential by definition -- it is that identity, not an
  // inherited one.
  if (normalized === 'developer') {
    if (mergeIdentity(configured)) return refuse('merge_identity')
    return { path: configured, failClosed: false, orchestratorPath: undefined, reason: configured ? 'allowed' : 'push_selector_missing' }
  }
  // EVERY role-less launcher worker fails closed. There is no utility exemption here, and
  // there must not be one: the agent id arrives in the launch REQUEST, so an allowlist keyed
  // on it is caller-controlled. An allowed launcher could omit the role, claim `host-ops-gw`,
  // and receive both the shared developer selector and the merge-capable orchestrator
  // selector -- turning role separation into an opt-out. That was a real hole in the previous
  // revision of this function, found in review 3036.
  //
  // Host utilities are HOST-NATIVE agents materialized by scripts/materialize-dev-host-config.sh,
  // which decides from server-side topology, not from a request field. They are never
  // launcher-spawned, so the launcher never needs to grant them anything.
  if (!normalized) return refuse('role_missing')
  // Once a worker is role-separated, the orchestrator selector must not ride along: it is a
  // merge-capable credential and forwarding it would hand back the authority the role scoping
  // just removed.
  if (configured) {
    const candidate = join(dirname(configured), `forgejo-agent-${normalized}-token`)
    if (existsSync(candidate)) return mergeIdentity(candidate) ? refuse('merge_identity') : { path: candidate, failClosed: false, orchestratorPath: undefined, reason: 'allowed' }
  }
  // No role-scoped credential exists for this role. Fail closed for EVERY such role rather than hand
  // back the shared developer credential: a role acting on the developer's token attributes its actions
  // to the developer identity, which surfaces as an authorization error at the point of use rather than
  // as the configuration error it actually is. `architect` was previously the only role handled here.
  // The orchestrator selector is withheld too -- it is merge-capable, and forwarding it would hand back
  // exactly the authority role separation just removed.
  return refuse('role_file_missing')
}

export function forgejoPushTokenPath(envValues: Record<string, string | undefined>): string | undefined {
  const keys = deploymentContractRequired(envValues)
    ? [
        'FORGEJO_CODEX_GW_PUSH_PAT_PATH',
        'FORGEJO_PUSH_TOKEN_PATH',
      ]
    : [
    'FORGEJO_CODEX_GW_PUSH_PAT_PATH',
    'FORGEJO_PUSH_TOKEN_PATH',
    'FORGEJO_TOKEN_PATH',
    'FORGEJO_ORCHESTRATOR_TOKEN_PATH',
      ]
  for (const key of keys) {
    const value = envValues[key]?.trim()
    if (value) return value
  }
  return undefined
}

export type ForgejoCredentialReadiness = {
  ready: boolean
  managed: boolean
  error?: 'credential_file_missing' | 'credential_file_unreadable' | 'credential_file_invalid' | 'credential_rejected'
}

export async function managedForgejoCredentialReadiness(
  envValues: Record<string, string | undefined> = env,
  deps: {
    readFile?: (path: string) => Promise<string>
    fetch?: typeof fetch
  } = {},
): Promise<ForgejoCredentialReadiness> {
  if (!deploymentContractRequired(envValues)) return { ready: true, managed: false }
  const tokenPath = forgejoPushTokenPath(envValues)
  if (!tokenPath) return { ready: false, managed: true, error: 'credential_file_missing' }
  if (!isAbsolute(tokenPath)) return { ready: false, managed: true, error: 'credential_file_invalid' }
  const dedicatedPaths = [envValues.FORGEJO_CODEX_GW_PUSH_PAT_PATH, envValues.FORGEJO_PUSH_TOKEN_PATH]
    .map((value) => value?.trim()).filter((value): value is string => !!value)
  if (new Set(dedicatedPaths).size > 1) return { ready: false, managed: true, error: 'credential_file_invalid' }

  let token: string
  try {
    token = (await (deps.readFile ?? ((path) => readFile(path, 'utf8')))(tokenPath)).trim()
  } catch (error: any) {
    return {
      ready: false,
      managed: true,
      error: error?.code === 'ENOENT' ? 'credential_file_missing' : 'credential_file_unreadable',
    }
  }
  if (token.length < 8 || token.length > 4096 || /[\r\n\0\s]/.test(token)) {
    return { ready: false, managed: true, error: 'credential_file_invalid' }
  }

  const forgejoUrl = envValues.FORGEJO_URL?.trim()
  if (!forgejoUrl) return { ready: false, managed: true, error: 'credential_file_invalid' }
  const fetchImpl = deps.fetch ?? fetch
  const request = async (url: string): Promise<Response | null> => {
    try {
      return await fetchImpl(url, {
        headers: { Authorization: `token ${token}` },
        signal: AbortSignal.timeout(5000),
      })
    } catch {
      return null
    }
  }
  const userResponse = await request(`${forgejoUrl.replace(/\/+$/, '')}/api/v1/user`)
  if (!userResponse?.ok) return { ready: false, managed: true, error: 'credential_rejected' }
  let user: any
  try { user = await userResponse.json() } catch { return { ready: false, managed: true, error: 'credential_rejected' } }
  const expectedLogin = envValues.ALLOYIUM_FORGEJO_EXPECTED_LOGIN?.trim()
    || envValues.FORGEJO_EXPECTED_LOGIN?.trim()
    || 'agent-developer'
  if (user?.login !== expectedLogin) return { ready: false, managed: true, error: 'credential_rejected' }

  const repos = (envValues.ALLOYIUM_FORGEJO_REQUIRED_PUSH_REPOS
      ?? envValues.FORGEJO_REQUIRED_PUSH_REPOS
      ?? 'sample-owner/legacy-app,sample-owner/alloyium,example-team/example-analysis')
    .split(',').map((value) => value.trim()).filter(Boolean)
  for (const repo of repos) {
    const match = /^([^/]+)\/([^/]+)$/.exec(repo)
    if (!match) return { ready: false, managed: true, error: 'credential_file_invalid' }
    const response = await request(`${forgejoUrl.replace(/\/+$/, '')}/api/v1/repos/${encodeURIComponent(match[1])}/${encodeURIComponent(match[2])}`)
    if (!response?.ok) return { ready: false, managed: true, error: 'credential_rejected' }
    let metadata: any
    try { metadata = await response.json() } catch { return { ready: false, managed: true, error: 'credential_rejected' } }
    if (metadata?.permissions?.push !== true) return { ready: false, managed: true, error: 'credential_rejected' }
  }
  token = ''
  return { ready: true, managed: true }
}

// The git credential helper body. It reads the token file named by $FORGEJO_CLONE_TOKEN_FILE at run
// time, so only this indirection, never the token, enters git config, argv or the environment.
const FORGEJO_TOKEN_FILE_HELPER = `!f() { printf 'username=x-access-token\\npassword=%s\\n' "$(sed -n 1p "$FORGEJO_CLONE_TOKEN_FILE" 2>/dev/null)"; }; f`

function forgejoCredentialParts(cloneUrl: string, envValues: Record<string, string | undefined>): { scope: string; helper: string } | null {
  const forgejoUrl = envValues.FORGEJO_URL
  const tokenPath = forgejoPushTokenPath(envValues)
  if (!forgejoUrl || !tokenPath) return null
  if (!forgejoHostMatch(cloneUrl, forgejoUrl)) return null
  const scope = forgejoUrl.replace(/\/+$/, '')
  return { scope, helper: FORGEJO_TOKEN_FILE_HELPER }
}

// URL-scoped git credential args for a host-matched Forgejo clone. Returns []
// (NO credential) unless the clone URL's real host equals the configured Forgejo
// host. When it matches, a credential.<forgejo-origin>.helper reads the token
// from the mounted token file at run time (kept out of argv), and git only
// invokes it for URLs matching that origin — so a redirect/submodule to another
// host never receives the token. Fail-closed on missing url/token.
export function forgejoCloneAuthArgs(cloneUrl: string, envValues: Record<string, string | undefined> = env): string[] {
  const parts = forgejoCredentialParts(cloneUrl, envValues)
  if (!parts) return []
  return ['-c', 'credential.useHttpPath=false', '-c', `credential.${parts.scope}.helper=${parts.helper}`]
}

// the clone credential above is a PER-COMMAND (-c) option, so it is not
// written into the cloned worktree's config — the isolated worker that later runs
// `git push` has no credential and fails ("missing Forgejo HTTP credentials").
// This persists the SAME host-pinned, URL-scoped helper into the worktree's local
// git config so the worker's pushes to the configured Forgejo origin authenticate.
// Returns a list of `git config` argument vectors (empty => no-op), each run via
// runGit against the worktree. Same fail-closed / host-pin guarantees as the clone
// args: only the configured Forgejo host gets a credential, the token stays in the
// mounted file, and only the helper indirection (never the token) is persisted.
export function forgejoPersistCredentialArgs(cloneUrl: string, envValues: Record<string, string | undefined> = env): string[][] {
  const parts = forgejoCredentialParts(cloneUrl, envValues)
  if (!parts) return []
  return [
    ['config', 'credential.useHttpPath', 'false'],
    ['config', `credential.${parts.scope}.helper`, parts.helper],
  ]
}

// #10777 (LOCAL paths — source_kind:"local", the path PRODUCTION actually uses): the
// remote-clone branch of ensureIsolatedGitWorktree persists the push credential, but the
// two LOCAL branches (`git worktree add` and the `--no-hardlinks` clone fallback) did not,
// so an isolated local worker could clone/edit/commit but NOT `git push`. These persist the
// SAME host-pinned, URL-scoped Forgejo helper into the worktree's OWN config via
// `git config --worktree` (NEVER the shared parent-repo config, which sibling worktrees and
// the host share). The helper is scoped to the configured Forgejo host, so git only invokes
// it for pushes to that origin; a redirect/submodule to any other host receives nothing.
export function forgejoWorktreePersistCredentialArgs(scopeUrl: string, envValues: Record<string, string | undefined> = env): string[][] {
  const parts = forgejoCredentialParts(scopeUrl, envValues)
  if (!parts) return []
  return [
    ['config', '--worktree', 'credential.useHttpPath', 'false'],
    ['config', '--worktree', `credential.${parts.scope}.helper`, parts.helper],
  ]
}

// Decide whether a LOCAL isolated WRITE worktree gets the Forgejo push credential:
//   - { kind:'persist', scopeUrl }: write the host-pinned helper keyed to scopeUrl.
//   - { kind:'skip' }: no credential needed (non-Forgejo origin, or no Forgejo configured).
//   - { kind:'fail' }: FAIL-CLOSED — the worker WILL push to the Forgejo host but there is
//     no token/FORGEJO_URL to build the helper. Do not spawn a worker that cannot push.
// When the worktree already carries an origin we host-pin against THAT origin. When it has
// none (prod `git worktree add` from a source repo that has no remote), we still provision
// the host-scoped helper from FORGEJO_URL so a later push to the Forgejo host authenticates.
export function localWorktreeCredentialDecision(
  originUrl: string,
  envValues: Record<string, string | undefined> = env,
): { kind: 'persist'; scopeUrl: string } | { kind: 'skip' } | { kind: 'fail' } {
  const forgejoUrl = envValues.FORGEJO_URL?.trim()
  const tokenPath = forgejoPushTokenPath(envValues)
  const origin = originUrl.trim()
  if (origin) {
    if (forgejoCredentialParts(origin, envValues)) return { kind: 'persist', scopeUrl: origin }
    let originProto = ''
    try { originProto = new URL(origin).protocol } catch { originProto = '' }
    const isHttp = originProto === 'http:' || originProto === 'https:'
    if (!isHttp) return { kind: 'skip' } // local path / ssh remote — no HTTP credential to persist
    if (forgejoUrl && forgejoHostMatch(origin, forgejoUrl)) return { kind: 'fail' } // Forgejo host, token missing
    if (!forgejoUrl) return { kind: 'fail' } // http push target we cannot host-pin/authenticate
    return { kind: 'skip' } // a different, non-Forgejo http host — withhold the credential
  }
  // No origin remote (prod local worktree): provision the host-scoped Forgejo helper so a
  // later push to the configured Forgejo host authenticates.
  if (forgejoUrl && tokenPath) return { kind: 'persist', scopeUrl: forgejoUrl }
  if (forgejoUrl && !tokenPath) return { kind: 'fail' } // Forgejo configured but no token — cannot provision push
  return { kind: 'skip' } // no Forgejo configured at all — nothing to provision (local-only repo)
}

async function persistLocalWorktreeForgejoCredential(worktreePath: string): Promise<{ ok: true } | { ok: false; error: string; detail?: unknown }> {
  const originRes = await runGit(['config', '--get', 'remote.origin.url'], worktreePath)
  const originUrl = originRes.ok ? originRes.stdout.trim() : ''
  const decision = localWorktreeCredentialDecision(originUrl, env)
  if (decision.kind === 'fail') {
    return { ok: false, error: 'worktree_push_credential_unavailable', detail: { origin: originUrl ? sanitizedGitDetail(originUrl) : '(none)', hint: 'set FORGEJO_URL + FORGEJO_ORCHESTRATOR_TOKEN_PATH/FORGEJO_TOKEN_PATH' } }
  }
  if (decision.kind === 'skip') {
    if (!originUrl) warn('worktree_no_origin_remote', { path: worktreePath })
    return { ok: true }
  }
  // Enable per-worktree config so the persisted helper lands in the worktree's OWN config
  // (.git/worktrees/<id>/config.worktree), never the shared parent-repo config.
  const ext = await runGit(['config', 'extensions.worktreeConfig', 'true'], worktreePath)
  if (!ext.ok) return { ok: false, error: 'git_worktree_config_enable_failed', detail: sanitizedGitDetail(ext.stderr) }
  for (const args of forgejoWorktreePersistCredentialArgs(decision.scopeUrl, env)) {
    const persisted = await runGit(args, worktreePath)
    if (!persisted.ok) return { ok: false, error: 'git_credential_persist_failed', detail: sanitizedGitDetail(persisted.stderr) }
  }
  return { ok: true }
}

export function buildGitSpawnEnv(envValues: Record<string, string | undefined> = env): Record<string, string> {
  const out: Record<string, string> = {}
  for (const [key, value] of Object.entries(envValues)) {
    if (value != null) out[key] = value
  }
  out.GIT_TERMINAL_PROMPT = '0'
  // token-file path consumed by the URL-scoped credential helper (forgejoCloneAuthArgs)
  const tokenPath = forgejoPushTokenPath(envValues)
  if (tokenPath) out.FORGEJO_CLONE_TOKEN_FILE = tokenPath
  return out
}

async function runGit(args: string[], cwd: string): Promise<{ ok: boolean; stdout: string; stderr: string; exitCode: number }> {
  const proc = Bun.spawn(['git', '-c', 'safe.directory=*', '-C', cwd, ...args], { stdout: 'pipe', stderr: 'pipe', env: buildGitSpawnEnv(env) })
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ])
  return { ok: exitCode === 0, stdout, stderr, exitCode }
}

const gitSafeDirectories = new Set<string>()

async function ensureGitSafeDirectory(path: string): Promise<{ ok: true } | { ok: false; error: string; detail?: string }> {
  if (gitSafeDirectories.has(path)) return { ok: true }
  const proc = Bun.spawn(['git', 'config', '--global', '--add', 'safe.directory', path], { stdout: 'pipe', stderr: 'pipe', cwd: tmpdir(), env: process.env })
  const [stderr, exitCode] = await Promise.all([new Response(proc.stderr).text(), proc.exited])
  if (exitCode !== 0) return { ok: false, error: 'git_safe_directory_failed', detail: sanitizedGitDetail(stderr) }
  gitSafeDirectories.add(path)
  return { ok: true }
}

async function ensureLocalCloneSourceSafe(sourceRepo: string): Promise<{ ok: true } | { ok: false; error: string; detail?: string }> {
  for (const path of [sourceRepo, join(sourceRepo, '.git')]) {
    const safe = await ensureGitSafeDirectory(path)
    if (!safe.ok) return safe
  }
  return { ok: true }
}

function sanitizedGitDetail(value: string): string {
  return value
    .replace(/(https?:\/\/)[^/@\s]+@/g, '$1<redacted>@')
    .replace(/(https?:\/\/)[^/@\s]+:[^/@\s]+@/g, '$1<redacted>@')
    .replace(/(Authorization:\s*token)\s+\S+/gi, '$1 <redacted>')
    .trim()
    .slice(0, 2000)
}

type WorktreeMetadata = {
  status?: string
  source_kind?: string
  checkout_mode?: string
  source_repo?: string
  source_repo_runtime?: string
  source_repo_container?: string
  clone_url?: string
  base_ref?: string
  target_branch?: string
  job_id?: string
  cleanup_policy?: string
  worktree_path?: string
}

function checkoutModeForPlan(plan: LaunchWorktreePlan): 'clone' | 'worktree' {
  return plan.cloneUrl || !plan.sourceRepoContainerPath ? 'clone' : 'worktree'
}

function worktreeMetadataForPlan(plan: LaunchWorktreePlan): WorktreeMetadata {
  return {
    status: 'prepared',
    source_kind: plan.sourceKind ?? (plan.cloneUrl ? 'remote' : 'local'),
    checkout_mode: checkoutModeForPlan(plan),
    source_repo: plan.sourceRepoHostPath,
    source_repo_runtime: plan.sourceRepoLauncherPath,
    source_repo_container: plan.sourceRepoContainerPath,
    clone_url: plan.cloneUrl ? redactRemoteGitRepoSpec(plan.cloneUrl) : undefined,
    base_ref: plan.baseRef,
    target_branch: plan.targetBranch,
    job_id: plan.jobId,
    cleanup_policy: plan.cleanupPolicy,
    worktree_path: plan.containerCwd,
  }
}

function worktreeMetadataMatches(plan: LaunchWorktreePlan, metadata: WorktreeMetadata | null): boolean {
  if (!metadata) return false
  const expected = worktreeMetadataForPlan(plan)
  const checkoutModeMatches = metadata.checkout_mode === expected.checkout_mode
    || (!metadata.checkout_mode && expected.checkout_mode === 'worktree')
  return metadata.status === expected.status
    && metadata.source_kind === expected.source_kind
    && checkoutModeMatches
    && metadata.base_ref === expected.base_ref
    && metadata.target_branch === expected.target_branch
    && metadata.job_id === expected.job_id
    && metadata.cleanup_policy === expected.cleanup_policy
    && (expected.clone_url ? metadata.clone_url === expected.clone_url : metadata.source_repo_runtime === expected.source_repo_runtime)
}

async function readWorktreeMetadata(plan: LaunchWorktreePlan): Promise<WorktreeMetadata | null> {
  if (!plan.launcherWorktreePath) return null
  try {
    const raw = await readFile(join(plan.launcherWorktreePath, WORKTREE_METADATA_FILE), 'utf8')
    return JSON.parse(raw) as WorktreeMetadata
  } catch {
    return null
  }
}

async function verifiedPlannedPathRealpath(path: string): Promise<{ ok: true; realpath: string } | { ok: false; error: string; detail?: unknown }> {
  try {
    const stat = await lstat(path)
    if (stat.isSymbolicLink()) return { ok: false, error: 'existing_worktree_symlink', detail: path }
    if (!stat.isDirectory()) return { ok: false, error: 'existing_worktree_not_directory', detail: path }
    const [rootRealpath, actualRealpath] = await Promise.all([realpath(dirname(path)), realpath(path)])
    const expectedRealpath = resolvePath(rootRealpath, basename(path))
    if (actualRealpath !== expectedRealpath) {
      return { ok: false, error: 'existing_worktree_outside_planned_root', detail: { expected: expectedRealpath, actual: actualRealpath } }
    }
    return { ok: true, realpath: actualRealpath }
  } catch (e) {
    return { ok: false, error: 'existing_worktree_path_invalid', detail: e instanceof Error ? e.message : String(e) }
  }
}

async function lstatMaybe(path: string) {
  try {
    return await lstat(path)
  } catch (e) {
    if ((e as { code?: string })?.code === 'ENOENT') return null
    throw e
  }
}

async function inspectWorktreeDestination(plan: LaunchWorktreePlan): Promise<{ ok: true; exists: boolean } | { ok: false; error: string; detail?: unknown }> {
  if (!plan.launcherWorktreePath) return { ok: false, error: 'bad_worktree_plan' }
  const stat = await lstatMaybe(plan.launcherWorktreePath)
  if (!stat) return { ok: true, exists: false }

  const boundary = await verifiedPlannedPathRealpath(plan.launcherWorktreePath)
  if (!boundary.ok) return boundary

  const top = await runGit(['rev-parse', '--show-toplevel'], plan.launcherWorktreePath)
  if (!top.ok) return { ok: false, error: 'existing_worktree_path_conflict', detail: { path: plan.launcherWorktreePath } }
  return { ok: true, exists: true }
}

async function createEmptyWorktreeDestination(path: string): Promise<{ ok: true } | { ok: false; error: string; detail?: unknown }> {
  await mkdir(dirname(path), { recursive: true })
  try {
    await mkdir(path)
  } catch (e) {
    if ((e as { code?: string })?.code === 'EEXIST') return { ok: false, error: 'existing_worktree_path_conflict', detail: { path } }
    return { ok: false, error: 'worktree_mkdir_failed', detail: e instanceof Error ? e.message : String(e) }
  }

  const boundary = await verifiedPlannedPathRealpath(path)
  if (!boundary.ok) return boundary
  return { ok: true }
}

async function gitCommonDir(cwd: string): Promise<string | null> {
  const res = await runGit(['rev-parse', '--path-format=absolute', '--git-common-dir'], cwd)
  return res.ok ? res.stdout.trim() : null
}

async function resolveGitCommit(cwd: string, ref: string, allowOriginFallback = false): Promise<{ ok: true; commit: string } | { ok: false }> {
  const direct = await runGit(['rev-parse', '--verify', '--quiet', `${ref}^{commit}`], cwd)
  if (direct.ok && direct.stdout.trim()) return { ok: true, commit: direct.stdout.trim() }

  if (allowOriginFallback && !ref.startsWith('origin/') && !ref.startsWith('refs/')) {
    const originRef = `origin/${ref}`
    if (isSafeGitRef(originRef)) {
      const remote = await runGit(['rev-parse', '--verify', '--quiet', `${originRef}^{commit}`], cwd)
      if (remote.ok && remote.stdout.trim()) return { ok: true, commit: remote.stdout.trim() }
    }
  }

  return { ok: false }
}

async function validateExistingIsolatedGitWorktree(plan: LaunchWorktreePlan, sourceRepo?: string, chownDeps?: Partial<WorktreeChownDeps>): Promise<{ ok: true; plan: LaunchWorktreePlan } | { ok: false; error: string; detail?: unknown }> {
  if (!plan.launcherWorktreePath || !plan.targetBranch) return { ok: false, error: 'bad_worktree_plan' }
  const boundary = await verifiedPlannedPathRealpath(plan.launcherWorktreePath)
  if (!boundary.ok) return boundary

  const top = await runGit(['rev-parse', '--show-toplevel'], plan.launcherWorktreePath)
  if (!top.ok) return { ok: false, error: 'existing_worktree_not_git', detail: sanitizedGitDetail(top.stderr) || plan.launcherWorktreePath }
  const topRealpath = await realpath(top.stdout.trim())
  if (topRealpath !== boundary.realpath) {
    return { ok: false, error: 'existing_worktree_toplevel_mismatch', detail: { expected: boundary.realpath, actual: topRealpath } }
  }

  const branch = await runGit(['branch', '--show-current'], plan.launcherWorktreePath)
  if (!branch.ok || branch.stdout.trim() !== plan.targetBranch) {
    return { ok: false, error: 'existing_worktree_branch_mismatch', detail: { path: plan.launcherWorktreePath, target_branch: plan.targetBranch, current_branch: branch.stdout.trim() } }
  }

  const metadata = await readWorktreeMetadata(plan)
  if (!worktreeMetadataMatches(plan, metadata)) {
    return { ok: false, error: 'existing_worktree_metadata_mismatch', detail: { path: plan.launcherWorktreePath } }
  }

  if (plan.cloneUrl) {
    const origin = await runGit(['config', '--get', 'remote.origin.url'], plan.launcherWorktreePath)
    if (!origin.ok || redactRemoteGitRepoSpec(origin.stdout.trim()) !== redactRemoteGitRepoSpec(plan.cloneUrl)) {
      return { ok: false, error: 'existing_worktree_remote_mismatch', detail: { path: plan.launcherWorktreePath } }
    }
  } else if (sourceRepo && plan.sourceRepoContainerPath) {
    const [existingCommon, sourceCommon] = await Promise.all([gitCommonDir(plan.launcherWorktreePath), gitCommonDir(sourceRepo)])
    if (!existingCommon || !sourceCommon || existingCommon !== sourceCommon) {
      return { ok: false, error: 'existing_worktree_source_mismatch', detail: { path: plan.launcherWorktreePath } }
    }
  } else if (sourceRepo) {
    const origin = await runGit(['config', '--get', 'remote.origin.url'], plan.launcherWorktreePath)
    if (!origin.ok) return { ok: false, error: 'existing_worktree_source_mismatch', detail: { path: plan.launcherWorktreePath } }
    try {
      const [originRealpath, sourceRealpath] = await Promise.all([realpath(origin.stdout.trim()), realpath(sourceRepo)])
      if (originRealpath !== sourceRealpath) {
        return { ok: false, error: 'existing_worktree_source_mismatch', detail: { path: plan.launcherWorktreePath } }
      }
    } catch {
      return { ok: false, error: 'existing_worktree_source_mismatch', detail: { path: plan.launcherWorktreePath } }
    }
  }

  // #10785 (reuse path): a worktree created by the PRE-FIX launcher (before the creation-path chown
  // landed) still has a ROOT-owned external gitdir. On reuse it passes the validation above and would
  // be handed to the CC_UID worker, which then hits EACCES on `git add` (can't write index/index.lock).
  // Chown here too — same idempotent, root-guarded, fail-loud call the creation call sites make (a
  // no-op on an already-CC_UID-owned worktree; non-root/dev runs skip via the getuid()!==0 guard).
  const chowned = await chownWorktreeIfRoot(plan.launcherWorktreePath, chownDeps)
  if (!chowned.ok) return chowned
  // #10787 (reuse path): a source repo whose shared `.git` was provisioned/left root-owned before this
  // fix still blocks the worker from writing objects/refs on `git add`/commit. Chown it on reuse too,
  // for the linked-worktree case only (a cloneUrl worktree has its OWN embedded object store, covered
  // by chownWorktreeIfRoot above). Same idempotent, root-guarded, fail-loud call the creation path makes.
  if (sourceRepo && plan.sourceRepoContainerPath) {
    const sourceChowned = await chownSourceRepoIfRoot(sourceRepo, chownDeps)
    if (!sourceChowned.ok) return sourceChowned
  }
  const finalized = await finalizedRuntimePlan(plan)
  await writeWorktreeMetadata(finalized)
  return { ok: true, plan: finalized }
}

function mapLaunchRuntimePathToContainerPath(value: string): string | undefined {
  const p = stripTrailingSlashes(value)
  const shared = stripTrailingSlashes(SHARED_WORKSPACE_CONTAINER_PATH)
  if (shared && (p === shared || p.startsWith(`${shared}/`))) return p
  const root = WORKSPACE_ROOT.trim() ? stripTrailingSlashes(WORKSPACE_ROOT) : ''
  if (root && (p === root || p.startsWith(`${root}/`))) return p
  return undefined
}

// injectable seam so tests can force the root branch and capture the exact chown
// targets/uid/gid without needing to run the suite as root. Production uses the real defaults.
export type WorktreeChownDeps = {
  workerUser?: string
  getuid: () => number | undefined
  chown: (target: string, uid: number, gid: number) => Promise<{ ok: boolean; stderr: string }>
  resolveGitDir: (worktreeCheckoutPath: string) => Promise<string | null>
}

const defaultWorktreeChownDeps: WorktreeChownDeps = {
  getuid: () => (typeof (process as any).getuid === 'function' ? (process as any).getuid() : undefined),
  chown: async (target, uid, gid) => {
    const proc = Bun.spawn(['chown', '-R', `${uid}:${gid}`, target], { stdout: 'pipe', stderr: 'pipe' })
    const [stderr, exitCode] = await Promise.all([new Response(proc.stderr).text(), proc.exited])
    return { ok: exitCode === 0, stderr }
  },
  resolveGitDir: async (worktreeCheckoutPath) => {
    const res = await runGit(['rev-parse', '--absolute-git-dir'], worktreeCheckoutPath)
    return res.ok ? res.stdout.trim() : null
  },
}

// The isolated worktree is created by the launcher, which runs as ROOT — so the worker (CC_UID)
// can't write anything root left behind. We chown the worker-writable surfaces back to CC_UID:CC_GID:
//   1. the worktree CHECKOUT dir (working-tree files + the `.git` pointer), and
//   2. #10785: for a LINKED worktree (`git worktree add`), the PRIVATE gitdir that lives OUTSIDE the
//      checkout at <source>/.git/worktrees/<name>/. That dir holds the `index` (+ `index.lock`),
//      `HEAD`, `ORIG_HEAD`, and `logs/` the worker must write on `git add`/commit. Because
//      `git worktree add` ran as root, the gitdir + index are root:root and the worker gets EACCES
//      on `git add` (it can't create `index.lock` / rewrite `index`). For the clone paths the gitdir
//      is EMBEDDED inside the checkout and already covered by (1), so (2) is a no-op there.
// NOTE (shared common-dir objects, #10787): commits write new loose objects — and ref/log updates —
// to the SHARED <source>/.git (the common dir: objects, refs, logs, packed-refs), NOT the
// per-worktree gitdir. A root-owned source `.git` therefore makes the CC_UID worker fail a plain
// `git add`/commit with "insufficient permission for adding an object to repository database". That
// shared store is handed to the worker by chownSourceRepoIfRoot (below), called from the source-repo
// setup on BOTH the create and reuse paths — NOT here. chownWorktreeIfRoot stays scoped to the
// per-worktree surfaces (checkout + external private gitdir); the shared `.git` is chowned once, at
// the source repo, since ALL workers run as the same CC_UID (one owner is correct and the root
// launcher can still operate the repo).
// Idempotent (chown -R is safe to repeat) and fail-loud: a chown error aborts the launch rather than
// spawning a worker that silently can't write its index.
export async function chownWorktreeIfRoot(
  path: string,
  deps?: Partial<WorktreeChownDeps>,
): Promise<{ ok: true } | { ok: false; error: string; detail?: string }> {
  const { getuid, chown, resolveGitDir } = { ...defaultWorktreeChownDeps, ...deps }
  // Guard: only the root launcher container needs to hand ownership to CC_UID. Non-container/dev
  // runs (non-root) skip the chown entirely so they don't break.
  if (getuid() !== 0) return { ok: true }
  const [uidRaw, gidRaw] = (deps?.workerUser ?? CONTAINER_USER).split(':')
  const uid = Number(uidRaw)
  const gid = Number(gidRaw ?? uidRaw)
  if (!Number.isInteger(uid) || !Number.isInteger(gid)) return { ok: true }

  const targets = [path]
  const gitDir = await resolveGitDir(path)
  const normPath = stripTrailingSlashes(path)
  // Only add the gitdir when it lives OUTSIDE the checkout (a linked worktree). An embedded `.git`
  // (clone paths) is a descendant of `path` and already chowned by the checkout target above.
  if (gitDir && gitDir !== normPath && !gitDir.startsWith(normPath + '/')) targets.push(gitDir)

  for (const target of targets) {
    const res = await chown(target, uid, gid)
    if (!res.ok) return { ok: false, error: 'worktree_chown_failed', detail: res.stderr.trim().slice(0, 1000) }
  }
  return { ok: true }
}

// a LINKED worktree (`git worktree add`) writes new loose objects and ref/log updates to the
// SHARED source `.git` common dir (<source>/.git/objects, refs, logs, packed-refs), NOT the
// per-worktree gitdir. The launcher runs as ROOT, so `git worktree add` (and the source seed clone
// itself) leaves that shared `.git` root-owned and the CC_UID worker gets
// "insufficient permission for adding an object to repository database" on a plain `git add`/commit.
// Hand the shared `.git` to CC_UID:CC_GID so the worker can write objects/refs. ALL workers run as
// the same CC_UID, so a single owner is correct; the root launcher can still operate the repo. We
// chown the whole `.git` (recursively) — that covers objects/refs/logs/packed-refs AND any
// per-worktree gitdirs beneath it. Reuses the same injected-deps seam as chownWorktreeIfRoot:
// root-guarded (dev/non-root skips), idempotent (chown -R repeats safely), and fail-loud (a chown
// error aborts the launch rather than spawning a worker that can't commit). The source repo is the
// MAIN worktree, so its `--absolute-git-dir` IS the shared common `.git`.
export async function chownSourceRepoIfRoot(
  sourceRepoPath: string,
  deps?: Partial<WorktreeChownDeps>,
): Promise<{ ok: true } | { ok: false; error: string; detail?: string }> {
  const { getuid, chown, resolveGitDir } = { ...defaultWorktreeChownDeps, ...deps }
  // Guard: only the root launcher container needs to hand ownership to CC_UID. Non-container/dev
  // runs (non-root) skip the chown entirely so they don't break.
  if (getuid() !== 0) return { ok: true }
  const [uidRaw, gidRaw] = CONTAINER_USER.split(':')
  const uid = Number(uidRaw)
  const gid = Number(gidRaw ?? uidRaw)
  if (!Number.isInteger(uid) || !Number.isInteger(gid)) return { ok: true }

  const gitDir = await resolveGitDir(sourceRepoPath)
  if (!gitDir) return { ok: false, error: 'source_repo_git_dir_unresolved', detail: sourceRepoPath }
  const res = await chown(gitDir, uid, gid)
  if (!res.ok) return { ok: false, error: 'source_repo_chown_failed', detail: res.stderr.trim().slice(0, 1000) }
  return { ok: true }
}

async function writeWorktreeMetadata(plan: LaunchWorktreePlan): Promise<void> {
  if (!plan.launcherWorktreePath) return
  await writeFile(join(plan.launcherWorktreePath, WORKTREE_METADATA_FILE), JSON.stringify({
    ...worktreeMetadataForPlan(plan),
    updated_at: new Date().toISOString(),
  }, null, 2))
}

async function finalizedRuntimePlan(plan: LaunchWorktreePlan): Promise<LaunchWorktreePlan> {
  if (!plan.launcherWorktreePath || !plan.containerCwd) return plan
  const launcherRealpath = await realpath(plan.launcherWorktreePath)
  return {
    ...plan,
    launcherWorktreePath: launcherRealpath,
    containerCwd: mapLaunchRuntimePathToContainerPath(launcherRealpath) ?? plan.containerCwd,
    cwdRoots: mapLaunchRuntimePathToContainerPath(launcherRealpath) ?? plan.containerCwd,
  }
}

// Durability fix (stale-seed): the LOCAL source repos under CODEX_WORKSPACE_ROOT that back
// isolated `<owner>/<repo>@origin/<ref>` launches are one-commit BOOTSTRAP SEEDS — they carry a
// stale `refs/remotes/origin/*` and NO remote config, so a plain `git worktree add … origin/main`
// resolved the frozen seed commit and every worker built stale source. Before cutting a NEW
// worktree we (a) ensure the source repo has a Forgejo `origin` (derived from FORGEJO_URL +
// <owner>/<name> when the seed has none) and (b) fetch it, so `origin/<ref>` resolves to the
// CURRENT remote HEAD. Host-pinned Forgejo credentials are applied via forgejoCloneAuthArgs (same
// fail-closed / host-pin guarantees as the remote-clone path); non-Forgejo file/ssh remotes fetch
// without a credential. Scoped to `origin/*` base refs and exact 40/64-hex commit ids. A local
// branch resolves from the source repo's own refs and is deliberately left untouched (keeps
// offline/local repos working). When an exact release commit is absent, fetch the advertised
// branch histories and then require that exact object. This remains reliable after the requested
// commit stops being a branch tip, without ever resolving or checking out a moving branch.
export async function ensureSourceRepoRefFresh(
  sourceRepo: string,
  baseRef: string,
  envValues: Record<string, string | undefined> = env,
): Promise<{ ok: true } | { ok: false; error: string; detail?: unknown }> {
  const originRef = baseRef.startsWith('origin/')
  const exactCommit = /^[a-f0-9]{40}(?:[a-f0-9]{24})?$/.test(baseRef)
  if (!originRef && !exactCommit) return { ok: true }
  if (exactCommit) {
    const present = await resolveGitCommit(sourceRepo, baseRef)
    if (present.ok) return { ok: true }
  }
  const originRes = await runGit(['config', '--get', 'remote.origin.url'], sourceRepo)
  let fetchUrl = originRes.ok ? originRes.stdout.trim() : ''
  if (!fetchUrl) {
    const forgejoUrl = envValues.FORGEJO_URL?.trim()
    if (!forgejoUrl) return { ok: true } // no origin + no Forgejo configured → nothing to refresh
    const owner = basename(dirname(sourceRepo))
    const name = basename(sourceRepo).replace(/\.git$/i, '')
    if (!owner || !name) return { ok: true }
    fetchUrl = `${forgejoUrl.replace(/\/+$/, '')}/${owner}/${name}.git`
    const added = await runGit(['remote', 'add', 'origin', fetchUrl], sourceRepo)
    if (!added.ok && !/already exists/i.test(added.stderr)) {
      return { ok: false, error: 'git_source_remote_add_failed', detail: sanitizedGitDetail(added.stderr) }
    }
  }
  const authArgs = forgejoCloneAuthArgs(fetchUrl, envValues)
  const fetchArgs = [...authArgs, 'fetch', '--prune', '--no-tags', 'origin', '+refs/heads/*:refs/remotes/origin/*']
  const fetched = await runGit(fetchArgs, sourceRepo)
  if (!fetched.ok) return { ok: false, error: 'git_source_fetch_failed', detail: sanitizedGitDetail(fetched.stderr) }
  if (exactCommit && !(await resolveGitCommit(sourceRepo, baseRef)).ok) {
    return { ok: false, error: 'git_source_exact_commit_missing', detail: baseRef }
  }
  return { ok: true }
}

export async function ensureIsolatedGitWorktree(plan: LaunchWorktreePlan, chownDeps?: Partial<WorktreeChownDeps>): Promise<{ ok: true; plan: LaunchWorktreePlan } | { ok: false; error: string; detail?: unknown }> {
  if (plan.workerUser) chownDeps = { ...chownDeps, workerUser: plan.workerUser }
  if (!plan.isolated) return { ok: true, plan }
  if (!plan.launcherWorktreePath || !plan.baseRef || !plan.targetBranch) {
    return { ok: false, error: 'bad_worktree_plan' }
  }

  const destination = await inspectWorktreeDestination(plan)
  if (!destination.ok) return destination

  if (plan.cloneUrl) {
    if (destination.exists) {
      return validateExistingIsolatedGitWorktree(plan, undefined, chownDeps)
    }

    const created = await createEmptyWorktreeDestination(plan.launcherWorktreePath)
    if (!created.ok) return created
    const cloneAuthArgs = forgejoCloneAuthArgs(plan.cloneUrl)
    const cloned = await runGit([...cloneAuthArgs, 'clone', plan.cloneUrl, plan.launcherWorktreePath], dirname(plan.launcherWorktreePath))
    if (!cloned.ok) return { ok: false, error: 'git_clone_failed', detail: sanitizedGitDetail(cloned.stderr) }
    const base = await resolveGitCommit(plan.launcherWorktreePath, plan.baseRef, true)
    if (!base.ok) return { ok: false, error: 'base_ref_not_found', detail: plan.baseRef }
    const checkedOut = await runGit(['checkout', '-B', plan.targetBranch, base.commit], plan.launcherWorktreePath)
    if (!checkedOut.ok) return { ok: false, error: 'git_checkout_failed', detail: sanitizedGitDetail(checkedOut.stderr) }
    // persist the host-pinned credential helper into the fresh clone's
    // config so the isolated worker can `git push` (the clone credential was a
    // per-command -c option and does not survive into the worktree). No-op for a
    // non-Forgejo-host clone or when no token/FORGEJO_URL is configured.
    for (const persistArgs of forgejoPersistCredentialArgs(plan.cloneUrl)) {
      const persisted = await runGit(persistArgs, plan.launcherWorktreePath)
      if (!persisted.ok) return { ok: false, error: 'git_credential_persist_failed', detail: sanitizedGitDetail(persisted.stderr) }
    }
    const chowned = await chownWorktreeIfRoot(plan.launcherWorktreePath, chownDeps)
    if (!chowned.ok) return chowned
    const finalized = await finalizedRuntimePlan(plan)
    await writeWorktreeMetadata(finalized)
    return { ok: true, plan: finalized }
  }

  if (!plan.sourceRepoLauncherPath) return { ok: false, error: 'bad_worktree_plan' }
  const sourceTop = await runGit(['rev-parse', '--show-toplevel'], plan.sourceRepoLauncherPath)
  if (!sourceTop.ok) return { ok: false, error: 'worktree_source_not_git', detail: sanitizedGitDetail(sourceTop.stderr) || plan.sourceRepoLauncherPath }
  const sourceRepo = sourceTop.stdout.trim()

  // Existing worktrees keep the commit they were cut at — reuse must NOT depend on Forgejo
  // reachability, so validate/return before the remote refresh below.
  if (destination.exists) {
    return validateExistingIsolatedGitWorktree(plan, sourceRepo, chownDeps)
  }

  // Refresh the source repo's Forgejo remote-tracking refs so an origin/* base cuts the CURRENT
  // remote HEAD, not a stale bootstrap seed. Fail-closed: never cut a worktree that would silently
  // build stale source (see ensureSourceRepoRefFresh).
  const freshened = await ensureSourceRepoRefFresh(sourceRepo, plan.baseRef)
  if (!freshened.ok) return freshened

  const base = await resolveGitCommit(sourceRepo, plan.baseRef)
  if (!base.ok) return { ok: false, error: 'base_ref_not_found', detail: plan.baseRef }

  const created = await createEmptyWorktreeDestination(plan.launcherWorktreePath)
  if (!created.ok) return created
  if (plan.sourceRepoContainerPath) {
    const branchExists = await runGit(['show-ref', '--verify', '--quiet', `refs/heads/${plan.targetBranch}`], sourceRepo)
    const addArgs = branchExists.ok
      ? ['worktree', 'add', plan.launcherWorktreePath, plan.targetBranch]
      : ['worktree', 'add', '-b', plan.targetBranch, plan.launcherWorktreePath, plan.baseRef]
    const added = await runGit(addArgs, sourceRepo)
    if (!added.ok) return { ok: false, error: 'git_worktree_add_failed', detail: sanitizedGitDetail(added.stderr) }
    // the linked worktree shares the source's `.git` object/ref store; hand it to the CC_UID
    // worker so a plain `git add`/commit can write loose objects + ref updates. Runs AFTER the add so
    // the freshly-created per-worktree gitdir under <source>/.git/worktrees/<name> is covered too.
    const sourceChowned = await chownSourceRepoIfRoot(sourceRepo, chownDeps)
    if (!sourceChowned.ok) return sourceChowned
  } else {
    const safeSource = await ensureLocalCloneSourceSafe(sourceRepo)
    if (!safeSource.ok) return safeSource
    const cloned = await runGit(['clone', '--no-hardlinks', sourceRepo, plan.launcherWorktreePath], dirname(plan.launcherWorktreePath))
    if (!cloned.ok) return { ok: false, error: 'git_clone_failed', detail: sanitizedGitDetail(cloned.stderr) }
    const checkedOut = await runGit(['checkout', '-B', plan.targetBranch, base.commit], plan.launcherWorktreePath)
    if (!checkedOut.ok) return { ok: false, error: 'git_checkout_failed', detail: sanitizedGitDetail(checkedOut.stderr) }
  }

  // #10777 (COMPLETE the fix on LOCAL paths): persist the host-pinned push credential into
  // the worktree's own config for BOTH local branches above (`git worktree add` and the
  // `--no-hardlinks` clone). Fail-closed if a Forgejo push target has no token/FORGEJO_URL.
  const credentialed = await persistLocalWorktreeForgejoCredential(plan.launcherWorktreePath)
  if (!credentialed.ok) return credentialed

  const chowned = await chownWorktreeIfRoot(plan.launcherWorktreePath, chownDeps)
  if (!chowned.ok) return chowned
  const finalized = await finalizedRuntimePlan(plan)
  await writeWorktreeMetadata(finalized)
  return { ok: true, plan: finalized }
}

async function registerLaunchWorktreeCwd(plan: LaunchWorktreePlan): Promise<{ ok: true } | { ok: false; error: string; detail?: unknown }> {
  if (!plan.isolated || !plan.containerCwd) return { ok: true }
  const ok = await registerCwd(getRedis(), plan.containerCwd, { ttlS: CWD_ALLOW_TTL_S })
  if (!ok) return { ok: false, error: 'cwd_register_failed', detail: plan.containerCwd }
  if (!await isCwdRegistered(getRedis(), plan.containerCwd)) return { ok: false, error: 'cwd_register_verify_failed', detail: plan.containerCwd }
  return { ok: true }
}

function worktreePlanMetadata(plan: LaunchWorktreePlan | undefined): Record<string, unknown> | undefined {
  if (!plan) return undefined
  return {
    requested: plan.requested,
    isolated: plan.isolated,
    source_kind: plan.sourceKind,
    checkout_mode: plan.isolated ? checkoutModeForPlan(plan) : undefined,
    source_repo: plan.sourceRepoHostPath,
    source_repo_runtime: plan.sourceRepoLauncherPath,
    source_repo_container: plan.sourceRepoContainerPath,
    worktree_host_path: plan.hostWorktreePath,
    worktree_runtime_path: plan.launcherWorktreePath,
    worktree_path: plan.containerCwd,
    base_ref: plan.baseRef,
    target_branch: plan.targetBranch,
    job_id: plan.jobId,
    cleanup_policy: plan.cleanupPolicy,
    cwd_roots: plan.cwdRoots,
  }
}

async function handleCodexLaunch(input: CodexLaunchRequest): Promise<Response> {
  const agentId = asAgentId(input.agent_id)
  if (!agentId) return err('bad_agent_id')
  const publicDeployment = await launcherPublicDeployment()
  const creatorAssertion = await verifyLaunchCreatorAssertion(input as Record<string, unknown>, getRedis(), launchCreatorVerificationOptions(publicDeployment))
  if (!creatorAssertion.ok) return err(creatorAssertion.error, 401)
  const createdBy = asCreatedBy(input.created_by)
  if (!createdBy) return err('bad_created_by')
  if (createdBy !== creatorAssertion.principalId) return err('creator_assertion_mismatch', 401)
  // Gap #6: authorize the launch ENDPOINT against the SAME policy.launcher.allowed_creators
  // the token issuer uses to authorize the scope grant (env A2A_LAUNCH_ALLOWED_IDS is only a
  // fallback when no policy is present), so launch authority and grant authority never drift.
  const accessPolicy = await loadAccessPolicy()
  const runtimeConfigResolver = launcherRuntimeConfigResolver()
  if (!await launchCreatorAuthorizedRuntime(createdBy, agentId, accessPolicy, allowed, runtimeConfigResolver)) return err('unauthorized', 403)
  if (agentId === createdBy) return err('self_launch_refused')
  const credentialReadiness = await managedForgejoCredentialReadiness()
  if (!credentialReadiness.ready) return err(credentialReadiness.error ?? 'credential_rejected', 503)
  if (!codexLaunchPolicyPayloadValid(input.policy)) return err('bad_policy')
  const mode = asMode(input.mode ?? publicDeployment?.launch.request.mode)
  const label = asLabel(input.label)
  const dryRun = input.dry_run === true
  const worktree = input.worktree == null ? undefined : asSafeEnvValue(input.worktree, 512)
  if (input.worktree != null && !worktree) return err('bad_worktree')
  const jobId = input.job_id == null ? undefined : asSafeJobId(input.job_id)
  if (input.job_id != null && !jobId) return err('bad_job_id')
  const baseRef = input.base_ref == null ? undefined : asSafeGitRef(input.base_ref)
  if (input.base_ref != null && !baseRef) return err('bad_base_ref')
  const targetBranch = input.target_branch == null ? undefined : asSafeGitRef(input.target_branch)
  if (input.target_branch != null && !targetBranch) return err('bad_target_branch')
  const cleanupPolicy = input.cleanup_policy == null ? 'preserve' : asCleanupPolicy(input.cleanup_policy)
  if (input.cleanup_policy != null && !cleanupPolicy) return err('bad_cleanup_policy')
  // `standing` is the only policy that escapes reaping, so only a declared standing id
  // may request it. Every other caller gets a bounded policy and cannot pin a container.
  // A public stack admits the ids of its signed reaper policy. A fleet launcher admits the signed
  // standing patterns, with the boot list as the migration fallback.
  const standingPatterns = publicDeployment ? null : await runtimeStandingPatterns(runtimeConfigResolverFromRedis(getRedis(), env), env.A2A_AGENT_ID ?? 'a2a-launcher', STANDING_AGENT_IDS)
  if (isStandingCleanupPolicy(cleanupPolicy) && !(publicDeployment ? publicDeployment.lifecycle.reaper.standingAgentIds.includes(agentId) : !!standingPatterns && standingPatternMatches(agentId, standingPatterns))) return err('cleanup_policy_standing_not_allowed', 403)
  const sandbox = typeof input.policy?.sandbox === 'string' ? input.policy.sandbox : undefined
  if (publicDeployment) {
    const contractIssue = publicWorkerContractIssue({ allowWrite: input.policy?.allow_write as boolean | undefined, sandbox })
    if (contractIssue) return err('public_worker_contract_violation', 400, contractIssue)
    const policyIssue = publicWorkerPolicyIssue(publicDeployment, 'codex', input.policy ?? {})
    if (policyIssue) return err('public_worker_policy_override_unsupported', 400, policyIssue)
  }
  const managedIssue = managedWorkerContractIssue({
    allowWrite: typeof input.policy?.allow_write === 'boolean' ? input.policy.allow_write : undefined,
    sandbox,
  }, env)
  if (managedIssue) return err('managed_worker_contract_violation', 400, managedIssue)
  let effort = asSafeEnvValue(input.policy?.effort, 32)
  const requestedModel = requestedLaunchModel(input.policy?.model)
  if (!requestedModel.ok) return err('bad_model')
  let model = requestedModel.model
  if (input.policy?.effort != null && !effort) return err('bad_effort')
  try {
    const selected = await readCodexFleetDefaults(runtimeConfigResolver, agentId, { model, effort }, !!DEPLOYMENT_CONTRACT,
      { model: CODEX_DEFAULT_MODEL, effort: CODEX_DEFAULT_THINKING_LEVEL })
    model = selected.model; effort = selected.effort
  } catch { return err('codex_fleet_defaults_unavailable', 503) }
  // Local-endpoint routing is PER MODEL (#11659 / comment 7188) and resolves FIRST (review 3735 /
  // comment 14998): `launcherLocalModelEndpoint` resolves a request that names NO model to the ONE
  // Codex default in config/codex-model-defaults.json and then returns an endpoint when that
  // RESOLVED model is a configured local endpoint model — so default_model = qwen3.8-27b routes
  // locally here too. Every other model, including a non-local default (gpt-6-sol), is passed
  // through UNCHANGED to the Codex CLI's openai provider with the host Codex login, exactly as
  // before #200. The old blanket override that rewrote EVERY requested model to the local model is
  // gone: no request is silently rewritten. A resolved local model whose endpoints are all
  // unreachable still fails closed (503 from the catch below).
  let localModelEndpoint: LocalModelEndpoint | null = null
  try {
    localModelEndpoint = publicDeployment ? null : await launcherLocalModelEndpoint(model)
  } catch (error) {
    return err('local_model_routing_unavailable', 503, error instanceof Error ? error.message : String(error))
  }
  const modelCatalog = localModelEndpoint
    ? mergeLocalModelCatalog(launcherCodexModelCatalog(), localModelCatalog(localModelEndpoint))
    : launcherCodexModelCatalog()
  const codexPolicyResult = publicDeployment ? { ok: true as const, selection: publicCodexPolicy(publicDeployment) } : resolveCodexPolicy({ model: localModelEndpoint?.model ?? model, effort }, modelCatalog, CODEX_ULTRA_LIMITS)
  if (!codexPolicyResult.ok) {
    return err(codexPolicyResult.error, 400, { detail: codexPolicyResult.detail, catalog_source: modelCatalog.source, cli_version: modelCatalog.cliVersion ?? null })
  }
  const codexPolicy = codexPolicyResult.selection
  const requestedTurnTimeoutMs = asPositiveInteger(input.policy?.turn_timeout_ms)
  if (input.policy?.turn_timeout_ms != null && !requestedTurnTimeoutMs) return err('bad_turn_timeout_ms')
  const turnTimeoutMs = publicDeployment ? publicEffectiveWorkerPolicy(publicDeployment, 'codex').turn_timeout_ms : requestedTurnTimeoutMs
    ?? (codexPolicy.effective.effort === 'ultra' ? CODEX_ULTRA_LIMITS.maxTurnTimeoutMs : undefined)
  const ultraTimeoutError = validateUltraTurnTimeout(codexPolicy.effective.effort, turnTimeoutMs, publicDeployment?.targets['full-codex'].services['codex-gw'].workerSettings?.kind === 'codex' ? publicDeployment.targets['full-codex'].services['codex-gw'].workerSettings.ultraLimits : CODEX_ULTRA_LIMITS)
  if (ultraTimeoutError) return err('ultra_safeguard_violation', 400, ultraTimeoutError)
  const profileRefs = parseProfileLaunchRefs(input as Record<string, unknown>)
  if (!profileRefs.ok) return err(profileRefs.error)
  // #12419 r3 guard: a role the policy marks `launchable: false` may never be ASSIGNED here. The
  // session-hold path (evaluatePolicy over agent_roles) is untouched; only launcher assignment is
  // refused, so the role's scopes never need to enter launcher.allowed_scopes.
  if (!roleLaunchable(accessPolicy, profileRefs.refs.role)) return err('role_not_launchable', 403)
  // NOTE: the requested role is NOT bound to server-side authority here. There is no entitlement
  // check on this path -- a creator authorized to launch may name any role. Tracked as task 11160
  // (Critical, epic 10139).
  //
  // The check removed from this branch was itself unsound: it validated the role against the BROKER
  // identity rather than the authenticated requester, so a request denied directly could be permitted
  // through the broker. Do not re-add a check here without that design; binding entitlement to the
  // authenticated requester is the requirement, not merely consulting a policy map.
  const roleScopes = asSafeStringList(input.policy?.role_scopes, ROLE_SCOPE_RE, 32)
  if (!roleScopes) return err('bad_role_scopes')
  const writeRequesters = asSafeStringList(input.policy?.write_requesters, AGENT_ID_RE, 32)
  if (!writeRequesters) return err('bad_write_requesters')
  const badWriteRequesters = badCodexWriteRequesters(writeRequesters, agentId)
  if (badWriteRequesters.length) return err('bad_write_requesters')

  // Managed workers are always write capable. Unmanaged/local workers retain
  // the older developer-role and write-intent default.
  const writeIntent = !!(worktree || baseRef || targetBranch)
  const allowWrite = resolveLaunchAllowWrite(
    typeof input.policy?.allow_write === 'boolean' ? input.policy.allow_write : undefined,
    profileRefs.refs.role,
    writeIntent,
    !!DEPLOYMENT_CONTRACT || !!publicDeployment,
  )
  // Gap #2: expand the role into its policy scopes so a role=developer launch carries the scopes
  // its job needs, unioned with any explicit policy.role_scopes.
  const effectiveRoleScopes = resolveEffectiveRoleScopes(roleScopes, profileRefs.refs.role, accessPolicy)

  // Cross-cutting: FAIL-CLOSED on any UNMET hard requirement instead of warn-and-continue.
  const warnings: string[] = []
  const profileRequested = !!(profileRefs.refs.role || profileRefs.refs.profileId || profileRefs.refs.soulRef)
  // Gap #4: a profile_required worker with no profile root mounted would run with no /app/agents
  // mount — an unmet hard requirement. Fail-closed rather than spawn a crippled worker.
  const profileReq = checkLaunchProfileRequirement(!!profileRefs.refs.profileRequired, PROFILE_ROOT_HOST)
  if (!profileReq.ok) return err(profileReq.error, 500, { profile_required: true, hint: 'set A2A_LAUNCH_PROFILE_ROOT to the host SOUL/profile root' })
  if (profileRequested && !PROFILE_ROOT_HOST) warnings.push('profile_root_not_mounted') // (only reachable when profile is not hard-required)
  if (!allowWrite && (worktree || baseRef || targetBranch)) warnings.push('read_only_worktree_no_clone') // explicit allow_write:false with write intent
  if (effectiveRoleScopes.length && !accessPolicy?.launcher?.allowed_creators) warnings.push('role_scopes_require_issuer_policy') // no policy => grant not issuable
  const requestedSandbox = normalizeLauncherCodexSandbox(sandbox)
  if (launchFullAccessFloorEnabled(env.A2A_LOGICAL_HOST, env.CODEX_GW_CODEX_SANDBOX) && (requestedSandbox === 'read-only' || requestedSandbox === 'workspace-write')) warnings.push('codex_sandbox_floor_danger_full_access')

  if (PROVIDER !== 'docker') return err('unsupported_provider', 500, PROVIDER)
  const runtimeImage = publicDeployment?.targets['full-codex'].services['a2a-launcher'].workerImages?.codex ?? await launcherWorkerImage('codex')
  const planned = buildLaunchWorktreePlan({ agentId, worktree, allowWrite, jobId, baseRef, targetBranch, cleanupPolicy, publicDeployment })
  if (!planned.ok) return err(planned.error, 400, planned.detail)
  let worktreePlan = planned.plan
  if (allowWrite && !worktreePlan?.isolated) return err('write_worktree_required')
  const brainApiToken = await resolveLauncherBrainApiToken()
  // the signed push role allowlist for this host, read once per launch.
  const pushRoles = await readWorkerPushRoles(runtimeConfigResolver, env.A2A_AGENT_ID ?? 'a2a-launcher', env.ALLOYIUM_HOST_ID ?? env.A2A_HOST_ID)

  if (dryRun) {
    const spec = buildDockerContainerSpec({
      pmContract: (await runtimePmContracts(runtimeConfigResolverFromRedis(getRedis(), env), env.A2A_AGENT_ID ?? 'a2a-launcher')).access,
      image: runtimeImage,
      publicDeployment,
      agentId,
      mode,
      createdBy,
      label,
      worktree,
      worktreePlan,
      allowWrite,
      sandbox,
      effort: codexPolicy.effective.effort,
      model: codexPolicy.effective.model,
      codexPolicy,
      turnTimeoutMs,
      role: profileRefs.refs.role,
      profileId: profileRefs.refs.profileId,
      soulRef: profileRefs.refs.soulRef,
      profileRequired: profileRefs.refs.profileRequired,
      roleScopes: effectiveRoleScopes,
      brainApiToken,
      localModelEndpoint,
      pushRoles,
    })
    return json({ ok: true, dry_run: true, agent_id: agentId, parent_agent_id: createdBy, kind: 'codex', mode, provider: 'docker', runtime_id: spec.name, status: 'planned', cwd_ref: defaultCwdRefForAgent(agentId), launch_plan: worktreePlanMetadata(worktreePlan), profile_refs: profileRefs.refs, codex_policy: codexPolicyMetadata(codexPolicy), ...(publicDeployment ? { effective_policy: publicEffectiveWorkerPolicy(publicDeployment, 'codex') } : {}), push_credential: spec.pushCredential, container: redactDockerContainerSpecSecrets(spec), ...(warnings.length ? { warnings } : {}) })
  }

  if (worktreePlan?.isolated) {
    const ensured = await ensureIsolatedGitWorktree(worktreePlan)
    if (!ensured.ok) return err(ensured.error, 500, ensured.detail)
    worktreePlan = ensured.plan
  }

  const spec = buildDockerContainerSpec({
    pmContract: (await runtimePmContracts(runtimeConfigResolverFromRedis(getRedis(), env), env.A2A_AGENT_ID ?? 'a2a-launcher')).access,
    image: runtimeImage,
    publicDeployment,
    agentId,
    mode,
    createdBy,
    label,
    worktree,
    worktreePlan,
    allowWrite,
    sandbox,
    effort: codexPolicy.effective.effort,
    model: codexPolicy.effective.model,
    codexPolicy,
    turnTimeoutMs,
    role: profileRefs.refs.role,
    profileId: profileRefs.refs.profileId,
    soulRef: profileRefs.refs.soulRef,
    profileRequired: profileRefs.refs.profileRequired,
    roleScopes,
    brainApiToken,
    localModelEndpoint,
    pushRoles,
  })
  const identity = await onboard({ id: agentId, dir: publicDeployment?.targets['full-codex'].services['a2a-launcher'].workerRuntime?.identityDirectory.launcherPath ?? SECRETS_DIR, redis: getRedis(), transport: 'none', natsUrl: NATS_URL, redisUrl: REDIS_URL, verify: true })
  if (identity.verified === false) return err('identity_verify_failed', 500)
  chownIdentityFiles(identity.files, publicDeployment?.targets['full-codex'].services['a2a-launcher'].workerRuntime?.user)
  try {
    await prepareWorkerInbox(agentId)
    await prepareWorkerRuntimeConfig(agentId, !identity.reusedKeys)
  } catch (error) {
    return err('runtime_config_worker_enrollment_failed', 500, error instanceof Error ? error.message : String(error))
  }

  if (worktreePlan?.isolated) {
    const registered = await registerLaunchWorktreeCwd(worktreePlan)
    if (!registered.ok) return err(registered.error, 500, registered.detail)
  }

  const launchedAt = new Date().toISOString()
  const grantBase: Record<string, unknown> = {
    ...deploymentRecordFields(),
    agent_id: agentId,
    kind: 'codex',
    mode,
    provider: 'docker',
    created_by: createdBy,
    label,
    // Finding 4: persist the resolved role at the TOP LEVEL the issuer reads (RedisLauncherGrant
    // Registry.getGrant → record.role). This makes policy.roles[role] the issuer's single source
    // of truth for grantability (was dead: the launcher only wrote the nested profile.role).
    role: profileRefs.refs.role,
    profile: {
      role: profileRefs.refs.role,
      profile_id: profileRefs.refs.profileId,
      soul_ref: profileRefs.refs.soulRef,
      required: profileRefs.refs.profileRequired,
    },
    role_scopes: effectiveRoleScopes,
    // Gap #2b: record the creators authorized to grant for this launch, with the launching
    // creator auto-added (it already passed launchCreatorAuthorized above).
    allowed_creators: grantAllowedCreators(createdBy, accessPolicy, allowed),
    cleanup_policy: cleanupPolicy,
    launched_at: launchedAt,
    worktree: worktreePlanMetadata(worktreePlan),
    codex_policy: codexPolicyMetadata(codexPolicy), ...(publicDeployment ? { effective_policy: publicEffectiveWorkerPolicy(publicDeployment, 'codex') } : {}),
  }

  // Gap #3: write the grant (the scope the issuer reads) BEFORE the container starts, then
  // update its status after presence — so a worker requesting a token during startup is not
  // scope_denied by a grant that has not been written yet.
  const presenceWaitMs = await resolveLauncherPresenceWaitMs(runtimeConfigResolver, createdBy, agentId, PRESENCE_WAIT_MS)
  const seq = await runLaunchSequence({
    // Provisional write (pre-start, no runtimeId) carries a short TTL; the post-presence refresh
    // (runtimeId present) omits the TTL so a live worker's grant is not expired mid-run (Finding 3).
    recordGrant: (status, runtimeId) => recordLaunch(agentId, { ...grantBase, runtime_id: runtimeId, status, updated_at: new Date().toISOString() }, runtimeId ? undefined : PROVISIONAL_GRANT_TTL_SEC),
    startRuntime: async () => {
      const r = await ensureDockerRuntime(spec)
      return r.ok ? { ok: true as const, runtimeId: r.runtimeId, status: r.status } : { ok: false as const, error: r.error, detail: r.detail }
    },
    waitPresence: () => waitPresence(agentId, presenceWaitMs, true),
    rollbackGrant: () => removeLaunchGrant(agentId),
    announceLaunched: () => announceLauncherLifecycle(agentId, 'launched', 'container-started'),
  })
  if (!seq.ok) return err(seq.error, seq.status, seq.detail)
  log('codex_agent_launched', { agent_id: agentId, created_by: createdBy, runtime_id: seq.runtimeId, status: seq.status, worktree: worktreePlan?.containerCwd })
  return json({ ok: true, agent_id: agentId, parent_agent_id: createdBy, kind: 'codex', mode, provider: 'docker', runtime_id: seq.runtimeId, status: seq.status, cwd_ref: defaultCwdRefForAgent(agentId), worktree: worktreePlanMetadata(worktreePlan), profile_refs: profileRefs.refs, codex_policy: codexPolicyMetadata(codexPolicy), ...(publicDeployment ? { effective_policy: publicEffectiveWorkerPolicy(publicDeployment, 'codex') } : {}), ...(warnings.length ? { warnings } : {}) })
}

/** Resolve a signed per-worker idle policy on each reaper pass. */
export async function resolveWorkerIdleGraceMs(
  resolver: RuntimeConfigResolver | null,
  requesterId: string,
  agentId: string,
  legacyValue = WORKER_IDLE_GRACE_MS,
): Promise<number> {
  if (!resolver) return legacyValue
  let requester
  try { requester = bindDirectRequester(requesterId) } catch { return legacyValue }
  const resolution = await resolver.config({
    requester, key: 'launcher.worker_idle_grace_ms', target: `agent:${agentId}`, surface: 'launcher.create',
    legacy: () => ({ found: true, value: legacyValue }),
  })
  return resolution.found && Number.isSafeInteger(resolution.value) && Number(resolution.value) >= 0 && Number(resolution.value) <= 2_147_483_647
    ? Number(resolution.value) : legacyValue
}

export async function resolveLauncherPresenceWaitMs(
  resolver: RuntimeConfigResolver | null,
  requesterId: string,
  agentId: string,
  legacyValue: number,
): Promise<number> {
  if (!resolver) return legacyValue
  let requester
  try { requester = bindDirectRequester(requesterId) } catch { return legacyValue }
  const resolution = await resolver.config({
    requester,
    key: 'launcher.presence_wait_ms',
    target: `agent:${agentId}`,
    surface: 'launcher.create',
    legacy: () => ({ found: true, value: legacyValue }),
  })
  return resolution.found && Number.isInteger(resolution.value) && Number(resolution.value) >= 0 && Number(resolution.value) <= 2_147_483_647
    ? Number(resolution.value)
    : legacyValue
}

// kind=claude: same guard/onboard/runtime flow as handleCodexLaunch, just with the
// claude policy (model/effort/turn_timeout — no mode/sandbox/allow_write) and spec.
async function handleClaudeLaunch(input: ClaudeLaunchRequest): Promise<Response> {
  const agentId = asAgentId(input.agent_id)
  if (!agentId) return err('bad_agent_id')
  const publicDeployment = await launcherPublicDeployment()
  const creatorAssertion = await verifyLaunchCreatorAssertion(input as Record<string, unknown>, getRedis(), launchCreatorVerificationOptions(publicDeployment))
  if (!creatorAssertion.ok) return err(creatorAssertion.error, 401)
  const createdBy = asCreatedBy(input.created_by)
  if (!createdBy) return err('bad_created_by')
  if (createdBy !== creatorAssertion.principalId) return err('creator_assertion_mismatch', 401)
  // Gap #6: single source of launch authority (policy.launcher.allowed_creators, env fallback).
  if (!await launchCreatorAuthorizedRuntime(createdBy, agentId, await loadAccessPolicy(), allowed, launcherRuntimeConfigResolver())) return err('unauthorized', 403)
  if (agentId === createdBy) return err('self_launch_refused')
  if (!claudeLaunchPolicyPayloadValid(input.policy)) return err('bad_policy')
  // the role selects the worker's own push credential, as for a codex launch.
  const role = parseProfileIdentifier(input.role)
  if (role === false) return err('bad_role')
  const label = asLabel(input.label)
  const cleanupPolicy = input.cleanup_policy == null ? 'preserve' : asCleanupPolicy(input.cleanup_policy)
  if (input.cleanup_policy != null && !cleanupPolicy) return err('bad_cleanup_policy')
  // A public stack admits the ids of its signed reaper policy. A fleet launcher admits the signed
  // standing patterns, with the boot list as the migration fallback.
  const standingPatterns = publicDeployment ? null : await runtimeStandingPatterns(runtimeConfigResolverFromRedis(getRedis(), env), env.A2A_AGENT_ID ?? 'a2a-launcher', STANDING_AGENT_IDS)
  if (isStandingCleanupPolicy(cleanupPolicy) && !(publicDeployment ? publicDeployment.lifecycle.reaper.standingAgentIds.includes(agentId) : !!standingPatterns && standingPatternMatches(agentId, standingPatterns))) return err('cleanup_policy_standing_not_allowed', 403)
  const dryRun = input.dry_run === true
  if (publicDeployment) {
    const issue = publicWorkerPolicyIssue(publicDeployment, 'claude', input.policy ?? {})
    if (issue) return err('public_worker_policy_override_unsupported', 400, issue)
  }
  const effort = asSafeEnvValue(input.policy?.effort, 32)
  const model = asSafeEnvValue(input.policy?.model, 128)
  const turnTimeoutMs = asPositiveInteger(input.policy?.turn_timeout_ms)
  if (input.policy?.effort != null && !effort) return err('bad_effort')
  if (input.policy?.model != null && !model) return err('bad_model')
  if (input.policy?.turn_timeout_ms != null && !turnTimeoutMs) return err('bad_turn_timeout_ms')
  const brainApiToken = await resolveLauncherBrainApiToken()

  if (PROVIDER !== 'docker') return err('unsupported_provider', 500, PROVIDER)
  // the signed push role allowlist for this host, read once per launch.
  const pushRoles = await readWorkerPushRoles(runtimeConfigResolverFromRedis(getRedis(), env), env.A2A_AGENT_ID ?? 'a2a-launcher', env.ALLOYIUM_HOST_ID ?? env.A2A_HOST_ID)
  const spec = buildClaudeContainerSpec({ pmContract: (await runtimePmContracts(runtimeConfigResolverFromRedis(getRedis(), env), env.A2A_AGENT_ID ?? 'a2a-launcher')).access, publicDeployment, image: publicDeployment ? undefined : await launcherWorkerImage('claude'), agentId, createdBy, label, role, effort, model, turnTimeoutMs, brainApiToken, cleanupPolicy, pushRoles })
  if (dryRun) {
    return json({ ok: true, dry_run: true, agent_id: agentId, parent_agent_id: createdBy, kind: 'claude', provider: 'docker', runtime_id: spec.name, status: 'planned', cleanup_policy: cleanupPolicy, ...(publicDeployment ? { effective_policy: publicEffectiveWorkerPolicy(publicDeployment, 'claude') } : {}), push_credential: spec.pushCredential, container: redactDockerContainerSpecSecrets(spec) })
  }

  const identity = await onboard({ id: agentId, dir: publicDeployment?.targets['full-codex'].services['a2a-launcher'].workerRuntime?.identityDirectory.launcherPath ?? SECRETS_DIR, redis: getRedis(), transport: 'none', natsUrl: NATS_URL, redisUrl: REDIS_URL, verify: true })
  if (identity.verified === false) return err('identity_verify_failed', 500)
  chownIdentityFiles(identity.files, publicDeployment?.targets['full-codex'].services['a2a-launcher'].workerRuntime?.user)
  try {
    await prepareWorkerInbox(agentId)
    await prepareWorkerRuntimeConfig(agentId, !identity.reusedKeys)
  } catch (error) {
    return err('runtime_config_worker_enrollment_failed', 500, error instanceof Error ? error.message : String(error))
  }

  const runtime = await ensureDockerRuntime(spec)
  if (!runtime.ok) return err(runtime.error, 500, runtime.detail)
  announceLauncherLifecycle(agentId, 'launched', 'container-started')
  const ready = await waitPresence(agentId, PRESENCE_WAIT_MS)
  const state = ready ? 'ready' : runtime.status
  await recordLaunch(agentId, {
    ...deploymentRecordFields(),
    agent_id: agentId,
    kind: 'claude',
    provider: 'docker',
    runtime_id: runtime.runtimeId,
    status: state,
    created_by: createdBy,
    label,
    cleanup_policy: cleanupPolicy,
    updated_at: new Date().toISOString(),
  })
  log('claude_agent_launched', { agent_id: agentId, created_by: createdBy, runtime_id: runtime.runtimeId, status: state })
  return json({ ok: true, agent_id: agentId, parent_agent_id: createdBy, kind: 'claude', provider: 'docker', runtime_id: runtime.runtimeId, status: state, cleanup_policy: cleanupPolicy, ...(publicDeployment ? { effective_policy: publicEffectiveWorkerPolicy(publicDeployment, 'claude') } : {}) })
}

/** Route the bearer-authenticated launch API; shared by the service and isolated probes. */
export async function handleLauncherRequest(req: Request): Promise<Response> {
  const url = new URL(req.url)
  if (url.pathname === '/readyz') {
    const credential = await managedForgejoCredentialReadiness()
    if (!credential.ready) return json({ ok: false, provider: PROVIDER, worktree_credential_ready: false, ...deploymentRecordFields() }, 503)
    return json({ ok: true, provider: PROVIDER, worktree_credential_ready: true, ...deploymentRecordFields() })
  }
  let token: string
  try {
    const deployment = await launcherPublicDeployment()
    // Signed file references are projected into the service environment by validation.
    // Resolve them for every request so a revision immediately revokes the retired bearer.
    token = launcherSecretToken(deployment ? deployment.targets['full-codex'].services['a2a-launcher'].environment! : env)
  } catch {
    return err('launcher_auth_required', 503)
  }
  if (!token) return err('launcher_auth_required', 503)
  if (!launcherRequestAuthorized(req, token)) return err('unauthorized', 401)
  if (url.pathname === '/v1/agents/codex' && req.method === 'POST') {
    let body: CodexLaunchRequest
    try { body = await req.json() } catch { return err('bad_json') }
    try { return await handleCodexLaunch(body) } catch (e) { return err('launcher_error', 500, e instanceof Error ? e.message : String(e)) }
  }
  if (url.pathname === '/v1/agents/claude' && req.method === 'POST') {
    let body: ClaudeLaunchRequest
    try { body = await req.json() } catch { return err('bad_json') }
    try { return await handleClaudeLaunch(body) } catch (e) { return err('launcher_error', 500, e instanceof Error ? e.message : String(e)) }
  }
  const m = url.pathname.match(/^\/v1\/agents\/([a-z0-9-]{1,64})$/)
  if (m && req.method === 'GET') {
    const { root } = await currentLauncherControlKeys()
    const raw = env.RUNTIME_CONFIG_BOOTSTRAP_FILE && liveConfigConsumer
      ? await publicLauncherGrantOperation(getRedis(), await readPublicLauncherGrantConfiguration(getRedis(), liveConfigConsumer.resolver,
        liveConfigConsumer.requesterId, liveConfigConsumer.deploymentId), { kind: 'get', agentId: m[1] })
      : await getRedis().get(`${root}agent:${m[1]}`)
    return raw ? json({ ok: true, agent: JSON.parse(raw) }) : err('not_found', 404)
  }
  return err('not_found', 404)
}

/** Resolve the public listener from authenticated configuration on startup and refresh. */
export async function launcherListenerConfiguration(deployment?: PublicLocalStack): Promise<{ hostname: string; port: number; refreshMs?: number }> {
  const publicDeployment = deployment ?? await launcherPublicDeployment()
  return publicDeployment?.launch.listener ?? { hostname: HOSTNAME, port: PORT }
}

/** Rebind a revised public listener while allowing requests on the old listener to finish. */
export async function startLauncherListener() {
  let settings = await launcherListenerConfiguration()
  let server = Bun.serve({ hostname: settings.hostname, port: settings.port, fetch: handleLauncherRequest })
  let closed = false
  let timer: ReturnType<typeof setTimeout> | undefined
  const refresh = async () => {
    const next = await launcherListenerConfiguration()
    if (closed) return
    if (next.hostname !== settings.hostname || next.port !== settings.port) {
      const previous = server
      // A wildcard bind occupies the same port on every local address. Release
      // admission before rebinding that port, while accepted requests finish.
      const samePort = next.port === settings.port
      if (samePort) void previous.stop(false)
      try { server = Bun.serve({ hostname: next.hostname, port: next.port, fetch: handleLauncherRequest }) }
      catch (error) {
        if (samePort) server = Bun.serve({ hostname: settings.hostname, port: settings.port, fetch: handleLauncherRequest })
        throw error
      }
      if (!samePort) void previous.stop(false)
      log('launcher_listener_revised', { host: next.hostname, port: next.port })
    }
    settings = next
  }
  const schedule = () => {
    if (closed || settings.refreshMs === undefined) return
    timer = setTimeout(async () => {
      try { await refresh() } catch (error) { log('launcher_listener_refresh_failed', { error: String(error) }) }
      schedule()
    }, settings.refreshMs)
    timer.unref?.()
  }
  schedule()
  return {
    refresh,
    get settings() { return settings },
    close: async () => { closed = true; if (timer) clearTimeout(timer); await server.stop(false) },
  }
}

export async function startLauncher() {
  // Validate the container launch catalog when the launcher actually starts,
  // not when gateway-side launch helpers import this module. Host-native
  // gateways may legitimately run a newer CLI and validate its live
  // app-server catalog independently.
  launcherCodexModelCatalog()
  const managedIssue = managedWorkerContractIssue({}, env)
  if (managedIssue) {
    throw new Error(`managed_worker_contract_violation:${managedIssue.field}:expected=${managedIssue.expected}:received=${managedIssue.received}`)
  }
  const credentialReadiness = await managedForgejoCredentialReadiness()
  if (!credentialReadiness.ready) {
    throw new Error(`managed_forgejo_credential_unready:${credentialReadiness.error ?? 'credential_rejected'}`)
  }
  if (DEPLOYMENT_CONTRACT) {
    // Refuse to bind a managed launch API until Redis proves it is the bus paired with this
    // deployment. The launcher never bootstraps the sentinel; only an explicitly designated
    // core migration may do that.
    await ensureRedisDeploymentSentinel(getRedis(), DEPLOYMENT_CONTRACT)
    const nc = await connect({ servers: NATS_URL, name: `a2a-launcher-contract@${DEPLOYMENT_CONTRACT.hostId}` })
    try {
      await ensureNatsDeploymentSentinel(nc, DEPLOYMENT_CONTRACT)
    } finally {
      try { await nc.drain() } catch {}
    }
  }
  if (!env.RUNTIME_CONFIG_BOOTSTRAP_FILE) await verifyStandingReaperStartup()
  const listener = await startLauncherListener()
  try { await startEphemeralReaper() }
  catch (error) { await listener.close(); throw error }
  // 13455: open the lifecycle bus in the background; a launch or a reap never waits for it.
  void connectLifecycleBus()
  log('launcher_started', { host: listener.settings.hostname, port: listener.settings.port, provider: PROVIDER, auth: LAUNCHER_TOKEN ? 'bearer' : 'disabled', ...deploymentRecordFields() })
  const closeListener = listener.close
  listener.close = async () => {
    publicReaper?.close()
    publicReaper = undefined
    await closeListener()
  }
  return listener
}

if (import.meta.main) {
  startLauncher().catch((error) => {
    console.error(`a2a-launcher startup refused: ${error instanceof Error ? error.message : String(error)}`)
    process.exit(1)
  })
}
