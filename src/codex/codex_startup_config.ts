// Closed mapping for managed Codex startup. Secrets, identity, transport, trust and
// immutable filesystem boundaries remain bootstrap inputs. No legacy settings fallback.
import { parseSecurityReviewPolicy, type SecurityReviewPolicy } from './codex_security_review.ts'
import { isAbsolute } from 'node:path'
import { createHash } from 'node:crypto'
import { CODEX_THINKING_LEVELS } from './codex_thinking_levels.ts'
import { deploymentContractRequired } from '../../deployment_contract.ts'
import { selectCodexFleetDefaults, validCodexModel } from './codex_fleet_defaults.ts'
import { codexWorkerCapacityLimitSchema } from '../workers/worker_runtime_config.ts'
import { canonicalJson, bindDirectRequester, isSubjectPattern, subjectPatternMatches, resolveConfigEntry, snapshotSha256, type RuntimeConfigResolver } from '../runtime/runtime_config_plane.ts'

export const CODEX_STARTUP_SURFACE = 'codex-gateway.startup'
const bool = (v: string) => /^(0|1|true|false)$/i.test(v)
const id = (v: string) => /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(v)
const integer = (min: number, max: number) => (v: string) => /^\d+$/.test(v) && Number.isSafeInteger(Number(v)) && Number(v) >= min && Number(v) <= max
const positive = (v: string) => /^(?:\d+)(?:\.\d+)?$/.test(v) && Number(v) > 0 && Number(v) <= 86400
const enumeration = (...values: string[]) => (v: string) => values.includes(v)
// The startup capacity seed obeys the same bounds as the hot `codex-gateway.max_active` entry.
const workerCapacity = (v: string) => /^\d+$/.test(v) && codexWorkerCapacityLimitSchema.safeParse(Number(v)).success

export const CODEX_STARTUP_SETTINGS: Readonly<Record<string, (value: string) => boolean>> = Object.freeze({
  CODEX_AGENT_PROFILE_ID: id,
  CODEX_AGENT_PROFILE_REQUIRED: bool,
  CODEX_AGENT_ROLE: id,
  CODEX_GW_ROLE: enumeration('hybrid', 'job', 'jobs', 'batch', 'session', 'sessions', 'realtime', 'rt'),
  CODEX_GW_MODEL: validCodexModel,
  CODEX_GW_SECURITY_REVIEW_POLICY_REF: (v) => /^[a-z0-9][a-z0-9._-]{0,191}$/.test(v),
  CODEX_GW_EFFORT: enumeration(...CODEX_THINKING_LEVELS),
  CODEX_GW_A2A_TOOLS_MODE: enumeration('shim', 'webhook'),
  CODEX_GW_A2A_TOOLS_REQUIRED: bool,
  CODEX_GW_A2A_TOOLS_SERVER_NAME: id,
  CODEX_GW_A2A_TOOLS_STARTUP_TIMEOUT_SEC: positive,
  CODEX_GW_A2A_TOOLS_TOOL_TIMEOUT_SEC: positive,
  CODEX_GW_ENABLE_A2A_TOOLS: bool,
  CODEX_GW_ALLOW_WRITE: bool,
  CODEX_GW_CODEX_SANDBOX: enumeration('read-only', 'workspace-write', 'danger-full-access', 'yolo'),
  CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX: enumeration('read-only', 'workspace-write', 'danger-full-access', 'yolo'),
  CODEX_GW_DEFAULT_CWD: (v) => v.length <= 4096 && isAbsolute(v) && !/[\x00-\x1f\x7f]/.test(v),
  CODEX_GW_LATE_A2A_INBOX_FOLLOWUP_MS: integer(0, 3600000),
  CODEX_GW_TURN_TIMEOUT_MS: integer(1000, 86400000),
  A2A_CAN_ACCEPT_JOBS: bool,
  A2A_WORKER_MAX_ACTIVE: workerCapacity,
})
// These legacy names have no gateway reader. They cannot control runtime behavior.
// CODEX_GW_BUDGET_MAX_PCT: the only budget authority is the hot `codex-gateway.budget_max_pct`
// entry, read at every admission. A stale env copy is cleared and never read.
export const CODEX_UNSUPPORTED_STARTUP_KEYS = Object.freeze([
  'CODEX_GW_CODEX_APPROVAL_POLICY', 'CODEX_GW_ENABLE_JOBS', 'CODEX_GW_ENABLE_REALTIME', 'KAI_AGENT_ROLE',
  'CODEX_GW_BUDGET_MAX_PCT',
])
const DERIVED_KEYS = ['CODEX_AGENT_PROFILE_SOURCE', 'CODEX_AGENT_SOUL_REF',
  'CODEX_GW_REQUESTED_MODEL', 'CODEX_GW_REQUESTED_EFFORT', 'CODEX_GW_EFFECTIVE_MODEL',
  'CODEX_GW_EFFECTIVE_EFFORT', 'CODEX_GW_APPROVAL_POLICY', 'CODEX_AGENT_ENABLE_A2A_TOOLS',
  'CODEX_AGENT_A2A_TOOLS_MODE', 'A2A_MCP_MODE', 'CODEX_GW_CWD']
export const CODEX_REQUIRED_STARTUP_KEYS = Object.freeze(['CODEX_GW_MODEL', 'CODEX_GW_EFFORT', 'CODEX_GW_ROLE',
  'CODEX_AGENT_ROLE', 'CODEX_AGENT_PROFILE_REQUIRED', 'CODEX_GW_ALLOW_WRITE', 'CODEX_GW_CODEX_SANDBOX',
  'CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX', 'CODEX_GW_ENABLE_A2A_TOOLS', 'A2A_CAN_ACCEPT_JOBS', 'A2A_WORKER_MAX_ACTIVE'])

export function codexStartupKey(agentId: string, envKey: string): string {
  if (!/^[a-z0-9-]{1,64}$/.test(agentId) || !Object.hasOwn(CODEX_STARTUP_SETTINGS, envKey)) throw new Error('codex_startup_key_invalid')
  return `agent.${agentId}.${envKey.toLowerCase().replaceAll('_', '.')}`
}

export function codexStartupPatternKey(envKey: string): string {
  if (!Object.hasOwn(CODEX_STARTUP_SETTINGS, envKey)) throw new Error('codex_startup_key_invalid')
  return `codex.startup.${envKey.toLowerCase().replaceAll('_', '.')}`
}

export function validateCodexStartupSetting(key: string, value: unknown): value is string {
  return typeof value === 'string' && Object.hasOwn(CODEX_STARTUP_SETTINGS, key) && CODEX_STARTUP_SETTINGS[key]!(value)
}

// In-process authority marker; setting an environment variable cannot skip hydration.
const installedReviewPolicies = new WeakMap<object, SecurityReviewPolicy>()
export function loadedSecurityReviewPolicy(env: Record<string, string | undefined> = process.env): SecurityReviewPolicy | null {
  return installedReviewPolicies.get(env) ?? null
}
let installedFor: Record<string, string | undefined> | null = null
export function assertCodexStartupLoaded(env: Record<string, string | undefined> = process.env): void {
  if (requiresCodexStartupConfig(env) && installedFor !== env) throw new Error('codex_startup_required_use_boot_entrypoint')
}

export function requiresCodexStartupConfig(env: Record<string, string | undefined>): boolean {
  // The launcher stamps this immutable source only after its request/authz gates.
  // Dynamic workers keep per-request settings; managed standing gateways default to store.
  if (env.CODEX_GW_STARTUP_CONFIG_SOURCE === 'launcher-request') return false
  if (env.CODEX_GW_STARTUP_CONFIG_SOURCE && env.CODEX_GW_STARTUP_CONFIG_SOURCE !== 'signed-store') throw new Error('codex_startup_source_invalid')
  return deploymentContractRequired(env) || env.CODEX_GW_STARTUP_CONFIG_SOURCE === 'signed-store'
}

export async function loadCodexStartupConfig(resolver: RuntimeConfigResolver | null,
  env: Record<string, string | undefined> = process.env, nowMs = Date.now()) {
  if (!resolver) throw new Error('codex_startup_projection_required')
  const agentId = env.A2A_AGENT_ID ?? ''
  const requester = bindDirectRequester(agentId)
  const projection = await resolver.readConfiguration(CODEX_STARTUP_SURFACE)
  if (!projection.ok || projection.snapshot.migration.surfaces[CODEX_STARTUP_SURFACE] !== 'store') {
    throw new Error('codex_startup_store_projection_required')
  }
  const values: Record<string, string> = {}
  const entryIds: string[] = []
  let modelSelection: ReturnType<typeof selectCodexFleetDefaults>
  try { modelSelection = selectCodexFleetDefaults(projection.snapshot, agentId, {}, nowMs) }
  catch { throw new Error('codex_startup_model_defaults_required') }
  values.CODEX_GW_MODEL = modelSelection.model
  values.CODEX_GW_EFFORT = modelSelection.effort
  entryIds.push(...modelSelection.entry_ids)
  for (const key of Object.keys(CODEX_STARTUP_SETTINGS)) {
    if (key === 'CODEX_GW_MODEL' || key === 'CODEX_GW_EFFORT') continue
    const exact = resolveConfigEntry(projection.snapshot, requester, codexStartupKey(agentId, key), `agent:${agentId}`, nowMs)
    const resolved = exact.found ? exact : resolveConfigEntry(projection.snapshot, requester, codexStartupPatternKey(key), `agent:${agentId}`, nowMs)
    if (!resolved.found) {
      if (CODEX_REQUIRED_STARTUP_KEYS.includes(key)) throw new Error(`codex_startup_missing:${key}`)
      continue
    }
    const entry = projection.snapshot.config.find((entry) => entry.entry_id === resolved.entry_id)!
    if (!entry.subject_pattern || !isSubjectPattern(entry.subject_pattern) || !subjectPatternMatches(agentId, entry.subject_pattern)
      || entry.target_pattern !== `agent:${entry.subject_pattern}` || !validateCodexStartupSetting(key, resolved.value)) {
      throw new Error(`codex_startup_invalid:${key}`)
    }
    values[key] = resolved.value
    entryIds.push(entry.entry_id)
  }
  if (/^(1|true)$/i.test(values.CODEX_AGENT_PROFILE_REQUIRED!) && !values.CODEX_AGENT_PROFILE_ID) throw new Error('codex_startup_missing:CODEX_AGENT_PROFILE_ID')
  // Validate the existing immutable worker policy after loading the DB-origin values.
  if (env.ALLOYIUM_WORKER_POLICY_ID === 'sample-gpu-v1' &&
    (!/^(1|true)$/i.test(values.CODEX_GW_ALLOW_WRITE!) || values.CODEX_GW_CODEX_SANDBOX !== 'danger-full-access'
      || values.CODEX_GW_WORKSPACE_WRITE_CODEX_SANDBOX !== 'danger-full-access')) throw new Error('codex_startup_worker_policy_mismatch')
  let reviewPolicy: SecurityReviewPolicy | null = null
  if (values.CODEX_GW_SECURITY_REVIEW_POLICY_REF) {
    const resolved = resolveConfigEntry(projection.snapshot, requester, values.CODEX_GW_SECURITY_REVIEW_POLICY_REF, `agent:${agentId}`, nowMs)
    const entry = resolved.found ? projection.snapshot.config.find(row => row.entry_id === resolved.entry_id) : undefined
    if (!entry || entry.subject_pattern !== agentId || entry.target_pattern !== `agent:${agentId}`) throw new Error('codex_startup_security_review_policy_required')
    try { reviewPolicy = parseSecurityReviewPolicy(JSON.parse(String(resolved.value))) }
    catch { throw new Error('codex_startup_security_review_policy_invalid') }
    if (reviewPolicy.agent_id !== agentId || reviewPolicy.model !== values.CODEX_GW_MODEL
      || reviewPolicy.profile_id !== values.CODEX_AGENT_PROFILE_ID || reviewPolicy.review_role !== values.CODEX_AGENT_ROLE
      || !/^(1|true)$/i.test(values.CODEX_AGENT_PROFILE_REQUIRED!)) throw new Error('codex_startup_security_review_identity_mismatch')
    if (reviewPolicy.fallback && values.A2A_WORKER_MAX_ACTIVE !== '1') throw new Error('codex_startup_security_review_capacity_invalid')
    entryIds.push(entry.entry_id)
  }
  // Publish atomically only after the complete snapshot passed validation. Clear optional
  // settings too: a stale env file must never supply a missing covered DB field.
  for (const key of [...Object.keys(CODEX_STARTUP_SETTINGS), ...DERIVED_KEYS, ...CODEX_UNSUPPORTED_STARTUP_KEYS]) delete env[key]
  Object.assign(env, values, { CODEX_GW_APPROVAL_POLICY: 'never' })
  Object.assign(env, { CODEX_GW_REQUESTED_MODEL: values.CODEX_GW_MODEL, CODEX_GW_EFFECTIVE_MODEL: values.CODEX_GW_MODEL,
    CODEX_GW_REQUESTED_EFFORT: values.CODEX_GW_EFFORT, CODEX_GW_EFFECTIVE_EFFORT: values.CODEX_GW_EFFORT })
  installedReviewPolicies.delete(env)
  if (reviewPolicy) installedReviewPolicies.set(env, reviewPolicy)
  installedFor = env
  return { event: 'codex_startup_config_loaded', source: projection.telemetry.source,
    effective_revision: projection.telemetry.effective_revision, snapshot_sha256: snapshotSha256(projection.snapshot),
    model_sources: modelSelection.sources,
    settings_sha256: createHash('sha256').update(canonicalJson(values)).digest('hex'), entry_ids: entryIds.sort(), keys: Object.keys(values).sort() }
}
