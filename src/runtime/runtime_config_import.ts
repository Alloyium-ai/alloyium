import { LAUNCHER_POLICY_KEY, ROLE_SCOPES_SURFACE, ROLE_SCOPES_KEY, STANDING_SURFACE } from '../access/access_policy_config.ts'
import type { AccessPolicy } from '../access/access_token_issuer.ts'
// Runtime-config import generator: builds the reviewed legacy-import document (revision 1 of
// the plane) from the sources a host decides with today. It is a pure library; the CLI
// (`scripts/runtime-config.ts legacy generate`) wires the file reads and prints the report.
//
// Contract:
// - Every registered surface is pinned explicitly. A surface absent from a signed snapshot
//   denies, so the document never relies on a default mode.
// - Secrets never enter the document. The env reader keeps only allowlisted key names and
//   refuses secret-shaped values; the finished document is scanned once more before it is
//   returned.
// - Host topology is input. Nothing in this module names a host, a deployment, or an agent.
import { createHash } from 'node:crypto'
import { boundImportCollection, MAX_IMPORT_ERRORS, walkImportValue } from './runtime_config_import_walk.ts'
import {
  type ImportDocumentKind, isCredentialKeyAtPath,
  isCredentialMaterial, isCredentialMaterialAtPath, isImportFreeTextPath,
  isImportRepoUrlPath, isUnsafeImportFreeText, ownerRepoUrlParts,
} from './runtime_config_import_credentials.ts'
import { RuntimeConfigImportError } from './runtime_config_import_error.ts'
import { readBoundedImportFile, readImportDirectoryNames, readImportJson } from './runtime_config_import_io.ts'
export { RuntimeConfigImportError } from './runtime_config_import_error.ts'
import { basename, join } from 'node:path'
import {
  ACCESS_POLICY_ROLE_CAPABILITY,
  ACCESS_POLICY_ROLES_SURFACE,
  REGISTERED_RUNTIME_CONFIG_SURFACES,
  RuntimeConfigApplicationDiagnostic,
  RUNTIME_CONFIG_SNAPSHOT_SCHEMA,
  missingRegisteredSurfaces,
  subjectPatternMatches,
  validateRuntimeConfigPublication,
  validateNonSecretValue,
  type ConfigProvenance,
  type MigrationMode,
  type RuntimeAclRule,
  type RuntimeConfigEntry,
  type RuntimeConfigSnapshot,
  type RuntimeProject,
} from './runtime_config_plane.ts'
import { RUNTIME_CONFIG_LEGACY_IMPORT_SCHEMA } from './runtime_config_legacy_source.ts'
import { resolveStandingAgentIds } from '../launch/launcher_standing_ids.ts'
import { CODEX_STARTUP_SETTINGS, CODEX_STARTUP_SURFACE, codexStartupKey, validateCodexStartupSetting } from '../codex/codex_startup_config.ts'

export type LegacyImportDocument = {
  schema: typeof RUNTIME_CONFIG_LEGACY_IMPORT_SCHEMA
  freshness: RuntimeConfigSnapshot['freshness']
  migration: RuntimeConfigSnapshot['migration']
  config: RuntimeConfigEntry[]
  projects: RuntimeProject[]
  acl_rules: RuntimeAclRule[]
}

export type EnvSource = { source_ref: string; env: Record<string, string> }
export type AgentEnvSource = EnvSource & { agent_id: string }

export type AccessPolicyDocument = {
  roles?: AccessPolicy['roles']
  agent_roles?: Record<string, string[]>
  launcher?: { allowed_creators?: string[] }
}

export type LegacyImportInputs = {
  deployment_id: string
  freshness: RuntimeConfigSnapshot['freshness']
  /** Mode per surface. A surface that is not listed is pinned to `legacy`. */
  modes?: Partial<Record<string, MigrationMode>>
  project_registry_mode?: MigrationMode
  core?: EnvSource
  launcher?: EnvSource
  agents?: AgentEnvSource[]
  access_policy?: { source_ref: string; document: AccessPolicyDocument }
  /** The reviewed write-surface document. Its `acl_rules` are copied verbatim. */
  legacy_source?: { source_ref: string; document: Pick<LegacyImportDocument, 'acl_rules'> }
  /** Reviewed taskboard project-to-repository records. */
  project_map?: { source_ref: string; projects: Array<Omit<RuntimeProject, 'provenance'>> }
  /** The gateway's built-in launch requester list. Omit to import env lists only. */
  code_defaults?: { source_ref: string; launch_requesters: string[] }
  recorded_at?: string
}

export type ImportSurfaceReport = {
  surface: string
  capability: string
  mode: MigrationMode
  rule_count: number
  sources: string[]
}

export type ImportReport = {
  deployment_id: string
  surfaces: ImportSurfaceReport[]
  config_entries: string[]
  /**
   * Subjects that a per-agent env list carried, that no built-in default pattern covers, and
   * that now hold a fleet-wide rule. Every source that carried the subject is listed.
   */
  widened: Array<{ subject: string; capability: string; sources: string[] }>
  /** Registered surfaces with zero rules: the plane would deny them in `store` mode. */
  empty_surfaces: string[]
  missing_sources: string[]
  /**
   * Entries a legacy list carried that never become a rule or a config value: a bare `*`, a
   * value outside the agent-id grammar, a sub-agent id in the standing list. The value itself
   * is never reported (it may be a mis-pasted secret); its sha256 prefix identifies it.
   */
  dropped: Array<{ source_ref: string; reason: DroppedReason; value_sha256: string }>
}

export type DroppedReason = 'bare_wildcard' | 'not_an_agent_id' | 'not_a_role_name' | 'sub_agent_id'

export type ImportDiff = {
  surfaces: { added: string[]; removed: string[]; changed: Array<{ surface: string; from: string; to: string }> }
  project_registry: { from: string; to: string } | null
  freshness_changed: boolean
  acl_rules: { added: string[]; removed: string[]; changed: string[] }
  config: { added: string[]; removed: string[]; changed: string[] }
  projects: { added: string[]; removed: string[]; changed: string[] }
}

/** Env keys the generator reads, per source. Every other key is dropped at read time. */
export const LEGACY_IMPORT_ENV_KEYS = Object.freeze({
  core: Object.freeze(['A2A_AGENT_LAUNCH_ALLOWED_IDS']),
  launcher: Object.freeze(['A2A_LAUNCH_ALLOWED_IDS', 'A2A_LAUNCH_STANDING_AGENT_IDS', 'A2A_LAUNCH_PRESENCE_WAIT_MS']),
  agent: Object.freeze(['A2A_AGENT_ID', 'CODEX_GW_LAUNCH_REQUESTER_ALLOWLIST', 'A2A_LAUNCH_REQUESTER_ALLOWLIST', ...Object.keys(CODEX_STARTUP_SETTINGS)]),
})

export const LAUNCH_TOOL_CODE_DEFAULT = ''
export const LAUNCHER_CREATE_CODE_DEFAULT = ''

const IMPORT_ACTOR = 'legacy-import'
// The agent-id grammar the transport enforces (`isValidAgentId` in the channel), plus one
// trailing `*` for a prefix pattern. A value outside it never becomes a rule subject, so a
// mis-pasted credential cannot ride into the document as an "agent id".
const AGENT_SUBJECT_RE = /^[a-z0-9-]{1,64}$|^[a-z0-9-]{1,63}\*$/
const ROLE_NAME_RE = /^[A-Za-z0-9_.-]{1,64}$/

/** True when `value` is an exact agent id or one `prefix-*` pattern in the agent-id grammar. */
export function isAgentSubject(value: string): boolean {
  return AGENT_SUBJECT_RE.test(value)
}

/** A short, non-reversible handle for a dropped value, so a report never carries the value. */
export function valueHandle(value: string): string {
  return createHash('sha256').update(value).digest('hex').slice(0, 12)
}

/** True when a string has the shape of key or credential material. Never logs the value. */
export function looksLikeSecretMaterial(value: string): boolean {
  return isCredentialMaterial(value)
}

export { ownerRepoUrlParts } from './runtime_config_import_credentials.ts'

/** Apply the shared project repository URL grammar and credential checks. */
export function repoUrlLooksLikeSecretMaterial(value: string): boolean {
  return isCredentialMaterialAtPath(value, '$.projects[0].repo_url', false, 'project-map')
}

/** Parses dotenv text and keeps only `allowedKeys`. Refuses a secret-shaped key or value. */
export function parseEnvSubset(text: string, allowedKeys: readonly string[], sourceRef: string): Record<string, string> {
  const allowed = new Set(allowedKeys)
  const out: Record<string, string> = {}
  for (const [key, value] of parseDotenvEntries(text)) {
    if (!allowed.has(key)) continue
    if (isCredentialMaterial(key, 'key')) throw new RuntimeConfigImportError('secret_key_refused', ['<env-field>'])
    if (looksLikeSecretMaterial(value)) throw new RuntimeConfigImportError('secret_value_refused', ['<env-field>'])
    out[key] = value
  }
  return out
}

/** Shared dotenv syntax for import values and inventory conflict comparison. */
export function* parseDotenvEntries(text: string, strictKeys = false): Generator<[string, string]> {
  for (const rawLine of text.split(/\r?\n/)) {
    const match = /^(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$/.exec(rawLine.trim())
    if (match) yield [match[1], unquote(match[2])]
    else if (strictKeys && rawLine.trim() && !rawLine.trim().startsWith('#') && rawLine.includes('=')) {
      throw new RuntimeConfigImportError('bad_env_key', ['<env-field>'])
    }
  }
}

function unquote(raw: string): string {
  const value = raw.trim()
  const quote = value[0]
  if (quote === '"' || quote === "'") {
    // `KEY="v" # comment`: the value ends at the closing quote; the rest is a comment.
    const close = value.indexOf(quote, 1)
    if (close > 0) return value.slice(1, close)
  }
  return value.replace(/\s+#.*$/, '')
}

export function readEnvSource(path: string, allowedKeys: readonly string[]): EnvSource {
  const sourceRef = basename(path)
  return { source_ref: sourceRef, env: parseEnvSubset(readBoundedImportFile(path), allowedKeys, sourceRef) }
}

/** Reads one agent env file. The agent id comes from `A2A_AGENT_ID`, else the file stem. */
export function readAgentEnvSource(path: string): AgentEnvSource {
  const source = readEnvSource(path, LEGACY_IMPORT_ENV_KEYS.agent)
  const stem = basename(path).replace(/\.env$/, '')
  const agentId = source.env.A2A_AGENT_ID?.trim() || stem
  return { ...source, agent_id: agentId }
}

/** Reads every `*.env` file in a directory, sorted by name. */
export function readAgentEnvDirectory(dir: string): AgentEnvSource[] {
  const names = readImportDirectoryNames(dir)
  boundImportCollection(names.filter(name => name.endsWith('.env')), true)
  return names
    .filter((name) => name.endsWith('.env'))
    .sort()
    .map((name) => readAgentEnvSource(join(dir, name)))
}

export function readAccessPolicy(path: string): { source_ref: string; document: AccessPolicyDocument } {
  const document = parseJsonFile(path)
  if (!document || typeof document !== 'object' || Array.isArray(document)) throw new RuntimeConfigImportError('bad_access_policy_document', [basename(path)])
  if (secretMaterialPaths(document, false, 'access-policy').length || validateNonSecretValue(document, 'value', [], undefined, '$', 'access-policy').length) throw new RuntimeConfigImportError('unsafe_access_policy_document', [basename(path)])
  return { source_ref: basename(path), document: document as AccessPolicyDocument }
}

export function readLegacyImportDocument(path: string): { source_ref: string; document: LegacyImportDocument } {
  const document = parseJsonFile(path) as LegacyImportDocument
  if (document?.schema !== RUNTIME_CONFIG_LEGACY_IMPORT_SCHEMA) throw new RuntimeConfigImportError('bad_legacy_import_schema', [basename(path)])
  if (!Array.isArray(document.config) || !Array.isArray(document.projects) || !Array.isArray(document.acl_rules)) {
    throw new RuntimeConfigImportError('bad_legacy_import_collections', [basename(path)])
  }
  checkLegacyImportDocument(document, { allowMissingSurfaces: true })
  return { source_ref: basename(path), document }
}

const parseJsonFile = readImportJson

/** Splits a comma list the way the consumers do: trimmed, empty entries dropped, first wins. */
export function parseIdList(raw: string | undefined): string[] {
  return [...new Set((raw ?? '').split(',').map((value) => value.trim()).filter(Boolean))]
}

/** Turns a subject or role pattern into a rule id fragment that matches the plane token rule. */
export function slugForRuleId(value: string): string {
  const slug = value.toLowerCase().replaceAll('*', 'star').replace(/[^a-z0-9._-]+/g, '-').replace(/^[^a-z0-9]+/, '')
  return slug || 'empty'
}

type RuleSeed = { subject: string; target: string; source_ref: string }

/**
 * Builds the import document and its report. Throws `RuntimeConfigImportError` when the
 * document would fail plane validation, pins a registered surface implicitly, or carries
 * secret-shaped material.
 */
export function buildLegacyImportDocument(inputs: LegacyImportInputs): { document: LegacyImportDocument; report: ImportReport } {
  boundImportCollection(inputs.agents ?? [], true)
  for (const visit of walkImportValue(inputs)) { void visit }
  if (inputs.project_map) assertImportRows(inputs.project_map.projects, 'projects', false)
  if (inputs.legacy_source) assertImportRows(inputs.legacy_source.document.acl_rules, 'acl_rules')
  const recordedAt = inputs.recorded_at ?? new Date().toISOString()
  const provenance = (reason: string, sourceRef: string): ConfigProvenance => ({ actor_id: IMPORT_ACTOR, reason, source_ref: sourceRef, recorded_at: recordedAt })
  const rules: RuntimeAclRule[] = []
  const config: RuntimeConfigEntry[] = []
  const surfaces: ImportSurfaceReport[] = []
  const widened: ImportReport['widened'] = []
  const missingSources: string[] = []
  const dropped: ImportReport['dropped'] = []
  const drop = (value: string, sourceRef: string, reason: DroppedReason): void => { dropped.push({ source_ref: sourceRef, reason, value_sha256: valueHandle(value) }) }
  // The consumers keep only an exact agent id or one `prefix-*` pattern. A bare `*`, or a value
  // outside the agent-id grammar (which is where a mis-pasted credential would land), never
  // grants there, so it never becomes a rule here either.
  const subjects = (raw: string | undefined, sourceRef: string): string[] => parseIdList(raw).filter((value) => {
    if (isAgentSubject(value)) return true
    drop(value, sourceRef, value === '*' ? 'bare_wildcard' : 'not_an_agent_id')
    return false
  })
  const modeFor = (surface: string): MigrationMode => inputs.modes?.[surface] ?? 'legacy'

  const addSurface = (surface: string, seeds: RuleSeed[], reason: string, extraSources: string[] = []): void => {
    const capability = REGISTERED_RUNTIME_CONFIG_SURFACES[surface]
    const prefix = surface.replace(/[^a-z0-9]+/g, '-')
    const seen = new Set<string>()
    let count = 0
    for (const seed of seeds) {
      const dedupe = `${seed.subject}\u0000${seed.target}`
      if (seen.has(dedupe)) continue
      seen.add(dedupe)
      rules.push({
        rule_id: `${prefix}.${slugForRuleId(seed.subject)}${seed.target === 'agent:*' ? '' : `.${slugForRuleId(seed.target)}`}`.slice(0, 128),
        subject_pattern: seed.subject,
        target_pattern: seed.target,
        capability_pattern: capability,
        effect: 'allow',
        provenance: provenance(reason, seed.source_ref),
      })
      count++
    }
    surfaces.push({ surface, capability, mode: modeFor(surface), rule_count: count, sources: [...new Set([...seeds.map((seed) => seed.source_ref), ...extraSources])].sort() })
  }

  // Surface 1: write. The reviewed document is the source of record; copy its rules verbatim.
  if (inputs.legacy_source) {
    for (const rule of inputs.legacy_source.document.acl_rules) {
      rules.push({ ...rule, provenance: { ...rule.provenance, source_ref: rule.provenance.source_ref ?? inputs.legacy_source.source_ref } })
    }
    const writeRules = inputs.legacy_source.document.acl_rules.filter((rule) => rule.capability_pattern === REGISTERED_RUNTIME_CONFIG_SURFACES['codex-gateway.write'])
    surfaces.push({ surface: 'codex-gateway.write', capability: REGISTERED_RUNTIME_CONFIG_SURFACES['codex-gateway.write'], mode: modeFor('codex-gateway.write'), rule_count: writeRules.length, sources: [inputs.legacy_source.source_ref] })
  } else {
    missingSources.push('legacy_source')
    surfaces.push({ surface: 'codex-gateway.write', capability: REGISTERED_RUNTIME_CONFIG_SURFACES['codex-gateway.write'], mode: modeFor('codex-gateway.write'), rule_count: 0, sources: [] })
  }

  // Surface 2: launch request. The gateway unions its code default with two env lists on every
  // agent; the plane has no per-gateway target, so each subject becomes one fleet-wide rule.
  const requesterSeeds: RuleSeed[] = []
  const defaultPatterns = inputs.code_defaults ? subjects(inputs.code_defaults.launch_requesters.join(','), inputs.code_defaults.source_ref) : []
  for (const subject of defaultPatterns) requesterSeeds.push({ subject, target: 'agent:*', source_ref: inputs.code_defaults!.source_ref })
  // A subject is widened when no built-in default pattern covers it (the one matcher: an exact
  // id or a `prefix-*`), because the fleet-wide rule then grants more than the default did.
  const widenedSources = new Map<string, Set<string>>()
  for (const agent of inputs.agents ?? []) {
    for (const key of ['CODEX_GW_LAUNCH_REQUESTER_ALLOWLIST', 'A2A_LAUNCH_REQUESTER_ALLOWLIST'] as const) {
      const sourceRef = `${agent.source_ref}:${key}`
      for (const subject of subjects(agent.env[key], sourceRef)) {
        if (!defaultPatterns.some((pattern) => subjectPatternMatches(subject, pattern))) {
          if (!widenedSources.has(subject)) widenedSources.set(subject, new Set())
          widenedSources.get(subject)!.add(sourceRef)
        }
        requesterSeeds.push({ subject, target: 'agent:*', source_ref: sourceRef })
      }
    }
  }
  for (const [subject, sources] of [...widenedSources.entries()].sort(([a], [b]) => a.localeCompare(b))) {
    widened.push({ subject, capability: REGISTERED_RUNTIME_CONFIG_SURFACES['codex-gateway.launch-request'], sources: [...sources].sort() })
  }
  if (!inputs.agents?.length && !inputs.code_defaults) missingSources.push('agents')
  addSurface('codex-gateway.launch-request', requesterSeeds, 'Legacy launch requester allowlist.')

  // Surface 3: core launch tool. One env list on the core; the code default applies when unset.
  const launchToolRaw = inputs.core?.env.A2A_AGENT_LAUNCH_ALLOWED_IDS
  const launchToolRef = inputs.core ? `${inputs.core.source_ref}:A2A_AGENT_LAUNCH_ALLOWED_IDS` : 'code-default:A2A_AGENT_LAUNCH_ALLOWED_IDS'
  if (!inputs.core) missingSources.push('core')
  addSurface('a2a-core.launch-tool', subjects(launchToolRaw ?? LAUNCH_TOOL_CODE_DEFAULT, launchToolRef).map((subject) => ({ subject, target: 'agent:*', source_ref: launchToolRef })), 'Legacy core launch tool allowlist.')

  // Surface 4: launcher create. The access policy creators win; the env list is the fallback.
  // The launcher falls back to the env list only when the policy has NO creators entry at
  // all (`launchCreatorAuthorized`). A present list with an empty or malformed entry is not a
  // fallback there: the bad entry matches nobody. The same rule here, so an `[""]` policy
  // yields an empty surface (reported) rather than the wider env list.
  const rawCreators = inputs.access_policy?.document.launcher?.allowed_creators
  const policyCreators = Array.isArray(rawCreators) ? rawCreators.filter((value): value is string => typeof value === 'string') : []
  const policyRef = `${inputs.access_policy?.source_ref ?? 'access-policy'}:launcher.allowed_creators`
  let creatorSeeds: RuleSeed[]
  if (policyCreators.length) {
    creatorSeeds = policyCreators.filter((value) => {
      if (isAgentSubject(value)) return true
      drop(value, policyRef, value === '*' ? 'bare_wildcard' : 'not_an_agent_id')
      return false
    }).map((subject) => ({ subject, target: 'agent:*', source_ref: policyRef }))
  } else {
    const creatorsRef = inputs.launcher ? `${inputs.launcher.source_ref}:A2A_LAUNCH_ALLOWED_IDS` : 'code-default:A2A_LAUNCH_ALLOWED_IDS'
    creatorSeeds = subjects(inputs.launcher?.env.A2A_LAUNCH_ALLOWED_IDS ?? LAUNCHER_CREATE_CODE_DEFAULT, creatorsRef).map((subject) => ({ subject, target: 'agent:*', source_ref: creatorsRef }))
  }
  if (!inputs.launcher) missingSources.push('launcher')
  addSurface('launcher.create', creatorSeeds, 'Legacy launcher creator allowlist.')

  // Surface 5: agent roles. One rule per (agent, role) from the access policy.
  const roleSeeds: RuleSeed[] = []
  for (const [agentId, roles] of Object.entries(inputs.access_policy?.document.agent_roles ?? {})) {
    if (!Array.isArray(roles)) continue
    const roleRef = `${inputs.access_policy!.source_ref}:agent_roles`
    if (!isAgentSubject(agentId)) { drop(agentId, roleRef, agentId === '*' ? 'bare_wildcard' : 'not_an_agent_id'); continue }
    for (const role of roles) {
      if (typeof role !== 'string') continue
      if (!ROLE_NAME_RE.test(role)) { drop(role, roleRef, 'not_a_role_name'); continue }
      roleSeeds.push({ subject: agentId, target: role, source_ref: roleRef })
    }
  }
  if (!inputs.access_policy) missingSources.push('access_policy')
  addSurface(ACCESS_POLICY_ROLES_SURFACE, roleSeeds, 'Legacy access policy role grant.')

  if (inputs.access_policy?.document.roles) config.push({ entry_id: 'access-policy-roles', key: ROLE_SCOPES_KEY,
    value: inputs.access_policy.document.roles, provenance: provenance('Legacy role scope bundles.', inputs.access_policy.source_ref) })
  if (inputs.access_policy?.document.launcher) config.push({ entry_id: 'access-policy-launcher', key: LAUNCHER_POLICY_KEY,
    value: inputs.access_policy.document.launcher, provenance: provenance('Legacy launcher custody.', inputs.access_policy.source_ref) })
  for (const surface of [ROLE_SCOPES_SURFACE, STANDING_SURFACE]) surfaces.push({ surface,
    capability: REGISTERED_RUNTIME_CONFIG_SURFACES[surface]!, mode: modeFor(surface), rule_count: 0, sources: [] })

  const startupSources: string[] = []
  for (const agent of inputs.agents ?? []) {
    for (const key of Object.keys(CODEX_STARTUP_SETTINGS)) {
      const value = agent.env[key]
      if (value === undefined) continue
      if (!validateCodexStartupSetting(key, value)) throw new RuntimeConfigImportError('bad_agent_startup_setting', [key])
      const configKey = codexStartupKey(agent.agent_id, key)
      config.push({ entry_id: `startup.${valueHandle(configKey)}`, key: configKey, value,
        subject_pattern: agent.agent_id, target_pattern: `agent:${agent.agent_id}`,
        provenance: provenance('Reviewed per-agent startup setting.', `${agent.source_ref}:${key}`) })
      startupSources.push(agent.source_ref)
    }
  }
  surfaces.push({ surface: CODEX_STARTUP_SURFACE, capability: REGISTERED_RUNTIME_CONFIG_SURFACES[CODEX_STARTUP_SURFACE]!,
    mode: modeFor(CODEX_STARTUP_SURFACE), rule_count: config.filter(entry => entry.key.startsWith('agent.')).length,
    sources: [...new Set(startupSources)].sort() })

  // Config entries the launcher reads or will read.
  const standingRaw = inputs.launcher?.env.A2A_LAUNCH_STANDING_AGENT_IDS
  if (standingRaw !== undefined) {
    // The launcher's own parser: `none` means no standing peer, an id must match its grammar,
    // and a sub-agent id is rejected. An EMPTY value means "use the contract default" to the
    // launcher, which is an accident this generator cannot resolve; it is refused so the
    // operator states `none` or a list.
    const standingRef = `${inputs.launcher!.source_ref}:A2A_LAUNCH_STANDING_AGENT_IDS`
    const standing = resolveStandingAgentIds(standingRaw)
    if (standing.source === 'default') throw new RuntimeConfigImportError('standing_agent_ids_empty', [standingRef])
    for (const value of standing.rejected) drop(value, standingRef, 'not_an_agent_id')
    for (const value of standing.subAgentRejected) drop(value, standingRef, 'sub_agent_id')
    config.push({ entry_id: 'launcher-standing-agent-ids', key: 'launcher.standing_agent_ids', value: [...standing.ids].sort(), provenance: provenance('Legacy standing agent ids.', standingRef) })
  }
  const presenceRaw = inputs.launcher?.env.A2A_LAUNCH_PRESENCE_WAIT_MS
  if (presenceRaw !== undefined) {
    const value = Number(presenceRaw)
    if (!Number.isInteger(value) || value < 0) throw new RuntimeConfigImportError('bad_presence_wait_ms', [`${inputs.launcher!.source_ref}:A2A_LAUNCH_PRESENCE_WAIT_MS`])
    config.push({ entry_id: 'launcher-presence-wait-ms', key: 'launcher.presence_wait_ms', value, provenance: provenance('Legacy launcher presence wait.', `${inputs.launcher!.source_ref}:A2A_LAUNCH_PRESENCE_WAIT_MS`) })
  }

  const migrationSurfaces: Record<string, MigrationMode> = {}
  for (const surface of Object.keys(REGISTERED_RUNTIME_CONFIG_SURFACES)) migrationSurfaces[surface] = modeFor(surface)
  for (const surface of Object.keys(inputs.modes ?? {})) {
    if (!(surface in REGISTERED_RUNTIME_CONFIG_SURFACES)) throw new RuntimeConfigImportError('unknown_surface', ['<surface-key>'])
  }
  const document: LegacyImportDocument = {
    schema: RUNTIME_CONFIG_LEGACY_IMPORT_SCHEMA,
    freshness: { ...inputs.freshness },
    migration: { project_registry: inputs.project_registry_mode ?? 'legacy', surfaces: sortRecord(migrationSurfaces) },
    config: config.sort((a, b) => a.entry_id.localeCompare(b.entry_id)),
    projects: (inputs.project_map?.projects ?? []).map((project) => ({ ...project, provenance: provenance('Legacy taskboard project repository map.', inputs.project_map!.source_ref) }))
      .sort((a, b) => a.project_id.localeCompare(b.project_id)),
    acl_rules: rules.sort((a, b) => a.rule_id.localeCompare(b.rule_id)),
  }
  assertImportDocument(document, inputs.deployment_id)
  const report: ImportReport = {
    deployment_id: inputs.deployment_id,
    surfaces: surfaces.sort((a, b) => a.surface.localeCompare(b.surface)),
    config_entries: document.config.map((entry) => entry.key),
    widened,
    empty_surfaces: surfaces.filter((surface) => surface.rule_count === 0).map((surface) => surface.surface).sort(),
    missing_sources: missingSources.sort(),
    dropped,
  }
  return { document, report }
}

/** Reads a reviewed project map. The source file contains no credentials. */
export function readProjectMap(path: string): NonNullable<LegacyImportInputs['project_map']> {
  const document = parseJsonFile(path) as { projects?: unknown }
  if (!document || !Array.isArray(document.projects)) throw new RuntimeConfigImportError('bad_project_map', [basename(path)])
  if (secretMaterialPaths(document, false, 'project-map').length || validateNonSecretValue(document, 'value', [], undefined, '$', 'project-map').length) throw new RuntimeConfigImportError('unsafe_project_map', [basename(path)])
  assertImportRows(document.projects, 'projects', false)
  return { source_ref: basename(path), projects: document.projects as Array<Omit<RuntimeProject, 'provenance'>> }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === 'object' && !Array.isArray(value)
}

function knownFields(value: unknown, fields: readonly string[]): void {
  if (!isRecord(value)) throw new RuntimeConfigImportError('bad_import_shape')
  const allowed = new Set(fields)
  Object.keys(value).forEach((key, index) => {
    if (!allowed.has(key)) throw new RuntimeConfigImportError('unknown_import_field', [`<key#${index}>`])
  })
}

const PROVENANCE_FIELDS = ['actor_id', 'reason', 'source_ref', 'recorded_at']
const VALIDITY_FIELDS = ['valid_from', 'valid_until']
const CONFIG_FIELDS = ['entry_id', 'key', 'value', 'subject_pattern', 'target_pattern', 'provenance', ...VALIDITY_FIELDS]
const PROJECT_FIELDS = ['project_id', 'external_id', 'name', 'repo_url', 'base_ref', 'workspace_selector', 'policy_ref', 'role_access', 'enabled', 'provenance', ...VALIDITY_FIELDS]
const ACL_FIELDS = ['rule_id', 'subject_pattern', 'target_pattern', 'capability_pattern', 'effect', 'provenance', ...VALIDITY_FIELDS]

const REQUIRED_ROW_STRINGS = {
  config: ['entry_id', 'key'],
  projects: ['project_id', 'name', 'repo_url', 'base_ref', 'workspace_selector', 'policy_ref'],
  acl_rules: ['rule_id', 'subject_pattern', 'target_pattern', 'capability_pattern', 'effect'],
} as const

/** Check row and field types before sorting or invoking the snapshot validator. */
function assertImportRows(rows: unknown, kind: keyof typeof REQUIRED_ROW_STRINGS, provenance = true): void {
  if (!Array.isArray(rows)) throw new RuntimeConfigImportError('bad_import_row')
  boundImportCollection(rows)
  for (const row of rows) {
    if (!isRecord(row) || REQUIRED_ROW_STRINGS[kind].some(field => typeof row[field] !== 'string')) throw new RuntimeConfigImportError('bad_import_row')
    for (const field of [...VALIDITY_FIELDS, ...(kind === 'config' ? ['subject_pattern', 'target_pattern'] : [])]) {
      if (field in row && typeof row[field] !== 'string') throw new RuntimeConfigImportError('bad_import_row')
    }
    if (kind === 'config' && !Object.hasOwn(row, 'value')) throw new RuntimeConfigImportError('bad_import_row')
    if (kind === 'projects' && (typeof row.enabled !== 'boolean' || !Array.isArray(row.role_access)
      || row.role_access.some(role => typeof role !== 'string') || 'external_id' in row && typeof row.external_id !== 'number')) {
      throw new RuntimeConfigImportError('bad_import_row')
    }
    if (provenance) {
      const source = row.provenance
      if (!isRecord(source) || ['actor_id', 'reason', 'recorded_at'].some(field => typeof source[field] !== 'string')
        || 'source_ref' in source && typeof source.source_ref !== 'string') {
        throw new RuntimeConfigImportError('bad_import_row')
      }
    }
  }
}

/** Close the document schema; only config values may contain arbitrary non-secret JSON. */
function assertClosedImportSchema(document: LegacyImportDocument): void {
  knownFields(document, ['schema', 'freshness', 'migration', 'config', 'projects', 'acl_rules'])
  knownFields(document.freshness, ['authorization_stale_after_ms', 'configuration_stale_after_ms'])
  knownFields(document.migration, ['project_registry', 'surfaces'])
  knownFields(document.migration.surfaces, Object.keys(REGISTERED_RUNTIME_CONFIG_SURFACES))
  for (const [rows, fields] of [[document.config, CONFIG_FIELDS], [document.projects, PROJECT_FIELDS], [document.acl_rules, ACL_FIELDS]] as const) {
    for (const row of rows) {
      knownFields(row, fields)
      knownFields(row.provenance, PROVENANCE_FIELDS)
      if (row.provenance.source_ref !== undefined && !/^[A-Za-z0-9][A-Za-z0-9._:/-]{0,191}$/.test(row.provenance.source_ref)) {
        throw new RuntimeConfigImportError('bad_import_source_ref')
      }
    }
  }
}

/**
 * Validates a document the way the plane validates a snapshot, then refuses a missing surface
 * pin and any secret-shaped string. The deployment id is validated with the same token rule.
 */
export function assertImportDocument(document: LegacyImportDocument, deploymentId: string, options: { allowMissingSurfaces?: boolean } = {}): void {
  for (const visit of walkImportValue(document)) {
    if (isImportRepoUrlPath(visit.logicalPath) && typeof visit.value === 'string' && !ownerRepoUrlParts(visit.value)) {
      throw new RuntimeConfigImportError('bad_project_repo_url')
    }
  }
  // Apply the structural text rule before attempting any credential decoding.
  for (const visit of walkImportValue(document)) {
    if (typeof visit.value === 'string' && isImportFreeTextPath(visit.logicalPath) && isUnsafeImportFreeText(visit.value)
      && isCredentialMaterialAtPath(visit.value, visit.logicalPath, false, 'import-document', visit.configKey)) {
      throw new RuntimeConfigImportError('secret_material_refused', [visit.path])
    }
  }
  const secretPaths = secretMaterialPaths(document, false, 'import-document')
  if (secretPaths.length) throw new RuntimeConfigImportError('secret_material_refused', secretPaths)
  assertImportRows(document.config, 'config')
  assertImportRows(document.projects, 'projects')
  assertImportRows(document.acl_rules, 'acl_rules')
  assertClosedImportSchema(document)
  const snapshot: RuntimeConfigSnapshot = {
    schema: RUNTIME_CONFIG_SNAPSHOT_SCHEMA,
    deployment_id: deploymentId,
    revision: 1,
    parent_revision: null,
    committed_at: new Date(0).toISOString(),
    publication: { actor_id: IMPORT_ACTOR, reason: 'Generated legacy import document.', request_id: '00000000-0000-4000-8000-000000000000', artifact_digests: {} },
    config: document.config,
    projects: document.projects,
    acl_rules: document.acl_rules,
    freshness: document.freshness,
    migration: document.migration,
  }
  const errors = validateRuntimeConfigPublication(snapshot)
  // Validation paths can contain untrusted object keys. Report error classes only.
  if (errors.length) throw new RuntimeConfigImportError('import_document_invalid', [...new Set(errors.map((error) => error.split(':')[0]))].sort())
  const missing = missingRegisteredSurfaces(document.migration?.surfaces)
  if (missing.length && !options.allowMissingSurfaces) throw new RuntimeConfigImportError('import_document_missing_surfaces', missing)
}

/** JSON paths of every string in `value` that looks like secret material. Values never leave. */
export function secretMaterialPaths(value: unknown, generatedReport = false, documentKind: ImportDocumentKind = 'other'): string[] {
  const paths: string[] = []
  for (const visit of walkImportValue(value)) {
    const secretKey = visit.key !== undefined && isCredentialKeyAtPath(visit.key, visit.logicalPath)
    const secretValue = typeof visit.value === 'string' && isCredentialMaterialAtPath(visit.value, visit.logicalPath, generatedReport, documentKind, visit.configKey)
    if ((secretKey || secretValue) && paths.length < MAX_IMPORT_ERRORS) paths.push(visit.path)
  }
  return paths
}

/**
 * Checks a document the CLI is about to import. A surface absent from a trusted snapshot
 * denies, so a document that pins only some registered surfaces is refused unless the caller
 * states that a partial draft is intended.
 */
export function checkLegacyImportDocument(document: unknown, options: { allowMissingSurfaces?: boolean; deploymentId?: string } = {}): LegacyImportDocument {
  const candidate = document as LegacyImportDocument
  if (!candidate || typeof candidate !== 'object' || !Array.isArray(candidate.config) || !Array.isArray(candidate.projects) || !Array.isArray(candidate.acl_rules)) {
    throw new RuntimeConfigImportError('bad_legacy_import_document')
  }
  if (candidate.schema !== RUNTIME_CONFIG_LEGACY_IMPORT_SCHEMA) throw new RuntimeConfigImportError('bad_legacy_import_schema')
  const missing = missingRegisteredSurfaces(candidate.migration?.surfaces)
  if (missing.length && !options.allowMissingSurfaces) throw new RuntimeConfigApplicationDiagnostic('legacy_import_missing_surfaces', missing.join(','))
  assertImportDocument(candidate, options.deploymentId ?? 'validation', options)
  return candidate
}

/** Compares two documents by stable id. `recorded_at` never counts as a change. */
export function diffLegacyImportDocuments(before: LegacyImportDocument | null, after: LegacyImportDocument): ImportDiff {
  const surfaceDiff = diffRecords(before?.migration?.surfaces ?? {}, after.migration.surfaces)
  const beforeRegistry = before?.migration?.project_registry
  return {
    surfaces: {
      added: surfaceDiff.added,
      removed: surfaceDiff.removed,
      changed: surfaceDiff.changed.map((surface) => ({ surface, from: String(before!.migration.surfaces[surface]), to: String(after.migration.surfaces[surface]) })),
    },
    project_registry: beforeRegistry === after.migration.project_registry ? null : { from: String(beforeRegistry ?? 'absent'), to: after.migration.project_registry },
    freshness_changed: canonical(before?.freshness ?? null) !== canonical(after.freshness),
    acl_rules: diffById(before?.acl_rules ?? [], after.acl_rules, (rule) => rule.rule_id),
    config: diffById(before?.config ?? [], after.config, (entry) => entry.entry_id),
    projects: diffById(before?.projects ?? [], after.projects, (project) => project.project_id),
  }
}

export function importDiffIsEmpty(diff: ImportDiff): boolean {
  return !diff.surfaces.added.length && !diff.surfaces.removed.length && !diff.surfaces.changed.length && !diff.project_registry && !diff.freshness_changed
    && ['acl_rules', 'config', 'projects'].every((key) => { const part = diff[key as 'acl_rules' | 'config' | 'projects']; return !part.added.length && !part.removed.length && !part.changed.length })
}

function diffById<T extends { provenance?: ConfigProvenance }>(before: T[], after: T[], idOf: (item: T) => string): { added: string[]; removed: string[]; changed: string[] } {
  const beforeMap = new Map(before.map((item) => [idOf(item), item]))
  const afterMap = new Map(after.map((item) => [idOf(item), item]))
  const added = [...afterMap.keys()].filter((id) => !beforeMap.has(id)).sort()
  const removed = [...beforeMap.keys()].filter((id) => !afterMap.has(id)).sort()
  const changed = [...afterMap.keys()].filter((id) => beforeMap.has(id) && canonical(withoutRecordedAt(beforeMap.get(id))) !== canonical(withoutRecordedAt(afterMap.get(id)))).sort()
  return { added, removed, changed }
}

function diffRecords(before: Record<string, unknown>, after: Record<string, unknown>): { added: string[]; removed: string[]; changed: string[] } {
  return {
    added: Object.keys(after).filter((key) => !(key in before)).sort(),
    removed: Object.keys(before).filter((key) => !(key in after)).sort(),
    changed: Object.keys(after).filter((key) => key in before && before[key] !== after[key]).sort(),
  }
}

function withoutRecordedAt(item: unknown): unknown {
  if (!item || typeof item !== 'object') return item
  const { provenance, ...rest } = item as { provenance?: ConfigProvenance }
  if (!provenance) return rest
  const { recorded_at: _recordedAt, ...keep } = provenance
  return { ...rest, provenance: keep }
}

function canonical(value: unknown): string {
  return JSON.stringify(sortDeep(value))
}

function sortDeep(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sortDeep)
  if (value && typeof value === 'object') return sortRecord(Object.fromEntries(Object.entries(value as Record<string, unknown>).map(([key, item]) => [key, sortDeep(item)])))
  return value
}

function sortRecord<T>(record: Record<string, T>): Record<string, T> {
  return Object.fromEntries(Object.entries(record).sort(([a], [b]) => a.localeCompare(b)))
}

export { ACCESS_POLICY_ROLE_CAPABILITY }
