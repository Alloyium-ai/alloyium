import { lifecycleEvidenceSchema } from '../companion/companion_evidence_config.ts'
import { subjectIdentityAllowed, supportedPmNamespace } from '../agents/pm_identity.ts'
import { sourceAuthorityDeadline, type VerifiedSourceObservation } from './runtime_config_source_observation.ts'
import { isPublicLocalReference } from './public_local_paths.ts'
import {isVoicePolicyDocument,isVoiceReference,voicePolicyFields,voicePolicyRoot} from '../realtime/operator_voice_plane.ts'
import {VOICE_POLICY_KEY} from '../realtime/operator_voice_config.ts'
import { createHash } from 'node:crypto'
import { basename } from 'node:path'
import { type ImportDocumentKind, isCredentialKeyAtPath, isCredentialMaterial, isCredentialMaterialAtPath, isImportIdentifierValue, isImportRepoUrlPath, isImportFreeTextPath, isStandingAgentConfigIdentifier, isScopedWorkflowRepoIdentifier, isScopedWorkflowSourceIdentifier, startupCwdConfigPathParts, roleScopeConfigParts, runtimeConfigErrorCode } from './runtime_config_import_credentials.ts'
import { walkImportValue } from './runtime_config_import_walk.ts'
import { codexWorkerCapacityLimitSchema } from '../workers/worker_runtime_config.ts'
import { isFullGitCommit, isSignedWorkflowBase } from '../agents/git_commit.ts'

export const RUNTIME_CONFIG_SNAPSHOT_SCHEMA = 'alloyium.runtime-config.v1' as const

// Runtime document protocol key, not an operational default.
export const CODEX_BUDGET_MAX_PCT_CONFIG_KEY = 'codex-gateway.budget_max_pct'
export const CODEX_MAX_ACTIVE_CONFIG_KEY = 'codex-gateway.max_active'
export const CODEX_MAX_QUEUE_CONFIG_KEY = 'codex-gateway.max_queue'
const CODEX_WORKER_CAPACITY_CONFIG_KEYS: ReadonlySet<string> = new Set([CODEX_MAX_ACTIVE_CONFIG_KEY, CODEX_MAX_QUEUE_CONFIG_KEY])

/** Admin writes accept only the capacity values that the gateway applies. */
export function validCodexWorkerCapacity(key: string, value: unknown): boolean {
  return !CODEX_WORKER_CAPACITY_CONFIG_KEYS.has(key) || codexWorkerCapacityLimitSchema.safeParse(value).success
}

/** Validate a percentage ceiling; no runtime default substitutes for missing policy. */
export function parseCodexBudgetMaxPct(value: unknown): number | null {
  // Zero and 100 are mathematical percentage bounds, not tunable fleet limits.
  return typeof value === 'number' && Number.isFinite(value) && value > 0 && value <= 100 ? value : null
}

export type MigrationMode = 'legacy' | 'shadow' | 'intersection' | 'store'
export type AclEffect = 'allow' | 'deny'

/**
 * Spec 6.2 surface 5 and spec 6.3 (ticket 11688, epic 10182 FR-R2): one role grant is one
 * `acl_rule` with capability `access-policy.role`, target = the role name, and subject = an
 * agent id or one explicit `prefix-*`. Role grants and scope bundles have separate migration surfaces. The legacy policy
 * provides migration inputs; store mode reads the signed projection for each request. `valid_pattern` already accepts a trailing `*`, so no schema change was needed.
 */
export const ACCESS_POLICY_ROLES_SURFACE = 'access-policy.agent-roles'
export const ACCESS_POLICY_ROLE_CAPABILITY = 'access-policy.role'

/**
 * Every surface a consumer registers, with the capability it authorizes. A surface that is
 * absent from a trusted snapshot denies (see `RuntimeConfigResolver.authorize`), so an
 * administrative document must pin each of these explicitly. `missingRegisteredSurfaces`
 * is the one check the CLI and the import generator use to refuse a partial pin set.
 */
export const REGISTERED_RUNTIME_CONFIG_SURFACES: Readonly<Record<string, string>> = Object.freeze({
  'codex-gateway.write': 'codex.job.write',
  'codex-gateway.launch-request': 'agent.launch.request',
  'codex-gateway.startup': 'agent.config.startup',
  'a2a-core.launch-tool': 'agent.launch.tool',
  'launcher.create': 'agent.launch.create',
  [ACCESS_POLICY_ROLES_SURFACE]: ACCESS_POLICY_ROLE_CAPABILITY,
  'access-policy.role-scopes': 'access-policy.scopes.read',
  // Review #831 SA-4: custody contracts (access_policy_config.ts runtimeCustody). An absent pin denies every repository scope.
  'access-policy.custody': 'access-policy.custody.read',
  'launcher.standing': 'agent.standing.read',
  'pm.contract': 'pm.contract.read',
  'pm.merge-gate': 'pm.merge-gate.read',
})

export type RuntimeConfigApplicationDiagnosticCode =
  | 'runtime_config_migration_out_of_order'
  | 'runtime_config_migration_not_recorded'
  | 'runtime_config_migration_file_name_invalid'
  | 'revision_missing_surfaces'
  | 'rollback_missing_surfaces'
  | 'legacy_import_missing_surfaces'

/** An application failure with a bounded detail, constructed only at trusted failure sites. */
export class RuntimeConfigApplicationDiagnostic extends Error {
  constructor(readonly code: RuntimeConfigApplicationDiagnosticCode, readonly detail: string) {
    const migrationId = /^\d{10}_[a-z0-9_]{1,240}$/
    let valid: boolean
    switch (code) {
      case 'runtime_config_migration_out_of_order': {
        const [id, later, ...extra] = detail.split(':after:')
        valid = extra.length === 0 && migrationId.test(id)
          && (later === '<unknown migration>' || migrationId.test(later ?? ''))
        break
      }
      case 'runtime_config_migration_not_recorded':
        valid = migrationId.test(detail)
        break
      case 'runtime_config_migration_file_name_invalid':
        valid = /^[a-zA-Z0-9_.-]{1,255}$/.test(detail)
        break
      case 'revision_missing_surfaces':
      case 'rollback_missing_surfaces':
      case 'legacy_import_missing_surfaces':
        valid = detail.length > 0 && detail.length <= 2048
          && detail.split(',').every(surface => Object.hasOwn(REGISTERED_RUNTIME_CONFIG_SURFACES, surface))
        break
      default:
        valid = false
    }
    if (!valid) throw new Error('runtime_config_failed')
    super(`${code}:${detail}`)
    this.name = 'RuntimeConfigApplicationDiagnostic'
    // Bun can capture a bare Error header for a subclass thrown through native
    // SQL promises. Materialize the validated application detail in the stack;
    // never copy a driver message or a cause into this trusted diagnostic.
    const frames = typeof this.stack === 'string' ? this.stack.split('\n').slice(1).join('\n') : ''
    this.stack = `${this.name}: ${this.message}${frames ? `\n${frames}` : ''}`
  }
}

/** Registered surface ids that `surfaces` does not pin to a migration mode, sorted. */
export function missingRegisteredSurfaces(surfaces: Readonly<Record<string, unknown>> | null | undefined): string[] {
  return Object.keys(REGISTERED_RUNTIME_CONFIG_SURFACES)
    .filter((surface) => !isMigrationMode(surfaces?.[surface]))
    .sort()
}

const ROLE_NAME_RE = /^[A-Za-z0-9_.-]{1,64}$/

export type ConfigProvenance = {
  actor_id: string
  reason: string
  source_ref?: string
  recorded_at: string
}

export type RuntimeConfigEntry = {
  entry_id: string
  key: string
  value: unknown
  subject_pattern?: string
  target_pattern?: string
  valid_from?: string
  valid_until?: string
  provenance: ConfigProvenance
}

export type RuntimeProject = {
  project_id: string
  external_id?: number
  name: string
  repo_url: string
  base_ref: string
  workspace_selector: string
  policy_ref: string
  role_access: string[]
  enabled: boolean
  valid_from?: string
  valid_until?: string
  provenance: ConfigProvenance
}

export type RuntimeAclRule = {
  rule_id: string
  subject_pattern: string
  target_pattern: string
  capability_pattern: string
  effect: AclEffect
  valid_from?: string
  valid_until?: string
  provenance: ConfigProvenance
}

export type RuntimeConfigSnapshot = {
  schema: typeof RUNTIME_CONFIG_SNAPSHOT_SCHEMA
  deployment_id: string
  revision: number
  parent_revision: number | null
  rollback_of_revision?: number
  committed_at: string
  publication: {
    actor_id: string
    reason: string
    request_id: string
    source_release?: string
    source_commit?: string
    artifact_digests: Record<string, string>
  }
  config: RuntimeConfigEntry[]
  projects: RuntimeProject[]
  acl_rules: RuntimeAclRule[]
  freshness: {
    authorization_stale_after_ms: number
    configuration_stale_after_ms: number
  }
  migration: {
    surfaces: Record<string, MigrationMode>
    project_registry: MigrationMode
  }
}

export type ProjectionTelemetry = {
  db_revision: number | null
  projection_revision: number | null
  effective_revision: number | null
  stale: boolean
  fallback: boolean
  source: 'redis' | 'last-known-good' | 'legacy-fallback' | 'store-unavailable'
  propagation_latency_ms: number | null
  projection_sha256: string | null
  stale_age_ms: number | null
}

export type ProjectionReadResult =
  | { ok: true; snapshot: RuntimeConfigSnapshot; telemetry: ProjectionTelemetry; live_source?: VerifiedSourceObservation }
  | { ok: false; reason: 'no_projection' | 'redis_unavailable' | 'projection_invalid' | 'projection_stale' | 'projection_rollback'; telemetry: ProjectionTelemetry }

export type ProjectionReadOptions = { purpose?: 'authorization' | 'configuration'; surface?: string; project_registry?: boolean; signal?: AbortSignal; deadlineRequired?: true; requireLiveSource?: true }

export interface RuntimeConfigProvider {
  capture?(nowMs?: number): Promise<RuntimeConfigProvider>
  read(options?: ProjectionReadOptions): Promise<ProjectionReadResult>
}

const REQUESTER_BRAND: unique symbol = Symbol('alloyium.authenticated-requester')

export type AuthenticatedRequester = {
  readonly subject_id: string
  readonly transport_sender: string
  readonly relay_chain: readonly string[]
  readonly roles: readonly string[]
  readonly [REQUESTER_BRAND]: true
}

export type VerifiedRequesterInput = {
  transport_sender: string
  verified_original_requester?: string
  verified_relay_chain?: string[]
  verified_roles?: string[]
}

const TOKEN_RE = /^[a-z0-9][a-z0-9._-]{0,127}$/
const KEY_RE = /^[a-z0-9][a-z0-9._/-]{0,191}$/
const SAFE_REF_RE = /^[A-Za-z0-9][A-Za-z0-9._/:@+-]{0,511}$/

/**
 * Create the policy subject from identity data that the transport already verified.
 * Callers must never pass body fields into this function as verified identity data.
 */
export function bindVerifiedRequester(input: VerifiedRequesterInput): AuthenticatedRequester {
  const sender = normalizeToken(input.transport_sender, 'transport_sender')
  const suppliedChain = input.verified_relay_chain?.map((id) => normalizeToken(id, 'relay_chain'))
  const original = input.verified_original_requester
    ? normalizeToken(input.verified_original_requester, 'verified_original_requester')
    : undefined
  const chain = suppliedChain?.length ? suppliedChain : [sender]
  if (chain.at(-1) !== sender) throw new Error('requester_binding_transport_mismatch')
  if (new Set(chain).size !== chain.length) throw new Error('requester_binding_cycle')
  if (original && chain[0] !== original) throw new Error('requester_binding_origin_mismatch')
  if (!original && chain.length !== 1) throw new Error('requester_binding_origin_missing')
  const roles = [...new Set((input.verified_roles ?? []).map((role) => normalizeToken(role, 'role')))].sort()
  return Object.freeze({
    subject_id: original ?? sender,
    transport_sender: sender,
    relay_chain: Object.freeze([...chain]),
    roles: Object.freeze(roles),
    [REQUESTER_BRAND]: true as const,
  })
}

export function bindDirectRequester(transportSender: string, verifiedRoles: string[] = []): AuthenticatedRequester {
  return bindVerifiedRequester({ transport_sender: transportSender, verified_roles: verifiedRoles })
}

export function isAuthenticatedRequester(value: unknown): value is AuthenticatedRequester {
  return !!value && typeof value === 'object' && (value as AuthenticatedRequester)[REQUESTER_BRAND] === true
}

export type AclDecision = {
  allowed: boolean
  reason: 'allow' | 'deny' | 'no-match' | 'invalid-requester'
  rule_id: string | null
  effect: AclEffect | null
  wildcard_match: boolean
  subject: string | null
  capability: string
  target: string
}

export type RuntimeAuthorizationDecision = AclDecision & ProjectionTelemetry & {
  surface: string
  migration_mode: MigrationMode | 'legacy-fallback'
  legacy_allowed: boolean | null
  shadow_mismatch: boolean
}

export type RuntimeConfigResolution = ProjectionTelemetry & {
  found: boolean
  key: string
  value?: unknown
  authoritative_until_ms?: number
  entry_id?: string
  artifact_digests?: Record<string, string>
  source_commit?: string
  publication?: RuntimeConfigSnapshot['publication']
  entry_provenance?: ConfigProvenance
  rollback_of_revision?: number
  wildcard_match: boolean
  migration_mode: MigrationMode | 'legacy-fallback'
  shadow_mismatch: boolean
}

export type RuntimeRolesResolution = ProjectionTelemetry & {
  surface: string
  roles: string[]
  legacy_roles: string[]
  store_roles: string[]
  migration_mode: MigrationMode | 'legacy-fallback'
  shadow_mismatch: boolean
}

export type RuntimeProjectResolution = ProjectionTelemetry & {
  found: boolean
  allowed: boolean
  project?: RuntimeProject
  reason: 'found' | 'not-found' | 'denied' | 'store-unavailable' | 'legacy'
  migration_mode: MigrationMode | 'legacy-fallback'
  shadow_mismatch: boolean
}

export type RuntimeConfigObservation =
  | { kind: 'authorization'; surface: string; decision: RuntimeAuthorizationDecision }
  | { kind: 'project'; selector: string | number; decision: RuntimeProjectResolution }
  | { kind: 'config'; key: string; resolution: RuntimeConfigResolution }
  | { kind: 'roles'; surface: string; resolution: RuntimeRolesResolution }

export type RuntimeConfigResolverOptions = {
  observe?: (event: RuntimeConfigObservation) => void
  nowMs?: () => number
  requireLiveSourceObservation?: boolean
}

/** The one line that reports an observer fault. It is fixed: it names no agent, role or key. */
export const RUNTIME_CONFIG_OBSERVER_FAULT_LINE = '{"event":"runtime_config_observer_fault"}'

/**
 * Telemetry never changes a decision (review 3894 B-1, ticket 11755 N4). The returned observer
 * contains synchronous throws and rejected thenables, so `roles()` cannot reject and send the
 * issuer to its legacy fallback, and `authorize`, `config` and `project` cannot turn a decision
 * into an exception. The fault gives one fixed stderr line and never the error text, which can
 * hold an agent id or a role name. Observations never delay the decision.
 */
export function safeObserver(observe: (event: RuntimeConfigObservation) => void): (event: RuntimeConfigObservation) => void {
  return (event) => {
    try {
      void Promise.resolve(observe(event)).catch(reportObserverFault)
    } catch {
      reportObserverFault()
    }
  }
}

function reportObserverFault(): void {
  try {
    console.error(RUNTIME_CONFIG_OBSERVER_FAULT_LINE)
  } catch {
    // A stderr fault is also telemetry, so it does not change the decision either.
  }
}

export class RuntimeConfigResolver {
  private readonly observe: (event: RuntimeConfigObservation) => void
  private readonly nowMs: () => number
  private readonly requireLiveSource: boolean

  constructor(private readonly provider: RuntimeConfigProvider, opts: RuntimeConfigResolverOptions = {}) {
    this.observe = safeObserver(opts.observe ?? (() => {}))
    this.nowMs = opts.nowMs ?? Date.now
    this.requireLiveSource = opts.requireLiveSourceObservation === true
  }

  /** Read fresh exact-subject configuration for a boundary that permits no migration fallback. */
  async verifiedConfig(input: { requester: AuthenticatedRequester; key: string; target: string; signal?: AbortSignal; deadlineRequired?: true }): Promise<RuntimeConfigResolution> {
    const projection = await this.provider.read({ purpose: 'authorization', ...(this.requireLiveSource ? { requireLiveSource: true as const } : {}),
      ...(input.signal ? { signal: input.signal } : {}), ...(input.deadlineRequired ? { deadlineRequired: true as const } : {}) })
    const unavailable: RuntimeConfigResolution = {
      found: false, key: input.key, wildcard_match: false, migration_mode: 'store', shadow_mismatch: false,
      ...projection.telemetry,
    }
    if (!projection.ok || projection.telemetry.source !== 'redis' || projection.telemetry.stale || projection.telemetry.fallback) return unavailable
    const now = this.nowMs()
    const committed = Date.parse(projection.snapshot.committed_at)
    const maxAge = Math.min(projection.snapshot.freshness.authorization_stale_after_ms, projection.snapshot.freshness.configuration_stale_after_ms)
    const renewedDeadline = this.requireLiveSource ? sourceAuthorityDeadline(projection.live_source, projection.snapshot, now) : null
    if (this.requireLiveSource ? renewedDeadline === null : now < committed || now - committed >= maxAge) return { ...unavailable, stale: true }
    const selected = resolveConfigEntry(projection.snapshot, input.requester, input.key, input.target, now)
    if (!selected.found || selected.wildcard_match) return unavailable
    const entry = projection.snapshot.config.find(value => value.entry_id === selected.entry_id)!
    const authoritative_until_ms = Math.min(renewedDeadline ?? committed + maxAge, entry.valid_until ? Date.parse(entry.valid_until) : Infinity)
    return { ...unavailable, ...selected, authoritative_until_ms, publication: { ...projection.snapshot.publication }, entry_provenance: { ...entry.provenance },
      ...(projection.snapshot.rollback_of_revision ? { rollback_of_revision: projection.snapshot.rollback_of_revision } : {}), artifact_digests: { ...projection.snapshot.publication.artifact_digests },
      ...(projection.snapshot.publication.source_commit ? { source_commit: projection.snapshot.publication.source_commit } : {}) }
  }

  /** Atomic configuration read for a startup bundle; provider verifies signatures and
   * durably ratchets this registered surface before returning a snapshot. Without a surface the
   * read is not tied to a registered surface: it serves plain tunables that fall back to code
   * defaults when absent (worker_recovery_policy.ts). */
  readConfiguration(surface?: string): Promise<ProjectionReadResult> {
    return this.provider.read({ purpose: 'configuration', surface })
  }

  /** Capture one verified revision and one clock for a complete policy operation. */
  async pin(): Promise<RuntimeConfigResolver> {
    const now = this.nowMs()
    const provider = this.provider.capture ? await this.provider.capture(now) : null
    if (provider) {
      const captured = { read: provider.read.bind(provider), capture: async () => captured }
      return new RuntimeConfigResolver(captured, { observe: this.observe, nowMs: () => now })
    }
    const projection = structuredClone(await this.provider.read({ purpose: 'authorization' }))
    return new RuntimeConfigResolver({ read: async () => projection }, { observe: this.observe, nowMs: () => now })
  }

  async authorize(input: {
    requester: AuthenticatedRequester
    capability: string
    target: string
    surface: string
    legacy: () => boolean
  }): Promise<RuntimeAuthorizationDecision> {
    const legacyAllowed = safeLegacyDecision(input.legacy)
    const projection = await this.provider.read({ purpose: 'authorization', surface: input.surface })
    if (!projection.ok) {
      const fallback = projection.reason === 'no_projection'
      const decision: RuntimeAuthorizationDecision = {
        allowed: fallback ? legacyAllowed : false,
        reason: fallback && legacyAllowed ? 'allow' : 'no-match',
        rule_id: null,
        effect: fallback && legacyAllowed ? 'allow' : null,
        wildcard_match: false,
        subject: isAuthenticatedRequester(input.requester) ? input.requester.subject_id : null,
        capability: input.capability,
        target: input.target,
        surface: input.surface,
        migration_mode: fallback ? 'legacy-fallback' : 'store',
        legacy_allowed: legacyAllowed,
        shadow_mismatch: false,
        ...projection.telemetry,
      }
      this.observe({ kind: 'authorization', surface: input.surface, decision })
      return decision
    }

    const store = evaluateAcl(projection.snapshot, input.requester, input.capability, input.target, this.nowMs())
    const mode = projection.snapshot.migration.surfaces[input.surface]
    if (!mode) {
      const decision: RuntimeAuthorizationDecision = {
        ...store,
        allowed: false,
        reason: 'no-match',
        rule_id: null,
        effect: null,
        wildcard_match: false,
        surface: input.surface,
        migration_mode: 'store',
        legacy_allowed: legacyAllowed,
        shadow_mismatch: legacyAllowed,
        ...projection.telemetry,
      }
      this.observe({ kind: 'authorization', surface: input.surface, decision })
      return decision
    }
    const allowed = applyMigrationMode(mode, legacyAllowed, store.allowed)
    const decision: RuntimeAuthorizationDecision = {
      ...store,
      allowed,
      surface: input.surface,
      migration_mode: mode,
      legacy_allowed: legacyAllowed,
      shadow_mismatch: legacyAllowed !== store.allowed,
      ...projection.telemetry,
    }
    this.observe({ kind: 'authorization', surface: input.surface, decision })
    return decision
  }

  async config(input: {
    requester: AuthenticatedRequester
    key: string
    target?: string
    surface?: string
    // Purpose is a plane protocol discriminator. Admission lists use authorization
    // freshness and recovery telemetry even though their data is a config entry.
    purpose?: 'authorization' | 'configuration'
    legacy?: () => { found: boolean; value?: unknown }
    signal?: AbortSignal
    // Taskboard policy reads require a deadline as a call protocol invariant, not a tunable flag.
    deadlineRequired?: true
  }): Promise<RuntimeConfigResolution> {
    const legacy = safeLegacyValue(input.legacy)
    const projection = await this.provider.read({ purpose: input.purpose ?? 'configuration', surface: input.surface, signal: input.signal, deadlineRequired: input.deadlineRequired })
    if (!projection.ok) {
      const fallback = projection.reason === 'no_projection' && legacy.found
      const result: RuntimeConfigResolution = {
        found: fallback,
        key: input.key,
        ...(fallback ? { value: legacy.value } : {}),
        wildcard_match: false,
        migration_mode: projection.reason === 'no_projection' ? 'legacy-fallback' : 'store',
        shadow_mismatch: false,
        ...projection.telemetry,
      }
      this.observe({ kind: 'config', key: input.key, resolution: result })
      return result
    }
    const resolved = resolveConfigEntry(projection.snapshot, input.requester, input.key, input.target ?? '*', this.nowMs())
    const mode = input.surface ? projection.snapshot.migration.surfaces[input.surface] : 'store'
    if (!mode) {
      const result: RuntimeConfigResolution = {
        found: false,
        key: input.key,
        wildcard_match: false,
        migration_mode: 'store',
        shadow_mismatch: legacy.found,
        ...projection.telemetry,
      }
      this.observe({ kind: 'config', key: input.key, resolution: result })
      return result
    }
    const equal = legacy.found === resolved.found && (!legacy.found || canonicalJson(legacy.value) === canonicalJson(resolved.value))
    const selected = mode === 'legacy' || mode === 'shadow'
      ? { found: legacy.found, ...(legacy.found ? { value: legacy.value } : {}), key: input.key, wildcard_match: false }
      : mode === 'intersection'
        ? (equal && resolved.found ? resolved : { found: false, key: input.key, wildcard_match: false })
        : resolved
    const result: RuntimeConfigResolution = {
      ...selected, migration_mode: mode, shadow_mismatch: !equal, ...projection.telemetry,
      // Artifact references and configuration must come from the same verified revision.
      ...(selected.found && mode === 'store' && Object.keys(projection.snapshot.publication.artifact_digests).length
        ? { artifact_digests: { ...projection.snapshot.publication.artifact_digests } } : {}),
    }
    this.observe({ kind: 'config', key: input.key, resolution: result })
    return result
  }

  async project(input: {
    requester: AuthenticatedRequester
    selector: string | number
    legacy?: () => Promise<RuntimeProject | null> | RuntimeProject | null
  }): Promise<RuntimeProjectResolution> {
    const projection = await this.provider.read({ purpose: 'authorization', project_registry: true })
    let legacyProject: RuntimeProject | null = null
    if (input.legacy) {
      try { legacyProject = await Promise.resolve(input.legacy()) } catch { legacyProject = null }
    }
    if (!projection.ok) {
      const fallback = projection.reason === 'no_projection'
      const decision: RuntimeProjectResolution = {
        found: fallback && !!legacyProject,
        allowed: fallback && !!legacyProject,
        ...(fallback && legacyProject ? { project: legacyProject } : {}),
        reason: fallback && legacyProject ? 'legacy' : 'store-unavailable',
        migration_mode: fallback ? 'legacy-fallback' : 'store',
        shadow_mismatch: false,
        ...projection.telemetry,
      }
      this.observe({ kind: 'project', selector: input.selector, decision })
      return decision
    }

    const mode = projection.snapshot.migration.project_registry
    const project = findProject(projection.snapshot, input.selector, this.nowMs())
    const storeAllowed = project ? projectAccessAllowed(projection.snapshot, input.requester, project, this.nowMs()) : false
    const storeFound = !!project
    const legacyFound = !!legacyProject
    const useLegacy = mode === 'legacy' || mode === 'shadow'
    const useIntersection = mode === 'intersection'
    const selected = useLegacy ? legacyProject : project
    const found = useIntersection ? storeFound && legacyFound : !!selected
    const allowed = useIntersection ? storeAllowed && legacyFound : useLegacy ? legacyFound : storeAllowed
    const decision: RuntimeProjectResolution = {
      found,
      allowed,
      ...(found && selected ? { project: selected } : {}),
      reason: !found ? 'not-found' : allowed ? (useLegacy ? 'legacy' : 'found') : 'denied',
      migration_mode: mode,
      shadow_mismatch: legacyFound !== (storeFound && storeAllowed),
      ...projection.telemetry,
    }
    this.observe({ kind: 'project', selector: input.selector, decision })
    return decision
  }

  /**
   * Spec 6.5 (ticket 11688, epic 10182 FR-R2): read the projection **once** and return the role
   * names whose `access-policy.role` rule matches this agent. A prefix grant therefore resolves
   * for an agent that has no exact key. Deny beats allow per role name, through the one
   * comparator (`compareAclRules`) that `evaluateAcl` uses.
   *
   * The migration mode of surface 5 gates the result: `legacy` and `shadow` return the legacy
   * input, `intersection` returns the intersection of both sets, and `store` returns the store
   * set. Only a `no_projection` read falls back to the legacy input. Every other failed read
   * (`redis_unavailable`, `projection_invalid`, `projection_stale`, `projection_rollback`) fails
   * closed with an empty set, so the role-derived scopes are denied. An unknown surface also fails
   * closed with an empty set. The Redis provider reports a bus failure as `no_projection` only
   * while the consumer holds no plane authority for the surface (11683). R4 (the durable last-good
   * snapshot) owns the "an outage never denies" rule of spec 8.4; this method does not implement it.
   *
   * Every call emits exactly one `roles` observation, the same as `authorize`, `config` and
   * `project`, so the shadow mismatch and the deny counts reach the observer. An observer that
   * throws does not change the returned set (`safeObserver`).
   */
  async roles(
    id: string,
    options: { surface?: string; legacy?: () => readonly string[] | null | undefined } = {},
  ): Promise<RuntimeRolesResolution> {
    const resolution = await this.resolveRoles(id, options)
    this.observe({ kind: 'roles', surface: resolution.surface, resolution })
    return resolution
  }

  private async resolveRoles(
    id: string,
    options: { surface?: string; legacy?: () => readonly string[] | null | undefined },
  ): Promise<RuntimeRolesResolution> {
    const surface = options.surface ?? ACCESS_POLICY_ROLES_SURFACE
    const legacyRoles = safeLegacyRoles(options.legacy)
    const projection = await this.provider.read({ purpose: 'authorization', surface })
    if (!projection.ok) {
      const fallback = projection.reason === 'no_projection'
      return {
        surface,
        roles: fallback ? [...legacyRoles] : [],
        legacy_roles: legacyRoles,
        store_roles: [],
        migration_mode: fallback ? 'legacy-fallback' : 'store',
        shadow_mismatch: false,
        ...projection.telemetry,
      }
    }
    const storeRoles = resolveRoleNames(projection.snapshot, id, this.nowMs())
    const mode = projection.snapshot.migration.surfaces[surface]
    if (!mode) {
      return {
        surface,
        roles: [],
        legacy_roles: legacyRoles,
        store_roles: storeRoles,
        migration_mode: 'store',
        // Same rule as `authorize`: the fail-closed result differs from a non-empty legacy set.
        shadow_mismatch: legacyRoles.length > 0,
        ...projection.telemetry,
      }
    }
    return {
      surface,
      roles: selectRoleNames(mode, legacyRoles, storeRoles),
      legacy_roles: legacyRoles,
      store_roles: storeRoles,
      migration_mode: mode,
      shadow_mismatch: !sameRoleSet(legacyRoles, storeRoles),
      ...projection.telemetry,
    }
  }
}

/**
 * Spec 6.2: surfaces 1 to 5 hold one requesting agent in the subject. A bare `*` subject on any
 * one of them would turn a scoped grant into an allow-all, so rule 4 of spec 6.4 refuses it.
 * Surfaces 6 and 7 are absent on purpose: surface 7 uses a bare `*` subject by design.
 */
export const EXPLICIT_SUBJECT_CAPABILITIES: readonly string[] = [
  'codex.job.write',
  'agent.launch.request',
  'agent.launch.tool',
  'agent.launch.create',
  'access-policy.role',
]

/**
 * True when a capability pattern can match any surface that needs an explicit subject. A `*`
 * capability pattern therefore needs an explicit subject, which is the fail-closed direction.
 */
export function requiresExplicitSubject(capabilityPattern: string): boolean {
  return EXPLICIT_SUBJECT_CAPABILITIES.some((capability) => patternMatches(capability, capabilityPattern))
}

export function evaluateAcl(
  snapshot: RuntimeConfigSnapshot,
  requester: AuthenticatedRequester,
  capability: string,
  target: string,
  nowMs = Date.now(),
): AclDecision {
  if (!isAuthenticatedRequester(requester)) {
    return { allowed: false, reason: 'invalid-requester', rule_id: null, effect: null, wildcard_match: false, subject: null, capability, target }
  }
  const matches = snapshot.acl_rules
    .filter((rule) => validityActive(rule, nowMs))
    // Rule 4 of spec 6.4: a bare `*` never matches in the subject column of surfaces 1 to 5,
    // because those capabilities take `subjectPatternMatches`. A capability outside that set
    // keeps the bare `*` that spec 6.2 allows, and its specific subjects still have to match,
    // so the subject comparison never short-circuits.
    .filter((rule) => requiresExplicitSubject(rule.capability_pattern)
      ? subjectPatternMatches(requester.subject_id, rule.subject_pattern)
      : patternMatches(requester.subject_id, rule.subject_pattern))
    .filter((rule) => patternMatches(target, rule.target_pattern))
    .filter((rule) => patternMatches(capability, rule.capability_pattern))
    .sort(compareAclRules)
  const match = matches[0]
  if (!match) {
    return { allowed: false, reason: 'no-match', rule_id: null, effect: null, wildcard_match: false, subject: requester.subject_id, capability, target }
  }
  return {
    allowed: match.effect === 'allow',
    reason: match.effect,
    rule_id: match.rule_id,
    effect: match.effect,
    wildcard_match: [match.subject_pattern, match.target_pattern, match.capability_pattern].some(isWildcardPattern),
    subject: requester.subject_id,
    capability,
    target,
  }
}

/**
 * Ticket 11755, access-grants-on-plane spec sections 4c and 7:
 * `sample-owner/OPERATIONS-GUIDE` PR #21, commit 67113bbd,
 * `docs/specs/2026-10-10-access-grants-on-plane-spec.md` (an external spec, not a local file).
 * Candidates come only from rules with the exact role capability. Wildcard capability allows
 * never grant a role, even when an exact rule names it; wildcard denies still remove roles.
 * The decision per role name goes through `evaluateAcl`, so validity, the explicit-subject rule
 * and the one comparator (`compareAclRules`: deny before allow, exact before prefix) all apply
 * unchanged. The result is sorted. This function is pure: it reads no projection and no file.
 */
export function resolveRoleNames(snapshot: RuntimeConfigSnapshot, agentId: string, nowMs = Date.now()): string[] {
  let requester: AuthenticatedRequester
  try {
    requester = bindDirectRequester(agentId)
  } catch {
    return []
  }
  const candidates = new Set<string>()
  for (const rule of snapshot.acl_rules) {
    if (rule.capability_pattern !== ACCESS_POLICY_ROLE_CAPABILITY) continue
    candidates.add(rule.target_pattern)
  }
  const roleSnapshot = {
    ...snapshot,
    acl_rules: snapshot.acl_rules.filter((rule) => rule.effect === 'deny' || rule.capability_pattern === ACCESS_POLICY_ROLE_CAPABILITY),
  }
  return [...candidates]
    .filter((role) => evaluateAcl(roleSnapshot, requester, ACCESS_POLICY_ROLE_CAPABILITY, role, nowMs).allowed)
    .sort()
}

export function resolveConfigEntry(
  snapshot: RuntimeConfigSnapshot,
  requester: AuthenticatedRequester,
  key: string,
  target = '*',
  nowMs = Date.now(),
): Pick<RuntimeConfigResolution, 'found' | 'key' | 'value' | 'entry_id' | 'wildcard_match'> {
  if (!isAuthenticatedRequester(requester)) return { found: false, key, wildcard_match: false }
  const matches = snapshot.config
    .filter((entry) => entry.key === key && validityActive(entry, nowMs))
    .filter((entry) => patternMatches(requester.subject_id, entry.subject_pattern ?? '*'))
    .filter((entry) => patternMatches(target, entry.target_pattern ?? '*'))
    .sort((a, b) => comparePatternTuple(
      [a.subject_pattern ?? '*', a.target_pattern ?? '*'],
      [b.subject_pattern ?? '*', b.target_pattern ?? '*'],
      a.entry_id,
      b.entry_id,
    ))
  const match = matches[0]
  return match
    ? { found: true, key, value: match.value, entry_id: match.entry_id, wildcard_match: [match.subject_pattern, match.target_pattern].some((p) => isWildcardPattern(p ?? '*')) }
    : { found: false, key, wildcard_match: false }
}

export function findProject(snapshot: RuntimeConfigSnapshot, selector: string | number, nowMs = Date.now()): RuntimeProject | null {
  const selected = snapshot.projects.find((project) => {
    if (!project.enabled || !validityActive(project, nowMs)) return false
    if (typeof selector === 'number') return project.external_id === selector
    return project.project_id === selector || project.name === selector || project.repo_url === selector
  })
  return selected ?? null
}

export function projectAccessAllowed(snapshot: RuntimeConfigSnapshot, requester: AuthenticatedRequester, project: RuntimeProject, nowMs = Date.now()): boolean {
  const acl = evaluateAcl(snapshot, requester, 'project.use', `project:${project.project_id}`, nowMs)
  if (acl.effect === 'deny') return false
  if (acl.allowed) return true
  return project.role_access.includes('*') || requester.roles.some((role) => project.role_access.includes(role))
}

export function emptyRuntimeConfigSnapshot(
  deploymentId: string,
  provenance: ConfigProvenance,
  policy: { freshness: RuntimeConfigSnapshot['freshness']; project_registry_mode: MigrationMode },
): RuntimeConfigSnapshot {
  normalizeToken(deploymentId, 'deployment_id')
  return {
    schema: RUNTIME_CONFIG_SNAPSHOT_SCHEMA,
    deployment_id: deploymentId,
    revision: 0,
    parent_revision: null,
    committed_at: provenance.recorded_at,
    publication: {
      actor_id: provenance.actor_id,
      reason: provenance.reason,
      request_id: '00000000-0000-4000-8000-000000000000',
      ...(provenance.source_ref ? { source_release: provenance.source_ref } : {}),
      artifact_digests: {},
    },
    config: [],
    projects: [],
    acl_rules: [],
    freshness: { ...policy.freshness },
    migration: { surfaces: {}, project_registry: policy.project_registry_mode },
  }
}

/** The snapshot rule for a deployment id: the token grammar, and no credential-shaped value. */
export function isValidDeploymentId(value: string): boolean {
  return TOKEN_RE.test(value) && !isCredentialMaterial(value, 'value', true)
}

/** Write-side requirements do not invalidate signed snapshots from earlier releases. */
export function validateRuntimeConfigPublication(snapshot: RuntimeConfigSnapshot): string[] {
  const errors = validateRuntimeConfigSnapshot(snapshot)
  for (const entry of snapshot?.config ?? []) {
    if (entry.key === 'mcp.tunnel.client' && !lifecycleEvidenceSchema.safeParse((entry.value as any)?.lifecycle?.evidence).success) errors.push('companion_lifecycle_evidence_required')
  }
  return errors
}

export function validateRuntimeConfigSnapshot(snapshot: RuntimeConfigSnapshot): string[] {
  const errors: string[] = []
  const budget: ValidationBudget = { nodes: 0, bytes: 0, exhausted: false }
  if (snapshot?.schema !== RUNTIME_CONFIG_SNAPSHOT_SCHEMA) errors.push('bad_schema')
  if (!isValidDeploymentId(snapshot?.deployment_id ?? '')) errors.push('bad_deployment_id')
  if (!Number.isInteger(snapshot?.revision) || snapshot.revision < 0) errors.push('bad_revision')
  if (!(snapshot?.parent_revision == null || (Number.isInteger(snapshot.parent_revision) && snapshot.parent_revision >= 0))) errors.push('bad_parent_revision')
  if (!(snapshot?.rollback_of_revision == null || (Number.isInteger(snapshot.rollback_of_revision) && snapshot.rollback_of_revision > 0))) errors.push('bad_rollback_of_revision')
  if (!validDate(snapshot?.committed_at)) errors.push('bad_committed_at')
  validatePublication(snapshot?.publication, errors)
  if (!validFreshness(snapshot?.freshness?.authorization_stale_after_ms)) errors.push('bad_authorization_stale_after_ms')
  if (!validFreshness(snapshot?.freshness?.configuration_stale_after_ms)) errors.push('bad_configuration_stale_after_ms')
  if (!snapshot?.migration || !isMigrationMode(snapshot.migration.project_registry)) errors.push('bad_project_migration_mode')
  for (const [index, [surface, mode]] of Object.entries(snapshot?.migration?.surfaces ?? {}).entries()) {
    const handle = validationKeyHandle(surface, index)
    if (!KEY_RE.test(surface) || !isMigrationMode(mode)) errors.push(`bad_surface:${handle}`)
  }

  const entryIds = new Set<string>()
  for (const [index, entry] of (snapshot?.config ?? []).entries()) {
    if (!TOKEN_RE.test(entry.entry_id) || isCredentialMaterial(entry.entry_id, 'value', true) || entryIds.has(entry.entry_id)) errors.push('bad_config_entry_id')
    entryIds.add(entry.entry_id)
    const handle = validationKeyHandle(entry.key, index)
    if (!KEY_RE.test(entry.key) || /(secret|password|private[_-]?key|credential|token)/i.test(entry.key) || sensitiveName(entry.key)) errors.push(`bad_config_key:${handle}`)
    validateNonSecretValue(entry.value, `config:${entry.entry_id}`, errors, budget, `$.config[${index}].value`, 'other', entry.key)
    if (entry.key === 'pm.contract' && !supportedPmNamespace((entry.value as { subject_pattern?: unknown } | null)?.subject_pattern)) errors.push('unsupported_pm_namespace')
    if (entry.key === CODEX_BUDGET_MAX_PCT_CONFIG_KEY && parseCodexBudgetMaxPct(entry.value) === null) {
      errors.push(`bad_codex_budget_max_pct:${entry.entry_id}`)
    }
    if (!validCodexWorkerCapacity(entry.key, entry.value)) errors.push(`bad_codex_worker_capacity:${entry.entry_id}`)
    if (/^(?:task|epic)\.[1-9][0-9]*\.oneshot\.base$/.test(entry.key) && !isSignedWorkflowBase(entry.value)) errors.push(`bad_workflow_base:${handle}`)
    if (/^(?:task|epic)\.[1-9][0-9]*\.oneshot\.source_sha$/.test(entry.key) && !isFullGitCommit(entry.value)) errors.push(`bad_workflow_source:${handle}`)
    validatePattern(entry.subject_pattern ?? '*', `config_subject:${entry.entry_id}`, errors)
    validatePattern(entry.target_pattern ?? '*', `config_target:${entry.entry_id}`, errors)
    validateValidity(entry, `config:${entry.entry_id}`, errors)
    validateProvenance(entry.provenance, `config:${entry.entry_id}`, errors)
  }

  const projectIds = new Set<string>()
  const externalIds = new Set<number>()
  for (const project of snapshot?.projects ?? []) {
    if (!TOKEN_RE.test(project.project_id) || isCredentialMaterial(project.project_id, 'value', true) || projectIds.has(project.project_id)) errors.push('bad_project_id')
    projectIds.add(project.project_id)
    if (project.external_id != null) {
      if (!Number.isInteger(project.external_id) || project.external_id <= 0 || externalIds.has(project.external_id)) errors.push(`bad_project_external_id:${project.external_id}`)
      externalIds.add(project.external_id)
    }
    if (!project.name?.trim() || project.name.length > 160) errors.push(`bad_project_name:${project.project_id}`)
    if (!safeRepoUrl(project.repo_url)) errors.push(`bad_project_repo_url:${project.project_id}`)
    if (!safeRef(project.base_ref) || !SAFE_REF_RE.test(project.policy_ref) || !safeWorkspaceSelector(project.workspace_selector)) errors.push(`bad_project_reference:${project.project_id}`)
    if (!Array.isArray(project.role_access) || project.role_access.some((role) => role !== '*' && !TOKEN_RE.test(role))) errors.push(`bad_project_role_access:${project.project_id}`)
    validateValidity(project, `project:${project.project_id}`, errors)
    validateProvenance(project.provenance, `project:${project.project_id}`, errors)
  }

  const ruleIds = new Set<string>()
  for (const rule of snapshot?.acl_rules ?? []) {
    if (!TOKEN_RE.test(rule.rule_id) || isCredentialMaterial(rule.rule_id, 'value', true) || ruleIds.has(rule.rule_id)) errors.push('bad_acl_rule_id')
    ruleIds.add(rule.rule_id)
    validatePattern(rule.subject_pattern, `acl_subject:${rule.rule_id}`, errors)
    validatePattern(rule.target_pattern, `acl_target:${rule.rule_id}`, errors)
    validatePattern(rule.capability_pattern, `acl_capability:${rule.rule_id}`, errors)
    // Rule 4 of spec 6.4: the admin path refuses a bare `*` subject on surfaces 1 to 5.
    if (!isSubjectPattern(rule.subject_pattern) && requiresExplicitSubject(rule.capability_pattern)) {
      errors.push(`bare_wildcard_subject:${rule.rule_id}`)
    }
    // Ticket 11755, access-grants-on-plane spec 4a: only the exact capability may allow a role.
    // Capability names and this validation error are protocol invariants, not runtime tunables.
    if (rule.effect === 'allow' && rule.capability_pattern !== ACCESS_POLICY_ROLE_CAPABILITY
      && patternMatches(ACCESS_POLICY_ROLE_CAPABILITY, rule.capability_pattern)) {
      errors.push(`wildcard_role_allow:${rule.rule_id}`)
    }
    if (rule.effect !== 'allow' && rule.effect !== 'deny') errors.push(`bad_acl_effect:${rule.rule_id}`)
    validateValidity(rule, `acl:${rule.rule_id}`, errors)
    validateProvenance(rule.provenance, `acl:${rule.rule_id}`, errors)
  }
  return [...new Set(errors)].sort()
}

export function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value)
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`
  const record = value as Record<string, unknown>
  return `{${Object.keys(record).sort().map((key) => `${JSON.stringify(key)}:${canonicalJson(record[key])}`).join(',')}}`
}

export function snapshotSha256(snapshot: RuntimeConfigSnapshot): string {
  return createHash('sha256').update(canonicalJson(snapshot)).digest('hex')
}

/**
 * The one agent-id matcher (spec 6.4, rules 1, 2, 3 and 8).
 *
 * - An exact pattern matches when the value equals the pattern.
 * - A prefix pattern matches when the value starts with the pattern without the final `*`.
 * - A prefix pattern has exactly one `*`, at the end, and the prefix holds `[A-Za-z0-9._/:@+-]`.
 * - A bare `*` matches any value. It is valid only in a target or a capability column. Use
 *   `subjectPatternMatches` for a subject column.
 * - The function is pure. It reads no environment and no file.
 */
export function patternMatches(value: string, pattern: string): boolean {
  if (pattern === '*') return true
  if (!isValidPattern(pattern)) return false
  return pattern.endsWith('*') ? value.startsWith(pattern.slice(0, -1)) : value === pattern
}

/**
 * Rule 4 of spec 6.4: a subject is an exact id or one trailing-`*` prefix. A bare `*` is refused.
 * The predicate names the subject grammar; the comparison itself lives only in `patternMatches`.
 */
export function isSubjectPattern(pattern: string): boolean {
  return pattern !== '*' && isValidPattern(pattern)
}

/**
 * The subject-column entry point for the one matcher. It applies rule 4 and then delegates the
 * comparison to `patternMatches`. Surfaces 1 to 5 call this for the subject. Surface 7 config
 * entries call `patternMatches` directly because a bare `*` subject is valid there.
 */
export function subjectPatternMatches(value: string, pattern: string): boolean {
  return subjectIdentityAllowed(value) && isSubjectPattern(pattern) && patternMatches(value, pattern)
}

export function isValidPattern(pattern: string): boolean {
  if (pattern === '*') return true
  if (!pattern || pattern.length > 256 || /[\r\n]/.test(pattern)) return false
  const stars = [...pattern].filter((char) => char === '*').length
  if (stars === 0) return SAFE_REF_RE.test(pattern)
  return stars === 1 && pattern.endsWith('*') && pattern.length > 1 && SAFE_REF_RE.test(pattern.slice(0, -1))
}

/**
 * The one ACL comparator (spec 6.4, rules 5, 6 and 7). It orders a deny rule before an allow
 * rule, then an exact pattern before a prefix, then a longer prefix before a shorter one, then by
 * `rule_id`. `evaluateAcl` sorts with it and takes the first match.
 */
export function compareAclRules(a: RuntimeAclRule, b: RuntimeAclRule): number {
  if (a.effect !== b.effect) return a.effect === 'deny' ? -1 : 1
  return comparePatternTuple(
    [a.subject_pattern, a.target_pattern, a.capability_pattern],
    [b.subject_pattern, b.target_pattern, b.capability_pattern],
    a.rule_id,
    b.rule_id,
  )
}

function comparePatternTuple(a: string[], b: string[], aId: string, bId: string): number {
  for (let i = 0; i < Math.max(a.length, b.length); i++) {
    const left = patternRank(a[i] ?? '*')
    const right = patternRank(b[i] ?? '*')
    if (left.exact !== right.exact) return right.exact - left.exact
    if (left.prefix !== right.prefix) return right.prefix - left.prefix
  }
  return aId.localeCompare(bId)
}

function patternRank(pattern: string): { exact: number; prefix: number } {
  if (pattern === '*') return { exact: 0, prefix: 0 }
  return pattern.endsWith('*')
    ? { exact: 1, prefix: pattern.length - 1 }
    : { exact: 2, prefix: pattern.length }
}

function isWildcardPattern(pattern: string): boolean {
  return pattern === '*' || pattern.endsWith('*')
}

function validityActive(value: { valid_from?: string; valid_until?: string }, nowMs: number): boolean {
  const from = value.valid_from ? Date.parse(value.valid_from) : Number.NEGATIVE_INFINITY
  const until = value.valid_until ? Date.parse(value.valid_until) : Number.POSITIVE_INFINITY
  return Number.isFinite(from) || from === Number.NEGATIVE_INFINITY
    ? (Number.isFinite(until) || until === Number.POSITIVE_INFINITY) && from <= nowMs && nowMs < until
    : false
}

function validateValidity(value: { valid_from?: string; valid_until?: string }, label: string, errors: string[]): void {
  if (value.valid_from && !validDate(value.valid_from)) errors.push(`bad_valid_from:${label}`)
  if (value.valid_until && !validDate(value.valid_until)) errors.push(`bad_valid_until:${label}`)
  if (value.valid_from && value.valid_until && Date.parse(value.valid_from) >= Date.parse(value.valid_until)) errors.push(`bad_validity_window:${label}`)
}

function validateProvenance(value: ConfigProvenance, label: string, errors: string[]): void {
  if (!value || !TOKEN_RE.test(value.actor_id) || !value.reason?.trim() || value.reason.length > 2000 || !validDate(value.recorded_at)) errors.push(`bad_provenance:${label}`)
}

type ValidationBudget = { nodes: number; bytes: number; exhausted: boolean }

export function validateNonSecretValue(value: unknown, label = 'value', errors: string[] = [], budget: ValidationBudget = { nodes: 0, bytes: 0, exhausted: false }, logicalRoot = '$', documentKind: ImportDocumentKind = 'other', configKey?: string): string[] {
  const voiceDocument=isVoicePolicyDocument(value,configKey)
  if(configKey===VOICE_POLICY_KEY&&!voiceDocument)errors.push('bad_operator_voice_policy')
  const seen = new Set<object>()
  const visit = (current: unknown, path: string, logicalPath: string, depth: number, fields: (string | number)[]): void => {
    if (budget.exhausted) return
    budget.nodes++
    if (typeof current === 'string') budget.bytes += Buffer.byteLength(current)
    if (budget.nodes > 100_000 || budget.bytes > 8 * 1024 * 1024) {
      budget.exhausted = true
      errors.push('unsafe_config_work_limit')
      return
    }
    if (depth > 24) { errors.push(`unsafe_config_depth:${label}:${path}`); return }
    if (current == null || typeof current === 'boolean' || typeof current === 'number') return
    if (typeof current === 'string') {
      if(voiceDocument&&isVoiceReference(current,fields,configKey))return
      // A public local reference keeps its release exemption before credential classification.
      if (isPublicLocalReference(current, fields, configKey)) return
      // Keep the plane's existing full classifier outside identifier positions.
      // A URL can fail the exemption because one component carries Tier 1 material.
      // Preserve component classification there without changing standalone config values.
      const importRepoUrl = isImportRepoUrlPath(logicalPath) && (
        (['import-document', 'project-map'].includes(documentKind) && logicalPath.startsWith('$.projects['))
        || (documentKind === 'import-report' && logicalPath.startsWith('$.document.projects[')))
      const cwdParts = startupCwdConfigPathParts(current, logicalPath, configKey)
      const scopeParts = roleScopeConfigParts(current, logicalPath, configKey)
      const unsafe = scopeParts ? scopeParts.some(part => isCredentialMaterial(part, 'value', true)) : cwdParts ? cwdParts.some(part => isCredentialMaterial(part))
        : importRepoUrl ? isCredentialMaterialAtPath(current, logicalPath, false, documentKind)
        : isCredentialMaterial(current, 'value', isImportIdentifierValue(current, logicalPath, documentKind)
          || isStandingAgentConfigIdentifier(current, logicalPath, configKey)
          || isScopedWorkflowRepoIdentifier(current, logicalPath, configKey)
          || isScopedWorkflowSourceIdentifier(current, logicalPath, configKey))
      if (unsafe) errors.push(`unsafe_config_value:${label}:${path}`)
      return
    }
    if (typeof current !== 'object') { errors.push(`unsafe_config_type:${label}:${path}`); return }
    if (seen.has(current)) { errors.push(`unsafe_config_cycle:${label}:${path}`); return }
    seen.add(current)
    if (Array.isArray(current)) {
      current.forEach((item, index) => visit(item, `${path}[${index}]`, `${logicalPath}[${index}]`, depth + 1, [...fields, index]))
    } else {
      for (const [index, [key, nested]] of Object.entries(current as Record<string, unknown>).entries()) {
        // Allocate structural handles before any path is flattened into an error string.
        const childPath = `${path}.<key#${index}>`
        budget.bytes += Buffer.byteLength(key)
        const childLogicalPath = `${logicalPath}.${/^[A-Za-z_][A-Za-z0-9_-]*$/.test(key) ? key : `<key#${index}>`}`
        if (!voiceDocument&&sensitiveName(key)) errors.push(`unsafe_config_key:${label}:${childPath}`)
        visit(nested, childPath, childLogicalPath, depth + 1, [...fields, key])
      }
    }
    seen.delete(current)
  }
  visit(value, '$', logicalRoot, 0, [])
  return errors
}

type StructuralOutputRule = {
  fields: readonly string[]
  grammar: RegExp
  array?: boolean
  children?: boolean
}

// Structural CLI output set. Inventory of every output shape:
// migrate: ok/action/source/applied/skipped; begin: ok/action/revision/state;
// validate: ok/action/valid/snapshot_sha256/errors/missing_surfaces;
// commit/rollback: ok/action/revision/snapshot_sha256/committed/projected/projection/projection_error;
// inspect: ok/action/document (metadata, freshness, migration, config, projects, acl_rules, snapshot);
// rebuild: ok/action/revision/snapshot_sha256/queued;
// projection.inspect: ok/action/db_revision/projection_revision/drift/reason/active_revision;
// config.set/project.put/acl.grant/acl.deny: ok/action/entry_id/project_id/rule_id;
// config.remove/project.remove/acl.revoke: ok/action/removed; migration.set: ok/action/surface;
// freshness.set: ok/action; legacy.import[.validate]: ok/action/revision/*_count;
// legacy.generate: ok/action/dry_run/out/report/inventory/diff/diff_empty/document;
// report/inventory/diff: ids, patterns, modes, source refs, keys, free text and generated handles;
// errors: ok/error/source/errors. Numbers, booleans and containers need no exemption.
// All strings outside this closed field set (including refs, URLs, keys and free text) retain
// the import policy. Nested config values and provenance reasons NEVER get these exemptions.
const STRUCTURAL_OUTPUT_RULES: readonly StructuralOutputRule[] = [
  { fields: ['action'], grammar: /^[a-z]{1,32}(?:\.[a-z]{1,32}){0,3}$/ },
  { fields: ['error', 'failure_code'], grammar: /^[a-z][a-z0-9_.:-]{0,499}$/ },
  { fields: ['state'], grammar: /^(?:draft|validated|committed|active|superseded|failed)$/ },
  { fields: ['entry_id', 'project_id', 'rule_id', 'deployment_id', 'actor_id', 'agent_id', 'subject_id', 'worker_id', 'surface'], grammar: TOKEN_RE },
  { fields: ['source_commit'], grammar: /^(?:[a-fA-F0-9]{40}|[a-fA-F0-9]{64})$/ },
  { fields: ['sha256', 'snapshot_sha256', 'projection_sha256', 'validated_content_sha256', 'value_sha256', 'digest'], grammar: /^[a-fA-F0-9]{64}$/ },
  { fields: ['artifact_digests'], grammar: /^[a-fA-F0-9]{64}$/, children: true },
  { fields: ['request_id'], grammar: /^[a-fA-F0-9]{8}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{12}$/ },
  { fields: ['applied', 'skipped'], grammar: /^[0-9]{10}_[a-z][a-z0-9_]{0,190}(?:\.sql)?$/, array: true },
  // POSIX paths only: no escapes, credentials in URLs, controls or dot traversal.
  { fields: ['source', 'out'], grammar: /^(?=.{1,4096}$)\/?(?!\.{1,2}(?:\/|$))[A-Za-z0-9._-]{1,255}(?:\/(?!\.{1,2}(?:\/|$))[A-Za-z0-9._-]{1,255})*$/ },
]

function matchesOutputGrammar(value: string, grammar: RegExp): boolean {
  return grammar.exec(value)?.[0] === value
}

/** Match a named output field and its complete grammar, never just a value shape. */
function structuralOutputString(value: string, path: string, key: string | undefined, parentField: string | undefined): string | null {
  if (isImportFreeTextPath(path)) return null
  for (const rule of STRUCTURAL_OUTPUT_RULES) {
    const field = rule.array ? key === undefined ? parentField : undefined
      : rule.children ? key !== undefined ? parentField : undefined : key
    if (!field || !rule.fields.includes(field)) continue
    if (rule.children && !TOKEN_RE.test(key ?? '')) continue
    if (field === 'source' || field === 'out') {
      if (path !== '$.source' && path !== '$.out') return null
      if (matchesOutputGrammar(value, rule.grammar) && value.split('/').filter(Boolean).every(safeOutputPathComponent)) return value
      // An unsafe path may expose only a bounded, non-secret basename. It receives the
      // classifier even when that basename happens to fit the safe path grammar.
      const name = basename(value)
      return matchesOutputGrammar(name, rule.grammar) && !isCredentialMaterial(name) ? name : '[redacted]'
    }
    if (field === 'error' || field === 'failure_code') {
      return runtimeConfigErrorCode(value) && !isCredentialMaterial(value, 'value', true) ? value : '[redacted]'
    }
    if (!matchesOutputGrammar(value, rule.grammar)) continue
    // Only hash and UUID positions in the actual output schema may skip Tier 2.
    // Input-derived ids, actions and migration names still receive the full classifier.
    if (['source_commit', 'sha256', 'snapshot_sha256', 'projection_sha256', 'validated_content_sha256', 'value_sha256', 'digest', 'request_id', 'artifact_digests'].includes(field)
      && trustedHashOutputPath(path)) return isCredentialMaterial(value, 'value', true) ? '[redacted]' : value
  }
  return null
}

function trustedHashOutputPath(path: string): boolean {
  return /^\$(?:\.document)?(?:\.metadata|\.publication|\.snapshot\.publication|\.projection)?\.(?:source_commit|sha256|snapshot_sha256|projection_sha256|validated_content_sha256|value_sha256|digest|request_id|artifact_digests\.(?:[a-z0-9][a-z0-9._-]{0,127}|<key#\d+>))$/.test(path)
}

function safeOutputPathComponent(value: string): boolean {
  const hashSegment = /^(?:[a-f0-9]{7,64}|[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}|[0-9]+)$/i.test(value)
  return !isCredentialMaterial(value, 'value', hashSegment)
}

/** Redact using the import classifier, bounded traversal and structural display paths. */
export function redactRuntimeConfigOutput(value: unknown, generatedReport = false, documentKind: ImportDocumentKind = 'other'): unknown {
  const voiceDocuments=new Map<string,boolean>()
  const copies = new Map<string, Record<string, unknown> | unknown[]>()
  const containerFields = new Map<string, string | undefined>()
  const reservedKeys = new Map<string, Set<string>>()
  let result: unknown
  for (const visit of walkImportValue(value)) {
    const voiceRoot=visit.configKey===VOICE_POLICY_KEY?voicePolicyRoot(visit.logicalPath):null
    if(voiceRoot===visit.logicalPath)voiceDocuments.set(voiceRoot,isVoicePolicyDocument(visit.value,visit.configKey))
    const voiceDocument=voiceRoot!==null&&voiceDocuments.get(voiceRoot)===true
    const voiceFields=voiceDocument?voicePolicyFields(visit.logicalPath,voiceRoot!):null
    const split = visit.path.lastIndexOf(visit.key === undefined ? '[' : '.<key#')
    const parentPath = visit.path.slice(0, split)
    const parent = copies.get(parentPath)
    if (visit.path !== '$' && !parent) continue // A sensitive parent was already redacted.
    const secretKey = !voiceDocument&&visit.key !== undefined && isCredentialKeyAtPath(visit.key, visit.logicalPath)
    const structural = typeof visit.value === 'string' ? structuralOutputString(visit.value, visit.logicalPath, visit.key, containerFields.get(parentPath)) : null
    const voiceReference=voiceDocument&&voiceFields!==null&&typeof visit.value==='string'&&isVoiceReference(visit.value,voiceFields,visit.configKey)
    const secretValue = !voiceReference&&typeof visit.value === 'string' && structural === null && isCredentialMaterialAtPath(visit.value, visit.logicalPath, generatedReport, documentKind, visit.configKey)
    const copy: unknown = secretKey || secretValue ? '[redacted]' : structural !== null ? structural : Array.isArray(visit.value) ? []
      : visit.value !== null && typeof visit.value === 'object' ? {} : visit.value
    if (copy !== null && typeof copy === 'object') {
      copies.set(visit.path, copy as Record<string, unknown>)
      containerFields.set(visit.path, visit.key)
      reservedKeys.set(visit.path, new Set(Object.keys(visit.value as object)))
    }
    if (visit.path === '$') result = copy
    else {
      const index = Number(/(?:<key#|\[)(\d+)/.exec(visit.path.slice(split))?.[1] ?? 0)
      let key = visit.key === undefined ? String(index) : visit.key
      if (secretKey) {
        const reserved = reservedKeys.get(parentPath)!
        let handle = index
        do { key = `<key#${handle++}>` } while (reserved.has(key))
        reserved.add(key)
      }
      Object.defineProperty(parent, key, { value: copy, enumerable: true, configurable: true, writable: true })
    }
  }
  return result
}

/** Sanitize input key names before placing them in validation messages. */
function validationKeyHandle(value: string, index: number): string {
  return typeof value !== 'string' || sensitiveName(value) || !/^[A-Za-z0-9._-]{1,192}$/.test(value)
    ? `<key#${index}>` : value
}

function sensitiveName(value: string): boolean {
  return isCredentialMaterial(value, 'key')
}

function validatePublication(value: RuntimeConfigSnapshot['publication'], errors: string[]): void {
  if (!value || !TOKEN_RE.test(value.actor_id ?? '') || !value.reason?.trim() || value.reason.length > 2000) errors.push('bad_publication')
  if (!/^[a-f0-9-]{36}$/i.test(value?.request_id ?? '')) errors.push('bad_publication_request_id')
  if (value?.source_commit && !/^[a-f0-9]{40,64}$/.test(value.source_commit)) errors.push('bad_publication_source_commit')
  if (!value?.artifact_digests || typeof value.artifact_digests !== 'object' || Array.isArray(value.artifact_digests)) errors.push('bad_publication_artifact_digests')
  for (const [index, [name, digest]] of Object.entries(value?.artifact_digests ?? {}).entries()) {
    const handle = validationKeyHandle(name, index)
    if (!TOKEN_RE.test(name) || !/^[a-f0-9]{64}$/.test(digest)) errors.push(`bad_publication_artifact_digest:${handle}`)
  }
}

function validatePattern(pattern: string, label: string, errors: string[]): void {
  if (!isValidPattern(pattern)) errors.push(`bad_pattern:${label}`)
}

function validDate(value: string): boolean {
  return typeof value === 'string' && Number.isFinite(Date.parse(value))
}

function validFreshness(value: unknown): boolean {
  return Number.isInteger(value) && Number(value) >= 0 && Number(value) <= 2_147_483_647
}

function safeRepoUrl(value: string): boolean {
  if (typeof value !== 'string' || !value.trim() || value.length > 1000 || /[\r\n]/.test(value)) return false
  try {
    const url = new URL(value)
    return ['http:', 'https:', 'ssh:'].includes(url.protocol)
      && !url.username && !url.password && !url.search && !url.hash
  } catch {
    return /^[A-Za-z0-9._-]+@[^:\s]+:[^\s]+$/.test(value)
  }
}

function safeRef(value: string): boolean {
  return typeof value === 'string' && !!value && value.length <= 255 && !/[\x00-\x20\x7f~^:?*\\[]/.test(value) && !value.includes('..')
}

function safeWorkspaceSelector(value: string): boolean {
  if (typeof value !== 'string' || !value || value.length > 1000 || /[\x00-\x1f\x7f]/.test(value)) return false
  if (value.startsWith('/')) return !value.split('/').includes('..')
  return SAFE_REF_RE.test(value)
}

function isMigrationMode(value: unknown): value is MigrationMode {
  return value === 'legacy' || value === 'shadow' || value === 'intersection' || value === 'store'
}

function applyMigrationMode(mode: MigrationMode, legacy: boolean, store: boolean): boolean {
  if (mode === 'legacy' || mode === 'shadow') return legacy
  if (mode === 'intersection') return legacy && store
  return store
}

function normalizeToken(value: string, name: string): string {
  const normalized = String(value ?? '').trim()
  if (!TOKEN_RE.test(normalized)) throw new Error(`bad_${name}`)
  return normalized
}

function selectRoleNames(mode: MigrationMode, legacyRoles: readonly string[], storeRoles: readonly string[]): string[] {
  if (mode === 'legacy' || mode === 'shadow') return [...legacyRoles]
  if (mode === 'intersection') {
    const storeSet = new Set(storeRoles)
    return legacyRoles.filter((role) => storeSet.has(role))
  }
  return [...storeRoles]
}

function sameRoleSet(a: readonly string[], b: readonly string[]): boolean {
  return a.length === b.length && a.every((role, index) => role === b[index])
}

function safeLegacyRoles(fn: (() => readonly string[] | null | undefined) | undefined): string[] {
  if (!fn) return []
  try {
    const value = fn()
    if (!Array.isArray(value)) return []
    return [...new Set(value.filter((role): role is string => typeof role === 'string' && ROLE_NAME_RE.test(role)))].sort()
  } catch {
    return []
  }
}

function safeLegacyDecision(fn: () => boolean): boolean {
  try { return fn() === true } catch { return false }
}

function safeLegacyValue(fn: (() => { found: boolean; value?: unknown }) | undefined): { found: boolean; value?: unknown } {
  if (!fn) return { found: false }
  try {
    const value = fn()
    return value?.found === true ? { found: true, value: value.value } : { found: false }
  } catch {
    return { found: false }
  }
}
