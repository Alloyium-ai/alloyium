#!/usr/bin/env bun
import { join } from 'node:path'
import { randomUUID } from 'node:crypto'
import { readFile } from 'node:fs/promises'
import { RedisClient } from 'bun'
import { runtimeConfigConnectionUrls, RuntimeConfigUrlError, splitRuntimeConfigInlineFlag } from '../src/runtime/runtime_config_connection_urls.ts'
import {
  PostgresRuntimeConfigRepository,
  RuntimeConfigAdminService,
  RuntimeConfigValidationError,
  type SurfacePinOptions,
} from '../src/runtime/runtime_config_control_plane.ts'
import { RedisRuntimeConfigProjection } from '../src/runtime/runtime_config_projection.ts'
import { CODEX_BUDGET_MAX_PCT_CONFIG_KEY, parseCodexBudgetMaxPct, redactRuntimeConfigOutput, RuntimeConfigApplicationDiagnostic, type ConfigProvenance, type MigrationMode, type RuntimeAclRule, type RuntimeConfigEntry, type RuntimeProject } from '../src/runtime/runtime_config_plane.ts'
import { readImportJson } from '../src/runtime/runtime_config_import_io.ts'
import { runtimeConfigErrorCode } from '../src/runtime/runtime_config_import_credentials.ts'
import { RuntimeConfigImportError } from '../src/runtime/runtime_config_import_error.ts'
import { checkLegacyImportDocument, type LegacyImportDocument } from '../src/runtime/runtime_config_import.ts'
import { runLegacyGenerate, LEGACY_GENERATE_FLAGS } from './runtime_config_legacy_generate.ts'
import { authenticateRuntimeConfigAdmin, authorizeRuntimeConfigAdmin, type RuntimeConfigAdminRequest } from '../src/runtime/runtime_config_admin_auth.ts'
import { loadRuntimeConfigProjectionSigner, loadRuntimeConfigTrust, runtimeConfigCryptoHoldTimeoutMs } from '../src/runtime/runtime_config_trust.ts'

/** Forward the existing guarded publication metadata without changing its wire schema. */
export function artifactDigestsFlag(flags: Map<string,string|true>): Record<string,string> | undefined {
 const raw=flags.get('artifact-digests-json')
 if(raw===undefined)return undefined
 if(typeof raw!=='string'||raw.length>65536)throw new Error('bad_artifact_digests')
 let value:unknown;try{value=JSON.parse(raw)}catch{throw new Error('bad_artifact_digests')}
 if(!value||typeof value!=='object'||Array.isArray(value)||Object.keys(value).length>256)throw new Error('bad_artifact_digests')
 for(const [key,digest] of Object.entries(value))if(!/^[a-z0-9][a-z0-9._-]{0,127}$/.test(key)||typeof digest!=='string'||!/^[a-f0-9]{64}$/.test(digest))throw new Error('bad_artifact_digests')
 return value as Record<string,string>
}

type Flags = Map<string, string | true>

/** Groups whose second token is the action. `migrate` has no action. */
const GROUPS_WITH_ACTIONS = new Set(['revision', 'config', 'acl', 'project', 'migration', 'projection', 'legacy', 'freshness', 'codex-budget'])

type UsageEntry = { command: string; summary: string; flags: readonly string[] }

const ACL_RULE_FLAGS: readonly string[] = ['--revision <n>', '--rule-id <id>', '--subject <pattern>', '--target <pattern>', '--capability <capability>', '--valid-from <iso>', '--valid-until <iso>', '--source-ref <ref>', '--recorded-at <iso>']

const USAGE_ENTRIES: readonly UsageEntry[] = [
  { command: 'codex-budget bootstrap', summary: 'Seed a missing global Codex ceiling without replacing active policy. Queue the revision for the outbox projector.', flags: ['--seed-file <path>   JSON budget number', '--initial-policy <path>   reviewed complete import document, required only for a new deployment'] },
  { command: 'migrate', summary: 'Apply every file in migrations/ in name order. A recorded file is skipped, never re-run.', flags: ['--file <path>   apply this one file instead; refused when a later migration is already recorded'] },
  { command: 'revision begin', summary: 'Open a draft revision.', flags: ['--source-release <ref>', '--source-commit <sha>', '--artifact-digests-json <json>', '--authorization-stale-ms <ms>', '--configuration-stale-ms <ms>', '--project-mode <legacy|shadow|intersection|store>'] },
  { command: 'revision validate', summary: 'Validate a draft revision. Refuses a draft that leaves a registered surface unpinned.', flags: ['--revision <n>', '--allow-missing-surfaces   accept a draft that pins only some surfaces (an absent surface denies)'] },
  { command: 'revision commit', summary: 'Commit a validated revision.', flags: ['--revision <n>'] },
  { command: 'revision inspect', summary: 'Print one revision document.', flags: ['--revision <n>'] },
  { command: 'revision rollback', summary: 'Clone a committed revision and commit the clone. Refuses a source that leaves a registered surface unpinned.', flags: ['--source-revision <n>', '--source-release <ref>', '--source-commit <sha>', '--allow-missing-surfaces   accept a source that pins only some surfaces (an absent surface denies)'] },
  { command: 'config set', summary: 'Write one config entry into a draft revision.', flags: ['--revision <n>', '--entry-id <id>', '--key <config-key>', '--value-json <json>', '--subject <pattern>', '--target <pattern>', '--valid-from <iso>', '--valid-until <iso>', '--source-ref <ref>', '--recorded-at <iso>'] },
  { command: 'config remove', summary: 'Remove one config entry from a draft revision.', flags: ['--revision <n>', '--entry-id <id>'] },
  { command: 'project put', summary: 'Write one project into a draft revision.', flags: ['--revision <n>', '--project-id <id>', '--external-id <taskboard-id>', '--name <name>', '--repo-url <url>', '--base-ref <ref>', '--policy-ref <ref>', '--workspace-selector <path>', '--roles <comma-list>', '--enabled <bool>', '--valid-from <iso>', '--valid-until <iso>', '--source-ref <ref>', '--recorded-at <iso>'] },
  { command: 'project remove', summary: 'Remove one project from a draft revision.', flags: ['--revision <n>', '--project-id <id>'] },
  { command: 'acl grant', summary: 'Add an allow rule to a draft revision.', flags: ACL_RULE_FLAGS },
  { command: 'acl deny', summary: 'Add a deny rule to a draft revision.', flags: ACL_RULE_FLAGS },
  { command: 'acl revoke', summary: 'Remove one ACL rule from a draft revision.', flags: ['--revision <n>', '--rule-id <id>'] },
  { command: 'migration set', summary: 'Set the migration mode of one surface, or of the project registry.', flags: ['--revision <n>', '--surface <surface>   omit for the project registry', '--mode <legacy|shadow|intersection|store>'] },
  { command: 'projection rebuild', summary: 'Request a projection rebuild.', flags: ['--revision <n>   default: the committed revision'] },
  { command: 'projection inspect', summary: 'Print projection drift and the active revision.', flags: [] },
  { command: 'legacy generate', summary: 'Build the legacy import document from host sources. Offline: no database, no Redis, no credential.', flags: LEGACY_GENERATE_FLAGS },
  { command: 'legacy import', summary: 'Validate a reviewed legacy document offline, or import it into a draft revision.', flags: ['--revision <n>   required unless --validate-only', '--file <reviewed-json>', '--deployment <id>   required for --validate-only', '--validate-only   validate without a database, Redis, or an admin credential', '--allow-missing-surfaces   accept a document that pins only some surfaces (an absent surface denies)'] },
  { command: 'freshness set', summary: 'Set the freshness bounds of a draft revision.', flags: ['--revision <n>', '--authorization-stale-ms <ms>', '--configuration-stale-ms <ms>'] },
]

const COMMON_FLAGS: readonly string[] = [
  '--database-url-file <path>   or DATABASE_URL_FILE. Private URL file (maximum 16 KiB)',
  '--redis-url-file <path>   or REDIS_URL_FILE. Connected commands except migrate need it',
  '--database-url <url> / DATABASE_URL, --redis-url <url> / REDIS_URL: unmanaged hosts only',
  'File and raw URL inputs conflict and are refused. ALLOYIUM_CONTRACT_REQUIRED=1 requires files',
  '--deployment <id>   or ALLOYIUM_DEPLOYMENT_ID',
  '--reason <text>   required for connected commands',
  '--request-id <uuid>   default: generated',
]

const USAGE_ENVIRONMENT: readonly string[] = [
  'DATABASE_URL_FILE, REDIS_URL_FILE, ALLOYIUM_CONTRACT_REQUIRED',
  'DATABASE_URL, REDIS_URL (unmanaged only), ALLOYIUM_DEPLOYMENT_ID, RUNTIME_CONFIG_TRUST_FILE',
  'RUNTIME_CONFIG_ADMIN_CREDENTIAL_FILE, RUNTIME_CONFIG_PROJECTION_SIGNING_KEY_ID',
  'RUNTIME_CONFIG_PROJECTION_SIGNING_KEY_FILE',
  'Help needs no environment variable and no connection.',
]

const HELP_WORDS = new Set(['help', '--help', '-h'])
const HELP_FLAGS = new Set(['--help', '-h'])
const KNOWN_GROUPS = new Set(USAGE_ENTRIES.map((entry) => entry.command.split(' ')[0]))
const MIGRATIONS_DIR = join(import.meta.dir, '..', 'migrations')

export async function main(argv: string[]): Promise<void> {
  try {
    await execute(argv)
  } catch (error) {
    // Driver errors may carry the connection options or server-controlled text. Keep
    // application diagnostics, but never expose an unknown driver's error object.
    if (error instanceof RuntimeConfigUrlError || error instanceof RuntimeConfigValidationError
      || error instanceof RuntimeConfigImportError || error instanceof CommandInputError
      || error instanceof PositionalMigrationError || error instanceof RuntimeConfigApplicationDiagnostic) throw error
    const roleDiagnostic = RuntimeConfigPlaneRoleDiagnostic.fromServer(error)
    if (roleDiagnostic) throw roleDiagnostic
    const message = error instanceof Error ? error.message : ''
    if (runtimeConfigErrorCode(message)) throw new Error(message)
    throw new Error('runtime_config_failed')
  }
}

async function execute(argv: string[]): Promise<void> {
  // Help runs before every guard: no database URL, no deployment, no trust file, no
  // credential file and no connection.
  const usageScope = requestedUsageScope(argv)
  if (usageScope) {
    const usage = usageText(usageScope)
    // An unknown command is an error, also when help is asked for it: a caller that scripts
    // `help <typo>` must not read exit 0 as "that command exists".
    if (!usage.known) throw new CommandInputError('unknown_runtime_config_command', usageScope.join(' '))
    process.stdout.write(`${usage.text}\n`)
    return
  }
  const [group, second, ...rest] = argv
  if (!KNOWN_GROUPS.has(group ?? '')) throw new CommandInputError('unknown_runtime_config_command', group ?? '')
  // `migrate` takes no action. Its second token is the first flag in the documented form
  // (`migrate --reason <change-reason> --request-id <uuid>`), which the old code consumed as
  // a discarded action and then refused as an argument. A group with an action keeps the
  // second token as the action. A group without an action refuses a positional, except the
  // `_` placeholder the plane canary passes, so a migration file path outside `--file` is an
  // error and never a silent default apply.
  const takesAction = GROUPS_WITH_ACTIONS.has(group ?? '')
  const action = takesAction ? second : undefined
  const flags = parseFlags(takesAction ? rest : flagArgumentsWithoutAction(second, rest))
  if (flags.has('actor')) throw new Error('caller_asserted_actor_forbidden')
  // `legacy generate` reads host files and writes one JSON document. It runs before every
  // connection guard: a host that holds the legacy sources has no database, no Redis
  // authority and no admin credential, and the generated document is reviewed before import.
  if (group === 'legacy' && action === 'generate') {
    output(await runLegacyGenerate(flags), true)
    return
  }
  if (group === 'legacy' && action === 'import' && flags.has('validate-only')) {
    const deploymentId = required(stringFlag(flags, 'deployment') ?? process.env.ALLOYIUM_DEPLOYMENT_ID, 'deployment_required')
    const document = checkLegacyImportDocument(readImportJson(required(stringFlag(flags, 'file'), 'file_required')), {
      allowMissingSurfaces: flags.has('allow-missing-surfaces'), deploymentId,
    })
    output({ ok: true, action: 'legacy.import.validate', config_count: document.config.length, project_count: document.projects.length, acl_count: document.acl_rules.length })
    return
  }
  // Ticket 12623: refuse an invalid crypto hold deadline before any connection or file read.
  // The connection URL helper can read URL files, so this check stays first.
  const cryptoHoldTimeoutMs = runtimeConfigCryptoHoldTimeoutMs()
  const { databaseUrl, redisUrl } = runtimeConfigConnectionUrls({ flags, requireRedis: group !== 'migrate' })
  const deploymentId = required(stringFlag(flags, 'deployment') ?? process.env.ALLOYIUM_DEPLOYMENT_ID, 'deployment_required')
  const trustPath = required(process.env.RUNTIME_CONFIG_TRUST_FILE, 'runtime_config_trust_file_required')
  const credentialPath = required(process.env.RUNTIME_CONFIG_ADMIN_CREDENTIAL_FILE, 'runtime_config_admin_credential_file_required')
  const trust = await loadRuntimeConfigTrust(trustPath, cryptoHoldTimeoutMs)
  const principal = await authenticateRuntimeConfigAdmin(
    parseJson(await readFile(credentialPath, 'utf8')),
    trust.adminVerifier,
    Date.now(),
    trust.adminMaxClockSkewMs,
  )
  const request: RuntimeConfigAdminRequest = {
    principal,
    request_id: stringFlag(flags, 'request-id') ?? randomUUID(),
    reason: required(stringFlag(flags, 'reason'), 'reason_required'),
  }
  const repository = new PostgresRuntimeConfigRepository(databaseUrl)
  try {
    if (group === 'migrate') {
      authorizeRuntimeConfigAdmin(request, deploymentId, 'runtime-config.migrate')
      const file = stringFlag(flags, 'file')
      const result = file ? await repository.migrate(file) : await repository.migrateAll(MIGRATIONS_DIR)
      output({ ok: true, action: 'migrate', source: file ?? MIGRATIONS_DIR, ...result })
      return
    }

    const signer = await loadRuntimeConfigProjectionSigner(
      required(process.env.RUNTIME_CONFIG_PROJECTION_SIGNING_KEY_ID, 'runtime_config_projection_signing_key_id_required'),
      required(process.env.RUNTIME_CONFIG_PROJECTION_SIGNING_KEY_FILE, 'runtime_config_projection_signing_key_file_required'),
      cryptoHoldTimeoutMs,
    )
    const redis = new RedisClient(redisUrl!)
    const admin = new RuntimeConfigAdminService(repository, new RedisRuntimeConfigProjection(redis, deploymentId, signer, trust.projectionVerifier))
    try {
      await runCommand(admin, request, deploymentId, group, action, flags)
    } finally {
      redis.close()
    }
  } finally {
    await repository.close()
  }
}

export async function runCommand(admin: RuntimeConfigAdminService, request: RuntimeConfigAdminRequest, deploymentId: string, group: string | undefined, action: string | undefined, flags: Flags): Promise<void> {
  if (group === 'codex-budget' && action === 'bootstrap') {
    const seedPath = required(stringFlag(flags, 'seed-file'), 'seed_file_required')
    const policyPath = stringFlag(flags, 'initial-policy')
    const initialPolicy = policyPath
      ? checkLegacyImportDocument(readImportJson(policyPath), { deploymentId }) : undefined
    output({ ok: true, action: 'codex-budget.bootstrap', ...await bootstrapCodexBudget(
      admin, request, deploymentId, readImportJson(seedPath), seedPath, initialPolicy,
    ) })
    return
  }
  if (group === 'legacy' && action === 'import') {
    const revision = requiredInt(flags, 'revision')
    // A surface absent from a trusted snapshot denies, so a partial pin set is refused here,
    // before any row is written. The flag exists for a deliberate partial draft only.
    const document = checkLegacyImportDocument(readImportJson(required(stringFlag(flags, 'file'), 'file_required')), { allowMissingSurfaces: flags.has('allow-missing-surfaces'), deploymentId })
    for (const entry of document.config) await admin.putConfig(request, deploymentId, revision, entry)
    for (const project of document.projects) await admin.putProject(request, deploymentId, revision, project)
    for (const rule of document.acl_rules) await admin.putAclRule(request, deploymentId, revision, rule)
    if (document.freshness) await admin.setFreshness(request, deploymentId, revision, document.freshness)
    if (document.migration?.project_registry) await admin.setMigrationMode(request, deploymentId, revision, null, document.migration.project_registry)
    for (const [surface, mode] of Object.entries(document.migration?.surfaces ?? {})) await admin.setMigrationMode(request, deploymentId, revision, surface, mode as MigrationMode)
    output({ ok: true, action: 'legacy.import', revision, config_count: document.config.length, project_count: document.projects.length, acl_count: document.acl_rules.length })
    return
  }
  if (group === 'revision' && action === 'begin') {
    const initialAuthorizationStale = optionalNonNegativeInt(flags, 'authorization-stale-ms')
    const initialConfigurationStale = optionalNonNegativeInt(flags, 'configuration-stale-ms')
    const mode = optionalMigrationMode(flags, 'project-mode')
    const requestedArtifacts = artifactDigestsFlag(flags)
    let parent: number | null | undefined
    let artifacts: Record<string,string> | undefined
    if (requestedArtifacts) {
      parent = (await admin.inspectProjection(request, deploymentId)).active_revision
      const active = parent === null ? null : await admin.inspect(request, deploymentId, parent)
      if (parent !== null && !active) throw new Error('runtime_config_active_revision_changed')
      artifacts = { ...(active?.metadata.artifact_digests ?? {}), ...requestedArtifacts }
    }
    const metadata = await admin.begin(request, {
      deployment_id: deploymentId,
      ...(stringFlag(flags, 'source-release') ? { source_release: stringFlag(flags, 'source-release') } : {}),
      ...(stringFlag(flags, 'source-commit') ? { source_commit: stringFlag(flags, 'source-commit') } : {}),
      ...(initialAuthorizationStale != null && initialConfigurationStale != null
        ? { initial_freshness: { authorization_stale_after_ms: initialAuthorizationStale, configuration_stale_after_ms: initialConfigurationStale } }
        : {}),
      ...(mode ? { initial_project_registry_mode: mode } : {}),
      ...(artifacts ? { artifact_digests: artifacts } : {}),
    })
    if (parent !== undefined && metadata.parent_revision !== parent) throw new Error('runtime_config_active_revision_changed')
    output({ ok: true, action: 'revision.begin', revision: metadata.revision, state: metadata.state })
    return
  }
  if (group === 'revision' && action === 'validate') {
    // The service refuses a draft that leaves a registered surface unpinned (an absent surface
    // denies); the flag states that a partial draft is intended.
    output({ ok: true, action: 'revision.validate', ...(await admin.validate(request, deploymentId, requiredInt(flags, 'revision'), surfacePinOptions(flags))) })
    return
  }
  if (group === 'revision' && action === 'commit') {
    output({ ok: true, action: 'revision.commit', ...(await admin.commit(request, deploymentId, requiredInt(flags, 'revision'))) })
    return
  }
  if (group === 'revision' && action === 'inspect') {
    const document = await admin.inspect(request, deploymentId, requiredInt(flags, 'revision'))
    output({ ok: !!document, action: 'revision.inspect', document })
    return
  }
  if (group === 'projection' && action === 'rebuild') {
    const revision = optionalPositiveInt(flags, 'revision')
    output({ ok: true, action: 'projection.rebuild', ...(await admin.rebuild(request, deploymentId, revision ?? undefined)) })
    return
  }
  if (group === 'projection' && action === 'inspect') {
    output({ ok: true, action: 'projection.inspect', ...(await admin.inspectProjection(request, deploymentId)) })
    return
  }
  if (group === 'revision' && action === 'rollback') {
    output({
      ok: true,
      action: 'revision.rollback',
      ...(await admin.rollback(request, {
        deployment_id: deploymentId,
        source_revision: requiredInt(flags, 'source-revision'),
        ...(stringFlag(flags, 'source-release') ? { source_release: stringFlag(flags, 'source-release') } : {}),
        ...(stringFlag(flags, 'source-commit') ? { source_commit: stringFlag(flags, 'source-commit') } : {}),
      }, surfacePinOptions(flags))),
    })
    return
  }
  if (group === 'config' && action === 'set') {
    const provenance = provenanceFromFlags(flags)
    const entry: RuntimeConfigEntry = {
      entry_id: required(stringFlag(flags, 'entry-id'), 'entry_id_required'),
      key: required(stringFlag(flags, 'key'), 'key_required'),
      value: parseJson(required(stringFlag(flags, 'value-json'), 'value_json_required')),
      ...(stringFlag(flags, 'subject') ? { subject_pattern: stringFlag(flags, 'subject') } : {}),
      ...(stringFlag(flags, 'target') ? { target_pattern: stringFlag(flags, 'target') } : {}),
      ...validityFromFlags(flags),
      provenance,
    }
    await admin.putConfig(request, deploymentId, requiredInt(flags, 'revision'), entry)
    output({ ok: true, action: 'config.set', entry_id: entry.entry_id })
    return
  }
  if (group === 'config' && action === 'remove') {
    const removed = await admin.removeConfig(request, deploymentId, requiredInt(flags, 'revision'), required(stringFlag(flags, 'entry-id'), 'entry_id_required'))
    output({ ok: true, action: 'config.remove', removed })
    return
  }
  if (group === 'project' && action === 'put') {
    const project: RuntimeProject = {
      project_id: required(stringFlag(flags, 'project-id'), 'project_id_required'),
      ...(optionalPositiveInt(flags, 'external-id') != null ? { external_id: optionalPositiveInt(flags, 'external-id')! } : {}),
      name: required(stringFlag(flags, 'name'), 'name_required'),
      repo_url: required(stringFlag(flags, 'repo-url'), 'repo_url_required'),
      base_ref: required(stringFlag(flags, 'base-ref'), 'base_ref_required'),
      policy_ref: required(stringFlag(flags, 'policy-ref'), 'policy_ref_required'),
      workspace_selector: required(stringFlag(flags, 'workspace-selector'), 'workspace_selector_required'),
      role_access: csvFlag(flags, 'roles'),
      enabled: booleanFlag(flags, 'enabled', true),
      ...validityFromFlags(flags),
      provenance: provenanceFromFlags(flags),
    }
    await admin.putProject(request, deploymentId, requiredInt(flags, 'revision'), project)
    output({ ok: true, action: 'project.put', project_id: project.project_id })
    return
  }
  if (group === 'project' && action === 'remove') {
    const removed = await admin.removeProject(request, deploymentId, requiredInt(flags, 'revision'), required(stringFlag(flags, 'project-id'), 'project_id_required'))
    output({ ok: true, action: 'project.remove', removed })
    return
  }
  if (group === 'acl' && (action === 'grant' || action === 'deny')) {
    const rule: RuntimeAclRule = {
      rule_id: required(stringFlag(flags, 'rule-id'), 'rule_id_required'),
      subject_pattern: required(stringFlag(flags, 'subject'), 'subject_required'),
      target_pattern: required(stringFlag(flags, 'target'), 'target_required'),
      capability_pattern: required(stringFlag(flags, 'capability'), 'capability_required'),
      effect: action === 'grant' ? 'allow' : 'deny',
      ...validityFromFlags(flags),
      provenance: provenanceFromFlags(flags),
    }
    await admin.putAclRule(request, deploymentId, requiredInt(flags, 'revision'), rule)
    output({ ok: true, action: `acl.${action}`, rule_id: rule.rule_id })
    return
  }
  if (group === 'acl' && action === 'revoke') {
    const removed = await admin.removeAclRule(request, deploymentId, requiredInt(flags, 'revision'), required(stringFlag(flags, 'rule-id'), 'rule_id_required'))
    output({ ok: true, action: 'acl.revoke', removed })
    return
  }
  if (group === 'migration' && action === 'set') {
    const surface = stringFlag(flags, 'surface') ?? null
    await admin.setMigrationMode(request, deploymentId, requiredInt(flags, 'revision'), surface, requiredMigrationMode(flags, 'mode'))
    output({ ok: true, action: 'migration.set', surface })
    return
  }
  if (group === 'freshness' && action === 'set') {
    await admin.setFreshness(request, deploymentId, requiredInt(flags, 'revision'), {
      authorization_stale_after_ms: requiredNonNegativeInt(flags, 'authorization-stale-ms'),
      configuration_stale_after_ms: requiredNonNegativeInt(flags, 'configuration-stale-ms'),
    })
    output({ ok: true, action: 'freshness.set' })
    return
  }
  throw new Error('unknown_runtime_config_command')
}

/** Seed through the authenticated authoring service; never overwrite an operator's ceiling. */
export async function bootstrapCodexBudget(
  admin: RuntimeConfigAdminService,
  request: RuntimeConfigAdminRequest,
  deploymentId: string,
  seed: unknown,
  sourceRef: string,
  initialPolicy?: LegacyImportDocument,
): Promise<{ revision: number; seeded: boolean }> {
  const value = parseCodexBudgetMaxPct(seed)
  if (value === null) throw new Error('bad_codex_budget_max_pct:seed')
  const state = await admin.inspectProjection(request, deploymentId)
  if (state.db_revision !== state.active_revision) throw new Error('runtime_config_projection_pending')
  const current = state.active_revision === null ? null : await admin.inspect(request, deploymentId, state.active_revision)
  if (state.active_revision !== null && !current) throw new Error('runtime_config_revision_missing')
  const existing = current?.config.find((entry) => entry.key === CODEX_BUDGET_MAX_PCT_CONFIG_KEY
    && (!entry.subject_pattern || entry.subject_pattern === '*')
    && (!entry.target_pattern || entry.target_pattern === '*')
    && !entry.valid_from && !entry.valid_until)
  if (existing) {
    if (parseCodexBudgetMaxPct(existing.value) === null) throw new Error('bad_codex_budget_max_pct:active')
    if (state.drift) throw new Error('runtime_config_projection_drift')
    return { revision: state.active_revision!, seeded: false }
  }
  if (!current && !initialPolicy) throw new Error('runtime_config_initial_policy_required')
  // Stable entry identity is part of the bootstrap protocol, so repeated init cannot
  // accumulate duplicate defaults. Refuse a collision rather than replacing scoped policy.
  const entryId = 'codex-budget-max-pct'
  if ([...(current?.config ?? []), ...(!current ? initialPolicy?.config ?? [] : [])]
    .some((entry) => entry.entry_id === entryId || (!current && entry.key === CODEX_BUDGET_MAX_PCT_CONFIG_KEY))) {
    throw new Error('runtime_config_budget_seed_conflict')
  }
  const draft = await admin.begin(request, {
    deployment_id: deploymentId,
    ...(!current ? { initial_freshness: initialPolicy!.freshness,
      initial_project_registry_mode: initialPolicy!.migration.project_registry } : {}),
  })
  // begin clones the active policy at call time, after the absence checks above.
  // Refuse a changed parent before writing; commit's CAS also guards later edits.
  if (draft.parent_revision !== state.active_revision) throw new Error('runtime_config_parent_conflict')
  const cloned = await admin.inspect(request, deploymentId, draft.revision)
  if (!cloned) throw new Error('runtime_config_revision_missing')
  // A retried request can reuse an existing draft. Inspect its actual contents
  // before any initial-policy import or seed write, preserving all collisions.
  if (cloned.config.some((entry) => entry.entry_id === entryId
    || (entry.key === CODEX_BUDGET_MAX_PCT_CONFIG_KEY
      && (!entry.subject_pattern || entry.subject_pattern === '*')
      && (!entry.target_pattern || entry.target_pattern === '*')
      && !entry.valid_from && !entry.valid_until))) {
    throw new Error('runtime_config_budget_seed_conflict')
  }
  if (!current) {
    for (const [surface, mode] of Object.entries(initialPolicy!.migration.surfaces)) {
      await admin.setMigrationMode(request, deploymentId, draft.revision, surface, mode)
    }
    for (const entry of initialPolicy!.config) await admin.putConfig(request, deploymentId, draft.revision, entry)
    for (const project of initialPolicy!.projects) await admin.putProject(request, deploymentId, draft.revision, project)
    for (const rule of initialPolicy!.acl_rules) await admin.putAclRule(request, deploymentId, draft.revision, rule)
  }
  await admin.putConfig(request, deploymentId, draft.revision, {
    entry_id: entryId, key: CODEX_BUDGET_MAX_PCT_CONFIG_KEY, value,
    provenance: { actor_id: request.principal.subject_id, reason: request.reason,
      source_ref: sourceRef, recorded_at: new Date().toISOString() },
  })
  await admin.validate(request, deploymentId, draft.revision)
  await admin.commit(request, deploymentId, draft.revision)
  return { revision: draft.revision, seeded: true }
}

function surfacePinOptions(flags: Flags): SurfacePinOptions {
  return { allowMissingSurfaces: flags.has('allow-missing-surfaces') }
}

function provenanceFromFlags(flags: Flags): ConfigProvenance {
  return {
    actor_id: 'authenticated-admin',
    reason: 'authenticated operation',
    ...(stringFlag(flags, 'source-ref') ? { source_ref: stringFlag(flags, 'source-ref') } : {}),
    recorded_at: stringFlag(flags, 'recorded-at') ?? new Date().toISOString(),
  }
}

function validityFromFlags(flags: Flags): { valid_from?: string; valid_until?: string } {
  return { ...(stringFlag(flags, 'valid-from') ? { valid_from: stringFlag(flags, 'valid-from') } : {}), ...(stringFlag(flags, 'valid-until') ? { valid_until: stringFlag(flags, 'valid-until') } : {}) }
}

function parseFlags(args: string[]): Flags {
  const flags: Flags = new Map()
  for (let i = 0; i < args.length; i++) {
    const token = args[i]
    if (!token.startsWith('--') || token.length < 3) throw new CommandInputError('bad_argument', token)
    const [name, inline] = splitRuntimeConfigInlineFlag(token.slice(2))
    if (inline !== undefined) { flags.set(name, inline); continue }
    const next = args[i + 1]
    if (next != null && !next.startsWith('--')) { flags.set(name, next); i++; continue }
    flags.set(name, true)
  }
  return flags
}

function stringFlag(flags: Flags, name: string): string | undefined { const value = flags.get(name); return typeof value === 'string' ? value : undefined }

// A group without an action (`migrate`) accepts its second token as the first flag. The one
// positional it accepts is the `_` placeholder the plane canary passes; any other positional is
// refused, so `migrate <file.sql>` cannot be read as the default apply.
const POSITIONAL_PLACEHOLDER = '_'
function flagArgumentsWithoutAction(second: string | undefined, rest: string[]): string[] {
  if (second === undefined) return []
  if (second.startsWith('--')) return [second, ...rest]
  if (second === POSITIONAL_PLACEHOLDER) return rest
  throw new PositionalMigrationError(second)
}

function requestedUsageScope(argv: readonly string[]): string[] | null {
  // `help` is a help word only in the command position, so a flag value that happens to be
  // the word "help" still runs the command. Likewise `-h` or `--help` counts only in a flag
  // position: the token after a value-taking flag is that flag's value (the same rule as
  // parseFlags), so `--reason -h` runs the command with the reason `-h`.
  if (HELP_WORDS.has(argv[0] ?? '')) return leadingCommandTokens(argv.slice(1))
  for (let i = 0; i < argv.length; i++) {
    const token = argv[i]
    if (HELP_FLAGS.has(token)) return leadingCommandTokens(argv.slice(0, i))
    if (token.startsWith('--') && !token.includes('=') && argv[i + 1] != null && !argv[i + 1].startsWith('--')) i++
  }
  return null
}

function leadingCommandTokens(tokens: readonly string[]): string[] {
  const scope: string[] = []
  for (const token of tokens) {
    if (token.startsWith('-')) break
    scope.push(token)
  }
  return scope
}

function usageText(scope: readonly string[]): { known: boolean; text: string } {
  const wanted = scope.join(' ')
  const entries = wanted.length === 0 ? [] : USAGE_ENTRIES.filter((entry) => entry.command === wanted || entry.command.startsWith(`${wanted} `))
  if (entries.length > 0) return { known: true, text: entries.map(entryUsage).join('\n\n') }
  return wanted.length === 0 ? { known: true, text: rootUsage() } : { known: false, text: `unknown command: ${wanted}` }
}

function rootUsage(): string {
  return [
    'alloyium runtime-config control plane',
    '',
    'usage: bun run runtime-config <command> [<action>] [flags]',
    '       bun run runtime-config --help',
    '       bun run runtime-config help [<command> [<action>]]',
    '',
    'commands:',
    ...USAGE_ENTRIES.map((entry) => `  ${entry.command.padEnd(20)} ${entry.summary}`),
    '',
    'common flags:',
    ...COMMON_FLAGS.map((flag) => `  ${flag}`),
    '',
    'environment:',
    ...USAGE_ENVIRONMENT.map((line) => `  ${line}`),
  ].join('\n')
}

function entryUsage(entry: UsageEntry): string {
  return [
    `usage: bun run runtime-config ${entry.command} [flags]`,
    '',
    entry.summary,
    '',
    'flags:',
    ...(entry.flags.length > 0 ? entry.flags : ['  no command-specific flag']).map((flag) => `  ${flag}`),
    ...COMMON_FLAGS.map((flag) => `  ${flag}`),
  ].join('\n')
}

function csvFlag(flags: Flags, name: string): string[] { return (stringFlag(flags, name) ?? '').split(',').map((value) => value.trim()).filter(Boolean) }
function required(value: string | undefined, code: string): string { if (!value) throw new Error(code); return value }
function requiredInt(flags: Flags, name: string): number { const value = optionalPositiveInt(flags, name); if (value == null) throw new Error(`${name.replaceAll('-', '_')}_required`); return value }
function optionalPositiveInt(flags: Flags, name: string): number | null { const raw = stringFlag(flags, name); if (raw == null) return null; const value = Number(raw); if (!Number.isInteger(value) || value <= 0) throw new Error(`bad_${name}`); return value }
function optionalNonNegativeInt(flags: Flags, name: string): number | null { const raw = stringFlag(flags, name); if (raw == null) return null; const value = Number(raw); if (!Number.isInteger(value) || value < 0 || value > 2_147_483_647) throw new Error(`bad_${name}`); return value }
function requiredNonNegativeInt(flags: Flags, name: string): number { const value = optionalNonNegativeInt(flags, name); if (value == null) throw new Error(`${name.replaceAll('-', '_')}_required`); return value }
function booleanFlag(flags: Flags, name: string, fallback: boolean): boolean { const raw = stringFlag(flags, name); if (raw == null) return flags.has(name) ? true : fallback; if (['1', 'true', 'yes', 'on'].includes(raw)) return true; if (['0', 'false', 'no', 'off'].includes(raw)) return false; throw new Error(`bad_${name}`) }
function optionalMigrationMode(flags: Flags, name: string): MigrationMode | null { const raw = stringFlag(flags, name); if (raw == null) return null; if (!['legacy', 'shadow', 'intersection', 'store'].includes(raw)) throw new Error(`bad_${name}`); return raw as MigrationMode }
function requiredMigrationMode(flags: Flags, name: string): MigrationMode { const value = optionalMigrationMode(flags, name); if (!value) throw new Error(`${name}_required`); return value }
function parseJson(raw: string): unknown { try { return JSON.parse(raw) } catch { throw new Error('bad_value_json') } }
function output(value: unknown, generatedReport = false): void { console.log(JSON.stringify(redactRuntimeConfigOutput(value, generatedReport, generatedReport ? 'import-report' : 'other'), null, 2)) }

class PositionalMigrationError extends Error {
  constructor(readonly source: string) {
    super('migrate_positional_rejected')
  }
}

class CommandInputError extends Error {
  constructor(readonly code: 'unknown_runtime_config_command' | 'bad_argument', readonly detail: string) {
    super(code)
  }
}

// These are the complete local role/attribute diagnostics emitted by the plane migration.
// Look up an exact SQLSTATE/message pair, then retain the local string, never driver text.
const PLANE_ROLE_DIAGNOSTICS = new Map<string, string>()
for (const role of ['alloyium_runtime_config_reader', 'alloyium_runtime_config_author', 'alloyium_runtime_config_projector']) {
  const failures = [
    ['42704', 'runtime_config_role_missing'],
    ...['membership', 'admin_grant', 'owns_objects'].map(kind => ['42501', `runtime_config_role_${kind}`]),
    ...['LOGIN', 'SUPERUSER', 'CREATEROLE', 'CREATEDB', 'REPLICATION', 'BYPASSRLS']
      .map(attribute => ['42501', 'runtime_config_role_unsafe', attribute]),
  ]
  for (const [sqlstate, code, attribute] of failures) {
    const localMessage = `${code}:${role}${attribute ? `:${attribute}` : ''} ; see docs/runbooks/runtime-config-postgres-platform.md#role-model`
    PLANE_ROLE_DIAGNOSTICS.set(`${sqlstate}:${localMessage}`, localMessage)
  }
}

/** A role failure reconstructed entirely from fixed local diagnostic strings. */
export class RuntimeConfigPlaneRoleDiagnostic extends Error {
  private constructor(message: string) {
    super(message)
    this.name = 'RuntimeConfigPlaneRoleDiagnostic'
  }

  static fromServer(error: unknown): RuntimeConfigPlaneRoleDiagnostic | null {
    if (!(error instanceof Error)) return null
    const sqlstate = (error as Error & { errno?: unknown }).errno
    if (typeof sqlstate !== 'string') return null
    const message = PLANE_ROLE_DIAGNOSTICS.get(`${sqlstate}:${error.message}`)
    return message === undefined ? null : new RuntimeConfigPlaneRoleDiagnostic(message)
  }
}

/** Keep the typed error separate from an operator-supplied migration path. */
export function outputError(error: unknown): void {
  if (error instanceof RuntimeConfigUrlError) {
    console.error(JSON.stringify({ ok: false, error: error.code }))
    return
  }
  const errors = error instanceof RuntimeConfigValidationError ? error.errors : undefined
  const message = error instanceof Error ? error.message : String(error)
  const code = error instanceof RuntimeConfigApplicationDiagnostic ? error.code
    : error instanceof RuntimeConfigValidationError ? 'runtime_config_validation_failed'
    : runtimeConfigErrorCode(error instanceof RuntimeConfigImportError || error instanceof CommandInputError ? error.code : message) ?? 'runtime_config_failed'
  const detail = error instanceof CommandInputError ? `${code}:${error.detail}`
    : error instanceof RuntimeConfigValidationError || error instanceof RuntimeConfigImportError
      || error instanceof RuntimeConfigApplicationDiagnostic || error instanceof RuntimeConfigPlaneRoleDiagnostic
      ? message !== code ? message : undefined
      : message !== code ? '[redacted]' : undefined
  console.error(JSON.stringify(redactRuntimeConfigOutput({ ok: false, error: code, ...(detail === undefined ? {} : { detail }), ...(error instanceof PositionalMigrationError ? { source: error.source } : {}), ...(errors ? { errors } : {}) })))
}

if (import.meta.main) main(process.argv.slice(2)).catch((error) => {
  outputError(error)
  process.exitCode = 1
})
